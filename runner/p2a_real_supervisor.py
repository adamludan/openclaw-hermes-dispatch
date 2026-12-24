#!/usr/bin/env python3
"""Independent heartbeat supervisor; Guard remains the deadline/dual-death backstop.

Lifecycle (v38 fix):
  STARTING -> grace period for heartbeat only; PID/starttime always checked
  READY    -> runner heartbeat observed, init complete
  RUNNING  -> normal monitoring
  CLEANUP  -> runner dead OR alive-but-not-READY after grace -> safe stop
"""
import argparse, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p2a_cfg_guard import run_guard_once, read_proc_starttime

ap = argparse.ArgumentParser()
ap.add_argument("--state-dir", required=True)
ap.add_argument("--runner-pid", type=int, required=True)
ap.add_argument("--runner-starttime", type=int, required=True)
ap.add_argument("--starting-grace-s", type=int, default=30,
                help="Seconds to wait for runner READY (heartbeat) before safe stop")
a = ap.parse_args()
sd = a.state_dir
hb = os.path.join(sd, "supervisor.hb")
status_p = os.path.join(sd, "supervisor_status.json")
start_req = os.path.join(sd, "start.request")
runner_status = os.path.join(sd, "runner_status.json")
runner_hb = os.path.join(sd, "runner.hb")

starting_deadline = time.monotonic() + a.starting_grace_s

# Requirement #5: re-verify runner identity on startup
# Read runner_status.json and verify PID matches --runner-pid
try:
    _rs_init = json.load(open(runner_status))
    if _rs_init.get("pid") != a.runner_pid:
        print(json.dumps({"error": "runner_identity_mismatch",
                          "expected_pid": a.runner_pid,
                          "actual_pid": _rs_init.get("pid")}), flush=True)
        sys.exit(1)
except SystemExit:
    raise
except Exception:
    print(json.dumps({"error": "runner_status_unreadable_on_startup"}), flush=True)
    sys.exit(1)

def beat(state, **kw):
    with open(hb, "a"):
        pass
    os.utime(hb, None)
    tmp = status_p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(dict(state=state, pid=os.getpid(), updated_at=time.time(), **kw), f)
    os.replace(tmp, status_p)

def runner_has_heartbeat():
    """Check if runner has written its heartbeat file (READY signal)."""
    return os.path.exists(runner_hb)

while True:
    beat("starting" if time.monotonic() < starting_deadline else "monitoring")
    try:
        rs = json.load(open(runner_status))
    except Exception:
        rs = {}
    if rs.get("state") == "finished":
        beat("runner_finished")
        break

    # Always check PID/starttime liveness
    alive = read_proc_starttime(a.runner_pid) == a.runner_starttime
    if not alive:
        # Process dead (PID gone or starttime mismatch = PID reuse)
        beat("runner_dead_cleanup")
        try:
            r = run_guard_once(sd, reason="supervisor_runner_dead", trigger="manual", force=True)
            beat("cleanup_done", ok=r.get("ok"), state_after=r.get("state"))
        except Exception as e:
            beat("cleanup_error", error_type=type(e).__name__)
        break

    # STARTING phase: check if runner has become READY
    if time.monotonic() < starting_deadline:
        if runner_has_heartbeat():
            beat("ready")
        time.sleep(2)
        continue

    # Grace expired: runner alive but no READY → safe stop (startup timeout)
    if not runner_has_heartbeat():
        beat("startup_timeout_cleanup")
        try:
            r = run_guard_once(sd, reason="supervisor_startup_timeout", trigger="manual", force=True)
            beat("cleanup_done", ok=r.get("ok"), state_after=r.get("state"))
        except Exception as e:
            beat("cleanup_error", error_type=type(e).__name__)
        break

    # READY/RUNNING: normal monitoring
    time.sleep(2)
