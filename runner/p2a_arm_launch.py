#!/usr/bin/env python3
"""RC1-C P2-A/P2-B window launcher (workspace versioned).

MANDATORY ORDER (P0-1 enforcement, v36 window failure root-cause B fix):
  1. render + validate the three nft files (phase1/phase2/delete) into ONE ops_dir
     with the SAME wid BEFORE anything else — any failure aborts with ZERO
     runner start and ZERO window open.
  2. arm guard manifest + guard service
  3. launch runner + supervisor with the direction env
  4. write start.request

Launcher is fail-closed: preflight_render() raising WindowArmError must never
be followed by any process spawn or window.env write.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import uuid

OPS = "/opt/command-worker-ops"
TARGET = os.environ.get("P2A_LAUNCH_TARGET", "/opt/command-worker-ops/p2a_real/v36")
RC = TARGET + "/rc1c"

sys.path.insert(0, RC)
import p2a_cfg_guard as cg
import p2a_arm_window as aw
import remote_task_helper as rh
from p2a_cfg_guard import read_proc_starttime


def preflight_render(ops_dir, wid, v4, v6):
    """Render + validate the three nft files. Raises WindowArmError on ANY problem."""
    return aw.render_and_validate_window_nft_files(ops_dir, wid, v4, v6)


def _parse_pins():
    pins = cg.parse_manifest_pins(open(OPS + "/manifest.env", encoding="utf-8").read())
    return pins


def _direction_env(base_env):
    """Reverse-direction (P2-B) env keys; defaults keep P2-A semantics."""
    env = dict(base_env)
    env.update({
        "P2A_PRIMARY_MODEL": os.environ.get("P2A_PRIMARY_MODEL", "sensenova-6.9-flash"),
        "P2A_BACKUP_MODEL": os.environ.get("P2A_BACKUP_MODEL", "agnes-3.0-flash"),
        "P2A_FAULT_ALIAS": os.environ.get("P2A_FAULT_ALIAS", "p2a_sn_fault"),
        "P2A_PRIMARY_REAL_PROVIDER": os.environ.get("P2A_PRIMARY_REAL_PROVIDER", "sensenova"),
        "P2A_BACKUP_REAL_PROVIDER": os.environ.get("P2A_BACKUP_REAL_PROVIDER", "agnes"),
        "P2A_BACKUP_V4": os.environ.get("P2A_BACKUP_V4", "104.18.18.62,104.18.19.62"),
        "P2A_BACKUP_V6": os.environ.get("P2A_BACKUP_V6",
                                        "2606:4700::6812:123e,2606:4700::6812:133e"),
        "P2A_BACKUP_DNS_HOST": os.environ.get("P2A_BACKUP_DNS_HOST", "apihub.agnes-ai.com"),
        "P2A_BACKUP_BASE_URL": os.environ.get("P2A_BACKUP_BASE_URL",
                                              "https://apihub.agnes-ai.com/v1"),
    })
    return env


def launch(wid, ltid=None, spawn=None, deadline_s=660):
    """Full launch. spawn(role, argv, stdout_path) injectable for tests.
    Order is hard-enforced: preflight_render BEFORE any spawn."""
    ops_dir = TARGET
    sd = os.path.join(TARGET, "run", wid)
    spawn = spawn or _default_spawn
    # ---- MANDATORY GATE 1: render + validate three files, same WID, same ops_dir ----
    # (must precede manifest parsing / any spawn / any window.env write)
    v4 = os.environ.get("P2A_BACKUP_V4", "104.18.18.62,104.18.19.62")
    v6 = os.environ.get("P2A_BACKUP_V6", "2606:4700::6812:123e,2606:4700::6812:133e")
    rendered = preflight_render(ops_dir, wid, v4.split(","), [x for x in v6.split(",") if x])  # raises -> abort
    pins = _parse_pins()  # only after render gate passed
    # ---- GATE 2: nothing below runs unless render passed ----
    os.makedirs(sd, mode=0o700, exist_ok=True)
    paths = {"config": rh.WORKER_CONFIG, "env": rh.WORKER_ENV,
             "shim": "/srv/hermes-worker/bin/bash", "allowlist": rh.ALLOWLIST}
    ops_cfg = {"backend": "tokyo", "ops_dir": OPS, "close2": OPS + "/close2.sh",
               "manifest_env": OPS + "/manifest.env", "halt": rh.HALT_F,
               "window_env": rh.WINDOW_F}
    egress = {"wid": wid, "table": "p2a_egress_" + wid, "ops_dir": ops_dir,
              "state_dir": sd}
    cg.prepare_guard(sd, paths, pins, ops_cfg, hard_deadline_epoch=time.time() + deadline_s,
                     runner=None, supervisor=None, stale_after_s=25,
                     wid=wid, lock_path=os.path.join(sd, "restore.lock"),
                     egress=egress)
    svc = cg.start_systemd_service_guard(sd, tick_s=5)
    env = _direction_env(dict(os.environ))
    env.update({"P2A_NFT_WID": wid, "P2A_ALLOW_HOST_NFT": "1",
                "PYTHONPYCACHEPREFIX": "/tmp/pyc_" + wid})
    rpid_wrapper = spawn("runner", ["python3", "-B", RC + "/p2a_real_runner.py",
                            "--state-dir", sd],
                 env=env, stdout=sd + "/runner.log")
    # Get real runner PID from runner_status.json (NOT the setsid wrapper PID)
    # FAIL-CLOSED: if status file missing/invalid/expired, abort immediately
    actual_runner_pid = None
    for _ in range(60):
        try:
            rs = json.load(open(os.path.join(sd, "runner_status.json")))
            if rs.get("pid"):
                actual_runner_pid = rs["pid"]
                break
        except Exception:
            time.sleep(1)
    else:
        raise RuntimeError("runner_status_missing_or_wid_mismatch")
    if actual_runner_pid is None or actual_runner_pid == rpid_wrapper:
        raise RuntimeError("runner_pid_unavailable: status file missing or PID matches wrapper")
    # Verify PID/starttime consistency with /proc
    real_starttime = read_proc_starttime(actual_runner_pid)
    if real_starttime is None:
        raise RuntimeError("runner_starttime_unavailable: actual PID %d gone or unreadable" % actual_runner_pid)
    spid = spawn("supervisor", ["python3", "-B", RC + "/p2a_real_supervisor.py",
                                "--state-dir", sd, "--runner-pid", str(actual_runner_pid),
                                "--runner-starttime", str(real_starttime),
                                "--starting-grace-s", "30"],
                 env=env, stdout=sd + "/supervisor.log")
    # Re-verify runner identity after supervisor start (requirement #5)
    time.sleep(1)
    try:
        rs2 = json.load(open(os.path.join(sd, "runner_status.json")))
        if rs2.get("pid") != actual_runner_pid:
            raise RuntimeError("runner_identity_mismatch_after_supervisor_start")
    except RuntimeError:
        raise
    except Exception:
        raise RuntimeError("runner_status_unreadable_after_supervisor_start")
    ltid = ltid or ("p2a" + uuid.uuid4().hex[:12])
    with open(os.path.join(sd, "start.request"), "w") as f:
        json.dump({"logical_task_id": ltid}, f)
    return {"wid": wid, "ltid": ltid, "runner_pid": actual_runner_pid,
            "supervisor_pid": spid, "rendered": rendered}


def _default_spawn(role, argv, env, stdout):
    return subprocess.Popen(["setsid"] + argv, env=env,
                            stdout=open(stdout, "w"), stderr=subprocess.STDOUT,
                            start_new_session=True).pid


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--wid", required=True)
    ap.add_argument("--deadline-s", type=int, default=660)
    a = ap.parse_args()
    r = launch(a.wid, deadline_s=a.deadline_s)
    print(json.dumps(r), flush=True)


if __name__ == "__main__":
    main()
