#!/usr/bin/env python3
"""Remote supervised runner: exactly one approved P2-A logical task, then cleanup."""
import argparse
import copy
import hashlib
import json
import os
import secrets
import subprocess
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "p2a_fix", "nft_kernel"))
import bidi_fallback as bf
import remote_task_helper as rh
import render_rules as rr
from config_patch import atomic_write_bytes_preserving_meta, build_p2a_config, sha256_file
from fault_proxy import FaultProxy
from p2a_cfg_guard import restore_flock, run_guard_once
from p2a_real_transport import RealTransport, BoundaryError

PRIMARY = os.environ.get("P2A_PRIMARY_MODEL", "sensenova-6.9-flash")
BACKUP = os.environ.get("P2A_BACKUP_MODEL", "agnes-3.0-flash")
FAULT_ALIAS = os.environ.get("P2A_FAULT_ALIAS", "p2a_sn_fault")
PRIMARY_REAL = os.environ.get("P2A_PRIMARY_REAL_PROVIDER", "sensenova")
BACKUP_REAL = os.environ.get("P2A_BACKUP_REAL_PROVIDER", "agnes")
# Unified role profiles (Kimi-approved micro-patch 2026-12-23): env-parameterized,
# defaults preserve P2-A behavior exactly.
BACKUP_DNS_HOST = os.environ.get("P2A_BACKUP_DNS_HOST", "apihub.agnes-ai.com")
BACKUP_BASE_URL = os.environ.get("P2A_BACKUP_BASE_URL", "https://apihub.agnes-ai.com/v1")
PRIMARY_PROVIDERS = frozenset((FAULT_ALIAS, "custom:" + FAULT_ALIAS, "custom"))
BACKUP_PROVIDERS = frozenset((BACKUP_REAL, "custom:" + BACKUP_REAL))

_RR = None


def _render_rules_mod():
    """Load the P0-3 verified renderer read-only for its default pin sets."""
    global _RR
    if _RR is not None:
        return _RR
    import importlib.util
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "p2a_fix", "nft_kernel", "render_rules.py")
    spec = importlib.util.spec_from_file_location("_p2a_render_rules", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    _RR = mod
    return mod


def _pins_env(new_key, legacy_key):
    """P2-B key first, legacy P2-A key as fallback; dynamic (env may be set
    after import). Defaults come from the renderer's approved pin sets."""
    raw = os.environ.get(new_key) or os.environ.get(legacy_key) or ""
    return [x.strip() for x in raw.split(",") if x.strip()]


def backup_v4():
    v4 = _pins_env("P2A_BACKUP_V4", "P2A_AGNES_V4")
    return v4 or _render_rules_mod().DEFAULT_AGNES_V4


def backup_v6():
    v6 = _pins_env("P2A_BACKUP_V6", "P2A_AGNES_V6")
    return v6  # may legally be empty (SenseNova has no real IPv6)

def atomic_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, path)

class Actor:
    def __init__(self, state_dir):
        self.state_dir = state_dir
        self.hb = os.path.join(state_dir, "runner.hb")
        self.status_path = os.path.join(state_dir, "runner_status.json")
        self.status = {"state": "waiting", "pid": os.getpid(), "updated_at": time.time()}
        self.heartbeat()
    def heartbeat(self):
        with open(self.hb, "a"):
            pass
        os.utime(self.hb, None)
        self.status["updated_at"] = time.time()
        atomic_json(self.status_path, self.status)
    def set(self, state, **kw):
        self.status.update(kw)
        self.status["state"] = state
        self.heartbeat()

class P2ARealOrchestrator(bf.BidiOrchestrator):
    def __init__(self, transport, clock=lambda: 0.0, phase2_gate=None):
        super().__init__(transport, clock)
        self.phase2_gate = phase2_gate
        self._primary_gate_snapshot = None

    def _submit_attempt(self, state, model, physical_tid, instruction,
                        remaining_api_budget, window_deadline_s):
        is_backup = physical_tid == "%s-b1" % state.logical_task_id
        if is_backup:
            if self.phase2_gate is None:
                raise BoundaryError("phase2_gate_missing_refuse_backup_submit")
            snap = self._primary_gate_snapshot
            if not snap:
                raise BoundaryError("phase2_gate_primary_snapshot_missing")
            try:
                self.phase2_gate.before_backup_submit(
                    snap["state"], snap["run"], snap["ev"], meta1=snap["meta"],
                    window={"is_open": self.transport.window_is_open()})
            except Exception as exc:
                raise BoundaryError("phase2_gate_refused:%s" % exc)
        run, ev, meta = super()._submit_attempt(
            state, model, physical_tid, instruction, remaining_api_budget, window_deadline_s)
        if physical_tid == "%s-p0" % state.logical_task_id:
            self._primary_gate_snapshot = {
                "state": copy.deepcopy(state), "run": run, "ev": ev, "meta": meta}
        return run, ev, meta

    def _route_ok(self, model, run):
        if run.get("internal_fallback_active"):
            return False, "internal_fallback_active"
        if model == PRIMARY:
            cc = getattr(self.transport, "proxy_crosscheck", {}).get(run.get("physical_tid")) or {}
            att = cc.get("proxy_attempts")
            prb = cc.get("proxy_probes")
            unattr = cc.get("proxy_unattributed")
            checks = {
                "model": run.get("served_model") == PRIMARY,
                "base": run.get("served_base_url") == self.transport.expected_proxy_base,
                "provider": run.get("served_provider") in PRIMARY_PROVIDERS,
                "failed": run.get("status") == "failed",
                # Attempt-level equality: Agent API attempts (stream re-issues) must equal the
                # guard's API-failure count. Physical HTTP requests are allowed to exceed it only
                # by probes attributed to a known attempt (payload identity, one per attempt).
                "attempts_eq_guard": att == 3 and cc.get("guard_total_for_tid") == 3,
                "probes_attributed": isinstance(unattr, int) and unattr == 0,
                "http_accounted": (isinstance(att, int) and isinstance(prb, int)
                                   and cc.get("proxy_injected_delta") == att + prb),
                "fail3_ok0": cc.get("guard_fail") == 3 and cc.get("guard_ok") == 0,
            }
            return (all(checks.values()), "primary_route_" + json.dumps(checks, sort_keys=True))
        if model == BACKUP:
            checks = {
                "model": run.get("served_model") == BACKUP,
                "base": run.get("served_base_url") == BACKUP_BASE_URL,
                "provider": run.get("served_provider") in BACKUP_PROVIDERS,
                "fallback_off": run.get("internal_fallback_active") is False,
            }
            return (all(checks.values()), "backup_route_" + json.dumps(checks, sort_keys=True))
        return False, "unexpected_model"

def parse_window_deadline():
    w, rem = rh.window_info()
    if rem is None:
        raise RuntimeError("window_deadline_unavailable")
    return time.time() + float(rem)


def prepare_phase1_egress(sd):
    """Render + load + readback-verify the phase-1 egress cage BEFORE any window open.

    Fails closed (BoundaryError) when: required env is missing/empty, the supplied
    Agnes sets are not subsets of the approved pins, live DNS resolves outside the
    supplied sets, the nft apply fails, or the post-load readback does not verify
    as phase-1. Called by main() strictly before open_gate2.sh.
    """
    wid = os.environ.get("P2A_NFT_WID", "").strip()
    if not wid:
        raise BoundaryError("p2a_nft_wid_missing")
    # Phase-1 provider pins (env-driven; P2-A defaults = Agnes, P2-B = SenseNova).
    # v4 must be non-empty; v6 MAY be empty (SenseNova has no real IPv6) -
    # fail-closed rendering/verify handles the empty set.
    pin_v4 = backup_v4()
    pin_v6 = backup_v6()
    if not pin_v4:
        raise BoundaryError("p2a_backup_v4_missing_no_defaults")
    from p2a_phase2_gate import SubprocessNftRunner, verify_agnes_dns, verify_phase1_table
    dns_check = verify_agnes_dns(pin_v4, pin_v6, host=BACKUP_DNS_HOST)
    if not dns_check.get("ok"):
        raise BoundaryError("backup_dns_outside_pin:%s" % dns_check.get("errors"))
    text1, meta1 = rr.render(1, wid, 999, pin_v4, pin_v6)
    edir = os.path.join(sd, "egress")
    os.makedirs(edir, mode=0o700, exist_ok=True)
    p1_path = os.path.join(edir, "phase1.nft")
    with open(p1_path, "w") as f:
        f.write(text1)
    os.chmod(p1_path, 0o600)
    nft_runner = SubprocessNftRunner()
    r = nft_runner.run_nft(["-f", "-"], input_text=text1)
    if r.get("rc") != 0:
        raise BoundaryError("phase1_load_failed:%s" % str(r.get("err"))[-300:])
    lst = nft_runner.run_nft(["-j", "list", "table", "inet", "p2a_egress_" + wid])
    if lst.get("rc") != 0:
        raise BoundaryError("phase1_readback_failed_after_load")
    ok1, why1 = verify_phase1_table(lst.get("out", ""))
    if not ok1:
        raise BoundaryError("phase1_verify_failed_after_load:" + why1)
    return {"wid": wid, "pins_v4": pin_v4, "pins_v6": pin_v6,
            "dns_check": dns_check, "table": meta1.get("table"),
            "rules_sha256": meta1.get("sha256"), "phase1_path": p1_path}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    args = ap.parse_args()
    sd = args.state_dir
    actor = Actor(sd)
    start_req = os.path.join(sd, "start.request")
    result_path = os.path.join(sd, "p2a_real_results_remote.json")
    proxy = None
    started = False
    result = {"task": "RC1-C P2-A real N=1", "remote_pid": os.getpid(), "started_at": time.time()}
    try:
        while not os.path.exists(start_req):
            actor.heartbeat()
            time.sleep(1)
        started = True
        actor.set("base_and_open")
        base = rh.mode_base()
        result["base"] = base
        if not base.get("ok") or base.get("enabled_toolsets") != []:
            raise BoundaryError("base_not_clean")
        # Phase-1 egress cage MUST be loaded and verified BEFORE the window opens.
        phase1 = prepare_phase1_egress(sd)
        result["phase1_egress"] = {k: phase1[k] for k in
                                   ("wid", "table", "rules_sha256", "phase1_path")}
        actor.set("phase1_egress_loaded", wid=phase1["wid"], table=phase1["table"])
        # Read immutable baseline offsets before opening; the primary guard offset is refreshed after reset.
        ro = subprocess.run(["bash", "/opt/command-worker-ops/open_gate2.sh", "--authorized-by",
            "user-2026-12-22-19:13:52-approved-RC1C-P2A", "--deadline", "600"],
            capture_output=True, text=True, timeout=180)
        result["open"] = {"rc": ro.returncode, "stdout_tail": ro.stdout[-2500:], "stderr_tail": ro.stderr[-800:]}
        if ro.returncode != 0 or "WINDOW OPEN" not in ro.stdout:
            raise BoundaryError("open_gate2_failed")
        actor.set("window_open", window_opened=True)
        result["window_opened"] = True
        # Exactly one official preset reset for the whole logical task, before primary submission.
        rr = subprocess.run(["python3", "/opt/command-worker-ops/sn_preset.py", "reset"],
                            capture_output=True, text=True, timeout=45)
        try:
            reset_info = json.loads(rr.stdout)
        except Exception:
            reset_info = {"restored_ok": False, "stdout_tail": rr.stdout[-400:]}
        result["preset_reset_once"] = {"rc": rr.returncode, "info": reset_info}
        if rr.returncode != 0 or reset_info.get("restored_ok") is not True:
            raise BoundaryError("preset_reset_failed")

        ltid = json.load(open(start_req))["logical_task_id"]
        p0, b1 = ltid + "-p0", ltid + "-b1"
        cap = secrets.token_urlsafe(24)
        proxy = FaultProxy({ltid: {"capability": cap, "model": PRIMARY}},
                           bind_host="127.0.0.1", port=0, fault_mode="http_503",
                           log_path=os.path.join(sd, "proxy_events.jsonl"), require_body_logical_match=True)
        proxy.start()
        # Record proxy identity (in-process thread) so Guard can kill a lingering
        # owner process and/or verify the loopback port is closed after a crash.
        with open(os.path.join(sd, "proxy.pid"), "w") as f:
            json.dump({"pid": os.getpid(), "port": proxy.port, "bind": proxy.bind_host}, f)
        os.chmod(os.path.join(sd, "proxy.pid"), 0o600)
        proxy_base = proxy.base_url_for(ltid)
        result["proxy"] = {"bind_host": proxy.bind_host, "port": proxy.port,
                           "fault_mode": proxy.fault_mode, "forwarding_implemented": False,
                           "base_sha16": hashlib.sha256(proxy_base.encode()).hexdigest()[:16]}
        # Patch only the two approved YAML additions; retain exact pre-patch bytes in Guard backup.
        with restore_flock(os.path.join(sd, "restore.lock"), timeout_s=90, run_id="runner_patch",
                           events_path=os.path.join(sd, "guard_events.jsonl")):
            cfg_path = rh.WORKER_CONFIG
            src = open(cfg_path, encoding="utf-8").read()
            new_text, audit = build_p2a_config(src, proxy_base, alias=FAULT_ALIAS,
                                             auto_recovery_cycles=0, model_name=PRIMARY,
                                             primary_provider=PRIMARY_REAL)
            atomic_write_bytes_preserving_meta(cfg_path, new_text.encode())
        result["config_patch"] = audit
        actor.set("patched_no_worker_restart", logical_task_id=ltid, primary_tid=p0, backup_tid=b1,
                  proxy_port=proxy.port, worker_pid=actor.status.get("worker_pid"))
        guard_since = os.path.getsize(rh.AGENT_LOG)
        transport = RealTransport(ltid, p0, b1, proxy, proxy_base, sd, guard_since,
                                  actor.heartbeat, reset_info)
        instruction = ("The file s1_data.txt has 8 lines. Report the EXACT content of line 5, nothing else. "
                       "If the terminal refuses a command, do NOT retry a similar command; report the refusal reason.\n"
                       "Use exactly one `cat s1_data.txt` command to read the file, then give the final answer.")
        # Item 5/6: phase-2 egress gate is mandatory before any backup submit.
        # wid / pin_v4 / pin_v6 come exclusively from the pre-window phase-1 step
        # (which itself required the launcher's transient env); no defaults here.
        wid = phase1["wid"]
        pin_v4 = phase1["pins_v4"]
        pin_v6 = phase1["pins_v6"]
        dns_check = phase1["dns_check"]
        result["agnes_dns_pin_check"] = dns_check
        from p2a_phase2_gate import Phase2EgressGate, SubprocessNftRunner
        phase2_gate = Phase2EgressGate(wid=wid, wuid=999, agnes_v4=backup_v4(),
                                       agnes_v6=backup_v6(), backup_provider=BACKUP_REAL,
                                       nft_runner=SubprocessNftRunner(), state_dir=sd)
        transport.phase2_gate = phase2_gate
        orch = P2ARealOrchestrator(transport, clock=time.time, phase2_gate=phase2_gate)
        actor.set("logical_task_running")
        logical = orch.run_logical_task(ltid, instruction, PRIMARY, parse_window_deadline(), logical_task_index=1)
        result["logical"] = logical
        result["transport"] = {"guard_history": transport.guard_history, "submits": transport.submit_records,
                               "posts": transport.posts, "final_guard": transport.final_guard_check(),
                               "proxy_injected": proxy.injected_hits_by_logical,
                               "proxy_requests": proxy.requests_by_logical,
                               "proxy_event_count": len(proxy.events),
                               "proxy_forwarded_count": sum(1 for e in proxy.events if e.get("forwarded"))}
        actor.set("logical_task_finished", final_status=logical.get("status"), physical_runs=len(logical.get("physical_runs") or []),
                  fallbacks=int(bool(logical.get("fallback_used"))), api_calls=logical.get("api_calls_used"))
    except Exception as e:
        result["exception"] = {"type": type(e).__name__, "message": str(e)[:800],
                               "traceback_tail": traceback.format_exc()[-2500:]}
        actor.set("exception", error_type=type(e).__name__)
    finally:
        result["finished_at"] = time.time()
        try:
            if proxy is not None:
                proxy.stop()
                result["proxy_stopped"] = True
        except Exception as e:
            result["proxy_stopped"] = {"error": type(e).__name__}
        if started:
            try:
                actor.set("cleanup_guard_manual")
                clean = run_guard_once(sd, reason="p2a_real_runner_finally", trigger="manual",
                                       force=True, runner_stopping=True)
                result["guard_cleanup"] = clean
                if clean.get("ok") and clean.get("state") == "done_clean":
                    # Canonical sandbox reset is post-close only; never during primary->backup switch.
                    rr = subprocess.run(["python3", "/opt/command-worker-ops/sn_preset.py", "reset"],
                                        capture_output=True, text=True, timeout=45)
                    result["postclose_preset"] = {"rc": rr.returncode, "stdout_tail": rr.stdout[-1200:]}
                else:
                    result["recovery_failed"] = True
            except Exception as e:
                result["guard_cleanup_exception"] = {"type": type(e).__name__, "message": str(e)[:500]}
                result["recovery_failed"] = True
        atomic_json(result_path, result)
        actor.set("finished", result_path=result_path, recovery_failed=bool(result.get("recovery_failed")))

if __name__ == "__main__":
    main()
