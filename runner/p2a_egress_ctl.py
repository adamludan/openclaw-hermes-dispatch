#!/usr/bin/env python3
"""Egress lifecycle control for RC1-C P2-A N=1 — item 7 (`egress_release` fix).

Background / defect fixed
-------------------------
The v3 plan + P0-3 report made two fail-OPEN mistakes around `egress_release`:
  A) Watchdog rule: "if window marker file is gone OR runner wrote `egress_release`
     → run `nft -f delete_table.nft`". Deleting the egress table REMOVES the UID-999
     network cage (phase-1 loopback-only / phase-2 Agnes-only) and restores full
     unfiltered egress. If the window marker disappears (close2.sh / expiry) or the
     flag is written early, the table would be removed while the worker still runs
     with patched config or while restore hasn't been verified → naked egress window.
  B) Cleanup step 1 wrote `egress_release` FIRST (before stopping proxy/runner,
     close2.sh, byte-restoring config/env, restarting hermes-worker). Combined with
     (A) the watchdog deletes the cage immediately after step 1.
  C) oneshot `p2a-egress-<WID>.service` had `ExecStop=delete_table.nft`, so ANY
     `systemctl stop`/restart/shutdown of the unit removes the cage asynchronously,
     outside the verified cleanup order.

Fixed semantics in this module
------------------------------
1. Deleting the nft table is FAIL-OPEN and is only ever permitted AFTER the entire
   restore has been verified: runner+proxy stopped, window closed (close2.sh done),
   config/env/shime/allowlist byte-restored (4 PINs), gate closed / toolsets empty,
   worker restarted cleanly (or HALT policy path keeps the cage). If verification
   fails → KEEP the table (fail-closed default-deny) and raise/alert, never delete.
2. `egress_release` is NOT a self-executing delete trigger. It is only valid together
   with a `finalize_verified.json` receipt produced by `run_cleanup()` AFTER all
   verification steps passed. Watchdog NEVER deletes the table without that receipt;
   without it, a stray `egress_release` or vanished window marker only produces
   "keep table / ensure phase-1 + alert" (fail-closed).
3. `p2a-egress-<WID>.service` ExecStop no longer calls delete_table; `ExecStop=/bin/true`
   and `RemainAfterExit=yes`. Table removal is done exclusively by the verified
   finalizer (idempotent `nft -f delete_table.nft`) and then asserted absent.
4. When the window marker disappears unexpectedly (no finalize receipt), the watchdog
   re-applies phase-1 (stricter than phase-2, dropping Agnes too) and logs an alert —
   never opens the cage.
"""
import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import time

NFT_BIN = shutil.which("nft") or "/usr/sbin/nft"


def _now():
    return time.time()


DEFAULT_STATE_DIR = "/var/lib/command-worker"


def _default_ops_dir():
    # Module lives at <ops>/rc1c/p2a_egress_ctl.py in the versioned deploy tree;
    # nft phase files are rendered at the tree root (parent of rc1c).
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _emit(obj):
    sys.stdout.write(json.dumps(obj, sort_keys=True, default=str) + "\n")
    sys.stdout.flush()


# ---------------------------------------------------------------------------
# Watchdog decision (pure)
# ---------------------------------------------------------------------------

def watchdog_decide(window_present, table_present, egress_release_present,
                    finalize_verified, panic_halt=False):
    """Return dict: action, delete_table_allowed, reason.

    `finalize_verified` must be True ONLY when a valid finalize receipt exists
    (produced by run_cleanup after all restore checks passed).
    """
    # panic_halt short-circuits EVERYTHING else: a HALT must never permit table
    # deletion, even if finalize+release+window-closed are all somehow present.
    if panic_halt:
        if not table_present:
            return {"action": "noop", "delete_table_allowed": False,
                    "reason": "halt_present_table_absent"}
        return {"action": "keep_table_alert", "delete_table_allowed": False,
                "reason": "halt_present_keep_table"}
    if not table_present:
        if window_present and not egress_release_present:
            return {"action": "alert_table_missing_during_window",
                    "delete_table_allowed": False,
                    "reason": "table_missing_while_window_open_fail_closed_alert"}
        return {"action": "noop", "delete_table_allowed": False,
                "reason": "table_absent"}
    if finalize_verified and egress_release_present and not window_present:
        return {"action": "finalize_delete_allowed",
                "delete_table_allowed": True,
                "reason": "finalize_verified_and_egress_release_present"}
    if finalize_verified and egress_release_present and window_present:
        return {"action": "keep_table_alert",
                "delete_table_allowed": False,
                "reason": "window_still_present_refuse_delete_even_with_receipt"}
    if egress_release_present and not finalize_verified:
        return {"action": "keep_table_alert",
                "delete_table_allowed": False,
                "reason": "egress_release_without_verified_finalize_refuse_delete"}
    if not window_present and not finalize_verified:
        # Window marker gone but cleanup was not verified: DO NOT OPEN EGRESS.
        return {"action": "ensure_phase1_keep_table_alert",
                "delete_table_allowed": False,
                "reason": "window_marker_gone_without_verified_finalize_keep_fail_closed"}
    return {"action": "keep", "delete_table_allowed": False,
            "reason": "window_open_normal_operation"}


def watchdog_tick(window_present, table_present, egress_release_present,
                  finalize_verified, nft_runner, phase1_text=None,
                  delete_text=None, table="p2a_egress_w"):
    """Execute the watchdog decision with an injected nft_runner (ns tests/mocks).

    NEVER calls delete unless watchdog_decide explicitly allows it.
    Returns trace dict including nft action(s) taken.
    """
    dec = watchdog_decide(window_present, table_present, egress_release_present,
                          finalize_verified)
    tr = {"decision": dec, "nft_calls": []}
    if dec["action"] == "finalize_delete_allowed" and dec["delete_table_allowed"]:
        if delete_text is None:
            raise ValueError("delete_text_required_for_finalize")
        r = nft_runner.run_nft(["-f", "-"], input_text=delete_text)
        tr["nft_calls"].append({"op": "delete_table", "rc": r.get("rc")})
        tr["deleted"] = r.get("rc") == 0
    elif dec["action"] == "ensure_phase1_keep_table_alert" and phase1_text is not None:
        # Re-assert the strictest cage; never delete.
        r = nft_runner.run_nft(["-f", "-"], input_text=phase1_text)
        tr["nft_calls"].append({"op": "ensure_phase1", "rc": r.get("rc")})
        tr["reapplied_phase1"] = r.get("rc") == 0
    return tr


# ---------------------------------------------------------------------------
# Ordered cleanup (the ONLY path that may delete the table)
# ---------------------------------------------------------------------------

CLEANUP_ORDER = [
    "stop_runner",
    "stop_proxy",
    "close2_window",
    "restore_config_env",
    "restart_worker",
    "verify_restored",
    "write_finalize_verified",
    "write_egress_release",
    "delete_nft_table",
    "verify_table_absent",
]

# steps after egress_release that must never run if verification failed
DELETE_GUARDED = ("write_egress_release", "delete_nft_table", "verify_table_absent")


def run_cleanup(steps):
    """Run ordered cleanup with fail-closed semantics.

    `steps` is a dict of callables keyed by CLEANUP_ORDER entries; each returns
    truthy on success. `verify_restored` must return True ONLY after 4 PINs match,
    gate closed, window marker absent, worker healthy (or HALT+worker stopped).
    Returns {"ok": bool, "trace": [...], "table_kept": bool}.
    """
    trace = []
    for name in CLEANUP_ORDER:
        fn = steps.get(name)
        if fn is None:
            trace.append({"step": name, "ok": False, "missing": True})
            return {"ok": False, "trace": trace, "table_kept": True,
                    "failed_step": name, "error": "missing_step"}
        try:
            res = fn()
        except Exception as exc:  # noqa: BLE001
            trace.append({"step": name, "ok": False, "error": "%s:%s" % (type(exc).__name__, exc)})
            return {"ok": False, "trace": trace, "table_kept": True,
                    "failed_step": name, "error": str(exc)}
        ok = bool(res)
        trace.append({"step": name, "ok": ok})
        if not ok:
            # Fail closed: table stays loaded; never write release or delete.
            return {"ok": False, "trace": trace, "table_kept": True,
                    "failed_step": name}
    return {"ok": True, "trace": trace, "table_kept": False}


def read_finalize_receipt(path):
    try:
        with open(path) as f:
            doc = json.load(f)
        if not isinstance(doc, dict):
            return None
        if doc.get("all_checks_passed") is not True:
            return None
        return doc
    except Exception:
        return None


def build_finalize_receipt(pins, gate_state, window_present, worker_restarted_or_stopped,
                           ts=None):
    return {
        "all_checks_passed": bool(
            pins.get("config", {}).get("match") is True
            and pins.get("env", {}).get("match") is True
            and pins.get("shim", {}).get("match") is True
            and pins.get("allowlist", {}).get("match") is True
            and gate_state == "closed"
            and window_present is False
            and worker_restarted_or_stopped is True),
        "pins": pins, "gate_state": gate_state, "window_present": bool(window_present),
        "worker_restarted_or_stopped": bool(worker_restarted_or_stopped),
        "created_at": ts if ts is not None else _now(),
    }


# ---------------------------------------------------------------------------
# Real nft status (watchdog CLI path, root-owned lifecycle component)
# ---------------------------------------------------------------------------

def nft_json(args, timeout=15):
    """Run nft with JSON output. Table-scoped read-only by construction of args."""
    try:
        cp = subprocess.run([NFT_BIN, "-j"] + args, capture_output=True, text=True, timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        return {"rc": -1, "error": "%s:%s" % (type(exc).__name__, exc), "doc": None,
                "raw": ""}
    doc = None
    if cp.returncode == 0:
        try:
            doc = json.loads(cp.stdout or "null")
        except Exception:  # noqa: BLE001
            doc = None
    return {"rc": cp.returncode, "error": (cp.stderr or "")[-300:] if cp.returncode else None,
            "doc": doc, "raw": cp.stdout or ""}


def _phase_comments():
    try:
        from p2a_phase2_gate import PHASE1_COMMENTS, PHASE2_COMMENTS
        return PHASE1_COMMENTS, PHASE2_COMMENTS
    except Exception:  # noqa: BLE001
        return (["p2a_non_target_accept", "p2a_loopback_accept",
                 "p2a_reject_tcp", "p2a_reject_other"],
                ["p2a_agnes4_443_accept", "p2a_agnes6_443_accept"])


def detect_table_phase(raw_out, table="p2a_egress_w"):
    """Classify live table rules by rule comments. Returns phase1|phase2|unknown|absent."""
    if not raw_out or not raw_out.strip():
        return "absent"
    try:
        doc = json.loads(raw_out)
    except Exception:  # noqa: BLE001
        return "unknown"
    comments = set()
    try:
        for t in (doc.get("nftables") or []):
            if not isinstance(t, dict) or "rule" not in t:
                continue
            r = t["rule"] or {}
            if r.get("comment"):
                comments.add(str(r["comment"]))
    except Exception:  # noqa: BLE001
        return "unknown"
    if not comments:
        return "unknown"
    p1, p2 = _phase_comments()
    has_p1 = all(c in comments for c in p1)
    has_p2 = all(c in comments for c in p2)
    if has_p1 and has_p2:
        return "phase2"
    if has_p1:
        return "phase1"
    return "unknown"


def _read_json_file(path):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return None


def _atomic_write(path, text, mode=0o600):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(text)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def check_port_refused(host, port, timeout=0.5):
    """True when nothing accepts TCP connections on host:port (loopback scope)."""
    try:
        s = socket.socket()
        s.settimeout(timeout)
        try:
            return s.connect_ex((str(host or "127.0.0.1"), int(port))) != 0
        finally:
            s.close()
    except Exception:  # noqa: BLE001
        return True


def run_watchdog_tick(wid, state_dir=DEFAULT_STATE_DIR, ops_dir=None):
    """Execute ONE real watchdog tick. Fail-closed; emits a JSON status dict.

    Refuses (ok=False, nonzero rc) when: WID invalid, guard manifest missing,
    guard status missing, or the live table phase cannot be classified. It NEVER
    returns a silent success: rc=0 means checks actually ran.
    """
    ops_dir = ops_dir or _default_ops_dir()
    status = {"ok": False, "action": "error", "wid": wid, "ts": _now(), "nft_calls": 0}
    import re as _re
    if not wid or not _re.match(r"^[A-Za-z0-9_-]{1,64}$", wid):
        status.update(error="invalid_or_missing_wid")
        return status, 2
    table = "p2a_egress_" + wid
    manifest = _read_json_file(os.path.join(state_dir, "manifest.json"))
    if not isinstance(manifest, dict) or str(manifest.get("wid")) != wid:
        status.update(error="missing_or_mismatched_guard_manifest", table=table,
                      state_dir=state_dir)
        return status, 1
    guard_status = _read_json_file(os.path.join(state_dir, "guard_status.json"))
    if not isinstance(guard_status, dict):
        status.update(error="missing_guard_status", table=table)
        return status, 1
    ops_cfg = (manifest.get("ops") or {})
    window_path = ops_cfg.get("window_env", os.path.join(state_dir, "window.env"))
    halt_path = ops_cfg.get("halt", os.path.join(state_dir, "HALT"))
    finalize_path = os.path.join(state_dir, "finalize_verified.json")
    release_path = os.path.join(state_dir, "egress_release")

    window_present = os.path.exists(window_path)
    halt_present = os.path.isfile(halt_path) and os.path.getsize(halt_path) > 0
    panic_halt = halt_present or guard_status.get("state") == "fail_closed_halt"
    receipt = read_finalize_receipt(finalize_path)
    finalize_verified = receipt is not None
    egress_release_present = os.path.exists(release_path)

    lst = nft_json(["list", "table", "inet", table])
    status["nft_calls"] += 1
    if lst["rc"] == -1:
        status.update(table=table, error="nft_spawn_failed:" + str(lst.get("error"))[:120],
                      action="error", recovery_state=guard_status.get("state"))
        return status, 1
    table_present = lst["rc"] == 0
    phase = detect_table_phase(lst["raw"], table) if table_present else "absent"
    if table_present and phase == "unknown":
        status.update(table=table, table_present=True, phase="unknown",
                      window_present=window_present, egress_release_present=egress_release_present,
                      finalize_verified=finalize_verified, recovery_state=guard_status.get("state"),
                      action="error", error="unclassified_table_phase_fail_closed")
        return status, 1

    dec = watchdog_decide(window_present, table_present, egress_release_present,
                          finalize_verified, panic_halt=panic_halt)
    deleted = False
    error = None
    if dec["action"] == "finalize_delete_allowed" and dec["delete_table_allowed"]:
        delete_file = os.path.join(ops_dir, "delete_table.nft")
        dtxt = None
        try:
            with open(delete_file) as f:
                dtxt = f.read()
        except OSError:
            dtxt = None
        # Table-scope validation: the delete file must name exactly our table.
        if not dtxt or ("table inet " + table) not in dtxt:
            dec = {"action": "keep_table_alert", "delete_table_allowed": False,
                   "reason": "delete_file_missing_or_wrong_table_fail_closed"}
            error = "delete_file_missing_or_wrong_table"
        else:
            # nft -f - needs stdin; use subprocess directly for the streamed delete.
            try:
                cp = subprocess.run([NFT_BIN, "-f", "-"], input=dtxt, capture_output=True,
                                    text=True, timeout=20)
                status["nft_calls"] += 1
                deleted = cp.returncode == 0
                if not deleted:
                    error = "delete_rc_%s:%s" % (cp.returncode, (cp.stderr or "")[-200:])
                    dec = {"action": "keep_table_alert", "delete_table_allowed": False,
                           "reason": "delete_failed_table_kept"}
            except Exception as exc:  # noqa: BLE001
                error = "delete_exc_%s" % type(exc).__name__
                dec = {"action": "keep_table_alert", "delete_table_allowed": False,
                       "reason": "delete_failed_table_kept"}
    elif dec["action"] == "ensure_phase1_keep_table_alert":
        phase1_file = os.path.join(ops_dir, "phase1.nft")
        try:
            with open(phase1_file) as f:
                ptxt = f.read()
        except OSError:
            ptxt = None
        if ptxt and ("table inet " + table) in ptxt:
            try:
                cp = subprocess.run([NFT_BIN, "-f", "-"], input=ptxt, capture_output=True,
                                    text=True, timeout=20)
                status["nft_calls"] += 1
            except Exception:  # noqa: BLE001
                pass

    post = ({"rc": 0} if not table_present else None)
    if deleted or dec["action"] == "finalize_delete_allowed":
        v = nft_json(["list", "table", "inet", table])
        status["nft_calls"] += 1
        post = {"rc": v["rc"]}
    table_now_absent = (post is not None and post.get("rc") != 0)

    status.update({
        "ok": error is None,
        "action": dec["action"],
        "reason": dec["reason"],
        "table": table,
        "table_present": table_present and not table_now_absent,
        "phase": phase,
        "window_present": window_present,
        "egress_release_present": egress_release_present,
        "finalize_verified": finalize_verified,
        "panic_halt": panic_halt,
        "recovery_state": guard_status.get("state"),
        "deleted": bool(deleted),
        "delete_table_allowed": bool(dec.get("delete_table_allowed")),
    })
    if error:
        status["error"] = error
    # rc=0 only when checks genuinely ran and no internal error occurred.
    return status, (0 if error is None else 1)


# ---------------------------------------------------------------------------
# systemd unit templates (fix items A/B: ExecStop must not delete table)
# ---------------------------------------------------------------------------

EGRESS_SERVICE_UNIT = """[Unit]
Description=P2-A egress phase-1 nft table <WID> (runtime only, not persistent)
After=network-pre.target

[Service]
Type=oneshot
RemainAfterExit=yes
# Load phase-1 cage atomically; ExecStop must NEVER delete the cage (fail-open).
# Table removal happens ONLY via verified finalizer (p2a_egress_ctl.run_cleanup).
ExecStart=/usr/sbin/nft -f <OPS_DIR>/phase1.nft
ExecStop=/bin/true

[Install]
WantedBy=multi-user.target
"""

EGRESS_WATCHDOG_SERVICE_UNIT = """[Unit]
Description=P2-A egress watchdog <WID> (fail-closed only; never opens egress)

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -B <CTL_PATH> watchdog-tick --wid <WID> --state-dir <STATE_DIR> --ops-dir <OPS_DIR>
"""

EGRESS_WATCHDOG_TIMER_UNIT = """[Unit]
Description=P2-A egress watchdog timer <WID>

[Timer]
OnBootSec=2s
OnUnitActiveSec=2s
Unit=p2a-egress-watchdog-<WID>.service

[Install]
WantedBy=timers.target
"""


def render_egress_units(wid, ops_dir=None, state_dir=DEFAULT_STATE_DIR):
    # Backward compatible with the original single-argument call used by tests.
    if ops_dir is None:
        ops_dir = _default_ops_dir()
    svc = EGRESS_SERVICE_UNIT.replace("<WID>", wid).replace("<OPS_DIR>", ops_dir)
    ctl_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "p2a_egress_ctl.py")
    wsvc = (EGRESS_WATCHDOG_SERVICE_UNIT.replace("<WID>", wid)
            .replace("<OPS_DIR>", ops_dir).replace("<STATE_DIR>", state_dir)
            .replace("<CTL_PATH>", ctl_path))
    wtimer = EGRESS_WATCHDOG_TIMER_UNIT.replace("<WID>", wid)
    exec_start = ""
    for ln in wsvc.splitlines():
        if ln.startswith("ExecStart="):
            exec_start = ln[len("ExecStart="):]
            break
    return {"service": svc, "watchdog_service": wsvc, "watchdog_timer": wtimer,
            "service_execstop_deletes_table": "delete_table" in svc.split("ExecStop=")[1].splitlines()[0]
            if "ExecStart=" in svc and "ExecStop=" in svc else False,
            "watchdog_execstart_invokes_cli": "watchdog-tick" in exec_start and "--wid" in exec_start,
            "watchdog_execstart": exec_start}


# ---------------------------------------------------------------------------
# CLI (strict; the ONLY entrypoint the systemd watchdog unit may call)
# ---------------------------------------------------------------------------

def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        _emit({"ok": False, "error": "usage: p2a_egress_ctl.py watchdog-tick --wid WID "
                    "[--state-dir DIR] [--ops-dir DIR]"})
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd != "watchdog-tick":
        _emit({"ok": False, "error": "unknown_command:%s" % cmd})
        return 2
    # Strict manual parse: unknown args must exit non-zero (never silently rc=0).
    wid = None
    state_dir = DEFAULT_STATE_DIR
    ops_dir = None
    i = 0
    while i < len(rest):
        a = rest[i]
        if a == "--wid" and i + 1 < len(rest):
            wid = rest[i + 1]
            i += 2
        elif a == "--state-dir" and i + 1 < len(rest):
            state_dir = rest[i + 1]
            i += 2
        elif a == "--ops-dir" and i + 1 < len(rest):
            ops_dir = rest[i + 1]
            i += 2
        else:
            _emit({"ok": False, "error": "unknown_or_missing_value_arg:%s" % a})
            return 2
    if not wid:
        _emit({"ok": False, "error": "missing_required_--wid"})
        return 2
    try:
        status, rc = run_watchdog_tick(wid, state_dir=state_dir, ops_dir=ops_dir)
    except Exception as exc:  # noqa: BLE001
        _emit({"ok": False, "error": "tick_exception_%s:%s" % (type(exc).__name__, exc),
               "wid": wid})
        return 1
    _emit(status)
    return rc


if __name__ == "__main__":
    sys.exit(main())
