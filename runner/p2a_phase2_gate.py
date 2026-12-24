#!/usr/bin/env python3
"""RC1-C P2-A N=1 phase-2 egress gate (pre-execution verification item 5/6).

Purpose
-------
Phase-2 (backup / Agnes egress) may only be opened AFTER:
  1. the primary physical run is confirmed terminal `failed` by TWO independent
     server reads (>=1.5s apart) and both recorded/fresh evidence agree;
  2. the complete zero-side-effect evidence gate passes (audit/agent log/db/
     sandbox/shim/process quiescence/refusal/internal-fallback all clean);
  3. `evaluate_fallback()` (frozen bidi_fallback) allows exactly one backup
     switch to the opposite model, with budgets intact;
  4. the window is still open, gate is open, no HALT/latch, runtime guard ok;
  5. the live kernel table is currently the verified phase-1 ruleset.
Any failure returns allow=False and MUST NOT touch nft. `apply_phase2_after_gate`
additionally refuses if handed a non-allow result, so premature phase-2 opening is
structurally impossible even if a caller ignores the decision.

This module is pure logic except `apply_phase2_after_gate`, which invokes an
injected nft-runner object. On the host (init netns) `SubprocessNftRunner`
refuses to run nft unless P2A_ALLOW_HOST_NFT=1 (namespace tests use
ns_common.run_nft inside an isolated user+net namespace).
"""
import copy
import hashlib
import ipaddress
import json
import os
import socket
import subprocess
import time

import bidi_fallback as bf

PHASE1_COMMENTS = [
    "p2a_non_target_accept",
    "p2a_loopback_accept",
    "p2a_reject_tcp",
    "p2a_reject_other",
]
PHASE2_COMMENTS = [
    "p2a_non_target_accept",
    "p2a_loopback_accept",
    "p2a_agnes4_443_accept",
    "p2a_agnes6_443_accept",
    "p2a_reject_tcp",
    "p2a_reject_other",
]


class Phase2GateRefused(RuntimeError):
    def __init__(self, reasons):
        if isinstance(reasons, str):
            reasons = [reasons]
        self.reasons = list(reasons or ["gate_refused"])
        super().__init__("phase2_gate_refused:" + ";".join(str(r) for r in self.reasons))


class HostNftRefused(RuntimeError):
    pass


def _host_netguard():
    """Refuse nft in the host/init network namespace (belt & braces)."""
    cur = os.readlink("/proc/self/ns/net")
    try:
        init = os.readlink("/proc/1/ns/net")
    except OSError:
        init = None
    if init is None or cur == init:
        raise HostNftRefused("refusing nft in host netns (%s)" % cur)


class SubprocessNftRunner:
    """Production nft runner (only inside an approved real window / isolated ns)."""

    NFT = "/usr/sbin/nft"

    def __init__(self, allow_host=False):
        self.allow_host = allow_host or os.environ.get("P2A_ALLOW_HOST_NFT") == "1"

    def run_nft(self, args, input_text=None, timeout=20):
        if not self.allow_host:
            _host_netguard()
        p = subprocess.run([self.NFT] + list(args), capture_output=True, text=True,
                           timeout=timeout, input=input_text)
        return {"rc": p.returncode, "out": p.stdout.strip(), "err": p.stderr.strip()}


def _int_strict(v):
    return isinstance(v, int) and not isinstance(v, bool)


def evaluate_phase2_gate(state, run, ev, meta=None, window=None,
                         expected_primary_failed=3, backup_provider="agnes"):
    """Pure decision for opening phase-2. Never calls nft or any external system.

    Returns {"allow": bool, "reasons": [...], "checks": {...}}.
    Default-deny: any missing/None/incorrect evidence item yields allow=False.
    """
    reasons = []
    checks = {}
    run = run if isinstance(run, dict) else {}
    ev = ev if isinstance(ev, dict) else {}
    meta = meta if isinstance(meta, dict) else {}

    def chk(name, cond, detail=None):
        checks[name] = bool(cond)
        if not cond:
            reasons.append("%s(%r)" % (name, detail))

    # --- primary terminal failure (server truth + two consistent reads) ---
    chk("run_is_dict", isinstance(run, dict) and bool(run))
    chk("run_status_failed", run.get("status") == "failed", run.get("status"))
    chk("run_local_outcome_terminal", run.get("local_outcome") == "terminal",
        run.get("local_outcome"))
    chk("run_not_interrupted", run.get("interrupted") is not True, run.get("interrupted"))
    chk("run_has_run_id", bool(run.get("run_id")), run.get("run_id"))
    chk("primary_tid_matches_p0",
        str(run.get("physical_tid") or "").endswith("-p0"), run.get("physical_tid"))
    chk("ev_is_dict", isinstance(ev, dict) and bool(ev))
    chk("terminal_confirmed_true", ev.get("terminal_confirmed") is True,
        ev.get("terminal_confirmed"))
    chk("terminal_confirm_reads_ge2",
        _int_strict(ev.get("terminal_confirm_reads")) and ev.get("terminal_confirm_reads") >= 2,
        ev.get("terminal_confirm_reads"))
    chk("server_terminal_status_failed", ev.get("server_terminal_status") == "failed",
        ev.get("server_terminal_status"))

    # --- zero-side-effect evidence gate (explicit strict copies of frozen rules) ---
    for k in bf.REQ_TRUE:
        chk("req_true:" + k, ev.get(k) is True, ev.get(k))
    for k in bf.REQ_ZERO:
        chk("req_zero:" + k, _int_strict(ev.get(k)) and ev.get(k) == 0, ev.get(k))
    chk("sandbox_changes_empty",
        isinstance(ev.get("sandbox_changes"), list) and ev.get("sandbox_changes") == [],
        ev.get("sandbox_changes"))
    chk("internal_fallback_detected_false", ev.get("internal_fallback_detected") is False,
        ev.get("internal_fallback_detected"))
    gw = ev.get("gateway_fallback_active")
    chk("gateway_fallback_not_true", gw is not True, gw)
    chk("tool_refusal_signals_zero",
        _int_strict(ev.get("tool_refusal_signals")) and ev.get("tool_refusal_signals") == 0,
        ev.get("tool_refusal_signals"))
    chk("agent_both_matched_zero",
        _int_strict(ev.get("agent_api_both_matched")) and ev.get("agent_api_both_matched") == 0,
        ev.get("agent_api_both_matched"))
    chk("agent_fallback_lines_zero",
        _int_strict(ev.get("agent_fallback_lines")) and ev.get("agent_fallback_lines") == 0,
        ev.get("agent_fallback_lines"))
    chk("agent_log_refusal_lines_zero",
        _int_strict(ev.get("agent_log_refusal_lines")) and ev.get("agent_log_refusal_lines") == 0,
        ev.get("agent_log_refusal_lines"))
    chk("audit_side_effects_zero",
        _int_strict(ev.get("audit_side_effects")) and ev.get("audit_side_effects") == 0,
        ev.get("audit_side_effects"))
    chk("agent_api_failed_lines_exact",
        _int_strict(ev.get("agent_api_failed_lines"))
        and ev.get("agent_api_failed_lines") == int(expected_primary_failed),
        ev.get("agent_api_failed_lines"))
    chk("agent_api_ok_lines_zero",
        _int_strict(ev.get("agent_api_ok_lines")) and ev.get("agent_api_ok_lines") == 0,
        ev.get("agent_api_ok_lines"))
    chk("agent_api_total_requests_exact",
        _int_strict(ev.get("agent_api_total_requests"))
        and ev.get("agent_api_total_requests") == int(expected_primary_failed),
        ev.get("agent_api_total_requests"))

    # --- process/budget continuity (mirrors evaluate_fallback) ---
    st = state  # LogicalTaskState (pre-switch snapshot)
    wpid_ok = (ev.get("worker_pid_now") == getattr(st, "worker_pid_start", None)
               and isinstance(ev.get("worker_pid_now"), int) and ev.get("worker_pid_now") > 0)
    cwpid_ok = (ev.get("command_worker_pid_now") == getattr(st, "command_worker_pid_start", None)
                and isinstance(ev.get("command_worker_pid_now"), int)
                and ev.get("command_worker_pid_now") > 0)
    chk("worker_pid_unchanged", wpid_ok, ev.get("worker_pid_now"))
    chk("command_worker_pid_unchanged", cwpid_ok, ev.get("command_worker_pid_now"))
    shim_now = ev.get("shim_count_now")
    shim_ok = (_int_strict(shim_now) and shim_now >= 0
               and shim_now == getattr(st, "logical_shim_base", None) + getattr(st, "wrapper_used", 0))
    chk("shim_counter_consistent", shim_ok,
        {"shim_now": shim_now, "base": getattr(st, "logical_shim_base", None),
         "wrapper_used": getattr(st, "wrapper_used", None)})

    # --- route cross-check from orchestrator (if provided) ---
    if "route_ok" in meta:
        chk("route_ok", meta.get("route_ok") is True, meta.get("route_ok"))
    # --- window/gate state (if provided) ---
    if isinstance(window, dict):
        chk("window_open", window.get("is_open") is True, window)

    # --- frozen evaluate_fallback decision ---
    dec = None
    try:
        dec = bf.evaluate_fallback(st, run, ev)
        chk("evaluate_fallback_allow", dec.allow is True,
            {"allow": dec.allow, "reason": dec.reason, "failed_checks": dec.failed_checks[:6]})
        if dec.allow:
            chk("fallback_target_is_backup", dec.target_model == bf.BACKUP_OF.get(st.current_model),
                dec.target_model)
            chk("fallback_target_provider", dec.target_provider == backup_provider,
                dec.target_provider)
            chk("fault_class_switchable", dec.fault_class in bf.SWITCHABLE_FAULTS,
                dec.fault_class)
    except Exception as exc:  # noqa: BLE001 - any unexpected state is fail-closed
        chk("evaluate_fallback_callable", False, "%s:%s" % (type(exc).__name__, exc))

    return {"allow": not reasons, "reasons": reasons, "checks": checks,
            "decision": dec.to_dict() if dec is not None else None}


# ---------------------------------------------------------------------------
# nft readback / phase-2 switch
# ---------------------------------------------------------------------------

def _norm_set_elem(e):
    if isinstance(e, str):
        return str(ipaddress.ip_address(e))
    if isinstance(e, dict):
        if "prefix" in e and isinstance(e["prefix"], dict):
            addr = e["prefix"].get("addr")
            ln = e["prefix"].get("len")
            ip = ipaddress.ip_address(addr)
            if ln in (32, 128):
                return str(ip)
            return "%s/%s" % (ip, ln)
        if "elem" in e:
            return _norm_set_elem(e["elem"])
    return str(e)


def parse_nft_json(out):
    try:
        doc = json.loads(out)
        return doc.get("nftables") if isinstance(doc, dict) else None
    except Exception:
        return None


def table_comments(items):
    out = []
    for it in items or []:
        r = it.get("rule") if isinstance(it, dict) else None
        if isinstance(r, dict):
            c = r.get("comment")
            if c is None:
                # some nft builds keep comment inside expr
                for e in r.get("expr") or []:
                    if isinstance(e, dict) and "comment" in e:
                        c = e["comment"]
            out.append(c)
    return out


def table_set_elems(items, set_name):
    for it in items or []:
        s = it.get("set") if isinstance(it, dict) else None
        if isinstance(s, dict) and s.get("name") == set_name:
            return [_norm_set_elem(x) for x in (s.get("elem") or [])]
    return None


def verify_phase2_table(raw_out, pins_v4, pins_v6):
    """Verify `nft -j list table` output is EXACTLY the phase-2 ruleset semantics.

    Pins are provider-parameterized (P2-B reverse passes SenseNova pins, possibly
    with an EMPTY v6 set). Empty v6 -> the agnes6 set/rule must be ABSENT
    (fail-closed in both directions).
    """
    items = parse_nft_json(raw_out)
    if items is None:
        return False, "nft_json_parse_failed"
    try:
        table = [i["table"] for i in items if "table" in i]
        chain = [i["chain"] for i in items if "chain" in i]
        rules = [i["rule"] for i in items if "rule" in i]
        if not table or not chain:
            return False, "table_or_chain_missing"
        if chain[0].get("hook") != "output" or chain[0].get("policy") != "accept":
            return False, "chain_hook_or_policy_wrong:%s" % chain[0]
        comments = [r.get("comment") for r in rules]
        expected = ["p2a_non_target_accept", "p2a_loopback_accept", "p2a_agnes4_443_accept"]
        if pins_v6:
            expected.append("p2a_agnes6_443_accept")
        expected += ["p2a_reject_tcp", "p2a_reject_other"]
        if comments != expected:
            return False, "phase2_comments_mismatch:%s" % comments
        if "ct" in raw_out and "ct state" in raw_out:
            return False, "ct_state_present"
        got4 = sorted(table_set_elems(items, "agnes4") or [])
        exp4 = sorted(str(ipaddress.ip_address(a)) for a in pins_v4)
        if got4 != exp4:
            return False, "agnes4_elems_mismatch:%s!=%s" % (got4, exp4)
        if pins_v6:
            got6 = sorted(table_set_elems(items, "agnes6") or [])
            exp6 = sorted(str(ipaddress.ip_address(a)) for a in pins_v6)
            if got6 != exp6:
                return False, "agnes6_elems_mismatch:%s!=%s" % (got6, exp6)
        else:
            # empty v6 pin set: the agnes6 set must NOT exist (fail-closed)
            if any(isinstance(i, dict) and isinstance(i.get("set"), dict)
                   and i["set"].get("name") == "agnes6" for i in items):
                return False, "agnes6_set_present_while_pins_empty"
        return True, "phase2_table_ok"
    except Exception as exc:  # noqa: BLE001
        return False, "verify_exception:%s:%s" % (type(exc).__name__, exc)


def verify_phase1_table(raw_out):
    items = parse_nft_json(raw_out)
    if items is None:
        return False, "nft_json_parse_failed"
    comments = table_comments(items)
    if comments != PHASE1_COMMENTS:
        return False, "phase1_comments_mismatch:%s" % comments
    if "p2a_agnes4_443_accept" in raw_out or "p2a_agnes6_443_accept" in raw_out:
        return False, "phase2_rules_in_phase1"
    return True, "phase1_table_ok"


# alias used above (avoid name confusion)
def _render_phase_module():
    """Import the P0-3 verified renderer read-only (never modified here)."""
    import importlib.util
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(os.path.dirname(here), "p2a_fix", "nft_kernel", "render_rules.py")
    spec = importlib.util.spec_from_file_location("_p2a_render_rules", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Phase2EgressGate:
    """Runtime gate object used by the runner/orchestrator and kernel tests."""

    def __init__(self, wid, wuid, agnes_v4, agnes_v6, nft_runner,
                 pins_v4=None, pins_v6=None, forbid_ips=(),
                 expected_primary_failed=3, state_dir=None, backup_provider=None):
        self.wid = wid
        self.wuid = int(wuid)
        self.agnes_v4 = list(agnes_v4)
        self.agnes_v6 = list(agnes_v6)
        if pins_v4 is not None:
            self.agnes_v4 = list(pins_v4)
        if pins_v6 is not None:
            self.agnes_v6 = list(pins_v6)
        # P2-B reverse: backup provider is SenseNova, not Agnes (frozen
        # BACKUP_OF is bidirectional; only this gate check was hardcoded).
        self.backup_provider = backup_provider or "agnes"
        self.nft_runner = nft_runner
        self.forbid_ips = list(forbid_ips)
        self.expected_primary_failed = int(expected_primary_failed)
        self.state_dir = state_dir
        self.table = "p2a_egress_%s" % wid
        self.opened = False
        self.receipt = None
        self.events = []

    # ---- nft helpers ----
    def _run_nft(self, args, input_text=None):
        return self.nft_runner.run_nft(args, input_text=input_text)

    def read_table_json(self):
        r = self._run_nft(["-j", "list", "table", "inet", self.table])
        return r

    def current_table_state(self):
        r = self.read_table_json()
        if r.get("rc") != 0:
            return {"present": False, "raw": None, "comments": None, "err": r.get("err", "")}
        items = parse_nft_json(r.get("out", ""))
        return {"present": True, "raw": r.get("out", ""),
                "comments": table_comments(items) if items is not None else None,
                "items": items}

    def _render(self, phase):
        mod = _render_phase_module()
        return mod.render(phase, self.wid, self.wuid, self.agnes_v4, self.agnes_v6,
                          self.forbid_ips)

    def evaluate(self, state, run, ev, meta=None, window=None):
        out = evaluate_phase2_gate(state, run, ev, meta=meta, window=window,
                                  expected_primary_failed=self.expected_primary_failed,
                                  backup_provider=self.backup_provider)
        self.events.append({"ts": time.time(), "event": "evaluate", "allow": out["allow"],
                            "reasons": out["reasons"]})
        return out

    def apply_phase2_after_gate(self, gate_result):
        """Apply phase-2 ATOMICALLY only if gate_result['allow'] is True.

        Structural fail-closed: a non-allow result OR any failed precheck raises
        Phase2GateRefused BEFORE any nft call is made.
        """
        if not isinstance(gate_result, dict) or gate_result.get("allow") is not True:
            reasons = (gate_result or {}).get("reasons") if isinstance(gate_result, dict) else None
            raise Phase2GateRefused(reasons or ["gate_result_not_allow"])
        try:
            cur = self.current_table_state()
            if not cur["present"]:
                raise Phase2GateRefused(["phase1_table_absent_before_switch"])
            ok1, why1 = verify_phase1_table(cur["raw"])
            if not ok1:
                raise Phase2GateRefused(["pre_switch_table_not_phase1:" + why1])
            text2, meta2 = self._render(2)
            r = self._run_nft(["-f", "-"], input_text=text2)
            if r.get("rc") != 0:
                raise Phase2GateRefused(["nft_apply_phase2_rc_%s:%s" % (r.get("rc"), r.get("err", "")[:200])])
            after = self.read_table_json()
            if after.get("rc") != 0:
                self._rollback_phase1()
                raise Phase2GateRefused(["phase2_readback_failed_after_apply"])
            ok2, why2 = verify_phase2_table(after.get("out", ""), self.agnes_v4, self.agnes_v6)
            if not ok2:
                self._rollback_phase1()
                raise Phase2GateRefused(["phase2_readback_verify_failed:" + why2])
            self.opened = True
            self.receipt = {
                "wid": self.wid, "table": self.table, "phase": 2,
                "rules_sha256": meta2.get("sha256"),
                "agnes_v4": self.agnes_v4, "agnes_v6": self.agnes_v6,
                "wuid": self.wuid, "ts": time.time(),
                "readback_verified": True,
            }
            self.events.append({"ts": time.time(), "event": "phase2_opened",
                                "rules_sha256": meta2.get("sha256")})
            return self.receipt
        except Phase2GateRefused:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise Phase2GateRefused(["switch_exception:%s:%s" % (type(exc).__name__, exc)])

    def _rollback_phase1(self):
        try:
            text1, _ = self._render(1)
            self._run_nft(["-f", "-"], input_text=text1)
        except Exception:  # noqa: BLE001
            pass

    def before_backup_submit(self, state_pre, run1, ev1, meta1=None, window=None,
                             state_dir_extra=None):
        """Runner hook: evaluate + switch phase-2; returns receipt or raises."""
        gr = self.evaluate(state_pre, run1, ev1, meta=meta1, window=window)
        if not gr["allow"]:
            raise Phase2GateRefused(gr["reasons"])
        return self.apply_phase2_after_gate(gr)

    def assert_backup_allowed(self):
        """Called by RealTransport.submit_run just before backup POST. Re-verify live table."""
        if not self.opened or not isinstance(self.receipt, dict):
            raise Phase2GateRefused(["phase2_not_opened_refuse_backup_submit"])
        cur = self.current_table_state()
        if not cur["present"]:
            raise Phase2GateRefused(["phase2_table_missing_refuse_backup_submit"])
        ok, why = verify_phase2_table(cur["raw"], self.agnes_v4, self.agnes_v6)
        if not ok:
            raise Phase2GateRefused(["phase2_live_readback_failed:" + why])
        return True


# ---- DNS pinning helper (item 4 mitigation; optional pre-open verification) ----

def verify_agnes_dns(agnes_v4, agnes_v6, host="apihub.agnes-ai.com", resolver="127.0.0.53",
                     timeout=3.0):
    """Verify live DNS resolution for host stays inside pinned IP sets.

    Returns {"ok": bool, "v4": [...], "v6": [...], "errors": [...]}.
    DNS lookup itself is read-only. Any resolved IP outside pinned sets → ok False.
    """
    errors = []
    got4, got6 = [], []
    try:
        infos = socket.getaddrinfo(host, 443, socket.AF_UNSPEC, socket.SOCK_STREAM)
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "v4": [], "v6": [], "errors": ["getaddrinfo:%s" % exc]}
    for fam, _, _, _, sockaddr in infos:
        ip = sockaddr[0]
        if fam == socket.AF_INET:
            got4.append(ip)
        elif fam == socket.AF_INET6:
            got6.append(ip)
    got4 = sorted(set(got4))
    got6 = sorted(set(got6))
    pin4 = set(str(ipaddress.ip_address(x)) for x in agnes_v4)
    pin6 = set(str(ipaddress.ip_address(x)) for x in agnes_v6)
    if not got4:
        errors.append("no_ipv4_resolved")
    if agnes_v6 and not got6:
        errors.append("no_ipv6_resolved")
    for x in got4:
        if x not in pin4:
            errors.append("resolved_v4_outside_pin:" + x)
    for x in got6:
        if x not in pin6:
            errors.append("resolved_v6_outside_pin:" + x)
    return {"ok": not errors, "v4": got4, "v6": got6, "errors": errors}
