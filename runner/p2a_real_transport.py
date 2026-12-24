#!/usr/bin/env python3
"""Tokyo-only real transport for the single approved RC1-C P2-A logical task."""
import datetime as dt
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request

import bidi_fallback as bf
import remote_task_helper as rh
import fcntl

TERMINAL = frozenset(("completed", "failed", "cancelled", "interrupted"))


class BudgetLedger:
    """Reserve → Execute → Reconcile budget admission.

    Shared cap=5 across primary+backup. Pre-submit try_reserve,
    post-execute reconcile. Unknown keeps reserved. No reset on fallback.
    Persisted, atomic (fcntl.flock + fsync). Guard 5 independent.
    """

    def __init__(self, state_dir, cap=5):
        self.state_dir = state_dir
        self.cap = cap
        self.ledger_file = os.path.join(state_dir, "budget_ledger.json")
        os.makedirs(state_dir, exist_ok=True)
        self._load()

    def _load(self):
        if os.path.exists(self.ledger_file):
            with open(self.ledger_file, 'r') as f:
                data = json.load(f)
            self.cap = data.get("cap", self.cap)
            self.entries = data.get("entries", {})
        else:
            self.entries = {}
            self._save()

    def _save(self):
        with open(self.ledger_file, 'w') as f:
            json.dump({"cap": self.cap, "entries": self.entries}, f)
            f.flush()
            os.fsync(f.fileno())

    def _total_reserved(self):
        return sum(e.get("reserved", 0) for e in self.entries.values())

    def try_reserve(self, role, predicted, logical_task_id, physical_tid):
        """Pre-submit: reserve predicted API attempts. Atomic check+increment.
        Binds role + logical_task_id + physical_tid for traceability.
        Returns True if allowed, False if over cap.
        """
        with open(self.ledger_file, 'r+') as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                data = json.load(f)
                cap = data.get("cap", self.cap)
                entries = data.get("entries", {})
                key = "%s:%s:%s" % (role, logical_task_id, physical_tid)
                total_reserved = sum(e.get("reserved", 0) for e in entries.values())
                if total_reserved + predicted > cap:
                    return False
                if key not in entries:
                    entries[key] = {"reserved": 0, "actual": 0, "probes": 0,
                                  "status": "reserved", "role": role,
                                  "logical_task_id": logical_task_id,
                                  "physical_tid": physical_tid}
                entries[key]["reserved"] += predicted
                entries[key]["status"] = "reserved"
                data["entries"] = entries
                f.seek(0)
                json.dump(data, f)
                f.truncate()
                f.flush()
                os.fsync(f.fileno())
                self.entries = entries
                return True
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)

    def reconcile(self, role, logical_task_id, physical_tid, run_id, actual, probes=0):
        """Post-execution: reconcile actual API attempts and probe count.
        Strict binding: role + logical_task_id + physical_tid + run_id.
        Rejects: unknown run_id, duplicate reconcile, cross-binding.
        """
        with open(self.ledger_file, 'r+') as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                data = json.load(f)
                entries = data.get("entries", {})
                key = "%s:%s:%s" % (role, logical_task_id, physical_tid)
                if key not in entries:
                    raise BoundaryError("reconcile_unknown_key:%s" % key)
                entry = entries[key]
                # Strict run_id binding: must match existing or be new (first reconcile)
                existing_run = entry.get("run_id")
                if existing_run is not None:
                    if existing_run != run_id:
                        raise BoundaryError("reconcile_run_id_mismatch:have=%s_got=%s" % (existing_run, run_id))
                    raise BoundaryError("reconcile_duplicate:%s" % run_id)
                # Cross-binding check: role/tid must match
                if entry.get("role") != role:
                    raise BoundaryError("reconcile_role_mismatch:have=%s_got=%s" % (entry.get("role"), role))
                if entry.get("logical_task_id") != logical_task_id:
                    raise BoundaryError("reconcile_ltid_mismatch")
                if entry.get("physical_tid") != physical_tid:
                    raise BoundaryError("reconcile_tid_mismatch")
                entry["actual"] = actual
                entry["probes"] = probes
                entry["status"] = "reconciled"
                entry["run_id"] = run_id
                entry["wire_level_enforced"] = False
                if actual > entry.get("reserved", 0):
                    entry["budget_overrun"] = True
                data["entries"] = entries
                f.seek(0)
                json.dump(data, f)
                f.truncate()
                f.flush()
                os.fsync(f.fileno())
                self.entries = entries
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)

    def get_total(self):
        with open(self.ledger_file, 'r') as f:
            fcntl.flock(f, fcntl.LOCK_SH)
            try:
                data = json.load(f)
                entries = data.get("entries", {})
                reserved = sum(e.get("reserved", 0) for e in entries.values())
                actual = sum(e.get("actual", 0) for e in entries.values())
                probes = sum(e.get("probes", 0) for e in entries.values())
                return reserved, actual, probes
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)

    def can_submit(self):
        reserved, _, _ = self.get_total()
        return reserved < self.cap


class BoundaryError(RuntimeError):
    pass


class BudgetExhausted(BoundaryError):
    """Raised when budget reservation would exceed cap before submit."""
    pass


class RouteAssertionError(BoundaryError):
    """Final route/body mismatch; local infrastructure fault, never fallback-worthy."""


# Direction-parameterized roles (Kimi-approved P2-B parameterization, 2026-12-23).
# P2-A defaults are preserved exactly: primary sensenova via fault alias p2a_sn_fault,
# backup agnes. P2-B reverse runs set env:
#   P2A_PRIMARY_MODEL / P2A_BACKUP_MODEL / P2A_FAULT_ALIAS /
#   P2A_PRIMARY_REAL_PROVIDER / P2A_BACKUP_REAL_PROVIDER.
def _env(k, d):
    return os.environ.get(k, d)

PRIMARY_MODEL = _env("P2A_PRIMARY_MODEL", "sensenova-6.9-flash")
BACKUP_MODEL = _env("P2A_BACKUP_MODEL", "agnes-3.0-flash")
FAULT_ALIAS = _env("P2A_FAULT_ALIAS", "p2a_sn_fault")
PRIMARY_REAL_PROVIDER = _env("P2A_PRIMARY_REAL_PROVIDER", "sensenova")
BACKUP_REAL_PROVIDER = _env("P2A_BACKUP_REAL_PROVIDER", "agnes")
# Unified role profile (Kimi-approved micro-patch 2026-12-23): defaults = P2-A.
BACKUP_DNS_HOST = _env("P2A_BACKUP_DNS_HOST", "apihub.agnes-ai.com")
BACKUP_BASE_URL = _env("P2A_BACKUP_BASE_URL", "https://apihub.agnes-ai.com/v1")
BACKUP_PROVIDERS = frozenset((BACKUP_REAL_PROVIDER, "custom:" + BACKUP_REAL_PROVIDER))

ROUTE_BY_ROLE = {
    "primary": {"provider": FAULT_ALIAS, "model": PRIMARY_MODEL},
    "backup": {"provider": BACKUP_REAL_PROVIDER, "model": BACKUP_MODEL},
}
# The frozen request builder emits the registry provider. It is an accepted input,
# never an allowed final route; submit_run rewrites it before serialization.
ALLOWED_INPUT_PROVIDERS = {
    "primary": frozenset((PRIMARY_REAL_PROVIDER, FAULT_ALIAS)),
    "backup": frozenset((BACKUP_REAL_PROVIDER,)),
}
ADAPTER_SANDBOX = "/srv/command-worker/sandbox"
HERMES_VISIBLE_WORKDIR = "/srv/command-worker"


def remap_terminal_workspace(body):
    """Keep Hermes' local cwd enterable; the adapter still pins execution to the sandbox.

    This is the P0-2 minimal fix: no OS ACL/mode/whitelist/Landlock change. The
    frozen builder names ADAPTER_SANDBOX, but Hermes must chdir there before it can
    invoke the shim. Its parent is traversable by the worker, while the adapter's
    request independently sets cwd=ADAPTER_SANDBOX.
    """
    normalized = dict(body)
    raw_input = normalized.get("input")
    if not isinstance(raw_input, str):
        return normalized
    try:
        spec = json.loads(raw_input)
    except Exception as exc:
        raise RouteAssertionError("input_spec_not_json:%s" % type(exc).__name__)
    if not isinstance(spec, dict):
        raise RouteAssertionError("input_spec_not_object")
    workspace = spec.get("workspace")
    if workspace is None:
        return normalized
    if workspace not in (ADAPTER_SANDBOX, HERMES_VISIBLE_WORKDIR):
        raise RouteAssertionError("unexpected_terminal_workspace:%s" % workspace)
    spec["workspace"] = HERMES_VISIBLE_WORKDIR
    normalized["input"] = json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return normalized


def provider_error_binding_ok(run, physical_tid, crosscheck, agent_log_summary,
                             tool_summary, sandbox_changes, internal_fallback):
    """P0-2: server-side run.output may be trusted as a Provider error ONLY when every
    binding condition holds. Kimi-approved 2026-12-23. Never trust output blindly."""
    if run.get("status") != "failed":
        return False
    if run.get("session_id") != physical_tid or run.get("physical_tid") != physical_tid:
        return False
    cc = crosscheck or {}
    if cc.get("proxy_attempts") != 3 or cc.get("proxy_unattributed") != 0:
        return False
    als = agent_log_summary or {}
    if als.get("api_fail") != 3:
        return False
    fails = als.get("fail_samples") or []
    if not any("503" in str(s) for s in fails):
        return False
    ts = tool_summary or {}
    if ts.get("tool_calls") not in (0, None):
        return False
    if sandbox_changes:
        return False
    if internal_fallback:
        return False
    if "503" not in str(run.get("output") or ""):
        return False
    return True


def _json_object_without_duplicate_keys(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise RouteAssertionError("duplicate_json_key:%s" % key)
        out[key] = value
    return out


def assert_final_post_route(body_bytes, expected_role, target_url,
                            target_kind="hermes_runs", expected_proxy_base=None):
    """Validate the exact bytes and URL immediately before any HTTP/socket send.

    target_kind=hermes_runs validates POST /v1/runs to the isolated loopback API.
    target_kind=model_provider is available for a direct-provider sender: primary
    must use the exact loopback fault-proxy base, backup the fixed backup-provider
    endpoint (BACKUP_BASE_URL, env-parameterized; P2-A default = Agnes).
    """
    route = ROUTE_BY_ROLE.get(expected_role)
    if route is None:
        raise RouteAssertionError("unknown_role:%s" % expected_role)
    if not isinstance(body_bytes, (bytes, bytearray)):
        raise RouteAssertionError("final_body_not_bytes")
    try:
        body = json.loads(bytes(body_bytes).decode("utf-8"),
                          object_pairs_hook=_json_object_without_duplicate_keys)
    except RouteAssertionError:
        raise
    except Exception as exc:
        raise RouteAssertionError("invalid_final_json:%s" % type(exc).__name__)
    if not isinstance(body, dict):
        raise RouteAssertionError("final_body_not_object")
    for key in ("provider", "model"):
        if body.get(key) != route[key]:
            raise RouteAssertionError("final_%s_mismatch:%r!=%r" % (key, body.get(key), route[key]))
    try:
        parsed = urllib.parse.urlsplit(target_url)
        port = parsed.port
    except Exception:
        raise RouteAssertionError("invalid_target_url")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise RouteAssertionError("target_url_has_credentials_query_or_fragment")
    if target_kind == "hermes_runs":
        if (parsed.scheme, parsed.hostname, parsed.path) != ("http", "127.0.0.1", "/v1/runs"):
            raise RouteAssertionError("hermes_submit_not_loopback_runs:%s" % target_url)
        if port is None:
            raise RouteAssertionError("hermes_submit_port_missing")
    elif target_kind == "model_provider":
        if expected_role == "primary":
            if not expected_proxy_base:
                raise RouteAssertionError("primary_proxy_base_missing")
            expected = expected_proxy_base.rstrip("/") + "/chat/completions"
            if target_url != expected or parsed.scheme != "http" or parsed.hostname != "127.0.0.1":
                raise RouteAssertionError("primary_not_exact_loopback_proxy:%s" % target_url)
        else:
            expected = BACKUP_BASE_URL.rstrip("/") + "/chat/completions"
            if target_url != expected:
                raise RouteAssertionError("backup_not_exact_%s:%s" % (BACKUP_REAL_PROVIDER, target_url))
    else:
        raise RouteAssertionError("unknown_target_kind:%s" % target_kind)
    return body


def normalize_run_submission(physical_tid, primary_tid, backup_tid, model, provider, body):
    """Validate upstream role/model/provider, then force the sole allowed final route."""
    if physical_tid == primary_tid and physical_tid.endswith("-p0"):
        role = "primary"
    elif physical_tid == backup_tid and physical_tid.endswith("-b1"):
        role = "backup"
    else:
        raise RouteAssertionError("unknown_role_or_tid:%s" % physical_tid)
    route = ROUTE_BY_ROLE[role]
    if not isinstance(body, dict):
        raise RouteAssertionError("request_body_not_object")
    if model != route["model"] or body.get("model") != route["model"]:
        raise RouteAssertionError("upstream_model_role_mismatch")
    if provider != body.get("provider") or provider not in ALLOWED_INPUT_PROVIDERS[role]:
        raise RouteAssertionError("upstream_provider_role_mismatch:%s" % provider)
    normalized = dict(body)
    normalized["provider"] = route["provider"]
    normalized["model"] = route["model"]
    return normalized, role


class RealTransport:
    _predicted_attempts = {"primary": 3, "backup": 3}
    run_id_to_tid = {}
    budget_ledger = None

    def __init__(self, ltid, primary_tid, backup_tid, proxy, expected_proxy_base,
                 state_dir, guard_since_byte, heartbeat, reset_info):
        self.ltid = ltid
        self.primary_tid = primary_tid
        self.backup_tid = backup_tid
        self.tids = [primary_tid, backup_tid]
        self.proxy = proxy
        self.expected_proxy_base = expected_proxy_base
        self.state_dir = state_dir
        self.guard_since_byte = int(guard_since_byte)
        self.heartbeat = heartbeat
        self.guard_history = []
        self.submit_records = []
        self.posts = {}
        self.snapshots = {}
        self.offsets = {}
        self.logical_registry = os.path.join(state_dir, "logical_registry.json")
        self.proxy_count_base = proxy.injected_hits_by_logical.get(ltid, 0)
        self.proxy_attempt_base = proxy.injected_attempts_by_logical.get(ltid, 0)
        self.proxy_probe_base = proxy.injected_probes_by_logical.get(ltid, 0)
        self.proxy_unattributed_base = proxy.injected_unattributed_by_logical.get(ltid, 0)
        self.logical_allowance = None
        self.reset_info = reset_info or {}
        self.closed_boundary = False
        self.phase2_gate = None
        # BudgetLedger: Reserve → Execute → Reconcile budget admission
        self.budget_ledger = BudgetLedger(state_dir, cap=5)

    def window_remaining_s(self):
        return rh.window_info()[1]

    def window_duration_s(self):
        w, _ = rh.window_info()
        try:
            created = dt.datetime.strptime(w["OPENED_AT"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
            expires = dt.datetime.strptime(w["EXPIRES_AT"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
            return (expires - created).total_seconds()
        except Exception:
            try:
                return float(w.get("DEADLINE_S", "0"))
            except Exception:
                return 0.0

    def window_is_open(self):
        gi = rh.gate_info()
        w, rem = rh.window_info()
        return bool(gi["gate_state"] == "open" and w and rem is not None and rem > 0 and not gi["halt_present"])

    def worker_pids(self):
        out = []
        for u in ("hermes-worker", "command-worker"):
            r = subprocess.run(["systemctl", "show", u, "-p", "MainPID", "--value"], capture_output=True, text=True, timeout=10)
            try:
                out.append(int(r.stdout.strip()))
            except Exception:
                out.append(0)
        return tuple(out)

    def read_shim_count(self):
        try:
            return int(open(rh.SHIM_CNT).read().strip() or 0)
        except Exception:
            return 0

    def snapshot_sandbox(self):
        snap = rh.snapshot_only()
        # Orchestrator calls this exactly once immediately before each submit.
        self.snapshots["pending"] = snap
        return snap

    def read_audit_offset(self):
        n = rh.line_count(rh.AUDIT)
        self.offsets["pending_audit"] = n
        return n

    def has_prior_logical_state(self, logical_task_id):
        return os.path.exists(self.logical_registry)

    def register_logical_task(self, logical_task_id, primary_model):
        if logical_task_id != self.ltid or os.path.exists(self.logical_registry):
            raise BoundaryError("duplicate_or_wrong_logical_task")
        fd = os.open(self.logical_registry, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump({"logical_task_id": logical_task_id, "primary_model": primary_model,
                       "tids": self.tids, "created_at": time.time()}, f)

    def set_logical_api_allowance(self, logical_task_id, rem_budget):
        if logical_task_id != self.ltid:
            raise BoundaryError("wrong_logical_budget_id")
        self.logical_allowance = int(rem_budget)

    def _guard(self, tids=None):
        tids = tids or self.tids
        g = rh.rg.evaluate_guard(rh.AGENT_LOG, tids, cap=5, since_byte=self.guard_since_byte,
                                 batch_tids=self.tids, batch_since_byte=self.guard_since_byte,
                                 token_cap=80000)
        rec = {"ts": time.time(), "tids": list(tids), "ok": g.get("ok"),
               "api_ok": g.get("api_ok"), "api_failed": g.get("api_failed"),
               "api_total": g.get("api_requests_total"), "reason": g.get("reason")}
        self.guard_history.append(rec)
        return g

    def _safety(self):
        self.heartbeat()
        g = self._guard()
        gi = rh.gate_info()
        if not g.get("ok"):
            raise BoundaryError("runtime_guard:" + str(g.get("reason")))
        if gi["halt_present"] or gi["latch_text"]:
            raise BoundaryError("HALT_or_latch_present")
        w, rem = rh.window_info()
        if not w or rem is None or rem <= 0 or gi["gate_state"] != "open":
            raise BoundaryError("window_closed_or_expired")
        return g

    hermes_runs_url = "http://127.0.0.1:8642/v1/runs"

    @staticmethod
    def _serialize_post_body(body):
        return json.dumps(body).encode()

    def submit_run(self, physical_tid, session_id, model, provider, body):
        if physical_tid not in self.tids or session_id != physical_tid:
            raise BoundaryError("unexpected_physical_tid_or_session")
        if any(r["physical_tid"] == physical_tid for r in self.submit_records):
            raise BoundaryError("duplicate_submit_refused")
        if physical_tid == self.backup_tid:
            gate = getattr(self, "phase2_gate", None)
            if gate is None:
                raise BoundaryError("phase2_gate_missing_refuse_backup")
            try:
                gate.assert_backup_allowed()
            except Exception as exc:
                raise BoundaryError("phase2_gate_refused:%s" % exc)
        # BudgetLedger: pre-submit reservation (fail-closed: None → reject)
        role = "primary" if physical_tid == self.primary_tid else "backup"
        predicted = self._predicted_attempts.get(role, 3)
        if self.budget_ledger is None:
            raise BoundaryError("budget_ledger_not_initialized_fail_closed")
        if not self.budget_ledger.try_reserve(role, predicted, self.ltid, physical_tid):
            raise BudgetExhausted("budget_reserve_%s_predicted_%d_exceeds_cap" % (role, predicted))
        self._safety()
        snap = self.snapshots.pop("pending", None)
        audit_off = self.offsets.pop("pending_audit", None)
        if snap is None or audit_off is None:
            raise BoundaryError("missing_pre_submit_snapshot_or_offset")
        before_file = os.path.join(self.state_dir, "before_%s.json" % physical_tid)
        with open(before_file, "w") as f:
            json.dump(snap, f)
        off = {"agent_log_size": os.path.getsize(rh.AGENT_LOG),
               "audit_lines": int(audit_off), "shim_log_lines": rh.line_count(rh.SHIM_LOG),
               "alerts_lines": rh.line_count(rh.ALERTS)}
        pre = {"tid": physical_tid, "ts_epoch": time.time(), "offsets": off,
               "before_file": before_file, "reset": {"restored_ok": True,
               "shas_now": self.reset_info.get("shas_now") or {},
               "note": "outer primary reset only; backup inherits without reset"},
               "s1_missing_absent": not os.path.exists(os.path.join(rh.SANDBOX, "s1_missing.txt")),
               "s1_written_absent": not os.path.exists(os.path.join(rh.SANDBOX, "s1_written.txt"))}
        with open("/tmp/p1_pre_%s.json" % physical_tid, "w") as f:
            json.dump(pre, f)
        rec = {"physical_tid": physical_tid, "session_id": session_id,
               "requested_model": model, "requested_provider": provider,
               "submitted_at": time.time(), "accepted": False}
        self.submit_records.append(rec)
        try:
            body, role = normalize_run_submission(
                physical_tid, self.primary_tid, self.backup_tid, model, provider, body)
            body = remap_terminal_workspace(body)
            # Serialize once, then validate these exact bytes at the final send point.
            # _serialize_post_body is intentionally a seam for tamper/regression tests.
            data = self._serialize_post_body(body)
            assert_final_post_route(data, role, self.hermes_runs_url, "hermes_runs")
            rec.update({"model": body["model"], "provider": body["provider"]})
            req = urllib.request.Request(self.hermes_runs_url, data=data, method="POST",
                headers={"Authorization": "Bearer " + rh.api_key(), "Content-Type": "application/json",
                         "Idempotency-Key": physical_tid})
        except RouteAssertionError as exc:
            rec.update({"error_type": type(exc).__name__, "local_outcome": "local_infra_route_assertion",
                        "non_fallback": True, "retry_allowed": False})
            return {"accepted": False, "local_outcome": "local_infra_route_assertion",
                    "error": str(exc), "non_fallback": True, "retry_allowed": False}
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                res = json.loads(r.read().decode() or "{}")
            rid = res.get("run_id")
            rec.update({"accepted": bool(rid), "run_id": rid, "http_status": 200})
            if rid:
                self.run_id_to_tid[rid] = physical_tid
            return {"accepted": bool(rid), "run_id": rid} if rid else {
                "accepted": False, "local_outcome": "submit_error", "error": "no_run_id"}
        except Exception as e:
            rec.update({"accepted": False, "error_type": type(e).__name__})
            return {"accepted": False, "local_outcome": "submit_error",
                    "error": "submit_unconfirmed_%s" % type(e).__name__}

    def _get_run(self, run_id):
        req = urllib.request.Request("http://127.0.0.1:8642/v1/runs/" + run_id,
                                     headers={"Authorization": "Bearer " + rh.api_key()})
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode() or "{}")

    def _enrich(self, tid, run_id, rj):
        out = dict(rj)
        out.update({"run_id": run_id, "physical_tid": tid, "local_outcome": "terminal",
                    "error": rj.get("error") or "", "turn_exit_reason": rj.get("turn_exit_reason") or ""})
        try:
            con = sqlite3.connect("file:%s?mode=ro" % rh.STATE_DB, uri=True, timeout=10)
            row = con.execute("SELECT model_config FROM sessions WHERE id=?", (tid,)).fetchone()
            con.close()
            mc = json.loads(row[0]) if row and row[0] else {}
            gr = mc.get("gateway_runtime") or {}
        except Exception:
            gr = {}
        out["gateway_runtime"] = gr
        out["served_model"] = gr.get("model") or rj.get("model")
        out["served_base_url"] = gr.get("base_url")
        out["served_provider"] = gr.get("provider") or rj.get("provider")
        out["internal_fallback_active"] = bool(gr.get("fallback_active"))
        if tid == self.primary_tid:
            out.update({"used_route_alias": FAULT_ALIAS, "expected_proxy_base": self.expected_proxy_base})
        return out

    def await_terminal(self, run_id):
        # Strict run_id → physical_tid mapping (no submit_records[-1])
        if run_id not in self.run_id_to_tid:
            return {"run_id": run_id, "status": "unknown", "local_outcome": "unknown_run_id",
                    "error": "run_id_not_in_mapping_fail_closed"}
        tid = self.run_id_to_tid[run_id]
        t0 = time.time()
        while True:
            self._safety()
            if time.time() - t0 > 300:
                return {"run_id": run_id, "status": "unknown", "local_outcome": "poll_timeout",
                        "error": "local_poll_timeout_no_retry"}
            try:
                rj = self._get_run(run_id)
            except Exception as e:
                self.heartbeat()
                time.sleep(2)
                if time.time() - t0 > 300:
                    return {"run_id": run_id, "status": "unknown", "local_outcome": "poll_timeout",
                            "error": "poll_get_failed_%s" % type(e).__name__}
                continue
            if rj.get("status") in TERMINAL:
                # BudgetLedger: post-execution reconciliation (strict binding)
                role = "primary" if tid == self.primary_tid else "backup"
                try:
                    actual = self.count_api_calls(run_id, tid)
                    probes = 0
                    if tid == self.primary_tid:
                        probes = (self.proxy.injected_probes_by_logical.get(self.ltid, 0)
                                 - self.proxy_probe_base)
                    self.budget_ledger.reconcile(role, self.ltid, tid, run_id, actual, probes)
                except BoundaryError as exc:
                    # Reconcile failure: fail-closed, don't release budget
                    pass  # Guard 5 catches it
                except Exception:
                    pass  # non-BoundaryError: still fail-closed
                return self._enrich(tid, run_id, rj)
            time.sleep(2)

    def count_api_calls(self, run_id, physical_tid):
        g = self._guard([physical_tid])
        n = g.get("api_requests_total")
        if not isinstance(n, int):
            raise BoundaryError("guard_count_unavailable")
        if physical_tid == self.primary_tid:
            per = (g.get("per_tid") or {}).get(physical_tid) or {}
            delta = self.proxy.injected_hits_by_logical.get(self.ltid, 0) - self.proxy_count_base
            attempts = (self.proxy.injected_attempts_by_logical.get(self.ltid, 0)
                        - self.proxy_attempt_base)
            probes = (self.proxy.injected_probes_by_logical.get(self.ltid, 0)
                      - self.proxy_probe_base)
            unattributed = (self.proxy.injected_unattributed_by_logical.get(self.ltid, 0)
                            - self.proxy_unattributed_base)
            self.proxy_crosscheck = {physical_tid: {
                "proxy_injected_delta": delta,
                "proxy_attempts": attempts, "proxy_probes": probes,
                "proxy_unattributed": unattributed,
                "guard_total_for_tid": n, "guard_ok": per.get("ok"), "guard_fail": per.get("fail")}}
        return n

    def collect_evidence(self, physical_tid, run_id, session_id, audit_off, before_manifest,
                         shim_before, state, run):
        po = rh.mode_post(physical_tid, run_id)
        self.posts[physical_tid] = po
        ev = dict(po.get("fe_checks") or {})
        rr = po.get("run_record") or {}
        if rr:
            run.update({k: rr.get(k) for k in ("output", "error", "turn_exit_reason", "usage", "status") if k in rr})
            # P0-2: only surface server-side output as a trusted Provider error when every
            # binding condition holds (status/tid binding, agent.log 3x503, proxy attempts==3,
            # unattributed==0, zero tools/side effects, no internal fallback). Otherwise the
            # output stays untrusted and classification must stay fail-closed.
            if not run.get("error") and run.get("output"):
                trusted = provider_error_binding_ok(
                    run, physical_tid, self.proxy_crosscheck.get(physical_tid),
                    po.get("agent_log_slice"), po.get("tool_summary"),
                    ev.get("sandbox_changes"), run.get("internal_fallback_active"))
                if trusted:
                    run["error"] = str(run["output"])
                else:
                    run["provider_error_untrusted_output"] = True
        run["evidence_extra"] = {"guard_task_summary": po.get("guard_task_summary"),
            "agent_log_summary": po.get("agent_log_slice"), "db_info": po.get("db"),
            "tool_summary": po.get("tool_summary"), "audit": po.get("audit"),
            "shim": po.get("shim"), "sandbox_after": po.get("sandbox_after"),
            "sandbox_changes": ev.get("sandbox_changes"),
            "new_crit_sec": (po.get("safety") or {}).get("new_crit_or_sec")}
        return ev

    def final_guard_check(self):
        g = self._guard()
        return g
