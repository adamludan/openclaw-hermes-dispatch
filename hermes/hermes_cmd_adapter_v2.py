#!/usr/bin/env python3
"""Hermes → Command Worker adapter (D1-2B-3B-4, cmdparse2 wired in).

Standalone replacement for the `bash` that Hermes' terminal backend looks up.
It never executes anything itself:

  * it recognises one of the three real Hermes wrapper shapes,
  * extracts **only** the text inside `eval '<cmd>'` (the user command),
  * lexes that text into an argv array,
  * forwards the argv array to the Command Worker over its AF_UNIX socket.

The Command Worker does the actual execve. No shell is ever spawned by us, and
the original command string is never handed to anything that would interpret it.

A `state_snapshot` call (Hermes' 14-line session bootstrap) is **not** a command
and is **not** reported as success: it returns EXIT_SNAPSHOT_DELEGATED so Hermes
takes its own documented failure path (`_snapshot_ready=False` → `bash -l` per
command). Pretending it succeeded would leave Hermes with an empty snapshot and a
dead secret pipe. See plans/2026-12-21-d1-2b-3b4-adapter-integration-report.md.

Usage (mirrors bash, for the forms Hermes actually emits):

    hermes_cmd_adapter.py -c '<command string>'
    hermes_cmd_adapter.py -l -c '<command string>'
    hermes_cmd_adapter.py -lc '<command string>'

Diagnostics:

    hermes_cmd_adapter.py --parse '<command string>'   # show argv, do not run
    hermes_cmd_adapter.py --kind  '<command string>'   # show shape only
    hermes_cmd_adapter.py --status <id>                # reconcile a lost response
    hermes_cmd_adapter.py --cancel <id>

Exit codes: the child's own rc is passed through. Adapter-level failures use
shell conventions so Hermes surfaces them the way it already understands them:
125 transport/worker failure, 126 policy denial, 127 state-snapshot delegated
(not executed), 124 timeout, 143 cancelled.
"""

import json
import os
import signal
import socket
import sys
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cmdparse2 as cmdparse  # noqa: E402

SOCK = os.environ.get("CW_SOCKET", "/run/command-worker/worker.sock")
SANDBOX = os.environ.get("CW_SANDBOX", "/srv/command-worker/sandbox")
DEFAULT_TIMEOUT = int(os.environ.get("CW_TIMEOUT", "30"))
MAX_TIMEOUT = 300
CONNECT_TIMEOUT = 10

EXIT_TRANSPORT = 125
EXIT_DENIED = 126
EXIT_SNAPSHOT_DELEGATED = 127
EXIT_TIMEOUT = 124
EXIT_CANCELLED = 143

POLICY_ERRORS = {
    "command_not_allowlisted", "argv0_contains_slash", "argv0_has_path",
    "path_outside_sandbox", "symlink_escape", "symlink_rejected",
    "args_not_permitted", "too_many_args", "arg_charset_rejected",
    "flag_rejected", "shell_string_rejected", "path_missing",
    "argv_not_array", "argv_element_not_string", "argv_element_too_long",
    "argv_nul_byte", "bad_id", "bad_cwd", "bad_timeout", "bad_max_output",
    "timeout_out_of_range", "cwd_outside_sandbox", "cwd_changed_during_validation",
    "arg_control_char", "allowlist_error", "id_conflict",
    "concurrency_limit_exceeded", "peer_uid_not_allowed", "request_not_object",
    "command_not_materialised",
}

_current = {"id": None}


def _err(msg):
    sys.stderr.write(msg.rstrip("\n") + "\n")
    sys.stderr.flush()


def _connect():
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(CONNECT_TIMEOUT)
    s.connect(SOCK)
    return s


def rpc(req, retries=1):
    """One request, one response. A transport failure is retried with the SAME id,
    so the worker's idempotency store prevents a double execution."""
    last = None
    for attempt in range(retries + 1):
        try:
            s = _connect()
            try:
                s.sendall(json.dumps(req).encode() + b"\n")
                buf = b""
                while b"\n" not in buf:
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    buf += chunk
            finally:
                s.close()
            if not buf:
                raise OSError("empty response")
            return json.loads(buf.split(b"\n", 1)[0])
        except (OSError, ValueError) as exc:
            last = exc
            if attempt < retries:
                continue
    raise OSError(f"command worker unreachable: {last}")


def _on_signal(signum, _frame):
    rid = _current.get("id")
    if rid:
        try:
            rpc({"op": "cancel", "id": rid}, retries=0)
        except OSError:
            pass
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except OSError:
        pass
    # os._exit: a plain sys.exit() here gets unwound through the socket code and can
    # land on the wrong status; this guarantees the caller sees exactly 143.
    os._exit(EXIT_CANCELLED)


def emit(res):
    """Mirror Hermes: it runs with stderr=STDOUT, so both streams go to stdout."""
    out = res.get("stdout", "")
    err = res.get("stderr", "")
    if out:
        sys.stdout.write(out)
    if err:
        sys.stdout.write(err)
    sys.stdout.flush()


def classify(argv):
    """Parse without executing. Returns the cmdparse2 result dict."""
    return cmdparse.parse_any(argv)


def main(argv):
    if not argv:
        _err("hermes_cmd_adapter: no arguments")
        return EXIT_DENIED

    if argv[0] in ("--parse", "--kind"):
        # the remainder is either a spawn argv (`-l -c <string>`) or a bare
        # command string; a single non-flag argument is read as the string.
        rest = argv[1:]
        if len(rest) == 1 and not rest[0].startswith("-"):
            rest = ["-c", rest[0]]
        try:
            parsed = classify(rest)
        except cmdparse.ParseError as exc:
            _err(f"REJECT {exc.code}: {cmdparse.sanitize(str(exc.detail))}")
            return EXIT_DENIED
        if argv[0] == "--kind":
            parsed = {k: parsed[k] for k in ("kind", "login", "nonce", "segments")}
        print(json.dumps(parsed, ensure_ascii=False))
        return 0

    if argv[0] == "--status":
        if len(argv) < 2:
            _err("usage: --status <id>")
            return EXIT_DENIED
        try:
            res = rpc({"op": "status", "id": argv[1]}, retries=0)
        except OSError as exc:
            _err(f"adapter: {exc}")
            return EXIT_TRANSPORT
        print(json.dumps(res, ensure_ascii=False))
        return 0

    if argv[0] == "--cancel":
        if len(argv) < 2:
            _err("usage: --cancel <id>")
            return EXIT_DENIED
        try:
            res = rpc({"op": "cancel", "id": argv[1]}, retries=0)
        except OSError as exc:
            _err(f"adapter: {exc}")
            return EXIT_TRANSPORT
        print(json.dumps(res, ensure_ascii=False))
        return 0

    # ---- bash-compatible invocation ----
    try:
        parsed = classify(argv)
    except cmdparse.ParseError as exc:
        _err(f"adapter: refused ({exc.code}): {cmdparse.sanitize(str(exc.detail))}")
        _err("adapter: unknown wrapper or unsupported shell syntax is rejected, "
             "never executed and never handed to a shell")
        return EXIT_DENIED

    if parsed["kind"] == "state_snapshot":
        # NOT a success. Hermes' own init_session() turns a non-zero rc into
        # `_snapshot_ready = False` and falls back to `bash -l` per command; that
        # is a documented, tested degradation. Faking rc=0 here would leave an
        # empty snapshot file and an unread secret pipe behind.
        _err("adapter: state_snapshot delegated to host shell, not executed here")
        _err(f"adapter: (nonce {parsed.get('nonce')}, segments "
             f"{','.join(parsed.get('segments') or [])})")
        return EXIT_SNAPSHOT_DELEGATED

    rid = os.environ.get("CW_ID") or str(uuid.uuid4())
    _current["id"] = rid
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    req = {"id": rid, "argv": parsed["argv"], "cwd": SANDBOX,
           "timeout_s": max(1, min(DEFAULT_TIMEOUT, MAX_TIMEOUT))}
    try:
        res = rpc(req)
    except OSError as exc:
        _err(f"adapter: {exc} (request id {rid})")
        return EXIT_TRANSPORT
    finally:
        _current["id"] = None

    if "error" in res:
        code = res["error"]
        _err(f"adapter: denied ({code}): {res.get('detail', '')}")
        return EXIT_DENIED if code in POLICY_ERRORS else EXIT_TRANSPORT

    emit(res)
    if res.get("killed"):
        reason = res.get("reason")
        if reason == "timeout":
            _err(f"adapter: killed after {res.get('duration_ms')} ms (timeout)")
            return EXIT_TIMEOUT
        if reason == "output_limit":
            _err("adapter: output limit reached, command killed")
            return 1
        _err(f"adapter: cancelled ({reason})")
        return EXIT_CANCELLED
    return int(res.get("rc", 0)) & 0xFF


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
