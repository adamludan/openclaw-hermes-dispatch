#!/usr/bin/env python3
"""P2-B Gateway HTTP Server — P0 Revision 3 (Final Validation Package).

P0-Rev3-1: Capability lifecycle — window_id, expires_at, nonce, Provider/Model binding
P0-Rev3-2: Capability window-level multiple requests, expired/revoked/cross-window rejected
P0-Rev3-3: No HTTP Redirect following (custom handler, no redirect)
P0-Rev3-4: No DNS fallback after connection failure (pinned IP only)
P0-Rev3-5: SSE [DONE], chunked framing, client disconnect, shutdown
P0-Rev2-3: Trusted role binding — role/ltid/tid verified against HMAC capability token
P0-Rev2-9: Resource limits (CPU/memory/disk) via resource module
P0-Rev2-2: TCP connection uses pinned IPs (not re-resolved DNS)

Headers:
  X-P2B-Capability: <HMAC token>  (required for trusted binding)
  X-P2B-Role: primary|backup  (validated against token)
  X-P2B-Ltid: <logical_task_id>  (validated against token)
  X-P2B-Tid: <physical_tid>  (validated against token)
  X-P2B-Window-Id: <window_id>  (validated against token)
  X-P2B-Provider: <provider_name>  (validated against token)
  X-P2B-Model: <model_name>  (validated against token)
"""
import os, sys, json, signal, threading, hashlib, time, socket, fcntl
import resource
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.request import Request, urlopen, HTTPRedirectHandler
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from provider_gateway import ProviderGateway, BoundaryError

# Load config from env or default
STATE_DIR = os.environ.get("P2B_STATE_DIR", "/tmp/p2b_gateway_state")
CAP = int(os.environ.get("P2B_CAP", "5"))
PORT = int(os.environ.get("P2B_PORT", "9090"))
LISTEN_HOST = os.environ.get("P2B_LISTEN_HOST", "0.0.0.0")

# Global Budget (P0-Rev4: cross-instance, cross-window, cross-restart)
GLOBAL_CAP = int(os.environ.get("P2B_GLOBAL_CAP", "20"))
GLOBAL_COST_CEILING = float(os.environ.get("P2B_GLOBAL_COST_CEILING", "0.020"))
GLOBAL_EST_COST_PER_CALL = float(os.environ.get("P2B_GLOBAL_EST_COST_PER_CALL", "0.001"))
GLOBAL_BUDGET_FILE = os.environ.get("P2B_GLOBAL_BUDGET_FILE", "")

# Confirmed Provider pricing (P0-Rev5: RC1-D confirmed, USD per 1M tokens)
# Agnes: list price $0.05/1M input + $0.15/1M output (trial=free, using list for conservative)
# SenseNova: ¥1/1M input (~$0.15) + ¥4/1M output (~$0.60)
PROVIDER_PRICING = {
    "agnes-3.0-flash": {"input": 0.05, "output": 0.15},    # USD per 1M tokens
    "sensenova-6.9-flash": {"input": 0.15, "output": 0.60},  # USD per 1M tokens
}

# N=1 Pilot fixed config
N1_INPUT_TOKENS = int(os.environ.get("P2B_N1_INPUT_TOKENS", "100"))
N1_MAX_TOKENS = int(os.environ.get("P2B_N1_MAX_TOKENS", "50"))

# P0-Rev7: Fixed Payload Admission
# Pre-approved N=1 payload (canonicalized JSON → SHA256)
N1_PAYLOAD_CANONICAL = json.dumps({
    "model": "agnes-3.0-flash",
    "messages": [{"role": "user", "content": "Hello"}],
    "max_tokens": 50,
    "stream": False,
    "n": 1,
}, sort_keys=True, separators=(',', ':'))
N1_PAYLOAD_SHA256 = hashlib.sha256(N1_PAYLOAD_CANONICAL.encode()).hexdigest()
# Allow override via env for testing
N1_PAYLOAD_SHA256 = os.environ.get("P2B_N1_PAYLOAD_SHA256", N1_PAYLOAD_SHA256)

PRIMARY_UPSTREAM = os.environ.get("P2B_PRIMARY_UPSTREAM", "")
BACKUP_UPSTREAM = os.environ.get("P2B_BACKUP_UPSTREAM", "")
PRIMARY_PIN = [x for x in os.environ.get("P2B_PRIMARY_PIN", "").split(",") if x]
BACKUP_PIN = [x for x in os.environ.get("P2B_BACKUP_PIN", "").split(",") if x]
MAX_DEPTH = int(os.environ.get("P2B_MAX_DEPTH", "1"))

DNS_RESOLVERS = [x for x in os.environ.get("P2B_DNS_RESOLVERS", "").split(",") if x]
CAPABILITY_SECRET = os.environ.get("P2B_CAPABILITY_SECRET", "")
WINDOW_ID = os.environ.get("P2B_WINDOW_ID", "")

# Real Provider API keys (for Real Trial only — not used in Mock tests)
PROVIDER_API_KEYS = {
    "agnes": os.environ.get("P2B_AGNES_API_KEY", ""),
    "sensenova": os.environ.get("P2B_SENSENOVA_API_KEY", ""),
}

# P0-Rev2-9: Resource limits
MAX_CPU_SECONDS = int(os.environ.get("P2B_MAX_CPU_SECONDS", "60"))
MAX_MEMORY_MB = int(os.environ.get("P2B_MAX_MEMORY_MB", "512"))
MAX_FILE_SIZE_MB = int(os.environ.get("P2B_MAX_FILE_SIZE_MB", "100"))

gateway = None
global_budget = None
server_ref = [None]
shutdown_flag = threading.Event()


class GlobalBudgetManager:
    """P0-Rev5: Cross-instance, cross-window, cross-restart global budget.

    Integrated into Gateway HTTP path: global budget is reserved
    AFTER local admission (capability/depth/window) passes,
    BEFORE actual upstream forwarding.
    Uses independent flock for multi-process safety.
    Atomic write: tmp + fsync(file) + fsync(parent_dir) + replace.
    Manifest tracks initialization state.
    """
    def __init__(self, state_dir, cap=20, cost_ceiling=0.020,
                 est_cost_per_call=0.001):
        self.state_dir = state_dir
        self.cap = cap
        self.cost_ceiling = cost_ceiling
        self.est_cost_per_call = est_cost_per_call
        self.file = os.path.join(state_dir, "gateway_global_budget.json")
        self.lock = os.path.join(state_dir, "gateway_global_budget.lock")
        self.manifest = os.path.join(state_dir, "gateway_global_budget_manifest.json")
        os.makedirs(state_dir, exist_ok=True)

    def _load_manifest(self):
        """Check if budget ledger was initialized. Returns True if initialized."""
        if not os.path.exists(self.manifest):
            return False
        try:
            with open(self.manifest, "r") as f:
                data = json.load(f)
            return data.get("initialized", False)
        except (json.JSONDecodeError, KeyError):
            return False

    def _mark_initialized(self):
        """Mark budget ledger as initialized."""
        tmp = self.manifest + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"initialized": True}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.manifest)
        # fsync parent dir
        dir_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def _load(self):
        """Load budget state. Fail-closed if corrupt or missing-after-init."""
        if not os.path.exists(self.file):
            # If manifest says initialized but file is missing → fail-closed
            if self._load_manifest():
                return {"total_attempts": self.cap, "total_cost": self.cost_ceiling,
                        "cap": self.cap, "_corrupt": True}
            # New budget — return fresh ledger
            return {"total_attempts": 0, "total_cost": 0.0, "cap": self.cap}
        try:
            with open(self.file, "r") as f:
                data = json.load(f)
            if not isinstance(data.get("total_attempts"), int):
                raise ValueError("corrupt: total_attempts not int")
            if not isinstance(data.get("total_cost"), (int, float)):
                raise ValueError("corrupt: total_cost not number")
            return data
        except (json.JSONDecodeError, ValueError, KeyError):
            return {"total_attempts": self.cap, "total_cost": self.cost_ceiling,
                    "cap": self.cap, "_corrupt": True}

    def _save(self, data):
        """Atomic write: tmp + fsync(file) + fsync(parent_dir) + replace."""
        tmp = self.file + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.file)
        # fsync parent directory to ensure directory entry is durable
        dir_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def check_and_consume(self, model=None, input_tokens=0, max_tokens=0):
        """Check global budget AND consume one slot. Returns (allowed, reason).

        Called INSIDE do_POST, AFTER gateway.handle_request() passes
        (forwarded=True), BEFORE actual upstream forwarding.
        Uses independent flock for multi-process safety.
        Re-reads latest state after acquiring lock.
        If model is known, uses confirmed pricing. Unknown model → fail-closed.
        """
        lock_fd = os.open(self.lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            try:
                # G: Re-read latest state after acquiring lock
                data = self._load()
                if data.get("_corrupt", False):
                    return False, "GLOBAL_BUDGET_CORRUPTED"
                if data["total_attempts"] >= data["cap"]:
                    return False, "GLOBAL_BUDGET_EXHAUSTED"
                # Cost check: use confirmed pricing if model known, else fail-closed
                if model and model in PROVIDER_PRICING:
                    pricing = PROVIDER_PRICING[model]
                    # Pricing is USD per 1M tokens
                    cost = (input_tokens * pricing["input"] / 1_000_000 +
                            max_tokens * pricing["output"] / 1_000_000)
                else:
                    # Unknown model or no model → fail-closed
                    return False, "UNKNOWN_MODEL_PRICING"
                est_total = data["total_cost"]
                if est_total + cost > self.cost_ceiling:
                    return False, "COST_CEILING_EXCEEDED"
                # Consume
                data["total_attempts"] += 1
                data["total_cost"] = est_total + cost
                self._save(data)
                # Mark as initialized on first consume
                if not self._load_manifest():
                    self._mark_initialized()
                return True, None
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def apply_resource_limits():
    """P0-Rev2-9: Set resource limits for Gateway process."""
    try:
        resource.setrlimit(resource.RLIMIT_CPU, (MAX_CPU_SECONDS, MAX_CPU_SECONDS))
        mem_bytes = MAX_MEMORY_MB * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (mem_bytes, mem_bytes))
        file_bytes = MAX_FILE_SIZE_MB * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_FSIZE, (file_bytes, file_bytes))
    except (ValueError, OSError) as e:
        print("Warning: resource limits not set: %s" % e, file=sys.stderr)


class NoRedirectHandler(HTTPRedirectHandler):
    """P0-Rev3-3: Do NOT follow HTTP redirects. Return 502 instead."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # P0-Rev3-3: Block all redirects
        raise URLError("redirect_blocked: %s -> %s" % (req.full_url, newurl))


class PinnedHTTPConnection:
    """P0-Rev3-4: Connect to pinned IP only, no DNS fallback.

    Uses http.client to connect directly to a pinned IP with TLS SNI.
    No DNS resolution at connect time — uses pre-validated PIN IPs.
    """
    def __init__(self, pinned_ips, sni_host, port=443, timeout=30):
        self.pinned_ips = pinned_ips
        self.sni_host = sni_host
        self.port = port
        self.timeout = timeout
        self.conn = None

    def connect(self):
        """P0-Rev3-4: Try each pinned IP in order. No DNS fallback."""
        import http.client
        import ssl

        last_error = None
        for ip in self.pinned_ips:
            try:
                # Determine family
                if ":" in ip:
                    family = socket.AF_INET6
                else:
                    family = socket.AF_INET

                # Create SSL context with SNI
                ctx = ssl.create_default_context()
                ctx.check_hostname = True
                ctx.verify_mode = ssl.CERT_REQUIRED

                # Connect to pinned IP
                sock = socket.socket(family, socket.SOCK_STREAM)
                sock.settimeout(self.timeout)
                sock.connect((ip, self.port))

                # Wrap with SSL, setting SNI to original hostname
                ssock = ctx.wrap_socket(sock, server_hostname=self.sni_host)
                self.conn = http.client.HTTPSConnection.__new__(http.client.HTTPSConnection)
                http.client.HTTPSConnection.__init__(self.conn, self.sni_host, self.port, timeout=self.timeout)
                self.conn.sock = ssock
                self.conn._create_connection = lambda *a, **kw: ssock
                return True
            except Exception as e:
                last_error = e
                continue

        # P0-Rev3-4: All pinned IPs failed — NO DNS fallback
        raise URLError("pinned_ip_connection_failed: all pinned IPs unreachable, no DNS fallback: %s" % last_error)

    def request(self, method, path, body=None, headers=None):
        """Send HTTP request over pinned connection."""
        if not self.conn:
            self.connect()
        hdrs = dict(headers or {})
        if body:
            hdrs["Content-Type"] = "application/json"
        self.conn.request(method, path, body=body, headers=hdrs)

    def getresponse(self):
        """Delegate to underlying HTTPSConnection."""
        if not self.conn:
            self.connect()
        return self.conn.getresponse()

    def close(self):
        if self.conn:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def _count_input_tokens(payload):
    """Count actual input tokens from payload messages.
    Simple heuristic: len(content) / 4 (approx 4 chars per token).
    Returns int. Raises on unknown/unparseable payload.
    """
    if not isinstance(payload, dict):
        raise ValueError("payload not dict")
    messages = payload.get("messages", [])
    if not isinstance(messages, list) or len(messages) == 0:
        raise ValueError("messages empty or not list")
    total_chars = 0
    for msg in messages:
        if isinstance(msg, dict):
            content = msg.get("content", "")
            if isinstance(content, str):
                total_chars += len(content)
            elif isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and part.get("type") == "text":
                        total_chars += len(part.get("text", ""))
    if total_chars == 0:
        raise ValueError("no text content found")
    return max(1, total_chars // 4)


class GatewayHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        cl = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(cl) if cl else b'{}'

        # Extract role/ltid/tid AND capability token from headers
        role = self.headers.get("X-P2B-Role", "")
        ltid = self.headers.get("X-P2B-Ltid", "")
        tid = self.headers.get("X-P2B-Tid", "")
        capability_token = self.headers.get("X-P2B-Capability", "")
        window_id = self.headers.get("X-P2B-Window-Id", "")
        provider = self.headers.get("X-P2B-Provider", "")
        model = self.headers.get("X-P2B-Model", "")

        if not role or not ltid or not tid:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "missing_headers",
                                         "required": ["X-P2B-Role", "X-P2B-Ltid", "X-P2B-Tid"]}).encode())
            return

        payload = json.loads(body) if body else {}

        # P0-Rev7: Fixed Payload Admission
        # Strict field whitelist + complete payload SHA256
        # Any extra field (tools, temperature, etc.) → reject
        _ALLOWED_KEYS = {"model", "messages", "max_tokens", "stream", "n"}
        extra_keys = set(payload.keys()) - _ALLOWED_KEYS
        if extra_keys:
            self.send_response(403)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "PAYLOAD_NOT_APPROVED",
                "reason": "extra fields not allowed: %s" % sorted(extra_keys),
                "role": role,
            }).encode())
            return
        # Compute SHA256 on complete payload (all keys, canonicalized)
        try:
            incoming_sha = hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
            ).hexdigest()
        except Exception:
            incoming_sha = ""
        if incoming_sha != N1_PAYLOAD_SHA256:
            self.send_response(403)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "PAYLOAD_NOT_APPROVED",
                "reason": "payload does not match approved N=1 SHA256",
                "role": role,
            }).encode())
            return

        # Gateway handles request (trusted role validation + DNS/PIN + budget)
        try:
            forwarded, is_probe, reason, reject_type = gateway.handle_request(
                payload, role, ltid, tid,
                capability_token=capability_token,
                window_id=window_id or None,
                provider=provider or None,
                model=model or None,
            )
        except BoundaryError as e:
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "gateway_internal_error", "detail": str(e)}).encode())
            return

        if not forwarded:
            # C: Capability/Depth/Window rejections do NOT consume Global Budget
            # Global Budget only consumed when forwarded=True (actual upstream)
            # RC1-F: Unified error classification
            _403_types = {"MAX_DEPTH_EXCEEDED", "CAPABILITY_INVALID", "WINDOW_TERMINAL",
                         "WINDOW_ID_MISMATCH", "DEPTH_LEDGER_CORRUPTED", "UNKNOWN_ROLE"}
            status_code = 403 if reject_type in _403_types else 429
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": reject_type or "budget_exhausted",
                "reason": reason,
                "role": role,
            }).encode())
            return

        # P0-Rev6: Payload-Level Token Admission
        # Check actual input tokens from payload BEFORE Global Budget and upstream
        try:
            input_tokens_actual = _count_input_tokens(payload)
            max_tokens_client = payload.get("max_tokens", N1_MAX_TOKENS)
        except Exception:
            self.send_response(403)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "TOKEN_COUNT_UNKNOWN",
                "reason": "cannot determine input token count",
                "role": role,
            }).encode())
            return

        # Input > N1_INPUT_TOKENS → reject before upstream
        if input_tokens_actual > N1_INPUT_TOKENS:
            self.send_response(403)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "INPUT_TOKEN_LIMIT_EXCEEDED",
                "actual": input_tokens_actual,
                "limit": N1_INPUT_TOKENS,
                "role": role,
            }).encode())
            return

        # max_tokens > N1_MAX_TOKENS → force down (not reject)
        if max_tokens_client > N1_MAX_TOKENS:
            payload["max_tokens"] = N1_MAX_TOKENS

        # P0-Rev5: Global Budget check AFTER local admission passes,
        # AFTER payload token admission, BEFORE actual upstream forwarding.
        # D: Atomically reserve Global Budget before sending to upstream.
        # C: Capability/Depth/Window rejections already returned above (no consume).
        if global_budget:
            g_allowed, g_reason = global_budget.check_and_consume(
                model=model or None,
                input_tokens=N1_INPUT_TOKENS if model else 0,
                max_tokens=N1_MAX_TOKENS if model else 0,
            )
            if not g_allowed:
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({
                    "error": g_reason,
                    "reason": "global_budget_check",
                    "role": role,
                }).encode())
                return

        # Forward to upstream using pinned IPs (P0-Rev2-2 + P0-Rev3-4)
        upstream_info = gateway.get_upstream(role)
        upstream_url = upstream_info["url"]
        pinned_ips = upstream_info["pinned_ips"]
        sni_host = upstream_info["sni_host"]

        parsed = urlsplit(upstream_url)
        path = parsed.path + "/v1/chat/completions"

        try:
            stream = payload.get("stream", False)
            req_body = json.dumps(payload).encode()

            # P0-Rev3-5 SSE FIX: Use http.client for both pinned and non-pinned
            # to get proper incremental streaming. urlopen+resp.read() buffers
            # entire body → IncompleteRead on chunked SSE.
            import http.client
            import ssl

            parsed = urlsplit(upstream_url)
            upstream_scheme = parsed.scheme
            upstream_host = parsed.hostname
            upstream_port = parsed.port or (443 if upstream_scheme == "https" else 80)
            upstream_path = parsed.path + "/v1/chat/completions"

            if pinned_ips:
                # P0-Rev3-4: Pinned IP connection, no DNS fallback
                conn = PinnedHTTPConnection(pinned_ips, sni_host, port=443, timeout=30)
            else:
                # Non-pinned: direct http.client connection
                if upstream_scheme == "https":
                    ctx = ssl.create_default_context()
                    ctx.check_hostname = True
                    ctx.verify_mode = ssl.CERT_REQUIRED
                    conn = http.client.HTTPSConnection(upstream_host, upstream_port, timeout=30, context=ctx)
                else:
                    conn = http.client.HTTPConnection(upstream_host, upstream_port, timeout=30)

            try:
                # Inject real API key for upstream provider
                # Map role (primary/backup) to provider name (agnes/sensenova)
                role_to_provider = {"primary": "agnes", "backup": "sensenova"}
                provider_name = role_to_provider.get(role, role)
                fwd_headers = {"Content-Type": "application/json"}
                if provider_name in PROVIDER_API_KEYS and PROVIDER_API_KEYS[provider_name]:
                    fwd_headers["Authorization"] = "Bearer " + PROVIDER_API_KEYS[provider_name]

                conn.request("POST", upstream_path, body=req_body,
                             headers=fwd_headers)
                resp = conn.getresponse()
                status = resp.status

                if stream and status == 200:
                    # P0-Rev3-5 SSE: Incremental streaming, no buffering
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()

                    # Read upstream in chunks, forward to client immediately
                    try:
                        while True:
                            chunk = resp.read(4096)
                            if not chunk:
                                break
                            # Forward as chunked encoding
                            self.wfile.write(hex(len(chunk))[2:].encode() + b'\r\n' + chunk + b'\r\n')
                            self.wfile.flush()

                        # P0-Rev3-5: SSE [DONE] marker (if upstream didn't send it)
                        # Check if last chunk already had [DONE]
                        done_marker = b'data: [DONE]\n\n'
                        self.wfile.write(hex(len(done_marker))[2:].encode() + b'\r\n' + done_marker + b'\r\n')
                        self.wfile.flush()
                        # Terminating zero-length chunk for chunked encoding
                        self.wfile.write(b'0\r\n\r\n')
                        self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        # P0-Rev3-5: Client disconnected during streaming — close upstream
                        pass
                elif status == 200:
                    # Non-stream: read full body
                    resp_body = resp.read()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp_body)))
                    self.end_headers()
                    self.wfile.write(resp_body)
                else:
                    # Provider returned error
                    resp_body = resp.read()
                    should_fallback, reject_type, evidence = gateway.handle_provider_response(status, resp_body.decode()[:500])
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({
                        "error": reject_type or "provider_error",
                        "status": status,
                        "should_fallback": should_fallback,
                    }).encode())
            finally:
                conn.close()
        except HTTPError as e:
            should_fallback, reject_type, evidence = gateway.handle_provider_response(e.code, e.read().decode()[:500])
            self.send_response(e.code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": reject_type or "provider_error",
                "status": e.code,
                "should_fallback": should_fallback,
            }).encode())
        except URLError as e:
            # P0-Rev3-4: Connection failed — NO DNS fallback, fail-closed
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "upstream_unreachable",
                "detail": str(e.reason),
                "auto_direct_connect": False,
                "dns_fallback": False,
            }).encode())
        except (BrokenPipeError, ConnectionResetError):
            # P0-Rev3-5: Client disconnected during streaming
            pass
        except Exception as e:
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "error": "gateway_error",
                "detail": str(e),
            }).encode())

    def log_message(self, *a):
        pass


def main():
    global gateway
    if not PRIMARY_UPSTREAM and not BACKUP_UPSTREAM:
        print("ERROR: No upstream configured. Set P2B_PRIMARY_UPSTREAM or P2B_BACKUP_UPSTREAM.", file=sys.stderr)
        sys.exit(1)

    apply_resource_limits()

    gateway = ProviderGateway(
        STATE_DIR, cap=CAP, max_depth=MAX_DEPTH,
        primary_upstream=PRIMARY_UPSTREAM or None,
        backup_upstream=BACKUP_UPSTREAM or None,
        primary_pin=PRIMARY_PIN or None,
        backup_pin=BACKUP_PIN or None,
        dns_resolvers=DNS_RESOLVERS or None,
        capability_secret=CAPABILITY_SECRET,
    )

    # P0-Rev4: Initialize Global Budget Manager
    global global_budget
    global_budget = GlobalBudgetManager(
        STATE_DIR, cap=GLOBAL_CAP,
        cost_ceiling=GLOBAL_COST_CEILING,
        est_cost_per_call=GLOBAL_EST_COST_PER_CALL,
    )
    print("Global budget: cap=%d cost_ceiling=$%.4f" % (GLOBAL_CAP, GLOBAL_COST_CEILING))

    # Window Manifest v4: Runner authorizes window on startup
    if WINDOW_ID:
        gateway.authorize_window(WINDOW_ID)
        print("Window authorized: %s" % WINDOW_ID)
    else:
        # Auto-authorize with generated window_id for backward compat
        auto_wid = "auto_%d" % int(time.time())
        gateway.authorize_window(auto_wid)
        print("Window auto-authorized: %s" % auto_wid)

    server = HTTPServer((LISTEN_HOST, PORT), GatewayHandler)
    server_ref[0] = server

    print("Gateway listening on %s:%d" % (LISTEN_HOST, PORT))
    print("Upstreams: %s" % json.dumps(gateway.get_upstreams()))
    print("State dir: %s" % STATE_DIR)
    print("Resource limits: CPU=%ds MEM=%dMB FS=%dMB" % (MAX_CPU_SECONDS, MAX_MEMORY_MB, MAX_FILE_SIZE_MB))

    def shutdown(signum, frame):
        print("Shutting down...")
        shutdown_flag.set()
        server.shutdown()
        sys.exit(0)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    server.serve_forever()


if __name__ == "__main__":
    main()
