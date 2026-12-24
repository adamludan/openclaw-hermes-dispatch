#!/usr/bin/env python3
"""Recording Mock Provider — saves received payloads to file."""
import json, sys, os
from http.server import HTTPServer, BaseHTTPRequestHandler

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19091
RECORD_FILE = sys.argv[2] if len(sys.argv) > 2 else "/tmp/mock_received_payloads.json"

class MockHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        cl = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(cl) if cl else b'{}'
        payload = json.loads(body) if body else {}
        stream = payload.get("stream", False)
        # Record received payload
        try:
            received = json.load(open(RECORD_FILE)) if os.path.exists(RECORD_FILE) else []
            received.append(payload)
            with open(RECORD_FILE, 'w') as f:
                json.dump(received, f)
        except: pass
        if stream:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for i in range(3):
                chunk = json.dumps({"choices": [{"delta": {"content": "mock response %d" % i}}]}).encode()
                self.wfile.write(hex(len(chunk))[2:].encode() + b'\r\n' + chunk + b'\r\n')
                self.wfile.flush()
            done = b'data: [DONE]\n\n'
            self.wfile.write(hex(len(done))[2:].encode() + b'\r\n' + done + b'\r\n')
            self.wfile.flush()
            self.wfile.write(b'0\r\n\r\n')
            self.wfile.flush()
        else:
            resp = json.dumps({
                "id": "mock-completion",
                "object": "chat.completion",
                "choices": [{"message": {"role": "assistant", "content": "mock response"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            })
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(resp.encode())
    def log_message(self, *a): pass

HTTPServer(('127.0.0.1', PORT), MockHandler).serve_forever()
