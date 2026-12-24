#!/usr/bin/env python3
"""P2-B Mock Provider — HTTP server simulating Agnes/SenseNova API.

Responds to POST /v1/chat/completions with JSON or SSE.
Used for Infrastructure Trial (no real model calls).
"""
import json, sys, time
from http.server import HTTPServer, BaseHTTPRequestHandler

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8443
MODE = sys.argv[2] if len(sys.argv) > 2 else "ok"  # ok | 429 | 500

class MockHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        cl = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(cl) if cl else b'{}'
        payload = json.loads(body) if body else {}
        stream = payload.get("stream", False)

        if MODE == "429":
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": {"message": "rate limited"}}).encode())
            return
        if MODE == "500":
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": {"message": "server error"}}).encode())
            return

        if stream:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            # Send a few SSE chunks
            for i in range(3):
                chunk = json.dumps({
                    "choices": [{"delta": {"content": f"mock response {i}"}}]
                }).encode()
                self.wfile.write(hex(len(chunk))[2:].encode() + b'\r\n' + chunk + b'\r\n')
                self.wfile.flush()
                time.sleep(0.1)
            # SSE [DONE]
            done = b'data: [DONE]\n\n'
            self.wfile.write(hex(len(done))[2:].encode() + b'\r\n' + done + b'\r\n')
            self.wfile.flush()
            # Terminating zero-length chunk for chunked encoding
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

    def log_message(self, *a):
        pass

if __name__ == "__main__":
    server = HTTPServer(("127.0.0.1", PORT), MockHandler)
    print("Mock Provider on 127.0.0.1:%d (mode=%s)" % (PORT, MODE))
    server.serve_forever()
