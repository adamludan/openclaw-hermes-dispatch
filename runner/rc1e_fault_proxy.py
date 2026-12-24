#!/usr/bin/env python3
"""RC1-E Fault Proxy — intercepts Agnes requests, returns 502 for configured tasks."""
import os, json, threading
from http.server import HTTPServer, BaseHTTPRequestHandler

# Tasks that should trigger primary failure
FAIL_TASKS = {"A2", "B13"}

class FaultProxy(BaseHTTPRequestHandler):
    def do_POST(self):
        cl = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(cl) if cl else b'{}'
        try:
            payload = json.loads(body)
        except:
            payload = {}
        
        # Extract task identifier from body or headers
        task_id = ""
        # Check for X-P2B-Task header (injected by runner)
        task_id = self.headers.get("X-P2B-Task", "")
        
        if task_id in FAIL_TASKS:
            # Return 502 to simulate primary failure
            self.send_response(502)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"error": "simulated_primary_failure", "task": task_id}).encode())
            return
        
        # Forward to real Agnes
        import http.client, ssl
        conn = http.client.HTTPSConnection("apihub.agnes-ai.com", 443, timeout=30)
        fwd_headers = {"Content-Type": "application/json"}
        api_key = os.environ.get("P2B_AGNES_API_KEY", "")
        if api_key:
            fwd_headers["Authorization"] = "Bearer " + api_key
        conn.request("POST", "/v1/chat/completions", body=body, headers=fwd_headers)
        resp = conn.getresponse()
        resp_body = resp.read()
        self.send_response(resp.status)
        for h, v in resp.getheaders():
            if h.lower() not in ('transfer-encoding', 'connection'):
                self.send_header(h, v)
        self.end_headers()
        self.wfile.write(resp_body)
    
    def log_message(self, *a): pass

if __name__ == "__main__":
    port = int(os.environ.get("FAULT_PROXY_PORT", "19091"))
    server = HTTPServer(('127.0.0.1', port), FaultProxy)
    print(f"Fault proxy on {port}, fail_tasks={FAIL_TASKS}")
    server.serve_forever()
