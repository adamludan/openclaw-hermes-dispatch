#!/usr/bin/env python3
"""RC1-F Shadow Mode — 24h Observation Monitor

Collects metrics every 5 minutes for 24 hours.
Read-only observation of Shadow Gateway + Production Hermes.
"""
import subprocess, json, time, os, socket, sys

TS_IP = "100.104.188.93"
KEY = "/root/.openclaw/workspace/downloads/1a298772-46c2-8ca3-8000-0000589cbaad_telecom.pem"
OUT_FILE = "/tmp/shadow_observation.jsonl"
DURATION_HOURS = 24
INTERVAL_SEC = 300  # 5 minutes

def ssh_cmd(cmd):
    return subprocess.run(
        ["ssh", "-i", KEY, "-o", "ConnectTimeout=10", "-o", "StrictHostKeyChecking=no",
         "root@" + TS_IP, cmd],
        capture_output=True, text=True, timeout=15
    )

def check_port(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(2)
    try:
        s.connect(("127.0.0.1", port))
        s.close()
        return True
    except:
        s.close()
        return False

def collect_metrics():
    ts = time.strftime("%Y-%m-%dT%H:%M:%S+08:00")
    metrics = {"timestamp": ts}

    # Shadow Gateway health
    metrics["shadow_gateway_listening"] = check_port(19090)

    # Production Hermes status
    r = ssh_cmd("systemctl is-active hermes-gateway.service; systemctl is-active hermes-worker.service")
    lines = r.stdout.strip().split("\n")
    metrics["prod_gateway_active"] = lines[0] if len(lines) > 0 else "unknown"
    metrics["prod_worker_active"] = lines[1] if len(lines) > 1 else "unknown"

    # Production PIDs
    r = ssh_cmd("pgrep -f 'hermes.*gateway' | head -1; pgrep -f 'hermes.*worker' | head -1")
    pids = r.stdout.strip().split("\n")
    metrics["prod_gateway_pid"] = pids[0] if len(pids) > 0 else None
    metrics["prod_worker_pid"] = pids[1] if len(pids) > 1 else None

    # Memory
    for name, pid_key in [("gateway", "prod_gateway_pid"), ("worker", "prod_worker_pid")]:
        pid = metrics.get(pid_key)
        if pid:
            r = ssh_cmd(f"grep VmRSS /proc/{pid}/status 2>/dev/null")
            metrics[f"prod_{name}_rss_kb"] = r.stdout.strip().split()[1] if r.stdout.strip() else None

    # Disk
    r = ssh_cmd("df -h / | tail -1 | awk '{print $5}'")
    metrics["disk_used_pct"] = r.stdout.strip()

    # Shadow Gateway log tail
    r = ssh_cmd("tail -3 /tmp/shadow_gw.log 2>/dev/null")
    metrics["shadow_log_tail"] = r.stdout.strip()[:200]

    # Shadow Budget Ledger (should be empty/clean)
    r = ssh_cmd("cat /opt/rc1f_gateway/state_shadow/gateway_global_budget.json 2>/dev/null || echo 'no_budget'")
    metrics["shadow_budget"] = r.stdout.strip()[:100]

    return metrics

def main():
    print(f"Starting Shadow Mode observation: {DURATION_HOURS}h, interval={INTERVAL_SEC}s")
    print(f"Output: {OUT_FILE}")

    start = time.time()
    end = start + DURATION_HOURS * 3600
    count = 0

    while time.time() < end:
        try:
            m = collect_metrics()
            with open(OUT_FILE, "a") as f:
                f.write(json.dumps(m) + "\n")
            count += 1
            print(f"  [{count}] {m['timestamp']} gw={m['shadow_gateway_listening']} "
                  f"prod_gw={m['prod_gateway_active']} prod_wk={m['prod_worker_active']} "
                  f"disk={m['disk_used_pct']}")
        except Exception as e:
            print(f"  ERROR: {e}")

        # Sleep until next interval
        remaining = end - time.time()
        sleep_time = min(INTERVAL_SEC, remaining)
        if sleep_time > 0:
            time.sleep(sleep_time)

    print(f"Observation complete: {count} samples collected")
    print(f"Output: {OUT_FILE}")

if __name__ == "__main__":
    main()
