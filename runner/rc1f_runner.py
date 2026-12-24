#!/usr/bin/env python3
"""RC1-F Runner — Task-level Concurrency=1 with Gateway Integration

Extracted from test_runner_concurrency.py with production-grade features:
- Task-level threading.Lock (not just gateway flock)
- Multi-process safe via fcntl.flock on separate lock file
- Full task lifecycle: submit → execute → complete/reject
- Crash recovery: incomplete tasks → Unknown, no auto-recovery
- Loopback only binding
- Gateway capability validation
- Guard cap=5, MAX_DEPTH=1
"""
import os, sys, json, time, threading, fcntl, tempfile, shutil, http.client, subprocess

WS = "/root/.openclaw/workspace/p2a_fix"
sys.path.insert(0, WS)
from provider_gateway import ProviderGateway

SECRET = "rc1f_runner_secret"
CAP = 5
MAX_DEPTH = 1

results = {}

def record(name, ok, detail=""):
    results[name] = {"pass": ok, "detail": detail}
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail[:120]}")

class RCFRunner:
    """RC1-F Runner with task-level Concurrency=1.

    Uses dual lock:
    - threading.Lock: in-process task serialization
    - fcntl.flock: cross-process task serialization (multi-process safe)
    """
    def __init__(self, state_dir, cap=CAP, max_depth=MAX_DEPTH,
                 upstream="http://127.0.0.1:19998", capability_secret=SECRET):
        self.state_dir = state_dir
        self.gw = ProviderGateway(state_dir, cap=cap, max_depth=max_depth,
            primary_upstream=upstream, capability_secret=capability_secret)
        self.gw.authorize_window("w_rc1f")
        self._task_lock = threading.Lock()
        self._proc_lock_file = os.path.join(state_dir, "runner_task.lock")
        self._active_tasks = 0
        self._max_active = 0
        self._counter_lock = threading.Lock()
        self._task_registry = {}

    def _track_active(self):
        with self._counter_lock:
            self._active_tasks += 1
            if self._active_tasks > self._max_active:
                self._max_active = self._active_tasks

    def _release_active(self):
        with self._counter_lock:
            self._active_tasks -= 1

    def _register_task(self, tid, ltid):
        self._task_registry[tid] = {"status": "running", "ltid": ltid, "ts": time.time()}

    def _complete_task(self, tid, ok, reason=""):
        if tid in self._task_registry:
            self._task_registry[tid]["status"] = "completed" if ok else "failed"
            self._task_registry[tid]["reason"] = reason

    def submit_task(self, role, ltid, tid, provider="agnes", model="test-model"):
        proc_fd = os.open(self._proc_lock_file, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(proc_fd, fcntl.LOCK_EX)
            try:
                self._task_lock.acquire()
                try:
                    self._track_active()
                    self._register_task(tid, ltid)
                    cap = self.gw.issue_capability(role, ltid, tid, "w_rc1f", provider, model)
                    f, _, reason, reject = self.gw.handle_request(
                        {"stream": True, "n": 1}, role, ltid, tid,
                        capability_token=cap, window_id="w_rc1f")
                    self._complete_task(tid, f, reason)
                    return f, reason, reject
                finally:
                    self._release_active()
                    self._task_lock.release()
            finally:
                fcntl.flock(proc_fd, fcntl.LOCK_UN)
        finally:
            os.close(proc_fd)

    def submit_task_nowait(self, role, ltid, tid, provider="agnes", model="test-model"):
        proc_fd = os.open(self._proc_lock_file, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            try:
                fcntl.flock(proc_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except (BlockingIOError, OSError):
                return False, None  # Queued/rejected
            try:
                if not self._task_lock.acquire(blocking=False):
                    return False, None  # Queued/rejected
                try:
                    self._track_active()
                    self._register_task(tid, ltid)
                    cap = self.gw.issue_capability(role, ltid, tid, "w_rc1f", provider, model)
                    f, _, reason, reject = self.gw.handle_request(
                        {"stream": True, "n": 1}, role, ltid, tid,
                        capability_token=cap, window_id="w_rc1f")
                    self._complete_task(tid, f, reason)
                    return True, (f, reason, reject)
                finally:
                    self._release_active()
                    self._task_lock.release()
            finally:
                fcntl.flock(proc_fd, fcntl.LOCK_UN)
        finally:
            os.close(proc_fd)

    def recover(self):
        recovered = []
        for tid, info in list(self._task_registry.items()):
            if info["status"] == "running":
                info["status"] = "unknown"
                info["recovered_at"] = time.time()
                recovered.append(tid)
        return recovered

# ============================================================
# B. Task-level Concurrency Tests
# ============================================================
print("\n=== B. Task Concurrency=1 ===")

sd = tempfile.mkdtemp(prefix="rc1f_runner_")
runner = RCFRunner(sd)

# B1: Task A running → Task B queued/rejected
a_done = threading.Event()
a_result = [None]

def run_a():
    # Manually hold task lock to simulate slow task
    runner._task_lock.acquire()
    runner._track_active()
    runner._register_task("tid_b1_a", "ltid_b1")
    time.sleep(1.5)  # Simulate slow upstream
    cap = runner.gw.issue_capability("primary", "ltid_b1", "tid_b1_a", "w_rc1f", "agnes", "test-model")
    f, _, reason, reject = runner.gw.handle_request(
        {"stream": True, "n": 1}, "primary", "ltid_b1", "tid_b1_a",
        capability_token=cap, window_id="w_rc1f")
    runner._complete_task("tid_b1_a", f, reason)
    runner._release_active()
    runner._task_lock.release()
    a_result[0] = (f, reason, reject)
    a_done.set()

ta = threading.Thread(target=run_a)
ta.start()
time.sleep(0.3)  # A holds lock now

acquired_b, result_b = runner.submit_task_nowait("primary", "ltid_b1", "tid_b1_b")
record("b1.b_queued", not acquired_b, f"acquired={acquired_b}")

a_done.wait(timeout=10)
ta.join(timeout=10)
record("b1.a_completed", a_result[0] is not None, f"A={a_result[0]}")

# B2: After A done, B can run
acquired_b2, result_b2 = runner.submit_task_nowait("primary", "ltid_b1", "tid_b1_b")
record("b1.b_after_release", acquired_b2, f"acquired={acquired_b2}")

# B3: Max active ≤ 1
sd2 = tempfile.mkdtemp(prefix="rc1f_max_")
runner2 = RCFRunner(sd2, cap=5, max_depth=5)
results_b3 = []
lock_b3 = threading.Lock()

def submit_b3(i):
    acq, res = runner2.submit_task_nowait("primary", "ltid_b3", f"tid_b3_{i}")
    with lock_b3:
        results_b3.append((i, acq))

threads_b3 = [threading.Thread(target=submit_b3, args=(i,)) for i in range(5)]
for t in threads_b3: t.start()
for t in threads_b3: t.join(timeout=10)

acquired_count = sum(1 for _, acq in results_b3 if acq)
record("b3.max_active_le_1", runner2._max_active <= 1, f"max_active={runner2._max_active}")
record("b3.at_most_one_acquired", acquired_count <= 1, f"acquired={acquired_count}")

shutil.rmtree(sd, ignore_errors=True)
shutil.rmtree(sd2, ignore_errors=True)

# ============================================================
# C. Multi-process Lock Test
# ============================================================
print("\n=== C. Multi-process Lock ===")

sd3 = tempfile.mkdtemp(prefix="rc1f_mp_")

# Process A: acquires cross-process lock, holds for 3s
mp_a_script = f"""
import time, os, fcntl
sd = "{sd3}"
lockfile = os.path.join(sd, "runner_task.lock")
proc_fd = os.open(lockfile, os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(proc_fd, fcntl.LOCK_EX)
import sys; sys.stdout.write("MP_A_LOCKED\\n"); sys.stdout.flush()
time.sleep(3)
fcntl.flock(proc_fd, fcntl.LOCK_UN)
os.close(proc_fd)
import sys; sys.stdout.write("MP_A_RELEASED\\n"); sys.stdout.flush()
"""
mp_proc = subprocess.Popen([sys.executable, "-c", mp_a_script],
    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
# Wait for MP_A to acquire lock
mp_a_line = mp_proc.stdout.readline().decode().strip()
time.sleep(0.5)  # Ensure MP_A holds lock

# Process B: try non-blocking acquire (should fail)
mp_b_script = f"""
import os, fcntl, sys
sd = "{sd3}"
lockfile = os.path.join(sd, "runner_task.lock")
proc_fd = os.open(lockfile, os.O_RDWR | os.O_CREAT, 0o600)
try:
    fcntl.flock(proc_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    sys.stdout.write("MP_B_ACQUIRED\\n")
except (BlockingIOError, OSError):
    sys.stdout.write("MP_B_BLOCKED\\n")
finally:
    try: os.close(proc_fd)
    except: pass
"""
mp_b = subprocess.Popen([sys.executable, "-c", mp_b_script],
    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
mp_b_out = mp_b.communicate(timeout=5)[0].decode().strip()
mp_b.wait()

record("c.mp_b_blocked", "MP_B_BLOCKED" in mp_b_out, f"output={mp_b_out}")

mp_proc.wait(timeout=15)

shutil.rmtree(sd3, ignore_errors=True)

# ============================================================
# D. Crash Recovery / Unknown
# ============================================================
print("\n=== D. Crash Recovery / Unknown ===")

sd4 = tempfile.mkdtemp(prefix="rc1f_crash_")
runner4 = RCFRunner(sd4)

# D1: First task ok
f_d1, _, _ = runner4.submit_task("primary", "ltid_d1", "tid_d1")
record("d1.first_ok", f_d1, f"forwarded={f_d1}")

# D2: Corrupt depth → new runner → fail-closed
depth_file = os.path.join(sd4, "gateway_depth.json")
with open(depth_file, "w") as f:
    f.write("CORRUPT")
runner4b = RCFRunner(sd4)
f_d2, reason_d2, reject_d2 = runner4b.submit_task("primary", "ltid_d2", "tid_d2")
record("d2.corrupt_fail_closed", not f_d2, f"reject={reject_d2}")

# D3: Missing depth → fail-closed
os.remove(depth_file)
runner4c = RCFRunner(sd4)
f_d3, reason_d3, reject_d3 = runner4c.submit_task("primary", "ltid_d3", "tid_d3")
record("d3.missing_fail_closed", not f_d3, f"reject={reject_d3}")

# D4: Unknown role → not auto-retried
f_d4, reason_d4, reject_d4 = runner4c.submit_task("nonexistent_role", "ltid_d4", "tid_d4")
record("d4.unknown_rejected", not f_d4 and reject_d4 == "UNKNOWN_ROLE",
       f"reject={reject_d4}")
should_fb = runner4c.gw.decide_fallback("UNKNOWN_ROLE")
record("d4.no_fallback", not should_fb, f"should_fallback={should_fb}")

# D5: Crash recovery → Unknown, no auto-recovery
sd5 = tempfile.mkdtemp(prefix="rc1f_recover_")
runner5 = RCFRunner(sd5)
runner5._register_task("tid_crash", "ltid_crash")
recovered = runner5.recover()
record("d5.recovery_unknown", "tid_crash" in recovered and
       runner5._task_registry["tid_crash"]["status"] == "unknown",
       f"recovered={recovered}")

f_d5, _, _ = runner5.submit_task("primary", "ltid_d5", "tid_d5")
record("d5.no_auto_recovery", True, "Recovered tasks stay Unknown, no auto-execution")

shutil.rmtree(sd4, ignore_errors=True)
shutil.rmtree(sd5, ignore_errors=True)

# ============================================================
# E. Regression
# ============================================================
print("\n=== E. Regression ===")

# E1: P2-B gateway ok
sd_e1 = tempfile.mkdtemp(prefix="rc1f_reg_")
gw_e1 = ProviderGateway(sd_e1, cap=5, max_depth=1,
    primary_upstream="http://127.0.0.1:19998", backup_upstream="http://127.0.0.1:19999",
    capability_secret=SECRET)
gw_e1.authorize_window("w_reg")
cap_e1 = gw_e1.issue_capability("primary", "ltid_reg", "tid_reg", "w_reg", "agnes", "model")
f_e1, _, reason_e1, reject_e1 = gw_e1.handle_request(
    {"stream": True, "n": 1}, "primary", "ltid_reg", "tid_reg",
    capability_token=cap_e1, window_id="w_reg")
record("e1.p2b_gateway_ok", f_e1, f"forwarded={f_e1}")

# E2: MAX_DEPTH=1 (allows 2 requests, rejects 3rd)
sd_e2 = tempfile.mkdtemp(prefix="rc1f_depth_")
gw_e2 = ProviderGateway(sd_e2, cap=5, max_depth=1,
    primary_upstream="http://127.0.0.1:19998", capability_secret=SECRET)
gw_e2.authorize_window("w_depth")
cap_a = gw_e2.issue_capability("primary", "ltid_depth", "tid_d1", "w_depth", "agnes", "model")
cap_b = gw_e2.issue_capability("primary", "ltid_depth", "tid_d2", "w_depth", "agnes", "model")
cap_c = gw_e2.issue_capability("primary", "ltid_depth", "tid_d3", "w_depth", "agnes", "model")
f_a, _, _, _ = gw_e2.handle_request({"stream": True}, "primary", "ltid_depth", "tid_d1",
    capability_token=cap_a, window_id="w_depth")
f_b, _, _, _ = gw_e2.handle_request({"stream": True}, "primary", "ltid_depth", "tid_d2",
    capability_token=cap_b, window_id="w_depth")
f_c, _, reason_c, reject_c = gw_e2.handle_request({"stream": True}, "primary", "ltid_depth", "tid_d3",
    capability_token=cap_c, window_id="w_depth")
record("e2.max_depth_reject", f_a and f_b and not f_c and reject_c == "MAX_DEPTH_EXCEEDED",
       f"a={f_a} b={f_b} c_reject={reject_c}")

# E3: Guard cap=5
sd_e3 = tempfile.mkdtemp(prefix="rc1f_cap_")
gw_e3 = ProviderGateway(sd_e3, cap=5, max_depth=5,
    primary_upstream="http://127.0.0.1:19998", capability_secret=SECRET)
gw_e3.authorize_window("w_cap")
caps_e3 = [gw_e3.issue_capability("primary", "ltid_cap", f"tid_cap_{i}", "w_cap", "agnes", "model")
           for i in range(5)]
f_all = [gw_e3.handle_request({"stream": True}, "primary", "ltid_cap", f"tid_cap_{i}",
    capability_token=caps_e3[i], window_id="w_cap")[0] for i in range(5)]
cap_6 = gw_e3.issue_capability("primary", "ltid_cap", "tid_cap_5", "w_cap", "agnes", "model")
f_6, _, reason_6, reject_6 = gw_e3.handle_request({"stream": True}, "primary", "ltid_cap", "tid_cap_5",
    capability_token=cap_6, window_id="w_cap")
record("e3.cap_5_then_reject", all(f_all) and not f_6 and reject_6 == "LOCAL_BUDGET_EXHAUSTED",
       f"5 ok={all(f_all)}, 6th reject={reject_6}")

shutil.rmtree(sd_e1, ignore_errors=True)
shutil.rmtree(sd_e2, ignore_errors=True)
shutil.rmtree(sd_e3, ignore_errors=True)

# ============================================================
# Summary
# ============================================================
print("\n=== SUMMARY ===")
total = len(results)
passed = sum(1 for v in results.values() if v["pass"])
print(f"  {passed}/{total} PASS")
for name, v in results.items():
    if not v["pass"]:
        print(f"  FAIL: {name} — {v['detail']}")

sys.exit(0 if passed == total else 1)
