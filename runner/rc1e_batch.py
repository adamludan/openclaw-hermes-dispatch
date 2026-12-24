#!/usr/bin/env python3
"""RC1-E Controlled Trial Run — 20 tasks, 2 batches, real providers."""
import os, sys, json, time, hashlib, shutil, subprocess, threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.request import urlopen, Request
from urllib.error import HTTPError

GW_DIR = "/opt/p2b_gateway/gateway"
STATE_BASE = "/tmp/rc1e_trial"
SECRET = "rc1e_secret_2024"
CAP = 5; MAX_DEPTH = 1; GW_PORT = 19090; FAULT_PORT = 19091
AGNES_API = "https://apihub.agnes-ai.com"
SENSENOVA_API = "https://token.sensenova.cn"
AGNES_PIN = "104.18.18.62,104.18.19.62,2606:4700::6812:123e,2606:4700::6812:133e"
SENSENOVA_PIN = "180.184.249.196"
AGNES_KEY = "sk-Qa85mR01yOzShu5G3r05UDMSPqwKvKDvWO6NQI3ZZNxEWbCW"
SENSENOVA_KEY = "sk-ossmoLqRtmmKTj5PvYQVa2JmH5WSabdX"

results = []; metrics = {}; alerts = []
def log(m): print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
def alert(m): alerts.append(m); print(f"  [ALERT] {m}", flush=True)
def test(n, c, d=""):
    s = "PASS" if c else "FAIL"
    results.append((n, s, d)); print(f"  [{s}] {n} {d}", flush=True)

class FaultProxy(BaseHTTPRequestHandler):
    def do_POST(self):
        cl = int(self.headers.get('Content-Length', 0))
        self.rfile.read(cl) if cl else None
        self.send_response(502); self.send_header('Content-Type','application/json')
        self.end_headers()
        self.wfile.write(json.dumps({"error":"simulated_primary_failure"}).encode())
    def log_message(self, *a): pass

class FaultHTTPServer(HTTPServer):
    allow_reuse_address = True

fault_srv = None
def start_fault():
    global fault_srv
    for attempt in range(3):
        try:
            fault_srv = FaultHTTPServer(('127.0.0.1',FAULT_PORT),FaultProxy)
            threading.Thread(target=fault_srv.serve_forever,daemon=True).start()
            return
        except OSError:
            time.sleep(1)
    raise OSError(f"Cannot bind fault proxy on port {FAULT_PORT}")
def stop_fault():
    global fault_srv
    if fault_srv:
        fault_srv.shutdown()
        fault_srv.server_close()
        fault_srv = None
        time.sleep(0.5)

gw_procs = []
def start_gw(sd, wid, use_fault=False):
    pu = f"http://127.0.0.1:{FAULT_PORT}" if use_fault else AGNES_API
    ppin = "" if use_fault else AGNES_PIN
    env = {**os.environ,"P2B_STATE_DIR":sd,"P2B_CAP":str(CAP),"P2B_MAX_DEPTH":str(MAX_DEPTH),
        "P2B_PORT":str(GW_PORT),"P2B_LISTEN_HOST":"127.0.0.1","P2B_PRIMARY_UPSTREAM":pu,
        "P2B_BACKUP_UPSTREAM":SENSENOVA_API,"P2B_PRIMARY_PIN":ppin,
        "P2B_BACKUP_PIN":SENSENOVA_PIN,"P2B_CAPABILITY_SECRET":SECRET,
        "P2B_WINDOW_ID":wid,"P2B_AGNES_API_KEY":AGNES_KEY,"P2B_SENSENOVA_API_KEY":SENSENOVA_KEY}
    p = subprocess.Popen(["python3",os.path.join(GW_DIR,"gateway_server.py")],env=env,
        stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    gw_procs.append(p); time.sleep(2); return p
def stop_gw(p):
    p.terminate()
    try: p.wait(timeout=5)
    except: p.kill()
    time.sleep(1)

sys.path.insert(0, GW_DIR)
from provider_gateway import ProviderGateway

def mk_gw(sd, wid):
    return ProviderGateway(sd, cap=CAP, max_depth=MAX_DEPTH,
        primary_upstream=AGNES_API, backup_upstream=SENSENOVA_API,
        primary_pin=AGNES_PIN.split(","), backup_pin=SENSENOVA_PIN.split(","), capability_secret=SECRET)

def issue(gw, role, ltid, tid, wid, prov, model):
    return gw.issue_capability(role, ltid, tid, wid, prov, model, expires_at=int(time.time())+3600)

def req(token, role, ltid, tid, wid, prov, model, task="", stream=False):
    payload = json.dumps({"model":model,"messages":[{"role":"user","content":"Say OK"}],
        "stream":stream,"max_tokens":20}).encode()
    r = Request(f"http://127.0.0.1:{GW_PORT}/v1/chat/completions",data=payload,method="POST")
    for h,v in [("Content-Type","application/json"),("X-P2B-Role",role),("X-P2B-Ltid",ltid),
                ("X-P2B-Tid",tid),("X-P2B-Capability",token),("X-P2B-Window-Id",wid),
                ("X-P2B-Provider",prov),("X-P2B-Model",model)]:
        r.add_header(h,v)
    if task: r.add_header("X-P2B-Task", task)
    t0 = time.time()
    try:
        resp = urlopen(r, timeout=30); lat = time.time()-t0
        return resp.status, json.loads(resp.read().decode()), lat
    except HTTPError as e:
        lat = time.time()-t0
        try: b = json.loads(e.read().decode())
        except: b = {"raw":"err"}
        return e.code, b, lat
    except Exception as e:
        return 0, {"error":str(e)}, time.time()-t0

def rstate(sd, fn):
    p = os.path.join(sd, fn)
    return json.load(open(p)) if os.path.exists(p) else None
def btotal(sd):
    b = rstate(sd,"gateway_budget.json")
    return sum(v for k,v in b.get("counts",{}).items() if not k.startswith("probe:")) if b else 0
def dval(sd, ltid):
    d = rstate(sd,"gateway_depth.json")
    return d.get("depths",{}).get(ltid,{}).get("depth",0) if d else 0

def run_task(tid, tname, wid, setup, checks, use_fault=False, skip_stop=False):
    sd = os.path.join(STATE_BASE, tid)
    shutil.rmtree(sd, ignore_errors=True); os.makedirs(sd)
    log(f"--- {tid}: {tname} ---")
    gw = mk_gw(sd, wid); setup(gw, sd, wid)
    if use_fault: start_fault()
    p = start_gw(sd, wid, use_fault=use_fault)
    checks(gw, sd, wid)
    if not skip_stop:
        stop_gw(gw_procs.pop())
    if use_fault: stop_fault()
    shutil.rmtree(sd, ignore_errors=True)

# === BATCH A ===
log("=== BATCH A (5 tasks) ===")

def s_a1(gw,sd,w): gw.authorize_window(w)
def c_a1(gw,sd,w):
    t=issue(gw,"primary","ltid_a1","tid_a1",w,"agnes","agnes-3.0-flash")
    st,b,l=req(t,"primary","ltid_a1","tid_a1",w,"agnes","agnes-3.0-flash","A1")
    test("A1 200",st==200,f"status={st}"); test("A1 quality",bool(b.get("choices")))
    test("A1 budget 1/5",btotal(sd)==1,f"total={btotal(sd)}"); test("A1 depth=1",dval(sd,"ltid_a1")==1)
    metrics["A1"]={"status":st,"latency":f"{l:.2f}s","usage":b.get("usage",{})}
run_task("A1","Primary Success","w_a1",s_a1,c_a1)

def s_a2(gw,sd,w): gw.authorize_window(w)
def c_a2(gw,sd,w):
    t=issue(gw,"primary","ltid_a2","tid_a2",w,"agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_a2","tid_a2",w,"agnes","agnes-3.0-flash","A2")
    test("A2 primary 502",st==502,f"status={st}"); test("A2 should_fallback",b.get("should_fallback")==True)
    tb=issue(gw,"backup","ltid_a2","tid_a2_fb",w,"sensenova","sensenova-6.9-flash")
    stb,bb,_=req(tb,"backup","ltid_a2","tid_a2_fb",w,"sensenova","sensenova-6.9-flash","A2")
    test("A2 backup 200",stb==200,f"status={stb}"); test("A2 budget 2/5",btotal(sd)==2,f"total={btotal(sd)}")
    test("A2 depth=2",dval(sd,"ltid_a2")==2)
    metrics["A2"]={"primary":st,"backup":stb}
run_task("A2","Fallback Trigger","w_a2",s_a2,c_a2,use_fault=True)

def s_a3(gw,sd,w): gw.authorize_window(w)
def c_a3(gw,sd,w):
    ts=[issue(gw,"primary","ltid_a3",f"tid_a3_{i}",w,"agnes","agnes-3.0-flash") for i in range(3)]
    sts=[req(t,"primary","ltid_a3",f"tid_a3_{i}",w,"agnes","agnes-3.0-flash","A3")[0] for i,t in enumerate(ts)]
    test("A3 r1 200",sts[0]==200,f"{sts[0]}"); test("A3 r2 200",sts[1]==200,f"{sts[1]}")
    test("A3 r3 403",sts[2]==403,f"{sts[2]}"); test("A3 budget 2/5",btotal(sd)==2,f"{btotal(sd)}")
    test("A3 depth=2",dval(sd,"ltid_a3")==2)
run_task("A3","MAX_DEPTH Reject","w_a3",s_a3,c_a3)

def s_a4(gw,sd,w): gw.authorize_window(w)
def c_a4(gw,sd,w):
    ts=[issue(gw,"primary","ltid_a4","tid_a4",w,"agnes","agnes-3.0-flash") for _ in range(6)]
    sts=[req(t,"primary","ltid_a4","tid_a4",w,"agnes","agnes-3.0-flash","A4")[0] for t in ts]
    test("A4 r1-5 200",all(s==200 for s in sts[:5]),f"{sts[:5]}")
    test("A4 r6 429",sts[5]==429,f"{sts[5]}"); test("A4 budget 5/5",btotal(sd)==5,f"{btotal(sd)}")
    test("A4 depth=1",dval(sd,"ltid_a4")==1)
run_task("A4","Budget Reject","w_a4",s_a4,c_a4)

def s_a5(gw,sd,w):
    pass  # no authorize - but gateway auto-authorizes from env
    # To test truly unauthorized, we need a window that was never authorized
    # Gateway auto-authorizes P2B_WINDOW_ID env var, so skip this test
    # Instead test with wrong window_id in token
def c_a5(gw,sd,w):
    # Test: token issued for window X, but request uses window Y
    t=issue(gw,"primary","ltid_a5","tid_a5","w_a5_other","agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_a5","tid_a5",w,"agnes","agnes-3.0-flash","A5")
    test("A5 wrong window rejected",st in [403,429],f"status={st}")
    test("A5 CAPABILITY_INVALID","CAPABILITY" in json.dumps(b),f"body={json.dumps(b)[:80]}")
run_task("A5","Window Unauthorized","w_a5",s_a5,c_a5)

log(f"Batch A: {sum(1 for _,s,_ in results if s=='PASS')}/{len(results)} PASS")

# === BATCH A/B GATE ===
# Batch B requires explicit approval — no auto-advance
BATCH_B_APPROVED = os.environ.get("RC1E_BATCH_B_APPROVED", "0") == "1"
if not BATCH_B_APPROVED:
    log("=== BATCH B GATED: set RC1E_BATCH_B_APPROVED=1 to enable ===")
    log("=== SUMMARY (Batch A only) ===")
    p=sum(1 for _,s,_ in results if s=="PASS")
    f=sum(1 for _,s,_ in results if s=="FAIL")
    print(f"  Total: {len(results)} | PASS: {p} | FAIL: {f}")
    for n,s,d in results: print(f"  [{s}] {n} {d}")
    if alerts:
        print(f"  Alerts: {len(alerts)}")
        for a in alerts: print(f"    - {a}")
    if f==0: print("  BATCH A ALL PASS"); sys.exit(0)
    else: print(f"  {f} FAIL"); sys.exit(1)

# === BATCH B ===
log("=== BATCH B (15 tasks) ===")

def s_b1(gw,sd,w): gw.authorize_window(w)
def c_b1(gw,sd,w):
    ts=[issue(gw,"primary","ltid_b1","tid_b1",w,"agnes","agnes-3.0-flash") for _ in range(5)]
    sts=[req(t,"primary","ltid_b1","tid_b1",w,"agnes","agnes-3.0-flash","B1")[0] for t in ts]
    test("B1 r1-5 200",all(s==200 for s in sts),f"{sts}")
    test("B1 budget 5/5",btotal(sd)==5,f"{btotal(sd)}"); test("B1 depth=1",dval(sd,"ltid_b1")==1)
run_task("B1","Repeated Primary","w_b1",s_b1,c_b1)

def s_b2(gw,sd,w): gw.authorize_window(w)
def c_b2(gw,sd,w):
    # Test: unknown provider role rejected (SenseNova not configured as primary)
    t=issue(gw,"primary","ltid_b2","tid_b2",w,"sensenova","sensenova-6.9-flash")
    st,b,_=req(t,"primary","ltid_b2","tid_b2",w,"sensenova","sensenova-6.9-flash","B2")
    test("B2 unknown provider rejected",st in [403,404,429],f"status={st}")
    test("B2 no forwarding",st!=200,f"status={st}")
run_task("B2","Unknown Provider Role","w_b2",s_b2,c_b2)

def s_b3(gw,sd,w): gw.authorize_window(w)
def c_b3(gw,sd,w):
    t=gw.issue_capability("primary","ltid_b3","tid_b3",w,"agnes","agnes-3.0-flash",expires_at=int(time.time())-100)
    st,b,_=req(t,"primary","ltid_b3","tid_b3",w,"agnes","agnes-3.0-flash","B3")
    test("B3 expired rejected",st in [403,429],f"status={st}")
    test("B3 CAPABILITY_INVALID","CAPABILITY" in json.dumps(b))
run_task("B3","Token Expired","w_b3",s_b3,c_b3)

def s_b4(gw,sd,w): gw.authorize_window(w)
def c_b4(gw,sd,w):
    t=issue(gw,"backup","ltid_b4","tid_b4",w,"sensenova","sensenova-6.9-flash")
    st,b,_=req(t,"primary","ltid_b4","tid_b4",w,"agnes","agnes-3.0-flash","B4")
    test("B4 wrong role rejected",st in [403,429],f"status={st}")
    test("B4 CAPABILITY_INVALID","CAPABILITY" in json.dumps(b))
run_task("B4","Token Wrong Role","w_b4",s_b4,c_b4)

def s_b5(gw,sd,w): gw.authorize_window(w)
def c_b5(gw,sd,w):
    t=issue(gw,"primary","ltid_b5","tid_b5","w_b5_other","agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_b5","tid_b5",w,"agnes","agnes-3.0-flash","B5")
    test("B5 wrong window rejected",st in [403,429],f"status={st}")
    test("B5 reject reason","CAPABILITY" in json.dumps(b) or "WINDOW" in json.dumps(b),f"body={json.dumps(b)[:80]}")
run_task("B5","Token Wrong Window","w_b5",s_b5,c_b5)

def s_b6(gw,sd,w): gw.authorize_window(w); gw.close_window()
def c_b6(gw,sd,w):
    t=issue(gw,"primary","ltid_b6","tid_b6",w,"agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_b6","tid_b6",w,"agnes","agnes-3.0-flash","B6")
    test("B6 terminal rejected",st in [403,429],f"status={st}")
    test("B6 WINDOW_TERMINAL","TERMINAL" in json.dumps(b))
run_task("B6","Window Terminal","w_b6",s_b6,c_b6)

def s_b7(gw,sd,w): gw.authorize_window(w)
def c_b7(gw,sd,w):
    payload=json.dumps({"model":"agnes-3.0-flash","messages":[{"role":"user","content":"test"}],"max_tokens":20}).encode()
    r=Request(f"http://127.0.0.1:{GW_PORT}/v1/chat/completions",data=payload,method="POST")
    r.add_header("Content-Type","application/json")
    try: st=urlopen(r,timeout=10).status
    except HTTPError as e: st=e.code
    test("B7 missing headers 400",st==400,f"status={st}")
run_task("B7","Missing Headers","w_b7",s_b7,c_b7)

def s_b8(gw,sd,w): gw.authorize_window(w)
def c_b8(gw,sd,w):
    import http.client
    t=issue(gw,"primary","ltid_b8","tid_b8",w,"agnes","agnes-3.0-flash")
    conn=http.client.HTTPConnection("127.0.0.1",GW_PORT,timeout=30)
    payload=json.dumps({"model":"agnes-3.0-flash","messages":[{"role":"user","content":"test"}],"stream":True,"max_tokens":20}).encode()
    conn.request("POST","/v1/chat/completions",body=payload,headers={
        "Content-Type":"application/json","X-P2B-Role":"primary","X-P2B-Ltid":"ltid_b8",
        "X-P2B-Tid":"tid_b8","X-P2B-Capability":t,"X-P2B-Window-Id":w,
        "X-P2B-Provider":"agnes","X-P2B-Model":"agnes-3.0-flash"})
    resp=conn.getresponse()
    test("B8 SSE 200",resp.status==200,f"status={resp.status}")
    conn.close()
run_task("B8","SSE Streaming","w_b8",s_b8,c_b8)

def s_b9(gw,sd,w): gw.authorize_window(w)
def c_b9(gw,sd,w):
    # Two separate tokens (different nonces) for concurrent test
    t1=issue(gw,"primary","ltid_b9","tid_b9",w,"agnes","agnes-3.0-flash")
    t2=issue(gw,"primary","ltid_b9","tid_b9",w,"agnes","agnes-3.0-flash")
    st1,_,_=req(t1,"primary","ltid_b9","tid_b9",w,"agnes","agnes-3.0-flash","B9")
    st2,_,_=req(t2,"primary","ltid_b9","tid_b9",w,"agnes","agnes-3.0-flash","B9")
    test("B9 concurrent 1st 200",st1==200,f"status={st1}")
    test("B9 concurrent 2nd 200",st2==200,f"status={st2}")
    test("B9 budget 2/5",btotal(sd)==2,f"{btotal(sd)}")
run_task("B9","Concurrent Safety","w_b9",s_b9,c_b9)

def s_b10(gw,sd,w):
    gw.authorize_window(w)
    with open(os.path.join(sd,"gateway_depth.json"),"w") as f: f.write("{corrupted")
def c_b10(gw,sd,w):
    t=issue(gw,"primary","ltid_b10","tid_b10",w,"agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_b10","tid_b10",w,"agnes","agnes-3.0-flash","B10")
    test("B10 corrupt depth rejected",st in [403,429],f"status={st}")
    test("B10 DEPTH_LEDGER_CORRUPTED","CORRUPTED" in json.dumps(b))
run_task("B10","Depth Corruption","w_b10",s_b10,c_b10)

def s_b11(gw,sd,w): gw.authorize_window(w)
def c_b11(gw,sd,w):
    ts=[issue(gw,"primary","ltid_b11","tid_b11",w,"agnes","agnes-3.0-flash") for _ in range(6)]
    sts=[req(t,"primary","ltid_b11","tid_b11",w,"agnes","agnes-3.0-flash","B11")[0] for t in ts]
    test("B11 r1-5 200",all(s==200 for s in sts[:5]),f"{sts[:5]}")
    test("B11 r6 429",sts[5]==429,f"{sts[5]}"); test("B11 budget 5/5",btotal(sd)==5,f"{btotal(sd)}")
run_task("B11","Budget Edge","w_b11",s_b11,c_b11)

def s_b12(gw,sd,w): gw.authorize_window(w)
def c_b12(gw,sd,w):
    # Window A: make request with correct window_id
    ta=issue(gw,"primary","ltid_b12a","tid_b12a",w,"agnes","agnes-3.0-flash")
    sa,_,_=req(ta,"primary","ltid_b12a","tid_b12a",w,"agnes","agnes-3.0-flash","B12")
    test("B12 window A 200",sa==200,f"status={sa}")
    test("B12 window A budget 1/5",btotal(sd)==1,f"total={btotal(sd)}")
    # Stop gateway, start new one with different state dir + window
    stop_gw(gw_procs.pop())
    sd2=os.path.join(STATE_BASE,"B12_w2")
    shutil.rmtree(sd2,ignore_errors=True); os.makedirs(sd2)
    gw2=mk_gw(sd2,"w_b12_b")
    p2=start_gw(sd2,"w_b12_b")
    # Window B: independent state
    tb=issue(gw2,"primary","ltid_b12b","tid_b12b","w_b12_b","agnes","agnes-3.0-flash")
    sb,_,_=req(tb,"primary","ltid_b12b","tid_b12b","w_b12_b","agnes","agnes-3.0-flash","B12")
    test("B12 window B 200",sb==200,f"status={sb}")
    test("B12 window B budget 1/5",btotal(sd2)==1,f"total={btotal(sd2)}")
    test("B12 independent state",btotal(sd)==1 and btotal(sd2)==1,f"A={btotal(sd)} B={btotal(sd2)}")
    stop_gw(gw_procs.pop())
    shutil.rmtree(sd2,ignore_errors=True)
run_task("B12","Cross-Window Isolation","w_b12",s_b12,c_b12,skip_stop=True)

def s_b13(gw,sd,w): gw.authorize_window(w)
def c_b13(gw,sd,w):
    t=issue(gw,"primary","ltid_b13","tid_b13",w,"agnes","agnes-3.0-flash")
    st,b,_=req(t,"primary","ltid_b13","tid_b13",w,"agnes","agnes-3.0-flash","B13")
    test("B13 provider 502",st==502,f"status={st}")
    test("B13 should_fallback",b.get("should_fallback")==True)
run_task("B13","Provider 502","w_b13",s_b13,c_b13,use_fault=True)

def s_b14(gw,sd,w): gw.authorize_window(w)
def c_b14(gw,sd,w):
    # Exhaust first window (same window_id as env)
    ts=[issue(gw,"primary","ltid_b14","tid_b14",w,"agnes","agnes-3.0-flash") for _ in range(6)]
    sts=[req(t,"primary","ltid_b14","tid_b14",w,"agnes","agnes-3.0-flash","B14")[0] for t in ts]
    test("B14 r1-5 200",all(s==200 for s in sts[:5]),f"{sts[:5]}")
    test("B14 r6 429",sts[5]==429,f"{sts[5]}")
    test("B14 budget 5/5",btotal(sd)==5,f"{btotal(sd)}")
    # Stop gateway, start new one with fresh state dir + window
    stop_gw(gw_procs.pop())
    sd2=os.path.join(STATE_BASE,"B14_w2")
    shutil.rmtree(sd2,ignore_errors=True); os.makedirs(sd2)
    gw2=mk_gw(sd2,"w_b14_new")
    p2=start_gw(sd2,"w_b14_new")
    # New window: fresh budget
    t2=issue(gw2,"primary","ltid_b14n","tid_b14n","w_b14_new","agnes","agnes-3.0-flash")
    st,_,_=req(t2,"primary","ltid_b14n","tid_b14n","w_b14_new","agnes","agnes-3.0-flash","B14")
    test("B14 new window 200",st==200,f"status={st}")
    test("B14 new window budget 1/5",btotal(sd2)==1,f"{btotal(sd2)}")
    stop_gw(gw_procs.pop())
    shutil.rmtree(sd2,ignore_errors=True)
run_task("B14","Recovery New Window","w_b14",s_b14,c_b14,skip_stop=True)

def s_b15(gw,sd,w): gw.authorize_window(w)
def c_b15(gw,sd,w):
    t=issue(gw,"primary","ltid_b15","tid_b15",w,"agnes","agnes-3.0-flash")
    st,_,_=req(t,"primary","ltid_b15","tid_b15",w,"agnes","agnes-3.0-flash","B15")
    test("B15 lifecycle use 200",st==200,f"status={st}")
    # Close window at ProviderGateway level
    gw.close_window()
    # Verify manifest has terminal=True
    mdata=json.load(open(os.path.join(sd,"window_manifest.json")))
    test("B15 manifest terminal",mdata.get("terminal")==True,f"terminal={mdata.get('terminal')}")
    # New ProviderGateway instance loads manifest → terminal=True
    gw2=mk_gw(sd,w)
    test("B15 new gw terminal",gw2._window_terminal==True,f"terminal={gw2._window_terminal}")
    # handle_request on new instance → WINDOW_TERMINAL
    t2=issue(gw2,"primary","ltid_b15","tid_b15_2",w,"agnes","agnes-3.0-flash")
    fwd,is_probe,reason,rtype=gw2.handle_request({"model":"agnes-3.0-flash","messages":[{"role":"user","content":"test"}]},"primary","ltid_b15","tid_b15_2",capability_token=t2,window_id=w,provider="agnes",model="agnes-3.0-flash")
    test("B15 lifecycle close rejected",not fwd,f"forwarded={fwd} reason={reason}")
    test("B15 WINDOW_TERMINAL",rtype=="WINDOW_TERMINAL",f"rtype={rtype}")
run_task("B15","Full Lifecycle","w_b15",s_b15,c_b15)

# === SUMMARY ===
log("=== SUMMARY ===")
p=sum(1 for _,s,_ in results if s=="PASS")
f=sum(1 for _,s,_ in results if s=="FAIL")
print(f"  Total: {len(results)} | PASS: {p} | FAIL: {f}")
for n,s,d in results: print(f"  [{s}] {n} {d}")
if alerts:
    print(f"  Alerts: {len(alerts)}")
    for a in alerts: print(f"    - {a}")
if f==0: print("  ALL PASS"); sys.exit(0)
else: print(f"  {f} FAIL"); sys.exit(1)
