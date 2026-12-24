#!/usr/bin/env python3
"""Setup/arm/status/teardown for the approved Tokyo P2-A window. No model calls."""
import argparse, datetime as dt, hashlib, http.client, json, os, re, secrets, sqlite3, subprocess, sys, time
import yaml
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import remote_task_helper as rh
from config_patch import build_p2a_config
from fault_proxy import FaultProxy
import p2a_cfg_guard as cg

MODULE = HERE
PINS = {k: getattr(rh, k) for k in ("PIN_CONFIG", "PIN_ENV", "PIN_SHIM", "PIN_ALLOWLIST")}
PATHS = {"config": rh.WORKER_CONFIG, "env": rh.WORKER_ENV,
         "shim": "/srv/hermes-worker/bin/bash", "allowlist": rh.ALLOWLIST}
OPS_CFG = {"backend": "tokyo", "ops_dir": rh.OPS, "close2": rh.OPS + "/close2.sh",
           "manifest_env": rh.OPS + "/manifest.env", "halt": rh.HALT_F, "window_env": rh.WINDOW_F}

def sh(args, timeout=30):
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout)

def unit_pid(unit):
    r = sh(["systemctl", "show", unit, "-p", "MainPID", "--value"])
    return int(r.stdout.strip())

def unit_active(unit):
    return sh(["systemctl", "is-active", unit]).stdout.strip()

def summary_pins():
    return cg.verify_four_pins(PATHS, PINS)

def preflight(ltid):
    out = {"ts": time.time(), "pins": summary_pins()}
    gi = rh.gate_info()
    enabled = None
    try:
        _, td = rh.http_get("/v1/toolsets")
        enabled = [t["name"] for t in td.get("data", []) if t.get("enabled")]
    except Exception as e:
        enabled = "error:" + type(e).__name__
    out["terminal"] = {"gate": gi, "enabled": enabled}
    out["state"] = {"halt": os.path.exists(rh.HALT_F), "window": os.path.exists(rh.WINDOW_F),
                    "latch": gi["latch_text"]}
    units = sh(["systemctl", "list-units", "--all", "--no-legend", "--no-pager", "p2a*", "3b9-deadline*"]).stdout
    out["leftover_units"] = units.strip()
    cutoff = time.time() - 600
    sec = []
    for ln in rh.read_lines(rh.ALERTS):
        try:
            ts = dt.datetime.strptime(ln[:20], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).timestamp()
            if ts >= cutoff and (" CRIT " in ln or " SEC " in ln):
                sec.append(ln[:300])
        except Exception:
            pass
    out["recent_sec_crit"] = sec
    pg = rh.svc("hermes-gateway")
    out["prod"] = {"MainPID": pg.get("MainPID"), "ActiveState": pg.get("is_active"),
                   "config_sha16": rh.sha256_file("/root/.hermes/config.yaml")[:16],
                   "env_sha16": rh.sha256_file("/root/.hermes/.env")[:16]}
    # J: build and parse an offline copy only; never write live config in preflight.
    src = open(rh.WORKER_CONFIG, encoding="utf-8").read()
    dummy = "http://127.0.0.1:59443/p2a/offlinecapability123456/v1"
    patched, audit = build_p2a_config(src, dummy)
    y = yaml.safe_load(patched); orig = yaml.safe_load(src)
    out["offline_route"] = {"alias_api": y["providers"]["p2a_sn_fault"]["api"],
        "alias_key_env_absent": "key_env" not in y["providers"]["p2a_sn_fault"],
        "auto_recovery_cycles": y["agent"]["auto_recovery_cycles"],
        "sensenova_unchanged": y["providers"]["sensenova"] == orig["providers"]["sensenova"],
        "agnes_unchanged": y["providers"]["agnes"] == orig["providers"]["agnes"],
        "real_sensenova_api": y["providers"]["sensenova"].get("api"),
        "agnes_api": y["providers"]["agnes"].get("api"), "audit": audit}
    # Offline loopback proxy self-test uses a separate instance and is never the formal counter.
    px = FaultProxy({"offline": {"capability": "offlinecapability123456", "model": "sensenova-6.9-flash"}},
                    bind_host="127.0.0.1", port=0)
    px.start()
    try:
        c = http.client.HTTPConnection("127.0.0.1", px.port, timeout=3)
        c.request("GET", "/health")
        resp = c.getresponse(); resp.read()
        out["proxy_selftest"] = {"bind": px.bind_host, "http_status": resp.status,
                                 "injected_total": sum(px.injected_hits_by_logical.values()),
                                 "forwarded_total": sum(1 for e in px.events if e.get("forwarded"))}
    finally:
        px.stop()
    p0, b1 = ltid + "-p0", ltid + "-b1"
    try:
        con = sqlite3.connect("file:%s?mode=ro" % rh.STATE_DB, uri=True)
        rows = con.execute("SELECT id FROM sessions WHERE id IN (?,?)", (p0,b1)).fetchall(); con.close()
        out["fresh_tids"] = {"primary": p0, "backup": b1, "existing_rows": rows}
    except Exception as e:
        out["fresh_tids"] = {"error": type(e).__name__}
    out["frozen"] = {p: rh.sha256_file(p) for p in (rh.OPS + "/runtime_guard_v2.py", rh.OPS + "/fallback_evidence.py",
                                                   MODULE + "/bidi_fallback.py")}
    return out

MODULE = HERE
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "p2a_fix", "nft_kernel"))
import render_rules as rr
import p2a_phase2_gate as p2g
import p2a_egress_ctl as ec

TRANSIENT_ENV_KEYS = ("P2A_NFT_WID", "P2A_AGNES_V4", "P2A_AGNES_V6",
                      "P2A_ALLOW_HOST_NFT", "P2A_LAUNCH_NETNS")


def resolve_agnes_live():
    """Resolve Agnes live via Tokyo resolver and require the result to sit inside
    the approved pin sets (render_rules.DEFAULT_AGNES_V4/V6). Returns (v4, v6)."""
    chk = p2g.verify_agnes_dns(rr.DEFAULT_AGNES_V4, rr.DEFAULT_AGNES_V6)
    if not chk.get("ok") or not chk.get("v4") or not chk.get("v6"):
        raise RuntimeError("agnes_dns_pin_check_failed:%s" % chk.get("errors"))
    return sorted(chk["v4"]), sorted(chk["v6"])


def existing_p2a_tables():
    r = sh(["nft", "list", "tables"])
    if r.returncode != 0:
        raise RuntimeError("nft_list_tables_failed:%s" % r.stderr[-200:])
    return set(re.findall(r"^table\s+inet\s+(\S+)", r.stdout, re.M))


def generate_unique_wid(existing=()):
    for _ in range(20):
        wid = "p2a" + secrets.token_hex(4)
        if ("p2a_egress_" + wid) not in existing and re.fullmatch(r"[A-Za-z0-9_]+", wid):
            return wid
    raise RuntimeError("unique_wid_generation_failed")


def render_egress_ops_files(ops_dir, wid, ag_v4, ag_v6):
    os.makedirs(ops_dir, mode=0o700, exist_ok=True)
    files = {}
    for name, text in (("phase1.nft", rr.render(1, wid, 999, ag_v4, ag_v6)[0]),
                       ("phase2.nft", rr.render(2, wid, 999, ag_v4, ag_v6)[0]),
                       ("delete_table.nft", rr.render_delete(wid)[0])):
        p = os.path.join(ops_dir, name)
        with open(p, "w") as f:
            f.write(text)
        os.chmod(p, 0o600)
        files[name] = hashlib.sha256(text.encode()).hexdigest()
    return files


def build_launch_env(wid, ag_v4, ag_v6):
    # P2A_ALLOW_HOST_NFT=1 is set ONLY here, transiently, by the approved-window
    # controlled launcher. It is never written to worker.env/config/any file.
    return {"P2A_NFT_WID": wid,
            "P2A_AGNES_V4": ",".join(ag_v4),
            "P2A_AGNES_V6": ",".join(ag_v6),
            "P2A_ALLOW_HOST_NFT": "1",
            "P2A_LAUNCH_NETNS": os.readlink("/proc/self/ns/net")}


def _setenv_args(env):
    return ["--setenv=%s=%s" % (k, v) for k, v in env.items()]


def arm(sd, wid=None):
    if os.path.exists(sd):
        raise RuntimeError("state_dir_already_exists")
    existing = existing_p2a_tables()
    wid = (wid or "").strip() or generate_unique_wid(existing)
    if not re.fullmatch(r"[A-Za-z0-9_]+", wid):
        raise RuntimeError("invalid_wid")
    if ("p2a_egress_" + wid) in existing:
        raise RuntimeError("nft_table_name_collision:" + wid)
    launch_netns_before = os.readlink("/proc/self/ns/net")
    ag_v4, ag_v6 = resolve_agnes_live()
    env = build_launch_env(wid, ag_v4, ag_v6)
    ops_dir = os.path.join(rh.OPS, "p2a_egress_" + wid)
    eg_files = render_egress_ops_files(ops_dir, wid, ag_v4, ag_v6)
    units = ec.render_egress_units(wid, ops_dir=ops_dir, state_dir=sd)
    for uname, utext in (("p2a-egress-%s.service" % wid, units["service"]),
                         ("p2a-egress-watchdog-%s.service" % wid, units["watchdog_service"]),
                         ("p2a-egress-watchdog-%s.timer" % wid, units["watchdog_timer"])):
        p = "/etc/systemd/system/" + uname
        with open(p, "w") as f:
            f.write(utext)
        os.chmod(p, 0o644)
    sh(["systemctl", "daemon-reload"], timeout=30)
    wt = "p2a-egress-watchdog-%s.timer" % wid
    r = sh(["systemctl", "start", wt], timeout=30)
    if r.returncode:
        raise RuntimeError("egress_watchdog_timer_start_failed:" + r.stderr[-300:])
    os.makedirs(sd, mode=0o700)
    runner_unit = "p2a-runner-%s.service" % wid
    sup_unit = "p2a-supervisor-%s.service" % wid
    r = sh(["systemd-run", "--system", "--unit=" + runner_unit, "--property=Restart=no",
            "--property=WorkingDirectory=" + MODULE] + _setenv_args(env) +
           ["/usr/bin/python3", "-B", MODULE + "/p2a_real_runner.py", "--state-dir", sd])
    if r.returncode: raise RuntimeError("runner_start_failed:" + r.stderr[-300:])
    time.sleep(1)
    rpid = unit_pid(runner_unit); rst = cg.read_proc_starttime(rpid)
    r = sh(["systemd-run", "--system", "--unit=" + sup_unit, "--property=Restart=no",
            "--property=WorkingDirectory=" + MODULE] + _setenv_args(env) +
           ["/usr/bin/python3", "-B", MODULE + "/p2a_real_supervisor.py",
            "--state-dir", sd, "--runner-pid", str(rpid), "--runner-starttime", str(rst)])
    if r.returncode: raise RuntimeError("supervisor_start_failed:" + r.stderr[-300:])
    time.sleep(1)
    spid = unit_pid(sup_unit); sst = cg.read_proc_starttime(spid)
    runner = {"pid": rpid, "starttime": rst, "hb_path": os.path.join(sd, "runner.hb")}
    sup = {"pid": spid, "starttime": sst, "hb_path": os.path.join(sd, "supervisor.hb")}
    m = cg.prepare_guard(sd, PATHS, PINS, OPS_CFG, hard_deadline_epoch=time.time()+620,
                         runner=runner, supervisor=sup, stale_after_s=25, wid=wid,
                         lock_path=os.path.join(sd, "restore.lock"),
                         egress={"wid": wid, "table": "p2a_egress_" + wid,
                                 "ops_dir": ops_dir, "agnes_v4": ag_v4,
                                 "agnes_v6": ag_v6,
                                 "launch_netns": launch_netns_before})
    guard_unit = cg.start_systemd_service_guard(sd, tick_s=3, env=env)
    time.sleep(4)
    out = {"wid": wid, "state_dir": sd, "runner_unit": runner_unit, "supervisor_unit": sup_unit,
           "guard_unit": guard_unit, "egress_watchdog_timer": wt,
           "runner_pid": rpid, "supervisor_pid": spid,
           "guard_active": unit_active(guard_unit), "runner_active": unit_active(runner_unit),
           "supervisor_active": unit_active(sup_unit), "hard_deadline_epoch": m["hard_deadline_epoch"],
           "backup_files": sorted(os.listdir(os.path.join(sd, "restore_backup"))),
           "launch_env_keys": sorted(env.keys()),
           "transient_env_only": {k: (k in TRANSIENT_ENV_KEYS) for k in env},
           "egress_files_sha256": eg_files,
           "agnes_v4": ag_v4, "agnes_v6": ag_v6,
           "launch_netns": launch_netns_before,
           "manifest": {"wid": m["wid"], "lock_path": m["lock_path"], "stale_after_s": m["stale_after_s"],
                        "egress": m.get("egress")}}
    json.dump(out, open(os.path.join(sd, "arm.json"), "w"), indent=2)
    return out

def lock_probe(sd):
    lock = os.path.join(sd, "restore.lock")
    with cg.restore_flock(lock, timeout_s=5, run_id="local_lock_probe") as li:
        cp = sh(["/usr/bin/python3", "-B", MODULE + "/p2a_cfg_guard.py", "--state-dir", sd,
                 "--once", "--trigger", "auto", "--lock-timeout", "0.4"], timeout=5)
        blocked = cp.returncode != 0 and "restore_lock_timeout" in (cp.stdout + cp.stderr)
        held_wait = li["wait_s"]
    after = cg.run_guard_once(sd, reason="post_lock_probe_health", trigger="auto")
    return {"guard_blocked_while_lock_held": blocked, "probe_holder_wait_s": held_wait,
            "child_rc": cp.returncode, "child_tail": (cp.stdout + cp.stderr)[-300:],
            "after_action": after.get("action"), "after_ok": after.get("ok")}

def status(sd):
    out = {"ts": time.time()}
    for fn in ("arm.json", "runner_status.json", "supervisor_status.json", "guard_status.json"):
        try: out[fn] = json.load(open(os.path.join(sd, fn)))
        except Exception: out[fn] = None
    out["result_exists"] = os.path.exists(os.path.join(sd, "p2a_real_results_remote.json"))
    return out

def teardown(sd, clean):
    arm = json.load(open(os.path.join(sd, "arm.json")))
    units = [arm["runner_unit"], arm["supervisor_unit"]]
    if clean: units.append(arm["guard_unit"])
    for u in units:
        sh(["systemctl", "stop", u], timeout=25)
        sh(["systemctl", "reset-failed", u], timeout=15)
    return {"stopped": units, "guard_left_for_fail_closed": not clean}

def final_state():
    out = {"pins": summary_pins(), "gate": rh.gate_info(), "enabled_toolsets": None,
           "halt": os.path.exists(rh.HALT_F), "window": os.path.exists(rh.WINDOW_F),
           "hermes_worker": rh.svc("hermes-worker"), "command_worker": rh.svc("command-worker"),
           "prod": rh.svc("hermes-gateway"), "prod_cfg_sha16": rh.sha256_file("/root/.hermes/config.yaml")[:16],
           "prod_env_sha16": rh.sha256_file("/root/.hermes/.env")[:16],
           "worker_gate_guard_timer": unit_active("worker-gate-guard.timer"),
           "p2a_units": sh(["systemctl", "list-units", "--all", "--no-legend", "--no-pager", "p2a*"]).stdout.strip(),
           "deadline_units": sh(["systemctl", "list-units", "--all", "--no-legend", "--no-pager", "3b9-deadline*"]).stdout.strip()}
    try:
        _, td = rh.http_get("/v1/toolsets"); out["enabled_toolsets"] = [t["name"] for t in td.get("data", []) if t.get("enabled")]
    except Exception as e: out["enabled_toolsets"] = "error:" + type(e).__name__
    for flag in ([], ["--ready"]):
        r = sh(["bash", rh.OPS + "/preflight.sh"] + flag, timeout=90)
        lines = (r.stdout + r.stderr).splitlines()
        out["preflight_ready" if flag else "preflight"] = {"rc": r.returncode,
             "summary": [l for l in lines if "SUMMARY:" in l][-1:]}
    return out

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("mode"); ap.add_argument("--state-dir"); ap.add_argument("--wid"); ap.add_argument("--ltid"); ap.add_argument("--clean", action="store_true")
    a = ap.parse_args()
    if a.mode == "preflight": out = preflight(a.ltid)
    elif a.mode == "arm": out = arm(a.state_dir, a.wid)
    elif a.mode == "lock_probe": out = lock_probe(a.state_dir)
    elif a.mode == "signal":
        fd = os.open(os.path.join(a.state_dir, "start.request"), os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f: json.dump({"logical_task_id": a.ltid, "signaled_at": time.time()}, f)
        out = {"signaled": True, "ltid": a.ltid}
    elif a.mode == "status": out = status(a.state_dir)
    elif a.mode == "teardown": out = teardown(a.state_dir, a.clean)
    elif a.mode == "final": out = final_state()
    else: raise ValueError(a.mode)
    print(json.dumps(out, ensure_ascii=False, default=str))
if __name__ == "__main__": main()
