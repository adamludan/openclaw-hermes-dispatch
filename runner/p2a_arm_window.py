#!/usr/bin/env python3
"""Controlled arm/launcher for an approved RC1-C P2-A window.

P0-1 fix (Kimi-approved 2026-12-23): BEFORE anything else, render and validate
phase1.nft, phase2.nft and delete_table.nft for the SAME WID into the SAME
controlled ops_dir that Guard cleanup will use. All three must pass `nft -c`,
carry the same WID/table name, and exist on disk. Any missing/invalid file ->
refuse to arm (no guard, no runner, no window). Imports are side-effect free so
render_and_validate_window_nft_files is unit-testable without Tokyo.
"""
import argparse
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "p2a_fix", "nft_kernel"))


class WindowArmError(RuntimeError):
    """Any pre-arm validation failure. Must never open a window."""


def gen_wid(existing_tables=()):
    for _ in range(20):
        wid = "p2a" + secrets.token_hex(4)
        if ("p2a_egress_" + wid) not in existing_tables and re.fullmatch(r"[A-Za-z0-9_]+", wid):
            return wid
    raise WindowArmError("unique_wid_generation_failed")


def validate_window_nft_files(ops_dir, wid, nft_bin="nft"):
    """Validate the three window nft files in ops_dir (post-render or post-tamper).
    Raises WindowArmError on any missing file, WID/table mismatch, or nft -c failure."""
    table = "p2a_egress_" + wid
    for name in ("phase1.nft", "phase2.nft", "delete_table.nft"):
        path = os.path.join(ops_dir, name)
        if not os.path.isfile(path):
            raise WindowArmError("missing_file:%s" % name)
        txt = open(path, encoding="utf-8").read()
        if ("table inet " + table) not in txt:
            raise WindowArmError("wid_table_mismatch:%s" % name)
    import shutil
    if shutil.which(nft_bin):
        for name in ("phase1.nft", "phase2.nft", "delete_table.nft"):
            path = os.path.join(ops_dir, name)
            r = subprocess.run([nft_bin, "-c", "-f", path], capture_output=True, text=True, timeout=30)
            if r.returncode != 0:
                raise WindowArmError("nft_check_failed:%s rc=%d stderr=%s"
                                    % (name, r.returncode, (r.stderr or "")[-300:]))
    return {"table": table}


def render_and_validate_window_nft_files(ops_dir, wid, ag_v4, ag_v6, nft_bin="nft"):
    """Render the three window nft files into ops_dir and validate them.

    Returns {"files": {name: sha256}, "table": "p2a_egress_<wid>"}.
    Raises WindowArmError on any missing file, WID/table mismatch, or nft -c failure.
    """
    import render_rules as rr
    os.makedirs(ops_dir, mode=0o700, exist_ok=True)
    table = "p2a_egress_" + wid
    rendered = {}
    for name, text in (("phase1.nft", rr.render(1, wid, 999, ag_v4, ag_v6)[0]),
                       ("phase2.nft", rr.render(2, wid, 999, ag_v4, ag_v6)[0]),
                       ("delete_table.nft", rr.render_delete(wid)[0])):
        path = os.path.join(ops_dir, name)
        with open(path, "w") as f:
            f.write(text)
        os.chmod(path, 0o600)
        rendered[name] = hashlib.sha256(text.encode()).hexdigest()
    validate_window_nft_files(ops_dir, wid, nft_bin)
    return {"files": rendered, "table": table}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ops-dir", required=True)
    ap.add_argument("--run-parent", required=True)
    ap.add_argument("--deadline-s", type=float, default=600.0)
    ap.add_argument("--ag-v4", default="104.18.18.62,104.18.19.62")
    ap.add_argument("--ag-v6", default="2606:4700::6812:123e,2606:4700::6812:133e")
    a = ap.parse_args()

    # Existing-table collision check BEFORE rendering anything.
    r = subprocess.run(["nft", "list", "tables"], capture_output=True, text=True, timeout=30)
    existing = set(re.findall(r"p2a_egress_\S+", r.stdout or ""))
    wid = gen_wid(existing)
    info = render_and_validate_window_nft_files(a.ops_dir, wid,
                                                [x.strip() for x in a.ag_v4.split(",") if x.strip()],
                                                [x.strip() for x in a.ag_v6.split(",") if x.strip()])
    print("armed_wid:", wid, "table:", info["table"], flush=True)

    # Guard + runner + supervisor launch (same wiring as approved window flow).
    sd = os.path.join(a.run_parent, wid)
    os.makedirs(sd, mode=0o700, exist_ok=True)
    sys.path.insert(0, HERE)
    import p2a_cfg_guard as cg
    import remote_task_helper as rh
    pins = cg.parse_manifest_pins(open("/opt/command-worker-ops/manifest.env", encoding="utf-8").read())
    ops_cfg = {"backend": "tokyo", "ops_dir": "/opt/command-worker-ops",
               "close2": "/opt/command-worker-ops/close2.sh",
               "manifest_env": "/opt/command-worker-ops/manifest.env",
               "halt": rh.HALT_F, "window_env": rh.WINDOW_F}
    egress = {"wid": wid, "table": info["table"], "ops_dir": a.ops_dir, "state_dir": sd}
    cg.prepare_guard(sd, {"config": rh.WORKER_CONFIG, "env": rh.WORKER_ENV,
                          "shim": "/srv/hermes-worker/bin/bash", "allowlist": rh.ALLOWLIST},
                     pins, ops_cfg, hard_deadline_epoch=time.time() + a.deadline_s + 60,
                     runner=None, supervisor=None, stale_after_s=25,
                     wid=wid, lock_path=os.path.join(sd, "restore.lock"), egress=egress)
    svc = cg.start_systemd_service_guard(sd, tick_s=5)
    print("guard_service:", svc if isinstance(svc, str) else svc.get("unit"), flush=True)

    env = dict(os.environ)
    env.update({"P2A_NFT_WID": wid, "P2A_AGNES_V4": a.ag_v4, "P2A_AGNES_V6": a.ag_v6,
                "P2A_ALLOW_HOST_NFT": "1",
                "PYTHONPYCACHEPREFIX": "/tmp/pyc_arm"})
    lp = subprocess.Popen(["setsid", "python3", "-B", os.path.join(HERE, "p2a_real_runner.py"),
                           "--state-dir", sd], env=env,
                          stdout=open(os.path.join(sd, "runner.log"), "w"),
                          stderr=subprocess.STDOUT, start_new_session=True)
    print("runner_pid:", lp.pid, flush=True)
    for _ in range(60):
        try:
            rs = json.load(open(os.path.join(sd, "runner_status.json")))
            if rs.get("pid"):
                break
        except Exception:
            time.sleep(1)
    else:
        print("runner_status_missing"); sys.exit(3)
    rpid = int(rs["pid"])
    with open("/proc/%d/stat" % rpid) as f:
        starttime = int(f.read().split(") ")[1].split()[19])
    man = json.load(open(os.path.join(sd, "manifest.json")))
    man["runner"] = {"pid": rpid, "starttime": starttime, "hb_path": os.path.join(sd, "runner.hb")}
    json.dump(man, open(os.path.join(sd, "manifest.json"), "w"), indent=1)
    sup = subprocess.Popen(["setsid", "python3", "-B", os.path.join(HERE, "p2a_real_supervisor.py"),
                            "--state-dir", sd, "--runner-pid", str(rpid),
                            "--runner-starttime", str(starttime)],
                           stdout=open(os.path.join(sd, "supervisor.log"), "w"),
                           stderr=subprocess.STDOUT, start_new_session=True)
    man["supervisor"] = {"pid": sup.pid, "starttime": None,
                         "hb_path": os.path.join(sd, "supervisor.hb")}
    json.dump(man, open(os.path.join(sd, "manifest.json"), "w"), indent=1)
    print("supervisor_pid:", sup.pid, flush=True)

    ltid = "p2av32" + uuid.uuid4().hex[:10]
    with open(os.path.join(sd, "start.request"), "w") as f:
        json.dump({"logical_task_id": ltid}, f)
    print("logical_task_id:", ltid, flush=True)
    print("LAUNCHED", flush=True)


if __name__ == "__main__":
    import uuid  # noqa: F401  (used only in main)
    main()
