#!/usr/bin/env python3
"""Process new incident notes in daily-ops/hermes_sidecar/incidents/.

Any Markdown file dropped there is sent to the Hermes reflection sidecar on the
Shanghai box. Successful notes are moved to incidents_done/; failed notes remain
and are logged (with a simple mtime-based retry guard).
"""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path("/root/.openclaw/workspace")
SIDECAR = ROOT / "daily-ops" / "hermes_sidecar"
INCIDENTS = SIDECAR / "incidents"
DONE = SIDECAR / "incidents_done"
STATE = SIDECAR / "worker_state.json"
LOG = SIDECAR / "worker.log"
REFLECT = ROOT / "scripts" / "hermes_sidecar_reflect.py"
PROMOTE = ROOT / "scripts" / "hermes_sidecar_promote.py"
LOCK = pathlib.Path("/tmp/hermes_sidecar_worker.lock")


def log(msg: str) -> None:
    ts = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    line = f"[{ts}] {msg}"
    print(line)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def load_state() -> dict:
    if STATE.exists():
        try:
            return json.loads(STATE.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_state(state: dict) -> None:
    STATE.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    SIDECAR.mkdir(parents=True, exist_ok=True)
    INCIDENTS.mkdir(parents=True, exist_ok=True)
    DONE.mkdir(parents=True, exist_ok=True)

    lock_f = LOCK.open("w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0

    state = load_state()
    processed_any = False

    for note in sorted(INCIDENTS.glob("*.md")):
        if note.name.startswith("."):
            continue
        mtime = note.stat().st_mtime
        rec = state.get(note.name)
        if rec and rec.get("status") == "error" and rec.get("mtime") == mtime:
            # Failed on this exact content; wait for the note to change before retrying.
            continue

        slug = note.stem
        log(f"processing {note.name} -> slug={slug}")
        r = subprocess.run(
            [sys.executable, str(REFLECT), "--input", str(note), "--slug", slug,
             "--provider", "modelink", "--model", "qiniu/conatus-free"],
            capture_output=True, text=True, timeout=260,
        )
        if r.returncode == 0:
            # Auto-integrate the primary lesson into OpenClaw memory + skills.
            # Other lessons remain proposals for human review.
            mode = os.environ.get("HERMES_SIDECAR_PROMOTE_MODE", "primary").lower()
            promote_out = ""
            promote_rc = 0
            if mode != "none":
                cmd = [sys.executable, str(PROMOTE), "--slug", slug]
                if mode == "all":
                    cmd.append("--all")
                else:
                    cmd += ["--lesson-index", "0"]
                try:
                    pr = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
                    promote_out = (pr.stdout or "").strip()
                    promote_rc = pr.returncode
                    if pr.returncode != 0:
                        log(f"promote FAILED rc={pr.returncode}: {(pr.stderr or '')[-300:]}")
                    else:
                        log(f"auto-promote ok: {promote_out[:300]}")
                except Exception as exc:
                    promote_rc = -1
                    log(f"promote exception: {exc}")
            dest = DONE / note.name
            if dest.exists():
                dest = DONE / f"{note.stem}-{int(mtime)}{note.suffix}"
            shutil.move(str(note), str(dest))
            state[note.name] = {
                "status": "done",
                "mtime": mtime,
                "slug": slug,
                "finished_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                "output": r.stdout.strip()[:500],
                "promote_rc": promote_rc,
                "promote_output": promote_out[:1000],
            }
            processed_any = True
            log(f"done {note.name}: {r.stdout.strip()[:300]}")
        else:
            state[note.name] = {
                "status": "error",
                "mtime": mtime,
                "slug": slug,
                "finished_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                "stderr": (r.stderr or "")[-1000:],
            }
            log(f"FAILED {note.name} rc={r.returncode}: {(r.stderr or '')[-300:]}")
        save_state(state)

    if not processed_any:
        log("no new incident notes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
