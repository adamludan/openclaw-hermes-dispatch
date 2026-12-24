#!/usr/bin/env python3
"""Promote an approved Hermes sidecar lesson into OpenClaw memory and a skill.

Usage:
  python3 scripts/hermes_sidecar_promote.py --slug <slug> [--lesson-index 0]
  python3 scripts/hermes_sidecar_promote.py --slug <slug> --all --dry-run

This is intentionally an explicit approval step. It never edits SOUL.md,
AGENTS.md, TOOLS.md, HEARTBEAT.md, or MEMORY.md. It only appends a dated
memory entry under memory/YYYY-MM-DD.md and installs the candidate skill under
workspace/skills/hermes-lessons/<name>/SKILL.md (unless --dry-run).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import sys

ROOT = pathlib.Path("/root/.openclaw/workspace")
SIDECAR = ROOT / "daily-ops" / "hermes_sidecar"
MEMDIR = ROOT / "memory"
SKILLROOT = ROOT / "skills" / "hermes-lessons"


def safe_name(name: str) -> str:
    name = re.sub(r"[^a-zA-Z0-9_-]+", "-", name).strip("-").lower()
    return name or "hermes-lesson"


def skill_md(slug: str, lesson: dict) -> str:
    cs = lesson.get("candidate_skill") or {}
    name = safe_name(cs.get("name") or "hermes-lesson")
    desc = (cs.get("when_to_use") or lesson.get("trigger") or lesson.get("title") or "Hermes sidecar lesson").replace("\n", " ")
    desc = desc[:300]
    lines = [
        "---",
        f"name: {name}",
        f"description: {desc}",
        "---",
        "",
        f"# {name}",
        "",
        f"**Trigger:** {lesson.get('trigger', '')}",
        "",
        f"**Root cause:** {lesson.get('root_cause', '')}",
        "",
        f"**Rule:** {lesson.get('rule', '')}",
        "",
        "## Guardrails",
        *[f"- {x}" for x in lesson.get("guardrails", [])],
        "",
        "## Steps",
        *[f"- {x}" for x in cs.get("steps", [])],
        "",
        "## Verification",
        *[f"- {x}" for x in cs.get("verification", [])],
        "",
        "## Provenance",
        f"- source: `daily-ops/hermes_sidecar/outbox/{slug}.json`",
        f"- promoted: {dt.datetime.now().astimezone().isoformat(timespec='seconds')}",
        f"- confidence: {lesson.get('confidence', '')}",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--slug", required=True)
    ap.add_argument("--lesson-index", type=int, default=0)
    ap.add_argument("--all", action="store_true", help="Promote every lesson in the result")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="Overwrite existing skill file")
    ap.add_argument("--no-memory", action="store_true")
    ap.add_argument("--no-skill", action="store_true")
    args = ap.parse_args()

    src = SIDECAR / "outbox" / f"{args.slug}.json"
    if not src.exists():
        print(f"missing result: {src}", file=sys.stderr)
        return 2
    result = json.loads(src.read_text(encoding="utf-8"))
    lessons = result.get("lessons") or []
    if not lessons:
        print("no lessons in result", file=sys.stderr)
        return 2
    indexes = list(range(len(lessons))) if args.all else [args.lesson_index]
    if any(i < 0 or i >= len(lessons) for i in indexes):
        print(f"lesson index out of range (0..{len(lessons)-1})", file=sys.stderr)
        return 2

    memory_entry = result.get("memory_entry") or ""
    now = dt.datetime.now().astimezone()
    dayfile = MEMDIR / f"{now.strftime('%Y-%m-%d')}.md"
    marker = f"<!-- hermes-sidecar:{args.slug} -->"

    for i in indexes:
        lesson = lessons[i]
        title = lesson.get("title") or f"lesson-{i}"
        if not args.no_memory:
            existing = dayfile.read_text(encoding="utf-8") if dayfile.exists() else ""
            if marker in existing:
                print(f"memory already promoted: {marker}")
            else:
                block = [
                    "",
                    f"## {now.strftime('%H:%M')} Hermes sidecar 学习：{title}",
                    "",
                    f"- 规则：{lesson.get('rule', '')}",
                    f"- 摘要：{memory_entry}",
                    f"- 来源：`daily-ops/hermes_sidecar/outbox/{args.slug}.json`",
                    marker,
                    "",
                ]
                if args.dry_run:
                    print("DRY-RUN memory append:\n" + "\n".join(block))
                else:
                    MEMDIR.mkdir(parents=True, exist_ok=True)
                    with dayfile.open("a", encoding="utf-8") as f:
                        f.write("\n".join(block))
                    print(f"memory appended: {dayfile}")

        if not args.no_skill:
            cs = lesson.get("candidate_skill") or {}
            name = safe_name(cs.get("name") or f"lesson-{i+1}")
            target_dir = SKILLROOT / name
            target = target_dir / "SKILL.md"
            content = skill_md(args.slug, lesson)
            if target.exists() and not args.force:
                print(f"skill exists (use --force to overwrite): {target}")
            elif args.dry_run:
                print(f"DRY-RUN skill write: {target}\n{content}")
            else:
                target_dir.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
                print(f"skill installed: {target}")

    if not args.dry_run:
        rec = {
            "ts": now.isoformat(timespec="seconds"),
            "slug": args.slug,
            "indexes": indexes,
        }
        with (SIDECAR / "promotions.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
