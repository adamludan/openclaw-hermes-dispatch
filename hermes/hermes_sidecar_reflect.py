#!/usr/bin/env python3
"""Run a Hermes reflection sidecar on the Shanghai box against a local incident note.

This is Plan A (dual-stack sidecar): OpenClaw remains the execution/channel layer;
Hermes is only the reflection/learning layer. The sidecar does not touch OpenClaw
gateway, channels, or Feishu bot. Output is stored as proposals under
daily-ops/hermes_sidecar/ and is not auto-promoted unless a caller explicitly does so.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import shlex
import subprocess
import sys

REMOTE_HOST = "ubuntu@hermes-agent-2-ip"
REMOTE_ROOT = "/home/ubuntu/.hermes/sidecar/openclaw-reflect"
LOCAL_ROOT = pathlib.Path("/root/.openclaw/workspace")
OUT_ROOT = LOCAL_ROOT / "daily-ops" / "hermes_sidecar"

PROMPT_HEADER = """你是 OpenClaw 的“反思学习层” sidecar。OpenClaw 负责执行与渠道，你只做复盘、提出规则和候选技能；不要调用工具、不要改任何文件，只输出 JSON。

请基于下面的真实事故，提炼可执行的教训。输出必须是一个 JSON 对象，不要 markdown 代码块，不要额外解释。字段：
{
  "summary": "一两句话概括事故",
  "lessons": [
    {
      "title": "简短标题",
      "trigger": "什么情况下会再次发生",
      "root_cause": "根因",
      "rule": "一句话硬规则（祈使句）",
      "guardrails": ["具体检查项/代码级约束"],
      "candidate_skill": {
        "name": "英文短横线名称",
        "when_to_use": "何时使用",
        "steps": ["步骤1", "步骤2"],
        "verification": ["验收标准1"]
      },
      "confidence": 0.0
    }
  ],
  "memory_entry": "一段可追加到 OpenClaw 日记 memory 的简短中文",
  "watch_next": ["下一次任务前要自动检查什么"]
}

事故材料：
"""


def sh(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def extract_json(text: str) -> dict:
    # Hermes may print a session_id line after the answer; take the first complete object.
    start = text.find("{")
    if start < 0:
        raise ValueError("no JSON object in Hermes output")
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return json.loads(text[start : i + 1])
    raise ValueError("unterminated JSON object")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", required=True, help="Markdown incident note file")
    ap.add_argument("--slug", help="Output slug (default: timestamp)")
    ap.add_argument("--model", help="Optional Hermes model override")
    ap.add_argument("--provider", help="Optional Hermes provider override")
    ap.add_argument("--keep-raw", action="store_true", help="Also keep raw Hermes result")
    args = ap.parse_args()

    incident = pathlib.Path(args.input).read_text(encoding="utf-8")
    slug = args.slug or dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    OUT_ROOT.mkdir(parents=True, exist_ok=True)
    inbox_dir = OUT_ROOT / "inbox"
    outbox_dir = OUT_ROOT / "outbox"
    proposals_dir = OUT_ROOT / "proposals"
    for d in (inbox_dir, outbox_dir, proposals_dir):
        d.mkdir(parents=True, exist_ok=True)

    prompt = PROMPT_HEADER + incident + "\n"
    local_prompt = inbox_dir / f"{slug}.prompt.md"
    local_prompt.write_text(prompt, encoding="utf-8")

    sh(["ssh", "-o", "BatchMode=yes", REMOTE_HOST,
        f"mkdir -p {shlex.quote(REMOTE_ROOT)}/{{inbox,outbox,runs}}"])
    sh(["scp", "-q", str(local_prompt),
        f"{REMOTE_HOST}:{REMOTE_ROOT}/inbox/{slug}.prompt.md"])

    cmd = (
        f"cd {shlex.quote(REMOTE_ROOT)} && "
        f"timeout 200 ~/.local/bin/hermes chat "
        f"--query-file inbox/{slug}.prompt.md -Q --format text --ignore-rules "
        f"--max-turns 1 --run-budget 150 "
    )
    if args.model:
        cmd += f"-m {shlex.quote(args.model)} "
    if args.provider:
        cmd += f"--provider {shlex.quote(args.provider)} "
    cmd += (
        f"> outbox/{slug}.result.txt "
        f"2> runs/{slug}.stderr; echo EXIT:$?"
    )
    r = sh(["ssh", "-o", "BatchMode=yes", REMOTE_HOST, cmd], check=False)
    if r.returncode != 0:
        print(r.stdout, r.stderr, sep="\n", file=sys.stderr)
        return r.returncode

    local_raw = outbox_dir / f"{slug}.result.txt"
    sh(["scp", "-q", f"{REMOTE_HOST}:{REMOTE_ROOT}/outbox/{slug}.result.txt", str(local_raw)])
    local_err = outbox_dir / f"{slug}.stderr"
    sh(["scp", "-q", f"{REMOTE_HOST}:{REMOTE_ROOT}/runs/{slug}.stderr", str(local_err)], check=False)

    raw = local_raw.read_text(encoding="utf-8")
    try:
        result = extract_json(raw)
    except Exception as exc:
        print(f"parse failed: {exc}", file=sys.stderr)
        print(raw[:2000], file=sys.stderr)
        return 2

    parsed = outbox_dir / f"{slug}.json"
    parsed.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    # One-line proposals journal for later review / promotion.
    rec = {
        "ts": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "slug": slug,
        "source": str(pathlib.Path(args.input)),
        "summary": result.get("summary"),
        "lessons": result.get("lessons", []),
        "memory_entry": result.get("memory_entry"),
        "watch_next": result.get("watch_next", []),
    }
    with (OUT_ROOT / "lessons.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    for i, lesson in enumerate(result.get("lessons", [])):
        cs = lesson.get("candidate_skill") or {}
        name = cs.get("name") or f"lesson-{i+1}"
        md = [
            f"# Candidate skill: {name}",
            "",
            f"- title: {lesson.get('title')}",
            f"- trigger: {lesson.get('trigger')}",
            f"- root_cause: {lesson.get('root_cause')}",
            f"- rule: {lesson.get('rule')}",
            f"- confidence: {lesson.get('confidence')}",
            "",
            "## Guardrails",
            *[f"- {x}" for x in lesson.get("guardrails", [])],
            "",
            "## When to use",
            cs.get("when_to_use", ""),
            "",
            "## Steps",
            *[f"- {x}" for x in cs.get("steps", [])],
            "",
            "## Verification",
            *[f"- {x}" for x in cs.get("verification", [])],
            "",
            "## Parent incident",
            result.get("summary", ""),
            "",
        ]
        (proposals_dir / f"{slug}.{name}.md").write_text("\n".join(md), encoding="utf-8")

    print(json.dumps({"slug": slug, "parsed": str(parsed), "lessons": len(result.get("lessons", []))}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
