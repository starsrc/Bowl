#!/usr/bin/env python3
"""Parse prove -rv TAP logs from pjdfstest running inside Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

FILE_HDR_RE = re.compile(r"^(?:.*/)?tests/([^/]+)/([^/\s]+\.t)\s+\.\.")
ASSERT_RE = re.compile(r"^(not ok|ok)\s+(\d+)(.*)$")
FOOTER_RE = re.compile(r"BENCH_ELAPSED_NS=(\d+)\s+BENCH_EXIT_CODE=(\d+)")
SKIP_DIR_RE = re.compile(r"#\s*skip\b", re.IGNORECASE)
TODO_DIR_RE = re.compile(r"#\s*todo\b", re.IGNORECASE)


def parse_tap(path: Path) -> dict:
    groups: dict[str, dict] = defaultdict(
        lambda: {
            "scripts": set(),
            "passed": 0,
            "failed": 0,
            "skipped": 0,
            "todo": 0,
            "failed_ids": [],
        }
    )
    current_group = None
    current_script = None
    elapsed_ns = 0
    exit_code = 0

    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line:
            continue

        m_footer = FOOTER_RE.search(line)
        if m_footer:
            elapsed_ns = int(m_footer.group(1))
            exit_code = int(m_footer.group(2))
            continue

        m_hdr = FILE_HDR_RE.match(line)
        if m_hdr:
            current_group = m_hdr.group(1)
            current_script = f"{current_group}/{m_hdr.group(2)}"
            groups[current_group]["scripts"].add(current_script)
            continue

        if current_group is None:
            continue

        m_assert = ASSERT_RE.match(line)
        if m_assert:
            status, num, rest = m_assert.group(1), m_assert.group(2), m_assert.group(3)
            g = groups[current_group]
            if TODO_DIR_RE.search(rest):
                g["todo"] += 1
            elif SKIP_DIR_RE.search(rest):
                g["skipped"] += 1
            elif status == "ok":
                g["passed"] += 1
            else:
                g["failed"] += 1
                g["failed_ids"].append(f"{current_script}#{num}")

    serialized_groups = {}
    totals = {"scripts": 0, "passed": 0, "failed": 0, "skipped": 0, "todo": 0}
    all_failed: list[str] = []

    for name in sorted(groups.keys()):
        g = groups[name]
        entry = {
            "scripts": len(g["scripts"]),
            "passed": g["passed"],
            "failed": g["failed"],
            "skipped": g["skipped"],
            "todo": g["todo"],
            "failed_ids": g["failed_ids"],
        }
        serialized_groups[name] = entry
        for k in totals:
            totals[k] += entry[k]
        all_failed.extend(g["failed_ids"])

    return {
        "elapsed_sec": round(elapsed_ns / 1e9, 3),
        "exit_code": exit_code,
        "totals": totals,
        "failed_ids": sorted(all_failed),
        "groups": serialized_groups,
    }


def build_report(sb: dict) -> tuple[dict, str]:
    summary = {
        "benchmark": "pjdfstest",
        "sandbox": sb,
    }

    t = sb["totals"]
    lines = [
        "## 1. POSIX Compliance (`pjdfstest`)",
        "",
        "### Summary",
        "",
        "| Metric | Bowl Sandbox (rootfs) |",
        "| :--- | ---: |",
        f"| Total Scripts | {t['scripts']} |",
        f"| Assertions Passed | {t['passed']} |",
        f"| Assertions Failed | {t['failed']} |",
        f"| Assertions Skipped | {t['skipped']} |",
        f"| Assertions Todo | {t['todo']} |",
        f"| Exit Code | {sb['exit_code']} |",
        f"| Total Duration (s) | {sb['elapsed_sec']:.2f} |",
        "",
        "### Per-Group Breakdown",
        "",
        "| POSIX Group | Scripts | Pass | Fail | Skip | Todo |",
        "| :--- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for grp, g in sb["groups"].items():
        lines.append(
            f"| `{grp}` | {g['scripts']} | {g['passed']} | {g['failed']} | {g['skipped']} | {g['todo']} |"
        )

    failed_ids = sb["failed_ids"]
    if failed_ids:
        lines.extend(["", "### Failing Assertions", ""])
        for fid in failed_ids[:50]:
            lines.append(f"- `{fid}`")
        if len(failed_ids) > 50:
            lines.append(f"- ... ({len(failed_ids) - 50} more in `pjdfstest.json`)")
    lines.append("")

    return summary, "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse pjdfstest TAP results.")
    parser.add_argument("--sandbox", required=True, type=Path)
    parser.add_argument("--out-json", required=True, type=Path)
    parser.add_argument("--out-md", required=True, type=Path)
    args = parser.parse_args()

    summary, md = build_report(parse_tap(args.sandbox))

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    args.out_md.write_text(md, encoding="utf-8")


if __name__ == "__main__":
    main()
