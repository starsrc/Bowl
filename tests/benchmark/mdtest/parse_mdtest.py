#!/usr/bin/env python3
"""Parse mdtest SUMMARY rate outputs from Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

CASE_SPECS = [
    ("flat_serial_np1", "Flat Dir Empty Files (np=1, -n 20000 -u)"),
    ("flat_parallel_np8", "Flat Dir Per-Rank Empty Files (np=8, -n 10000 -u)"),
    ("flat_shared_np8", "Flat Shared Dir Contention (np=8, -n 4000)"),
    ("tree_parallel_np8", "Hierarchical Tree (np=8, -z 3 -b 4 -I 50 -u)"),
    ("small_4k_sync_np8", "Small 4KiB Sync Files (np=8, -F -n 4000 -w 4096 -e 4096 -y -u)"),
]

OP_ORDER = [
    "Directory creation",
    "Directory stat",
    "Directory read",
    "Directory rename",
    "Directory removal",
    "File creation",
    "File stat",
    "File read",
    "File removal",
    "Tree creation",
    "Tree removal",
]

ROW_RE = re.compile(
    r"^\s*("
    + "|".join(re.escape(op) for op in OP_ORDER)
    + r")\s*:?\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)"
)


def parse_mdtest_file(path: Path) -> dict[str, dict]:
    in_summary = False
    ops: dict[str, dict] = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "SUMMARY rate" in line:
            in_summary = True
            continue
        if in_summary and "SUMMARY time" in line:
            break
        if not in_summary:
            continue
        m = ROW_RE.match(line)
        if m:
            ops[m.group(1)] = {
                "max_ops_sec": float(m.group(2)),
                "min_ops_sec": float(m.group(3)),
                "mean_ops_sec": float(m.group(4)),
                "stddev_ops_sec": float(m.group(5)),
            }
    return ops


def build_report(sb_dir: Path) -> tuple[dict, str]:
    cases = []
    for case_id, label in CASE_SPECS:
        sb_ops = parse_mdtest_file(sb_dir / f"{case_id}.txt")
        rows = []
        for op in OP_ORDER:
            s = sb_ops.get(op)
            if not s or s["mean_ops_sec"] == 0.0:
                continue
            rows.append({"operation": op, **s})
        cases.append({"case": case_id, "label": label, "operations": rows})

    summary = {"benchmark": "mdtest", "cases": cases}

    md = [
        "## 3. Metadata Performance (`mdtest` / OpenMPI)",
        "",
        "> Values show `SUMMARY rate` **ops/sec** across iterations inside Bowl Sandbox (higher is better).",
        "",
    ]

    for c in cases:
        md.extend(
            [
                f"### {c['label']}",
                "",
                "| Operation | Mean (ops/s) | Stddev | Min (ops/s) | Max (ops/s) |",
                "| :--- | ---: | ---: | ---: | ---: |",
            ]
        )
        for row in c["operations"]:
            md.append(
                f"| {row['operation']} | {row['mean_ops_sec']:,.1f} | {row['stddev_ops_sec']:,.1f} "
                f"| {row['min_ops_sec']:,.1f} | {row['max_ops_sec']:,.1f} |"
            )
        md.append("")

    return summary, "\n".join(md)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse mdtest outputs.")
    parser.add_argument("--sandbox-dir", required=True, type=Path)
    parser.add_argument("--out-json", required=True, type=Path)
    parser.add_argument("--out-md", required=True, type=Path)
    args = parser.parse_args()

    summary, md = build_report(args.sandbox_dir)
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    args.out_md.write_text(md, encoding="utf-8")


if __name__ == "__main__":
    main()
