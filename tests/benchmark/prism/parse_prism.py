#!/usr/bin/env python3
"""Parse facebookresearch/prism (prism.record/v2) records for Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import pathlib
import statistics
import sys
from typing import Any

FAMILY_ORDER = [
    "Calibration",
    "Metadata",
    "Data",
    "Research Workflow",
    "POSIX Guarantees",
    "Agent",
    "Agent Swarm",
    "Checkpoint",
]

THROUGHPUT_FAMILIES = {"Data", "Checkpoint"}


def load_cases(cases_file: pathlib.Path) -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = []
    with cases_file.open(encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split("\t")
            if parts[0] == "case_id":
                continue
            if len(parts) < 6:
                continue
            cases.append(
                {
                    "case_id": parts[0],
                    "family": parts[1],
                    "tier": parts[2],
                    "scenario": parts[3],
                    "ranks": int(parts[4]),
                    "params": parts[5],
                }
            )
    return cases


def md_escape(text: str) -> str:
    return text.replace("|", "\\|").replace("\r", " ").replace("\n", " ")


def fmt_ns(ns: float | None) -> str:
    if ns is None:
        return "-"
    if ns >= 1e9:
        return f"{ns / 1e9:.2f} s"
    if ns >= 1e6:
        return f"{ns / 1e6:.2f} ms"
    if ns >= 1e3:
        return f"{ns / 1e3:.1f} µs"
    return f"{ns:.0f} ns"


def fmt_rate(val: float | None, unit: str) -> str:
    if val is None:
        return "-"
    if unit == "MiB/s":
        return f"{val:,.2f} MiB/s"
    if val >= 1000:
        return f"{val:,.1f} ops/s"
    return f"{val:,.2f} ops/s"


def median_or_none(vals: list[float]) -> float | None:
    if not vals:
        return None
    return float(statistics.median(vals))


def worst_timing_quality(qualities: list[str]) -> str:
    cleaned = [q for q in qualities if q]
    if not cleaned:
        return "-"
    for q in cleaned:
        if q != "good":
            return q
    return "good"


def load_arm_case(arm_dir: pathlib.Path, case: dict[str, Any]) -> dict[str, Any]:
    cid = case["case_id"]
    skip_path = arm_dir / f"{cid}.skip.meta"
    if skip_path.exists():
        data = json.loads(skip_path.read_text(encoding="utf-8"))
        return {
            "status": "SKIP",
            "reason": data.get("reason", "skipped"),
            "repeats_ok": 0,
            "repeats_total": 0,
            "phase_order": [],
            "phases": {},
            "semantics": {},
            "timing_quality": "-",
            "errors": [],
        }

    rec_paths = sorted(arm_dir.glob(f"{cid}__r*.json"))
    err_paths = sorted(arm_dir.glob(f"{cid}__r*.err.meta"))
    records: list[dict[str, Any]] = []
    for p in rec_paths:
        records.append(json.loads(p.read_text(encoding="utf-8")))
    for p in err_paths:
        records.append(json.loads(p.read_text(encoding="utf-8")))

    if not records:
        return {
            "status": "SKIP",
            "reason": "not executed",
            "repeats_ok": 0,
            "repeats_total": 0,
            "phase_order": [],
            "phases": {},
            "semantics": {},
            "timing_quality": "-",
            "errors": [],
        }

    ok_count = 0
    skipped_count = 0
    errors: list[str] = []
    phase_buckets: dict[str, list[dict[str, Any]]] = {}
    phase_order: list[str] = []
    sem_agg: dict[str, dict[str, Any]] = {}
    all_qualities: list[str] = []

    for rec in records:
        st = rec.get("status", "failed")
        if st == "ok":
            ok_count += 1
        elif st == "skipped":
            skipped_count += 1
            err = rec.get("error") or {}
            if err.get("message"):
                errors.append(f"{err.get('kind', 'skipped')}: {err.get('message')}")
        else:
            err = rec.get("error") or {}
            errors.append(
                f"{err.get('kind', 'failed')}: {err.get('message', 'unknown error')}"
            )

        phases = rec.get("phases") or []
        measured = [ph for ph in phases if ph.get("kind") == "measured"] or phases
        for ph in measured:
            pname = str(ph.get("name", "phase"))
            if pname not in phase_buckets:
                phase_buckets[pname] = []
                phase_order.append(pname)
            phase_buckets[pname].append(ph)
            if ph.get("timing_quality"):
                all_qualities.append(str(ph["timing_quality"]))

        for sem in rec.get("semantics") or []:
            prop = str(sem.get("property", "unknown"))
            entry = sem_agg.setdefault(
                prop,
                {
                    "property": prop,
                    "promised": bool(sem.get("promised", False)),
                    "checked": 0,
                    "violations": 0,
                    "timed_out": 0,
                    "example": None,
                },
            )
            entry["promised"] = entry["promised"] or bool(sem.get("promised", False))
            entry["checked"] += int(sem.get("checked") or 0)
            entry["violations"] += int(sem.get("violations") or 0)
            entry["timed_out"] += int(sem.get("timed_out") or 0)
            if sem.get("example") and not entry["example"]:
                entry["example"] = str(sem["example"])

    phases_summary: dict[str, dict[str, Any]] = {}
    for pname in phase_order:
        items = phase_buckets[pname]
        ops_rates = [
            float(ph["ops_per_s"])
            for ph in items
            if ph.get("ops_per_s") is not None
        ]
        mib_rates = [
            float(ph["throughput_bps"]) / 1048576.0
            for ph in items
            if ph.get("throughput_bps") is not None
        ]
        p50s = [
            float((ph.get("latency") or {})["p50_ns"])
            for ph in items
            if (ph.get("latency") or {}).get("p50_ns") is not None
        ]
        p99s = [
            float((ph.get("latency") or {})["p99_ns"])
            for ph in items
            if (ph.get("latency") or {}).get("p99_ns") is not None
        ]
        walls = [
            float(ph["wall_ns"]) / 1e9
            for ph in items
            if ph.get("wall_ns") is not None
        ]
        total_bytes = sum(int(ph.get("bytes") or 0) for ph in items)
        quals = [str(ph.get("timing_quality") or "") for ph in items]
        phases_summary[pname] = {
            "name": pname,
            "repeats": len(items),
            "ops_per_s": median_or_none(ops_rates),
            "mib_per_s": median_or_none(mib_rates),
            "p50_ns": median_or_none(p50s),
            "p99_ns": median_or_none(p99s),
            "wall_s": median_or_none(walls),
            "has_bytes": total_bytes > 0,
            "timing_quality": worst_timing_quality(quals),
        }

    promised_violations = sum(
        s["violations"] for s in sem_agg.values() if s["promised"]
    )
    if skipped_count == len(records):
        status = "SKIP"
    elif ok_count == len(records) and promised_violations == 0:
        status = "PASS"
    else:
        status = "FAIL"

    return {
        "status": status,
        "reason": errors[0] if errors else "",
        "repeats_ok": ok_count,
        "repeats_total": len(records),
        "phase_order": phase_order,
        "phases": phases_summary,
        "semantics": sem_agg,
        "timing_quality": worst_timing_quality(all_qualities),
        "errors": errors,
    }


def pick_metric(
    family: str, sb_ph: dict[str, Any] | None
) -> tuple[str, float | None]:
    if not sb_ph:
        return ("ops/s", None)
    if family in THROUGHPUT_FAMILIES and sb_ph.get("has_bytes") and (sb_ph.get("mib_per_s") or 0) > 0:
        return ("MiB/s", sb_ph.get("mib_per_s"))
    return ("ops/s", sb_ph.get("ops_per_s"))


def sem_badge(sem_map: dict[str, dict[str, Any]]) -> str:
    if not sem_map:
        return "-"
    promised = [s for s in sem_map.values() if s["promised"]]
    if not promised:
        return f"{len(sem_map)} obs"
    viols = sum(s["violations"] for s in promised)
    if viols > 0:
        return f"FAIL ({viols} viol)"
    return f"PASS ({len(promised)})"


def build_top_semantics(
    case_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build top-level semantics[] (for analyze_obs.py) and aggregated per-property table."""
    by_prop: dict[str, dict[str, Any]] = {}
    executed = 0
    failed = 0
    failed_names: list[str] = []

    for row in case_rows:
        sb = row["sandbox"]
        if sb["status"] != "SKIP":
            executed += 1
            if sb["status"] != "PASS":
                failed += 1
                failed_names.append(f"{row['case_id']}(sb={sb['status']})")
        for prop, s in (sb.get("semantics") or {}).items():
            agg = by_prop.setdefault(
                prop,
                {
                    "property": prop,
                    "promised": False,
                    "sandbox_checked": 0,
                    "sandbox_violations": 0,
                    "cases": [],
                },
            )
            agg["promised"] = agg["promised"] or bool(s["promised"])
            agg["sandbox_checked"] += int(s["checked"])
            agg["sandbox_violations"] += int(s["violations"])
            if row["case_id"] not in agg["cases"]:
                agg["cases"].append(row["case_id"])

    semantics_invariants: list[dict[str, Any]] = [
        {
            "name": "prism_all_executed_cases_passed",
            "passed": failed == 0,
            "expected": "0 failed cases on Bowl Sandbox",
            "observed": f"{executed - failed}/{executed} passed, {failed} failed",
            "evidence": ", ".join(failed_names[:10]) if failed_names else "all executed cases PASS",
        }
    ]

    prop_rows = sorted(by_prop.values(), key=lambda x: x["property"])
    for pr in prop_rows:
        if not pr["promised"]:
            continue
        semantics_invariants.append(
            {
                "name": f"prism_posix_{pr['property']}",
                "passed": pr["sandbox_violations"] == 0,
                "expected": "0 violations on promised local ext4 mount",
                "observed": f"sandbox={pr['sandbox_violations']}/{pr['sandbox_checked']}",
                "evidence": f"cases={','.join(pr['cases'])}",
            }
        )
    return semantics_invariants, prop_rows


def render_markdown(
    meta: dict[str, Any],
    case_rows: list[dict[str, Any]],
    prop_rows: list[dict[str, Any]],
) -> str:
    lines: list[str] = []
    lines.append("## Suite 7: AI Research & Coding-Agent POSIX Workflows (`prism`)")
    lines.append("")
    lines.append(
        f"> **Methodology & Hygiene Note**: Runs Meta's [`facebookresearch/prism`](https://github.com/facebookresearch/prism) "
        f"(`{meta['prism_version']}`, tiers=`{meta['tiers']}`, repeats=`{meta['repeats']}`, "
        f"`BOWL_VOLUME_BLOCK_DIRECT_IO={meta['block_direct_io']}`) inside **Bowl Sandbox** "
        f"(`8 vCPU / 16 GiB RAM`, ext4 over `vhost-user-blk`). Because Bowl volumes are single-sandbox "
        f"block devices (not multi-node shared mounts), scenarios defaulting to `cross_node` run with `same_node` to evaluate "
        f"multi-process concurrency & all 10 local ext4 POSIX guarantees. Values show **median** across repeats."
    )
    lines.append("")
    lines.append(
        f"- **Summary**: `{meta['passed_cases']}` PASS · `{meta['failed_cases']}` FAIL · "
        f"`{meta['skipped_cases']}` SKIP (of `{meta['total_cases']}` total PRISM scenarios)"
    )
    lines.append("")

    by_family: dict[str, list[dict[str, Any]]] = {}
    for row in case_rows:
        by_family.setdefault(row["family"], []).append(row)

    ordered_families = [f for f in FAMILY_ORDER if f in by_family] + [
        f for f in by_family if f not in FAMILY_ORDER
    ]

    for family in ordered_families:
        frows = by_family[family]
        lines.append(f"### {family}")
        lines.append("")
        lines.append(
            "| Case | Scenario | Ranks | Phase | Primary Metric | P50 | P99 | Timing | Semantics | Status |"
        )
        lines.append(
            "| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |"
        )

        for row in frows:
            sb = row["sandbox"]
            cid = row["case_id"]
            sc = row["scenario"]
            ranks = row["ranks"]

            if sb["status"] == "SKIP":
                reason = md_escape(sb.get("reason") or "skipped")
                lines.append(
                    f"| `{cid}` | `{sc}` | {ranks} | — | — | — | — | — | — | SKIP ({reason}) |"
                )
                continue

            phase_names = list(sb.get("phase_order") or [])
            if not phase_names:
                reason = md_escape(sb.get("reason") or "")
                st = sb["status"] if not reason else f"{sb['status']} ({reason[:80]})"
                lines.append(
                    f"| `{cid}` | `{sc}` | {ranks} | — | — | — | — | — | {sem_badge(sb['semantics'])} | {st} |"
                )
                continue

            for idx, pname in enumerate(phase_names):
                sph = sb["phases"].get(pname)
                unit, sval = pick_metric(family, sph)
                p50_str = fmt_ns(sph["p50_ns"]) if sph else "-"
                p99_str = fmt_ns(sph["p99_ns"]) if sph else "-"
                tq = sph["timing_quality"] if sph else "-"
                cid_cell = f"`{cid}`" if idx == 0 else ""
                sc_cell = f"`{sc}`" if idx == 0 else ""
                rk_cell = str(ranks) if idx == 0 else ""
                sem_cell = sem_badge(sb["semantics"]) if idx == 0 else ""
                st_cell = sb["status"] if idx == 0 else ""
                lines.append(
                    f"| {cid_cell} | {sc_cell} | {rk_cell} | `{pname}` | {fmt_rate(sval, unit)} | "
                    f"{p50_str} | {p99_str} | {tq} | {sem_cell} | {st_cell} |"
                )
        lines.append("")

    if prop_rows:
        lines.append("### POSIX Semantics Verification (`semantics[]`)")
        lines.append("")
        lines.append(
            "| Property | Promised (local ext4) | Checked | Violations | Verdict |"
        )
        lines.append("| :--- | :--- | ---: | ---: | :--- |")
        for pr in prop_rows:
            verdict = "PASS" if (not pr["promised"] or pr["sandbox_violations"] == 0) else "FAIL"
            lines.append(
                f"| `{pr['property']}` | {'yes' if pr['promised'] else 'no'} | "
                f"{pr['sandbox_checked']:,} | {pr['sandbox_violations']} | {verdict} |"
            )
        lines.append("")

    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description="Parse PRISM benchmark records (Bowl Sandbox)")
    ap.add_argument("--cases-file", required=True, type=pathlib.Path)
    ap.add_argument("--sandbox-dir", required=True, type=pathlib.Path)
    ap.add_argument("--prism-version", default="unknown")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--tiers", default="A B")
    ap.add_argument("--block-direct-io", default="false")
    ap.add_argument("--out-json", required=True, type=pathlib.Path)
    ap.add_argument("--out-md", required=True, type=pathlib.Path)
    args = ap.parse_args()

    cases = load_cases(args.cases_file)
    case_rows: list[dict[str, Any]] = []
    passed = failed = skipped = 0

    for case in cases:
        sb_res = load_arm_case(args.sandbox_dir, case)
        if sb_res["status"] == "SKIP":
            skipped += 1
        elif sb_res["status"] == "PASS":
            passed += 1
        else:
            failed += 1
        case_rows.append(
            {
                **case,
                "sandbox": sb_res,
            }
        )

    semantics_invariants, prop_rows = build_top_semantics(case_rows)
    meta = {
        "mode": "sandbox_only",
        "prism_version": args.prism_version,
        "repeats": args.repeats,
        "tiers": args.tiers,
        "block_direct_io": args.block_direct_io,
        "total_cases": len(case_rows),
        "passed_cases": passed,
        "failed_cases": failed,
        "skipped_cases": skipped,
    }

    payload = {
        "meta": meta,
        "semantics": semantics_invariants,
        "posix_properties": prop_rows,
        "cases": case_rows,
    }

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    md = render_markdown(meta, case_rows, prop_rows)
    args.out_md.parent.mkdir(parents=True, exist_ok=True)
    args.out_md.write_text(md, encoding="utf-8")

    all_sem_ok = all(item["passed"] for item in semantics_invariants)
    return 0 if (failed == 0 and all_sem_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
