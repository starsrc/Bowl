#!/usr/bin/env python3
"""Parse fio --output-format=json files from Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

JOB_SPECS = [
    ("seq_write_1m", "Seq Write 1M (O_DIRECT, QD32x8, 32GiB 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_1m", "Seq Read 1M (O_DIRECT, QD32x8, 32GiB 1-pass, cold)", "bw", "read"),
    ("seq_write_128k", "Seq Write 128K (O_DIRECT, QD32x8, 32GiB 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_128k", "Seq Read 128K (O_DIRECT, QD32x8, 32GiB 1-pass, cold)", "bw", "read"),
    ("rand_write_4k_peak", "Rand Write 4K Peak (O_DIRECT, QD64x8, end_fsync)", "iops", "write"),
    ("rand_read_4k_peak", "Rand Read 4K Peak (O_DIRECT, QD64x8, cold)", "iops", "read"),
    ("rand_rw_4k_70_30", "Rand RW 4K 70/30 (O_DIRECT, QD64x8, end_fsync)", "iops", "mixed"),
    ("rand_read_4k_peak_uring", "Rand Read 4K Peak io_uring (O_DIRECT, QD64x8)", "iops", "read"),
    ("rand_read_4k_lat", "Rand Read 4K Latency (O_DIRECT, QD1x1, cold)", "lat", "read"),
    ("rand_read_4k_lat_uring", "Rand Read 4K Latency io_uring (O_DIRECT, QD1x1)", "lat", "read"),
    ("rand_write_4k_lat", "Rand Write 4K Latency (O_DIRECT, QD1x1, prealloc, end_fsync)", "lat", "write"),
    ("rand_write_4k_fdatasync_lat", "Rand Write 4K Durable (O_DIRECT, QD1x1, prealloc, fdatasync=1)", "lat_sync", "write"),
    ("seq_write_1m_buf", "Seq Write 1M Buffered 32GiB (psync, 8j, 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_1m_buf", "Seq Read 1M Buffered 32GiB (psync, 8j, 1-pass, cold)", "bw", "read"),
]


def _extract_dir(section: dict) -> dict:
    clat = section.get("clat_ns") or {}
    pct = clat.get("percentile") or {}
    bw_bytes = float(section.get("bw_bytes", 0.0))
    return {
        "bw_bytes": bw_bytes,
        "bw_mib_s": round(bw_bytes / 1048576.0, 2),
        "bw_mb_s": round(bw_bytes / 1000000.0, 2),
        "iops": round(float(section.get("iops", 0.0)), 1),
        "clat_mean_us": round(float(clat.get("mean", 0.0)) / 1000.0, 2),
        "clat_p50_us": round(float(pct.get("50.000000", 0.0)) / 1000.0, 2),
        "clat_p95_us": round(float(pct.get("95.000000", 0.0)) / 1000.0, 2),
        "clat_p99_us": round(float(pct.get("99.000000", 0.0)) / 1000.0, 2),
        "clat_p999_us": round(float(pct.get("99.900000", 0.0)) / 1000.0, 2),
    }


def _extract_sync(section: dict) -> dict:
    lat = section.get("lat_ns") or {}
    pct = lat.get("percentile") or {}
    return {
        "sync_mean_us": round(float(lat.get("mean", 0.0)) / 1000.0, 2),
        "sync_p50_us": round(float(pct.get("50.000000", 0.0)) / 1000.0, 2),
        "sync_p95_us": round(float(pct.get("95.000000", 0.0)) / 1000.0, 2),
        "sync_p99_us": round(float(pct.get("99.000000", 0.0)) / 1000.0, 2),
    }


def parse_job_file(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("skipped"):
        return {"skipped": True, "reason": data.get("reason", "skipped")}
    j = data["jobs"][0]
    read_m = _extract_dir(j.get("read", {}))
    write_m = _extract_dir(j.get("write", {}))
    sync_m = _extract_sync(j.get("sync", {}))
    return {
        "skipped": False,
        "fio_version": data.get("fio version", ""),
        "read": read_m,
        "write": write_m,
        "sync": sync_m,
        "total_bw_mib_s": round(read_m["bw_mib_s"] + write_m["bw_mib_s"], 2),
        "total_bw_mb_s": round(read_m["bw_mb_s"] + write_m["bw_mb_s"], 2),
        "total_iops": round(read_m["iops"] + write_m["iops"], 1),
    }


def build_report(sb_dir: Path) -> tuple[dict, str]:
    records = []
    for job_id, label, kind, direction in JOB_SPECS:
        records.append(
            {
                "job": job_id,
                "label": label,
                "kind": kind,
                "direction": direction,
                "sandbox": parse_job_file(sb_dir / f"{job_id}.json"),
            }
        )

    summary = {"benchmark": "fio", "jobs": records}

    md = [
        "## 2. Filesystem Performance Ceiling (`fio`)",
        "",
        "> Sequential throughput jobs run single-pass without `--time_based=1`; QD1 write jobs overwrite pre-written 1 GiB files (`--overwrite=1`). All jobs drop Guest and Host page caches prior to execution.",
        "",
        "### Throughput & Peak IOPS",
        "",
        "| Workload | MiB/s | IOPS | P99 (µs) |",
        "| :--- | ---: | ---: | ---: |",
    ]

    for rec in records:
        if rec["kind"] not in ("bw", "iops"):
            continue
        s, d = rec["sandbox"], rec["direction"]
        if s.get("skipped"):
            md.append(f"| {rec['label']} | SKIP ({s['reason']}) | — | — |")
            continue
        if d == "mixed":
            bw, iops = s["total_bw_mib_s"], s["total_iops"]
            p99 = max(s["read"]["clat_p99_us"], s["write"]["clat_p99_us"])
        else:
            bw, iops, p99 = s[d]["bw_mib_s"], s[d]["iops"], s[d]["clat_p99_us"]
        md.append(f"| {rec['label']} | {bw:.2f} | {iops:,.1f} | {p99:,.1f} |")

    md.extend(
        [
            "",
            "### Single-Stream QD1 4K Latency (`iodepth=1, numjobs=1`)",
            "",
            "| Workload | IOPS | Mean (µs) | P50 / P95 / P99 (µs) |",
            "| :--- | ---: | ---: | ---: |",
        ]
    )

    for rec in records:
        if rec["kind"] not in ("lat", "lat_sync"):
            continue
        s, d = rec["sandbox"], rec["direction"]
        if s.get("skipped"):
            md.append(f"| {rec['label']} | SKIP ({s['reason']}) | — | — |")
            continue
        iops = s[d]["iops"]
        if rec["kind"] == "lat_sync":
            mean = s[d]["clat_mean_us"] + s["sync"]["sync_mean_us"]
            pcts = f"{s['sync']['sync_p50_us']:.1f} / {s['sync']['sync_p95_us']:.1f} / {s['sync']['sync_p99_us']:.1f} (sync)"
        else:
            mean = s[d]["clat_mean_us"]
            pcts = f"{s[d]['clat_p50_us']:.1f} / {s[d]['clat_p95_us']:.1f} / {s[d]['clat_p99_us']:.1f}"
        md.append(f"| {rec['label']} | {iops:,.1f} | {mean:,.2f} | {pcts} |")

    md.append("")
    return summary, "\n".join(md)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse fio JSON outputs.")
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
