#!/usr/bin/env python3
"""Offline observability analyzer for Bowl benchmark runs.

Reads `<results_dir>/obs/`, `<results_dir>/*_metrics.json`, and
`<results_dir>/{lifecycle,storage,prism}.json` (`semantics[]`) and generates
`<results_dir>/OBS_REPORT.md` organized around:
  1. Runtime Overview (what Bowl looked like while running)
  2. Performance Profile & Bottleneck Attribution
  3. Expected vs Actual Behavior & Invariants (#360/#361/#362/#343)
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sys
from typing import Any


FREEZE_ANOMALY_EVENTS = {
    "sandbox.freeze_fallback_thaw_failed",
    "sandbox.quiesce_thaw_failed",
    "sandbox.shutdown_freeze_failed",
}

CLEANUP_HYGIENE_EVENTS = {
    "ext4blk.cleanup_delta",
    "volume.reclaim_layer_failed",
    "volume.open_block_mount_rollback_failed",
    "volume.remove_delta_dir_failed",
    "sandbox.heartbeat_failed",
    "sandbox.create_rollback_failed",
    "sandbox.rollback_volume_failed",
    "sandbox.fork_rollback_branch_failed",
    "vhostblk.kick_waiter_init_failed",
    "vhostblk.kick_wait_failed",
}


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    idx = (len(s) - 1) * p
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (idx - lo)


def summarize_nums(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "mean": None, "p50": None, "p95": None, "max": None}
    return {
        "count": len(values),
        "mean": round(sum(values) / len(values), 2),
        "p50": round(pct(values, 0.50) or 0.0, 2),
        "p95": round(pct(values, 0.95) or 0.0, 2),
        "max": round(max(values), 2),
    }


def md_cell(v: Any) -> str:
    s = "-" if v is None else str(v)
    return s.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").replace("|", r"\|")


def fmt_num(v: Any, suffix: str = "") -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:.2f}{suffix}"
    return f"{v}{suffix}"


def fmt_bytes(b: Any) -> str:
    if b is None:
        return "-"
    v = float(b)
    sign = "-" if v < 0 else ""
    v = abs(v)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if v < 1024.0 or unit == "TiB":
            if unit == "B":
                return f"{sign}{int(round(v))} B"
            return f"{sign}{v:.2f} {unit}"
        v /= 1024.0
    return f"{sign}{v:.2f} TiB"


def parse_ts_epoch(raw: Any) -> float | None:
    if not isinstance(raw, str) or not raw:
        return None
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


def load_json(path: Path) -> Any:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def load_suite_runs(results_dir: Path) -> list[dict[str, Any]]:
    tsv = results_dir / "suite_runs.tsv"
    rows: list[dict[str, Any]] = []
    if not tsv.is_file():
        return rows
    for line in tsv.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) >= 3:
            rows.append({
                "suite": parts[0],
                "exit_code": int(parts[1]),
                "duration_s": int(parts[2]),
            })
    return rows


def load_jsonl_events(path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not path.is_file():
        return events
    with path.open(encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                events.append(obj)
    return events


def load_timeseries(path: Path) -> list[dict[str, float | str]]:
    rows: list[dict[str, float | str]] = []
    if not path.is_file():
        return rows
    with path.open(encoding="utf-8", errors="replace") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            parsed: dict[str, float | str] = {}
            for k, v in row.items():
                if k == "ts_utc":
                    parsed[k] = v or ""
                    continue
                try:
                    parsed[k] = float(v) if v not in (None, "") else 0.0
                except ValueError:
                    parsed[k] = 0.0
            rows.append(parsed)
    return rows


def parse_pg_snapshot(path: Path) -> dict[str, Any]:
    """Parse key counts from obs/pg/<suite>_after.txt produced by run_all.sh."""
    out: dict[str, Any] = {
        "layer_pending_deletes": None,
        "cache_pending_deletes": None,
        "branches_total": None,
        "branches_with_upper": None,
        "branches_upper_bytes": None,
        "active_mounts": 0,
        "top_tables": [],
    }
    if not path.is_file():
        return out
    section = ""
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if line.startswith("## "):
            section = line[3:].strip()
            continue
        if not line or line.startswith("-") or line.startswith("(") or line.startswith("#"):
            continue
        if "|" in line:
            cols = [c.strip() for c in line.split("|")]
            if cols and cols[0] in ("pending_count", "total_branches", "mode", "table_name"):
                continue
            if section == "layer.pending_object_deletes" and cols[0].isdigit():
                out["layer_pending_deletes"] = int(cols[0])
            elif section == "volume.layer_cache_pending_object_deletes" and cols[0].isdigit():
                out["cache_pending_deletes"] = int(cols[0])
            elif section == "volume.branches" and len(cols) >= 3 and cols[0].isdigit():
                out["branches_total"] = int(cols[0])
                out["branches_with_upper"] = int(cols[1]) if cols[1].isdigit() else 0
                out["branches_upper_bytes"] = int(cols[2]) if cols[2].isdigit() else 0
            elif section == "volume.mounts" and len(cols) >= 3 and cols[2].isdigit():
                out["active_mounts"] += int(cols[2])
            elif section == "pg_stat_user_tables" and len(cols) >= 5:
                out["top_tables"].append({
                    "table": cols[0],
                    "live_tup": cols[1],
                    "dead_tup": cols[2],
                    "total_pretty": cols[4],
                })
        elif section == "volume.layer_cache_pending_object_deletes" and line.isdigit():
            out["cache_pending_deletes"] = int(line)
    return out


def analyze_logs_for_suite(events: list[dict[str, Any]]) -> dict[str, Any]:
    create_stages: dict[str, list[float]] = defaultdict(list)
    op_durs: dict[str, list[float]] = defaultdict(list)
    mount_sources: Counter[str] = Counter()
    commit_paths: Counter[str] = Counter()
    commit_cache_modes: Counter[str] = Counter()
    replay_modes: Counter[str] = Counter()
    fallback_reasons: Counter[str] = Counter()
    replay_tree_ops: list[float] = []
    replay_dirty_lbas: list[float] = []
    slow_io: dict[str, list[float]] = defaultdict(list)
    slow_io_ts: list[float] = []
    auto_flush_ts: list[float] = []
    warn_error_counts: Counter[tuple[str, str]] = Counter()
    warn_error_samples: dict[tuple[str, str], dict[str, Any]] = {}
    freeze_anomalies: list[dict[str, Any]] = []
    cleanup_anomalies: list[dict[str, Any]] = []

    for ev in events:
        msg = str(ev.get("msg") or ev.get("event") or "")
        level = str(ev.get("level") or "").upper()
        ts = parse_ts_epoch(ev.get("time"))
        dur_ms = ev.get("duration_ms")
        err_str = str(ev.get("error") or "")

        if level in ("WARN", "ERROR"):
            key = (level, msg)
            warn_error_counts[key] += 1
            if key not in warn_error_samples:
                warn_error_samples[key] = ev

        if msg in FREEZE_ANOMALY_EVENTS or "thawed before snapshot completed" in err_str:
            freeze_anomalies.append(ev)
        if msg in CLEANUP_HYGIENE_EVENTS:
            cleanup_anomalies.append(ev)

        if msg == "sandbox.create" and not err_str:
            for k in ("storage_prepare_ms", "vmm_boot_ms", "agent_ready_ms", "bootstrap_ms", "total_ms"):
                if isinstance(ev.get(k), (int, float)):
                    create_stages[k].append(float(ev[k]))
        elif msg in (
            "sandbox.exec",
            "sandbox.fork",
            "sandbox.commit_active_mount",
            "sandbox.destroy",
            "sandbox.auto_flush",
            "sandbox.shutdown_flush",
            "volume.open_block_mount",
            "volume.flush_snapshot",
            "volume.commit",
        ):
            if isinstance(dur_ms, (int, float)):
                op_durs[msg].append(float(dur_ms))
            if msg == "sandbox.auto_flush" and ts is not None:
                auto_flush_ts.append(ts)
            if msg == "volume.open_block_mount":
                mount_sources[str(ev.get("source") or "unknown")] += 1
            elif msg == "volume.commit":
                commit_paths[str(ev.get("path") or "unknown")] += 1
                commit_cache_modes[str(ev.get("cache_mode") or "unknown")] += 1
            elif msg == "volume.flush_snapshot":
                mode = str(ev.get("mode") or "unknown")
                replay_modes[mode] += 1
                reason = str(ev.get("fallback_reason") or "")
                if reason:
                    fallback_reasons[reason] += 1
                if isinstance(ev.get("tree_ops"), (int, float)):
                    replay_tree_ops.append(float(ev["tree_ops"]))
                if isinstance(ev.get("dirty_lbas"), (int, float)):
                    replay_dirty_lbas.append(float(ev["dirty_lbas"]))
        elif msg in ("vhostblk.slow_io", "ext4blk.slow_io"):
            op = str(ev.get("op") or "unknown")
            if isinstance(dur_ms, (int, float)):
                slow_io[f"{msg}:{op}"].append(float(dur_ms))
            if ts is not None:
                slow_io_ts.append(ts)

    correlated_slow_io = 0
    if slow_io_ts and auto_flush_ts:
        for st in slow_io_ts:
            if any(abs(st - ft) <= 2.0 for ft in auto_flush_ts):
                correlated_slow_io += 1

    return {
        "total_events": len(events),
        "create_stages": {k: summarize_nums(v) for k, v in create_stages.items()},
        "op_durs": {k: summarize_nums(v) for k, v in sorted(op_durs.items())},
        "mount_sources": dict(mount_sources),
        "commit_paths": dict(commit_paths),
        "commit_cache_modes": dict(commit_cache_modes),
        "replay_modes": dict(replay_modes),
        "fallback_reasons": dict(fallback_reasons),
        "replay_tree_ops": summarize_nums(replay_tree_ops),
        "replay_dirty_lbas": summarize_nums(replay_dirty_lbas),
        "slow_io": {k: summarize_nums(v) for k, v in sorted(slow_io.items())},
        "slow_io_total": sum(len(v) for v in slow_io.values()),
        "slow_io_near_auto_flush": correlated_slow_io,
        "auto_flush_log_count": len(auto_flush_ts),
        "warn_error_counts": warn_error_counts,
        "warn_error_samples": warn_error_samples,
        "freeze_anomalies": freeze_anomalies,
        "cleanup_anomalies": cleanup_anomalies,
    }


def discover_suites(results_dir: Path, suite_runs: list[dict[str, Any]]) -> list[str]:
    ordered = [r["suite"] for r in suite_runs]
    seen = set(ordered)
    for p in sorted(results_dir.glob("*_metrics.json")):
        s = p.name.removesuffix("_metrics.json")
        if s not in seen:
            ordered.append(s)
            seen.add(s)
    obs_logs = results_dir / "obs" / "logs"
    if obs_logs.is_dir():
        for p in sorted(obs_logs.glob("*_bowld.jsonl")):
            s = p.name.removesuffix("_bowld.jsonl")
            if s not in seen:
                ordered.append(s)
                seen.add(s)
    return ordered


def load_suite_semantics(results_dir: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for suite in ("lifecycle", "storage", "prism"):
        data = load_json(results_dir / f"{suite}.json")
        if not isinstance(data, dict):
            continue
        sems = data.get("semantics")
        if not isinstance(sems, list):
            continue
        for item in sems:
            if not isinstance(item, dict):
                continue
            rows.append({
                "suite": suite,
                "name": str(item.get("name") or "unnamed"),
                "passed": bool(item.get("passed", False)),
                "expected": str(item.get("expected") or "-"),
                "observed": str(item.get("observed") or "-"),
                "evidence": str(item.get("evidence") or ""),
            })
    return rows


def build_report(results_dir: Path) -> tuple[str, dict[str, Any]]:
    spec = load_json(results_dir / "machine_spec.json") or {}
    suite_runs = load_suite_runs(results_dir)
    suites = discover_suites(results_dir, suite_runs)
    obs_dir = results_dir / "obs"

    metrics_by_suite: dict[str, dict[str, Any]] = {}
    logs_by_suite: dict[str, dict[str, Any]] = {}
    ts_by_suite: dict[str, list[dict[str, float | str]]] = {}
    pg_by_suite: dict[str, dict[str, Any]] = {}

    for s in suites:
        m = load_json(results_dir / f"{s}_metrics.json")
        if isinstance(m, dict):
            metrics_by_suite[s] = m
        log_path = obs_dir / "logs" / f"{s}_bowld.jsonl"
        logs_by_suite[s] = analyze_logs_for_suite(load_jsonl_events(log_path))
        ts_by_suite[s] = load_timeseries(obs_dir / "timeseries" / f"{s}.csv")
        pg_by_suite[s] = parse_pg_snapshot(obs_dir / "pg" / f"{s}_after.txt")

    # Fallback: if no per-suite logs exist, inspect combined obs/logs/bowld.jsonl
    all_log_events_count = sum(v["total_events"] for v in logs_by_suite.values())
    combined_log = obs_dir / "logs" / "bowld.jsonl"
    if all_log_events_count == 0 and combined_log.is_file():
        logs_by_suite["_combined"] = analyze_logs_for_suite(load_jsonl_events(combined_log))

    pprof_files = sorted((obs_dir / "pprof").glob("*.pb.gz")) if (obs_dir / "pprof").is_dir() else []
    trace_files = sorted((obs_dir / "traces").glob("*.out")) if (obs_dir / "traces").is_dir() else []
    suite_semantics = load_suite_semantics(results_dir)

    lines: list[str] = [
        "# Bowl Benchmark Observability Report (`OBS_REPORT`)",
        "",
        f"- **Generated At (UTC)**: `{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}`",
        f"- **Results Directory**: `{results_dir}`",
    ]
    stack = spec.get("stack") or {}
    if stack:
        lines.append(
            f"- **Bowl Stack**: commit `{stack.get('bowl_commit', 'unknown')}`, "
            f"`flush_threshold={stack.get('volume_block_flush_threshold_bytes', 'default')}`, "
            f"`flush_interval={stack.get('volume_block_flush_min_interval', 'default')}`, "
            f"`delete_grace={stack.get('volume_pending_delete_grace', 'default')}`, "
            f"`flight_recorder={stack.get('flight_recorder_enabled', False)}`"
        )
    lines.extend([
        f"- **Captured Artifacts**: `{len(metrics_by_suite)}` metrics JSONs, "
        f"`{sum(1 for v in logs_by_suite.values() if v['total_events'] > 0)}` JSONL logs, "
        f"`{sum(1 for v in ts_by_suite.values() if v)}` timeseries CSVs, "
        f"`{len(pprof_files)}` pprof profiles, `{len(trace_files)}` flight-recorder traces",
        "",
    ])

    # =========================================================================
    # SECTION 1: Runtime Overview
    # =========================================================================
    lines.extend([
        "---",
        "",
        "## 1. Runtime Overview — What Bowl Looked Like While Running",
        "",
    ])

    if suite_runs:
        lines.extend([
            "### 1.1 Suite Execution & Resource Peaks",
            "",
            "| Suite | Status | Dur (s) | Peak Active SB | Peak Inflight | Goroutines (end / Δ) | Peak Heap | GC Pause (ms) | Peak `bowld` RSS | `ext4blk` Hit % |",
            "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        for row in suite_runs:
            s = row["suite"]
            st = "PASS" if row["exit_code"] == 0 else f"FAIL ({row['exit_code']})"
            m = metrics_by_suite.get(s) or {}
            ts_rows = ts_by_suite.get(s) or []
            peak_sb = max((int(r.get("active_sandboxes", 0)) for r in ts_rows), default=None)
            peak_inf = max((int(r.get("vhostblk_inflight", 0)) for r in ts_rows), default=None)
            peak_rss_kb = max((float(r.get("rss_kb", 0)) for r in ts_rows), default=None)
            peak_heap = max((float(r.get("heap_alloc_bytes", 0)) for r in ts_rows), default=None)
            go_rt = m.get("go_runtime") or {}
            gor = go_rt.get("goroutines") or {}
            gor_str = f"{gor['after']} ({gor['delta']:+})" if "after" in gor else "-"
            if peak_heap is None and isinstance(go_rt.get("heap_alloc_bytes"), dict):
                peak_heap = go_rt["heap_alloc_bytes"].get("after")
            gc_ms = go_rt.get("gc_pause_ms_delta")
            ext4 = (m.get("storage") or {}).get("ext4blk") or {}
            hit_pct = f"{ext4['cache_hit_pct']:.2f}%" if ext4.get("cache_hit_pct") is not None else "-"
            rss_str = fmt_bytes(peak_rss_kb * 1024.0) if peak_rss_kb else "-"
            lines.append(
                f"| `{s}` | {st} | {row['duration_s']} | {fmt_num(peak_sb)} | {fmt_num(peak_inf)} "
                f"| {gor_str} | {fmt_bytes(peak_heap)} | {fmt_num(gc_ms)} | {rss_str} | {hit_pct} |"
            )
        lines.append("")

    # Aggregate lifecycle stage breakdown across all logs
    agg_create: dict[str, list[float]] = defaultdict(list)
    agg_ops: dict[str, list[float]] = defaultdict(list)
    agg_mount_sources: Counter[str] = Counter()
    agg_commit_paths: Counter[str] = Counter()
    agg_commit_cache: Counter[str] = Counter()
    for s_key in logs_by_suite:
        log_path = combined_log if s_key == "_combined" else (obs_dir / "logs" / f"{s_key}_bowld.jsonl")
        for ev in load_jsonl_events(log_path):
            msg = str(ev.get("msg") or ev.get("event") or "")
            err_str = str(ev.get("error") or "")
            if msg == "sandbox.create" and not err_str:
                for k in ("storage_prepare_ms", "vmm_boot_ms", "agent_ready_ms", "bootstrap_ms", "total_ms"):
                    if isinstance(ev.get(k), (int, float)):
                        agg_create[k].append(float(ev[k]))
            elif msg in (
                "sandbox.exec",
                "sandbox.fork",
                "sandbox.commit_active_mount",
                "sandbox.destroy",
                "sandbox.auto_flush",
                "sandbox.shutdown_flush",
                "volume.open_block_mount",
                "volume.flush_snapshot",
                "volume.commit",
            ):
                if isinstance(ev.get("duration_ms"), (int, float)):
                    agg_ops[msg].append(float(ev["duration_ms"]))
        agg_mount_sources.update(logs_by_suite[s_key]["mount_sources"])
        agg_commit_paths.update(logs_by_suite[s_key]["commit_paths"])
        agg_commit_cache.update(logs_by_suite[s_key]["commit_cache_modes"])

    if agg_create:
        lines.extend([
            "### 1.2 Sandbox Boot Stage Decomposition (`sandbox.create` JSONL)",
            "",
            "| Stage | Count | Mean (ms) | p50 (ms) | p95 (ms) | Max (ms) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: |",
        ])
        for stage in ("storage_prepare_ms", "vmm_boot_ms", "agent_ready_ms", "bootstrap_ms", "total_ms"):
            st = summarize_nums(agg_create.get(stage, []))
            if st["count"] > 0:
                lines.append(
                    f"| `{stage}` | {st['count']} | {fmt_num(st['mean'])} | {fmt_num(st['p50'])} "
                    f"| {fmt_num(st['p95'])} | {fmt_num(st['max'])} |"
                )
        lines.append("")

    if agg_ops:
        lines.extend([
            "### 1.3 Runtime Operation Breakdown (Server-Side `bowld` JSONL)",
            "",
            "| Event | Count | Mean (ms) | p50 (ms) | p95 (ms) | Max (ms) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: |",
        ])
        for ev_name in sorted(agg_ops.keys()):
            st = summarize_nums(agg_ops[ev_name])
            lines.append(
                f"| `{ev_name}` | {st['count']} | {fmt_num(st['mean'])} | {fmt_num(st['p50'])} "
                f"| {fmt_num(st['p95'])} | {fmt_num(st['max'])} |"
            )
        lines.append("")

    if agg_mount_sources or agg_commit_paths:
        lines.extend([
            "### 1.4 Mount & Commit Path Distribution (`#362`)",
            "",
            f"- **Block Mount Sources (`volume.open_block_mount`)**: `{dict(sorted(agg_mount_sources.items())) or '{}'}`",
            f"- **Commit Dispatch Paths (`volume.commit`)**: `{dict(sorted(agg_commit_paths.items())) or '{}'}`",
            f"- **Layer Cache Build Modes (`volume.commit`)**: `{dict(sorted(agg_commit_cache.items())) or '{}'}`",
            "",
        ])

    # =========================================================================
    # SECTION 2: Performance Profile & Bottlenecks
    # =========================================================================
    lines.extend([
        "---",
        "",
        "## 2. Performance Profile & Bottleneck Attribution",
        "",
    ])

    if metrics_by_suite:
        lines.extend([
            "### 2.1 Three-Layer Storage I/O Latency Attribution (vhostblk -> ext4blk -> objectstore)",
            "",
            "| Suite | `vhostblk` read p50/p99 (ms) | `vhostblk` write p50/p99 (ms) | `ext4blk` read p50/p99 (ms) | `ext4blk` write p50/p99 (ms) | `ext4blk` CoW Faults | `objectstore` put p50/p99 (ms) | `objectstore` read_at p50/p99 (ms) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        for s in suites:
            m = metrics_by_suite.get(s)
            if not m:
                continue
            st = m.get("storage") or {}
            vh = (st.get("vhostblk") or {}).get("ops") or {}
            e4 = st.get("ext4blk") or {}
            obj = (st.get("objectstore") or {}).get("ops") or {}

            def lat_pair(d: dict[str, Any] | None) -> str:
                if not d or not d.get("count"):
                    return "-"
                return f"{fmt_num(d.get('p50_ms'))} / {fmt_num(d.get('p99_ms'))}"

            lines.append(
                f"| `{s}` "
                f"| {lat_pair((vh.get('read') or {}).get('latency'))} "
                f"| {lat_pair((vh.get('write') or {}).get('latency'))} "
                f"| {lat_pair((e4.get('latency') or {}).get('read'))} "
                f"| {lat_pair((e4.get('latency') or {}).get('write'))} "
                f"| {e4.get('cow_faults_total', '-')} "
                f"| {lat_pair((obj.get('put') or {}).get('latency'))} "
                f"| {lat_pair((obj.get('read_at') or {}).get('latency'))} |"
            )
        lines.append("")

        # Top control-plane routes by p95 across suites
        route_rows: list[tuple[str, str, int, float | None, float | None, float | None]] = []
        for s in suites:
            m = metrics_by_suite.get(s) or {}
            by_route = (m.get("http") or {}).get("by_route") or {}
            for route, info in by_route.items():
                reqs = int(info.get("requests_total") or 0)
                if reqs <= 0:
                    continue
                lat = info.get("latency") or {}
                route_rows.append((s, route, reqs, lat.get("mean_ms"), lat.get("p50_ms"), lat.get("p95_ms")))
        if route_rows:
            route_rows.sort(key=lambda r: (-(r[5] or 0.0), -r[2]))
            lines.extend([
                "### 2.2 Slowest Control-Plane HTTP Routes (Top 15 by p95)",
                "",
                "| Suite | Route | Requests | Mean (ms) | p50 (ms) | p95 (ms) |",
                "| :--- | :--- | ---: | ---: | ---: | ---: |",
            ])
            for s, route, reqs, mean_ms, p50_ms, p95_ms in route_rows[:15]:
                lines.append(
                    f"| `{s}` | `{route}` | {reqs} | {fmt_num(mean_ms)} | {fmt_num(p50_ms)} | {fmt_num(p95_ms)} |"
                )
            lines.append("")

    # Slow I/O stall & auto-flush correlation
    slow_rows = [(s, d) for s, d in logs_by_suite.items() if d["slow_io_total"] > 0 or d["auto_flush_log_count"] > 0]
    if slow_rows:
        lines.extend([
            "### 2.3 Slow Block I/O Warnings (>100ms) & Auto-Flush Correlation",
            "",
            "| Suite | Slow I/O Warnings | Near Auto-Flush (±2s) | Auto-Flushes Logged | Breakdown (`event:op`: count / p95 / max ms) |",
            "| :--- | ---: | ---: | ---: | :--- |",
        ])
        for s, d in slow_rows:
            bk = ", ".join(
                f"`{k}`={v['count']} (p95={v['p95']}ms, max={v['max']}ms)"
                for k, v in d["slow_io"].items()
            ) or "-"
            lines.append(
                f"| `{s}` | {d['slow_io_total']} | {d['slow_io_near_auto_flush']} "
                f"| {d['auto_flush_log_count']} | {bk} |"
            )
        lines.append("")

    # PG pool & table state
    pg_any = any(
        (metrics_by_suite.get(s) or {}).get("pg") or pg_by_suite.get(s, {}).get("branches_total") is not None
        for s in suites
    )
    if pg_any:
        lines.extend([
            "### 2.4 PostgreSQL Pool Contention & State After Each Suite",
            "",
            "| Suite | Pool Acq/Max | Empty Acquires (Δ) | Empty Wait (s) | Branches (with Upper) | Pending Obj Deletes | Active Mounts |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        for s in suites:
            pg_m = ((metrics_by_suite.get(s) or {}).get("pg") or {}).get("pgx_pool") or {}
            pg_s = pg_by_suite.get(s) or {}
            pool_str = f"{pg_m.get('acquired_conns', '-')}/{pg_m.get('max_conns', '-')}" if pg_m else "-"
            br_str = (
                f"{pg_s['branches_total']} ({pg_s['branches_with_upper']})"
                if pg_s.get("branches_total") is not None
                else "-"
            )
            lines.append(
                f"| `{s}` | {pool_str} | {pg_m.get('empty_acquire_total', '-')} "
                f"| {fmt_num(pg_m.get('empty_acquire_wait_seconds_total'))} "
                f"| {br_str} | {fmt_num(pg_s.get('layer_pending_deletes'))} "
                f"| {pg_s.get('active_mounts', '-')} |"
            )
        lines.append("")

    if pprof_files or trace_files:
        lines.extend(["### 2.5 Captured Profiles & Flight-Recorder Traces", ""])
        for p in pprof_files:
            lines.append(f"- `go tool pprof -top {p}`")
        for t in trace_files:
            lines.append(f"- `go tool trace {t}`")
        lines.append("")

    # =========================================================================
    # SECTION 3: Expected vs Actual Behavior & Invariants
    # =========================================================================
    lines.extend([
        "---",
        "",
        "## 3. Expected vs Actual Behavior & Invariants (`#360` / `#361` / `#362` / `#343`)",
        "",
    ])

    invariants: list[dict[str, str]] = []

    def add_inv(name: str, status: str, expected: str, observed: str) -> None:
        invariants.append({
            "name": name,
            "status": status,
            "expected": expected,
            "observed": observed,
        })

    # 3a. #360 Incremental ext4 replay
    total_inc = 0
    total_fb = 0
    total_noop = 0
    all_fb_reasons: Counter[str] = Counter()
    for s in suites:
        rep = ((metrics_by_suite.get(s) or {}).get("storage") or {}).get("replay") or {}
        bm = rep.get("by_mode") or {}
        total_inc += int(bm.get("incremental", 0))
        total_fb += int(bm.get("full_fallback", 0))
        total_noop += int(bm.get("no_changes", 0))
        all_fb_reasons.update(logs_by_suite[s]["fallback_reasons"])
    if total_inc + total_fb + total_noop > 0:
        status = "PASS" if total_fb == 0 else "WARN"
        add_inv(
            "#360 incremental_ext4_replay",
            status,
            "full_fallback == 0 on incremental workloads",
            f"incremental={total_inc}, full_fallback={total_fb}, no_changes={total_noop}, reasons={dict(all_fb_reasons) or '{}'}",
        )
    else:
        add_inv("#360 incremental_ext4_replay", "INFO", "replay counter present", "no replays observed")

    # 3b. #362 Auto-flush & interference check
    af_ok_total = 0
    af_err_total = 0
    af_io_suites: list[str] = []
    for s in suites:
        fl = ((metrics_by_suite.get(s) or {}).get("sandbox") or {}).get("flushes") or {}
        af = fl.get("auto") or {}
        ok_n = int(af.get("ok", 0))
        err_n = int(af.get("error", 0))
        af_ok_total += ok_n
        af_err_total += err_n
        if s in ("fio", "mdtest", "juicefs-bench", "prism") and (ok_n > 0 or err_n > 0):
            af_io_suites.append(f"{s}(ok={ok_n},err={err_n})")
    af_status = "FAIL" if af_err_total > 0 else ("WARN" if af_io_suites else "PASS")
    add_inv(
        "#362 auto_flush_health_and_isolation",
        af_status,
        "auto_flush errors == 0; flag if firing mid-I/O suite",
        f"total ok={af_ok_total}, err={af_err_total}; during I/O suites: {', '.join(af_io_suites) or 'none'}",
    )

    # 3c. #362 Sync shutdown flush reliability
    sf_ok_total = 0
    sf_err_total = 0
    sf_skip_total = 0
    for s in suites:
        fl = ((metrics_by_suite.get(s) or {}).get("sandbox") or {}).get("flushes") or {}
        sf = fl.get("shutdown") or {}
        sf_ok_total += int(sf.get("ok", 0))
        sf_err_total += int(sf.get("error", 0))
        sf_skip_total += int(sf.get("skipped", 0))
    sf_status = "FAIL" if (sf_err_total > 0 or sf_skip_total > 0) else "PASS"
    add_inv(
        "#362 shutdown_flush_reliability",
        sf_status,
        "shutdown error == 0 and skipped == 0",
        f"ok={sf_ok_total}, error={sf_err_total}, skipped={sf_skip_total}",
    )

    # 3d. #361 PendingDeleteGrace queue check
    pending_after_storage = pg_by_suite.get("storage", {}).get("layer_pending_deletes")
    max_pending = max(
        (v["layer_pending_deletes"] for v in pg_by_suite.values() if v.get("layer_pending_deletes") is not None),
        default=None,
    )
    if max_pending is not None:
        p_status = "PASS" if (pending_after_storage in (None, 0)) else "WARN"
        add_inv(
            "#361 pending_delete_grace_queue",
            p_status,
            "drained after storage suite (0 pending deletes)",
            f"after_storage={pending_after_storage}, max_observed_across_suites={max_pending}",
        )

    # 3e. #343 Freeze watchdog & fallback thaw hygiene
    total_freeze_anoms = sum(len(v["freeze_anomalies"]) for v in logs_by_suite.values())
    add_inv(
        "#343 freeze_watchdog_and_thaw",
        "PASS" if total_freeze_anoms == 0 else "FAIL",
        "0 freeze/thaw fallback or premature-thaw errors",
        f"anomalies={total_freeze_anoms}",
    )

    # 3f. Global error & leak hygiene
    http_5xx = 0
    io_errs = 0
    end_active_sb = 0
    end_inflight = 0
    for s in suites:
        m = metrics_by_suite.get(s) or {}
        http_5xx += int(((m.get("http") or {}).get("by_status_class") or {}).get("5xx", 0))
        st = m.get("storage") or {}
        for layer_key in ("vhostblk", "objectstore"):
            for op_info in ((st.get(layer_key) or {}).get("ops") or {}).values():
                io_errs += int(op_info.get("errors", 0))
        for err_val in ((st.get("ext4blk") or {}).get("errors") or {}).values():
            io_errs += int(err_val)
        sb_after = (((m.get("sandbox") or {}).get("active_sandboxes") or {}).get("after") or 0)
        inf_after = ((st.get("vhostblk") or {}).get("inflight") or 0)
        end_active_sb = max(end_active_sb, int(sb_after))
        end_inflight = max(end_inflight, int(inf_after))
    total_cleanup_anoms = sum(len(v["cleanup_anomalies"]) for v in logs_by_suite.values())
    hygiene_ok = (http_5xx == 0 and io_errs == 0 and end_active_sb == 0 and end_inflight == 0 and total_cleanup_anoms == 0)
    add_inv(
        "global_error_and_leak_hygiene",
        "PASS" if hygiene_ok else "FAIL",
        "http_5xx=0, io_errs=0, active_sb=0, inflight=0, cleanup_warns=0",
        f"http_5xx={http_5xx}, io_errs={io_errs}, max_end_active_sb={end_active_sb}, max_end_inflight={end_inflight}, cleanup_warns={total_cleanup_anoms}",
    )

    lines.extend([
        "### 3.1 Cross-Suite Observability Invariants",
        "",
        "| Invariant | Status | Expected | Observed |",
        "| :--- | :---: | :--- | :--- |",
    ])
    for inv in invariants:
        lines.append(
            f"| `{md_cell(inv['name'])}` | **{md_cell(inv['status'])}** "
            f"| {md_cell(inv['expected'])} | {md_cell(inv['observed'])} |"
        )
    lines.append("")

    if suite_semantics:
        lines.extend([
            "### 3.2 Suite Built-In `semantics[]` Assertions (`lifecycle` / `storage` / `prism`)",
            "",
            "| Suite | Invariant | Status | Expected | Observed |",
            "| :--- | :--- | :---: | :--- | :--- |",
        ])
        for sem in suite_semantics:
            st_lbl = "**PASS**" if sem["passed"] else "**FAIL**"
            lines.append(
                f"| `{md_cell(sem['suite'])}` | `{md_cell(sem['name'])}` | {st_lbl} "
                f"| {md_cell(sem['expected'])} | {md_cell(sem['observed'])} |"
            )
        lines.append("")

    # Aggregated WARN / ERROR log summary
    agg_warns: Counter[tuple[str, str]] = Counter()
    for d in logs_by_suite.values():
        agg_warns.update(d["warn_error_counts"])
    if agg_warns:
        lines.extend([
            "### 3.3 Aggregated `bowld` WARN / ERROR Log Summary",
            "",
            "| Level | Event | Count |",
            "| :--- | :--- | ---: |",
        ])
        for (lvl, msg), cnt in agg_warns.most_common(30):
            lines.append(f"| `{md_cell(lvl)}` | `{md_cell(msg)}` | {cnt} |")
        lines.append("")
    else:
        lines.extend(["### 3.3 Aggregated `bowld` WARN / ERROR Log Summary", "", "_Zero WARN/ERROR log events observed._", ""])

    summary_payload = {
        "suites": suites,
        "invariants": invariants,
        "suite_semantics": suite_semantics,
        "warn_error_counts": {f"{lvl}:{msg}": cnt for (lvl, msg), cnt in agg_warns.items()},
    }
    return "\n".join(lines), summary_payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Analyze Bowl benchmark observability artifacts and emit OBS_REPORT.md."
    )
    parser.add_argument("results_dir", help="Path to benchmark results directory")
    parser.add_argument("out_md", help="Path to output Markdown report (OBS_REPORT.md)")
    parser.add_argument("--out-json", default="", help="Optional path to output structured JSON summary")
    args = parser.parse_args(argv)

    results_dir = Path(args.results_dir)
    out_md = Path(args.out_md)
    md, payload = build_report(results_dir)

    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text(md, encoding="utf-8")

    if args.out_json:
        out_json = Path(args.out_json)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
