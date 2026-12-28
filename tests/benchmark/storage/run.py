#!/usr/bin/env python3
"""Bowl Storage & Zero-Copy Efficiency Benchmark (S0-S4).

Measures true physical host disk consumption (`du -B1 -s` allocated blocks)
separated cleanly into Data (`objects/` + `blocks/branch-deltas/`), Metadata
(PostgreSQL `pg_database_size`), and Bounded Cache (`blocks/image-cache/`),
plus Prism-style behavioral `semantics[]` invariants across:
  S0: Empirical ext4 `cp -a` baseline anchor (N=1, 10) on Raw Disk (`/workspace`)
  S1: 1-to-N zero-copy fan-out (N=10, 50, 100) across branch_only,
      sandbox_pinned_commit_ro (--commit), sandbox_rw_live, and sandbox_rw_after_rm
  S2: 1-to-N partial mutations (N=10, 50) across 3 physical states:
      Live Uncommitted -> Flushed Upper at Rest (sandbox rm) -> Committed at Rest
  S3: Fast single-sandbox deep agent checkpoint chain (G=50 generations)
  S4: Branch pruning (45/50) & two-stage PendingDeleteGrace (#361) reclamation
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import random
import shlex
import shutil
import subprocess
import sys
import time
from typing import Any


BENCH_DIR = str(Path(__file__).resolve().parents[1])
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

from common.bowl_client import (
    BowlClient,
    ResourceGuard,
    detect_bowl_commit,
    format_semantics_markdown,
    load_env_file,
    make_semantic,
    parse_go_duration_s,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
MIB = 1024 * 1024


@dataclass
class Config:
    bench_data_dir: Path
    raw_dir: Path
    bowl_data_dir: Path
    results_dir: Path
    volumes_env: Path
    bowl_bin: str
    bowl_sock: str
    database_url: str
    bowl_commit: str
    block_direct_io: str
    block_flush_threshold_bytes: int
    block_flush_min_interval: str
    pending_delete_grace: str
    pending_delete_grace_s: float
    repo_vol_id: str
    sb_vcpu: int
    sb_mem_mib: int
    generations: int
    max_workers: int
    run_tag: str


def resolve_config(args: argparse.Namespace) -> Config:
    bench_data_dir = Path(os.environ.get("BENCH_DATA_DIR", "/mnt/bench-data"))
    volumes_env = Path(
        os.environ.get("BENCH_VOLUMES_ENV", str(bench_data_dir / "volumes.env"))
    )
    file_env = load_env_file(volumes_env)

    def get_var(key: str, default: str = "") -> str:
        val = os.environ.get(key)
        if val is not None and val != "":
            return val
        return file_env.get(key, default)

    default_bowl_bin = str(REPO_ROOT / "bin" / "bowl")
    if not Path(default_bowl_bin).exists():
        default_bowl_bin = "bowl"

    flush_thresh_raw = get_var("BOWL_VOLUME_BLOCK_FLUSH_THRESHOLD_BYTES", str(64 * MIB))
    try:
        flush_thresh = int(flush_thresh_raw)
    except ValueError:
        flush_thresh = 64 * MIB
    flush_interval_raw = get_var("BOWL_VOLUME_BLOCK_FLUSH_MIN_INTERVAL", "10s")
    grace_raw = get_var("BOWL_VOLUME_PENDING_DELETE_GRACE", "30s")

    return Config(
        bench_data_dir=bench_data_dir,
        raw_dir=Path(get_var("BENCH_RAW_DIR", str(bench_data_dir / "raw-work"))),
        bowl_data_dir=Path(get_var("BOWL_DATA_DIR", str(bench_data_dir / "bowl-data"))),
        results_dir=Path(get_var("BENCH_RESULTS_DIR", str(bench_data_dir / "results"))),
        volumes_env=volumes_env,
        bowl_bin=get_var("BOWL_BIN", default_bowl_bin),
        bowl_sock=get_var("BOWL_SOCK", "/tmp/bowl/bowld.sock"),
        database_url=get_var(
            "BOWL_DATABASE_URL",
            "postgres://postgres:postgres@127.0.0.1:5432/bowl?sslmode=disable",
        ),
        bowl_commit=detect_bowl_commit(REPO_ROOT),
        block_direct_io=get_var("BOWL_VOLUME_BLOCK_DIRECT_IO", "false"),
        block_flush_threshold_bytes=flush_thresh,
        block_flush_min_interval=flush_interval_raw,
        pending_delete_grace=grace_raw,
        pending_delete_grace_s=parse_go_duration_s(grace_raw, 30.0),
        repo_vol_id=args.repo_vol or get_var("BENCH_REPO_VOL_ID", ""),
        sb_vcpu=int(get_var("BENCH_STORAGE_SB_VCPU", "1")),
        sb_mem_mib=int(get_var("BENCH_STORAGE_SB_MEM_MIB", "256")),
        generations=args.generations,
        max_workers=int(get_var("BENCH_STORAGE_WORKERS", "8")),
        run_tag=f"st-{int(time.time())}-{os.getpid()}",
    )


def du_allocated_bytes(path: Path) -> int:
    """Measure true physical disk bytes (`st_blocks * 512`) via `du -B1 -s`."""
    if not path.exists():
        return 0
    proc = subprocess.run(
        ["du", "-B1", "-s", str(path)],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return int(proc.stdout.strip().split()[0])
    total = 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                st = os.lstat(os.path.join(root, fn))
                total += st.st_blocks * 512
            except OSError:
                pass
    return total


def du_apparent_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    proc = subprocess.run(
        ["du", "-sb", str(path)],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return int(proc.stdout.strip().split()[0])
    total = 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                total += os.lstat(os.path.join(root, fn)).st_size
            except OSError:
                pass
    return total


def pg_query_scalar(database_url: str, sql: str) -> str:
    proc = subprocess.run(
        ["psql", database_url, "-v", "ON_ERROR_STOP=1", "-Atqc", sql],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    return lines[-1] if lines else ""


def pg_database_size(database_url: str) -> int:
    subprocess.run(
        ["psql", database_url, "-v", "ON_ERROR_STOP=1", "-Atqc", "CHECKPOINT;"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    return int(pg_query_scalar(database_url, "SELECT pg_database_size(current_database());"))


def pg_pending_delete_stats(database_url: str) -> tuple[int, int]:
    """Return (row_count, max_created_at_ns) from layer.pending_object_deletes."""
    try:
        raw = pg_query_scalar(
            database_url,
            "SELECT count(*)::text || ',' || COALESCE(MAX(created_at_ns), 0)::text "
            "FROM layer.pending_object_deletes;",
        )
        parts = raw.split(",")
        if len(parts) == 2:
            return int(parts[0]), int(parts[1])
    except Exception:
        pass
    return 0, 0


def trigger_pending_sweep(client: BowlClient, vol_id: str, scratch_br: str) -> None:
    """Trigger layer.Store.Seal + Delete -> sweepPendingObjects(ctx, ..., true) with 0 new objects."""
    try:
        client.branch_create(vol_id, scratch_br, "main")
        client.volume_commit(vol_id, "sweep pending deletes", branch=scratch_br)
    finally:
        client.branch_rm(vol_id, scratch_br, check=False)


def wait_and_sweep_pending(
    client: BowlClient,
    cfg: Config,
    label: str,
) -> tuple[int, int]:
    """Wait past pending_delete_grace (if rows exist) and sweep so phase baselines stay clean."""
    count_before, max_ns = pg_pending_delete_stats(cfg.database_url)
    if count_before == 0:
        return 0, 0

    wait_s = 0.0
    if cfg.pending_delete_grace_s > 0:
        if max_ns > 0:
            age_s = max(0.0, (time.time_ns() - max_ns) / 1e9)
            wait_s = max(0.0, cfg.pending_delete_grace_s - age_s + 2.0)
            wait_s = min(wait_s, cfg.pending_delete_grace_s + 2.5)
        else:
            wait_s = cfg.pending_delete_grace_s + 2.0
    if wait_s > 0:
        print(
            f"[storage] draining {count_before} pending object deletes before {label} "
            f"(sleeping {wait_s:.1f}s for grace={cfg.pending_delete_grace})...",
            flush=True,
        )
        time.sleep(wait_s)

    trigger_pending_sweep(client, cfg.repo_vol_id, f"{cfg.run_tag}-sweep-{label}")
    count_after, _ = pg_pending_delete_stats(cfg.database_url)
    return count_before, count_after


def probe_storage(cfg: Config) -> dict[str, int]:
    """Measure physical storage separated into Data, Metadata (PG), and Cache (image-cache)."""
    subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)
    obj_b = du_allocated_bytes(cfg.bowl_data_dir / "objects")
    deltas_b = du_allocated_bytes(cfg.bowl_data_dir / "blocks" / "branch-deltas")
    imgcache_b = du_allocated_bytes(cfg.bowl_data_dir / "blocks" / "image-cache")
    pg_b = pg_database_size(cfg.database_url)
    data_b = obj_b + deltas_b
    return {
        "objects_bytes": obj_b,
        "branch_deltas_bytes": deltas_b,
        "data_bytes": data_b,
        "pg_bytes": pg_b,
        "image_cache_bytes": imgcache_b,
        "persistent_plus_delta_bytes": data_b + pg_b,
    }


def delta_probe(after: dict[str, int], base: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - base[k] for k in base}


def host_mem_available_mib() -> int:
    meminfo = Path("/proc/meminfo")
    if not meminfo.is_file():
        return 65536
    for line in meminfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("MemAvailable:"):
            parts = line.split()
            return int(parts[1]) // 1024
    return 65536


def parse_sha256_line(stdout: str) -> str:
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if line.startswith("SHA256="):
            return line.split("=", 1)[1].strip()
    return ""


def run_s0_cp_anchor(cfg: Config) -> dict[str, Any]:
    """Empirical ext4 `cp -a` baseline anchor (N=1, 10) on Raw Disk (`/workspace` subdir)."""
    print("[storage] S0: empirical ext4 cp -a baseline anchor (N=1, 10)...", flush=True)
    work = cfg.raw_dir / f"{cfg.run_tag}-cp-anchor"
    src = work / "src"
    try:
        src.mkdir(parents=True, exist_ok=True)
        rng = random.Random(1)
        for d in range(100):
            (src / f"d{d:03d}").mkdir(exist_ok=True)
        for i in range(10_000):
            target = rng.randint(1024, 12 * 1024)
            body = (f"val_{i} = {(i * 31) & 0xffff}\n" * (target // 20 + 1))[:target]
            (src / f"d{i // 100:03d}" / f"f{i % 100:03d}.py").write_text(body, encoding="utf-8")
        big_path = src / "big.bin"
        chunk = bytes(rng.getrandbits(8) for _ in range(MIB))
        with big_path.open("wb") as fh:
            for _ in range(64):
                fh.write(chunk)
        subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)

        src_alloc = du_allocated_bytes(src)
        src_app = du_apparent_bytes(src)

        results: dict[str, Any] = {
            "scope": "/workspace subdir (10k .py + 64 MiB big.bin)",
            "src_allocated_bytes": src_alloc,
            "src_apparent_bytes": src_app,
            "copies": {},
        }
        for n in (1, 10):
            dst_root = work / f"copies-{n}"
            dst_root.mkdir(parents=True, exist_ok=True)
            t0 = time.perf_counter()
            for i in range(n):
                subprocess.run(
                    ["cp", "-a", str(src), str(dst_root / f"c{i}")],
                    stdin=subprocess.DEVNULL,
                    check=True,
                )
            subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            alloc_b = du_allocated_bytes(dst_root)
            results["copies"][f"N={n}"] = {
                "n": n,
                "elapsed_ms": round(elapsed_ms, 2),
                "allocated_bytes": alloc_b,
                "allocated_mib": round(alloc_b / MIB, 2),
                "per_copy_ms": round(elapsed_ms / n, 2),
            }
            shutil.rmtree(dst_root, ignore_errors=True)
        return results
    finally:
        shutil.rmtree(work, ignore_errors=True)


def run_s1_zero_copy_fanout(
    client: BowlClient,
    cfg: Config,
    base_logical_bytes: int,
    main_commit_id: str,
) -> dict[str, Any]:
    print("[storage] S1: 1-to-N zero-copy fan-out (4 arms, N=10, 50, 100)...", flush=True)
    out: dict[str, Any] = {"base_logical_bytes": base_logical_bytes}
    targets = (10, 50, 100)

    def summarize_arm_point(n: int, dp: dict[str, int]) -> dict[str, Any]:
        logical_agg = (n + 1) * base_logical_bytes
        data_delta = max(0, dp["data_bytes"])
        total_data = base_logical_bytes + data_delta
        return {
            "n": n,
            "logical_aggregate_bytes": logical_agg,
            "delta": dp,
            "marginal_data_bytes_per_fork": round(dp["data_bytes"] / n, 1),
            "marginal_pg_bytes_per_fork": round(dp["pg_bytes"] / n, 1),
            "zero_copy_ratio": round(logical_agg / total_data, 2) if total_data > 0 else 0.0,
        }

    # Arm 1: branch_only (control-plane branches at rest)
    wait_and_sweep_pending(client, cfg, "s1-branch")
    guard = ResourceGuard(client, cfg.max_workers)
    try:
        base_p = probe_storage(cfg)
        arm_res: dict[str, Any] = {}
        created = 0
        for n in targets:
            while created < n:
                created += 1
                br = f"{cfg.run_tag}-s1-br-{created}"
                client.branch_create(cfg.repo_vol_id, br, "main")
                guard.add_branch(cfg.repo_vol_id, br)
            dp = delta_probe(probe_storage(cfg), base_p)
            arm_res[f"N={n}"] = summarize_arm_point(n, dp)
        out["branch_only"] = arm_res
    finally:
        guard.cleanup_all()

    avail_mib = host_mem_available_mib()
    max_live_sbs = max(10, int((avail_mib * 0.70) // max(128, cfg.sb_mem_mib)))
    live_targets = tuple(n for n in targets if n <= max_live_sbs) or (10,)
    out["host_mem_available_mib"] = avail_mib
    out["live_sandbox_targets"] = list(live_targets)

    # Arm 2: sandbox_pinned_commit_ro (--commit <main_commit_id>, zero branch creation)
    wait_and_sweep_pending(client, cfg, "s1-pinro")
    guard = ResourceGuard(client, cfg.max_workers)
    try:
        base_p = probe_storage(cfg)
        arm_res = {}
        live_count = 0

        def boot_pinned_ro(_idx: int) -> None:
            sb, _ = client.sandbox_create(
                cfg.repo_vol_id,
                commit_id=main_commit_id,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
            )
            guard.add_sandbox(sb["id"])

        for n in live_targets:
            idxs = list(range(live_count + 1, n + 1))
            with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                list(pool.map(boot_pinned_ro, idxs))
            live_count = n
            dp = delta_probe(probe_storage(cfg), base_p)
            arm_res[f"N={n}"] = summarize_arm_point(n, dp)
        out["sandbox_pinned_commit_ro"] = arm_res
    finally:
        guard.cleanup_all()

    # Arms 3 & 4: sandbox_rw_live (0% user write) & sandbox_rw_after_rm (post clean shutdown flush)
    wait_and_sweep_pending(client, cfg, "s1-rw")
    guard = ResourceGuard(client, cfg.max_workers)
    try:
        base_p = probe_storage(cfg)
        live_res: dict[str, Any] = {}
        sb_ids_live: list[str] = []
        sb_lock = __import__("threading").Lock()
        live_count = 0

        def boot_rw(idx: int) -> None:
            br = f"{cfg.run_tag}-s1-rw-{idx}"
            client.branch_create(cfg.repo_vol_id, br, "main")
            guard.add_branch(cfg.repo_vol_id, br)
            sb, _ = client.sandbox_create(
                cfg.repo_vol_id,
                br,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
                read_only=False,
            )
            guard.add_sandbox(sb["id"])
            with sb_lock:
                sb_ids_live.append(sb["id"])

        for n in live_targets:
            idxs = list(range(live_count + 1, n + 1))
            with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                list(pool.map(boot_rw, idxs))
            live_count = n
            dp = delta_probe(probe_storage(cfg), base_p)
            live_res[f"N={n}"] = summarize_arm_point(n, dp)
        out["sandbox_rw_live"] = live_res

        # Arm 4: Destroy all N live rw sandboxes (keeping branches) and measure clean teardown residual
        with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
            list(pool.map(lambda sid: client.sandbox_rm(sid, check=True), sb_ids_live))
        for sid in sb_ids_live:
            guard.remove_sandbox(sid)
        after_rm_dp = delta_probe(probe_storage(cfg), base_p)
        max_n = live_targets[-1]
        out["sandbox_rw_after_rm"] = {f"N={max_n}": summarize_arm_point(max_n, after_rm_dp)}
    finally:
        guard.cleanup_all()

    return out


def mutation_cmd(pattern: str, idx: int, *, print_sha: bool = False) -> tuple[str, int, int]:
    """Return (guest shell script, logical_mutated_bytes, whole_file_copyup_bytes)."""
    sha_tail = (
        "import hashlib\n"
        "h = hashlib.sha256()\n"
        "with pathlib.Path('/workspace/big.bin').open('rb') as f:\n"
        "    for c in iter(lambda: f.read(1048576), b''):\n"
        "        h.update(c)\n"
        "print('SHA256=' + h.hexdigest())\n"
        if print_sha
        else ""
    )
    if pattern == "append":
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "p = pathlib.Path('/workspace/big.bin')\n"
            "rng = random.Random(10000 + idx)\n"
            "with p.open('ab') as f:\n"
            "    f.write(rng.randbytes(1024 * 1024))\n"
            + sha_tail
        )
        return f"python3 -c {shlex.quote(py)} {idx} && sync", 1 * MIB, 65 * MIB

    if pattern == "partial_overwrite":
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(20000 + idx)\n"
            "p = pathlib.Path('/workspace/big.bin')\n"
            "if p.exists():\n"
            "    with p.open('r+b') as f:\n"
            "        f.seek(32 * 1024 * 1024)\n"
            "        f.write(rng.randbytes(4096))\n"
            "files = sorted(pathlib.Path('/workspace').glob('d*/*.py'))[:20]\n"
            "for fp in files:\n"
            "    lines = fp.read_text(encoding='utf-8').splitlines()\n"
            "    if lines:\n"
            "        lines[0] = lines[0] + f' # ov_{idx}'\n"
            "        fp.write_text('\\n'.join(lines) + '\\n', encoding='utf-8')\n"
            + sha_tail
        )
        return (
            f"python3 -c {shlex.quote(py)} {idx} && sync",
            4096 + 20 * 100,
            64 * MIB + 20 * 6500,
        )

    if pattern == "new_small_files":
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(30000 + idx)\n"
            "d = pathlib.Path(f'/workspace/new_s2c_{idx}')\n"
            "d.mkdir(parents=True, exist_ok=True)\n"
            "for i in range(100):\n"
            "    (d / f'f_{i:03d}.bin').write_bytes(rng.randbytes(4096))\n"
        )
        return f"python3 -c {shlex.quote(py)} {idx} && sync", 100 * 4096, 100 * 4096

    if pattern == "delete_recreate":
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(40000 + idx)\n"
            "files = sorted(pathlib.Path('/workspace').glob('d000/*.py'))[:50]\n"
            "for fp in files:\n"
            "    fp.unlink(missing_ok=True)\n"
            "d = pathlib.Path(f'/workspace/recreated_{idx}')\n"
            "d.mkdir(parents=True, exist_ok=True)\n"
            "for i in range(50):\n"
            "    (d / f'r_{i:03d}.bin').write_bytes(rng.randbytes(6144))\n"
        )
        return f"python3 -c {shlex.quote(py)} {idx} && sync", 50 * 6144, 50 * 6144

    raise ValueError(f"unknown pattern: {pattern}")


def run_s2_partial_mutations(
    client: BowlClient,
    cfg: Config,
    base_logical_bytes: int,
    semantics: list[dict[str, Any]],
) -> dict[str, Any]:
    print("[storage] S2: 1-to-N partial mutations (3-state: live -> flushed upper -> committed)...", flush=True)
    patterns = ("append", "partial_overwrite", "new_small_files", "delete_recreate")
    out: dict[str, Any] = {}

    main_big_bytes, rc_main_big, _ = client.volume_fs_cat(
        cfg.repo_vol_id, "/workspace/big.bin", ref="main", check=False
    )
    main_big_sha = hashlib.sha256(main_big_bytes).hexdigest() if rc_main_big == 0 else ""

    sha_checks_passed = True
    sha_evidence: list[str] = []
    zero_delta_ok = True
    zero_delta_failures: list[str] = []

    for pat in patterns:
        out[pat] = {}
        for n in (10, 50):
            print(f"[storage] S2 {pat} N={n}...", flush=True)
            wait_and_sweep_pending(client, cfg, f"s2-{pat}-n{n}")
            guard = ResourceGuard(client, cfg.max_workers)
            try:
                base_p = probe_storage(cfg)

                brs = [f"{cfg.run_tag}-s2-{pat}-n{n}-{i}" for i in range(1, n + 1)]
                sb_ids: list[str] = [""] * n
                expected_sha_0: list[str] = [""]
                _, mut_per_fork, wfu_per_fork = mutation_cmd(pat, 1)
                want_sha_check = n == 50 and pat in ("append", "partial_overwrite")

                def boot_and_mutate(idx: int) -> None:
                    br = brs[idx]
                    client.branch_create(cfg.repo_vol_id, br, "main")
                    guard.add_branch(cfg.repo_vol_id, br)
                    sb, _ = client.sandbox_create(
                        cfg.repo_vol_id,
                        br,
                        vcpu=cfg.sb_vcpu,
                        mem_mib=cfg.sb_mem_mib,
                        read_only=False,
                    )
                    sb_ids[idx] = sb["id"]
                    guard.add_sandbox(sb["id"])
                    do_sha = want_sha_check and idx == 0
                    cmd, _, _ = mutation_cmd(pat, idx + 1, print_sha=do_sha)
                    stdout, _ = client.sandbox_exec(sb["id"], cmd)
                    if do_sha:
                        expected_sha_0[0] = parse_sha256_line(stdout)

                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(boot_and_mutate, range(n)))

                # State 1: Live Uncommitted (in blocks/branch-deltas/)
                live_delta = delta_probe(probe_storage(cfg), base_p)

                # State 2: Flushed Upper at Rest (sandbox rm -> sync shutdown flush, no commit yet)
                def rm_only(idx: int) -> None:
                    sid = sb_ids[idx]
                    client.sandbox_rm(sid, check=True)
                    guard.remove_sandbox(sid)

                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(rm_only, range(n)))

                upper_delta = delta_probe(probe_storage(cfg), base_p)

                # State 3: Committed at Rest (cold CommitBranch on all N branches)
                def commit_cold(idx: int) -> None:
                    client.volume_commit(cfg.repo_vol_id, f"s2 {pat} {idx}", branch=brs[idx])

                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(commit_cold, range(n)))

                committed_delta = delta_probe(probe_storage(cfg), base_p)

                if upper_delta["branch_deltas_bytes"] != 0 or committed_delta["branch_deltas_bytes"] != 0:
                    zero_delta_ok = False
                    zero_delta_failures.append(
                        f"{pat}/N={n}: upper_delta={upper_delta['branch_deltas_bytes']}B, "
                        f"committed_delta={committed_delta['branch_deltas_bytes']}B"
                    )

                # Spot-check SHA-256 of committed big.bin & verify main unchanged
                if want_sha_check and expected_sha_0[0]:
                    got_bytes, rc_got, _ = client.volume_fs_cat(
                        cfg.repo_vol_id, "/workspace/big.bin", ref=brs[0], check=False
                    )
                    got_sha = hashlib.sha256(got_bytes).hexdigest() if rc_got == 0 else ""
                    cur_main_bytes, rc_cm, _ = client.volume_fs_cat(
                        cfg.repo_vol_id, "/workspace/big.bin", ref="main", check=False
                    )
                    cur_main_sha = hashlib.sha256(cur_main_bytes).hexdigest() if rc_cm == 0 else ""
                    ok = (
                        got_sha == expected_sha_0[0]
                        and (not main_big_sha or cur_main_sha == main_big_sha)
                    )
                    if not ok:
                        sha_checks_passed = False
                    sha_evidence.append(
                        f"{pat}: branch={'OK' if got_sha == expected_sha_0[0] else 'MISMATCH'}, "
                        f"main={'OK' if cur_main_sha == main_big_sha else 'CHANGED'}"
                    )

                total_mutated = n * mut_per_fork
                logical_agg = (n + 1) * base_logical_bytes + (
                    total_mutated if pat in ("append", "new_small_files") else 0
                )
                wfu_total = base_logical_bytes + n * wfu_per_fork

                def state_summary(d: dict[str, int]) -> dict[str, Any]:
                    data_d = max(0, d["data_bytes"])
                    total_data = base_logical_bytes + data_d
                    return {
                        "delta": d,
                        "data_war": round(data_d / total_mutated, 2) if total_mutated > 0 else 0.0,
                        "zero_copy_ratio": round(logical_agg / total_data, 2) if total_data > 0 else 0.0,
                        "savings_vs_whole_file_cow": round(wfu_total / total_data, 2)
                        if total_data > 0
                        else 0.0,
                    }

                out[pat][f"N={n}"] = {
                    "n": n,
                    "mutated_bytes_total": total_mutated,
                    "logical_aggregate_bytes": logical_agg,
                    "whole_file_cow_baseline_bytes": wfu_total,
                    "live_uncommitted": state_summary(live_delta),
                    "flushed_upper_at_rest": state_summary(upper_delta),
                    "committed_at_rest": state_summary(committed_delta),
                }
            finally:
                guard.cleanup_all()

    semantics.append(
        make_semantic(
            "s2_sha256_integrity",
            sha_checks_passed and len(sha_evidence) >= 2,
            "committed append & partial_overwrite big.bin SHA-256 match guest hash; main unchanged",
            "; ".join(sha_evidence) if sha_evidence else "not checked",
            "S2 N=50 spot checks via bowl volume fs cat",
        )
    )
    semantics.append(
        make_semantic(
            "s2_zero_residual_deltas",
            zero_delta_ok,
            "branch-deltas/ delta == 0 after sandbox rm (flushed upper) and after cold commit",
            "0 B across all patterns" if zero_delta_ok else "; ".join(zero_delta_failures),
            "S2 N=10,50",
        )
    )
    return out


def agent_step_cmd(gen: int, *, print_log_sha: bool = False) -> tuple[str, int]:
    """One realistic agent checkpoint step: 5 edits + 2 new 4KiB files + 1 delete + 64KiB log append."""
    sha_tail = (
        "import hashlib\n"
        "print('SHA256=' + hashlib.sha256((root / 'agent.log').read_bytes()).hexdigest())\n"
        if print_log_sha
        else ""
    )
    py = (
        "import pathlib, random, sys\n"
        "g = int(sys.argv[1])\n"
        "rng = random.Random(50000 + g)\n"
        "root = pathlib.Path('/workspace')\n"
        "files = sorted(root.glob('d*/*.py'))\n"
        "if files:\n"
        "    for i in range(5):\n"
        "        fp = files[(g * 7 + i) % len(files)]\n"
        "        with fp.open('a', encoding='utf-8') as f:\n"
        "            f.write(f'# agent gen {g} edit {i}\\n')\n"
        "ad = root / 'agent_gen'\n"
        "ad.mkdir(parents=True, exist_ok=True)\n"
        "for j in range(2):\n"
        "    (ad / f'g{g:03d}_{j}.py').write_bytes(rng.randbytes(4096))\n"
        "if g > 1:\n"
        "    (ad / f'g{g-1:03d}_0.py').unlink(missing_ok=True)\n"
        "with (root / 'agent.log').open('ab') as f:\n"
        "    f.write(rng.randbytes(64 * 1024))\n"
        + sha_tail
    )
    return f"python3 -c {shlex.quote(py)} {gen} && sync", 5 * 24 + 2 * 4096 + 64 * 1024


def run_s3_and_s4_chain_and_reclaim(
    client: BowlClient,
    cfg: Config,
    base_logical_bytes: int,
    semantics: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    print(
        f"[storage] S3/S4: single-sandbox checkpoint chain (G={cfg.generations}) + two-stage grace reclaim...",
        flush=True,
    )
    wait_and_sweep_pending(client, cfg, "s3-start")
    guard = ResourceGuard(client, cfg.max_workers)
    checkpoints: list[dict[str, Any]] = []
    s3_res: dict[str, Any] = {}
    s4_res: dict[str, Any] = {}

    try:
        base_p = probe_storage(cfg)

        br0 = f"{cfg.run_tag}-s3-ckpt-0"
        work_br = f"{cfg.run_tag}-s3-work"
        client.branch_create(cfg.repo_vol_id, br0, "main")
        guard.add_branch(cfg.repo_vol_id, br0)
        client.branch_create(cfg.repo_vol_id, work_br, "main")
        guard.add_branch(cfg.repo_vol_id, work_br)

        sb, _ = client.sandbox_create(
            cfg.repo_vol_id,
            work_br,
            vcpu=cfg.sb_vcpu,
            mem_mib=cfg.sb_mem_mib,
            read_only=False,
        )
        guard.add_sandbox(sb["id"])

        chain_branches = [br0]
        cum_mutated = 0
        gen5_log_sha = ""
        surviving_check_gen = min(5, cfg.generations)

        for g in range(1, cfg.generations + 1):
            want_sha = g == surviving_check_gen
            cmd, step_mut = agent_step_cmd(g, print_log_sha=want_sha)
            cum_mutated += step_mut
            stdout, _ = client.sandbox_exec(sb["id"], cmd)
            if want_sha:
                gen5_log_sha = parse_sha256_line(stdout)

            client.volume_commit(cfg.repo_vol_id, f"s3 checkpoint {g}", branch=work_br)
            ckpt_br = f"{cfg.run_tag}-s3-ckpt-{g}"
            client.branch_create(cfg.repo_vol_id, ckpt_br, work_br)
            guard.add_branch(cfg.repo_vol_id, ckpt_br)
            chain_branches.append(ckpt_br)

            if g % 10 == 0 or g == cfg.generations:
                dp = delta_probe(probe_storage(cfg), base_p)
                logical_agg = (g + 1) * base_logical_bytes + cum_mutated
                data_d = max(0, dp["data_bytes"])
                total_data = base_logical_bytes + data_d
                checkpoints.append(
                    {
                        "generation": g,
                        "cumulative_mutated_bytes": cum_mutated,
                        "logical_aggregate_bytes": logical_agg,
                        "delta": dp,
                        "avg_data_bytes_per_checkpoint": round(data_d / g, 1),
                        "zero_copy_ratio": round(logical_agg / total_data, 2)
                        if total_data > 0
                        else 0.0,
                    }
                )

        # Remove working sandbox & working branch so only s3-ckpt-0..G pin the commit chain
        client.sandbox_rm(sb["id"], check=True)
        guard.remove_sandbox(sb["id"])
        client.branch_rm(cfg.repo_vol_id, work_br, check=True)
        guard.remove_branch(cfg.repo_vol_id, work_br)

        before_prune = probe_storage(cfg)
        before_delta = delta_probe(before_prune, base_p)

        # S4 Stage 1: Prune newest ~90% (45/50) descendant branches and measure immediately (t=0)
        prune_count = max(1, int(len(chain_branches) * 0.90))
        surviving = chain_branches[: len(chain_branches) - prune_count]
        to_prune = list(reversed(chain_branches[len(chain_branches) - prune_count :]))

        t_prune = time.perf_counter()
        for br in to_prune:
            client.branch_rm(cfg.repo_vol_id, br, check=True)
            guard.remove_branch(cfg.repo_vol_id, br)
        prune_wall_s = round(time.perf_counter() - t_prune, 2)

        after_imm = probe_storage(cfg)
        imm_delta = delta_probe(after_imm, base_p)
        pending_imm, _ = pg_pending_delete_stats(cfg.database_url)

        obj_before = max(0, before_delta["objects_bytes"])
        obj_reclaimed_imm = max(0, before_prune["objects_bytes"] - after_imm["objects_bytes"])
        imm_reclaim_pct = round((obj_reclaimed_imm / obj_before) * 100.0, 2) if obj_before > 0 else 0.0

        # S4 Stage 2: If PendingDeleteGrace held rows, wait grace + 2s and trigger sweep
        grace_wait_s = 0.0
        if pending_imm > 0:
            grace_wait_s = round(cfg.pending_delete_grace_s + 2.0, 2)
            print(
                f"[storage] S4 Stage 2: {pending_imm} pending deletes held by grace={cfg.pending_delete_grace}; "
                f"sleeping {grace_wait_s}s then triggering sweep...",
                flush=True,
            )
            time.sleep(grace_wait_s)
            trigger_pending_sweep(client, cfg.repo_vol_id, f"{cfg.run_tag}-s4-sweep")
            after_grace = probe_storage(cfg)
            grace_delta = delta_probe(after_grace, base_p)
            pending_after, _ = pg_pending_delete_stats(cfg.database_url)
        else:
            after_grace = after_imm
            grace_delta = imm_delta
            pending_after = pending_imm

        obj_reclaimed_final = max(0, before_prune["objects_bytes"] - after_grace["objects_bytes"])
        final_reclaim_pct = (
            round((obj_reclaimed_final / obj_before) * 100.0, 2) if obj_before > 0 else 0.0
        )
        reclaim_drained = pending_after == 0 and final_reclaim_pct >= 75.0

        # Semantic 1: Grace-aware reclaim verification (no hardcoded reclaim_drained!)
        if cfg.pending_delete_grace_s > 0:
            grace_sem_ok = pending_imm > 0 and pending_after == 0 and final_reclaim_pct >= 75.0
            grace_exp = f"t=0 pending>0 (grace={cfg.pending_delete_grace}); post-grace pending==0 & reclaimed>=75%"
        else:
            grace_sem_ok = pending_imm == 0 and final_reclaim_pct >= 75.0
            grace_exp = "grace=0s: immediate pending==0 & reclaimed>=75%"
        semantics.append(
            make_semantic(
                "s4_grace_held_then_reclaimed",
                grace_sem_ok,
                grace_exp,
                f"t=0 pending={pending_imm} ({imm_reclaim_pct:.1f}%); post-grace pending={pending_after} ({final_reclaim_pct:.1f}%)",
                f"prune_wall={prune_wall_s}s, grace_wait={grace_wait_s}s",
            )
        )

        # Semantic 2: Verify surviving checkpoint s3-ckpt-5 agent.log SHA-256 intact
        surviving_br = (
            surviving[surviving_check_gen]
            if surviving_check_gen < len(surviving)
            else surviving[-1]
        )
        got_log_bytes, rc_log, err_log = client.volume_fs_cat(
            cfg.repo_vol_id, "/workspace/agent.log", ref=surviving_br, check=False
        )
        got_log_sha = hashlib.sha256(got_log_bytes).hexdigest() if rc_log == 0 else ""
        surv_ok = rc_log == 0 and bool(gen5_log_sha) and got_log_sha == gen5_log_sha
        semantics.append(
            make_semantic(
                "s4_surviving_checkpoint_intact",
                surv_ok,
                f"surviving {surviving_br} /workspace/agent.log SHA-256 matches gen {surviving_check_gen}",
                f"rc={rc_log}, sha256={got_log_sha[:12]} (expected {gen5_log_sha[:12]})",
                err_log or f"{len(surviving)} surviving branches intact after pruning {prune_count}",
            )
        )

        s3_res = {
            "generations": cfg.generations,
            "checkpoints": checkpoints,
            "at_rest_before_prune_delta": before_delta,
        }
        s4_res = {
            "total_branches_before": len(chain_branches),
            "pruned_branches": prune_count,
            "surviving_branches": len(surviving),
            "prune_wall_s": prune_wall_s,
            "grace_wait_s": grace_wait_s,
            "pending_delete_rows_immediate": pending_imm,
            "pending_delete_rows_after": pending_after,
            "reclaim_drained": reclaim_drained,
            "before_delta": before_delta,
            "immediate_delta": imm_delta,
            "after_grace_delta": grace_delta,
            "objects_reclaimed_immediate_bytes": obj_reclaimed_imm,
            "objects_reclaimed_immediate_pct": imm_reclaim_pct,
            "objects_reclaimed_final_bytes": obj_reclaimed_final,
            "objects_reclaimed_final_pct": final_reclaim_pct,
            "objects_remaining_delta_bytes": max(0, grace_delta["objects_bytes"]),
        }
    finally:
        guard.cleanup_all()
    return s3_res, s4_res


def fmt_mib(b: int | float | None) -> str:
    if b is None:
        return "—"
    return f"{b / MIB:.2f}"


def fmt_kib(b: int | float | None) -> str:
    if b is None:
        return "—"
    return f"{b / 1024:.1f}"


def render_markdown(data: dict[str, Any]) -> str:
    cfg = data["config"]
    lines: list[str] = [
        "## Bowl Storage & Zero-Copy Efficiency Benchmark (`storage`)",
        "",
        f"- **Timestamp (UTC)**: `{data['timestamp_utc']}` | **Bowl Commit**: `{cfg.get('bowl_commit', 'unknown')}`",
        f"- **Runtime Modes**: `block_direct_io={cfg.get('block_direct_io')}`, "
        f"`block_flush_threshold_bytes={cfg.get('block_flush_threshold_bytes')}`, "
        f"`block_flush_min_interval={cfg.get('block_flush_min_interval')}`, "
        f"`pending_delete_grace={cfg.get('pending_delete_grace')}`",
        f"- **Base Rootfs (`W-Repo`) Logical Size**: `{fmt_mib(data['base_logical_bytes'])} MiB` (`{data['base_logical_bytes']:,} B`)",
        "- **Physical Accounting**: `sync` + PG `CHECKPOINT;` + `du -B1 -s` (`st_blocks * 512`). **Data** (`objects/` + `blocks/branch-deltas/`) is separated from **Metadata** (`pg_database_size`) and **Cache** (`blocks/image-cache/`, bounded LRU).",
        "",
    ]

    # S0
    s0 = data["S0_cp_anchor"]
    lines += [
        f"### S0. Empirical `cp -a` Baseline Anchor (Raw Disk ext4, {s0.get('scope', '/workspace')})",
        "",
        "| Copies (N) | Source Allocated (MiB) | Total Allocated (MiB) | Wall Time (ms) | Time / Copy (ms) |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ]
    for _, st in s0["copies"].items():
        lines.append(
            f"| {st['n']} | {fmt_mib(s0['src_allocated_bytes'])} | {st['allocated_mib']:.2f} | "
            f"{st['elapsed_ms']:.1f} | {st['per_copy_ms']:.1f} |"
        )
    lines.append("")

    # S1
    s1 = data["S1_zero_copy_fanout"]
    lines += [
        "### S1. 1-to-N Pure Zero-Copy Fan-Out (0% User Mutation)",
        "",
        "| Arm | Forks (N) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ Data (MiB) | Δ PG (MiB) | Δ Cache (MiB) | Marginal Data / Fork (KiB) | Zero-Copy Ratio |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for arm in ("branch_only", "sandbox_pinned_commit_ro", "sandbox_rw_live", "sandbox_rw_after_rm"):
        for _, st in s1.get(arm, {}).items():
            d = st["delta"]
            lines.append(
                f"| `{arm}` | {st['n']} | {fmt_mib(st['logical_aggregate_bytes'])} | "
                f"{fmt_mib(d['objects_bytes'])} | {fmt_mib(d['branch_deltas_bytes'])} | {fmt_mib(d['data_bytes'])} | "
                f"{fmt_mib(d['pg_bytes'])} | {fmt_mib(d['image_cache_bytes'])} | "
                f"{fmt_kib(st['marginal_data_bytes_per_fork'])} | **{st['zero_copy_ratio']:.2f}×** |"
            )
    lines.append("")

    # S2
    s2 = data["S2_partial_mutations"]
    lines += [
        "### S2. 1-to-N Partial Mutations — 3-State Lifecycle (Live -> Flushed Upper -> Committed)",
        "",
        "| Pattern | N | Mutated (MiB) | Whole-File CoW (MiB) | Live Δ Data (MiB) | Flushed Upper Δ `objects/` / Δ `deltas/` (MiB) | Committed Δ `objects/` (MiB) | Committed Δ PG (MiB) | Committed Zero-Copy Ratio | Savings vs Whole-File CoW |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pat, n_map in s2.items():
        for _, st in n_map.items():
            lu = st["live_uncommitted"]["delta"]
            up = st["flushed_upper_at_rest"]["delta"]
            cm = st["committed_at_rest"]
            cm_d = cm["delta"]
            lines.append(
                f"| `{pat}` | {st['n']} | {fmt_mib(st['mutated_bytes_total'])} | "
                f"{fmt_mib(st['whole_file_cow_baseline_bytes'])} | {fmt_mib(lu['data_bytes'])} | "
                f"{fmt_mib(up['objects_bytes'])} / {fmt_mib(up['branch_deltas_bytes'])} | "
                f"{fmt_mib(cm_d['objects_bytes'])} | {fmt_mib(cm_d['pg_bytes'])} | "
                f"**{cm['zero_copy_ratio']:.2f}×** | **{cm['savings_vs_whole_file_cow']:.2f}×** |"
            )
    lines.append("")

    # S3
    s3 = data["S3_checkpoint_chain"]
    lines += [
        f"### S3. Deep Agent Checkpoint Chain (`G = {s3['generations']}` Generations, Single Sandbox)",
        "",
        "| Generation | Cumulative Mutated (MiB) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ PG (MiB) | Δ Cache (MiB) | Avg Data / Checkpoint (MiB) | Zero-Copy Ratio |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for cp in s3["checkpoints"]:
        d = cp["delta"]
        lines.append(
            f"| {cp['generation']} | {fmt_mib(cp['cumulative_mutated_bytes'])} | "
            f"{fmt_mib(cp['logical_aggregate_bytes'])} | {fmt_mib(d['objects_bytes'])} | "
            f"{fmt_mib(d['pg_bytes'])} | {fmt_mib(d['image_cache_bytes'])} | "
            f"{fmt_mib(cp['avg_data_bytes_per_checkpoint'])} | **{cp['zero_copy_ratio']:.2f}×** |"
        )
    lines.append("")

    # S4
    s4 = data["S4_reclaim"]
    lines += [
        "### S4. Checkpoint Branch Pruning & Two-Stage `PendingDeleteGrace` Reclamation",
        "",
        "| Pruned / Total | Prune Wall (s) | Grace Wait (s) | Stage 1 (`t=0`) Pending Rows / Reclaimed | Stage 2 (Post-Grace) Pending Rows / Reclaimed | Δ `objects/` Before -> After (MiB) | Drained |",
        "| :--- | ---: | ---: | :--- | :--- | ---: | :--- |",
        f"| {s4['pruned_branches']} / {s4['total_branches_before']} ({s4['surviving_branches']} kept) | "
        f"{s4['prune_wall_s']:.2f} | {s4['grace_wait_s']:.2f} | "
        f"`{s4['pending_delete_rows_immediate']}` rows / {fmt_mib(s4['objects_reclaimed_immediate_bytes'])} MiB ({s4['objects_reclaimed_immediate_pct']:.1f}%) | "
        f"`{s4['pending_delete_rows_after']}` rows / {fmt_mib(s4['objects_reclaimed_final_bytes'])} MiB (**{s4['objects_reclaimed_final_pct']:.1f}%**) | "
        f"{fmt_mib(s4['before_delta']['objects_bytes'])} -> {fmt_mib(s4['after_grace_delta']['objects_bytes'])} | "
        f"`{s4['reclaim_drained']}` |",
        "",
    ]

    # Semantics
    lines.extend(format_semantics_markdown(data.get("semantics", [])))
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bowl Storage & Zero-Copy Efficiency Benchmark (S0-S4)")
    p.add_argument("--repo-vol", default="", help="Repo rootfs volume ID (overrides BENCH_REPO_VOL_ID)")
    p.add_argument(
        "--generations",
        type=int,
        default=int(os.environ.get("BENCH_STORAGE_GENERATIONS", "50")),
        help="Checkpoint generations for S3 (default: 50)",
    )
    p.add_argument("--dry-run", action="store_true", help="Print resolved config and exit")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = resolve_config(args)

    if args.dry_run:
        print(
            json.dumps(
                {
                    "bowl_bin": cfg.bowl_bin,
                    "bowl_sock": cfg.bowl_sock,
                    "bowl_data_dir": str(cfg.bowl_data_dir),
                    "raw_dir": str(cfg.raw_dir),
                    "results_dir": str(cfg.results_dir),
                    "volumes_env": str(cfg.volumes_env),
                    "bowl_commit": cfg.bowl_commit,
                    "block_direct_io": cfg.block_direct_io,
                    "block_flush_threshold_bytes": cfg.block_flush_threshold_bytes,
                    "block_flush_min_interval": cfg.block_flush_min_interval,
                    "pending_delete_grace": cfg.pending_delete_grace,
                    "pending_delete_grace_s": cfg.pending_delete_grace_s,
                    "repo_vol_id": cfg.repo_vol_id,
                    "sb_vcpu": cfg.sb_vcpu,
                    "sb_mem_mib": cfg.sb_mem_mib,
                    "generations": cfg.generations,
                },
                indent=2,
            )
        )
        return 0

    if not cfg.repo_vol_id:
        print(
            f"error: BENCH_REPO_VOL_ID is required (env or {cfg.volumes_env})",
            file=sys.stderr,
        )
        return 2

    client = BowlClient(cfg.bowl_bin, cfg.bowl_sock)
    health_before = client.health()
    base_commit = client.resolve_ref(cfg.repo_vol_id, "main")
    main_commit_id = base_commit["id"]
    base_logical_bytes = int((base_commit.get("usage") or {}).get("bytes") or 0)
    if base_logical_bytes <= 0:
        base_logical_bytes = 350 * MIB

    initial_deltas = du_allocated_bytes(cfg.bowl_data_dir / "blocks" / "branch-deltas")
    semantics: list[dict[str, Any]] = []

    t_start = time.perf_counter()
    s0 = run_s0_cp_anchor(cfg)
    s1 = run_s1_zero_copy_fanout(client, cfg, base_logical_bytes, main_commit_id)
    s2 = run_s2_partial_mutations(client, cfg, base_logical_bytes, semantics)
    s3, s4 = run_s3_and_s4_chain_and_reclaim(client, cfg, base_logical_bytes, semantics)

    # Final hygiene check
    health_after = client.health()
    deltas_root = cfg.bowl_data_dir / "blocks" / "branch-deltas"
    remaining_delta_files = (
        sum(len(files) for _, _, files in os.walk(deltas_root))
        if deltas_root.exists()
        else 0
    )
    final_deltas = du_allocated_bytes(deltas_root)
    active_sb = int(health_after.get("active_sandboxes") or 0)
    delta_bytes_diff = max(0, final_deltas - initial_deltas)
    semantics.append(
        make_semantic(
            "storage_zero_leak_hygiene",
            active_sb == 0 and remaining_delta_files == 0,
            "active_sandboxes == 0 and 0 files remaining under blocks/branch-deltas/",
            f"active_sandboxes={active_sb}, remaining_delta_files={remaining_delta_files}, dir_du_delta={delta_bytes_diff}B",
            "end-of-suite health + os.walk(blocks/branch-deltas/)",
        )
    )

    all_sem_passed = all(s["passed"] for s in semantics)
    results = {
        "suite": "storage",
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "health": health_after,
        "base_logical_bytes": base_logical_bytes,
        "config": {
            "bowl_commit": cfg.bowl_commit,
            "block_direct_io": cfg.block_direct_io,
            "block_flush_threshold_bytes": cfg.block_flush_threshold_bytes,
            "block_flush_min_interval": cfg.block_flush_min_interval,
            "pending_delete_grace": cfg.pending_delete_grace,
            "pending_delete_grace_s": cfg.pending_delete_grace_s,
            "repo_vol_id": cfg.repo_vol_id,
            "sb_vcpu": cfg.sb_vcpu,
            "sb_mem_mib": cfg.sb_mem_mib,
            "generations": cfg.generations,
        },
        "S0_cp_anchor": s0,
        "S1_zero_copy_fanout": s1,
        "S2_partial_mutations": s2,
        "S3_checkpoint_chain": s3,
        "S4_reclaim": s4,
        "semantics": semantics,
        "all_semantics_passed": all_sem_passed,
        "wall_time_s": round(time.perf_counter() - t_start, 2),
    }

    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    json_path = cfg.results_dir / "storage.json"
    md_path = cfg.results_dir / "storage.md"
    json_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    print(
        f"[storage] done in {results['wall_time_s']}s "
        f"(semantics={'PASS' if all_sem_passed else 'FAIL'}) -> {json_path}, {md_path}",
        flush=True,
    )
    return 0 if all_sem_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
