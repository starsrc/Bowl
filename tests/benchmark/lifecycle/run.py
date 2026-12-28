#!/usr/bin/env python3
"""Bowl Workspace/Volume Lifecycle Benchmark (L1-L6).

Measures Bowl control-plane & MicroVM lifecycle latency (P50/P95/P99/Mean/Min/Max ms),
concurrent throughput (ops/sec), and Prism-style behavioral semantics[] invariants across
v2/object-store mount paths (cached Lower, pinned --commit, transient Upper, cold cache),
active-mount vs cold-branch commits, sync shutdown flush, auto-flush, pure fork, and scaling.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import shlex
import statistics
import sys
import threading
import time
from typing import Any


BENCH_DIR = str(Path(__file__).resolve().parents[1])
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

from common.bowl_client import (
    BowlClient,
    ResourceGuard,
    detect_bowl_commit,
    fetch_metrics_text,
    format_semantics_markdown,
    load_env_file,
    make_semantic,
    metric_present,
    metric_sum,
    parse_go_duration_s,
    parse_prometheus_samples,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
MIB = 1024 * 1024


@dataclass
class Config:
    bench_data_dir: Path
    bowl_data_dir: Path
    results_dir: Path
    volumes_env: Path
    bowl_bin: str
    bowl_sock: str
    admin_addr: str
    bowl_commit: str
    block_direct_io: str
    block_flush_threshold_bytes: int
    block_flush_min_interval: str
    block_flush_min_interval_s: float
    pending_delete_grace: str
    base_vol_id: str
    repo_vol_id: str
    warmup: int
    samples: int
    cold_samples: int
    l2_samples: int
    cycles: int
    fork_cycles: int
    conc_repeats: int
    sb_vcpu: int
    sb_mem_mib: int
    conc_vcpu: int
    conc_mem_mib: int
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
        bowl_data_dir=Path(get_var("BOWL_DATA_DIR", str(bench_data_dir / "bowl-data"))),
        results_dir=Path(get_var("BENCH_RESULTS_DIR", str(bench_data_dir / "results"))),
        volumes_env=volumes_env,
        bowl_bin=get_var("BOWL_BIN", default_bowl_bin),
        bowl_sock=get_var("BOWL_SOCK", "/tmp/bowl/bowld.sock"),
        admin_addr=get_var("BOWL_ADMIN_ADDR", "127.0.0.1:9090"),
        bowl_commit=detect_bowl_commit(REPO_ROOT),
        block_direct_io=get_var("BOWL_VOLUME_BLOCK_DIRECT_IO", "false"),
        block_flush_threshold_bytes=flush_thresh,
        block_flush_min_interval=flush_interval_raw,
        block_flush_min_interval_s=parse_go_duration_s(flush_interval_raw, 10.0),
        pending_delete_grace=grace_raw,
        base_vol_id=args.base_vol or get_var("BENCH_BASE_VOL_ID", ""),
        repo_vol_id=args.repo_vol or get_var("BENCH_REPO_VOL_ID", ""),
        warmup=max(0, args.warmup),
        samples=max(1, args.samples),
        cold_samples=max(1, args.cold_samples),
        l2_samples=max(1, args.l2_samples),
        cycles=max(2, args.cycles),
        fork_cycles=max(2, args.fork_cycles),
        conc_repeats=max(1, args.conc_repeats),
        sb_vcpu=int(get_var("BENCH_SB_VCPU", "8")),
        sb_mem_mib=int(get_var("BENCH_SB_MEM_MIB", "16384")),
        conc_vcpu=int(get_var("BENCH_CONC_VCPU", "2")),
        conc_mem_mib=int(get_var("BENCH_CONC_MEM_MIB", "512")),
        run_tag=f"lc-{int(time.time())}-{os.getpid()}",
    )


def summarize(values: list[float]) -> dict[str, Any]:
    """Summarize latency samples in ms. Suppresses P95/P99 when n < 5."""
    if not values:
        return {
            "count": 0,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "mean_ms": None,
            "min_ms": None,
            "max_ms": None,
        }
    s = sorted(values)
    n = len(s)

    def pct(p: float) -> float:
        if n == 1:
            return s[0]
        idx = (n - 1) * p
        lo = math.floor(idx)
        hi = math.ceil(idx)
        if lo == hi:
            return s[lo]
        return s[lo] + (s[hi] - s[lo]) * (idx - lo)

    return {
        "count": n,
        "p50_ms": round(pct(0.50), 2),
        "p95_ms": round(pct(0.95), 2) if n >= 5 else None,
        "p99_ms": round(pct(0.99), 2) if n >= 5 else None,
        "mean_ms": round(sum(s) / n, 2),
        "min_ms": round(s[0], 2),
        "max_ms": round(s[-1], 2),
    }


def fetch_samples(cfg: Config) -> list[tuple[str, dict[str, str], float]] | None:
    text = fetch_metrics_text(cfg.admin_addr)
    if text is None:
        return None
    return parse_prometheus_samples(text)


def agent_small_cmd(tag: str) -> str:
    """~32 KiB coding-agent turn: 5 .py edits + 1 new file + 1 delete."""
    py = (
        "import pathlib, sys\n"
        "tag = sys.argv[1]\n"
        "root = pathlib.Path('/workspace')\n"
        "root.mkdir(parents=True, exist_ok=True)\n"
        "files = sorted(root.glob('d*/*.py'))[:5]\n"
        "for i, p in enumerate(files):\n"
        "    with p.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'# edit {tag} {i}\\n')\n"
        "for i in range(max(0, 5 - len(files))):\n"
        "    (root / f'small_{tag}_{i}.py').write_text(f'x = {i!r}\\n' * 100, encoding='utf-8')\n"
        "prev = root / 'ephemeral_turn.tmp'\n"
        "if prev.exists():\n"
        "    prev.unlink()\n"
        "prev.write_text(('turn ' + tag + '\\n') * 64, encoding='utf-8')\n"
        "(root / f'new_{tag}.txt').write_text(('payload ' + tag + '\\n') * 256, encoding='utf-8')\n"
    )
    return f"python3 -c {shlex.quote(py)} {shlex.quote(tag)}"


def subfile_patch_cmd(tag: str) -> str:
    """4 KiB mid-file overwrite at 32 MiB + 1 MiB append on 64 MiB big.bin; prints SHA256."""
    py = (
        "import hashlib, pathlib, random, sys\n"
        "tag = sys.argv[1]\n"
        "rng = random.Random(hashlib.sha256(tag.encode('utf-8')).hexdigest())\n"
        "p = pathlib.Path('/workspace/big.bin')\n"
        "if not p.exists():\n"
        "    p.parent.mkdir(parents=True, exist_ok=True)\n"
        "    p.write_bytes(b'\\x00' * (64 * 1024 * 1024))\n"
        "with p.open('r+b') as f:\n"
        "    f.seek(32 * 1024 * 1024)\n"
        "    f.write(rng.randbytes(4096))\n"
        "with p.open('ab') as f:\n"
        "    f.write(rng.randbytes(1024 * 1024))\n"
        "h = hashlib.sha256()\n"
        "with p.open('rb') as f:\n"
        "    for chunk in iter(lambda: f.read(1024 * 1024), b''):\n"
        "        h.update(chunk)\n"
        "print('SHA256=' + h.hexdigest())\n"
    )
    return f"python3 -c {shlex.quote(py)} {shlex.quote(tag)} && sync"


def agent_medium_cmd(tag: str) -> str:
    """500 small files + 16 MiB build artifact."""
    py = (
        "import os, pathlib, sys\n"
        "tag = sys.argv[1]\n"
        "d = pathlib.Path('/workspace') / f'med_{tag}'\n"
        "d.mkdir(parents=True, exist_ok=True)\n"
        "payload = ('line_' + tag + '_' + ('x' * 64) + '\\n').encode('utf-8') * 48\n"
        "for i in range(500):\n"
        "    (d / f'f_{i:04d}.txt').write_bytes(payload)\n"
        "art = pathlib.Path('/workspace') / f'artifact_{tag}.bin'\n"
        "chunk = os.urandom(1024 * 1024)\n"
        "with art.open('wb') as f:\n"
        "    for _ in range(16):\n"
        "        f.write(chunk)\n"
    )
    return f"python3 -c {shlex.quote(py)} {shlex.quote(tag)}"


def parse_sha256_line(stdout: str) -> str:
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if line.startswith("SHA256="):
            return line.split("=", 1)[1].strip()
    return ""


def run_l1(
    client: BowlClient,
    cfg: Config,
    semantics: list[dict[str, Any]],
) -> dict[str, Any]:
    print("[lifecycle] L1: volume create & 4 #362 mount paths...", flush=True)
    guard = ResourceGuard(client)
    result: dict[str, Any] = {"volume_create_rootfs": None, "paths": {}}
    try:
        # 1a. volume create --kind rootfs --pull-policy never (w=1, n=5)
        base_info = client.volume_inspect(cfg.base_vol_id)
        image_ref = base_info.get("image_ref") or ""
        max_bytes = int((base_info.get("quota") or {}).get("max_bytes") or 68719476736)
        if image_ref:
            vc_samples = max(5, min(5, cfg.samples)) if cfg.samples >= 5 else cfg.samples
            vol_create_ms: list[float] = []
            for i in range(cfg.warmup + vc_samples):
                resp, ms = client.volume_create_rootfs(
                    f"{cfg.run_tag}-vc-{i}", image_ref, max_bytes
                )
                vid = resp["volume"]["id"]
                guard.add_volume(vid)
                if i >= cfg.warmup:
                    vol_create_ms.append(ms)
                client.volume_rm(vid, check=False)
                guard.remove_volume(vid)
            result["volume_create_rootfs"] = {
                "image_ref": image_ref,
                **summarize(vol_create_ms),
            }

        main_commit = client.resolve_ref(cfg.repo_vol_id, "main")
        main_commit_id = main_commit["id"]

        # Path 1: cached_lower_rw (--branch <clean>, clean rm)
        br_ms: list[float] = []
        boot_ms: list[float] = []
        exec_ms: list[float] = []
        rm_ms: list[float] = []
        for i in range(cfg.warmup + cfg.samples):
            br = f"{cfg.run_tag}-l1-lower-{i}"
            _, b_ms = client.branch_create(cfg.repo_vol_id, br, "main")
            guard.add_branch(cfg.repo_vol_id, br)
            sb, cr_ms = client.sandbox_create(
                cfg.repo_vol_id, br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
            )
            guard.add_sandbox(sb["id"])
            _, ex_ms = client.sandbox_exec(sb["id"], "true")
            del_ms = client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])
            client.branch_rm(cfg.repo_vol_id, br, check=False)
            guard.remove_branch(cfg.repo_vol_id, br)
            if i >= cfg.warmup:
                br_ms.append(b_ms)
                boot_ms.append(cr_ms)
                exec_ms.append(ex_ms)
                rm_ms.append(del_ms)
        result["paths"]["cached_lower_rw"] = {
            "branch_create": summarize(br_ms),
            "sandbox_create": summarize(boot_ms),
            "exec_noop": summarize(exec_ms),
            "sandbox_rm": summarize(rm_ms),
        }

        # Path 2: pinned_commit_ro (--commit <cid>)
        m_before_ro = fetch_samples(cfg)
        ro_boot_ms: list[float] = []
        ro_exec_ms: list[float] = []
        ro_rm_ms: list[float] = []
        for i in range(cfg.warmup + cfg.samples):
            sb, cr_ms = client.sandbox_create(
                cfg.repo_vol_id,
                commit_id=main_commit_id,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
            )
            guard.add_sandbox(sb["id"])
            _, ex_ms = client.sandbox_exec(sb["id"], "true")
            del_ms = client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])
            if i >= cfg.warmup:
                ro_boot_ms.append(cr_ms)
                ro_exec_ms.append(ex_ms)
                ro_rm_ms.append(del_ms)
        m_after_ro = fetch_samples(cfg)
        if m_before_ro is not None and m_after_ro is not None:
            sd_before = metric_sum(m_before_ro, "bowl_sandbox_flushes_total", kind="shutdown")
            sd_after = metric_sum(m_after_ro, "bowl_sandbox_flushes_total", kind="shutdown")
            sd_delta = int(round(sd_after - sd_before))
            semantics.append(
                make_semantic(
                    "ro_zero_shutdown_flush",
                    sd_delta == 0,
                    "shutdown flush delta == 0 for pinned --commit RO sandboxes",
                    f"delta={sd_delta}",
                    f"pinned_commit_ro ({cfg.warmup + cfg.samples} boots)",
                )
            )
        result["paths"]["pinned_commit_ro"] = {
            "branch_create": None,
            "sandbox_create": summarize(ro_boot_ms),
            "exec_noop": summarize(ro_exec_ms),
            "sandbox_rm": summarize(ro_rm_ms),
        }

        # Path 3: transient_upper_rw (--branch with flushed Upper -> synthesizeTransientExt4Image)
        upper_br = f"{cfg.run_tag}-l1-upper"
        client.branch_create(cfg.repo_vol_id, upper_br, "main")
        guard.add_branch(cfg.repo_vol_id, upper_br)
        sentinel_path = "/workspace/.l1_upper_sentinel"
        sentinel_payload = f"transient-upper-sentinel-{cfg.run_tag}\n".encode("utf-8")
        sentinel_sha = hashlib.sha256(sentinel_payload).hexdigest()

        sb_seed, _ = client.sandbox_create(
            cfg.repo_vol_id, upper_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
        )
        guard.add_sandbox(sb_seed["id"])
        client.sandbox_exec(
            sb_seed["id"],
            f"printf '%s\\n' {shlex.quote(sentinel_payload.decode('utf-8').rstrip())} > {sentinel_path} && sync",
        )
        # Destroy WITHOUT commit -> triggers #362 sync shutdown flush into Upper
        client.sandbox_rm(sb_seed["id"], check=True)
        guard.remove_sandbox(sb_seed["id"])

        # Semantic: host_fs_sees_upper
        raw_upper, rc_upper, err_upper = client.volume_fs_cat(
            cfg.repo_vol_id, sentinel_path, ref=upper_br, check=False
        )
        upper_host_ok = rc_upper == 0 and raw_upper == sentinel_payload
        semantics.append(
            make_semantic(
                "host_fs_sees_upper",
                upper_host_ok,
                f"bowl volume fs cat --ref {upper_br} matches sentinel",
                f"rc={rc_upper}, bytes={len(raw_upper)}, sha256={hashlib.sha256(raw_upper).hexdigest()[:12]}",
                err_upper or f"expected sha256={sentinel_sha[:12]}",
            )
        )

        # Semantic: pinned_commit_immutable (pinned commit must NOT see uncommitted Upper write)
        _, rc_pinned_fs, _ = client.volume_fs_cat(
            cfg.repo_vol_id, sentinel_path, ref=main_commit_id, check=False
        )
        sb_pin_chk, _ = client.sandbox_create(
            cfg.repo_vol_id, commit_id=main_commit_id, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
        )
        guard.add_sandbox(sb_pin_chk["id"])
        out_pin_chk, _ = client.sandbox_exec(
            sb_pin_chk["id"], f"test ! -e {sentinel_path} && echo ABSENT || echo PRESENT"
        )
        client.sandbox_rm(sb_pin_chk["id"], check=True)
        guard.remove_sandbox(sb_pin_chk["id"])
        pinned_ok = rc_pinned_fs != 0 and out_pin_chk.strip() == "ABSENT"
        semantics.append(
            make_semantic(
                "pinned_commit_immutable",
                pinned_ok,
                "sentinel absent in --commit mount and volume fs --ref <commit>",
                f"fs_rc={rc_pinned_fs}, guest={out_pin_chk.strip()}",
                f"commit={main_commit_id[:16]}",
            )
        )

        up_boot_ms: list[float] = []
        up_exec_ms: list[float] = []
        up_rm_ms: list[float] = []
        transient_visible_ok = False
        transient_obs = ""
        for i in range(cfg.warmup + cfg.samples):
            sb, cr_ms = client.sandbox_create(
                cfg.repo_vol_id, upper_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
            )
            guard.add_sandbox(sb["id"])
            if i == cfg.warmup:
                chk_out, _ = client.sandbox_exec(
                    sb["id"],
                    f"python3 -c \"import hashlib, pathlib; print(hashlib.sha256(pathlib.Path('{sentinel_path}').read_bytes()).hexdigest())\"",
                )
                got_sha = chk_out.strip()
                transient_visible_ok = got_sha == sentinel_sha
                transient_obs = f"sha256={got_sha[:12]}"
            _, ex_ms = client.sandbox_exec(sb["id"], "true")
            del_ms = client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])
            if i >= cfg.warmup:
                up_boot_ms.append(cr_ms)
                up_exec_ms.append(ex_ms)
                up_rm_ms.append(del_ms)

        semantics.append(
            make_semantic(
                "transient_upper_visible",
                transient_visible_ok,
                f"uncommitted write persists across sandbox rm -> reboot (sha256={sentinel_sha[:12]})",
                transient_obs or "not checked",
                f"branch={upper_br}",
            )
        )
        client.branch_rm(cfg.repo_vol_id, upper_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, upper_br)
        result["paths"]["transient_upper_rw"] = {
            "branch_create": None,
            "sandbox_create": summarize(up_boot_ms),
            "exec_noop": summarize(up_exec_ms),
            "sandbox_rm": summarize(up_rm_ms),
        }

        # Path 4: cold_image_cache_ro (fresh unique commit each iteration, w=1, n=cfg.cold_samples)
        cold_boot_ms: list[float] = []
        cold_exec_ms: list[float] = []
        cold_rm_ms: list[float] = []
        for i in range(cfg.warmup + cfg.cold_samples):
            cbr = f"{cfg.run_tag}-l1-cold-{i}"
            client.branch_create(cfg.repo_vol_id, cbr, "main")
            guard.add_branch(cfg.repo_vol_id, cbr)
            sb_prep, _ = client.sandbox_create(
                cfg.repo_vol_id, cbr, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib, read_only=False
            )
            guard.add_sandbox(sb_prep["id"])
            client.sandbox_exec(sb_prep["id"], f"echo {shlex.quote(cbr)} > /workspace/.cold_{i} && sync")
            ci, _ = client.volume_commit(cfg.repo_vol_id, f"l1 cold {i}", branch=cbr)
            client.sandbox_rm(sb_prep["id"], check=True)
            guard.remove_sandbox(sb_prep["id"])

            sb_cold, cr_ms = client.sandbox_create(
                cfg.repo_vol_id, commit_id=ci["id"], vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
            )
            guard.add_sandbox(sb_cold["id"])
            _, ex_ms = client.sandbox_exec(sb_cold["id"], "true")
            del_ms = client.sandbox_rm(sb_cold["id"], check=True)
            guard.remove_sandbox(sb_cold["id"])
            client.branch_rm(cfg.repo_vol_id, cbr, check=False)
            guard.remove_branch(cfg.repo_vol_id, cbr)

            if i >= cfg.warmup:
                cold_boot_ms.append(cr_ms)
                cold_exec_ms.append(ex_ms)
                cold_rm_ms.append(del_ms)

        result["paths"]["cold_image_cache_ro"] = {
            "branch_create": None,
            "sandbox_create": summarize(cold_boot_ms),
            "exec_noop": summarize(cold_exec_ms),
            "sandbox_rm": summarize(cold_rm_ms),
        }
    finally:
        guard.cleanup_all()
    return result


def run_l2(
    client: BowlClient,
    cfg: Config,
    semantics: list[dict[str, Any]],
) -> dict[str, Any]:
    print("[lifecycle] L2: persistence & commit paths (hot_commit vs dirty_rm_flush vs cold_commit)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    m_before = fetch_samples(cfg)
    cold_upper_checked = 0
    cold_upper_cleared_ok = True
    cold_upper_detail = ""
    sha_verified_ok = False
    sha_verified_obs = ""

    workloads = (
        ("agent_small", agent_small_cmd),
        ("subfile_patch", subfile_patch_cmd),
        ("agent_medium", agent_medium_cmd),
    )
    try:
        for wk_name, cmd_fn in workloads:
            # Path A: Hot Active-Mount Commit (kept-open sandbox)
            br_hot = f"{cfg.run_tag}-l2-hot-{wk_name}"
            client.branch_create(cfg.repo_vol_id, br_hot, "main")
            guard.add_branch(cfg.repo_vol_id, br_hot)
            sb_hot, _ = client.sandbox_create(
                cfg.repo_vol_id, br_hot, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
            )
            guard.add_sandbox(sb_hot["id"])

            hot_exec_ms: list[float] = []
            hot_commit_ms: list[float] = []
            last_sha = ""
            last_commit_id = ""
            total_iters = cfg.warmup + cfg.l2_samples
            for i in range(total_iters):
                stdout, ex_ms = client.sandbox_exec(sb_hot["id"], cmd_fn(f"hot-{wk_name}-{i}"))
                ci, cm_ms = client.volume_commit(
                    cfg.repo_vol_id, f"l2 hot {wk_name} {i}", branch=br_hot
                )
                if i >= cfg.warmup:
                    hot_exec_ms.append(ex_ms)
                    hot_commit_ms.append(cm_ms)
                if wk_name == "subfile_patch" and i == total_iters - 1:
                    last_sha = parse_sha256_line(stdout)
                    last_commit_id = ci["id"]

            client.sandbox_rm(sb_hot["id"], check=True)
            guard.remove_sandbox(sb_hot["id"])

            # Verify SHA-256 of committed big.bin via fresh pinned --commit RO sandbox
            if wk_name == "subfile_patch" and last_commit_id and last_sha:
                sb_ver, _ = client.sandbox_create(
                    cfg.repo_vol_id,
                    commit_id=last_commit_id,
                    vcpu=cfg.conc_vcpu,
                    mem_mib=cfg.conc_mem_mib,
                )
                guard.add_sandbox(sb_ver["id"])
                ver_out, _ = client.sandbox_exec(
                    sb_ver["id"],
                    "python3 -c \"import hashlib; h=hashlib.sha256(); "
                    "f=open('/workspace/big.bin','rb'); "
                    "[h.update(c) for c in iter(lambda: f.read(1048576), b'')]; "
                    "print(h.hexdigest())\"",
                )
                client.sandbox_rm(sb_ver["id"], check=True)
                guard.remove_sandbox(sb_ver["id"])
                got_sha = ver_out.strip()
                sha_verified_ok = got_sha == last_sha
                sha_verified_obs = f"expected={last_sha[:12]}, got={got_sha[:12]}"

            client.branch_rm(cfg.repo_vol_id, br_hot, check=False)
            guard.remove_branch(cfg.repo_vol_id, br_hot)

            # Paths B & C: Sync Shutdown Flush (dirty sandbox rm) + Cold CommitBranch
            dirty_rm_ms: list[float] = []
            cold_commit_ms: list[float] = []
            for i in range(total_iters):
                br_cold = f"{cfg.run_tag}-l2-cold-{wk_name}-{i}"
                client.branch_create(cfg.repo_vol_id, br_cold, "main")
                guard.add_branch(cfg.repo_vol_id, br_cold)
                sb_c, _ = client.sandbox_create(
                    cfg.repo_vol_id, br_cold, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
                )
                guard.add_sandbox(sb_c["id"])
                client.sandbox_exec(sb_c["id"], cmd_fn(f"cold-{wk_name}-{i}"))

                rm_dur = client.sandbox_rm(sb_c["id"], check=True)
                guard.remove_sandbox(sb_c["id"])

                br_before_commit = client.branch_inspect(cfg.repo_vol_id, br_cold)
                has_upper_before = bool(br_before_commit.get("has_uncommitted_upper"))

                _, cc_dur = client.volume_commit(
                    cfg.repo_vol_id, f"l2 cold {wk_name} {i}", branch=br_cold
                )

                br_after_commit = client.branch_inspect(cfg.repo_vol_id, br_cold)
                has_upper_after = bool(br_after_commit.get("has_uncommitted_upper"))

                cold_upper_checked += 1
                if not has_upper_before or has_upper_after:
                    cold_upper_cleared_ok = False
                    cold_upper_detail = (
                        f"{wk_name}[{i}]: before={has_upper_before}, after={has_upper_after}"
                    )

                client.branch_rm(cfg.repo_vol_id, br_cold, check=False)
                guard.remove_branch(cfg.repo_vol_id, br_cold)

                if i >= cfg.warmup:
                    dirty_rm_ms.append(rm_dur)
                    cold_commit_ms.append(cc_dur)

            out[wk_name] = {
                "exec": summarize(hot_exec_ms),
                "hot_commit": summarize(hot_commit_ms),
                "dirty_rm_flush": summarize(dirty_rm_ms),
                "cold_commit": summarize(cold_commit_ms),
            }
    finally:
        guard.cleanup_all()

    semantics.append(
        make_semantic(
            "commit_sha256_verified",
            sha_verified_ok,
            "subfile_patch committed big.bin SHA-256 matches in pinned --commit RO sandbox",
            sha_verified_obs or "not run",
            "L2 subfile_patch (4KiB overwrite + 1MiB append)",
        )
    )
    semantics.append(
        make_semantic(
            "cold_commit_clears_upper",
            cold_upper_checked > 0 and cold_upper_cleared_ok,
            "has_uncommitted_upper=True after dirty rm, False after cold volume commit",
            f"checked={cold_upper_checked}, all_ok={cold_upper_cleared_ok}",
            cold_upper_detail or "all cold commits cleared upper",
        )
    )

    m_after = fetch_samples(cfg)
    if (
        m_before is not None
        and m_after is not None
        and metric_present(m_after, "bowl_volume_replay_total")
    ):
        inc_d = int(
            round(
                metric_sum(m_after, "bowl_volume_replay_total", mode="incremental")
                - metric_sum(m_before, "bowl_volume_replay_total", mode="incremental")
            )
        )
        fb_d = int(
            round(
                metric_sum(m_after, "bowl_volume_replay_total", mode="full_fallback")
                - metric_sum(m_before, "bowl_volume_replay_total", mode="full_fallback")
            )
        )
        semantics.append(
            make_semantic(
                "incremental_ext4_replay_active",
                inc_d > 0 and fb_d == 0,
                "incremental > 0 and full_fallback == 0 during L2",
                f"incremental={inc_d}, full_fallback={fb_d}",
                "bowl_volume_replay_total /metrics delta",
            )
        )

    return out


def run_l3(
    client: BowlClient,
    cfg: Config,
    semantics: list[dict[str, Any]],
) -> dict[str, Any]:
    print(
        f"[lifecycle] L3: sustained loop ({cfg.cycles} cycles), pure fork ({cfg.fork_cycles} cycles) & auto-flush...",
        flush=True,
    )
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    try:
        # L3a: Kept-open checkpoint loop (cycle 1 warmup, cycles 2..N steady)
        br_open = f"{cfg.run_tag}-l3a-open"
        client.branch_create(cfg.repo_vol_id, br_open, "main")
        guard.add_branch(cfg.repo_vol_id, br_open)
        sb, boot_ms = client.sandbox_create(
            cfg.repo_vol_id, br_open, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
        )
        guard.add_sandbox(sb["id"])

        l3a_exec_all: list[float] = []
        l3a_commit_all: list[float] = []
        for i in range(1, cfg.cycles + 1):
            _, ex_ms = client.sandbox_exec(sb["id"], agent_small_cmd(f"l3a-{i}"))
            _, cm_ms = client.volume_commit(cfg.repo_vol_id, f"l3a cycle {i}", branch=br_open)
            l3a_exec_all.append(ex_ms)
            l3a_commit_all.append(cm_ms)

        rm_ms = client.sandbox_rm(sb["id"], check=True)
        guard.remove_sandbox(sb["id"])
        client.branch_rm(cfg.repo_vol_id, br_open, check=False)
        guard.remove_branch(cfg.repo_vol_id, br_open)

        steady_start = min(cfg.warmup, len(l3a_commit_all) - 1)
        l3a_exec = l3a_exec_all[steady_start:]
        l3a_commit = l3a_commit_all[steady_start:]
        c2 = l3a_commit_all[1] if len(l3a_commit_all) >= 2 else l3a_commit_all[0]
        c_last = l3a_commit_all[-1]
        drift_ratio = round(c_last / c2, 2) if c2 > 0 else 0.0

        out["L3a_kept_open"] = {
            "cycles_total": cfg.cycles,
            "warmup_cycles": steady_start,
            "initial_boot_ms": round(boot_ms, 2),
            "final_rm_ms": round(rm_ms, 2),
            "exec": summarize(l3a_exec),
            "commit_ready": summarize(l3a_commit),
            "cycle_1_commit_ms": round(l3a_commit_all[0], 2),
            "cycle_2_commit_ms": round(c2, 2),
            "cycle_last_commit_ms": round(c_last, 2),
            "drift_ratio": drift_ratio,
        }
        no_drift_ok = c_last <= max(2.5 * c2, c2 + 500.0)
        semantics.append(
            make_semantic(
                "l3a_no_drift",
                no_drift_ok,
                "final cycle commit <= max(2.5x cycle_2, cycle_2 + 500ms)",
                f"cycle_2={c2:.1f}ms, last={c_last:.1f}ms ({drift_ratio:.2f}x)",
                f"cycles={cfg.cycles}",
            )
        )

        # L3b: Serial fork chain (decomposed: volume commit vs pure sandbox fork vs parent rm)
        cur_br = f"{cfg.run_tag}-l3b-0"
        client.branch_create(cfg.repo_vol_id, cur_br, "main")
        guard.add_branch(cfg.repo_vol_id, cur_br)
        cur_sb, _ = client.sandbox_create(
            cfg.repo_vol_id, cur_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
        )
        guard.add_sandbox(cur_sb["id"])

        # Dedicated pure_fork_no_flush & child isolation check before timed chain
        client.sandbox_exec(
            cur_sb["id"],
            "echo committed_v1 > /workspace/.l3b_committed && sync",
        )
        client.volume_commit(cfg.repo_vol_id, "l3b isolation base", branch=cur_br)
        client.sandbox_exec(
            cur_sb["id"],
            "echo uncommitted_parent_only > /workspace/.l3b_uncommitted && sync",
        )
        m_before_fork = fetch_samples(cfg)
        iso_br = f"{cfg.run_tag}-l3b-iso"
        iso_child, _ = client.sandbox_fork(
            cur_sb["id"], iso_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib, read_only=True
        )
        guard.add_branch(cfg.repo_vol_id, iso_br)
        guard.add_sandbox(iso_child["id"])
        m_after_fork = fetch_samples(cfg)

        iso_out, _ = client.sandbox_exec(
            iso_child["id"],
            "c=$(cat /workspace/.l3b_committed 2>/dev/null || echo MISSING); "
            "u=$(test -e /workspace/.l3b_uncommitted && echo PRESENT || echo ABSENT); "
            "echo \"$c|$u\"",
        )
        client.sandbox_rm(iso_child["id"], check=True)
        guard.remove_sandbox(iso_child["id"])
        client.branch_rm(cfg.repo_vol_id, iso_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, iso_br)

        flush_delta_fork = 0
        if m_before_fork is not None and m_after_fork is not None:
            flush_delta_fork = int(
                round(
                    metric_sum(m_after_fork, "bowl_sandbox_flushes_total")
                    - metric_sum(m_before_fork, "bowl_sandbox_flushes_total")
                )
            )
        iso_ok = iso_out.strip() == "committed_v1|ABSENT" and flush_delta_fork == 0
        semantics.append(
            make_semantic(
                "pure_fork_no_flush",
                iso_ok,
                "flush_delta == 0, child sees committed_v1 and NOT parent's uncommitted file",
                f"flush_delta={flush_delta_fork}, child={iso_out.strip()}",
                "L3b pure sandbox fork isolation check",
            )
        )

        # Clean up uncommitted marker before timed chain
        client.sandbox_exec(cur_sb["id"], "rm -f /workspace/.l3b_uncommitted && sync")

        l3b_exec: list[float] = []
        l3b_commit: list[float] = []
        l3b_pure_fork: list[float] = []
        l3b_total: list[float] = []
        l3b_rm: list[float] = []
        created_branches = [cur_br]

        for i in range(1, cfg.fork_cycles + 1):
            _, ex_ms = client.sandbox_exec(cur_sb["id"], agent_small_cmd(f"l3b-{i}"))
            _, cm_ms = client.volume_commit(cfg.repo_vol_id, f"l3b gen {i}", branch=cur_br)
            next_br = f"{cfg.run_tag}-l3b-{i}"
            child_sb, fk_ms = client.sandbox_fork(
                cur_sb["id"],
                next_br,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
            )
            guard.add_branch(cfg.repo_vol_id, next_br)
            guard.add_sandbox(child_sb["id"])
            created_branches.append(next_br)

            del_ms = client.sandbox_rm(cur_sb["id"], check=True)
            guard.remove_sandbox(cur_sb["id"])

            if i > cfg.warmup:
                l3b_exec.append(ex_ms)
                l3b_commit.append(cm_ms)
                l3b_pure_fork.append(fk_ms)
                l3b_total.append(cm_ms + fk_ms)
                l3b_rm.append(del_ms)
            cur_sb = child_sb
            cur_br = next_br

        client.sandbox_rm(cur_sb["id"], check=True)
        guard.remove_sandbox(cur_sb["id"])
        for br in reversed(created_branches):
            client.branch_rm(cfg.repo_vol_id, br, check=False)
            guard.remove_branch(cfg.repo_vol_id, br)

        out["L3b_serial_fork_chain"] = {
            "cycles_total": cfg.fork_cycles,
            "warmup_cycles": cfg.warmup,
            "exec": summarize(l3b_exec),
            "volume_commit": summarize(l3b_commit),
            "pure_fork": summarize(l3b_pure_fork),
            "commit_plus_fork": summarize(l3b_total),
            "parent_rm": summarize(l3b_rm),
        }

        # L3c: Auto-flush verification (write threshold + 16 MiB in live rw sandbox, wait for host visibility)
        if cfg.block_flush_threshold_bytes <= 0:
            out["L3c_auto_flush"] = {"skipped": True, "reason": "block_flush_threshold_bytes <= 0"}
        else:
            write_mib = max(80, int(math.ceil(cfg.block_flush_threshold_bytes / MIB)) + 16)
            br_af = f"{cfg.run_tag}-l3c-autoflush"
            client.branch_create(cfg.repo_vol_id, br_af, "main")
            guard.add_branch(cfg.repo_vol_id, br_af)
            sb_af, _ = client.sandbox_create(
                cfg.repo_vol_id, br_af, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
            )
            guard.add_sandbox(sb_af["id"])

            m_af_before = fetch_samples(cfg)
            af_marker_path = "/workspace/.l3c_auto_flush_marker"
            af_marker_val = f"auto-flush-ok-{cfg.run_tag}\n".encode("utf-8")

            t_write0 = time.perf_counter()
            client.sandbox_exec(
                sb_af["id"],
                f"dd if=/dev/urandom of=/workspace/auto_flush_probe.bin bs=1M count={write_mib} status=none && "
                f"printf '%s\\n' {shlex.quote(af_marker_val.decode('utf-8').rstrip())} > {af_marker_path} && sync",
            )
            write_ms = (time.perf_counter() - t_write0) * 1000.0

            t_poll0 = time.perf_counter()
            timeout_s = max(35.0, cfg.block_flush_min_interval_s * 2.0 + 25.0)
            visible = False
            visible_ms: float | None = None
            while time.perf_counter() - t_poll0 < timeout_s:
                raw_m, rc_m, _ = client.volume_fs_cat(
                    cfg.repo_vol_id, af_marker_path, ref=br_af, check=False
                )
                if rc_m == 0 and raw_m == af_marker_val:
                    visible = True
                    visible_ms = (time.perf_counter() - t_poll0) * 1000.0
                    break
                time.sleep(0.5)

            m_af_after = fetch_samples(cfg)
            af_ok_delta: int | None = None
            af_err_delta: int | None = None
            if m_af_before is not None and m_af_after is not None:
                af_ok_delta = int(
                    round(
                        metric_sum(m_af_after, "bowl_sandbox_flushes_total", kind="auto", result="ok")
                        - metric_sum(m_af_before, "bowl_sandbox_flushes_total", kind="auto", result="ok")
                    )
                )
                af_err_delta = int(
                    round(
                        metric_sum(m_af_after, "bowl_sandbox_flushes_total", kind="auto", result="error")
                        - metric_sum(m_af_before, "bowl_sandbox_flushes_total", kind="auto", result="error")
                    )
                )

            client.sandbox_rm(sb_af["id"], check=True)
            guard.remove_sandbox(sb_af["id"])
            client.branch_rm(cfg.repo_vol_id, br_af, check=False)
            guard.remove_branch(cfg.repo_vol_id, br_af)

            out["L3c_auto_flush"] = {
                "skipped": False,
                "write_mib": write_mib,
                "write_ms": round(write_ms, 2),
                "trigger_to_visible_ms": round(visible_ms, 2) if visible_ms is not None else None,
                "visible_on_host": visible,
                "auto_flush_ok_delta": af_ok_delta,
                "auto_flush_error_delta": af_err_delta,
            }
            af_passed = visible and (af_ok_delta is None or (af_ok_delta >= 1 and (af_err_delta or 0) == 0))
            semantics.append(
                make_semantic(
                    "l3c_auto_flush_visible",
                    af_passed,
                    "auto-flush makes 80MiB live write visible via volume fs without commit/rm (auto_flush ok>=1, err==0)",
                    f"visible={visible}, wait_ms={round(visible_ms, 1) if visible_ms is not None else None}, ok={af_ok_delta}, err={af_err_delta}",
                    f"threshold={cfg.block_flush_threshold_bytes}B, min_interval={cfg.block_flush_min_interval}",
                )
            )
    finally:
        guard.cleanup_all()
    return out


def _probe_ref_warm(
    client: BowlClient,
    guard: ResourceGuard,
    cfg: Config,
    from_ref: str,
    prefix: str,
    probe_samples: int,
) -> dict[str, Any]:
    """Identical warm-cache probe protocol shared by both L4 History Depth & Branch Count."""
    br_create_list: list[float] = []
    boot_list: list[float] = []
    commit_list: list[float] = []
    for j in range(cfg.warmup + probe_samples):
        pbr = f"{prefix}-p{j}"
        _, bc_ms = client.branch_create(cfg.repo_vol_id, pbr, from_ref)
        guard.add_branch(cfg.repo_vol_id, pbr)
        psb, b_ms = client.sandbox_create(
            cfg.repo_vol_id, pbr, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
        )
        guard.add_sandbox(psb["id"])
        client.sandbox_exec(psb["id"], agent_small_cmd(f"{prefix}-{j}"))
        _, c_ms = client.volume_commit(cfg.repo_vol_id, f"probe {prefix}", branch=pbr)
        client.sandbox_rm(psb["id"], check=True)
        guard.remove_sandbox(psb["id"])
        client.branch_rm(cfg.repo_vol_id, pbr, check=False)
        guard.remove_branch(cfg.repo_vol_id, pbr)
        if j >= cfg.warmup:
            br_create_list.append(bc_ms)
            boot_list.append(b_ms)
            commit_list.append(c_ms)
    return {
        "branch_create": summarize(br_create_list),
        "sandbox_create": summarize(boot_list),
        "commit_ready": summarize(commit_list),
    }


def run_l4(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L4: O(1) scaling (D=1,25,50 & B=1,50,200, symmetric warm probes)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {"history_depth": {}, "branch_count": {}}
    probe_samples = max(5, min(5, cfg.samples)) if cfg.samples >= 5 else cfg.samples
    try:
        # 4a: Commit depth D = 1, 25, 50 on one branch
        depth_br = f"{cfg.run_tag}-l4-depth"
        client.branch_create(cfg.repo_vol_id, depth_br, "main")
        guard.add_branch(cfg.repo_vol_id, depth_br)
        sb, _ = client.sandbox_create(
            cfg.repo_vol_id, depth_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
        )
        guard.add_sandbox(sb["id"])

        cur_depth = 0
        for target_d in (1, 25, 50):
            while cur_depth < target_d:
                cur_depth += 1
                client.sandbox_exec(sb["id"], agent_small_cmd(f"d-{cur_depth}"))
                client.volume_commit(cfg.repo_vol_id, f"depth {cur_depth}", branch=depth_br)
            client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])

            out["history_depth"][f"D={target_d}"] = _probe_ref_warm(
                client, guard, cfg, depth_br, f"{cfg.run_tag}-l4-d{target_d}", probe_samples
            )

            if target_d < 50:
                sb, _ = client.sandbox_create(
                    cfg.repo_vol_id, depth_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
                )
                guard.add_sandbox(sb["id"])

        client.branch_rm(cfg.repo_vol_id, depth_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, depth_br)

        # 4b: Branch count B = 1, 50, 200
        fan_branches: list[str] = []
        for target_b in (1, 50, 200):
            while len(fan_branches) < target_b:
                idx = len(fan_branches) + 1
                bn = f"{cfg.run_tag}-l4-b-{idx}"
                client.branch_create(cfg.repo_vol_id, bn, "main")
                guard.add_branch(cfg.repo_vol_id, bn)
                fan_branches.append(bn)

            out["branch_count"][f"B={target_b}"] = _probe_ref_warm(
                client, guard, cfg, "main", f"{cfg.run_tag}-l4-b{target_b}", probe_samples
            )

        for bn in reversed(fan_branches):
            client.branch_rm(cfg.repo_vol_id, bn, check=False)
            guard.remove_branch(cfg.repo_vol_id, bn)
    finally:
        guard.cleanup_all()
    return out


def run_l5(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print(
        f"[lifecycle] L5: parallel pure fork throughput (K=1,4,8,16, repeats={cfg.conc_repeats})...",
        flush=True,
    )
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    try:
        src_br = f"{cfg.run_tag}-l5-src"
        client.branch_create(cfg.repo_vol_id, src_br, "main")
        guard.add_branch(cfg.repo_vol_id, src_br)
        src_sb, _ = client.sandbox_create(
            cfg.repo_vol_id, src_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib, read_only=True
        )
        guard.add_sandbox(src_sb["id"])

        for mode_label, ro in (("rw", False), ("ro", True)):
            out[mode_label] = {}
            for k in (1, 4, 8, 16):
                trial_walls_ms: list[float] = []
                trial_tputs: list[float] = []
                pooled_latencies: list[float] = []

                for rep in range(cfg.conc_repeats):
                    barrier = threading.Barrier(k)
                    latencies: list[float] = [0.0] * k
                    child_ids: list[str] = [""] * k
                    child_brs: list[str] = [
                        f"{cfg.run_tag}-l5-{mode_label}-k{k}-r{rep}-{i}" for i in range(k)
                    ]
                    errors: list[str] = []

                    def worker(idx: int) -> None:
                        barrier.wait()
                        try:
                            sb, ms = client.sandbox_fork(
                                src_sb["id"],
                                child_brs[idx],
                                vcpu=cfg.conc_vcpu,
                                mem_mib=cfg.conc_mem_mib,
                                read_only=ro,
                            )
                            latencies[idx] = ms
                            child_ids[idx] = sb["id"]
                            guard.add_sandbox(sb["id"])
                            guard.add_branch(cfg.repo_vol_id, child_brs[idx])
                        except Exception as exc:
                            errors.append(str(exc))

                    threads = [threading.Thread(target=worker, args=(i,)) for i in range(k)]
                    t0 = time.perf_counter()
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join()
                    wall_s = time.perf_counter() - t0

                    live_ids = [cid for cid in child_ids if cid]
                    if live_ids:
                        with ThreadPoolExecutor(max_workers=min(8, len(live_ids))) as pool:
                            list(pool.map(lambda s: client.sandbox_rm(s, check=False), live_ids))
                        for cid in live_ids:
                            guard.remove_sandbox(cid)
                    for br in child_brs:
                        client.branch_rm(cfg.repo_vol_id, br, check=False)
                        guard.remove_branch(cfg.repo_vol_id, br)

                    if errors:
                        raise RuntimeError(f"L5 {mode_label} K={k} rep={rep} failed: {errors[0]}")

                    trial_walls_ms.append(wall_s * 1000.0)
                    trial_tputs.append(k / wall_s if wall_s > 0 else 0.0)
                    pooled_latencies.extend(latencies)

                out[mode_label][f"K={k}"] = {
                    "k": k,
                    "repeats": cfg.conc_repeats,
                    "wall_ms": round(statistics.median(trial_walls_ms), 2),
                    "throughput_ops_s": round(statistics.median(trial_tputs), 2),
                    **summarize(pooled_latencies),
                }

        client.sandbox_rm(src_sb["id"], check=True)
        guard.remove_sandbox(src_sb["id"])
        client.branch_rm(cfg.repo_vol_id, src_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, src_br)
    finally:
        guard.cleanup_all()
    return out


def run_l6(
    client: BowlClient,
    cfg: Config,
    semantics: list[dict[str, Any]],
) -> dict[str, Any]:
    k1_trials = max(5, cfg.conc_repeats)
    print(
        f"[lifecycle] L6: concurrent active-mount commits (K=1[{k1_trials}x],2,4,8[{cfg.conc_repeats}x])...",
        flush=True,
    )
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    alone_ms: float | None = None
    unique_ids_ok = True
    unique_detail = ""
    try:
        for k in (1, 2, 4, 8):
            reps = k1_trials if k == 1 else cfg.conc_repeats
            trial_walls_ms: list[float] = []
            trial_tputs: list[float] = []
            pooled_latencies: list[float] = []

            for rep in range(reps):
                brs = [f"{cfg.run_tag}-l6-k{k}-r{rep}-{i}" for i in range(k)]
                sbs: list[str] = []
                for i, br in enumerate(brs):
                    client.branch_create(cfg.repo_vol_id, br, "main")
                    guard.add_branch(cfg.repo_vol_id, br)
                    sb, _ = client.sandbox_create(
                        cfg.repo_vol_id, br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
                    )
                    guard.add_sandbox(sb["id"])
                    sbs.append(sb["id"])
                    client.sandbox_exec(sb["id"], agent_small_cmd(f"l6-k{k}-r{rep}-{i}"))

                barrier = threading.Barrier(k)
                latencies: list[float] = [0.0] * k
                commit_ids: list[str] = [""] * k
                errors: list[str] = []

                def worker(idx: int) -> None:
                    barrier.wait()
                    try:
                        ci, ms = client.volume_commit(
                            cfg.repo_vol_id, f"l6 k={k} r={rep} idx={idx}", branch=brs[idx]
                        )
                        latencies[idx] = ms
                        commit_ids[idx] = ci.get("id", "")
                    except Exception as exc:
                        errors.append(str(exc))

                threads = [threading.Thread(target=worker, args=(i,)) for i in range(k)]
                t0 = time.perf_counter()
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()
                wall_s = time.perf_counter() - t0

                with ThreadPoolExecutor(max_workers=min(8, len(sbs))) as pool:
                    list(pool.map(lambda s: client.sandbox_rm(s, check=False), sbs))
                for sid in sbs:
                    guard.remove_sandbox(sid)
                for br in brs:
                    client.branch_rm(cfg.repo_vol_id, br, check=False)
                    guard.remove_branch(cfg.repo_vol_id, br)

                if errors:
                    raise RuntimeError(f"L6 K={k} rep={rep} failed: {errors[0]}")

                valid_ids = [cid for cid in commit_ids if cid]
                if len(set(valid_ids)) != k:
                    unique_ids_ok = False
                    unique_detail = f"K={k} rep={rep}: got {len(set(valid_ids))} unique IDs"

                trial_walls_ms.append(wall_s * 1000.0)
                trial_tputs.append(k / wall_s if wall_s > 0 else 0.0)
                pooled_latencies.extend(latencies)

            stats = summarize(pooled_latencies)
            if k == 1:
                alone_ms = stats["p50_ms"] or stats["mean_ms"]
            extra_wait_ms = (
                max(0.0, (stats["max_ms"] or 0.0) - (alone_ms or 0.0)) if alone_ms else 0.0
            )
            extra_ratio = round(extra_wait_ms / alone_ms, 2) if alone_ms and alone_ms > 0 else 0.0

            out[f"K={k}"] = {
                "k": k,
                "repeats": reps,
                "wall_ms": round(statistics.median(trial_walls_ms), 2),
                "commits_per_sec": round(statistics.median(trial_tputs), 2),
                "alone_ms": alone_ms,
                "extra_wait_ms": round(extra_wait_ms, 2),
                "extra_wait_ratio": extra_ratio,
                **stats,
            }
    finally:
        guard.cleanup_all()

    semantics.append(
        make_semantic(
            "l6_concurrent_commits_unique",
            unique_ids_ok,
            "all concurrent commit workers return distinct commit IDs",
            "all unique" if unique_ids_ok else unique_detail,
            f"K=1,2,4,8 (repeats={cfg.conc_repeats})",
        )
    )
    return out


def fmt(v: Any, suffix: str = "") -> str:
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:.2f}{suffix}"
    return f"{v}{suffix}"


def fmt_stats_triple(st: dict[str, Any] | None) -> str:
    if not st:
        return "—"
    return f"{fmt(st.get('p50_ms'))} / {fmt(st.get('p95_ms'))} / {fmt(st.get('p99_ms'))}"


def fmt_stats_pair(st: dict[str, Any] | None) -> str:
    if not st:
        return "—"
    return f"{fmt(st.get('p50_ms'))} / {fmt(st.get('p95_ms'))}"


def render_markdown(data: dict[str, Any]) -> str:
    cfg = data["config"]
    lines: list[str] = [
        "## Bowl Workspace / Volume Lifecycle Benchmark (`lifecycle`)",
        "",
        f"- **Timestamp (UTC)**: `{data['timestamp_utc']}` | **Bowl Commit**: `{cfg.get('bowl_commit', 'unknown')}`",
        f"- **Runtime Modes**: `block_direct_io={cfg.get('block_direct_io')}`, "
        f"`block_flush_threshold_bytes={cfg.get('block_flush_threshold_bytes')}`, "
        f"`block_flush_min_interval={cfg.get('block_flush_min_interval')}`, "
        f"`pending_delete_grace={cfg.get('pending_delete_grace')}`",
        f"- **Single-Sandbox Spec**: `{cfg['sb_vcpu']} vCPU / {cfg['sb_mem_mib']} MiB RAM`; "
        f"Concurrent Spec: `{cfg['conc_vcpu']} vCPU / {cfg['conc_mem_mib']} MiB RAM`",
        f"- **Sampling Protocol**: `warmup={cfg['warmup']}` discarded, `samples={cfg['samples']}`, "
        f"`cold_samples={cfg['cold_samples']}`, `l2_samples={cfg['l2_samples']}`, "
        f"`cycles={cfg['cycles']}`, `fork_cycles={cfg['fork_cycles']}`, `conc_repeats={cfg['conc_repeats']}` "
        "(P95/P99 suppressed when `n < 5`)",
        "",
    ]

    # L1
    l1 = data["L1"]
    lines.append("### L1. Volume Create & `#362` Mount Paths (ms)")
    lines.append("")
    vc = l1.get("volume_create_rootfs")
    if vc:
        lines.append(
            f"- `volume create --kind rootfs --pull-policy never` (`{vc['image_ref']}`, `n={vc['count']}`): "
            f"P50 `{fmt(vc['p50_ms'])}` ms, P95 `{fmt(vc['p95_ms'])}` ms, P99 `{fmt(vc['p99_ms'])}` ms, Mean `{fmt(vc['mean_ms'])}` ms"
        )
        lines.append("")
    lines += [
        "| Mount Path | Branch Create P50 / P95 | Boot P50 / P95 / P99 (Mean) | Exec `true` P50 / P95 | Clean `rm` P50 / P95 |",
        "| :--- | ---: | ---: | ---: | ---: |",
    ]
    for path_name, st in l1["paths"].items():
        sb = st["sandbox_create"]
        lines.append(
            f"| `{path_name}` | {fmt_stats_pair(st.get('branch_create'))} | "
            f"{fmt_stats_triple(sb)} ({fmt(sb.get('mean_ms'))}) | "
            f"{fmt_stats_pair(st.get('exec_noop'))} | {fmt_stats_pair(st.get('sandbox_rm'))} |"
        )
    lines.append("")

    # L2
    l2 = data["L2"]
    lines += [
        "### L2. Persistence & Commit Paths by Workload (ms)",
        "",
        "| Workload | Exec P50 / P95 | Hot Commit P50 / P95 / Mean | Dirty `rm` Flush P50 / P95 / Mean | Cold Branch Commit P50 / P95 / Mean |",
        "| :--- | ---: | ---: | ---: | ---: |",
    ]
    for wk, st in l2.items():
        hc, dr, cc = st["hot_commit"], st["dirty_rm_flush"], st["cold_commit"]
        lines.append(
            f"| `{wk}` | {fmt_stats_pair(st['exec'])} | "
            f"{fmt(hc['p50_ms'])} / {fmt(hc['p95_ms'])} / {fmt(hc['mean_ms'])} | "
            f"{fmt(dr['p50_ms'])} / {fmt(dr['p95_ms'])} / {fmt(dr['mean_ms'])} | "
            f"{fmt(cc['p50_ms'])} / {fmt(cc['p95_ms'])} / {fmt(cc['mean_ms'])} |"
        )
    lines.append("")

    # L3
    l3 = data["L3"]
    l3a = l3["L3a_kept_open"]
    l3b = l3["L3b_serial_fork_chain"]
    l3c = l3["L3c_auto_flush"]
    lines += [
        "### L3. Sustained Loop, Pure Fork Decomposition & Auto-Flush (ms)",
        "",
        "| Sub-Suite | Operation | P50 | P95 | P99 | Mean | Notes |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | :--- |",
        f"| `L3a` Kept-Open ({l3a['cycles_total']} cyc) | `volume commit` | {fmt(l3a['commit_ready']['p50_ms'])} | {fmt(l3a['commit_ready']['p95_ms'])} | {fmt(l3a['commit_ready']['p99_ms'])} | {fmt(l3a['commit_ready']['mean_ms'])} | cyc2=`{fmt(l3a['cycle_2_commit_ms'])}`, last=`{fmt(l3a['cycle_last_commit_ms'])}` (`{l3a['drift_ratio']:.2f}×`) |",
        f"| `L3b` Serial Fork ({l3b['cycles_total']} cyc) | `volume commit` | {fmt(l3b['volume_commit']['p50_ms'])} | {fmt(l3b['volume_commit']['p95_ms'])} | {fmt(l3b['volume_commit']['p99_ms'])} | {fmt(l3b['volume_commit']['mean_ms'])} | active mount commit |",
        f"| `L3b` Serial Fork ({l3b['cycles_total']} cyc) | pure `sandbox fork` | {fmt(l3b['pure_fork']['p50_ms'])} | {fmt(l3b['pure_fork']['p95_ms'])} | {fmt(l3b['pure_fork']['p99_ms'])} | {fmt(l3b['pure_fork']['mean_ms'])} | zero-flush `#362` fork |",
        f"| `L3b` Serial Fork ({l3b['cycles_total']} cyc) | `parent rm` | {fmt(l3b['parent_rm']['p50_ms'])} | {fmt(l3b['parent_rm']['p95_ms'])} | {fmt(l3b['parent_rm']['p99_ms'])} | {fmt(l3b['parent_rm']['mean_ms'])} | teardown after fork |",
    ]
    if l3c.get("skipped"):
        lines.append(f"| `L3c` Auto-Flush | `auto_flush` | — | — | — | — | SKIP ({l3c.get('reason')}) |")
    else:
        lines.append(
            f"| `L3c` Auto-Flush ({l3c['write_mib']} MiB) | trigger -> host visible | {fmt(l3c['trigger_to_visible_ms'])} | — | — | — | "
            f"visible=`{l3c['visible_on_host']}`, ok=`{l3c['auto_flush_ok_delta']}`, err=`{l3c['auto_flush_error_delta']}` |"
        )
    lines.append("")

    # L4
    l4 = data["L4"]
    lines += [
        "### L4. O(1) Scaling with History Depth & Branch Count (ms)",
        "",
        "| Axis | Scale | Branch Create P50 / P95 | Sandbox Boot P50 / P95 | Hot Commit P50 / P95 |",
        "| :--- | :--- | ---: | ---: | ---: |",
    ]
    for k, st in l4["history_depth"].items():
        lines.append(
            f"| History Depth | `{k}` | {fmt_stats_pair(st['branch_create'])} | "
            f"{fmt_stats_pair(st['sandbox_create'])} | {fmt_stats_pair(st['commit_ready'])} |"
        )
    for k, st in l4["branch_count"].items():
        lines.append(
            f"| Branch Count | `{k}` | {fmt_stats_pair(st['branch_create'])} | "
            f"{fmt_stats_pair(st['sandbox_create'])} | {fmt_stats_pair(st['commit_ready'])} |"
        )
    lines.append("")

    # L5
    l5 = data["L5"]
    lines += [
        "### L5. Parallel Pure Sandbox Fork Throughput",
        "",
        "| Mode | Workers (K) | Repeats | Median Wall (ms) | Median Throughput (sandboxes/s) | Worker P50 / P95 / P99 (ms) | Worker Max (ms) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for mode_label in ("rw", "ro"):
        for _, st in l5[mode_label].items():
            lines.append(
                f"| `{mode_label}` | {st['k']} | {st['repeats']} | {fmt(st['wall_ms'])} | "
                f"{fmt(st['throughput_ops_s'])} | {fmt_stats_triple(st)} | {fmt(st['max_ms'])} |"
            )
    lines.append("")

    # L6
    l6 = data["L6"]
    lines += [
        "### L6. Concurrent Active-Mount Commits Contention",
        "",
        "| Concurrent (K) | Repeats | Median Wall (ms) | Median Commits/s | Worker P50 / P95 / P99 (ms) | Slowest (ms) | Extra Wait Ratio |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for _, st in l6.items():
        lines.append(
            f"| {st['k']} | {st['repeats']} | {fmt(st['wall_ms'])} | {fmt(st['commits_per_sec'])} | "
            f"{fmt_stats_triple(st)} | {fmt(st['max_ms'])} | {fmt(st['extra_wait_ratio'], '×')} |"
        )
    lines.append("")

    # Semantics
    lines.extend(format_semantics_markdown(data.get("semantics", [])))
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bowl Workspace/Volume Lifecycle Benchmark (L1-L6)")
    p.add_argument("--base-vol", default="", help="Base rootfs volume ID (overrides BENCH_BASE_VOL_ID)")
    p.add_argument("--repo-vol", default="", help="Repo rootfs volume ID (overrides BENCH_REPO_VOL_ID)")
    p.add_argument(
        "--warmup",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_WARMUP", "1")),
        help="Warmup iterations discarded per timed loop (default: 1)",
    )
    p.add_argument(
        "--samples",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_SAMPLES", "7")),
        help="Steady-state sample count for L1 warm paths (default: 7)",
    )
    p.add_argument(
        "--cold-samples",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_COLD_SAMPLES", "5")),
        help="Steady-state sample count for L1 cold cache path (default: 5)",
    )
    p.add_argument(
        "--l2-samples",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_L2_SAMPLES", "5")),
        help="Steady-state sample count per L2 workload path (default: 5)",
    )
    p.add_argument(
        "--cycles",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_CYCLES", "15")),
        help="Total cycle count for L3a kept-open loop (default: 15)",
    )
    p.add_argument(
        "--fork-cycles",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_FORK_CYCLES", "10")),
        help="Total cycle count for L3b serial fork chain (default: 10)",
    )
    p.add_argument(
        "--conc-repeats",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_CONC_REPEATS", "3")),
        help="Repeat count per concurrency level in L5/L6 (default: 3)",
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
                    "admin_addr": cfg.admin_addr,
                    "bowl_commit": cfg.bowl_commit,
                    "block_direct_io": cfg.block_direct_io,
                    "block_flush_threshold_bytes": cfg.block_flush_threshold_bytes,
                    "block_flush_min_interval": cfg.block_flush_min_interval,
                    "pending_delete_grace": cfg.pending_delete_grace,
                    "results_dir": str(cfg.results_dir),
                    "volumes_env": str(cfg.volumes_env),
                    "base_vol_id": cfg.base_vol_id,
                    "repo_vol_id": cfg.repo_vol_id,
                    "warmup": cfg.warmup,
                    "samples": cfg.samples,
                    "cold_samples": cfg.cold_samples,
                    "l2_samples": cfg.l2_samples,
                    "cycles": cfg.cycles,
                    "fork_cycles": cfg.fork_cycles,
                    "conc_repeats": cfg.conc_repeats,
                    "sb_vcpu": cfg.sb_vcpu,
                    "sb_mem_mib": cfg.sb_mem_mib,
                    "conc_vcpu": cfg.conc_vcpu,
                    "conc_mem_mib": cfg.conc_mem_mib,
                },
                indent=2,
            )
        )
        return 0

    if not cfg.base_vol_id or not cfg.repo_vol_id:
        print(
            "error: BENCH_BASE_VOL_ID and BENCH_REPO_VOL_ID are required "
            f"(env or {cfg.volumes_env})",
            file=sys.stderr,
        )
        return 2

    client = BowlClient(cfg.bowl_bin, cfg.bowl_sock)
    health_before = client.health()
    if health_before.get("driver") != "firecracker":
        print(
            f"warning: bowld driver is {health_before.get('driver')!r} (expected 'firecracker')",
            file=sys.stderr,
        )

    m_start = fetch_samples(cfg)
    semantics: list[dict[str, Any]] = []

    t_start = time.perf_counter()
    l1 = run_l1(client, cfg, semantics)
    l2 = run_l2(client, cfg, semantics)
    l3 = run_l3(client, cfg, semantics)
    l4 = run_l4(client, cfg)
    l5 = run_l5(client, cfg)
    l6 = run_l6(client, cfg, semantics)

    # End-of-suite hygiene & PG pool starvation checks
    health_after = client.health()
    m_end = fetch_samples(cfg)
    active_sb = int(health_after.get("active_sandboxes") or 0)
    inflight_blk: int | None = None
    active_sb_metric: int | None = None
    if m_end is not None:
        active_sb_metric = int(round(metric_sum(m_end, "bowl_sandboxes_active")))
        inflight_blk = int(round(metric_sum(m_end, "bowl_vhostblk_inflight")))
    hygiene_ok = (
        active_sb == 0
        and (active_sb_metric is None or active_sb_metric == 0)
        and (inflight_blk is None or inflight_blk == 0)
    )
    semantics.append(
        make_semantic(
            "zero_leak_hygiene",
            hygiene_ok,
            "active_sandboxes == 0 and vhostblk_inflight == 0 after suite",
            f"health_active={active_sb}, metric_active={active_sb_metric}, vhostblk_inflight={inflight_blk}",
            "end-of-suite health + /metrics",
        )
    )

    if m_start is not None and m_end is not None:
        pg_empty_delta = int(
            round(
                metric_sum(m_end, "bowl_pgx_pool_empty_acquire_total")
                - metric_sum(m_start, "bowl_pgx_pool_empty_acquire_total")
            )
        )
        pg_empty_wait_s = max(
            0.0,
            metric_sum(m_end, "bowl_pgx_pool_empty_acquire_wait_seconds_total")
            - metric_sum(m_start, "bowl_pgx_pool_empty_acquire_wait_seconds_total"),
        )
        semantics.append(
            make_semantic(
                "pg_pool_no_starvation",
                pg_empty_wait_s < 5.0,
                "bowl_pgx_pool_empty_acquire_wait_seconds_total delta < 5.0s",
                f"wait_s={pg_empty_wait_s:.3f}s, empty_acquire_delta={pg_empty_delta}",
                "/metrics across lifecycle L1-L6 (pgxpool increments EmptyAcquireCount on lazy conn ramp-up)",
            )
        )
    elif health_before.get("db_pool") and health_after.get("db_pool"):
        pg_empty_delta = int(health_after["db_pool"].get("empty_acquire_count") or 0) - int(
            health_before["db_pool"].get("empty_acquire_count") or 0
        )
        total_c = int(health_after["db_pool"].get("total_conns") or 0)
        max_c = int(health_after["db_pool"].get("max_conns") or 0)
        semantics.append(
            make_semantic(
                "pg_pool_no_starvation",
                max_c == 0 or total_c < max_c,
                "db_pool total_conns < max_conns (no saturation)",
                f"total_conns={total_c}/{max_c}, empty_acquire_delta={pg_empty_delta}",
                "/v1/health across lifecycle L1-L6",
            )
        )

    all_sem_passed = all(s["passed"] for s in semantics)
    results = {
        "suite": "lifecycle",
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "health": health_after,
        "config": {
            "bowl_commit": cfg.bowl_commit,
            "block_direct_io": cfg.block_direct_io,
            "block_flush_threshold_bytes": cfg.block_flush_threshold_bytes,
            "block_flush_min_interval": cfg.block_flush_min_interval,
            "pending_delete_grace": cfg.pending_delete_grace,
            "base_vol_id": cfg.base_vol_id,
            "repo_vol_id": cfg.repo_vol_id,
            "warmup": cfg.warmup,
            "samples": cfg.samples,
            "cold_samples": cfg.cold_samples,
            "l2_samples": cfg.l2_samples,
            "cycles": cfg.cycles,
            "fork_cycles": cfg.fork_cycles,
            "conc_repeats": cfg.conc_repeats,
            "sb_vcpu": cfg.sb_vcpu,
            "sb_mem_mib": cfg.sb_mem_mib,
            "conc_vcpu": cfg.conc_vcpu,
            "conc_mem_mib": cfg.conc_mem_mib,
        },
        "L1": l1,
        "L2": l2,
        "L3": l3,
        "L4": l4,
        "L5": l5,
        "L6": l6,
        "semantics": semantics,
        "all_semantics_passed": all_sem_passed,
        "wall_time_s": round(time.perf_counter() - t_start, 2),
    }

    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    json_path = cfg.results_dir / "lifecycle.json"
    md_path = cfg.results_dir / "lifecycle.md"
    json_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    print(
        f"[lifecycle] done in {results['wall_time_s']}s "
        f"(semantics={'PASS' if all_sem_passed else 'FAIL'}) -> {json_path}, {md_path}",
        flush=True,
    )
    return 0 if all_sem_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
