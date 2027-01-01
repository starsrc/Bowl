# Bowl Sandbox Benchmark Suite (`tests/benchmark/`)

> Language: **English** | [简体中文](./README_ZH.md)

Reproducible Sandbox-only benchmark suite for **Bowl Firecracker Sandboxes** running on pure `env` rootfs images (`NBD + COWDisk`, built via native `Envfile` + `bowl env apply`).

---

## 1. Directory Structure

```text
tests/benchmark/
├── README.md                  # Benchmark architecture, workflow & suite spec (English)
├── README_ZH.md               # Simplified Chinese version
├── run_all.sh                 # Sequential orchestrator -> SUMMARY.md & summary_status.json
├── infra/
│   ├── ssh_bench.sh           # SSH sync / run-remote / pull helper (default: vm3)
│   └── aliyun_bench.sh        # Alibaba Cloud EBM provisioning, sync, pull & audit
├── common/
│   ├── lib.sh                 # Shared helpers (bowld lifecycle, env check, sb_create/exec/rm, dual drop_caches, spec)
│   ├── setup_host.sh          # Host bootstrap (KVM, NBD/TUN/ip_forward, data disk, Go, PG, Firecracker, vmlinux, tools)
│   └── prepare_env.sh         # Builds bowl binaries, local://bowl-agent:v1, and bench:v1 via native Envfile + smoke test
├── pjdfstest/                 # Suite 1: POSIX compliance & duration (Sandbox-only)
├── fio/                       # Suite 2: Throughput, Peak IOPS & QD1 latency (Sandbox-only, 14 workloads)
└── mdtest/                    # Suite 3: Parallel & serial metadata ops/s via OpenMPI (Sandbox-only, 5 workloads)
```

---

## 2. Architecture & Hygiene

1. **Pure `env` Rootfs (`NBD + COWDisk`)**: Sandboxes boot directly from `bench:v1` (`8 vCPU / 16,384 MiB RAM / 64 GiB rootfs` by default) without mounting any Volume.
2. **Native `Envfile` Build (`prepare_env.sh`)**:
   - Packs static `bin/bowl-agent` into `local://bowl-agent:v1` via `bowl layer build`.
   - Builds `local://bench-rootfs:v1` inside Firecracker `BuildExecutor` VM (`ROOTFS <host-matched-oci-image> AS local://bench-rootfs:v1` + `RUN apt-get install ...`).
   - Packs host-built `fio`, `mdtest`, and `pjdfstest` into `local://bench-tools:v1` (`TOOL AS local://bench-tools:v1` + `COPY`), and applies `bench:v1` via `bowl env apply`.
3. **Ordered Dual Page-Cache Dropping**: Before read/mixed phases, `drop_caches_sandbox` flushes and drops Guest page cache first (`sync && echo 3 > /proc/sys/vm/drop_caches`), then flushes and drops Host page cache (`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`).

---

## 3. Execution Workflow

### Self-Hosted SSH Host (`vm3`)

```bash
# 1. Sync repository to remote host (default BENCH_HOST=vm3)
./tests/benchmark/infra/ssh_bench.sh sync

# 2. Bootstrap host runtime & build bench:v1 env (set BENCH_PROXY_PORT=7897 if needed)
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_env.sh"

# 3. Run all 3 suites (or subset via SUITES="pjdfstest fio mdtest")
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 4. Pull JSON & Markdown reports to tests/benchmark/runs/<timestamp>-vm3/
./tests/benchmark/infra/ssh_bench.sh pull
```

---

## 4. Suites

| Suite | Scope | Output |
| :--- | :--- | :--- |
| `pjdfstest` | Full POSIX compliance suite (`prove -rv /opt/bowl/tools/bench/pjdfstest/tests`) inside `/bench/work/pjdfstest` | `pjdfstest.json`, `pjdfstest.md` |
| `fio` | 14 workloads across Groups A/B/C: `O_DIRECT` sequential & random peak throughput/IOPS (`libaio` + `io_uring`), QD1 4K latency (`end_fsync` & `fdatasync=1`), and buffered 1M sequential I/O | `fio.json`, `fio.md` |
| `mdtest` | 5 OpenMPI workloads (serial flat `np=1`, parallel per-rank `np=8`, shared dir contention `np=8`, hierarchical tree `np=8`, durable 4 KiB sync `-y` `np=8`) | `mdtest.json`, `mdtest.md` |
