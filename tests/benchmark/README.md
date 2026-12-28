# Bowl Filesystem & Storage Benchmark Suite (`tests/benchmark/`)

> Language: **English** | [简体中文](./README_ZH.md)

Reproducible 7-suite benchmark comparing **Bowl Sandbox (`volume` mounted as Firecracker `vhost-user-blk` ext4 rootfs)** against **Raw Disk (Host `ext4` on the exact same disk)**, plus Bowl-native workspace lifecycle (`L1`–`L6`), zero-copy physical storage efficiency (`S0`–`S4`), and Meta's [`facebookresearch/prism`](https://github.com/facebookresearch/prism) AI-research & coding-agent POSIX workflow suite (`prism`).

---

## 1. Directory Structure

```text
tests/benchmark/
├── README.md                  # Benchmark environment spec, runbook & captured results
├── README_ZH.md               # Simplified Chinese version of this document
├── run_all.sh                 # Top-level sequential orchestrator -> SUMMARY.md (+ OBS_REPORT.md)
├── infra/
│   ├── ssh_bench.sh           # SSH runner for self-hosted Linux hosts (default: vm3)
│   └── aliyun_bench.sh        # Zero-leak Alibaba Cloud EBM + ESSD provisioning, sync, pull & audit
├── common/
│   ├── lib.sh                 # Shared helpers (bowld, dual drop_caches, sandbox wrappers, obs hooks)
│   ├── bowl_client.py         # Shared HTTP/CLI client, Prometheus parser & semantics[] helpers
│   ├── bowl-init.sh           # Guest PID 1 init (/dev/fd symlinks, tmpfs /tmp & /dev/shm, lo up, bowl-agent)
│   ├── metrics_diff.py        # Per-suite Prometheus metrics delta collector & reporter
│   ├── analyze_obs.py         # Cross-suite observability & invariant synthesizer -> OBS_REPORT.md
│   ├── setup_host.sh          # Host bootstrap (ext4 disk, Go, PG, Firecracker, Linux 6.18.65 vmlinux, tools, PRISM)
│   └── prepare_volumes.sh     # Pre-bakes bench-base (W-Clean) & bench-repo (W-Repo) volumes
├── pjdfstest/                 # Suite 1: POSIX compliance & duration (Sandbox vs Raw Disk)
├── fio/                       # Suite 2: Throughput, Peak IOPS & QD1 latency (Sandbox vs Raw Disk)
├── mdtest/                    # Suite 3: Parallel & serial metadata ops/s (Sandbox vs Raw Disk)
├── juicefs-bench/             # Suite 4: Big/small file & stat synthesis (Sandbox vs Raw Disk)
├── lifecycle/                 # Suite 5: Bowl workspace/volume lifecycle (L1-L6 + 13 semantics[])
├── storage/                   # Suite 6: Bowl zero-copy & CoW physical storage efficiency (S0-S4 + 5 semantics[])
└── prism/                     # Suite 7: Meta PRISM AI-research & coding-agent POSIX workflows (Sandbox-only, 35 cases)
```

---

## 2. Test Machine & Storage Specification (`vm3`)

Latest full-suite capture on self-hosted host **`vm3` (`vm-worker-11`)** (collected `2026-12-28T08:32:27Z`, summary generated `2026-12-28T10:01:41Z`):

> **Nested KVM Note**: `vm3` (`vm-worker-11`) is a KVM virtual machine exposing nested `/dev/kvm` (`crw-rw-rw- root kvm`) backed by a virtio-blk disk (`/dev/vda1`). Because Firecracker boots MicroVMs inside nested KVM on this host, absolute VM boot times and single-stream QD1 VM-exit latencies are higher than on bare metal, while Sandbox vs. Raw Disk comparisons still execute on the exact same disk and CPU budget.

| Parameter | Captured Value (`2026-12-28`, `vm3`) |
| :--- | :--- |
| **Host / Provider / Region** | Self-Hosted (`vm3` / `vm-worker-11`) / `local` |
| **Instance Type / KVM** | `kvm` (nested KVM, `/dev/kvm` `crw-rw-rw- root kvm`) |
| **CPU / NUMA / Governor** | `INTEL(R) XEON(R) GOLD 6530`, `120` vCPUs, `2` NUMA nodes, governor `n/a` |
| **Host Memory** | `905.48 GiB` RAM |
| **Host OS / Kernel / Arch** | `Debian GNU/Linux 13 (trixie)` / `6.12.122+deb13-cloud-amd64` / `x86_64` |
| **Data Disk & Mount** | `/dev/vda1` (`1,768.37 GiB`), `ext4` (`rw,relatime,discard,errors=remount-ro` at `/mnt/bench-data`) |
| **Block Queue** | `scheduler=[none]`, `nr_requests=256`, `read_ahead_kb=128`, `lbs/pbs=512`, `rotational=1` |
| **Sandbox vs Raw Disk Parity** | Bowl Sandbox **`8 vCPU / 16,384 MiB RAM`** (`64 GiB` volume, `vhost-user-blk` queues=`1`, qsize=`256`) vs Raw Disk pinned via **`taskset -c 0-7`** (`bowld` pinned to NUMA node `0`) |
| **Hypervisor / Guest Kernel** | `Firecracker v1.11.0` / `Linux 6.18.65+` (uncompressed `vmlinux`, built-in `virtio_mmio/blk/vsock`, `ext4`+ACL, `io_uring`, `aio`, `sysvipc`) |
| **Base Rootfs Image** | `docker.io/library/debian:13-slim` (`W-Repo` logical size `1,724.95 MiB`, pre-baked with tools + `prism-venv` CPU PyTorch) |
| **Bowl / Go / PostgreSQL** | Bowl commit `b4bdc73` (`--driver firecracker --disable-egress --observability-admin-addr 127.0.0.1:9090 --log-format json`; production defaults `block_flush_threshold_bytes=64 MiB`, `block_flush_min_interval=10s`, `pending_delete_grace=30s`; `fio` enables `--volume-block-direct-io`) / `go1.26.5 linux/amd64` / PostgreSQL `17.12 (Debian 17.12-0+deb13u1)` |
| **Benchmark Tool Versions** | `pjdfstest@85a8aea9e685`, `fio-3.38`, `ior-4.0.0` (`mdtest`), `juicefs 1.2.1+2024-08-30.cd871d1`, `prism 0.1.0` (`torch 2.16.0+cpu`, `numpy 2.5.5`) |

---

## 3. Fairness & Hygiene Protocol

1. **Same Physical Disk, Disjoint Paths, Sequential Execution**: Raw Disk runs under `/mnt/bench-data/raw-work` and Bowl stores `objects/` + `blocks/` under `/mnt/bench-data/bowl-data`. All arms run strictly sequentially with full cleanup between suites.
2. **Pre-Baked Base Volumes (`prepare_volumes.sh`)**: `bench-base` (`W-Clean`) pre-installs `bowl-agent`, all 4 classic filesystem tools, and `/opt/bench/prism-venv` (`prism 0.1.0` + CPU PyTorch) at exact version parity with the Host; `bench-repo` (`W-Repo`, `1,724.95 MiB` logical) adds a deterministic `/workspace` (`10,000` `.py` files `~60 MiB` + `64 MiB` `/workspace/big.bin`). Zero download/compile time enters measurements.
3. **Ordered Dual Page-Cache Dropping & Strict Direct I/O**: Raw Disk drops Host cache (`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`). Bowl Sandbox drops **Guest cache FIRST** (`bowl sandbox exec ...`), then **Host cache SECOND**, ensuring Guest `sync` never re-warms Host page cache. The `fio` suite additionally runs `bowld` with `--volume-block-direct-io` (`BOWL_VOLUME_BLOCK_DIRECT_IO=true`) so host ephemeral `*.delta` I/O bypasses Host page cache for apples-to-apples physical disk parity.
4. **True Physical Disk Accounting (`storage/run.py`)**: Uses `sync` + PG `CHECKPOINT;` + `du -B1 -s` (`st_blocks * 512`, never apparent `du -sb`), separating **Data** (`objects/` + `blocks/branch-deltas/`) from **Metadata** (`pg_database_size()`) and **Cache** (`blocks/image-cache/`, bounded LRU), with inter-phase `pending_object_deletes` grace draining.
5. **Production Defaults & Built-In `semantics[]` Assertions**: All suites run with production defaults (`auto_flush=64 MiB / 10s`, `pending_delete_grace=30s`) enabled. `lifecycle` (13 invariants), `storage` (5 invariants), and `prism` (8 POSIX properties) enforce strict machine-checked correctness invariants alongside latency and throughput measurements.

---

## 4. Execution Workflows

### Self-Hosted SSH Host (`vm3`)

```bash
# 1. Sync repository to remote host (default BENCH_HOST=vm3)
./tests/benchmark/infra/ssh_bench.sh sync

# 2. Bootstrap host environment & pre-bake base volumes (set BENCH_PROXY_PORT=7897 if needed)
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"

# 3. Run full benchmark suite (or subset via SUITES="fio mdtest")
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 4. Pull raw JSON + Markdown reports back to ignored tests/benchmark/runs/<timestamp>-vm3/
./tests/benchmark/infra/ssh_bench.sh pull
```

### Zero-Leak Alibaba Cloud EBM Workflow

```bash
./tests/benchmark/infra/aliyun_bench.sh preflight
./tests/benchmark/infra/aliyun_bench.sh up
./tests/benchmark/infra/aliyun_bench.sh sync
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/run_all.sh"
./tests/benchmark/infra/aliyun_bench.sh pull
./tests/benchmark/infra/aliyun_bench.sh down
./tests/benchmark/infra/aliyun_bench.sh audit
```

---

## 5. Captured Benchmark Results (`2026-12-28`, `vm3` / `vm-worker-11`, Bowl `b4bdc73`, `Linux 6.18.65`)

### Suite Execution Overview

| Suite | Status | Duration (s) |
| :--- | :--- | ---: |
| `pjdfstest` | PASS | 517 |
| `fio` | PASS | 1,638 |
| `mdtest` | PASS | 170 |
| `juicefs-bench` | PASS | 39 |
| `lifecycle` | PASS | 986 |
| `storage` | PASS | 687 |
| `prism` | PASS | 1,298 |

---

### Suite 1: POSIX Compliance (`pjdfstest`)

| Metric | Raw Disk (ext4) | Bowl Sandbox (rootfs) | Ratio / Delta |
| :--- | ---: | ---: | ---: |
| Total Scripts | 238 | 238 | +0 |
| Assertions Passed | **8,799** | **8,799** | +0 |
| Assertions Failed | **0** | **0** | +0 |
| Assertions Skipped | **0** | **0** | +0 |
| Bowl-Only Regressions | — | **0** | `sandbox_fail - raw_fail` |
| Total Duration (s) | 252.29 | 256.37 | **1.02×** |

- **Takeaway**: **100% POSIX compliance parity** across all 17 test groups (`chflags`, `chmod`, `chown`, `ftruncate`, `granular`, `link`, `mkdir`, `mkfifo`, `mknod`, `open`, `posix_fallocate`, `rename`, `rmdir`, `symlink`, `truncate`, `unlink`, `utimensat`) with **0 failures, 0 skips, and 0 regressions**, at virtually identical wall time (`1.02×`) to Raw Disk.

---

### Suite 2: Filesystem Performance Ceiling (`fio`)

> **Cache & Durability Note**: Raw Disk `O_DIRECT` hits the host block device directly. For fair physical-disk parity, the `fio` suite starts `bowld` with `--volume-block-direct-io` (`BOWL_VOLUME_BLOCK_DIRECT_IO=true`, production default `false`) so `CoWDevice` ephemeral `*.delta` bypasses Host page cache via `O_DIRECT` and flushes on `VIRTIO_BLK_T_FLUSH` (`end_fsync=1` / `fdatasync=1`), while keeping production default background `auto_flush` (`64 MiB / 10s`) enabled. Sequential throughput jobs run single-pass without `--time_based=1` to eliminate wrap-around cache hits and in-RAM overwrite coalescing; QD1 write jobs overwrite pre-written 1 GiB files (`--overwrite=1`) to isolate pure block overwrite + `fdatasync` latency from ext4 unwritten-extent journaling. Committed Layer read jobs run on a freshly booted `--ro` sandbox directly against `SharedImage` (`image-cache/*.meta` + `objectstore/*.data`). All read/mixed jobs drop **both** Guest and Host page caches prior to execution.

#### Throughput & Peak IOPS

| Workload | Raw MiB/s | Sandbox MiB/s | Sandbox/Raw | Raw IOPS | Sandbox IOPS | Sandbox/Raw | Raw P99 (µs) | Sandbox P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Seq Write 1M (`O_DIRECT`, QD32×8, 32 GiB 1-pass, `end_fsync`) | 2,607.26 | 563.20 | 21.6% | 2,607.3 | 563.2 | 21.6% | 166,723.6 | 2,902,458.4 |
| Seq Read 1M (`O_DIRECT`, QD32×8, 32 GiB 1-pass, cold) | 6,352.85 | 298.44 | 4.7% | 6,352.8 | 298.4 | 4.7% | 49,545.2 | 522,190.8 |
| Seq Write 128K (`O_DIRECT`, QD32×8, 32 GiB 1-pass, `end_fsync`) | 2,600.63 | 159.88 | 6.1% | 20,805.1 | 1,279.0 | 6.1% | 31,326.2 | 633,339.9 |
| Seq Read 128K (`O_DIRECT`, QD32×8, 32 GiB 1-pass, cold) | 6,291.86 | 221.86 | 3.5% | 50,334.9 | 1,774.9 | 3.5% | 10,027.0 | 198,180.9 |
| Rand Write 4K Peak (`O_DIRECT`, QD64×8, `end_fsync`) | 843.09 | 154.61 | 18.3% | 215,812.1 | 39,559.6 | 18.3% | 5,275.6 | 81,264.6 |
| Rand Read 4K Peak (`O_DIRECT`, QD64×8, cold) | 982.41 | 194.85 | 19.8% | 251,476.4 | **49,860.0** | 19.8% | 3,784.7 | 23,724.0 |
| Rand RW 4K 70/30 (`O_DIRECT`, QD64×8, `end_fsync`) | 901.61 | 5.36 | 0.6% | 230,792.2 | 1,369.7 | 0.6% | 5,341.2 | 50,593.8 |
| Rand Read 4K Peak `io_uring` (`O_DIRECT`, QD64×8) | 984.27 | 179.36 | 18.2% | 251,953.0 | **45,896.1** | 18.2% | 3,751.9 | 22,675.5 |
| Seq Write 1M Buffered 32 GiB (`psync`, 8j, 1-pass, `end_fsync`) | 2,148.58 | **1,297.38** | **60.4%** | 2,148.6 | **1,297.4** | **60.4%** | 1,028.1 | 35,913.7 |
| Seq Read 1M Buffered 32 GiB (`psync`, 8j, 1-pass, cold) | 5,757.86 | **5,205.40** | **90.4%** | 5,757.9 | **5,205.4** | **90.4%** | 2,637.8 | 34,865.2 |
| Committed Layer Seq Read 1M (`O_DIRECT`, QD32×8, 8 GiB 1-pass, cold) | 6,282.21 | **2,094.07** | **33.3%** | 6,282.2 | **2,094.1** | **33.3%** | 58,458.1 | 254,804.0 |
| Committed Layer Rand Read 4K Peak (`O_DIRECT`, QD64×8, cold) | 883.85 | 162.42 | 18.4% | 226,233.0 | **41,545.1** | 18.4% | 4,685.8 | 25,821.2 |

#### Single-Stream QD1 4K Latency (`iodepth=1, numjobs=1`)

| Workload | Raw IOPS | Sandbox IOPS | Raw Mean (µs) | Sandbox Mean (µs) | Overhead | Raw P50 / P95 / P99 (µs) | Sandbox P50 / P95 / P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rand Read 4K (`O_DIRECT`, QD1×1, cold) | 8,057.2 | 1,745.5 | 117.68 | 510.90 | 4.34× | 115.2 / 132.1 / 142.3 | 536.6 / 593.9 / 626.7 |
| Rand Read 4K `io_uring` (`O_DIRECT`, QD1×1) | 8,752.0 | 1,915.9 | 109.49 | **460.19** | 4.20× | 106.0 / 125.4 / 130.6 | 419.8 / 577.5 / 610.3 |
| Rand Write 4K (`O_DIRECT`, QD1×1, prealloc, `end_fsync`) | 39,059.2 | 5,048.1 | 22.26 | 177.62 | 7.98× | 22.4 / 23.4 / 28.3 | 171.0 / 212.0 / 284.7 |
| Rand Write 4K Durable (`O_DIRECT`, QD1×1, prealloc, `fdatasync=1`) | 18,476.8 | 4,511.3 | 73.70 | 376.55 | 5.11× | 51.5 / 56.6 / 92.7 (sync) | 152.6 / 350.2 / 481.3 (sync) |

- **Takeaways**:
  - Direct reads from the immutable **Committed Layer** (`SharedImage`) reach **`2,094.07 MiB/s`** (`33.3%` of Raw Disk) on cold 1M `O_DIRECT` reads and **`41.5k IOPS`** on 4K random reads. Buffered 1M 32 GiB single-pass workloads reach **`1,297.38 MiB/s`** write (`60.4%`) and **`5,205.40 MiB/s`** read (`90.4%`).
  - QD1 4K cold read latency improved to **`460.19 µs`** (`io_uring`) / **`510.90 µs`** (`libaio`) on `Linux 6.18.65`, while 4K random peak reads hit **`49.9k IOPS`** (`45.9k IOPS` `io_uring`).
  - Because `fio` runs with production default background `auto_flush` (`64 MiB / 10s`) enabled alongside `--volume-block-direct-io`, sustained multi-GiB write/mixed phases (`Seq Write/Read 128K`, `Rand RW 4K 70/30`, and `Rand Write 4K Peak`) experience periodic background snapshot flush contention on the active mount.

---

### Suite 3: Parallel & Serial Metadata (`mdtest` / OpenMPI)

> Values show `SUMMARY rate` **mean ops/sec** across 3 iterations (higher is better). OpenMPI is pinned to loopback + shared memory (`--mca btl self,sm,tcp` / `self,vader,tcp`, loopback `lo`).

#### Flat Dir Empty Files (`np=1, -n 20000 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 32,597.4 | 521.3 | 18,388.5 | 2,622.2 | 56.4% |
| Directory stat | 578,593.4 | 36,968.0 | **780,972.8** | 182,981.5 | **135.0%** |
| Directory rename | 55,181.1 | 492.0 | **95,299.0** | 16,736.5 | **172.7%** |
| Directory removal | 83,684.6 | 2,533.1 | **144,128.8** | 30,857.7 | **172.2%** |
| File creation | 78,901.2 | 2,606.3 | 30,813.5 | 45,536.6 | 39.1% |
| File stat | 583,891.8 | 15,568.7 | **792,010.8** | 163,690.5 | **135.6%** |
| File read | 351,960.6 | 2,878.5 | **561,899.1** | 109,219.2 | **159.6%** |
| File removal | 151,632.6 | 3,333.7 | **251,486.4** | 50,414.9 | **165.9%** |
| Tree creation | 29,650.4 | 12,835.5 | **60,490.0** | 46,982.1 | **204.0%** |
| Tree removal | 69.4 | 5.6 | **90.0** | 25.0 | **129.6%** |

#### Flat Dir Per-Rank Empty Files (`np=8, -n 10000 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 51,318.3 | 4,705.1 | 32,570.0 | 18,657.5 | 63.5% |
| Directory stat | 2,214,693.1 | 202,942.8 | **5,593,818.5** | 390,090.1 | **252.6%** |
| Directory rename | 193,404.6 | 19,973.7 | **530,077.7** | 46,307.7 | **274.1%** |
| Directory removal | 184,779.1 | 9,167.2 | **787,738.5** | 16,947.2 | **426.3%** |
| File creation | 184,218.9 | 46,243.8 | 17,369.0 | 7,821.8 | 9.4% |
| File stat | 2,837,924.1 | 164,852.2 | **5,942,008.8** | 106,390.0 | **209.4%** |
| File read | 1,628,615.2 | 5,476.4 | **4,158,295.2** | 47,243.4 | **255.3%** |
| File removal | 376,742.6 | 8,424.8 | **1,455,901.2** | 40,752.2 | **386.4%** |
| Tree creation | 1,291.2 | 1,222.0 | **2,957.1** | 2,221.8 | **229.0%** |
| Tree removal | 9.8 | 0.4 | **19.4** | 0.3 | **198.1%** |

#### Flat Shared Dir Contention (`np=8, -n 4000`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 22,872.9 | 457.9 | 17,930.4 | 8,887.4 | 78.4% |
| Directory stat | 2,968,294.6 | 64,803.4 | **5,651,478.1** | 1,100,796.5 | **190.4%** |
| Directory rename | 37,109.9 | 925.3 | **84,820.5** | 904.2 | **228.6%** |
| Directory removal | 45,094.2 | 1,126.6 | **128,031.6** | 1,282.1 | **283.9%** |
| File creation | 53,797.6 | 2,649.1 | 18,303.2 | 20,412.4 | 34.0% |
| File stat | 2,982,716.8 | 39,081.5 | **6,280,999.5** | 174,926.3 | **210.6%** |
| File read | 1,664,824.1 | 17,888.2 | **4,383,886.6** | 100,493.3 | **263.3%** |
| File removal | 107,920.4 | 3,909.2 | **315,804.4** | 34,546.3 | **292.6%** |
| Tree creation | 19,185.4 | 10,332.4 | **48,376.1** | 38,436.7 | **252.2%** |
| Tree removal | 30.6 | 0.8 | **55.9** | 3.7 | **182.4%** |

#### Hierarchical Tree (`np=8, -z 3 -b 4 -I 50 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 60,102.1 | 4,535.4 | 18,692.1 | 6,586.4 | 31.1% |
| Directory stat | 1,407,943.7 | 269,621.1 | **4,461,993.4** | 116,587.6 | **316.9%** |
| Directory rename | 183,372.9 | 5,439.8 | **821,942.3** | 3,531.8 | **448.2%** |
| Directory removal | 256,325.2 | 8,855.5 | **853,398.8** | 11,766.2 | **332.9%** |
| File creation | 192,327.5 | 8,598.1 | 25,920.2 | 8,627.9 | 13.5% |
| File stat | 1,721,164.1 | 121,367.4 | **4,571,400.4** | 36,721.4 | **265.6%** |
| File read | 1,096,096.4 | 92,631.6 | **3,463,975.8** | 23,519.5 | **316.0%** |
| File removal | 464,212.5 | 8,733.4 | **1,608,172.5** | 15,273.9 | **346.4%** |
| Tree creation | 18,050.7 | 6,742.0 | **28,087.4** | 23,147.9 | **155.6%** |
| Tree removal | 1,967.6 | 9.5 | **2,680.4** | 31.2 | **136.2%** |

#### Small 4 KiB Sync Files (`np=8, -F -n 4000 -w 4096 -e 4096 -y -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| File creation | 7,015.1 | 1,022.3 | **9,228.4** | 1,221.5 | **131.5%** |
| File stat | 2,429,677.4 | 818,209.9 | **5,518,870.2** | 105,322.6 | **227.1%** |
| File read | 674,073.7 | 29,613.3 | **1,815,116.5** | 44,426.5 | **269.3%** |
| File removal | 253,302.8 | 691.6 | **783,784.0** | 21,129.2 | **309.4%** |
| Tree creation | 1,880.9 | 711.8 | **1,952.6** | 2,535.8 | **103.8%** |
| Tree removal | 53.6 | 1.6 | **84.8** | 19.2 | **158.3%** |

- **Takeaways**:
  - Guest ext4 (with `FeatureCompatDirIndex` HTree enabled in synthesized superblocks on `Linux 6.18.65`) reaches **`5.5M–6.28M stat/s`**, **`3.46M–4.38M file read/s`**, and **`1.46M–1.61M unlink/s`** at `np=8` (`1.90×–4.48×` Raw Disk).
  - Durable 4 KiB sync small-file creation (`-y`, `np=8`) achieves **`9,228.4 ops/s`** (**`131.5%`** of Raw Disk).
  - High-concurrency empty-file creation bursts (`File creation` in per-rank flat `np=8` at `9.4%` and hierarchical tree `np=8` at `13.5%`, `Directory creation` at `31.1–78.4%`) remain bounded by heavy inode/block allocation traffic over single-queue `vhost-user-blk`.

---

### Suite 4: Synthesized Big/Small File & Stat Suite (`juicefs bench`)

> **Symmetric Warm-VFS Benchmark Note**: Both Raw Disk and Bowl Sandbox run with `SKIP_DROP_CACHES=true` (and Bowl's production default buffered ephemeral `*.delta`, `BOWL_VOLUME_BLOCK_DIRECT_IO=false`) as a symmetric warm-VFS application-level throughput reference. `juicefs bench` writes without `fsync()` and its built-in `drop_caches` omits a preceding `sync` and cannot drop Host caches from inside a Guest VM, which otherwise causes asymmetric dirty-page retention. For strict cold physical-disk I/O and durable small-file `fsync` (`-y`) comparisons, refer to the `fio` and `mdtest` suites.

#### Single-Thread (`-p 1`) vs 8-Thread (`-p 8`) (`--block-size 1M --big-file-size 1G --small-file-size 128K --small-file-count 1000`, `SKIP_DROP_CACHES=true`)

| Concurrency | Item | Raw Value | Raw Cost | Sandbox Value | Sandbox Cost | Sandbox / Raw |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `-p 1` | Write big file | 1,748.42 MiB/s | 0.59 s/file | 197.78 MiB/s | 5.18 s/file | 11.3% |
| `-p 1` | Read big file | 7,049.12 MiB/s | 0.15 s/file | 4,342.92 MiB/s | 0.24 s/file | **61.6%** |
| `-p 1` | Write small file | 1,654.30 files/s | 0.60 ms/file | 738.20 files/s | 1.35 ms/file | 44.6% |
| `-p 1` | Read small file | 10,436.60 files/s | 0.10 ms/file | 6,401.50 files/s | 0.16 ms/file | **61.3%** |
| `-p 1` | Stat file | 91,398.10 files/s | 0.01 ms/file | 54,466.20 files/s | 0.02 ms/file | **59.6%** |
| `-p 8` | Write big file | 9,194.41 MiB/s | 0.89 s/file | 1,030.62 MiB/s | 7.95 s/file | 11.2% |
| `-p 8` | Read big file | 31,432.26 MiB/s | 0.26 s/file | **31,545.66 MiB/s** | 0.26 s/file | **100.4%** |
| `-p 8` | Write small file | 9,253.30 files/s | 0.86 ms/file | 5,435.00 files/s | 1.47 ms/file | **58.7%** |
| `-p 8` | Read small file | 53,073.70 files/s | 0.15 ms/file | **50,918.40 files/s** | 0.16 ms/file | **95.9%** |
| `-p 8` | Stat file | 479,385.50 files/s | 0.02 ms/file | **453,141.70 files/s** | 0.02 ms/file | **94.5%** |

- **Takeaways**: Under symmetric warm-VFS execution on `Linux 6.18.65`, Sandbox `-p 8` reads and `stat` reach near-100% parity with Raw Disk (**`31,545.66 MiB/s`** / `100.4%` big-file read, **`50,918.4 files/s`** / `95.9%` small-file read, **`453,141.7 files/s`** / `94.5%` stat), small-file writes reach `58.7%`, and big-file buffered writes reach `1,030.62 MiB/s` (`11.2%`) over single-queue `vhost-user-blk`.

---

### Suite 5: Bowl Workspace / Volume Lifecycle (`lifecycle/run.py`)

Single-sandbox latency spec: `8 vCPU / 16,384 MiB RAM` (`warmup=1` discarded, `samples=7`, `cold_samples=5`, `l2_samples=5`, `cycles=15`, `fork_cycles=10`). Concurrent fan-out spec (`L5`/`L6`): `2 vCPU / 512 MiB RAM` (`conc_repeats=3`, `L6 K=1` `5` repeats; P95/P99 suppressed when `n < 5`). Runtime modes: `block_direct_io=false`, `auto_flush=64 MiB / 10s`, `pending_delete_grace=30s`.

#### L1. Volume Create & `#362` Mount Paths (ms)

- `volume create --kind rootfs --pull-policy never` (`docker.io/library/debian:13-slim`, `n=5`): **P50 `178.94 ms`**, P95 `185.89 ms`, P99 `186.23 ms`, Mean `176.28 ms`.

| Mount Path | Branch Create P50 / P95 | Boot P50 / P95 / P99 (Mean) | Exec `true` P50 / P95 | Clean `rm` P50 / P95 |
| :--- | ---: | ---: | ---: | ---: |
| `cached_lower_rw` | 14.32 / 15.33 | 4,320.97 / 4,367.65 / 4,381.88 (4,302.94) | 21.54 / 32.74 | 450.26 / 826.86 |
| `pinned_commit_ro` | — | 4,320.14 / 4,352.98 / 4,356.56 (4,305.27) | 21.80 / 22.17 | **203.31** / 216.83 |
| `transient_upper_rw` | — | 4,643.16 / 4,701.90 / 4,707.98 (4,522.10) | 21.10 / 23.73 | 468.05 / 513.81 |
| `cold_image_cache_ro` | — | 4,484.17 / 4,546.14 / 4,550.81 (4,479.06) | 22.49 / 23.53 | **205.84** / 207.04 |

#### L2. Persistence & Commit Paths by Workload (ms)

| Workload | Exec P50 / P95 | Hot Commit P50 / P95 / Mean | Dirty `rm` Flush P50 / P95 / Mean | Cold Branch Commit P50 / P95 / Mean |
| :--- | ---: | ---: | ---: | ---: |
| `agent_small` | 173.19 / 237.00 | **874.31** / 962.20 / 869.19 | 640.30 / 709.88 / 637.38 | 679.23 / 717.10 / 688.41 |
| `subfile_patch` | 255.50 / 271.48 | **906.31** / 948.58 / 905.19 | 498.74 / 555.35 / 497.08 | 666.05 / 698.61 / 630.31 |
| `agent_medium` | 268.21 / 272.60 | **1,622.37** / 1,743.70 / 1,650.22 | 1,246.71 / 1,293.06 / 1,259.88 | **557.18** / 599.00 / 561.27 |

#### L3. Sustained Loop, Pure Fork Decomposition & Auto-Flush (ms)

| Sub-Suite | Operation | P50 | P95 | P99 | Mean | Notes |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `L3a` Kept-Open (15 cyc) | `volume commit` | **896.49** | 1,004.51 | 1,051.16 | 899.36 | cyc2=`899.48`, last=`953.36` (`1.06×`) |
| `L3b` Serial Fork (10 cyc) | `volume commit` | 932.42 | 1,055.54 | 1,080.68 | 946.28 | active mount commit |
| `L3b` Serial Fork (10 cyc) | pure `sandbox fork` | 4,437.77 | 4,641.01 | 4,656.90 | 4,476.06 | zero-flush `#362` fork |
| `L3b` Serial Fork (10 cyc) | `parent rm` | 361.10 | 377.93 | 382.02 | 354.60 | teardown after fork |
| `L3c` Auto-Flush (80 MiB) | trigger -> host visible | **531.30** | — | — | — | visible=`True`, ok=`1`, err=`0` |

#### L4. O(1) Scaling with History Depth (`D`) & Branch Count (`B`) (ms)

| Axis | Scale | Branch Create P50 / P95 | Sandbox Boot P50 / P95 | Hot Commit P50 / P95 |
| :--- | :--- | ---: | ---: | ---: |
| History Depth | `D=1` | 14.28 / 14.90 | 4,237.36 / 4,276.41 | 953.41 / 972.40 |
| History Depth | `D=25` | 14.69 / 16.08 | 4,233.86 / 4,321.74 | 934.27 / 963.42 |
| History Depth | `D=50` | 15.01 / 15.03 | 4,255.33 / 4,385.37 | 942.57 / 1,007.72 |
| Branch Count | `B=1` | 14.85 / 15.31 | 4,287.16 / 4,403.32 | 1,087.65 / 1,186.23 |
| Branch Count | `B=50` | 14.36 / 15.66 | 4,282.54 / 4,355.13 | 1,103.82 / 1,150.17 |
| Branch Count | `B=200` | 15.07 / 16.29 | 4,308.99 / 4,353.83 | 1,128.74 / 1,220.01 |

#### L5 & L6. Parallel Pure Fork Throughput & Concurrent Active-Mount Commits

| Suite | Mode / Concurrency | Repeats | Median Wall (ms) | Median Throughput | Worker P50 / P95 / P99 (ms) | Max / Extra Wait |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L5` Fork Fan-Out | `rw`, `K=1` | 3 | 2,688.32 | 0.37 sandboxes/s | 2,687.73 / — / — | 2,724.73 ms |
| `L5` Fork Fan-Out | `rw`, `K=4` | 3 | 2,626.17 | 1.52 sandboxes/s | 2,565.87 / 2,625.42 / 2,626.18 | 2,626.36 ms |
| `L5` Fork Fan-Out | `rw`, `K=8` | 3 | 2,698.13 | 2.97 sandboxes/s | 2,620.90 / 2,701.27 / 2,725.62 | 2,732.52 ms |
| `L5` Fork Fan-Out | `rw`, `K=16` | 3 | 2,816.44 | **5.68 sandboxes/s** | 2,679.96 / 2,804.41 / 2,834.40 | 2,856.46 ms |
| `L5` Fork Fan-Out | `ro`, `K=1` | 3 | 2,591.21 | 0.39 sandboxes/s | 2,590.69 / — / — | 2,650.31 ms |
| `L5` Fork Fan-Out | `ro`, `K=4` | 3 | 2,568.60 | 1.56 sandboxes/s | 2,494.77 / 2,588.90 / 2,610.69 | 2,616.14 ms |
| `L5` Fork Fan-Out | `ro`, `K=8` | 3 | 2,665.75 | 3.00 sandboxes/s | 2,595.14 / 2,660.44 / 2,673.47 | 2,676.80 ms |
| `L5` Fork Fan-Out | `ro`, `K=16` | 3 | 2,811.23 | **5.69 sandboxes/s** | 2,681.55 / 2,790.60 / 2,806.28 | 2,808.84 ms |
| `L6` Concurrent Commits | `K=1` | 5 | 1,067.98 | 0.94 commits/s | 1,067.34 / 1,127.78 / 1,138.14 | 0.07× extra |
| `L6` Concurrent Commits | `K=2` | 3 | 1,259.25 | 1.59 commits/s | 1,206.15 / 1,354.89 / 1,380.63 | 0.30× extra |
| `L6` Concurrent Commits | `K=4` | 3 | 1,656.40 | 2.41 commits/s | 1,400.12 / 1,658.64 / 1,662.83 | 0.56× extra |
| `L6` Concurrent Commits | `K=8` | 3 | 2,164.55 | **3.70 commits/s** | 1,830.76 / 2,158.86 / 2,180.25 | 1.05× extra |

- **Built-In `semantics[]` Verification (`13 / 13` PASS)**: `ro_zero_shutdown_flush` (`delta=0`), `host_fs_sees_upper` (SHA-256 match), `pinned_commit_immutable` (`fs_rc=3`, guest `ABSENT`), `transient_upper_visible` (survives `rm -> reboot`), `commit_sha256_verified` (`subfile_patch` SHA-256 match), `cold_commit_clears_upper` (`18/18`), `incremental_ext4_replay_active` (`incremental=36, full_fallback=0`), `l3a_no_drift` (`1.06×`), `pure_fork_no_flush` (`flush_delta=0`), `l3c_auto_flush_visible` (`531.3 ms`, `ok=1, err=0`), `l6_concurrent_commits_unique`, `zero_leak_hygiene` (`active_sb=0, inflight=0`), `pg_pool_no_starvation` (`wait_s=0.169s`).
- **Takeaways**:
  - **2.0× faster volume creation & 2.6× faster medium commits**: `volume create` drops to **`178.94 ms`** P50 and `agent_medium` hot commit drops to **`1,622.37 ms`** P50 with `#360` incremental ext4 replay (`36/36` incremental, `0` full fallbacks).
  - **Strict O(1) scaling**: Branch creation (`~14.3–15.1 ms`), warm boot (`~4.23–4.31 s` on nested KVM + `Linux 6.18.65`), `exec true` (`~21.1–22.5 ms`), and hot commits (`934–953 ms` across `D=1..50`, `1,088–1,129 ms` across `B=1..200`) show zero scaling drift.
  - **Near-linear fan-out & fast auto-flush**: Parallel pure `sandbox fork` scales **`15.4×`** from `K=1` to `K=16` (`0.37` → **`5.68 sandboxes/s`**), concurrent commits scale **`3.9×`** to **`3.70 commits/s`** at `K=8`, and background `auto_flush` makes an `80 MiB` live write host-visible in **`531.30 ms`**.

---

### Suite 6: Bowl Storage & Zero-Copy Efficiency (`storage/run.py`)

Base `W-Repo` volume logical size: **`1,724.95 MiB`** (`1,808,740,527 B`). Physical accounting separates **Data** (`objects/` + `blocks/branch-deltas/`) from **Metadata** (`pg_database_size`) and **Cache** (`blocks/image-cache/`, bounded LRU). Empirical ext4 `cp -a` anchor (`S0`) for the `137.65 MiB` `/workspace` subdir: `682.1 ms` for `N=1` and `587.8 ms`/copy (`1,376.53 MiB` allocated, `5,877.7 ms` wall time) for `N=10`.

#### S1. 1-to-N Pure Zero-Copy Fan-Out (0% User Mutation)

| Arm | Forks (N) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ Data (MiB) | Δ PG (MiB) | Δ Cache (MiB) | Marginal Data / Fork (KiB) | Zero-Copy Ratio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `branch_only` | 10 | 18,974.44 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.0 | **11.00×** |
| `branch_only` | 50 | 87,972.42 | 0.00 | 0.00 | 0.00 | 0.01 | 0.00 | 0.0 | **51.00×** |
| `branch_only` | 100 | 174,219.89 | 0.00 | 0.00 | 0.00 | 0.02 | 0.00 | **0.0** | **101.00×** |
| `sandbox_pinned_commit_ro` | 10 | 18,974.44 | 0.00 | 0.00 | 0.00 | 0.02 | 0.00 | 0.0 | **11.00×** |
| `sandbox_pinned_commit_ro` | 50 | 87,972.42 | 0.00 | 0.00 | 0.00 | 0.06 | 0.00 | 0.0 | **51.00×** |
| `sandbox_pinned_commit_ro` | 100 | 174,219.89 | 0.00 | 0.00 | 0.00 | 0.06 | 0.00 | **0.0** | **101.00×** |
| `sandbox_rw_live` | 10 | 18,974.44 | 0.00 | 0.55 | 0.55 | 0.00 | 0.00 | 56.0 | **11.00×** |
| `sandbox_rw_live` | 50 | 87,972.42 | 0.00 | 2.73 | 2.73 | 0.05 | 0.00 | 56.0 | **50.92×** |
| `sandbox_rw_live` | 100 | 174,219.89 | 0.00 | **5.48** | **5.48** | 0.14 | 0.00 | **56.1** | **100.68×** |
| `sandbox_rw_after_rm` | 100 | 174,219.89 | 0.00 | **0.01** | **0.01** | 0.17 | 0.00 | **0.1** | **101.00×** |

#### S2. 1-to-N Partial Mutations — 3-State Lifecycle (Live -> Flushed Upper -> Committed)

| Pattern | N | Mutated (MiB) | Whole-File CoW (MiB) | Live Δ Data (MiB) | Flushed Upper Δ `objects/` / Δ `deltas/` (MiB) | Committed Δ `objects/` (MiB) | Committed Δ PG (MiB) | Committed Zero-Copy Ratio | Savings vs Whole-File CoW |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `append` (`1 MiB` to `64 MiB`) | 10 | 10.00 | 2,374.95 | 10.78 | 10.04 / 0.00 | 47.41 | 0.02 | **10.71×** | **1.34×** |
| `append` (`1 MiB` to `64 MiB`) | 50 | 50.00 | 4,974.95 | 53.95 | 50.19 / 0.00 | **237.08** | 0.11 | **44.86×** | **2.54×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 10 | 0.06 | 2,366.19 | 2.86 | 1.44 / 0.00 | 38.82 | 0.01 | **10.76×** | **1.34×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 50 | 0.29 | 4,931.15 | 14.32 | 7.23 / 0.00 | **194.12** | 0.21 | **45.84×** | **2.57×** |
| `new_small_files` (`100 × 4 KiB`) | 10 | 3.91 | 1,728.86 | 5.08 | 3.95 / 0.00 | 41.36 | 0.02 | **10.74×** | 0.98× |
| `new_small_files` (`100 × 4 KiB`) | 50 | 19.53 | 1,744.48 | 25.46 | 19.71 / 0.00 | **206.81** | 0.18 | **45.55×** | 0.90× |
| `delete_recreate` (50 files) | 10 | 2.93 | 1,727.88 | 5.23 | 2.97 / 0.00 | 40.34 | 0.02 | **10.75×** | 0.98× |
| `delete_recreate` (50 files) | 50 | 14.65 | 1,739.60 | 26.21 | 14.82 / 0.00 | **201.72** | 0.18 | **45.66×** | 0.90× |

#### S3 & S4. Deep Agent Checkpoint Chain (`G = 50`, Single Sandbox) & Two-Stage `PendingDeleteGrace` Reclamation

| Generation | Cumulative Mutated (MiB) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ PG (MiB) | Δ Cache (MiB) | Avg Data / Checkpoint (MiB) | Zero-Copy Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.70 | 18,975.15 | 38.25 | -0.08 | 0.00 | 4.06 | **10.75×** |
| 20 | 1.41 | 36,225.35 | 76.50 | -0.07 | 0.00 | 4.00 | **20.07×** |
| 30 | 2.11 | 53,475.54 | 114.77 | -0.03 | 0.00 | 3.97 | **29.00×** |
| 40 | 2.82 | 70,725.74 | 153.08 | 0.02 | 0.00 | 3.96 | **37.55×** |
| **50** | **3.52** | **87,975.94** | **191.42** | **0.08** | **0.00** | **3.95** | **45.76×** |

| Pruned / Total | Prune Wall (s) | Grace Wait (s) | Stage 1 (`t=0`) Pending Rows / Reclaimed | Stage 2 (Post-Grace) Pending Rows / Reclaimed | Δ `objects/` Before -> After (MiB) | Drained |
| :--- | ---: | ---: | :--- | :--- | ---: | :--- |
| 45 / 51 (6 kept) | **2.14** | 32.00 | `45` rows / 168.09 MiB (87.8%) | `0` rows / **171.82 MiB (89.8%)** | 191.42 -> **19.60** | **`True`** |

- **Built-In `semantics[]` Verification (`5 / 5` PASS)**: `s2_sha256_integrity` (`append` & `partial_overwrite` match guest hash, `main` untouched), `s2_zero_residual_deltas` (`0 B` across all patterns), `s4_grace_held_then_reclaimed` (`t=0` 45 pending -> post-grace `0` pending, `89.8%` reclaimed), `s4_surviving_checkpoint_intact` (gen 5 SHA-256 verified), `storage_zero_leak_hygiene` (`active_sandboxes=0`, `0` remaining delta files).
- **Takeaways**:
  - **True zero-copy fan-out (`S1`)**: 100 live writable Firecracker sandboxes (`174.22 GiB` logical) consume only **`5.48 MiB`** in `branch-deltas/` (`56.1 KiB/fork`, **`100.68×`**), dropping to **`0.01 MiB`** (`0.1 KiB/fork`, **`101.00×`**) after `sandbox rm`; `branch_only` and `sandbox_pinned_commit_ro` consume **`0.00 MiB`** data (`101.00×`).
  - **3-state mutation efficiency (`S2`)**: Flushing on `sandbox rm` transfers only touched sub-file extents into `objects/` (`50.19 MiB` for `50 × 1 MiB` append, `7.23 MiB` for `50 × partial_overwrite`) with **`0.00 MiB`** residual deltas; committed `N=50` fan-outs achieve **`44.86×–45.84×`** overall zero-copy ratio.
  - **Compact checkpoints & grace-safe reclamation (`S3`/`S4`)**: 50 chained checkpoints (`87.98 GiB` logical) average **`3.95 MiB`/checkpoint** (`45.76×`). Pruning 45/51 branches finishes in **`2.14 s`**, respects the `30 s` `PendingDeleteGrace` window, and drains to **`0` pending rows** with **`89.8%`** (`171.82 MiB`) reclaimed.

---

### Suite 7: AI Research & Coding-Agent POSIX Workflows (`prism`)

> **Methodology & Hygiene Note**: Runs Meta's [`facebookresearch/prism`](https://github.com/facebookresearch/prism) (`prism 0.1.0`, `torch 2.16.0+cpu`, tiers=`A B`, `repeats=3`, `BOWL_VOLUME_BLOCK_DIRECT_IO=false`) inside **Bowl Sandbox** (`8 vCPU / 16 GiB RAM`, ext4 over `vhost-user-blk`). Because Bowl volumes are single-sandbox block devices (not multi-node shared mounts), scenarios defaulting to `cross_node` run with `same_node` to evaluate multi-process concurrency and all local ext4 POSIX guarantees. Values show **median** across 3 repeats.

- **Summary**: **`35` PASS · `0` FAIL · `1` SKIP** (`workflow_conda`, Tier C disabled) of `36` total PRISM scenarios.

#### Calibration, Metadata & Data

| Family | Case | Scenario | Ranks | Phase | Primary Metric | P50 | P99 | Timing | Semantics | Status |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| Calibration | `selftest_sleep` | `selftest.sleep` | 1 | `sleep` | 989.39 ops/s | 1.00 ms | 1.02 ms | good | - | PASS |
| Metadata | `metadata_create` | `metadata.create` | 8 | `create` | 68,406.2 ops/s | 18.5 µs | 1.39 ms | good | - | PASS |
| Metadata | `metadata_delete` | `metadata.delete` | 8 | `delete` | **483,574.3 ops/s** | 8.9 µs | 24.4 µs | good | - | PASS |
| Metadata | `metadata_list` | `metadata.list` | 8 | `list` | 9,634.7 ops/s | 829.0 µs | 891.0 µs | good | - | PASS |
| Metadata | `metadata_mkdir` | `metadata.mkdir` | 8 | `mkdir` | 39,180.2 ops/s | 131.3 µs | 1.17 ms | good | - | PASS |
| Metadata | `metadata_mkdir_tree` | `metadata.mkdir_tree` | 8 | `mkdir_tree` | 13,089.7 ops/s | 512.9 µs | 2.04 ms | good | - | PASS |
| Metadata | `metadata_rename` | `metadata.rename` | 8 | `rename` | **355,172.5 ops/s** | 14.3 µs | 40.7 µs | good | - | PASS |
| Metadata | `metadata_stat` | `metadata.stat` | 8 | `stat` | **745,603.5 ops/s** | 3.3 µs | 7.1 µs | good | - | PASS |
| Data | `data_write` | `data.write` | 8 | `write-67108864` | 845.61 MiB/s | 602.12 ms | - | good | - | PASS |
| Data | `data_read` | `data.read` | 8 | `read-67108864` | **5,772.23 MiB/s** | 50.20 ms | - | good | - | PASS |
| Data | `fio_job` | `fio.job` | 1 | `read-throughput` | 382.36 MiB/s | 2.67 s | 3.41 s | good | - | PASS |
|  |  |  |  | `write-throughput` | **1,679.96 MiB/s** | 425.72 ms | 2.06 s | good |  |  |
|  |  |  |  | `read-iops` | 135.20 MiB/s | 240.12 ms | 295.70 ms | good |  |  |
|  |  |  |  | `write-iops` | 129.43 MiB/s | 248.51 ms | 346.03 ms | good |  |  |
|  |  |  |  | `read-and-write-80` | 453.88 MiB/s | 94.90 ms | 471.86 ms | good |  |  |

#### Research Workflow & POSIX Guarantees

| Family | Case | Scenario | Ranks | Phase | Primary Metric | P50 | P99 | Timing | Semantics | Status |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| Workflow | `workflow_copy_tree` | `workflow.copy_tree` | 4 | `copy` | 31.00 ops/s | 86.66 ms | - | good | - | PASS |
| Workflow | `workflow_git_clone` | `workflow.git_clone` | 4 | `clone` | 10.02 ops/s | 290.90 ms | - | good | - | PASS |
| Workflow | `workflow_python_import` | `workflow.python_import` | 4 | `import` | 10.94 ops/s | 363.22 ms | - | good | - | PASS |
| Workflow | `workflow_tar` | `workflow.tar` | 4 | `tar` | 57.72 ops/s | 54.24 ms | - | good | - | PASS |
| Workflow | `workflow_untar` | `workflow.untar` | 4 | `untar` | 11.68 ops/s | 295.32 ms | - | good | - | PASS |
| Workflow | `workflow_conda` | `workflow.conda` | 4 | — | — | — | — | — | — | SKIP (`tier C disabled`) |
| POSIX | `coord_append` | `coord.append` | 8 | `append` | **301,453.3 ops/s** | 19.0 µs | 57.1 µs | good | PASS (1) | PASS |
| POSIX | `coord_claim` | `coord.claim` | 8 | `claim` | 19,471.8 ops/s | 173.8 µs | 399.5 µs | good | PASS (1) | PASS |
| POSIX | `coord_lock` | `coord.lock` | 8 | `lock` | 8,506.1 ops/s | 731.3 µs | 4.62 ms | good | PASS (1) | PASS |
| POSIX | `coord_pingpong` | `coord.pingpong` | 8 | `pingpong` | 36,224.0 ops/s | 82.8 µs | 211.8 µs | degraded | PASS (1) | PASS |
| POSIX | `coord_replace` | `coord.replace` | 8 | `replace` | 70,499.4 ops/s | 13.8 µs | 59.4 µs | good | PASS (3) | PASS |
| POSIX | `coord_visibility` | `coord.visibility` | 8 | `visibility` | 2,066.4 ops/s | 30.0 µs | 76.7 µs | good | 1 obs | PASS |

#### Agent, Agent Swarm & Checkpoint (CPU PyTorch)

| Family | Case | Scenario | Ranks | Phase | Primary Metric | P50 | P99 | Timing | Semantics | Status |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| Agent | `agent_session` | `agent.session` | 1 | `startup` | 23.98 ops/s | 326.91 ms | - | good | - | PASS |
|  |  |  |  | `steady` | **3,924.1 ops/s** | 1.88 ms | 3.68 ms | good |  |  |
|  |  |  |  | `cleanup` | 329.96 ops/s | 22.10 ms | - | good |  |  |
| Agent | `agent_tools` | `agent.tools` | 1 | `startup` | 23.98 ops/s | 143.18 ms | - | good | - | PASS |
|  |  |  |  | `steady` | 119.45 ops/s | 8.48 ms | 179.11 ms | good |  |  |
| Swarm | `swarm_board` | `swarm.board` | 4 | `visibility` | 366.48 ops/s | 204.7 µs | - | good | PASS (2) | PASS |
|  |  |  |  | `race` | 286.49 ops/s | 1.15 ms | - | good |  |  |
|  |  |  |  | `race-publish` | 95.97 ops/s | 640.2 µs | - | good |  |  |
| Swarm | `swarm_checkout` | `swarm.checkout` | 4 | `fork` | 9.35 ops/s | 289.56 ms | - | good | PASS (2) | PASS |
|  |  |  |  | `commit` | 22.27 ops/s | 133.99 ms | - | good |  |  |
|  |  |  |  | `read` | 269.41 ops/s | 3.35 ms | - | good |  |  |
|  |  |  |  | `remove` | 54.76 ops/s | 21.50 ms | - | good |  |  |
| Swarm | `swarm_eventlog` | `swarm.eventlog` | 4 | `append` | 3,000.0 ops/s | 15.1 µs | 29.6 µs | good | PASS (1) | PASS |
|  |  |  |  | `seal` | 1.10 ops/s | 14.99 ms | - | good |  |  |
|  |  |  |  | `poll` | 30.00 ops/s | 11.4 µs | 78.4 µs | good |  |  |
|  |  |  |  | `query` | 1.00 ops/s | 1.54 ms | - | good |  |  |
| Swarm | `swarm_publish` | `swarm.publish` | 4 | `publish` | 26.05 ops/s | 104.18 ms | - | good | PASS (1) | PASS |
|  |  |  |  | `evaluate` | 7.34 ops/s | 106.45 ms | - | good |  |  |
| Swarm | `swarm_sqlite` | `swarm.sqlite` | 4 | `txn` | **519.37 ops/s** | 1.49 ms | 3.29 ms | good | PASS (1) | PASS |
| Swarm | `swarm_state` | `swarm.state` | 4 | `update` | 6,761.4 ops/s | 432.1 µs | 1.71 ms | good | PASS (3) | PASS |
| Checkpoint | `checkpoint_torch_save` | `checkpoint.torch_save` | 4 | `save` | **590.24 MiB/s** | 440.14 ms | - | good | - | PASS |
| Checkpoint | `checkpoint_torch_load` | `checkpoint.torch_load` | 4 | `load` | **1,448.41 MiB/s** | 57.66 ms | - | good | - | PASS |
| Checkpoint | `checkpoint_dcp_save` | `checkpoint.dcp_save` | 4 | `save` | 453.35 MiB/s | 558.66 ms | - | good | - | PASS |
| Checkpoint | `checkpoint_dcp_load` | `checkpoint.dcp_load` | 4 | `load` | **935.15 MiB/s** | 148.12 ms | - | good | - | PASS |
| Checkpoint | `checkpoint_dcp_load_full` | `checkpoint.dcp_load_full` | 4 | `load` | 205.02 MiB/s | 195.06 ms | - | good | - | PASS |

#### PRISM POSIX Semantics Verification (`8 / 8` PASS, `0` Violations Across `104,113` Checks)

| Property | Promised (local ext4) | Checked | Violations | Verdict |
| :--- | :--- | ---: | ---: | :--- |
| `append_atomic` | yes | 24,000 | **0** | PASS |
| `atomic_replace` | yes | 26,596 | **0** | PASS |
| `close_to_open` | yes | 7,608 | **0** | PASS |
| `fcntl_exclusion` | yes | 14,400 | **0** | PASS |
| `flock_exclusion` | yes | 36 | **0** | PASS |
| `no_estale` | yes | 26,415 | **0** | PASS |
| `rename_exclusive` | yes | 2,400 | **0** | PASS |
| `visible_within_timeout` | no | 2,658 | **0** | PASS |
