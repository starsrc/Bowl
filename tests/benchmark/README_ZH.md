# Bowl 文件系统与存储基准测试套件（`tests/benchmark/`）

> 语言：[English](./README.md) | **简体中文**

本套件提供可复现的端到端文件系统与存储基准测试，在**同一块磁盘**上将 **Bowl Sandbox（卷经 Firecracker `vhost-user-blk` 挂载为 ext4 根文件系统）** 与 **裸盘（宿主机原生 `ext4`）** 进行公平对比，并涵盖 Bowl 原生的工作区生命周期（`L1`–`L6`）、零拷贝物理存储效率（`S0`–`S4`）以及基于 Meta [`facebookresearch/prism`](https://github.com/facebookresearch/prism) 的真实 AI 研究与 Coding Agent 工作流基准（`prism`）。

---

## 1. 目录结构

```text
tests/benchmark/
├── README.md                  # 英文版基准环境规范、运行手册与实测报告
├── README_ZH.md               # 中文版基准环境规范、运行手册与实测报告（本文件）
├── run_all.sh                 # 顶层顺序编排脚本，汇总生成 SUMMARY.md 与 OBS_REPORT.md
├── infra/
│   ├── ssh_bench.sh           # 自建 Linux 宿主机 SSH 同步/执行/拉取脚本（默认目标：vm3）
│   └── aliyun_bench.sh        # 零残留阿里云弹性裸金属 + ESSD 云盘拉起、同步、拉取与审计脚本
├── common/
│   ├── lib.sh                 # 公共函数库（bowld 管理、双层清缓存、沙箱封装、硬件信息采集）
│   ├── bowl-init.sh           # 客体机 PID 1 初始化脚本（挂载 tmpfs /tmp 与 /dev/shm、建 /dev/fd 链接、启 lo、exec bowl-agent）
│   ├── bowl_client.py         # 面向 lifecycle/storage 的 Bowl CLI 与 /metrics 封装
│   ├── metrics_diff.py        # 单套件 Prometheus 指标增量采集与报告生成器
│   ├── analyze_obs.py         # 离线可观测性分析器，汇总 obs/、指标与语义不变量生成 OBS_REPORT.md
│   ├── setup_host.sh          # 宿主机一键初始化（ext4 数据盘、Go/PG/Firecracker/Guest 内核与全部基准工具）
│   └── prepare_volumes.sh     # 预构建 bench-base（W-Clean）与 bench-repo（W-Repo）基础卷
├── pjdfstest/                 # 套件 1：POSIX 兼容性与总耗时对比（沙箱 vs 裸盘）
├── fio/                       # 套件 2：吞吐上限、峰值 IOPS 与 QD1 延迟对比（沙箱 vs 裸盘）
├── mdtest/                    # 套件 3：并发与串行元数据操作速率对比（沙箱 vs 裸盘）
├── juicefs-bench/             # 套件 4：大/小文件读写与 stat 综合性能对比（沙箱 vs 裸盘）
├── lifecycle/                 # 套件 5：Bowl 工作区与卷生命周期基准测试（L1-L6，含 13 项语义不变量）
├── storage/                   # 套件 6：Bowl 零拷贝与 CoW 物理存储空间效率基准测试（S0-S4，含 5 项语义不变量）
└── prism/                     # 套件 7：Meta PRISM 全量 35 个可运行 AI/Agent/POSIX 工作流基准（仅 Bowl Sandbox）
```

---

## 2. 测试机与存储环境规格（`vm3`）

最新全量 **7 套件**实测在自建主机 **`vm3`（`vm-worker-11`）** 上完成（环境采集：`2026-12-28T08:32:27Z`，报告汇总：`2026-12-28T10:01:41Z`）：

> **嵌套虚拟化说明**：`vm3`（`vm-worker-11`）是一台开放了嵌套 `/dev/kvm`（`crw-rw-rw- root kvm`）的 KVM 虚拟机，数据盘为 virtio-blk（`/dev/vda1`）。由于 Firecracker 在该机上运行于嵌套 KVM 之上，绝对启动耗时与单流 QD1 VM-exit 延迟高于物理裸金属；但沙箱组与裸盘组仍在同一块磁盘与同等 CPU 算力配额下执行公平对比。

| 参数项 | 实测环境规格（`2026-12-28`，`vm3`） |
| :--- | :--- |
| **主机 / 提供商 / 区域** | 自建主机（`vm3` / `vm-worker-11`）/ `local` |
| **实例形态 / KVM** | `kvm`（嵌套 KVM，已验证 `/dev/kvm` `crw-rw-rw- root kvm`） |
| **CPU / NUMA / 调频策略** | `INTEL(R) XEON(R) GOLD 6530`，`120` vCPU，`2` 个 NUMA 节点，调频策略 `n/a` |
| **宿主机内存** | `905.48 GiB` RAM |
| **宿主机 OS / 内核 / 架构** | `Debian GNU/Linux 13 (trixie)` / `6.12.122+deb13-cloud-amd64` / `x86_64` |
| **数据盘与挂载选项** | `/dev/vda1`（`1,768.37 GiB`），`ext4`（`rw,relatime,discard,errors=remount-ro` 挂载于 `/mnt/bench-data`） |
| **块设备队列参数** | `scheduler=[none]`，`nr_requests=256`，`read_ahead_kb=128`，`lbs/pbs=512`，`rotational=1` |
| **沙箱与裸盘算力对齐** | Bowl 沙箱 **`8 vCPU / 16,384 MiB RAM`**（`64 GiB` 卷，`vhost-user-blk` queues=`1`，qsize=`256`）对比 裸盘 **`taskset -c 0-7`** 绑核运行（`bowld` 绑定至 NUMA 节点 `0`） |
| **虚拟化引擎 / 客体内核** | `Firecracker v1.11.0` / **`Linux 6.18.65+`**（未压缩 Firecracker CI `vmlinux`，修复 `CVE-2024-53052` 与 `CVE-2026-97619` `io_uring` + `FIFREEZE` 死锁；内建 `virtio_mmio/blk/vsock`、`ext4`+ACL、`io_uring`、`aio`、`sysvipc`） |
| **基础根文件系统镜像** | `docker.io/library/debian:13-slim`（`W-Repo` 逻辑大小 `1,724.95 MiB`，含 `git` 与 `/opt/bench/prism-venv` + CPU PyTorch） |
| **Bowl / Go / PostgreSQL** | Bowl commit `b4bdc73`（`--driver firecracker --disable-egress --observability-admin-addr 127.0.0.1:9090`，生产默认 `block_flush_threshold_bytes=64MiB`、`block_flush_min_interval=10s`、`pending_delete_grace=30s`；`fio` 套件开启 `--volume-block-direct-io`）/ `go1.26.5 linux/amd64` / PostgreSQL `17.12 (Debian 17.12-0+deb13u1)` |
| **基准测试工具版本** | `pjdfstest@85a8aea9e685`、`fio-3.38`、`ior-4.0.0`（`mdtest`）、`juicefs 1.2.1+2024-08-30.cd871d1`、`prism 0.1.0`（`facebookresearch/prism@1a215e48`，`torch 2.16.0+cpu`） |

---

## 3. 公平性与测试卫生规范

1. **同一块磁盘、隔离目录、严格串行执行**：裸盘测试运行在 `/mnt/bench-data/raw-work`，Bowl 的 `objects/` 与 `blocks/` 存储在 `/mnt/bench-data/bowl-data`。所有对照组严格串行运行，每项测试结束后彻底清理临时文件、沙箱与分支。
2. **预构建基础卷（`prepare_volumes.sh`）**：`bench-base`（`W-Clean`）预先内置 `bowl-agent` 以及与宿主机版本完全一致的全部 5 套测试工具（含 `git` 与 `/opt/bench/prism-venv`）；`bench-repo`（`W-Repo`，逻辑大小 `1,724.95 MiB`）在此基础上生成确定性 `/workspace`（`10,000` 个 `.py` 源码文件约 `60 MiB` + `64 MiB` `/workspace/big.bin`）。计时阶段完全不包含下载、编译或镜像解压开销。
3. **严格有序的双层页缓存清理与宿主机 Direct I/O**：裸盘直接清理宿主机缓存（`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`）。Bowl 沙箱遵循**先客体机、后宿主机**顺序（先经 `bowl sandbox exec` 在客体机内 `sync` 并丢弃 Guest 页缓存，再在宿主机 `sync` 并丢弃 Host 页缓存），防止客体机 `sync` 反向重新预热宿主机页缓存。`fio` 套件额外以 `--volume-block-direct-io`（`BOWL_VOLUME_BLOCK_DIRECT_IO=true`）启动 `bowld`，使宿主机侧临时 `*.delta` 同样绕过宿主机页缓存，确保与裸盘 `O_DIRECT` 公平对齐。
4. **真实物理磁盘空间计量与宽限期卫生（`storage/run.py`）**：每次采样前执行 `sync` 与 PostgreSQL `CHECKPOINT;`，使用 `du -B1 -s`（基于 `st_blocks * 512` 真实已分配磁盘块）分离计量 **数据（`objects/` + `blocks/branch-deltas/`）**、**元数据（`pg_database_size`）** 与 **缓存（`blocks/image-cache/`）**，并在子阶段之间排空 `layer.pending_object_deletes` 避免 `pending_delete_grace=30s` 跨阶段污染。
5. **内置行为与语义校验（`semantics[]`）**：`lifecycle`（13 项）、`storage`（5 项）与 `prism`（8 项本地 ext4 POSIX 语义）均在性能测量同时自动断言正确性、数据 SHA-256 一致性与零资源泄漏。

---

## 4. 自动化测试执行流程

### 自建 SSH 主机（`vm3`）

```bash
# 1. 同步代码仓库至远端测试机（默认 BENCH_HOST=vm3）
./tests/benchmark/infra/ssh_bench.sh sync

# 2. 初始化宿主机环境并预构建基础卷（如需本地代理可设 BENCH_PROXY_PORT=7897）
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"

# 3. 运行全部 7 项基准测试（或通过 SUITES="fio prism" 指定子套件；可设 BENCH_OBS_PPROF=1 采集剖析）
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 4. 将原始 JSON 与 Markdown 报告拉回本地 tests/benchmark/runs/<时间戳>-vm3/
./tests/benchmark/infra/ssh_bench.sh pull
```

### 阿里云弹性裸金属零残留流程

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

## 5. 实测基准结果汇总（`2026-12-28`，`vm3` / `vm-worker-11`，Bowl `b4bdc73`）

### 套件执行总览

| 套件 | 状态 | 总耗时（秒） |
| :--- | :--- | ---: |
| `pjdfstest` | PASS | 517 |
| `fio` | PASS | 1,638 |
| `mdtest` | PASS | 170 |
| `juicefs-bench` | PASS | 39 |
| `lifecycle` | PASS | 986 |
| `storage` | PASS | 687 |
| `prism` | PASS | 1,298 |

---

### 套件 1：POSIX 兼容性与执行耗时（`pjdfstest`）

| 指标 | 裸盘（ext4） | Bowl 沙箱（rootfs） | 比值 / 差值 |
| :--- | ---: | ---: | ---: |
| 测试脚本总数 | 238 | 238 | +0 |
| 通过断言数 | **8,799** | **8,799** | +0 |
| 失败断言数 | **0** | **0** | +0 |
| 跳过断言数 | **0** | **0** | +0 |
| 仅 Bowl 出现的回归失败 | — | **0** | `sandbox_fail - raw_fail` |
| 总执行耗时（秒） | 252.29 | 256.37 | **1.02×** |

- **核心结论**：在全部 17 个 POSIX 测试组（`chflags`、`chmod`、`chown`、`ftruncate`、`granular`、`link`、`mkdir`、`mkfifo`、`mknod`、`open`、`posix_fallocate`、`rename`、`rmdir`、`symlink`、`truncate`、`unlink`、`utimensat`）中达成 **100% POSIX 兼容（8,799 / 8,799 全通过、0 失败、0 跳过、0 回归）**，且总耗时与裸盘几乎一致（`1.02×`）。

---

### 套件 2：文件系统极限性能测试（`fio`）

> **缓存、落盘与自动刷盘说明**：`fio` 套件以 `--volume-block-direct-io`（`BOWL_VOLUME_BLOCK_DIRECT_IO=true`，生产默认 `false`）启动 `bowld` 对齐物理块设备，并保持生产默认后台自动刷盘（`block_flush_threshold_bytes=64MiB`、`block_flush_min_interval=10s`）。在 32 GiB 重载 `O_DIRECT` 持续写入期间，后台 `auto_flush` 会周期性触发热冻结与增量快照刷入 Upper 层，因此持续写/混合负载数据反映了生产默认开启自动刷盘时的真实表现；已提交只读层（Committed Layer）读测试在全新 `--ro` 沙箱中直接读取 `SharedImage`（`image-cache/*.meta` + `objectstore/*.data`）。所有读与混合任务运行前均同时清空**客体机与宿主机双层页缓存**。

#### 吞吐量与峰值 IOPS 对比

| 测试负载 | 裸盘 MiB/s | 沙箱 MiB/s | 沙箱 / 裸盘 | 裸盘 IOPS | 沙箱 IOPS | 沙箱 / 裸盘 | 裸盘 P99 (µs) | 沙箱 P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 顺序写 1M（`O_DIRECT`, QD32×8, 32 GiB 单遍, `end_fsync`） | 2,607.26 | 563.20 | 21.6% | 2,607.3 | 563.2 | 21.6% | 166,723.6 | 2,902,458.4 |
| 顺序读 1M（`O_DIRECT`, QD32×8, 32 GiB 单遍, 冷读） | 6,352.85 | 298.44 | 4.7% | 6,352.8 | 298.4 | 4.7% | 49,545.2 | 522,190.8 |
| 顺序写 128K（`O_DIRECT`, QD32×8, 32 GiB 单遍, `end_fsync`） | 2,600.63 | 159.88 | 6.1% | 20,805.1 | 1,279.0 | 6.1% | 31,326.2 | 633,339.9 |
| 顺序读 128K（`O_DIRECT`, QD32×8, 32 GiB 单遍, 冷读） | 6,291.86 | 221.86 | 3.5% | 50,334.9 | 1,774.9 | 3.5% | 10,027.0 | 198,180.9 |
| 随机 4K 峰值写（`O_DIRECT`, QD64×8, `end_fsync`） | 843.09 | 154.61 | 18.3% | 215,812.1 | 39,559.6 | 18.3% | 5,275.6 | 81,264.6 |
| 随机 4K 峰值读（`O_DIRECT`, QD64×8, 冷读） | 982.41 | 194.85 | 19.8% | 251,476.4 | **49,860.0** | 19.8% | 3,784.7 | 23,724.0 |
| 随机 4K 混合 70/30（`O_DIRECT`, QD64×8, `end_fsync`） | 901.61 | 5.36 | 0.6% | 230,792.2 | 1,369.7 | 0.6% | 5,341.2 | 50,593.8 |
| 随机 4K 峰值读 `io_uring`（`O_DIRECT`, QD64×8） | 984.27 | 179.36 | 18.2% | 251,953.0 | 45,896.1 | 18.2% | 3,751.9 | 22,675.5 |
| 顺序写 1M 缓冲 32 GiB（`psync`, 8 并发, 单遍, `end_fsync`） | 2,148.58 | **1,297.38** | **60.4%** | 2,148.6 | **1,297.4** | **60.4%** | 1,028.1 | 35,913.7 |
| 顺序读 1M 缓冲 32 GiB（`psync`, 8 并发, 单遍, 冷读） | 5,757.86 | **5,205.40** | **90.4%** | 5,757.9 | **5,205.4** | **90.4%** | 2,637.8 | 34,865.2 |
| 已提交层顺序读 1M（`O_DIRECT`, QD32×8, 8 GiB 单遍, 冷读） | 6,282.21 | **2,094.07** | **33.3%** | 6,282.2 | **2,094.1** | **33.3%** | 58,458.1 | 254,804.0 |
| 已提交层随机 4K 峰值读（`O_DIRECT`, QD64×8, 冷读） | 883.85 | 162.42 | 18.4% | 226,233.0 | **41,545.1** | 18.4% | 4,685.8 | 25,821.2 |

#### 单流 QD1 随机 4K 延迟对比（`iodepth=1, numjobs=1`）

| 测试负载 | 裸盘 IOPS | 沙箱 IOPS | 裸盘均值 (µs) | 沙箱均值 (µs) | 延迟开销 | 裸盘 P50 / P95 / P99 (µs) | 沙箱 P50 / P95 / P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 随机 4K 读（`O_DIRECT`, QD1×1, 冷读） | 8,057.2 | 1,745.5 | 117.68 | 510.90 | 4.34× | 115.2 / 132.1 / 142.3 | 536.6 / 593.9 / 626.7 |
| 随机 4K 读 `io_uring`（`O_DIRECT`, QD1×1） | 8,752.0 | 1,915.9 | 109.49 | **460.19** | **4.20×** | 106.0 / 125.4 / 130.6 | 419.8 / 577.5 / 610.3 |
| 随机 4K 写（`O_DIRECT`, QD1×1, 预分配, `end_fsync`） | 39,059.2 | 5,048.1 | 22.26 | 177.62 | 7.98× | 22.4 / 23.4 / 28.3 | 171.0 / 212.0 / 284.7 |
| 随机 4K 持久化写（`O_DIRECT`, QD1×1, 预分配, `fdatasync=1`） | 18,476.8 | 4,511.3 | 73.70 | 376.55 | 5.11× | 51.5 / 56.6 / 92.7 (sync) | 152.6 / 350.2 / 481.3 (sync) |

- **核心结论**：
  - 升级客体内核至 `Linux 6.18.65` 后，**已提交层（`SharedImage`）1M 冷顺序读**提升至 **`2,094.07 MiB/s`**（裸盘 `33.3%`），**4K 随机冷读**达 **`41.5k–49.9k IOPS`**，QD1 `io_uring` 冷读均值降至 **`460.19 µs`**；**32 GiB 缓冲顺序读写**大幅跃升至 **`1,297.38 MiB/s`（写，裸盘 `60.4%`）** 与 **`5,205.40 MiB/s`（读，裸盘 `90.4%`）**。
  - 在 32 GiB 高队列深度 `O_DIRECT` 持续写/混合负载中，由于生产默认开启后台 `auto_flush`（每 `64 MiB / 10 s` 触发快照与刷盘），写/混合吞吐（尤其是 `rand_rw_4k_70_30`）与尾延迟明显受到后台同步冻结和快照刷写竞争影响，同时随后的大文件读取在热区回放/合并区间上也会受到单队列 `vhost-user-blk` 制约。

---

### 套件 3：并发与串行元数据测试（`mdtest` / OpenMPI）

> 数值为 3 轮迭代的 `SUMMARY rate` **平均速率（ops/s，越高越好）**；OpenMPI 绑定回环网络与共享内存传输（`self,sm,tcp` / `self,vader,tcp`，回环 `lo`）。

#### 扁平目录空文件（`np=1, -n 20000 -u`）

| 操作项 | 裸盘均值（ops/s） | 裸盘标准差 | 沙箱均值（ops/s） | 沙箱标准差 | 沙箱 / 裸盘 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 目录创建（Directory creation） | 32,597.4 | 521.3 | 18,388.5 | 2,622.2 | 56.4% |
| 目录查询（Directory stat） | 578,593.4 | 36,968.0 | **780,972.8** | 182,981.5 | **135.0%** |
| 目录重命名（Directory rename） | 55,181.1 | 492.0 | **95,299.0** | 16,736.5 | **172.7%** |
| 目录删除（Directory removal） | 83,684.6 | 2,533.1 | **144,128.8** | 30,857.7 | **172.2%** |
| 文件创建（File creation） | 78,901.2 | 2,606.3 | 30,813.5 | 45,536.6 | 39.1% |
| 文件查询（File stat） | 583,891.8 | 15,568.7 | **792,010.8** | 163,690.5 | **135.6%** |
| 文件读取（File read） | 351,960.6 | 2,878.5 | **561,899.1** | 109,219.2 | **159.6%** |
| 文件删除（File removal） | 151,632.6 | 3,333.7 | **251,486.4** | 50,414.9 | **165.9%** |
| 目录树创建（Tree creation） | 29,650.4 | 12,835.5 | **60,490.0** | 46,982.1 | **204.0%** |
| 目录树删除（Tree removal） | 69.4 | 5.6 | **90.0** | 25.0 | **129.6%** |

#### 扁平独立目录并发空文件（`np=8, -n 10000 -u`）

| 操作项 | 裸盘均值（ops/s） | 裸盘标准差 | 沙箱均值（ops/s） | 沙箱标准差 | 沙箱 / 裸盘 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 目录创建（Directory creation） | 51,318.3 | 4,705.1 | 32,570.0 | 18,657.5 | 63.5% |
| 目录查询（Directory stat） | 2,214,693.1 | 202,942.8 | **5,593,818.5** | 390,090.1 | **252.6%** |
| 目录重命名（Directory rename） | 193,404.6 | 19,973.7 | **530,077.7** | 46,307.7 | **274.1%** |
| 目录删除（Directory removal） | 184,779.1 | 9,167.2 | **787,738.5** | 16,947.2 | **426.3%** |
| 文件创建（File creation） | 184,218.9 | 46,243.8 | 17,369.0 | 7,821.8 | 9.4% |
| 文件查询（File stat） | 2,837,924.1 | 164,852.2 | **5,942,008.8** | 106,390.0 | **209.4%** |
| 文件读取（File read） | 1,628,615.2 | 5,476.4 | **4,158,295.2** | 47,243.4 | **255.3%** |
| 文件删除（File removal） | 376,742.6 | 8,424.8 | **1,455,901.2** | 40,752.2 | **386.4%** |
| 目录树创建（Tree creation） | 1,291.2 | 1,222.0 | **2,957.1** | 2,221.8 | **229.0%** |
| 目录树删除（Tree removal） | 9.8 | 0.4 | **19.4** | 0.3 | **198.1%** |

#### 扁平共享目录竞争（`np=8, -n 4000`）

| 操作项 | 裸盘均值（ops/s） | 裸盘标准差 | 沙箱均值（ops/s） | 沙箱标准差 | 沙箱 / 裸盘 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 目录创建（Directory creation） | 22,872.9 | 457.9 | 17,930.4 | 8,887.4 | 78.4% |
| 目录查询（Directory stat） | 2,968,294.6 | 64,803.4 | **5,651,478.1** | 1,100,796.5 | **190.4%** |
| 目录重命名（Directory rename） | 37,109.9 | 925.3 | **84,820.5** | 904.2 | **228.6%** |
| 目录删除（Directory removal） | 45,094.2 | 1,126.6 | **128,031.6** | 1,282.1 | **283.9%** |
| 文件创建（File creation） | 53,797.6 | 2,649.1 | 18,303.2 | 20,412.4 | 34.0% |
| 文件查询（File stat） | 2,982,716.8 | 39,081.5 | **6,280,999.5** | 174,926.3 | **210.6%** |
| 文件读取（File read） | 1,664,824.1 | 17,888.2 | **4,383,886.6** | 100,493.3 | **263.3%** |
| 文件删除（File removal） | 107,920.4 | 3,909.2 | **315,804.4** | 34,546.3 | **292.6%** |
| 目录树创建（Tree creation） | 19,185.4 | 10,332.4 | **48,376.1** | 38,436.7 | **252.2%** |
| 目录树删除（Tree removal） | 30.6 | 0.8 | **55.9** | 3.7 | **182.4%** |

#### 多级目录树（`np=8, -z 3 -b 4 -I 50 -u`）

| 操作项 | 裸盘均值（ops/s） | 裸盘标准差 | 沙箱均值（ops/s） | 沙箱标准差 | 沙箱 / 裸盘 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 目录创建（Directory creation） | 60,102.1 | 4,535.4 | 18,692.1 | 6,586.4 | 31.1% |
| 目录查询（Directory stat） | 1,407,943.7 | 269,621.1 | **4,461,993.4** | 116,587.6 | **316.9%** |
| 目录重命名（Directory rename） | 183,372.9 | 5,439.8 | **821,942.3** | 3,531.8 | **448.2%** |
| 目录删除（Directory removal） | 256,325.2 | 8,855.5 | **853,398.8** | 11,766.2 | **332.9%** |
| 文件创建（File creation） | 192,327.5 | 8,598.1 | 25,920.2 | 8,627.9 | 13.5% |
| 文件查询（File stat） | 1,721,164.1 | 121,367.4 | **4,571,400.4** | 36,721.4 | **265.6%** |
| 文件读取（File read） | 1,096,096.4 | 92,631.6 | **3,463,975.8** | 23,519.5 | **316.0%** |
| 文件删除（File removal） | 464,212.5 | 8,733.4 | **1,608,172.5** | 15,273.9 | **346.4%** |
| 目录树创建（Tree creation） | 18,050.7 | 6,742.0 | **28,087.4** | 23,147.9 | **155.6%** |
| 目录树删除（Tree removal） | 1,967.6 | 9.5 | **2,680.4** | 31.2 | **136.2%** |

#### 4 KiB 小文件同步落盘（`np=8, -F -n 4000 -w 4096 -e 4096 -y -u`）

| 操作项 | 裸盘均值（ops/s） | 裸盘标准差 | 沙箱均值（ops/s） | 沙箱标准差 | 沙箱 / 裸盘 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 文件创建（File creation） | 7,015.1 | 1,022.3 | **9,228.4** | 1,221.5 | **131.5%** |
| 文件查询（File stat） | 2,429,677.4 | 818,209.9 | **5,518,870.2** | 105,322.6 | **227.1%** |
| 文件读取（File read） | 674,073.7 | 29,613.3 | **1,815,116.5** | 44,426.5 | **269.3%** |
| 文件删除（File removal） | 253,302.8 | 691.6 | **783,784.0** | 21,129.2 | **309.4%** |
| 目录树创建（Tree creation） | 1,880.9 | 711.8 | **1,952.6** | 2,535.8 | **103.8%** |
| 目录树删除（Tree removal） | 53.6 | 1.6 | **84.8** | 19.2 | **158.3%** |

- **核心结论**：
  - 客体 `Linux 6.18.65` ext4（合成超级块启用 `FeatureCompatDirIndex` HTree 索引）在元数据 `stat`、读取、重命名与删除上持续显著领先裸盘，`np=8` 并发下文件查询达 **`4.57M–6.28M ops/s`**、读取达 **`3.46M–4.38M ops/s`**、删除达 **`1.46M–1.61M ops/s`**（裸盘的 `1.90×–4.48×`）。
  - 带 `fsync` 落盘的 4 KiB 小文件并发创建（`-y`，`np=8`）达 **`9,228.4 ops/s`**（裸盘 **`131.5%`**）。
  - 高并发纯空文件批量创建（扁平独立目录 `np=8` 为 `9.4%`、多级目录树 `np=8` 为 `13.5%`）仍是密集 inode/块分配经单队列 `vhost-user-blk` 刷写的主要瓶颈。

---

### 套件 4：大/小文件读写与 Stat 综合测试（`juicefs bench`）

> **对称热 VFS 基准说明**：裸盘与 Bowl 沙箱均在 `SKIP_DROP_CACHES=true`（且 Bowl 使用生产默认缓冲临时 `*.delta`，`BOWL_VOLUME_BLOCK_DIRECT_IO=false`）条件下运行，作为应用层对称热 VFS 吞吐参考。严格冷盘物理 I/O 与持久化小文件 `fsync`（`-y`）对比请参见 `fio` 与 `mdtest` 套件。

#### 单线程（`-p 1`）与 8 线程（`-p 8`）对比（`--block-size 1M --big-file-size 1G --small-file-size 128K --small-file-count 1000`，`SKIP_DROP_CACHES=true`）

| 并发度 | 测试项 | 裸盘实测值 | 裸盘耗时 | 沙箱实测值 | 沙箱耗时 | 沙箱 / 裸盘 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `-p 1` | 大文件写（Write big file） | 1,748.42 MiB/s | 0.59 s/file | 197.78 MiB/s | 5.18 s/file | 11.3% |
| `-p 1` | 大文件读（Read big file） | 7,049.12 MiB/s | 0.15 s/file | 4,342.92 MiB/s | 0.24 s/file | **61.6%** |
| `-p 1` | 小文件写（Write small file） | 1,654.30 files/s | 0.60 ms/file | 738.20 files/s | 1.35 ms/file | 44.6% |
| `-p 1` | 小文件读（Read small file） | 10,436.60 files/s | 0.10 ms/file | 6,401.50 files/s | 0.16 ms/file | **61.3%** |
| `-p 1` | 元数据查询（Stat file） | 91,398.10 files/s | 0.01 ms/file | 54,466.20 files/s | 0.02 ms/file | **59.6%** |
| `-p 8` | 大文件写（Write big file） | 9,194.41 MiB/s | 0.89 s/file | 1,030.62 MiB/s | 7.95 s/file | 11.2% |
| `-p 8` | 大文件读（Read big file） | 31,432.26 MiB/s | 0.26 s/file | **31,545.66 MiB/s** | 0.26 s/file | **100.4%** |
| `-p 8` | 小文件写（Write small file） | 9,253.30 files/s | 0.86 ms/file | 5,435.00 files/s | 1.47 ms/file | **58.7%** |
| `-p 8` | 小文件读（Read small file） | 53,073.70 files/s | 0.15 ms/file | **50,918.40 files/s** | 0.16 ms/file | **95.9%** |
| `-p 8` | 元数据查询（Stat file） | 479,385.50 files/s | 0.02 ms/file | **453,141.70 files/s** | 0.02 ms/file | **94.5%** |

- **核心结论**：在对称热 VFS 条件下，`-p 8` 并发大文件读达 **`31.55 GiB/s`（裸盘 `100.4%`）**、小文件读达 **`50.9k files/s`（`95.9%`）**、`stat` 达 **`453.1k files/s`（`94.5%`）**、小文件写提升至 **`5,435 files/s`（`58.7%`）**；大文件写达 `1,030.62 MiB/s`（受限于客体单队列 `vhost-user-blk` 回写与宿主机 `905 GiB` 页缓存差异）。

---

### 套件 5：Bowl 工作区与卷生命周期基准测试（`lifecycle/run.py`）

单沙箱延迟规格：`8 vCPU / 16 GiB RAM`（`warmup=1` 丢弃，`samples=7`，`cold_samples=5`，`l2_samples=5`，`cycles=15`，`fork_cycles=10`）；并发扇出规格（`L5`/`L6`）：`2 vCPU / 512 MiB RAM`（`repeats=3`，`L6 K=1` 基线 `repeats=5`）。运行模式：`block_direct_io=false`、`block_flush_threshold_bytes=64MiB`、`block_flush_min_interval=10s`、`pending_delete_grace=30s`。

#### L1. 卷创建与 `#362` 四类挂载路径（ms）

- `volume create --kind rootfs --pull-policy never`（`docker.io/library/debian:13-slim`，`n=5`）：**P50 `178.94 ms`**，P95 `185.89 ms`，P99 `186.23 ms`，均值 `176.28 ms`。

| 挂载路径 | 分支创建 P50 / P95 | 启动 P50 / P95 / P99（均值） | `exec true` P50 / P95 | 干净销毁 `rm` P50 / P95 |
| :--- | ---: | ---: | ---: | ---: |
| `cached_lower_rw`（缓存 Lower 可写） | 14.32 / 15.33 | 4,320.97 / 4,367.65 / 4,381.88（4,302.94） | 21.54 / 32.74 | 450.26 / 826.86 |
| `pinned_commit_ro`（钉选提交只读） | — | 4,320.14 / 4,352.98 / 4,356.56（4,305.27） | 21.80 / 22.17 | **203.31** / 216.83 |
| `transient_upper_rw`（含未提交 Upper 重启） | — | 4,643.16 / 4,701.90 / 4,707.98（4,522.10） | 21.10 / 23.73 | 468.05 / 513.81 |
| `cold_image_cache_ro`（冷镜像缓存只读） | — | 4,484.17 / 4,546.14 / 4,550.81（4,479.06） | 22.49 / 23.53 | **205.84** / 207.04 |

#### L2. 不同变更负载的三类持久化与提交路径（ms）

| 变更负载 | 客体 Exec P50 / P95 | 热提交 Hot Commit P50 / P95 / 均值 | 脏停机刷盘 `rm` P50 / P95 / 均值 | 冷分支提交 Cold Commit P50 / P95 / 均值 |
| :--- | ---: | ---: | ---: | ---: |
| `agent_small`（32 KiB / 5 文件） | 173.19 / 237.00 | **874.31** / 962.20 / 869.19 | **640.30** / 709.88 / 637.38 | **679.23** / 717.10 / 688.41 |
| `subfile_patch`（`64 MiB` 4K 覆写 + 1M 追加） | 255.50 / 271.48 | **906.31** / 948.58 / 905.19 | **498.74** / 555.35 / 497.08 | **666.05** / 698.61 / 630.31 |
| `agent_medium`（500 文件 + 16 MiB） | 268.21 / 272.60 | **1,622.37** / 1,743.70 / 1,650.22 | **1,246.71** / 1,293.06 / 1,259.88 | **557.18** / 599.00 / 561.27 |

#### L3. 连续循环提交、纯分叉拆解与后台自动刷盘（ms）

| 子项 | 操作 | P50 | P95 | P99 | 均值 | 备注 |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `L3a` 常驻循环（15 轮） | `volume commit` | **896.49** | 1,004.51 | 1,051.16 | 899.36 | 第 2 轮 `899.48`，末轮 `953.36`（`1.06×`） |
| `L3b` 串行分叉链（10 轮） | `volume commit` | 932.42 | 1,055.54 | 1,080.68 | 946.28 | 活跃挂载热提交 |
| `L3b` 串行分叉链（10 轮） | 纯 `sandbox fork` | 4,437.77 | 4,641.01 | 4,656.90 | 4,476.06 | 零刷盘 `#362` 纯分叉 |
| `L3b` 串行分叉链（10 轮） | `parent rm` | 361.10 | 377.93 | 382.02 | 354.60 | 分叉后父沙箱销毁 |
| `L3c` 后台自动刷盘（80 MiB） | 触发 → 宿主机可见 | **531.30** | — | — | — | `visible=True`，`ok=1`，`err=0` |

#### L4. 提交历史深度（`D`）与分支数量（`B`）O(1) 扩展性（ms）

| 扩展维度 | 规模 | 分支创建 P50 / P95 | 沙箱启动 P50 / P95 | 热提交 P50 / P95 |
| :--- | :--- | ---: | ---: | ---: |
| 历史提交深度 | `D=1` | 14.28 / 14.90 | 4,237.36 / 4,276.41 | 953.41 / 972.40 |
| 历史提交深度 | `D=25` | 14.69 / 16.08 | 4,233.86 / 4,321.74 | 934.27 / 963.42 |
| 历史提交深度 | `D=50` | 15.01 / 15.03 | 4,255.33 / 4,385.37 | 942.57 / 1,007.72 |
| 分支总数 | `B=1` | 14.85 / 15.31 | 4,287.16 / 4,403.32 | 1,087.65 / 1,186.23 |
| 分支总数 | `B=50` | 14.36 / 15.66 | 4,282.54 / 4,355.13 | 1,103.82 / 1,150.17 |
| 分支总数 | `B=200` | 15.07 / 16.29 | 4,308.99 / 4,353.83 | 1,128.74 / 1,220.01 |

#### L5 & L6. 并行纯分叉扇出吞吐与并发活跃挂载热提交竞争

| 测试项 | 模式 / 并发数 | 重复数 | 总耗时中位数（ms） | 吞吐中位数 | 单任务 P50 / P95 / P99（ms） | 最慢 / 额外等待比 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L5` 并行纯分叉 | `rw`, `K=1` | 3 | 2,688.32 | 0.37 sandboxes/s | 2,687.73 / — / — | 2,724.73 ms |
| `L5` 并行纯分叉 | `rw`, `K=4` | 3 | 2,626.17 | 1.52 sandboxes/s | 2,565.87 / 2,625.42 / 2,626.18 | 2,626.36 ms |
| `L5` 并行纯分叉 | `rw`, `K=8` | 3 | 2,698.13 | 2.97 sandboxes/s | 2,620.90 / 2,701.27 / 2,725.62 | 2,732.52 ms |
| `L5` 并行纯分叉 | `rw`, `K=16` | 3 | 2,816.44 | **5.68 sandboxes/s** | 2,679.96 / 2,804.41 / 2,834.40 | 2,856.46 ms |
| `L5` 并行纯分叉 | `ro`, `K=1` | 3 | 2,591.21 | 0.39 sandboxes/s | 2,590.69 / — / — | 2,650.31 ms |
| `L5` 并行纯分叉 | `ro`, `K=4` | 3 | 2,568.60 | 1.56 sandboxes/s | 2,494.77 / 2,588.90 / 2,610.69 | 2,616.14 ms |
| `L5` 并行纯分叉 | `ro`, `K=8` | 3 | 2,665.75 | 3.00 sandboxes/s | 2,595.14 / 2,660.44 / 2,673.47 | 2,676.80 ms |
| `L5` 并行纯分叉 | `ro`, `K=16` | 3 | 2,811.23 | **5.69 sandboxes/s** | 2,681.55 / 2,790.60 / 2,806.28 | 2,808.84 ms |
| `L6` 并发热提交 | `K=1` | 5 | 1,067.98 | 0.94 commits/s | 1,067.34 / 1,127.78 / 1,138.14 | 0.07× 额外等待 |
| `L6` 并发热提交 | `K=2` | 3 | 1,259.25 | 1.59 commits/s | 1,206.15 / 1,354.89 / 1,380.63 | 0.30× 额外等待 |
| `L6` 并发热提交 | `K=4` | 3 | 1,656.40 | 2.41 commits/s | 1,400.12 / 1,658.64 / 1,662.83 | 0.56× 额外等待 |
| `L6` 并发热提交 | `K=8` | 3 | 2,164.55 | **3.70 commits/s** | 1,830.76 / 2,158.86 / 2,180.25 | 1.05× 额外等待 |

- **行为与语义不变量校验（`13 / 13` 全部通过）**：`ro_zero_shutdown_flush`（8 次只读销毁 `delta=0`）、`host_fs_sees_upper`、`pinned_commit_immutable`、`transient_upper_visible`（未提交写入经 `sandbox rm` → 重启后 SHA-256 一致）、`commit_sha256_verified`（`subfile_patch` SHA-256 严格一致）、`cold_commit_clears_upper`（18/18 清理 Upper）、`incremental_ext4_replay_active`（**`incremental=36`，`full_fallback=0`**）、`l3a_no_drift`（`1.06×`）、`pure_fork_no_flush`（`flush_delta=0` 且子沙箱与父未提交状态完全隔离）、`l3c_auto_flush_visible`（`531.30 ms`）、`l6_concurrent_commits_unique`、`zero_leak_hygiene`、`pg_pool_no_starvation`（等待 `0.169 s`）。
- **核心结论**：`#360` 增量 ext4 解析与 `#361` 批量树操作使 500 文件 + 16 MiB 热提交（`agent_medium`）P50 从旧版 `4,226 ms` 大幅降至 **`1,622.37 ms`（快 `2.6×`）**，冷分支提交仅 **`557.18 ms`**；卷创建降至 **`178.94 ms`**；分支创建、启动与提交在 `D=1..50` 和 `B=1..200` 保持严格 O(1) 平稳，16 路并行纯分叉扩展 **`15.4×`** 至 **`5.69 sandboxes/s`**。

---

### 套件 6：Bowl 零拷贝与 CoW 物理存储效率测试（`storage/run.py`）

基准工作区 `W-Repo` 逻辑大小：**`1,724.95 MiB`**（`1,808,740,527 B`，含预置 `prism-venv` 与 CPU PyTorch）。裸盘 ext4 `cp -a` 实测锚点（`S0`，针对 `137.65 MiB` `/workspace` 子目录）：`N=1` 耗时 `682.1 ms`，`N=10` 耗时 `5,877.7 ms`（均摊 `587.8 ms`/份，占用 `1,376.53 MiB`）。

#### S1. 1 对 N 纯零拷贝扇出（0% 用户写入）

| 对照组 | 分叉数（N） | 逻辑总容量（MiB） | Δ `objects/`（MiB） | Δ `branch-deltas/`（MiB） | Δ 数据（MiB） | Δ PG（MiB） | Δ 缓存（MiB） | 单分叉数据增量（KiB） | 零拷贝压缩比 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `branch_only`（纯分支） | 10 | 18,974.44 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.0 | **11.00×** |
| `branch_only`（纯分支） | 50 | 87,972.42 | 0.00 | 0.00 | 0.00 | 0.01 | 0.00 | 0.0 | **51.00×** |
| `branch_only`（纯分支） | 100 | 174,219.89 | 0.00 | 0.00 | 0.00 | 0.02 | 0.00 | **0.0** | **101.00×** |
| `sandbox_pinned_commit_ro`（钉选只读沙箱） | 10 | 18,974.44 | 0.00 | 0.00 | 0.00 | 0.02 | 0.00 | 0.0 | **11.00×** |
| `sandbox_pinned_commit_ro`（钉选只读沙箱） | 50 | 87,972.42 | 0.00 | 0.00 | 0.00 | 0.06 | 0.00 | 0.0 | **51.00×** |
| `sandbox_pinned_commit_ro`（钉选只读沙箱） | 100 | 174,219.89 | 0.00 | 0.00 | 0.00 | 0.06 | 0.00 | **0.0** | **101.00×** |
| `sandbox_rw_live`（可写活沙箱） | 10 | 18,974.44 | 0.00 | 0.55 | 0.55 | 0.00 | 0.00 | 56.0 | **11.00×** |
| `sandbox_rw_live`（可写活沙箱） | 50 | 87,972.42 | 0.00 | 2.73 | 2.73 | 0.05 | 0.00 | 56.0 | **50.92×** |
| `sandbox_rw_live`（可写活沙箱） | 100 | 174,219.89 | 0.00 | **5.48** | **5.48** | 0.14 | 0.00 | **56.1** | **100.68×** |
| `sandbox_rw_after_rm`（可写沙箱销毁后） | 100 | 174,219.89 | 0.00 | 0.01 | 0.01 | 0.17 | 0.00 | **0.1** | **101.00×** |

#### S2. 1 对 N 部分修改扇出 — 三态生命周期（运行中未提交 → 停机刷盘 Upper → 提交静默）

| 写入模式 | N | 实际修改（MiB） | 整文件 CoW 基线（MiB） | 运行中 Δ 数据（MiB） | 刷盘 Upper Δ `objects/` / Δ `deltas/`（MiB） | 提交后 Δ `objects/`（MiB） | 提交后 Δ PG（MiB） | 提交后零拷贝比 | 对比整文件 CoW 节省 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `append`（向 `64 MiB` 追加 `1 MiB`） | 10 | 10.00 | 2,374.95 | 10.78 | 10.04 / 0.00 | 47.41 | 0.02 | **10.71×** | **1.34×** |
| `append`（向 `64 MiB` 追加 `1 MiB`） | 50 | 50.00 | 4,974.95 | 53.95 | 50.19 / 0.00 | 237.08 | 0.11 | **44.86×** | **2.54×** |
| `partial_overwrite`（`4 KiB` 中段覆写 + 20 文件） | 10 | 0.06 | 2,366.19 | 2.86 | 1.44 / 0.00 | 38.82 | 0.01 | **10.76×** | **1.34×** |
| `partial_overwrite`（`4 KiB` 中段覆写 + 20 文件） | 50 | 0.29 | 4,931.15 | 14.32 | 7.23 / 0.00 | 194.12 | 0.21 | **45.84×** | **2.57×** |
| `new_small_files`（新建 `100 × 4 KiB`） | 10 | 3.91 | 1,728.86 | 5.08 | 3.95 / 0.00 | 41.36 | 0.02 | **10.74×** | 0.98× |
| `new_small_files`（新建 `100 × 4 KiB`） | 50 | 19.53 | 1,744.48 | 25.46 | 19.71 / 0.00 | 206.81 | 0.18 | **45.55×** | 0.90× |
| `delete_recreate`（删改重建 50 文件） | 10 | 2.93 | 1,727.88 | 5.23 | 2.97 / 0.00 | 40.34 | 0.02 | **10.75×** | 0.98× |
| `delete_recreate`（删改重建 50 文件） | 50 | 14.65 | 1,739.60 | 26.21 | 14.82 / 0.00 | 201.72 | 0.18 | **45.66×** | 0.90× |

#### S3 & S4. 深度 Agent 检查点链（`G = 50` 代）与两阶段 `PendingDeleteGrace` 空间回收

| 代数（Generation） | 累计修改量（MiB） | 逻辑总容量（MiB） | Δ `objects/`（MiB） | Δ PG（MiB） | Δ 缓存（MiB） | 单检查点均摊数据（MiB） | 零拷贝压缩比 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.70 | 18,975.15 | 38.25 | -0.08 | 0.00 | 4.06 | **10.75×** |
| 20 | 1.41 | 36,225.35 | 76.50 | -0.07 | 0.00 | 4.00 | **20.07×** |
| 30 | 2.11 | 53,475.54 | 114.77 | -0.03 | 0.00 | 3.97 | **29.00×** |
| 40 | 2.82 | 70,725.74 | 153.08 | 0.02 | 0.00 | 3.96 | **37.55×** |
| **50** | **3.52** | **87,975.94** | **191.42** | **0.08** | **0.00** | **3.95** | **45.76×** |

| 裁剪规模 | 裁剪耗时（s） | 宽限等待（s） | 阶段 1（`t=0`）待删行 / 即时回收 | 阶段 2（宽限期后）待删行 / 最终回收 | Δ `objects/` 前 → 后（MiB） | 完全排空 |
| :--- | ---: | ---: | :--- | :--- | ---: | :--- |
| 45 / 51（保留 6 分支） | 2.14 | 32.00 | `45` 行 / 168.09 MiB（87.8%） | `0` 行 / 171.82 MiB（**89.8%**） | 191.42 → 19.60 | `True` |

- **行为与语义不变量校验（`5 / 5` 全部通过）**：`s2_sha256_integrity`（`append` / `partial_overwrite` 提交后校验与 `main` 隔离均通过）、`s2_zero_residual_deltas`（所有模式 `sandbox rm` 与冷提交后 `branch-deltas/` 残余均为 `0 B`）、`s4_grace_held_then_reclaimed`（验证 30s 宽限期保护后彻底清零回收 `89.8%`）、`s4_surviving_checkpoint_intact`（保留检查点 `s3-ckpt-5` SHA-256 完整）、`storage_zero_leak_hygiene`（`active_sandboxes=0`，`remaining_delta_files=0`）。

---

### 套件 7：AI 研究与 Coding Agent POSIX 工作流（`prism`）

> **测试范围与说明**：在 **Bowl Sandbox**（`8 vCPU / 16 GiB RAM`，`ext4` over `vhost-user-blk`，生产默认 `BOWL_VOLUME_BLOCK_DIRECT_IO=false`）内运行 Meta [`facebookresearch/prism`](https://github.com/facebookresearch/prism)（`prism 0.1.0`，Tiers=`A B`，`repeats=3`，取 3 轮中位数）。由于 Bowl 卷为单沙箱块设备而非跨节点共享存储，默认跨节点的协调与 Swarm 场景均以 `same_node` 运行以验证单沙箱多进程并发与全部本地 ext4 POSIX 保证。
>
> **总览**：**`35` PASS · `0` FAIL · `1` SKIP**（全部 `36` 个 PRISM 场景中仅 Tier C `workflow.conda` 默认跳过）；**`8 / 8` 项 POSIX 语义属性零违例**。

#### Calibration（校准）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `selftest_sleep` | `selftest.sleep` | 1 | `sleep` | 989.39 ops/s | 1.00 ms | 1.02 ms | good | - | PASS |

#### Metadata（元数据）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `metadata_create` | `metadata.create` | 8 | `create` | 68,406.2 ops/s | 18.5 µs | 1.39 ms | good | - | PASS |
| `metadata_delete` | `metadata.delete` | 8 | `delete` | 483,574.3 ops/s | 8.9 µs | 24.4 µs | good | - | PASS |
| `metadata_list` | `metadata.list` | 8 | `list` | 9,634.7 ops/s | 829.0 µs | 891.0 µs | good | - | PASS |
| `metadata_mkdir` | `metadata.mkdir` | 8 | `mkdir` | 39,180.2 ops/s | 131.3 µs | 1.17 ms | good | - | PASS |
| `metadata_mkdir_tree` | `metadata.mkdir_tree` | 8 | `mkdir_tree` | 13,089.7 ops/s | 512.9 µs | 2.04 ms | good | - | PASS |
| `metadata_rename` | `metadata.rename` | 8 | `rename` | 355,172.5 ops/s | 14.3 µs | 40.7 µs | good | - | PASS |
| `metadata_stat` | `metadata.stat` | 8 | `stat` | 745,603.5 ops/s | 3.3 µs | 7.1 µs | good | - | PASS |

#### Data（数据通路）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `data_write` | `data.write` | 8 | `write-67108864` | 845.61 MiB/s | 602.12 ms | - | good | - | PASS |
| `data_read` | `data.read` | 8 | `read-67108864` | **5,772.23 MiB/s** | 50.20 ms | - | good | - | PASS |
| `fio_job` | `fio.job` | 1 | `read-throughput` | 382.36 MiB/s | 2.67 s | 3.41 s | good | - | PASS |
| | | | `write-throughput` | **1,679.96 MiB/s** | 425.72 ms | 2.06 s | good | | |
| | | | `read-iops` | 135.20 MiB/s | 240.12 ms | 295.70 ms | good | | |
| | | | `write-iops` | 129.43 MiB/s | 248.51 ms | 346.03 ms | good | | |
| | | | `read-and-write-80` | 453.88 MiB/s | 94.90 ms | 471.86 ms | good | | |

#### Research Workflow（研发与依赖工作流）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `workflow_copy_tree` | `workflow.copy_tree` | 4 | `copy` | 31.00 ops/s | 86.66 ms | - | good | - | PASS |
| `workflow_git_clone` | `workflow.git_clone` | 4 | `clone` | 10.02 ops/s | 290.90 ms | - | good | - | PASS |
| `workflow_python_import` | `workflow.python_import` | 4 | `import` | 10.94 ops/s | 363.22 ms | - | good | - | PASS |
| `workflow_tar` | `workflow.tar` | 4 | `tar` | 57.72 ops/s | 54.24 ms | - | good | - | PASS |
| `workflow_untar` | `workflow.untar` | 4 | `untar` | 11.68 ops/s | 295.32 ms | - | good | - | PASS |
| `workflow_conda` | `workflow.conda` | 4 | — | — | — | — | — | — | SKIP（Tier C 未启用） |

#### POSIX Guarantees（多进程并发 POSIX 保证）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `coord_append` | `coord.append` | 8 | `append` | 301,453.3 ops/s | 19.0 µs | 57.1 µs | good | PASS (1) | PASS |
| `coord_claim` | `coord.claim` | 8 | `claim` | 19,471.8 ops/s | 173.8 µs | 399.5 µs | good | PASS (1) | PASS |
| `coord_lock` | `coord.lock` | 8 | `lock` | 8,506.1 ops/s | 731.3 µs | 4.62 ms | good | PASS (1) | PASS |
| `coord_pingpong` | `coord.pingpong` | 8 | `pingpong` | 36,224.0 ops/s | 82.8 µs | 211.8 µs | degraded | PASS (1) | PASS |
| `coord_replace` | `coord.replace` | 8 | `replace` | 70,499.4 ops/s | 13.8 µs | 59.4 µs | good | PASS (3) | PASS |
| `coord_visibility` | `coord.visibility` | 8 | `visibility` | 2,066.4 ops/s | 30.0 µs | 76.7 µs | good | 1 obs | PASS |

#### Agent（Coding Agent 负载）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `agent_session` | `agent.session` | 1 | `startup` | 23.98 ops/s | 326.91 ms | - | good | - | PASS |
| | | | `steady` | **3,924.1 ops/s** | **1.88 ms** | 3.68 ms | good | | |
| | | | `cleanup` | 329.96 ops/s | 22.10 ms | - | good | | |
| `agent_tools` | `agent.tools` | 1 | `startup` | 23.98 ops/s | 143.18 ms | - | good | - | PASS |
| | | | `steady` | **119.45 ops/s** | **8.48 ms** | 179.11 ms | good | | |

#### Agent Swarm（多 Agent 协同负载）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `swarm_board` | `swarm.board` | 4 | `visibility` | 366.48 ops/s | 204.7 µs | - | good | PASS (2) | PASS |
| | | | `race` | 286.49 ops/s | 1.15 ms | - | good | | |
| | | | `race-publish` | 95.97 ops/s | 640.2 µs | - | good | | |
| `swarm_checkout` | `swarm.checkout` | 4 | `fork` | 9.35 ops/s | 289.56 ms | - | good | PASS (2) | PASS |
| | | | `commit` | 22.27 ops/s | 133.99 ms | - | good | | |
| | | | `read` | 269.41 ops/s | 3.35 ms | - | good | | |
| | | | `remove` | 54.76 ops/s | 21.50 ms | - | good | | |
| `swarm_eventlog` | `swarm.eventlog` | 4 | `append` | 3,000.0 ops/s | 15.1 µs | 29.6 µs | good | PASS (1) | PASS |
| | | | `seal` | 1.10 ops/s | 14.99 ms | - | good | | |
| | | | `poll` | 30.00 ops/s | 11.4 µs | 78.4 µs | good | | |
| | | | `query` | 1.00 ops/s | 1.54 ms | - | good | | |
| `swarm_publish` | `swarm.publish` | 4 | `publish` | 26.05 ops/s | 104.18 ms | - | good | PASS (1) | PASS |
| | | | `evaluate` | 7.34 ops/s | 106.45 ms | - | good | | |
| `swarm_sqlite` | `swarm.sqlite` | 4 | `txn` | **519.37 ops/s** | **1.49 ms** | 3.29 ms | good | PASS (1) | PASS |
| `swarm_state` | `swarm.state` | 4 | `update` | **6,761.4 ops/s** | 432.1 µs | 1.71 ms | good | PASS (3) | PASS |

#### Checkpoint（PyTorch / DCP 检查点，CPU 模式 `target_bytes=64MiB`）

| 用例 | 场景 | Ranks | 阶段 | 核心指标（中位数） | P50 | P99 | Timing | 语义校验 | 状态 |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | :--- | :--- |
| `checkpoint_torch_save` | `checkpoint.torch_save` | 4 | `save` | 590.24 MiB/s | 440.14 ms | - | good | - | PASS |
| `checkpoint_torch_load` | `checkpoint.torch_load` | 4 | `load` | **1,448.41 MiB/s** | 57.66 ms | - | good | - | PASS |
| `checkpoint_dcp_save` | `checkpoint.dcp_save` | 4 | `save` | 453.35 MiB/s | 558.66 ms | - | good | - | PASS |
| `checkpoint_dcp_load` | `checkpoint.dcp_load` | 4 | `load` | 935.15 MiB/s | 148.12 ms | - | good | - | PASS |
| `checkpoint_dcp_load_full` | `checkpoint.dcp_load_full` | 4 | `load` | 205.02 MiB/s | 195.06 ms | - | good | - | PASS |

#### PRISM POSIX 语义校验汇总（`semantics[]`，`8 / 8` 通过）

| 属性 | 本地 ext4 保证 | 校验总次数 | 违例数 | 结论 |
| :--- | :--- | ---: | ---: | :--- |
| `append_atomic` | 是 | 24,000 | **0** | PASS |
| `atomic_replace` | 是 | 26,596 | **0** | PASS |
| `close_to_open` | 是 | 7,608 | **0** | PASS |
| `fcntl_exclusion` | 是 | 14,400 | **0** | PASS |
| `flock_exclusion` | 是 | 36 | **0** | PASS |
| `no_estale` | 是 | 26,415 | **0** | PASS |
| `rename_exclusive` | 是 | 2,400 | **0** | PASS |
| `visible_within_timeout` | 否（观测项） | 2,658 | **0** | PASS |
