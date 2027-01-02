# Bowl 沙箱基准测试套件（`tests/benchmark/`）

> 语言：[English](./README.md) | **简体中文**

本套件面向 **Bowl Firecracker 沙箱（纯 `env` rootfs，`NBD + COWDisk`）** 提供可复现的 Sandbox-Only 基准测试，基于原生 `Envfile` + `bowl layer build` + `bowl env apply` 构建测试环境。

---

## 1. 目录结构

```text
tests/benchmark/
├── README.md                  # 英文版架构与运行手册
├── README_ZH.md               # 中文版架构与运行手册（本文件）
├── run_all.sh                 # 顶层顺序编排脚本 -> SUMMARY.md 与 summary_status.json
├── infra/
│   ├── ssh_bench.sh           # 自建 Linux 宿主机 SSH 同步/执行/拉取脚本（默认：vm3）
│   └── aliyun_bench.sh        # 阿里云弹性裸金属拉起、同步、拉取与审计脚本
├── common/
│   ├── lib.sh                 # 公共库（bowld 启停、env 校验、sb_create/exec/rm、双层清缓存、环境信息采集）
│   ├── setup_host.sh          # 宿主机初始化（KVM、NBD/TUN/ip_forward、数据盘、Go/PG/Firecracker/vmlinux 与工具编译）
│   └── prepare_env.sh         # 编译 bowl 二进制、构建 local://bowl-agent:v1 与 bench:v1 并执行冒烟测试
├── pjdfstest/                 # 套件 1：POSIX 兼容性与耗时（Sandbox-Only）
├── fio/                       # 套件 2：吞吐、峰值 IOPS 与 QD1 延迟（Sandbox-Only，14 项负载）
└── mdtest/                    # 套件 3：OpenMPI 并发与串行元数据速率（Sandbox-Only，5 组负载）
```

---

## 2. 架构与测试卫生规范

1. **纯 `env` Rootfs（`NBD + COWDisk`）**：沙箱直接由 `bench:v1` 启动（默认 `8 vCPU / 16,384 MiB RAM / 64 GiB rootfs`），不挂载 Volume，不运行裸盘对照组。
2. **原生 `Envfile` 构建（`prepare_env.sh`）**：
   - 使用 `bowl layer build` 将静态编译的 `bin/bowl-agent` 打包为 `local://bowl-agent:v1`。
   - 通过 Firecracker `BuildExecutor` VM 执行 `ROOTFS <匹配宿主机发行版的 OCI 镜像> AS local://bench-rootfs:v1` + `RUN apt-get install ...`。
   - 通过 `TOOL AS local://bench-tools:v1` + `COPY` 打包宿主机编译的 `fio`、`mdtest`、`pjdfstest`，并执行 `bowl env apply bench v1`。
3. **严格有序的双层页缓存清理**：冷读与混合负载运行前，由 `drop_caches_sandbox` **先清理客体机页缓存**（`sync && echo 3 > /proc/sys/vm/drop_caches`），**再清理宿主机页缓存**（`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`）。

---

## 3. 执行流程

### 自建 SSH 主机（`vm3`）

```bash
# 1. 同步代码仓库至远端测试机（默认 BENCH_HOST=vm3）
./tests/benchmark/infra/ssh_bench.sh sync

# 2. 初始化宿主机并构建 bench:v1 环境（如需本地代理可设 BENCH_PROXY_PORT=7897）
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_env.sh"

# 3. 运行全部 3 项基准测试（或通过 SUITES="pjdfstest fio mdtest" 指定子集）
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 4. 将 JSON 与 Markdown 报告拉回 tests/benchmark/runs/<时间戳>-vm3/
./tests/benchmark/infra/ssh_bench.sh pull
```

---

## 4. 测试套件

| 套件 | 覆盖范围 | 输出文件 |
| :--- | :--- | :--- |
| `pjdfstest` | 在 `/bench/work/pjdfstest` 执行全量 POSIX 兼容性测试（`prove -rv /opt/bowl/tools/bench/pjdfstest/tests`） | `pjdfstest.json`、`pjdfstest.md` |
| `fio` | Group A/B/C 共 14 项负载：`O_DIRECT` 顺序与随机峰值吞吐/IOPS（`libaio` + `io_uring`）、QD1 4K 延迟（`end_fsync` 与 `fdatasync=1`）及 1M 缓冲顺序读写 | `fio.json`、`fio.md` |
| `mdtest` | 5 组 OpenMPI 元数据测试（扁平串行 `np=1`、独立目录并发 `np=8`、共享目录竞争 `np=8`、多级目录树 `np=8`、4 KiB 同步落盘 `-y` `np=8`） | `mdtest.json`、`mdtest.md` |
