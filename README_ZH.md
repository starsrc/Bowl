<p align="center">
  <a href="https://github.com/starsrc/Bowl">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="./.github/media/logo-dark.png">
      <img src="./.github/media/logo-light.png" alt="Bowl.dev" height="68">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Sandboxes and durable disks for AI.</strong><br/>
  面向 AI 与自动化任务的隔离沙箱和持久化磁盘——按需执行代码，在调用之间保留文件状态，并在整个技术栈间共享数据。
</p>

<p align="center">
  <a href="./README.md">English</a> · 中文 &nbsp;|&nbsp;
  <a href="#安装">安装</a> ·
  <a href="#四个核心概念">核心概念</a> ·
  <a href="#快速体验">快速体验</a> ·
  <a href="#性能">性能</a> ·
  <a href="#组成部分与运行环境">运行环境</a> ·
  <a href="#更多资料">更多资料</a> ·
  <a href="#社区与协议">社区</a>
</p>

## 为什么做 Bowl

AI Agent、代码执行器和自动化流水线需要大量随时拉起、彼此隔离的运行环境。但隔离只是第一步：真正让工作流连贯运转的，是能够跨调用保留文件状态、在尝试新方案前随时提交快照、同时分叉出多个平行实验，并在需要时安全地访问外部接口和暴露内部服务。

现实中往往要在两类工具之间妥协：轻量容器的隔离边界有限，传统虚拟机启动偏慢且磁盘难以像代码一样做分支与合并；如果自行拼装沙箱引擎、网络存储、出站代理和密钥管理，系统又会迅速变得复杂脆弱。

Bowl 把这些能力收敛为一套自包含的控制面与命令行工具。你只需面对四个清晰的概念，就能完成从拉取镜像、启动沙箱、保存与分叉磁盘状态，到控制出站策略和对外暴露端口的全部工作。

## 四个核心概念

理解下面四个概念，就理解了整个 Bowl：

| 概念 | 是什么 | 你能做什么 |
| --- | --- | --- |
| **镜像（Image）** | 标准 OCI 容器镜像，自动按层去重存储，作为沙箱根文件系统的只读起点。 | `bowl image pull / ls / tag / prune` |
| **卷（Volume）** | 独立于沙箱生命周期存在的持久化磁盘，内置分支、提交、差异对比、三路合并与配额；可在沙箱外直接读写。 | `bowl volume create / branch / commit / diff / merge / fs` |
| **沙箱（Sandbox）** | 基于卷的最新状态（`Latest`）或指定只读提交（`--commit`）启动的隔离运行环境，可反复销毁重建而不丢失磁盘数据，并支持基于新分支秒级派生子沙箱。 | `bowl sandbox create / exec / fork / rm` |
| **网络与密钥（Egress & Ingress）** | 默认拒绝的出站策略与代理层密钥注入（真实凭证不进入沙箱），以及通过子域名安全访问沙箱内监听的端口。 | `bowl egress policy / secret / audit`、`bowl sandbox ingress-token` |

镜像提供起点，卷承载持久与分支，沙箱负责隔离执行，网络与密钥守住进出边界。

## 性能

在自建嵌套 KVM 测试机（`vm3`，Xeon Gold 6530，virtio-blk `ext4`，单沙箱 `8 vCPU / 16 GiB RAM`，客体内核 `Linux 6.18.65`，Bowl `b4bdc73`，生产默认 `auto_flush=64MiB/10s` 与 `pending_delete_grace=30s`）的全量 **7 套件**实测基线上，全部 7 套件（含全部行为与语义不变量）**100% 通过**：

- **POSIX 兼容性与并发语义（`pjdfstest` + `prism`）**：`pjdfstest` 达成 **`8,799 / 8,799`** 项断言零失败、零回归通过（`256.37 s` 对比裸盘 `252.29 s`，`1.02×`）；Meta [`facebookresearch/prism`](https://github.com/facebookresearch/prism)（`prism 0.1.0`，3 轮中位数）全部 **`35 / 35`** 个可运行 AI 研究与 Coding Agent 场景通过（`workflow.conda` 默认跳过），**`8 / 8` 项 POSIX 并发语义属性**累计 **`104,113` 次校验零违例**（`agent.tools` `119.45 ops/s` / P50 `8.48 ms`、`agent.session` 稳态 `3,924.1 ops/s` / P50 `1.88 ms`、`swarm.sqlite` `519.37 txns/s` / P50 `1.49 ms`、`checkpoint.torch_load` `1,448.41 MiB/s`）。
- **零拷贝与 CoW 存储效率（`storage`，`5 / 5` 不变量通过）**：基于 `1,724.95 MiB` 基准根文件系统启动 **`100` 个并发可写活沙箱**（逻辑总容量 `174.22 GiB`），物理磁盘增量仅 **`5.48 MiB`**（单沙箱 **`56.1 KiB`**，零拷贝压缩比 **`100.68×`**；销毁后静置残余 `0.1 KiB` / `101.00×`；只读钉选沙箱与静置分支 `0.0 KiB` / `101.00×`）。50 路局部修改借助增量脏区段回放达到 **`44.86×–45.84×`** 提交后零拷贝效率且 `branch-deltas/` 残余 `0 B`；50 代检查点链单代均摊 `3.95 MiB`（`45.76×`），裁剪 45/51 分支在 `30s` 宽限期后干净回收 **`89.8%`** `objects/`（待删队列清零）。
- **吞吐、元数据与生命周期（`fio` / `mdtest` / `juicefs-bench` / `lifecycle`）**：`fio` 中已提交只读层 1M 冷顺序读达 **`2,094.07 MiB/s`**（裸盘 `33.3%`），32 GiB 缓冲顺序读达 **`5,205.40 MiB/s`**（裸盘 `90.4%`），随机 4K 冷读达 `49.9k IOPS`；`mdtest`（`np=8`）元数据 `stat` 达 **`4.57M–6.28M ops/s`**（裸盘 `209%–266%`），4 KiB 同步落盘小文件创建达 **`9,228.4 ops/s`**（裸盘 `131.5%`）；`juicefs bench`（`-p 8`）大文件读达 `31.55 GiB/s`（`100.4%`）、小文件读 `50.9k files/s`（`95.9%`）；`lifecycle`（`13 / 13` 不变量通过，增量 ext4 回放 `36 / 36` 次零全量回退）在 `D=50` 深度与 `B=200` 分支下严格 O(1) 平稳（分支创建 `~14–15 ms`、`exec true` `~21–22 ms`、`ro` 销毁 `203 ms`、80 MiB 后台自动刷盘 `531.30 ms` 宿主机可见、`K=16` 并行纯分叉 `5.69 sandboxes/s`）。

完整环境规范、全部 7 套件数据与一键复现脚本见[基准测试报告（中文）](./tests/benchmark/README_ZH.md)与 [Benchmark Report (EN)](./tests/benchmark/README.md)。

## 安装

在 64 位 Linux 宿主机（`x86_64` 或 `aarch64`）上，通过一行命令安装 Bowl 及 `bowl` CLI：

```bash
curl -fsSL https://raw.githubusercontent.com/starsrc/Bowl/main/install.sh | bash
```

[`install.sh`](./install.sh) 会按顺序完成以下步骤：

- **硬件与环境预检** — 在修改系统前优先检测 Linux（内核 `>= 4.14`）、CPU 架构（`x86_64` / `aarch64`）、KVM（`/dev/kvm`）、TUN/TAP（`/dev/net/tun`）及 eBPF 支持；不满足条件时立即失败并给出明确排查指引。
- **自动补齐缺失依赖** — 自动识别 `apt-get`、`dnf` 或 `yum` 并安装缺失系统包（`openssl` 等），同时下载安装 Firecracker `v1.11.0` + Jailer、客体内核 `vmlinux` 及本地 PostgreSQL（若已设置 `BOWL_DATABASE_URL` 则跳过本地数据库配置）。
- **安装 Bowl 与 `bowl` CLI** — 优先下载经 SHA256 校验的预编译 Release 二进制（`bowld`、`bowl`、`bowl-agent`）并安装至 `/usr/local/bin`（设置 `BOWL_FROM_SOURCE=1`、`BOWL_SRC_DIR` 或 `BOWL_REF` 时回退为源码编译），放置客体内核至 `/var/lib/bowl/vmlinux`、准备数据目录 `/var/lib/bowl/data`，并生成统一配置文件 `/etc/bowl/bowl.yaml`（如已存在则保留原配置）。

可传入 `--check-only`（`... | bash -s -- --check-only`）仅运行环境兼容性检测，或通过 `BOWL_DATABASE_URL` 连接已有 PostgreSQL（全部可选环境变量见 [`install.sh`](./install.sh)）。

### 从源码构建（或在 macOS 上使用 mock 模式）

如需从本地源码构建，或在 macOS 及无 KVM 环境的机器上以 `--driver mock` 体验控制面与卷命令：

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
export BOWL_EGRESS_MASTER_KEY="$(openssl rand -hex 32)"
./bin/bowld --data-dir ./data --driver mock
```

## 快速体验

安装完成后，直接启动守护进程（`bowld` 会自动加载 `/etc/bowl/bowl.yaml`，完整配置模板见 [bowl.example.yaml](./bowl.example.yaml)）：

```bash
sudo bowld
```

另开终端确认服务就绪，并拉取一个基础镜像（由于 `/tmp/bowl/bowld.sock` 权限为 `0600`，需与 `bowld` 相同用户身份执行 `bowl`，如使用 `sudo`）：

```bash
sudo bowl health
sudo bowl image pull alpine:latest
```

基于镜像一步创建持久化卷并启动沙箱，随后在沙箱内执行命令：

```bash
sudo bowl sandbox create --id demo --image alpine:latest
sudo bowl sandbox exec demo -- uname -a
```

查看卷 ID，将分支封存为不可变提交（即使 `demo` 正在运行中也会透明热提交），再基于新分支派生出一个平行沙箱继续实验，互不干扰：

```bash
sudo bowl volume ls
sudo bowl volume commit <vol-id> -m "initial change"
sudo bowl sandbox fork demo --branch exp --id demo-exp
```

即使不进入沙箱，也可以直接从宿主机查看或读写卷中的文件（写/删直接落入分支未提交工作层 Upper，不自动提交）；也可以通过 `--commit` 以只读模式挂载指定历史提交（省略 `--commit` 时默认挂载分支 `Latest` = `Lower + Upper`）：

```bash
sudo bowl volume fs ls <vol-id> /etc --ref main
sudo bowl sandbox create --volume <vol-id> --commit <commit-id>
```

演示结束后销毁沙箱。销毁时会将剩余磁盘改动同步刷入卷分支的未提交工作层（Upper），无需 Commit 即可在 `bowl volume fs` 与下次 `Latest` 挂载中立即看到；如需封存不可变版本或进行分支/分叉，先执行 `bowl volume commit <vol-id>` 即可：

```bash
sudo bowl sandbox rm demo-exp
sudo bowl sandbox rm demo
```

## 组成部分与运行环境

| 程序 | 运行位置 | 源码目录 |
| --- | --- | --- |
| `bowld` | 宿主机守护进程（控制面 API、沙箱管理与出站/入站代理） | `cmd/bowld` |
| `bowl` | 宿主机命令行客户端（与 `bowld` 共用 `bowl.yaml`） | `cmd/bowl` |
| `bowl-agent` | 沙箱客体机内代理（负责命令执行、快照配合与入站端口桥接） | `cmd/bowl-agent` |

构建全部组件需要 Go `1.26.5`（客体代理通过 `CGO_ENABLED=0 GOOS=linux go build -o ./bin/bowl-agent ./cmd/bowl-agent` 编译并打包进客体根文件系统）。`bowld` 依赖外部 **PostgreSQL** 存储元数据（启动时自动执行迁移）与本地 `--data-dir` 目录存放对象与块数据，当前不内置 SQLite 或 S3 后端。真实沙箱运行时与出站网络隔离仅支持 **Linux**，并依赖 KVM（`/dev/kvm`）、Firecracker（可选 Jailer）与客体内核 `vmlinux`；在 macOS 等非 Linux 平台上，`--driver auto` 会自动回退为 `mock` 驱动用于接口开发，文件读写可使用 `bowl volume fs`。控制面 `/v1/` 接口默认通过本地 Unix Socket（`/tmp/bowl/bowld.sock`）提供且不内置鉴权，如需开启 TCP 监听请置于受控内网或鉴权网关之后；入站路由表保存在内存中（重启 `bowld` 会停止运行中沙箱并清空路由），OCI 镜像拉取目前仅支持匿名仓库。

## 更多资料

- [openapi.yaml](./openapi.yaml) — 控制面 `/v1/` HTTP API 的 OpenAPI 3.1 规范
- [bowl.example.yaml](./bowl.example.yaml) — `bowld` 与 `bowl` 共用的完整统一配置模板
- [Architecture/README.md](./Architecture/README.md) — 内部模块依赖图与边界说明（EN）
- [tests/benchmark/README_ZH.md](./tests/benchmark/README_ZH.md) — 可复现基准测试套件与完整报告（[English](./tests/benchmark/README.md)）

## 社区与协议

欢迎加入 [Telegram 交流群](https://t.me/ai_infra_bowl) 讨论架构与使用问题，或在 [GitHub Issues](https://github.com/starsrc/Bowl/issues) 提交反馈与建议。

本项目基于 [MIT License](./LICENSE) 开源。
