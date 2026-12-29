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
  <a href="#三个核心概念">核心概念</a> ·
  <a href="#构建与运行">构建与运行</a> ·
  <a href="#快速体验">快速体验</a> ·
  <a href="#组成部分与运行环境">运行环境</a> ·
  <a href="#更多资料">更多资料</a> ·
  <a href="#社区与协议">社区</a>
</p>

## 为什么做 Bowl

AI Agent、代码执行器和自动化流水线需要可复现的运行环境与持久化工作区，并能够按需创建、分支、对比和共享文件状态。

如果自行拼装容器镜像仓库、可组合工具层、只读 rootfs 镜像以及类 Git 的持久化文件系统，系统会迅速变得复杂脆弱。Bowl 将这些存储与环境原语收敛为一套自包含的控制面守护进程（`bowld`）与命令行工具（`bowl`）。

## 三个核心概念

理解下面三个概念，就理解了当前 Bowl 的存储与环境平面：

| 概念 | 是什么 | 你能做什么 |
| --- | --- | --- |
| **层（Layer）** | 标准 OCI 1.1 Artifact 或容器镜像（`rootfs` / `tool` / `data`），基于内容寻址本地缓存去重，强制校验路径、安全与 ABI 契约。 | `bowl layer pull / ls / inspect / pack / extract / push / export / prune` |
| **环境（Environment / `env`）** | 版本化 rootfs 配方，将 `rootfs` + `tool` + `data` 组合为不可变、零拷贝的只读 ext4 镜像（支持发布、激活、回滚与运行环境 `PATH`/`ENV` 合并）。 | `bowl env create / ls / inspect / publish / versions / activate / prepare / prune / rm` |
| **卷（Volume）** | 持久化可变工作区，内置分支、提交、差异对比、路径感知三路合并、配额、挂载租约与宿主机文件直读直写，面向文件级 FUSE 挂载设计。 | `bowl volume create / ls / branch / commit / log / diff / merge / fs / quota / mounts` |

层负责分发不可变积木，环境负责版本化组合只读 rootfs 镜像，卷负责承载持久化可变状态与历史演进。

## 构建与运行

从源码构建需要 Go `1.26.5` 与外部 PostgreSQL 实例（`bowld` 启动时会自动执行数据库迁移）：

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
./bin/bowld --data-dir ./data
```

`bowld` 会依次自动查找 `./bowl.yaml`、`$HOME/.config/bowl/bowl.yaml` 与 `/etc/bowl/bowl.yaml`（完整统一配置模板见 [bowl.example.yaml](./bowl.example.yaml)，`bowld` 与 `bowl` 共用同一份配置）。

## 快速体验

另开终端确认服务就绪，并拉取一个基础 OCI 层：

```bash
./bin/bowl health
./bin/bowl layer pull alpine:latest
```

创建一个版本化环境配方（默认发布并激活 `v1`），随后预热其只读 ext4 镜像：

```bash
./bin/bowl env create py-dev --rootfs oci://docker.io/library/alpine:latest
./bin/bowl env prepare py-dev
```

发布新版本或随时回滚到任意历史版本：

```bash
./bin/bowl env publish py-dev --rootfs oci://docker.io/library/alpine:latest --layer local://uv:0.6.12 --activate -m "add uv"
./bin/bowl env versions py-dev
./bin/bowl env activate py-dev 1
```

创建持久化可变卷，直接从宿主机读写文件、封存不可变提交，并零拷贝创建分支与对比差异：

```bash
./bin/bowl volume create --name workspace
./bin/bowl volume fs write <vol-id> /notes.txt <<< "hello bowl"
./bin/bowl volume commit <vol-id> -m "initial notes"
./bin/bowl volume branch create <vol-id> exp main
./bin/bowl volume fs ls <vol-id> / --ref exp
./bin/bowl volume diff <vol-id> main exp
```

从已提交的卷直接抽取可复用的 `bowl.layer/v1` OCI 1.1 Artifact（支持 `whole` / `subpath` / `diff` 三种模式），并推送或离线导出：

```bash
./bin/bowl layer extract <vol-id> --ref main --mode subpath --subpath /workspace/skills --kind data --name skills --version 1.0.0
./bin/bowl layer export local://skills:1.0.0 ./skills-1.0.0.oci.tar
```

清理不再引用的缓存环境镜像、解包 Blob 与本地 OCI Layer：

```bash
./bin/bowl env prune
./bin/bowl layer prune
```

## 组成部分与运行环境

| 程序 | 运行位置 | 源码目录 |
| --- | --- | --- |
| `bowld` | 宿主机守护进程（控制面 `/v1/` HTTP API、环境镜像存储、OCI 层缓存与版本化卷引擎） | `cmd/bowld` |
| `bowl` | 宿主机命令行客户端（与 `bowld` 共用 `bowl.yaml`） | `cmd/bowl` |

`bowld` 依赖外部 **PostgreSQL** 存储元数据（包含 `fstree`、`volume`、`layer`、`env` 四个 schema，启动时自动迁移）与本地 `--data-dir` 目录存放不可变对象、OCI 层 Blob 及只读 ext4 元数据缓存，当前不内置 SQLite 或 S3 后端。控制面 `/v1/` 接口默认通过本地 Unix Socket（`/tmp/bowl/bowld.sock`，权限 `0600`）提供且不内置鉴权，如需开启 TCP 监听请置于受控内网或鉴权网关之后。

## 更多资料

- [Architecture/README.md](./Architecture/README.md) — 内部模块依赖图（严格 DAG）与边界说明（EN）
- [Architecture/layer-spec.md](./Architecture/layer-spec.md) — `bowl.layer/v1` OCI 1.1 Layer 权威规范（EN）
- [openapi.yaml](./openapi.yaml) — 控制面 `/v1/` HTTP API 的 OpenAPI 3.1 规范
- [bowl.example.yaml](./bowl.example.yaml) — `bowld` 与 `bowl` 共用的完整统一配置模板
- [tests/benchmark/README_ZH.md](./tests/benchmark/README_ZH.md) — 历史基准测试方法与报告（[English](./tests/benchmark/README.md)）

## 社区与协议

欢迎加入 [Telegram 交流群](https://t.me/ai_infra_bowl) 讨论架构与使用问题，或在 [GitHub Issues](https://github.com/starsrc/Bowl/issues) 提交反馈与建议。

本项目基于 [MIT License](./LICENSE) 开源。
