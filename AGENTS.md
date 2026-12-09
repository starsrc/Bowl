# Bowl 仓库开发与测试规范

## 1. 单 Go 模块与离线容器构建

本仓库采用单一根 Go 模块 `github.com/starsrc/bowl`：

| 目录路径 | 说明 |
| --- | --- |
| `cmd/bowld`、`cmd/bowl`、`cmd/bowl-guest` | 三二进制入口：宿主机守护进程、轻薄 CLI 与 Guest 挂载代理 |
| `internal/disk`、`internal/syncer`、`internal/blk` | 统一盘内核（每盘独立 Pebble、派生目录、五态生命周期与单盘 `syncGate`）、S3 同步与 Linux ublk 驱动 |
| `internal/api/{storage,hostuds}`、`internal/config` | 控制面 ConnectRPC 服务层、宿主机 UDS 挂载/块设备 API 与配置解析 |
| `internal/{fsmodel,vfs,wschan,guestfs}` | 无盘引擎依赖的共享文件系统模型、FUSE/VFS、工作区通道与 Guest 挂载实现 |
| `internal/{cli,rpc,version,hostuds}` | `bowl` CLI、ConnectRPC 客户端、版本信息与纯标准库宿主机 UDS 客户端 |
| `gen/`、`deploy/`、`test/` | 共享 Protobuf/Connect 生成代码、容器部署编排（`deploy/bowld.Dockerfile`）、跨服务 E2E 与基准测试套件 |

- **强制关闭 Workspace**：`Taskfile.yml` 与 `.githooks/pre-commit` 默认设置 `GOWORK=off`，确保主仓与 `.worktrees/*` 构建行为一致，禁止引入或依赖 `go.work` 掩盖模块依赖问题。
- **Vendor 容器构建**：根目录 `vendor/` 已加入 `.gitignore`，容器构建与测试前由 `task vendor` 自动更新（`go mod vendor`）。修改依赖或 `gen/` 后需同步执行 `task tidy`。
- **单栈 Compose 约束**：`Taskfile.yml` 固定 `COMPOSE_PROJECT_NAME=bowl`，本机仅运行一套容器栈（默认 `deploy/dev/docker-compose.yaml`）。
- **构建时版本注入**：`internal/version` 中的 `Version`、`Commit`、`BuildDate` 为包级变量（未注入时默认 `Version=0.1.0`，`Commit`/`BuildDate` 自动回退读取 `runtime/debug.ReadBuildInfo` 中的 VCS 元数据）。本地编译与容器构建均可通过 `-ldflags` / `--build-arg` 注入（保留符号表，不加 `-s -w`）：
  - 本地编译：`GOWORK=off go build -trimpath -ldflags "-X github.com/starsrc/bowl/internal/version.Version=0.2.0 -X github.com/starsrc/bowl/internal/version.Commit=$(git rev-parse --short HEAD) -X github.com/starsrc/bowl/internal/version.BuildDate=$(date -u +%Y-%m-%dT%H:%M:%SZ)" ./cmd/bowld`（同样适用于 `./cmd/bowl` 与 `./cmd/bowl-guest`）。
  - 容器构建：`docker build -f deploy/bowld.Dockerfile --build-arg VERSION=0.2.0 --build-arg COMMIT=$(git rev-parse --short HEAD) --build-arg BUILD_DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ) .`。

## 2. 生成文件禁止手改

以下产物由工具链确定性生成，**严禁手动编辑**：

| 禁止手改路径 | 生成方式 | 源定义 |
| --- | --- | --- |
| `gen/**` | `task buf:generate` | `proto/storage/v1/storage.proto`、`buf.gen.yaml` |

## 3. 测试与质量守门

- **常规 Go 测试**：
  - `task test`：运行全部非特权 `internal/...` 与 `cmd/...` 单元测试（跳过需 `fuse_e2e` 构建标签的 Linux `/dev/fuse` 测试）。
  - `task test:storage`：仅运行 `internal/disk`、`internal/config`、`internal/api` 与 `cmd/bowld` 单元测试。
  - `task test:e2e`：启动 `storage-service`（`bowld`）容器并运行根模块 `test/e2e/` 跨服务集成测试。
- **Linux FUSE 测试（Docker 容器内执行）**：
  - `task test:vfs`：在带 `/dev/fuse` 与 `SYS_ADMIN` 权限的测试容器内使用 `-tags=fuse_e2e` 运行 `./internal/vfs/...` 单元测试与真实 Linux `/dev/fuse` 集成测试。
  - `task test:client`：在 `bowl-client-test` Linux 容器内构建 `GOOS=linux CGO_ENABLED=0` 的 `bowl` 二进制并运行 CLI/RPC/hostuds 单元测试。
  - `task test:client:e2e`：在带 `/dev/fuse` 与 `SYS_ADMIN` 权限的测试容器内编译 `bowld`、`bowl`、`bowl-guest` 并运行 `./test/e2e/fuse/...` 黑盒 FUSE 测试。
- **手写 Go 文件零注释约束**：
  - 所有手写 `.go` 文件禁止包含注释（含行注释、块注释与 `//nolint:` 指令），仅允许位于第 1 列的合法 `//go:` 编译器指令（如 `//go:build`，由 `gocheckcompilerdirectives` 校验）。生成文件（带 `// Code generated ... DO NOT EDIT.` 头）自动跳过。
  - 通过清晰命名、类型与函数拆分表达意图；无法避免的静态检查豁免统一写入 `.golangci.yml`，不得在 Go 源码中写 `//nolint:`。
- **静态检查、格式化与 Git Hook**：
  - 执行 `task hooks:install` 配置 `git config core.hooksPath .githooks`。
  - `.githooks/pre-commit` 按暂存区变更按需执行只读检查：`buf lint`、`buf format -d --exit-code`、Go 无注释检查（`ast-grep` 规则 `.githooks/nocomments.yml`）、`golangci-lint fmt --diff` 及对应包的 `golangci-lint run`（覆盖 `./cmd/...` 与 `GOOS=linux CGO_ENABLED=0` 交叉检查）。
  - 手动全量检查执行 `task lint`（包含只读格式检查，不改写工作区文件）；本地一键格式化执行 `task fmt`（就地运行 `buf format -w` 与 `golangci-lint fmt`）。

## 4. 契约同步

- 修改 `proto/` 后须依次执行：`task buf:format`（或 `task fmt`）→ `task buf:lint` → `task buf:generate`。

## 5. 发布构建与本地验证

- **本地交叉编译与校验和验证**：
  - `task release:build VERSION=v0.1.0`：以 `GOWORK=off CGO_ENABLED=0 -trimpath` 与 `-ldflags "-X github.com/starsrc/bowl/internal/version.Version=<VERSION>"` 交叉编译全部三二进制（`bowld` 与 `bowl-guest` 覆盖 `linux/amd64`、`linux/arm64`；`bowl` 覆盖 `linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`），打包至 `dist/*.tar.gz` 并生成 `dist/checksums.txt`。
  - `task release:checksums`：重新生成 `dist/checksums.txt`（优先使用 `sha256sum`，macOS 自动回退 `shasum -a 256`）。
- **GitHub Actions 自动发布**：
  - 推送符合 SemVer 规范的标签（`v*.*.*`）将触发 `.github/workflows/release.yml`，自动构建全部归档、生成 `checksums.txt` 与 SLSA 构建来源证明（`actions/attest-build-provenance`）、创建 GitHub Release，并向 `ghcr.io/starsrc/bowl-storage` 推送多架构（`linux/amd64`、`linux/arm64`）容器镜像及其摘要证明。
  - 可通过 `workflow_dispatch` 手动触发 dry-run 验证标签校验与全矩阵交叉编译（不发布 Release 与容器镜像）。
