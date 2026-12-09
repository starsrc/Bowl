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
- **Vendor 容器构建**：根目录 `vendor/` 已加入 `.gitignore`，容器构建与测试前由 `task vendor` 自动更新（`go mod vendor`）。修改依赖或 `gen/` 后需同步执行 `task tidy`，可通过只读 `task tidy:check`（`GOWORK=off go mod tidy -diff`）校验模块整洁度。
- **单栈 Compose 约束**：`Taskfile.yml` 固定 `COMPOSE_PROJECT_NAME=bowl`，本机仅运行一套容器栈（默认 `deploy/dev/docker-compose.yaml`）。

## 2. 生成文件禁止手改

以下产物由工具链确定性生成，**严禁手动编辑**：

| 禁止手改路径 | 生成方式 | 源定义 |
| --- | --- | --- |
| `gen/**` | `task buf:generate` | `proto/storage/v1/storage.proto`、`proto/compute/v1/compute.proto`、`buf.gen.yaml` |

## 3. 测试与质量守门

- **常规 Go 测试**：
  - `task test`：运行全部 `internal/...` 与 `cmd/...` 单元测试。
  - `task test:storage`：仅运行 `internal/disk`、`internal/config`、`internal/api` 与 `cmd/bowld` 单元测试。
  - `task test:e2e`：启动 `storage-service`（`bowld`）容器并运行根模块 `test/e2e/` 跨服务集成测试。
- **Linux FUSE 客户端测试（Docker 容器内执行）**：
  - `task test:client`：在 `bowl-client-test` Linux 容器内构建 `GOOS=linux CGO_ENABLED=0` 的 `bowl` 二进制并运行 CLI/RPC/hostuds 单元测试。
  - `task test:client:e2e`：在带 `/dev/fuse` 与 `SYS_ADMIN` 权限的测试容器内编译 `bowld`、`bowl`、`bowl-guest` 并运行 `./test/e2e/fuse/...` 黑盒 FUSE 测试。
- **手写 Go 文件零注释约束**：
  - 所有手写 `.go` 文件禁止包含注释（含行注释、块注释与 `//nolint:` 指令），仅允许位于第 1 列的合法 `//go:` 编译器指令（如 `//go:build`，由 `gocheckcompilerdirectives` 校验）。生成文件（带 `// Code generated ... DO NOT EDIT.` 头）自动跳过。
  - 通过清晰命名、类型与函数拆分表达意图；无法避免的静态检查豁免统一写入 `.golangci.yml`，不得在 Go 源码中写 `//nolint:`。
- **静态检查与 Git Hook**：
  - 执行 `task hooks:install` 配置 `git config core.hooksPath .githooks`。
  - `.githooks/pre-commit` 严格保持离线与只读，按暂存区变更按需执行 `buf lint`、离线 `buf breaking --against '.git#ref=HEAD'`、只读 `go mod tidy -diff`（`GOWORK=off`）、Go 无注释检查（`ast-grep` 规则 `.githooks/nocomments.yml`）及对应包的 `golangci-lint`（覆盖 `./cmd/...` 与 `GOOS=linux CGO_ENABLED=0` 交叉检查）。
  - 手动全量检查执行 `task lint`，依次运行 `task buf:lint`、`task buf:breaking`（默认对比 `.git#branch=main`）、只读 `task buf:check-gen`（生成到临时目录并与 `gen/` 执行 `diff -ru`）、`task tidy:check`、`ast-grep` 与 `golangci-lint`。

## 4. 契约同步

- 修改 `proto/` 后须依次执行：`task buf:lint` → `task buf:breaking` → `task buf:generate`，推送前可用 `task buf:check-gen` 与 `task tidy:check`（或 `task lint`）验证生成代码与模块依赖无漂移。
