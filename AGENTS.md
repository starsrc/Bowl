# Bowl 仓库开发与测试规范

## 1. 单 Go 模块与独立 BuildKit 容器构建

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
- **独立 BuildKit 容器构建**：根目录 `vendor/` 保持在 `.gitignore` 中且容器构建不再依赖 `vendor/`。`deploy/bowld.Dockerfile` 与 `test/benchmark/Dockerfile.bench` 使用 BuildKit 缓存挂载（`/go/pkg/mod`、`/root/.cache/go-build`）和 `-mod=readonly` 直接在干净检出上构建（如 `docker build -f deploy/bowld.Dockerfile .`、`docker compose -f deploy/prod/docker-compose.yaml build storage-service` 或 `task build:storage`）。默认 `GOPROXY=https://proxy.golang.org,direct`，受限网络可通过 `--build-arg GOPROXY=https://goproxy.cn,direct` 覆盖（例如 `docker build --build-arg GOPROXY=https://goproxy.cn,direct -f deploy/bowld.Dockerfile .` 或 `task build:storage -- --build-arg GOPROXY=https://goproxy.cn,direct`）。修改依赖或 `gen/` 后需同步执行 `task tidy`，可通过只读 `task tidy:check`（`GOWORK=off go mod tidy -diff`）校验模块整洁度。所有 Dockerfile 基础镜像均固定 `@sha256:` 摘要，升级基础镜像时使用 `docker buildx imagetools inspect <image:tag>` 获取最新多架构摘要并更新对应 `FROM` 行。
- **单栈 Compose 约束**：`Taskfile.yml` 固定 `COMPOSE_PROJECT_NAME=bowl`，本机仅运行一套容器栈（默认 `deploy/dev/docker-compose.yaml`）。
- **构建时版本注入**：`internal/version` 中的 `Version`、`Commit`、`BuildDate` 为包级变量（未注入时默认 `Version=0.1.0`，`Commit`/`BuildDate` 自动回退读取 `runtime/debug.ReadBuildInfo` 中的 VCS 元数据）。本地编译与容器构建均可通过 `-ldflags` / `--build-arg` 注入（保留符号表，不加 `-s -w`）：
  - 本地编译：`GOWORK=off go build -trimpath -ldflags "-X github.com/starsrc/bowl/internal/version.Version=0.2.0 -X github.com/starsrc/bowl/internal/version.Commit=$(git rev-parse --short HEAD) -X github.com/starsrc/bowl/internal/version.BuildDate=$(date -u +%Y-%m-%dT%H:%M:%SZ)" ./cmd/bowld`（同样适用于 `./cmd/bowl` 与 `./cmd/bowl-guest`）。
  - 容器构建：`docker build -f deploy/bowld.Dockerfile --build-arg VERSION=0.2.0 --build-arg COMMIT=$(git rev-parse --short HEAD) --build-arg BUILD_DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ) .`。

## 2. 生成文件禁止手改

以下产物由工具链确定性生成，**严禁手动编辑**：

| 禁止手改路径 | 生成方式 | 源定义 |
| --- | --- | --- |
| `gen/**` | `task buf:generate` | `proto/storage/v1/storage.proto`、`proto/compute/v1/compute.proto`、`buf.gen.yaml` |

## 3. 测试与质量守门

- **常规 Go 测试**：
  - `task test`：运行全部非特权 `internal/...` 与 `cmd/...` 单元测试（跳过需 `fuse_e2e` 构建标签的 Linux `/dev/fuse` 测试）。
  - `task test:race`：以 `-race -count=1` 运行全部非 `internal/disk` 的 `internal/...` 与 `cmd/...` 单元测试（动态通过 `go list` 过滤排除 `github.com/starsrc/bowl/internal/disk`，与 CI `unit-test` 竞态检测步骤保持一致）。
  - `task test:storage`：仅运行 `internal/disk`、`internal/config`、`internal/api` 与 `cmd/bowld` 单元测试。
  - `task test:e2e`：启动 `storage-service`（`bowld`）容器并运行根模块 `test/e2e/` 跨服务集成测试。
  - `task test:compute:e2e`：运行 `./test/e2e/compute/...` 全栈计算 E2E 测试（默认传递 `-tags=e2e`；部分计算 E2E 测试文件声明了 `//go:build e2e`，本地直接运行 `go test` 时需显式附加 `-tags=e2e`）。
- **Linux FUSE 测试（Docker 容器内执行）**：
  - `task test:vfs`：在带 `/dev/fuse` 与 `SYS_ADMIN` 权限的测试容器内使用 `-tags=fuse_e2e` 运行 `./internal/vfs/...` 单元测试与真实 Linux `/dev/fuse` 集成测试。
  - `task test:client`：在 `bowl-client-test` Linux 容器内构建 `GOOS=linux CGO_ENABLED=0` 的 `bowl` 二进制并运行 CLI/diffpatch/RPC/hostuds 单元测试。
  - `task test:client:e2e`：在带 `/dev/fuse` 与 `SYS_ADMIN` 权限的测试容器内编译 `bowld`、`bowl`、`bowl-guest` 并运行 `./test/e2e/fuse/...` 黑盒 FUSE 测试。
- **手写 Go 文件零注释约束**：
  - 所有手写 `.go` 文件禁止包含注释（含行注释、块注释与 `//nolint:` 指令），仅允许位于第 1 列的合法 `//go:` 编译器指令（如 `//go:build`，由 `gocheckcompilerdirectives` 校验）。生成文件（带 `// Code generated ... DO NOT EDIT.` 头）自动跳过。
  - 通过清晰命名、类型与函数拆分表达意图；无法避免的静态检查豁免统一写入 `.golangci.yml`，不得在 Go 源码中写 `//nolint:`。
- **静态检查、格式化与 Git Hook**：
  - 执行 `task hooks:install` 配置 `git config core.hooksPath .githooks`。
  - `.githooks/pre-commit` 严格保持离线与只读，按暂存区变更按需执行：`buf lint`、`buf format -d --exit-code`、离线 `buf breaking --against '.git#ref=HEAD'`、只读 `go mod tidy -diff`（`GOWORK=off`）、Go 无注释检查（`ast-grep` 规则 `.githooks/nocomments.yml`）、`golangci-lint fmt --diff` 及全模块 `golangci-lint run`（宿主机与 `GOOS=linux CGO_ENABLED=0` 均覆盖 `./internal/... ./cmd/... ./test/e2e/...`，并启用 `.golangci.yml` 中的 `e2e`、`fuse_e2e` 与 `ublk_e2e` build tags）。
  - 手动全量检查执行 `task lint`（只读，不改写工作区文件），依次运行 `task buf:lint`、`buf format -d --exit-code`、`task buf:breaking`（默认对比 `.git#branch=main`）、只读 `task buf:check-gen`（生成到临时目录并与 `gen/` 执行 `diff -ru`）、`task tidy:check`、`ast-grep`、`golangci-lint fmt --diff` 与宿主机/`GOOS=linux CGO_ENABLED=0` 全模块 `golangci-lint run`（同样启用 `e2e`、`fuse_e2e` 与 `ublk_e2e` build tags）；本地一键格式化执行 `task fmt`（就地运行 `buf format -w` 与 `golangci-lint fmt`）。
- **GitHub Actions CI 与本地 `task` 对等映射**（所有工作流均设置 `GOWORK=off` 与最小权限 `permissions: { contents: read }`，并在 PR 上自动取消旧运行）：
  - 快速 PR 门禁（`.github/workflows/ci.yml`，在 `push` 到 `main` 与 `pull_request` 触发）：
    - `lint`：直接执行 `task lint`（依次运行全部 9 项静态检查：`task buf:lint`、`buf format -d --exit-code`、`task buf:breaking`、只读 `task buf:check-gen`（调用 `buf.gen.yaml` 远程插件校验 `gen/` 漂移）、`task tidy:check`、`ast-grep scan --report-style short -r .githooks/nocomments.yml .`、`golangci-lint fmt --diff`、宿主机原生与 `GOOS=linux CGO_ENABLED=0` 全模块 `golangci-lint run ./internal/... ./cmd/... ./test/e2e/...`）；工作流使用 `fetch-depth: 0` 并按触发事件动态传入 `BUF_BREAKING_AGAINST`（PR 对比 `.git#ref=${{ github.event.pull_request.base.sha }}`，`main` 推送存在前驱提交时对比 `.git#ref=${{ github.event.before }}`）。`.github/workflows/ci.yml` 在 `lint` 作业的 `env` 块中固定了 `buf`（`BUF_VERSION`）、`@ast-grep/cli`（`AST_GREP_VERSION`）与 `golangci-lint`（`GOLANGCI_LINT_VERSION`）的精确版本；本地使用 `task lint` 或 `.githooks/pre-commit` 复现 CI 失败时，请保持本地工具版本与这些固定版本一致。
    - `unit-test`：依次对应 `task test:race`（对全部非 `internal/disk` 包启用 `-race -count=1`）、独立无 `-race` 的 `go test -v -count=1 ./internal/disk`（`internal/disk` 含 Pebble 重载与 `internal/disk/slice4a_guard_test.go` 中的 `10ms` 延迟预算守卫，启用 `-race` 会导致超时或触发时序预算抖动，因此单独以非竞态模式运行）与 `task test:compute:e2e`（启用 `-race`，其中硬件依赖的 KVM 测试在标准 runner 上通过 `t.Skipf` 跳过）。
    - `python-bench-test`：对应 `task bench:test`。
    - `build-binaries`：验证 `GOOS=linux CGO_ENABLED=0` 下 `./cmd/bowld`、`./cmd/bowl`、`./cmd/bowl-guest` 静态二进制编译（与 `task test:client:e2e` 内构建步骤一致）。
  - 隔离容器 E2E 工作流（`.github/workflows/e2e.yml`，在 `push` 到 `main`、`pull_request`、每日定时 `schedule` 与 `workflow_dispatch` 触发，矩阵 `fail-fast: false`）：
    - `E2E (test:e2e)`：对应 `task test:e2e`（`deploy/dev/docker-compose.yaml` 启动 `storage-service`）。
    - `E2E (test:e2e:sync)`：对应 `task test:e2e:sync`（`--profile sync` 启动 MinIO）。
    - `E2E (test:client)`：对应 `task test:client`（`test/Dockerfile.test` 容器内构建并测试 CLI/diffpatch/RPC/hostuds）。
    - `E2E (test:client:e2e)`：对应 `task test:client:e2e`（`/dev/fuse` 权限容器内运行 `./test/e2e/fuse/...`）。
    - `E2E (test:vfs)`：对应 `task test:vfs`（`/dev/fuse` 权限容器内运行 `./internal/vfs/...`）。
    - `E2E (test:blk)`：对应 `task test:blk`（`seccomp=unconfined` 容器内运行 `./internal/blk/...`）。
  - 硬件依赖套件（`task test:blk:e2e` 需 `/dev/ublk-control`、KVM 测试需 `/dev/kvm`）不在 GitHub 托管 runner 范围内，在缺少设备时通过 `t.Skipf` 跳过。
  - **外部 Action 固定 40 位 Commit SHA**：与 Dockerfile `@sha256:` 摘要固定规则一致，`.github/workflows/*.yml` 中所有外部 Action `uses:` 均须固定完整 40 位十六进制 Commit SHA 并附带 `# vX.Y.Z` 版本注释（禁止引用可变主版本标签），由 `.github/dependabot.yml` 每周自动分组发起更新 PR。新增或手动升级 Action 时使用 `git ls-remote --tags https://github.com/<owner>/<repo>.git 'refs/tags/<tag>*'`（annotated tag 取 `^{}` 对应的提交 SHA，分支引用查 `refs/heads/<ref>`）解析目标提交，并在提交前执行 `grep -rn 'uses:' .github/workflows/ | grep -Ev '@[0-9a-f]{40} # v[0-9]+\.[0-9]+\.[0-9]+$'` 确认零未固定引用。

## 4. 契约同步

- 修改 `proto/` 后须依次执行：`task buf:format`（或 `task fmt`）→ `task buf:lint` → `task buf:breaking` → `task buf:generate`，推送前可用 `task buf:check-gen` 与 `task tidy:check`（或 `task lint`）验证生成代码与模块依赖无漂移。

## 5. 发布构建与本地验证

- **本地交叉编译与校验和验证**：
  - `task release:build VERSION=v0.1.0`：以 `GOWORK=off CGO_ENABLED=0 -trimpath` 与 `-ldflags "-X github.com/starsrc/bowl/internal/version.Version=<VERSION>"` 交叉编译全部三二进制（`bowld` 与 `bowl-guest` 覆盖 `linux/amd64`、`linux/arm64`；`bowl` 覆盖 `linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`），打包至 `dist/*.tar.gz` 并生成 `dist/checksums.txt`。
  - `task release:checksums`：重新生成 `dist/checksums.txt`（优先使用 `sha256sum`，macOS 自动回退 `shasum -a 256`）。
- **GitHub Actions 自动发布**：
  - 推送符合 SemVer 规范的标签（`v*.*.*`）将触发 `.github/workflows/release.yml`，自动构建全部归档、生成 `checksums.txt` 与 SLSA 构建来源证明（`actions/attest-build-provenance`）、创建 GitHub Release，并向 `ghcr.io/starsrc/bowl-storage` 推送多架构（`linux/amd64`、`linux/arm64`）容器镜像及其摘要证明。
  - `.github/workflows/release.yml` 与 CI/E2E 工作流一致，所有外部 Action 均固定为 40 位 Commit SHA（附 `# vX.Y.Z` 注释）并由 `.github/dependabot.yml` 每周自动维护更新，确保发布产物、容器镜像与来源证明不受上游标签篡改影响。
  - 可通过 `workflow_dispatch` 手动触发 dry-run 验证标签校验与全矩阵交叉编译（不发布 Release 与容器镜像）。
