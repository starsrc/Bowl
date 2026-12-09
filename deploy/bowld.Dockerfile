# syntax=docker/dockerfile:1

# ==============================================================================
# Build Stage
# ==============================================================================
FROM --platform=$BUILDPLATFORM golang:1.26-alpine3.24@sha256:dde8e0cba37b3c6306a9b1a45c66edf82189af16c2c1a0cb33f7c59babb2e2f8 AS builder

RUN apk --no-cache add ca-certificates tzdata git

ARG TARGETOS=linux
ARG TARGETARCH
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
ENV GOWORK=off

WORKDIR /src

# 复制统一根模块描述并利用 BuildKit 缓存下载模块依赖
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    GOWORK=off go mod download

COPY gen ./gen
COPY internal ./internal
COPY cmd ./cmd

ARG VERSION=0.1.0
ARG COMMIT=
ARG BUILD_DATE=

# 编译静态二进制文件（CGO_ENABLED=0，-mod=readonly，保留符号表支持 pprof 在线剖析）
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOWORK=off CGO_ENABLED=0 GOOS="${TARGETOS:-linux}" GOARCH="${TARGETARCH:-$(go env GOARCH)}" go build \
    -mod=readonly \
    -trimpath \
    -ldflags "-X github.com/starsrc/bowl/internal/version.Version=${VERSION} -X github.com/starsrc/bowl/internal/version.Commit=${COMMIT} -X github.com/starsrc/bowl/internal/version.BuildDate=${BUILD_DATE}" \
    -o /bin/bowld \
    ./cmd/bowld

# ==============================================================================
# Production Runtime Stage
# ==============================================================================
FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS runtime

# 安装运行基础证书和时区数据
RUN apk --no-cache add ca-certificates tzdata

# 创建非 root 用户与组（UID/GID 10001），符合安全基线要求
RUN addgroup -g 10001 -S appgroup && \
    adduser -u 10001 -S appuser -G appgroup

# 预建持久化数据目录并赋予非 root 运行用户所有权，确保新命名卷初始化时自动继承可写权限
RUN mkdir -p /var/lib/bowl/data && \
    chown -R appuser:appgroup /var/lib/bowl

WORKDIR /app

# 从构建镜像复制二进制文件
COPY --from=builder /bin/bowld /app/bowld

ARG OCI_IMAGE_TITLE="bowld"
ARG OCI_IMAGE_DESCRIPTION="Bowl storage and workspace daemon"
ARG OCI_IMAGE_SOURCE="https://github.com/starsrc/Bowl"
ARG OCI_IMAGE_REVISION="unknown"
ARG OCI_IMAGE_VERSION="dev"
ARG OCI_IMAGE_CREATED="unknown"

LABEL org.opencontainers.image.title="${OCI_IMAGE_TITLE}" \
      org.opencontainers.image.description="${OCI_IMAGE_DESCRIPTION}" \
      org.opencontainers.image.source="${OCI_IMAGE_SOURCE}" \
      org.opencontainers.image.revision="${OCI_IMAGE_REVISION}" \
      org.opencontainers.image.version="${OCI_IMAGE_VERSION}" \
      org.opencontainers.image.created="${OCI_IMAGE_CREATED}"

# 切换至非 root 用户
USER appuser:appgroup

# 声明业务、工作区通道与内网管理监听端口
EXPOSE 9000 9001 9090

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:9090/readyz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/app/bowld"]
CMD ["serve", "--storage-only"]
