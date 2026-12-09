# ==============================================================================
# Build Stage
# ==============================================================================
FROM --platform=$BUILDPLATFORM golang:1.26-alpine3.24 AS builder

RUN apk --no-cache add ca-certificates tzdata git

ARG TARGETOS=linux
ARG TARGETARCH
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}

WORKDIR /src

# 复制统一根模块描述、离线依赖与服务端源码
COPY go.mod go.sum ./
COPY vendor ./vendor
COPY gen ./gen
COPY internal ./internal
COPY cmd ./cmd

ARG VERSION=0.1.0
ARG COMMIT=
ARG BUILD_DATE=

# 编译静态二进制文件（CGO_ENABLED=0，保留符号表支持 pprof 在线剖析）
RUN GOWORK=off CGO_ENABLED=0 GOOS="${TARGETOS:-linux}" GOARCH="${TARGETARCH:-$(go env GOARCH)}" go build \
    -trimpath \
    -ldflags "-X github.com/starsrc/bowl/internal/version.Version=${VERSION} -X github.com/starsrc/bowl/internal/version.Commit=${COMMIT} -X github.com/starsrc/bowl/internal/version.BuildDate=${BUILD_DATE}" \
    -o /bin/bowld \
    ./cmd/bowld

# ==============================================================================
# Production Runtime Stage
# ==============================================================================
FROM alpine:3.24 AS runtime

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

# 切换至非 root 用户
USER appuser:appgroup

# 声明业务、工作区通道与内网管理监听端口
EXPOSE 9000 9001 9090

ENTRYPOINT ["/app/bowld"]
CMD ["serve", "--storage-only"]
