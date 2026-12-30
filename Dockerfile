FROM golang:1.25 AS builder

ARG TARGETOS=linux
ARG TARGETARCH

ENV GOPROXY=https://goproxy.cn,direct \
    GO111MODULE=on \
    CGO_ENABLED=0

WORKDIR /src

# 先下载依赖以充分利用 Docker 层缓存。
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Buildx 下自动使用 TARGETARCH（如 linux/amd64）；本机直接 docker build 时回退宿主机架构，避免跨架构模拟崩溃。
RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH:-$(go env GOARCH)} \
    go build -trimpath -ldflags="-s -w" -o /out/magent-server ./cmd/server

FROM debian:stable-slim

ENV TZ=Asia/Shanghai

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        tzdata \
        curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /out/magent-server /app/magent-server
COPY configs/models.yaml /app/configs/models.yaml

RUN mkdir -p /app/data

EXPOSE 8080

VOLUME ["/app/data"]

HEALTHCHECK --interval=15s --timeout=3s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz >/dev/null || exit 1

ENTRYPOINT ["./magent-server"]
CMD ["-auto-migrate"]
