# 多阶段构建：产物为静态二进制，运行镜像不含 Go 工具链。
#
# 构建（从仓库根执行，仓库内路径使用相对写法）：
#   docker build -f deploy/Dockerfile -t routecache-gateway:latest .
# 运行（Docker bind mount 在调用时解析宿主路径；不把解析结果写回仓库）：
#   docker run --rm -p 8080:8080 -v "${PWD}/config:/app/config:ro" \
#     routecache-gateway:latest -config /app/config/config.dev.yaml

# ---------- 构建阶段 ----------
# 离线评审可用 GO_BUILDER_IMAGE 覆写已预载的 Go 1.27.4 镜像。
ARG GO_BUILDER_IMAGE=golang:1.27-alpine
FROM ${GO_BUILDER_IMAGE} AS builder

ENV GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0 GOOS=linux

WORKDIR /src

COPY . .

# 网关与控制台随镜像交付，Mock 和压测工具供评审编排使用。
RUN go build -mod=vendor -buildvcs=false -trimpath -tags=timetzdata -ldflags="-s -w -X main.version=3.0.0" -o /out/gateway ./cmd/gateway && \
    go build -mod=vendor -buildvcs=false -trimpath -tags=timetzdata -ldflags="-s -w" -o /out/cockpit ./tools/cockpit && \
    go build -mod=vendor -buildvcs=false -trimpath -tags=timetzdata -ldflags="-s -w" -o /out/mock-backend ./services/mock-backend && \
    go build -mod=vendor -buildvcs=false -trimpath -tags=timetzdata -ldflags="-s -w" -o /out/loadgen ./tools/loadgen && \
    go build -mod=vendor -buildvcs=false -trimpath -tags=timetzdata -ldflags="-s -w" -o /out/baseline ./tools/baseline

# ---------- 运行阶段 ----------
FROM alpine:3.20

# 补根证书以支持 HTTPS 上游；wget 用于容器健康检查。
RUN apk add --no-cache ca-certificates wget tzdata && \
    adduser -D -u 10001 gateway

WORKDIR /app

COPY --from=builder /out/ /app/

COPY config/config.example.yaml config/config.docker.yaml config/config.review.yaml \
     config/config.ppu32k.*.yaml config/semantic-guard-default.yaml /app/config/

USER gateway

# 网关 8080；mock 后端默认 9001（供同一镜像的另一个容器使用）
EXPOSE 8080 9001

# 存活检查：命中 /healthz，不依赖任何外部服务。
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/app/gateway"]
CMD ["-config", "/app/config/config.example.yaml", "-listen", "0.0.0.0:8080"]
