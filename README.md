# RouteCache Gateway v3.0

RouteCache 是面向多副本模型服务的推理网关，提供统一协议入口、请求复用、阶段调度和可观测回执。

## 请求链路

鉴权与租户隔离 → L1/L2 精确缓存、L3 语义缓存 → KV 亲和选点与 SLO 准入 → 推理引擎 → SSE 交付与代次校验。

- L3 结合 dense 向量、BM25 和 RRF，用结构化守卫及模型判等控制复用。RAG 标签代次同时约束读取与回写。
- 长短混部按 Prefill、Decode、Both 组织实例，网关编排交接，推理引擎负责实际 KV 传输。Redis 租约和单飞协调多网关，依赖异常走受控回退。
- Chat Completions、Responses 和 Messages 共享缓存与路由。支持 SSE 双轨、只读工具结果、受控热更新与流式脱敏。
- Cockpit 提供拓扑、缓存、调度、自动校准和回执视图。Prometheus 提供单独的指标入口。

## v3.0 封板口径

- 23 个模块的接口登记和源码契约由 `structurecheck` 检查。Go AST 导入门禁遍历所有 `internal/` 生产 Go 文件，内部依赖必须在分层白名单登记，底层包没有反向依赖。
- L1 使用有界 TinyLFU，默认 64 个独立老化分片，L1 数据区至多 256 分片。租户限流为独立的 64 分片。
- Cockpit 的 32K 校准默认每档 12 秒，可设 1–30 秒，排空至少 15 秒。推荐并发为测试拐点和最小 KV 容量可容纳的 32K 槽数中较小者的 75%，向下取整且至少为 1。先确认重复类型与侧车算力再执行校准。无独立侧车算力选择 CPU 兜底，默认关闭 L3。
- 11 月 22 日的 8K 四卡结果是历史基线。11 月 29 日 AIPerf Track 1 的 79.63% 首字 P99 降幅和 64.84% 配对纯回源 TPOT 降幅来自标定 Mock 生成与真实语义侧车，不代表阿里 PPU 32K 成绩。保留两臂对账、已验证的末帧和冻结回执供现场签认。

## Go 1.27.4 离线构建与测试

在源码包根目录使用 Go 1.27.4 与随包 `vendor/`。`deploy/Dockerfile` 的构建阶段声明 `golang:1.27-alpine`。发行二进制通过以下本机 Go 1.27.4 命令构建。

Windows amd64 PowerShell

```powershell
$env:GOTOOLCHAIN = 'local'
$env:GOPROXY = 'off'
$env:GOSUMDB = 'off'
$env:CGO_ENABLED = '0'
$env:GOOS = 'windows'
$env:GOARCH = 'amd64'
New-Item -ItemType Directory -Force bin | Out-Null
go version
go run -mod=vendor -p 4 ./tools/structurecheck
go vet -mod=vendor -p 4 ./...
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w -X main.version=3.0.0' -o bin/gateway.exe ./cmd/gateway
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w' -o bin/cockpit.exe ./tools/cockpit
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w' -o bin/mock-backend.exe ./services/mock-backend
go test -mod=vendor -p 4 ./...
.\bin\gateway.exe -config config/config.dev.yaml -check-config
```

Linux amd64 Bash

```bash
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0 GOOS=linux GOARCH=amd64
mkdir -p bin
go version
go run -mod=vendor -p 4 ./tools/structurecheck
go vet -mod=vendor -p 4 ./...
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w -X main.version=3.0.0' -o bin/gateway-linux-amd64 ./cmd/gateway
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w' -o bin/cockpit-linux-amd64 ./tools/cockpit
go build -mod=vendor -p 4 -buildvcs=false -trimpath -tags=timetzdata '-ldflags=-s -w' -o bin/mock-backend-linux-amd64 ./services/mock-backend
go test -mod=vendor -p 4 ./...
./bin/gateway-linux-amd64 -config config/config.dev.yaml -check-config
```

## 双平台入口

在解压根目录执行。启动独立网关前，按选用模板准备上游端点与凭据。`-check-config` 独立校验配置。Mock 后端参数可通过二进制的 `-help` 查看。

```powershell
.\bin\gateway.exe -config config/config.dev.yaml
.\bin\cockpit.exe -listen 127.0.0.1:18099 -project-root . -gateway bin/gateway.exe
```

```bash
./bin/gateway-linux-amd64 -config config/config.dev.yaml
./bin/cockpit-linux-amd64 -listen 127.0.0.1:18099 -project-root . -gateway bin/gateway-linux-amd64
```

打开 `http://127.0.0.1:18099` 访问 Cockpit。容器编排见[部署说明](deploy/README.md)。现场配置、两臂对账和 32K 探针见[复验说明](retest/README.md)。历史真机、Mock 仿真与现场评委签认分别采用各自的硬件和分母。

## 目录

| 目录 | 内容 |
| --- | --- |
| `cmd/gateway/`、`internal/` | 网关入口和请求链实现 |
| `tools/`、`services/` | Cockpit、发压工具、Mock 与侧车 |
| `config/`、`deploy/` | 配置模板、容器部署与离线启动 |
| `tests/`、`retest/` | 功能测试、现场预检、轨迹与对账 |
| `docs/`、`vendor/` | 接口契约与固定的 Go 依赖 |
