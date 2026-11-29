# Deployment Assets

<!-- --- 模块边界声明 --- -->
<!-- 模块: M15 部署与运行 (deploy/)                                    -->
<!-- 接口文档: docs/interfaces/deploy.md                               -->
<!-- 生效范围: deploy/ 全目录（含 Dockerfile / compose / Prometheus / Grafana / 启动脚本） -->
<!-- 允许修改: 本目录下的编排、看板与启动脚本                          -->
<!-- 禁止修改: internal/、cmd/、services/ 里的源码；镜像构建参数若需变更， -->
<!--           改 deploy/Dockerfile 与 docker-compose.yml，不要改业务代码 -->
<!-- 注意: Mock 后端的容量参数（-queue-threshold / -max-inflight）在此目录内 -->
<!--       被 start.ps1 / start.sh / docker-compose.yml / docker-compose.review.yml -->
<!--       四处引用，修改必须同步，并与 services/mock-backend/ 的默认值保持一致 -->
<!--       （统一实验基准为 16 / 200）                                  -->
<!-- 改接口时必须同步: docs/interfaces/deploy.md 的「对外接口」与「变更记录」 -->
<!-- --- -->

此目录保存容器编排、监控模板与一键启动脚本。

| 路径 | 用途 |
| --- | --- |
| `Dockerfile` | 多阶段构建，产出静态二进制（gateway / cockpit / mock-backend / loadgen / baseline） |
| `docker-compose.review.yml` | **评审默认入口**：网关 + 两个对等 Mock + Redis，L3 关闭 |
| `docker-compose.yml` | v3.0 Redis Stack + E5 ONNX + 网关，可启用外部 Qwen 判等 |
| `start.ps1` / `start.sh` | Windows / Linux·macOS 本地启动（Mock ×2 + 网关，不经容器） |
| `prometheus/prometheus.yml` | 抓取网关与 Mock 后端的指标 |
| `grafana/provisioning/` | Grafana 数据源与看板自动装载配置 |
| `grafana/dashboards/` | 看板 JSON（唯一一份，compose 直接挂载） |
| `l3-dev.env` | 本机 L3 演示用的环境变量取值（不是密钥） |

---

## 一、评审默认入口（Mock 功能演示，L3 关闭）

> **Mock 功能演示，L3 关闭。**
> 后端是 M13 的仿真服务，返回的正文是**仿真输出**，不是任何真实模型的推理结果；
> 响应耗时是 Mock 的仿真时延，**不得当作真实模型性能**。
> 本入口**默认不下载** Embedding / Reranker 模型，也不需要 GPU。

### 1. 前置依赖

| 依赖 | 要求 |
| --- | --- |
| Docker Engine / Docker Desktop | 含 **Compose v2**（命令是 `docker compose`，不是 `docker-compose`） |
| 可用磁盘 | 镜像与构建缓存约 1 GB 量级（首次构建需拉取 `golang:1.27-alpine` 与 `alpine:3.20`） |
| 网络 | 首次构建需要访问镜像仓库与 Go 模块代理（构建参数默认走 `https://goproxy.cn,direct`） |
| 端口 | 宿主 `18090`（网关）；开启监控 profile 时另需 `19090`、`13000` |
| GPU / 真实模型 / Redis（宿主） | **不需要**。编排自带一个 Redis 容器 |

### 2. 启动（从仓库根执行）

```bash
docker compose -f deploy/docker-compose.review.yml up -d --build --wait
```

`--wait` 会等到所有服务的健康检查通过才返回；任一服务起不来时命令以非零码退出，
**不会**出现"打印了全部就绪但其实没起来"的情况。失败原因看：

```bash
docker compose -f deploy/docker-compose.review.yml ps
docker compose -f deploy/docker-compose.review.yml logs gateway
```

### 3. 启动的服务与访问地址

| 服务 | 容器内 | 宿主访问地址 | 说明 |
| --- | --- | --- | --- |
| `gateway` | `0.0.0.0:8080` | <http://127.0.0.1:18090> | 网关 |
| `mock-a` | `0.0.0.0:9001` | 不映射到宿主 | 仿真后端，参数与 `mock-b` 逐字相同 |
| `mock-b` | `0.0.0.0:9001` | 不映射到宿主 | 仿真后端 |
| `redis` | `6379` | 不映射到宿主 | L2 缓存（跨进程共享） |

可选监控（**默认不启动**，需要看板时显式开启）：

```bash
docker compose -f deploy/docker-compose.review.yml --profile monitoring up -d --build --wait
# Prometheus http://127.0.0.1:19090    Grafana http://127.0.0.1:13000（匿名只读，看板已预装）
```

### 4. 演示鉴权方式

| 用途 | 密钥 | 说明 |
| --- | --- | --- |
| 业务接口 `/v1/*` | `sk-review-demo` | `Authorization: Bearer sk-review-demo` |
| 管理接口 `/admin/*` | `sk-review-admin-only` | 与业务密钥**分离**；用业务密钥调 `/admin/*` 返回 403 `admin_forbidden` |
| 诊断只读视图 `/debug/cache` `/debug/instances` 等 | `sk-review-demo`（业务密钥） | 见下方「已知偏差」 |
| 诊断写操作（`?action=reset`）与 `/debug/pprof/*` | `sk-review-admin-only`（管理密钥） | 与实现一致，不在该偏差范围内 |

两个密钥都是**演示占位值**，写在 `config/config.review.yaml` 里，可被环境变量
`ROUTECACHE_REVIEW_API_KEY` / `ROUTECACHE_REVIEW_ADMIN_KEY` 覆盖。
它们不是真实密钥，也不适用于共享或生产部署。

> **已知偏差（D13）**：`docs/interfaces/api.md` 的路由表把 `/debug/instances`、`/debug/cache`、
> `/debug/affinity`、`/debug/ratelimit` 写成"管理密钥"，但当前实现里这些**只读视图**走**业务密钥**
> （用管理密钥调用返回 401）。⚠️ 别把它扩大成"所有 `/debug/*` 都用业务密钥"：写操作
> （`?action=reset`）与 `/debug/pprof/*` 走的是**管理密钥**，与契约一致；`/admin/*` 也认管理密钥。
> 仓库自带的 `demo` profile 也是用业务密钥调只读诊断面的，说明这是既有行为。本轮只登记、未改 M11 实现。

### 5. 最小验证请求

一条命令跑完 6 类验证（健康、鉴权失败、模型列表、非流式 chat、流式 chat、缓存命中证据）：

```powershell
pwsh -File tests/review-smoke.ps1
```

或手工发一条非流式请求：

```bash
curl -sS -X POST http://127.0.0.1:18090/v1/chat/completions \
  -H 'Authorization: Bearer sk-review-demo' \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen2.5-14b-instruct","messages":[{"role":"user","content":"你好"}],"temperature":0,"max_tokens":32}'
```

手工发一条流式请求（观察 SSE）：

```bash
curl -N -sS -X POST http://127.0.0.1:18090/v1/chat/completions \
  -H 'Authorization: Bearer sk-review-demo' \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen2.5-14b-instruct","messages":[{"role":"user","content":"你好"}],"temperature":0,"max_tokens":32,"stream":true}'
```

### 6. 查看日志

```bash
docker compose -f deploy/docker-compose.review.yml logs -f gateway
docker compose -f deploy/docker-compose.review.yml logs -f mock-a
```

### 7. 停止

```bash
docker compose -f deploy/docker-compose.review.yml down -v
```

`down` 只回收**本项目**（项目名 `routecache-review`）自己的容器、网络与卷，
不会影响 `routecache-gateway` 项目的任何资源。
`-v` 额外删除本项目的匿名卷；不加 `-v` 时数据卷保留。

### 8. 默认启用 / 需要额外步骤

| 能力 | 默认评审入口 | 说明 |
| --- | --- | --- |
| 网关接入与 OpenAI 兼容 | ✅ 启用 | `/v1/chat/completions`、`/v1/models` |
| 智能路由（两阶段动态调度） | ✅ 启用 | 两个对等 Mock 之间选点 |
| **L1 进程内缓存** | ✅ 启用 | 精确命中 |
| **L2 跨进程缓存（Redis）** | ✅ 启用 | 编排自带 Redis，命中层是真实共享层 |
| 前缀亲和 | ✅ 启用 | Mock 带前缀 KV 复用参数，可观察亲和目录 |
| 限流（429 演示） | ✅ 启用 | 租户 `limit-demo`：qps 3 / burst 2 |
| 指标 `/metrics` | ✅ 启用 | 监控 profile 下可被 Prometheus 抓取 |
| Prometheus / Grafana | ⭕ 可选 | `--profile monitoring` |
| **L3 语义缓存** | ❌ **关闭** | 见下一节；默认入口不下载任何语义模型 |
| 真实模型推理 | ❌ 不包含 | 本入口只有 Mock 仿真输出 |

---

## 二、v3.0 容器编排

```bash
docker compose -f deploy/docker-compose.yml config
docker compose -f deploy/docker-compose.yml up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

默认无需环境文件，启动 Redis Stack、网关和两个 Mock。已有镜像时可用 `up -d --wait --no-build --pull never` 离线启动。
使用 `--profile l3` 同时启动 Multilingual E5 Small ONNX。已有镜像时可用 `--no-build --pull never`。
Redis Stack 提供 L2 与 L3 向量索引，E5 容器提供 384 维向量。网关只发布到宿主回环地址，
默认用演示密钥访问，L3 默认关闭。构建会校验固定版本的 E5 ONNX 和 tokenizer 的 SHA-256。

| 设置 | 默认值和用途 |
| --- | --- |
| `ROUTECACHE_PORT` | `8080`，宿主回环端口 |
| `GO_BUILDER_IMAGE` | `golang:1.27-alpine`，可指向已预载的离线构建镜像 |
| `ROUTECACHE_HF_ENDPOINT` | `https://huggingface.co`，首次构建时的模型镜像源 |
| `ROUTECACHE_API_KEY` / `ROUTECACHE_ADMIN_API_KEY` | 回环演示值，部署到共享环境时分别注入业务和管理密钥 |
| `ROUTECACHE_L3_RERANKER_ENDPOINT` | 启用 L3 时设置为容器可达的 Qwen 判等服务 `/rerank` |
| `ROUTECACHE_L3_RERANKER_API_KEY` | 按判等服务的认证要求注入 |

Qwen2.5-1.5B 判等侧车就绪后，可用以下命令启用 L3。示例端点指向宿主机的 8102 端口，
侧车须监听容器可达的地址。Redis 向量索引由网关建立。

```bash
docker compose --env-file deploy/l3-dev.env -f deploy/docker-compose.yml --profile l3 up -d --build --wait
```

可选 `monitoring` profile 启动 Prometheus 和 Grafana，`routing` 加入异构慢节点，
`demo` 运行 Mock 开环负载。实际 PPU 配置见 [PPU 32K 主模板](../config/config.ppu32k.example.yaml)。

```bash
docker compose -f deploy/docker-compose.yml down
```

## 三、本地启动（不经容器，Windows / Linux·macOS）

```powershell
pwsh -File deploy/start.ps1                                  # Windows
bash deploy/start.sh                                          # Linux / macOS
```

两条脚本都用 `config/config.dev.yaml`（**L3 开着**）。本机没有语义缓存依赖时，
网关会在监听前失败并打印 `L3 依赖就绪检查失败`。只想看 Mock 功能演示，用评审配置：

```powershell
pwsh -File deploy/start.ps1 -Config config/config.review.yaml
```

脚本会把 Mock 地址与 L2 驱动写进环境变量（`ROUTECACHE_REVIEW_MOCK_A_URL` /
`_B_URL` / `_L2_DRIVER=memory`），因此评审配置在本地也能直接跑通。

## 四、各启动入口的 Mock 参数（互不相同，数据不可混用）

| 入口 | `mock-a` | `mock-b` | 说明 |
| --- | --- | --- | --- |
| `deploy/docker-compose.review.yml` | `120 / 8` | `120 / 8` | **两个逐字相同**的节点（对照实验的公平前提） |
| `deploy/docker-compose.yml`（`mock-a` / `mock-b`） | `120 / 8` | `120 / 8` | 同上，另有 `mock-slow`（900 / 8）在 `routing` profile |
| `deploy/start.ps1` / `start.sh` | `120 / 8` | `260 / 14` | **一快一慢**，用于观察调度器降权 |

格式为 `base-latency-ms / tpot-ms`；三处的 `queue-threshold` / `max-inflight` 统一为
`16 / 200`（仓库统一实验基准，见 `docs/interfaces/mock-backend.md`）。
两个编排的 Mock 还带 `-queue-slope-ms 30`、`-max-queue-delay-ms 800`、
`-tpot-batch-threshold 6`、`-tpot-batch-slope 0.08`、
`-prefix-cache-capacity 64`、`-prefix-cache-hit-factor 0.25`；
两个本地启动脚本**不传**后四项（本地路径不跑批处理与前缀 KV 实验）。

> 早期 README 写"两个 Mock 参数一致，start.ps1 会自动这样配"——**这是错的**：
> `start.ps1` / `start.sh` 起的是一快一慢两个节点。已按上表更正。

---

## 五、路径规则

Compose 内的构建上下文和挂载源都相对 `deploy/docker-compose*.yml` 所在目录解析，
仓库换盘符或换克隆位置时无需修改变量：

```bash
docker compose -f deploy/docker-compose.review.yml up -d --build --wait
```

`Dockerfile` 内的 `COPY` 源路径也是构建上下文相对路径。上述写法不包含设备专属绝对路径；
若从仓库根以外的位置调用，只需把 `-f` 后的文件位置传对，无需改 Compose 文件。

镜像包含示例、容器、评审、PPU 32K 模板及 `semantic-guard-default.yaml`。
它们都只含占位符与演示密钥，**不含任何真实密钥或本机路径**。

## vLLM 原生 KV 事件

在引擎端开启 ZMQ KV 事件并为目标实例设置 `kv_events_url`。每个引擎或数据并行 rank 启动一个桥接进程。示例假设桥接和引擎运行在同一主机，并监听回环地址。

```sh
python -m pip install pyzmq msgpack
python deploy/vllm_kv_events_bridge.py --endpoint tcp://127.0.0.1:5557 --topic kv --rank 0 --instance origin-0 --model qwen27b --port 8115
```

网关 `prefix.kv_events.enabled` 设置为 `true`，端点订阅 `http://127.0.0.1:8115/events` 或 `/events.ndjson`。桥接按原生 PUB 的 topic、8 字节大端序号和 MessagePack 载荷解码。可加 `--replay-endpoint` 读取 vLLM 的可选回放缓冲。有完整连续回放时修复缺口，否则清理已有确认库存并从之后观测到的事件重建。断连时结束 HTTP 流以触发网关回退，重连后用新库存同步。桥接只投递 GPU 或未标注介质的事件，适用于单发布流的原生哈希集合。

桥接默认只绑定回环。跨主机部署在内网加密代理内，并由代理做鉴权。可用 `ROUTECACHE_KV_BRIDGE_TOKEN` 限制直接订阅，当前网关只为同源事件 URL 转发后端凭据。桥接结果用于[原生块驻留观测](../docs/interfaces/prefix.md)，亲和加权仍使用网关的文本前缀目录。

运行 `python -m unittest deploy/test_vllm_kv_events_bridge.py` 从真实 ZMQ PUB 测到 Go 订阅端。可用 `ROUTECACHE_GO_BIN` 指定离线工具链和 `ROUTECACHE_KV_BRIDGE_RECEIPT` 保存机器回执。

### vLLM 0.10.2 原生块请求对齐

在 V1 引擎与桥接器设置相同的非空 `PYTHONHASHSEED`。两端使用相同的模型修订、聊天模板、块大小和哈希算法。桥接器启用 `--tokenizer <本机模型目录> --block-size 16 --hash-algo sha256_cbor --revision <cache_revision>`，使用包含 Transformers 和 CBOR2 的离线 Python 环境。 `sha256` 使用引擎相同的 Python pickle 协议。引擎若启用 64 位整数发布格式，桥接器同时使用 `--int-block-hashes`。 [vLLM 0.10.2 原生块算法](https://github.com/vllm-project/vllm/blob/v0.10.2/vllm/v1/core/kv_cache_utils.py)

模型端点的 `kv_events_url` 指向各自的事件流。网关设置 `prefix.kv_events.native_hasher_url` 为同修订桥的环回 `http://127.0.0.1:8115/v1/native-blocks`。配置鉴权的桥接器可通过 `native_hasher_token` 提供同一 Bearer 凭据。普通文本聊天在请求时计算块链，仅连续驻留的原生块进入确认权重。未配置 tokenizer、模板不支持、服务超时、模型或修订不匹配均沿用软目录。

工具请求仅对真机逐块验证过的 Qwen2.5 默认聊天模板启用原生哈希。引擎用 `--enable-auto-tool-choice --tool-call-parser hermes`，桥接器使用同一 tokenizer。支持 `function` 定义、函数调用历史和文本工具结果。含自定义模板、多模态、未核对的工具选择模式或超出限制的 schema 时按软目录选点。

PPU 32K 模板默认使用多语言 E5。切换为 BGE 时，设置 `L3_EMBEDDING_MODEL_NAME=BAAI/bge-small-zh-v1.5` 与 `L3_EMBEDDING_LANGUAGE_MODE=monolingual`，并连接相应 Embedding 端点。
