# 模块接口总纲

本文件是 RouteCache Gateway 的**模块边界契约总纲**。它规定了「一个功能模块允许读写哪些文件、需要别的模块的能力时到哪里去调」，是所有人和所有 AI agent 进入本仓库的第一读物。

- 发布包导航见 [代码地图](code-map.md)。本总纲记录模块边界与接口文档。
- 模块接口文档目录：`./interfaces/`
- 结构校验：`../tools/structurecheck`

---

## 1. 为什么这样做

本仓库有 13 个 Go 包、3 个独立可运行程序与 4 个非代码区域，共用同一份配置结构与同一批运行时数据（模型拓扑、实例信号、缓存键）。这种结构带来一个具体问题：

**改一个功能时，最容易犯的错不是「不会写」，而是「读了不该读的代码、改了不该改的文件」。**

真实踩过的例子（详见 `../README.md` 的设计取舍记录）：

- 缓存命中路径忘了写 `cache_status` 日志字段，导致 `requests_total` 与 `/debug/cache` 的命中数对不上账——跨了缓存与接入层两个模块，只在一边看代码永远发现不了。
- 流式转发在读到 `data: [DONE]` 就返回，没有把上游连接读干净，导致端口耗尽、压测第 100 秒开始掉速。根因在 `internal/backend`，症状在 `internal/api`。
- 客户端取消被记成后端故障，把一次并发倾斜误判成了节点故障，修错方向修了很多轮。

这些问题的共同点：**语义契约散落在实现里，谁都不知道「另一个模块欠我什么」。** 于是只能通读全仓，而这正是出错的来源。

所以本仓库采用「接口文档即契约」的协作方式：

1. 每个模块只读写自己的目录。
2. 需要别的模块的能力时，**只看那个模块的接口文档，不看它的代码**。
3. 改接口 = 在同一次改动里同步更新接口文档。

> 首次建立本体系时（2026-09-20）通读了全仓并按实现核对过契约。这是唯一一次例外。之后任何一次改动都不应再需要通读。

---

## 2. 模块地图

「代码位置」是该模块**允许读写**的范围；其余一切路径都属于别的模块。

| ID | 模块 | 代码位置 | 接口文档 | 说明 |
| --- | --- | --- | --- | --- |
| M0 | 配置契约 | `internal/config/`、`config/` | [config.md](./interfaces/config.md) | 全仓最上游。YAML 结构、校验规则、环境变量展开 |
| M1 | 结构化日志 | `internal/accesslog/` | [accesslog.md](./interfaces/accesslog.md) | JSON 日志输出与级别控制 |
| M2 | 指标口径 | `internal/metrics/` | [metrics.md](./interfaces/metrics.md) | Prometheus 指标名、标签、直方图 |
| M3 | 上游适配 | `internal/backend/` | [backend.md](./interfaces/backend.md) | 与推理服务通信；SSE 流式透传 |
| M4 | 实例注册与熔断 | `internal/registry/` | [registry.md](./interfaces/registry.md) | 实例拓扑、负载信号、三态熔断、EWMA |
| M5 | 负载采集 | `internal/collector/` | [collector.md](./interfaces/collector.md) | 健康探测、后端指标抓取与解析 |
| M6 | 上下文估算 | `internal/estimate/` | [estimate.md](./interfaces/estimate.md) | 请求上下文长度的启发式估算（非真实分词） |
| M7 | 调度 | `internal/routing/` | [routing.md](./interfaces/routing.md) | 硬过滤 + 成本评分 + 准入租约 + 轮询基线 |
| M8 | 多级缓存 | `internal/cache/` | [cache.md](./interfaces/cache.md) | 缓存键、可缓存性门控、L1/L2、SingleFlight |
| M9 | 前缀亲和 | `internal/prefix/` | [prefix.md](./interfaces/prefix.md) | 前缀提取、亲和目录、跨副本共享 |
| M10 | 限流 | `internal/ratelimit/` | [ratelimit.md](./interfaces/ratelimit.md) | 租户 QPS/并发 + 全局 QPS/并发 |
| M11 | 接入层 | `internal/api/` | [api.md](./interfaces/api.md) | HTTP 路由、鉴权、错误码、流式转发、重试、缓存编排 |
| M12 | 进程装配 | `cmd/gateway/` | [gateway.md](./interfaces/gateway.md) | 组合根：读配置、造对象、注入、启停 |
| M13 | 仿真后端 | `services/mock-backend/` | [mock-backend.md](./interfaces/mock-backend.md) | 可参数化的 vLLM 模拟服务 |
| M14 | 压测与材料工具 | `tools/` | [tooling.md](./interfaces/tooling.md) | loadgen / 轮询基线 / 材料生成 |
| M15 | 部署与运行 | `deploy/` | [deploy.md](./interfaces/deploy.md) | 镜像、编排、监控模板、一键启动 |
| M16 | 测试与验证 | `tests/` | [tests.md](./interfaces/tests.md) | 冒烟、专项、压测、契约测试脚本 |
| M17 | 独立验收管理 | `services/acceptance-manager/` | [acceptance-manager.md](./interfaces/acceptance-manager.md) | 鉴权、持久化、专属资源租约、调用已有 Go loadgen |
| M18 | 现场压测指挥台 | `tools/cockpit/` | [cockpit.md](./interfaces/cockpit.md) | 预检、发压、监控、归档 |
| M19 | ONNX 嵌入侧车 | `services/embedding-onnx/` | [embedding-onnx.md](./interfaces/embedding-onnx.md) | 有界 CPU 微批，提供 OpenAI 兼容嵌入 |
| M22 | 符号任务解析 | `internal/cache/taskast/` | [taskast.md](./interfaces/taskast.md) | 可选的结构化任务事实解析与硬冲突判定 |

### 非模块资源目录

以下目录**没有实现逻辑**，不放接口文档：`data/`（样例数据）、`assets/`（素材）、`output/`（生成产物，已忽略）、`tmp/`（临时文件，已忽略）、`docs/`（文档本身）。

### 依赖方向

依赖只能从上往下，**禁止反向依赖、禁止循环依赖**。这个方向由 Go 的包导入关系保证，也用校验工具守着。

```text
                    M0 config（纯数据结构，不依赖任何模块）
                         │
   ┌─────────────────────┼──────────────────────────┐
   │                     │                          │
 M4 registry ────────► M7 routing ──► (M6 estimate)
   │                     │
   ├──► M5 collector      │
   │                      │
   └──────────────────────┴──────────────┐
                                          ▼
 M1 accesslog ─┐
 M2 metrics  ──┤
 M3 backend  ──┼──► M11 api ──► M12 gateway（组合根，可依赖全部）
 M8 cache    ──┤
 M9 prefix   ──┤
 M10 ratelimit─┘
```

`M12 gateway`（`cmd/gateway`）是唯一允许 import 所有内部包的模块——它的职责就是装配。其他模块之间只允许按上表箭头方向依赖。

### 并行开发前置门禁与收口职责

多人并行开发前，必须先由 **M0 配置契约负责人**完成并冻结本轮所需的配置字段、默认值、校验语义及对应 YAML 样例；冻结的依据是 `docs/interfaces/config.md`、M0 单元测试和配置样例一致。未冻结的字段不得由消费模块自行增加旁路配置或硬编码替代。

M0 冻结后，M1–M10、M13–M16 可以并行实现，但协作边界固定如下：

| 收口角色 | 固定职责 | 接收条件 |
| --- | --- | --- |
| M11 接入收口负责人 | 只在 `internal/api/` 收口 HTTP 接口、鉴权、请求编排和对外错误语义 | 上游模块已在各自 `docs/interfaces/` 公开所需接口；不读取或修改其实现以解决集成问题 |
| M12 装配收口负责人 | 只在 `cmd/gateway/` 读取已校验的 M0 配置、创建依赖、注入 M11 并负责进程启停 | M11 已确认接口组合；所有可调运行参数均能从 `config.Config` 取得 |

这里的“固定负责人”是角色锁定：同一轮集成中，M11 与 M12 分别只能由一名指定负责人收口，避免多人同时改动公共入口。若接口尚未写进对方契约，先按铁律 4 登记需求；不得直接改对方目录来消除集成阻塞。

---

## 3. 铁律

以下八条是本体系的强制规则。违反其中任何一条，改动都不完整。

### 铁律 1 · 只读写自己的模块

只做某一个功能时，只允许读取与修改该功能所属模块目录下的文件（见「模块地图」的代码位置列）。

**需要别的模块的能力时，读那份模块的接口文档，不要读它的代码。** 接口文档写清了入参、返回值、错误、副作用与语义坑，足够你正确调用它。读源码只会让你误以为自己有权改动它。

### 铁律 2 · 接口文档是契约的唯一真相

模块之间只通过接口文档描述的接口通信。实现里能调通不等于契约成立——没写进接口文档的行为，其他模块不得依赖。

### 铁律 3 · 改接口必须在同一次改动里更新文档

对「对外接口」章节里任何内容的改动（函数签名、返回结构、字段含义、错误码、副作用、语义），都必须在同一次改动里更新对应 `docs/interfaces/*.md` 的「对外接口」与「变更记录」。

只改代码不改文档 = 契约失效，比不写文档更糟。

### 铁律 4 · 不加接口就加不了跨模块依赖

如果需要的能力在对方接口文档里不存在，做法是：

1. 在 `docs/interfaces/<对方模块>.md` 的「变更记录」里登记需求（要什么能力、为什么、期望语义）；
2. 由**对方模块**实现并补进「对外接口」；
3. 你在自己的模块里调用。

**不允许**绕开对方模块直接改它的代码，也不允许把对方的逻辑复制一份到自己模块。

### 铁律 5 · 越界立刻停手并报告

一旦发现「要实现这个功能必须改别的模块」，**立即停止**，在回复里说明：需要改哪个模块、改什么、为什么绕不开。由用户决定是否跨模块改动。**不要顺手改掉。**

### 铁律 6 · 配置只从 M0 读，不硬编码

所有可调参数必须来自 `config.Config`（M0）。禁止在业务模块里硬编码阈值、容量、超时、权重。默认值只能由 M0 的 `xxxSettings()` 方法或模块自己的 `Default*()` 构造器给出。

### 铁律 7 · 绝对路径，不依赖当前工作目录

源码、脚本、配置、文档、CI 定义中禁止出现本机盘符、个人目录或某次克隆位置。仓库内资源使用可移植的仓库相对路径；运行时以已校验的项目根解析成绝对路径，不依赖当前工作目录。项目外根目录如由环境变量指定，仍必须是绝对路径。完整规则见 `./governance/path-and-naming-standard.md`。

### 铁律 8 · 日志与指标必须脱敏

绝不记录 API Key、`Authorization` 头、完整私密提示词或个人信息。新增日志字段前先确认它不含上述内容。

---

## 4. 任务路由表

**本表是这套体系的核心。** 动手前先在这里找到你的任务，然后读指定文档、只改指定文件。

「先读」一列是必读的最小集合；只有当你的改动会碰到其他模块的契约接口时，才需要追加读那一份。

| 我想做的事 | 先读 | 只改这些文件 |
| --- | --- | --- |
| 增删模型、改实例地址或权重 | [M0 config](./interfaces/config.md) | `config/*.yaml`；若需新字段则加 `internal/config/config.go` |
| 新增一个配置项（含默认值语义） | [M0 config](./interfaces/config.md) | `internal/config/config.go`、相关 `config/*.yaml` |
| 改配置校验规则或环境变量展开 | [M0 config](./interfaces/config.md) | `internal/config/config.go` |
| 新增/调整访问日志字段 | [M11 api](./interfaces/api.md) | `internal/api/server.go`（`logAccess`）、`internal/api/observability.go` |
| 增加 L3 请求级诊断轨迹 | [M11 api](./interfaces/api.md) + [M8 cache](./interfaces/cache.md) | `internal/api/server.go`、`internal/cache/semantic.go`；同步两份接口契约 |
| 改日志级别或 JSON 输出格式 | [M1 accesslog](./interfaces/accesslog.md) | `internal/accesslog/accesslog.go` |
| 新增或改名 Prometheus 指标/标签 | [M2 metrics](./interfaces/metrics.md) | `internal/metrics/metrics.go`；调用点见 M11；看板见 M15 |
| 支持一种新的后端推理协议（非 OpenAI 兼容） | [M3 backend](./interfaces/backend.md) | `internal/backend/` |
| 改上游超时或连接池参数 | [M3 backend](./interfaces/backend.md) + [M0 config](./interfaces/config.md) | `internal/backend/adapter.go`、`internal/config/config.go` |
| 改熔断阈值语义或状态机 | [M4 registry](./interfaces/registry.md) | `internal/registry/registry.go`（阈值仍由 M0 提供） |
| 新增负载信号字段（参与调度评分） | [M4 registry](./interfaces/registry.md) | `internal/registry/registry.go`；调用方 M5/M7 需同步 |
| 改健康探测语义或频率 | [M5 collector](./interfaces/collector.md) | `internal/collector/collector.go` |
| 支持新的后端指标格式（TGI / SGLang 等） | [M5 collector](./interfaces/collector.md) | `internal/collector/adapter.go` |
| 改上下文长度估算算法 | [M6 estimate](./interfaces/estimate.md) | `internal/estimate/estimator.go` |
| 调整调度权重或成本函数 | [M7 routing](./interfaces/routing.md) | `internal/routing/scheduler.go`；权重默认值仍在 M7 |
| 新增一个硬过滤条件 | [M7 routing](./interfaces/routing.md) + [M4 registry](./interfaces/registry.md) | `internal/routing/scheduler.go` |
| 改准入租约（并发预留）的语义 | [M7 routing](./interfaces/routing.md) | `internal/routing/scheduler.go` |
| TTFT 首字排队模型（拆分 queue/prefill 并校准） | [M4 registry](./interfaces/registry.md) + [M7 routing](./interfaces/routing.md) + [M11 api](./interfaces/api.md) + [M13 mock-backend](./interfaces/mock-backend.md) | `internal/registry/`、`internal/routing/`、`internal/api/`、`services/mock-backend/`；接口先登记于四份契约 |
| 改缓存键组成（加一个参与键的参数） | [M8 cache](./interfaces/cache.md) | `internal/cache/key.go` |
| 改可缓存性门控规则（哪些请求不缓存） | [M8 cache](./interfaces/cache.md) | `internal/cache/policy.go` |
| 换 L2 驱动或接 Redis | [M8 cache](./interfaces/cache.md) + [M0 config](./interfaces/config.md) | `internal/cache/store_redis.go`、`internal/cache/orchestrator.go` |
| 改缓存击穿合并（SingleFlight）行为 | [M8 cache](./interfaces/cache.md) | `internal/cache/singleflight.go`、`internal/cache/orchestrator.go` |
| 改前缀提取规则（哪些内容算共享前缀） | [M9 prefix](./interfaces/prefix.md) | `internal/prefix/directory.go` |
| 改亲和跨副本共享 | [M9 prefix](./interfaces/prefix.md) | `internal/prefix/shared.go` |
| 改限流维度、配额或租户覆盖 | [M10 ratelimit](./interfaces/ratelimit.md) | `internal/ratelimit/limiter.go`；配额来源 M0 |
| 新增或修改 HTTP 接口 | [M11 api](./interfaces/api.md) | `internal/api/server.go` |
| 改错误码、错误响应结构或 HTTP 状态映射 | [M11 api](./interfaces/api.md) | `internal/api/errors.go` |
| 改鉴权规则（业务密钥 / 管理密钥 / 租户身份） | [M11 api](./interfaces/api.md) | `internal/api/server.go`、`internal/api/cache_handler.go` |
| 改重试策略（哪些错误重试几次） | [M11 api](./interfaces/api.md) | `internal/api/retry.go` |
| 改运行时模型管理 / `/admin/*` | [M11 api](./interfaces/api.md) + [M4 registry](./interfaces/registry.md) | `internal/api/admin_models.go` |
| 改启动装配顺序或新增开关 | [M12 gateway](./interfaces/gateway.md) | `cmd/gateway/main.go` |
| 改进程优雅退出行为 | [M12 gateway](./interfaces/gateway.md) | `cmd/gateway/main.go` |
| 调整 Mock 后端的仿真行为（时延/错误率/排队） | [M13 mock-backend](./interfaces/mock-backend.md) | `services/mock-backend/main.go` |
| 新增压测场景或负载轨迹 | [M14 tooling](./interfaces/tooling.md) | `tools/loadgen/` |
| 重新生成报告图表或交付材料 | [M14 tooling](./interfaces/tooling.md) | `tools/documents/` |
| 改镜像、编排、Grafana 看板 | [M15 deploy](./interfaces/deploy.md) | `deploy/` |
| 新增或修改验证脚本 | [M16 tests](./interfaces/tests.md) | `tests/` |
| 改 CI 校验项 | [M16 tests](./interfaces/tests.md) | `.github/workflows/` |
| 现场预检、压测预设、状态与导出 | [M18 cockpit](./interfaces/cockpit.md) | `tools/cockpit/` |
| 独立任务管理、聚合、模型接入、专属 Mock 生命周期 | [M17 acceptance-manager](./interfaces/acceptance-manager.md) | `services/acceptance-manager/` |

### 需要跨模块改动时

上表中「只改这些文件」跨了多列的条目（如「改可缓存性门控规则」只涉及 M8，但「接 Redis」涉及 M8 + M0），说明该任务**天然跨模块**。这类任务的处理方式：

1. 先读两份文档；
2. 明确各自的改动边界（M0 只加字段，M8 只用字段）；
3. 如果实际动手时发现还需要第三份文档，回到铁律 5 停下报告。

---

## 5. 数据流

一条流式推理请求的完整生命周期，以及每一步属于哪个模块。用于判断「我要改的地方在哪一段」。

```text
客户端
  │  POST /v1/chat/completions
  ▼
[M11 api] 路由 + 鉴权（业务密钥）→ 租户身份（X-Tenant-Id 或密钥哈希）
  │
  ├─► [M10 ratelimit] Acquire(tenant)      拒绝则 429 + Retry-After，流程结束
  │
  ▼
[M11 api] 解析请求体（json.RawMessage 逐字段改写 model，不整体解码）
  ▼
[M8 cache] Lookup(KeyInput, CheckInput) ──► [M8 policy] 门控判定
  │                                          - temperature>0 / tools / stream → 拒绝
  │                                          - 敏感内容 → BypassOnly（只读不写）
  ├─ 命中 ─► [M11 api] 回放 Entry.Value + X-Cache-Status: hit ──► 客户端
  │
  ▼ 未命中
[M7 routing] Pick(model, body)  ← 两阶段决策
  │   ├─ [M4 registry] Instances(model)     候选与信号
  │   ├─ [M6 estimate] EstimateContextTokens 上下文容量过滤
  │   ├─ [M9 prefix] Affinity(prefix,inst)  亲和奖励（经负载门控缩放）
  │   └─ 返回 (InstanceView, *Decision, *Lease)
  │
  ▼
[M8 cache] Join(key) → 若已有同键在途请求，等待并复用其结果（SingleFlight）
  │
  ▼
[M3 backend] Do(ctx, endpointID, baseURL, body, stream) → *Response
  │   ├─ 失败且可重试 → [M11 api retry] 换实例再试一次
  │   └─ 失败不可重试 → [M11 api] 错误码映射
  ▼
[M11 api] pipeStream 逐块转发 SSE
  │   ├─ 累积 completion tokens 估算 → TPOT
  │   ├─ [M1 accesslog] 写访问日志（含 cache_status / decision 摘要）
  │   └─ [M2 metrics] 记 requests_total / ttft / tpot / route_cost
  ▼
[M8 cache] Store(key, body, contentType, bypassOnly)  ← 仅在 Cacheable 时
[M9 prefix] Observe(prefixHash, instanceID)           ← 记录亲和观察
[M4 registry] OnRequestEnd(alpha, ttftMS, failed)      ← 更新 EWMA 与熔断
[M7 routing] Lease.Commit() / Cancel()                 ← 释放准入预留
[M11 api] 释放准入配额：limiter.Release(tenant)
```

后台循环（与请求路径并行，属于各自模块）：

| 循环 | 模块 | 作用 |
| --- | --- | --- |
| `Collector.Run` | M5 | 健康探测 + 后端指标抓取，写入 M4 |
| `Orchestrator.RunJanitor` | M8 | 清理 L1/L2 过期条目 |
| `Limiter.RunJanitor` | M10 | 回收空闲租户计数 |
| `Directory.RunSharedSync` | M9 | 合并其他副本的亲和观察 |
| 亲和 `Prune` 定时器 | M9 | 清理过期亲和记录 |
| `StatsCollector.Run` | M11 | 把 M4 的实例快照推给 M2 |

---

## 6. 已知契约偏差

以下是首次建立本体系、逐模块核对实现时**发现的既有偏差**。

按铁律 5，跨模块或接口破坏性修复必须先单独决定；本表保留当时的发现与已完成修复，供后续审计和回归核对。

| # | 偏差 | 涉及模块 | 严重度 | 状态 |
| --- | --- | --- | --- | --- |
| D1 | `config/config.example.yaml` 曾遗漏 8 个可配置顶层段。现已补齐 `routing` / `breaker` / `collector` / `prefix` / `metrics` / `rate_limit` / `upstream` / `retry` 的默认值骨架。 | M0 | 中 | **已修** |
| D2 | 旧文件描述的是一个**当前不被支持的 schema**（顶层键为 `project` / `gateway` / `backends` / `cache` / `observability`），与 `internal/config` 的 `Config` 结构不兼容。已移至 `docs/architecture/config-schema-planned-v0.yaml` 作为历史架构资料，不再与可运行配置混放。 | M0 | 中 | **已修**（仅调整摆放与标识，未增加旧 schema 兼容逻辑） |
| D3 | Go module 已统一为 `maas-smart-gateway`，与仓库规范一致；`RouteCache Gateway` 是产品展示名，`gateway` 是网关可执行组件名，`routecache` 仅保留为 Prometheus/Redis 的稳定技术命名空间。 | M0 / M2 / M12 / M15 | 低 | **已修** |
| D4 | `README.md` 的「接口」表未列出 `/admin/models`、`/admin/reload`、`/debug/pprof/*`。前两者在 README 正文另有示例，pprof 仅 debug 构建存在。对外契约表不完整。 | M11 | 低 | 已补 |
| D5 | `README.md` 的「目录结构」块缺 `internal/metrics/` 与 `internal/ratelimit/` 两个包。 | M2 / M10 | 低 | 已修 |
| D6 | `routecache_instance_errors_total` 曾无写入点。现由 M11 在实例失败收尾时增量记录；客户端取消仍不计为实例错误。 | M2 / M11 | 中 | **已修** |
| D7 | 实例 GPU 水位指标已更名为 `routecache_instance_gpu_usage_ratio`，明确值域为 0~1；Grafana 与测试同步更新。 | M2 / M4 / M15 | 中 | **已修** |
| D8 | `MaxTextBytes` 的跨消息预算已按 `estimateContent` 返回的实际字节数扣减，不再混用 token 与字节。 | M6 | 低 | **已修** |
| D9 | `cumulative_share_margin` 的 M0/M12 注释已改为与 M7 一致：缺省回落当前默认值 0（关闭）。 | M0 / M7 / M12 | 中 | **已修** |
| D10 | HTTP 响应头、访问日志与 Prometheus 的 `cache_status` 标签现统一使用大写枚举值。 | M2 / M11 | 低 | **已修** |
| **D11** | Mock 的代码默认值、本地启动脚本、Compose 与初赛压测已统一使用 `queue-threshold=16` / `max-inflight=200`。 | M13 / M14 / M15 / M16 | **高** | **已修** |
| **D12** | 纯解码 TPOT 的窗口（M11，`internal/api/decode_observation.go`）曾被**双扣排队**：`decodeMS = GenMS − QueueWaitMS`，而 `GenMS`（末 Token 时刻 − 首 Token 时刻）本身就不含网关排队（后端自报窗口与 `GenMS` 吻合 0.02%）。两个后果都指向同一方向：① **分母系统性偏低**——一条实测样本的 TPOT 被低报 **3.04×**；② **"排队时长 ≥ 解码时长"的请求落进 `reason=gen_ms_le_0` 而整条退出卡尺**，于是**负载越高、被剔除的越多、剩下的 P95/P99 越"好看"**，这是一条与结论同向的幸存者偏差。修法是**结构上取消那次减法**（现为 `decodeMS := in.GenMS`，而 `GenMS` 本来就由首/末 Token 两个时刻**直接相减**得到），`QueueWaitMS` 字段与那次减法一并删除（`DecodeObservation` 的输入结构里已无排队字段）；于是偏差方向由"看不见的卡尺剔除"变成"看得见的计数"：退出卡尺的样本计入 `routecache_decode_observation_total{reason="gen_ms_le_0"}` 与 `{reason="completion_tokens_le_1"}`，且 `Valid=false` 的观测**也必须计数**。**由此对指标消费者产生一条报告义务（契约条款，不只是实现说明）**：任何引用 TPOT 分位的报告，都必须同时给出该面的**"剔除条数 / 总条数"**，而不是只给存活样本的分位数——被剔掉的是哪一类样本决定了 P99 的偏差方向，而幸存样本每一个都算得"对"，只看分位数无法判定。 | M11 / M2 | **高** | **已修** |
| **D13** | `/debug/*` **只读视图**的鉴权口径与 `api.md` 路由表不一致：路由表把 `/debug/instances` / `/debug/cache` / `/debug/affinity` / `/debug/ratelimit` 写成「管理密钥」，**实测只读视图走业务密钥白名单**——用管理密钥调 `GET /debug/cache` 返回 401 `invalid_api_key`，用业务密钥返回 200。**边界必须写清，不能笼统说"所有 `/debug/*` 都用业务密钥"**：① 写操作（`POST /debug/cache?action=reset`、`POST /debug/instances?action=reset`）走 `authorizeAdmin`（管理密钥）；② `/debug/pprof/*` 同样走 `authorizeAdmin`（管理密钥）；③ `/admin/*` 与契约一致（管理密钥 200、业务密钥 403 `admin_forbidden`）。仓库自带的 `demo` profile 也用业务密钥调只读诊断面，说明该行为是既定的。**本轮只登记，未改 M11 实现**：改鉴权规则属 M11 改动，须单独决定（涉及只读诊断面是否收敛到管理密钥、以及既有调用方的兼容）。 | M11 / M16 | 中 | **未修（已登记）** |

> 本表保留已修项作为可追溯审计记录。后续改动仍须同步对应模块契约、部署资产与验证脚本。



### 偏差处置记录

- D1：已给 `config/config.example.yaml` 补齐缺的八段默认值骨架，不改变运行行为。
- D2：已按建议移至 `docs/architecture/config-schema-planned-v0.yaml`，并明确标注为不可加载的历史 schema；当前网关仍不兼容该 schema。
- D3：已将 Go module 改为 `maas-smart-gateway`，并明确产品名、组件名与技术命名空间的不同职责。
- D6：保留实例错误指标，并在 M11 的实例失败路径调用 M2 的增量记录接口。
- D7：采用 0~1 比例语义，重命名指标并同步看板与测试。
- D8：已按字节扣减预算，并增加跨消息边界的单元测试。
- D9：已修正误导性的默认值注释，保留经过消融确认的默认关闭行为。
- D10：已统一 `cache_status` 的大小写口径为大写枚举。
- D11：以 README/Compose 的 `16 / 200` 为唯一实验基准，同步代码默认值、本地启动器与初赛压测。
- D12：`GenMS` 改为首/末 Token 时刻直接相减，删除 `QueueWaitMS` 与 `decodeMS = GenMS − QueueWaitMS`；回归由 `internal/api/projection_test.go` 的 `TestDecodeWindowDoesNotSubtractQueueWait`、`TestDecodeObservationInputHasNoQueueField`、`TestDecodeObservationIsTheOnlyTPOTSource`、`TestSingleTPOTComputationSite` 四项锁定（第 4 项机械扫描全仓生产源码，断言 TPOT 除法只剩一处）。判据是"同一条请求的 `tpot_pure_ms` 不再随 `queue_wait_ms` 变化"，而不是"分位数变大了"。

---

## 7. 接口文档索引

| ID | 模块 | 文档 |
| --- | --- | --- |
| M0 | 配置契约 | [./interfaces/config.md](./interfaces/config.md) |
| M1 | 结构化日志 | [./interfaces/accesslog.md](./interfaces/accesslog.md) |
| M2 | 指标口径 | [./interfaces/metrics.md](./interfaces/metrics.md) |
| M3 | 上游适配 | [./interfaces/backend.md](./interfaces/backend.md) |
| M4 | 实例注册与熔断 | [./interfaces/registry.md](./interfaces/registry.md) |
| M5 | 负载采集 | [./interfaces/collector.md](./interfaces/collector.md) |
| M6 | 上下文估算 | [./interfaces/estimate.md](./interfaces/estimate.md) |
| M7 | 调度 | [./interfaces/routing.md](./interfaces/routing.md) |
| M8 | 多级缓存 | [./interfaces/cache.md](./interfaces/cache.md) |
| M9 | 前缀亲和 | [./interfaces/prefix.md](./interfaces/prefix.md) |
| M10 | 限流 | [./interfaces/ratelimit.md](./interfaces/ratelimit.md) |
| M11 | 接入层 | [./interfaces/api.md](./interfaces/api.md) |
| M12 | 进程装配 | [./interfaces/gateway.md](./interfaces/gateway.md) |
| M13 | 仿真后端 | [./interfaces/mock-backend.md](./interfaces/mock-backend.md) |
| M14 | 压测与材料工具 | [./interfaces/tooling.md](./interfaces/tooling.md) |
| M15 | 部署与运行 | [./interfaces/deploy.md](./interfaces/deploy.md) |
| M16 | 测试与验证 | [./interfaces/tests.md](./interfaces/tests.md) |
| M17 | 独立验收管理 | [./interfaces/acceptance-manager.md](./interfaces/acceptance-manager.md) |
| M18 | 现场压测指挥台 | [./interfaces/cockpit.md](./interfaces/cockpit.md) |
| M19 | ONNX 嵌入侧车 | [./interfaces/embedding-onnx.md](./interfaces/embedding-onnx.md) |
| M22 | 符号任务解析 | [./interfaces/taskast.md](./interfaces/taskast.md) |

---

## 8. 接口文档固定骨架

`docs/interfaces/` 下的每一份文档都必须是这四个二级标题，顺序固定，名称固定。校验工具按名称检查，改名会导致校验失败（**允许带序号**，`## 1. 职责与边界` 也认，序号会被归一化抹平）。

```markdown
# 接口文档 · M<编号> <模块名>

## 职责与边界

负责什么（一段话）+ 「允许读写」表格。
表格必须把**别的模块的路径也列出来并标 ❌**，让越界一眼可见。

## 对外接口

契约本体。写调用方需要知道的一切，不写实现细节：
- 接口表格：函数/方法签名、入参、返回值、错误
- 字段表：结构体字段含义、单位、取值范围
- 错误码：每个错误的语义与调用方应如何处置
- 副作用：会动磁盘吗？会起 goroutine 吗？会写别的模块的状态吗？
- 语义细节：单位、序号范围、nil 行为、并发安全性

## 禁止事项

明确写出这个模块不能做什么，并写「越界时应怎么办」。

## 变更记录

| 日期 | 变更 |
| --- | --- |
| ... | ... |

首次编写也要留一行，写明冻结了哪个版本的什么契约。
```

### 写作要点

1. **写调用方要知道的，不写实现细节。** 「内部用 LRU 实现」不需要写；「容量满后按最近最少使用淘汰，淘汰计数会进 `cache_evictions_total`」必须写。
2. **单位与取值范围必须显式。** `GPUUsage` 是 0~1 还是 0~100？`TTL` 是秒还是 `time.Duration`？这类模糊是跨模块 bug 的头号来源。
3. **nil / 未启用 / 零值行为必须写。** 本仓库大量使用「未装配即降级」的写法（如 `EnableCache` 未调用时缓存路径直接跳过），调用方必须知道这个语义。
4. **副作用必须写。** 「`Lookup` 会累加统计计数」这类信息决定了调用方能不能在探测路径上调用它。
5. **不要写 emoji 做标题**，锚点会不稳定，交叉引用会失效。

---

## 维护本文件

- 新增模块 → 本文件「模块地图」「接口文档索引」+ [代码地图](code-map.md)+ 新建 `docs/interfaces/<模块>.md` + 在 `tools/structurecheck/main.go` 的 `modules` 登记表里登记（**不登记就不会被校验覆盖**）。
- 模块改名或换目录 → 同步更新上述四处，外加该模块的代表性文件顶部的**模块边界声明头**（源码是 `--- 模块边界声明 ---` 注释块；只有 README 的模块用 H1 下的 HTML 注释块，标记词相同）。
- 发现新偏差 → 追加到「已知契约偏差」，**不要顺手修**（铁律 5）。
- **改完跑一次结构校验**：`go run ./tools/structurecheck`（或 `pwsh tests/structure-gate.ps1`）。退出码 0 = 通过，1 = 有结构问题，2 = 根目录参数有问题。
- 校验工具的规则本身要改时 → 同步改 `tools/structurecheck/main.go`、它的 `main_test.go`、`docs/interfaces/tooling.md` 与 `docs/interfaces/tests.md`。**不得为了让门禁变绿而删掉必需清单里的条目。**
