# 接口文档 · M5 负载采集

工程化配置每 200 ms 调度指标采集并触发一次异常节点判定。实际采集周期受采集时延影响。健康探测独立推进半开恢复。

## 职责与边界

负责**周期性地把「后端现在什么样」变成 M4 里的信号**，分两条独立循环：

1. **健康探测**（`/health`）——回答「这个实例能不能用」，结论写入 M4 的 `healthy` 与熔断状态。
2. **负载指标采集**（`/metrics`）——回答「这个实例现在忙不忙」，结论写入 M4 的 `Signals`。

**两条循环必须分开，这不是实现细节而是契约**：探测失败意味着「节点不能用」，采集失败只意味着「我们了解得更少了」。后者绝不能让节点下线——否则一个 exporter 挂掉就会摘除一个健康实例。

| 路径 | 允许读写 |
| --- | --- |
| `internal/collector/collector.go`、`internal/collector/adapter.go` | ✅ 本模块 |
| `internal/collector/*_test.go` | ✅ 本模块 |
| `internal/registry/` | ❌ 消费方（只调 `Instance` 的状态写入方法与 `Registry` 的读接口） |
| `internal/config/` | ❌ 只读 `CollectorConf` 取值 |
| `cmd/gateway/` | ❌ 调用方（`New` + `go col.Run(ctx)` + 登记模型名/adapter） |
| `services/mock-backend/` | ❌ 被采集的对端 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

探活通过注册表报告健康变化。网关日志事件 `breaker_transition` 包含 `reason`、`previous`、`breaker`、`healthy`、`live_instances` 和 `serving_instances`。有主动探活异常时附 `probe_error`。

### 被动容量观察闭环（2026-11-14，待窗口验证）

M5 在既有 `/metrics` HTTP 前调用同一 InstanceView 的
`BeginCapacityScrape()`，完整 primary body 收到后 `Received()`，原 adapter 解析成功
后用 `UpdateMetricsObserved` 发布。defer `Fail()` 覆盖 HTTP/读取/解析失败；
既有健康检查/sidecar 请求、超时、采集周期、字段更新及告警去重路径保持。
start/receive 是本机对 primary HTTP 的界限，publish 含原 adapter 工作；不声称
它们能确定远端 exporter 内部取样时刻。默认关闭时均为空操作，不新增网络请求。


2026-11-11 采集完整性约束：健康与指标分别使用自己的 context 超时预算，省略/非正超时回落既有默认 2 秒；共享 HTTP client 不用健康总超时截短指标请求。后端/sidecar 的 HTTP 重定向不自动跟随，3xx 保持失败。主指标响应读取到配置上限外一字节以确认是否超限；超限或读失败整轮转 stale、保留旧值，不能把有效文本前缀当完整采集。sidecar 的非 EOF 读取失败也不得发布前缀读数。

Prometheus/sidecar 的 NaN 与无穷读数不可进入有效信号；运行数、队列、工作量和计数器要求有限、非负整数且能由 int64 表示，非法字段保持未知。sidecar 解析错误不回显响应正文。

### 构造与配置

| 接口 | 语义 |
| --- | --- |
| `New(cfg Config, reg *registry.Registry, breakers registry.BreakerConfig, log *accesslog.Logger) *Collector` | 构造。`breakers` 由调用方从 M0 读（`cfg.BreakerSettings()`）后传入 |
| `DefaultConfig() Config` | 保守默认值，见下表 |

`Config` 字段表：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `HealthInterval` | 3s | 健康探测周期 |
| `MetricsInterval` | 5s | 负载指标采集周期 |
| `HealthTimeout` | 2s | 单次探测超时 |
| `MetricsTimeout` | 2s | 单次采集超时 |
| `MetricsPath` | `/metrics` | 指标端点路径 |
| `HealthPath` | `/health` | 健康端点路径 |
| `MaxMetricsBytes` | 1 MiB | 限制单次指标响应体大小，防止异常后端拖垮网关 |
| `MetricsAdapter` | 空（等价 `auto`） | 全局默认 adapter；单实例可用 `SetMetricsSource` 覆盖 |
| `MetricsLabelFilters` | 空（未配置） | 覆盖 vLLM 指标解析的标签过滤口径，条目形如 `model_name=mock`，`*` 表示不加过滤。**为空时沿用历史口径**（`model_name = backend_model`）。对应 M0 的 `collector.metrics_label_filters`，见下文 |

**默认值一致性**：`cmd/gateway` 用 `cfg.CollectorIntervals()` 覆盖前两项，其默认值（3s / 5s）与 `DefaultConfig()` 一致，不构成漂移。

### Adapter 名称常量

| 常量 | 值 | 适用后端 |
| --- | --- | --- |
| `AdapterAuto` | `auto` | 按指标内容自动识别（默认） |
| `AdapterVLLM` | `vllm` | vLLM |
| `AdapterLlamaCpp` | `llamacpp` | llama.cpp |
| `AdapterNVMLSidecar` | `nvml-sidecar` | 主端点仍解析后端指标，**额外**从 sidecar 补 GPU 利用率 |

### 运行

| 接口 | 语义 |
| --- | --- |
| `(Collector) Run(ctx context.Context)` | **阻塞**运行两条循环，直到 `ctx` 结束。调用方用 `go col.Run(ctx)` |
| `(Collector) SetModelName(instanceID, modelName string)` | 登记实例对应的后端模型名 |
| `(Collector) SetMetricsSource(instanceID, adapterName, sidecarURL string)` | 登记实例的 adapter 与 NVML sidecar 地址 |
| `(Collector) Stats() (probes, failures int64)` | 累计探测次数与失败次数 |
| `(Collector) MetricsFieldStats() (valid, total int64)` | **核心字段**的有效率统计 |
| `(Collector) DecodeFieldStats() (valid, total int64)` | **decode 负载字段**的有效率统计（单独口径，见下） |
| `(Collector) AdapterUsage() map[string]int64` | 各 adapter 实际被使用的次数（返回副本） |
| `(Collector) LabelFilters() (map[string]string, bool)` | 生效的标签过滤口径（返回副本）。第二个返回值为 `false` 表示**未配置**、正在使用默认口径（`model_name = backend_model`） |

**`Run` 的前置条件**：必须在调用前用 `SetModelName` / `SetMetricsSource` 登记每个实例。未登记时 vLLM 的 `model_name` 标签过滤会失效——一台机器承载多个模型时会把别的模型的负载算到当前实例头上。（想让某个环境**故意不接受**这层过滤，用 `collector.metrics_label_filters` 显式覆盖，见下节。）

**`Run` 立即先跑一轮**（不等第一个 tick），避免网关刚启动时所有实例都处于「未知」状态。这条对验收很重要：冷启动后第一次请求就该有信号可用。

### 为什么必须能按实例配置 adapter

异构集群里 vLLM 与 llama.cpp 可能同时在线，一份配置要同时描述两者。若只能全局配置一个 adapter，llama.cpp 的 `/metrics` 在未加 `--metrics` 时返回 501，会导致 GPU / 运行数 / 队列三路信号全部不可用，**智能路由退化成盲选**（真机踩过）。

因此：`endpoints[].metrics_adapter` 是**实例级**配置项。M5 的解析顺序是「实例级 → 全局 `Config.MetricsAdapter` → `auto` 探测」。

### 自动探测的失败行为

`DetectAdapterName(body)` 按指标内容识别：含 `vllm:` 判为 vLLM，含 `llamacpp:` 判为 llama.cpp。

若端点返回 200 但内容不认识（典型原因：端点被反代到了别的服务，或后端换引擎没改配置），行为是：

1. 调 `MarkMetricsStale("无法识别的指标格式")`——**保留旧值、降置信度**，不清零；
2. **只告警一次**（`logOnce`，按实例去重），避免 5 秒一次刷爆日志;
3. 提示里明确指出「请在配置中显式指定 `metrics_adapter`，并确认 `/metrics` 指向正确的服务」。

为什么必须显式告警：否则表现只是「所有信号一直是未知」，静默且极难定位。

### 字段级有效率的用途

`MetricsFieldStats()` 返回累计的 `(有效字段数, 总字段数)`，是验收标准「预热后真实后端指标有效率 > 99%」的直接依据。

**口径是「核心字段」**（`BackendMetricsFieldCount = 7`）：GPU、运行数、排队数、prefill 吞吐、decode 吞吐、前缀命中、前缀查询。新增的 decode 负载字段**不计入**这个口径，理由见下。

**注意**：某些字段永久无效是**预期**的。典型例子是 llama.cpp 没有 GPU 指标，服务端不补 sidecar 时 `GPUUsage` 永远无效。这类情况应当在报告里单列，不要当成缺陷去「修」。

### decode 负载信号的采集与缺失语义

M5 在既有 7 个核心字段之外，另外采集 5 个 decode 负载字段，供 M7 的 TPOT 感知路由打分使用：

| 字段 | 单位 | vLLM 来源 | llama.cpp 来源（b11050 实测） | Mock |
| --- | --- | --- | --- | --- |
| `DecodeQueue` | 个 | `vllm:num_requests_waiting` | `llamacpp:requests_deferred` | ✅ 同 vLLM（**真实排队数，非恒 0**） |
| `DecodingTokens` | 个 | **无**（无此 gauge） | **无** | ✅ `vllm:num_decoding_tokens`（见下方说明） |
| `KVCacheUsage` | 0~1 | `vllm:kv_cache_usage_perc` / `vllm:gpu_cache_usage_perc` | **无** | ✅ 同 vLLM（Mock 两者都暴露） |
| `TPOTSecondsSum` + `TPOTSampleCount` | 秒 / 个（累计） | `vllm:time_per_output_token_seconds_sum` / `_count` | `llamacpp:tokens_predicted_seconds_total` / `tokens_predicted_total` | **无** |

关于上表的四条硬约束：

1. **缺失时必须保持未知，绝不清零。** 未采到的 decode 字段一律用 `registry.None[T]()`，语义与既有 7 个字段完全相同。清零的具体后果是：一个忙碌实例的 decode 队列被写成 0，调度器会认为它是「decode 最空闲的节点」并立刻灌入全部流量。
2. **成对读取。** TPOT 的两个累计量必须**同时**采到才写入，单份数据换算不出「每输出 Token 耗时」。区间增量由 M4 计算，M5 不自己存跨轮状态（adapter 是无状态的）。
3. **`DecodeQueue` 与 `QueueDepth` 在常见引擎上同源。** vLLM 的 `num_requests_waiting`、llama.cpp 的 `requests_deferred` 同时被写进 `Waiting`（→ `QueueDepth`）与 `DecodeQueue`。这是事实而非缺陷，但意味着**两者同时给非 0 权重等于把同一个物理量计入两次**；M0 的样例配置把队列权重拆成 `queue` 与 `decode_queue` 两项，就是为此留出的调节手段。
4. **`DecodingTokens` 在真机后端上不存在。** 实测确认：vLLM 只有 `gpu_cache_usage_perc` 这个比例（没有绝对 Token 量），llama.cpp b11050 没有 KV token 计数。因此该字段在真机后端上恒为无效位，M7 按「不确定」处理。管道与语义先就位，一旦引擎补上该指标，只需在 adapter 里加一行解析。
   **Mock 例外（本地可验证性）**：`services/mock-backend` 额外暴露 `vllm:num_decoding_tokens`（在途请求尚未产出的输出 Token 总数），vLLM adapter 会解析它。这不是官方 vLLM 的既有指标名——它的唯一目的是让 M5 → M4 → M7 的 decode_tokens 管道**在本地能被端到端验证**；真机上该字段仍然是无效位，不会被 0 冒充。

**为什么 decode 字段不计入「指标有效率」。** 把「引擎不暴露 decode 信号」计进总有效率，会让「真实后端指标有效率 > 99%」这条验收口径整体失真，把一个**引擎能力问题**伪装成**采集器缺陷**。因此 decode 字段的有效率由 `DecodeFieldStats()` 单独统计，需要时在报告里单列——与「llama.cpp 没有 GPU 指标」的处理方式一致。

**采集失败时的语义**（`MarkMetricsStale` 路径）：由后端采集的 decode 字段转无效位、值保留、置信度减半。**由网关请求路径观测的 EWMA TPOT 与长请求占比不受影响**——它们是两条互不相干的链路，exporter 挂掉不应该顺带废掉 TPOT 感知路由。这两项由 M11 与 M4 负责，见 `api.md` 与 `registry.md`。

### `MetricsAdapter` 接口（供新增后端格式实现）

```go
type MetricsAdapter interface {
    Name() string
    Scrape(ctx context.Context, inst registry.InstanceView, body string) (registry.BackendMetrics, error)
}
```

| 语义 | 说明 |
| --- | --- |
| `Name()` | adapter 名称，用于配置选择与日志 |
| `Scrape` | 解析指标文本。**允许返回部分有效的 `BackendMetrics`**；只有在「完全无法解析」时才返回 `error` |
| `error` 的语义 | 表示「一个字段都没解析到」。调用方会 `MarkMetricsStale(err.Error())` 并把错误文本透传到日志，因此**错误信息必须可操作**（例：`llama-server 需要 --metrics 才有 /metrics 端点`），而不是只说「采集失败」 |

内置实现：`VLLMAdapter`、`LlamaCppAdapter`、`NVMLSidecarAdapter`。

纯函数工具（与实现无关，可单独测试）：

| 接口 | 语义 |
| --- | --- |
| `ParseGPUUsage(body string) (float64, error)` | 解析 GPU 利用率，结果**归一化到 0~1 并裁剪越界值** |
| `DetectAdapterName(body string) string` | 按内容识别 adapter，识别不出返回空串 |

`ParseGPUUsage` 会裁剪越界值这一条很重要：后端偶尔会报 `0~100` 或超过 100 的瞬时值，不裁剪会让调度器的 0~1 归一化假设失效。

### 标签过滤口径可覆盖（`collector.metrics_label_filters`）

vLLM 的每项指标都带 `model_name` 标签。M5 的**默认口径**是：知道实例的
`backend_model` 时按 `model_name = backend_model` 精确过滤；不知道时不过滤。

把这条口径写死在代码里的代价实测过一次：本地 Mock 暴露的标签是
`model_name="mock"`，而 `config/config.dev.yaml` 里配的是
`backend_model=qwen2.5-14b-instruct`，于是**每一条样本都被筛掉**——
访问日志里 `metrics_scrape_failed` 87 次/轮、成功记录 0 次，
`/metrics` 上 `routecache_instance_{gpu_usage,kv_cache_usage,decode_queue_depth,decoding_tokens}`
四个 gauge 一个都不出现，路由成本模型里的 gpu（权重最大的一项）与
queue / decode_queue 全部退化成"不确定"（0.5）。而配置里没有任何地方能纠正它。

因此 M5 支持用 M0 的 `collector.metrics_label_filters` 覆盖口径：

| 取值 | 语义 |
| --- | --- |
| 未配置（空，**默认**） | 沿用默认口径：`model_name = backend_model`（已知时），否则不过滤 |
| `["model_name=mock"]` | 完全按该条目精确过滤；**忽略** `backend_model` 的默认口径 |
| `["model_name=mock", "node=mock-a"]` | 多个标签同时精确匹配 |
| `["*"]` | 显式不加任何标签过滤（接受后端暴露的全部模型） |

三条硬约束：

1. **"未配置"与"配置为不过滤"必须区分。** 默认口径是安全口径（多模型同进程部署时
   不会把别的模型的负载算到本实例头上），不能被一次空配置悄悄关掉；要关必须显式写 `*`。
2. **一个合法条目都没解析出来时回落到默认口径**，而不是当成"不过滤"；格式错误由
   M0 的 `Validate` 在启动阶段直接拒绝（网关不会带着一个拼错的过滤条件起来）。
3. **口径只影响采集侧的样本筛选**，不改变任何指标名、标签名或其语义（M2 不受影响）。

诊断：采集失败的告警文本会带上生效口径（例：`当前标签过滤 model_name=qwen2.5-14b-instruct`）。
这条很重要——否则排查者只会去查"后端暴露了什么"，而不会想到"是过滤口径把它筛掉了"。

配套的 Mock 侧参数是 `-model-name`（默认 `mock`）：本地联调可以任选
「让 Mock 报配置里的模型名」或「用配置覆盖采集口径」，两条路都有回归测试锁住。

### vLLM 前缀缓存真实信号

vLLM adapter 只接受成对的 `prefix_cache_hits` / `prefix_cache_queries`（兼容带 `_total` 与旧 `gpu_` 前缀的同名成对指标）。两者都是累计 token counter，且必须使用同一 `model_name` 标签过滤；不得用孤立的 hits 或其他模型的查询数当分母。M4 在连续两次有效样本间计算 `Δhits / Δqueries`；引擎重启导致任一计数器回退时，该轮命中率无效，下一轮重新建立基线。

vLLM 已知实例的后端模型名时，GPU、运行数、队列及全部前缀计数器都必须带 `model_name` 过滤；不得在过滤失败后回退到无标签读数，否则多模型同进程部署会把其他模型的负载混入当前实例。

### 副作用

| 行为 | 说明 |
| --- | --- |
| 网络 | 对每个实例的 `HealthPath` 与 `MetricsPath` 定期发 HTTP 请求 |
| 状态写入 | **只写 M4**（`MarkProbeSuccess/Failure`、`UpdateMetrics`、`MarkMetricsStale`、`TryHalfOpen`）。不写磁盘、不写配置 |
| goroutine | `Run` 内部在自己的调用栈上跑循环，**不额外派生 goroutine**，由 `ctx` 控制退出 |
| 日志 | 采集失败按实例去重后告警一次 |

## 禁止事项

1. **不得把两条循环合并。** 健康探测失败与指标采集失败必须有不同后果。合并后一个 exporter 挂掉会摘除健康实例。
2. **不得让采集失败把节点标记为不健康。** 采集失败只走 `MarkMetricsStale`。
3. **不得把解析不到的字段写成 0 并标为有效。** 这是历史缺陷（旧实现把未解析到当 0 且标记有效，等于把「未知」伪造成「空闲」），修好后不要退回。
4. **不得在采集失败时清空已有值。** 保留旧值 + 降置信度是 M4 的契约，M5 必须遵守。
5. **不得把告警改成每次失败都打。** 5 秒一次 × N 实例会淹没日志。用去重后的 `logOnce`。
6. **`Scrape` 实现不得在成功返回时留下未初始化字段。** 未采到的字段必须用 `registry.None[T]()`，不能用零值 `Some(0)`。
7. **不得在 M5 里做调度或缓存决策。** 它只负责「把观测写进 M4」。

越界时应怎么办：需要支持一个新的后端指标格式（TGI / SGLang / Triton 等）→ 在 `internal/collector/adapter.go` 里新增一个 `MetricsAdapter` 实现并在 `buildAdapter` 注册，同时更新本文档与 `endpoints[].metrics_adapter` 的可选值说明。这属于 M5 单模块改动，可以直接做。需要 M4 新增信号字段 → 走铁律 5。

## 变更记录

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


2026-11-11：补齐响应超限、部分读失败、非有限数值和计数转换溢出保护；独立健康/指标超时并拒绝重定向，保持字段未知/旧值保留的契约。新增边界回归，指标名与标签未改变。

| 日期 | 变更 |
| --- | --- |
| 2026-11-22 | 探活、被动摘除、半开和推理试探统一使用带原因的 `breaker_transition`。停止采集时的取消不会计入主动探活失败。 |
| 2026-09-20 | 首次编写。冻结契约：健康探测与负载采集为两条独立循环且失败后果不同；`Run` 阻塞且立即先跑一轮；`Run` 前必须用 `SetModelName` / `SetMetricsSource` 登记；adapter 解析顺序为实例级 → 全局 → auto 探测；解析不出的字段不得写成 0 而必须用 `registry.None[T]()` 的无效位；采集失败保留旧值并降置信度、按实例去重告警一次；`MetricsFieldStats` 为字段级累计计数且部分字段永久无效属预期；`DefaultConfig` 的 3s/5s/2s/2s/1MiB 取值。 |
| 2026-09-23 | 校准 vLLM 前缀缓存真实信号：成对采集同源 hits / queries counter，已知模型时所有 vLLM 指标严格按 `model_name` 过滤；计数器重置由 M4 的增量命中率语义处理。 |
| 2026-09-25 | **新增 decode 负载采集**（TPOT 感知路由的数据源）：`BackendMetrics` 新增 `DecodeQueue` / `DecodingTokens` / `KVCacheUsage` / `TPOTSecondsSum` / `TPOTSampleCount` 五个字段，vLLM 与 llama.cpp adapter 分别解析；新增 `DecodeFieldStats()`，decode 字段不计入既有「指标有效率」口径；新增 `MetricsFieldCount` 之外的有效位语义说明与「缺失绝不清零」的硬约束。**未改动任何既有字段、adapter 名称或采集周期。** 实测记录：本机 Mock 暴露 `vllm:num_requests_running` / `num_requests_waiting` / `gpu_cache_usage_perc` / `prefix_cache_hits_total` / `prefix_cache_queries_total` / `gpu_prefix_cache_hit_rate`；llama.cpp b11050 暴露 `prompt_tokens_total` / `prompt_tokens_cached_total` / `prompt_seconds_total` / `tokens_predicted_total` / `tokens_predicted_seconds_total` / `n_decode_total` / `n_tokens_max` / `spec_decode_*` / `prompt_tokens_seconds` / `predicted_tokens_seconds` / `requests_processing` / `requests_deferred` / `n_busy_slots_per_decode`——**两者都不暴露 TPOT 直方图与「当前生成 Token 总数」**，因此 TPOT 的主来源是网关请求路径（M11 → M4），M5 采集的后端 TPOT 只作兜底。 |
| 2026-09-25 | **标签过滤口径可配置（修「整条 /metrics 采集链在本地 Mock 上完全失效」）**：新增 `Config.MetricsLabelFilters`（对应 M0 `collector.metrics_label_filters`）与 `(Collector) LabelFilters()`；`VLLMAdapter` 新增 `LabelFilters` 字段。**默认行为逐字节不变**（未配置时仍是 `model_name = backend_model`，有回归测试守着 `internal/collector/label_filter_test.go`）。另：`VLLMAdapter` 新增解析 `vllm:num_decoding_tokens`（Mock 暴露，真机无效位）；「未解析到任何 vLLM 指标」的错误文本改为**带上生效的标签过滤口径**，否则该告警会把排查方向指向后端而掩盖过滤口径对不上这一根因。**未改动任何指标名、标签名、采集周期与既有字段语义。** |
| 2026-09-25 | **修复采集失败告警的去重被成功路径清空**：`scrapeOne` 旧行为是"HTTP 200 就 `delete(lastErr[实例])`"，于是"取到响应但一个字段都没解析出来"这类失败**每轮都重新告警一次**（实测标签口径对不上时 5 秒一条，一轮下来刷屏），与本文档「禁止每次失败都打告警、用去重后的 `logOnce`」直接冲突。现在只有 `applyMetrics` 真正写入信号（至少解析出一个字段）才调用 `clearScrapeError` 清除去重状态；`applyMetrics` 相应改为返回 `bool`（未导出函数，不构成对外接口）。**告警语义未变，变的是频次**：同一实例同一原因在恢复前只告警一次。 |
