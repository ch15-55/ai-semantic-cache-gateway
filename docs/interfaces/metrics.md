# 接口文档 · M2 指标口径

## 配置热更新与脱敏指标

| 指标 | 标签和口径 |
| --- | --- |
| `routecache_config_reloads_total` | `outcome` 为 `success`、`validation_error` 或 `io_error`。按已鉴权的热更新提交计数。 |
| `routecache_config_generation` | 无标签。启动代次为 1，成功提交后递增的 Gauge。 |
| `routecache_pii_redactions_total` | `rule,mode`。按实际替换的敏感片段计数。已脱敏的缓存回放复用替换结果。 |

## v3-4 协议与双轨指标

| 指标 | 标签和口径 |
| --- | --- |
| `routecache_protocol_requests_total` | `protocol` 取 `openai_chat`、`openai_responses`、`anthropic_messages`。`stream` 为请求布尔值，`status` 为状态码。鉴权或解析前结束且未取得流式标记时计作 `false`。 |
| `routecache_reasoning_ttft_seconds` | `model`。从网关进入请求到获得首个非空思考文本的秒数。 |
| `routecache_content_ttft_seconds` | `model`。从网关进入请求到获得首个非空正文字符的秒数。 |
| `routecache_tool_result_cache_total` | `outcome` 取 `hit`、`miss`、`stored`、`denied_write`、`invalidated`。前四项按请求计数，`invalidated` 按作废的结果数计数。 |

双轨直方图只记录上游观测。访问日志字段为 `first_reasoning_ttft_ms` 和 `first_content_ttft_ms`。流式样本在完整 SSE 事件到达时记时，终值通过 HTTP trailer 返回。非流式样本以完整 JSON 到达时间作为上界，存在两轨时两值相同。

`routecache_instance_prefix_cache_hit_ratio` 按实例和模型导出最近有效区间的后端 Prefix 计数差分比值。缺测时删除该实例的样本。Grafana 同时显示 L1、L2、L3 的请求命中率与 Prefix 的后端比值。

## 职责与边界

负责定义并维护**对外暴露的 Prometheus 指标名、标签集合与类型**，以及提供一个只读的 `http.Handler` 供抓取。

指标名与标签是**跨模块契约**：`deploy/grafana/` 的看板、`deploy/prometheus/` 的抓取配置、`tests/` 的时序诊断脚本都直接依赖它们。改一个指标名等于让所有下游同时失效，因此本模块的变更都属于破坏性变更。

2026-10-29：未命中分桶和 offered/accepted/success 放在 `/debug/miss-tail` 与 `/debug/pressure`，不新增 Prometheus 指标名或标签。调度忙原因新增 `长输入保留容量` 与维度 `connections`，既有标签字符串未改。

| 路径 | 允许读写 |
| --- | --- |
| `internal/metrics/metrics.go` | ✅ 本模块 |
| `internal/metrics/*_test.go` | ✅ 本模块 |
| `deploy/grafana/dashboards/`、`deploy/prometheus/` | ⚠️ 指标口径变更时**必须同步改**（看板 JSON 与抓取配置直接引用指标名） |
| `internal/api/observability.go` | ❌ 调用方（请求完成、缓存与延迟指标写入） |
| `internal/api/server.go` | ❌ 调用方（挂 `/metrics` 路由） |
| `cmd/gateway/main.go` | ❌ 调用方（构造 `New()`） |
| `internal/registry/` | ❌ 数据来源（M11 把 M4 的信号转成快照后喂进来） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### v3-2 分布式协同

| 指标及标签 | 计量口径 |
| --- | --- |
| `routecache_distributed_admission_total{model,instance,outcome}` | `acquired`、`rejected`、`released`、`renewed`、`fallback` 按事件计数。`reclaimed` 增加被 Acquire 清除的过期成员数。 |
| `routecache_singleflight_distributed_total{role,outcome}` | Leader 的 `leader_ok`、`leader_fail` 按共享写回结果计数。Follower 的 `follower_pubsub_hit`、`follower_poll_hit`、`follower_takeover`、`follower_timeout` 按进程内协调者计数。`fallback` 属于 Redis 操作失败时的角色。 |
| `routecache_l3_pool_requests_total{role,endpoint,outcome}` | 统计每个实际端点调用，包括切换后的调用。结果为 `ok`、`error`、`timeout`、`canceled`，半开探测使用 `probe_` 前缀。 |
| `routecache_l3_pool_breaker_state{role,endpoint}` | `0` 关闭，`1` 打开，`2` 半开。状态变化同时记录 `l3_pool_breaker_state` 日志。端点标签去除 URL 查询参数。 |

### Agent 与 SLO

| 指标 | 类型 | 标签 |
| --- | --- | --- |
| `routecache_cache_tool_policy_total` | Counter | `outcome` 取 `allowed_readonly`、`denied_write`、`denied_all`、`denied_invalid` |
| `routecache_slo_requests_total` | Counter | `tier` 取 `gold`、`silver`、`best-effort`，`outcome` 取 `met`、`missed_ttft`、`missed_tpot`、`missed_both`、`shed`、`error` |
| `routecache_slo_goodput_ratio` | Gauge | `tier`。进程内累计 `met / total`，同次抓取中的比值和计数来自同一快照 |

工具策略结果位于访问日志的 `cache_tool_policy`。SLO TTFT 取网关入口到首个可见输出 Flush 完成的时间，TPOT 取首末可见输出 Flush 间隔除以输出 token 间隔数。单 token 与一次交付的缓存回放 TPOT 为 0。非流式回源用正文写完成时刻记录 TTFT，多 token TPOT 缺测计入 `error`。失败、快丢与超时也计入分母。

访问日志提供 `tier`、`slo_met`、`slo_shed`、`slo_outcome` 和目标及实测预算字段。排队快丢同时记入 `routecache_queue_rejected_total{reason="slo_shed"}`，可在 `/debug/instances?explain=<model>` 的 `queue.slo` 查每档等待、快丢和完成计数。

扣减开启后，访问日志记录 `slo_estimated_prefill_ms` 与 `slo_dispatch_deadline_ms`。后者是相对网关入口的毫秒数。`queue.slo.queue_by_tier` 提供各档最近一个进入队列检查的样本。因 gold 保护而在首次选点等待的请求记录 `slo_headroom_wait: true`。

### 物理 PD

| 指标及标签 | 类型 | 口径 |
| --- | --- | --- |
| `routecache_disaggregated_pd_requests_total{model,outcome}` | Counter | 每次终态计一次，取 `disaggregated_ok`、`bypass_short`、`prefill_error`、`decode_error` 或 `fallback_unified`。 |
| `routecache_disaggregated_pd_prefill_seconds{model}` | Histogram | Stage 1 已发起的上游往返时间，包含响应体读取。 |
| `routecache_disaggregated_pd_handoff_seconds{model}` | Histogram | Stage 1 响应读取完成到 Stage 2 发出的网关耗时，包含租约移交和 Decode 选点。 |

访问日志随回源记录 `pd_mode`、阶段实例、`pd_outcome` 及已观测的阶段耗时。回退成功计为 `fallback_unified`，Stage 1 失败原因仍写入该条访问日志。

### 软 PD

`routecache_soft_pd_decisions_total{model,role}` 对每次成功预留计一次。角色为 `prefill_isolated`、`decode_protected`、`prefix_exempt` 或 `fallback`。选中达到对应干扰水位的副本时计为 `fallback`。

`/debug/instances` 在功能启用时提供每副本的 `soft_pd` 对象，含 `prefill_inflight_tokens`、`active_decode` 和 `role`。实例角色为 `balanced`、`prefill_heavy`、`decode_heavy` 或 `mixed`。

### 请求阶段直方图（2026-10-29，独立新增指标）

`ObserveLatencyPhase(backendID, phase string, seconds float64)` 对 nil 安全。只接受有限、非负秒数；真实观测零值计入，缺测不调用。`phase` 固定白名单：`gateway_auth`、`gateway_parse`、`cache_exact`、`cache_semantic`、`queue_wait`、`dispatch`、`conn_wait`、`upstream_headers`、`backend_queue`、`prefill`、`retry`、`first_token`、`decode`、`batch_wait`、`prefill_interference`，未知阶段忽略且不创建时序。

新增 `routecache_latency_phase_duration_seconds{backend,phase}` histogram，backend 由 M11 已选配置实例 ID 传入，空串归 `unassigned`，禁止请求 ID、提示词或任意用户输入作为标签。M11 在 `metrics.latency_phases.enabled` 开启且 Metrics 已装配时，对去重后的每条时间线、每个实际观测阶段记录一次；不依赖 8192 环形缓冲保留长度。既有指标名、标签与口径保持。

`conn_wait`/`backend_queue`/`prefill` 嵌套于 `upstream_headers`；各阶段不能相加求整体 P99。`decode` 是首末正文交付窗口，不是生成 TPOT；`batch_wait` 与 `prefill_interference` 是代理量。未进入的队列/重试和缺失的上游阶段不产生样本。后台查询必须看 `_count` 的覆盖差异，不能把没有时序当成零。

查询示例：`histogram_quantile(0.99, sum by (le, backend, phase) (rate(routecache_latency_phase_duration_seconds_bucket[5m])))`。它给出分桶估计的阶段分位数，不实现逐请求尾部贡献分解；严格拆账仍需逐请求 CSV 与访问日志。

### 构造与获取

| 接口 | 语义 |
| --- | --- |
| `New() *Metrics` | 创建一套指标。使用**独立的 `prometheus.Registry`**，不注册进 `prometheus.DefaultRegisterer`——单元测试并行创建多个实例不会 panic（`TestRegistryIsolated` 守着这条） |
| `(Metrics) Registry() *prometheus.Registry` | 暴露底层 registry |
| `(Metrics) Handler() http.Handler` | 返回抓取处理器（`promhttp`）。**本身不做鉴权**，鉴权交给 M11 / 反代 |
| `const Namespace = "routecache"` | 所有指标名的公共前缀 |

**nil 安全**：下表全部 `Record*` / `Update*` / `Observe*` 方法都**对 `nil` 接收者安全**（内部第一行 `if m == nil { return }`）。这是刻意的——`EnableMetrics` 未调用时 `s.metrics` 就是 nil，调用方不需要在业务路径上到处判空。

### 写入方法

| 方法 | 语义 | 单位 / 值域 |
| --- | --- | --- |
| `RecordRequest(model string, status int, cacheStatus string, stream bool, d time.Duration)` | 一条请求结束 | `d` 含流式整体时长 |
| `ObserveTTFT(model, backendID, cacheStatus string, d time.Duration)` | 首 Token 延迟 | 秒（直方图） |
| `ObserveTPOT(model, backendID string, d time.Duration)` | 每输出 Token 耗时 | 秒（直方图）。**仅对流式有意义**。口径**含网关排队**（已发布，刻意保留） |
| `RecordTokens(model string, prompt, completion int)` | 累计 token | 个 |
| `RecordCacheLookup(result CacheResult)` | 一次缓存查询 | `result` 必须取 `CacheResult*` 常量 |
| `RecordCacheLayerHit(layer string)` | 某层命中 | `layer` 为 `L1` / `L2` / `L3`；L3 仍使用既有 `HIT` 查询结果口径 |
| `UpdateCacheLayers(layers ...CacheLayerSnapshot)` | 刷新各层容量（Gauge） | — |
| `RecordEviction(layer, reason string)` | 淘汰条目 | — |
| `RecordRouteDecision(model, backendID, strategy string, cost float64)` | 一次调度决策 | `cost` 为成本函数得分 |
| `RecordOutputClassDecision(model, backendID, class string)` | 一次按输出长度档位归属的调度决策 | `class` 取 M7 的 `OutputClass.String()`（`short` / `medium` / `long` / `xlong`）。`class` 为空串时**不写入**（无档位可归属，写一个空标签值会污染基数）。**分池关闭时 M11 也会调用**——档位分类与"分池开没开"无关，开启前后的按档分布必须来自同一个口径才可比 |
| `RecordAffinity(model string, raw, gate float64)` | 亲和度与其门控系数 | **均为 0~1** |
| `RecordRejection(instance, reason string)` | 候选被硬过滤剔除 | `reason` 取 M7 的 `FilterReason`。**`instance` 标签的语义是实例 ID，且只有实例 ID**：网关级的拒绝改走 `RecordGatewayGateRejected`（见下） |
| `RecordAdmissionGate(instance, gate, dimension string)` | 一次**准入门的预算判定剔除** | `gate` ∈ `queue`（等待队列已达上限）/ `capacity`（在途 Token 或解码流槽位已满）；`dimension` ∈ `waiting_requests` / `inflight_tokens` / `decode_streams`。`instance` 或 `gate` 为空时不写入 |
| `RecordAdmissionReserveRejected(instance, reason string)` | 一次**原子预留失败** | `reason` 取 M7 的 `FilterReason`（预留失败类：并发上限 / Token 预算 / Token 速率 / 准入预算）。`instance` 为空时不写入 |
| `RecordGatewayGateRejected(model, reason string)` | 一次**网关级**（非实例级）拒绝 | `model` / `reason` 任一为空时不写入。M11 当前取 `backend_overloaded` |
| `ObserveDecodeObservation(model, class, backend string, obs DecodeObservation)` | 一次**纯解码**观测（**一次观测写两个直方图**）。**取代了已删除的 `ObserveDecode`** | `obs.DecodeMS` 是毫秒（内部换算成秒）；`class` 为空或 `DecodeMS <= 0` 时不写入；TPOT 仅在 `obs.Valid` 时写入。**它不含任何除法**——`TPOTPureMS` 由 M11 的 `DecodeObservation` 构造点算好（冻结 §1）。`backend` / `reason` 只进 `decode_observation_total`，不进这两个直方图的标签 |
| `RecordDecodeObservation(reason, backend string)` | 一次 decode 观测的**结果与原因**（**含被禁用的样本**） | `reason` 取冻结 §2.1 的 7 项封闭枚举；枚举外的值**不写入**；`backend` 为空时不写入。`Valid=false` 也必须计数——"没有样本"与"样本被禁用"是两件完全不同的事 |
| `RecordSchedViolation(backend, tier, reason string)` | 一次调度决策的预算违约原因 | `reason` 取冻结 §3 的 12 项；`tier` ∈ `short`/`medium`/`long`/`xlong`。任一不在枚举内则**跳过**（不折叠成 `other`，那会突破基数上界）。`none` 也要记：它是分母 |
| `RecordSchedConfidence(backend, confidence string)` | 一次决策所用信号的置信度 | `confidence` 取冻结 §4 的 4 项（`high`/`medium`/`low`/`invalid`）；枚举外跳过 |
| `ObserveSchedPredictionError(kind, tier string, errorMS float64)` | **预测 − 实际**（毫秒，可负） | `kind` ∈ `ttft`/`tpot`；`tier` 同上。**预测值不做标签**（冻结 §7） |
| `ObserveSchedSlack(kind, tier string, slackMS float64)` | 预算余量（毫秒，= 预算 − 预测，可负） | 同上。余量与超支在同一个直方图上，让"离 0 多近"可读 |
| `ObserveSchedPrefixSaving(backend string, tokens int64)` | 一次前缀命中的**可省 prefill Token 数** | 只观察 `tokens > 0` 的样本（0 是绝大多数请求的常态，会把分布淹没）。**Token 数不做标签** |
| `ObserveSchedProjectedDecodeLoad(backend string, load float64)` | 一次预计 decode 负载 | 只观察 `load >= 0`。连续量不做标签 |
| `SetGuardState(instance, state string)` | 写某实例当前的守卫状态 | `state` 取冻结 §5 的 3 项。**先把全部枚举值写 0 再把当前值写 1**，否则会留下两条同时为 1 的序列 |
| `RecordGuardTransitionReason(instance, reason string)` | 一次守卫迁移的**原因** | `reason` 取冻结 §5 的 11 项；枚举外跳过。与既有的 `guard_transitions_total`（回答"几次"）分工，后者**一字未改** |
| `SetGuardBaselineAge(instance string, ageMS float64)` | 写守卫基线年龄 | 负值不写入（时钟回拨会在看板上造成不可能的尖峰） |
| `RecordCapacityReleaseWakeup(lane string, coalesced bool)` | 一次 capacity-release 唤醒 | `lane` ∈ `short`/`long`。⚠️ **调用点在 M7 的队列 dispatcher**（owner: m7-admit）；M11 只登记家族与写入方法 |
| `ObserveL3QueryLatency(stage string, milliseconds float64)` | 一次 L3（语义缓存）查询耗时 | **毫秒**；`stage` 取冻结 §7 的 5 项。无 `result`/`tenant`/`query` 标签 |
| `UpdateInstances(items []InstanceSnapshot)` | 刷新实例级快照（Gauge） | — |
| `RecordInstanceError(instance, model string)` | 一次实例失败尝试 | 客户端取消不得调用 |
| `RecordRateLimited(tenant, dimension string)` | 一次限流拒绝 | `dimension` 取 M10 的 `Result.Dimension` |
| `RecordAffinityOverride(model, mode string, factor float64)` | 一次亲和覆盖判定 | `mode` 取 M7 的覆盖模式常量；`mode` 为空时不写入 |
| `ObserveQueueWait(model, class string, d time.Duration)` | 一次排队等待 | `class` 取 M7 的输出档位名；秒制直方图 |
| `RecordQueueRejected(model, class, reason string)` | 一次排队拒绝 | `reason` ∈ `queue_full` / `wait_timeout` / `closed` / `client_canceled` |
| `SetQueueDepth(class string, depth int)` | 刷新队列深度 | Gauge；仅在排队路径上调用 |
| `RecordRetry(model, result string)` | 一次跨节点重试 | — |
| `RecordUpstreamFailure(instance, kind string)` | 一次上游失败 | `kind` 为失败分类 |

### 指标清单

全部指标名前缀为 `routecache_`。

**请求与延迟**

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `requests_total` | Counter | `model`, `status`, `cache_status`, `stream` | 四标签组合。`cache_status` 必须与「缓存查询结果」常量一致，否则会与 `/debug/cache` 对不上账（历史上踩过，见 `../../README.md`） |
| `request_duration_seconds` | Histogram | `model`, `stream` | 含流式整体时长 |
| `ttft_seconds` | Histogram | `model`, `backend_id`, `cache_status` | 决赛核心指标，看 P99。缓存命中以 `backend_id="cache"`、`cache_status="HIT"` 记录；后端实例标签仍为实例 ID |
| `tpot_seconds` | Histogram | `model`, `backend_id` | 仅流式 |
| `tokens_total` | Counter | `model`, `direction`（`prompt` / `completion`） | 用于算吞吐与成本 |
| `inflight_requests` | Gauge | 无 | 网关自身在途数 |
| `request_body_bytes` | Histogram | `model` | 长上下文场景的关键观测项 |

**缓存**

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `cache_lookups_total` | Counter | `result` | 命中率由 `cache_layer_hits_total / cache_lookups_total` 算 |
| `cache_layer_hits_total` | Counter | `layer` | `L1` / `L2` 用于判断 Redis 收益；`L3` 表示 enforce 语义回放，不与精确缓存命中率混算 |
| `cache_stores_total` | Counter | 无 | 写入条目数 |
| `cache_store_errors_total` | Counter | 无 | 写入失败次数 |
| `cache_singleflight_merged_total` | Counter | 无 | 被合并的请求数 = 未产生额外推理的请求数 |
| `cache_entries` | Gauge | `layer` | 各层当前条目数 |
| `cache_evictions_total` | Counter | `layer`, `reason` | 因容量或过期被清理 |

**调度与亲和**

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `route_decisions_total` | Counter | `model`, `backend_id`, `strategy` | 观察路由分布是否倾斜 |
| `output_class_decisions_total` | Counter | `model`, `backend_id`, `class` | **按输出长度档位**（`short` / `medium` / `long` / `xlong`）与选中实例统计的决策数。`route_decisions_total` 只能回答"总共去了哪几台"，回答不了"**长请求**去了哪几台"——而长短请求分池的全部命题都在后半句上。**分池关闭时同样记录**：档位是一次纯分类（只读 `max_tokens`），两轮实验的按档分布因此可比 |
| `route_cost` | Histogram | `model` | 成本得分分布，验证是否落在合理区间 |
| `affinity_raw` | Histogram | `model` | **未经**负载门控的原始亲和度 |
| `affinity_gate` | Histogram | `model` | 门控系数。偏低说明实例偏忙，亲和收益让给了负载保护 |
| `backend_rejected_total` | Counter | `instance`, `reason` | 对应 M7 硬过滤规则 |

**实例状态**

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `instance_healthy` | Gauge | `instance`, `model` | 1 健康 / 0 不健康 |
| `breaker_state` | Gauge | `instance`, `model` | **枚举数值**：0 closed / 1 half_open / 2 open |
| `instance_inflight` | Gauge | `instance`, `model` | 网关侧统计的在途数 |
| `instance_ewma_ttft_seconds` | Gauge | `instance`, `model` | **秒**。M4 内部以毫秒存储，M11 转换后传入 |
| `instance_gpu_usage_ratio` | Gauge | `instance`, `model` | 显存/计算水位，值域 **0~1** |
| `instance_errors_total` | Counter | `instance`, `model` | 实例失败尝试累计数；客户端取消不计入 |

**decode 负载（TPOT 感知路由的观测面）**

以下五个是**新增**指标（2026-09-25）：新增不会打断既有看板或时序数据；本次改动**没有重命名、没有改动任何既有指标的名字或标签集**。

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `instance_ewma_tpot_seconds` | Gauge | `instance`, `model` | **秒/backend output token**。每输出 Token 耗时 EWMA，M11 仅在请求完成后以有效 backend `timings.predicted_per_token_ms` 更新；缺少该字段时跳过 TPOT 更新。它与兼容交付观测 `decode_tpot_seconds` / `tpot_pure_ms` 来源不同，不能互相替代。TPOT 感知路由的主要输入，长输出场景的决赛观测项 |
| `instance_decode_queue_depth` | Gauge | `instance`, `model` | 个。等待被调度进 decode 的请求数（后端自报，M5 采集） |
| `instance_decoding_tokens` | Gauge | `instance`, `model` | 个。当前正在生成的 Token 总数（后端自报）。⚠️ vLLM 与 llama.cpp b11050 **实测都不暴露**该指标，因此常见后端上它不会出现 |
| `instance_long_request_ratio` | Gauge | `instance`, `model` | 0~1。长输出请求占比，来自**网关请求路径**的输出长度观测。阈值由 `collector.long_output_tokens` 配置 |
| `instance_kv_cache_usage_ratio` | Gauge | `instance`, `model` | 0~1。KV Cache 使用率。vLLM 取 `gpu_cache_usage_perc`；llama.cpp 实测不暴露。与 `instance_gpu_usage_ratio` 同量纲但语义不同：它回答「KV 还能装多少上下文」 |

**写入约定的坑（与 `instance_gpu_usage_ratio` 完全一致）**：这五个 Gauge 都是「**仅当信号有效时才写入**」——信号缺失时**不写**（保留上次的值），而不是写 0。写 0 会把「我们不知道」变成「这个实例的 decode 最空闲」，从而把流量错误地引向一个我们其实不了解的节点。

其中 `instance_ewma_tpot_seconds` 与 `instance_long_request_ratio` 的有效性由「有没有请求路径样本」决定（M4 的 `EWMATPOTSamples > 0` / `LongRequestSamples > 0`），**与 `/metrics` 能否抓到无关**。这样即使后端不暴露任何 decode 指标，TPOT 感知路由的观测面依然存在。

**剩余 Token 工作量与三级过载门（2026-09-25 新增）**

以下五个同样是**新增**指标：不重命名、不改变任何既有指标的名字或标签集，因此既有看板与历史时序数据不受影响。它们描述的是本次升级引入的调度对象——"实例还剩多少 Token 要做、预计要排多久、现在处于哪一级准入状态"。

与上一组的关键差别：**这一组全部来自网关请求路径**，不依赖后端 `/metrics`。

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `instance_tokens_inflight` | Gauge | `instance`, `model` | 个。所有活跃请求的**预计剩余 Token 总量**。请求进行中随进度下降，请求结束或断开时立即扣减 |
| `instance_active_decode` | Gauge | `instance`, `model` | 个。处于 decode 阶段（已收到首 Token）的活跃请求数 |
| `instance_instant_tpot_seconds` | Gauge | `instance`, `model` | **秒/输出块**。流式**进行中**观测的瞬时 TPOT（EWMA）。与 `instance_ewma_tpot_seconds` 的分工：后者在请求结束后更新、口径稳定；前者每 N 个输出块或每 T 毫秒更新一次，对长请求反应快得多 |
| `instance_decode_pressure_seconds` | Gauge | `instance`, `model` | **秒**。`tokens_inflight × EWMA_TPOT`，即"把当前在途 Token **串行**处理完需要多久"。它是 M7 预计排队时间的分子（除以实例并行度即得排队时间） |
| `instance_overload_state` | Gauge | `instance`, `model` | 枚举：**0 正常 / 1 拥塞（只接短请求）/ 2 过载（不接收新请求）** |

**写入约定（与 `instance_gpu_usage_ratio` 的那条约定**不同**，必须分清）**：

| 指标 | 写法 | 理由 |
| --- | --- | --- |
| `instance_tokens_inflight`、`instance_active_decode` | **无条件写入** | 它们是网关侧统计的**权威值**，"0"是真实值而不是未知。做成"仅有效才写"会让一个真正空闲的实例永远停留在上一次的非零值上，看板读到的积压是假的 |
| `instance_instant_tpot_seconds` | 仅当有过瞬时样本时写入 | 它是观测值，缺失时保留上次的值比写 0 安全 |
| `instance_decode_pressure_seconds` | 仅当能取到 TPOT 时写入 | 同上；TPOT 优先取瞬时值，回退 `EWMATPOTMS` |
| `instance_overload_state` | 仅当过载门已启用时写入 | 未启用时"状态"没有意义。写 0 会让人以为"门是开着的且一切正常" |

**准入与纯解码时间（2026-09-26 新增，改造 1 / 2 与两个计量缺陷的修复）**

以下五个是**新增**指标。本次改动是**纯新增**：**没有重命名、没有改动任何既有指标的名字、标签集合或既有标签取值**（`tpot_seconds`、`backend_rejected_total`、`queue_wait_seconds` 等的名字、标签与数值语义一字未动），因此既有看板与历史时序数据不受影响。

| 指标名 | 类型 | 标签（顺序） | 说明 |
| --- | --- | --- | --- |
| `admission_gate_total` | Counter | `instance`, `gate`, `dimension` | 实例被**准入门的预算判定**剔除的次数。`gate` ∈ `queue`（等待队列已达上限）/ `capacity`（在途 Token 或解码流槽位已满）；`dimension` ∈ `waiting_requests` / `inflight_tokens` / `decode_streams`。**两道门必须分开计量**：前者该削峰或换后端，后者该扩容——只用一个 `backend_rejected_total` 回答不了这个选择 |
| `admission_reserve_rejected_total` | Counter | `instance`, `reason` | **原子预留失败**的次数（并发上限 / Token 预算 / Token 速率 / 准入预算）。修的是缺陷：这条路径此前**整类拒绝不计入任何指标**——"全部候选都预留失败"直接返回 `ErrAllAtCapacity`，既不记录决策指标也没别处统计它，只出现在访问日志的一段文本里 |
| `gateway_gate_rejected_total` | Counter | `model`, `reason` | **网关级**（非实例级）拒绝的次数，例如"整个模型下没有可用容量"。与 `backend_rejected_total` 的分工：**后者的 `instance` 标签只放真实实例 ID**。修的是缺陷：此前网关级拒绝被写进 `backend_rejected_total` 的 `instance` 标签、传的却是**模型名**，同一个标签里混装了两种语义 |
| `decode_seconds` | Histogram | `model`, `class` | **纯解码墙钟时长**（首 Token → 末 Token，**不含网关排队等待**），单位秒。Buckets：0.005 / 0.01 / 0.025 / 0.05 / 0.1 / 0.25 / 0.5 / 1 / 2 / 5 / 10 / 30 |
| `decode_tpot_seconds` | Histogram | `model`, `class` | 每输出 Token 的**纯解码**耗时（秒/Token），即**不含网关排队**的 TPOT。Buckets：0.001 / 0.002 / 0.005 / 0.01 / 0.02 / 0.05 / 0.1 / 0.2 / 0.5 / 1 |

**为什么三者是三个指标而不是一个带 `mode` 标签的指标**：实例级硬过滤剔除、实例级预留失败、网关级拒绝是三个层次的事实。塞进一个指标会让查询者必须记住 `mode` 与 `instance` 标签的取值组合才知道自己在看什么——那正是本次要修掉的那类问题。

**为什么新增一对 decode 指标而不是改 `tpot_seconds`**：既有的 `tpot_seconds` 把"网关排队等待"与"真正的 decode 时间"混在一起（它的分母来自 `(总耗时 − TTFT) / (输出 Token 数 − 1)`，而总耗时里包含请求在**网关等待队列**里停留的那一段）。高负载下这段等待可以与被测的 decode 时间同量级，"TPOT 变差了"既可能是后端真的变慢、也可能只是网关排队变长了，而两者的处置方式完全不同。**`tpot_seconds` 是已发布口径，本模块不动它的任何名字、标签或数值语义**；新增的这一对与它并存，`decode_seconds` 与既有的 `queue_wait_seconds` 相加才是这段请求在网关侧的总停留时间，于是**"TPOT 变化里有多少是排队造成的"可以直接读出**。标签里刻意没有 `instance`：按实例分层的 TPOT 已由 `tpot_seconds` 的 `backend_id` 维度提供，这一对按**输出档位**（`class`）分层更有用——排队时间与档位强相关。

**写入约定**：

- `ObserveDecode` 由**一次观测**同时写两个直方图：`decode_seconds` 在 `decodeMS > 0` 时始终写入；`decode_tpot_seconds` 只在 `completionTokens > 1` 时写入（首 Token 的耗时已计入 TTFT，再算进 decode 阶段会系统性低估；单 Token 响应用 `completionTokens − 1 = 0` 做分母会得到 `Inf`/`NaN`）。**测不出来的样本不写入**——写一个 0 会把"测不出来"混进"解码耗时为零"。
- **空标签跳过**：`class` 为空时不写入；`RecordAdmissionGate` 在 `instance` 或 `gate` 为空时不写入；`RecordAdmissionReserveRejected` / `RecordGatewayGateRejected` 在 `instance` / `model` / `reason` 为空时不写入。缺归因维度的样本只会污染基数。
- **`backend_rejected_total` 的 `instance` 标签语义收窄为"只放真实实例 ID"**：网关级拒绝改走 `gateway_gate_rejected_total`。`reason` 的取值集合本次**新增**了准入门的两个原因（`实例等待队列已达上限` / `实例准入容量预算已满`），属于新增方向，既有取值一字未改。

**限流与重试**

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `rate_limited_total` | Counter | `tenant`, `dimension` | `dimension` = `qps` / `concurrency` / `global_qps` / `global_concurrency` |
| `retries_total` | Counter | `model`, `result` | — |
| `upstream_failures_total` | Counter | `instance`, `kind` | 上游失败次数。`kind` ∈ `status_5xx` / `status_4xx` / `timeout` / `transport` / `unknown`。**本次把它接线**：该家族已定义、也有写入方法，但生产路径**零调用者**（只出现在测试里）⇒ `/metrics` 上恒为空，是一个"看起来零失败、实际什么都没测到"的读数 |

**P99 导向的归因面（2026-09-26 新增，M11 补齐 20 个独立指标）**

以下 18 个是**新增**家族：不改任何既有指标的名字、标签集或数值语义，因此既有看板与历史时序数据不受影响。

它们回答的**不是**"系统整体怎么样"，而是**"是谁把并发压下来的"**。上一轮排查的真实困境是：`mock-a` 的 P99 不降，而 `/metrics` 上**没有任何一条读数**能说明它的并发有没有被限制住、被哪一层限制住。四个控制器（准入门 / AIMD / 尾保护 / 放大守卫 / DRR）共用同一份生效预算，只看"P99 变了没有"无法归因到其中任何一层。因此这一组的每一个指标都对应一个**可独立回答的子问题**。

| 指标名 | 类型 | 标签（顺序） | 说明 |
| --- | --- | --- | --- |
| `prefill_seconds` | Histogram | `model`, `backend_id`, `class` | **prefill 阶段耗时（秒）**：首 Token 之前、**已扣除网关排队**的那一段。补任务书 §七 的 `prefill_ms`。TTFT 含排队、prefill 不含——两者混成一个指标时无法回答"变慢的是网关还是后端"。Buckets 与 `queue_wait_seconds` 同量级 |
| `decode_tpot_p95_seconds` | Gauge | `model`, `class` | **纯解码 TPOT 的 P95**（秒/Token），来自网关进程内的滚动窗口（512 样本，每个采集周期重算）。与 P99 **成对读取**：只看 P99 无法区分"尾部变差"与"整体变慢"。样本不足时**不写入**（而不是写 0） |
| `decode_tpot_p99_seconds` | Gauge | `model`, `class` | 纯解码 TPOT 的 P99（秒/Token），同一份窗口派生。**不替代实验侧从原始 CSV 算的分层 P99**——它用于在线归因 |
| `instance_output_tokens_per_second` | Gauge | `instance`, `model` | 实例的**实时输出 Token 吞吐**（Token/秒），即容量感知评分的分母。它在调度器内部**早就算好了**（`CapacitySnapshot`），此前只出现在诊断接口上、没有任何指标出口 ⇒ 报告里无法回答"选点当时认为谁更快" |
| `instance_inflight_samples` | Histogram | `instance`, `model` | 实例在途请求数的**分布**（由 M11 周期性采样，每次观察一个当前值）。Buckets：1/2/3/4/5/**6**/7/8/10/12/16/24/32/48/64 —— **拐点 6 附近必须有边界**，否则"conc>6 占比"只能靠插值估算。用法：`histogram_quantile(0.99, sum by (le,instance)(rate(…_bucket[1m])))` |
| `instance_inflight_above_knee_ratio` | Gauge | `instance`, `model` | 该实例在**采样窗口内**（32 个采样点）处于放大区（在途 > 拐点）的采样占比（0~1）。拐点取自 `routing.amplification_guard.knee_inflight`——**指标与守卫必须用同一个数** |
| `client_cancelled_total` | Counter | `model`, `stage` | 客户端取消（断开）次数，`stage` ∈ `queued`（在网关队列里等待时离开）/ `sending`（请求已发出、首字节前）/ `streaming`（流式转发中）。**必须与失败分开计量**：把取消记成服务端失败会误熔断健康实例（`AGENTS.md` 红线），而此前取消只出现在访问日志的 `terminal` 字段里 |
| `predicted_backend_total` | Counter | `model`, `predicted` | **评分阶段的首选**实例（排序键最小者），即"没有任何份额约束与随机打散时会发给谁"。与 `route_decisions_total{backend_id}`（实际对象）是**不同的量**，不要相加 |
| `decision_redirect_total` | Counter | `model`, `reason` | 实际派发对象与评分首选不同的次数。`reason` ∈ `tie_break`（分差在 epsilon 内加权随机）/ `fair_share`（DRR 份额约束改写）/ `fallback`（准入门回退放行）/ `reserve_retry`（首选预留失败退到次优）。**四者互斥且按此优先级取一个**：多个原因同时成立时叠加会让"这一次到底为什么换了"仍然无法回答 |
| `predicted_eta_seconds` | Histogram | `model`, `strategy` | `estimated_completion` 策略下选中候选的预计完成时间（秒）。预测值与实际完成时间的差是评估该准则的唯一手段 |
| `predicted_wait_seconds` | Histogram | `model`, `class` | 容量感知模式下选中候选的**预计排队等待**（秒）= 在途 Token ÷ 实时吞吐。与 `predicted_eta_seconds` 单位相同但**口径不同**（后者是 ETA 三元之和），因此是两个指标而不是一个带 `mode` 标签的指标 |
| `instance_adaptive_slots` | Gauge | `instance`, `model` | 动态并发控制器（AIMD）当前收敛到的槽位数。生效预算是 `min(配置预算, 控制器槽位)` ⇒ 这是"是谁把并发压下来的"最直接的一条读数 |
| `instance_tail_guard_state` | Gauge | `instance`, `model` | 尾延迟保护状态：0 正常 / 1 保护中。未启用时**不写入**（保留上次值）而不是写 0——写 0 会让人以为"守卫开着且一切正常" |
| `instance_amplification_guard_state` | Gauge | `instance`, `model` | 放大守卫状态：0 正常 / 1 守卫中（在途越过放大拐点且尾延迟随之上升，槽位被钉到拐点）。**与 `instance_tail_guard_state` 分开两个家族**：前者看"尾部形状"、后者看"是不是在放大区里"，合并之后无法归因 |
| `guard_transitions_total` | Counter | `instance`, `model`, `guard`, `event` | 守卫的状态迁移与槽位调整次数。`guard` ∈ `tail_guard` / `amplification_guard`；`event` ∈ `enter` / `exit` / `decrease` / `increase`。规范 §五 要求"记录进入、退出与触发原因"：进出次数在这里，**原因**在决策日志与 `/debug/instances`（原因是一段自由文本，**不做标签值**——它会带来无界基数） |
| `scheduler_fallback_total` | Counter | `model`, `reason` | 准入门回退与"全部候选都忙"的归因。`reason` ∈ `p2c` / `least_pressure`（回退策略，**会绕过准入门**、允许超预算）/ `gate_only`（有候选但只被门挡住、且没有回退策略 ⇒ 拒绝）/ `all_busy`（候选集本来就空或全被非门原因剔除）。只看 `route_decisions_total{strategy=fallback_*}` 只能回答"有多少次"，回答不了"这轮实验的预算到底被绕过了多少" |
| `kv_capacity_rejected_total` | Counter | `instance` | 因 KV Cache 压力到临界值被剔除的次数（任务书 §七 的 `kv_capacity_rejected_total`）。**与 `backend_rejected_total` 双写**（后者继续记 `reason=KV 压力已达临界值`）：双写让既有家族的**取值集合不变**、看板不断，同时给出一条独立可查的时间序列——与 `admission_gate_total` 的处理方式完全同构 |
| `instance_capacity_source` | Gauge | `instance`, `model`, `source` | 吞吐估计的来源（1 = 本条生效，**四个标签值同时只有一个为 1**）：`fresh` / `last` / `cluster` / `min`（另有 `stale` / `none` 两个由 `CapacitySourceSnapshot` 给出的取值）。只看数值无法回答"这个数是实测的还是兜底的"，而两者可信度完全不同 |

**写入约定**（与既有家族一致，逐条给出理由）：

- **空标签值不写入**：`prefill_seconds` 在 `model` / `class` 为空时跳过；`client_cancelled_total` 在 `stage` 为空时跳过；`predicted_backend_total` 在 `predicted` 为空（例如回退路径根本没有评分首选）时跳过；`guard_transitions_total` 在 `instance` / `guard` / `event` 任一为空时跳过。
- **非正数不写入**：`prefill_seconds` 在时长 ≤ 0 时跳过；`instance_output_tokens_per_second` 在吞吐 ≤ 0 时跳过（那表示"还没有任何有效观测"，写 0 会让看板上这个实例看起来"完全跑不动"）；`decode_tpot_p95/p99` 在 p95 ≤ 0 时**两个都不写**（两个值必须由**同一份窗口**派生，分别写入会让同一时刻的两个值来自不同样本集，甚至出现 p95 > p99）。
- **`instance_inflight_above_knee_ratio` 的 0 是真实值**（"从没进过放大区"），必须写入；只有 < 0（构造异常）才跳过。
- **两个来源 Gauge 必须成对更新**：`instance_capacity_source` 切换来源时先 `ClearInstanceCapacitySources` 把旧值清零再写新值。没有这一步，一次来源切换会在看板上留下**两条同时为 1** 的时间序列（旧值永远不会自己归零），"当前用的是哪个"就再也读不出来。
- **累计量必须差分**：`guard_transitions_total` 的输入是 M7 `ControlSnapshot` 里的**累计计数**，而 Prometheus Counter 只接受增量 ⇒ 由 M11 的 `StatsCollector` 做差分（与 `cache_singleflight_merged_total` 同一处理）。首次见到某实例时**只登记基线、不补记历史**——补记会在第一轮出现一个无法归因的巨大台阶。
- **分位数在采集周期上重算**：`ObserveDecodeTPOT` 只把样本放进滚动窗口，排序发生在 `StatsCollector.sync()`（**不在请求路径上**）。每个样本都排序会让写入变成热路径上的 O(n log n)。

**三个"已定义但生产零调用者"的家族本次接线**：`upstream_failures_total`（写入点：发送段的失败收尾与重试收尾，**客户端取消走独立分支、不计入上游失败**）、`cache_stores_total` / `cache_store_errors_total`（写入点：M8 `Stats.Stores` / `Stats.StoreErrors` 的累计量差分）、`cache_evictions_total`（写入点：M8 分层 `Evictions` / `Expired` 的累计量差分，`reason` ∈ `capacity` / `expired`）。

**接线点选在采集侧而不是逐个写入点**，理由是**覆盖完整**：缓存写入有三条路径（非流式直存、流式 leader 写、SingleFlight 移交），逐点插桩漏掉任何一条都会重新制造同一个盲区；而 M8 的 `Stats` 是这三条路径的公共汇合点。代价是"最坏延迟一个采集周期"——对"缓存写入失败了没有"这类秒级告警完全够用，且**不改变任何写入语义**。

**已识别的改进建议（本轮明确不实施，需上级授权）：给 `decode_tpot_seconds` 加 `instance` 标签**

| 项 | 内容 |
| --- | --- |
| **它是什么** | 把 `routecache_decode_tpot_seconds{model,class}` 的标签集扩成 `{model,instance,class}`（或新增一个带 `instance` 的同口径直方图） |
| **为什么它有价值** | 它是"**每实例纯解码 P99**"的**最短路径**：有了 `instance` 维度，PromQL 一句 `histogram_quantile(0.99, sum by (le,instance)(rate(...)))` 就能得到每实例的纯解码尾部分位数。而目前每实例的纯解码 P99 **在指标面上不存在**——既有的 `tpot_seconds` 有 `backend_id` 但**含网关排队**（拿它当后端变慢读数是混装），而三个与 TPOT 相关的 Gauge（`instance_instant_tpot_seconds` / `instance_ewma_tpot_seconds` / `instance_decode_pressure_seconds`）**都是单值、无法算分位数**，进程内也不做每实例分位数 |
| **为什么本轮不做** | ① **它碰 M2 高危红线**——`AGENTS.md` 明确列了"改 M2 的指标名或标签"，改标签集会打断 `deploy/grafana/dashboards/` 的看板与**既有时间序列的跨运行可比性**，而实验正在跑；② **更关键的是它不会改善判定**：本项目的全部验收口径（pooled / exclusive / paired / stratified / per-backend / per-tier 的 P99）**都从 loadgen 的原始 CSV 离线计算，不经过这个指标** ⇒ 改它只增加风险、不改变任何结论。**上级裁决：不批，登记为已识别的改进建议** |
| **如果将来要做** | 首选**新增**一个家族（例如 `decode_tpot_by_instance_seconds{model,instance,class}`）而**不是**改既有标签集：新增不打断历史时序、可并行对照，代价只是多一条序列与一点基数。**并且应在实验窗口之外做**，同一轮里不要动任何正被测量的指标 |
| **本轮的替代方案** | 用三条**新增**读数回答同一个问题：`instance_inflight_samples`（每实例在途分布 ⇒ p50/p90/p99 + `conc>6` 占比）、`instance_output_tokens_per_second`（选点当时认为该实例多快）、`instance_adaptive_slots` 与两个守卫状态（谁把并发压住的） |

**权威口径指引（哪个 TPOT 指标说了算）**：现状是**并存**而不是"已分离完毕"——

| 指标 | 口径 | 用途 |
| --- | --- | --- |
| `tpot_seconds{model,backend_id}` | **含网关排队**（已发布口径，刻意不替换） | 与历史轮次**可比**的对外口径。只看它的看板仍然在混装 |
| `decode_tpot_seconds{model,class}` | **纯解码**（已扣排队） | 回答"TPOT 变化里有多少是排队造成的" |
| `decode_tpot_p95/p99_seconds{model,class}` | 纯解码的**尾部分位数**（进程内窗口） | 在线归因；**不替代**实验侧从原始 CSV 算的分层 P99 |

⇒ **做 OFF/ON 对照时必须以 `decode_tpot_*` 为准**，并在报告里写明用的是哪一个；只引用 `tpot_seconds` 会把网关自己的排队算进后端变慢里。

**明确没有做的一件事**：给 `decode_tpot_seconds` 加 `instance` 标签以直接算每实例 P99 —— 那属于 `AGENTS.md` 高危红线（改 M2 既有指标的标签集会打断看板与时序数据），**需要先报告**。本次改用"每实例在途分布 + 每实例吞吐 + 控制器槽位/守卫状态"三条新增读数来回答同一个问题，并已把这条待决策项登记在案。

**动态覆盖前缀亲和（2026-09-25 新增，第 5 项方案）**

以下两个是**新增**指标：不重命名、不改变任何既有指标的名字或标签集，因此既有看板与历史时序数据不受影响。

它们存在的**唯一理由**是把「前缀命中收益」与「TPOT 过载保护」分成两条可独立阅读的证据——这正是第 5 项方案的硬要求：

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `affinity_override_total` | Counter | `model`, `mode` | 前缀亲和被动态覆盖的次数，按判定模式区分。`mode` ∈ `off`（未启用）/ `keep`（保留）/ `reduce`（降权）/ `break`（按倍数打破）/ `overload`（过载门打破）/ `no_signal`（无信号不干预）。**`keep` 与 `reduce|break|overload` 的比值直接回答"亲和收益有多少被让给了负载保护"**；`overload` 与 `break` 分开计数，因为前者来自过载门的状态机、后者来自 decode 压力的相对倍数，处置方式不同 |
| `affinity_override_factor` | Histogram | `model` | TPOT 过载保护系数（0~1）的分布。1.0 表示亲和完整保留、0 表示被打破 |

**为什么不能只看 `affinity_gate`**：`affinity_gate` 记录的是**负载门控**（GPU / 队列 / 并发占比 / 错误率），它回答"这个实例整体忙不忙"；而亲和收益下降到底是"实例整体忙"（该扩容）还是"decode 压力相对偏高"（该削峰或换实例），只有把两个系数分开才回答得了。混在一起时两种机制互相抵消、无法归因。

**写入约定**：`mode` 为空串时**不写入**（无判定可归属，写一个空标签值会污染基数，与 `output_class_decisions_total` 的处理一致）。与 `affinity_raw` / `affinity_gate` 一样，只对 `AffinityRaw > 0` 的候选记录——没有可共享前缀的请求记录它们只会污染分布。

**网关排队与背压（2026-09-25 新增，第 6 项方案）**

同样是**新增**指标。它们回答"背压这一层到底有没有在工作"：

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `queue_wait_seconds` | Histogram | `model`, `class` | 网关排队等待时长分布（秒）。这段时间**直接叠加在 TTFT 上**，是"用一点 TTFT 换 TPOT 稳定"这笔交易的代价面。`class` 取 M7 的输出档位名（`short`/`medium`/`long`/`xlong`） |
| `queue_rejected_total` | Counter | `model`, `class`, `reason` | 排队拒绝次数。`reason` ∈ `queue_full`（等待队列已满 → **429**）/ `wait_timeout`（等待超过上限 → **503**）/ `closed`（网关退出中 → 503）/ `client_canceled`（排队期间客户端离开 → 499）。**必须分开统计**：合并成一个值会让"该调客户端配额还是该扩后端容量"无法从指标上回答 |
| `queue_depth` | Gauge | `class` | 等待队列当前深度，按档位区分。非 0 说明有请求正在等待容量，而不是被立刻拒绝 |

**写入约定**：`class` / `reason` 为空串时不写入。`queue_depth` 只在**排队路径**上刷新——请求进出队列时各更新一次；没有排队时它保持 0，因为最后一次排队结束时正好会把它刷新为 0，不需要额外的定时器。队列未启用（默认）时这三个指标都不会出现。

**B15 冻结 §7：双预算 slack 调度的投影面（2026-09-27 新增，12 个家族）**

以下十二个全部是**新增**家族：不重命名、不改变任何既有指标的名字、标签集合或既有标签取值，因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与历史时序数据均不受影响。新指标可选的看板面板属于后续工作（M15），不在本次改动内。

| 指标名 | 类型 | 标签 | 基数上界 | 说明 |
| --- | --- | --- | --- | --- |
| `sched_violation_total` | Counter | `violation_reason`(§3) × `tier` × `backend` | 12 × 4 × 实例数 | 预算违约原因。`none` 也记——它是分母 |
| `sched_confidence_total` | Counter | `signal_confidence`(§4) × `backend` | 4 × 实例数 | 决策信号的置信度 |
| `sched_prediction_error_ms` | Histogram | `kind` ∈ {ttft, tpot} × `tier` | 2 × 4 | **预测 − 实际**（毫秒，可负）。Buckets 含负值且过 0 |
| `sched_slack_ms` | Histogram | `kind` × `tier` | 2 × 4 | 预算余量（毫秒，可负） |
| `sched_prefix_saving_tokens` | Histogram | `backend` | 实例数 | 可省 prefill 的 Token 数。**Token 数是观测值不是标签** |
| `sched_projected_decode_load` | Histogram | `backend` | 实例数 | 预计 decode 负载 |
| `decode_observation_total` | Counter | `reason`(§2.1) × `backend` | 7 ×（实例数 + 1） | 含 `Valid=false`。缓存回放使用 `reason="cache_replay",backend="cache"` |
| `guard_state` | Gauge | `guard_state`(§5) × `instance` | 3 × 实例数 | 枚举 Gauge（1 = 当前状态），切换时旧值写 0 |
| `guard_transition_total` | Counter | `transition_reason`(§5) × `instance` | 11 × 实例数 | 迁移**原因**。⚠️ 与既有的 `guard_transitions_total`（复数，标签 `instance,model,guard,event`）是**两个家族**，名字只差一个 `s`：前者回答"为什么"，后者回答"几次" |
| `guard_baseline_age_ms` | Gauge | `instance` | 实例数 | 基线年龄。基线陈旧是隐性故障 |
| `capacity_release_wakeups_total` | Counter | `lane` ∈ {short, long} × `coalesced` ∈ {true,false} | 2 × 2 | 让"合并唤醒有没有生效"成为可证伪的。⚠️ 调用点在 M7 |
| `l3_query_latency_ms` | Histogram | `stage`(§7，5 项) | 5 | **毫秒**（与仓库其余 `_seconds` 直方图不同，是冻结文件的显式选择） |

**枚举标签的闸门**：以上全部枚举标签都过 `sched_projection.go` 的 `inEnum`；枚举外的值**跳过该次写入**，而不是折叠成 `other`——折叠会凭空多出一个取值，让"取值集合 ≤ 冻结条目数"这条上界失效，也就让 `sched_cardinality_test.go` 的断言失去意义。

**明确禁止进标签的东西**（冻结 §7）：请求 ID、完整 prefix、动态预算值与预测值、`prefix_saving_tokens`、压力值、tenant、prompt 内容。`TestSchedValueFamiliesAreNotLabeled` 会逐家族断言标签名集合，任何人加第二个标签都会立刻失败。

**写入约定的坑（与 `instance_gpu_usage_ratio` 完全一致）**：`slots`、`decode_throughput_tok_s`、`signal_ts_ms`、`baseline_age_ms` 这类量在**没有来源时字段不出现**，不写 0。写 0 会把"不知道"变成"确实是零"——例如 `slots=0` 会让人以为"控制器开着且收敛到 0 个槽位"。

### 辅助类型

| 类型 | 字段 | 语义 |
| --- | --- | --- |
| `CacheResult` | — | 字符串枚举 |
| `DecodeObservation` | `CompletionTokens`, `DecodeMS`, `TPOTPureMS`, `Valid`, `Reason` | 冻结 §1 的**唯一 TPOT 源**。由 M11 在流式收尾构造一次、不可变；M2 只负责写。字段名与类型逐字来自冻结文件，**不得增删改**。`Valid=false` 的样本必须被禁用（不进 EWMA、不进分位、不计吞吐） |
| `CacheLayerSnapshot` | `Layer`, `Entries`, `Evictions`, `Expired` | `UpdateCacheLayers` 的入参 |
| `InstanceSnapshot` | `ID`, `Model`, `Healthy`, `Breaker`, `Inflight`, `EWMATTFT`, `GPU`, `GPUValid`, `Failures`, `EWMATPOT`, `EWMATPOTValid`, `DecodeQueue`, `DecodeQueueValid`, `DecodingTokens`, `DecodingTokensValid`, `LongRequestRatio`, `LongRequestRatioValid`, `KVCacheUsage`, `KVCacheUsageValid`, `TokensInflight`, `ActiveDecode`, `InstantTPOT`, `InstantTPOTValid`, `DecodePressure`, `DecodePressureValid`, `Overload`, `OverloadValid` | `UpdateInstances` 的入参 |

`CacheResult` 可取值（**必须用这些常量，不要自己拼字符串**）：

| 常量 | 值 | 何时用 |
| --- | --- | --- |
| `CacheResultHit` | `HIT` | 命中并回放 |
| `CacheResultMiss` | `MISS` | 未命中且允许写入 |
| `CacheResultMerged` | `MERGED` | 由 SingleFlight 合并 |
| `CacheResultBypass` | `BYPASS` | 门控拒绝，绕过缓存 |
| `CacheResultError` | `ERROR` | 缓存本身出错 |
| `CacheResultDisabled` | `DISABLED` | 缓存未启用 |

`InstanceSnapshot` 的三个语义坑：

| 字段 | 单位 / 值域 | 坑 |
| --- | --- | --- |
| `Breaker` | `int`，取 M4 的 `BreakerState` 转 int | 是 **0-based 枚举**，不是布尔 |
| `EWMATTFT` | **秒**（`float64`） | M4 的 `Signals.EWMATTFTMS` 是毫秒，传进来之前要 `/1000.0` |
| `GPU` / `GPUValid` | 0~1 / 布尔 | `GPUValid == false` 时**不写入指标**（保留上次的值），而不是写 0。因为「显存真的是 0」与「采集不到」是两件事 |
| `EWMATPOT` | **秒**（`float64`） | M4 的 `Signals.EWMATPOTMS` 是毫秒，传进来之前要 `/1000.0`，与 `EWMATTFT` 同口径。「有值」不代表性有效：有效性看 `EWMATPOTValid`（= `EWMATPOTSamples > 0`） |
| `DecodeQueue` / `DecodingTokens` | 个 | 与 `GPUValid` 同一约定：`*Valid == false` 时不写入 |
| `LongRequestRatio` / `KVCacheUsage` | 0~1 | 同上；有效性看对应的 `*Valid` 字段 |
| `Failures` | `int64` | 注册中心累计失败数；M11 同时在每次失败尝试时增量记录 `instance_errors_total` |
| `TokensInflight` / `ActiveDecode` | 个 | **权威值，无条件写入**（0 是真实值，不是"未知"） |
| `InstantTPOT` | **秒/输出块**（`float64`） | M4 的 `Signals.InstantTPOTMS` 是毫秒，传进来之前要 `/1000.0`。有效性看 `InstantTPOTValid`（= `InstantTPOTSamples > 0`） |
| `DecodePressure` | **秒**（`float64`） | `tokens_inflight × TPOT`，调用方算好再传。有效性看 `DecodePressureValid` |
| `Overload` | `int`，0/1/2 | 三级过载门状态枚举。`OverloadValid == false`（过载门未启用）时**不写入** |

### 副作用

- 全部写入方法是**纯内存操作**，不动磁盘、不起 goroutine、不阻塞。
- 调用方法是**并发安全**的（`prometheus` 客户端保证）。
- **不主动推送**。指标只在 `/metrics` 被抓取时通过 `Handler()` 输出。

### 文档标签作废

| 指标 | 类型 | 口径 |
| --- | --- | --- |
| `routecache_cache_tag_invalidations_total{layer,outcome}` | Counter | 每条已执行管理回执在每层累加一次。`layer` 为 `L1`、`L2`、`L3`，`outcome` 为 `success`、`error`、`disabled`。 |
| `routecache_cache_tag_deleted_entries_total{layer}` | Counter | 累加对应回执中的物理删除数。L1 只统计处理请求的进程。 |

鉴权失败与参数校验失败不产生作废计数。指标不带租户或标签原文。

### 跨模型级联

| Counter | 口径 |
| --- | --- |
| `routecache_cascade_decisions_total{entry_model,tier,reason}` | 每条入口请求计一次初始分类，包含缓存命中和合并请求。`tier` 为 `fast` 或 `strong`。分类原因为 `header_fast`、`header_strong`、`long_prompt`、`tools`、`complexity` 或 `simple`。 |
| `routecache_cascade_escalations_total{entry_model,reason}` | 每次请求切换至强模型计一次。原因为 `refusal`、`truncated`、`empty` 或 `upstream_error`。 |
| `routecache_cascade_estimated_cost_total{entry_model,tier}` | 累加已调用上游的费用估算，计入已丢弃的小模型尝试。优先使用上游 `usage`。缺失时用输入估算和已收到的输出估算。纯缓存交付记零。 |
| `routecache_cascade_estimated_cost_saved_total{entry_model}` | 累加成功回源请求的正向节省。用最终交付 token 数计算一次强模型的参考费用，再扣除本请求全部尝试的费用。请求没有正向节省时累加 `0`，净节省可用同负载对照臂总费用计算。 |

访问日志记录 `cascade_entry_model`、`cascade_initial_tier`、`cascade_decision_reason`、`cascade_score`、`cascade_features` 及最终的 `cascade_tier`、`cascade_model`、`cascade_escalated`、`cascade_reason`。`cascade_fast`、`cascade_strong` 分别记录 `attempts`、`tokens` 和 `cost`，`cascade_estimated_cost` 与 `cascade_estimated_cost_saved` 对应请求级费用和正向节省。

## 禁止事项

1. **不得改指标名或标签集合而不改看板。** `deploy/grafana/dashboards/routecache-dashboard.json` 与 `deploy/prometheus/prometheus.yml` 直接引用指标名。改 M2 必须同一次改动里改 M15。
2. **不得给标签塞无界取值。** 标签值来自租户 ID、实例 ID、模型名。**租户 ID 来自请求头**，用无界值做标签会导致 Prometheus 基数爆炸。新增带 `tenant` 标签的指标前必须确认口径（`rate_limited_total` 的 `tenant` 是既有设计，改动它需要一并评估基数）。
3. **不得把 `Metrics` 注册进全局 `DefaultRegisterer`。** 会让并行单元测试 panic，也会让宿主程序无法控制暴露面。
4. **不得在 M2 里做鉴权。** `/metrics` 不做业务鉴权是刻意选择（标准实践是网络层隔离），安全边界由 M11 的反代与部署拓扑保证。
5. **不得在写入方法里做单位换算的业务判断。** 单位换算由调用方（M11）完成，M2 只负责「写入给定值」。唯一例外是直方图的秒制约定，那是 M2 自己声明的口径。
6. **不得让 `UpdateInstances` 写 Counter。** Counter 只能 `Inc`/`Add`，不能 `Set`；实例错误必须由 M11 的失败路径调用 `RecordInstanceError` 增量记录。
7. **不得把动态量放进标签。** 预测耗时、slack、Token 数、压力值、L3 延迟、预算值一律是**观测值**。标签只接受冻结给出的封闭枚举；枚举外的值**跳过**而不是折叠成 `other`（折叠会突破基数上界）。
8. **不得在 M2 里重建 TPOT 分母。** `max(输出 Token 数 − 1, 1)` 只在 `internal/api/decode_observation.go` 的 `decodeMSFloor` 里形成一次；M2 只写 `DecodeObservation` 里已经算好的值。
9. **不得在任何地方再加一处"耗时 ÷ (输出 Token 数 − 1)"。** 这条**不是靠人读代码守的**：`internal/api/projection_test.go` 的 `TestSingleTPOTComputationSite` 会
   **剥离注释后扫描全仓全部生产 `.go` 源码**，并断言三件事——
   ① 没有任何"耗时量 ÷ (输出 Token 数 − 1)"出现在 `internal/api/decode_observation.go` 之外；
   ② 分母形成点（`float64(输出 Token 数 - 1)`）恰好 `1 + len(非 TPOT 分母白名单)` 个；
   ③ 没有任何别的文件引用分母助手 `decodeMSFloor`（引用即代表在别处造分母）。
   **加一处除法 → 测试立刻失败。** 合并审查的判据原文就是"仓库里是否还存在第二处 `DecodeMS /` 或 `/ (CompletionTokens-1)`"。
10. **"块/Token 比值"不是 TPOT 分母——两者必须区分开。** 这是本仓库反复踩过的坑，因此把判据写进契约：

    | 表达式 | 是什么 | 允许的处置 |
    | --- | --- | --- |
    | `耗时 ÷ (输出 Token 数 − 1)` | **每 Token 耗时**（TPOT）。分子一定是时间量（`...MS` / `...seconds` / `...duration` / `tpot`） | 只允许出现在 `decode_observation.go` 的 `decodeMSFloor` 里 |
    | `已生成块数 ÷ (输出 Token 数 − 1)` | **无量纲比值**（块/Token）。分子是**计数**，不是时间 | 正当用途；登记进 `nonTPOTDenominatorAllowed` 白名单并写明理由 |

    当前白名单只有一条：

    | 文件 | 用途 | 归属 |
    | --- | --- | --- |
    | `internal/registry/registry.go` | M4 的单位折算：把"毫秒/输出块"折成"毫秒/输出 Token" | **M4**（M11/M2 无权修改，只登记） |

    **把两者混为一谈的后果**：要么把正当的比值判成违规（守卫变噪声，最终被关掉），要么把真正的 TPOT 重算放过去（`decode_tpot_seconds`、`decode_tpot_p95/p99`、访问日志的 `tpot_pure_ms` 与调度器的预测值悄悄分叉，而分叉之后**没有任何一个面能看出是谁错了**）。新增白名单条目必须写清"为什么它不含时间量"。

越界时应怎么办：需要新指标 → 先确认它属于哪个语义域，读本文档看是否已有可复用的指标；确实需要新增 → 在「变更记录」登记后由 M2 加字段与写入方法，同时通知 M11 补调用点、M15 补看板面板。
**要加"除以输出 Token 数"的地方 → 停下来**：先判断上表的两行判据属于哪一行；属于第一行就必须改成消费 `DecodeObservation`，属于第二行则登记白名单并说明理由。

## KV 事件指标

- `routecache_prefix_kv_events_total{instance,type}` 统计已应用的 `stored`、`removed`、`cleared` 增量事件。
- `routecache_prefix_kv_event_blocks_total{instance,type}` 统计增量覆盖的块数。快照单独重建视图。
- `routecache_prefix_kv_confirmed_blocks{instance}` 和 `routecache_prefix_kv_stream_connected{instance}` 分别记录实证驻留块数和新鲜事件视图状态。过期视图两项均为 0。
- `routecache_prefix_kv_event_lag_seconds{instance,type}` 记录引擎时间戳到网关收到事件的间隔，依赖双方时钟同步。

## 变更记录

2026-11-27：M11 为缓存回放发布 `backend="cache"` 计数。回放仍排除于解码耗时、TPOT 直方图和实例信号。

2026-10-29：新增独立阶段直方图与 ObserveLatencyPhase；仅记录实际观测、去重后时间线，不改变既有指标。

| 日期 | 变更 |
| --- | --- |
| 2026-11-28 | v3-3 增加物理 PD 结果与阶段直方图，以及 SLO 估计和派发截止字段。 |
| 2026-10-01 | 明确 `instance_ewma_tpot_seconds` 只接收有明确 backend generation timing 的完成请求；既有指标名、标签、单位换算与 `decode_tpot_seconds` 写入口径保持不变。它和交付窗口估计来源不同，TPOT 比较须按来源筛样。 |
| 2026-09-29 | **记录 cache-hit TTFT**：缓存命中首次成功写入响应体时写入既有 `ttft_seconds`，标签 `backend_id="cache"`、`cache_status="HIT"`；不设置 `X-Backend-Id`，因此缓存时延不会伪装为后端实例 TTFT。指标名与标签集合未变。 |
| 2026-09-27 | **修正 `capacity_release_wakeups_total` 的 HELP / 文档真伪（D8 接线后遗留的过期文案），并写明其口径是下界**。① **原文案已作废**：`metrics.go` 与 `sched_projection.go` 里写着"接线前本家族无序列"——D8 之后 M11 的 `syncCapacityReleaseWakeups` 每个抓取周期都在把 M7 的 `QueueStats.ReleaseWakeups` 透传进来，实测已产出 `{coalesced="false",lane="short"}` / `{coalesced="true",lane="short"}` 真实序列。**一条与事实相反的 HELP 会把人引向"指标没接线"这条错路**，而真正的故障（合并没有生效）恰好表现为"序列存在但 `coalesced="false"` 的速率与请求速率同阶"——两者处置方向完全相反。② **口径写明为下界**：写入方法 `RecordCapacityReleaseWakeup` 的 `inEnum(lane, ReleaseLanes)` 会丢弃归不进 `{short, long}` 的唤醒（只带实例 ID 的 `unspecified\|*` 键），该读数仍在 M7 的 `QueueStats.ReleaseWakeups` 里可读。判读后果必须写进 HELP：**本计数为 0 只能证明"没有带档位的唤醒"，不能证明"没有唤醒"**；判读合并效果须与队列侧的 redispatch 读数交叉核对。③ ⚠️ 本次**只改 HELP 文本与文档注释**，未触碰任何指标的 `Name`、`[]string` 标签集合、枚举值、写入方法签名或数值语义 ⇒ Grafana 看板与既有历史时序数据不受影响。`go test -count=1 ./internal/metrics/...` 通过。 |
| 2026-09-27 | **`instance_ewma_tpot_seconds` 的口径写明为纯 decode（第 1 步 · Token 级计量统一）；`ObserveDecode` 的第二处 TPOT 除法由 m11-project 的补丁删除（上级裁决）。** ① **本补丁不改 `internal/metrics/` 的任何代码**（按上级裁决"取 m11-project 的删除"，我已放弃对 `metrics.go` 的 hunk，也不自行删除别人模块的方法）。② **口径说明（本补丁的实质贡献）**：`instance_ewma_tpot_seconds` 的输入从"含网关排队"变成**纯 decode**——M11 现在把 `registry.PureDecodeTPOTMS` 的结果喂进 M4 的 `OnRequestDecodeUnit`，与访问日志 `tpot_pure_ms`、`decode_tpot_seconds`、`decode_tpot_p95\|p99` 同源。**含排队的口径仍在 `tpot_seconds` 上，一字未改**（已发布口径，两把尺子刻意并存）。`ObserveTPOT` 那一行也补了"口径含网关排队"的说明。③ **第二处除法的处置**：`ObserveDecode` 内部的 `decodeMS / 1000 / (completionTokens − 1)` 是仓库里第二处 TPOT 除法。我在补丁里**删掉了它在 `internal/api/server.go` 的生产调用点**（按裁决第 ④ 步），**方法本身由 m11-project 的补丁删除**，两个直方图改由 M11 的 `DecodeObservation` 写入。**合并后全仓只剩 `registry.PureDecodeTPOTMS` 一处 TPOT 除法**（`server.go` 的 `tpotMS` 是已发布的含排队口径、`registry.go` 的 `generatedChunks/(completionTokens-1)` 是块/Token 比值，两者都在白名单里）。④ **未重命名、未改动任何既有指标的名字、标签集合或既有标签取值**，**未新增任何指标**（无基数变化），因此 `deploy/grafana/dashboards/` 与既有历史时序数据不受影响。 |
| 2026-09-27 | **禁止事项新增第 9 / 10 条（契约补强，无代码改动）**。① **第 9 条：把"唯一 TPOT 源"从注释变成机械守卫**。`internal/api/projection_test.go` 的 `TestSingleTPOTComputationSite` 剥离注释后扫描**全仓全部生产 `.go` 源码**，断言"耗时 ÷ (输出 Token 数 − 1)"只出现在 `internal/api/decode_observation.go`、分母形成点恰好 `1 + 白名单条目数` 个、无人引用分母助手 `decodeMSFloor`。**后续任何流加一处除法都会被测试挡住**，不必依赖人工审查。② **第 10 条：把"块/Token 比值 ≠ TPOT 分母"写成判据并给出白名单**。判据是**分子的种类**——分子是时间量（`...MS` / `...seconds` / `...duration` / `tpot`）⇒ 属于 TPOT，只允许唯一计算点；分子是计数 ⇒ 属于无量纲比值，登记 `nonTPOTDenominatorAllowed` 白名单并写明理由。当前白名单仅一条：`internal/registry/registry.go` 的 M4 单位折算（块/Token，**M11/M2 无权修改，只登记**）。**为什么必须区分**：混为一谈的后果要么是把正当比值判成违规（守卫变噪声、最终被关掉），要么是把真正的重算放过去（`decode_tpot_seconds` / `decode_tpot_p95_p99` / 日志 `tpot_pure_ms` / 调度器预测值悄悄分叉，且分叉后没有任何一个面能看出是谁错了）。③ **越界提示同步补强**：要加"除以输出 Token 数"的地方必须先按上述两行判据分类；属于 TPOT 的那些必须改成消费 `DecodeObservation`。④ ⚠️ 本次**未新增或修改任何指标名、标签集、枚举值或写入方法**，也未改动任何数值语义。 |
| 2026-09-27 | **新增 12 个家族 + 11 个写入方法；删除 1 个写入方法（接口变更）**（B15 共享接口冻结 §1 / §2.1 / §3 / §4 / §5 / §6 / §7 的 M2 侧落地）。① **新增家族**：`sched_violation_total{violation_reason,tier,backend}`、`sched_confidence_total{signal_confidence,backend}`、`sched_prediction_error_ms{kind,tier}`、`sched_slack_ms{kind,tier}`、`sched_prefix_saving_tokens{backend}`、`sched_projected_decode_load{backend}`、`decode_observation_total{reason,backend}`、`guard_state{guard_state,instance}`、`guard_transition_total{transition_reason,instance}`、`guard_baseline_age_ms{instance}`、`capacity_release_wakeups_total{lane,coalesced}`、`l3_query_latency_ms{stage}`。**新增写入方法**：`ObserveDecodeObservation` / `RecordDecodeObservation` / `RecordSchedViolation` / `RecordSchedConfidence` / `ObserveSchedPredictionError` / `ObserveSchedSlack` / `ObserveSchedPrefixSaving` / `ObserveSchedProjectedDecodeLoad` / `SetGuardState` / `RecordGuardTransitionReason` / `SetGuardBaselineAge` / `RecordCapacityReleaseWakeup` / `ObserveL3QueryLatency`。**新增导出枚举**：`DecodeReasons`(7) / `ViolationReasons`(12) / `SignalConfidences`(4) / `GuardStates`(3) / `TransitionReasons`(11) / `PredictionKinds`(2) / `Tiers`(4) / `ReleaseLanes`(2) / `L3Stages`(5)，以及 `NormalizeTier` / `DecodeObservationValidReason` 两个校验函数。**新增辅助类型** `DecodeObservation`（冻结 §1 的唯一 TPOT 源）。② **删除 `ObserveDecode(model, class string, decodeMS float64, completionTokens int)`（接口变更）**：它内部自己做了一次 `decodeMS / (completionTokens-1)`，与冻结 §1 的"唯一计算源"直接冲突（合并审查的判据就是"仓库里是否还存在第二处除法"）。替代入口是 `ObserveDecodeObservation(model, class, backend string, obs DecodeObservation)`，它**不含任何除法**——`TPOTPureMS` 由 M11 的 `newDecodeObservation` 算好。`decode_seconds` / `decode_tpot_seconds` 的名字、标签、分桶与数值语义**一字未改**。③ **基数上界评估（构造用例断言，见 `internal/metrics/sched_cardinality_test.go`）**：`violation_reason` ≤ 12（冻结 §3 条目数）、`tier` ≤ 4、`signal_confidence` ≤ 4、`transition_reason` ≤ 11、`guard_state` ≤ 3、`kind` ≤ 2、`lane` ≤ 2、`coalesced` ≤ 2、`stage` ≤ 5；`instance` / `backend` ≤ 实例数（来自 M0 配置，有界）。**预测值、slack 值、Token 数、压力值、L3 延迟一律是观测值，不进标签**。④ **枚举外的标签值一律跳过**（不折叠成 `other`）——折叠会凭空多出一个取值，让上界断言失去意义；`junkLabels` 构造用例（含请求 ID 形态、中文自由文本、改名后的枚举）证明越界值不会新增任何序列。⑤ **`guard_transition_total` 与既有的 `guard_transitions_total` 是两个家族**（名字只差一个 `s`）：既有家族回答"进了几次/出了几次"（`event` ∈ enter/exit/decrease/increase，**一字未改**），新家族回答"**为什么**"（冻结 §5 的 11 项 `transition_reason`）。⑥ **`transition_reason` 只接受封闭枚举**：M7 的既有原因字段（`GuardReason` / `TailGuardReason`）是一段中文自由文本，直接当标签会随文案漂移；自由文本改走访问日志的 `guard_reason_text`（永不进标签）。⑦ **`capacity_release_wakeups_total` 目前无调用点**：调用点在 M7 的队列 dispatcher（owner: m7-admit），M11 只登记家族与写入方法（**不得**在 M11 实现唤醒逻辑）。接线前该家族不会有任何序列——这是**已知的暂时状态**，不是缺陷。⑧ ⚠️ 本次改动**只新增、未重命名、未修改任何既有指标的名字与标签集合，也未改动任何既有标签取值**（已逐一核对本次未触碰任何既有指标的 `Name` 与 `[]string` 标签集合）。⑨ `-race` 在本机不可用（冻结 §9.5），因此**不得声称已通过竞态检测**；`StatsCollector` 新增的两张 map 由 `decodeMu`（RWMutex）保护，属代码审查结论。 |
| 2026-09-26 | **新增 18 个「P99 导向的归因面」家族与 8 个写入方法；接线 4 个"已定义但生产零调用者"的既有家族**（M11 补齐 20 个独立指标）。① **新增家族**：`prefill_seconds{model,backend_id,class}`、`decode_tpot_p95_seconds{model,class}`、`decode_tpot_p99_seconds{model,class}`、`instance_output_tokens_per_second{instance,model}`、`instance_inflight_samples{instance,model}`（Histogram，Buckets 1/2/3/4/5/**6**/7/8/10/12/16/24/32/48/64）、`instance_inflight_above_knee_ratio{instance,model}`、`client_cancelled_total{model,stage}`、`predicted_backend_total{model,predicted}`、`decision_redirect_total{model,reason}`、`predicted_eta_seconds{model,strategy}`、`predicted_wait_seconds{model,class}`、`instance_adaptive_slots{instance,model}`、`instance_tail_guard_state{instance,model}`、`instance_amplification_guard_state{instance,model}`、`guard_transitions_total{instance,model,guard,event}`、`scheduler_fallback_total{model,reason}`、`kv_capacity_rejected_total{instance}`、`instance_capacity_source{instance,model,source}`。**新增写入方法**：`ObservePrefill` / `SetDecodeTPOTQuantiles` / `SetInstanceThroughput` / `ObserveInstanceInflight` / `SetInstanceInflightAboveKnee` / `RecordClientCancelled` / `RecordPredictedBackend` / `RecordDecisionRedirect` / `ObservePredictedEta` / `ObservePredictedWait` / `SetControlState` / `RecordGuardTransition` / `RecordSchedulerFallback` / `RecordKVCapacityRejected` / `SetInstanceCapacitySource` / `ClearInstanceCapacitySources` / `RecordCacheStore`（`RecordEviction` / `RecordUpstreamFailure` 为既有方法，本次补调用点）。② **为什么需要这一组**：上一轮排查的真实困境是 `mock-a` 的 P99 不降，而 `/metrics` 上**没有任何一条读数**能说明它的并发有没有被限制住、被哪一层限制住——四个控制器（准入门 / AIMD / 尾保护 / 放大守卫 / DRR）共用同一份生效预算。`instance_inflight_samples` 是关键的一条：既有的 `instance_inflight` 是 **Gauge（瞬时值）没有分布** ⇒ p50/p90/p99 与"conc>6 占比"都无法从它得到，而"mock-a 的生命周期并发到底分布在哪"正是必须回答的问题。分桶在拐点 6 处**必须有边界**，否则占比只能靠插值估算。③ **接线 4 个零调用者家族**：`upstream_failures_total`（发送段失败收尾与重试收尾，`kind` ∈ `status_5xx`/`status_4xx`/`timeout`/`transport`/`unknown`；**客户端取消走独立分支、不计入**）、`cache_stores_total` / `cache_store_errors_total` / `cache_evictions_total`（走 M8 `Stats` 的累计量差分，接线点在采集侧以覆盖三条缓存写入路径）。它们在本次之前**只出现在测试里**，`/metrics` 上恒为空——一个"看起来零失败、实际什么都没测到"的读数。④ **`kv_capacity_rejected_total` 采用双写**（同时保留 `backend_rejected_total{reason=KV 压力已达临界值}`）：既有家族的取值集合因此**不变**、看板不断，同时给出一条独立可查的时间序列——与 `admission_gate_total` 的处理方式同构。⑤ **分位数由进程内滚动窗口给出**（512 样本，采集周期重算，排序**不在请求路径上**）；P95 与 P99 **必须成对写入**（同一份窗口派生，分别写会让同一时刻的两个值来自不同样本集）。⑥ **累计量差分**：`guard_transitions_total` 的输入是 M7 `ControlSnapshot` 的累计计数，首次见到某实例只登记基线、不补记历史。⑦ ⚠️ **本次改动只新增、未重命名、未修改任何既有指标的名字或标签集合**（新增 `internal/metrics/attribution_test.go` 的 `TestAttributionKeepsExistingFamiliesUnchanged` 逐家族核对既有标签集，任何一处变化都会让它失败），因此既有看板与历史时序数据不受影响。⑧ ⚠️ **明确没有做的一件事**：给 `decode_tpot_seconds` 加 `instance` 标签以直接算每实例 P99 —— 那属于 `AGENTS.md` 高危红线（改 M2 既有指标的标签集会打断看板与时序数据），**需要先报告**；本次改用"每实例在途分布 + 每实例吞吐 + 控制器槽位/守卫状态"三条新增读数回答同一个问题。⑨ 新增「权威口径指引」一节：做 OFF/ON 对照时以 `decode_tpot_*` 为准，只引用含排队的 `tpot_seconds` 会把网关自己的排队算进后端变慢里。 |
| 2026-09-26 | **新增 5 个指标与 4 个写入方法**（改造 1「容量感知评分」/ 改造 2「真正的网关准入」的观测面，外加两个计量缺陷的修复）。① **准入计量**：`admission_gate_total{instance, gate, dimension}`（`gate` ∈ `queue`（等待队列已达上限）/ `capacity`（在途 Token 或解码流槽位已满）；`dimension` ∈ `waiting_requests` / `inflight_tokens` / `decode_streams`），写入方法 `RecordAdmissionGate`——**两道门分开计量的理由**：前者该削峰或换后端，后者该扩容，而既有的 `backend_rejected_total` 只有 `instance` + `reason` 两个维度，回答不了这个选择。② `admission_reserve_rejected_total{instance, reason}` + `RecordAdmissionReserveRejected`：**修掉"整类拒绝在指标上不可见"**——`tryReserve` 的三种失败（并发上限 / Token 预算 / Token 速率）在"全部候选都预留失败"这条路径上不计入任何指标（直接返回 `ErrAllAtCapacity`，既不记决策指标也无别处统计），只出现在访问日志的一段文本里。③ `gateway_gate_rejected_total{model, reason}` + `RecordGatewayGateRejected`：**修掉 `instance` 标签的语义混装**——此前网关级拒绝（"该模型下所有实例都忙"）被写进 `backend_rejected_total` 的 `instance` 标签、传的却是**模型名**，按 `instance` 聚合时会把一个模型名当成一个后端实例；现在 `recordRejection` 的边界对调用方也可见（`RecordRejection` 的 `instance` 只放真实实例 ID）。④ **纯解码时间与排队等待分开计量**：`decode_seconds{model, class}`（纯解码墙钟时长，首 Token → 末 Token，**不含网关排队**，Buckets 0.005~30）与 `decode_tpot_seconds{model, class}`（**不含网关排队**的 TPOT，Buckets 0.001~1），写入方法 `ObserveDecode(model, class string, decodeMS float64, completionTokens int)`——**一次观测同时写两个直方图**（`decode_seconds` 在 `decodeMS > 0` 时始终写；TPOT 仅在 `completionTokens > 1` 时写，首 Token 的耗时已计入 TTFT）。**既有的 `tpot_seconds` 一字未改**（它的分子里混着网关排队时间，是已发布口径）：新增的这一对与它并存，`decode_seconds` 与 `queue_wait_seconds` 相加即网关侧总停留时间，于是"TPOT 变化里有多少是排队造成的"可以直接读出。⑤ 空标签一律跳过（`class` / `instance` / `model` / `gate` 为空时不写入——缺归因维度的样本只污染基数）；`decodeMS <= 0` 的样本不写入（写 0 会把"测不出来"混进"解码耗时为零"）。⑥ ⚠️ 本次改动**只新增、未重命名、未修改任何既有指标的名字与标签集合，也未改动任何既有标签取值**（`backend_rejected_total{reason}` 的取值集合本次**新增**了准入门的两个原因 `实例等待队列已达上限` / `实例准入容量预算已满`，属新增方向），因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与既有历史时序数据均不受影响。新指标可选的看板面板属于后续工作，不在本次改动内。 |
| 2026-09-25 | **新增 5 个指标与 4 个写入方法**（第 5 项「动态覆盖前缀亲和」与第 6 项「网关排队与背压」的观测面）。① 亲和覆盖：`affinity_override_total{model, mode}`（`mode` ∈ `off`/`keep`/`reduce`/`break`/`overload`/`no_signal`）与 `affinity_override_factor{model}`（Histogram，0~1），写入方法 `RecordAffinityOverride`。**这一对是第 5 项方案"报告里要能分别展示前缀命中收益与 TPOT 过载保护"这条硬要求的落点**：既有的 `affinity_raw` / `affinity_gate` 回答"命中收益有多强、实例整体忙不忙"，新增的两个回答"decode 压力的相对倍数又削掉了多少"；只看最终生效值会让两种机制互相抵消且无法归因。`overload` 与 `break` **分开计数**：前者来自过载门的状态机、后者来自 decode 压力的相对倍数，处置方式不同（该扩容 vs 该削峰）。② 排队背压：`queue_wait_seconds{model, class}`（Histogram，秒）、`queue_rejected_total{model, class, reason}`（`reason` ∈ `queue_full`/`wait_timeout`/`closed`/`client_canceled`）、`queue_depth{class}`（Gauge），写入方法 `ObserveQueueWait` / `RecordQueueRejected` / `SetQueueDepth`。**`queue_full` 与 `wait_timeout` 必须分开**：它们分别对应 429（限流：退避可恢复）与 503（过载：后端确实腾不出容量），合并会让"该调客户端配额还是该扩后端容量"无法回答。③ ⚠️ 本次改动**只新增、未重命名、未修改任何既有指标的名字或标签集**（已逐一核对本次未触碰任何既有指标的 `Name` 与 `[]string` 标签集合），因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与既有历史时序数据均不受影响。新指标可选的看板面板属于后续工作，不在本次改动内。 |
| 2026-09-25 | **新增 1 个指标 `output_class_decisions_total{model, backend_id, class}` 与 1 个写入方法 `RecordOutputClassDecision`**（长短请求分池的观测面，来自 M7 的 `Decision.OutputClass`）。⚠️ 本条改动**只新增、未重命名、未修改任何既有指标的名字或标签集**（已逐一核对本次未触碰任何既有指标的 `Name` 与 `[]string` 标签集合），因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与既有历史时序数据均不受影响。冻结语义：`class` 取 M7 的四个稳定档位名 `short` / `medium` / `long` / `xlong`（与 M14 `loadgen -length-mix` 的档位名一致，按档统计两侧不需要映射表）；`class` 为空串时**不写入**（无档位可归属，写空标签值会污染基数）；**分池关闭时 M11 同样调用**——档位分类是一次纯分类，与分池开关无关，"开启前后两轮实验"的按档分布必须来自同一个口径才可比。新指标可选的看板面板属于后续工作，不在本次改动内。 |
| 2026-09-25 | **新增 5 个「剩余 Token 工作量与三级过载门」指标**（`instance_tokens_inflight`、`instance_active_decode`、`instance_instant_tpot_seconds`、`instance_decode_pressure_seconds`、`instance_overload_state`），`InstanceSnapshot` 增加对应值字段与有效位；全部走既有 `UpdateInstances` 写入方法，**未新增写入方法**。⚠️ 本条改动**只新增、未重命名、未修改任何既有指标的名字或标签集**（已逐一核对本次未触碰任何既有指标的 `Name` 与 `[]string` 标签集合），因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与既有历史时序数据均不受影响。冻结语义：`instance_tokens_inflight` 与 `instance_active_decode` 是网关侧**权威值、无条件写入**（0 是真实值，与 GPU / decode 队列那类后端信号的有效位约定**不同**）；`instance_instant_tpot_seconds` 与 `instance_decode_pressure_seconds` 仅在有 TPOT 时写入（TPOT 优先取瞬时值、回退 `EWMATPOTMS`）；`instance_overload_state` 仅在过载门启用时写入；瞬时 TPOT 单位为秒（M4 存毫秒，调用方 `/1000`）。新指标可选的看板面板属于后续工作，不在本次改动内。 |
| 2026-09-25 | **新增 5 个 decode 负载指标**（`instance_ewma_tpot_seconds`、`instance_decode_queue_depth`、`instance_decoding_tokens`、`instance_long_request_ratio`、`instance_kv_cache_usage_ratio`），`InstanceSnapshot` 增加对应的值字段与有效位；全部走既有 `UpdateInstances` 写入方法，**未新增写入方法**。⚠️ 本条改动**只新增、未重命名、未修改任何既有指标的名字或标签集**，因此 `deploy/grafana/dashboards/routecache-dashboard.json`、`deploy/prometheus/prometheus.yml` 与既有历史时序数据均不受影响（已逐一核对：本次未触碰任何既有指标的 `Name` 与 `[]string` 标签集合）。新指标可选的看板面板属于后续工作，不在本次改动内。冻结语义：新 Gauge 全部「仅当有效才写入」，缺失时不写而不是写 0；`EWMATPOT` 单位为秒（M4 存毫秒，调用方 `/1000`）；`EWMATPOTValid` 与 `LongRequestRatioValid` 由「有没有请求路径样本」决定，与 `/metrics` 抓取成败无关。 |
| 2026-09-23 | 扩充既有 `cache_layer_hits_total{layer}` 的受控枚举为 `L3`，不新增指标名或标签；M11 仅在 enforce 语义回放时写入。 |
| 2026-09-22 | 修复 D6、D7、D10：新增 `RecordInstanceError` 并由 M11 调用；GPU 指标更名为 `instance_gpu_usage_ratio`；所有 `cache_status` 标签值统一为大写枚举。 |
| 2026-09-20 | 首次编写。冻结契约：`Namespace = "routecache"`；30 个指标名与各自的标签集合；`Metrics` 使用独立 registry；所有写入方法对 nil 接收者安全；`CacheResult` 六个常量取值；`InstanceSnapshot.Breaker` 为 0-based 枚举、`EWMATTFT` 为秒、`GPU` 为 0~1。 |
