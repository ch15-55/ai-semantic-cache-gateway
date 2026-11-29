# 接口文档 · M4 实例注册与熔断

### 工程化配置

`BeginPrefillWork` 同时登记待计算的输入和总工作量。首包移除 prefill 账并进入 decode。结束、取消和异常共用幂等收尾。
配置 `breaker.outlier` 后，后台在指标采集周期检查滑窗失败率与首字延迟。慢阈值取绝对阈值和集群 P95 中位数乘以 `slow_ratio` 的较大值。偶数样本的中位数取中间两项的平均。慢节点需在连续周期收到新的超标样本，或观察到持续等待响应头的在途短请求群。被动摘除可保留一个探针健康的实例。半开保留健康探针，发放单个短流式推理凭据。健康探针成功只更新可达状态，冷却后由实际推理完成恢复。

## 职责与边界

负责持有**模型拓扑与实例运行时状态**：有哪些模型、每个模型有哪些实例、每个实例当前健康吗、熔断了吗、负载多少、延迟多少。

它是本仓库的**共享状态中心**：M7（调度）、M5（采集）、M11（接入与观测）都从这里读实例状态。因此本模块的读接口必须并发安全，写接口必须语义精确——一次误判会让调度器长期排除一个健康节点。

**本模块不做决策**。它只记录「事实」与「状态」，不判断「该不该选它」——那是 M7 的职责。

| 路径 | 允许读写 |
| --- | --- |
| `internal/registry/registry.go`、`internal/registry/topology.go`、`internal/registry/workload.go` | ✅ 本模块 |
| `internal/registry/*_test.go` | ✅ 本模块 |
| `internal/config/` | ❌ 只读 `config.ModelConfig` / `BreakerConf` 的取值，不改 M0 |
| `internal/routing/` | ❌ 消费方（读快照） |
| `internal/collector/` | ❌ 消费方（写入探测结果与指标） |
| `internal/api/` | ❌ 消费方（读快照、调管理接口的拓扑变更） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

`registry.Options.ObserveBreakerTransition` 可接收 `BreakerTransition`。健康或熔断状态变化时事件提供前后状态、原因、模型当前健康实例数和可接收普通请求的实例数。回调不得重入注册表或调度器。`keep_one` 在被动摘除时原子保留最后一个可接收普通请求的健康实例，确认失败的主动探活仍可将实例标为不可用。

- `Instance.AdmitInference` 在预留阶段原子复核健康与熔断状态。Outlier 半开时只接受符合短流条件的一次推理，凭据贯穿当前尝试。
- `Instance.BeginOutlierFirstToken` 记录短流尝试的上游派发时刻，调用方收到成功的流式响应头或尝试结束时调用 `OutlierFirstToken.Finish` 幂等释放。持续阻塞的短流数须达到 `max(2, min_requests / 4)`、超过当前等待的一半，且已等待超过慢阈值和两倍绝对阈值中的较大值。
- `Instance.ObserveOutlierResult` 记录已归因的成功或故障。取消与容量拒绝仅释放资源，不加入窗口样本数。`ObserveOutlierSample` 接受原布尔参数，未附故障类别的失败归为 `unclassified`。仅 `error_rate_outlier` 迁移携带 `BreakerTransition.OutlierWindow`，其中包含触发迁移的窗口长度、样本数、失败数、失败率和各原因计数。
- `InferenceProbe.ObserveTTFT` 可立即重新打开慢节点。`Finish` 在响应完整结束后记录具有实际首字时延的成功。比较阈值采用健康节点的滑窗 P95 中位数乘 `slow_ratio`，并受显式配置的首包超时上限约束。滑窗无新样本时沿用隔离时的参考值。
- 健康探测失败或当前凭据推理失败会重新打开并提高退避计数。取消只归还凭据，先前隔离周期的完成事件不会改变当前状态。连续达标才关闭并清零退避。

### 被动容量观察闭环（2026-11-14，待窗口验证）

`Options.CapacityObserverEnabled` 默认 false；`Registry.CapacityObserverEnabled()`
可用于正常装配/请求入口。关闭时不分配 clock/ledger。开启时每个 Registry 有随机
epoch 及同一个 Go 单调时钟起点，每个后端身份代次有独立固定 ledger；原地改 URL、
model/revision 或删除均 retire 旧 ledger，不把旧在途/采集重新标成新代。

`InstanceView.Capacity *CapacityObservation` 是与信号快照一起复制的值证据：
identity 为 epoch/model/backend ID/backend model/revision/generation；Captured、
sample.start/receive/publish 都含 unix_ns、elapsed_ns、累计 admitted、do_started、
valid、unknown。elapsed_ns 仅在同 epoch 中比较。sample 同时记录 scrape_sequence、
queue/running 的值和各自 valid；Valid 表示完整容量采集证据，不等于远端当前空闲。
HTTP 区间不等于后端 exporter 的内部取样时刻，不能凭这些计数推出真实排队。

`InstanceView.PrepareCapacityAdmission()` 冻结该 view；`CapacityAdmission.Admit()`
仅由 M7 成功原子预留调用，累计准入包括之后取消/noDo 的选择，绝不回减。
`CapacityAdmission.PrepareDoEntry()` 为每个实际调用/独立 trace 创建一个 entry，
`CapacityDoEntry.StartDo()` 只在实际 adapter callback 进入时提交；同 entry 重复通知
经 sync.Once 幂等，不增加共享 D，不改原 DTO。第二个真实 Do 必须创建新 entry/trace，
各自计数且 WroteRequest 记录分离；同 choice 多 Do 的唯一关联为 UNKNOWN。
`Snapshot()` 返回值复制，noDo 单独 UNKNOWN。

CapacityAdmission、CapacityDoEntry、CapacityScrape 是工厂创建的 opaque handle，
仅传递原指针，禁止值复制其中的锁/Once、禁止 struct literal/new 伪造非 nil 零值。
前提是来自 PrepareCapacityAdmission/PrepareDoEntry/BeginCapacityScrape 的返回值；
关闭时返回 nil。Snapshot 要求非 nil 的有效工厂 handle；其他 nil 安全方法以实现为准。
非 nil 零值 handle 故障不在已支持调用契约内，不能据此宣称任意外部构造均安全。

A 是同代成功原子准入累计值，取消/noDo 不回减，绝不是实时 inflight；D 是独立 entry
的实际 callback 进入累计值，含错误/取消，不能证明远端接收或物理执行次数。
point.Valid 只针对身份/计数/时钟，sample.Valid 另需完整同代采集区间及指标，
choice.Valid/Do.Valid 不替代 sample.Valid 或整个请求记录完整性。离线 join 必须同时
核对 identity、choice、样本、各点时序和 unknown/overflow；缺失、空数组不补为零。
旧代实际调用继续计在旧 ledger 并标 retired_generation，不影响原账户/业务调用。

`InstanceView.BeginCapacityScrape()`、`CapacityScrape.Received()` 和
`Instance.UpdateMetricsObserved(metrics, scrape)` 覆盖原有同一次 primary HTTP；
`Fail()` 可 defer，不覆盖更新序号。发布与原 metrics 更新同持 Instance.mu，
只给观察字段判缺失/过代/乱序/溢出 UNKNOWN，不阻止、不改写原 metrics 更新。
原 `UpdateMetrics` 无采集 metadata 时只让容量证据 UNKNOWN；原 stale 逻辑照常执行。
重复 publish 不再次发布；迟到的旧序号使已发布容量证据 UNKNOWN，保留更新序号。
Counter 溢出饱和且观察失效，禁止回绕；代号溢出只使观察失效。
系统熵故障必须按实际工具链限定：Go 1.27.4 的 crypto/rand.Read 在底层失败时 fatal，
并不返回可恢复 error；newCapacityClock 的 err 分支不能证明此类故障只成为 UNKNOWN。
本契约不保证系统熵失效时继续服务，未做该故障注入；禁止用固定或复用 epoch 掩盖。
默认 OFF 不构造 capacity clock。
只保存当前 sample/计数器，无额外 HTTP、队列、定时器、worker、正文或 API key。
退役 ledger 的寿命由已有快照/请求/采集引用约束，不保留历史表。

已知隔离问题：旧实现可能把旧代 HTTP metrics 写入原地更新后的实例。
本 observer 为保持 OFF/ON 行为可比，保留原更新并只拒绝容量归属；修复原更新须另立候选。


2026-11-11：`ParsePrometheusMetric` 不将 `NaN`、`+Inf`、`-Inf` 作为可用负载样本；这些值返回无效，交由调用方保留未知语义，防止污染调度和 JSON 观测结果。

2026-10-29：OnPrefillSample同样本/alpha新增EWMAPrefillMS（纯prefill毫秒），与per-token值并存，用于剥离历史输入长度偏差；无阶段观测不创建样本。

`Instances(model)` 在拓扑读锁内取得该模型的全部实例快照，避免 reload 原地重排实例列表时读到混合拓扑。TPOT 历史批量复制到本次调用独占的缓冲，各切片的容量限制为自身长度；修改或 append 返回的历史不会影响活实例或其他快照。字段、有效位、逐实例采样时刻及完整深拷贝语义保持。

`Instance.DecodeLoadSnapshot() DecodeLoadSnapshot` 在一次实例读锁内读取实时 `Concurrency`、`ActiveDecode`，以及 `QueueDepth`、`BackendRunning`、两者有效位、`MetricsScrapedAt`、`MetricsStaleReason`。供逐块解码暴露观测使用，不复制上下文或 TPOT 历史窗口、不缓存数据，不把未知后端阶段补成零。完整 `Snapshot()` 仍保留深拷贝契约。

### 纯 Prefill 样本来源变更需求（登记，2026-10-02）

M11 现有 `OnPrefillSample(alpha, ttftMS, promptTokens)` 接口签名保持不变，但调用方只有在获得有效的后端阶段观测时才调用；`ttftMS` 入参语义调整为**已单独观测的纯 Prefill 墙钟毫秒**，不再是首 Token 总耗时。任何无法区分后端 queue 与 prefill 的请求不产生该样本，保留未知状态，不推定为零。单位、EWMA 更新方式与有效性沿用现有定义。该信号只校准后续请求。

### 构造

| 接口 | 语义 |
| --- | --- |
| `New(cfg *config.Config, opts Options) *Registry` | 从配置构建。**实例初始为不健康**，要等 M5 第一次探测成功后才进入候选 |
| `Options{EWMAAlpha float64}` | EWMA 平滑系数，取值 `(0,1)`。**非法值（`<=0` 或 `>=1`）回落 0.2** |
| `Options.LongOutputTokens int` | 「长输出请求」的判定阈值（输出 Token 数）。**非法值（`<=0`）回落 `DefaultLongOutputTokens`（256）**。由调用方（M12）从 `collector.long_output_tokens` 读出后传入；与熔断阈值一样，阈值不保存在本模块的硬编码里由调用方决定 |
| `(Registry) EWMAAlpha() float64` | 返回生效的 alpha，供调用方在 `OnRequestEnd` / `OnRequestDecode` 时传递 |
| `Options.InstantTPOTAlpha float64` | **瞬时 TPOT 的 EWMA 平滑系数。非法值（`<=0` 或 `>=1`）回落 `DefaultInstantTPOTAlpha`（0.3）**。它比 `EWMAAlpha` 大，因为瞬时值的更新频率高一个数量级（每 N 个输出块或每 T 毫秒，而不是每请求一次） |
| `Options.TPOTWindow int` | **TPOT 观测窗口长度。非法值（`<=0`）回落 `DefaultTPOTWindow`（8）**。用于"连续多个窗口 TPOT 恶化"这条判据 |
| `Options.FallbackTokensPerChunk float64` | **"输出块 → 输出 Token"的兜底折算系数（本次新增，M6）**。由调用方（M12）从 `routing.progress.fallback_tokens_per_chunk` 读出后传入。**0（默认）表示不做折算**：此时不写单位正确的 `InstantTPOTToken*` 信号，上层继续用块口径的瞬时值——与引入 M6 修正之前一致。**负值没有物理含义**，M0 在加载时拒绝 |

### 读接口（并发安全）

| 接口 | 返回 | 语义 |
| --- | --- | --- |
| `Models() []string` | 模型名列表 | 顺序不保证 |
| `ModelConfig(model) (config.ModelConfig, bool)` | 配置 + 是否找到 | — |
| `Instances(model) []InstanceView` | 该模型的实例快照 | 每次调用返回**新切片**，调用方可自由排序 |
| `AllInstances() []InstanceView` | 全部实例快照 | 按 `ID` 排序 |
| `Get(id) *Instance` | **活指针**（不是快照） | ⚠️ 见下方语义坑 |
| `Stats(model) ClusterStats` | 集群聚合 | 见下 |
| `StatsFromViews(views []InstanceView) ClusterStats` | 聚合已有实例快照 | 与 Stats 使用同一聚合函数，避免复制第二份窗口；调用方传完整模型快照，候选排除不改变集群聚合口径 |

**`Get` 的语义坑**：返回的是**可变的活对象**。调用方只能调它的方法，**不得读取它的非导出字段**（读不到），**也不得依赖连续两次 `Get` 返回同一状态**。需要一致快照时用 `Snapshot()` 或 `Instances()`。

`InstanceView` 与 `ClusterStats` 的字段表见下。

### `Instance` 的状态写入方法

这些方法由 M5（探测/采集）与 M11（请求结果）调用。**全部自带加锁，并发安全**。

| 方法 | 谁调用 | 语义 |
| --- | --- | --- |
| `OnRequestStart()` | M11 | 在途数 +1，总请求数 +1 |
| `OnRequestEnd(alpha float64, ttftMS float64, failed bool)` | M11 | 在途数 −1，更新 EWMA |
| `OnRequestDecode(alpha float64, tpotMS float64, completionTokens int)` | M11 | 记录一次成功请求的 **decode 阶段**观测：TPOT 与输出长度，更新 `EWMATPOTMS` 与 `LongRequestRatio`。M11 的 TPOT 只传经验证的 backend timings；缺少该来源时传 0，只更新输出长度。**失败与取消的请求不得调用** |
| `OnRequestDecodeUnit(alpha float64, tpotMS float64, completionTokens int, generatedChunks int64, fallbackTokensPerChunk float64)` | M11 | 在上面两项观测之外，把块口径瞬时 TPOT 折算成 **Token 口径**写入 `InstantTPOTToken*`。`generatedChunks > 0 && completionTokens > 1` 时用比值 `generatedChunks / (completionTokens − 1)`；否则若 `fallbackTokensPerChunk > 0` 按 1/该值折算并置 `InstantTPOTTokenDerived = true`；两者都不成立时不写该新信号。服务曲线和 EWMA TPOT 不使用该块数估算 |
| `OnRequestEndCanceled()` | M11 | 在途数 −1，**不计失败、不动 EWMA**。用于客户端主动断开 |
| `MarkProbeSuccess(cfg BreakerConfig)` | M5 | 主动探测成功 → 可能关闭熔断 |
| `MarkProbeFailure(cfg BreakerConfig, reason string)` | M5 | 主动探测失败 → 可能打开熔断 |
| `MarkRequestFailure(cfg BreakerConfig)` | M11 | 业务请求失败 → 可能打开熔断（被动判定） |
| `MarkRequestSuccess(cfg BreakerConfig)` | M11 | 业务请求成功 → 半开状态下累加成功数 |
| `UpdateMetrics(m BackendMetrics)` | M5 | 写入一次采集结果 |
| `MarkMetricsStale(reason ...string)` | M5 | 采集失败：**值不清零**，有效位转 false，置信度减半 |
| `TryHalfOpen(cfg BreakerConfig) bool` | M7 / M11 | 冷却期满后尝试进入半开。返回是否放行 |
| `ForceOpen()` / `ForceHealthy()` | 测试与故障演练 | 强制状态，不经过阈值判定 |
| `SetLastSampleAtForTest(at)` | 测试 | 手动设置 TTFT 的最后采样时刻，用于构造「信号陈旧」 |
| `SetLastDecodeSampleAtForTest(at)` | 测试 | 手动设置 **decode 样本**的最后时刻。与上一个分开的理由见「TPOT 新鲜度」小节 |
| `Snapshot() InstanceView` | 任意 | 一致性只读快照 |

### 剩余 Token 工作量（`WorkTicket`）

**为什么需要这一组状态**：既有的 EWMA TPOT 只在**请求结束**时更新，对 256 Token 的长请求反应太慢——一个实例正被三条长请求压着时，在 EWMA 上仍然显示着"上一轮的 8ms"。把调度对象升级为"剩余 Token 工作量与预计完成时间"的前提，是先能在请求**进行中**看见"还剩多少 Token 要做"。

这一组状态**全部来自网关请求路径**，不依赖后端 `/metrics`。后端一个 decode 指标都不暴露时（本机 Mock 就是这种情况），它依然完整可用。

| 方法 | 谁调用 | 语义 |
| --- | --- | --- |
| `BeginWork(expectedTokens int64) *WorkTicket` | M11 | 登记一次请求的预计 Token 工作量，实例的 `TokensInflight += expectedTokens`。**负值按 0 处理**（负数会把总量拉低，让本该判为过载的实例看起来更空闲） |
| `(WorkTicket) StartDecode()` | M11 | 首 Token 到达：`ActiveDecode++`，并记录 TPOT 采样的起点。**幂等** |
| `(WorkTicket) Advance(generatedTokens int64)` | M11 | 上报进度（已生成输出块数的**绝对值**）：扣减剩余量、并把两次上报之间的区间耗时换算成 TPOT 写入 `InstantTPOTMS`。**进度回退被忽略**（负的区间 TPOT 会被读成"解码最快"） |
| `(WorkTicket) Finish()` | M11 | 释放：扣减剩余量、`ActiveDecode--`。**幂等**，且对 nil 接收者安全 |
| `(WorkTicket) Outstanding() / Generated() / Decoding()` | 测试与诊断 | 当前剩余量 / 已生成量 / 是否已进入 decode |

**与 `Lease` 同构的生命周期**，必须配对：

```go
ticket := inst.BeginWork(expectedTokens)   // Token 工作量 +expected
defer ticket.Finish()                      // 任何返回路径都释放（幂等）
... 首 Token ...
ticket.StartDecode()                       // 活跃解码 +1
... 每 N 块或每 T 毫秒 ...
ticket.Advance(generatedTokens)            // 扣减剩余 + 更新瞬时 TPOT
```

**`Finish` 必须覆盖全部结束路径，尤其是客户端断开。** 断开是最容易漏掉的一条：用户按一次停止按钮就取消连接，若不扣减，实例的 `tokens_inflight` 会永久保留这个请求的预计输出量，于是它越来越"像过载"，最终被调度器的三级过载门长期剔除——而它其实是健康的、甚至已经空闲。这是**自我维持的降级**（`TestWorkTicketDisconnectReleasesInflight` 守着这条）。

`StartDecode` 的 ticket 状态与实例活跃解码增量在同一次 ticket 锁范围内交接；并发 `Finish` 不会在增量登记前完成结算。这里的 Finish、取消和计数归零只表示网关本地账本闭合，不能证明远端物理生成已经终止；缺少后端终态证据时远端状态仍为 UNKNOWN。

**进度单位是「输出增量块」而不是精确 token**：OpenAI 兼容实现（含本仓库的 Mock）每个 chunk 携带一个 token 的增量文本，但网关不对输出做分词——在流式路径上跑分词器会给每个请求叠加毫秒级开销，直接冲击「未命中网关开销 P50 ≤10ms」。这个量用于进度扣减与区间 TPOT（比值），对常数偏移不敏感。**不得把它当作对外宣称的精确 token 数。**

#### 瞬时 TPOT 与 prefill 样本

| 方法 | 谁调用 | 语义 |
| --- | --- | --- |
| `OnPrefillSample(alpha float64, ttftMS float64, promptTokens int)` | M11（仅有效阶段遥测） | 记录一次纯 prefill 观测，更新 `EWMAPrefillMSPerToken = EWMA(PurePrefillMS / M6估算promptTokens)`。无有效阶段数据不调用 |

`OnPrefillSample` 只接受明确分阶段的纯 Prefill ms；客户端首字总耗时不得直接当成纯 Prefill 样本。

平滑口径与 `OnRequestEnd` / `OnRequestDecode` **逐一对应**：同一个 alpha（非法值兜底 0.2）、首个样本直接作为初值、样本数为 0 时上层不得把值当成 0 使用。

实时读接口（并发安全，供 M7 与诊断接口使用）：`TokensInflight() int64`、`ActiveDecode() int64`、`InstantTPOTMS() (float64, bool)`。

`LiveWorkSnapshot() LiveWorkCounters` 在**一次实例读锁**内读取 `Concurrency`、`TokensInflight`、`ActiveDecode` 和 `PrefillInflightTokens`（均为 `int64`）。M7 在持有准入预留锁时调用它，取得同一时刻的实时计数；不复制观测窗口、不跨决策缓存、不修改任何计数。既有三个单项读接口保留。

**为什么需要实时读接口而不是只用快照**：Token 预算的准入判断必须用当下这一刻的值。快照是 `Pick` 开始时取的，一批并发决策若都基于同一份过期快照，会一起通过预算检查然后一起涌进同一个实例。

#### 测试辅助（**不得在请求路径上调用**）

| 方法 | 用途 |
| --- | --- |
| `SetTokensInflightForTest(tokens int64)` | 直接设置实时 Token 工作量。真实场景要通过 `BeginWork/Advance/Finish` 才能构造出"压着 20000 Token 积压"，而迟滞测试需要反复越过进入/恢复阈值 |
| `SetRecentTPOTForTest(window []float64)` | 直接设置 TPOT 观测窗口。"连续多个窗口恶化"需要精确构造 N 个高于阈值的历史观测，靠 sleep 去凑会让测试变成概率性的 |

#### `OnRequestEnd` 的两条硬规则

```go
OnRequestEnd(alpha float64, ttftMS float64, failed bool)
```

1. **`failed == true` 时永不贡献延迟样本**，无论 `ttftMS` 传了什么。这条规则在函数内部强制，不依赖调用方传 0。
   为什么：失败请求的耗时反映「等了多久才放弃」，不是实例的服务速度。一次超时请求的 20 秒耗时会把 EWMA 推到荒谬水平，让该实例被调度器长期排除、被熔断反复摘除，形成**自我维持的降级**。
2. **`failed == true` 时仍然更新错误率**，仍然减在途计数。

`ttftMS == 0` 表示「本次没有有效的延迟样本」，只更新错误率与在途数，不动延迟 EWMA。

2026-11-15 调用口径：M11 仅将当前真实回源 attempt 的派发到首可见内容作为
后端 TTFT 反馈，排除派发前 L3、选点和网关准入等待。若并行语义决策阻碍首内容
观测、非流式仅有完整响应时间，或请求取消，不虚构首字样本；客户端完整 TTFT
独立保留。M4 的方法签名、错误记账和无样本规则不变。

#### `UpdateMetrics` 的「有效位」语义

`BackendMetrics` 的每个字段都是 `Optional[T]`，**未采到的字段不会被写成 0**：

```go
type Optional[T any] struct {
    Value T
    Valid bool
}
func Some[T any](v T) Optional[T]  // 已知值
func None[T any]() Optional[T]     // 未知值
```

这是刻意的：「显存真实为 0」与「采集不到」是两件事。用 0 表达「不知道」会让调度器以为实例空闲，从而把请求全压上去。

`MarkMetricsStale` 进一步区分了**二值有效位**与**连续置信度**：

| 字段 | 含义 |
| --- | --- |
| `Valid` | 这次采到了没有（二值） |
| `MetricsConfidence` | 这份数据还值多少信任（0~1，连续）。采集失败时减半不清零，恢复后逐步回升 |

调度器据此把「陈旧但真实」与「刚刚采到」区分开。

#### decode 负载字段（TPOT 感知路由的数据源）

`BackendMetrics` 在既有 7 个核心字段之外新增 5 个 decode 负载字段，全部同样是 `Optional[T]`、遵循同一条「未知 ≠ 0」语义：

| 字段 | 单位 | 说明 |
| --- | --- | --- |
| `DecodeQueue` | 个 | 等待被调度进 decode 的请求数。vLLM 取 `num_requests_waiting`，llama.cpp 取 `requests_deferred`。**在常见引擎上与 `Waiting` 同源** |
| `DecodingTokens` | 个 | 当前正在生成的 Token 总数。⚠️ 三种后端实测都不暴露，因此通常为未知 |
| `KVCacheUsage` | 0~1 | KV Cache 使用率。vLLM 取 `gpu_cache_usage_perc`；写入时裁剪到 0~1 |
| `TPOTSecondsSum` | 秒（累计） | decode 阶段的累计耗时 |
| `TPOTSampleCount` | 个（累计） | 与上者同源的累计输出 Token 数 |

`TPOTSecondsSum` 与 `TPOTSampleCount` 必须**成对**有效。`UpdateMetrics` 在连续两次有效采集之间计算 `Δsum / Δcount`，换算成毫秒写入 `Signals.BackendTPOTMS`。语义与「前缀缓存命中率」的增量计算完全同源：

- 首次采样只建立基线，本轮不产生 TPOT；
- 任一计数器回退（引擎重启）视为重置，本轮无效，下一轮重新建立基线；
- `Δcount == 0`（区间内没有新的输出 Token）时本轮不产生 TPOT。

**不允许直接相减后使用负增量**：负 TPOT 会被调度器读成「该实例解码最快」并被优先选中——一个由监控断链引发的错误决策。

有效率的统计口径：`BackendMetricsFieldCount` 仍是 **7**（核心字段），decode 字段由 `ValidDecodeFields()` 单独统计（`BackendMetricsDecodeFieldCount = 5`）。**把 decode 字段计入总有效率会让「真实后端指标有效率 > 99%」这条验收口径整体失真**，把一个引擎能力问题伪装成采集器缺陷。

#### `OnRequestDecode` 的语义

```go
OnRequestDecode(alpha float64, tpotMS float64, completionTokens int)
```

记录一次成功请求在 **decode 阶段**的观测。两个入参都是「这一次观测到的原始值」，传 0 表示本次没有对应样本：

| 入参 | 语义 |
| --- | --- |
| `tpotMS > 0` | 本次有有效的 TPOT 样本（毫秒）。更新 `EWMATPOTMS` |
| `completionTokens > 0` | 本次有有效的输出长度样本（Token 数）。按 `longOutputTokens` 判定是否算长请求，更新 `LongRequestRatio` |

两条硬规则：

1. **失败与客户端取消的请求不得调用。** 失败请求的耗时反映「等了多久才放弃」，不是实例的解码速度——与 `OnRequestEnd` 的同一条规则同源。
2. **平滑口径与 `EWMATTFTMS` 逐一对应**：同一个 alpha（非法值兜底 0.2，与 `OnRequestEnd` / `Registry.New` 一致）、首个样本直接作为初值、样本数为 0 时上层不得把值当成 0 使用。复用同一套口径而不是另起一套，是为了让「TTFT 与 TPOT 谁更抖」这类比较有意义。

**为什么 TPOT 走请求路径而不是只依赖后端 `/metrics`**：

- **可得性**。后端 TPOT 指标只在部分引擎上存在（vLLM 有直方图，llama.cpp 只有累计计数，Mock 没有），而「长输出请求优先发给 TPOT 低的实例」这条策略必须在所有后端上都能工作；
- **不产生第二套口径**。网关本来就在请求结束时算出了 TPOT（用于 M2 的 `tpot_seconds` 直方图），再解析一遍同一物理量的后端指标只会让两条来源悄悄漂移。

**TPOT 新鲜度必须与 TTFT 分开判断。** `LastDecodeSampleAt` 只在有效 TPOT 样本到达时刷新；`LastSampleAt` 只在 `OnRequestEnd` 收到有效 TTFT 样本时刷新。仅输出长度、TPOT、首字不可观测的成功完结或取消均不刷新 TTFT 时间戳；长度观测只刷新自身统计和 `UpdatedAt`。因此其他阶段的流量不能把过期 TTFT 刷成「新鲜」。纯 Prefill、瞬时 TPOT 继续各用自己的时间戳。

### `BreakerConfig` 与熔断状态机

```go
type BreakerState int
const (
    BreakerClosed   BreakerState = iota // 0 正常放行
    BreakerOpen                         // 1 直接拒绝
    BreakerHalfOpen                     // 2 只放少量探测请求
)

type BreakerConfig struct {
    FailureThreshold int           // 连续失败多少次后打开
    SuccessThreshold int           // 半开下连续成功多少次后完全关闭
    Cooldown         time.Duration // 打开后保持多久才允许半开探测
}
```

| 接口 | 语义 |
| --- | --- |
| `DefaultBreakerConfig() BreakerConfig` | 3 次失败 / 2 次成功 / 10s 冷却 |
| `(BreakerState) String() string` | 可读名，用于日志与指标 |
| `MarkRequestSuccess` / `MarkRequestFailure` | 被动判定（业务请求结果） |
| `MarkProbeSuccess` / `MarkProbeFailure` | 主动判定（健康探测结果） |

**统一约定**：所有这些方法都要传入 `BreakerConfig`——**阈值不保存在 `Registry` 里**，由调用方从 M0 读取后传入。这样消融实验可以通过换配置改变阈值而无需重建注册中心。

**为什么被动判定与主动判定都要有**：真实故障往往先体现在错误率上，主动探测还没发现问题时，连续错误响应也应让节点降级。

### 拓扑变更（运行时模型管理）

| 接口 | 返回 | 语义 |
| --- | --- | --- |
| `UpsertModel(mc config.ModelConfig) (added, updated int)` | 新增/更新的实例数 | 新增或更新一个模型 |
| `RemoveModel(name string) int` | 移除的实例数 | 从注册中心移除模型 |
| `RemoveEndpoint(id string) bool` | 是否移除成功 | 按实例 ID 移除 |
| `ApplyTopology(newModels []config.ModelConfig) TopologyDiff` | 差异详情 | **声明式**：以传入列表为全集，不在其中的一律移除 |
| `(TopologyDiff) Empty() bool` | 是否有变更 | — |

```go
type TopologyDiff struct {
    AddedModels            []string `json:"added_models"`
    RemovedModels          []string `json:"removed_models"`
    AddedEndpoints         int      `json:"added_endpoints"`
    UpdatedEndpoints       int      `json:"updated_endpoints"`
    RemovedEndpoints       int      `json:"removed_endpoints"`
    AddedEndpointsDetail   []string `json:"added_endpoints_detail,omitempty"`
    RemovedEndpointsDetail []string `json:"removed_endpoints_detail,omitempty"`
    Skipped                []string `json:"skipped,omitempty"`
}
```

**`ApplyTopology` 的语义坑**：它是**声明式**的——文件里没有的模型会被移除。这是刻意设计（便于一键回滚），但意味着调用方传入的切片必须是完整拓扑，不能只传增量。

**在途请求不受影响**：移除实例只是让它不再被新调度选中，已发出的请求继续跑完。

### 纯函数解析工具

| 接口 | 语义 |
| --- | --- |
| `ParsePrometheusMetric(body string, metricName string, labelFilters map[string]string) (float64, bool)` | 从 Prometheus 文本格式中取值。**纯函数、无状态**，返回 `(值, 是否找到)` |

放在 M4 而不是 M5 的原因：它解析的产物是 `BackendMetrics`，是 M4 的契约类型。M5 的 adapter 复用它。

**语义细节**：`labelFilters` 是「全部匹配」语义，不是「任一匹配」。标签值里含逗号的情况已处理（`TestParsePrometheusMetricLabelWithComma` 守着）。

### `Signals` 字段表（`InstanceView.Signals`）

这是调度打分的数据源，**单位与有效位必须严格对应**。

| 字段 | 单位 / 值域 | 说明 |
| --- | --- | --- |
| `GPUUsage` + `GPUValid` | 0~1 + 布尔 | 显存/计算占用率 |
| `Concurrency` | 个 | **网关侧统计的在途数，权威值，始终有效**（无 `Valid` 字段） |
| `BackendRunning` + `BackendRunningVal` | 个 | 后端自报在处理数，用于与网关计数**交叉校验** |
| `QueueDepth` + `QueueDepthVal` | 个 | 后端自报排队数 |
| `BackendPromptTokensPS` + `...Val` | tokens/s | prefill 吞吐。用途是**校准**而不是展示 |
| `BackendDecodeTokensPS` + `...Val` | tokens/s | decode 吞吐 |
| `BackendPrefixCachedTokens` + `...Val` | 累计 token 数 | 前缀缓存命中的真实值（计数器语义） |
| `BackendPrefixCacheQueries` + `...Val` | 累计 token 数 | 与命中计数**同引擎、同标签序列**的前缀查询值；缺任一方时不产生真实命中率 |
| `BackendPrefixCacheHitRate` + `...Val` | 0~1 | 两次有效采集间的 `Δhits / Δqueries`；首次、`Δqueries == 0` 或任一计数器重置时无效，下一轮重新建立基线 |
| `BackendPrefixCachedAt` | 时刻 | 最近一次读到前缀计数器的时刻 |
| `MetricsConfidence` | 0~1 | 负载信号可信度 |
| `MetricsStaleReason` | 字符串 | 最近一次采集失败原因 |
| `EWMATTFTMS` | **毫秒** | 平均首 Token 延迟。⚠️ M11 传给 M2 前要 `/1000` |
| `EWMAErrorRate` | 0~1 | 错误率 |
| `EWMASamples` | 个 | **为 0 时上层必须用集群中位数，不能用 0 当延迟** |
| `DecodeQueueDepth` + `DecodeQueueDepthVal` | 个 | 等待被调度进 decode 的请求数（后端采集） |
| `DecodingTokens` + `DecodingTokensVal` | 个 | 当前正在生成的 Token 总数（后端采集）。三种后端实测都不暴露，通常为无效 |
| `KVCacheUsage` + `KVCacheUsageVal` | 0~1 | KV Cache 使用率（后端采集） |
| `BackendTPOTMS` + `BackendTPOTMSVal` | **毫秒** | **后端自报**的每输出 Token 耗时，由两次有效采集的区间增量得到 |
| `EWMATPOTMS` | **毫秒/backend output token** | 请求完成后由 M11 使用有效的 `response.timings.predicted_per_token_ms` 更新；缺少明确后端计时不更新。⚠️ M11 传给 M2 前要 `/1000`。它不等同于首可见内容到流末的兼容交付窗口值 |
| `EWMATPOTSamples` | 个 | **为 0 时上层不得把 `EWMATPOTMS` 当成 0 用**——那等于「每 Token 零耗时」= 无限快 |
| `LastDecodeSampleAt` | 时刻 | 最近一次收到 **decode 阶段样本**的时刻。与 `LastSampleAt` 分开，理由见上文 |
| `LongRequestRatio` | 0~1 | 长输出请求占比（EWMA）。阈值来自 `longOutputTokens` |
| `LongRequestSamples` | 个 | 为 0 时占比无效 |
| `LastSampleAt` | 时刻 | 最近有效 TTFT 样本时刻，用于识别该阶段信号饥饿；不由 decode/长度反馈刷新 |
| `UpdatedAt` | 时刻 | 配合 `WithElapsed()` 判断数据是否过期 |

**剩余 Token 工作量与 prefill（本次新增，全部来自网关请求路径）**：

| 字段 | 单位 / 值域 | 说明 |
| --- | --- | --- |
| `TokensInflight` | 个 | 所有活跃请求的**预计剩余 Token 总量**。与 `Concurrency` 一样是网关侧**权威值、始终有效**：0 表示此刻确实没有在途工作量，而不是"不知道"。随流式进度下降，请求结束或断开时立即扣除 |
| `ActiveDecode` | 个 | 当前处于 decode 阶段（已收到首 Token）的活跃请求数。与 `TokensInflight` 一起构成 decode 压力的两个维度：并发流数与总工作量 |
| `InstantTPOTMS` | **毫秒/输出块** | **流式进行中**观测到的瞬时 TPOT（EWMA）。与 `EWMATPOTMS` 的分工：前者在请求进行中更新、反应快；后者在请求结束后更新、口径稳定。两者都保留——只看瞬时值会被抖动带偏，只看结束值则对长请求反应太慢 |
| `InstantTPOTSamples` | 个 | 为 0 时上层不得把 `InstantTPOTMS` 当成 0 用（那等于"每块零耗时"= 无限快） |
| `InstantTPOTAt` | 时刻 | 瞬时 TPOT 的新鲜度时间戳，与 `LastSampleAt` / `LastDecodeSampleAt` 分开 |
| `RecentTPOTMS` | `[]float64` | 最近若干次进度窗口的原始 TPOT。窗口长度来自配置。存在的理由是"连续多个窗口 TPOT 恶化"这条判据：单次抖动很常见，连续多次才是在持续变慢。**`Snapshot()` 会对它做深拷贝**，否则快照与实例共享底层数组 |
| `EWMAPrefillMSPerToken` | **毫秒/输入 Token** | prefill 阶段的每输入 Token 耗时 EWMA，来自 `TTFT / prompt_tokens`。用途是把"输入有多长"换算成时间。⚠️ 输入 token 用的是 M6 的**保守偏大**估算，因此该值偏小，方向上让长输入请求的预计完成时间偏乐观 |
| `PrefillSamples` | 个 | 为 0 时 prefill 估计无效，上层必须回退集群中位数 |
| `LastPrefillSampleAt` | 时刻 | prefill 样本的新鲜度时间戳。与 `LastDecodeSampleAt` / `LastSampleAt` 分开，理由相同：不同来源的样本不能共用新鲜度时间戳 |

**瞬时 TPOT 的第二个口径：单位正确的 `InstantTPOTToken*`（本次新增，M6 单位修正）**：

上面那三个 `InstantTPOT*` 字段的单位是**毫秒/输出块**，而块大小由后端决定（本机 Mock 是 `step = len(runes)/completionTokens + 1`）⇒ **逐档相差约 10 倍**，于是同一个实例、同一时刻的瞬时 TPOT 取决于在跑的是哪一档请求。这一组是**单位正确**的那一份：

| 字段 | 单位 / 值域 | 说明 |
| --- | --- | --- |
| `InstantTPOTTokenMS` | **毫秒/输出 Token** | 由 `OnRequestDecodeUnit` 在请求结束时写入：`= InstantTPOTMS × (已生成块数 / (输出 Token 数 − 1))`。**块/Token 比值来自流末 usage 的实测值**；拿不到 usage 时按 `Options.FallbackTokensPerChunk` 折算 |
| `InstantTPOTTokenSamples` | 个 | 为 0 时上层不得把上面的值当成 0 用（那等于"每 Token 零耗时"= 无限快） |
| `InstantTPOTTokenAt` | 时刻 | 该信号的新鲜度时间戳，与 `InstantTPOTAt` 分开 |
| `InstantTPOTTokenDerived` | 布尔 | **为真表示该值由配置的折算系数近似得到**（本次没有可用的流末 usage），为假表示由真实 usage 精确换算。**折算值必须能被识别出来**——否则"这个数是实测的还是估的"在报告里无从区分。它描述的是**最近一个样本**的来源，不是整条序列 |

**既有三个字段的语义一字未改**（已发布口径；改它会破坏跨二进制可比性——各面实验用的二进制不同，口径一变就再也对不上）。上层（M7 的 `pickInstantTPOT`）**优先**读这一组，没有样本时**回退**到块口径的原值；两者都没有时才是 `ewma` / `backend` / `cluster`。

**`MarkMetricsStale` 不会动这一组字段**：它们来自网关请求路径，与"后端 `/metrics` 抓不到"是两条互不相干的链路。把它们一起置无效，会让 exporter 挂掉时整条 ETA 调度跟着失效——而它本来完全可以用请求路径的观测继续工作。

`(Signals) WithElapsed() time.Duration` 返回距 `UpdatedAt` 的时长。

`EWMASamples == 0` 的坑值得单独说：新节点的 EWMA 初值是 0，如果直接参与打分，它看起来是「零延迟的完美节点」，会把所有请求吸过去。正确做法是用集群中位数（`ClusterStats.MedianTTFTMS`）作为冷启动估值。

### `InstanceView` 字段表

| 字段 | 说明 |
| --- | --- |
| `ID` / `Model` / `URL` / `Weight` / `MaxCtx` | 静态拓扑信息 |
| `BackendModel` / `Revision` | 对外模型当前映射的后端模型名与版本；空 `CacheRevision` 沿用 `BackendModel` |
| `IdentityGeneration` | 注册中心为后端身份签发的单调代次。同 ID 的 URL、模型归属、`BackendModel` 或有效 `Revision` 改变，以及删除后重注册时递增；相同身份的 reload 保留。只用于隔离按后端训练的短期状态，不是对外模型版本号 |
| `Healthy` | 主动探测结论 |
| `Breaker` | `BreakerState` 枚举 |
| `Signals` | 上表 |
| `LastErr` | 最近一次失败原因 |
| `Total` / `Failures` | 累计请求数与失败数 |

### `ClusterStats` 字段表

| 字段 | 说明 |
| --- | --- |
| `MedianTTFTMS` | 各实例 EWMA TTFT 的**中位数**（毫秒），冷启动估值来源 |
| `MedianTPOTMS` | 各实例 EWMA TPOT 的**中位数**（毫秒），口径与 `MedianTTFTMS` 一致。只统计 `EWMATPOTSamples > 0` 的实例；一个都没有时为 **0**，调用方据此按「不确定」处理而不是按 0 处理 |
| `MaxConcurrency` | 各实例当前并发最大值，用于归一化 |
| `TotalConcurrency` | 集群在途总数。用于算「某实例占多大比例」——只看单实例绝对值无法判断是否倾斜 |
| `InstanceCount` / `HealthyCount` | 实例数与健康数 |

### 纯 decode TPOT 的**消费**口径（`PureDecodeTPOTMS`）

```go
func PureDecodeTPOTMS(pureTPOTMS float64, valid bool) (float64, bool)
```

⚠️ **唯一构造点在 M11，不在本模块。** 冻结 §1 规定
`decodeMS / max(completionTokens − 1, 1)` 的**唯一构造点**是 M11 流式收尾构造的
`DecodeObservation`（`internal/api/decode_observation.go` 的 `newDecodeObservation`，
分母由同文件的 `decodeMSFloor` 形成一次）。**M4 只读消费**：本函数是消费/访问器，
它自己**不做那次除法、也不形成分母**——改动前它自己算，等于全仓有两个分母形成点。

**有效**要求 `valid && pureTPOTMS > 0`（单 Token 响应、非流式请求、命中回放都没有
可测的 decode 间隔）⇒ 返回 false，调用方**不产生样本**，而不是用 0 或含排队的值
顶替（"未知 ≠ 0"）。

结果落到：访问日志 `tpot_pure_ms`、M2 的 `decode_tpot_seconds` 与
`decode_tpot_p95|p99`、M4 的 `EWMATPOTMS`、M7 的 `{后端 × 档位}` 服务曲线窗口。

**机械判据**（`internal/api` 的 `TestSingleTPOTComputationSite`，扫描全仓生产源码）：
`(输出 Token 数 − 1)` 的形成点**恰有 2 处**——唯一构造点 1 处 + 白名单
`registry.go` 的块/Token 比值 1 处；**白名单每一条都必须写明理由**，理由为空即违规。
守卫的检测正则此前只认"分母紧跟 `/`"的写法，`(tokens - 1)` 这类带括号的写法会整体
逃逸，该漏洞已修复并做过四注入复测。

**同名的两种 TPOT 必须分清**（本次查清并统一的口径差异）：

| 口径 | 公式 | 落到哪里 |
| --- | --- | --- |
| 含网关排队 | `(总耗时 − TTFT) / (输出 Token 数 − 1)` | 访问日志 `tpot_ms`、M2 `tpot_seconds`（**已发布口径，一字未改**） |
| **纯 decode** | `DecodeObservation.TPOTPureMS`（M11 构造，冻结 §1 的唯一构造点）→ M4 的 `PureDecodeTPOTMS` **只读消费** | 上表列出的四处 |

两者在高负载下可以差一个量级（网关排队与 decode 时间同阶），因此调度器的
预测值必须与被报告的那个数同源——否则"预测 vs 实测"的比对没有意义。
**`EWMATPOTMS` 现在入库的是纯 decode 口径**（此前是含排队的那个值）：
网关排队已经由预测里的"预计排队时间"单独承担，混进 TPOT 等于把同一段时间
计两次。

## 禁止事项

1. **不得在 M4 里选实例或算成本。** 打分是 M7 的职责。M4 只回答「状态是什么」。
2. **不得把「采集不到」写成 0。** 一律用 `Optional[T]{Valid:false}` 或 `MarkMetricsStale`。这是本项目最容易被误改的一条。
3. **不得让失败请求污染延迟 EWMA。** `OnRequestEnd` 内部的强制规则不要「优化」掉。
4. **不得把熔断阈值硬编码进 `Registry`。** 阈值一律由调用方从 M0 取值后传入。
5. **不得在返回快照的方法里返回内部切片或内部指针。** `Instances` / `AllInstances` 必须返回新切片。`Get` 返回活指针是既有设计（供故障演练用），但**调用方不得缓存它并跨请求使用**。
6. **不得让 `Registry` 起 goroutine。** 它是纯被动状态容器，探测循环属于 M5。
7. **不得依赖 `Signals` 中带 `Val`/`Valid` 后缀字段的值而忽略有效位。** 有效位为 false 时值可能是上一次的残留。
8. **不得把 `WorkTicket` 的释放放到"只在成功路径"上。** 失败、超时、**客户端断开**都必须 `Finish()`。漏掉断开路径会让实例的 `tokens_inflight` 永久偏高，进而被 M7 的过载门长期剔除。
9. **不得在 M4 里判定过载。** 三级状态机属于 M7。M4 只维护 `TokensInflight` / `ActiveDecode` / `InstantTPOTMS` 这些"事实"。
10. **不得把 `Advance` 的入参当成增量。** 它是**绝对**已生成量；负增量会算出负的区间 TPOT，而负 TPOT 会被读成"这个实例解码最快"。
11. **不得在快照里共享 `RecentTPOTMS` 的底层数组。** `Snapshot` 必须复制；否则快照会在调用方手里被后续的追加改写。
12. **不得改动 `InstantTPOTMS` 的单位或数值语义。** 它是已发布口径（毫秒/**输出块**），改了会破坏跨二进制可比性——各面实验用的二进制不同，口径一变就再也对不上。单位修正走**新增**的 `InstantTPOTToken*` 一族。
13. **不得把折算出来的瞬时 TPOT 当成实测值。** `InstantTPOTTokenDerived` 为真时必须能与实测值区分；报告里把折算值写成实测值是"拿推断当确证"。
14. **不得在拿不到 usage 且没有兜底系数时写 `InstantTPOTTokenMS = 0`。** 写 0 会被读成"每 Token 零耗时"= 无限快，方向危险；正确做法是**不写新信号**，让上层回退到块口径的原值。

越界时应怎么办：需要一个新的负载信号（例如「KV cache 使用率」）→ 在本文档「变更记录」登记 → 由 M4 加字段（同步改 M5 的采集、M11 的快照转换、可能的 M7 打分），这是天然跨模块改动，按铁律 5 先报告。

## 变更记录

- 2026-11-22：错误率摘除事件携带按原因汇总的滑窗快照。成功流式响应头到达后结束短流停滞登记。

- 2026-11-22：`LiveWorkSnapshot` 同步返回在途 Prefill Token，供 M7 同源计分。

2026-11-22 Outlier 半开使用真实短推理、首字达标与指数退避恢复。慢节点判定新增绝对阈值、连续采集确认和短流首字停滞检测。

2026-11-15：decode/长度反馈不再刷新 TTFT 的 `LastSampleAt`；修复 `StartDecode` 与并发 `Finish` 间活跃解码增量晚到而残留的计数竞态。新鲜度各阶段独立，取消只保证本地闭合，远端结束无证据仍为 UNKNOWN；不增加配置或改变熔断投票。

2026-11-15：澄清 M11 的后端 TTFT 反馈起点与不可观测排除规则；M4 接口和统计有效性不变。

2026-11-14 D01/C04：公开 entry 工厂/幂等与 opaque 前提，分开有效位和累计分母，限定实际 Go 1.27.4 熵失败为 fatal 的范围；不改变产品路径。v4 仅 config/registry 子集已测，M11/路由/采集/性能仍待独立票验证。

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


2026-11-11：拒绝非有限 Prometheus 数值，接口签名、指标名称与正常有限样本解析保持。

| 日期 | 变更 |
| --- | --- |
| 2026-11-22 | 记录熔断转换的原因和集群可用数。队列拥塞样本退出慢离群判定，被动熔断在提交转换时检查 `keep_one`。 |
| 2026-10-10 | `Instances` 批量分配独占 TPOT 历史缓冲，并在拓扑读锁内完成遍历；保留各历史切片修改/append 隔离和逐实例一致性。缓冲按实际历史长度分配，不按配置的最大窗口预分配。 |
| 2026-10-09 | 新增逐块观测用 DecodeLoadSnapshot：一次锁读取实时计数/有效位/阶段新鲜度，不复制 TPOT/上下文窗口，不改变完整 Snapshot 或信号口径。 |
| 2026-10-08 | 新增 `LiveWorkCounters` / `Instance.LiveWorkSnapshot()`：一次锁读取三个实时准入计数，供 M7 原子预留复用；计数、生命周期、保护阈值与既有单项接口不变。 |
| 2026-10-02 | M11 纯 Prefill 样本改为来自有效阶段遥测，并以 M6 输入估算 token 数归一；总首字 TTFT 不再直接记为 Prefill 样本。 |
| 2026-10-02 | 登记 M11 的纯 Prefill 样本输入约定：方法签名不变；样本须来自有效后端阶段遥测，入参为纯 Prefill ms，不再从首字总 TTFT 估算；无阶段信息不更新。 |
| 2026-10-01 | 为避免不匹配的交付窗口样本经 M4 EWMA 再次进入 M7 冷启动回退，M11 现在仅用有效 `timings.predicted_per_token_ms` 更新 `EWMATPOTMS`；缺失时只保留输出长度更新、不写 TPOT。M4 方法签名与窗口实现未改；`InstantTPOT*` 的块口径行为不变。 |
| 2026-10-01 | `InstanceView` 新增 `BackendModel`、有效 `Revision` 与 `IdentityGeneration`。注册中心保留身份不变的 reload 代次；URL / 模型映射 / revision 变更和删除再注册签发新代次，原有 EWMA、熔断状态继续按既有拓扑规则保留。该代次供 M7 隔离完成请求预测残差，M4 不持有调度器窗口或实现失效算法。 |
| 2026-09-27 | **`PureDecodeTPOTMS` 降级为 M4 侧的消费/访问器：纯 decode TPOT 的唯一构造点归一到 M11 的 `DecodeObservation`（上级裁决 B-b，跨模块改动已授权）。** ① **契约更正**：`PureDecodeTPOTMS(decodeMS float64, completionTokens int)` → `PureDecodeTPOTMS(pureTPOTMS float64, valid bool)`，本模块**不再做 `decodeMS / max(completionTokens−1, 1)` 那次除法、也不再形成分母**。原实现使全仓出现**两个**分母形成点（本文件 + `internal/api/decode_observation.go`），而合并审查的判据正是"是否存在第二处 `/ (输出 Token 数 − 1)`"。② **唯一构造点**：M11 流式收尾的 `newDecodeObservation`（`internal/api/decode_observation.go`），分母由该文件的 `decodeMSFloor` 形成一次；五处投影面全部消费同一个不可变值。**M4 只读消费**。③ **有效性口径不变**：`valid && pureTPOTMS > 0`，否则返回 false（调用方不产生样本，而不是用 0 顶替——"未知 ≠ 0"）。④ **机械判据**：`internal/api` 的 `TestSingleTPOTComputationSite` 扫描全仓生产源码，断言 `(输出 Token 数 − 1)` 形成点恰有 2 处（唯一构造点 1 + 白名单 `registry.go` 的块/Token 比值 1），且**白名单每条都必须写明理由**（理由为空即违规）。该守卫的检测正则此前只认"分母紧跟 `/`"的写法，带括号的写法会逃逸，已修复并四注入复测。⑤ **本模块未新增/删除任何字段、类型或指标**；`InstantTPOTMS` 的块口径语义一字未动。 |
| 2026-09-27 | **新增纯 decode TPOT 的唯一口径实现 `PureDecodeTPOTMS(decodeMS, completionTokens) (float64, bool)`（用户 11 步实施顺序的第 1 步：Token 级计量统一）。** ① **口径**：`decodeMS / max(completionTokens − 1, 1)`；有效条件 `decodeMS > 0 && completionTokens ≥ 2`（单 Token 响应无可测 decode 间隔 ⇒ 返回 false，调用方**不写样本**，而不是用 0 或含排队的值顶替——"未知 ≠ 0"）。② **它是唯一实现**：由 M11 在流式收尾调用一次，同一结果落到访问日志 `tpot_pure_ms`、M2 `decode_tpot_seconds` 与 `decode_tpot_p95|p99`、本模块 `EWMATPOTMS`、M7 服务曲线窗口；仓库里**不得存在第二处** `DecodeMS /` 或 `/ (completion_tokens-1)`（唯一例外是访问日志 `tpot_ms` 那条**已发布**的含排队口径）。③ **统一了一处既有语义差异**：`OnRequestDecode` / `OnRequestDecodeUnit` 的 `tpotMS` 入参此前拿的是 M11 的**含网关排队**值，而 M2 与访问日志的 `tpot_pure_ms` 拿的是纯 decode 值 ⇒ 同名的 TPOT 在高负载下相差一个量级，M7 的预测值与报告里的实测值不可比。现在 M11 传入 `PureDecodeTPOTMS` 的结果，并在拿不到纯 decode 时传 0（既不贡献 TPOT 样本，也不动输出长度样本）。**含排队的那个数仍然存在**：访问日志 `tpot_ms` 与 M2 的 `tpot_seconds` 一字未改。④ **未改动任何既有字段、方法签名、有效位语义或指标名/标签**；`InstantTPOTMS` 的块口径语义一字未动。 |
| 2026-09-27 | **需求登记（铁律 4，只登记不改实现；来源：M8/L3 两阶段改造流的上级裁决）。** 事项：**「L3 依赖（embedding / 向量库 / 重排）的就绪与熔断是否应收口到 M4？」** 现状：M8 的 L3 为自己的三个外部依赖实现了一个**最小三态门**（连续 `failure_threshold` 次失败打开 `open_ms`，到期放一条探测；状态经 `SemanticStats.BreakerState` 暴露为 0/1 整数），并在 `docs/interfaces/cache.md` 里明确注释「它守的是 M8 自己的三个外部依赖，**不是** M4 的实例熔断」。**本轮上级裁决：保留在 M8**，理由是本模块管的是**注册后端实例**（模型实例的健康、负载信号、EWMA 与实例级熔断），而 embedding / 向量库 / 重排**不是后端实例**——为它们在本模块建一套拓扑会改变本模块「实例注册表」的语义边界（`ApplyTopology` 的声明式全量语义、`Instances(model)` 的候选集合、实例级 `BreakerState` 的口径都会被污染）。**因此本模块本轮不新增任何字段、类型或方法，也不接 L3 依赖。** 留待未来轮次决定的需求内容（若届时判定应收口）：① 一个与实例无关的「依赖健康/熔断」注册面（依赖名 → 三态 + 连续失败计数 + 打开时刻）；② 与实例级熔断**分开命名**、不得复用实例级字段（否则「实例熔断」与「依赖熔断」在指标与日志上无法区分）；③ `Optional[T]` 的「未知 ≠ 0」口径必须延续（依赖不可观测时不得被读成「健康」）。**本条的登记不构成对本模块的任何契约变更。** |
| 2026-09-26 | **新增单位正确的瞬时 TPOT 信号（M6 单位修正；既有三个字段语义一字未改）**。① **缺陷**：`Signals.InstantTPOTMS` 的单位是**毫秒/输出块**，而块大小由后端决定（本机 Mock 的 `step = len(runes)/completionTokens + 1`，short 档 ≈ +1/96、xlong 档 ≈ +1/1024，**逐档相差约 10 倍**）⇒ 同一个实例、同一时刻的瞬时 TPOT 取决于在跑哪一档请求，而 M7 的 `estimated_completion` 把它当**首选**信号 ⇒ 排序键本身带上了档位尺度（客户端独立标定的折算因子跨度 38%）。② **新增字段**：`Signals.InstantTPOTTokenMS`（**毫秒/输出 Token**）、`InstantTPOTTokenSamples`、`InstantTPOTTokenAt`、**`InstantTPOTTokenDerived`**（为真表示由配置系数折算而非实测 usage 换算）。③ **新增方法** `Instance.OnRequestDecodeUnit(alpha, tpotMS, completionTokens, generatedChunks int64, fallbackTokensPerChunk float64)`：先跑一遍原有的两项观测（`EWMATPOTMS` / `LongRequestRatio`，**数值不受影响**），再把块口径的瞬时值折算成 Token 口径——`generatedChunks > 0 && completionTokens > 1` 时用**实测**比值 `generatedChunks/(completionTokens−1)`；否则若 `fallbackTokensPerChunk > 0` 按 1/该值折算并置 `Derived = true`；两者都不成立时**不写新信号**（把未知写成 0 会被读成"每 Token 零耗时"）。④ **新增构造参数** `Options.FallbackTokensPerChunk`（由 M12 从 `routing.progress.fallback_tokens_per_chunk` 传入，**0 = 不做折算**，负值由 M0 拒绝）。⑤ **消费者**：M7 的 `pickInstantTPOT` 优先读新信号（`EtaSource` 给出 `instant_token` / `instant_token_derived`），没有样本时**回退**到块口径原值——回退是刻意的：非流式请求不产生新信号，跳过 instant 档会比改动前更差。⑥ 新增守卫 12~14 条。⑦ **未改动任何既有字段、方法签名或有效位语义**（`OnRequestDecode` 保留且行为不变，`OnRequestDecodeUnit` 是它的超集）。 |
| 2026-09-25 | **新增「剩余 Token 工作量」状态组**（调度对象升级为「剩余 Token 工作量与预计完成时间」的数据源）。新增文件 `internal/registry/workload.go`；新增类型 `WorkTicket` 与 `Instance.BeginWork(expectedTokens) *WorkTicket`（负值按 0）、`(WorkTicket) StartDecode()`（幂等）、`(WorkTicket) Advance(generatedTokens)`（绝对进度；回退忽略；同时更新瞬时 TPOT）、`(WorkTicket) Finish()`（幂等、nil 安全；**失败与客户端断开都必须调用**）、`Outstanding/Generated/Decoding`；新增 `Instance.OnPrefillSample(alpha, ttftMS, promptTokens)`（**仅流式路径**，平滑口径与 `OnRequestEnd`/`OnRequestDecode` 一致）。`Signals` 新增 `TokensInflight` / `ActiveDecode` / `InstantTPOTMS` / `InstantTPOTSamples` / `InstantTPOTAt` / `RecentTPOTMS` / `EWMAPrefillMSPerToken` / `PrefillSamples` / `LastPrefillSampleAt`；新增实时读接口 `TokensInflight()` / `ActiveDecode()` / `InstantTPOTMS()`；`Options` 新增 `InstantTPOTAlpha`（非法值回落 `DefaultInstantTPOTAlpha = 0.3`）与 `TPOTWindow`（非法值回落 `DefaultTPOTWindow = 8`）；新增常量 `DefaultInstantTPOTAlpha` / `DefaultTPOTWindow` 与测试辅助 `SetTokensInflightForTest` / `SetRecentTPOTForTest`。冻结语义：`TokensInflight` 与 `Concurrency` 同类，是**网关侧权威值、始终有效**（0 是真实值而不是"未知"）；进度单位是**输出增量块**而不是精确 token（网关不做流式分词），不得对外宣称精确 token 数；`InstantTPOTMS` 与 `EWMATPOTMS` 并存而不互相覆盖；`MarkMetricsStale` **不动**这一组字段（它们来自请求路径）；`Snapshot()` 对 `RecentTPOTMS` **深拷贝**。**未改动任何既有字段、方法签名或有效位语义**。 |
| 2026-09-20 | 首次编写。冻结契约：`New` 后实例初始不健康；`Options.EWMAAlpha` 非法值回落 0.2；`Get` 返回活指针、其余读接口返回快照；`OnRequestEnd` 中 `failed` 时**永不**贡献延迟样本但更新错误率；`BackendMetrics` 全字段 `Optional[T]`、未知 ≠ 0；`MarkMetricsStale` 保留值并降置信度；熔断阈值经 `BreakerConfig` 由调用方传入而非存在 `Registry` 内；`ApplyTopology` 为声明式全量语义；`Signals.EWMATTFTMS` 单位为毫秒、`EWMASamples == 0` 时必须用集群中位数；`Concurrency` 为始终有效的权威值。 |
| 2026-09-23 | 前缀缓存真实信号校准：新增同源 `PrefixCacheQueries` 与增量命中率字段；两项计数器任一回退视为引擎重置，当轮命中率无效、下一轮重新建立基线，避免负增量污染。 |
| 2026-09-25 | **新增 decode 负载信号**（TPOT 感知路由的数据源）：`BackendMetrics` 增加 `DecodeQueue` / `DecodingTokens` / `KVCacheUsage` / `TPOTSecondsSum` / `TPOTSampleCount`（全部 `Optional`；`BackendMetricsFieldCount` 仍为 7，另设 `BackendMetricsDecodeFieldCount = 5` 与 `ValidDecodeFields()`）；`Signals` 增加 `DecodeQueueDepth(+Val)` / `DecodingTokens(+Val)` / `KVCacheUsage(+Val)` / `BackendTPOTMS(+Val)` / `EWMATPOTMS` / `EWMATPOTSamples` / `LastDecodeSampleAt` / `LongRequestRatio` / `LongRequestSamples`；`ClusterStats` 增加 `MedianTPOTMS`；`Options` 增加 `LongOutputTokens`（非法值回落新常量 `DefaultLongOutputTokens = 256`）；新增状态写入方法 `OnRequestDecode(alpha, tpotMS, completionTokens)` 与测试辅助 `SetLastDecodeSampleAtForTest`。冻结语义：decode 字段与既有字段同样遵守「未知 ≠ 0」，缺失时有效位转 false、值保留；`MarkMetricsStale` 只把**后端采集**的四路转无效位，**不动请求路径的 `EWMATPOTMS` 与 `LongRequestRatio`**；TPOT 区间增量在两个累计计数器任一回退或 `Δcount == 0` 时本轮无效。**未改动任何既有字段、方法签名或有效位语义**（`OnRequestEnd` / `UpdateMetrics` / `MarkMetricsStale` 的签名均保持不变）。 |
