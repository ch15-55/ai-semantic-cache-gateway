# 接口文档 · M7 调度

## v3.0 需求感知准入与阶段排序

- [SLO 截止](../../internal/routing/queue_slo.go) 保留估计 Prefill 截止用于同优先级排序。只有剩余时间严格低于 `min_prefill_ms` 时才判为硬不可达。后端还有容量时，软截止后的可行请求可继续派发。
- [Gold 余量](../../internal/routing/queue_slo_headroom.go) 由同模型可派发 Gold 等待者或同池短窗口内的连续 Gold 到达触发。队列复检不会重复计为到达。现有老化、原子预留、队列等待上限与已经派发的 Prefill 豁免继续生效。
- [软 PD](../../internal/routing/soft_pd.go) 保留长 Prefill 隔离与前缀豁免。低负载、无排队的 Decode lane 继续复用。有空闲服务副本时，靠近阈值或已有排队的 Decode lane 增加短请求成本。软惩罚消退后仍由原子准入完成选点。

### 工程化配置

- KV 软水位逐步削减 Prefix 奖励，硬水位拒绝新派发并返回容量错误。全部可服务实例都有数据时，模型平均压力达到集群水位也进入容量队列。配置实测 KV Token 容量后，有效压力还叠加本地 prefill 和未提交的预留。
- `Queue.EnqueueInput` 采用三个输入长度档位。配置 `[2048,8192]` 和 `[5,3,2]` 时，高压下按权重派发。每等满一个老化周期提升一档，同一档内优先处理最早入队者。释放唤醒、取消和重选继续复用原队列生命周期。

## 职责与边界

负责**为每个请求挑选一个后端实例**，并给出可解释的决策依据。

采用**两阶段调度**：

1. **第一阶段 硬过滤**：剔除明确不可用的实例（不健康、熔断打开、模型不在该实例上、上下文容量不足、已达并发上限）。
2. **第二阶段 成本评分**：对剩余候选打分，取最低分；分差极小时用加权随机打散。

同时提供 P0 的**加权轮询基线**（`round_robin`），用于消融对照——没有基线就无法量化「动态调度带来了多少收益」。

本模块**不改变实例状态**，除了准入租约（见下文 `Lease`）——它是唯一例外，且必须配对释放。三级过载门的状态机（`normal` / `congested` / `overloaded`）保存在 M7 **自己**的映射里，不写进 M4。

| 路径 | 允许读写 |
| --- | --- |
| `internal/routing/scheduler.go`、`internal/routing/selector.go`、`internal/routing/eta.go`、`internal/routing/output_pool.go` | ✅ 本模块（`output_pool.go` 登记于 2026-09-25：长短请求分池的档位分类、各档权重与超长档池/配额） |
| `internal/routing/affinity_override.go`、`internal/routing/queue.go` | ✅ 本模块（登记于 2026-09-25：第 5 项「动态覆盖前缀亲和」的 decode 压力判据与覆盖系数；第 6 项「网关排队与背压」的短/长等待队列、放行份额、等待上限与每实例 Token 速率桶） |
| `internal/routing/capacity.go`、`internal/routing/admission.go`、`internal/routing/fairshare.go` | ✅ 本模块（登记于 2026-09-26：改造 1「容量感知评分」的 work/capacity 评分、实时吞吐估计与 KV 压力硬过滤；改造 2「网关准入」的 queue gate / capacity gate 与回退策略；改造 3「按后端 × 输出档位公平调度」的 DRR 赤字计数与构成统计） |
| `internal/routing/knee.go` | ✅ 本模块（登记于 2026-09-27：第 5 步「分离式准入」——每实例独立维护的服务曲线拐点（knee concurrency）消费口、三项预算的 knee 推导与硬地板） |
| `internal/routing/control.go`、`internal/routing/prefix_benefit.go` | ✅ 本模块（`control.go` 登记于 2026-09-26：AIMD 动态并发 + 尾保护 + 放大守卫；`prefix_benefit.go` 登记于 **2026-09-27**：第 8 项「前缀缓存 × 负载」联合决策——实际命中 token 的收益核算、`prefix_saving_ms / decode_pressure_ms` 比值、热点前缀的份额上限与软归属） |
| `internal/routing/*_test.go` | ✅ 本模块 |
| `internal/routing/adaptive_queue.go` | ✅ 本模块（2026-11-17：有界排队下按新完成请求探测执行槽位） |
| `internal/routing/capability.go`、`internal/routing/capability_adapters.go`、`internal/routing/capability_timings.go` | ✅ 本模块（登记于 **2026-09-27**：**后端能力适配层**——12 个通用能力信号的三态语义（`available` / `invalid` / `unavailable`）、把"某一种引擎自报了什么"翻译成通用信号的后端适配器缝、以及**逐请求**计时（响应体 `timings` / `usage.prompt_tokens_details`）与 prefill 单价可估计性策略） |
| `internal/routing/first_token.go`、`internal/routing/first_token_test.go` | ✅ 可选首字优先排序、陈旧节点探测与队列唤醒回归 |
| `internal/routing/pools.go`、`internal/routing/pools_test.go`、`internal/routing/pools_scheduler_test.go` | ✅ 本模块（登记于 2026-10-29：TTFT/TPOT 双池切分——请求分池、候选过滤、跨池保留容量账本与新增忙原因 `跨池溢出` / `跨池保留容量`） |
| `internal/registry/` | ❌ 消费方（只读快照，只在 `Lease` 里改并发计数） |
| `internal/config/` | ❌ 只读 `RoutingConfig` 取值 |
| `internal/estimate/` | ❌ 被注入的实现（通过本模块定义的 `Estimator` 接口） |
| `internal/api/` | ❌ 调用方 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 物理 PD 分离

- 缓存先处理 L1、L2、L3 的查询和回放。参与物理 PD 的模型等待 L3 查询结果，再发起 Stage 1。短输入在 Decode 和 Both 端点上执行一次推理。
- Stage 1 仅在 Prefill 池使用现有前缀亲和、已确认 KV 块及本地和可选 Redis 准入。网关发送非流式一 Token 请求和 `do_remote_decode: true`。响应体读取并校验交接对象后，归还 Stage 1 工作量及租约。
- Stage 2 仅在 Decode 池按剩余解码工作量选点。网关保留原请求的消息、生成选项及流式标志，注入交接对象并设 `do_remote_prefill: true`。请求结束及断连都归还工作量和租约。输出经原 SSE 或 JSON 流水线交付及回写。
- Stage 1 失败时可回退到 Decode 或 Both 池，以统一推理完成请求。排队快丢直接结束。已交接的请求将 Decode 故障交给调用方处理，避免重复使用可能已被上游消耗的交接对象。
- 回源响应通过 `X-RouteCache-PD-Mode` 报告 `disaggregated`、`unified` 或 `fallback_unified`，并以 `X-RouteCache-Prefill-Instance` 和 `X-RouteCache-Decode-Instance` 标出已选阶段实例。

协议以 vLLM 的顺序交接为参考。引擎的 KV connector 配置、实际 KV 传输及跨设备拓扑由上游负责。 vLLM 分离式推理指南

### SLO 可行派发截止

SLO 扣减启用时，从入口 TTFT 截止减去该模型健康候选的预计服务时长。估算使用新鲜 EWMA，包含有观测时按本条输入长度缩放的 Prefill、其余首字开销和配置的最小预留。最早截止钳位到入口。启用工作守恒时，估计截止用于同级排序，硬下限用于复选前后的快丢判断。关闭工作守恒时，估计截止也用于快丢。提前丢弃返回 HTTP 503 `queue_slo_shed`。

扣减和快丢都启用、并显式限制实例并发时，gold 的活动或尚有效的 TTFT 预算会保护最后一个可用本地槽位。gold 归还槽位后延续一段该请求的 TTFT 预算，覆盖相邻请求之间的空档。低优请求排队等待，仍受自身截止与老化设置约束。候选池只有一个槽位时允许低优使用。该策略会改变过载期间各档的派发份额。

### 分布式准入

- 正常选点与本地队列预算回退在统一准入点申请 Redis 租约。全局已满会继续尝试候选，Redis 允许后本地原子检查失败则立即归还租约。Redis I/O 在预留分片锁外执行。
- ZSET 键为 `key_prefix + model + ":" + instance_id`，成员为网关 ID 加随机租约 ID。Acquire 使用 Redis 服务器时间清理过期成员并比较实例并发上限。进程可为活动成员续期，两倍 TTL 的键时限清理空闲状态。
- `Lease.Cancel` 释放未提交的租约。`Lease.Commit` 与 `CommitRegistered` 把本地预留移交给在途计数，Redis 名额保持到 `Scheduler.FinishWork` 归还工作量。在途租约确认丢失或过期会取消对应上游请求。
- Redis 不可用时，默认本地准入允许恢复流量，因此 Redis 故障期间各网关合计可能超过全局上限。进程退出后，后续申请按租约 TTL 回收名额。容量规划须计入上游收到网关断连后实际结束工作的时间。

### 软 PD

软 PD 在常规加权评分中使用一次决策的实例快照。长输入按活跃和即将进入 Decode 的负载增加成本，达到水位即封顶。已有重 Prefill 和活跃 Decode 重叠时按满额干扰计算。常规输入避开重 Prefill，并优先复用零排队且有 Decode 余量的实例，为后续突发保留空闲副本。长输入先估算未命中的工作量，前缀覆盖达到阈值时免除该项成本。块模式使用前缀目录返回的覆盖比例，KV 事件新鲜时采用确认的连续块。

当所有可服务候选的对应干扰水位都已触顶时，沿用原始成本。实例健康、熔断、候选集合和原子准入均由已有路径判定。活跃 Decode 由流式首段内容触发。

比例按节点本轮生效的在途请求上限换算，取全局单实例上限与正的准入在途上限中较小的值。软线和温节点在途线四舍五入到槽数，至少为一槽，等待线允许舍入为零。小容量下若舍入使温节点区间消失，本轮执行软线保护并停用温节点溢出优先。同一快照应用于 Pick 和 Explain。

Queue.HasWaitingModel(model) 判定该模型在短档或长档是否已有路由等待者。模型由 Scheduler.EnqueueInput 写入队列项。该查询在同一次加锁中读取两档。

加权成本可用 `routing.affinity_queue_soft_limit` 声明接近排队的单实例并发数。比较有效在途与后端运行数，取较大值。从软线前 `queue_normalize` 个槽位开始线性降低亲和。达到软线或已上报队列时奖励归零。依次在软线以下、达到软线且无已知队列、已上报队列三组尝试原子预留，平局与公平份额在同组处理。同模型的打分和预留串行执行，后续请求可看到已提交的预留。Explain 的候选明细以 `backend_queue_rank` 区分后两组。

启用 `affinity_queue_spill` 时，用块亲和比例乘以估算输入 token 数得到复用量。复用量达到下限且在途与排队均在配置边界内的候选先竞争，再按队列状态及成本排序。越接近任一边界，亲和奖励越小。温前缀的实时有效在途超过软线的槽数受等待上限约束。实时读数可解释采集后队列的回落时，用实时在途判定温节点槽位边界，并以实时估算的等待数加一槽校正过高的已报队列。超过软线时须有有效队列读数。硬准入及租约检查照常执行。

新的长输入前缀优先分配给健康候选中已归属前缀数最少的节点。数量相同时比较实时在途，再按前缀与节点哈希裁决。同模型按 FIFO 保留至多 4,096 个归属，首波请求复用仍合格的归属。观察到温节点后使用实测亲和。Explain 以 `prefix_queue_preferred` 记录优先级，仅查询已有归属。

任一符合请求条件的健康副本因容量限制无法派发时返回 `ErrAllAtCapacity`，即使同模型的其他副本处于隔离或不适用。无健康且适用的副本时返回 `ErrNoEndpoint`。

启用 `prefill_burst_cost` 后，同模型临界区从读取实时负载持续到完成原子预留与租约记账。请求解析与亲和输入准备先执行。完整候选日志的输入快照在释放临界区后构造。

- Outlier 半开候选只接收输入低于 `routing.queue.input_buckets[0]`、且预计输出处于短档的流式请求。未配置输入边界时使用短输出档的 token 上限作为保守输入上限。通过常规准入后，`Lease.InferenceProbe` 返回单节点独占的探测凭据。
- Blueprint 的 `weighted_cost` 成本权重依次为 GPU 0.35、并发 0、队列 0.25、首字 EWMA 0.20、上下文不匹配 0.20。前缀亲和以 0.40 权重从成本中扣减。w4 对应上下文不匹配，同构副本拥有相同上下文容量时该项相同。每 token 的预填充估算由 `estimated_completion` 消费。
- `weighted_cost` 可用 `routing.prefill_burst_cost` 单独计入等待首字的工作量。成本在原有归一化及错误惩罚后加上 `prefill_burst_cost × max(prefillInflight, prefillTokens / 512)`。请求数是 `max(0, 有效在途 - ActiveDecode)`，待处理 Token 是 `PrefillInflightTokens + reservedTokens`，固定单位为 512 token，待处理请求数提供下限。启用后，同模型的打分与预留按派发顺序进行，下一次决策立即看到前一次预留。该成本参与正常低分选点及平局规则。诊断记录 `prefill_inflight`、`prefill_pending_tokens` 和贡献项 `prefill_burst`。
- Blueprint 的 `weights.context_mismatch` 对应上下文用量成本，以请求和节点的上下文上限计算。同构节点上的值相同。独立的 `estimated_completion` 策略使用预填充耗时估算。

### 被动容量观察闭环（2026-11-14，待窗口验证）

`Decision.Capacity *registry.CapacityAdmission` 是不序列化的代次固定 handle。
来自被选候选原始 InstanceView，在原 `tryReserveLocked` 成功增加 reservation 后、
同一个 s.mu 临界区内调用 `Admit()`；拒绝不计，后续 Cancel 不回减，Commit 不重计。
正常和准入 fallback 路径都携带该 handle。它与实际在途、reserved、dispatch 衰减份额
口径不同，禁止用累计准入代替在途或真实调用。

`ScoreBreakdown.Capacity` 携带同一评分 view 的只读容量证据，仅作诊断输出。
默认 OFF 及观察 ON 都不消费该字段做分数、过滤、排序、tie、fallback 或 lease 决策。
Observer 尚无容量修正策略，也不声称能改善 P99。


2026-11-11：顶层输出长度 fast scanner 在整数乘加前检查平台 `int` 上界，溢出数字返回快速路径失败并沿用标准 JSON 解码失败口径；不能把超大 `max_tokens` 绕回小正数用于分类或准入。字段、阈值和错误码保持。

### S1-DG22 独立解码 guard（2026-11-05）

`Config.DecodeGuard DecodeGuardConfig` 默认为关闭，配置只由M0传入；
`DefaultDecodeGuardConfig()` 提供已冻结实验默认，Enabled=true而其余为零时
NewScheduler补齐同一默认。此候选在S1并发尺度基础上，仅在其真实评分/同分/探索
首选确定后、原原子准入之前，允许一次受误差限制的改选；不是旧S2去掉R的版本。

配置字段：`Enabled`、`FitWindowMS=10000`、`CalibrationEndMS=20000`、
`OccupancyBandWidth=4`、`MinimumFitSamples=8`、`MinimumCalibrationSamples=8`、
`MaximumSampleAgeMS=60000`、`PromptBounds=[128,512,2048,8192]`、
`OutputBounds=[128,256,1024]`、`ErrorQuantile=.95`、`TradeoffMSPerDMS=22.2`、
`InitializationRequests=4`。只接受weighted_cost；前4次初始化Pick不训练，首个
后续成功选择的最终SelectedAt作为本进程native时间锚。实验runner必须证明
4条初始化全部成功排空且没有重试，否则拒绝该臂，不移动锚点美化结果。

`Decision.DecodeGuard *DecodeGuardDecision`：关闭时为nil；打开后记录
`Sequence`、`Warmup`、`AnchorAt`、`SelectedAt`、`SnapshotStartedAt`、
`SnapshotCompletedAt`、`PromptTokens`、`ExpectedOutput`、`Phase`、`Original`、
`Chosen`、`Nodes`、`Redirected`、`Reason`及DGap/DErrorSum/LowerDecodeSaving/
UpperFirstBodyLoss/AllowedFirstBodyLoss。SelectedAt是原子reserve成功后、Pick返回前
既有Decision.DecidedAt同一单调时刻；回传后上下文不再改写导出字段。Nodes的
`InstanceID/RawInflight/Reserved/ProjectedInflight` 来自另一次统一guard快照，
不是S1旧评分混读分子；`ProjectedInflight=真实在途+未交接预留+本请求`。
每node另含占用档、fit/cal样本量、TMS/DMS、ErrorTMS/ErrorDMS、最老/最新可见
样本时刻、Supported/Reason。关闭/缺测不猜零、不跨node/cell借误差。

`Scheduler.ObserveDecodeGuard(DecodeGuardObservation) bool` 为M11完成路径入口。
入参含 `Decision *DecodeGuardDecision, InstanceID string, ObservedAt time.Time,
PromptTokens, ExpectedOutput int, TMS,DMS float64, Valid bool, Source,Unit string`。
TMS由M11使用首个可见正文的time.Time减SelectedAt，单位ms；DMS只搬运
completed_generation_v2的实测纯解码，严格单位`ms/mock_output_work_unit`。
ObservedAt=time.Now仅表示此事实已经可见，不能当后端采样时刻。只有完整成功、
真实回源、无取消/错误/重试的流式请求可令Valid=true；M11排除缓存HIT/MERGED。
返回true仅表示被纳入fit或cal；false不表示请求失败。每上下文至多上报一次；
初始化、未知单位、错误/无效/重复、切点后及不支持cell均不训练。

每node×可见长度档×总在途档独立：前10秒已完成观测拟合完整请求T/D算术均值；
10～20秒选择且20秒前完成的观测，只计算该固定均值的绝对残差最近秩P95。
20秒后不再训练/校准。这里是条件关联预测，不是逐step负载、因果R或模型token。
两边同cell各有8条fit及8条cal、所有使用样本不超过60秒时，才检验：
`lowerSaving=D原-D替代-E_D原-E_D替代>0` 且
`max(0,T替代-T原+E_T原+E_T替代)<=22.2*lowerSaving`。
阈值使用十进制有理比较，不加入未注册epsilon；否则保留S1原首选。

`Scheduler.DecodeGuardSnapshot() DecodeGuardSnapshot` 返回WarmupPicks、NativePicks、
FitObservations、CalibrationObservations、RejectedObservations、AnchorAt及Phase，
供真实HTTP链路测试及排空审计；不暴露可写内部状态。

`Lease.CommitRegistered(register func()) bool` 是必要的原子登记桥接，只有
Decision.DecodeGuard非nil的M11路径调用，其他路径保持原OnRequestStart/BeginWork/
Commit。register仅可执行真实OnRequestStart与BeginWork，不可回调routing。
它与guard快照→选择→原tryReserve共用同一锁，防止新选点看到真实计数已加而
预留尚未移交的双计窗口。回调只执行一次；返回false表示租约已结算/取消或入参
无效、回调未执行，调用方不可再派发。回调panic时锁会释放、租约尚未commit，
调用方原有defer Cancel仍可释放预留；已产生的业务副作用由原M11收尾处理。
Commit/Cancel/真实FinishWork仍各自原义，不新增预测完成或TTL提前释放、第二次reserve
或新增网关等待队列。guard专用锁是必要短临界区，其等待属于网关选点历时，不能
隐藏为后端等待；各node真实完成可在采样间发生，记录采样区间不冒充全局物理
同刻的后端快照。容量失败仍按原tryReserve/剩余候选路径复检并记录回退。

变更记录：2026-11-05，新增独立S1-DG22可选guard、完成事实入参/审计快照及
CommitRegistered桥接；保留S1旧评分、原过滤/容量门、实际完成语义和所有错误值。

### TTFT / TPOT 双池切分 `routing.pools`（2026-10-29）

`routing.pools` 缺省关闭。关闭时候选集合、评分、准入与引入该段之前**逐位一致**：调度器不读池字段，`Decision.PoolClass` 为空串，也不产生任何池相关剔除原因。

打开后按**预计输出长度**把请求分到两个池：`预计输出 ≥ tpot_output_token_threshold` 归 TPOT 池（体验由逐 token 速度决定），其余归 TTFT 池（体验由首字决定）。分类是纯函数（`PoolClassOf`），与 `OutputClass` 正交：后者用于权重与 Token 配额，前者用于资源隔离。

每个池在**自己的成员实例**上保留 `reserved_slots` 个并发槽位，该容量对另一类别不可消费：外池请求最多只能占用该实例 `max_concurrency_per_instance - reserved_slots` 个槽位，达到上限即以新忙原因 `跨池保留容量` 剔除（仍走 503/队列，不并入故障原因）。本池成员不因保留容量而不可用——保留容量本来就是给它留的。

`overflow` 三选一：`shared`（默认，允许跨池借用，但归属池的保留槽位受保护）、`reject`（池外实例一律剔除，原因 `跨池溢出`）、`supplemental`（同 `shared`，但本池实例排在池外实例之前）。两个池不能共用成员实例；同一台机器无法同时为两类请求保留容量。

池归属是**实例的属性**，不是请求的属性：归属池由 `members` 唯一确定。归属池保留容量的占用在预留阶段记账，请求真正开始后由真实在途计数接管——与 `routing.input_isolation` 的长输入保留槽同一口径。

不迁移已派发的请求；满载仍返回 `ErrAllAtCapacity`，由既有队列映射 429/503，客户端取消仍为 499。

2026-10-29：仅first_token且input_isolation启用时，以max(0,观测TTFT−同源prefill均值)+当前估算输入×每token-prefill校正输入长度；无新鲜独立阶段样本保留原观测。Pick/Explain与补充池使用同一校正，不把残差冒充纯队列阶段。

2026-10-29 修正：短请求保留槽检查扣除已持有长请求租约，避免重复扣减；已有可用预留槽不再虚构一整个prefill等待。池成员满时仍由既有容量过滤/补充池和队列处理，不迁移在途。

### 首字优先策略 `first_token`（2026-10-29）

显式配置 `routing.strategy: first_token` 才启用；缺省 `weighted_cost` 逐位保持原行为。候选仍先经健康、熔断、上下文和容量硬过滤，随后以近期观测TTFT（沿用陈旧回退）作为毫秒成本，不再用并发/TPOT权重抵消明显的首字差异。无有效观测时回退集群中位数，再回退 `ttft_normalize_ms`，缺失值不视为零。`tie_epsilon × 最佳TTFT` 定义固定平局带，仅在该带内优先较少的有效在途量；fair-share不改写主排序。Pick与Explain使用同一成本；Decision.CostUnit为`ms`，PredictedTTFTMS是历史观测估计，不是未观测未来排队的精确预测。

`routing.input_isolation` 缺省关闭。打开后按 M6 估算输入长度把长请求放进 `members`，`reserved_slots` 留给长请求；`overflow=supplemental` 仅在池内节点排队后的预计首字慢于补充节点立即处理时才使用补充节点。不迁移已经发出的请求。新增忙原因 `长输入保留容量`，仍走 503/队列，不并入故障原因。`routing.admission.default.max_conns` 为 0 时不新增连接门；正数按在途请求计连接，维度 `connections`，与空闲连接池分开。满载仍返回 `ErrAllAtCapacity`，由既有队列映射 429/503，客户端取消仍为 499。

已知慢节点的旧观测不会因回退到中位数而被乐观降低。复用既有20秒陈旧窗口：空闲、已有样本且位于最佳延迟带外的陈旧节点允许一次探测；该探测原子并发上限为1，防止并发选点把整个突发灌给陈旧节点。新样本更新后重新参与排序，未增加后台探测goroutine。

2026-11-17：空闲且尚无有效 TTFT 样本的候选优先获得一次真实请求采样，策略记为 `first_token_cold_probe`，复用同一个原子单并发探测。固定首字平局带内优先有实测 TTFT 的候选，再在同类候选中比较在途量，避免将中位数填充值当作已知速度。已有节点均有样本后仍按原延迟与陈旧探测排序；探测抢占失败后按既有容量规则尝试其他候选，实际选择不同节点时记为 `first_token_capacity_fallback`。未知节点不永久隔离，不新增后台流量或配置字段，其他策略不变。

全部候选的原子准入失败后复用既有 `Queue.Enqueue`；容量释放后复用 `FinishWork`/租约事件唤醒，并在任何字节发给后端前重新选点。快节点满而慢节点有容量时允许回退慢节点，不移动已执行推理、不新增第二套队列。连接池与单节点准入应按实际后端能力匹配配置；本策略不自动扩大容量，也不保证任意负载下P99达标。此版不预测“等满载快节点一个槽位”相对“立即发慢节点”的精确收益，仅在已有容量内优先，全部忙时才进入共享队列。

变更记录：2026-10-29，新增可选首字优先排序及共享队列释放唤醒回归测试，旧策略及FilterReason取值不变。

调度快照在集群基准计算后可就地压缩为硬过滤候选；启用亲和覆盖时保留完整原始快照供中位数计算。准入依次尝试首选及其余原排序候选，不复制完整评分数组。ETA 有效性表仅在预计完成时间策略分配，Contribution 仍保留全部 11 项。成本算术、随机序列、保护、错误及指标语义不变。

原子准入按首选实例、其余候选原成本顺序尝试，不复制完整诊断行构造回退数组；候选证据、随机抽签、实际派发与预算语义保持。


`AffinityFromKey` 是可选扩展接口：`AffinityFromKey(model, instanceID, prefixKey string) float64`。支持它的亲和提供方可复用同一决策中由 `PrefixKeyProvider` 生成的前缀键；不支持或键为空时回退既有 `Affinity(body)`。前缀定义仍由M9决定。关闭热点份额控制时只为既有亲和查询复用键，不启用热点控制。

Pick/Explain 按同一次配置与调度预留/派发份额快照评分，准入提交仍检查实时计数。M4 `StatsFromViews` 聚合完整模型快照；PickExcluding 只排除候选，不改变集群统计口径。

`weighted_cost` 的并发因子使用本次完整模型快照的最大有效在途（`Concurrency + 未提交预留`，下限 1）作为所有候选共享的分母；不再以未触发的单实例硬上限稀释当前负载差。分子沿用实时在途加本次预留快照，归一化仍截顶到 1。`ScoreBreakdown.ConcurrencyScale` 与 `DecisionInputs.concurrency_scale` 记录实际分母。硬过滤、原子预留、租约与其他策略原有归一化保持不变；不把该相对负载因子解释为后端利用率或剩余工作预测。

M4 `Signals.LastSampleAt` 只表示最近有效 TTFT 样本的时刻；TPOT、仅输出长度、首字不可观测的完结及取消均不刷新它。M7 的 TTFT 陈旧回退和 `first_token` 单次陈旧探测以此判断 TTFT 新鲜度；decode 与纯 Prefill 继续使用各自时间戳，不用其他阶段的流量证明 TTFT 仍然新鲜。

### TTFT 排队阶段模型（登记需求，2026-10-02）

新增需求：在 `service_curve` 策略下，首字排队等待与纯 Prefill 分开预测。M11 只能在所选实例的响应结束阶段观测到后端返回的实际 queue/prefill 阶段毫秒，并通过 `ServiceObservation` 回传；该样本只允许更新后续请求的校准状态，严禁回写或影响产生该样本的当前请求决策。M7 线上输入仅限当前候选的有效等待压力、网关预留账本、已完成响应阶段样本和现有输入长度估计；不得读取 Mock 场景、seed、profile、未来 trace 或离线 stage 日志。

queue 预测使用选择时的投影在途压力 `p`（活跃 decode + gateway/backend pending + 本请求）。observed 曲线使用近期有效阶段样本，在可辨识的容量阈值两侧拟合 `predicted_queue_ms = slope × max(0, p − knee_pressure)`；knee 与 slope 均从该实例 × 输出档位的线上先前样本推导，不读 profile、场景、seed 或未来信息。窗口按现有 `window_samples` / `window_ttl_ms` 管理；样本数未达 `min_samples`、未见到零等待与正等待两侧、或信号过期时，使用冻结的 knee×TPOT 回退并标低置信度。`observed_shadow` 计算并记录同一曲线，但选路仍使用 legacy queue。Prefill 是每实例独立的信号，使用阶段实测 `prefill_ms / M6估算promptTokens` 历史 EWMA × 本请求 M6 输入估算 token 数；解码负载与输出档位不进入 Prefill。legacy 与两种 observed queue 模式共用此 Prefill 估计；不从总 TTFT 反推阶段值。输入长度只进入 Prefill，输出档位只分组 queue 校准；解码预测、公式、预算、候选排序与 tie 规则不变。分阶段预测及来源/有效性加入决策证据，便于逐请求误差核对。

适用条件：仅在阶段信息有明确来源、单位为毫秒、阶段有效且样本年龄/样本量满足配置条件时校准；阶段缺失、错误、取消、不完整或陈旧时跳过样本并降低置信度，原策略回退路径照常生效。主要失败判据是阶段预测误差未改善或异构三次重复未能全部改善相对 `weighted_cost` 的 TTFT P99，或生成 TPOT P99 退化超过预登记 5%。

| 新观测字段 | 来源 | 单位 | 有效性与生命周期 |
| --- | --- | --- | --- |
| `StageQueueWaitMS` | 可选上游响应阶段头；Mock 在 queue 与 prefill 完成后发送；只用于后续请求校准 | ms，后端单调时钟计量的墙钟持续时间 | queue 阶段有效且有限非负；缺失/非法不当作 0 |
| `StagePrefillMS` | 同一阶段头中的 prefill wall | ms，墙钟持续时间；归一后 `ms/M6 estimated prompt token` | queue/prefill 阶段完整且有限非负；不由总 TTFT 相减得到 |

### `ServiceObservation` 新增字段

| 字段 | 类型 | 语义 |
| --- | --- | --- |
| `StageQueueWaitMS` | `float64` | 可选的实际后端排队等待；只在完整有效阶段响应存在时提供，否则不训练 |
| `StagePrefillMS` | `float64` | 可选的实际纯 Prefill 毫秒；对应本请求 M6 `PromptTokens`，只校准后续请求 |
| `QueuePressureAtDecision` | `float64` | 选路时从候选记录复制的投影在途压力；后续与实测 queue ms 配对拟合 |
| `StageTimingValid` | `bool` | 阶段头校验成功且请求完整结束；false 时所有 stage 数值均忽略 |
| `DecodeExposure` | `DecodeLoadExposure` | M11 在每个首字可见内容事件采集的固定容量、毫秒加权阶段直方图；全部在途、等待、Prefill、Decode 各自独立有效，校准只用覆盖率 ≥80% 的全部在途直方图 P95 |

### 构造与配置

| 接口 | 语义 |
| --- | --- |
| `NewScheduler(sc Config, reg *registry.Registry, est Estimator) (*Scheduler, error)` | 构造。配置非法时返回错误 |
| `DefaultConfig() Config` | 见下表 |
| `DefaultWeights() Weights` | 见下表 |
| `(Config) Validate() error` / `(Weights) Validate() error` | 权重非法（负数 / NaN / Inf）时报错 |

`Config` 字段表：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `Weights` | `DefaultWeights()` | 成本函数权重 |
| `EWMAAlpha` | 0.2 | 传给 M4 用于更新平滑值 |
| `MaxConcurrencyPerInstance` | 64 | 单实例并发上限，超过则剔除。**0 表示不限制** |
| `TTFTNormalizeMS` | 3000 | EWMA TTFT 的归一化上界，超过记为 1.0 |
| `QueueNormalize` | 16 | 队列深度归一化上界 |
| `TPOTNormalizeMS` | 50 | EWMA TPOT 的归一化上界（毫秒）。**必须按实测 TPOT 量级设置**，理由见下 |
| `DecodeQueueNormalize` | 16 | decode 队列深度归一化上界 |
| `DecodeTokensNormalize` | 2048 | 「当前生成 Token 数」归一化上界 |
| `TieEpsilon` | 0.02 | 「分差极小」的判定阈值，区间内加权随机打散 |
| `HysteresisBonus` | 0.0 | 给当前承载较多流量的节点的迟滞奖励，减少决策抖动 |
| `ExplorationBonus` | 0.02 | 给长时间未被选中实例的探索奖励（约正常成本的 2%） |
| `CumulativeShareMargin` | **0（关闭）** | 派发份额门控余量；显式配置正数才开启。 |
| `ContextSafetyMarginTokens` | 128 | 上下文容量的安全余量 |
| `ContextHardRatio` | 0.90 | 上下文硬过滤比例：请求需求 / 实例上限超过它即剔除 |
| `Strategy` | `"weighted_cost"` | 调度策略名：`weighted_cost`（既有加权评分）/ `first_token`（首字优先）/ `estimated_completion`（预计完成时间最短优先）/ `capacity_aware`（容量感知评分，见「容量感知评分」）。**空串等价于 `weighted_cost`** |
| `ServiceCurve.TTFTQueueMode` | `legacy` | `legacy` 保持原 knee×TPOT 等待预测；`observed_shadow` 计算线上阶段 queue 曲线但不控制选路；`observed` 才启用该曲线控制 queue 预测。两种 observed 模式须有足够有效 stage 样本并观测到阈值两侧，否则使用原模型并降置信度。 |
| `DecodeCapacity` | 4 | 单实例可并行高效 decode 的流数（配置基准）。预计排队时间公式的分母 |
| `DefaultOutputTokens` | 256 | 请求未给出 `max_tokens` 时的保守输出长度估计 |
| `MaxTokensScanBytes` | 262144 | 解析请求体 `max_tokens` 的体积上限（字节），超过则用默认输出长度 |
| `Overload` | `DefaultOverloadConfig()` | 三级过载门的阈值配置，见下 |
| `OutputPools` | `DefaultOutputPoolConfig()` | 长短请求分池：档位阈值、各档权重、超长档实例池与严格 Token 配额，见「长短请求分池」 |
| `AffinityOverride` | `DefaultAffinityOverrideConfig()` | **动态覆盖前缀亲和**（第 5 项）：decode 压力的两个倍数阈值与降权幅度，见「动态覆盖前缀亲和」 |
| `Queue` | `DefaultQueueConfig()` | **网关排队与背压**（第 6 项）：短/长等待队列、保留份额、等待上限、每实例 Token 速率，见「网关排队与背压」。**本模块唯一会起 goroutine 的配置项** |
| `Capacity` | `DefaultCapacityConfig()` | **容量感知评分**（改造 1）：work 的三个权重、KV 软惩罚与硬过滤阈值、实时吞吐估计参数、收窄后的 tie 阈值，见「容量感知评分」。**没有 `Enabled` 字段——开关是 `Strategy`** |
| `Admission` | `DefaultAdmissionConfig()` | **网关准入**（改造 2）：每后端独立的三项预算（等待队列 / 在途 Token / 解码流）、按实例覆盖与回退策略，见「真正的网关准入」。`Enabled` 默认 false |
| `FairShare` | `DefaultFairShareConfig()` | **按后端 × 输出档位公平调度**（改造 3）：DRR 赤字额度与按实例的份额权重，见「按后端 × 输出长度档位公平调度」。`Enabled` 默认 false |

`Weights` 字段与默认值（任务书建议初值）：

| 字段 | 默认值 | 方向 |
| --- | --- | --- |
| `GPU` | 0.25 | 正向（越高越差） |
| `Concurrency` | 0.25 | 正向 |
| `EWMATTFT` | 0.20 | 正向 |
| `Queue` | 0.15 | 正向 |
| `ContextMismatch` | 0.15 | 正向 |
| `PrefixAffinity` | 0.20 | ⚠️ **奖励项** |
| `TPOT` | **0（关闭）** | 正向 |
| `DecodeQueue` | **0（关闭）** | 正向 |
| `DecodeTokens` | **0（关闭）** | 正向 |
| `LongRequest` | **0（关闭）** | 正向 |

`Weights.Sum()` 返回**正向权重之和**（不含 `PrefixAffinity`），用于把成本归一化到 0~1。默认权重的前五项之和恰好为 1.0；新增四项默认 0，因此 `Sum()` 仍为 1.0。

`PrefixAffinity` 的符号语义坑：它在成本函数里是**减号**项，但 `DefaultWeights()` 存的是**正值**。打分时做减法。如果你按直觉把它也当成正向成本，就会得到「亲和度越高越不选」的相反行为。

### decode 负载项（TPOT 感知路由）

成本函数在既有五项之上扩展了四个 decode 负载因子：

```text
Cost(i) = w_gpu·GPU(i) + w_conc·Concurrency(i) + w_ttft·EWMA_TTFT(i)
        + w_queue·Queue(i) + w_ctx·ContextMismatch(i)
        + w_tpot·EWMA_TPOT(i) + w_dq·DecodeQueue(i)
        + w_dt·DecodeTokens(i) + w_lr·LongRequest(i)
        − w_aff·PrefixAffinity(i)
```

**为什么需要它**：TTFT 只覆盖 prefill。一个 TTFT 很低、但 decode 很慢或 decode 队列已经排满的实例，对**长输出请求**恰恰是最差的选择——而这类请求正是 TPOT 指标关注的那部分流量。没有这一组因子时，网关只能按 prefill 速度分配流量，长输出请求会被系统性地送进 decode 最拥塞的节点。

每个因子的取值规则完全一致：

| 情形 | `*Norm` 取值 |
| --- | --- |
| 信号有效 | 归一化到 0~1（越高越差） |
| 信号缺失 | **0.5（不确定）**，`*Valid = false` |
| 陈旧（超过 `stalenessFull`） | TPOT 线性回退到集群中位数；其余项维持有效位语义 |

**缺失取 0.5 而不是 0，是这一组设计里最不能改的一条。** 取 0 会让「我们根本不了解的实例」看起来 decode 最空闲，从而把流量灌进去——这就是本仓库反复强调的「未知 ≠ 0」，在 decode 因子上的具体形态。

`TPOTNorm` 的取值来源按优先级回退，来源记在 `ScoreBreakdown.TPOTSource`：

仅 `weighted_cost` 且本次有效权重 `TPOT > 0` 时，先尝试 M4 的
`InstantTPOTTokenMS`：样本数为正、值有限且为正、`InstantTPOTTokenDerived=false`，
独立 `InstantTPOTTokenAt` 非零且年龄在 `[0, stalenessFull]` 内才可用。
复用 `pickInstantTPOT` 的 Token 来源，但不接受其块口径 `instant` 或配置折算来源。
合格时 `TPOTSource=instant_token`，按既有 `TPOTNormalizeMS` 归一化；否则继续下表
原有 EWMA / backend / cluster / none 顺序，`TPOTTokenFallbackReason` 记录拒用原因。
权重为零和其他策略沿用原评分、排序与诊断；不改变 ETA 的既有来源规则。

该信号是块间隔 EWMA 经完成请求 usage 比值换算的输出单位估计，包含流式交付与
平滑误差，不是独立 backend timing 或精确未来 decode 预测。Mock 的 usage 输出数
表示 Mock 工作单位；不得据此声称真实模型 tokenizer TPOT 或纯后端计时收益。
`DecisionInputs.effective_tpot_ms` 使用所选 Token 值及其独立样本时间，来源仍为
`request_path_ewma`；`instant_tpot_token_ms.participated=true` 标明其实际参与。
拒用时 effective 字段的 fallback 原因同时保留 Token 拒用原因和原回退来源。

| 来源 | 条件 | 说明 |
| --- | --- | --- |
| `ewma` | `Signals.EWMATPOTSamples > 0` | 网关请求路径的 EWMA TPOT。**所有后端都可得**，是主来源 |
| `backend` | 上者无样本，`Signals.BackendTPOTMSVal` | 后端 `/metrics` 的区间 TPOT（M5 采集），如网关刚启动、只做了健康探测时的兜底 |
| `cluster` | 两者都无，集群存在新鲜 TPOT 样本 | 用集群中位数给一个合理起点，避免「无样本 = 0 = 无限快」的冷启动偏置 |
| `none` | 以上都不成立 | `TPOTNorm = 0.5`（不确定） |

`TPOTNormalizeMS` 的量级坑：它必须贴近实际 TPOT 的数值范围。本机 Mock 的 TPOT 是 8ms（快节点）与 14ms（慢节点），默认上界 50ms 让两者归一化为 0.16 与 0.28，差距可见；若误用 TTFT 的 3000ms 量级，两者都会落到 0.003/0.005——表面上「开了 TPOT 感知」，实际这一项完全没有区分能力。

关于 `DecodeQueue`：在 vLLM 与 llama.cpp 上它与 `Queue` 取自**同源**指标（等待被调度的请求数）。因此同时给两者非 0 权重等于把同一物理量计入两次。样例配置把队列权重拆成 `queue` + `decode_queue` 两项，就是为这种调节留的口子。

`DecodeTokens`（当前生成 Token 数）在当前三种后端上都不存在对应指标，因此它通常是 `Valid=false`、`Norm=0.5`。这是**预期**的，与「llama.cpp 没有 GPU 指标」同类，应在报告里单列。

### 向后兼容（权重为 0 时行为与改动前一致）

四个 decode 权重默认为 0。此时：

- 每一项的贡献 `w · Norm` **精确等于 0**（0 乘以任何有限数都是 0）；
- `Sum()` 与引入这四项之前相同（1.0），归一化基准不变。

因此成本分、候选排序与最终选点都与改动前**逐位一致**。这一条有回归测试守着（`TestDecodeWeightsZeroContributionIsExactZero`、`TestDecodeSignalsDoNotAffectCostWhenWeightsZero`、`TestDecodeWeightsZeroKeepsChosenInstance`）；要启用 TPOT 感知必须显式配置非 0 权重，「是否启用」这件事在配置里可见，而不是藏在代码默认值里。

### 为什么不需要 `ExplorationBonus` 之外的额外冷启动保护

decode 项的冷启动偏置已由 `TPOTSource = cluster` 这一档处理：没有 TPOT 样本的实例用集群中位数参与竞争，而不是用 0。这与 TTFT 用 `MedianTTFTMS` 的处理同源，不需要另加机制。

### 为什么需要 `ExplorationBonus`

不加这一项会出现闭环：

```text
失宠 → 无流量 → 无新样本 → EWMA 保持旧值 → 继续失宠
```

实测表现：两个**同规格**实例长期维持 70/30 的倾斜，使其中一个排队加深、整体 P99 变差。探索奖励的幅度刻意取得很小（默认成本的 2% 量级），只用于把被忽略的节点拉回竞争，不参与正常的负载权衡。

### 核心方法

2026-10-12：候选评分以标量按原顺序求和，再构造完整的11项诊断贡献表；不再从贡献 map 反读成本。新鲜 TTFT/TPOT/prefill 中位数在候选数不超过64时使用调用私有的栈缓冲，超过64时按实际候选数分配；64只是临时空间的优化分界，不限制实例数量。样本有效性、陈旧回退、输入快照、成本舍入、全部策略、诊断字段和准入规则保持。

| 方法 | 语义 |
| --- | --- |
| `Pick(model string, body []byte) (registry.InstanceView, *Decision, *Lease, error)` | 选一个实例 |
| `PickExcluding(model string, body []byte, exclude map[string]bool) (registry.InstanceView, *Decision, *Lease, error)` | 排除指定实例后选（重试路径用） |
| `Explain(model string, body []byte) ([]ScoreBreakdown, registry.ClusterStats, map[string]int, error)` | **只读**地展示当前所有候选的打分明细，不改任何状态（也**不推进过载状态机**） |
| `Release(instanceID string)` | 释放并发预留（不经过 `Lease` 时的补救入口）。Token 部分按当前预留的**平均值**释放 |
| `Stats() (decisions, filteredOut int64)` | 累计决策数与被过滤数 |
| `ReservedSnapshot() map[string]int` | 各实例当前预留数 |
| `TotalReserved() int` | 预留总数 |
| `ReservedTokens() int64` | **全部实例当前预占的 Token 工作量之和**（新增） |
| `OverloadSnapshot() map[string]string` | **各实例当前过载状态**（`normal` / `congested` / `overloaded`）（新增）。过载门未启用时为空 |
| `OverloadTransitionCount(instanceID string) int64` | **该实例的过载状态切换次数**（新增），供判断迟滞是否失效 |
| `TokenBucketSnapshot() map[string]float64` | **各实例 Token 速率桶的剩余额度**（第 6 项新增）。未配置速率时为空 map |
| `Queue() *Queue` | **网关等待队列**（第 6 项新增）。未启用时返回的对象 `Enabled()` 为 false |
| `Enqueue(ctx, class, dispatch) EnqueueOutcome` | **一次入队 + 唤醒即原子复检**（`Queue` 的方法）。入队**只允许一次**。合并释放事件唤醒后串行复检，成功才继续补槽，首次失败即停止；每批最多处理开始时的等待者数。长档保底、老化、原子租约和单请求复检上限不变。入队通知只启动兜底计时，不触发盲重试，也不重置已启动的计时。旧 `Wait` 路径仍每次只放行一个 |
| `publishRelease(CapacityRelease)`（**不导出**） | **发布一次容量释放事件**（第 6 步新增）。按 `(instance, lane)` **合并唤醒**；只唤醒对应 lane/tier。⚠️ 修复 F11 后**收回包内**：包外模块无法独立发布事件，只能走 `FinishWork`，否则"只唤醒不释放"会以新的名字复活 |
| `FinishWork(work WorkFinisher, instanceID, class)` | **M7 唯一的请求结束入口**（修复 F11 新增）。**一次调用**内先 `work.Finish()`（减少 inflight / Token / decode 计数）再发布释放事件，顺序写死在实现里。`WorkFinisher` 是 `interface{ Finish() }`，由 `*registry.WorkTicket` 直接满足（M7 不 import M4 类型） |
| `NotifyCapacityRelease(instanceID, class)` | **Deprecated**（第 6 步引入、修复 F11 后保留的兼容入口）。它没有工作凭据 ⇒ 结构上无法保证"先减后发"。**新调用方一律用 `FinishWork`**；一旦 M11 改完，本方法应删除 |
| `ObservePrefixHit(instanceID string, tt PerRequestTimings) (float64, bool)` | **接收一次逐请求前缀命中计时**（修复 A4 的前置缺陷新增）。单价经 `TimingPolicy` 判定：`prompt_n` 低于下限且无聚合单价 ⇒ 返回 `(0,false)` 并**清掉**该实例的旧读数。`ok=false` 表示"单价不可估计"，不是"收益为 0" |
| `TimingPolicy() TimingPolicy` | **当前生效的单价策略**（只读快照），供启动日志与诊断确认下限 |
| `Config.Timing TimingPolicy` | **单价策略**（M0 键 `routing.timing.min_prompt_tokens_for_unit_rate`）。零值由 `DefaultTimingPolicy()` 接管。另有仅供 Go 调用方注入的 `AggregateUnitMS` / `AggregateSamples`（**M0 无对应键**，见下文需求登记） |
| `SetKneeSource(KneeSource)` | **注入拐点信号源**（第 5 步新增）。`*registry.Registry` 直接实现该接口时 `NewScheduler` 会**自动接管** |
| `KneeSnapshot() map[string]KneeReading` | **各实例当前生效的 knee 读数**（第 5 步新增）：拐点、样本数、来源（`online` / `config`）与生效槽位 |
| `KneeStreamLimits() map[string]int64` | **各实例生效的解码流槽位上限**（第 5 步新增）。验收"两个实例各自压到各自的 knee"直接读它 |
| `KneeLimitsDescription() string` | 各实例槽位上限的一句话描述（按 ID 排序），供启动日志与报告 |
| `EffectiveAdmissionBudgetFor(instanceID) (AdmissionBudget, bool)` | **某实例本次生效的准入预算**（第 5 步新增，只读、**不推进**控制器状态机） |
| `AffinityOverrideConfig() AffinityOverrideConfig` | **当前生效的亲和覆盖配置**（第 5 项新增），供启动日志与诊断确认阈值 |
| `CapacityConfig() CapacityConfig` | **当前生效的容量感知评分配置**（改造 1 新增），供启动日志与诊断确认 work 权重与 KV 阈值 |
| `CapacitySnapshot() map[string]float64` | **各实例的实时输出吞吐估计**（Token/秒）（改造 1 新增）。从未有过有效样本的实例不出现在结果里 |
| `CapacitySourceSnapshot() map[string]string` | **各实例吞吐估计的新鲜度**：`fresh` / `stale` / `none`（改造 1 新增）。只看数值无法判断"这个数是实测的还是兜底的" |
| `AdmissionConfig() AdmissionConfig` | **当前生效的网关准入配置**（改造 2 新增），含 `BudgetFor(instanceID)` |
| `AdmissionSnapshot() map[string]admissionObservation` | **各实例当前的三项准入读数**（改造 2 新增）。读数是"读数→判定→预留"三步之间的输入，读出来才能复核 |
| `FairShareEnabled() bool` | **按档公平调度是否启用**（改造 3 新增） |
| `FairShareSnapshot() map[string]float64` | **各 `{实例 × 档位}` 桶的赤字**（改造 3 新增），键为 `<instance>|<class>` |
| `FairShareGranted() map[string]int64` | **各桶的累计派发次数**（改造 3 新增）。这是"ON / OFF 两面请求构成是否一致"最直接的证据 |
| `FairShareClassComposition(instanceID string) map[string]float64` | **某实例上各档的构成占比**（改造 3 新增）。把"构成是否一致"变成一次可直接调用的计算，避免报告脚本各自聚合两套口径 |
| `Strategy() string` | **当前生效的调度策略名**（改造 1 新增）。诊断结论依赖策略——不同策略下 `Cost` 的量纲不同，不返回这个前提会让数字被按错误量纲解释 |
| `Close()` | **释放调度器持有的后台资源**（第 6 项新增）。幂等；未启用队列时是空操作。M12 必须在进程退出路径上调用 |
| `SetAffinityProvider(p AffinityProvider)` | 注入前缀亲和（M9） |
| `SetWeights(w Weights) error` | 热改权重 |
| `Weights() Weights` | 读当前权重 |
| `SetLogDecisions(on bool)` | 决策日志开关，默认开启；关闭时 `Pick` / `PickExcluding` 省略各候选的 `DecisionInputs` 来源证据，保留完整 Contribution、评分/选点/预测标量、保护、拒绝和指标。`Explain` 保持既有完整诊断，不受此开关影响 |

`Pick` 的返回值：

每次 `Pick` / `Explain` 的各候选共用调用开始时已取得的配置快照，避免逐候选重复获取打分配置锁；完整评分分项、选点、保护和指标字段保留。原子准入仍在预留锁内读取实时计数，改为调用 M4 `LiveWorkSnapshot()` 一次读取在途请求、Token 工作量与活跃解码数；不使用早先的实例快照放宽准入。

`routing.log_decisions: false` 经 M12 映射到 `SetLogDecisions(false)` 时，仅 `Pick` 的候选 `DecisionInputs` 为 nil；正常选点与准入回退两条成功路径都跳过该纯诊断链。开关在本次 Pick 起始的配置锁内读取，之后切换不会让同一次决策产生半份证据。默认/true 保留来源证据；Cost 的算术、舍入、Contribution 和全部业务指标均不改变。

| 返回值 | 说明 |
| --- | --- |
| `InstanceView` | 选中的实例快照 |
| `*Decision` | 决策详情，**永远非 nil**（成功时），用于日志与指标 |
| `*Lease` | 准入租约，**调用方必须 `Commit()` 或 `Cancel()`**（见下） |
| `error` | `ErrNoEndpoint` 或 `ErrAllAtCapacity`（见错误码表） |

### 错误码 — 两个错误必须分开

| 错误 | 语义 | 调用方应返回 |
| --- | --- | --- |
| `ErrNoEndpoint` | 所有实例**不健康 / 已熔断 / 模型不在** → 后端坏了 | **502**（网关故障） |
| `ErrAllAtCapacity` | 所有实例只是**忙**（并发达上限） → 系统没坏，是过载 | **503 / 429** + `Retry-After` |

**合并成一个错误的实测后果**：压测中 50 req/s 且缓存关闭时，两个实例各自达到并发上限，网关返回 502「没有可用后端实例」，把一次正常的背压拒绝报成了网关故障。客户端看到 502 会当成硬失败，而实际情况是「等一下再来就能成功」。

这条区分在容量规划上也很关键：502 意味着要修后端，503 意味着要扩容或限流。

### `Lease` — 准入租约（派发预留的生命周期）

```go
type Lease struct { /* 私有字段 */ }

func (l *Lease) InstanceID() string
func (l *Lease) Commit()    // 确认派发：预留转为正式在途
func (l *Lease) Cancel()    // 取消派发：归还预留
func (l *Lease) Committed() bool
```

**契约**：

| 规则 | 说明 |
| --- | --- |
| 必须配对 | `Pick` 成功返回的 `Lease` 必须在同一条路径上 `Commit()` 或 `Cancel()`。**不释放会永久占住一个并发名额**（以及一份 Token 工作量预留） |
| 幂等 | `Commit` 与 `Cancel` 都是幂等的；`Commit` 之后再 `Cancel` **不会再减计数**（`TestLeaseCommitIsIdempotent`、`TestLeaseCommitAvoidsDoubleCounting` 守着） |
| 早期返回 | 提前 return 的路径必须 `Cancel()`（`TestLeaseCancelReleasesOnEarlyReturn` 守着） |
| 目的 | 防突发。没有预留时，两个几乎同时到达的请求会同时看到「并发 = 0」而双双选中同一实例 |
| 持有两份预留 | 租约同时持有**并发名额**与 **Token 工作量**（新增）。两者一起释放。`Lease.RequiredTokens()` 返回后者，供 M11 作为 `inst.BeginWork` 的入参 |

`Release(instanceID)` 是「没有拿到 `Lease` 但需要归还」场景的补救入口（例如调用方在 `Pick` 之后、拿到租约之前就失败了）。正常路径用 `Lease`。它不知道本次预留的 Token 工作量，因此按当前预留的**平均值**释放，而不是整份清零——清零会让仍在途的其它预留的工作量凭空消失，使预算暂时低估、放进来过多请求。

`Pick` 之后的推荐调用顺序（**顺序本身是契约**）：

```go
view, dec, lease, err := sched.Pick(model, body)
if err != nil { return err }
defer lease.Cancel()                 // 任何提前返回都自动释放预留
work := inst.BeginWork(dec.RequiredTokens) // 登记真实 Token 工作量
defer work.Finish()                  // 结束/失败/断开都必须归还
inst.OnRequestStart()
lease.Commit()                       // 预留移交：此后只算一份
```

`OnRequestStart → BeginWork → Commit` 的顺序不可颠倒：两步之间宁可多算一份（保守方向），也不能出现"预留已释放、真实值还没加上"的空窗——那会让同批次的并发决策一起涌进来。

### `Decision` 与 `ScoreBreakdown`

```go
type Decision struct {
    Model    string
    Chosen   string
    Cost     float64
    Strategy string
    Candidates []ScoreBreakdown // 全部候选的打分明细
    Rejected   []Rejected       // 被硬过滤剔除的候选与原因
    ClusterMedianTTFTMS float64 // 本次决策使用的集群中位数
}
```

`Decision.Explain() string` 生成可读说明，写入访问日志。

`ScoreBreakdown` 的每个 `*Norm` 字段都是**归一化后的 0~1**：

| 字段 | 含义 |
| --- | --- |
| `GPUNorm` / `ConcurrencyNorm` / `TTFTNorm` / `QueueNorm` / `ContextNorm` | 归一化因子取值（越高越差） |
| `AffinityNorm` | 归一化亲和度（0~1 的**奖励**） |
| `ContextRatio` | 请求需求 / 实例上限。**区分「容量浪费」与「逼近上限」**——只看 `ContextNorm` 无法区分这两种完全相反的成因 |
| `TPOTNorm` / `DecodeQueueNorm` / `DecodeTokensNorm` / `LongRequestNorm` | decode 负载四项的归一化取值（越高越差）；信号缺失时取 **0.5** |
| `RawTPOTMS` / `RawDecodeQueue` / `RawDecodingTokens` / `RawLongRequest` | 对应的原始值，便于人工核对「这个归一化值是怎么来的」 |
| `TPOTValid` / `DecodeQueueValid` / `DecodeTokensValid` / `LongRequestValid` | 该信号本次是否有效。**与数值同等重要**：false 表示按「不确定」参与打分 |
| `TPOTSource` | TPOT 取值的来源：`instant_token` / `ewma` / `backend` / `cluster` / `none`。`instant_token` 仅用于显式非零 TPOT 权重的 weighted_cost，条件见上；来源不等于纯后端计时 |
| `TPOTTokenFallbackReason` | 显式启用的 weighted_cost Token 来源被拒用的原因；权重零与其他策略为空；不改变原回退分数 |
| `TopFactors(n int) []string` | 取贡献最大的 n 个因子，用于日志摘要 |

`ScoreBreakdown` 在本次改动中新增的字段：

| 字段 | 含义 |
| --- | --- |
| `EffectiveTokensInflight` / `RawTokensInflight` | "实时 Token 工作量 + 未提交预留"与注册中心侧的实时值。与 `EffectiveInflight` / `RawInflight` 同构 |
| `EtaMS` | 预计完成时间（毫秒） |
| `EtaQueueMS` / `EtaPrefillMS` / `EtaDecodeMS` | ETA 的三个分量。分开暴露的理由与 `AffinityRaw` / `AffinityGate` 一样：只看最终值无法区分"积压太多"、"prefill 慢"还是"decode 慢"，三者处置方式不同 |
| `EtaSource` | ETA 主信号的来源：`instant` / `ewma` / `backend` / `cluster` / `none` |
| `EtaImputed` | true 表示该实例的 ETA 无法直接计算，用的是可算候选的中位数 |
| `DecodeCapacity` | 本次用于排队换算的并行度（配置基准或后端校准值） |
| `InstantTPOTMS` / `InstantTPOTValid` | 本次采用的瞬时 TPOT 及其有效位 |
| `OverloadState` | 过载状态（`normal` / `congested` / `overloaded`）。未启用过载门时为空串 |
| `TokenRatio` | Token 工作量相对预算的占比（未配置预算时为 0） |
| `TPOTWorsenStreak` | 最近连续恶化窗口数 |
| `PromptTokens` / `ExpectedOutputTokens` | 本次使用的输入估算与预计输出长度 |
| `CostUnit` | `Cost` 的单位：`cost` / `ms` |
| `OutputClass` | 本次请求的输出长度档位（`short` / `medium` / `long` / `xlong`）。放在**每个候选**上而不是只放一处：按档统计时分母（该档判了多少次）与分子（落到某实例多少次）必须来自同一份记录 |
| `AffinityOverrideFactor` / `AffinityOverrideMode` | **TPOT 过载保护系数**（0~1）与判定模式（`off` / `keep` / `reduce` / `break` / `overload` / `no_signal`）（新增）。未启用时系数**精确等于 1.0**、模式为 `off` |
| `RawDecodePressure` / `DecodePressureValid` | 本实例的 decode 压力（毫秒）= `effective_tokens_inflight × TPOT`，以及它是否算得出来（新增） |
| `ClusterMedianDecodePressure` / `DecodePressureRatio` | 本次判定使用的集群中位数与压力比值（新增）。中位数为 0 而本实例有压力时比值取 `1e9`（一个明确的"远超基准"值，不用 `Inf`——它会让诊断接口的 JSON 编码失败） |
| `CapacityWork` / `CapacityWorkRunning` / `CapacityWorkWaiting` / `CapacityWorkTokens` | **容量感知评分的 work 及其三个分量**（改造 1 新增）。只看最终分数无法区分"它上面活多"（削峰）与"它消化得慢"（换实例） |
| `CapacityTokensPerSec` / `CapacitySource` / `CapacityStale` | **本次采用的实时吞吐（Token/秒）、它的来源与是否已陈旧**（改造 1 新增）。来源取值 `fresh` / `last` / `cluster` / `min`；`last` 表示本次没有新样本、沿用了上一次有效值（这是刻意的设计） |
| `WaitingRequestsSource` | **等待数取自后端自报还是网关侧推算**（`backend` / `gateway`）（改造 1 新增） |
| `KVPressurePenalty` / `KVPressureRatio` / `KVPressureValid` | **KV 压力的软惩罚系数（≥1）、相对硬阈值的比值与有效位**（改造 1 新增）。无信号时系数**精确等于 1.0** |

`Decision` 新增的字段：

| 字段 | 含义 |
| --- | --- |
| `PromptTokens` | 本次请求的输入 Token 估算（M6 口径） |
| `ExpectedOutputTokens` | 预计输出长度（`max_tokens` 或配置默认值） |
| `RequiredTokens` | **工作量交接值**：M7 按它做 Token 预算预占，M11 按同一个值调 `inst.BeginWork`。两边用同一个数，交接才不会出现"预占了 1200、实际登记 1000"这类偏移 |
| `CostUnit` | `Cost` 的单位 |
| `OutputClass` | 本次请求的输出长度档位（`short` / `medium` / `long` / `xlong`）。**分池关闭时也会填**：档位分类不依赖分池开关，两轮实验的按档统计因此可比 |
| `OutputPoolBudget` | 本次生效的 Token 工作量预算（按档覆盖后的值）。0 = 没有 Token 预算约束（过载门与超长档配额都未启用） |
| `FallbackBypassedGates` / `FallbackGatedInstances` | **本次是否由回退策略绕过准入门派发**、以及被准入门剔除的实例数（改造 2 新增）。没有前者，"超预算的派发"在决策日志里与正常派发无法区分 |
| `FairShareRedirected` / `FairShareFrom` / `FairShareBucket` / `FairShareDeficit` | **DRR 是否改写了评分首选、被改掉的原首选、本次所属的桶与判定前的赤字**（改造 3 新增） |

`Decision.Candidates` 与 `Decision.Rejected` 是**决策日志可解释性的核心证据**，也是消融实验（逐个关闭特征看收益变化）的数据基础。**不要为了省内存删掉它们**。

`Rejected.Reason` 取以下 `FilterReason` 常量：

| 常量 | 值 |
| --- | --- |
| `ReasonNotHealthy` | `节点不健康` |
| `ReasonBreakerOpen` | `熔断已打开` |
| `ReasonContextFull` | `上下文容量不足` |
| `ReasonConcurrency` | `已达并发上限` |
| `ReasonModelMissing` | `模型不在该实例上` |
| `ReasonCongested` | `实例拥塞（仅接短请求）` |
| `ReasonOverloaded` | `实例过载` |
| `ReasonOutputPoolExcluded` | `不在超长档实例池` |
| `ReasonXLongQuota` | `超长档 Token 配额已满` |
| `ReasonTokenRate` | `实例 Token 速率已达上限` |
| `ReasonQueueGate` | `实例等待队列已达上限` |
| `ReasonCapacityGate` | `实例准入容量预算已满` |
| `ReasonKVPressure` | `KV 压力已达临界值` |

这些字符串会作为 M2 的 `backend_rejected_total` 的 `reason` 标签值，**改动既有值等于打断时序数据**。最后三个（`ReasonQueueGate` / `ReasonCapacityGate` / `ReasonKVPressure`）是本次**新增**的取值：上表其余九个字符串与含义一字未改，只是标签的取值集合多出三项。

新增 `ReasonQueueGate` 与 `ReasonCapacityGate` 而**不合并成一个「准入被拒」**：等待队列长说明"该换一个后端或削峰"（流量整形问题），容量预算满说明"该扩容"（容量问题）。合并成一个值之后，指标上再也无法回答"这一轮到底该做哪件事"。两者与 `ReasonConcurrency` 的区别是观察点不同——后者数**所有在途请求**，前者分别数"还没开始解码的那部分"与"解码槽位 / Token 预算"。

新增 `ReasonKVPressure` 而不复用 `ReasonOverloaded`：后者是四级状态机的综合判定（Token 预算、TPOT 相对中位数、decode 队列、KV 四个条件任一满足），前者只看 KV 这一个物理量，两者可以各自独立触发。

### `Rejected` 的阶段与准入门归因（改造 2 新增）

```go
type RejectStage string
const (
    RejectStageFilter  RejectStage = "filter"   // 硬过滤（含分池、过载门、准入门）
    RejectStageReserve RejectStage = "reserve"  // 原子预留（并发 / Token 预算 / 速率 / 准入预算）

type Rejected struct {
    InstanceID string
    Reason     FilterReason
    Detail     string
    Stage      RejectStage  // 新增
    Gate       string       // 新增："queue" / "capacity"
    Dimension  string       // 新增："waiting_requests" / "inflight_tokens" / "decode_streams"
}
func (r Rejected) StageOrDefault() RejectStage  // 零值按 filter 处理
```

**为什么需要 `Stage`**：硬过滤的剔除与原子预留的失败在调用方看来都只是"这个候选没被选中"，而两者的处置完全不同——前者是"这个实例现在不该接"，后者是"它刚刚在你眼皮底下被别人抢走了名额"。不分开，M2 就只能把两者混进同一个指标。

**`Stage` 的零值必须等价于 `filter`**：既有构造点不写它时语义不变，这是"新增字段"而不是"改变既有语义"的实现保证（`TestRejectedStageDefaultsToFilter` 守着）。

**为什么需要 `Gate` / `Dimension`**：M2 的 `admission_gate_total{instance,gate,dimension}` 需要它们。让调用方从 `Detail` 中文串里反推门名是"用字符串当接口"，必然漂移。

新增 `ReasonCongested` 而不是复用 `ReasonOverloaded`：两者的处置方式不同——拥塞意味着"换一个短请求还能进"，过载意味着"谁都别进"。都记成同一个值会让"该削峰还是该扩容"无法从指标上回答。

新增 `ReasonOutputPoolExcluded` 而不是复用 `ReasonNotHealthy`：前者是**拓扑/策略约束**（实例是好的，只是不该接这类请求），后者是实例确实有问题。合并成一个值会让"该扩池还是该修实例"无法从指标上回答。`ReasonXLongQuota` 与 `ReasonOverloaded` 同理分开：后者看实例整体负载，前者只看超长档自己的工作占用了多少，两者可以各自独立触发。

新增 `ReasonTokenRate`（第 6 项）而不是复用 `ReasonConcurrency`：后者数**请求数**，前者数 **Token 工作量**——一条 1024 Token 的请求与一条 32 Token 的请求对 decode 的占用差一个数量级，只按请求数限速挡不住它们。它也不复用 `ReasonXLongQuota`：配额是"这个实例上允许压多少工作量"（容量约束），速率是"允许以多快的速度往里压"（流量整形），合并会让"该扩容还是该削峰"无法回答。

### 可注入的扩展点

```go
// 上下文长度估算（M6 实现）
type Estimator interface {
    EstimateContextTokens(model string, body []byte) int
}

// 前缀亲和度（M9 实现，经 M11 的适配器注入）
type AffinityProvider interface {
    Affinity(model, instanceID string, body []byte) float64 // 返回 0~1
}
```

**亲和必须经过负载门控**：亲和奖励会被一个 0~1 的负载系数缩放——实例越接近饱和，亲和权重越低。理由是「亲和能省 prefill，但把一个请求送到快饱和的节点上会拖慢所有人」。未注入亲和提供者时（`nil`）打分视为无亲和，行为安全。

### 后端能力适配层（`capability.go` / `capability_adapters.go` / `capability_timings.go`，2026-09-27 新增）

**这一段只说一件事**：后端**没有**某个量与那个量**恰好是 0**，是两件完全不同的事。把它们压成同一个 `float64`，admission 与排序都会把 0 读成「负载极低」，于是流量被灌进一个我们其实一无所知的实例。

本机实测正好覆盖这条边界：

| 后端 | 实例级 KV 量 | 说明 |
| --- | --- | --- |
| M13 Mock（`:9001/9002`） | **有** | `vllm:kv_cache_usage_perc` 真实存在，未跑请求时**就是 `0.0000`**（真零） |
| llama.cpp `:9101`（实测 b11201） | **没有** | `/props` 无 KV 句柄、无块表；`/metrics` 的 15 个系列里**零个 KV 量** ⇒ 必须是 `unavailable`，绝不能是 0 |

#### 12 个通用能力信号

`SignalID` 的取值集合冻结如下（顺序即 `AllSignalIDs`）。`Kind` 列说明该怎么消费：`gauge` 可直接比较；`counter` 是**累计值**，只能取增量；`derived` 是由已发布字段按写明的公式算出来的。

| SignalID | 单位 | Kind | 方向 | 本机实测的可达性 |
| --- | --- | --- | --- | --- |
| `prefill_rate` | token/s | derived | 越大越好 | llama.cpp ✅（`Δprompt_tokens_total/Δprompt_seconds_total`）；Mock ❌（不发布任何 prefill 计数） |
| `decode_rate` | token/s | derived | 越大越好 | Mock ✅（`1000/tpot_effective_ms`，**与 `pure_tpot` 同源，非独立信息**）；llama.cpp ✅（`Δtokens_predicted_total/Δtokens_predicted_seconds_total`） |
| `pure_tpot` | ms/token | derived | 越大越差 | Mock ✅（`/admin/status.tpot_effective_ms` 直接读数）；llama.cpp ✅（`Δ秒数/Δtoken×1000`，分母同为 `n−1`） |
| `kv_pressure` | 0~1 | gauge | 越大越差 | Mock ✅ **真零**；llama.cpp ❌ unavailable |
| `kv_bytes` | byte | gauge | 越大越差 | 两者均 ❌（Mock 只发布 `kv_pool_tokens`＝**token 数**，每 token 字节数未发布 ⇒ 不得换算） |
| `kv_blocks` | block | gauge | 越大越差 | 两者均 ❌（本机无任何块表；`kv_tokens_per_req` 是标量不是块表） |
| `prefix_hit_tokens` | token | **counter** | 越大越好 | Mock ✅ `vllm:prefix_cache_hits_total`（真零）；llama.cpp ✅ `llamacpp:prompt_tokens_cached_total`（实测 1.019e6）；**逐请求**口径见下 |
| `active_decode_streams` | stream | gauge | 越大越差 | Mock ✅ `vllm:num_requests_running`；llama.cpp ✅ `llamacpp:requests_processing`（`n_busy_slots_per_decode` 是**批宽均值**不是流数） |
| `inflight_prompt_tokens` | token | gauge | 越大越差 | 两者均 ❌（llama.cpp 的 `prompt_tokens_total` 是**已完成**请求的累计值） |
| `inflight_output_tokens` | token | gauge | 越大越差 | Mock ✅ `vllm:num_decoding_tokens`；llama.cpp ❌ |
| `waiting_requests` | request | gauge | 越大越差 | Mock ✅ `vllm:num_requests_waiting`（真零）；llama.cpp ✅ `llamacpp:requests_deferred` |
| `expert_pressure` | 0~1 | gauge | 越大越差 | **可选信号**，两者均 ❌（本机三种后端都非 MoE、无专家维度指标） |

#### 「缺席 ≠ 0」怎么被强制执行

不是靠评审，是靠**类型**：

1. `SignalState` 的**零值是 `SignalUnavailable`**：`var sv SignalValue` 就是「没有」，任何忘记初始化的路径都不会意外得到「有信号」。`CapabilitySet` 的零值同理（map 未命中 ⇒ 零值 ⇒ unavailable），nil 接收者也一样。
2. `SignalValue` 的字段**全部不导出**，且**没有任何访问器返回裸 `float64`**：`Float()` 返回 `(float64, bool)`。Go 不允许把多值调用写进表达式，因此 `if sv.Float() < 0.9` **编译不过**——「必须判有效位」由编译器强制。
3. `SignalValue` 是结构体 ⇒ `<` / `>` 对它不成立，不可能被拿去和 0 比较。
4. 需要默认值的调用点必须显式写 `FloatOr(def)`；生产代码里**禁止 `FloatOr(0)`**（`TestNoBareFloatOrZeroInProduction` 扫描 `internal/routing` 的生产源码，剥离注释后逐文件检查）；`SignalValue{...}` 字面量也只允许出现在 `capability.go`（`TestSignalValueCompositeLiteralOnlyInCapabilityFile`）。

**实测的真零与缺席在同一份读数里共存**（llama.cpp `:9101` 的同一轮采集）：`waiting_requests = 0` 是 `available`（`requests_deferred` 确实报了 0），而 `kv_pressure` 是 `unavailable`（15 个系列里根本没有这个量）。两者数值都是 0，状态位不同——这就是本层存在的理由。

#### 后端适配器缝（新增一种引擎不用改决策代码）

```go
type CapabilityAdapter interface {
    Kind() BackendKind
    Profile() CapabilityProfile   // 这种引擎**结构上**能提供哪些信号（静态声明）
    RateSpecs() []RateSpec        // 必须由累计计数器取增量才能得到的信号
    Adapt(instID string, raw RawBackendReport) (*CapabilitySet, error)
}
```

- `Profile()` 是**声明**，与本次读数无关：`llama.cpp` 的声明里**没有** `kv_pressure` / `kv_bytes` / `kv_blocks` / `expert_pressure` / 两个在途 token 信号 ⇒ 「这台引擎上永远没有」与「这次没采到」在报告里可区分。
- `Adapt` 是**纯函数**：不发网络请求、不写全局状态、不持有跨轮基线。累计计数器的增量由调用方持有的 `RateDeriver` 算好后经 `RawBackendReport.Rates` 传进来。**M7 不发起任何采集**（M5 已有 `MetricsAdapter` 这条含超时/体积上限/标签过滤/失败降级的采集缝，在 M7 里再写一条就是复制逻辑）。
- 新增引擎 = 写一个 `Adapt` + 一次 `RegisterCapabilityAdapter` + 在本表登记字段名。**已登记 5 种**：`mock`（实测）、`llamacpp`（实测）、`vllm` / `sglang` / `deepseek`（**只有声明，本轮无真端点，`Verified=false`；`Adapt` 明确返回 `ErrCapabilityAdapterNotImplemented`**——返回空能力集会让「这个引擎还没接」与「这个引擎什么信号都没有」看起来一模一样）。

#### 注入点与「不注入 ⇒ 逐位不变」

| 接口 | 语义 |
| --- | --- |
| `SetCapabilityProvider(CapabilityProvider)` | 注入能力信号提供者（与 `SetKneeSource` / `SetAffinityProvider` 同一个模式）。**未注入时本层完全不参与任何决策。** |
| `CapabilitiesFor(registry.InstanceView) *CapabilitySet` | 某实例本次生效的能力集：注入的提供者优先，否则回落到 `ProjectRegistrySignals`。只读，可被诊断接口安全调用。 |
| `ProjectRegistrySignals(instID string, sig registry.Signals) *CapabilitySet` | 把 M4 **已经发布**的 `Signals` 投影成能力集（只做改名与单位标注，不推导、不插值）。M4 无效位的字段一律 `unavailable`；KV 字节 / KV 块表 / 在途 prompt token / 专家压力在 M4 里**结构上没有口径**。 |
| `NewCapabilityCollector(CapabilityAdapter) *CapabilityCollector` | 把适配器与它的速率基线绑在一起，供组合根按采集周期调用 `Collect`。 |
| `CapabilityAdapterFor(BackendKind)` / `RegisteredCapabilityAdapters()` | 适配器查找与诊断。 |

**唯一进入决策路径的一点**：`Scheduler.kvUsageFor` 是 KV Cache 使用率的**唯一解析点**，`kvPressureVerdict`（硬过滤）与 `kvPressurePenalty`（软惩罚）都改成走它。契约顺序不可反：

```text
注入的提供者给出 available      → 用它
注入的提供者给出 unavailable/invalid → **跳过判定**，不回落到 M4
未注入提供者                    → 逐字返回 M4 的 KVCacheUsage / KVCacheUsageVal
```

第二条是关键：提供者一旦接管就必须能表达「现在没有 KV 信号」。若此时回落 M4，就会出现「提供者说没有、M4 里却还留着上一次的旧值」这种两个来源打架的状态。

**「0 不得作为低负载进入准入」的实测形态**：KV 门带迟滞（进入 0.90 / 恢复 0.80）。缺席时判定**整条跳过**（既有契约：既不当成满足，也不当成 0），因此缺席本身不会让实例被挡住；但**缺席不得污染迟滞状态**。若把缺席读成 0，`0 < 0.80` 会立刻解除抑制，于是下一轮回落到迟滞带内的读数（0.85）就再也挡不住了。`TestAbsentKVSignalDoesNotClearHysteresisAsZeroLoad` 用四段读数把这个差异逼出来（`TestNaiveFloatOrZeroWouldHaveBrokenHysteresis` 是它的可执行反证）。

**向后兼容（需求：全信号缺席时行为逐位不变）**：未注入提供者时，`kvUsageFor` 返回的**就是**改动前那个表达式，因此 `weighted_cost` 面与 `capacity_aware` 面的成本分、候选次序、选点全部逐位一致。`TestAllSignalsAbsentKeepsDecisionsBitIdentical` 把两次**真正跑出来的**决策压成逐位指纹（`math.Float64bits`，不是浮点格式化）后比较：A 面不注入提供者，B 面注入一个「12 个信号全 `unavailable`」的提供者，覆盖 short / long / xlong / 默认四种档位，并对 `Explain` 也做同样的比较。`TestCapabilityProviderMatchingM4KeepsDecisionsBitIdentical` 是加强版：提供者报出**与 M4 相同**的 KV 值时，决策同样逐位不变。

#### 逐请求计时口径（`capability_timings.go`）

后端**响应体**里自报的计时与命中量是另一条链路，**必须与 `/metrics` 的进程级累计量分列**。实测（llama.cpp `:9101`，真实请求原文）：

```json
"usage":   {"prompt_tokens":27,"prompt_tokens_details":{"cached_tokens":5}}
"timings": {"cache_n":5,"prompt_n":22,"prompt_ms":58.809,"prompt_per_token_ms":2.6731363636363636,
            "predicted_n":3,"predicted_ms":69.267,"predicted_per_token_ms":34.6335,"predicted_per_second":28.87}
```

三条可直接复核的事实：`cache_n` 与 `usage.prompt_tokens_details.cached_tokens` **同值**且 `27−5=22=prompt_n` 自洽；`predicted_per_token_ms = predicted_ms/(predicted_n−1)`（`69.267/2 = 34.6335` ✔，**与本项目 `tpot_pure_ms` 的分母口径一致**）；`saved_prefill_ms = cache_n × 单价`。

| 接口 | 语义 |
| --- | --- |
| `ParsePerRequestTimings(body []byte) (PerRequestTimings, error)` | 解析**一个 chunk** 的 JSON（`timings` 块或 `usage.prompt_tokens_details`）。每个字段都带 `*Ok` 伴随位；两个块都没有时返回 error（「成功解析出零个字段」与「解析失败」必须一致）。 |
| `PerRequestTimings.Signals(at) / CapabilitySet(instID, at)` | 翻译成能力信号：`prefix_hit_tokens` 取**逐请求真值**（`cache_n`，优于进程级累计量的差），`pure_tpot` 取 `predicted_per_token_ms`。其余八个 `unavailable` 并在 note 里写明「响应体不携带该量」。 |
| `PerRequestTimings.SavedPrefillMS(TimingPolicy) (float64, bool)` | 逐请求省下的 prefill 时间。⚠️ 它是**反事实量**（按「这些 token 若真要 prefill 会花多久」计价），不是墙钟差。 |
| `PerRequestTimings.PromptMSPerTokenWith(TimingPolicy) (float64, bool)` | prefill 单价。取值顺序：逐请求单价（要求 `prompt_n ≥ 下限`）→ 聚合边际单价（要求有样本）→ **不可估计**。 |
| `PerRequestTimings.UnitRateUnavailableReason(TimingPolicy) string` | 「单价为什么不可估计」的可读原因，供 `?explain=` 与诊断。 |
| `TimingPolicy` / `DefaultTimingPolicy()` | `MinPromptTokensForUnitRate`（默认 16）+ 可选的 `AggregateUnitMS` / `AggregateSamples`。 |
| `PureTPOTCrossCheck(backendMS, gatewayMS, tol) (ratio, consistent, known)` | 后端自报纯 TPOT 与网关侧 `DecodeObservation` 的一致性核对。**它不是第二个真相来源**：`DecodeObservation` 仍是唯一权威，这里只报告偏差（任一侧非正 ⇒ `known=false`，不得当成「一致」）。 |

**`prompt_n` 下限为什么必须存在（真实缺陷，已修）**：`prompt_n = 1` 时 `prompt_per_token_ms` **不是**边际单价，而是**每请求固定开销除以 1**。实测冻结轨迹首条（`kind=repeat tier=short`）：`cache_n=1889`、`prompt_n=1`、`prompt_ms=30.048` ⇒ `1889 × 30.048 = 56,761 ms` 的「省下的 prefill」，而该请求整个 wall time 只有 251 ms。该轨迹只有 4 个 ~1890-token 的 system 提示词被前缀缓存常驻（实测命中率 99.95%），因此 **`prompt_n=1` 是常态而不是边角**，而这个数是要与毫秒级的 `extra_decode_pressure_ms` 相减的 ⇒ **量纲错误，会把 `prefix_benefit` 整条判据支配**。处置与「缺失绝不返回 0」同源：**单价不可估计时正确的产出是「没有这个量」**，不是「一个算出来的数」。`TestSavedPrefillRefusesUnestimableUnitRate` 是负向用例（没有它，这个缺陷会以「测试全绿」的形式回来）。

#### 待办（需要别的模块，未自行处理）

1. **`TimingPolicy.MinPromptTokensForUnitRate` 与 `AggregateUnitMS` 没有 M0 配置键**：`MinPromptTokensForUnitRate` 的 M0 键 `routing.timing.min_prompt_tokens_for_unit_rate` **已提供且已由 M12 装配**（2026-09-27）；**`AggregateUnitMS` / `AggregateSamples` 仍无 M0 键、也未被 M12 装配**。
   **⚠️ 优先级：低——而且补上它在当前负载上仍然是空的**（M11 于 2026-09-27 登记，按铁律 4 只登记不改本模块代码）：
   - **触发条件**：换到 **prefill 未命中的负载**、或需要对真机 prefill 定价时才需要它。**不满足这两条就不要加键**。
   - **为什么注定为空**：`AggregateUnitMS` 只在存在 `prompt_n ≥ 下限` 的样本时可用，而"前缀缓存已热"的负载（实测 llama.cpp `127.0.0.1:9101`，命中率 ~99.95%）**稳态下每个请求都是 `prompt_n=1`** ⇒ 无论逐请求还是聚合路径都取不到边际单价。**为一个注定为空的量新增配置键与装配线属于"只增加字段"**，不是解决问题。
   - **量纲理由（比"取不到值"重要）**：`saved_prefill_ms = cache_n × prompt_ms / prompt_n`，`prompt_n → 1` 时 `prompt_ms` 几乎全是每请求固定开销，该乘式失去意义——实测 `1889 × 30.048 = 56,761 ms` 的"省下的 prefill"，而该请求整体 wall time 只有 251 ms、诚实值 ≈ `prompt_ms`（23–30 ms），放大约**三个数量级**。因此 **`MinPromptTokensForUnitRate` 不是保守取值而是唯一正确取值**；宁可让读数缺席，也不得让放大三个数量级的数去撤销打破。
   - **现状（已声明，不是待办）**：`prefix_saving_ms` / `prefix_saving_ratio_valid` 在该负载上恒为 `unavailable` ⇒ **收益闸无法软化打破**，打破行为只由 `affinity_override.*` 决定；**任何"亲和收益"结论都不得引用 `prefix_saving_ms`**。M11 侧已接线（`Scheduler.ObservePrefixHit` 由流式收尾调用，逐请求给出具名原因），证据见 `docs/interfaces/api.md` 的「前缀命中收益」小节与 `tools/l3/_b14/FIXES-M11.md` §8.3。
2. **`CapabilityProvider` 的生产实现尚不存在**：M7 只定义缝。谁来抓 `/admin/status`、`/props` 并把结果推给 M7，需要在组合根（M12）决定；`mock` 与 `llamacpp` 的翻译实现已在 `capability_adapters.go` 就位，可直接用。
3. **`PerRequestTimings` 在生产路径上尚无调用点** → ✅ **已于 2026-09-27 由 M11 落地**：流式收尾把**最后一个 chunk** 的 JSON 交给 `ParsePerRequestTimings`（每请求恰好一次），并同时喂两处——末 Token 锚点（`predicted_n`）与 `Scheduler.ObservePrefixHit`（前缀命中单价）。M11 另把这一口的返回值写进访问日志（`prefix_unit_valid` / `prefix_unit_ms` / `prefix_unit_reason`），因此"有没有喂进一个可用样本"在日志面上可判读。
4. **`llamacpp:n_tokens_max` 不得当「上下文压力」用**：它是**累计高水位**（Counter），一个实例跑过一条长请求后就永久停在高位。本层不为它提供映射，只在 `ContextHighWaterNote` 留下口径说明。
5. **`max_decode_streams` 的配置值若高于后端的 `total_slots`，对真实后端从未生效**：实测 9101 的 `/props.total_slots = 4`（**随模型变化**，0.5B 时实测为 16），而配置里的 `max_decode_streams: 6/12` 都高于 4。这属于 M0/M12 的配置面，不是本适配层的问题，但报告里应记一句，避免读者以为它在起作用。


### 轮询基线（`selector.go`）

| 接口 | 语义 |
| --- | --- |
| `NewWeightedRoundRobin() Selector` | 创建 Nginx smooth WRR 选择器 |
| `Selector` 接口 | `Pick(model string, candidates []Candidate) (Candidate, string, error)` |
| `CandidatesFrom(m *config.ModelConfig) []Candidate` | 从配置转换候选，**按 ID 排序** |

`CandidatesFrom` 排序的意义：保证同一份配置下选择序列**可复现**，便于压测对照与问题复现。

轮询基线**不读任何负载信号**，因此前缀亲和与负载门控在 `round_robin` 下无处生效——这是刻意的（对照基线必须「笨」）。

### 剩余 Token 工作量与预计完成时间调度（`strategy: estimated_completion`）

**问题**：加权评分把"长输出请求该避开谁"压缩进一个权重里，而权重要靠反复试才能调对——实测把 `tpot` 权重从 0.20 提到 0.30 反而让均值恶化。根因是 EWMA TPOT **主要在请求结束后才更新**，对 256 Token 的长请求反应太慢。

**做法**：用一个新的调度模式把"实例还剩多少 Token 要做"直接换算成时间，取最短者。

```text
预计排队时间 = tokens_inflight × EWMA_TPOT / decode_capacity
预计请求耗时 = 预计排队时间
             + prompt_tokens × EWMA_prefill
             + expected_output_tokens × EWMA_TPOT
```

三项的物理含义各不相同，缺一不可：

| 项 | 含义 | 为什么不能省 |
| --- | --- | --- |
| 排队项 | 该实例上还剩多少 Token 要做 | 长请求最该避开的量 |
| prefill 项 | 这一次的输入有多长 | TTFT 主要由它决定 |
| decode 项 | 这一次要生成多长 | 不乘以长度的话，16 Token 的回答与 1024 Token 的回答会得到相同判断，而它们本该差 60 倍 |

**两个新参数的来源（不得硬编码）**：

| 参数 | 来源 | 缺失时的行为 |
| --- | --- | --- |
| `decode_capacity` | ① 配置基准 `routing.estimate.decode_capacity`（默认 4）；② 后端自报吞吐有效时用 `BackendDecodeTokensPS × EWMA_TPOT / 1000` 校准（无量纲并行度），**取两者较大者** | 用配置基准；配置为 0 时用 `DefaultDecodeCapacity` |
| `EWMA_prefill`（毫秒/输入 Token） | 网关请求路径：`M11 用 TTFT / prompt_tokens` 调 `Instance.OnPrefillSample` 得到 EWMA | 回退**集群中位数**（`freshMedianPrefill`）；集群也没有时为无效 |

取值较大者的理由：配置基准表达的是"这个实例至少能并行这么多"，校准值是对它的修正而不是否定；取较小者会让一次瞬时吞吐抖动把排队时间放大，调度跟着抖。

**EWMA_TPOT 的回退顺序**（在既有四级之前新增一档"瞬时"）：

| 来源（`EtaSource`） | 条件 | 说明 |
| --- | --- | --- |
| `instant` | `Signals.InstantTPOTSamples > 0` 且未陈旧 | **流式进行中**观测的瞬时 TPOT。回答"现在发给它大概多久"，因此优先 |
| `ewma` | `Signals.EWMATPOTSamples > 0` | 请求结束后观测的 EWMA TPOT |
| `backend` | `Signals.BackendTPOTMSVal` | 后端 `/metrics` 的区间 TPOT |
| `cluster` | 集群存在新鲜 TPOT 样本 | 用中位数给一个合理起点 |
| `none` | 以上都不成立 | ETA **无效**，见下 |

**信号缺失语义**：`tpot` 或 `prefill` 任何一项无来源时，该实例的 ETA 标记为无效（`EtaSource = "none"`），由调用方用**可算候选的中位数**回填（`EtaImputed = true`），**绝不当成 0**——当成 0 等于"瞬间完成"，会把全部长请求吸过去。

若**一个候选都算不出 ETA**（例如网关刚启动、集群里连一个 TPOT 样本都没有），本次决策**退回加权成本评分**（`Decision.CostUnit = "cost"`）。这不是偷懒：把全部 ETA 回填成同一个数会让比较退化成纯随机，而随机选点在一个没有任何信号的集群里并不比加权评分更好，却会让"ETA 模式下到底按什么选"变得无法解释。

**`expected_output_tokens`（保守输出估计）**：

| 情形 | 取值 |
| --- | --- |
| 请求里有 `max_tokens`（或 `max_completion_tokens`，后者优先） | 用它 |
| 未指定 / 0 / 负数 | `DefaultOutputTokens`（默认 256） |
| 请求体超过 `MaxTokensScanBytes` | `DefaultOutputTokens`（不为一个大请求体做完整 JSON 解析，那会给网关自身叠加毫秒级开销） |
| JSON 畸形 | `DefaultOutputTokens` |

**`Decision.Cost` 与 `CostUnit`**：预计完成时间模式下 `Cost` 的单位是**毫秒**（`CostUnit = "ms"`），加权成本模式下是归一化成本分（`CostUnit = "cost"`）。`route_cost` 直方图与决策日志都直接读 `Cost`，因此单位必须显式携带。

**Tie-break**：两种模式共用 `TieEpsilon`，但含义不同——成本模式按绝对差，ETA 模式按**相对比例**（`TieEpsilon × 最优 ETA`）。同一个 0.02 在毫秒量纲上是 0.02ms，任何两次观测的差异都会超过它，等于把打散关掉。

**tie 路径与主路径必须同准则（契约）**：tie 打散的排序键只有 `Cost` 一个，与主路径 `sort` 用的是同一个字段——加权成本模式下它是归一化成本分，预计完成时间模式下它是毫秒 ETA。窗口内候选的抽签权重为 `epsilon − (Cost − bestCost) + 1e-9`，即**成本/ETA 越接近最优权重越大**，不引入第二个准则。按档权重（`output_pools`）与前缀亲和项**已经在打分阶段折进 `Cost`**，因此 **tie 路径不得再把 `Weights` 用一次**：那等于同一次决策里混用两套准则（主路径按 ETA、tie 路径按按档权重），会把一部分本会选到更优实例的请求拉偏。实现上由 `pickRandomAmongTies(scored, bestCost, epsilon)` 的**签名本身**保证——它不接受 `Weights`。

**策略名**（`Decision.Strategy`）：`lowest_cost` / `tie_break_weighted_random`（加权成本模式），`lowest_eta` / `eta_tie_break_weighted_random`（预计完成时间模式）。

### 三级过载门（正常 / 拥塞 / 过载）

**问题**：加权评分只能"少选"一个实例，不能"禁止选"它——只要它的成本分仍是全场最低，流量终究会灌进去。

**三级状态与语义**（`OverloadState`，`StateCode()` 给出 0/1/2 供指标使用）：

| 状态 | 值 | 语义 |
| --- | --- | --- |
| `OverloadNormal` | 0 | 正常参与路由 |
| `OverloadCongested` | 1 | **只接短请求**：预计输出 > `CongestedMaxOutputTokens` 的一律剔除 |
| `OverloadOverloaded` | 2 | **暂时不接收新的生成请求**：一律剔除 |

**判定口径（最终口径，以本节为准）**：

| 级别 | 进入条件（任一满足） | 恢复条件（**全部**满足才离开） |
| --- | --- | --- |
| 过载 | ① `tokens_inflight ≥ 预算 × EnterRatio`（默认 0.80）② `decode 队列深度 ≥ DecodeQueueThreshold`（后端信号有效时）③ 瞬时 TPOT `≥ 集群中位数 × TPOTMedianRatio`（默认 1.5）④ `KV Cache 使用率 ≥ KVCacheThreshold`（默认 0.90，后端信号有效时） | ① `ratio < ExitRatio`（默认 0.60）② 队列 `< 阈值 × ExitRatio` ③ TPOT `< 中位数 × TPOTMedianExitRatio`（默认 1.2）④ KV `< KVCacheExitRatio`（默认 0.70） |
| 拥塞 | ① `tokens_inflight ≥ 预算 × CongestEnterRatio`（默认 0.50）② 最近 `TPOTWorsenWindows`（默认 3）个进度窗口的 TPOT **全部** `≥ 中位数 × TPOTMedianRatio` | ① `ratio < CongestExitRatio`（默认 0.35）② 连续恶化窗口不再成立 |

**状态机的推进顺序（不能反）**：

```text
normal     → 满足过载条件 ⇒ overloaded；否则满足拥塞条件 ⇒ congested
congested  → 满足过载条件 ⇒ overloaded；全部拥塞条件回落 ⇒ normal
overloaded → 全部过载条件回落 ⇒ congested（**不能一步回 normal**）
```

过载态**不能一步回到 normal**：少这一步，一个刚出过载的实例会在下一批请求里立刻被灌满然后再次过载，形成周期性的"过载↔正常"翻转，比一直过载更难排查。

**缺失的信号一律跳过判定**，既不当成"满足"也不当成 0：本机 Mock 不暴露 decode 队列与 KV Cache，把它们当成 0 会让过载门永不触发，当成"满足"会让它恒为过载。两种都不对。

**Token 预算的原子性**：预算检查不仅在硬过滤里做"读"，还必须与并发名额一起在 `tryReserve` 里**原子预留**。否则一批几乎同时到达的长请求会同时读到"预算还剩一点"而一起涌入，把工作量撑到预算之上——这正是"并发请求同时看到实例空闲后一起涌入"在 Token 维度上的形态。

**剔除原因与错误码**：过载/拥塞都会导致**硬过滤剔除**，因此全部实例都被剔除时的错误码取决于 `allAtCapacity` 的判定——它已扩展为把 `ReasonOverloaded` 与 `ReasonCongested` 同样视为"忙"。也就是说过载返回 **503（可重试）**，不是 502（故障）。

**默认关闭**：`OverloadConfig.Enabled` 默认 `false`。开启它会改变路由行为，因此必须显式配置。

### 长短请求分池（`OutputPools`）

**问题**：32 Token 与 1024 Token 的请求，瓶颈根本不在同一个阶段。

| 档位 | 预计输出长度 | 调度重点 |
| --- | --- | --- |
| `short` | `< 128` | TTFT、队列长度 |
| `medium` | `128 ~ 255` | TTFT 与 TPOT 平衡 |
| `long` | `256 ~ 1023` | TPOT、剩余 Token、decode 容量 |
| `xlong` | `≥ 1024` | 独立实例池或严格 Token 配额 |

在 8ms/Token 的实例上，1024 Token 要 8.2 秒、32 Token 只要 0.26 秒。把两者交给同一套权重，等于假设"输出长度对选点不重要"——同一个决策对前者可能是灾难、对后者无感。

**档位口径与 M14 的 `loadgen -length-mix` 档位表逐值对齐**：M14 内置档位上限为 96/192/384/1024，分别落在 `short`/`medium`/`long`/`xlong`。两边同名同义，因此按档统计（各档路由分布、各档 TTFT/TPOT）不需要任何映射表——映射表本身就会漂移。

**预计输出长度的口径**：复用既有的 `parseExpectedOutputTokens`（`max_tokens` 优先、`max_completion_tokens` 其次、缺失或畸形时用 `DefaultOutputTokens`、请求体超过 `MaxTokensScanBytes` 时不解析）。**无法准确预测时用 `max_tokens` 作为保守估计**，方向偏大是安全方向：它保证长请求不会被误判成短请求；反过来会让一条 1024 Token 的请求以"短请求"的身份进入短档池，把那个池的 TTFT 一起拖垮。后续按模型、接口与历史完成长度修正时，只需改这一处的输入，档位分类本身不动。

**档位分类是纯函数**：`OutputPoolConfig.Classify(expectedOutput) OutputClass` 只读一个整数，无状态、无副作用。**分池关闭时它照样算**，结果记进 `Decision.OutputClass` / `ScoreBreakdown.OutputClass` 与 M2 的按档指标——"分池开 / 关两轮实验"的按档统计必须来自同一个口径，否则对照只剩总量，回答不了"分池把长请求挪走了多少"。

**各档权重**（`OutputPools.Weights`，某一档为 `nil` 时沿用 `Config.Weights`；M12 装配时对未配置的档位填入 `DefaultOutputPoolConfig()` 的建议值）：

| 档位 | GPU | 并发 | EWMA_TTFT | 队列 | 上下文 | 亲和 | TPOT | decode_queue | decode_tokens |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `short` | 0.20 | 0.20 | **0.30** | **0.20** | 0.10 | 0.20 | 0 | 0 | 0 |
| `medium` | 0.22 | 0.22 | 0.20 | 0.13 | 0.13 | 0.20 | 0.05 | 0.05 | 0 |
| `long` | 0.15 | 0.15 | 0.10 | 0.10 | 0.10 | 0.20 | 0.20 | 0.10 | 0.10 |
| `xlong` | 0.10 | 0.10 | **0.05** | 0.10 | 0.10 | 0.20 | **0.25** | 0.15 | 0.15 |

每一档的**正向权重之和都是 1.0**（`PrefixAffinity` 是减号奖励项，不计入 `Sum()`），因此各档成本分之间可以直接比较；否则"长档成本分更低"可能只是归一化基准不同造成的。差异只体现在"把预算花在哪个阶段"：短档全部给 TTFT 与队列，长档把 decode 三项加到了 0.40。

**超长档的两条规则**（`OutputPools.XLong`，各自可选）：

| 规则 | 字段 | 语义 |
| --- | --- | --- |
| 独立实例池 | `endpoints: [实例 ID]` | 空 = 不限制。非空时超长档只落在列表内的实例上，池外实例被硬过滤剔除（`ReasonOutputPoolExcluded`）。**为什么需要**：一条超长请求会长期占住 decode 批次，把同批次里所有短请求的 TTFT 一起拖慢；反过来短请求的持续涌入也会打断它的 decode 连续性。物理上这是"两种工作负载不应混跑"，配置上就是一个列表 |
| 严格 Token 配额 | `token_budget_per_instance: N` | 0 = 沿用 `Overload.TokenBudgetPerInstance`；正数时**覆盖**通用预算（专属额度声明，不取较小值）。与通用预算一样**必须与并发名额一起在 `tryReserve` 里原子预留** |

配额检查在**两条**路径上各做一次，与既有的并发上限完全同构：硬过滤里做一次读检查（负责给出明确的剔除原因），`tryReserve` 里做一次原子预留（负责不超卖）。硬过滤的读检查只判**该档专属配额**，通用预算不在这里判——两处都判会让口径分叉。

**与既有机制的协同（刻意不重复实现）**：

| 机制 | 谁负责 | 分池的边界 |
| --- | --- | --- |
| 三级过载门「拥塞态只接短请求」 | **过载门**（`CongestedMaxOutputTokens`，默认 256，与分池的中/长档边界同口径） | 分池**不**判断"实例忙不忙"，也不实现第二遍"只接短请求"。两处各写一遍同一件事，必然会在某次改动里分叉 |
| 熔断 / 健康 / 上下文容量 | 既有 `hardFilter` | 分池排在它之后：一个不健康或已熔断的实例不该触发池剔除记录 |
| 前缀亲和 | 既有 `AffinityProvider` + 负载门控 | 每档权重里都保留 `prefix_affinity`，亲和继续生效。池约束是**硬过滤**，发生在亲和打分之前——因此"超长档只落在池内实例上"这条保证不会被亲和破坏 |
| 限流 / SingleFlight | M10 / M8 | 完全不受影响：分池只改候选集合与权重，不改请求编排 |
| Token 工作量预占 | `tryReserve` | 超长档配额与并发名额在**同一个原子步骤**里预留（禁止事项 12 从"请求数"扩展到"档位额度"） |

**硬过滤的执行顺序（新增的一段不能插错位置）**：

```text
基础硬过滤（健康 / 熔断 / 上下文 / 并发）
  → 长短请求分池（池 + 超长档配额）
  → 三级过载门（会推进带记忆的状态机）
```

分池排在过载门**之前**：池是拓扑约束（"这个实例根本不属于该池"），负载约束次之；而且过载门会推进状态机，让一个不属于该池的实例被推进状态机是无意义的扰动。

**错误码**：`ReasonOutputPoolExcluded` 与 `ReasonXLongQuota` 都计入 `allAtCapacity` 的"忙"族，因此全部候选都被它们剔除时返回 **503**（可重试）而不是 502。特别是前者：若把它算成"坏"，"超长档池里唯一的实例正忙、池外实例都健康"这种完全正常的背压会被报成网关故障。

**调试入口**：`OutputPoolConfig.PoolDescription()` 返回一句话描述生效形态（`off` 或 `on(short<128, medium<256, long<1024, xlong>=1024, xlong_pool=mock-b, xlong_budget=0)`），由 M12 在启动日志 `routing_strategy_mode` 的 `output_pools` 字段里打印——分池的开关分散在多个字段里，"这轮实验到底开没开、超长档限制在哪些实例上"必须能一眼确认。

**向后兼容**：`OutputPools.Enabled` 默认 `false`。关闭时：

- 权重仍是 `Config.Weights` **原值**（`WeightsFor` 在未启用时直接返回 base）；
- 候选集合不变（不执行池过滤，不做配额读检查）；
- Token 预算不变（`TokenBudgetFor` 在未启用时返回 base）；
- （`Explain` 也走同一套口径，否则诊断看到的成本分与真正决定选点的成本分不是同一个数。）

因此成本分、候选排序与最终选点都与改动前**逐位一致**。这一条由 `TestOutputPoolsOffKeepsCostBitIdentical`（断言 `math.Float64bits(cost)` 相等，并且故意在关闭状态下塞入"如果被读到就一定会改变结果"的池与配额）、`TestOutputPoolsOffIgnoresConfiguredPoolAndQuota`、`TestOutputPoolDefaultsDisabled` 三条测试守着。要启用分池必须显式配置 `routing.output_pools.enabled: true`。

### 动态覆盖前缀亲和（`AffinityOverride`，第 5 项方案）

**问题**：前缀亲和能改善 TTFT，但会把大量相同前缀的请求**持续引向同一个实例**，把那个实例的 decode 压力推高——亲和省下的 prefill 时间被它自己造成的排队吃回去，净效果是 TPOT 恶化。既有的负载门控（`AffinityGate`）看的是"这个实例整体忙不忙"（GPU / 队列 / 并发占比 / 错误率），它回答不了"这个实例的 **decode** 阶段相对同集群其它实例慢到什么程度"。

**判据是相对倍数，不是绝对值**：

```text
decode_pressure(i) = effective_tokens_inflight(i) × TPOT(i)
ratio(i)           = decode_pressure(i) / median(decode_pressure over 集群)
```

单位是毫秒——把当前在途的 Token **串行**处理完需要多久。取相对倍数而不是绝对值：集群规模、实例规格、模型大小都会改变绝对量级，只有"比同集群其它实例慢多少"才是可跨环境迁移的口径。

`TPOT` 优先取**瞬时值**（流式进行中观测），回退 EWMA —— 与 M11 推给 M2 的 `instance_decode_pressure_seconds` 完全同口径。`effective_tokens_inflight` 含**未提交的预留**，与 Token 预算判定同一口径。

集群中位数只统计**算得出来的**实例（`clusterMedianDecodePressure`），与 `freshMedianTTFT` / `freshMedianTPOT` 同一理由：算不出的实例不代表"压力为 0"，把它算进去会把基准压低，让正常实例被误判为超阈值。

**判定规则（顺序不能反）**：

| 条件 | 系数 | 模式 | 说明 |
| --- | --- | --- | --- |
| 未启用 | 1.0 | `off` | 亲和不做任何缩放 |
| 压力或集群基准算不出来 | 1.0 | `no_signal` | 按"不确定"处理，**不干预** |
| 过载门判定该实例过载且 `BreakOnOverload` | 0 | `overload` | 读 M7 自己的状态机（带迟滞），比瞬时倍数更确定 |
| `ratio ≥ BreakRatio`（默认 1.5） | 0 | `break` | 打破亲和 |
| `ReduceRatio < ratio < BreakRatio`（默认 1.2~1.5） | 线性 1.0 → `FloorFactor` | `reduce` | 降权 |
| `ratio ≤ ReduceRatio` | 1.0 | `keep` | 保留亲和 |

**为什么"算不出来"时系数是 1.0 而不是 0**：把未知当成"压力很高"会无理由地关掉亲和（收益白白丢掉），当成"压力为 0"会把基准压低。这条路径在网关冷启动（还没有任何 TPOT 样本）时**必然**出现，因此必须有明确语义——保持既有行为最安全。

**`median = 0` 而本实例压力 > 0** 时记为 `break`：集群里超过一半实例完全空闲，而它有压力，说明它相对集群明显更忙。压力也为 0 时两者都空闲，直方图意义上没有偏斜，保留亲和。

**落点**：判定在 `score()` 的亲和段内完成，最终生效值为

```text
AffinityNorm = AffinityRaw × AffinityGate × AffinityOverrideFactor
```

三层缩放**必须分开记录**（`AffinityRaw` / `AffinityGate` / `AffinityOverrideFactor`），否则两种机制会互相抵消且无法归因：亲和收益下降时，看不出该扩容（整体忙）还是该削峰（decode 压力相对高），而两者的处置方式完全不同。M2 侧对应 `affinity_raw` / `affinity_gate` / `affinity_override_*` 三组指标，M11 侧对应五个访问日志字段。

**与既有机制的协同**：

| 机制 | 谁负责 | 本项的边界 |
| --- | --- | --- |
| 负载门控（`AffinityGate`） | 既有 `gateDetailAt` | **不重复实现**。它回答"整体忙不忙"，本项回答"decode 压力相对高低"，两者取的是同一个 `raw` 的不同缩放维度 |
| 三级过载门 | `overloadVerdict`（硬过滤剔除） | 本项**只读状态、不判定**。过载实例本来就会被硬过滤剔除，`overload` 那一档是"门关闭时/诊断路径上"的一致化处理，不构成第二套剔除逻辑 |
| 长短请求分池 | `OutputPools` | 无交互。分池改的是权重与候选集合，本项改的是亲和系数 |
| 上限（Token 预算 / 速率） | `tryReserve` | 无交互：那些是**准入**（能不能进），本项是**打分**（进了之后亲和值多少） |

**调试入口**：`/debug/instances?explain=<model>` 的每个候选新增 `affinity_override_factor` / `affinity_override_mode` / `decode_pressure_ms` / `decode_pressure_valid` / `cluster_median_pressure_ms` / `decode_pressure_ratio` / `affinity_effective`（**纯新增字段，未改动既有字段名或含义**）。启动日志 `routing_strategy_mode` 新增 `affinity_override` 字段，由 `AffinityOverrideDescription()` 给出一句话形态。

**向后兼容**：`AffinityOverrideConfig.Enabled` 默认 `false`。关闭时：

- 集群压力中位数**一次都不算**；
- 覆盖系数**精确等于 1.0**（常量，不是浮点计算的结果）；
- `AffinityNorm` 仍是 `raw × gate`，且乘法路径与引入本项之前完全一致。

因此亲和度、成本分、候选排序与最终选点都与改动前**逐位一致**。这一条由 `TestAffinityOverrideOffKeepsCostBitIdentical`（断言 `math.Float64bits(cost)` 与 `math.Float64bits(AffinityNorm)` 相等，并在关闭状态下故意塞入"如果被读到就一定会改变结果"的阈值与 1000 倍压力差）、`TestAffinityOverrideOffDoesNotComputeClusterPressure`、`TestAffinityOverrideDefaultsDisabled` 三条测试守着。

### 网关排队与背压（`Queue`，第 6 项方案）

**问题**：高负载下网关当前的行为是"选点失败立刻返回 503"。后端并没有坏，只是此刻每个实例的并发/工作量都满了——而这恰恰是最不该继续灌流量的时刻：立刻把请求推给后端（或立刻拒绝后让客户端立刻重试）都会持续加深每个实例的 decode 队列，把 TPOT 的 P99 推上去。

**做法**：网关侧加一层**有界等待队列**。请求路径变成：

```text
Pick 成功                    → 直接发送（完全不进队列，与改动前逐位一致）
Pick 返回 ErrAllAtCapacity   → 进入队列等待一次重新派发的机会
  ├─ 队列已满                → 429（限流：退避后重试即可恢复）
  ├─ 等待超过 MaxWaitMS      → 503（过载：后端确实腾不出容量）
  ├─ 被放行但仍失败          → 重新入队，直到超过等待上限
  └─ 被放行且成功            → 按正常路径发送（TTFT 增加了一段排队时间）
Pick 返回其它错误            → 交给既有映射（队列不介入，坏了不是容量问题）
```

**队列不做准入判定。** 能不能派发仍然完全由 `tryReserve` 决定（并发名额 + Token 预算 + Token 速率三者在**同一个原子步骤**里判定）。队列只回答"什么时候允许再去试一次"。把它做成第二套准入会形成两个真相来源，而两者的一致性无法靠测试长期守住。

**重新选点发生在任何字节发给后端之前**，因此它与 M11 的"首 Token 之后不得重试"那条约束无关（后者管的是跨节点重试）。

**短队列与长队列**（`QueryLane`：`short` / `long`）：

| 档位 | 输出长度档位 | 默认容量 |
| --- | --- | --- |
| `short` | `short` / `medium` | 256 |
| `long` | `long` / `xlong` | 64 |

档位分类走既有的 `OutputClass`（纯函数，与分池开关无关），`LaneOf` 做映射。长队列单独设容量而不是与短请求共用：一条 1024 Token 的请求在队列里占用的时间与资源都远大于一条 32 Token 的请求，共用一个计数会让长请求把等待位全部占满、把短请求挡在门外。

**放行顺序（"短请求可优先，但给长请求保留最低份额"）**：

```text
长保留额度 ≥ 1 且长队列非空 → 放行长请求（额度 -1）
否则短队列非空            → 放行短请求
否则长队列非空            → 放行长请求
```

每次放行（无论放行的是谁）给额度加 `LongReservedShare`（默认 0.2），放行长请求时减 1，额度上限 1。长期看长请求的出队份额收敛到该份额；上限 1 保证长队列为空时额度不会无限累积——否则长请求一到就会被连续优先，反过来饿死短请求。

**放行节流**（`RetryIntervalMS`，默认 50ms）：一次容量释放若把全部等待者同时唤醒，它们会同时重新选点、同时失败——后端的瞬时竞争被原样搬进调度器，队列等于没起作用。节流让放行以"逐个试探"的节奏进行。

**每实例 Token 速率限制**（`TokenRatePerInstance` / `TokenBurstPerInstance`）：令牌桶按 **Token 工作量**而不是请求数计。一条 1024 Token 的请求与一条 32 Token 的请求对 decode 的占用差一个数量级，只按请求数限速挡不住它们。桶**惰性补充**（读的时候按时间差补），不起定时器——实例数可能很多，每实例一个定时器是纯粹的浪费。

两条边界必须写清楚：

- 单次需求超过桶容量时**按桶容量消耗**，而不是永久拒绝：一条 4096 Token 的请求在 burst 只有 1000 的实例上必须仍然能被服务，否则就成了"大请求永远失败"。
- 速率桶的判定与扣减发生在 `tryReserve` 里，与并发名额、Token 预算在**同一个原子步骤**内完成。只在硬过滤里做读检查，一批并发决策会同时读到"还有额度"然后一起灌进去。

**Token 速率限制跟随 `Queue.Enabled`**：它是第 6 项背压机制的一部分，与"网关排队"同属一层。合成一个开关之后，"这轮实验开没开背压"在配置里一眼可见，且关闭时这一层**一次都不参与**判定。

**429 与 503 的语义划分**：

| 情形 | 状态码 | M11 的错误 | 含义 |
| --- | --- | --- | --- |
| 等待队列已满 | **429** | `ErrGatewayQueueFull`（`rate_limit_error` / code 复用 `rate_limit_exceeded`） | 请求**根本没进队列**：网关侧的等待位不够。退避后重试即可恢复 |
| 排队超过上限 | **503** | `ErrQueueWaitTimeout`（`overloaded_error` / code 复用 `backend_overloaded`） | 请求**排了队但等不到容量**：后端确实过载。要扩容或降载 |
| 队列正在关闭 | 503 | 同上 | 进程退出中 |
| 排队期间客户端离开 | 499 | — | 与既有 `statusClientClosedRequest` 同口径，不计服务端失败 |

**不允许新增 `code` 取值**：错误码 `code` 的集合是 M11 的对外契约（`tests/contract_openai_sdk.py` 与下游脚本依赖它）。两个新构造器都**复用既有 code**，区分靠 message 与访问日志的 `queue_reject` 字段。

**与既有机制的协同**：

| 机制 | 关系 |
| --- | --- |
| SingleFlight（M8） | **不受影响**：合并发生在 `Pick` 之前，队列在 `Pick` 失败之后才介入 |
| 限流（M10） | **顺序不变**：M10 在鉴权之后、请求体读取之前；队列在其后。两者互不感知。队列满返回的 429 复用 M10 的 code，但访问日志的 `rate_limit_dimension=gateway_queue` 与 `queue_reject=queue_full` 能把两者分开 |
| 跨节点重试（M11） | **互不干扰**：重试发生在"上游失败之后"，队列等待发生在"选点失败之后、任何字节发给后端之前"。两者都不在首 Token 之后 |
| 过载门 / 分池 | 队列消费的是它们的结论（`ErrAllAtCapacity`），不重复实现任何剔除判定 |

**调试入口**：`/debug/instances?explain=<model>` 的响应新增 `queue` 对象（`enabled` / `short_depth` / `long_depth` / `granted` / `short_granted` / `long_granted` / `rejected_full` / `canceled` 与生效参数）。队列未启用时只返回 `{"enabled": false}`——写一组 0 会让人以为"队列开着且一切空闲"。

**向后兼容**：`QueueConfig.Enabled` 默认 `false`。关闭时：不构造队列、**不起任何 goroutine**、`tryReserve` 里速率那一整条跳过、`Pick` 失败仍然立刻返回 `ErrAllAtCapacity`。选点与成本分与改动前**逐位一致**（`TestQueueOffKeepsPickBitIdentical` 断言 `math.Float64bits(cost)` 相等，并在关闭状态下塞入"速率 1 Token/s、突发 1 Token"这类一旦被读到就必然改变结果的配置）。要启用必须显式配置 `routing.queue.enabled: true`。

**生命周期**：启用队列会起一个放行调度循环，因此 `Scheduler.Close()` 必须被调用（M12 在退出路径上 defer）。`Close` 幂等，且会唤醒全部等待者——否则残留的等待者会让"优雅退出后 goroutine 数归零"这条检查失效。

### 容量感知评分（改造 1，`strategy: capacity_aware`）

**问题**：加权成本与预计完成时间都把"实例上已经有多少活"与"这个实例消化得多快"压进同一个标量。于是"一个 8ms/Token 的实例上有 6 条流"与"一个 14ms/Token 的实例上有 6 条流"会被算成一样忙，而前者的剩余时间只有后者的 **57%**。把两件事分开之后，同一个 work 在不同容量的实例上自然得到不同分数，且不需要反复试权重。

**评分公式**：

```text
work_i     = running_requests_i
           + queue_weight × waiting_requests_i
           + token_weight × inflight_tokens_i / target_tokens

capacity_i = realtime_output_tokens_per_second_i        # 该实例自己的实时输出吞吐

score_i    = work_i / capacity_i × kv_pressure_penalty_i
```

三个分量的口径与来源：

| 分量 | 取值 | 为什么 |
| --- | --- | --- |
| `running_requests` | `effectiveInflight`（真实在途 + 未提交预留） | 与硬过滤、并发归一化**同一口径**。用后端自报的 `BackendRunning` 会让有信号与没信号的实例落在两个量纲上 |
| `waiting_requests` | 后端自报 `QueueDepth`（有效时）；否则 `Concurrency − ActiveDecode` | 后者是网关侧**唯一可观测**的等待量（已发出但还没收到首 Token 的请求数）。**不能当成 0**：那会让拥塞的实例看起来完全空闲 |
| `inflight_tokens` | `effectiveTokensInflight`（真实 + 未提交预留） | 与 Token 预算判定同一口径 |
| `capacity` | `1000 / tpot`（Token/秒） | 见下 |

**实时吞吐的估计（`capacity`）**：

| 来源 | 条件 | 说明 |
| --- | --- | --- |
| 新鲜观测 | 瞬时 TPOT → EWMA TPOT → 后端自报 TPOT 任一新鲜 | `1000 / tpot`，并按 `throughput_alpha` 做 EWMA 后写入 |
| **上一次有效值** | 本次无新样本，且未超过 `throughput_ttl_ms` | **保留上一次有效值，不回退到集群平均值** |
| 集群中位数 | 从未有过有效值，或上一次有效值已陈旧超过 `throughput_ttl_ms` | 延迟回退，不是立刻回退 |
| 配置下界 | 连集群中位数都没有（冷启动） | `min_throughput`（默认 1.0）。1 Token/秒 的实例会被排到最后，是安全方向 |

**「无新样本时保留上一次有效值」是本项最不能改的一条**：立刻回退到集群平均值会让选点在样本稀疏时抖动——同一批请求里前几个用旧值、后面几个用中位数，排序基准在一批决策内部就不一致了。`ScoreBreakdown.CapacitySource` 会把本次用的是哪一档记下来（`fresh` / `last` / `cluster` / `min`），`CapacityStale` 标记"沿用的值已超过保鲜期"。

**刻意不用 `BackendDecodeTokensPS`**：它是"该实例所有流加起来的**聚合**吞吐"，与上面三项的"**每流**速率"不是同一个量纲。混用会让一个自报聚合吞吐的实例（数值可达上千）把只报 TPOT 的实例（数值几十）瞬间比下去，选点直接塌向它。

**KV 压力 = 软惩罚 + 硬过滤**（两条，不要混）：

```text
kv_pressure_penalty = 1 + kv_penalty_slope × min(1, kv_usage / kv_pressure_threshold)   # 软，分数放大
KV 使用率 ≥ kv_pressure_threshold  ⇒  移出候选集（ReasonKVPressure）                     # 硬
```

硬过滤的理由与三级过载门完全一致：混合评分只能"少选"一个实例，只要它的分数仍是全场最低，流量终究会灌进去——而 KV 打满之后的代价不是"慢一点"，是抢占/驱逐导致的雪崩。

**迟滞是必须的**：KV 使用率天然在阈值附近抖动，单阈值会让实例在"剔除↔放行"之间反复翻转，表现为流量在两个实例间来回跳、P99 反而变差。进入与恢复阈值成对给出（默认 0.90 / 0.80），与过载门 `kv_cache_threshold` / `kv_cache_exit_ratio` 的默认值一致——同一个系统里不应该有两个互相矛盾的"KV 快满了"的定义。

**无 KV 信号时整条跳过**：后端不暴露 KV 时（本机 Mock 就是这种情况）既不当成"满足"（那会让本项在任何环境下都恒为剔除），也不当成 0（那会让它永不触发）。此时软惩罚**精确等于 1.0**（常量，不是浮点计算的结果）。

**收窄 `tie_epsilon`**：`routing.capacity.tie_epsilon`（默认 **0.002**，比 `routing.tie_epsilon` 的默认 0.02 窄一个数量级）在启用时**取代**基础阈值；配 0 表示沿用基础值。理由：`work/capacity` 的量纲与归一化成本分不同，0.02 在该量纲上足以把一个明显更忙的实例拉进抽签池，于是"明明有更空的节点，请求却被随机打到了忙节点上"。

**策略名**（`Decision.Strategy`）：`lowest_capacity_pressure` / `capacity_tie_break_weighted_random`。`Decision.CostUnit` 为 **`capacity`**（既不是 `cost` 也不是 `ms`）。

**`CostUnit = "capacity"` 的含义**：`Decision.Cost` 与 `ScoreBreakdown.Cost` 在容量感知模式下是 `work/capacity × penalty`，与归一化成本分（0~1）和毫秒 ETA **都不可直接比较**。`route_cost` 直方图直接读 `Cost`，因此跨策略比较它之前必须先确认本轮用的是哪种策略——`route_decisions_total{strategy}` 提供这个前提。

**调试入口**：`/debug/instances?explain=<model>` 的每个候选新增 `capacity_work` / `capacity_work_running` / `capacity_work_waiting` / `capacity_work_tokens` / `capacity_tokens_per_second` / `capacity_source` / `capacity_stale` / `waiting_requests_source` / `kv_pressure_penalty` / `kv_pressure_ratio` / `kv_pressure_valid`（**纯新增字段**）；顶层新增 `capacity` 对象。启动日志 `routing_strategy_mode` 新增 `capacity` 字段。

**向后兼容**：本项**没有 `Enabled` 字段**——开关就是 `routing.strategy`。选 `weighted_cost` 或 `estimated_completion` 时，`routing.capacity` 那一段**一次都不会被读到**：不推进 EWMA、不算 KV 迟滞、不算 work/capacity。因此选点、成本分与候选集与改动前**逐位一致**。这一条由 `TestNewMechanismsOffKeepPickBitIdentical` 守着（在关闭状态下故意塞入 `queue_weight = 1e6`、`token_weight = 1e6`、`KVPressureThreshold = 1e-9` 这类"一旦被读到就必然改变结果"的配置，断言 `math.Float64bits(cost)` 相等）。

### 真正的网关准入（改造 2，`routing.admission`）

**问题**：候选集此前只有"并发上限 + 过载门"两道约束，两者都是**全局/综合**口径，回答不了"按**这一台自己的**预算，现在还塞得进吗"。并且"全部候选都忙"这一个结论掩盖了两种完全不同的成因。

**做法**：每个后端**独立**维护三项预算，分成**两道门**：

| 预算 | 门 | 观察量 | 被突破时的处置 |
| --- | --- | --- | --- |
| `max_waiting_requests` | **queue gate** | 等待中的请求数（后端自报队列深度，否则 `Concurrency − ActiveDecode`）+ 未提交预留 | 该换一个后端或削峰 |
| `max_inflight_tokens` | **capacity gate** | `effectiveTokensInflight`（含未提交预留） | 该扩容 |
| `max_decode_streams` | **capacity gate** | `ActiveDecode` + 未提交预留（解码槽位） | 该加实例 |

**「queue gate 的拒绝」与「capacity gate 的拒绝」必须是两个不同的原因，不能混成一个指标**（`ReasonQueueGate` vs `ReasonCapacityGate`，且 M2 另有 `admission_gate_total{gate,dimension}` 把两道门与三个维度分开）。

`max_waiting_requests` 与 `max_decode_streams` 的分工覆盖了请求在一个后端上的两个阶段：等待（排队 + prefill）与解码。`max_concurrency_per_instance` 数的是**所有在途请求**，会在 prefill 阶段就挡住请求；这两项则分别在各自阶段生效，因此三者不是重复。

**调度流程（顺序是契约）**：

```text
1. 读各后端实时 waiting / running / inflight_tokens / tokens_per_second
2. 超 queue gate 的后端            → 暂时移出候选集（ReasonQueueGate）
3. 超 capacity gate 的后端         → 暂时移出候选集（ReasonCapacityGate）
4. 对剩余后端                                  按 work/capacity 计算分数（见改造 1）
5. 没有后端可立即放行 → 返回 ErrAllAtCapacity（**不是 503 本身**）
6. M11 据此把请求放进【网关等待队列】（`routing.queue`），
   后端释放预算后由队列放行、重新选点
   ├─ 队列已满   → 429（限流）
   └─ 等待超时   → 503（过载）
7. 全部候选都只是被这两道门挡住时的回退（`fallback`）：
   off             不做回退（默认）
   p2c             随机取两个被挡住的候选，放行压力（work/capacity）较小者
   least_pressure  放行压力最小的那个
```

**第 6 步为什么不在这里排队**：队列**不做准入判定**（既有禁止事项 20）。能不能派发完全由 `tryReserve` 决定；队列只回答"什么时候允许再去试一次"。M7 的职责到"返回 `ErrAllAtCapacity`"为止。

**回退（第 7 步）会绕过准入门**，也就是说它允许预算被超出。这是它的定义而不是缺陷——"宁可超出预算也不要 503"。正因为如此它**默认 off**：是否付这个代价必须由部署方显式声明。回退派发会在 `Decision.FallbackBypassedGates` 上打标，否则"超预算的派发"与"正常派发"在决策日志里无法区分。

**回退只考虑"仅被准入门挡住"的实例**：`gateOnly` 集合不收录不健康或已熔断的实例，因此回退永远不会把一个坏节点放回候选集。回退选中的实例若在 `tryReserve` 上仍然失败（并发上限 / Token 速率），决策会退回既有的 `ErrAllAtCapacity` 路径。

**原子预留（不能只做读检查）**：三项预算同时出现在两处——硬过滤里做一次**读检查**（负责给出明确的门与维度），`tryReserve` 里做一次**原子判定**（负责不超卖）。理由与禁止事项 12 完全相同：读检查与预留之间隔着打分与排序，一批并发决策会同时读到"还没到预算"，然后一起把工作量灌进去。`Reserve` 的入参因此从"四个位置参数"打包成 `reserveRequest` 结构体——六个同类型参数按位置传递时，一次笔误就是"用等待队列预算去判解码流"，而它不会报错、只会静默地按错的预算放行。

**按实例覆盖（`overrides`）**：留空字段**逐字段**沿用 `default`。只写了 `max_decode_streams` 的实例不会因此丢掉 `default` 里的 Token 预算——那会让"我只改了一项"变成"另外两项被静默取消限制"。`AdmissionConfig.BudgetFor(instanceID)` 与 M12 的装配用同一套修正动作，两处必须同口径。

**错误码**：两道门都计入 `allAtCapacity` 的"忙"族 → 全部候选被它们剔除时返回 **503**（可重试）而不是 502。把它们算成"坏"会让一次正常的背压被报成网关故障。

**调试入口**：`/debug/instances?explain=<model>` 顶层新增 `admission` 对象（生效预算、回退策略、各实例的三项读数与两道门的开合状态）；访问日志的 `route_reject` 对门的剔除追加 `[gate:dimension]`、对预留失败追加 `(reserve)`。

**向后兼容**：`AdmissionConfig.Enabled` 默认 `false`。关闭时：三项预算一次都不读、`tryReserve` 的准入那一段整体跳过、回退策略不生效、`Rejected.Gate`/`Dimension` 恒为空。选点、成本分与错误码与改动前**逐位一致**。

### 按后端 × 输出长度档位公平调度（改造 3，`routing.fair_share`）

**问题**：只在**总量**上做负载均衡时，ON 面与 OFF 面的**请求构成**会不一致。一个把长输出请求系统性挪到快节点、把短请求挪到慢节点的策略，pooled 口径看起来有收益，而按输出长度分层的口径仍然失败——而这类失真在总量指标上完全看不出来。

**做法**：为 `{实例} × {short, medium, long, xlong}` 的 **8 个组合**各维护一个赤字计数，用 **deficit round robin** 分配**放行机会**：

```text
deficit(i,c) > 0   这个组合被派发得比应得份额少，应当优先拿机会
deficit(i,c) < 0   这个组合被派发得比应得份额多，应当让给别的组合
```

**评分决定顺序，DRR 只决定份额**（两层分开，不能混）：

```text
1. 评分首选的桶赤字 ≥ 0 → 直接用它          （绝大多数决策走这条路径）
2. 否则在候选里取第一个赤字 ≥ 0 者 → 改用它  （份额约束生效，记录改写）
3. 全部候选的赤字都 < 0 → 为每个候选补 quantum × 该实例权重，回到第 1 步
```

第 1 步必须在第 2 步之前：它保证"评分仍然说了算"。反过来（先比赤字再比评分）会让分数完全失效、退化成纯轮询。

**赤字只在真正预留成功之后扣减，且只扣减、不补充**。两条都是必需的：

- 用**首选**去扣（而不是实际派发成功的那个）会让"没派发出去的实例被记一次超发"，份额随之漂移；
- 在 `fairShareCommit` 里也补一次会让赤字的净变化恒为 0（`+quantum −1 −1 …` 之后实例总是非负），DRR 完全失效而表面上"公平调度是开着的"。

**为什么权重只能按实例给、不能按档位给**（刻意的设计约束）：

| 按什么加权 | 后果 |
| --- | --- |
| **按实例**（`instance_weights`） | 每个档位的分配比例被缩放成**同一个比值** ⇒ 该实例的"各档构成"仍等于整体到达构成 ⇒ **构成一致成立** |
| 按档位 | 单独缩放某一档 ⇒ 该实例的构成偏离整体构成 ⇒ **正是本机制要消除的失真** |

因此 `FairShareConfig` 只提供 `InstanceWeights`，**不提供按档位的权重**。例：`{mock-a: 1.75}` 表示 mock-a 在**每个**档位上拿 `1.75/2.75 ≈ 64%`，而它的短/中/长/超长构成仍与整体到达构成相同。

**四个档位的赤字互相独立**：若四个档位共用一份赤字，"长档拿够了"会连带把短档的机会也让出去，按档统计的构成会再次失真。

**构成证据**：`Scheduler.FairShareGranted()` / `FairShareClassComposition(instanceID)` 给出各桶的累计派发次数与占比；M2 侧的 `output_class_decisions_total{model,backend_id,class}` 是同一个事实的时间聚合面。两个面**必须同口径**，因此都取自 `Decision.OutputClass`（纯分类，与分池开关无关）与实际派发成功的实例。

**调试入口**：`/debug/instances?explain=<model>` 顶层新增 `fair_share` 对象（各桶赤字与累计派发次数）；`Decision` 新增 `FairShareRedirected` / `FairShareFrom` / `FairShareBucket` / `FairShareDeficit`。

**向后兼容**：`FairShareConfig.Enabled` 默认 `false`。关闭时：赤字计数一次都不读、`fairShareChoose` 直接返回评分首选、`fairShareCommit` 不被调用。选点与成本分与改动前**逐位一致**。

### 动态并发控制（AIMD，`routing.adaptive`）

**有界排队反馈模式（2026-11-17）**：当 `adaptive.enabled` 与 `queue.enabled` 同时打开，且 `tail_guard`、`amplification_guard` 均关闭时，使用 `adaptive_queue.go` 的 `queue_feedback` 控制器。下面的单信号 AIMD 描述仅适用于其余组合；专用保护器维持既有策略。

- 每实例从 `initial_slots` 起步（0 取 `min_slots`）。上限同时服从 `max_slots`、`max_concurrency_per_instance`、按实例请求/解码预算及已启用的 knee 上限；更严格的硬上限优先于最小槽位。学到的槽位同时限制 `MaxInflightRequests` 与 `MaxDecodeStreams`，包括预填充和未提交的原子预留；缩容不取消已在执行的请求。
- 普通探测在实例满载且有新的完成请求时试增 `increase_step`。反馈来自 M4 `EWMASamples`、`LastSampleAt`、上游 `EWMATTFTMS`；有新鲜后端 Token 计时才辅助使用 `EWMATPOTMS`，不使用 SSE 数据块耗时。每窗口至少相隔 `cooldown_ms` 且新增 `worsen_windows` 个完成样本；重复调度或只读诊断不会重复学习。首次建立满载基线时，测量窗还必须收集至少当前槽位数的完成请求，再据此估算驻留时间。缺样本、陈旧/未来时间戳或无效值保持槽位。
- `tail_alpha` 在此模式用于完成 RPS 的 EWMA；`baseline_tail_ms=0` 表示与前一接受窗口的吞吐和延迟比较。非零基线仍是 Token 时间约束，缺少同单位计时时停止扩槽。`target_utilization` 仍仅诊断，不参与决策。
- 使用完成请求反馈探测时，扩槽后至少等待一个按完成速率估计的请求驻留周期。自相对模式仅在 TTFT 或有效 Token TPOT 超过基准 15% 且完成速率不超过基准 102%，或完成速率低于基准 92% 时累计恶化。连续 `worsen_windows` 次恶化按 `decrease_factor` 回退。新增错误在冷却后回退一次。负载下降则收回超过需求峰值加步长的槽位，最低保留启动预算。
- 自相对模式可在首轮完成请求前扩槽。实例满槽后取得的新鲜后端样本须同时显示等待数为零，且 KV 低于软门槛的 70%（未配软门槛时低于 50%）。此时每隔 `max(500ms, cooldown_ms/2)` 最多增加两倍基础步长，仍受硬上限约束；每次扩槽后须等新槽位满载后的采样。见到后端排队、KV 达到该余量门槛、错误或缩槽，或满载后观测到一个未满载完成窗口，永久退出前置快升，回到完成请求反馈。缺失或无效遥测时维持普通探测。
- 自相对模式按完成窗口慢启动时要求最新有效采集报告后端等待数为零、KV 低于 `kv_soft_limit`，且实例还未退出慢启动。首个完整满载窗建立参考并允许首次加速试探。后续窗口完成速率达到参考 108% 且 TTFT 不超过参考 115% 时，一个窗口即可继续，步长取两倍基础步长和半数当前槽位之间的较大值，仍受硬上限约束。首次增长不足、TTFT 显著恶化、出现错误、减槽、后端出现排队或 KV 达到软门槛时退出该实例的慢启动，恢复普通探测。
- 稳态制动使用新鲜遥测。后端等待数达到 `max(4, running/8)`（整数除法）或 KV 达到软门槛时，立即停止扩槽。后端运行数未知时，任何有效排队都会阻止扩槽。轻度排队允许按完成窗口做普通探测。在不同的采集时刻连续见到压力、满足冷却和驻留期，且有效运行数至少比当前槽位少 2 时，最多减一个基础步长，向运行数靠近。缺失、未来或超过调度器新鲜期的指标不能证明有余量。缺少压力证据时仍可按完成窗口普通探测。采样所示运行数是当时反馈，容量结论需结合持续实测。
- `ControlStateView` 增加 `AdaptiveMode`（`queue_feedback`）、`AdaptiveObservedRPS`、`AdaptiveProbe`、`AdaptiveSampleCount`；后者是当前测量窗口起点的完成计数。`TailValid=false` 仅表示缺少 Token 计时，不代表 TTFT/完成反馈不可用。既有指标名、拒绝枚举、队列容量及缓存复用门槛不变。
- 探测期的比较基准保持不变；测量窗口也至少覆盖一个按已接受完成速率估计的请求周期，不能用短时批量完成峰值当持续容量。普通加性探测须连续 `worsen_windows` 个健康窗口才接受本次探测并继续扩槽，未达到确认数的窗口不重置比较基准。回退后的静置期同样覆盖回退前的估计请求周期。
- 到达全局请求硬上限时，硬过滤先拦住全满实例；下一次可进入控制器的 `Pick` 通常只有“上限减一”条在途。此时计入正在候选选择的新请求作为满载需求证据，避免上限处永远学不到恶化；原子准入的实际在途计数和硬限制不变。

**问题**：一个固定的 `max_concurrency_per_instance` 无法表达"这个实例现在能吃多少"。同一个实例在别的实例都空闲时能承受的并发，与它自己已经排了四十条时能承受的并发，差一个数量级。

**做法**：每个实例一个 AIMD 控制器，**只用一个反馈信号**（它自己的尾 TPOT）：

```text
尾延迟恶化（连续 N 个窗口超过基线 × trigger_ratio） → 乘性降 1~2 个槽
尾延迟稳定且等待队列为空                            → 加性升 increase_step 个槽
```

乘性降 + 加性升而不是对称调整：恶化的代价是不对称的（排队一旦形成要靠进度回调慢慢消化），因此降要快、升要慢。

| 配置键 | 默认值 | 语义 |
| --- | --- | --- |
| `routing.adaptive.enabled` | `false` | 总开关。**关闭时槽位恒等于配置预算** |
| `routing.adaptive.min_slots` / `max_slots` | `1` / `64` | 槽位上下界（0 = 用默认；上界 < 下界会在加载时被拒绝） |
| `routing.adaptive.initial_slots` | `0` | 首次见到该实例时的槽位；0 = 取 `min_slots` |
| `routing.adaptive.decrease_factor` | `0.5` | 乘性降系数，必须严格小于 1（等于 1 表示"降"这一步不降） |
| `routing.adaptive.increase_step` | `1` | 加性升步长（槽） |
| `routing.adaptive.cooldown_ms` | `5000` | 普通调整的冷却间隔。前置快升使用上文的短间隔 |
| `routing.adaptive.worsen_windows` | `3` | 连续多少个窗口恶化才降 |
| `routing.adaptive.baseline_tail_ms` | `0` | 尾延迟基线（毫秒）。**0 = 用该实例自己的 `EWMATPOTMS`（自相对判据）**；规范要求基线来自 OFF 面实测，因此要表达"P99 ≤ 基线 × 0.80"时必须把 OFF 面 P99 显式写在这里 |
| `routing.adaptive.baseline_tail_by_instance.<实例ID>` | 空 | 按实例的基线，优先级高于全局值。**必须逐后端给**：本机 Mock 的 OFF 面实测 mock-a P99 = 11.172、mock-b P99 = 18.250，相差 63% |
| `routing.adaptive.target_utilization` | `0.80` | **仅诊断**（见下方"已知未闭环项"） |
| `routing.adaptive.tail_alpha` | `0.3` | 尾延迟代理信号的 EWMA 系数 |

**被比较的信号不是 P99，而是"窗口 0.75 分位的稳健上界 + EWMA"**（`tailReading.TailMS`，单位是**毫秒/输出块**）。这一点必须与键名一起读：

- `baseline_tail_ms`（原 `baseline_p99_ms`）**改名的原因就是名字与语义不一致**——第一版把键名写成 `baseline_p99_ms` 而实际取的是窗口**最大值**，复核时被判为缺陷；
- 取 0.75 分位是**为窗口长度 N=8 选的**：插值位置 5.25 落在排序后第 6 位之前，因此"7 正常 + 1 离群"取到的是正常值；而 p90 的位置 6.30 已经落进离群点，等于没改。**改变 `routing.progress.tpot_window` 会影响这个分位的稳健性**；
- 两边的**单位口径不同**（代理信号是块口径、基线建议取自 Token 口径的 P99）⇒ 目前是**相对判据**；只有在 M6 的单位修正落地之后才具备绝对可比性（见「瞬时 TPOT 的单位」一节）。

**控制器的工作区间被钉在配置硬上限之内**：生效预算是 `min(配置预算, 控制器槽位)`，若控制器内部槽位可以涨到配置之上（例如硬上限 6、AIMD 却把内部值推到 64），两者就会**脱节**——报告里的 `adaptive slots` 是 64 而实际生效是 6（归因失真）、AIMD 的"降"在内部值降到 6 之前完全不可见（控制回路对生效预算没有作用）、每次"升"都重置 `stableStreak`（把连续窗口计数烧在一个不产生效果的动作上）。因此 `controlObserve` 收一个 `streamCap` 参数（= 该实例配置的 `max_decode_streams`），每次判定都 `clampSlots` 回区间；修完之后**内部槽位与生效槽位恒等**。

### 尾延迟保护（tail guard，`routing.tail_guard`）

与 AIMD 共用同一个反馈信号，但**作用不同**：AIMD 连续微调槽位；尾保护在严重恶化时进入一个带**最短保持时间**的保护态——把生效槽位压到**当前在途水平**（= 不再放行新请求），但**一个已有请求都不丢弃**；恢复后逐步开放。

| 配置键 | 默认值 | 语义 |
| --- | --- | --- |
| `routing.tail_guard.enabled` | `false` | 总开关 |
| `routing.tail_guard.trigger_ratio` | `0.85` | 进入保护的倍数阈值（相对基线）。**小于 1 是刻意的**：基线本身已是达标线，贴着它跑没有余量吸收下一波突发 |
| `routing.tail_guard.recovery_ratio` | `0.70` | 退出阈值，必须**严格小于**进入阈值（否则加载即失败） |
| `routing.tail_guard.worsen_windows` | `3` | 进入保护所需的连续恶化窗口数 |
| `routing.tail_guard.hold_ms` | `10000` | 保护态**最短**保持时间。没有它，一次瞬时抖动会在下一个窗口就退出保护。**保护态另有一个由它派生的最长保持时间**：`hold_ms × 6`（`guardMaxHold`，包内常量 `guardMaxHoldMultiplier`，不可配置） |

#### 输入信号的口径（2026-09-27 修订）

**分子与分母必须同口径。** 原实现固定用 `RecentTPOTMS` 窗口（毫秒/**块**）作分子，而显式基线取自 OFF 面 P99 的 TPOT（毫秒/**Token**）——两者之间差一个由块大小决定的因子（本机 Mock 逐档可达 10 倍），于是比值既不能被解释，也不能用于与恢复阈值比较。修订后的选取顺序：

```text
基线是显式值（Token 口径）
    → 优先用 §1 的 PureDecodeTPOT.TPOTPureMS（同口径，CrossUnit=false）
    → 它不可用时退回块口径窗口，并把 CrossUnit 置真（有标记的降级路径）
基线是实例自己的 EWMA（块口径）
    → 用块口径窗口（同口径）
```

**§1 的纯 Token TPOT 只允许有一个计算点。** `tpot_pure_ms = decode_ms / max(completion_tokens-1, 1)` 由 **M11 流式收尾**唯一产出的 `DecodeObservation` 给出（B15 共享接口冻结 §1）；M7 通过 `Scheduler.SetPureTPOTSource(PureTPOTSource)` 消费它的只读投影，**自己一次都不做这个除法**。合并审查的判据就是"仓库里是否存在第二处 `DecodeMS /` 或 `/ (completion_tokens-1)`"。

> ⚠️ **不得改用 `registry.Signals.InstantTPOTTokenMS` 顶替**：那个值由 M4 从**块口径**瞬时 TPOT 乘一个 `generatedChunks/(completionTokens-1)` 的折算因子得到 —— 它本身就是第二处比值计算点。两者量纲相同，因此这个替换在数值上看起来"也能用"，恰恰因此更需要一条明文禁令。
> `PureTPOTSource` 未注入时控制器走的是**有标记的降级路径**（`CrossUnit=true`），由"有界保持退出"承担活性。

**有效样本** 的定义：有限、严格为正。NaN / ±Inf / ≤0 一律剔除——它们既不是"很快"也不是"很慢"，而是"没有观测"；把它们留在窗口里会让 `ratio` 变成 NaN，而 `NaN > threshold` 恒为 false ⇒ 会被当成**稳定**，从而在没有任何有效信号的情况下驱动"加性升"。

| 口径 | 最少有效样本 | 依据 |
| --- | --- | --- |
| Token（§1 纯样本） | **2** | 0.75 分位在单样本上退化成样本本身；且单次样本可能是 `Derived` 折算值——用折算值下调后端并发是把推断当确证 |
| 块（滚动窗口） | **1** | **刻意的向后兼容**：该口径的语义（"窗口非空即参与判定"）已被既有单测与历史实验面固化，提高它会静默改变那些面的行为 |

**样本不足 ⇒ 不降槽位、不做负面推断**（`sufficient=false`）；**基线陈旧 ⇒ 不降级**（`BaselineStale`）。两条都作用在"推进连续恶化计数"这一步上，而不只是拦住最后的赋值——`worsenStreak` 一旦被推进，第 N 次判定照样会触发降档，只是晚了几轮。陈旧阈值复用既有的 `stalenessFull = 20s`（与 `applyStalenessDecay` 同源）：`ewma` 基线的年龄取 `LastDecodeSampleAt`，**零时刻（从未有过 decode 样本）按陈旧处理**；`explicit` 基线自身没有年龄（常量不会过期），只在实例确有 decode 样本时判其证据链是否还在走。

#### 退出的**四条**路径（缺一不可，2026-09-27 修订）

保护态受四条**互相独立**的路径共同支配，任何一条成立即退出：

| 路径 | 条件 | `transition_reason` |
| --- | --- | --- |
| ① 比值恢复 | `ratio ≤ recovery_ratio` **且**保持时间已到 | `exit_recovered` |
| ② 零负载 / 队列为空 | `inflight ≤ 0` **且** `waiting ≤ 0`（**不受 `hold_ms` 约束**） | `exit_signal_recovered` |
| ③ 恢复条件已被证明不可达 | 比值下界连续 `guardStallWindows(=3)` 个有效窗口未刷新，**且**该下界仍高于恢复阈值 | `exit_bounded_hold` |
| ④ 有界最长保持到期 | `hold_ms × 6` 已到（必然发生的绝对兜底） | `exit_bounded_hold` |

为什么必须补 ②③④：保护态的落点是 `max(inflight, MinSlots)`，而 `slots` 本身又是 `inflight` 的上界 ⇒ 配合保护态内"只降不抬"的赋值构成**单向棘轮**。当 `recovery_ratio` 低于该口径的比值下界时，第①条拿不到 ⇒ 保护态成为**吸收态**：生效槽位被永久钉在 `MinSlots`，`capacity:decode_streams` 的生效上限随之变成 1 条/实例，请求被准入门挡下并最终 503。实测（同一面 3 轮复现）可算比值的样本里 `≤0.70` 命中 **0** 行、`min = 0.7496。

- **② 的语义**：保护态的唯一目的是"停止放行新请求，让后端把积压排空"。积压已经不存在时保护态没有对象，而代价是真实的（槽位被钉在 `MinSlots`，下一个突发只能接一条）。`hold_ms` 的防抖动语义仍然完整——它约束的是"有负载时最短保持多久"，而抖动的前提是有东西可抖。
- **③ 与 ④ 的分工**：③ 是**证明**（"下界高于阈值"是把已观测到的下界与阈值直接比较的结果，不是猜测），④ 是**兜底**（信号完全缺失时停滞计数不推进，只能靠它）。③ 比 ④ 快得多：③ 只需 `guardStallWindows` 个有效窗口，④ 要等满 `hold_ms × 6`。
- **信号缺失不再让保护态永久停留**：`reading.Valid == false` 时槽位不调整，但 ② 与 ④ 同样生效（旧实现要求"恢复到 `recovery_ratio` 以下"才退出 ⇒ 信号饥饿 + 保护态是**第二个**吸收态）。

#### 恢复条件的**可达性判据**

`RecoveryRatioReachable(tg, floorMS, baselineMS)` 是一个纯算术判据：

```text
ratioFloor = floorMS / baselineMS
可达  ⇔  ratioFloor + guardRecoveryFloorMargin(0.02) < recovery_ratio
```

本机 Mock 的两个口径各验一次（`TestRecoveryRatioReachableCriterion`）：

| 口径 | 下界 | 比值 | 可达 |
| --- | --- | --- | --- |
| 块口径分子 ÷ Token 口径基线 | mock-a `8 / 11.172` | `0.71608` | ❌（> 0.70） |
| 同上 | mock-b `14 / 18.250` | `0.76712` | ❌ |
| Token 口径（§1 纯样本） | mock-a `5.83 / 11.172` | `0.52186` | ✅（< 0.70） |
| 同上 | mock-b `7.79 / 18.250` | `0.42685` | ✅ |

运行时还有一条**实测**判据（不是先验）：保护态内跟踪 `guardMinRatio`（本保护期内观测到的最小比值）与 `guardStall`（连续多少个有效窗口没有刷新该下界）。诊断面上给出

```text
recovery_reachable = guardMinRatio > 0 && guardMinRatio <= effective_recovery_ratio
```

即"**已经观测到**满足恢复阈值的比值"——它不是"应该可以"，而是"确实发生过"。`recovery_reachable=false` 且 `guard_stall_windows ≥ 3` 就是路径③的触发条件。

#### 归因：`guard_state` 与 `transition_reason`

取值**逐字取自 B15 共享接口冻结 §5**（owner: m7-control）：

- `guard_state` ∈ `normal` / `tail_guard` / `amp_guard`（两者同时为真时取更强的 `tail_guard`）
- `transition_reason` ∈ `enter_worsen_streak` / `enter_ratio` / `exit_recovered` / `exit_bounded_hold` / `exit_signal_recovered` / `decrease` / `increase` / `hold_cooldown` / `hold_hysteresis` / `hold_no_sample` / `hold_stale_baseline`（外加本仓库的哨兵 `none`）
- 必露四元组：`guard_state`、`transition_reason`、`sample_count`、`baseline_age_ms`

`guard_state` 与 `transition_reason` **合起来才完整**：保护态把槽位压下来与 AIMD 把槽位压下来都记 `decrease`，前者的 `guard_state` 是 `tail_guard`、后者是 `normal`。**同一次判定里进入优先**：进入与"压到在途水平"发生在同一次调用里，后者不得覆盖 `enter_worsen_streak`，否则诊断面上再也看不到"它进去过"。

#### `slots==1` 占比上界（可断言判据）

`ControlStateView.FloorShare = FloorSamples / SampleCount` 是"保护态不得把槽位长期钉在下界"这条要求的判据。`TestSlotsFloorShareStaysBounded` 在构造序列（基线 11.172、进入比值 0.9398、死区比值 0.71608、1 条在途、400 个样本、16 个循环）上断言：

```text
GuardEntries ≥ 10          保护态确实反复进入过（否则"占比低"没有意义）
GuardExits == GuardEntries 每次进入都能退出（活性）
FloorShare ≤ 0.25          上界；旧实现下这里是 ~1.0
最长连续 slots==1 段 ≤ 一个循环
```

#### 其它语义（不变）

**退出保护后只把槽位保守抬升 1.5 倍**（`guardReleaseSlots`），不跳回保护前的高位：直接跳回会让积压立刻重建，形成"保护↔恶化"的周期性翻转。后续由 AIMD 逐步放开。

⚠️ **退出当次调用不再进入 AIMD**（2026-09-27 修订）：原实现里退出时的 `×1.5` 抬升会被**同一次调用**里第三层 AIMD 的乘性降打回原值（B12 实测：一面 19 次有界退出，而面末 `routecache_instance_adaptive_slots` 仍是 **1**）。退出与降档不可能同时是正确的判断——退出意味着"当前口径下已经拿不到必须继续收容的证据"，因此本次判定到此为止，同时 `lastAdjustAt = now` 让冷却生效。

### 放大守卫（`routing.amplification_guard`）

**它补的是尾保护看不见的那一维**。两个信号的差别：

```text
尾保护    看"尾延迟有没有相对基线恶化"        —— 结果信号
放大守卫  看"在途并发是不是已经越过放大拐点"  —— 状态信号
```

**为什么必须两个都有**：本机 Mock 的 `tpotForCurrentLoad()` 在 `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大（封顶 4×）。于是"并发越过拐点"与"尾延迟上升"是**同一件事的两种表述**，而尾保护只看到后者，无法区分：

```text
① 后端真的变慢了（并发没变，尾延迟涨了）  → 该换实例
② 并发被我们推过了拐点（放大是必然的）    → 该降放行速率
```

两者的处置完全不同。放大守卫要求**两个条件同时成立**才收紧：

```text
① 在途请求数 > knee_inflight（已经站在放大区里）
② 尾延迟代理信号连续 worsen_windows 个窗口高于基线 × trigger_ratio
```

因此它不会被一条正常的短请求流误触发；反过来，并发越过拐点但尾延迟没动时也不介入（那说明拐点判断错了，不该按一个错的拐点去削并发）。

| 配置键 | 默认值 | 语义 |
| --- | --- | --- |
| `routing.amplification_guard.enabled` | `false` | 总开关 |
| `routing.amplification_guard.knee_inflight` | `6` | 后端的放大拐点（在途请求数）。默认 6 来自本机 Mock 实测；接真机时按后端的批处理拐点重设。**同一个值还被 M2 的 `instance_inflight_above_knee_ratio` 使用**（一个键两处消费是刻意的：两处各有一个数字会让报告里的占比无法解释守卫为什么触发） |
| `routing.amplification_guard.trigger_ratio` | `0.85` | 进入阈值（与尾保护同值：两者看的是同一个信号，用不同的数只会让"哪个先触发"变成偶然） |
| `routing.amplification_guard.recovery_ratio` | `0.70` | 退出阈值，必须严格小于进入阈值 |
| `routing.amplification_guard.worsen_windows` | `3` | 进入所需的连续恶化窗口数 |
| `routing.amplification_guard.hold_ms` | `10000` | 守卫态最短保持时间 |

**触发后的动作是"把槽位钉到拐点"**（两个方向都钉）：

```text
槽位 > 拐点  → 降下来（这就是"降放行速率"）
槽位 < 拐点  → 抬上去（控制器初值默认是 MinSlots=1；只降不抬会把实例
              压到远低于拐点，而我们要的是"并发不超过拐点"，
              不是"并发尽可能低"）
```

抬升幅度受配置硬上限（`localCfg`）钳制，且只在守卫态内部发生——不会抬到配置之上，也不绕过任何准入门。

**退出的两个条件缺一不可**：尾延迟回到 `recovery_ratio` 以下，**且**在途已经回落到拐点以内。只看前者会在"并发还压着拐点、只是某一窗口抖动"时退出，下一次判定又立刻进入 —— 表现为守卫以每个决策为周期翻转，比一直守着更糟。

**本层不丢弃任何已有请求**：它只改"允许几条新的进来"，不触碰任何在途计数，也不存在任何驱逐路径（见禁止事项 33）。

### 前缀缓存与负载的**联合**决策（第 8 项方案）

**问题**：前缀亲和能省 prefill，但它会把相同前缀的请求持续引向同一实例。既有的两层缩放（`AffinityGate` 看"实例整体忙不忙"、`AffinityOverride` 看"它的 decode 压力相对集群多高"）都回答不了两个问题：

```text
① 这笔前缀命中**值不值**？              → 命中换回的 prefill 时间 vs 压进去的 decode 积压
② 这个热点前缀是不是被**某个实例独占**？ → 单前缀的派发份额
```

**机制前提（必须与本文一起读）**：引擎侧的前缀缓存在 `--cache-ram` 里，与 **slot 的 KV 池分离** ⇒ 命中一个前缀在 slot 池里**只占 1 个 token**。因此

```text
"命中 token 数" 减少的是 prefill 计算量  ← 这是收益
"命中 token 数" 占用的 KV 池只有 1 token  ← 这几乎没有代价
```

**不得**把命中 token 数当成 KV 占用去算压力（那会把亲和代价高估三个数量级），也**不得**把"目录里记着"当成命中（KV 会在压力下被换出，那不是事实）。

#### 收益侧：`prefix_saving_ms / decode_pressure_ms`

```text
prefix_saving_ms = 实际命中 token × prefill_ms_per_token     （prefill 速率来自 M4 的 EWMAPrefillMSPerToken）
decode_pressure  = effective_tokens_inflight × TPOT          （既有 decodePressureOf，与 instance_decode_pressure_seconds 同口径）
ratio            = prefix_saving_ms / decode_pressure_ms     （盈亏平衡点 prefixSavingBreakEven = 1.0）
```

语义是"**多压给这个实例 1 毫秒的 decode 积压，能换回几毫秒的 prefill 节省**"。实际命中 token 来自 M4 的后端自报累计计数器（`BackendPrefixCachedTokens` / `BackendPrefixCacheQueries`），按区间取增量：

| 情形 | 处理 |
| --- | --- |
| 首次读数 | 只建立基线（没有前值就算不出增量） |
| 计数器回绕/重置 | 丢弃本区间增量并重建基线——**不产生负收益** |
| 后端不暴露该计数器 | 保持上一次读数（本机 Mock 就是这种情况），**不把缺失当成 0** |
| 没有 prefill 速率样本 / 压力算不出 | `invalid` ⇒ **不削弱压力判据**（拿猜出来的收益去削弱保护 = 把推断当确证） |

**收益闸**（`prefixBenefitSoftensPressure`）：`ratio ≥ 1` 时，压力判据本来要降权/打破亲和的那笔**整笔撤销为 `keep`**（系数 1.0）。它是一个作用在既有结论之上的**二值闸门**，不是第二套判据：

- **不新增 `Mode` 取值**：`mode=break ⇒ factor=0` 是既有单测与 M2 标签口径共同依赖的不变式，软化只能通过"把结论改成 keep"表达；
- **过载那一档不参与软化**：它读的是过载门自己的状态机（带迟滞），比"前缀划不划算"更确定。

#### 份额侧：热点前缀的软归属

```text
cap    = (1 / cluster_size) × (1 + cumulative_share_margin)
share  = 该实例在该前缀上的**指数衰减**派发份额（prefixShareDecay = 0.995）
factor = 1                    份额 ≤ cap
factor = clamp01(cap / share) 份额 > cap
```

**为什么是"软归属"而不是"硬上限"**：硬上限（超过就完全不给亲和）会在阈值处翻转，而翻转的代价是"前缀缓存白算一次"——比轻微倾斜更贵。连续衰减的系数让超发越多惩罚越重，同时保留"它确实是持有者"这一事实（系数恒为正，不会归零）。

**为什么复用 `routing.cumulative_share_margin`**：它与既有的"派发份额门控"回答的是**同一个问题**（"某一侧是不是长期拿走了大部分流量"），只是分母从"全实例"收窄到"单前缀"。给两处各配一个余量只会多出一种配错的方式。**不新增任何 M0 配置键。**

**样本门槛**：单前缀派发计数少于 `prefixShareMinSamples = 8` 时不给占比（门槛之下份额噪声极大：两实例集群里"两次都命中同一个"有 50% 的自然概率）。

**落点**：

```text
AffinityNorm = AffinityRaw × AffinityGate × AffinityOverrideFactor × prefixHotShareFactor
```

热点份额系数**只影响亲和（奖励项）**，不影响任何硬过滤或准入——打破亲和 ≠ 剔除实例。

#### 前缀标识的来源（`PrefixKeyProvider`，可选扩展）

M7 不自己算前缀哈希（定义在 M9 的 `ExtractPrefix`，而入参规范化是与 M8 的隐式字节级契约，在 M7 里重算必然漂移）。它通过**可选接口**发现能力：

```go
type PrefixKeyProvider interface {
    PrefixKey(body []byte) string   // 空串表示没有可共享前缀
}
```

`internal/api/affinity.go` 的适配器实现它（复用同一个哈希缓存，每个请求仍然只算一次规范化 + 哈希）。**未实现该接口时本层整体退化为不生效**（系数恒为 1.0、不记录任何份额状态），而不是编译失败——给 `AffinityProvider` 加方法会破坏既有假实现与第三方注入点。

#### 向后兼容

`routing.affinity_override.enabled` 默认 `false`。关闭时：前缀哈希**一次都不算**、份额与命中增量**一条都不记**、系数乘法被整体跳过 ⇒ `AffinityNorm` 与引入本项之前**逐位一致**，且 `ControlSnapshot()` / `PrefixControlSnapshot()` 均为空。由 `TestPrefixJointOffKeepsAffinityBitIdentical`（断言 `math.Float64bits` 相等，并故意塞入"一旦被读到就必然改变结果"的 41 次派发份额）与 `TestPrefixKeyProviderAbsentDegradesCleanly` 守着。

#### 诊断入口

`/debug/instances` 的每个实例新增 `prefix_joint` 对象（纯新增字段）：

| 字段 | 语义 |
| --- | --- |
| `hit_tokens` / `hit_tokens_total` | 最近区间 / 累计的**实际命中**前缀 token 数 |
| `prefix_saving_ms` | 命中折算出的 prefill 节省（毫秒） |
| `decode_pressure_ms` | 同口径的 decode 压力（毫秒） |
| `prefix_saving_pressure_ratio` / `ratio_valid` | 二者之比与有效位 |
| `max_prefix_share` / `max_prefix_share_key` | 该实例在所有被跟踪前缀上的最大份额与它的**脱敏短哈希**（前 8 位，不进标签） |
| `affinity_hot_share_factor` / `hot_share_prefix_key` | 软归属系数的最小值（1 = 未超发）与产生它的前缀短哈希 |
| `affinity_benefit_softened_total` | 收益闸累计生效次数 |

`/debug/instances?explain=<model>` 的每个候选新增（§8 冻结字段名）：`affinity_pressure_penalty`（= 生效的惩罚系数，与既有 `affinity_override_factor` **是同一个数**：前者是冻结接口的对外名、后者是不得改名的既有字段）、`prefix_hit_tokens`、`prefix_saving_ms`、`prefix_saving_pressure_ratio`、`prefix_saving_ratio_valid`、`affinity_hot_share_factor`、`affinity_benefit_softened_total`。既有字段名与含义**一个都没改**。

> ⚠️ **已知差异（先于本次改动存在）**：诊断接口以 nil body 调用打分，因此 `PrefixKey` 在诊断面上恒为空串 ⇒ 热点份额系数不参与诊断打分。这与 `ContextNorm` 的口径差异同源（`Explain` 用裸 `needTokens`、`Pick` 用 `needTokens + ContextSafetyMarginTokens`），在本文档登记为未闭合项。
> ⚠️ **`affinity_benefit_softened` 的当次布尔量没有落在 `ScoreBreakdown` 上**：B15 共享接口冻结 §0 把 `Decision` / `ScoreBreakdown` 的新增字段划归 **m7-signals**，M7 只读消费。因此本层用自己拥有的累计计数（`affinity_benefit_softened_total`）保留归因；逐次布尔量待 §0 的 owner 加字段后接入。

### 已知未闭环项：`target_utilization`（规范 §四 的"利用率 75%~85%"）

`routing.adaptive.target_utilization` 默认 `0.80`，但**它不参与控制律，只用于诊断与报告**（`DefaultAdaptiveTargetUtilization` 的注释原文即"仅诊断"）。

⇒ **规范 §四 的"后端利用率约 75%~85%"这条目标目前没有闭环**：控制器实际优化的是**尾延迟**，"利用率"是它的**结果**而不是它的**目标**。把这句话写进契约而不是留在代码注释里，是因为"配置里有这个键"很容易被读成"这个目标被控制了"。

要闭环它需要的是**以利用率为被控量**的反向控制（例如用 `Σ output_tokens/s ÷ 实例容量上界` 作为偏差量），而本机 Mock 不暴露容量上界 ⇒ 当前**无法给出**这个被控量。**本项如实登记为未闭环，不作为"已实现"计。**

### 已知结构性副作用：`capacity_aware` 下前缀亲和**不进排序键**

`routing.strategy: capacity_aware` 时，`Pick` 的打分环用 `work.Score` **覆盖**排序键 `b.Cost`：

```text
b.Cost = work.Score        （scheduler.go 的 capacityMode 分支）
```

而 `sort.SliceStable` 与 tie 路径（`pickRandomAmongTies`）**都只读 `Cost`**。因此：

| 事实 | 说明 |
| --- | --- |
| 「不能让 prefix affinity 抵消 TPOT 保护」 | **结构性满足**：亲和根本不进排序键，不是"被削掉了"而是"没参与" |
| **代价** | **亲和在该模式下彻底失效**。它只在 `ScoreBreakdown` 里留痕（`AffinityRaw` / `AffinityGate` / `AffinityOverrideFactor` / `AffinityNorm`）供解释，**不影响任何选点** |
| 症状 | 「亲和开了但零收益」。排查时必须先确认 `route_decisions_total{strategy}` 是 `lowest_capacity_pressure` / `capacity_tie_break_weighted_random`，否则会把一个结构性事实当成 bug |

**这不在任何既有文档里，是本次补记的副作用。** 若要让亲和在该模式下重新生效，需要把亲和折进 `work`（乘性缩放）或改成两级排序键——两者都改变量纲语义，属于需要先报告的改动。

### M10：容量评分的扩展项（`+ β·p95_tpot + γ·p95_queue_wait + uncertainty`）

评分公式的完整形态：

```text
score = work / capacity × kv_pressure_penalty
      + beta  × (p95_tpot_ms   / p95_tpot_normalize_ms)
      + gamma × (predicted_wait_ms / queue_wait_normalize_ms)
      + uncertainty_weight × (1 − confidence)
```

| 配置键 | 默认值 | 语义 |
| --- | --- | --- |
| `routing.capacity.beta_p95_tpot` | `0` | 尾 TPOT 项的权重 β。**0 = 关闭** |
| `routing.capacity.p95_tpot_normalize_ms` | `50` | 该项的归一化参考（毫秒），与 `routing.tpot_normalize_ms` 同值 |
| `routing.capacity.gamma_queue_wait` | `0` | **预测排队等待**项的权重 γ。**0 = 关闭** |
| `routing.capacity.queue_wait_normalize_ms` | `1000` | 该项的归一化参考（毫秒） |
| `routing.capacity.uncertainty_weight` | `0` | 不确定度惩罚的权重。**0 = 关闭** |

四项权重**默认全为 0**，且权重为 0 时每一项的贡献是**精确的 0**（不是"很小"）⇒ 不配置时公式退化成纯 `work/capacity × kv_penalty`，与引入扩展项之前逐位一致。

三条必须一起读的语义：

1. **后两项必须归一化再加**：`work/capacity` 是无量纲比值（量级 0~几），而 p95 TPOT 是毫秒（量级 10）、预测排队是毫秒（量级 10³）。直接相加等于"用排队等待的绝对量级压死其余全部因子"，权重失去可调性。
2. **`γ` 项用的是"预测排队等待"而不是"实测排队等待"**：`predicted_wait_ms = inflight_tokens / throughput × 1000`，即"把该实例上剩余的在途 Token 串行做完要多久"。它与 `capacity` 同源自洽（同一个吞吐估计），而**实测排队时长在每实例维度上并不存在**（M4 的 `QueueDepth` 是瞬时深度、不是等待时长）。这一点是与规范原文的**刻意差异**，登记在此。
3. **`uncertainty` 的判据是本次吞吐取值的来源**，不是某个连续量：`fresh` → confidence 1.00 / `last` → 0.75 / `cluster` → 0.25 / `min` → 0.00，`penalty = weight × (1 − confidence)`。给 `last` 较高置信度是因为它虽然是旧值、但**是该实例自己的实测值**，比集群中位数更贴近它的真实速度。

**量纲标定没有现成基准**：`β` 与 `γ` 要与 `work/capacity` 相加，而后者是"等价请求数 ÷ (Token/秒)"这样一个没有物理意义的复合量纲。⇒ **加数项必须由实测定标给出**，而本轮禁止跑压测 ⇒ 只能给出键与默认 0，**无法给出可用值**。

### 长请求预留解码槽位（`routing.admission.*.reserved_decode_slots_long`）

**问题**：一条长请求一旦开始 decode 就占用槽位很久，而短请求到达更频繁。不预留时，一个被短请求持续填满的实例会把长请求**全部**挡在门外——症状是"长请求的 P99 比短请求高一个数量级，而实例看起来并不满"，因为挡住长请求的那些槽位全被短请求占着。

**做法**：`AdmissionBudget` 新增一维 `ReservedDecodeStreamsLong`（只在上限 > 0 且本字段 > 0 时生效）：

```text
long / xlong 档   生效槽位 = MaxDecodeStreams
short / medium 档 生效槽位 = MaxDecodeStreams − ReservedDecodeStreamsLong
```

**预留是单向的**：它只收紧短档的额度，不改变长档的额度，也不新开一条准入路径（仍然走同一个 `admissionVerdict` / `tryReserve`）。保留数被夹在 `[0, MaxDecodeStreams)` 之内：等于或超过上限会让短档额度变成 0（等价于把短请求完全关掉），M0 会在加载时按**生效值**拒绝这种配置，M7 的 `effectiveDecodeStreamLimit` 再兜底夹到"上限 − 1"。

**接口变化**：`admissionVerdict` 的签名新增 `class OutputClass` 参数，`reserveRequest` 新增 `Class` 字段。档位只影响解码流槽位这一维，其余三维与档位无关。**禁止事项 24（不得合并两道门的拒绝）不变**——预留不构成第二套准入。

### 容量释放时的队列前缀亲和

`Scheduler.EnqueueInput(ctx, class, inputTokens, model, body)` 在入队时准备前缀查询。实例释放容量后，`routing.queue.release_affinity_scan` 可在选定队列的前 N 个位置内优先放行亲和该实例的请求。有亲和的队首保持优先，否则选符合档位条件且亲和度最高的等待者，同分先到先出。输入权重按原始档位分配。在原始档位有等待者时，较早到达的老化请求最多借用该档每轮的一个额度。亲和扫描允许相同原始档位参加，使用晋档额度时也允许更短的原始档位参加，候选均须与队首的有效档位相同。未启用输入权重时，显式老化优先级直接放行队首。队首最多被跳过 N−1 次，扫描无匹配时放行队首。派发仍由 `Pick` 执行容量检查、选点和原子预留。

### 队列 aging（`routing.queue.aging_ms`）

放行顺序是"短请求优先 + 长请求保底份额"，而保底份额按**次数**分配、**不看等待时长**：在"短请求持续到达"的负载下，一个长请求可以一次次被保底额度排在后面，长期拿不到放行机会（规范 §三 点名的"长请求不能永久饿死"）。

**做法**：长队列的**队首**年龄达到 `aging_ms` 时，越过保底额度直接放行一次，并把 `longCredit` **归零**。

| 配置键 | 默认值 | 语义 |
| --- | --- | --- |
| `routing.queue.aging_ms` | `0` | 长请求老化阈值（毫秒）。**0 = 不启用**，放行顺序与引入它之前逐位一致 |

三条语义：

1. **只看长队列的队首**：短队列在两路竞争里始终优先（除非保底额度到 1），唯一会被饿死的是长请求；而队列是 FIFO，队首就是最老的 ⇒ 扫全队列只是把 O(1) 变成 O(n)。
2. **放行后额度归零而不是减 1**：老化是一次**透支**。只减 1 的话下一个长请求仍可能立刻靠剩余额度再拿一次，累计效果会推翻"短请求优先"。归零让 aging 的作用严格限定在"不被饿死"，不改变长期的档位构成。
3. **`aging_ms` 必须小于 `max_wait_ms` 的生效值**：否则长请求会在老化生效之前先被等待超时拒绝，aging 看上去开着、实际永远不会生效。M0 按生效值拒绝这种配置（`max_wait_ms` 未写时生效值是 2000），M7 的 `normalizeQueueConfig` 再兜底收敛为 0。

**证据**：`QueueStats.AgedGrants`（因老化放行的次数）与 `LongGranted` 分开计数——只看后者无法回答"长请求是拿到了保底份额，还是靠老化才没被饿死"：前者说明份额配得合适，后者说明份额不够、aging 在替它兜底。

### 分离式准入：按每个实例**自己的**服务曲线拐点（knee，第 5 步）

**问题**：把 `max_decode_streams` 统一压到一个全局常数（例如 6）是错的。两个后端的最佳并发拐点本来就不同——本机 Mock 的启动参数是 `tpot 8ms / base 120` 与 `tpot 14ms / base 260`，拐点差一倍以上。统一压到 6 的结果只有两种：掐死快节点，或者压不住慢节点（慢节点在 6 上就已经进了放大区）。

**做法**：每个实例**独立维护**自己的 knee concurrency，来源是"**纯 TPOT 随负载曲线**"的**在线估计**（由 M7 信号层实现，M7 准入只**消费**）：

```text
knee(i)          ← 信号层的在线估计（样本充足时）
knee(i)          ← 配置下界 DefaultStreams（样本不足 / 无信号时）
生效槽位(i)      = clamp(knee(i), floor, configured_max_decode_streams)
floor            = max(MinStreams, MinKneeStreamFloor=2)     # 硬地板，不得为 1
```

**读取口是接口而不是字段**：

```go
// 由 M7 信号层实现（m7-signals / M4）
type KneeSource interface {
    KneeConcurrency(model, instanceID string) (knee int64, samples int64, ok bool)
}
```

| 接入方式 | 是否需要改 M12 |
| --- | --- |
| `*registry.Registry` 直接实现 `KneeSource`（信号层把拐点挂到 M4 上） | **不需要**：`NewScheduler` 用类型断言自动接管 |
| M12 注入一个适配器（例如把 `Signals.KneeConcurrency` / `Signals.KneeSamples` 两个字段包成方法） | 需要 |

**M7 不自己估计 knee**：另起一套拟合会造出第二套采样与第二个真相来源，而两者的一致性没法靠测试长期守住（禁止事项 44）。

**三项预算由 knee 分离推导**（只在配置那一项为 0 = 未限制时才派生，显式配置的更强声明不被覆盖）：

| 预算 | 派生值 | 观察量 | 拒绝原因 |
| --- | --- | --- | --- |
| 请求数 | `knee × request_factor` | 在途请求数（含 prefill / 排队） | `ReasonConcurrency` + `Dimension=inflight_requests` |
| 输出 Token 工作量 | `knee × tokens_per_stream` | `effectiveTokensInflight` | `ReasonCapacityGate` + `Dimension=inflight_tokens` |
| 解码流槽位 | `knee`（夹在上限与地板之间） | `ActiveDecode` + 未提交预留 | `ReasonCapacityGate` + `Dimension=decode_streams` |

**请求数预算与 Token 预算的拒绝原因必须分开**（任务书硬要求，共享接口冻结 §3）。上表里两条的 `Reason` 与 `Dimension` 都不同，因此可以各自映射到稳定的准入拒绝原因（owner: m7-admit）：

```go
const (
    AdmissionRejectRequestBudget = "admission_request_budget"
    AdmissionRejectTokenBudget   = "admission_token_budget"
    AdmissionRejectDecodeSlots   = "admission_decode_slots"
    AdmissionRejectTokenRate     = "admission_token_rate"
)
func AdmissionRejectReasonOf(r Rejected) string          // 纯函数
func (d *Decision) AdmissionRejectReason() string        // 主要的那一个
func (d *Decision) AdmissionRejectReasons() []string     // 出现过的全部（去重保序）
```

**为什么必须是四个值而不是一个 `admission_rejected`**：它们回答四个完全不同的问题——请求数满要削峰或换后端（流量整形）、Token 工作量满要扩容（容量）、槽位满要加实例（并发度）、速率满要降注入速率。合并之后任何指标面都回答不了"这一轮该做哪一件事"。

**硬地板 `MinKneeStreamFloor = 2` 不是调参口，而且不可配置**。它是包里常量，**配置里没有这个键，M0 也不应新增**。历史缺陷的形态是：槽位从 0 起步、经 `min_slots` 落到 **1**，于是每个实例只允许一条解码流，准入门把其余请求全部挡下并最终 503——表面上 TPOT 变好了，实际是大部分请求根本没被服务。因此：

- 配置把 `knee.default_streams` 或 `knee.min_streams` 写成 1 ⇒ `normalizeKneeConfig` 收敛回 2；
- 配置把 `max_decode_streams` 写成 1 ⇒ 生效值仍抬到 2（M0 应在加载阶段先拒绝这种配置，M7 这里兜底）；信号层若报出拐点 1，同样被抬到 2；
- `initial_slots` 的"0 = 取 min_slots"老语义在 knee 生效时**被替换为"取校准后的 knee"**（夹在 `[floor, 上限]` 内），实现在 `controlObserveWithKnee`：它**先抬地板、再定初值**，顺序反了会出现"初值 1 被抬到 2、但已经写进 `controlState`"的半生效状态。

**证据**：`TestKneeFloorSurvivesConfiguredOneStream` 专门断言"即使把 `max_decode_streams` 配成 1，地板仍是 2"（覆盖 配置压低 / 拐点估计为 1 / 下界配成 1 三个来源），并带反证（关掉 knee 后生效值就是配置原值 1）。断言里写**字面量 2** 而不是引用常量：引用常量会让"把常量改成 1"也一起通过，变成恒真断言。禁止事项 56 登记了这条红线。

**短长分离保留资源**（复用既有的 `reserved_decode_slots_long`）：long / xlong 用满 knee 槽位，short / medium 先让出保留数。**xlong 不得无限占用所有解码槽位**——它的上限同样是 `knee`，且 long / xlong 的工作量按**预计 decode token** 计入 Token 预算（`RequiredTokens = prompt + expected_output`），而不是"和短请求一样占一个名额"。

**准入的目标是把每个实例稳定在 knee 附近，不是越低越好**：knee 低于它 → 容量浪费、请求被无理由排队；knee 高于它 → 进放大区、TPOT 恶化。因此"样本不足时不降槽位、不做负面推断"（共享接口冻结 §4）：回退到配置下界，而不是回退到 1。

**调试入口**：`KneeSnapshot()` / `KneeStreamLimits()` / `KneeLimitsDescription()` 与 `EffectiveAdmissionBudgetFor(id)`；启动日志 `routing_strategy_mode` 的 `admission` 字段里追加 `knee=...` 一段（由 `AdmissionDescription` 给出）。

**向后兼容**：`AdmissionConfig.Knee.Enabled` 默认 `false`。knee 生效需要**两个条件同时成立**：

1. 准入总开关 `routing.admission.enabled` 打开；
2. 要么显式配置 `knee.enabled: true`，要么信号层已注入 `KneeSource`。

**两条启用入口，其中一条不需要 M0/M12**——这一点必须写进契约，否则 knee 会变成"只能等 M0 落地才能用"：

| 入口 | 需要 M0 新增 `routing.admission.knee.*`？ | 需要 M12 装配？ |
| --- | --- | --- |
| **信号层注入**：`*registry.Registry` 实现 `KneeSource`（或 M12 注入适配器），且 `routing.admission.enabled: true`（这个键**早已存在并已装配**） | **不需要** | 方式①（Registry 直接实现）**不需要**；方式②（适配器）需要几行 |
| **显式开关**：`routing.admission.knee.enabled: true` | 需要 | 需要 |

也就是说：**在 M0 落地之前，knee 已经可以经信号层注入启用**；显式开关只是让"没有信号源时也用配置下界跑 knee 语义"成为可能（以及让"这轮实验开了 knee"在 YAML 里可见）。

两者都不满足 ⇒ `kneeEnabled` 为 false ⇒ knee 那一段**一次都不读**（连信号源都不会被调用），选点、成本分与错误码与引入本项之前**逐位一致**。这一条由 `TestKneeOffKeepsPickBitIdentical` 守着：它在关闭态下塞入"一旦被读到就必然改变结果"的拐点与参数（拐点 1、下界 1、样本门槛 0），断言 `math.Float64bits(cost)` 相等，并断言**信号源被调用 0 次**，再用一次反向对照证明该断言不是恒真的。

### 一次入队 + 容量释放精准唤醒（第 6 步）

**问题**：改造前的形态是 M11 在 `queue.Wait` 之后**反复**调用 `Pick`——被放行一次就重入一次，失败就重新入队，直到等待窗口耗尽。两个后果：

1. `queue_reentries` 随等待时长线性增长（放行 5 次就是 5 次重入），"高频重入"成为常态；
2. **放行本身不检查容量**：一次容量释放把等待者唤醒，它去 `Pick` 才发现名额早被抢走了，这次唤醒纯粹是空转——而空转的代价是一次完整的两阶段决策。

**做法**：把"放行"与"复检"合成**同一步**，并且请求**只入队一次**。

```text
Pick 因容量不足失败
  → Queue.Enqueue(ctx, class, dispatch)     ← 只调用一次，拿到返回值即终态
      ├─ 队列满              → ErrQueueFull（429）
      ├─ 等待上限到          → ErrQueueWaitTimeout（503 + 容量原因）
      ├─ 客户端离开          → ctx.Err()（499）
      └─ 容量释放事件到达    → 队列自己执行 dispatch() = Scheduler.Pick
                               ├─ 成功 ⇒ 交付**新 Lease**（reentries = 1）
                               └─ 复检次数用尽 ⇒ ErrQueueRedispatch（503 + 容量原因）
```

**释放顺序是契约，不得颠倒**（共享接口冻结 §6）：

```text
Lease.Commit / Cancel（或 WorkTicket.Finish）
  → 真正减少 inflight / token / decode 计数（可见状态已更新）
  → 发布 capacity-release 事件（实例 + lane/tier + 释放额度）
  → dispatcher 被唤醒后【原子复检】→ 发放新 Lease
```

实现上由 `releaseReservation` 保证：计数在同一把锁内先减完、**出锁之后**才发布事件（出锁还有一个必要理由：复检会回调 `Pick` 去拿调度器锁，持锁发布就构成 `s.mu → q.mu → s.mu` 的自锁死）。**禁止先唤醒后释放**：被唤醒的那次复检必然落空，既烧掉一次复检额度又虚增唤醒次数。`TestQueueReleaseOrderPrecedesWakeup` 在复检回调里读 `ReservedSnapshot()`，断言它已经是 0。

**合并唤醒（coalesced wakeup）**：事件按 `(instance, lane)` 合并——同一实例同一档位的多次释放，如果上一次还没被消费就并成一条（`merged++`），**不产生第二次唤醒**。没有这一步，一次长请求的每个 decode 进度回调都会变成一次完整的两阶段决策，而它们指向的是同一份刚腾出来的容量。不同实例、不同档位**不得**合并（否则一台实例的释放会去唤醒另一台的等待者）。

**只唤醒对应的 lane/tier**：放行顺序里事件定向的优先级高于"短优先 + 长保底"，因此**长档的释放先放行长请求**（否则 `longCredit` 只有 0.2 < 1，既有顺序一定先放短请求）。

**事件定向是偏好而不是过滤**（work-conserving）：指定的档位为空时**回退**到另一档放行。空闲容量不允许因为有档位偏好而空等。`QueueStats.TargetedGrants` / `FallbackGrants` 把两者分开计数：前者非零证明定向生效，后者非零证明没有空等。

**一次入队 / 次数有界**：复检次数上限是 `routing.queue.max_redispatch_attempts`（默认 3）。因此

```text
一次请求的 Pick 调用次数 ≤ 1 + max_redispatch_attempts      ← 正式判据
queue_reentries ∈ {0, 1}          （"入队后有没有发生过重新派发"）
```

**判据必须可机器读取**（验收要看 `queue_reentries ∈ {0,1}`，只靠"测试通过"这一位信息不够）：

| 面 | 可读什么 | 可见性 |
| --- | --- | --- |
| **访问日志**（正式面，逐请求） | `queue_pick_calls`（= `1 + queue_redispatch_attempts`）/ `queue_redispatch_attempts` / `queue_reentries` | 每次请求都写 |
| 运行时诊断 | `QueueStats.RedispatchAttempts` / `RedispatchSucceeded` / `RedispatchFailed`；`EnqueueOutcome.RedispatchAttempts` / `Reentries` | 随时可读 |
| 测试日志 | `TestQueueBoundCriterionIsMachineReadable` 输出一行带稳定前缀 `M7-QUEUE-BOUND:` 的单行记录 | **只在 `go test -v`（或该用例失败）时可见**——`go test` 对通过的包只打印一行 `ok` |

验收命令固定写成（**不要**指望不加 `-v` 也能看到那一行）：

```bash
go test -count=1 -v -run TestQueueBoundCriterionIsMachineReadable ./internal/routing/ | grep '^M7-QUEUE-BOUND:'
```

实测输出（`max_redispatch_attempts = 2`）：

```text
M7-QUEUE-BOUND: pick_calls=3 upper_bound=3 max_redispatch_attempts=2 queue_reentries=1 redispatch_attempts=2 capacity_reason="已达并发上限" admission_reason="admission_request_budget"
```

等待窗口 100ms 与 400ms **都是总计 3 次**（1 次入队前失败 + 2 次队列内复检）——**不随窗口增长**；成功路径更紧，恰好 2 次且 `reentries == 1`。改造前该数随等待时长线性增长。

**兜底节拍不盲试刚入队的请求**：调用方是在 `Pick` 已经失败之后才入队的，此刻立即复检几乎必然再失败一次，而每次失败都吃掉一份复检额度。因此普通放行（非事件驱动）只挑"入队已满一个 `retry_interval_ms`"的等待者；老化与事件定向不受这条限制。这是"事件驱动"与"轮询"的分界。

**deadline + aging（两档都老化）**：

| 机制 | 保护谁 | 说明 |
| --- | --- | --- |
| `deadline = enqueued_at + max_wait_ms` | 全体 | 到点的等待者不再消耗一次完整决策，直接以 `ErrQueueWaitTimeout` 收尾 |
| aging（队首年龄 ≥ `aging_ms`） | **两档** | 越过保底额度**也越过事件定向**放行一次。长档需要它是因为保底份额按次数分配；短档需要它是因为定向唤醒可以被长档持续占用 |

**放行顺序（顺序是契约，不得改）**：

```text
① 长档保底额度 ≥ 1（long 非空） → 放行长请求          ← 与老化、事件定向无关的硬承诺
② 老化：某一档队首年龄到阈值    → 放行该档            ← 越过事件定向
③ 事件定向：事件指定的档位非空  → 从该档取            ← "只唤醒对应 lane/tier"
④ 既有顺序：短优先 / 长兜底                            ← 普通放行
```

**① 必须排在 ② 之前**：老化对**长档**是一次透支（放行后 `longCredit` 归零），对**短档**却没有任何额度代价。若老化整体排在保底之前，一批**已老化的短请求**可以一次次插在保底前面，把长请求无限期推后。实测（`TestShortAgingDoesNotStarveLongCredit` 的变异记录）：份额 0.5、5 个已老化短请求 + 1 个新鲜长请求，旧顺序把长请求推到**第 6 位**（= 完全饿死），新顺序把它放到第 2 位（满足"每 `ceil(1/share)` 次放行至少一次"）。

要注意的是：这一步**没有改变长档老化的既有语义**——额度 < 1 时老化仍然越过保底（长档老化的价值本来就只在这条路径上）；额度 ≥ 1 时保底先拿，那是承诺而不是偏好。

**证据**：`TestShortAgingDoesNotStarveLongCredit` 断言长档必须出现在前 `ceil(1/share)` 次放行之内，并带上级要求的反证——**关掉短档 aging 重跑同一场景，长档的位置与整条放行顺序必须完全相同**（即短档 aging 不得改变长档待遇）。`ShortAgedGrants != 0` 同时保证该场景确实覆盖了短档老化。

`QueueStats.AgedGrants` 是两档的老化放行总数，`ShortAgedGrants` 单列短档——后者非零说明"短请求被长档的定向唤醒阻塞过"，与"长请求被份额饿死"的处置完全不同。

**队列满 / 超时 / 客户端取消分别统计**：

| 计数 | 触发 | 语义 |
| --- | --- | --- |
| `RejectedFull` | 入队时该档已满 | 429（限流，退避可恢复） |
| `TimedOut` | **队列自己**判定超过等待上限 | 503（服务端容量事实） |
| `ClientCanceled` | 调用方 ctx 取消且**未到**等待上限 | 499（客户端行为，与服务端是否过载无关） |
| `RedispatchFailed` | 复检次数用尽 | 503（同一个 503，但成因靠 `RedispatchAttempts` 区分） |

`Canceled` 是 `Wait` 路径的既有计数（**语义一字未改**）。

**任何 503 都必须有明确的容量原因**：`EnqueueOutcome.CapacityReason`（`FilterReason`）与 `CapacityAdmissionReason`（准入拒绝原因枚举）来自复检失败时**最后一次决策**里第一个"忙"族的剔除项——不是从中文文案里反推。M11 把它写进访问日志的 `queue_capacity_reason`。

**为什么 `queue_rejected_total{reason}` 不新增取值**：M2 的标签枚举是 Grafana 红线。复检用尽在语义上同样是"后端腾不出容量"，因此**复用** `wait_timeout`，与"等满窗口"的区别由访问日志的 `queue_redispatch_attempts` 表达。

**调试入口**：`QueueStats.ReleaseWakeups`（键为 `<lane>|<coalesced>`）是共享接口冻结 §7 的 `routecache_capacity_release_wakeups_total{lane, coalesced}` 的数据源——**M11 只做透传**，不自己统计（两处各数一遍必然分叉）。

**向后兼容**：`QueueConfig.Enabled` 默认 `false` 时 `Enqueue` 返回 `ErrQueueDisabled` 且**一次都不调用复检回调**；`Wait` 路径（放行不复检）的语义与记账与引入本步之前逐位一致，既有 `grantOne` 驱动的放行顺序测试一字未改地通过。

### 瞬时 TPOT 的单位（M6）：新增一份单位正确的信号

**缺陷**：`Signals.InstantTPOTMS` 的单位是**毫秒/输出块**，而块大小由后端决定。本机 Mock 是 `step = len(runes)/completionTokens + 1` ⇒ short 档约 `+1/96`、xlong 档约 `+1/1024`，**逐档相差约 10 倍**。于是同一个实例、同一时刻的瞬时 TPOT，**取决于在跑的是哪一档请求**；而 `estimated_completion` 把它当**首选**信号（`pickInstantTPOT` 的第一档），EWMA 又把四个档位混在一起 ⇒ **路由决策的输入本身是档位污染的**（客户端独立标定的折算因子跨度 38%：short 0.868 / medium 0.729 / long 0.984 / xlong 0.920）。

**处理方式（第三条路：既有语义不动，新增一份）**：

| 项 | 处理 |
| --- | --- |
| `Signals.InstantTPOTMS` / `InstantTPOTSamples` / `InstantTPOTAt` | **一字未改**（已发布口径；改它会破坏跨二进制可比性——各面实验用的二进制不同，口径一变就再也对不上） |
| **新增** `Signals.InstantTPOTTokenMS` / `InstantTPOTTokenSamples` / `InstantTPOTTokenAt` / **`InstantTPOTTokenDerived`** | 单位是**毫秒/输出 Token**。由 M4 的 `OnRequestDecodeUnit` 在请求结束时写入 |
| 折算口径 | `InstantTPOTTokenMS = InstantTPOTMS × (已生成块数 / (输出 Token 数 − 1))` |
| 拿不到 usage 时 | 按 `routing.progress.fallback_tokens_per_chunk` 折算，并**把 `InstantTPOTTokenDerived` 置真**（折算值必须能被识别出来，否则"这个数是实测的还是估的"在报告里无从区分） |
| 两者都没有时 | **不写新信号**（写 0 会被读成"每 Token 零耗时"= 无限快，方向危险） |

`pickInstantTPOT` 的读取顺序变成：

```text
instant_token_derived / instant_token   ← 新增，单位正确（优先）
instant                                 ← 块口径原值（回退，语义未变）
ewma / backend / cluster                ← 原顺序不变
```

**回退是刻意的**：非流式请求不产生新信号，此时跳过 instant 档会让它们比改动前更差；回退顺序保证"不会比以前更差"，而新信号一旦可用就自动接管。`ScoreBreakdown.EtaSource` 因此会多出 `instant_token` / `instant_token_derived` 两个取值。

**注意它不改变"同一次决策里谁赢"这件事的队列项**：`1/k(C)` 对两个候选是同一个数（诊断文档 §7 的判定）。修它影响的是**跨档、跨轮次的数字可比性**与**报告里的按档 P99**，不要在报告里把它写成"P99 收益的来源"。

### 归因面：`Predicted` 与 `TieBroken`

`Decision` 新增两个**只读的**字段，用来回答"路由决策被谁改写了"：

| 字段 | 语义 |
| --- | --- |
| `Predicted` | **评分阶段的首选**（排序键最小的候选），即"如果没有任何份额约束与随机打散，这次会发给谁" |
| `TieBroken` | `Predicted` 与 tie 之后的首选不同（分差在 epsilon 内按优势加权随机） |

它与 `Chosen`（实际派发对象）的差别由四个机制造成，**必须能分开归因**：

```text
tie 打散      分差在 epsilon 内时按优势加权随机          → TieBroken
DRR 份额约束  首选在该档上已经超发                        → FairShareRedirected / FairShareFrom
准入回退      全部候选被门挡住时按压力放行                → FallbackBypassedGates
预留重试      首选原子预留失败、退到次优候选              → Predicted != Chosen 且上述都不成立
```

M2 侧对应 `predicted_backend_total{model,predicted}` 与 `decision_redirect_total{model,reason}`（见 `metrics.md`）。没有它时，"predicted 与 actual 不一致"这件事只能靠逐条比对访问日志。

### 与 M4 的读写边界
| 操作 | 允许 |
| --- | --- |
| `reg.Instances(model)` / `reg.Stats(model)` / `reg.Get(id).Snapshot()` | ✅ 读快照 |
| `inst.OnRequestStart()` / `OnRequestEnd(...)` | ❌ 那是 **M11** 的职责 |
| `inst.TryHalfOpen(cfg)` | ✅ 冷却期判定（M7 需要它决定是否把实例放回候选） |
| `inst.ForceOpen()` / `ForceHealthy()` | ❌ 故障演练专用，不在选点路径上调用 |

### 服务曲线与双预算 slack（`strategy: service_curve`）

**问题**：`estimated_completion` 的 decode 项是一条**线性**估计
（`expected_output_tokens × EWMA_TPOT`），而那个 `EWMA_TPOT` **不受负载影响**。
用它乘以输出长度等于假设"排到一百条时每 Token 还是零负载时的速度"；
而且它成为**统一排序键**，把 TTFT 与 TPOT 两个目标压进一个毫秒数里——
"一项严重超标、另一项还很宽裕"与"两项都略超"看起来一样。

**做法**：两个目标分开预测、分开设预算，用一个**比值**取舍。

#### 三个自变量

```text
projected_decode_load     投影 Token 工作量（含本次请求）
projected_decode_tokens   投影在途输出 Token（含本次预计输出）
projected_active_streams  投影解码流数（含本次请求）
```

### 解码工作量口径与受控切换

`projected_decode_load` 是放大器的**输出工作量**，与 TPOT 的“毫秒/输出 Token”口径一致。默认 `decode_load_mode: legacy` 严格保留冻结源码中的历史观测占比和评分行为：

```text
legacy_output_share = completion_tokens / (prompt_estimate + completion_tokens)
legacy_decode_backlog = window_mean(tokens_inflight × legacy_output_share) # frozen legacy scorer
legacy_tokens_per_stream = legacy_decode_backlog / active_decode_streams
legacy_load = legacy_decode_backlog + prompt_tokens + expected_output_tokens + context_safety_margin

output_only_share = min(completion_tokens, expected_output_tokens)
                   / (prompt_estimate + expected_output_tokens + context_safety_margin)
output_only_decode_backlog = round((live_gateway_tokens + uncommitted_M7_reservations) × output_only_share)
output_only_tokens_per_stream = output_only_decode_backlog / active_decode_streams
output_only_load = output_only_decode_backlog + expected_output_tokens
```

未开始的 pending 流由实时 gateway 在途数减去 active decode 数估计，并与新鲜 backend waiting 数取较大值；两者重叠，不相加。后端指标超过 M7 新鲜期或标记陈旧时忽略。解码放大仍按模式选择历史或 output-only 投影；**所有模式的 TTFT 首字队列预测都用 `active_decode + pending + 本请求`**，避免 legacy 忽略尚未进入 decode 的 prefill/等待请求。这个投影仍用 service-curve decode knee 与预测 TPOT 作为单步等待估计；独立的 TTFT queue knee/slope 校准尚未实现，需以真实线上观测另行评估。

`routing.service_curve.decode_load_mode` 默认为空（等同 `legacy`），提供独立实验开关：

`decode_exposure_training` 是独立于 `decode_load_mode` 的校准开关。默认关闭；启用后，TPOT 拐点/斜率拟合直接使用 M11 请求解码期间的完整毫秒加权全部在途负载分布，且有效暴露须覆盖该请求解码墙钟的至少 80%。P95 仅作诊断读数。不足覆盖、陈旧/缺失的等待或 Prefill 信号分别保持无效；不得用请求完成时的在途快照替代。暴露记录为固定 0..31 与 32+ 直方图，按毫秒分段，携带各字段来源、阶段及起止时间，无请求正文或可变标签。启用时 `service_curve` 的 TPOT 预测也改用同单位的投影在途请求数；`weighted_cost` 与候选拥塞成本不变。

| 模式 | 评分和选点 | 诊断 | 训练 |
| --- | --- | --- | --- |
| `legacy`（默认） | 历史占比、tokens-per-stream 和旧负载公式不变 | 现有字段 | 不变 |
| `shadow` | 完全按 legacy 历史占比、tokens-per-stream 和评分选点 | 同一条窗口样本同时保留新旧占比；并列记录新旧 backlog、tokens-per-stream、负载、放大、最终 TPOT 预测及来源 | 每请求只写一次窗口，不重复训练或预留 |
| `output_only` | 使用修正占比、tokens-per-stream 和 `output_only_load` | 保留完整新旧公式对照 | 每请求只写一次窗口 |

`prompt_tokens` 与 `context_safety_margin` 在 `legacy` 下保持历史评分行为；在 `output_only` 的解码放大负载中不计入，但它们继续影响上下文容量、KV/准入工作量和 prefill/TTFT。M4 只提供包含输入、预计输出、安全余量的总在途工作量，窗口每条观测因此同时存储冻结历史占比 `completion/(prompt+completion)` 和修正占比 `min(completion,expectedOutput)/(promptEstimate+expectedOutput+safetyMargin)`。读取窗口或进入 shadow 不会追加观测。当前请求在 `Pick` 前尚未进入该窗口，因此只在相应负载里计一次输出估计。没有可用历史占比时积压按 0 处理；tokens-per-stream 没有有效在途流时回退到当前预计输出。shadow 的对照只读同一历史样本，不更新统计状态、不重复预留，也不改变选点。

切换为 `output_only` 是独立的受控路由实验，默认关闭。它只替换解码放大器的历史分摊、每流工作量和工作量输入，不修改 knee、slope、并发、候选集合、缓存或 prediction guard。TTFT 队列流数另按上文统一投影。

**服务曲线由每个实例的实时观测得到**，允许快慢实例有不同的拐点——
这正是它区别于"一个集群级常数"的地方。

```text
amplification  = clamp(max(amp_streams, amp_load), 1, max_amplification)
amp_streams    = 1 + slope × max(0, projected_active_streams − knee)
amp_load       = 1 + slope × max(0, (projected_decode_load − knee_load) / tokens_per_stream)
                 knee_load = knee × tokens_per_stream
base           = 该实例该档窗口内**拐点以内**观测到的最好一次纯 decode TPOT

predicted_tpot = base × amplification
predicted_ttft = prefill_queue_wait + prompt_tokens / prefill_rate + gateway_dispatch_overhead
prefill_queue_wait = max(0, projected_active_streams − knee) × predicted_tpot

# "积压 Token × TPOT ÷ 并行度"算出的是**解码完成**，不是**首字拿到**；
# 它属于下面这一行，不属于上一行（见变更记录 2026-09-27 缺陷 F1）。
predicted_decode_finish = (decode_backlog + expected_output_tokens) × predicted_tpot / parallelism
```

`predicted_ttft` 的阶段终点是**首个可见生成内容**；仅含 `delta.role` 等元数据的 SSE 帧不代表首内容，也不得开始 M7 TTFT/纯 decode 观测。M11 提供后端反馈时，起点为当前实际回源 attempt 的 adapter callback 派发，排除 L3、选点和网关准入等待，并设置 `ServiceObservation.TTFTFromUpstreamDispatch=true`。此时 `TTFTMS` 不包含独立的 `QueueWaitMS`，M7 不得再次相减。旧调用方未设置该标记时沿用含网关排队的兼容口径。后端首内容不可观测时不以零时延训练；客户端 `first_visible_ttft_ms` 仍为完整请求到可见内容，不能与后端反馈混称。访问日志中的兼容字段 `ttft_ms` 仍保留首 SSE 数据帧口径。

四条不能改的语义：

1. **两维取较大者而不是相乘**：流数与 Token 工作量是同一份负载的两种测量，
   相乘等于把同一份负载计两次（与 `queue` / `decode_queue` 同源那条约定的理由相同）。
2. **基准取"拐点以内的最好观测"，不取窗口均值**：均值里已经含了高并发样本
   自带的放大，再乘一次放大系数同样是把负载计两次。均值保留在
   `ServiceCell.PureDecodeTPOTMS` 上供报告阅读。
3. **排队项用 `predicted_tpot` 而不是 EWMA TPOT**：等待时间随负载变化，单价
   必须取放大后的 TPOT。**但"首字等待"与"解码完成"是两个不同的量，不得混用**：
   前者只由**超出拐点的流数**决定（连续批处理下，新请求等的是"被排进批次"，
   不是"前面所有在途解码全部做完"），后者才是 `积压 Token × TPOT ÷ 并行度`。
   拿后者当首字等待会把首字预测放大一个量级——这是本项目实际踩过的坑
   （见变更记录 2026-09-27 缺陷 F1：首字预测 ≈25 s 而实测 ≈0.2 s，放大 ~120 倍）。
4. **任何回退都不许用 0 顶替**：没有窗口样本时回退到实例信号链
   （`pickInstantTPOT`）并把 `signal_confidence` 记为 `medium`；连信号链都没有
   时记为 `invalid`、`predicted_*` 保持 0（表示"算不出来"）。

#### 双预算与基线来源

```text
ttft_budget = 0.70 × baseline_ttft_p99(tier)
tpot_budget = 0.80 × baseline_pure_tpot_p99(tier)
```

**基线按 tier 保存**（不是按实例：按实例会退化成"每台和自己比"，违约永不发生）。
来源必须记进 `BudgetSource`：

| `BudgetSource` | 条件 | 语义 |
| --- | --- | --- |
| `config` | 配了 `baseline_*_p99_ms.<档位>` | 标定基线 |
| `frozen` | 预热样本达标后**冻结一次** | "基线启动后按 tier 保存" |
| `provisional` | 未冻结但窗口有样本 | 临时基线（低置信度） |
| `candidates` | 连窗口样本都没有 | 退化为候选自身预测值的**中位数**作参考量 |
| `none` | 全部候选都算不出预测值 | 不可用 |

`candidates` 与 `config` **不是同一件事**：比值仍可用，但它回答的不再是
"相对达标线"，而是"相对本批候选的典型值"。

**冻结只发生在 `Pick` 路径上**：`Explain` 传 `advance=false`，不冻结——
让诊断改变被诊断的系统，与禁止事项 11 对过载状态机的要求同源。

#### 选择顺序（冻结，不得颠倒）

```text
① 硬过滤（健康 / 熔断 / 模型 / 上下文 / 分池 / 过载门 / 硬准入）
①.5 **TTFT 预算硬过滤**：只保留 predicted_ttft ≤ ttft_budget 且 signal_confidence ≠ invalid 者；
     若一个都不剩，**退化为全部候选**（绝不返回空集 ⇒ 不会把本该被接住的负载变成新的 503）
② 在①.5 的存活集里，优先**同时**满足双预算者
③ 否则仍在①.5 的存活集里取 max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget) 最小者
④ 平局（比值差 ≤ tie_epsilon）再用：prefix saving 降序 → 预计排队等待升序
   → DRR 赤字降序 → 派发份额升序 → 实例 ID 升序（保证可复现）
⑤ prefix affinity **只能软奖励，不得覆盖明显的 TPOT/TTFT 违约**
```

以上默认使用 `predicted_ttft`。只有显式 `routing.prediction_guard.enabled=true, mode=enforce` 时，①.5、②、③ 与 TTFT slack/cost 使用 `conservative_ttft_ms`；原始预测仍单独保留在 `predicted_ttft_ms`。`mode: shadow` 完全沿用上面的原始预测选择。
enforce 不扩大④ tie 集合；在该集合里进一步满足保守 TTFT 差 ≤ `uncertainty_ms` 且所有成员都有有效 per-backend `fresh`/未过期 `last` 容量时，才按容量 Token/s 抽取。其他情况执行冻结的④稳定次序。

**①.5 为什么必须存在**：没有它时，只要快实例在某档只差 TPOT 一维，
第 ② 步就一个候选都选不出来（实测两个实例上几乎每次决策都 `both_over_budget`），
决策退化到第 ③ 步的**弱相对判据**——于是 TTFT 这一维彻底退出决策，
慢实例只要"相对没更差"就能继续接活。①.5 把 TTFT 变成**参与决策的门**，
而不是被 TPOT 一维掩盖的软偏好。

第 ⑤ 条由第 ② 步的**分组**结构性保证：达标集合与违约集合分开，而
prefix saving 只在第 ④ 步（同一集合内部）参与定序。
**`signal_confidence = invalid` 的候选不得进入第 ①.5 / ② 步的达标集合**——无法证明
它达标，就不能说它达标。**样本不足时不做负面推断**：不惩罚、不降槽位——
它仍在候选集里，并且当①.5 一个候选都留不下（退化为全部候选）时照常进入第 ③ 步比较。

#### 排序键与量纲

`Decision.Cost` / `ScoreBreakdown.Cost` 在本模式下是 `max(两个比值)`，
`CostUnit = "ratio"`。**它与归一化成本分、毫秒 ETA、`work/capacity` 都不可直接
比较**；`route_cost` 直方图直接读 `Cost`，跨策略比较前必须先确认
`route_decisions_total{strategy}`。策略名：`lowest_service_curve_slack` /
`service_curve_tie_break_stable`。

#### 稳定枚举

| `SignalConfidence` | 条件 |
| --- | --- |
| `high` | 该档窗口样本数达标且用的是该档实测值 |
| `medium` | 样本达标但用的是回退/折算口径（块口径瞬时值、集群中位数、信号链回退） |
| `low` | 有样本但数量低于 `min_samples`（**不做负面推断**） |
| `invalid` | 无样本或信号陈旧到不可用（**不得被选为"满足预算"**） |

| `ViolationReason` | 含义 |
| --- | --- |
| `none` | 没有观测到违约。**同时覆盖"预算/预测不可用"**——那种情况由 `SignalConfidence` 与 `BudgetSource` 说明（枚举是封闭集合，不为它新增取值） |
| `ttft_over_budget` / `tpot_over_budget` / `both_over_budget` | 单项 / 双项超标 |
| `hard_filter_*` / `admission_*` / `no_candidate` | 描述**被剔除**，不出现在候选明细上；由 `ViolationReasonForFilter` 从既有 `FilterReason` 映射而来 |

`ViolationReasonForFilter` 是这张表的**唯一实现**（M7 提供，供 M2 打标签）。
映射是**一一对应**的（**不得**就地改既有 `FilterReason` 字符串——它们是 M2 的
指标标签值；要更精确的档案只能给 §3 增加取值）：

| 既有 `FilterReason` | 映射到 |
| --- | --- |
| 节点不健康 / 熔断已打开 | `hard_filter_health` |
| 模型不在该实例上 | `hard_filter_model` |
| 不在超长档实例池 | `hard_filter_pool` |
| 上下文容量不足 | `hard_filter_context` |
| KV 压力已达临界值 | `hard_filter_kv_pressure` |
| 已达并发上限 / 实例等待队列已达上限 | `admission_request_budget` |
| 实例拥塞（仅接短请求） | `admission_congested` |
| 实例过载 | `admission_overload` |
| 实例准入容量预算已满 / 超长档 Token 配额已满 | `admission_token_budget` |
| 实例 Token 速率已达上限 | `admission_token_rate` |

**后四个取值（`hard_filter_pool` / `hard_filter_kv_pressure` / `admission_overload`
/ `admission_congested`）是本次新增**（已按变更请求获批，§3 同步扩容到 16 个取值）：
此前它们被"就近归类"进模型 / 上下文 / Token 预算三个值里，而池约束、KV 压力、
过载门、拥塞门各自回答一个不同的问题——该扩池 / 该等显存 / 该降载 / 该换短请求。
新增遵守"只许新增"：既有 `FilterReason` 字符串与 §3 既有取值一字未改。

**`no_candidate` 由调用方在"一个候选都没有"时使用**（M7 不产生候选明细，
因此不写这个值）。

⚠️ **"预算/预测不可用"不是违约，但它也 ≠ "达标"**：

| 情形 | `ViolationReason` | 必须同时读 |
| --- | --- | --- |
| 双预算都满足 | `none` | `SignalConfidence` = `high` / `medium` / `low` |
| **预算推导不出来**（连候选参考量都没有） | `none` | `BudgetSource = none` |
| **该候选的预测值算不出来** | `none` | `SignalConfidence = invalid` |

后两行的 `none` 是"**没有观测到违约**"，不是"达标"——§3 是封闭枚举、没有为
"无法判定"准备取值（已提变更请求，上级裁决为**接受当前处置**）。
**任何把 `violation_reason = none` 直接读成"这次没问题"的脚本都是错的**：
必须与 `SignalConfidence` 和 `BudgetSource` 一起读。这也是为什么这三个字段
必须出现在 `/debug/instances` 的**同一行**上。

#### 新增/扩展的接口

| 接口 | 语义 |
| --- | --- |
| `StrategyServiceCurve` | 策略名常量 `"service_curve"`。**开关就是这个值**，本结构没有 `Enabled` |
| `ServiceObservation` | **M7 的窗口入参**（M11 在完整流结束时上报的事实）。服务曲线 TPOT 的字段不再复用交付窗口 `DecodeObservation`：M11 仅在后端 `timings.predicted_per_token_ms` 与 `predicted_n` 明确有效、且存在 usage 时计数一致时填入 `DecodeMS` / `CompletionTokens` / `TPOTPureMS` / `TPOTValid`；否则 `TPOTValid=false` 并保留排除原因于访问日志。SSE 聚合与 `GeneratedChunks` 不参与分母。 |
| `ServiceObservation.TTFTFromUpstreamDispatch` | 布尔值，缺省 false 保留旧调用方的含网关排队 TTFT。true 表示 `TTFTMS` 是当前实际回源派发至首可见内容，`QueueWaitMS` 仍独立记录网关排队，纯 Prefill 兼容估计不得再次扣除它。`TTFTMS<=0` 仍表示没有首字样本；真实后端阶段头的独立校准不受影响。 |
| `Scheduler.ObserveDecode(obs ServiceObservation)` | 写入 `{后端 × 输出档位}` 窗口。只写 M7 自己的状态；未启用本策略时也照常采集（窗口是观测面） |
| `Scheduler.ServiceCurveConfig()` | 当前生效配置（只读快照） |
| `Scheduler.ServiceCellFor(instanceID, class) (ServiceCell, bool)` | 单个单元格的实时汇总 |
| `Scheduler.ServiceCurveSnapshot() map[string]ServiceCell` | 全部单元格，键为 `<实例>|<档位>` |
| `ServiceCell` | 单元格读数（见下） |
| `ViolationReasonForFilter(FilterReason) string` | 既有剔除原因 → `violation_reason` 的唯一映射 |

服务曲线聚合缓存按最早有效样本的 `window_ttl_ms` 到期时间失效；即使该后端/输出档位没有新观测，再次读取也必须剔除超期样本。全部样本超期时 `ServiceCellFor` 返回 `ok=false`，由既有缺测回退处理，不把零值当作快速后端；原始环形样本保留到被覆盖。`window_ttl_ms: 0` 仍表示不按年龄过期。

`ServiceCell` 字段：`TTFTMS` / `PurePrefillMSPerToken` / `PureDecodeTPOTMS`
（窗口**均值**）/ `BaselinePureDecodeTPOTMS`（曲线**基准**）/ `QueueWaitMS` /
`ActiveDecodeStreams` / `InflightRequests` / `InflightOutputTokens` /
`DecodeTokensPerSec` / `PrefixHitTokens`(+`PrefixHitValid`) / `SignalAt` /
`Samples` / `TPOTSamples` / `Confidence` / `KneeConcurrency` / `KneeSource` /
`AmplificationSlope` / `Amplification` / `TTFTp99MS` / `PureDecodeTPOTp99MS` /
`OutputShare` / `LegacyOutputShare` / `OutputOnlyOutputShare`。

三个量纲坑：`DecodeTokensPerSec` 是**每流**吞吐（`1000/纯TPOT`），
**不是** `BackendDecodeTokensPS`（聚合吞吐，禁止事项 31 同源理由）；
`InflightOutputTokens` 是观测窗口内 `tokens_inflight × 输出占比` 的**估算**
（M4 没有单独的"在途输出 Token"读数，如实登记）；其对外有效值在默认/`legacy`/`shadow` 下使用冻结历史占比，在 `output_only` 下使用修正占比。`legacy`/`shadow` 的既有选点仍读冻结历史 backlog；`output_only` 用 Pick 时 M4 实时在途量和 M7 未提交预留乘以校准输出占比；`PrefixHitTokens` 是后端自报的
**实例级**累计计数器、**不按档分**。

#### `ServiceCurveConfig` 字段表

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `WindowSamples` | 64 | 每个 {后端 × 档位} 单元格保留的样本数 |
| `WindowTTLMS` | 60000 | 样本保鲜期（毫秒）；超期样本不参与聚合 |
| `MinSamples` | 8 | 置信度门槛 |
| `KneeTolerance` | 0.10 | 拐点判据的相对余量。**必须小于期望分辨的单步放大比例**：8%/条的后端应配 0.05，否则第一条越界流判不出越界、拐点滞后一档、**放大被低估**（危险方向） |
| `KneeSlopeDefault` | 0.08 | 样本不足以估计斜率时的兜底（每多一条流） |
| `KneeFallbackStreams` | 0（= 复用 `routing.amplification_guard.knee_inflight`） | 在线估计不可用时沿用的拐点。**刻意复用既有键**：同一个系统里两个描述"后端从第几条流开始放大"的数，会让报告里的占比无法解释 |
| `MaxAmplification` | 4.0 | 放大系数上限 |
| `TTFTBudgetRatio` | 0.70 | `ttft_budget = 0.70 × baseline_ttft_p99(tier)` |
| `TPOTBudgetRatio` | 0.80 | `tpot_budget = 0.80 × baseline_pure_tpot_p99(tier)`；比 TTFT 松，因为按档纯 TPOT 基线噪声更小 |
| `GatewayDispatchOverheadMS` | 0 | 网关派发固定开销。**0 = 不建模**（须由实测定标） |
| `BaselineTTFTP99MS` / `BaselinePureTPOTP99MS` | 空 | 按档基线（档位名 → 毫秒），口径与 `tpot_pure_ms` 一致 |
| `BaselineWarmupSamples` | 32 | 冻结基线所需的窗口样本数 |
| `TieEpsilon` | 0.02 | tie 阈值（**比值量纲**）。0 = 沿用 `routing.tie_epsilon` |

#### 与既有机制的协同

| 机制 | 关系 |
| --- | --- |
| `estimated_completion` | **保留但不是统一排序键**：`eta.go` 的 `expected_output_tokens × EWMA_TPOT` 只服务那条既有策略，本策略用服务曲线取代它 |
| 前缀亲和 | 只作为第 ④ 步的软奖励（`prefix_saving_tokens`），**不进排序键** |
| 长短请求分池 | 档位（`OutputClass`）是窗口键的一部分；分池开关不影响档位分类，两轮实验按档统计同口径 |
| 准入 / 过载门 / 熔断 | 不受影响：它们在第一阶段完成，本策略只看到活下来的候选 |
| 放大守卫 | **共用同一个拐点兜底值**（`routing.amplification_guard.knee_inflight`） |

#### 调试入口

`/debug/instances?explain=<model>` 的每个候选新增 `predicted_ttft_ms` /
`predicted_tpot_ms` / `ttft_budget_ms` / `tpot_budget_ms` / `ttft_slack_ms` /
`tpot_slack_ms` / `violation_reason` / `signal_confidence` /
`prefix_saving_tokens` / `projected_decode_load` / `projected_decode_tokens` /
`projected_active_streams` / `predicted_queue_wait_ms` / `predicted_prefill_ms` /
`service_amplification` / `budget_source` / `service_curve_source` /
`tpot_caliber` / `knee_concurrency` / `sample_count` / `confidence` /
`signal_ts_ms` / `inflight_output_tokens` / `decode_throughput_tok_s` /
`prefix_hit_tokens`（**纯新增字段，未改动既有字段名或含义**）；顶层新增
`service_curve` 对象（生效形态、策略名与各单元格）。

#### 诊断与决策同口径（本次修正的一处既有差异）

`Explain` 与 `Pick` 调用 `scoreWith` 时传的上下文需求量现在是**同一个值**
（`needTokens + ContextSafetyMarginTokens`）。此前 `Explain` 传 `needTokens`，
两者相差一个安全余量（默认 128）⇒ 同一个实例的 `ContextRatio` 在两条路径上
不是同一个数，"为什么它被避开"的诊断结论可能在线下并不成立。

**已知且刻意保留的差异**：`Explain` 对**全部**实例打分（含会被硬过滤剔除的）——
这正是诊断的目的；且它 `advance=false`（不推进过载状态机、不冻结基线、
不推进吞吐 EWMA），由禁止事项 11 决定。两者的 `Advance` 差异已在上面写明。

#### 向后兼容

本项**没有 `Enabled` 字段**——开关就是 `routing.strategy`。选其它三个策略时
本节的逻辑**一次都不读**：不推进窗口聚合、不算拐点、不算预算。因此选点、
成本分与候选集与引入本项之前**逐位一致**，由
`TestServiceCurveOffKeepsPickBitIdentical` 守着（关闭状态下故意塞入
`baseline_*_p99_ms=1`、`tie_epsilon=1e9`、`knee_slope_default=1e6` 这类
"一旦被读到就必然改变结果"的配置，并额外验证"窗口里堆满观测也不影响选点"，
断言 `math.Float64bits(cost)` 相等）。

#### 共享字段的所有权分工（与 m7-control 协作，不要各自改一份）

`ScoreBreakdown` 的新字段归 **m7-signals**（本模块）。其中一组字段的**值**由
**m7-control** 填。分工写在这里，避免两边各改一份结构体：

| 字段 | JSON | 谁定义 | 谁填值 | 语义 |
| --- | --- | --- | --- | --- |
| `GuardState` | `guard_state` | m7-signals | **m7-control** | `normal` / `tail_guard` / `amp_guard`（§5 枚举） |
| `TransitionReason` | `transition_reason` | m7-signals | **m7-control** | §5 的 `transition_reason` 枚举 |
| `SampleCount` | `sample_count` | m7-signals | **m7-control** | **guard 判定窗口**的样本数 |
| `BaselineAgeMS` | `baseline_age_ms` | m7-signals | **m7-control** | 尾延迟基线的年龄（毫秒） |
| `PrefixBenefitSoftened` | `prefix_benefit_softened` | m7-signals | **m7-control** | 本次决策中 prefix 的亲和压力惩罚被收益闸（`prefix_saving_ms/decode_pressure_ms ≥ 1`）整笔撤销为 keep |
| `ServiceCellSamples` | `service_cell_samples` | m7-signals | m7-signals | **服务曲线单元格**的样本数 |

**`SampleCount` 与 `ServiceCellSamples` 不是同一个量**（前者数 guard 判定窗口、
后者数"这一档在这台实例上收过多少条 decode 观测"），刻意用两个字段名，
不要合并——合并之后报告里"拐点估计可信吗"与"保护态判定可信吗"会变成同一个问题。

同一组字段在 `ControlStateView` 上**重复出现一次**，两处定义必须一致。
`ScoreBreakdown` 上新字段的**唯一 owner 是 m7-signals**；要加字段请提变更请求。

#### 服务曲线的 TPOT 口径限制（不要扩回退链）

服务曲线的基准 TPOT 只从**每输出 Token 口径**的三档回退链取
（`pureTPOTFromSignals`）：

```text
ewma     请求路径 EWMA —— 第 1 步之后即**纯 decode** 口径（唯一 DecodeObservation）
backend  后端自报的区间 TPOT（Δsum/Δcount）
cluster  集群中位数（只统计新鲜样本）
```

**刻意不读**：`Signals.InstantTPOTMS`（块口径，逐档可差 10 倍）与
`Signals.InstantTPOTTokenMS`（M4 的第二处折算点，与"唯一 TPOT 源"冲突）。
因此 `ScoreBreakdown.TPOTCaliber` 在本模式下恒为 `token` 或 `""`。

**为什么这条限制是硬的**：预测值要与**按档基线**（`baseline_pure_tpot_p99(tier)`）
比大小。块口径的尺子随档位变化，拿它去比一个固定基线，得到的违约判定本身就错了。

`estimated_completion` 策略的 `pickInstantTPOT`（含块口径回退）**语义一字未改**，
两条路径刻意不共用取值器——共用就会把块口径重新引回需要与基线比较的那条路上。

#### `hold_ms` 语义变更的影响

m7-control 把尾保护的 `hold_ms` 语义收窄为"**有负载时**的最短保持"。
**本模块对 `hold_ms` 或保护态常量没有任何引用**：服务曲线与双预算只用
`routing.amplification_guard.knee_inflight`（拐点兜底值）与
`routing.service_curve.*`。因此该语义变更**对第 1~4 步无影响**。

### 完成请求校准的 TTFT 尾保护（shadow / enforce）

M7 为显式启用的 `PredictionGuardConfig` 维护 backend identity × `OutputClass` 残差窗口。M11 在后端请求完成后调用
`Scheduler.ObserveTTFTResidual(backendID, identityGeneration, class, actualMinusPredictedMS)`；正值表示预测低估。
`identityGeneration` 来自 M4 `InstanceView`，并随本次已选候选的决策证据保留到完成日志。M7 在候选评分前同步当前代次：代次改变时删除该 backend ID 的旧窗口；迟到的旧代次完成样本会被丢弃，不会重新创建旧窗口或训练新身份。相同 URL / 后端模型 / revision 的 reload 保持 M4 代次，因此窗口继续有效；删除再注册会获取新代次，即使 ID 与配置文字相同也不复用历史窗口。
窗口有样本数与 TTL 上限，分位数仅使用已完成请求；缓存回放、合并等待、无效实测值和缺失预测不构成样本。
完成时计算分位数；路由读取未过期窗口为 O(1) 且不分配，只有最旧样本过期时才清理和重算。
完成路径增量维护有序残差值，满窗删除被覆盖样本并插入新值；窗口初始化后不分配数组、不重复全量排序。时间戳在窗口锁内取得，保证 TTL 清理按观测顺序推进。分位数、样本容量、TTL、身份隔离与有符号误差语义不变。

每个候选的 `ScoreBreakdown` / `route_decision_evidence.candidate_scores` 可记录预测 TTFT、保守 TTFT、
信号来源/年龄/有效性、残差分位数/样本数/来源、陈旧惩罚、不确定性范围及 near-best 原因。
保守 TTFT = `predicted TTFT + max(0, 历史低估误差分位数) + 陈旧信号惩罚`。
样本不足时使用 `fallback_underestimate_ms`；信号无效或陈旧时使用配置惩罚。该值是候选选点估计，不是系统 P99。

`mode: shadow` 时 near-best 只打标，原成本与调度选择不变。显式 `mode: enforce` 时，保守 TTFT 进入现有服务曲线 TTFT 预算和比值；服务曲线自身的候选池、TPOT 约束与现有准入租约保持生效，不新增准入拒绝。
只有服务曲线 tie 集合里且保守 TTFT 差小于不确定范围的候选才进入容量分配；分配权重取现有容量接口的 per-backend 有效 Token/s（仅 `fresh` / 未过期 `last`），缺失/陈旧时回退到确定性原排序。它不硬编码 50/50、固定流量上限或另一个 AIMD；当前实现是一个可关闭受控候选，尚无性能收益证据。
决策证据同时记录该容量值、来源、有效位、`backend_identity_generation`、`selected_by_scheduler`、档位和服务曲线策略，便于还原真实落点。
残差只记录有限标量与实例/档位标识，不包含提示词或密钥。

`weighted_cost` 也支持该开关：使用既有请求路径 EWMA TTFT 作为预测基准，复用 identity × 输出档位的完成请求残差。enforce 只缩小原成本平局集合：具有足够完成样本且新鲜的候选，其保守 TTFT 必须处于同集合最佳有效值加 `uncertainty_ms` 内；缺失、样本不足、陈旧候选保持可选。保留原成本权重随机抽取、全部候选证据、原子容量预留与容量失败后的完整回退集合，DRR 仍可覆盖软偏好。关闭/shadow 的随机选择不变，不改变 `round_robin`。该估计不能视为系统 P99。
`PredictionGuardConfig.WeightedCostMaxDelta`（默认 0）允许显式有限放宽成本平局范围：在该范围内发现有效残差窗口中预测基准与保守 TTFT 的差异均超过 `UncertaintyMS`，才将本次 tie 扩大到配置分差；随后仍用上述保守 TTFT 软偏好与原成本权重抽取。无明显尾差、未知信号、关闭/shadow 或 0 值不扩大原 tie，Explain 使用相同规则。
加权保护同时要求预测基准差超过 `UncertaintyMS`，避免把冷缓存造成的残差差异当成同质节点变慢。允许未过期的已校准历史参与判断差异；实际 near-best 仍由新鲜候选确定。陈旧、已校准的慢节点空闲时保持可探测，观测到 `EffectiveInflight>0` 时先避开重复软偏好；未知节点仍可选，完整容量回退不变。这是选择上的抑制，不承诺探测请求的原子并发上限。
成本让步范围只用于保留更快节点；在保留池中重新确定最低原成本，随后按原 `TieEpsilon` 与原成本权重抽取，不将较宽的让步范围作为新的随机阈值。没有新鲜替代候选时不扩大范围。
`WeightedTPOTMaxRatio` / `WeightedInflightMax` 默认 0，分别关闭两个额外软约束。先按原规则建立首字 near-best 候选池，前者为该首字候选池内最低新鲜请求路径 EWMA TPOT 的倍数预算（必须为 0 或有限数 ≥1）；后者要求本请求派发前的 `EffectiveInflight` 小于正值上限，含实时请求与未提交租约。首字 near-best 池内存在满足解码软预算的候选时，才额外缩小该池；若该池全部超过解码软预算，保留原首字池与其中的原成本优先级，不为微小 TPOT 差异退回首字慢的节点。未知、后端/集群兜底及陈旧 TPOT 不构成超预算证据。shadow 仅记录预算和 near-best，off 保留原选择。已有原子准入、完整容量失败回退仍可派发超软预算节点；这不是新增拒绝门，也不承诺原子并发上限或 P99。
启用 TPOT 比例预算时，候选新增 `TPOTSignalValid` / `TPOTSignalAgeMS` 表示请求路径样本有效性与年龄（毫秒），预算复用 `TPOTBudgetMS`；池内全部超软预算时设置 `WeightedDecodeBudgetFallback` 并以 `weighted_cost_decode_budget_fallback` 说明保留首字池的原因。其他策略不受影响。

### 跨模型级联

开启 `routing.cascade` 后，`/v1/models` 会列出配置的入口模型。客户端请求入口模型时，网关按覆盖头、超长输入、工具声明、复杂度阈值的顺序选初始档位。`auto` 使用分类结果。`fast` 指定初始档位，仍执行已配置的质量升级。分类分数考虑输入长度、对话轮次、代码围栏、中英文推理与工程关键词及结构化输出。选定档位后沿用该模型的实例调度与容量控制。

网关以 `entry_model` 查 L1、L2、L3，再派发上游。缓存身份包含初始档位、两个目标的版本和质量规则。强模型直接请求可避免复用初始档位为 `fast` 的答案。同一入口的小模型结果经质量筛查后才参与合并与写回。升级时小模型响应关闭、工作量和租约归还，强模型以同一个请求 ID 接续，合格结果写回原入口缓存。多候选 `n > 1` 使用回源交付。

流式小模型按完整 SSE 帧预缓冲。越过字符阈值或提前收到完整、合格的短回答时开始交付。提交前的拒答、截断、空回答、超时、5xx 与损坏的 SSE 可触发一次升级。预缓冲受时间与 1 MiB 限制。响应提交后继续实时传输，后续中断按常规流式错误收尾。质量门拦下的回答和已提交后发现不合格的回答均跳过缓存写回。

响应头 `X-RouteCache-Cascade-Tier` 与 `X-RouteCache-Cascade-Model` 标记交付档位和实际模型。`X-RouteCache-Cascade-Escalated` 标记当前请求是否升级，`X-RouteCache-Cascade-Reason` 给出分类、升级或回放原因。缓存或合并交付保留答案来源，原因为 `cache_hit` 或 `merged`，当前请求的升级标记为 `false`。

### KV 驱逐反馈与冷请求均衡

每个副本的驱逐压力为 `e ∈ [0,1]`。移除与写入块数按 `2^(-Δt/H)` 衰减。移除事件用指数窗口内的移除量除以活跃块数与窗口写入量中的较大值。全清空把压力立即设为 1，再按半衰期 `H` 回落。

前缀亲和奖励乘以 `g_evict = exp(-gamma × e)`。续写黏性与可节省的预填充量也使用折减后的亲和度。未接入事件时 `e = 0`。`routing.kv_eviction_gamma` 默认 3，设为 0 关闭反馈。`prefix.kv_events.churn_half_life_ms` 默认 3000。

加权成本策略对无共享历史且未命中任何前缀的请求，在基础服务成本接近且队列等级相同时，先平衡实时在途，再按已派发份额打散。并发请求先记临时份额，准入失败回退份额，改派结算到实际副本。正式准入照常检查容量。

## 禁止事项

1. **不得把 `ErrNoEndpoint` 与 `ErrAllAtCapacity` 合并。** 见上文后果说明。
2. **不得在 `Pick` 路径上修改实例信号。** 除了 `TryHalfOpen` 与 `Lease` 的并发预留，`Pick` 应当是只读的。写信号是 M11 与 M5 的职责。
3. **不得忘记 `Lease` 的配对释放。** 任何 `Pick` 之后的新增 return 点都必须 `Cancel()`。
4. **不得把 `PrefixAffinity` 当正向成本。** 它是减号项。
5. **不得在 `round_robin` 路径上注入负载感知。** 基线的价值在于「笨」，改聪明了就不能当对照组。
6. **不得删除 `Decision.Candidates` / `Rejected`。** 它们是可解释性与消融实验的数据基础。
7. **不得改 `FilterReason` 的字符串值。** 它们是 M2 指标标签值与时序数据的口径。
8. **不得硬编码权重或阈值。** 全部来自 `Config`，由 M12 从 M0 装配。
9. **不得在 M7 里读 `AffinityProvider` 之外的 M9 细节。** 亲和度只是一个 0~1 的数，M7 不需要知道前缀是怎么提取的。
10. **不得把过载状态机放进 M4。** M4 只回答"状态是什么"，"该不该选它"是 M7 的职责。反过来，M7 也不得把 `tokens_inflight` 的真实值写进 M4——那是 M11 的职责。
11. **不得在 `Explain` 路径上推进过载状态机。** 让诊断行为改变被诊断的系统，会让"看一眼"本身成为一次扰动。`Explain` 只读当前状态（`overloadStateOf`），不调用 `updateOverloadState`。
12. **不得把 Token 预算只做成硬过滤里的读检查。** 读检查与 `tryReserve` 之间隔着打分与排序，一批并发请求会同时通过检查然后一起涌入。预算必须与并发名额一起原子预留。
13. **不得在 ETA 无法计算时用 0 顶替。** 无信号 → 用可算候选的中位数回填；一个都算不出 → 退回加权成本评分。用 0 等于"瞬间完成"。
14. **不得在 `allAtCapacity` 里把 `ReasonOverloaded` / `ReasonCongested` 排除。** 它们描述的是"系统没坏，是过载"，映射到 502 会把一次背压拒绝报成网关故障。新增的 `ReasonOutputPoolExcluded` / `ReasonXLongQuota` 同理：它们是策略与额度约束，也属于"忙"族。
15. **不得在分池里重复实现「拥塞态只接短请求」。** 那件事只由三级过载门的 `CongestedMaxOutputTokens` 负责。两处各写一遍同一件事，必然在某次改动里分叉，而症状是"实例到底为什么拒收"说不清。
16. **不得硬编码档位阈值、各档权重、超长档实例池与配额。** 全部来自 `Config.OutputPools`（铁律 6）；默认值只能由 `DefaultOutputPoolConfig()` 给出。
17. **不得让分池绕过 `tryReserve` 的原子预留。** 超长档配额只做硬过滤里的读检查而不做原子预留，一批并发超长请求会同时读到"额度还剩一点"然后一起涌入。
18. **不得在亲和覆盖里重复实现"该不该剔除"。** 过载门负责把实例从候选里剔除（硬过滤），亲和覆盖只负责**缩放亲和的奖励系数**。两处各写一遍剔除判定必然会在某次改动里分叉，症状是"实例到底为什么被跳过"说不清。
19. **不得把"decode 压力算不出来"当成过载或空闲。** 算不出压力时系数必须是 1.0（`no_signal`、不干预）：当成过载会无理由地关掉亲和，当成 0 会把集群基准压低。这条路径在冷启动时必然出现。
20. **不得把网关队列做成第二套准入。** 队列只决定"什么时候允许再去试一次选点"，能不能派发完全由 `tryReserve` 决定。两套准入就是两个真相来源。
21. **不得让 Token 速率限制脱离 `Queue.Enabled` 独立生效。** 它是第 6 项背压机制的一部分；独立生效会让"这轮实验开没开背压"在配置里说不清，也会破坏"关闭时逐位一致"这条保证。
22. **不得把 Token 速率桶的检查只做成硬过滤里的读检查。** 与并发名额、Token 预算一样，它必须在 `tryReserve` 里**原子**判定并扣减——读检查与预留之间隔着打分与排序，一批并发决策会同时读到"还有额度"然后一起灌进去。
23. **不得在关闭队列时遗留 goroutine。** `Queue.Enabled` 为 false 时 `NewQueue` 不得起循环；启用时 `Scheduler.Close()` 必须被调用且必须唤醒全部等待者。
24. **不得把 queue gate 与 capacity gate 的拒绝合并成一个原因或一个指标。** 前者是流量整形问题（削峰 / 换后端），后者是容量问题（扩容）。合并之后"这一轮该做哪件事"无法回答。
25. **不得把三项准入预算只做成硬过滤里的读检查。** 与并发名额、Token 预算、Token 速率一样，它们必须在 `tryReserve` 里**原子**判定——读检查与预留之间隔着打分与排序。
26. **不得让回退策略（`p2c` / `least_pressure`）默认生效。** 它绕过准入门、允许预算被超出，是一只刻意的泄压阀；是否付这个代价必须由部署方显式声明。回退也不得把不健康或已熔断的实例放回候选集。
27. **不得把 `Rejected.Stage` 的零值当成 `reserve`。** 零值必须等价于 `filter`，否则"新增字段"会变成"改变既有语义"。
28. **不得在 `fairShareCommit` 里补充赤字。** 只扣减、不补充：在提交处也补一次会让赤字的净变化恒为 0，DRR 完全失效而表面上"公平调度是开着的"。
29. **不得按档位给 `fair_share` 加权。** 只允许按实例加权：按档加权会让该实例的档位构成偏离整体到达构成，而那正是本机制要消除的失真。
30. **不得把"无新吞吐样本"立刻回退到集群平均值。** 依次回退会让同一批决策内部前后使用不同的排序基准（这批请求的前几个用旧值、后面几个用中位数），选点随之抖动。回退必须经过 `throughput_ttl_ms` 的保鲜期，且用 `CapacitySource` 记录用的是哪一档。
31. **不得把 `BackendDecodeTokensPS`（聚合吞吐）与"每流速率"混进同一个 capacity。** 两个量纲混在一批实例里会让自报聚合吞吐的实例瞬间胜出，选点直接塌向它。
32. **不得在容量感知模式下复用加权成本的 tie 阈值。** `work/capacity` 的量纲与归一化成本分不同；用 0.02 会把明显更忙的实例拉进抽签池。
33. **不得给任何守卫（尾保护 / 放大守卫）新增 in-flight 驱逐能力。** 规范 §五 要求"保留已有请求，不立即丢弃"，而本仓库现有机制**天然没有**驱逐能力（`Lease` 只能 `Commit` / `Cancel`，`Cancel` 是请求自己释放）。守卫要的是"不再放新的进来"，不是"把已经进来的赶出去"。R4 的 eviction 是它为了优先级付出的复杂度，本仓库不需要。
34. **不得让放大守卫只看一个条件。** 只看尾延迟会在后端真的变慢（并发没变）时误收；只看并发会在拐点判断错时无理由削并发。两个条件必须同时成立。
35. **不得让放大守卫把槽位抬到配置硬上限之上。** 守卫态"把槽位钉到拐点"允许**两个方向**调整（否则控制器初值 `MinSlots=1` 会让守卫把实例压到远低于拐点），但抬升幅度必须受 `localCfg.MaxSlots` 钳制。
36. **不得把 `target_utilization` 当成已闭环的被控量。** 它**仅诊断**，控制器优化的是尾延迟。把"配置里有这个键"读成"这个目标被控制了"，会让报告里的"利用率落在 75~85%"变成一句没有实现支撑的话。
37. **不得让队列 aging 的阈值不小于等待上限。** 那种组合下长请求会在老化生效**之前**先被等待超时拒绝，aging 看上去开着、实际永远不生效。M0 按生效值拒绝，M7 兜底收敛为 0。
38. **不得让队列 aging 累积额度。** 老化放行后 `longCredit` 必须归零：只减 1 会让下一个长请求立刻再拿一次，累计效果推翻"短请求优先"这条既有语义。
39. **不得改动 `Signals.InstantTPOTMS` 的单位或数值语义。** 它是已发布口径，改了会破坏跨二进制可比性（各面实验用的二进制不同）。单位修正走**新增**的 `InstantTPOTTokenMS` 一族，由 `pickInstantTPOT` 优先读取、读不到时回退。
40. **不得把折算出来的瞬时 TPOT 当成实测值。** `InstantTPOTTokenDerived` 为真时必须能与实测值区分（`EtaSource` 给出 `instant_token_derived`）——"这个数是估的还是测的"必须能从接口上读出来。
41. **不得把 `reserved_decode_slots_long` 做成第二套准入。** 它只改**解码流槽位**这一维的生效值（`effectiveDecodeStreamLimit`），判定仍然只发生在 `admissionVerdict`（读检查）与 `tryReserve`（原子判定）两处，且两处共用同一个推导函数。
42. **不得在 `tryReserve` 的临界区内做字符串格式化。** 拒绝在过载时是**主流路径**（不是异常路径），每次拒绝都在锁内分配一份 `fmt.Sprintf` 会直接放大锁的持有时间。判定在锁内、描述在锁外（`reserveFailure`），`Detail` 的内容必须逐字不变。
43. **不得让 `scoreWith` 在锁外读 `s.cfg`。** 写侧 `SetWeights` 持锁写同一个结构体，而 `scoreWith` 是**每候选调用一次**的。配置标量必须经 `scoreConfigSnapshot()` 一次性取出（单次加锁）——本机 `-race` 不可用，这类竞争靠工具发现不了。
44. **不得在 M7 里再写一遍 `DecodeMS / max(CompletionTokens-1, 1)`。** 纯 decode TPOT 的**唯一构造点**是 M11 的 `DecodeObservation`（`internal/api/decode_observation.go` 的 `newDecodeObservation`，冻结 §1 指定），由 M11 在流式收尾构造**一次**；**M4 只读消费**（`registry.PureDecodeTPOTMS` 已降级为访问器，自己不做除法、不形成分母），M7 只消费 `ServiceObservation.TPOTPureMS`。合并审查的判据就是"是否存在第二处 `DecodeMS /` 或 `/ (completion_tokens-1)`"（`TestRoutingPackageHasNoTPOTDivision` 把这条判据变成可执行断言；M11 侧另有覆盖全仓的 `TestSingleTPOTComputationSite`）。**同一个约束也适用于 M2**：`ObserveDecode` 现在接收已算好的 TPOT，不再自己除。
45. **不得用窗口均值当服务曲线的基准。** 均值里已经含了高并发样本自带的放大，再乘一次放大系数等于把同一份负载计两次。基准必须取 `ServiceCell.BaselinePureDecodeTPOTMS`（拐点以内的最好观测）。
46. **不得让 `signal_confidence = invalid` 的候选进入"满足双预算"的集合。** 无法证明它达标就不能说它达标。反过来也**不得**因为样本不足就惩罚它（规则要求不做负面推断）：它照常在第 ③ 步参与比较。
47. **不得改 `ViolationReason` / `SignalConfidence` 的取值集合。** 它们是共享接口冻结表 §3/§4 的枚举标签，会被 M2 用作指标标签值。要新增取值必须走变更请求。
48. **不得让 prefix affinity 进入 service_curve 的排序键。** 它只能是第 ④ 步（平局）里的软奖励；把 `prefix_saving_tokens` 折进 `Cost` 会让"亲和满格但明显违约"的候选胜出。
49. **不得在 `Explain` 路径上冻结按档基线。** 冻结写状态，与禁止事项 11 同源；`baselineFor` 必须收到 `advance=false`。
50. **不得让 `KneeTolerance` 大于后端单步放大比例。** 那会让第一条越界流判不出越界、拐点滞后一档，而"低估放大"是危险方向（预测偏乐观 → 把流量灌进已经越了拐点的实例）。
51. **不得把块口径或折算口径的 TPOT 引进服务曲线。** 基准 TPOT 只能来自 `pureTPOTFromSignals` 的三档（全是每输出 Token 口径）。`InstantTPOTMS` 是块口径、`InstantTPOTTokenMS` 是 M4 的第二处折算点——预测值要与**按档基线**比大小，尺子随档位变则违约判定本身就是错的。
52. **不得把 `SampleCount` 与 `ServiceCellSamples` 合并。** 前者是 guard 判定窗口的样本数（m7-control 填），后者是服务曲线单元格的样本数（m7-signals 填）。两者回答的是"保护态判定可信吗"与"拐点估计可信吗"两个不同问题。
53. **不得在 guard 四元组上自造第二份定义。** `GuardState` / `TransitionReason` / `SampleCount` / `BaselineAgeMS` 的类型与字段名以 `ScoreBreakdown`（scheduler.go）与 `ControlStateView`（control.go）两处为准：**定义归 m7-signals、填值归 m7-control**。要加字段提变更请求。
54. **不得把 `PrefixBenefitSoftened` 与累计计数 `affinity_benefit_softened_total` 混用。** 后者回答"这一轮撤销了多少次"，前者回答"**这一次**的亲和系数为什么是 keep"；只看累计量无法把某一条决策日志归因到具体原因。
44. **不得在 M7 准入里自己估计 knee。** knee 的在线拟合是 M7 信号层的职责；准入只**消费** `KneeSource`。自己再拟合一套会形成第二个真相来源，而两者的一致性没法靠测试长期守住。
45. **不得让 knee 生效时的解码流槽位落到 1（乃至 0）。** 硬地板 `MinKneeStreamFloor = 2` 不可配置、不可被 `max_decode_streams` 压低。历史缺陷的形态正是"槽位 0 → min_slots → 1"，症状是成功率崩掉而 TPOT 看起来变好——那是把"没服务"记成了"服务得很快"。
46. **不得把 knee 的三项预算合并成"一个准入预算"。** 请求数 / Token 工作量 / 解码流槽位回答三个不同的问题（还能排进几条 / 还能压多少工作量 / 还能开几条流），合并之后任何指标面都回答不了"这一轮该做哪一件事"。请求数预算与 Token 预算的拒绝原因必须可区分（`AdmissionRejectReason` 的四个值各占一个）。
47. **不得让 xlong 无限占用解码槽位。** 它的生效槽位同样是该实例的 knee（夹在配置上限与地板之间），且其工作量按预计 decode token 计入 Token 预算。
48. **不得让请求在 `Pick` 失败后入队超过一次。** 放行与"原子复检 + 选点 + 租约"必须是同一步：先放行再由调用方重新 `Pick` 就是"轮询重入"，`queue_reentries` 会随等待时长线性增长。
49. **队列放行前必须替等待者执行原子复检。** 复检成功才交付租约。调用方已离开时必须立即 `Cancel`，归还并发名额和 Token 工作量。已发放租约持有预留直至 `Commit` 或 `Cancel`，确保延迟登记的请求仍占用自己的并发名额。
50. **不得先唤醒后释放容量。** 顺序颠倒会让被唤醒的那次复检必然落空，既烧掉一次复检额度又虚增唤醒次数。计数先减完、出锁之后才发布事件。**"出锁之后"是硬要求，不是代码风格**：复检最终会回调 `Scheduler.Pick`，而 `Pick` 要拿调度器锁 `s.mu`，释放路径本身正持着它。若在持锁时发布事件，而队列又在持 `q.mu` 时执行复检回调，锁序就成了 `s.mu → q.mu → s.mu`，构成**自锁死**。因此 `releaseReservation` 必须先 `s.mu.Unlock()`、再 `PublishRelease`；队列侧同理，`redispatch` / `deliver` 一律在**锁外**调用复检回调。**后续任何流若要动释放顺序或队列的放行实现，必须先读这一条。**
51. **不得让容量释放事件每个 Token 触发一次。** 事件必须按 `(instance, lane)` 合并唤醒；不同实例或不同档位不得合并。
52. **不得全局广播唤醒。** 事件只唤醒对应 lane/tier；目标档为空时**回退**到另一档（work-conserving）是允许且必需的，但"无条件唤醒所有等待者"会让一次释放把全部等待者同时推去抢名额。
53. **不得把 `QueueStats.Canceled` 的语义改掉。** 它是 `Wait` 路径的既有计数；新路径的三分法用新增字段（`TimedOut` / `ClientCanceled` / `RejectedFull`），不得复用旧字段。
54. **不得为"复检用尽"新增 `queue_rejected_total{reason}` 的标签值。** M2 的标签枚举是红线；该情形复用 `wait_timeout`，与"等满窗口"的区别由访问日志的 `queue_redispatch_attempts` 表达。
55. **不得让短档 aging 压过长档保底。** 老化对**长档**是一次透支（放行后 `longCredit` 归零），对**短档**却没有任何额度代价；老化若整体排在保底之前，一批已老化的短请求可以一次次插在保底前面，把长请求无限期推后（实测：5 个已老化短请求 + 1 个新鲜长请求、份额 0.5，长请求被推到第 6 位）。因此放行顺序固定为 **① 长档保底（额度 ≥ 1）→ ② 老化 → ③ 事件定向 → ④ 短优先/长兜底**。这条由 `TestShortAgingDoesNotStarveLongCredit` 守（含"关掉短档 aging 后长档待遇完全相同"的反证）。
56. **不得把 `MinKneeStreamFloor` 做成可配置项。** 它是"低于它就不再是控制并发、而是拒绝服务"的物理下界（= 2），配置里**没有**这个键，M0 **也不应**新增；`max_decode_streams`、`knee.min_streams`、`knee.default_streams` 一律压不穿它。这条由 `TestKneeFloorSurvivesConfiguredOneStream` 守（断言里写**字面量 2**，不引用常量——引用常量会让"把常量改成 1"也一起通过，成为恒真断言）。
44. **不得让保护态只依赖比值恢复这一个正面证据。** 保护态的落点是单向棘轮（`slots` 是 `inflight` 的上界，而 `inflight` 又被压到 `slots` 以内），当恢复阈值低于该口径的比值下界时它是**吸收态**。四条退出路径（比值 / 零负载 / 停滞 / 绝对上界）必须同时存在，且后三条**不依赖比值**。
45. **不得用"样本数比上次多"作为推进连续恶化计数的前提。** 滚动窗口在两次判定之间可以一个样本都没新增，要求"必须新增"会把控制器变成一个永不降级的控制器——把一条真实的控制回路静默掉，比"同一份数据被读两次"更糟。
46. **不得让陈旧基线参与降级判定。** `ewma` 基线是实例自己上一次 decode 结束时的观测，长时间没有请求时它停在旧值上；拿它去比新鲜的尾延迟必然偏高，于是控制器会持续降级一个其实没被观测到变慢的实例。
47. **不得把 `Valid=false` 的 §1 样本当成可用值。** 尤其**不得把 0 当成"每 Token 零耗时"**（无限快）。样本不足时**不降槽位、不做负面推断**。
48. **不得在 M7 里计算 `decode_ms / (completion_tokens-1)`。** 纯 Token TPOT 只有一个计算点（M11 流式收尾的 `DecodeObservation`，B15 §1）。**包括不得用 `Signals.InstantTPOTTokenMS` 顶替**——那个值由 M4 从块口径乘一个同形的折算因子得到，本身就是第二处计算点。
49. **不得把阈值比较建立在跨口径的比值上而不加标记。** 块口径分子 ÷ Token 口径基线时必须置 `CrossUnit=true`，并让"有界保持退出"承担活性；把跨口径比值当成物理比值会让"恢复条件是否可达"变成一个无法回答的问题。
50. **不得把保护态退出与 AIMD 降档放在同一次判定里。** 退出意味着"当前口径下已经拿不到必须继续收容的证据"，与"继续降档"不可能同时成立；同一次调用里两者叠加会把退出时的保守抬升打回原值（B12 实测）。
51. **不得把命中 token 数当成 KV 池占用去算压力。** 引擎侧前缀缓存在 `--cache-ram` 里、与 slot 的 KV 池分离，命中在 slot 池里**只占 1 个 token**。命中 token 数减的是 prefill **计算量**。
52. **不得把"目录里记着这个前缀"当成命中收益。** 收益只按后端自报计数器的**实际增量**算；KV 会在压力下被换出，而目录只表达"曾经出现过"。
53. **不得在收益读数无效（无 prefill 速率 / 压力算不出 / 计数器缺失）时削弱压力判据。** 拿一个猜出来的收益去撤销保护，与"把未知当成 0"是同一类错误。
54. **不得让热点份额的软归属把亲和系数压到 0 或把实例从候选集里剔除。** 它是奖励项的缩放，不是第二套剔除逻辑：系数恒为正，实例始终仍在候选集里。
55. **不得在 M7 里重算前缀哈希。** 前缀定义在 M9（`ExtractPrefix`），其入参规范化是与 M8 的隐式字节级契约。M7 只经可选的 `PrefixKeyProvider` 消费；未实现该接口时本层整体退化为不生效。
56. **不得让 `guard_state` / `transition_reason` 的取值集合超出 B15 共享接口冻结 §5 的枚举。** 它们是 M2 指标标签值，取值集合失控等于时序数据基数失控。

越界时应怎么办：需要一个新的打分因子 → 这是天然跨模块改动（M4 可能要提供新信号、M2 可能要加指标、M0 可能加权重字段）。在本文档「变更记录」登记后，按铁律 5 先向用户报告改动范围，不要单方面添加。

候选成本的稳定排序先排列紧凑索引，再按置换环移动完整诊断行，保留等分实例原序和全部 `ScoreBreakdown` 证据。tie 抽签分两次按原候选次序累计同一权重，不再分配下标与权重切片；候选集合、随机数消耗次数、累计浮点运算次序及准入不变。

## 变更记录

2026-11-25 加权成本按模型均衡分配冷前缀归属。温前缀可用实时在途校正采集后已回落的排队信号。

2026-11-25 Pick 和 Explain 按节点有效请求槽计算比例亲和排队边界。

2026-11-25 队列提供模型粒度的等待状态供接入层选取 L3 预算。

- 2026-11-25 加权成本可对显著的前缀复用容忍有界的轻度排队，并对长前缀首波派发保留确定性归属。

- 2026-11-24：加权成本支持配置后端排队软线。输入队列保留各原始档位的权重份额，老化最多借用有等待者档位每轮的一个额度。原始档位更高的请求不可借亲和超越当前队首。

- 2026-11-24：容量释放扫描保留有亲和的队首，并对其余符合条件的等待者按前缀亲和度选优。

- 2026-11-24：增加可选的容量释放前缀亲和扫描与队首跳过上限。

- 2026-11-22：缩短同模型 Prefill 打分与预留的临界区。

- 2026-11-22：加权路由增加可选的在途 Prefill 成本，使用实时请求阶段与预留账本。

2026-11-22：调度租约支持 Outlier 半开的独占短流试探。Blueprint 启用 KV 在途记账并标注上下文权重口径。

- 2026-11-24：高并发（`max_concurrency_per_instance > 64`）时，亲和负载门控将 `runningNorm` 缩放到 `1.5*maxConc`、`queueNorm` 缩放到 `max(16, maxConc/4)`（`<= 64` 保持 32/16 不变）；对未命中任何实例前缀记录的冷前缀启用 HRW 确定性主副本提示（仅在所有候选 raw affinity 为 0 且存在可共享 `PrefixKey` 时生效，仍受完整负载门控约束）；流式请求在首个可见正文 chunk 到达并完成 Flush 时即可登记前缀亲和（HTTP 错误或未产出正文时不登记）。
- 2026-11-24：有界排队反馈模式按后端运行数判定稳态排队压力，并避免一次请求完成触发缩槽。任意有效排队仍立即退出前置快升。
- 2026-11-23：有界排队反馈模式支持满槽后的新鲜后端余量遥测前置快升，并在压力、错误或需求回落时交回完成请求反馈。
- 2026-11-23：有界排队反馈模式增加自相对死区、单窗口慢启动和后端队列/KV 压力制动。保持完整满载周转、固定基线约束与既有配置。

- 2026-11-17：新增 `internal/routing/adaptive_queue.go` 有界排队反馈控制器和回归测试；启用条件、既有配置复用、硬上限、预填充准入及只读诊断语义见「动态并发控制」。专用 tail/amplification guard 与关闭面维持旧策略。

2026-11-17：提高大队列下的有效容量利用率：合并事件与定时兜底都可在成功后连续补槽，首次失败即停，批次受开始时队列深度约束；不再每个空槽等一个重试间隔。新入队通知不会消耗老请求的复检额度或推迟兜底。取消后失败的复检不再把请求重新放回队列；取消已交付租约在队列锁外归还，避免容量释放自锁；取消摘除复用原数组并清空尾引用。开关、容量默认值、错误码、事件合并与复用正确性门槛均不变。

2026-11-16：仅在 weighted_cost 的有效 TPOT 权重非零时优先消费新鲜、有限、非配置
折算的 Token 口径进度信号；拒绝无时刻/未来/陈旧/缺失/非法与块口径替代，保留
原 EWMA/backend/cluster/none 回退。同步选用值的来源时刻、参与位与拒用原因；
权重零及其他策略评分逐位不变。固定 Mock 的输出单位估计与纯 backend timing
分别报告；配置键、默认权重、M4/M11 实现与 FilterReason 字符串不变。

2026-11-15：同步 M4 `LastSampleAt` 为有效 TTFT 专属新鲜度；M7 沿现有时间戳读取，不新增评分或探测策略。

2026-11-15：修复服务曲线聚合缓存无新写入时不执行 TTL 的缺陷；按最早有效样本到期时间重聚合，未到期读取复用缓存，原始样本与现有配置/评分策略保持。

2026-11-15：增加 `ServiceObservation.TTFTFromUpstreamDispatch`，让 M11 显式区分后端派发到首可见内容与客户端完整 TTFT；新口径不再重复扣除网关排队。缺省 false 兼容旧调用方，不改评分、配置或显式后端阶段采样。

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


2026-11-11：修复输出 token 数快速解析的正数回绕溢出，回归覆盖 `18446744073709551617` 等大数；不改变正常整数解析与路由配置。

- 2026-11-05：S1 候选仅修改 `weighted_cost` 并发归一化：共享完整模型的最大有效在途快照（包含未提交预留，下限 1），单实例硬上限仍只保护准入；新增 `ConcurrencyScale` 及其决策输入证据。评分权重、后端遥测、延迟回退、探索、租约与其他策略不变；是否保留由独立受控验证决定。
- 2026-10-13：为加权首字软保护加入可关闭的 TPOT 相对预算和在途上限；未知与陈旧信号不作为慢样本，首字池全部超解码软预算时保留首字保护与原成本优先级。残差完成路径改为增量分位数，稳态零分配。
- 2026-10-12：将完成请求 TTFT 校准用于显式启用的加权路由成本平局软选择；复用原配置与窗口，不增加硬过滤或容量拒绝。
- 2026-10-12：增加默认 0 的 `WeightedCostMaxDelta`；只在足够可信的尾差出现时扩大成本平局范围，全部容量与回退仍生效。
- 2026-10-12：加权策略也将选中候选的预测和校准标量复制到 Decision，避免 M11 指标投影将预测覆盖为 0 而阻断完成反馈。

2026-10-12：减少评分求和的哈希读取和新鲜中位数临时分配。32节点热路径前后交替各三次微基准，中位数33.762→32.679µs（3.21%降低），89,207→88,183B/op、153→149allocs/op；381项路由测试通过。这是组件测量，不直接等同于端到端 TPOT 收益。

2026-10-10：恢复并验证原子准入直接遍历评分数组的实现；普通硬过滤复用私有快照空间，亲和覆盖保留未过滤集群；ETA 状态表惰性分配，贡献表一次预留 11 项。32 节点热路径微基准分配约 166KB→89KB、耗时约49µs→35µs；仅为组件结果，不代表 5000 RPS TTFT/TPOT 达标。

2026-10-09：原子准入改为首选后直接遍历已排序候选，消除完整诊断数组的第二份分配。实验速度优先策略及其配置字段已撤回：5000 RPS 长轮次未通过零失败验证，原 v8 对照也失败；失败轮次不构成优化或达标证据。



2026-10-09：硬过滤的并发快照显示满载时，同准入锁序复检实时在途与尚未提交的预留，防止旧预留快照和已转移的实时计数重复相加后误拒绝。并发上限与最终原子预留判定保持一致。

2026-10-09：稳定排序大诊断行改为紧凑索引排序与置换，tie 抽签移除每请求的下标/权重切片；逐随机种子对照原抽签，保留选点、完整证据与随机序列。

2026-10-08：`SetLogDecisions(false)` 在 `Pick` / `PickExcluding` 中生效，跳过选点后的 `DecisionInputs` 来源证据分配；默认/true、`Explain`、完整 Contribution、成本计算、选点、保护、校准预测和指标保持。未新增配置或改变 TPOT 计量。

2026-10-08：`Pick` / `Explain` 共用本次配置快照的打分标量；原子预留通过 M4 `LiveWorkSnapshot()` 一次锁读取三项实时计数。完整 Contribution、保护与指标契约保持，未新增配置、未改变输出或 TPOT 计量。

| 2026-10-03 | TPOT 曲线新增可选 `decode_exposure_training`；训练使用解码期在途暴露 P95，窗口样本缺少可信暴露时排除，不回退到请求完成快照。新增固定容量的阶段分布记录。 |

| 日期 | 变更 |
| 2026-11-22 | 容量拒绝与同组其他副本熔断并存时进入容量队列。在途 Prefill 成本以固定 512 token 的工作单位计量。 |
| --- | --- |
| 2026-11-28 | v3-3 增加物理 PD 两阶段准入与交接，以及 SLO 派发截止和 gold 槽位保护。 |
| 2026-10-02 | 登记独立 TTFT queue/prefill 预测需求：按输出档分组校准实测 queue wall 与等待压力关系；prefill 使用纯阶段持续时间/输入 token；阶段信息只能在请求完成后校准后续请求；未知/陈旧/样本不足保持低置信度与原回退，不影响 Decode 预测与排序规则。 |
| 2026-10-02 | M7 TTFT 首字排队估算改为 `active_decode + pending + 当前请求`，pending 取 gateway ledger 与新鲜 backend queue 的较大值，避免重复计数。只改变首字槽位压力预测；legacy decode backlog、解码投影流数、TPOT 放大、预算和排序不变。仍使用 decode knee/TPOT 单步估算，未声称 TTFT queue 已独立校准；独立 Mock seed 复验见 `experiments/MOCK-ROUTING-DIAGNOSTIC-20261002-v8/` 与扩样三重复复验 `experiments/MOCK-ROUTING-DIAGNOSTIC-20261002-v9/`；v9 未通过 knee 稳定性门槛，故不宣称已消除退化。 |
| 2026-10-01 | 解码负载单位对照与独立受控开关：`legacy`（缺省）保持选点；`shadow` 在同一服务曲线快照下记录旧/输出专用负载、amp 与 TPOT 预测但不影响选择或训练；`output_only` 显式切换放大器到 `decode_backlog + expected_output`。同时修正 backlog 的输出占比估算，使分母包含 M4 在途预留中的 prompt 估算、预计输出与上下文安全余量。prompt 与安全余量继续服务 prefill、上下文容量、KV 和准入保护；当前请求只计一次。 |
| 2026-10-01 | 修正服务曲线 TPOT 训练语义：`ObserveDecode` 仍只接收 M11 完成请求后的观测，但 M11 现在只用单位匹配的后端生成计时 `timings.predicted_per_token_ms` + `predicted_n`；缺失或校验失败的请求不训练 TPOT，不用首可见内容到末内容的交付窗口除以全量输出数，也不从 SSE 块/字符数推导输出量。旧交付窗口仍保留在 M11 兼容指标与日志，并标明不可用于该服务曲线训练口径。该变更不改队列、候选、路由目标、曲线公式或 Mock 参数。 |
| 2026-10-01 | 残差窗口键从 backend ID × 档位扩为 backend identity generation × backend ID × 档位。M7 在候选评分时依 M4 快照代次退休旧窗口；M11 完成回调携带决策时捕获的代次，旧请求迟到完成会被忽略。未改变预测、分位数、fallback、候选集合、选点或默认开关。 |
| 2026-10-01 | **冻结 TTFT 阶段为请求到首个可见生成内容**：候选 `predicted_ttft`、TTFT 服务曲线观测与后端 TTFT EWMA 使用首内容时刻；只含 SSE 元数据（如 role）的帧不启动 M7 TTFT/纯 decode 观测。兼容日志 `ttft_ms` 仍保留首 SSE 数据帧口径，比较预测误差须配 `first_visible_ttft_ms`。 |
| 2026-09-27 | **缺陷 F1 修复（`serviceProjection` 三个量混用）+ 缺陷 F2 修复（`service_curve` 选择顺序插入 ①.5「TTFT 预算硬过滤」）。两者都由本机 10 分钟六面实测定位，并**改写了 §2 冻结表的两行**（`PredictedTTFTMS` 公式、选择顺序），是本表唯一一次顺序变更。**<br>① **F1 现象（实测遥测）**：`routecache_sched_prediction_error_ms` 均值按档为 ttft `long +24 925.4 ms` / `short +22 378.0` / `medium +21 268.1` / `xlong +13 646.4`，而 tpot 只有 `+8 ~ +22.7 ms` —— **预测的首字时间约 25 秒，实测约 0.2 秒，放大 ~120 倍**。数量核对：在途 ≈14 条 × ≈2065 token ≈ 28 906 × TPOT 8 ÷ 并行度 9.2 ≈ **25 135 ms**，与实测 `+24 925` 吻合到 **1%**。<br>② **F1 根因（三个语义错误叠在同一行）**：`servicecurve.go:1376` `floor := float64(s.effectiveTokensInflight(v))` → `:1377` `out.BacklogTokens = int64(floor)` → `:1531` `out.QueueWaitMS = float64(out.BacklogTokens) * out.PredictedTPOTMS / parallelism`。**(a) 口径错**：`effectiveTokensInflight` 是 M4 的**在途记账量**（prompt 估算 + 预留输出），其中 **prompt 分量全程计着**（`Advance` 只扣已生成输出），不是"排在本请求首字前面的积压"；**(b) 公式错**：`在途 token × TPOT ÷ 并行度` 算的是"**排空整条解码队列**"，即解码**完成**时刻，早已越过首字；**(c) 量混用**：同一个 `BacklogTokens` 既当首字等待、又供工作量维放大。该字段有 **9 个生产读取点**（`servicecurve.go:1531`、`eta.go:446/468`、`affinity_override.go:222/230`、`capacity.go:726`、`admission.go:478`、`scheduler.go:1678`），因此修复必须拆量而不是改数。<br>③ **F1 修法（拆成六个独立量）**：`TotalInflightTokens` = 原记账总量（**只**做账本与工作量维放大）；`BacklogTokens` 重新定义为在途**输出侧**（`cell.InflightOutputTokens`）；新增 `PrefillQueueWaitMS = max(0, 预计在途流数 − 拐点并发) × 预计 TPOT`；`PredictedTTFTMS = PrefillQueueWaitMS + PrefillMS + 开销`；新增 `PredictedDecodeFinishMS = (decode 积压 + 本请求输出) × TPOT ÷ 并行度`（把被删掉的那个量**放到它真正的语义位置上**）；`ProjectedLoad` 改用 decode 侧 + 本请求输出。<br>④ **F1 效果**：TTFT 预测误差 `long +24 925 → +262.9 ms`、`short +22 378 → +266.0 ms`；慢副本 **token 份额 17.38% → 4.77%**；池化 **TPOT P99 14.666 → 12.949 ms（比值 0.8414）**；池化 **TTFT P99 297.362 → 297.374 ms（未动——预测准确并不自动改善选择）**。<br>⑤ **F2 现象与根因**：`violation_total{reason="both_over_budget"}` 在**两个实例上几乎每次决策都成立**（mock-a 340/241/339/77、mock-b 152/41/54/66）⇒ 第 ② 步"优先同时满足双预算者"**恒选不出人**，决策退化到第 ③ 步 `max(两维比值)`；决策日志证实 `strategy="lowest_service_curve_slack"` 出现 1 337 次而 `tie_break_stable` 仅 6 次。后果是**只要快实例在某档只差 TPOT 一维**（实测 mock-a 616 次 `tpot_over_budget`），TTFT 这一维就在 ② 落空后**彻底退出决策**（③ 允许用一维已经很差的比值去换另一维略好的比值）。<br>⑥ **F2 修法**：在 ① 与 ② 之间插入 **①.5 `predicted_ttft_ms ≤ ttft_budget_ms` 硬过滤**；候选被全部滤掉时**退化为全部候选**（绝不返回空集，因此不会把本该 503 的负载变成新的 503 来源）；②③ 的评分与选择改在 `survivors` 上进行。<br>⑦ **F2 效果（同一 10 分钟、并发 48、精确重复轨迹）**：慢副本 **请求份额 0.25% / token 份额 0.79%**；池化 **TTFT P99 297.374 → 141.595 ms（比值 1.0015 → 0.4769）**、**TPOT P99 12.949 → 12.938 ms（0.8408）**；**0 失败 / 0 非200 / 0 零 token**；四档构成 Δpp **全为 0.0000**；精确缓存命中 1097/2400 = **45.7083%**；缓存正确性 **1097/1097 指纹一致、0 不一致**；TTFT 预测误差最终收敛到 **+4.1 ~ +34.9 ms**。<br>⑧ **配套文档**：`docs/final-phase/FROZEN-INTERFACES.md` §2 的两行（`PredictedTTFTMS` 公式与选择顺序）已在**同一次改动**里更新并附理由；两处均标注这是该表的**唯一一次顺序变更**。守卫与回归：`go vet ./internal/routing/...` 与 `go test ./internal/routing/... ./internal/api/... ./internal/registry/... ./internal/cache/... ./internal/config/...` 全部通过。 |
| 2026-09-27 | **新增「后端能力适配层」（`capability.go` / `capability_adapters.go` / `capability_timings.go` + `capability_test.go`）。本层只做一件事：让「后端没有这个量」与「这个量恰好是 0」在类型上无法混淆。** ① **12 个通用能力信号**（`SignalID`）与其单位/`Kind`/方向/本机实测可达性见上文「后端能力适配层」小节；`AllSignalIDs` 顺序冻结，`ParseSignalID` 对拼错的名字返回 false 而不是静默接受。② **三态**：`SignalUnavailable`（**零值**；结构上就没有）/ `SignalInvalid`（本该有但本次读数不能用：采集失败、计数器回退、时间窗为零）/ `SignalAvailable`（**值为 0 时就是真零**）。③ **「缺席 ≠ 0」由类型强制**：`SignalValue` 字段全不导出、无裸 `float64` 访问器（`Float()` 返回两值 ⇒ `if sv.Float() < x` 编译不过）、结构体不可比较、`FloatOr(0)` 在生产代码里被源码扫描守卫禁止、`SignalValue{...}` 字面量只允许出现在 `capability.go`。④ **适配器缝**：`CapabilityAdapter`（`Kind` / `Profile` / `RateSpecs` / `Adapt`，`Adapt` 是纯函数）+ `RawBackendReport` + `RateDeriver`（累计计数器的区间增量，首次只建基线、回退与零时间窗判 `invalid`、**绝不产生负速率**）+ `CapabilityCollector`。已登记 `mock`（实测）/ `llamacpp`（实测）/ `vllm` / `sglang` / `deepseek`（后三者**只有声明**，`Verified=false`，`Adapt` 返回 `ErrCapabilityAdapterNotImplemented`）。⑤ **实测边界**：Mock 的 `vllm:kv_cache_usage_perc` 是**真零**（未跑请求时 `0.0000`）；llama.cpp `:9101` 的 `/props` 无 KV 句柄、`/metrics` 的 15 个系列里**零个 KV 量** ⇒ `kv_pressure` / `kv_bytes` / `kv_blocks` / `expert_pressure` 在 llama.cpp 上必须是 `unavailable`。⑥ **注入点**：`SetCapabilityProvider` / `CapabilitiesFor` / `ProjectRegistrySignals`（M4 既有 `Signals` 的只读投影）；`Scheduler.capProvider` 字段由本次新增。**唯一进入决策路径的一点**是 `Scheduler.kvUsageFor`——`kvPressureVerdict` 与 `kvPressurePenalty` 改走它（`capacity.go` 内两处、调用点一处）。**未注入提供者时逐字返回 M4 的原表达式**，因此全信号缺席时决策逐位不变（`TestAllSignalsAbsentKeepsDecisionsBitIdentical` 用 `math.Float64bits` 指纹在 A/B 两面比对 Pick 与 Explain；`TestCapabilityProviderMatchingM4KeepsDecisionsBitIdentical` 是加强版）。⑦ **逐请求计时**：`ParsePerRequestTimings` / `PerRequestTimings.Signals` / `SavedPrefillMS` / `PromptMSPerTokenWith` / `PureTPOTCrossCheck`；来源分列为 `response.timings` 与 `/metrics`（后者是进程级累计，只能取增量）。`PureTPOTCrossCheck` **只做交叉校验**，`DecodeObservation` 仍是唯一权威。⑧ **修一个量纲缺陷（负向用例已加）**：`prompt_n = 1` 时 `prompt_per_token_ms` 是**每请求固定开销**而不是边际单价，实测会产出 `1889 × 30.048 = 56,761 ms` 的「省下的 prefill」，而该请求 wall time 只有 251 ms；该负载下 `prompt_n=1` 是常态（前缀缓存常驻，命中率 99.95%）⇒ 新增 `TimingPolicy.MinPromptTokensForUnitRate`（默认 16）与可选的聚合边际单价兜底，**单价不可估计时返回 `unavailable` 而不是一个算出来的数**。⑨ **未改动**任何既有 `FilterReason` 字符串、`Strategy` 取值、指标名/标签、HTTP 契约、配置默认值与决策准则；`capacity.go` 的两处改动是**等价改写**（无提供者时表达式逐字相同）。⑩ 新增 `capability_test.go`（30 条）。**待办（跨模块，未自行处理）见上文「待办」四项**：`TimingPolicy` 的 M0 配置键、`CapabilityProvider` 的生产实现、`PerRequestTimings` 在 M11 流式收尾处的调用点、以及 `llamacpp:n_tokens_max` 的口径说明。 |
| 2026-09-27 | **登记（非修复）：`clampEta` 的 `+Inf` 分支"会进遥测，但自身路径不可达"⇒ 登记 + 不改，并把可达性前提写成残留风险（依据上级裁决"两种结论都要给判据"）。** ① **会进遥测（判据：代码链 + 实测）**：`eta.go` 的 `clampEta` 对 `+Inf` 返回 `math.MaxFloat64 / 4`；`scheduler.go` 的 `b.EtaMS = clampEta(eta.EtaMS)`（Pick 与 Explain 两处）之后，Pick 路径 `scored[i].Cost = scored[i].EtaMS`、Explain 路径 `b.Cost = b.EtaMS` ⇒ 经 `internal/api/server.go` 候选行的 `Cost float64 \`json:"cost"\`` 出现在 **`?explain=` 的 `cost`** 字段（实测：`estimated_completion` 模式下 `cost == eta_ms`，两次请求 1600.50 / 1964.94，均为有限值）。`cost` **不在**访问日志的 `projectionKeys`（§2 十个键）里 ⇒ 只影响诊断接口，不影响访问日志与指标。② **但该分支不可达（判据：输入侧）**：`estimateEta` 在**缺信号**时返回 `res.EtaMS = 0`（零值，`Valid=false`）而**不是** `+Inf`（`eta.go`：`if !tpotValid || !prefillValid { res.Source = "none"; return res }`）；有效路径 `EtaMS = QueueMS + PrefillMS + DecodeMS` 三个分量均为有限量与有限样本的乘除，且 `capacity` 有 **≥ 1 的物理下界** ⇒ **估算器本身不产生非有限输入**。③ **结论：不修**（与 `servicecurve.go` 的 `out.MaxRatio = math.Inf(1)` 同一处置）。④ **残留风险（登记）**：若**上游样本**出现非有限值（`tpot` / `prefill` 来自 M4 的观测，M7 不复核其有限性），`clampEta` 会把 `MaxFloat64/4` 写进 `cost` 与 `eta_ms`；且 `clampEta` 在 `etaValid` 闸门**之前**执行，因此"该实例 ETA 无效"挡不住这个值。**若将来要修**：**不得照搬 A-1** 的 `costNoBudget = 1.0`——`clampEta` 是**逐候选**的，"无 ETA"折成小数会**排在真有 ETA 的候选之前**，改变选点方向；正确形态是"显式哨兵且**排序在后**"（保留一个大而有限的上界，或把"无 ETA"单列为一条排序规则 + 有效位）。**本轮不改。** ⑤ `servicecurve.go` 的 `out.MaxRatio = math.Inf(1)`（`projectService` 无效预测分支）**只写不读**（全仓另一处只是测试名），不污染遥测 ⇒ **登记 + 建议清理，本轮不改**。 |
| 2026-09-27 | **缺陷 A-1 修复：`service_curve` 模式首请求的 `cost` 溢出（每个新进程的第一次请求必然出现）。** ① **现象（实测，全新进程第 1 次请求）**：候选行 `cost = 4.4942328371557893e+307`（即 `math.MaxFloat64 / 4`），而同一次请求的 `ttft_budget_ms` 与 `tpot_budget_ms` **都是 0** —— 按档基线还没预热完，没有任何一维可比。② **根因**：`applyBudgets` 在"两维预算都算不出来"时把 `max(Inf, Inf)` 换成 `math.MaxFloat64 / 4`（`+Inf` 的替身）当作排序键，而这个值**就是 `cost`**（`b.Cost = b.MaxSlackRatio`）。③ **处置**：新增具名常量 `costNoBudget = 1.0` 取代该哨兵——**有限、有界**，且这一格里**全部候选同值**（`ttftBudget`/`tpotBudget` 是每次 `applyBudgets` 对整个候选集算一次）⇒ 第 ③ 步 `max(比值) 最小者` 必然平局 ⇒ 由第 ④ 步的稳定次序决出，**选点结果与修前逐位一致**；变的只有遥测，不再吐出一个既不可比又不像错的数。"这次没有预算"由 `BudgetSource = none`（投影成 `budget_source="unavailable"`）与 `SignalConfidence = invalid` **显式**承载。④ **未改动**：比值计算本身、`ViolationReason` 的判定分支、选择顺序（冻结 §2 的四级顺序）一字未改；`CostUnit` 仍是 `ratio`。⑤ **同族发现（未修，仅报告）**：`internal/routing/eta.go` 的 `clampEta` 对 `+Inf` 仍返回 `math.MaxFloat64 / 4`，同一个 `cost` 遥测通道在 `estimated_completion` 模式下会看到同样的荒谬数；**不能**照搬本次的小值修法——`clampEta` 是**逐候选**的，"没有 ETA"的候选若被折算成一个很小的数会**排在真有 ETA 的候选之前**，改变选点方向。正确修法需要独立裁决（例如为"ETA 不可用"单独开一条排序规则）。⑥ **测试**：`servicecurve_test.go` 新增 `TestServiceCurveFirstRequestHasNoAbsurdCost`（全新调度器 + 空窗口 + 永不冻结基线 ⇒ 每个候选的 `cost` 必须有限且 ≥ −1e6/≤ 1e6）与 `TestServiceCurveNoBudgetKeepsSelectionOrderStable`（同输入两次运行选点与候选次序一致）。 |
| 2026-09-27 | **禁止事项 44 的契约文本更正：纯 decode TPOT 的「唯一实现」改为「唯一构造点」（上级裁决 B-b）。** ① **原文**："纯 decode TPOT 的唯一实现是 M4 的 `registry.PureDecodeTPOTMS`"；**现文**："唯一构造点是 M11 的 `DecodeObservation`（`internal/api/decode_observation.go`），**M4 只读消费**"。② **理由**：合并后 M11 的 `newDecodeObservation` 成为 `DecodeMS / max(CompletionTokens−1, 1)` 的构造点，而 `registry.PureDecodeTPOTMS` 当时仍自己做同一次除法 ⇒ 全仓有**两个分母形成点**，与 §1 的"唯一计算源"直接冲突。经上级裁决，`PureDecodeTPOTMS` **降级为访问器**（签名由 `(decodeMS float64, completionTokens int)` 改为 `(pureTPOTMS float64, valid bool)`），该跨模块改动已授权并已在 `registry.md` 登记。③ **本模块（M7）无任何代码改动**：`TestRoutingPackageHasNoTPOTDivision` 的扫描范围与判据一字未改，其文档注释同步更正（仅注释）。④ **守卫强度**：M11 侧的 `TestSingleTPOTComputationSite` 覆盖全仓生产源码，断言分母形成点恰有 2 处（唯一构造点 1 处 + 白名单 `registry.go` 块/Token 比值 1 处），白名单每条必须写理由；该守卫此前的括号逃逸漏洞（`decodeMS / (tokens - 1)` 一类写法会整体逃逸）已修复并四注入复测。 |
| 2026-09-27 | **（第三轮 · 上级裁决登记）① 与 m11-project 在 `internal/metrics.ObserveDecode` 上的冲突已由上级裁决为「取 m11-project 的删除」**：我放弃对 `internal/metrics/` 的全部 hunk，并删掉 `internal/api/server.go` 里对该方法的生产调用；方法本身与 `decode_seconds` / `decode_tpot_seconds` 两个直方图的写入由 m11-project 的补丁收口（改由 `DecodeObservation` 写入）。**合并后全仓只剩 `registry.PureDecodeTPOTMS` 一处 TPOT 除法**（另两处是白名单：`server.go` 已发布的含排队 `tpotMS`、`registry.go` 的块/Token 比值）。**本补丁不改 `internal/metrics/` 的任何代码。** ② **`violation_reason` 扩容获批**：新增 `hard_filter_pool` / `hard_filter_kv_pressure` / `admission_overload` / `admission_congested` 四个取值（§3 由 12 扩到 16），`ViolationReasonForFilter` 因此从"就近归类"变成**一一对应**；既有 `FilterReason` 字符串与 §3 既有取值一字未改（`TestFilterReasonStringsAreFrozen` / `TestViolationReasonEnumIsFrozen` 守着）。③ **契约写明「预算/预测不可用 ≠ 达标」**：该情形记 `ViolationReason = none`，必须与 `SignalConfidence`、`BudgetSource` 一起读（上级裁决接受该处置，不为它新增枚举取值）。④ **`estimated_completion` 的内部语义保持不动**：`eta.go` 的线性 decode 项**仅加注、行为零变化**（上级明确本轮不授权改它），替换统一排序键这件事由服务曲线的双预算 slack 路径承担——这样"哪个机制产生了收益"仍可归因。 |
| 2026-09-27 | **（同一轮第二次改动）落地共享接口的字段定义与两项跨流约束。** ① **§5 guard 四元组的字段定义**：`ScoreBreakdown` 与 `ControlStateView` 各新增 `GuardState` / `TransitionReason` / `SampleCount` / `BaselineAgeMS`（**类型与字段名由 m7-signals 落地，值由 m7-control 填**；`ControlStateView` 注释里写明分工）。② **新增 `ScoreBreakdown.PrefixBenefitSoftened`（JSON `prefix_benefit_softened`）**：逐次布尔量，语义 = 本次决策中 prefix 的亲和压力惩罚被收益闸整笔撤销为 keep；与累计计数 `affinity_benefit_softened_total` 分开（值由 m7-control 填）。③ **服务曲线的 TPOT 口径收窄**：基准 TPOT 只从**每输出 Token 口径**的三档链取（`ewma` → `backend` → `cluster`，新函数 `pureTPOTFromSignals`），**删掉**原来会回退到块口径 `InstantTPOTMS` / 折算值 `InstantTPOTTokenMS` 的路径与 `tpotCaliberOf`；`TPOTCaliber` 因此恒为 `token` 或 `""`。理由：预测值要与**按档基线**比大小，尺子随档位变则违约判定本身就是错的。`estimated_completion` 的 `pickInstantTPOT` 语义一字未改，两条路径刻意不共用取值器。④ 新增禁止事项 51~54。⑤ **`/debug/instances`** 候选新增 `guard_state` / `transition_reason` / `baseline_age_ms` / `prefix_benefit_softened` / `service_cell_samples`，并把 `sample_count` 明确为 §5 四元组的 guard 样本数（此前误填服务曲线单元格样本数）。⑥ **确认无影响**：本模块不引用保护态 `hold_ms` 或其常量，m7-control 的 `hold_ms` 语义收窄（"有负载时的最短保持"）对第 1~4 步无影响。 |
| 2026-09-27 | **新增「服务曲线 + 双预算 slack」策略（`strategy: service_curve`）与 `{后端 × 输出档位}` 观测窗口；统一纯 decode TPOT 口径（用户 11 步实施顺序的第 1~4 步）。** ① **第 1 步 · TPOT 口径统一**：新增 `ServiceObservation`（M7 的窗口入参）与 `Scheduler.ObserveDecode`；M7 **只消费** M11 算好的纯 decode TPOT，包内不存在第二处 `DecodeMS / max(CompletionTokens-1,1)`（`TestRoutingPackageHasNoTPOTDivision` 守着）。**五处同源**：访问日志 `tpot_pure_ms`、M2 `decode_tpot_seconds` 与 `decode_tpot_p95|p99`、M4 `EWMATPOTMS`、`?explain=` 的窗口读数、调度器预测值——全部来自同一次 `registry.PureDecodeTPOTMS` 调用。**查清的既有差异（本次修正）**：③ Registry 的 `EWMATPOTMS` 此前拿的是**含网关排队**的 `tpotMS`，而 ①② 拿的是纯 decode ⇒ 同名的 TPOT 在高负载下差一个量级，"预测 vs 实测"的比对因此无意义；现在 ③ 改为纯 decode 口径，**含排队的那个数仍然存在**（访问日志 `tpot_ms` 与 `tpot_seconds` 一字未改）。② **第 2 步 · 滑动窗口**：新增 `serviceWindow` / `serviceCellState` / `ServiceCell`，每个 `{后端 × 输出档位}` 单元格维护 TTFT、纯 prefill ms/token、纯 decode TPOT、排队等待、活跃解码流、在途请求、在途输出 Token、每流 decode 吞吐、前缀命中 Token、信号时刻、样本数、置信度与**在线估计的拐点并发**；窗口**有界**（`window_samples`）且**滑动**（`window_ttl_ms` 保鲜期），聚合在读取时惰性重算（不在请求路径上排序）。③ **第 3 步 · 服务曲线**：`predicted_tpot = service_curve(projected_decode_load, projected_decode_tokens, projected_active_streams)`，基准取**该实例该档拐点以内最好的观测**，放大系数由 `max(流量维, 工作量维)` 给出（取较大者而非相乘，避免把同一份负载计两次）。**`eta.go` 的 `expected_output_tokens × EWMA_TPOT` 不再是统一排序键**（该行已加注说明，仅服务既有的 `estimated_completion` 策略）。④ **第 4 步 · 双预算 slack**：`ttft_budget = 0.70 × baseline_ttft_p99(tier)`、`tpot_budget = 0.80 × baseline_pure_tpot_p99(tier)`，基线按 tier **冻结**保存（`config` → `frozen` → `provisional` → `candidates` 四级回退，来源记进 `BudgetSource`）。选择顺序冻结为 ①硬过滤 → ②优先双达标 → ③`max(比值)` 最小 → ④平局用 prefix saving / queue wait / fair-share 赤字 / 派发份额 / 实例 ID → ⑤prefix **只软奖励**（由 ② 的分组结构性保证）。新增 `Decision` / `ScoreBreakdown` 字段逐字对齐共享接口冻结表 §2：`PredictedTTFTMS`/`predicted_ttft_ms`、`PredictedTPOTMS`、`TTFTBudgetMS`、`TPOTBudgetMS`、`TTFTSlackMS`、`TPOTSlackMS`、`ViolationReason`、`SignalConfidence`、`PrefixSavingTokens`、`ProjectedDecodeLoad`（另有 `ProjectedDecodeTokens` / `ProjectedActiveStreams` / `PredictedQueueWaitMS` / `PredictedPrefillMS` / `ServiceAmplification` / `KneeConcurrency` / `BudgetSource` / `ServiceCurveSource` / `ServiceCellSamples` / `TPOTCaliber` 等配套读数）。⑤ **稳定枚举**：`SignalConfidence` ∈ `high`/`medium`/`low`/`invalid`（§4）；`ViolationReason` ∈ §3 的 12 个取值，并新增 `ViolationReasonForFilter` 作为"既有 `FilterReason` → §3 标签"的**唯一实现**（`FilterReason` 字符串一字未改，仍有 `TestFilterReasonStringsAreFrozen` 守着）。⑥ **修正一处既有差异**：`Explain` 与 `Pick` 现在传同一个 `requiredTokens`（此前 `Explain` 少一个 `ContextSafetyMarginTokens`，导致诊断的 `ContextRatio` 与决策不同）。⑦ **向后兼容**：本项没有 `Enabled` 字段（开关是 `Strategy`），其它策略下本节逻辑一次都不读；`TestServiceCurveOffKeepsPickBitIdentical` 断言 `math.Float64bits(cost)` 相等（含"窗口堆满观测也不影响选点"）。⑧ 新增禁止事项 44~50；新增单测 `internal/routing/servicecurve_test.go`（20 条，覆盖 ①样本不足⇒invalid 而非 0 ②双预算优先 ③max 比值 ④平局次序 ⑤prefix 不覆盖违约 ⑥拐点在线估计 ⑦基线冻结 ⑧关闭逐位一致 ⑨Explain 同口径 ⑩枚举冻结 ⑪无第二处 TPOT 除法）。**未改动任何既有 `FilterReason` 字符串、指标名或标签集、HTTP 契约与配置默认值。** |
| 2026-09-27 | **上级裁决后的收口（R2 / R8 / 三条确认）**。① **R2 裁决：不授权修改 M2 既有序列。** 全局 Token 工作量预算（`routing.overload.token_budget_per_instance`）作为绑定约束时，M2 侧**继续报 `ReasonConcurrency`**；精确原因由访问日志 `queue_capacity_admission_reason` 表达（见 `api.md`）。该折衷登记为**已知口径折衷**，M2 一行未改。② **R8：短档 aging 不得把长档饿死**——放行顺序改为 **① 长档保底（`longCredit ≥ 1`）→ ② 老化 → ③ 事件定向 → ④ 短优先/长兜底**。**动机**：老化对长档是透支（归零 `longCredit`）、对短档无额度代价，而事件定向又排在保底之前，两个偏置叠加会让"一批已老化的短请求"把长请求无限期推后（实测：份额 0.5、5 个已老化短请求 + 1 个新鲜长请求，旧顺序把长请求推到**第 6 位**）。**长档老化的既有语义一字未改**（额度 < 1 时老化仍越过保底——那本来就是它唯一有意义的路径）。新增 `TestShortAgingDoesNotStarveLongCredit`（含上级要求的反证：关掉短档 aging 后长档位置与整条顺序必须**完全相同**），禁止事项 55。③ **确认 3：`MinKneeStreamFloor` 不可配置**——在契约正文里写明"配置里没有这个键、M0 也不应新增"，新增 `TestKneeFloorSurvivesConfiguredOneStream`（断言里写**字面量 2**，避免引用常量导致"把常量改成 1"也一起通过），禁止事项 56；同时把 **"M0 落地前仍可经信号层注入启用 knee"** 这条入口写进契约（两条启用入口的对照表）。④ **确认 1：锁外发布的理由写进禁止事项 50**（`s.mu → q.mu → s.mu` 自锁死），并声明"后续任何流动释放顺序前必须先读这条"。⑤ **确认 2：`Pick` 调用次数上界成为正式判据**，并给出三个可机器读取的面（访问日志字段 / 运行时 `QueueStats` / 测试日志里带 `M7-QUEUE-BOUND:` 前缀的单行记录）。**勘误**：该测试日志行**只在 `go test -v`（或该用例失败）时可见**——`go test` 对通过的包只打印一行 `ok`；验收命令已固定写成 `go test -count=1 -v -run TestQueueBoundCriterionIsMachineReadable ./internal/routing/ \| grep '^M7-QUEUE-BOUND:'`。逐请求的正式面是访问日志字段，不受 `-v` 影响。 |
| 2026-09-27 | **第 5 步「分离式准入」+ 第 6 步「一次入队 + 容量释放精准唤醒」**。**第 5 步**：新增 `internal/routing/knee.go`（已登记进「允许读写」表）。① 新增 `KneeConfig`（挂在 `AdmissionConfig` 之下，`DefaultKneeConfig()`：`Enabled` **默认 false** / `DefaultStreams` 4 / `MinStreams` 2 / `MinSamples` 5 / `RequestFactor` 2 / `TokensPerStream` 2048）与包内常量 `MinKneeStreamFloor = 2`（**硬地板，不可配置**）。② 新增读取口 `KneeSource`（`KneeConcurrency(model, instanceID) (knee, samples, ok)`，由 m7-signals / M4 实现）+ `Scheduler.SetKneeSource`；`NewScheduler` 对 `reg` 做**类型断言自动接管**，信号层合并后 M12 一行都不用改。M7 **不自己估计** knee。③ 新增 `kneeEnabled` / `kneeStreamLimit` / `effectiveKneeStreamLimit` / `kneeBudgetFor` / `kneeFloorOf` 与只读口 `KneeSnapshot` / `KneeStreamLimits` / `KneeLimitsDescription` / `EffectiveAdmissionBudgetFor`。④ **样本不足 ⇒ 回退配置下界且 >= 2**（绝不停在 1）；`normalizeKneeConfig` 把低于地板的 `default_streams` / `min_streams` 收敛回 2；`effectiveKneeStreamLimit` 再兜底一次。⑤ **三项预算分离推导**（只在配置那一项为 0 时派生）：请求数 = `knee × request_factor`、Token 工作量 = `knee × tokens_per_stream`（long/xlong 按预计 decode token 预留）、解码流槽位 = `knee`（夹在配置上限与地板之间，且与 `reserved_decode_slots_long` 的短长分离叠加）。⑥ `controlObserveWithKnee`（新增形参 `kneeHint`，`controlObserve` 原样委托给 `kneeHint=0`，既有调用点与单测**一字未改**）：knee 生效时**地板抬到 max(MinSlots, kneeFloor)** 且 `initial_slots` 的"0 = 取 min_slots"老语义替换为"取校准后的 knee"——直接根治 `0 → min_slots → 1` 这条历史缺陷。⑦ 新增准入拒绝原因枚举（owner: m7-admit）`AdmissionRejectRequestBudget` / `AdmissionRejectTokenBudget` / `AdmissionRejectDecodeSlots` / `AdmissionRejectTokenRate` 与纯函数 `AdmissionRejectReasonOf` / `(*Decision).AdmissionRejectReason` / `(*Decision).AdmissionRejectReasons`：**请求数预算与 Token 预算的拒绝原因可区分、不合并**，且**不改任何既有 `FilterReason` 字符串、不新增任何 M2 标签值**。**第 6 步**：① `Queue` 新增 `Enqueue(ctx, class, dispatch) EnqueueOutcome` —— **只入队一次**，放行与"原子复检 + 选点 + 租约"是同一步；`QueueGrant` / `EnqueueOutcome`（含 `RedispatchAttempts` / `Reentries∈{0,1}` / `CapacityReason` / `CapacityAdmissionReason`）。② 新增 `CapacityRelease` 事件与 `Queue.PublishRelease` / `Scheduler.NotifyCapacityRelease`；`Lease` 新增 `lane` 字段（`newLeaseForClass`），`releaseReservation(instanceID, tokens, lane)` 在**计数减完之后、出锁之后**发布事件（顺序是共享契约 §6；出锁还有避免 `s.mu → q.mu → s.mu` 自锁死的必要理由）。③ **按 `(instance, lane)` 合并唤醒**；`QueryLane` 新增 `LaneUnspecified`（`String()` 返回 `unspecified`，`LaneOf` 永不产生它）；`QueueStats.ReleaseWakeups`（键 `<lane>|<coalesced>`）是 `routecache_capacity_release_wakeups_total{lane,coalesced}` 的数据源。④ **只唤醒对应 lane/tier** + 目标档为空时**回退**（work-conserving），以 `TargetedGrants` / `FallbackGrants` 分开计量。⑤ 复检次数上限 `routing.queue.max_redispatch_attempts`（默认 3）：`Pick` 调用次数 <= `1 + 上限`；普通放行（兜底节拍）**跳过刚入队未满一个 `retry_interval_ms` 的等待者**，避免盲试烧额度。⑥ **两档都老化**（`agedLaneLocked`），新增 `ShortAgedGrants`；`QueueStats` 新增 `TimedOut` / `ClientCanceled` / `RedispatchAttempts` / `RedispatchSucceeded` / `RedispatchFailed` / `ReleaseEvents` / `ReleaseCoalesced` / `ReleaseDropped`（`Canceled` 语义一字未改）。⑦ `queue.go` 的 `popNext(target, blindGate)` / `step(eventDriven)` / `deliver` / `abandon` / `timeout`：显式 `waiterState` 状态机保证"复检中途调用方离开"时**立刻归还租约**（否则并发名额与 Token 预留泄漏到 TTL）。⑧ **M11 编排**（`internal/api/server.go`）：`awaitRedispatch` 改为**单次 `Enqueue`**，新增访问日志字段 `queue_pick_calls` / `queue_redispatch_attempts` / `queue_capacity_reason` / `queue_capacity_admission_reason`，`queue_reentries` 恒为 0 或 1；新增 `Server.releaseWork`，在 M4 的 `WorkTicket.Finish` 旁调用 `NotifyCapacityRelease`（两处调用点）。⑨ **不新增任何 M0 键以外的开关**：knee 与队列新参数的 M0 清单见 REPORT.md；M2 侧**零改动**（新增指标仅 `routecache_capacity_release_wakeups_total`，由 m11-project 登记并透传 `QueueStats.ReleaseWakeups`）。⑩ **新增单测**：`internal/routing/knee_admission_test.go`（8 条）与 `internal/routing/queue_release_test.go`（8 条，含子用例），覆盖验收 ①~⑥ 与共享契约 §6；三条变异（忽略事件定向 / 永不采信在线 knee / 取消合并唤醒）均被对应用例抓到。 |
| 2026-09-27 | **修复 A4 / A4-前置（`saved_prefill_ms` 单价量纲）/ D2（有效等待上限）/ D1（DRR 推翻预算分层）/ F11（释放顺序）五项**（全部落在 M7 `internal/routing`，M0 新增两键）。<br>① **A4 tie 键改读门控后的亲和度**：`service_curve` 模式的第四层（tie 定序）此前读 `PrefixSavingTokens` 字段，而该字段由**未门控**的 `AffinityRaw × PromptTokens` 折算 ⇒ 四层门控（`AffinityGate` × `affinity_override` 系数 × 热点前缀份额 × 前缀收益闸）只乘进 `AffinityNorm`，因此 `affinity_override.break_ratio`（"打破同前缀堆积"）对选点顺序**零影响**。现在排序键由 `ScoreBreakdown.TieSavingTokens()`（= `AffinityNorm × PromptTokens`）**现算**，两个赋值点（`Pick` / `Explain`）都改填门控值。**这是一次行为变更**：`AffinityGate` 在 `affinity_override.enabled=false` 时**也照常相乘**，因此即便从未开启覆盖层，本模式的 tie 次序也变了；回退口是 `ServiceCurveConfig.TieSavingUsesRawAffinity`（零值 = 新口径；置真则在排序点当场用 `AffinityRaw` 现算，逐位恢复改动前的排序）。**验收判据是"同前缀落点分布确实改变"，不是 `?explain=` 的 `affinity_effective` 变了**（后者在修复前就已经是 0）。<br>② **单价分母塌缩**：`prefix_saving_ms = 命中 token × 单价`，而 `prefixBenefitOf` 的单价此前取 M4 的 `EWMAPrefillMSPerToken`（TTFT / **全量** prompt token，含命中部分）⇒ 在 ~99.9% 命中的负载上被摊薄一个数量级。现在单价只从**通过 `TimingPolicy` 判定的边际样本**取：逐请求 `prompt_n ≥ 下限`（`ObservePrefixHit`）→ M12 注入的聚合边际单价（要求有样本）→ **拒绝读数**（`Valid=false` ⇒ 不得据此撤销打破）。实测拒绝依据：同机同模型 `prompt_n=1137` 单价 0.5187 ms/token、`prompt_n=1` 单价 22.956 ms/token，**相差 44 倍**（`1139 × 22.956 = 26,147 ms` vs 诚实 ≈ 590 ms）。<br>③ **D2 有效等待上限**：`QueueConfig.MaxRedispatchAttempts` 的未配置语义由"常数 3"改为 `max(ceil(max_wait_ms / retry_interval_ms) + 1, 3)`（`derivedRedispatchAttempts`）。修复前 `max_wait_ms=4000` 下请求在 **51–102 ms** 就被 503（复检额度 3 × 节拍 50 ms），配置承诺的窗口形同虚设。显式写下的值原样生效 ⇒ 写 3 即逐位恢复旧行为。<br>④ **D1 fair-share 归位到 tier-3**：`service_curve` 模式下**不再**执行选点后的 `fairShareChoose` 改写（此前可把首选改派给双预算**都违约**的实例：实测 42 次里 21 次落到 `both_over_budget`，`cost` 1.42 vs 0.72）。DRR 仍然作为第四层的一个平局键（赤字降序），只是结构上不可能跨层推翻预算分层；其余三种策略（加权成本 / 容量感知 / 预计完成时间）语义**一字未改**。<br>⑤ **F11 释放顺序**：新增 `Scheduler.FinishWork`，把"减少计数"与"发布释放事件"合成**同一次调用**；`Queue.PublishRelease` 收回包内（`publishRelease`），M7 之外的模块无法独立发布。"先释放后唤醒"不再由注释保证，而由 `m7_fix_verification_test.go` 的 `TestF11ReleaseNeverPublishesBeforeDecrement`（源码扫描 + 行为探针）机器判定。<br>**M0 新增两键**：`routing.queue.max_redispatch_attempts`、`routing.timing.min_prompt_tokens_for_unit_rate`（见 `docs/interfaces/config.md`）。<br>**未越界**：`internal/api` 与 `config/*.yaml` 未改动（另有写入者持有）。<br>**需求登记（需别的模块落地）**：Ⅰ M11 把 `s.releaseWork` 里的 `if work != nil { work.Finish() }` + `s.sched.NotifyCapacityRelease(endpointID, class)` 两处换成**一行** `s.sched.FinishWork(work, endpointID, class)`（否则 F11 的原子性在编排层仍不成立）；Ⅱ M11 在流式收尾解析 `timings` 后调用 `Scheduler.ObservePrefixHit(instanceID, ParsePerRequestTimings(body))`（否则单价来源为空 ⇒ 收益闸恒不软化 ⇒ 打破照常生效，但 `prefix_saving_ms` 诊断面为空）；Ⅲ M12 把 `routing.queue.max_redispatch_attempts` 接进 `qc.MaxRedispatchAttempts`、把 `routing.timing.min_prompt_tokens_for_unit_rate` 接进 `routing.Config.Timing`（当前 M0 只解析 + 校验，未装配）；Ⅳ `ServiceCurveConfig.TieSavingUsesRawAffinity` 尚无 M0 键（跨模块，本模块不自行添加）。 |
| 2026-09-27 | **尾保护「可退出」彻底修订（四条退出路径 + 同口径信号 + 样本/陈旧闸 + 占比判据）+ 新增「前缀缓存 × 负载」联合决策（第 8 项）**。① **退出路径由 2 条扩到 4 条**（见「尾延迟保护」一节）：① 比值恢复（原有，只在**同口径**时才有意义）；② **零负载 / 队列为空 ⇒ 立即恢复**（不受 `hold_ms` 约束——没有积压可排空时保护态没有对象，而代价是真实的）；③ **恢复条件已被证明不可达**（保护期内比值下界连续 `guardStallWindows(=3)` 个有效窗口未刷新且仍高于恢复阈值 ⇒ 继续等待**不可能**产生正面证据）；④ 绝对上界 `hold_ms × 6` 兜底。③ 是本修订的核心：它把"吸收态"从"等满 60 秒"缩短到"证明它没用"，并且**在信号完全缺失时也生效**（旧实现要求 `Valid` 为真才走得到退出分支 ⇒ 信号饥饿 + 保护态是第二个吸收态）。② **分子与分母必须同口径**：新增 `PureTPOTSource` 注入点消费 B15 §1 的 `DecodeObservation` 只读投影（`tpot_pure_ms = decode_ms / max(completion_tokens-1,1)`，**M7 一次都不做这个除法**）；不可用时退回块口径窗口并置 `CrossUnit=true`（有标记的降级路径）。明确**禁止**用 `Signals.InstantTPOTTokenMS` 顶替（它是 M4 的第二处折算点）。③ **可达性判据**：新增纯函数 `RecoveryRatioReachable(tg, floorMS, baselineMS)`（`floor/baseline + 0.02 < recovery`），并在运行时跟踪 `guardMinRatio` / `guardStall`，诊断面给出 `recovery_reachable`（"**已经观测到**满足阈值的比值"）。本机四组数：块口径 `0.71608 / 0.76712` 不可达；Token 口径 `0.52186 / 0.42685` 可达。④ **样本与陈旧闸**：有效样本 = 有限且严格为正（NaN/±Inf/≤0 一律剔除——旧实现只判 `raw <= 0`，**整窗 NaN 会被判成"一直稳定"并驱动加性升**）；Token 口径最少 2 个样本（块口径保持 1，刻意的向后兼容）；基线陈旧（复用 `stalenessFull = 20s`）时**不降级**，零时刻按陈旧处理。两条闸都作用在**推进连续恶化计数**这一步上，而不只是拦住最后的赋值。⑤ **占比判据**：新增 `ControlStateView.FloorSamples` / `FloorShare`（槽位处于下界的样本占比）与 `WorsenSamples` / `RatioFloor` / `GuardStall` / `GuardCrossUnit` / `EffectiveRecovery`；`TestSlotsFloorShareStaysBounded` 在构造序列上断言 `GuardEntries ≥ 10`、`GuardExits == GuardEntries`、`FloorShare ≤ 0.25`、最长连续段 ≤ 一个循环（旧实现下占比 ~1.0）。⑥ **退出当次调用不再进入 AIMD**（`guardExitedThisCall` 早退 + `lastAdjustAt` 生效）：修 B12 实测的"19 次有界退出而面末槽位仍是 1"。⑦ **归因枚举**：新增 `guard_state`（`normal`/`tail_guard`/`amp_guard`）与 `transition_reason`（11 个取值，**逐字取自 B15 §5**），**同一次判定里进入优先**（进入与"压到在途水平"同处发生，后者不得覆盖 `enter_worsen_streak`）。⑧ **第 8 项**：新增 `internal/routing/prefix_benefit.go`——按后端自报计数器记录**实际命中** token 增量（重置/回绕不产生负收益、计数器缺失不记 0）、折算 `prefix_saving_ms = 命中 × prefill_ms_per_token`、与既有同口径 `decode_pressure_ms` 求比值，`ratio ≥ 1` 时**撤销**压力判据的降权/打破（收益闸，不新增 `Mode` 取值、**过载档不参与软化**）；热点前缀做**软归属** `factor = clamp01(cap/share)`、`cap = (1/cluster_size) × (1+cumulative_share_margin)`（**复用既有键，不新增 M0 键**），只缩放亲和奖励、不剔除实例；前缀标识经可选接口 `PrefixKeyProvider` 消费（M7 不重算哈希；未实现时整层退化为不生效）。⑨ **诊断面（纯新增字段）**：`/debug/instances` 每个实例新增 `slots` / `slots_floor_share` / `slots_floor_samples` / `guard_state` / `transition_reason` / `sample_count` / `baseline_age_ms` 四元组与 `control` / `prefix_joint` 两个对象；`?explain=` 每个候选新增 `affinity_pressure_penalty`（= 生效惩罚系数，与既有 `affinity_override_factor` 同一个数）/ `prefix_hit_tokens` / `prefix_saving_ms` / `prefix_saving_pressure_ratio` / `prefix_saving_ratio_valid` / `affinity_hot_share_factor` / `affinity_benefit_softened_total`。**既有字段名与含义一个都没改。** ⑩ **不新增任何 M0 配置键**；新增的包内常量（`guardStallWindows`、`guardRecoveryFloorMargin`、`controlMinTokenTailSamples`、`controlMinBlockTailSamples`、`prefixShareDecay`、`prefixShareMinSamples`、`prefixSavingBreakEven`、`DefaultPrefixSpilloverTokens`）都带取值依据。⑪ **向后兼容**：三个控制器与联合层默认全关；关闭时 `Enabled=false`、槽位与生效预算恒等于配置值、`ControlSnapshot()` / `PrefixControlSnapshot()` 均为空、亲和有效值**浮点位相等**（`math.Float64bits`）。⑫ **新增单测** `internal/routing/control_exit_test.go`（11 条）与 `internal/routing/prefix_benefit_test.go`（10 条）；**修改既有单测 6 处**并在用例内逐条写明原因（详见下条）。 |
| 2026-09-27 | **⚠️ 契约修订：保护态的"最短保持"语义收窄为"有负载时的最短保持"**。零负载 / 队列为空时保护态**立即**释放（`exit_signal_recovered`）。这是上一条 ② 的直接后果，它改变了三条既有单测的**前提**（不是断言）：`TestTailGuardHoldsThenRecoversGradually`、`TestTailGuardEntrySemanticsAndRatioPathUnchanged`、`TestTailGuardBoundedHoldEscapesPinnedFloor` 原先把实例留在**零在途**状态去测保持时间与有界保持——在新语义下进入后的第一次判定就会（正确地）因空闲而退出。修法是**给这些用例加上真实的在途请求**（`OnRequestStart` × 2），并把"进入即压到 `max(inflight, MinSlots)`"的断言值从 `MinSlots` 改为实际在途数——**进入语义一字未改**，改的是用例构造的场景。另有 `TestAdaptiveRespectsCooldown` 把冷却从 60s 收到 1.5s（它把虚拟时钟向前推 2 分钟，而陈旧阈值是墙钟 20s，两者会互相干扰）。**这是行为的真实变化，不是测试适配**：`hold_ms` 的防抖动语义以"有积压可抖"为前提。 |


| 2026-09-27 | **勘误（纯措辞，无行为变化）**：① 上一行那条修订里「后端在零负载下的比值下界」「结构性不可达」的措辞更正为「**本实现上报的 `ratio` 的可达下界**」「**在当前信号口径下**不可达」——因为 `ratio` 的分子是**每输出块**耗时、分母是**每输出 Token** 基线，两者单位口径不同，不是物理比值；② 补记基线值 `11.172 / 18.250` 出自 **b9-B-dc16 面**（并用该面自身 OFF P99 `11.385 / 18.781` 给出"余量仅 0.26 个百分点"）；③ 补记"有界退出"的**两个前提**（尾信号 `Valid`、`max_decode_streams > MinSlots`）与"实例移除再同名加回"这条已知未闭合路径；④ 补记"退出时的 `×1.5` 抬升**不保证**可观测槽位抬升"（同一次调用的 AIMD 乘性降会把它打回原值；B12 实测 19 次退出而面末槽位仍为 1）。**成因**：B12 轮的独立对抗性核验（`_b12_INDEP.md`）逐条复算后指出上述四处的措辞过强或出处不准；代码语义未变。 |
| 2026-09-27 | **尾保护补「有界最长保持」退出路径（修复保护态吸收态）**。退出保护由**两条独立路径**共同支配：① `ratio ≤ recovery_ratio` 且保持时间已到（原有）；② `guardMaxHold(tg) = hold_ms × 6` 已到（新增）。**动机**：保护态落点为 `max(inflight, MinSlots)`，而 `slots` 又是 `inflight` 的上界 ⇒ 配合保护态内"只降不抬"的赋值构成**单向棘轮**；当 `recovery_ratio` 低于本实现上报的 ratio 的可达下界时（本机 Mock：`mock-a 8/11.172 = 0.71608`、`mock-b 14/18.250 = 0.76712`，均 > 默认 0.70），第①条路径**拿不到** ⇒ 保护态成为**吸收态**，生效槽位被永久钉在 `MinSlots`、`capacity:decode_streams` 的生效上限随之变成 1 条/实例、请求被准入门挡下并最终 503。实测（同一面 3 轮复现）可算比值的样本里 `≤0.70` 命中 **0** 行、`min = 0.7496`。**边界**：只改 `control.go`（新增 1 个包内常量 `guardMaxHoldMultiplier`、1 个包内纯函数 `guardMaxHold`、退出条件的 1 个布尔析取）；**不新增/不修改任何配置键与默认值**，不改进入条件、不改"压到在途水平"的落点语义、不改 `MinSlots` 地板、不改 AIMD 控制律、不改放大守卫、不新增指标名或标签值。**新增单测** `internal/routing/control_bounded_hold_test.go`（3 条：吸收态逃离、上界恒正有界、进入语义与"比值恢复"老路径逐字不变）。**性能影响不预设**：该修订只提供活性保证，不承诺任何达标结论。 |
| 2026-09-27 | **尾保护补「有界最长保持」退出路径（修复保护态吸收态）**。退出保护由**两条独立路径**共同支配：① `ratio ≤ recovery_ratio` 且保持时间已到（原有）；② `guardMaxHold(tg) = hold_ms × 6` 已到（新增）。**动机**：保护态落点为 `max(inflight, MinSlots)`，而 `slots` 又是 `inflight` 的上界 ⇒ 配合保护态内"只降不抬"的赋值构成**单向棘轮**；当 `recovery_ratio` 低于后端在零负载下的比值下界时（本机 Mock：`mock-a 8/11.172 = 0.71608`、`mock-b 14/18.250 = 0.76712`，均 > 默认 0.70），第①条路径**在结构上不可达** ⇒ 保护态成为**吸收态**，生效槽位被永久钉在 `MinSlots`、`capacity:decode_streams` 的生效上限随之变成 1 条/实例、请求被准入门挡下并最终 503。实测（同一面 3 轮复现）可算比值的样本里 `≤0.70` 命中 **0** 行、`min = 0.7496`。**边界**：只改 `control.go`（新增 1 个包内常量 `guardMaxHoldMultiplier`、1 个包内纯函数 `guardMaxHold`、退出条件的 1 个布尔析取）；**不新增/不修改任何配置键与默认值**，不改进入条件、不改"压到在途水平"的落点语义、不改 `MinSlots` 地板、不改 AIMD 控制律、不改放大守卫、不新增指标名或标签值。**新增单测** `internal/routing/control_bounded_hold_test.go`（3 条：吸收态逃离、上界恒正有界、进入语义与"比值恢复"老路径逐字不变）。**性能影响不预设**：该修订只提供活性保证，不承诺任何达标结论。 |
| 2026-09-26 | **补记 M3/M8/M10 的接口文档（此前只有实现、契约里没有）+ 新增放大守卫 / 队列 aging / 长请求预留解码槽位 / 瞬时 TPOT 单位修正 / 归因字段 / 热路径修正**。① **文档欠账**：`routing.adaptive`（AIMD）与 `routing.tail_guard` 此前**已落地但契约里完全没有记载**，`routing.capacity` 的 M10 扩展项同样只在代码里；本次逐项补齐（含默认值表、信号口径、"被比较的不是 P99 而是 0.75 分位稳健上界 + EWMA"这条必须与键名一起读的语义）。② **新增放大守卫** `routing.amplification_guard.*`（`enabled` 默认 false / `knee_inflight` 6 / `trigger_ratio` 0.85 / `recovery_ratio` 0.70 / `worsen_windows` 3 / `hold_ms` 10000）：**两个条件同时成立**（在途 > 拐点 **且** 尾延迟连续多窗口高于基线 × trigger_ratio）才把槽位**钉到拐点**（两个方向都钉，受配置硬上限钳制），**不丢弃任何已有请求**；新增 `Scheduler.AmplificationKnee()`（与 M2 的 `instance_inflight_above_knee_ratio` 共用同一个拐点）、`ControlStateView.AmpKnee` 与 AIMD/尾保护/守卫各自的累计计数。③ **M10 扩展项接线**：`CapacityConfig` 的 `BetaP95TPOT` / `GammaQueueWait` / `UncertaintyWeight` / 两个归一化参考此前**只有 M7 有字段、M0 与 M12 完全没有装配 ⇒ 从配置不可达**；本次补上 `routing.capacity.{beta_p95_tpot,p95_tpot_normalize_ms,gamma_queue_wait,queue_wait_normalize_ms,uncertainty_weight}`（全默认 0 = 关闭）并写入契约。④ **新增长请求预留解码槽位** `routing.admission.*.reserved_decode_slots_long`（默认 0）：long/xlong 用满 `max_decode_streams`，short/medium 先让出该数量；`admissionVerdict` 签名新增 `class OutputClass`，`reserveRequest` 新增 `Class` 字段，新增纯函数 `effectiveDecodeStreamLimit`。⑤ **新增队列 aging** `routing.queue.aging_ms`（默认 0 = 不启用）：长队列队首年龄到阈值即越过保底额度放行一次并**把额度归零**；`QueueStats` 新增 `AgedGrants`（与 `LongGranted` 分开计数）。⑥ **瞬时 TPOT 单位修正（M6）**：`Signals` 新增 `InstantTPOTTokenMS` / `InstantTPOTTokenSamples` / `InstantTPOTTokenAt` / `InstantTPOTTokenDerived`（单位=毫秒/输出 Token，由 M4 的 `OnRequestDecodeUnit` 用**流末 usage 的真实块/Token 比值**折算；拿不到 usage 时按 `routing.progress.fallback_tokens_per_chunk` 折算并标记 derived）。`pickInstantTPOT` 优先读新信号、读不到时回退到块口径原值（**既有信号一字未改**）；`EtaSource` 新增 `instant_token` / `instant_token_derived`。⑦ **`Decision` 新增 `Predicted` / `TieBroken`**：记录"评分首选"与实际派发对象的差别，供 M2 的 `predicted_backend_total` 与 `decision_redirect_total` 归因；`ScoreBreakdown` 新增 `AmplificationGuard` / `AmplificationReason`；`Decision` 新增 `AmplificationGuardInstances`。⑧ **热路径**：`tryReserve` 临界区内的 6 处 `fmt.Sprintf` 移出（`reserveFailure` 先判定后格式化，`Detail` 内容逐字不变）；`Pick` 的五个容器改为**惰性分配**（关闭时不分配）；`scoreWith` 的 4 次加锁合并为一次 `scoreConfigSnapshot()`，并**顺带修掉 3 处无锁读 `s.cfg`**（写侧 `SetWeights` 持锁 ⇒ 真实读写并发，而本机 `-race` 不可用）。⑨ **测试缺陷修复**：`TestQueueOffKeepsPickBitIdentical` 与 `TestNewMechanismsOffKeepPickBitIdentical` 比较的两条成本分差**落在 tie 阈值内** ⇒ 走的是加权随机抽签，断言"两次选点一致"在实现上不成立（实测 12/40 概率失败）。改为**固定随机源**（断言强度不变：仍要求选点与成本分逐位一致），未放宽任何判据。⑩ 新增守卫 33~43 条。 |
| 2026-09-26 | **新增三项改造：容量感知评分（改造 1）/ 真正的网关准入（改造 2）/ 按后端 × 输出档位公平调度（改造 3）**。新增三个文件 `internal/routing/capacity.go`、`internal/routing/admission.go`、`internal/routing/fairshare.go`（已登记进本文档「允许读写」表）。① **改造 1（`strategy: capacity_aware`）**：新增策略常量 `StrategyCapacityAware` 与 `CapacityConfig`（`DefaultCapacityConfig()`：queue_weight 1.0 / token_weight 1.0 / target_tokens 2048 / kv_penalty_slope 1.0 / kv_pressure_threshold 0.90 / kv_pressure_exit_threshold 0.80 / throughput_alpha 0.2 / throughput_ttl_ms 10000 / min_throughput 1.0 / **tie_epsilon 0.002**）。评分从加权成本换成 `work / capacity × kv_pressure_penalty`，其中 `work = running + queue_weight×waiting + token_weight×inflight_tokens/target_tokens`、`capacity` 是该实例的实时输出吞吐（`1000/tpot`，来源优先级 新鲜观测 → **上一次有效值** → 集群中位数 → 配置下界）。**「无新样本时保留上一次有效值、不立刻回退集群平均值」是本项的核心要求**，并由 `throughput_ttl_ms` 的保鲜期把回退变成"延迟回退"。KV 压力做成**硬过滤**（`ReasonKVPressure`，进入/恢复阈值成对给出 + 迟滞），无 KV 信号时整条跳过且软惩罚精确等于 1.0。`tie_epsilon` 默认收窄一个数量级。新增 `ScoreBreakdown` 字段 `CapacityWork` / `CapacityWorkRunning` / `CapacityWorkWaiting` / `CapacityWorkTokens` / `CapacityTokensPerSec` / `CapacitySource` / `CapacityStale` / `WaitingRequestsSource` / `KVPressurePenalty` / `KVPressureRatio` / `KVPressureValid`；`Decision.CostUnit` 取值新增 `capacity`；策略标签新增 `lowest_capacity_pressure` / `capacity_tie_break_weighted_random`。② **改造 2（`routing.admission`）**：新增 `AdmissionConfig` / `AdmissionBudget`（`DefaultAdmissionConfig()`：三项预算全 0=不限制、`Enabled` **默认 false**、`fallback` 默认 `off`）与每后端独立的三项预算 `max_waiting_requests`（**queue gate**）/ `max_inflight_tokens` / `max_decode_streams`（**capacity gate**）；新增 `FilterReason` 取值 `ReasonQueueGate`（`实例等待队列已达上限`）与 `ReasonCapacityGate`（`实例准入容量预算已满`）——**两道门的原因与指标必须分开**；两者计入 `allAtCapacity` 的"忙"族（→503 而非 502）。新增 `Rejected.Stage`（`RejectStage`：`filter` / `reserve`，**零值等价于 `filter`**）、`Rejected.Gate` / `Rejected.Dimension` 与 `Rejected.StageOrDefault()`：原子预留的失败必须与硬过滤的剔除在指标上分开。`tryReserve` 的入参由四个位置参数打包成 `reserveRequest`、返回值改为 `reserveOutcome`（六个同类型参数按位置传递时一次笔误就是"用等待队列预算去判解码流"）。全部候选都被两道门挡住时不直接 503：返回 `ErrAllAtCapacity` 交给 M11 的网关等待队列（既有第 6 项），队列满 → 429 / 超时 → 503。新增回退策略 `fallback`（`p2c` / `least_pressure`，**默认 off**），它会**绕过**准入门（允许超预算），只在"仅被准入门挡住"的候选里选（不含不健康/已熔断），并在 `Decision.FallbackBypassedGates` 上打标。新增 `Scheduler.AdmissionConfig()` / `AdmissionSnapshot()`。③ **改造 3（`routing.fair_share`）**：新增 `FairShareConfig`（`DefaultFairShareConfig()`：quantum 1.0、`InstanceWeights` 缺省等分、`Enabled` **默认 false**）与 `{实例 × short/medium/long/xlong}` 的 **8 个 DRR 赤字桶**；**评分决定顺序、DRR 只决定份额**（首选赤字 ≥0 时 DRR 不干预）。赤字只在**真正预留成功**后**只扣减、不补充**（在提交处补一次会让净变化恒为 0、DRR 静默失效）。**权重只能按实例给、不能按档位给**（按实例加权对每个档位缩放同一比值 ⇒ 构成一致成立；按档加权会破坏它），因此刻意不提供按档权重。新增 `Scheduler.FairShareEnabled()` / `FairShareSnapshot()` / `FairShareGranted()` / `FairShareClassComposition()`，`Decision` 新增 `FairShareRedirected` / `FairShareFrom` / `FairShareBucket` / `FairShareDeficit`。④ 新增只读访问器 `Scheduler.CapacityConfig()` / `CapacitySnapshot()` / `CapacitySourceSnapshot()` / `Strategy()`。⑤ **向后兼容**：改造 1 的开关是 `Strategy`（没有 enabled 字段），改造 2 / 3 各有 `Enabled` 且默认 false；三者未启用时对应参数**一次都不读**，选点、成本分、候选集与错误码与改动前**逐位一致**（`TestNewMechanismsOffKeepPickBitIdentical` 断言 `math.Float64bits(cost)` 相等，并在关闭状态下塞入"一旦被读到就必然改变结果"的配置），`TestNewMechanismDefaultsAreOff` 锁定三个默认开关。业务路径的端到端一致性仍由既有 `TestOutputPoolsOffKeepsCostBitIdentical` 一类回归守着。 |
| 2026-09-26 | **统一 tie 路径与主路径的选点准则（缺陷修复）**：`pickRandomAmongTies` 的签名由 `(scored, bestCost, epsilon float64, w Weights)` 改为 `(scored, bestCost, epsilon float64)`，删去**从未被函数体读取**的 `Weights` 形参。原实现的抽签权重只由 `Cost` 决定（`epsilon − (Cost − bestCost) + 1e-9`），但调用点把 `weights` 传了进来，读代码时会以为"ETA 模式下 tie 会退回按档权重/亲和的偏好排序"——`output_pools` 与 `affinity_override` 因此被误判为"只在 tie 上生效"。**行为未变**（该形参此前完全未被使用，选点与成本分逐位一致），改的是"签名与注释不再暗示存在第二套准则"。同步更新本文档「Tie-break」条款与 `internal/routing/tiebreak_test.go` 的 5 处调用。**无接口语义变更**：`Weights` 仍在 `scoreWith` 里参与打分，`output_pools` 的按档权重覆盖与亲和项的作用路径（打分阶段 → `Cost`）一字未动。 |
| 2026-09-25 | **新增「动态覆盖前缀亲和」（第 5 项）与「网关排队与背压」（第 6 项）**。① **第 5 项**：新增 `AffinityOverrideConfig`（`DefaultAffinityOverrideConfig()`：`ReduceRatio` 1.2 / `BreakRatio` 1.5 / `FloorFactor` 0.2 / `BreakOnOverload` true，**`Enabled` 默认 false**）与六个稳定的模式名常量（`off` / `keep` / `reduce` / `break` / `overload` / `no_signal`）。判据是**实例 decode 压力相对集群中位数的倍数**：`decode_pressure = effective_tokens_inflight × TPOT`（TPOT 优先瞬时、回退 EWMA，与 M11 推给 M2 的 `instance_decode_pressure_seconds` 同口径）；集群中位数只统计算得出的实例（`clusterMedianDecodePressure`，与 `freshMedianTTFT` 同理）。规则：ratio ≤ 1.2 保留；1.2~1.5 线性降权到 `FloorFactor`；≥ 1.5 打破（系数 0）；过载门判定过载时直接打破（模式记 `overload`，与按倍数判定的 `break` 分开计数）。**压力或基准算不出来时系数为 1.0（不干预）**——冷启动必然走这条路径。最终生效值 `AffinityNorm = AffinityRaw × AffinityGate × AffinityOverrideFactor`，**三层分开记录**（新增 `ScoreBreakdown.AffinityOverrideFactor` / `AffinityOverrideMode` / `RawDecodePressure` / `DecodePressureValid` / `ClusterMedianDecodePressure` / `DecodePressureRatio`），这样「前缀命中收益」与「TPOT 过载保护」在报告里可分别展示、不会互相抵消。新增 `Scheduler.AffinityOverrideConfig()`。② **第 6 项**：新增 `QueueConfig`（`DefaultQueueConfig()`：容量 256/64、长请求保留份额 0.2、等待上限 2000ms、放行节流 50ms、Token 速率 0=不限，**`Enabled` 默认 false**）、`Queue`（`Wait` / `Depth` / `Stats` / `Close`，以及同文件里的档位类型 `QueryLane` 与 `LaneOf` / `ParseOutputClass`）、三个哨兵错误 `ErrQueueFull`（→429）/ `ErrQueueDisabled` / `ErrQueueClosed`（→503），以及 `Scheduler.Queue()` / `Close()` / `TokenBucketSnapshot()`。放行顺序为"短优先 + 长请求 `LongReservedShare` 最低份额"（额度累加/消耗法），放行之间按 `RetryIntervalMS` 节流。**每实例 Token 速率限制**（按 Token 而非请求数计的惰性补充令牌桶）在 `tryReserve` 里与并发名额、Token 预算**同一个原子步骤**判定，新增 `FilterReason` 取值 `ReasonTokenRate`（`实例 Token 速率已达上限`，既有九个字符串一字未改）并计入 `allAtCapacity` 的"忙"族 → **503 而不是 502**。③ `tryReserve` 的返回值从 `bool` 改为 `(bool, FilterReason, string)`：三种拒绝条件（并发 / 预算 / 速率）在调用方看来都只是"预留失败"，原因必须由本函数给出而不是让调用方猜。④ **429 与 503 的划分**：队列满 → 429（限流，退避可恢复）；排队超时 → 503（过载，后端确实腾不出容量）。⑤ **向后兼容**：两段都默认关闭，关闭时分别有 `TestAffinityOverrideOffKeepsCostBitIdentical` / `TestQueueOffKeepsPickBitIdentical` 断言 `math.Float64bits(cost)` 与 `AffinityNorm` 逐位相等（并故意在关闭状态下塞入"若被读到就一定会改变结果"的配置），另有 `TestAffinityOverrideRules`（keep/reduce/break 三档）、`TestAffinityOverrideBreaksAboveBreakRatioAndSwitchesInstance`（打破后**选点确实切换**）、`TestAffinityOverrideNoSignalKeepsAffinity`、`TestAffinityOverrideThresholdsComeFromConfig`、`TestQueueShortFirstWithLongReservedShare`（放行序列 4 短 → 1 长 → 1 短）、`TestQueueLongGetsShareEvenUnderShortFlood`、`TestQueueFullReturnsErrQueueFull`、`TestTokenRateLimitsDispatch`、`TestTokenBucketRefills` 等测试守着。⑥ **未改动任何既有 `FilterReason` 字符串、错误码、成本函数形态或既有指标的写入点**；`Explain` 与 `Pick` 使用同一套覆盖口径（否则诊断看到的系数与线上生效的不是同一个数）。 |
| 2026-09-25 | **新增「长短请求分池」**（用户 8 项方案的第 4 项）。① 新增类型 `OutputClass`（`OutputClassShort` / `Medium` / `Long` / `XLong`，`String()` 给 `short`/`medium`/`long`/`xlong`、`StateCode()` 给 0~3）与 `OutputPoolConfig`（`DefaultOutputPoolConfig()`：阈值 128 / 256 / 1024、四档建议权重、`Enabled` **默认 false**）。档位语义左闭右开：`short <128`、`medium 128~255`、`long 256~1023`、`xlong ≥1024`；**档位名与 M14 `-length-mix` 的档位表逐值对齐**（96/192/384/1024 → short/medium/long/xlong），按档统计不需要映射表。② `Config` 新增 `OutputPools`；新增方法 `OutputPoolConfig.Classify`（纯函数，分池关闭时也计算，供日志与指标按档归属）、`WeightsFor` / `EndpointAllowed` / `TokenBudgetFor` / `PoolDescription`。③ **超长档的两条规则**：`XLongEndpoints`（独立实例池，池外实例硬过滤剔除）与 `XLongTokenBudgetPerInstance`（严格 Token 配额，覆盖通用预算）。配额与并发名额一起在 `tryReserve` 里**原子预留**；硬过滤里的读检查只判该档专属配额（通用预算不在那里判，两处都判会让口径分叉）。④ **`FilterReason` 新增 `ReasonOutputPoolExcluded` / `ReasonXLongQuota`**（既有五个字符串一字未改）；两者计入 `allAtCapacity` 的"忙"族 → **503 而不是 502**（把池约束算成"坏"会把正常背压报成网关故障）。⑤ 硬过滤顺序固定为「基础硬过滤 → 分池 → 过载门」；分池**不重复实现**过载门的"拥塞态只接短请求"，也不判断"实例忙不忙"——两处各写一遍必然分叉。⑥ 每档权重里保留 `prefix_affinity`，亲和继续生效；池约束是硬过滤、发生在亲和打分之前，因此不会被亲和破坏。⑦ `ScoreBreakdown` 新增 `OutputClass`；`Decision` 新增 `OutputClass` 与 `OutputPoolBudget`；`Explain` 与 `Pick` 使用同一套按档权重（否则诊断看到的成本分与真正决定选点的成本分不是同一个数）。⑧ **向后兼容**：`Enabled` 为 false 时权重取 `Config.Weights` 原值、候选集合不变、Token 预算不变，选点与成本分**逐位一致**；`TestOutputPoolsOffKeepsCostBitIdentical` 断言 `math.Float64bits(cost)` 相等（并在关闭状态下故意塞入"若被读到就一定会改变结果"的池与配额），`TestOutputPoolsOffIgnoresConfiguredPoolAndQuota` 从行为层再断言一次；另有 `TestOutputClassBoundaries`、`TestOutputPoolsPickDifferentInstancesByClass`（同一集群下 96 Token 选 TTFT 优的实例、1024 Token 选 TPOT 优的实例）、`TestOutputPoolsXLongPoolRestrictsCandidates`、`TestOutputPoolsXLongQuotaIsAtomic`、`TestOutputPoolsXLongQuotaReportsBusyNotBroken`、`TestOutputPoolsCoexistWithOverloadGate` 守着。 |
| 2026-09-25 | **调度对象从「实例当前分数」升级为「剩余 Token 工作量与预计完成时间」**（本轮三项改动）。① `Config` 新增 `Strategy` / `DecodeCapacity` / `DefaultOutputTokens` / `MaxTokensScanBytes` / `Overload`；新增类型 `OverloadState`（`OverloadNormal` / `OverloadCongested` / `OverloadOverloaded`，`StateCode()` 给 0/1/2）与 `OverloadConfig`（`DefaultOverloadConfig()`：预算 16384、进入/恢复 0.80/0.60、拥塞 0.50/0.35、拥塞态最长输出 256、decode 队列阈值 16、TPOT 中位数倍数 1.5/1.2、连续恶化窗口 3、KV 0.90/0.70、**`Enabled` 默认 false**）。② **新增调度模式 `estimated_completion`**：`ETA = tokens_inflight × EWMA_TPOT / decode_capacity + prompt_tokens × EWMA_prefill + expected_output_tokens × EWMA_TPOT`；`EWMA_TPOT` 回退顺序新增最高优先的 `instant` 档；`decode_capacity` 取「配置基准」与「后端吞吐校准值 `BackendDecodeTokensPS × TPOT / 1000`」的**较大者**；`EWMA_prefill` 来自 `Instance.OnPrefillSample`（TTFT / prompt_tokens），回退集群中位数。**信号缺失一律不用 0 顶替**：无法计算的实例用可算候选的中位数回填（`EtaImputed`），一个都算不出时**退回加权成本评分**。③ **新增三级过载门**：进入/恢复阈值成对给出（过载 0.80/0.60、拥塞 0.50/0.35），状态机只能逐级降级（`overloaded` 必须先到 `congested`）；缺失的后端信号**跳过判定**；Token 预算与并发名额一起在 `tryReserve` 里**原子预留**。④ `FilterReason` 新增 `ReasonCongested` / `ReasonOverloaded`（**既有五个字符串一字未改**），`allAtCapacity` 扩展为把两者同样视为"忙"（→ 503 而不是 502）。⑤ `Lease` 同时持有并发与 Token 两份预留，新增 `Lease.RequiredTokens()`；`Decision` 新增 `PromptTokens` / `ExpectedOutputTokens` / `RequiredTokens` / `CostUnit`；`ScoreBreakdown` 新增 `EffectiveTokensInflight` / `RawTokensInflight` / `EtaMS` / `EtaQueueMS` / `EtaPrefillMS` / `EtaDecodeMS` / `EtaSource` / `EtaImputed` / `DecodeCapacity` / `InstantTPOTMS` / `InstantTPOTValid` / `OverloadState` / `TokenRatio` / `TPOTWorsenStreak` / `PromptTokens` / `ExpectedOutputTokens` / `CostUnit`；新增方法 `ReservedTokens` / `OverloadSnapshot` / `OverloadTransitionCount`。⑥ **`Decision.Cost` 的单位随策略而变**（`cost` / `ms`），由 `CostUnit` 携带。**向后兼容**：`Strategy` 为空串时归一化为 `weighted_cost`、`Overload.Enabled` 默认 false，此时选点与成本分**逐位一致**（`TestNewSignalsDoNotAffectPickWhenStrategyOff` 断言 `math.Float64bits` 相等，`TestOverloadGateOffKeepsInstanceSelectable` 断言过载信号存在也不会剔除）；**容量判断口径未变**（`requiredTokens` 仍是输入 + 安全余量，预计输出只用于 Token 工作量而不是容量硬过滤）。 |
| 2026-09-25 | **新增 decode 负载成本项（TPOT 感知路由）**：`Weights` 新增 `TPOT` / `DecodeQueue` / `DecodeTokens` / `LongRequest`（默认全 0 = 关闭，`Sum()` 计入）；`Config` 新增 `TPOTNormalizeMS`（默认 50）/ `DecodeQueueNormalize`（16）/ `DecodeTokensNormalize`（2048）；`ScoreBreakdown` 新增四个 `*Norm`、四个 `*Valid`、四个 `Raw*` 与 `TPOTSource`；`Contribution` 新增 `ewma_tpot` / `decode_queue` / `decode_tokens` / `long_request` 四个键。冻结语义：信号缺失一律取 0.5（不确定）且 `*Valid=false`，**绝不当 0**；TPOT 来源按 `ewma → backend → cluster → none` 四级回退；TPOT 样本陈旧（超过 `stalenessFull`）时线性回退到集群中位数（依据 M4 的 `LastDecodeSampleAt`，与 TTFT 分开）。**向后兼容由测试保证**：四项权重为 0 时贡献精确为 0、`Sum()` 仍为 1.0，成本分与选点与改动前逐位一致。 |
| 2026-09-22 | 修复 D9：M0、M12 的 `cumulative_share_margin` 注释与本模块默认值统一为 0（关闭）。 |
| 2026-09-20 | 首次编写。冻结契约：两阶段调度（硬过滤 → 成本评分）；`DefaultWeights()` 前五项和为 1.0、`PrefixAffinity` 为减号奖励项；`DefaultConfig()` 的 11 项默认值（含 `CumulativeShareMargin = 0`、`ContextHardRatio = 0.90`、`ExplorationBonus = 0.02`）；`ErrNoEndpoint`（502）与 `ErrAllAtCapacity`（503/429）语义分离；`Lease` 必须配对释放且 `Commit`/`Cancel` 幂等、`Commit` 后 `Cancel` 不减计数；`Pick` 只读（除 `TryHalfOpen` 与预留）；`Decision.Candidates`/`Rejected` 不得删除；五个 `FilterReason` 字符串值为 M2 标签口径；`AffinityProvider` 返回值 0~1 且必须经负载门控缩放；`round_robin` 为不读信号的对照基线。 |

- 2026-11-29 SLO 名额检查与请求类别使用同一份热更新快照。`ppu32k` 使用严格余量。显式补位模式识别 Gold 到达突发，保护延续到该突发的在途租约结束及配置的间隔窗口。
