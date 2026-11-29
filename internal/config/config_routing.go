// 模块边界声明
// 职责 调度策略、亲和、估算及权重配置契约。
// 接口文档 docs/interfaces/config.md

package config

import (
	"math"
)

// 调度策略名的受控枚举（`routing.strategy`）。//
// 四者都必须保留：`weighted_cost` 是既有的加权成本评分，
// `estimated_completion` 是「预计完成时间最短优先」，
// `capacity_aware` 是「容量感知评分」（work / capacity），
// `service_curve` 是「服务曲线 + 双预算 slack」。
// 删除任何一个都会让历次压测的对照基线不复存在。
const (
	// RoutingStrategyWeightedCost 是两阶段加权成本评分（缺省行为）。
	RoutingStrategyWeightedCost = "weighted_cost"
	// RoutingStrategyFirstToken prioritizes observed first-content latency within admission limits.
	RoutingStrategyFirstToken = "first_token"
	// RoutingStrategyEstimatedCompletion 是预计完成时间最短优先。
	RoutingStrategyEstimatedCompletion = "estimated_completion"
	// RoutingStrategyCapacityAware 是容量感知评分：以
	// `work / capacity × kv_pressure_penalty` 取代加权成本作为选点准则，
	// 并把 KV 压力到临界值的实例硬过滤剔除。
	//
	// 它同时是 `routing.capacity` 那一段的总开关：不选它时那一段的
	// 参数**一次都不会被读到**，因此缺省配置下的路由行为与引入它之前
	// 逐位一致。
	RoutingStrategyCapacityAware = "capacity_aware"
	// RoutingStrategyServiceCurve 是服务曲线 + 双预算 slack：用 M7 在线估计的
	// 服务曲线预测每个候选的 TTFT / TPOT，与**按输出档位**的预算比较，取
	// `max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget)` 最小者
	// （冻结的 §2 选择顺序：先双达标、再最小比值、最后平局）。
	//
	// 它同时是 `routing.service_curve` 那一段的总开关：不选它时那一段的
	// 参数**一次都不会被读到**，因此缺省配置下的路由行为与引入它之前
	// 逐位一致。
	//
	// 取值必须与 M7 的 `routing.StrategyServiceCurve` 逐字相同——M0 是纯数据
	// 模块，按依赖方向不能 import M7，所以这份对应关系由 M12 的一条单测
	// 守住（见 cmd/gateway 的装配单测）。
	RoutingStrategyServiceCurve = "service_curve"
)

// DefaultCapacityKVPressureThresholdForConfig 是 `routing.capacity.kv_pressure_threshold`
// **未配置（nil）**时的生效值，用于按生效值做迟滞校验。
//
// 它必须与 M7 的 `DefaultCapacityKVPressureThreshold` 相同：M0 与 M7 各有一份
// "生效值"的定义，靠这一处显式对齐 + 各自的单测守住（与
// `DefaultOutputPoolShortMaxTokens` 等常量的处理同一约定）。
const DefaultCapacityKVPressureThresholdForConfig = 0.90

// DefaultQueueMaxWaitMSForConfig 是 `routing.queue.max_wait_ms` 的生效默认值
// （毫秒），与 M7 `DefaultQueueMaxWaitMS` 保持一致。
//
// 它只用于**校验时按生效值比较**（例如 `routing.queue.aging_ms` 必须小于
// 等待上限）；M7 仍然从 `Config` 取值，不从本常量取值。
// 与 `DefaultCapacityKVPressureThresholdForConfig` 同一处理：一个未写的键
// 不应当让一条本该被拦下的组合悄悄通过校验。
const DefaultQueueMaxWaitMSForConfig = 2000

// DefaultQueueRetryIntervalMSForConfig 是 `routing.queue.retry_interval_ms` 的
// 生效默认值（毫秒），与 M7 `DefaultQueueRetryIntervalMS` 保持一致。
//
// 与 `DefaultQueueMaxWaitMSForConfig` 同一用途：未写这两个键时
// `max_redispatch_attempts` 的**推导式生效值**仍然要能算出来并参与校验。
const DefaultQueueRetryIntervalMSForConfig = 50

// DefaultQueueMaxRedispatchAttemptsForConfig 是
// `routing.queue.max_redispatch_attempts` 的**下限**（与 M7
// `DefaultQueueMaxRedispatchAttempts` 相同）。
//
// ⚠️ 它**不是**未配置时的生效值：未配置时生效值由
// `ceil(max_wait_ms / retry_interval_ms) + 1` 推导（见
// `EffectiveQueueMaxRedispatchAttempts`），因为一个固定的小额度会让
// "有效等待上限"由**复检次数**而不是 `max_wait_ms` 决定——那正是缺陷 D2。
const DefaultQueueMaxRedispatchAttemptsForConfig = 3

type RoutingAffinityQueueSpill struct {
	StickySecondary  bool    `yaml:"sticky_secondary"`
	MinReusedTokens  int     `yaml:"min_reused_tokens"`
	MaxInflight      int64   `yaml:"max_inflight"`
	MaxWaiting       int64   `yaml:"max_waiting"`
	MaxInflightRatio float64 `yaml:"max_inflight_ratio"`
	MaxWaitingRatio  float64 `yaml:"max_waiting_ratio"`
}

// AffinityQueueRatioSlots converts an optional ratio to the nearest whole slot.
func AffinityQueueRatioSlots(capacity int64, ratio float64) int64 {
	if capacity <= 0 || !(ratio > 0 && ratio <= 1) {
		return 0
	}
	if ratio == 1 {
		return capacity
	}
	return int64(math.Round(float64(capacity) * ratio))
}

// RoutingConfig 是调度器的可调参数。
//
// 全部外置的理由：权重必须能在压测中现场调整以观察效果，
// 若写死在代码里，"调整算法权重"这一演示动作就需要重新编译，无法现场演示。
type RoutingConfig struct {
	DistributedAdmission DistributedAdmissionConfig `yaml:"distributed_admission"`
	DisaggregatedPD      DisaggregatedPDConfig      `yaml:"disaggregated_pd"`
	Cascade              CascadeConfig              `yaml:"cascade"`
	ContextHardRatio     float64                    `yaml:"context_hard_ratio"` // Zero uses the scheduler default.
	KVClusterLimit       float64                    `yaml:"kv_cluster_limit"`
	KVSoftLimit          float64                    `yaml:"kv_soft_limit"`
	KVHardLimit          float64                    `yaml:"kv_hard_limit"`
	KVCapacityTokens     int64                      `yaml:"kv_capacity_tokens"`
	// KVEvictionGamma controls the exponential reduction in affinity from KV churn.
	KVEvictionGamma *float64 `yaml:"kv_eviction_gamma"`

	// PrefillBurstCost adds a weighted_cost penalty for pending inputs in 512-token blocks, at least the pending request count.
	PrefillBurstCost float64    `yaml:"prefill_burst_cost"`
	SoftPD           SoftPDConf `yaml:"soft_pd"`
	// AffinityQueueSoftLimit is the effective concurrency at which upstream queue pressure takes priority.
	AffinityQueueSoftLimit int64                     `yaml:"affinity_queue_soft_limit"`
	AffinityQueueSoftRatio float64                   `yaml:"affinity_queue_soft_ratio"`
	AffinityQueueSpill     RoutingAffinityQueueSpill `yaml:"affinity_queue_spill"`
	// CapacityObserver is passive evidence only; absent/false preserves R0.
	CapacityObserver RoutingCapacityObserverConfig `yaml:"capacity_observer"`
	// Weights 是成本函数各项权重。
	Weights RoutingWeights `yaml:"weights"`
	// EWMAAlpha 是 EWMA 平滑系数，取值 (0,1)，越大越贴近瞬时值。
	EWMAAlpha float64 `yaml:"ewma_alpha"`
	// MaxConcurrencyPerInstance 是单实例并发上限，超过则从候选剔除。
	MaxConcurrencyPerInstance int64 `yaml:"max_concurrency_per_instance"`
	// TTFTNormalizeMS 是 EWMA TTFT 的归一化上界（毫秒）。
	TTFTNormalizeMS float64 `yaml:"ttft_normalize_ms"`
	// QueueNormalize 是队列深度的归一化上界。
	QueueNormalize float64 `yaml:"queue_normalize"`
	// TPOTNormalizeMS 是 EWMA TPOT（每输出 Token 耗时）的归一化上界（毫秒）。
	//
	// 与 TTFTNormalizeMS 同构：超过该值一律记为 1.0。取值必须贴近实际 TPOT
	// 量级，否则 TPOT 项会被压成一个几乎恒定的常数而起不到区分作用。
	TPOTNormalizeMS float64 `yaml:"tpot_normalize_ms"`
	// DecodeQueueNormalize 是 decode 队列深度的归一化上界。
	DecodeQueueNormalize float64 `yaml:"decode_queue_normalize"`
	// DecodeTokensNormalize 是「当前生成 Token 数」的归一化上界。
	DecodeTokensNormalize float64 `yaml:"decode_tokens_normalize"`
	// TieEpsilon 是判定分差极小的阈值，在此区间内用加权随机打散。
	TieEpsilon float64 `yaml:"tie_epsilon"`
	// HysteresisBonus 是给已承载流量节点的迟滞奖励，减少决策抖动。
	HysteresisBonus float64 `yaml:"hysteresis_bonus"`
	// CumulativeShareMargin 是"派发份额门控"的余量，0 表示关闭该门控。
	//
	// 用指针而不是普通 float64：YAML 里没写这一项时指针为 nil，
	// 程序回落到 M7 的默认值（当前为 0，即关闭）；若用普通 float64，未配置与
	// "显式配置为 0（关闭）"无法区分，会导致默认关闭——
	// 这类"配置项看起来生效、实际被零值吃掉"的问题极难排查。
	CumulativeShareMargin *float64 `yaml:"cumulative_share_margin"`
	// LogDecisions 控制是否在访问日志中记录完整决策明细。
	LogDecisions *bool `yaml:"log_decisions"`

	// Strategy 是调度策略名。
	//
	//	""（缺省）/ "weighted_cost"    两阶段加权成本评分（既有行为）
	//	"estimated_completion"         预计完成时间最短优先
	//
	// 缺省值与 "weighted_cost" 等价，因此**不写这一项时路由行为与引入
	// 该开关之前逐位一致**（有回归测试守着）。要启用预计完成时间调度
	// 必须显式配置——"用哪种策略"应该在配置里可见。
	//
	// 非法取值在 Load 阶段被 Validate 拒绝，不会静默回落到默认值：
	// 一个拼错的策略名若被静默忽略，压测结果就无法解释了。
	Strategy string `yaml:"strategy"`

	// Estimate 是「预计完成时间」所需的参数。
	Estimate RoutingEstimateConf `yaml:"estimate"`

	// Overload 是三级过载门（正常 / 拥塞 / 过载）的参数。
	Overload RoutingOverloadConf `yaml:"overload"`

	// OutputPools 是长短请求分池的参数：档位阈值、各档权重覆盖、
	// 超长档的独立实例池与严格 Token 配额。
	OutputPools RoutingOutputPoolConf `yaml:"output_pools"`

	// AffinityOverride 是「动态覆盖前缀亲和」的参数：按实例的 decode 压力
	// 相对集群中位数的倍数，决定保留 / 降低 / 打破亲和奖励。
	AffinityOverride RoutingAffinityOverrideConf `yaml:"affinity_override"`

	// Queue 是网关排队与背压的参数（短/长队列、等待上限、
	// 每实例 Token 速率限制）。
	Queue RoutingQueueConf `yaml:"queue"`

	// Timing 是「前缀收益单价」的可估计性策略（M7 `routing.TimingPolicy`）。
	//
	// 未写本段时 M7 用 `DefaultTimingPolicy()`（下限 16），行为与引入本键
	// 之前不同：修复前 M7 的单价来源是 M4 的 `EWMAPrefillMSPerToken`
	// （TTFT / 全量 prompt token），在几乎全命中的负载上把命中 token 也
	// 计进分母 ⇒ 系统性低估；而 44 倍**高估**的那一条（逐请求
	// `prompt_ms / prompt_n`）此前根本没有调用点。本键与 M7 的单价取值
	// 规则一起把"单价从哪来"收敛成一个可判定的来源，见 `RoutingTimingConf`。
	Timing RoutingTimingConf `yaml:"timing"`

	// Progress 是流式实时进度上报的口径（M11 使用）。
	Progress DecodeProgressConf `yaml:"progress"`

	// Capacity 是「容量感知评分」的参数（`strategy: capacity_aware`）。
	//
	// **本段没有 enabled 开关**：开关就是 `routing.strategy` 本身。
	// 选 weighted_cost 或 estimated_completion 时本段一次都不会被读到。
	Capacity RoutingCapacityConf `yaml:"capacity"`

	// Admission 是「网关准入」的参数：每个后端独立维护等待队列长度、
	// 在途 Token 预算、解码流槽位三项预算，queue gate 与 capacity gate
	// 分开判定、分开计量。
	Admission RoutingAdmissionConf `yaml:"admission"`

	// FairShare 是「按后端 × 输出长度档位公平调度」的参数：用 DRR 在
	// {实例 × short/medium/long/xlong} 的组合之间分配放行机会。
	FairShare RoutingFairShareConf `yaml:"fair_share"`

	// Adaptive 是每后端动态并发控制（AIMD）的参数。
	Adaptive RoutingAdaptiveConf `yaml:"adaptive"`

	// TailGuard 是尾延迟保护的参数。
	TailGuard RoutingTailGuardConf `yaml:"tail_guard"`

	// AmplificationGuard 是**放大守卫**的参数（`routing.amplification_guard`）。
	//
	// 它与 TailGuard 互补而不是重复：
	//
	//	TailGuard          回答"尾延迟有没有相对基线恶化"
	//	AmplificationGuard 回答"我们现在是不是已经站在后端的放大区里"
	//
	// 后者的必要性来自本机 Mock 的实测：`tpotForCurrentLoad()` 在
	// `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大（封顶 4×）。
	// 也就是说**只要并发越过拐点，尾延迟就一定会涨**，此时只看"尾延迟涨了
	// 没有"会把一个必然发生的结果当成异常；而"并发是否越过拐点"是一个
	// 更早、更确定的信号。两个信号同时成立才收紧，可以把误触发压下去。
	//
	// **`Enabled` 缺省 false**。
	AmplificationGuard RoutingAmplificationGuardConf `yaml:"amplification_guard"`

	// ServiceCurve 是「服务曲线 + 双预算 slack」的参数
	// （`strategy: service_curve`）。
	//
	// **本段没有 enabled 开关**：开关就是 `routing.strategy` 本身，与
	// Capacity 段同一条约定。选 weighted_cost / estimated_completion /
	// capacity_aware 时本段一次都不会被读到。
	//
	// 为什么需要它：M7 的服务曲线子系统一直**在生产里测量**（默认
	// `weighted_cost` 下流式收尾照样上报观测，`/debug/instances?explain=`
	// 里的 `service_curve.cells` 是真实数据），但它的**选点**半段
	// （`serviceCurveChoose` / 双预算推导）在此前完全不可达——因为
	// `routing.strategy: service_curve` 会被 Validate 拒绝，而 M7 那些参数
	// 生活在它自己的结构上、没有 YAML 标签，运营方既选不了策略也调不了参数。
	// 本段就是那半段的可达入口。
	ServiceCurve RoutingServiceCurveConf `yaml:"service_curve"`

	// PredictionGuard calibrates TTFT predictions from completed backend requests.
	// This rollout currently supports shadow mode only; it never changes selection.
	PredictionGuard RoutingPredictionGuardConf `yaml:"prediction_guard"`
	DecodeGuard     RoutingDecodeGuardConf     `yaml:"decode_guard"`

	// InputIsolation 把长输入放进有独立保留容量的池。缺省关闭，选点与引入前一致。
	InputIsolation RoutingInputIsolationConf `yaml:"input_isolation"`

	// Pools 把后端切成 TTFT 敏感池与 TPOT 敏感池，各自保留容量。
	//
	// 与 InputIsolation 的区别：后者按**输入长度**分池，本段按**输出长度**
	// 分池——短输出请求的体验由首字决定，长输出请求的体验由逐 token 速度决定，
	// 两者的瓶颈根本不是同一个，因此不能用同一个池。
	//
	// 缺省关闭。
	Pools RoutingPoolsConf `yaml:"pools"`
}

// RoutingCapacityObserverConfig enables fixed-size per-generation counters and
// the existing bounded request scalar log. No score or capacity limit changes.
type RoutingCapacityObserverConfig struct {
	Enabled bool `yaml:"enabled"`
}

// RoutingPredictionGuardConf controls the opt-in conservative TTFT shadow estimate.
type RoutingPredictionGuardConf struct {
	Enabled                 bool    `yaml:"enabled"`
	Mode                    string  `yaml:"mode"`
	WindowSamples           int     `yaml:"window_samples"`
	WindowTTLMS             int     `yaml:"window_ttl_ms"`
	MinSamples              int     `yaml:"min_samples"`
	UnderestimateQuantile   float64 `yaml:"underestimate_quantile"`
	FallbackUnderestimateMS float64 `yaml:"fallback_underestimate_ms"`
	StaleAfterMS            int     `yaml:"stale_after_ms"`
	StalePenaltyMS          float64 `yaml:"stale_penalty_ms"`
	UncertaintyMS           float64 `yaml:"uncertainty_ms"`
	WeightedCostMaxDelta    float64 `yaml:"weighted_cost_max_delta"`
	WeightedTPOTMaxRatio    float64 `yaml:"weighted_tpot_max_ratio"`
	WeightedInflightMax     int64   `yaml:"weighted_inflight_max"`
}

// RoutingOverloadConf 是三级过载门的参数。
//
// 三级状态：
//
//	正常    正常参与路由
//	拥塞    只接短请求（预计输出 ≤ CongestedMaxOutputTokens）
//	过载    暂时不接收新的生成请求
//
// **每一级都成对给出进入阈值与恢复阈值**（迟滞），例如 token 工作量的
// 进入阈值 EnterRatio=0.8、恢复阈值 ExitRatio=0.6：只有回落到 60% 以下
// 才离开过载状态。少了一半会让实例在阈值附近反复切换，
// 表现为流量在实例之间来回抖动、P99 反而变差。
type RoutingOverloadConf struct {
	// Enabled 是总开关。缺省 false：默认不改变既有路由行为。
	Enabled bool `yaml:"enabled"`
	// TokenBudgetPerInstance 是单实例 tokens_inflight 预算（Token 数）。
	// 0 表示未配置，由 M7 的默认值接管。
	TokenBudgetPerInstance int64 `yaml:"token_budget_per_instance"`
	// EnterRatio / ExitRatio 是"过载"级的进入 / 恢复比例（相对预算）。
	EnterRatio float64 `yaml:"enter_ratio"`
	ExitRatio  float64 `yaml:"exit_ratio"`
	// CongestEnterRatio / CongestExitRatio 是"拥塞"级的进入 / 恢复比例。
	CongestEnterRatio float64 `yaml:"congest_enter_ratio"`
	CongestExitRatio  float64 `yaml:"congest_exit_ratio"`
	// CongestedMaxOutputTokens 是拥塞态允许接入的最大预计输出长度。
	CongestedMaxOutputTokens int `yaml:"congested_max_output_tokens"`
	// DecodeQueueThreshold 是 decode 队列深度的过载阈值（后端自报）。
	DecodeQueueThreshold int64 `yaml:"decode_queue_threshold"`
	// TPOTMedianRatio / TPOTMedianExitRatio 是瞬时 TPOT 相对集群中位数的
	// 进入 / 恢复倍数。
	TPOTMedianRatio     float64 `yaml:"tpot_median_ratio"`
	TPOTMedianExitRatio float64 `yaml:"tpot_median_exit_ratio"`
	// TPOTWorsenWindows 是"连续多个窗口 TPOT 恶化"的窗口数。
	TPOTWorsenWindows int `yaml:"tpot_worsen_windows"`
	// KVCacheThreshold / KVCacheExitRatio 是 KV Cache 使用率的进入 / 恢复阈值。
	KVCacheThreshold float64 `yaml:"kv_cache_threshold"`
	KVCacheExitRatio float64 `yaml:"kv_cache_exit_ratio"`
}

// DecodeProgressConf 是流式实时进度上报口径。
//
// 它同时决定两件事：M11 多久更新一次瞬时 TPOT，以及 M4 的瞬时 TPOT
// 用多强的平滑。两者必须一起配置，否则"更新频率很快但平滑很重"
// 这种自相矛盾的组合会让瞬时 TPOT 既不快也不稳。
type DecodeProgressConf struct {
	// ChunkInterval 是每多少个输出增量块更新一次进度（取先到者）。
	ChunkInterval int `yaml:"chunk_interval"`
	// IntervalMS 是进度更新的最长间隔（毫秒）。
	IntervalMS int `yaml:"interval_ms"`
	// InstantAlpha 是瞬时 TPOT 的 EWMA 平滑系数，取值 (0,1)。
	InstantAlpha float64 `yaml:"instant_alpha"`
	// TPOTWindow 是"连续多个窗口 TPOT 恶化"判定所用的观测窗口数。
	TPOTWindow int `yaml:"tpot_window"`

	// FallbackTokensPerChunk 是"输出块 → 输出 Token"的**兜底折算系数**，
	// 只在拿不到流末 usage 时使用。
	//
	// **为什么需要它**：M4 的瞬时 TPOT 是按**输出块**计的，而块大小随档位
	// 变化约 10 倍（`step = len(runes)/completionTokens + 1`），于是同一个
	// 实例的瞬时 TPOT 取决于在跑哪一档请求。单位正确的口径必须用本次请求
	// **真实**的"块/Token"比值来折算——那个比值只有流末 usage 能给。
	// 拿不到 usage 时（非流式、后端不回 usage、输出只有 1 个 Token）
	// 只能用一个常数近似，而**近似值必须被标记为折算值**
	// （见 registry.Signals.InstantTPOTTokenDerived）。
	//
	// 0（默认）= **不做折算**：此时不写单位正确的那一份信号，
	// `estimated_completion` 继续用块口径的瞬时值——即与引入 M6 修正之前一致。
	// 取 1.0 表示"假定一个块就是一个 Token"（本机 Mock 在 short 档近似成立，
	// 但在 xlong 档会低估约 10 倍的块数）。
	FallbackTokensPerChunk float64 `yaml:"fallback_tokens_per_chunk"`
}

// RoutingWeights 对应成本函数 Cost(i) 的各项权重。
//
// TPOT / DecodeQueue / DecodeTokens / LongRequest 是 decode 负载感知新增的
// 四项，**默认全为 0（关闭）**：这样"未配置 decode 感知"的运行行为与新增
// 之前逐位一致（M7 有回归测试守着这条）。要启用 TPOT 感知路由，必须显式
// 在配置里给非 0 值——默认关闭而不是默认开启，是为了让"是否启用"这件事
// 在配置里可见，而不是藏在代码默认值里。
type RoutingWeights struct {
	GPU             float64 `yaml:"gpu"`
	Concurrency     float64 `yaml:"concurrency"`
	EWMATTFT        float64 `yaml:"ewma_ttft"`
	Queue           float64 `yaml:"queue"`
	ContextMismatch float64 `yaml:"context_mismatch"`
	PrefixAffinity  float64 `yaml:"prefix_affinity"`

	// TPOT 是 decode 阶段「每输出 Token 耗时」（EWMA TPOT）的权重。
	TPOT float64 `yaml:"tpot"`
	// DecodeQueue 是「等待 decode 调度的请求数」的权重。
	DecodeQueue float64 `yaml:"decode_queue"`
	// DecodeTokens 是「当前正在生成的 Token 总数」的权重。
	DecodeTokens float64 `yaml:"decode_tokens"`
	// LongRequest 是「长输出请求占比」的权重。
	LongRequest float64 `yaml:"long_request"`
}
