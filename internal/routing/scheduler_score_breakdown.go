// 模块边界声明
// 职责 候选打分和诊断字段。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"math"
	"sort"

	"maas-smart-gateway/internal/registry"
)

// ScoreBreakdown 是一次打分的完整明细，用于决策日志与消融实验。
type ScoreBreakdown struct {
	endpointWeight int
	softPD         softPDScore
	InstanceID     string
	Capacity       *registry.CapacityObservation `json:"capacity_observation,omitempty"`
	// BackendIdentityGeneration is assigned by M4 and changes when a backend
	// endpoint, backend model/revision, or registration incarnation changes.
	// M7 uses it to keep completed-request residuals isolated across reloads.
	BackendIdentityGeneration uint64                  `json:"backend_identity_generation,omitempty"`
	DecisionInputs            []DecisionInputEvidence `json:"decision_inputs,omitempty"`

	// 各归一化后的因子取值（0~1，亲和度为 0~1 的奖励）
	GPUNorm         float64
	ConcurrencyNorm float64
	// ConcurrencyScale is the shared denominator used for ConcurrencyNorm.
	ConcurrencyScale     float64 `json:"concurrency_scale"`
	TTFTNorm             float64
	QueueNorm            float64
	ContextNorm          float64
	AffinityNorm         float64
	PrefillInflight      int64 `json:"prefill_inflight,omitempty"`
	PrefillTokens        int64 `json:"prefill_pending_tokens,omitempty"`
	BackendQueueRank     uint8 `json:"backend_queue_rank,omitempty"`
	ContinuationSticky   bool  `json:"continuation_sticky,omitempty"`
	PrefixQueuePreferred bool  `json:"prefix_queue_preferred,omitempty"`
	PrefixQueueFallback  bool  `json:"prefix_queue_fallback,omitempty"`
	prefixObserved       bool

	// ContextRatio 是"请求需要的上下文 / 实例上限"，用于解释 ContextNorm
	// 为什么高：是"容量浪费"（ratio 很小）还是"逼近上限"（ratio 接近 0.9）。
	// 只看 ContextNorm 无法区分这两种完全相反的成因。
	ContextRatio float64

	// ---- decode 负载因子 ----
	//
	// 四个 Norm 都是 0~1 的正向成本。它们的 **Valid 位**与数值同样重要：
	// Valid 为 false 表示该信号缺失，Norm 取 0.5（"不确定"）而不是 0。
	// 取 0 会把一个我们根本不了解的实例判成"decode 最空闲"，
	// 从而把流量灌进去——这正是本仓库反复强调的"未知 ≠ 0"。
	TPOTNorm         float64
	DecodeQueueNorm  float64
	DecodeTokensNorm float64
	LongRequestNorm  float64

	// 原始值，便于人工核对"这个归一化值是怎么来的"。
	RawTPOTMS         float64
	RawDecodeQueue    int64
	RawDecodingTokens int64
	RawLongRequest    float64

	TPOTValid         bool
	DecodeQueueValid  bool
	DecodeTokensValid bool
	LongRequestValid  bool

	// TPOTSource 说明本次 TPOT 取值来自哪条链路：
	// "instant_token"（新鲜且非折算的输出单位信号）/ "ewma"（网关请求路径）/
	// "backend"（后端指标）/ "cluster"（集群中位数）/ "none"。
	// 分开暴露的理由与前缀门控一致：只看一个数字无法判断
	// "TPOT 项为什么没起作用"——是没开权重、还是没有信号。
	TPOTSource                   string
	TPOTTokenFallbackReason      string  `json:"tpot_token_fallback_reason,omitempty"`
	TPOTSignalAgeMS              float64 `json:"tpot_signal_age_ms,omitempty"`
	TPOTSignalValid              bool    `json:"tpot_signal_valid,omitempty"`
	WeightedDecodeBudgetFallback bool    `json:"weighted_decode_budget_fallback,omitempty"`

	// EffectiveInflight 是"真实在途 + 未提交预留"，即硬过滤与并发归一化
	// 实际使用的口径。RawInflight 是注册中心侧的真实在途计数。
	// 两者分开暴露，是为了让"为什么这个实例被判定为繁忙"可直接核对。
	EffectiveInflight int64

	// AffinityRaw 是未经过负载门控的原始亲和度。
	AffinityRaw        float64
	KVEvictionPressure float64 `json:"kv_eviction_pressure,omitempty"`
	KVEvictionGate     float64 `json:"kv_eviction_gate,omitempty"`
	// AffinityGate 是负载门控系数（0~1）。两者相乘得到 AffinityNorm。
	//
	// 把这两个值单独暴露出来，是为了让决策日志与消融实验能回答
	// "亲和的收益到底有多少被负载保护吃掉了"——这是调优时最常见的问题。
	AffinityGate float64

	// InstantGate / DispatchGate 是 AffinityGate 的两个分量，最终值取两者最小值。
	//
	//	InstantGate   绝对负载 + 瞬时并发占比门控
	//	DispatchGate  近期派发份额门控
	//
	// 分开暴露的理由：只看最终值无法判断亲和是被"实例太忙"取消的
	// 还是被"份额超了"取消的，而这两者的处置方式完全不同。
	InstantGate  float64
	DispatchGate float64
	// DispatchShare 是该实例近期的派发占比，用于验证倾斜是否真的被察觉。
	DispatchShare float64

	// ---- 动态覆盖前缀亲和（第 5 项方案）----
	//
	// 亲和度有三层缩放，**它们回答的是三个不同的问题，必须分开记录**：
	//
	//	AffinityRaw（前缀原始亲和度）      这个实例缓存了该前缀吗？
	//	AffinityGate（负载门控）           这个实例现在整体忙不忙？
	//	AffinityOverrideFactor（TPOT 保护）这个实例的 decode 压力相对集群高不高？
	//
	//	最终生效值 AffinityNorm = AffinityRaw × AffinityGate × AffinityOverrideFactor
	//
	// 只记录最终值会让两种机制**互相抵消且无法归因**：亲和收益被削掉时，
	// 看不出是"实例整体忙"（该扩容）还是"实例 decode 压力相对偏高"
	// （该削峰或换实例），而两者的处置方式完全不同。把它们分开之后，
	// 报告里可以同时给出"前缀命中收益"与"TPOT 过载保护"两条独立证据。
	//
	// AffinityOverrideFactor 未启用本机制时**精确等于 1.0**。
	AffinityOverrideFactor float64
	// AffinityOverrideMode 是覆盖判定结果，取值见
	// AffinityOverrideOff / Keep / Reduce / Break / Overload / NoSignal。
	AffinityOverrideMode string
	// RawDecodePressure 是本实例的 decode 压力（毫秒）：
	// effective_tokens_inflight × TPOT（优先瞬时值、回退 EWMA）。
	// 与 M11 推给 M2 的 instance_decode_pressure_seconds 同一个量。
	RawDecodePressure float64
	// DecodePressureValid 为 false 表示没有 TPOT 样本、算不出压力。
	// 此时覆盖机制**不做干预**（把未知当成"过载"会无理由地关掉亲和）。
	DecodePressureValid bool
	// ClusterMedianDecodePressure 是本次判定使用的集群中位数（毫秒）。
	ClusterMedianDecodePressure float64
	// DecodePressureRatio 是 RawDecodePressure / ClusterMedianDecodePressure。
	// 中位数为 0 而本实例有压力时取 infRatio（一个明确的"远超基准"值）。
	DecodePressureRatio float64

	// 各因子对最终成本的贡献（含权重），便于解释"主要是什么因素决定的"
	Contribution map[string]float64

	// TTFTStale 表示该实例的 EWMA 因信号陈旧而未被直接采用，
	// 而是向集群中位数回退。详见 applyStalenessDecay。
	TTFTStale bool

	// ExplorationBonus 是本次打分中"探索奖励"实际扣减的成本。
	// 大于 0 说明该实例因长时间未被选中而获得了额外机会。
	ExplorationBonus float64

	// Cost 是最终成本分，越小越优先。
	//
	// ⚠️ 单位随 Strategy 而变：加权成本模式下是归一化后的 0~1 成本分；
	// 预计完成时间模式下是**预计完成时间（毫秒）**。见 Decision.CostUnit。
	Cost float64
	// CostUnit 说明 Cost 的单位："cost"（归一化成本分）/ "ms"（预计完成时间）。
	//
	// 单独暴露的理由：route_cost 直方图与决策日志都直接读 Cost，
	// 一个不带单位的数字在两种策略下无法比较，也无法判断
	// "这轮压测用的是哪种策略"。
	CostUnit string

	// ---- 剩余 Token 工作量与预计完成时间 ----
	//
	// EffectiveTokensInflight 是"实时 Token 工作量 + 未提交的 Token 预留"，
	// 即 Token 预算判断与预计完成时间实际使用的口径；
	// RawTokensInflight 是注册中心侧的实时值。两者分开暴露的理由
	// 与 EffectiveInflight / RawInflight 完全一致：可核对"为什么它被判成积压"。
	EffectiveTokensInflight int64
	RawTokensInflight       int64

	// EtaMS 是预计完成时间（毫秒），仅在预计完成时间模式下有意义。
	EtaMS float64
	// EtaQueueMS / EtaPrefillMS / EtaDecodeMS 是 ETA 的三个分量。
	//
	// 分开暴露的理由与 AffinityRaw / AffinityGate 一样：只看最终值无法判断
	// "这个实例为什么被避开"——是排队太久（Token 积压），还是 prefill 慢
	// （长输入不划算），还是 decode 慢（长输出不划算）。三者的处置方式
	// 完全不同（前者要削峰、中者要换更快的 prefill、后者要换更快的 decode）。
	EtaQueueMS   float64
	EtaPrefillMS float64
	EtaDecodeMS  float64
	// EtaSource 说明 ETA 主信号（TPOT）的来源：
	// "instant"（流式实时观测）/ "ewma" / "backend" / "cluster" / "none"。
	EtaSource string
	// EtaImputed 为 true 表示该实例的 ETA 无法直接计算，
	// 用的是可算候选的集群中位数（"不确定"语义），而不是它自己的观测。
	EtaImputed bool

	// DecodeCapacity 是本次用于排队时间换算的并行度（配置基准或后端校准值）。
	DecodeCapacity float64
	// InstantTPOTMS 是本次采用的瞬时 TPOT（毫秒/输出块）。
	InstantTPOTMS float64
	// InstantTPOTValid 表示该实例本次是否有可用的瞬时 TPOT。
	InstantTPOTValid bool

	// OverloadState 是该实例本次判定出的过载状态（normal / congested / overloaded）。
	// 未启用过载门时为空字符串。
	OverloadState string
	// TokenRatio 是 Token 工作量相对预算的占比（未配置预算时为 0）。
	TokenRatio float64
	// TPOTWorsenStreak 是最近连续恶化窗口数。
	TPOTWorsenStreak int

	// PromptTokens 是本次请求的输入 Token 估算（M6 口径），
	// ExpectedOutputTokens 是预计输出长度（max_tokens 或配置默认值）。
	PromptTokens         int
	ExpectedOutputTokens int

	// OutputClass 是本次请求的输出长度档位（short / medium / long / xlong）。
	//
	// 放在 ScoreBreakdown 上而不是 Decision 上，是为了让**每个候选**都带上
	// 同一个档位：按档统计路由分布时，分母（该档一共判了多少次）与分子
	// （落到某实例多少次）必须来自同一份记录，否则"某档只去了 A"这句话
	// 无法与"该档压根没几次请求"区分开。
	OutputClass string

	// ---- 容量感知评分（capacity_aware）----
	//
	// 这一组字段回答"为什么这个实例的 work/capacity 是这个数"。四个分量
	// **必须分开暴露**：只看最终分数无法区分"它上面活多"（该削峰）、
	// "它消化得慢"（该换实例或换模型）、"它被 KV 压力罚了"（该等它腾出显存）。
	// 三者的处置方式完全不同。
	CapacityWork         float64
	CapacityWorkRunning  float64
	CapacityWorkWaiting  float64
	CapacityWorkTokens   float64
	CapacityTokensPerSec float64
	// CapacitySource 说明本次吞吐取值的来源：
	// "fresh"（本实例新样本）/ "last"（沿用上一次有效值）/
	// "cluster"（集群中位数兜底）/ "min"（配置下界）。
	//
	// 与 TPOTSource 同一理由：只看一个数字无法判断"这一项为什么没起作用"。
	// 特别是 "last"：它表示本次**没有**新样本，而配置刻意选择不回退到
	// 集群平均值——这件事必须在诊断里看得见。
	CapacitySource string
	// CapacityStale 为 true 表示沿用的值已超过保鲜期（ThroughputTTLMS）。
	CapacityStale bool
	// WaitingRequestsSource 说明等待数取自后端自报还是网关侧推算
	// （"backend" / "gateway"）。
	WaitingRequestsSource string
	// KVPressurePenalty 是软惩罚系数（≥1，未启用或无信号时精确等于 1.0）。
	KVPressurePenalty float64
	KVPressureRatio   float64
	KVPressureValid   bool
	// 扩展项读数（权重为 0 时全部为**精确的 0**）。
	P95TPOTMS       float64
	PredictedWaitMS float64
	Uncertainty     float64

	// ---- 动态并发与尾延迟保护 ----
	//
	// 这一组回答"这个实例本次被允许吃多少并发，以及为什么"：
	//
	//	AdaptiveSlots     动态并发控制器当前收敛到的槽位
	//	TailGuard         是否处于尾保护态（不再放行新请求，但不丢弃已有请求）
	//	TailGuardReason   进入保护的原因（规范要求"记录进入原因"）
	//	TailMS            本次读到的尾延迟（近窗口的稳健上界经 EWMA 平滑）
	//	BaselineTPOTMS    本次判定使用的基线（显式配置或该实例的 EWMA）
	//	TailValid         无信号时为 false —— 此时控制器**不调整**，见 controlObserve
	//
	// 只看"槽位是 3"无法判断它是收敛结果还是初值；只看"在保护"无法判断
	// 是尾延迟触发还是配置写死的。
	AdaptiveSlots   int64
	TailGuard       bool
	TailGuardReason string
	TailMS          float64
	BaselineTPOTMS  float64
	TailValid       bool

	// AmplificationGuard 表示该实例本次处于**放大守卫**态，
	// AmplificationReason 是进入原因（"在途 N > 拐点 K 且尾延迟 …"）。
	//
	// 与 TailGuard 分开两个字段而不是合成一个"是否被收紧了"：两者的
	// 触发条件与处置完全不同（前者看尾部形状、后者看是否越过放大拐点），
	// 合成之后报告里"这一轮 mock-a 为什么只跑 6 条"就没有答案。
	AmplificationGuard  bool
	AmplificationReason string

	// Raw 是归一化前的主要原始值，便于人工核对。
	RawTTFTMS    float64
	RawInflight  int64
	RawQueue     int64
	RawGPU       float64
	GPUDataValid bool

	// ---- 服务曲线与双预算 slack（service_curve 策略）----
	//
	// 这一组只在 `strategy: service_curve` 下被填充；其余策略下全部是
	// 零值，因此"OFF 面逐位一致"不受影响（零值不会被任何既有路径读到）。
	//
	// 逐字段的含义（单位都是毫秒，除非另注）：
	//
	//	PredictedTTFTMS      预测首 Token 延迟 = 预计排队 + 纯 prefill + 网关派发开销
	//	PredictedTPOTMS      预测每输出 Token 耗时 = 该实例该档的服务曲线
	//	TTFTBudgetMS         本次生效的 TTFT 预算（0.70 × 按档基线 P99）
	//	TPOTBudgetMS         本次生效的 TPOT 预算（0.80 × 按档纯 TPOT 基线 P99）
	//	TTFTSlackMS          预算 − 预测（**负数即违约**，正数是余量）
	//	TPOTSlackMS          同上，TPOT 目标
	//	MaxSlackRatio        max(预测/预算) 的比值，**就是本策略的排序键**
	//	ViolationReason      见 Violation* 常量；空串表示双预算都满足
	//	SignalConfidence     见 Confidence* 常量（invalid / low / ok）
	//	PrefixSavingTokens   前缀亲和折算出的可省输入 Token（**门控后**，即 tie 次序键）
	//	                     由 `TieSavingTokens()` 现算（缺陷 A4 的修复）。
	//	ProjectedDecodeLoad  投影负载（Token 工作量，含本次请求）
	//	ProjectedDecodeTokens 投影在途输出 Token（含本次预计输出）
	//	ProjectedActiveStreams 投影解码流数（含本次请求）
	//
	// 为什么松弛量要**同时**给预算与预测：只看违约的布尔位无法区分
	// "刚好踩线"与"超出一倍"，而这两者对下一步动作的指示完全不同
	// （前者调参、后者换实例或扩容）。
	PredictedTTFTMS  float64
	PredictedTPOTMS  float64
	TTFTBudgetMS     float64
	TPOTBudgetMS     float64
	TTFTSlackMS      float64
	TPOTSlackMS      float64
	MaxSlackRatio    float64
	ViolationReason  string
	SignalConfidence string
	// PrefixSavingTokens 是 **tie 次序所用的**前缀节省 Token 数（门控后口径），
	// 由 `TieSavingTokens()` 现算后填入（`Pick` 与 `Explain` 两个填充点同口径）。
	//
	// ⚠️ 它**就是**排序键，因此**不得**被赋值成一个未门控的变体：缺陷 A4 的
	// 成因正是"这里由 `AffinityRaw × PromptTokens` 折算，而四层门控只乘进
	// `AffinityNorm`"，于是 `affinity_override.break_ratio` 对 `service_curve`
	// 的选点顺序零影响。要回到历史口径只有一条显式路径，且它在排序点
	// **当场现算**、不经过本字段：`ServiceCurveConfig.TieSavingUsesRawAffinity`。
	PrefixSavingTokens     int64
	ProjectedDecodeLoad    float64
	DecodeLoadComparison   *DecodeLoadComparison
	ProjectedDecodeTokens  int64
	ProjectedActiveStreams float64

	// PredictedQueueWaitMS / PredictedPrefillMS / ServiceAmplification 是
	// 上面三个预测值的分量。分开暴露的理由与 EtaQueueMS/EtaPrefillMS 相同：
	// 只看最终值无法区分"积压太多"、"prefill 慢"还是"已经越过拐点"，
	// 三者的处置方式不同。
	PredictedQueueWaitMS         float64
	PredictedPrefillMS           float64
	ShadowPredictedQueueWaitMS   float64 `json:"shadow_predicted_queue_wait_ms,omitempty"`
	QueuePredictionSource        string  `json:"queue_prediction_source,omitempty"`
	QueueModelConfidence         string  `json:"queue_model_confidence,omitempty"`
	QueueModelKneePressure       float64 `json:"queue_model_knee_pressure,omitempty"`
	QueueModelSlopeMSPerPressure float64 `json:"queue_model_slope_ms_per_pressure,omitempty"`
	QueueModelSamples            int     `json:"queue_model_samples,omitempty"`
	QueueModelValid              bool    `json:"queue_model_valid,omitempty"`
	ServiceAmplification         float64
	KneeConcurrency              float64

	// BudgetSource 说明预算来自哪一档（config / frozen / provisional /
	// candidates / none）。**candidates 表示预算退化成"候选自身的中位数"**：
	// 比值仍然可用，但它回答的不再是"相对达标线"，报告里必须分开说。
	BudgetSource string

	// ServiceCurveSource 是基准 TPOT 的来源（service_cell / fallback_*）。
	ServiceCurveSource string
	// ServiceCellSamples 是该 {实例 × 档位} 窗口内的有效样本数
	// （**服务曲线口径**，由 m7-signals 填）。
	//
	// ⚠️ 它与下面的 `SampleCount`（guard 四元组的样本数）**不是同一个量**：
	// 前者数的是"这一档在这台实例上收过多少条 decode 观测"，后者数的是
	// "尾延迟保护 / 放大守卫的判定窗口里有多少个样本"。合并成一个字段会让
	// 报告里"拐点估计可信吗"与"保护态判定可信吗"变成同一个问题。
	ServiceCellSamples int
	// TPOTCaliber 是本次预测所用的 TPOT 口径。
	//
	// 取值只有两个：`token`（毫秒/输出 Token，与访问日志 `tpot_pure_ms` 同源）
	// 与 `""`（无信号）。**服务曲线的回退链只读纯 Token 口径的 EWMA 链**
	// （`EWMATPOTMS` → `BackendTPOTMS` → 集群中位数），刻意**不读**块口径的
	// `InstantTPOTMS`，也**不读** M4 的第二处折算点 `InstantTPOTTokenMS`：
	// 三者混用会让"这个预测值用的是哪把尺子"无法回答。
	TPOTCaliber string
	// PredictionGuard fields are emitted only while the opt-in shadow is enabled.
	ConservativeTTFTMS              float64 `json:"conservative_ttft_ms,omitempty"`
	TTFTUnderestimateQMS            float64 `json:"ttft_underestimate_q_ms,omitempty"`
	TTFTResidualSamples             int     `json:"ttft_residual_samples,omitempty"`
	TTFTResidualSource              string  `json:"ttft_residual_source,omitempty"`
	TTFTSignalAgeMS                 float64 `json:"ttft_signal_age_ms,omitempty"`
	TTFTSignalValid                 bool    `json:"ttft_signal_valid,omitempty"`
	TTFTStalePenaltyMS              float64 `json:"ttft_stale_penalty_ms,omitempty"`
	TTFTUncertaintyMS               float64 `json:"ttft_uncertainty_ms,omitempty"`
	TTFTNearBest                    bool    `json:"ttft_near_best,omitempty"`
	PredictionGuardCapacityTokensPS float64 `json:"prediction_guard_capacity_tokens_per_second,omitempty"`
	PredictionGuardCapacitySource   string  `json:"prediction_guard_capacity_source,omitempty"`
	PredictionGuardCapacityValid    bool    `json:"prediction_guard_capacity_valid,omitempty"`
	PredictionGuardMode             string  `json:"prediction_guard_mode,omitempty"`
	PredictionGuardReason           string  `json:"prediction_guard_reason,omitempty"`

	// ---- guard 四元组（共享接口冻结表 §5）----
	//
	// **所有权分工**：类型与字段名由 m7-signals 落地（`ScoreBreakdown` 的
	// 新字段归它），**值由 m7-control 填**。`ControlStateView` 上是同一组
	// 字段，两处定义必须一致。
	//
	//	GuardState       ∈ normal / tail_guard / amp_guard（枚举标签）
	//	TransitionReason 最近一次迁移的原因（§5 的 transition_reason 枚举）
	//	SampleCount      guard 判定窗口的样本数
	//	BaselineAgeMS    尾延迟基线的年龄（毫秒）
	GuardState       string
	TransitionReason string
	SampleCount      int
	BaselineAgeMS    float64

	// PrefixBenefitSoftened 表示**本次决策中** prefix 的亲和压力惩罚被
	// 收益闸整笔撤销为 keep（`prefix_saving_ms / decode_pressure_ms ≥ 1`：
	// 省下的 prefill 已经盖过它造成的排队，惩罚失去依据）。
	//
	// 与累计计数 `affinity_benefit_softened_total` 分开：累计量回答"这一轮
	// 撤销了多少次"，逐次布尔量回答"**这一次**的亲和系数为什么是 keep"。
	// 只看累计量无法把某一条决策日志归因到具体原因。值由 m7-control 填
	// （收益闸属于亲和覆盖那一层）。
	PrefixBenefitSoftened bool
}

// TieSavingTokens 返回 **tie 次序**所用的前缀节省 Token 数（**门控后**口径）。
//
//	tie_saving_tokens = AffinityNorm × PromptTokens
//
// **为什么是方法而不是字段**（这是本次修复的核心）：`PrefixSavingTokens`
// 是一个可被任何调用方赋值的字段，历史上它由**未门控**的 `AffinityRaw`
// 折算，而四层亲和门控（负载门控 `AffinityGate`、`affinity_override` 系数、
// 热点前缀份额、前缀收益闸）只乘进了 `AffinityNorm`。于是
// "tie 键" 与 "最终生效的亲和度" 是两个不同的量：`service_curve` 模式下
// 排序键 `MaxSlackRatio` 打平时，选点完全由 tie 键决定，而 tie 键读的是
// 原始亲和度 ⇒ `affinity_override.break_ratio` 名义上要"打破同前缀堆积"，
// 对这一模式的选点顺序却没有任何影响（缺陷 A4）。
//
// 改成**现算**之后，排序方**拿不到**未门控的变体：没有任何存储可以被赋值，
// 键值永远等于 `AffinityNorm` 的同一份缩放。要回退到历史口径只有
// `ServiceCurveConfig.TieSavingUsesRawAffinity` 这一条显式路径。
//
// 非有限值与 ≤0 一律记 0（`AffinityNorm` 归一化后应落在 [0,1]，但
// NaN/Inf 一旦流到这里，`int64()` 转换的结果是平台相关的垃圾值，
// 而"未知"必须退化成"没有奖励"而不是一个大数）。
func (b ScoreBreakdown) TieSavingTokens() int64 {
	if !(b.AffinityNorm > 0) || math.IsInf(b.AffinityNorm, 0) || b.PromptTokens <= 0 {
		return 0
	}
	return int64(math.Round(b.AffinityNorm * float64(b.PromptTokens)))
}

// TopFactors 返回贡献最大的前 n 个因子，用于日志里一句话说明决策依据。
func (b *ScoreBreakdown) TopFactors(n int) []string {
	type kv struct {
		k string
		v float64
	}
	items := make([]kv, 0, len(b.Contribution))
	for k, v := range b.Contribution {
		items = append(items, kv{k, v})
	}
	sort.Slice(items, func(i, j int) bool {
		return math.Abs(items[i].v) > math.Abs(items[j].v)
	})
	if n > len(items) {
		n = len(items)
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, fmt.Sprintf("%s=%.3f", items[i].k, items[i].v))
	}
	return out
}
