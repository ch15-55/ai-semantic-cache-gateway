// 模块边界声明
// 职责 后端指标、实例信号与采集更新。
// 接口文档 docs/interfaces/registry.md

package registry

import (
	"time"
)

// Optional 表示一个"可能未知"的指标值。
//
// 为什么不用零值兼作未知：0% GPU 与"采不到 GPU"在调度上是相反的结论——
// 前者说"这节点很空，多给它流量"，后者说"我们不知道，别赌"。
// 用一个显式的有效位把两者分开，是"真实指标 → 路由决策"这条链路的前提。
type Optional[T any] struct {
	Value T
	Valid bool
}

// Some 构造一个已知值。
func Some[T any](v T) Optional[T] { return Optional[T]{Value: v, Valid: true} }

// None 构造一个未知值。
func None[T any]() Optional[T] { return Optional[T]{} }

// BackendMetrics 是一次后端指标采集的结果。
//
// 所有字段都是 Optional：任何一种后端的指标集都不完整，
// 例如 llama.cpp 提供了运行数/排队数/吞吐，却**不提供 GPU 利用率**
// （需要 NVML sidecar 补齐）。字段级的有效位让"部分可用"成为一等公民，
// 而不是逼着调用方在"全有"与"全无"之间二选一。
type BackendMetrics struct {
	// GPUUsage 是显存/计算占用率，0~1。
	GPUUsage Optional[float64]
	// Running 是后端自报的正在处理请求数。
	Running Optional[int64]
	// Waiting 是后端自报的排队请求数。
	Waiting Optional[int64]
	// PromptTokensPS 是 prefill 吞吐（tokens/s）。
	PromptTokensPS Optional[float64]
	// DecodeTokensPS 是 decode 吞吐（tokens/s）。
	DecodeTokensPS Optional[float64]
	// PrefixCachedTokens 是累计的"前缀缓存命中 token 数"（计数器语义）。
	PrefixCachedTokens Optional[int64]
	// PrefixCacheQueries 是累计的"前缀缓存查询 token 数"（计数器语义）。
	// 它必须与 PrefixCachedTokens 来自同一引擎、同一标签序列，才能用于
	// 计算真实的前缀缓存命中率。
	PrefixCacheQueries Optional[int64]

	// ---- decode 负载信号（TPOT 感知路由的数据源）----
	//
	// 这一组是"这个实例的 decode 阶段有多忙"的直接观测。它们与上面七个
	// 核心字段的区别在于**可得性**：vLLM 只提供其中一部分，llama.cpp 提供
	// 另一部分，Mock 几乎都不提供。因此必须逐字段带有效位，
	// 让"某个后端不暴露它"成为一等公民而不是错误。

	// DecodeQueue 是后端自报的"等待被调度进 decode 的请求数"。
	//
	// vLLM 取 vllm:num_requests_waiting，llama.cpp 取 llamacpp:requests_deferred。
	// 注意：它与 Waiting（QueueDepth）在常见引擎版本上**同源**，
	// 因此两者同时给非 0 权重等于把同一个物理量计入两次。
	DecodeQueue Optional[int64]
	// DecodingTokens 是后端自报的"当前正在生成的 Token 总数"。
	//
	// 这是唯一一个**当前三种后端都不暴露**的信号（实测：vLLM 只有
	// gpu_cache_usage_perc 这个比例、llama.cpp b11050 没有 KV token 计数）。
	// 保留它是为了让管道与语义先就位：一旦引擎补上该指标，
	// 只需在 adapter 里加一行解析，无需改动 M4/M7/M2。
	DecodingTokens Optional[int64]
	// KVCacheUsage 是 KV Cache 使用率，0~1。
	//
	// vLLM 取 vllm:gpu_cache_usage_perc（该指标在 vLLM 里就是 KV 占用率），
	// llama.cpp 实测不暴露它。
	KVCacheUsage Optional[float64]
	// TPOTSecondsSum / TPOTSampleCount 是**累计**的 decode 耗时与输出 Token 数。
	//
	// 它们两个一起才能表达"每输出 Token 耗时"：单看任一方都没有意义，
	// 且瞬时值抖动极大。M4 在连续两次有效样本间计算
	// Δsum / Δcount 得到区间平均 TPOT（秒/token），再换算成毫秒。
	//
	// 来源：
	//	vLLM      : vllm:time_per_output_token_seconds_sum / _count
	//	llama.cpp : llamacpp:tokens_predicted_seconds_total / tokens_predicted_total
	//	             （累计生成耗时 / 累计生成 Token 数）
	TPOTSecondsSum  Optional[float64]
	TPOTSampleCount Optional[int64]

	// Source 记录这批数据由哪个 adapter 产出，便于诊断"为什么这个实例
	// 永远没有 GPU 信号"这类问题。
	Source string
}

// BackendMetricsFieldCount 是 BackendMetrics 中参与"有效率"统计的核心字段数。
//
// **刻意不统计 decode 负载字段**：验收标准"预热后真实后端指标有效率 > 99%"
// 用的是这个口径，把"引擎不暴露 decode 信号"计进去会让该口径整体失真，
// 把一个引擎能力问题伪装成采集器缺陷。decode 字段的有效率单独由
// ValidDecodeFields 统计，需要时单列。
const BackendMetricsFieldCount = 7

// BackendMetricsDecodeFieldCount 是 decode 负载字段的数量。
const BackendMetricsDecodeFieldCount = 5

// ValidFields 返回（有效字段数, 总字段数）。
//
// 存在的意义是让"指标有效率 > 99%"这条验收标准可以被直接计算，
// 而不是靠人工判断。
func (m BackendMetrics) ValidFields() (valid, total int) {
	total = BackendMetricsFieldCount
	for _, ok := range []bool{
		m.GPUUsage.Valid,
		m.Running.Valid,
		m.Waiting.Valid,
		m.PromptTokensPS.Valid,
		m.DecodeTokensPS.Valid,
		m.PrefixCachedTokens.Valid,
		m.PrefixCacheQueries.Valid,
	} {
		if ok {
			valid++
		}
	}
	return valid, total
}

// ValidDecodeFields 返回（有效的 decode 负载字段数, 总数）。
//
// 单独统计的理由见 BackendMetricsFieldCount。某些字段恒为无效是**预期**的
// （DecodingTokens 在当前三种后端上都不存在），应当在报告里单列，
// 而不是当成采集器缺陷去"修"。
func (m BackendMetrics) ValidDecodeFields() (valid, total int) {
	total = BackendMetricsDecodeFieldCount
	for _, ok := range []bool{
		m.DecodeQueue.Valid,
		m.DecodingTokens.Valid,
		m.KVCacheUsage.Valid,
		m.TPOTSecondsSum.Valid,
		m.TPOTSampleCount.Valid,
	} {
		if ok {
			valid++
		}
	}
	return valid, total
}

// Signals 是一个实例的实时负载信号。
//
// 每一项都记录"是否有效"，而不是用 0 兼作"未知"。
// 这个区分至关重要：显存水位真实为 0 与"采集不到"是两件完全不同的事，
// 前者说明节点空闲应该多派流量，后者说明这个信号不可信、必须降低其权重。
type Signals struct {
	// GPUUsage 是显存/计算占用率，取值 0~1。来源：DCGM/exporter 或 sidecar。
	GPUUsage float64
	GPUValid bool

	// Concurrency 是网关侧统计的当前在途请求数（权威值，始终有效）。
	Concurrency int64

	// BackendRunning 是后端自报的正在处理请求数。来源：vLLM 的
	// vllm:num_requests_running。用于与网关计数交叉校验。
	BackendRunning    int64
	BackendRunningVal bool

	// QueueDepth 是后端排队请求数。来源：vllm:num_requests_waiting。
	QueueDepth    int64
	QueueDepthVal bool

	// BackendPromptTokensPS / BackendDecodeTokensPS 是后端自报的吞吐
	// （prompt tokens/s 与 decode tokens/s）。
	//
	// 它们的用途不是展示，而是**校准**：调度器要预测"这个请求在这个实例上
	// 大概等多久"，就必须知道该实例实际的 prefill 与 decode 速率，
	// 而不是拿一个全局常量去猜。
	BackendPromptTokensPS    float64
	BackendPromptTokensPSVal bool
	BackendDecodeTokensPS    float64
	BackendDecodeTokensPSVal bool

	// BackendPrefixCachedTokens 是后端自报的"前缀缓存命中的 token 累计数"。
	//
	// 这是前缀亲和唯一**可验证**的反馈信号：网关此前只能推测
	// "这个实例大概还记得这个前缀"，而 KV 可能早已被显存淘汰。
	// llama.cpp 的 llamacpp:prompt_tokens_cached_total 给出了真实值，
	// 用它可以把"推测"校准成"事实"。
	BackendPrefixCachedTokens    int64
	BackendPrefixCachedTokensVal bool
	// BackendPrefixCacheQueries 是与命中 token 同源的前缀查询 token 累计数。
	BackendPrefixCacheQueries    int64
	BackendPrefixCacheQueriesVal bool
	// BackendPrefixCacheHitRate 是两次有效、未重置的同源计数器差值之比，
	// 值域为 0~1。首次采样、查询增量为 0 或引擎计数器重置时无效。
	BackendPrefixCacheHitRate    float64
	BackendPrefixCacheHitRateVal bool
	// BackendPrefixCachedAt 是上一次读到该计数器值的时刻，
	// 用于把累计量换算成速率（累计值本身没有时间维度）。
	BackendPrefixCachedAt time.Time

	// ---- decode 负载信号 ----
	//
	// 这五个字段是 TPOT 感知路由的输入。它们的共同语义与上面几项一致：
	// **值 + 有效位**。缺失时值保留、有效位为 false，绝不清零——
	// 清零会让一个忙碌实例在调度器眼里变成"最快最空"，从而吸走全部流量。
	//
	// 其中有两个信号不由后端采集，而由**网关请求路径**观测得到：
	// EWMATPOTMS 与 LongRequestRatio。它们不依赖后端是否暴露指标，
	// 因此在 Mock 与真机上同样有效。这一点很重要：真正能驱动
	// "长输出请求优先发给 TPOT 低的实例"的信号，是请求路径上的实测值。

	// DecodeQueueDepth 是后端自报的"等待被调度进 decode 的请求数"。
	DecodeQueueDepth    int64
	DecodeQueueDepthVal bool

	// DecodingTokens 是后端自报的"当前正在生成的 Token 总数"。
	//
	// 当前三种后端（vLLM / llama.cpp b11050 / Mock）实测都不暴露该指标，
	// 因此它通常是无效的。调度器据此按"不确定"处理，而不是当成 0。
	DecodingTokens    int64
	DecodingTokensVal bool

	// KVCacheUsage 是 KV Cache 使用率，0~1。
	KVCacheUsage    float64
	KVCacheUsageVal bool

	// BackendTPOTMS 是**后端自报**的每输出 Token 耗时（毫秒），
	// 由两次有效采集之间的 Δ耗时/ΔToken 得到。
	//
	// 它与 EWMATPOTMS 的分工：后者来自网关请求路径、始终可用且已被平滑；
	// 前者是后端的权威读数，在请求路径还没有样本（例如网关刚启动、
	// 只做健康探测）时作为兜底。两者都没有时按不确定处理。
	BackendTPOTMS    float64
	BackendTPOTMSVal bool

	// EWMATPOTMS 是请求路径观测的每输出 Token 耗时 EWMA（毫秒）。
	//
	// 平滑口径与 EWMATTFTMS **完全一致**：同一个 alpha（来自
	// routing.ewma_alpha）、首个样本直接作为初值、失败请求永不贡献样本。
	// 复用同一套口径而不是另起一套，是为了让"TTFT 与 TPOT 谁更抖"
	// 这类比较有意义——两套平滑参数下它们不可比。
	EWMATPOTMS float64
	// EWMATPOTSamples 是已积累的 TPOT 样本数。
	//
	// **为 0 时上层不得把 EWMATPOTMS 当成 0 用**：那会让一个还没有任何
	// decode 观测的实例看起来"TPOT 为零"、成为最优解并吸走全部流量。
	// 这与 EWMASamples 的坑是同一个。
	EWMATPOTSamples int64
	// LastDecodeSampleAt 是最近一次收到 **decode 阶段样本** 的时刻。
	//
	// 它必须与 LastSampleAt 分开：非流式请求会更新 TTFT 的 LastSampleAt，
	// 却不产生任何 TPOT 样本。两者共用一个时间戳会让一个早已过期的
	// TPOT 观测被误判为"新鲜"，进而让按它做出的调度判断持续自我强化。
	LastDecodeSampleAt time.Time

	// LongRequestRatio 是长输出请求占比，取值 0~1，EWMA 平滑。
	//
	// "长"的判定阈值来自配置（collector.long_output_tokens，M4 侧默认 256），
	// 由 OnRequestDecode 按输出 Token 数判定。
	LongRequestRatio float64
	// LongRequestSamples 是已积累的输出长度样本数。为 0 时占比无意义。
	LongRequestSamples int64

	// ---- Token 工作量信号（网关请求路径实时观测）----
	//
	// 这一组与 EWMATPOTMS 的区别在**观测时机**：EWMA TPOT 只在请求结束时
	// 更新，而这一组在请求**进行中**就持续更新。把调度对象从"实例当前分数"
	// 升级为"剩余 Token 工作量与预计完成时间"，靠的就是它们。
	//
	// 与上面几项不同，这一组的来源**只有网关请求路径**：后端 /metrics 采不到
	// 也与它们无关。因此在本机 Mock 这种"后端不暴露任何 decode 指标"的
	// 环境里，它们依然完整可用——这正是它们存在的第一个理由。

	// TokensInflight 是所有活跃请求的**预计剩余 Token 总量**（个）。
	//
	// 与 Concurrency 一样，它是网关侧统计的**权威值、始终有效**：
	// 0 表示此刻确实没有在途的 Token 工作量，而不是"不知道"。
	// 预计剩余量随流式进度下降（见 WorkTicket.Advance），请求结束或断开时
	// 立即扣除——断开也必须扣，否则会永久高估。
	TokensInflight        int64
	PrefillInflightTokens int64

	// ActiveDecode 是当前处于 decode 阶段（已收到首 Token）的活跃请求数。
	//
	// 它回答的是"有几个请求正在同时从这个实例里取 token"，
	// 与 TokensInflight 一起构成 decode 压力的两个维度：
	// 前者是并发的流数，后者是总工作量。
	ActiveDecode int64

	// InstantTPOTMS 是**流式进行中**观测到的瞬时 TPOT（毫秒/输出块）EWMA。
	//
	// 与 EWMATPOTMS 的分工：
	//
	//	InstantTPOTMS  请求进行中更新，窗口是"每 N 块或每 T 毫秒"，反应快
	//	EWMATPOTMS     请求结束后更新，口径稳定，用于跨实例的长期比较
	//
	// 两者都保留：只看瞬时值会被抖动带偏，只看结束值则对长请求反应太慢
	// ——这正是本次升级要解决的问题。
	InstantTPOTMS float64
	// InstantTPOTSamples 为 0 时上层不得把 InstantTPOTMS 当成 0 用
	// （那等于"每块零耗时"= 无限快），应按不确定处理或回退到 EWMA。
	InstantTPOTSamples int64
	// InstantTPOTAt 是最近一次瞬时 TPOT 更新的时刻，用于判断新鲜度。
	InstantTPOTAt time.Time

	// RecentTPOTMS 是最近若干次进度窗口的原始 TPOT 观测（毫秒/输出块）。
	//
	// 窗口长度由配置给出。存在的理由是"连续多个窗口 TPOT 恶化"这条判据：
	// 单次观测的抖动很常见，连续多次都高于基准才是持续变慢的证据。
	RecentTPOTMS []float64

	// ---- 单位正确的瞬时 TPOT（毫秒/输出 **Token**）----
	//
	// **为什么必须再有一份**：上面那三个字段（InstantTPOTMS / Samples / At）
	// 的单位是**毫秒/输出块**，而块大小逐档相差可达约 10 倍
	// （`step = len(runes)/completionTokens + 1`：short 档 ≈ +1/96、
	// xlong 档 ≈ +1/1024）。于是**同一个实例、同一时刻的 InstantTPOTMS，
	// 取决于在跑的是哪一档请求**——把它当路由输入，等于往排序键里塞进一个
	// 档位尺度的乘性污染（客户端独立标定的折算因子跨度 38%：
	// short 0.868 / medium 0.729 / long 0.984 / xlong 0.920）。
	//
	// **上面三个既有字段的语义一字未改**（它们是已发布口径，改了会破坏
	// 跨二进制可比性：`b9-A/B/C` 各面用的二进制不同，口径一变就再也对不上）。
	// 这里新增一份单位正确的信号，由**流末 usage 的真实换算因子**从块口径
	// 折算而来：
	//
	//	InstantTPOTTokenMS = InstantTPOTMS × (已生成块数 / (输出 Token 数 − 1))
	//
	// 拿不到 usage（非流式请求、后端不回 usage、输出只有 1 个 Token）时，
	// 按配置的折算系数近似，并把 InstantTPOTTokenDerived 置真——
	// **折算值必须能被识别出来**，否则"这个数是实测的还是估的"在报告里
	// 无从区分，而规范明确禁止把推断写成确证。
	InstantTPOTTokenMS float64
	// InstantTPOTTokenSamples 为 0 时上层不得把上面的值当成 0 用
	// （那等于"每 Token 零耗时"= 无限快），应按不确定处理或回退到 EWMA。
	InstantTPOTTokenSamples int64
	// InstantTPOTTokenAt 是最近一次更新时刻，用于新鲜度判断。
	InstantTPOTTokenAt time.Time
	// InstantTPOTTokenDerived 为真表示该值由**配置的折算系数**近似得到
	// （本次没有可用的流末 usage），为假表示由真实 usage 精确换算。
	InstantTPOTTokenDerived bool

	// EWMAPrefillMSPerToken 是 prefill 阶段的每输入 Token 耗时 EWMA
	// （毫秒/token），来自请求路径的 TTFT / prompt_tokens。
	//
	// 用途是把"输入有多长"换算成时间，供预计完成时间使用。
	// PromptTokens 的估算是保守偏大的（M6 口径），因此这个值偏小，
	// 方向上让长输入请求的预计完成时间偏乐观——这一点在接口文档里写明。
	EWMAPrefillMSPerToken float64
	// EWMAPrefillMS is the independently observed prefill duration with the
	// same sample population/alpha, used to remove historical input-length bias.
	EWMAPrefillMS float64
	// PrefillSamples 为 0 时 prefill 估计无效，上层必须回退集群中位数。
	PrefillSamples int64
	// LastPrefillSampleAt 是最近一次收到 prefill 样本的时刻。
	// 与 LastDecodeSampleAt / LastSampleAt 分开，理由相同：不同来源的样本
	// 不能共用新鲜度时间戳。
	LastPrefillSampleAt time.Time

	// MetricsConfidence 是负载信号的可信度，取值 0~1。
	//
	// 与"有效位"的分工：有效位是二值的（这次采到了没有），
	// 置信度是连续的（这份数据还值多少信任）。采集失败时值**不清零**、
	// 有效位转 false、置信度减半；恢复采集后逐步回升。
	// 调度器据此把"陈旧但真实"与"刚刚采到"区分开。
	MetricsConfidence float64

	// MetricsStaleReason 记录最近一次采集失败的原因，供诊断接口展示。
	MetricsStaleReason string

	// MetricsScrapedAt 是最近一次至少解析到一个 backend metrics field 的采样时间。
	// 它与 UpdatedAt 分开，避免网关请求样本刷新 general signal timestamp 后
	// 被误当成 backend scrape 的新鲜度证据。
	MetricsScrapedAt time.Time

	// EWMAAvg are 指数加权移动平均，用于平滑瞬时抖动。
	// EWMATTFTMS 为平均首 Token 延迟（毫秒）。
	EWMATTFTMS float64
	// EWMAErrorRate 为错误率（0~1）。
	EWMAErrorRate float64
	// EWMASamples 为已积累的样本数，为 0 时上层应使用集群中位数而非 0。
	EWMASamples int64
	// LastSampleAt 是最近一次收到有效 TTFT 样本的时刻。
	//
	// 这个字段用于识别"信号饥饿"：一个实例如果长时间没收到请求，
	// 它的 EWMA 会停留在最后一次观测上，而那次观测可能来自很久以前、
	// 甚至来自故障前的正常时期。把它当作当前速度会导致误判。
	LastSampleAt time.Time

	// UpdatedAt 是信号最后更新时间，用于判断数据是否过期。
	UpdatedAt time.Time

	// tpotSecondsSum / tpotSampleCount / tpotBaselineVal 保存上一次有效采集的
	// 累计值，用于计算区间增量。它们刻意不导出：对外契约是"区间平均 TPOT"
	// （BackendTPOTMS），累计值只是算它的中间量，暴露出去会诱导调用方
	// 自己做一遍增量计算，从而产生第二套口径。
	tpotSecondsSum  float64
	tpotSampleCount int64
	tpotBaselineVal bool
}

// UpdateMetrics 写入从后端 /metrics 采集到的信号。
//
// 两条关键语义：
//
//  1. **只覆盖这一次真的采到的字段**。修复的缺陷：旧实现无条件把
//     BackendRunningVal 与 QueueDepthVal 置为 true，哪怕这两个指标一个都没
//     解析出来——即把"未知"当成"0 且有效"。后果是调度器会把一个指标端点
//     坏掉的忙碌节点看成完全空闲，然后把流量灌进去。GPU 一路本来就有有效位，
//     另外两路漏了，属于同一类错误的漏网之鱼。
//
//  2. **这一次没采到的字段，有效位转 false，但值保留**。
//     有效位描述的是"现在知不知道"，不是"曾经知不知道"。若只在采到时才置 true、
//     从不清零，那么一个指标被后端改名/移除之后，调度器会永远拿着一个陈旧值
//     当作新鲜数据——这正是本函数要消灭的那类错误，只是延后发生。
//     保留值是为了让"未知"仍有一个可参考的上下文（诊断接口会展示它），
//     但调度器不会把它当成已知量使用。
func (in *Instance) UpdateMetrics(m BackendMetrics) {
	in.UpdateMetricsObserved(m, nil)
}

// UpdateMetricsObserved keeps legacy signal updates and evidence publication
// in the same instance critical section. Evidence never gates those updates.
func (in *Instance) UpdateMetricsObserved(m BackendMetrics, scrape *CapacityScrape) {
	in.mu.Lock()
	defer in.mu.Unlock()
	defer in.publishRoutingLocked()
	defer in.publishCapacityLocked(m, scrape)

	s := &in.signals
	valid := 0

	if m.GPUUsage.Valid {
		s.GPUUsage = m.GPUUsage.Value
		s.GPUValid = true
		valid++
	} else {
		s.GPUValid = false
	}

	if m.Running.Valid {
		s.BackendRunning = m.Running.Value
		s.BackendRunningVal = true
		valid++
	} else {
		s.BackendRunningVal = false
	}

	if m.Waiting.Valid {
		s.QueueDepth = m.Waiting.Value
		s.QueueDepthVal = true
		valid++
	} else {
		s.QueueDepthVal = false
	}

	if m.PromptTokensPS.Valid {
		s.BackendPromptTokensPS = m.PromptTokensPS.Value
		s.BackendPromptTokensPSVal = true
		valid++
	} else {
		s.BackendPromptTokensPSVal = false
	}

	if m.DecodeTokensPS.Valid {
		s.BackendDecodeTokensPS = m.DecodeTokensPS.Value
		s.BackendDecodeTokensPSVal = true
		valid++
	} else {
		s.BackendDecodeTokensPSVal = false
	}

	previousHits := s.BackendPrefixCachedTokens
	previousQueries := s.BackendPrefixCacheQueries
	previousPairValid := s.BackendPrefixCachedTokensVal && s.BackendPrefixCacheQueriesVal
	if m.PrefixCachedTokens.Valid {
		s.BackendPrefixCachedTokens = m.PrefixCachedTokens.Value
		s.BackendPrefixCachedTokensVal = true
		s.BackendPrefixCachedAt = time.Now()
		valid++
	} else {
		s.BackendPrefixCachedTokensVal = false
	}
	if m.PrefixCacheQueries.Valid {
		s.BackendPrefixCacheQueries = m.PrefixCacheQueries.Value
		s.BackendPrefixCacheQueriesVal = true
	} else {
		s.BackendPrefixCacheQueriesVal = false
	}
	// Prometheus Counter 会在引擎重启时归零。此时不能把负增量拿来
	// 计算命中率；把当前样本作为下一轮的基线，避免产生负值或虚高值。
	if m.PrefixCachedTokens.Valid && m.PrefixCacheQueries.Valid && previousPairValid &&
		m.PrefixCachedTokens.Value >= previousHits && m.PrefixCacheQueries.Value >= previousQueries {
		deltaQueries := m.PrefixCacheQueries.Value - previousQueries
		if deltaQueries > 0 {
			deltaHits := m.PrefixCachedTokens.Value - previousHits
			s.BackendPrefixCacheHitRate = clampUnit(float64(deltaHits) / float64(deltaQueries))
			s.BackendPrefixCacheHitRateVal = true
		} else {
			s.BackendPrefixCacheHitRateVal = false
		}
	} else {
		s.BackendPrefixCacheHitRateVal = false
	}

	// ---- decode 负载字段 ----
	//
	// 语义与前七个字段完全一致：只覆盖这次真的采到的，缺了就转无效位、
	// 值保留不清零。清零的后果在这里尤其严重——一个忙碌实例的 decode 队列
	// 被清成 0，在调度器眼里就是"最空闲的节点"，会立刻吸走全部流量。
	if m.DecodeQueue.Valid {
		s.DecodeQueueDepth = m.DecodeQueue.Value
		s.DecodeQueueDepthVal = true
		valid++
	} else {
		s.DecodeQueueDepthVal = false
	}

	if m.DecodingTokens.Valid {
		s.DecodingTokens = m.DecodingTokens.Value
		s.DecodingTokensVal = true
		valid++
	} else {
		s.DecodingTokensVal = false
	}

	if m.KVCacheUsage.Valid {
		s.KVCacheUsage = clampUnit(m.KVCacheUsage.Value)
		s.KVCacheUsageVal = true
		valid++
	} else {
		s.KVCacheUsageVal = false
	}

	// 后端 TPOT：两个累计量都有效且都未回退时才产生一次区间观测。
	//
	// 与前缀命中率一样，引擎重启会让累计计数器归零。此时若直接相减会得到
	// 负增量，换算出荒谬的负 TPOT（表现为该实例"TPOT 最低"从而被优先选中）。
	// 正确处理是把当前样本作为新基线，本轮不产生观测。
	if m.TPOTSecondsSum.Valid && m.TPOTSampleCount.Valid {
		if s.tpotBaselineVal &&
			m.TPOTSecondsSum.Value >= s.tpotSecondsSum &&
			m.TPOTSampleCount.Value >= s.tpotSampleCount {
			deltaCount := m.TPOTSampleCount.Value - s.tpotSampleCount
			deltaSum := m.TPOTSecondsSum.Value - s.tpotSecondsSum
			if deltaCount > 0 && deltaSum >= 0 {
				// 秒/token → 毫秒/token，与 EWMATPOTMS 的量纲统一。
				s.BackendTPOTMS = deltaSum / float64(deltaCount) * 1000.0
				s.BackendTPOTMSVal = true
			} else {
				// 区间内没有新的输出 Token：这一次采集不携带 TPOT 信息。
				s.BackendTPOTMSVal = false
			}
		} else {
			s.BackendTPOTMSVal = false
		}
		s.tpotSecondsSum = m.TPOTSecondsSum.Value
		s.tpotSampleCount = m.TPOTSampleCount.Value
		s.tpotBaselineVal = true
		valid++
	} else {
		s.BackendTPOTMSVal = false
	}

	// 一个字段都没采到时不算"成功采集"：置信度不回升，
	// 否则一个永远返回空指标的后端会因为"HTTP 200"而维持高可信度。
	if valid > 0 {
		s.MetricsConfidence = clampUnit(s.MetricsConfidence + 0.25)
		s.MetricsStaleReason = ""
		s.MetricsScrapedAt = time.Now()
		s.UpdatedAt = s.MetricsScrapedAt
	}
}

// clampUnit 把值夹到 [0,1]。
func clampUnit(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// MarkMetricsStale 在采集失败时调用。
//
// 关键取舍：采集失败**不**把数值清零。清零会让一个健康的忙碌节点看起来
// 完全空闲，从而被灌入大量流量，属于典型的"监控断链导致雪崩"。
// 正确做法是保留最近有效值，把有效位标记为 false，并**下调置信度**——
// 值还在，但它值多少信任要打折扣，由调度器决定怎么用。
func (in *Instance) MarkMetricsStale(reason ...string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	defer in.publishRoutingLocked()
	if l := in.capacityLedger; l != nil {
		l.mu.Lock()
		l.latest.Valid, l.latest.Unknown = false, "metrics_stale"
		l.mu.Unlock()
	}
	in.signals.GPUValid = false
	in.signals.BackendRunningVal = false
	in.signals.QueueDepthVal = false
	in.signals.BackendPromptTokensPSVal = false
	in.signals.BackendDecodeTokensPSVal = false
	in.signals.BackendPrefixCachedTokensVal = false
	in.signals.BackendPrefixCacheQueriesVal = false
	in.signals.BackendPrefixCacheHitRateVal = false
	// decode 负载中**由后端采集**的四项同样转无效位（值保留）。
	//
	// 注意这里刻意不动 EWMATPOTMS / EWMATPOTSamples / LongRequestRatio /
	// LongRequestSamples：那两项来自网关请求路径，与"后端 /metrics 抓不到"
	// 是两条互不相干的链路。把它们一起置无效，会让 exporter 挂掉时
	// TPOT 感知路由跟着失效——而它本来完全可以用请求路径的观测继续工作。
	in.signals.DecodeQueueDepthVal = false
	in.signals.DecodingTokensVal = false
	in.signals.KVCacheUsageVal = false
	in.signals.BackendTPOTMSVal = false
	// 置信度减半而不是归零：一次抓取失败不足以保证整份数据不可用，
	// 但连续失败会迅速衰减到接近 0。
	in.signals.MetricsConfidence = clampUnit(in.signals.MetricsConfidence * 0.5)
	if len(reason) > 0 && reason[0] != "" {
		in.signals.MetricsStaleReason = reason[0]
	}
}

// WithElapsed 返回信号距今的时长，用于判断数据新鲜度。
func (s Signals) WithElapsed() time.Duration { return time.Since(s.UpdatedAt) }
