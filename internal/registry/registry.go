// --- 模块边界声明 ---
// 模块: M4 实例注册与熔断 (internal/registry/)
// 职责: 保存实例的静态配置与动态状态（健康、三态熔断、EWMA 延迟、负载信号），
//       并向调度器提供一致快照。只提供事实，不替调度器做决策。
// 允许修改: 本文件、internal/registry/ 下的文件。
// 禁止修改: 其他模块只读 Signals / InstanceView / ClusterStats 快照；
//           写入口只有本包记录方法（OnRequestEnd 等），不得直接改写实例状态。
// 接口文档: docs/interfaces/registry.md
// 改接口时必须同步: docs/interfaces/registry.md 与 docs/interfaces/metrics.md（GPUUsage 量纲）
// ---

// Package registry 维护后端模型实例的注册信息与运行状态。
//
// 职责边界（对应任务书 7.1 的"治理层"）：
//   - 保存实例的静态配置（地址、权重、上下文上限）；
//   - 维护实例的动态状态（健康、熔断、实时负载信号）；
//   - 为调度器提供"可读的一致快照"，但**不替调度器做决策**。
//
// 之所以把状态收敛到一处而不是散落在调度器里：调度器需要同时看到健康、
// 负载和熔断三类信息才能做硬过滤，分散保存必然导致某处读到过期状态。
package registry

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"maas-smart-gateway/internal/config"
)

// BreakerState 是熔断器状态。
type BreakerState int

// 熔断器状态定义。
const (
	// BreakerClosed 正常放行，只统计失败。
	BreakerClosed BreakerState = iota
	// BreakerOpen 直接拒绝，不再打到后端。
	BreakerOpen
	// BreakerHalfOpen 只放少量探测请求，用于判断是否恢复。
	BreakerHalfOpen
)

// String 返回状态的可读名称，用于日志与指标。
func (s BreakerState) String() string {
	switch s {
	case BreakerOpen:
		return "open"
	case BreakerHalfOpen:
		return "half_open"
	default:
		return "closed"
	}
}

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
	TokensInflight int64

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
	// LastSampleAt 是最近一次收到业务请求样本的时刻。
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

// Instance 是一个后端实例的完整状态。
type Instance struct {
	ID                 string
	Model              string
	URL                string
	BackendModel       string
	Revision           string
	IdentityGeneration uint64
	Weight             int
	MaxCtx             int

	// longOutputTokens 是"长输出请求"的判定阈值（输出 Token 数）。
	//
	// 它决定 LongRequestRatio 的含义，因此与 alpha 一样属于**必须来自
	// 配置**的参数，而不是散落在比较逻辑里的魔法数字。
	longOutputTokens int

	// instantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数（来自配置）。
	//
	// 它与 ewmaAlpha 分开：瞬时值的更新频率高一个数量级（每 N 块或每 T 毫秒
	// 一次，而不是每请求一次），用过重的平滑会让"实时"名不副实。
	instantTPOTAlpha float64
	// tpotWindow 是"连续多个窗口 TPOT 恶化"所用的观测窗口长度（来自配置）。
	tpotWindow int

	// fallbackChunkTokens 是"输出块 → 输出 Token"的兜底折算系数（来自配置）。
	// 0 表示不做折算（不写单位正确的那一份瞬时 TPOT）。
	fallbackChunkTokens float64

	mu sync.RWMutex

	// 健康探测状态
	healthy bool
	// lastProbeErr 记录最近一次探测失败原因，用于日志与看板。
	lastProbeErr string
	// consecutiveFailures 是连续失败次数，达到阈值触发熔断。
	consecutiveFailures int
	// consecutiveSuccesses 是半开状态下的连续成功次数。
	consecutiveSuccesses int

	// 熔断器
	breaker BreakerState
	// openedAt 是熔断打开的时刻，用于计算冷却时间。
	openedAt time.Time

	// 负载信号
	signals Signals

	// 统计
	totalRequests  int64
	totalFailures  int64
	capacityLedger *capacityLedger
}

// InstanceView 是 Instance 的一致性只读快照。
//
// 调度器只读快照而不是直接读 Instance，避免在打分过程中实例状态被
// 采集协程并发修改，导致同一次决策里各项信号来自不同时刻。
type InstanceView struct {
	Capacity           *CapacityObservation `json:"capacity_observation,omitempty"`
	capacityLedger     *capacityLedger
	ID                 string
	Model              string
	URL                string
	BackendModel       string
	Revision           string
	IdentityGeneration uint64
	Weight             int
	MaxCtx             int
	Healthy            bool
	Breaker            BreakerState
	Signals            Signals
	LastErr            string
	Total              int64
	Failures           int64
	// CapturedAt is the instant the read-only signal snapshot was copied.
	// It is evidence metadata only and is never consumed by routing scores.
	CapturedAt time.Time
}

// Snapshot 返回实例的一致性快照。
func (in *Instance) Snapshot() InstanceView {
	return in.snapshotWithHistory(nil, 0)
}

// snapshotWithHistory copies disjoint, capacity-limited windows into one arena
// owned by this batch. Neither live state nor another view can be mutated by
// changing or appending to a returned history slice.
func (in *Instance) snapshotWithHistory(history *[]float64, instances int) InstanceView {
	in.mu.RLock()
	defer in.mu.RUnlock()
	sig := in.signals
	// RecentTPOTMS 是切片：浅拷贝会让快照与实例共享底层数组，
	// 随后的追加会改写调用方手里那份"快照"。快照的语义是一致性只读，
	// 必须在这里复制一份。
	if len(sig.RecentTPOTMS) > 0 {
		if history == nil {
			window := make([]float64, len(sig.RecentTPOTMS))
			copy(window, sig.RecentTPOTMS)
			sig.RecentTPOTMS = window
		} else {
			if *history == nil {
				*history = make([]float64, 0, instances*len(sig.RecentTPOTMS))
			}
			start := len(*history)
			*history = append(*history, sig.RecentTPOTMS...)
			end := len(*history)
			sig.RecentTPOTMS = (*history)[start:end:end]
		}
	}
	return InstanceView{
		Capacity:           in.capacityLedger.snapshot(),
		capacityLedger:     in.capacityLedger,
		ID:                 in.ID,
		Model:              in.Model,
		URL:                in.URL,
		BackendModel:       in.BackendModel,
		Revision:           in.Revision,
		IdentityGeneration: in.IdentityGeneration,
		Weight:             in.Weight,
		MaxCtx:             in.MaxCtx,
		Healthy:            in.healthy,
		Breaker:            in.breaker,
		Signals:            sig,
		LastErr:            in.lastProbeErr,
		Total:              in.totalRequests,
		Failures:           in.totalFailures,
		CapturedAt:         time.Now(),
	}
}

// Registry 是全部实例的注册中心。
type Registry struct {
	capacityClock      *capacityClock
	mu                 sync.RWMutex
	byModel            map[string][]*Instance
	byID               map[string]*Instance
	modelCfg           map[string]config.ModelConfig
	identityGeneration uint64
	// ewmaAlpha 是 EWMA 平滑系数，来自配置（routing.ewma_alpha）。
	ewmaAlpha float64
	// longOutputTokens 是长输出请求判定阈值，来自配置
	// （collector.long_output_tokens），由 New 兜底。
	longOutputTokens int
	// instantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数，来自配置
	// （routing.progress.instant_alpha），由 New 兜底。
	instantTPOTAlpha float64
	// tpotWindow 是 TPOT 观测窗口长度，来自配置
	// （routing.progress.tpot_window），由 New 兜底。
	tpotWindow int
	// fallbackChunkTokens 是"输出块 → 输出 Token"的兜底折算系数，来自配置
	// （routing.progress.fallback_tokens_per_chunk）。0 表示不做折算。
	fallbackChunkTokens float64
}

// DefaultLongOutputTokens 是"长输出请求"判定阈值的默认值（输出 Token 数）。
//
// 取 256 的理由：它同时是长输出压测的目标长度，用它作为"长请求"的门槛，
// 可以让"长请求占比"这个信号与压测口径直接对齐——压测把输出拉到 256 时，
// LongRequestRatio 应当接近 1，这是一个可自检的一致性。
const DefaultLongOutputTokens = 256

// DefaultInstantTPOTAlpha 是瞬时 TPOT 的默认 EWMA 平滑系数。
//
// 取 0.3 而不是与 EWMA TTFT / EWMA TPOT 相同的 0.2：瞬时 TPOT 的观测窗口
// 是"每 N 个输出块或每 T 毫秒"（默认 16 块 / 500ms），比"每请求一次"
// 密得多。同样的 alpha 在高频采样下反应偏慢，会让"实时"退化成"略快一点"。
//
// 它仍然不是"不平滑"：瞬时窗口里的原始 TPOT 抖动很大（首块、批大小变化、
// 网络抖动），不平滑会让调度在实例之间来回跳。
const DefaultInstantTPOTAlpha = 0.3

// DefaultTPOTWindow 是"连续多个窗口 TPOT 恶化"判定的默认窗口长度。
//
// 取 8：默认的进度上报口径是每 16 个输出块一次，8 个窗口约覆盖 128 个
// 输出块的观测——足够把单次抖动与"持续变慢"区分开，又不至于迟钝到
// 一个已经明显退化的实例仍被当成正常。
const DefaultTPOTWindow = 8

// Options 是注册中心的构造参数。
type Options struct {
	CapacityObserverEnabled bool
	// EWMAAlpha 是 EWMA 平滑系数，取值范围 (0,1)。越大越贴近瞬时值。
	// 默认 0.2 表示新样本占 20% 权重，能在"反应快"与"不抖动"之间取得平衡。
	EWMAAlpha float64
	// LongOutputTokens 是长输出请求的判定阈值（输出 Token 数）。
	// 非法值（<=0）回落 DefaultLongOutputTokens。
	//
	// 它由调用方（M12）从 collector.long_output_tokens 读出后传入；
	// 与熔断阈值一样，阈值不保存在本模块的常量里由调用方决定。
	LongOutputTokens int
	// InstantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数，取值 (0,1)。
	// 非法值（<=0 或 >=1）回落 DefaultInstantTPOTAlpha。
	//
	// 与 LongOutputTokens 一样由调用方（M12）从 routing.progress.instant_alpha
	// 读出后传入：平滑强度改变的是**信号口径**，不该藏在实现里。
	InstantTPOTAlpha float64
	// TPOTWindow 是"连续多个窗口 TPOT 恶化"判定所用的观测窗口长度。
	// 非法值（<=0）回落 DefaultTPOTWindow。
	TPOTWindow int

	// FallbackTokensPerChunk 是"输出块 → 输出 Token"的兜底折算系数，
	// 只在**拿不到流末 usage** 时用于把块口径的瞬时 TPOT 折算成 Token 口径。
	//
	// 由调用方（M12）从 `routing.progress.fallback_tokens_per_chunk` 读出后传入。
	// 0（默认）表示**不做折算**：此时不写单位正确的那一份信号，
	// `estimated_completion` 继续用块口径的瞬时值——与引入 M6 修正之前一致。
	FallbackTokensPerChunk float64
}

// New 依据配置构建注册中心。
func New(cfg *config.Config, opts Options) *Registry {
	alpha := opts.EWMAAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	longTokens := opts.LongOutputTokens
	if longTokens <= 0 {
		longTokens = DefaultLongOutputTokens
	}

	instantAlpha := opts.InstantTPOTAlpha
	if instantAlpha <= 0 || instantAlpha >= 1 {
		instantAlpha = DefaultInstantTPOTAlpha
	}

	tpotWindow := opts.TPOTWindow
	if tpotWindow <= 0 {
		tpotWindow = DefaultTPOTWindow
	}

	r := &Registry{
		capacityClock:       newCapacityClock(opts.CapacityObserverEnabled),
		byModel:             make(map[string][]*Instance),
		byID:                make(map[string]*Instance),
		modelCfg:            make(map[string]config.ModelConfig),
		ewmaAlpha:           alpha,
		longOutputTokens:    longTokens,
		instantTPOTAlpha:    instantAlpha,
		tpotWindow:          tpotWindow,
		fallbackChunkTokens: opts.FallbackTokensPerChunk,
	}

	for _, m := range cfg.Models {
		r.modelCfg[m.Name] = m
		for _, e := range m.Endpoints {
			// 走与运行时新增相同的构造路径。
			//
			// 这里原本有一份重复的构造代码，直接写 MaxCtx: m.MaxContext。
			// 重复的代价是两条路径会悄悄分叉：给 EndpointConfig 加上
			// 实例级 max_context 之后，**运行时新增**的实例会用实例级容量，
			// 而**启动时加载**的实例仍用模型级容量——同一个配置项在两条
			// 路径上行为不同，属于最难排查的一类不一致。
			inst := r.newInstance(e, m)
			r.byModel[m.Name] = append(r.byModel[m.Name], inst)
			r.byID[e.ID] = inst
		}
	}
	return r
}

// Models 返回全部已注册的模型名。
func (r *Registry) Models() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.byModel))
	for k := range r.byModel {
		out = append(out, k)
	}
	return out
}

// ModelConfig 返回模型的静态配置。
func (r *Registry) ModelConfig(model string) (config.ModelConfig, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	m, ok := r.modelCfg[model]
	return m, ok
}

// Instances 返回某模型下全部实例的快照。
func (r *Registry) Instances(model string) []InstanceView {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := r.byModel[model]

	out := make([]InstanceView, 0, len(list))
	var history []float64
	for _, in := range list {
		out = append(out, in.snapshotWithHistory(&history, len(list)))
	}
	return out
}

// AllInstances 返回全部实例的快照，供 /metrics 与调试接口使用。
func (r *Registry) AllInstances() []InstanceView {
	r.mu.RLock()
	ids := make([]string, 0, len(r.byID))
	for id := range r.byID {
		ids = append(ids, id)
	}
	r.mu.RUnlock()

	out := make([]InstanceView, 0, len(ids))
	for _, id := range ids {
		if in := r.Get(id); in != nil {
			out = append(out, in.Snapshot())
		}
	}
	return out
}

// Get 按 ID 取实例。
func (r *Registry) Get(id string) *Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byID[id]
}

// ---- 请求生命周期回调 ----

// OnRequestStart 在请求发往实例前调用，增加在途计数。
func (in *Instance) OnRequestStart() {
	in.mu.Lock()
	in.signals.Concurrency++
	in.totalRequests++
	in.mu.Unlock()
}

// OnRequestEnd 在请求结束后调用，减少在途计数并更新 EWMA。
//
// ttftMS 为 0 表示"本次没有有效的延迟样本"（例如失败请求），
// 此时只更新错误率与在途计数，**不更新延迟 EWMA**。
//
// 为什么必须区分：失败请求的耗时反映的是"等了多久才放弃"，
// 不是实例的服务速度。把超时请求的 20 秒耗时喂进 EWMA，
// 会让该实例的延迟估值长期失真，进而被调度器持续排除、
// 被熔断反复摘除，形成自我维持的降级。
//
// 这里同时承担"被动健康判定"的职责：即使主动探测还没发现问题，
// 连续的错误响应也应当让节点降级——真实故障往往先体现在错误率上。
func (in *Instance) OnRequestEnd(alpha float64, ttftMS float64, failed bool) {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.signals.Concurrency > 0 {
		in.signals.Concurrency--
	}

	if failed {
		in.totalFailures++
	}

	// 关键规则：**失败请求永不贡献延迟样本**，无论调用方传了什么耗时。
	//
	// 把这条规则放在函数内部强制、而不是依赖调用方记得传 0：
	// 调用方很容易顺手把"实际耗时"传进来（那看起来是很自然的做法），
	// 而一次超时请求的耗时（实测见过 20 秒）会立刻把 EWMA 推到荒谬的水平，
	// 进而让该实例被调度器长期排除、被熔断反复摘除，形成自我维持的降级。
	//
	// 这类"调用方一不小心就触发"的陷阱应当由被调用方封死。
	hasLatencySample := ttftMS > 0 && !failed

	// EWMA 更新：样本数从 0 开始时，第一个样本直接作为初值，
	// 避免因为初值为 0 需要很久才能收敛到真实水平。
	if in.signals.EWMASamples == 0 {
		if hasLatencySample {
			in.signals.EWMATTFTMS = ttftMS
			in.signals.EWMASamples = 1
			in.signals.LastSampleAt = time.Now()
		}
		if failed {
			in.signals.EWMAErrorRate = 1
		} else {
			in.signals.EWMAErrorRate = 0
		}
	} else {
		if hasLatencySample {
			in.signals.EWMATTFTMS = alpha*ttftMS + (1-alpha)*in.signals.EWMATTFTMS
			in.signals.EWMASamples++
			in.signals.LastSampleAt = time.Now()
		}
		var errSample float64
		if failed {
			errSample = 1
		}
		in.signals.EWMAErrorRate = alpha*errSample + (1-alpha)*in.signals.EWMAErrorRate
	}

	in.signals.UpdatedAt = time.Now()
}

// OnRequestDecode 记录一次成功请求在 **decode 阶段**的观测：TPOT 与输出长度。
//
// 调用时机：请求正常结束之后，由 M11 用网关侧已经算好的值调用。
// **失败请求与客户端取消的请求不得调用**——与 OnRequestEnd 的规则同源：
// 失败请求的耗时反映"等了多久才放弃"，不是实例的解码速度。
//
// 两个入参都是"这一次观测到的原始值"，传 0 表示本次没有对应样本：
//
//	tpotMS > 0            本次有有效的 TPOT 样本（毫秒/输出 Token）
//	completionTokens > 0  本次有有效的输出长度样本（Token 数）
//
// # tpotMS 的口径（必须是纯 decode，不含网关排队）
//
// 入库的口径是**纯 decode TPOT**——M11 的 `DecodeObservation.TPOTPureMS`
// （冻结 §1 的唯一构造点），也就是访问日志 `tpot_pure_ms` 与 M2
// `decode_tpot_seconds` / `decode_tpot_p95|p99` 用的同一个数。理由：`EWMATPOTMS` 是调度器预测 decode 耗时的输入，而网关
// 排队已经由预测里的"预计排队时间"那一项单独承担；把排队再混进 TPOT 等于
// 把同一段时间计两次，并且让"预测 vs 实测"的比对失去意义。
// **含网关排队的那个数仍然存在**：访问日志 `tpot_ms` 与 M2 的 `tpot_seconds`
// 一字未改（已发布口径），只是不再喂进本函数。
//
// 拿不到纯 decode 时（排队时长 ≥ 生成阶段），调用方传 `tpotMS = 0`：
// 本次**不产生 TPOT 样本**，但输出长度样本照记。不得用含排队的值顶替——
// 那会让两个口径在本函数里悄然合流。
//
// 为什么 TPOT 走请求路径，而不是只依赖后端 /metrics：
//
//  1. **可得性**。后端 TPOT 指标只在部分引擎上存在（vLLM 有
//     time_per_output_token 直方图，llama.cpp 只有累计计数，Mock 没有）。
//     而"长输出请求优先发给 TPOT 低的实例"这条策略必须在所有后端上都能
//     工作——否则它在 Mock 与 llama.cpp 上完全失效，等于没做。
//  2. **不重复劳动、不产生第二套口径**。网关本来就在请求结束时算出了
//     TPOT（用于 M2 的 tpot_seconds 直方图），再解析一遍同一物理量的
//     后端指标只会让两条来源悄悄漂移。
//
// 平滑口径与 EWMASamples 的 TTFT **逐一对应**：同一 alpha、首个样本直接
// 作为初值、样本数为 0 时上层不得把值当成 0 使用。
func (in *Instance) OnRequestDecode(alpha float64, tpotMS float64, completionTokens int) {
	in.mu.Lock()
	defer in.mu.Unlock()

	// alpha 非法时与 OnRequestEnd / Registry.New 保持同一个兜底值，
	// 避免同一份数据在两条路径上被不同的平滑强度处理。
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}
	s := &in.signals

	// --- TPOT EWMA ---
	if tpotMS > 0 {
		if s.EWMATPOTSamples == 0 {
			// 第一个样本直接作为初值：从 0 开始做 EWMA 需要很多轮才能
			// 收敛到真实量级，而在这期间该实例会被误判为"TPOT 极低"。
			s.EWMATPOTMS = tpotMS
		} else {
			s.EWMATPOTMS = alpha*tpotMS + (1-alpha)*s.EWMATPOTMS
		}
		s.EWMATPOTSamples++
		s.LastDecodeSampleAt = time.Now()
		s.LastSampleAt = time.Now()
	}

	// --- 长请求占比 EWMA ---
	if completionTokens > 0 {
		threshold := in.longOutputTokens
		if threshold <= 0 {
			threshold = DefaultLongOutputTokens
		}
		var sample float64
		if completionTokens >= threshold {
			sample = 1
		}
		if s.LongRequestSamples == 0 {
			s.LongRequestRatio = sample
		} else {
			s.LongRequestRatio = alpha*sample + (1-alpha)*s.LongRequestRatio
		}
		s.LongRequestSamples++
		s.LastSampleAt = time.Now()
	}

	s.UpdatedAt = time.Now()
}

// OnRequestDecodeUnit 是 OnRequestDecode 的**单位修正版**：除了原有的两项
// 观测（TPOT EWMA、长请求占比），额外把块口径的瞬时 TPOT 折算成
// **毫秒/输出 Token**，写入 InstantTPOTTokenMS 一族。
//
// # 它修的是什么
//
// `Signals.InstantTPOTMS` 的单位是**毫秒/输出块**，而块大小由后端决定
// （本机 Mock 是 `step = len(runes)/completionTokens + 1`），逐档相差约
// 10 倍 ⇒ **同一个实例、同一时刻的瞬时 TPOT 取决于在跑的是哪一档请求**。
// `estimated_completion` 把它当首选信号，于是排序键本身带上了档位尺度。
//
// **既有信号的语义一字未改**：`estimated_completion` 之外的策略一次都不读
// 新字段；读新字段的那条路只在它**有效**时才用（见 M7 的 pickInstantTPOT），
// 因此拿不到 usage 也不会退化。
//
// # 折算口径
//
//	实测：factor = 本次已生成块数 / (输出 Token 数 − 1)   ← 流末 usage 给出
//	折算：factor = fallbackTokensPerChunk 的倒数            ← 配置给出，标记 Derived
//
// generatedChunks 与 completionTokens 都 > 0 且 completionTokens > 1 时走实测；
// 否则若 fallbackTokensPerChunk > 0 走折算；两者都不成立时**不写新信号**
// （把未知当成 0 会让该实例看起来"每 Token 零耗时"，方向危险）。
func (in *Instance) OnRequestDecodeUnit(
	alpha float64,
	tpotMS float64,
	completionTokens int,
	generatedChunks int64,
	fallbackTokensPerChunk float64,
) {
	// 先跑原有的两项观测：单位修正**不改**既有口径，只是在它之上多记一份。
	in.OnRequestDecode(alpha, tpotMS, completionTokens)

	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	in.mu.Lock()
	defer in.mu.Unlock()
	s := &in.signals

	// 块口径的瞬时值必须存在且新鲜，否则没有可折算的源。
	if s.InstantTPOTSamples <= 0 || s.InstantTPOTMS <= 0 {
		return
	}

	blockTPOT := s.InstantTPOTMS
	factor := 0.0
	derived := false
	switch {
	case completionTokens > 1 && generatedChunks > 0:
		// 实测：块/Token 比值。
		factor = float64(generatedChunks) / float64(completionTokens-1)
	case fallbackTokensPerChunk > 0:
		// 折算：假定 1 个块 = fallbackTokensPerChunk 个 Token ⇒
		// 毫秒/Token = 毫秒/块 × (块/Token) = 毫秒/块 ÷ fallbackTokensPerChunk。
		if fallbackTokensPerChunk > 0 {
			factor = 1.0 / fallbackTokensPerChunk
			derived = true
		}
	}
	if factor <= 0 {
		return
	}

	tokenTPOT := blockTPOT * factor
	if tokenTPOT <= 0 {
		return
	}
	if s.InstantTPOTTokenSamples == 0 {
		// 首个样本直接作初值，与其余四路 EWMA 的处理一致。
		s.InstantTPOTTokenMS = tokenTPOT
	} else {
		s.InstantTPOTTokenMS = alpha*tokenTPOT + (1-alpha)*s.InstantTPOTTokenMS
	}
	s.InstantTPOTTokenSamples++
	s.InstantTPOTTokenAt = time.Now()
	// Derived 表示**本次样本**是否来自折算；它是"这一个样本的可信度"，
	// 不是"整条序列的可信度"（序列里混着两种样本时，最后一次为准）。
	s.InstantTPOTTokenDerived = derived
	s.UpdatedAt = time.Now()
}

// ResetForTest 复位实例的全部运行状态：在途计数、EWMA、熔断、统计。//
// 为什么需要它：
//
//  1. **对照实验要求每轮从同一状态开始**。若上一轮把某个实例的 EWMA
//     推高或触发过熔断，下一轮的测量就不是从同一基线出发，两轮不可比。
//     实测中出现过连续多轮测量时第 2/3 轮崩溃的情况。
//
//  2. **在途计数一旦泄漏就无法自愈**。`OnRequestStart` 与 `OnRequestEnd`
//     必须严格配对；若某个异常路径漏掉了 OnRequestEnd，计数会永久偏高，
//     进而让公平份额门控认为该实例"已超额"，把它长期排除在候选之外——
//     表现为所有流量都涌向另一个实例。
//
// 它是运维与实验工具，不是正常请求路径的一部分。
func (in *Instance) ResetForTest() {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.signals = Signals{UpdatedAt: time.Now()}
	in.healthy = true
	in.breaker = BreakerClosed
	in.consecutiveFailures = 0
	in.consecutiveSuccesses = 0
	in.openedAt = time.Time{}
	in.lastProbeErr = ""
	in.totalRequests = 0
	in.totalFailures = 0
}

// InFlightLeakCheck 返回当前在途计数，供自检接口判断是否发生泄漏。
//
// 正常情况下，一个长时间没有新请求的实例，其在途计数应当回到 0。
// 若长时间保持非 0，说明有 OnRequestEnd 没有被调用。
func (in *Instance) InFlightLeakCheck() int64 {
	return in.InFlight()
}

// InFlight 返回**实时**的在途请求数。
//
// 与 Snapshot().Signals.Concurrency 的区别：后者是快照值，可能已经过期。
// 准入控制（并发上限判断）必须用实时值——一批并发决策若都基于同一份
// 过期快照，会一起选中同一个实例，把该实例瞬间压到上限之上。
func (in *Instance) InFlight() int64 {
	in.mu.RLock()
	defer in.mu.RUnlock()
	return in.signals.Concurrency
}

// SetLastSampleAtForTest 仅供测试使用：手动设置最后采样时间，
// 用于构造"信号陈旧"这一在真实场景中需要等待数十秒才能出现的状态。
func (in *Instance) SetLastSampleAtForTest(at time.Time) {
	in.mu.Lock()
	in.signals.LastSampleAt = at
	in.mu.Unlock()
}

// SetLastDecodeSampleAtForTest 仅供测试使用：手动设置最后 **decode 样本** 时刻。
//
// 与 SetLastSampleAtForTest 分开的理由与字段本身一致：TTFT 与 TPOT 的
// 新鲜度必须能独立构造，否则"非流式流量刷新了 LastSampleAt、
// 使陈旧 TPOT 看起来新鲜"这条缺陷就无法在测试里复现。
func (in *Instance) SetLastDecodeSampleAtForTest(at time.Time) {
	in.mu.Lock()
	in.signals.LastDecodeSampleAt = at
	in.mu.Unlock()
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

// ---- 健康与熔断 ----

// BreakerConfig 是熔断器的阈值配置。
type BreakerConfig struct {
	// FailureThreshold 是连续失败多少次后打开熔断。
	FailureThreshold int
	// SuccessThreshold 是半开状态下连续成功多少次后完全关闭熔断。
	SuccessThreshold int
	// Cooldown 是熔断打开后保持多久才允许进入半开探测。
	Cooldown time.Duration
}

// DefaultBreakerConfig 返回一组保守的默认阈值。
//
// 取值理由：参与竞评的环境里单次推理失败往往意味着节点真的有问题，
// 因此 3 次连续失败即熔断；冷却 10 秒既不会让故障节点长期占用候选集，
// 也不会因为一次网络抖动就长时间摘除一个健康节点。
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		FailureThreshold: 3,
		SuccessThreshold: 2,
		Cooldown:         10 * time.Second,
	}
}

// MarkProbeSuccess 记录一次主动探测成功。
func (in *Instance) MarkProbeSuccess(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.healthy = true
	in.lastProbeErr = ""
	in.consecutiveFailures = 0

	switch in.breaker {
	case BreakerHalfOpen:
		in.consecutiveSuccesses++
		if in.consecutiveSuccesses >= cfg.SuccessThreshold {
			in.breaker = BreakerClosed
			in.consecutiveSuccesses = 0
		}
	case BreakerOpen:
		// 冷却期内的成功探测不影响状态，等待 cooldown 到期。
	default:
		in.consecutiveSuccesses = 0
	}
}

// MarkProbeFailure 记录一次主动探测失败。
func (in *Instance) MarkProbeFailure(cfg BreakerConfig, reason string) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.healthy = false
	in.lastProbeErr = reason
	in.consecutiveFailures++
	in.consecutiveSuccesses = 0

	if in.breaker != BreakerOpen && in.consecutiveFailures >= cfg.FailureThreshold {
		in.breaker = BreakerOpen
		in.openedAt = time.Now()
	}
}

// MarkRequestFailure 记录一次业务请求失败（被动熔断依据）。
//
// 与探测失败的区别：业务失败率上升比探测失败更早、更真实地反映问题，
// 但单次业务失败可能只是某个超大请求超时，因此这里用更高的阈值。
func (in *Instance) MarkRequestFailure(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.consecutiveFailures++
	in.consecutiveSuccesses = 0
	if in.breaker != BreakerOpen && in.consecutiveFailures >= cfg.FailureThreshold {
		in.breaker = BreakerOpen
		in.openedAt = time.Now()
	}
}

// MarkRequestSuccess 记录一次业务请求成功。
func (in *Instance) MarkRequestSuccess(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.consecutiveFailures = 0
	switch in.breaker {
	case BreakerHalfOpen:
		in.consecutiveSuccesses++
		if in.consecutiveSuccesses >= cfg.SuccessThreshold {
			in.breaker = BreakerClosed
			in.consecutiveSuccesses = 0
			in.healthy = true
		}
	case BreakerOpen:
		// 已打开状态下不放行请求，不会走到这里。
	default:
		in.healthy = true
	}
}

// OnRequestEndCanceled 记录一次"客户端主动取消"的请求结束。
//
// 这类请求既不是成功也不是失败，因此它**只释放在途计数**，
// 不碰延迟 EWMA、不碰错误率 EWMA、也不给熔断器投票。
//
// 为什么不能算失败（这是实测暴露出来的真实缺陷）：
//
//	上游请求的 context 直接派生自 HTTP 请求的 context，
//	客户端一旦断开，正在等待响应的上游调用就会以 context canceled
//	失败返回。若把它记成后端失败，那么**每按一次停止按钮、
//	每关一个页面、每压测一轮收尾**，都会给后端投一票失败。
//	熔断阈值是连续 3 次失败——也就是说连按三次停止就能把一个
//	完全健康的后端摘除 10 秒。
//
// 实测证据（23 req/s 开环压测，两个参数完全一致的后端）：
//
//	第 3 秒 mock-b 的熔断被打开，此后 11 秒它收到 0 个请求，
//	全部流量压向 mock-a；P99 从 450ms 恶化到 925ms，
//	累计分布 70/30，且下一次收尾轮到另一个实例，倾斜方向来回翻转。
//	日志里对应的是成片的
//	`error="请求上游失败: Post ...: context canceled" status=502`。
//
// 为什么也不能算成功：后端可能正处于故障中（客户端等不到响应才主动
// 断开）。把取消记成成功，会让半开状态下的熔断器被一串"取消"关闭，
// 掩盖真实故障。因此这里保持严格中立。
func (in *Instance) OnRequestEndCanceled() {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.signals.Concurrency > 0 {
		in.signals.Concurrency--
	}
}

// TryHalfOpen 在冷却期结束后把熔断器推进到半开状态。
// 返回 true 表示本次调用成功切换到半开（调用方应放行少量探测请求）。
func (in *Instance) TryHalfOpen(cfg BreakerConfig) bool {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.breaker != BreakerOpen {
		return false
	}
	if time.Since(in.openedAt) < cfg.Cooldown {
		return false
	}
	in.breaker = BreakerHalfOpen
	in.consecutiveSuccesses = 0
	return true
}

// ForceOpen 手动摘除实例，供管理接口与故障演练使用。
func (in *Instance) ForceOpen() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.breaker = BreakerOpen
	in.openedAt = time.Now()
	in.healthy = false
	in.lastProbeErr = "被管理接口手动摘除"
}

// ForceHealthy 手动恢复实例。
func (in *Instance) ForceHealthy() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.breaker = BreakerClosed
	in.healthy = true
	in.consecutiveFailures = 0
	in.consecutiveSuccesses = 0
	in.lastProbeErr = ""
}

// ---- 集群级统计 ----

// ClusterStats 是某模型的集群级统计，用于给新节点提供合理的初值。
type ClusterStats struct {
	// MedianTTFTMS 是各实例 EWMA TTFT 的中位数。
	MedianTTFTMS float64
	// MedianTPOTMS 是各实例 EWMA TPOT 的中位数（毫秒），口径与 MedianTTFTMS 一致。
	//
	// 存在的理由与 TTFT 完全相同：一个还没有任何 decode 观测的实例，
	// 它的 EWMATPOTMS 是 0，若直接参与打分就会被读成"每 Token 零耗时"，
	// 也就是"无限快"，从而把全部长输出请求吸过去。用集群中位数给它一个
	// 合理的起点，才能让它以平均水平先参与竞争。
	//
	// 只统计 EWMATPOTSamples > 0 的实例；一个都没有时为 0，
	// 调用方（M7）据此按"不确定"处理，而不是按 0 处理。
	MedianTPOTMS float64
	// MaxConcurrency 是各实例当前并发的最大值，用于归一化。
	MaxConcurrency int64
	// TotalConcurrency 是集群当前在途请求总数。
	//
	// 用于计算"某个实例占了多大比例"——这是公平份额门控的输入。
	// 只看单实例的绝对值无法判断它是否被倾斜：5 个在途在两个实例间
	// 是均衡的，但集中在一个实例上就是倾斜。
	TotalConcurrency int64
	// InstanceCount 是实例总数。
	InstanceCount int
	// HealthyCount 是健康实例数。
	HealthyCount int
}

// Stats 计算某模型的集群统计。
//
// 为什么要用中位数给新节点做初值：新节点没有任何历史样本，
// 若把它的 EWMA TTFT 当作 0，它会被判定为"最快节点"而瞬间吸走全部流量
// （这就是冷启动偏置）。用集群中位数可以让新节点先以平均水平参与竞争。
func (r *Registry) Stats(model string) ClusterStats {
	return StatsFromViews(r.Instances(model))
}

// StatsFromViews 用调用方已经持有的实例快照计算集群统计。
// Pick 刚调用过 Instances，再调 Stats 会把同一批实例连同 RecentTPOTMS 窗口再复制一遍。
// 数字与对这批快照调用 Stats 相同：健康数、并发和中位数都只来自这些视图。
func StatsFromViews(views []InstanceView) ClusterStats {
	stats := ClusterStats{InstanceCount: len(views)}
	var ttfts []float64
	var tpots []float64
	for _, v := range views {
		if v.Healthy && v.Breaker != BreakerOpen {
			stats.HealthyCount++
		}
		if v.Signals.EWMASamples > 0 {
			ttfts = append(ttfts, v.Signals.EWMATTFTMS)
		}
		// TPOT 中位数只用**有 decode 样本**的实例估计。
		// 混入"样本数为 0、EWMA 恰为 0"的实例会把中位数拉低，
		// 让整个集群的 TPOT 基准失真——这与 TTFT 侧的处理同源。
		if v.Signals.EWMATPOTSamples > 0 {
			tpots = append(tpots, v.Signals.EWMATPOTMS)
		}
		if v.Signals.Concurrency > stats.MaxConcurrency {
			stats.MaxConcurrency = v.Signals.Concurrency
		}
		// 在途总数用于公平份额计算。只统计健康实例：
		// 不健康实例的在途请求不计入分母，否则会人为抬高"公平份额"，
		// 让健康实例的占比显得更低，从而失去约束作用。
		if v.Healthy && v.Breaker != BreakerOpen {
			stats.TotalConcurrency += v.Signals.Concurrency
		}
	}

	if len(ttfts) > 0 {
		stats.MedianTTFTMS = median(ttfts)
	}
	if len(tpots) > 0 {
		stats.MedianTPOTMS = median(tpots)
	}
	return stats
}

// median 计算中位数（不修改入参切片顺序）。
func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := make([]float64, len(xs))
	copy(cp, xs)
	// 插入排序：实例数量级很小（个位到几十），比 sort.Slice 更省开销。
	for i := 1; i < len(cp); i++ {
		v := cp[i]
		j := i - 1
		for j >= 0 && cp[j] > v {
			cp[j+1] = cp[j]
			j--
		}
		cp[j+1] = v
	}
	n := len(cp)
	if n%2 == 1 {
		return cp[n/2]
	}
	return (cp[n/2-1] + cp[n/2]) / 2
}

// EWMAAlpha 返回配置的平滑系数。
func (r *Registry) EWMAAlpha() float64 { return r.ewmaAlpha }

// ParsePrometheusMetric 从 Prometheus 文本格式中解析指定指标的值。
//
// 之所以自己写解析而不是引入 prometheus/common/expfmt：网关只需要读几个
// gauge 值，为此引入一个较大的依赖并不划算；而且真机与 Mock 的指标格式
// 都是标准文本格式，几十行解析足够，且便于按需容忍标签顺序变化。
//
// 返回匹配到的第一条指标的值；找不到或解析失败时 ok 为 false，
// 由调用方决定是否把该信号标记为无效（而不是当成 0）。
func ParsePrometheusMetric(body string, metricName string, labelFilters map[string]string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, value, ok := splitMetricLine(line)
		if !ok || name != metricName {
			continue
		}
		if !labelsMatch(labels, labelFilters) {
			continue
		}
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		return f, true
	}
	return 0, false
}

// splitMetricLine 解析 "name{a="b",c="d"} 1.23" 形式的一行。
func splitMetricLine(line string) (name string, labels map[string]string, value string, ok bool) {
	labels = map[string]string{}

	// 分离指标名与标签段。
	nameEnd := strings.IndexByte(line, '{')
	if nameEnd < 0 {
		// 无标签形式：name value
		parts := strings.Fields(line)
		if len(parts) < 2 {
			return "", nil, "", false
		}
		return parts[0], labels, parts[1], true
	}

	name = line[:nameEnd]
	rest := line[nameEnd+1:]

	closeIdx := strings.IndexByte(rest, '}')
	if closeIdx < 0 {
		return "", nil, "", false
	}
	labelStr := rest[:closeIdx]
	after := strings.TrimSpace(rest[closeIdx+1:])

	fields := strings.Fields(after)
	if len(fields) < 1 {
		return "", nil, "", false
	}
	value = fields[0]

	// 解析标签对。这里用简单的状态机而不是按逗号切分，
	// 因为标签值里可能包含逗号（例如某些带描述信息的标签）。
	i := 0
	for i < len(labelStr) {
		eq := strings.IndexByte(labelStr[i:], '=')
		if eq < 0 {
			break
		}
		eq += i
		key := strings.TrimSpace(labelStr[i:eq])
		if eq+1 >= len(labelStr) || labelStr[eq+1] != '"' {
			break
		}
		j := eq + 2
		var sb strings.Builder
		for j < len(labelStr) {
			c := labelStr[j]
			if c == '\\' && j+1 < len(labelStr) {
				sb.WriteByte(labelStr[j+1])
				j += 2
				continue
			}
			if c == '"' {
				break
			}
			sb.WriteByte(c)
			j++
		}
		labels[key] = sb.String()
		// 跳到下一个标签对的起点。
		comma := strings.IndexByte(labelStr[j:], ',')
		if comma < 0 {
			break
		}
		i = j + comma + 1
		for i < len(labelStr) && labelStr[i] == ' ' {
			i++
		}
	}
	return name, labels, value, true
}

// labelsMatch 判断解析出的标签是否包含全部期望的过滤条件。
func labelsMatch(labels, filters map[string]string) bool {
	for k, want := range filters {
		if labels[k] != want {
			return false
		}
	}
	return true
}

// String 便于日志输出实例状态。
func (v InstanceView) String() string {
	return fmt.Sprintf("%s(model=%s healthy=%v breaker=%s inflight=%d ttft=%.1fms err=%.3f)",
		v.ID, v.Model, v.Healthy, v.Breaker, v.Signals.Concurrency,
		v.Signals.EWMATTFTMS, v.Signals.EWMAErrorRate)
}

// WithElapsed 返回信号距今的时长，用于判断数据新鲜度。
func (s Signals) WithElapsed() time.Duration { return time.Since(s.UpdatedAt) }
