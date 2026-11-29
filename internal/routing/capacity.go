// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 容量感知评分——把"已有工作量"与"后端实际消化速度"分开计量，
//       以 work / capacity × kv_pressure_penalty 取代加权成本作为选点准则，
//       并把 KV 压力到临界值的实例硬过滤剔除。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 权重、阈值、吞吐估计参数一律来自 Config（M0），不得硬编码。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"math"
	"sort"
)

// ---------------------------------------------------------------- 策略名

// StrategyCapacityAware 是新增的「容量感知评分」策略名。
//
// 它是第 7 项改造的总开关：只有把 `routing.strategy` 显式配成它，
// 本文件的一切逻辑才参与决策。缺省（weighted_cost）与
// estimated_completion 两条路径**完全不读** CapacityConfig，
// 因此 OFF 面的选点与成本分与引入本项之前逐位一致。
//
// 取值必须与 M0 的 `RoutingStrategyCapacityAware` 一致：本模块不 import
// 配置包（为了能独立测试），两者由 docs/interfaces/routing.md 与
// docs/interfaces/config.md 共同冻结。
const StrategyCapacityAware = "capacity_aware"

// 容量感知评分的策略标签取值（写入 Decision.Strategy 与 M2 的 strategy 标签）。
const (
	// strategyLowestCapacity 是主路径：取 work/capacity 最小者。
	strategyLowestCapacity = "lowest_capacity_pressure"
	// strategyCapacityTie 是 tie 路径：分差在 epsilon 内按优势加权随机。
	strategyCapacityTie = "capacity_tie_break_weighted_random"
)

// ---------------------------------------------------------------- 配置

// CapacityConfig 是容量感知评分的配置，全部来自 M0 的 `routing.capacity`。
//
// **本结构没有 Enabled 开关**：开关就是 `routing.strategy: capacity_aware`
// 本身。理由与 estimated_completion 一致——"用哪套准则选点"这件事必须在
// 配置里可见且只有一个真相来源；再给一个 enabled 会让
// "strategy=capacity_aware 但 enabled=false 时按什么选" 变成无法回答的问题。
type CapacityConfig struct {
	// QueueWeight 是"后端等待队列长度"在 work 里的权重。
	//
	// 为什么要把它与 running 分开计量：等待中的请求还没有开始吃 decode
	// 资源，但它已经决定了"新请求要排多久"。取 1.0 表示"一个等待中的请求
	// 与一个正在跑的请求同等昂贵"——这是保守方向（宁可高估等待成本）。
	QueueWeight float64

	// TokenWeight 是"在途 Token 工作量"折算成"等价请求数"的系数，
	// 与 TargetTokens 一起使用：
	//
	//	等价请求数 = TokenWeight × inflight_tokens / target_tokens
	//
	// 为什么需要它：一条 1024 Token 的请求与一条 32 Token 的请求对实例的
	// 占用差一个数量级，只数请求数会让长请求被系统性低估。
	TokenWeight float64

	// TargetTokens 是上面那个折算的归一化基准（Token 数）。
	//
	// 取 2048：它表达"一个典型请求的输出工作量量级"，与
	// `overload.token_budget_per_instance` 的默认值同量级。
	TargetTokens float64

	// KVPenaltySlope 是 KV 压力的**软惩罚**斜率。
	//
	//	kv_pressure_penalty = 1 + KVPenaltySlope × min(1, kv_usage / KVPressureThreshold)
	//
	// 也就是说：KV 越接近临界值，同一个 work/capacity 越贵，
	// 但**不到临界值就不剔除**。到临界值由 KVPressureThreshold 的硬过滤负责。
	// 取 1.0 表示"贴着临界值时分数翻倍"。
	KVPenaltySlope float64

	// KVPressureThreshold 是 KV Cache 使用率的**硬过滤**阈值（0~1）。
	//
	// 到该值即把实例移出候选集（`ReasonKVPressure`），而不是在混合评分里
	// 轻微扣分。理由：混合评分只能"少选"它，只要它的分数仍是全场最低，
	// 流量终究会灌进去——而 KV 打满之后的代价不是"慢一点"，是
	// 抢占/驱逐导致的雪崩。0 表示不启用这条硬过滤。
	KVPressureThreshold float64

	// KVPressureExitThreshold 是硬过滤的**恢复**阈值（0~1），必须小于进入阈值。
	//
	// 迟滞是必须的：KV 使用率天然在阈值附近抖动，单阈值会让实例在
	// "剔除↔放行"之间反复翻转，表现为流量在两个实例间来回跳、P99 反而变差。
	// 这正是三级过载门成对给出进入/恢复阈值的同一条理由。
	KVPressureExitThreshold float64

	// ThroughputAlpha 是实时吞吐估计的 EWMA 系数（0~1）。
	ThroughputAlpha float64

	// ThroughputTTLMS 是"上一次有效吞吐"的保鲜期（毫秒）。
	//
	// **无新样本时保留上一次有效值**，只在超过本期限后才允许回退到集群
	// 中位数。理由（第 7 项明确要求）：立刻回退到集群平均值会让选点在样本
	// 稀疏时抖动——一批请求里前几个用旧值、后面几个用中位数，同一批决策
	// 的排序基准就不一致了。0 表示永不过期（永远沿用上一次有效值）。
	ThroughputTTLMS int

	// MinThroughput 是吞吐的物理下界（Token/秒），用于防止除零。
	//
	// 走到它说明"该实例既没有自己的样本、集群也没有中位数"（网关冷启动）。
	// 取 1.0：一个 1 Token/秒的实例看起来极慢，因此会被排在最后——
	// 这是安全方向；取一个大值会让完全不了解的实例看起来很快并吸走流量。
	MinThroughput float64

	// TieEpsilon 是容量感知模式下的 tie 阈值覆盖值。
	//
	// 0 表示沿用 `routing.tie_epsilon`（默认 0.02）。配成正数时**取代**它。
	//
	// 为什么要收窄：work/capacity 的量纲与归一化成本分不同，同一个 0.02
	// 在两种量纲下的含义不同；更关键的是，0.02 在 work/capacity 上足以把
	// 一个明显更忙的实例拉进抽签池，于是"明明有更空的节点，请求却被随机
	// 打到了忙节点上"。默认建议值 0.002（比基础值窄一个数量级）。
	TieEpsilon float64

	// ---- 评分的扩展项（规范 §一 的完整公式）----
	//
	//	score = work / capacity × kv_pressure_penalty
	//	      + beta  × (p95_tpot_ms / P95TPOTNormalizeMS)
	//	      + gamma × (queue_wait_ms / QueueWaitNormalizeMS)
	//	      + uncertainty_weight × (1 − confidence)
	//
	// **三项默认全为 0**，因此不配置时公式退化成纯 `work/capacity×kv_penalty`，
	// 与引入它们之前逐位一致。
	//
	// 为什么要把后两项**归一化**（除以一个可配的参考量）再相加：`work/capacity`
	// 是无量纲的比值（量级 0~几），而 p95 TPOT 是毫秒（量级 10）、
	// 排队等待是毫秒（量级 10^3）。直接相加等于"用排队等待的绝对量级压死
	// 其余全部因子"，权重就失去了可调性——无论怎么调 beta，它都不起眼。
	// 归一化之后每一项都落在可比较的量级上，权重才真的可调。

	// BetaP95TPOT 是尾 TPOT 项的权重。0 = 关闭（默认）。
	//
	// 与 `work/capacity` 的分工：后者看**平均**消化速度，本项看**尾部**。
	// 一个平均很快但尾延迟抖动的实例，对 P99 目标的害处比 work/capacity
	// 能表达的更大——这正是必须把分位数与均值分开统计的理由。
	BetaP95TPOT float64 `yaml:"beta_p95_tpot"`

	// P95TPOTNormalizeMS 是尾 TPOT 项的归一化参考（毫秒）。
	// 0 = 用默认 50（与 `tpot_normalize_ms` 的默认值一致）。
	P95TPOTNormalizeMS float64 `yaml:"p95_tpot_normalize_ms"`

	// GammaQueueWait 是预测排队等待项的权重。0 = 关闭（默认）。
	GammaQueueWait float64 `yaml:"gamma_queue_wait"`

	// QueueWaitNormalizeMS 是排队等待项的归一化参考（毫秒）。0 = 用默认 1000。
	QueueWaitNormalizeMS float64 `yaml:"queue_wait_normalize_ms"`

	// UncertaintyWeight 是**不确定度惩罚**的权重。0 = 关闭（默认）。
	//
	// 它惩罚"我们不了解这个实例"：吞吐来源为 `last` / `cluster` / `min`
	// （即本次没有它自己的新样本）时给一点额外成本，让"有实测信号的实例"
	// 在同等 work 下优先于"靠兜底值参与竞争"的实例。
	//
	// 为什么要它：`work/capacity` 对两个实例都可能算出**恰好相同**的分数
	// （例如两台都还在用集群中位数兜底），此时选点退化成 tie 抽签，而抽签
	// 会把流量引向一个我们其实还没观测过的实例。惩罚很小（默认量级 2%），
	// 只用于打破这种等价，不参与正常的负载权衡——与 `ExplorationBonus`
	// 的定位相同（后者解决"失宠闭环"，本项解决"未知等于已知"）。
	UncertaintyWeight float64 `yaml:"uncertainty_weight"`
}

// 容量感知评分的默认参数。
//
// 与 Overload / OutputPools / Queue 同一约定：默认值只能由本模块的
// Default*() 给出（铁律 6），M0 的 YAML 只表达"配置里写没写"（0 = 未配置）。
const (
	// DefaultCapacityQueueWeight 是等待队列长度在 work 里的默认权重。
	DefaultCapacityQueueWeight = 1.0
	// DefaultCapacityTokenWeight 是在途 Token 折算的默认系数。
	DefaultCapacityTokenWeight = 1.0
	// DefaultCapacityTargetTokens 是 Token 折算的默认归一化基准。
	DefaultCapacityTargetTokens = 2048.0
	// DefaultCapacityKVPenaltySlope 是 KV 软惩罚的默认斜率。
	DefaultCapacityKVPenaltySlope = 1.0
	// DefaultCapacityKVPressureThreshold 是 KV 硬过滤的默认进入阈值。
	//
	// 取 0.90，与 `overload.kv_cache_threshold` 的默认值一致：同一个系统里
	// 不应该有两个互相矛盾的"KV 快满了"的定义。
	DefaultCapacityKVPressureThreshold = 0.90
	// DefaultCapacityKVPressureExitThreshold 是 KV 硬过滤的默认恢复阈值。
	//
	// 取 0.80，与 overload.kv_cache_exit_ratio 的默认值一致。
	DefaultCapacityKVPressureExitThreshold = 0.80
	// DefaultCapacityThroughputAlpha 是实时吞吐 EWMA 的默认系数。
	//
	// 与 routing.ewma_alpha 的默认值一致：同一个系统里的平滑口径应当统一，
	// 否则"TTFT 与吞吐谁更抖"这类比较没有意义。
	DefaultCapacityThroughputAlpha = 0.2
	// DefaultCapacityThroughputTTLMS 是"上一次有效吞吐"的默认保鲜期。
	//
	// 取 10000：长请求的进度窗口间隔在 500ms 量级，10 秒相当于放弃
	// 20 个窗口之后才认为该值不可信。取得太小等于"每批请求都回退到集群
	// 中位数"——那正是本项明确要避免的抖动来源。
	DefaultCapacityThroughputTTLMS = 10000
	// DefaultCapacityMinThroughput 是吞吐的默认物理下界（Token/秒）。
	DefaultCapacityMinThroughput = 1.0
	// DefaultCapacityTieEpsilon 是容量感知模式下建议的 tie 阈值。
	//
	// 取 0.002：比 `routing.tie_epsilon` 的基础值 0.02 窄一个数量级。
	// 目的见 CapacityConfig.TieEpsilon——减少"随机把请求打到更忙的实例上"。
	DefaultCapacityTieEpsilon = 0.002

	// DefaultP95TPOTNormalizeMS 是尾 TPOT 项的默认归一化参考（毫秒）。
	//
	// 取 50，与 `routing.tpot_normalize_ms` 的默认值一致：同一个系统里
	// 不应该有两个互相矛盾的 TPOT 量级定义。
	DefaultP95TPOTNormalizeMS = 50.0
	// DefaultQueueWaitNormalizeMS 是排队等待项的默认归一化参考（毫秒）。
	//
	// 取 1000：与实测端到端耗时的量级同阶（P99 约 1 秒）。取太小会让
	// 这一项在正常负载下就饱和，取太大则永远不起作用。
	DefaultQueueWaitNormalizeMS = 1000.0
)

// percentileOf 返回样本序列的 q 分位（q ∈ (0,1]，线性插值）。
//
// 为什么自己算而不是用现成的分位数库：输入是 M4 的 `RecentTPOTMS` 环形
// 窗口（长度由 `routing.progress.tpot_window` 给出，默认 8），**样本极少**。
// 少样本下高阶分位数估计量之间的差异很大，因此这里把口径写死成"排序后
// 线性插值"并显式文档化，而不是引入一个内部口径不可见的实现。
//
// 空序列返回 0（调用方据此按"无信号"处理，不得当成 0 参与评分）。
func percentileOf(xs []float64, q float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	if q <= 0 {
		q = 0
	}
	if q > 1 {
		q = 1
	}
	sorted := make([]float64, len(xs))
	copy(sorted, xs)
	sort.Float64s(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := q * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

// uncertaintyPenalty 返回"我们不了解这个实例"的惩罚（≥0）。
//
// 判据是本次吞吐取值的**来源**，而不是某个连续量：
//
//	fresh   本次收到了它自己的新样本          → confidence 1.00
//	last    沿用上一次有效值（尚未超期）      → confidence 0.75
//	cluster 用的是集群中位数兜底              → confidence 0.25
//	min     连集群基准都没有（冷启动）        → confidence 0.00
//
// 为什么把 `last` 给较高的置信度：它虽然不是本次观测，但**是该实例自己的
// 实测值**，比集群中位数更贴近它的真实速度。而 `cluster` / `min` 是
// "用别人的速度参与竞争"，最需要被惩罚。
//
// 权重为 0 时返回**精确的 0**（常量），保证关闭时分数逐位不变。
func uncertaintyPenalty(source string, weight float64) float64 {
	if weight <= 0 {
		return 0
	}
	confidence := 0.0
	switch source {
	case "fresh":
		confidence = 1.00
	case "last":
		confidence = 0.75
	case "cluster":
		confidence = 0.25
	default:
		confidence = 0.0
	}
	penalty := weight * (1 - confidence)
	if penalty < 0 {
		return 0
	}
	return penalty
}

// DefaultCapacityConfig 返回容量感知评分的默认参数。
//
// 注意：本函数的返回值**不会**在任何未显式启用 capacity_aware 的部署里
// 被读到，因此它不改变任何既有行为。
func DefaultCapacityConfig() CapacityConfig {
	return CapacityConfig{
		QueueWeight:             DefaultCapacityQueueWeight,
		TokenWeight:             DefaultCapacityTokenWeight,
		TargetTokens:            DefaultCapacityTargetTokens,
		KVPenaltySlope:          DefaultCapacityKVPenaltySlope,
		KVPressureThreshold:     DefaultCapacityKVPressureThreshold,
		KVPressureExitThreshold: DefaultCapacityKVPressureExitThreshold,
		ThroughputAlpha:         DefaultCapacityThroughputAlpha,
		ThroughputTTLMS:         DefaultCapacityThroughputTTLMS,
		MinThroughput:           DefaultCapacityMinThroughput,
		TieEpsilon:              DefaultCapacityTieEpsilon,
		// 扩展项**默认全为 0（关闭）**：不配置时评分公式退化成
		// `work/capacity × kv_penalty`，与引入扩展项之前逐位一致。
		// 归一化参考给出非 0 默认值无妨——权重为 0 时它们不参与任何计算。
		P95TPOTNormalizeMS:   DefaultP95TPOTNormalizeMS,
		QueueWaitNormalizeMS: DefaultQueueWaitNormalizeMS,
	}
}

// normalizeCapacityConfig 把"配置里没写"（0 值）的参数替换成默认值。
//
// 逐字段兜底，理由与 normalizeOverloadConfig / normalizeQueueConfig 相同：
// 只配了 KV 阈值的部署不应该因此丢掉吞吐估计的全部参数。
//
// 两个例外必须保留 0 的语义：
//   - KVPressureThreshold 为 0 表示"不启用 KV 硬过滤"（这是有意义的取值，
//     不是"未配置"）；
//   - TieEpsilon 为 0 表示"沿用 routing.tie_epsilon"。
func normalizeCapacityConfig(c CapacityConfig) CapacityConfig {
	d := DefaultCapacityConfig()
	if c.QueueWeight < 0 || math.IsNaN(c.QueueWeight) || math.IsInf(c.QueueWeight, 0) {
		c.QueueWeight = d.QueueWeight
	}
	if c.QueueWeight == 0 {
		c.QueueWeight = d.QueueWeight
	}
	if c.TokenWeight < 0 || math.IsNaN(c.TokenWeight) || math.IsInf(c.TokenWeight, 0) {
		c.TokenWeight = d.TokenWeight
	}
	if c.TokenWeight == 0 {
		c.TokenWeight = d.TokenWeight
	}
	if c.TargetTokens <= 0 {
		c.TargetTokens = d.TargetTokens
	}
	if c.KVPenaltySlope < 0 {
		c.KVPenaltySlope = d.KVPenaltySlope
	}
	if c.KVPressureThreshold < 0 {
		c.KVPressureThreshold = d.KVPressureThreshold
	}
	// 恢复阈值必须严格小于进入阈值，否则迟滞失效（与过载门的校验同一条要求）。
	// 这里收敛到默认值而不是报错：直接构造 Config 的调用方（测试、嵌入式使用）
	// 绕过了 M0 的校验，而一个配反的迟滞会让实例在阈值附近反复翻转。
	if c.KVPressureThreshold > 0 {
		if c.KVPressureExitThreshold <= 0 || c.KVPressureExitThreshold >= c.KVPressureThreshold {
			c.KVPressureExitThreshold = d.KVPressureExitThreshold
			if c.KVPressureExitThreshold >= c.KVPressureThreshold {
				// 进入阈值被配得很低（例如 0.5）时，默认的 0.80 反而高于它。
				// 此时按"进入阈值的一半"给恢复阈值，保证迟滞一定成立。
				c.KVPressureExitThreshold = c.KVPressureThreshold / 2
			}
		}
	} else if c.KVPressureExitThreshold < 0 {
		c.KVPressureExitThreshold = 0
	}
	if c.ThroughputAlpha <= 0 || c.ThroughputAlpha > 1 {
		c.ThroughputAlpha = d.ThroughputAlpha
	}
	if c.ThroughputTTLMS < 0 {
		c.ThroughputTTLMS = d.ThroughputTTLMS
	}
	if c.MinThroughput <= 0 {
		c.MinThroughput = d.MinThroughput
	}
	if c.TieEpsilon < 0 {
		c.TieEpsilon = 0
	}
	// 扩展项：权重为负无意义（负权重会把"尾延迟高"变成奖励），收敛到 0；
	// 归一化参考必须为正，否则除零。
	if c.BetaP95TPOT < 0 {
		c.BetaP95TPOT = 0
	}
	if c.GammaQueueWait < 0 {
		c.GammaQueueWait = 0
	}
	if c.UncertaintyWeight < 0 {
		c.UncertaintyWeight = 0
	}
	if c.P95TPOTNormalizeMS <= 0 {
		c.P95TPOTNormalizeMS = d.P95TPOTNormalizeMS
	}
	if c.QueueWaitNormalizeMS <= 0 {
		c.QueueWaitNormalizeMS = d.QueueWaitNormalizeMS
	}
	return c
}

// CapacityDescription 返回一句话描述生效形态，供启动日志确认。
//
// 存在的理由与 PoolDescription / QueueDescription 相同：本项的参数分散在
// 十个字段里，"这轮实验到底按什么阈值做容量感知"必须能一眼确认，
// 而不是回去逐字读 YAML。
func (c CapacityConfig) CapacityDescription(strategy string) string {
	if strategy != StrategyCapacityAware {
		return "off(strategy=" + strategy + ")"
	}
	return fmt.Sprintf(
		"on(queue_w=%.2f, token_w=%.2f, target_tokens=%.0f, kv_soft=%.2f, kv_hard=%s, throughput_alpha=%.2f, ttl=%dms, tie_epsilon=%g)",
		c.QueueWeight, c.TokenWeight, c.TargetTokens, c.KVPenaltySlope,
		DescribeKVHardThreshold(c), c.ThroughputAlpha, c.ThroughputTTLMS, c.TieEpsilon)
}

// DescribeKVHardThreshold 给出一句话的 KV 硬过滤形态（未启用时返回 "off"）。
func DescribeKVHardThreshold(c CapacityConfig) string {
	if c.KVPressureThreshold <= 0 {
		return "off"
	}
	return fmt.Sprintf("%s(enter) / %s(exit)", trimFloat(c.KVPressureThreshold), trimFloat(c.KVPressureExitThreshold))
}

func trimFloat(v float64) string { return fmt.Sprintf("%.2f", v) }
