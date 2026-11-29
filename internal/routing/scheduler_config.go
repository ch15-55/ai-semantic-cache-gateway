// 模块边界声明
// 职责 调度策略、成本权重及生效默认值。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"math"

	"maas-smart-gateway/internal/config"
)

// 调度策略名的受控枚举。
//
// 取值必须与 M0 的 `routing.strategy` 契约一致（`config.RoutingStrategy*`
// 是同一组字符串）：本模块不 import 配置包来取值，是为了让 M7 能独立测试；
// 两者的取值由 docs/interfaces/routing.md 与 config.md 共同冻结。
const (
	// StrategyWeightedCost 是既有的两阶段加权成本评分（缺省行为）。
	StrategyWeightedCost = "weighted_cost"
	// StrategyFirstToken prefers observed first-content latency subject to atomic admission.
	StrategyFirstToken = "first_token"
	// StrategyEstimatedCompletion 是新增的「预计完成时间最短优先」。
	StrategyEstimatedCompletion = "estimated_completion"
	// StrategyServiceCurve 是「服务曲线 + 双预算 slack」策略名。
	//
	// 它定义在 servicecurve.go（本策略的全部逻辑都在那个文件里），
	// 这里只是把它与上面两个策略名并列，便于阅读"有哪几个策略"：
	// 取值 `service_curve` 取代 estimated_completion 的线性形态
	// （`expected_output_tokens × EWMA_TPOT`）成为"长请求该发给谁"的准则——
	// 预测值由**每实例实时观测出来的服务曲线**给出，排序键是
	// `max(predicted_ttft / ttft_budget, predicted_tpot / tpot_budget)`。
	//
	// StrategyServiceCurve = "service_curve"  ← 见 servicecurve.go
)

// Weights 是成本函数的权重配置。
//
// 命名对应任务书 8.1 的成本函数，并在此基础上扩展了 decode 负载项：
//
//	Cost(i) = w1·GPU(i) + w2·Concurrency(i) + w3·EWMA_TTFT(i)
//	        + w4·Queue(i) + w5·ContextMismatch(i)
//	        + w7·EWMA_TPOT(i) + w8·DecodeQueue(i)
//	        + w9·DecodeTokens(i) + w10·LongRequest(i)
//	        − w6·PrefixAffinity(i)
//
// decode 负载四项**默认全为 0（关闭）**，这是刻意选择而不是偷懒：
// 关闭时新增项对成本分的贡献恒为 0、Sum() 不变、归一化不变，
// 因此调度结果与引入它们之前**逐位一致**（有回归测试守着）。
// 要启用必须显式配置——"是否启用 TPOT 感知"这件事应该在配置里可见。
type Weights struct {
	GPU             float64 `yaml:"gpu"`
	Concurrency     float64 `yaml:"concurrency"`
	EWMATTFT        float64 `yaml:"ewma_ttft"`
	Queue           float64 `yaml:"queue"`
	ContextMismatch float64 `yaml:"context_mismatch"`
	PrefixAffinity  float64 `yaml:"prefix_affinity"`

	// TPOT 是 decode 阶段「每输出 Token 耗时」（EWMA TPOT）的权重。
	//
	// 这一项回答的是"长输出请求该发给谁"：TTFT 只覆盖 prefill，
	// 一个 TTFT 很低但 decode 很慢的实例，对长输出请求反而是最差的选择。
	TPOT float64 `yaml:"tpot"`
	// DecodeQueue 是「等待被调度进 decode 的请求数」的权重。
	DecodeQueue float64 `yaml:"decode_queue"`
	// DecodeTokens 是「当前正在生成的 Token 总数」的权重。
	DecodeTokens float64 `yaml:"decode_tokens"`
	// LongRequest 是「长输出请求占比」的权重。
	//
	// 它表达的是"这个实例上已经有大量长请求在跑"——长请求会长期占住
	// decode 批次，再来一个长请求的边际代价远比来一个短请求高。
	LongRequest float64 `yaml:"long_request"`
}

// DefaultWeights 返回任务书建议的初值。
//
// 注意 PrefixAffinity 单独处理：它在成本函数里是**奖励项**（减号），
// 因此这里存的是正值，打分时做减法。
//
// decode 负载四项为 0：默认不改变既有调度行为。
func DefaultWeights() Weights {
	return Weights{
		GPU:             0.25,
		Concurrency:     0.25,
		EWMATTFT:        0.20,
		Queue:           0.15,
		ContextMismatch: 0.15,
		PrefixAffinity:  0.20,

		TPOT:         0,
		DecodeQueue:  0,
		DecodeTokens: 0,
		LongRequest:  0,
	}
}

// Validate 校验权重取值，权重必须非负。
func (w Weights) Validate() error {
	type named struct {
		name string
		val  float64
	}
	for _, n := range []named{
		{"gpu", w.GPU},
		{"concurrency", w.Concurrency},
		{"ewma_ttft", w.EWMATTFT},
		{"queue", w.Queue},
		{"context_mismatch", w.ContextMismatch},
		{"prefix_affinity", w.PrefixAffinity},
		{"tpot", w.TPOT},
		{"decode_queue", w.DecodeQueue},
		{"decode_tokens", w.DecodeTokens},
		{"long_request", w.LongRequest},
	} {
		if n.val < 0 || math.IsNaN(n.val) || math.IsInf(n.val, 0) {
			return fmt.Errorf("权重 %s 取值非法: %v（必须为非负数）", n.name, n.val)
		}
	}
	return nil
}

// Sum 返回正向权重之和，用于归一化成本分到 0~1 区间。
//
// decode 负载四项计入其中：它们为 0 时 Sum 与引入之前完全相同，
// 因此"权重为 0 即向后兼容"这条性质由这里保证；一旦给出非 0 值，
// 归一化基准随之增大，这是"真的引入了新因子"应有的行为。
func (w Weights) Sum() float64 {
	return w.GPU + w.Concurrency + w.EWMATTFT + w.Queue + w.ContextMismatch +
		w.TPOT + w.DecodeQueue + w.DecodeTokens + w.LongRequest
}

type AffinityQueueSpill struct {
	StickySecondary  bool
	MinReusedTokens  int
	MaxInflight      int64
	MaxWaiting       int64
	MaxInflightRatio float64
	MaxWaitingRatio  float64
}

// Config 是调度器配置。
type Config struct {
	KVClusterLimit         float64
	KVSoftLimit            float64
	KVHardLimit            float64
	KVCapacityTokens       int64
	PrefillBurstCost       float64
	KVEvictionGamma        float64
	SoftPD                 config.SoftPDConf
	AffinityQueueSoftLimit int64
	AffinityQueueSoftRatio float64
	AffinityQueueSpill     AffinityQueueSpill
	PrefixMaxReplicas      int
	DecodeGuard            DecodeGuardConfig
	DistributedAdmission   *DistributedAdmissionOptions
	Weights                Weights
	// EWMAAlpha 传递给注册中心用于更新平滑值。
	EWMAAlpha float64
	// MaxConcurrencyPerInstance 是单实例并发上限，超过则从候选中剔除。
	// 0 表示不限制。
	MaxConcurrencyPerInstance int64
	// TTFTNormalizeMS 是 EWMA TTFT 的归一化上界。
	// 超过该值一律记为 1.0。
	TTFTNormalizeMS float64
	// QueueNormalize 是队列深度的归一化上界。
	QueueNormalize float64
	// TPOTNormalizeMS 是 EWMA TPOT 的归一化上界（毫秒）。
	//
	// 与 TTFTNormalizeMS 同构。**必须按实测 TPOT 量级设置**：
	// 取一个远大于实际值的上界（例如拿 TTFT 的 3000ms 来套 TPOT 的
	// 10ms 量级），会让所有实例的归一化值都贴近 0，这一项就失去了
	// 区分能力——表面上"开了 TPOT 感知"，实际没有任何作用。
	TPOTNormalizeMS float64
	// DecodeQueueNormalize 是 decode 队列深度的归一化上界。
	DecodeQueueNormalize float64
	// DecodeTokensNormalize 是「当前生成 Token 数」的归一化上界。
	DecodeTokensNormalize float64
	// TieEpsilon 是判定"分差极小"的阈值，在此区间内用加权随机打散。
	TieEpsilon float64
	// HysteresisBonus 是给"当前已承载流量较多的节点"的迟滞奖励。
	//
	// 作用：防止两个节点得分极为接近时，请求在它们之间高频来回跳动。
	// 通过给正在服务的节点一点额外优势，让流量选择保持稳定。
	HysteresisBonus float64

	// ExplorationBonus 是给"长时间未被选中的实例"的探索奖励。
	//
	// 作用：打破"失宠 → 无流量 → 无新样本 → EWMA 保持旧值 → 继续失宠"
	// 的闭环。不加这一项时，两个同规格实例可能长期维持 70/30 的倾斜，
	// 使其中一个排队加深、整体 P99 变差。
	//
	// 幅度应远小于正常权重（默认成本的 2% 量级），
	// 只用于把被忽略的节点拉回竞争，不参与正常的负载权衡。
	ExplorationBonus float64

	// CumulativeShareMargin 是"派发份额门控"的余量。
	//
	// 含义：某实例近期派发占比超过公平份额 (1+CumulativeShareMargin) 倍时，
	// 亲和奖励被完全取消。两个健康实例下公平份额是 0.5，
	// 余量 0.5 意味着占比到 0.75 就归零。
	//
	// **默认关闭（0）**，这是消融实验的结论，不是偷懒：
	//
	//	开启（0.5）：5 轮 23 req/s，最大倾斜 3.0%，P99 452.0ms，吞吐 22.97 req/s
	//	关闭（0）  ：5 轮 23 req/s，最大倾斜 3.4%，P99 452.0ms，吞吐 22.88 req/s
	//
	// 差异完全落在噪声内。它最初是为"两个相同实例长期 80/20 倾斜"而加的，
	// 但倾斜的真正原因是熔断被客户端取消误触发（见 registry.OnRequestEndCanceled），
	// 修好之后倾斜自行消失——也就是说这道门控并不是倾斜的解药。
	//
	// 为什么选择关闭而不是保留默认开启：它在一种**合理**场景下是有害的——
	// 三个实例中有一个确实更慢时，流量本就该向快的两个集中，
	// 而这道门控会把这种集中误判为倾斜并取消亲和，白白丢掉前缀复用收益。
	// 没有任何实测收益、却在合理场景下有害的机制，不应该默认生效。
	//
	// 保留代码与配置项的理由：实例数较多（≥4）时它可能重新有价值，
	// 届时可用 cumulative_share_margin 开启而无需改代码。
	CumulativeShareMargin float64

	// ContextSafetyMarginTokens 是上下文容量判断的安全余量（token）。
	//
	// 为什么需要它：请求实际占用的上下文 = 输入 + **输出** + 模板开销。
	// 只按输入长度判断容量，会在"输入刚好放得下、但输出放不下"时把请求
	// 送进一个它装不下的实例，表现为后端报错或输出被截断——
	// 这类失败在压测里会被记成后端故障，掩盖了它其实是调度错误。
	// 默认 128：覆盖 chat 模板与少量输出，又不至于让容量判断过于保守。
	ContextSafetyMarginTokens int

	// ContextHardRatio 是上下文硬过滤阈值（相对 max_context 的比例）。
	//
	// ratio = required / max_context，超过该值即从候选中剔除。
	// 取 0.90 而不是 1.0：容量留下 10% 余量，避免把请求塞到容量边缘——
	// 边缘状态下 KV cache 几乎没有腾挪空间，后端更容易出现长尾延迟甚至失败。
	ContextHardRatio float64

	// ---- 预计完成时间调度与三级过载门 ----

	// Strategy 是调度策略名，取值见 StrategyWeightedCost / StrategyEstimatedCompletion。
	//
	// 空字符串等价于 StrategyWeightedCost，因此"不配置"的运行行为与
	// 引入这个开关之前逐位一致。要启用预计完成时间调度必须显式配置——
	// "用哪种策略"应该在配置里可见，而不是藏在代码默认值里。
	Strategy string

	// DecodeCapacity 是单实例可并行高效 decode 的流数（配置基准）。
	//
	// 它是预计排队时间公式里唯一无法从请求路径直接观测的量：
	//	tokens_inflight × TPOT 得到"把当前积压串行处理完"的毫秒数，
	//	除以并行度才是真实排队时间。
	// 后端自报吞吐有效时，M7 会用它校准出一个不小于该基准的观测并行度。
	DecodeCapacity float64

	// DefaultOutputTokens 是请求未给出 max_tokens 时的保守输出长度估计。
	// 方向必须偏大：高估让调度更早避开积压节点（安全），
	// 低估会让长请求误判为便宜（危险）。
	DefaultOutputTokens int

	// MaxTokensScanBytes 是解析请求体 max_tokens 的体积上限（字节）。
	// 超过上限的请求体不再解析，直接用 DefaultOutputTokens。
	MaxTokensScanBytes int

	// Overload 是三级过载门的阈值配置。
	Overload OverloadConfig

	// OutputPools 是长短请求分池的配置（档位阈值、各档权重、超长档的
	// 独立实例池与严格 Token 配额）。
	//
	// **`Enabled` 默认 false**：关闭时本结构不参与任何决策——候选集合不变、
	// 权重不变、Token 预算不变，选点与成本分与引入它之前**逐位一致**。
	// 这与 Strategy / Overload 是同一约定：会改变路由行为的机制必须显式开启。
	OutputPools OutputPoolConfig

	// AffinityOverride 是「动态覆盖前缀亲和」的配置（第 5 项方案）。
	//
	// **`Enabled` 默认 false**：关闭时亲和度仍是 `raw × AffinityGate`，
	// 成本分与选点与引入它之前**逐位一致**（回归测试断言 `math.Float64bits`）。
	AffinityOverride AffinityOverrideConfig

	// Queue 是网关排队与背压的配置（第 6 项方案）。
	//
	// **`Enabled` 默认 false**：关闭时不构造队列，过载请求仍然立刻返回 503，
	// 与引入它之前完全一致。它是本模块里唯一会起 goroutine 的配置项
	// （队列的放行调度循环），因此 `Scheduler.Close()` 必须被调用。
	Queue QueueConfig

	// Capacity 是「容量感知评分」的参数（第 7 项方案）。
	//
	// **它没有 Enabled 开关**：开关是 `Strategy == StrategyCapacityAware`。
	// 因此 `weighted_cost` 与 `estimated_completion` 两条既有路径
	// **一次都不读**本结构，OFF 面的选点与成本分与引入本项之前逐位一致。
	Capacity CapacityConfig

	// Admission 是「网关准入」的配置（第 8 项方案）：每个后端独立维护
	// 等待队列长度、在途 Token 预算、解码流槽位三项预算。
	//
	// **`Enabled` 默认 false**：关闭时三项预算一次都不读，选点与错误码
	// 与引入本项之前逐位一致。
	Admission AdmissionConfig

	// FairShare 是「按后端 × 输出长度档位公平调度」的配置（第 9 项方案）。
	//
	// **`Enabled` 默认 false**：关闭时赤字计数一次都不读，选点与成本分
	// 与引入本项之前逐位一致。
	FairShare FairShareConfig
	// Adaptive 是每后端动态并发控制（AIMD）的配置。
	//
	// **`Enabled` 默认 false**：关闭时槽位恒等于配置预算，行为不变。
	Adaptive AdaptiveConcurrencyConfig

	// InputIsolation reserves capacity for long inputs. Disabled leaves Pick unchanged.
	InputIsolation InputIsolationConfig

	// Pools splits backends into a TTFT-sensitive pool and a TPOT-sensitive pool.
	//
	// Disabled leaves Pick unchanged: the pool filter is not even consulted.
	Pools PoolConfig

	// TailGuard 是尾延迟保护的配置。
	//
	// **`Enabled` 默认 false**：关闭时不进入保护态，行为不变。
	TailGuard TailGuardConfig

	// AmplificationGuard 是**放大守卫**的配置。
	//
	// 它与 TailGuard 互补：尾保护看"尾延迟有没有相对基线恶化"，
	// 放大守卫看"在途并发是不是已经越过后端的放大拐点"并且尾延迟
	// 随之上升。两个条件同时成立时把放行速率压回拐点以内。
	//
	// **`Enabled` 默认 false**：关闭时本层一次都不参与判定，行为不变。
	AmplificationGuard AmplificationGuardConfig

	// ServiceCurve 是「服务曲线 + 双预算 slack 打分」的配置。
	//
	// **它没有 Enabled 开关**：开关是 `Strategy == StrategyServiceCurve`。
	// 另外三条路径（weighted_cost / estimated_completion / capacity_aware）
	// **一次都不读**本结构，因此它们的选点与成本分与引入本项之前逐位一致。
	//
	// 注意：{后端 × 输出档位} 的**观测窗口始终采集**（由 M11 上报），
	// 与"用哪套准则选点"无关——窗口是观测面，两轮实验的按档读数必须
	// 来自同一个口径才可比。它与 M2 的 `output_class_decisions_total`
	// 在分池关闭时同样记录是同一条理由。
	ServiceCurve ServiceCurveConfig
	// PredictionGuard adds a completed-request-calibrated TTFT estimate.
	// The initial rollout is shadow-only and never changes candidate ranking.
	PredictionGuard PredictionGuardConfig

	// Timing 是「前缀收益单价」的可估计性策略（逐请求 prefill 边际单价）。
	//
	// **为什么必须有它**：`saved_prefill_ms = cache_n × 单价`，而
	// `timings.prompt_per_token_ms`（= `prompt_ms / prompt_n`）**不是**边际
	// 单价——它是"本区间批次规模"的函数。实测同机同模型：批量 1137 token 时
	// 0.5187 ms/token、批量 1 token 时 22.956 ms/token，**相差 44 倍**。
	// 把塌缩后的单价乘到命中量上会得到 `1139 × 22.956 = 26,147 ms`
	// （诚实值 ≈ 590 ms），而这个量要与毫秒级的 decode 压力相比 ⇒
	// `ratio ≥ 1` 几乎恒成立 ⇒ 收益闸会把**每一次**亲和打破都撤销。
	//
	// 零值（未配置）由 `DefaultTimingPolicy()` 接管（铁律 6）。
	Timing TimingPolicy
}

// 预计完成时间调度的默认参数。
//
// 它们与 Overload 的阈值一样属于"默认值只能由本模块的 Default*() 给出"
// （铁律 6）：M0 的 YAML 只负责表达"配置里写没写"，0 表示未配置。
const (
	// DefaultDecodeCapacity 是单实例可并行 decode 流数的默认基准。
	//
	// 取 4 的理由：它要表达的是"同一时刻有几条流在真正并行地产生 Token"。
	// 现代推理引擎连续批处理下的实际并行度远高于此，但网关无法直接观测它，
	// 只能给一个**偏保守**的基准：基准偏小会让预计排队时间偏长，
	// 调度更早地避开积压节点（安全方向）；基准偏大则相反。
	// 后端暴露 decode 吞吐时，会用实测值把这个基准往上校准。
	DefaultDecodeCapacity = 4.0

	// DefaultOutputTokens 是未给出 max_tokens 时的保守输出长度估计。
	//
	// 取 256 与 collector.long_output_tokens 的默认值一致：
	// 同一个系统里不应该有两个互相矛盾的"长回答"定义。
	DefaultOutputTokens = 256

	// DefaultMaxTokensScanBytes 是解析 max_tokens 的默认体积上限（256 KiB）。
	//
	// 取值理由：典型 chat 请求体在几 KB 到几十 KB，256 KiB 覆盖了
	// 长上下文场景的绝大多数请求；超过它的请求体解析开销（毫秒级）
	// 已经与网关自身的开销预算（P50 ≤10ms）同量级，不值得为此付出。
	DefaultMaxTokensScanBytes = 256 << 10
)

// DefaultConfig 返回默认调度配置。
func DefaultConfig() Config {
	return Config{
		SoftPD:                    config.DefaultSoftPD(),
		Weights:                   DefaultWeights(),
		EWMAAlpha:                 0.2,
		MaxConcurrencyPerInstance: 64,
		TTFTNormalizeMS:           3000,
		QueueNormalize:            16,
		// TPOT 归一化上界取 50ms：本机 Mock 的 TPOT 是 8ms（快节点）与
		// 14ms（慢节点），真实小模型的 decode 也多在数十毫秒量级。
		// 取 50 能让 8ms/14ms 拉开 0.16/0.28 的可见差距；
		// 若沿用 TTFT 的 3000ms，两者都会落在 0.003/0.005，毫无区分度。
		TPOTNormalizeMS:           50,
		DecodeQueueNormalize:      16,
		DecodeTokensNormalize:     2048,
		TieEpsilon:                0.02,
		KVEvictionGamma:           3,
		HysteresisBonus:           0.0,
		ExplorationBonus:          0.02,
		CumulativeShareMargin:     0, // 默认关闭，理由见 Config.CumulativeShareMargin
		ContextSafetyMarginTokens: 128,
		ContextHardRatio:          0.90,

		// 策略缺省为加权成本评分：不配置时行为与引入新策略之前逐位一致。
		Strategy:            StrategyWeightedCost,
		DecodeCapacity:      DefaultDecodeCapacity,
		DefaultOutputTokens: DefaultOutputTokens,
		MaxTokensScanBytes:  DefaultMaxTokensScanBytes,
		Overload:            DefaultOverloadConfig(),
		AffinityOverride:    DefaultAffinityOverrideConfig(),
		Queue:               DefaultQueueConfig(),
		Capacity:            DefaultCapacityConfig(),
		Admission:           DefaultAdmissionConfig(),
		FairShare:           DefaultFairShareConfig(),
		Adaptive:            DefaultAdaptiveConcurrencyConfig(),
		TailGuard:           DefaultTailGuardConfig(),
	}
}

// normalizeOverloadConfig 把"配置里没写"（0 值）的过载阈值替换成默认值。
//
// 逐字段兜底而不是整体替换：只配了 token_budget_per_instance 的部署
// 不应该因此丢掉其余阈值的默认值。
//
// Enabled 不在这里兜底：它是布尔值，"没写"与"显式 false"在本结构里
// 无法区分，而两种情况都表示不启用——**默认关闭是有意的**，
// 开启过载门会改变路由行为，必须显式配置。
func normalizeOverloadConfig(oc OverloadConfig) OverloadConfig {
	d := DefaultOverloadConfig()
	if oc.TokenBudgetPerInstance <= 0 {
		oc.TokenBudgetPerInstance = d.TokenBudgetPerInstance
	}
	if oc.EnterRatio <= 0 {
		oc.EnterRatio = d.EnterRatio
	}
	if oc.ExitRatio <= 0 {
		oc.ExitRatio = d.ExitRatio
	}
	if oc.CongestEnterRatio <= 0 {
		oc.CongestEnterRatio = d.CongestEnterRatio
	}
	if oc.CongestExitRatio <= 0 {
		oc.CongestExitRatio = d.CongestExitRatio
	}
	if oc.CongestedMaxOutputTokens <= 0 {
		oc.CongestedMaxOutputTokens = d.CongestedMaxOutputTokens
	}
	if oc.DecodeQueueThreshold <= 0 {
		oc.DecodeQueueThreshold = d.DecodeQueueThreshold
	}
	if oc.TPOTMedianRatio <= 0 {
		oc.TPOTMedianRatio = d.TPOTMedianRatio
	}
	if oc.TPOTMedianExitRatio <= 0 {
		oc.TPOTMedianExitRatio = d.TPOTMedianExitRatio
	}
	if oc.TPOTWorsenWindows <= 0 {
		oc.TPOTWorsenWindows = d.TPOTWorsenWindows
	}
	if oc.KVCacheThreshold <= 0 {
		oc.KVCacheThreshold = d.KVCacheThreshold
	}
	if oc.KVCacheExitRatio <= 0 {
		oc.KVCacheExitRatio = d.KVCacheExitRatio
	}
	// 迟滞的进入/恢复顺序在这里再兜一次：M0 已经拒绝配反的组合，
	// 但直接构造 Config 的调用方（测试、嵌入式使用）绕过了 M0 的校验。
	// 一个配反的迟滞会让状态机每轮翻转，比没有迟滞更糟。
	if oc.ExitRatio >= oc.EnterRatio {
		oc.ExitRatio = oc.EnterRatio * 0.75
	}
	if oc.CongestExitRatio >= oc.CongestEnterRatio {
		oc.CongestExitRatio = oc.CongestEnterRatio * 0.7
	}
	if oc.TPOTMedianExitRatio >= oc.TPOTMedianRatio {
		oc.TPOTMedianExitRatio = oc.TPOTMedianRatio * 0.8
	}
	if oc.KVCacheExitRatio >= oc.KVCacheThreshold {
		oc.KVCacheExitRatio = oc.KVCacheThreshold * 0.8
	}
	return oc
}
