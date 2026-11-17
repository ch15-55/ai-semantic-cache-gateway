// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 两阶段调度——硬过滤剔除不可用实例，多因子成本评分选出目标，并发放准入租约。
//       本模块是"选哪个实例"这一决策的唯一权威。
// 允许修改: 本文件、internal/routing/ 下的文件、config/*.yaml 中的 routing 段。
// 禁止修改: 其他模块不得复制过滤或评分规则；权重与门控默认值变更必须走接口文档。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

// Package routing 实现两阶段调度：硬过滤 + 多因子成本评分。
//
// 设计依据（任务书 8.1）：
//
//	第一阶段 HardFilter：剔除模型/版本不匹配、健康检查失败、熔断打开、
//	                     上下文容量不足、已达并发上限的实例；
//	第二阶段 Cost 评分：对候选实例计算成本，取最低分；分差极小时用加权
//	                     随机打散，避免所有请求同时涌向同一节点。
//
// 为什么是"打分"而不是"规则优先级"：
// 规则优先级（先按显存排、显存相同再按并发排）在高维场景下会产生字典序偏差——
// 一个显存 0.30 但并发爆满的节点会排在显存 0.31 的空闲节点之前。
// 加权求和把多个维度折算到同一量纲，才能真实反映"综合成本"。
package routing

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/registry"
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

// Config 是调度器配置。
type Config struct {
	DecodeGuard DecodeGuardConfig
	Weights     Weights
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

// FilterReason 说明一个实例为何被剔除。
type FilterReason string

// 硬过滤的剔除原因。
//
// **既有五个字符串是 M2 指标标签口径，不得改动**（改了会打断时序数据）。
// 下面两个是本次新增的取值，属于"新增枚举值"而不是"改既有值"：
// `backend_rejected_total{reason}` 会多出两个可能取值，既有取值与含义不变。
const (
	ReasonNotHealthy   FilterReason = "节点不健康"
	ReasonBreakerOpen  FilterReason = "熔断已打开"
	ReasonContextFull  FilterReason = "上下文容量不足"
	ReasonConcurrency  FilterReason = "已达并发上限"
	ReasonModelMissing FilterReason = "模型不在该实例上"

	// ReasonCongested 表示实例处于「拥塞」级：只接短请求，本次请求的
	// 预计输出超过拥塞态允许的长度。它与 ReasonOverloaded 分开的理由是
	// 处置方式不同——拥塞意味着"换个短请求还能进"，过载意味着"谁都别进"。
	ReasonCongested FilterReason = "实例拥塞（仅接短请求）"
	// ReasonOverloaded 表示实例处于「过载」级：暂时不接收新的生成请求。
	//
	// 它与 ReasonConcurrency 的区别是判定依据不同：
	// 前者按**剩余 Token 工作量与 decode 压力**判定（可以远早于并发打满
	// 就触发），后者只看并发请求数。两者都会导致 503 而不是 502。
	ReasonOverloaded FilterReason = "实例过载"

	// ReasonOutputPoolExcluded 表示长短请求分池把该实例排除在本次请求的
	// 档位池之外（超长档配置了专属实例池，本实例不在其中）。
	//
	// 它与 ReasonNotHealthy 的区别必须保留：前者是**拓扑/策略约束**
	// （实例是好的，只是不该接这类请求），后者是实例确实有问题。
	// 合并成一个值会让"该扩池还是该修实例"无法从指标上回答。
	ReasonOutputPoolExcluded FilterReason = "不在超长档实例池"
	// ReasonXLongQuota 表示超长档在该实例上的严格 Token 配额已满。
	//
	// 它与 ReasonOverloaded 的区别是判定依据不同：后者看实例整体负载，
	// 前者只看超长档自己的工作占用了多少——两者可以各自独立触发。
	ReasonXLongQuota FilterReason = "超长档 Token 配额已满"

	// ReasonTokenRate 表示该实例的 Token 工作量速率桶已空（第 6 项方案的
	// 每实例 Token 速率限制）。
	//
	// 它与 ReasonConcurrency 的区别是判定依据不同：后者数**请求数**，
	// 前者数**Token 工作量**。一条 1024 Token 的请求与一条 32 Token 的请求
	// 对 decode 的占用差一个数量级，只按请求数限速挡不住它们。
	//
	// 它与 ReasonXLongQuota 的区别是**性质**不同：配额是"这个实例上允许
	// 压多少工作量"（容量约束），速率是"允许以多快的速度往里压"（流量整形）。
	// 合并成一个值会让"该扩容还是该削峰"无法从指标上回答。
	ReasonTokenRate FilterReason = "实例 Token 速率已达上限"

	// ReasonQueueGate 表示实例的**等待队列**已达该实例自己的预算
	// （`routing.admission` 的 queue gate）。
	//
	// 它与 ReasonCapacityGate 是**两个不同的原因，绝不能合并**：
	// 等待队列长说明"该换一个后端或削峰"（流量整形问题），
	// 容量预算满说明"该扩容"（容量问题）。合并成一个值之后，
	// 指标上再也无法回答"这一轮到底该做哪件事"。
	//
	// 它与 ReasonConcurrency 也不同：后者数**所有在途请求**（含正在解码的），
	// 前者只数**还没开始解码**的那部分。一个实例可以并发数不高而等待很深
	// （prefill 慢），也可以并发数已满而等待为 0（全是长 decode）。
	ReasonQueueGate FilterReason = "实例等待队列已达上限"

	// ReasonCapacityGate 表示实例的**解码容量预算**已满
	// （`routing.admission` 的 in-flight Token 预算或解码流槽位预算）。
	//
	// 具体是 Token 维度还是流数维度，记在 `Rejected.Dimension` 里
	// （`inflight_tokens` / `decode_streams`）：两者的处置方式不同
	// （调预算 vs 加实例），而它们同属"容量"这一族因此共用一个原因。
	ReasonCapacityGate FilterReason = "实例准入容量预算已满"

	// ReasonKVPressure 表示实例的 KV Cache 使用率已达临界值，被容量感知
	// 评分的硬过滤剔除。
	//
	// 它与 ReasonOverloaded 的区别：后者是四级状态机的综合判定（Token 预算、
	// TPOT 相对中位数、decode 队列、KV 四个条件任一满足），前者只看 KV
	// 这一个物理量。两者可以各自独立触发，合并会让"到底是哪一项触发的"
	// 无法从指标上回答。
	ReasonKVPressure FilterReason = "KV 压力已达临界值"
)

// RejectStage 说明一次剔除发生在准入流程的哪一阶段。
//
// 它存在的唯一理由是**计量**：硬过滤的剔除与原子预留的失败在调用方看来
// 都只是"这个候选没被选中"，而两者的处置方式完全不同——
// 硬过滤失败说明"这个实例现在不该接"，预留失败说明"它刚刚在你眼皮底下
// 被别人抢走了名额"。不分开就只能看到一类含糊的"拒绝"。
type RejectStage string

const (
	// RejectStageFilter 是硬过滤阶段（含长短分池、过载门、准入门）。
	RejectStageFilter RejectStage = "filter"
	// RejectStageReserve 是原子预留阶段（并发名额 / Token 预算 /
	// Token 速率 / 准入预算四个条件在同一临界区内判定）。
	RejectStageReserve RejectStage = "reserve"
)

// Rejected 记录一个被剔除的实例及原因。
type Rejected struct {
	InstanceID string
	Reason     FilterReason
	Detail     string

	// Stage 说明该剔除发生在硬过滤还是原子预留阶段。
	// **零值等价于 RejectStageFilter**：既有构造点不写它时语义不变。
	Stage RejectStage

	// Gate 是准入门（gate）的名字：`queue` / `capacity`。
	// 仅当该剔除由 `routing.admission` 的门判定时非空。
	Gate string

	// Dimension 是被突破的预算维度：`waiting_requests` /
	// `inflight_tokens` / `decode_streams`。
	Dimension string
}

// StageOrDefault 返回生效的阶段（零值按硬过滤处理）。
func (r Rejected) StageOrDefault() RejectStage {
	if r.Stage == "" {
		return RejectStageFilter
	}
	return r.Stage
}

// ScoreBreakdown 是一次打分的完整明细，用于决策日志与消融实验。
type ScoreBreakdown struct {
	InstanceID string
	Capacity   *registry.CapacityObservation `json:"capacity_observation,omitempty"`
	// BackendIdentityGeneration is assigned by M4 and changes when a backend
	// endpoint, backend model/revision, or registration incarnation changes.
	// M7 uses it to keep completed-request residuals isolated across reloads.
	BackendIdentityGeneration uint64                  `json:"backend_identity_generation,omitempty"`
	DecisionInputs            []DecisionInputEvidence `json:"decision_inputs,omitempty"`

	// 各归一化后的因子取值（0~1，亲和度为 0~1 的奖励）
	GPUNorm         float64
	ConcurrencyNorm float64
	// ConcurrencyScale is the shared denominator used for ConcurrencyNorm.
	ConcurrencyScale float64 `json:"concurrency_scale"`
	TTFTNorm         float64
	QueueNorm        float64
	ContextNorm      float64
	AffinityNorm     float64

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
	AffinityRaw float64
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

// DecisionInputEvidence records the immutable candidate values visible to the
// scorer. It is diagnostic metadata; the scoring path never reads this slice.
type DecisionInputEvidence struct {
	Field          string    `json:"field"`
	Value          any       `json:"value"`
	Valid          bool      `json:"valid"`
	Participated   bool      `json:"participated"`
	Source         string    `json:"source"`
	SourceSampleAt time.Time `json:"source_sample_timestamp"`
	FallbackUsed   bool      `json:"fallback_used"`
	FallbackReason string    `json:"fallback_reason,omitempty"`
}

// Decision 是一次调度决策的完整记录。
type Decision struct {
	Capacity    *registry.CapacityAdmission `json:"-"`
	DecodeGuard *DecodeGuardDecision        `json:"decode_guard,omitempty"`
	Model       string
	Chosen      string
	Cost        float64
	Strategy    string
	DecidedAt   time.Time `json:"decision_timestamp"`

	// 关键：记录为什么没选别人。这是"决策日志可解释"的核心证据，
	// 也是消融实验（逐个关闭特征看收益变化）的数据基础。
	Candidates []ScoreBreakdown
	Rejected   []Rejected

	// ClusterMedianTTFTMS 记录本次决策使用的集群中位数，
	// 用于说明新节点的 EWMA 初值来源。
	ClusterMedianTTFTMS float64

	// ---- 剩余 Token 工作量的交接信息 ----
	//
	// 这三个字段是 M7 与 M11 之间的**工作量交接契约**：M7 在准入时按
	// RequiredTokens 做 Token 预算预占，M11 在真正发出请求后按同一个值
	// 调 `inst.BeginWork(RequiredTokens)`。两边用同一个数，交接才不会
	// 出现"预占了 1000、实际登记了 1200"这类偏移。
	//
	// PromptTokens         本次请求的输入 Token 估算（M6 口径）
	// ExpectedOutputTokens 预计输出长度（max_tokens，或配置默认值）
	// RequiredTokens       预占与登记的总工作量（= 前两者 + 安全余量）
	PromptTokens         int
	ExpectedOutputTokens int
	RequiredTokens       int64

	// CostUnit 说明 Decision.Cost 的单位："cost"（归一化成本分）或 "ms"（预计完成时间）。
	CostUnit string

	// OutputClass 是本次请求的输出长度档位（short / medium / long / xlong）。
	//
	// **分池关闭时它也会被填上**：档位分类是一次纯函数调用（只读
	// `ExpectedOutputTokens`），不参与选点。把它始终填上，是为了让
	// "分池开 / 关"两轮实验的按档统计来自同一个口径——关闭那轮若没有档位，
	// 对照就只剩总量，无法回答"分池把长请求挪走了多少"。
	OutputClass string
	// InputClass is short or long when input isolation is enabled. Empty means the switch is off.
	InputClass string

	// PoolClass 是本次请求所属的延迟池：ttft 或 tpot。
	//
	// 空串表示分池开关是关的（未启用时调度器不读它）。
	// 它与 OutputClass 是**两个正交**的维度：OutputClass 按输出长度分档
	// （用于权重与 Token 配额），PoolClass 按"这段延迟对谁更敏感"分池
	// （用于资源隔离）。两者都按输出长度判定，但用途不同。
	PoolClass string

	// OutputPoolBudget 是本次生效的 Token 工作量预算（按档覆盖后的值）。
	// 0 表示没有任何 Token 预算约束（过载门与超长档配额都未启用）。
	OutputPoolBudget int64

	// ---- 第 8 项：网关准入的回退放行 ----
	//
	// FallbackBypassedGates 为 true 表示本次**没有任何候选能通过准入门**，
	// 是 `routing.admission.fallback` 的策略让请求仍然被派发出去的
	// （因此实例的三项预算当时是超出的）。它是排查"为什么这台被压过了头"
	// 的第一手证据——没有它，超预算的派发在决策日志里与正常派发无法区分。
	FallbackBypassedGates bool
	// FallbackGatedInstances 是本次因准入门被剔除的实例数（含未走回退时）。
	FallbackGatedInstances int

	// ---- 第 9 项：按后端 × 输出档位的公平调度 ----
	//
	// FairShareRedirected 为 true 表示 DRR 把评分首选改成了别的实例
	// （该实例在这一档上的份额已经拿够）。
	FairShareRedirected bool
	// FairShareFrom 是被改掉的原评分首选。
	FairShareFrom string
	// FairShareBucket 是本次决策所属的桶（`<instance>|<class>`）。
	FairShareBucket string
	// FairShareDeficit 是选中桶在本次判定前的赤字。
	FairShareDeficit float64

	// TailGuardInstances 是本次决策中**处于尾保护态**的实例及其进入原因
	// （`<instance>:<reason>`）。
	//
	// 单独记录而不是只放进每个候选的明细：规范要求"记录进入、退出与触发
	// 原因"，而"这一轮有没有进过保护、因为什么"必须在决策层就能一眼看到，
	// 不必逐候选翻。
	TailGuardInstances []string

	// AmplificationGuardInstances 是本次决策中**处于放大守卫态**的实例及其
	// 进入原因（`<instance>:<reason>`）。与 TailGuardInstances 同一形态、
	// 同一理由：两个守卫各自回答一个不同的问题，合并成一列之后
	// "这一轮是谁把并发压下来的"就无法从决策日志里读出来。
	AmplificationGuardInstances []string

	// Predicted 是**评分阶段的首选**（排序键最小的那个候选），
	// 即"如果没有任何份额约束与随机打散，这次会发给谁"。
	//
	// 它与 Chosen（实际派发对象）的差别由三个机制造成，必须能分开归因：
	//
	//	tie 打散     分差在 epsilon 内时按优势加权随机（TieBroken）
	//	DRR 份额约束 首选在该档上已经超发（FairShareRedirected / FairShareFrom）
	//	准入回退     全部候选被门挡住时按压力放行（FallbackBypassedGates）
	//
	// 没有它时，"predicted_backend 与 actual_backend 不一致"这件事只能靠
	// 逐条比对访问日志，而它恰恰是回答"是谁把并发压下来了"的第一手证据。
	Predicted string

	// TieBroken 表示 Predicted 与 tie 之后的首选不同（见上）。
	TieBroken bool

	// ---- 服务曲线与双预算 slack（service_curve 策略）----
	//
	// 这一组是**选中候选**的读数（逐个候选的读数在 Decision.Candidates 里）。
	// 字段名与用户给定的口径逐字对应（Go 侧用大驼峰，JSON 侧用下划线名）：
	//
	//	predicted_ttft_ms / predicted_tpot_ms   双目标预测值
	//	ttft_budget_ms / tpot_budget_ms         双预算
	//	ttft_slack_ms / tpot_slack_ms           双松弛（负 = 违约）
	//	violation_reason                        违约原因（空串 = 双达标）
	//	signal_confidence                       invalid / low / ok
	//	prefix_saving_tokens                    前缀亲和折算的可省 Token（软奖励）
	//	projected_decode_load                   投影 decode 负载（Token 工作量）
	//
	// 放在 Decision 上而不是只放在候选明细里：访问日志与决策日志只带一份
	// Decision，而"这一次的预测值与预算"是解释选点的第一手证据——
	// 缺了它，报告里只能看到"选了谁"，看不到"为什么是它"。
	PredictedTTFTMS     float64
	PredictedTPOTMS     float64
	TTFTBudgetMS        float64
	TPOTBudgetMS        float64
	TTFTSlackMS         float64
	TPOTSlackMS         float64
	ViolationReason     string
	SignalConfidence    string
	PrefixSavingTokens  int64
	ProjectedDecodeLoad float64
	// ProjectedDecodeTokens / ProjectedActiveStreams 是投影负载的另两个分量
	// （在途输出 Token 与解码流数），service_curve 的三个自变量必须一起读。
	ProjectedDecodeTokens  int64
	ProjectedActiveStreams float64
	// BudgetSource 说明本次预算的来源（config / frozen / provisional /
	// candidates / none），与每个候选上的同名读数一致。
	BudgetSource string
	// ServiceCurveSource 是选中候选基准 TPOT 的来源，TPOTCaliber 是它的口径。
	ServiceCurveSource    string
	TPOTCaliber           string
	ConservativeTTFTMS    float64
	TTFTUnderestimateQMS  float64
	TTFTResidualSamples   int
	TTFTResidualSource    string
	TTFTSignalAgeMS       float64
	TTFTSignalValid       bool
	TTFTStalePenaltyMS    float64
	TTFTUncertaintyMS     float64
	TTFTNearBest          bool
	PredictionGuardMode   string
	PredictionGuardReason string
}

// Explain 生成决策的可读说明，写入访问日志。
func (d *Decision) Explain() string {
	if d == nil {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("选中 ")
	sb.WriteString(d.Chosen)
	sb.WriteString(fmt.Sprintf(" (cost=%.4f, 策略=%s)", d.Cost, d.Strategy))
	if len(d.Rejected) > 0 {
		sb.WriteString("; 剔除 ")
		for i, r := range d.Rejected {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(r.InstanceID)
			sb.WriteString("(")
			sb.WriteString(string(r.Reason))
			sb.WriteString(")")
		}
	}
	return sb.String()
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

// Estimator 提供请求侧的上下文长度估计，用于计算上下文不匹配度。
type Estimator interface {
	// EstimateContextTokens 估算请求需要的上下文长度（Token 数）。
	EstimateContextTokens(model string, body []byte) int
}

// AffinityProvider 提供前缀亲和度查询（P3 阶段接入）。
type AffinityProvider interface {
	// Affinity 返回 0~1 的亲和度：1 表示该实例很可能已缓存该前缀。
	Affinity(model, instanceID string, body []byte) float64
}

// PrefixKeyProvider 是 `AffinityProvider` 的**可选扩展**：给出请求的
// 「可共享前缀标识」（M9 的 `ExtractPrefix` 哈希）。
//
// # 为什么必须是独立接口而不是给 AffinityProvider 加一个方法
//
// 加方法会**破坏所有既有实现**——包括各单测里的假实现（`fakeAffinity` 等）
// 与任何外部注入点。而"热点前缀份额"这一层是**纯新增**的能力，它不应该是
// 一个破坏性的接口变更。用类型断言按需发现：
//
//	if pk, ok := s.affinity.(PrefixKeyProvider); ok { key = pk.PrefixKey(body) }
//
// 未实现该接口时（例如只实现了 `Affinity` 的假实现）本层**整体退化为
// 不生效**：份额无法按前缀区分，于是 `prefixHotShareFactor` 返回 1.0、
// 路由行为与引入本层之前逐位一致。这是刻意的降级语义——"认不出前缀"
// 时不做任何猜测。
//
// # 为什么 M7 不自己算前缀哈希
//
// 前缀哈希的定义在 M9（`ExtractPrefix`），而它与 M8 的
// `NormalizeMessages` 之间是**隐式的字节级契约**（`docs/interfaces/prefix.md`）。
// 在 M7 里再算一遍必然与 M9 的定义漂移，症状是"亲和开了但热点治理从不生效"。
type PrefixKeyProvider interface {
	// PrefixKey 返回本次请求的可共享前缀标识；空串表示没有可共享前缀。
	PrefixKey(body []byte) string
}

// AffinityFromKey 是可选扩展。Pick 对同一请求只算一次前缀哈希，
// 再按实例取权重。不实现它的假亲和仍走 Affinity(body)。
type AffinityFromKey interface {
	AffinityFromKey(model, instanceID, prefixKey string) float64
}

// Scheduler 实现两阶段调度。
type Scheduler struct {
	guardPickMu  sync.Mutex // guard snapshot -> selection -> successful reservation, and registration handoff
	guardStateMu sync.Mutex
	decodeGuard  *decodeGuardState
	cfg          Config
	reg          *registry.Registry
	est          Estimator
	affinity     AffinityProvider

	// mu 保护随机源与决策统计。
	mu  sync.Mutex
	rnd *rand.Rand
	// reserved 记录各实例已派发但尚未结束的请求数（乐观预留）。
	// 详见 reserve 的说明。
	reserved map[string]*reservation
	// longInputHeld counts leases that occupy a long-input reservation.
	longInputHeld map[string]int64
	// poolAccounting 记录各实例上"归属池保留容量"的占用。
	//
	// 与 longInputHeld 同构：只在预留阶段计数，请求真正开始后由真实在途
	// 计数接管。分池关闭时它从不被查询。
	poolAccounting   *PoolAccounting
	pressureOffered  atomic.Int64
	pressureAccepted atomic.Int64

	// dispatches 是各实例的**指数衰减**派发计数，用于计算稳定的流量份额。
	// 相比瞬时并发，这个量才能真正反映"某一侧是否长期占据多数流量"。
	// 详见 dispatchShare 的说明。
	dispatches    map[string]float64
	dispatchTotal float64

	// overload 记录各实例的三级过载状态机（含迟滞）。
	//
	// 状态放在调度器而不是注册中心：注册中心只回答"状态是什么"，
	// "该不该选它"是 M7 的职责（见 M4 接口文档的禁止事项第 1 条）。
	overload map[string]*overloadRecord

	// tokenBuckets 是各实例的 Token 工作量速率桶（第 6 项的每实例 Token
	// 速率限制）。未配置速率时为 nil，`allowTokenRate` 直接放行。
	tokenBuckets map[string]*tokenBucket

	// queue 是网关侧的等待队列（第 6 项）。默认配置下 Enabled 为 false。
	queue *Queue

	// capacity 是各实例的实时输出 Token 吞吐估计（第 7 项）。
	// 它与 overload 一样是**带记忆的调度器状态**，因此禁止事项 2
	// （Pick 路径不得修改 M4 的实例信号）不受影响——它不写 M4。
	capacity map[string]*capacityState

	// fairShare 是各 {实例 × 输出档位} 组合的 DRR 赤字（第 9 项）。
	fairShare map[string]*drrBucket

	// control 是各实例的动态并发 / 尾保护状态（AIMD + tail guard）。
	control map[string]*controlState

	// serviceWin 是 {后端 × 输出档位} 的服务曲线观测窗口与按档基线。
	//
	// 与 overload / capacity / fairShare 一样是**调度器自己的状态**：
	// 它由 M11 上报的观测驱动（ObserveDecode），一个字节都不写 M4。
	// 未启用 service_curve 策略时也会被填充——窗口是观测面，
	// 不是开关的一部分（理由见 Config.ServiceCurve 的说明）。
	serviceWin *serviceWindow
	// predictionResidual contains bounded completed-request TTFT residual windows.
	predictionMu       sync.Mutex
	predictionResidual map[predictionResidualKey]*ttftResidualWindow
	predictionIdentity map[string]uint64

	// kneeSource 是 M7 信号层提供的"纯 TPOT 随负载曲线"拐点读取口
	// （见 knee.go）。默认 nil —— 此时 knee 路径不生效，
	// 准入预算与引入本项之前逐位一致。
	//
	// 它可以由 `SetKneeSource` 显式注入，也可以在 `NewScheduler` 里
	// **自动接管**：注册中心若已实现 `KneeSource`（信号层合并之后就是
	// 这种情况），M12 一行都不用改。
	kneeSource KneeSource

	// capProvider 是**后端能力信号**的注入点（见 capability.go）。
	// 默认 nil —— 此时能力层完全不参与决策，KV 判定逐字读 M4 的
	// `KVCacheUsage / KVCacheUsageVal`，与不引入本项时逐位一致。
	//
	// 它与 kneeSource / affinity 是同一个模式：M7 定义接口，组合根 M12
	// 提供实现（能力适配器把"每种引擎自报了什么"翻译成通用信号）。
	// 由 SetCapabilityProvider 注入。
	capProvider CapabilityProvider

	// pureTPOT 是 B15 §1 的 `DecodeObservation` 在调度器侧的只读来源
	// （由组合根 M12 注入）。
	//
	// **为什么 M7 必须走这条来源而不是自己算**：§1 规定
	// `tpot_pure_ms = decode_ms / max(completion_tokens-1, 1)` 只允许有一个
	// 计算点（M11 流式收尾）。M7 只消费、不做那个除法。未注入时控制器的
	// 行为是一条**有标记的降级路径**（见 control.go 的 tailOfAt）。
	pureTPOT PureTPOTSource

	// prefixBenefit 是各实例的「前缀命中收益」状态（第 8 项）。
	//
	// 它记录**实际命中**的 prefix token 增量（来自 M4 的后端自报计数器），
	// 用于把"前缀节省的 prefill 时间"与"当前的 decode 压力"放在同一个
	// 量纲上比较。只用能减少 prefill 的命中计入收益。
	prefixBenefit map[string]*prefixBenefitState
	// prefixHit 是各实例最近一次**通过了单价策略**的逐请求 prefill 边际单价。
	//
	// 它是 `prefixBenefit` 的**单价来源**（不再是 M4 的 EWMA prefill 速率）：
	// 后者是"TTFT / 全量 prompt token"，在几乎全命中的负载上把命中 token
	// 也计进了分母 ⇒ 系统性低估；而逐请求的 `prompt_ms / prompt_n` 在
	// `prompt_n = 1` 时又系统性高估 44 倍。**两者都不可用作单价**，
	// 因此单价只从"通过 `TimingPolicy` 判定的边际样本"取，取不到就
	// `Valid=false`（拒绝读数），绝不拿一个算出来的数顶替。
	prefixHit map[string]prefixHitReading
	// prefixShare 是各前缀在各实例上的**衰减派发份额**（热点治理）。
	prefixShare map[string]*prefixShareState

	// timing 是构造时归一化后的单价策略（`Config.Timing` 的只读快照）。
	timing TimingPolicy

	// 决策日志开关
	logDecisions bool

	// 统计
	totalDecisions int64
	filteredOut    int64
}

// NewScheduler 创建调度器。
func NewScheduler(cfg Config, reg *registry.Registry, est Estimator) (*Scheduler, error) {
	if err := cfg.Weights.Validate(); err != nil {
		return nil, err
	}
	if cfg.TTFTNormalizeMS <= 0 {
		cfg.TTFTNormalizeMS = 3000
	}
	if cfg.QueueNormalize <= 0 {
		cfg.QueueNormalize = 16
	}
	if cfg.TPOTNormalizeMS <= 0 {
		cfg.TPOTNormalizeMS = 50
	}
	if cfg.DecodeQueueNormalize <= 0 {
		cfg.DecodeQueueNormalize = 16
	}
	if cfg.DecodeTokensNormalize <= 0 {
		cfg.DecodeTokensNormalize = 2048
	}
	if cfg.TieEpsilon <= 0 {
		cfg.TieEpsilon = 0.02
	}
	// 预计完成时间调度与过载门的默认值兜底。
	//
	// 与上面几项同一约定：0 表示"配置里没写"，由本模块的 Default*() 接管。
	// Strategy 为空串时归一化为加权成本模式——**空串必须等价于"未启用新策略"**，
	// 否则一个没写 routing.strategy 的配置会走进新路径，
	// "新旧行为逐位一致"这条兼容性保证就不成立了。
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyWeightedCost
	}
	cfg.DecodeGuard = normalizeDecodeGuardConfig(cfg.DecodeGuard)
	if err := validateDecodeGuardConfig(cfg.DecodeGuard, cfg.Strategy); err != nil {
		return nil, err
	}
	if cfg.DecodeCapacity <= 0 {
		cfg.DecodeCapacity = DefaultDecodeCapacity
	}
	if cfg.DefaultOutputTokens <= 0 {
		cfg.DefaultOutputTokens = DefaultOutputTokens
	}
	if cfg.MaxTokensScanBytes <= 0 {
		cfg.MaxTokensScanBytes = DefaultMaxTokensScanBytes
	}
	cfg.Overload = normalizeOverloadConfig(cfg.Overload)
	// 分池阈值的兜底与过载门同一约定：0 表示"配置里没写"。
	// 权重指针不兜底——nil 表示"这一档沿用基础权重"，是有意义的取值。
	cfg.OutputPools = normalizeOutputPoolConfig(cfg.OutputPools)
	cfg.InputIsolation = normalizeInputIsolation(cfg.InputIsolation)
	// 亲和覆盖与排队的阈值同理：0 表示"配置里没写"。
	cfg.AffinityOverride = normalizeAffinityOverrideConfig(cfg.AffinityOverride)
	cfg.Queue = normalizeQueueConfig(cfg.Queue)
	// 第 7~9 项的参数同理：0 表示"配置里没写"。三项都不会在任何未显式
	// 启用对应开关的部署里被读到，因此默认配置下调度器与引入它们之前同构。
	cfg.Capacity = normalizeCapacityConfig(cfg.Capacity)
	cfg.Admission = normalizeAdmissionConfig(cfg.Admission)
	cfg.FairShare = normalizeFairShareConfig(cfg.FairShare)
	// 动态并发与尾保护的参数同理。
	cfg.Adaptive = normalizeAdaptiveConfig(cfg.Adaptive)
	cfg.TailGuard = normalizeTailGuardConfig(cfg.TailGuard)
	// 放大守卫：拐点必须有一个正数（0 = 未配置），否则"在途 > 拐点"永远
	// 不成立，守卫静默失效。normalize 与 M0 的校验都保证这一点。
	cfg.AmplificationGuard = normalizeAmplificationGuardConfig(cfg.AmplificationGuard)
	// 服务曲线与双预算打分的参数同理：0 表示"配置里没写"。
	//
	// 拐点兜底**复用** `routing.amplification_guard.knee_inflight`（不新增键）：
	// 同一个系统里出现两个描述"后端从第几条流开始放大"的数，只会让报告里的
	// 占比无法解释——这与 M2 的 `instance_inflight_above_knee_ratio` 必须与
	// 放大守卫共用同一个拐点是同一条理由。只有连它也不可用时才用包内默认值。
	cfg.ServiceCurve = normalizeServiceCurveConfig(cfg.ServiceCurve)
	cfg.PredictionGuard = normalizePredictionGuardConfig(cfg.PredictionGuard)
	if cfg.ServiceCurve.KneeFallbackStreams <= 0 {
		if cfg.AmplificationGuard.KneeInflight > 0 {
			cfg.ServiceCurve.KneeFallbackStreams = float64(cfg.AmplificationGuard.KneeInflight)
		} else {
			cfg.ServiceCurve.KneeFallbackStreams = DefaultServiceCurveKneeFallbackStreams
		}
	}
	s := &Scheduler{
		cfg: cfg,
		reg: reg,
		est: est,
		// 单价策略的只读快照：0 值回落到 DefaultTimingPolicy()（铁律 6）。
		timing: normalizeTimingPolicy(cfg.Timing),
		// 队列是唯一会起 goroutine 的配置项；未启用时 NewQueue 不起任何
		// goroutine，因此默认配置下调度器与引入它之前完全同构。
		queue: NewQueue(cfg.Queue),
		// 固定种子不可取：那会让所有网关副本做出完全相同的选择，
		// 在压测里表现为"打散失效"。这里用时间种子。
		rnd:                rand.New(rand.NewSource(time.Now().UnixNano())),
		logDecisions:       true,
		predictionResidual: make(map[predictionResidualKey]*ttftResidualWindow),
		predictionIdentity: make(map[string]uint64),
		// 分池账本：分池关闭时它从不被查询，账本恒为空。
		poolAccounting: NewPoolAccounting(),
	}
	// knee 信号源的**自动接管**（第 5 步）。
	//
	// 注册中心（M4）若已经实现了 `KneeSource`——也就是 m7-signals 把
	// "纯 TPOT 随负载曲线"的在线拐点挂到 M4 之后——M7 直接用它，
	// 不需要 M12 增加任何装配参数。
	//
	// 这是一次类型断言，M7 不 import 任何新东西、也不改 M4 的实现。
	// 断言失败（今天就是这种情况）⇒ kneeSource 为 nil ⇒ knee 路径在
	// `routing.admission.enabled` 打开且显式配置 `knee.enabled: true`
	// 之前完全不生效，行为与引入本项之前逐位一致。
	if ks, ok := any(reg).(KneeSource); ok {
		s.kneeSource = ks
	}
	return s, nil
}

// Queue 返回网关等待队列（未启用时返回的对象 Enabled() 为 false）。
//
// M11 用它做背压编排：`Pick` 返回 `ErrAllAtCapacity` 时先尝试排队，
// 而不是立刻把请求变成 503。
func (s *Scheduler) Queue() *Queue {
	if s == nil {
		return nil
	}
	return s.queue
}

// AffinityOverrideConfig 返回当前生效的亲和覆盖配置（只读快照）。
//
// 暴露它的理由与 `OverloadSnapshot` 相同：第 5 项的整个机制由三个阈值与
// 一个开关共同决定，"这轮实验到底开没开、阈值是多少"必须能一眼确认，
// 而不是靠回读 YAML 再对照代码默认值。
func (s *Scheduler) AffinityOverrideConfig() AffinityOverrideConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.AffinityOverride
}

// CapacityConfig 返回当前生效的容量感知评分配置（只读快照）。
//
// 与 AffinityOverrideConfig 同一用途：改造 1 的生效形态由十个字段共同决定，
// "这轮实验的 work 权重与 KV 阈值到底是多少"必须能一眼确认。
func (s *Scheduler) CapacityConfig() CapacityConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Capacity
}

// AdmissionConfig 返回当前生效的网关准入配置（只读快照）。
func (s *Scheduler) AdmissionConfig() AdmissionConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Admission
}

// FairShareEnabled 报告按档公平调度是否启用。
func (s *Scheduler) FairShareEnabled() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.FairShare.Enabled
}

// Strategy 返回当前生效的调度策略名。
//
// 暴露它的理由：`/debug/instances?explain=` 的诊断结论**依赖策略**——
// 容量感知模式下的 cost 单位是 work/capacity，不是归一化成本分。
// 不把这个前提一起返回，读到的数字会被按错误的量纲解释。
func (s *Scheduler) Strategy() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Strategy
}

// Close 释放调度器持有的后台资源（当前只有队列的放行调度循环）。
//
// 幂等。未启用队列时是空操作。M12 必须在进程退出路径上调用它，
// 否则残留的 goroutine 会让优雅退出检查（goroutine 数不归零）失效。
func (s *Scheduler) Close() {
	if s == nil {
		return
	}
	if s.queue != nil {
		s.queue.Close()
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

// SetAffinityProvider 注入前缀亲和度提供者（P3 阶段调用）。
func (s *Scheduler) SetAffinityProvider(p AffinityProvider) { s.affinity = p }

// SetWeights 热更新权重，返回是否成功。
func (s *Scheduler) SetWeights(w Weights) error {
	if err := w.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg.Weights = w
	s.mu.Unlock()
	return nil
}

// Weights 返回当前权重。
func (s *Scheduler) Weights() Weights {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Weights
}

// SetLogDecisions 控制是否记录决策明细（压测时可关闭以降低开销）。
func (s *Scheduler) SetLogDecisions(on bool) {
	s.mu.Lock()
	s.logDecisions = on
	s.mu.Unlock()
}

// Stats 返回调度器统计。
func (s *Scheduler) Stats() (decisions, filteredOut int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalDecisions, s.filteredOut
}

// Pick 执行一次调度决策，并返回一个准入租约。
// needContextTokens 为请求预估的上下文长度，用于容量与不匹配度计算。
//
// 返回值中的 *Lease 是本轮修复的核心（见 Lease 的说明）：
// 调用方必须么 Commit（正常路径）要么 Cancel（提前返回），否则预留会一直挂着。
// 惯用法：
//
//	view, dec, lease, err := sched.Pick(model, body)
//	if err != nil { return err }
//	defer lease.Cancel()   // 任何提前返回都自动释放预留
//	inst.OnRequestStart()
//	lease.Commit()         // 预留立刻移交，此后只算一份
func (s *Scheduler) Pick(model string, body []byte) (registry.InstanceView, *Decision, *Lease, error) {
	return s.PickExcluding(model, body, nil)
}

// PickExcluding 与 Pick 相同，但把 exclude 中的实例排除在候选之外。
//
// 用途是跨节点重试：第一次失败的实例不应被再次选中——
// 在同一个坏节点上重试只会把延迟翻倍，还多烧一次后端资源。
//
// 全部候选都被排除时返回 ErrNoEndpoint 而不是 ErrAllAtCapacity：
// "没有别的节点可试了"与"大家都忙"是两件事，前者说明重试没有意义，
// 后者说明应当退避后再试。
func (s *Scheduler) PickExcluding(model string, body []byte, exclude map[string]bool) (registry.InstanceView, *Decision, *Lease, error) {
	s.mu.Lock()
	cfg := s.cfg
	logDecisions := s.logDecisions
	s.mu.Unlock()
	s.pressureOffered.Add(1)
	// One consistent read of reservation and dispatch share for every candidate.
	// scoreWith used to lock s.mu again for each of the 32 instances; at 5000 RPS
	// those critical sections queue behind each other and the wait shows up as TTFT.
	load := s.captureSchedLoad()

	views := s.reg.Instances(model)
	if cfg.Strategy == StrategyWeightedCost {
		load.setConcurrencyScale(views)
	}
	clusterViews := views
	if len(exclude) > 0 {
		kept := make([]registry.InstanceView, 0, len(views))
		for _, v := range views {
			if exclude[v.ID] {
				continue
			}
			kept = append(kept, v)
		}
		views = kept
	}
	if len(views) == 0 {
		return registry.InstanceView{}, nil, nil, ErrNoEndpoint
	}

	needTokens := 0
	if s.est != nil {
		needTokens = s.est.EstimateContextTokens(model, body)
	}
	// 预计输出长度：优先用请求里的 max_tokens（保守估计），拿不到时用配置默认值。
	expectedOutput := parseExpectedOutputTokens(body, cfg)

	// ---------- 长短请求分池：档位与权重 ----------
	//
	// 档位只由**预计输出长度**决定，是一次纯函数调用（无副作用、无状态）。
	// 「无法准确预测时用 max_tokens 作为保守估计」这条要求的落点就在
	// parseExpectedOutputTokens + Classify 这两步：它们回答的是"这个请求
	// 最坏情况下要占多久 decode"，而不是"它一定会生成这么多"。
	//
	// 分池关闭时档位仍然算出来（供日志与 M2 指标按档归属），但它**不参与
	// 任何决策**：权重仍是 cfg.Weights、候选集合不变、Token 预算不变。
	// 这就是"关闭时路由行为与改动前逐位一致"的实现保证。
	class := cfg.OutputPools.Classify(expectedOutput)
	weights := cfg.Weights
	if cfg.OutputPools.Enabled {
		weights = cfg.OutputPools.WeightsFor(class, cfg.Weights)
	}
	// 容量判断用的需求量（**与引入预计输出之前逐位一致**）：
	// 只按输入 + 安全余量判定"装不装得下"。把预计输出并进这里会改变
	// 既有硬过滤的通过率，从而破坏"新调度模式关闭时路由行为与改动前一致"
	// 这条兼容性保证——容量的余量本来就由 ContextHardRatio 的 10% 承担。
	// 实际占用 = 输入 + 输出 + 模板开销。只按输入判断容量会在
	// "输入放得下、输出放不下"时把请求送进装不下它的实例。
	requiredTokens := needTokens + cfg.ContextSafetyMarginTokens

	// Token 工作量（**不同口径，不要混用**）：这是"这次请求预计要在实例上
	// 做多少 Token 的计算"，用于 Token 预算预占与剩余工作量登记，
	// 它必须包含预计输出——一个 256 Token 输出的请求与一个 16 Token 的请求
	// 对实例的占用差一个数量级，而容量判断不关心这件事。
	workTokens := needTokens + expectedOutput + cfg.ContextSafetyMarginTokens
	if workTokens < 0 {
		workTokens = 0
	}

	decision := &Decision{
		Model:                model,
		Candidates:           []ScoreBreakdown{},
		Rejected:             []Rejected{},
		PromptTokens:         needTokens,
		ExpectedOutputTokens: expectedOutput,
		RequiredTokens:       int64(workTokens),
		CostUnit:             "cost",
		OutputClass:          class.String(),
	}

	// 集群统计在硬过滤**之前**算：过载门要拿 TPOT 中位数做基准，
	// 而它属于第一阶段判定的一部分。TTFT / TPOT / prefill 三个基准
	// 都只统计**新鲜**样本，理由见 freshMedian* 的说明。
	// 用上面刚取到的 views，避免 Stats 再把 32 份快照（含 TPOT 窗口）复制一遍。
	stats := registry.StatsFromViews(clusterViews)
	stats.MedianTTFTMS = freshMedianTTFT(views, stats.MedianTTFTMS)
	decision.ClusterMedianTTFTMS = stats.MedianTTFTMS
	stats.MedianTPOTMS = freshMedianTPOT(views, stats.MedianTPOTMS)
	clusterPrefill := freshMedianPrefill(views, 0)

	// ---------- 第一阶段：硬过滤 ----------
	//
	// **五个容器全部惰性分配**（热路径复核点名的一处开销）：原来的写法
	// 即使对应的机制全部关闭（默认配置）也会在每次 `Pick` 上分配
	// `overloadEval` / `overloadState` / `gateOnly` / `controlByInstance` /
	// `budgetByInstance` 五个容器。契约说的是"关闭时一次都不读"——读确实
	// 不发生，但**分配发生了**，而分配发生在每一次请求上（N=2 时这五个
	// map 的代价超过排序本身）。改成按需创建之后，"关闭时不分配"成为
	// 可复核的性能承诺，对开启的路径没有语义变化：nil map 的读、len 与
	// range 都与空 map 等价，写入前统一判空创建。
	// Baselines above already consumed the full snapshot. Compact accepted
	// views in place, unless affinity override still needs the unfiltered set.
	candidates := views[:0]
	if cfg.AffinityOverride.Enabled {
		candidates = make([]registry.InstanceView, 0, len(views))
	}
	var overloadEval map[string]overloadSignals
	var overloadState map[string]OverloadState
	// gateOnly 收集"只被准入门挡住"的候选，供回退策略使用。
	//
	// 这个集合必须只装**仅因准入门**被剔除的实例：一旦混进不健康或已熔断的
	// 实例，回退就会把一个坏节点重新放回候选集——那正是 ErrNoEndpoint/
	// ErrAllAtCapacity 分离要防的事（把过载报成故障、把故障当成过载）。
	var gateOnly []registry.InstanceView
	// pickNow 是本次决策的统一时刻。三个控制器（KV 迟滞、AIMD、尾保护）
	// 与冷却判定共用它：各自 time.Now() 会让同一次决策内部的时间基准
	// 前后不一致，冷却期在边界上就会多算或少算一次。
	pickNow := time.Now()
	// controlByInstance 记录本次决策对每个候选的控制器判定与**生效预算**。
	//
	// 它必须被原子预留路径复用（见下方 order 循环）：读检查与预留各算一遍
	// 必然分叉，而分叉的症状正是"过滤时说还装得下、预留时又说装不下"。
	var controlByInstance map[string]controlVerdict
	var budgetByInstance map[string]AdmissionBudget
	for _, v := range views {
		if reason, detail, drop := s.hardFilterLoaded(v, requiredTokens, cfg.ContextHardRatio, load); drop {
			decision.Rejected = append(decision.Rejected, Rejected{
				InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
			})
			continue
		}
		// 长短请求分池：超长档的独立实例池与严格 Token 配额。
		//
		// 它排在基础硬过滤之后、过载门**之前**：池是拓扑约束
		// （"这个实例根本不属于该池"），负载约束次之；而且过载门会推进
		// 带记忆的状态机，让一个不属于该池的实例被推进状态机是无意义的扰动。
		//
		// 与过载门的关系是**协同而不是重复**：拥塞态"只接短请求"仍然由
		// 过载门（`CongestedMaxOutputTokens`，默认 256，与分池的中/长档
		// 边界同口径）负责，分池一律不判断"实例忙不忙"——
		// 两处各写一遍同一件事，必然会在某次改动里分叉。
		if cfg.OutputPools.Enabled {
			if reason, detail, drop := poolVerdict(v, s.effectiveTokensInflightFrom(v, load), class, cfg.OutputPools); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// 三级过载门：加权评分只能"少选"，这里是"禁止选"。
		// 它排在基础硬过滤之后——一个不健康或已熔断的实例不该推进
		// 过载状态机，"它坏了吗"与"它忙吗"是两件不同的事。
		if cfg.Overload.Enabled {
			var sig overloadSignals
			reason, detail, drop := s.overloadVerdict(v, stats, expectedOutput, cfg, &sig)
			if overloadEval == nil {
				overloadEval = make(map[string]overloadSignals, len(views))
				overloadState = make(map[string]OverloadState, len(views))
			}
			overloadEval[v.ID] = sig
			overloadState[v.ID] = s.overloadStateOf(v.ID)
			if drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// KV 压力硬过滤（第 7 项）：到临界值直接把实例移出候选集，
		// 而不是在混合评分里轻微扣分——混合评分只能"少选"它，
		// 只要它的分数仍是全场最低，流量终究会灌进去。
		//
		// 只在 capacity_aware 策略下生效：这是第 7 项改造的一部分，
		// 与"改准则"这件事捆在一起，避免出现"用着加权成本、却被
		// 一条新硬过滤悄悄改变候选集"的不可解释状态。
		if cfg.Strategy == StrategyCapacityAware {
			if reason, detail, drop := s.kvPressureVerdict(v, cfg.Capacity, true); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// 真正的网关准入（第 8 项）：queue gate 与 capacity gate **分开**。
		//
		// 排在过载门之后、打分之前：过载门回答的是"这个实例还能不能接活"
		// （带迟滞的综合判定），准入门回答的是"按这台自己的预算，现在还
		// 塞得进吗"。两者判定对象不同，因此都不重复实现对方。
		//
		// 生效预算由 effectiveAdmissionBudget 合成（配置预算 ⊕ 动态并发 ⊕
		// 尾保护），并且**同一份预算**会被用到下面的原子预留上：两处各自
		// 算一遍必然分叉，症状是"过滤时说还装得下、预留时又说装不下"。
		if budget, cv, active := s.effectiveAdmissionBudget(v, cfg, pickNow, true); active {
			if controlByInstance == nil {
				controlByInstance = make(map[string]controlVerdict, len(views))
				budgetByInstance = make(map[string]AdmissionBudget, len(views))
			}
			controlByInstance[v.ID] = cv
			budgetByInstance[v.ID] = budget
			if gateReason, gateDetail, gate, dim, drop := s.admissionVerdict(v, cfg, budget, class); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: gateReason, Detail: gateDetail,
					Stage: RejectStageFilter, Gate: gate, Dimension: dim,
				})
				if cfg.Admission.Fallback != AdmissionFallbackOff && budget.MaxWaitingRequests > 0 {
					// 只有**被配置的 queue gate** 挡住时才允许回退放宽：
					// 动态并发与尾保护的结论是"这台现在真的不能再接"，
					// 用回退把它们绕过去等于取消整个控制回路。
					gateOnly = append(gateOnly, v)
				}
				continue
			}
		}
		candidates = append(candidates, v)
	}
	decision.FallbackGatedInstances = len(gateOnly)
	if cfg.InputIsolation.Enabled {
		kept, extra := s.applyInputIsolation(candidates, needTokens, stats, cfg, load)
		if len(extra) > 0 {
			decision.Rejected = append(decision.Rejected, extra...)
		}
		candidates = kept
		decision.InputClass = InputClassShort
		if needTokens >= cfg.InputIsolation.InputTokenThreshold {
			decision.InputClass = InputClassLong
		}
	}

	// ---------- TTFT / TPOT 双池：资源隔离 ----------
	//
	// 放在输入隔离之后：两者都是"把候选限制在某个集合里"的过滤，
	// 先做输入隔离再做分池，剔除原因才各自单一（否则一次剔除会同时
	// 背上两个原因，指标上无法回答"是长度把它挡住的还是池把它挡住的"）。
	//
	// 分池关闭时这一段整体跳过：候选集合、评分与准入都不受影响。
	if cfg.Pools.Enabled {
		poolClass := PoolClassOf(expectedOutput, cfg.Pools)
		kept, extra := s.applyPoolIsolation(candidates, poolClass, cfg, load)
		if len(extra) > 0 {
			decision.Rejected = append(decision.Rejected, extra...)
		}
		candidates = kept
		decision.PoolClass = poolClass
	}

	if len(candidates) == 0 {
		// ---------- 第 8 项：全部候选都忙时的回退 ----------
		//
		// 走到这里有两种可能：
		//
		//	① 候选集本来就空（不健康 / 熔断 / 上下文不够），或
		//	② 候选都被"忙"族原因剔除 —— 其中可能是准入门（第 8 项）。
		//
		// 只有 ② 里的准入门那一部分才允许回退：`gateOnly` 只收集
		// **仅因准入门**被剔除的实例，因此不健康或已熔断的实例
		// 永远不会从这条路径重新被放行。
		//
		// 回退**绕过准入门**（这正是它存在的意义）：预算会被超出。
		// 因此它默认关闭，必须由部署方显式选择 p2c / least_pressure。
		if cfg.Admission.Enabled && cfg.Admission.Fallback != AdmissionFallbackOff && len(gateOnly) > 0 {
			if view, work, ok := s.admissionFallback(gateOnly, stats, cfg); ok {
				req := reserveRequest{
					Capacity:       view.PrepareCapacityAdmission(),
					InstanceID:     view.ID,
					MaxConc:        s.maxConcPerInstance(),
					RequiredTokens: int64(workTokens),
					TokenBudget:    tokenBudgetFor(cfg, class),
					Admission:      cfg.Admission.BudgetFor(view.ID),
					Class:          class,
					// 回退路径在 `ovrCtx` 构造**之前**返回（它属于硬过滤阶段），
					// 因此这里直接取前缀标识，而不是复用打分上下文。
					PrefixKey: s.prefixKeyOf(body),
					// 放行时**不**再用准入门判定：回退的全部意义就是超预算放行。
					AdmissionOn: false,
				}
				out := s.tryReserve(req)
				if out.OK {
					decision.Chosen = view.ID
					decision.Cost = work.Score
					decision.CostUnit = "capacity"
					decision.Strategy = strategyFallbackLeastPressure
					if cfg.Admission.Fallback == AdmissionFallbackP2C {
						decision.Strategy = strategyFallbackP2C
					}
					decision.FallbackBypassedGates = true
					decision.OutputPoolBudget = req.TokenBudget
					for _, candidateView := range gateOnly {
						candidateCost := s.capacityScoreOf(candidateView, stats, cfg.Capacity, false).Score
						if candidateView.ID == view.ID {
							candidateCost = work.Score
						}
						decision.Candidates = append(decision.Candidates, ScoreBreakdown{InstanceID: candidateView.ID, BackendIdentityGeneration: candidateView.IdentityGeneration, Cost: candidateCost, CostUnit: "capacity"})
					}
					if logDecisions {
						attachDecisionInputs(decision, gateOnly)
					}
					s.mu.Lock()
					s.totalDecisions++
					s.mu.Unlock()
					if cfg.FairShare.Enabled {
						s.fairShareCommit(view.ID, class)
					}
					decision.DecidedAt = time.Now()
					decision.Capacity = req.Capacity
					return s.finishPick(view, decision, req.RequiredTokens, class)
				}
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: view.ID, Reason: out.Reason, Detail: out.Detail,
					Stage: RejectStageReserve, Gate: out.Gate, Dimension: out.Dimension,
				})
			}
		}
		s.mu.Lock()
		s.filteredOut++
		s.mu.Unlock()
		// 区分"后端坏了"与"后端只是忙"。
		//
		// 若全部实例都仅因并发上限被剔除，说明系统是健康的、只是过载，
		// 应当返回可重试的错误（503 + Retry-After）而不是 502。
		// 详见 ErrAllAtCapacity 的说明。
		if allAtCapacity(decision.Rejected) {
			return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
		}
		return registry.InstanceView{}, decision, nil, ErrNoEndpoint
	}

	// ---------- 第二阶段：打散与选点 ----------
	//
	// 三种策略共用同一套候选、同一套原子准入，只在"谁更优先"这一步分叉：
	//
	//	weighted_cost        取加权成本分最低（既有行为）
	//	estimated_completion 取预计完成时间最短
	//	capacity_aware       取 work / capacity × kv_pressure_penalty 最小（第 7 项）
	//
	// 为什么要新增后一种：加权评分与 ETA 都把"已有工作量"与"后端消化速度"
	// 压进同一个标量里，于是"8ms/Token 的实例上有 6 条流"与"14ms/Token 的
	// 实例上有 6 条流"会被算成一样忙。work/capacity 把它们分开：
	// 分子只描述"有多少活"，分母只描述"消化得多快"。
	scored := make([]ScoreBreakdown, 0, len(candidates))
	var etaValid map[string]bool
	if cfg.Strategy == StrategyEstimatedCompletion {
		etaValid = make(map[string]bool, len(candidates))
	}
	// 亲和覆盖的跨候选输入：集群 decode 压力中位数只算一次，供全部候选共用。
	//
	// 中位数在硬过滤**之前**用 `views` 计算，与 TTFT / TPOT 中位数的处理
	// 完全一致——基准必须来自同一批实例，否则"相对中位数多少倍"这句话
	// 在过滤前与过滤后会指向两个不同的含义。
	//
	// 未启用时**一次都不算**（Enabled 为 false 时连中位数都不需要）：
	// 这既是性能考虑，也让"关闭时不做任何多余计算"成为可复核的事实。
	ovrCtx := scoreContext{Config: scoreConfigFrom(cfg), ConfigSet: true, OverloadStates: overloadState, Load: load}
	if cfg.AffinityOverride.Enabled {
		ovrCtx.AffinityOverride.Enabled = true
		ovrCtx.AffinityOverride.MedianPressure, ovrCtx.AffinityOverride.MedianValid =
			s.clusterMedianDecodePressure(views, stats)
		// 第 8 项方案：热点前缀的份额上限需要"本次决策的候选实例数"作分母，
		// 以及"本次请求的前缀标识"作键。两者都只在开关开启时取——
		// 关闭时连前缀哈希都不算（prefixKeyOf 不被调用）。
		ovrCtx.PrefixKey = s.prefixKeyOf(body)
		ovrCtx.ClusterSize = len(candidates)
		ovrCtx.AffinityKey = ovrCtx.PrefixKey
	} else if s.affinity != nil {
		ovrCtx.AffinityKey = s.prefixKeyOf(body)
	}
	capacityMode := cfg.Strategy == StrategyCapacityAware
	// 服务曲线 + 双预算 slack（第 11 项）。与 capacityMode 一样是**开关即
	// strategy**：其余三条路径一次都不读 ServiceCurveConfig，因此 OFF 面的
	// 选点与成本分与引入本项之前逐位一致。
	serviceMode := cfg.Strategy == StrategyServiceCurve
	firstTokenMode := cfg.Strategy == StrategyFirstToken
	for _, v := range candidates {
		b := s.scoreWith(v, requiredTokens, stats, weights, body, ovrCtx)
		b.PromptTokens = needTokens
		applyInputFirstTokenCost(&b, v, needTokens, cfg)
		b.ExpectedOutputTokens = expectedOutput
		b.OutputClass = class.String()
		b.EffectiveTokensInflight = s.effectiveTokensInflightFrom(v, load)
		b.RawTokensInflight = v.Signals.TokensInflight
		if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			s.applyWeightedPredictionGuard(&b, class, cfg.PredictionGuard, pickNow, v.Signals.LastSampleAt, v.Signals.EWMASamples > 0)
		}
		if cfg.Overload.Enabled {
			if ev, ok := overloadEval[v.ID]; ok {
				b.TokenRatio = ev.TokenRatio
				b.TPOTWorsenStreak = ev.WorsenStreak
			}
			b.OverloadState = overloadState[v.ID].String()
		}
		// 动态并发与尾保护的读数（本次决策已由准入门那段推进过一次，
		// 这里只是把它写进明细，**不重复调用控制器**——重复调用会让
		// 冷却判定与连续窗口计数被同一次决策算两遍）。
		if cv, ok := controlByInstance[v.ID]; ok && cv.Enabled {
			b.AdaptiveSlots = cv.Slots
			b.TailGuard = cv.InGuard
			b.TailGuardReason = cv.GuardReason
			b.TailMS = cv.TailMS
			b.BaselineTPOTMS = cv.BaselineMS
			b.TailValid = cv.TailValid
			b.AmplificationGuard = cv.InAmpGuard
			b.AmplificationReason = cv.AmpReason
			if cv.InGuard {
				decision.TailGuardInstances = append(decision.TailGuardInstances,
					v.ID+":"+cv.GuardReason)
			}
			if cv.InAmpGuard {
				decision.AmplificationGuardInstances = append(decision.AmplificationGuardInstances,
					v.ID+":"+cv.AmpReason)
			}
		}
		if cfg.Strategy == StrategyEstimatedCompletion {
			eta := s.estimateEta(v, needTokens, expectedOutput, stats, clusterPrefill, cfg)
			b.EtaMS = clampEta(eta.EtaMS)
			b.EtaQueueMS, b.EtaPrefillMS, b.EtaDecodeMS = eta.QueueMS, eta.PrefillMS, eta.DecodeMS
			b.EtaSource = eta.Source
			b.DecodeCapacity = eta.Capacity
			b.InstantTPOTMS = eta.TPOTMS
			b.InstantTPOTValid = eta.TPOTValid
			etaValid[v.ID] = eta.Valid
		}
		if capacityMode {
			// 第 7 项：用 work/capacity 取代加权成本作为排序键。
			//
			// scoreWith 仍然跑了一遍（它填的是亲和三层缩放、门控、TTFT/TPOT
			// 分量等**解释性**字段，与选点无关），我们只覆盖排序键 `Cost`
			// 与它的单位。这样做的代价是每次决策多算一遍加权成本，
			// 换来的是"capacity_aware 模式下的决策日志依然能回答
			// 亲和为什么被削"——那正是消融实验需要的数据。
			work := s.capacityScoreOf(v, stats, cfg.Capacity, true)
			b.Cost = work.Score
			b.CostUnit = "capacity"
			b.CapacityWork = work.Total
			b.CapacityWorkRunning = work.Running
			b.CapacityWorkWaiting = work.Waiting
			b.CapacityWorkTokens = work.Tokens
			b.CapacityTokensPerSec = work.TokensPerSecond
			b.CapacitySource = work.CapacitySource
			b.CapacityStale = work.CapacityStale
			b.WaitingRequestsSource = work.WaitingSrc
			b.KVPressurePenalty = work.KVPenalty
			b.KVPressureRatio = work.KVRatio
			b.KVPressureValid = work.KVValid
			b.P95TPOTMS = work.P95TPOTMS
			b.PredictedWaitMS = work.PredictedWaitMS
			b.Uncertainty = work.Uncertainty
		}
		if serviceMode {
			// ---- 服务曲线与双目标预测（第 11 项）----
			//
			// 三个自变量一起读：
			//
			//	projected_decode_load     投影 Token 工作量（含本次请求）
			//	projected_decode_tokens   投影在途输出 Token（含本次预计输出）
			//	projected_active_streams  投影解码流数（含本次请求）
			//
			// 预测用的基准 TPOT、拐点与斜率都取**该实例该档**的窗口观测，
			// 因此快慢实例可以有完全不同的拐点——这正是"服务曲线"取代
			// 一个集群级常数（EWMA TPOT）的意义所在。
			cell, cellOK := s.ServiceCellFor(v.ID, class)
			proj := s.projectService(v, stats, cell, cellOK,
				needTokens, expectedOutput, workTokens, 0, clusterPrefill, cfg)
			b.PredictedTTFTMS = proj.PredictedTTFTMS
			b.PredictedTPOTMS = proj.PredictedTPOTMS
			b.PredictedQueueWaitMS = proj.QueueWaitMS
			b.PredictedPrefillMS = proj.PrefillMS
			b.ShadowPredictedQueueWaitMS = proj.ShadowPredictedQueueWaitMS
			b.QueuePredictionSource = proj.QueuePredictionSource
			b.QueueModelConfidence = proj.QueueModelConfidence
			b.QueueModelKneePressure = proj.QueueModelKneePressure
			b.QueueModelSlopeMSPerPressure = proj.QueueModelSlopeMSPerPressure
			b.QueueModelSamples = proj.QueueModelSamples
			b.QueueModelValid = proj.QueueModelValid
			b.ProjectedDecodeLoad = proj.ProjectedLoad
			b.DecodeLoadComparison = proj.DecodeLoadComparison
			b.ProjectedDecodeTokens = proj.ProjectedTokens
			b.ProjectedActiveStreams = proj.ProjectedStreams
			b.KneeConcurrency = proj.Knee
			b.ServiceAmplification = proj.Amplification
			b.SignalConfidence = proj.Confidence
			b.ServiceCurveSource = proj.TPOTSource
			b.TPOTCaliber = proj.TPOTCaliber
			b.ServiceCellSamples = proj.CellSamples
			s.applyPredictionGuard(&b, class, cfg.PredictionGuard, pickNow, cell, cellOK)
			if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
				capacity := s.capacityOf(v, stats, cfg.Capacity, pickNow, true)
				b.PredictionGuardCapacityTokensPS = capacity.TokensPerSecond
				b.PredictionGuardCapacitySource = capacity.Source
				b.PredictionGuardCapacityValid = capacity.TokensPerSecond > 0 && !capacity.Stale &&
					(capacity.Source == "fresh" || capacity.Source == "last")
				if !b.PredictionGuardCapacityValid && b.PredictionGuardReason != "" {
					b.PredictionGuardReason = "conservative_ttft_enforced_capacity_unavailable"
				}
			}
			// 前缀节省 Token：**门控后**口径（缺陷 A4 的修复）。
			//
			// 口径说明：M9 的 AffinityProvider 只给 0~1 的亲和度，不给
			// token 数；后端的前缀命中计数器是**实例级累计值**、不带档位，
			// 因此这里只能用"亲和度 × 输入 Token"作为可省输入量的估计。
			//
			// ⚠️ 这里的亲和度必须是**门控后**的 `AffinityNorm`（四层缩放的
			// 乘积），不能是未经门控的 `AffinityRaw`：本字段就是 tie 次序
			// 的排序键（`service_curve` 模式下由它定序），用 `AffinityRaw`
			// 会让 `affinity_override.break_ratio` 名义上"打破同前缀堆积"
			// 却对选点顺序零影响。统一由 `TieSavingTokens()` 现算，因此
			// **不存在**可以被赋值成一个未门控值的路径。
			b.PrefixSavingTokens = b.TieSavingTokens()
		}
		scored = append(scored, b)
	}
	if serviceMode && cfg.PredictionGuard.Enabled {
		markPredictionGuardNearBest(scored, cfg.PredictionGuard.UncertaintyMS)
	}
	decision.Candidates = scored

	strategy := "lowest_cost"
	tieStrategy := "tie_break_weighted_random"
	if capacityMode {
		strategy, tieStrategy = strategyLowestCapacity, strategyCapacityTie
		decision.CostUnit = "capacity"
	}
	// 服务曲线模式：先把**按档预算**推导出来并填进每个候选
	// （预算缺失时退化为候选参考量，来源记在 BudgetSource 上），
	// 排序键 `Cost` 随之变成 max(预测/预算) 的比值。
	if serviceMode {
		strategy, tieStrategy = strategyLowestServiceCurve, strategyServiceCurveTie
		decision.CostUnit = "ratio"
		base := s.baselineFor(class, cfg.ServiceCurve, pickNow, true)
		s.applyBudgets(scored, base, cfg.ServiceCurve)
		if len(scored) > 0 {
			// 全部候选共享同一个预算来源（预算是按档的，不是按实例的），
			// 因此读第一条就够。applyBudgets 可能把来源从 none 改写成
			// candidates，所以必须**在它之后**读。
			decision.BudgetSource = scored[0].BudgetSource
		} else {
			decision.BudgetSource = base.Source
		}
		if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
			applyConservativeTTFTBudgets(scored)
		}
	}
	if firstTokenMode {
		strategy, tieStrategy = "lowest_first_token", "first_token_tie_lowest_inflight"
		decision.CostUnit = "ms"
	}
	etaMode := cfg.Strategy == StrategyEstimatedCompletion
	if etaMode {
		strategy, tieStrategy = "lowest_eta", "eta_tie_break_weighted_random"
		// 无法直接计算 ETA 的实例（既没有 TPOT 也没有 prefill 样本，
		// 连集群中位数都拿不到）用**可算候选的中位数**回填，
		// 也就是"按不确定处理"，而不是当成 0——把它当成 0 会让
		// 一个我们完全不了解的实例拿到最短的预计完成时间，
		// 从而吸走全部流量，这正是本仓库反复强调的"未知 ≠ 0"。
		valid := make([]float64, 0, len(scored))
		for _, b := range scored {
			if etaValid[b.InstanceID] {
				valid = append(valid, b.EtaMS)
			}
		}
		if len(valid) == 0 {
			// 一个都算不出来：退回加权成本评分。
			//
			// 这不是"降级到旧行为"的偷懒，而是最小惊讶原则：
			// 全部 ETA 都回填成同一个数（0）会让比较退化成纯随机，
			// 而随机选点在一个没有任何信号的集群里并不比加权评分更好，
			// 却会让"ETA 模式下到底按什么选"变得无法解释。
			etaMode = false
			strategy, tieStrategy = "lowest_cost", "tie_break_weighted_random"
		} else {
			imputed := medianOf(valid)
			for i := range scored {
				if !etaValid[scored[i].InstanceID] {
					scored[i].EtaMS = imputed
					scored[i].EtaImputed = true
					scored[i].EtaSource = "none"
				}
				scored[i].Cost = scored[i].EtaMS
				scored[i].CostUnit = "ms"
			}
			decision.CostUnit = "ms"
		}
	}

	// 找最低成本 / 最短预计完成时间。
	stableSortScores(scored)
	best := scored[0]

	// 分差极小时用加权随机打散，避免所有请求同时涌向同一个节点。
	// 这是"抖动"与"稳定"之间的关键平衡点：完全按最低分会在
	// 两个几乎等价的节点间产生确定性偏好，失去负载均衡意义。
	//
	// ETA 模式下 TieEpsilon 按**相对比例**使用（TieEpsilon × 最优 ETA）：
	// 同名的 0.02 在成本分上是绝对差，在毫秒上是 0.02ms——后者小到
	// 任何两次观测的差异都会超过它，等于把打散关掉。
	//
	// 容量感知模式下 TieEpsilon **收窄**（`routing.capacity.tie_epsilon`
	// 默认 0.002，比基础值窄一个数量级）：work/capacity 的量纲与归一化
	// 成本分不同，而 0.02 在该量纲上足以把一个明显更忙的实例拉进抽签池，
	// 于是"明明有更空的节点，请求却被随机打到了忙节点上"。
	epsilon := cfg.TieEpsilon
	if etaMode || firstTokenMode {
		epsilon = cfg.TieEpsilon * best.Cost
	}
	if capacityMode && cfg.Capacity.TieEpsilon > 0 {
		epsilon = cfg.Capacity.TieEpsilon
	}
	if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
		epsilon = weightedTTFTTieEpsilon(scored, best.Cost, epsilon, cfg.PredictionGuard)
	}
	// tie 打散与主路径必须用**同一个准则**：两者的排序键都是 `Cost`
	// （加权成本模式下是归一化成本分，预计完成时间模式下是毫秒 ETA，
	// 容量感知模式下是 work/capacity），打散只是把"最低分必胜"放宽成
	// "分差在 epsilon 内按优势加权随机"。
	// 因此这里**不**把 `weights` 传进 tie 路径——按档权重/亲和项已经在
	// 打分阶段通过 Cost 参与比较，再在 tie 阶段用一次等于同一次决策里
	// 混用两套准则（详见 docs/interfaces/routing.md 的 Tie-break 条款）。
	preferred := best
	firstTokenProbeID := ""
	if firstTokenMode {
		preferred = firstTokenPreferred(scored, epsilon)
		if preferred.InstanceID != best.InstanceID {
			strategy = tieStrategy
		}
		if probe, ok := firstTokenProbe(scored, epsilon); ok {
			preferred, firstTokenProbeID = probe, probe.InstanceID
			strategy = "first_token_stale_probe"
			if !probe.TTFTSignalValid {
				strategy = "first_token_cold_probe"
			}
		}
	} else if serviceMode {
		// ---- 服务曲线模式的选择顺序（冻结，不得颠倒）----
		//
		//	① 硬过滤已在第一阶段完成（这里只看到活下来的候选）；
		//	② 优先**同时**满足双预算者；
		//	③ 否则取 max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget) 最小者；
		//	④ 平局（比值落在 tie 阈值内）再用 prefix saving / queue wait /
		//	   fair-share 赤字 / 派发份额 / 实例 ID 定序；
		//	⑤ prefix affinity **只是软奖励**：它只在 ④ 里出现，永远不可能
		//	   把一个违约候选提到一个达标候选之前——② 已经把池子分开了。
		//
		// 注意这里**不走** `pickRandomAmongTies`：那条路径的排序键只有
		// `Cost`，而本模式的两个分组（达标 / 违约）需要显式区分，
		// 且 ④ 的定序键是四个业务量而不是随机权重。
		ids := make([]string, 0, len(scored))
		for _, c := range scored {
			ids = append(ids, c.InstanceID)
		}
		fsIn := s.fairShareInputFor(ids, class, cfg.FairShare.Enabled)
		chosen, strat := s.serviceCurveChoose(scored, cfg, fsIn)
		preferred = chosen
		strategy = strat
	} else if len(scored) > 1 && (scored[1].Cost-best.Cost) <= epsilon {
		if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			preferred = s.pickRandomAmongTiesGuarded(scored, best.Cost, cfg.TieEpsilon, cfg.PredictionGuard)
		} else {
			preferred = s.pickRandomAmongTies(scored, best.Cost, epsilon)
		}
		strategy = tieStrategy
	}
	// 记录"评分首选"（未经 tie / DRR / 回退改写）与实际派发对象的差别。
	// 两个字段一起构成 M2 侧 predicted_backend 与 redirect 归因的输入。
	decision.Predicted = best.InstanceID
	decision.TieBroken = preferred.InstanceID != best.InstanceID

	// 第 9 项：按「后端 × 输出长度档位」的 DRR 份额约束。
	//
	// 它排在评分与 tie 之后、原子准入之前：**评分决定顺序，DRR 决定份额**。
	// 首选在这一档上的份额还没拿够时 DRR 不做任何事（绝大多数决策走这条
	// 路径），只有首选已经超发时才把它改到额度更足的候选上。
	//
	// ⚠️ **service_curve 模式不走这条"选点后改写"（缺陷 D1 的修复）**。
	//
	// 规范把 fair-share 定为**第三层（比值接近时的平局判据）**，而本段在
	// `serviceCurveChoose` 返回之后**无条件**生效，于是它可以推翻第 ①②③ 层：
	// 实测 42 次预热请求里 **21 次**被改派到双预算**都违约**的实例
	// （`cost=1.42` / `violation_reason=both_over_budget`），而同一次决策的
	// `route_predicted_backend` 指向的是达标的那台（`cost=0.72`）。
	// 也就是说"分层排序本身是对的"，被推翻的是分层。
	//
	// 修复形态：service_curve 模式下 DRR **只作为第四层的一个平局键**参与
	// （`serviceCurveChoose` 的"④ 稳定次序"里的 `dispatched.deficitOf`
	// 赤字降序），因此它**结构上不可能**把一个违约候选提到达标候选之前——
	// ③ 已经把池子分开了，④ 只在池内定序。其余策略（加权成本 / 容量感知 /
	// 预计完成时间）没有预算分层，本段语义**一字未改**。
	if cfg.FairShare.Enabled {
		choice := s.fairShareChoose(preferred.InstanceID, scored, class, cfg.FairShare)
		if !serviceMode && !firstTokenMode {
			decision.FairShareBucket = choice.Bucket
			decision.FairShareDeficit = choice.Deficit
			if choice.Redirected {
				decision.FairShareRedirected = true
				decision.FairShareFrom = choice.From
				strategy = "fair_share_redirect"
				for _, c := range scored {
					if c.InstanceID == choice.Chosen {
						preferred = c
						break
					}
				}
			}
		} else {
			// 只读归因：选点已经由 ①②③④ 定下，这里**不再改写** `preferred`，
			// 只把被选中者在这一档上的赤字与桶名记进决策，供
			// `?explain=` 与访问日志回答"DRR 当时看到的是什么"。
			//
			// 刻意不填 `FairShareRedirected=true`：在本模式下它恒为 false
			// 才与"DRR 没有改写选点"这一事实一致（该字段是 M2 归因口径的
			// 输入，写反了会把"分层生效"读成"被 DRR 推翻"）。
			decision.FairShareBucket = displayBucket(preferred.InstanceID, class)
			decision.FairShareDeficit = choice.Deficit
		}
	}

	if cfg.DecodeGuard.Enabled {
		// S1's preference is left intact until here. A single guard snapshot
		// and any one redirect are serialized through the original reservation.
		s.guardPickMu.Lock()
		defer s.guardPickMu.Unlock()
		preferred = s.applyDecodeGuard(preferred, candidates, decision, cfg.DecodeGuard)
		if decision.DecodeGuard.Redirected {
			strategy = "s1_decode_guard_redirect"
		}
	}

	// ---------- 第三阶段：原子准入 ----------
	//
	// 为什么必须把"检查并发上限"和"占住名额"合成一个原子步骤：
	//
	//	硬过滤里的并发检查是**读**，reserve 是**写**。两者之间隔着打分与
	//	排序，中间有可观的时间窗。一批并发决策会在这个窗口里
	//	**同时读到同一个旧值、同时通过检查**，然后一起 reserve——
	//	于是全部被接纳，实例并发冲到上限之上。
	//
	//	实测证据：3 个实例、上限 8、100 个并发 goroutine，
	//	仅靠"先检查后预留"时并发峰值达到 10~13（上限的 1.25~1.6 倍）。
	//	这不是理论问题：超卖直接变成后端的排队深度，而排队正是 P99 的主要来源。
	//
	// 现在的顺序：按成本从低到高**依次尝试原子预留**，第一个成功的就是选中者。
	// 首选仍是原来的最低成本（或 tie-break 结果），它失败时自然退到次优——
	// 这比"直接拒绝"更好：容量还在别的实例上，没必要让请求失败。
	//
	// Token 预算的检查与并发检查必须在**同一个原子步骤**里完成，
	// 理由与上面完全相同：硬过滤阶段读到的 tokens_inflight 是**读**，
	// 而一批几乎同时到达的长请求会同时读到"预算还剩一点"，
	// 然后一起涌进同一个实例，把 Token 工作量撑到预算之上——
	// 而且撑上去之后要靠进度回调才慢慢降下来，过载状态会持续很久。
	maxConc := s.maxConcPerInstance()
	requiredWork := int64(workTokens)
	tokenBudget := tokenBudgetFor(cfg, class)
	decision.OutputPoolBudget = tokenBudget
	// 第 8 项：三项准入预算必须与并发名额、Token 预算、Token 速率在
	// **同一个原子步骤**里判定。只在硬过滤里读一遍是不够的：读检查与
	// 预留之间隔着打分与排序，一批并发决策会同时读到"还没到预算"，
	// 然后一起把工作量灌进去——这正是禁止事项 12 在准入维度上的形态。
	admissionBudget := cfg.Admission.BudgetFor(preferred.InstanceID)
	// Try the preference once, then the existing sorted rows. Copying another
	// full diagnostic table here cost tens of KB for every 32-node decision.
	for i := -1; i < len(scored); i++ {
		c := preferred
		if i >= 0 {
			c = scored[i]
			if c.InstanceID == preferred.InstanceID {
				continue
			}
		}
		req := reserveRequest{
			InstanceID:     c.InstanceID,
			MaxConc:        maxConc,
			RequiredTokens: requiredWork,
			TokenBudget:    tokenBudget,
			Admission:      admissionBudget,
			Class:          class,
			PrefixKey:      ovrCtx.PrefixKey,
			AdmissionOn:    cfg.Admission.Enabled,
		}
		if s.reg != nil && s.reg.CapacityObserverEnabled() {
			for _, v := range candidates {
				if v.ID == c.InstanceID {
					req.Capacity = v.PrepareCapacityAdmission()
					break
				}
			}
		}
		// 按实例取预算：Overrides 是按实例声明的，用首选的预算去判别的实例
		if i == -1 && c.InstanceID == firstTokenProbeID {
			req.MaxConc = 1
		}
		// 会让"我给 mock-a 配了 6 条流"对 mock-a 之外的候选也生效。
		//
		// **优先用硬过滤阶段算出的那份生效预算**（含动态并发与尾保护），
		// 而不是在这里重算一遍：重算会让"读检查"与"原子判定"看到两个
		// 不同的槽位数——而控制器的槽位在两次调用之间就会被推进。
		if b, ok := budgetByInstance[c.InstanceID]; ok {
			req.Admission = b
			req.AdmissionOn = true
		} else if cfg.Admission.Enabled {
			req.Admission = cfg.Admission.BudgetFor(c.InstanceID)
		}
		out := s.tryReserve(req)
		if out.OK {
			decision.Capacity = req.Capacity
			decision.Chosen = c.InstanceID
			decision.Cost = c.Cost
			decision.Strategy = strategy
			if firstTokenMode {
				if firstTokenProbeID != "" && c.InstanceID != firstTokenProbeID {
					decision.Strategy = "first_token_capacity_fallback"
				}
				decision.PredictedTTFTMS = c.PredictedTTFTMS
			}
			// 服务曲线：把**实际派发对象**的预测/预算/松弛读数写到决策层。
			//
			// 写在这里而不是写"评分首选"的读数：`Decision.Cost` 与
			// `Decision.Chosen` 都描述实际派发对象，三处口径必须一致，
			// 否则访问日志里"预测值"与"选中的是谁"会对不上。
			if serviceMode || (cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled) {
				decision.PredictedTTFTMS = c.PredictedTTFTMS
				decision.PredictedTPOTMS = c.PredictedTPOTMS
				decision.TTFTBudgetMS = c.TTFTBudgetMS
				decision.TPOTBudgetMS = c.TPOTBudgetMS
				decision.TTFTSlackMS = c.TTFTSlackMS
				decision.TPOTSlackMS = c.TPOTSlackMS
				decision.ViolationReason = c.ViolationReason
				decision.SignalConfidence = c.SignalConfidence
				decision.PrefixSavingTokens = c.PrefixSavingTokens
				decision.ProjectedDecodeLoad = c.ProjectedDecodeLoad
				decision.ProjectedDecodeTokens = c.ProjectedDecodeTokens
				decision.ProjectedActiveStreams = c.ProjectedActiveStreams
				decision.ServiceCurveSource = c.ServiceCurveSource
				decision.TPOTCaliber = c.TPOTCaliber
				decision.ConservativeTTFTMS = c.ConservativeTTFTMS
				decision.TTFTUnderestimateQMS = c.TTFTUnderestimateQMS
				decision.TTFTResidualSamples = c.TTFTResidualSamples
				decision.TTFTResidualSource = c.TTFTResidualSource
				decision.TTFTSignalAgeMS = c.TTFTSignalAgeMS
				decision.TTFTSignalValid = c.TTFTSignalValid
				decision.TTFTStalePenaltyMS = c.TTFTStalePenaltyMS
				decision.TTFTUncertaintyMS = c.TTFTUncertaintyMS
				decision.TTFTNearBest = c.TTFTNearBest
				decision.PredictionGuardMode = c.PredictionGuardMode
				decision.PredictionGuardReason = c.PredictionGuardReason
			}
			s.mu.Lock()
			s.totalDecisions++
			s.mu.Unlock()
			// 第 9 项：赤字只在**真正派发成功**时扣减。
			// 用首选去扣会让"没派发出去的实例被记一次超发"，份额随之漂移。
			if cfg.FairShare.Enabled {
				s.fairShareCommit(c.InstanceID, class)
			}
			// 回查选中实例的完整信息。
			for _, v := range candidates {
				if v.ID == c.InstanceID {
					decision.DecidedAt = time.Now()
					s.finishDecodeGuardDecision(decision, c.InstanceID, decision.DecidedAt)
					if logDecisions {
						attachDecisionInputs(decision, candidates)
					}
					return s.finishPick(v, decision, requiredWork, class)
				}
			}
			break
		}
		// 预留失败的原因可能是并发上限、Token 预算、Token 速率，
		// 也可能是第 8 项的三项准入预算。它们的 detail 必须能区分——
		// 只看"预留失败"四个字无法判断该扩并发、该削峰还是该放宽速率。
		//
		// Stage 标为 reserve：它与硬过滤的剔除在指标上必须分开，
		// 否则"这个实例现在不该接"与"它刚刚被抢走了名额"会混成一类。
		decision.Rejected = append(decision.Rejected, Rejected{
			InstanceID: c.InstanceID,
			Reason:     out.Reason,
			Detail:     out.Detail,
			Stage:      RejectStageReserve,
			Gate:       out.Gate,
			Dimension:  out.Dimension,
		})
	}

	// 全部候选都在准入这一步被拒：系统健康但过载，调用方应收到 503 + Retry-After。
	s.mu.Lock()
	s.filteredOut++
	s.mu.Unlock()
	return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
}

// maxConcPerInstance 读取单实例并发上限。
func (s *Scheduler) maxConcPerInstance() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.MaxConcurrencyPerInstance
}

// tokenBudgetFor 返回某档本次生效的 Token 工作量预算。
//
// 两段来源，顺序不能反：过载门的通用预算先给出基线，超长档的专属配额
// 再**覆盖**它（0 表示沿用基线）。未启用分池时 TokenBudgetFor 返回基线
// 原值，因此这一层在 OFF 面是恒等变换。
func tokenBudgetFor(cfg Config, class OutputClass) int64 {
	base := int64(0)
	if cfg.Overload.Enabled {
		base = cfg.Overload.TokenBudgetPerInstance
	}
	return cfg.OutputPools.TokenBudgetFor(class, base)
}

// reserveRequest 是一次原子预留的全部输入。
//
// 打包成结构体而不是继续加位置参数：第 8 项让预留条件从三个（并发 /
// Token 预算 / 速率）变成六个（再加等待队列 / 在途 Token / 解码流），
// 六个同类型的参数按位置传递时，一次笔误就是"用等待队列预算去判解码流"，
// 而它不会报错、只会静默地按错的预算放行。
type reserveRequest struct {
	InstanceID string
	Capacity   *registry.CapacityAdmission
	// MaxConc 是单实例请求并发上限（0 = 不限制）。
	MaxConc int64
	// RequiredTokens 是本次要预留的 Token 工作量。
	RequiredTokens int64
	// TokenBudget 是通用 Token 预算（0 = 不限制）。
	TokenBudget int64

	// Admission 是第 8 项的三项准入预算。
	Admission AdmissionBudget
	// Class 是本次请求的输出长度档位。
	//
	// 它只影响解码流槽位那一维（long / xlong 用满上限，short / medium
	// 先让出 `reserved_decode_slots_long` 个）。放在这里而不是让调用方
	// 预先改好预算：预算的"生效值"必须由**同一处**推导，否则硬过滤的
	// 读检查与这里的原子判定会各算一遍，分叉的症状正是
	// "过滤时说它还装得下、预留时又说装不下"。
	Class OutputClass
	// AdmissionOn 表示这次预留是否要判定 Admission。
	//
	// 回退路径（`routing.admission.fallback`）传 false：它的全部意义就是
	// 在预算已满时仍然把请求放出去。用一个显式开关而不是"传一个全 0 的
	// Admission"，是因为全 0 的语义是"不限制"，与"这次不判"在日志里
	// 无法区分。
	AdmissionOn bool

	// PrefixKey 是本次请求的可共享前缀标识（M9 的哈希）。
	//
	// **只用于前缀热点治理的派发计数**（`commitPrefixShare`），不参与
	// 任何准入判定。放在这里而不是让调用方事后单独调一次：派发计数的
	// 记录点必须与 `dispatches` 在**同一处**——两处各记一次就会分叉，
	// 症状是"份额与实际流量对不上"而无法归因。
	//
	// 空串表示"这个请求没有可共享前缀"，此时本层不记任何份额。
	PrefixKey string
}

// reserveOutcome 是一次原子预留的结果。
//
// 它同时承载"成没成"与"为什么没成"，并且把准入门与维度一起带出来：
// 调用方要把它们写进 `Rejected.Gate` / `Rejected.Dimension` 供 M2 分开计量，
// 让调用方从 Detail 字符串里反推门名是"用字符串当接口"，必然漂移。
type reserveOutcome struct {
	OK        bool
	Reason    FilterReason
	Detail    string
	Gate      string
	Dimension string
}

// reserveFailure 描述一次预留失败，但**不做字符串格式化**。
//
// 单独抽出来的理由只有一条：`tryReserve` 全程持 `s.mu`，而原来的 6 个
// 失败分支各自在临界区里调 `fmt.Sprintf`——每一次被拒绝的预留都在锁内
// 分配一份字符串。拒绝在过载时是**主流路径**（不是异常路径），因此这段
// 分配会直接放大锁的持有时间。
//
// 把"判到什么"与"怎么描述"分开之后，临界区只写结构体字面量（零分配），
// `Detail` 的**内容逐字不变**（访问日志与既有测试都依赖它）。
type reserveFailure struct {
	Reason    FilterReason
	Gate      string
	Dimension string
	Format    string
	Args      []any
}

// outcome 在锁外完成格式化。
func (f *reserveFailure) outcome() reserveOutcome {
	if f == nil {
		return reserveOutcome{OK: true}
	}
	return reserveOutcome{
		Reason:    f.Reason,
		Gate:      f.Gate,
		Dimension: f.Dimension,
		Detail:    fmt.Sprintf(f.Format, f.Args...),
	}
}

// tryReserve 原子地尝试为实例预留一个名额与一份 Token 工作量。
//
// 返回 ok=false 时同时给出**剔除原因与说明**，供决策日志与 M2 的
// `backend_rejected_total{reason}` 使用。原因必须由本函数给出而不是由
// 调用方猜测：多种拒绝条件（并发上限 / Token 预算 / Token 速率 /
// 等待队列 / 在途 Token / 解码流）在调用方看来都只是"预留失败"，
// 让调用方去猜必然猜错。
//
// tokenBudget <= 0 表示不做 Token 预算约束（过载门未启用时的行为），
// 此时它退化成原来的纯并发预留。
//
// 锁的顺序：先拿调度器锁，再读注册中心（读锁）。注册中心不认识调度器，
// 因此不存在反向的锁依赖，不会构成环。
//
// 读的顺序（先预留、后实时值）见 effectiveInflight 的说明：
// 反过来会出现"漏算一个正在占用的名额"的情况，方向是危险的。
//
// **字符串格式化在临界区之外完成**（见 reserveFailure）：判定在锁内、
// 描述在锁外，Detail 的内容不变。
func (s *Scheduler) tryReserve(req reserveRequest) reserveOutcome {
	instanceID := req.InstanceID
	if instanceID == "" {
		return reserveOutcome{Reason: ReasonModelMissing, Detail: "实例 ID 为空"}
	}
	requiredTokens := req.RequiredTokens
	if requiredTokens < 0 {
		requiredTokens = 0
	}
	out := s.tryReserveLocked(req, requiredTokens).outcome()
	if out.OK {
		// 派发成功之后才记录（且**必须在 s.mu 之外**：tryReserveLocked
		// 整个临界区都持有它，在里面再取一次会自锁）。
		s.commitPrefixDispatch(req.PrefixKey, instanceID)
	}
	return out
}

// prefixJointEnabled 报告「前缀缓存与负载的联合决策」层是否启用。
//
// 单独抽出来是为了让"关闭时一次都不参与"成为可复核的事实：关闭时
// 前缀份额与命中增量**一条都不记**，调度器状态与引入本层之前逐位一致。
func (s *Scheduler) prefixJointEnabled() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.AffinityOverride.Enabled
}

// commitPrefixDispatch 记录一次成功派发对前缀份额与命中统计的贡献。
func (s *Scheduler) commitPrefixDispatch(prefixKey, instanceID string) {
	if s == nil || instanceID == "" || !s.prefixJointEnabled() {
		return
	}
	s.commitPrefixShare(prefixKey, instanceID)
	// 实际命中的前缀 token 来自后端自报的累计计数器，只能在"刚刚服务完
	// 一次请求"的时刻取增量。取快照而不是持有实例指针：快照是一致性只读，
	// 而这里读的是信号字段。
	if s.reg != nil {
		if inst := s.reg.Get(instanceID); inst != nil {
			s.observePrefixBenefit(inst.Snapshot(), time.Now())
		}
	}
}

// prefixKeyOf 返回本次请求的可共享前缀标识。
//
// 通过**可选接口** `PrefixKeyProvider` 发现能力（见该接口的说明）：
// 提供方没有实现它时返回空串，热点治理整体退化为不生效，而**不做任何猜测**
// ——在 M7 里重算一遍前缀哈希会与 M9 的定义漂移（它们之间还有一条与 M8 的
// 隐式字节级契约）。
func (s *Scheduler) prefixKeyOf(body []byte) string {
	if s == nil || len(body) == 0 {
		return ""
	}
	s.mu.Lock()
	p := s.affinity
	s.mu.Unlock()
	pk, ok := p.(PrefixKeyProvider)
	if !ok {
		return ""
	}
	return pk.PrefixKey(body)
}

// tryReserveLocked 是 tryReserve 的临界区部分，返回仍未格式化的失败描述。
func (s *Scheduler) tryReserveLocked(req reserveRequest, requiredTokens int64) *reserveFailure {
	instanceID := req.InstanceID
	maxConc := req.MaxConc
	tokenBudget := req.TokenBudget

	s.mu.Lock()
	defer s.mu.Unlock()

	var live int64
	var liveTokens int64
	var liveActiveDecode int64
	if s.reg != nil {
		if inst := s.reg.Get(instanceID); inst != nil {
			counters := inst.LiveWorkSnapshot()
			live = counters.Concurrency
			// 实时值而不是快照：一批并发决策若都基于同一份过期快照，
			// 会一起通过预算检查，然后一起把工作量灌进去。
			liveTokens = counters.TokensInflight
			// 解码流数同样取实时值：硬过滤读到的是快照，
			// 而一批并发决策会同时读到"槽位还没满"然后一起涌进去。
			liveActiveDecode = counters.ActiveDecode
		}
	}

	if s.reserved == nil {
		s.reserved = make(map[string]*reservation)
	}
	r, ok := s.reserved[instanceID]
	if !ok {
		r = &reservation{}
		s.reserved[instanceID] = r
	} else if r.count > 0 && time.Since(r.updatedAt) > reservationTTL {
		// 超时自愈：泄漏的预留不应永久占着名额。
		r.count = 0
		r.tokens = 0
	}

	if maxConc > 0 && live+int64(r.count) >= maxConc {
		return &reserveFailure{Reason: ReasonConcurrency,
			Format: "原子预留失败：实时在途 %d + 预留 %d 已达上限 %d",
			Args:   []any{live, r.count, maxConc}}
	}
	// Token 预算：连"已经预留出去但还没移交"的部分一起算，
	// 否则同一批并发决策之间互相看不见，预算形同虚设。
	if tokenBudget > 0 && liveTokens+r.tokens+requiredTokens > tokenBudget {
		return &reserveFailure{Reason: ReasonConcurrency,
			Format: "原子预留失败：Token 工作量 %d + 预留 %d + 本次 %d 已超预算 %d",
			Args:   []any{liveTokens, r.tokens, requiredTokens, tokenBudget}}
	}

	// 第 8 项：三项准入预算的**原子**判定。
	//
	// 只在硬过滤里做读检查是不够的（禁止事项 12 的同一条理由）：读检查与
	// 预留之间隔着打分与排序，一批并发决策会同时读到"还没到预算"，
	// 然后一起把工作量灌进去，把预算撑到之上。
	//
	// 与硬过滤的判定顺序一致（queue gate 在前、capacity gate 在后）：
	// 两处给出同一个原因，指标上才不会出现"同一个批次里一半记成 queue、
	// 一半记成 capacity"的分叉。
	//
	// 两个维度的比较口径**刻意不同**，与各自的物理含义对应：
	//
	//	流数 / 等待数    是"个数"，判据是 `当前 >= 上限`（再多一个就超了）
	//	Token 工作量     是"总量"，判据是 `当前 + 本次 > 上限`
	//	                 —— 与既有 tokenBudget 的判据一致，恰好用满是允许的
	if req.AdmissionOn {
		if b := req.Admission; b.MaxInflightRequests > 0 || b.MaxWaitingRequests > 0 ||
			b.MaxInflightTokens > 0 || b.MaxDecodeStreams > 0 || b.MaxConns > 0 {
			waiting := live - liveActiveDecode + int64(r.count)
			if waiting < 0 {
				waiting = 0
			}
			streams := liveActiveDecode + int64(r.count)
			if streams < 0 {
				streams = 0
			}
			// 按实例并发**最先判**：它是"这台还能不能接"最直接的物理约束，
			// 计数口径（在途 + 未提交预留）与硬过滤的读检查完全一致。
			if b.MaxInflightRequests > 0 && live+int64(r.count) >= b.MaxInflightRequests {
				return &reserveFailure{Reason: ReasonConcurrency, Gate: GateCapacity, Dimension: DimensionInflightRequests,
					Format: "原子预留失败：在途 %d + 预留 %d 已达该实例并发上限 %d",
					Args:   []any{live, r.count, b.MaxInflightRequests}}
			}
			if b.MaxConns > 0 && live+int64(r.count) >= b.MaxConns {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionConnections,
					Format: "原子预留失败：在途连接 %d + 预留 %d 已达该实例上限 %d",
					Args:   []any{live, r.count, b.MaxConns}}
			}
			if b.MaxWaitingRequests > 0 && waiting >= b.MaxWaitingRequests {
				return &reserveFailure{Reason: ReasonQueueGate, Gate: GateQueue, Dimension: DimensionWaitingRequests,
					Format: "原子预留失败：等待中请求 %d 已达该实例上限 %d",
					Args:   []any{waiting, b.MaxWaitingRequests}}
			}
			if b.MaxInflightTokens > 0 && liveTokens+r.tokens+requiredTokens > b.MaxInflightTokens {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionInflightTokens,
					Format: "原子预留失败：在途 Token 工作量 %d + 预留 %d + 本次 %d 已超该实例预算 %d",
					Args:   []any{liveTokens, r.tokens, requiredTokens, b.MaxInflightTokens}}
			}
			if limit := effectiveDecodeStreamLimit(b, req.Class); limit > 0 && streams >= limit {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionDecodeStreams,
					Format: "原子预留失败：解码流 %d 已达 %s 档生效槽位 %d",
					Args:   []any{streams, req.Class.String(), limit}}
			}
		}
	}

	// 每实例 Token 速率限制（第 6 项方案）。
	//
	// 与上面两项在**同一个原子步骤**里判定，理由完全相同：读检查与预留
	// 之间隔着打分与排序，一批并发决策会同时读到"还有额度"然后一起把
	// 流量灌进去，速率限制随之失效。
	//
	// 整条规则跟随 `routing.queue.enabled`：速率限制是第 6 项背压机制的
	// 一部分，与"网关排队"同属一层。合成一个开关之后，"这轮实验开没开
	// 背压"在配置里一眼可见，且关闭时这一层**一次都不参与**——
	// 这是"关闭时路由行为与改动前逐位一致"的实现保证。
	rate, burst := float64(0), int64(0)
	if s.cfg.Queue.Enabled {
		rate = s.cfg.Queue.TokenRatePerInstance
		burst = s.cfg.Queue.TokenBurstPerInstance
	}
	if rate > 0 && burst > 0 && !s.allowTokenRate(instanceID, requiredTokens, rate, burst, time.Now()) {
		return &reserveFailure{Reason: ReasonTokenRate,
			Format: "Token 速率已达上限（%g Token/s，突发 %d），本次需要 %d Token",
			Args:   []any{rate, burst, requiredTokens}}
	}

	r.count++
	req.Capacity.Admit()
	r.tokens += requiredTokens
	r.updatedAt = time.Now()

	// 累加派发计数：公平份额门控需要一个**稳定**的份额度量，
	// 见 dispatchShare 的说明。
	//
	// 只有真正被接纳的请求才计入派发份额——被拒绝的尝试若也计数，
	// 会让"份额"反映的是尝试次数而不是实际流量，门控据此做出的判断没有意义。
	//
	// 用指数衰减而不是固定窗口：固定窗口在每个窗口边界都要清零，
	// 清零后份额在重新积累到足够样本之前不可用，形成周期性盲区；
	// 衰减则让每一次派发都平滑地挤压历史，任何时刻都有可用的度量。
	if s.dispatches == nil {
		s.dispatches = make(map[string]float64, 4)
	}
	for id := range s.dispatches {
		s.dispatches[id] *= dispatchDecay
	}
	s.dispatchTotal *= dispatchDecay
	s.dispatches[instanceID]++
	s.dispatchTotal++
	return nil
}

// Lease 是一次调度决策的准入租约。
//
// 它修复的是一个"双计数"缺陷。原实现的生命周期是：
//
//	Pick          → reserve(id)          预留 +1
//	OnRequestStart→ Concurrency +1       真实在途 +1
//	请求结束       → defer Release(id)    预留 -1
//
// 于是**整个请求期间**该实例的 effectiveInflight = 真实在途 + 预留 = 2。
// 在并发上限为 4 的实例上，只要 2 个请求在飞，硬过滤与评分就会认为它已经满了——
// 把一个半空的实例判成满载，把流量赶向其它实例，甚至在全部实例都"看起来满"
// 时返回 503。并发越高，这个偏差越大（上限 N 的实例实际只能容纳 N/2）。
//
// 正确的生命周期是让预留的使命在**真实在途生效那一刻**就结束：
//
//	view, dec, lease, err := Pick(...)
//	defer lease.Cancel()    // 任何提前返回都自动释放预留
//	inst.OnRequestStart()   // 真实在途 +1
//	lease.Commit()          // 预留移交：此后该请求只被计一次
//
// Commit 与 Cancel 都幂等，且都只释放一次预留；
// 先 Commit 后 Cancel（defer 的常规顺序）不会重复扣减。
//
// 租约同时持有**并发名额**与**Token 工作量**两份预留，两者一起释放。
// 第二份是本次新增的：它让"防止并发请求同时看到实例空闲后一起涌入"
// 这条保证从"请求数"扩展到"Token 工作量"。
type Lease struct {
	s          *Scheduler
	instanceID string
	// requiredTokens 是本次决策预占的 Token 工作量。
	// 它与 Decision.RequiredTokens 是同一个数，M11 在移交时会用同一个值
	// 调 inst.BeginWork，因此两份计数能无缝接续。
	requiredTokens int64
	// lane 是本次请求所属的等待队列档位（第 6 步新增）。
	//
	// 它存在的唯一目的是让**容量释放事件**能精准唤醒对应档位的等待者：
	// 释放发生在 Commit / Cancel 上，而那两个方法本身不知道请求是长是短。
	// 由构造方（Pick）把档位带进来，事件才不需要在释放点重新推断——
	// 那种推断必然要读决策或不完整的配置，两处各推一遍迟早分叉。
	lane QueryLane
	// longInput marks a lease that holds one long-input reservation.
	longInput bool
	// poolHeld marks a lease that occupies its instance's owning-pool
	// reserved capacity. Released together with the long-input hold.
	poolHeld bool

	mu        sync.Mutex
	done      bool
	committed bool
}

// newLease 构造一个已持有预留的租约。
func (s *Scheduler) newLease(instanceID string, requiredTokens int64) *Lease {
	return &Lease{s: s, instanceID: instanceID, requiredTokens: requiredTokens, lane: LaneUnspecified}
}

// newLeaseForClass 构造租约并带上请求的档位（供容量释放事件定向唤醒）。
func (s *Scheduler) newLeaseForClass(instanceID string, requiredTokens int64, class OutputClass) *Lease {
	return &Lease{
		s:              s,
		instanceID:     instanceID,
		requiredTokens: requiredTokens,
		lane:           LaneOf(class),
	}
}

// RequiredTokens 返回本租约预占的 Token 工作量。
//
// 存在的理由：M11 需要用它作为 `inst.BeginWork` 的入参。
// 让调用方从租约里取而不是自己重算，是"预占与登记用同一个数"的实现保证。
func (l *Lease) RequiredTokens() int64 {
	if l == nil {
		return 0
	}
	return l.requiredTokens
}

// InstanceID 返回租约对应的实例。
func (l *Lease) InstanceID() string {
	if l == nil {
		return ""
	}
	return l.instanceID
}

// Commit 把预留移交给真实在途计数。
//
// 调用时机：必须在 inst.OnRequestStart() **之后**。
// 提前调用会让"决策 → 计数"的环路出现一个空窗：预留已释放而真实计数还没加上，
// 同批次的其它决策就会重复选中同一个实例——那正是预留要解决的问题。
func (l *Lease) Commit() {
	if l == nil || l.s == nil {
		return
	}
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return
	}
	l.done, l.committed = true, true
	longInput := l.longInput
	poolHeld := l.poolHeld
	l.mu.Unlock()
	if longInput {
		l.s.releaseLongInput(l.instanceID)
	}
	if poolHeld {
		l.s.releasePoolHold(l.instanceID)
	}
	l.s.releaseReservation(l.instanceID, l.requiredTokens, l.lane)
}

// Cancel 释放预留而不提交。
//
// 用于所有"选点之后、发出请求之前"的提前返回路径（选点失败、请求体改写失败等）。
// 没有它，这些路径上的预留只能等 30 秒 TTL 自愈——
// 期间该实例会被持续低估，属于"一个错误分支导致的长期调度偏差"。
func (l *Lease) Cancel() {
	if l == nil || l.s == nil {
		return
	}
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return
	}
	l.done = true
	longInput := l.longInput
	poolHeld := l.poolHeld
	l.mu.Unlock()
	if longInput {
		l.s.releaseLongInput(l.instanceID)
	}
	if poolHeld {
		l.s.releasePoolHold(l.instanceID)
	}
	l.s.releaseReservation(l.instanceID, l.requiredTokens, l.lane)
}

// Committed 报告租约是否已提交，供测试与诊断使用。
func (l *Lease) Committed() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.committed
}

// reserve 为实例预留一个名额（不检查并发上限）。
//
// 绝大多数调用方应该走 Pick 的原子准入路径（tryReserve）。
// 这个不带上限检查的版本只用于测试与诊断脚本中手工构造"已有预留"的场景。
func (s *Scheduler) reserve(instanceID string) {
	_ = s.tryReserve(reserveRequest{InstanceID: instanceID})
}

const dispatchDecay = 0.995

// dispatchShare 返回某实例在近期派发中的占比。
//
// 为什么不能只用瞬时并发做公平判断：
//
//	公平份额门控原本读 `Signals.Concurrency`（当前在途数），
//	但并发数波动极大——实测 23 req/s 下两个实例的在途数是 8 与 2，
//	占比 80%/20%。按"超过 2 倍公平份额才取消亲和"的规则，
//	80% 离 200% 的门槛还差得远，**门控完全不生效**。
//	结果是亲和形成自增强闭环：某一侧占先后持续占据约 80% 流量。
//
//	派发计数是累积量，比瞬时并发稳定一个数量级，
//	能真实反映"这一侧是不是长期拿走了大部分流量"。
//
// 返回 (占比, 是否可用)。样本不足时返回 false，调用方退回用瞬时并发。
func (s *Scheduler) dispatchShare(instanceID string) (float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.dispatchTotal < dispatchMinSamples {
		// 样本太少，占比不可信（例如刚启动时只有 1 次派发）。
		return 0, false
	}
	return s.dispatches[instanceID] / s.dispatchTotal, true
}

// dispatchMinSamples 是派发份额可用的最小有效样本量。
//
// 衰减计数的有效样本量约为 1/(1-dispatchDecay) = 200，
// 取 30 作为下限：低于它说明服务刚启动或长时间空闲，
// 此时占比的分母太小、噪声太大，不如让调用方退回瞬时并发。
//
// 注意阈值不能取得太高：样本是从 0 开始积累的，
// 门槛就是"门控失效期"的长度。30 次派发在 23 req/s 下约 1.3 秒，
// 而若取 200（即一个完整窗口），服务启动后头 8.7 秒门控都不生效，
// 足够亲和把倾斜建立起来。
const dispatchMinSamples = 30.0

// releaseReservation 释放一次预留（并发名额与 Token 工作量一起）。
//
// 由 Lease.Commit（预留移交给真实计数）与 Lease.Cancel（提前返回）调用。
// 手工调用它只应该出现在"确实需要绕过租约"的场景；正常请求路径一律走租约，
// 否则又会回到"某条分支漏掉释放、预留长期偏高"的老问题上。
//
// tokens 传 0 表示调用方不知道该次预留占用多少 Token 工作量
// （兼容只有"实例 ID"可用的旧调用点）。此时按当前预留的**平均值**释放，
// 而不是整份清零：清零会让仍在途的其它预留的工作量凭空消失，
// 使 Token 预算暂时低估、放进来过多请求。
//
// lane 是该次释放所属的档位，用于**容量释放事件的定向唤醒**（第 6 步）。
// 它是"提示"而不是"判定"：`LaneUnspecified` 表示释放点不知道档位，
// 队列会做一次普通的放行；这不会造成任何正确性问题，只影响唤醒精度。
func (s *Scheduler) releaseReservation(instanceID string, tokens int64, lane QueryLane) {
	if s == nil || instanceID == "" {
		return
	}
	s.mu.Lock()
	r, ok := s.reserved[instanceID]
	if !ok || r.count <= 0 {
		s.mu.Unlock()
		return
	}
	if tokens <= 0 && r.tokens > 0 {
		tokens = r.tokens / int64(r.count)
	}
	r.tokens -= tokens
	if r.tokens < 0 {
		r.tokens = 0
	}
	r.count--
	if r.count == 0 {
		delete(s.reserved, instanceID)
	}
	q := s.queue
	s.mu.Unlock()

	// 容量释放事件：**必须在释放出 s.mu 之后发布**。
	//
	// 原因只有一条：队列的放行调度会回调 `Scheduler.Pick`（原子复检 + 选点
	// + 租约），而 Pick 要拿 s.mu。若在持锁时发布，锁序就会变成
	// s.mu → q.mu → s.mu，构成自锁死。锁外的这一次发布既没有新增锁序，
	// 也让"释放"与"唤醒"之间没有空窗（事件在释放完成后立刻可见）。
	if q != nil && q.Enabled() {
		q.publishRelease(CapacityRelease{InstanceID: instanceID, Lane: lane, Tokens: tokens})
	}
}

// WorkFinisher 是"减少 inflight / Token / decode 计数"的能力形状。
//
// 它由 **M4 的 `*registry.WorkTicket` 满足**（`Finish()` 幂等、nil 安全）。
// 刻意声明成本地接口而不是 import M4：M7 只需要"能 Finish"这一件事，
// 依赖方向（M7 → M0, M4）与铁律 1 都不允许 M7 反向定义 M4 的类型，
// 而 `interface{ Finish() }` 让调用方零适配——这正是"接口文档足够用"的形态。
//
// **为什么必须由 M7 来调用它**（缺陷 F11）：`work.Finish()` 是"减少计数"、
// `publishRelease` 是"唤醒"。修复前它们分居 M11 与 M7 两段，顺序只由
// `internal/api/server.go` 的一条注释保证，全仓没有任何机器判据。
// 现在计数与发布在 `FinishWork` 的**同一次调用**里，且顺序写死在实现里，
// 调用方**没有**"只发布不减少"的写法可用。
type WorkFinisher interface {
	Finish()
}

// FinishWork 是 M7 侧**唯一的请求结束入口**（缺陷 F11 的修复）。
//
// 它在**一次调用**里完成两件事，且顺序不可颠倒：
//
//	① work.Finish()  —— 真正减少 inflight / Token 工作量 / decode 流计数
//	② publishRelease —— 发布一次容量释放事件（实例 + lane）
//
// **为什么必须是一个函数而不是两行相邻的调用**：F11 之前，"先释放后唤醒"
// 这条不变量只由一条注释保证，而释放点有两个（M11 的结束路径与 M7 的
// `Lease.Commit/Cancel`），全仓没有断言或结构约束。注释不会在重构时报警。
// 现在：
//
//	· 调用方只有 `FinishWork` 一个口，**拿不到**"只发布、不减少"的组合；
//	· `Queue.publishRelease` 已收回包内 ⇒ M7 之外的模块无法发布事件；
//	· 两处发布点（本函数与 `releaseReservation`）都保证"先减后发"，由
//	   `queue_release_test.go` 的 `TestF11ReleaseNeverPublishesBeforeDecrement`
//	   **源码扫描 + 行为**双重判定：把顺序倒过来、或在别处补一次发布，
//	   该用例变红。
//
// ⚠️ 它**不减** `s.reserved`：并发名额与 Token 预留在请求**开始**时已由
// `Lease.Commit` 归还（那样才能让"决策 → 计数"的环路没有空窗）。
// 请求结束时 M7 侧仍持有的是"已提交的在途"，它的计数权威在 M4 的
// `WorkTicket` 上，因此由入参 `work` 承担。在本函数里再减一次预留会把
// **别的**在途请求的预留偷掉，使实例被低估。
//
// 它不改变任何调度判定：能不能放行仍然只由 `Pick` 的原子准入决定，
// 事件只是"这里刚腾出容量"的提示。
func (s *Scheduler) FinishWork(work WorkFinisher, instanceID string, class OutputClass) {
	if s == nil || instanceID == "" {
		return
	}
	// ① 先减计数（M4 的 WorkTicket.Finish；幂等、nil 安全）。
	if work != nil {
		work.Finish()
	}
	// ② 再发布。两步之间没有分支：这是"调用方拿不到半个动作"的含义。
	s.publishCapacityRelease(instanceID, LaneOf(class))
}

// publishCapacityRelease 发布一次容量释放事件（不触及 M7 的预留账本）。
//
// 与 `releaseReservation` 的区别只有一个：后者同时归还并发名额与 Token
// 预留，本函数只发事件。两条路径都满足"发布晚于计数变化"：
//
//	releaseReservation: 锁内 r.count-- / r.tokens -=  → 出锁 → publishRelease
//	FinishWork:         work.Finish()（减少 M4 计数） →      publishRelease
//
// 之所以保留两个入口而不是合并：它们分别对应"预留的归还"与"在途的归还"，
// 是**两个不同时点**的释放（开始 / 结束），合并会让其中一个时点失去唤醒。
// 但它们共用**同一个** `Queue` 与同一个 `publishRelease`，不存在第二套队列。
func (s *Scheduler) publishCapacityRelease(instanceID string, lane QueryLane) {
	q := s.Queue()
	if q == nil || !q.Enabled() {
		return
	}
	q.publishRelease(CapacityRelease{InstanceID: instanceID, Lane: lane})
}

// NotifyCapacityRelease 是 F11 修复**之后保留的兼容入口**。
//
// Deprecated: 它没有 M4 的工作凭据（`WorkFinisher`），因此**结构上无法**
// 保证"先减计数、再唤醒"——它只能发布事件。请改用
//
//	Scheduler.FinishWork(work, instanceID, class)
//
// 它一次调用就完成"减少计数 + 发布释放"，调用方不可能只做一半。
// 保留本方法只是为了不让既有调用方在**非本模块**的改动落地前编译不过；
// 一旦 M11 改调 `FinishWork`，本方法应予删除（已登记在
// `docs/interfaces/routing.md` 的变更记录里）。
func (s *Scheduler) NotifyCapacityRelease(instanceID string, class OutputClass) {
	if s == nil || instanceID == "" {
		return
	}
	s.publishCapacityRelease(instanceID, LaneOf(class))
}

// Release 释放之前为实例预留的名额。
//
// 保留它是为了兼容"先 reserve 再手工配对"的调用方（主要是测试）。
// 生产请求路径应该用 Pick 返回的 Lease——它同时携带并发与 Token
// 两份预留，而这里只能按平均值猜测 Token 部分。
func (s *Scheduler) Release(instanceID string) {
	s.releaseReservation(instanceID, 0, LaneUnspecified)
}

// reservedTokensFor 返回某实例已预留但尚未移交的 Token 工作量。
func (s *Scheduler) reservedTokensFor(instanceID string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reserved[instanceID]
	if !ok || r.count <= 0 {
		return 0
	}
	if time.Since(r.updatedAt) > reservationTTL {
		// 与 reservedFor 同一套自愈逻辑：泄漏的预留必须能被清掉，
		// 否则 Token 预算会长期偏高，实例被无理由地判定为过载。
		delete(s.reserved, instanceID)
		return 0
	}
	return r.tokens
}

// liveTokensFor 返回某实例的实时 Token 工作量（不含预留），供诊断与 detail 文案使用。
func (s *Scheduler) liveTokensFor(instanceID string) int64 {
	if s.reg == nil {
		return 0
	}
	if inst := s.reg.Get(instanceID); inst != nil {
		return inst.TokensInflight()
	}
	return 0
}

// overloadStateOf 读取某实例当前的过载状态（**不推进状态机**）。
//
// 与 updateOverloadState 分开的理由：诊断接口（Explain）必须保持只读契约，
// 而"推进状态机"是一次写。让诊断行为改变被诊断的系统，
// 与 M9 里"空 body 不写亲和缓存"要防的是同一类问题。
func (s *Scheduler) overloadStateOf(instanceID string) OverloadState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.overload[instanceID]; ok {
		return rec.state
	}
	return OverloadNormal
}

// reservation 是一个实例的预留记录。
type reservation struct {
	count int
	// tokens 是该实例已预留但尚未移交的 Token 工作量之和。
	//
	// 它与 count 必须一起维护：只预留并发名额时，一批长请求会同时
	// 通过 Token 预算检查（因为它们的排查看的是同一个历史值），
	// 然后一起涌入——这正是"并发请求同时看到实例空闲"在 Token 维度上的形态。
	tokens int64
	// updatedAt 用于超时自愈：预留本应是短暂状态，
	// 若长时间未更新且计数不归零，说明有路径漏掉了 Release。
	updatedAt time.Time
}

// reservedFor 返回实例当前的预留数，并顺带做过期清理。
//
// 超时自愈的必要性：预留是"乐观计数"，任何一条漏掉 Release 的路径
// 都会让它永久偏高，进而让门控长期低估该实例——那会把一个健康实例
// 变成"看起来永远超额"的坏节点，比不做预留更糟。
//
// 取 30 秒作为上限：正常请求的端到端耗时远小于它（实测 P99 约 1 秒），
// 因此超过这个时限仍未被释放的预留必定是泄漏。
func (s *Scheduler) reservedFor(instanceID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reserved[instanceID]
	if !ok {
		return 0
	}
	if r.count > 0 && time.Since(r.updatedAt) > reservationTTL {
		delete(s.reserved, instanceID)
		return 0
	}
	return r.count
}

// reservationTTL 是预留记录的最长存活时间，用于自愈泄漏。
const reservationTTL = 30 * time.Second

// effectiveInflight 返回"真实在途 + 未提交的预留"，作为准入与公平份额判断的输入。
//
// 必须把两者相加，而不是只用真实在途：
// 真实在途滞后于决策，而预留正是为了补上这段滞后。
//
// **读取顺序是关键，不能颠倒。** 必须"先读预留，再读真实在途"：
//
//	提交路径是 OnRequestStart()（真实 +1）→ Commit()（预留 -1），
//	两步之间必然存在一个窗口。若先读真实在途、后读预留，
//	就可能读到"真实 +1 之前"的值与"预留 -1 之后"的值，
//	两者相加为 0 —— 一个正在被占用的名额被完全漏掉，准入就会超卖。
//	反过来（先预留后真实）最坏情况是短暂多算一个（读到了 -1 之前的预留
//	与 +1 之后的真实），方向是**保守**的：宁可少放一个，也不超卖。
//
// 另外这里刻意不使用调用方传入的 InstanceView.Signals.Concurrency：
// 快照是 Pick 开始时取的，几十个并发决策之间它已经过期，
// 用它做准入判断会让同一批请求一起挤进同一个实例——
// 实测中并发峰值冲到上限的 1.5 倍（上限 8 实测峰值 12）。
func (s *Scheduler) effectiveInflight(v registry.InstanceView) int64 {
	return s.effectiveInflightFrom(v, nil)
}

func (s *Scheduler) effectiveInflightFrom(v registry.InstanceView, load *schedLoad) int64 {
	// 1) 先读预留。
	var reserved int64
	if load != nil {
		reserved = int64(load.reserved[v.ID])
	} else {
		reserved = int64(s.reservedFor(v.ID))
	}

	// 2) 再读注册中心里的**实时**在途计数。
	live := v.Signals.Concurrency
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			live = inst.InFlight()
		}
	}
	return live + reserved
}

// schedLoad 是一次 Pick/Explain 开始时的调度读数。
//
// 打分公式不变。变化只在读取次数：原先每个候选都会重新锁 s.mu
// 去读预留、Token 预留、派发份额和门控余量。32 个候选、数千个并发
// Pick 会在这把锁上排成队。这里在决策开始时读一次，本轮候选共用。
// tryReserve 与租约释放仍读实时表，快照不参与准入提交。
type schedLoad struct {
	maxConc          int64
	concurrencyScale int64
	reserved         map[string]int
	reservedTokens   map[string]int64
	totalReserved    int
	dispatches       map[string]float64
	dispatchTotal    float64
	margin           float64
}

// setConcurrencyScale uses one common pre-selection snapshot for all nodes.
// Include uncommitted reservations so a burst remains visible before BeginWork.
// The admission ceiling is a safety limit, not the scale of current demand.
func (load *schedLoad) setConcurrencyScale(views []registry.InstanceView) {
	load.concurrencyScale = 1
	for _, v := range views {
		if n := v.Signals.Concurrency + int64(load.reserved[v.ID]); n > load.concurrencyScale {
			load.concurrencyScale = n
		}
	}
}

// dispatchShare 与 Scheduler.dispatchShare 同一口径，只是不再加锁。
func (load *schedLoad) dispatchShare(instanceID string) (float64, bool) {
	if load == nil || load.dispatchTotal < dispatchMinSamples {
		return 0, false
	}
	return load.dispatches[instanceID] / load.dispatchTotal, true
}

// captureSchedLoad 在一把 s.mu 下复制预留与派发份额，并清掉过期预留。
//
// 过期规则与 reservedFor / totalReserved 相同：超过 reservationTTL
// 仍未释放的预留视为泄漏并删除。复制出来的 map 与调度器之后的写入隔离，
// 所以本轮打分不会和 tryReserve 互相改到同一份表。
func (s *Scheduler) captureSchedLoad() *schedLoad {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	load := &schedLoad{
		maxConc:        s.cfg.MaxConcurrencyPerInstance,
		margin:         s.cfg.CumulativeShareMargin,
		reserved:       make(map[string]int, len(s.reserved)),
		reservedTokens: make(map[string]int64, len(s.reserved)),
		dispatches:     make(map[string]float64, len(s.dispatches)),
		dispatchTotal:  s.dispatchTotal,
	}
	for id, r := range s.reserved {
		if r == nil || r.count <= 0 {
			continue
		}
		if now.Sub(r.updatedAt) > reservationTTL {
			delete(s.reserved, id)
			continue
		}
		load.reserved[id] = r.count
		load.reservedTokens[id] = r.tokens
		load.totalReserved += r.count
	}
	for id, n := range s.dispatches {
		load.dispatches[id] = n
	}
	return load
}

// effectiveTokensInflightFrom 与 effectiveTokensInflight 同序：先预留，后实时。
// load 非空时预留来自本次决策的快照，不再为每个候选锁 s.mu。
func (s *Scheduler) effectiveTokensInflightFrom(v registry.InstanceView, load *schedLoad) int64 {
	var reserved int64
	if load != nil {
		reserved = load.reservedTokens[v.ID]
	} else {
		reserved = s.reservedTokensFor(v.ID)
	}
	live := v.Signals.TokensInflight
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			live = inst.TokensInflight()
		}
	}
	return live + reserved
}

// Explain 返回一次"只打分不决策"的诊断结果，用于排查调度倾斜。
//
// 与 Pick 的区别：它不预留、不改变任何状态，因此可以随时调用而
// 不影响线上行为。存在的理由是——调度倾斜这类问题**只看最终分布
// 无法定位**：必须看到同一时刻两个实例各自的成本分项，
// 才能判断是哪个因子把决策推向了一侧。
//
// 返回每个候选的完整 ScoreBreakdown、集群统计与预留状态。
func (s *Scheduler) Explain(model string, body []byte) ([]ScoreBreakdown, registry.ClusterStats, map[string]int, error) {
	if s.reg == nil {
		return nil, registry.ClusterStats{}, nil, ErrNoEndpoint
	}

	s.mu.Lock()
	cfg := s.cfg
	s.mu.Unlock()
	load := s.captureSchedLoad()

	views := s.reg.Instances(model)
	if len(views) == 0 {
		return nil, registry.ClusterStats{}, nil, ErrNoEndpoint
	}
	if cfg.Strategy == StrategyWeightedCost {
		load.setConcurrencyScale(views)
	}

	stats := registry.StatsFromViews(views)
	stats.MedianTTFTMS = freshMedianTTFT(views, stats.MedianTTFTMS)
	stats.MedianTPOTMS = freshMedianTPOT(views, stats.MedianTPOTMS)
	clusterPrefill := freshMedianPrefill(views, 0)

	needTokens := 0
	if s.est != nil {
		needTokens = s.est.EstimateContextTokens(model, body)
	}
	expectedOutput := parseExpectedOutputTokens(body, cfg)

	// 诊断口径与决策口径保持一致：分池开启时按同一档位权重打分，
	// 否则 Explain 给出的成本分与真正决定选点的成本分不是同一个数——
	// 那会让"看一眼"得出的结论与线上行为相反。
	class := cfg.OutputPools.Classify(expectedOutput)
	weights := cfg.Weights
	if cfg.OutputPools.Enabled {
		weights = cfg.OutputPools.WeightsFor(class, cfg.Weights)
	}
	// 诊断口径与决策口径**必须逐字一致**（本次修正的一处既有差异）：
	//
	//	Pick   传给 scoreWith 的是 requiredTokens = needTokens + ContextSafetyMarginTokens
	//	Explain 此前传的是 needTokens
	//
	// 两者相差一个安全余量（默认 128），于是同一个实例的 `ContextRatio`
	// 在决策路径与诊断路径上不是同一个数——`/debug/instances?explain=`
	// 给出的"为什么它被避开"因此可能指向一个线上并不成立的结论。
	// 本次把它对齐，并把 `workTokens`（Token 工作量口径，含预计输出）
	// 按同一公式算出来，供服务曲线的 projected_decode_load 使用。
	requiredTokens := needTokens + cfg.ContextSafetyMarginTokens
	workTokens := needTokens + expectedOutput + cfg.ContextSafetyMarginTokens
	if workTokens < 0 {
		workTokens = 0
	}

	out := make([]ScoreBreakdown, 0, len(views))
	// 诊断口径与决策口径保持一致：亲和覆盖的集群中位数用同一批实例、
	// 同一套 TPOT 取值规则算出来，否则"看一眼"得到的覆盖系数与线上
	// 真正生效的不是同一个数。
	ovrCtx := scoreContext{Config: scoreConfigFrom(cfg), ConfigSet: true, Load: load}
	if cfg.AffinityOverride.Enabled {
		ovrCtx.AffinityOverride.Enabled = true
		ovrCtx.AffinityOverride.MedianPressure, ovrCtx.AffinityOverride.MedianValid =
			s.clusterMedianDecodePressure(views, stats)
		ovrCtx.OverloadStates = make(map[string]OverloadState, len(views))
		for _, v := range views {
			ovrCtx.OverloadStates[v.ID] = s.overloadStateOf(v.ID)
		}
		// 与 Pick 同口径：诊断看到的亲和有效值必须就是决定选点的那个值。
		// ⚠️ 已知差异（先于本次改动存在）：诊断接口以 nil body 调用打分，
		// 因此 PrefixKey 在诊断面上恒为空串 ⇒ 热点份额系数不参与诊断打分。
		// 这与 ContextNorm 的口径差异同源（诊断与决策的输入不同），
		// 在接口文档里写明。
		ovrCtx.PrefixKey = s.prefixKeyOf(body)
		ovrCtx.ClusterSize = len(views)
		ovrCtx.AffinityKey = ovrCtx.PrefixKey
	} else if s.affinity != nil {
		ovrCtx.AffinityKey = s.prefixKeyOf(body)
	}
	for _, v := range views {
		b := s.scoreWith(v, requiredTokens, stats, weights, body, ovrCtx)
		b.PromptTokens = needTokens
		applyInputFirstTokenCost(&b, v, needTokens, cfg)
		b.ExpectedOutputTokens = expectedOutput
		b.OutputClass = class.String()
		b.EffectiveTokensInflight = s.effectiveTokensInflightFrom(v, load)
		b.RawTokensInflight = v.Signals.TokensInflight
		if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			s.applyWeightedPredictionGuard(&b, class, cfg.PredictionGuard, time.Now(), v.Signals.LastSampleAt, v.Signals.EWMASamples > 0)
		}
		if cfg.Overload.Enabled {
			// 只读当前状态，**不推进状态机**：诊断行为不得改变被诊断的系统。
			ev := s.evaluateOverload(v, stats, cfg)
			b.TokenRatio = ev.TokenRatio
			b.TPOTWorsenStreak = ev.WorsenStreak
			b.OverloadState = s.overloadStateOf(v.ID).String()
		}
		if cfg.Strategy == StrategyEstimatedCompletion {
			eta := s.estimateEta(v, needTokens, expectedOutput, stats, clusterPrefill, cfg)
			b.EtaMS = clampEta(eta.EtaMS)
			b.EtaQueueMS, b.EtaPrefillMS, b.EtaDecodeMS = eta.QueueMS, eta.PrefillMS, eta.DecodeMS
			b.EtaSource = eta.Source
			b.EtaImputed = !eta.Valid
			b.DecodeCapacity = eta.Capacity
			b.InstantTPOTMS = eta.TPOTMS
			b.InstantTPOTValid = eta.TPOTValid
			b.Cost = b.EtaMS
			b.CostUnit = "ms"
		}
		if cfg.Strategy == StrategyCapacityAware {
			// 容量感知模式下 Explain 必须用**同一个准则**算出 Cost，
			// 否则诊断接口给出的成本分与真正决定选点的那个数不是一回事——
			// 那会让"看一眼"得出的结论与线上行为相反（与分池、亲和覆盖
			// 在 Explain 上的处理同一条要求）。
			//
			// advance=false：**只读最近一次有效吞吐，不推进 EWMA**。
			// 让诊断行为改变被诊断的系统，与禁止事项 11 对过载状态机的要求
			// 同源。代价是诊断看到的吞吐是"上一次写入的值"而不是含本次
			// 观测的新值——这个偏差在 `capacity_source=last` 上是可见的。
			work := s.capacityScoreOf(v, stats, cfg.Capacity, false)
			b.Cost = work.Score
			b.CostUnit = "capacity"
			b.CapacityWork = work.Total
			b.CapacityWorkRunning = work.Running
			b.CapacityWorkWaiting = work.Waiting
			b.CapacityWorkTokens = work.Tokens
			b.CapacityTokensPerSec = work.TokensPerSecond
			b.CapacitySource = work.CapacitySource
			b.CapacityStale = work.CapacityStale
			b.WaitingRequestsSource = work.WaitingSrc
			b.KVPressurePenalty = work.KVPenalty
			b.KVPressureRatio = work.KVRatio
			b.KVPressureValid = work.KVValid
			b.P95TPOTMS = work.P95TPOTMS
			b.PredictedWaitMS = work.PredictedWaitMS
			b.Uncertainty = work.Uncertainty
			// KV 硬过滤的状态也**只读**地标出来：否则诊断看到某个实例
			// 分数最低却"没被选中"，会以为调度器选错了，而真相是它被
			// 硬过滤剔除了。advance=false 保证这一步不推进迟滞状态。
			if _, detail, drop := s.kvPressureVerdict(v, cfg.Capacity, false); drop {
				b.OverloadState = string(ReasonKVPressure) + ": " + detail
			}
		}
		if cfg.Strategy == StrategyServiceCurve {
			// 服务曲线模式下 Explain 必须用**同一个函数**算出预测值与
			// 排序键，否则诊断接口给出的比值与真正决定选点的那个数
			// 不是一回事——那会让"看一眼"得出的结论与线上行为相反
			// （与分池、亲和覆盖、容量感知在 Explain 上的处理同一条要求）。
			//
			// 与 Pick 的唯一差别是 `advance=false` 的预算推导：
			// **不冻结**按档基线（冻结写状态）。这与禁止事项 11
			// "不得在 Explain 路径上推进过载状态机"同源。
			cell, cellOK := s.ServiceCellFor(v.ID, class)
			proj := s.projectService(v, stats, cell, cellOK,
				needTokens, expectedOutput, workTokens, 0, clusterPrefill, cfg)
			b.PredictedTTFTMS = proj.PredictedTTFTMS
			b.PredictedTPOTMS = proj.PredictedTPOTMS
			b.PredictedQueueWaitMS = proj.QueueWaitMS
			b.PredictedPrefillMS = proj.PrefillMS
			b.ShadowPredictedQueueWaitMS = proj.ShadowPredictedQueueWaitMS
			b.QueuePredictionSource = proj.QueuePredictionSource
			b.QueueModelConfidence = proj.QueueModelConfidence
			b.QueueModelKneePressure = proj.QueueModelKneePressure
			b.QueueModelSlopeMSPerPressure = proj.QueueModelSlopeMSPerPressure
			b.QueueModelSamples = proj.QueueModelSamples
			b.QueueModelValid = proj.QueueModelValid
			b.ProjectedDecodeLoad = proj.ProjectedLoad
			b.DecodeLoadComparison = proj.DecodeLoadComparison
			b.ProjectedDecodeTokens = proj.ProjectedTokens
			b.ProjectedActiveStreams = proj.ProjectedStreams
			b.KneeConcurrency = proj.Knee
			b.ServiceAmplification = proj.Amplification
			b.SignalConfidence = proj.Confidence
			b.ServiceCurveSource = proj.TPOTSource
			b.TPOTCaliber = proj.TPOTCaliber
			b.ServiceCellSamples = proj.CellSamples
			b.CostUnit = "ratio"
			// 诊断面与决策面同口径：这里的 `PrefixSavingTokens` 与 `Pick`
			// 里填的是**同一个**门控后排序键（`TieSavingTokens()`）。
			// 两处必须同一语义：诊断面若仍填未门控值，"排序键用了什么"
			// 在 `?explain=` 上就不可复核（缺陷 A4 的报告面残留）。
			b.PrefixSavingTokens = b.TieSavingTokens()
		}
		// 动态并发与尾保护：**只读**（advance=false），不推进冷却、
		// 不推进连续窗口计数、不改变槽位。诊断行为不得改变被诊断的系统。
		if _, cv, _ := s.effectiveAdmissionBudget(v, cfg, time.Now(), false); cv.Enabled {
			b.AdaptiveSlots = cv.Slots
			b.TailGuard = cv.InGuard
			b.TailGuardReason = cv.GuardReason
			b.TailMS = cv.TailMS
			b.BaselineTPOTMS = cv.BaselineMS
			b.TailValid = cv.TailValid
		}
		out = append(out, b)
	}

	reserved := make(map[string]int, len(views))
	for _, v := range views {
		reserved[v.ID] = s.reservedFor(v.ID)
	}

	// 服务曲线：预算与排序键在所有候选算完之后统一填。
	// **advance=false**：不冻结按档基线（诊断不得改变被诊断的系统）。
	if cfg.Strategy == StrategyServiceCurve {
		base := s.baselineFor(class, cfg.ServiceCurve, time.Now(), false)
		s.applyBudgets(out, base, cfg.ServiceCurve)
	}
	if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled && len(out) > 0 {
		bestCost := out[0].Cost
		for i := range out {
			bestCost = math.Min(bestCost, out[i].Cost)
		}
		epsilon := weightedTTFTTieEpsilon(out, bestCost, cfg.TieEpsilon, cfg.PredictionGuard)
		weightedTTFTTieCutoff(out, bestCost, epsilon, cfg.PredictionGuard)
	}

	return out, stats, reserved, nil
}

// ReservedSnapshot 返回各实例当前的预留数，供诊断接口观测。
//
// 存在的理由：预留是"乐观计数"，任何一条漏掉 Release 的路径都会让它
// 持续偏高，进而让公平份额门控把健康实例误判为超额并长期剔除——
// 表现为"请求在网关内挂起、实例被无理由跳过"。
// 把预留数暴露出来，这类泄漏就从"看不见"变成"一眼可见"。
func (s *Scheduler) ReservedSnapshot() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]int, len(s.reserved))
	now := time.Now()
	for id, r := range s.reserved {
		if r.count > 0 && now.Sub(r.updatedAt) > reservationTTL {
			delete(s.reserved, id)
			continue
		}
		out[id] = r.count
	}
	return out
}

// TotalReserved 返回全部实例的预留总数。
func (s *Scheduler) TotalReserved() int { return s.totalReserved() }

// ResetDispatchForTest 清空派发份额统计、预留计数与过载状态机。
//
// 仅供对照实验与诊断接口使用，不应出现在请求路径上。
//
// 为什么必须能清空：派发份额与过载状态都是**跨请求累积**的状态，
// 对照实验的每一轮若继承上一轮的倾斜历史或过载状态，第二轮的头几秒
// 会基于上一轮的状态做决策，两轮就不再是独立样本。
//
// 清空 reserved 在请求在途时调用是安全的：漏掉的 Release 只会
// 命中不存在的键并直接返回，不会把计数减成负数。
func (s *Scheduler) ResetDispatchForTest() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dispatches = nil
	s.dispatchTotal = 0
	s.reserved = nil
	s.overload = nil
}

// allAtCapacity 判断"全部剔除原因都是忙而不是坏"。
//
// 必须要求**每一个**剔除原因都属于"忙"这一族：只要有一个实例是因为
// 不健康或熔断被剔除，就说明集群里确实有坏节点，此时返回 ErrNoEndpoint
// （后端故障语义）比返回"过载"更准确——不能用一个实例的"忙"
// 去掩盖另一个实例的"坏"。
//
// "忙"包含六个原因：
//
//	ReasonConcurrency           并发请求数达到上限
//	ReasonOverloaded            三级过载门判定为过载（按 Token 工作量与 decode 压力）
//	ReasonCongested             三级过载门判定为拥塞（只接短请求）
//	ReasonOutputPoolExcluded    长短请求分池把本实例排除在该档位的实例池之外
//	ReasonXLongQuota            超长档在该实例上的严格 Token 配额已满
//	ReasonTokenRate             每实例 Token 速率限制已达上限
//
// 后三者是本次新增的。它们描述的都是"系统没坏，是策略或额度限制"，
// 因此必须映射到 503（可重试）而不是 502（故障）。
//
// 特别是 ReasonOutputPoolExcluded：若把它算成"坏"，那么"超长档池里唯一
// 的实例正忙、池外实例都健康"这种完全正常的背压会被报成网关故障。
// ReasonTokenRate 同理：它表达的是"以这个速度往这个实例灌 Token 太快了"，
// 而不是"这个实例坏了"。
func allAtCapacity(rejected []Rejected) bool {
	if len(rejected) == 0 {
		return false
	}
	for _, r := range rejected {
		switch r.Reason {
		case ReasonConcurrency, ReasonOverloaded, ReasonCongested,
			ReasonOutputPoolExcluded, ReasonXLongQuota, ReasonTokenRate,
			// 第 8 项的两道准入门的剔除同样属于"忙"族：
			// 把它们算成"坏"会让一次正常的背压被报成 502 网关故障。
			ReasonQueueGate, ReasonCapacityGate, ReasonInputReserved:
		default:
			return false
		}
	}
	return true
}

// hardFilter 判定一个实例是否应被剔除。
//
// requiredTokens 是"输入 + 输出 + 安全余量"，hardRatio 是容量硬上限比例。
func (s *Scheduler) hardFilter(v registry.InstanceView, requiredTokens int, hardRatio float64) (FilterReason, string, bool) {
	return s.hardFilterLoaded(v, requiredTokens, hardRatio, nil)
}

func (s *Scheduler) hardFilterLoaded(v registry.InstanceView, requiredTokens int, hardRatio float64, load *schedLoad) (FilterReason, string, bool) {
	if !v.Healthy {
		return ReasonNotHealthy, v.LastErr, true
	}
	if v.Breaker == registry.BreakerOpen {
		return ReasonBreakerOpen, "熔断冷却中", true
	}

	// 上下文容量：按比例留余量，而不是"刚好放得下就放行"。
	//
	// 旧判定是 requiredTokens > MaxCtx，即允许请求把上下文用到 100%。
	// 边缘状态下 KV cache 没有腾挪空间，后端更容易出现长尾甚至失败；
	// 而且 chat 模板本身也要占 token，实际可用量比 MaxCtx 更小。
	if v.MaxCtx > 0 && requiredTokens > 0 {
		if hardRatio <= 0 {
			hardRatio = 0.90
		}
		ratio := float64(requiredTokens) / float64(v.MaxCtx)
		if ratio > hardRatio {
			return ReasonContextFull,
				fmt.Sprintf("需要 %d tokens 占实例上限 %d 的 %.0f%%（硬上限 %.0f%%）",
					requiredTokens, v.MaxCtx, ratio*100, hardRatio*100), true
		}
	}

	var maxConc int64
	if load != nil {
		maxConc = load.maxConc
	} else {
		s.mu.Lock()
		maxConc = s.cfg.MaxConcurrencyPerInstance
		s.mu.Unlock()
	}

	// 用 effectiveInflight（真实在途 + 未提交的预留）而不是裸的在途计数：
	// 决策发生在 OnRequestStart 之前，裸计数看不到"刚被派发出去但还没开始"的请求，
	// 同批次的并发决策会一起涌向同一个实例。
	inflight := s.effectiveInflightFrom(v, load)
	if maxConc > 0 && inflight >= maxConc && load != nil {
		// A captured reservation may already have been committed into live
		// work. Recheck both under the admission lock before rejecting, using
		// the same lock order as tryReserve. Final admission still rechecks.
		s.mu.Lock()
		inflight = v.Signals.Concurrency
		if s.reg != nil {
			if inst := s.reg.Get(v.ID); inst != nil {
				inflight = inst.InFlight()
			}
		}
		if r := s.reserved[v.ID]; r != nil && time.Since(r.updatedAt) <= reservationTTL {
			inflight += int64(r.count)
		}
		s.mu.Unlock()
	}
	if maxConc > 0 && inflight >= maxConc {
		return ReasonConcurrency,
			fmt.Sprintf("在途 %d（含未提交预留）已达上限 %d", inflight, maxConc), true
	}
	return "", "", false
}

// scoreContext 是一次打分中**所有候选共享**的输入。
//
// 单独打包而不是让每个候选各自去算：集群 decode 压力中位数是跨实例的量，
// 若在每个候选内部重新计算，同一批候选可能用了不同的基准——
// 那正是"同一时刻两个实例各自算出不同中位数"这类无法解释的偏差的来源。
type scoreContext struct {
	// Config shares this Pick/Explain call's already locked configuration copy.
	// ConfigSet preserves standalone scoring helpers without a shared snapshot.
	Config           scoreConfig
	ConfigSet        bool
	AffinityOverride affinityOverrideInput
	// OverloadStates 是各实例当前的三级过载状态（未启用过载门时为 nil）。
	OverloadStates map[string]OverloadState

	// PrefixKey 是本次请求的可共享前缀标识（来自 M9，经 M12 注入的
	// `PrefixKeyProvider`）。空串表示没有可共享前缀 ⇒ 热点治理不生效。
	//
	// 它放在 scoreContext 而不是各候选里：同一次决策的全部候选看的是
	// **同一个**前缀，各算一遍不仅浪费哈希，还会在"前缀哈希缓存按请求体
	// 失效"的边界上出现同一批候选用了两个不同哈希的不可解释状态。
	PrefixKey string
	// Load 是本次决策开始时的预留与派发份额快照。非空时，打分和硬过滤
	// 不再为每个候选重新抢 s.mu。数值口径与逐候选加锁相同，只是同一次
	// 决策里 32 个候选共用这一份读数。
	Load *schedLoad
	// AffinityKey 是同一份前缀哈希，专供亲和权重查询。
	// 热点份额关闭时 PrefixKey 保持为空（那一层仍不参与），但打分仍然
	// 需要这一次哈希，否则每个候选都会重新规范化请求体。
	AffinityKey string
	// ClusterSize 是本次决策的**候选实例数**，用于把热点份额上限表达成
	// "公平份额的 (1 + cumulative_share_margin) 倍"。
	//
	// 用候选数而不是"配置里的实例总数"：分母必须是**当前真正在竞争这个
	// 前缀的实例数**，否则扩容/缩容期间份额判据会指向一个不存在的集群。
	ClusterSize int
}

// scoreConfig 是打分路径需要的那几个配置标量。
//
// **为什么把它们打包一次取出**（热路径复核的两处问题合并解决）：
//
//   - 原来 `scoreWith` 为读 4 个标量**连续加锁 4 次**，每次只读一个
//     float64；而 `scoreWith` 是**每候选调用一次**的。合并成一次临界区是
//     零风险的优化（只读、无写、无副作用）。
//   - 更严重的是另外三处（HysteresisBonus / ExplorationBonus /
//     AffinityOverride）**完全不加锁**读 `s.cfg`，而写侧 `SetWeights`
//     持锁写同一个结构体。字段不重叠时不会崩，但这是一处真实的读写并发，
//     而本机 `-race` 不可用（cgo 缺失），靠工具发现不了。
//
// 打包之后两个问题一起消失：加锁次数从 4 次降到 1 次，且**没有任何路径
// 在锁外读 `s.cfg`**。
type scoreConfig struct {
	Strategy                  string
	TPOTSignalEvidence        bool
	MaxConcurrencyPerInstance int64
	TTFTNormalizeMS           float64
	QueueNormalize            float64
	TPOTNormalizeMS           float64
	DecodeQueueNormalize      float64
	DecodeTokensNormalize     float64
	HysteresisBonus           float64
	ExplorationBonus          float64
	AffinityOverride          AffinityOverrideConfig
	// CumulativeShareMargin 是"份额上限的余量"，热点前缀的**软归属**上限
	// 复用它：`cap = (1/cluster_size) × (1 + margin)`。
	//
	// 复用一个既有键而不是新增：它与既有的"派发份额门控"回答的是**同一个
	// 问题**（"某一侧是不是长期拿走了大部分流量"），只是分母从"全实例"
	// 收窄到"单前缀"。给两处各配一个余量只会多出一种配错的方式。
	CumulativeShareMargin float64
}

// scoreConfigSnapshot 一次性取出打分路径的配置标量（单次加锁）。
func (s *Scheduler) scoreConfigSnapshot() scoreConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return scoreConfigFrom(s.cfg)
}

func scoreConfigFrom(c Config) scoreConfig {
	return scoreConfig{
		Strategy:                  c.Strategy,
		TPOTSignalEvidence:        c.PredictionGuard.Enabled && c.PredictionGuard.WeightedTPOTMaxRatio >= 1,
		MaxConcurrencyPerInstance: c.MaxConcurrencyPerInstance,
		TTFTNormalizeMS:           c.TTFTNormalizeMS,
		QueueNormalize:            c.QueueNormalize,
		TPOTNormalizeMS:           c.TPOTNormalizeMS,
		DecodeQueueNormalize:      c.DecodeQueueNormalize,
		DecodeTokensNormalize:     c.DecodeTokensNormalize,
		HysteresisBonus:           c.HysteresisBonus,
		ExplorationBonus:          c.ExplorationBonus,
		AffinityOverride:          c.AffinityOverride,
		CumulativeShareMargin:     c.CumulativeShareMargin,
	}
}

// score 计算单个实例的成本分。
//
// decode 负载的中位数基准经 stats.MedianTPOTMS 传入（调用方已用
// freshMedianTPOT 覆盖过），与 MedianTTFTMS 的处理方式完全对称。
func (s *Scheduler) score(v registry.InstanceView, requiredTokens int, stats registry.ClusterStats, w Weights, body []byte) ScoreBreakdown {
	return s.scoreWith(v, requiredTokens, stats, w, body, scoreContext{})
}

// scoreWith 是 score 的完整形态，额外接收跨候选共享的打分上下文。
// affinityWeight 优先用本轮已经算好的前缀哈希。没有哈希或提供方
// 不支持按键查询时，退回按请求体计算，分数与原来的 Affinity 相同。
func (s *Scheduler) affinityWeight(model, instanceID string, body []byte, prefixKey string) float64 {
	if s == nil || s.affinity == nil {
		return 0
	}
	if prefixKey != "" {
		if keyed, ok := s.affinity.(AffinityFromKey); ok {
			return keyed.AffinityFromKey(model, instanceID, prefixKey)
		}
	}
	return s.affinity.Affinity(model, instanceID, body)
}

func (s *Scheduler) scoreWith(v registry.InstanceView, requiredTokens int, stats registry.ClusterStats, w Weights, body []byte, sc scoreContext) ScoreBreakdown {
	// Pick/Explain already acquired the config once. All their candidates use
	// that same copy; standalone score calls still acquire their own snapshot.
	var scfg scoreConfig
	if sc.ConfigSet {
		scfg = sc.Config
	} else {
		scfg = s.scoreConfigSnapshot()
	}

	// 有效的在途负载：真实在途 + 尚未提交的预留。
	// 评分必须看到与硬过滤同一份口径，否则会出现
	// "过滤时说它满了、评分时又说它很空"的自相矛盾。
	inflight := s.effectiveInflightFrom(v, sc.Load)

	b := ScoreBreakdown{
		InstanceID:                v.ID,
		Capacity:                  v.Capacity,
		BackendIdentityGeneration: v.IdentityGeneration,
		RawInflight:               v.Signals.Concurrency,
		EffectiveInflight:         inflight,
		RawQueue:                  v.Signals.QueueDepth,
		RawGPU:                    v.Signals.GPUUsage,
		GPUDataValid:              v.Signals.GPUValid,
	}

	// --- 显存/计算水位 ---
	// 数据无效时用 0.5 而不是 0：既不能假设它空闲（会灌流量），
	// 也不该假设它满载（会饿死它）。取中间值表示"不确定"。
	if v.Signals.GPUValid {
		b.GPUNorm = clamp01(v.Signals.GPUUsage)
	} else {
		b.GPUNorm = 0.5
	}

	// --- 并发占比 ---
	// Weighted cost compares current demand; a loose safety ceiling must not
	// erase the effect of locally added work between backend scrapes. Other
	// strategies retain their original diagnostic/fallback normalization.
	denom := float64(stats.MaxConcurrency)
	if scfg.Strategy == StrategyWeightedCost {
		if sc.Load != nil {
			denom = float64(sc.Load.concurrencyScale)
		}
	} else if maxConc := float64(scfg.MaxConcurrencyPerInstance); maxConc > denom {
		denom = maxConc
	}
	if denom <= 0 {
		denom = 1
	}
	b.ConcurrencyScale = denom
	b.ConcurrencyNorm = clamp01(float64(inflight) / denom)

	// --- EWMA TTFT ---
	// 冷启动偏置处理：没有样本的节点用集群中位数作为初值，
	// 而不是 0。否则新节点会被判定为"最快"从而瞬间吸走全部流量。
	ttft := v.Signals.EWMATTFTMS
	if v.Signals.EWMASamples == 0 {
		ttft = stats.MedianTTFTMS
	} else {
		ttft = s.applyStalenessDecay(ttft, stats.MedianTTFTMS, v.Signals)
	}
	b.RawTTFTMS = ttft

	// 记录该实例的 EWMA 是否被判定为"信号陈旧"。
	// 若大量候选都陈旧，说明采样率不足，应当调采集周期而不是继续调权重。
	b.TTFTStale = v.Signals.EWMASamples > 0 && ttft != v.Signals.EWMATTFTMS
	ttftNorm := scfg.TTFTNormalizeMS
	if ttftNorm <= 0 {
		ttftNorm = 3000
	}
	b.TTFTNorm = clamp01(ttft / ttftNorm)

	// --- 队列深度 ---
	if v.Signals.QueueDepthVal {
		qNorm := scfg.QueueNormalize
		if qNorm <= 0 {
			qNorm = 16
		}
		b.QueueNorm = clamp01(float64(v.Signals.QueueDepth) / qNorm)
	} else {
		b.QueueNorm = 0.5
	}

	// --- decode 负载（TPOT 感知路由）---
	//
	// 这一组回答的是"长输出请求该发给谁"。TTFT 只覆盖 prefill：
	// 一个 TTFT 很低但 decode 很慢、或 decode 队列已经排满的实例，
	// 对长输出请求恰恰是最差的选择——而这类请求正是 TPOT 指标关注的
	// 那部分流量。四个因子都遵守同一条语义：
	//
	//	信号有效 → 归一化到 0~1
	//	信号缺失 → 取 0.5（不确定），**绝不当成 0**
	//
	// 取 0 会让"我们不了解的实例"看起来 decode 最空闲，从而吸走全部流量。
	tpotNormMS := scfg.TPOTNormalizeMS
	decodeQueueNorm := scfg.DecodeQueueNormalize
	decodeTokensNorm := scfg.DecodeTokensNormalize
	if tpotNormMS <= 0 {
		tpotNormMS = 50
	}
	if decodeQueueNorm <= 0 {
		decodeQueueNorm = 16
	}
	if decodeTokensNorm <= 0 {
		decodeTokensNorm = 2048
	}

	// TPOT：优先用网关请求路径的 EWMA（所有后端都可得），
	// 其次用后端自报的区间 TPOT，再次回退集群中位数，
	// 三者都没有时按不确定处理。
	//
	// 只用**新鲜**样本：与 applyStalenessDecay 解决的问题同源——
	// 一个很久没被采样的实例，它的 EWMA 停在过去的观测上，
	// 把它当作当前速度会让倾斜自我强化（详细分析见 applyStalenessDecay）。
	// Only the explicitly enabled weighted TPOT term consumes token-unit
	// progress observations. Never substitute the helper's chunk-unit fallback.
	var tokenTPOT float64
	var tokenTPOTValid bool
	if scfg.Strategy == StrategyWeightedCost && w.TPOT > 0 {
		sig := v.Signals
		switch {
		case sig.InstantTPOTTokenSamples <= 0:
			b.TPOTTokenFallbackReason = "no token-unit TPOT sample"
		case sig.InstantTPOTTokenDerived:
			b.TPOTTokenFallbackReason = "token-unit TPOT uses configured chunk conversion"
		case sig.InstantTPOTTokenMS <= 0 || math.IsNaN(sig.InstantTPOTTokenMS) || math.IsInf(sig.InstantTPOTTokenMS, 0):
			b.TPOTTokenFallbackReason = "invalid token-unit TPOT value"
		case sig.InstantTPOTTokenAt.IsZero():
			b.TPOTTokenFallbackReason = "token-unit TPOT timestamp missing"
		case time.Since(sig.InstantTPOTTokenAt) < 0 || time.Since(sig.InstantTPOTTokenAt) > stalenessFull:
			b.TPOTTokenFallbackReason = "token-unit TPOT timestamp outside freshness window"
		default:
			value, valid, source := s.pickInstantTPOT(v, stats)
			if valid && source == "instant_token" {
				tokenTPOT, tokenTPOTValid = value, true
			} else {
				b.TPOTTokenFallbackReason = "token-unit TPOT expired before selection"
			}
		}
	}
	switch {
	case tokenTPOTValid:
		b.RawTPOTMS = tokenTPOT
		b.TPOTSource = "instant_token"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(tokenTPOT / tpotNormMS)
		if scfg.TPOTSignalEvidence {
			b.TPOTSignalValid = true
			b.TPOTSignalAgeMS = math.Max(0, time.Since(v.Signals.InstantTPOTTokenAt).Seconds()*1000)
		}
	case v.Signals.EWMATPOTSamples > 0:
		tpot := s.applyDecodeStalenessDecay(v.Signals.EWMATPOTMS, stats.MedianTPOTMS, v.Signals)
		b.RawTPOTMS = tpot
		b.TPOTSource = "ewma"
		if scfg.TPOTSignalEvidence && !v.Signals.LastDecodeSampleAt.IsZero() {
			b.TPOTSignalValid = true
			b.TPOTSignalAgeMS = math.Max(0, time.Since(v.Signals.LastDecodeSampleAt).Seconds()*1000)
		}
		b.TPOTValid = true
		b.TPOTNorm = clamp01(tpot / tpotNormMS)
	case v.Signals.BackendTPOTMSVal:
		b.RawTPOTMS = v.Signals.BackendTPOTMS
		b.TPOTSource = "backend"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(v.Signals.BackendTPOTMS / tpotNormMS)
	case stats.MedianTPOTMS > 0:
		b.RawTPOTMS = stats.MedianTPOTMS
		b.TPOTSource = "cluster"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(stats.MedianTPOTMS / tpotNormMS)
	default:
		b.TPOTSource = "none"
		b.TPOTValid = false
		b.TPOTNorm = 0.5
	}

	if v.Signals.DecodeQueueDepthVal {
		b.RawDecodeQueue = v.Signals.DecodeQueueDepth
		b.DecodeQueueValid = true
		b.DecodeQueueNorm = clamp01(float64(v.Signals.DecodeQueueDepth) / decodeQueueNorm)
	} else {
		b.DecodeQueueValid = false
		b.DecodeQueueNorm = 0.5
	}

	if v.Signals.DecodingTokensVal {
		b.RawDecodingTokens = v.Signals.DecodingTokens
		b.DecodeTokensValid = true
		b.DecodeTokensNorm = clamp01(float64(v.Signals.DecodingTokens) / decodeTokensNorm)
	} else {
		b.DecodeTokensValid = false
		b.DecodeTokensNorm = 0.5
	}

	if v.Signals.LongRequestSamples > 0 {
		b.RawLongRequest = v.Signals.LongRequestRatio
		b.LongRequestValid = true
		b.LongRequestNorm = clamp01(v.Signals.LongRequestRatio)
	} else {
		b.LongRequestValid = false
		b.LongRequestNorm = 0.5
	}

	// --- 上下文适配度 ---
	//
	// 目标有两层，且它们方向相反，必须同时表达：
	//
	//	1. **别浪费稀缺的长上下文**：4K 请求占满一个 32K 实例是浪费，
	//	   因为长上下文实例是少数。所以容量越富余，成本越高（waste 项）。
	//	2. **别把请求塞到容量边缘**：占用率接近上限时，KV cache 没有腾挪
	//	   空间，长尾延迟与失败概率都会上升。所以越接近上限，成本越高（risk 项）。
	//
	// 旧实现只有 `ratio := need / MaxCtx` 且直接当作成本，方向与注释所述**相反**：
	// ratio 越小成本越低，于是 4K 请求会优先选 32K 实例而不是 8K 实例——
	// 恰好是注释里说要避免的那件事。实测影响：长上下文节点被小请求占满，
	// 真正需要它的长请求只能去小节点，然后被硬过滤剔除。
	//
	// 现在的形态是"带安全余量的最佳适配"（best fit）：
	//
	//	waste = 1 - ratio                 容量富余带来的浪费
	//	risk  = clamp01((ratio-0.8)/0.1)^2 逼近上限带来的风险（0.9 以上由硬过滤拦截）
	//	cost  = 0.7*waste + 0.3*risk
	//
	// 取 0.7/0.3 的理由：浪费是"长期的资源错配"，风险是"这一次可能变慢"，
	// 前者在容量分层明显的集群里更常见也更贵，因此权重更高；
	// 但 risk 不能省——省掉它会让 90% 占用的实例看起来和 20% 占用一样好。
	if v.MaxCtx > 0 && requiredTokens > 0 {
		ratio := clamp01(float64(requiredTokens) / float64(v.MaxCtx))
		waste := 1 - ratio
		const riskStart, riskFull = 0.80, 0.90
		risk := 0.0
		if ratio > riskStart {
			risk = (ratio - riskStart) / (riskFull - riskStart)
			risk = clamp01(risk)
			risk *= risk // 平方：靠近上限时惩罚急剧上升，远离时几乎无感
		}
		b.ContextNorm = clamp01(0.7*waste + 0.3*risk)
		b.ContextRatio = ratio
	} else {
		b.ContextNorm = 0
		b.ContextRatio = 0
	}

	// --- 前缀亲和度（奖励项）---
	//
	// 亲和度必须经过负载门控，这是本项设计中最关键的一步。
	//
	// 问题：如果只因为"某实例很可能缓存了这个前缀"就把请求送过去，
	// 而该实例已经很拥堵，那么省下的 prefill 时间远小于多排的队列时间，
	// 净效果是**延迟变差**。
	//
	// 这不是理论担忧：赛题的压测流量是 50% 重复请求，热点前缀会高度集中
	// 在少数几个前缀上。亲和不加门控会把大量请求持续引向同一批实例，
	// 恰好把负载均衡破坏掉，直接推高 P99——而 P99 正是决赛 30 分的指标。
	//
	// 门控方式：用"剩余容量"作为缩放系数。实例越空闲，亲和奖励越接近满额；
	// 越接近饱和，奖励越趋近 0，负载保护自然接管决策。
	if s.affinity != nil {
		raw := s.affinityWeight(v.Model, v.ID, body, sc.AffinityKey)
		raw = clamp01(raw)
		gd := s.gateDetailAt(v, stats, sc.Load)
		b.AffinityRaw = raw
		b.AffinityGate = gd.Final
		b.InstantGate = gd.Instant
		b.DispatchGate = gd.Dispatch
		b.DispatchShare = gd.Share

		// ---- 动态覆盖前缀亲和（第 5 项方案）----
		//
		// 亲和能省 prefill，但会把相同前缀的请求持续引向同一个实例，
		// 把那个实例的 decode 压力推高——收益被它自己造成的排队吃回去。
		// 这一层按"该实例的 decode 压力相对集群中位数的倍数"缩放亲和奖励：
		//
		//	压力正常      → 系数 1，前缀命中收益全部保留
		//	超过 1.2 倍   → 线性降权
		//	达到 1.5 倍   → 系数 0，打破亲和、换实例
		//	过载门判定过载 → 系数 0（与过载门协同，不重复实现剔除判定）
		//
		// **未启用时系数精确等于 1.0，且下面的乘法被整体跳过**，
		// 因此 AffinityNorm 与引入本机制之前逐位一致。
		// 联合决策的收益侧读数（只有开关开启时才计算：关闭时本层
		// **一次都不参与**，`AffinityNorm` 与引入本项之前逐位一致）。
		var benefit prefixBenefit
		if scfg.AffinityOverride.Enabled {
			benefit = s.prefixBenefitOf(v, stats, time.Now(), true)
		}
		ovr := s.affinityOverrideFor(v, stats, sc.AffinityOverride, sc.OverloadStates[v.ID], scfg.AffinityOverride, benefit)
		b.AffinityOverrideFactor = ovr.Factor
		b.AffinityOverrideMode = ovr.Mode
		b.RawDecodePressure = ovr.Pressure
		b.DecodePressureValid = ovr.PressureValid
		b.ClusterMedianDecodePressure = ovr.MedianPressure
		b.DecodePressureRatio = ovr.Ratio

		norm := raw * gd.Final
		if ovr.Factor != 1 {
			norm *= ovr.Factor
		}

		// ---- 前缀缓存与负载的**联合**决策（第 8 项方案）----
		//
		// 这一层建立在上面两层之上，回答的是它们都回答不了的两个问题：
		//
		//	① 这笔前缀命中**值不值**？
		//	   ratio = prefix_saving_ms / decode_pressure_ms
		//	   ——"多压 1ms 的 decode 积压，能换回几毫秒的 prefill 节省"。
		//	   比值 ≥ 1 时压力判据**不应**据此打破亲和（换回来的不少于
		//	   压进去的）。它作用在 `affinityOverrideFor` 内部（见
		//	   prefixBenefitSoftensPressure），因此 "mode=break ⇒ factor=0"
		//	   这条既有不变式仍然成立。
		//
		//	② 这个热点前缀是不是被**某个实例吃成了独占**？
		//	   factor = clamp01(cap / share)，cap = (1/cluster_size) × (1+margin)
		//	   ——软归属：超发越多惩罚越重，但不归零（归零会让"它是唯一
		//	   持有者"这一事实也一起丢掉）。
		//
		// 两者共用同一个开关（`routing.affinity_override.enabled`）：
		// 它们都属于"按负载约束亲和"这一层，拆成两个开关只会多出一种
		// "一个开一个关"的不可解释状态。**关闭时两者的乘法被整体跳过**。
		if scfg.AffinityOverride.Enabled {
			if f, _, ok := s.prefixHotShareFactor(
				sc.PrefixKey, v.ID, sc.ClusterSize, scfg.CumulativeShareMargin); ok && f < 1 {
				norm *= f
			}
			if ovr.BenefitSoftened {
				s.noteBenefitSoftened(v.ID)
			}
			// 热点份额系数只影响亲和（奖励项），**不影响任何硬过滤或准入**：
			// 打破亲和 ≠ 剔除实例。这条边界与既有覆盖机制完全一致。
		}
		b.AffinityNorm = norm
	}

	// --- 加权求和 ---
	gpu := w.GPU * b.GPUNorm
	concurrency := w.Concurrency * b.ConcurrencyNorm
	ttftCost := w.EWMATTFT * b.TTFTNorm
	queue := w.Queue * b.QueueNorm
	contextCost := w.ContextMismatch * b.ContextNorm
	affinity := -(w.PrefixAffinity * b.AffinityNorm)

	// decode 负载四项。权重为 0 时它们的贡献恒为 0（不依赖信号是否有效，
	// 因为 0 乘以任何有限数都是 0），这就是"向后兼容"的实现保证。
	tpot := w.TPOT * b.TPOTNorm
	decodeQueue := w.DecodeQueue * b.DecodeQueueNorm
	decodeTokens := w.DecodeTokens * b.DecodeTokensNorm
	longRequest := w.LongRequest * b.LongRequestNorm

	// 错误率作为乘性惩罚而非加性因子。
	//
	// 理由：错误率高说明这个节点正在出问题，无论它当前多空闲都不该派流量。
	// 加性因子会被"很空闲"这一项抵消掉，乘性惩罚才能保证错误率高的节点
	// 在任何情况下都被压到后面。
	errPenalty := 1.0 + 2.0*clamp01(v.Signals.EWMAErrorRate)

	// Keep the original addition order, without reading diagnostic maps back
	// into the routing calculation for every candidate.
	base := gpu + concurrency + ttftCost + queue + contextCost + affinity +
		tpot + decodeQueue + decodeTokens + longRequest

	// 归一化到 0~1 便于跨配置比较（权重和可能不为 1）。
	// 归一化放在乘性惩罚之前，保证"错误率翻倍则成本翻倍"这一语义清晰。
	if sum := w.Sum(); sum > 0 {
		base /= sum
	}

	cost := base * errPenalty
	b.Contribution = map[string]float64{
		"gpu": gpu, "concurrency": concurrency, "ewma_ttft": ttftCost,
		"queue": queue, "context": contextCost, "affinity": affinity,
		"ewma_tpot": tpot, "decode_queue": decodeQueue,
		"decode_tokens": decodeTokens, "long_request": longRequest,
		"error_penalty": cost - base,
	}

	// 迟滞：给当前已承载流量的节点一点优势，减少决策抖动。
	if scfg.HysteresisBonus > 0 && v.Signals.Concurrency > 0 {
		cost -= scfg.HysteresisBonus
	}

	// 探索奖励：长时间没被选中（因此没有新样本）的实例获得一点成本优势。
	//
	// 为什么必须有这一项：一个实例一旦因为某个原因失宠（EWMA 偏高、
	// 刚被熔断过、启动晚了），它就收不到流量；收不到流量就没有新样本；
	// 没有新样本，它的 EWMA 就一直是那个偏高的旧值——于是它永远失宠。
	//
	// 现实表现就是"两个同规格实例，一个忙死一个闲着"，整体 P99 变差
	// （实测中确曾出现 70/30 的倾斜）。
	//
	// 探索奖励打破这个闭环：越久没被采样，优势越大，最终会被选中一次；
	// 一旦选中并产生新样本，EWMA 就会更新，评估回到真实水平。
	// 幅度刻意很小（默认 0.02，约为成本满量程的 2%），
	// 只够把长期被忽略的节点拉回竞争，不会干扰正常的负载判断。
	if scfg.ExplorationBonus > 0 && !v.Signals.LastSampleAt.IsZero() {
		idle := time.Since(v.Signals.LastSampleAt)
		if idle > stalenessGrace {
			// 归一化到 [0,1]，超过探索窗口即给满额奖励。
			ratio := float64(idle-stalenessGrace) / float64(explorationWindow)
			if ratio > 1 {
				ratio = 1
			}
			cost -= scfg.ExplorationBonus * ratio
			b.ExplorationBonus = scfg.ExplorationBonus * ratio
		}
	}

	b.Cost = cost
	if scfg.Strategy == StrategyFirstToken {
		b.Cost = firstTokenCost(b.RawTTFTMS, stats.MedianTTFTMS, scfg.TTFTNormalizeMS)
		if v.Signals.EWMASamples > 0 && v.Signals.EWMATTFTMS > 0 &&
			!math.IsNaN(v.Signals.EWMATTFTMS) && !math.IsInf(v.Signals.EWMATTFTMS, 0) {
			// Missing fresh traffic must not make a known slow node look fast.
			observed := firstTokenCost(v.Signals.EWMATTFTMS, b.Cost, scfg.TTFTNormalizeMS)
			b.Cost = math.Max(b.Cost, observed)
			b.TTFTSignalValid = true
			if !v.Signals.LastSampleAt.IsZero() {
				b.TTFTSignalAgeMS = math.Max(0, float64(time.Since(v.Signals.LastSampleAt))/float64(time.Millisecond))
			}
		}
		b.CostUnit = "ms"
		b.PredictedTTFTMS = b.Cost
	}
	return b
}

// attachDecisionInputs runs only after a selected backend has been fixed. It
// adds provenance to already-computed scores and cannot affect ranking.
func attachDecisionInputs(dec *Decision, views []registry.InstanceView) {
	byID := make(map[string]registry.InstanceView, len(views))
	var latestTTFTSample, latestTPOTSample time.Time
	for _, v := range views {
		byID[v.ID] = v
		if v.Signals.EWMASamples > 0 && (v.Signals.LastSampleAt.IsZero() || time.Since(v.Signals.LastSampleAt) <= stalenessFull) && v.Signals.LastSampleAt.After(latestTTFTSample) {
			latestTTFTSample = v.Signals.LastSampleAt
		}
		if v.Signals.EWMATPOTSamples > 0 && (v.Signals.LastDecodeSampleAt.IsZero() || time.Since(v.Signals.LastDecodeSampleAt) <= stalenessFull) && v.Signals.LastDecodeSampleAt.After(latestTPOTSample) {
			latestTPOTSample = v.Signals.LastDecodeSampleAt
		}
	}
	for i := range dec.Candidates {
		if v, ok := byID[dec.Candidates[i].InstanceID]; ok {
			dec.Candidates[i].DecisionInputs = decisionInputsFor(v, dec.Candidates[i])
			for j := range dec.Candidates[i].DecisionInputs {
				e := &dec.Candidates[i].DecisionInputs[j]
				if e.Source == "cluster_aggregate" {
					switch e.Field {
					case "ewma_ttft_ms":
						e.SourceSampleAt = latestTTFTSample
					case "effective_tpot_ms":
						e.SourceSampleAt = latestTPOTSample
					}
				}
			}
		}
	}
}

// decisionInputsFor snapshots the exact per-candidate inputs that can feed
// routing. Values come only from InstanceView captured before selection;
// unavailable values retain their explicit fallback provenance.
func decisionInputsFor(v registry.InstanceView, b ScoreBreakdown) []DecisionInputEvidence {
	s := v.Signals
	localAt := v.CapturedAt
	if localAt.IsZero() {
		localAt = s.UpdatedAt
	}
	backendAt := s.MetricsScrapedAt
	items := []DecisionInputEvidence{}
	add := func(name string, value any, valid bool, participated bool, source string, at time.Time, fallback string) {
		items = append(items, DecisionInputEvidence{Field: name, Value: value, Valid: valid, Participated: participated, Source: source, SourceSampleAt: at, FallbackUsed: fallback != "", FallbackReason: fallback})
	}
	backend := func(name string, value any, valid, participated bool) {
		reason := ""
		if participated && !valid {
			reason = "field unavailable; neutral/unknown value used by routing"
		}
		add(name, value, valid, participated, "backend_scrape", backendAt, reason)
	}
	backend("gpu_usage", s.GPUUsage, s.GPUValid, true)
	backend("backend_running", s.BackendRunning, s.BackendRunningVal, true)
	backend("queue_depth", s.QueueDepth, s.QueueDepthVal, true)
	backend("decode_queue_depth", s.DecodeQueueDepth, s.DecodeQueueDepthVal, b.DecodeQueueValid || b.Contribution["decode_queue"] != 0)
	backend("decoding_tokens", s.DecodingTokens, s.DecodingTokensVal, b.DecodeTokensValid || b.Contribution["decode_tokens"] != 0)
	backend("kv_cache_usage", s.KVCacheUsage, s.KVCacheUsageVal, b.KVPressureValid)
	backend("backend_tpot_ms", s.BackendTPOTMS, s.BackendTPOTMSVal, b.TPOTSource == "backend")
	backend("backend_decode_tokens_ps", s.BackendDecodeTokensPS, s.BackendDecodeTokensPSVal, b.ServiceCurveSource == "backend_metrics")
	backend("backend_prompt_tokens_ps", s.BackendPromptTokensPS, s.BackendPromptTokensPSVal, false)
	backend("backend_prefix_cached_tokens", s.BackendPrefixCachedTokens, s.BackendPrefixCachedTokensVal, b.AffinityRaw > 0)
	backend("backend_prefix_cache_queries", s.BackendPrefixCacheQueries, s.BackendPrefixCacheQueriesVal, b.AffinityRaw > 0)
	backend("backend_prefix_hit_rate", s.BackendPrefixCacheHitRate, s.BackendPrefixCacheHitRateVal, false)
	add("gateway_concurrency", s.Concurrency, true, true, "local_ledger", localAt, "")
	add("effective_inflight", b.EffectiveInflight, true, true, "local_ledger", localAt, "")
	add("concurrency_scale", b.ConcurrencyScale, true, b.Contribution["concurrency"] != 0, "local_ledger", localAt, "")
	add("tokens_inflight", s.TokensInflight, true, true, "local_ledger", localAt, "")
	add("active_decode", s.ActiveDecode, true, true, "local_ledger", localAt, "")
	ttftSource, ttftAt, ttftFallback := "request_path_ewma", s.LastSampleAt, ""
	if s.EWMASamples == 0 {
		ttftSource = "cluster_aggregate"
		ttftAt = time.Time{}
		ttftFallback = "candidate has no request-path TTFT sample; cluster median aggregate used"
	} else if b.TTFTStale {
		ttftFallback = "request-path TTFT sample stale; decayed toward cluster median"
	}
	add("ewma_ttft_ms", b.RawTTFTMS, s.EWMASamples > 0, true, ttftSource, ttftAt, ttftFallback)
	tpotSource, tpotAt, tpotFallback := "request_path_ewma", s.LastDecodeSampleAt, ""
	switch b.TPOTSource {
	case "instant_token":
		tpotAt = s.InstantTPOTTokenAt
	case "backend":
		tpotSource = "backend_scrape"
		tpotAt = backendAt
		tpotFallback = "request-path EWMA unavailable; backend TPOT used"
	case "cluster":
		tpotSource = "cluster_aggregate"
		tpotAt = time.Time{}
		tpotFallback = "request-path EWMA and backend TPOT unavailable; cluster median aggregate used"
	case "none":
		tpotSource = "fallback"
		tpotAt = time.Time{}
		tpotFallback = "no TPOT source available"
	}
	if b.TPOTTokenFallbackReason != "" {
		if tpotFallback != "" {
			tpotFallback += "; "
		}
		tpotFallback += b.TPOTTokenFallbackReason
	}
	add("effective_tpot_ms", b.RawTPOTMS, b.TPOTSource != "none", true, tpotSource, tpotAt, tpotFallback)
	longUsed := b.LongRequestValid || b.Contribution["long_request"] != 0
	longFallback := ""
	if longUsed && !b.LongRequestValid {
		longFallback = "no request-path length samples; neutral prior used"
	}
	add("long_request_ratio", s.LongRequestRatio, s.LongRequestSamples > 0, longUsed, "request_path_ewma", s.LastDecodeSampleAt, longFallback)
	add("prefill_ms_per_token", s.EWMAPrefillMSPerToken, s.PrefillSamples > 0, b.ServiceCurveSource == "request_path_ewma", "request_path_ewma", s.LastPrefillSampleAt, "")
	add("instant_tpot_token_ms", s.InstantTPOTTokenMS, s.InstantTPOTTokenSamples > 0, b.ServiceCurveSource == "request_path_ewma" || b.TPOTSource == "instant_token", "request_path_ewma", s.InstantTPOTTokenAt, "")
	curveSource := "fallback"
	curveAt := time.Time{}
	curveFallback := "service-curve source is recorded on the candidate score; no underlying sample timestamp is exposed by this source"
	if strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
		curveFallback = "service-curve calibration unavailable; fallback source is " + strings.TrimPrefix(b.ServiceCurveSource, "fallback_")
	}
	if strings.Contains(b.ServiceCurveSource, "ewma") {
		curveSource = "request_path_ewma"
		curveAt = s.LastDecodeSampleAt
		if !strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
			curveFallback = ""
		}
	}
	if strings.Contains(b.ServiceCurveSource, "backend") {
		curveSource = "backend_scrape"
		curveAt = backendAt
		if !strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
			curveFallback = ""
		}
	}
	curveUsed := b.ServiceCurveSource != "" || b.PredictedTPOTMS != 0
	curveValid := b.SignalConfidence != "invalid" && b.PredictedTPOTMS > 0
	if curveValid && !strings.HasPrefix(b.ServiceCurveSource, "fallback_") && curveSource != "fallback" {
		curveFallback = ""
	}
	add("service_curve_predicted_tpot_ms", b.PredictedTPOTMS, curveValid, curveUsed, curveSource, curveAt, curveFallback)
	return items
}

// explorationWindow 是探索奖励达到满额所需的时间。
const explorationWindow = 15 * time.Second

// pickRandomAmongTies 在分差极小的候选集合中按"更优者权重更大"做随机抽取。
//
// 判据只有 `Cost` 一个（加权成本模式＝归一化成本分，预计完成时间模式＝毫秒 ETA），
// 与主路径的排序键完全相同：本函数**不接受** `Weights`，因为按档权重与
// 前缀亲和项已经在 scoreWith 里折进 `Cost`，没有第二个准则可以混用。
func (s *Scheduler) pickRandomAmongTies(scored []ScoreBreakdown, bestCost, epsilon float64) ScoreBreakdown {
	return s.pickRandomAmongTiesGuarded(scored, bestCost, epsilon, PredictionGuardConfig{})
}

func (s *Scheduler) pickRandomAmongTiesGuarded(scored []ScoreBreakdown, bestCost, epsilon float64, guard PredictionGuardConfig) ScoreBreakdown {
	originalEpsilon := epsilon
	cutoff := math.Inf(1)
	if guard.Enabled {
		guard = normalizePredictionGuardConfig(guard)
		epsilon = weightedTTFTTieEpsilon(scored, bestCost, epsilon, guard)
		cutoff = weightedTTFTTieCutoff(scored, bestCost, epsilon, guard)
		if guard.Mode == PredictionGuardEnforce && math.IsInf(cutoff, 1) {
			epsilon = originalEpsilon
		}
	}
	poolBest, poolEpsilon := bestCost, epsilon
	if guard.Enabled && guard.Mode == PredictionGuardEnforce && !math.IsInf(cutoff, 1) {
		// Cost relaxation admits faster nodes; it does not widen the lottery.
		// Keep the original cost priority inside the guarded candidate pool.
		bestEligible := math.Inf(1)
		for i := range scored {
			if scored[i].Cost-poolBest <= poolEpsilon && weightedTTFTEligible(&scored[i], guard, cutoff) {
				bestEligible = math.Min(bestEligible, scored[i].Cost)
			}
		}
		if !math.IsInf(bestEligible, 1) {
			bestCost, epsilon = bestEligible, originalEpsilon
		}
	}
	// 只记下标。ScoreBreakdown 很大，按值再拷一份 ties 会在每次决策上复制整行。
	// 抽签用的仍是 Cost 与原来的随机权重，选中的还是 scored 里的同一行。
	n := 0
	only := 0
	totalW := 0.0
	for i := range scored {
		if scored[i].Cost-poolBest <= poolEpsilon && scored[i].Cost-bestCost <= epsilon && (!guard.Enabled || weightedTTFTEligible(&scored[i], guard, cutoff)) {
			n++
			only = i
			totalW += (epsilon - (scored[i].Cost - bestCost)) + 1e-9
		}
	}
	if n == 0 {
		return scored[0]
	}
	if n == 1 {
		return scored[only]
	}

	// 权重与"成本优势"成正比：成本越接近最优，权重越大，但不再是最低分必胜。
	// 这样既保持了偏好，又避免了确定性选择——若每次都选最低分，
	// 两个几乎等价的节点之间会形成固定偏好，负载均衡随之失效。
	s.mu.Lock()
	r := s.rnd.Float64() * totalW
	s.mu.Unlock()

	acc := 0.0
	for i := range scored {
		if scored[i].Cost-poolBest <= poolEpsilon && scored[i].Cost-bestCost <= epsilon && (!guard.Enabled || weightedTTFTEligible(&scored[i], guard, cutoff)) {
			// Recompute the same weights in the same order, without allocating
			// per-request index and weight slices. The RNG draw is unchanged.
			acc += (epsilon - (scored[i].Cost - bestCost)) + 1e-9
			if r <= acc {
				return scored[i]
			}
		}
	}
	return scored[only]
}

// Sort compact indices first, then move each large diagnostic row once per
// permutation cycle. Stable equal-cost order and all evidence stay intact.
func stableSortScores(scored []ScoreBreakdown) {
	if len(scored) < 2 {
		return
	}
	order := make([]int, len(scored))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		return scored[order[i]].Cost < scored[order[j]].Cost
	})
	for i := range order {
		if order[i] == i {
			continue
		}
		saved := scored[i]
		j := i
		for order[j] != i {
			next := order[j]
			scored[j] = scored[next]
			order[j] = j
			j = next
		}
		scored[j] = saved
		order[j] = j
	}
}

// clamp01 把值限制到 [0,1]。
func clamp01(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// applyStalenessDecay 按信号新鲜度把 EWMA 向集群中位数回退。
//
// 解决的是一个自增强的流量倾斜问题，它源于"被摘除的节点反而看起来更快"：
//
//  1. 实例 A 因故被熔断摘除，这段时间它收不到任何请求；
//  2. A 的 EWMA 停在被摘除前的观测上，而实例 B 承接了全部流量；
//  3. B 因为排队等待，EWMA 升高（这是真实的、由负载导致的）；
//  4. A 恢复后，调度器比较 498ms(A) 与 783ms(B)，判定 A 更快；
//  5. 大量流量涌向 A，A 随即排队，P99 恶化；B 又变空闲……
//
// 结果就是本应分担负载的两个实例，实际变成"一个忙死一个闲着"，
// 整体 P99 明显变差。实测中这个倾斜可以达到 75% / 25%。
//
// 修正方式：一个很久没被采样的 EWMA 不代表它现在的速度，只代表
// "我们对它当前状态不了解"。因此按时间线性地把它的 TTFT 拉回集群基准——
// 刚恢复时先按平均水平参与竞争，随着它重新收到请求、产生新样本，
// EWMA 会自然收敛到真实值。
//
// 阈值取值：
//
//	grace 5 秒 ≈ 一个指标采集周期（collector 默认 5s）。超过一个周期
//	没有新样本，就说明这个实例在当前流量分布下没被选中，
//	它的 EWMA 已经不能代表"现在的它"。
//	full 20 秒 ≈ 两个熔断冷却（默认 10s）。保证被摘除过的节点恢复后
//	在 20 秒内以基准水平参与竞争，而不会长期带着旧观测占优。
const (
	stalenessGrace = 5 * time.Second
	stalenessFull  = 20 * time.Second
)

func (s *Scheduler) applyStalenessDecay(current, baseline float64, sig registry.Signals) float64 {
	if sig.LastSampleAt.IsZero() {
		// 没有时间戳（例如测试构造的信号或历史数据）：
		// 无法判断新鲜度，按原值使用，不引入额外不确定性。
		return current
	}

	stale := time.Since(sig.LastSampleAt)
	if stale <= stalenessGrace {
		return current
	}
	if stale >= stalenessFull {
		return baseline
	}

	ratio := float64(stale-stalenessGrace) / float64(stalenessFull-stalenessGrace)
	return current*(1-ratio) + baseline*ratio
}

// applyDecodeStalenessDecay 与 applyStalenessDecay 同构，作用于 decode 阶段的
// TPOT 样本，新鲜度依据 LastDecodeSampleAt。
//
// 为什么需要独立一份而不是复用同一个：TTFT 与 TPOT 的样本来源不同——
// **非流式请求贡献 TTFT 却不贡献 TPOT**（网关拿不到它的输出 Token 数）。
// 若两者共用 LastSampleAt，一批非流式流量就会把一个早已过期的 TPOT 样本
// 刷成"新鲜"，于是按陈旧值做出的判断继续自我强化，而表面上一切正常。
func (s *Scheduler) applyDecodeStalenessDecay(current, baseline float64, sig registry.Signals) float64 {
	if sig.LastDecodeSampleAt.IsZero() {
		// 没有时间戳（测试构造的信号或历史数据）：按原值使用，不引入额外不确定性。
		return current
	}
	if baseline <= 0 {
		// 集群里没有任何新鲜 TPOT 样本，没有可回退的基准。
		// 这里刻意不像 TTFT 那样回退到 0：TPOT 回退到 0 会被读成
		// "每 Token 零耗时"，即"无限快"，那是一个危险的方向。
		return current
	}

	stale := time.Since(sig.LastDecodeSampleAt)
	if stale <= stalenessGrace {
		return current
	}
	if stale >= stalenessFull {
		return baseline
	}
	ratio := float64(stale-stalenessGrace) / float64(stalenessFull-stalenessGrace)
	return current*(1-ratio) + baseline*ratio
}

// freshMedianTPOT 计算**仅基于新鲜 TPOT 样本**的中位数。
//
// 与 freshMedianTTFT 同一口径、同一理由：陈旧样本携带的是过期信息，
// 让它参与估计会把基准本身带偏，从而让倾斜"看起来合理"。
func freshMedianTPOT(views []registry.InstanceView, fallback float64) float64 {
	var scratch [64]float64
	fresh := scratch[:0]
	if len(views) > len(scratch) {
		fresh = make([]float64, 0, len(views))
	}
	for _, v := range views {
		if v.Signals.EWMATPOTSamples == 0 {
			continue
		}
		if !v.Signals.LastDecodeSampleAt.IsZero() &&
			time.Since(v.Signals.LastDecodeSampleAt) > stalenessFull {
			continue
		}
		fresh = append(fresh, v.Signals.EWMATPOTMS)
	}
	if len(fresh) == 0 {
		return fallback
	}
	return medianInPlace(fresh)
}

// freshMedianTTFT 计算**仅基于新鲜样本**的 TTFT 中位数。
//
// 为什么不能直接用全体样本的中位数作为回退基准：
//
//	集群中位数本身会被"被压垮的节点"抬高。设想 A 陈旧（300ms）、
//	B 正在承压（800ms），全体中位数是 550ms——正好落在两者之间。
//	把 A 拉到 550ms 之后，A 仍然比 B 快，倾向依然存在，
//	只是幅度小了一点。倾斜没有被真正消除。
//
//	正确做法是只用**新鲜样本**估计"这个集群在正常情况下的水平"。
//	陈旧样本携带的是过期信息，参与估计只会污染基准。
//	若所有样本都陈旧（极少见），退回全体中位数，至少不比现状更差。
func freshMedianTTFT(views []registry.InstanceView, fallback float64) float64 {
	var scratch [64]float64
	fresh := scratch[:0]
	if len(views) > len(scratch) {
		fresh = make([]float64, 0, len(views))
	}
	for _, v := range views {
		if v.Signals.EWMASamples == 0 {
			continue
		}
		if !v.Signals.LastSampleAt.IsZero() &&
			time.Since(v.Signals.LastSampleAt) > stalenessFull {
			continue
		}
		fresh = append(fresh, v.Signals.EWMATTFTMS)
	}
	if len(fresh) == 0 {
		return fallback
	}
	return medianInPlace(fresh)
}

// medianOf 计算中位数（不修改入参顺序）。
func medianOf(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := make([]float64, len(xs))
	copy(cp, xs)
	return medianInPlace(cp)
}

// medianInPlace only receives scratch slices owned by the calling operation.
func medianInPlace(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Float64s(xs)
	n := len(xs)
	if n%2 == 1 {
		return xs[n/2]
	}
	return (xs[n/2-1] + xs[n/2]) / 2
}

// loadGate 返回负载门控系数，取值 [0,1]，1 表示"完全空闲，亲和奖励可以给满"。
//
// 门控有两个维度，缺一不可：
//
//  1. **绝对负载**：显存、队列、并发、错误率。只要有一个维度饱和，
//     这个实例就不适合再接收"为了亲和"的流量。
//
//  2. **相对负载**（fairShareGate）：该实例在当前在途请求中的占比
//     是否已明显超过公平份额。
//
// 第二项是实测中补上的。仅看绝对负载不够——曾出现这样的情况：
// 两个同规格实例，因为亲和记录只存在于其中一个上，全部流量都压给它，
// 另一个完全空闲；而承压实例的绝对负载只有约 20%，绝对门控完全不生效。
// 结果是单实例吞吐被压到 5.7 req/s、P99 反而比不走网关更差。
//
// 根因在于：亲和是一个**持续存在**的奖励（记录在 TTL 内不衰减、
// 且每次成功都会刷新），一旦某个实例占先就会一直占先，
// 没有任何机制把它拉回来。必须有一个按比例分配的上限约束它，
// 否则亲和会退化成"永远只用一个实例"。
// loadGateAt 是 loadGate 的入口，负责把"预留"计入相对负载判断。
//
// 为什么要单独一层：公平份额门控必须看到**有效的**在途量
// （真实在途 + 未释放的预留），否则同一批次内的并发决策
// 会基于同一份旧快照一起涌向同一实例。详见 reserve 的说明。
//
// 关键点：**分子与分母都要计入预留**。
// 只把分子（本实例）加上预留、分母仍用真实总数，会人为抬高占比，
// 让所有实例看起来都超额——门控会无差别地把亲和全部取消，
// 等于把优化关掉。曾经只改分子时就是这个后果。
func (s *Scheduler) loadGateAt(v registry.InstanceView, stats registry.ClusterStats) float64 {
	return s.gateDetailAt(v, stats, nil).Final
}

// gateDetail 是负载门控的分解结果，供诊断接口与决策日志使用。
//
// 为什么要把两道门控的值都留出来：最终只暴露一个 AffinityGate 时，
// 无法判断某次取消亲和到底是"绝对负载高"还是"份额超了"——
// 而这两者的处置方式完全不同（前者要扩容量，后者是调度算法问题）。
type gateDetail struct {
	// Final 是最终生效的门控系数，等于各分量取最小值。
	Final float64
	// Instant 是瞬时并发/绝对负载门控的系数。
	Instant float64
	// Dispatch 是派发份额门控的系数。ShareValid 为 false 时它等于 1。
	Dispatch float64
	// Share 是该实例近期派发占比，ShareValid 为 false 时无意义。
	Share      float64
	ShareValid bool
}

// gateDetailAt 计算负载门控及其分解。
//
// 两道门控取**最小值**（即最严格的一个）而不是相乘：
// 相乘会让两道都不严重的门控叠加成严重惩罚（0.8×0.8=0.64），
// 使亲和在最需要它的时候被过度压制；取最小值则保证
// "只有真正触发的那一道"决定结果，可解释性也更强。
func (s *Scheduler) gateDetailAt(v registry.InstanceView, stats registry.ClusterStats, load *schedLoad) gateDetail {
	mine := s.effectiveInflightFrom(v, load)

	// 分母：所有候选实例的有效在途之和。
	var totalReserved int64
	if load != nil {
		totalReserved = int64(load.totalReserved)
	} else {
		totalReserved = int64(s.totalReserved())
	}
	total := stats.TotalConcurrency + totalReserved

	instant := s.loadGateWith(v.Signals, stats, mine, total)

	gd := gateDetail{Final: instant, Instant: instant, Dispatch: 1}

	// 读一次配置：门控余量可在配置里调整或关闭（0 = 关闭）。
	var margin float64
	if load != nil {
		margin = load.margin
	} else {
		s.mu.Lock()
		margin = s.cfg.CumulativeShareMargin
		s.mu.Unlock()
	}

	// 第二道：派发份额门控。原理见 cumulativeShareGate。
	var share float64
	var ok bool
	if load != nil {
		share, ok = load.dispatchShare(v.ID)
	} else {
		share, ok = s.dispatchShare(v.ID)
	}
	if ok {
		gd.Share = share
		gd.ShareValid = true
		gd.Dispatch = cumulativeShareGate(share, stats, margin)
		gd.Final = math.Min(instant, gd.Dispatch)
	}

	return gd
}

// cumulativeShareGate 依据"该实例在近期派发中的占比"削减亲和奖励。
//
// 它与 fairShareGate 形状相同、阈值不同，差别在于输入量的**噪声水平**：
//
//	fairShareGate      输入瞬时并发占比，噪声大 → 必须留 1.0 倍余量（到 2 倍份额才归零）
//	cumulativeShareGate 输入衰减派发份额，噪声小 → 可以收紧到 0.5 倍余量
//
// 门槛为什么能收紧：之前把瞬时门控收紧到 0.25 倍余量时实测失稳
// （吞吐掉到 6.3 req/s、失败 114 次），原因是**噪声信号 + 激进阈值**
// 让门控在临界点反复抖动，调度在"给亲和 / 不给亲和"之间来回切换。
// 派发份额把噪声压掉了，同样的收紧不再引起抖动，而是形成平滑的负反馈。
//
// margin <= 0 表示关闭这道门控，直接返回 1（完全放行）。默认即为关闭。
//
// **关于这道门控的真实定位（消融实验结论，如实记录）**：
// 它最初是为了解决"两个相同实例长期 80/20 倾斜"而加的。
// 但后续定位到倾斜的真正原因是**熔断被客户端取消误触发**
// （见 registry.OnRequestEndCanceled）。修好之后：
//
//	不修 cancel：倾斜 70/30，P99 925.9ms
//	修 cancel   ：倾斜 50.6/49.4，P99 452.0ms
//
// 在此基础上做消融（其余条件完全相同，只改这一个参数）：
//
//	开启（0.5）：最大倾斜 3.0%，P99 452.0ms，吞吐 22.97 req/s
//	关闭（0）  ：最大倾斜 3.4%，P99 452.0ms，吞吐 22.88 req/s
//
// 差异落在噪声内，因此默认关闭。保留实现是为了在实例数更多、
// 或出现慢速漂移时可以用配置重新启用，而不必改代码。
func cumulativeShareGate(share float64, stats registry.ClusterStats, margin float64) float64 {
	if margin <= 0 {
		// 门控被显式关闭。
		return 1
	}

	healthy := stats.HealthyCount
	if healthy <= 1 {
		// 单实例部署下无所谓公平，亲和应完整生效。
		return 1
	}

	fair := 1.0 / float64(healthy)
	if share <= fair {
		return 1
	}
	excess := (share - fair) / (fair * margin)
	if excess >= 1 {
		return 0
	}
	return 1 - excess
}

// loadGate 保留原签名，供测试与不关心预留的调用方使用。
func (s *Scheduler) loadGate(sig registry.Signals, stats registry.ClusterStats) float64 {
	return s.loadGateWith(sig, stats, sig.Concurrency, stats.TotalConcurrency)
}

// loadGateWith 是门控的实际实现。
//
// inflight 是"本实例的有效在途"，totalInflight 是"集群的有效在途总数"。
func (s *Scheduler) loadGateWith(sig registry.Signals, stats registry.ClusterStats, inflight, totalInflight int64) float64 {
	gate := 1.0

	// 显存水位：信号无效时按不确定处理（0.5），与评分逻辑保持一致。
	if sig.GPUValid {
		gate = math.Min(gate, 1.0-clamp01(sig.GPUUsage))
	} else {
		gate = math.Min(gate, 0.5)
	}

	// 队列深度：归一化上界与评分逻辑一致。
	if sig.QueueDepthVal {
		const queueNorm = 16.0
		gate = math.Min(gate, 1.0-clamp01(float64(sig.QueueDepth)/queueNorm))
	}

	// 实例自身上报的并发：用 32 作为参考饱和点。
	// 这个值与 collector 的默认上限无关，只用于表达"这个实例有多忙"。
	if sig.BackendRunningVal {
		const runningNorm = 32.0
		gate = math.Min(gate, 1.0-clamp01(float64(sig.BackendRunning)/runningNorm))
	}

	// 错误率高的实例即使是空闲的，也不该因为亲和而拿到流量。
	gate = math.Min(gate, 1.0-clamp01(sig.EWMAErrorRate))

	// 相对负载：超过公平份额的部分按比例削减亲和奖励。
	effectiveStats := stats
	effectiveStats.TotalConcurrency = totalInflight
	gate = math.Min(gate, fairShareGate(inflight, effectiveStats))

	if gate < 0 {
		return 0
	}
	return gate
}

// totalReserved 返回全部实例的预留总数。
//
// 顺带做过期清理：泄漏的预留必须能被自愈，否则分母会长期偏大，
// 使所有实例的占比都显得偏低，门控形同虚设。
func (s *Scheduler) totalReserved() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	total := 0
	for id, r := range s.reserved {
		if r.count > 0 && now.Sub(r.updatedAt) > reservationTTL {
			// 过期预留：视为泄漏，清除。
			delete(s.reserved, id)
			continue
		}
		total += r.count
	}
	return total
}

// fairShareGate 依据"该实例在在途请求中的占比"削减亲和奖励。
//
//	占比 ≤ 公平份额        → 系数 1，不打折
//	占比达到 2 倍公平份额   → 系数 0，亲和奖励完全取消
//
// 门槛取 1.25 倍（而不是 2 倍）是实测调出来的。原取 2 倍时，
// 亲和仍然会形成自增强闭环：
//
//	某实例先服务了热点前缀 → 该前缀的亲和记录只存在于它身上
//	→ 所有同前缀请求都倾向它 → 它承接约 60% 流量
//	→ 占比 1.2 倍公平份额，门控只削掉两成亲和（0.20 → 0.16）
//	→ 0.16 的奖励仍然压过其他实例 → 占比继续上升 → 锁定在 60/40
//
// 实测在 14 req/s、16 并发下，这个闭环让单实例承压 60%，
// P99 从 680ms 恶化到 1270ms。分段采样显示倾斜从第 10 秒就已经形成。
//
// 收紧到 1.25 倍后，占比一旦超过公平份额 25% 就完全取消亲和奖励，
// 环流被打断：超额实例失去亲和优势，请求自然回到空闲实例，
// 而后者一旦服务了该前缀也会建立起自己的亲和记录。
//
// 之所以不取"超过即归零"（1.0 倍）：真实流量本就不均匀，且计数有精度限制，
// 留 25% 余量可避免门控在临界点上频繁抖动。
//
// 只在有多个健康实例时生效：单实例部署下无所谓公平，亲和应完整生效。
func fairShareGate(concurrency int64, stats registry.ClusterStats) float64 {
	healthy := stats.HealthyCount
	if healthy <= 1 {
		return 1
	}

	totalInflight := stats.TotalConcurrency
	if totalInflight <= 0 {
		// 集群当前完全空闲：没有倾斜可言，亲和可以完整生效。
		//
		// 这一条很关键：压测与生产中都大量存在"上一个请求刚结束、
		// 下一个还没进来"的间隙。若此时代码按 0 占比处理，
		// 亲和就会被无谓地取消掉，等于把优化白白关掉。
		return 1
	}

	share := float64(concurrency) / float64(totalInflight)
	fair := 1.0 / float64(healthy)

	if share <= fair {
		return 1
	}
	excess := (share - fair) / (fair * fairShareMargin)
	if excess >= 1 {
		return 0
	}
	return 1 - excess
}

// fairShareMargin 是"超出公平份额多少比例即完全取消亲和"的余量。
//
// 取 1.0（即占比达到 2 倍公平份额时归零）是实测选定的值。
// 曾收紧到 0.25 试图更激进地打断亲和闭环，结果反而更差：
// 门控过于频繁地取消亲和，使调度在"给亲和 / 不给亲和"之间来回切换，
// 实测出现吞吐掉到 6.3 req/s、失败 114 次的失稳。
//
// 结论：这个参数当前不是主要矛盾。真正导致高负载下 P99 变差的是
// 后端瞬时并发尖峰（见 artifacts/P5_FINDINGS.md 的分析），
// 继续收紧门控只会引入新的失稳。
const fairShareMargin = 1.0
