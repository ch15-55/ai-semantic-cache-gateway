// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责 服务曲线配置、样本口径与默认值。
//       实时观测每个实例的 TTFT / 纯 prefill / 纯 decode TPOT / 排队 /
//       在途工作量与解码流数，在线估计该实例自己的**拐点并发**，并用它做
//       双目标预测（predicted_ttft / predicted_tpot）与双预算 slack 打分。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 阈值与权重一律来自 Config（M0 或本模块 Default*()）；
//           本文件不读 M4 的非导出状态、不写 M4 的任何信号。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"math"
)

// ---------------------------------------------------------------- 策略名

// StrategyServiceCurve 是「服务曲线 + 双预算 slack」策略名。
//
// 它是本次改造的总开关：只有把 `routing.strategy` 显式配成它，本文件的
// 一切逻辑才参与选点。缺省（weighted_cost）、estimated_completion 与
// capacity_aware 三条路径**完全不读** ServiceCurveConfig，因此 OFF 面的
// 选点与成本分与引入本项之前逐位一致。
//
// 取值必须与 M0 的策略常量一致：本模块不 import 配置包（为了能独立测试），
// 两者由 docs/interfaces/routing.md 与 docs/interfaces/config.md 共同冻结。
const StrategyServiceCurve = "service_curve"

// 服务曲线策略下的 Decision.Strategy 取值（同时是 M2 的 strategy 标签值）。
const (
	// strategyLowestServiceCurve 是主路径：取 max(比值) 最小者。
	strategyLowestServiceCurve = "lowest_service_curve_slack"
	// strategyServiceCurveTie 是 tie 路径：比值落在阈值内时按稳定次序取舍。
	strategyServiceCurveTie = "service_curve_tie_break_stable"
)

// ---------------------------------------------------------------- 稳定枚举

// 信号置信度取值（写入 ScoreBreakdown.SignalConfidence 与 Decision）。
//
// 四个取值**逐字对齐共享接口冻结表 §4**（owner: m7-signals），是稳定的
// 对外字符串：报告与看板按它们分组，因此不得改名。
// 存在的意义：本仓库反复强调"未知 ≠ 0"，而"未知"必须有一个能被读出来的
// 名字。把样本不足的候选与实测充足的候选混在同一列数字里，读数再精确
// 也无法解释。
const (
	// ConfidenceHigh 实测且样本数达到配置下限、信号新鲜。
	ConfidenceHigh = "high"
	// ConfidenceMedium 有样本但采用了**回退口径**（块口径瞬时值、
	// 集群中位数、候选参考量预算）或样本已陈旧。可以参与比较，
	// 但必须在报告里单独说明——它比 high 更容易被打脸。
	ConfidenceMedium = "medium"
	// ConfidenceLow 有样本但**数量不足**（低于 `min_samples`）。
	// 规则要求样本不足时**不做负面推断**：它照常参与比较，
	// 不降级、不惩罚，只是不被当作达标证据。
	ConfidenceLow = "low"
	// ConfidenceInvalid 无样本或信号已陈旧到不可用（窗口为空、
	// 预算无法推导、或该实例一个 TPOT 来源都拿不到）。
	// **不得被选为"满足预算"的候选**：无法证明它达标，就不能说它达标。
	ConfidenceInvalid = "invalid"
)

// 预算来源取值（写入 ScoreBreakdown.BudgetSource）。
const (
	// BudgetSourceConfig 基线来自配置（`routing.service_curve.baseline_*`）。
	BudgetSourceConfig = "config"
	// BudgetSourceFrozen 基线是启动预热结束后**按档冻结**的 P99。
	BudgetSourceFrozen = "frozen"
	// BudgetSourceProvisional 基线取自当前窗口的 P99，尚未冻结（低置信度）。
	BudgetSourceProvisional = "provisional"
	// BudgetSourceCandidates 没有任何基线，退化为"候选自身预测值的中位数"
	// 作为参考量。**ratio 依然可用，但它回答的不再是"相对达标线"**，
	// 而是"相对本批候选的典型值"，报告里必须分开说（低置信度）。
	BudgetSourceCandidates = "candidates"
	// BudgetSourceNone 连候选参考量都算不出来（全部候选都无预测值）。
	BudgetSourceNone = "none"
)

// 违约原因取值（写入 ScoreBreakdown.ViolationReason 与 Decision）。
//
// **逐字对齐共享接口冻结表 §3**（owner: m7-signals）。它是一个**枚举标签**
// （基数受控，将来会进 M2 的 `sched_violation_total{violation_reason}`），
// 因此取值集合是封闭的：不得改名，新增必须走变更请求。
//
// 为什么必须分档而不是一个 bool：`ttft` 超标与 `tpot` 超标的处置不同
// （前者该削峰或换后端，后者该换实例或扩容量），两者同时超标又是第三种
// 情况（这批流量整体不适合这台集群）。合并成一个 `violated` 会让报告里的
// "违约率"无法解释。
//
// 语义上的两条硬规则：
//
//  1. `ViolationNone` 表示"**没有观测到违约**"。它同时覆盖两种情况：
//     双预算都满足，以及**预算或预测不可用**（无法判定）。后者不得被读成
//     "达标"——判断它必须看 `SignalConfidence`（为 invalid/low）与
//     `BudgetSource`，这两个字段就是为这件事存在的。
//  2. `hard_filter_*` / `admission_*` / `no_candidate` 描述的是**被剔除**，
//     它们不出现在 `ScoreBreakdown.ViolationReason` 上（那是"留下的候选"
//     的记录），而是由 `ViolationReasonForFilter` 从既有的 `FilterReason`
//     映射而来，供 M2 打标签。
const (
	ViolationNone         = "none"
	ViolationTTFTOver     = "ttft_over_budget"
	ViolationTPOTOver     = "tpot_over_budget"
	ViolationBothOver     = "both_over_budget"
	ViolationHealthFilter = "hard_filter_health"
	ViolationModelFilter  = "hard_filter_model"
	ViolationCtxFilter    = "hard_filter_context"
	ViolationAdmitReq     = "admission_request_budget"
	ViolationAdmitToken   = "admission_token_budget"
	ViolationAdmitSlots   = "admission_decode_slots"
	ViolationAdmitRate    = "admission_token_rate"
	ViolationNoCandidate  = "no_candidate"

	// 以下四个是**本轮新增**的取值（已按变更请求获批，冻结表 §3 同步扩容）。
	//
	// 它们把原先"就近归类"的四处细化成精确对应：池约束、KV 压力、过载门、
	// 拥塞门各自回答一个不同的问题（该扩池 / 该等显存 / 该降载 / 该换短请求），
	// 合并进健康、上下文或 Token 预算会让这些区别在报告里消失。
	ViolationPoolFilter = "hard_filter_pool"
	ViolationKVFilter   = "hard_filter_kv_pressure"
	ViolationOverload   = "admission_overload"
	ViolationCongestion = "admission_congested"
)

// ViolationReasonForFilter 把 M7 既有的 `FilterReason`（中文串，**是 M2 的
// 指标标签值，一字不得改**）映射成冻结表 §3 的 `violation_reason` 标签值。
//
// 存在的理由：§3 的枚举由 M7 拥有，而 M2 需要用它给"被剔除"打标签。
// 把映射放在这里（而不是让 M11 或 M2 自己 if-else 一遍）保证**只有一份**，
// 否则两份映射必然在某次改动里分叉。
//
// 映射是**一一对应**的（本轮把原先四处"就近归类"细化为精确取值，
// 已按变更请求获批）：
//
//	节点不健康 / 熔断已打开          → hard_filter_health
//	模型不在该实例上                 → hard_filter_model
//	不在超长档实例池                 → hard_filter_pool
//	上下文容量不足                   → hard_filter_context
//	KV 压力已达临界值                → hard_filter_kv_pressure
//	已达并发上限 / 等待队列已达上限   → admission_request_budget
//	实例拥塞（仅接短请求）            → admission_congested
//	实例过载                         → admission_overload
//	实例准入容量预算已满 / 超长档配额 → admission_token_budget
//	实例 Token 速率已达上限          → admission_token_rate
//
// **不得**就地改既有 `FilterReason` 字符串来"对齐"（那是 M2 的指标标签值）；
// 要更精确的档案只能给 §3 增加取值。
func ViolationReasonForFilter(r FilterReason) string {
	switch r {
	case ReasonNotHealthy, ReasonBreakerOpen:
		// 实例确实有问题。
		return ViolationHealthFilter
	case ReasonModelMissing:
		// 拓扑约束：这个模型不在该实例上。
		return ViolationModelFilter
	case ReasonOutputPoolExcluded:
		// 拓扑／策略约束：实例是好的，只是不该接这类请求。
		// 与"模型不在该实例上"分开：前者该扩池，后者该改拓扑。
		return ViolationPoolFilter
	case ReasonContextFull:
		return ViolationCtxFilter
	case ReasonKVPressure:
		// 只看 KV 这一个物理量。与上下文容量分开：上下文是"这次请求太大"，
		// KV 压力是"这台实例的显存快满了"，一个该换实例、一个该等或扩容。
		return ViolationKVFilter
	case ReasonConcurrency, ReasonQueueGate:
		// 都是"请求数"维度的准入：并发名额 / 等待队列等待位。
		return ViolationAdmitReq
	case ReasonCongested:
		// 拥塞态：只接短请求。与"过载"分开——拥塞意味着换一个短请求还能进，
		// 过载意味着谁都别进。
		return ViolationCongestion
	case ReasonOverloaded:
		// 过载态：四级状态机的综合判定（Token 预算、TPOT 相对中位数、
		// decode 队列、KV 四个条件任一满足）。
		return ViolationOverload
	case ReasonTokenRate:
		return ViolationAdmitRate
	case ReasonCapacityGate, ReasonXLongQuota:
		// 都是"Token 工作量"维度的额度：准入容量预算、超长档专属配额。
		return ViolationAdmitToken
	default:
		return ViolationNone
	}
}

// ---------------------------------------------------------------- 配置

// ServiceCurveConfig 是服务曲线与双预算打分的配置。
//
// **本结构没有 Enabled 开关**：开关就是 `routing.strategy: service_curve`
// 本身。理由与 capacity_aware 一致——"用哪套准则选点"必须在配置里可见，
// 且只有一个真相来源。
type ServiceCurveConfig struct {
	// TTFTQueueMode selects legacy, observed, or non-controlling observed-shadow queue prediction.
	TTFTQueueMode string
	// DecodeLoadMode is legacy (default), shadow (comparison only), or output_only.
	// It does not change admission, prefill, KV accounting, or training.
	DecodeLoadMode         string
	DecodeExposureTraining bool
	// WindowSamples 是每个 {后端 × 输出档位} 单元格保留的最近样本数。
	//
	// 取 64：拐点估计需要**同一并发档位上的重复观测**才能判断"过没过拐点"，
	// 样本太少会把一次抖动当成拐点。64 与 M11 的纯解码 TPOT 滚动窗口
	// （`tpotSampleWindow = 512`）不同量级，因为后者服务的是分位数、这里
	// 服务的是**分档拐点**，需要的不是精度而是覆盖面。
	WindowSamples int

	// WindowTTLMS 是样本保鲜期（毫秒）。超期样本**不参与聚合**但保留在
	// 环形缓冲里等被覆盖。0 表示不过期。
	//
	// 取 60000：本机 Mock 的一轮压测里，同一个档位的样本在 1 分钟内足够
	// 覆盖到拐点两侧；而更久以前的观测对应的是另一个负载形态，
	// 让它参与拐点估计会把拐点本身带偏。
	WindowTTLMS int

	// MinSamples 是置信度门槛：单元格有效样本数低于它 ⇒ ConfidenceLow，
	// 为 0 ⇒ ConfidenceInvalid。
	MinSamples int

	// KneeTolerance 是拐点判据：某并发档位的 TPOT 相对该实例**观测到的最低
	// 上界**高出超过这个比例，就认为已经越过拐点。
	//
	// 取 0.10：与放大守卫的 `trigger_ratio`（0.85，即允许 15% 余量）同一
	// 量级但不相等——那里比的是"相对基线的尾延迟"，这里比的是"相对它自己
	// 在低并发下的 TPOT"，后者更干净（没有基线标定误差），因此可以取更紧。
	KneeTolerance float64

	// KneeSlopeDefault 是样本不足以估计斜率时使用的放大斜率（每多一条流）。
	//
	// 取 0.08 出自本机 Mock 的实测形态：`tpotForCurrentLoad()` 在
	// `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大。
	// 接真机时这**不是**一个可以直接沿用的数——它是"样本不足时的兜底"，
	// 一旦窗口里有了足够样本就会自动被在线估计值取代。
	KneeSlopeDefault float64

	// KneeFallbackStreams 是在线估计不可用时沿用的拐点并发。
	//
	// **0 表示复用既有的 `routing.amplification_guard.knee_inflight`**
	// （默认 6）。刻意复用而不是新增一个键：同一个系统里出现两个描述
	// "后端从第几条流开始放大"的数，只会让报告里的占比无法解释
	// （与 M2 的 `instance_inflight_above_knee_ratio` 共用同一个拐点是同一条理由）。
	KneeFallbackStreams float64

	// MaxAmplification 是放大系数的上限。
	//
	// 取 4.0，与本机 Mock 的封顶一致（`tpotForCurrentLoad()` 封顶 4×）。
	// 上限的作用是防止一条异常样本（例如上游停顿）把预测值推到荒谬量级，
	// 从而让某个实例在整轮实验里被永久避开。
	MaxAmplification float64

	// TTFTBudgetRatio 是 TTFT 预算相对按档基线的比例。0.70 = 要求预测值
	// 至少比基线 P99 好 30%。
	TTFTBudgetRatio float64

	// TPOTBudgetRatio 是 TPOT 预算相对按档基线的比例。0.80 = 要求预测值
	// 至少比基线 P99 好 20%。刻意比 TTFT 松：TPOT 的按档基线来自
	// **纯解码**口径，噪声更小、更接近物理上限，卡得太紧会让全部候选
	// 一起"违约"，双预算退化成单预算。
	TPOTBudgetRatio float64

	// GatewayDispatchOverheadMS 是网关派发的固定开销（毫秒），计入
	// predicted_ttft。取 0 表示不建模：它必须由实测定标给出，而本轮
	// 禁止跑压测 ⇒ 只能给键与默认值，见 docs/interfaces/routing.md。
	GatewayDispatchOverheadMS float64

	// BaselineTTFTP99MS 是**按输出档位**的 TTFT P99 基线（档位名 → 毫秒）。
	// 空 / 0 表示该档没有配置基线，此时按「冻结 → 窗口临时值 → 候选参考量」
	// 三级回退，并把来源记进 BudgetSource。
	BaselineTTFTP99MS map[string]float64

	// BaselinePureTPOTP99MS 是**按输出档位**的纯 decode TPOT P99 基线
	// （档位名 → 毫秒）。口径与访问日志 `tpot_pure_ms`、
	// M2 `decode_tpot_p99_seconds` 完全一致（同一份 decodeMS 派生）。
	BaselinePureTPOTP99MS map[string]float64

	// BaselineWarmupSamples 是**冻结**按档基线所需的窗口样本数。
	//
	// 达到它之后，该档的 P99 被记下来并不再改动（"基线启动后按 tier 保存"）。
	// 不冻结的话基线会随负载一起漂移，双预算就变成了"相对自己"的自证。
	BaselineWarmupSamples int

	// TieEpsilon 是 service_curve 模式下的 tie 阈值（比值量纲，无量纲）。
	//
	// 0 表示沿用 `routing.tie_epsilon`。比值量纲与归一化成本分不同量级，
	// 这里给出的是**比值差**：0.02 表示"预测耗时在两成以内视为等价"。
	TieEpsilon float64

	// TieSavingUsesRawAffinity **把 tie 次序回退到引入门控之前的口径**：
	// 用未门控的亲和度现算（`AffinityRaw × PromptTokens`）排序，
	// 而不是用 `TieSavingTokens()`（由门控后的 `AffinityNorm` 现算）。
	// 注意它**不读** `PrefixSavingTokens` 字段：那个字段现在填的就是门控值，
	// 读字段会让本开关静默失效。
	//
	// 零值（false）= 新口径，也就是默认行为。**命名是反向的，这是刻意的**：
	// `ServiceCurveConfig` 由装配方从零值逐字段叠加，若开关写成"用门控值"
	// 这类正向名字，那么"没配"就会被读成"回退到历史行为"——修复默认不生效，
	// 而且没有任何地方看得出来。
	//
	// **这是一次行为变更的撤销口，变更本身必须被告知**：`AffinityGate`
	// 在 `affinity_override.enabled=false` 时**也照常相乘**（它属于既有的
	// 存量门控），因此即便部署从未开启过覆盖层，`service_curve` 模式的
	// tie 次序也从"原始亲和度"变成了"门控后亲和度"。把本字段置 true
	// 可以逐位恢复改动前的排序结果。
	//
	// ⚠️ 目前只能由 Go 调用方（装配 / 嵌入式 / 测试）设置：M0 侧没有对应的
	// 配置键，新增键需要同时改 M0 与 M12（跨模块），已作为需求登记在
	// `docs/interfaces/routing.md`。
	TieSavingUsesRawAffinity bool
}

// 服务曲线的默认参数。默认值只能由本模块的 Default*() 给出（铁律 6）；
// M0 的 YAML 只表达"配置里写没写"（0 = 未配置）。
const (
	// DefaultServiceCurveWindowSamples 是单元格窗口长度。
	DefaultServiceCurveWindowSamples = 64
	// DefaultServiceCurveWindowTTLMS 是样本保鲜期（毫秒）。
	DefaultServiceCurveWindowTTLMS = 60000
	// DefaultServiceCurveMinSamples 是置信度门槛（样本数）。
	DefaultServiceCurveMinSamples = 8
	// DefaultServiceCurveKneeTolerance 是拐点判据的相对余量。
	DefaultServiceCurveKneeTolerance = 0.10
	// DefaultServiceCurveKneeSlope 是样本不足时的放大斜率（每流）。
	DefaultServiceCurveKneeSlope = 0.08
	// DefaultServiceCurveMaxAmplification 是放大系数上限。
	DefaultServiceCurveMaxAmplification = 4.0
	// DefaultServiceCurveTTFTBudgetRatio 是 TTFT 预算比例。
	DefaultServiceCurveTTFTBudgetRatio = 0.70
	// DefaultServiceCurveTPOTBudgetRatio 是 TPOT 预算比例。
	DefaultServiceCurveTPOTBudgetRatio = 0.80
	// DefaultServiceCurveBaselineWarmupSamples 是冻结基线的样本门槛。
	DefaultServiceCurveBaselineWarmupSamples = 32
	// DefaultServiceCurveTieEpsilon 是建议的 tie 阈值（比值量纲）。
	DefaultServiceCurveTieEpsilon = 0.02
	// DefaultServiceCurveKneeFallbackStreams 是兜底拐点（仅当配置的
	// amplification_guard.knee_inflight 也不可用时才会用到）。
	DefaultServiceCurveKneeFallbackStreams = 6.0
)

// DefaultServiceCurveConfig 返回服务曲线的默认参数。
//
// 注意：本函数的返回值**不会**在任何未显式启用 service_curve 策略的部署里
// 被读到，因此它不改变任何既有行为。
func DefaultServiceCurveConfig() ServiceCurveConfig {
	return ServiceCurveConfig{
		WindowSamples:         DefaultServiceCurveWindowSamples,
		WindowTTLMS:           DefaultServiceCurveWindowTTLMS,
		MinSamples:            DefaultServiceCurveMinSamples,
		KneeTolerance:         DefaultServiceCurveKneeTolerance,
		KneeSlopeDefault:      DefaultServiceCurveKneeSlope,
		MaxAmplification:      DefaultServiceCurveMaxAmplification,
		TTFTBudgetRatio:       DefaultServiceCurveTTFTBudgetRatio,
		TPOTBudgetRatio:       DefaultServiceCurveTPOTBudgetRatio,
		BaselineWarmupSamples: DefaultServiceCurveBaselineWarmupSamples,
		TieEpsilon:            DefaultServiceCurveTieEpsilon,
	}
}

// normalizeServiceCurveConfig 把"配置里没写"（0 值）的参数替换成默认值。
//
// 逐字段兜底，理由与 normalizeCapacityConfig 相同：只配了一个比例的部署
// 不应该因此丢掉窗口长度与拐点判据。KneeFallbackStreams 保持 0 的语义
// （0 = 复用 amplification_guard.knee_inflight），由 NewScheduler 在
// AmplificationGuard 归一化之后接上。
func normalizeServiceCurveConfig(c ServiceCurveConfig) ServiceCurveConfig {
	d := DefaultServiceCurveConfig()
	if c.WindowSamples <= 0 {
		c.WindowSamples = d.WindowSamples
	}
	if c.WindowTTLMS < 0 {
		c.WindowTTLMS = d.WindowTTLMS
	}
	if c.MinSamples <= 0 {
		c.MinSamples = d.MinSamples
	}
	if c.KneeTolerance <= 0 || math.IsNaN(c.KneeTolerance) || math.IsInf(c.KneeTolerance, 0) {
		c.KneeTolerance = d.KneeTolerance
	}
	if c.KneeSlopeDefault < 0 || math.IsNaN(c.KneeSlopeDefault) || math.IsInf(c.KneeSlopeDefault, 0) {
		c.KneeSlopeDefault = d.KneeSlopeDefault
	}
	if c.KneeFallbackStreams < 0 {
		c.KneeFallbackStreams = 0
	}
	if c.MaxAmplification < 1 {
		// 小于 1 的"上限"会把放大变成缩小，方向反了。
		c.MaxAmplification = d.MaxAmplification
	}
	if c.TTFTBudgetRatio <= 0 || c.TTFTBudgetRatio > 1 {
		c.TTFTBudgetRatio = d.TTFTBudgetRatio
	}
	if c.TPOTBudgetRatio <= 0 || c.TPOTBudgetRatio > 1 {
		c.TPOTBudgetRatio = d.TPOTBudgetRatio
	}
	if c.GatewayDispatchOverheadMS < 0 {
		c.GatewayDispatchOverheadMS = 0
	}
	if c.BaselineWarmupSamples <= 0 {
		c.BaselineWarmupSamples = d.BaselineWarmupSamples
	}
	if c.TieEpsilon < 0 {
		c.TieEpsilon = 0
	}
	return c
}

// TieSavingCaliber 返回 tie 次序所用的前缀节省口径（`gated` / `raw`）。
//
// 它被启动日志的 `ServiceCurveDescription` 引用：本次修复改变了
// `service_curve` 模式的 tie 次序，而"这一轮到底按哪一套排序"必须能
// 从日志一眼确认（尤其是回退开关被打开时）。
func (c ServiceCurveConfig) TieSavingCaliber() string {
	if c.TieSavingUsesRawAffinity {
		return "raw"
	}
	return "gated"
}

// ServiceCurveDescription 返回一句话描述生效形态，供启动日志确认。
//
// 存在的理由与 CapacityDescription / PoolDescription 相同：本项的参数
// 分散在十几个字段里，"这轮实验到底按什么预算打分"必须能一眼确认。
func (c ServiceCurveConfig) ServiceCurveDescription(strategy string) string {
	if strategy != StrategyServiceCurve {
		return "off(strategy=" + strategy + ")"
	}
	return fmt.Sprintf(
		"on(window=%d, ttl=%dms, min_samples=%d, knee_tol=%.2f, slope=%.3f, knee_fallback=%s, max_amp=%.2f, ttft_budget=%.2f*p99, tpot_budget=%.2f*p99, dispatch_overhead=%.1fms, tie_epsilon=%g, tie_saving=%s)",
		c.WindowSamples, c.WindowTTLMS, c.MinSamples, c.KneeTolerance,
		c.KneeSlopeDefault, trimFloat(c.KneeFallbackStreams), c.MaxAmplification,
		c.TTFTBudgetRatio, c.TPOTBudgetRatio, c.GatewayDispatchOverheadMS, c.TieEpsilon,
		c.TieSavingCaliber())
}

// ---------------------------------------------------------------- 观测输入

// ServiceObservation 是 M11 在流式请求收尾时上报给**服务曲线窗口**的一次观测。
//
// # 与 `DecodeObservation` 的关系（不要混为一谈）
//
// 唯一 TPOT 源是 M11 的 `DecodeObservation`（owner: m11-project），它在流式
// 收尾阶段构造一次、不可变，再写入五处：访问日志 / Prometheus / Registry /
// `?explain=` / 调度器 EWMA。**M7 不定义、不重建、不重算它**，只消费。
//
// 本结构是 M7 自己的**窗口入参**：它比 `DecodeObservation` 多带"这次是谁、
// 哪一档、排队多久、输入多长"这些归格信息，而 TPOT 那部分字段
// （`TPOTPureMS` / `DecodeMS` / `CompletionTokens` / `TPOTValid` / `TPOTReason`）
// 的名称与语义与 `DecodeObservation` **逐字一致**，M11 只需做字段搬运，
// 不存在第二次计算。
//
// **M7 内不存在任何 `DecodeMS / max(CompletionTokens-1, 1)` 形式的计算**
// （合并审查的判据）：唯一**构造点**是 M11 的 `DecodeObservation`
// （`internal/api/decode_observation.go`，冻结 §1 指定），M4 只读消费。
type ServiceObservation struct {
	// InstanceID 是本次请求实际派发到的实例（非空）。
	InstanceID string
	// Class 是本次请求的输出长度档位（M7 的纯分类）。
	Class OutputClass

	// TTFTMS is time to first visible content in milliseconds. Legacy callers
	// include gateway wait; TTFTFromUpstreamDispatch selects the backend scope.
	// Values <= 0 mean no sample.
	TTFTMS float64
	// TTFTFromUpstreamDispatch excludes pre-dispatch gateway/L3 waiting.
	TTFTFromUpstreamDispatch bool
	// QueueWaitMS 是本次在网关等待队列里的停留时长（毫秒）。
	QueueWaitMS float64
	// Stage values are actual backend measurements returned after this request was routed.
	StageQueueWaitMS        float64
	StagePrefillMS          float64
	QueuePressureAtDecision float64
	StageTimingValid        bool
	// PromptTokens 是 M6 的输入估算（Token 数）。
	PromptTokens int
	// ExpectedOutput 是本次预计输出长度（Token 数）。
	ExpectedOutput int

	// DecodeMS 是**已扣除网关排队**的纯解码墙钟时长（毫秒）。
	DecodeMS float64
	// CompletionTokens 是流末 usage 给出的输出 Token 数
	// （**绝不是 SSE 块数**）。
	CompletionTokens int64
	// GeneratedChunks 是本次已生成输出**块**数（进度口径，不是 Token 数）。
	GeneratedChunks int64

	// TPOTPureMS 是纯 decode TPOT（毫秒/输出 Token）= 唯一口径的计算结果。
	TPOTPureMS float64
	// TPOTValid 为 false 时 `TPOTPureMS` 一律忽略（未知 ≠ 0）。
	TPOTValid bool
	// TPOTReason 是本次观测的稳定原因标签（ok / no_first_token /
	// completion_tokens_le_1 / gen_ms_le_0）。M7 只用它做诊断透传，
	// **不据它做任何判定**——判定只看 `TPOTValid`。
	TPOTReason string
	// DecodeExposure 是 M11 在实际可见输出期间采集的有界负载直方图。
	// 缺失或覆盖率不足时不参与拐点/斜率拟合。
	DecodeExposure DecodeLoadExposure
}

// serviceObservationOutputShare converts the completed request's measured
// output into the same reservation unit used by TokensInflight:
// prompt estimate + expected output + context safety margin. It is the
// corrected output-only view; legacy scoring keeps the frozen historical view.
func serviceObservationOutputShare(obs ServiceObservation, safetyMargin int) float64 {
	if obs.ExpectedOutput <= 0 || obs.CompletionTokens <= 0 {
		return 0
	}
	prompt := max(obs.PromptTokens, 0)
	safety := max(safetyMargin, 0)
	reserved := float64(prompt) + float64(obs.ExpectedOutput) + float64(safety)
	if reserved <= 0 || math.IsNaN(reserved) || math.IsInf(reserved, 0) {
		return 0
	}
	output := min(float64(obs.CompletionTokens), float64(obs.ExpectedOutput))
	share := output / reserved
	if share <= 0 || math.IsNaN(share) || math.IsInf(share, 0) {
		return 0
	}
	if share > 1 {
		return 1
	}
	return share
}

// serviceObservationLegacyOutputShare preserves the historical window formula
// from the frozen source at HEAD: completion / (prompt + completion).
func serviceObservationLegacyOutputShare(obs ServiceObservation) float64 {
	total := int64(obs.PromptTokens) + obs.CompletionTokens
	if total <= 0 || obs.CompletionTokens <= 0 {
		return 0
	}
	return float64(obs.CompletionTokens) / float64(total)
}

// ServiceCurveConfig 返回当前生效的服务曲线配置（只读快照）。
func (s *Scheduler) ServiceCurveConfig() ServiceCurveConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.ServiceCurve
}
