// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 服务曲线（service_curve）——按 {后端 × 输出档位} 维护滑动窗口，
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
	"sort"
	"time"

	"maas-smart-gateway/internal/registry"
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

// ---------------------------------------------------------------- 单元格

// ServiceCell 是一个 {后端 × 输出档位} 单元格的实时观测汇总，供
// `/debug/instances` 与报告读取。
//
// 字段的含义与单位都是**稳定对外口径**：报告里的"这一档在这台实例上的
// 拐点在哪"必须能直接对上这里的数字，因此不得改名或改单位。
type ServiceCell struct {
	BackendID string `json:"backend"`
	Class     string `json:"class"`

	// TTFTMS 含网关排队的首 Token 延迟（窗口均值，毫秒）。
	TTFTMS float64 `json:"ttft_ms"`
	// PurePrefillMSPerToken 是**已扣网关排队**的纯 prefill（毫秒/输入 Token）。
	PurePrefillMSPerToken   float64 `json:"pure_prefill_ms_per_token"`
	QueueRateMSPerPressure  float64 `json:"queue_rate_ms_per_pressure"`
	QueueModelSamples       int     `json:"queue_model_samples"`
	QueueKneePressure       float64 `json:"queue_knee_pressure"`
	QueueSlopeMSPerPressure float64 `json:"queue_slope_ms_per_pressure"`
	QueueHingeValid         bool    `json:"queue_hinge_valid"`
	// PureDecodeTPOTMS 是**已扣网关排队**的纯 decode TPOT（毫秒/输出 Token），
	// 窗口**均值**。与访问日志 `tpot_pure_ms` 同一口径。
	PureDecodeTPOTMS float64 `json:"pure_decode_tpot_ms"`
	// BaselinePureDecodeTPOTMS 是服务曲线的**基准速率**（毫秒/输出 Token）：
	// 窗口内**拐点以内观测到的最好那一次** TPOT。
	//
	// 为什么不直接用窗口均值当基准：高并发样本本身已经被放大（8ms → 10.56ms），
	// 把它们平均进基准，再乘一次放大系数，等于**把同一份负载放大计两次**。
	// 均值仍然保留在 `PureDecodeTPOTMS` 上供报告阅读，但曲线用这一条。
	// 取"最好的一次"而不是"拐点那一档的均值"：低负载观测天然更接近物理服务
	// 速率，而均值会被少数几个偏慢的样本抬高。
	BaselinePureDecodeTPOTMS float64 `json:"baseline_pure_decode_tpot_ms"`
	// QueueWaitMS 是网关排队等待（窗口均值，毫秒）。
	QueueWaitMS float64 `json:"queue_wait_ms"`

	// ActiveDecodeStreams 是解码中的流数（窗口均值，个）。
	ActiveDecodeStreams float64 `json:"active_decode_streams"`
	// InflightRequests 是网关侧在途请求数（窗口均值，个）。
	InflightRequests float64 `json:"inflight_requests"`
	// InflightOutputTokens 是在途工作量里**属于输出**的部分（窗口均值，Token）。
	// 由 `tokens_inflight × 观测到的输出占比` 估算——M4 没有单独的
	// "在途输出 Token"读数。口径由 decode_load_mode 决定：legacy/shadow
	// 使用历史分摊；output_only 使用修正后的 WorkTicket 预留单位分摊。
	InflightOutputTokens float64 `json:"inflight_output_tokens"`
	// DecodeTokensPerSec 是**每流**输出吞吐（Token/秒）= 1000 / 纯 TPOT。
	//
	// 刻意**不混入** `BackendDecodeTokensPS`：后者是"该实例所有流加起来的
	// 聚合吞吐"，与每流速率不是同一个量纲（禁止事项 31）。
	DecodeTokensPerSec float64 `json:"decode_tokens_per_sec"`

	// PrefixHitTokens 是最近一次读到的前缀缓存命中 Token 累计值（个）。
	PrefixHitTokens float64 `json:"prefix_hit_tokens"`
	// PrefixHitValid 为 false 时上面的值无效（后端不暴露该计数器）。
	PrefixHitValid bool `json:"prefix_hit_valid"`

	// SignalAt 是最近一次写入样本的时刻。
	SignalAt time.Time `json:"signal_at"`
	// Samples 是窗口内的**有效**样本数（已剔除超期样本）。
	Samples int `json:"samples"`
	// TPOTSamples 是有纯 decode TPOT 的样本数。
	TPOTSamples int `json:"tpot_samples"`
	// Confidence 取 ConfidenceInvalid / ConfidenceLow / ConfidenceOK。
	Confidence string `json:"confidence"`

	// KneeConcurrency 是该实例的**拐点并发**（流数）：在线估计值，
	// 估计不出来时用兜底值。
	KneeConcurrency float64 `json:"knee_concurrency"`
	// KneeSource 取 `estimated` / `config`。
	KneeSource string `json:"knee_source"`
	// AmplificationSlope 是越过拐点后每多一条流的相对放大（在线估计或兜底）。
	AmplificationSlope float64 `json:"amplification_slope"`
	// Amplification 是本次（诊断时）按窗口在途流数算出的放大系数。
	Amplification float64 `json:"amplification"`

	// TTFTp99MS / PureDecodeTPOTp99MS 是窗口内的 P99（毫秒），
	// 供核对冻结基线与实际窗口是否一致。
	TTFTp99MS           float64 `json:"ttft_p99_ms"`
	PureDecodeTPOTp99MS float64 `json:"pure_decode_tpot_p99_ms"`

	// OutputShare 是在途工作量里输出所占比例的窗口均值（0~1）。
	OutputShare                    float64 `json:"output_share"`
	LegacyOutputShare              float64 `json:"legacy_output_share"`
	OutputOnlyOutputShare          float64 `json:"output_only_output_share"`
	legacyInflightOutputTokens     float64
	outputOnlyInflightOutputTokens float64
}

// serviceSample 是一次请求收尾的原始观测（窗口元素）。
type serviceSample struct {
	at                    time.Time
	ttftMS                float64
	tpotMS                float64
	prefillMS             float64
	stageQueueWaitMS      float64
	queuePressure         float64
	queueWaitMS           float64
	streams               float64
	reqs                  float64
	tokens                float64
	legacyOutputShare     float64
	outputOnlyOutputShare float64
	decodeExposure        DecodeLoadExposure
}

// serviceCellAgg 是一个单元格窗口内的聚合读数（懒计算、缓存）。
type serviceCellAgg struct {
	ttftMS                  float64
	tpotMS                  float64
	prefillMS               float64
	queueRateMSPerPressure  float64
	queueModelSamples       int
	queueKneePressure       float64
	queueSlopeMSPerPressure float64
	queueHingeValid         bool
	queueWaitMS             float64
	streams                 float64
	reqs                    float64
	tokens                  float64
	legacyOutputShare       float64
	outputOnlyOutputShare   float64
	throughput              float64

	ttftP99MS float64
	tpotP99MS float64
	// baseTPOTMS 是服务曲线的基准速率：拐点以内观测到的最好一次 TPOT。
	baseTPOTMS float64

	samples     int
	tpotSamples int
	updatedAt   time.Time

	knee  float64
	slope float64
	// kneeEstimated 为 true 表示拐点来自窗口内的在线估计。
	kneeEstimated bool

	prefixHitTokens float64
	prefixHitValid  bool
}

// serviceCellState 是一个 {后端 × 输出档位} 单元格的滑动窗口。
//
// 环形缓冲只保留最近 WindowSamples 条样本（内存有界），聚合读数在
// **窗口内**重算（真正的滑动窗口均值，而不是无界的 EWMA）——
// 这一点是刻意的：拐点判据要回答"最近这一档在什么并发上开始变慢"，
// 无界 EWMA 会把半小时前的低负载观测一起平均进来，拐点随之漂移。
type serviceCellState struct {
	ring  []serviceSample
	head  int
	count int
	dirty bool
	agg   serviceCellAgg
	// Cached aggregates expire with their oldest still-valid sample even when
	// no new observation arrives for this backend/output class.
	aggTTL    time.Duration
	expiresAt time.Time

	// lastPrefixHitTokens 是最近一次从 M4 读到的前缀命中累计值。
	lastPrefixHitTokens float64
	lastPrefixHitValid  bool
}

// put 写入一条样本（覆盖最旧的一条）。
func (st *serviceCellState) put(s serviceSample, window int) {
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	if len(st.ring) != window {
		// 窗口长度变化（热改配置）时重建：保留不了就重建，比按旧长度
		// 继续写更容易解释。
		old := st.ring
		oldCount := st.count
		oldHead := st.head
		st.ring = make([]serviceSample, window)
		st.head, st.count = 0, 0
		for i := 0; i < oldCount; i++ {
			st.put(old[(oldHead+i)%len(old)], window)
		}
	}
	st.ring[st.head] = s
	st.head = (st.head + 1) % len(st.ring)
	if st.count < len(st.ring) {
		st.count++
	}
	st.dirty = true
}

// read 计算（必要时重算）窗口内的聚合读数。
//
// 超期样本不参与聚合（保鲜期语义），但保留在环形缓冲里等被覆盖。
// 没有任何有效样本时返回 ok=false —— 调用方据此把该格标记为
// ConfidenceInvalid，**绝不允许**把返回值 0 当成"这台很快"。
func fitObservedQueueHinge(samples []serviceSample) (float64, float64, bool) {
	if len(samples) < 2 {
		return 0, 0, false
	}
	pressures := make([]float64, 0, len(samples))
	hasZeroWait := false
	hasPositiveWait := false
	for _, sample := range samples {
		if sample.queuePressure <= 0 || math.IsNaN(sample.queuePressure) || math.IsInf(sample.queuePressure, 0) ||
			sample.stageQueueWaitMS < 0 || math.IsNaN(sample.stageQueueWaitMS) || math.IsInf(sample.stageQueueWaitMS, 0) {
			continue
		}
		pressures = append(pressures, sample.queuePressure)
		if sample.stageQueueWaitMS == 0 {
			hasZeroWait = true
		}
		if sample.stageQueueWaitMS > 0 {
			hasPositiveWait = true
		}
	}
	if !hasZeroWait || !hasPositiveWait || len(pressures) < 2 {
		return 0, 0, false
	}
	sort.Float64s(pressures)
	bestKnee, bestSlope, bestSSE := 0.0, 0.0, math.Inf(1)
	for i, knee := range pressures {
		if i > 0 && knee == pressures[i-1] {
			continue
		}
		var numerator, denominator float64
		zeroSide, positiveSide := false, false
		for _, sample := range samples {
			if sample.queuePressure <= knee && sample.stageQueueWaitMS == 0 {
				zeroSide = true
			}
			delta := sample.queuePressure - knee
			if delta <= 0 {
				continue
			}
			if sample.stageQueueWaitMS > 0 {
				positiveSide = true
			}
			numerator += delta * sample.stageQueueWaitMS
			denominator += delta * delta
		}
		if !zeroSide || !positiveSide || denominator == 0 {
			continue
		}
		slope := numerator / denominator
		if slope <= 0 || math.IsNaN(slope) || math.IsInf(slope, 0) {
			continue
		}
		var sse float64
		for _, sample := range samples {
			predicted := slope * math.Max(0, sample.queuePressure-knee)
			delta := sample.stageQueueWaitMS - predicted
			sse += delta * delta
		}
		if sse < bestSSE-1e-9 || (math.Abs(sse-bestSSE) <= 1e-9 && knee < bestKnee) {
			bestKnee, bestSlope, bestSSE = knee, slope, sse
		}
	}
	if math.IsInf(bestSSE, 1) {
		return 0, 0, false
	}
	return bestKnee, bestSlope, true
}

func (st *serviceCellState) read(now time.Time, cfg ServiceCurveConfig) (serviceCellAgg, bool) {
	window := cfg.WindowSamples
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	ttl := time.Duration(0)
	if cfg.WindowTTLMS > 0 {
		ttl = time.Duration(cfg.WindowTTLMS) * time.Millisecond
	}

	if st.dirty || len(st.ring) != window || st.aggTTL != ttl ||
		(!st.expiresAt.IsZero() && now.After(st.expiresAt)) {
		agg := serviceCellAgg{
			prefixHitTokens: st.lastPrefixHitTokens,
			prefixHitValid:  st.lastPrefixHitValid,
		}
		var expiresAt time.Time
		var (
			sumTTFT, sumTPOT, sumPrefill, sumQueue float64
			sumStreams, sumReqs, sumTokens         float64
			sumLegacyShare, sumOutputOnlyShare     float64
			nTTFT, nTPOT, nPrefill                 int
			sumQueueWait, sumQueuePressureSquared  float64
			nQueueModel                            int
			queueSamples                           []serviceSample
			ttfts, tpots                           []float64
		)
		for i := 0; i < st.count; i++ {
			s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
			if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
				continue
			}
			if !s.at.IsZero() && ttl > 0 {
				at := s.at.Add(ttl)
				if expiresAt.IsZero() || at.Before(expiresAt) {
					expiresAt = at
				}
			}
			agg.samples++
			sumStreams += s.streams
			sumReqs += s.reqs
			sumTokens += s.tokens
			sumLegacyShare += s.legacyOutputShare
			sumOutputOnlyShare += s.outputOnlyOutputShare
			if s.ttftMS > 0 {
				sumTTFT += s.ttftMS
				nTTFT++
				ttfts = append(ttfts, s.ttftMS)
			}
			if s.prefillMS > 0 {
				sumPrefill += s.prefillMS
				nPrefill++
			}
			if s.queuePressure > 0 && s.stageQueueWaitMS >= 0 {
				sumQueueWait += s.stageQueueWaitMS * s.queuePressure
				sumQueuePressureSquared += s.queuePressure * s.queuePressure
				nQueueModel++
				queueSamples = append(queueSamples, s)
			}
			if s.queueWaitMS >= 0 {
				sumQueue += s.queueWaitMS
			}
			if s.tpotMS > 0 {
				exposureValid := true
				if cfg.DecodeExposureTraining {
					_, exposureValid = s.decodeExposure.DecodeLoadP95()
				}
				if exposureValid {
					sumTPOT += s.tpotMS
					nTPOT++
					tpots = append(tpots, s.tpotMS)
				}
			}
			if s.at.After(agg.updatedAt) {
				agg.updatedAt = s.at
			}
		}
		if agg.samples > 0 {
			agg.streams = sumStreams / float64(agg.samples)
			agg.reqs = sumReqs / float64(agg.samples)
			agg.tokens = sumTokens / float64(agg.samples)
			agg.legacyOutputShare = sumLegacyShare / float64(agg.samples)
			agg.outputOnlyOutputShare = sumOutputOnlyShare / float64(agg.samples)
			agg.queueWaitMS = sumQueue / float64(agg.samples)
		}
		if nTTFT > 0 {
			agg.ttftMS = sumTTFT / float64(nTTFT)
			agg.ttftP99MS = percentileOf(ttfts, 0.99)
		}
		if nPrefill > 0 {
			agg.prefillMS = sumPrefill / float64(nPrefill)
		}
		if nQueueModel > 0 && sumQueuePressureSquared > 0 {
			agg.queueRateMSPerPressure = sumQueueWait / sumQueuePressureSquared
			agg.queueModelSamples = nQueueModel
			agg.queueKneePressure, agg.queueSlopeMSPerPressure, agg.queueHingeValid = fitObservedQueueHinge(queueSamples)
		}
		if nTPOT > 0 {
			agg.tpotMS = sumTPOT / float64(nTPOT)
			agg.tpotP99MS = percentileOf(tpots, 0.99)
			if agg.tpotMS > 0 {
				agg.throughput = 1000.0 / agg.tpotMS
			}
			agg.tpotSamples = nTPOT
		}
		// 拐点、斜率与**基准速率**：只用"同一并发档位上的最佳观测"，
		// 理由见 estimateKnee。
		knee, slope, estimated, base := estimateKnee(st, now, ttl, cfg)
		agg.knee, agg.slope, agg.kneeEstimated, agg.baseTPOTMS = knee, slope, estimated, base
		if agg.baseTPOTMS <= 0 {
			// 窗口里连一个 TPOT 样本都没有（或全部超期）：基准为 0，
			// 由调用方按"无信号"处理，**不得**用均值顶替——均值同样不可用。
			agg.baseTPOTMS = 0
		}
		st.agg = agg
		st.aggTTL, st.expiresAt = ttl, expiresAt
		st.dirty = false
	}
	return st.agg, st.agg.samples > 0
}

// estimateKnee 在线估计该实例的拐点并发与放大斜率。
//
// # 判据
//
// 把窗口样本按"观测到的解码流数"归档，每档只保留**该档最低的 TPOT**
// （同一并发下最好的一次观测，噪声不会让拐点提前）：
//
//	minTPOT = 各档最低 TPOT 的最小值
//	拐点    = 从低到高扫描，**第一个** TPOT > minTPOT × (1 + tolerance)
//	          的档位之前的那个档位
//
// 取"第一个越界档位之前"而不是"最后一个未越界档位"：非单调噪声下后者会
// 让拐点跳到很后面（中间某个高并发档偶然测到一个低值），从而把放大
// 整段忽略掉——那正是"明明已经越了拐点，预测值却还在按低负载算"。
//
// 斜率 = 越界各档 `(bestTPOT_c / minTPOT − 1) / (c − knee)` 的中位数。
// 用中位数而不是最小二乘：样本少、又天然带噪，中位数对单个离群点免疫。
//
// # 容差与"单步放大比例"的关系（必须一起读）
//
// 判据是"相对最低观测上浮**超过** tolerance"，因此容差决定了能分辨多大的
// 单步放大：本机 Mock 每多一条流约放大 8%，若容差取默认的 0.10，则第一条
// 越界流那一档（1.08 倍）**判不出越界**，拐点估计整体滞后一档 ⇒ 放大被
// 低估，而"低估放大"是危险方向（预测值偏乐观 → 正好把流量灌进已经越了
// 拐点的实例）。**容差必须小于期望分辨的单步放大比例**：接 8%/条的后端
// 应配 0.05。这条关系写进契约而不是留在代码里，因为它是一个**可调参数
// 与后端特性之间的耦合**，调错时症状是"拐点看起来比实际晚一档"。
//
// **样本不足时返回估计失败**（kneeEstimated=false），由调用方用配置的
// 兜底拐点与兜底斜率——绝不用 0 或 1 顶替（那会让"还不了解这台实例"
// 看起来"它没有拐点、怎么压都不会慢"）。
func estimateKnee(st *serviceCellState, now time.Time, ttl time.Duration, cfg ServiceCurveConfig) (knee float64, slope float64, estimated bool, baseTPOTMS float64) {
	if cfg.DecodeExposureTraining {
		return estimateExposureKnee(st, now, ttl)
	}
	best := map[int]float64{}
	for i := 0; i < st.count; i++ {
		s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
		if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
			continue
		}
		if s.tpotMS <= 0 {
			continue
		}
		conc := int(math.Round(s.streams))
		if cfg.DecodeExposureTraining {
			var ok bool
			conc, ok = s.decodeExposure.DecodeLoadP95()
			if !ok {
				continue
			}
		}
		if conc < 1 {
			conc = 1
		}
		if cur, ok := best[conc]; !ok || s.tpotMS < cur {
			best[conc] = s.tpotMS
		}
	}
	if len(best) < 2 {
		// 只有一个并发档位：**无法**回答"过没过拐点"，但**可以**给出基准
		// 速率（那一档上的最好观测就是它在低负载下的服务速率）。
		// 这是刻意的区分：曲线要能工作，拐点估计可以等到有第二个档位。
		one := 0.0
		for _, v := range best {
			one = v
		}
		return 0, 0, false, one
	}
	levels := make([]int, 0, len(best))
	for c := range best {
		levels = append(levels, c)
	}
	sort.Ints(levels)

	minTPOT := math.Inf(1)
	for _, c := range levels {
		if best[c] < minTPOT {
			minTPOT = best[c]
		}
	}
	if !(minTPOT > 0) || math.IsInf(minTPOT, 0) {
		return 0, 0, false, 0
	}

	tol := cfg.KneeTolerance
	if tol <= 0 {
		tol = DefaultServiceCurveKneeTolerance
	}
	knee = float64(levels[0])
	crossed := make([]int, 0, len(levels))
	hit := false
	for _, c := range levels {
		if best[c] > minTPOT*(1+tol) {
			hit = true
			crossed = append(crossed, c)
			continue
		}
		if !hit {
			knee = float64(c)
		}
	}
	if !hit {
		// 整个窗口里都没有越过容差：拐点在观测范围之上，取最高档。
		// 这是**有依据的估计**（"至少到这一档还没有明显放大"），
		// 与"样本不足"是两件事。
		return float64(levels[len(levels)-1]), 0, true, minTPOT
	}
	if len(crossed) == 0 {
		crossed = append(crossed, levels[len(levels)-1])
	}
	slopes := make([]float64, 0, len(crossed))
	for _, c := range crossed {
		if float64(c) <= knee {
			continue
		}
		slopes = append(slopes, (best[c]/minTPOT-1)/(float64(c)-knee))
	}
	slope = 0.0
	if len(slopes) > 0 {
		slope = medianOf(slopes)
	}
	// 基准速率 = **拐点以内**观测到的最好一次 TPOT。
	//
	// 用"拐点以内"而不是"整个窗口的最小值"：越界样本偶然测到一个低值
	// （上游抖动、请求特别短）会把基准压到不真实的水平，随后乘放大系数
	// 会得到偏乐观的预测——方向危险。窗口里没有拐点以内的样本时
	// （样本从高并发开始）退回全局最小值，并如实由调用方按 medium 置信度处理。
	base := math.Inf(1)
	for _, c := range levels {
		if float64(c) <= knee && best[c] < base {
			base = best[c]
		}
	}
	if math.IsInf(base, 0) {
		base = minTPOT
	}
	return knee, slope, true, base
}

// estimateExposureKnee fits each request's TPOT against its complete
// duration-weighted decode-load distribution. A scalar P95 would pair a
// whole-request TPOT with only the tail of its load trajectory.
func estimateExposureKnee(st *serviceCellState, now time.Time, ttl time.Duration) (float64, float64, bool, float64) {
	type point struct {
		tpot, mean float64
		bins       [decodeExposureBuckets]uint32
		duration   uint64
	}
	points := make([]point, 0, st.count)
	var globalBase float64
	for i := 0; i < st.count; i++ {
		s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
		if (!s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl) || s.tpotMS <= 0 || s.decodeExposure.DurationMS == 0 || s.decodeExposure.AllValidMS*5 < s.decodeExposure.DurationMS*4 {
			continue
		}
		p := point{tpot: s.tpotMS, bins: s.decodeExposure.AllInflightMS, duration: s.decodeExposure.AllValidMS}
		for n, ms := range p.bins {
			p.mean += float64(n) * float64(ms)
		}
		p.mean /= float64(p.duration)
		points = append(points, p)
		if globalBase == 0 || p.tpot < globalBase {
			globalBase = p.tpot
		}
	}
	if len(points) < 2 {
		return 0, 0, false, globalBase
	}
	bestErr := math.Inf(1)
	bestKnee, bestSlope, bestBase := 0.0, 0.0, globalBase
	for candidate := 1; candidate < decodeExposureBuckets-1; candidate++ {
		base := math.Inf(1)
		for _, p := range points {
			var atOrBelow uint64
			for n := 0; n <= candidate; n++ {
				atOrBelow += uint64(p.bins[n])
			}
			if atOrBelow*20 >= p.duration*19 && p.tpot < base {
				base = p.tpot
			}
		}
		if math.IsInf(base, 0) || base <= 0 {
			continue
		}
		xs, ys := make([]float64, 0, len(points)), make([]float64, 0, len(points))
		for _, p := range points {
			var excess float64
			for n, ms := range p.bins {
				if n > candidate {
					excess += float64(n-candidate) * float64(ms)
				}
			}
			x := excess / float64(p.duration)
			xs = append(xs, x)
			ys = append(ys, p.tpot/base-1)
		}
		ratios := make([]float64, 0, len(xs))
		for i, x := range xs {
			if x > 0 && ys[i] > 0 {
				ratios = append(ratios, ys[i]/x)
			}
		}
		if len(ratios) == 0 {
			continue
		}
		candidateSlope := medianOf(ratios)
		if candidateSlope < 0 || math.IsNaN(candidateSlope) || math.IsInf(candidateSlope, 0) {
			continue
		}
		residuals := make([]float64, len(xs))
		for i := range xs {
			residuals[i] = math.Abs(ys[i] - candidateSlope*xs[i])
		}
		err := medianOf(residuals)
		if err < bestErr {
			bestErr, bestKnee, bestSlope, bestBase = err, float64(candidate), candidateSlope, base
		}
	}
	if bestKnee == 0 {
		return 0, 0, false, globalBase
	}
	return bestKnee, bestSlope, true, bestBase
}

// ---------------------------------------------------------------- 窗口容器

// serviceWindow 是全部 {后端 × 输出档位} 单元格与按档基线的容器。
//
// 与 overload / capacity / fairShare 一样是**调度器自己的状态**：
// 禁止事项 2 要求 Pick 路径不得修改 M4 的信号，而本结构一个字节都不写 M4。
type serviceWindow struct {
	cells map[string]*serviceCellState
	tiers map[string]*tierBaselineState
}

// serviceCellKey 是单元格的键：`<实例 ID>|<档位名>`。
//
// 与 fairShare 的桶键同构（`<instance>|<class>`）：两处都用同一个拼接方式，
// 报告脚本才能用同一条规则把两个面 join 起来。
func serviceCellKey(instanceID string, class OutputClass) string {
	return instanceID + "|" + class.String()
}

// tierBaselineState 是一个输出档位的基线状态（**按档、不按实例**）。
//
// 按档而不是按实例，是因为预算的定义就是"这一档请求在达标线上的耗时"：
// 它是集群级的目标，不是某台实例的能力。按实例保存会退化成"每台都和
// 自己比"，违约永远不会发生。
type tierBaselineState struct {
	ring  []serviceSample
	head  int
	count int

	frozenTTFTP99MS float64
	frozenTPOTP99MS float64
	frozen          bool
	frozenAt        time.Time
}

func (tb *tierBaselineState) put(s serviceSample, window int) {
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	if len(tb.ring) != window {
		tb.ring = make([]serviceSample, window)
		tb.head, tb.count = 0, 0
	}
	tb.ring[tb.head] = s
	tb.head = (tb.head + 1) % len(tb.ring)
	if tb.count < len(tb.ring) {
		tb.count++
	}
}

// baselineReading 是一次按档预算推导的结果。
type baselineReading struct {
	TTFTP99MS   float64
	TPOTP99MS   float64
	TTFTValid   bool
	TPOTValid   bool
	TTFTSamples int
	TPOTSamples int
	Source      string
}

// baseline 推导某个输出档位本次生效的基线。
//
// 回退顺序（每一档都必须在结果里被标出来，否则报告无法解释"这个预算
// 是标定的还是临时的"）：
//
//	① 配置            baseline_*_p99_ms.<档位>        → config
//	② 冻结            预热样本数达标后记下并不再改动   → frozen
//	③ 窗口临时值      当前窗口的 P99（样本不足）        → provisional
//	④ 无              连窗口都没有样本                  → none
//
// `advance` 为 false 时**不执行冻结**（只读已有的冻结值或窗口临时值）：
// 冻结会写状态，而 `Explain` 是诊断路径——让诊断行为改变被诊断的系统
// 与禁止事项 11 对过载状态机的要求同源。
func (s *Scheduler) baselineFor(class OutputClass, cfg ServiceCurveConfig, now time.Time, advance bool) baselineReading {
	var out baselineReading
	out.Source = BudgetSourceNone

	name := class.String()
	if v, ok := cfg.BaselineTTFTP99MS[name]; ok && v > 0 {
		out.TTFTP99MS, out.TTFTValid = v, true
	}
	if v, ok := cfg.BaselinePureTPOTP99MS[name]; ok && v > 0 {
		out.TPOTP99MS, out.TPOTValid = v, true
	}
	if out.TTFTValid && out.TPOTValid {
		out.Source = BudgetSourceConfig
		return out
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		return out
	}
	tb := s.serviceWin.tiers[name]
	if tb == nil {
		return out
	}

	// ② 冻结：样本数达标即冻结一次（"基线启动后按 tier 保存"）。
	if !tb.frozen && advance {
		ttfts, tpots := tb.collect(now, cfg)
		if len(ttfts) >= cfg.BaselineWarmupSamples && len(tpots) >= cfg.BaselineWarmupSamples {
			tb.frozenTTFTP99MS = percentileOf(ttfts, 0.99)
			tb.frozenTPOTP99MS = percentileOf(tpots, 0.99)
			tb.frozen = tb.frozenTTFTP99MS > 0 && tb.frozenTPOTP99MS > 0
			tb.frozenAt = now
		}
	}
	if tb.frozen {
		if !out.TTFTValid && tb.frozenTTFTP99MS > 0 {
			out.TTFTP99MS, out.TTFTValid = tb.frozenTTFTP99MS, true
		}
		if !out.TPOTValid && tb.frozenTPOTP99MS > 0 {
			out.TPOTP99MS, out.TPOTValid = tb.frozenTPOTP99MS, true
		}
		out.Source = BudgetSourceFrozen
		return out
	}

	// ③ 窗口临时值。
	ttfts, tpots := tb.collect(now, cfg)
	out.TTFTSamples, out.TPOTSamples = len(ttfts), len(tpots)
	if !out.TTFTValid && len(ttfts) > 0 {
		out.TTFTP99MS = percentileOf(ttfts, 0.99)
		out.TTFTValid = out.TTFTP99MS > 0
	}
	if !out.TPOTValid && len(tpots) > 0 {
		out.TPOTP99MS = percentileOf(tpots, 0.99)
		out.TPOTValid = out.TPOTP99MS > 0
	}
	if out.TTFTValid || out.TPOTValid {
		out.Source = BudgetSourceProvisional
	}
	return out
}

// collect 取出该档窗口内**未超期**的 TTFT 与纯 decode TPOT 样本。
func (tb *tierBaselineState) collect(now time.Time, cfg ServiceCurveConfig) ([]float64, []float64) {
	ttl := time.Duration(0)
	if cfg.WindowTTLMS > 0 {
		ttl = time.Duration(cfg.WindowTTLMS) * time.Millisecond
	}
	ttfts := make([]float64, 0, tb.count)
	tpots := make([]float64, 0, tb.count)
	for i := 0; i < tb.count; i++ {
		s := tb.ring[(tb.head-tb.count+i+len(tb.ring))%len(tb.ring)]
		if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
			continue
		}
		if s.ttftMS > 0 {
			ttfts = append(ttfts, s.ttftMS)
		}
		if s.tpotMS > 0 {
			tpots = append(tpots, s.tpotMS)
		}
	}
	return ttfts, tpots
}

// ---------------------------------------------------------------- 观测写入

// ObserveDecode 记录一次请求收尾的观测，落到 {后端 × 输出档位} 窗口。
//
// 由 M11 在流式收尾路径上调用（**每个请求一次**）。它是接入层与调度之间
// 唯一的新增链路，且只承载事实：
//
//   - 只写 M7 自己的窗口，不写 M4、不写 M11；
//   - 不做任何判定、不改变任何准入状态；未启用 service_curve 策略时
//     也照常采集——窗口是**观测面**，与"用哪套准则选点"无关。
//     这与 M2 的 `output_class_decisions_total` 在分池关闭时同样记录
//     是同一条理由：两轮实验的按档统计必须来自同一个口径才可比。
//   - **不重算 TPOT**：`TPOTValid` 为 false 时该样本不参与 TPOT 统计，
//     而不是补一个 0（0 会被读成"每 Token 零耗时"= 无限快）。
//
// 代价是每个请求一次 O(1) 写入（环形缓冲覆盖 + 标脏），聚合在读取时
// 惰性重算，因此不在请求路径上做排序或百分位计算。
func (s *Scheduler) ObserveDecode(obs ServiceObservation) {
	if s == nil || obs.InstanceID == "" {
		return
	}
	now := time.Now()
	s.mu.Lock()
	safetyMargin := s.cfg.ContextSafetyMarginTokens
	ttftQueueMode := s.cfg.ServiceCurve.TTFTQueueMode
	s.mu.Unlock()

	// 在途读数从 M4 读**快照**：它是那一刻的事实，不需要实时值
	// （实时值用于准入判定，这里是观测归档）。M7 只读不写。
	var (
		streams      float64
		reqs         float64
		tokens       float64
		prefixTokens float64
		prefixValid  bool
	)
	if s.reg != nil {
		if inst := s.reg.Get(obs.InstanceID); inst != nil {
			v := inst.Snapshot()
			streams = float64(v.Signals.ActiveDecode)
			reqs = float64(v.Signals.Concurrency)
			tokens = float64(v.Signals.TokensInflight)
			prefixTokens = float64(v.Signals.BackendPrefixCachedTokens)
			prefixValid = v.Signals.BackendPrefixCachedTokensVal
		}
	}

	// Output share must use the same reserved-work denominator as M4's
	// TokensInflight. Omitting expected-output reservation or context safety
	// margin would reclassify part of prompt/safety work as decode backlog.
	legacyShare := serviceObservationLegacyOutputShare(obs)
	outputOnlyShare := serviceObservationOutputShare(obs, safetyMargin)

	sample := serviceSample{
		at:                    now,
		ttftMS:                obs.TTFTMS,
		queueWaitMS:           obs.QueueWaitMS,
		streams:               streams,
		reqs:                  reqs,
		tokens:                tokens,
		legacyOutputShare:     legacyShare,
		outputOnlyOutputShare: outputOnlyShare,
		decodeExposure:        obs.DecodeExposure,
	}
	if obs.TPOTValid && obs.TPOTPureMS > 0 {
		sample.tpotMS = obs.TPOTPureMS
	}
	if obs.StageTimingValid && obs.StagePrefillMS >= 0 && obs.PromptTokens > 0 &&
		!math.IsNaN(obs.StagePrefillMS) && !math.IsInf(obs.StagePrefillMS, 0) {
		sample.prefillMS = obs.StagePrefillMS / float64(obs.PromptTokens)
	} else if ttftQueueMode != "observed" && ttftQueueMode != "observed_shadow" && obs.TTFTMS > 0 && obs.PromptTokens > 0 {
		// Preserve the frozen legacy path only. The observed model never treats
		// end-to-first-content as a pure Prefill sample.
		prefill := obs.TTFTMS
		if !obs.TTFTFromUpstreamDispatch {
			prefill -= obs.QueueWaitMS
		}
		if prefill > 0 {
			sample.prefillMS = prefill / float64(obs.PromptTokens)
		}
	}
	if obs.StageTimingValid && obs.QueuePressureAtDecision > 0 && obs.StageQueueWaitMS >= 0 &&
		!math.IsNaN(obs.StageQueueWaitMS) && !math.IsInf(obs.StageQueueWaitMS, 0) {
		sample.stageQueueWaitMS = obs.StageQueueWaitMS
		sample.queuePressure = obs.QueuePressureAtDecision
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		s.serviceWin = &serviceWindow{
			cells: make(map[string]*serviceCellState, 8),
			tiers: make(map[string]*tierBaselineState, 4),
		}
	}
	key := serviceCellKey(obs.InstanceID, obs.Class)
	cell := s.serviceWin.cells[key]
	if cell == nil {
		cell = &serviceCellState{}
		s.serviceWin.cells[key] = cell
	}
	cell.lastPrefixHitTokens = prefixTokens
	cell.lastPrefixHitValid = prefixValid
	cell.put(sample, s.cfg.ServiceCurve.WindowSamples)

	name := obs.Class.String()
	tb := s.serviceWin.tiers[name]
	if tb == nil {
		tb = &tierBaselineState{}
		s.serviceWin.tiers[name] = tb
	}
	tb.put(sample, s.cfg.ServiceCurve.WindowSamples)
}

// ServiceCurveConfig 返回当前生效的服务曲线配置（只读快照）。
func (s *Scheduler) ServiceCurveConfig() ServiceCurveConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.ServiceCurve
}

// ServiceCurveSnapshot 返回全部单元格的实时汇总，供诊断与报告读取。
//
// 键为 `<实例 ID>|<档位名>`。**未启用 service_curve 策略时也会返回数据**：
// 窗口是观测面，不是开关的一部分。
func (s *Scheduler) ServiceCurveSnapshot() map[string]ServiceCell {
	s.mu.Lock()
	defer s.mu.Unlock()
	// ⚠️ 先判 nil 再用。`serviceWin` 只在 `ObserveDecode` 里懒创建，而 `ObserveDecode`
	// 只由 M11 在**流式请求收尾**时调用 ⇒ 新起的网关（或任何尚未完成过一次流式请求
	// 的进程）里 `serviceWin` 仍是 nil。此处若先取 `len(s.serviceWin.cells)` 就构成
	// use-before-guard：`GET /debug/instances?explain=…` 会直接空指针 panic。
	// 同文件另外三处同款守卫（`baselineFor` / `ObserveDecode` / `ServiceCellFor`）
	// 都是先判后用，只有本处写反。
	if s.serviceWin == nil {
		return map[string]ServiceCell{}
	}
	out := make(map[string]ServiceCell, len(s.serviceWin.cells))
	now := time.Now()
	cfg := s.cfg.ServiceCurve
	for key, st := range s.serviceWin.cells {
		agg, ok := st.read(now, cfg)
		if !ok {
			continue
		}
		// 键由 `instance|class` 拼成，回读时按最后一个分隔符切分。
		sep := -1
		for i := len(key) - 1; i >= 0; i-- {
			if key[i] == '|' {
				sep = i
				break
			}
		}
		if sep < 0 {
			continue
		}
		out[key] = cellView(key[:sep], key[sep+1:], agg, cfg)
	}
	return out
}

// ServiceCellFor 返回单个 {实例 × 档位} 单元格的实时汇总。
//
// 与 ServiceCurveSnapshot 的差别只是"取一格"：诊断接口按候选逐个取用，
// 不需要把全部单元格都算一遍。
func (s *Scheduler) ServiceCellFor(instanceID string, class OutputClass) (ServiceCell, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		return ServiceCell{}, false
	}
	st := s.serviceWin.cells[serviceCellKey(instanceID, class)]
	if st == nil {
		return ServiceCell{}, false
	}
	agg, ok := st.read(time.Now(), s.cfg.ServiceCurve)
	if !ok {
		return ServiceCell{}, false
	}
	return cellView(instanceID, class.String(), agg, s.cfg.ServiceCurve), true
}

// cellView 把聚合读数转成对外结构（含置信度与拐点来源）。
func cellView(instanceID, className string, agg serviceCellAgg, cfg ServiceCurveConfig) ServiceCell {
	knee := agg.knee
	kneeSource := "config"
	if agg.kneeEstimated && knee > 0 {
		kneeSource = "estimated"
	} else {
		knee = cfg.KneeFallbackStreams
		if knee <= 0 {
			knee = DefaultServiceCurveKneeFallbackStreams
		}
	}
	slope := agg.slope
	if !agg.kneeEstimated || slope <= 0 {
		slope = cfg.KneeSlopeDefault
		if slope <= 0 {
			slope = DefaultServiceCurveKneeSlope
		}
	}
	legacyInflightOutputTokens := agg.tokens * agg.legacyOutputShare
	outputOnlyInflightOutputTokens := agg.tokens * agg.outputOnlyOutputShare
	inflightOutputTokens, outputShare := legacyInflightOutputTokens, agg.legacyOutputShare
	if cfg.DecodeLoadMode == DecodeLoadOutputOnly {
		inflightOutputTokens, outputShare = outputOnlyInflightOutputTokens, agg.outputOnlyOutputShare
	}
	return ServiceCell{
		BackendID:                      instanceID,
		Class:                          className,
		TTFTMS:                         agg.ttftMS,
		PurePrefillMSPerToken:          agg.prefillMS,
		QueueRateMSPerPressure:         agg.queueRateMSPerPressure,
		QueueModelSamples:              agg.queueModelSamples,
		QueueKneePressure:              agg.queueKneePressure,
		QueueSlopeMSPerPressure:        agg.queueSlopeMSPerPressure,
		QueueHingeValid:                agg.queueHingeValid,
		PureDecodeTPOTMS:               agg.tpotMS,
		BaselinePureDecodeTPOTMS:       agg.baseTPOTMS,
		QueueWaitMS:                    agg.queueWaitMS,
		ActiveDecodeStreams:            agg.streams,
		InflightRequests:               agg.reqs,
		InflightOutputTokens:           inflightOutputTokens,
		DecodeTokensPerSec:             agg.throughput,
		PrefixHitTokens:                agg.prefixHitTokens,
		PrefixHitValid:                 agg.prefixHitValid,
		SignalAt:                       agg.updatedAt,
		Samples:                        agg.samples,
		TPOTSamples:                    agg.tpotSamples,
		Confidence:                     confidenceOf(agg, cfg),
		KneeConcurrency:                knee,
		KneeSource:                     kneeSource,
		AmplificationSlope:             slope,
		Amplification:                  amplificationAt(agg.streams, knee, slope, cfg),
		TTFTp99MS:                      agg.ttftP99MS,
		PureDecodeTPOTp99MS:            agg.tpotP99MS,
		OutputShare:                    outputShare,
		LegacyOutputShare:              agg.legacyOutputShare,
		OutputOnlyOutputShare:          agg.outputOnlyOutputShare,
		legacyInflightOutputTokens:     legacyInflightOutputTokens,
		outputOnlyInflightOutputTokens: outputOnlyInflightOutputTokens,
	}
}

// confidenceOf 依据窗口样本数与口径给出置信度（取值见 §4 冻结枚举）。
func confidenceOf(agg serviceCellAgg, cfg ServiceCurveConfig) string {
	minSamples := cfg.MinSamples
	if minSamples <= 0 {
		minSamples = DefaultServiceCurveMinSamples
	}
	if agg.samples <= 0 || agg.tpotSamples <= 0 {
		// 无样本 ⇒ invalid。**不允许**用 0 顶替，也不允许把"不知道"
		// 当成"很快"（那会把流量灌进一个我们完全不了解的实例）。
		return ConfidenceInvalid
	}
	if agg.samples < minSamples || agg.tpotSamples < minSamples {
		// 样本不足 ⇒ low。规则要求**不做负面推断**：它照常参与比较。
		return ConfidenceLow
	}
	return ConfidenceHigh
}

// amplificationAt 计算"当前流数相对拐点的放大系数"。
//
// 只描述**流量**这一维（流数超出拐点多少）；Token 工作量那一维在
// serviceCurve 里用同一个斜率单独算，两者取较大者而不是相乘——
// 它们描述的是同一件事的两种测量，相乘等于把同一份负载计两次
// （与 decode_queue / queue 同源那条约定的理由相同）。
func amplificationAt(streams, knee, slope float64, cfg ServiceCurveConfig) float64 {
	maxAmp := cfg.MaxAmplification
	if maxAmp < 1 {
		maxAmp = DefaultServiceCurveMaxAmplification
	}
	if knee <= 0 {
		knee = DefaultServiceCurveKneeFallbackStreams
	}
	excess := streams - knee
	if excess <= 0 {
		return 1.0
	}
	amp := 1.0 + slope*excess
	if amp > maxAmp {
		amp = maxAmp
	}
	if amp < 1 {
		amp = 1
	}
	return amp
}

// ---------------------------------------------------------------- 预测

// serviceProjection 是一次双目标预测的全部读数。
//
// 逐字段与 ScoreBreakdown 的字段一一对应：预测、预算、松弛、违约原因、
// 置信度、前缀节省、投影负载。放在一个结构里返回，是为了让"诊断口径"
// 与"决策口径"走**同一个函数**（Explain 与 Pick 共用），
// 否则诊断看到的比例与真正决定选点的比例不是同一个数。
type serviceProjection struct {
	DecodeLoadComparison         *DecodeLoadComparison
	PredictedTTFTMS              float64
	ShadowPredictedQueueWaitMS   float64
	QueuePredictionSource        string
	QueueModelConfidence         string
	QueueModelKneePressure       float64
	QueueModelSlopeMSPerPressure float64
	QueueModelSamples            int
	QueueModelValid              bool
	PredictedTPOTMS              float64
	TTFTBudgetMS                 float64
	TPOTBudgetMS                 float64
	TTFTSlackMS                  float64
	TPOTSlackMS                  float64
	TTFTRatio                    float64
	TPOTRatio                    float64
	MaxRatio                     float64

	ProjectedLoad    float64
	ProjectedTokens  int64
	ProjectedStreams float64

	// TotalInflightTokens 是 M4 的**总在途记账**（prompt 估算 + 预留输出，Token）。
	// 它是"本实例还欠的总工作量"，**不是**排在本请求首字前面的积压。
	// 只用于账本；output_only 模式不把总账本送入解码放大器。
	TotalInflightTokens int64

	// BacklogTokens 是**在途 decode 工作量**（只含输出侧，Token）。
	//
	// 语义修正 2026-09-27：此前它直接取 `effectiveTokensInflight(v)`（总在途
	// 记账量，含 prompt 分量），并被当作"排在本请求首字前面的积压"参与
	// `predicted_ttft`。修正后它只服务"预计解码完成时间"。
	BacklogTokens int64

	// PrefillQueueWaitMS 是**首字前**因实例槽位争用产生的等待（毫秒）。
	PrefillQueueWaitMS float64

	// PredictedDecodeFinishMS 是**预计解码完成时间**（毫秒，自首字起算）。
	//
	// 与 PredictedTTFTMS 严格分开：前者回答"什么时候说完"，后者回答
	// "什么时候开口"。两者此前共用同一个排队项，是本次修正的核心。
	PredictedDecodeFinishMS float64

	Parallelism   float64
	PrefillMS     float64
	QueueWaitMS   float64
	BaseTPOTMS    float64
	Amplification float64
	Knee          float64
	Slope         float64

	CellSamples int
	TPOTSource  string
	TPOTCaliber string
	Returned    bool

	PredictionValid bool
	BudgetValid     bool
	BudgetSource    string
	Confidence      string
	ViolationReason string
}

// projectService 计算把一个请求发给某实例的双目标预测值。
//
// 公式（与 docs/interfaces/routing.md 的「服务曲线」一节逐字对应）：
//
//	amplification  = clamp(max(amp_streams, amp_load), 1, max_amplification)
//	amp_streams    = 1 + slope × max(0, projected_active_streams − knee)
//	amp_load       = 1 + slope × max(0, (projected_decode_load − knee_load) / tokens_per_stream)
//	predicted_tpot = base_pure_tpot × amplification
//
// 两个目标各有**独立**的排队项（语义修正 2026-09-27）：
//
//	predicted_ttft            = prefill_queue_wait + prompt_tokens / prefill_rate + gateway_dispatch_overhead
//	predicted_decode_finish   = (decode_backlog_tokens + expected_output_tokens) × predicted_tpot / parallelism
//
//	prefill_queue_wait        = max(0, projected_active_streams − knee) × predicted_tpot
//	decode_backlog_tokens     = 在途工作量里**属于输出**的部分（ServiceCell.InflightOutputTokens）
//
// 修正前两式共用一个 `backlog_tokens × predicted_tpot / parallelism` 项，而
// `backlog_tokens` 取的是**总在途记账量**（含 prompt 分量）。后果：首字等待被
// 按"排空整条解码队列"的尺度计算，实测预测值比实际高约两个数量级（见
// `p1-on-ttft` 面的 `routecache_sched_prediction_error_ms`：均值 +22 s），
// 双预算判别力被抹平。四个量（总在途 / decode 在途 / 首字排队 / 解码完成）
// 现在各有各的字段，不得再混用。
//
// **为什么排队项用 predicted_tpot 而不是 EWMA TPOT**：排队时间是把积压
// 消化掉所需的时间，而"消化速度"本身就随负载变化——用不受负载影响的
// EWMA 去乘积压量，等于假设"排到一百条时每 Token 还是零负载时的速度"。
// 这正是本次要替换掉的那条线性估计（`expected_output_tokens × EWMA_TPOT`）。
//
// base 与 slope 都优先取**该实例该档**的窗口观测；窗口不可用时回退到
// 实例的信号链（`pickInstantTPOT`）并把置信度降为 low，再不行就是
// ConfidenceInvalid。**任何一条回退路径都不会用 0 顶替**：0 会让一个
// 我们完全不了解的实例看起来"瞬间完成"。
func (s *Scheduler) projectService(
	v registry.InstanceView,
	stats registry.ClusterStats,
	cell ServiceCell,
	cellOK bool,
	promptTokens, expectedOutput, workTokens int,
	parallelismHint float64,
	clusterPrefill float64,
	cfg Config,
) serviceProjection {
	sc := cfg.ServiceCurve
	var out serviceProjection
	if cellOK {
		out.CellSamples = cell.Samples
	}

	// ---- 四个必须分开的量（2026-09-27 语义修正）----
	//
	// 修正前这里只有一行 `floor := effectiveTokensInflight(v)`，并把它**同时**
	// 当作「在途总工作量」与「排在本请求首字前面的积压」。该量的每请求量子是
	// `prompt 估算 + 预留输出`（M4 的 WorkTicket），而 prompt 那一份在整个请求
	// 生命周期内一直被计着 ⇒ 它**不是**首字前的排队量。
	//
	// 实测后果（面 `p1-on-ttft`，`routecache_sched_prediction_error_ms`）：
	// TTFT 预测误差均值 **+22,000 ms**（预测 ≈25 s，实际 ≈0.2 s），
	// 于是 `violation_reason="both_over_budget"` 几乎在每次决策上对**两个**
	// 实例都成立，双预算退化成"取最小比值"，TTFT 预算过滤器完全失去判别力。
	//
	//	① totalInflight   = 在途总工作量      → 只做账本
	//	② decodeBacklog   = 在途输出侧 Token  → 只进"预计解码完成时间"
	//	③ prefillQueue    = 首字前槽位争用等待 → 只进"预计 TTFT"
	//	④ 本请求自己的 prefill / 输出           → 分别进 ③ 与 ②
	totalInflight := float64(s.effectiveTokensInflight(v))
	if totalInflight < 0 {
		totalInflight = 0
	}
	out.TotalInflightTokens = int64(totalInflight)

	// ② 在途 decode 工作量：完成样本校准输出占比，实时网关账本提供
	// 当前总工作量（包含未提交预留），避免使用已过时的窗口积压快照。
	legacyDecodeBacklog, liveLegacyDecodeBacklog, outputOnlyDecodeBacklog := 0.0, 0.0, 0.0
	if cellOK {
		liveWork := finitePositive(float64(s.effectiveTokensInflight(v)))
		legacyDecodeBacklog = math.Round(finitePositive(cell.legacyInflightOutputTokens))
		liveLegacyDecodeBacklog = math.Round(liveWork * finitePositive(cell.LegacyOutputShare))
		outputOnlyDecodeBacklog = math.Round(liveWork * finitePositive(cell.OutputOnlyOutputShare))
	}
	decodeBacklog := legacyDecodeBacklog
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		decodeBacklog = outputOnlyDecodeBacklog
	}
	out.BacklogTokens = int64(decodeBacklog)

	activeDecode := max(v.Signals.ActiveDecode, 0)
	pending := max(s.effectiveInflight(v)-activeDecode, 0)
	if v.Signals.QueueDepthVal && v.Signals.MetricsStaleReason == "" &&
		!v.Signals.MetricsScrapedAt.IsZero() && time.Since(v.Signals.MetricsScrapedAt) <= stalenessFull {
		// Backend queue depth overlaps the gateway's in-flight ledger. Use the
		// larger view; summing them would count the same waiting requests twice.
		pending = max(pending, v.Signals.QueueDepth)
	}
	legacyProjectedStreams := float64(activeDecode) + 1
	outputOnlyProjectedStreams := float64(activeDecode+pending) + 1
	out.ProjectedStreams = legacyProjectedStreams
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		out.ProjectedStreams = outputOnlyProjectedStreams
	}
	if sc.DecodeExposureTraining {
		// The fitted signal is all backend requests present during decode. Keep
		// inference in the same unit and do not mix the prompt/safety reservation.
		out.ProjectedStreams = outputOnlyProjectedStreams
		out.ProjectedLoad = 0
	}
	// legacy/shadow 保留历史在途分摊和含 prompt/safety 的请求工作量。
	// output_only 采用修正后的在途分摊，只加当前预计输出；当前请求尚未
	// 进入历史窗口，不重复计入 workTokens。
	out.ProjectedLoad = finitePositive(legacyDecodeBacklog) + float64(max(workTokens, 0))
	out.ProjectedTokens = int64(decodeBacklog) + int64(expectedOutput)
	comparisonOn := sc.DecodeLoadMode == DecodeLoadShadow || sc.DecodeLoadMode == DecodeLoadOutputOnly
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		out.ProjectedLoad = finitePositive(outputOnlyDecodeBacklog) + float64(max(expectedOutput, 0))
	}

	knee := sc.KneeFallbackStreams
	if knee <= 0 || math.IsNaN(knee) || math.IsInf(knee, 0) {
		knee = DefaultServiceCurveKneeFallbackStreams
	}
	slope := sc.KneeSlopeDefault
	if slope <= 0 || math.IsNaN(slope) || math.IsInf(slope, 0) {
		slope = DefaultServiceCurveKneeSlope
	}

	// ---- 基线纯 TPOT（毫秒/输出 Token）----
	base := 0.0
	source := "none"
	caliber := ""
	if cellOK && cell.BaselinePureDecodeTPOTMS > 0 {
		// 基准速率取自窗口内**拐点以内**的最好观测（见 ServiceCell
		// 的 BaselinePureDecodeTPOTMS 说明）：用窗口均值会把高并发样本
		// 自带的放大再乘一遍，等于把同一份负载计两次。
		base = cell.BaselinePureDecodeTPOTMS
		source = "service_cell"
		caliber = "token" // 窗口里存的永远是纯 decode（Token 口径）
		if cell.KneeConcurrency > 0 && !math.IsNaN(cell.KneeConcurrency) && !math.IsInf(cell.KneeConcurrency, 0) {
			knee = cell.KneeConcurrency
		}
		if cell.AmplificationSlope > 0 && !math.IsNaN(cell.AmplificationSlope) && !math.IsInf(cell.AmplificationSlope, 0) {
			slope = cell.AmplificationSlope
		}
	} else if cellOK && cell.PureDecodeTPOTMS > 0 {
		// 有 TPOT 样本但拐点以内一个都没有（样本全部来自高并发）：
		// 用窗口均值兜底，并由上层按窗口置信度标记。
		base = cell.PureDecodeTPOTMS
		source = "service_cell_mean"
		caliber = "token"
		if cell.KneeConcurrency > 0 && !math.IsNaN(cell.KneeConcurrency) && !math.IsInf(cell.KneeConcurrency, 0) {
			knee = cell.KneeConcurrency
		}
		if cell.AmplificationSlope > 0 && !math.IsNaN(cell.AmplificationSlope) && !math.IsInf(cell.AmplificationSlope, 0) {
			slope = cell.AmplificationSlope
		}
	} else {
		// 窗口还没有样本：回退到**纯 Token 口径**的信号链。这是冷启动的
		// 必经路径，因此必须有明确语义——回退是刻意的，但必须被标成较低置信度。
		//
		// # 回退链为什么只有这三档（不要扩）
		//
		//	ewma     请求路径观测（第 1 步之后即**纯 decode** 口径）
		//	backend  后端自报的区间 TPOT（毫秒/输出 Token）
		//	cluster  集群中位数（毫秒/输出 Token）
		//
		// 三档**全是每输出 Token 口径**，因此 `TPOTCaliber` 恒为 `token`。
		// 刻意**不读**另外两个来源：
		//
		//	InstantTPOTMS       块口径（毫秒/输出**块**），块大小由后端决定、
		//	                    逐档可差 10 倍 ⇒ 跨档不可比
		//	InstantTPOTTokenMS  M4 的第二处折算点 ⇒ 与"唯一 TPOT 源"冲突
		//
		// 混进来会让"这个预测值用的是哪把尺子"无法回答，而预测值要与
		// **按档基线**比大小：拿一把随档位变的尺子去比固定的基线，
		// 得到的违约判定本身就是错的。
		tpot, ok, src := pureTPOTFromSignals(v, stats)
		if ok && tpot > 0 {
			base = tpot
			source = "fallback_" + src
			caliber = "token"
		}
	}
	if base <= 0 {
		// 一个 TPOT 来源都拿不到：预测无效。
		//
		// **不用 0 顶替**（0 = 瞬间完成 = 无限快，会把全部流量吸过去），
		// 也不标成违约：`ViolationReason` 留 `none`（"没有观测到违约"），
		// 而"无法判定"这件事由 `SignalConfidence = invalid` 承载——
		// 冻结枚举 §3 是封闭集合，不能为它新增取值，而 §4 的 invalid
		// 正是为这种情况准备的。
		out.PredictionValid = false
		out.Confidence = ConfidenceInvalid
		out.TPOTSource = source
		out.TPOTCaliber = caliber
		out.Knee, out.Slope = knee, slope
		out.ViolationReason = ViolationNone
		out.MaxRatio = math.Inf(1)
		return out
	}

	// ---- 放大系数：流量维与工作量维取较大者 ----
	legacyTokensPerStream := 0.0
	outputOnlyTokensPerStream := 0.0
	if cellOK && cell.ActiveDecodeStreams > 0 && !math.IsNaN(cell.ActiveDecodeStreams) && !math.IsInf(cell.ActiveDecodeStreams, 0) {
		legacyTokensPerStream = legacyDecodeBacklog / cell.ActiveDecodeStreams
		outputOnlyTokensPerStream = outputOnlyDecodeBacklog / cell.ActiveDecodeStreams
	}
	if legacyTokensPerStream <= 0 {
		// 窗口没有可用的"每条流的输出工作量"：用本次请求自己的预计输出
		// 作为该实例每流工作量的代理。方向偏保守（长请求会看到更大的
		// 工作量放大），符合"宁可高估自己的代价"。
		legacyTokensPerStream = float64(max(expectedOutput, 0))
	}
	if outputOnlyTokensPerStream <= 0 {
		outputOnlyTokensPerStream = float64(max(expectedOutput, 0))
	}
	tokensPerStream := legacyTokensPerStream
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		tokensPerStream = outputOnlyTokensPerStream
	}
	maxAmp := sc.MaxAmplification
	if maxAmp < 1 || math.IsNaN(maxAmp) || math.IsInf(maxAmp, 0) {
		maxAmp = DefaultServiceCurveMaxAmplification
	}
	amp := decodeLoadAmplification(out.ProjectedLoad, out.ProjectedStreams, tokensPerStream, knee, slope, maxAmp)
	if comparisonOn {
		legacyBacklog := legacyDecodeBacklog
		if sc.DecodeLoadMode == DecodeLoadOutputOnly {
			legacyBacklog = liveLegacyDecodeBacklog
		}
		legacyLoad := finitePositive(legacyBacklog) + float64(max(workTokens, 0))
		outputLoad := finitePositive(outputOnlyDecodeBacklog) + float64(max(expectedOutput, 0))
		legacyStreams, outputStreams := legacyProjectedStreams, outputOnlyProjectedStreams
		if sc.DecodeLoadMode == DecodeLoadOutputOnly {
			legacyStreams, outputStreams = outputOnlyProjectedStreams, outputOnlyProjectedStreams
		}
		legacyAmp := decodeLoadAmplification(legacyLoad, legacyStreams, legacyTokensPerStream, knee, slope, maxAmp)
		outputAmp := decodeLoadAmplification(outputLoad, outputStreams, outputOnlyTokensPerStream, knee, slope, maxAmp)
		backlogSource, kneeSource := "unavailable", "config"
		if cellOK {
			backlogSource = "m7_service_cell_output_share_estimate"
		}
		if cellOK && cell.KneeConcurrency > 0 {
			kneeSource = cell.KneeSource
		}
		out.DecodeLoadComparison = &DecodeLoadComparison{
			Mode: sc.DecodeLoadMode, BacklogSource: backlogSource,
			BacklogOutputUnits: decodeBacklog, LegacyBacklogOutputUnits: legacyDecodeBacklog,
			OutputOnlyBacklogOutputUnits: outputOnlyDecodeBacklog,
			PromptUnits:                  promptTokens, ExpectedOutputUnits: expectedOutput,
			SafetyMarginUnits: workTokens - promptTokens - expectedOutput,
			LegacyLoad:        legacyLoad, OutputOnlyLoad: outputLoad,
			LegacyAmplification: legacyAmp, OutputOnlyAmplification: outputAmp,
			LegacyTPOTMS: base * legacyAmp, OutputOnlyTPOTMS: base * outputAmp,
			Knee: knee, KneeSource: kneeSource, Slope: slope, TokensPerStream: tokensPerStream,
			LegacyTokensPerStream: legacyTokensPerStream, OutputOnlyTokensPerStream: outputOnlyTokensPerStream,
		}
	}
	out.Amplification = amp
	out.Knee, out.Slope = knee, slope
	out.BaseTPOTMS = base
	out.TPOTSource = source
	out.TPOTCaliber = caliber
	out.PredictedTPOTMS = base * amp

	// ---- prefill 速率（毫秒/M6 估算输入 Token）----
	prefill := 0.0
	prefillLowConfidence := false
	if p, ok, source := s.pickPrefillPerToken(v, clusterPrefill); ok && p > 0 {
		// M11 feeds this per-instance signal from real stage timings only.
		// Both legacy and observed queue modes therefore share the same Prefill model.
		prefill = p
		observedQueueMode := sc.TTFTQueueMode == "observed" || sc.TTFTQueueMode == "observed_shadow"
		prefillLowConfidence = source != "ewma" || (observedQueueMode && int(v.Signals.PrefillSamples) < sc.MinSamples)
	} else if cellOK && cell.PurePrefillMSPerToken > 0 {
		prefill = cell.PurePrefillMSPerToken
	} else {
		if p, ok, _ := s.pickPrefillPerToken(v, clusterPrefill); ok && p > 0 {
			prefill = p
		}
	}
	if prefill <= 0 {
		// prefill 一项都没有：无法给出可信的 TTFT，但 TPOT 仍然可用。
		// 这里**不填 0**（0 会让长输入请求看起来免费），而是把 TTFT 标记无效。
		out.PrefillMS = 0
		out.PredictedTTFTMS = 0
		out.PredictionValid = true
	} else {
		out.PrefillMS = float64(promptTokens) * prefill
	}

	// ---- 预计排队等待 ----
	parallelism := parallelismHint
	if parallelism <= 0 {
		parallelism = s.decodeCapacity(v, cfg.DecodeCapacity, base)
	}
	if parallelism <= 0 {
		parallelism = DefaultDecodeCapacity
	}
	out.Parallelism = parallelism

	// ---- ③ 预计**首字**前排队等待：只由槽位争用决定 ----
	//
	// 连续批处理下一个新请求拿到首字，等待的是"被排进批次"这一步，
	// 而不是"前面所有在途解码全部做完"。TTFT 槽位投影必须把已开始
	// decode 的流和仍在 gateway/backend pending 的请求都计入；pending 已按
	// gateway ledger 与新鲜 backend queue 的较大值计算，避免重复计数。
	// `out.ProjectedStreams` 仍只按 decode mode 用于解码放大；这里单独使用
	// TTFT 槽位数，避免 legacy 的历史 decode 投影漏掉排队/prefill 请求。
	// legacy 仍按超出 knee 的 TTFT 槽位乘 decode 步长；observed 模式用独立
	// queue wait / pressure 回归系数，来源仅为先前已完成请求的阶段观测。
	//
	ttftProjectedStreams := float64(activeDecode+pending) + 1
	excessStreams := ttftProjectedStreams - knee
	if excessStreams < 0 {
		excessStreams = 0
	}
	observedQueueMode := sc.TTFTQueueMode == "observed" || sc.TTFTQueueMode == "observed_shadow"
	queueModelActive := cellOK && cell.QueueModelSamples >= sc.MinSamples && cell.QueueHingeValid
	queueModelFallback := observedQueueMode && !queueModelActive
	out.QueuePredictionSource = "legacy_knee_tpot"
	if observedQueueMode {
		out.QueueModelConfidence = "low"
		out.QueuePredictionSource = "legacy_knee_tpot_fallback"
		if sc.TTFTQueueMode == "observed_shadow" {
			out.QueuePredictionSource = "legacy_knee_tpot_shadow"
		}
		if queueModelActive {
			out.QueueModelConfidence = "high"
			out.QueuePredictionSource = "observed_hinge"
			if sc.TTFTQueueMode == "observed_shadow" {
				out.QueuePredictionSource = "observed_hinge_shadow"
			}
		}
	}
	out.QueueModelSamples = 0
	if cellOK {
		out.QueueModelSamples = cell.QueueModelSamples
		out.QueueModelKneePressure = cell.QueueKneePressure
		out.QueueModelSlopeMSPerPressure = cell.QueueSlopeMSPerPressure
		out.QueueModelValid = queueModelActive
	}
	legacyQueueWait := excessStreams * out.PredictedTPOTMS
	if queueModelActive {
		shadowQueueWait := cell.QueueSlopeMSPerPressure * math.Max(0, ttftProjectedStreams-cell.QueueKneePressure)
		if sc.TTFTQueueMode == "observed" {
			out.PrefillQueueWaitMS = shadowQueueWait
		} else {
			out.PrefillQueueWaitMS = legacyQueueWait
			if sc.TTFTQueueMode == "observed_shadow" {
				out.ShadowPredictedQueueWaitMS = shadowQueueWait
			}
		}
	} else {
		out.PrefillQueueWaitMS = legacyQueueWait
	}
	out.QueueWaitMS = out.PrefillQueueWaitMS

	// ---- ④ 预计**解码完成**时间（自首字起算）----
	//
	// 在途 decode 工作量 + 本请求自己的预计输出，按并行度摊到每条流的
	// TPOT 上。这是"排队 token × TPOT"真正属于的地方。
	out.PredictedDecodeFinishMS =
		(decodeBacklog + float64(expectedOutput)) * out.PredictedTPOTMS / parallelism

	if out.PrefillMS > 0 {
		out.PredictedTTFTMS = out.PrefillQueueWaitMS + out.PrefillMS + sc.GatewayDispatchOverheadMS
	} else if observedQueueMode {
		// No stage sample and no valid fallback: an unknown prefill must not
		// become zero-cost and attract traffic.
		out.PredictionValid = false
		out.Confidence = ConfidenceInvalid
		out.TPOTSource = source
		out.TPOTCaliber = caliber
		out.MaxRatio = math.Inf(1)
		return out
	}
	out.PredictionValid = true
	out.Confidence = ConfidenceHigh
	switch {
	case !cellOK:
		// 窗口没有样本 ⇒ 预测来自实例信号链的回退。**medium（不是 invalid）**：
		// 我们确实有一个可用的实测值（实例自己的瞬时/EWMA TPOT），
		// 只是它不是"这一档"的。它照常参与比较。
		out.Confidence = ConfidenceMedium
	case cell.Confidence == ConfidenceInvalid:
		// 单元格读到过样本、但有效样本为 0（全部超期）⇒ 信号已陈旧。
		// 冻结枚举 §4 把 stale 归到 invalid。
		out.Confidence = ConfidenceInvalid
	case cell.Confidence == ConfidenceLow:
		out.Confidence = ConfidenceLow
	}
	if queueModelFallback || prefillLowConfidence {
		out.Confidence = ConfidenceLow
	}
	if caliber == "chunk" || caliber == "chunk_derived" {
		// 块口径的瞬时值**不是**每 Token 耗时：它能用，但必须标出来。
		// 降为 medium——比"没有信号"好，比"这一档的实测值"差。
		if out.Confidence == ConfidenceHigh {
			out.Confidence = ConfidenceMedium
		}
	}
	return out
}

// clusterPrefillFallback 已删除：集群 prefill 中位数由 Pick / Explain 在
// 硬过滤之前用 freshMedianPrefill 统一算好并作为参数传入，理由与
// ETA 路径上的处理完全一致——两处各自算一遍必然分叉。

// pureTPOTFromSignals 取该实例**纯 Token 口径**的 TPOT（毫秒/输出 Token）。
//
// 回退顺序（三档全是每输出 Token 口径，因此 `ScoreBreakdown.TPOTCaliber`
// 恒为 `token`）：
//
//	ewma     请求路径观测的 EWMA。**第 1 步之后它就是纯 decode 口径**
//	         （唯一构造点是 M11 的 `DecodeObservation`，流式收尾构造一次后喂入）
//	backend  后端自报的区间 TPOT（`Δsum/Δcount`，同样是每输出 Token）
//	cluster  集群中位数（`freshMedianTPOT` 已覆盖为只统计新鲜样本）
//
// **刻意不读的两处**（它们存在、但服务曲线不该用）：
//
//	`Signals.InstantTPOTMS`       块口径（毫秒/输出块），逐档可差 10 倍
//	`Signals.InstantTPOTTokenMS`  M4 的第二处折算点，与"唯一 TPOT 源"冲突
//
// 两者的共同问题是**不是每输出 Token 的实测值**（一个是块口径、一个是折算值），
// 而服务曲线的输出要与**按档基线**比大小：尺子随档位变，违约判定本身就错了。
//
// 与 `pickInstantTPOT` 的分工：那个函数服务 `estimated_completion` 策略，
// 回退顺序里含块口径（既有语义，不得改）；本函数只服务服务曲线。
// 两处**不共用**是有意的——共用一个"含块口径回退"的取值器，就会把块口径
// 重新引回需要与按档基线比较的那条路径上。
//
// 若 m7-control 的 `SetPureTPOTSource`（只读投影）落地并希望统一取值来源，
// 只需替换本函数的第一个分支——它是**唯一**的读取点。
func pureTPOTFromSignals(v registry.InstanceView, stats registry.ClusterStats) (float64, bool, string) {
	sig := v.Signals
	if sig.EWMATPOTSamples > 0 && sig.EWMATPOTMS > 0 {
		if sig.LastDecodeSampleAt.IsZero() || time.Since(sig.LastDecodeSampleAt) <= stalenessFull {
			return sig.EWMATPOTMS, true, "ewma"
		}
	}
	if sig.BackendTPOTMSVal && sig.BackendTPOTMS > 0 {
		return sig.BackendTPOTMS, true, "backend"
	}
	if stats.MedianTPOTMS > 0 {
		return stats.MedianTPOTMS, true, "cluster"
	}
	return 0, false, "none"
}

// ---------------------------------------------------------------- 预算与打分

// costNoBudget 是 service_curve 策略下"**没有任何一维预算可比**"时的排序键。
//
// # 为什么必须存在、且必须有限
//
// 候选行的 `cost` 就是本策略的排序键（`ScoreBreakdown.Cost = MaxSlackRatio`），
// 而它在"按档基线还没预热完 + 候选也拿不到预测值"的**每一个新进程的第一次
// 请求**上都会落到"两个预算都是 0"这一格。修前那一格写的是
// `math.MaxFloat64 / 4`（`+Inf` 的替身），于是第一次请求必然把一个 ~4.5e307
// 的数写进 `cost` 遥测——一个既不可比又不像错的数，会被任何基于 cost 的
// 对比与报告当成真实读数。
//
// # 为什么取 1.0
//
// 比值量纲下 1.0 是"预测恰好等于预算"的分界点，是这一维上语义最中性的**有限**
// 值；而更重要的是：这一格里**全部候选都取同一个值**（`ttftBudget`/`tpotBudget`
// 是每次 `applyBudgets` 对整个候选集算一次），因此第 ③ 步 `max(比值) 最小者`
// 必然平局，选点由第 ④ 步的稳定次序决出——**与修前逐位一致**（修前它们也全是
// 同一个哨兵值）。换句话说：换成有限值只影响遥测，不影响决策。
//
// "这次没有预算"由 `BudgetSource = none`（投影成 `budget_source="unavailable"`）
// 与 `SignalConfidence = invalid` **显式**承载。
const costNoBudget = 1.0

// applyBudgets 把按档预算与松弛量填进候选明细。
//
// 预算缺失时（Source 为 none）用**候选自身预测值的中位数**作为参考量，
// 并把来源记成 candidates。理由：`ratio` 的形态必须保持可比（否则同一次
// 决策里一部分候选有比值、一部分没有），但参考量已经不是达标线，
// 因此 `BudgetSource` 会被标成 candidates 且在报告中单列——这正是
// "样本不足必须显式标出来"的落点。
//
// **预算不可用不等于"没有违约"**：违约原因按冻结枚举 §3 留 `none`
// （"没有观测到违约"），而"无法判定"这件事由 `SignalConfidence`
// （invalid / low）与 `BudgetSource` 承载。§3 是封闭枚举，不得为它新增取值。
func (s *Scheduler) applyBudgets(scored []ScoreBreakdown, base baselineReading, cfg ServiceCurveConfig) {
	ttftBudget := 0.0
	if base.TTFTValid {
		ttftBudget = cfg.TTFTBudgetRatio * base.TTFTP99MS
	}
	tpotBudget := 0.0
	if base.TPOTValid {
		tpotBudget = cfg.TPOTBudgetRatio * base.TPOTP99MS
	}

	source := base.Source
	if ttftBudget <= 0 || tpotBudget <= 0 {
		// 候选参考量：只用**算得出预测值**的候选，算不出的不参与
		// （与 freshMedian* 只统计新鲜样本同一条理由）。
		ttfts := make([]float64, 0, len(scored))
		tpots := make([]float64, 0, len(scored))
		for _, b := range scored {
			if b.PredictedTTFTMS > 0 {
				ttfts = append(ttfts, b.PredictedTTFTMS)
			}
			if b.PredictedTPOTMS > 0 {
				tpots = append(tpots, b.PredictedTPOTMS)
			}
		}
		if ttftBudget <= 0 && len(ttfts) > 0 {
			ttftBudget = cfg.TTFTBudgetRatio * medianOf(ttfts)
		}
		if tpotBudget <= 0 && len(tpots) > 0 {
			tpotBudget = cfg.TPOTBudgetRatio * medianOf(tpots)
		}
		if ttftBudget > 0 || tpotBudget > 0 {
			source = BudgetSourceCandidates
		} else {
			source = BudgetSourceNone
		}
	}

	for i := range scored {
		b := &scored[i]
		b.BudgetSource = source
		b.TTFTBudgetMS = ttftBudget
		b.TPOTBudgetMS = tpotBudget
		b.TTFTSlackMS = ttftBudget - b.PredictedTTFTMS
		b.TPOTSlackMS = tpotBudget - b.PredictedTPOTMS

		ttftOK := ttftBudget > 0 && b.PredictedTTFTMS > 0 && b.PredictedTTFTMS <= ttftBudget
		tpotOK := tpotBudget > 0 && b.PredictedTPOTMS > 0 && b.PredictedTPOTMS <= tpotBudget
		switch {
		case b.SignalConfidence == ConfidenceInvalid:
			// 预测不可用 ⇒ 无法判定违约。留给 none，靠 SignalConfidence
			// 与 BudgetSource 说明"这次没法比较"。
			b.ViolationReason = ViolationNone
		case ttftBudget <= 0 || tpotBudget <= 0:
			b.ViolationReason = ViolationNone
		case !ttftOK && !tpotOK:
			b.ViolationReason = ViolationBothOver
		case !ttftOK:
			b.ViolationReason = ViolationTTFTOver
		case !tpotOK:
			b.ViolationReason = ViolationTPOTOver
		default:
			b.ViolationReason = ViolationNone
		}

		ttftRatio := math.Inf(1)
		if ttftBudget > 0 && b.PredictedTTFTMS > 0 {
			ttftRatio = b.PredictedTTFTMS / ttftBudget
		}
		tpotRatio := math.Inf(1)
		if tpotBudget > 0 && b.PredictedTPOTMS > 0 {
			tpotRatio = b.PredictedTPOTMS / tpotBudget
		}
		// max(比值)：两个目标里更差的那个说了算。用 max 而不是加权和，
		// 是因为"一项目标达标、另一项严重超标"与"两项都略超"对用户是
		// 完全不同的事，加权和会把后者排在前面。
		b.MaxSlackRatio = math.Max(ttftRatio, tpotRatio)
		if math.IsInf(b.MaxSlackRatio, 1) {
			// **没有任何一维可比** ⇒ 不做除法、也不把无界代价写进遥测。
			//
			// 修前这里写的是 `math.MaxFloat64 / 4`（`+Inf` 的替身），后果是在
			// service_curve 模式下**每个进程的第一次请求必然**把一个 ~4.5e307
			// 的荒谬数写进候选行的 `cost`（实测：全新进程第 1 次请求
			// `cost=44942328371557892703631855932926089199517641881461249149729369200789315195007134690147389658191719542885114738378595616058580331722366045692116886675884379246512477644137820519061372522597332236018967127113783485576145809225805737041452139833030837068699456551036180792184544295229824970312601006546031214592.0000`，
			// 而同一次请求的 `ttft_budget_ms` / `tpot_budget_ms` 都是 0 —— 按档
			// 基线还没预热完）。选点本身不受影响（全部候选同为该哨兵 ⇒ 第 ③ 步
			// 平局 ⇒ 由第 ④ 步的稳定次序决出），但它**污染任何基于 cost 的遥测与
			// 对比**，而那正是本轮报告与压测结论要读的数。
			//
			// 取 `costNoBudget`：**有限、有界、且这一格里所有候选同值** ⇒
			// 选点结果与修前**逐位一致**，只是不再吐出一个荒谬数。
			// "这次没有预算"这件事由 `BudgetSource`（`none` ⇒ 投影成
			// `budget_source="unavailable"`）与 `SignalConfidence=invalid`
			// **显式**承载，而不是靠一个巨大的数暗示。
			b.MaxSlackRatio = costNoBudget
		}
		// 排序键与主路径共用 `Cost`：比值量纲。
		b.Cost = b.MaxSlackRatio
		b.CostUnit = "ratio"
	}
}

// serviceCurveChoose 按用户给定的四级顺序在候选里取舍。
//
// 顺序（**严格按此顺序，不得颠倒**）：
//
//	①   硬过滤已经在 Pick 的第一阶段完成（本函数只看到活下来的候选）；
//	①.5 **TTFT 预算硬过滤**：shadow/off 用原预测，enforce 用 conservative TTFT；
//	     只保留「生效首字估计 ≤ 预算」的候选；
//	     若一个都没有则退化为全部候选（绝不返回空集 ⇒ 不会因此 503）；
//	②   在 ①.5 的幸存者里，优先同时满足双预算者；
//	③   否则在这些幸存者里取 max(比值) 最小者；
//	④   平局（比值落在 tie_epsilon 内）再比：
//	     prefix saving 降序 → 预计排队等待升序 → DRR 赤字降序 → 派发份额升序
//	   → 实例 ID 升序（保证可复现）；
//	   ⚠️ 这里的 "prefix saving" 是**门控后**的 `TieSavingTokens()`，
//	   不是未门控的 `PrefixSavingTokens` 字段（缺陷 A4 的修复点）。
//	⑤   前缀亲和只是**软奖励**：它只出现在 ④ 里，永远不可能把一个违约的
//	   候选提到一个达标的候选之前——①.5 与 ② 已经把池子分开了。
//
// ①.5 的由来（2026-09-27，阶段 1 实测）：只有 ② 的双预算偏好时，快实例
// 常因 TPOT 一维超预算而使 ② 选不出人，决策退到 ③ 的弱相对判据，
// 于是 TTFT 预算不再参与决策，慢实例继续接活、池化 P99 被钉在慢副本平台期。
// 把 TTFT 提为硬门之后，慢实例只有在**没有任何**候选满足 TTFT 预算时才会被选。
//
// 返回被选中的候选与命中的策略名。
func (s *Scheduler) serviceCurveChoose(scored []ScoreBreakdown, cfg Config, dispatched *fairShareChooseInput) (ScoreBreakdown, string) {
	if len(scored) == 0 {
		return ScoreBreakdown{}, strategyLowestServiceCurve
	}

	// ①.5 TTFT 预算**硬过滤**。
	//
	// 只保留「生效首字估计未超预算」的候选。shadow/off 用 predicted TTFT，
	// enforce 用 conservative TTFT。若一个都没有（全部超预算，或全部
	// 预测不可用），则退化为全部候选——**绝不返回空集**：空集会变成 503，
	// 而"过载时拒绝"不是允许的收益来源。
	//
	// 为什么必须排在 ② 之前：② 要求**双**预算同时满足。当快实例只差 TPOT
	// 一维时（实测 `p1-on-ttft-fixed` 面：mock-a 有 616 次 `tpot_over_budget`），
	// ② 一个候选都选不出来，于是退到 ③ 的弱相对判据——
	// **TTFT 预算这一维就完全不再参与决策**，慢实例只要"相对没更差"就能继续接活。
	// 硬过滤把 TTFT 变成参与决策的门，而不是被 TPOT 一维掩盖的软偏好。
	ttftCompliant := make([]ScoreBreakdown, 0, len(scored))
	for _, b := range scored {
		ttftMS := serviceCurveTTFTForSelection(b, cfg.PredictionGuard)
		if b.SignalConfidence == ConfidenceInvalid {
			continue
		}
		if b.TTFTBudgetMS > 0 && ttftMS > 0 && ttftMS <= b.TTFTBudgetMS {
			ttftCompliant = append(ttftCompliant, b)
		}
	}
	survivors := scored
	if len(ttftCompliant) > 0 {
		survivors = ttftCompliant
	}

	// ② 在**通过 TTFT 硬过滤的**候选里，优先同时满足双预算者。
	// `SignalConfidence == invalid` 的候选**不进入这个集合**：
	// 无法证明它达标，就不能说它达标。
	compliant := make([]ScoreBreakdown, 0, len(survivors))
	for _, b := range survivors {
		ttftMS := serviceCurveTTFTForSelection(b, cfg.PredictionGuard)
		if b.SignalConfidence == ConfidenceInvalid {
			continue
		}
		if b.TTFTBudgetMS > 0 && b.TPOTBudgetMS > 0 &&
			ttftMS > 0 && b.PredictedTPOTMS > 0 &&
			ttftMS <= b.TTFTBudgetMS && b.PredictedTPOTMS <= b.TPOTBudgetMS {
			compliant = append(compliant, b)
		}
	}
	pool := compliant
	if len(pool) == 0 {
		// ③ 都不满足：仍在**通过 TTFT 硬过滤**的候选里取 max(比值) 最小者。
		pool = survivors
	}

	best := pool[0]
	for _, b := range pool[1:] {
		if b.MaxSlackRatio < best.MaxSlackRatio {
			best = b
		}
	}

	epsilon := cfg.ServiceCurve.TieEpsilon
	if epsilon <= 0 {
		epsilon = cfg.TieEpsilon
	}
	if epsilon <= 0 {
		epsilon = DefaultServiceCurveTieEpsilon
	}
	// tie 判据是**比值差**（无量纲）：成本分模式下同一个 epsilon 是绝对差，
	// 而比值的绝对差本来就等于相对差，因此这里不需要再乘 best。
	ties := make([]ScoreBreakdown, 0, len(pool))
	for _, b := range pool {
		if b.MaxSlackRatio-best.MaxSlackRatio <= epsilon {
			ties = append(ties, b)
		}
	}
	if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
		if chosen, ok := s.pickCapacityWeightedPredictionGuardTie(ties, cfg.PredictionGuard.UncertaintyMS); ok {
			return chosen, "prediction_guard_capacity_share"
		}
	}
	if len(ties) <= 1 {
		return best, strategyLowestServiceCurve
	}

	// ④ 稳定次序。**前缀亲和（prefix saving）排在第一位，但只在 tie 内生效**。
	//
	// ⚠️ 排序键必须取**门控后**的值：`TieSavingTokens()` 由 `AffinityNorm`
	// 现算，而 `AffinityNorm` 是四层缩放的乘积（`AffinityGate` ×
	// `affinity_override` 系数 × 热点前缀份额 × 前缀收益闸）。
	//
	// 历史缺陷（A4，本次修复）：这里读的是 `PrefixSavingTokens` 字段，
	// 它由**未门控**的 `AffinityRaw` 折算 ⇒ 四层门控只作用于加权贡献，
	// 不作用于 tie 次序。症状是 `affinity_override.break_ratio`（"打破同前缀
	// 堆积"）在本模式下对选点顺序**完全没有影响**——而本模式正是被评测的那个模式。
	//
	// 唯一的例外是显式回退开关 `TieSavingUsesRawAffinity`：它存在只为
	// "逐位恢复改动前的排序"，默认关闭。
	//
	// ⚠️ 回退分支**当场用 `AffinityRaw` 现算**，而不是读 `PrefixSavingTokens`
	// 字段：那个字段现在填的已经是门控值（缺陷 A4 的两处赋值点已改），
	// 若这里仍读字段，回退开关会静默失效（"配置了却看不出差别"）。
	// 未门控变体因此**只在这个显式分支里存在**，排序方拿不到它。
	rawTieSaving := cfg.ServiceCurve.TieSavingUsesRawAffinity
	tieSavingOf := func(b ScoreBreakdown) int64 {
		if rawTieSaving {
			if !(b.AffinityRaw > 0) || b.PromptTokens <= 0 {
				return 0
			}
			return int64(math.Round(b.AffinityRaw * float64(b.PromptTokens)))
		}
		return b.TieSavingTokens()
	}
	sort.SliceStable(ties, func(i, j int) bool {
		a, b := ties[i], ties[j]
		sa, sb := tieSavingOf(a), tieSavingOf(b)
		if sa != sb {
			return sa > sb
		}
		if a.PredictedQueueWaitMS != b.PredictedQueueWaitMS {
			return a.PredictedQueueWaitMS < b.PredictedQueueWaitMS
		}
		if dispatched != nil {
			da, oka := dispatched.deficitOf(a.InstanceID)
			db, okb := dispatched.deficitOf(b.InstanceID)
			if oka && okb && da != db {
				return da > db
			}
		}
		if a.DispatchShare != b.DispatchShare {
			return a.DispatchShare < b.DispatchShare
		}
		return a.InstanceID < b.InstanceID
	})
	return ties[0], strategyServiceCurveTie
}

func serviceCurveTTFTForSelection(b ScoreBreakdown, guard PredictionGuardConfig) float64 {
	if guard.Enabled && guard.Mode == PredictionGuardEnforce && b.ConservativeTTFTMS > 0 {
		return b.ConservativeTTFTMS
	}
	return b.PredictedTTFTMS
}

// fairShareChooseInput 是 serviceCurveChoose 需要的 DRR 赤字读数。
//
// 单独包一层而不是直接依赖 map：没有启用 DRR 时它是 nil，
// 而 tie 顺序里的 DRR 一项必须**整体跳过**（否则"没开 DRR"会变成
// "所有候选赤字都是 0、比较恒等"，看起来一样但语义不同）。
type fairShareChooseInput struct {
	deficits map[string]float64
}

func (f *fairShareChooseInput) deficitOf(instanceID string) (float64, bool) {
	if f == nil || f.deficits == nil {
		return 0, false
	}
	v, ok := f.deficits[instanceID]
	return v, ok
}

// fairShareInputFor 读取各候选在当前档位上的 DRR 赤字，供 tie 次序使用。
//
// 未启用 DRR 时返回 nil（而不是"每台赤字都是 0"）：tie 次序里的 DRR 一项
// 必须**整体跳过**，否则"没开 DRR"会变成"所有候选在这一项上相等"——
// 表面上结果一样，但一旦将来 DRR 的默认值变化，两处的行为就会分叉。
func (s *Scheduler) fairShareInputFor(ids []string, class OutputClass, enabled bool) *fairShareChooseInput {
	if !enabled || len(ids) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &fairShareChooseInput{deficits: make(map[string]float64, len(ids))}
	for _, id := range ids {
		if b, ok := s.fairShare[drrKey(id, class)]; ok {
			out.deficits[id] = b.deficit
		}
	}
	return out
}
