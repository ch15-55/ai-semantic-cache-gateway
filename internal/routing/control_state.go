// 模块边界声明
// 职责 控制状态、迟滞规则与观测快照。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"time"
)

// ---------------------------------------------------------------- 状态

// controlState 是一个实例的动态并发 + 尾保护状态。
type controlState struct {
	queueAdaptive *adaptiveQueueState
	// slots 是控制器当前允许的并发槽位。
	slots int64
	// initialized 表示 slots 已经被写入过初值。
	initialized bool

	// lastAdjustAt 是上一次调整的时刻（冷却用）。
	lastAdjustAt time.Time

	// worsenStreak / stableStreak 是连续恶化 / 连续稳定的窗口计数。
	//
	// 计数而不是"看当前一个窗口"：单次观测的抖动很常见，连续多次才是
	// 趋势。这与过载门 `TPOTWorsenWindows` 的判据同源。
	worsenStreak int
	stableStreak int

	// guard 是尾保护状态机。
	inGuard    bool
	guardSince time.Time
	// guardReason 记录**进入保护的原因**（规范 §五 明确要求）。
	guardReason string
	// guardEntries / guardExits 是累计进入 / 退出次数，供判断是否在抖动。
	guardEntries int64
	guardExits   int64

	// decreases / increases 是累计调整次数，供诊断收敛速度。
	decreases int64
	increases int64

	// ---- 放大守卫状态 ----
	//
	// 与尾保护**分开记录**（不复用 inGuard / guardReason）：两者的触发条件、
	// 处置与"谁来解释"都不同，合成一个布尔量之后
	// "这一轮到底是因为尾延迟恶化还是因为进了放大区被收的槽位"
	// 就无法从任何一处读出来——而那正是规范要求的归因。
	inAmpGuard   bool
	ampSince     time.Time
	ampReason    string
	ampEntries   int64
	ampExits     int64
	ampDecreases int64
	ampIncreases int64

	// lastTail 是最近一次读到的尾延迟（毫秒），供诊断。
	lastTail float64
	// lastBaseline 是最近一次使用的基线（毫秒）。
	lastBaseline float64
	// lastBaselineAge 是最近一次读数所用基线样本的年龄（B15 §5 必露四元组之一）。
	lastBaselineAge time.Duration

	// smoothedTail 是尾延迟代理信号的 EWMA 平滑值；tailInitialized 标记
	// 首样本是否已写入（首样本直接作初值，不参与平滑）。
	smoothedTail    float64
	tailInitialized bool

	// ---- 可退出性所需的附加状态（2026-09-27 修订）----

	// lastTransition 是最近一次状态迁移的**原因**。
	//
	// 规范 §五 要求"记录进入、退出与触发原因"。只记 `guardReason` 只能回答
	// "为什么进来"，回答不了"它是怎么出去的"——而吸收态的排查恰恰只需要
	// 后半句：没有它，19 次有界退出与"一次都没退出"在诊断面上长得一样。
	lastTransition   string
	lastTransitionAt time.Time

	// samples / floorSamples 是累计判定次数与其中槽位处于下界的次数。
	//
	// 它们把"slots 被长期钉在 1"从一句描述变成**可断言的占比**
	// （`FloorShare = floorSamples / samples`）。没有这个占比时，
	// "保护态把槽位压死了"只能靠人工翻时序图才能发现。
	samples      int64
	floorSamples int64

	// guardMinRatio 是**本次保护期内**观测到的最小比值；guardStall 是
	// "连续多少个有效窗口没有刷新该下界"。
	//
	// 两者一起构成恢复条件的**可达性判据**：若下界始终高于恢复阈值，
	// 继续等待不可能产生恢复所需的正面证据，保护态必须退出——否则它就是
	// 吸收态（历史缺陷的准确描述）。
	guardMinRatio float64
	guardStall    int
	// guardCrossUnit 记录本次保护期内是否出现过跨口径读数（分子与分母
	// 口径不同）。它是"恢复条件可能不可达"的先验标记，与上面的实测下界
	// 一起进入诊断面。
	guardCrossUnit bool

	// guardLastSample 是上一次推进连续窗口计数时读到的样本数。
	//
	// **它修的是"连续 N 个窗口恶化"被同一次观测重复计数**：原实现在每次
	// 判定上都让 `worsenStreak++`，而两次判定之间窗口可能一个样本都没新增
	// （实例停在那份旧窗口上），于是"连续 3 个窗口"实际是"同一份数据被读了
	// 3 次"。样本数没有新增时不再推进计数。
	guardLastSample int
	// lastReadingAt 是上一次拿到**有效读数**的时刻，用于诊断读数的新鲜度。
	lastReadingAt time.Time
}

// tailReading 是一次尾延迟读数。
type tailReading struct {
	// TailMS 是近窗口的**稳健尾延迟代理**（毫秒）。
	//
	// **为什么不是窗口最大值**（第一版的实际做法，由映射复核抓出）：
	//
	//	① 最大值对单个离群点**零抵抗**。`RecentTPOTMS` 的单位是毫秒/输出块，
	//	   而块大小 `step = len(runes)/completionTokens + 1` 逐档相差可达
	//	   10 倍 ⇒ 窗口里只要混进**一条 xlong 请求**，最大值就会被它主导。
	//	   于是尾保护会被"最近跑过一条超长请求"触发，而不是被"后端变慢了"
	//	   触发——这正好是它最不该有的行为。
	//	② 最大值没有平滑。窗口长度默认只有 8，单次抖动直接就是判定输入，
	//	   与"不能因短时噪声频繁震荡"那条禁令冲突。
	//
	// 改法是两句：**稳健上界 + EWMA 平滑**。
	//
	//	raw      = 窗口的 0.75 分位（去极值的上界：N=8 时取排序后第 6~7 位
	//	           之间插值，单条离群点抬不动它，而"整窗抬升"一定抬得动）
	//	TailMS   = EWMA(raw)，首样本直接作初值
	//
	// 0.75 这个分位是**为 N=8 选的**：N=8 时它的插值位置在 5.25，落在
	// 排序后的第 6 位之前，因此"7 个正常 + 1 个离群"取到的是正常值；
	// 而 p90 的位置在 6.3，已经落进离群点，等于没改。
	// 窗口长度由 `routing.progress.tpot_window` 给出，改变它会影响这个
	// 分位的稳健性——这一点在接口文档里写明。
	TailMS float64
	// RawTailMS 是未经 EWMA 平滑的窗口稳健上界，供诊断对照。
	RawTailMS float64
	// BaselineMS 是本次判定使用的基线（毫秒）。
	BaselineMS float64
	// BaselineSource 说明基线来自哪里：`explicit`（配置）/ `ewma`（实例自己的稳定值）。
	BaselineSource string
	// BaselineAge 是基线样本的年龄。
	//
	// **为什么必须有**：`ewma` 基线是**实例自己上一次 decode 结束时**的观测。
	// 一个长时间没有收到请求的实例，它的 EWMA 会停在最后一次观测上，而那次
	// 观测可能来自很久以前（甚至来自它变慢之前）。拿这样一份基线去比一份
	// 新鲜的尾延迟，比值必然偏高，于是控制器会**持续降级一个其实没被观测到
	// 变慢的实例**。年龄是区分"它真的慢了"与"我们只是很久没看它了"的唯一依据。
	BaselineAge time.Duration
	// BaselineStale 为 true 表示基线已陈旧到**不得用来判定恶化**。
	// 陈旧时计数器不推进、槽位不下调；退出路径不受影响（保守方向只作用于收紧）。
	BaselineStale bool
	// Samples 是支撑本次读数的**有效样本数**。
	//
	// "有效"的定义是：有限、严格为正。NaN / ±Inf / ≤0 的观测一律剔除——
	// 它们既不是"很快"也不是"很慢"，而是"没有观测"。把它们留在窗口里会让
	// `ratio` 变成 NaN，而 `NaN > threshold` 恒为 false ⇒ 会被当成**稳定**，
	// 从而在没有任何有效信号的情况下驱动"加性升"。
	Samples int
	// Unit 说明 TailMS 的口径：`token`（毫秒/输出 Token）/ `block`（毫秒/输出块）。
	//
	// 两者**不可通约**：块大小由后端决定（本机 Mock 的
	// `step = len(runes)/completionTokens + 1` 逐档相差可达 10 倍）。
	Unit string
	// CrossUnit 为 true 表示分子（TailMS）与分母（BaselineMS）**口径不同**。
	//
	// 它不是一个"提示"，而是可达性判据的输入：跨口径的比值存在一个由块大小
	// 决定的**下界**，配置的 recovery_ratio 完全可能低于该下界 ⇒ 恢复条件
	// 在该口径下**不可达**（见 `RecoveryRatioReachable` 与保护态的停滞退出）。
	CrossUnit bool
	// Sufficient 为 false 表示样本数不足以支撑"降级"判定。
	Sufficient bool
	// Valid 为 false 表示算不出尾延迟或基线。
	Valid bool
}

// 尾延迟读数的口径标签。
const (
	// tailUnitToken 是毫秒/输出 **Token**：与配置里 `baseline_tail_*`
	// （取自 OFF 面 P99 的 TPOT）**同口径**，比值有物理意义。
	tailUnitToken = "token"
	// tailUnitBlock 是毫秒/输出 **块**：与 Token 口径的基线**不同口径**。
	tailUnitBlock = "block"
)

// controlMinTokenTailSamples 是 **Token 口径（§1 纯样本）** 判定所需的最少
// 有效样本数。
//
// 为什么是 2 而不是 1：
//
//	① 0.75 分位在 1 个样本上**退化成样本本身**，"稳健上界"这句话不再成立；
//	② §1 的纯样本有可能是**折算值**（`InstantTPOTTokenDerived`，
//	   拿不到流末 usage 时按配置系数近似）。用一次折算值去下调一个后端的
//	   并发，是把推断当确证——与规范"不得把推断写成确证"直接冲突。
//
// 为什么上限只到 2：更大的门槛会让"样本稀疏但方向明确"的后端永远不被收紧
// （例如只有偶尔几条长请求的实例）。样本不足时本层**不降级**（保守方向），
// 因此漏判的代价是"晚一点收紧"，而不是"收紧错了"。
const controlMinTokenTailSamples = 2

// controlMinBlockTailSamples 是 **块口径（滚动窗口）** 判定所需的最少
// **有效**样本数。
//
// "有效"的定义见 `validTailSamples`：有限、严格为正。原实现只判
// `raw <= 0`，于是**整窗 NaN** 会被判成"每一窗都不恶化"= 一直稳定，
// 从而在没有任何有效观测的情况下驱动"加性升"——把未知当成良好。
//
// ⚠️ 阈值取 1 而不是 2 是**刻意的向后兼容**：块口径窗口是既有信号，
// 它的语义（"窗口非空即参与判定"）已经被既有单测与历史实验面固化。
// 提高它会让那些面在新二进制上静默改变行为。真正需要"至少 2 个样本"的
// 是新增的 §1 纯样本路径（见上）。
const controlMinBlockTailSamples = 1

// minTailSamplesFor 按口径返回本次判定所需的最少有效样本数。
func minTailSamplesFor(unit string) int {
	if unit == tailUnitToken {
		return controlMinTokenTailSamples
	}
	return controlMinBlockTailSamples
}

// validTailSamples 剔除窗口里的**非观测值**（NaN / ±Inf / ≤0）。
//
// 存在理由见 tailReading.Samples：把它们留在窗口里会让比值变成 NaN，
// 而 NaN 的每一次比较都是 false ⇒ 一个"全是 NaN 的窗口"会被判成
// "一直很稳定"，从而驱动加性升。这与本仓库反复强调的"未知 ≠ 0"同源：
// 未知也不等于"稳定"。
func validTailSamples(window []float64) []float64 {
	if len(window) == 0 {
		return nil
	}
	out := make([]float64, 0, len(window))
	for _, x := range window {
		if math.IsNaN(x) || math.IsInf(x, 0) || x <= 0 {
			continue
		}
		out = append(out, x)
	}
	return out
}

// guardStallWindows 是"恢复条件已被证明不可达"所需的连续停滞窗口数。
//
// 语义：保护态内比值**不再创新低**（`guardMinRatio` 连续 N 个有效窗口没有
// 被刷新）且该下界仍高于恢复阈值 ⇒ 继续等待**不可能**产生恢复所需的正面
// 证据。此时必须退出，否则保护态是一个吸收态（历史缺陷正是它）。
//
// 取 3 与 `worsen_windows` 的默认值同量级：进入需要 3 个窗口的证据，
// 退出所依据的"停滞"同样不应由单个窗口下结论。
const guardStallWindows = 3

// guardRecoveryFloorMargin 是判据里"下界必须严格低于阈值"的余量。
//
// 严格小于（而不是"小于等于"）是刻意的：比值恰好等于下界时，下一次观测
// 只要有任何正噪声就会回到阈值之上，退出会与进入以每个决策为周期翻转。
const guardRecoveryFloorMargin = 0.02

// RecoveryRatioReachable 判断在给定"该口径下可达的比值下界"时，
// 配置的恢复阈值是否**可达**。
//
// 为什么必须把这件事写成一个可判定的函数而不是一句"应该能恢复"：
// 本仓库曾经的实际缺陷就是恢复阈值低于该口径的比值下界 ⇒ 保护态成为
// **吸收态**。判据是纯算术的：
//
//	ratioFloor = floorMS / baselineMS
//	可达  ⇔  ratioFloor + margin < recoveryRatio
//
// 本机 Mock 的两个下界（块口径分子 ÷ Token 口径基线，见
// `guardMaxHoldMultiplier` 的注释）：mock-a 8/11.172 = 0.71608、
// mock-b 14/18.250 = 0.76712，**都大于默认 recovery_ratio 0.70** ⇒
// 在该口径下不可达。接上单位修正信号 `InstantTPOTTokenMS` 之后分子地板
// 变成 `8 × kmed ≈ 5.83ms`，比值下界落到 0.52 左右 ⇒ 可达。
func RecoveryRatioReachable(tg TailGuardConfig, floorMS, baselineMS float64) bool {
	if baselineMS <= 0 || floorMS <= 0 {
		return false
	}
	r := tg.RecoveryRatio
	if r <= 0 {
		r = DefaultTailGuardRecoveryRatio
	}
	return floorMS/baselineMS+guardRecoveryFloorMargin < r
}

// effectiveRecoveryRatio 返回本次生效的恢复阈值（配置缺省时用默认值）。
func effectiveRecoveryRatio(tg TailGuardConfig) float64 {
	if tg.RecoveryRatio > 0 {
		return tg.RecoveryRatio
	}
	return DefaultTailGuardRecoveryRatio
}

// floorShareOf 返回"槽位处于下界的样本占比"。
//
// 它是"保护态不得把槽位长期钉在 1"这条要求的**可断言判据**：
// 历史缺陷下这个占比接近 1（一面绝大多数样本停在 1），修订后必须有上界。
// 样本为 0 时返回 0（"还没有样本"不等于"没在下界"）。
func floorShareOf(st *controlState) float64 {
	if st == nil || st.samples <= 0 {
		return 0
	}
	return float64(st.floorSamples) / float64(st.samples)
}

// guardReleaseSlots 是保护态退出时槽位抬到的**保守起点**。
//
// 只抬 1.5 倍而不是直接跳回保护前的高位：直接跳回会让积压立刻重建，
// 形成"保护↔恶化"的周期性翻转。后续由 AIMD 逐步放开。
func guardReleaseSlots(slots int64) int64 {
	if slots < 1 {
		slots = 1
	}
	return int64(math.Ceil(float64(slots) * 1.5))
}

// guardStateOf 返回冻结枚举 §5 的 `guard_state`。
//
// 两者同时为真时取 `tail_guard`：尾保护是更强的收容量（压到在途水平），
// 而放大守卫只压到拐点。诊断面上报"更紧的那一层"才不会低估当前的收容程度。
func guardStateOf(st *controlState) string {
	switch {
	case st == nil:
		return GuardStateNormal
	case st.inGuard:
		return GuardStateTail
	case st.inAmpGuard:
		return GuardStateAmp
	default:
		return GuardStateNormal
	}
}

// setTransition 记录一次迁移的原因与时刻。
func (st *controlState) setTransition(reason string, now time.Time) {
	if st == nil {
		return
	}
	st.lastTransition = reason
	st.lastTransitionAt = now
}

// ---------------------------------------------------------------- 诊断

// ControlSnapshot 返回各实例的动态并发与尾保护状态，供诊断与测试观察。
//
// 暴露它的理由与 OverloadSnapshot / TokenBucketSnapshot 相同：控制器是
// **带记忆的反馈回路**，一旦控制律算错（冷却失效、计数不推进），症状是
// "槽位在某两个值之间来回跳"或"槽位锁死不动"——把它读出来，
// 这类问题就从"看不见"变成"一眼可见"。
func (s *Scheduler) ControlSnapshot() map[string]ControlStateView {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]ControlStateView, len(s.control))
	for id, st := range s.control {
		out[id] = ControlStateView{
			Slots:        st.slots,
			InGuard:      st.inGuard,
			GuardReason:  st.guardReason,
			GuardEntries: st.guardEntries,
			GuardExits:   st.guardExits,
			Decreases:    st.decreases,
			Increases:    st.increases,
			WorsenStreak: st.worsenStreak,
			StableStreak: st.stableStreak,
			LastTailMS:   st.lastTail,
			LastBaseMS:   st.lastBaseline,

			InAmpGuard:   st.inAmpGuard,
			AmpReason:    st.ampReason,
			AmpEntries:   st.ampEntries,
			AmpExits:     st.ampExits,
			AmpDecreases: st.ampDecreases,
			AmpIncreases: st.ampIncreases,
			AmpKnee:      s.cfg.AmplificationGuard.KneeInflight,

			// ---- B15 §5 必露四元组 ----
			GuardState:       guardStateOf(st),
			TransitionReason: st.lastTransition,
			SampleCount:      int(st.samples),
			BaselineAgeMS:    float64(st.lastBaselineAge.Milliseconds()),

			// ---- 可断言判据与可达性 ----
			FloorSamples:        st.floorSamples,
			FloorShare:          floorShareOf(st),
			WorsenSamples:       st.guardLastSample,
			RatioFloor:          st.guardMinRatio,
			GuardStall:          st.guardStall,
			GuardCrossUnit:      st.guardCrossUnit,
			EffectiveRecovery:   effectiveRecoveryRatio(s.cfg.TailGuard),
			LastReadingSampleAt: st.lastReadingAt,
		}
		if q := st.queueAdaptive; q != nil {
			view := out[id]
			view.AdaptiveMode = "queue_feedback"
			view.AdaptiveObservedRPS = q.rate
			view.AdaptiveProbe = q.probing
			view.AdaptiveSampleCount = q.windowSamples
			out[id] = view
		}
	}
	return out
}

// ControlStateView 是 ControlSnapshot 的只读视图。
//
// 单独定义一个导出结构体而不是直接把内部结构暴露出去：内部结构带
// `lastAdjustAt time.Time` 这类只服务于控制律的字段，把它们一起暴露
// 会让接口表面比实际契约大，而调用方一旦依赖上就再也收不回来。
//
// **全部字段必须保持可比较**（标量或可比较结构）：`TestControlReadOnlyPathDoesNotAdvance`
// 用 `==` 断言只读路径不改变状态，加一个切片或 map 会让该断言无法编译。
type ControlStateView struct {
	AdaptiveMode        string
	AdaptiveObservedRPS float64
	AdaptiveProbe       bool
	AdaptiveSampleCount int64
	Slots               int64
	InGuard             bool
	GuardReason         string
	GuardEntries        int64
	GuardExits          int64
	Decreases           int64
	Increases           int64
	WorsenStreak        int
	StableStreak        int
	LastTailMS          float64
	LastBaseMS          float64

	// ---- 放大守卫 ----

	// ---- guard 四元组（共享接口冻结表 §5）----
	//
	// **所有权分工（不要混）**：这四个字段的**类型与字段名由 m7-signals 落地**
	// （ScoreBreakdown 的新字段归它），**值由 m7-control 填**。
	// 两侧都依赖同一份定义时，改定义找 m7-signals、填值找 m7-control。
	//
	//	GuardState       ∈ normal / tail_guard / amp_guard（枚举标签，
	//	                   与 InGuard / InAmpGuard 的关系是"归一化后的单值"）
	//	TransitionReason 最近一次迁移的原因（§5 的 transition_reason 枚举）
	//	SampleCount      本次判定可用的**观测窗口样本数**（guard 口径）
	//	BaselineAgeMS    尾延迟基线的年龄（毫秒）——基线的"新鲜度"直接决定
	//	                 保护态的判定可信度，单看 baseline 的数值看不出来
	//
	// ⚠️ `SampleCount` 是 **guard 的样本数**，与服务曲线单元格的
	// `ScoreBreakdown.ServiceCellSamples` **不是同一个量**，不要合并。
	GuardState       string
	TransitionReason string
	SampleCount      int
	BaselineAgeMS    float64
	InAmpGuard       bool
	AmpReason        string
	AmpEntries       int64
	AmpExits         int64
	AmpDecreases     int64
	AmpIncreases     int64
	AmpKnee          int64

	// ---- "slots==1 占比"的可断言判据（纯新增）----

	// FloorSamples 是槽位处于下界的累计样本数。
	FloorSamples int64
	// FloorShare 是槽位处于下界的样本占比（`FloorSamples / SampleCount`）。
	//
	// 历史缺陷下它接近 1（保护态把槽位永久钉在下界）；修订后必须有上界，
	// 由 `TestSlotsFloorShareStaysBounded` 在一个构造序列上断言。
	FloorShare float64
	// WorsenSamples 是上一次推进连续窗口计数时读到的样本数，用于验证
	// "同一份观测不被重复计入连续窗口"。
	WorsenSamples int
	// RatioFloor 是本次保护期内观测到的最小比值（0 表示尚未进入过保护）。
	RatioFloor float64
	// GuardStall 是"比值下界连续多少个有效窗口未刷新"。
	GuardStall int
	// GuardCrossUnit 表示本次保护期内出现过跨口径读数
	// （分子块口径 / 分母 Token 口径），即恢复条件可能不可达。
	GuardCrossUnit bool
	// EffectiveRecovery 是本次生效的恢复阈值。
	EffectiveRecovery float64
	// LastReadingSampleAt 是最近一次拿到有效读数的时刻。
	LastReadingSampleAt time.Time
}

// GuardState 返回冻结枚举 §5 的守卫状态（供 /debug/instances 直接使用）。
func (v ControlStateView) GuardStateName() string {
	if v.GuardState == "" {
		return GuardStateNormal
	}
	return v.GuardState
}

// TransitionReasonName 返回最近一次迁移原因（空值折算成 none）。
func (v ControlStateView) TransitionReasonName() string {
	if v.TransitionReason == "" {
		return ControlTransitionNone
	}
	return v.TransitionReason
}
