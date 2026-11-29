// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责 动态并发和尾延迟控制配置与默认值。
//       "一个实例能吃多少并发"从固定配置变成按它自己的尾延迟反馈收敛的量。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 槽位上下界、冷却、放大/收缩步长、保护阈值一律来自 Config（M0）。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// ---------------------------------------------------------------- 配置

// AdaptiveConcurrencyConfig 是每后端动态并发控制（AIMD）的配置。
//
// **问题**：一个固定的 `max_concurrency_per_instance` 无法表达"这个实例现在
// 能吃多少"。同一个实例在别的实例都空闲时能承受的并发，与它自己已经排了
// 四十条时能承受的并发，差一个数量级。而 Mock 的 `tpotForCurrentLoad()`
// 明确写着"`inflight ≤ 6` 精确返回 tpot，`> 6` 开始按 0.08/条放大"
// —— **放大从第 7 条就开始，而固定上限是 32，中间 25 个槽位完全无管控**。
//
// **做法**：每个实例一个 AIMD 控制器，只用一个反馈信号（它自己的尾 TPOT）：
//
//	尾延迟恶化（连续 N 个窗口超过基线 × GuardRatio） → **乘性降** 1~2 个槽
//	尾延迟稳定且等待队列为空                        → **加性升** IncreaseStep 个槽
//
// 乘性降 + 加性升（AIMD）而不是对称调整：恶化的代价是不对称的
// （排队一旦形成要靠进度回调慢慢消化），因此降要快、升要慢。
//
// **冷却（CooldownMS）是必需的**：没有它，一个在阈值附近抖动的实例会在
// "降→稳态→升→再降"之间以每个决策为周期震荡，表现为槽位数剧烈跳动而
// 平均并发看不出问题。冷却期内一律不调整。
//
// `Enabled` **默认 false**：关闭时槽位恒等于配置预算，行为与引入本项之前一致。
type AdaptiveConcurrencyConfig struct {
	// Enabled 是总开关。
	Enabled bool `yaml:"enabled"`

	// MinSlots / MaxSlots 是槽位上下界。0 表示未配置，由默认值接管。
	MinSlots int64 `yaml:"min_slots"`
	MaxSlots int64 `yaml:"max_slots"`

	// InitialSlots 是首次见到该实例时的槽位数。0 表示取 MinSlots。
	InitialSlots int64 `yaml:"initial_slots"`

	// DecreaseFactor 是乘性降的系数（0~1）。默认 0.5。
	DecreaseFactor float64 `yaml:"decrease_factor"`

	// IncreaseStep 是加性升的步长（槽）。默认 1。
	IncreaseStep int64 `yaml:"increase_step"`

	// CooldownMS 是两次调整之间的最小间隔（毫秒）。默认 5000。
	CooldownMS int `yaml:"cooldown_ms"`

	// WorsenWindows 是"连续多少个观测窗口恶化"才触发一次降。默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// BaselineTailMS 是尾延迟**代理信号**的基线（毫秒）。
	//
	// **键名说的是 tail 而不是 p99，因为被比较的信号不是 P99**：它是
	// 窗口的高分位稳健上界经 EWMA 平滑后的值（见 tailReading.TailMS），
	// 单位是**毫秒/输出块**。这一点必须与键名对齐——第一版把键名写成
	// `baseline_p99_ms` 而实际比较的是窗口最大值，名字与语义不一致，
	// 复核时被正确地判为缺陷。
	//
	// **建议取值仍来自 OFF 面的 P99**（规范要求基线不自我引用），因为
	// 尾保护要回答的问题就是"我们现在是不是比交付基线更糟"。但请注意
	// 两边的**单位口径不同**（代理信号是块口径、基线是 Token 口径），
	// 因此它是一个**相对判据**；只有在单位修正（把上报的增量从输出块
	// 换成真实 Token）落地之后，它才具备绝对可比性。这一点在接口文档
	// 里与 M6 一并写明。
	//
	// 0 表示未配置：用该实例自己的 `EWMATPOTMS`（请求结束时观测的稳定值）
	// 作基线，即**自相对**判据。
	BaselineTailMS float64 `yaml:"baseline_tail_ms"`

	// BaselineTailByInstance 是**按实例**的基线（实例 ID → 毫秒），
	// 优先级高于 `BaselineTailMS`。
	//
	// 为什么必须有它：两个后端的规格本来就不同（本机 Mock 的 OFF 面实测
	// 是 mock-a P99 = 11.172 ms、mock-b P99 = 18.250 ms，差 63%）。
	// 用一个全局基线会得出荒谬的结论——按 mock-b 的基线看，mock-a 永远
	// "没恶化"（它的尾延迟远低于 18.25）；按 mock-a 的基线看，mock-b
	// 永远"在恶化"（它的尾延迟天然高于 11.17），于是控制器会把慢节点
	// 无理由地压死。
	//
	// **规范要求基线来自 OFF 面实测**，因此这一项的正确取值方式是：
	// 把 OFF 面 `stats-report.md` 的 `<backend>/p99_linear` 逐后端填进来。
	BaselineTailByInstance map[string]float64 `yaml:"baseline_tail_by_instance"`

	// TailAlpha 是尾延迟代理信号的 EWMA 系数（0~1）。默认 0.3。
	//
	// 为什么必须平滑：窗口长度默认只有 8，不做平滑时单次抖动直接成为
	// 判定输入，与"不能因短时噪声频繁震荡"那条禁令冲突。取 0.3（比
	// `ewma_alpha` 的 0.2 略快）是因为尾保护的响应要略快于普通的负载平滑
	// ——它要赶在积压形成之前进入静默期。
	TailAlpha float64 `yaml:"tail_alpha"`

	// TargetUtilization 是期望的后端利用率（0~1），默认 0.80。
	//
	// 它**不参与控制律**，只用于诊断与报告：控制器实际优化的是尾延迟，
	// 利用率是它的结果。把它配出来是为了让"这一轮利用率落在 75~85% 之间吗"
	// 这个问题可以在启动日志与诊断接口上直接回答，而不用事后从指标反算。
	TargetUtilization float64 `yaml:"target_utilization"`
}

// 守卫名与迁移事件的标签取值（`routecache_guard_transitions_total`）。
//
// 定义在 M7 而不是 M2：守卫叫什么是本模块的概念，M2 只做字符串透传——
// 与 `GateQueue` / `DimensionDecodeStreams` 同一处理。
const (
	// GuardKindTail 是尾延迟保护。
	GuardKindTail = "tail_guard"
	// GuardKindAmplification 是放大守卫。
	GuardKindAmplification = "amplification_guard"

	// GuardEventEnter 是进入守卫态。
	GuardEventEnter = "enter"
	// GuardEventExit 是退出守卫态。
	GuardEventExit = "exit"
	// GuardEventDecrease 是因守卫而收紧槽位。
	GuardEventDecrease = "decrease"
	// GuardEventIncrease 是守卫退出后放开槽位。
	GuardEventIncrease = "increase"
)

// 状态迁移原因与守卫状态（**枚举值逐字取自 B15 共享接口冻结 §5**，
// owner: m7-control）。
//
// **为什么必须是稳定的机器可读字符串**：它们进诊断接口与（M2 侧登记的）
// `routecache_guard_state` / `routecache_guard_transition_total` 标签，报告与
// 答辩要直接引用"这一面里 N 次退出分别走的是哪条路径"。中文散文串没法被统计。
//
// 与 `guard_state` 组合之后每一条迁移都可唯一归因。例如"保护态把槽位压下来"
// 与"AIMD 把槽位压下来"都记 `decrease`，但前者的 `guard_state` 是 `tail_guard`、
// 后者是 `normal` —— 两个字段合起来才完整，这正是把它们分开暴露的理由。
const (
	// ControlTransitionNone 表示尚未发生任何迁移（新实例的初值）。
	ControlTransitionNone = "none"

	// ---- 进入 ----

	// ControlTransitionEnterWorsenStreak 是尾保护进入：连续恶化窗口数达标
	// **且**比值越过 trigger_ratio。
	ControlTransitionEnterWorsenStreak = "enter_worsen_streak"
	// ControlTransitionEnterRatio 是放大守卫进入：在途已越拐点且比值越过触发线。
	// 它与尾保护**共用同一个比值判据**，因此单独记一个取值，避免
	// "这一轮到底是谁先进去的"在两处日志里指向同一个字符串。
	ControlTransitionEnterRatio = "enter_ratio"

	// ---- 退出 ----

	// ControlTransitionExitRecovered 是"比值回到恢复阈值以下"退出（正面证据）。
	ControlTransitionExitRecovered = "exit_recovered"
	// ControlTransitionExitBoundedHold 是**有界保持**退出。它覆盖两条互不依赖的
	// 子路径，二者都不需要比值恢复这个正面证据：
	//
	//	① 停滞判定：保护期内比值下界始终高于恢复阈值，且连续
	//	   `guardStallWindows` 个有效窗口没有再创新低 ⇒ 继续等待**不可能**
	//	   产生恢复证据（这是"恢复条件不可达"的证明，不是猜测）；
	//	② 绝对上界：`guardMaxHold = hold_ms × 6` 到期（必然发生的兜底）。
	//
	// 两者合并成一个取值而不新增枚举：冻结枚举里没有第三个"退出"取值，
	// 而归因由 `RatioFloor` / `RecoveryReachable` / `guardStall` 三个
	// **非枚举**诊断字段补足（它们不进标签，因此不受基数约束）。
	ControlTransitionExitBoundedHold = "exit_bounded_hold"
	// ControlTransitionExitSignalRecovered 是"负载信号本身说没有东西可保护"
	// 时的退出：零负载 / 队列为空（在途与等待同时为 0）。
	//
	// 它**不受 `hold_ms` 约束**：`hold_ms` 的防抖动语义以"有积压可排空"为前提，
	// 而没有负载时该前提不成立，保护态只剩代价（槽位被钉在 MinSlots，
	// 下一个突发只能接一条）。
	ControlTransitionExitSignalRecovered = "exit_signal_recovered"

	// ---- 槽位调整 ----

	// ControlTransitionDecrease 是槽位被下调（AIMD 乘性降 / 保护态压到在途水平）。
	ControlTransitionDecrease = "decrease"
	// ControlTransitionIncrease 是槽位被上调（AIMD 加性升 / 守卫退出后的保守抬升）。
	ControlTransitionIncrease = "increase"

	// ---- 保持（本次判定未调整，原因可归因）----

	// ControlTransitionHoldCooldown 是冷却期内不调整。
	ControlTransitionHoldCooldown = "hold_cooldown"
	// ControlTransitionHoldHysteresis 是迟滞：既没恶化到该降，也没稳定到该升。
	ControlTransitionHoldHysteresis = "hold_hysteresis"
	// ControlTransitionHoldNoSample 是样本不足：不降槽位、不做负面推断。
	ControlTransitionHoldNoSample = "hold_no_sample"
	// ControlTransitionHoldStaleBaseline 是基线陈旧：不得据此持续降级。
	ControlTransitionHoldStaleBaseline = "hold_stale_baseline"
)

// 守卫状态（B15 §5 冻结枚举）。
const (
	// GuardStateNormal 表示该实例既不在尾保护也不在放大守卫里。
	GuardStateNormal = "normal"
	// GuardStateTail 表示处于尾保护态。
	GuardStateTail = "tail_guard"
	// GuardStateAmp 表示处于放大守卫态。
	GuardStateAmp = "amp_guard"
)

// AmplificationKnee 返回放大守卫的拐点（在途请求数）。
//
// 暴露它的理由：M2 的 `instance_inflight_above_knee_ratio` 必须与守卫
// **用同一个拐点**——两处各有一个数字时，"守卫在 6 触发、占比按 8 算"
// 这类矛盾无法从任何一处解释。守卫未启用时它仍返回默认值（6），
// 因为拐点是后端的物理属性，与守卫开不开无关。
func (s *Scheduler) AmplificationKnee() int64 {
	if s == nil {
		return DefaultAmplificationKneeInflight
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	knee := s.cfg.AmplificationGuard.KneeInflight
	if knee <= 0 {
		return DefaultAmplificationKneeInflight
	}
	return knee
}

// AmplificationGuardConfig 是**放大守卫**的配置。
//
// 它与尾保护（TailGuardConfig）互补，不替代：
//
//	尾保护    看"尾延迟有没有相对基线恶化"          —— 结果信号
//	放大守卫  看"我们现在是不是已经站在放大区里"    —— 状态信号
//
// **为什么必须两个都有**：本机 Mock 的 `tpotForCurrentLoad()` 在
// `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大（封顶 4×）。
// 于是"并发越过拐点"和"尾延迟上升"是**同一件事的两种表述**，而尾保护
// 只看到了后者：它无法区分以下两种完全不同的情形——
//
//	① 后端真的变慢了（并发没变，尾延迟涨了）    → 该换实例
//	② 并发被我们推过了拐点（放大是必然的）      → 该降放行速率
//
// 两者的处置完全不同，只看尾延迟会把它们混成一类。放大守卫补上"是不是
// 在放大区里"这一维：只有**两个条件同时成立**（在途 > 拐点 且 尾延迟
// 连续多窗口高于基线 × trigger_ratio）才收紧，因此它不会被一条
// 正常的短请求流误触发。
//
// 触发后的动作是**降放行速率**：把该实例生效的解码流槽位压到
// `KneeInflight`（放大区下边界）。**已有请求一个都不丢弃**——
// 本仓库没有任何 in-flight 驱逐能力，这一条是天然满足的，因此
// 守卫的实现里也不得新增驱逐（规范 §五 的"保留已有请求"）。
//
// `Enabled` **默认 false**：关闭时本层一次都不参与判定，槽位与
// 引入它之前逐位一致。
type AmplificationGuardConfig struct {
	// Enabled 是总开关。
	Enabled bool `yaml:"enabled"`

	// KneeInflight 是后端的放大拐点（在途请求数）。0 = 用默认 6。
	//
	// 6 来自本机 Mock 的实测（`inflight ≤ 6` 不放大）。接真机时按后端
	// 自己的批处理拐点重设。**同一个值还被 M2 的
	// `instance_inflight_above_knee_ratio` 使用**（一个键两处消费是刻意的：
	// 两处各有一个数字会让报告里的占比无法解释守卫为什么触发）。
	KneeInflight int64 `yaml:"knee_inflight"`

	// TriggerRatio 是进入守卫的倍数阈值（相对基线）。默认 0.85
	// （与尾保护同值：两者看的是同一个信号）。
	TriggerRatio float64 `yaml:"trigger_ratio"`

	// RecoveryRatio 是退出守卫的倍数阈值。默认 0.70，必须严格小于进入阈值。
	RecoveryRatio float64 `yaml:"recovery_ratio"`

	// WorsenWindows 是进入守卫所需的连续恶化窗口数。默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// HoldMS 是守卫态的最短保持时间（毫秒）。默认 10000。
	HoldMS int `yaml:"hold_ms"`
}

// TailGuardConfig 是尾延迟保护（tail guard）的配置。
// 它与 AIMD 控制器共用同一个反馈信号，但**作用不同**：
//
//	AIMD        连续地微调槽位数（-1~-2 / +1）
//	tail guard  在严重恶化时进入一个**带最短保持时间**的保护态：
//	            把槽位压到当前在途水平（**不再放行新请求**），
//	            但**一个已有请求都不丢弃**；恢复后逐步开放
//
// 为什么需要独立的一层：AIMD 的乘性降在"刚降完又被下一个决策升回去"时
// 会被抵消，而严重恶化需要的是一个**持续一段时间的静默期**让后端把积压
// 排空。规范 §五 明确要求"保留已有请求，不立即丢弃"与"记录进入、退出与
// 触发原因"，因此本层必须有自己的状态、最短保持时间与事件记录。
//
// `Enabled` **默认 false**。
type TailGuardConfig struct {
	// Enabled 是总开关。
	Enabled bool `yaml:"enabled"`

	// TriggerRatio 是进入保护的倍数阈值（相对基线）。默认 0.85。
	//
	// 规范原文：`p99_tpot_recent > baseline_p99 × 0.85`。取小于 1 的系数
	// 意味着"还没到基线就已经要保护了"——因为基线本身是**已达标的那条线**，
	// 贴着它继续跑就没有余量吸收下一波突发。
	TriggerRatio float64 `yaml:"trigger_ratio"`

	// RecoveryRatio 是退出保护的倍数阈值（相对基线）。默认 0.70。
	//
	// 必须明显小于 TriggerRatio（迟滞）：单阈值会让实例在"保护↔开放"
	// 之间反复翻转，而每一次翻转都要重新排空一次积压——比一直保护更糟。
	RecoveryRatio float64 `yaml:"recovery_ratio"`

	// WorsenWindows 是进入保护所需的连续恶化窗口数。默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// HoldMS 是保护态的最短保持时间（毫秒）。默认 10000。
	//
	// 没有它时，一次瞬时抖动会在下一个窗口就退出保护，"静默排空"来不及发生。
	HoldMS int `yaml:"hold_ms"`
}

// 动态并发与尾保护的默认参数。
const (
	// DefaultAdaptiveMinSlots 是槽位下界。
	//
	// 取 1：低到 0 会让实例被永久排除（一条请求都不放行），而"完全关闭一个
	// 后端"应当是准入门预算或熔断的职责，不是控制器的输出。
	DefaultAdaptiveMinSlots = int64(1)
	// DefaultAdaptiveMaxSlots 是槽位上界。
	//
	// 取 64，与 `max_concurrency_per_instance` 的默认值同量级：控制器是
	// 在"部署声明的容量"之内调节，不应把上限抬到部署没声明过的高度。
	DefaultAdaptiveMaxSlots = int64(64)
	// DefaultAdaptiveDecreaseFactor 是乘性降系数（降一半）。
	DefaultAdaptiveDecreaseFactor = 0.5
	// DefaultAdaptiveIncreaseStep 是加性升步长（每次 +1 槽）。
	DefaultAdaptiveIncreaseStep = int64(1)
	// DefaultAdaptiveCooldownMS 是调整冷却。
	//
	// 取 5000：与指标采集周期（`collector.metrics_interval_ms`）同量级。
	// 比它更短会让控制器对着同一批陈旧信号反复调整。
	DefaultAdaptiveCooldownMS = 5000
	// DefaultAdaptiveWorsenWindows 是触发降所需的连续恶化窗口数。
	DefaultAdaptiveWorsenWindows = 3
	// DefaultAdaptiveTargetUtilization 是期望利用率（仅诊断）。
	DefaultAdaptiveTargetUtilization = 0.80
	// DefaultAdaptiveTailAlpha 是尾延迟代理信号的 EWMA 系数。
	//
	// 取 0.3（略快于 `routing.ewma_alpha` 的 0.2）：尾保护要赶在积压形成
	// 之前进入静默期，响应应略快于普通的负载平滑。
	DefaultAdaptiveTailAlpha = 0.3

	// DefaultTailGuardTriggerRatio 是进入保护的倍数阈值。
	DefaultTailGuardTriggerRatio = 0.85
	// DefaultTailGuardRecoveryRatio 是退出保护的倍数阈值。
	DefaultTailGuardRecoveryRatio = 0.70
	// DefaultTailGuardWorsenWindows 是进入保护所需的连续恶化窗口数。
	DefaultTailGuardWorsenWindows = 3
	// DefaultTailGuardHoldMS 是保护态最短保持时间。
	DefaultTailGuardHoldMS = 10000

	// DefaultAmplificationKneeInflight 是放大守卫的拐点默认值。
	//
	// 取 6，来自本机 Mock 的 `tpotForCurrentLoad()` 实测：`inflight ≤ 6`
	// 时精确返回 tpot、从 7 起按 `0.08/条` 放大。它是**本仓库唯一一个
	// 描述"后端放大区下边界"的数**，训练/推理侧接真机时应按后端重设。
	DefaultAmplificationKneeInflight = int64(6)
	// DefaultAmplificationTriggerRatio 是进入守卫的倍数阈值。
	DefaultAmplificationTriggerRatio = 0.85
	// DefaultAmplificationRecoveryRatio 是退出守卫的倍数阈值。
	DefaultAmplificationRecoveryRatio = 0.70
	// DefaultAmplificationWorsenWindows 是进入守卫所需的连续恶化窗口数。
	DefaultAmplificationWorsenWindows = 3
	// DefaultAmplificationHoldMS 是守卫态最短保持时间。
	DefaultAmplificationHoldMS = 10000
)

// DefaultAmplificationGuardConfig 返回放大守卫的默认参数（**Enabled 为 false**）。
func DefaultAmplificationGuardConfig() AmplificationGuardConfig {
	return AmplificationGuardConfig{
		Enabled:       false,
		KneeInflight:  DefaultAmplificationKneeInflight,
		TriggerRatio:  DefaultAmplificationTriggerRatio,
		RecoveryRatio: DefaultAmplificationRecoveryRatio,
		WorsenWindows: DefaultAmplificationWorsenWindows,
		HoldMS:        DefaultAmplificationHoldMS,
	}
}

// normalizeAmplificationGuardConfig 逐字段兜底。
func normalizeAmplificationGuardConfig(g AmplificationGuardConfig) AmplificationGuardConfig {
	d := DefaultAmplificationGuardConfig()
	if g.KneeInflight <= 0 {
		g.KneeInflight = d.KneeInflight
	}
	if g.TriggerRatio <= 0 {
		g.TriggerRatio = d.TriggerRatio
	}
	// 退出阈值必须严格小于进入阈值（与尾保护、KV 迟滞、过载门同一条要求）。
	if g.RecoveryRatio <= 0 || g.RecoveryRatio >= g.TriggerRatio {
		g.RecoveryRatio = d.RecoveryRatio
		if g.RecoveryRatio >= g.TriggerRatio {
			g.RecoveryRatio = g.TriggerRatio / 2
		}
	}
	if g.WorsenWindows <= 0 {
		g.WorsenWindows = d.WorsenWindows
	}
	if g.HoldMS < 0 {
		g.HoldMS = d.HoldMS
	}
	return g
}

// AmplificationGuardDescription 返回一句话描述放大守卫的生效形态。
func (g AmplificationGuardConfig) AmplificationGuardDescription() string {
	if !g.Enabled {
		return "off"
	}
	return fmt.Sprintf("on(knee=%d, trigger=%.2f×baseline, recovery=%.2f×baseline, worsen_windows=%d, hold=%dms)",
		g.KneeInflight, g.TriggerRatio, g.RecoveryRatio, g.WorsenWindows, g.HoldMS)
}

// DefaultAdaptiveConcurrencyConfig 返回 AIMD 的默认参数（**Enabled 为 false**）。
func DefaultAdaptiveConcurrencyConfig() AdaptiveConcurrencyConfig {
	return AdaptiveConcurrencyConfig{
		Enabled:           false,
		MinSlots:          DefaultAdaptiveMinSlots,
		MaxSlots:          DefaultAdaptiveMaxSlots,
		InitialSlots:      0,
		DecreaseFactor:    DefaultAdaptiveDecreaseFactor,
		IncreaseStep:      DefaultAdaptiveIncreaseStep,
		CooldownMS:        DefaultAdaptiveCooldownMS,
		WorsenWindows:     DefaultAdaptiveWorsenWindows,
		BaselineTailMS:    0,
		TargetUtilization: DefaultAdaptiveTargetUtilization,
		TailAlpha:         DefaultAdaptiveTailAlpha,
	}
}

// guardMaxHoldMultiplier 是保护态的**有界最长保持**相对 `hold_ms` 的倍数。
//
// 为什么必须有：`hold_ms` 只是**最短**保持时间（防抖动），而退出保护原先只有
// 「尾延迟恢复到 recovery_ratio 以下」这一个正面证据。当 recovery_ratio **低于
// 本实现上报的 ratio 的可达下界**时，该证据拿不到，保护态成为**吸收态**：
// 生效槽位被永久钉在地板上（`MinSlots`），`capacity:decode_streams` 的生效上限
// 随之变成每实例 1 条，请求被准入门挡下并最终 503。
//
// ⚠️ **ratio 是"两个不同单位的口径之比"，不是物理比值**：分子是**每输出块**
// 的尾延迟（`registry\workload.go` 的 `deltaTokens` 实为输出块计数，
// `api\server.go` 的 `progressChunks++` 同源），分母是**每输出 Token** 的基线
// （取自 OFF 面 P99 的 TPOT）。所以下面这两个数只能说明"**在当前信号口径下**不可达"，
// 不能写成"物理上不可能"——仓库里已经有单位修正信号 `InstantTPOTTokenMS`
// （`registry.go` / 带专门单测），接上它之后分子地板变成 `8 × kmed ≈ 5.83ms`，
// 比值下界落到 0.52 左右，恢复路径就自动可达、吸收态自动消失。
//
// 本机 Mock 的两个下界（该口径下：无放大每块耗时 ÷ 基线）：
//
//	mock-a  8 / 11.172  = 0.71608  > 默认 recovery_ratio 0.70
//	mock-b  14 / 18.250 = 0.76712  > 默认 recovery_ratio 0.70
//
// ⇒ 两者都不可达；实测（一面上 927 行可算比值的样本）`≤0.70` 命中 **0** 行，min = 0.7496。
// ⚠️ **基线值的出处**：`11.172 / 18.250` 来自 **b9-B-dc16 面**（配置里逐字写死），
// **不是**该面自己的 OFF 面；用后者（11.385 / 18.781）算，mock-a 的余量只有 0.26 个百分点。
//
// ⚠️ **有界退出有两个前提**（都不由本函数保证）：① 尾信号 `reading.Valid` 为真 ——
// `controlObserve` 在信号无效时会提前返回，根本走不到退出分支；②
// `max_decode_streams > MinSlots`，否则退出发生但槽位不动（被 `clampSlots` 钳回地板）。
//
// 倍数取 6 的依据（**推断，非实测最优**）：本测试台上最长的一条请求是 mock-b 的
// xlong（base 260ms + 1024×14ms ≈ 14.6s），需要有足够时间在退出前把积压排空一轮；
// 而 6×10s = 60s 相对 660s 的计量窗口仍是小量，不会让保护态形同虚设。
// 改它只影响「多久强制放开一次」，不影响安全性。
// ⚠️ 该常量**硬编码、无配置键**（刻意的：不新增键就不必触碰 M0），属**时间尺度**
// 参数 —— 接真机时必须按最长单请求与计量窗口重新论证。
const guardMaxHoldMultiplier = 6

// guardMaxHold 返回保护态的最长保持时间（**必然为正且有界**）。
//
// `hold_ms` 配成 0 时不能让它退化成 0：`normalizeTailGuardConfig` 只把**负数**
// 回落到默认值，0 会原样保留，而 `heldLongEnough` 在 0 下恒为真 ⇒ 保护态会立刻
// 退出、防抖动失效。这里对 0 一并回落到默认值，保证上界始终有界且为正。
func guardMaxHold(tg TailGuardConfig) time.Duration {
	hold := tg.HoldMS
	if hold <= 0 {
		hold = DefaultTailGuardHoldMS
	}
	return time.Duration(hold) * guardMaxHoldMultiplier * time.Millisecond
}

// DefaultTailGuardConfig 返回尾保护的默认参数（**Enabled 为 false**）。
func DefaultTailGuardConfig() TailGuardConfig {
	return TailGuardConfig{
		Enabled:       false,
		TriggerRatio:  DefaultTailGuardTriggerRatio,
		RecoveryRatio: DefaultTailGuardRecoveryRatio,
		WorsenWindows: DefaultTailGuardWorsenWindows,
		HoldMS:        DefaultTailGuardHoldMS,
	}
}

// normalizeAdaptiveConfig 逐字段兜底（0 表示"配置里没写"）。
func normalizeAdaptiveConfig(a AdaptiveConcurrencyConfig) AdaptiveConcurrencyConfig {
	d := DefaultAdaptiveConcurrencyConfig()
	if a.MinSlots <= 0 {
		a.MinSlots = d.MinSlots
	}
	if a.MaxSlots <= 0 {
		a.MaxSlots = d.MaxSlots
	}
	if a.MaxSlots < a.MinSlots {
		// 上下界配反会让控制器无解（每一轮都同时违反两个约束），
		// 收敛到"上界 = 下界"而不是报错：直接构造 Config 的调用方
		// （测试、嵌入式使用）绕过了 M0 的校验。
		a.MaxSlots = a.MinSlots
	}
	if a.InitialSlots <= 0 {
		a.InitialSlots = a.MinSlots
	}
	if a.InitialSlots < a.MinSlots {
		a.InitialSlots = a.MinSlots
	}
	if a.InitialSlots > a.MaxSlots {
		a.InitialSlots = a.MaxSlots
	}
	if a.DecreaseFactor <= 0 || a.DecreaseFactor >= 1 {
		a.DecreaseFactor = d.DecreaseFactor
	}
	if a.IncreaseStep <= 0 {
		a.IncreaseStep = d.IncreaseStep
	}
	if a.CooldownMS < 0 {
		a.CooldownMS = d.CooldownMS
	}
	if a.WorsenWindows <= 0 {
		a.WorsenWindows = d.WorsenWindows
	}
	if a.BaselineTailMS < 0 {
		a.BaselineTailMS = 0
	}
	if a.TailAlpha <= 0 || a.TailAlpha > 1 {
		a.TailAlpha = d.TailAlpha
	}
	if a.TargetUtilization <= 0 || a.TargetUtilization > 1 {
		a.TargetUtilization = d.TargetUtilization
	}
	return a
}

// normalizeTailGuardConfig 逐字段兜底。
func normalizeTailGuardConfig(g TailGuardConfig) TailGuardConfig {
	d := DefaultTailGuardConfig()
	if g.TriggerRatio <= 0 {
		g.TriggerRatio = d.TriggerRatio
	}
	// 退出阈值必须严格小于进入阈值，否则迟滞失效（与过载门、KV 硬过滤
	// 同一条要求）：配反了实例一旦进入保护就再也出不来。
	if g.RecoveryRatio <= 0 || g.RecoveryRatio >= g.TriggerRatio {
		g.RecoveryRatio = d.RecoveryRatio
		if g.RecoveryRatio >= g.TriggerRatio {
			g.RecoveryRatio = g.TriggerRatio / 2
		}
	}
	if g.WorsenWindows <= 0 {
		g.WorsenWindows = d.WorsenWindows
	}
	if g.HoldMS < 0 {
		g.HoldMS = d.HoldMS
	}
	return g
}

// BaselineFor 返回某实例生效的尾延迟基线（毫秒）；0 表示"用该实例自己的 EWMA"。
//
// 优先级：按实例的基线 → 全局基线 → 0（自相对）。逐级回退而不是整体替换，
// 理由与 AdmissionConfig.BudgetFor 相同：只给某一个实例配了基线的部署，
// 不应该因此让其余实例丢掉全局基线。
func (a AdaptiveConcurrencyConfig) BaselineFor(instanceID string) float64 {
	if len(a.BaselineTailByInstance) > 0 {
		if v, ok := a.BaselineTailByInstance[instanceID]; ok && v > 0 {
			return v
		}
	}
	if a.BaselineTailMS > 0 {
		return a.BaselineTailMS
	}
	return 0
}

// AdaptiveDescription 返回一句话描述动态并发的生效形态，供启动日志确认。
func (a AdaptiveConcurrencyConfig) AdaptiveDescription() string {
	if !a.Enabled {
		return "off"
	}
	baseline := "self(ewma_tpot)"
	switch {
	case len(a.BaselineTailByInstance) > 0:
		ids := make([]string, 0, len(a.BaselineTailByInstance))
		for id := range a.BaselineTailByInstance {
			ids = append(ids, id)
		}
		// 排序后再拼接：map 遍历顺序随机，不排序会让同一次实验的两条启动
		// 日志看起来不一样，事后比对时会被误判成"配置变了"。
		sort.Strings(ids)
		parts := make([]string, 0, len(ids))
		for _, id := range ids {
			parts = append(parts, fmt.Sprintf("%s:%.3fms", id, a.BaselineTailByInstance[id]))
		}
		baseline = strings.Join(parts, "/")
		if a.BaselineTailMS > 0 {
			baseline = fmt.Sprintf("%s(default:%.3fms)", baseline, a.BaselineTailMS)
		}
	case a.BaselineTailMS > 0:
		baseline = fmt.Sprintf("%.3fms", a.BaselineTailMS)
	}
	return fmt.Sprintf(
		"on(slots=[%d,%d], initial=%d, decrease=×%g, increase=+%d, cooldown=%dms, worsen_windows=%d, baseline=%s, target_util=%.2f)",
		a.MinSlots, a.MaxSlots, a.InitialSlots, a.DecreaseFactor, a.IncreaseStep,
		a.CooldownMS, a.WorsenWindows, baseline, a.TargetUtilization)
}

// TailGuardDescription 返回一句话描述尾保护的生效形态。
func (g TailGuardConfig) TailGuardDescription() string {
	if !g.Enabled {
		return "off"
	}
	return fmt.Sprintf("on(trigger=%.2f×baseline, recovery=%.2f×baseline, worsen_windows=%d, hold=%dms)",
		g.TriggerRatio, g.RecoveryRatio, g.WorsenWindows, g.HoldMS)
}
