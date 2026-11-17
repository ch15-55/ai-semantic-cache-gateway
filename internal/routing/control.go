// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 每后端动态并发控制（AIMD）与尾延迟保护（tail guard）——把
//       "一个实例能吃多少并发"从固定配置变成按它自己的尾延迟反馈收敛的量。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 槽位上下界、冷却、放大/收缩步长、保护阈值一律来自 Config（M0）。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"maas-smart-gateway/internal/registry"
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

// PureDecodeTPOT 是 B15 共享接口冻结 **§1** 的 `DecodeObservation` 在调度器
// 侧的**只读投影**。
//
// **为什么不能自己算**（§1 硬规则）：`tpot_pure_ms = decode_ms / max(completion_tokens-1, 1)`
// 只允许有**唯一**一个计算点 —— M11 流式收尾构造的那一个不可变
// `DecodeObservation`。合并审查的判据就是"仓库里是否存在第二处
// `DecodeMS /` 或 `/ (completion_tokens-1)`"。因此 M7 **一次都不做**这个除法：
// 它只消费别人算好的值。
//
// ⚠️ **不得改用 `registry.Signals.InstantTPOTTokenMS` 顶替**：那个值由 M4 从
// **块口径**瞬时 TPOT 乘一个 `generatedChunks/(completionTokens-1)` 的折算因子
// 得到 —— 它本身就是第二处比值计算点。两者量纲相同，因此这个替换在数值上
// 看起来"也能用"，恰恰因此更需要一条明文禁令。
type PureDecodeTPOT struct {
	// TPOTPureMS 是纯 decode 阶段的每输出 Token 耗时（毫秒）。
	TPOTPureMS float64
	// Valid 为 false 表示该样本**必须被禁用**（不进分位、不参与判定）。
	//
	// 与 `Signals` 里的"值 + 有效位"约定一致：`Valid=false` 时
	// `TPOTPureMS` 无意义，**绝不允许把 0 当成"每 Token 零耗时"**。
	Valid bool
	// Reason 是 §2.1 的取值（`ok` / `not_streaming` / `no_first_token` /
	// `no_last_token` / `completion_tokens_le_1` / `gen_ms_le_0` / `cache_replay`）。
	//
	// M7 只透传、不解释：它是"这个样本为什么不可用"的归因，而判定权在生产者。
	Reason string
	// Samples 是该实例累计的**有效**纯 TPOT 观测数。
	//
	// 它是"样本不足时不降槽位"那条要求的输入：一个只有 1 个样本的实例
	// 不该被判定为"持续恶化"。
	Samples int64
	// ObservedAt 是本次观测的时刻，用于计算 `baseline_age_ms` 与新鲜度。
	ObservedAt time.Time
}

// PureTPOTSource 提供某实例最近的纯 Token TPOT 观测。
//
// **由组合根（M12）注入**，数据来自 M11 流式收尾唯一产出的
// `DecodeObservation`。未注入时（或返回 Valid=false 时）控制器的行为是
// **有标记的降级路径**：回退到块口径窗口并把 `CrossUnit` 置真，由
// "有界保持退出"承担活性（见 ControlTransitionExitBoundedHold）。
type PureTPOTSource interface {
	// PureTPOT 返回某实例最近一次纯 Token TPOT 观测；第二个返回值为 false
	// 表示该实例没有任何可用观测。`now` 由调用方给出，便于确定性测试。
	PureTPOT(instanceID string, now time.Time) (PureDecodeTPOT, bool)
}

// SetPureTPOTSource 注入纯 Token TPOT 来源（组合根在装配阶段调用一次）。
func (s *Scheduler) SetPureTPOTSource(src PureTPOTSource) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.pureTPOT = src
	s.mu.Unlock()
}

// pureTPOTFor 读取某实例的纯 TPOT 观测（未注入时返回零值）。
func (s *Scheduler) pureTPOTFor(instanceID string, now time.Time) PureDecodeTPOT {
	if s == nil {
		return PureDecodeTPOT{}
	}
	s.mu.Lock()
	src := s.pureTPOT
	s.mu.Unlock()
	if src == nil {
		return PureDecodeTPOT{}
	}
	obs, ok := src.PureTPOT(instanceID, now)
	if !ok || !obs.Valid {
		// §1：Valid=false 的样本一律禁用。这里**不**把 Reason 以外的
		// 任何东西传下去，避免调用方误用一个无效值。
		return PureDecodeTPOT{Reason: obs.Reason}
	}
	return obs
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

// baselineAgeOf 返回基线样本的年龄与"是否陈旧"。
//
// 两种基线来源的处置**不同**，这一点必须写清楚：
//
//	explicit  配置里逐字写死的基线。它自身没有年龄（常量不会过期），
//	          因此年龄只用来判断**证据链**是否还在走：实例仍有 decode
//	          样本时用它判断，一条样本都没有时不判（配置基线的部署
//	          本来就可能从未产生 decoded 样本）。
//	ewma      实例自己的 EWMA，**确实会过期**：长时间没有请求时它停在
//	          最后一次观测上。零时刻（从未有过 decode 样本）按**陈旧**
//	          处理——"从没观测过"与"很久没观测"在保守方向上是一回事。
func baselineAgeOf(v registry.InstanceView, source string, now time.Time) (time.Duration, bool) {
	at := v.Signals.LastDecodeSampleAt
	if at.IsZero() {
		if source == "explicit" {
			// 配置基线 + 从未有 decode 样本：不判陈旧（否则任何
			// "只配了基线、还没跑过请求"的部署都无法降级），
			// 但年龄记为 0 并在诊断里给出 Unknown=true 的语义由
			// BaselineAge==0 表达。
			return 0, false
		}
		return 0, true
	}
	age := now.Sub(at)
	if age < 0 {
		age = 0
	}
	if age > stalenessFull {
		return age, true
	}
	return age, false
}

// 尾部稳健上界所用的分位。
//
// 常量而不是配置项：它是"稳健性"与"灵敏度"之间的一个统计选择，与部署
// 规模无关；把它开放成配置只会多出一个调不对的旋钮。**但它的取值依赖
// 窗口长度**（见 tailReading.TailMS 的说明），因此窗口长度变化时必须
// 重新核对它。
const tailRobustQuantile = 0.75

// tailOf 读取某实例的尾延迟与基线（以上一次调用时刻为 now，无纯样本源）。
//
// 保留它作为 `tailOfAt` 的薄封装：既有的单测与诊断路径以它为入口，
// 而需要确定性时间基准与 §1 纯样本的调用方（`controlObserve`）显式传参。
func tailOf(v registry.InstanceView, cfg AdaptiveConcurrencyConfig) tailReading {
	return tailOfAt(v, cfg, time.Now(), PureDecodeTPOT{})
}

// tailOfAt 读取某实例的尾延迟与基线。
//
// **无信号时 Valid=false，调用方一律跳过判定**（既不当成"恶化"，也不当成
// "良好"）：把未知当成恶化会让控制器无理由地收缩到一个后端，把它当成
// 良好会让控制器在后端正在变慢时继续加并发。两种都错，跳过才对——
// 这与过载门对缺失信号的处理是同一条约定。
//
// # 分子与分母必须同口径（2026-09-27 修订）
//
// 原实现固定用 `RecentTPOTMS` 窗口（毫秒/**块**）作分子，而显式基线取自
// OFF 面 P99 的 TPOT（毫秒/**Token**）。两个口径之间差一个由块大小决定的
// 因子（本机 Mock 逐档可达 10 倍），于是比值既不能被解释，也不能被用于
// 与恢复阈值的比较——**恢复条件因此不可达**（吸收态）。
//
// 修订后的选取顺序：
//
//	基线是显式值（Token 口径）
//	    → 优先用 §1 的 `PureDecodeTPOT.TPOTPureMS`（同口径，CrossUnit=false）
//	    → 它不可用时退回块口径窗口，并把 CrossUnit 置真（**有标记的降级**）
//	基线是实例自己的 EWMA（块口径）
//	    → 用块口径窗口（同口径）
//
// 退回跨口径**不移除**判定能力（拿不到 usage 的后端上放大守卫与尾保护仍要
// 工作），而是让它变成一条有标记的降级路径：跨口径时恢复条件可能不可达，
// 此时由保护态的"停滞退出"承担活性（见 guardStallWindows）。
func tailOfAt(
	v registry.InstanceView,
	cfg AdaptiveConcurrencyConfig,
	now time.Time,
	pure PureDecodeTPOT,
) tailReading {
	sig := v.Signals

	// ---- 基线先定：分子的口径由它决定 ----
	var (
		baselineMS float64
		source     string
	)
	if base := cfg.BaselineFor(v.ID); base > 0 {
		baselineMS, source = base, "explicit"
	} else if sig.EWMATPOTSamples > 0 && sig.EWMATPOTMS > 0 &&
		!math.IsNaN(sig.EWMATPOTMS) && !math.IsInf(sig.EWMATPOTMS, 0) {
		baselineMS, source = sig.EWMATPOTMS, "ewma"
	} else {
		return tailReading{}
	}
	if baselineMS <= 0 {
		return tailReading{}
	}

	age, stale := baselineAgeOf(v, source, now)
	if pure.Valid && !pure.ObservedAt.IsZero() {
		// §1 的样本比 EWMA 基线更有时间参考价值：它就是"这个实例最近一次
		// 真实解码发生在什么时候"。纯观测更新时以它为准。
		if d := now.Sub(pure.ObservedAt); d >= 0 && pure.ObservedAt.After(sig.LastDecodeSampleAt) {
			age, stale = d, d > stalenessFull
		}
	}

	// ---- 主路径：§1 的纯 Token TPOT（与显式基线同口径） ----
	if source == "explicit" && pure.Valid &&
		pure.TPOTPureMS > 0 &&
		!math.IsNaN(pure.TPOTPureMS) && !math.IsInf(pure.TPOTPureMS, 0) {
		n := int(pure.Samples)
		if n < 1 {
			// 生产者的样本计数缺失时，至少承认"这一个观测"存在，
			// 而不是把它当成 0 个样本（那会让 TailGuard 永久静默）。
			n = 1
		}
		return tailReading{
			TailMS:         pure.TPOTPureMS,
			RawTailMS:      pure.TPOTPureMS,
			BaselineMS:     baselineMS,
			BaselineSource: source,
			BaselineAge:    age,
			BaselineStale:  stale,
			Samples:        n,
			Unit:           tailUnitToken,
			CrossUnit:      false,
			Sufficient:     n >= minTailSamplesFor(tailUnitToken),
			Valid:          true,
		}
	}

	// ---- 回退路径：块口径窗口 ----
	window := validTailSamples(sig.RecentTPOTMS)
	if len(window) == 0 {
		return tailReading{}
	}
	raw := percentileOf(window, tailRobustQuantile)
	if raw <= 0 || math.IsNaN(raw) || math.IsInf(raw, 0) {
		return tailReading{}
	}
	return tailReading{
		TailMS:         raw,
		RawTailMS:      raw,
		BaselineMS:     baselineMS,
		BaselineSource: source,
		BaselineAge:    age,
		BaselineStale:  stale,
		Samples:        len(window),
		Unit:           tailUnitBlock,
		// 块口径分子 + Token 口径基线 = 跨口径。自相对基线（ewma）
		// 时两者同为块口径，不算跨口径。
		CrossUnit:  source == "explicit",
		Sufficient: len(window) >= minTailSamplesFor(tailUnitBlock),
		Valid:      true,
	}
}

// ---------------------------------------------------------------- 控制律

// controlVerdict 是一次控制判定对**准入预算**的影响。
type controlVerdict struct {
	// Enabled 表示控制器（AIMD 或尾保护）是否参与本次判定。
	Enabled bool
	// Slots 是控制器当前允许的槽位上限（0 表示不约束）。
	Slots int64
	// InGuard 表示该实例当前是否处于尾保护态。
	InGuard bool
	// GuardReason 是进入保护的原因（在保护态内保持）。
	GuardReason string
	// InAmpGuard 表示该实例当前是否处于**放大守卫**态。
	InAmpGuard bool
	// AmpReason 是进入放大守卫的原因（在守卫态内保持）。
	AmpReason string
	// AmpKnee 是本次判定使用的放大拐点（在途请求数），供指标与日志解释
	// "这个实例被允许吃到几条"。
	AmpKnee int64
	// TailMS / BaselineMS 是本次读数，供诊断与指标。
	TailMS     float64
	BaselineMS float64
	// TailValid 为 false 表示无信号、本次未参与判定。
	TailValid bool

	// ---- 可解释性字段（2026-09-27 修订，纯新增）----
	//
	// 规范 §五 要求记录"进入、退出与触发原因"，并要求尾保护**可退出**。
	// 下面这组字段是这两条要求在诊断面上的落点：没有它们，"保护态为什么
	// 出不来"只能靠猜，而"它已经出来了"也无从确认。
	//
	// TransitionReason 是最近一次状态迁移的原因（见 ControlTransition*）。
	TransitionReason string
	// Samples 是本次读数背后的有效样本数（NaN/Inf/≤0 已剔除）。
	Samples int
	// BaselineAgeMS 是基线样本的年龄（毫秒）。
	BaselineAgeMS int64
	// BaselineStale 为 true 表示基线陈旧、本次**不降级**。
	BaselineStale bool
	// SamplesSufficient 为 false 表示样本不足、本次不参与降级判定。
	SamplesSufficient bool
	// TailUnit 是本次读数的口径（`token` / `block`）。
	TailUnit string
	// TailCrossUnit 为 true 表示分子与分母口径不同。
	TailCrossUnit bool
	// EffectiveRecoveryRatio 是本次生效的恢复阈值。
	EffectiveRecoveryRatio float64
	// RatioFloor 是本次保护期内观测到的最小比值（未进入保护时为 0）。
	RatioFloor float64
	// RecoveryReachable 为 true 表示**已经观测到**满足恢复阈值的比值，
	// 即比值路径在本次保护期内确实可达（不是"应该可以"）。
	RecoveryReachable bool
	// FloorShare 是该实例历史上槽位处于下界的样本占比。
	//
	// 它是"保护态不得把槽位长期钉在 1"这条要求的**可断言判据**：
	// 历史上这个占比曾经接近 1（吸收态），修订后必须显著低于 1。
	FloorShare float64
}

// effectiveStreamBudget 返回某实例**本次生效**的解码流槽位上限。
//
// 两个来源取**较小者**：
//
//	配置预算（`routing.admission` 的 `max_decode_streams`，0 = 不限制）
//	动态控制器的槽位（AIMD 收敛值，尾保护态下被压到当前在途水平）
//
// 取较小者而不是让控制器覆盖配置：配置是部署方声明的**硬上限**，
// 控制器只应在它之内收紧。反过来（控制器能放宽到配置之上）会让
// "我配了 6，实际跑到 20"这种无法解释的状态出现。
func (v controlVerdict) effectiveStreamBudget(configured int64) int64 {
	if !v.Enabled || v.Slots <= 0 {
		return configured
	}
	if configured > 0 && configured < v.Slots {
		return configured
	}
	return v.Slots
}

// controlObserve 推进某实例的动态并发 + 尾保护状态机，并返回本次判定结果。
//
// advance 为 false 时**只读状态、不推进**（供 Explain 使用：让诊断行为
// 改变被诊断的系统，会让"看一眼"本身成为一次扰动）。
//
// 判定顺序（不能反）：
//
//	尾保护优先：严重且持续恶化 ⇒ 进入 / 维持保护（槽位压到在途水平）
//	否则 AIMD：恶化 ⇒ 乘性降；稳定且队列空 ⇒ 加性升
//
// 尾保护必须在 AIMD 之前：否则同一次判定里 AIMD 的"加性升"会立刻把
// 保护态压下去的槽位又抬起来，保护形同虚设。
func (s *Scheduler) controlObserve(
	v registry.InstanceView,
	cfg Config,
	now time.Time,
	advance bool,
	streamCap int64,
) controlVerdict {
	return s.controlObserveWithKnee(v, cfg, now, advance, streamCap, 0)
}

// controlObserveWithKnee 在 controlObserve 之上接受一个 **knee 提示**。
//
// kneeHint <= 0 时与 controlObserve 逐位等价（新增的是形参而不是语义），
// 既有调用点与既有单测因此一字未改。
//
// kneeHint > 0 时它做两件事，两件都是"历史缺陷不许复现"的实现保证：
//
//	① 地板抬到 max(MinSlots, kneeFloor)：**严禁 `0 → min_slots → 1`**。
//	   历史缺陷的形态就是槽位从 0 起步、经 min_slots 落到 1，于是每个实例
//	   只允许一条解码流，请求被准入门挡下并最终 503——表面 TPOT 变好，
//	   实际是大部分请求根本没被服务。knee 生效时地板恒 >= 2。
//	② 首次见到该实例时槽位取 **knee 附近**，而不是 MinSlots。
//	   `initial_slots` 默认 0 ⇒ 取 min_slots 这条老规则在 knee 模式下被
//	   替换为"取校准后的 knee（夹在 [地板, 上限] 内）"。
//
// 只调这一个函数不会让 knee 生效：`kneeHint` 由 `effectiveAdmissionBudget`
// 在 `kneeEnabled` 为真时计算并传入。也就是说 knee 的开关只有一处。
func (s *Scheduler) controlObserveWithKnee(
	v registry.InstanceView,
	cfg Config,
	now time.Time,
	advance bool,
	streamCap int64,
	kneeHint int64,
) controlVerdict {
	ac := cfg.Adaptive
	tg := cfg.TailGuard
	ag := normalizeAmplificationGuardConfig(cfg.AmplificationGuard)
	out := controlVerdict{Enabled: ac.Enabled || tg.Enabled || ag.Enabled}
	if !out.Enabled {
		return out
	}

	// **把控制器的工作区间钉在配置硬上限之内**（streamCap = 该实例配置的
	// `max_decode_streams`，0 = 不限制）。
	//
	// 为什么必须钉：生效预算是 `min(配置预算, 控制器槽位)`。若控制器的内部
	// 槽位可以涨到配置之上（例如硬上限 6、AIMD 却把内部值推到 64），
	// 两者就会**脱节**——内部值一路"稳定上升"而生效值恒为 6，于是
	//   ① 报告里的 `adaptive slots` 是 64 而实际生效是 6，**归因失真**；
	//   ② AIMD 的"降"在内部值降到 6 之前**完全不可见**，控制回路对生效
	//      预算没有任何作用；
	//   ③ 每次"升"都会重置 `stableStreak`，等于把连续窗口计数烧在
	//      一个不产生任何效果的动作上。
	// 把区间钉住之后，"内部槽位"与"生效槽位"恒等，反馈回路才是闭合的。
	effectiveMax := ac.MaxSlots
	if streamCap > 0 && streamCap < effectiveMax {
		effectiveMax = streamCap
	}
	if effectiveMax < ac.MinSlots {
		effectiveMax = ac.MinSlots
	}
	localCfg := ac
	localCfg.MaxSlots = effectiveMax

	// knee 接入点：先抬地板、再定初值，顺序不能反。
	// 反过来的话（先定初值再抬地板）会出现"初值 1 被地板抬到 2、但已经
	// 写进 controlState"这种半生效状态，而它在读数上表现为 slots=2、
	// 在日志上表现为 initial_slots=1，无法归因。
	if kneeHint > 0 {
		kneeFloor := kneeFloorOf(cfg.Admission.Knee)
		if kneeFloor > localCfg.MinSlots {
			localCfg.MinSlots = kneeFloor
		}
		if effectiveMax < localCfg.MinSlots {
			effectiveMax = localCfg.MinSlots
			localCfg.MaxSlots = effectiveMax
		}
		if localCfg.InitialSlots < localCfg.MinSlots {
			// 含 InitialSlots == 0（"取 min_slots"的老语义）：
			// knee 生效时它变成"取校准后的 knee"。
			localCfg.InitialSlots = kneeHint
		}
		if localCfg.InitialSlots < localCfg.MinSlots {
			localCfg.InitialSlots = localCfg.MinSlots
		}
		if localCfg.InitialSlots > effectiveMax {
			localCfg.InitialSlots = effectiveMax
		}
	}

	// With bounded gateway waiting, learn from completed upstream requests.
	// Dedicated tail/amplification guards retain their existing policy.
	if queueAdaptiveEnabled(cfg) {
		hardCap := int64(cfg.MaxConcurrencyPerInstance)
		if limit := cfg.Admission.BudgetFor(v.ID).MaxInflightRequests; limit > 0 && (hardCap <= 0 || limit < hardCap) {
			hardCap = limit
		}
		return s.adaptiveQueueObserve(v, localCfg, now, advance, s.effectiveInflight(v), hardCap)
	}

	// §1：纯 Token TPOT 只能来自 M11 流式收尾唯一产出的 `DecodeObservation`
	// 的只读投影。这里只是**取用**，不做任何比值计算。
	pure := s.pureTPOTFor(v.ID, now)
	reading := tailOfAt(v, ac, now, pure)
	out.TailMS, out.BaselineMS, out.TailValid = reading.TailMS, reading.BaselineMS, reading.Valid
	out.Samples = reading.Samples
	out.BaselineAgeMS = reading.BaselineAge.Milliseconds()
	out.BaselineStale = reading.BaselineStale
	out.SamplesSufficient = reading.Sufficient
	out.TailUnit = reading.Unit
	out.TailCrossUnit = reading.CrossUnit
	out.EffectiveRecoveryRatio = effectiveRecoveryRatio(tg)

	// 在途数与等待数：保护态要用前者把槽位钉住，AIMD 要用后者判断"队列空"。
	inflight := s.effectiveInflight(v)
	waiting, _ := waitingRequestsOf(v)
	// noLoad 是"零负载 / 队列为空"：既没有在途请求，也没有等待中的请求。
	//
	// **它是保护态的一条独立退出路径**（见下方 exitIdle）。理由：保护态存在的
	// 唯一目的是"停止放行新请求，让后端把积压排空"。积压已经不存在时，
	// 保护态没有任何保护对象，而它带来的代价是真实的——槽位被压在
	// `max(inflight, MinSlots)`，下一个突发到达时该实例只能接 1 条并发。
	// 因此这里允许**立即**恢复，不受 `hold_ms` 约束。
	//
	// `hold_ms` 的防抖动语义仍然完整：它约束的是"有负载时最短保持多久"，
	// 而抖动的前提是有东西可抖。
	noLoad := inflight <= 0 && waiting <= 0

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.control == nil {
		s.control = make(map[string]*controlState, 4)
	}
	st, ok := s.control[v.ID]
	if !ok {
		st = &controlState{slots: localCfg.InitialSlots, initialized: true}
		s.control[v.ID] = st
	}
	if st.slots <= 0 {
		st.slots = localCfg.InitialSlots
	}
	// 每次判定都把内部槽位夹回区间：配置上限可以在运行期被改小
	// （`overrides` 生效后 streamCap 变小），夹回让状态机立刻跟上。
	st.slots = clampSlots(st.slots, localCfg)

	if !advance {
		// 只读路径：不推进任何计数与状态，返回当前值。
		out.Slots = st.slots
		out.InGuard = st.inGuard
		out.GuardReason = st.guardReason
		out.InAmpGuard = st.inAmpGuard
		out.AmpReason = st.ampReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = st.lastTransition
		out.RatioFloor = st.guardMinRatio
		out.RecoveryReachable = st.inGuard && st.guardMinRatio > 0 &&
			st.guardMinRatio <= out.EffectiveRecoveryRatio
		out.FloorShare = floorShareOf(st)
		return out
	}

	// 累计判定样本与"槽位在下界"的样本：`FloorShare` 是"不得把槽位长期钉在
	// 下界"这条要求的可断言判据。只读路径不计入——诊断行为不得改变被诊断
	// 的系统（与 TestControlReadOnlyPathDoesNotAdvance 同源）。
	st.samples++
	if st.slots <= localCfg.MinSlots {
		st.floorSamples++
	}

	if !reading.Valid {
		// 无尾延迟信号：**不调整槽位**。既不当成恶化（会无理由收缩），
		// 也不当成良好（会在后端变慢时继续加并发）。
		//
		// **但保护态不因无信号而永久停留**（2026-09-27 修订）：原实现要求
		// "恢复到 recovery_ratio 以下"这个正面证据才退出，而信号缺失时
		// 该证据永远不会到达 ⇒ 信号饥饿 + 保护态 = 又一个吸收态。
		// 现在两条**不依赖比值**的路径在这里同样生效：零负载立即退出、
		// 有界最长保持到期退出。保守方向只作用于"收紧"，不作用于"放开"。
		st.lastTail, st.lastBaseline = 0, 0
		st.lastBaselineAge = reading.BaselineAge
		if st.inGuard {
			heldTooLong := now.Sub(st.guardSince) >= guardMaxHold(tg)
			switch {
			case noLoad:
				st.inGuard = false
				st.guardExits++
				st.worsenStreak, st.stableStreak = 0, 0
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitSignalRecovered, now)
			case heldTooLong:
				st.inGuard = false
				st.guardExits++
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitBoundedHold, now)
			}
		}
		out.Slots, out.InGuard, out.GuardReason = st.slots, st.inGuard, st.guardReason
		out.InAmpGuard = st.inAmpGuard
		out.TransitionReason = st.lastTransition
		out.RatioFloor = st.guardMinRatio
		out.FloorShare = floorShareOf(st)
		// 无有效读数 ⇒ 不推进 AIMD（既不降也不升）。
		return out
	}
	st.lastTail, st.lastBaseline = reading.TailMS, reading.BaselineMS
	st.lastBaselineAge = reading.BaselineAge
	st.lastReadingAt = now

	// 尾延迟代理信号的 EWMA 平滑（见 TailMS 的说明：窗口只有 8 个样本，
	// 不做平滑时单次抖动直接成为判定输入）。
	// 首个样本直接作初值，与 EWMA TTFT / TPOT / 吞吐的处理一致——
	// 从 0 开始平滑需要多轮才收敛，而在这期间控制器会误判。
	alpha := ac.TailAlpha
	if alpha <= 0 || alpha > 1 {
		alpha = DefaultAdaptiveTailAlpha
	}
	if !st.tailInitialized {
		st.smoothedTail = reading.TailMS
		st.tailInitialized = true
	} else {
		st.smoothedTail = alpha*reading.TailMS + (1-alpha)*st.smoothedTail
	}
	smoothed := st.smoothedTail
	out.TailMS = smoothed

	ratio := smoothed / reading.BaselineMS
	// 「恶化」的判据取**当前生效的最严阈值**，而不是固定 1.0。
	//
	// 为什么不能固定用 `ratio > 1.0`：尾保护的 TriggerRatio 按规范就是
	// **小于 1** 的（0.85）——它的语义是"还没到基线就要开始保护，因为基线
	// 本身已是达标线，贴着它跑没有余量吸收下一波突发"。若把"恶化"定义成
	// `> 1.0`，那么 0.85~1.0 这一段永远不被计入连续窗口数，
	// **尾保护永远不会触发**（这正是本实现第一版的实际缺陷，
	// 由 TestTailGuardEntersAndPinsSlotsToInflight 抓到）。
	//
	// 取两者较小者的副作用：尾保护开启时，`worsenStreak` 也会更早满足
	// AIMD 的降档条件（AIMD 与尾保护共用同一个连续窗口计数）。
	// 方向是安全的——"更早降并发"，而且两者本来就该协同：
	// 尾保护负责进入静默期，AIMD 负责静默期之外的渐进收敛。
	worsenThreshold := 1.0
	if tg.Enabled && tg.TriggerRatio > 0 && tg.TriggerRatio < worsenThreshold {
		worsenThreshold = tg.TriggerRatio
	}
	worsened := ratio > worsenThreshold

	// **样本充足性与基线新鲜度是两条独立的"负面推断禁令"**（2026-09-27 修订）。
	//
	// 规范与 §4 都明确：样本不足时**不降槽位、不做负面推断**；基线陈旧时
	// 不得据此持续降级。两条都必须作用在"推进连续恶化计数"这一步上——
	// 只在最后的赋值处拦一下是不够的：`worsenStreak` 一旦被推进，
	// 第 N 次判定照样会触发降档，只是晚了几轮。
	//
	// 因此顺序是：先判可否推断，再决定是否推进计数。
	//
	//	Sufficient=false      样本数不足 → 不推进；记 hold_no_sample
	//	BaselineStale=true    基线陈旧   → 不推进；记 hold_stale_baseline
	//
	// ⚠️ **刻意不要求"样本数比上次多"**：窗口是滚动窗口，两次判定之间完全
	// 可以一个样本都没新增（实例停在那份旧窗口上）。要求"必须新增"会把控制器
	// 变成一个永不降级的控制器——把一条真实的控制回路静默掉，比"同一份数据
	// 被读两次"更糟。样本计数只用于诊断（`WorsenSamples`）。真正防"单次观测
	// 被当成趋势"的是 `worsen_windows` 这个连续计数本身，以及 `Sufficient`
	// 对窗口规模的下限要求。
	st.guardLastSample = reading.Samples

	inferenceBlocked := ""
	switch {
	case !reading.Sufficient:
		inferenceBlocked = ControlTransitionHoldNoSample
	case reading.BaselineStale:
		inferenceBlocked = ControlTransitionHoldStaleBaseline
	}

	if inferenceBlocked != "" {
		// 不推进连续窗口计数，也不做任何降级；已经稳定的证据同样不推进
		// （不清楚的观测不该被算成"稳定"，那会变成凭空升档）。
		// 保护态仍然可以经"不依赖比值"的路径退出——见下方。
		st.setTransition(inferenceBlocked, now)
	} else if worsened {
		st.worsenStreak++
		st.stableStreak = 0
	} else {
		st.stableStreak++
		st.worsenStreak = 0
	}

	// guardExitedThisCall 标记"本次判定刚刚退出保护态"，用于在同一次调用里
	// **跳过 AIMD**（见下方早退）。
	//
	// guardEnteredThisCall 标记"本次判定刚刚进入保护态"：进入与"把槽位压到
	// 在途水平"发生在**同一次调用**里，如果后者也写一次迁移原因，进入事件
	// 就会被 `decrease` 覆盖——诊断面上再也看不到"它进去过"，
	// 而这正是 `routecache_guard_state` 从 normal 翻到 tail_guard 的那一刻。
	// 归因规则：**同一次判定里进入优先**；后续判定里的继续下压才记 decrease。
	guardExitedThisCall := false
	guardEnteredThisCall := false

	// ---------- 第一层：尾保护 ----------
	if tg.Enabled {
		if !st.inGuard {
			if inferenceBlocked == "" &&
				st.worsenStreak >= tg.WorsenWindows && ratio > tg.TriggerRatio {
				st.inGuard = true
				st.guardSince = now
				st.guardEntries++
				st.guardReason = fmt.Sprintf(
					"尾延迟 %.3fms（%s 口径）> 基线 %.3fms × %.2f（连续 %d 个窗口恶化）",
					reading.TailMS, reading.Unit, reading.BaselineMS,
					tg.TriggerRatio, st.worsenStreak)
				// 可达性判据的初值：本次保护期的比值下界与停滞计数。
				st.guardMinRatio = ratio
				st.guardStall = 0
				st.guardCrossUnit = reading.CrossUnit
				st.setTransition(ControlTransitionEnterWorsenStreak, now)
				guardEnteredThisCall = true
			}
		} else {
			effRecovery := effectiveRecoveryRatio(tg)
			heldLongEnough := now.Sub(st.guardSince) >= time.Duration(tg.HoldMS)*time.Millisecond
			heldTooLong := now.Sub(st.guardSince) >= guardMaxHold(tg)

			// ---- 可达性判据：本次保护期内比值下界是否被刷新 ----
			//
			// `guardMinRatio` 是**实测**到的最小比值。它不刷新就意味着
			// "再等下去也看不到更低的比值"，而只要它仍高于恢复阈值，
			// 恢复条件在该口径下就是**已被证明不可达**的——这不是推测，
			// 是把已经观测到的下界与阈值直接比较的结果。
			if ratio < st.guardMinRatio || st.guardMinRatio <= 0 {
				st.guardMinRatio = ratio
				st.guardStall = 0
			} else {
				st.guardStall++
			}
			st.guardCrossUnit = st.guardCrossUnit || reading.CrossUnit
			recoveryReachable := st.guardMinRatio <= effRecovery
			stalled := !recoveryReachable && st.guardStall >= guardStallWindows

			switch {
			case noLoad:
				// **零负载 / 队列为空 ⇒ 立即恢复**（不受 hold_ms 约束）。
				//
				// 保护态的唯一目的是"停止放行新请求，让后端把积压排空"。
				// 在途与等待同时为 0 时积压已经不存在，保护态没有对象，
				// 而代价是真实的：槽位被钉在 `max(inflight, MinSlots)`，
				// 下一个突发到达时该实例只能接 MinSlots 条并发。
				//
				// `hold_ms` 的防抖动语义仍然完整——它约束的是"有负载时
				// 最短保持多久"，而抖动的前提是有东西可抖。
				st.inGuard = false
				guardExitedThisCall = true
				st.guardExits++
				// 已观测负载消失，对"恶化"的判断失去依据：清空连续计数，
				// 避免负载一回来就凭旧计数立刻重新进入（那会变成翻转）。
				st.worsenStreak, st.stableStreak = 0, 0
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitSignalRecovered, now)
			case heldLongEnough && recoveryReachable && ratio <= effRecovery:
				// 正面证据路径（原有，快且精准）。
				st.inGuard = false
				guardExitedThisCall = true
				st.guardExits++
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitRecovered, now)
			case heldLongEnough && stalled:
				// **恢复条件已被证明不可达** ⇒ 有界保持退出。
				//
				// 为什么必须有：保护态的落点是 `max(inflight, MinSlots)`，而
				// `slots` 本身又是 `inflight` 的上界 ⇒ 配合"只降不抬"的赋值，
				// 保护态是一个**单向棘轮**。当恢复阈值低于该口径的比值下界时
				// 正面证据永远拿不到，保护态成为**吸收态**：生效槽位被永久
				// 钉在 MinSlots，`capacity:decode_streams` 的生效上限随之
				// 变成 1 条/实例。实测（同一面 3 轮复现）：可算比值的样本里
				// `≤0.70` 命中 0 行，min = 0.7496。
				//
				// 与"绝对上界"（hold_ms × 6）的区别是**快得多**：它不需要
				// 等满 60s，只需要 `guardStallWindows` 个有效窗口就能证明
				// "再等也没有用"。绝对上界保留为兜底（信号完全缺失时
				// 停滞计数不推进，只能靠它）。
				st.inGuard = false
				guardExitedThisCall = true
				st.guardExits++
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitBoundedHold, now)
			case heldLongEnough && heldTooLong:
				// 绝对上界：必然发生，且与信号是否有效无关。
				st.inGuard = false
				guardExitedThisCall = true
				st.guardExits++
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitBoundedHold, now)
			default:
				// 保持保护：迟滞（比值在死区内）、或还没到最短保持时间。
				st.setTransition(ControlTransitionHoldHysteresis, now)
			}
		}
	}
	if st.inGuard {
		// 保护态：把槽位压到**当前在途水平**，即"不再放行新请求"。
		//
		// 为什么是"压在途水平"而不是"清零"：清零会让实例被完全排除，
		// 而规范 §五 要求"**保留已有请求，不立即丢弃**"——已有请求靠
		// 在途计数维持，新请求则在准入门被挡住（进不了这个实例）。
		// 压在途水平实现的是"降放行速率"，不是"停服"。
		//
		// 取 max(inflight, MinSlots)：连 MinSlots 都不给会让实例在
		// 在途归零后永久不可用；给 MinSlots 保证它始终能接一条请求，
		// 从而**始终有新样本**把控制回路闭环起来。
		target := inflight
		if target < localCfg.MinSlots {
			target = localCfg.MinSlots
		}
		if target > localCfg.MaxSlots {
			target = localCfg.MaxSlots
		}
		if target < st.slots {
			st.slots = target
			st.decreases++
			st.lastAdjustAt = now
			// 归因：`decrease` + `guard_state=tail_guard` 唯一地表示
			// "这是保护态把槽位压下来的"，与 AIMD 的 `decrease`+`normal` 区分开。
			// 进入的那一次不覆盖 `enter_worsen_streak`（见 guardEnteredThisCall）。
			if !guardEnteredThisCall {
				st.setTransition(ControlTransitionDecrease, now)
			}
		}
		out.Slots, out.InGuard, out.GuardReason = st.slots, st.inGuard, st.guardReason
		out.TransitionReason = st.lastTransition
		out.RatioFloor = st.guardMinRatio
		out.RecoveryReachable = st.guardMinRatio > 0 && st.guardMinRatio <= out.EffectiveRecoveryRatio
		out.FloorShare = floorShareOf(st)
		return out
	}

	// **刚刚退出保护 ⇒ 本次判定到此为止，不再走 AIMD。**
	//
	// 修的是 B12 实测的那条缺陷：退出时的 `×1.5` 保守抬升会被**同一次调用**
	// 里第三层 AIMD 的乘性降打回原值，于是"一面 19 次有界退出、面末
	// `adaptive_slots` 仍是 1"。退出与降档不可能同时是正确的判断：
	// 退出意味着"当前口径下已经拿不到必须继续收容的证据"。
	//
	// 早退同时让 `lastAdjustAt` 生效：冷却期内 AIMD 不会紧接着反向调整。
	if guardExitedThisCall {
		out.Slots, out.InGuard, out.GuardReason = st.slots, st.inGuard, st.guardReason
		out.InAmpGuard, out.AmpReason = st.inAmpGuard, st.ampReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = st.lastTransition
		out.RatioFloor = st.guardMinRatio
		out.FloorShare = floorShareOf(st)
		return out
	}

	// ---------- 第二层：放大守卫 ----------
	//
	// 判定与尾保护**共用同一个信号与同一套连续窗口计数**（`smoothed`
	// 与 `worsenStreak`），但多一个**状态条件**：在途请求数必须已经
	// 越过放大拐点。两个条件同时成立才收紧，因此：
	//
	//	后端在拐点以内变慢（并发 ≤ knee）  → 尾保护负责，守卫不介入
	//	并发越过拐点且尾延迟随之上升        → 守卫介入（这是它的唯一职责）
	//	并发越过拐点但尾延迟没动            → 都不介入（说明拐点判断错了，
	//	                                      不该按一个错的拐点去削并发）
	if ag.Enabled {
		if !st.inAmpGuard {
			if inferenceBlocked == "" && inflight > ag.KneeInflight &&
				st.worsenStreak >= ag.WorsenWindows && ratio > ag.TriggerRatio {
				st.inAmpGuard = true
				st.ampSince = now
				st.ampEntries++
				st.ampReason = fmt.Sprintf(
					"在途 %d > 放大拐点 %d 且尾延迟 %.3fms > 基线 %.3fms × %.2f（连续 %d 个窗口）",
					inflight, ag.KneeInflight, reading.TailMS, reading.BaselineMS,
					ag.TriggerRatio, st.worsenStreak)
				// §5 冻结枚举：放大守卫的进入条件是**比值越过触发线**
				// （尾保护的进入条件才是连续窗口数），因此记 enter_ratio。
				st.setTransition(ControlTransitionEnterRatio, now)
			}
		} else {
			heldLongEnough := now.Sub(st.ampSince) >= time.Duration(ag.HoldMS)*time.Millisecond
			// 退出的**两个**条件缺一不可：尾延迟回到恢复线以下，**且**
			// 在途已经回落到拐点以内。只看前者会在"并发还压着拐点、
			// 只是某一窗口抖动"时退出，下一次判定又立刻进入——
			// 表现为守卫以每个决策为周期翻转，比一直守着更糟。
			//
			// 另加一条**不依赖比值**的退出：零负载 / 队列为空。与尾保护同源
			// —— 守卫的目的是"把放行速率降到不再被放大的那一档"，而在途与
			// 等待同时为 0 时没有任何放行速率需要降。
			switch {
			case noLoad:
				st.inAmpGuard = false
				st.ampExits++
				st.slots = clampSlots(guardReleaseSlots(st.slots), localCfg)
				st.ampIncreases++
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitSignalRecovered, now)
			case heldLongEnough && ratio <= ag.RecoveryRatio && inflight <= ag.KneeInflight:
				st.inAmpGuard = false
				st.ampExits++
				// 退出后抬到一个**保守的起点**而不是直接回到高位
				// （与尾保护退出同一处理）：直接跳回会让放大立刻重建。
				st.slots = clampSlots(int64(math.Ceil(float64(st.slots)*1.5)), localCfg)
				st.ampIncreases++
				st.lastAdjustAt = now
				st.setTransition(ControlTransitionExitRecovered, now)
			default:
				st.setTransition(ControlTransitionHoldHysteresis, now)
			}
		}
	}
	if st.inAmpGuard {
		// 守卫态：把槽位**钉到放大拐点**，即"放行速率降到后端不再被放大的
		// 那一档"。这是本机制与尾保护的唯一差别——尾保护压到"当前在途"
		// （几乎停），守卫压到"拐点"（继续以不放大为上限服务）。
		//
		// **两个方向都要钉**，不能只在"当前槽位高于拐点"时下调：
		//
		//	槽位 > 拐点  → 降下来（这就是"降放行速率"）
		//	槽位 < 拐点  → 抬上去（控制器初值默认是 MinSlots=1，
		//	               只降不抬会让守卫态把实例压到远低于拐点，
		//	               而那不是被测量的那个量——我们要的是
		//	               "并发不超过拐点"，不是"并发尽可能低"）
		//
		// 抬升的幅度受 localCfg（配置硬上限）钳制，且只在守卫态内部发生：
		// 它不会把槽位抬到配置之上，也不会绕过任何准入门。
		//
		// **已有请求一个都不丢**：本层只改"允许几条新的进来"，
		// 不触碰任何在途计数，也不存在任何驱逐路径。
		target := ag.KneeInflight
		if target < localCfg.MinSlots {
			target = localCfg.MinSlots
		}
		if target > localCfg.MaxSlots {
			target = localCfg.MaxSlots
		}
		if target != st.slots {
			if target < st.slots {
				st.decreases++
				st.ampDecreases++
				st.setTransition(ControlTransitionDecrease, now)
			} else {
				st.increases++
				st.ampIncreases++
				st.setTransition(ControlTransitionIncrease, now)
			}
			st.slots = target
			st.lastAdjustAt = now
		}
		out.Slots, out.InAmpGuard, out.AmpReason = st.slots, st.inAmpGuard, st.ampReason
		out.InGuard, out.GuardReason = st.inGuard, st.guardReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = st.lastTransition
		out.FloorShare = floorShareOf(st)
		return out
	}

	// ---------- 第三层：AIMD ----------
	if !ac.Enabled {
		out.Slots = st.slots
		out.InGuard, out.GuardReason = st.inGuard, st.guardReason
		out.InAmpGuard, out.AmpReason = st.inAmpGuard, st.ampReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = st.lastTransition
		out.FloorShare = floorShareOf(st)
		return out
	}
	// 样本不足 / 基线陈旧 ⇒ **不做任何调整**（既不降也不升）。
	//
	// 规范与 §4 的要求是"样本不足时不降槽位、不做负面推断"。升同样要禁：
	// 把"观测不清"当成"稳定"会凭空放开并发，方向与降级同样危险。
	// 它排在冷却判定**之前**：否则 `transition_reason` 会记成
	// `hold_cooldown`，把真正的原因掩盖掉。
	if inferenceBlocked == ControlTransitionHoldNoSample ||
		inferenceBlocked == ControlTransitionHoldStaleBaseline {
		out.Slots = st.slots
		out.InGuard, out.GuardReason = st.inGuard, st.guardReason
		out.InAmpGuard, out.AmpReason = st.inAmpGuard, st.ampReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = inferenceBlocked
		out.FloorShare = floorShareOf(st)
		return out
	}
	if !st.lastAdjustAt.IsZero() &&
		now.Sub(st.lastAdjustAt) < time.Duration(ac.CooldownMS)*time.Millisecond {
		// 冷却期内一律不调整：没有它，阈值附近的抖动会让槽位以每个决策为
		// 周期跳动，而平均并发看不出问题。
		st.setTransition(ControlTransitionHoldCooldown, now)
		out.Slots = st.slots
		out.InGuard, out.GuardReason = st.inGuard, st.guardReason
		out.InAmpGuard, out.AmpReason = st.inAmpGuard, st.ampReason
		out.AmpKnee = ag.KneeInflight
		out.TransitionReason = st.lastTransition
		out.FloorShare = floorShareOf(st)
		return out
	}

	switch {
	case st.worsenStreak >= ac.WorsenWindows:
		// 乘性降（降要快）：恶化一旦形成排队就要靠进度回调慢慢消化。
		//
		// 判据是"连续窗口数达阈值"，而"恶化"本身由上面按**生效的最严阈值**
		// 定义（尾保护开启时是 TriggerRatio，否则是 1.0）。
		decreased := int64(math.Floor(float64(st.slots) * ac.DecreaseFactor))
		// 乘性降在槽位很少时可能一步都降不动（例如 2×0.5=1），
		// 而规范要求"降 1~2 个槽"。这里保证至少降 1。
		if decreased >= st.slots {
			decreased = st.slots - 1
		}
		decreased = clampSlots(decreased, localCfg)
		if decreased < st.slots {
			st.slots = decreased
			st.decreases++
			st.lastAdjustAt = now
			st.worsenStreak = 0
			st.setTransition(ControlTransitionDecrease, now)
		} else {
			st.setTransition(ControlTransitionHoldHysteresis, now)
		}
	case st.stableStreak >= ac.WorsenWindows && waiting <= 0:
		// 加性升（升要慢），且**必须队列为空**：队列非空说明还有积压没消化，
		// 此时加并发等于往一个已经满的管子里再灌。
		increased := clampSlots(st.slots+ac.IncreaseStep, localCfg)
		if increased > st.slots {
			st.slots = increased
			st.increases++
			st.lastAdjustAt = now
			st.stableStreak = 0
			st.setTransition(ControlTransitionIncrease, now)
		} else {
			// 已经在上界：不是"迟滞"，但也没有别的可选取值。
			st.setTransition(ControlTransitionHoldHysteresis, now)
		}
	default:
		// 迟滞：既没恶化到该降，也没稳定到该升（或队列非空）。
		st.setTransition(ControlTransitionHoldHysteresis, now)
	}

	out.Slots, out.InGuard, out.GuardReason = st.slots, st.inGuard, st.guardReason
	out.InAmpGuard, out.AmpReason = st.inAmpGuard, st.ampReason
	out.AmpKnee = ag.KneeInflight
	out.TransitionReason = st.lastTransition
	out.FloorShare = floorShareOf(st)
	return out
}

// clampSlots 把槽位限制在 [MinSlots, MaxSlots]。
func clampSlots(slots int64, ac AdaptiveConcurrencyConfig) int64 {
	if slots < ac.MinSlots {
		return ac.MinSlots
	}
	if slots > ac.MaxSlots {
		return ac.MaxSlots
	}
	return slots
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
