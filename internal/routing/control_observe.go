// 模块边界声明
// 职责 推进控制闭环、并发预算和状态转换。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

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
