// 模块边界声明
// 职责 路由、准入、排队与控制器指标。
// 接口文档 docs/interfaces/metrics.md

package metrics

import (
	"time"
)

// RecordRouteDecision 记录一次调度决策。
func (m *Metrics) RecordRouteDecision(model, backendID, strategy string, cost float64) {
	if m == nil {
		return
	}
	m.RouteDecisions.WithLabelValues(model, backendID, strategy).Inc()
	m.RouteCost.WithLabelValues(model).Observe(cost)
}

// RecordOutputClassDecision 记录一次按输出长度档位归属的调度决策。
//
// class 取 M7 的 `OutputClass.String()`（short / medium / long / xlong）。
// 分池关闭时 M11 也会调用它：档位是一次纯分类，与"分池开没开"无关，
// 而"开启前后的按档路由分布"必须来自同一个口径才可比。
func (m *Metrics) RecordOutputClassDecision(model, backendID, class string) {
	if m == nil || class == "" {
		return
	}
	m.OutputClassDecisions.WithLabelValues(model, backendID, class).Inc()
}

// RecordAffinity 记录亲和度与门控系数。
func (m *Metrics) RecordAffinity(model string, raw, gate float64) {
	if m == nil {
		return
	}
	m.AffinityRaw.WithLabelValues(model).Observe(raw)
	m.AffinityGate.WithLabelValues(model).Observe(gate)
}

// RecordRejection 记录一次**实例级硬过滤**剔除。
//
// **instance 标签的语义是实例 ID，且只有实例 ID**。这一点是本次修正的
// 核心：此前网关级的拒绝（"该模型下所有实例都忙"）也被写进了这个指标、
// 而传进来的却是**模型名**，于是同一个标签里混装了两种语义，
// 按 instance 聚合时会把一个模型名当成一个后端实例。
//
// 网关级的拒绝现在走 `RecordGatewayGateRejected`（不同的指标、不同的
// 标签集），因此这条边界对调用方也是可见的。
func (m *Metrics) RecordRejection(instance, reason string) {
	if m == nil {
		return
	}
	m.BackendRejected.WithLabelValues(instance, reason).Inc()
}

// RecordAdmissionGate 记录一次准入门的剔除（改造 2）。
//
//	gate       `queue`（等待队列已达上限）/ `capacity`（容量预算已满）
//	dimension  被突破的预算维度：`waiting_requests` / `inflight_tokens` /
//	           `decode_streams`
//
// 两个标签都为空时不写入（缺少归因维度的样本只会污染基数）。
func (m *Metrics) RecordAdmissionGate(instance, gate, dimension string) {
	if m == nil || instance == "" || gate == "" {
		return
	}
	m.AdmissionGate.WithLabelValues(instance, gate, dimension).Inc()
}

// RecordAdmissionReserveRejected 记录一次**原子预留失败**（计量缺陷修复）。
//
// 此前 `tryReserve` 的三种失败（并发满 / Token 预算满 / Token 速率满）
// 在"全部候选都预留失败"这条路径上**不计入任何指标**：那条路径直接返回
// ErrAllAtCapacity，既不记录决策指标，也没有别的地方会统计它。
// 也就是说整类拒绝在指标上是不可见的——它只出现在访问日志的一段文本里。
//
// 与 RecordRejection 分开的理由：硬过滤剔除是"读判定"，预留失败是"写判定"，
// 后者发生在打分与排序之后，两者的成因与处置都不同（前者调配置或换实例，
// 后者说明这批并发决策之间互相抢了名额）。
func (m *Metrics) RecordAdmissionReserveRejected(instance, reason string) {
	if m == nil || instance == "" {
		return
	}
	m.AdmissionReserve.WithLabelValues(instance, reason).Inc()
}

// RecordGatewayGateRejected 记录一次**网关级**（非实例级）拒绝。
//
// 用途：`ErrAllAtCapacity` / 网关排队超时这类"整个模型下没有可用容量"的
// 拒绝。它们没有可归因的单个实例，因此 instance 维度在这里没有意义——
// 硬塞进 `backend_rejected_total{instance=...}` 会把模型名写成实例 ID，
// 这正是本次修正掉的缺陷。
//
// model 为空时不写入；reason 由调用方给出稳定的短标签值。
func (m *Metrics) RecordGatewayGateRejected(model, reason string) {
	if m == nil || model == "" || reason == "" {
		return
	}
	m.GatewayGateRejected.WithLabelValues(model, reason).Inc()
}

// ObserveDecode 已被 ObserveDecodeObservation 取代，**方法本身已删除**。
//
// 删除的理由（B15 冻结 §1 的硬规则）：它内部自己做了一次
// `decodeMS / (completionTokens-1)`，而合并审查的判据是
// **"仓库里是否还存在第二处 `DecodeMS /` 或 `/ (completionTokens-1)`"**。
// 只要它还在，同一物理量就有两个计算点，两条观测面必然悄悄漂移——
// 这正是本仓库在 TPOT 上反复避免过的那类缺陷。
//
// 现在的唯一路径是：M11 在流式收尾构造**一个** DecodeObservation，
// 由 ObserveDecodeObservation 用**同一个对象**写两个直方图。
// 既有的 `decode_seconds` / `decode_tpot_seconds` 的名字、标签与数值语义
// **一字未改**（分桶、单位、写入条件全部保持）。
//
// 见 docs/interfaces/metrics.md 的变更记录（接口变更条目）。

// RecordAffinityOverride 记录一次「动态覆盖前缀亲和」的判定结果（第 5 项方案）。
//
// mode 取 M7 的亲和覆盖模式常量（keep / reduce / break / overload / no_signal），
// factor 是本次生效的 TPOT 过载保护系数（0~1）。
//
// **这一对指标是「前缀命中收益」与「TPOT 过载保护」分开呈现的落点**：
// `affinity_override_total{mode="keep"}` 与 `{mode="reduce"|"break"|"overload"}`
// 的比值直接回答"亲和收益有多少被让给了负载保护"，
// `affinity_override_factor` 的分布回答"让出去多少"。
// mode 为空串时**不写入**：无判定可归属，写一个空标签值会污染基数
// （与 RecordOutputClassDecision 的处理一致）。
func (m *Metrics) RecordAffinityOverride(model, mode string, factor float64) {
	if m == nil || mode == "" {
		return
	}
	m.AffinityOverride.WithLabelValues(model, mode).Inc()
	m.AffinityOverrideFactor.WithLabelValues(model).Observe(factor)
}

// ObserveQueueWait 记录一次网关排队等待的时长（第 6 项方案）。
//
// class 取 M7 的输出档位名（short/medium/long/xlong），为空时不写入。
// 单位换算在这里完成（秒），与 M2 的直方图秒制约定一致。
func (m *Metrics) ObserveQueueWait(model, class string, d time.Duration) {
	if m == nil || class == "" || d <= 0 {
		return
	}
	m.QueueWaitSeconds.WithLabelValues(model, class).Observe(d.Seconds())
}

// RecordQueueRejected 记录一次排队拒绝（第 6 项方案）。
//
// reason 的取值与 HTTP 语义一一对应，必须分开统计：
//
//	queue_full    等待队列已满 → 429（限流：客户端退避可恢复）
//	wait_timeout  等待超过上限 → 503（过载：后端确实腾不出容量）
//	closed        网关退出中   → 503
//
// 合并成一个值会让"该调客户端配额还是该扩后端容量"无法从指标上回答。
func (m *Metrics) RecordQueueRejected(model, class, reason string) {
	if m == nil || reason == "" {
		return
	}
	m.QueueRejected.WithLabelValues(model, class, reason).Inc()
}

// SetQueueDepth 刷新等待队列的深度（Gauge）。
func (m *Metrics) SetQueueDepth(class string, depth int) {
	if m == nil || class == "" {
		return
	}
	m.QueueDepth.WithLabelValues(class).Set(float64(depth))
}

// RecordPredictedBackend 记录一次**评分首选**（未经 tie / DRR / 回退改写）。
//
// predicted 为空时不写：没有评分结果可归因（例如回退路径直接把请求放行）。
func (m *Metrics) RecordPredictedBackend(model, predicted string) {
	if m == nil || predicted == "" {
		return
	}
	m.PredictedBackend.WithLabelValues(model, predicted).Inc()
}

// 决策改写原因的标签取值（`routecache_decision_redirect_total{reason}`）。
const (
	// RedirectTieBreak 是 tie 打散（分差在 epsilon 内按优势加权随机）。
	RedirectTieBreak = "tie_break"
	// RedirectFairShare 是 DRR 份额约束把首选改到额度更足的候选上。
	RedirectFairShare = "fair_share"
	// RedirectFallback 是准入门回退放行（首选根本不存在）。
	RedirectFallback = "fallback"
	// RedirectReserveRetry 是首选原子预留失败、退到次优候选。
	RedirectReserveRetry = "reserve_retry"
)

// RecordDecisionRedirect 记录一次"实际派发对象 != 评分首选"及其原因。
func (m *Metrics) RecordDecisionRedirect(model, reason string) {
	if m == nil || reason == "" {
		return
	}
	m.DecisionRedirect.WithLabelValues(model, reason).Inc()
}

// ObservePredictedEta 记录选中候选的预计完成时间（秒）。
func (m *Metrics) ObservePredictedEta(model, strategy string, seconds float64) {
	if m == nil || strategy == "" || seconds <= 0 {
		return
	}
	m.PredictedEta.WithLabelValues(model, strategy).Observe(seconds)
}

// ObservePredictedWait 记录容量感知模式下选中候选的预计排队等待（秒）。
func (m *Metrics) ObservePredictedWait(model, class string, seconds float64) {
	if m == nil || class == "" || seconds < 0 {
		return
	}
	m.PredictedWait.WithLabelValues(model, class).Observe(seconds)
}

// SetControlState 写某实例的控制器状态（槽位 + 两个守卫）。
//
// 三件事一次写入而不是三个方法：它们来自**同一次 ControlSnapshot 读取**，
// 分开写会让"槽位是 2 且不在任何守卫态"这种不可能的组合短暂出现在看板上，
// 而复现时又对不上。
//
// slots <= 0 表示控制器未启用，此时**不写槽位**（保留上次值）；
// 守卫的有效性由调用方通过 tailGuardValid / ampGuardValid 决定。
func (m *Metrics) SetControlState(
	instance, model string,
	slots int64,
	tailGuard, tailGuardValid bool,
	ampGuard, ampGuardValid bool,
) {
	if m == nil || instance == "" {
		return
	}
	if slots > 0 {
		m.InstanceAdaptiveSlots.WithLabelValues(instance, model).Set(float64(slots))
	}
	if tailGuardValid {
		m.InstanceTailGuardState.WithLabelValues(instance, model).Set(boolFloat(tailGuard))
	}
	if ampGuardValid {
		m.InstanceAmpGuardState.WithLabelValues(instance, model).Set(boolFloat(ampGuard))
	}
}

// 守卫名与迁移事件的标签取值（`routecache_guard_transitions_total`）。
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

// RecordGuardTransition 记录一次守卫状态迁移或槽位调整。
func (m *Metrics) RecordGuardTransition(instance, model, guard, event string) {
	if m == nil || instance == "" || guard == "" || event == "" {
		return
	}
	m.GuardTransitions.WithLabelValues(instance, model, guard, event).Inc()
}

// RecordSchedulerFallback 记录一次调度器回退（原因见 reason 的取值约定）。
func (m *Metrics) RecordSchedulerFallback(model, reason string) {
	if m == nil || reason == "" {
		return
	}
	m.SchedulerFallback.WithLabelValues(model, reason).Inc()
}

// RecordKVCapacityRejected 记录一次因 KV 压力被剔除（独立指标）。
//
// **与 backend_rejected_total 双写**：后者继续保留同一事实
// （reason = `KV 压力已达临界值`），因此它的取值集合**没有变化**，
// 既有看板与告警不受影响；本指标只是把同一条事实提升为可独立查询的
// 时间序列。这一处理方式与 admission_gate_total 完全一致。
func (m *Metrics) RecordKVCapacityRejected(instance string) {
	if m == nil || instance == "" {
		return
	}
	m.KVCapacityRejected.WithLabelValues(instance).Inc()
}

// SetInstanceCapacitySource 写吞吐估计的来源（1 = 生效）。
//
// 四个来源**同时只有一个为 1**，其余为 0：由调用方逐个写入，
// 这样查询侧不需要"找出缺失的那一个标签值"就能判断当前来源。
func (m *Metrics) SetInstanceCapacitySource(instance, model, source string) {
	if m == nil || instance == "" || source == "" {
		return
	}
	m.InstanceCapacitySource.WithLabelValues(instance, model, source).Set(1)
}

// ClearInstanceCapacitySources 把某实例除 current 之外的来源清零。
//
// 没有它时，一次来源切换会在看板上留下两条同时为 1 的时间序列
// （旧来源永远不会自己归零），而"当前用的是哪个"就再也读不出来。
func (m *Metrics) ClearInstanceCapacitySources(instance, model string, sources []string, current string) {
	if m == nil || instance == "" {
		return
	}
	for _, s := range sources {
		if s == current {
			continue
		}
		m.InstanceCapacitySource.WithLabelValues(instance, model, s).Set(0)
	}
}

// boolLabel 把布尔值转为标签字符串。
func boolLabel(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// boolFloat 把布尔值转为 0/1。
func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
