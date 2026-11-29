// 模块边界声明
// 职责 准入、队列、公平份额及前缀诊断快照。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"

	"maas-smart-gateway/internal/routing"
)

// admissionSnapshot 汇总网关准入的生效预算与各实例当前读数。
func (s *Server) admissionSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.AdmissionConfig()
	if !cfg.Enabled {
		return map[string]any{"enabled": false}
	}
	obs := s.sched.AdmissionSnapshot()
	instances := make(map[string]any, len(obs))
	for id, o := range obs {
		b := cfg.BudgetFor(id)
		instances[id] = map[string]any{
			"waiting_requests":  o.WaitingRequests,
			"inflight_tokens":   o.InflightTokens,
			"decode_streams":    o.DecodeStreams,
			"max_waiting":       b.MaxWaitingRequests,
			"max_tokens":        b.MaxInflightTokens,
			"max_streams":       b.MaxDecodeStreams,
			"queue_gate_closed": b.MaxWaitingRequests > 0 && o.WaitingRequests >= b.MaxWaitingRequests,
			"cap_gate_closed": (b.MaxInflightTokens > 0 && o.InflightTokens >= b.MaxInflightTokens) ||
				(b.MaxDecodeStreams > 0 && o.DecodeStreams >= b.MaxDecodeStreams),
		}
	}
	return map[string]any{
		"enabled":   true,
		"fallback":  cfg.Fallback,
		"default":   cfg.Default,
		"instances": instances,
	}
}

// fairShareSnapshot 汇总按档公平调度的赤字与派发次数。
func (s *Server) fairShareSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	if !s.sched.FairShareEnabled() {
		return map[string]any{"enabled": false}
	}
	return map[string]any{
		"enabled": true,
		"deficit": s.sched.FairShareSnapshot(),
		"granted": s.sched.FairShareGranted(),
	}
}

// queueSnapshot 汇总网关等待队列的实时状态，供诊断接口与测试观察。
//
// 队列未启用时返回 `{"enabled": false}`：写一组 0 会让人以为
// "队列开着且一切空闲"，而实际情况是这一层根本没在工作
// （与 instance_overload_state 未启用时不写入是同一条约定）。
func (s *Server) queueSnapshot() map[string]any {
	var queue *routing.Queue
	if s.sched != nil {
		queue = s.sched.Queue()
	}
	if queue == nil || !queue.Enabled() {
		view := map[string]any{"enabled": false}
		s.addQueueSLOView(view, queue)
		return view
	}
	st := queue.Stats()
	cfg := queue.Config()
	// `release_wakeups` 原样给出 M7 的**六个键**（两档 × 合并/独立 + 无档位 × 合并/独立）。
	//
	// 为什么必须把原始表暴露出来：M2 的 `routecache_capacity_release_wakeups_total`
	// 只有 `short` / `long` 两个 lane 标签值（标签枚举是 Grafana 红线），
	// 因此 `unspecified` 档的唤醒**进不了指标**，那个家族是唤醒数的**下界**。
	// 没有这里这张表，"下界差了多少"在运行时就无法回答——而"差多少"决定了
	// 下界还能不能当总数用。`release_wakeups_unspecified_total` 直接给出该差值。
	wakeups := st.ReleaseWakeups
	unspecified := wakeups[routing.ReleaseWakeupKey(routing.LaneUnspecified, false)] +
		wakeups[routing.ReleaseWakeupKey(routing.LaneUnspecified, true)]
	view := map[string]any{
		"enabled":           true,
		"short_depth":       st.ShortDepth,
		"long_depth":        st.LongDepth,
		"granted":           st.Granted,
		"short_granted":     st.ShortGranted,
		"long_granted":      st.LongGranted,
		"rejected_full":     st.RejectedFull,
		"canceled":          st.Canceled,
		"release_events":    st.ReleaseEvents,
		"release_coalesced": st.ReleaseCoalesced,
		"release_wakeups":   wakeups,
		// 指标面上**丢弃**的那部分（无档位唤醒）：非零即说明下界的缺口有多大。
		"release_wakeups_unspecified_total": unspecified,
		"short_capacity":                    cfg.ShortCapacity,
		"long_capacity":                     cfg.LongCapacity,
		"long_share":                        cfg.LongReservedShare,
		"max_wait_ms":                       cfg.MaxWaitMS,
		"retry_interval_ms":                 cfg.RetryIntervalMS,
		"token_rate":                        cfg.TokenRatePerInstance,
		"token_burst":                       cfg.TokenBurstPerInstance,
	}
	s.addQueueSLOView(view, queue)
	return view
}

// controlView 是 `/debug/instances` 的守卫/控制器可解释面（**纯新增**）。
//
// 它存在的理由是四个在别处无法回答的问题：
//
//	① 保护态**为什么出不来**？        → RatioFloor / EffectiveRecover / GuardStall
//	② 恢复条件到底**可不可达**？      → RecoveryReach / GuardCrossUnit
//	③ 槽位是不是被长期钉在下界？      → FloorShare / FloorSamples
//	④ 每一次迁移**是谁干的**？        → TransitionReason + GuardState 的组合
//
// 字段名与取值遵循 B15 共享接口冻结 §5：`guard_state` ∈
// `normal` / `tail_guard` / `amp_guard`，`transition_reason` ∈ 冻结枚举，
// 四元组 `guard_state` / `transition_reason` / `sample_count` /
// `baseline_age_ms` 在实例对象上**平级**暴露（这里再给一份便于整体读取）。
type controlView struct {
	Slots            int64   `json:"slots"`
	GuardState       string  `json:"guard_state"`
	TransitionReason string  `json:"transition_reason"`
	SampleCount      int     `json:"sample_count"`
	BaselineAgeMS    float64 `json:"baseline_age_ms"`
	InGuard          bool    `json:"in_guard"`
	GuardReason      string  `json:"guard_reason,omitempty"`
	GuardEntries     int64   `json:"guard_entries"`
	GuardExits       int64   `json:"guard_exits"`
	Decreases        int64   `json:"decreases"`
	Increases        int64   `json:"increases"`
	WorsenStreak     int     `json:"worsen_streak"`
	StableStreak     int     `json:"stable_streak"`
	LastTailMS       float64 `json:"last_tail_ms"`
	LastBaselineMS   float64 `json:"last_baseline_ms"`
	// FloorShare 是槽位处于下界的样本占比——"slots==1 长期占比接近 100%"
	// 这条禁令的**可断言判据**。
	FloorSamples int64   `json:"floor_samples"`
	FloorShare   float64 `json:"floor_share"`
	// WorsenSamples 是最近一次判定背后的有效样本数（"样本不足不降槽位"）。
	WorsenSamples int `json:"reading_samples"`
	// RatioFloor 是最近一次保护期内观测到的最小比值（0 = 未进入过保护）。
	RatioFloor float64 `json:"ratio_floor"`
	// GuardStall 是"比值下界连续多少个有效窗口未刷新"。
	GuardStall int `json:"guard_stall_windows"`
	// GuardCrossUnit 表示分子与分母口径不同（块口径分子 / Token 口径基线），
	// 即恢复条件**可能**不可达的先验标记。
	GuardCrossUnit bool `json:"guard_cross_unit"`
	// EffectiveRecover 是本次生效的恢复阈值。
	EffectiveRecover float64 `json:"effective_recovery_ratio"`
	// RecoveryReach 为 true 表示**已经观测到**满足恢复阈值的比值，
	// 即比值路径在本次保护期内确实可达（不是"应该可以"）。
	RecoveryReach bool `json:"recovery_reachable"`

	InAmpGuard   bool   `json:"in_amp_guard"`
	AmpReason    string `json:"amp_reason,omitempty"`
	AmpEntries   int64  `json:"amp_entries"`
	AmpExits     int64  `json:"amp_exits"`
	AmpDecreases int64  `json:"amp_decreases"`
	AmpIncreases int64  `json:"amp_increases"`
	AmpKnee      int64  `json:"amp_knee"`
}

// prefixJointView 是 `/debug/instances` 的「前缀缓存 × 负载」联合决策面
// （**纯新增**）。
//
// 它必须同时给出**收益**与**代价**，否则"亲和到底划不划算"无法回答：
// 只看命中的 token 数会把亲和永远说成好事，只看看压力会把亲和永远说成坏事。
type prefixJointView struct {
	// HitTokens 是最近区间**实际命中**的前缀 token 数（来自后端自报计数器）。
	HitTokens      int64 `json:"hit_tokens"`
	HitTokensTotal int64 `json:"hit_tokens_total"`
	// SavingMS 是命中折算出的 prefill 节省（毫秒）。
	SavingMS float64 `json:"prefix_saving_ms"`
	// DecodePressureMS 是同口径的 decode 压力（毫秒）。
	DecodePressureMS float64 `json:"decode_pressure_ms"`
	// SavingPressureRatio 是二者之比：≥1 表示"这笔亲和划算"。
	SavingPressureRatio float64 `json:"prefix_saving_pressure_ratio"`
	RatioValid          bool    `json:"ratio_valid"`
	Samples             int64   `json:"samples"`
	TrackedPrefixes     int     `json:"tracked_prefixes"`
	// MaxShare 是该实例在所有被跟踪前缀上的最大份额；
	// MaxSharePrefix 是它的**脱敏短哈希**（前 8 位，不进标签）。
	MaxShare       float64 `json:"max_prefix_share"`
	MaxSharePrefix string  `json:"max_prefix_share_key,omitempty"`
	// HotShareFactor 是热点前缀**软归属**系数的最小值（1 = 未超份额上限）；
	// HotSharePrefix 是产生该最小系数的前缀短哈希。
	HotShareFactor float64 `json:"affinity_hot_share_factor"`
	HotSharePrefix string  `json:"hot_share_prefix_key,omitempty"`
	// BenefitSoftened 是"收益闸"累计生效次数。
	BenefitSoftened int64 `json:"affinity_benefit_softened_total"`
}

// handleDebugInstances 暴露所有后端实例的实时状态。
//
// 为什么需要这个接口：调度决策依赖显存、并发、EWMA TTFT、队列、错误率等多项
// 信号，若无从查看，出问题时只能靠猜。演示与答辩时，这个接口能直接展示
// "网关看到了什么、据此做了什么"，也是故障演练的观测入口。
//
// 需要鉴权：实例地址属于内部拓扑信息，不应匿名暴露。
// structToJSONMap 把一个响应结构体转成 map，**数字保持字面量精度**。
//
// `/debug/instances?explain=` 的候选行现在由"原结构体 + 新增键"合成。
// 直接手写一个 map 会带来两个风险：漏写一个既有键（静默破坏向后兼容）、
// 以及 int64 经 float64 往返丢精度（超过 2^53 的计数会被改写）。
// `UseNumber` 让解码结果是 `json.Number`（原样字面量），
// 因此再序列化时**逐位不变**。
func structToJSONMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	out := map[string]any{}
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// m7ProjectionAvailable 报告冻结 §2 的字段是否已在 M7 侧落地。
//
// 它存在的理由是可判定性：消费者看到 `?explain=` 里没有
// `predicted_ttft_ms` 时，必须能区分两种完全不同的原因——
//
//	可用性为 false ⇒ 合并顺序还没走到 M7（先 M7 后 M11）
//	可用性为 true 而某个候选缺键 ⇒ 这一次这个候选真的没有该值
//
// 没有这个自述字段时，两者在响应里长得一模一样。
func m7ProjectionAvailable(bs []routing.ScoreBreakdown) bool {
	for i := range bs {
		if _, ok := resolveBinding(m7DecisionBindings[0], &bs[i]); ok {
			return true
		}
	}
	return false
}
