package routing

import (
	"fmt"
	"maas-smart-gateway/internal/registry"
	"time"
)

// ---------------------------------------------------------------- KV 压力

// kvPressureVerdict 判定某实例是否因 KV Cache 压力到临界值被硬过滤剔除。
//
// 语义与三级过载门的 KV 判据一致，但**判定对象不同**：过载门看的是
// "实例整体忙不忙"（四级状态机 + 多条件），本项只看 KV 这一个物理量，
// 并且只做一件事——到临界值就移出候选集。
//
// 无信号（后端不暴露 KV）时整条**跳过**：既不当成"满足"（那会让本项在
// 任何环境下都恒为剔除），也不当成 0（那会让它永不触发）。本机 Mock 正是
// 这种情况，因此默认配置下本项对 Mock 无影响。
//
// 迟滞状态由调用方在 advance 为 true 时写回（Explain 路径不推进）。
func (s *Scheduler) kvPressureVerdict(
	v registry.InstanceView,
	cfg CapacityConfig,
	advance bool,
) (FilterReason, string, bool) {
	usage, kvOK := s.kvUsageFor(v)
	if cfg.KVPressureThreshold <= 0 || !kvOK {
		return "", "", false
	}

	s.mu.Lock()
	st := s.capacityStateFor(v.ID)
	suppressed := st.kvSuppressed
	switch {
	case !suppressed && usage >= cfg.KVPressureThreshold:
		suppressed = true
		if advance {
			st.kvSuppressed = true
			st.kvSuppressedAt = time.Now()
		}
	case suppressed && usage < cfg.KVPressureExitThreshold:
		suppressed = false
		if advance {
			st.kvSuppressed = false
		}
	}
	s.mu.Unlock()

	if !suppressed {
		return "", "", false
	}
	return ReasonKVPressure, fmt.Sprintf(
		"KV Cache 压力 %.0f%% 已达临界值 %.0f%%（回落到 %.0f%% 以下才恢复）",
		usage*100, cfg.KVPressureThreshold*100, cfg.KVPressureExitThreshold*100), true
}

// kvPressurePenalty 返回 KV 压力的**软**惩罚系数（≥1）。
//
// 它只在压力低于硬阈值时起作用：越接近临界值，同样的 work/capacity 越贵。
// 无信号时返回**精确的 1.0**（常量），保证"没有 KV 信号"的部署
// （本机 Mock）分数与不引入本项时逐位一致。
func (s *Scheduler) kvPressurePenalty(v registry.InstanceView, cfg CapacityConfig) (float64, float64, bool) {
	usage, kvOK := s.kvUsageFor(v)
	if !kvOK || cfg.KVPressureThreshold <= 0 || cfg.KVPenaltySlope <= 0 {
		return 1.0, 0, false
	}
	ratio := usage / cfg.KVPressureThreshold
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	return 1.0 + cfg.KVPenaltySlope*ratio, ratio, true
}

// ---------------------------------------------------------------- 工作量与评分

// capacityWork 是 work_i 的三个分量及其合计。
type capacityWork struct {
	Running  float64
	Waiting  float64
	Tokens   float64
	Total    float64
	Capacity float64
	Score    float64

	TokensPerSecond float64
	CapacitySource  string
	CapacityStale   bool

	KVPenalty  float64
	KVRatio    float64
	KVValid    bool
	WaitingSrc string

	// ---- 扩展项的读数（供决策明细与指标）----
	//
	// 分开暴露的理由与 KV 惩罚相同：只看最终分无法区分"它被尾延迟罚了"
	// 还是"它被预测排队罚了"，而两者的处置不同（前者该查抖动，
	// 后者该削峰）。
	P95TPOTMS       float64
	PredictedWaitMS float64
	Uncertainty     float64
}

// waitingRequestsOf 取该实例的"等待中的请求数"。
//
// 两条来源，优先用后端自报：
//
//	backend queue depth（后端自报，有效时）
//	Concurrency − ActiveDecode（网关侧：已发出但还没收到首 Token 的请求数）
//
// 后一条为什么可以作为等待数的代理：请求在收到首 Token 之前，
// 要么在网关与后端的传输里，要么在后端的 prefill / 排队里——三者对
// "新请求还要等多久"的贡献方向完全一致。**这是网关侧唯一可观测的
// 等待量**，在本机 Mock 这种"后端不暴露任何队列指标"的环境里它是唯一
// 可用的一条。因此不能把它当成 0：那会让拥塞的实例看起来完全空闲。
func waitingRequestsOf(v registry.InstanceView) (float64, string) {
	if v.Signals.QueueDepthVal && v.Signals.QueueDepth >= 0 {
		return float64(v.Signals.QueueDepth), "backend"
	}
	w := v.Signals.Concurrency - v.Signals.ActiveDecode
	if w < 0 {
		w = 0
	}
	return float64(w), "gateway"
}

// capacityScoreOf 计算一个候选的 work / capacity × kv_pressure_penalty。
//
// 三个分量与 AIBrix 的 least-busy 同构，逐项对应本仓库可观测的量：
//
//	work_i     = running_requests_i
//	           + queue_weight × waiting_requests_i
//	           + token_weight × inflight_tokens_i / target_tokens
//	capacity_i = realtime_output_tokens_per_second_i
//	score_i    = work_i / capacity_i × kv_pressure_penalty_i
//
// **为什么要把"工作量"与"消化速度"分开**：加权成本把它们压进一个权重里，
// 于是"一个 8ms/Token 的实例上有 6 条流"与"一个 14ms/Token 的实例上有
// 6 条流"会被算成一样忙，而前者的剩余时间只有后者的 57%。分开之后，
// 同一个 work 在不同容量的实例上得到不同的分数，且不需要反复试权重。
//
// requiredTokens 只用于 ETA 分量（本次调用的计算量），不参与 work：
// work 描述的是"实例上已经有多少活"，把本次请求加进去会让所有候选
// 同时变大同一个数，排序不变而解释变模糊。
func (s *Scheduler) capacityScoreOf(
	v registry.InstanceView,
	stats registry.ClusterStats,
	cfg CapacityConfig,
	advance bool,
) capacityWork {
	now := time.Now()
	cap := s.capacityOf(v, stats, cfg, now, advance)

	running := float64(s.effectiveInflight(v))
	waiting, waitingSrc := waitingRequestsOf(v)
	tokens := float64(s.effectiveTokensInflight(v))

	target := cfg.TargetTokens
	if target <= 0 {
		target = DefaultCapacityTargetTokens
	}
	work := running + cfg.QueueWeight*waiting + cfg.TokenWeight*tokens/target
	if work < 0 {
		work = 0
	}
	throughput := cap.TokensPerSecond
	if throughput <= 0 {
		throughput = DefaultCapacityMinThroughput
	}
	penalty, kvRatio, kvValid := s.kvPressurePenalty(v, cfg)

	// ---- 扩展项（三项默认权重均为 0 ⇒ 关闭时贡献精确为 0）----
	//
	// 每一项都归一化到与 work/capacity 可比较的量级（理由见
	// CapacityConfig 的说明）：不归一化时"排队等待（毫秒，10^3 量级）"
	// 会把其余因子全部压死，权重失去可调性。
	p95Ref := cfg.P95TPOTNormalizeMS
	if p95Ref <= 0 {
		p95Ref = DefaultP95TPOTNormalizeMS
	}
	waitRef := cfg.QueueWaitNormalizeMS
	if waitRef <= 0 {
		waitRef = DefaultQueueWaitNormalizeMS
	}
	p95TPOT := percentileOf(v.Signals.RecentTPOTMS, 0.95)
	p95Term := cfg.BetaP95TPOT * (p95TPOT / p95Ref)

	// 预测排队等待 = "把该实例上剩余的在途 Token 串行做完要多久"。
	// 与 ETA 的排队项同一个量（tokens_inflight × TPOT），只是这里用
	// 实时吞吐来表达，因此它与 capacity 同源自洽。
	predictedWaitMS := tokens / throughput * 1000.0
	waitTerm := cfg.GammaQueueWait * (predictedWaitMS / waitRef)

	uncertainty := uncertaintyPenalty(cap.Source, cfg.UncertaintyWeight)

	return capacityWork{
		Running:         running,
		Waiting:         waiting,
		Tokens:          tokens,
		Total:           work,
		Capacity:        throughput,
		Score:           work/throughput*penalty + p95Term + waitTerm + uncertainty,
		TokensPerSecond: throughput,
		CapacitySource:  cap.Source,
		CapacityStale:   cap.Stale,
		KVPenalty:       penalty,
		KVRatio:         kvRatio,
		KVValid:         kvValid,
		WaitingSrc:      waitingSrc,
		P95TPOTMS:       p95TPOT,
		PredictedWaitMS: predictedWaitMS,
		Uncertainty:     uncertainty,
	}
}

// CapacitySnapshot 返回各实例当前的实时吞吐估计，供诊断与测试观察。
//
// 暴露它的理由与 ReservedSnapshot / TokenBucketSnapshot 相同：吞吐是
// "带记忆的乐观状态"，一旦某条路径算错（EWMA 未推进、回退路径走错），
// 症状是"选点系统性地偏向某一台"——把它读出来，这类问题就从
// "看不见"变成"一眼可见"。
func (s *Scheduler) CapacitySnapshot() map[string]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]float64, len(s.capacity))
	for id, st := range s.capacity {
		if st.valid {
			out[id] = st.tokensPerSecond
		}
	}
	return out
}

// CapacitySourceSnapshot 返回各实例吞吐估计的来源（fresh / last / cluster / min）。
//
// 与 CapacitySnapshot 配对：只看数值无法回答"这个数是实测的还是兜底的"，
// 而两者的可信度完全不同——兜底值参与排序时应当被报告单独说明。
func (s *Scheduler) CapacitySourceSnapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.capacity))
	now := time.Now()
	for id, st := range s.capacity {
		if !st.valid {
			out[id] = "none"
			continue
		}
		if age := now.Sub(st.updatedAt); s.cfg.Capacity.ThroughputTTLMS > 0 &&
			age > time.Duration(s.cfg.Capacity.ThroughputTTLMS)*time.Millisecond {
			out[id] = "stale"
			continue
		}
		out[id] = "fresh"
	}
	return out
}
