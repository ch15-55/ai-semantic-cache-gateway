// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 「预计完成时间」调度模式与「三级过载门」。前者把实例的剩余 Token
//       工作量换算成时间并选最短者；后者把"少选"升级为"禁止选"。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 阈值一律来自 Config（M0）；本文件不读注册中心的非导出状态。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 三级过载门

// OverloadState 是一个实例的准入状态。
//
// 加权评分只能"少选"一个实例，不能"禁止选"它：只要它的成本分仍是全场最低，
// 流量终究会灌进去。三级状态把这件事变成硬约束。
//
// 状态取值与语义：
//
//	OverloadNormal     正常参与路由
//	OverloadCongested  只接短请求（预计输出 ≤ CongestedMaxOutputTokens）
//	OverloadOverloaded 暂时不接收新的生成请求
type OverloadState int

const (
	// OverloadNormal 正常参与路由。
	OverloadNormal OverloadState = iota
	// OverloadCongested 拥塞：只接短请求。
	OverloadCongested
	// OverloadOverloaded 过载：暂时不接收新请求。
	OverloadOverloaded
)

// String 返回可读名，用于日志、诊断接口与指标标签。
func (s OverloadState) String() string {
	switch s {
	case OverloadCongested:
		return "congested"
	case OverloadOverloaded:
		return "overloaded"
	default:
		return "normal"
	}
}

// StateCode 返回稳定的枚举数值，供 M2 的 Gauge 使用。
//
// 与 BreakerState 的处理方式一致：指标里放数字而不是字符串，
// 看板用映射表解释。0 正常 / 1 拥塞 / 2 过载。
func (s OverloadState) StateCode() int {
	switch s {
	case OverloadCongested:
		return 1
	case OverloadOverloaded:
		return 2
	default:
		return 0
	}
}

// OverloadConfig 是三级过载门的阈值配置，全部来自 M0。
//
// **每一级都成对给出进入与恢复阈值**。少了一半会让实例在阈值附近反复切换：
// 一个实例在 80% 附近抖动时，每一批请求都会看到不同的状态，
// 表现为流量在实例之间来回跳、P99 反而变差。
type OverloadConfig struct {
	// Enabled 是总开关。默认关闭：不开启时调度行为与引入它之前逐位一致。
	Enabled bool

	// TokenBudgetPerInstance 是单实例 tokens_inflight 预算（Token 数）。
	// 0 表示不限制。
	TokenBudgetPerInstance int64

	// EnterRatio / ExitRatio 是"过载"级相对预算的进入 / 恢复比例。
	EnterRatio float64
	ExitRatio  float64
	// CongestEnterRatio / CongestExitRatio 是"拥塞"级的进入 / 恢复比例。
	CongestEnterRatio float64
	CongestExitRatio  float64

	// CongestedMaxOutputTokens 是拥塞态允许接入的最大预计输出长度（Token 数）。
	CongestedMaxOutputTokens int

	// DecodeQueueThreshold 是 decode 队列深度的过载阈值（后端自报信号）。
	DecodeQueueThreshold int64

	// TPOTMedianRatio / TPOTMedianExitRatio 是瞬时 TPOT 相对集群中位数的
	// 进入 / 恢复倍数。
	TPOTMedianRatio     float64
	TPOTMedianExitRatio float64
	// TPOTWorsenWindows 是"连续多个窗口 TPOT 恶化"的窗口数。
	TPOTWorsenWindows int

	// KVCacheThreshold / KVCacheExitRatio 是 KV Cache 使用率的进入 / 恢复阈值。
	KVCacheThreshold float64
	KVCacheExitRatio float64
}

// DefaultOverloadConfig 返回三级过载门的默认阈值。
//
// 默认值的方向都是"保守"：进入阈值偏高、恢复阈值明显更低，
// 宁可少触发一次过载门，也不要把一个其实还能工作的实例摘掉——
// 后者会把本可以服务的请求变成 503。
func DefaultOverloadConfig() OverloadConfig {
	return OverloadConfig{
		Enabled: false,

		// 16384 Token ≈ 64 并发 × 256 输出，与默认并发上限同量级。
		TokenBudgetPerInstance: 16384,

		// 迟滞：进入 80%、恢复 60%。
		EnterRatio: 0.80,
		ExitRatio:  0.60,
		// 拥塞级的迟滞：进入 50%、恢复 35%。
		CongestEnterRatio: 0.50,
		CongestExitRatio:  0.35,

		// 256 与 collector.long_output_tokens 的默认值一致：
		// "短请求"的定义与既有"长请求占比"信号的口径对齐，
		// 避免同一个系统里出现两个互相矛盾的"长"。
		CongestedMaxOutputTokens: 256,

		DecodeQueueThreshold: 16,

		TPOTMedianRatio:     1.50,
		TPOTMedianExitRatio: 1.20,
		TPOTWorsenWindows:   3,

		KVCacheThreshold: 0.90,
		KVCacheExitRatio: 0.70,
	}
}

// overloadRecord 是一个实例的过载状态机记录。
type overloadRecord struct {
	state OverloadState
	// transitions 累计状态切换次数，供测试断言"阈值附近不反复切换"。
	// 把它暴露出来而不是只靠外部观测，是因为抖动在状态值上可能看不出来
	// （两次采样恰好都在同一状态），但在切换次数上一定看得见。
	transitions int64
	updatedAt   time.Time
}

// overloadSignals 是一次过载判定用到的原始量，回填进 ScoreBreakdown 供解释。
type overloadSignals struct {
	TokenRatio      float64
	TokensInflight  int64
	InstantTPOTMS   float64
	TPOTValid       bool
	MedianTPOTMS    float64
	WorsenStreak    int
	WorsenWindows   int
	KVCacheUsage    float64
	KVCacheValid    bool
	DecodeQueue     int64
	DecodeQueueVal  bool
	Budget          int64
	OverloadOver    bool
	OverloadExitOK  bool
	CongestOver     bool
	CongestExitOK   bool
	CongestedOutput int
}

// updateOverloadState 推进某实例的过载状态机并返回新的状态。
//
// 判定顺序（关键，不能反）：
//
//	当前 normal    → 满足过载条件则跳到 overloaded；否则满足拥塞条件则到 congested
//	当前 congested → 满足过载条件则升到 overloaded；全部拥塞条件回落才回 normal
//	当前 overloaded→ 只有全部过载条件都回落到恢复阈值以下才降为 congested
//
// 过载态**不能一步回到 normal**：中间必须经过 congested 再判定一轮。
// 少了这一步，一个刚从过载里出来的实例会在下一批请求里立刻被灌满，
// 然后再次过载——形成周期性的"过载↔正常"翻转，比一直过载更难排查。
func (s *Scheduler) updateOverloadState(instanceID string, sig overloadSignals) OverloadState {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.overload == nil {
		s.overload = make(map[string]*overloadRecord, 4)
	}
	rec, ok := s.overload[instanceID]
	if !ok {
		// 首次见到该实例：初始状态由当前信号决定，不假定它是正常的。
		// 冷启动时假定正常会让一批请求先灌进去再被过载门拦住。
		rec = &overloadRecord{state: OverloadNormal}
		s.overload[instanceID] = rec
	}

	next := rec.state
	switch rec.state {
	case OverloadNormal:
		if sig.OverloadOver {
			next = OverloadOverloaded
		} else if sig.CongestOver {
			next = OverloadCongested
		}
	case OverloadCongested:
		if sig.OverloadOver {
			next = OverloadOverloaded
		} else if sig.CongestExitOK {
			next = OverloadNormal
		}
	case OverloadOverloaded:
		if sig.OverloadExitOK {
			next = OverloadCongested
		}
	}

	if next != rec.state {
		rec.transitions++
		rec.state = next
	}
	rec.updatedAt = time.Now()
	return rec.state
}

// OverloadSnapshot 返回各实例当前的过载状态，供 M11 推指标与诊断接口展示。
//
// 与 ReservedSnapshot 同一用途：过载门是"少接流量"的硬约束，一旦它因为
// 判定口径出错而长期生效，实例会看起来"永远在过载"——
// 把这个状态暴露出来，这类问题就从"看不见"变成"一眼可见"。
func (s *Scheduler) OverloadSnapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.overload))
	for id, rec := range s.overload {
		out[id] = rec.state.String()
	}
	return out
}

// OverloadTransitionCount 返回某实例的状态切换次数，供测试与诊断使用。
func (s *Scheduler) OverloadTransitionCount(instanceID string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.overload[instanceID]; ok {
		return rec.transitions
	}
	return 0
}

// ReservedTokens 返回全部实例当前预占的 Token 工作量之和。
//
// 与 TotalReserved（并发名额）配对存在：Token 预算的溢出与并发名额的泄漏
// 是两类不同的事故，只看其中一个会把排查方向带偏。
func (s *Scheduler) ReservedTokens() int64 {
	var total int64
	for i := range s.reservations {
		if snapshot := s.reservations[i].reservations.Load(); snapshot != nil {
			for _, r := range *snapshot {
				total += r.tokens
			}
		}
	}
	return total
}

// ---------- 判定输入 ----------

// effectiveTokensInflight 返回"实时 Token 工作量 + 未提交的 Token 预留"。
//
// 与 effectiveInflight 完全同构，理由也相同：真实值滞后于决策，
// 而预留正是为了补上这段滞后。读取顺序依旧是"先预留、后实时"——
// 反过来会读到"实时尚未增加"与"预留已经释放"的组合，把一份正在占用的
// 工作量完全漏掉，方向是危险的。
func (s *Scheduler) effectiveTokensInflight(v registry.InstanceView) int64 {
	reserved := s.reservedTokensFor(v.ID)
	live := v.Signals.TokensInflight
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			// 实时值：快照可能已经过期，Token 预算判断必须用当下这一刻的值，
			// 否则一批并发决策会基于同一份旧快照一起涌进同一个实例。
			live = inst.TokensInflight()
		}
	}
	return live + reserved
}

// pickInstantTPOT 取该实例当前最可信的 TPOT（毫秒/输出块）。
//
// 回退顺序与 score() 的 TPOTSource 完全一致，只多了一档"瞬时值"：
//
//	instant → ewma → backend → cluster → 无
//
// 为什么瞬时值排在 EWMA 之前：预计完成时间回答的是"现在把请求发给它，
// 大概多久能做完"，而"现在"的速度正是瞬时 TPOT 在测的量。
// EWMA 是请求结束后的观测，对正在进行的负载反应慢——这正是本次升级
// 要修的问题，不能又把它当成首选。
//
// 但瞬时值必须**新鲜**：一个很久没有进度更新的瞬时值停留在过去，
// 与陈旧的 EWMA 是同一类错误。
//
// ---- 单位修正（M6）----
//
// 上面说的"瞬时值"原本只有**块口径**的一份（毫秒/输出块），而块大小由
// 后端决定、逐档相差可达 10 倍 ⇒ 排序键带上了档位尺度。
// 现在优先读**单位正确**的那一份（InstantTPOTTokenMS，毫秒/Token），
// 只在它没有样本时才回退到块口径：
//
//	instant_token  单位正确（由流末 usage 精确换算，或按配置折算并标记 derived）
//	instant        块口径（原语义，一字未改）
//	ewma / backend / cluster  同原来
//
// **回退是刻意的**：拿不到 usage 的请求（非流式）不会产生新信号，
// 此时若强行不给 instant 档，就会从"有信号"退化成"用结束时的 EWMA"——
// 那是比单位近似更差的降级。回退顺序保证了"不会比以前更差"，
// 而新信号一旦可用就自动接管。
func (s *Scheduler) pickInstantTPOT(v registry.InstanceView, stats registry.ClusterStats) (float64, bool, string) {
	sig := v.Signals
	// 优先：单位正确的瞬时 TPOT（毫秒/输出 Token）。
	if sig.InstantTPOTTokenSamples > 0 && sig.InstantTPOTTokenMS > 0 {
		if sig.InstantTPOTTokenAt.IsZero() || time.Since(sig.InstantTPOTTokenAt) <= stalenessFull {
			if sig.InstantTPOTTokenDerived {
				// 折算值：来源与精确值分开报告，报告里不能把两者混为一谈。
				return sig.InstantTPOTTokenMS, true, "instant_token_derived"
			}
			return sig.InstantTPOTTokenMS, true, "instant_token"
		}
	}
	if sig.InstantTPOTSamples > 0 && sig.InstantTPOTMS > 0 {
		stale := time.Since(sig.InstantTPOTAt)
		if sig.InstantTPOTAt.IsZero() || stale <= stalenessFull {
			return sig.InstantTPOTMS, true, "instant"
		}
	}
	if sig.EWMATPOTSamples > 0 {
		return s.applyDecodeStalenessDecay(sig.EWMATPOTMS, stats.MedianTPOTMS, sig), true, "ewma"
	}
	if sig.BackendTPOTMSVal && sig.BackendTPOTMS > 0 {
		return sig.BackendTPOTMS, true, "backend"
	}
	if stats.MedianTPOTMS > 0 {
		return stats.MedianTPOTMS, true, "cluster"
	}
	return 0, false, "none"
}

// pickPrefillPerToken 取该实例的每输入 Token prefill 耗时（毫秒/token）。
//
// 回退顺序：请求路径样本 → 集群中位数。两者都没有时返回 false，
// 调用方据此把该实例的预计完成时间按"不确定"处理，而不是当成 0
// ——prefill 当成 0 会让长输入的请求看起来完全不需要时间。
func (s *Scheduler) pickPrefillPerToken(v registry.InstanceView, clusterMedian float64) (float64, bool, string) {
	sig := v.Signals
	if sig.PrefillSamples > 0 && sig.EWMAPrefillMSPerToken > 0 {
		if sig.LastPrefillSampleAt.IsZero() || time.Since(sig.LastPrefillSampleAt) <= stalenessFull {
			return sig.EWMAPrefillMSPerToken, true, "ewma"
		}
	}
	if clusterMedian > 0 {
		return clusterMedian, true, "cluster"
	}
	return 0, false, "none"
}

// decodeCapacity 返回该实例可并行高效 decode 的流数。
//
// 两个来源，取较大者：
//
//  1. **配置基准**（routing.estimate.decode_capacity）。它是唯一的兜底，
//     因此在后端不暴露任何吞吐指标的部署里（本机 Mock 就是这种情况）
//     整条公式依然可用。
//  2. **后端吞吐校准**：BackendDecodeTokensPS 有效时，
//     并行度 ≈ 实测吞吐 × 每 Token 耗时。它让一个确实更宽的实例
//     （更多并行槽位）在公式里被算成"排得更快"，而不是只按配置里的
//     同一个常数对待。
//
// 取较大者的理由：配置基准表达的是"这个实例至少能并行这么多"，
// 校准值是对它的修正而不是否定。若取较小者，一次瞬时吞吐抖动
// 就会把实例的预计排队时间放大，调度跟着抖。
func (s *Scheduler) decodeCapacity(v registry.InstanceView, configured float64, tpotMS float64) float64 {
	capacity := configured
	if capacity <= 0 {
		capacity = DefaultDecodeCapacity
	}
	if v.Signals.BackendDecodeTokensPSVal && v.Signals.BackendDecodeTokensPS > 0 && tpotMS > 0 {
		observed := v.Signals.BackendDecodeTokensPS * tpotMS / 1000.0
		if observed > capacity {
			capacity = observed
		}
	}
	// 物理下界：并行度不可能小于 1。走到这里 configured 已经过默认值兜底，
	// 这一条只是防止将来有人把默认值配成 0。
	if capacity < 1 {
		capacity = 1
	}
	return capacity
}

// -------- 预计完成时间 --------

// etaResult 是一次预计完成时间的计算明细。
type etaResult struct {
	EtaMS      float64
	QueueMS    float64
	PrefillMS  float64
	DecodeMS   float64
	Capacity   float64
	TPOTMS     float64
	TPOTValid  bool
	TPOTSource string
	Preflights float64
	PrefillSrc string
	Tokens     int64
	Source     string
	Valid      bool
}

// estimateEta 计算把一个请求发给某实例的预计完成时间（毫秒）：
//
//	预计排队时间 = tokens_inflight × EWMA_TPOT / decode_capacity
//	预计请求耗时 = 预计排队时间
//	             + prompt_tokens × EWMA_prefill
//	             + expected_output_tokens × EWMA_TPOT
//
// 三项的物理含义各不相同，缺一不可：
//
//	排队项    该实例上"还剩多少 Token 要做"，这是长请求最该避开的量；
//	prefill 项 这一次的输入有多长——TTFT 主要由它决定；
//	decode 项  这一次要生成多长——只把它计入 TPOT、不乘长度的话，
//	           一个 16 Token 的回答与一个 1024 Token 的回答会得到
//	           完全相同的判断，而它们在这条公式里本该差 60 倍。
func (s *Scheduler) estimateEta(
	v registry.InstanceView,
	promptTokens, expectedOutput int,
	stats registry.ClusterStats,
	clusterPrefill float64,
	cfg Config,
) etaResult {
	tokens := s.effectiveTokensInflight(v)
	tpot, tpotValid, tpotSrc := s.pickInstantTPOT(v, stats)
	prefill, prefillValid, prefillSrc := s.pickPrefillPerToken(v, clusterPrefill)
	capacity := s.decodeCapacity(v, cfg.DecodeCapacity, tpot)

	res := etaResult{
		Tokens:     tokens,
		Capacity:   capacity,
		TPOTMS:     tpot,
		TPOTValid:  tpotValid,
		TPOTSource: tpotSrc,
		Preflights: prefill,
		PrefillSrc: prefillSrc,
	}
	if !tpotValid || !prefillValid {
		// 缺任何一项都无法算出可信的预计完成时间。这里**不**用 0 顶替：
		// prefill 取 0 会让长输入请求看起来免费，TPOT 取 0 会让它看起来
		// 瞬间完成——两者都会把流量引向一个我们其实不了解的实例。
		res.Source = "none"
		return res
	}

	res.QueueMS = float64(tokens) * tpot / capacity
	res.PrefillMS = float64(promptTokens) * prefill
	// ⚠️ 这一行是 `expected_output_tokens × EWMA_TPOT` 的**线性** decode 估计。
	//
	// 它已经**不再作为统一排序键**：service_curve 策略（servicecurve.go）
	// 用每实例实时观测出来的服务曲线取代了它——
	//
	//	predicted_tpot = service_curve(projected_decode_load,
	//	                               projected_decode_tokens,
	//	                               projected_active_streams)
	//	predicted_ttft = 预计排队 + prompt_tokens / prefill_rate + 网关派发开销
	//	排序键         = max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget)
	//
	// 为什么要替换：线性形态里的 `tpot` 是**不受负载影响**的 EWMA，用它乘以
	// 输出长度等于假设"排到一百条时每 Token 还是零负载时的速度"；而服务曲线
	// 把"该实例在什么并发上开始变慢、变慢多少"作为单独一维表达出来，
	// 快慢实例因此可以有完全不同的拐点。
	//
	// 本函数只为**既有的** `estimated_completion` 策略保留（它的历史口径与
	// "关闭时逐位一致"承诺都依赖这三个分量）；判据不再由它决定。
	res.DecodeMS = float64(expectedOutput) * tpot
	res.EtaMS = res.QueueMS + res.PrefillMS + res.DecodeMS
	res.Source = tpotSrc
	res.Valid = true
	return res
}

// freshMedianPrefill 计算**仅基于新鲜样本**的集群 prefill 中位数。
//
// 与 freshMedianTTFT / freshMedianTPOT 同一口径、同一理由：陈旧样本
// 携带的是过期信息，让它参与估计会把基准本身带偏。
func freshMedianPrefill(views []registry.InstanceView, fallback float64) float64 {
	var scratch [64]float64
	fresh := scratch[:0]
	if len(views) > len(scratch) {
		fresh = make([]float64, 0, len(views))
	}
	for _, v := range views {
		if v.Signals.PrefillSamples == 0 || v.Signals.EWMAPrefillMSPerToken <= 0 {
			continue
		}
		if !v.Signals.LastPrefillSampleAt.IsZero() &&
			time.Since(v.Signals.LastPrefillSampleAt) > stalenessFull {
			continue
		}
		fresh = append(fresh, v.Signals.EWMAPrefillMSPerToken)
	}
	if len(fresh) == 0 {
		return fallback
	}
	return medianInPlace(fresh)
}

// -------- 过载判定 --------

// evaluateOverload 依据当前信号计算一次过载判定结果。
//
// 判据（可调整，最终口径以 docs/interfaces/routing.md 为准）：
//
//	过载级（任一满足即进入；**全部**回落到恢复阈值才离开）
//	  · tokens_inflight ≥ 预算 × EnterRatio
//	  · decode 队列深度 ≥ DecodeQueueThreshold（后端信号有效时）
//	  · 瞬时 TPOT ≥ 集群中位数 × TPOTMedianRatio
//	  · KV Cache 使用率 ≥ KVCacheThreshold（后端信号有效时）
//
//	拥塞级（任一满足即进入；**全部**回落到恢复阈值才离开）
//	  · tokens_inflight ≥ 预算 × CongestEnterRatio
//	  · 最近 TPOTWorsenWindows 个进度窗口的 TPOT 全部 ≥ 中位数 × TPOTMedianRatio
//
// 没有信号的条件一律**不参与判定**（跳过），而不是当成"满足"或"不满足"：
// 后端不暴露 decode 队列时，把它当成 0 会让过载门永不触发；
// 当成"满足"会让它在任何环境下都恒为过载。两种都不对，跳过才对。
func (s *Scheduler) evaluateOverload(
	v registry.InstanceView,
	stats registry.ClusterStats,
	cfg Config,
) overloadSignals {
	oc := cfg.Overload
	out := overloadSignals{
		Budget:          oc.TokenBudgetPerInstance,
		TokensInflight:  s.effectiveTokensInflight(v),
		MedianTPOTMS:    stats.MedianTPOTMS,
		DecodeQueue:     v.Signals.DecodeQueueDepth,
		DecodeQueueVal:  v.Signals.DecodeQueueDepthVal,
		KVCacheUsage:    v.Signals.KVCacheUsage,
		KVCacheValid:    v.Signals.KVCacheUsageVal,
		CongestedOutput: oc.CongestedMaxOutputTokens,
		WorsenWindows:   oc.TPOTWorsenWindows,
	}

	// 进入与恢复条件都从"真"开始，再逐项合并——
	// 这样"没有任何信号参与判定"时，恢复条件恒为真（不会把实例永久留在过载态）。
	overloadOver := false
	overloadExitOK := true
	congestOver := false
	congestExitOK := true

	if oc.TokenBudgetPerInstance > 0 {
		out.TokenRatio = float64(out.TokensInflight) / float64(oc.TokenBudgetPerInstance)
		if oc.EnterRatio > 0 && out.TokenRatio >= oc.EnterRatio {
			overloadOver = true
		}
		if out.TokenRatio >= oc.ExitRatio {
			overloadExitOK = false
		}
		if oc.CongestEnterRatio > 0 && out.TokenRatio >= oc.CongestEnterRatio {
			congestOver = true
		}
		if out.TokenRatio >= oc.CongestExitRatio {
			congestExitOK = false
		}
	}

	// 瞬时 TPOT 相对集群中位数：只在两头都有值时才参与。
	if tpot, ok, _ := s.pickInstantTPOT(v, stats); ok && stats.MedianTPOTMS > 0 {
		out.InstantTPOTMS = tpot
		out.TPOTValid = true
		if oc.TPOTMedianRatio > 0 && tpot >= stats.MedianTPOTMS*oc.TPOTMedianRatio {
			overloadOver = true
		}
		if tpot >= stats.MedianTPOTMS*oc.TPOTMedianExitRatio {
			overloadExitOK = false
		}
	}

	// decode 队列深度（后端自报）。信号无效时整条跳过。
	if out.DecodeQueueVal && oc.DecodeQueueThreshold > 0 {
		if out.DecodeQueue >= oc.DecodeQueueThreshold {
			overloadOver = true
		}
		if float64(out.DecodeQueue) >= float64(oc.DecodeQueueThreshold)*oc.ExitRatio {
			overloadExitOK = false
		}
	}

	// KV Cache 使用率（后端自报）。信号无效时整条跳过。
	if out.KVCacheValid {
		if oc.KVCacheThreshold > 0 && out.KVCacheUsage >= oc.KVCacheThreshold {
			overloadOver = true
		}
		if out.KVCacheUsage >= oc.KVCacheExitRatio {
			overloadExitOK = false
		}
	}

	// 连续多个窗口 TPOT 恶化。
	//
	// 窗口里的原始观测由 M4 在每次进度更新时记录（长度由配置给出）。
	// 只有"最近 N 个窗口全部高于基准"才算连续恶化——单次抖动不算，
	// 这正是它区别于"瞬时 TPOT 超阈值"的地方：那一条当场就能触发过载级，
	// 这一条需要持续的证据才触发拥塞级。
	if oc.TPOTWorsenWindows > 0 && stats.MedianTPOTMS > 0 && len(v.Signals.RecentTPOTMS) > 0 {
		streak := 0
		for i := len(v.Signals.RecentTPOTMS) - 1; i >= 0 && i >= len(v.Signals.RecentTPOTMS)-oc.TPOTWorsenWindows; i-- {
			if v.Signals.RecentTPOTMS[i] >= stats.MedianTPOTMS*oc.TPOTMedianRatio {
				streak++
			} else {
				break
			}
		}
		out.WorsenStreak = streak
		if streak >= oc.TPOTWorsenWindows {
			congestOver = true
			congestExitOK = false
		}
	}

	out.OverloadOver = overloadOver
	out.OverloadExitOK = overloadExitOK
	out.CongestOver = congestOver
	out.CongestExitOK = congestExitOK
	return out
}

// overloadVerdict 判定某实例本次是否允许接入，返回剔除原因（空表示放行）。
//
// 与硬过滤分开的理由：过载门需要**有记忆的状态机**（迟滞），
// 而 hardFilter 是纯函数。把两者混在一起会让"这个实例为什么被剔除"
// 变成两个不同机制的叠加，难以解释也难以测试。
func (s *Scheduler) overloadVerdict(
	v registry.InstanceView,
	stats registry.ClusterStats,
	expectedOutput int,
	cfg Config,
	sig *overloadSignals,
) (FilterReason, string, bool) {
	if !cfg.Overload.Enabled {
		return "", "", false
	}
	eval := s.evaluateOverload(v, stats, cfg)
	*sig = eval
	state := s.updateOverloadState(v.ID, eval)

	switch state {
	case OverloadOverloaded:
		return ReasonOverloaded, fmt.Sprintf(
			"过载门：Token 工作量 %d/预算 %d（%.0f%%），瞬时 TPOT %.1fms（集群中位数 %.1fms），decode 队列 %d",
			eval.TokensInflight, eval.Budget, eval.TokenRatio*100,
			eval.InstantTPOTMS, eval.MedianTPOTMS, eval.DecodeQueue), true
	case OverloadCongested:
		maxOut := cfg.Overload.CongestedMaxOutputTokens
		if maxOut > 0 && expectedOutput > maxOut {
			return ReasonCongested, fmt.Sprintf(
				"拥塞门：只接短请求（预计输出 %d > %d），当前 Token 工作量 %d/预算 %d",
				expectedOutput, maxOut, eval.TokensInflight, eval.Budget), true
		}
	}
	return "", "", false
}

// ---------------------------------------------------------------- 输出长度估计

// parseExpectedOutputTokens 估计本次请求的预计输出长度（Token 数）。
//
// 优先用请求里的 max_tokens（「无法准确预测时用 max_tokens 作为保守估计」），
// 拿不到时用配置的默认输出长度。两者都是**保守估计**：它们回答的是
// "这个请求最坏情况下要占多久的 decode"，而不是"它一定会生成这么多"。
//
// 为什么大请求体不做解析：在 8 MiB 的请求体上做一次完整 JSON 解析会给
// 网关自身叠加毫秒级开销，直接冲击「未命中网关开销 P50 ≤10ms」这条指标。
// 超过 MaxTokensScanBytes 时直接用默认值——方向依然是保守的。
func parseExpectedOutputTokens(body []byte, cfg Config) int {
	fallback := cfg.DefaultOutputTokens
	if fallback <= 0 {
		fallback = DefaultOutputTokens
	}
	if len(body) == 0 {
		return fallback
	}
	scanLimit := cfg.MaxTokensScanBytes
	if scanLimit <= 0 {
		scanLimit = DefaultMaxTokensScanBytes
	}
	if scanLimit > 0 && len(body) > scanLimit {
		return fallback
	}

	// 只解出需要的两个字段。顶层扫描失败时才退回 Unmarshal，
	// 避免在每条请求上把 messages 再复制一份。两种路径的取值口径相同。
	if maxCompletion, maxTokens, ok := scanOutputTokenFields(body); ok {
		v := 0
		switch {
		case maxCompletion != nil:
			v = *maxCompletion
		case maxTokens != nil:
			v = *maxTokens
		}
		if v <= 0 {
			return fallback
		}
		return v
	}
	var probe struct {
		MaxTokens           *int `json:"max_tokens"`
		MaxCompletionTokens *int `json:"max_completion_tokens"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return fallback
	}
	// max_completion_tokens 是较新的字段名，两者同时出现时以后者为准
	// ——与 OpenAI 的语义一致。
	v := 0
	switch {
	case probe.MaxCompletionTokens != nil:
		v = *probe.MaxCompletionTokens
	case probe.MaxTokens != nil:
		v = *probe.MaxTokens
	}
	if v <= 0 {
		// 未指定、0 或负数：OpenAI 语义下都是"没有上限"，
		// 此时用默认值而不是 0——0 会让这个请求在公式里显得完全不需要 decode。
		return fallback
	}
	return v
}

// clampEta 把预计完成时间限制在合理量级，避免一个异常大的中间量
// （例如刚刚启动、prefill 样本极少）把整轮比较带偏。
func clampEta(ms float64) float64 {
	if math.IsNaN(ms) || ms < 0 {
		return 0
	}
	if math.IsInf(ms, 0) {
		return math.MaxFloat64 / 4
	}
	return ms
}
