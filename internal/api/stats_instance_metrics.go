package api

import (
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
	"time"
)

// syncInstances 同步实例状态。
func (c *StatsCollector) syncInstances(m *metrics.Metrics) {
	if c.registry == nil {
		return
	}
	views := c.registry.AllInstances()
	// 过载状态在 M7（它才做"该不该选"的判断），不在 M4 的快照里。
	// 过载门未启用时返回空 map，此时对应的 Gauge 不写入。
	overload := map[string]string{}
	var sched *routing.Scheduler
	if s := c.server.Scheduler(); s != nil {
		sched = s
		overload = s.OverloadSnapshot()
	}
	// 控制器与吞吐：两者都来自 M7 的**同一份状态**，因此在这里取一次。
	//
	// 这一组是"是谁把并发压下来的"的直接答案：
	//
	//	adaptive_slots      控制器当前收敛到几个槽位（生效预算的上界）
	//	tail_guard_state    尾保护有没有在压
	//	amp_guard_state     放大守卫有没有在压
	//	output_tokens_per_s 选点当时认为这台有多快（容量评分的分母）
	//	capacity_source     这个快速度是实测的还是兜底的
	var control map[string]routing.ControlStateView
	var throughput map[string]float64
	var capSource map[string]string
	if sched != nil {
		control = sched.ControlSnapshot()
		throughput = sched.CapacitySnapshot()
		capSource = sched.CapacitySourceSnapshot()
	}
	// 拐点：放大守卫与"越过拐点的采样占比"**必须用同一个数**。
	// M7 未启用放大守卫时该键仍有默认值（6），因此这个 Gauge 在
	// 守卫关闭时同样有定义——它描述的是后端的物理拐点，与守卫开不开无关。
	knee := routing.DefaultAmplificationKneeInflight
	if sched != nil {
		knee = sched.AmplificationKnee()
	}
	items := make([]metrics.InstanceSnapshot, 0, len(views))
	for _, v := range views {
		// 瞬时 TPOT 优先，回退到请求结束后的 EWMA TPOT。
		//
		// 为什么优先瞬时值：decode_pressure（= tokens_inflight × TPOT）
		// 回答的是"现在把这些积压做完要多久"，而"现在"的速度正是瞬时值
		// 在测的量。EWMA 是请求结束后的观测，对正在进行的负载反应慢——
		// 用它会系统性低估正在变慢的实例的压力。
		tpotMS := v.Signals.EWMATPOTMS
		tpotValid := v.Signals.EWMATPOTSamples > 0
		instantValid := v.Signals.InstantTPOTSamples > 0 && v.Signals.InstantTPOTMS > 0
		if instantValid {
			tpotMS = v.Signals.InstantTPOTMS
			tpotValid = true
		}

		snap := metrics.InstanceSnapshot{
			ID:       v.ID,
			Model:    v.Model,
			Healthy:  v.Healthy,
			Breaker:  int(v.Breaker),
			Inflight: v.Signals.Concurrency,
			// EWMA 在内部以毫秒存储，指标统一用秒。
			EWMATTFT: v.Signals.EWMATTFTMS / 1000.0,
			GPU:      v.Signals.GPUUsage,
			GPUValid: v.Signals.GPUValid,
			Failures: v.Failures,

			// ---- decode 负载 ----
			//
			// TPOT 与长请求占比来自**网关请求路径**（样本数 > 0 即有效），
			// 与 /metrics 采集成功与否无关；其余三项来自后端采集，
			// 有效性直接取 M4 的有效位。
			//
			// 单位：M4 的 EWMATPOTMS 是毫秒，指标口径与 instance_ewma_ttft_seconds
			// 保持一致，因此这里同样 /1000 转成秒。
			EWMATPOT:              v.Signals.EWMATPOTMS / 1000.0,
			EWMATPOTValid:         v.Signals.EWMATPOTSamples > 0,
			DecodeQueue:           v.Signals.DecodeQueueDepth,
			DecodeQueueValid:      v.Signals.DecodeQueueDepthVal,
			DecodingTokens:        v.Signals.DecodingTokens,
			DecodingTokensValid:   v.Signals.DecodingTokensVal,
			LongRequestRatio:      v.Signals.LongRequestRatio,
			LongRequestRatioValid: v.Signals.LongRequestSamples > 0,
			KVCacheUsage:          v.Signals.KVCacheUsage,
			KVCacheUsageValid:     v.Signals.KVCacheUsageVal,
			PrefixHitRatio:        v.Signals.BackendPrefixCacheHitRate,
			PrefixHitRatioValid:   v.Signals.BackendPrefixCacheHitRateVal,

			// ---- 剩余 Token 工作量与三级过载门 ----
			//
			// 前两项是网关侧权威值：始终写入，0 表示确实空闲，
			// 而不是"采集不到"。
			TokensInflight: v.Signals.TokensInflight,
			ActiveDecode:   v.Signals.ActiveDecode,
			// 瞬时 TPOT 只在有过瞬时样本时写入。
			InstantTPOT:      v.Signals.InstantTPOTMS / 1000.0,
			InstantTPOTValid: instantValid,
			// decode_pressure = tokens_inflight × EWMA_TPOT。
			//
			// 量纲是"毫秒"：Token 数 × 每 Token 毫秒数 = 把当前在途 Token
			// **串行**处理完所需的时间。它是预计排队时间的分子——M7 除以
			// 实例的并行度就得到排队时间。这里按仓库的秒制约定 /1000。
			DecodePressure:      float64(v.Signals.TokensInflight) * tpotMS / 1000.0,
			DecodePressureValid: tpotValid,
		}
		if state, ok := overload[v.ID]; ok {
			snap.OverloadValid = true
			switch state {
			case routing.OverloadCongested.String():
				snap.Overload = routing.OverloadCongested.StateCode()
			case routing.OverloadOverloaded.String():
				snap.Overload = routing.OverloadOverloaded.StateCode()
			default:
				snap.Overload = routing.OverloadNormal.StateCode()
			}
		}
		items = append(items, snap)

		// ---- 归因面：在途分布、吞吐、控制器与守卫状态 ----
		//
		// 全部由**本次采样**派生，因此不需要额外的读取或锁。
		c.recordInflightAndControl(m, v, snap.Inflight, knee, control, throughput, capSource)
	}
	m.UpdateInstances(items)
}

// recordInflightAndControl 写入某实例的归因读数。
//
// 拆成独立的函数而不是继续堆在 syncInstances 里：syncInstances 负责
// "M4 快照 → M2 实例快照"的搬运，而这里负责"M7 控制器状态 → M2 归因读数"
// 的搬运，两者的数据来源与失效模式都不同（前者是后端状态，后者是网关
// 自己的控制回路）。
func (c *StatsCollector) recordInflightAndControl(
	m *metrics.Metrics,
	v registry.InstanceView,
	inflight int64,
	knee int64,
	control map[string]routing.ControlStateView,
	throughput map[string]float64,
	capSource map[string]string,
) {
	// 在途请求数的**分布**：每次采集观察一个当前值。
	//
	// 这是本次唯一一个"靠反复采样才有意义"的读数。既有的
	// instance_inflight 是 Gauge，只有瞬时值 —— p50 / p90 / p99 与
	// "conc > 拐点的占比"都无法从它得到，而"mock-a 的生命周期并发
	// 到底被压到了几"正是本次归因必须回答的问题。
	m.ObserveInstanceInflight(v.ID, v.Model, inflight)

	w := c.inflightWindow[v.ID]
	if w == nil {
		w = &inflightSamples{}
		c.inflightWindow[v.ID] = w
	}
	if ratio, ok := w.observe(inflight, knee, inflightSampleWindow); ok {
		m.SetInstanceInflightAboveKnee(v.ID, v.Model, ratio)
	}

	// 实时吞吐：值已在 M7 算好（CapacitySnapshot），这里只搬运。
	if tps, ok := throughput[v.ID]; ok {
		m.SetInstanceThroughput(v.ID, v.Model, tps)
	}
	// 吞吐来源：四选一，切换时把旧值清零（否则会留下两条同时为 1 的序列）。
	if src, ok := capSource[v.ID]; ok {
		m.ClearInstanceCapacitySources(v.ID, v.Model, []string{"fresh", "last", "cluster", "min", "stale", "none"}, src)
		m.SetInstanceCapacitySource(v.ID, v.Model, src)
	}

	// 控制器与两个守卫。
	//
	// "有效性"用**控制器是否启用**表达：未启用时不写这两个 Gauge，
	// 与 instance_gpu_usage_ratio / instance_overload_state 同一约定——
	// 写 0 会让人以为"守卫开着且一切正常"。
	if cv, ok := control[v.ID]; ok && cv.Slots > 0 {
		m.SetControlState(v.ID, v.Model, cv.Slots, cv.InGuard, true, cv.InAmpGuard, true)
		c.recordGuardTransitions(m, v, cv)
	}
	c.recordGuardProjection(m, v, control)
}

// recordGuardProjection 把冻结 §5 的三条守卫读数写进 Prometheus。
//
//	guard_state            当前处于三个枚举状态中的哪一个（Gauge，切换时旧值写 0）
//	guard_transition_total 迁移**原因**的计数（Counter，边沿触发）
//	guard_baseline_age_ms  基线年龄（Gauge）
//
// # 为什么迁移原因用"边沿触发"计数
//
// M11 是按采集周期**轮询** M7 的只读视图的，看不到事件流；因此只能
// "发现原因与上一轮不同就记一次"。这与 `recordGuardTransitions` 对
// `guard_transitions_total` 的差分处理是同一手法，但必须写清它的边界：
//
//	同一个采集周期内原因变化两次 → 只记最后一次。
//
// 采集周期是秒级（见 NewStatsCollector），而守卫状态的迁移受冷却与滞回
// 约束（`hold_cooldown` / `hold_hysteresis`），秒级内的双跳是被刻意抑制的。
// **精确计数应由 M7 的迁移事件直接写这一个家族**——那需要 M7 侧接线，
// 已登记在报告的越界/依赖清单里；M11 不实现迁移判定（铁律 1）。
func (c *StatsCollector) recordGuardProjection(
	m *metrics.Metrics,
	v registry.InstanceView,
	control map[string]routing.ControlStateView,
) {
	cv, ok := control[v.ID]
	if !ok {
		return
	}
	facts := guardFacts(nil, &cv, nil, time.Now())

	if state, ok := facts["guard_state"].(string); ok && state != "" {
		m.SetGuardState(v.ID, state)
	}
	if age, ok := facts["baseline_age_ms"].(int64); ok {
		m.SetGuardBaselineAge(v.ID, float64(age))
	}

	reason, _ := facts["transition_reason"].(string)
	prev := c.lastGuardReason[v.ID]
	if reason != "" && reason != prev {
		m.RecordGuardTransitionReason(v.ID, reason)
	}
	// 原因消失（守卫退出且 M7 不再提供原因）时把上一轮清空，
	// 否则"退出后再次以同一原因进入"不会被计数——那正是最该被看见的一次。
	c.lastGuardReason[v.ID] = reason
}

// recordGuardTransitions 把 ControlSnapshot 里的**累计计数**转成 Counter 增量。
//
// 为什么必须差分：`guardEntries` 这类量在 M7 里是"自进程启动以来的累计值"，
// 而 Prometheus 的 Counter 只能 Add 增量；直接 Add 累计值会每轮再加一遍，
// 指标指数膨胀（同一个坑在 `lastMerged` 上已经踩过一次）。
//
// 首次见到某实例时只登记基线、不补记历史：进程启动到现在的那一段
// 没有对应的"发生时刻"，补记会让第一轮出现一个无法归因的巨大台阶。
func (c *StatsCollector) recordGuardTransitions(m *metrics.Metrics, v registry.InstanceView, cv routing.ControlStateView) {
	cur := controlCounters{
		guardEntries: cv.GuardEntries,
		guardExits:   cv.GuardExits,
		guardDec:     cv.Decreases,
		guardInc:     cv.Increases,
		ampEntries:   cv.AmpEntries,
		ampExits:     cv.AmpExits,
		ampDec:       cv.AmpDecreases,
		ampInc:       cv.AmpIncreases,
		known:        true,
	}
	prev, seen := c.lastControl[v.ID]
	c.lastControl[v.ID] = cur
	if !seen {
		return
	}
	emit := func(guard, event string, delta int64) {
		for i := int64(0); i < delta; i++ {
			m.RecordGuardTransition(v.ID, v.Model, guard, event)
		}
	}
	emit(routing.GuardKindTail, metrics.GuardEventEnter, cur.guardEntries-prev.guardEntries)
	emit(routing.GuardKindTail, metrics.GuardEventExit, cur.guardExits-prev.guardExits)
	emit(routing.GuardKindTail, metrics.GuardEventDecrease, cur.guardDec-prev.guardDec)
	emit(routing.GuardKindTail, metrics.GuardEventIncrease, cur.guardInc-prev.guardInc)
	emit(routing.GuardKindAmplification, metrics.GuardEventEnter, cur.ampEntries-prev.ampEntries)
	emit(routing.GuardKindAmplification, metrics.GuardEventExit, cur.ampExits-prev.ampExits)
	emit(routing.GuardKindAmplification, metrics.GuardEventDecrease, cur.ampDec-prev.ampDec)
	emit(routing.GuardKindAmplification, metrics.GuardEventIncrease, cur.ampInc-prev.ampInc)
}

// observeDecode 消费**一个** DecodeObservation（冻结 §1 的第四与第五处投影）。
//
// 它做两件事，两件都只读同一个不可变值：
//
//	① 把纯解码 TPOT 喂进 {模型 × 档位} 滚动窗口（P95 / P99 两个独立 Gauge）
//	② 记住每个实例**最近一次**的观测，供 `?explain=` 的"近期信号"读取
//
// 与 `routecache_decode_tpot_seconds` 直方图**由同一个对象派生**：
// 两处的样本必须同源，否则分位数与分布会对不上，而且对不上时无法判断
// 是哪一边错了。
//
// ⚠️ 只有 `obs.Valid` 的样本才进窗口。命中/回放（`cache_replay`）与
// 各种"测不出来"的样本进来会把 0 值混进 TPOT 分位，让一个其实很慢的
// 实例看起来变快——冻结 §1 明文禁止。
//
// 为什么分位数要在进程内算：任务书 §七 要求 `decode_tpot_p95` 与
// `decode_tpot_p99` **独立**，而唯一的每实例纯解码直方图没有 `instance`
// 标签（加标签属于 M2 高危红线）。进程内滚动窗口是那条红线之外唯一能
// 给出"当场可引用的 P95 / P99"的路子。
func (c *StatsCollector) observeDecode(
	m *metrics.Metrics,
	backendID, model, class string,
	obs DecodeObservation,
) {
	if c == nil {
		return
	}
	// ② 近期信号：**无论是否有效都记**。诊断接口要回答的恰恰可能是
	// "这台最近一次观测为什么被禁用了"，只记有效样本会让这个问题无解。
	if backendID != "" {
		c.decodeMu.Lock()
		c.lastDecode[backendID] = obs
		c.lastDecodeAt[backendID] = time.Now()
		c.decodeMu.Unlock()
	}
	if !obs.Valid || m == nil || model == "" || class == "" || obs.TPOTPureMS <= 0 {
		return
	}
	// ① 滚动窗口。
	//
	// 取窗口与写样本必须在**同一把锁**内：漏掉任何一半，`observeDecode`
	// 都会与采集 goroutine 的 range/quantile 撞车（实测 `fatal error:
	// concurrent map writes`，整进程退出）。样本写入本身很短（一次数组
	// 赋值），因此这里不需要为"锁的持有时间"做取舍。
	key := model + "\x00" + class
	c.tpotMu.Lock()
	w := c.tpotWindow[key]
	if w == nil {
		w = &tpotSamples{}
		c.tpotWindow[key] = w
	}
	w.observe(obs.TPOTPureMS / 1000.0)
	c.tpotMu.Unlock()
	// 每个样本都刷新一次 Gauge 会让写入变成热路径上的 O(n log n) 排序；
	// 而这两个 Gauge 的消费方是"秒级看板"，不需要比样本更细的粒度。
	// 因此只在采集周期上算（见 sync）。
}

// lastDecodeObservation 返回某实例最近一次的纯解码观测及其年龄。
//
// 第三个返回值为 false 表示该实例还没有任何观测——此时调用方必须
// **不写**这个键，而不是写一个零值观测：零值观测的 `Valid=false`
// 与"真的观测过一次但失败了"在语义上完全不同。
func (c *StatsCollector) lastDecodeObservation(backendID string) (DecodeObservation, int64, bool) {
	if c == nil || backendID == "" {
		return DecodeObservation{}, 0, false
	}
	c.decodeMu.RLock()
	defer c.decodeMu.RUnlock()
	obs, ok := c.lastDecode[backendID]
	if !ok {
		return DecodeObservation{}, 0, false
	}
	at := c.lastDecodeAt[backendID]
	age := time.Since(at).Milliseconds()
	if age < 0 {
		age = 0
	}
	return obs, age, true
}

// flushDecodeTPOTQuantiles 在每个采集周期上重算并写入分位数 Gauge。
//
// 两个阶段刻意分开：**先在锁内把分位数算完并抄出来，再在锁外写指标**。
// 排序 512 个样本是这条路径上最贵的一步，把它留在锁内会让请求 goroutine
// 在自己的收尾路径上等一次排序。样本集合、分位数口径与写入的值
// **与改动前逐位相同**——只是不再与 `observeDecode` 抢同一张 map。
func (c *StatsCollector) flushDecodeTPOTQuantiles(m *metrics.Metrics) {
	type windowQuantiles struct {
		model, class string
		p95, p99     float64
	}
	var out []windowQuantiles
	c.tpotMu.Lock()
	for key, w := range c.tpotWindow {
		model, class := key, ""
		if i := indexByte(key, 0); i >= 0 {
			model, class = key[:i], key[i+1:]
		}
		p95, ok := w.quantile(0.95)
		if !ok {
			continue
		}
		p99, _ := w.quantile(0.99)
		out = append(out, windowQuantiles{model: model, class: class, p95: p95, p99: p99})
	}
	c.tpotMu.Unlock()
	for _, q := range out {
		m.SetDecodeTPOTQuantiles(q.model, q.class, q.p95, q.p99)
	}
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
