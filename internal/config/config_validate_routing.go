// 模块边界声明
// 职责 调度配额、控制器和预测配置校验。
// 接口文档 docs/interfaces/config.md

package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

func (c *Config) validateRouting(routing RoutingConfig, errs []error) []error {
	if err := routing.DisaggregatedPD.validate(c.Gateway.Mode, c.Models); err != nil {
		errs = append(errs, err)
	}
	if err := c.validateDistributedAdmission(); err != nil {
		errs = append(errs, err)
	}
	if err := routing.Queue.SLO.validate(); err != nil {
		errs = append(errs, err)
	}
	if err := routing.SoftPD.Validate(c.RoutingStrategy()); err != nil {
		errs = append(errs, err)
	}
	// 路由权重必须非负：负权重会让某个因子变成"越大越好"，
	// 语义与成本函数相反，几乎必然是配置笔误，应当直接拒绝而不是默默生效。
	for _, w := range []struct {
		name string
		val  float64
	}{
		{"routing.weights.gpu", c.Routing.Weights.GPU},
		{"routing.weights.concurrency", c.Routing.Weights.Concurrency},
		{"routing.weights.ewma_ttft", c.Routing.Weights.EWMATTFT},
		{"routing.weights.queue", c.Routing.Weights.Queue},
		{"routing.weights.context_mismatch", c.Routing.Weights.ContextMismatch},
		{"routing.weights.prefix_affinity", c.Routing.Weights.PrefixAffinity},
		{"routing.weights.tpot", c.Routing.Weights.TPOT},
		{"routing.weights.decode_queue", c.Routing.Weights.DecodeQueue},
		{"routing.weights.decode_tokens", c.Routing.Weights.DecodeTokens},
		{"routing.weights.long_request", c.Routing.Weights.LongRequest},
		{"routing.tpot_normalize_ms", c.Routing.TPOTNormalizeMS},
		{"routing.decode_queue_normalize", c.Routing.DecodeQueueNormalize},
		{"routing.decode_tokens_normalize", c.Routing.DecodeTokensNormalize},
		{"routing.hysteresis_bonus", c.Routing.HysteresisBonus},
		{"routing.estimate.decode_capacity", c.Routing.Estimate.DecodeCapacity},
		{"routing.overload.enter_ratio", c.Routing.Overload.EnterRatio},
		{"routing.overload.exit_ratio", c.Routing.Overload.ExitRatio},
		{"routing.overload.congest_enter_ratio", c.Routing.Overload.CongestEnterRatio},
		{"routing.overload.congest_exit_ratio", c.Routing.Overload.CongestExitRatio},
		{"routing.overload.tpot_median_ratio", c.Routing.Overload.TPOTMedianRatio},
		{"routing.overload.tpot_median_exit_ratio", c.Routing.Overload.TPOTMedianExitRatio},
		{"routing.overload.kv_cache_threshold", c.Routing.Overload.KVCacheThreshold},
		{"routing.overload.kv_cache_exit_ratio", c.Routing.Overload.KVCacheExitRatio},
	} {
		if w.val < 0 || math.IsNaN(w.val) || math.IsInf(w.val, 0) {
			errs = append(errs, fmt.Errorf("%s 取值非法: %v（必须为非负数）", w.name, w.val))
		}
	}
	// 调度策略名必须显式匹配，不允许拼错后静默回落默认值：
	// 一个被静默忽略的策略名会让"这轮压测到底用了哪种调度"无法回答。
	switch c.Routing.Strategy {
	case "", RoutingStrategyWeightedCost, RoutingStrategyFirstToken, RoutingStrategyEstimatedCompletion,
		RoutingStrategyCapacityAware, RoutingStrategyServiceCurve:
	default:
		errs = append(errs, fmt.Errorf(
			"routing.strategy 取值非法: %q（可选 %q / %q / %q / %q / %q）",
			c.Routing.Strategy, RoutingStrategyWeightedCost,
			RoutingStrategyFirstToken,
			RoutingStrategyEstimatedCompletion, RoutingStrategyCapacityAware,
			RoutingStrategyServiceCurve))
	}
	if gamma := routing.KVEvictionGamma; gamma != nil && !(*gamma >= 0 && *gamma <= 16) {
		errs = append(errs, errors.New("routing.kv_eviction_gamma must be in [0,16]"))
	}
	errs = append(errs, validateNonNegative("routing.prefill_burst_cost", routing.PrefillBurstCost)...)
	if routing.PrefillBurstCost > 0 && routing.Strategy != "" && routing.Strategy != RoutingStrategyWeightedCost {
		errs = append(errs, errors.New("routing.prefill_burst_cost requires weighted_cost"))
	}
	if limit := routing.AffinityQueueSoftLimit; limit < 0 || limit > 0 && limit > routing.MaxConcurrencyPerInstance {
		errs = append(errs, errors.New("routing.affinity_queue_soft_limit must be zero or within max_concurrency_per_instance"))
	}
	soft := routing.AffinityQueueSoftLimit
	capacity := routing.MaxConcurrencyPerInstance
	if ratio := routing.AffinityQueueSoftRatio; ratio != 0 {
		if !(ratio > 0 && ratio <= 1) || soft != 0 || capacity <= 0 {
			errs = append(errs, errors.New("routing.affinity_queue_soft_ratio requires a finite ratio in (0,1], a positive instance cap, and no affinity_queue_soft_limit"))
		}
		soft = max(1, AffinityQueueRatioSlots(capacity, ratio))
	}
	if soft > 0 && routing.Strategy != "" && routing.Strategy != RoutingStrategyWeightedCost {
		errs = append(errs, errors.New("routing.affinity_queue_soft_limit and affinity_queue_soft_ratio require weighted_cost"))
	}
	if spill := routing.AffinityQueueSpill; spill != (RoutingAffinityQueueSpill{}) {
		inflight, waiting := spill.MaxInflight, spill.MaxWaiting
		if ratio := spill.MaxInflightRatio; ratio != 0 {
			if !(ratio > 0 && ratio <= 1) || inflight != 0 || capacity <= 0 {
				errs = append(errs, errors.New("routing.affinity_queue_spill.max_inflight_ratio requires a finite ratio in (0,1], a positive instance cap, and no max_inflight"))
			}
			inflight = max(1, AffinityQueueRatioSlots(capacity, ratio))
		}
		if ratio := spill.MaxWaitingRatio; ratio != 0 {
			if !(ratio > 0 && ratio <= 1) || waiting != 0 || capacity <= 0 {
				errs = append(errs, errors.New("routing.affinity_queue_spill.max_waiting_ratio requires a finite ratio in (0,1], a positive instance cap, and no max_waiting"))
			}
			waiting = AffinityQueueRatioSlots(capacity, ratio)
		}
		if soft <= 0 || inflight <= soft || inflight > capacity || spill.MinReusedTokens <= 0 ||
			waiting < 0 || waiting >= inflight {
			errs = append(errs, errors.New("routing.affinity_queue_spill requires positive min_reused_tokens, max_inflight above the queue soft limit and within the instance cap, and max_waiting in [0,max_inflight)"))
		}
		if spill.StickySecondary && c.Prefix.MaxInstancesPerPrefix < 2 {
			errs = append(errs, errors.New("routing.affinity_queue_spill.sticky_secondary requires prefix.max_instances_per_prefix >= 2"))
		}
		if !c.PrefixEnabled() || c.Prefix.BlockRunes <= 0 {
			errs = append(errs, errors.New("routing.affinity_queue_spill requires enabled block prefix affinity"))
		}
	}
	if c.Routing.Estimate.DefaultOutputTokens < 0 {
		errs = append(errs, errors.New("routing.estimate.default_output_tokens 不能为负数"))
	}
	if c.Routing.Estimate.MaxTokensScanBytes < 0 {
		errs = append(errs, errors.New("routing.estimate.max_tokens_scan_bytes 不能为负数"))
	}
	if c.Routing.Overload.TokenBudgetPerInstance < 0 {
		errs = append(errs, errors.New("routing.overload.token_budget_per_instance 不能为负数"))
	}
	if c.Routing.Overload.CongestedMaxOutputTokens < 0 {
		errs = append(errs, errors.New("routing.overload.congested_max_output_tokens 不能为负数"))
	}
	if c.Routing.Overload.DecodeQueueThreshold < 0 {
		errs = append(errs, errors.New("routing.overload.decode_queue_threshold 不能为负数"))
	}
	if c.Routing.Overload.TPOTWorsenWindows < 0 {
		errs = append(errs, errors.New("routing.overload.tpot_worsen_windows 不能为负数"))
	}
	// 迟滞的两个阈值必须满足「进入阈值 > 恢复阈值」。
	// 若配反了（进入 0.6、恢复 0.8），实例一旦进入过载就再也回不到正常，
	// 因为"回落到 0.8 以下"这个条件在"超过 0.6"时已经成立——
	// 状态机会在每次判定里翻转，等价于没有迟滞。这类配置错误必须加载即失败。
	for _, h := range []struct {
		name        string
		enter, exit float64
	}{
		{"routing.overload", c.Routing.Overload.EnterRatio, c.Routing.Overload.ExitRatio},
		{"routing.overload.congest", c.Routing.Overload.CongestEnterRatio, c.Routing.Overload.CongestExitRatio},
		{"routing.overload.tpot_median", c.Routing.Overload.TPOTMedianRatio, c.Routing.Overload.TPOTMedianExitRatio},
		{"routing.overload.kv_cache", c.Routing.Overload.KVCacheThreshold, c.Routing.Overload.KVCacheExitRatio},
	} {
		if h.enter > 0 && h.exit > 0 && h.exit >= h.enter {
			errs = append(errs, fmt.Errorf(
				"%s 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效", h.name, h.exit, h.enter))
		}
	}
	// ---- 长短请求分池 ----
	//
	// 阈值必须**严格递增**：配反或配成相等会让某个档位的区间为空，
	// 该档永远取不到请求——静默失效，从指标上看只是"这一档没有流量"，
	// 而真正的原因是配置。未给出的项由 M7 的默认值接管，因此按"生效值"校验。
	op := c.Routing.OutputPools
	if op.ShortMaxTokens < 0 || op.MediumMaxTokens < 0 || op.XLongMinTokens < 0 {
		errs = append(errs, errors.New("routing.output_pools 的档位阈值不能为负数"))
	}
	effShort, effMedium, effXLong := op.ShortMaxTokens, op.MediumMaxTokens, op.XLongMinTokens
	if effShort <= 0 {
		effShort = DefaultOutputPoolShortMaxTokens
	}
	if effMedium <= 0 {
		effMedium = DefaultOutputPoolMediumMaxTokens
	}
	if effXLong <= 0 {
		effXLong = DefaultOutputPoolXLongMinTokens
	}
	if effShort >= effMedium || effMedium >= effXLong {
		errs = append(errs, fmt.Errorf(
			"routing.output_pools 的档位阈值必须严格递增（short=%d < medium=%d < xlong=%d），"+
				"否则会有档位区间为空、该档永远取不到请求", effShort, effMedium, effXLong))
	}
	// 四档权重覆盖的非负性：NaN/Inf/负数会让成本分失去可比性
	// （与 routing.weights 同一套校验口径）。
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.short", op.Weights.Short)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.medium", op.Weights.Medium)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.long", op.Weights.Long)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.xlong", op.Weights.XLong)...)
	if op.XLong.TokenBudgetPerInstance < 0 {
		errs = append(errs, errors.New("routing.output_pools.xlong.token_budget_per_instance 不能为负数"))
	}
	// 实例池里的空条目不匹配任何实例：配了它等于把超长档在所有实例上剔除，
	// 症状是"超长请求全部 503"，而配置看上去是"我配了一个池"。
	for _, id := range op.XLong.Endpoints {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.output_pools.xlong.endpoints 不能包含空条目（空条目不匹配任何实例，等同于把超长档全部剔除）"))
			break
		}
	}
	// ---- 动态覆盖前缀亲和 ----
	//
	// 两个倍数阈值必须满足「打破阈值 > 降低阈值」，理由与过载门的迟滞相同：
	// 配反或配成相等会让降权区间为空，亲和系数只会是 1 或 0，
	// 配置看上去是"渐进降权"、实际退化成布尔开关。
	// 未给出的项由 M7 的默认值接管，因此按**生效值**校验。
	ao := c.Routing.AffinityOverride
	errs = append(errs, validateNonNegative("routing.affinity_override.reduce_ratio", ao.ReduceRatio)...)
	errs = append(errs, validateNonNegative("routing.affinity_override.break_ratio", ao.BreakRatio)...)
	errs = append(errs, validateNonNegative("routing.affinity_override.floor_factor", ao.FloorFactor)...)
	effReduce, effBreak := ao.ReduceRatio, ao.BreakRatio
	if effReduce <= 0 {
		effReduce = DefaultAffinityReduceRatio
	}
	if effBreak <= 0 {
		effBreak = DefaultAffinityBreakRatio
	}
	if effBreak <= effReduce {
		errs = append(errs, fmt.Errorf(
			"routing.affinity_override 的打破阈值(%v)必须大于降低阈值(%v)，"+
				"否则降权区间为空、亲和系数退化成布尔值", effBreak, effReduce))
	}
	if ao.FloorFactor > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.affinity_override.floor_factor 必须不大于 1，实际 %v", ao.FloorFactor))
	}

	// ---- 网关排队与背压 ----
	q := c.Routing.Queue
	if q.ShortCapacity < 0 || q.LongCapacity < 0 {
		errs = append(errs, errors.New("routing.queue 的队列容量不能为负数"))
	}
	if q.MaxWaitMS < 0 || q.RetryIntervalMS < 0 {
		errs = append(errs, errors.New("routing.queue 的等待上限与放行间隔不能为负数"))
	}
	if len(q.InputBuckets) != 0 || len(q.InputWeights) != 0 {
		if len(q.InputBuckets) != 2 || len(q.InputWeights) != 3 || q.InputBuckets[0] <= 0 ||
			q.InputBuckets[1] <= q.InputBuckets[0] || q.InputWeights[0] < 1 || q.InputWeights[0] > 100 ||
			q.InputWeights[1] < 1 || q.InputWeights[1] > 100 || q.InputWeights[2] < 1 || q.InputWeights[2] > 100 {
			errs = append(errs, errors.New("routing.queue input scheduling requires two increasing buckets and three weights in [1,100]"))
		}
	}
	if q.ReleaseAffinityScan != 0 && (q.ReleaseAffinityScan < 2 || q.ReleaseAffinityScan > 64) {
		errs = append(errs, errors.New("routing.queue.release_affinity_scan must be 0 or in [2,64]"))
	}
	if q.AgingMS < 0 {
		errs = append(errs, errors.New("routing.queue.aging_ms 不能为负数"))
	}
	if q.MaxRedispatchAttempts < 0 {
		errs = append(errs, errors.New("routing.queue.max_redispatch_attempts 不能为负数"))
	}
	if c.Routing.Timing.MinPromptTokensForUnitRate < 0 {
		errs = append(errs, errors.New("routing.timing.min_prompt_tokens_for_unit_rate 不能为负数"))
	}
	// 老化阈值必须小于等待上限，否则长请求在被放行之前就已经超时——
	// 那会让 aging 看上去开着、实际永远不会生效（超时先到）。
	// 按**生效值**校验：MaxWaitMS 未写时生效值是 M7 的默认 2000
	// （与 KV 硬过滤阈值用 `DefaultCapacityKVPressureThresholdForConfig`
	// 按生效值校验同一处理）。
	if q.AgingMS > 0 {
		effMaxWait := q.MaxWaitMS
		if effMaxWait <= 0 {
			effMaxWait = DefaultQueueMaxWaitMSForConfig
		}
		if q.AgingMS >= effMaxWait {
			errs = append(errs, fmt.Errorf(
				"routing.queue.aging_ms(%d) 必须小于 max_wait_ms 的生效值(%d)，否则长请求在老化生效前就已被等待超时拒绝",
				q.AgingMS, effMaxWait))
		}
	}
	errs = append(errs, validateNonNegative("routing.queue.long_reserved_share", q.LongReservedShare)...)
	errs = append(errs, validateNonNegative("routing.queue.token_rate_per_instance", q.TokenRatePerInstance)...)
	if q.LongReservedShare >= 1 {
		errs = append(errs, fmt.Errorf(
			"routing.queue.long_reserved_share 必须小于 1，实际 %v（等于 1 会让长请求完全独占放行）",
			q.LongReservedShare))
	}
	if q.TokenBurstPerInstance < 0 {
		errs = append(errs, errors.New("routing.queue.token_burst_per_instance 不能为负数"))
	}

	if c.Routing.Progress.ChunkInterval < 0 || c.Routing.Progress.IntervalMS < 0 ||
		c.Routing.Progress.TPOTWindow < 0 {
		errs = append(errs, errors.New("routing.progress 的间隔与窗口不能为负数"))
	}
	// "块 → Token"的兜底折算系数：负值没有物理含义。
	// **0 是有意义的取值**（不做折算，与引入 M6 修正之前一致），必须放行。
	if c.Routing.Progress.FallbackTokensPerChunk < 0 {
		errs = append(errs, errors.New(
			"routing.progress.fallback_tokens_per_chunk 不能为负数（0 = 不做折算）"))
	}
	if c.Routing.Progress.InstantAlpha != 0 &&
		(c.Routing.Progress.InstantAlpha <= 0 || c.Routing.Progress.InstantAlpha >= 1) {
		errs = append(errs, fmt.Errorf("routing.progress.instant_alpha 必须在 (0,1) 之间，实际 %v",
			c.Routing.Progress.InstantAlpha))
	}
	if c.Routing.EWMAAlpha != 0 && (c.Routing.EWMAAlpha <= 0 || c.Routing.EWMAAlpha >= 1) {
		errs = append(errs, fmt.Errorf("routing.ewma_alpha 必须在 (0,1) 之间，实际 %v", c.Routing.EWMAAlpha))
	}

	// ---- 容量感知评分（strategy: capacity_aware）----
	//
	// 本段的参数只在 strategy 为 capacity_aware 时被 M7 读到，但无论策略
	// 是什么都做同一套校验：一个配错的 KV 迟滞不该等到切换策略时才暴露。
	cap := c.Routing.Capacity
	errs = append(errs, validateNonNegative("routing.capacity.queue_weight", cap.QueueWeight)...)
	errs = append(errs, validateNonNegative("routing.capacity.token_weight", cap.TokenWeight)...)
	errs = append(errs, validateNonNegative("routing.capacity.target_tokens", cap.TargetTokens)...)
	errs = append(errs, validateNonNegative("routing.capacity.kv_penalty_slope", cap.KVPenaltySlope)...)
	if cap.KVPressureThreshold != nil {
		errs = append(errs, validateNonNegative("routing.capacity.kv_pressure_threshold", *cap.KVPressureThreshold)...)
	}
	errs = append(errs, validateNonNegative("routing.capacity.kv_pressure_exit_threshold", cap.KVPressureExitThreshold)...)
	errs = append(errs, validateNonNegative("routing.capacity.throughput_alpha", cap.ThroughputAlpha)...)
	errs = append(errs, validateNonNegative("routing.capacity.min_throughput", cap.MinThroughput)...)
	if cap.TieEpsilon != nil {
		errs = append(errs, validateNonNegative("routing.capacity.tie_epsilon", *cap.TieEpsilon)...)
	}
	// 扩展项（M10）：权重与归一化参考都必须非负；权重为负会把"尾延迟高"
	// 变成奖励（方向完全反了），归一化参考为负会让整个加数项翻符号。
	errs = append(errs, validateNonNegative("routing.capacity.beta_p95_tpot", cap.BetaP95TPOT)...)
	errs = append(errs, validateNonNegative("routing.capacity.p95_tpot_normalize_ms", cap.P95TPOTNormalizeMS)...)
	errs = append(errs, validateNonNegative("routing.capacity.gamma_queue_wait", cap.GammaQueueWait)...)
	errs = append(errs, validateNonNegative("routing.capacity.queue_wait_normalize_ms", cap.QueueWaitNormalizeMS)...)
	errs = append(errs, validateNonNegative("routing.capacity.uncertainty_weight", cap.UncertaintyWeight)...)
	if cap.ThroughputTTLMS < 0 {
		errs = append(errs, errors.New("routing.capacity.throughput_ttl_ms 不能为负数"))
	}
	if cap.ThroughputAlpha > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.capacity.throughput_alpha 必须不大于 1，实际 %v", cap.ThroughputAlpha))
	}
	// KV 硬过滤的两个阈值必须满足「进入 > 恢复」，理由与过载门的迟滞相同：
	// 配反了实例一旦被剔除就再也回不来（"回落到恢复阈值以下"在超过进入阈值
	// 时已经成立），等价于没有迟滞。
	//
	// 按**生效值**校验，与 output_pools / affinity_override 同一口径：
	// 进入阈值未写（nil）时生效值是 M7 的默认 0.90。
	if cap.KVPressureThreshold == nil || *cap.KVPressureThreshold > 0 {
		effEnter := DefaultCapacityKVPressureThresholdForConfig
		if cap.KVPressureThreshold != nil {
			effEnter = *cap.KVPressureThreshold
		}
		if cap.KVPressureExitThreshold > 0 && cap.KVPressureExitThreshold >= effEnter {
			errs = append(errs, fmt.Errorf(
				"routing.capacity 的 KV 恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
				cap.KVPressureExitThreshold, effEnter))
		}
	}

	// ---- 网关准入（第 8 项）----
	adm := c.Routing.Admission
	if adm.Default.MaxInflightRequests < 0 || adm.Default.MaxWaitingRequests < 0 ||
		adm.Default.MaxInflightTokens < 0 || adm.Default.MaxDecodeStreams < 0 {
		errs = append(errs, errors.New("routing.admission.default 的三项预算不能为负数"))
	}
	if adm.Default.MaxConns < 0 {
		errs = append(errs, errors.New("routing.admission.default.max_conns 不能为负数"))
	}
	// 长请求保留槽位是**第四项**预算维度，单独报一次：把它并进上面那条
	// "三项预算"的文案会让报错说的和配的不是一回事（第一版就是这么改的，
	// 被既有测试的精确文案断言抓到，已改回逐项分列）。
	if adm.Default.ReservedDecodeStreamsLong < 0 {
		errs = append(errs, errors.New(
			"routing.admission.default.reserved_decode_slots_long 不能为负数"))
	}
	// 长请求保留槽位必须**严格小于**解码流上限：等于或超过它会让
	// short / medium 档的生效槽位变成 0 或负数，等价于把短请求全部关掉，
	// 而配置看上去只是"给长请求留一点余量"。
	if adm.Default.MaxDecodeStreams > 0 && adm.Default.ReservedDecodeStreamsLong >= adm.Default.MaxDecodeStreams {
		errs = append(errs, fmt.Errorf(
			"routing.admission.default.reserved_decode_slots_long(%d) 必须小于 max_decode_streams(%d)，否则短请求档位无槽位可用",
			adm.Default.ReservedDecodeStreamsLong, adm.Default.MaxDecodeStreams))
	}
	for id, b := range adm.Overrides {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.admission.overrides 不能包含空实例 ID（空 ID 不匹配任何实例，等于把这段配置静默丢掉）"))
			break
		}
		if b.MaxInflightRequests < 0 || b.MaxWaitingRequests < 0 ||
			b.MaxInflightTokens < 0 || b.MaxDecodeStreams < 0 {
			errs = append(errs, fmt.Errorf("routing.admission.overrides[%s] 的三项预算不能为负数", id))
			break
		}
		if b.MaxConns < 0 {
			errs = append(errs, fmt.Errorf("routing.admission.overrides[%s].max_conns 不能为负数", id))
			break
		}
		if b.ReservedDecodeStreamsLong < 0 {
			errs = append(errs, fmt.Errorf(
				"routing.admission.overrides[%s].reserved_decode_slots_long 不能为负数", id))
			break
		}
		// 按**覆盖后的生效值**校验：覆盖表里只写了 max_decode_streams 时，
		// 保留槽位沿用 Default，两者的组合仍必须满足严格小于。
		effStreams := b.MaxDecodeStreams
		if effStreams <= 0 {
			effStreams = adm.Default.MaxDecodeStreams
		}
		effReserved := b.ReservedDecodeStreamsLong
		if effReserved <= 0 {
			effReserved = adm.Default.ReservedDecodeStreamsLong
		}
		if effStreams > 0 && effReserved >= effStreams {
			errs = append(errs, fmt.Errorf(
				"routing.admission.overrides[%s] 的生效保留槽位(%d) 必须小于生效的 max_decode_streams(%d)",
				id, effReserved, effStreams))
			break
		}
	}
	switch adm.Fallback {
	case "", "off", "p2c", "least_pressure":
	default:
		errs = append(errs, fmt.Errorf(
			"routing.admission.fallback 取值非法: %q（可选 off / p2c / least_pressure）", adm.Fallback))
	}
	errs = append(errs, c.validateTailOpt()...)
	errs = append(errs, c.ValidateLatencyPhases()...)
	errs = append(errs, c.ValidateAcceptTiming()...)
	errs = append(errs, c.ValidatePools()...)

	// ---- 动态并发与尾延迟保护 ----
	ad := c.Routing.Adaptive
	errs = append(errs, validateNonNegative("routing.adaptive.decrease_factor", ad.DecreaseFactor)...)
	errs = append(errs, validateNonNegative("routing.adaptive.baseline_tail_ms", ad.BaselineTailMS)...)
	errs = append(errs, validateNonNegative("routing.adaptive.target_utilization", ad.TargetUtilization)...)
	errs = append(errs, validateNonNegative("routing.adaptive.tail_alpha", ad.TailAlpha)...)
	if ad.TailAlpha > 1 {
		errs = append(errs, fmt.Errorf("routing.adaptive.tail_alpha 必须不大于 1，实际 %v", ad.TailAlpha))
	}
	if ad.MinSlots < 0 || ad.MaxSlots < 0 || ad.InitialSlots < 0 || ad.IncreaseStep < 0 {
		errs = append(errs, errors.New("routing.adaptive 的槽位与步长不能为负数"))
	}
	if ad.CooldownMS < 0 || ad.WorsenWindows < 0 {
		errs = append(errs, errors.New("routing.adaptive 的冷却与窗口数不能为负数"))
	}
	if ad.DecreaseFactor >= 1 {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive.decrease_factor 必须小于 1，实际 %v（等于 1 表示「降」这一步不降）",
			ad.DecreaseFactor))
	}
	if ad.MaxSlots > 0 && ad.MinSlots > 0 && ad.MaxSlots < ad.MinSlots {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive 的槽位上界(%d)不能小于下界(%d)，否则控制器无解",
			ad.MaxSlots, ad.MinSlots))
	}
	if ad.TargetUtilization > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive.target_utilization 必须不大于 1，实际 %v", ad.TargetUtilization))
	}

	tg := c.Routing.TailGuard
	errs = append(errs, validateNonNegative("routing.tail_guard.trigger_ratio", tg.TriggerRatio)...)
	errs = append(errs, validateNonNegative("routing.tail_guard.recovery_ratio", tg.RecoveryRatio)...)
	if tg.WorsenWindows < 0 || tg.HoldMS < 0 {
		errs = append(errs, errors.New("routing.tail_guard 的窗口数与保持时间不能为负数"))
	}
	// 退出阈值必须**严格小于**进入阈值，理由与过载门、KV 硬过滤的迟滞相同：
	// 配反了实例一旦进入保护就再也出不来（"回落到恢复阈值以下"在超过进入
	// 阈值时已经成立），等价于没有迟滞。按生效值校验（0 → M7 默认 0.85）。
	if tg.TriggerRatio > 0 && tg.RecoveryRatio > 0 && tg.RecoveryRatio >= tg.TriggerRatio {
		errs = append(errs, fmt.Errorf(
			"routing.tail_guard 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
			tg.RecoveryRatio, tg.TriggerRatio))
	}
	if tg.RecoveryRatio > 0 && tg.TriggerRatio == 0 && tg.RecoveryRatio >= 0.85 {
		errs = append(errs, fmt.Errorf(
			"routing.tail_guard 的恢复阈值(%v)必须小于进入阈值的生效值 0.85，否则迟滞失效",
			tg.RecoveryRatio))
	}

	// ---- 放大守卫 ----
	ag := c.Routing.AmplificationGuard
	errs = append(errs, validateNonNegative("routing.amplification_guard.trigger_ratio", ag.TriggerRatio)...)
	errs = append(errs, validateNonNegative("routing.amplification_guard.recovery_ratio", ag.RecoveryRatio)...)
	if ag.KneeInflight < 0 {
		errs = append(errs, errors.New("routing.amplification_guard.knee_inflight 不能为负数"))
	}
	if ag.WorsenWindows < 0 || ag.HoldMS < 0 {
		errs = append(errs, errors.New("routing.amplification_guard 的窗口数与保持时间不能为负数"))
	}
	// 与尾保护同一条迟滞要求：退出阈值必须严格小于进入阈值。
	if ag.TriggerRatio > 0 && ag.RecoveryRatio > 0 && ag.RecoveryRatio >= ag.TriggerRatio {
		errs = append(errs, fmt.Errorf(
			"routing.amplification_guard 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
			ag.RecoveryRatio, ag.TriggerRatio))
	}
	if ag.RecoveryRatio > 0 && ag.TriggerRatio == 0 && ag.RecoveryRatio >= 0.85 {
		errs = append(errs, fmt.Errorf(
			"routing.amplification_guard 的恢复阈值(%v)必须小于进入阈值的生效值 0.85，否则迟滞失效",
			ag.RecoveryRatio))
	}

	// ---- 服务曲线 + 双预算 slack ----
	//
	// 本段的参数只在 `strategy` 为 `service_curve` 时被 M7 读到，但校验与
	// 策略选择**无关**：一个坏值不应该因为"这一轮没选这个策略"就被放过去，
	// 否则它会在某次实验里突然生效，而那时没人还记得它是错的。
	scv := c.Routing.ServiceCurve
	switch scv.DecodeLoadMode {
	case "", "legacy", "shadow", "output_only":
	default:
		errs = append(errs, errors.New("routing.service_curve.decode_load_mode 必须为 legacy / shadow / output_only"))
	}
	if scv.DecodeExposureTraining && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.decode_exposure_training=true 要求 routing.strategy=service_curve"))
	}
	if scv.TTFTQueueMode != "" && scv.TTFTQueueMode != "legacy" && scv.TTFTQueueMode != "observed" && scv.TTFTQueueMode != "observed_shadow" {
		errs = append(errs, errors.New("routing.service_curve.ttft_queue_mode 必须为 legacy / observed / observed_shadow"))
	}
	if (scv.TTFTQueueMode == "observed" || scv.TTFTQueueMode == "observed_shadow") && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.ttft_queue_mode=observed/observed_shadow 要求 routing.strategy=service_curve"))
	}
	if scv.DecodeLoadMode != "" && scv.DecodeLoadMode != "legacy" && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.decode_load_mode 的 shadow/output_only 要求 routing.strategy=service_curve"))
	}
	errs = append(errs, validateNonNegative("routing.service_curve.knee_tolerance", scv.KneeTolerance)...)
	errs = append(errs, validateNonNegative("routing.service_curve.gateway_dispatch_overhead_ms", scv.GatewayDispatchOverheadMS)...)
	errs = append(errs, validateNonNegative("routing.service_curve.max_amplification", scv.MaxAmplification)...)
	errs = append(errs, validateNonNegative("routing.service_curve.ttft_budget_ratio", scv.TTFTBudgetRatio)...)
	errs = append(errs, validateNonNegative("routing.service_curve.tpot_budget_ratio", scv.TPOTBudgetRatio)...)
	if scv.WindowSamples < 0 || scv.MinSamples < 0 || scv.BaselineWarmupSamples < 0 {
		errs = append(errs, errors.New(
			"routing.service_curve 的样本数门槛不能为负数（window_samples / min_samples / baseline_warmup_samples）"))
	}
	// 三个"0 是合法运营取值"的键用指针表达，因此这里只拒负数：
	// 显式 0 与"没写"语义不同，但都合法。
	if scv.WindowTTLMS != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.window_ttl_ms", float64(*scv.WindowTTLMS))...)
	}
	if scv.KneeSlopeDefault != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.knee_slope_default", *scv.KneeSlopeDefault)...)
	} else {
		errs = append(errs, validateNonNegative("routing.service_curve.knee_slope_default", 0)...)
	}
	errs = append(errs, validateNonNegative("routing.service_curve.knee_fallback_streams", scv.KneeFallbackStreams)...)
	if scv.TieEpsilon != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.tie_epsilon", *scv.TieEpsilon)...)
	}
	// 放大上限必须 ≥ 1：小于 1 的"上限"会把放大变成缩小，方向反了。
	// 按生效值校验（0 → M7 默认 4.0），与 tail_guard / amplification_guard
	// 的迟滞校验同一处理。
	if scv.MaxAmplification > 0 && scv.MaxAmplification < 1 {
		errs = append(errs, fmt.Errorf(
			"routing.service_curve.max_amplification (%v) 必须 ≥ 1（小于 1 会把放大变成缩小，方向反了）",
			scv.MaxAmplification))
	}
	// 两个预算比例是"相对按档基线的倍数"，超过 1 意味着允许比基线更慢，
	// 双预算就失去了意义（全部候选都达标）。
	for _, r := range []struct {
		name string
		val  float64
	}{
		{"routing.service_curve.ttft_budget_ratio", scv.TTFTBudgetRatio},
		{"routing.service_curve.tpot_budget_ratio", scv.TPOTBudgetRatio},
	} {
		if r.val > 1 {
			errs = append(errs, fmt.Errorf(
				"%s (%v) 必须 ≤ 1（超过 1 意味着允许比按档基线更慢，双预算会退化成「全部达标」）",
				r.name, r.val))
		}
	}
	// 按档基线：档位名必须在 M7 的受控枚举内，值必须是非负有限数。
	//
	// 档位名写错是**静默失效**：M7 按档位名查表，查不到就退化成"这一档没有
	// 基线"，报告里只会看到预算来源变成 provisional/candidates，没有任何
	// 一处报错。这正是本次要消灭的缺陷类，因此这里加载即失败。
	knownTier := make(map[string]bool, len(RoutingServiceCurveTierNames))
	for _, name := range RoutingServiceCurveTierNames {
		knownTier[name] = true
	}
	for _, m := range []struct {
		name   string
		values map[string]float64
	}{
		{"routing.service_curve.baseline_ttft_p99_ms", scv.BaselineTTFTP99MS},
		{"routing.service_curve.baseline_pure_tpot_p99_ms", scv.BaselinePureTPOTP99MS},
	} {
		for tier, v := range m.values {
			if !knownTier[tier] {
				errs = append(errs, fmt.Errorf(
					"%s 的档位名 %q 非法（可选 %s）——写错的档位名不会被任何候选读到，等于静默丢掉这条基线",
					m.name, tier, strings.Join(RoutingServiceCurveTierNames, " / ")))
				break
			}
			errs = append(errs, validateNonNegative(m.name+"["+tier+"]", v)...)
		}
	}

	// ---- 完成请求校准的 TTFT shadow 保护 ----
	pg := c.Routing.PredictionGuard
	if err := c.validateDecodeGuard(); err != nil {
		errs = append(errs, err)
	}
	if pg.Enabled && c.RoutingStrategy() != RoutingStrategyServiceCurve && c.RoutingStrategy() != RoutingStrategyWeightedCost {
		errs = append(errs, errors.New("routing.prediction_guard.enabled 要求 routing.strategy=service_curve 或 weighted_cost"))
	}
	if pg.Mode != "" && pg.Mode != "shadow" && pg.Mode != "enforce" {
		errs = append(errs, errors.New("routing.prediction_guard.mode 只能是 shadow 或 enforce"))
	}
	if pg.WindowSamples < 0 || pg.WindowTTLMS < 0 || pg.MinSamples < 0 || pg.StaleAfterMS < 0 {
		errs = append(errs, errors.New("routing.prediction_guard 的样本数与时间参数不能为负数"))
	}
	if pg.WindowSamples > 4096 {
		errs = append(errs, errors.New("routing.prediction_guard.window_samples 不能超过 4096"))
	}
	effectiveWindow, effectiveMinSamples := pg.WindowSamples, pg.MinSamples
	if effectiveWindow == 0 {
		effectiveWindow = 256
	}
	if effectiveMinSamples == 0 {
		effectiveMinSamples = 30
	}
	if effectiveMinSamples > effectiveWindow {
		errs = append(errs, errors.New("routing.prediction_guard.min_samples 不能大于 window_samples"))
	}
	if pg.UnderestimateQuantile < 0 || pg.UnderestimateQuantile >= 1 || math.IsNaN(pg.UnderestimateQuantile) || math.IsInf(pg.UnderestimateQuantile, 0) {
		if pg.UnderestimateQuantile != 0 {
			errs = append(errs, errors.New("routing.prediction_guard.underestimate_quantile 必须为 0 或 (0,1) 内的有限数"))
		}
	}
	errs = append(errs, validateNonNegative("routing.prediction_guard.fallback_underestimate_ms", pg.FallbackUnderestimateMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.stale_penalty_ms", pg.StalePenaltyMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.uncertainty_ms", pg.UncertaintyMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.weighted_cost_max_delta", pg.WeightedCostMaxDelta)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.weighted_tpot_max_ratio", pg.WeightedTPOTMaxRatio)...)
	if pg.WeightedTPOTMaxRatio > 0 && pg.WeightedTPOTMaxRatio < 1 {
		errs = append(errs, errors.New("routing.prediction_guard.weighted_tpot_max_ratio 必须为 0 或 >= 1"))
	}
	if pg.WeightedInflightMax < 0 {
		errs = append(errs, errors.New("routing.prediction_guard.weighted_inflight_max 不能为负数"))
	}

	// ---- 按后端 × 输出档位公平调度 ----
	fs := c.Routing.FairShare
	errs = append(errs, validateNonNegative("routing.fair_share.quantum", fs.Quantum)...)
	for id, w := range fs.InstanceWeights {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.fair_share.instance_weights 不能包含空实例 ID（空 ID 不匹配任何实例，等于把这条权重静默丢掉）"))
			break
		}
		// 权重必须为正：0 会让该实例永远拿不到放行机会（"这台完全没有流量"），
		// 负数更是无意义。这类配置错误必须加载即失败，而不是静默生效。
		if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
			errs = append(errs, fmt.Errorf(
				"routing.fair_share.instance_weights[%s] 必须为正数，实际 %v"+
					"（0 会让该实例永远拿不到放行机会）", id, w))
			break
		}
	}
	return errs
}

// validateOutputPoolWeights 校验一档权重覆盖的取值合法性。
//
// nil（该档未配置）直接放行：它表示"沿用 routing.weights"，
// 而 routing.weights 自己已经被上面的权重循环校验过。
func validateOutputPoolWeights(prefix string, w *RoutingWeights) []error {
	if w == nil {
		return nil
	}
	var errs []error
	for _, f := range []struct {
		name string
		val  float64
	}{
		{"gpu", w.GPU},
		{"concurrency", w.Concurrency},
		{"ewma_ttft", w.EWMATTFT},
		{"queue", w.Queue},
		{"context_mismatch", w.ContextMismatch},
		{"prefix_affinity", w.PrefixAffinity},
		{"tpot", w.TPOT},
		{"decode_queue", w.DecodeQueue},
		{"decode_tokens", w.DecodeTokens},
		{"long_request", w.LongRequest},
	} {
		if f.val < 0 || math.IsNaN(f.val) || math.IsInf(f.val, 0) {
			errs = append(errs, fmt.Errorf("%s.%s 取值非法: %v（必须为非负数）", prefix, f.name, f.val))
		}
	}
	return errs
}

// validateNonNegative 校验一个取值必须是有限非负数。
//
// NaN 与 Inf 必须与负数一起被拒：它们会让下游的比较与插值全部失效，
// 且症状是"这一项静默不起作用"而不是报错——与本仓库在权重上已经
// 采用的校验口径完全一致。
func validateNonNegative(name string, val float64) []error {
	if val < 0 || math.IsNaN(val) || math.IsInf(val, 0) {
		return []error{fmt.Errorf("%s 取值非法: %v（必须为非负数）", name, val)}
	}
	return nil
}
