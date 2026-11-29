// 模块边界声明
// 职责 按实例和档位更新与读取服务曲线窗口。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"sort"
	"time"
)

// ---------------------------------------------------------------- 单元格

// ServiceCell 是一个 {后端 × 输出档位} 单元格的实时观测汇总，供
// `/debug/instances` 与报告读取。
//
// 字段的含义与单位都是**稳定对外口径**：报告里的"这一档在这台实例上的
// 拐点在哪"必须能直接对上这里的数字，因此不得改名或改单位。
type ServiceCell struct {
	BackendID string `json:"backend"`
	Class     string `json:"class"`

	// TTFTMS 含网关排队的首 Token 延迟（窗口均值，毫秒）。
	TTFTMS float64 `json:"ttft_ms"`
	// PurePrefillMSPerToken 是**已扣网关排队**的纯 prefill（毫秒/输入 Token）。
	PurePrefillMSPerToken   float64 `json:"pure_prefill_ms_per_token"`
	QueueRateMSPerPressure  float64 `json:"queue_rate_ms_per_pressure"`
	QueueModelSamples       int     `json:"queue_model_samples"`
	QueueKneePressure       float64 `json:"queue_knee_pressure"`
	QueueSlopeMSPerPressure float64 `json:"queue_slope_ms_per_pressure"`
	QueueHingeValid         bool    `json:"queue_hinge_valid"`
	// PureDecodeTPOTMS 是**已扣网关排队**的纯 decode TPOT（毫秒/输出 Token），
	// 窗口**均值**。与访问日志 `tpot_pure_ms` 同一口径。
	PureDecodeTPOTMS float64 `json:"pure_decode_tpot_ms"`
	// BaselinePureDecodeTPOTMS 是服务曲线的**基准速率**（毫秒/输出 Token）：
	// 窗口内**拐点以内观测到的最好那一次** TPOT。
	//
	// 为什么不直接用窗口均值当基准：高并发样本本身已经被放大（8ms → 10.56ms），
	// 把它们平均进基准，再乘一次放大系数，等于**把同一份负载放大计两次**。
	// 均值仍然保留在 `PureDecodeTPOTMS` 上供报告阅读，但曲线用这一条。
	// 取"最好的一次"而不是"拐点那一档的均值"：低负载观测天然更接近物理服务
	// 速率，而均值会被少数几个偏慢的样本抬高。
	BaselinePureDecodeTPOTMS float64 `json:"baseline_pure_decode_tpot_ms"`
	// QueueWaitMS 是网关排队等待（窗口均值，毫秒）。
	QueueWaitMS float64 `json:"queue_wait_ms"`

	// ActiveDecodeStreams 是解码中的流数（窗口均值，个）。
	ActiveDecodeStreams float64 `json:"active_decode_streams"`
	// InflightRequests 是网关侧在途请求数（窗口均值，个）。
	InflightRequests float64 `json:"inflight_requests"`
	// InflightOutputTokens 是在途工作量里**属于输出**的部分（窗口均值，Token）。
	// 由 `tokens_inflight × 观测到的输出占比` 估算——M4 没有单独的
	// "在途输出 Token"读数。口径由 decode_load_mode 决定：legacy/shadow
	// 使用历史分摊；output_only 使用修正后的 WorkTicket 预留单位分摊。
	InflightOutputTokens float64 `json:"inflight_output_tokens"`
	// DecodeTokensPerSec 是**每流**输出吞吐（Token/秒）= 1000 / 纯 TPOT。
	//
	// 刻意**不混入** `BackendDecodeTokensPS`：后者是"该实例所有流加起来的
	// 聚合吞吐"，与每流速率不是同一个量纲（禁止事项 31）。
	DecodeTokensPerSec float64 `json:"decode_tokens_per_sec"`

	// PrefixHitTokens 是最近一次读到的前缀缓存命中 Token 累计值（个）。
	PrefixHitTokens float64 `json:"prefix_hit_tokens"`
	// PrefixHitValid 为 false 时上面的值无效（后端不暴露该计数器）。
	PrefixHitValid bool `json:"prefix_hit_valid"`

	// SignalAt 是最近一次写入样本的时刻。
	SignalAt time.Time `json:"signal_at"`
	// Samples 是窗口内的**有效**样本数（已剔除超期样本）。
	Samples int `json:"samples"`
	// TPOTSamples 是有纯 decode TPOT 的样本数。
	TPOTSamples int `json:"tpot_samples"`
	// Confidence 取 ConfidenceInvalid / ConfidenceLow / ConfidenceOK。
	Confidence string `json:"confidence"`

	// KneeConcurrency 是该实例的**拐点并发**（流数）：在线估计值，
	// 估计不出来时用兜底值。
	KneeConcurrency float64 `json:"knee_concurrency"`
	// KneeSource 取 `estimated` / `config`。
	KneeSource string `json:"knee_source"`
	// AmplificationSlope 是越过拐点后每多一条流的相对放大（在线估计或兜底）。
	AmplificationSlope float64 `json:"amplification_slope"`
	// Amplification 是本次（诊断时）按窗口在途流数算出的放大系数。
	Amplification float64 `json:"amplification"`

	// TTFTp99MS / PureDecodeTPOTp99MS 是窗口内的 P99（毫秒），
	// 供核对冻结基线与实际窗口是否一致。
	TTFTp99MS           float64 `json:"ttft_p99_ms"`
	PureDecodeTPOTp99MS float64 `json:"pure_decode_tpot_p99_ms"`

	// OutputShare 是在途工作量里输出所占比例的窗口均值（0~1）。
	OutputShare                    float64 `json:"output_share"`
	LegacyOutputShare              float64 `json:"legacy_output_share"`
	OutputOnlyOutputShare          float64 `json:"output_only_output_share"`
	legacyInflightOutputTokens     float64
	outputOnlyInflightOutputTokens float64
}

// serviceSample 是一次请求收尾的原始观测（窗口元素）。
type serviceSample struct {
	at                    time.Time
	ttftMS                float64
	tpotMS                float64
	prefillMS             float64
	stageQueueWaitMS      float64
	queuePressure         float64
	queueWaitMS           float64
	streams               float64
	reqs                  float64
	tokens                float64
	legacyOutputShare     float64
	outputOnlyOutputShare float64
	decodeExposure        DecodeLoadExposure
}

// serviceCellAgg 是一个单元格窗口内的聚合读数（懒计算、缓存）。
type serviceCellAgg struct {
	ttftMS                  float64
	tpotMS                  float64
	prefillMS               float64
	queueRateMSPerPressure  float64
	queueModelSamples       int
	queueKneePressure       float64
	queueSlopeMSPerPressure float64
	queueHingeValid         bool
	queueWaitMS             float64
	streams                 float64
	reqs                    float64
	tokens                  float64
	legacyOutputShare       float64
	outputOnlyOutputShare   float64
	throughput              float64

	ttftP99MS float64
	tpotP99MS float64
	// baseTPOTMS 是服务曲线的基准速率：拐点以内观测到的最好一次 TPOT。
	baseTPOTMS float64

	samples     int
	tpotSamples int
	updatedAt   time.Time

	knee  float64
	slope float64
	// kneeEstimated 为 true 表示拐点来自窗口内的在线估计。
	kneeEstimated bool

	prefixHitTokens float64
	prefixHitValid  bool
}

// serviceCellState 是一个 {后端 × 输出档位} 单元格的滑动窗口。
//
// 环形缓冲只保留最近 WindowSamples 条样本（内存有界），聚合读数在
// **窗口内**重算（真正的滑动窗口均值，而不是无界的 EWMA）——
// 这一点是刻意的：拐点判据要回答"最近这一档在什么并发上开始变慢"，
// 无界 EWMA 会把半小时前的低负载观测一起平均进来，拐点随之漂移。
type serviceCellState struct {
	ring  []serviceSample
	head  int
	count int
	dirty bool
	agg   serviceCellAgg
	// Cached aggregates expire with their oldest still-valid sample even when
	// no new observation arrives for this backend/output class.
	aggTTL    time.Duration
	expiresAt time.Time

	// lastPrefixHitTokens 是最近一次从 M4 读到的前缀命中累计值。
	lastPrefixHitTokens float64
	lastPrefixHitValid  bool
}

// put 写入一条样本（覆盖最旧的一条）。
func (st *serviceCellState) put(s serviceSample, window int) {
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	if len(st.ring) != window {
		// 窗口长度变化（热改配置）时重建：保留不了就重建，比按旧长度
		// 继续写更容易解释。
		old := st.ring
		oldCount := st.count
		oldHead := st.head
		st.ring = make([]serviceSample, window)
		st.head, st.count = 0, 0
		for i := 0; i < oldCount; i++ {
			st.put(old[(oldHead+i)%len(old)], window)
		}
	}
	st.ring[st.head] = s
	st.head = (st.head + 1) % len(st.ring)
	if st.count < len(st.ring) {
		st.count++
	}
	st.dirty = true
}

// read 计算（必要时重算）窗口内的聚合读数。
//
// 超期样本不参与聚合（保鲜期语义），但保留在环形缓冲里等被覆盖。
// 没有任何有效样本时返回 ok=false —— 调用方据此把该格标记为
// ConfidenceInvalid，**绝不允许**把返回值 0 当成"这台很快"。
func fitObservedQueueHinge(samples []serviceSample) (float64, float64, bool) {
	if len(samples) < 2 {
		return 0, 0, false
	}
	pressures := make([]float64, 0, len(samples))
	hasZeroWait := false
	hasPositiveWait := false
	for _, sample := range samples {
		if sample.queuePressure <= 0 || math.IsNaN(sample.queuePressure) || math.IsInf(sample.queuePressure, 0) ||
			sample.stageQueueWaitMS < 0 || math.IsNaN(sample.stageQueueWaitMS) || math.IsInf(sample.stageQueueWaitMS, 0) {
			continue
		}
		pressures = append(pressures, sample.queuePressure)
		if sample.stageQueueWaitMS == 0 {
			hasZeroWait = true
		}
		if sample.stageQueueWaitMS > 0 {
			hasPositiveWait = true
		}
	}
	if !hasZeroWait || !hasPositiveWait || len(pressures) < 2 {
		return 0, 0, false
	}
	sort.Float64s(pressures)
	bestKnee, bestSlope, bestSSE := 0.0, 0.0, math.Inf(1)
	for i, knee := range pressures {
		if i > 0 && knee == pressures[i-1] {
			continue
		}
		var numerator, denominator float64
		zeroSide, positiveSide := false, false
		for _, sample := range samples {
			if sample.queuePressure <= knee && sample.stageQueueWaitMS == 0 {
				zeroSide = true
			}
			delta := sample.queuePressure - knee
			if delta <= 0 {
				continue
			}
			if sample.stageQueueWaitMS > 0 {
				positiveSide = true
			}
			numerator += delta * sample.stageQueueWaitMS
			denominator += delta * delta
		}
		if !zeroSide || !positiveSide || denominator == 0 {
			continue
		}
		slope := numerator / denominator
		if slope <= 0 || math.IsNaN(slope) || math.IsInf(slope, 0) {
			continue
		}
		var sse float64
		for _, sample := range samples {
			predicted := slope * math.Max(0, sample.queuePressure-knee)
			delta := sample.stageQueueWaitMS - predicted
			sse += delta * delta
		}
		if sse < bestSSE-1e-9 || (math.Abs(sse-bestSSE) <= 1e-9 && knee < bestKnee) {
			bestKnee, bestSlope, bestSSE = knee, slope, sse
		}
	}
	if math.IsInf(bestSSE, 1) {
		return 0, 0, false
	}
	return bestKnee, bestSlope, true
}

func (st *serviceCellState) read(now time.Time, cfg ServiceCurveConfig) (serviceCellAgg, bool) {
	window := cfg.WindowSamples
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	ttl := time.Duration(0)
	if cfg.WindowTTLMS > 0 {
		ttl = time.Duration(cfg.WindowTTLMS) * time.Millisecond
	}

	if st.dirty || len(st.ring) != window || st.aggTTL != ttl ||
		(!st.expiresAt.IsZero() && now.After(st.expiresAt)) {
		agg := serviceCellAgg{
			prefixHitTokens: st.lastPrefixHitTokens,
			prefixHitValid:  st.lastPrefixHitValid,
		}
		var expiresAt time.Time
		var (
			sumTTFT, sumTPOT, sumPrefill, sumQueue float64
			sumStreams, sumReqs, sumTokens         float64
			sumLegacyShare, sumOutputOnlyShare     float64
			nTTFT, nTPOT, nPrefill                 int
			sumQueueWait, sumQueuePressureSquared  float64
			nQueueModel                            int
			queueSamples                           []serviceSample
			ttfts, tpots                           []float64
		)
		for i := 0; i < st.count; i++ {
			s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
			if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
				continue
			}
			if !s.at.IsZero() && ttl > 0 {
				at := s.at.Add(ttl)
				if expiresAt.IsZero() || at.Before(expiresAt) {
					expiresAt = at
				}
			}
			agg.samples++
			sumStreams += s.streams
			sumReqs += s.reqs
			sumTokens += s.tokens
			sumLegacyShare += s.legacyOutputShare
			sumOutputOnlyShare += s.outputOnlyOutputShare
			if s.ttftMS > 0 {
				sumTTFT += s.ttftMS
				nTTFT++
				ttfts = append(ttfts, s.ttftMS)
			}
			if s.prefillMS > 0 {
				sumPrefill += s.prefillMS
				nPrefill++
			}
			if s.queuePressure > 0 && s.stageQueueWaitMS >= 0 {
				sumQueueWait += s.stageQueueWaitMS * s.queuePressure
				sumQueuePressureSquared += s.queuePressure * s.queuePressure
				nQueueModel++
				queueSamples = append(queueSamples, s)
			}
			if s.queueWaitMS >= 0 {
				sumQueue += s.queueWaitMS
			}
			if s.tpotMS > 0 {
				exposureValid := true
				if cfg.DecodeExposureTraining {
					_, exposureValid = s.decodeExposure.DecodeLoadP95()
				}
				if exposureValid {
					sumTPOT += s.tpotMS
					nTPOT++
					tpots = append(tpots, s.tpotMS)
				}
			}
			if s.at.After(agg.updatedAt) {
				agg.updatedAt = s.at
			}
		}
		if agg.samples > 0 {
			agg.streams = sumStreams / float64(agg.samples)
			agg.reqs = sumReqs / float64(agg.samples)
			agg.tokens = sumTokens / float64(agg.samples)
			agg.legacyOutputShare = sumLegacyShare / float64(agg.samples)
			agg.outputOnlyOutputShare = sumOutputOnlyShare / float64(agg.samples)
			agg.queueWaitMS = sumQueue / float64(agg.samples)
		}
		if nTTFT > 0 {
			agg.ttftMS = sumTTFT / float64(nTTFT)
			agg.ttftP99MS = percentileOf(ttfts, 0.99)
		}
		if nPrefill > 0 {
			agg.prefillMS = sumPrefill / float64(nPrefill)
		}
		if nQueueModel > 0 && sumQueuePressureSquared > 0 {
			agg.queueRateMSPerPressure = sumQueueWait / sumQueuePressureSquared
			agg.queueModelSamples = nQueueModel
			agg.queueKneePressure, agg.queueSlopeMSPerPressure, agg.queueHingeValid = fitObservedQueueHinge(queueSamples)
		}
		if nTPOT > 0 {
			agg.tpotMS = sumTPOT / float64(nTPOT)
			agg.tpotP99MS = percentileOf(tpots, 0.99)
			if agg.tpotMS > 0 {
				agg.throughput = 1000.0 / agg.tpotMS
			}
			agg.tpotSamples = nTPOT
		}
		// 拐点、斜率与**基准速率**：只用"同一并发档位上的最佳观测"，
		// 理由见 estimateKnee。
		knee, slope, estimated, base := estimateKnee(st, now, ttl, cfg)
		agg.knee, agg.slope, agg.kneeEstimated, agg.baseTPOTMS = knee, slope, estimated, base
		if agg.baseTPOTMS <= 0 {
			// 窗口里连一个 TPOT 样本都没有（或全部超期）：基准为 0，
			// 由调用方按"无信号"处理，**不得**用均值顶替——均值同样不可用。
			agg.baseTPOTMS = 0
		}
		st.agg = agg
		st.aggTTL, st.expiresAt = ttl, expiresAt
		st.dirty = false
	}
	return st.agg, st.agg.samples > 0
}

// ---------------------------------------------------------------- 窗口容器

// serviceWindow 是全部 {后端 × 输出档位} 单元格与按档基线的容器。
//
// 与 overload / capacity / fairShare 一样是**调度器自己的状态**：
// 禁止事项 2 要求 Pick 路径不得修改 M4 的信号，而本结构一个字节都不写 M4。
type serviceWindow struct {
	cells map[string]*serviceCellState
	tiers map[string]*tierBaselineState
}

// serviceCellKey 是单元格的键：`<实例 ID>|<档位名>`。
//
// 与 fairShare 的桶键同构（`<instance>|<class>`）：两处都用同一个拼接方式，
// 报告脚本才能用同一条规则把两个面 join 起来。
func serviceCellKey(instanceID string, class OutputClass) string {
	return instanceID + "|" + class.String()
}

// ---------------------------------------------------------------- 观测写入

// ObserveDecode 记录一次请求收尾的观测，落到 {后端 × 输出档位} 窗口。
//
// 由 M11 在流式收尾路径上调用（**每个请求一次**）。它是接入层与调度之间
// 唯一的新增链路，且只承载事实：
//
//   - 只写 M7 自己的窗口，不写 M4、不写 M11；
//   - 不做任何判定、不改变任何准入状态；未启用 service_curve 策略时
//     也照常采集——窗口是**观测面**，与"用哪套准则选点"无关。
//     这与 M2 的 `output_class_decisions_total` 在分池关闭时同样记录
//     是同一条理由：两轮实验的按档统计必须来自同一个口径才可比。
//   - **不重算 TPOT**：`TPOTValid` 为 false 时该样本不参与 TPOT 统计，
//     而不是补一个 0（0 会被读成"每 Token 零耗时"= 无限快）。
//
// 代价是每个请求一次 O(1) 写入（环形缓冲覆盖 + 标脏），聚合在读取时
// 惰性重算，因此不在请求路径上做排序或百分位计算。
func (s *Scheduler) ObserveDecode(obs ServiceObservation) {
	if s == nil || obs.InstanceID == "" {
		return
	}
	now := time.Now()
	s.mu.Lock()
	safetyMargin := s.cfg.ContextSafetyMarginTokens
	ttftQueueMode := s.cfg.ServiceCurve.TTFTQueueMode
	s.mu.Unlock()

	// 在途读数从 M4 读**快照**：它是那一刻的事实，不需要实时值
	// （实时值用于准入判定，这里是观测归档）。M7 只读不写。
	var (
		streams      float64
		reqs         float64
		tokens       float64
		prefixTokens float64
		prefixValid  bool
	)
	if s.reg != nil {
		if inst := s.reg.Get(obs.InstanceID); inst != nil {
			v := inst.Snapshot()
			streams = float64(v.Signals.ActiveDecode)
			reqs = float64(v.Signals.Concurrency)
			tokens = float64(v.Signals.TokensInflight)
			prefixTokens = float64(v.Signals.BackendPrefixCachedTokens)
			prefixValid = v.Signals.BackendPrefixCachedTokensVal
		}
	}

	// Output share must use the same reserved-work denominator as M4's
	// TokensInflight. Omitting expected-output reservation or context safety
	// margin would reclassify part of prompt/safety work as decode backlog.
	legacyShare := serviceObservationLegacyOutputShare(obs)
	outputOnlyShare := serviceObservationOutputShare(obs, safetyMargin)

	sample := serviceSample{
		at:                    now,
		ttftMS:                obs.TTFTMS,
		queueWaitMS:           obs.QueueWaitMS,
		streams:               streams,
		reqs:                  reqs,
		tokens:                tokens,
		legacyOutputShare:     legacyShare,
		outputOnlyOutputShare: outputOnlyShare,
		decodeExposure:        obs.DecodeExposure,
	}
	if obs.TPOTValid && obs.TPOTPureMS > 0 {
		sample.tpotMS = obs.TPOTPureMS
	}
	if obs.StageTimingValid && obs.StagePrefillMS >= 0 && obs.PromptTokens > 0 &&
		!math.IsNaN(obs.StagePrefillMS) && !math.IsInf(obs.StagePrefillMS, 0) {
		sample.prefillMS = obs.StagePrefillMS / float64(obs.PromptTokens)
	} else if ttftQueueMode != "observed" && ttftQueueMode != "observed_shadow" && obs.TTFTMS > 0 && obs.PromptTokens > 0 {
		// Preserve the frozen legacy path only. The observed model never treats
		// end-to-first-content as a pure Prefill sample.
		prefill := obs.TTFTMS
		if !obs.TTFTFromUpstreamDispatch {
			prefill -= obs.QueueWaitMS
		}
		if prefill > 0 {
			sample.prefillMS = prefill / float64(obs.PromptTokens)
		}
	}
	if obs.StageTimingValid && obs.QueuePressureAtDecision > 0 && obs.StageQueueWaitMS >= 0 &&
		!math.IsNaN(obs.StageQueueWaitMS) && !math.IsInf(obs.StageQueueWaitMS, 0) {
		sample.stageQueueWaitMS = obs.StageQueueWaitMS
		sample.queuePressure = obs.QueuePressureAtDecision
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		s.serviceWin = &serviceWindow{
			cells: make(map[string]*serviceCellState, 8),
			tiers: make(map[string]*tierBaselineState, 4),
		}
	}
	key := serviceCellKey(obs.InstanceID, obs.Class)
	cell := s.serviceWin.cells[key]
	if cell == nil {
		cell = &serviceCellState{}
		s.serviceWin.cells[key] = cell
	}
	cell.lastPrefixHitTokens = prefixTokens
	cell.lastPrefixHitValid = prefixValid
	cell.put(sample, s.cfg.ServiceCurve.WindowSamples)

	name := obs.Class.String()
	tb := s.serviceWin.tiers[name]
	if tb == nil {
		tb = &tierBaselineState{}
		s.serviceWin.tiers[name] = tb
	}
	tb.put(sample, s.cfg.ServiceCurve.WindowSamples)
}

// ServiceCurveSnapshot 返回全部单元格的实时汇总，供诊断与报告读取。
//
// 键为 `<实例 ID>|<档位名>`。**未启用 service_curve 策略时也会返回数据**：
// 窗口是观测面，不是开关的一部分。
func (s *Scheduler) ServiceCurveSnapshot() map[string]ServiceCell {
	s.mu.Lock()
	defer s.mu.Unlock()
	// ⚠️ 先判 nil 再用。`serviceWin` 只在 `ObserveDecode` 里懒创建，而 `ObserveDecode`
	// 只由 M11 在**流式请求收尾**时调用 ⇒ 新起的网关（或任何尚未完成过一次流式请求
	// 的进程）里 `serviceWin` 仍是 nil。此处若先取 `len(s.serviceWin.cells)` 就构成
	// use-before-guard：`GET /debug/instances?explain=…` 会直接空指针 panic。
	// 同文件另外三处同款守卫（`baselineFor` / `ObserveDecode` / `ServiceCellFor`）
	// 都是先判后用，只有本处写反。
	if s.serviceWin == nil {
		return map[string]ServiceCell{}
	}
	out := make(map[string]ServiceCell, len(s.serviceWin.cells))
	now := time.Now()
	cfg := s.cfg.ServiceCurve
	for key, st := range s.serviceWin.cells {
		agg, ok := st.read(now, cfg)
		if !ok {
			continue
		}
		// 键由 `instance|class` 拼成，回读时按最后一个分隔符切分。
		sep := -1
		for i := len(key) - 1; i >= 0; i-- {
			if key[i] == '|' {
				sep = i
				break
			}
		}
		if sep < 0 {
			continue
		}
		out[key] = cellView(key[:sep], key[sep+1:], agg, cfg)
	}
	return out
}

// ServiceCellFor 返回单个 {实例 × 档位} 单元格的实时汇总。
//
// 与 ServiceCurveSnapshot 的差别只是"取一格"：诊断接口按候选逐个取用，
// 不需要把全部单元格都算一遍。
func (s *Scheduler) ServiceCellFor(instanceID string, class OutputClass) (ServiceCell, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		return ServiceCell{}, false
	}
	st := s.serviceWin.cells[serviceCellKey(instanceID, class)]
	if st == nil {
		return ServiceCell{}, false
	}
	agg, ok := st.read(time.Now(), s.cfg.ServiceCurve)
	if !ok {
		return ServiceCell{}, false
	}
	return cellView(instanceID, class.String(), agg, s.cfg.ServiceCurve), true
}

// cellView 把聚合读数转成对外结构（含置信度与拐点来源）。
func cellView(instanceID, className string, agg serviceCellAgg, cfg ServiceCurveConfig) ServiceCell {
	knee := agg.knee
	kneeSource := "config"
	if agg.kneeEstimated && knee > 0 {
		kneeSource = "estimated"
	} else {
		knee = cfg.KneeFallbackStreams
		if knee <= 0 {
			knee = DefaultServiceCurveKneeFallbackStreams
		}
	}
	slope := agg.slope
	if !agg.kneeEstimated || slope <= 0 {
		slope = cfg.KneeSlopeDefault
		if slope <= 0 {
			slope = DefaultServiceCurveKneeSlope
		}
	}
	legacyInflightOutputTokens := agg.tokens * agg.legacyOutputShare
	outputOnlyInflightOutputTokens := agg.tokens * agg.outputOnlyOutputShare
	inflightOutputTokens, outputShare := legacyInflightOutputTokens, agg.legacyOutputShare
	if cfg.DecodeLoadMode == DecodeLoadOutputOnly {
		inflightOutputTokens, outputShare = outputOnlyInflightOutputTokens, agg.outputOnlyOutputShare
	}
	return ServiceCell{
		BackendID:                      instanceID,
		Class:                          className,
		TTFTMS:                         agg.ttftMS,
		PurePrefillMSPerToken:          agg.prefillMS,
		QueueRateMSPerPressure:         agg.queueRateMSPerPressure,
		QueueModelSamples:              agg.queueModelSamples,
		QueueKneePressure:              agg.queueKneePressure,
		QueueSlopeMSPerPressure:        agg.queueSlopeMSPerPressure,
		QueueHingeValid:                agg.queueHingeValid,
		PureDecodeTPOTMS:               agg.tpotMS,
		BaselinePureDecodeTPOTMS:       agg.baseTPOTMS,
		QueueWaitMS:                    agg.queueWaitMS,
		ActiveDecodeStreams:            agg.streams,
		InflightRequests:               agg.reqs,
		InflightOutputTokens:           inflightOutputTokens,
		DecodeTokensPerSec:             agg.throughput,
		PrefixHitTokens:                agg.prefixHitTokens,
		PrefixHitValid:                 agg.prefixHitValid,
		SignalAt:                       agg.updatedAt,
		Samples:                        agg.samples,
		TPOTSamples:                    agg.tpotSamples,
		Confidence:                     confidenceOf(agg, cfg),
		KneeConcurrency:                knee,
		KneeSource:                     kneeSource,
		AmplificationSlope:             slope,
		Amplification:                  amplificationAt(agg.streams, knee, slope, cfg),
		TTFTp99MS:                      agg.ttftP99MS,
		PureDecodeTPOTp99MS:            agg.tpotP99MS,
		OutputShare:                    outputShare,
		LegacyOutputShare:              agg.legacyOutputShare,
		OutputOnlyOutputShare:          agg.outputOnlyOutputShare,
		legacyInflightOutputTokens:     legacyInflightOutputTokens,
		outputOnlyInflightOutputTokens: outputOnlyInflightOutputTokens,
	}
}
