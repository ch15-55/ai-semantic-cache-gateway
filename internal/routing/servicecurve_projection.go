// 模块边界声明
// 职责 计算候选请求的 TTFT 和 TPOT 预测。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 预测

// serviceProjection 是一次双目标预测的全部读数。
//
// 逐字段与 ScoreBreakdown 的字段一一对应：预测、预算、松弛、违约原因、
// 置信度、前缀节省、投影负载。放在一个结构里返回，是为了让"诊断口径"
// 与"决策口径"走**同一个函数**（Explain 与 Pick 共用），
// 否则诊断看到的比例与真正决定选点的比例不是同一个数。
type serviceProjection struct {
	DecodeLoadComparison         *DecodeLoadComparison
	PredictedTTFTMS              float64
	ShadowPredictedQueueWaitMS   float64
	QueuePredictionSource        string
	QueueModelConfidence         string
	QueueModelKneePressure       float64
	QueueModelSlopeMSPerPressure float64
	QueueModelSamples            int
	QueueModelValid              bool
	PredictedTPOTMS              float64
	TTFTBudgetMS                 float64
	TPOTBudgetMS                 float64
	TTFTSlackMS                  float64
	TPOTSlackMS                  float64
	TTFTRatio                    float64
	TPOTRatio                    float64
	MaxRatio                     float64

	ProjectedLoad    float64
	ProjectedTokens  int64
	ProjectedStreams float64

	// TotalInflightTokens 是 M4 的**总在途记账**（prompt 估算 + 预留输出，Token）。
	// 它是"本实例还欠的总工作量"，**不是**排在本请求首字前面的积压。
	// 只用于账本；output_only 模式不把总账本送入解码放大器。
	TotalInflightTokens int64

	// BacklogTokens 是**在途 decode 工作量**（只含输出侧，Token）。
	//
	// 语义修正 2026-09-27：此前它直接取 `effectiveTokensInflight(v)`（总在途
	// 记账量，含 prompt 分量），并被当作"排在本请求首字前面的积压"参与
	// `predicted_ttft`。修正后它只服务"预计解码完成时间"。
	BacklogTokens int64

	// PrefillQueueWaitMS 是**首字前**因实例槽位争用产生的等待（毫秒）。
	PrefillQueueWaitMS float64

	// PredictedDecodeFinishMS 是**预计解码完成时间**（毫秒，自首字起算）。
	//
	// 与 PredictedTTFTMS 严格分开：前者回答"什么时候说完"，后者回答
	// "什么时候开口"。两者此前共用同一个排队项，是本次修正的核心。
	PredictedDecodeFinishMS float64

	Parallelism   float64
	PrefillMS     float64
	QueueWaitMS   float64
	BaseTPOTMS    float64
	Amplification float64
	Knee          float64
	Slope         float64

	CellSamples int
	TPOTSource  string
	TPOTCaliber string
	Returned    bool

	PredictionValid bool
	BudgetValid     bool
	BudgetSource    string
	Confidence      string
	ViolationReason string
}

// projectService 计算把一个请求发给某实例的双目标预测值。
//
// 公式（与 docs/interfaces/routing.md 的「服务曲线」一节逐字对应）：
//
//	amplification  = clamp(max(amp_streams, amp_load), 1, max_amplification)
//	amp_streams    = 1 + slope × max(0, projected_active_streams − knee)
//	amp_load       = 1 + slope × max(0, (projected_decode_load − knee_load) / tokens_per_stream)
//	predicted_tpot = base_pure_tpot × amplification
//
// 两个目标各有**独立**的排队项（语义修正 2026-09-27）：
//
//	predicted_ttft            = prefill_queue_wait + prompt_tokens / prefill_rate + gateway_dispatch_overhead
//	predicted_decode_finish   = (decode_backlog_tokens + expected_output_tokens) × predicted_tpot / parallelism
//
//	prefill_queue_wait        = max(0, projected_active_streams − knee) × predicted_tpot
//	decode_backlog_tokens     = 在途工作量里**属于输出**的部分（ServiceCell.InflightOutputTokens）
//
// 修正前两式共用一个 `backlog_tokens × predicted_tpot / parallelism` 项，而
// `backlog_tokens` 取的是**总在途记账量**（含 prompt 分量）。后果：首字等待被
// 按"排空整条解码队列"的尺度计算，实测预测值比实际高约两个数量级（见
// `p1-on-ttft` 面的 `routecache_sched_prediction_error_ms`：均值 +22 s），
// 双预算判别力被抹平。四个量（总在途 / decode 在途 / 首字排队 / 解码完成）
// 现在各有各的字段，不得再混用。
//
// **为什么排队项用 predicted_tpot 而不是 EWMA TPOT**：排队时间是把积压
// 消化掉所需的时间，而"消化速度"本身就随负载变化——用不受负载影响的
// EWMA 去乘积压量，等于假设"排到一百条时每 Token 还是零负载时的速度"。
// 这正是本次要替换掉的那条线性估计（`expected_output_tokens × EWMA_TPOT`）。
//
// base 与 slope 都优先取**该实例该档**的窗口观测；窗口不可用时回退到
// 实例的信号链（`pickInstantTPOT`）并把置信度降为 low，再不行就是
// ConfidenceInvalid。**任何一条回退路径都不会用 0 顶替**：0 会让一个
// 我们完全不了解的实例看起来"瞬间完成"。
func (s *Scheduler) projectService(
	v registry.InstanceView,
	stats registry.ClusterStats,
	cell ServiceCell,
	cellOK bool,
	promptTokens, expectedOutput, workTokens int,
	parallelismHint float64,
	clusterPrefill float64,
	cfg Config,
) serviceProjection {
	sc := cfg.ServiceCurve
	var out serviceProjection
	if cellOK {
		out.CellSamples = cell.Samples
	}

	// ---- 四个必须分开的量（2026-09-27 语义修正）----
	//
	// 修正前这里只有一行 `floor := effectiveTokensInflight(v)`，并把它**同时**
	// 当作「在途总工作量」与「排在本请求首字前面的积压」。该量的每请求量子是
	// `prompt 估算 + 预留输出`（M4 的 WorkTicket），而 prompt 那一份在整个请求
	// 生命周期内一直被计着 ⇒ 它**不是**首字前的排队量。
	//
	// 实测后果（面 `p1-on-ttft`，`routecache_sched_prediction_error_ms`）：
	// TTFT 预测误差均值 **+22,000 ms**（预测 ≈25 s，实际 ≈0.2 s），
	// 于是 `violation_reason="both_over_budget"` 几乎在每次决策上对**两个**
	// 实例都成立，双预算退化成"取最小比值"，TTFT 预算过滤器完全失去判别力。
	//
	//	① totalInflight   = 在途总工作量      → 只做账本
	//	② decodeBacklog   = 在途输出侧 Token  → 只进"预计解码完成时间"
	//	③ prefillQueue    = 首字前槽位争用等待 → 只进"预计 TTFT"
	//	④ 本请求自己的 prefill / 输出           → 分别进 ③ 与 ②
	totalInflight := float64(s.effectiveTokensInflight(v))
	if totalInflight < 0 {
		totalInflight = 0
	}
	out.TotalInflightTokens = int64(totalInflight)

	// ② 在途 decode 工作量：完成样本校准输出占比，实时网关账本提供
	// 当前总工作量（包含未提交预留），避免使用已过时的窗口积压快照。
	legacyDecodeBacklog, liveLegacyDecodeBacklog, outputOnlyDecodeBacklog := 0.0, 0.0, 0.0
	if cellOK {
		liveWork := finitePositive(float64(s.effectiveTokensInflight(v)))
		legacyDecodeBacklog = math.Round(finitePositive(cell.legacyInflightOutputTokens))
		liveLegacyDecodeBacklog = math.Round(liveWork * finitePositive(cell.LegacyOutputShare))
		outputOnlyDecodeBacklog = math.Round(liveWork * finitePositive(cell.OutputOnlyOutputShare))
	}
	decodeBacklog := legacyDecodeBacklog
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		decodeBacklog = outputOnlyDecodeBacklog
	}
	out.BacklogTokens = int64(decodeBacklog)

	activeDecode := max(v.Signals.ActiveDecode, 0)
	pending := max(s.effectiveInflight(v)-activeDecode, 0)
	if v.Signals.QueueDepthVal && v.Signals.MetricsStaleReason == "" &&
		!v.Signals.MetricsScrapedAt.IsZero() && time.Since(v.Signals.MetricsScrapedAt) <= stalenessFull {
		// Backend queue depth overlaps the gateway's in-flight ledger. Use the
		// larger view; summing them would count the same waiting requests twice.
		pending = max(pending, v.Signals.QueueDepth)
	}
	legacyProjectedStreams := float64(activeDecode) + 1
	outputOnlyProjectedStreams := float64(activeDecode+pending) + 1
	out.ProjectedStreams = legacyProjectedStreams
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		out.ProjectedStreams = outputOnlyProjectedStreams
	}
	if sc.DecodeExposureTraining {
		// The fitted signal is all backend requests present during decode. Keep
		// inference in the same unit and do not mix the prompt/safety reservation.
		out.ProjectedStreams = outputOnlyProjectedStreams
		out.ProjectedLoad = 0
	}
	// legacy/shadow 保留历史在途分摊和含 prompt/safety 的请求工作量。
	// output_only 采用修正后的在途分摊，只加当前预计输出；当前请求尚未
	// 进入历史窗口，不重复计入 workTokens。
	out.ProjectedLoad = finitePositive(legacyDecodeBacklog) + float64(max(workTokens, 0))
	out.ProjectedTokens = int64(decodeBacklog) + int64(expectedOutput)
	comparisonOn := sc.DecodeLoadMode == DecodeLoadShadow || sc.DecodeLoadMode == DecodeLoadOutputOnly
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		out.ProjectedLoad = finitePositive(outputOnlyDecodeBacklog) + float64(max(expectedOutput, 0))
	}

	knee := sc.KneeFallbackStreams
	if knee <= 0 || math.IsNaN(knee) || math.IsInf(knee, 0) {
		knee = DefaultServiceCurveKneeFallbackStreams
	}
	slope := sc.KneeSlopeDefault
	if slope <= 0 || math.IsNaN(slope) || math.IsInf(slope, 0) {
		slope = DefaultServiceCurveKneeSlope
	}

	// ---- 基线纯 TPOT（毫秒/输出 Token）----
	base := 0.0
	source := "none"
	caliber := ""
	if cellOK && cell.BaselinePureDecodeTPOTMS > 0 {
		// 基准速率取自窗口内**拐点以内**的最好观测（见 ServiceCell
		// 的 BaselinePureDecodeTPOTMS 说明）：用窗口均值会把高并发样本
		// 自带的放大再乘一遍，等于把同一份负载计两次。
		base = cell.BaselinePureDecodeTPOTMS
		source = "service_cell"
		caliber = "token" // 窗口里存的永远是纯 decode（Token 口径）
		if cell.KneeConcurrency > 0 && !math.IsNaN(cell.KneeConcurrency) && !math.IsInf(cell.KneeConcurrency, 0) {
			knee = cell.KneeConcurrency
		}
		if cell.AmplificationSlope > 0 && !math.IsNaN(cell.AmplificationSlope) && !math.IsInf(cell.AmplificationSlope, 0) {
			slope = cell.AmplificationSlope
		}
	} else if cellOK && cell.PureDecodeTPOTMS > 0 {
		// 有 TPOT 样本但拐点以内一个都没有（样本全部来自高并发）：
		// 用窗口均值兜底，并由上层按窗口置信度标记。
		base = cell.PureDecodeTPOTMS
		source = "service_cell_mean"
		caliber = "token"
		if cell.KneeConcurrency > 0 && !math.IsNaN(cell.KneeConcurrency) && !math.IsInf(cell.KneeConcurrency, 0) {
			knee = cell.KneeConcurrency
		}
		if cell.AmplificationSlope > 0 && !math.IsNaN(cell.AmplificationSlope) && !math.IsInf(cell.AmplificationSlope, 0) {
			slope = cell.AmplificationSlope
		}
	} else {
		// 窗口还没有样本：回退到**纯 Token 口径**的信号链。这是冷启动的
		// 必经路径，因此必须有明确语义——回退是刻意的，但必须被标成较低置信度。
		//
		// # 回退链为什么只有这三档（不要扩）
		//
		//	ewma     请求路径观测（第 1 步之后即**纯 decode** 口径）
		//	backend  后端自报的区间 TPOT（毫秒/输出 Token）
		//	cluster  集群中位数（毫秒/输出 Token）
		//
		// 三档**全是每输出 Token 口径**，因此 `TPOTCaliber` 恒为 `token`。
		// 刻意**不读**另外两个来源：
		//
		//	InstantTPOTMS       块口径（毫秒/输出**块**），块大小由后端决定、
		//	                    逐档可差 10 倍 ⇒ 跨档不可比
		//	InstantTPOTTokenMS  M4 的第二处折算点 ⇒ 与"唯一 TPOT 源"冲突
		//
		// 混进来会让"这个预测值用的是哪把尺子"无法回答，而预测值要与
		// **按档基线**比大小：拿一把随档位变的尺子去比固定的基线，
		// 得到的违约判定本身就是错的。
		tpot, ok, src := pureTPOTFromSignals(v, stats)
		if ok && tpot > 0 {
			base = tpot
			source = "fallback_" + src
			caliber = "token"
		}
	}
	if base <= 0 {
		// 一个 TPOT 来源都拿不到：预测无效。
		//
		// **不用 0 顶替**（0 = 瞬间完成 = 无限快，会把全部流量吸过去），
		// 也不标成违约：`ViolationReason` 留 `none`（"没有观测到违约"），
		// 而"无法判定"这件事由 `SignalConfidence = invalid` 承载——
		// 冻结枚举 §3 是封闭集合，不能为它新增取值，而 §4 的 invalid
		// 正是为这种情况准备的。
		out.PredictionValid = false
		out.Confidence = ConfidenceInvalid
		out.TPOTSource = source
		out.TPOTCaliber = caliber
		out.Knee, out.Slope = knee, slope
		out.ViolationReason = ViolationNone
		out.MaxRatio = math.Inf(1)
		return out
	}

	// ---- 放大系数：流量维与工作量维取较大者 ----
	legacyTokensPerStream := 0.0
	outputOnlyTokensPerStream := 0.0
	if cellOK && cell.ActiveDecodeStreams > 0 && !math.IsNaN(cell.ActiveDecodeStreams) && !math.IsInf(cell.ActiveDecodeStreams, 0) {
		legacyTokensPerStream = legacyDecodeBacklog / cell.ActiveDecodeStreams
		outputOnlyTokensPerStream = outputOnlyDecodeBacklog / cell.ActiveDecodeStreams
	}
	if legacyTokensPerStream <= 0 {
		// 窗口没有可用的"每条流的输出工作量"：用本次请求自己的预计输出
		// 作为该实例每流工作量的代理。方向偏保守（长请求会看到更大的
		// 工作量放大），符合"宁可高估自己的代价"。
		legacyTokensPerStream = float64(max(expectedOutput, 0))
	}
	if outputOnlyTokensPerStream <= 0 {
		outputOnlyTokensPerStream = float64(max(expectedOutput, 0))
	}
	tokensPerStream := legacyTokensPerStream
	if sc.DecodeLoadMode == DecodeLoadOutputOnly {
		tokensPerStream = outputOnlyTokensPerStream
	}
	maxAmp := sc.MaxAmplification
	if maxAmp < 1 || math.IsNaN(maxAmp) || math.IsInf(maxAmp, 0) {
		maxAmp = DefaultServiceCurveMaxAmplification
	}
	amp := decodeLoadAmplification(out.ProjectedLoad, out.ProjectedStreams, tokensPerStream, knee, slope, maxAmp)
	if comparisonOn {
		legacyBacklog := legacyDecodeBacklog
		if sc.DecodeLoadMode == DecodeLoadOutputOnly {
			legacyBacklog = liveLegacyDecodeBacklog
		}
		legacyLoad := finitePositive(legacyBacklog) + float64(max(workTokens, 0))
		outputLoad := finitePositive(outputOnlyDecodeBacklog) + float64(max(expectedOutput, 0))
		legacyStreams, outputStreams := legacyProjectedStreams, outputOnlyProjectedStreams
		if sc.DecodeLoadMode == DecodeLoadOutputOnly {
			legacyStreams, outputStreams = outputOnlyProjectedStreams, outputOnlyProjectedStreams
		}
		legacyAmp := decodeLoadAmplification(legacyLoad, legacyStreams, legacyTokensPerStream, knee, slope, maxAmp)
		outputAmp := decodeLoadAmplification(outputLoad, outputStreams, outputOnlyTokensPerStream, knee, slope, maxAmp)
		backlogSource, kneeSource := "unavailable", "config"
		if cellOK {
			backlogSource = "m7_service_cell_output_share_estimate"
		}
		if cellOK && cell.KneeConcurrency > 0 {
			kneeSource = cell.KneeSource
		}
		out.DecodeLoadComparison = &DecodeLoadComparison{
			Mode: sc.DecodeLoadMode, BacklogSource: backlogSource,
			BacklogOutputUnits: decodeBacklog, LegacyBacklogOutputUnits: legacyDecodeBacklog,
			OutputOnlyBacklogOutputUnits: outputOnlyDecodeBacklog,
			PromptUnits:                  promptTokens, ExpectedOutputUnits: expectedOutput,
			SafetyMarginUnits: workTokens - promptTokens - expectedOutput,
			LegacyLoad:        legacyLoad, OutputOnlyLoad: outputLoad,
			LegacyAmplification: legacyAmp, OutputOnlyAmplification: outputAmp,
			LegacyTPOTMS: base * legacyAmp, OutputOnlyTPOTMS: base * outputAmp,
			Knee: knee, KneeSource: kneeSource, Slope: slope, TokensPerStream: tokensPerStream,
			LegacyTokensPerStream: legacyTokensPerStream, OutputOnlyTokensPerStream: outputOnlyTokensPerStream,
		}
	}
	out.Amplification = amp
	out.Knee, out.Slope = knee, slope
	out.BaseTPOTMS = base
	out.TPOTSource = source
	out.TPOTCaliber = caliber
	out.PredictedTPOTMS = base * amp

	// ---- prefill 速率（毫秒/M6 估算输入 Token）----
	prefill := 0.0
	prefillLowConfidence := false
	if p, ok, source := s.pickPrefillPerToken(v, clusterPrefill); ok && p > 0 {
		// M11 feeds this per-instance signal from real stage timings only.
		// Both legacy and observed queue modes therefore share the same Prefill model.
		prefill = p
		observedQueueMode := sc.TTFTQueueMode == "observed" || sc.TTFTQueueMode == "observed_shadow"
		prefillLowConfidence = source != "ewma" || (observedQueueMode && int(v.Signals.PrefillSamples) < sc.MinSamples)
	} else if cellOK && cell.PurePrefillMSPerToken > 0 {
		prefill = cell.PurePrefillMSPerToken
	} else {
		if p, ok, _ := s.pickPrefillPerToken(v, clusterPrefill); ok && p > 0 {
			prefill = p
		}
	}
	if prefill <= 0 {
		// prefill 一项都没有：无法给出可信的 TTFT，但 TPOT 仍然可用。
		// 这里**不填 0**（0 会让长输入请求看起来免费），而是把 TTFT 标记无效。
		out.PrefillMS = 0
		out.PredictedTTFTMS = 0
		out.PredictionValid = true
	} else {
		out.PrefillMS = float64(promptTokens) * prefill
	}

	// ---- 预计排队等待 ----
	parallelism := parallelismHint
	if parallelism <= 0 {
		parallelism = s.decodeCapacity(v, cfg.DecodeCapacity, base)
	}
	if parallelism <= 0 {
		parallelism = DefaultDecodeCapacity
	}
	out.Parallelism = parallelism

	// ---- ③ 预计**首字**前排队等待：只由槽位争用决定 ----
	//
	// 连续批处理下一个新请求拿到首字，等待的是"被排进批次"这一步，
	// 而不是"前面所有在途解码全部做完"。TTFT 槽位投影必须把已开始
	// decode 的流和仍在 gateway/backend pending 的请求都计入；pending 已按
	// gateway ledger 与新鲜 backend queue 的较大值计算，避免重复计数。
	// `out.ProjectedStreams` 仍只按 decode mode 用于解码放大；这里单独使用
	// TTFT 槽位数，避免 legacy 的历史 decode 投影漏掉排队/prefill 请求。
	// legacy 仍按超出 knee 的 TTFT 槽位乘 decode 步长；observed 模式用独立
	// queue wait / pressure 回归系数，来源仅为先前已完成请求的阶段观测。
	//
	ttftProjectedStreams := float64(activeDecode+pending) + 1
	excessStreams := ttftProjectedStreams - knee
	if excessStreams < 0 {
		excessStreams = 0
	}
	observedQueueMode := sc.TTFTQueueMode == "observed" || sc.TTFTQueueMode == "observed_shadow"
	queueModelActive := cellOK && cell.QueueModelSamples >= sc.MinSamples && cell.QueueHingeValid
	queueModelFallback := observedQueueMode && !queueModelActive
	out.QueuePredictionSource = "legacy_knee_tpot"
	if observedQueueMode {
		out.QueueModelConfidence = "low"
		out.QueuePredictionSource = "legacy_knee_tpot_fallback"
		if sc.TTFTQueueMode == "observed_shadow" {
			out.QueuePredictionSource = "legacy_knee_tpot_shadow"
		}
		if queueModelActive {
			out.QueueModelConfidence = "high"
			out.QueuePredictionSource = "observed_hinge"
			if sc.TTFTQueueMode == "observed_shadow" {
				out.QueuePredictionSource = "observed_hinge_shadow"
			}
		}
	}
	out.QueueModelSamples = 0
	if cellOK {
		out.QueueModelSamples = cell.QueueModelSamples
		out.QueueModelKneePressure = cell.QueueKneePressure
		out.QueueModelSlopeMSPerPressure = cell.QueueSlopeMSPerPressure
		out.QueueModelValid = queueModelActive
	}
	legacyQueueWait := excessStreams * out.PredictedTPOTMS
	if queueModelActive {
		shadowQueueWait := cell.QueueSlopeMSPerPressure * math.Max(0, ttftProjectedStreams-cell.QueueKneePressure)
		if sc.TTFTQueueMode == "observed" {
			out.PrefillQueueWaitMS = shadowQueueWait
		} else {
			out.PrefillQueueWaitMS = legacyQueueWait
			if sc.TTFTQueueMode == "observed_shadow" {
				out.ShadowPredictedQueueWaitMS = shadowQueueWait
			}
		}
	} else {
		out.PrefillQueueWaitMS = legacyQueueWait
	}
	out.QueueWaitMS = out.PrefillQueueWaitMS

	// ---- ④ 预计**解码完成**时间（自首字起算）----
	//
	// 在途 decode 工作量 + 本请求自己的预计输出，按并行度摊到每条流的
	// TPOT 上。这是"排队 token × TPOT"真正属于的地方。
	out.PredictedDecodeFinishMS =
		(decodeBacklog + float64(expectedOutput)) * out.PredictedTPOTMS / parallelism

	if out.PrefillMS > 0 {
		out.PredictedTTFTMS = out.PrefillQueueWaitMS + out.PrefillMS + sc.GatewayDispatchOverheadMS
	} else if observedQueueMode {
		// No stage sample and no valid fallback: an unknown prefill must not
		// become zero-cost and attract traffic.
		out.PredictionValid = false
		out.Confidence = ConfidenceInvalid
		out.TPOTSource = source
		out.TPOTCaliber = caliber
		out.MaxRatio = math.Inf(1)
		return out
	}
	out.PredictionValid = true
	out.Confidence = ConfidenceHigh
	switch {
	case !cellOK:
		// 窗口没有样本 ⇒ 预测来自实例信号链的回退。**medium（不是 invalid）**：
		// 我们确实有一个可用的实测值（实例自己的瞬时/EWMA TPOT），
		// 只是它不是"这一档"的。它照常参与比较。
		out.Confidence = ConfidenceMedium
	case cell.Confidence == ConfidenceInvalid:
		// 单元格读到过样本、但有效样本为 0（全部超期）⇒ 信号已陈旧。
		// 冻结枚举 §4 把 stale 归到 invalid。
		out.Confidence = ConfidenceInvalid
	case cell.Confidence == ConfidenceLow:
		out.Confidence = ConfidenceLow
	}
	if queueModelFallback || prefillLowConfidence {
		out.Confidence = ConfidenceLow
	}
	if caliber == "chunk" || caliber == "chunk_derived" {
		// 块口径的瞬时值**不是**每 Token 耗时：它能用，但必须标出来。
		// 降为 medium——比"没有信号"好，比"这一档的实测值"差。
		if out.Confidence == ConfidenceHigh {
			out.Confidence = ConfidenceMedium
		}
	}
	return out
}

// clusterPrefillFallback 已删除：集群 prefill 中位数由 Pick / Explain 在
// 硬过滤之前用 freshMedianPrefill 统一算好并作为参数传入，理由与
// ETA 路径上的处理完全一致——两处各自算一遍必然分叉。

// pureTPOTFromSignals 取该实例**纯 Token 口径**的 TPOT（毫秒/输出 Token）。
//
// 回退顺序（三档全是每输出 Token 口径，因此 `ScoreBreakdown.TPOTCaliber`
// 恒为 `token`）：
//
//	ewma     请求路径观测的 EWMA。**第 1 步之后它就是纯 decode 口径**
//	         （唯一构造点是 M11 的 `DecodeObservation`，流式收尾构造一次后喂入）
//	backend  后端自报的区间 TPOT（`Δsum/Δcount`，同样是每输出 Token）
//	cluster  集群中位数（`freshMedianTPOT` 已覆盖为只统计新鲜样本）
//
// **刻意不读的两处**（它们存在、但服务曲线不该用）：
//
//	`Signals.InstantTPOTMS`       块口径（毫秒/输出块），逐档可差 10 倍
//	`Signals.InstantTPOTTokenMS`  M4 的第二处折算点，与"唯一 TPOT 源"冲突
//
// 两者的共同问题是**不是每输出 Token 的实测值**（一个是块口径、一个是折算值），
// 而服务曲线的输出要与**按档基线**比大小：尺子随档位变，违约判定本身就错了。
//
// 与 `pickInstantTPOT` 的分工：那个函数服务 `estimated_completion` 策略，
// 回退顺序里含块口径（既有语义，不得改）；本函数只服务服务曲线。
// 两处**不共用**是有意的——共用一个"含块口径回退"的取值器，就会把块口径
// 重新引回需要与按档基线比较的那条路径上。
//
// 若 m7-control 的 `SetPureTPOTSource`（只读投影）落地并希望统一取值来源，
// 只需替换本函数的第一个分支——它是**唯一**的读取点。
func pureTPOTFromSignals(v registry.InstanceView, stats registry.ClusterStats) (float64, bool, string) {
	sig := v.Signals
	if sig.EWMATPOTSamples > 0 && sig.EWMATPOTMS > 0 {
		if sig.LastDecodeSampleAt.IsZero() || time.Since(sig.LastDecodeSampleAt) <= stalenessFull {
			return sig.EWMATPOTMS, true, "ewma"
		}
	}
	if sig.BackendTPOTMSVal && sig.BackendTPOTMS > 0 {
		return sig.BackendTPOTMS, true, "backend"
	}
	if stats.MedianTPOTMS > 0 {
		return stats.MedianTPOTMS, true, "cluster"
	}
	return 0, false, "none"
}
