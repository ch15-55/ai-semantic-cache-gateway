package api

// 本文件是 B15 共享接口冻结 §1 的落点：`tpot_pure_ms` 的**唯一计算源**。
//
// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 在流式收尾阶段构造**一次** DecodeObservation，并把它交给五个投影面。
//       不做选点、不做准入、不做队列决策（那些在 M7）。
// 允许修改: 本文件、internal/api/ 下的文件。
// 禁止修改: internal/routing/（决策）、internal/cache/（键与前缀规则）、
//           internal/registry/（信号存储）。
// 接口文档: docs/interfaces/api.md
// 改接口时必须同步: docs/interfaces/api.md 的「对外接口」与「变更记录」
// ---

import (
	"encoding/json"
	"math"

	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// DecodeObservation 是冻结 §1 定义的**唯一 TPOT 源**。
//
// 类型本体定义在 M2（`internal/metrics`），因为 M2 不能反向依赖 M11、
// 而 M4 又不得依赖 M2：M11 是唯一同时看得见两侧的模块，因此在这里
// 以别名暴露，让 `?explain=` 的使用方与测试都能引用同一个名字。
//
// ⚠️ **不要在别处再算一遍**：`DecodeMS / max(CompletionTokens-1, 1)`
// 只允许出现在下面的 `newDecodeObservation` 里。合并审查的判据就是
// "仓库里是否还存在第二处 `DecodeMS /` 或 `/ (CompletionTokens-1)`"。
type DecodeObservation = metrics.DecodeObservation

// decodeObservationInput 是构造 DecodeObservation 所需的**原始**输入。
//
// 单独用一个结构体而不是一串位置参数：这里既有布尔位（"有没有观测到"）
// 又有多种时长与计数，位置参数一旦写错顺序（例如把 `GenMS` 与
// `CompletionTokens` 调换）编译器不会报错，而症状是"TPOT 看起来时快时慢"
// ——极难定位。
//
// ⚠️ 这里**没有**排队字段，而且是刻意的：`GenMS` 本身就是"首 Token 时刻 →
// 末 Token 时刻"的纯解码窗口，排队在它之外。曾经存在的 `QueueWaitMS` 会把
// 排队扣两次（见 `newDecodeObservation` 的说明），`TestDecodeObservationInputHasNoQueueField`
// 用反射守住"不得加回来"。
type decodeObservationInput struct {
	// Stream 表示本次请求是流式。非流式拿不到首/末 Token 时刻。
	Stream bool
	// FirstTokenSeen 表示流中确实观察到了首 Token（fields["ttft_ms"] 已写）。
	FirstTokenSeen bool
	// LastTokenSeen 表示已经拿到末 Token 的锚点，即流末 usage 分片被成功解析。
	LastTokenSeen bool
	// GenMS 是"末 token 时刻 − 首 token 时刻"（毫秒）。
	//
	// ⚠️ **它已经是纯解码区间**：调用方由**两个时刻**相减得到（`firstTokenAt`
	// → 收尾时刻），而不是"自请求起点的时长 − 排队扣除"。排队发生在首 Token
	// 之前，天然在窗口之外。**这里不得再有任何"扣排队"的修正项**：
	// 曾经存在的 `QueueWaitMS` 字段与 `decodeMS = GenMS − QueueWaitMS` 把排队
	// 减了两次（`GenMS` 已不含排队），后果见 `newDecodeObservation` 的说明。
	GenMS float64
	// CompletionTokens 来自后端 usage 分片或 `timings.predicted_n`；
	// **不得**用 SSE 块数近似。
	CompletionTokens int64
}

// decodeMSFloor 是分母的下界。
//
// 冻结 §1 把公式逐字写成 `DecodeMS / max(CompletionTokens-1, 1)`：
// 分母为 0 会得到 +Inf，而 +Inf 会让 JSON 编码失败、也会污染直方图。
// 用 1 而不是"跳过"是为了让字段永远有一个确定的数值——是否可用由
// `Valid` 表达，不由"字段在不在"表达。
func decodeMSFloor(tokens int64) float64 {
	if tokens <= 1 {
		return 1
	}
	return float64(tokens - 1)
}

// newDecodeObservation 是**全仓唯一的纯解码 TPOT 计算点**（冻结 §1）。
//
// 调用点只有一个：M11 的流式收尾（`recordStreamMetrics`）。
// 构造出来的对象是**不可变**的（值类型），由调用方分发给五个投影面：
//
//	访问日志        fields["decode_observation"] 与扁平字段 tpot_pure_ms / decode_ms
//	Prometheus      ObserveDecodeObservation（decode_seconds + decode_tpot_seconds）
//	                RecordDecodeObservation（decode_observation_total{reason}）
//	Registry        inst.OnRequestDecodeUnit(alpha, obs.TPOTPureMS, …)
//	?explain=       近期信号（StatsCollector 保留每个实例最近一次的观测）
//	调度器 EWMA     与 Registry 同一路（M7 从 M4 的 EWMA 读，不自己算）
//
// # Reason 的判定顺序（固定，不得颠倒）
//
//	① 非流式              → not_streaming
//	② 没看到首 Token       → no_first_token
//	③ 没拿到末 Token/usage → no_last_token
//	④ 生成区间 ≤ 0         → gen_ms_le_0
//	⑤ 输出 Token ≤ 1       → completion_tokens_le_1
//	⑥ 剥完排队后 ≤ 0       → gen_ms_le_0
//	⑦ 其余                 → ok
//
// 顺序不能颠倒：先判"有没有观测"再判"观测值合不合理"，否则
// 一个非流式请求会被写成 `completion_tokens_le_1`，把"根本没测"伪装成
// "测了但太短"——两者的处置方式完全不同（前者是网关的问题，后者是流量形态）。
func newDecodeObservation(in decodeObservationInput) DecodeObservation {
	obs := DecodeObservation{CompletionTokens: in.CompletionTokens}

	switch {
	case !in.Stream:
		obs.Reason = metrics.DecodeReasonNotStreaming
		obs.TPOTPureMS = 0
		return obs
	case !in.FirstTokenSeen:
		obs.Reason = metrics.DecodeReasonNoFirstToken
		return obs
	case !in.LastTokenSeen:
		obs.Reason = metrics.DecodeReasonNoLastToken
		return obs
	case in.GenMS <= 0:
		obs.Reason = metrics.DecodeReasonGenMSLE0
		return obs
	case in.CompletionTokens <= 1:
		obs.Reason = metrics.DecodeReasonTokensLE1
		return obs
	}

	// ---- 没有"扣排队"这一步（裁决：结构上消除双减法）----
	//
	// 改动前这里写着 `decodeMS := in.GenMS - in.QueueWaitMS`，理由看起来无懈可击
	// （"排队发生在首 Token 之前，而纯解码只谈首 → 末这一段"）。但 `GenMS` 本身
	// 就是"末 Token 时刻 − 首 Token 时刻"——**排队从来就不在它里面**。
	// 于是那次减法把排队扣了两次：
	//
	//	· 排队过的请求 `tpot_pure_ms` 系统性偏低（实测一条 `ratio=3.04`，
	//	  即网关值只有后端自报值的 1/3.04）；
	//	· 排队时长 ≥ 解码时长的请求落进 `gen_ms_le_0` 而**整条退出卡尺**。
	//
	// 第二条比第一条严重得多：被剔掉的恰是"排队最久"的样本，因此纯解码 TPOT 的
	// P95/P99 在**过载时被系统性拉快**——那是**卡尺内部的幸存者偏差**，
	// 而它不会自己显形（幸存样本本身每一个都算得"对"）。删除这一步之后，
	// 偏差方向由"卡尺剔除"这一件事重新变成"看得见的计数"（见下）。
	//
	// ⚠️ 义务：**因窗口不可用/非正而退出卡尺的请求必须被计数并单独报告**。
	// 它们已经是 `decode_observation_total{reason="gen_ms_le_0"}` /
	// `{reason="completion_tokens_le_1"}` 的一部分（`Valid=false` 也必须计数，
	// 见 `publishDecodeObservation` 的 ②）。任何引用 TPOT 分位的报告都要同时
	// 给出"剔除条数 / 总条数"，否则 P99 的偏差方向不可判定。
	decodeMS := in.GenMS
	if decodeMS <= 0 {
		// 非正的纯解码窗口说明"首/末 Token 这次没测准"（例如流在一毫秒内结束）。
		// 此时**不写 0**——写 0 会把"测不出来"混进"解码耗时为零"，
		// 与 parseUsage 拒绝把解析失败当成 0 是同一条约定。
		obs.Reason = metrics.DecodeReasonGenMSLE0
		return obs
	}

	obs.DecodeMS = decodeMS
	obs.TPOTPureMS = decodeMS / decodeMSFloor(in.CompletionTokens)
	obs.Valid = true
	obs.Reason = metrics.DecodeReasonOK
	return obs
}

// cacheReplayObservation 是命中/回放请求的观测占位（冻结 §1 禁令）。
//
// 命中与回放（HIT / MERGED / L3 语义命中）**没有经过后端 decode**，
// 因此不产生任何耗时观测。这里仍然返回一个对象、并记一次
// `decode_observation_total{reason="cache_replay"}`，是为了让这条禁令
// **可被计数验证**：如果禁用逻辑失效（回放的 0 值混进 TPOT 分位），
// 这个计数会与 `cache_layer_hits_total` 对不上账，一眼可见。
//
// `Valid` 恒为 false，因此它绝不会进入 EWMA、分位或吞吐。
func cacheReplayObservation() DecodeObservation {
	return DecodeObservation{Valid: false, Reason: metrics.DecodeReasonCacheReplay}
}

// inclusiveTPOTMS 是**含网关排队**的每输出 Token 耗时（毫秒）——
// 既有 `routecache_tpot_seconds` 的口径。
//
// 它与 `newDecodeObservation` 里的纯解码 TPOT 是**两个物理量**，
// 因此是两个公式而不是一个：`tpot_seconds` 是已发布的对外口径
// （它的分子里混着网关排队时间），既不改名也不改数值语义。
//
// 为什么仍然把它单独写成一个函数：让"除以 (输出 Token 数 − 1)"这件事
// 在全仓**只有两个出现点、且都在本文件里**，从而可以被一条测试机械地
// 守住（见 `TestSingleTPOTComputationSite`）——那正是冻结 §1 的判据。
//
// 返回 false 表示本次算不出含排队的 TPOT（条件与改动前逐条一致：
// 输出 Token 数 > 1、genMS > 0）。
func inclusiveTPOTMS(genMS float64, completionTokens int64) (float64, bool) {
	if completionTokens <= 1 || genMS <= 0 {
		return 0, false
	}
	return genMS / decodeMSFloor(completionTokens), true
}

// MeanTokenIntervalMS computes the mean interval after the first token.
// Callers supply the elapsed window in milliseconds and the total output count.
func MeanTokenIntervalMS(genMS float64, completionTokens int64) (float64, bool) {
	return inclusiveTPOTMS(genMS, completionTokens)
}

// caliberPureDecode 是访问日志 `tpot_caliber` 的唯一取值（枚举只有一个值）。
//
// 为什么是一个只有一个取值的枚举而不是一个布尔：口径是一个**名字**，
// 未来若新增第二种口径（例如按块计的 TPOT），这里加一个取值即可，
// 而消费方的判断逻辑不必重写。
const caliberPureDecode = "pure_decode"

// decodeAnchor* 是访问日志 `decode_anchor` 的唯一取值集合（枚举，只许新增）。
//
// 它回答的是**"这一次的输出 Token 数是从哪来的"**——这是一个此前无法从日志
// 回答的问题，而它决定了 `tpot_pure_ms` 的可用性：
//
//	usage    OpenAI 标准 usage 分片（vLLM / Mock 默认就有；llama.cpp 只在
//	         客户端显式要求 `stream_options.include_usage` 时才发）
//	timings  后端自报的 `timings.predicted_n`（llama.cpp **无条件**返回，且
//	         只在末块出现）
//	none     两者都没有 ⇒ 末 Token 锚点未知，`reason` 会是 `no_last_token`
//
// 为什么需要一个**独立字段**而不是新增一个 `reason` 取值：`reason` 的取值
// 集合是 M2 冻结的口径（`metrics.DecodeReasons`，7 项，有测试逐位守住），
// 新增取值属于改 M2 契约。本字段在 M11 自己的访问日志里表达同一件事，
// 不触碰 M2 的枚举——"缺 usage"与"缺 timings"因此不必共用一个名字。
const (
	decodeAnchorUsage   = "usage"
	decodeAnchorTimings = "timings"
	decodeAnchorNone    = "none"
)

// serviceCurveTPOTSample 是 M7 服务曲线专用训练样本。它与兼容保留的
// delivery-window TPOT 分开：只有后端明确给出的生成 TPOT 与输出量同时
// 存在且一致时才有效。SSE 内容聚合方式不参与其计算。
type serviceCurveTPOTSample struct {
	DecodeMS float64
	Output   int64
	TPOTMS   float64
	Source   string
	Unit     string
	Valid    bool
	Reason   string
}

const serviceCurveTPOTContract = "completed_generation_v2"

func newServiceCurveTPOTSample(t routing.PerRequestTimings, timingsKnown, usageSeen bool, usageOutput int) serviceCurveTPOTSample {
	s := serviceCurveTPOTSample{
		Source: "none",
		Unit:   "ms/backend_output_token",
		Reason: "backend_timing_unavailable",
	}
	if !timingsKnown {
		return s
	}
	s.Source = "response.timings.predicted_per_token_ms"
	if !t.PredictedNOk || !t.PredictedPerTokenMSOk {
		s.Reason = "backend_timing_or_output_missing"
		return s
	}
	s.Output = t.PredictedN
	if t.PredictedN <= 1 {
		s.Reason = "output_units_le_1"
		return s
	}
	if t.PredictedPerTokenMS <= 0 || math.IsNaN(t.PredictedPerTokenMS) || math.IsInf(t.PredictedPerTokenMS, 0) {
		s.Reason = "backend_timing_invalid"
		return s
	}
	if t.PredictedMSOk {
		windowFromPerToken := t.PredictedPerTokenMS * float64(t.PredictedN-1)
		if t.PredictedMS <= 0 || math.IsNaN(t.PredictedMS) || math.IsInf(t.PredictedMS, 0) ||
			math.Abs(t.PredictedMS-windowFromPerToken)/windowFromPerToken > 0.05 {
			s.Reason = "backend_timing_window_mismatch"
			return s
		}
	}
	if usageSeen && int64(usageOutput) != t.PredictedN {
		s.Reason = "output_units_mismatch"
		return s
	}
	s.TPOTMS = t.PredictedPerTokenMS
	s.DecodeMS = t.PredictedPerTokenMS * float64(t.PredictedN-1)
	s.Valid = true
	s.Reason = "ok"
	return s
}

type mockDiagnosticTiming struct {
	Contract           string  `json:"contract"`
	GenerationComplete bool    `json:"generation_complete"`
	DecodeWallMS       float64 `json:"decode_wall_ms"`
	OutputWorkUnits    int64   `json:"output_work_units"`
	OutputWorkUnit     string  `json:"output_work_unit"`
}

func newMockDiagnosticTPOTSample(payload []byte, usageSeen bool, usageOutput int) serviceCurveTPOTSample {
	s := serviceCurveTPOTSample{Source: "none", Unit: "ms/mock_output_work_unit", Reason: "mock_diagnostic_unavailable"}
	var env struct {
		MockDiagnostic *mockDiagnosticTiming `json:"mock_diagnostic"`
	}
	if len(payload) == 0 || json.Unmarshal(payload, &env) != nil || env.MockDiagnostic == nil {
		return s
	}
	m := *env.MockDiagnostic
	s.Source = "response.mock_diagnostic.decode_wall_ms"
	if m.Contract != "mock_decode_v1" || m.OutputWorkUnit != "mock_output_work_unit" || !m.GenerationComplete {
		s.Reason = "mock_diagnostic_contract_mismatch"
		return s
	}
	if m.OutputWorkUnits <= 1 || m.DecodeWallMS <= 0 || math.IsNaN(m.DecodeWallMS) || math.IsInf(m.DecodeWallMS, 0) {
		s.Reason = "backend_timing_invalid"
		return s
	}
	if usageSeen && int64(usageOutput) != m.OutputWorkUnits {
		s.Reason = "output_units_mismatch"
		return s
	}
	s.Output = m.OutputWorkUnits
	s.DecodeMS = m.DecodeWallMS
	// Mock's own contract times every modeled work unit, including the first;
	// unlike llama.cpp, its measured window therefore contains N units.
	s.TPOTMS = m.DecodeWallMS / float64(m.OutputWorkUnits)
	s.Valid = true
	s.Reason = "ok"
	return s
}

func serviceCurveTPOTUnavailableReason(stream, complete, canceled, cacheReplay bool) string {
	switch {
	case cacheReplay:
		return "cache_replay"
	case canceled:
		return "client_canceled"
	case !stream:
		return "not_streaming"
	case !complete:
		return "incomplete_stream"
	default:
		return "backend_timing_unavailable"
	}
}

// publishDecodeObservation 把**同一个** DecodeObservation 分发到五个投影面。
//
// 这是冻结 §1"五处写入必须来自同一个不可变值"的唯一实现点。
// 任何一处需要这个数时都从这里取，不得自己再算一遍。
//
//	① 访问日志     decode_observation（结构化同一对象）+ 向后兼容的扁平字段
//	② Prometheus   ObserveDecodeObservation（两个直方图）+ RecordDecodeObservation
//	③ Registry     **不在这里**——由调用方紧跟着用它喂 `OnRequestDecodeUnit`，
//	               因为 M4 不得依赖 M2，只能收标量；但标量取自同一个对象
//	④ ?explain=    StatsCollector 保留每个实例最近一次的观测
//	⑤ 预测偏差     与 M7 的 predicted_tpot_ms 配对，写 sched_prediction_error_ms
//
// **向后兼容**：`decode_ms` 与 `tpot_pure_ms` 两个既有字段的名字与含义
// 一字未改（`decode_ms` 在测得出来时写；`tpot_pure_ms` 在算得出来时写，
// 算不出来时**字段不存在**而不是写 0）。新增的三个字段
// （`decode_observation` / `decode_observation_reason` / `tpot_pure_valid`）
// 与恒等字段 `tpot_caliber` 让"这一次的 TPOT 是什么口径"永远可判定。
func (s *Server) publishDecodeObservation(
	fields map[string]any,
	obs DecodeObservation,
	model, class string,
	inst *registry.Instance,
) {
	if fields == nil {
		return
	}
	backendID, _ := fields["backend_id"].(string)
	if inst != nil && inst.ID != "" {
		backendID = inst.ID
	}
	if obs.Reason == metrics.DecodeReasonCacheReplay {
		backendID = "cache"
	}

	// ① 访问日志：同一个对象 + 向后兼容的扁平字段。
	fields["decode_observation"] = obs
	fields["decode_observation_reason"] = obs.Reason
	fields["tpot_caliber"] = caliberPureDecode
	fields["tpot_pure_valid"] = obs.Valid
	fields["visible_delivery_tpot_source"] = "gateway.first_visible_content_to_stream_end"
	fields["visible_delivery_tpot_unit"] = "ms/output_unit_total_minus_one"
	fields["visible_delivery_tpot_valid"] = obs.Valid
	if obs.Valid {
		fields["visible_delivery_tpot_ms"] = obs.TPOTPureMS
		fields["visible_delivery_tpot_exclusion_reason"] = "not_used_for_service_curve_training_window_mismatch"
	} else {
		fields["visible_delivery_tpot_exclusion_reason"] = obs.Reason
	}
	if obs.DecodeMS > 0 {
		fields["decode_ms"] = int64(obs.DecodeMS)
	}
	if obs.Valid {
		fields["tpot_pure_ms"] = obs.TPOTPureMS
		addTPOTPredictionResidual(fields, obs)
	}

	// ② Prometheus。
	if s.metrics != nil {
		s.metrics.ObserveDecodeObservation(model, class, backendID, obs)
		s.metrics.RecordDecodeObservation(obs.Reason, backendID)

		// ⑤ 预测偏差：M7 的 predicted_tpot_ms 与本次**实测的纯解码 TPOT**
		// 同口径（两者都来自这个观测链路），因此可以直接相减。
		// 实际值不可用时**不写**——用 0 当实际值会画出一条贴着 y=x 的假直线。
		if tier, ok := metrics.NormalizeTier(class); ok {
			if predicted, ok := fields["predicted_tpot_ms"].(float64); ok {
				observePredictionError(s.metrics, metrics.KindTPOT, tier, predicted, obs.TPOTPureMS, obs.Valid)
			}
		}
	}

	// ④ ?explain= 的近期信号 + ③ 滚动窗口（P95 / P99 与直方图必须同源）。
	if s.stats != nil && obs.Reason != metrics.DecodeReasonCacheReplay {
		s.stats.observeDecode(s.metrics, backendID, model, class, obs)
	}
}

func addTPOTPredictionResidual(fields map[string]any, obs DecodeObservation) {
	if fields == nil || !obs.Valid || obs.TPOTPureMS <= 0 {
		return
	}
	cacheStatus, _ := fields["cache_status"].(string)
	if cacheStatus == "HIT" || cacheStatus == "MERGED" || cacheStatus == "STORED_HIT" || cacheStatus == "MERGE_WAITER" {
		return
	}
	predicted, ok := fields["predicted_tpot_ms"].(float64)
	if !ok || predicted <= 0 {
		return
	}
	fields["tpot_prediction_residual_valid"] = true
	fields["tpot_prediction_residual_ms"] = obs.TPOTPureMS - predicted
}

// finalizeDecodeCaliber 保证**每一条**请求都带可判定口径的字段。
//
// 由 `logAccess` 在写出日志前调用一次（幂等：`fields["decode_observation"]`
// 一旦存在就直接返回）。它覆盖的是那些**根本没走到流式收尾**的请求：
//
//	非流式请求、客户端取消、上游中断、缓存回放、选点失败……
//
// 这些请求本来就没有 decode 观测，问题不在于"补一个数"，而在于
// **让读取方立刻看出"这条请求里没有可用 TPOT，因为 X"**。
// 没有这一步时，日志里"没有 tpot_pure_ms"这一个现象对应着六七种成因，
// 排查只能靠猜。
func (s *Server) finalizeDecodeCaliber(fields map[string]any) {
	if fields == nil {
		return
	}
	s.finalizeServiceCurveTPOT(fields)
	if _, ok := fields["decode_observation"]; ok {
		return
	}
	stream, _ := fields["stream"].(bool)
	obs := DecodeObservation{Reason: metrics.DecodeReasonNoLastToken}
	if !stream {
		obs.Reason = metrics.DecodeReasonNotStreaming
	}
	backendID, _ := fields["backend_id"].(string)
	fields["decode_observation"] = obs
	fields["decode_observation_reason"] = obs.Reason
	fields["tpot_caliber"] = caliberPureDecode
	fields["tpot_pure_valid"] = false
	if s.metrics != nil {
		// 只计数、不写两个耗时直方图：这里没有 DecodeMS。
		s.metrics.RecordDecodeObservation(obs.Reason, backendID)
	}
}

func (s *Server) finalizeServiceCurveTPOT(fields map[string]any) {
	if _, ok := fields["service_curve_tpot_contract"]; ok {
		return
	}
	stream, _ := fields["stream"].(bool)
	cacheStatus, _ := fields["cache_status"].(string)
	terminal, _ := fields["terminal"].(string)
	status, _ := fields["status"].(int)
	fields["service_curve_tpot_contract"] = serviceCurveTPOTContract
	fields["service_curve_tpot_source"] = "none"
	fields["service_curve_tpot_unit"] = "ms/backend_output_token"
	fields["service_curve_tpot_valid"] = false
	reason := serviceCurveTPOTUnavailableReason(
		stream, false, terminal == "client_canceled" || status == statusClientClosedRequest,
		cacheStatus == cacheStatusHit || cacheStatus == cacheStatusMerged || cacheStatus == "STORED_HIT" || cacheStatus == "MERGE_WAITER",
	)
	fields["service_curve_tpot_reason"] = reason
	fields["service_curve_tpot_exclusion_reason"] = reason
}

// ------------------------------------------------------------------ 被冻结 §1 取代的旧计算点

// 说明（审计用）：改动前纯解码 TPOT 在**三处**各算一遍——
//
//	internal/api/server.go        fields["tpot_pure_ms"] = decodeMS / (completionTokens-1)
//	internal/api/server.go        s.stats.ObserveDecodeTPOT(…, decodeMS/1000/(completionTokens-1))
//	internal/metrics/metrics.go   ObserveDecode 内部 decodeMS/1000/(completionTokens-1)
//
// 三处的输入相同，所以历史上"看起来一致"；但只要有任意一处改了取整、
// 改了口径或换了条件，直方图、分位数与日志就会悄悄分叉，而分叉之后
// **没有任何一个面能看出来是谁错了**——这正是冻结 §1 要消除的缺陷。
// 现在它们全部走 `newDecodeObservation`。
