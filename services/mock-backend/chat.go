// 模块边界声明
// 职责 Mock 接口、响应生成和流式输出。
// 接口文档 docs/interfaces/mock-backend.md

package main

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ---- OpenAI 兼容的数据结构 ----

type chatMessage struct {
	Role      string `json:"role"`
	Content   any    `json:"content"`
	Reasoning string `json:"reasoning_content,omitempty"`
}

// streamDelta omits empty role/content fields on SSE delta chunks so OpenAI SSE
// validators (such as gateway cacheStreamEnvelope) do not reject `"role":""`.
type streamDelta struct {
	Role      string `json:"role,omitempty"`
	Content   any    `json:"content,omitempty"`
	Reasoning string `json:"reasoning_content,omitempty"`
}

type chatRequest struct {
	fixtureAnswer       *string
	fixtureFinishReason string
	prefixMessages      []byte
	Model               string          `json:"model"`
	Messages            []chatMessage   `json:"messages"`
	Stream              bool            `json:"stream"`
	Temperature         *float64        `json:"temperature,omitempty"`
	MaxTokens           *int            `json:"max_tokens,omitempty"`
	KVTransfer          json.RawMessage `json:"kv_transfer_params,omitempty"`
}

type usage struct {
	PromptTokens      int                    `json:"prompt_tokens"`
	CompletionTokens  int                    `json:"completion_tokens"`
	TotalTokens       int                    `json:"total_tokens"`
	CompletionDetails *mockCompletionDetails `json:"completion_tokens_details,omitempty"`
}

type mockCompletionDetails struct {
	ReasoningTokens int `json:"reasoning_tokens"`
}

func (e *Engine) chatUsage(prompt, content int) *usage {
	totalOutput := content + e.reasoningTokens
	u := &usage{PromptTokens: prompt, CompletionTokens: totalOutput, TotalTokens: prompt + totalOutput}
	if e.reasoningTokens > 0 {
		u.CompletionDetails = &mockCompletionDetails{ReasoningTokens: e.reasoningTokens}
	}
	return u
}

func mockReasoningToken(index int) string { return fmt.Sprintf("思考%d。", index+1) }

type choice struct {
	Index        int          `json:"index"`
	Message      *chatMessage `json:"message,omitempty"`
	Delta        *streamDelta `json:"delta,omitempty"`
	FinishReason *string      `json:"finish_reason"`
}

type chatResponse struct {
	ID             string                `json:"id"`
	Object         string                `json:"object"`
	Created        int64                 `json:"created"`
	Model          string                `json:"model"`
	Choices        []choice              `json:"choices"`
	Usage          *usage                `json:"usage,omitempty"`
	MockDiagnostic *mockDecodeDiagnostic `json:"mock_diagnostic,omitempty"`
}

// mockDecodeDiagnostic is an opt-in Mock-only measurement. Its unit is
// intentionally named so it cannot be mistaken for tokenizer output.
type mockDecodeDiagnostic struct {
	Contract           string  `json:"contract"`
	GenerationComplete bool    `json:"generation_complete"`
	DecodeWallMS       float64 `json:"decode_wall_ms"`
	OutputWorkUnits    int     `json:"output_work_units"`
	OutputWorkUnit     string  `json:"output_work_unit"`
	DecodeWallTPOTMS   float64 `json:"decode_wall_tpot_ms,omitempty"`
}

// requestStageLog uses durations relative to Mock receipt so its values share
// one process-local monotonic clock. It intentionally contains no request body.
type requestStageLog struct {
	PDStage                    string  `json:"pd_stage,omitempty"`
	PDKVSessionID              string  `json:"pd_kv_session_id,omitempty"`
	PDRemoteEngine             string  `json:"pd_remote_engine_id,omitempty"`
	PDHandoffWallMS            float64 `json:"pd_kv_handoff_wall_ms,omitempty"`
	AnswerFixtureMatched       *bool   `json:"answer_fixture_matched,omitempty"`
	AnswerFixtureSHA256        string  `json:"answer_fixture_sha256,omitempty"`
	AnswerFixtureRequestSHA256 string  `json:"answer_fixture_request_sha256,omitempty"`
	Event                      string  `json:"event"`
	RequestID                  string  `json:"request_id,omitempty"`
	BackendID                  string  `json:"backend_id"`
	Stream                     bool    `json:"stream"`
	Status                     string  `json:"status"`
	QueueRuleMS                float64 `json:"queue_rule_ms"`
	QueueWallMS                float64 `json:"queue_wall_ms"`
	PrefillRuleMS              float64 `json:"prefill_rule_ms"`
	PrefillWallMS              float64 `json:"prefill_wall_ms"`
	PrefixBlockHits            int     `json:"prefix_block_hits,omitempty"`
	PrefixBlockQueries         int     `json:"prefix_block_queries,omitempty"`
	QueueStartElapsedMS        float64 `json:"queue_start_elapsed_ms"`
	QueueEndElapsedMS          float64 `json:"queue_end_elapsed_ms"`
	PrefillStartElapsedMS      float64 `json:"prefill_start_elapsed_ms"`
	PrefillEndElapsedMS        float64 `json:"prefill_end_elapsed_ms"`
	FirstContentElapsedMS      float64 `json:"first_content_elapsed_ms"`
	DecodeStartElapsedMS       float64 `json:"decode_start_elapsed_ms"`
	GenerationDoneElapsedMS    float64 `json:"generation_done_elapsed_ms"`
	DecodeWallMS               float64 `json:"decode_wall_ms"`
	DecodeSleepSumMS           float64 `json:"decode_sleep_sum_ms"`
	DecodeWallTPOTMS           float64 `json:"decode_wall_tpot_ms,omitempty"`
	PDInterferenceSteps        int     `json:"pd_interference_steps,omitempty"`
	PDInterferenceExtraMS      float64 `json:"pd_interference_requested_extra_ms,omitempty"`
	OutputWorkUnits            int     `json:"output_work_units"`
	OutputUnit                 string  `json:"output_unit"`
	QueueThreshold             int     `json:"queue_threshold"`
	QueueSlopeMS               float64 `json:"queue_slope_ms"`
	MaxQueueDelayMS            float64 `json:"max_queue_delay_ms"`
	BatchProfile               string  `json:"batch_profile"`
	BatchThreshold             int     `json:"batch_threshold"`
	BatchSlope                 float64 `json:"batch_slope"`
	BatchMaxMultiple           float64 `json:"batch_max_multiple"`
}

func elapsedMS(since time.Time) float64 { return float64(time.Since(since).Microseconds()) / 1000 }

func logRequestStages(st requestStageLog) {
	st.Event = "mock_request_stages"
	st.OutputUnit = "mock_output_work_unit"
	select {
	case stageLogCh <- st:
	default:
	}
}

func (e *Engine) newID() string {
	return "chatcmpl-mock-" + e.nodeID + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// ---- 请求处理 ----

func (e *Engine) handleChat(w http.ResponseWriter, r *http.Request) {
	requestStarted := time.Now()
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "仅支持 POST")
		return
	}

	// 宕机模拟：用于验证网关的熔断与摘除逻辑。
	if e.down.Load() {
		e.failed.Add(1)
		writeJSONError(w, http.StatusServiceUnavailable, "mock 节点已下线（故障注入）")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, e.maxRequestBodyBytes)
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(e.requestReadTimeout))
	var req chatRequest
	var rawRequest json.RawMessage
	decoder := json.NewDecoder(r.Body)
	var err error
	if e.answerFixture != nil || (e.prefixCacheBlockRunes > 0 && e.prefixCapacity > 0) {
		err = decoder.Decode(&rawRequest)
		if err == nil {
			err = json.Unmarshal(rawRequest, &req)
		}
	} else {
		err = decoder.Decode(&req)
	}
	if err == nil {
		var extra any
		if tailErr := decoder.Decode(&extra); tailErr != io.EOF {
			if tailErr == nil {
				err = fmt.Errorf("expected a single JSON value")
			} else {
				err = tailErr
			}
		}
	}
	if err != nil {
		writeRequestDecodeError(w, err)
		return
	}
	_ = controller.SetReadDeadline(time.Time{})
	cfg := e.runtimeConfig()
	if req.Model == "" {
		writeJSONError(w, http.StatusBadRequest, "缺少 model 字段")
		return
	}
	if len(req.Messages) == 0 {
		writeJSONError(w, http.StatusBadRequest, "缺少 messages 字段")
		return
	}
	requestID := r.Header.Get("X-Request-Id")
	if e.deterministicRequestSeed {
		if requestID == "" {
			var identity [16]byte
			if _, err := cryptorand.Read(identity[:]); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "mock request identity unavailable")
				return
			}
			requestID = hex.EncodeToString(identity[:])
		}
		w.Header().Set("X-Request-Id", requestID)
	}

	stage := requestStageLog{
		RequestID: requestID, BackendID: e.nodeID,
		Stream: req.Stream, Status: "in_progress", FirstContentElapsedMS: -1,
		QueueThreshold: cfg.queueThreshold, QueueSlopeMS: float64(e.queueSlope.Microseconds()) / 1000,
		MaxQueueDelayMS: float64(e.maxQueueDelay.Microseconds()) / 1000,
		BatchProfile:    e.tpotBatchProfile, BatchThreshold: e.tpotBatchThreshold,
		BatchSlope: e.tpotBatchSlope, BatchMaxMultiple: e.tpotMaxMultiple,
	}
	defer func() {
		if stage.Status == "in_progress" {
			stage.Status = "cancelled_or_incomplete"
		}
		logRequestStages(stage)
	}()
	promptTokens := estimatePromptTokens(req.Messages)
	pdStage, transfer, err := e.physicalPD.selectStage(&req, r.Header.Get("X-Request-Id"), promptTokens)
	if err != nil {
		stage.Status = "pd_invalid_request"
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	stage.PDStage = pdStage
	if e.answerFixture != nil && pdStage != mockPDPrefill {
		key, err := fixtureRequestKey(rawRequest)
		if err != nil {
			stage.Status = "answer_fixture_invalid_request"
			writeJSONError(w, http.StatusBadRequest, "invalid fixture request identity")
			return
		}
		answer, matched := e.answerFixture.answers[key]
		stage.AnswerFixtureMatched, stage.AnswerFixtureSHA256, stage.AnswerFixtureRequestSHA256 = &matched, e.answerFixture.sha256, key
		if matched {
			req.fixtureAnswer = &answer
			req.fixtureFinishReason = e.answerFixture.finishReasons[key]
		} else if e.answerFixtureMiss != "legacy" {
			stage.Status = "answer_fixture_unmatched"
			writeJSONError(w, http.StatusUnprocessableEntity, "request not registered in answer fixture")
			return
		}
	}

	// 概率性故障注入。
	//
	// 注入的状态码可配（默认 500）。这个区分很重要：
	// 500 表示"请求被处理了但出错了"，而 502/503/504 表示"后端此刻不可用"。
	// 网关的跨节点重试**只对后者生效**（前者重放可能产生副作用），
	// 因此验证重试必须能注入 503，验证熔断/错误率才用 500。
	if cfg.errorRate > 0 && e.requestFloat(req.Messages, "error") < cfg.errorRate {
		stage.Status = "injected_error"
		e.failed.Add(1)
		writeJSONError(w, cfg.errorStatus, "mock 随机故障（error-rate 注入）")
		return
	}
	if e.overloadErr > 0 && e.requestFloat(req.Messages, "overload") < e.overloadErr {
		stage.Status = "injected_overload"
		e.failed.Add(1)
		writeJSONError(w, http.StatusTooManyRequests, "mock 过载（overload 注入）")
		return
	}
	if e.unavailableRate > 0 && e.requestFloat(req.Messages, "unavailable") < e.unavailableRate {
		stage.Status = "injected_503"
		e.failed.Add(1)
		writeJSONError(w, http.StatusServiceUnavailable, "mock unavailable (unavailable-rate injection)")
		return
	}

	// 排队模型：并发超过阈值后，每个超出量按 queueSlope 线性增加等待时间。
	// 这是复现"高并发下 TTFT 抖动"的关键——没有它，压测时的延迟曲线是平的，
	// 就无法证明网关的调度和缓存真的起作用。
	//
	// 两个必须有的边界（否则 Mock 会在高并发下产生不现实的行为）：
	//
	//  1. **延迟必须有上限**。纯线性增长意味着并发 100 时延迟会到几秒甚至
	//     几十秒，请求全都堆在队列里。真实推理引擎有连续批处理与调度上限，
	//     不会这样无界恶化。
	//
	//  2. **超过承载能力要明确拒绝（503）**，而不是无限排队。
	//     真实引擎在 KV 缓存耗尽时会拒绝新请求。若 Mock 永远接受，
	//     压测就会看到"延迟无限增长但永不失败"这种现实中不存在的形态，
	//     并让上游的熔断逻辑失去触发条件。
	inflight := e.inflight.Add(1)
	defer e.inflight.Add(-1)
	for peak := e.peakInflight.Load(); inflight > peak; peak = e.peakInflight.Load() {
		if e.peakInflight.CompareAndSwap(peak, inflight) {
			break
		}
	}

	if e.maxInflight > 0 && inflight > int64(e.maxInflight) {
		stage.Status = "capacity_rejected"
		e.rejected.Add(1)
		e.failed.Add(1)
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusServiceUnavailable,
			fmt.Sprintf("mock 实例过载：并发 %d 超过上限 %d", inflight, e.maxInflight), "backend_overloaded")
		return
	}

	queueDelay := time.Duration(0)
	if cfg.queueThreshold > 0 && inflight > int64(cfg.queueThreshold) {
		extra := inflight - int64(cfg.queueThreshold)
		queueDelay = time.Duration(extra) * e.queueSlope
		// 加一点抖动，避免所有请求的延迟完全同步。
		queueDelay += time.Duration(e.requestInt(req.Messages, "queue", 0, int(e.queueSlope)))
		if queueDelay > e.maxQueueDelay {
			queueDelay = e.maxQueueDelay
		}
	}
	stage.QueueRuleMS = float64(queueDelay.Microseconds()) / 1000

	// 输入越长，prefill 越久：按每 100 token 增加一次基础时延的比例估算。
	prefillDelay := cfg.baseLatency + time.Duration(promptTokens/100)*cfg.baseLatency/4

	// Preserve the original whole-prefix lookup and timing when block mode is off.
	var blocks []string
	prefillWorkFraction := 1.0
	if pdStage == mockPDDecode {
		prefillDelay = 0
		stage.PDKVSessionID, stage.PDRemoteEngine = transfer.SessionID, transfer.RemoteEngineID
	} else if e.prefixCacheBlockRunes > 0 {
		blocks = e.requestPrefixBlocks(rawRequest, req.Model)
		if e.prefixAssistantTurn {
			req.prefixMessages = normalizedPrefixMessages(rawRequest)
		}
	} else if _, hit := e.prefixOf(req.Messages); hit {
		prefillWorkFraction = e.prefixHitFactor
		prefillDelay = time.Duration(float64(prefillDelay) * e.prefixHitFactor)
	}

	completionTokens := e.requestInt(req.Messages, "tokens", e.tokensMin, e.tokensMax)
	if req.MaxTokens != nil && *req.MaxTokens > 0 && *req.MaxTokens < completionTokens {
		completionTokens = *req.MaxTokens
	}

	stage.QueueStartElapsedMS = elapsedMS(requestStarted)

	// 首 Token 之前的等待：排队 + prefill。
	//
	// 拆成两段 Sleep 而不是一次 Sleep(prefillDelay+queueDelay)：总时长
	// **完全不变**（同两个 Duration 之和，只是分两次睡），唯一目的是在
	// "排队等待"这段时间里把请求计入 num_requests_waiting，
	// 让该 gauge 反映真实排队数。延迟特性不受影响。
	if queueDelay > 0 {
		e.queued.Add(1)
		waitStarted := time.Now()
		completed := true
		if pdStage == "" {
			time.Sleep(queueDelay)
		} else {
			completed = waitPDStep(r.Context(), queueDelay)
		}
		stage.QueueWallMS = float64(time.Since(waitStarted).Microseconds()) / 1000
		e.queued.Add(-1)
		if !completed {
			return
		}
	}
	stage.QueueEndElapsedMS = elapsedMS(requestStarted)
	stage.PrefillStartElapsedMS = stage.QueueEndElapsedMS
	if len(blocks) > 0 {
		hits := e.cachedPrefixBlocks(blocks)
		if e.kvEvents != nil || e.prefixAssistantTurn {
			stage.PrefixBlockHits, stage.PrefixBlockQueries = hits, len(blocks)
		}
		hitRatio := float64(hits) / float64(len(blocks))
		prefillWorkFraction = 1 - hitRatio*(1-e.prefixHitFactor)
		prefillDelay = time.Duration(float64(prefillDelay) * prefillWorkFraction)
	}
	stage.PrefillRuleMS = float64(prefillDelay.Microseconds()) / 1000
	if prefillDelay > 0 {
		waitStarted := time.Now()
		completed := e.runMockPrefill(r.Context(), prefillDelay, promptTokens, prefillWorkFraction)
		stage.PrefillWallMS = elapsedMS(waitStarted)
		if !completed {
			stage.PrefillEndElapsedMS = elapsedMS(requestStarted)
			return
		}
	}
	stage.PrefillEndElapsedMS = elapsedMS(requestStarted)
	if len(blocks) > 0 && r.Context().Err() == nil {
		e.storePrefixBlocks(req.Model, blocks)
	}
	if pdStage == mockPDPrefill {
		if r.Context().Err() == nil {
			e.returnPDHandoff(w, r, &req, promptTokens, &stage)
		}
		return
	}
	if pdStage == mockPDDecode {
		started := time.Now()
		if !waitPDStep(r.Context(), e.physicalPD.handoff) {
			return
		}
		stage.PDHandoffWallMS = elapsedMS(started)
	}

	// 进入 decode 阶段：本请求尚未产出的输出 Token 计入 decode 批次工作量，
	// 请求返回时释放（defer 保证异常路径也会释放，不会把计数漏成永久占用）。
	// 与延迟无关，只影响 /metrics 的 vllm:num_decoding_tokens。
	outputWork := completionTokens + e.reasoningTokens
	e.pendingDecodeTokens.Add(int64(outputWork))
	defer e.pendingDecodeTokens.Add(-int64(outputWork))

	if req.Stream {
		e.streamResponse(w, r, &req, promptTokens, completionTokens, requestStarted, &stage)
		return
	}
	e.fullResponse(w, r.Context(), &req, promptTokens, completionTokens, &stage)
	if !e.pd.enabled() {
		stage.DecodeWallMS = float64((time.Duration(outputWork) * e.runtimeConfig().tpot).Microseconds()) / 1000
		stage.DecodeSleepSumMS = stage.DecodeWallMS
	}
	stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
}

func (r *chatRequest) finishReason() string {
	if r.fixtureFinishReason != "" {
		return r.fixtureFinishReason
	}
	return "stop"
}

// fullResponse 返回非流式响应。
func (e *Engine) fullResponse(w http.ResponseWriter, ctx context.Context, req *chatRequest, promptTokens, completionTokens int, stage *requestStageLog) {
	// 生成阶段耗时。
	outputWork := completionTokens + e.reasoningTokens
	cfg := e.runtimeConfig()
	decodeStarted := time.Now()
	stage.DecodeStartElapsedMS = stage.PrefillEndElapsedMS
	if e.pd.enabled() {
		for range outputWork {
			if !e.pd.decodeStep(ctx, cfg.tpot, stage) {
				stage.DecodeWallMS = elapsedMS(decodeStarted)
				e.pd.measureTPOT(stage)
				return
			}
			stage.OutputWorkUnits++
		}
	} else {
		time.Sleep(time.Duration(outputWork) * cfg.tpot)
		stage.OutputWorkUnits = outputWork
	}
	stage.DecodeWallMS = elapsedMS(decodeStarted)
	e.pd.measureTPOT(stage)

	finish := req.finishReason()
	reply := strings.Join(e.makeOutputTokens(req, completionTokens), "")
	var reasoning strings.Builder
	for i := range e.reasoningTokens {
		reasoning.WriteString(mockReasoningToken(i))
	}
	e.storeAssistantPrefix(ctx, req, reply)
	resp := chatResponse{
		ID:      e.newID(),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []choice{{
			Index:        0,
			Message:      &chatMessage{Role: "assistant", Content: reply, Reasoning: reasoning.String()},
			FinishReason: &finish,
		}},
		Usage: e.chatUsage(promptTokens, completionTokens),
	}
	if e.diagnosticTimings {
		resp.MockDiagnostic = &mockDecodeDiagnostic{Contract: "mock_decode_v1", GenerationComplete: true,
			DecodeWallMS: stage.DecodeWallMS, OutputWorkUnits: outputWork, OutputWorkUnit: "mock_output_work_unit",
			DecodeWallTPOTMS: stage.DecodeWallTPOTMS}
	}
	stage.Status = "completed"
	e.completed.Add(1)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Mock-Node", e.nodeID)
	e.setStageTimingHeader(w, promptTokens, stage)
	_ = json.NewEncoder(w).Encode(resp)
}

func (e *Engine) setStageTimingHeader(w http.ResponseWriter, promptTokens int, stage *requestStageLog) {
	if !e.stageTimingHeader || stage == nil || promptTokens <= 0 {
		return
	}
	w.Header().Set("X-Mock-Stage-Timing", fmt.Sprintf("contract=mock_stage_v1;queue_ms=%s;prefill_ms=%s",
		strconv.FormatFloat(stage.QueueWallMS, 'f', 3, 64),
		strconv.FormatFloat(stage.PrefillWallMS, 'f', 3, 64)))
}

// streamResponse 返回 SSE 流式响应。
//
// 关键点：每个 chunk 写完后必须 Flush，否则网关测到的 TTFT 会是整个
// 生成过程的时长，压测数据会完全失真。
func (e *Engine) streamResponse(w http.ResponseWriter, r *http.Request, req *chatRequest, promptTokens, completionTokens int, requestStarted time.Time, stage *requestStageLog) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "服务器不支持流式")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Mock-Node", e.nodeID)
	w.Header().Set("X-Accel-Buffering", "no")
	e.setStageTimingHeader(w, promptTokens, stage)
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	id := e.newID()
	sent := 0
	send := func(c choice) bool {
		payload, _ := json.Marshal(chatResponse{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   req.Model,
			Choices: []choice{c},
		})
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		sent++
		return true
	}

	// 首个 chunk：只带 role，与 OpenAI 行为一致。
	if !send(choice{Index: 0, Delta: &streamDelta{Role: "assistant"}}) {
		return
	}

	// completionTokens is the Mock's declared modeled-token count. One modeled
	// token invokes one decode step; SSE events may aggregate several tokens.
	tokens := e.makeOutputTokens(req, completionTokens)
	const sseTokensPerChunk = 8
	step := func() bool {
		select {
		case <-r.Context().Done():
			// Stop generation promptly when the client disconnects.
			return false
		default:
		}
		if stage.DecodeStartElapsedMS == 0 {
			stage.DecodeStartElapsedMS = elapsedMS(requestStarted)
		}
		if !e.pd.decodeStep(r.Context(), e.tpotForCurrentLoad(), stage) {
			return false
		}
		stage.OutputWorkUnits++
		return true
	}
	for i := range e.reasoningTokens {
		if !step() || !send(choice{Index: 0, Delta: &streamDelta{Reasoning: mockReasoningToken(i)}}) {
			stage.Status = "cancelled_or_incomplete"
			return
		}
	}
	generated := streamMockTokens(tokens, sseTokensPerChunk, step, func(content string) bool {
		if stage.FirstContentElapsedMS < 0 {
			stage.FirstContentElapsedMS = elapsedMS(requestStarted)
		}
		return send(choice{Index: 0, Delta: &streamDelta{Content: content}})
	})
	stage.DecodeWallMS = elapsedMS(requestStarted) - stage.DecodeStartElapsedMS
	e.pd.measureTPOT(stage)
	if !generated {
		// A canceled or failed generation is not a completed response. In
		// particular, do not append usage/[DONE] that could make the gateway
		// treat a partial generation as a training sample.
		stage.Status = "cancelled_or_incomplete"
		stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
		return
	}

	finish := req.finishReason()
	if len(req.prefixMessages) != 0 {
		e.storeAssistantPrefix(r.Context(), req, strings.Join(tokens, ""))
	}
	_ = send(choice{Index: 0, Delta: &streamDelta{}, FinishReason: &finish})

	// usage 与结束标记。
	finalResponse := chatResponse{
		ID: id, Object: "chat.completion.chunk",
		Created: time.Now().Unix(), Model: req.Model,
		Choices: []choice{},
		Usage:   e.chatUsage(promptTokens, completionTokens),
	}
	if generated && e.diagnosticTimings {
		// This is emitted only after the modeled decode loop completed. It is a
		// Mock-owned field with an explicit work-unit name, never llama.cpp's
		// `timings` object and never a copy of the configured TPOT.
		finalResponse.MockDiagnostic = &mockDecodeDiagnostic{
			Contract: "mock_decode_v1", GenerationComplete: true,
			DecodeWallMS: stage.DecodeWallMS, OutputWorkUnits: stage.OutputWorkUnits,
			OutputWorkUnit: "mock_output_work_unit", DecodeWallTPOTMS: stage.DecodeWallTPOTMS,
		}
	}
	final, _ := json.Marshal(finalResponse)
	_, _ = fmt.Fprintf(w, "data: %s\n\n", final)
	flusher.Flush()
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()

	if generated {
		e.completed.Add(1)
		stage.Status = "completed"
	} else {
		stage.Status = "cancelled_or_incomplete"
	}
	stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
}

// makeOutputTokens returns exactly completionTokens deterministic Mock token
// units. These units are not tokenizer output and must not be presented as
// real model tokens. They define this Mock's usage and decode-step semantics.
func (e *Engine) makeOutputTokens(req *chatRequest, completionTokens int) []string {
	if req.fixtureAnswer != nil {
		return answerFixtureTokens(*req.fixtureAnswer, completionTokens)
	}
	if completionTokens <= 0 {
		return nil
	}
	last := ""
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if s, ok := req.Messages[i].Content.(string); ok {
			last = s
			break
		}
	}
	if len([]rune(last)) > 40 {
		last = string([]rune(last)[:40])
	}
	tokens := make([]string, completionTokens)
	tokens[0] = fmt.Sprintf("[mock:%s] 针对「%s」的回答：", e.nodeID, last)
	// A stable vocabulary keeps output deterministic while separating modeled
	// token units from the number and boundaries of SSE events.
	vocabulary := [...]string{"这是", "用于", "压测", "的", "模拟", "输出", "内容。"}
	for i := 1; i < completionTokens; i++ {
		tokens[i] = vocabulary[(i-1)%len(vocabulary)]
	}
	return tokens
}

// streamMockTokens calls beforeStep once per modeled output token, then emits
// chunks containing up to unitsPerSSEEvent units. SSE chunking is transport
// framing; it does not define token or decode-step counts.
func streamMockTokens(tokens []string, unitsPerSSEEvent int, beforeStep func() bool, emit func(string) bool) bool {
	if unitsPerSSEEvent < 1 {
		unitsPerSSEEvent = 1
	}
	var chunk strings.Builder
	chunkUnits := 0
	for i, token := range tokens {
		if beforeStep != nil && !beforeStep() {
			return false
		}
		chunk.WriteString(token)
		chunkUnits++
		if chunkUnits == unitsPerSSEEvent || i+1 == len(tokens) {
			if emit != nil && !emit(chunk.String()) {
				return false
			}
			chunk.Reset()
			chunkUnits = 0
		}
	}
	return true
}

func writeJSONError(w http.ResponseWriter, status int, msg string, code ...string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	detail := map[string]string{"message": msg, "type": "mock_error"}
	if len(code) > 0 {
		detail["code"] = code[0]
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"error": detail})
}
