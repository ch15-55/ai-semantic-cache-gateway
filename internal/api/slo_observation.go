package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

const (
	sloObservationField  = "_slo_observation"
	sloAnchorTokensField = "_slo_anchor_tokens"
)

func newSLOObservation(cfg config.QueueSLOConf, headers http.Header, start time.Time) *sloObservation {
	name, tier := cfg.Tier(strings.ToLower(strings.TrimSpace(headers.Get("X-RouteCache-Tier"))))
	ttft := sloBudget(headers.Get("X-RouteCache-SLO-TTFT-MS"), tier.TTFTMS)
	tpot := sloBudget(headers.Get("X-RouteCache-SLO-TPOT-MS"), tier.TPOTMS)
	return &sloObservation{
		target: routing.QueueSLOTarget{Tier: name, Priority: tier.Priority, TTFT: ttft, TPOT: tpot, Deadline: start.Add(ttft)},
	}
}

func sloBudget(header string, fallback int) time.Duration {
	if ms, err := strconv.Atoi(strings.TrimSpace(header)); err == nil && ms > 0 && ms <= config.MaxQueueSLOBudgetMS {
		return time.Duration(ms) * time.Millisecond
	}
	return time.Duration(fallback) * time.Millisecond
}

type sloObservation struct {
	target                      routing.QueueSLOTarget
	first, last, bodyAt         time.Time
	pending                     []byte
	tokens                      int
	stream, visible, terminal   bool
	complete, failed, finalized bool
}

type sloResponseWriter struct {
	http.ResponseWriter
	observation *sloObservation
}

func wrapSLOResponse(w http.ResponseWriter, obs *sloObservation) http.ResponseWriter {
	wrapped := &sloResponseWriter{ResponseWriter: w, observation: obs}
	if _, ok := w.(http.Flusher); ok {
		return &flushingSLOResponse{wrapped}
	}
	return wrapped
}

func (w *sloResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *sloResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	obs := w.observation
	if err != nil || n != len(p) {
		obs.failed = true
	} else if n > 0 {
		if strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
			obs.stream = true
			obs.observeSSE(p)
		} else {
			obs.bodyAt = time.Now()
		}
	}
	return n, err
}

type flushingSLOResponse struct{ *sloResponseWriter }

func (w *flushingSLOResponse) Flush() { _ = w.FlushError() }

func (w *flushingSLOResponse) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.observation.flushed(time.Now(), err == nil)
	return err
}

func (o *sloObservation) observeSSE(p []byte) {
	if o.failed {
		return
	}
	if len(o.pending)+len(p) > 1<<20 {
		o.pending = nil
		o.failed = true
		return
	}
	o.pending = append(o.pending, p...)
	for {
		frame, rest, ok := splitSSEFrame(o.pending)
		if !ok {
			return
		}
		o.pending = append(o.pending[:0], rest...)
		if bytes.Equal(bytes.TrimSpace(frame), []byte("data: [DONE]")) ||
			bytes.Equal(bytes.TrimSpace(frame), []byte("data:[DONE]")) {
			o.terminal = true
			continue
		}
		o.visible = o.visible || sseFrameHasVisibleContent(frame)
		for line := range bytes.SplitSeq(frame, []byte("\n")) {
			payload, isData := bytes.CutPrefix(line, []byte("data:"))
			if !isData {
				continue
			}
			if bytes.Contains(payload, []byte(`"usage"`)) {
				if _, completion, ok := parseUsage(payload); ok && completion > 0 {
					o.tokens = completion
				}
			}
			if !o.visible && bytes.Contains(payload, []byte(`"tool_calls"`)) {
				o.visible = sloToolDelta(payload)
			}
		}
	}
}

func sloToolDelta(payload []byte) bool {
	var chunk struct {
		Choices []struct {
			Delta struct {
				ToolCalls []json.RawMessage `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	return json.Unmarshal(payload, &chunk) == nil && len(chunk.Choices) > 0 && len(chunk.Choices[0].Delta.ToolCalls) > 0
}

func (o *sloObservation) flushed(at time.Time, ok bool) {
	if !ok {
		o.failed = true
		return
	}
	if o.visible {
		if o.first.IsZero() {
			o.first = at
		}
		o.last = at
		o.visible = false
	}
	o.complete = o.complete || o.terminal
}

func (o *sloObservation) outcome(fields map[string]any, start time.Time) string {
	if fields["queue_reject"] == "slo_shed" {
		return "shed"
	}
	status, _ := fields["status"].(int)
	if status < 200 || status >= 300 || o.failed || fields["delivery_complete"] == false || fields["error"] != nil {
		return "error"
	}
	first := o.first
	if !o.stream {
		first = o.bodyAt
	}
	if first.IsZero() || o.stream && !o.complete {
		return "error"
	}
	ttft := first.Sub(start)
	fields["slo_ttft_ms"] = float64(ttft) / float64(time.Millisecond)
	tokens := o.tokens
	if tokens <= 0 {
		tokens, _ = fields["completion_tokens"].(int)
	}
	if tokens <= 0 {
		tokens, _ = fields[sloAnchorTokensField].(int)
	}
	replayed := fields["cache_status"] == cacheStatusHit ||
		fields["cache_status"] == cacheStatusMerged && fields["delivery_mode"] == "complete_replay"
	var tpotMS float64
	switch {
	case replayed || tokens == 1:
	case o.stream && tokens > 1:
		tpotMS, _ = inclusiveTPOTMS(o.last.Sub(first).Seconds()*1000, int64(tokens))
	default:
		return "error"
	}
	fields["slo_tpot_ms"] = tpotMS
	missedTTFT, missedTPOT := ttft > o.target.TTFT, tpotMS > float64(o.target.TPOT.Milliseconds())
	switch {
	case missedTTFT && missedTPOT:
		return "missed_both"
	case missedTTFT:
		return "missed_ttft"
	case missedTPOT:
		return "missed_tpot"
	default:
		return "met"
	}
}

func (s *Server) finishSLO(fields map[string]any, start time.Time, obs *sloObservation) {
	if obs == nil || obs.finalized {
		return
	}
	obs.finalized = true
	outcome := obs.outcome(fields, start)
	fields["tier"] = obs.target.Tier
	fields["slo_ttft_budget_ms"] = obs.target.TTFT.Milliseconds()
	fields["slo_tpot_budget_ms"] = obs.target.TPOT.Milliseconds()
	fields["slo_outcome"] = outcome
	fields["slo_met"] = outcome == "met"
	fields["slo_shed"] = outcome == "shed"
	s.metrics.RecordSLO(obs.target.Tier, outcome)
}

func (s *Server) estimateSLOPrefill(call chatIngress, body []byte, pool routing.PDPool) {
	cfg := call.cfg.Routing.Queue.SLO
	obs, _ := call.fields[sloObservationField].(*sloObservation)
	if obs == nil || !cfg.DeductEstimatedPrefill {
		return
	}
	reserve := time.Duration(cfg.PrefillReserveMS) * time.Millisecond
	estimate := s.sched.EstimatePrefill(call.req.Model, body, pool, reserve, obs.target.TTFT)
	obs.target = obs.target.WithEstimatedPrefill(estimate)
	evidence := obs.target.Estimate()
	call.fields["slo_estimated_prefill_ms"] = evidence.EstimatedPrefillMS
	call.fields["slo_dispatch_deadline_ms"] = evidence.DispatchDeadlineMS
}

func withSLOEstimate(ctx context.Context, fields map[string]any) context.Context {
	if obs, _ := fields[sloObservationField].(*sloObservation); obs != nil {
		return routing.WithQueueSLO(ctx, obs.target)
	}
	return ctx
}

func (s *Server) addQueueSLOView(view map[string]any, queue *routing.Queue) {
	cfg := s.cfg.Load()
	if cfg == nil || !cfg.Routing.Queue.SLO.Enabled {
		return
	}
	slo := cfg.Routing.Queue.SLO
	sloView := map[string]any{
		"enabled": true, "scheduling": queue.SLOEnabled(), "default_tier": slo.DefaultTierName(),
		"shed_expired": slo.ShouldShedExpired(), "aging_boost_ms": slo.EffectiveAgingBoostMS(),
		"queue_by_tier": queue.SLOStats(), "requests_by_tier": s.metrics.SLOSnapshot(),
		"work_conserving": slo.ShouldConserveWork(), "min_prefill_ms": slo.MinPrefillMS,
		"gold_burst_window_ms": slo.EffectiveGoldBurstWindowMS(),
	}
	if slo.DeductEstimatedPrefill {
		sloView["deduct_estimated_prefill"] = true
		sloView["prefill_reserve_ms"] = slo.PrefillReserveMS
	}
	view["slo"] = sloView
}
