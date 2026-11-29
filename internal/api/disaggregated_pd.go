package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

const (
	pdDisaggregated = "disaggregated"
	pdUnified       = "unified"
	pdFallback      = "fallback_unified"
	pdModeHeader    = "X-RouteCache-PD-Mode"
	pdPrefillHeader = "X-RouteCache-Prefill-Instance"
	pdDecodeHeader  = "X-RouteCache-Decode-Instance"
)

var errPDHandoff = errors.New("invalid prefill KV handoff")

type pdDispatch struct {
	pool      routing.PDPool
	field     string
	handoff   json.RawMessage
	prefilled time.Time
}

func (s *Server) preparePD(ctx context.Context, call chatIngress) (pdDispatch, error) {
	cfg := call.cfg.Routing.DisaggregatedPD
	if !cfg.Enabled {
		return pdDispatch{}, nil
	}
	h := call.w.Header()
	h.Del(pdPrefillHeader)
	h.Del(pdDecodeHeader)
	for _, field := range []string{"pd_prefill_instance", "pd_decode_instance", "pd_prefill_failure", "pd_bypass_short", "pd_prefill_ms", "pd_handoff_ms"} {
		delete(call.fields, field)
	}
	call.fields["pd_model"] = call.req.Model
	setPDMode(call, pdUnified)
	if !call.modelCfg.UsesDisaggregatedPD() {
		return pdDispatch{}, nil
	}
	if s.sched == nil || call.mode == config.GatewayBaseline {
		return pdDispatch{}, routing.ErrNoEndpoint
	}
	plan := pdDispatch{pool: routing.PDUnified, field: cfg.TransferField()}
	if cfg.MinPromptTokens > 0 && s.sched.EstimatePromptTokens(call.req.Model, call.body) < cfg.MinPromptTokens {
		call.fields["pd_bypass_short"] = true
		return plan, nil
	}
	setPDMode(call, pdDisaggregated)
	handoff, ready, err := s.runPDPrefill(ctx, call, cfg)
	if err == nil {
		return pdDispatch{pool: routing.PDDecode, field: plan.field, handoff: handoff, prefilled: ready}, nil
	}
	call.fields["pd_prefill_failure"] = err.Error()
	if ctx.Err() != nil || !cfg.AllowsFallback() || errors.Is(err, routing.ErrQueueSLOShed) ||
		errors.Is(err, routing.ErrQueueFull) || errors.Is(err, routing.ErrQueueClosed) {
		return plan, err
	}
	delete(call.fields, "queue_reject")
	setPDMode(call, pdFallback)
	s.metrics.RecordPDFallback(call.req.Model)
	return plan, nil
}

func setPDMode(call chatIngress, mode string) {
	call.w.Header().Set(pdModeHeader, mode)
	call.fields["pd_mode"] = mode
}

func pdPrefillRequest(body []byte, field string) ([]byte, error) {
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		return nil, err
	}
	msg["stream"] = json.RawMessage("false")
	delete(msg, "stream_options")
	msg["max_tokens"] = json.RawMessage("1")
	for _, name := range []string{"max_completion_tokens", "min_tokens", "n"} {
		if _, ok := msg[name]; ok {
			msg[name] = json.RawMessage("1")
		}
	}
	msg[field] = json.RawMessage(`{"do_remote_decode":true,"do_remote_prefill":false}`)
	return json.Marshal(msg)
}

func extractPDHandoff(body []byte, field string) (json.RawMessage, error) {
	var reply, transfer map[string]json.RawMessage
	if json.Unmarshal(body, &reply) != nil || json.Unmarshal(reply[field], &transfer) != nil {
		return nil, errPDHandoff
	}
	delete(transfer, "do_remote_decode")
	delete(transfer, "do_remote_prefill")
	if len(transfer) == 0 {
		return nil, errPDHandoff
	}
	transfer["do_remote_decode"] = json.RawMessage("false")
	transfer["do_remote_prefill"] = json.RawMessage("true")
	return json.Marshal(transfer)
}

func (p pdDispatch) upstreamBody(body []byte, model string) ([]byte, error) {
	if p.field == "" {
		return rewriteModel(body, model)
	}
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		return nil, err
	}
	if _, exists := msg[p.field]; !exists && p.handoff == nil {
		return rewriteModel(body, model)
	}
	delete(msg, p.field)
	if p.handoff != nil {
		msg[p.field] = p.handoff
	}
	msg["model"], _ = json.Marshal(model)
	return json.Marshal(msg)
}

func (s *Server) runPDPrefill(parent context.Context, call chatIngress, cfg config.DisaggregatedPDConfig) (json.RawMessage, time.Time, error) {
	ctx, cancel := context.WithTimeout(parent, cfg.PrefillTimeout())
	defer cancel()
	body, err := pdPrefillRequest(call.body, cfg.TransferField())
	if err != nil {
		return nil, time.Time{}, err
	}
	body, err = rewriteModel(body, call.modelCfg.BackendModel)
	if err != nil {
		return nil, time.Time{}, err
	}
	if err = ctx.Err(); err != nil {
		return nil, time.Time{}, err
	}
	view, decision, lease, err := s.pickChatRoute(ctx, call, body, routing.PDPrefill)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer lease.Cancel()
	inst := s.reg.Get(view.ID)
	if inst == nil || ctx.Err() != nil {
		return nil, time.Time{}, routing.ErrNoEndpoint
	}
	guard := &inflightTicket{}
	var work *registry.WorkTicket
	defer func() {
		guard.release()
		if work != nil {
			s.releaseWork(work, view.ID, decision, lease)
		}
	}()
	if !lease.CommitRegistered(func() {
		guard.start(inst)
		guard.probe = lease.InferenceProbe()
		work = inst.BeginPrefillWork(decision.RequiredTokens, int64(decision.PromptTokens))
	}) {
		return nil, time.Time{}, routing.ErrNoEndpoint
	}
	call.w.Header().Set(pdPrefillHeader, view.ID)
	call.fields["pd_prefill_instance"] = view.ID
	sendCtx := lease.WorkContext(backend.WithAPIKey(backend.WithRequestID(ctx, call.requestID), view.APIKey()))
	if err = sendCtx.Err(); err != nil {
		return nil, time.Time{}, err
	}
	if obs, _ := call.fields[sloObservationField].(*sloObservation); obs != nil {
		obs.target.PrefillDispatched = true
	}
	start := time.Now()
	resp, sendErr := s.adapter.Do(sendCtx, view.ID, view.URL, body, false)
	ready := time.Now()
	s.metrics.ObservePDPrefill(call.req.Model, ready.Sub(start))
	call.fields["pd_prefill_ms"] = ready.Sub(start).Seconds() * 1000
	if resp != nil {
		defer resp.Close()
	}
	if parent.Err() != nil {
		return nil, time.Time{}, parent.Err()
	}
	if sendErr == nil {
		sendErr = sendCtx.Err()
	}
	if sendErr != nil || resp == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if !upstreamBackpressure(resp) {
			s.finishFailedAttempt(guard, inst, upstreamAttemptFailure(resp, sendErr))
		}
		if sendErr == nil {
			sendErr = errors.New("prefill upstream rejected the request")
		}
		return nil, time.Time{}, sendErr
	}
	handoff, err := extractPDHandoff(resp.Body, cfg.TransferField())
	if err != nil {
		s.finishFailedAttempt(guard, inst, registry.OutlierStreamRead)
		return nil, time.Time{}, err
	}
	if s.affinity != nil {
		s.affinity.observeModel(call.body, call.req.Model, view.ID)
	}
	if _, prefill, ok := parseMockStageTiming(resp.Header.Get("X-Mock-Stage-Timing")); ok {
		inst.OnPrefillSample(s.reg.EWMAAlpha(), prefill, decision.PromptTokens)
	}
	ttft := ready.Sub(start).Seconds() * 1000
	guard.finishProbe(s.breakers, ttft, false)
	s.finishRequest(inst, ttft, registry.OutlierNoFailure, nil)
	guard.doneMark()
	return handoff, ready, nil
}

func (s *Server) observePDDispatch(call chatIngress, p pdDispatch, endpoint string, at time.Time) {
	if !call.cfg.Routing.DisaggregatedPD.Enabled {
		return
	}
	call.w.Header().Set(pdDecodeHeader, endpoint)
	call.fields["pd_decode_instance"] = endpoint
	if !p.prefilled.IsZero() {
		elapsed := at.Sub(p.prefilled)
		call.fields["pd_handoff_ms"] = elapsed.Seconds() * 1000
		s.metrics.ObservePDHandoff(call.req.Model, elapsed)
	}
}

func (s *Server) recordDisaggregatedPD(fields map[string]any) {
	mode, ok := fields["pd_mode"].(string)
	if !ok || fields["pd_outcome"] != nil {
		return
	}
	status, _ := fields["status"].(int)
	success := status >= http.StatusOK && status < http.StatusMultipleChoices && fields["error"] == nil &&
		fields["delivery_complete"] != false
	var outcome string
	switch {
	case mode != pdFallback && fields["pd_prefill_failure"] != nil:
		outcome = "prefill_error"
	case mode == pdFallback && success:
		outcome = "fallback_unified"
	case mode == pdDisaggregated && success:
		outcome = "disaggregated_ok"
	case fields["pd_bypass_short"] == true && success:
		outcome = "bypass_short"
	case mode != pdUnified || fields["pd_bypass_short"] == true:
		outcome = "decode_error"
	default:
		return
	}
	fields["pd_outcome"] = outcome
	model, _ := fields["pd_model"].(string)
	s.metrics.RecordDisaggregatedPD(model, outcome)
}
