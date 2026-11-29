package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

const cascadeRequestField = "__cascade_request"

type cascadeRequest struct {
	rule      *config.CascadeRule
	decision  routing.CascadeDecision
	tier      string
	expected  int
	fast      cascadeBill
	strong    cascadeBill
	lastUnits float64
}

type cascadeBill struct {
	Attempts int     `json:"attempts"`
	Tokens   int     `json:"tokens"`
	Cost     float64 `json:"cost"`
}

func initCascade(call *chatIngress, rule *config.CascadeRule) {
	if rule == nil {
		return
	}
	d := routing.ClassifyCascade(rule, routing.CascadeInput{
		Messages: call.req.Messages, Tools: call.req.Tools, ToolChoice: call.req.ToolChoice,
		ResponseFormat: call.req.ResponseFormat, Override: call.r.Header.Get("X-RouteCache-Cascade"),
	})
	var expected int
	_ = json.Unmarshal(call.req.N, &expected)
	state := &cascadeRequest{rule: rule, decision: d, tier: d.Tier, expected: max(1, expected)}
	call.cascade = state
	call.fields[cascadeRequestField] = state
	call.req.cascadeScope = state.cacheScope(call.cfg)
	call.req.cascadeMulti = state.expected > 1
	call.fields["cascade_entry_model"] = rule.EntryModel
	call.fields["cascade_initial_tier"] = d.Tier
	call.fields["cascade_decision_reason"] = d.Reason
	call.fields["cascade_score"] = d.Score
	call.fields["cascade_features"] = d.Features
	state.setResponse(call.w, call.fields, d.Tier, false, d.Reason)
}

func (c *cascadeRequest) cacheScope(cfg *config.Config) string {
	type identity struct {
		Model, Backend, Revision string
		MaxContext               int
	}
	model := func(name string) identity {
		m, _ := cfg.Model(name)
		return identity{name, m.BackendModel, modelRevision(m), m.MaxContext}
	}
	// The initial tier separates requests that require strong directly from
	// requests allowed to reuse fast results. An upgrade stays in its old tier's scope.
	raw, _ := json.Marshal([]any{
		"cascade-v1", c.tier, model(c.rule.FastModel), model(c.rule.StrongModel),
		c.rule.EscalateOnLowConfidence, c.rule.StreamPrebufferChars, c.rule.RefusalPatterns,
	})
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func (c *cascadeRequest) model(tier string) string {
	if tier == routing.CascadeFast {
		return c.rule.FastModel
	}
	return c.rule.StrongModel
}

func (c *cascadeRequest) checkFast() bool {
	return c != nil && c.tier == routing.CascadeFast && c.rule.EscalateOnLowConfidence
}

func (c *cascadeRequest) origin() cache.AnswerOrigin {
	if c == nil {
		return cache.AnswerOrigin{}
	}
	return cache.AnswerOrigin{CascadeTier: c.tier}
}

func (c *cascadeRequest) setResponse(w http.ResponseWriter, fields map[string]any, tier string, escalated bool, reason string) {
	model := c.model(tier)
	fields["cascade_tier"], fields["cascade_model"] = tier, model
	fields["cascade_escalated"], fields["cascade_reason"] = escalated, reason
	w.Header().Set("X-RouteCache-Cascade-Tier", tier)
	w.Header().Set("X-RouteCache-Cascade-Model", model)
	w.Header().Set("X-RouteCache-Cascade-Escalated", strconv.FormatBool(escalated))
	w.Header().Set("X-RouteCache-Cascade-Reason", reason)
}

func setCascadeReplay(w http.ResponseWriter, fields map[string]any, origin cache.AnswerOrigin, reason string) {
	c, _ := fields[cascadeRequestField].(*cascadeRequest)
	if c == nil {
		return
	}
	tier := origin.CascadeTier
	if tier != routing.CascadeFast && tier != routing.CascadeStrong {
		tier = c.decision.Tier
	}
	c.setResponse(w, fields, tier, false, reason)
}

func (s *Server) dispatchCascade(call chatIngress, ctx, workCtx context.Context, flow *streamCacheCtx) {
	c := call.cascade
	flow.cascade = c
	if flow.liveCtx != nil {
		// The remaining subscribers own generation once the first client leaves.
		stopDetach := context.AfterFunc(call.r.Context(), flow.liveSub.Close)
		defer stopDetach()
		ctx, workCtx = flow.liveCtx, flow.liveCtx
	}
	ctx = backend.WithRequestID(ctx, call.requestID)
	for {
		call.req.Model = c.model(c.tier)
		call.modelCfg, _ = call.cfg.Model(call.req.Model)
		var attempt chatUpstreamAttempt
		closeResponse := func() {
			attempt.resp.Close()
			attempt.resp = nil
		}
		reason := s.dispatchChat(call, ctx, workCtx, flow, &attempt, nil, nil, closeResponse)
		if reason == "" {
			return
		}
		if workCtx.Err() != nil || flow.liveCtx != nil && flow.liveCtx.Err() != nil {
			call.fields["status"], call.fields["terminal"] = statusClientClosedRequest, "client_canceled"
			s.logAccess(call.fields, call.start)
			return
		}
		call.fields["cascade_fast_backend"] = call.fields["backend_id"]
		for _, key := range []string{"backend_id", "route_reason", "route_reject", "route_strategy", "conn_wait_ms", "conn_wait_observed", "stage_timing_valid", "stage_queue_wait_ms", "stage_prefill_ms"} {
			delete(call.fields, key)
		}
		call.w.Header().Del("X-Backend-Id")
		call.w.Header().Del("X-Route-Strategy")
		c.tier = routing.CascadeStrong
		c.setResponse(call.w, call.fields, c.tier, true, reason)
	}
}

func cascadeAdapter(call chatIngress, ctx context.Context, do func(context.Context) (*backend.Response, error), check *cascadeCheck) (*backend.Response, error) {
	budget := config.DefaultUpstreamResponseHeaderTimeout
	if ms := call.cfg.Upstream.ResponseHeaderTimeoutMS; ms > 0 {
		budget = time.Duration(ms) * time.Millisecond
	}
	if call.req.Stream {
		if ms := call.cfg.Retry.FirstChunkTimeoutMS; ms > 0 {
			budget = time.Duration(ms) * time.Millisecond
		}
		return screenCascadeStream(ctx, budget, call.cascade.rule, call.cascade.expected, do, check)
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	return do(ctx)
}

func (s *Server) screenCascadeAttempt(call chatIngress, workCtx context.Context, flow *streamCacheCtx,
	attempt *chatUpstreamAttempt, check cascadeCheck, sendErr error, closeResponse func(),
) string {
	c := call.cascade
	resp := attempt.resp
	if c.checkFast() {
		switch {
		case backend.IsLocalResourceError(sendErr):
			check.reason = ""
		case sendErr != nil || resp == nil || resp.StatusCode >= http.StatusInternalServerError:
			check.reason = cascadeUpstreamError
		case resp.Stream == nil && resp.StatusCode >= 200 && resp.StatusCode < 300:
			check = checkCascadeJSON(resp.Body, c.rule, c.expected)
		}
	} else if resp != nil && resp.Stream == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		check = checkCascadeJSON(resp.Body, nil, c.expected)
	}
	if resp == nil || resp.Stream == nil || sendErr != nil || check.reason != "" {
		c.charge(check.usage, check.generated)
	}
	if !c.checkFast() || check.reason == "" {
		return ""
	}
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	failure := attempt.attemptFailure
	if check.reason == cascadeUpstreamError && sendErr == nil && status >= 200 && status < 300 {
		failure = registry.OutlierStreamRead
	}
	closeResponse()
	if workCtx.Err() != nil || flow.liveCtx != nil && flow.liveCtx.Err() != nil {
		failure = registry.OutlierNoFailure
	}
	s.finishFailedAttempt(call.guard, attempt.inst, failure)
	if failure != registry.OutlierNoFailure && s.metrics != nil && attempt.inst != nil {
		kind := upstreamFailureKind(status, sendErr)
		if failure == registry.OutlierStreamRead {
			kind = "stream_read"
		}
		s.metrics.RecordUpstreamFailure(attempt.inst.ID, kind)
	}
	return check.reason
}

func (c *cascadeRequest) charge(usage *cascadeUsage, generated int) {
	if c == nil {
		return
	}
	prompt := c.decision.Features.PromptTokens
	if usage != nil && usage.Prompt > 0 && usage.Completion >= 0 {
		prompt, generated = usage.Prompt, usage.Completion
	}
	tokens := prompt + generated
	if tokens < 0 {
		tokens = prompt
	}
	c.lastUnits = float64(tokens) / 1000
	bill := &c.strong
	price := c.rule.StrongCostPer1KTokens
	if c.tier == routing.CascadeFast {
		bill, price = &c.fast, c.rule.FastCostPer1KTokens
	}
	bill.Attempts++
	bill.Tokens += tokens
	bill.Cost += c.lastUnits * price
}

func (s *Server) recordCascade(fields map[string]any) {
	c, _ := fields[cascadeRequestField].(*cascadeRequest)
	if c == nil {
		return
	}
	delete(fields, cascadeRequestField)
	cost := c.fast.Cost + c.strong.Cost
	var saved float64
	status, _ := fields["status"].(int)
	if status >= 200 && status < 300 {
		saved = max(0, c.lastUnits*c.rule.StrongCostPer1KTokens-cost)
	}
	fields["cascade_fast"], fields["cascade_strong"] = c.fast, c.strong
	fields["cascade_estimated_cost"], fields["cascade_estimated_cost_saved"] = cost, saved
	reason := ""
	if escalated, _ := fields["cascade_escalated"].(bool); escalated {
		reason, _ = fields["cascade_reason"].(string)
	}
	if c.fast.Attempts > 0 && fields["cache_status"] != cacheStatusHit && fields["cache_status"] != cacheStatusMerged {
		outcome := "failed"
		switch {
		case reason != "":
			outcome = "escalated"
		case c.tier == routing.CascadeFast && status >= 200 && status < 300 &&
			fields["delivery_complete"] != false && fields["error"] == nil:
			outcome = "direct"
		}
		s.metrics.RecordCascadeFastOutcome(c.rule.EntryModel, outcome)
	}
	s.metrics.RecordCascade(c.rule.EntryModel, c.decision.Tier, c.decision.Reason, reason, c.fast.Cost, c.strong.Cost, saved)
}
