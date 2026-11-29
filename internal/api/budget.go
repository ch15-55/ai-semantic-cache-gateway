// 模块边界声明
// 职责 商业配额准入、用量结算与管理员账本。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"time"

	"maas-smart-gateway/internal/budget"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/routing"
)

var budgetEstimator = estimate.New()

type requestBudget struct {
	s             *Server
	tenant, model string
	estimate      budget.Usage
	price         config.ModelPricing
	discount      float64
	reservation   *budget.Reservation
	hit           bool
}

func (s *Server) newRequestBudget(cfg *config.Config, req chatRequest, body []byte, r *http.Request) *requestBudget {
	tenant := s.principalFromRequest(r).TenantID
	var options struct {
		MaxTokens           *int64 `json:"max_tokens"`
		MaxCompletionTokens *int64 `json:"max_completion_tokens"`
	}
	_ = json.Unmarshal(body, &options)
	maxOut := options.MaxTokens
	if options.MaxCompletionTokens != nil {
		maxOut = options.MaxCompletionTokens
	}
	output := int64(cfg.Routing.Estimate.DefaultOutputTokens)
	if output <= 0 {
		output = routing.DefaultOutputTokens
	}
	if maxOut != nil && *maxOut > 0 {
		output = *maxOut
	}
	var n int64
	_ = json.Unmarshal(req.N, &n)
	n = max(1, n)
	return &requestBudget{
		s: s, tenant: tenant, model: req.Model,
		estimate: budget.Usage{
			Input: int64(budgetEstimator.EstimateContextTokens(req.Model, body)), Output: min(output, math.MaxInt64/n) * n,
		},
		price: cfg.Budget.Price(req.Model), discount: cfg.Budget.Discount(),
	}
}

func (b *requestBudget) reserve(u budget.Usage, hit bool) *budget.Rejection {
	ratio := 1.0
	if hit {
		ratio = b.discount
	}
	var rejection *budget.Rejection
	b.reservation, rejection = b.s.budget.Reserve(b.tenant, u, b.price, ratio)
	b.hit = hit
	return rejection
}

func (b *requestBudget) cancel() {
	if b != nil && b.reservation != nil {
		b.reservation.Cancel()
		b.reservation = nil
	}
}

func (b *requestBudget) settle(u budget.Usage) {
	if b == nil || b.reservation == nil {
		return
	}
	charge := b.reservation.Settle(u)
	b.reservation = nil
	if b.s.metrics != nil {
		g := b.s.metrics.Governance
		g.Spend.WithLabelValues(b.tenant, b.model, strconv.FormatBool(b.hit)).Add(charge.Spent)
		if b.hit {
			g.Saved.WithLabelValues(b.tenant, b.model).Add(charge.Saved)
		}
	}
}

func (s *Server) rejectBudget(w http.ResponseWriter, fields map[string]any, requestID string, start time.Time, b *requestBudget, rejection *budget.Rejection) bool {
	if rejection == nil {
		return false
	}
	if s.metrics != nil {
		s.metrics.Governance.BudgetRejected.WithLabelValues(b.tenant, rejection.Reason).Inc()
	}
	fields["tenant"] = b.tenant
	fields["status"] = http.StatusTooManyRequests
	fields["rate_limit_dimension"] = rejection.Reason
	seconds := max(1, int(math.Ceil(rejection.RetryAfter.Seconds())))
	w.Header().Set("Retry-After", strconv.Itoa(seconds))
	s.writeErr(w, requestID, &APIError{Message: "Tenant quota exceeded", Type: rejection.Reason, Code: rejection.Reason})
	s.logAccess(fields, start)
	return true
}

func (s *Server) handleBudget(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeGovernance(r); err != nil {
		WriteError(w, err)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	s.topologyMu.RLock()
	ledger := s.budget.Snapshot()
	s.topologyMu.RUnlock()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, ledger)
}

type billedUsage struct {
	Input  *int64 `json:"prompt_tokens"`
	Output *int64 `json:"completion_tokens"`
}

func (u billedUsage) use(fallback budget.Usage) budget.Usage {
	if u.Input != nil && *u.Input >= 0 {
		fallback.Input = *u.Input
	}
	if u.Output != nil && *u.Output >= 0 {
		fallback.Output = *u.Output
	}
	return fallback
}

type billedChoice struct {
	Content   any `json:"content"`
	Reasoning any `json:"reasoning_content"`
	Alternate any `json:"reasoning"`
	Refusal   any `json:"refusal"`
	ToolCalls any `json:"tool_calls"`
}

func (c billedChoice) tokens() int64 {
	return budgetTextTokens(c.Content) + budgetTextTokens(c.Reasoning) + budgetTextTokens(c.Alternate) +
		budgetTextTokens(c.Refusal) + budgetTextTokens(c.ToolCalls)
}

type billedResponse struct {
	Usage   *billedUsage `json:"usage"`
	Choices []struct {
		Message billedChoice `json:"message"`
		Delta   billedChoice `json:"delta"`
		Text    string       `json:"text"`
	} `json:"choices"`
}

func (r billedResponse) outputTokens() (total int64) {
	for _, c := range r.Choices {
		total += c.Message.tokens() + c.Delta.tokens() + int64(estimate.TextTokens(c.Text))
	}
	return total
}

func budgetTextTokens(v any) (total int64) {
	switch v := v.(type) {
	case string:
		return int64(estimate.TextTokens(v))
	case []any:
		for _, item := range v {
			total += budgetTextTokens(item)
		}
	case map[string]any:
		for _, key := range []string{"text", "arguments", "function"} {
			total += budgetTextTokens(v[key])
		}
	}
	return total
}

func (b *requestBudget) completionUsage(body []byte) budget.Usage {
	var resp billedResponse
	if json.Unmarshal(body, &resp) != nil {
		return b.estimate
	}
	usage := budget.Usage{Input: b.estimate.Input, Output: resp.outputTokens()}
	if resp.Usage != nil {
		usage = resp.Usage.use(usage)
	}
	return usage
}

// streamBilling keeps usage independently of the bounded cache collector.
type streamBilling struct {
	data     sseDataLines
	output   int64
	usage    *billedUsage
	overflow bool
}

func (s *streamBilling) line(line []byte) {
	line = bytes.TrimRight(line, "\r\n")
	if s.overflow && len(line) != 0 {
		return
	}
	s.overflow = false
	payload, err := s.data.line(line, 1<<20)
	if err != nil {
		s.data = s.data[:0]
		s.overflow = true
		return
	}
	var response billedResponse
	if len(payload) > 0 && json.Unmarshal(payload, &response) == nil {
		s.output += response.outputTokens()
		if response.Usage != nil {
			s.usage = response.Usage
		}
	}
}

func (s *streamBilling) settle(b *requestBudget) {
	u := budget.Usage{Input: b.estimate.Input, Output: s.output}
	if s.usage != nil {
		u = s.usage.use(u)
	}
	b.settle(u)
}
