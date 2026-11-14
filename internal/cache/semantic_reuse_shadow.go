package cache

// M8: default-off bounded semantic review. Shadow observes only; explicit
// enforce may replay after independent hard gates and a final version fence.
// The verifier alone never authorizes replay; no path writes profiles or text logs.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SemanticReuseShadowOptions is mapped from M0's effective reuse_shadow config.
// Timeout bounds the whole synchronous task; MaxCalls bounds reserved reviews
// over the process lifetime, including reservations canceled before HTTP send.
type SemanticReuseShadowOptions struct {
	Enabled                      bool
	Mode                         string
	Endpoint, Model, APIKey      string
	Timeout                      time.Duration
	MaxResponseBytes             int64
	MaxCandidates, MaxConcurrent int
	MaxCalls                     int64
}

// SemanticReuseShadowStats contains scalar observations, never request data.
// CallsReserved is an upper bound on HTTP attempts, not proof of an HTTP send.
type SemanticReuseShadowStats struct {
	Enabled           bool   `json:"enabled"`
	Mode              string `json:"mode"`
	Closed            bool   `json:"closed"`
	Active            int    `json:"active"`
	Evaluated         int64  `json:"evaluated"`
	Compatible        int64  `json:"compatible"`
	Incompatible      int64  `json:"incompatible"`
	Unproved          int64  `json:"unproved"`
	Candidates        int64  `json:"candidates"`
	CallsReserved     int64  `json:"calls_reserved"`
	Equivalent        int64  `json:"equivalent"`
	Different         int64  `json:"different"`
	Unknown           int64  `json:"unknown"`
	BusySkipped       int64  `json:"busy_skipped"`
	BudgetSkipped     int64  `json:"budget_skipped"`
	Canceled          int64  `json:"canceled"`
	ContextRejected   int64  `json:"context_rejected"`
	NoCandidates      int64  `json:"no_candidates"`
	UnsupportedAnswer int64  `json:"unsupported_answer"`
	Errors            int64  `json:"errors"`
	LatencySamples    int64  `json:"latency_samples"`
	LatencyP95MS      int64  `json:"latency_p95_ms"`
}

type semanticReuseShadow struct {
	opts                         SemanticReuseShadowOptions
	verifier                     *semanticReuseVerifier
	mu                           sync.Mutex
	stats                        SemanticReuseShadowStats
	next                         uint64
	cancels                      map[uint64]context.CancelFunc
	latency                      []int64
	latencyNext, latencyCapacity int
}

func semanticReuseModeValid(mode string) bool {
	return mode == "" || mode == "shadow" || mode == "enforce"
}

func newSemanticReuseShadow(opts SemanticReuseShadowOptions, sampleCapacity int) (*semanticReuseShadow, error) {
	if opts.Mode == "" {
		opts.Mode = "shadow"
	}
	if !semanticReuseModeValid(opts.Mode) {
		return nil, errors.New("semantic reuse mode is invalid")
	}
	if opts.Mode == "enforce" && !opts.Enabled {
		return nil, errors.New("semantic reuse enforce requires enabled verifier")
	}
	if !opts.Enabled {
		return nil, nil
	}
	endpoint, err := url.Parse(opts.Endpoint)
	if err != nil || !semanticReuseEndpointValid(opts.Endpoint) || strings.ContainsAny(opts.Endpoint, "?#") || strings.ContainsAny(opts.APIKey, "\r\n") || strings.TrimSpace(opts.Model) == "" ||
		opts.Timeout <= 0 || opts.Timeout > time.Minute || opts.MaxResponseBytes <= 0 || opts.MaxResponseBytes > 1<<20 ||
		opts.MaxCandidates <= 0 || opts.MaxCandidates > 2 || opts.MaxConcurrent <= 0 || opts.MaxConcurrent > 64 || opts.MaxCalls <= 0 || opts.MaxCalls > 1000000 {
		return nil, errors.New("semantic reuse shadow configuration is incomplete or invalid")
	}
	if strings.HasSuffix(endpoint.Host, ":") {
		return nil, errors.New("semantic reuse shadow configuration is incomplete or invalid")
	}
	if endpoint.Port() != "" {
		port, err := strconv.Atoi(endpoint.Port())
		if err != nil || port < 1 || port > 65535 {
			return nil, errors.New("semantic reuse shadow configuration is incomplete or invalid")
		}
	}
	v := newSemanticReuseVerifier(semanticReuseVerifierOptions{Enabled: true, Endpoint: opts.Endpoint,
		Model: opts.Model, APIKey: opts.APIKey, Timeout: opts.Timeout, MaxResponseBytes: opts.MaxResponseBytes})
	if !v.ready {
		return nil, errors.New("semantic reuse shadow verifier is not configured")
	}
	return &semanticReuseShadow{opts: opts, verifier: v, stats: SemanticReuseShadowStats{Enabled: true, Mode: opts.Mode},
		cancels: make(map[uint64]context.CancelFunc), latencyCapacity: sampleCapacity}, nil
}

func (s *semanticReuseShadow) snapshot() *SemanticReuseShadowStats {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := s.stats
	stats.LatencySamples = int64(len(s.latency))
	stats.LatencyP95MS = p95Of(s.latency)
	return &stats
}

func (s *semanticReuseShadow) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.stats.Closed = true
	for _, cancel := range s.cancels {
		cancel()
	}
	s.mu.Unlock()
	s.verifier.close()
}

func (s *semanticReuseShadow) begin(parent context.Context) (context.Context, func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if parent.Err() != nil || s.stats.Closed {
		s.stats.Canceled++
		return nil, nil, false
	}
	if s.stats.CallsReserved >= s.opts.MaxCalls {
		s.stats.BudgetSkipped++
		return nil, nil, false
	}
	if s.stats.Active >= s.opts.MaxConcurrent {
		s.stats.BusySkipped++
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(parent, s.opts.Timeout)
	s.next++
	id := s.next
	s.cancels[id] = cancel
	s.stats.Active++
	s.stats.Evaluated++
	started := time.Now()
	return ctx, func() {
		cancel()
		s.mu.Lock()
		delete(s.cancels, id)
		s.stats.Active--
		if s.latencyCapacity > 0 {
			elapsed := time.Since(started).Milliseconds()
			if len(s.latency) < s.latencyCapacity {
				s.latency = append(s.latency, elapsed)
			} else {
				s.latency[s.latencyNext] = elapsed
				s.latencyNext = (s.latencyNext + 1) % s.latencyCapacity
			}
		}
		s.mu.Unlock()
	}, true
}

func (s *semanticReuseShadow) update(fn func(*SemanticReuseShadowStats)) {
	s.mu.Lock()
	fn(&s.stats)
	s.mu.Unlock()
}

func (s *semanticReuseShadow) reserve(ctx context.Context) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil || s.stats.Closed {
		s.stats.Canceled++
		return false
	}
	if s.stats.CallsReserved >= s.opts.MaxCalls {
		s.stats.BudgetSkipped++
		return false
	}
	s.stats.CallsReserved++
	return true
}

type semanticReuseRelation uint8

const (
	semanticReuseUnproved semanticReuseRelation = iota
	semanticReuseCompatible
	semanticReuseIncompatible
)

// Unknown parser output is distinct from a proved value conflict. The existing
// replay gate remains unchanged; this classifier is only for shadow routing.
func semanticReuseTaskRelation(q, e semanticEntry) semanticReuseRelation {
	if !sameSemanticFence(q, e) || !q.taskContextFree || !e.taskContextFree || q.Evidence != "" || e.Evidence != "" || q.Session != "" || e.Session != "" {
		return semanticReuseIncompatible
	}
	entryScopes := semanticEvidenceScopes(e)
	for key, scope := range semanticEvidenceScopes(q) {
		if scope == "" || entryScopes[key] == "" {
			return semanticReuseIncompatible
		}
	}
	qa, ea := semanticSplitTaskOutput(q.Question), semanticSplitTaskOutput(e.Question)
	if !qa.Valid || !ea.Valid || qa.Present != ea.Present || (qa.Present && qa.Raw != ea.Raw) {
		return semanticReuseIncompatible
	}
	a, b := semanticReuseOriginalSlots(q), semanticReuseOriginalSlots(e)
	// Check all independently known fields even when task_relation is unknown.
	if a[string(slotNegation)] != b[string(slotNegation)] {
		return semanticReuseIncompatible
	}
	for _, rule := range semanticSlotRules {
		av, bv := a[string(rule.kind)], b[string(rule.kind)]
		if av != "" && bv != "" && !strings.ContainsRune(av, '?') && !strings.ContainsRune(bv, '?') && av != bv {
			return semanticReuseIncompatible
		}
	}
	for _, kind := range semanticTargetConsistencyRules {
		av, bv := a[string(kind)], b[string(kind)]
		if av != "" && bv != "" && !strings.ContainsRune(av, '?') && !strings.ContainsRune(bv, '?') && av != bv {
			return semanticReuseIncompatible
		}
	}
	if qa, qok := semanticSummaryRequest(q.Question); qok {
		if ea, eok := semanticSummaryRequest(e.Question); eok && (qa.topic != ea.topic || qa.count != ea.count || qa.ordinal != ea.ordinal || qa.maximum != ea.maximum) {
			return semanticReuseIncompatible
		}
	}
	if av, bv := a[string(slotFact)], b[string(slotFact)]; av != "?" && bv != "?" && semanticQuestionFactSlotMismatch(av, bv) == semanticSlotValueConflict {
		return semanticReuseIncompatible
	}
	_, qproved := semanticClosedTaskProjection(q)
	_, eproved := semanticClosedTaskProjection(e)
	if qproved && eproved {
		if semanticSlotMismatch(a, b) != semanticSlotMatch || semanticTargetMismatch(q, e) {
			return semanticReuseIncompatible
		}
		return semanticReuseCompatible
	}
	return semanticReuseUnproved
}

// Serialized slots cannot hide a conflict present in the original question.
func semanticReuseOriginalSlots(e semanticEntry) map[string]string {
	e.Slots = extractSlots(semanticSafetyQuestion(e.Question) + "\n" + e.Evidence)
	setSemanticQuestionFactSlot(e.Slots, e.Question)
	applySemanticTaskQuantifier(e, e.Slots)
	return semanticEntryQuestionFactSlots(e)
}

// Only a complete supported single assistant answer is presented to the model.
// Unsupported/SSE/tool/refusal/truncated envelopes are never partially decoded.
func semanticReuseAnswerText(e semanticEntry) (string, bool) {
	if _, ok := semanticAnswerIdentity(e.Value); !ok {
		return "", false
	}
	var response struct {
		Choices []struct {
			Index        int                        `json:"index"`
			FinishReason string                     `json:"finish_reason"`
			Message      map[string]json.RawMessage `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(e.Value, &response) != nil || len(response.Choices) != 1 {
		return "", false
	}
	c := response.Choices[0]
	if c.Index != 0 || c.FinishReason != "stop" || len(c.Message) != 2 || !semanticJSONString(c.Message["role"], "assistant") {
		return "", false
	}
	var answer string
	if json.Unmarshal(c.Message["content"], &answer) != nil || strings.TrimSpace(answer) == "" {
		return "", false
	}
	return answer, true
}

func (s *semanticCache) observeReuseShadow(parent context.Context, q semanticEntry) {
	_ = s.evaluateReuse(parent, q, false, nil, nil)
}

func (s *semanticCache) reuseEnforceEligible(q semanticEntry) bool {
	if s.reuseShadow == nil || s.reuseShadow.opts.Mode != "enforce" || s.opts.Mode != "enforce" || q.Slots[string(slotTaskRelation)] != "?" || !q.taskContextFree || q.Session != "" || q.Evidence != "" || len(q.Question) > 16384 || strings.Contains(q.Question, "`") || semanticRelationSplitNumberRE.MatchString(q.Question) {
		return false
	}
	contract := semanticSplitTaskOutput(q.Question)
	if !contract.Present || !contract.Valid {
		return false
	}
	ast := semanticASTRun(contract.Body, semanticASTAllGrammars())
	return !ast.HardReject && len(ast.Candidates) == 0
}

func semanticReuseFinite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func semanticReuseUncontradictedBody(e semanticEntry) bool {
	contract := semanticSplitTaskOutput(e.Question)
	if !contract.Present || !contract.Valid {
		return false
	}
	ast := semanticASTRun(contract.Body, semanticASTAllGrammars())
	if ast.HardReject {
		return false
	}
	if len(ast.Candidates) > 0 {
		view, recognized := semanticTaskV5Proof(e.Question)
		return recognized && view != nil
	}
	return true
}

// Unranked competitors retain their semantic upper bound (rerank <= 1).
// A model's opinion never removes a rival or increases this margin.
func semanticReuseMargin(ranked, unranked []semanticCandidate) float64 {
	if len(ranked) == 0 {
		return 0
	}
	best := ranked[0]
	same := func(value []byte) bool {
		a, aok := semanticAnswerIdentity(best.entry.Value)
		b, bok := semanticAnswerIdentity(value)
		if aok && bok {
			return bytes.Equal(a, b)
		}
		return bytes.Equal(best.entry.Value, value)
	}
	rival, found := float64(0), false
	add := func(candidate semanticCandidate, score float64) {
		if same(candidate.entry.Value) {
			return
		}
		if !semanticReuseFinite(score) {
			score = math.Inf(1)
		}
		if !found || score > rival {
			rival = score
			found = true
		}
	}
	for _, candidate := range ranked[1:] {
		add(candidate, candidate.score)
	}
	for _, candidate := range unranked {
		add(candidate, candidate.semantic)
	}
	if !found {
		return best.score
	}
	return best.score - rival
}

// Only the missing complete task relation is delegated to the model. Every
// other existing one-sided/unknown hard slot remains a rejection.
func semanticReuseEnforceSlots(q, e semanticEntry) bool {
	a, b := semanticReuseOriginalSlots(q), semanticReuseOriginalSlots(e)
	// An identical validated output binder already owns output-only "only".
	// Compare body quantifiers, preserving every actual task scope restriction.
	for _, side := range []struct {
		entry semanticEntry
		slots map[string]string
	}{{q, a}, {e, b}} {
		body := semanticSplitTaskOutput(side.entry.Question).Body
		claims := extractSlots(semanticSafetyQuestion(body))
		delete(side.slots, string(slotQuantifier))
		if value := claims[string(slotQuantifier)]; value != "" {
			side.slots[string(slotQuantifier)] = value
		}
	}
	delete(a, string(slotTaskRelation))
	delete(b, string(slotTaskRelation))
	if semanticSlotMismatch(a, b) != semanticSlotMatch {
		return false
	}
	for _, kind := range semanticTargetConsistencyRules {
		av, aok := a[string(kind)]
		bv, bok := b[string(kind)]
		if aok != bok || av != bv {
			return false
		}
	}
	return true
}

func semanticReuseAnswerContract(question, answer string) bool {
	contract := semanticSplitTaskOutput(question)
	if !contract.Valid {
		return false
	}
	if !contract.Present {
		return true
	}
	spec, ok := semanticParseTaskOutput(contract.Raw)
	if !ok {
		return false
	}
	for _, renderer := range spec.renderers {
		pattern := regexp.QuoteMeta(renderer)
		pattern = strings.ReplaceAll(pattern, "HH:MM", `(?:[01][0-9]|2[0-3]):[0-5][0-9]`)
		pattern = strings.ReplaceAll(pattern, "N", semanticOutputNumber)
		pattern = strings.ReplaceAll(pattern, "D", `[0-9]+`)
		if regexp.MustCompile("^(?:" + pattern + ")$").MatchString(answer) {
			return true
		}
	}
	return false
}

func (s *semanticCache) evaluateReuse(parent context.Context, q semanticEntry, enforce bool, trace *SemanticTrace, finalFence func() bool) SemanticLookupResult {
	miss := SemanticLookupResult{Reason: "reuse_unproved"}
	if trace != nil { q.diagnostic = trace }; if q.diagnostic != nil { trace = q.diagnostic; if enforce { q.diagnosticPath = "reuse_enforce" } else { q.diagnosticPath = "reuse_shadow" } }
	r := s.reuseShadow
	if r == nil || q.Question == "" {
		semanticDiagnosticReject(trace, q.diagnosticPath, "missing_reuse_or_question")
		return miss
	}
	// Known complete tasks keep their existing path; no extra model call.
	if _, proved := semanticClosedTaskProjection(q); proved {
		semanticDiagnosticReject(trace, q.diagnosticPath, "known_closed_task")
		return miss
	}
	if q.Slots[string(slotTaskRelation)] != "?" {
		semanticDiagnosticReject(trace, q.diagnosticPath, "known_task_relation")
		return miss
	}
	if !q.taskContextFree || q.Evidence != "" || q.Session != "" {
		semanticDiagnosticReject(trace, q.diagnosticPath, "context_or_NoContext_proof")
		r.update(func(st *SemanticReuseShadowStats) { st.ContextRejected++ })
		return miss
	}
	if !semanticSplitTaskOutput(q.Question).Valid {
		semanticDiagnosticReject(trace, q.diagnosticPath, "output_contract")
		r.update(func(st *SemanticReuseShadowStats) { st.Incompatible++ })
		return miss
	}
	queryParent := parent
	if enforce {
		var cancel context.CancelFunc
		queryParent, cancel = context.WithTimeout(parent, s.opts.QueryBudget)
		defer cancel()
	}
	ctx, finish, ok := r.begin(queryParent)
	if !ok {
		semanticDiagnosticReject(trace, q.diagnosticPath, "reuse_begin_subgate_UNKNOWN")
		return miss
	}
	defer finish()
	if trace != nil { trace.Add("reuse_gate", map[string]any{"path": q.diagnosticPath, "outcome": "PASS", "subgate": "preconditions_and_begin"}) }
	generation := s.reuseGeneration.Load()
	if enforce && generation%2 != 0 {
		miss.Reason = "reuse_reset_in_progress"
		return miss
	}
	if enforce {
		var diagnosticAdmission *SemanticAdmissionObservation
		if trace != nil { diagnosticAdmission = &SemanticAdmissionObservation{} }
		release, ok := s.admitStage2Observed(ctx, diagnosticAdmission)
		if trace != nil { trace.Add("reuse_admission", map[string]any{"site": "admitStage2", "accepted": ok, "observation": diagnosticAdmission}) }
		if !ok {
			miss.Reason = "reuse_admission_rejected"
			return miss
		}
		defer release()
		s.stage.stage2Runs.Add(1)
	}
	fail := func() {
		r.update(func(st *SemanticReuseShadowStats) {
			st.Errors++
			st.Unknown++
			if ctx.Err() != nil {
				st.Canceled++
			}
		})
	}
	// Explicit private HTTP client has no environment proxy or redirects.
	embedCtx, cancelEmbed := context.WithTimeout(ctx, s.opts.Embedding.Timeout)
	if trace != nil { trace.Add("reuse_embedding", map[string]any{"status": "entered"}) }
	vector, err := embedWithClient(embedCtx, s.opts.Embedding, semanticEmbeddingModelQuestion(q), r.verifier.client)
	cancelEmbed()
	if trace != nil { trace.Add("reuse_embedding", map[string]any{"status": "returned", "failed": err != nil, "canceled": ctx.Err() != nil}) }
	if err != nil || ctx.Err() != nil {
		fail()
		if enforce {
			miss = s.lookupFailure(ctx, err, "reuse")
		}
		return miss
	}
	store := s.store
	if original, ok := store.(*qdrantSemanticStore); ok {
		client := *r.verifier.client
		client.Timeout = original.timeout
		store = &qdrantSemanticStore{opts: original.opts, client: &client, timeout: original.timeout}
	}
	limit := maxInt(s.opts.DenseCandidates, s.opts.SparseCandidates)
	if trace != nil { trace.Add("reuse_search", map[string]any{"status": "entered", "limit": limit}) }
	found, err := store.Search(ctx, q, vector, limit)
	if trace != nil { trace.Add("reuse_search", map[string]any{"status": "returned", "failed": err != nil, "canceled": ctx.Err() != nil, "returned_count": len(found.Items), "rejected_expired": found.ExpiredRejected, "legacy_fence_or_decode_rejected": found.FenceRejected}) }
	if err != nil || ctx.Err() != nil {
		fail()
		if enforce {
			miss = s.lookupFailure(ctx, err, "reuse")
		}
		return miss
	}
	// Both the store and this independent path check every isolation fence.
	items := found.Items
	if len(items) > limit {
		items = items[:limit]
	}
	candidates := make([]semanticCandidate, 0, len(items))
	for _, e := range items {
		if trace != nil { trace.Add("reuse_candidate", map[string]any{"point_id_sha256": semanticDiagnosticDigest(e.ID), "profile_task_context_free": e.taskContextFree, "profile_session_empty": e.Session == "", "profile_evidence_empty": e.Evidence == ""}) }
		subgate := ""
		switch {
		case !sameSemanticFence(q, e): subgate = "fence"
		case e.ID == "": subgate = "empty_id"
		case !e.ExpiresAt.After(time.Now()): subgate = "expired"
		case !e.taskContextFree: subgate = "profile_NoContext_unproved"
		case e.Session != "": subgate = "profile_session"
		case e.Evidence != "": subgate = "profile_evidence"
		case enforce && !semanticReuseUncontradictedBody(e): subgate = "body_contradiction"
		case enforce && !semanticReuseEnforceSlots(q, e): subgate = "hard_slots"
		}
		if subgate != "" {
			if trace != nil { trace.Add("reuse_candidate_filter", map[string]any{"outcome": "REJECT", "subgate": subgate, "point_id_sha256": semanticDiagnosticDigest(e.ID)}) }
			r.update(func(st *SemanticReuseShadowStats) { st.Incompatible++ })
			continue
		}
		switch semanticReuseTaskRelation(q, e) {
		case semanticReuseIncompatible:
			if trace != nil { trace.Add("reuse_candidate_filter", map[string]any{"outcome": "REJECT", "subgate": "task_relation_incompatible", "point_id_sha256": semanticDiagnosticDigest(e.ID)}) }
			r.update(func(st *SemanticReuseShadowStats) { st.Incompatible++ })
			continue
		case semanticReuseCompatible:
			if trace != nil { trace.Add("reuse_candidate_filter", map[string]any{"status": "known_compatible_not_reuse_candidate", "point_id_sha256": semanticDiagnosticDigest(e.ID)}) }
			r.update(func(st *SemanticReuseShadowStats) { st.Compatible++ })
			continue
		default:
			r.update(func(st *SemanticReuseShadowStats) { st.Unproved++ })
		}
		candidates = append(candidates, semanticCandidate{entry: e, semantic: semanticSignalScore(q, e, vector, s.opts)})
	}
	if trace != nil { ids := make([]string, len(candidates)); for i, candidate := range candidates { ids[i] = semanticDiagnosticDigest(map[string]any{"id": candidate.entry.ID, "profile": semanticDiagnosticDigest(candidate.entry)}) }; sort.Strings(ids); trace.Add("reuse_local_eligible_set", map[string]any{"point_count": len(ids), "pointset_sha256": semanticDiagnosticDigest(ids), "whole_scope_universe_complete": false}) }
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].semantic == candidates[j].semantic {
			return candidates[i].entry.ID < candidates[j].entry.ID
		}
		return candidates[i].semantic > candidates[j].semantic
	})
	var unranked []semanticCandidate
	maxCandidates := r.opts.MaxCandidates
	if enforce {
		maxCandidates = min(maxCandidates, s.opts.RerankCandidates)
	}
	if len(candidates) > maxCandidates {
		unranked = candidates[maxCandidates:]
		candidates = candidates[:maxCandidates]
	}
	if trace != nil { trace.Add("reuse_candidate_validation", map[string]any{"returned": len(items), "accepted": len(candidates), "unranked": len(unranked)}) }
	if len(candidates) == 0 {
		semanticDiagnosticReject(trace, q.diagnosticPath, "no_compatible_candidate")
		r.update(func(st *SemanticReuseShadowStats) { st.NoCandidates++ })
		return miss
	}
	rerankCtx, cancelRerank := context.WithTimeout(ctx, s.opts.Reranker.Timeout)
	if trace != nil { trace.Add("reuse_rerank", map[string]any{"status": "entered", "candidate_count": len(candidates)}) }
	err = rerankWithClient(rerankCtx, s.opts.Reranker, q.Question, candidates, r.verifier.client)
	cancelRerank()
	if trace != nil { trace.Add("reuse_rerank", map[string]any{"status": "returned", "failed": err != nil, "canceled": ctx.Err() != nil}) }
	if err != nil || ctx.Err() != nil {
		fail()
		if enforce {
			miss = s.lookupFailure(ctx, err, "reuse")
		}
		return miss
	}
	if enforce {
		s.breaker.succeed()
	}
	finalizeCandidates(candidates)
	margin := semanticReuseMargin(candidates, unranked)
	if trace != nil { trace.Add("reuse_scoring", map[string]any{"semantic": candidates[0].semantic, "rerank": candidates[0].rerank, "margin": margin, "point_id_sha256": semanticDiagnosticDigest(candidates[0].entry.ID)}) }
	if enforce && (!semanticReuseFinite(candidates[0].semantic) || !semanticReuseFinite(candidates[0].rerank) || candidates[0].semantic < s.opts.Score.Threshold || candidates[0].rerank < s.opts.Score.Threshold || margin < s.opts.Score.Margin) {
		miss.Reason = "reuse_score_or_margin"
		return miss
	}
	for index, candidate := range candidates {
		if enforce && index > 0 {
			break
		}
		if math.IsNaN(candidate.semantic) || math.IsNaN(candidate.rerank) || candidate.semantic < s.opts.Score.Threshold || candidate.rerank < s.opts.Score.Threshold {
			continue
		}
		e := candidate.entry
		// TTL is checked again after network work; no stale candidate is reviewed.
		if !e.ExpiresAt.After(time.Now()) {
			r.update(func(st *SemanticReuseShadowStats) { st.Incompatible++ })
			continue
		}
		answer, complete := semanticReuseAnswerText(e)
		if !complete {
			r.update(func(st *SemanticReuseShadowStats) { st.UnsupportedAnswer++ })
			continue
		}
		if enforce && (!semanticReuseAnswerContract(q.Question, answer) || !semanticReuseAnswerContract(e.Question, answer)) {
			miss.Reason = "reuse_answer_contract"
			return miss
		}
		if enforce {
			guardDecision := s.guardAnswer(q, e, false)
			if trace != nil { trace.Add("reuse_answer_guard", map[string]any{"allowed": guardDecision.Allowed, "math_verified": guardDecision.MathVerified, "reason": guardDecision.Reason, "point_id_sha256": semanticDiagnosticDigest(e.ID)}) }
			if !guardDecision.Allowed { miss.Reason = "answer_unproved"; return miss }
		}
		r.update(func(st *SemanticReuseShadowStats) { st.Candidates++ })
		if !r.reserve(ctx) {
			semanticDiagnosticReject(trace, q.diagnosticPath, "verifier_reserve_subgate_UNKNOWN")
			return miss
		}
		if trace != nil { trace.Add("reuse_verifier", map[string]any{"status": "entered", "point_id_sha256": semanticDiagnosticDigest(e.ID)}) }
		decision, err := r.verifier.Review(ctx, semanticReuseReview{CurrentQuestion: q.Question, CachedQuestion: e.Question, CachedAnswer: answer})
		if trace != nil { trace.Add("reuse_verifier", map[string]any{"status": decision.String(), "failed": err != nil, "canceled": ctx.Err() != nil}) }
		if err != nil || ctx.Err() != nil {
			fail()
			if enforce {
				miss.Failed = true
				miss.TimedOut = ctx.Err() == context.DeadlineExceeded || isSemanticTimeout(err)
				miss.Reason = "reuse_verifier_error"
			}
			continue
		}
		r.update(func(st *SemanticReuseShadowStats) {
			switch decision {
			case semanticReuseEquivalent:
				st.Equivalent++
			case semanticReuseDifferent:
				st.Different++
			default:
				st.Unknown++
			}
		})
		if enforce && decision == semanticReuseEquivalent {
			r.mu.Lock()
			valid := !r.stats.Closed && sameSemanticFence(q, e) && semanticReuseTaskRelation(q, e) != semanticReuseIncompatible && semanticReuseUncontradictedBody(e) && semanticReuseEnforceSlots(q, e) && generation == s.reuseGeneration.Load() && e.ExpiresAt.After(time.Now()) && finalFence != nil && finalFence() && ctx.Err() == nil && parent.Err() == nil
			if trace != nil { trace.Add("reuse_final_fence", map[string]any{"valid_at_check": valid, "point_id_sha256": semanticDiagnosticDigest(e.ID), "expires_unix_ns": e.ExpiresAt.UnixNano()}) }
			if !valid {
				r.mu.Unlock()
				miss.Reason = "reuse_final_fence"
				return miss
			}
			s.hits.Add(1)
			s.rememberReplay(q, e.Value)
			entry := &Entry{Value: append([]byte(nil), e.Value...), ContentType: e.ContentType, StoredAt: e.StoredAt, ExpiresAt: e.ExpiresAt}
			r.mu.Unlock()
			recordSemanticSourceSelected(trace, q, e)
			return SemanticLookupResult{sourceID: e.ID, Hit: true, Entry: entry, Layer: "L3", Score: candidate.score, Margin: margin, Reason: "reuse_verified"}
		}
		if enforce {
			miss.Reason = "reuse_" + decision.String()
		}
	}
	return miss
}
