package cache

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func ambiguousWritebackTestCache(t *testing.T, enabled bool) (*Orchestrator, SemanticInput) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embed":
			_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
		case "/rerank":
			_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":4},{"index":1,"relevance_score":4}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	store := newStage1FakeStore()
	o := newStage1TestCache(t, &stage1CountingService{Server: server}, store, func(opts *SemanticOptions) {
		disabled := false
		opts.Stage1.Enabled = &disabled
		opts.SuppressAmbiguousWriteback = enabled
		opts.Score.Threshold = .55
	})
	in := stage1TestInput("tenant-a", "Explain route cache")
	entry := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	entry.Vector, entry.DenseScore = []float64{1, 0, 0}, 1
	entry.StoredAt, entry.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
	entry.ID, entry.Value = "first", []byte(`{"answer":"first response"}`)
	store.put(entry)
	entry.ID, entry.Value = "second", []byte(`{"answer":"different response"}`)
	store.put(entry)
	return o, in
}

func ambiguousWritebackLookup(t *testing.T, o *Orchestrator, in SemanticInput) SemanticLookupResult {
	t.Helper()
	result := o.LookupSemantic(context.Background(), in)
	if result.Hit || result.Failed || result.TimedOut || result.Shadow || result.Reason != "low_margin" {
		t.Fatalf("expected real low-margin MISS: %+v", result)
	}
	return result
}

func TestSemanticAmbiguousWritebackDefaultAndDiagnosticIndependent(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		o, in := ambiguousWritebackTestCache(t, enabled)
		result := ambiguousWritebackLookup(t, o, in)
		value := []byte(`{"answer":"origin"}`)
		o.StoreSemantic(in, value, "application/json", result)
		want := 1
		if enabled {
			want = 0
		}
		if len(o.semantic.queue) != want || o.semantic.dropped.Load() != 0 {
			t.Fatalf("enabled=%v queued=%d dropped=%d", enabled, len(o.semantic.queue), o.semantic.dropped.Load())
		}
		if string(value) != `{"answer":"origin"}` {
			t.Fatal("origin response mutated")
		}
	}
}

func TestSemanticAmbiguousWritebackSuppressesUnverifiedLookup(t *testing.T) {
	for _, decision := range []SemanticLookupResult{
		{Reason: "timeout", Failed: true, TimedOut: true},
		{Reason: "dependency_error", Failed: true},
		{Reason: "reranker_breaker_open"},
		{Reason: "stage2_admission_rejected"},
	} {
		t.Run(decision.Reason, func(t *testing.T) {
			o, in := ambiguousWritebackTestCache(t, true)
			result := o.semantic.bindAmbiguousWriteback(in, decision)
			o.StoreSemantic(in, []byte("origin"), "text/plain", result)
			if len(o.semantic.queue) != 0 {
				t.Fatal("unverified lookup introduced an L3 profile")
			}
			o.StoreSemantic(in, []byte("origin"), "text/plain", decision)
			if len(o.semantic.queue) != 1 {
				t.Fatal("a result without the request-local proof changed writeback")
			}
		})
	}
}

func TestSemanticAmbiguousWritebackPreservesDriftAndEvidence(t *testing.T) {
	o, in := ambiguousWritebackTestCache(t, true)
	in.Diagnostic = &SemanticTrace{}
	result := ambiguousWritebackLookup(t, o, in)
	view := in.Diagnostic.Stages
	query := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	o.semantic.rememberReplay(query, []byte(`{"answer":"earlier replay"}`))
	o.StoreSemantic(in, []byte(`{"answer":"changed origin"}`), "application/json", result)
	if o.semantic.falsePositives.Load() != 1 || o.semantic.answerDrift.Load() != 1 {
		t.Fatal("suppression skipped the existing answer-drift self-check")
	}
	var evidence map[string]any
	for _, stage := range view {
		if stage["stage"] == "final" {
			evidence, _ = stage["profile_enqueue"].(map[string]any)
		}
	}
	if evidence["accepted"] != false || evidence["suppressed"] != true || evidence["reason"] != "ambiguous_writeback_suppressed" || evidence["persisted"] != nil || evidence["visible"] != nil {
		t.Fatalf("incorrect suppression evidence: %v", evidence)
	}
	if len(o.semantic.queue) != 0 || o.semantic.dropped.Load() != 0 {
		t.Fatal("suppression was queued or mislabeled as a queue drop")
	}
}

func TestSemanticAmbiguousWritebackRequiresActualFinalResult(t *testing.T) {
	o, in := ambiguousWritebackTestCache(t, true)
	actual := ambiguousWritebackLookup(t, o, in)
	variants := map[string][]SemanticLookupResult{
		"missing":    nil,
		"fabricated": {{Reason: "low_margin"}},
		"multiple":   {actual, actual},
	}
	for _, reason := range []string{"accepted", "target_mismatch", "no_fence_entries", "repeat_miss", "stage2_admission_rejected", "low_semantic", "low_rerank"} {
		result := actual
		result.Reason = reason
		variants[reason] = []SemanticLookupResult{result}
	}
	for _, name := range []string{"hit", "shadow", "failed", "timeout", "promoted"} {
		result := actual
		switch name {
		case "hit":
			result.Hit = true
		case "shadow":
			result.Shadow = true
		case "failed":
			result.Failed = true
		case "timeout":
			result.TimedOut = true
		case "promoted":
			result.Promoted = true
		}
		variants[name] = []SemanticLookupResult{result}
	}
	for name, results := range variants {
		t.Run(name, func(t *testing.T) {
			o.StoreSemantic(in, []byte("origin"), "text/plain", results...)
			if len(o.semantic.queue) != 1 {
				t.Fatal("legacy writeback incorrectly suppressed")
			}
			<-o.semantic.queue
		})
	}
	other, otherInput := ambiguousWritebackTestCache(t, true)
	other.StoreSemantic(otherInput, []byte("origin"), "text/plain", actual)
	if len(other.semantic.queue) != 1 {
		t.Fatal("a different cache instance accepted the private binding")
	}
}

func TestSemanticAmbiguousWritebackBindsEveryInputDimension(t *testing.T) {
	o, in := ambiguousWritebackTestCache(t, true)
	actual := ambiguousWritebackLookup(t, o, in)
	floatValue, intValue, seedValue := .25, 17, int64(42)
	changes := map[string]func(*SemanticInput){
		"tenant":   func(x *SemanticInput) { x.TenantID += " other" },
		"model":    func(x *SemanticInput) { x.Model += " other" },
		"revision": func(x *SemanticInput) { x.ModelRevision += " other" },
		"messages": func(x *SemanticInput) {
			x.NormalizedMessages = append(append([]byte(nil), x.NormalizedMessages...), ' ')
		},
		"extra":           func(x *SemanticInput) { x.Extra = map[string]string{"other": "fence"} },
		"temperature":     func(x *SemanticInput) { x.Parameters.Temperature = &floatValue },
		"top_p":           func(x *SemanticInput) { x.Parameters.TopP = &floatValue },
		"max_tokens":      func(x *SemanticInput) { x.Parameters.MaxTokens = &intValue },
		"stop":            func(x *SemanticInput) { x.Parameters.Stop = []string{"stop"} },
		"presence":        func(x *SemanticInput) { x.Parameters.PresencePenalty = &floatValue },
		"frequency":       func(x *SemanticInput) { x.Parameters.FrequencyPenalty = &floatValue },
		"seed":            func(x *SemanticInput) { x.Parameters.Seed = &seedValue },
		"tools":           func(x *SemanticInput) { x.Parameters.Tools = []byte(`[]`) },
		"response_format": func(x *SemanticInput) { x.Parameters.ResponseFormat = []byte(`{}`) },
		"n":               func(x *SemanticInput) { x.Parameters.N = &intValue },
		"parameter_extra": func(x *SemanticInput) { x.Parameters.Extra = []byte(`{"x":1}`) },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			changed := in
			change(&changed)
			o.StoreSemantic(changed, []byte("origin"), "text/plain", actual)
			if name == "tools" {
				if len(o.semantic.queue) != 0 {
					t.Fatal("tool request entered L3 writeback")
				}
				return
			}
			if len(o.semantic.queue) != 1 {
				t.Fatal("changed input incorrectly inherited suppression")
			}
			<-o.semantic.queue
		})
	}
	other := stage1TestInput("other-tenant", "Explain route cache")
	_ = o.LookupSemantic(context.Background(), other)
	copyOfInput, copyOfResult := in, actual
	o.StoreSemantic(copyOfInput, []byte("origin"), "text/plain", copyOfResult)
	if len(o.semantic.queue) != 0 {
		t.Fatal("another request overwrote the original request-local binding")
	}
}

func TestSemanticAmbiguousWritebackPreservesQuiesceAndQueueDrops(t *testing.T) {
	o, in := ambiguousWritebackTestCache(t, true)
	result := ambiguousWritebackLookup(t, o, in)
	o.RequestSemanticQuiesce()
	o.StoreSemantic(in, []byte("origin"), "text/plain", result)
	if len(o.semantic.queue) != 0 || o.semantic.dropped.Load() != 1 {
		t.Fatal("quiesce drop behavior changed")
	}
	o, in = ambiguousWritebackTestCache(t, false)
	for len(o.semantic.queue) < cap(o.semantic.queue) {
		o.semantic.queue <- semanticTask{}
	}
	o.StoreSemantic(in, []byte("origin"), "text/plain")
	if len(o.semantic.queue) != cap(o.semantic.queue) || o.semantic.dropped.Load() != 1 {
		t.Fatal("ordinary full-queue drop behavior changed")
	}
}

func TestSemanticAmbiguousWritebackShadowDoesNotIssueBinding(t *testing.T) {
	o, in := ambiguousWritebackTestCache(t, true)
	o.semantic.opts.Mode = "shadow"
	result := o.LookupSemantic(context.Background(), in)
	if result.Hit || !result.Shadow || result.Reason != "low_margin" || result.ambiguousWriteback != nil {
		t.Fatalf("shadow issued suppression proof or changed lookup: %+v", result)
	}
	o.StoreSemantic(in, []byte("origin"), "text/plain", result)
	if len(o.semantic.queue) != 1 {
		t.Fatal("shadow writeback changed")
	}
}
