package cache

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestV13DiagnosticWirePrivacyAndPrecision(t *testing.T) {
	trace := &SemanticTrace{}
	stamp := int64(1700000000000000123)
	trace.Add("entry", map[string]any{"model": "RAW_MODEL_Y", "slots": map[string]string{"fact": "RAW_CONTEXT_X"},
		"snapshot_unix_ns": stamp, "score": math.NaN(), "actual_point_id": "public-opaque-id"})
	event := trace.Stages[0]
	if event["snapshot_unix_ns"] != stamp {
		t.Fatal("nanosecond integer precision/type lost")
	}
	if event["actual_point_id"] != nil || event["actual_point_id_sha256"] != semanticDiagnosticDigest("public-opaque-id") {
		t.Fatal("digest mislabeled as actual point ID")
	}
	body, err := json.Marshal(event)
	if err != nil || strings.Contains(string(body), "RAW_MODEL_Y") || strings.Contains(string(body), "RAW_CONTEXT_X") {
		t.Fatal("opaque diagnostic JSON leaked or failed")
	}
	for _, rawID := range []string{strings.Repeat("a", 64), "123e4567-e89b-12d3-a456-426614174000", "public-raw-point"} {
		ids := &SemanticTrace{}
		keptDigest := strings.Repeat("f", 64)
		ids.Add("scoring", map[string]any{"top1_id": rawID, "top2_id": rawID, "profile_id": rawID,
			"actual_point_id": rawID, "id": rawID, "point_id_sha256": keptDigest,
			"tenant_scope": keptDigest, "stage1_has_id": []string{rawID}, "status": "completed"})
		e := ids.Stages[0]
		for _, field := range []string{"top1_id", "top2_id", "profile_id"} {
			if e[field] != semanticDiagnosticDigest(rawID) {
				t.Fatalf("raw ID field %s not force-digested", field)
			}
		}
		if e["actual_point_id"] != nil || e["id"] != nil || e["actual_point_id_sha256"] != semanticDiagnosticDigest(rawID) || e["id_sha256"] != semanticDiagnosticDigest(rawID) {
			t.Fatal("actual/raw ID labels changed")
		}
		if e["stage1_has_id"] != nil || e["stage1_has_id_sha256"].([]string)[0] != semanticDiagnosticDigest(rawID) {
			t.Fatal("raw narrowing ID not digested")
		}
		if e["point_id_sha256"] != keptDigest || e["tenant_scope"] != keptDigest || e["status"] != "completed" {
			t.Fatal("declared digest/scope/code reinterpreted")
		}
		encoded, err := json.Marshal(e)
		if err != nil || strings.Contains(string(encoded), rawID) {
			t.Fatal("raw point ID in actual serialized trace")
		}
	}
	empty := &SemanticTrace{}
	empty.Add("scoring", map[string]any{"top1_id": "", "top2_id": nil})
	if empty.Stages[0]["top1_id"] != "" || empty.Stages[0]["top2_id"] != nil {
		t.Fatal("empty/null raw ID semantics changed")
	}
	if _, exists := empty.Stages[0]["profile_id"]; exists {
		t.Fatal("absent raw ID fabricated")
	}
	for i := 0; i < semanticDiagnosticWireLimit+2; i++ {
		trace.Add("candidate", map[string]any{"rank": i})
	}
	if len(trace.Stages) != semanticDiagnosticWireLimit || trace.Stages[len(trace.Stages)-1]["truncated"] != true {
		t.Fatal("diagnostic wire limit not explicit/bounded")
	}
}

func TestV13DiagnosticBranchOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, main, auxiliary string
		enforce               bool
	}{
		{"normal_with_shadow", "normal", "reuse_shadow", false},
		{"enforce", "reuse_enforce", "reuse_enforce", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, in, calls := reuseShadowFixture(t, nil)
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			q.Session = "public-history-early-reject"
			trace := &SemanticTrace{}
			trace.Add("lookup_branch", map[string]any{"path": tc.main})
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "fixture_main_terminal"})
			q.diagnostic, q.diagnosticPath = trace, tc.main
			if tc.enforce {
				_ = o.semantic.evaluateReuse(context.Background(), q, true, trace, func() bool { return true })
			} else {
				o.semantic.observeReuseShadow(context.Background(), q)
			}
			if calls.Load() != 0 {
				t.Fatal("early reject reached reviewer")
			}
			if trace.Stages[0]["path"] != tc.main || trace.Stages[1]["outcome"] != "MISS" {
				t.Fatal("auxiliary diagnostic overwrote main branch/terminal")
			}
			if len(trace.Stages) != 3 || trace.Stages[2]["stage"] != "reuse_gate" || trace.Stages[2]["path"] != tc.auxiliary || trace.Stages[2]["outcome"] != "REJECT" || trace.Stages[2]["subgate"] != "context_or_NoContext_proof" {
				t.Fatal("reuse raw diagnostic path mislabeled")
			}
		})
	}
}

// Nine real memory-store cases plus three real guard cases implement twelve
// public controls. These are M8 typed-input tests, not HTTP/BuildKey claims.
func TestV13DiagnosticPublicControls(t *testing.T) {
	base := semanticEntry{ID: "public-point", TenantScope: "private-tenant-test", ModelScope: "private-model-test",
		RevisionScope: "private-revision-test", KnowledgeScope: "private-knowledge-test", ConstraintScope: "generation-test",
		ExtraScope: "extra-test", PromptScope: "system-test", StoredAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	for _, tc := range []struct {
		name   string
		change func(*semanticEntry)
		want   int
	}{
		{"positive", func(*semanticEntry) {}, 1},
		{"tenant", func(q *semanticEntry) { q.TenantScope += "-other" }, 0},
		{"model", func(q *semanticEntry) { q.ModelScope += "-other" }, 0},
		{"revision", func(q *semanticEntry) { q.RevisionScope += "-other" }, 0},
		{"knowledge", func(q *semanticEntry) { q.KnowledgeScope += "-other" }, 0},
		{"generation", func(q *semanticEntry) { q.ConstraintScope += "-other" }, 0},
		{"extra_max_ctx", func(q *semanticEntry) { q.ExtraScope += "-other" }, 0},
		{"system_prompt", func(q *semanticEntry) { q.PromptScope += "-other" }, 0},
		{"expiry", func(q *semanticEntry) { q.ExpiresAt = time.Now().Add(-time.Second) }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, entry := base, base
			if tc.name == "expiry" {
				tc.change(&entry)
			} else {
				tc.change(&query)
			}
			store := &semanticMemoryStore{items: map[string]semanticEntry{entry.ID: entry}}
			query.diagnostic = &SemanticTrace{}
			query.diagnosticPath = "normal"
			found, err := store.Search(context.Background(), query, nil, 20)
			if err != nil || len(found.Items) != tc.want {
				t.Fatalf("count=%d err=%v", len(found.Items), err)
			}
			encoded, err := json.Marshal(query.diagnostic.Stages)
			if err != nil || len(query.diagnostic.Stages) == 0 {
				t.Fatal("missing diagnostic evidence")
			}
			for _, secret := range []string{base.TenantScope, base.ModelScope, base.RevisionScope, base.KnowledgeScope} {
				if strings.Contains(string(encoded), secret) {
					t.Fatal("raw scope escaped opaque export")
				}
			}
		})
	}
	for _, kind := range []string{"history", "tool_evidence"} {
		t.Run(kind, func(t *testing.T) {
			o, in, calls := reuseShadowFixture(t, nil)
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			if kind == "history" {
				q.Session = "public-history-fixture"
			} else {
				q.Evidence = "public-tool-fixture"
			}
			trace := &SemanticTrace{}
			result := o.semantic.evaluateReuse(context.Background(), q, true, trace, func() bool { return true })
			if result.Hit || calls.Load() != 0 {
				t.Fatal("context-bearing source reached reuse reviewer")
			}
			found := false
			for _, stage := range trace.Stages {
				if stage["subgate"] == "context_or_NoContext_proof" {
					found = true
				}
			}
			if !found {
				t.Fatal("missing actual early context gate observation")
			}
		})
	}
	t.Run("same_answer_different_fact", func(t *testing.T) {
		a := semanticEntryFrom(semanticTestInput("public", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出一个整数。"), "public-knowledge", 32768, true)
		b := semanticEntryFrom(semanticTestInput("public", "矩形长21厘米、宽6厘米，求面积，以平方厘米为单位。仅输出一个整数。"), "public-knowledge", 32768, true)
		target := semanticTargetMemo{query: a}
		if !target.mismatch(b) {
			t.Fatal("equal arithmetic output merged different source facts")
		}
	})
}

// Explicitly enter the reviewer before expiry, then expire the same local
// candidate across that network boundary. A pre-review rejection cannot pass.
func TestV13DiagnosticExpiryAfterReview(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	o, in, _ := reuseShadowFixture(t, func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"equivalent\"}"},"finish_reason":"stop"}]}`))
	})
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	found, err := o.semantic.store.Search(context.Background(), q, []float64{1, 0, 0}, 20)
	if err != nil || len(found.Items) != 1 {
		t.Fatal("missing fixture entry")
	}
	e := found.Items[0]
	e.ExpiresAt = time.Now().Add(300 * time.Millisecond)
	o.semantic.store.(*stage1FakeStore).put(e)
	trace := &SemanticTrace{}
	q.diagnostic, q.diagnosticPath = trace, "reuse_enforce"
	done := make(chan SemanticLookupResult, 1)
	go func() {
		done <- o.semantic.evaluateReuse(context.Background(), q, true, trace, func() bool { return true })
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("reviewer was not entered before expiry")
	}
	timer := time.NewTimer(time.Until(e.ExpiresAt) + time.Millisecond)
	<-timer.C
	close(release)
	select {
	case result := <-done:
		if result.Hit {
			t.Fatal("candidate expired across reviewer boundary was reused")
		}
	case <-time.After(time.Second):
		t.Fatal("reuse did not return after reviewer release")
	}
}
