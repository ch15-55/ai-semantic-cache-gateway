package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"maas-smart-gateway/internal/cache/taskast"

	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const reuseShadowQuestion = "测量记录以厘米填写，其中这项长度的数值是 1241；现请为同一长度办理毫米单位的登记。请只答：换算结果为 N 毫米。"
const reuseShadowCachedQuestion = "把1241厘米换成毫米。请只答：换算结果为 N 毫米。"

func reuseTestReplace(t *testing.T, text, old, replacement string) string {
	t.Helper()
	if old == replacement || !strings.Contains(text, old) {
		t.Fatalf("counterexample replacement is a no-op: %q", old)
	}
	return strings.ReplaceAll(text, old, replacement)
}

func reuseShadowAnswer(answer string) []byte {
	value, _ := json.Marshal(map[string]any{"id": "cached", "object": "chat.completion", "model": "demo", "choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": answer}}}})
	return value
}

func reuseShadowFixture(t *testing.T, review http.HandlerFunc) (*Orchestrator, SemanticInput, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embed":
			_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
		case "/rerank":
			var body struct {
				Documents []string `json:"documents"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			results := make([]map[string]any, len(body.Documents))
			for i := range results {
				results[i] = map[string]any{"index": i, "relevance_score": 8}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
		case "/review":
			calls.Add(1)
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if review != nil {
				review(w, r)
			} else {
				_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"equivalent\"}"},"finish_reason":"stop"}]}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(service.Close)
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	opts := SemanticReuseShadowOptions{Enabled: true, Endpoint: service.URL + "/review", Model: "test-review", Timeout: time.Second, MaxResponseBytes: 65536, MaxCandidates: 2, MaxConcurrent: 2, MaxCalls: 1000}
	r, err := newSemanticReuseShadow(opts, 16)
	if err != nil {
		t.Fatal(err)
	}
	o.semantic.reuseShadow = r
	t.Cleanup(r.close)
	in := semanticTestInput("tenant-a", reuseShadowQuestion)
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	contract := legacyguard.SplitOutput(q.Question)
	ast := taskast.Parse(contract.Body)
	if !q.taskContextFree || q.Session != "" || q.Evidence != "" || !contract.Present || !contract.Valid || len(ast.Candidates) != 0 || ast.HardReject {
		t.Fatalf("fixture must remain known-context, valid-output, uncovered grammar: ast=%+v contract=%+v", ast, contract)
	}
	entry := semanticEntryFrom(semanticTestInput("tenant-a", reuseShadowCachedQuestion), o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	entry.ID = "candidate-1"
	entry.Vector = []float64{1, 0, 0}
	entry.DenseScore = 1
	entry.Value = reuseShadowAnswer("换算结果为 12410 毫米。")
	entry.ContentType = "application/json"
	entry.StoredAt = time.Now()
	entry.ExpiresAt = time.Now().Add(time.Hour)
	if q.Slots[string(slotTaskRelation)] != "?" || semanticReuseTaskRelation(q, entry) != semanticReuseUnproved {
		t.Fatalf("fixture must be unproved, q=%v e=%v relation=%v", q.Slots, entry.Slots, semanticReuseTaskRelation(q, entry))
	}
	store := newStage1FakeStore()
	store.put(entry)
	o.semantic.store = store
	o.semantic.index.load([]semanticEntry{entry})
	return o, in, calls
}

func TestSemanticReuseShadowEquivalentCannotReplay(t *testing.T) {
	var triplet semanticReuseData
	o, in, calls := reuseShadowFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var body semanticReuseChatRequest
		if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Messages) != 2 {
			t.Error("bad review envelope")
			return
		}
		_ = json.Unmarshal([]byte(body.Messages[1].Content), &triplet)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"equivalent\"}"},"finish_reason":"stop"}]}`))
	})
	got := o.LookupSemantic(context.Background(), in)
	stats := o.Stats().Semantic
	if got.Hit || got.Entry != nil || got.Reason != "missing_slot" || calls.Load() != 1 || stats.ReuseShadow.Equivalent != 1 || stats.Hits != 0 {
		t.Fatalf("shadow changed answer or did not run: result=%+v stats=%+v calls=%d", got, stats, calls.Load())
	}
	if triplet.CurrentQuestion != reuseShadowQuestion || triplet.CachedQuestion != reuseShadowCachedQuestion || triplet.CachedAnswer != "换算结果为 12410 毫米。" {
		t.Fatalf("full original triplet not preserved: %+v", triplet)
	}
}

func TestSemanticReuseShadowDisabledAndCanceled(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		o, in, calls := reuseShadowFixture(t, nil)
		o.semantic.reuseShadow.close()
		o.semantic.reuseShadow = nil
		got := o.LookupSemantic(context.Background(), in)
		if got.Hit || calls.Load() != 0 || o.Stats().Semantic.ReuseShadow != nil {
			t.Fatal("disabled path created review or changed result")
		}
	})
	t.Run("caller canceled", func(t *testing.T) {
		o, in, calls := reuseShadowFixture(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		got := o.LookupSemantic(ctx, in)
		if got.Hit || calls.Load() != 0 || o.semantic.reuseShadow.snapshot().Canceled != 1 {
			t.Fatal("canceled caller must not send shadow HTTP")
		}
	})
}

func TestSemanticReuseShadowHardGuards(t *testing.T) {
	for _, name := range []string{"tenant", "model", "revision", "knowledge", "parameters", "extra", "prompt", "missing fence", "expired", "history", "evidence", "unknown context", "number conflict", "unit conflict", "negation", "output format"} {
		t.Run(name, func(t *testing.T) {
			o, in, calls := reuseShadowFixture(t, nil)
			store := o.semantic.store.(*stage1FakeStore)
			store.mu.Lock()
			e := store.items["candidate-1"]
			switch name {
			case "tenant":
				e.TenantScope = "other"
			case "model":
				e.ModelScope = "other"
			case "revision":
				e.RevisionScope = "other"
			case "knowledge":
				e.KnowledgeScope = "other"
			case "parameters":
				e.ConstraintScope = "other"
			case "extra":
				e.ExtraScope = "other"
			case "prompt":
				e.PromptScope = "other"
			case "missing fence":
				e.RevisionScope = ""
			case "expired":
				e.ExpiresAt = time.Now().Add(-time.Second)
			case "history":
				e.Session = "prior assistant instruction"
			case "evidence":
				e.Evidence = "retrieved context"
			case "unknown context":
				e.taskContextFree = false
			case "number conflict":
				e.Question = reuseTestReplace(t, reuseShadowCachedQuestion, "1241", "1242")
			case "unit conflict":
				e.Question = reuseTestReplace(t, reuseShadowCachedQuestion, "毫米", "米")
			case "negation":
				e.Question = "不要" + reuseShadowCachedQuestion
			case "output format":
				e.Question = "把1241厘米换成毫米。请只答：结果为 N 毫米。"
			}
			store.items[e.ID] = e
			store.mu.Unlock()
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			o.semantic.observeReuseShadow(context.Background(), q)
			if calls.Load() != 0 {
				t.Fatal("hard guard crossed despite Equivalent server")
			}
		})
	}
}

func TestSemanticReuseShadowCallAndConcurrencyBudgets(t *testing.T) {
	t.Run("call budget", func(t *testing.T) {
		o, in, calls := reuseShadowFixture(t, nil)
		o.semantic.reuseShadow.opts.MaxCalls = 1
		q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
		o.semantic.observeReuseShadow(context.Background(), q)
		o.semantic.observeReuseShadow(context.Background(), q)
		st := o.semantic.reuseShadow.snapshot()
		if calls.Load() != 1 || st.CallsReserved != 1 || st.BudgetSkipped != 1 {
			t.Fatalf("budget not bounded: %+v", st)
		}
	})
	t.Run("no queue", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		o, in, calls := reuseShadowFixture(t, func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		})
		o.semantic.reuseShadow.opts.MaxConcurrent = 1
		q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
		done := make(chan struct{})
		go func() { o.semantic.observeReuseShadow(context.Background(), q); close(done) }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("first task not started")
		}
		started := time.Now()
		o.semantic.observeReuseShadow(context.Background(), q)
		if time.Since(started) > 100*time.Millisecond || calls.Load() != 1 || o.semantic.reuseShadow.snapshot().BusySkipped != 1 {
			t.Fatal("full concurrency queued work")
		}
		close(release)
		<-done
	})
}

func TestSemanticReuseShadowTimeoutAndQuiesce(t *testing.T) {
	for _, quiesce := range []bool{false, true} {
		name := "total timeout"
		if quiesce {
			name = "quiesce"
		}
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			o, in, calls := reuseShadowFixture(t, func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done() })
			r := o.semantic.reuseShadow
			r.opts.Timeout = 80 * time.Millisecond
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			done := make(chan struct{})
			go func() { o.semantic.observeReuseShadow(context.Background(), q); close(done) }()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("review not started")
			}
			if quiesce {
				o.RequestSemanticQuiesce()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("shadow ignored timeout/cancel")
			}
			st := r.snapshot()
			if st.Active != 0 || st.Equivalent != 0 || st.Unknown != 1 || calls.Load() != 1 {
				t.Fatalf("canceled review had unsafe result: %+v", st)
			}
			if quiesce {
				o.semantic.observeReuseShadow(context.Background(), q)
				if calls.Load() != 1 || !r.snapshot().Closed {
					t.Fatal("new task started after quiesce")
				}
			}
		})
	}
}

func TestSemanticReuseShadowCompleteAnswersOnly(t *testing.T) {
	for _, name := range []string{"truncated", "tool", "duplicate", "sse", "unknown"} {
		t.Run(name, func(t *testing.T) {
			o, in, calls := reuseShadowFixture(t, nil)
			store := o.semantic.store.(*stage1FakeStore)
			store.mu.Lock()
			e := store.items["candidate-1"]
			switch name {
			case "truncated":
				e.Value = []byte(reuseTestReplace(t, string(e.Value), `"stop"`, `"length"`))
			case "tool":
				e.Value = []byte(reuseTestReplace(t, string(e.Value), `"content":`, `"tool_calls":[],"content":`))
			case "duplicate":
				e.Value = []byte(reuseTestReplace(t, string(e.Value), `"content":`, `"content":"other","content":`))
			case "sse":
				e.Value = []byte("data: {}\n\ndata: [DONE]\n\n")
			case "unknown":
				e.Value = []byte(`{"answer":"12410"}`)
			}
			store.items[e.ID] = e
			store.mu.Unlock()
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			o.semantic.observeReuseShadow(context.Background(), q)
			if calls.Load() != 0 || o.semantic.reuseShadow.snapshot().UnsupportedAnswer != 1 {
				t.Fatal("partial/unsupported answer sent to reviewer")
			}
		})
	}
}

func TestSemanticReuseShadowRelationStates(t *testing.T) {
	o, in, _ := reuseShadowFixture(t, nil)
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	e := o.semantic.store.(*stage1FakeStore).items["candidate-1"]
	if semanticReuseTaskRelation(q, e) != semanticReuseUnproved {
		t.Fatal("unsupported grammar was treated as proved different")
	}
	if semanticReuseTaskRelation(e, e) != semanticReuseCompatible {
		t.Fatal("full proved task not compatible with itself")
	}
	different := e
	different.Question = reuseTestReplace(t, e.Question, "1241", "1242")
	if semanticReuseTaskRelation(e, different) != semanticReuseIncompatible {
		t.Fatal("different complete task not rejected")
	}
}

func TestSemanticReuseShadowRejectsKnownTargetConflict(t *testing.T) {
	o, in, calls := reuseShadowFixture(t, nil)
	question := reuseTestReplace(t, reuseShadowQuestion, "请只答：", "请给出主要步骤。请只答：")
	q := semanticEntryFrom(semanticTestInput(in.TenantID, question), o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	store := o.semantic.store.(*stage1FakeStore)
	store.mu.Lock()
	e := store.items["candidate-1"]
	e.Question = reuseTestReplace(t, question, "主要步骤", "主要风险")
	store.items[e.ID] = e
	store.mu.Unlock()
	qs, es := semanticReuseOriginalSlots(q), semanticReuseOriginalSlots(e)
	if qs[string(slotTarget)] == "" || es[string(slotTarget)] == "" || qs[string(slotTarget)] == es[string(slotTarget)] {
		t.Fatalf("fixture lacks actual distinct targets: %v / %v", qs, es)
	}
	if semanticReuseTaskRelation(q, e) != semanticReuseIncompatible {
		t.Fatal("known target conflict was classified as unknown")
	}
	o.semantic.observeReuseShadow(context.Background(), q)
	if calls.Load() != 0 || o.semantic.reuseShadow.snapshot().Incompatible != 1 {
		t.Fatal("known target conflict reached judge")
	}
}

func TestSemanticReuseShadowDirectConfiguration(t *testing.T) {
	valid := SemanticReuseShadowOptions{Enabled: true, Endpoint: "http://127.0.0.1:28183/review", Model: "judge", Timeout: time.Second, MaxResponseBytes: 65536, MaxCandidates: 2, MaxConcurrent: 2, MaxCalls: 1000}
	for _, name := range []string{"endpoint", "userinfo", "query", "empty query", "fragment", "empty fragment", "empty port", "port zero", "port range", "apikey", "model", "timeout", "response", "candidates", "concurrency", "calls"} {
		t.Run(name, func(t *testing.T) {
			opts := valid
			switch name {
			case "endpoint":
				opts.Endpoint = ""
			case "userinfo":
				opts.Endpoint = "http://secret@127.0.0.1/review"
			case "query":
				opts.Endpoint += "?secret=value"
			case "empty query":
				opts.Endpoint += "?"
			case "fragment":
				opts.Endpoint += "#secret"
			case "empty fragment":
				opts.Endpoint += "#"
			case "empty port":
				opts.Endpoint = "http://127.0.0.1:/review"
			case "port zero":
				opts.Endpoint = "http://127.0.0.1:0/review"
			case "port range":
				opts.Endpoint = "http://127.0.0.1:65536/review"
			case "apikey":
				opts.APIKey = "secret\r\nheader"
			case "model":
				opts.Model = " "
			case "timeout":
				opts.Timeout = 0
			case "response":
				opts.MaxResponseBytes = 2 << 20
			case "candidates":
				opts.MaxCandidates = 3
			case "concurrency":
				opts.MaxConcurrent = 65
			case "calls":
				opts.MaxCalls = 1000001
			}
			if r, err := newSemanticReuseShadow(opts, 16); err == nil || r != nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("invalid direct configuration accepted or leaked: %v", err)
			}
		})
	}
	if r, err := newSemanticReuseShadow(SemanticReuseShadowOptions{}, 16); r != nil || err != nil {
		t.Fatal("zero options must remain disabled")
	}
}

func TestSemanticReuseShadowCandidateBound(t *testing.T) {
	o, in, calls := reuseShadowFixture(t, nil)
	store := o.semantic.store.(*stage1FakeStore)
	store.mu.Lock()
	base := store.items["candidate-1"]
	e := base
	e.ID = "candidate-2"
	store.items[e.ID] = e
	e = base
	e.ID = "candidate-3"
	store.items[e.ID] = e
	store.mu.Unlock()
	q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	o.semantic.observeReuseShadow(context.Background(), q)
	if calls.Load() != 2 || o.semantic.reuseShadow.snapshot().CallsReserved != 2 {
		t.Fatal("candidate cap not enforced")
	}
}

func TestSemanticReuseShadowRequiresL3(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "unexpected network", http.StatusInternalServerError)
	}))
	defer server.Close()
	semantic := SemanticOptions{Enabled: false, ReuseShadow: SemanticReuseShadowOptions{Enabled: true, Endpoint: server.URL + "/secret", Model: "judge", Timeout: time.Second, MaxResponseBytes: 65536, MaxCandidates: 2, MaxConcurrent: 2, MaxCalls: 1000}}
	const message = "semantic reuse shadow requires enabled L3"
	t.Run("cache New", func(t *testing.T) {
		opts := DefaultOptions()
		opts.Semantic = &semantic
		if cache, err := New(opts); cache != nil || err == nil || err.Error() != message {
			t.Fatalf("contradictory config accepted or leaked: cache=%v err=%v", cache, err)
		}
	})
	t.Run("semantic constructor", func(t *testing.T) {
		if cache, err := newSemanticCache(semantic); cache != nil || err == nil || err.Error() != message {
			t.Fatalf("contradictory config accepted or leaked: cache=%v err=%v", cache, err)
		}
	})
	if calls.Load() != 0 {
		t.Fatal("disabled L3 made network requests")
	}
}
