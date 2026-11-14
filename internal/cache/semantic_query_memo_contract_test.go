package cache

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

// The real HTTP embedding/rerank/Qdrant clients are used. This is an engineering
// fixture, not a performance or real-model correctness workload.
func queryMemoHTTPFixture(t *testing.T, enabled, seeded bool, tweak ...func(*SemanticOptions)) (*Orchestrator, SemanticInput) {
	t.Helper()
	svc := semanticTestService(t)
	t.Cleanup(svc.Close)
	o := newStage1TestCache(t, &stage1CountingService{Server: svc}, nil, func(opts *SemanticOptions) {
		off := false
		opts.Stage1.Enabled = &off
		opts.QueryMemo = SemanticQueryMemoOptions{Enabled: enabled, Capacity: 16, MaxBytes: 4096, HitTTL: time.Minute, MissTTL: time.Minute}
		opts.Eviction.Owner, opts.Eviction.ExclusiveCollection = "memo-test", true
		for _, fn := range tweak {
			fn(opts)
		}
	})
	s := o.semantic
	s.store = newQdrantSemanticStore(s.opts.VectorStore, s.opts.QueryBudget)
	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	if seeded {
		putQueryMemoHTTPEntry(t, o, in, []byte("answer-100"))
	}
	return o, in
}

func putQueryMemoHTTPEntry(t *testing.T, o *Orchestrator, in SemanticInput, value []byte) {
	t.Helper()
	s := o.semantic
	e := semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens)
	e.ID, e.Vector, e.Value, e.ContentType = semanticID(e), []float64{1, 0, 0}, value, "application/json"
	e.StoredAt, e.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
	if err := s.store.Put(s.rpcContext(context.Background(), true), e); err != nil {
		t.Fatal(err)
	}
}

func TestSemanticQueryMemoPreservesAnswerGuard(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprint(valid), func(t *testing.T) {
			o, in := queryMemoHTTPFixture(t, true, false, func(opts *SemanticOptions) {
				opts.AnswerGuard = SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
			})
			value := reuseShadowAnswer("100元")
			if !valid {
				value = []byte("incomplete response")
			}
			putQueryMemoHTTPEntry(t, o, in, value)
			for i := 0; i < 3; i++ {
				r := o.LookupSemantic(context.Background(), in)
				if r.Hit != valid || (valid && string(r.Entry.Value) != string(value)) {
					t.Fatalf("guard valid=%t: %+v", valid, r)
				}
			}
			if n := o.Stats().Semantic.Lifecycle.MemoPositiveHits; (valid && n != 2) || (!valid && n != 0) {
				t.Fatalf("positive memo guard count=%d", n)
			}
		})
	}
}

func TestSemanticQueryMemoPublicPathRPC(t *testing.T) {
	for _, seeded := range []bool{false, true} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("hit_%t_memo_%t", seeded, enabled), func(t *testing.T) {
				o, in := queryMemoHTTPFixture(t, enabled, seeded)
				for i := 0; i < 4; i++ {
					r := o.LookupSemantic(context.Background(), in)
					if r.Hit != seeded || r.Failed || r.TimedOut || (seeded && string(r.Entry.Value) != "answer-100") {
						t.Fatalf("lookup %d: %+v", i, r)
					}
				}
				stats := o.Stats().Semantic
				t.Logf("actual HTTP client calls: %+v", stats.RPC)
				wantSearch := int64(4)
				if enabled {
					wantSearch = 1
					m := stats.Lifecycle
					if m.MemoHits != 3 || m.MemoMisses != 1 || m.MemoEntries != 1 || m.MemoHits != m.MemoPositiveHits+m.MemoNegativeHits {
						t.Fatalf("memo denominator mismatch: %+v", m)
					}
					if seeded && (m.MemoPositiveHits != 3 || m.MemoValueBytes != int64(len("answer-100"))) {
						t.Fatalf("positive accounting: %+v", m)
					}
					if !seeded && (m.MemoNegativeHits != 3 || m.MemoValueBytes != 0) {
						t.Fatalf("negative accounting: %+v", m)
					}
				}
				if stats.RPC.Lookup.VectorSearch != wantSearch || stats.RPC.Background.VectorSearch != 0 || stats.RPC.Background.VectorPut != boolInt64(seeded) {
					t.Fatalf("actual HTTP lanes: %+v", stats.RPC)
				}
			})
		}
	}
}

func boolInt64(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

func TestSemanticQueryMemoPublicFencesAndBypass(t *testing.T) {
	o, in := queryMemoHTTPFixture(t, true, true)
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatalf("seed: %+v", r)
	}
	before := o.Stats().Semantic.RPC.Lookup.VectorSearch
	for _, mode := range []string{"trace", "observer"} {
		q := in
		if mode == "trace" {
			q.Diagnostic = &SemanticTrace{}
		} else {
			q.Observer = &SemanticObserver{}
		}
		if r := o.LookupSemantic(context.Background(), q); !r.Hit {
			t.Fatalf("%s: %+v", mode, r)
		}
	}
	if after := o.Stats().Semantic; after.Lifecycle.MemoHits != 0 || after.RPC.Lookup.VectorSearch != before+2 {
		t.Fatalf("diagnostics reused memo: %+v", after)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if r := o.LookupSemantic(ctx, in); r.Hit {
		t.Fatal("canceled request reused")
	}
	o.ActivateModelVersion(in.Model, "r2")
	if r := o.LookupSemantic(context.Background(), in); r.Hit || r.Stage1 != "version_fence" {
		t.Fatalf("retired revision: %+v", r)
	}
	q := in
	q.ModelRevision = "r2"
	if r := o.LookupSemantic(context.Background(), q); r.Hit {
		t.Fatal("new revision reused old answer")
	}
	o.ActivateModelVersion(in.Model, "r1")
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatal("rollback to current revision lost valid answer")
	}
	beforeRPC := o.Stats().Semantic.RPC
	o.Reset()
	if r := o.LookupSemantic(context.Background(), in); r.Hit {
		t.Fatal("Reset resurrected memo answer")
	}
	if after := o.Stats().Semantic; after.Lifecycle.MemoPositiveHits != 1 || after.RPC.Lookup.VectorSearch <= beforeRPC.Lookup.VectorSearch {
		t.Fatalf("Reset changed cumulative memo/RPC contract: %+v", after)
	}
}

func TestSemanticQueryMemoPublicationRevealsMiss(t *testing.T) {
	o, in := queryMemoHTTPFixture(t, true, false)
	if r := o.LookupSemantic(context.Background(), in); r.Hit {
		t.Fatal("empty store hit")
	}
	s := o.semantic
	s.profile(s.rpcContext(context.Background(), true), semanticTask{in: in, value: []byte("published-answer"), contentType: "application/json"})
	if r := o.LookupSemantic(context.Background(), in); !r.Hit || string(r.Entry.Value) != "published-answer" {
		t.Fatalf("publication retained negative memo: %+v", r)
	}
	if n := o.Stats().Semantic.Lifecycle.MemoInvalidations; n < 2 {
		t.Fatalf("publication invalidations=%d", n)
	}
}

func TestSemanticQueryMemoCompleteFingerprint(t *testing.T) {
	in := stage1TestInput("tenant-a", "original question")
	key, ok := semanticWritebackFingerprint(in)
	if !ok {
		t.Fatal("invalid fixture")
	}
	changes := map[string]func(*SemanticInput){
		"tenant":   func(q *SemanticInput) { q.TenantID = "other" },
		"model":    func(q *SemanticInput) { q.Model = "other" },
		"revision": func(q *SemanticInput) { q.ModelRevision = "r2" },
		"history_role_question": func(q *SemanticInput) {
			q.NormalizedMessages = []byte(`[{"role":"assistant","content":"original question"}]`)
		},
		"extra": func(q *SemanticInput) { q.Extra = map[string]string{"context_window": "256"} },
	}
	// Every current GenerationParams field must affect the memo identity.
	params := reflect.TypeOf(in.Parameters)
	for i := 0; i < params.NumField(); i++ {
		field := i
		changes[params.Field(i).Name] = func(q *SemanticInput) {
			v := reflect.ValueOf(&q.Parameters).Elem().Field(field)
			if v.Kind() == reflect.Pointer {
				v.Set(reflect.New(v.Type().Elem()))
			} else {
				v.Set(reflect.MakeSlice(v.Type(), 1, 1))
			}
		}
	}
	for name, mutate := range changes {
		t.Run(name, func(t *testing.T) {
			q := in
			mutate(&q)
			got, valid := semanticWritebackFingerprint(q)
			if !valid || got == key {
				t.Fatal("dimension omitted from memo key")
			}
		})
	}
	a, b := in, in
	a.Extra, b.Extra = map[string]string{"b": "2", "a": "1"}, map[string]string{"a": "1", "b": "2"}
	ka, _ := semanticWritebackFingerprint(a)
	kb, _ := semanticWritebackFingerprint(b)
	if ka != kb {
		t.Fatal("map insertion order changed identity")
	}
}

func TestSemanticQueryMemoConcurrentClearAndBounds(t *testing.T) {
	var m semanticQueryMemo
	opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 8, MaxBytes: 64, HitTTL: time.Second, MissTTL: time.Second}
	ctx := context.Background()
	now := time.Now()
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for n := 0; n < 100; n++ {
				if g == 0 {
					m.clear()
					continue
				}
				key := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", g, n%16)))
				r := SemanticLookupResult{Hit: true, Layer: "L3", Entry: &Entry{Value: []byte("12345678"), ExpiresAt: now.Add(time.Second)}}
				m.put(ctx, key, m.epoch(), now, r, opts)
				m.get(ctx, key, now)
				m.mu.Lock()
				bounded := len(m.entries) <= opts.Capacity && m.bytes <= opts.MaxBytes
				m.mu.Unlock()
				if !bounded {
					t.Error("concurrent capacity exceeded")
					return
				}
			}
		}(g)
	}
	wg.Wait()
	m.clear()
	if m.bytes != 0 || len(m.entries) != 0 || m.order.Len() != 0 {
		t.Fatal("clear retained entries")
	}
}

func TestSemanticQueryMemoExactTTLBoundaryAndDeliveryClone(t *testing.T) {
	var m semanticQueryMemo
	opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 2, MaxBytes: 1024, HitTTL: time.Second, MissTTL: time.Second}
	now := time.Now()
	key := sha256.Sum256([]byte("key"))
	ctx := context.Background()
	r := SemanticLookupResult{Hit: true, Layer: "L3", Entry: &Entry{Value: []byte("a"), ExpiresAt: now.Add(time.Millisecond), semanticDelivery: &semanticDelivery{}}}
	m.put(ctx, key, m.epoch(), now, r, opts)
	if got, ok := m.get(ctx, key, now); !ok || got.Entry.semanticDelivery != nil {
		t.Fatal("delivery receipt shared")
	}
	if _, ok := m.get(ctx, key, now.Add(time.Millisecond)); ok {
		t.Fatal("source TTL boundary reused")
	}
	m.put(ctx, key, m.epoch(), now, SemanticLookupResult{Reason: "no_candidates"}, opts)
	if _, ok := m.get(ctx, key, now.Add(time.Second)); ok {
		t.Fatal("miss TTL boundary reused")
	}
}

func TestSemanticQueryMemoFinalFenceAndMutation(t *testing.T) {
	o, in := queryMemoHTTPFixture(t, true, true)
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatalf("seed: %+v", r)
	}
	s := o.semantic
	in.reuseFinalFence = func() bool { return false }
	if r := s.lookupWithLifecycle(context.Background(), in); r.Hit || r.Reason != "lifecycle_final_fence" {
		t.Fatalf("memo skipped final fence: %+v", r)
	}
	in.reuseFinalFence = nil
	before := s.lifecycle.snapshot(s.queryMemo)
	s.lifecycle.gate.Lock()
	r := s.lookupWithLifecycle(context.Background(), in)
	s.lifecycle.unlockGate()
	if r.Hit || r.Reason != "lifecycle_mutation" || s.lifecycle.snapshot(s.queryMemo).MemoHits != before.MemoHits {
		t.Fatal("memo crossed active mutation")
	}
}

func TestSemanticQueryMemoDeleteInvalidatesAllDecisions(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprint(failed), func(t *testing.T) {
			s, store := lifecycleTestCache(t)
			if failed {
				store.deleteErr = errors.New("ambiguous commit")
			}
			now := time.Now()
			ctx := context.Background()
			opts := SemanticQueryMemoOptions{Enabled: true, Capacity: 2, MaxBytes: 1024, HitTTL: time.Second, MissTTL: time.Second}
			positive, negative := sha256.Sum256([]byte("positive")), sha256.Sum256([]byte("negative"))
			generation := s.queryMemo.epoch()
			s.queryMemo.put(ctx, positive, generation, now, SemanticLookupResult{Hit: true, Layer: "L3", Entry: &Entry{Value: []byte("answer"), ExpiresAt: now.Add(time.Hour)}}, opts)
			s.queryMemo.put(ctx, negative, generation, now, SemanticLookupResult{Reason: "no_candidates"}, opts)
			s.maintainLifecycle(ctx)
			for _, key := range [][sha256.Size]byte{positive, negative} {
				if _, ok := s.queryMemo.get(ctx, key, now); ok {
					t.Fatal("delete retained old decision")
				}
			}
			s.queryMemo.put(ctx, negative, generation, now, SemanticLookupResult{Reason: "no_candidates"}, opts)
			if _, ok := s.queryMemo.get(ctx, negative, now); ok {
				t.Fatal("old in-flight decision republished after delete")
			}
		})
	}
}

func TestSemanticQueryMemoTenantIsolationAndPublication(t *testing.T) {
	o, a := queryMemoHTTPFixture(t, true, true)
	b := a
	b.TenantID = "tenant-b"
	if r := o.LookupSemantic(context.Background(), a); !r.Hit {
		t.Fatalf("tenant A seed: %+v", r)
	}
	for i := 0; i < 2; i++ {
		if r := o.LookupSemantic(context.Background(), b); r.Hit {
			t.Fatal("tenant B reused tenant A's positive decision")
		}
	}
	o.semantic.profile(o.semantic.rpcContext(context.Background(), true), semanticTask{in: b, value: []byte("tenant-b-answer"), contentType: "application/json"})
	for i := 0; i < 4; i++ {
		for _, pair := range []struct {
			in     SemanticInput
			answer string
		}{{a, "answer-100"}, {b, "tenant-b-answer"}} {
			r := o.LookupSemantic(context.Background(), pair.in)
			if !r.Hit || string(r.Entry.Value) != pair.answer {
				t.Fatalf("tenant publication/negative invalidation: %+v", r)
			}
		}
	}
}

func TestSemanticQueryMemoReusedInputAndResetPools(t *testing.T) {
	o, original := queryMemoHTTPFixture(t, true, true)
	in := SemanticInputFromKeyInput(KeyInput{TenantID: original.TenantID, Model: original.Model, ModelRevision: original.ModelRevision, NormalizedMessages: original.NormalizedMessages})
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatalf("seed: %+v", r)
	}
	// Model a request object returned by a pool: both the prepared parse pointer
	// and the backing message buffer survive while the request identity changes.
	in.TenantID = "tenant-b"
	if r := o.LookupSemantic(context.Background(), in); r.Hit {
		t.Fatal("reused input crossed tenant fence")
	}
	in.TenantID = original.TenantID
	changed := stage1TestInput("tenant-a", "退款金额上限是 200 元吗？")
	if len(changed.NormalizedMessages) != len(in.NormalizedMessages) {
		t.Fatal("fixture cannot reuse backing buffer")
	}
	copy(in.NormalizedMessages, changed.NormalizedMessages)
	if r := o.LookupSemantic(context.Background(), in); r.Hit {
		t.Fatal("pooled input reused an old memo/prepared parse for a different amount")
	}
	copy(in.NormalizedMessages, original.NormalizedMessages)
	if r := o.LookupSemantic(context.Background(), in); !r.Hit || string(r.Entry.Value) != "answer-100" {
		t.Fatal("valid input restoration lost its answer")
	}
	before := o.Stats().Semantic.RPC
	o.Reset()
	if m := o.semantic.lifecycle.snapshot(o.semantic.queryMemo); m.MemoEntries != 0 || m.MemoValueBytes != 0 {
		t.Fatalf("Reset retained resident decisions: %+v", m)
	}
	if r := o.LookupSemantic(context.Background(), in); r.Hit {
		t.Fatal("Reset/reused input resurrected answer")
	}
	if o.Stats().Semantic.RPC.Lookup.VectorSearch <= before.Lookup.VectorSearch {
		t.Fatal("Reset used stale completed retrieval")
	}
	if len(o.semantic.sem) != 0 {
		t.Fatal("query/reset retained an admission slot")
	}
}

func TestSemanticQueryMemoExpiredDecisionRechecksHTTP(t *testing.T) {
	o, in := queryMemoHTTPFixture(t, true, true)
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatalf("seed: %+v", r)
	}
	key, ok := semanticWritebackFingerprint(in)
	if !ok {
		t.Fatal("invalid fingerprint")
	}
	m := o.semantic.queryMemo
	m.mu.Lock()
	element := m.entries[key]
	entry := element.Value.(semanticQueryMemoEntry)
	entry.expires = time.Now().Add(-time.Second)
	element.Value = entry
	m.mu.Unlock()
	before := o.Stats().Semantic.RPC.Lookup.VectorSearch
	if r := o.LookupSemantic(context.Background(), in); !r.Hit {
		t.Fatalf("expired memo failed real recheck: %+v", r)
	}
	if got := o.Stats().Semantic.RPC.Lookup.VectorSearch; got != before+1 {
		t.Fatalf("expired decision skipped HTTP retrieval: %d -> %d", before, got)
	}
}
