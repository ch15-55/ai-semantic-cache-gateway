package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSemanticRuntimeCertainRejectionSkipsModel(t *testing.T) {
	for _, mode := range []string{"enforce", "shadow"} {
		for _, reason := range []string{"low_score", "target_mismatch"} {
			t.Run(mode+"/"+reason, func(t *testing.T) {
				service := newStage1CountingService(t)
				defer service.Close()
				store := newStage1FakeStore()
				o := newStage1TestCache(t, service, store, func(opts *SemanticOptions) {
					disabled := false
					opts.Stage1.Enabled = &disabled
					opts.Mode = mode
					opts.Tuning.MaxConcurrentQueries = 1
				})
				question := "半开阶段不会把流量全放过吧？"
				entry := stage1Seed(t, o, "流式响应不会被完整缓存下来，对吗？", "wrong answer")
				if reason == "low_score" {
					entry.Vector = []float64{-1, 0, 0}
					store.put(entry)
				}
				result := o.semantic.lookup(context.Background(), stage1TestInput("tenant-a", question))
				if result.Hit || result.Failed || result.Reason != reason || result.Score != 0 || result.Margin != 0 {
					t.Fatalf("certain miss was not returned honestly: %+v", result)
				}
				if embed, rerank := service.calls(); embed != 1 || rerank != 0 {
					t.Fatalf("unnecessary model work: embedding=%d rerank=%d", embed, rerank)
				}
				search, _, _ := store.counts()
				if search != 1 || o.semantic.wouldHits.Load() != 0 || len(o.semantic.sem) != 0 {
					t.Fatal("miss skipped actual retrieval, promoted shadow hit, or leaked capacity")
				}
			})
		}
	}
}

func TestSemanticRuntimeLowScoreCompetitorStillDeterminesMargin(t *testing.T) {
	documents := make(chan int, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/embed" {
			_, _ = io.WriteString(w, `{"data":[{"embedding":[1,0,0]}]}`)
			return
		}
		var body struct {
			Documents []string `json:"documents"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		documents <- len(body.Documents)
		_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":2.3},{"index":1,"relevance_score":8}]}`)
	}))
	defer server.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, &stage1CountingService{Server: server}, store, func(opts *SemanticOptions) {
		disabled := false
		opts.Stage1.Enabled = &disabled
		opts.Tuning.MaxConcurrentQueries = 1
	})
	const question = "解释语义缓存"
	entry := stage1Seed(t, o, question, "first answer")
	entry.ID = "competitor"
	entry.Value = []byte("different answer")
	entry.Vector = []float64{.89, .4559605246, 0}
	store.put(entry)
	result := o.semantic.lookup(context.Background(), stage1TestInput("tenant-a", question))
	if result.Hit || result.Failed || result.Reason != "low_margin" {
		t.Fatalf("competitor was pruned and changed the decision: %+v", result)
	}
	if <-documents != 2 {
		t.Fatal("full competing batch was not scored")
	}
}

func TestSemanticRuntimeCertainRejectionIsConservative(t *testing.T) {
	q := semanticEntry{Question: "半开阶段不会把流量全放过吧？"}
	good := semanticCandidate{entry: q, semantic: .9}
	bad := semanticCandidate{entry: semanticEntry{Question: "流式响应不会被完整缓存下来，对吗？"}, semantic: 1}
	for _, candidates := range [][]semanticCandidate{nil, {good}, {good, bad}, {{entry: q, semantic: .89}, bad, good}} {
		if reason := semanticCertainRejection(q, candidates, .9); reason != 0 {
			t.Fatalf("incomplete proof rejected candidates: %d", reason)
		}
	}
}

func TestSemanticRuntimeMixedCertainRejectionSkipsModel(t *testing.T) {
	for _, mode := range []string{"enforce", "shadow"} {
		for _, shortlist := range []bool{false, true} {
			for _, observed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/shortlist=%t/observed=%t", mode, shortlist, observed), func(t *testing.T) {
					service := newStage1CountingService(t)
					defer service.Close()
					store := newStage1FakeStore()
					o := newStage1TestCache(t, service, store, func(opts *SemanticOptions) {
						disabled := false
						opts.Stage1.Enabled = &disabled
						opts.Mode = mode
						opts.Tuning.MaxConcurrentQueries = 1
						if shortlist {
							opts.RerankCandidates = 1
						}
					})
					const question = "半开阶段不会把流量全放过吧？"
					stage1Seed(t, o, "流式响应不会被完整缓存下来，对吗？", "wrong target")
					compatible := stage1Seed(t, o, question, "compatible answer")
					if shortlist {
						compatible.Vector = []float64{.95, .3122498999, 0}
					} else {
						compatible.Vector = []float64{.85, .5267826876, 0}
					}
					store.put(compatible)
					input := stage1TestInput("tenant-a", question)
					if observed {
						input.Observer = &SemanticObserver{}
					}
					result := o.semantic.lookup(context.Background(), input)
					if result.Hit || result.Failed || result.Reason != "target_mismatch" || result.Score != 0 || result.Margin != 0 {
						t.Fatalf("certain mixed miss was not returned honestly: %+v", result)
					}
					if observed {
						wantMode := "mixed_veto"
						if shortlist {
							wantMode = "shortlist_veto"
						}
						if result.Observation == nil || result.Observation.Rerank.Mode != wantMode {
							t.Fatalf("missing early-veto provenance: %+v", result.Observation)
						}
						rank := result.Observation.Rerank
						if rank.Caller.Observed || rank.Work.Observed || rank.GateWait.Observed || rank.SharedWait.Observed || rank.RPCObserved {
							t.Fatalf("unexecuted rerank acquired invented facts: %+v", rank)
						}
					} else if result.Observation != nil {
						t.Fatal("disabled observer unexpectedly returned a snapshot")
					}
					if embed, rerank := service.calls(); embed != 1 || rerank != 0 {
						t.Fatalf("unnecessary model work: embedding=%d rerank=%d", embed, rerank)
					}
					search, _, _ := store.counts()
					if search != 1 || o.semantic.wouldHits.Load() != 0 || len(o.semantic.sem) != 0 {
						t.Fatal("miss skipped actual retrieval, promoted shadow hit, or leaked capacity")
					}
				})
			}
		}
	}
}

func TestSemanticRuntimeRejectedPredictionStillUsesUpdatedStore(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, service, store)
	const question = "L1缓存的有效时间是多少？"
	actual := stage1Seed(t, o, question, "current verified answer")
	old := cloneSemanticEntry(actual)
	old.Evidence = "只支持少量答案"
	q := semanticEntryFrom(stage1TestInput("tenant-a", question), o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	if !semanticTargetMismatch(q, old) {
		t.Fatal("fixture does not reject predicted claim scope")
	}
	o.semantic.index.load([]semanticEntry{old})
	result := o.semantic.lookup(context.Background(), stage1TestInput("tenant-a", question))
	if !result.Hit || string(result.Entry.Value) != "current verified answer" || o.semantic.stage.speculationStarted.Load() != 0 {
		t.Fatalf("stale prediction decided the lookup: %+v", result)
	}
	if _, reranks := service.calls(); reranks != 1 {
		t.Fatal("updated actual document did not receive independent scoring")
	}
}

func TestSemanticRuntimeCanceledProfileDoesNotReuseVector(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	s.rememberEmbedding(semanticEntry{Question: "query"}, []float64{1, 0, 0})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	vector, err := s.embedQuestion(ctx, semanticEntry{Question: "query"})
	if !errors.Is(err, context.Canceled) || vector != nil {
		t.Fatal("canceled profiling reused a vector and continued work")
	}
}

type cancelProfilePutStore struct {
	*stage1FakeStore
	started, canceled, finish chan struct{}
}

func (s *cancelProfilePutStore) Put(ctx context.Context, entry semanticEntry) error {
	close(s.started)
	select {
	case <-ctx.Done():
		close(s.canceled)
		return ctx.Err()
	case <-s.finish:
		return context.Canceled
	}
}

func TestSemanticRuntimeShutdownCancelsProfileWrite(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	store := &cancelProfilePutStore{stage1FakeStore: newStage1FakeStore(), started: make(chan struct{}), canceled: make(chan struct{}), finish: make(chan struct{})}
	defer close(store.finish)
	s := newStage1TestCache(t, service, store, func(opts *SemanticOptions) { opts.QueryBudget = time.Hour }).semantic
	s.enqueue(stage1TestInput("tenant-a", "解释语义缓存"), []byte("verified answer"), "application/json")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); s.run(ctx) }()
	select {
	case <-store.started:
	case <-time.After(time.Second):
		t.Fatal("profile write did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("shutdown waited for write timeout")
	}
	select {
	case <-store.canceled:
	case <-time.After(time.Second):
		t.Error("shutdown left vector write running")
	}
	if s.stores.Load() != 0 || len(s.sem) != 0 {
		t.Error("canceled write published an entry or leaked admission")
	}
}

func TestSemanticRuntimeProfileProgressDuringContinuousQueries(t *testing.T) {
	s, service, store := profilePriorityTestCache(t)
	s.opts.Tuning.MaxConcurrentQueries = 3
	s.sem = make(chan struct{}, s.opts.Tuning.MaxConcurrentQueries)
	first, ok := s.admitStage2(context.Background())
	if !ok {
		t.Fatal("query admission failed")
	}
	defer first()
	second, ok := s.admitStage2(context.Background())
	if !ok {
		t.Fatal("query admission failed")
	}
	defer func() {
		if second != nil {
			second()
		}
	}()
	s.enqueue(stage1TestInput("tenant-a", "解释语义缓存"), []byte("verified answer"), "application/json")
	_, _ = startProfilePriorityTestWorker(t, s)
	time.Sleep(3 * s.opts.QueryBudget)
	if embed, _ := service.calls(); embed != 0 {
		t.Fatal("profile consumed the last foreground dependency slot")
	}
	second()
	second = nil
	// The first query remains active: a whole quiet window never exists.
	waitSemanticFlightTest(t, func() bool { return s.stores.Load() == 1 && len(s.sem) == 1 })
	if len(s.sem) != 1 {
		t.Fatal("profile leaked or released a query admission slot")
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.items) != 1 {
		t.Fatal("bounded progress lost the queued answer")
	}
}

func TestSemanticRuntimeBusyLearningPacesWithIndexFreshness(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	enabled := true
	s.opts.Stage1.Enabled = &enabled
	s.opts.Stage1.IndexRefresh = 4 * s.opts.QueryBudget
	s.sem = make(chan struct{}, 3)
	query, ok := s.admitStage2(context.Background())
	if !ok {
		t.Fatal("query admission failed")
	}
	defer query()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	go func() {
		release, ok := s.acquireProfileWork(ctx)
		if ok {
			release()
			close(ready)
		}
	}()
	select {
	case <-ready:
		t.Fatal("continuous traffic triggered learning before index freshness window")
	case <-time.After(2 * s.opts.QueryBudget):
	}
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("learning starved despite spare capacity")
	}
	if len(s.sem) != 1 {
		t.Fatal("profile admission leaked capacity")
	}
}

func TestSemanticRuntimeSingleSlotSkipsSpeculation(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	o := newStage1TestCache(t, service, newStage1FakeStore(), func(opts *SemanticOptions) { opts.Tuning.MaxConcurrentQueries = 1 })
	stage1Seed(t, o, "L1缓存的有效时间是多少？", "verified answer")
	result := o.semantic.lookup(context.Background(), stage1TestInput("tenant-a", "L1缓存的有效时间是多少？"))
	if !result.Hit || o.semantic.stage.speculationStarted.Load() != 0 || len(o.semantic.sem) != 0 {
		t.Fatalf("single-slot lookup did not complete serially: %+v", result)
	}
	if _, reranks := service.calls(); reranks != 1 {
		t.Fatal("serial lookup did not rerank exactly once")
	}
}

func TestSemanticRuntimeBusySpeculationFallsBack(t *testing.T) {
	entry := speculativeTestEntry()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan semanticSpeculativeScore, 1)
	result <- semanticSpeculativeScore{err: errSemanticDependencyBusy}
	s := &semanticRerankSpeculation{entry: entry, stop: cancel, result: result}
	matched, err := s.apply(ctx, []semanticCandidate{{entry: entry}})
	if matched || err != nil {
		t.Fatalf("optional admission failure rejected actual lookup: %v/%v", matched, err)
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("fallback left speculation running")
	}
}

func TestSemanticRuntimeShutdownCancelsActiveProfile(t *testing.T) {
	started, canceled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path != "/embed" {
			http.NotFound(w, r)
			return
		}
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-finish:
		}
	}))
	defer server.Close()
	defer close(finish)
	s := newStage1TestCache(t, &stage1CountingService{Server: server}, newStage1FakeStore(), func(opts *SemanticOptions) { opts.Embedding.Timeout = time.Hour }).semantic
	s.enqueue(stage1TestInput("tenant-a", "解释语义缓存"), []byte("verified answer"), "application/json")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); s.run(ctx) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("profile did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("shutdown waited for model timeout")
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Error("shutdown left model request running")
	}
	if s.stores.Load() != 0 || len(s.sem) != 0 {
		t.Error("shutdown wrote a profile or leaked admission")
	}
}
