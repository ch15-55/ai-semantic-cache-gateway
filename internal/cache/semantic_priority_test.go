package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticProbeWarmsActualRerankBatch(t *testing.T) {
	calls := make(chan []string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embed":
			_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
		case "/rerank":
			var request struct {
				Query     string
				Documents []string
			}
			if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&request) != nil || request.Query == "" {
				http.Error(w, "invalid warmup", http.StatusBadRequest)
				return
			}
			calls <- request.Documents
			_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":8},{"index":1,"relevance_score":4},{"index":2,"relevance_score":3}]}`))
		}
	}))
	defer server.Close()
	s := &semanticCache{store: newSemanticMemoryStore(1), opts: SemanticOptions{
		StartupProbe:     time.Second,
		RerankCandidates: 3,
		Embedding:        SemanticServiceOptions{Endpoint: server.URL + "/embed"},
		Reranker:         SemanticServiceOptions{Endpoint: server.URL + "/rerank", MaxConcurrentDocuments: 8},
	}}
	if err := s.probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	documents := <-calls
	if len(documents) != 3 || documents[0] == documents[1] || documents[1] == documents[2] {
		t.Fatalf("unexpected warmup documents: %v", documents)
	}
}

func TestSemanticRerankDedupRetainsCompetitionAndMargin(t *testing.T) {
	q := semanticEntry{}
	candidates := []semanticCandidate{
		{entry: semanticEntry{ID: "a", Value: []byte("answer A")}, denseScore: .98, semantic: .98, rerank: .98},
		{entry: semanticEntry{ID: "b1", Value: []byte("answer B")}, denseScore: .94, semantic: .94, rerank: .99},
		{entry: semanticEntry{ID: "b2", Value: []byte("answer B")}, denseScore: .95, semantic: .95, rerank: .84},
	}
	representatives, omitted := deduplicateSemanticRerank(q, candidates, func(semanticEntry) bool { return false })
	if len(representatives) != 2 || representatives[0].entry.ID != "a" ||
		representatives[1].entry.ID != "b2" || len(omitted) != 1 || omitted[0].entry.ID != "b1" {
		t.Fatalf("dense representative or different-answer competitor was lost: %+v", representatives)
	}

	score := SemanticScoreOptions{Threshold: .92, Margin: .08, minDense: .85}
	finalizeCandidates(representatives)
	if semanticDecisionReason(representatives[0], semanticMargin(representatives, q), score, false) != "accepted" {
		t.Fatal("fixture must demonstrate an unsafe margin if the omitted score is ignored")
	}
	if !semanticRerankNeedsOriginal(q, representatives, omitted, score) {
		t.Fatal("potentially competitive omitted document must force the original shortlist")
	}
	finalizeCandidates(candidates)
	if got := semanticDecisionReason(candidates[0], semanticMargin(candidates, q), score, false); got != "low_margin" {
		t.Fatalf("original margin safety gate returned %q", got)
	}

	omitted[0].semantic = .84
	if semanticRerankNeedsOriginal(q, representatives, omitted, score) {
		t.Fatal("a proven harmless omitted document should not require a second RPC")
	}
	representatives, _ = deduplicateSemanticRerank(q, candidates, func(e semanticEntry) bool { return e.ID == "b1" })
	if len(representatives) != 3 {
		t.Fatal("a candidate with a different target verdict must be preserved")
	}
}

func TestSemanticEquivalenceSameAnswerVeto(t *testing.T) {
	const nearest = "What are the public opening hours of the gallery?"
	const weaker = "When can the public visit the gallery?"
	const rival = "When do the gallery doors open?"
	choice := func(answer string) []byte {
		return semanticIdentityTestResponse(fmt.Sprintf(`[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}]`, answer))
	}
	for _, tt := range []struct {
		name          string
		nearestCosine float64
		deduplicate   bool
		distinct      bool
		batches       [][]string
	}{
		{"representative", .927, true, false, [][]string{{nearest}}},
		{"shortlist_counts_unique_answers", .927, true, true, [][]string{{nearest, rival}}},
		{"conflicting_same_batch", .91, false, false, [][]string{{nearest, weaker}}},
		{"conflicting_after_retry", .927, false, false, [][]string{{nearest}, {nearest, weaker}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := make(chan []string, 8)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/embed" {
					_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
					return
				}
				var payload struct{ Documents []string }
				if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
					t.Error(err)
					http.Error(w, "bad request", http.StatusBadRequest)
					return
				}
				scores := make([]map[string]any, len(payload.Documents))
				for i, document := range payload.Documents {
					payload.Documents[i] = strings.TrimSpace(document)
					logit := -1.7
					switch payload.Documents[i] {
					case weaker:
						logit = 2.5
					case nearest:
						// A later batch can even reverse the representative's own verdict.
						if tt.name == "conflicting_after_retry" && len(payload.Documents) > 1 {
							logit = 2
						}
					}
					scores[i] = map[string]any{"index": i, "relevance_score": logit}
				}
				calls <- payload.Documents
				_ = json.NewEncoder(w).Encode(map[string]any{"score_kind": "equivalence_log_odds", "results": scores})
			}))
			defer server.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, &stage1CountingService{Server: server}, store, func(opts *SemanticOptions) {
				opts.Stage1.FenceOnly = true
				opts.Reranker.Equivalence = true
				opts.Reranker.DeduplicateEquivalentAnswers = tt.deduplicate
				opts.Reranker.MaxConcurrentDocuments = 4
				opts.MinCosine = .66
				opts.Score.Threshold = .657
			})
			in := stage1TestInput("tenant-a", "How do I check the gallery opening hours?")
			for i, doc := range []string{nearest, weaker, rival} {
				if i == 2 && !tt.distinct {
					break
				}
				entry := semanticEntryFrom(stage1TestInput("tenant-a", doc), "kb-r1", 128)
				cosine := []float64{tt.nearestCosine, .845, .80}[i]
				entry.ID = fmt.Sprint(i)
				entry.Vector = []float64{cosine, math.Sqrt(1 - cosine*cosine), 0}
				entry.Value = choice("The gallery opens at dawn.")
				if i == 1 {
					entry.Value = bytes.Replace(entry.Value, []byte(`"id":"a"`), []byte(`"id":"b"`), 1)
				}
				if i == 2 {
					entry.Value = choice("The gallery opens at noon.")
				}
				entry.ContentType = "application/json"
				entry.ExpiresAt = time.Now().Add(time.Hour)
				store.put(entry)
			}
			entries, _ := store.Load(context.Background(), 4)
			o.semantic.index.load(entries)
			got := o.LookupSemantic(context.Background(), in)
			if got.Hit || got.Entry != nil || got.Failed {
				t.Fatalf("expected a model-declined miss, got %+v", got)
			}
			if len(calls) != len(tt.batches) {
				t.Fatalf("reranker calls = %d, want %d", len(calls), len(tt.batches))
			}
			for _, want := range tt.batches {
				if batch := <-calls; !slices.Equal(batch, want) {
					t.Fatalf("reranker evaluated %q, want %q", batch, want)
				}
			}
		})
	}
}

func TestSemanticRerankQueueWaitDoesNotConsumeHTTPTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":8},{"index":1,"relevance_score":4}]}`))
	}))
	defer server.Close()
	const httpTimeout = 40 * time.Millisecond
	s := &semanticCache{
		rerankSlots: make(chan struct{}, 3), rerankQueue: make(chan struct{}, 1),
		opts: SemanticOptions{
			ProfileQueueCapacity: 4, TTL: time.Hour, QueryBudget: time.Second,
			Reranker: SemanticServiceOptions{Endpoint: server.URL, Timeout: httpTimeout, MaxConcurrentDocuments: 3},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	release, err := s.rerankAdmission(2)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		candidates := []semanticCandidate{{entry: semanticEntry{Question: "one"}}, {entry: semanticEntry{Question: "two"}}}
		done <- s.timedRerank(ctx, "query", candidates)
	}()
	waitSemanticFlightTest(t, func() bool { return s.rerankWaiters.Load() == 1 })
	time.Sleep(2 * httpTimeout)
	release()
	if err := <-done; err != nil {
		t.Fatalf("queue consumed service budget: %v", err)
	}
	if len(s.rerankSlots) != 0 || len(s.rerankQueue) != 0 {
		t.Fatal("rerank gate leaked a slot")
	}
}

func TestSemanticRerankCanceledBatchReleasesPartialReservation(t *testing.T) {
	s := &semanticCache{rerankSlots: make(chan struct{}, 3), rerankQueue: make(chan struct{}, 1)}
	first, err := s.rerankAdmission(2)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer first()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		release, err := s.rerankAdmission(2)(ctx)
		if release != nil {
			release()
		}
		done <- err
	}()
	waitSemanticFlightTest(t, func() bool { return len(s.rerankSlots) == 3 })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting rerank remained eligible after cancellation: %v", err)
	}
	if len(s.rerankSlots) != 2 || len(s.rerankQueue) != 0 {
		t.Fatal("canceled batch leaked partial capacity or the dispatcher")
	}
}

func TestSemanticRerankBudgetAndCancelStopBeforeRPC(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":8},{"index":1,"relevance_score":4}]}`))
	}))
	defer server.Close()
	s := &semanticCache{
		rerankSlots: make(chan struct{}, 3), rerankQueue: make(chan struct{}, 1),
		opts: SemanticOptions{
			ProfileQueueCapacity: 4, TTL: time.Hour, QueryBudget: time.Second,
			Reranker: SemanticServiceOptions{Endpoint: server.URL, Timeout: 500 * time.Millisecond,
				MinRPCBudget: 200 * time.Millisecond, MaxConcurrentDocuments: 3},
		},
	}
	rank := func(ctx context.Context) error {
		candidates := []semanticCandidate{{entry: semanticEntry{Question: "one"}}, {entry: semanticEntry{Question: "two"}}}
		return s.timedRerank(ctx, "query", candidates)
	}
	short, stopShort := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stopShort()
	if err := rank(short); !errors.Is(err, errSemanticRerankBudget) {
		t.Fatalf("short request should exit before queueing: %v", err)
	}

	for _, cancelQueued := range []bool{false, true} {
		hold, err := s.rerankAdmission(2)(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		queued, cancel := context.WithTimeout(context.Background(), 450*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- rank(queued) }()
		waitSemanticFlightTest(t, func() bool { return len(s.rerankSlots) == 3 })
		want := errSemanticRerankBudget
		if cancelQueued {
			want = context.Canceled
			cancel()
		}
		if err := <-done; !errors.Is(err, want) {
			t.Fatalf("queued request error = %v, want %v", err, want)
		}
		if !cancelQueued && queued.Err() != nil {
			t.Fatal("queue waited until the whole request deadline")
		}
		cancel()
		waitSemanticFlightTest(t, func() bool {
			return len(s.rerankSlots) == 2 && len(s.rerankQueue) == 0 && s.rerankWaiters.Load() == 0
		})
		hold()
	}
	if calls.Load() != 0 {
		t.Fatalf("expired requests dispatched %d RPCs", calls.Load())
	}
	if err := rank(context.Background()); err != nil || calls.Load() != 1 {
		t.Fatalf("later request could not use released slots: calls=%d err=%v", calls.Load(), err)
	}
}

func TestSemanticProfileBatchYieldsAndReusesIdenticalWork(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	type call struct {
		texts    []string
		priority string
	}
	calls := make(chan call, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Input []string }
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			http.Error(w, "invalid batch", http.StatusBadRequest)
			return
		}
		calls <- call{request.Input, r.Header.Get("X-RouteCache-Embedding-Priority")}
		_, _ = w.Write([]byte(`{"data":[{"index":1,"embedding":[0,1,0]},{"index":0,"embedding":[1,0,0]}]}`))
	}))
	defer server.Close()
	s.opts.Embedding.Endpoint = server.URL
	s.opts.ProfileEmbeddingTimeout = time.Second
	s.opts.ProfileEmbeddingBatchSize = 4
	s.profileLookupIdle = make(chan struct{}, 1)
	s.profileLookups.Store(1)
	one, two := stage1TestInput("tenant-a", "解释L3缓存"), stage1TestInput("tenant-a", "解释L2缓存")
	s.enqueue(one, []byte("old"), "application/json")
	s.enqueue(one, []byte("current"), "application/json")
	s.enqueue(two, []byte("second"), "application/json")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first := <-s.queue
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runProfileBatch(ctx, first, false)
	}()
	waitSemanticFlightTest(t, func() bool { return len(s.queue) == 0 })
	select {
	case <-calls:
		t.Fatal("background embedding dispatched while a lookup was active")
	default:
	}
	if len(s.sem) != 0 {
		t.Fatal("background embedding took a foreground slot")
	}
	s.endProfileLookup()
	awaitSemanticFlightDone(t, done)
	select {
	case request := <-calls:
		want := []string{s.opts.embeddingQuestion(s.entryFrom(one, false)), s.opts.embeddingQuestion(s.entryFrom(two, false))}
		if request.priority != "background" || !slices.Equal(request.texts, want) {
			t.Fatalf("unexpected background batch: %+v", request)
		}
	default:
		t.Fatal("worker did not dispatch its batch")
	}
	if len(calls) != 0 || s.stores.Load() != 3 {
		t.Fatalf("batch did not share model work or preserve publication: calls=%d writes=%d", len(calls)+1, s.stores.Load())
	}
}

func TestSemanticProfileBatchKeepsAnchorAfterLookupPreemptsEmbedding(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	dispatched := make(chan int, 4)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Input []string }
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			http.Error(w, "invalid batch", http.StatusBadRequest)
			return
		}
		dispatched <- len(request.Input)
		if calls.Add(1) == 1 {
			<-r.Context().Done()
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"index":0,"embedding":[1,0,0]}]}`))
	}))
	defer server.Close()
	s.opts.Embedding.Endpoint = server.URL
	s.opts.ProfileEmbeddingTimeout = time.Second
	s.opts.ProfileEmbeddingBatchSize = 4
	s.profileLookupIdle = make(chan struct{}, 1)
	in := stage1TestInput("tenant-a", "解释L3缓存")
	s.enqueue(in, []byte("anchor"), "application/json")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	first := <-s.queue
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runProfileBatch(ctx, first, false)
	}()
	select {
	case n := <-dispatched:
		if n != 1 {
			t.Fatalf("first request included %d texts", n)
		}
	case <-ctx.Done():
		t.Fatal("background embedding did not start")
	}
	s.beginProfileLookup()
	s.endProfileLookup()
	awaitSemanticFlightDone(t, done)
	if calls.Load() != 2 || s.stores.Load() != 1 || s.dropped.Load() != 0 {
		t.Fatalf("calls=%d stores=%d drops=%d", calls.Load(), s.stores.Load(), s.dropped.Load())
	}
}
