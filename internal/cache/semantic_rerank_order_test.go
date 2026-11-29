package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
)

func TestSemanticCanonicalRerankActualInputAndInverseScores(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request struct {
			Documents []string `json:"documents"`
			Texts     []string `json:"texts"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		want := []string{"first\nevidence", "second\n"}
		if !reflect.DeepEqual(request.Documents, want) || !reflect.DeepEqual(request.Texts, want) {
			t.Errorf("actual model order was not canonical: %+v", request)
		}
		_, _ = w.Write([]byte(semanticFlightTestScores))
	}))
	defer server.Close()
	opts := rerankMemoTestOptions(server)
	opts.CanonicalRerankOrder = true
	var memo semanticRerankMemo
	first := rerankMemoTestCandidates()
	first[0], first[1] = first[1], first[0]
	if err := memo.run(context.Background(), opts, "query", first); err != nil {
		t.Fatal(err)
	}
	if first[0].entry.ID != "two" || first[0].logit != -1 || first[1].logit != 2 {
		t.Fatalf("canonical results changed original candidates: %+v", first)
	}
	second := rerankMemoTestCandidates()
	if err := memo.run(context.Background(), opts, "query", second); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || second[0].logit != 2 || second[1].logit != -1 || memo.snapshot().Hits != 1 {
		t.Fatal("equivalent actual model inputs did not reuse exact scores")
	}
	second[0].entry.TenantScope = "other"
	if err := memo.run(context.Background(), opts, "query", second); err != nil || calls.Load() != 2 {
		t.Fatal("canonical order removed an isolation boundary")
	}
}

func TestSemanticCanonicalRerankRetainsDuplicatesAndFullDocuments(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request struct {
			Documents []string `json:"documents"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if len(request.Documents) != 3 || request.Documents[0] != "amount 100 ms, not 200; {\"future\":true}\nprivate evidence" || request.Documents[0] != request.Documents[1] {
			t.Errorf("candidate deduplication or input normalization occurred: %+v", request.Documents)
		}
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":4},{"index":1,"relevance_score":3.9},{"index":2,"relevance_score":-1}]}`))
	}))
	defer server.Close()
	opts := rerankMemoTestOptions(server)
	opts.CanonicalRerankOrder = true
	duplicate := semanticEntry{Question: `amount 100 ms, not 200; {"future":true}`, Evidence: "private evidence", Value: []byte("answer one")}
	other := duplicate
	other.Value = []byte("answer two")
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "z"}, semantic: .1}, {entry: duplicate, semantic: .99}, {entry: other, semantic: .99}}
	var memo semanticRerankMemo
	var observation SemanticDependencyObservation
	ctx := (&semanticCache{}).rpcContext(context.Background(), false)
	if err := memo.runObserved(ctx, opts, "full query: 100 ms, not 200", candidates, &observation); err != nil {
		t.Fatal(err)
	}
	if observation.RerankDocuments != 3 || observation.RerankUniqueDocuments != 2 || observation.RerankConcurrentRPCs != 1 {
		t.Fatalf("unexpected rerank RPC observation: %+v", observation)
	}
	if len(candidates) != 3 || string(candidates[1].entry.Value) != "answer one" || string(candidates[2].entry.Value) != "answer two" {
		t.Fatal("different answer competitors were merged")
	}
	finalizeCandidates(candidates)
	if margin := semanticMargin(candidates); margin >= .08 || calls.Load() != 1 {
		t.Fatalf("a genuine competing answer stopped blocking reuse: margin=%v", margin)
	}
}

func TestSemanticCanonicalRerankJoinsReorderedWorkAndCancelsLastWaiter(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	opts.CanonicalRerankOrder = true
	var memo semanticRerankMemo
	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelA()
	defer cancelB()
	reversed := rerankMemoTestCandidates()
	reversed[0], reversed[1] = reversed[1], reversed[0]
	a := startSemanticFlightTest(&memo, ctxA, opts, "query", reversed)
	request := service.next(t)
	b := startSemanticFlightTest(&memo, ctxB, opts, "query", rerankMemoTestCandidates())
	waitSemanticFlightWaiters(t, &memo, opts, "query", 2)
	if got := memo.snapshot(); got.Joins != 1 || got.Flights != 1 || got.Waiters != 2 {
		t.Fatalf("reordered callers did not share one worker: %+v", got)
	}
	cancelA()
	if got := awaitSemanticFlightTest(t, a); got.err != context.Canceled {
		t.Fatal("canceled caller received scores")
	}
	if got := memo.snapshot(); got.Waiters != 1 || got.LastWaiterCancels != 0 {
		t.Fatal("one caller canceled a surviving caller's shared work")
	}
	cancelB()
	if got := awaitSemanticFlightTest(t, b); got.err != context.Canceled {
		t.Fatal("last canceled caller received scores")
	}
	if got := memo.snapshot(); got.Flights != 0 || got.Waiters != 0 || got.LastWaiterCancels != 1 {
		t.Fatalf("last waiter retained local work: %+v", got)
	}
	// Releasing a late successful server response cannot publish a memo entry.
	request.respond(semanticFlightTestScores)
}
