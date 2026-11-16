package cache

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticRerankFlightCancellationDoesNotCountAsDependencyFailure(t *testing.T) {
	s := &semanticCache{opts: SemanticOptions{Tuning: DefaultSemanticTuning()}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx context.Context
		err error
	}{
		{context.Background(), context.Canceled}, // Reset cancels the shared task.
		{ctx, errors.New("request aborted")},     // The caller canceled independently.
	} {
		result := s.lookupFailure(tc.ctx, tc.err, "candidates")
		if result.Failed || result.TimedOut || result.Reason != "canceled" || s.failures.Load() != 0 || s.timeouts.Load() != 0 {
			t.Fatalf("cancellation poisoned dependency accounting: %+v", result)
		}
	}
	result := s.lookupFailure(context.Background(), context.DeadlineExceeded, "candidates")
	if !result.Failed || !result.TimedOut || s.failures.Load() != 1 || s.timeouts.Load() != 1 {
		t.Fatal("real dependency timeouts must still be counted")
	}
	result = s.lookupFailure(context.Background(), errors.New("reranker HTTP 500"), "candidates")
	if !result.Failed || result.TimedOut || s.failures.Load() != 2 {
		t.Fatal("real dependency failures must still be counted")
	}
}

type semanticFlightTestRequest struct {
	documents []string
	release   chan struct{}
	finished  chan struct{}
	response  string
}

func (r *semanticFlightTestRequest) respond(response string) {
	r.response = response
	close(r.release)
}

type semanticFlightTestService struct {
	server   *httptest.Server
	requests chan *semanticFlightTestRequest
	calls    atomic.Int32
}

const semanticFlightTestScores = `{"results":[{"index":0,"relevance_score":2},{"index":1,"relevance_score":-1}]}`

func newSemanticFlightTestService(t *testing.T) *semanticFlightTestService {
	t.Helper()
	s := &semanticFlightTestService{requests: make(chan *semanticFlightTestRequest, 32)}
	cleanup := make(chan struct{})
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Documents []string `json:"documents"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		request := &semanticFlightTestRequest{documents: body.Documents, release: make(chan struct{}), finished: make(chan struct{})}
		defer close(request.finished)
		s.calls.Add(1)
		s.requests <- request
		select {
		case <-request.release:
			_, _ = io.WriteString(w, request.response)
		case <-r.Context().Done():
		case <-cleanup:
		}
	}))
	t.Cleanup(func() {
		close(cleanup)
		s.server.Close()
	})
	return s
}

func (s *semanticFlightTestService) next(t *testing.T) *semanticFlightTestRequest {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	select {
	case request := <-s.requests:
		return request
	case <-limit.C:
		t.Fatal("expected rerank request did not arrive")
		return nil
	}
}

type semanticFlightTestResult struct {
	candidates []semanticCandidate
	err        error
}

func startSemanticFlightTest(memo *semanticRerankMemo, ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate) <-chan semanticFlightTestResult {
	result := make(chan semanticFlightTestResult, 1)
	go func() {
		err := memo.run(ctx, opts, query, candidates)
		result <- semanticFlightTestResult{candidates: candidates, err: err}
	}()
	return result
}

func awaitSemanticFlightTest(t *testing.T, result <-chan semanticFlightTestResult) semanticFlightTestResult {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	select {
	case got := <-result:
		return got
	case <-limit.C:
		t.Fatal("rerank caller did not return")
		return semanticFlightTestResult{}
	}
}

func waitSemanticFlightTest(t *testing.T, condition func() bool) {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-tick.C:
		case <-limit.C:
			t.Fatal("expected flight state was not reached")
		}
	}
}

func waitSemanticFlightWaiters(t *testing.T, memo *semanticRerankMemo, opts SemanticOptions, query string, count int) {
	t.Helper()
	key := semanticRerankMemoKey(opts.Reranker, query, rerankMemoTestCandidates())
	waitSemanticFlightTest(t, func() bool {
		memo.mu.Lock()
		defer memo.mu.Unlock()
		call := memo.flights[key]
		if call == nil {
			return count == 0
		}
		return len(call.waiters) == count
	})
}

func semanticFlightTestDone(memo *semanticRerankMemo, opts SemanticOptions, query string) <-chan struct{} {
	key := semanticRerankMemoKey(opts.Reranker, query, rerankMemoTestCandidates())
	memo.mu.Lock()
	defer memo.mu.Unlock()
	return memo.flights[key].done
}

func awaitSemanticFlightDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	select {
	case <-done:
	case <-limit.C:
		t.Fatal("shared rerank worker did not stop")
	}
}

func semanticFlightMemoSize(memo *semanticRerankMemo) int {
	memo.mu.Lock()
	defer memo.mu.Unlock()
	return len(memo.entries)
}

func TestSemanticRerankFlightMergesExactInputsAndCopiesResults(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	var memo semanticRerankMemo
	const callers = 6
	results := make([]<-chan semanticFlightTestResult, callers)
	results[0] = startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
	request := service.next(t)
	for i := 1; i < callers; i++ {
		candidates := rerankMemoTestCandidates()
		candidates[0].entry.ID = strconv.Itoa(i)
		candidates[0].entry.Value = []byte(strconv.Itoa(i))
		results[i] = startSemanticFlightTest(&memo, context.Background(), opts, "query", candidates)
	}
	waitSemanticFlightWaiters(t, &memo, opts, "query", callers)
	request.respond(semanticFlightTestScores)
	first := awaitSemanticFlightTest(t, results[0])
	if first.err != nil || first.candidates[0].logit != 2 {
		t.Fatalf("leader failed: %+v", first)
	}
	first.candidates[0].logit = 99
	for i := 1; i < callers; i++ {
		got := awaitSemanticFlightTest(t, results[i])
		if got.err != nil || got.candidates[0].logit != 2 || got.candidates[1].logit != -1 || got.candidates[0].entry.ID != strconv.Itoa(i) || string(got.candidates[0].entry.Value) != strconv.Itoa(i) {
			t.Fatalf("follower shared mutable scores or answer data: %+v", got)
		}
	}
	if service.calls.Load() != 1 {
		t.Fatalf("identical input made %d requests", service.calls.Load())
	}
}

func TestSemanticRerankFlightCallerCancellationIsIndependent(t *testing.T) {
	for _, canceled := range []string{"leader", "follower"} {
		t.Run(canceled, func(t *testing.T) {
			service := newSemanticFlightTestService(t)
			opts := rerankMemoTestOptions(service.server)
			var memo semanticRerankMemo
			leaderCtx, cancelLeader := context.WithCancel(context.Background())
			defer cancelLeader()
			followerCtx, cancelFollower := context.WithCancel(context.Background())
			defer cancelFollower()
			leader := startSemanticFlightTest(&memo, leaderCtx, opts, "query", rerankMemoTestCandidates())
			request := service.next(t)
			follower := startSemanticFlightTest(&memo, followerCtx, opts, "query", rerankMemoTestCandidates())
			waitSemanticFlightWaiters(t, &memo, opts, "query", 2)
			cancel, stopped, live := cancelLeader, leader, follower
			if canceled == "follower" {
				cancel, stopped, live = cancelFollower, follower, leader
			}
			cancel()
			if got := awaitSemanticFlightTest(t, stopped); !errors.Is(got.err, context.Canceled) || got.candidates[0].rerank != 0 {
				t.Fatalf("canceled caller received shared score: %+v", got)
			}
			waitSemanticFlightWaiters(t, &memo, opts, "query", 1)
			select {
			case got := <-live:
				t.Fatalf("cancellation poisoned active caller: %+v", got)
			default:
			}
			select {
			case <-request.finished:
				t.Fatal("one caller canceled the live shared request")
			default:
			}
			request.respond(semanticFlightTestScores)
			if got := awaitSemanticFlightTest(t, live); got.err != nil || got.candidates[0].logit != 2 {
				t.Fatalf("active caller lost shared score: %+v", got)
			}
			if service.calls.Load() != 1 {
				t.Fatal("cancellation restarted shared computation")
			}
		})
	}
}

func TestSemanticRerankFlightAllCancelCannotPoisonNewCall(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	var memo semanticRerankMemo
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	a := startSemanticFlightTest(&memo, ctxA, opts, "query", rerankMemoTestCandidates())
	oldRequest := service.next(t)
	b := startSemanticFlightTest(&memo, ctxB, opts, "query", rerankMemoTestCandidates())
	waitSemanticFlightWaiters(t, &memo, opts, "query", 2)
	oldDone := semanticFlightTestDone(&memo, opts, "query")
	cancelA()
	cancelB()
	if !errors.Is(awaitSemanticFlightTest(t, a).err, context.Canceled) || !errors.Is(awaitSemanticFlightTest(t, b).err, context.Canceled) {
		t.Fatal("all canceled callers did not return")
	}
	waitSemanticFlightWaiters(t, &memo, opts, "query", 0)
	fresh := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
	newRequest := service.next(t)
	newDone := semanticFlightTestDone(&memo, opts, "query")
	if newDone == oldDone {
		t.Fatal("new caller joined a canceled flight")
	}
	oldRequest.respond(`{"results":[{"index":0,"relevance_score":99},{"index":1,"relevance_score":99}]}`)
	awaitSemanticFlightDone(t, oldDone)
	if semanticFlightMemoSize(&memo) != 0 {
		t.Fatal("abandoned flight cached its result")
	}
	waitSemanticFlightWaiters(t, &memo, opts, "query", 1)
	newRequest.respond(`{"results":[{"index":0,"relevance_score":3},{"index":1,"relevance_score":-2}]}`)
	if got := awaitSemanticFlightTest(t, fresh); got.err != nil || got.candidates[0].logit != 3 {
		t.Fatalf("old worker poisoned the new flight: %+v", got)
	}
	if service.calls.Load() != 2 {
		t.Fatal("new flight did not issue its own request")
	}
}

func TestSemanticRerankFlightResetCancelsOldWorkerAndStartsNew(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	var memo semanticRerankMemo
	old := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
	oldRequest := service.next(t)
	oldDone := semanticFlightTestDone(&memo, opts, "query")
	memo.clear()
	fresh := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
	newRequest := service.next(t)
	oldRequest.respond(semanticFlightTestScores)
	awaitSemanticFlightDone(t, oldDone)
	if got := awaitSemanticFlightTest(t, old); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("reset did not cancel the old shared worker: %+v", got)
	}
	if semanticFlightMemoSize(&memo) != 0 {
		t.Fatal("reset allowed old worker to refill memo")
	}
	newRequest.respond(`{"results":[{"index":0,"relevance_score":3},{"index":1,"relevance_score":-2}]}`)
	if got := awaitSemanticFlightTest(t, fresh); got.err != nil || got.candidates[0].logit != 3 {
		t.Fatalf("new request after reset was canceled or reused old scores: %+v", got)
	}
	if service.calls.Load() != 2 {
		t.Fatal("reset did not start a separate model request")
	}
}

func TestSemanticRerankFlightPartialAndErrorAreSharedOnlyOnce(t *testing.T) {
	for _, response := range []string{"invalid JSON", `{"results":[{"index":0,"relevance_score":2}]}`} {
		t.Run(response, func(t *testing.T) {
			service := newSemanticFlightTestService(t)
			opts := rerankMemoTestOptions(service.server)
			var memo semanticRerankMemo
			a := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			request := service.next(t)
			b := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			waitSemanticFlightWaiters(t, &memo, opts, "query", 2)
			request.respond(response)
			for _, result := range []<-chan semanticFlightTestResult{a, b} {
				got := awaitSemanticFlightTest(t, result)
				if got.err == nil || got.candidates[0].rerank != 0 || got.candidates[1].rerank != 0 {
					t.Fatalf("incomplete batch published confidence without every competitor: %+v", got)
				}
			}
			if service.calls.Load() != 1 || semanticFlightMemoSize(&memo) != 0 {
				t.Fatal("shared partial/error response was cached or recomputed")
			}
			retry := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			service.next(t).respond(semanticFlightTestScores)
			if got := awaitSemanticFlightTest(t, retry); got.err != nil || got.candidates[1].logit != -1 || service.calls.Load() != 2 {
				t.Fatalf("failed input could not be retried: %+v", got)
			}
		})
	}
}

func TestSemanticRerankFlightOrderAndTenantCannotMerge(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	opts.ProfileQueueCapacity = 4
	var memo semanticRerankMemo
	base := rerankMemoTestCandidates()
	reversed := rerankMemoTestCandidates()
	reversed[0], reversed[1] = reversed[1], reversed[0]
	otherTenant := rerankMemoTestCandidates()
	otherTenant[0].entry.TenantScope = "other-tenant"
	var results []<-chan semanticFlightTestResult
	var requests []*semanticFlightTestRequest
	for _, candidates := range [][]semanticCandidate{base, reversed, otherTenant} {
		results = append(results, startSemanticFlightTest(&memo, context.Background(), opts, "query", candidates))
		requests = append(requests, service.next(t))
	}
	if requests[0].documents[0] != "first\nevidence" || requests[1].documents[0] != "second\n" {
		t.Fatal("shared worker changed document order")
	}
	for _, request := range requests {
		request.respond(semanticFlightTestScores)
	}
	for _, result := range results {
		if got := awaitSemanticFlightTest(t, result); got.err != nil {
			t.Fatal(got.err)
		}
	}
	if service.calls.Load() != 3 {
		t.Fatal("different model inputs or tenant fences were merged")
	}
}

func TestSemanticRerankFlightCapacityDoesNotQueue(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	opts.ProfileQueueCapacity = 1
	var memo semanticRerankMemo
	first := startSemanticFlightTest(&memo, context.Background(), opts, "first", rerankMemoTestCandidates())
	blocked := service.next(t)
	second := startSemanticFlightTest(&memo, context.Background(), opts, "overflow", rerankMemoTestCandidates())
	overflowA := service.next(t)
	third := startSemanticFlightTest(&memo, context.Background(), opts, "overflow", rerankMemoTestCandidates())
	overflowB := service.next(t)
	memo.mu.Lock()
	flights := len(memo.flights)
	memo.mu.Unlock()
	if flights != 1 || service.calls.Load() != 3 {
		t.Fatal("saturated flight map grew or queued new inputs")
	}
	overflowA.respond(semanticFlightTestScores)
	overflowB.respond(semanticFlightTestScores)
	if awaitSemanticFlightTest(t, second).err != nil || awaitSemanticFlightTest(t, third).err != nil {
		t.Fatal("direct overflow calls failed")
	}
	select {
	case <-first:
		t.Fatal("overflow calls affected original shared worker")
	default:
	}
	blocked.respond(semanticFlightTestScores)
	if got := awaitSemanticFlightTest(t, first); got.err != nil {
		t.Fatal(got.err)
	}
}

func TestSemanticRerankFlightWorkerHasIndependentBudget(t *testing.T) {
	for _, budget := range []string{"query", "service"} {
		t.Run(budget, func(t *testing.T) {
			service := newSemanticFlightTestService(t)
			opts := rerankMemoTestOptions(service.server)
			opts.QueryBudget = time.Second
			if budget == "query" {
				opts.QueryBudget = 200 * time.Millisecond
			} else {
				opts.Reranker.Timeout = 200 * time.Millisecond
			}
			var memo semanticRerankMemo
			result := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			service.next(t)
			got := awaitSemanticFlightTest(t, result)
			if !errors.Is(got.err, context.DeadlineExceeded) || semanticFlightMemoSize(&memo) != 0 {
				t.Fatalf("independent %s deadline was ignored: %+v", budget, got)
			}
			waitSemanticFlightWaiters(t, &memo, opts, "query", 0)
		})
	}
}

func TestSemanticRerankFlightDisabledOptionsDoNotMerge(t *testing.T) {
	for _, disable := range []string{"capacity", "ttl"} {
		t.Run(disable, func(t *testing.T) {
			service := newSemanticFlightTestService(t)
			opts := rerankMemoTestOptions(service.server)
			if disable == "capacity" {
				opts.ProfileQueueCapacity = 0
			} else {
				opts.TTL = 0
			}
			var memo semanticRerankMemo
			a := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			requestA := service.next(t)
			b := startSemanticFlightTest(&memo, context.Background(), opts, "query", rerankMemoTestCandidates())
			requestB := service.next(t)
			requestA.respond(semanticFlightTestScores)
			requestB.respond(semanticFlightTestScores)
			if awaitSemanticFlightTest(t, a).err != nil || awaitSemanticFlightTest(t, b).err != nil || service.calls.Load() != 2 || semanticFlightMemoSize(&memo) != 0 {
				t.Fatal("disabled options still merged or cached model calls")
			}
		})
	}
}
