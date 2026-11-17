package cache

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type semanticEmbeddingTestRequest struct {
	input    string
	model    string
	release  chan struct{}
	response string
}

func (r *semanticEmbeddingTestRequest) respond(response string) {
	r.response = response
	close(r.release)
}

type semanticEmbeddingTestService struct {
	server   *httptest.Server
	requests chan *semanticEmbeddingTestRequest
	calls    atomic.Int32
}

const semanticEmbeddingTestVector = `{"data":[{"embedding":[1,0.5,0]}]}`

func newSemanticEmbeddingTestService(t *testing.T) *semanticEmbeddingTestService {
	t.Helper()
	s := &semanticEmbeddingTestService{requests: make(chan *semanticEmbeddingTestRequest, 32)}
	cleanup := make(chan struct{})
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		request := &semanticEmbeddingTestRequest{input: body.Input, model: body.Model, release: make(chan struct{})}
		s.calls.Add(1)
		s.requests <- request
		select {
		case <-request.release:
			_, _ = io.WriteString(w, request.response)
		case <-r.Context().Done():
		case <-cleanup:
		}
	}))
	t.Cleanup(func() { close(cleanup); s.server.Close() })
	return s
}

func (s *semanticEmbeddingTestService) next(t *testing.T) *semanticEmbeddingTestRequest {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	select {
	case request := <-s.requests:
		return request
	case <-limit.C:
		t.Fatal("embedding request did not arrive")
		return nil
	}
}

func semanticEmbeddingTestOptions(s *semanticEmbeddingTestService) SemanticOptions {
	return SemanticOptions{ProfileQueueCapacity: 8, QueryBudget: time.Second, Embedding: SemanticServiceOptions{Endpoint: s.server.URL, Model: "embedding-model", APIKey: "identity", Timeout: time.Second}}
}

func semanticEmbeddingTestQuery() semanticEntry {
	return semanticEntry{Question: "exact question", TenantScope: "tenant", ModelScope: "model", RevisionScope: "revision", KnowledgeScope: "knowledge", ConstraintScope: "constraint", ExtraScope: "extra", PromptScope: "prompt"}
}

type semanticEmbeddingTestResult struct {
	vector []float64
	err    error
}

func startSemanticEmbeddingTest(cache *semanticCache, ctx context.Context, query semanticEntry) <-chan semanticEmbeddingTestResult {
	result := make(chan semanticEmbeddingTestResult, 1)
	go func() {
		vector, err := cache.timedEmbed(ctx, query)
		result <- semanticEmbeddingTestResult{vector: vector, err: err}
	}()
	return result
}

func awaitSemanticEmbeddingTest(t *testing.T, result <-chan semanticEmbeddingTestResult) semanticEmbeddingTestResult {
	t.Helper()
	limit := time.NewTimer(2 * time.Second)
	defer limit.Stop()
	select {
	case got := <-result:
		return got
	case <-limit.C:
		t.Fatal("embedding caller did not return")
		return semanticEmbeddingTestResult{}
	}
}

func waitSemanticEmbeddingWaiters(t *testing.T, cache *semanticCache, query semanticEntry, count int) {
	t.Helper()
	key := semanticEmbeddingFlightKey(cache.opts.Embedding, query)
	waitSemanticFlightTest(t, func() bool {
		cache.embeddingFlights.mu.Lock()
		defer cache.embeddingFlights.mu.Unlock()
		call := cache.embeddingFlights.flights[key]
		if call == nil {
			return count == 0
		}
		return len(call.waiters) == count
	})
}

func semanticEmbeddingTestDone(cache *semanticCache, query semanticEntry) <-chan struct{} {
	key := semanticEmbeddingFlightKey(cache.opts.Embedding, query)
	cache.embeddingFlights.mu.Lock()
	defer cache.embeddingFlights.mu.Unlock()
	return cache.embeddingFlights.flights[key].done
}

func TestSemanticEmbeddingFlightBurstCopiesVectorsWithoutCompletedMemo(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	cache := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	query := semanticEmbeddingTestQuery()
	const callers = 8
	results := make([]<-chan semanticEmbeddingTestResult, callers)
	results[0] = startSemanticEmbeddingTest(cache, context.Background(), query)
	request := service.next(t)
	for i := 1; i < callers; i++ {
		results[i] = startSemanticEmbeddingTest(cache, context.Background(), query)
	}
	waitSemanticEmbeddingWaiters(t, cache, query, callers)
	if request.input != query.Question || request.model != cache.opts.Embedding.Model {
		t.Fatal("worker changed embedding model input")
	}
	request.respond(semanticEmbeddingTestVector)
	first := awaitSemanticEmbeddingTest(t, results[0])
	if first.err != nil || len(first.vector) != 3 {
		t.Fatalf("leader failed: %+v", first)
	}
	first.vector[0] = 99
	for i := 1; i < callers; i++ {
		got := awaitSemanticEmbeddingTest(t, results[i])
		if got.err != nil || len(got.vector) != 3 || got.vector[0] != 1 {
			t.Fatalf("caller shared mutable vector: %+v", got)
		}
	}
	if service.calls.Load() != 1 {
		t.Fatal("identical in-flight embedding was not merged")
	}
	waitSemanticEmbeddingWaiters(t, cache, query, 0)
	// An identical later query must make another actual model call.
	fresh := startSemanticEmbeddingTest(cache, context.Background(), query)
	service.next(t).respond(`{"data":[{"embedding":[2,0,0]}]}`)
	if got := awaitSemanticEmbeddingTest(t, fresh); got.err != nil || got.vector[0] != 2 || service.calls.Load() != 2 {
		t.Fatalf("completed vector was memoized: %+v", got)
	}
	if cache.embedMemo != nil {
		t.Fatal("query flight changed the separate profile embedding memo")
	}
}

func TestSemanticEmbeddingFlightKeyPreservesIdentityQuestionAndContext(t *testing.T) {
	base := SemanticServiceOptions{Endpoint: "endpoint", Model: "model", APIKey: "identity"}
	query := semanticEmbeddingTestQuery()
	key := semanticEmbeddingFlightKey(base, query)
	for _, field := range []string{"endpoint", "model", "api_key", "question", "tenant", "model_scope", "revision", "knowledge", "extra", "prompt"} {
		t.Run(field, func(t *testing.T) {
			service, changed := base, query
			switch field {
			case "endpoint":
				service.Endpoint += "changed"
			case "model":
				service.Model += "changed"
			case "api_key":
				service.APIKey += "changed"
			case "question":
				changed.Question += " "
			case "tenant":
				changed.TenantScope += "changed"
			case "model_scope":
				changed.ModelScope += "changed"
			case "revision":
				changed.RevisionScope += "changed"
			case "knowledge":
				changed.KnowledgeScope += "changed"
			case "extra":
				changed.ExtraScope += "changed"
			case "prompt":
				changed.PromptScope += "changed"
			}
			if semanticEmbeddingFlightKey(service, changed) == key {
				t.Fatal("different model input or fence shared a key")
			}
		})
	}
}

func TestSemanticEmbeddingFlightScopesDoNotMerge(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	opts := semanticEmbeddingTestOptions(service)
	opts.ProfileQueueCapacity = 16
	cache := &semanticCache{opts: opts}
	base := semanticEmbeddingTestQuery()
	queries := []semanticEntry{base}
	for i := 0; i < 6; i++ {
		query := base
		switch i {
		case 0:
			query.TenantScope += "different"
		case 1:
			query.ModelScope += "different"
		case 2:
			query.RevisionScope += "different"
		case 3:
			query.KnowledgeScope += "different"
		case 4:
			query.ExtraScope += "different"
		case 5:
			query.PromptScope += "different"
		}
		queries = append(queries, query)
	}
	var results []<-chan semanticEmbeddingTestResult
	var requests []*semanticEmbeddingTestRequest
	for _, query := range queries {
		results = append(results, startSemanticEmbeddingTest(cache, context.Background(), query))
		requests = append(requests, service.next(t))
	}
	for _, request := range requests {
		request.respond(semanticEmbeddingTestVector)
	}
	for _, result := range results {
		if got := awaitSemanticEmbeddingTest(t, result); got.err != nil {
			t.Fatal(got.err)
		}
	}
	if service.calls.Load() != 7 {
		t.Fatal("different query fences were merged")
	}
}

func TestSemanticEmbeddingFlightCallerCancellationIsIndependent(t *testing.T) {
	for _, canceled := range []string{"leader", "follower"} {
		t.Run(canceled, func(t *testing.T) {
			service := newSemanticEmbeddingTestService(t)
			cache := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
			query := semanticEmbeddingTestQuery()
			ctxA, cancelA := context.WithCancel(context.Background())
			defer cancelA()
			ctxB, cancelB := context.WithCancel(context.Background())
			defer cancelB()
			a := startSemanticEmbeddingTest(cache, ctxA, query)
			request := service.next(t)
			b := startSemanticEmbeddingTest(cache, ctxB, query)
			waitSemanticEmbeddingWaiters(t, cache, query, 2)
			cancel, stopped, live := cancelA, a, b
			if canceled == "follower" {
				cancel, stopped, live = cancelB, b, a
			}
			cancel()
			if got := awaitSemanticEmbeddingTest(t, stopped); !errors.Is(got.err, context.Canceled) || got.vector != nil {
				t.Fatalf("canceled caller received a vector: %+v", got)
			}
			waitSemanticEmbeddingWaiters(t, cache, query, 1)
			select {
			case got := <-live:
				t.Fatalf("cancellation poisoned another caller: %+v", got)
			default:
			}
			request.respond(semanticEmbeddingTestVector)
			if got := awaitSemanticEmbeddingTest(t, live); got.err != nil || got.vector[0] != 1 {
				t.Fatalf("active caller lost vector: %+v", got)
			}
			if service.calls.Load() != 1 {
				t.Fatal("individual cancellation restarted computation")
			}
		})
	}
}

func TestSemanticEmbeddingFlightAllCancelThenNewCallIsIndependent(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	cache := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	query := semanticEmbeddingTestQuery()
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	a := startSemanticEmbeddingTest(cache, ctxA, query)
	oldRequest := service.next(t)
	b := startSemanticEmbeddingTest(cache, ctxB, query)
	waitSemanticEmbeddingWaiters(t, cache, query, 2)
	oldDone := semanticEmbeddingTestDone(cache, query)
	cancelA()
	cancelB()
	if !errors.Is(awaitSemanticEmbeddingTest(t, a).err, context.Canceled) || !errors.Is(awaitSemanticEmbeddingTest(t, b).err, context.Canceled) {
		t.Fatal("canceled callers did not return")
	}
	waitSemanticEmbeddingWaiters(t, cache, query, 0)
	fresh := startSemanticEmbeddingTest(cache, context.Background(), query)
	newRequest := service.next(t)
	if semanticEmbeddingTestDone(cache, query) == oldDone {
		t.Fatal("new caller joined abandoned flight")
	}
	oldRequest.respond(`{"data":[{"embedding":[99,0,0]}]}`)
	awaitSemanticFlightDone(t, oldDone)
	waitSemanticEmbeddingWaiters(t, cache, query, 1)
	newRequest.respond(semanticEmbeddingTestVector)
	if got := awaitSemanticEmbeddingTest(t, fresh); got.err != nil || got.vector[0] != 1 {
		t.Fatalf("old worker overwrote the new flight: %+v", got)
	}
}

func TestSemanticEmbeddingFlightResetCancelsActiveWorker(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	svc := &stage1CountingService{Server: service.server}
	o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) { opts.Embedding.Endpoint = service.server.URL })
	cache := o.semantic
	query := semanticEmbeddingTestQuery()
	old := startSemanticEmbeddingTest(cache, context.Background(), query)
	oldRequest := service.next(t)
	oldDone := semanticEmbeddingTestDone(cache, query)
	cache.reset()
	fresh := startSemanticEmbeddingTest(cache, context.Background(), query)
	newRequest := service.next(t)
	oldRequest.respond(`{"data":[{"embedding":[99,0,0]}]}`)
	awaitSemanticFlightDone(t, oldDone)
	if got := awaitSemanticEmbeddingTest(t, old); !errors.Is(got.err, context.Canceled) || got.vector != nil {
		t.Fatalf("reset returned an old vector: %+v", got)
	}
	newRequest.respond(semanticEmbeddingTestVector)
	if got := awaitSemanticEmbeddingTest(t, fresh); got.err != nil || got.vector[0] != 1 || service.calls.Load() != 2 {
		t.Fatalf("reset poisoned new worker: %+v", got)
	}
}

func TestSemanticEmbeddingFlightInvalidResponsesCanRetry(t *testing.T) {
	for _, response := range []string{"invalid JSON", `{"data":[]}`, `{"data":[{}]}`, `{"data":[{"embedding":[]}]}`, `{"data":[{"embedding":[1e309]}]}`} {
		t.Run(response, func(t *testing.T) {
			service := newSemanticEmbeddingTestService(t)
			cache := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
			query := semanticEmbeddingTestQuery()
			a := startSemanticEmbeddingTest(cache, context.Background(), query)
			request := service.next(t)
			b := startSemanticEmbeddingTest(cache, context.Background(), query)
			waitSemanticEmbeddingWaiters(t, cache, query, 2)
			request.respond(response)
			for _, result := range []<-chan semanticEmbeddingTestResult{a, b} {
				if got := awaitSemanticEmbeddingTest(t, result); got.err == nil || got.vector != nil {
					t.Fatalf("invalid vector was shared as success: %+v", got)
				}
			}
			waitSemanticEmbeddingWaiters(t, cache, query, 0)
			retry := startSemanticEmbeddingTest(cache, context.Background(), query)
			service.next(t).respond(semanticEmbeddingTestVector)
			if got := awaitSemanticEmbeddingTest(t, retry); got.err != nil || service.calls.Load() != 2 {
				t.Fatalf("failed vector prevented retry: %+v", got)
			}
		})
	}
	for _, vector := range [][]float64{nil, {}, {math.NaN()}, {math.Inf(1)}, {math.Inf(-1)}} {
		if validSemanticEmbeddingVector(vector) {
			t.Fatal("invalid vector accepted")
		}
	}
}

func TestSemanticEmbeddingFlightCapacityDoesNotQueue(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	opts := semanticEmbeddingTestOptions(service)
	opts.ProfileQueueCapacity = 1
	cache := &semanticCache{opts: opts}
	query := semanticEmbeddingTestQuery()
	first := startSemanticEmbeddingTest(cache, context.Background(), query)
	blocked := service.next(t)
	query.Question = "overflow"
	second := startSemanticEmbeddingTest(cache, context.Background(), query)
	overflowA := service.next(t)
	third := startSemanticEmbeddingTest(cache, context.Background(), query)
	overflowB := service.next(t)
	cache.embeddingFlights.mu.Lock()
	flights := len(cache.embeddingFlights.flights)
	cache.embeddingFlights.mu.Unlock()
	if flights != 1 || service.calls.Load() != 3 {
		t.Fatal("full flight map grew or queued callers")
	}
	overflowA.respond(semanticEmbeddingTestVector)
	overflowB.respond(semanticEmbeddingTestVector)
	if awaitSemanticEmbeddingTest(t, second).err != nil || awaitSemanticEmbeddingTest(t, third).err != nil {
		t.Fatal("direct overflow embedding failed")
	}
	blocked.respond(semanticEmbeddingTestVector)
	if got := awaitSemanticEmbeddingTest(t, first); got.err != nil {
		t.Fatal(got.err)
	}
}

func TestSemanticEmbeddingFlightBudgetAndDisabledOptions(t *testing.T) {
	for _, name := range []string{"query_budget", "service_budget", "zero_capacity", "zero_budgets"} {
		t.Run(name, func(t *testing.T) {
			service := newSemanticEmbeddingTestService(t)
			opts := semanticEmbeddingTestOptions(service)
			switch name {
			case "query_budget":
				opts.QueryBudget = 200 * time.Millisecond
			case "service_budget":
				opts.Embedding.Timeout = 200 * time.Millisecond
			case "zero_capacity":
				opts.ProfileQueueCapacity = 0
			case "zero_budgets":
				opts.QueryBudget, opts.Embedding.Timeout = 0, 0
			}
			cache := &semanticCache{opts: opts}
			query := semanticEmbeddingTestQuery()
			a := startSemanticEmbeddingTest(cache, context.Background(), query)
			requestA := service.next(t)
			if name == "query_budget" || name == "service_budget" {
				if got := awaitSemanticEmbeddingTest(t, a); !errors.Is(got.err, context.DeadlineExceeded) || got.vector != nil {
					t.Fatalf("worker budget was ignored: %+v", got)
				}
				waitSemanticEmbeddingWaiters(t, cache, query, 0)
				return
			}
			b := startSemanticEmbeddingTest(cache, context.Background(), query)
			requestB := service.next(t)
			requestA.respond(semanticEmbeddingTestVector)
			requestB.respond(semanticEmbeddingTestVector)
			if awaitSemanticEmbeddingTest(t, a).err != nil || awaitSemanticEmbeddingTest(t, b).err != nil || service.calls.Load() != 2 {
				t.Fatal("disabled options merged requests")
			}
		})
	}
}
