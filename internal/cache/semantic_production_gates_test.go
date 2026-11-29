package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticRerankQueueWaitIsBusy(t *testing.T) {
	for _, budget := range []time.Duration{340 * time.Millisecond, 2200 * time.Millisecond} {
		t.Run(budget.String(), func(t *testing.T) {
			s := &semanticCache{
				rerankSlots: make(chan struct{}, 1),
				rerankQueue: make(chan struct{}, 1),
				opts: SemanticOptions{Reranker: SemanticServiceOptions{
					MaxQueueWait: 25 * time.Millisecond, MinRPCBudget: 90 * time.Millisecond,
				}},
			}
			s.rerankSlots <- struct{}{}
			parent, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			ctx := context.WithValue(parent, semanticRerankBreakerKey{}, s)
			ctx, observation := semanticObserveWork(ctx, true)
			start := time.Now()
			err := admittedSemanticRerank(ctx, s.opts, "query", []semanticCandidate{{}}, s.rerankAdmission(1))
			if !errors.Is(err, errSemanticDependencyBusy) || observation.phase.Gate != "rerank_queue_wait" ||
				time.Since(start) >= 200*time.Millisecond || parent.Err() != nil {
				t.Fatalf("queue did not fail fast: elapsed=%s gate=%s err=%v", time.Since(start), observation.phase.Gate, err)
			}
			result := s.lookupRerankFailure(ctx, err, "")
			open, rpcTimeouts := s.rerankBreaker.snapshot(time.Now())
			if result.Failed || result.TimedOut || s.skips.busy.Load() != 1 || s.skips.rerankPreRPCBudget.Load() != 0 ||
				s.failures.Load() != 0 || s.timeouts.Load() != 0 || open || rpcTimeouts != 0 ||
				len(s.rerankSlots) != 1 || len(s.rerankQueue) != 0 {
				t.Fatalf("queue cap misclassified or leaked a slot: %+v", result)
			}
		})
	}
}

func TestSemanticRerankQueueHonorsEarlierRPCReserve(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	opts := SemanticOptions{Reranker: SemanticServiceOptions{MaxQueueWait: 80 * time.Millisecond, MinRPCBudget: 120 * time.Millisecond}}
	admission := func(ctx context.Context) (func(), error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := admittedSemanticRerank(ctx, opts, "query", []semanticCandidate{{}}, admission); !errors.Is(err, errSemanticRerankBudget) {
		t.Fatalf("expected minimum RPC budget to cut off the queue first, got %v", err)
	}
}

func TestSemanticLongPromptCapsLookupAndWorkerBudgets(t *testing.T) {
	opts := SemanticOptions{
		QueryBudget: 360 * time.Millisecond, SyncBudget: 400 * time.Millisecond,
		LongPromptTokens: 32, LongPromptQueryBudget: 80 * time.Millisecond,
	}
	s := &semanticCache{opts: opts, store: newStage1FakeStore()}
	for _, tc := range []struct {
		name        string
		chars       int
		query, sync time.Duration
	}{
		{"short", 24, 2200 * time.Millisecond, 2300 * time.Millisecond},
		{"long at threshold", 25, 80 * time.Millisecond, 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := SemanticInput{NormalizedMessages: []byte(`[{"role":"user","content":"` + strings.Repeat("文", tc.chars) + `"}]`)}
			in.QueryBudget, in.SyncBudget = 2200*time.Millisecond, 2300*time.Millisecond
			query, syncBudget := s.opts.lookupRequestBudgets(in)
			if query != tc.query || syncBudget != tc.sync {
				t.Fatalf("budgets = %s/%s, want %s/%s", query, syncBudget, tc.query, tc.sync)
			}
			ctx := context.WithValue(context.Background(), semanticQueryBudgetKey{}, query)
			if got := s.opts.lookupQueryBudgetFor(ctx); got != tc.query {
				t.Fatalf("worker budget = %s, want %s", got, tc.query)
			}
		})
	}
}

func TestSemanticTimedStartupProbes(t *testing.T) {
	for _, tc := range []struct {
		name, wantError string
	}{
		{"fast", ""},
		{"slow embedding", "embedding latency probe"},
		{"slow single rerank", "reranker (3 candidates) latency probe"},
		{"slow concurrent rerank", "8 concurrent requests"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var embeddingCalls, rerankCalls, concurrentCalls atomic.Int64
			ready := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/embed" {
					if embeddingCalls.Add(1) == 2 && tc.name == "slow embedding" {
						time.Sleep(180 * time.Millisecond)
					}
					_, _ = fmt.Fprint(w, `{"data":[{"embedding":[1,0,0]}]}`)
					return
				}
				var body struct {
					Query     string
					Documents []string
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Documents) != 3 {
					http.Error(w, "wrong batch shape", http.StatusBadRequest)
					return
				}
				if rerankCalls.Add(1) == 2 && tc.name == "slow single rerank" {
					time.Sleep(180 * time.Millisecond)
				}
				if strings.Contains(body.Query, "concurrent") {
					if concurrentCalls.Add(1) == 8 {
						close(ready)
					}
					select {
					case <-ready:
					case <-r.Context().Done():
						return
					}
					if tc.name == "slow concurrent rerank" && strings.HasSuffix(body.Query, "0") {
						time.Sleep(260 * time.Millisecond)
					}
				}
				_, _ = fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":4},{"index":1,"relevance_score":0},{"index":2,"relevance_score":-4}]}`)
			}))
			defer server.Close()
			s := &semanticCache{store: newStage1FakeStore(), opts: SemanticOptions{
				StartupProbe: time.Second, RerankCandidates: 3,
				Embedding: SemanticServiceOptions{Endpoint: server.URL + "/embed", MaxProbeLatency: 100 * time.Millisecond},
				Reranker:  SemanticServiceOptions{Endpoint: server.URL + "/rerank", MaxProbeLatency: 100 * time.Millisecond, MaxConcurrentDocuments: 8},
			}}
			err := s.probe(context.Background())
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || !strings.Contains(err.Error(), "ms") {
					t.Fatalf("expected measured latency failure %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil || embeddingCalls.Load() != 2 || rerankCalls.Load() != 10 {
				t.Fatalf("startup probe result = %v, calls = %d/%d", err, embeddingCalls.Load(), rerankCalls.Load())
			}
		})
	}
}

func TestPPUCacheTemperaturePolicy(t *testing.T) {
	p := DefaultPolicy()
	p.RequireExplicitTemperature = false
	p.AllowNonZeroTemperature = true
	p.TemperatureThreshold = 0.2
	high := 0.21
	if decision := p.Check(CheckInput{}); !decision.Allowed {
		t.Fatalf("omitted temperature must be cacheable: %+v", decision)
	}
	if decision := p.Check(CheckInput{Temperature: &high}); decision.Allowed {
		t.Fatal("explicit temperature above the threshold was accepted")
	}
}

func TestPPUCacheBypassReasonStats(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	for _, check := range []CheckInput{{ForceBypass: true, Temperature: &zeroTemp}, {}} {
		result, err := o.Lookup(baseKeyInput(), check)
		if err != nil || result.Cacheable || o.Stats().BypassReasons[result.Decision.Reason] != 1 {
			t.Fatalf("bypass reason missing: %+v, %v", result, err)
		}
	}
	stats := o.Stats()
	if stats.Bypassed != 2 || len(stats.BypassReasons) != 2 {
		t.Fatalf("unexpected bypass stats: %+v", stats.BypassReasons)
	}
	o.Reset()
	if stats := o.Stats(); stats.Bypassed != 0 || len(stats.BypassReasons) != 0 {
		t.Fatalf("reset left bypass counters: %+v", stats.BypassReasons)
	}
}

func TestSemanticClientDirectLoopbackAndPool(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	for _, url := range []string{"http://127.0.0.1:8101", "http://localhost:8102", "http://[::1]:8103"} {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		transport := semanticHTTPClient(SemanticServiceOptions{Endpoint: url}).Transport.(*http.Transport)
		if transport.MaxIdleConns != 256 || transport.MaxIdleConnsPerHost != 128 {
			t.Fatalf("unexpected L3 pool: %d/%d", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
		}
		if proxy, err := transport.Proxy(req); proxy != nil || err != nil {
			t.Fatalf("loopback %s used a proxy: %v %v", url, proxy, err)
		}
	}
}
