package cache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticAIMDSlowSidecarReducesBreakerCycling(t *testing.T) {
	const timeout = 110 * time.Millisecond
	type observed struct {
		opened, timeouts, busy, postFaultPeak, limit int
	}
	run := func(adaptive bool) observed {
		var active, peak atomic.Int32
		sidecar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := active.Add(1)
			defer active.Add(-1)
			for seen := peak.Load(); n > seen && !peak.CompareAndSwap(seen, n); seen = peak.Load() {
			}
			delay := 80 * time.Millisecond
			if n > 2 {
				delay = 2 * timeout
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
			case <-timer.C:
				_, _ = io.WriteString(w, `{"score_kind":"equivalence_log_odds","results":[{"index":0,"relevance_score":2.0}]}`)
			}
		}))
		defer sidecar.Close()
		cache := &semanticCache{opts: SemanticOptions{Tuning: SemanticTuningOptions{
			Breaker: SemanticBreakerOptions{FailureThreshold: 2, Open: 30 * time.Millisecond},
		}}}
		service := SemanticServiceOptions{Endpoint: sidecar.URL, Timeout: timeout, Equivalence: true}
		if adaptive {
			service.adaptive = &semanticRerankLimiter{controller: newSemanticRerankAIMD(8, timeout)}
		}
		client := &http.Client{Timeout: timeout}
		ctx := cache.withRerankBreaker(t.Context())
		var stats observed
		for wave := range 5 {
			start := make(chan struct{})
			errs := make(chan error, 8)
			var group sync.WaitGroup
			for range 8 {
				group.Go(func() {
					<-start
					errs <- rerankWithClient(ctx, service, "query", []semanticCandidate{{}}, client)
				})
			}
			close(start)
			group.Wait()
			for range 8 {
				err := <-errs
				switch {
				case isSemanticTimeout(err):
					stats.timeouts++
				case errors.Is(err, errSemanticDependencyBusy):
					stats.busy++
				case err == nil || errors.Is(err, errSemanticRerankBreakerOpen):
				default:
					t.Fatalf("unexpected rerank result: %v", err)
				}
			}
			if blocked, _ := cache.rerankBreaker.snapshot(time.Now()); blocked {
				stats.opened++
			}
			if wave >= 2 {
				stats.postFaultPeak = max(stats.postFaultPeak, int(peak.Load()))
			}
			// Let a canceled HTTP handler drain and the fixed half-open and
			// AIMD cooldowns expire before dispatching the next wave.
			time.Sleep(70 * time.Millisecond)
			peak.Store(0)
		}
		if adaptive {
			stats.limit = service.adaptive.controller.limit
		}
		return stats
	}
	baseline, adaptive := run(false), run(true)
	t.Logf("baseline %+v, AIMD %+v", baseline, adaptive)
	if baseline.opened < 2 || adaptive.opened*2 > baseline.opened ||
		adaptive.timeouts*2 > baseline.timeouts || adaptive.postFaultPeak > 2 || adaptive.limit > 2 || adaptive.busy == 0 {
		t.Fatalf("fault injection did not show bounded concurrency and fewer breaker openings")
	}
}

func TestSemanticAIMDRecoversAdditivelyAndPoolSkipsSaturatedPeer(t *testing.T) {
	timeout := 100 * time.Millisecond
	a := newSemanticRerankAIMD(8, timeout)
	start := time.Unix(1, 0)
	finish := start.Add(timeout)
	a.complete(finish, start, 8, context.DeadlineExceeded)
	a.complete(finish, start, 7, context.DeadlineExceeded)
	if a.limit != 4 || a.allows(finish, 0) || a.timeouts <= .2 {
		t.Fatalf("timeout wave did not halve once and start a fast-reject cooldown: %+v", a)
	}
	for i := range 80 {
		start = start.Add(time.Second)
		before := a.limit
		a.complete(start.Add(20*time.Millisecond), start, before, nil)
		if (i < 8 && a.limit != 4) || a.limit < before || a.limit > before+1 {
			t.Fatalf("unsafe recovery at sample %d: %d -> %d", i, before, a.limit)
		}
	}
	if a.limit != 8 {
		t.Fatalf("healthy saturated reranker did not recover its limit: %d", a.limit)
	}
	service := SemanticServiceOptions{Timeout: timeout, Endpoints: []string{"http://localhost:1", "http://localhost:2"}}
	pool, err := newSemanticPool("reranker", service, SemanticBreakerOptions{FailureThreshold: 2}, newSemanticPoolMetrics())
	if err != nil {
		t.Fatal(err)
	}
	for i := range pool.nodes {
		pool.nodes[i].adaptive = newSemanticRerankAIMD(1, timeout)
	}
	first, second := pool.acquire(nil), pool.acquire(nil)
	if first.node == nil || second.node == nil || first.node == second.node {
		t.Fatal("pool did not route around the saturated peer")
	}
	service.pool = pool
	_, err = runSemanticPool(t.Context(), service, func(context.Context, SemanticServiceOptions) (bool, error) {
		t.Error("saturated pool attempted a network call")
		return false, nil
	})
	if !errors.Is(err, errSemanticDependencyBusy) {
		t.Fatalf("pool saturation was classified as a failure: %v", err)
	}
	pool.finish(first, nil)
	pool.finish(second, nil)
	if pool.blocked(time.Now()) || pool.saturated(time.Now()) {
		t.Fatal("returning capacity left the pool blocked")
	}
}
