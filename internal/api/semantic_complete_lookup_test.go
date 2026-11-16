package api

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
)

func TestSemanticCompleteLookupFinishesBeforeOrigin(t *testing.T) {
	for _, core := range []string{"legacy", "modular", "staged"} {
		for _, hit := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/hit=%t", core, hit), func(t *testing.T) {
				a := &overlapTestAdapter{started: make(chan struct{})}
				s, entered, release, output := overlapFixture(t, a, true, hit, func(opts *cache.Options) {
					opts.Semantic.CompleteLookup = true
					opts.Semantic.SyncBudget = 20 * time.Millisecond
				})
				cfg := s.cfg.Load().Cache.L3
				cfg.CompleteLookup, cfg.ExecutionCore = true, core
				cfg.SyncBudgetMS, cfg.QueryBudgetMS = 20, 40
				w, done := overlapRequest(s, context.Background())
				overlapSignal(t, entered)
				select {
				case <-a.started:
					t.Fatal("complete lookup dispatched origin before its verdict")
				case <-done:
					t.Fatal("handler completed before dependency verdict")
				case <-time.After(150 * time.Millisecond):
				}
				close(release)
				overlapSignal(t, done)
				wantCalls, wantBody := int64(1), "upstream"
				if hit {
					wantCalls, wantBody = 0, "cached"
				}
				if w.Code != 200 || a.calls.Load() != wantCalls || !strings.Contains(w.Body.String(), wantBody) {
					t.Fatalf("calls=%d code=%d body=%s log=%s", a.calls.Load(), w.Code, w.Body, output)
				}
				if !strings.Contains(output.String(), `"semantic_complete_lookup":true`) || !strings.Contains(output.String(), `"semantic_decision_complete":true`) {
					t.Fatalf("completed decision was not separately observable: %s", output)
				}
				overlapWork(t, s, 0)
			})
		}
	}
}

func TestSemanticCompleteLookupCompletesExactFlight(t *testing.T) {
	for _, mode := range []string{"hit", "miss", "dependency_error"} {
		t.Run(mode, func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{})}
			s, entered, release, _ := overlapFixture(t, a, true, mode != "miss", func(opts *cache.Options) {
				opts.Semantic.CompleteLookup = true
				if mode == "dependency_error" {
					opts.Semantic.Reranker.Model = "fixture-reranker-error"
				}
			})
			s.cfg.Load().Cache.L3.CompleteLookup = true
			first, firstDone := overlapRequest(s, context.Background())
			overlapSignal(t, entered)
			type reply struct {
				done <-chan struct{}
				body func() string
			}
			replies := []reply{{firstDone, func() string { return first.Body.String() }}}
			for range 5 {
				w, done := overlapRequest(s, context.Background())
				replies = append(replies, reply{done, func() string { return w.Body.String() }})
			}
			close(release)
			wantBody, wantCalls := "upstream", int64(1)
			if mode == "hit" {
				wantBody, wantCalls = "cached", 0
			}
			for _, r := range replies {
				overlapSignal(t, r.done)
				if !strings.Contains(r.body(), wantBody) {
					t.Fatalf("complete lookup failed an exact-flight waiter: %s", r.body())
				}
			}
			if a.calls.Load() != wantCalls {
				t.Fatalf("complete lookup dispatched %d origin requests, want %d", a.calls.Load(), wantCalls)
			}
			overlapWork(t, s, 0)
		})
	}
}

func TestSemanticCompleteLookupClientCancellationDoesNotStartOrigin(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, entered, _, output := overlapFixture(t, a, true, true, func(opts *cache.Options) {
		opts.Semantic.CompleteLookup = true
	})
	s.cfg.Load().Cache.L3.CompleteLookup = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, done := overlapRequest(s, ctx)
	overlapSignal(t, entered)
	cancel()
	overlapSignal(t, done)
	if a.calls.Load() != 0 || strings.Contains(output.String(), `"semantic_decision_complete":true`) {
		t.Fatalf("caller cancellation generated work or completed MISS: calls=%d log=%s", a.calls.Load(), output)
	}
	overlapWork(t, s, 0)
}

func TestSemanticCompleteLookupDependencyFailureFallsBackOnce(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, entered, release, output := overlapFixture(t, a, true, true, func(opts *cache.Options) {
		opts.Semantic.CompleteLookup = true
		opts.Semantic.Reranker.Model = "fixture-reranker-error"
	})
	s.cfg.Load().Cache.L3.CompleteLookup = true
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, entered)
	close(release)
	overlapSignal(t, done)
	if w.Code != 200 || a.calls.Load() != 1 || !strings.Contains(w.Body.String(), "upstream") {
		t.Fatalf("failure fallback did not complete exactly once: calls=%d code=%d body=%s", a.calls.Load(), w.Code, w.Body)
	}
	if !strings.Contains(output.String(), `"semantic_failure_open":true`) || !strings.Contains(output.String(), `"semantic_decision_complete":false`) {
		t.Fatalf("dependency failure was mislabeled complete MISS: %s", output)
	}
	overlapWork(t, s, 0)
}
