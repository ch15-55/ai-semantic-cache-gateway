package cache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticProfileScopedRefreshLeavesOtherFencesRunning(t *testing.T) {
	for _, field := range []string{"tenant", "model", "revision", "knowledge", "constraint", "extra", "prompt"} {
		t.Run(field, func(t *testing.T) {
			s := newSemanticSearchTestService(t)
			q := semanticEmbeddingTestQuery()
			result := startSemanticProfileFlight(s, context.Background())
			request := s.next(t)
			for i := 0; i < 32; i++ {
				changed := q
				switch field {
				case "tenant":
					changed.TenantScope += "other"
				case "model":
					changed.ModelScope += "other"
				case "revision":
					changed.RevisionScope += "other"
				case "knowledge":
					changed.KnowledgeScope += "other"
				case "constraint":
					changed.ConstraintScope += "other"
				case "extra":
					changed.ExtraScope += "other"
				case "prompt":
					changed.PromptScope += "other"
				}
				s.cache.searchFlights.refreshProfileEntry(i%2 == 0, changed)
			}
			close(request.release)
			if got := awaitSemanticSearchTest(t, result); got.err != nil || len(got.result.Items) != 1 || s.calls.Load() != 1 {
				t.Fatalf("unrelated publication interrupted retrieval: %+v calls=%d", got, s.calls.Load())
			}
			assertSemanticSearchDeliveriesEmpty(t, s)
		})
	}
}

func TestSemanticProfileScopedRefreshRejectsSameFence(t *testing.T) {
	for _, graceful := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "retire"}[graceful], func(t *testing.T) {
			s := newSemanticSearchTestService(t)
			old := startSemanticProfileFlight(s, context.Background())
			oldRequest := s.next(t)
			entry := semanticEmbeddingTestQuery()
			entry.Question = "another question within the same retrieval fence"
			s.cache.searchFlights.refreshProfileEntry(graceful, entry)
			fresh := startSemanticProfileFlight(s, context.Background())
			freshRequest := s.next(t)
			if graceful {
				select {
				case <-oldRequest.canceled:
					t.Fatal("graceful refresh canceled HTTP work")
				default:
				}
				close(oldRequest.release)
			} else {
				select {
				case <-oldRequest.canceled:
				case <-time.After(time.Second):
					t.Fatal("same-fence work was not canceled")
				}
			}
			if got := awaitSemanticSearchTest(t, old); !errors.Is(got.err, errSemanticSearchRefresh) || len(got.result.Items) != 0 {
				t.Fatalf("old result escaped after same-fence publication: %+v", got)
			}
			close(freshRequest.release)
			if got := awaitSemanticSearchTest(t, fresh); got.err != nil || len(got.result.Items) != 1 || s.calls.Load() != 2 {
				t.Fatalf("new work was joined or removed by an old caller: %+v", got)
			}
			assertSemanticSearchDeliveriesEmpty(t, s)
		})
	}
}

// Pause a real caller after HTTP work finishes but before it checks freshness.
type semanticPausedDeliveryContext struct {
	context.Context
	calls   atomic.Int32
	arrived chan struct{}
	resume  chan struct{}
}

func (c *semanticPausedDeliveryContext) Err() error {
	if c.calls.Add(1) == 2 {
		close(c.arrived)
		<-c.resume
	}
	return c.Context.Err()
}

func TestSemanticProfileScopedRefreshChecksCompletedDelivery(t *testing.T) {
	s := newSemanticSearchTestService(t)
	ctx := &semanticPausedDeliveryContext{Context: context.Background(), arrived: make(chan struct{}), resume: make(chan struct{})}
	defer close(ctx.resume)
	old := startSemanticProfileFlight(s, ctx)
	close(s.next(t).release)
	select {
	case <-ctx.arrived:
	case <-time.After(time.Second):
		t.Fatal("completed search did not reach delivery")
	}
	s.cache.searchFlights.refreshProfileEntry(false, semanticEmbeddingTestQuery())
	fresh := startSemanticProfileFlight(s, context.Background())
	freshRequest := s.next(t)
	ctx.resume <- struct{}{}
	if got := awaitSemanticSearchTest(t, old); !errors.Is(got.err, errSemanticSearchRefresh) || len(got.result.Items) != 0 {
		t.Fatalf("completed stale candidates escaped: %+v", got)
	}
	close(freshRequest.release)
	if got := awaitSemanticSearchTest(t, fresh); got.err != nil || len(got.result.Items) != 1 || s.calls.Load() != 2 {
		t.Fatalf("completed result was memoized or fresh work was removed: %+v", got)
	}
	assertSemanticSearchDeliveriesEmpty(t, s)
}

func assertSemanticSearchDeliveriesEmpty(t *testing.T, s *semanticSearchTestService) {
	t.Helper()
	s.cache.searchFlights.mu.Lock()
	defer s.cache.searchFlights.mu.Unlock()
	if len(s.cache.searchFlights.deliveries) != 0 || len(s.cache.searchFlights.flights) != 0 || len(s.cache.searchFlights.retired) != 0 {
		t.Fatal("completed callers retained search state")
	}
}
