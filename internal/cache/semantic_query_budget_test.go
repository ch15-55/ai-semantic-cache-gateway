package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSemanticQueryBudgetDoesNotOpenDependencyBreaker(t *testing.T) {
	s := &semanticCache{opts: SemanticOptions{Tuning: DefaultSemanticTuning()}}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	for i := 0; i < s.opts.Tuning.Breaker.FailureThreshold; i++ {
		r := s.lookupFailure(ctx, context.DeadlineExceeded, "candidates")
		if !r.Failed || !r.TimedOut || r.Reason != "timeout" {
			t.Fatalf("query timeout accounting changed: %+v", r)
		}
	}
	if s.failures.Load() != int64(s.opts.Tuning.Breaker.FailureThreshold) || s.timeouts.Load() != s.failures.Load() || !s.breaker.allow(time.Now(), s.opts.Tuning.Breaker) {
		t.Fatal("local budget expiry opened the dependency breaker or lost timeout counts")
	}
}

func TestSemanticLiveQueryDependencyFailuresStillOpenBreaker(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, errors.New("embedding HTTP 503")} {
		s := &semanticCache{opts: SemanticOptions{Tuning: DefaultSemanticTuning()}}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		for i := 0; i < s.opts.Tuning.Breaker.FailureThreshold; i++ {
			if r := s.lookupFailure(ctx, err, "candidates"); !r.Failed {
				t.Fatalf("dependency failure was suppressed: %+v", r)
			}
		}
		cancel()
		if s.breaker.allow(time.Now(), s.opts.Tuning.Breaker) {
			t.Fatal("real dependency failures must still open the breaker")
		}
	}
}

func TestSemanticRetrievalBreakerRequiresTimeoutConfirmationFromNewWork(t *testing.T) {
	var breaker semanticBreaker
	opts := SemanticBreakerOptions{FailureThreshold: 2, Open: time.Minute}
	started := time.Now()
	firstTimeout := started.Add(160 * time.Millisecond)
	for i := range 32 {
		breaker.retrievalTimedOut(semanticEmbeddingStage, started.Add(time.Duration(i)*time.Millisecond),
			firstTimeout.Add(time.Duration(i)*time.Millisecond), opts)
	}
	if !breaker.allow(firstTimeout.Add(time.Second), opts) {
		t.Fatal("one overlapping batch must not confirm its own timeouts")
	}
	breaker.retrievalSucceeded(semanticVectorStage)
	breaker.retrievalTimedOut(semanticEmbeddingStage, firstTimeout.Add(time.Millisecond), firstTimeout.Add(200*time.Millisecond), opts)
	if breaker.allow(firstTimeout.Add(time.Second), opts) {
		t.Fatal("a timeout from new embedding work must confirm the stall despite another dependency's success")
	}
	breaker.reset()
	breaker.retrievalTimedOut(semanticEmbeddingStage, started, firstTimeout, opts)
	if !breaker.allow(firstTimeout.Add(time.Second), opts) {
		t.Fatal("reset must clear the earlier timeout evidence")
	}
}
