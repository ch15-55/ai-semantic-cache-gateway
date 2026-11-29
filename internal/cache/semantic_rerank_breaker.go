package cache

import (
	"context"
	"errors"
	"sync"
	"time"
)

var errSemanticRerankBreakerOpen = errors.New("semantic reranker breaker open")

type semanticRerankBreakerKey struct{}

type semanticRerankBreaker struct {
	mu           sync.Mutex
	generation   uint64
	failures     int
	timeouts     int64
	openedUntil  time.Time
	coolingUntil time.Time
	probing      bool
}

func (s *semanticCache) withRerankBreaker(ctx context.Context) context.Context {
	return context.WithValue(ctx, semanticRerankBreakerKey{}, s)
}

func (b *semanticRerankBreaker) blocked(now time.Time) bool {
	blocked, _ := b.snapshot(now)
	return blocked
}

func (b *semanticRerankBreaker) snapshot(now time.Time) (bool, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.probing || now.Before(b.openedUntil) || now.Before(b.coolingUntil), b.timeouts
}

func (b *semanticRerankBreaker) begin(now time.Time) (uint64, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.probing || now.Before(b.openedUntil) || now.Before(b.coolingUntil) {
		return 0, false, errSemanticRerankBreakerOpen
	}
	b.coolingUntil = time.Time{}
	b.probing = !b.openedUntil.IsZero()
	return b.generation, b.probing, nil
}

func (b *semanticRerankBreaker) finish(generation uint64, probe bool, drainWindow time.Duration, opts SemanticBreakerOptions, now time.Time, ctx context.Context, err error) {
	timedOut := isSemanticTimeout(err) || errors.Is(context.Cause(ctx), context.DeadlineExceeded)
	canceled := errors.Is(err, context.Canceled)
	b.mu.Lock()
	defer b.mu.Unlock()
	if drainWindow > 0 && err != nil && (timedOut || canceled) {
		// A canceled encoder batch can outlive its HTTP call. Preserve the
		// short dispatch embargo across Reset without a timer per batch.
		until := now.Add(drainWindow)
		if until.After(b.coolingUntil) {
			b.coolingUntil = until
		}
	}
	if generation != b.generation {
		return
	}
	if timedOut && err != nil {
		b.timeouts++
	}
	if probe {
		b.probing = false
	}
	if err == nil {
		if probe {
			b.openedUntil = time.Time{}
		}
		if b.openedUntil.IsZero() {
			b.failures = 0
		}
		return
	}
	if (canceled && !timedOut) || opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return
	}
	b.failures = min(b.failures+1, opts.FailureThreshold)
	if b.failures == opts.FailureThreshold || probe {
		b.openedUntil = now.Add(opts.Open)
	}
}

func (b *semanticRerankBreaker) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.generation++
	b.failures = 0
	b.timeouts = 0
	b.openedUntil = time.Time{}
	b.probing = false
}
