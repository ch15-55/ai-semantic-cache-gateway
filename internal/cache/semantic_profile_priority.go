package cache

import (
	"context"
	"errors"
	"time"
)

type semanticProfileEmbeddingKey struct{}

var errSemanticProfileEmbeddingDeferred = errors.New("profile embedding deferred for lookup")

var semanticStage2Clock = time.Now()

// Zero denotes no activity; other values are monotonic nanoseconds since the
// process-local clock origin. CAS prevents concurrent releases moving it back.
func (s *semanticCache) recordStage2Activity() {
	stamp := time.Since(semanticStage2Clock).Nanoseconds() + 1
	for last := s.stage2LastActivity.Load(); last < stamp; last = s.stage2LastActivity.Load() {
		if s.stage2LastActivity.CompareAndSwap(last, stamp) {
			return
		}
	}
}

func (s *semanticCache) profileIdleDelay() time.Duration {
	if len(s.sem) > 0 {
		return s.opts.QueryBudget
	}
	last := s.stage2LastActivity.Load()
	if last == 0 {
		return 0
	}
	return s.opts.QueryBudget - (time.Since(semanticStage2Clock) - time.Duration(last-1))
}

// Prefer a quiet query window, but do not starve learning under steady traffic.
// Pace learning under steady traffic by the index freshness interval. Use a
// spare dependency slot without queueing ahead of
// queries. The single profile worker holds that slot until the task completes.
func (s *semanticCache) acquireProfileWork(ctx context.Context, refresh ...<-chan time.Time) (func(), bool) {
	return s.acquireProfileWorkObserved(ctx, false, refresh...)
}

func (s *semanticCache) acquireProfileWorkObserved(ctx context.Context, observed bool, refresh ...<-chan time.Time) (func(), bool) {
	return s.acquireProfileWorkObservedSince(ctx, observed, time.Now(), refresh...)
}

func (s *semanticCache) acquireProfileWorkForDrain(ctx context.Context, observed bool) (func(), bool) {
	var counter *semanticSlotCounter
	if observed && s.sem != nil {
		counter = s.slotObservations.acquireCall(semanticSlotProfile)
	}
	return s.acquireProfileWorkSlotForDrain(ctx, counter)
}

func (s *semanticCache) acquireProfileWorkSlotForDrain(ctx context.Context, counter *semanticSlotCounter) (func(), bool) {
	if ctx.Err() != nil || !s.isDraining() {
		return nil, false
	}
	if s.sem == nil {
		if !s.beginSemanticProfileWork(true) {
			return nil, false
		}
		return s.endSemanticWork, true
	}
	select {
	case <-ctx.Done():
		return nil, false
	case s.sem <- struct{}{}:
		release := semanticObservedSlotRelease(func() { <-s.sem }, counter)
		if ctx.Err() != nil || !s.beginSemanticProfileWork(true) {
			release()
			return nil, false
		}
		return func() { defer s.endSemanticWork(); release() }, true
	}
}

// A nonempty backlog shares its first wait window; foreground activity must
// not impose the full maximum deferral again on every already-pending task.
func (s *semanticCache) acquireProfileWorkObservedSince(ctx context.Context, observed bool, started time.Time, refresh ...<-chan time.Time) (func(), bool) {
	var counter *semanticSlotCounter
	if observed && s.sem != nil {
		counter = s.slotObservations.acquireCall(semanticSlotProfile)
	}
	quiesce := s.semanticQuiesceSignal()
	maxDefer := s.opts.QueryBudget
	if s.opts.Stage1.stage1Enabled() && s.opts.Stage1.IndexRefresh > maxDefer {
		maxDefer = s.opts.Stage1.IndexRefresh
	}
	var refreshTick <-chan time.Time
	if len(refresh) > 0 {
		refreshTick = refresh[0]
	}
	for {
		if ctx.Err() != nil {
			return nil, false
		}
		select {
		case <-quiesce:
			if s.isDraining() {
				return s.acquireProfileWorkSlotForDrain(ctx, counter)
			}
			return nil, false
		default:
		}
		delay := s.profileIdleDelay()
		remaining := maxDefer - time.Since(started)
		if delay <= 0 || remaining <= 0 {
			if s.sem == nil {
				if !s.beginSemanticProfileWork(false) {
					if s.isDraining() {
						return s.acquireProfileWorkSlotForDrain(ctx, counter)
					}
					return nil, false
				}
				return s.endSemanticWork, true
			}
			// Leave a spare slot for foreground retrieval. Check again after
			// acquisition in case a query arrived during the nonblocking send.
			if cap(s.sem) == 1 || cap(s.sem)-len(s.sem) > 1 {
				select {
				case s.sem <- struct{}{}:
					release := semanticObservedSlotRelease(func() { <-s.sem }, counter)
					if ctx.Err() != nil {
						release()
						return nil, false
					}
					if cap(s.sem) == 1 || len(s.sem) < cap(s.sem) {
						if !s.beginSemanticProfileWork(false) {
							if s.isDraining() && s.beginSemanticProfileWork(true) {
								return func() { defer s.endSemanticWork(); release() }, true
							}
							release()
							return nil, false
						}
						return func() { defer s.endSemanticWork(); release() }, true
					}
					release()
				default:
				}
			}
			delay = s.opts.Tuning.AcquireTimeout
		}
		if remaining > 0 && delay > remaining {
			delay = remaining
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false
		case <-quiesce:
			timer.Stop()
			if s.isDraining() {
				return s.acquireProfileWorkSlotForDrain(ctx, counter)
			}
			return nil, false
		case <-timer.C:
		case <-refreshTick:
			timer.Stop()
			if !s.doSemanticWork(func() { s.warmIndex(ctx) }) {
				if s.isDraining() {
					return s.acquireProfileWorkSlotForDrain(ctx, counter)
				}
				return nil, false
			}
		}
	}
}
