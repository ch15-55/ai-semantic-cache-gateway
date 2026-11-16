package cache

import (
	"context"
	"sync"
	"time"
)

// Zero in the public config selects this bounded default. Actual dependency
// concurrency remains independently controlled by MaxConcurrentQueries.
const defaultCompleteLookupMaxWorkflows = 64

func (o SemanticOptions) completeWorkflowLimit() int {
	if o.CompleteLookupMaxWorkflows > 0 {
		return o.CompleteLookupMaxWorkflows
	}
	return defaultCompleteLookupMaxWorkflows
}

// Every caller consumes one ticket, even when its model work shares a flight.
// Full admission never blocks or starts another goroutine. Only ticket holders
// may wait for actual workers, bounding the additional retained L3 inputs.
type semanticCompleteWorkflow struct{ cancel context.CancelFunc }

func (s *semanticCache) initCompleteWorkflows() {
	s.completeWorkflowOnce.Do(func() {
		s.completeWorkflows = make(chan struct{}, s.opts.completeWorkflowLimit())
	})
}

func (s *semanticCache) acquireCompleteWorkflow(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	select {
	case <-s.semanticQuiesceSignal():
		return ctx, nil, context.Canceled
	default:
	}
	s.initCompleteWorkflows()
	s.completeWorkflowMu.Lock()
	if s.completeWorkflowClosed || s.completeWorkflowPauses > 0 {
		s.completeWorkflowMu.Unlock()
		return ctx, nil, context.Canceled
	}
	select {
	case s.completeWorkflows <- struct{}{}:
		child, cancel := context.WithCancel(ctx)
		call := &semanticCompleteWorkflow{cancel: cancel}
		if s.completeWorkflowCalls == nil {
			s.completeWorkflowCalls = make(map[*semanticCompleteWorkflow]struct{})
		}
		s.completeWorkflowCalls[call] = struct{}{}
		s.completeWorkflowMu.Unlock()
		var once sync.Once
		release := func() {
			once.Do(func() {
				cancel()
				s.completeWorkflowMu.Lock()
				delete(s.completeWorkflowCalls, call)
				<-s.completeWorkflows
				s.completeWorkflowMu.Unlock()
			})
		}
		if err := child.Err(); err != nil {
			release()
			return child, nil, err
		}
		return child, release, nil
	default:
		s.completeWorkflowMu.Unlock()
		return ctx, nil, errSemanticDependencyBusy
	}
}

// Reset/close cancel admitted readers before waiting for any lifecycle writer
// lock. Otherwise a reader waiting for model admission can prevent the reset
// that would cancel its shared worker. Concurrent resets keep admission paused
// until every reset finishes; shutdown never resumes it.
func (s *semanticCache) cancelCompleteWorkflows(shutdown bool) func() {
	if !s.opts.CompleteLookup {
		return func() {}
	}
	s.completeWorkflowMu.Lock()
	if shutdown {
		s.completeWorkflowClosed = true
	} else {
		s.completeWorkflowPauses++
	}
	cancels := make([]context.CancelFunc, 0, len(s.completeWorkflowCalls))
	for call := range s.completeWorkflowCalls {
		cancels = append(cancels, call.cancel)
	}
	s.completeWorkflowMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if !shutdown {
				s.completeWorkflowMu.Lock()
				s.completeWorkflowPauses--
				s.completeWorkflowMu.Unlock()
			}
		})
	}
}

// Complete-mode workers may wait for their bounded actual worker slot without
// consuming service I/O time. The HTTP client's unchanged service timeout
// starts at the real RPC; last-waiter/reset ownership still cancels this context.
func (o SemanticOptions) modelWorkContext(ctx context.Context, legacyBudget time.Duration) (context.Context, context.CancelFunc) {
	if o.CompleteLookup {
		return context.WithCancel(context.WithoutCancel(ctx))
	}
	return context.WithTimeout(context.WithoutCancel(ctx), legacyBudget)
}

func (o SemanticOptions) lookupQueryBudget() time.Duration {
	if o.CompleteLookup {
		return 0
	}
	return o.QueryBudget
}

func (o SemanticOptions) lookupSyncBudget() time.Duration {
	if o.CompleteLookup {
		return 0
	}
	return o.SyncBudget
}

// Shared work always needs its own cancellation, including when it has no
// performance deadline: the last waiter, reset and shutdown still own it.
func semanticWorkContext(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget > 0 {
		return context.WithTimeout(parent, budget)
	}
	return context.WithCancel(parent)
}
