package cache

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	errSemanticDependencyBusy = errors.New("semantic dependency admission busy")
	errSemanticRerankBudget   = fmt.Errorf("insufficient query budget for rerank: %w", errSemanticSharedBudget)
)

type semanticDependencyAdmission func(context.Context) (func(), error)

// Remote lookups share external workers, not decisions. Charge the semaphore
// only to actual embedding/search/rerank work, never to its waiting callers.
func (s *semanticCache) admitSemanticLookup(ctx context.Context, query ...semanticEntry) (func(), bool) {
	return s.admitSemanticLookupObserved(ctx, nil, query...)
}

func (s *semanticCache) admitSemanticLookupObserved(ctx context.Context, observation *SemanticAdmissionObservation, query ...semanticEntry) (func(), bool) {
	return s.admitSemanticLookupWorkflowObserved(ctx, observation, nil, nil, query...)
}

func (s *semanticCache) admitSemanticLookupWorkflowObserved(ctx context.Context, observation *SemanticAdmissionObservation, workflow *SemanticWorkflowObservation, pool *SemanticPoolObservation, query ...semanticEntry) (func(), bool) {
	_, qdrant := s.store.(*qdrantSemanticStore)
	_, redis := s.store.(*redisSemanticStore)
	if !qdrant && !redis {
		return s.admitStage2Observed(ctx, observation)
	}
	if !s.stage2AllowedObserved(ctx, observation) {
		return nil, false
	}
	if len(query) > 0 {
		capacity := cap(s.sem)
		memo := s.embeddingFlights.cached(s.opts, query[0])
		if workflow != nil {
			workflow.MemoChecked, workflow.MemoHit = true, memo
		}
		if memo || redis {
			// Completed model work needs no embedding slot. Keep hot retrieval
			// and independently gated Redis workflows bounded separately from
			// the actual dependency workers.
			capacity = max(capacity, s.opts.ProfileQueueCapacity)
		}
		if s.opts.CompleteLookup {
			// The outer complete-workflow tickets already count every caller.
			capacity = s.opts.completeWorkflowLimit()
		}
		release, ok := s.workflowAdmission.acquireObserved(ctx, query[0], capacity, observation, workflow)
		if pool != nil {
			*pool = semanticPoolObservation(s.sem, s.dependencyContinuations.Load())
		}
		if !ok {
			if ctx.Err() != nil {
				s.skips.budget.Add(1)
			} else {
				s.skips.busy.Add(1)
			}
			return nil, false
		}
		s.recordStage2Activity()
		return func() { release(); s.recordStage2Activity() }, true
	}
	s.recordStage2Activity()
	return s.recordStage2Activity, true
}

func (s *semanticCache) dependencyAdmission() semanticDependencyAdmission {
	return s.foregroundDependencyAdmission(true)
}

// Reranker slots count documents, corresponding to the native sequence slots.
// A single admitting batch prevents partial reservations from deadlocking.
func (s *semanticCache) rerankAdmission(documents int) semanticDependencyAdmission {
	next := s.dependencyAdmission()
	if _, redis := s.store.(*redisSemanticStore); redis {
		next = nil
		if s.rerankSem != nil {
			next = s.separateDependencyAdmission(s.rerankSem, semanticSlotContinuation)
		}
	}
	if s.rerankSlots == nil {
		return next
	}
	return func(ctx context.Context) (func(), error) {
		if err := ctx.Err(); err != nil {
			semanticObserveGate(ctx, semanticObservedContext(ctx))
			return nil, err
		}
		s.rerankWaiters.Add(1)
		defer func() {
			semanticObservePool(ctx, s.rerankSlots, s.rerankWaiters.Load())
			s.rerankWaiters.Add(-1)
		}()
		if documents > cap(s.rerankSlots) {
			return nil, errSemanticDependencyBusy
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case s.rerankQueue <- struct{}{}:
		}

		held := 0
		release := func() {
			for i := 0; i < held; i++ {
				<-s.rerankSlots
			}
		}
		for held < documents && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case s.rerankSlots <- struct{}{}:
				held++
			}
		}
		<-s.rerankQueue
		if err := ctx.Err(); err != nil {
			release()
			semanticObserveGate(ctx, semanticObservedContext(ctx))
			return nil, err
		}
		if next == nil {
			return release, nil
		}
		downstream, err := next(ctx)
		if err != nil {
			release()
			return nil, err
		}
		return func() {
			downstream()
			release()
		}, nil
	}
}

// Dense reads use their own bounded pool only when explicitly configured.
// Their wait consumes the same query deadline; model workers keep their gate.
func (s *semanticCache) vectorSearchAdmission() semanticDependencyAdmission {
	if s.vectorSem == nil {
		return s.dependencyAdmission()
	}
	return s.separateDependencyAdmission(s.vectorSem, semanticSlotVector)
}

func (s *semanticCache) separateDependencyAdmission(slots chan struct{}, class int) semanticDependencyAdmission {
	return func(ctx context.Context) (func(), error) {
		s.observeSlotCall(ctx, class)
		release, ok := s.acquireStage2SlotObserved(ctx, false, slots, s.opts.lookupQueryBudgetFor(ctx), nil, s.opts.CompleteLookup)
		if ok {
			return release, nil
		}
		if err := ctx.Err(); err != nil {
			semanticObserveGate(ctx, semanticObservedContext(ctx))
			return nil, err
		}
		if s.opts.CompleteLookup {
			return nil, context.Canceled // shutdown ended the bounded wait
		}
		semanticObserveGate(ctx, "acquire_timeout")
		return nil, errSemanticDependencyBusy
	}
}

func (s *semanticCache) embeddingDependencyAdmission() semanticDependencyAdmission {
	return s.foregroundDependencyAdmission(false)
}

func (s *semanticCache) foregroundDependencyAdmission(continuation bool) semanticDependencyAdmission {
	// Standalone store/flight helpers have no configured admission semaphore.
	if s.sem == nil {
		return nil
	}
	_, qdrant := s.store.(*qdrantSemanticStore)
	_, redis := s.store.(*redisSemanticStore)
	if !qdrant && !redis {
		return nil
	}
	return func(ctx context.Context) (func(), error) {
		class := semanticSlotEmbedding
		if continuation {
			class = semanticSlotContinuation
		}
		s.observeSlotCall(ctx, class)
		if ctx.Err() != nil {
			semanticObserveGate(ctx, semanticObservedContext(ctx))
			return nil, ctx.Err()
		}
		if continuation {
			s.dependencyContinuations.Add(1)
			defer s.dependencyContinuations.Add(-1)
			defer func() { semanticObservePool(ctx, s.sem, s.dependencyContinuations.Load()) }()
		}
		if s.opts.CompleteLookup {
			release, ok := s.acquireStage2SlotObserved(ctx, false, s.sem, 0, nil, true)
			if ok {
				return release, nil
			}
			if err := ctx.Err(); err != nil {
				semanticObserveGate(ctx, semanticObservedContext(ctx))
				return nil, err
			}
			semanticObserveGate(ctx, "shutdown")
			return nil, context.Canceled
		}
		if !continuation && !redis {
			// Never enqueue new embedding ahead of a retrieval continuation.
			// Shared waiters reuse the existing worker without entering here.
			if s.dependencyContinuations.Load() > 0 {
				semanticObserveGate(ctx, "continuation_waiting")
				return nil, errSemanticDependencyBusy
			}
			select {
			case s.sem <- struct{}{}:
				release := semanticObservedContextSlotRelease(ctx, func() { s.recordStage2Activity(); <-s.sem })
				if err := ctx.Err(); err != nil {
					release()
					semanticObserveGate(ctx, semanticObservedContext(ctx))
					return nil, err
				}
				if s.dependencyContinuations.Load() > 0 {
					release()
					semanticObserveGate(ctx, "priority_race")
					return nil, errSemanticDependencyBusy
				}
				s.recordStage2Activity()
				return release, nil
			default:
				semanticObserveGate(ctx, "pool_full")
				return nil, errSemanticDependencyBusy
			}
		}
		release, ok := s.acquireStage2(ctx, false)
		if ok {
			return release, nil
		}
		if ctx.Err() != nil {
			semanticObserveGate(ctx, semanticObservedContext(ctx))
			return nil, ctx.Err()
		}
		semanticObserveGate(ctx, "acquire_timeout")
		return nil, errSemanticDependencyBusy
	}
}

// Optional prediction never queues ahead of real retrieval. At least half of
// the configured dependency capacity stays available to foreground work.
func (s *semanticCache) speculativeDependencyAdmission() semanticDependencyAdmission {
	slots := s.sem
	switch s.store.(type) {
	case *qdrantSemanticStore:
	case *redisSemanticStore:
		slots = s.rerankSem
	default:
		return nil
	}
	if slots == nil {
		return nil
	}
	return func(ctx context.Context) (func(), error) {
		s.observeSlotCall(ctx, semanticSlotSpeculation)
		defer func() { semanticObservePool(ctx, slots, s.dependencyContinuations.Load()) }()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case slots <- struct{}{}:
			release := semanticObservedContextSlotRelease(ctx, func() { s.recordStage2Activity(); <-slots })
			if len(slots) > cap(slots)/2 {
				release()
				return nil, errSemanticDependencyBusy
			}
			if err := ctx.Err(); err != nil {
				release()
				return nil, err
			}
			s.recordStage2Activity()
			return release, nil
		default:
			return nil, errSemanticDependencyBusy
		}
	}
}

func acquireSemanticDependency(ctx context.Context, admission []semanticDependencyAdmission) (release func(), resultErr error) {
	w := semanticWorkObserver(ctx)
	if w != nil {
		started := time.Now()
		defer func() {
			w.phase.GateWait = semanticObservedSince(started)
			if len(admission) == 0 || admission[0] == nil {
				w.phase.Gate, w.phase.GateWait = "not_required", SemanticObservedDuration{}
				return
			}
			if w.phase.Gate == "" {
				w.phase.Gate = "acquired"
				if errors.Is(resultErr, errSemanticDependencyBusy) {
					w.phase.Gate = "busy_unclassified"
				} else if resultErr != nil {
					w.phase.Gate = "error"
				}
				w.phase.Remaining = semanticObservedRemaining(ctx)
			}
		}()
	}
	if ctx.Err() != nil {
		semanticObserveGate(ctx, semanticObservedContext(ctx))
		return nil, ctx.Err()
	}
	if len(admission) > 0 && admission[0] != nil {
		return admission[0](ctx)
	}
	return func() {}, nil
}

func admittedSemanticRerank(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, admission ...semanticDependencyAdmission) error {
	if len(candidates) == 0 {
		return nil
	}
	if cache, _ := ctx.Value(semanticRerankBreakerKey{}).(*semanticCache); cache != nil && cache.rerankerBlocked() {
		semanticObserveGate(ctx, "reranker_breaker_open")
		return errSemanticRerankBreakerOpen
	}
	now := time.Now()
	if pool, limiter := opts.Reranker.pool, opts.Reranker.adaptive; (pool != nil && pool.saturated(now)) || (limiter != nil && limiter.saturated(now)) {
		semanticObserveGate(ctx, "reranker_adaptive_busy")
		return errSemanticDependencyBusy
	}
	minimum := opts.Reranker.MinRPCBudget
	queueCtx := ctx
	deadline, hasDeadline := ctx.Deadline()
	var queueDeadline time.Time
	if hasDeadline && minimum > 0 {
		if err := semanticRerankBudgetError(ctx, minimum); err != nil {
			return err
		}
		queueDeadline = deadline.Add(-minimum)
	}
	waitLimited := false
	if wait := opts.Reranker.MaxQueueWait; wait > 0 {
		waitDeadline := time.Now().Add(wait)
		if !hasDeadline || waitDeadline.Before(deadline.Add(-minimum)) {
			queueDeadline, waitLimited = waitDeadline, true
		}
	}
	if !queueDeadline.IsZero() {
		var cancel context.CancelFunc
		queueCtx, cancel = context.WithDeadline(ctx, queueDeadline)
		defer cancel()
	}
	release, err := acquireSemanticDependency(queueCtx, admission)
	if err != nil {
		if budgetErr := semanticRerankBudgetError(ctx, minimum); budgetErr != nil {
			return budgetErr
		}
		if waitLimited && errors.Is(err, context.DeadlineExceeded) && queueCtx.Err() == context.DeadlineExceeded {
			semanticObserveGate(ctx, "rerank_queue_wait")
			return errSemanticDependencyBusy
		}
		return err
	}
	defer release()
	if err := semanticRerankBudgetError(ctx, minimum); err != nil {
		return err
	}
	if w := semanticWorkObserver(ctx); w != nil {
		started := time.Now()
		defer func() { w.phase.Work = semanticObservedSince(started) }()
	}
	return rerank(ctx, opts.Reranker, query, candidates)
}

func semanticRerankBudgetError(ctx context.Context, minimum time.Duration) error {
	if err := ctx.Err(); err != nil {
		semanticObserveGate(ctx, semanticObservedContext(ctx))
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && minimum > 0 && time.Until(deadline) <= minimum {
		semanticObserveGate(ctx, "insufficient_rpc_budget")
		return errSemanticRerankBudget
	}
	return nil
}

func admittedSemanticSearch(ctx context.Context, store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string, admission ...semanticDependencyAdmission) (semanticSearchOutcome, error) {
	release, err := acquireSemanticDependency(ctx, admission)
	if err != nil {
		return semanticSearchOutcome{}, err
	}
	defer release()
	if w := semanticWorkObserver(ctx); w != nil {
		started := time.Now()
		defer func() { w.phase.Work = semanticObservedSince(started) }()
	}
	return store.search(ctx, q, vector, limit, ids)
}
