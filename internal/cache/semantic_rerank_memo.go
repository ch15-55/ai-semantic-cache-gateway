package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"math"
	"sync"
	"time"
)

// semanticRerankMemo keeps only exact model-input digests and immutable scores.
// It never provides a candidate or an answer: lookup still confirms both through
// the vector store and applies every semantic acceptance gate.
type semanticRerankMemo struct {
	mu         sync.Mutex
	stats      semanticMemoCounters
	entries    map[[sha256.Size]byte]*list.Element
	order      *list.List
	generation uint64
	flights    map[[sha256.Size]byte]*semanticRerankFlight
}

// prime runs synchronously in an already admitted profile worker. It must not
// create a detached flight that can outlive that worker's dependency slot.
func (m *semanticRerankMemo) prime(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, admission ...semanticDependencyAdmission) error {
	if opts.CanonicalRerankOrder {
		ordered, order := semanticCanonicalRerankCandidates(candidates)
		opts.CanonicalRerankOrder = false
		err := m.prime(ctx, opts, query, ordered, admission...)
		semanticRestoreRerankScores(candidates, ordered, order)
		return err
	}
	m.mu.Lock()
	generation := m.generation
	m.mu.Unlock()
	return m.runDirect(ctx, opts, query, candidates, semanticRerankMemoKey(opts.Reranker, query, candidates), generation, admission...)
}

type semanticRerankWaiter struct{ ctx context.Context }

type semanticRerankFlight struct {
	done        chan struct{}
	cancel      context.CancelCauseFunc
	waiters     map[*semanticRerankWaiter]struct{}
	scores      []semanticRerankMemoScore
	err         error
	observation *semanticWorkObservation
}

type semanticRerankMemoEntry struct {
	key       [sha256.Size]byte
	scores    []semanticRerankMemoScore
	expiresAt time.Time
}

type semanticRerankMemoScore struct {
	logit  float64
	rerank float64
}

func (m *semanticRerankMemo) run(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, admission ...semanticDependencyAdmission) error {
	return m.runObserved(ctx, opts, query, candidates, nil, admission...)
}

func (m *semanticRerankMemo) runObserved(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, observation *SemanticDependencyObservation, admission ...semanticDependencyAdmission) (resultErr error) {
	return m.runPoolObserved(ctx, opts, query, candidates, observation, nil, admission...)
}

func (m *semanticRerankMemo) runPoolObserved(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, observation *SemanticDependencyObservation, pool *SemanticPoolObservation, admission ...semanticDependencyAdmission) (resultErr error) {
	if opts.CanonicalRerankOrder {
		ordered, order := semanticCanonicalRerankCandidates(candidates)
		opts.CanonicalRerankOrder = false
		err := m.runPoolObserved(ctx, opts, query, ordered, observation, pool, admission...)
		semanticRestoreRerankScores(candidates, ordered, order)
		return err
	}
	if observation != nil {
		*observation = SemanticDependencyObservation{}
		defer func() { semanticObserveStatus(observation, resultErr) }()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if opts.ProfileQueueCapacity <= 0 || opts.TTL <= 0 || len(candidates) == 0 {
		if observation != nil {
			observation.Mode = "direct"
		}
		var worker *semanticWorkObservation
		ctx, worker = semanticObserveWork(ctx, observation != nil)
		defer semanticCopyWork(observation, worker, pool)
		return admittedSemanticRerank(ctx, opts, query, candidates, admission...)
	}
	key := semanticRerankMemoKey(opts.Reranker, query, candidates)
	m.mu.Lock()
	generation := m.generation
	if element, ok := m.entries[key]; ok {
		entry := element.Value.(semanticRerankMemoEntry)
		if time.Now().Before(entry.expiresAt) && len(entry.scores) == len(candidates) {
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return err
			}
			m.order.MoveToFront(element)
			m.stats.hits.Add(1)
			for i, score := range entry.scores {
				candidates[i].logit, candidates[i].rerank = score.logit, score.rerank
			}
			m.mu.Unlock()
			if observation != nil {
				observation.Mode, observation.RPCObserved = "memo", true
			}
			return nil
		}
		m.order.Remove(element)
		delete(m.entries, key)
		m.stats.ttlEvictions.Add(1)
	}
	m.stats.misses.Add(1)
	budget := opts.lookupQueryBudgetFor(ctx)
	// The bounded document queue waits within the query budget. The HTTP
	// client starts the service timeout only once the worker has its slots.
	if opts.Reranker.MaxConcurrentDocuments == 0 && opts.Reranker.Timeout > 0 && (budget <= 0 || opts.Reranker.Timeout < budget) {
		budget = opts.Reranker.Timeout
	}
	call := m.flights[key]
	if call != nil {
		m.stats.joins.Add(1)
	}
	if call == nil && (budget <= 0 || len(m.flights) >= opts.ProfileQueueCapacity) {
		m.mu.Unlock()
		if observation != nil {
			observation.Mode = "direct"
		}
		var worker *semanticWorkObservation
		ctx, worker = semanticObserveWork(ctx, observation != nil)
		defer semanticCopyWork(observation, worker, pool)
		return m.runDirect(ctx, opts, query, candidates, key, generation, admission...)
	}
	waiter := &semanticRerankWaiter{ctx: ctx}
	var workCtx context.Context
	var work []semanticCandidate
	if call == nil {
		var cancel context.CancelFunc
		if opts.Reranker.MinRPCBudget > 0 && !opts.CompleteLookup {
			// The new flight must fit the caller that starts it. Joining an
			// existing flight or reading already-proven scores needs no new slot.
			if deadline, ok := ctx.Deadline(); ok {
				budget = min(budget, time.Until(deadline))
			}
		}
		budgetCtx, cancel := opts.modelWorkContext(ctx, budget)
		var cancelCause context.CancelCauseFunc
		workCtx, cancelCause = context.WithCancelCause(budgetCtx)
		call = &semanticRerankFlight{done: make(chan struct{}), cancel: func(cause error) {
			cancelCause(cause)
			cancel()
		}, waiters: make(map[*semanticRerankWaiter]struct{})}
		workCtx, call.observation = semanticObserveWork(workCtx, observation != nil)
		if m.flights == nil {
			m.flights = make(map[[sha256.Size]byte]*semanticRerankFlight)
		}
		m.flights[key] = call
		// The worker owns only model documents, never callers' answers or slices.
		work = make([]semanticCandidate, len(candidates))
		for i, candidate := range candidates {
			work[i].entry = semanticEntry{Question: candidate.entry.Question, Evidence: candidate.entry.Evidence}
		}
	}
	call.waiters[waiter] = struct{}{}
	m.mu.Unlock()
	if workCtx != nil {
		if observation != nil {
			observation.Mode = "new"
		}
		go m.runFlight(workCtx, opts, query, work, key, generation, call, admission...)
	} else if observation != nil {
		observation.Mode = "join"
	}
	defer m.leaveFlight(key, call, waiter)
	var sharedStarted time.Time
	if observation != nil {
		sharedStarted = time.Now()
	}
	select {
	case <-ctx.Done():
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		return ctx.Err()
	case <-call.done:
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		semanticCopyWork(observation, call.observation, pool)
		if err := ctx.Err(); err != nil {
			return err
		}
		if call.err != nil {
			return call.err
		}
		for i, score := range call.scores {
			candidates[i].logit, candidates[i].rerank = score.logit, score.rerank
		}
		return nil
	}
}

func (m *semanticRerankMemo) runDirect(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, key [sha256.Size]byte, generation uint64, admission ...semanticDependencyAdmission) error {
	// A partial response must not inherit scores from a previous invocation.
	for i := range candidates {
		candidates[i].logit, candidates[i].rerank = 0, 0
	}
	if err := admittedSemanticRerank(ctx, opts, query, candidates, admission...); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	scores, complete := semanticRerankMemoScores(candidates)
	if !complete {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if generation != m.generation {
		return nil
	}
	m.storeLocked(key, scores, opts)
	return nil
}

func (m *semanticRerankMemo) storeLocked(key [sha256.Size]byte, scores []semanticRerankMemoScore, opts SemanticOptions) {
	m.stats.stores.Add(1)
	if m.entries == nil {
		m.entries = make(map[[sha256.Size]byte]*list.Element)
		m.order = list.New()
	}
	entry := semanticRerankMemoEntry{key: key, scores: scores, expiresAt: time.Now().Add(opts.TTL)}
	if element, ok := m.entries[key]; ok {
		element.Value = entry
		m.order.MoveToFront(element)
	} else {
		m.entries[key] = m.order.PushFront(entry)
	}
	for len(m.entries) > opts.ProfileQueueCapacity {
		oldest := m.order.Back()
		delete(m.entries, oldest.Value.(semanticRerankMemoEntry).key)
		m.order.Remove(oldest)
		m.stats.capacityEvictions.Add(1)
	}
}

func (m *semanticRerankMemo) runFlight(ctx context.Context, opts SemanticOptions, query string, candidates []semanticCandidate, key [sha256.Size]byte, generation uint64, call *semanticRerankFlight, admission ...semanticDependencyAdmission) {
	defer call.cancel(nil)
	err := admittedSemanticRerank(ctx, opts, query, candidates, admission...)
	err = semanticSharedBudgetError(ctx, err, opts.lookupQueryBudgetFor(ctx), opts.Reranker.Timeout)
	// Preserve partial-response behavior for existing waiters without memoizing
	// missing scores or errors for subsequent requests.
	scores, complete := semanticRerankMemoScores(candidates)
	if !complete {
		scores = make([]semanticRerankMemoScore, len(candidates))
		for i, candidate := range candidates {
			scores[i] = semanticRerankMemoScore{logit: candidate.logit, rerank: candidate.rerank}
		}
	}
	m.mu.Lock()
	err = semanticSharedBudgetError(ctx, err, opts.lookupQueryBudgetFor(ctx), opts.Reranker.Timeout)
	if m.flights[key] == call {
		delete(m.flights, key)
		live := false
		for waiter := range call.waiters {
			live = live || waiter.ctx.Err() == nil
		}
		if live && err == nil && complete && ctx.Err() == nil && generation == m.generation {
			m.storeLocked(key, scores, opts)
		}
	}
	call.scores, call.err = scores, err
	close(call.done)
	m.mu.Unlock()
}

func (m *semanticRerankMemo) leaveFlight(key [sha256.Size]byte, call *semanticRerankFlight, waiter *semanticRerankWaiter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(call.waiters, waiter)
	if len(call.waiters) == 0 {
		if m.flights[key] == call {
			delete(m.flights, key)
			m.stats.lastWaiterCancels.Add(1)
		}
		call.cancel(context.Cause(waiter.ctx))
	}
}

func (m *semanticRerankMemo) clear() {
	m.mu.Lock()
	m.generation++
	m.stats.resetInvalidations.Add(int64(len(m.entries)))
	for _, call := range m.flights {
		call.cancel(nil)
	}
	m.flights = nil
	m.entries, m.order = nil, nil
	m.mu.Unlock()
}

func semanticRerankMemoScores(candidates []semanticCandidate) ([]semanticRerankMemoScore, bool) {
	scores := make([]semanticRerankMemoScore, len(candidates))
	for i, candidate := range candidates {
		if math.IsNaN(candidate.logit) || math.IsInf(candidate.logit, 0) || candidate.rerank <= 0 || candidate.rerank != rerankProbability(candidate.logit) {
			return nil, false
		}
		scores[i] = semanticRerankMemoScore{logit: candidate.logit, rerank: candidate.rerank}
	}
	return scores, true
}

func semanticRerankMemoKey(service SemanticServiceOptions, query string, candidates []semanticCandidate) [sha256.Size]byte {
	digest := sha256.New()
	service.writeEndpointIdentity(digest)
	writeSemanticRerankKey(digest, service.Model)
	if service.AllowCrossLingual {
		writeSemanticRerankKey(digest, "cross-lingual")
	}
	identity := sha256.Sum256([]byte(service.APIKey))
	_, _ = digest.Write(identity[:])
	writeSemanticRerankKey(digest, query)
	var size [8]byte
	binary.LittleEndian.PutUint64(size[:], uint64(len(candidates)))
	_, _ = digest.Write(size[:])
	for _, candidate := range candidates {
		entry := candidate.entry
		for _, scope := range []string{entry.TenantScope, entry.ModelScope, entry.RevisionScope, entry.KnowledgeScope, entry.ConstraintScope, entry.ExtraScope, entry.PromptScope} {
			writeSemanticRerankKey(digest, scope)
		}
		writeSemanticRerankKey(digest, semanticRerankDocument(entry))
	}
	var key [sha256.Size]byte
	copy(key[:], digest.Sum(nil))
	return key
}

func writeSemanticRerankKey(digest hash.Hash, value string) {
	var size [8]byte
	binary.LittleEndian.PutUint64(size[:], uint64(len(value)))
	_, _ = digest.Write(size[:])
	_, _ = digest.Write([]byte(value))
}
