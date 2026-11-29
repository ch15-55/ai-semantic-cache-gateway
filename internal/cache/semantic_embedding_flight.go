package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"sync"
	"time"
)

// semanticEmbeddingFlights shares exact model inputs and keeps bounded completed
// vectors. It never retains question text or answers; lookup still searches the
// current vector store and applies all acceptance gates.
type semanticEmbeddingFlights struct {
	mu         sync.Mutex
	stats      semanticMemoCounters
	generation uint64
	flights    map[[sha256.Size]byte]*semanticEmbeddingFlight
	entries    map[[sha256.Size]byte]*list.Element
	order      *list.List
}

// completed is a non-admitting probe for the single background worker. It must
// not join an in-flight dependency while that worker already owns its slot.
func (f *semanticEmbeddingFlights) completed(ctx context.Context, opts SemanticOptions, query semanticEntry) ([]float64, bool) {
	if ctx.Err() != nil || opts.TTL <= 0 || opts.ProfileQueueCapacity <= 0 {
		return nil, false
	}
	key := opts.embeddingKey(query)
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return nil, false
	}
	if element := f.entries[key]; element != nil {
		entry := element.Value.(semanticEmbeddingMemoEntry)
		if time.Now().Before(entry.expiresAt) {
			f.order.MoveToFront(element)
			f.stats.hits.Add(1)
			return append([]float64(nil), entry.vector...), true
		}
		f.order.Remove(element)
		delete(f.entries, key)
		f.stats.ttlEvictions.Add(1)
	}
	f.stats.misses.Add(1)
	return nil, false
}

type semanticEmbeddingMemoEntry struct {
	key       [sha256.Size]byte
	vector    []float64
	expiresAt time.Time
}

type semanticEmbeddingWaiter struct{ ctx context.Context }

type semanticEmbeddingFlight struct {
	done        chan struct{}
	cancel      context.CancelFunc
	waiters     map[*semanticEmbeddingWaiter]struct{}
	vector      []float64
	err         error
	observation *semanticWorkObservation
}

func (f *semanticEmbeddingFlights) epoch() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.generation
}

func (f *semanticEmbeddingFlights) cached(opts SemanticOptions, query semanticEntry) bool {
	if opts.TTL <= 0 || opts.ProfileQueueCapacity <= 0 {
		return false
	}
	key := opts.embeddingKey(query)
	f.mu.Lock()
	defer f.mu.Unlock()
	element := f.entries[key]
	return element != nil && time.Now().Before(element.Value.(semanticEmbeddingMemoEntry).expiresAt)
}

func (f *semanticEmbeddingFlights) remember(ctx context.Context, opts SemanticOptions, query semanticEntry, vector []float64, generation uint64) {
	if ctx.Err() != nil || opts.TTL <= 0 || opts.ProfileQueueCapacity <= 0 || !validSemanticEmbeddingVector(vector) {
		return
	}
	key := opts.embeddingKey(query)
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() == nil && generation == f.generation {
		f.storeLocked(key, vector, opts)
	}
}

func (f *semanticEmbeddingFlights) run(ctx context.Context, opts SemanticOptions, query semanticEntry, admission ...semanticDependencyAdmission) ([]float64, error) {
	return f.runObserved(ctx, opts, query, nil, admission...)
}

func (f *semanticEmbeddingFlights) runObserved(ctx context.Context, opts SemanticOptions, query semanticEntry, observation *SemanticDependencyObservation, admission ...semanticDependencyAdmission) (vector []float64, resultErr error) {
	if observation != nil {
		*observation = SemanticDependencyObservation{}
		defer func() { semanticObserveStatus(observation, resultErr) }()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input := opts.embeddingQuestion(query)
	budget := opts.lookupQueryBudgetFor(ctx)
	if opts.Embedding.Timeout > 0 && (budget <= 0 || opts.Embedding.Timeout < budget) {
		budget = opts.Embedding.Timeout
	}
	if opts.ProfileQueueCapacity <= 0 || budget <= 0 {
		return directSemanticEmbeddingObserved(ctx, opts.Embedding, input, observation, admission...)
	}
	key := semanticEmbeddingInputKey(opts.Embedding, query, input)
	f.mu.Lock()
	if opts.TTL > 0 {
		if element := f.entries[key]; element != nil {
			entry := element.Value.(semanticEmbeddingMemoEntry)
			if time.Now().Before(entry.expiresAt) {
				f.order.MoveToFront(element)
				vector := append([]float64(nil), entry.vector...)
				f.stats.hits.Add(1)
				f.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if observation != nil {
					observation.Mode, observation.RPCObserved = "memo", true
				}
				return vector, nil
			}
			f.order.Remove(element)
			delete(f.entries, key)
			f.stats.ttlEvictions.Add(1)
		}
	}
	f.stats.misses.Add(1)
	call := f.flights[key]
	if call != nil {
		f.stats.joins.Add(1)
	}
	if call == nil && len(f.flights) >= opts.ProfileQueueCapacity {
		f.mu.Unlock()
		return directSemanticEmbeddingObserved(ctx, opts.Embedding, input, observation, admission...)
	}
	var workCtx context.Context
	generation := f.generation
	if call == nil {
		var cancel context.CancelFunc
		workCtx, cancel = opts.modelWorkContext(ctx, budget)
		call = &semanticEmbeddingFlight{done: make(chan struct{}), cancel: cancel, waiters: make(map[*semanticEmbeddingWaiter]struct{})}
		workCtx, call.observation = semanticObserveWork(workCtx, observation != nil)
		if f.flights == nil {
			f.flights = make(map[[sha256.Size]byte]*semanticEmbeddingFlight)
		}
		f.flights[key] = call
	}
	waiter := &semanticEmbeddingWaiter{ctx: ctx}
	call.waiters[waiter] = struct{}{}
	f.mu.Unlock()
	if workCtx != nil {
		if observation != nil {
			observation.Mode = "new"
		}
		go f.work(workCtx, opts, input, key, generation, call, admission...)
	} else if observation != nil {
		observation.Mode = "join"
	}
	defer f.leave(key, call, waiter)
	var sharedStarted time.Time
	if observation != nil {
		sharedStarted = time.Now()
	}
	select {
	case <-ctx.Done():
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		return nil, ctx.Err()
	case <-call.done:
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		semanticCopyWork(observation, call.observation)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if call.err != nil {
			return nil, call.err
		}
		return append([]float64(nil), call.vector...), nil
	}
}

func (f *semanticEmbeddingFlights) work(ctx context.Context, opts SemanticOptions, question string, key [sha256.Size]byte, generation uint64, call *semanticEmbeddingFlight, admission ...semanticDependencyAdmission) {
	defer call.cancel()
	vector, err := directSemanticEmbedding(ctx, opts.Embedding, question, admission...)
	f.mu.Lock()
	err = semanticSharedBudgetError(ctx, err, opts.lookupQueryBudgetFor(ctx), opts.Embedding.Timeout)
	if generation != f.generation {
		err = context.Canceled
	}
	if f.flights[key] == call {
		delete(f.flights, key)
		live := false
		for waiter := range call.waiters {
			live = live || waiter.ctx.Err() == nil
		}
		if live && err == nil && ctx.Err() == nil && opts.TTL > 0 {
			f.storeLocked(key, vector, opts)
		}
	}
	if err == nil {
		call.vector = vector
	}
	call.err = err
	close(call.done)
	f.mu.Unlock()
}

func (f *semanticEmbeddingFlights) storeLocked(key [sha256.Size]byte, vector []float64, opts SemanticOptions) {
	f.stats.stores.Add(1)
	if f.entries == nil {
		f.entries = make(map[[sha256.Size]byte]*list.Element)
		f.order = list.New()
	}
	entry := semanticEmbeddingMemoEntry{key: key, vector: append([]float64(nil), vector...), expiresAt: time.Now().Add(opts.TTL)}
	if element := f.entries[key]; element != nil {
		element.Value = entry
		f.order.MoveToFront(element)
	} else {
		f.entries[key] = f.order.PushFront(entry)
	}
	for len(f.entries) > opts.ProfileQueueCapacity {
		oldest := f.order.Back()
		delete(f.entries, oldest.Value.(semanticEmbeddingMemoEntry).key)
		f.order.Remove(oldest)
		f.stats.capacityEvictions.Add(1)
	}
}

func (f *semanticEmbeddingFlights) leave(key [sha256.Size]byte, call *semanticEmbeddingFlight, waiter *semanticEmbeddingWaiter) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(call.waiters, waiter)
	if len(call.waiters) == 0 {
		if f.flights[key] == call {
			delete(f.flights, key)
			f.stats.lastWaiterCancels.Add(1)
		}
		call.cancel()
	}
}

func (f *semanticEmbeddingFlights) clear() {
	f.mu.Lock()
	f.generation++
	f.stats.resetInvalidations.Add(int64(len(f.entries)))
	for _, call := range f.flights {
		call.cancel()
	}
	f.flights = nil
	f.entries, f.order = nil, nil
	f.mu.Unlock()
}

func directSemanticEmbedding(ctx context.Context, service SemanticServiceOptions, question string, admission ...semanticDependencyAdmission) ([]float64, error) {
	release, err := acquireSemanticDependency(ctx, admission)
	if err != nil {
		return nil, err
	}
	defer release()
	if w := semanticWorkObserver(ctx); w != nil {
		started := time.Now()
		defer func() { w.phase.Work = semanticObservedSince(started) }()
	}
	vector, err := embed(ctx, service, question)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validSemanticEmbeddingVector(vector) {
		return nil, errors.New("embedding 响应缺少有限向量")
	}
	return vector, nil
}

func directSemanticEmbeddingObserved(ctx context.Context, service SemanticServiceOptions, question string, observation *SemanticDependencyObservation, admission ...semanticDependencyAdmission) ([]float64, error) {
	if observation != nil {
		observation.Mode = "direct"
	}
	ctx, worker := semanticObserveWork(ctx, observation != nil)
	defer semanticCopyWork(observation, worker)
	return directSemanticEmbedding(ctx, service, question, admission...)
}

func validSemanticEmbeddingVector(vector []float64) bool {
	if len(vector) == 0 {
		return false
	}
	for _, value := range vector {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
	}
	return true
}

func (opts SemanticOptions) embeddingQuestion(query semanticEntry) string {
	if opts.VectorStore.Driver == "redis_stack" {
		return query.Question
	}
	return semanticEmbeddingModelQuestion(query)
}

func (opts SemanticOptions) embeddingKey(query semanticEntry) [sha256.Size]byte {
	return semanticEmbeddingInputKey(opts.Embedding, query, opts.embeddingQuestion(query))
}

func semanticEmbeddingFlightKey(service SemanticServiceOptions, query semanticEntry) [sha256.Size]byte {
	return semanticEmbeddingInputKey(service, query, semanticEmbeddingModelQuestion(query))
}

func semanticEmbeddingInputKey(service SemanticServiceOptions, query semanticEntry, input string) [sha256.Size]byte {
	digest := sha256.New()
	service.writeEndpointIdentity(digest)
	writeSemanticRerankKey(digest, service.Model)
	identity := sha256.Sum256([]byte(service.APIKey))
	_, _ = digest.Write(identity[:])
	writeSemanticRerankKey(digest, input)
	// Generation parameters are never sent to embedWithClient. Sharing only the
	// vector across them avoids duplicate inference; retrieval and answer identity
	// retain ConstraintScope and still apply all seven answer fences.
	for _, scope := range []string{query.TenantScope, query.ModelScope, query.RevisionScope, query.KnowledgeScope, query.ExtraScope, query.PromptScope} {
		writeSemanticRerankKey(digest, scope)
	}
	writeSemanticRerankKey(digest, query.Evidence)
	writeSemanticRerankKey(digest, query.Session)
	var key [sha256.Size]byte
	copy(key[:], digest.Sum(nil))
	return key
}
