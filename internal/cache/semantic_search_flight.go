package cache

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"time"
)

// Only overlapping Qdrant retrievals are shared. Completed candidates and
// answers are never memoized; each lookup still applies its own scoring gates.
type semanticSearchFlights struct {
	mu              sync.Mutex
	generation      uint64
	resetGeneration uint64
	flights         map[semanticSearchFlightKey]*semanticSearchFlight
	retired         map[*semanticSearchFlight]struct{}
	// Keep completed work visible to publication until its last caller has
	// checked freshness. It is never available to new callers as a result memo.
	deliveries map[*semanticSearchFlight]struct{}
}

type semanticSearchFlightKey struct {
	digest     [sha256.Size]byte
	generation uint64
}

type semanticSearchFlight struct {
	done            chan struct{}
	cancel          context.CancelFunc
	waiters         int
	result          semanticSearchOutcome
	err             error
	resetGeneration uint64
	observation     *semanticWorkObservation
	fence           string
	refreshed       bool
}

var errSemanticSearchRefresh = errors.New("semantic search metadata refreshed")

func (f *semanticSearchFlights) resetEpoch() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resetGeneration
}

func semanticQdrantSearchKey(store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string) [sha256.Size]byte {
	digest := sha256.New()
	for _, field := range []string{store.opts.Driver, store.opts.Address, store.opts.Collection, store.opts.APIKey,
		q.TenantScope, q.ModelScope, q.RevisionScope, q.KnowledgeScope,
		q.ConstraintScope, q.ExtraScope, q.PromptScope} {
		writeSemanticRerankKey(digest, field)
	}
	// Question, evidence and history text are not part of this dense Qdrant
	// request. Each caller uses its own text for subsequent scoring. Only the
	// presence of history changes the payload projection sent to Qdrant.
	var encoded [8]byte
	if store.opts.HNSWEF > 0 {
		writeSemanticRerankKey(digest, "hnsw_ef")
		binary.LittleEndian.PutUint64(encoded[:], uint64(store.opts.HNSWEF))
		_, _ = digest.Write(encoded[:])
	}
	for _, value := range []uint64{uint64(limit), uint64(store.timeout), uint64(len(vector)), uint64(len(ids))} {
		binary.LittleEndian.PutUint64(encoded[:], value)
		_, _ = digest.Write(encoded[:])
	}
	if q.Session == "" {
		_, _ = digest.Write([]byte{0})
	} else {
		_, _ = digest.Write([]byte{1})
	}
	for _, value := range vector {
		binary.LittleEndian.PutUint64(encoded[:], math.Float64bits(value))
		_, _ = digest.Write(encoded[:])
	}
	for _, id := range ids {
		writeSemanticRerankKey(digest, id)
	}
	var key [sha256.Size]byte
	copy(key[:], digest.Sum(nil))
	return key
}

func (f *semanticSearchFlights) run(ctx context.Context, opts SemanticOptions, store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string, admission ...semanticDependencyAdmission) (semanticSearchOutcome, error) {
	return f.runObserved(ctx, opts, store, q, vector, limit, ids, nil, admission...)
}

func (f *semanticSearchFlights) runObserved(ctx context.Context, opts SemanticOptions, store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string, observation *SemanticDependencyObservation, admission ...semanticDependencyAdmission) (result semanticSearchOutcome, resultErr error) {
	if observation != nil {
		*observation = SemanticDependencyObservation{}
		defer func() { semanticObserveStatus(observation, resultErr) }()
	}
	if err := ctx.Err(); err != nil {
		return semanticSearchOutcome{}, err
	}
	if opts.QueryBudget <= 0 || opts.Tuning.MaxConcurrentQueries <= 0 {
		return observedSemanticSearch(ctx, store, q, vector, limit, ids, observation, admission...)
	}
	digest := semanticQdrantSearchKey(store, q, vector, limit, ids)
	capacity := opts.Tuning.MaxConcurrentQueries
	if opts.VectorStore.SearchConcurrency > 0 {
		// Warm retrieval chains already have this bounded admission capacity;
		// keep their duplicate work shareable while waiting for vector workers.
		capacity = max(capacity, opts.VectorStore.SearchConcurrency, opts.ProfileQueueCapacity)
	}
	f.mu.Lock()
	key := semanticSearchFlightKey{digest: digest, generation: f.generation}
	call := f.flights[key]
	if call == nil && len(f.flights)+len(f.retired) >= capacity {
		retiredFull := len(f.retired) > 0
		f.mu.Unlock()
		if retiredFull {
			if observation != nil {
				observation.Mode, observation.Gate = "rejected", "retired_capacity"
				observation.Remaining = semanticObservedRemaining(ctx)
				observation.RPCObserved = true
			}
			return semanticSearchOutcome{}, errSemanticDependencyBusy
		}
		return observedSemanticSearch(ctx, store, q, vector, limit, ids, observation, admission...)
	}
	var workCtx context.Context
	if call == nil {
		var cancel context.CancelFunc
		workCtx, cancel = semanticWorkContext(context.WithoutCancel(ctx), opts.lookupQueryBudgetFor(ctx))
		call = &semanticSearchFlight{done: make(chan struct{}), cancel: cancel, resetGeneration: f.resetGeneration, fence: semanticFenceKey(q)}
		workCtx, call.observation = semanticObserveWork(workCtx, observation != nil)
		if f.flights == nil {
			f.flights = make(map[semanticSearchFlightKey]*semanticSearchFlight)
		}
		f.flights[key] = call
		if f.deliveries == nil {
			f.deliveries = make(map[*semanticSearchFlight]struct{})
		}
		f.deliveries[call] = struct{}{}
	}
	call.waiters++
	f.mu.Unlock()
	if workCtx != nil {
		if observation != nil {
			observation.Mode = "new"
		}
		// Keep the worker independent of caller-owned mutable input slices/maps.
		q = cloneSemanticEntry(q)
		vector = append([]float64(nil), vector...)
		ids = append([]string(nil), ids...)
		go f.work(workCtx, store, q, vector, limit, ids, key, call, opts.lookupQueryBudgetFor(ctx), admission...)
	} else if observation != nil {
		observation.Mode = "join"
	}
	defer f.leave(key, call)
	var sharedStarted time.Time
	if observation != nil {
		sharedStarted = time.Now()
	}
	select {
	case <-ctx.Done():
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		return semanticSearchOutcome{}, ctx.Err()
	case <-call.done:
		if observation != nil {
			observation.SharedWait = semanticObservedSince(sharedStarted)
		}
		semanticCopyWork(observation, call.observation)
		if err := ctx.Err(); err != nil {
			return semanticSearchOutcome{}, err
		}
		f.mu.Lock()
		current := key.generation == f.generation && !call.refreshed
		reset := call.resetGeneration != f.resetGeneration
		f.mu.Unlock()
		if !current {
			if !reset {
				return semanticSearchOutcome{}, errSemanticSearchRefresh
			}
			return semanticSearchOutcome{}, context.Canceled
		}
		if call.err != nil {
			return semanticSearchOutcome{}, call.err
		}
		return copySemanticSearchOutcome(call.result, q, time.Now()), nil
	}
}

func observedSemanticSearch(ctx context.Context, store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string, observation *SemanticDependencyObservation, admission ...semanticDependencyAdmission) (semanticSearchOutcome, error) {
	if observation != nil {
		observation.Mode = "direct"
	}
	ctx, worker := semanticObserveWork(ctx, observation != nil)
	defer semanticCopyWork(observation, worker)
	return admittedSemanticSearch(ctx, store, q, vector, limit, ids, admission...)
}

func (f *semanticSearchFlights) work(ctx context.Context, store *qdrantSemanticStore, q semanticEntry, vector []float64, limit int, ids []string, key semanticSearchFlightKey, call *semanticSearchFlight, budget time.Duration, admission ...semanticDependencyAdmission) {
	defer call.cancel()
	result, err := admittedSemanticSearch(ctx, store, q, vector, limit, ids, admission...)
	f.mu.Lock()
	defer f.mu.Unlock()
	err = semanticSharedBudgetError(ctx, err, budget, 0)
	if key.generation != f.generation || call.refreshed {
		err = context.Canceled
		if call.resetGeneration == f.resetGeneration {
			err = errSemanticSearchRefresh
		}
	}
	if f.flights[key] == call {
		delete(f.flights, key)
	}
	delete(f.retired, call)
	if err == nil {
		call.result = result
	}
	call.err = err
	close(call.done)
}

func (f *semanticSearchFlights) leave(key semanticSearchFlightKey, call *semanticSearchFlight) {
	f.mu.Lock()
	defer f.mu.Unlock()
	call.waiters--
	if call.waiters == 0 {
		delete(f.deliveries, call)
		if f.flights[key] == call {
			delete(f.flights, key)
		}
		delete(f.retired, call)
		call.cancel()
	}
}

func (f *semanticSearchFlights) clear() {
	f.invalidate(true)
}

func (f *semanticSearchFlights) refresh() {
	f.invalidate(false)
}

// The caller passes only the independent background-index option. The same
// retirement mechanism preserves generations, capacity and lifecycle cancel.
func (f *semanticSearchFlights) refreshIndex(graceful bool) {
	f.refreshProfile(graceful)
}

// Profile writes and index loads pass independent options. New callers use a new generation while
// old workers retain their original deadline and remain cancelable by Reset,
// force refresh, or the last departing caller. No retired result is published.
func (f *semanticSearchFlights) refreshProfile(graceful bool) {
	if !graceful {
		f.refresh()
		return
	}
	f.mu.Lock()
	f.generation++
	for _, call := range f.flights {
		if f.retired == nil {
			f.retired = make(map[*semanticSearchFlight]struct{})
		}
		f.retired[call] = struct{}{}
	}
	f.flights = nil
	f.mu.Unlock()
}

// Profile IDs and Qdrant filters both contain all seven fences. A successful
// profile write can only change retrievals in that fence; unrelated searches
// must not restart. Index replacement and Reset still invalidate everything.
func (f *semanticSearchFlights) refreshProfileEntry(graceful bool, entry semanticEntry) {
	fence := semanticFenceKey(entry)
	f.mu.Lock()
	defer f.mu.Unlock()
	for call := range f.deliveries {
		if call.fence == fence {
			call.refreshed = true
			if !graceful {
				call.cancel()
			}
		}
	}
	for key, call := range f.flights {
		if call.fence != fence {
			continue
		}
		delete(f.flights, key)
		if graceful {
			if f.retired == nil {
				f.retired = make(map[*semanticSearchFlight]struct{})
			}
			f.retired[call] = struct{}{}
		}
	}
}

func (f *semanticSearchFlights) invalidate(reset bool) {
	f.mu.Lock()
	f.generation++
	if reset {
		f.resetGeneration++
	}
	for _, call := range f.flights {
		call.cancel()
	}
	for call := range f.retired {
		call.cancel()
	}
	f.flights = nil
	f.retired = nil
	f.deliveries = nil
	f.mu.Unlock()
}

func copySemanticSearchOutcome(result semanticSearchOutcome, q semanticEntry, now time.Time) semanticSearchOutcome {
	copy := semanticSearchOutcome{FenceRejected: result.FenceRejected, ExpiredRejected: result.ExpiredRejected}
	for _, entry := range result.Items {
		if !entry.ExpiresAt.After(now) {
			copy.ExpiredRejected++
			continue
		}
		if !sameSemanticFence(q, entry) {
			copy.FenceRejected++
			continue
		}
		copy.Items = append(copy.Items, cloneSemanticEntry(entry))
	}
	return copy
}
