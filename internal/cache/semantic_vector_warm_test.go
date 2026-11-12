package cache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type semanticWarmTestStore struct {
	*semanticMemoryStore
	metadataCalls int
	vectorCalls   int
	loadVectors   func(context.Context, int) ([]semanticEntry, error)
}

func (s *semanticWarmTestStore) Load(ctx context.Context, limit int) ([]semanticEntry, error) {
	s.metadataCalls++
	return s.semanticMemoryStore.Load(ctx, limit)
}

func (s *semanticWarmTestStore) LoadVectors(ctx context.Context, limit int) ([]semanticEntry, error) {
	s.vectorCalls++
	return s.loadVectors(ctx, limit)
}

func semanticWarmTestCache(store *semanticWarmTestStore) *semanticCache {
	opts := vectorPredictionTestOptions()
	opts.QueryBudget = time.Second
	opts.Stage1 = DefaultStage1Options()
	opts.Stage1.IndexMaxEntries = 3
	return &semanticCache{opts: opts, store: store, index: newSemanticIndex(opts.Stage1)}
}

func TestDisableVectorSnapshotWarmKeepsMetadataRefresh(t *testing.T) {
	entry := vectorPredictionTestEntries()[0]
	store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
	store.items[entry.ID] = entry
	store.loadVectors = func(context.Context, int) ([]semanticEntry, error) {
		t.Fatal("disabled optional vector loader was called")
		return nil, nil
	}
	s := semanticWarmTestCache(store)
	s.opts.DisableVectorSnapshotWarm = true
	s.warmIndex(context.Background())
	if store.metadataCalls != 1 || store.vectorCalls != 0 || !s.index.stats().Ready || s.index.stats().Entries != 1 {
		t.Fatalf("metadata path changed: metadata=%d vectors=%d index=%+v", store.metadataCalls, store.vectorCalls, s.index.stats())
	}
	stats := s.cacheVectors.warmStats(true)
	if stats.Ready || stats.Attempts != 0 || stats.Success != 0 || stats.Errors != 0 || stats.Result != "disabled" {
		t.Fatalf("unexpected disabled state: %+v", stats)
	}
}

func TestSemanticVectorWarmDefaultAndEmptyPublication(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "nonempty", true: "empty"}[empty], func(t *testing.T) {
			entries := vectorPredictionTestEntries()
			if empty {
				entries = nil
			}
			store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
			store.loadVectors = func(ctx context.Context, limit int) ([]semanticEntry, error) {
				if ctx.Err() != nil || limit != 3 {
					t.Fatalf("existing warm budget/capacity changed: limit=%d err=%v", limit, ctx.Err())
				}
				return entries, nil
			}
			s := semanticWarmTestCache(store)
			if s.opts.DisableVectorSnapshotWarm {
				t.Fatal("zero-value option disabled existing behavior")
			}
			s.warmCacheVectors(context.Background())
			stats := s.cacheVectors.warmStats(false)
			if !stats.Ready || stats.Entries != len(entries) || stats.Attempts != 1 || stats.Success != 1 || stats.Errors != 0 || stats.Result != "ready" {
				t.Fatalf("complete snapshot was not published: %+v", stats)
			}
		})
	}
}

func TestSemanticVectorWarmFailureKeepsPriorSnapshotAndLookupCounters(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"timeout", context.DeadlineExceeded},
		{"canceled", context.Canceled},
		{"too_large", errSemanticResponseTooLarge},
		{"incomplete", errSemanticVectorSnapshotIncomplete},
		{"invalid", errSemanticVectorSnapshotInvalid},
		{"error", errors.New("private upstream text must not enter statistics")},
	} {
		t.Run(test.name, func(t *testing.T) {
			entries := vectorPredictionTestEntries()
			store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
			store.loadVectors = func(context.Context, int) ([]semanticEntry, error) { return entries, nil }
			s := semanticWarmTestCache(store)
			s.warmCacheVectors(context.Background())
			store.loadVectors = func(context.Context, int) ([]semanticEntry, error) { return nil, test.err }
			s.warmCacheVectors(context.Background())
			stats := s.cacheVectors.warmStats(false)
			if !stats.Ready || stats.Entries != len(entries) || stats.Attempts != 2 || stats.Success != 1 || stats.Errors != 1 || stats.Result != test.name {
				t.Fatalf("prior snapshot or error classification changed: %+v", stats)
			}
			if s.failures.Load() != 0 || s.timeouts.Load() != 0 || s.breaker.state(time.Now()) != 0 {
				t.Fatal("optional warm failure changed foreground failure/timeout/breaker counters")
			}
		})
	}
}

func TestSemanticVectorWarmResetRejectsOldCompletion(t *testing.T) {
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
	store.loadVectors = func(context.Context, int) ([]semanticEntry, error) {
		close(started)
		<-release
		return vectorPredictionTestEntries(), nil
	}
	s := semanticWarmTestCache(store)
	go func() {
		s.warmCacheVectors(context.Background())
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("loader did not start")
	}
	if stats := s.cacheVectors.warmStats(false); stats.Attempts != 1 || stats.Result != "loading" {
		t.Fatalf("in-flight warm was not observed: %+v", stats)
	}
	s.cacheVectors.clear()
	releaseOnce.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("old loader did not finish")
	}
	stats := s.cacheVectors.warmStats(false)
	if stats.Ready || stats.Entries != 0 || stats.Attempts != 0 || stats.Success != 0 || stats.Errors != 0 || stats.Result != "not_started" {
		t.Fatalf("old generation changed reset state: %+v", stats)
	}
}

func TestSemanticVectorLocalProfileDoesNotProveWarmReadiness(t *testing.T) {
	s := semanticWarmTestCache(&semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)})
	s.cacheVectors.add(vectorPredictionTestEntries()[0], s.opts, s.cacheVectors.epoch())
	stats := s.cacheVectors.warmStats(false)
	if stats.Ready || stats.Entries != 1 || stats.Attempts != 0 || stats.Success != 0 || stats.Errors != 0 || stats.Result != "not_started" {
		t.Fatalf("local addition was mistaken for complete warm: %+v", stats)
	}
}
