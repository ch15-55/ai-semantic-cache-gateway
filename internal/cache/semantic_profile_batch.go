package cache

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"
)

func (s *semanticCache) beginProfileLookup() {
	s.profileEmbedMu.Lock()
	defer s.profileEmbedMu.Unlock()
	s.profileLookups.Add(1)
	s.cancelBackgroundEmbedding()
}

// Caller holds profileEmbedMu. Canceling an in-flight profile lets a
// cancellation-aware GPU server stop its background work.
func (s *semanticCache) cancelBackgroundEmbedding() {
	if s.cancelProfileEmbed != nil {
		s.cancelProfileEmbed(errSemanticProfileEmbeddingDeferred)
	}
}

func (s *semanticCache) beginBackgroundEmbedding(parent context.Context) (context.Context, func(), bool) {
	s.profileEmbedMu.Lock()
	defer s.profileEmbedMu.Unlock()
	if parent.Err() != nil || s.profileLookups.Load() > 0 || s.lookupEmbeddings.Load() > 0 ||
		s.cancelProfileEmbed != nil {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancelCause(parent)
	s.cancelProfileEmbed = cancel
	return ctx, func() {
		s.profileEmbedMu.Lock()
		defer s.profileEmbedMu.Unlock()
		cancel(nil)
		s.cancelProfileEmbed = nil
	}, true
}

func (s *semanticCache) endProfileLookup() {
	if s.profileLookups.Add(-1) == 0 {
		select {
		case s.profileLookupIdle <- struct{}{}:
		default:
		}
	}
}

func (s *semanticCache) waitProfileLookupIdle(ctx context.Context) bool {
	for s.profileLookups.Load() > 0 {
		select {
		case <-ctx.Done():
			return false
		case <-s.profileLookupIdle:
		}
	}
	return ctx.Err() == nil
}

// The Redis fence path has its own single background worker. It can park a
// batch without taking any lookup slots. Preserve FIFO publication order.
func (s *semanticCache) runProfileBatch(parent context.Context, first semanticTask, forDrain bool) {
	tasks := make([]semanticTask, 0, s.opts.ProfileEmbeddingBatchSize)
	tasks = append(tasks, first)
collect:
	for len(tasks) < cap(tasks) {
		select {
		case task := <-s.queue:
			tasks = append(tasks, task)
		default:
			break collect
		}
	}
	for _, task := range tasks {
		s.forgetPendingProfile(task)
	}
	s.trackPoppedPending(len(tasks))
	if !s.beginSemanticProfileBatchWork(forDrain, len(tasks)) {
		if !s.isDraining() || !s.beginSemanticProfileBatchWork(true, len(tasks)) {
			return
		}
	}
	defer s.endSemanticWork()

	type batchItem struct {
		profile semanticPreparedProfile
		key     [sha256.Size]byte
	}
	items := make([]batchItem, 0, len(tasks))
	missing := make([][sha256.Size]byte, 0, len(tasks))
	texts := make([]string, 0, len(tasks))
	vectors := make(map[[sha256.Size]byte][]float64, len(tasks))
	for _, task := range tasks {
		prepared, ok := s.prepareProfile(parent, task)
		if !ok {
			continue
		}
		base := prepared.base
		text := s.opts.embeddingQuestion(base)
		key := semanticEmbeddingInputKey(s.opts.Embedding, base, text)
		if _, queued := vectors[key]; !queued {
			vector := s.cachedProfileEmbedding(parent, base, key)
			vectors[key] = vector
			if vector == nil {
				missing = append(missing, key)
				texts = append(texts, text)
			}
		}
		items = append(items, batchItem{profile: prepared, key: key})
	}

	var batchErr error
	if len(missing) > 0 {
		var data [][]float64
		data, batchErr = s.embedDeferredProfileBatch(parent, texts)
		if batchErr == nil {
			for i, key := range missing {
				vectors[key] = data[i]
			}
		}
	}
	for _, item := range items {
		if parent.Err() != nil {
			return
		}
		vector := vectors[item.key]
		if vector == nil {
			s.finishProfile(parent, item.profile, nil, batchErr)
			continue
		}
		// Profile publication may have filled lifecycle capacity earlier in
		// this batch. Recheck the old write admission before the next write.
		if s.lifecycle != nil && s.opts.Eviction.Enabled &&
			!s.profileLifecycleAllows(item.profile.base, item.profile.entries) {
			s.dropped.Add(1)
			continue
		}
		s.finishProfile(parent, item.profile, vector, nil)
	}
}

func (s *semanticCache) embedDeferredProfileBatch(parent context.Context, texts []string) ([][]float64, error) {
	service := s.profileEmbeddingService()
	// Keep the batch at the head of the worker's FIFO when foreground
	// lookups take priority. Each attempt has the usual embedding timeout.
	const attempts = 4
	for attempt := 0; attempt < attempts; attempt++ {
		if err := parent.Err(); err != nil {
			return nil, err
		}
		data, err := s.tryProfileBatchEmbedding(parent, service, texts)
		if !errors.Is(err, errSemanticProfileEmbeddingDeferred) {
			return data, err
		}
		if attempt+1 < attempts {
			select {
			case <-parent.Done():
				return nil, parent.Err()
			case <-time.After(time.Millisecond):
			}
		}
	}
	return nil, errSemanticProfileEmbeddingDeferred
}

func (s *semanticCache) tryProfileBatchEmbedding(parent context.Context, service SemanticServiceOptions, texts []string) ([][]float64, error) {
	ctx, cancel := context.WithTimeout(parent, service.Timeout)
	defer cancel()
	if !s.waitProfileLookupIdle(ctx) {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	workCtx, release, ok := s.beginBackgroundEmbedding(ctx)
	if !ok {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	defer release()
	data, err := embedProfileBatch(workCtx, service, texts)
	if err != nil && context.Cause(workCtx) == errSemanticProfileEmbeddingDeferred {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	return data, err
}

func embedProfileBatch(ctx context.Context, service SemanticServiceOptions, texts []string) ([][]float64, error) {
	ctx = context.WithValue(ctx, semanticProfileEmbeddingKey{}, true)
	return runSemanticPool(ctx, service, func(ctx context.Context, endpoint SemanticServiceOptions) ([][]float64, error) {
		data, err := embedInputWithClient(ctx, endpoint, texts, nil)
		if err != nil {
			return nil, err
		}
		if len(data) != len(texts) {
			return nil, errors.New("embedding batch response count mismatch")
		}
		vectors := make([][]float64, len(texts))
		for _, item := range data {
			if item.Index == nil || *item.Index < 0 || *item.Index >= len(vectors) ||
				vectors[*item.Index] != nil || len(item.Embedding) == 0 {
				return nil, errors.New("invalid embedding batch response")
			}
			vectors[*item.Index] = item.Embedding
		}
		return vectors, nil
	})
}
