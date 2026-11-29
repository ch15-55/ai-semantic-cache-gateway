package cache

import (
	"context"
	"errors"
	"time"
)

// semanticRerankSpeculation owns a private candidate and never carries an answer.
// Its result is usable only after the vector store confirms the same document.
type semanticRerankSpeculation struct {
	entry   semanticEntry
	entries []semanticEntry
	stop    context.CancelFunc
	result  <-chan semanticSpeculativeScore
	started time.Time
	// elapsed is published only by apply on the lookup goroutine.
	elapsed time.Duration
}

type semanticSpeculativeScore struct {
	logit   float64
	rerank  float64
	err     error
	elapsed time.Duration
	scores  []semanticRerankMemoScore
}

func (s *semanticCache) speculateRerank(ctx context.Context, query string, entry semanticEntry) *semanticRerankSpeculation {
	return s.speculateRerankBatch(ctx, query, []semanticEntry{entry})
}

func (s *semanticCache) speculateRerankBatch(ctx context.Context, query string, entries []semanticEntry) *semanticRerankSpeculation {
	return s.speculateRerankBatchObserved(ctx, query, entries, false)
}

func (s *semanticCache) speculateRerankBatchObserved(ctx context.Context, query string, entries []semanticEntry, observed bool) *semanticRerankSpeculation {
	if s == nil || len(entries) == 0 {
		return nil
	}
	if _, remote := s.store.(*qdrantSemanticStore); remote && s.sem != nil && len(s.sem) >= cap(s.sem)/2 {
		return nil
	}
	// Keep only immutable document metadata; the worker must not share either
	// answer bytes, slots or a candidate slice with the lookup goroutine.
	documents := make([]semanticEntry, len(entries))
	for i, entry := range entries {
		if entry.ID == "" {
			return nil
		}
		documents[i] = semanticEntry{ID: entry.ID, Question: entry.Question, Evidence: entry.Evidence, TenantScope: entry.TenantScope, ModelScope: entry.ModelScope, RevisionScope: entry.RevisionScope, KnowledgeScope: entry.KnowledgeScope, ConstraintScope: entry.ConstraintScope, ExtraScope: entry.ExtraScope, PromptScope: entry.PromptScope}
	}
	child, cancel := context.WithCancel(ctx)
	result := make(chan semanticSpeculativeScore, 1)
	speculation := &semanticRerankSpeculation{entry: documents[0], entries: documents, stop: cancel, result: result, started: time.Now()}
	go func() {
		defer cancel()
		candidates := make([]semanticCandidate, len(documents))
		for i, entry := range documents {
			candidates[i].entry = entry
		}
		started := time.Now()
		var observation *SemanticDependencyObservation
		if observed {
			observation = &SemanticDependencyObservation{}
		}
		err := s.rerankMemo.runObserved(s.withRerankBreaker(child), s.opts, semanticRerankQuery(query), candidates, observation, s.speculativeDependencyAdmission())
		s.observeStage("rerank", time.Since(started))
		// The buffer permits lookup cancellation or metadata mismatch to return
		// immediately without leaving a worker blocked publishing its result.
		scores := make([]semanticRerankMemoScore, len(candidates))
		for i, candidate := range candidates {
			scores[i] = semanticRerankMemoScore{logit: candidate.logit, rerank: candidate.rerank}
		}
		result <- semanticSpeculativeScore{logit: candidates[0].logit, rerank: candidates[0].rerank, scores: scores, err: err, elapsed: time.Since(started)}
	}()
	return speculation
}

func (s *semanticRerankSpeculation) cancel() {
	if s != nil {
		s.stop()
	}
}

func (s *semanticRerankSpeculation) apply(ctx context.Context, candidates []semanticCandidate) (bool, error) {
	if s == nil {
		return false, nil
	}
	defer func() {
		if s.elapsed == 0 && !s.started.IsZero() {
			s.elapsed = time.Since(s.started)
		}
		s.cancel()
	}()
	entries := s.entries
	if len(entries) == 0 {
		entries = []semanticEntry{s.entry}
	}
	if len(candidates) != len(entries) {
		return false, nil
	}
	for i, candidate := range candidates {
		entry, expected := candidate.entry, entries[i]
		if entry.ID != expected.ID || entry.Question != expected.Question || entry.Evidence != expected.Evidence || !sameSemanticFence(entry, expected) {
			return false, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	select {
	case result := <-s.result:
		s.elapsed = result.elapsed
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if result.err != nil {
			// Optional work losing admission must not reject a lookup whose
			// real search succeeded. Retry admission with its actual batch.
			if errors.Is(result.err, errSemanticDependencyBusy) {
				return false, nil
			}
			return true, result.err
		}
		if len(result.scores) == 0 && len(candidates) == 1 {
			candidates[0].logit, candidates[0].rerank = result.logit, result.rerank
		} else if len(result.scores) == len(candidates) {
			for i, score := range result.scores {
				candidates[i].logit, candidates[i].rerank = score.logit, score.rerank
			}
		} else {
			return true, errors.New("reranker 未返回完整批次")
		}
		return true, nil
	case <-ctx.Done():
		return true, ctx.Err()
	}
}
