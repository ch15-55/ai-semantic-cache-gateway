package cache

import (
	"context"
	"net/http"
)

// These are the existing equality filters; indexes change their execution,
// never the fences, candidates, scores or stored answers.
var semanticPayloadIndexFields = [...]string{
	"entry_kind", "tenant_scope", "model_scope", "revision_scope",
	"knowledge_scope", "constraint_scope", "extra_scope", "prompt_scope",
}

// Keep schema maintenance off the online query/probe path. Publishing the
// local snapshot first also preserves stage1 availability if indexing fails.
func (s *semanticCache) refreshIndexes(parent context.Context) {
	s.warmIndex(parent)
	select {
	case <-s.semanticQuiesceSignal():
		return
	default:
	}
	store, ok := s.store.(*qdrantSemanticStore)
	if !ok || parent.Err() != nil {
		return
	}
	budget := s.opts.Stage1.IndexRefresh
	if budget <= 0 {
		budget = s.opts.QueryBudget
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	if err := store.ensurePayloadIndexes(ctx); err != nil {
		// Optional schema permissions must not disable otherwise valid lookups.
		s.failures.Add(1)
	}
}

func (s *qdrantSemanticStore) ensurePayloadIndexes(ctx context.Context) error {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	client := s.client
	if _, bounded := ctx.Deadline(); bounded {
		background := *client
		background.Timeout = 0
		client = &background
	}
	for s.indexedFields < len(semanticPayloadIndexFields) {
		if err := ctx.Err(); err != nil {
			return err
		}
		body := map[string]string{
			"field_name":   semanticPayloadIndexFields[s.indexedFields],
			"field_schema": "keyword",
		}
		if err := s.doWithClient(ctx, client, http.MethodPut, "/index?wait=true", body, nil); err != nil {
			return err
		}
		s.indexedFields++
	}
	return nil
}
