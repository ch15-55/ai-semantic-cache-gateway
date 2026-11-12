package cache

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"sync"
	"time"
)

// semanticVectorLoader is optional second-stage metadata, separate from the
// vector-free Stage1 index. It must never return an answer or session history.
type semanticVectorLoader interface {
	LoadVectors(context.Context, int) ([]semanticEntry, error)
}

type semanticCacheVectors struct {
	mu           sync.Mutex
	generation   uint64
	entries      map[string]*list.Element
	order        *list.List
	warmReady    bool
	warmAttempts int64
	warmSuccess  int64
	warmErrors   int64
	warmResult   string
}

// These counters describe only optional full-snapshot warming. Entries is the
// current resident metadata count, including local profile additions; ready
// proves publication of a complete warm snapshot in this reset generation.
type semanticVectorWarmStats struct {
	Ready    bool
	Entries  int
	Attempts int64
	Success  int64
	Errors   int64
	Result   string
}

var (
	errSemanticVectorSnapshotIncomplete = errors.New("semantic vector snapshot is incomplete")
	errSemanticVectorSnapshotInvalid    = errors.New("semantic vector snapshot contains an invalid point")
)

func (c *semanticCacheVectors) warmStats(disabled bool) semanticVectorWarmStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := c.warmResult
	if result == "" {
		result = "not_started"
	}
	ready := c.warmReady
	if disabled {
		ready, result = false, "disabled"
	}
	return semanticVectorWarmStats{Ready: ready, Entries: len(c.entries), Attempts: c.warmAttempts,
		Success: c.warmSuccess, Errors: c.warmErrors, Result: result}
}

func (c *semanticCacheVectors) beginWarm() (uint64, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.warmAttempts++
	c.warmResult = "loading"
	return c.generation, c.warmAttempts
}

func (c *semanticCacheVectors) finishWarm(generation uint64, attempt int64, published bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		return
	}
	if err != nil {
		c.warmErrors++
	} else if published {
		c.warmSuccess++
	}
	// A completed older attempt must not replace the latest attempt's status.
	if attempt != c.warmAttempts {
		return
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		c.warmResult = "timeout"
	case errors.Is(err, context.Canceled):
		c.warmResult = "canceled"
	case errors.Is(err, errSemanticResponseTooLarge):
		c.warmResult = "too_large"
	case errors.Is(err, errSemanticVectorSnapshotIncomplete):
		c.warmResult = "incomplete"
	case errors.Is(err, errSemanticVectorSnapshotInvalid):
		c.warmResult = "invalid"
	case err != nil:
		c.warmResult = "error"
	case published:
		c.warmResult = "ready"
	default:
		c.warmResult = "superseded"
	}
}

func (c *semanticCacheVectors) epoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

func semanticVectorCapacity(opts SemanticOptions) int {
	return min(opts.MaxEntries, opts.Stage1.IndexMaxEntries)
}

func semanticVectorMetadata(entry semanticEntry) semanticEntry {
	return semanticEntry{ID: entry.ID, TenantScope: entry.TenantScope, ModelScope: entry.ModelScope, RevisionScope: entry.RevisionScope, KnowledgeScope: entry.KnowledgeScope, ConstraintScope: entry.ConstraintScope, ExtraScope: entry.ExtraScope, PromptScope: entry.PromptScope, Question: entry.Question, Evidence: entry.Evidence, taskContextFree: entry.taskContextFree && entry.Session == "" && entry.Evidence == "", Slots: cloneStringMap(entry.Slots), Vector: append([]float64(nil), entry.Vector...), StoredAt: entry.StoredAt, ExpiresAt: entry.ExpiresAt}
}

func (c *semanticCacheVectors) add(entry semanticEntry, opts SemanticOptions, generation uint64) {
	limit := semanticVectorCapacity(opts)
	if limit <= 0 || entry.ID == "" || !entry.ExpiresAt.After(time.Now()) || !validSemanticEmbeddingVector(entry.Vector) {
		return
	}
	metadata := semanticVectorMetadata(entry)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation {
		return
	}
	if c.entries == nil {
		c.entries = make(map[string]*list.Element)
		c.order = list.New()
	}
	if element := c.entries[entry.ID]; element != nil {
		element.Value = metadata
		c.order.MoveToBack(element)
	} else {
		c.entries[entry.ID] = c.order.PushBack(metadata)
	}
	for len(c.entries) > limit {
		oldest := c.order.Front()
		delete(c.entries, oldest.Value.(semanticEntry).ID)
		c.order.Remove(oldest)
	}
}

func (c *semanticCacheVectors) load(ctx context.Context, entries []semanticEntry, opts SemanticOptions, generation uint64) bool {
	if ctx.Err() != nil {
		return false
	}
	next := &semanticCacheVectors{}
	for _, entry := range entries {
		next.add(entry, opts, 0)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() == nil && generation == c.generation {
		c.entries, c.order = next.entries, next.order
		c.warmReady = true
		return true
	}
	return false
}

func (c *semanticCacheVectors) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.entries, c.order = nil, nil
	c.warmReady = false
	c.warmAttempts, c.warmSuccess, c.warmErrors = 0, 0, 0
	c.warmResult = ""
}

func (c *semanticCacheVectors) predict(ctx context.Context, query semanticEntry, vector []float64, ids []string, opts SemanticOptions) []semanticEntry {
	if ctx.Err() != nil || query.Session != "" || len(ids) < 2 || !validSemanticEmbeddingVector(vector) {
		return nil
	}
	now := time.Now()
	c.mu.Lock()
	items := make([]semanticEntry, 0, len(ids))
	for _, id := range ids {
		if ctx.Err() != nil {
			c.mu.Unlock()
			return nil
		}
		element := c.entries[id]
		if element == nil {
			c.mu.Unlock()
			return nil
		}
		entry := element.Value.(semanticEntry)
		if !entry.ExpiresAt.After(now) || !sameSemanticFence(query, entry) || len(entry.Vector) != len(vector) {
			c.mu.Unlock()
			return nil
		}
		items = append(items, entry)
	}
	c.mu.Unlock()
	// Sorting approximates only the remote shortlist. Native Qdrant scores and
	// the real candidate pool remain authoritative in lookup.
	type scoredEntry struct {
		entry semanticEntry
		score float64
	}
	scored := make([]scoredEntry, len(items))
	for i, entry := range items {
		if ctx.Err() != nil {
			return nil
		}
		scored[i] = scoredEntry{entry: entry, score: cosine(vector, entry.Vector)}
	}
	sort.SliceStable(scored, func(i, j int) bool { return scored[i].score > scored[j].score })
	for i := range items {
		items[i] = scored[i].entry
	}
	limit := maxInt(opts.DenseCandidates, opts.SparseCandidates)
	if limit <= 0 {
		return nil
	}
	if len(items) > limit {
		items = items[:limit]
	}
	candidates, _ := hybridCandidates(query, vector, items, opts)
	candidates = shortlistForRerank(candidates, opts.RerankCandidates)
	// Do not occupy a model slot for a prediction that cannot pass the real
	// lookup's existing veto. Actual remote retrieval is still required.
	if semanticCertainRejection(query, candidates, opts.Score.Threshold) != 0 {
		return nil
	}
	if ctx.Err() != nil || len(candidates) == 0 {
		return nil
	}
	documents := make([]semanticEntry, len(candidates))
	for i, candidate := range candidates {
		entry := candidate.entry
		entry.Vector, entry.Slots = nil, nil
		entry.StoredAt, entry.ExpiresAt = time.Time{}, time.Time{}
		documents[i] = entry
	}
	return documents
}

func (s *semanticCache) warmCacheVectors(parent context.Context) {
	if s.opts.DisableVectorSnapshotWarm {
		return
	}
	loader, ok := s.store.(semanticVectorLoader)
	if !ok || semanticVectorCapacity(s.opts) <= 0 {
		return
	}
	generation, attempt := s.cacheVectors.beginWarm()
	ctx, cancel := context.WithTimeout(parent, s.opts.QueryBudget)
	defer cancel()
	entries, err := loader.LoadVectors(ctx, semanticVectorCapacity(s.opts))
	published := false
	if err == nil {
		published = s.cacheVectors.load(ctx, entries, s.opts, generation)
		if !published {
			err = ctx.Err()
		}
	}
	// Optional warm failures never alter lookup failures, timeouts or breakers.
	s.cacheVectors.finishWarm(generation, attempt, published, err)
}

func (s *semanticMemoryStore) LoadVectors(ctx context.Context, limit int) ([]semanticEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]semanticEntry, 0, len(s.items))
	for _, entry := range s.items {
		if entry.ExpiresAt.After(time.Now()) {
			entries = append(entries, semanticVectorMetadata(entry))
		}
		if limit > 0 && len(entries) >= limit {
			break
		}
	}
	return entries, nil
}

func (s *qdrantSemanticStore) LoadVectors(ctx context.Context, limit int) ([]semanticEntry, error) {
	if limit <= 0 {
		return nil, errors.New("semantic vector snapshot requires a bounded limit")
	}
	body := map[string]any{"filter": map[string]any{"must": []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}}}, "limit": limit, "with_vector": true, "with_payload": map[string]any{"include": []string{"tenant_scope", "model_scope", "revision_scope", "knowledge_scope", "constraint_scope", "extra_scope", "prompt_scope", "question", "evidence", "slots", "stored_at", "expires_at", "profile_identity_version", "closed_context_free"}}}
	var out struct {
		Result struct {
			Points []struct {
				ID      string         `json:"id"`
				Payload map[string]any `json:"payload"`
				Vector  []float64      `json:"vector"`
			} `json:"points"`
			NextPageOffset json.RawMessage `json:"next_page_offset"`
		} `json:"result"`
	}
	if err := s.do(ctx, http.MethodPost, "/points/scroll", body, &out); err != nil {
		return nil, err
	}
	if offset := bytes.TrimSpace(out.Result.NextPageOffset); len(offset) > 0 && !bytes.Equal(offset, []byte("null")) {
		return nil, errSemanticVectorSnapshotIncomplete
	}
	entries := make([]semanticEntry, 0, len(out.Result.Points))
	for _, point := range out.Result.Points {
		entry, ok := qdrantEntry(point.Payload)
		if !ok || point.ID == "" || !validSemanticEmbeddingVector(point.Vector) {
			return nil, errSemanticVectorSnapshotInvalid
		}
		entry.ID, entry.Vector = point.ID, point.Vector
		entries = append(entries, semanticVectorMetadata(entry))
	}
	return entries, nil
}
