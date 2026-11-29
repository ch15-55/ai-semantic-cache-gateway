// 模块边界声明
// 职责 L3 存储接口与内存实现。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"sync"
	"time"
)

type semanticTask struct {
	in          SemanticInput
	value       []byte
	contentType string
	origin      AnswerOrigin
	generation  uint64
	pending     *semanticPendingProfile
}

type semanticStore interface {
	Search(context.Context, semanticEntry, []float64, int) (semanticSearchOutcome, error)
	Put(context.Context, semanticEntry) error
	Probe(context.Context, []float64) error
	PurgeExpired(time.Time) int
	Reset()
}

// semanticSearchOutcome carries the candidates plus the reasons a stored point
// was discarded locally.  Qdrant already filters server-side, but M8 rechecks
// every fence locally; counting those rechecks is what turns "no candidates"
// into an actionable diagnosis.
type semanticSearchOutcome struct {
	SparseItems       []semanticEntry
	IndependentSparse bool
	Items             []semanticEntry
	FenceRejected     int
	ExpiredRejected   int
}

// semanticMemoryStore is intentionally bounded.  It is used for local shadow
// evaluation and tests; enforce configurations are rejected by M0 when they
// select it, but keeping the implementation complete makes shadow useful
// without a Qdrant installation.
type semanticMemoryStore struct {
	mu    sync.Mutex
	max   int
	items map[string]semanticEntry
	tags  *tagIndex
}

func newSemanticMemoryStore(max int) *semanticMemoryStore {
	return &semanticMemoryStore{max: max, items: make(map[string]semanticEntry)}
}

func (s *semanticMemoryStore) Search(_ context.Context, q semanticEntry, _ []float64, limit int) (semanticSearchOutcome, error) {
	return s.search(q, limit, nil)
}

// SearchWithin 只在给定 id 集合内检索（第一阶段的候选收窄）。
func (s *semanticMemoryStore) SearchWithin(_ context.Context, q semanticEntry, _ []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	if len(ids) == 0 {
		return s.search(q, limit, nil)
	}
	allow := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		allow[id] = struct{}{}
	}
	return s.search(q, limit, allow)
}

func (s *semanticMemoryStore) search(q semanticEntry, limit int, allow map[string]struct{}) (semanticSearchOutcome, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := semanticSearchOutcome{Items: make([]semanticEntry, 0, limit)}
	var diagnosticRows []map[string]any
	diagnosticReturned := 0
	for id, e := range s.items {
		if q.diagnostic != nil && (allow == nil || func() bool { _, ok := allow[id]; return ok }()) {
			diagnosticReturned++
			if len(diagnosticRows) < semanticDiagnosticWireLimit {
				row := semanticDiagnosticCandidate(q, e, id, 0, true, now)
				row["profile_payload_sha256"] = semanticDiagnosticDigest(e)
				row["vector_digest_known"] = len(e.Vector) > 0
				diagnosticRows = append(diagnosticRows, row)
			}
		}
		if !e.ExpiresAt.After(now) {
			s.deleteLocked(id)
			out.ExpiredRejected++
			continue
		}
		if allow != nil {
			if _, ok := allow[id]; !ok {
				continue
			}
		}
		if !sameSemanticFence(q, e) {
			out.FenceRejected++
			continue
		}
		out.Items = append(out.Items, cloneSemanticEntry(e))
	}
	semanticDiagnosticSearch(q, diagnosticRows, diagnosticReturned, "memory_iteration_not_ANN_rank", now)
	return out, nil
}

// Load 把已有条目的元数据交给第一阶段的本地索引。它只读内存里的既有条目，
// 顺序不确定（map 迭代），因此调用方不得依赖顺序。
func (s *semanticMemoryStore) Load(_ context.Context, limit int) ([]semanticEntry, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]semanticEntry, 0, len(s.items))
	for _, e := range s.items {
		if !e.ExpiresAt.After(now) {
			continue
		}
		out = append(out, cloneSemanticEntry(e))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *semanticMemoryStore) Put(_ context.Context, e semanticEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.tags.add(e.ID, e.tagRefs) {
		return errTagCapacity
	}
	if _, ok := s.items[e.ID]; !ok && len(s.items) >= s.max {
		var oldest string
		var at time.Time
		for id, item := range s.items {
			if oldest == "" || item.StoredAt.Before(at) {
				oldest, at = id, item.StoredAt
			}
		}
		s.deleteLocked(oldest)
	}
	s.items[e.ID] = cloneSemanticEntry(e)
	return nil
}

func (s *semanticMemoryStore) Probe(context.Context, []float64) error { return nil }

func (s *semanticMemoryStore) PurgeExpired(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, e := range s.items {
		if !e.ExpiresAt.After(now) {
			s.deleteLocked(id)
			n++
		}
	}
	return n
}

func (s *semanticMemoryStore) Reset() {
	s.mu.Lock()
	s.tags.clear()
	s.items = make(map[string]semanticEntry)
	s.mu.Unlock()
}

func (s *semanticMemoryStore) deleteLocked(id string) {
	s.tags.remove(id, s.items[id].tagRefs)
	delete(s.items, id)
}

func (s *semanticMemoryStore) deleteTags(tags tagSet) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.tags.members(tags)
	for id := range ids {
		s.deleteLocked(id)
	}
	return len(ids)
}
