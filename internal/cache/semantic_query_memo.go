package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"
)

// SemanticQueryMemoOptions is disabled by default. Decisions are scoped to the
// complete SemanticInput and a local collection publication generation.
type SemanticQueryMemoOptions struct {
	MaxBytes int64
	Enabled  bool
	Capacity int
	HitTTL   time.Duration
	MissTTL  time.Duration
}

type semanticQueryMemoEntry struct {
	key        [sha256.Size]byte
	generation uint64
	expires    time.Time
	result     SemanticLookupResult
}

type semanticQueryMemo struct {
	bytes                       int64
	mu                          sync.Mutex
	generation                  uint64
	entries                     map[[sha256.Size]byte]*list.Element
	order                       list.List
	hits, misses, invalidations int64
	positiveHits, negativeHits  int64
}

func (o SemanticQueryMemoOptions) validate() error {
	if o.Enabled && (o.Capacity <= 0 || o.MaxBytes <= 0 || o.HitTTL <= 0 || o.MissTTL <= 0) {
		return errors.New("invalid semantic query memo capacity or TTL")
	}
	return nil
}

func (m *semanticQueryMemo) epoch() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.generation
}

func (m *semanticQueryMemo) clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.generation++
	m.invalidations++
	m.entries = nil
	m.bytes = 0
	m.order.Init()
}

func cloneSemanticDecision(result SemanticLookupResult) SemanticLookupResult {
	result.Observation = nil
	result.ambiguousWriteback = nil
	if result.Entry != nil {
		entry := *result.Entry
		entry.Value = append([]byte(nil), entry.Value...)
		entry.semanticDelivery = nil
		result.Entry = &entry
	}
	return result
}

func (m *semanticQueryMemo) get(ctx context.Context, key [sha256.Size]byte, now time.Time) (SemanticLookupResult, bool) {
	if ctx.Err() != nil {
		return SemanticLookupResult{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	element := m.entries[key]
	if element != nil {
		entry := element.Value.(semanticQueryMemoEntry)
		if entry.generation == m.generation && entry.expires.After(now) && (!entry.result.Hit || (entry.result.Entry != nil && entry.result.Entry.ExpiresAt.After(now))) {
			m.order.MoveToFront(element)
			m.hits++
			if entry.result.Hit {
				m.positiveHits++
			} else {
				m.negativeHits++
			}
			return cloneSemanticDecision(entry.result), true
		}
		delete(m.entries, key)
		m.bytes -= semanticDecisionBytes(entry.result)
		m.order.Remove(element)
	}
	m.misses++
	return SemanticLookupResult{}, false
}

func semanticDecisionMemoizable(result SemanticLookupResult) bool {
	if result.Shadow || result.Promoted || result.Failed || result.TimedOut {
		return false
	}
	if result.Hit {
		return result.Layer == "L3" && result.Entry != nil
	}
	switch result.Reason {
	case "no_candidates", "no_fence_entries", "slot_conflict", "low_score", "low_margin", "target_mismatch":
		return true
	}
	return false
}

func (m *semanticQueryMemo) put(ctx context.Context, key [sha256.Size]byte, generation uint64, now time.Time, result SemanticLookupResult, opts SemanticQueryMemoOptions) {
	if !opts.Enabled || ctx.Err() != nil || !semanticDecisionMemoizable(result) {
		return
	}
	if semanticDecisionBytes(result) > opts.MaxBytes {
		return
	}
	ttl := opts.MissTTL
	if result.Hit {
		ttl = opts.HitTTL
	}
	expires := now.Add(ttl)
	if result.Hit && result.Entry.ExpiresAt.Before(expires) {
		expires = result.Entry.ExpiresAt
	}
	if !expires.After(now) {
		return
	}
	entry := semanticQueryMemoEntry{key: key, generation: generation, expires: expires, result: cloneSemanticDecision(result)}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx.Err() != nil || generation != m.generation {
		return
	}
	if m.entries == nil {
		m.entries = make(map[[sha256.Size]byte]*list.Element)
	}
	if old := m.entries[key]; old != nil {
		m.bytes -= semanticDecisionBytes(old.Value.(semanticQueryMemoEntry).result)
		m.order.Remove(old)
	}
	m.entries[key] = m.order.PushFront(entry)
	m.bytes += semanticDecisionBytes(result)
	for len(m.entries) > opts.Capacity || m.bytes > opts.MaxBytes {
		old := m.order.Back()
		m.bytes -= semanticDecisionBytes(old.Value.(semanticQueryMemoEntry).result)
		delete(m.entries, old.Value.(semanticQueryMemoEntry).key)
		m.order.Remove(old)
	}
}

func semanticDecisionBytes(result SemanticLookupResult) int64 {
	if result.Entry == nil {
		return 0
	}
	return int64(len(result.Entry.Value))
}
