package cache

import "sync/atomic"

// SemanticComputationMemoStats counts local model-work reuse, not answer hits
// or remote cancellation. Counts are cumulative across Reset; gauges are live.
type SemanticComputationMemoStats struct {
	Embedding        SemanticMemoStats `json:"embedding"`
	ProfileEmbedding SemanticMemoStats `json:"profile_embedding"`
	Rerank           SemanticMemoStats `json:"rerank"`
}

func (s *semanticCache) profileEmbeddingMemoSnapshot() SemanticMemoStats {
	s.embedMu.Lock()
	defer s.embedMu.Unlock()
	return s.profileMemoStats.snapshot(len(s.embedMemo), 0, 0)
}

type SemanticMemoStats struct {
	Hits               int64 `json:"hits"`
	Misses             int64 `json:"misses"`
	Joins              int64 `json:"joins"`
	Stores             int64 `json:"stores"`
	TTLEvictions       int64 `json:"ttl_evictions"`
	CapacityEvictions  int64 `json:"capacity_evictions"`
	ResetInvalidations int64 `json:"reset_invalidations"`
	LastWaiterCancels  int64 `json:"last_waiter_cancels"`
	Entries            int   `json:"entries"`
	Flights            int   `json:"flights"`
	Waiters            int   `json:"waiters"`
}

type semanticMemoCounters struct {
	hits, misses, joins, stores, ttlEvictions, capacityEvictions, resetInvalidations, lastWaiterCancels atomic.Int64
}

func (c *semanticMemoCounters) snapshot(entries, flights, waiters int) SemanticMemoStats {
	return SemanticMemoStats{Hits: c.hits.Load(), Misses: c.misses.Load(), Joins: c.joins.Load(), Stores: c.stores.Load(),
		TTLEvictions: c.ttlEvictions.Load(), CapacityEvictions: c.capacityEvictions.Load(),
		ResetInvalidations: c.resetInvalidations.Load(), LastWaiterCancels: c.lastWaiterCancels.Load(),
		Entries: entries, Flights: flights, Waiters: waiters}
}

func (f *semanticEmbeddingFlights) snapshot() SemanticMemoStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	waiters := 0
	for _, flight := range f.flights {
		waiters += len(flight.waiters)
	}
	return f.stats.snapshot(len(f.entries), len(f.flights), waiters)
}

func (m *semanticRerankMemo) snapshot() SemanticMemoStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	waiters := 0
	for _, flight := range m.flights {
		waiters += len(flight.waiters)
	}
	return m.stats.snapshot(len(m.entries), len(m.flights), waiters)
}
