package metrics

import "github.com/prometheus/client_golang/prometheus"

func (m *Metrics) registerCacheTagMetrics() {
	m.cacheTagInvalidations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "cache_tag_invalidations_total",
		Help:      "Authenticated tag invalidation operations per cache layer and outcome.",
	}, []string{"layer", "outcome"})
	m.cacheTagDeleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "cache_tag_deleted_entries_total",
		Help:      "Cache entries physically deleted by tag invalidation receipts.",
	}, []string{"layer"})
	m.registry.MustRegister(m.cacheTagInvalidations, m.cacheTagDeleted)
}

func (m *Metrics) RecordCacheTagInvalidation(layer, outcome string, deleted int) {
	if m == nil {
		return
	}
	m.cacheTagInvalidations.WithLabelValues(layer, outcome).Inc()
	m.cacheTagDeleted.WithLabelValues(layer).Add(float64(deleted))
}
