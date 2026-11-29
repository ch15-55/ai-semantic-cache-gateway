package metrics

import (
	"slices"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var sloTiers = [...]string{"gold", "silver", "best-effort"}
var sloOutcomes = [...]string{"met", "missed_ttft", "missed_tpot", "missed_both", "shed", "error"}

type sloCollector struct {
	mu       sync.Mutex
	active   bool
	counts   [len(sloTiers)][len(sloOutcomes)]uint64
	requests *prometheus.Desc
	ratio    *prometheus.Desc
}

func (m *Metrics) registerAgentMetrics() {
	m.cacheToolPolicy = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "routecache_cache_tool_policy_total",
		Help: "Exact-cache tool allowlist decisions by outcome.",
	}, []string{"outcome"})
	m.slo = &sloCollector{
		requests: prometheus.NewDesc("routecache_slo_requests_total", "Completed chat requests by SLO outcome.", []string{"tier", "outcome"}, nil),
		ratio:    prometheus.NewDesc("routecache_slo_goodput_ratio", "Cumulative fraction of chat requests meeting both SLO budgets.", []string{"tier"}, nil),
	}
	m.registry.MustRegister(m.cacheToolPolicy, m.slo)
}

func (m *Metrics) RecordToolPolicy(outcome string) {
	if m == nil || m.cacheToolPolicy == nil {
		return
	}
	switch outcome {
	case "allowed_readonly", "denied_write", "denied_all", "denied_invalid":
		m.cacheToolPolicy.WithLabelValues(outcome).Inc()
	}
}

func (m *Metrics) RecordSLO(tier, outcome string) {
	if m == nil || m.slo == nil {
		return
	}
	i, j := slices.Index(sloTiers[:], tier), slices.Index(sloOutcomes[:], outcome)
	if i < 0 || j < 0 {
		return
	}
	m.slo.mu.Lock()
	m.slo.active = true
	m.slo.counts[i][j]++
	m.slo.mu.Unlock()
}

type SLOTierStats struct {
	Total uint64  `json:"total"`
	Met   uint64  `json:"slo_met"`
	Shed  uint64  `json:"slo_shed"`
	Ratio float64 `json:"goodput_ratio"`
}

func (m *Metrics) SLOSnapshot() map[string]SLOTierStats {
	if m == nil || m.slo == nil {
		return nil
	}
	counts, _ := m.slo.snapshot()
	stats := make(map[string]SLOTierStats, len(sloTiers))
	for i, tier := range sloTiers {
		stats[tier] = summarizeSLO(counts[i])
	}
	return stats
}

func summarizeSLO(counts [len(sloOutcomes)]uint64) SLOTierStats {
	stats := SLOTierStats{Met: counts[0], Shed: counts[4]}
	for _, count := range counts {
		stats.Total += count
	}
	if stats.Total != 0 {
		stats.Ratio = float64(stats.Met) / float64(stats.Total)
	}
	return stats
}

func (c *sloCollector) snapshot() ([len(sloTiers)][len(sloOutcomes)]uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts, c.active
}

func (c *sloCollector) Describe(out chan<- *prometheus.Desc) {
	out <- c.requests
	out <- c.ratio
}

func (c *sloCollector) Collect(out chan<- prometheus.Metric) {
	counts, active := c.snapshot()
	if !active {
		return
	}
	for i, tier := range sloTiers {
		for j, outcome := range sloOutcomes {
			out <- prometheus.MustNewConstMetric(c.requests, prometheus.CounterValue, float64(counts[i][j]), tier, outcome)
		}
		out <- prometheus.MustNewConstMetric(c.ratio, prometheus.GaugeValue, summarizeSLO(counts[i]).Ratio, tier)
	}
}
