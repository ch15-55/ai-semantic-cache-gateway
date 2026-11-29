package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// RegisterPrefixKVEvents registers the engine-event metrics once at startup.
// Inventory and liveness are sampled when scraped so expiry needs no poller.
func (m *Metrics) RegisterPrefixKVEvents(read func(func(string, int, bool))) func(string, string, int, time.Duration) {
	events := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Subsystem: "prefix", Name: "kv_events_total",
		Help: "Engine KV delta events applied to the prefix directory.",
	}, []string{"instance", "type"})
	blocks := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Subsystem: "prefix", Name: "kv_event_blocks_total",
		Help: "Block hashes carried by applied engine KV delta events.",
	}, []string{"instance", "type"})
	lag := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace, Subsystem: "prefix", Name: "kv_event_lag_seconds",
		Help:    "Time from engine event timestamp to gateway receive time.",
		Buckets: []float64{.00005, .0001, .00025, .0005, .001, .002, .004, .008, .016, .032, .064, .128, .256, .512, 1, 2, 5},
	}, []string{"instance", "type"})
	m.registry.MustRegister(events, blocks, lag, kvEventGauges{
		read: read,
		blocks: prometheus.NewDesc("routecache_prefix_kv_confirmed_blocks",
			"Confirmed resident blocks in a fresh engine KV view.", []string{"instance"}, nil),
		connected: prometheus.NewDesc("routecache_prefix_kv_stream_connected",
			"Whether the instance has a fresh engine KV event view.", []string{"instance"}, nil),
	})
	return func(instance, kind string, count int, delay time.Duration) {
		events.WithLabelValues(instance, kind).Inc()
		blocks.WithLabelValues(instance, kind).Add(float64(count))
		lag.WithLabelValues(instance, kind).Observe(delay.Seconds())
	}
}

type kvEventGauges struct {
	read              func(func(string, int, bool))
	blocks, connected *prometheus.Desc
}

func (g kvEventGauges) Describe(ch chan<- *prometheus.Desc) {
	ch <- g.blocks
	ch <- g.connected
}

func (g kvEventGauges) Collect(ch chan<- prometheus.Metric) {
	g.read(func(instance string, blocks int, connected bool) {
		online := 0.0
		if connected {
			online = 1
		}
		ch <- prometheus.MustNewConstMetric(g.blocks, prometheus.GaugeValue, float64(blocks), instance)
		ch <- prometheus.MustNewConstMetric(g.connected, prometheus.GaugeValue, online, instance)
	})
}
