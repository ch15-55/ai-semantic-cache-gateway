package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type protocolMetrics struct {
	requests      *prometheus.CounterVec
	reasoningTTFT *prometheus.HistogramVec
	contentTTFT   *prometheus.HistogramVec
	toolResults   *prometheus.CounterVec
	cacheOutcomes *prometheus.CounterVec
	l3Skips       *prometheus.CounterVec
}

func (m *Metrics) registerProtocolMetrics() {
	m.protocols.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "protocol_requests_total", Help: "Inference requests by API protocol, stream flag and status.",
	}, []string{"protocol", "stream", "status"})
	m.protocols.reasoningTTFT = reasoningHistogram("reasoning_ttft_seconds", "Time to first upstream reasoning character in seconds.")
	m.protocols.contentTTFT = reasoningHistogram("content_ttft_seconds", "Time to first upstream answer character in seconds.")
	m.protocols.toolResults = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "tool_result_cache_total", Help: "Tool result cache events by outcome.",
	}, []string{"outcome"})
	m.protocols.cacheOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "protocol_cache_outcomes_total", Help: "Inference cache outcomes by public protocol.",
	}, []string{"protocol", "outcome"})
	m.protocols.l3Skips = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Name: "l3_input_skips_total", Help: "Inference requests skipped by the L3 input guard.",
	}, []string{"reason"})
	m.registry.MustRegister(m.protocols.requests, m.protocols.reasoningTTFT, m.protocols.contentTTFT,
		m.protocols.toolResults, m.protocols.cacheOutcomes, m.protocols.l3Skips)
}

func (m *Metrics) RecordProtocolCache(protocol string, outcome CacheResult) {
	m.protocols.cacheOutcomes.WithLabelValues(protocol, string(outcome)).Inc()
}

func (m *Metrics) RecordL3InputSkip(reason string) {
	m.protocols.l3Skips.WithLabelValues(reason).Inc()
}

func reasoningHistogram(name, help string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace, Name: name, Help: help,
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120},
	}, []string{"model"})
}

func (m *Metrics) RecordProtocolRequest(protocol string, stream bool, status int) {
	if m != nil && status != 0 {
		m.protocols.requests.WithLabelValues(protocol, strconv.FormatBool(stream), strconv.Itoa(status)).Inc()
	}
}

func (m *Metrics) ObserveReasoningTTFT(model string, reasoning bool, elapsed time.Duration) {
	if m == nil || model == "" {
		return
	}
	histogram := m.protocols.contentTTFT
	if reasoning {
		histogram = m.protocols.reasoningTTFT
	}
	histogram.WithLabelValues(model).Observe(elapsed.Seconds())
}

func (m *Metrics) RecordToolResultCache(outcome string, count int) {
	if m != nil && count > 0 {
		m.protocols.toolResults.WithLabelValues(outcome).Add(float64(count))
	}
}
