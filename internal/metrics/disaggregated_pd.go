package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type disaggregatedPDMetrics struct {
	requests         *prometheus.CounterVec
	fallbacks        *prometheus.CounterVec
	prefill, handoff *prometheus.HistogramVec
}

func (m *Metrics) registerDisaggregatedPD() {
	m.disaggregatedPD = disaggregatedPDMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "disaggregated_pd_requests_total", Help: "Terminal outcomes for requests using disaggregated PD routing.",
		}, []string{"model", "outcome"}),
		fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace, Name: "disaggregated_pd_fallbacks_total", Help: "Prefill failures that switched routing to the unified pool.",
		}, []string{"model"}),
		prefill: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "disaggregated_pd_prefill_seconds", Help: "Prefill upstream round-trip duration.",
		}, []string{"model"}),
		handoff: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace, Name: "disaggregated_pd_handoff_seconds", Help: "Gateway time from the prefill response to decode dispatch.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
		}, []string{"model"}),
	}
	m.registry.MustRegister(m.disaggregatedPD.requests, m.disaggregatedPD.fallbacks, m.disaggregatedPD.prefill, m.disaggregatedPD.handoff)
}

func (m *Metrics) RecordPDFallback(model string) {
	if m != nil {
		m.disaggregatedPD.fallbacks.WithLabelValues(model).Inc()
	}
}

func (m *Metrics) RecordDisaggregatedPD(model, outcome string) {
	if m != nil {
		m.disaggregatedPD.requests.WithLabelValues(model, outcome).Inc()
	}
}

func (m *Metrics) ObservePDPrefill(model string, elapsed time.Duration) {
	if m != nil {
		m.disaggregatedPD.prefill.WithLabelValues(model).Observe(elapsed.Seconds())
	}
}

func (m *Metrics) ObservePDHandoff(model string, elapsed time.Duration) {
	if m != nil {
		m.disaggregatedPD.handoff.WithLabelValues(model).Observe(elapsed.Seconds())
	}
}
