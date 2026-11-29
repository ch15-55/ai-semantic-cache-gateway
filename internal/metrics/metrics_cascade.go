package metrics

import "github.com/prometheus/client_golang/prometheus"

type cascadeCounters struct {
	decisions, escalations, cost, saved *prometheus.CounterVec
	fastOutcomes                        *prometheus.CounterVec
}

func (m *Metrics) registerCascadeMetrics() {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: name, Help: help}, labels)
	}
	m.cascade = cascadeCounters{
		decisions:    counter("cascade_decisions_total", "Initial cascade decisions, including cache hits.", "entry_model", "tier", "reason"),
		escalations:  counter("cascade_escalations_total", "Requests escalated from fast to strong before delivery.", "entry_model", "reason"),
		cost:         counter("cascade_estimated_cost_total", "Estimated cost of all dispatched model attempts, including discarded attempts.", "entry_model", "tier"),
		saved:        counter("cascade_estimated_cost_saved_total", "Positive estimated savings on successful origin responses versus one strong attempt.", "entry_model"),
		fastOutcomes: counter("cascade_fast_outcomes_total", "Origin requests evaluated on the fast tier by final outcome.", "entry_model", "outcome"),
	}
	m.registry.MustRegister(m.cascade.decisions, m.cascade.escalations, m.cascade.cost, m.cascade.saved, m.cascade.fastOutcomes)
}

func (m *Metrics) RecordCascadeFastOutcome(entry, outcome string) {
	if m != nil {
		m.cascade.fastOutcomes.WithLabelValues(entry, outcome).Inc()
	}
}

func (m *Metrics) RecordCascade(entry, tier, decision, escalation string, fast, strong, saved float64) {
	if m == nil {
		return
	}
	m.cascade.decisions.WithLabelValues(entry, tier, decision).Inc()
	if escalation != "" {
		m.cascade.escalations.WithLabelValues(entry, escalation).Inc()
	}
	m.cascade.cost.WithLabelValues(entry, "fast").Add(fast)
	m.cascade.cost.WithLabelValues(entry, "strong").Add(strong)
	m.cascade.saved.WithLabelValues(entry).Add(saved)
}
