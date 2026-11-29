// 模块边界声明
// 职责 热更新、租户预算与输出脱敏指标。
// 接口文档 docs/interfaces/metrics.md

package metrics

import "github.com/prometheus/client_golang/prometheus"

type Governance struct {
	ConfigReloads  *prometheus.CounterVec
	Generation     prometheus.Gauge
	Spend          *prometheus.CounterVec
	Saved          *prometheus.CounterVec
	BudgetRejected *prometheus.CounterVec
	PIIRedactions  *prometheus.CounterVec
}

func (m *Metrics) registerGovernance() {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: name, Help: help}, labels)
	}
	g := Governance{
		ConfigReloads: counter("config_reloads_total", "Configuration reload attempts by outcome.", "outcome"),
		Generation: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: Namespace, Name: "config_generation", Help: "Active configuration generation.",
		}),
		Spend:          counter("tenant_spend_usd_total", "Tenant charges in USD since process startup.", "tenant", "model", "cache_hit"),
		Saved:          counter("tenant_cost_saved_usd_total", "Cache discounts in USD since process startup.", "tenant", "model"),
		BudgetRejected: counter("tenant_budget_rejected_total", "Admissions rejected by the tenant budget or TPM limit.", "tenant", "reason"),
		PIIRedactions:  counter("pii_redactions_total", "Masked or blocked output spans by rule and mode.", "rule", "mode"),
	}
	m.Governance = g
	m.registry.MustRegister(g.ConfigReloads, g.Generation, g.Spend, g.Saved, g.BudgetRejected, g.PIIRedactions)
	for _, outcome := range []string{"success", "validation_error", "io_error", "validated"} {
		g.ConfigReloads.WithLabelValues(outcome)
	}
}
