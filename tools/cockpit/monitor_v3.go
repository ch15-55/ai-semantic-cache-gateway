package main

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
)

type v3Overview struct {
	SampledAt      time.Time            `json:"sampled_at"`
	Sources        map[string]string    `json:"sources"`
	Generation     *float64             `json:"generation"`
	Cascade        v3Cascade            `json:"cascade"`
	Cluster        v3Cluster            `json:"cluster"`
	PD             v3PD                 `json:"physical_pd"`
	SLO            map[string]v3SLOTier `json:"slo"`
	Protocols      v3Protocols          `json:"protocols"`
	PII            v3PII                `json:"pii"`
	Budget         v3Ledger             `json:"budget"`
	BudgetRejected map[string]float64   `json:"budget_rejected"`
}

type v3Cascade struct {
	Observed            bool    `json:"observed"`
	FastDirect          float64 `json:"fast_direct"`
	FastOriginRequests  float64 `json:"fast_origin_requests"`
	Escalated           float64 `json:"escalated"`
	EscalationRate      float64 `json:"escalation_rate"`
	RefusalBlocked      float64 `json:"refusal_blocked"`
	TruncatedBlocked    float64 `json:"truncated_blocked"`
	EstimatedFastCost   float64 `json:"estimated_fast_cost"`
	EstimatedStrongCost float64 `json:"estimated_strong_cost"`
	EstimatedSavings    float64 `json:"estimated_savings"`
}

type v3Cluster struct {
	AdmissionObserved bool                  `json:"admission_observed"`
	InflightLeases    float64               `json:"inflight_leases"`
	Rejected          float64               `json:"rejected"`
	SingleflightSaved float64               `json:"singleflight_saved"`
	L3Pools           map[string][]v3L3Node `json:"l3_pools"`
}

type v3L3Node struct {
	Endpoint string `json:"endpoint"`
	Breaker  string `json:"breaker"`
	Ready    bool   `json:"ready"`
}

type v3PD struct {
	Enabled   bool     `json:"enabled"`
	Prefill   v3PDPool `json:"prefill"`
	Decode    v3PDPool `json:"decode"`
	Fallbacks float64  `json:"fallbacks"`
}

type v3PDPool struct {
	Nodes    int   `json:"nodes"`
	Ready    int   `json:"ready"`
	Inflight int64 `json:"inflight"`
}

type v3SLOTier struct {
	Allowed float64 `json:"allowed"`
	Shed    float64 `json:"shed"`
	Errors  float64 `json:"errors"`
}

type v3Protocols struct {
	Endpoints           map[string]v3Protocol `json:"endpoints"`
	ReasoningTracks     uint64                `json:"reasoning_tracks"`
	ToolResultHits      float64               `json:"tool_result_hits"`
	ToolResultBypasses  float64               `json:"tool_result_bypasses"`
	MultimodalL3Skipped float64               `json:"multimodal_l3_skipped"`
}

type v3Protocol struct {
	Requests      float64            `json:"requests"`
	Hits          float64            `json:"hits"`
	CacheOutcomes map[string]float64 `json:"cache_outcomes"`
}

type v3PII struct {
	Total float64            `json:"total"`
	Rules map[string]float64 `json:"rules"`
}

func (a *app) v3Overview(ctx context.Context, site siteSettings, access v3Access) v3Overview {
	var metrics scrape
	var pd v3PD
	var ledger v3Ledger
	sources := map[string]string{"metrics": "unavailable", "instances": "unavailable"}
	var metricsOK, instancesOK bool
	var wg sync.WaitGroup
	wg.Go(func() {
		raw, code, err := fetch(ctx, a.probe, "GET", site.Gateway+"/metrics", "")
		if err == nil && code == 200 {
			metrics, err = parseScrape(raw)
			metricsOK = err == nil && len(metrics) != 0
			if !metricsOK {
				metrics = nil
			}
		}
	})
	wg.Go(func() {
		raw, code, err := fetch(ctx, a.probe, "GET", site.Gateway+"/debug/instances", site.GatewayKey)
		if err == nil && code == 200 {
			pd, instancesOK = v3PhysicalPools(raw)
		}
	})
	wg.Go(func() { ledger, _ = a.v3Budget(ctx, access) })
	wg.Wait()
	if metricsOK {
		sources["metrics"] = "ok"
	}
	if instancesOK {
		sources["instances"] = "ok"
	}
	sources["budget"] = ledger.Source
	pd.Fallbacks = v3Total(metrics, "routecache_disaggregated_pd_fallbacks_total", "")
	if metrics["routecache_disaggregated_pd_fallbacks_total"] == nil {
		pd.Fallbacks = v3Total(metrics, "routecache_disaggregated_pd_requests_total", "outcome", "fallback_unified")
	}
	return v3Overview{
		SampledAt: time.Now(), Sources: sources, Generation: v3Generation(metrics),
		Cascade: v3CascadeMetrics(metrics), Cluster: a.v3ClusterMetrics(metrics), PD: pd,
		SLO: v3SLOMetrics(metrics), Protocols: v3ProtocolMetrics(metrics), Budget: ledger,
		PII: v3PII{Total: v3Total(metrics, "routecache_pii_redactions_total", ""),
			Rules: v3Counts(metrics, "routecache_pii_redactions_total", "rule", "phone", "id_card", "email", "api_key")},
		BudgetRejected: v3Counts(metrics, "routecache_tenant_budget_rejected_total", "reason", "budget_exceeded", "tpm_exceeded"),
	}
}

func v3Total(m scrape, family, label string, allowed ...string) float64 {
	var total float64
	for _, item := range m[family].GetMetric() {
		if label != "" && !slices.Contains(allowed, metricLabel(item, label)) {
			continue
		}
		if v := finite(metricValue(item)); v != nil && *v >= 0 {
			total += *v
		}
	}
	return total
}

func v3Counts(m scrape, family, label string, keys ...string) map[string]float64 {
	counts := make(map[string]float64, len(keys))
	for _, key := range keys {
		counts[key] = 0
	}
	maps.Copy(counts, metricCounts(m, family, label, keys, nil))
	return counts
}

func v3Generation(m scrape) *float64 {
	for _, item := range m["routecache_config_generation"].GetMetric() {
		if v := metricValue(item); v >= 0 {
			return finite(v)
		}
	}
	return nil
}

func v3CascadeMetrics(m scrape) v3Cascade {
	const escalation = "routecache_cascade_escalations_total"
	const fastOutcomes = "routecache_cascade_fast_outcomes_total"
	out := v3Cascade{
		Observed:            m["routecache_cascade_decisions_total"] != nil,
		FastDirect:          v3Total(m, fastOutcomes, "outcome", "direct"),
		FastOriginRequests:  v3Total(m, fastOutcomes, ""),
		Escalated:           v3Total(m, escalation, ""),
		RefusalBlocked:      v3Total(m, escalation, "reason", "refusal"),
		TruncatedBlocked:    v3Total(m, escalation, "reason", "truncated"),
		EstimatedFastCost:   v3Total(m, "routecache_cascade_estimated_cost_total", "tier", "fast"),
		EstimatedStrongCost: v3Total(m, "routecache_cascade_estimated_cost_total", "tier", "strong"),
		EstimatedSavings:    v3Total(m, "routecache_cascade_estimated_cost_saved_total", ""),
	}
	if out.FastOriginRequests > 0 {
		out.EscalationRate = v3Total(m, fastOutcomes, "outcome", "escalated") / out.FastOriginRequests
	}
	return out
}

func (a *app) v3ClusterMetrics(m scrape) v3Cluster {
	const leases = "routecache_distributed_admission_inflight"
	out := v3Cluster{
		AdmissionObserved: m[leases] != nil || m["routecache_distributed_admission_total"] != nil,
		InflightLeases:    v3Total(m, leases, ""),
		Rejected:          v3Total(m, "routecache_distributed_admission_total", "outcome", "rejected"),
		SingleflightSaved: v3Total(m, "routecache_singleflight_distributed_total", "outcome", "follower_poll_hit", "follower_pubsub_hit"),
		L3Pools:           map[string][]v3L3Node{"embedding": {}, "reranker": {}},
	}
	for _, item := range m["routecache_l3_pool_breaker_state"].GetMetric() {
		role, endpoint := metricLabel(item, "role"), metricLabel(item, "endpoint")
		state := metricValue(item)
		if _, ok := out.L3Pools[role]; !ok || endpoint == "" || (state != 0 && state != 1 && state != 2) {
			continue
		}
		out.L3Pools[role] = append(out.L3Pools[role], v3L3Node{
			Endpoint: a.mask.text(endpoint), Breaker: [...]string{"closed", "open", "half_open"}[int(state)], Ready: state == 0,
		})
	}
	return out
}

func v3PhysicalPools(raw []byte) (v3PD, bool) {
	var state *struct {
		Enabled bool `json:"physical_pd_enabled"`
		Nodes   []struct {
			Role    string `json:"role"`
			Healthy bool   `json:"healthy"`
			Breaker string `json:"breaker"`
			Signals struct {
				Inflight int64 `json:"inflight"`
			} `json:"signals"`
		} `json:"instances"`
	}
	if json.Unmarshal(raw, &state) != nil || state == nil {
		return v3PD{}, false
	}
	out := v3PD{Enabled: state.Enabled}
	for _, node := range state.Nodes {
		var pool *v3PDPool
		switch node.Role {
		case "prefill":
			pool = &out.Prefill
		case "decode":
			pool = &out.Decode
		default:
			continue
		}
		pool.Nodes++
		pool.Inflight += max(0, node.Signals.Inflight)
		if node.Healthy && node.Breaker != "open" {
			pool.Ready++
		}
	}
	return out, true
}

func v3SLOMetrics(m scrape) map[string]v3SLOTier {
	out := make(map[string]v3SLOTier, 3)
	for _, tier := range []string{"gold", "silver", "bronze"} {
		counts := metricCounts(m, "routecache_slo_requests_total", "outcome", sloOutcomes, func(item *dto.Metric) bool {
			name := metricLabel(item, "tier")
			return name == tier || tier == "bronze" && name == "best-effort"
		})
		out[tier] = v3SLOTier{
			Allowed: counts["met"] + counts["missed_ttft"] + counts["missed_tpot"] + counts["missed_both"],
			Shed:    counts["shed"], Errors: counts["error"],
		}
	}
	return out
}

func v3ProtocolMetrics(m scrape) v3Protocols {
	out := v3Protocols{
		Endpoints:           make(map[string]v3Protocol, 3),
		ToolResultHits:      v3Total(m, "routecache_tool_result_cache_total", "outcome", "hit"),
		ToolResultBypasses:  v3Total(m, "routecache_tool_result_cache_total", "outcome", "denied_write", "bypass"),
		MultimodalL3Skipped: v3Total(m, "routecache_l3_input_skips_total", "reason", "multimodal"),
	}
	for _, item := range m["routecache_reasoning_ttft_seconds"].GetMetric() {
		out.ReasoningTracks += item.GetHistogram().GetSampleCount()
	}
	for path, protocol := range map[string]string{
		"/v1/chat/completions": "openai_chat", "/v1/responses": "openai_responses", "/v1/messages": "anthropic_messages",
	} {
		counts := metricCounts(m, "routecache_protocol_cache_outcomes_total", "outcome",
			[]string{"HIT", "MISS", "MERGED", "BYPASS", "DISABLED", "ERROR"},
			func(item *dto.Metric) bool { return metricLabel(item, "protocol") == protocol })
		if counts == nil {
			counts = map[string]float64{}
		}
		out.Endpoints[path] = v3Protocol{
			Requests: v3Total(m, "routecache_protocol_requests_total", "protocol", protocol), Hits: counts["HIT"], CacheOutcomes: counts,
		}
	}
	return out
}
