package main

import (
	"encoding/json"
	"maps"
	"slices"

	dto "github.com/prometheus/client_model/go"
)

var (
	kvTypes      = []string{"stored", "removed", "cleared"}
	pdDecisions  = []string{"prefill_isolated", "decode_protected", "prefix_exempt", "fallback"}
	sloTiers     = []string{"gold", "silver", "best-effort"}
	sloOutcomes  = []string{"met", "missed_ttft", "missed_tpot", "missed_both", "shed", "error"}
	toolOutcomes = []string{"allowed_readonly", "denied_write", "denied_all", "denied_invalid"}
)

type kvReplica struct {
	ID              string `json:"instance_id"`
	Connected       bool   `json:"connected"`
	ConfirmedBlocks int64  `json:"confirmed_blocks"`
}

type kvTelemetry struct {
	Observed        bool               `json:"observed"`
	AffinityEnabled *bool              `json:"affinity_enabled,omitempty"`
	ConfirmedBlocks int64              `json:"confirmed_blocks"`
	Connected       int                `json:"connected"`
	Instances       []kvReplica        `json:"instances"`
	Events          map[string]float64 `json:"events"`
}

type pdState struct {
	Role    string `json:"role"`
	Prefill int64  `json:"prefill_inflight_tokens"`
	Decode  int64  `json:"active_decode"`
}

type sloTier struct {
	Ratio    *float64           `json:"goodput_ratio"`
	Outcomes map[string]float64 `json:"outcomes"`
}

type l3Telemetry struct {
	Observed     bool  `json:"observed"`
	Enabled      bool  `json:"enabled"`
	SemanticHits int64 `json:"semantic_hits"`
	BreakerSkips int64 `json:"breaker_skips"`
	BreakerState int   `json:"breaker_state"`
	Shadow       bool  `json:"shadow"`
	Stores       int64 `json:"stores"`
	Indexed      int64 `json:"indexed"`
}

type engineTelemetry struct {
	KV    kvTelemetry        `json:"kv_events"`
	PD    map[string]float64 `json:"soft_pd_decisions"`
	SLO   map[string]sloTier `json:"slo"`
	Tools map[string]float64 `json:"tool_policy"`
	L3    l3Telemetry        `json:"l3"`
}

func metricCounts(m scrape, family, label string, allowed []string, match func(*dto.Metric) bool) map[string]float64 {
	var counts map[string]float64
	for _, item := range m[family].GetMetric() {
		if match != nil && !match(item) {
			continue
		}
		name := metricLabel(item, label)
		for _, key := range allowed {
			if name == key {
				if v := finite(metricValue(item)); v != nil && *v >= 0 {
					if counts == nil {
						counts = make(map[string]float64, len(allowed))
					}
					counts[key] += *v
				}
				break
			}
		}
	}
	return counts
}

func (a *app) telemetry(m scrape, model string, replicas []replica, affinity, cache []byte) engineTelemetry {
	t := engineTelemetry{
		PD: metricCounts(m, "routecache_soft_pd_decisions_total", "role", pdDecisions,
			func(item *dto.Metric) bool { return forModel(item, model) }),
		Tools: metricCounts(m, "routecache_cache_tool_policy_total", "outcome", toolOutcomes, nil),
		SLO:   readSLOTiers(m),
		L3:    readL3(cache),
	}
	t.KV = a.readKV(m, affinity)
	for _, node := range replicas {
		if node.SoftPD != nil && t.PD == nil {
			t.PD = make(map[string]float64)
		}
	}
	return t
}

func readSLOTiers(m scrape) map[string]sloTier {
	out := make(map[string]sloTier, len(sloTiers))
	for _, tier := range sloTiers {
		item := sloTier{Outcomes: metricCounts(m, "routecache_slo_requests_total", "outcome", sloOutcomes,
			func(item *dto.Metric) bool { return metricLabel(item, "tier") == tier })}
		for _, ratio := range m["routecache_slo_goodput_ratio"].GetMetric() {
			if v := metricValue(ratio); metricLabel(ratio, "tier") == tier && v >= 0 && v <= 1 {
				item.Ratio = &v
			}
		}
		out[tier] = item
	}
	return out
}

func (a *app) readKV(m scrape, affinity []byte) kvTelemetry {
	var state struct {
		Enabled *bool       `json:"enabled"`
		Nodes   []kvReplica `json:"kv_events"`
	}
	if json.Unmarshal(affinity, &state) != nil {
		state.Enabled, state.Nodes = nil, nil
	}
	out := kvTelemetry{
		AffinityEnabled: state.Enabled,
		Events:          metricCounts(m, "routecache_prefix_kv_events_total", "type", kvTypes, nil),
		Instances:       []kvReplica{},
	}
	byID := make(map[string]kvReplica)
	for _, node := range state.Nodes {
		byID[node.ID] = node
	}
	for _, name := range []string{"confirmed_blocks", "stream_connected"} {
		for _, metric := range m["routecache_prefix_kv_"+name].GetMetric() {
			id, v := metricLabel(metric, "instance"), metricValue(metric)
			if id == "" || finite(v) == nil || v < 0 || v >= 1<<63 {
				continue
			}
			node := byID[id]
			node.ID = id
			if name == "confirmed_blocks" {
				node.ConfirmedBlocks = int64(v)
			} else {
				node.Connected = v > 0
			}
			byID[id] = node
		}
	}
	out.Observed = state.Nodes != nil || len(byID) > 0 || out.Events != nil
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		node := byID[id]
		node.ID = a.mask.text(node.ID)
		out.Instances = append(out.Instances, node)
		out.ConfirmedBlocks += node.ConfirmedBlocks
		if node.Connected {
			out.Connected++
		}
	}
	return out
}

func readL3(cache []byte) l3Telemetry {
	var info struct {
		Enabled  *bool `json:"enabled"`
		Outcomes struct {
			SemanticHits int64 `json:"semantic_hit_l3"`
		} `json:"outcomes"`
		Semantic *struct {
			Enabled      bool  `json:"enabled"`
			Shadow       bool  `json:"shadow"`
			Stores       int64 `json:"stores"`
			BreakerState int   `json:"breaker_state"`
			Index        struct {
				Entries int64 `json:"entries"`
			} `json:"stage1_index"`
			Skips struct {
				Breaker int64 `json:"breaker_open"`
				Rerank  int64 `json:"rerank_breaker_open"`
			} `json:"skips"`
		} `json:"semantic_l3"`
	}
	if json.Unmarshal(cache, &info) != nil {
		return l3Telemetry{}
	}
	if info.Semantic == nil {
		return l3Telemetry{Observed: info.Enabled != nil && !*info.Enabled}
	}
	s := info.Semantic
	return l3Telemetry{true, s.Enabled, info.Outcomes.SemanticHits, s.Skips.Breaker + s.Skips.Rerank, s.BreakerState, s.Shadow, s.Stores, s.Index.Entries}
}
