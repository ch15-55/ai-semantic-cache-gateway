package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

type semanticReplayCandidate struct {
	ID           string     `json:"id"`
	DeleteRatio  float64    `json:"delete_ratio"`
	LowWatermark float64    `json:"low_watermark"`
	Weights      [3]float64 `json:"weights"`
	Strategy     string     `json:"strategy"`
	Control      string     `json:"control"`
}

type semanticReplayScenario struct {
	Name    string `json:"name"`
	Initial []struct {
		Key         string   `json:"key"`
		Created     float64  `json:"created_seconds"`
		Expires     float64  `json:"expires_seconds"`
		Frequency   float64  `json:"frequency"`
		FrequencyAt float64  `json:"frequency_at_seconds"`
		LastHit     *float64 `json:"last_hit_seconds"`
	} `json:"initial"`
	Events []struct {
		At     float64 `json:"at_seconds"`
		Key    string  `json:"key"`
		Cohort string  `json:"cohort"`
	} `json:"events"`
}

type semanticReplaySpec struct {
	Schema           string                    `json:"schema"`
	Capacity         int                       `json:"capacity"`
	HighWatermark    float64                   `json:"high_watermark"`
	NewGrace         float64                   `json:"new_grace_seconds"`
	HitGrace         float64                   `json:"hit_grace_seconds"`
	AgeScale         float64                   `json:"age_scale_seconds"`
	HalfLife         float64                   `json:"half_life_seconds"`
	FrequencyScale   float64                   `json:"frequency_scale"`
	TTL              float64                   `json:"ttl_seconds"`
	MaintenanceEvery float64                   `json:"maintenance_every_seconds"`
	BatchSize        int                       `json:"batch_size"`
	Candidates       []semanticReplayCandidate `json:"candidates"`
	Scenarios        []semanticReplayScenario  `json:"scenarios"`
}

type semanticReplayMetrics struct {
	TraceSHA              string  `json:"modeled_action_trace_sha256"`
	LowWatermarkStops     int     `json:"low_watermark_stops"`
	QuotaStops            int     `json:"quota_stops"`
	Scenario              string  `json:"scenario"`
	Requests              int     `json:"requests"`
	Hits                  int     `json:"modeled_hits"`
	RepeatRequests        int     `json:"repeat_requests"`
	RepeatHits            int     `json:"modeled_repeat_hits"`
	NewHits               int     `json:"modeled_new_hits"`
	AdmissionRejected     int     `json:"modeled_write_rejected"`
	Deleted               int     `json:"modeled_deleted_groups"`
	Expired               int     `json:"modeled_expired_groups"`
	ReaccessAfterDeletion int     `json:"modeled_reaccess_after_deletion"`
	Cycles                int     `json:"cycles"`
	Scanned               int     `json:"metadata_groups_scanned"`
	PeakGroups            int     `json:"peak_groups"`
	FinalGroups           int     `json:"final_groups"`
	TimeWeightedGroups    float64 `json:"time_weighted_groups"`
}

func semanticReplayID(key string) string {
	digest := sha256.Sum256([]byte("symbolic-cache-group/" + key))
	return hex.EncodeToString(digest[:])
}

func replaySemanticPolicy(spec semanticReplaySpec, candidate semanticReplayCandidate, scenario semanticReplayScenario) (semanticReplayMetrics, error) {
	base := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	duration := func(seconds float64) time.Duration { return time.Duration(seconds * float64(time.Second)) }
	opts := SemanticEvictionOptions{Enabled: true, Owner: "model", ExclusiveCollection: true, Capacity: spec.Capacity,
		HighWatermark: spec.HighWatermark, LowWatermark: candidate.LowWatermark, DeleteRatio: candidate.DeleteRatio,
		Strategy: candidate.Strategy, WeightAge: candidate.Weights[0], WeightFrequency: candidate.Weights[1], WeightNever: candidate.Weights[2],
		NewGrace: duration(spec.NewGrace), HitGrace: duration(spec.HitGrace), AgeScale: duration(spec.AgeScale),
		FrequencyHalfLife: duration(spec.HalfLife), FrequencyScale: spec.FrequencyScale,
		Interval: duration(spec.MaintenanceEvery), BatchSize: spec.BatchSize, WorkBudget: time.Millisecond}
	if candidate.Control == "" {
		if err := opts.validate(); err != nil {
			return semanticReplayMetrics{}, err
		}
	}
	groups := make(map[string]*semanticHeat)
	for _, seed := range scenario.Initial {
		id := semanticReplayID(seed.Key)
		h := &semanticHeat{Group: id, Owner: opts.Owner, PointIDs: []string{id}, Created: base.Add(duration(seed.Created)), Expires: base.Add(duration(seed.Expires)),
			Frequency: seed.Frequency, FrequencyAt: base.Add(duration(seed.FrequencyAt)), recoveredUntil: base.Add(opts.NewGrace)}
		if seed.LastHit != nil {
			h.LastHit = base.Add(duration(*seed.LastHit))
		}
		groups[id] = h
	}
	ghost := make(map[string]bool)
	trace := sha256.New()
	metrics := semanticReplayMetrics{Scenario: scenario.Name, PeakGroups: len(groups)}
	nextMaintenance, previous := base, base
	cleaning := false
	for _, event := range scenario.Events {
		now := base.Add(duration(event.At))
		if now.Before(previous) {
			return metrics, fmt.Errorf("unordered lifecycle events")
		}
		metrics.TimeWeightedGroups += now.Sub(previous).Seconds() * float64(len(groups))
		previous = now
		if !now.Before(nextMaintenance) {
			metrics.Cycles++
			metrics.Scanned += len(groups)
			var expired []string
			for id, h := range groups {
				if !h.Expires.After(now) {
					expired = append(expired, id)
				}
			}
			sort.Strings(expired)
			for _, id := range expired {
				delete(groups, id)
				metrics.Expired++
				fmt.Fprintf(trace, "expire:%s;", id)
			}
			if candidate.Control == "" {
				cycle, active := planSemanticEvictionWaterline(groups, now, opts, cleaning)
				cleaning = active
				for {
					batch := cycle.batch(groups, now, opts)
					if len(batch) == 0 {
						break
					}
					for _, h := range batch {
						fmt.Fprintf(trace, "delete:%s;", h.Group)
						delete(groups, h.Group)
						ghost[h.Group] = true
						metrics.Deleted++
						cycle.removed++
					}
				}
				if cycle.eligible > 0 {
					if len(groups) <= cycle.target {
						metrics.LowWatermarkStops++
					} else if cycle.removed >= cycle.quota {
						metrics.QuotaStops++
					}
				}
			}
			nextMaintenance = now.Add(opts.Interval)
		}
		metrics.Requests++
		if event.Cohort == "REPEAT" {
			metrics.RepeatRequests++
		}
		id := semanticReplayID(event.Key)
		if h := groups[id]; h != nil && h.Expires.After(now) {
			fmt.Fprintf(trace, "hit:%s;", id)
			h.hit(now, opts)
			metrics.Hits++
			if event.Cohort == "REPEAT" {
				metrics.RepeatHits++
			} else {
				metrics.NewHits++
			}
		} else {
			if ghost[id] {
				metrics.ReaccessAfterDeletion++
			}
			if candidate.Control == "unbounded" || len(groups) < opts.Capacity {
				fmt.Fprintf(trace, "store:%s;", id)
				groups[id] = &semanticHeat{Group: id, Owner: opts.Owner, PointIDs: []string{id}, Created: now, Expires: now.Add(duration(spec.TTL))}
			} else {
				fmt.Fprintf(trace, "reject:%s;", id)
				metrics.AdmissionRejected++
			}
		}
		metrics.PeakGroups = max(metrics.PeakGroups, len(groups))
	}
	metrics.FinalGroups = len(groups)
	metrics.TraceSHA = hex.EncodeToString(trace.Sum(nil))
	if len(scenario.Events) > 0 && previous.After(base) {
		metrics.TimeWeightedGroups /= previous.Sub(base).Seconds()
	}
	if metrics.NewHits != 0 {
		return metrics, fmt.Errorf("synthetic unique NEW key reused")
	}
	return metrics, nil
}

// This opt-in metadata screen calls the production policy. It deliberately
// exports no predicted service latency, semantic accuracy, RPC or CPU figures.
func TestSemanticEvictionSearch(t *testing.T) {
	if os.Getenv("MAAS_GATEWAY_LIFECYCLE_SEARCH") != "1" {
		t.Skip("explicit lifecycle screening only")
	}
	root := os.Getenv("MAAS_GATEWAY_ARTIFACTS_ROOT")
	if !filepath.IsAbs(root) {
		t.Fatal("absolute owned artifact root required")
	}
	source, err := os.ReadFile(filepath.Join(root, "spec.json"))
	if err != nil {
		t.Fatal(err)
	}
	var spec semanticReplaySpec
	if err := json.Unmarshal(source, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.Schema != "routecache-policy-screen-v1" || len(spec.Candidates) == 0 || len(spec.Scenarios) == 0 {
		t.Fatal("invalid search specification")
	}
	file, err := os.OpenFile(filepath.Join(root, "trials.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	encoder := json.NewEncoder(file)
	seen := map[string]bool{}
	for index, candidate := range spec.Candidates {
		if candidate.ID == "" || seen[candidate.ID] {
			t.Fatal("duplicate candidate identity")
		}
		seen[candidate.ID] = true
		var metrics []semanticReplayMetrics
		for _, scenario := range spec.Scenarios {
			result, err := replaySemanticPolicy(spec, candidate, scenario)
			if err != nil {
				t.Fatalf("candidate %s: %v", candidate.ID, err)
			}
			metrics = append(metrics, result)
		}
		row := map[string]any{"candidate": candidate, "scenarios": metrics, "evidence": "metadata_simulation_only", "native_ttft": nil, "service_cpu_per_request": nil, "actual_rpc_per_request": nil, "actual_wrong_reuse": nil}
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
		if (index+1)%50 == 0 {
			t.Logf("screened %d/%d candidates", index+1, len(spec.Candidates))
		}
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}
