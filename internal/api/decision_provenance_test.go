package api

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

func TestDecisionEvidenceDisabledPreservesCalibration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cfg := &config.Config{}
		cfg.Routing.LogDecisions = &enabled
		dec := &routing.Decision{Chosen: "a", DecidedAt: time.Now(), OutputClass: "short", PrefixHotReplicas: []string{"a"}, PrefixQueueSpill: true,
			Candidates: []routing.ScoreBreakdown{{InstanceID: "a", BackendIdentityGeneration: 7,
				PredictedTTFTMS: 120, PredictedQueueWaitMS: 20, PredictedPrefillMS: 100,
				ServiceAmplification: 2, PredictedTPOTMS: 16}},
		}
		fields := map[string]any{}
		s := &Server{}
		s.cfg.Store(cfg)
		s.recordDecisionEvidence(fields, dec, "a")
		if hot, ok := fields["prefix_hot_replicas"].([]string); !ok || len(hot) != 1 || hot[0] != "a" || fields["prefix_queue_spill"] != true {
			t.Fatalf("lost prefix access log fields: %#v", fields)
		}
		_, present := fields["route_decision_evidence"]
		if present != enabled {
			t.Fatalf("log_decisions=%v, evidence present=%v", enabled, present)
		}
		if fields["backend_identity_generation"] != uint64(7) || fields["predicted_ttft_ms"] != float64(120) ||
			fields["predicted_queue_wait_ms"] != float64(20) || fields["service_curve_base_tpot_ms"] != float64(8) || fields["output_class"] != "short" {
			t.Fatalf("calibration lost when log_decisions=%v: %#v", enabled, fields)
		}
	}
}

func BenchmarkDecisionEvidence(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		b.Run(name, func(b *testing.B) {
			cfg := &config.Config{}
			cfg.Routing.LogDecisions = &enabled
			s := &Server{}
			s.cfg.Store(cfg)
			dec := &routing.Decision{Chosen: "a", DecidedAt: time.Now(), Candidates: []routing.ScoreBreakdown{{InstanceID: "a"}, {InstanceID: "b"}}}
			b.ReportAllocs()
			for b.Loop() {
				s.recordDecisionEvidence(make(map[string]any), dec, "a")
			}
		})
	}
}

func TestDecisionEvidenceIsReadOnlyAndCarriesSourceAge(t *testing.T) {
	now := time.Now().UTC()
	sample := now.Add(-25 * time.Millisecond)
	dec := &routing.Decision{
		Chosen: "node-a", DecidedAt: now, Cost: 0.125, Strategy: "service_curve",
		Candidates: []routing.ScoreBreakdown{{InstanceID: "node-a", BackendIdentityGeneration: 9, Cost: 0.125, Contribution: map[string]float64{"gpu": 0.2},
			PredictedQueueWaitMS: 20, ShadowPredictedQueueWaitMS: 80, QueuePredictionSource: "observed_hinge_shadow",
			QueueModelConfidence: "high", QueueModelKneePressure: 16, QueueModelSlopeMSPerPressure: 40, QueueModelSamples: 32, QueueModelValid: true,
			DecisionInputs: []routing.DecisionInputEvidence{{
				Field: "gpu_usage", Value: 0.4, Valid: true, Participated: true, Source: "backend_scrape", SourceSampleAt: sample,
			}}}},
	}
	fields := map[string]any{"request_id": "req-1", "trace_index": 7}
	(&Server{}).recordDecisionEvidence(fields, dec, "node-a")

	if dec.Chosen != "node-a" || dec.Cost != 0.125 || dec.Candidates[0].Cost != 0.125 || dec.Candidates[0].Contribution["gpu"] != 0.2 {
		t.Fatal("evidence serialization modified the scheduler decision or scores")
	}
	list, ok := fields["route_decision_evidence"].([]map[string]any)
	if !ok || len(list) != 1 {
		t.Fatalf("expected one evidence snapshot, got %#v", fields["route_decision_evidence"])
	}
	snap := list[0]
	if fields["backend_identity_generation"] != uint64(9) {
		t.Fatalf("selected backend identity generation was not retained for completion: %#v", fields["backend_identity_generation"])
	}
	if snap["request_id"] != "req-1" || snap["trace_index"] != 7 || snap["selected_backend"] != "node-a" || snap["decision_backend_matches_scheduler_choice"] != true {
		t.Fatalf("snapshot identity/selection mismatch: %#v", snap)
	}
	inputs, ok := snap["fields"].([]map[string]any)
	if !ok || len(inputs) != 1 || inputs[0]["source"] != "backend_scrape" || inputs[0]["participated"] != true {
		t.Fatalf("candidate field provenance missing: %#v", snap["fields"])
	}
	if age, ok := inputs[0]["age_at_decision_ms"].(float64); !ok || age <= 0 || age > 30 {
		t.Fatalf("unexpected source age: %#v", inputs[0]["age_at_decision_ms"])
	}
	scores, ok := snap["candidate_scores"].([]map[string]any)
	if !ok || len(scores) != 1 || scores[0]["backend_identity_generation"] != uint64(9) {
		t.Fatalf("candidate backend identity generation missing from decision evidence: %#v", snap["candidate_scores"])
	}
	for key, want := range map[string]any{
		"predicted_queue_wait_ms": float64(20), "shadow_predicted_queue_wait_ms": float64(80),
		"queue_prediction_source": "observed_hinge_shadow", "queue_model_confidence": "high",
		"queue_model_knee_pressure": float64(16), "queue_model_slope_ms_per_pressure": float64(40),
		"queue_model_samples": 32, "queue_model_valid": true,
	} {
		if scores[0][key] != want {
			t.Fatalf("candidate diagnostic %s = %#v, want %#v", key, scores[0][key], want)
		}
	}
}
