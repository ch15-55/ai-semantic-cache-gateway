package api

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestWeightedTTFTFeedbackSurvivesMetricsWithDecisionLogsDisabled(t *testing.T) {
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "m1", BackendModel: "m1", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "a", URL: "http://a", Weight: 1}}}}}, registry.Options{EWMAAlpha: .5})
	reg.Get("a").OnRequestEnd(.5, 40, false)
	sc := routing.DefaultConfig()
	sc.PredictionGuard = routing.PredictionGuardConfig{Enabled: true, Mode: routing.PredictionGuardEnforce, MinSamples: 2}
	sched, err := routing.NewScheduler(sc, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	logDecisions := false
	cfg := &config.Config{}
	cfg.Routing.LogDecisions = &logDecisions
	s := &Server{sched: sched, metrics: metrics.New()}
	s.cfg.Store(cfg)
	body := []byte(`{"model":"m1","max_tokens":32}`)
	for i := 0; i < 2; i++ {
		view, dec, lease, err := sched.Pick("m1", body)
		if err != nil {
			t.Fatal(err)
		}
		fields := map[string]any{"status": 200, "stream": true, "cache_status": "MISS", "backend_id": view.ID,
			"backend_generation_complete": true, "first_visible_ttft_ns": int64(260 * time.Millisecond),
			"upstream_first_visible_ttft_ns": int64(60 * time.Millisecond)}
		s.recordDecisionEvidence(fields, dec, view.ID)
		s.recordDecisionMetrics("m1", dec, fields)
		s.recordRequestMetrics(fields, time.Now())
		lease.Cancel()
		if fields["predicted_ttft_ms"] != float64(40) || fields["ttft_prediction_residual_ms"] != float64(20) {
			t.Fatalf("metrics broke selected prediction feedback: prediction=%v residual=%v", fields["predicted_ttft_ms"], fields["ttft_prediction_residual_ms"])
		}
	}
	rows, _, _, err := sched.Explain("m1", body)
	if err != nil || len(rows) != 1 || rows[0].TTFTResidualSamples != 2 || rows[0].ConservativeTTFTMS != 60 {
		t.Fatalf("completed request feedback did not calibrate the matching routing tier: rows=%v err=%v", len(rows), err)
	}
}
