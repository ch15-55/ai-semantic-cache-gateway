package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func TestGatewayErrorRateTransitionLogsWindowReasons(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := &config.Config{
		Models: []config.ModelConfig{{Name: "model", Endpoints: []config.EndpointConfig{
			{ID: "faulty", URL: "http://127.0.0.1:1", Weight: 1},
			{ID: "healthy", URL: "http://127.0.0.1:2", Weight: 1},
		}}},
		Breaker: config.BreakerConf{Outlier: config.BreakerOutlierConf{
			WindowSeconds: 30, MinRequests: 4, ErrorRate: .15, KeepOne: true,
		}},
	}
	var output bytes.Buffer
	reg, _, _, err := buildDynamicRouting(ctx, cfg, accesslog.New(&output, accesslog.LevelInfo))
	if err != nil {
		t.Fatal(err)
	}
	breaker := gatewayBreakerConfig(cfg)
	node := reg.Get("faulty")
	for _, result := range []registry.OutlierFailure{registry.OutlierNoFailure, registry.OutlierNoFailure, registry.OutlierTransport, registry.OutlierStatus5xx} {
		node.ObserveOutlierResult(breaker, 0, result)
	}
	reg.EvaluateOutliers(breaker)
	logs := json.NewDecoder(&output)
	for logs.More() {
		var row struct {
			Message  string                  `json:"msg"`
			Reason   string                  `json:"reason"`
			Instance string                  `json:"instance"`
			Window   *registry.OutlierWindow `json:"outlier_window"`
		}
		if err := logs.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row.Message != "breaker_transition" {
			continue
		}
		if w := row.Window; row.Reason != "error_rate_outlier" || row.Instance != "faulty" || w == nil ||
			w.WindowSeconds != 30 || w.Requests != 4 || w.Failures != 2 || w.ErrorRate != .5 ||
			len(w.FailureReasons) != 2 || w.FailureReasons["transport"] != 1 || w.FailureReasons["status_5xx"] != 1 {
			t.Fatalf("unexpected breaker log: %+v, window=%+v", row, w)
		}
		return
	}
	t.Fatal("gateway did not log the error-rate transition")
}
