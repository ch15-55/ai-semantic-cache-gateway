package api

import (
	"net/http"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
)

func TestSLOObservationBudgetsAndOutcomes(t *testing.T) {
	start := time.Now()
	headers := http.Header{}
	headers.Set("X-RouteCache-Tier", "unknown")
	headers.Set("X-RouteCache-SLO-TTFT-MS", "23")
	headers.Set("X-RouteCache-SLO-TPOT-MS", "120001")
	obs := newSLOObservation(config.QueueSLOConf{}, headers, start)
	if obs.target.Tier != "silver" || obs.target.TTFT != 23*time.Millisecond || obs.target.TPOT != 60*time.Millisecond {
		t.Fatalf("unexpected sanitized target: %+v", obs.target)
	}
	for _, row := range []struct {
		outcome    string
		ttft, tpot time.Duration
	}{
		{"met", 23, 60}, {"missed_ttft", 24, 60}, {"missed_tpot", 23, 61}, {"missed_both", 24, 61},
	} {
		test := *obs
		test.stream, test.complete, test.tokens = true, true, 2
		test.first = start.Add(row.ttft * time.Millisecond)
		test.last = test.first.Add(row.tpot * time.Millisecond)
		if got := test.outcome(map[string]any{"status": 200}, start); got != row.outcome {
			t.Fatalf("want %s got %s", row.outcome, got)
		}
	}
	s := &Server{metrics: metrics.New()}
	s.finishSLO(map[string]any{"status": 503, "queue_reject": "slo_shed"}, start, obs)
	s.finishSLO(map[string]any{"status": 503}, start, obs)
	if stats := s.metrics.SLOSnapshot()["silver"]; stats.Total != 1 || stats.Shed != 1 {
		t.Fatalf("terminal outcome was counted more than once: %+v", stats)
	}
}
