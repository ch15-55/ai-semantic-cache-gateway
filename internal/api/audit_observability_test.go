package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
)

func TestMetricsScrapeEvidenceRequiresAcceptedBackendFieldAndTimestamp(t *testing.T) {
	if metricsScrapeSucceeded(registry.Signals{Concurrency: 4, MetricsConfidence: 1}) {
		t.Fatal("gateway-local concurrency must not count as scrape evidence")
	}
	if !metricsScrapeSucceeded(registry.Signals{BackendRunningVal: true, MetricsConfidence: 1, MetricsScrapedAt: time.Now()}) {
		t.Fatal("a fresh valid backend field should prove an accepted scrape")
	}
	if metricsScrapeSucceeded(registry.Signals{BackendRunningVal: true, MetricsConfidence: 1}) {
		t.Fatal("valid bit without a backend scrape timestamp must not prove freshness")
	}
	if metricsScrapeSucceeded(registry.Signals{BackendRunningVal: true, MetricsConfidence: .5, MetricsStaleReason: "scrape failed", MetricsScrapedAt: time.Now().Add(-time.Minute)}) {
		t.Fatal("stale retained fields must invalidate scrape-success evidence")
	}
}

func TestCacheReplayDistinguishesStoredHitFromMergeWaiter(t *testing.T) {
	for _, tc := range []struct{ outcome, status string }{
		{"STORED_HIT", cacheStatusHit},
		{"MERGE_WAITER", cacheStatusMerged},
	} {
		s := &Server{}
		w := httptest.NewRecorder()
		fields := map[string]any{}
		s.recordCacheHit(fields, cache.LookupResult{Entry: &cache.Entry{
			Value: []byte(`{"ok":true}`), ContentType: "application/json", StoredAt: time.Now().Add(-time.Second),
		}, Layer: "L2"}, time.Now(), w, "req", chatRequest{}, tc.outcome)
		if got := w.Header().Get("X-Cache-Status"); got != tc.status {
			t.Errorf("%s status=%q want %q", tc.outcome, got, tc.status)
		}
		if got := w.Header().Get("X-Cache-Outcome"); got != tc.outcome {
			t.Errorf("outcome header=%q want %q", got, tc.outcome)
		}
		if got := fields["cache_status"]; got != tc.status {
			t.Errorf("log status=%v want %q", got, tc.status)
		}
		if got := fields["cache_outcome"]; got != tc.outcome {
			t.Errorf("log outcome=%v want %q", got, tc.outcome)
		}
		if fields["cache_first_write_unix_ns"] == nil {
			t.Errorf("%s missing first-write timestamp", tc.outcome)
		}
	}
}

func TestCacheTTFTUsesExplicitCacheMetricDimension(t *testing.T) {
	m := metrics.New()
	s := &Server{metrics: m}
	start := time.Now().Add(-25 * time.Millisecond)
	fields := map[string]any{
		"model": "m", "status": http.StatusOK, "cache_status": cacheStatusHit,
		"stream": true, "ttft_metric_backend_id": "cache", "ttft_ns": int64(25 * time.Millisecond),
	}
	s.recordRequestMetrics(fields, start)

	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "routecache_ttft_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["backend_id"] == "cache" && labels["cache_status"] == "HIT" && metric.GetHistogram().GetSampleCount() == 1 {
				return
			}
		}
	}
	t.Fatal("cache hit TTFT was not observed with backend_id=cache and cache_status=HIT")
}

type failWriteFlusher struct{}

func (w *failWriteFlusher) Header() http.Header       { return make(http.Header) }
func (w *failWriteFlusher) WriteHeader(int)           {}
func (w *failWriteFlusher) Flush()                    {}
func (w *failWriteFlusher) Write([]byte) (int, error) { return 0, errors.New("client disconnected") }

func TestReplayAsStreamPropagatesWriteError(t *testing.T) {
	called := false
	err := replayAsStream(&failWriteFlusher{}, "application/json", []byte(`{"choices":[]}`), nil, func() { called = true })
	if err == nil || called {
		t.Fatalf("write error must propagate without claiming a first successful body write: err=%v callback=%v", err, called)
	}
}

func TestNonStreamCacheWritePropagatesWriteError(t *testing.T) {
	called := false
	err := writeCacheBody(&failWriteFlusher{}, []byte(`{"choices":[]}`), func() { called = true })
	if err == nil || called {
		t.Fatalf("write error must propagate without recording TTFT: err=%v callback=%v", err, called)
	}
}

func TestTTFTPredictionResidualIsCompletionOnlyAndKeepsSign(t *testing.T) {
	fields := map[string]any{"status": 200, "stream": true, "backend_generation_complete": true, "cache_status": "MISS", "predicted_ttft_ms": float64(100), "upstream_first_visible_ttft_ns": int64(140 * time.Millisecond)}
	addTTFTPredictionResidual(fields)
	if fields["ttft_prediction_residual_valid"] != true || fields["ttft_prediction_residual_ms"] != float64(40) {
		t.Fatalf("underprediction residual=%v valid=%v", fields["ttft_prediction_residual_ms"], fields["ttft_prediction_residual_valid"])
	}
	streaming := map[string]any{
		"status": 200, "stream": true, "backend_generation_complete": true,
		"cache_status": "MISS", "ttft_metric_backend_id": "cache", "backend_id": "backend-a",
		"predicted_ttft_ms": float64(100), "ttft_ns": int64(5 * time.Millisecond),
		"first_visible_ttft_ns":          int64(345 * time.Millisecond),
		"upstream_first_visible_ttft_ns": int64(145 * time.Millisecond),
	}
	addTTFTPredictionResidual(streaming)
	if streaming["ttft_prediction_residual_ms"] != float64(45) {
		t.Fatalf("streaming residual must use visible backend content, not cache first write: %#v", streaming)
	}

	for _, status := range []string{"HIT", "MERGED", "STORED_HIT", "MERGE_WAITER"} {
		fields := map[string]any{"status": 200, "stream": true, "backend_generation_complete": true, "cache_status": status, "predicted_ttft_ms": float64(100), "upstream_first_visible_ttft_ns": int64(140 * time.Millisecond)}
		addTTFTPredictionResidual(fields)
		if _, ok := fields["ttft_prediction_residual_ms"]; ok {
			t.Fatalf("cache replay %s must not create a backend prediction residual", status)
		}
	}

	missing := map[string]any{"status": 200, "cache_status": "MISS", "predicted_ttft_ms": float64(0), "ttft_ns": int64(140 * time.Millisecond)}
	addTTFTPredictionResidual(missing)
	if _, ok := missing["ttft_prediction_residual_ms"]; ok {
		t.Fatal("missing prediction must stay missing, not be treated as zero")
	}
}

func TestCacheWriteClockAloneDoesNotTrainBackendResidual(t *testing.T) {
	fields := map[string]any{
		"status": 200, "stream": true, "backend_generation_complete": true,
		"cache_status": "MISS", "ttft_metric_backend_id": "cache",
		"predicted_ttft_ms": float64(100), "ttft_ns": int64(145 * time.Millisecond),
	}
	addTTFTPredictionResidual(fields)
	if _, ok := fields["ttft_prediction_residual_valid"]; ok {
		t.Fatalf("cache write time is not a backend TTFT residual: %#v", fields)
	}
}

func TestTTFTResidualRejectsUnfinishedAndFailedGeneration(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		terminal string
		complete bool
	}{
		{"unfinished", 200, "", false},
		{"cancelled", 499, "client_canceled", true},
		{"terminal", 200, "client_canceled", true},
		{"upstream_error", 502, "", true},
		{"no_status", 0, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := map[string]any{"status": tc.status, "terminal": tc.terminal,
				"stream": true, "backend_generation_complete": tc.complete,
				"predicted_ttft_ms": float64(100), "upstream_first_visible_ttft_ns": int64(80 * time.Millisecond)}
			addTTFTPredictionResidual(fields)
			if fields["ttft_prediction_residual_valid"] == true {
				t.Fatalf("incomplete generation trained residual: %#v", fields)
			}
		})
	}
	fields := map[string]any{"status": 200, "stream": true, "backend_generation_complete": true,
		"predicted_ttft_ms": float64(100), "upstream_first_visible_ttft_ns": int64(80 * time.Millisecond)}
	addTTFTPredictionResidual(fields)
	if fields["ttft_prediction_residual_ms"] != float64(-20) {
		t.Fatalf("signed successful residual lost: %#v", fields)
	}
}

func TestTPOTPredictionResidualUsesValidPureDecodeOnly(t *testing.T) {
	fields := map[string]any{"cache_status": "MISS", "predicted_tpot_ms": float64(15)}
	addTPOTPredictionResidual(fields, DecodeObservation{Valid: true, TPOTPureMS: 19})
	if fields["tpot_prediction_residual_valid"] != true || fields["tpot_prediction_residual_ms"] != float64(4) {
		t.Fatalf("TPOT residual=%v valid=%v", fields["tpot_prediction_residual_ms"], fields["tpot_prediction_residual_valid"])
	}
	for _, fields := range []map[string]any{
		{"cache_status": "MERGED", "predicted_tpot_ms": float64(15)},
		{"cache_status": "MISS", "predicted_tpot_ms": float64(0)},
	} {
		addTPOTPredictionResidual(fields, DecodeObservation{Valid: true, TPOTPureMS: 19})
		if _, ok := fields["tpot_prediction_residual_ms"]; ok {
			t.Fatalf("missing decode or prediction must stay missing: %#v", fields)
		}
	}
}
