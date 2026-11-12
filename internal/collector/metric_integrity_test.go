package collector

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func TestOversizedMetricsDoesNotPublishTruncatedPrefix(t *testing.T) {
	const metric = "vllm:num_requests_running 7\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, metric+strings.Repeat("x", 64))
	}))
	defer server.Close()
	cfg := DefaultConfig()
	cfg.MaxMetricsBytes = int64(len(metric))
	c := New(cfg, nil, registry.BreakerConfig{}, nil)
	inst := &registry.Instance{ID: "node", Model: "model", URL: server.URL}
	inst.UpdateMetrics(registry.BackendMetrics{Running: registry.Some(int64(42))})
	c.scrapeOne(context.Background(), inst.Snapshot(), inst)
	got := inst.Snapshot().Signals
	if got.BackendRunningVal || got.BackendRunning != 42 {
		t.Fatalf("truncated scrape replaced old metric: value=%d valid=%v", got.BackendRunning, got.BackendRunningVal)
	}
}

type failingSidecarTransport struct{}

func (failingSidecarTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: failingSidecarBody{}, Header: make(http.Header)}, nil
}

type failingSidecarBody struct{}

func (failingSidecarBody) Read(p []byte) (int, error) {
	return copy(p, "25"), errors.New("injected response read failure")
}
func (failingSidecarBody) Close() error { return nil }

func TestSidecarDoesNotAcceptPrefixAfterReadFailure(t *testing.T) {
	a := NVMLSidecarAdapter{Client: &http.Client{Transport: failingSidecarTransport{}, Timeout: time.Second}}
	if got, err := a.scrapeGPU(context.Background(), "http://example.invalid/metrics"); err == nil {
		t.Fatalf("failed body accepted as GPU sample: %v", got)
	}
}

func TestGPUUsageRejectsNonFiniteValues(t *testing.T) {
	for _, body := range []string{"NaN", "+Inf", `{"gpu_usage":"NaN"}`, "DCGM_FI_DEV_GPU_UTIL NaN\n"} {
		if got, err := ParseGPUUsage(body); err == nil {
			t.Fatalf("non-finite body %q accepted as %v", body, got)
		}
	}
}

func TestVLLMCountSamplesMustFitNonnegativeIntegers(t *testing.T) {
	body := "vllm:gpu_cache_usage_perc 0.5\n" +
		"vllm:num_requests_running 1e100\n" +
		"vllm:num_requests_waiting -1\n" +
		"vllm:num_decoding_tokens 3.5\n"
	out, err := (VLLMAdapter{}).Scrape(context.Background(), testView(), body)
	if err != nil {
		t.Fatal(err)
	}
	if out.Running.Valid || out.Waiting.Valid || out.DecodeQueue.Valid || out.DecodingTokens.Valid {
		t.Fatalf("invalid counts advertised as known: %+v", out)
	}
}

func TestCollectorDoesNotFollowBackendRedirects(t *testing.T) {
	var redirected atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		_, _ = io.WriteString(w, "vllm:num_requests_running 1\n")
	}))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer server.Close()
	c := New(DefaultConfig(), nil, registry.BreakerConfig{}, nil)
	inst := &registry.Instance{ID: "node", Model: "model", URL: server.URL}
	c.scrapeOne(context.Background(), inst.Snapshot(), inst)
	c.probeOne(context.Background(), inst.Snapshot(), inst)
	if got := redirected.Load(); got != 0 {
		t.Fatalf("collector followed %d redirects outside the configured endpoint", got)
	}
}

func TestMetricsUsesItsOwnTimeoutBudget(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(40 * time.Millisecond)
		_, _ = io.WriteString(w, "vllm:num_requests_running 7\n")
	}))
	defer server.Close()
	cfg := DefaultConfig()
	cfg.HealthTimeout = 10 * time.Millisecond
	cfg.MetricsTimeout = 2 * time.Second
	c := New(cfg, nil, registry.BreakerConfig{}, nil)
	inst := &registry.Instance{ID: "node", Model: "model", URL: server.URL}
	c.scrapeOne(context.Background(), inst.Snapshot(), inst)
	got := inst.Snapshot().Signals
	if !got.BackendRunningVal || got.BackendRunning != 7 {
		t.Fatalf("short health timeout cut off metrics operation: %+v", got)
	}
}
