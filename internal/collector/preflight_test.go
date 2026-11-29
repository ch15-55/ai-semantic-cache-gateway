package collector

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func TestBackendBearerOnStartupAndPeriodicPolls(t *testing.T) {
	for _, tc := range []struct{ name, key, want string }{
		{"optional", "", ""},
		{"authenticated", "fixture-origin-token", "Bearer fixture-origin-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
			var mu sync.Mutex
			calls := make(map[string]int)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Header.Get("Authorization") != tc.want {
					t.Errorf("incorrect Authorization on %s", req.URL.Path)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				mu.Lock()
				calls[req.URL.Path]++
				mu.Unlock()
				switch req.URL.Path {
				case "/v1/models":
					fmt.Fprint(w, `{"data":[{"id":"model","max_model_len":32768}]}`)
				case "/metrics":
					fmt.Fprint(w, "vllm:num_requests_running{model_name=\"model\"} 0\n"+
						"vllm:kv_cache_usage_perc{model_name=\"model\"} 0\n"+
						"vllm:prefix_cache_queries_total{model_name=\"model\"} 0\n")
				}
			}))
			defer server.Close()
			reg := registry.New(&config.Config{Models: []config.ModelConfig{{
				Name: "model", BackendModel: "model", MaxContext: 32768,
				Endpoints: []config.EndpointConfig{{ID: "origin", URL: server.URL, APIKey: tc.key}},
			}}}, registry.Options{})
			c := New(DefaultConfig(), reg, registry.BreakerConfig{FailureThreshold: 1}, nil)
			if err := c.PreflightInstances(t.Context(), true); err != nil {
				t.Fatal(err)
			}
			c.probeAll(t.Context())
			c.scrapeAll(t.Context())
			mu.Lock()
			defer mu.Unlock()
			if calls["/health"] != 2 || calls["/v1/models"] != 1 || calls["/metrics"] != 2 {
				t.Fatalf("missing authenticated requests: %v", calls)
			}
		})
	}
}

func TestBackendPreflight(t *testing.T) {
	const modelList = `{"data":[{"id":"qwen27b","max_model_len":32768}]}`
	const running = "vllm:num_requests_running{model_name=\"qwen27b\"} 0\n"
	const usage = "vllm:kv_cache_usage_perc{model_name=\"qwen27b\"} 0\n"
	const prefix = "vllm:prefix_cache_queries_total{model_name=\"qwen27b\"} 0\n"
	for _, tc := range []struct {
		name, models, metrics, wantError string
		filters                          []string
		health                           int
		prefixOptional                   bool
	}{
		{name: "valid", metrics: running + usage + prefix},
		{name: "context is optional", models: `{"data":[{"id":"qwen27b"}]}`, metrics: running + usage + prefix},
		{name: "wrong model", models: `{"data":[{"id":"actual-a"},{"id":"actual-b"}]}`, wantError: "actual-a"},
		{name: "wrong length", models: `{"data":[{"id":"qwen27b","max_model_len":8192}]}`, wantError: "max_model_len=8192"},
		{name: "wrong context alias", models: `{"data":[{"id":"qwen27b","max_context":4096}]}`, wantError: "max_context=4096"},
		{name: "wrong label", metrics: strings.ReplaceAll(running+usage+prefix, "qwen27b", "actual_label"), wantError: `"actual_label"`},
		{name: "explicit label filter", metrics: strings.ReplaceAll(running+usage+prefix, "qwen27b", "actual_label"), filters: []string{"model_name=actual_label"}},
		{name: "missing running", metrics: usage + prefix, wantError: "Running"},
		{name: "missing usage", metrics: running + prefix, wantError: "GPUUsage or KVCacheUsage"},
		{name: "missing prefix", metrics: running + usage, wantError: "--enable-prefix-caching"},
		{name: "prefix warns", metrics: running + usage, prefixOptional: true},
		{name: "unhealthy", health: http.StatusServiceUnavailable, wantError: "/health returned HTTP 503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits := make(map[string]int)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/health":
					if tc.health != 0 {
						w.WriteHeader(tc.health)
					}
				case "/v1/models":
					models := tc.models
					if models == "" {
						models = modelList
					}
					_, _ = fmt.Fprint(w, models)
				case "/metrics":
					_, _ = fmt.Fprint(w, tc.metrics)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			cfg := &config.Config{Models: []config.ModelConfig{{
				Name: "public", BackendModel: "qwen27b", MaxContext: 32768,
				Endpoints: []config.EndpointConfig{{ID: "origin-0", URL: server.URL}, {ID: "origin-1", URL: server.URL}},
			}}}
			var logs bytes.Buffer
			reg := registry.New(cfg, registry.Options{})
			options := DefaultConfig()
			options.MetricsLabelFilters = tc.filters
			c := New(options, reg, registry.BreakerConfig{}, accesslog.New(&logs, accesslog.LevelInfo))
			c.SetMetricsSource("origin-0", AdapterVLLM, "")
			c.client.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				hits[req.URL.Path]++
				return http.DefaultTransport.RoundTrip(req)
			})
			err := c.PreflightInstances(t.Context(), !tc.prefixOptional)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || !strings.Contains(err.Error(), "origin-0") {
					t.Fatalf("expected %q preflight error, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil || hits["/metrics"] != 2 || !reg.Get("origin-1").Snapshot().Signals.BackendRunningVal {
				t.Fatalf("preflight result=%v requests=%v", err, hits)
			}
			if tc.prefixOptional && !strings.Contains(logs.String(), "backend_preflight_prefix_metrics") {
				t.Fatalf("prefix warning missing from %s", logs.String())
			}
		})
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
