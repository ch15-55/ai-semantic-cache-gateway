package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
)

func TestKVEventsPushAuthorizationAndMetrics(t *testing.T) {
	cfg := &config.Config{
		Auth: config.AuthConfig{APIKeys: []string{"business"}, AdminAPIKeys: []string{"admin"}},
		Prefix: config.PrefixConf{BlockRunes: 512, KVEvents: config.KVEventsConf{
			Enabled: true, Mode: "push",
		}},
		Models: []config.ModelConfig{{
			Name: "public", BackendModel: "engine",
			Endpoints: []config.EndpointConfig{{ID: "a", URL: "http://127.0.0.1:1", Weight: 1}},
		}},
	}
	s := New(cfg, nil, nil, nil)
	s.EnablePrefixAffinity(prefix.NewDirectory(prefix.Options{BlockRunes: 512}))
	s.EnableMetrics(metrics.New())
	defer s.StartKVEvents(t.Context())()
	handler := s.Handler()
	request := func(method, path, key, body string, status int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s status = %d, want %d: %s", method, path, w.Code, status, w.Body.String())
		}
		return w.Body.String()
	}
	const path = "/admin/kv-events"
	const sample = `{"type":"BlockStored","instance_id":"a","model":"engine","timestamp_ns":1,"block_hashes":["block:a"]}`
	request("POST", path, "business", sample, http.StatusForbidden)
	request("POST", path, "", sample, http.StatusUnauthorized)
	request("GET", path, "admin", "", http.StatusMethodNotAllowed)
	request("POST", path, "admin", sample+"{}", http.StatusBadRequest)
	request("POST", path, "admin", strings.Replace(sample, `"engine"`, `"public"`, 1), http.StatusBadRequest)
	request("POST", path, "admin", sample, http.StatusNoContent)
	request("POST", path, "admin", sample, http.StatusConflict)

	affinity := request("GET", "/debug/affinity", "admin", "", http.StatusOK)
	if !strings.Contains(affinity, `"connected":true,"confirmed_blocks":1`) {
		t.Fatalf("missing confirmed status: %s", affinity)
	}
	scrape := request("GET", "/metrics", "", "", http.StatusOK)
	for _, metric := range []string{
		`routecache_prefix_kv_confirmed_blocks{instance="a"} 1`,
		`routecache_prefix_kv_stream_connected{instance="a"} 1`,
		`routecache_prefix_kv_events_total{instance="a",type="stored"} 1`,
	} {
		if !strings.Contains(scrape, metric) {
			t.Errorf("missing %s", metric)
		}
	}
}
