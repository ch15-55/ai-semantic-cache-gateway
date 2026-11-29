package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestSoftPDUsesKVEventsAndPublishesLiveRoles(t *testing.T) {
	cfg := &config.Config{
		Auth: config.AuthConfig{AllowAnonymous: true, AdminAPIKeys: []string{"admin"}},
		Prefix: config.PrefixConf{BlockRunes: 512, KVEvents: config.KVEventsConf{
			Enabled: true, Mode: "push",
		}},
		Models: []config.ModelConfig{{
			Name: "public", BackendModel: "engine", MaxContext: 32768,
			Endpoints: []config.EndpointConfig{
				{ID: "decode", URL: "http://127.0.0.1:1", Weight: 1},
				{ID: "prefill", URL: "http://127.0.0.1:2", Weight: 1},
			},
		}},
	}
	reg := registry.New(cfg, registry.Options{})
	for _, load := range []struct {
		id string
		n  int
	}{{"decode", 2}, {"prefill", 3}} {
		inst := reg.Get(load.id)
		for range load.n {
			inst.OnRequestStart()
			work := inst.BeginPrefillWork(8320, 8192)
			if load.id == "decode" {
				work.StartDecode()
			}
			t.Cleanup(func() { work.Finish(); inst.OnRequestEndCanceled() })
		}
	}
	sc := routing.DefaultConfig()
	sc.Weights = routing.Weights{Concurrency: 1}
	sc.SoftPD.Enabled = true
	scheduler, err := routing.NewScheduler(sc, reg, estimate.New())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(scheduler.Close)
	s := New(cfg, nil, nil, nil)
	s.EnableScheduler(reg, scheduler, registry.BreakerConfig{})
	s.EnablePrefixAffinity(prefix.NewDirectory(prefix.Options{BlockRunes: 512}))
	s.EnableMetrics(metrics.New())
	defer s.StartKVEvents(t.Context())()
	h := s.Handler()
	request := func(method, path string, data []byte, status int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(string(data)))
		r.Header.Set("Authorization", "Bearer admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s = %d: %s", method, path, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	body := []byte(`{"messages":[{"role":"system","content":"` + strings.Repeat("档", 8200) +
		`"},{"role":"user","content":"test"}],"max_tokens":128}`)
	assertPick := func(id, role string) {
		t.Helper()
		v, decision, lease, err := scheduler.Pick("public", body)
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Cancel()
		if v.ID != id || decision.SoftPDRole != role {
			t.Fatalf("picked %s with role %s, want %s with role %s", v.ID, decision.SoftPDRole, id, role)
		}
		s.recordDecisionEvidence(make(map[string]any), decision, v.ID)
	}
	assertPick("prefill", "prefill_isolated")
	norm, err := normalizeMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	blocks := prefix.BuildBlockChain(norm, "engine", 512).Keys()
	push := func(kind string, timestamp int64, hashes []string) {
		t.Helper()
		data, err := json.Marshal(map[string]any{"type": kind, "timestamp_ns": timestamp,
			"instance_id": "decode", "model": "engine", "block_hashes": hashes})
		if err != nil {
			t.Fatal(err)
		}
		request("POST", "/admin/kv-events", data, http.StatusNoContent)
	}
	push("BlockStored", 1, blocks)
	assertPick("decode", "prefix_exempt")
	push("BlockRemoved", 2, blocks[:1])
	assertPick("prefill", "prefill_isolated")

	instances := request("GET", "/debug/instances", nil, http.StatusOK)
	for _, field := range []string{`"prefill_inflight_tokens":24576`, `"role":"prefill_heavy"`, `"role":"decode_heavy"`} {
		if !strings.Contains(instances, field) {
			t.Errorf("missing debug field %s", field)
		}
	}
	scrape := request("GET", "/metrics", nil, http.StatusOK)
	for _, line := range []string{
		`routecache_soft_pd_decisions_total{model="public",role="prefill_isolated"} 2`,
		`routecache_soft_pd_decisions_total{model="public",role="prefix_exempt"} 1`,
	} {
		if !strings.Contains(scrape, line) {
			t.Errorf("missing metric %s", line)
		}
	}
}
