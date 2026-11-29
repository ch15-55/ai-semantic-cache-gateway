package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestAdminConfigReloadTransaction(t *testing.T) {
	const base = `server: {listen: "127.0.0.1:1"}
auth: {api_keys: [business], admin_api_keys: [operator]}
models:
  - name: model
    endpoints: [{id: node, url: "http://127.0.0.1:2"}]
routing:
  queue: {enabled: true}
`
	cfg, err := config.Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	s := New(cfg, nil, nil, routing.NewWeightedRoundRobin())
	s.EnableMetrics(metrics.New())
	reg := registry.New(cfg, registry.Options{})
	sc := routing.DefaultConfig()
	sc.Queue.Enabled = true
	sched, err := routing.NewScheduler(sc, reg, estimate.New())
	if err != nil {
		t.Fatal(err)
	}
	defer sched.Close()
	s.EnableScheduler(reg, sched, registry.BreakerConfig{})
	handler := s.Handler()
	request := func(key, body string, expected int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/admin/config/reload", strings.NewReader(body))
		if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != expected {
			t.Fatalf("status=%d, expected=%d, body=%s", w.Code, expected, w.Body)
		}
		return w
	}
	const patch = `{"patch":{"routing":{"weights":{"gpu":1},"max_concurrency_per_instance":1,"soft_pd":{"enabled":true},"queue":{"slo":{"enabled":true,"tiers":{"gold":{"ttft_ms":123}}}}},"cache":{"policy":{"read_only_tools":["lookup"]}},"budget":{"enabled":true,"default_tpm_limit":90},"security":{"pii_redaction":{"enabled":true}}}}`
	request("", patch, 401)
	request("business", patch, 403)
	request("operator", "", 500)
	_, _, oldLease, err := sched.Pick("model", nil)
	if err != nil {
		t.Fatal(err)
	}
	w := request("operator", patch, 200)
	var receipt configReloadReceipt
	if err := json.Unmarshal(w.Body.Bytes(), &receipt); err != nil || receipt.Generation != 2 || !receipt.InflightPreserved || len(receipt.ChangedSections) != 7 {
		t.Fatalf("%+v %v", receipt, err)
	}
	active, pii, policy := s.inferenceConfig()
	if active.Routing.Weights.GPU != 1 || sched.Weights().GPU != 1 || pii == nil || !policy.DenyTools || !active.Budget.Enabled || !sched.Queue().SLOEnabled() {
		t.Fatal("mixed snapshot")
	}
	if pd := sched.SoftPDInstanceView(reg.Get("node").Snapshot()); pd == nil || pd.Role != "balanced" ||
		sched.Queue().Config().SLO.Default.TTFT != 3*time.Second {
		t.Fatal("scheduler did not apply the new soft PD and SLO settings")
	}
	_, _, extra, err := sched.PickWithQueueSLO(context.Background(), "model", nil, routing.PDAny, nil)
	if extra != nil {
		extra.Cancel()
	}
	if err != routing.ErrAllAtCapacity {
		t.Fatalf("the pending old lease must block the new cap: %v", err)
	}
	oldLease.Cancel()
	for _, invalid := range []string{
		`{"patch":{"budget":{"enabled":false},"routing":{"weights":{"gpu":-1}}}}`,
		`{"patch":{"routing":{"weights":{"unrecognized":null}}}}`,
		`{"patch":{"server":{"listen":"127.0.0.1:3"}}}`,
		`{"patch":{"security":{"pii_redaction":{"custom_patterns":[{"name":"bad","pattern":"("}]}}}}`,
		strings.Replace(base, "admin_api_keys", "other_keys", 1),
		strings.Replace(base, "127.0.0.1:1", "127.0.0.1:3", 1),
	} {
		request("operator", invalid, 400)
		if s.cfg.Load() != active || s.generation != 2 {
			t.Fatal("failed reload published a snapshot")
		}
	}
	path := filepath.Join(t.TempDir(), "gateway.yaml")
	if err := os.WriteFile(path, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	s.SetConfigPath(path)
	request("operator", `{"source":"file"}`, 200)
	request("operator", "", 200)
	request("operator", base, 200)
	if s.generation != 5 || s.budget.Snapshot().Enabled {
		t.Fatal("file and full YAML reload did not take effect")
	}
	var concurrent sync.WaitGroup
	concurrent.Go(func() {
		for range 24 {
			if _, _, err := s.reloadConfig([]byte(patch)); err != nil {
				t.Error(err)
			}
			if _, _, err := s.reloadConfig([]byte(base)); err != nil {
				t.Error(err)
			}
		}
	})
	for range 3 {
		concurrent.Go(func() {
			for range 100 {
				cfg, redactor, _ := s.inferenceConfig()
				if cfg.Security.PIIRedaction.Enabled != (redactor != nil) ||
					cfg.Budget.Enabled != cfg.Routing.SoftPD.Enabled {
					t.Error("inference saw a partially published policy")
				}
				_, _, lease, _ := sched.Pick("model", nil)
				if lease != nil {
					lease.Cancel()
				}
			}
		})
	}
	concurrent.Wait()
}

func TestGovernanceRequiresDedicatedAdminCredentials(t *testing.T) {
	cfg := &config.Config{Auth: config.AuthConfig{APIKeys: []string{"business"}, AllowAdminWithAPIKey: true}}
	s := New(cfg, nil, nil, nil)
	handler := s.Handler()
	for _, path := range []string{"/admin/budget", "/admin/config/reload"} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer business")
		handler.ServeHTTP(w, r)
		if w.Code != 403 {
			t.Fatalf("%s = %d", path, w.Code)
		}
	}
}
