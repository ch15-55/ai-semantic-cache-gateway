package config

import (
	"fmt"
	"strings"
	"testing"
)

func TestTailOptDefaultsStayCompatible(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Cache.L3 != nil && cfg.Cache.L3.SyncBudgetMS != 0 {
		t.Fatalf("sync budget default changed: %d", cfg.Cache.L3.SyncBudgetMS)
	}
	if cfg.Routing.InputIsolation.Enabled || cfg.Metrics.MissTail.Enabled || cfg.Cache.MissConversion != nil {
		t.Fatal("new switches must stay off when omitted")
	}
	if cfg.Routing.Admission.Default.MaxConns != 0 {
		t.Fatal("connection cap must default to unlimited")
	}
}

func TestConcurrentDialLimitRejectsNegative(t *testing.T) {
	c, err := Load(writeTemp(t, validConfig))
	if err != nil {
		t.Fatal(err)
	}
	c.Upstream.MaxConcurrentDials = -1
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "max_concurrent_dials") {
		t.Fatal("negative dial concurrency was accepted")
	}
}

func TestTailOptExplicitValuesAndRejection(t *testing.T) {
	raw := validConfig + `
cache:
  l3:
    sync_budget_ms: 20
  miss_conversion:
    enabled: false
metrics:
  miss_tail:
    enabled: true
    capacity: 128
    slow_fraction: 0.01
routing:
  max_concurrency_per_instance: 8
  input_isolation:
    enabled: true
    input_token_threshold: 1024
    members: ["node-1", "node-3"]
    reserved_slots: 1
    overflow: supplemental
  admission:
    enabled: true
    default:
      max_conns: 8
`
	cfg, err := Load(writeTemp(t, raw))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Cache.L3 == nil || cfg.Cache.L3.SyncBudgetMS != 20 {
		t.Fatalf("sync budget not loaded: %+v", cfg.Cache.L3)
	}
	if !cfg.Routing.InputIsolation.Enabled || cfg.Routing.InputIsolation.Overflow != "supplemental" {
		t.Fatalf("input isolation not loaded: %+v", cfg.Routing.InputIsolation)
	}
	bad := validConfig + "\nrouting:\n  input_isolation:\n    enabled: true\n    overflow: always\n"
	if _, err := Load(writeTemp(t, bad)); err == nil {
		t.Fatal("illegal overflow must fail validation")
	}
}

func TestSemanticOverloadBudgetValidation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		query, syncBudget int
		wantField         string
	}{
		{name: "disabled"},
		{name: "query only", query: 2000},
		{name: "sync only", syncBudget: 2000},
		{name: "both", query: 2000, syncBudget: 2300},
		{name: "equal", query: 550, syncBudget: 600},
		{name: "negative query", query: -1, wantField: "overload_query_budget_ms"},
		{name: "negative sync", syncBudget: -1, wantField: "overload_sync_budget_ms"},
		{name: "query below base", query: 549, wantField: "overload_query_budget_ms"},
		{name: "sync below base", syncBudget: 599, wantField: "overload_sync_budget_ms"},
		{name: "sync below overload query", query: 2000, syncBudget: 1999, wantField: "overload_sync_budget_ms"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yaml := validConfig + fmt.Sprintf(`
cache:
  l3:
    query_budget_ms: 550
    sync_budget_ms: 600
    overload_query_budget_ms: %d
    overload_sync_budget_ms: %d
`, tc.query, tc.syncBudget)
			cfg, err := Load(writeTemp(t, yaml))
			if tc.wantField != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("want error for %s, got %v", tc.wantField, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if l3 := cfg.Cache.L3; l3.OverloadQueryBudgetMS != tc.query || l3.OverloadSyncBudgetMS != tc.syncBudget {
				t.Fatalf("wrong overload budgets: %d/%d", l3.OverloadQueryBudgetMS, l3.OverloadSyncBudgetMS)
			}
		})
	}
}
