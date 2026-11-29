package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDisaggregatedPDConfig(t *testing.T) {
	base := `server: {listen: "127.0.0.1:8080"}
auth: {allow_anonymous: true}
models:
  - name: test
    endpoints:
      - {id: combined, url: "http://localhost:8081"}
`
	load := func(data string) (*Config, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	cfg, err := load(base)
	if err != nil {
		t.Fatal(err)
	}
	pd := cfg.Routing.DisaggregatedPD
	if pd.Enabled || pd.MinPromptTokens != 1024 || pd.PrefillTimeout() != 30*time.Second ||
		pd.TransferField() != "kv_transfer_params" || !pd.AllowsFallback() || cfg.Models[0].UsesDisaggregatedPD() {
		t.Fatalf("unexpected defaults: %+v", pd)
	}
	explicit := base + `      - {id: p, url: "http://localhost:8082", role: prefill}
      - {id: d, url: "http://localhost:8083", role: decode}
routing:
  disaggregated_pd: {enabled: true, min_prompt_tokens: 0, prefill_timeout_ms: 88, kv_transfer_field: custom_kv, fallback_to_unified: false}
  queue:
    slo: {deduct_estimated_prefill: true, prefill_reserve_ms: 42}
`
	cfg, err = load(explicit)
	if err != nil {
		t.Fatal(err)
	}
	pd = cfg.Routing.DisaggregatedPD
	if !pd.Enabled || pd.MinPromptTokens != 0 || pd.PrefillTimeout() != 88*time.Millisecond ||
		pd.TransferField() != "custom_kv" || pd.AllowsFallback() || !cfg.Models[0].UsesDisaggregatedPD() ||
		!cfg.Routing.Queue.SLO.DeductEstimatedPrefill || cfg.Routing.Queue.SLO.PrefillReserveMS != 42 {
		t.Fatalf("wrong explicit config: %+v", pd)
	}
	for _, tc := range []struct{ before, after, want string }{
		{"role: decode", "role: other", ".role must be"},
		{"role: decode", "role: both", "needs prefill and decode"},
		{"custom_kv", "messages", "collides"},
		{"prefill_reserve_ms: 42", "prefill_reserve_ms: -1", "prefill_reserve_ms"},
	} {
		if _, err := load(strings.Replace(explicit, tc.before, tc.after, 1)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%q error = %v, want %q", tc.after, err, tc.want)
		}
	}
}
