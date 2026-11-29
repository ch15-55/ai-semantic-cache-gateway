package config

import (
	"strings"
	"testing"
)

func TestSoftPDConfig(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig))
	if err != nil || cfg.Routing.SoftPD != DefaultSoftPD() || cfg.Routing.SoftPD.Enabled {
		t.Fatalf("unexpected defaults: config=%+v err=%v", cfg, err)
	}
	cfg, err = Load(writeTemp(t, validConfig+"routing: {soft_pd: {enabled: true, decode_heavy_active: 3}}\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultSoftPD()
	want.Enabled, want.DecodeHeavyActive = true, 3
	if cfg.Routing.SoftPD != want {
		t.Fatalf("got %+v, want %+v", cfg.Routing.SoftPD, want)
	}
	for _, bad := range []string{
		"soft_pd: {long_prompt_tokens: 0}",
		"soft_pd: {prefill_heavy_tokens: -1}",
		"soft_pd: {decode_heavy_active: -1}",
		"soft_pd: {isolate_penalty: .inf}",
		"soft_pd: {isolate_penalty: .nan}",
		"soft_pd: {prefix_hit_exempt_ratio: 1.1}",
		"soft_pd: {prefix_hit_exempt_ratio: 0}",
		"strategy: estimated_completion, soft_pd: {enabled: true}",
	} {
		_, err := Load(writeTemp(t, validConfig+"routing: {"+bad+"}\n"))
		if err == nil || !strings.Contains(err.Error(), "routing.soft_pd") {
			t.Errorf("%s: expected a soft PD validation error, got %v", bad, err)
		}
	}
}
