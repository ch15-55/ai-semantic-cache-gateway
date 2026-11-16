package config

import (
	"fmt"
	"testing"
)

func TestSemanticCostControls(t *testing.T) {
	for _, tc := range []struct {
		name      string
		suffix    string
		coalesce  bool
		canonical bool
	}{
		{name: "absent"},
		{name: "off", suffix: "    coalesce_profiles: false\n    canonical_rerank_order: false\n"},
		{name: "coalesce", suffix: "    coalesce_profiles: true\n", coalesce: true},
		{name: "canonical", suffix: "    canonical_rerank_order: true\n", canonical: true},
		{name: "both", suffix: "    coalesce_profiles: true\n    canonical_rerank_order: true\n", coalesce: true, canonical: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, stage1CfgBase+tc.suffix))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Cache.L3.CoalesceProfiles != tc.coalesce || cfg.Cache.L3.CanonicalRerankOrder != tc.canonical {
				t.Fatal("independent cost control values were not preserved")
			}
			if cfg.Cache.L3.Score.Threshold != .92 || cfg.Cache.L3.Score.Margin != .08 {
				t.Fatal("cost control changed safety thresholds")
			}
		})
	}
	for _, field := range []string{"coalesce_profiles", "canonical_rerank_order"} {
		if _, err := Load(writeTemp(t, stage1CfgBase+fmt.Sprintf("    %s: invalid\n", field))); err == nil {
			t.Fatalf("invalid bool accepted for %s", field)
		}
	}
}
