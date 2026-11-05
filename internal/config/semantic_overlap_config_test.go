package config

import "testing"

func TestSemanticOverlapConfigCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		overlap     bool
	}{
		{"legacy", validConfig, false},
		{"enabled_l3_default_off", semanticRefreshEnabledConfig, false},
		{"explicit_off", semanticRefreshEnabledConfig + "    overlap_upstream: false\n", false},
		{"explicit_on", semanticRefreshEnabledConfig + "    overlap_upstream: true\n", true},
		{"does_not_enable_l3", validConfig + "\ncache:\n  l3:\n    overlap_upstream: true\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, tc.input))
			if err != nil {
				t.Fatal(err)
			}
			got := cfg.Cache.L3 != nil && cfg.Cache.L3.OverlapUpstream
			if got != tc.overlap {
				t.Fatalf("overlap=%v, want %v", got, tc.overlap)
			}
			if tc.name == "does_not_enable_l3" && cfg.Cache.L3.Enabled {
				t.Fatal("overlap must not implicitly enable semantic caching")
			}
		})
	}
}

func TestSemanticOverlapConfigRejectsInvalidType(t *testing.T) {
	for _, value := range []string{"7", "not-a-bool", "[]", "{}"} {
		if _, err := Load(writeTemp(t, semanticRefreshEnabledConfig+"    overlap_upstream: "+value+"\n")); err == nil {
			t.Fatalf("non-boolean overlap config accepted: %s", value)
		}
	}
}
