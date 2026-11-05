package config

import "testing"

func TestRequestExecutionCoreConfig(t *testing.T) {
	for _, mode := range []string{"", "legacy", "modular", "staged"} {
		t.Run(mode, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, semanticRefreshEnabledConfig+"    execution_core: \""+mode+"\"\n"))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Cache.L3.ExecutionCore != mode || cfg.Cache.L3.OverlapUpstream {
				t.Fatalf("core=%q overlap=%v", cfg.Cache.L3.ExecutionCore, cfg.Cache.L3.OverlapUpstream)
			}
		})
	}
	for _, mode := range []string{"unknown", "7", "[]", "{}"} {
		if _, err := Load(writeTemp(t, semanticRefreshEnabledConfig+"    execution_core: "+mode+"\n")); err == nil {
			t.Fatalf("accepted core %s", mode)
		}
	}
}
