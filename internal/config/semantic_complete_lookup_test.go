package config

import "testing"

func TestSemanticCompleteLookupConfig(t *testing.T) {
	for _, tc := range []struct {
		name, suffix string
		want         bool
	}{
		{name: "default"},
		{name: "disabled", suffix: "    complete_lookup: false\n"},
		{name: "enabled", suffix: "    complete_lookup: true\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, stage1CfgBase+tc.suffix))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Cache.L3.CompleteLookup != tc.want || cfg.Cache.L3.QueryBudgetMS <= 0 {
				t.Fatal("complete lookup altered default/background budget semantics")
			}
			if cfg.Cache.L3.Score.Threshold != .92 || cfg.Cache.L3.Score.Margin != .08 {
				t.Fatal("complete lookup changed correctness thresholds")
			}
		})
	}
	if _, err := Load(writeTemp(t, stage1CfgBase+"    complete_lookup: invalid\n")); err == nil {
		t.Fatal("invalid complete_lookup boolean accepted")
	}
	for _, value := range []string{"-1", "invalid", "1.5"} {
		if _, err := Load(writeTemp(t, stage1CfgBase+"    complete_lookup_max_workflows: "+value+"\n")); err == nil {
			t.Fatalf("invalid complete workflow capacity accepted: %s", value)
		}
	}
	cfg, err := Load(writeTemp(t, stage1CfgBase+"    complete_lookup: true\n    complete_lookup_max_workflows: 7\n"))
	if err != nil || cfg.Cache.L3.CompleteLookupMaxWorkflows != 7 {
		t.Fatalf("explicit complete workflow capacity lost: %v", err)
	}
}
