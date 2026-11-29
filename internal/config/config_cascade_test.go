package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const cascadeConfigFixture = `server:
  listen: 127.0.0.1:8080
auth:
  allow_anonymous: true
models:
  - name: small
    endpoints: [{id: a, url: 'http://127.0.0.1:6101'}]
  - name: large
    endpoints: [{id: b, url: 'http://127.0.0.1:6102'}]
`

const cascadeConfigRule = `routing:
  cascade:
    enabled: true
    rules:
      - entry_model: auto
        fast_model: small
        strong_model: large
`

func loadCascadeFixture(t *testing.T, suffix string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gateway.yaml")
	if err := os.WriteFile(path, []byte(cascadeConfigFixture+suffix), 0600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestCascadeConfigDefaultsAndExplicitValues(t *testing.T) {
	legacy, err := loadCascadeFixture(t, "")
	if err != nil || legacy.Routing.Cascade.Enabled || legacy.Routing.Cascade.Rule("auto") != nil {
		t.Fatalf("legacy defaults changed: %v", err)
	}
	cfg, err := loadCascadeFixture(t, cascadeConfigRule)
	if err != nil {
		t.Fatal(err)
	}
	r := cfg.Routing.Cascade.Rule("auto")
	if r == nil || r.ComplexityThreshold != .55 || r.LongPromptTokens != 2048 ||
		!r.EscalateOnTools || !r.EscalateOnLowConfidence || !r.AllowHeaderOverride || r.StreamPrebufferChars != 128 {
		t.Fatalf("defaults: %+v", r)
	}
	cfg, err = loadCascadeFixture(t, cascadeConfigRule+`        escalate_on_tools: false
        escalate_on_low_confidence: false
        allow_header_override: false
        stream_prebuffer_chars: 0
        complexity_threshold: 1
        refusal_patterns: ['(?i)recheck this claim']
        fast_cost_per_1k_tokens: 0.2
        strong_cost_per_1k_tokens: 1
`)
	if err != nil {
		t.Fatal(err)
	}
	r = cfg.Routing.Cascade.Rule("auto")
	if r.EscalateOnTools || r.EscalateOnLowConfidence || r.AllowHeaderOverride || r.StreamPrebufferChars != 0 ||
		r.ComplexityThreshold != 1 || r.FastCostPer1KTokens != .2 || r.StrongCostPer1KTokens != 1 ||
		!r.Refuses("RECHECK this claim") || !r.Refuses("我无法确定。") || !r.Refuses("I'm not sure") || r.Refuses("Here is the capital.") {
		t.Fatalf("explicit values or patterns: %+v", r)
	}
	if !cfg.Routing.Cascade.UsesTarget("small") || cfg.Routing.Cascade.ValidateTargets(cfg.Models[:1]) == nil {
		t.Fatal("active rule lost a topology target")
	}
}

func TestCascadeConfigValidation(t *testing.T) {
	for _, tc := range []struct{ name, input, field string }{
		{"no rules", "routing: {cascade: {enabled: true}}\n", "requires at least one rule"},
		{"missing target", strings.Replace(cascadeConfigRule, "strong_model: large", "strong_model: absent", 1), "distinct configured models"},
		{"same target", strings.Replace(cascadeConfigRule, "strong_model: large", "strong_model: small", 1), "distinct configured models"},
		{"duplicate", cascadeConfigRule + "      - {entry_model: auto, fast_model: small, strong_model: large}\n", "entry_model"},
		{"zero threshold", cascadeConfigRule + "        complexity_threshold: 0\n", "complexity_threshold"},
		{"high threshold", cascadeConfigRule + "        complexity_threshold: 1.01\n", "complexity_threshold"},
		{"nan threshold", cascadeConfigRule + "        complexity_threshold: .nan\n", "complexity_threshold"},
		{"negative cost", cascadeConfigRule + "        fast_cost_per_1k_tokens: -1\n", "token prices"},
		{"infinite cost", cascadeConfigRule + "        strong_cost_per_1k_tokens: .inf\n", "token prices"},
		{"negative buffer", cascadeConfigRule + "        stream_prebuffer_chars: -1\n", "stream_prebuffer_chars"},
		{"zero prompt", cascadeConfigRule + "        long_prompt_tokens: 0\n", "long_prompt_tokens"},
		{"bad regex", cascadeConfigRule + "        refusal_patterns: ['[']\n", "refusal_patterns"},
		{"empty match", cascadeConfigRule + "        refusal_patterns: ['.*']\n", "refusal_patterns"},
		{"unknown field", cascadeConfigRule + "        bogus: false\n", "bogus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadCascadeFixture(t, tc.input)
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("wanted error containing %q, got %v", tc.field, err)
			}
		})
	}
}
