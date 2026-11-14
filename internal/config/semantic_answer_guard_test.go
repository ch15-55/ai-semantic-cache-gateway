package config

import (
	"strings"
	"testing"
)

func TestSemanticAnswerGuardValidation(t *testing.T) {
	valid := SemanticCacheConfig{Enabled: true, Mode: "enforce", MaxResponseBytes: 8192, AnswerGuard: SemanticAnswerGuardConfig{Enabled: true, MaxAnswerBytes: 4096}}
	if err := valid.validateAnswerGuard(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*SemanticCacheConfig){
		"negative":    func(c *SemanticCacheConfig) { c.AnswerGuard.Enabled = false; c.AnswerGuard.MaxAnswerBytes = -1 },
		"zero":        func(c *SemanticCacheConfig) { c.AnswerGuard.MaxAnswerBytes = 0 },
		"too_large":   func(c *SemanticCacheConfig) { c.AnswerGuard.MaxAnswerBytes = 8193 },
		"disabled_l3": func(c *SemanticCacheConfig) { c.Enabled = false },
		"shadow":      func(c *SemanticCacheConfig) { c.Mode = "shadow" },
	} {
		t.Run(name, func(t *testing.T) {
			c := valid
			mutate(&c)
			if c.validateAnswerGuard() == nil {
				t.Fatal("unsafe guard configuration accepted")
			}
		})
	}
	if err := (&SemanticCacheConfig{}).validateAnswerGuard(); err != nil {
		t.Fatal(err)
	}
}

func TestSemanticAnswerGuardDeliveryValidation(t *testing.T) {
	c := Config{Cache: CacheConfig{Enabled: true, Singleflight: SingleflightConfig{DeliveryMode: "live_fanout"}, L3: &SemanticCacheConfig{Enabled: true, Mode: "enforce", AnswerGuard: SemanticAnswerGuardConfig{Enabled: true, MaxAnswerBytes: 4096}}}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "answer_guard requires complete_replay") {
		t.Fatalf("live delivery bypass accepted: %v", err)
	}
	c.Cache.Enabled = false
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "answer_guard requires cache.enabled=true") {
		t.Fatalf("disabled cache silently accepted guard: %v", err)
	}
	l3 := SemanticCacheConfig{Enabled: true, Mode: "enforce", AnswerGuard: SemanticAnswerGuardConfig{Enabled: true, MaxAnswerBytes: (64 << 20) + 1}}
	if l3.validateAnswerGuard() == nil {
		t.Fatal("default wire bound was bypassed")
	}
}
