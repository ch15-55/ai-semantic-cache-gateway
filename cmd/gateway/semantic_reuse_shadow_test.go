package main

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

func TestReuseShadowConfigurationReachesCache(t *testing.T) {
	l3 := &config.SemanticCacheConfig{ReuseShadow: config.SemanticReuseShadowConfig{
		Enabled: true, Mode: "enforce", Endpoint: "http://127.0.0.1:12345/v1/chat/completions",
		Model: "test-reviewer", APIKey: "test-review-key", TimeoutMS: 250,
		MaxResponseBytes: 8192, MaxCandidates: 1, MaxConcurrent: 3, MaxCalls: 7,
	}}
	got := semanticReuseShadowOptions(l3)
	if !got.Enabled || got.Mode != "enforce" || got.Endpoint != l3.ReuseShadow.Endpoint || got.Model != l3.ReuseShadow.Model ||
		got.APIKey != l3.ReuseShadow.APIKey || got.Timeout != 250*time.Millisecond ||
		got.MaxResponseBytes != 8192 || got.MaxCandidates != 1 || got.MaxConcurrent != 3 || got.MaxCalls != 7 {
		t.Fatal("reuse shadow configuration was not fully wired")
	}
}

func TestReuseShadowWiringDefaultIsDisabled(t *testing.T) {
	got := semanticReuseShadowOptions(nil)
	want := (*config.SemanticCacheConfig)(nil).EffectiveReuseShadow()
	if got.Enabled || got.Mode != "shadow" || got.Mode != want.Mode || got.Endpoint != "" || got.Model != "" || got.APIKey != "" ||
		got.Timeout != time.Duration(want.TimeoutMS)*time.Millisecond ||
		got.MaxResponseBytes != want.MaxResponseBytes || got.MaxCandidates != want.MaxCandidates ||
		got.MaxConcurrent != want.MaxConcurrent || got.MaxCalls != want.MaxCalls {
		t.Fatal("default wiring must preserve M0 defaults and stay disabled")
	}
}
