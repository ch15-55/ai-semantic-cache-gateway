package config

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func reuseShadowTestConfig(t *testing.T) *Config {
	t.Helper()
	c, err := Load(writeTemp(t, validConfig))
	if err != nil {
		t.Fatal(err)
	}
	c.Cache.Enabled = true
	c.Cache.L3 = &SemanticCacheConfig{
		Enabled: true, Mode: "shadow", KnowledgeRevision: "shadow-config-test",
		ContextWindowTokens: 32768, ChunkTokens: 2048, ChunkOverlapTokens: 256,
		DenseCandidates: 20, SparseCandidates: 20, FusedCandidates: 10, RerankCandidates: 2,
		QueryBudgetMS: 1000, ProfileQueueCapacity: 64, MaxEntries: 100, TTLSeconds: 3600,
		Score:       SemanticScoreConfig{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .08},
		Embedding:   SemanticEmbeddingConfig{Endpoint: "http://127.0.0.1:8100/embedding", Model: "test-embedding", TimeoutMS: 500},
		Reranker:    SemanticRerankerConfig{Endpoint: "http://127.0.0.1:8101/rerank", Model: "test-reranker", TimeoutMS: 500},
		VectorStore: SemanticVectorStoreConfig{Driver: "memory"},
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestReuseShadowDefaultsAndDisabledLoad(t *testing.T) {
	c, err := Load(writeTemp(t, validConfig+"\ncache:\n  l3:\n    reuse_shadow:\n      enabled: false\n"))
	if err != nil {
		t.Fatal(err)
	}
	got := c.Cache.L3.EffectiveReuseShadow()
	if got.Enabled || got.Mode != "shadow" || got.Endpoint != "" || got.Model != "" || got.APIKey != "" ||
		got.TimeoutMS != 1000 || got.MaxResponseBytes != 65536 || got.MaxCandidates != 2 ||
		got.MaxConcurrent != 2 || got.MaxCalls != 1000 {
		t.Fatalf("unexpected effective defaults: %+v", got)
	}
	if c.Cache.L3.ReuseShadow != (SemanticReuseShadowConfig{}) {
		t.Fatal("effective getter mutated zero-value configuration")
	}
	var absent *SemanticCacheConfig
	if absent.EffectiveReuseShadow() != got {
		t.Fatal("nil L3 must preserve disabled defaults")
	}
}

func TestReuseShadowEnabledValidation(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing_endpoint", func(c *Config) { c.Cache.L3.ReuseShadow.Endpoint = "" }, "reuse_shadow.endpoint"},
		{"missing_model", func(c *Config) { c.Cache.L3.ReuseShadow.Model = " \t" }, "reuse_shadow.model"},
		{"l3_disabled", func(c *Config) { c.Cache.L3.Enabled = false }, "cache.l3.enabled"},
		{"cache_disabled", func(c *Config) { c.Cache.Enabled = false }, "cache.enabled"},
		{"key_newline", func(c *Config) { c.Cache.L3.ReuseShadow.APIKey = "private\r\nvalue" }, "reuse_shadow.api_key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := reuseShadowTestConfig(t)
			c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Endpoint: "http://127.0.0.1:8102/v1/chat/completions", Model: "test-verifier"}
			tc.edit(c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %s validation failure, got %v", tc.want, err)
			}
			if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "test-verifier") || strings.Contains(err.Error(), "8102") {
				t.Fatal("configuration error leaked field contents")
			}
		})
	}
}

func TestReuseShadowEndpointAndRedaction(t *testing.T) {
	for _, endpoint := range []string{"", "127.0.0.1:8102", "ftp://127.0.0.1/v1/chat/completions", "http:///path", "http://user:secret@localhost/path", "http://localhost/path?secret=private", "http://localhost/path?", "http://localhost/path#secret", "http://localhost/path#", "http://localhost:", "http://localhost:0/path", "http://localhost:65536/path", "http://localhost:invalid/path"} {
		t.Run(endpoint, func(t *testing.T) {
			c := reuseShadowTestConfig(t)
			c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Endpoint: endpoint, Model: "test-verifier"}
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), "reuse_shadow.endpoint") {
				t.Fatalf("invalid endpoint accepted: %v", err)
			}
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "localhost") {
				t.Fatal("endpoint validation leaked URL content")
			}
		})
	}
	for _, endpoint := range []string{"http://127.0.0.1:8102/v1/chat/completions", "https://example.invalid/proxy/chat/completions", "http://[::1]:8102/v1/chat/completions"} {
		c := reuseShadowTestConfig(t)
		c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Endpoint: endpoint, Model: "test-verifier"}
		if err := c.Validate(); err != nil {
			t.Fatalf("valid complete endpoint rejected: %v", err)
		}
	}
}

func TestReuseShadowResourceBounds(t *testing.T) {
	for _, item := range []struct {
		name string
		max  int64
		set  func(*SemanticReuseShadowConfig, int64)
	}{
		{"timeout_ms", 60000, func(c *SemanticReuseShadowConfig, v int64) { c.TimeoutMS = int(v) }},
		{"max_response_bytes", 1 << 20, func(c *SemanticReuseShadowConfig, v int64) { c.MaxResponseBytes = v }},
		{"max_candidates", 2, func(c *SemanticReuseShadowConfig, v int64) { c.MaxCandidates = int(v) }},
		{"max_concurrent", 64, func(c *SemanticReuseShadowConfig, v int64) { c.MaxConcurrent = int(v) }},
		{"max_calls", 1000000, func(c *SemanticReuseShadowConfig, v int64) { c.MaxCalls = v }},
	} {
		for _, value := range []int64{-1, item.max + 1} {
			t.Run(item.name, func(t *testing.T) {
				c := reuseShadowTestConfig(t)
				item.set(&c.Cache.L3.ReuseShadow, value)
				if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "reuse_shadow."+item.name) {
					t.Fatalf("invalid resource bound accepted: %v", err)
				}
			})
		}
	}
}

func TestReuseShadowLoadExplicitAndNoNetwork(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	t.Setenv("ROUTECACHE_TEST_REUSE_KEY", "test-shadow-key")
	c, err := Load(writeTemp(t, validConfig+"\ncache:\n  l3:\n    reuse_shadow:\n      enabled: false\n      mode: shadow\n      endpoint: '"+server.URL+"/v1/chat/completions'\n      model: 'test-verifier'\n      api_key: '${ROUTECACHE_TEST_REUSE_KEY}'\n      timeout_ms: 250\n      max_response_bytes: 1024\n      max_candidates: 1\n      max_concurrent: 1\n      max_calls: 7\n"))
	if err != nil {
		t.Fatal(err)
	}
	got := c.Cache.L3.EffectiveReuseShadow()
	if got.Mode != "shadow" || got.TimeoutMS != 250 || got.MaxResponseBytes != 1024 || got.MaxCandidates != 1 || got.MaxConcurrent != 1 || got.MaxCalls != 7 || got.APIKey != "test-shadow-key" || got.Enabled {
		t.Fatal("explicit fields or credential expansion not preserved")
	}
	if calls.Load() != 0 {
		t.Fatal("configuration loading made network requests")
	}
	c = reuseShadowTestConfig(t)
	c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Endpoint: server.URL + "/v1/chat/completions", Model: "test-verifier"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("enabled configuration validation made network requests")
	}
}

func TestReuseShadowModeValidation(t *testing.T) {
	for _, mode := range []string{"", "shadow", "enforce"} {
		t.Run("valid_"+mode, func(t *testing.T) {
			c := reuseShadowTestConfig(t)
			c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Mode: mode,
				Endpoint: "http://127.0.0.1:8102/v1/chat/completions", Model: "test-verifier"}
			if mode == "enforce" {
				c.Cache.L3.Mode = "enforce"
				c.Cache.L3.VectorStore = SemanticVectorStoreConfig{Driver: "qdrant", Address: "http://127.0.0.1:6333", Collection: "test-review-mode"}
			}
			if err := c.Validate(); err != nil {
				t.Fatal(err)
			}
			want := mode
			if want == "" {
				want = "shadow"
			}
			if got := c.Cache.L3.EffectiveReuseShadow().Mode; got != want {
				t.Fatalf("effective mode=%q, want %q", got, want)
			}
			if c.Cache.L3.ReuseShadow.Mode != mode {
				t.Fatal("effective getter changed raw mode")
			}
		})
	}
	for _, item := range []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"unknown_disabled", func(c *Config) {
			c.Cache.L3.ReuseShadow.Mode = "private-invalid-mode"
			c.Cache.L3.ReuseShadow.Enabled = false
		}, "reuse_shadow.mode"},
		{"enforce_disabled", func(c *Config) { c.Cache.L3.ReuseShadow.Enabled = false }, "reuse_shadow.enabled"},
		{"enforce_l3_disabled", func(c *Config) { c.Cache.L3.Enabled = false }, "cache.l3.enabled"},
		{"enforce_cache_disabled", func(c *Config) { c.Cache.Enabled = false }, "cache.enabled"},
		{"enforce_l3_shadow", func(c *Config) { c.Cache.L3.Mode = "shadow" }, "cache.l3.mode=enforce"},
	} {
		t.Run(item.name, func(t *testing.T) {
			c := reuseShadowTestConfig(t)
			c.Cache.L3.Mode = "enforce"
			c.Cache.L3.VectorStore = SemanticVectorStoreConfig{Driver: "qdrant", Address: "http://127.0.0.1:6333", Collection: "test-review-mode"}
			c.Cache.L3.ReuseShadow = SemanticReuseShadowConfig{Enabled: true, Mode: "enforce",
				Endpoint: "http://127.0.0.1:8102/v1/chat/completions", Model: "test-verifier"}
			item.edit(c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), item.want) {
				t.Fatalf("expected %s validation error, got %v", item.want, err)
			}
			if strings.Contains(err.Error(), "private-invalid-mode") {
				t.Fatal("mode validation leaked configured value")
			}
		})
	}
}
