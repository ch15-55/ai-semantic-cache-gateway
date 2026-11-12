package config

import (
	"math"
	"strings"
	"testing"
)

func TestNormalizeModelsOwnsTopologyAndAppliesDefaults(t *testing.T) {
	before := []ModelConfig{{Name: "m", Endpoints: []EndpointConfig{{ID: "e", URL: "http://127.0.0.1:9001/base"}}}}
	after, err := NormalizeModels(before)
	if err != nil {
		t.Fatal(err)
	}
	if after[0].BackendModel != "m" || after[0].CacheRevision != "m" || after[0].Endpoints[0].Weight != 1 {
		t.Fatalf("missing defaults: %+v", after)
	}
	after[0].Endpoints[0].URL = "http://other"
	if before[0].BackendModel != "" || before[0].Endpoints[0].Weight != 0 || before[0].Endpoints[0].URL != "http://127.0.0.1:9001/base" {
		t.Fatal("normalization mutated its input")
	}
}

func TestNormalizeModelsRejectsInvalidEndpointBoundaries(t *testing.T) {
	for _, address := range []string{"http://", "http:///missing-host", "http://host:0", "http://host:65536", "http://host:", "http://user:private-credential@host", "http://host?token=private-credential", "http://host#fragment", "http://127.0.0.1:9#", "file:///tmp/model"} {
		t.Run(address, func(t *testing.T) {
			models, err := NormalizeModels([]ModelConfig{{Name: "m", Endpoints: []EndpointConfig{{ID: "e", URL: address}}}})
			if err == nil || models != nil {
				t.Fatal("invalid topology was accepted")
			}
			if strings.Contains(err.Error(), "private-credential") {
				t.Fatal("rejected credentials leaked in validation error")
			}
		})
	}
	for _, address := range []string{"http://127.0.0.1:9001", "https://backend.example/base", "https://backend.example/base%23path", "http://[::1]:9001"} {
		if _, err := NormalizeModels([]ModelConfig{{Name: "m", Endpoints: []EndpointConfig{{ID: "e", URL: address}}}}); err != nil {
			t.Fatalf("valid backend %s: %v", address, err)
		}
	}
	if _, err := NormalizeModels([]ModelConfig{{Name: "m", Endpoints: []EndpointConfig{{ID: "e", URL: "http://backend", MaxContext: -1}}}}); err == nil {
		t.Fatal("negative endpoint context accepted")
	}
	if _, err := NormalizeModels([]ModelConfig{{Name: "a", Endpoints: []EndpointConfig{{ID: "e", URL: "http://backend"}}}, {Name: "b", Endpoints: []EndpointConfig{{ID: "e", URL: "http://other"}}}}); err == nil {
		t.Fatal("cross-model duplicate endpoint accepted")
	}
}

func TestLoadRejectsTrailingYAMLDocumentsAndRelativePaths(t *testing.T) {
	if _, err := Load(writeTemp(t, validConfig+"\n---\nauth:\n  allow_anonymous: true\n")); err == nil {
		t.Fatal("silently ignored a second YAML document")
	}
	if _, err := Load("config.example.yaml"); err == nil || !strings.Contains(err.Error(), "绝对路径") {
		t.Fatal("relative config path did not fail at the path boundary")
	}
}

func TestSemanticDependencyResponseLimitValidation(t *testing.T) {
	for _, limit := range []int64{0, 1024, 64 << 20} {
		cfg, err := Load(writeTemp(t, validConfig))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Cache.L3 = &SemanticCacheConfig{MaxResponseBytes: limit}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("valid limit %d: %v", limit, err)
		}
	}
	for _, limit := range []int64{-1, math.MaxInt64} {
		cfg, err := Load(writeTemp(t, validConfig))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Cache.L3 = &SemanticCacheConfig{MaxResponseBytes: limit}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("invalid response limit accepted: %d", limit)
		}
	}
}

func TestPrefixResourceBudgetValidation(t *testing.T) {
	for _, fields := range []PrefixConf{{}, {MaxEntries: 1, MaxSharedPublishes: 1}, {MaxEntries: 16384, MaxSharedPublishes: 16}} {
		cfg, err := Load(writeTemp(t, validConfig))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Prefix = fields
		if err := cfg.Validate(); err != nil {
			t.Fatalf("valid prefix resource limits %+v: %v", fields, err)
		}
	}
	for _, fields := range []PrefixConf{{MaxEntries: -1}, {MaxSharedPublishes: -1}} {
		cfg, err := Load(writeTemp(t, validConfig))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Prefix = fields
		if err := cfg.Validate(); err == nil {
			t.Fatalf("negative prefix resource limits accepted: %+v", fields)
		}
	}
}

func TestQdrantSearchWidthValidation(t *testing.T) {
	for _, tc := range []struct {
		driver string
		ef     int
		valid  bool
	}{{"", 0, true}, {"qdrant", 0, true}, {"qdrant", 64, true}, {"qdrant", -1, false}, {"memory", 64, false}} {
		cfg, err := Load(writeTemp(t, validConfig))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Cache.L3 = &SemanticCacheConfig{VectorStore: SemanticVectorStoreConfig{Driver: tc.driver, HNSWEF: tc.ef}}
		if err := cfg.Validate(); (err == nil) != tc.valid {
			t.Fatalf("driver=%q ef=%d valid=%v: %v", tc.driver, tc.ef, tc.valid, err)
		}
	}
}
