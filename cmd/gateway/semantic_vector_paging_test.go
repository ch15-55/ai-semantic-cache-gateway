package main

import (
	"maas-smart-gateway/internal/config"
	"testing"
)

func TestSemanticVectorScrollPageMapping(t *testing.T) {
	l3 := &config.SemanticCacheConfig{VectorStore: config.SemanticVectorStoreConfig{ScrollPageSize: 37}}
	_, _, vector := semanticDependencyOptions(l3)
	if vector.ScrollPageSize != 37 {
		t.Fatal("configured vector page size did not reach M8")
	}
}
