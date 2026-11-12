package main

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

func TestDependencyResponseBudgetReachesEveryClient(t *testing.T) {
	for _, limit := range []int64{0, 1 << 20, 64 << 20} {
		l3 := &config.SemanticCacheConfig{MaxResponseBytes: limit}
		l3.Embedding.Endpoint, l3.Reranker.Endpoint, l3.VectorStore.Address = "http://embedding", "http://rerank", "http://vectors"
		l3.Embedding.TimeoutMS, l3.Reranker.TimeoutMS = 50, 75
		embedding, reranker, vector := semanticDependencyOptions(l3)
		if embedding.MaxResponseBytes != limit || reranker.MaxResponseBytes != limit || vector.MaxResponseBytes != limit {
			t.Fatalf("dependency budget was not wired to every client: %d", limit)
		}
		if embedding.Endpoint != l3.Embedding.Endpoint || reranker.Endpoint != l3.Reranker.Endpoint || vector.Address != l3.VectorStore.Address || embedding.Timeout != 50*time.Millisecond || reranker.Timeout != 75*time.Millisecond {
			t.Fatal("response budget wiring changed the dependency identity or timeout")
		}
	}
}

func TestQdrantSearchWidthWiring(t *testing.T) {
	for _, ef := range []int{0, 32, 64, 128} {
		l3 := &config.SemanticCacheConfig{}
		l3.VectorStore = config.SemanticVectorStoreConfig{Driver: "qdrant", Address: "http://vectors", Collection: "test", HNSWEF: ef}
		_, _, vector := semanticDependencyOptions(l3)
		if vector.HNSWEF != ef || vector.Driver != "qdrant" || vector.Collection != "test" {
			t.Fatalf("Qdrant search options changed during wiring: %+v", vector)
		}
	}
}
