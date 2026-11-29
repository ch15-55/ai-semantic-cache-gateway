package main

import (
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

// semanticDependencyOptions wires the same response budget to every L3 client.
func semanticDependencyOptions(l3 *config.SemanticCacheConfig) (cache.SemanticServiceOptions, cache.SemanticServiceOptions, cache.SemanticVectorStoreOptions) {
	embedding := cache.SemanticServiceOptions{Endpoint: l3.Embedding.Endpoint, Model: l3.Embedding.Model,
		Endpoints: l3.Embedding.Endpoints, Strategy: l3.Embedding.Strategy,
		APIKey: l3.Embedding.APIKey, Timeout: time.Duration(l3.Embedding.TimeoutMS) * time.Millisecond, MaxResponseBytes: l3.MaxResponseBytes,
		MaxProbeLatency: time.Duration(l3.Embedding.MaxProbeLatencyMS) * time.Millisecond}
	reranker := cache.SemanticServiceOptions{Endpoint: l3.Reranker.Endpoint, Model: l3.Reranker.Model,
		Endpoints: l3.Reranker.Endpoints, Strategy: l3.Reranker.Strategy,
		APIKey: l3.Reranker.APIKey, Timeout: time.Duration(l3.Reranker.TimeoutMS) * time.Millisecond, MaxResponseBytes: l3.MaxResponseBytes,
		MaxConcurrentDocuments: l3.Reranker.MaxConcurrentDocuments, MinRPCBudget: time.Duration(l3.Reranker.MinRPCBudgetMS) * time.Millisecond,
		MaxQueueWait:                 time.Duration(l3.Reranker.MaxQueueWaitMS) * time.Millisecond,
		MaxProbeLatency:              time.Duration(l3.Reranker.MaxProbeLatencyMS) * time.Millisecond,
		DeduplicateEquivalentAnswers: l3.Reranker.DeduplicateEquivalentAnswers,
		Equivalence:                  l3.Reranker.Equivalence,
		AllowCrossLingual:            l3.MultilingualEmbedding()}
	vector := cache.SemanticVectorStoreOptions{Driver: l3.VectorStore.Driver, Address: l3.VectorStore.Address,
		Collection: l3.VectorStore.Collection, APIKey: l3.VectorStore.APIKey, SearchConcurrency: l3.VectorStore.SearchConcurrency,
		MaxResponseBytes: l3.MaxResponseBytes, HNSWEF: l3.VectorStore.HNSWEF, ScrollPageSize: l3.VectorStore.ScrollPageSize,
		SearchTimeout: time.Duration(l3.VectorStore.TimeoutMS) * time.Millisecond}
	return embedding, reranker, vector
}
