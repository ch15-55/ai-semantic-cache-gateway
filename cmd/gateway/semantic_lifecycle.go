package main

import (
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

func semanticLifecycleOptions(l3 *config.SemanticCacheConfig) (cache.SemanticEvictionOptions, cache.SemanticQueryMemoOptions) {
	e, m := l3.Eviction, l3.QueryMemo
	return cache.SemanticEvictionOptions{
		PublicationWait: e.PublicationWait,
		Enabled:         e.Enabled, Owner: e.Owner, ExclusiveCollection: e.ExclusiveCollection,
		Capacity: e.Capacity, HighWatermark: e.HighWatermark, LowWatermark: e.LowWatermark, DeleteRatio: e.DeleteRatio,
		Strategy: e.Strategy, WeightAge: e.WeightAge, WeightFrequency: e.WeightFrequency, WeightNever: e.WeightNever,
		NewGrace: time.Duration(e.NewGraceMS) * time.Millisecond, HitGrace: time.Duration(e.HitGraceMS) * time.Millisecond,
		AgeScale: time.Duration(e.AgeScaleMS) * time.Millisecond, FrequencyHalfLife: time.Duration(e.FrequencyHalfLifeMS) * time.Millisecond,
		FrequencyScale: e.FrequencyScale, Interval: time.Duration(e.IntervalMS) * time.Millisecond,
		BatchSize: e.BatchSize, WorkBudget: time.Duration(e.WorkBudgetMS) * time.Millisecond,
	}, cache.SemanticQueryMemoOptions{Enabled: m.Enabled, Capacity: m.Capacity, MaxBytes: m.MaxBytes, HitTTL: time.Duration(m.HitTTLMS) * time.Millisecond, MissTTL: time.Duration(m.MissTTLMS) * time.Millisecond}
}
