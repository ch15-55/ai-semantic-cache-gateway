package main

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

func TestSemanticLifecycleOptionsMapping(t *testing.T) {
	l3 := &config.SemanticCacheConfig{Eviction: config.SemanticEvictionConfig{
		Enabled: true, PublicationWait: true, Owner: "owned", ExclusiveCollection: true, Capacity: 200, HighWatermark: .8, LowWatermark: .6, DeleteRatio: .2,
		WeightAge: 0, WeightFrequency: .25, WeightNever: .75, NewGraceMS: 73, HitGraceMS: 91, AgeScaleMS: 101, FrequencyHalfLifeMS: 207,
		FrequencyScale: 2, IntervalMS: 330, BatchSize: 17, WorkBudgetMS: 19,
	}, QueryMemo: config.SemanticQueryMemoConfig{Enabled: true, Capacity: 11, MaxBytes: 4096, HitTTLMS: 37, MissTTLMS: 23}}
	e, m := semanticLifecycleOptions(l3)
	if !e.Enabled || !e.PublicationWait || e.Owner != "owned" || !e.ExclusiveCollection || e.Capacity != 200 || e.HighWatermark != .8 || e.LowWatermark != .6 || e.DeleteRatio != .2 {
		t.Fatal("eviction scalar mapping")
	}
	if e.WeightAge != 0 || e.WeightFrequency != .25 || e.WeightNever != .75 || e.FrequencyScale != 2 {
		t.Fatal("explicit weights changed")
	}
	if e.NewGrace != 73*time.Millisecond || e.HitGrace != 91*time.Millisecond || e.AgeScale != 101*time.Millisecond || e.FrequencyHalfLife != 207*time.Millisecond || e.Interval != 330*time.Millisecond || e.WorkBudget != 19*time.Millisecond || e.BatchSize != 17 {
		t.Fatal("duration or batch mapping")
	}
	if !m.Enabled || m.Capacity != 11 || m.MaxBytes != 4096 || m.HitTTL != 37*time.Millisecond || m.MissTTL != 23*time.Millisecond {
		t.Fatal("memo mapping")
	}
}
