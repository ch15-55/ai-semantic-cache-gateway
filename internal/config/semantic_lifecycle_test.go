package config

import (
	"math"
	"testing"
)

func TestSemanticLifecycleConfigValidation(t *testing.T) {
	valid := SemanticCacheConfig{Enabled: true, Mode: "enforce", Eviction: SemanticEvictionConfig{
		Enabled: true, Owner: "owned-test", ExclusiveCollection: true, Capacity: 100,
		HighWatermark: .8, LowWatermark: .6, DeleteRatio: .3,
		WeightAge: 1, NewGraceMS: 1000, HitGraceMS: 500, AgeScaleMS: 1000,
		FrequencyHalfLifeMS: 10000, FrequencyScale: 1, IntervalMS: 1000, BatchSize: 10, WorkBudgetMS: 100,
	}, QueryMemo: SemanticQueryMemoConfig{Enabled: true, Capacity: 10, MaxBytes: 1024, HitTTLMS: 1000, MissTTLMS: 100}}
	if err := valid.validateLifecycle(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*SemanticCacheConfig){
		"nan":        func(c *SemanticCacheConfig) { c.Eviction.WeightNever = math.NaN() },
		"infinite":   func(c *SemanticCacheConfig) { c.Eviction.HighWatermark = math.Inf(1) },
		"watermarks": func(c *SemanticCacheConfig) { c.Eviction.LowWatermark = .8 },
		"ratio":      func(c *SemanticCacheConfig) { c.Eviction.DeleteRatio = 0 },
		"weights":    func(c *SemanticCacheConfig) { c.Eviction.WeightNever = 1 },
		"shared":     func(c *SemanticCacheConfig) { c.Eviction.ExclusiveCollection = false },
		"owner":      func(c *SemanticCacheConfig) { c.Eviction.Owner = "" },
		"budget":     func(c *SemanticCacheConfig) { c.Eviction.WorkBudgetMS = 2000 },
		"combined budget overflow": func(c *SemanticCacheConfig) {
			c.Eviction.WorkBudgetMS = math.MaxInt64 / 1000000
			c.Eviction.IntervalMS = c.Eviction.WorkBudgetMS
			c.QueryBudgetMS = 1
		},
		"grace": func(c *SemanticCacheConfig) { c.Eviction.NewGraceMS = 0 },
		"memo":  func(c *SemanticCacheConfig) { c.QueryMemo.MissTTLMS = 0 },
		"unused publication wait": func(c *SemanticCacheConfig) {
			c.Eviction.Enabled = false
			c.QueryMemo.Enabled = false
			c.Eviction.PublicationWait = true
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := valid
			mutate(&c)
			if c.validateLifecycle() == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	if err := (&SemanticCacheConfig{}).validateLifecycle(); err != nil {
		t.Fatal(err)
	}
}
