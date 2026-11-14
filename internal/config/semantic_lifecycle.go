package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// SemanticEvictionConfig describes optional, exclusively owned cache maintenance.
// Ratios and weights are explicit when enabled, so a weight of zero stays zero.
type SemanticEvictionConfig struct {
	PublicationWait     bool    `yaml:"publication_wait"`
	Enabled             bool    `yaml:"enabled"`
	Owner               string  `yaml:"owner"`
	ExclusiveCollection bool    `yaml:"exclusive_collection"`
	Capacity            int     `yaml:"capacity"`
	HighWatermark       float64 `yaml:"high_watermark"`
	LowWatermark        float64 `yaml:"low_watermark"`
	DeleteRatio         float64 `yaml:"delete_ratio"`
	Strategy            string  `yaml:"strategy"`
	WeightAge           float64 `yaml:"weight_age"`
	WeightFrequency     float64 `yaml:"weight_frequency"`
	WeightNever         float64 `yaml:"weight_never"`
	NewGraceMS          int     `yaml:"new_grace_ms"`
	HitGraceMS          int     `yaml:"hit_grace_ms"`
	AgeScaleMS          int     `yaml:"age_scale_ms"`
	FrequencyHalfLifeMS int     `yaml:"frequency_half_life_ms"`
	FrequencyScale      float64 `yaml:"frequency_scale"`
	IntervalMS          int     `yaml:"interval_ms"`
	BatchSize           int     `yaml:"batch_size"`
	WorkBudgetMS        int     `yaml:"work_budget_ms"`
}

// SemanticQueryMemoConfig bounds complete, input- and generation-bound decisions.
type SemanticQueryMemoConfig struct {
	MaxBytes  int64 `yaml:"max_bytes"`
	Enabled   bool  `yaml:"enabled"`
	Capacity  int   `yaml:"capacity"`
	HitTTLMS  int   `yaml:"hit_ttl_ms"`
	MissTTLMS int   `yaml:"miss_ttl_ms"`
}

func (c *SemanticCacheConfig) validateLifecycle() error {
	e := c.Eviction
	var errs []error
	for _, field := range []struct {
		name  string
		value float64
	}{
		{"high_watermark", e.HighWatermark}, {"low_watermark", e.LowWatermark},
		{"delete_ratio", e.DeleteRatio}, {"weight_age", e.WeightAge},
		{"weight_frequency", e.WeightFrequency}, {"weight_never", e.WeightNever},
		{"frequency_scale", e.FrequencyScale},
	} {
		if math.IsNaN(field.value) || math.IsInf(field.value, 0) || field.value < 0 {
			errs = append(errs, fmt.Errorf("cache.l3.eviction.%s must be finite and nonnegative", field.name))
		}
	}
	for _, field := range []struct {
		name  string
		value int
	}{
		{"capacity", e.Capacity}, {"new_grace_ms", e.NewGraceMS}, {"hit_grace_ms", e.HitGraceMS},
		{"age_scale_ms", e.AgeScaleMS}, {"frequency_half_life_ms", e.FrequencyHalfLifeMS},
		{"interval_ms", e.IntervalMS}, {"batch_size", e.BatchSize}, {"work_budget_ms", e.WorkBudgetMS},
	} {
		if field.value < 0 || (strings.HasSuffix(field.name, "_ms") && int64(field.value) > math.MaxInt64/1000000) {
			errs = append(errs, fmt.Errorf("cache.l3.eviction.%s is outside its supported range", field.name))
		}
	}
	if e.Strategy != "" && e.Strategy != "weighted" && e.Strategy != "idle_ratio" {
		errs = append(errs, errors.New("cache.l3.eviction.strategy must be weighted or idle_ratio"))
	}
	if e.Enabled {
		if e.WorkBudgetMS > 0 && c.QueryBudgetMS > 0 && int64(e.WorkBudgetMS) > math.MaxInt64/1000000-int64(c.QueryBudgetMS) {
			errs = append(errs, errors.New("cache.l3.eviction work and query budgets exceed supported duration"))
		}
		if !c.Enabled || c.Mode != "enforce" {
			errs = append(errs, errors.New("cache.l3.eviction requires enabled enforce L3"))
		}
		if !e.ExclusiveCollection || strings.TrimSpace(e.Owner) == "" || strings.ContainsAny(e.Owner, "\r\n\x00") {
			errs = append(errs, errors.New("cache.l3.eviction requires an explicit owner and exclusive_collection=true"))
		}
		if !(e.LowWatermark > 0 && e.LowWatermark < e.HighWatermark && e.HighWatermark <= 1 && e.DeleteRatio > 0 && e.DeleteRatio <= 1) {
			errs = append(errs, errors.New("cache.l3.eviction requires 0 < low < high <= 1 and 0 < delete_ratio <= 1"))
		}
		if math.Abs(e.WeightAge+e.WeightFrequency+e.WeightNever-1) > 1e-9 {
			errs = append(errs, errors.New("cache.l3.eviction weights must sum to one"))
		}
		if e.Capacity <= 0 || e.BatchSize <= 0 || e.BatchSize > e.Capacity || e.IntervalMS <= 0 || e.WorkBudgetMS <= 0 || e.WorkBudgetMS > e.IntervalMS || e.NewGraceMS <= 0 || e.HitGraceMS <= 0 || e.AgeScaleMS <= 0 || e.FrequencyHalfLifeMS <= 0 || !(e.FrequencyScale > 0) {
			errs = append(errs, errors.New("cache.l3.eviction requires positive bounded capacity, batch, grace, scales and budgets"))
		}
	}
	m := c.QueryMemo
	if e.PublicationWait && !e.Enabled && !m.Enabled {
		errs = append(errs, errors.New("cache.l3.eviction.publication_wait requires eviction or query_memo"))
	}
	if m.MaxBytes < 0 || m.MaxBytes == math.MaxInt64 {
		errs = append(errs, errors.New("cache.l3.query_memo.max_bytes must be nonnegative and bounded"))
	}
	for _, field := range []struct {
		name  string
		value int
	}{{"capacity", m.Capacity}, {"hit_ttl_ms", m.HitTTLMS}, {"miss_ttl_ms", m.MissTTLMS}} {
		if field.value < 0 || (strings.HasSuffix(field.name, "_ms") && int64(field.value) > math.MaxInt64/1000000) {
			errs = append(errs, fmt.Errorf("cache.l3.query_memo.%s is outside its supported range", field.name))
		}
	}
	if m.Enabled && (!c.Enabled || c.Mode != "enforce" || m.Capacity <= 0 || m.MaxBytes <= 0 || m.HitTTLMS <= 0 || m.MissTTLMS <= 0) {
		errs = append(errs, errors.New("cache.l3.query_memo requires enabled enforce L3 and positive capacity/TTLs"))
	}
	if m.Enabled && (!e.ExclusiveCollection || strings.TrimSpace(e.Owner) == "") {
		errs = append(errs, errors.New("cache.l3.query_memo requires an explicitly exclusively owned collection"))
	}
	return errors.Join(errs...)
}
