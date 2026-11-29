package config

import (
	"fmt"
	"math"
)

// SoftPDConf controls the optional weighted-cost isolation term.
type SoftPDConf struct {
	Enabled              bool    `yaml:"enabled"`
	LongPromptTokens     int     `yaml:"long_prompt_tokens"`
	PrefillHeavyTokens   int64   `yaml:"prefill_heavy_tokens"`
	DecodeHeavyActive    int64   `yaml:"decode_heavy_active"`
	IsolatePenalty       float64 `yaml:"isolate_penalty"`
	PrefixHitExemptRatio float64 `yaml:"prefix_hit_exempt_ratio"`
}

func DefaultSoftPD() SoftPDConf {
	return SoftPDConf{
		LongPromptTokens: 4096, PrefillHeavyTokens: 4096, DecodeHeavyActive: 2,
		IsolatePenalty: 1, PrefixHitExemptRatio: 0.75,
	}
}

func (c SoftPDConf) Validate(strategy string) error {
	if c == (SoftPDConf{}) {
		return nil // The zero value leaves programmatic configurations off.
	}
	if c.Enabled && strategy != RoutingStrategyWeightedCost {
		return fmt.Errorf("routing.soft_pd requires weighted_cost")
	}
	if c.LongPromptTokens <= 0 || c.PrefillHeavyTokens <= 0 || c.DecodeHeavyActive <= 0 {
		return fmt.Errorf("routing.soft_pd long_prompt_tokens, prefill_heavy_tokens and decode_heavy_active must be positive")
	}
	if !(c.IsolatePenalty > 0) || math.IsInf(c.IsolatePenalty, 0) {
		return fmt.Errorf("routing.soft_pd.isolate_penalty must be finite and positive")
	}
	if !(c.PrefixHitExemptRatio > 0 && c.PrefixHitExemptRatio <= 1) {
		return fmt.Errorf("routing.soft_pd.prefix_hit_exempt_ratio must be in (0,1]")
	}
	return nil
}
