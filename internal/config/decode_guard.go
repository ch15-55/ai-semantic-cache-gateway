// --- 模块边界声明 ---
// 模块: M0 配置契约 (internal/config/)
// 职责: 独立 S1-DG22 实验的显式配置及校验。
// 接口文档: docs/interfaces/config.md
// ---
package config

import (
	"fmt"
	"math"
)

type RoutingDecodeGuardConf struct {
	Enabled                   bool    `yaml:"enabled"`
	FitWindowMS               int     `yaml:"fit_window_ms"`
	CalibrationEndMS          int     `yaml:"calibration_end_ms"`
	OccupancyBandWidth        int     `yaml:"occupancy_band_width"`
	MinimumFitSamples         int     `yaml:"minimum_fit_samples"`
	MinimumCalibrationSamples int     `yaml:"minimum_calibration_samples"`
	MaximumSampleAgeMS        int     `yaml:"maximum_sample_age_ms"`
	PromptBounds              []int   `yaml:"prompt_bounds"`
	OutputBounds              []int   `yaml:"output_bounds"`
	ErrorQuantile             float64 `yaml:"error_quantile"`
	TradeoffMSPerDMS          float64 `yaml:"tradeoff_ms_per_d_ms"`
	InitializationRequests    int     `yaml:"initialization_requests"`
}

func (c *Config) EffectiveDecodeGuard() RoutingDecodeGuardConf {
	d := c.Routing.DecodeGuard
	if d.FitWindowMS == 0 {
		d.FitWindowMS = 10000
	}
	if d.CalibrationEndMS == 0 {
		d.CalibrationEndMS = 20000
	}
	if d.OccupancyBandWidth == 0 {
		d.OccupancyBandWidth = 4
	}
	if d.MinimumFitSamples == 0 {
		d.MinimumFitSamples = 8
	}
	if d.MinimumCalibrationSamples == 0 {
		d.MinimumCalibrationSamples = 8
	}
	if d.MaximumSampleAgeMS == 0 {
		d.MaximumSampleAgeMS = 60000
	}
	if len(d.PromptBounds) == 0 {
		d.PromptBounds = []int{128, 512, 2048, 8192}
	}
	if len(d.OutputBounds) == 0 {
		d.OutputBounds = []int{128, 256, 1024}
	}
	if d.ErrorQuantile == 0 {
		d.ErrorQuantile = .95
	}
	if d.TradeoffMSPerDMS == 0 {
		d.TradeoffMSPerDMS = 22.2
	}
	if d.InitializationRequests == 0 {
		d.InitializationRequests = 4
	}
	d.PromptBounds = append([]int(nil), d.PromptBounds...)
	d.OutputBounds = append([]int(nil), d.OutputBounds...)
	return d
}
func (c *Config) validateDecodeGuard() error {
	d := c.EffectiveDecodeGuard()
	if d.Enabled && c.RoutingStrategy() != RoutingStrategyWeightedCost {
		return fmt.Errorf("routing.decode_guard requires weighted_cost")
	}
	if d.FitWindowMS < 1 || d.CalibrationEndMS <= d.FitWindowMS || d.OccupancyBandWidth < 1 || d.MinimumFitSamples < 2 || d.MinimumCalibrationSamples < 2 || d.MaximumSampleAgeMS < d.CalibrationEndMS || d.InitializationRequests < 0 {
		return fmt.Errorf("routing.decode_guard invalid time, sample, occupancy or initialization configuration")
	}
	if math.IsNaN(d.ErrorQuantile) || math.IsInf(d.ErrorQuantile, 0) || d.ErrorQuantile <= 0 || d.ErrorQuantile >= 1 || math.IsNaN(d.TradeoffMSPerDMS) || math.IsInf(d.TradeoffMSPerDMS, 0) || d.TradeoffMSPerDMS <= 0 {
		return fmt.Errorf("routing.decode_guard invalid quantile or tradeoff")
	}
	for _, a := range [][]int{d.PromptBounds, d.OutputBounds} {
		last := 0
		for _, v := range a {
			if v <= last {
				return fmt.Errorf("routing.decode_guard bounds must strictly increase")
			}
			last = v
		}
	}
	return nil
}
