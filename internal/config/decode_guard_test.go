package config

import (
	"gopkg.in/yaml.v3"
	"math"
	"testing"
)

func TestDecodeGuardFrozenDefaultsAndYAML(t *testing.T) {
	var c Config
	if err := yaml.Unmarshal([]byte("routing:\n  decode_guard:\n    enabled: true\n    tradeoff_ms_per_d_ms: 22.2\n"), &c); err != nil {
		t.Fatal(err)
	}
	d := c.EffectiveDecodeGuard()
	if !d.Enabled || d.FitWindowMS != 10000 || d.CalibrationEndMS != 20000 || d.MinimumFitSamples != 8 || d.MinimumCalibrationSamples != 8 || d.InitializationRequests != 4 || d.TradeoffMSPerDMS != 22.2 || d.OccupancyBandWidth != 4 {
		t.Fatal(d)
	}
	if err := c.validateDecodeGuard(); err != nil {
		t.Fatal(err)
	}
	d.PromptBounds[0] = 999
	if c.EffectiveDecodeGuard().PromptBounds[0] != 128 {
		t.Fatal("mutable defaults")
	}
}
func TestDecodeGuardRejectsUnusableConfiguration(t *testing.T) {
	for _, edit := range []func(*RoutingDecodeGuardConf){func(d *RoutingDecodeGuardConf) { d.ErrorQuantile = math.NaN() }, func(d *RoutingDecodeGuardConf) { d.TradeoffMSPerDMS = -1 }, func(d *RoutingDecodeGuardConf) { d.CalibrationEndMS = 1 }, func(d *RoutingDecodeGuardConf) { d.PromptBounds = []int{8, 4} }, func(d *RoutingDecodeGuardConf) { d.InitializationRequests = -1 }} {
		c := Config{}
		edit(&c.Routing.DecodeGuard)
		if c.validateDecodeGuard() == nil {
			t.Fatal(c.Routing.DecodeGuard)
		}
	}
}
