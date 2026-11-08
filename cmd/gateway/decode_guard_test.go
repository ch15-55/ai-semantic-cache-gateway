package main

import (
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
	"testing"
)

func TestDecodeGuardMapping(t *testing.T) {
	c := config.Config{}
	c.Routing.DecodeGuard.Enabled = true
	d := c.EffectiveDecodeGuard()
	sc := routing.DefaultConfig()
	applyDecodeGuardConfig(&sc, d)
	g := sc.DecodeGuard
	if !g.Enabled || g.FitWindowMS != 10000 || g.CalibrationEndMS != 20000 || g.TradeoffMSPerDMS != 22.2 || g.InitializationRequests != 4 || g.OccupancyBandWidth != 4 || g.MinimumFitSamples != 8 || g.MinimumCalibrationSamples != 8 || g.MaximumSampleAgeMS != 60000 || g.ErrorQuantile != .95 {
		t.Fatal(g)
	}
	d.PromptBounds[0] = 999
	if g.PromptBounds[0] != 128 {
		t.Fatal("mapping shares caller array")
	}
}
