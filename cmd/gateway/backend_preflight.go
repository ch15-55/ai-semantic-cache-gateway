package main

import (
	"context"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/collector"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func newBackendCollector(cfg *config.Config, reg *registry.Registry, breakers registry.BreakerConfig, logger *accesslog.Logger) *collector.Collector {
	options := collector.DefaultConfig()
	options.HealthInterval, options.MetricsInterval = cfg.CollectorIntervals()
	options.MetricsLabelFilters = cfg.Collector.MetricsLabelFilters
	col := collector.New(options, reg, breakers, logger)
	for _, model := range cfg.Models {
		for _, endpoint := range model.Endpoints {
			col.SetModelName(endpoint.ID, model.BackendModel)
			adapter := endpoint.MetricsAdapter
			if adapter == "" {
				adapter = collector.AdapterAuto
			}
			col.SetMetricsSource(endpoint.ID, adapter, endpoint.MetricsSidecarURL)
		}
	}
	return col
}

func runBackendPreflight(ctx context.Context, cfg *config.Config, col *collector.Collector, logger *accesslog.Logger) error {
	if !cfg.Collector.RequireBackendPreflight && !cfg.Collector.RequirePrefixCacheMetrics {
		return nil
	}
	if col == nil {
		reg := registry.New(cfg, registry.Options{})
		col = newBackendCollector(cfg, reg, gatewayBreakerConfig(cfg), logger)
	}
	return col.PreflightInstances(ctx, cfg.Collector.RequirePrefixCacheMetrics)
}
