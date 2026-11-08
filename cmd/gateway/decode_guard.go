// --- 模块边界声明 ---
// 模块: M12 进程装配 (cmd/gateway/)
// 职责: 原样装配 M0 已解析的 S1-DG22 参数。
// 接口文档: docs/interfaces/gateway.md
// ---
package main

import (
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

func applyDecodeGuardConfig(sc *routing.Config, c config.RoutingDecodeGuardConf) {
	sc.DecodeGuard = routing.DecodeGuardConfig{Enabled: c.Enabled, FitWindowMS: c.FitWindowMS, CalibrationEndMS: c.CalibrationEndMS, OccupancyBandWidth: c.OccupancyBandWidth, MinimumFitSamples: c.MinimumFitSamples, MinimumCalibrationSamples: c.MinimumCalibrationSamples, MaximumSampleAgeMS: c.MaximumSampleAgeMS, PromptBounds: append([]int(nil), c.PromptBounds...), OutputBounds: append([]int(nil), c.OutputBounds...), ErrorQuantile: c.ErrorQuantile, TradeoffMSPerDMS: c.TradeoffMSPerDMS, InitializationRequests: c.InitializationRequests}
}
