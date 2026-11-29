package main

import (
	"context"
	"os"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/api"
	"maas-smart-gateway/internal/config"
)

// watchGatewayMode applies only the validated mode to the assembled server.
// Reinitializing storage or topology requires a new process.
func watchGatewayMode(ctx context.Context, path string, initial config.GatewayConfig, handler *api.Server, logger *accesslog.Logger, forbidBaseline bool) {
	if initial.ModeReloadMS == 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(initial.ModeReloadMS) * time.Millisecond)
	defer ticker.Stop()
	var seen os.FileInfo
	active := initial.Mode
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := os.Stat(path)
			if err != nil || seen != nil && os.SameFile(seen, info) && seen.ModTime().Equal(info.ModTime()) && seen.Size() == info.Size() {
				continue
			}
			seen = info
			next, err := config.Load(path)
			if err != nil || !next.Gateway.Mode.Valid() || forbidBaseline && next.Gateway.Mode == config.GatewayBaseline {
				logger.Warn("gateway_mode_reload_rejected", nil)
				continue
			}
			if mode := next.Gateway.Mode; mode != active {
				handler.SetGatewayMode(mode)
				active = mode
				logger.Info("gateway_mode_reloaded", map[string]any{"mode": mode})
			}
		}
	}
}
