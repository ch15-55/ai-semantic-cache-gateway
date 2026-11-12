package main

import (
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

// semanticReuseShadowOptions only maps M0's effective values into M8 options.
func semanticReuseShadowOptions(l3 *config.SemanticCacheConfig) cache.SemanticReuseShadowOptions {
	shadow := l3.EffectiveReuseShadow()
	return cache.SemanticReuseShadowOptions{
		Enabled:          shadow.Enabled,
		Mode:             shadow.Mode,
		Endpoint:         shadow.Endpoint,
		Model:            shadow.Model,
		APIKey:           shadow.APIKey,
		Timeout:          time.Duration(shadow.TimeoutMS) * time.Millisecond,
		MaxResponseBytes: shadow.MaxResponseBytes,
		MaxCandidates:    shadow.MaxCandidates,
		MaxConcurrent:    shadow.MaxConcurrent,
		MaxCalls:         shadow.MaxCalls,
	}
}
