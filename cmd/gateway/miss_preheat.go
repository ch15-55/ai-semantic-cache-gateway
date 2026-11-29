package main

import (
	"fmt"
	"os"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

// preheatMissCorpus indexes an independent corpus through the semantic profile path.
// It does not write exact L1/L2 entries, so identical test prompts are not planted as exact hits.
func preheatMissCorpus(cfg *config.Config, orch *cache.Orchestrator, logger *accesslog.Logger) error {
	mc := cfg.Cache.MissConversion
	if mc == nil || !mc.Enabled {
		return nil
	}
	path, err := resolveAbsolutePath(mc.Corpus, "MAAS_GATEWAY_PROJECT_ROOT", mc.Corpus)
	if err != nil {
		return fmt.Errorf("读取高频未命中语料失败: %w", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("读取高频未命中语料失败: %w", err)
	}
	policy := cache.DefaultPolicy()
	if cfg.Cache.Policy != nil {
		policy.AllowNonZeroTemperature = cfg.Cache.Policy.AllowNonZeroTemperature
		policy.TemperatureThreshold = cfg.Cache.Policy.TemperatureThreshold
		policy.DenyTools = cfg.Cache.Policy.DenyTools
		policy.ReadOnlyTools = cfg.Cache.Policy.ReadOnlyTools
		policy.AutoDetectReadonlyAnnotations = cfg.Cache.Policy.AutoDetectReadonlyAnnotations
		policy.DenyStream = cfg.Cache.Policy.DenyStream
		policy.SensitiveBypassOnly = cfg.Cache.Policy.SensitiveBypassOnly
		policy.MaxCacheableTokens = cfg.Cache.Policy.MaxCacheableTokens
	}
	tailOnly := true
	if mc.TailOnly != nil {
		tailOnly = *mc.TailOnly
	}
	plan, err := cache.ConvertMissCorpus(raw, cache.MissConversionOptions{
		MinRepeats: mc.MinRepeats,
		MaxPreheat: mc.MaxPreheat,
		TailOnly:   tailOnly,
		Policy:     policy,
	})
	if err != nil {
		return err
	}
	for _, item := range plan.Preheat {
		orch.StoreSemantic(cache.SemanticInput{
			TenantID:           item.TenantID,
			Model:              item.Model,
			ModelRevision:      item.ModelRevision,
			NormalizedMessages: item.NormalizedMessages,
			Parameters:         item.Parameters,
			Extra:              item.Extra,
		}, item.Answer, "application/json")
	}
	if logger != nil {
		logger.Info("miss_conversion", map[string]any{
			"seen": plan.Stats.Seen, "preheated": plan.Stats.Preheated,
			"skipped_rare": plan.Stats.SkippedRare, "skipped_new": plan.Stats.SkippedNew,
			"skipped_not_indexed": plan.Stats.SkippedUnindexed, "skipped_busy": plan.Stats.SkippedBusy,
			"skipped_fence": plan.Stats.SkippedFence, "skipped_not_tail": plan.Stats.SkippedTail,
			"exact_l1_writes": 0,
		})
	}
	return nil
}
