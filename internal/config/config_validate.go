// 模块边界声明
// 职责 配置校验编排与通用配置约束。
// 接口文档 docs/interfaces/config.md

package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// Validate 校验配置的完整性。
func (c *Config) Validate() error {
	var errs []error
	routing := c.Routing
	if ratio := routing.ContextHardRatio; ratio != 0 && !(ratio > 0 && ratio <= 1.5) {
		errs = append(errs, errors.New("routing.context_hard_ratio must be zero or in (0,1.5]"))
	}
	kvLimitsEnabled := routing.KVSoftLimit != 0 || routing.KVHardLimit != 0
	if (kvLimitsEnabled || routing.KVCapacityTokens != 0) &&
		!(routing.KVSoftLimit > 0.40 && routing.KVSoftLimit < routing.KVHardLimit && routing.KVHardLimit <= 1) {
		errs = append(errs, errors.New("routing KV pressure requires 0.40 < kv_soft_limit < kv_hard_limit <= 1"))
	}
	if kvLimitsEnabled && routing.KVCapacityTokens <= 0 {
		errs = append(errs, errors.New("routing.kv_capacity_tokens must be positive when kv_soft_limit or kv_hard_limit is enabled"))
	}
	if limit := routing.KVClusterLimit; limit != 0 && !(limit > routing.KVSoftLimit && limit <= routing.KVHardLimit) {
		errs = append(errs, errors.New("routing.kv_cluster_limit must exceed kv_soft_limit and be at most kv_hard_limit"))
	}
	if c.Gateway.Mode != "" && !c.Gateway.Mode.Valid() {
		errs = append(errs, errors.New("gateway.mode must be baseline, router_only or full"))
	}
	if ms := c.Gateway.ModeReloadMS; ms != 0 && (!c.Gateway.Mode.Valid() || ms < 100 || ms > 60000) {
		errs = append(errs, errors.New("gateway.mode_reload_ms requires an explicit mode and a 100–60000 ms interval"))
	}
	if c.Gateway.MaxConcurrency < 0 || c.Gateway.MaxConcurrency > 65536 {
		errs = append(errs, errors.New("gateway.max_concurrency must be in [0,65536]"))
	}
	if c.Routing.MaxConcurrencyPerInstance < 0 {
		errs = append(errs, errors.New("routing.max_concurrency_per_instance must be nonnegative"))
	}
	if c.Retry.FirstChunkTimeoutMS < 0 || c.Retry.FirstChunkTimeoutMS > 60000 {
		errs = append(errs, errors.New("retry.first_chunk_timeout_ms must be in [0,60000]"))
	}
	if c.Upstream.MaxIdleConns < 0 {
		errs = append(errs, errors.New("upstream.max_idle_conns 不能为负数"))
	}
	if c.Upstream.MaxIdleConnsPerHost < 0 {
		errs = append(errs, errors.New("upstream.max_idle_conns_per_host 不能为负数"))
	}
	if c.Upstream.MaxConnsPerHost < 0 {
		errs = append(errs, errors.New("upstream.max_conns_per_host 不能为负数"))
	}
	if c.Upstream.MaxConcurrentDials < 0 {
		errs = append(errs, errors.New("upstream.max_concurrent_dials 不能为负数"))
	}

	if strings.TrimSpace(c.Server.Listen) == "" {
		errs = append(errs, errors.New("server.listen 不能为空"))
	}
	if c.Server.HTTP2MaxConcurrentStreams < 0 {
		errs = append(errs, errors.New("server.http2_max_concurrent_streams 不能为负数"))
	}
	if c.Server.ReadBodyTimeoutMS < 0 || c.Server.ReadBodyTimeoutMS > 3_600_000 {
		errs = append(errs, errors.New("server.read_body_timeout_ms 必须在 0 到 3600000 之间"))
	}
	if c.Server.MaxRequestBodyBytes < 0 {
		errs = append(errs, errors.New("server.max_request_body_bytes 不能为负数（0 = 未配置，由 M11 回落 8 MiB）"))
	}
	if len(c.Models) == 0 {
		errs = append(errs, errors.New("至少需要配置一个模型（models）"))
	}
	if !c.Auth.AllowAnonymous && len(c.Auth.APIKeys) == 0 {
		errs = append(errs, errors.New("auth.api_keys 为空时必须显式设置 auth.allow_anonymous 才能启动"))
	}

	if models, err := NormalizeModels(c.Models); err != nil {
		errs = append(errs, err)
	} else {
		c.Models = models
	}

	switch c.Logging.Level {
	case "", "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("logging.level 取值非法: %q", c.Logging.Level))
	}

	errs = c.validateCache(errs)
	errs = c.validateRouting(routing, errs)
	if err := c.Routing.Cascade.validate(c.Models); err != nil {
		errs = append(errs, err)
	}
	if c.Breaker.FailureThreshold < 0 {
		errs = append(errs, errors.New("breaker.failure_threshold 不能为负数"))
	}
	if c.Breaker.CooldownMS < 0 {
		errs = append(errs, errors.New("breaker.cooldown_ms 不能为负数"))
	}
	if outlier := c.Breaker.Outlier; outlier != (BreakerOutlierConf{}) {
		_, _, cooldown := c.BreakerSettings()
		if outlier.WindowSeconds < 1 || outlier.WindowSeconds > 60 || outlier.MinRequests < 1 ||
			!(outlier.ErrorRate > 0 && outlier.ErrorRate < 1) ||
			!(outlier.SlowRatio > 1 && !math.IsInf(outlier.SlowRatio, 0)) ||
			outlier.MinSlowTTFTMS < 0 || outlier.MinSlowTTFTMS > 60000 ||
			(outlier.SlowConfirmTicks != 0 && (outlier.SlowConfirmTicks < 2 || outlier.SlowConfirmTicks > 5)) ||
			outlier.MaxCooldownMS < int(cooldown.Milliseconds()) || outlier.MaxCooldownMS > 600000 {
			errs = append(errs, errors.New("breaker.outlier requires a 1–60 second window, valid thresholds and bounded maximum cooldown"))
		}
	}
	if c.Collector.HealthIntervalMS < 0 || c.Collector.MetricsIntervalMS < 0 {
		errs = append(errs, errors.New("collector 的采集周期不能为负数"))
	}
	if c.Collector.LongOutputTokens < 0 {
		errs = append(errs, errors.New("collector.long_output_tokens 不能为负数"))
	}
	// 标签过滤口径：格式错误必须在启动阶段拦下，而不是让采集器静默地
	// "什么都没过滤到"。实测教训正是——过滤口径对不上时，表现只是
	// 所有实例信号长期为"未知"，没有任何一处报错。
	for _, spec := range c.Collector.MetricsLabelFilters {
		trimmed := strings.TrimSpace(spec)
		if trimmed == "" {
			errs = append(errs, errors.New(
				"collector.metrics_label_filters 不能包含空条目（条目形如 model_name=mock，或用 * 表示不加过滤）"))
			continue
		}
		if trimmed == "*" {
			continue
		}
		key, value, ok := strings.Cut(trimmed, "=")
		if !ok || strings.TrimSpace(key) == "" || strings.TrimSpace(value) == "" {
			errs = append(errs, fmt.Errorf(
				"collector.metrics_label_filters 条目 %q 格式非法（应为 标签名=值，或用 * 表示不加过滤）", spec))
		}
	}
	if c.Prefix.TTLSeconds < 0 {
		errs = append(errs, errors.New("prefix.ttl_seconds 不能为负数"))
	}
	if c.Prefix.MaxInstancesPerPrefix < 0 {
		errs = append(errs, errors.New("prefix.max_instances_per_prefix 不能为负数"))
	}
	if c.Prefix.MaxEntries < 0 {
		errs = append(errs, errors.New("prefix.max_entries 不能为负数"))
	}
	if c.Prefix.BlockRunes < 0 || c.Prefix.BlockRunes > 32768 || c.Prefix.AdaptiveTTL && c.Prefix.BlockRunes == 0 {
		errs = append(errs, errors.New("prefix.block_runes must be in [0,32768] and positive with adaptive_ttl"))
	}
	if c.Prefix.MaxSharedPublishes < 0 {
		errs = append(errs, errors.New("prefix.max_shared_publishes 不能为负数"))
	}
	if err := c.validateKVEvents(); err != nil {
		errs = append(errs, err)
	}
	if c.Metrics.StatsIntervalMS < 0 {
		errs = append(errs, errors.New("metrics.stats_interval_ms 不能为负数"))
	}
	for _, q := range c.RateLimit.Tenants {
		if q.QPS < 0 || q.Burst < 0 {
			errs = append(errs, errors.New("rate_limit 的租户配额不能为负数"))
			break
		}
	}

	return errors.Join(append(errs, c.Budget.validate(), c.Security.PIIRedaction.validate())...)
}
