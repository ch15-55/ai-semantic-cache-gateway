// 模块边界声明
// 职责 配置生效值与运行时选项投影。
// 接口文档 docs/interfaces/config.md

package config

import (
	"time"
)

// RetrySettings 返回重试配置的最终取值。
func (c *Config) RetrySettings() (enabled bool, ratio, burst float64) {
	enabled = true
	if c.Retry.Enabled != nil {
		enabled = *c.Retry.Enabled
	}
	ratio = c.Retry.BudgetRatio
	if ratio <= 0 {
		ratio = 0.05
	}
	burst = c.Retry.BudgetBurst
	if burst <= 0 {
		burst = 5
	}
	return enabled, ratio, burst
}

// DefaultUpstreamResponseHeaderTimeout 是等待响应头的默认上限。
//
// 取 60 秒：真实推理引擎在排队很深时，首 Token 延迟达到几十秒是可能的
// （赛题的 32K 上下文场景尤其如此），因此不能取太短；
// 但它必须存在——"无上限"会让一个坏连接永久吃掉一个请求槽位。
const DefaultUpstreamResponseHeaderTimeout = 60 * time.Second

// EffectiveQueueMaxRedispatchAttempts 返回 `routing.queue.max_redispatch_attempts`
// 的**生效值**（0 与未配置同义）。
//
// 推导规则（与 M7 `normalizeQueueConfig` 的推导**必须逐字一致**）：
//
//	未配置（<= 0） ⇒ max(ceil(生效 max_wait_ms / 生效 retry_interval_ms) + 1, 下限 3)
//	已配置        ⇒ 该值本身（>= 1）
//
// 为什么未配置时不是常数 3：复检额度是**按次计费**的，而触发复检的兜底节拍
// 每 `retry_interval_ms` 一次。额度取常数 3 时，一次入队的有效等待上限是
// "3 × 50ms ≈ 150ms"，与 `max_wait_ms` 声明的窗口（例如 4000ms）相差 20 倍
// 以上——请求会在声明窗口远未到点时被 503（实测：`max_wait_ms=4000` 下
// 6/6 在 51–102ms 被拒；ON 配置 `max_wait_ms=2000` 下 174 个样本的
// `queue_redispatch_attempts=3`，最短等待 75ms）。额度必须随窗口缩放，
// "等待上限"才是 `max_wait_ms` 说的那个数。
//
// 已配置时**不做**派生：显式写下的值就是生效值，这既是回退口（写 3 即恢复
// 旧行为），也让"复检次数上界"仍然是一个可以被压低的、有意的资源约束。
func (c *Config) EffectiveQueueMaxRedispatchAttempts() int {
	if c == nil {
		return DefaultQueueMaxRedispatchAttemptsForConfig
	}
	q := c.Routing.Queue
	if q.MaxRedispatchAttempts > 0 {
		return q.MaxRedispatchAttempts
	}
	maxWait := q.MaxWaitMS
	if maxWait <= 0 {
		maxWait = DefaultQueueMaxWaitMSForConfig
	}
	retry := q.RetryIntervalMS
	if retry <= 0 {
		retry = DefaultQueueRetryIntervalMSForConfig
	}
	n := (maxWait+retry-1)/retry + 1
	if n < DefaultQueueMaxRedispatchAttemptsForConfig {
		n = DefaultQueueMaxRedispatchAttemptsForConfig
	}
	return n
}

// RoutingStrategy 返回生效的调度策略名。
//
// 缺省（配置里没写）等价于 RoutingStrategyWeightedCost，
// 因此不配置这一项的运行行为与引入它之前完全一致。
func (c *Config) RoutingStrategy() string {
	if c == nil || c.Routing.Strategy == "" {
		return RoutingStrategyWeightedCost
	}
	return c.Routing.Strategy
}

// MetricsInterval 返回状态同步周期。
func (c *Config) MetricsInterval() time.Duration {
	d := time.Duration(c.Metrics.StatsIntervalMS) * time.Millisecond
	if d <= 0 {
		return 5 * time.Second
	}
	return d
}

// RateLimitSettings 返回限流参数。
func (c *Config) RateLimitSettings() (enabled bool, ttl time.Duration, overrides map[string]TenantQuotaConf) {
	enabled = c.RateLimit.Enabled
	ttl = time.Duration(c.RateLimit.IdleTTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return enabled, ttl, c.RateLimit.Tenants
}

// PrefixEnabled reports whether prefix affinity is enabled. An omitted switch enables it.
func (c *Config) PrefixEnabled() bool {
	return c.Prefix.Enabled == nil || *c.Prefix.Enabled
}

// PrefixOptions 返回前缀亲和目录参数，缺省项使用经过斟酌的默认值。
func (c *Config) PrefixOptions() (enabled bool, ttl time.Duration, maxInstances int) {
	enabled = c.PrefixEnabled()
	ttl = time.Duration(c.Prefix.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	maxInstances = c.Prefix.MaxInstancesPerPrefix
	if maxInstances <= 0 {
		maxInstances = 2
	}
	return
}

// BreakerSettings 返回熔断器配置，缺省项使用保守默认值。
func (c *Config) BreakerSettings() (failure, success int, cooldown time.Duration) {
	failure, success = c.Breaker.FailureThreshold, c.Breaker.SuccessThreshold
	if failure <= 0 {
		failure = 3
	}
	if success <= 0 {
		success = 2
		if c.Breaker.Outlier.WindowSeconds > 0 {
			success = 3
		}
	}
	cooldown = time.Duration(c.Breaker.CooldownMS) * time.Millisecond
	if cooldown <= 0 {
		cooldown = 10 * time.Second
	}
	return
}

// OutlierSlowSettings returns the absolute TTFT floor and required collection votes.
func (c *Config) OutlierSlowSettings() (floorMS, confirmTicks int) {
	floorMS, confirmTicks = c.Breaker.Outlier.MinSlowTTFTMS, c.Breaker.Outlier.SlowConfirmTicks
	if floorMS == 0 {
		floorMS = 800
	}
	if confirmTicks == 0 {
		confirmTicks = 2
	}
	return
}

// CollectorIntervals 返回采集周期，缺省项使用默认值。
func (c *Config) CollectorIntervals() (health, metrics time.Duration) {
	health = time.Duration(c.Collector.HealthIntervalMS) * time.Millisecond
	if health <= 0 {
		health = 3 * time.Second
	}
	metrics = time.Duration(c.Collector.MetricsIntervalMS) * time.Millisecond
	if metrics <= 0 {
		metrics = 5 * time.Second
	}
	return
}
