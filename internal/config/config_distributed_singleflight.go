// 模块边界声明
// 职责 分布式 Singleflight 的配置与校验。
// 接口文档 docs/interfaces/config.md

package config

import "errors"

type DistributedSingleflightConfig struct {
	Enabled        bool  `yaml:"enabled"`
	LockTTLMS      int64 `yaml:"lock_ttl_ms"`
	WaitTimeoutMS  int64 `yaml:"wait_timeout_ms"`
	UsePubSub      *bool `yaml:"use_pubsub"`
	PollFallbackMS int64 `yaml:"poll_fallback_ms"`
}

func (c *CacheConfig) DistributedSingleflightSettings() DistributedSingleflightConfig {
	d := c.Singleflight.Distributed
	if d.LockTTLMS == 0 {
		d.LockTTLMS = 30000
	}
	if d.WaitTimeoutMS == 0 {
		d.WaitTimeoutMS = 15000
	}
	if d.PollFallbackMS == 0 {
		d.PollFallbackMS = 50
	}
	return d
}

func (c *CacheConfig) validateDistributedSingleflight() error {
	d := c.DistributedSingleflightSettings()
	if !d.Enabled {
		return nil
	}
	if !c.Enabled || c.L2.Driver != "redis" || c.ReadOnly {
		return errors.New("cache.singleflight.distributed requires an enabled writable Redis L2")
	}
	if !validMilliseconds(d.LockTTLMS) || d.LockTTLMS < 3 ||
		!validMilliseconds(d.WaitTimeoutMS) || !validMilliseconds(d.PollFallbackMS) {
		return errors.New("cache.singleflight.distributed requires lock_ttl_ms >= 3 and positive wait and polling times")
	}
	return nil
}
