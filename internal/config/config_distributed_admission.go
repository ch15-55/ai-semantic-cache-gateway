// 模块边界声明
// 职责 分布式准入配置、默认值与 Redis 连接复用。
// 接口文档 docs/interfaces/config.md

package config

import (
	"errors"
	"math"
	"strings"
	"time"
)

type DistributedAdmissionConfig struct {
	Enabled             bool   `yaml:"enabled"`
	RedisAddr           string `yaml:"redis_addr"`
	RedisPassword       string `yaml:"redis_password"`
	RedisDB             *int   `yaml:"redis_db"`
	KeyPrefix           string `yaml:"key_prefix"`
	GatewayID           string `yaml:"gateway_id"`
	LeaseTTLMS          int64  `yaml:"lease_ttl_ms"`
	HeartbeatIntervalMS int64  `yaml:"heartbeat_interval_ms"`
	TimeoutMS           int64  `yaml:"timeout_ms"`
	FailOpen            *bool  `yaml:"fail_open"`
}

func (c *Config) DistributedAdmissionSettings() DistributedAdmissionConfig {
	d := c.Routing.DistributedAdmission
	if d.RedisAddr == "" && c.Cache.L2.Driver == "redis" {
		d.RedisAddr = c.Cache.L2.RedisAddr
		if d.RedisPassword == "" {
			d.RedisPassword = c.Cache.L2.RedisPassword
		}
		if d.RedisDB == nil {
			db := c.Cache.L2.RedisDB
			d.RedisDB = &db
		}
	}
	if d.KeyPrefix == "" {
		d.KeyPrefix = "rc:da:"
	}
	if d.LeaseTTLMS == 0 {
		d.LeaseTTLMS = 30000
	}
	if d.HeartbeatIntervalMS == 0 {
		d.HeartbeatIntervalMS = 10000
	}
	if d.TimeoutMS == 0 {
		d.TimeoutMS = 50
	}
	return d
}

func (c *Config) validateDistributedAdmission() error {
	d := c.DistributedAdmissionSettings()
	if !d.Enabled {
		return nil
	}
	if c.Gateway.Mode == GatewayBaseline {
		return errors.New("routing.distributed_admission requires dynamic routing")
	}
	if strings.TrimSpace(d.RedisAddr) == "" || (d.RedisDB != nil && *d.RedisDB < 0) {
		return errors.New("routing.distributed_admission requires a Redis address and nonnegative database")
	}
	if !validMilliseconds(d.LeaseTTLMS) || !validMilliseconds(d.TimeoutMS) ||
		!validMilliseconds(d.HeartbeatIntervalMS) || d.HeartbeatIntervalMS > (d.LeaseTTLMS-1)/2 {
		return errors.New("routing.distributed_admission requires positive durations and heartbeat_interval_ms less than half lease_ttl_ms")
	}
	return nil
}

func validMilliseconds(ms int64) bool {
	return ms > 0 && ms <= math.MaxInt64/int64(time.Millisecond)
}
