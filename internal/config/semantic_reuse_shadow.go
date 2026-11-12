package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// SemanticReuseShadowConfig bounds optional reuse review; default mode is shadow.
// It supplies no endpoint, model or credentials unless explicitly configured.
type SemanticReuseShadowConfig struct {
	Enabled          bool   `yaml:"enabled"`
	Mode             string `yaml:"mode"`
	Endpoint         string `yaml:"endpoint"`
	Model            string `yaml:"model"`
	APIKey           string `yaml:"api_key"`
	TimeoutMS        int    `yaml:"timeout_ms"`
	MaxResponseBytes int64  `yaml:"max_response_bytes"`
	MaxCandidates    int    `yaml:"max_candidates"`
	MaxConcurrent    int    `yaml:"max_concurrent"`
	MaxCalls         int64  `yaml:"max_calls"`
}

// EffectiveReuseShadow returns a defaulted copy; it does not mutate the config.
// MaxCalls bounds per-process review reservations; cancellation can consume a
// reservation without an HTTP attempt. It is not a persistent shared budget.
func (c *SemanticCacheConfig) EffectiveReuseShadow() SemanticReuseShadowConfig {
	var s SemanticReuseShadowConfig
	if c != nil {
		s = c.ReuseShadow
	}
	if s.Mode == "" {
		s.Mode = "shadow"
	}
	if s.TimeoutMS == 0 {
		s.TimeoutMS = 1000
	}
	if s.MaxResponseBytes == 0 {
		s.MaxResponseBytes = 64 << 10
	}
	if s.MaxCandidates == 0 {
		s.MaxCandidates = 2
	}
	if s.MaxConcurrent == 0 {
		s.MaxConcurrent = 2
	}
	if s.MaxCalls == 0 {
		s.MaxCalls = 1000
	}
	return s
}

func (c *SemanticCacheConfig) validateReuseShadow() error {
	s := c.ReuseShadow
	var errs []error
	switch s.Mode {
	case "", "shadow", "enforce":
	default:
		errs = append(errs, errors.New("cache.l3.reuse_shadow.mode 只能为空、shadow 或 enforce"))
	}
	if s.Mode == "enforce" {
		if !s.Enabled {
			errs = append(errs, errors.New("cache.l3.reuse_shadow.mode=enforce 时必须启用 cache.l3.reuse_shadow.enabled"))
		}
		if c.Mode != "enforce" {
			errs = append(errs, errors.New("cache.l3.reuse_shadow.mode=enforce 时必须配置 cache.l3.mode=enforce"))
		}
	}
	for _, item := range []struct {
		name  string
		value int64
		max   int64
	}{
		{"timeout_ms", int64(s.TimeoutMS), 60000},
		{"max_response_bytes", s.MaxResponseBytes, 1 << 20},
		{"max_candidates", int64(s.MaxCandidates), 2},
		{"max_concurrent", int64(s.MaxConcurrent), 64},
		{"max_calls", s.MaxCalls, 1000000},
	} {
		if item.value < 0 || item.value > item.max {
			errs = append(errs, fmt.Errorf("cache.l3.reuse_shadow.%s 必须在 [0,%d] 之间（0 使用默认值）", item.name, item.max))
		}
	}
	if !s.Enabled {
		return errors.Join(errs...)
	}
	if !c.Enabled {
		errs = append(errs, errors.New("cache.l3.reuse_shadow.enabled=true 时必须启用 cache.l3.enabled"))
	}
	if !validReuseShadowEndpoint(s.Endpoint) {
		errs = append(errs, errors.New("cache.l3.reuse_shadow.endpoint 必须为无凭据、query、fragment 的完整 HTTP(S) 请求 URL"))
	}
	if strings.TrimSpace(s.Model) == "" {
		errs = append(errs, errors.New("cache.l3.reuse_shadow.model 在启用时不能为空"))
	}
	if strings.ContainsAny(s.APIKey, "\r\n") {
		errs = append(errs, errors.New("cache.l3.reuse_shadow.api_key 不能包含换行"))
	}
	return errors.Join(errs...)
}

func validReuseShadowEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Opaque != "" ||
		u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		strings.Contains(raw, "#") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return false
		}
	}
	return true
}
