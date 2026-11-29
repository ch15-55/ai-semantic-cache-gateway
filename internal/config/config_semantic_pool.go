// 模块边界声明
// 职责 校验 L3 依赖的多端点配置。
// 接口文档 docs/interfaces/config.md

package config

import (
	"fmt"
	"net/url"
	"strings"
)

func validateSemanticEndpoints(name, endpoint, model string, endpoints []string, strategy string) error {
	if strategy != "" && strategy != "least_inflight" && strategy != "round_robin" {
		return fmt.Errorf("%s.strategy must be least_inflight or round_robin", name)
	}
	if strings.TrimSpace(model) == "" {
		return fmt.Errorf("%s.model is required", name)
	}
	if len(endpoints) == 0 {
		if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
			return fmt.Errorf("%s.endpoint must be an HTTP or HTTPS address", name)
		}
		return nil
	}
	seen := make(map[string]bool, len(endpoints))
	for i, raw := range endpoints {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || seen[raw] {
			return fmt.Errorf("%s.endpoints[%d] must be a distinct HTTP or HTTPS address without user info or fragment", name, i)
		}
		seen[raw] = true
	}
	return nil
}
