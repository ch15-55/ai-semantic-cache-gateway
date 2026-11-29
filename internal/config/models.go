package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// NormalizeModels validates a complete model topology and returns owned copies.
// It is shared by file loading and authenticated runtime topology updates.
// An empty slice is permitted here; startup's Config.Validate requires a model.
func NormalizeModels(models []ModelConfig) ([]ModelConfig, error) {
	result := make([]ModelConfig, len(models))
	seenModels, seenEndpoints := map[string]bool{}, map[string]bool{}
	var errs []error
	for i, model := range models {
		result[i] = model
		result[i].Endpoints = append([]EndpointConfig(nil), model.Endpoints...)
		where := fmt.Sprintf("models[%d]", i)
		if strings.TrimSpace(model.Name) == "" {
			errs = append(errs, fmt.Errorf("%s.name 不能为空", where))
		}
		if seenModels[model.Name] {
			errs = append(errs, fmt.Errorf("%s.name 重复", where))
		}
		seenModels[model.Name] = true
		if model.BackendModel == "" {
			result[i].BackendModel = model.Name
		}
		if strings.TrimSpace(model.CacheRevision) == "" {
			result[i].CacheRevision = result[i].BackendModel
		}
		if model.MaxContext < 0 {
			errs = append(errs, fmt.Errorf("%s.max_context 不能为负数", where))
		}
		if len(model.Endpoints) == 0 {
			errs = append(errs, fmt.Errorf("%s 未配置任何后端实例（endpoints）", where))
		}
		for j, endpoint := range model.Endpoints {
			location := fmt.Sprintf("%s.endpoints[%d]", where, j)
			if !endpoint.Role.valid() {
				errs = append(errs, fmt.Errorf("%s.role must be empty, prefill, decode or both", location))
			}
			if strings.TrimSpace(endpoint.ID) == "" {
				errs = append(errs, fmt.Errorf("%s.id 不能为空", location))
			}
			if seenEndpoints[endpoint.ID] {
				errs = append(errs, fmt.Errorf("%s.id 全局重复", location))
			}
			seenEndpoints[endpoint.ID] = true
			if err := validateEndpointURL(endpoint.URL); err != nil {
				// Do not echo credentials or query strings from a rejected URL.
				errs = append(errs, fmt.Errorf("%s.url: %w", location, err))
			}
			if endpoint.KVEventsURL != "" {
				if err := validateEndpointURL(endpoint.KVEventsURL); err != nil {
					errs = append(errs, fmt.Errorf("%s.kv_events_url: %w", location, err))
				}
			}
			if strings.ContainsAny(endpoint.APIKey, "\r\n") {
				errs = append(errs, fmt.Errorf("%s.api_key contains an invalid line break", location))
			}
			if endpoint.MaxContext < 0 {
				errs = append(errs, fmt.Errorf("%s.max_context 不能为负数", location))
			}
			switch endpoint.MetricsAdapter {
			case "", "auto", "vllm", "llamacpp", "nvml-sidecar":
			default:
				errs = append(errs, fmt.Errorf("%s.metrics_adapter 取值非法", location))
			}
			if result[i].Endpoints[j].Weight <= 0 {
				result[i].Endpoints[j].Weight = 1
			}
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return result, nil
}

func validateEndpointURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Opaque != "" {
		return errors.New("必须是带主机的 http/https base URL")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") {
		return errors.New("base URL 不能包含用户凭据、查询参数或片段")
	}
	if strings.HasSuffix(u.Host, ":") {
		return errors.New("端口不能为空")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errors.New("端口必须在 1–65535 之间")
		}
	}
	return nil
}
