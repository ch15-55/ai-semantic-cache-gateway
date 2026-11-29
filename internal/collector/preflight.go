package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/registry"
)

// PreflightInstances verifies the registered endpoints before accepting traffic.
func (c *Collector) PreflightInstances(ctx context.Context, requirePrefixMetrics bool) error {
	if c.reg == nil {
		return fmt.Errorf("backend preflight needs an instance registry")
	}
	instances := c.reg.AllInstances()
	if len(instances) == 0 {
		return fmt.Errorf("backend preflight: no registered endpoints")
	}
	sort.Slice(instances, func(i, j int) bool { return instances[i].ID < instances[j].ID })
	for _, inst := range instances {
		if err := c.preflightInstance(ctx, inst, requirePrefixMetrics); err != nil {
			return fmt.Errorf("backend preflight %s (model %q): %w", inst.ID, inst.BackendModel, err)
		}
	}
	return nil
}

func (c *Collector) preflightInstance(ctx context.Context, inst registry.InstanceView, requirePrefixMetrics bool) error {
	if _, err := c.preflightGET(ctx, inst, c.cfg.HealthPath, c.cfg.HealthTimeout, 0); err != nil {
		return err
	}
	body, err := c.preflightGET(ctx, inst, "/v1/models", c.cfg.HealthTimeout, c.cfg.MaxMetricsBytes)
	if err != nil {
		return err
	}
	if err := checkBackendModel(body, inst); err != nil {
		return err
	}

	body, err = c.preflightGET(ctx, inst, c.cfg.MetricsPath, c.cfg.MetricsTimeout, c.cfg.MaxMetricsBytes)
	if err != nil {
		return err
	}
	name := c.metricsAdapterName(inst.ID, body)
	var metrics registry.BackendMetrics
	if name != "" {
		scrapeCtx, cancel := context.WithTimeout(ctx, c.cfg.MetricsTimeout)
		metrics, err = c.buildAdapter(name, inst).Scrape(scrapeCtx, inst, body)
		cancel()
	}
	if err != nil || !metrics.Running.Valid ||
		(!validPreflightUsage(metrics.GPUUsage) && !validPreflightUsage(metrics.KVCacheUsage)) {
		labels := registry.PrometheusLabelValues(body, "model_name")
		sort.Strings(labels)
		message := fmt.Sprintf("%s adapter %q needs valid Running and GPUUsage or KVCacheUsage; observed model_name labels %q; check backend_model and collector.metrics_label_filters",
			c.cfg.MetricsPath, name, labels)
		if err != nil {
			return fmt.Errorf("%s: %w", message, err)
		}
		return fmt.Errorf("%s", message)
	}
	if !c.hasPreflightPrefixMetric(inst, name, body, metrics) {
		message := fmt.Sprintf("%s has no usable prefix cache counter for %s. Check --enable-prefix-caching and /metrics labels", c.cfg.MetricsPath, inst.ID)
		if requirePrefixMetrics {
			return fmt.Errorf("%s", message)
		}
		if c.log != nil {
			c.log.Warn("backend_preflight_prefix_metrics", map[string]any{"instance": inst.ID, "reason": message})
		} else {
			log.Print("WARN ", message)
		}
	}
	if target := c.reg.Get(inst.ID); target != nil {
		target.UpdateMetrics(metrics)
	}
	return nil
}

func checkBackendModel(body string, inst registry.InstanceView) error {
	var response struct {
		Data []struct {
			ID          string `json:"id"`
			MaxModelLen *int   `json:"max_model_len"`
			MaxContext  *int   `json:"max_context"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &response); err != nil {
		return fmt.Errorf("decode /v1/models: %w", err)
	}
	var ids []string
	matched := false
	for _, model := range response.Data {
		ids = append(ids, model.ID)
		if model.ID != inst.BackendModel {
			continue
		}
		matched = true
		for _, field := range []struct {
			name  string
			value *int
		}{
			{"max_model_len", model.MaxModelLen},
			{"max_context", model.MaxContext},
		} {
			if inst.MaxCtx > 0 && field.value != nil && *field.value != inst.MaxCtx {
				return fmt.Errorf("/v1/models %s=%d, configured max_context=%d", field.name, *field.value, inst.MaxCtx)
			}
		}
	}
	if !matched {
		return fmt.Errorf("/v1/models missing backend_model %q; exposed model IDs: %q", inst.BackendModel, ids)
	}
	return nil
}

func validPreflightUsage(value registry.Optional[float64]) bool {
	return value.Valid && value.Value >= 0 && !math.IsInf(value.Value, 0)
}

func (c *Collector) hasPreflightPrefixMetric(inst registry.InstanceView, name, body string, metrics registry.BackendMetrics) bool {
	if name == AdapterLlamaCpp {
		return metrics.PrefixCachedTokens.Valid
	}
	if metrics.PrefixCacheQueries.Valid {
		return true
	}
	adapter := VLLMAdapter{ModelName: c.modelNameFor, LabelFilters: c.metricsLabelFilters}
	for _, pair := range vllmPrefixMetricPairs {
		if value, ok := registry.ParsePrometheusMetric(body, pair.queries, adapter.labelFilters(inst)); ok && countMetric(value).Valid {
			return true
		}
	}
	return false
}

func (c *Collector) preflightGET(ctx context.Context, inst registry.InstanceView, path string, timeout time.Duration, maxBytes int64) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(inst.URL, "/")+path, nil)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	backend.SetBearerToken(req, inst.APIKey())
	resp, err := c.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("%s returned HTTP %d", path, resp.StatusCode)
	}
	if maxBytes == 0 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return "", nil
	}
	readLimit := maxBytes
	if maxBytes < math.MaxInt64 {
		readLimit++
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, readLimit))
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	if int64(len(body)) > maxBytes {
		return "", fmt.Errorf("%s response exceeds %d bytes", path, maxBytes)
	}
	return string(body), nil
}
