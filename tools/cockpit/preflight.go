package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/redis/go-redis/v9"
)

const context32K = 32768

func authorized(req *http.Request, key string) {
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
}

func fetch(ctx context.Context, client *http.Client, method, target, key string) ([]byte, int, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return nil, 0, err
	}
	authorized(req, key)
	req.Header.Set("Accept", "text/plain;version=0.0.4, application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	const limit = 12 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if len(b) > limit {
		return nil, resp.StatusCode, fmt.Errorf("response exceeded limit")
	}
	return b, resp.StatusCode, err
}

func jsonString(b []byte, field string) string {
	var values map[string]json.RawMessage
	if json.Unmarshal(b, &values) != nil {
		return ""
	}
	var out string
	_ = json.Unmarshal(values[field], &out)
	return out
}

func jsonTrue(b []byte, field string) bool {
	var values map[string]json.RawMessage
	if json.Unmarshal(b, &values) != nil {
		return false
	}
	var out bool
	_ = json.Unmarshal(values[field], &out)
	return out
}

type scrape map[string]*dto.MetricFamily

func parseScrape(b []byte) (scrape, error) {
	parser := expfmt.NewTextParser(model.LegacyValidation)
	return parser.TextToMetricFamilies(bytes.NewReader(b))
}

func metricLabel(m *dto.Metric, label string) string {
	for _, p := range m.GetLabel() {
		if p.GetName() == label {
			return p.GetValue()
		}
	}
	return ""
}

func forModel(m *dto.Metric, name string) bool {
	for _, label := range []string{"model", "model_name"} {
		if value := metricLabel(m, label); value != "" && value != name {
			return false
		}
	}
	return true
}

func metricValue(m *dto.Metric) float64 {
	switch {
	case m.Gauge != nil:
		return m.Gauge.GetValue()
	case m.Counter != nil:
		return m.Counter.GetValue()
	case m.Untyped != nil:
		return m.Untyped.GetValue()
	default:
		return math.NaN()
	}
}

type probeRow struct {
	ID      string  `json:"id"`
	Label   string  `json:"label"`
	Status  string  `json:"status"`
	Elapsed float64 `json:"elapsed_ms"`
	HTTP    int     `json:"http_status,omitempty"`
	Detail  string  `json:"detail"`
}

func elapsed(start time.Time) float64 { return float64(time.Since(start).Microseconds()) / 1000 }

func row(id, label string, start time.Time, status int, err error) probeRow {
	result := probeRow{ID: id, Label: label, Status: "ok", Elapsed: elapsed(start), HTTP: status, Detail: "HTTP " + strconv.Itoa(status)}
	if err != nil {
		result.Status, result.Detail = "error", "连接失败、超时或响应超限"
	} else if status < 200 || status >= 300 {
		result.Status = "error"
	}
	return result
}

type originInfo struct {
	ID             string `json:"id"`
	Kind           string `json:"kind"`
	Context        int    `json:"max_context,omitempty"`
	Capacity       int64  `json:"kv_capacity_tokens,omitempty"`
	CapacitySource string `json:"capacity_source,omitempty"`
	Healthy        bool   `json:"healthy"`
}

type modelItem struct {
	ID          string `json:"id"`
	MaxModelLen int    `json:"max_model_len"`
	MaxContext  int    `json:"max_context"`
}

func models(b []byte) ([]modelItem, error) {
	var v struct {
		Data []modelItem `json:"data"`
	}
	err := json.Unmarshal(b, &v)
	if v.Data == nil && err == nil {
		err = fmt.Errorf("missing model list")
	}
	return v.Data, err
}

type mockStatus struct {
	ID       string `json:"node_id"`
	Version  string `json:"version"`
	Model    string `json:"model_name"`
	Capacity int64  `json:"kv_pool_tokens"`
	Down     *bool  `json:"down"`
	InFlight *int64 `json:"inflight"`
	Waiting  *int64 `json:"waiting"`
}

func (a *app) mockStatus(ctx context.Context, node origin, key string) (mockStatus, int, error) {
	b, status, err := fetch(ctx, a.probe, "GET", node.URL+"/admin/status", key)
	v := mockStatus{}
	if err == nil && (status != 200 || json.Unmarshal(b, &v) != nil || v.ID == "" || v.Down == nil || v.InFlight == nil || v.Waiting == nil || v.Capacity <= 0) {
		err = fmt.Errorf("not a RouteCache mock status")
	}
	return v, status, err
}

func mockMarker(s scrape) bool {
	return len(s["mock:node_down"].GetMetric()) > 0
}

func positiveInt(v float64) int64 {
	if v > 0 && v < 1<<52 && math.Trunc(v) == v {
		return int64(v)
	}
	return 0
}

func capacity(s scrape, name string) (int64, string) {
	var best int64
	var source string
	record := func(v int64, label string) {
		if v > 0 && (best == 0 || v < best) {
			best, source = v, label
		}
	}
	for _, m := range s["vllm:cache_config_info"].GetMetric() {
		if !forModel(m, name) {
			continue
		}
		n, _ := strconv.ParseInt(metricLabel(m, "kv_cache_size_tokens"), 10, 64)
		record(n, "vllm:cache_config_info.kv_cache_size_tokens")
	}
	for _, n := range []string{"vllm:kv_cache_size_tokens", "vllm:kv_cache_capacity_tokens"} {
		for _, m := range s[n].GetMetric() {
			if forModel(m, name) {
				record(positiveInt(metricValue(m)), n)
			}
		}
	}
	if best != 0 {
		return best, source
	}
	for _, m := range s["vllm:cache_config_info"].GetMetric() {
		if !forModel(m, name) {
			continue
		}
		n, _ := strconv.ParseFloat(metricLabel(m, "num_gpu_blocks"), 64)
		block, _ := strconv.ParseFloat(metricLabel(m, "block_size"), 64)
		if positiveInt(n) > 0 && positiveInt(block) > 0 {
			record(positiveInt(n*block), "vllm:cache_config_info 块数 × 块长（估算）")
		}
	}
	return best, source
}

func (a *app) inspectOrigin(ctx context.Context, s siteSettings, n origin) (originInfo, []probeRow) {
	info := originInfo{ID: n.ID, Kind: "unknown"}
	var modelBody, metricBody []byte
	var modelRow, metricRow probeRow
	var wait sync.WaitGroup
	wait.Go(func() {
		start := time.Now()
		body, status, err := fetch(ctx, a.probe, "GET", n.URL+"/v1/models", s.DirectKey)
		modelBody, modelRow = body, row(n.ID+"-models", n.ID+" /v1/models", start, status, err)
	})
	wait.Go(func() {
		start := time.Now()
		body, status, err := fetch(ctx, a.probe, "GET", n.URL+"/metrics", s.DirectKey)
		metricBody, metricRow = body, row(n.ID+"-metrics", n.ID+" /metrics", start, status, err)
	})
	wait.Wait()
	m, err := parseScrape(metricBody)
	if metricRow.Status == "ok" && (err != nil || len(m) == 0) {
		metricRow.Status, metricRow.Detail = "error", "Prometheus 指标解析失败"
	}
	info.Capacity, info.CapacitySource = capacity(m, s.Model)
	var rows []probeRow
	switch {
	case metricRow.Status == "ok" && mockMarker(m):
		info.Kind = "mock"
		start := time.Now()
		state, httpStatus, err := a.mockStatus(ctx, n, s.DirectKey)
		stateRow := row(n.ID+"-mock", n.ID+" /admin/status", start, httpStatus, err)
		if err == nil {
			info.Capacity, info.CapacitySource = state.Capacity, "Mock /admin/status.kv_pool_tokens"
			stateRow.Detail = fmt.Sprintf("%s · %d KV tokens", state.ID, state.Capacity)
			if state.Model != s.Model {
				stateRow.Status, stateRow.Detail = "error", "Mock model_name 与配置不一致"
			}
		}
		start = time.Now()
		b, status, err := fetch(ctx, a.probe, "GET", n.URL+"/health", s.DirectKey)
		health := row(n.ID+"-health", n.ID+" /health", start, status, err)
		info.Healthy = health.Status == "ok" && jsonString(b, "status") == "ok" && stateRow.Status == "ok" && !*state.Down
		if !info.Healthy {
			health.Status, health.Detail = "error", "Mock 未就绪或模型标签不匹配"
		}
		rows = append(rows, health, stateRow)
		if modelRow.HTTP == 404 {
			modelRow.Status, modelRow.Detail = "warn", "当前 Mock 未提供模型清单，32K 未验证"
		}
	default:
		if metricRow.Status == "ok" {
			for k := range m {
				if strings.HasPrefix(k, "vllm:") {
					info.Kind = "vllm"
					break
				}
			}
		}
		info.Healthy = modelRow.Status == "ok"
	}
	if modelRow.Status == "ok" {
		items, err := models(modelBody)
		found := false
		for _, item := range items {
			if item.ID != s.Model {
				continue
			}
			found = true
			info.Context = item.MaxModelLen
			if info.Context == 0 {
				info.Context = item.MaxContext
			}
			if item.MaxContext != 0 && item.MaxModelLen != 0 && item.MaxContext != item.MaxModelLen {
				modelRow.Status, modelRow.Detail = "error", "max_model_len 与 max_context 不一致"
			}
			break
		}
		if modelRow.Status == "ok" {
			switch {
			case err != nil || !found:
				modelRow.Status, modelRow.Detail = "error", "模型清单缺少配置的模型 ID"
			case info.Context == 0:
				modelRow.Status, modelRow.Detail = "warn", "模型响应未声明上下文长度"
			case info.Context != context32K:
				modelRow.Status, modelRow.Detail = "error", fmt.Sprintf("上下文 %d，目标 %d", info.Context, context32K)
			default:
				modelRow.Detail = fmt.Sprintf("模型匹配 · %d 上下文", info.Context)
			}
		}
		if !found {
			info.Healthy = false
		}
	}
	if metricRow.Status == "ok" {
		switch {
		case info.Capacity == 0:
			metricRow.Status, metricRow.Detail = "warn", "指标可读，未公布 KV 容量"
		case info.Kind == "mock":
			metricRow.Detail = "Mock 指标可读，容量见 /admin/status"
		default:
			metricRow.Detail = fmt.Sprintf("%d tokens · %s", info.Capacity, info.CapacitySource)
			if strings.Contains(info.CapacitySource, "估算") {
				metricRow.Status = "warn"
			}
		}
	}
	return info, append(rows, modelRow, metricRow)
}

func (a *app) redisProbe(ctx context.Context, s siteSettings) probeRow {
	start := time.Now()
	out := probeRow{ID: "redis", Label: "Redis Stack", Status: "warn", Detail: "未配置"}
	if s.Redis == "" {
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	client := redis.NewClient(&redis.Options{Addr: s.Redis, Password: s.RedisKey, Protocol: 2, MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, ContextTimeoutEnabled: true, DisableIdentity: true})
	defer client.Close()
	pong, err := client.Ping(ctx).Result()
	out.Elapsed = elapsed(start)
	if err != nil || pong != "PONG" {
		out.Status, out.Detail = "error", "PING 或认证失败"
		return out
	}
	modules, err := client.Do(ctx, "MODULE", "LIST").Result()
	out.Elapsed = elapsed(start)
	if err == nil {
		exists := func() bool {
			list, _ := modules.([]any)
			for _, entry := range list {
				props, _ := entry.([]any)
				for i := 0; i+1 < len(props); i += 2 {
					if props[i] == "name" && (props[i+1] == "search" || props[i+1] == "ft") {
						return true
					}
				}
			}
			return false
		}
		if exists() {
			out.Status, out.Detail = "ok", "PONG · Search 模块就绪"
			return out
		}
	}
	out.Detail = "PONG · Search 模块未确认"
	return out
}

func (a *app) sidecarProbe(ctx context.Context, id, label, address string) probeRow {
	u, err := parseAddress(address)
	if address == "" {
		return probeRow{ID: id, Label: label, Status: "warn", Detail: "未配置"}
	}
	if err != nil {
		return probeRow{ID: id, Label: label, Status: "error", Detail: "地址无效"}
	}
	for _, suffix := range []string{"/v1/embeddings", "/embed", "/rerank", "/health"} {
		if strings.HasSuffix(u.Path, suffix) {
			u.Path = strings.TrimSuffix(u.Path, suffix)
			break
		}
	}
	u.Path += "/health"
	start := time.Now()
	b, status, err := fetch(ctx, a.probe, "GET", u.String(), "")
	out := row(id, label, start, status, err)
	var health struct {
		Status string `json:"status"`
		OK     *bool  `json:"ok"`
		Ready  *bool  `json:"ready"`
	}
	if out.Status == "ok" && json.Unmarshal(b, &health) == nil &&
		(health.OK != nil && !*health.OK || health.Ready != nil && !*health.Ready ||
			health.Status != "" && health.Status != "ok" && health.Status != "ready" && health.Status != "healthy") {
		out.Status, out.Detail = "error", "侧车返回未就绪"
	}
	return out
}

type gatewayRoute struct{ path, auth string }

var gatewayReads = map[string]gatewayRoute{
	"health": {"/healthz", ""}, "ready": {"/readyz", ""}, "models": {"/v1/models", "business"},
	"admin-models": {"/admin/models", "admin"}, "cache": {"/debug/cache", "business"},
	"instances": {"/debug/instances", "business"}, "pressure": {"/debug/pressure", "business"},
	"latency-phases": {"/debug/latency-phases", "business"}, "miss-tail": {"/debug/miss-tail", "business"},
	"accept-timing": {"/debug/accept-timing", "business"}, "affinity": {"/debug/affinity", "admin"},
	"ratelimit": {"/debug/ratelimit", "admin"},
}

func (r gatewayRoute) key(s siteSettings) string {
	switch r.auth {
	case "admin":
		return s.GatewayAdminKey
	case "business":
		return s.GatewayKey
	}
	return ""
}

func (a *app) gatewayDetails(w http.ResponseWriter, r *http.Request) {
	route, exists := gatewayReads[r.PathValue("name")]
	if !exists {
		problem(w, 404, "未知观测端点")
		return
	}
	s := a.siteView()
	b, status, err := fetch(r.Context(), a.probe, "GET", s.Gateway+route.path, route.key(s))
	if err != nil || status != 200 {
		problem(w, 502, fmt.Sprintf("网关观测请求未通过（HTTP %d）", status))
		return
	}
	var value any
	if json.Unmarshal(b, &value) != nil {
		problem(w, 502, "网关观测响应格式无效")
		return
	}
	ok(w, a.mask.value(value))
}

type preflightReport struct {
	Rows     []probeRow   `json:"rows"`
	Origins  []originInfo `json:"origins"`
	Capacity int64        `json:"recommended_kv_capacity_tokens"`
	Context  int          `json:"context_target"`
}

func (a *app) preflight(w http.ResponseWriter, r *http.Request) {
	ok(w, a.runPreflight(r.Context(), a.siteView()))
}

func (a *app) runPreflight(ctx context.Context, s siteSettings) preflightReport {
	info := make([]originInfo, len(s.Origins))
	originRows := make([][]probeRow, len(s.Origins))
	names := []string{"health", "ready", "models", "admin-models"}
	baseRows := make([]probeRow, len(names)+3)
	var wg sync.WaitGroup
	for i, n := range s.Origins {
		wg.Go(func() { info[i], originRows[i] = a.inspectOrigin(ctx, s, n) })
	}
	for i, name := range names {
		wg.Go(func() {
			route := gatewayReads[name]
			start := time.Now()
			b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+route.path, route.key(s))
			p := row("gateway-"+name, "Gateway "+route.path, start, status, err)
			switch {
			case p.Status == "ok" && name == "health" && jsonString(b, "status") != "ok":
				p.Status, p.Detail = "error", "网关未报告健康"
			case p.Status == "ok" && name == "ready":
				var ready struct {
					Endpoints map[string]int `json:"endpoints_by_model"`
				}
				if json.Unmarshal(b, &ready) != nil || ready.Endpoints[s.Model] == 0 {
					p.Status, p.Detail = "error", "配置的模型没有路由候选"
				} else if n := ready.Endpoints[s.Model]; n != len(s.Origins) {
					p.Status, p.Detail = "warn", fmt.Sprintf("Gateway 声明 %d 个候选，Direct 配置 %d 个", n, len(s.Origins))
				} else {
					p.Detail = fmt.Sprintf("%d 个配置候选", n)
				}
			case p.Status == "ok" && name == "models":
				items, _ := models(b)
				found := false
				for _, m := range items {
					found = found || m.ID == s.Model
				}
				if !found {
					p.Status, p.Detail = "error", "Gateway 未公布配置的模型 ID"
				}
			case name == "admin-models":
				if s.GatewayAdminKey == "" && (status == 401 || status == 403) {
					p.Status, p.Detail = "warn", "需要网关管理密钥"
				} else if p.Status == "ok" && !jsonTrue(b, "ok") {
					p.Status, p.Detail = "warn", "网关拓扑管理未启用"
				} else if p.Status == "ok" {
					var v struct {
						Models []struct {
							Name       string
							MaxContext int `json:"max_context"`
						} `json:"models"`
					}
					_ = json.Unmarshal(b, &v)
					p.Status, p.Detail = "warn", "管理拓扑未公布配置模型的上下文"
					for _, m := range v.Models {
						if m.Name == s.Model && m.MaxContext == context32K {
							p.Status, p.Detail = "ok", "网关配置 32768 上下文"
							break
						}
						if m.Name == s.Model && m.MaxContext != 0 {
							p.Status, p.Detail = "error", fmt.Sprintf("网关配置上下文 %d", m.MaxContext)
							break
						}
					}
				}
			}
			baseRows[i] = p
		})
	}
	wg.Go(func() { baseRows[4] = a.redisProbe(ctx, s) })
	wg.Go(func() { baseRows[5] = a.sidecarProbe(ctx, "bge", "BGE Embedding /health", s.Embedding) })
	wg.Go(func() { baseRows[6] = a.sidecarProbe(ctx, "qwen", "Qwen 判等 /health", s.Reranker) })
	wg.Wait()
	rows := append([]probeRow{}, baseRows[:4]...)
	for _, ns := range originRows {
		rows = append(rows, ns...)
	}
	rows = append(rows, baseRows[4:]...)
	var recommendation int64
	for _, n := range info {
		if n.Capacity == 0 {
			recommendation = 0
			break
		}
		if recommendation == 0 || n.Capacity < recommendation {
			recommendation = n.Capacity
		}
	}
	for i := range rows {
		rows[i].Detail = a.mask.text(rows[i].Detail)
	}
	return preflightReport{rows, info, recommendation, context32K}
}

func (a *app) originAction(w http.ResponseWriter, r *http.Request) {
	if !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	action := r.PathValue("action")
	if action != "down" && action != "up" && action != "reset" {
		problem(w, 404, "未知 Mock 操作")
		return
	}
	s := a.siteView()
	for _, n := range s.Origins {
		if n.ID != r.PathValue("id") {
			continue
		}
		b, code, err := fetch(r.Context(), a.probe, "GET", n.URL+"/metrics", s.DirectKey)
		m, _ := parseScrape(b)
		if err != nil || code != 200 || !mockMarker(m) {
			problem(w, 409, "该节点未识别为 RouteCache Mock")
			return
		}
		_, _, err = a.mockStatus(r.Context(), n, s.DirectKey)
		if err != nil {
			problem(w, 409, "Mock 状态校验失败")
			return
		}
		b, code, err = fetch(r.Context(), a.probe, "POST", n.URL+"/admin/"+action, s.DirectKey)
		if err != nil || code != 200 || (action == "reset" && !jsonTrue(b, "ok")) {
			problem(w, 409, fmt.Sprintf("Mock 操作未通过（HTTP %d）", code))
			return
		}
		ok(w, map[string]any{"ok": true, "origin": n.ID, "action": action})
		return
	}
	problem(w, 404, "节点未配置")
}
