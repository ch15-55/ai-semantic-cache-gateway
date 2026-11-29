package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"maas-smart-gateway/internal/budget"
)

const (
	v3TokenEnv       = "COCKPIT_GATEWAY_ADMIN_TOKEN"
	generationHeader = "X-RouteCache-Config-Generation"
)

type v3Control struct {
	gateway, token, defaultTenant string
}

type v3Access struct {
	code            int
	source, message string
}

func (a *app) checkV3Access(local bool, r *http.Request, gateway string) v3Access {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if !local || err != nil || !loopback(host) {
		return v3Access{403, "local_only", "请从本机回环地址访问控制面"}
	}
	if a.v3.token == "" {
		return v3Access{403, "not_configured", "服务端尚未配置网关管理密钥"}
	}
	if gateway != a.v3.gateway {
		return v3Access{403, "target_changed", "当前网关与服务端配置的控制目标不一致"}
	}
	target, err := url.Parse(gateway)
	if err != nil || target.Scheme != "https" && !loopback(target.Hostname()) {
		return v3Access{403, "transport", "远程网关控制目标需要使用 HTTPS"}
	}
	return v3Access{}
}

func (a *app) v3Routes(mux *http.ServeMux, local bool) {
	mux.HandleFunc("GET /api/v3/overview", func(w http.ResponseWriter, r *http.Request) {
		s := a.siteView()
		ok(w, a.v3Overview(r.Context(), s, a.checkV3Access(local, r, s.Gateway)))
	})
	mux.HandleFunc("GET /api/v3/budget", func(w http.ResponseWriter, r *http.Request) {
		ledger, code := a.v3Budget(r.Context(), a.checkV3Access(local, r, a.siteView().Gateway))
		httpJSON(w, code, ledger)
	})
	for path, operation := range map[string]http.HandlerFunc{
		"/api/v3/invalidate-tags": a.v3InvalidateTags,
		"/api/v3/config/reload":   a.v3Reload,
	} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if access := a.checkV3Access(local, r, a.siteView().Gateway); access.code != 0 {
				problem(w, access.code, access.message)
				return
			}
			operation(w, r)
		})
	}
}

func (a *app) v3InvalidateTags(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Tenant string   `json:"tenant,omitempty"`
		Tags   []string `json:"tags"`
	}
	if !readInput(w, r, &input) {
		return
	}
	if len(input.Tags) == 0 {
		problem(w, 400, "请至少提供一个标签")
		return
	}
	for i, tag := range input.Tags {
		input.Tags[i] = strings.TrimSpace(tag)
		if input.Tags[i] == "" {
			problem(w, 400, "标签不能为空")
			return
		}
	}
	input.Tenant = strings.TrimSpace(input.Tenant)
	if input.Tenant == "" {
		input.Tenant = a.v3.defaultTenant
	}
	if strings.ContainsFunc(input.Tenant, unicode.IsControl) {
		problem(w, 400, "租户名称不能包含控制字符")
		return
	}
	a.proxyV3Mutation(w, r, "/admin/cache/invalidate-tags", input)
}

func (a *app) v3Reload(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Patch        map[string]json.RawMessage `json:"patch"`
		ValidateOnly json.RawMessage            `json:"validate_only,omitempty"`
	}
	if !readInput(w, r, &input) {
		return
	}
	if input.Patch == nil || input.ValidateOnly != nil &&
		!bytes.Equal(input.ValidateOnly, []byte("true")) && !bytes.Equal(input.ValidateOnly, []byte("false")) {
		problem(w, 400, "需要 patch 对象，validate_only 须为布尔值")
		return
	}
	a.proxyV3Mutation(w, r, "/admin/config/reload", input)
}

func (a *app) requestV3Admin(ctx context.Context, method, path string, data io.Reader) ([]byte, int, string) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, a.v3.gateway+path, data)
	if err != nil {
		return nil, 502, ""
	}
	authorized(req, a.v3.token)
	req.Header.Set("Accept", "application/json")
	if data != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.probe.Do(req)
	if err != nil {
		return nil, 502, ""
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, 502, ""
	}
	const maxReply = 12 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil || len(raw) > maxReply {
		return nil, 502, ""
	}
	var generation string
	if n, err := strconv.ParseUint(resp.Header.Get(generationHeader), 10, 64); err == nil {
		generation = strconv.FormatUint(n, 10)
	}
	return raw, resp.StatusCode, generation
}

func (a *app) proxyV3Mutation(w http.ResponseWriter, r *http.Request, path string, input any) {
	body, err := json.Marshal(input)
	if err != nil {
		problem(w, 400, "操作参数无法编码")
		return
	}
	raw, code, generation := a.requestV3Admin(r.Context(), http.MethodPost, path, bytes.NewReader(body))
	if generation != "" {
		w.Header().Set(generationHeader, generation)
	}
	var receipt map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&receipt) != nil || receipt == nil || dec.Decode(new(any)) != io.EOF {
		if code < 400 {
			code = 502
		}
		receipt = map[string]any{"error": "网关不可达或未返回结构化回执"}
	}
	a.process.log.add("cockpit/v3", fmt.Sprintf("%s HTTP %d", path, code))
	httpJSON(w, code, a.mask.value(receipt))
}

type v3BudgetTenant struct {
	budget.TenantSnapshot
	UsageRatio    float64 `json:"usage_ratio"`
	USDUsageRatio float64 `json:"usd_usage_ratio"`
	TPMUsageRatio float64 `json:"tpm_usage_ratio"`
	Status        string  `json:"status"`
}

type v3Ledger struct {
	Enabled  bool                      `json:"enabled"`
	Date     string                    `json:"date"`
	Timezone string                    `json:"timezone"`
	Source   string                    `json:"source"`
	Message  string                    `json:"message,omitempty"`
	Tenants  map[string]v3BudgetTenant `json:"tenants"`
}

func usageRatio(used, limit float64) float64 {
	if limit > 0 {
		if ratio := finite(used / limit); ratio != nil {
			return max(0, *ratio)
		}
	}
	return 0
}

func (a *app) v3Budget(ctx context.Context, access v3Access) (v3Ledger, int) {
	result := v3Ledger{Tenants: make(map[string]v3BudgetTenant)}
	if access.code != 0 {
		result.Source, result.Message = access.source, access.message
		return result, access.code
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	raw, code, _ := a.requestV3Admin(ctx, http.MethodGet, "/admin/budget", nil)
	var ledger *budget.Ledger
	if code != 200 || json.Unmarshal(raw, &ledger) != nil || ledger == nil || ledger.Tenants == nil {
		result.Source, result.Message = "unavailable", "网关预算账本不可用"
		if code < 400 {
			code = 502
		}
		return result, code
	}
	result.Source, result.Enabled = "ok", ledger.Enabled
	result.Date, result.Timezone = a.mask.text(ledger.Date), a.mask.text(ledger.Timezone)
	for name, row := range ledger.Tenants {
		tenant := v3BudgetTenant{TenantSnapshot: row, Status: "ok"}
		if ledger.Enabled {
			tenant.USDUsageRatio = usageRatio(row.SpentUSD+row.ReservedUSD, row.DailyUSDLimit)
			tenant.TPMUsageRatio = usageRatio(float64(row.CurrentTPM)+float64(row.ReservedTPM), float64(row.TPMLimit))
			tenant.UsageRatio = max(tenant.USDUsageRatio, tenant.TPMUsageRatio)
			switch {
			case tenant.UsageRatio >= 1:
				tenant.Status = "exhausted"
			case tenant.UsageRatio >= .8:
				tenant.Status = "warning"
			}
		}
		result.Tenants[a.mask.text(name)] = tenant
	}
	return result, code
}
