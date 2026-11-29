package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

const v3FixtureToken = "private-v3-gateway-token<&>"

func v3FixtureApp(t *testing.T, gateway string, enabled bool) *app {
	t.Helper()
	t.Setenv("COCKPIT_GATEWAY_URL", gateway)
	t.Setenv("COCKPIT_GATEWAY_TENANT", "")
	t.Setenv("ROUTECACHE_GATEWAY_KEY", "fixture-business")
	token := ""
	if enabled {
		token = v3FixtureToken
	}
	t.Setenv(v3TokenEnv, token)
	root := t.TempDir()
	a, err := newApp(t.Context(), root, filepath.Join(root, "runs"), "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.probe.CloseIdleConnections)
	return a
}

func v3TestRequest(t *testing.T, h http.Handler, method, path, raw string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://127.0.0.1"+path, strings.NewReader(raw))
	req.RemoteAddr = "127.0.0.1:50001"
	req.Header.Set("Authorization", "Bearer browser-supplied-key")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != want {
		t.Fatalf("%s %s: HTTP %d, want %d; %s", method, path, res.Code, want, res.Body)
	}
	if strings.Contains(res.Body.String(), "private-v3-gateway-token") {
		t.Fatal("gateway credential leaked to browser")
	}
	return res
}

func TestV3OverviewAndLedger(t *testing.T) {
	const metrics = `routecache_config_generation 4
routecache_cascade_decisions_total{entry_model="entry",tier="fast",reason="simple"} 9
routecache_cascade_fast_outcomes_total{entry_model="entry",outcome="direct"} 5
routecache_cascade_fast_outcomes_total{entry_model="entry",outcome="escalated"} 3
routecache_cascade_fast_outcomes_total{entry_model="entry",outcome="failed"} 2
routecache_cascade_escalations_total{entry_model="entry",reason="refusal"} 1
routecache_cascade_escalations_total{entry_model="entry",reason="truncated"} 2
routecache_cascade_estimated_cost_total{entry_model="entry",tier="fast"} 0.04
routecache_cascade_estimated_cost_total{entry_model="entry",tier="strong"} 0.12
routecache_cascade_estimated_cost_saved_total{entry_model="entry"} 0.15
routecache_distributed_admission_inflight 3
routecache_distributed_admission_total{outcome="rejected"} 4
routecache_distributed_admission_total{outcome="acquired"} 99
routecache_singleflight_distributed_total{role="follower",outcome="follower_poll_hit"} 5
routecache_singleflight_distributed_total{role="follower",outcome="follower_pubsub_hit"} 8
routecache_singleflight_distributed_total{role="follower",outcome="follower_timeout"} 30
routecache_l3_pool_breaker_state{role="embedding",endpoint="http://embedding"} 0
routecache_l3_pool_breaker_state{role="reranker",endpoint="http://reranker-a"} 1
routecache_l3_pool_breaker_state{role="reranker",endpoint="http://reranker-b"} 2
routecache_disaggregated_pd_fallbacks_total{model="m"} 7
routecache_slo_requests_total{tier="gold",outcome="met"} 4
routecache_slo_requests_total{tier="gold",outcome="missed_ttft"} 1
routecache_slo_requests_total{tier="silver",outcome="shed"} 6
routecache_slo_requests_total{tier="best-effort",outcome="met"} 3
routecache_protocol_requests_total{protocol="openai_chat",stream="true",status="200"} 9
routecache_protocol_requests_total{protocol="openai_responses",stream="false",status="200"} 7
routecache_protocol_requests_total{protocol="anthropic_messages",stream="true",status="200"} 5
routecache_protocol_cache_outcomes_total{protocol="openai_chat",outcome="HIT"} 3
routecache_protocol_cache_outcomes_total{protocol="openai_chat",outcome="MISS"} 2
routecache_protocol_cache_outcomes_total{protocol="openai_responses",outcome="HIT"} 2
routecache_protocol_cache_outcomes_total{protocol="anthropic_messages",outcome="HIT"} 1
# TYPE routecache_reasoning_ttft_seconds histogram
routecache_reasoning_ttft_seconds_bucket{model="m",le="+Inf"} 6
routecache_reasoning_ttft_seconds_sum{model="m"} 1
routecache_reasoning_ttft_seconds_count{model="m"} 6
routecache_tool_result_cache_total{outcome="hit"} 5
routecache_tool_result_cache_total{outcome="denied_write"} 4
routecache_l3_input_skips_total{reason="multimodal"} 3
routecache_tenant_budget_rejected_total{tenant="a",reason="budget_exceeded"} 1
routecache_tenant_budget_rejected_total{tenant="b",reason="tpm_exceeded"} 2
routecache_pii_redactions_total{rule="phone",mode="mask"} 2
routecache_pii_redactions_total{rule="id_card",mode="mask"} 3
routecache_pii_redactions_total{rule="email",mode="mask"} 4
routecache_pii_redactions_total{rule="api_key",mode="block"} 5
routecache_pii_redactions_total{rule="custom",mode="mask"} 6
`
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprint(w, metrics)
		case "/debug/instances":
			if r.Header.Get("Authorization") != "Bearer fixture-business" {
				t.Error("missing business key on instance diagnostics")
			}
			fmt.Fprint(w, `{"physical_pd_enabled":true,"instances":[{"role":"prefill","healthy":true,"breaker":"closed","signals":{"inflight":2}},{"role":"decode","healthy":true,"breaker":"open"},{"role":"both","healthy":true}]}`)
		case "/admin/budget":
			if r.Header.Get("Authorization") != "Bearer "+v3FixtureToken {
				t.Error("expected the server-held admin credential")
			}
			fmt.Fprint(w, `{"enabled":true,"date":"2026-11-28","timezone":"Asia/Shanghai","tenants":{"a":{"spent_usd":7.5,"reserved_usd":0.5,"daily_usd_limit":10,"remaining_usd":2,"saved_usd":1,"unbilled_usd":0.25,"current_tpm":15,"tpm_limit":50},"b":{"current_tpm":49,"reserved_tpm":1,"tpm_limit":50},"no-cap":{"spent_usd":1}}}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer origin.Close()
	a := v3FixtureApp(t, origin.URL, true)
	h := a.handler(true)
	var view v3Overview
	res := v3TestRequest(t, h, "GET", "/api/v3/overview", "", 200)
	if err := json.Unmarshal(res.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	c := view.Cascade
	if view.Sources["metrics"] != "ok" || view.Generation == nil || *view.Generation != 4 ||
		c.FastDirect != 5 || c.Escalated != 3 || c.EscalationRate != .3 || c.RefusalBlocked != 1 || c.TruncatedBlocked != 2 ||
		c.EstimatedFastCost != .04 || c.EstimatedStrongCost != .12 || c.EstimatedSavings != .15 {
		t.Fatalf("cascade or sources: %+v, %+v", c, view.Sources)
	}
	p := view.Cluster
	if p.InflightLeases != 3 || p.Rejected != 4 || p.SingleflightSaved != 13 || len(p.L3Pools["embedding"]) != 1 ||
		!p.L3Pools["embedding"][0].Ready || len(p.L3Pools["reranker"]) != 2 || p.L3Pools["reranker"][1].Breaker != "half_open" {
		t.Fatalf("cluster: %+v", p)
	}
	if !view.PD.Enabled || view.PD.Fallbacks != 7 || view.PD.Prefill.Ready != 1 || view.PD.Prefill.Inflight != 2 ||
		view.PD.Decode.Nodes != 1 || view.PD.Decode.Ready != 0 || view.SLO["gold"].Allowed != 5 ||
		view.SLO["silver"].Shed != 6 || view.SLO["bronze"].Allowed != 3 {
		t.Fatalf("physical PD/SLO: %+v, %+v", view.PD, view.SLO)
	}
	proto := view.Protocols
	if proto.ReasoningTracks != 6 || proto.ToolResultHits != 5 || proto.ToolResultBypasses != 4 || proto.MultimodalL3Skipped != 3 ||
		proto.Endpoints["/v1/chat/completions"].CacheOutcomes["MISS"] != 2 || proto.Endpoints["/v1/chat/completions"].Hits != 3 ||
		proto.Endpoints["/v1/responses"].Requests != 7 || proto.Endpoints["/v1/messages"].Hits != 1 {
		t.Fatalf("protocols: %+v", proto)
	}
	if view.PII.Total != 20 || view.PII.Rules["phone"] != 2 || view.PII.Rules["id_card"] != 3 ||
		view.PII.Rules["email"] != 4 || view.PII.Rules["api_key"] != 5 || view.BudgetRejected["budget_exceeded"] != 1 || view.BudgetRejected["tpm_exceeded"] != 2 {
		t.Fatalf("governance: %+v, %+v", view.PII, view.BudgetRejected)
	}
	res = v3TestRequest(t, h, "GET", "/api/v3/budget", "", 200)
	var ledger v3Ledger
	if err := json.Unmarshal(res.Body.Bytes(), &ledger); err != nil {
		t.Fatal(err)
	}
	row := ledger.Tenants["a"]
	if view.Budget.Source != "ok" || ledger.Date != "2026-11-28" || ledger.Timezone != "Asia/Shanghai" ||
		row.Status != "warning" || row.UsageRatio != .8 || row.SpentUSD != 7.5 || row.SavedUSD != 1 || row.UnbilledUSD != .25 ||
		row.RemainingUSD == nil || *row.RemainingUSD != 2 || ledger.Tenants["b"].Status != "exhausted" || ledger.Tenants["no-cap"].Status != "ok" {
		t.Fatalf("ledger: %+v", ledger)
	}
}

func TestV3MutationsAndRedaction(t *testing.T) {
	var calls atomic.Int64
	var generation atomic.Uint64
	generation.Store(1)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+v3FixtureToken || r.Header.Get("X-Cockpit-Admin-Token") != "" {
			t.Error("incorrect upstream authentication")
		}
		var input map[string]any
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&input) != nil {
			t.Error("unexpected mutation request")
			w.WriteHeader(500)
			return
		}
		switch r.URL.Path {
		case "/admin/cache/invalidate-tags":
			tags, _ := input["tags"].([]any)
			if len(tags) != 1 || tags[0] != "doc:alpha" || input["tenant"] != "fixture-tenant" {
				t.Errorf("invalid tag proxy document: %v", input)
			}
			ok(w, map[string]any{
				"duration_ms": 1.25, "l1_deleted": 4, "l2_deleted": 3, "l3_deleted": 2,
				"tag_generations": map[string]any{"local": map[string]string{"doc:alpha": "opaque-version"}},
				"secret_echo":     v3FixtureToken, v3FixtureToken: "echo",
			})
		case "/admin/config/reload":
			patch, _ := input["patch"].(map[string]any)
			status := "validated"
			switch {
			case patch["unknown"] != nil:
				w.Header().Set(generationHeader, strconv.FormatUint(generation.Load(), 10))
				httpJSON(w, 400, map[string]any{"error": map[string]string{
					"code": "invalid_json", "message": "rollback detail " + v3FixtureToken,
				}})
				return
			case input["validate_only"] != true:
				generation.Add(1)
				status = "reloaded"
			}
			w.Header().Set(generationHeader, strconv.FormatUint(generation.Load(), 10))
			ok(w, map[string]any{"status": status, "generation": generation.Load(),
				"changed_sections": []string{"routing.weights"}, "inflight_preserved": true})
		default:
			w.WriteHeader(404)
		}
	}))
	defer origin.Close()
	a := v3FixtureApp(t, origin.URL, true)
	a.v3.defaultTenant = "fixture-tenant"
	h := a.handler(true)
	const tags, reload = "/api/v3/invalidate-tags", "/api/v3/config/reload"
	v3TestRequest(t, h, "POST", tags, `{"tags":[]}`, 400)
	v3TestRequest(t, h, "POST", tags, `{"tags":[" "]}`, 400)
	v3TestRequest(t, h, "POST", tags, `{"tags":["doc:alpha"],"tenant":"a\nb"}`, 400)
	v3TestRequest(t, h, "POST", reload, `{"patch":{},"validate_only":null}`, 400)
	if calls.Load() != 0 {
		t.Fatal("invalid input reached the gateway")
	}
	res := v3TestRequest(t, h, "POST", tags, `{"tags":[" doc:alpha "]}`, 200)
	if !strings.Contains(res.Body.String(), `"l3_deleted":2`) || !strings.Contains(res.Body.String(), "opaque-version") ||
		!strings.Contains(res.Body.String(), masked) {
		t.Fatalf("invalid receipt: %s", res.Body)
	}
	const patch = `{"patch":{"routing":{"weights":{"concurrency":0.45}}}`
	res = v3TestRequest(t, h, "POST", reload, patch+`,"validate_only":true}`, 200)
	if generation.Load() != 1 || res.Header().Get(generationHeader) != "1" || !strings.Contains(res.Body.String(), "validated") {
		t.Fatal("preflight changed the generation")
	}
	res = v3TestRequest(t, h, "POST", reload, patch+"}", 200)
	if generation.Load() != 2 || res.Header().Get(generationHeader) != "2" ||
		!strings.Contains(res.Body.String(), `"inflight_preserved":true`) || !strings.Contains(res.Body.String(), "routing.weights") {
		t.Fatal("reload did not return generation 2")
	}
	res = v3TestRequest(t, h, "POST", reload, `{"patch":{"unknown":"unlogged-input"}}`, 400)
	if generation.Load() != 2 || res.Header().Get(generationHeader) != "2" || !strings.Contains(res.Body.String(), "rollback detail [REDACTED]") {
		t.Fatal("rollback reason or generation was lost")
	}
	lines, _ := a.process.log.snapshot()
	encoded, _ := json.Marshal(lines)
	if len(lines) != 4 || !strings.Contains(string(encoded), "HTTP 400") ||
		strings.Contains(string(encoded), "private-v3") || strings.Contains(string(encoded), "doc:alpha") ||
		strings.Contains(string(encoded), "unlogged-input") {
		t.Fatalf("unexpected operation logs: %s", encoded)
	}
	v3TestRequest(t, h, "GET", "/api/settings", "", 200)
}

func TestV3AccessAndGatewayFailure(t *testing.T) {
	var calls atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/admin/") {
			calls.Add(1)
		}
		w.WriteHeader(404)
	}))
	defer origin.Close()
	a := v3FixtureApp(t, origin.URL, false)
	h := a.handler(true)
	const tags = `{"tags":["doc:alpha"],"tenant":"a"}`
	v3TestRequest(t, h, "POST", "/api/v3/invalidate-tags", tags, 403)
	v3TestRequest(t, h, "POST", "/api/v3/config/reload", `{"patch":{}}`, 403)
	v3TestRequest(t, h, "GET", "/api/v3/budget", "", 403)
	a = v3FixtureApp(t, origin.URL, true)
	h = a.handler(true)
	v3TestRequest(t, a.handler(false), "GET", "/api/v3/budget", "", 403)
	r := httptest.NewRequest("POST", "http://127.0.0.1/api/v3/invalidate-tags", strings.NewReader(tags))
	r.RemoteAddr = "127.0.0.1:50002"
	r.Header.Set("Origin", "https://example.invalid")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != 403 {
		t.Fatal("cross-origin control was accepted")
	}
	site := a.siteView()
	site.Gateway = "http://127.0.0.1:1"
	a.setSite(site)
	v3TestRequest(t, h, "POST", "/api/v3/invalidate-tags", tags, 403)
	if calls.Load() != 0 {
		t.Fatal("an unauthorized request reached a gateway admin endpoint")
	}
	site.Gateway = origin.URL
	a.setSite(site)
	origin.Close()
	res := v3TestRequest(t, h, "GET", "/api/v3/overview", "", 200)
	var degraded v3Overview
	if err := json.Unmarshal(res.Body.Bytes(), &degraded); err != nil || degraded.Sources["metrics"] != "unavailable" ||
		degraded.Sources["budget"] != "unavailable" || degraded.Cascade.FastDirect != 0 || len(degraded.PII.Rules) != 4 {
		t.Fatalf("overview did not degrade: %v, %s", err, res.Body)
	}
	v3TestRequest(t, h, "GET", "/api/v3/budget", "", 502)
	v3TestRequest(t, h, "POST", "/api/v3/invalidate-tags", tags, 502)
}

func TestV3ProxyDoesNotFollowRedirects(t *testing.T) {
	var reached atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Store(true)
		io.WriteString(w, "{}")
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	h := v3FixtureApp(t, origin.URL, true).handler(true)
	v3TestRequest(t, h, "GET", "/api/v3/budget", "", 502)
	if reached.Load() {
		t.Fatal("gateway redirect was followed")
	}
}
