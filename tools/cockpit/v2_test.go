package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newV2TestApp(t *testing.T, binary string) *app {
	t.Helper()
	root := t.TempDir()
	app, err := newApp(t.Context(), root, filepath.Join(root, "runs"), "cockpit-secret-fixture-v2", binary, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.probe.CloseIdleConnections)
	return app
}

func TestV2TelemetryPollAndSSE(t *testing.T) {
	const secret = "affinity-private-fixture-v2"
	const metrics = `
# TYPE routecache_prefix_kv_events_total counter
routecache_prefix_kv_events_total{instance="affinity-private-fixture-v2",type="stored"} 9
routecache_prefix_kv_events_total{instance="origin-1",type="removed"} 2
routecache_prefix_kv_events_total{instance="origin-1",type="cleared"} 1
# TYPE routecache_prefix_kv_confirmed_blocks gauge
routecache_prefix_kv_confirmed_blocks{instance="origin-1"} 4
# TYPE routecache_prefix_kv_stream_connected gauge
routecache_prefix_kv_stream_connected{instance="origin-1"} 1
# TYPE routecache_soft_pd_decisions_total counter
routecache_soft_pd_decisions_total{model="qwen27b",role="prefix_exempt"} 6
routecache_soft_pd_decisions_total{model="another-model",role="prefix_exempt"} 100
# TYPE routecache_slo_goodput_ratio gauge
routecache_slo_goodput_ratio{tier="gold"} 0.75
# TYPE routecache_slo_requests_total counter
routecache_slo_requests_total{tier="gold",outcome="shed"} 2
# TYPE routecache_cache_tool_policy_total counter
routecache_cache_tool_policy_total{outcome="allowed_readonly"} 4
routecache_cache_tool_policy_total{outcome="unexpected-secret-label"} 1
`
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprint(w, strings.TrimSpace(metrics)+"\n")
		case "/debug/affinity":
			if r.Header.Get("Authorization") != "Bearer "+secret {
				w.WriteHeader(401)
				return
			}
			fmt.Fprint(w, `{"enabled":true,"kv_events":[{"instance_id":"origin-1","connected":true,"confirmed_blocks":3},{"instance_id":"affinity-private-fixture-v2","confirmed_blocks":5}],"api_key":"affinity-private-fixture-v2"}`)
		case "/debug/instances":
			fmt.Fprint(w, `{"instances":[{"id":"origin-1","model":"qwen27b","healthy":true,"soft_pd":{"role":"mixed","prefill_inflight_tokens":224,"active_decode":2}}]}`)
		case "/debug/cache":
			fmt.Fprint(w, `{"enabled":true,"outcomes":{"semantic_hit_l3":7},"semantic_l3":{"enabled":true,"api_key":"affinity-private-fixture-v2","breaker_state":1,"skips":{"breaker_open":4},"stage1_index":{"entries":3}}}`)
		default:
			fmt.Fprint(w, "{}")
		}
	}))
	defer mock.Close()
	a := newV2TestApp(t, "")
	s := a.siteView()
	s.Model, s.Gateway, s.GatewayAdminKey = "qwen27b", mock.URL, secret
	a.mask.add(secret)
	a.setSite(s)
	service := httptest.NewServer(a.handler(true))
	defer service.Close()

	check := func(raw []byte) {
		t.Helper()
		var v monitorReply
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(secret)) || bytes.Contains(raw, []byte("unexpected-secret-label")) {
			t.Fatal("telemetry exposed credentials or unknown metric labels")
		}
		x := v.V2
		if x.KV.ConfirmedBlocks != 9 || x.KV.Connected != 1 || x.KV.Events["stored"] != 9 || x.KV.Events["removed"] != 2 || x.KV.Events["cleared"] != 1 ||
			x.PD["prefix_exempt"] != 6 || x.SLO["gold"].Ratio == nil || *x.SLO["gold"].Ratio != .75 || x.SLO["gold"].Outcomes["shed"] != 2 ||
			x.SLO["silver"].Ratio != nil || x.Tools["allowed_readonly"] != 4 || x.L3.SemanticHits != 7 || x.L3.BreakerState != 1 || x.L3.Indexed != 3 ||
			len(v.Replicas) != 1 || v.Replicas[0].SoftPD == nil || *v.Replicas[0].SoftPD != (pdState{"mixed", 224, 2}) {
			t.Fatalf("unexpected telemetry %+v, replicas %+v", x, v.Replicas)
		}
	}
	poll, err := service.Client().Get(service.URL + "/api/monitor")
	if err != nil {
		t.Fatal(err)
	}
	defer poll.Body.Close()
	raw, _ := io.ReadAll(poll.Body)
	check(raw)
	sse, err := service.Client().Get(service.URL + "/api/events?monitor=1")
	if err != nil {
		t.Fatal(err)
	}
	defer sse.Body.Close()
	lines := bufio.NewScanner(sse.Body)
	for lines.Scan() {
		if lines.Text() == "event: monitor" && lines.Scan() {
			check([]byte(strings.TrimPrefix(lines.Text(), "data: ")))
			return
		}
	}
	t.Fatalf("no monitor event: %v", lines.Err())
}

func TestV2SLOWaitsForFinalizedMetrics(t *testing.T) {
	var reads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		best := 0
		if reads.Add(1) >= 2 {
			best = 1
		}
		fmt.Fprintf(w, "# TYPE routecache_slo_requests_total counter\nroutecache_slo_requests_total{tier=\"gold\",outcome=\"met\"} 1\nroutecache_slo_requests_total{tier=\"best-effort\",outcome=\"met\"} %d\n", best)
	}))
	defer server.Close()
	a := newV2TestApp(t, "")
	s := a.siteView()
	s.Gateway = server.URL
	base, err := parseScrape([]byte("unrelated_metric 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	stats, delta := a.observeSLO(t.Context(), s, base)
	if reads.Load() < 2 || delta["gold"] != 1 || delta["best-effort"] != 1 || stats["best-effort"].Outcomes["met"] != 1 {
		t.Fatalf("did not wait for both tiers: reads %d, delta %v", reads.Load(), delta)
	}
}

func TestV2TuneGenerationAndCheckConfig(t *testing.T) {
	bin := os.Getenv("COCKPIT_TEST_GATEWAY")
	a := newV2TestApp(t, bin)
	s := a.siteView()
	s.Model = "qwen27b"
	s.Origins = []origin{{"origin-0", "http://127.0.0.1:19521"}, {"origin-1", "http://127.0.0.1:19522"}}
	s.GatewayKey, s.GatewayAdminKey, s.DirectKey = "tune-biz-secret", "tune-admin-secret", "tune-direct-secret"
	report := preflightReport{Capacity: 131072, Rows: []probeRow{
		{ID: "redis", Status: "error"}, {ID: "bge", Status: "error"}, {ID: "qwen", Status: "error"},
	}}
	doc, plan, err := a.tuneConfig(t.Context(), s, report, 16)
	if err != nil {
		t.Fatal(err)
	}
	models, _ := yamlField(doc, "models", nil)
	endpoints, _ := yamlField(models.Content[0], "endpoints", nil)
	if plan.Concurrency != 3 || plan.Knee != 16 || plan.L2 != "memory" || plan.L3 != "degraded_exact" ||
		len(endpoints.Content) != 2 || yamlString(models.Content[0], "max_context") != "32768" ||
		yamlString(doc, "cache.l2.sliding_ttl") != "false" || yamlString(doc, "cache.l3.enabled") != "false" {
		t.Fatalf("unexpected generated plan %+v", plan)
	}
	if bin == "" {
		t.Log("COCKPIT_TEST_GATEWAY absent, executable integration runs in Windows and Linux validation")
		return
	}
	j := &v2Operation{ctx: t.Context(), dir: t.TempDir()}
	verified, err := a.saveTuneConfig(j, s, report, 16)
	if err != nil {
		lines, _ := a.process.log.snapshot()
		t.Fatalf("%v: %v", err, lines)
	}
	data, err := os.ReadFile(filepath.Join(j.dir, tunedName))
	if err != nil || verified.CheckExit != 0 || verified.SHA256 != digest(data) || strings.Contains(string(data), s.DirectKey) {
		t.Fatalf("invalid config receipt: %+v, read error: %v", verified, err)
	}
}

func TestV2TheaterOrchestrationAuthAndRedaction(t *testing.T) {
	const business = "test-business-key-v2"
	var chat atomic.Int64
	seenTiers := make(chan string, 20)
	engine := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprintln(w, "unrelated_metric 1")
		case "/debug/cache":
			fmt.Fprint(w, `{"enabled":true,"semantic_l3":{"enabled":false}}`)
		case "/v1/chat/completions":
			// Ensure the fixture spans a Windows clock tick so the test
			// can verify an actually measured, positive receipt duration.
			time.Sleep(20 * time.Millisecond)
			n := chat.Add(1)
			w.Header().Set("X-Request-Id", business)
			w.Header().Set("X-Cache-Status", "MISS")
			w.Header().Set("X-Backend-Id", "origin-0")
			if n == 2 {
				w.Header().Set("X-Cache-Status", "HIT")
				w.Header().Set("X-Cache-Layer", "L1")
			}
			if tier := r.Header.Get("X-RouteCache-Tier"); tier != "" {
				seenTiers <- tier
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\n", "Bearer "+business)
			fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
		default:
			if r.Method == http.MethodPost {
				t.Error("unexpected mutation on unknown upstream")
			}
			fmt.Fprint(w, "{}")
		}
	}))
	defer engine.Close()
	a := newV2TestApp(t, "")
	s := a.siteView()
	s.Gateway, s.GatewayKey = engine.URL, business
	s.Origins = []origin{{"origin-0", "https://unconfigured.invalid"}}
	a.mask.add(business)
	a.setSite(s)
	h := a.handler(true)
	request := func(method, path, token, origin, body string, expected int) []byte {
		t.Helper()
		r := httptest.NewRequest(method, "http://127.0.0.1"+path, strings.NewReader(body))
		if token != "" {
			r.Header.Set("X-Cockpit-Admin-Token", token)
		}
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != expected {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		return w.Body.Bytes()
	}
	for path, body := range map[string]string{"/api/theater": `{"act":0}`, "/api/autotune": "{}",
		"/api/theater/cancel": "", "/api/autotune/cancel": "", "/api/autotune/some-id/apply": ""} {
		request("POST", path, "", "", body, 401)
		request("POST", path, a.adminToken, "http://different.invalid", body, 403)
	}
	request("POST", "/api/theater", a.adminToken, "", `{"act":7}`, 400)
	run := func(input string, expected []int) {
		t.Helper()
		raw := request("POST", "/api/theater", a.adminToken, "", input, 202)
		var accepted struct{ ID string }
		if json.Unmarshal(raw, &accepted) != nil || !validV2ID(theaterKind, accepted.ID) {
			t.Fatalf("invalid run ID %q", accepted.ID)
		}
		var receipt v2Receipt
		for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			raw = request("GET", "/api/theater", "", "", "", 200)
			if json.Unmarshal(raw, &receipt) == nil && receipt.State == "done" {
				break
			}
		}
		if receipt.State != "done" || len(receipt.Steps) != len(expected) {
			t.Fatalf("theater did not finish: %s", raw)
		}
		var numbers []int
		for _, step := range receipt.Steps {
			numbers = append(numbers, step.Number)
			if step.Evidence == nil || step.Elapsed <= 0 {
				t.Fatal("missing act observation")
			}
		}
		history := request("GET", "/api/theater/history/"+accepted.ID, "", "", "", 200)
		if !slices.Equal(numbers, expected) || bytes.Contains(history, []byte(business)) || bytes.Contains(raw, []byte(a.adminToken)) {
			t.Fatalf("unsafe or incomplete receipt, steps %v", numbers)
		}
	}
	run(`{"act":0}`, []int{1, 2, 3, 4, 5})
	if gold, best := <-seenTiers, <-seenTiers; gold != "gold" || best != "best-effort" {
		t.Fatalf("unexpected SLO headers %q, %q", gold, best)
	}
	run(`{"act":1}`, []int{1})
}
