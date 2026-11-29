package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestCapacityUsesPublishedTokens(t *testing.T) {
	s, err := parseScrape([]byte(`
# TYPE vllm:cache_config_info gauge
vllm:cache_config_info{model_name="x",engine="0",num_gpu_blocks="6000",block_size="16",kv_cache_size_tokens="49152"} 1
vllm:cache_config_info{model_name="x",engine="1",num_gpu_blocks="5000",block_size="16",kv_cache_size_tokens="40960"} 1
vllm:cache_config_info{model_name="other",num_gpu_blocks="1",block_size="16",kv_cache_size_tokens="16"} 1
vllm:cache_config_info{model_name="legacy",num_gpu_blocks="4096",block_size="16"} 1
# TYPE vllm:kv_cache_usage_perc gauge
vllm:kv_cache_usage_perc{model_name="ratio"} 0.75
`))
	if err != nil {
		t.Fatal(err)
	}
	if got, source := capacity(s, "x"); got != 40960 || source != "vllm:cache_config_info.kv_cache_size_tokens" {
		t.Fatalf("%d %s", got, source)
	}
	if got, source := capacity(s, "legacy"); got != 65536 || !strings.Contains(source, "估算") {
		t.Fatalf("%d %s", got, source)
	}
	if got, _ := capacity(s, "ratio"); got != 0 {
		t.Fatal("usage is not capacity")
	}
}

func TestMonitorUsesSemanticOutcomeAndWindowHistogram(t *testing.T) {
	var prior, now cacheCounters
	if err := json.Unmarshal([]byte(`{"lookups":5,"layer_hits":{"L1":1,"L2":1},"outcomes":{"semantic_hit_l3":1}}`), &prior); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"lookups":9,"layer_hits":{"L1":2,"L2":1},"outcomes":{"semantic_hit_l3":3}}`), &now); err != nil {
		t.Fatal(err)
	}
	if got := layerRate(&now, &prior); got == nil || *got != [3]float64{.25, 0, .50} {
		t.Fatalf("wrong hit rates: %v", got)
	}
	if got := layerRate(&prior, &now); got != nil {
		t.Fatalf("counter reset emitted rate: %v", got)
	}
	old := histogram{buckets: map[float64]uint64{.05: 10, .1: 11}, count: 11, sum: .25}
	next := histogram{buckets: map[float64]uint64{.05: 11, .1: 13}, count: 13, sum: .35}
	if got := deltaHistogram(next, old, .99); got == nil || *got < 98 || *got > 100 {
		t.Fatalf("unexpected percentile: %v", got)
	}
	if got := deltaHistogram(old, next, .99); got != nil {
		t.Fatalf("reset returned a percentile: %v", got)
	}
}

func TestVLLMModelListVerifies32K(t *testing.T) {
	for _, tc := range []struct {
		models string
		want   string
	}{
		{`{"data":[{"id":"site-model","max_model_len":32768}]}`, "ok"},
		{`{"data":[{"id":"site-model","max_model_len":16384}]}`, "error"},
		{`{"data":[{"id":"site-model"}]}`, "warn"},
	} {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer direct-fixture" {
				t.Error("missing Direct authorization")
			}
			_, _ = io.WriteString(w, tc.models)
		})
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "vllm:cache_config_info{model_name=\"site-model\",kv_cache_size_tokens=\"49152\"} 1\n")
		})
		server := httptest.NewServer(mux)
		a := &app{probe: server.Client()}
		site := siteSettings{topology: topology{Model: "site-model"}, DirectKey: "direct-fixture"}
		info, rows := a.inspectOrigin(t.Context(), site, origin{ID: "origin-0", URL: server.URL})
		server.Close()
		if info.Kind != "vllm" || info.Capacity != 49152 || rows[0].Status != tc.want {
			t.Fatalf("model evidence %v, origin %v", rows, info)
		}
	}
}

func TestD12RequiresCompletedStreamAndUsage(t *testing.T) {
	content := `data: {"choices":[{"index":0,"delta":{"content":"AB"}}]}`
	finish := `data: {"choices":[{"index":0,"finish_reason":"stop","delta":{}}]}`
	usage := `data: {"choices":[],"usage":{"completion_tokens":2}}`
	hit := `data: {"choices":[{"index":0,"delta":{"content":"CD"}}]}`
	testCases := []struct {
		name   string
		events []string
		ok     bool
		reason string
	}{
		{"origin", []string{content, hit, finish, usage, "data: [DONE]"}, true, "ok"},
		{"single visible chunk", []string{content, finish, usage, "data: [DONE]"}, true, "gen_ms_le_0"},
		{"missing terminal", []string{content, hit, finish, usage}, false, "missing_done"},
		{"missing usage", []string{content, hit, finish, "data: [DONE]"}, true, "completion_tokens_le_1_or_missing"},
		{"tool event", []string{content, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{}]}}]}`, finish, usage, "data: [DONE]"}, false, "reasoning_or_tools"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer fixture-key" || r.URL.Path != "/v1/chat/completions" {
					t.Error("unexpected upstream request")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				for _, e := range tc.events {
					_, _ = io.WriteString(w, e+"\r\n\r\n")
					w.(http.Flusher).Flush()
					time.Sleep(2 * time.Millisecond)
				}
			}))
			defer server.Close()
			got := upstream(context.Background(), server.Client(), server.URL, "fixture-key", []byte("{}"), true, streamCallbacks{})
			if got.OK != tc.ok || got.Reason != tc.reason || (got.TPOT != nil) != (tc.reason == "ok") {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestPairedMetricExcludesCacheAndMissingPlan(t *testing.T) {
	n100, n65, n10, n7 := 100.0, 65.0, 10.0, 7.0
	d := []observation{{ID: "a", PayloadSHA: "same-a", Sequence: 0, streamSample: streamSample{OK: true, TPOT: &n10}},
		{ID: "b", PayloadSHA: "same-b", Sequence: 1, streamSample: streamSample{OK: true, TPOT: &n10}}}
	g := []observation{{ID: "a", PayloadSHA: "same-a", Sequence: 0, streamSample: streamSample{OK: true, TPOT: &n7, chatHeaders: chatHeaders{BackendID: "node", CacheStatus: "MISS"}}},
		{ID: "b", PayloadSHA: "same-b", Sequence: 1, streamSample: streamSample{OK: true, chatHeaders: chatHeaders{CacheStatus: "HIT", CacheLayer: "L1"}}}}
	dm := armSummary{Offered: 2, Planned: 2, TTFT: distribution{N: 2, P99: &n100}}
	gm := armSummary{Offered: 2, Planned: 2, TTFT: distribution{N: 2, P99: &n65}}
	c := compareArms(d, g, dm, gm, true)
	if !c.Excellent || c.PairedOriginSamples != 1 || *c.TPOTGain != 30 || *c.TTFTGain != 35 {
		t.Fatalf("%+v", c)
	}
	gm.Planned = 3
	if c := compareArms(d, g, dm, gm, true); c.Eligible || c.Excellent {
		t.Fatal("incomplete plan qualified")
	}
	g[1].PayloadSHA = "changed"
	if c := compareArms(d, g, dm, gm, true); c.SameInputs || c.Excellent {
		t.Fatal("changed workload qualified")
	}
}

func TestCredentialsScrubbedAcrossLogsYAMLAndStream(t *testing.T) {
	const key = "fixture-plaintext-982"
	const password = "literal-db-password-732"
	m := &redactor{}
	m.add(key)
	doc, err := parseYAML([]byte("auth:\n  api_keys: [literal-db-password-732]\nother: fixture-plaintext-982\n"))
	if err != nil {
		t.Fatal(err)
	}
	m.config(doc, false)
	m.config(doc, true)
	b, err := yaml.Marshal(doc)
	if err != nil || strings.Contains(string(b), key) || strings.Contains(string(b), password) {
		t.Fatalf("unsafe YAML: %v", err)
	}
	r := lineRing{mask: m}
	r.add("stdout", `{"request_id":"req","meta":{"authorization":"other-token"},"msg":"fixture-plaintext-982 literal-db-password-732"}`)
	lines, _ := r.snapshot()
	if got := lines[0].Text; strings.Contains(got, key) || strings.Contains(got, password) || strings.Contains(got, "other-token") || jsonString([]byte(got), "request_id") != "req" {
		t.Fatal("log scrub failed")
	}
	if got := m.answer("answer "+key[:12], false); got != "answer " {
		t.Fatalf("partial key was emitted")
	}
	if got := m.answer("answer "+key, true); got != "answer "+masked {
		t.Fatalf("key wasn't redacted")
	}
}

func TestFrozenPhasePlanning(t *testing.T) {
	rows := []trialRequest{{AtMS: 100}, {AtMS: 150}, {AtMS: 1199}}
	p := newBenchmarkInput()
	p.UseTraceTiming = true
	if n := plannedRows(p, time.Second, rows); n != 2 {
		t.Fatalf("planned %d", n)
	}
	p.UseTraceTiming = false
	p.Rate = 1.5
	if n := plannedRows(p, time.Second, rows); n != 2 {
		t.Fatalf("planned %d", n)
	}
	p.Mode = "closed"
	if n := plannedRows(p, time.Second, rows); n != 3 {
		t.Fatalf("planned %d", n)
	}
}
