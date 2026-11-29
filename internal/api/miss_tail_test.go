package api

import (
	"io"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMissTailRealStreamUsageAndUnknownLengths(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}],\"usage\":{\"prompt_tokens\":4096,\"completion_tokens\":512}}\n\ndata: [DONE]\n\n")
	}))
	defer up.Close()
	cfg := testConfig()
	cfg.Metrics.MissTail = config.MissTailConfig{Enabled: true}
	cfg.Models[0].Endpoints[0].URL = up.URL
	s := New(cfg, nil, backend.NewHTTPAdapter(), routing.NewWeightedRoundRobin())
	s.EnableCache(mustTestCache(t))
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"question"}],"stream":true,"temperature":0,"max_tokens":512}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	w := httptest.NewRecorder()
	s.handleChatCompletions(w, r)
	if w.Code != 200 || s.missTail.next != 1 {
		t.Fatalf("stream did not reach MISS diagnostics: status=%d samples=%d", w.Code, s.missTail.next)
	}
	x := s.missTail.samples[0]
	if x.InputTokens != 4096 || x.OutputTokens != 512 {
		t.Fatalf("stream usage lost: %+v body=%s", x, w.Body.String())
	}
	if tokenBucket(knownTokenCount(nil, "missing", "estimate")) != "unknown" {
		t.Fatal("unknown length became a zero-length bucket")
	}
}

func TestMissTailSlowestPercentOmitsUnobservedStages(t *testing.T) {
	tail := newMissTail(8, 10*time.Second, 0.25)
	for i, ttft := range []int64{10, 20, 30, 400} {
		sample := missSample{
			OffsetMS: int64(i) * 1000, InputTokens: 100 * (i + 1), OutputTokens: 32,
			Instance: "node-1", Layer: "L3", Reason: "timeout", TTFTMS: ttft, TTFTKnown: true,
			Stages: map[string]missStage{
				"cache_query": {Observed: true, MS: float64(i), Source: "gateway_lookup"},
			},
		}
		tail.add(sample)
	}
	snap := tail.snapshot()
	if snap["samples"].(int) != 4 || snap["slow_samples"].(int) != 1 {
		t.Fatalf("sample accounting: %+v", snap)
	}
	sources := snap["stage_sources"].(map[string]map[string]int)
	if sources["client_dispatch"]["unobserved"] != 4 || sources["cache_query"]["observed"] != 4 {
		t.Fatalf("stage sources must keep real observations and leave the rest unobserved: %+v", sources)
	}
}

func TestFlowAccountKeepsClientCancelApartFromFailure(t *testing.T) {
	s := &Server{}
	s.observeFlow(map[string]any{"status": 200})
	s.observeFlow(map[string]any{"status": 429})
	s.observeFlow(map[string]any{"status": 503})
	s.observeFlow(map[string]any{"status": statusClientClosedRequest, "terminal": "client_canceled"})
	if s.flow.success.Load() != 1 || s.flow.reject429.Load() != 1 || s.flow.timeout503.Load() != 1 || s.flow.client499.Load() != 1 {
		t.Fatalf("flow counts mixed failure classes")
	}
	if s.flow.otherFail.Load() != 0 {
		t.Fatal("client cancel was counted as a backend failure")
	}
}
