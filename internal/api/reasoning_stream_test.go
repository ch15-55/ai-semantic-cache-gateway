package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/routing"
)

func TestV34ReasoningReplayAndTrailers(t *testing.T) {
	for _, globalStrip := range []bool{false, true} {
		cfg := testConfig()
		cfg.Metrics.ReasoningTTFTEnabled = true
		cfg.Cache.ReasoningStripOnReplay = globalStrip
		calls := 0
		wire := ppuVLLMStream("stop", `"thinking"`, "[]")
		adapter := pdTestAdapter(func(context.Context, string, []byte, bool) (*backend.Response, error) {
			calls++
			return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: io.NopCloser(strings.NewReader(wire))}, nil
		})
		s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
		opts := cache.DefaultOptions()
		opts.StrictCompletion, opts.ReasoningCompletion = true, true
		orch, err := cache.New(opts)
		if err != nil {
			t.Fatal(err)
		}
		s.EnableCache(orch)
		h := s.Handler()
		request := func(include string, stream bool) *httptest.ResponseRecorder {
			body := `{"model":"m1","temperature":0,"messages":[{"role":"user","content":"reasoning test"}],"stream":`
			if stream {
				body += `true,"stream_options":{"include_usage":true}}`
			} else {
				body += `false}`
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer sk-test")
			r.Header.Set("X-RouteCache-Include-Reasoning", include)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			return w
		}
		cold := request("false", true)
		trailers := cold.Result().Trailer
		if !strings.Contains(cold.Body.String(), "thinking") || trailers.Get(reasoningTTFTHeader) == "" || trailers.Get(contentTTFTHeader) == "" {
			t.Fatalf("missing live tracks/timing: %v %s", trailers, cold.Body)
		}
		for _, item := range []struct {
			include          string
			stream, stripped bool
		}{
			{"false", true, true}, {"false", false, true}, {"", true, globalStrip}, {"", false, globalStrip},
		} {
			w := request(item.include, item.stream)
			out := w.Body.String()
			if w.Code != 200 || w.Header().Get("X-Cache-Status") != "HIT" || strings.Contains(out, "thinking") == item.stripped ||
				!strings.Contains(out, "plain completed answer") || !strings.Contains(out, `"completion_tokens":2`) {
				t.Fatalf("globalStrip=%t case=%v headers=%v body=%s", globalStrip, item, w.Header(), out)
			}
			if item.stream {
				assertOneTerminalSSE(t, out, "\n")
			}
		}
		if calls != 1 {
			t.Fatalf("replay reached upstream %d times", calls-1)
		}
	}
}
