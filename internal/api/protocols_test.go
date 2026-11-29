package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/routing"
)

const protocolFixtureCompletion = `{"id":"test","object":"chat.completion","model":"backend-m1","created":7,"choices":[{"index":0,"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}}`

func TestV34ProtocolAdaptersShareChatEntry(t *testing.T) {
	cfg := testConfig()
	cfg.Server.Protocols.OpenAIResponses = true
	cfg.Server.Protocols.AnthropicMessages = true
	calls := 0
	adapter := pdTestAdapter(func(_ context.Context, _ string, body []byte, stream bool) (*backend.Response, error) {
		calls++
		for _, want := range []string{`"model":"backend-m1"`, `"max_tokens":9`, `"role":"user"`} {
			if !strings.Contains(string(body), want) {
				t.Errorf("translated payload lacks %s: %s", want, body)
			}
		}
		reply := &backend.Response{StatusCode: 200, Body: []byte(protocolFixtureCompletion), Header: make(http.Header)}
		if stream {
			reply.Header.Set("Content-Type", "text/event-stream")
			reply.Stream = io.NopCloser(strings.NewReader(ppuVLLMStream("stop", "null", "[]")))
		}
		return reply, nil
	})
	s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
	orch, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(orch)
	s.EnableMetrics(metrics.New())
	handler := s.Handler()

	for _, tc := range []struct {
		path, request, auth, expected, terminal string
	}{
		{"/v1/responses", `{"model":"m1","instructions":"system","input":"prompt-one","max_output_tokens":9,"temperature":0,"stream":%t}`,
			"Authorization", `"object":"response"`, "response.completed"},
		{"/v1/messages", `{"model":"m1","system":[{"type":"text","text":"system"}],"messages":[{"role":"user","content":"prompt-two"}],"max_tokens":9,"temperature":0,"stream":%t}`,
			"x-api-key", `"type":"message"`, "message_stop"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			for _, stream := range []bool{true, false} {
				for _, status := range []string{"MISS", "HIT"} {
					// Separate cache keys per stream shape to exercise the cold path of each.
					body := fmt.Sprintf(tc.request, stream)
					if stream {
						body = strings.Replace(body, "prompt-", "stream-prompt-", 1)
					}
					request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(body))
					request.Header.Set("Content-Type", "application/json")
					key := "sk-test"
					if tc.auth == "Authorization" {
						key = "Bearer " + key
					}
					request.Header.Set(tc.auth, key)
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, request)
					if w.Code != 200 || w.Header().Get("X-Cache-Status") != status || !strings.Contains(w.Body.String(), tc.expected) {
						t.Fatalf("status=%d headers=%v body=%s", w.Code, w.Header(), w.Body)
					}
					if stream && !strings.Contains(w.Body.String(), "event: "+tc.terminal+"\n") {
						t.Fatalf("missing native terminal: %s", w.Body)
					}
					if status == "HIT" && w.Header().Get("X-Cache-Layer") == "" {
						t.Fatal("exact-cache layer lost")
					}
				}
			}
		})
	}
	if calls != 4 {
		t.Fatalf("origin calls=%d, want one per cold shape", calls)
	}
	for _, path := range []string{"/v1/responses", "/v1/messages", "/v1/tools/cache/lookup", "/v1/tools/cache/store"} {
		w := httptest.NewRecorder()
		testServer(testConfig()).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
		if w.Code != 404 {
			t.Fatalf("default path %s returned %d", path, w.Code)
		}
	}
}

func TestV34ProtocolInputBlocksAndToolMapping(t *testing.T) {
	for _, tc := range []struct {
		protocol inferenceProtocol
		request  string
		want     []string
	}{
		{protocolResponses, `{"model":"m1","input":{"role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_image","image_url":"https://image.example/a","detail":"low"}]},"tools":[{"type":"function","name":"get","parameters":{"type":"object"},"x-read-only":true}],"tool_choice":{"type":"function","name":"get"},"reasoning":{"effort":"medium"}}`,
			[]string{`"reasoning_effort":"medium"`, `"url":"https://image.example/a"`, `"detail":"low"`, `"x-read-only":true`, `"tool_choice":{"function":{"name":"get"},"type":"function"}`}},
		{protocolAnthropic, `{"model":"m1","max_tokens":8,"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call1","name":"get","input":{"a":1}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call1","content":"result"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YQ=="}}]}]}`,
			[]string{`"role":"tool","content":"result","tool_call_id":"call1"`, `"url":"data:image/png;base64,YQ=="`, `"tool_calls"`}},
	} {
		body, _, err := decodeProtocolRequest(tc.protocol, []byte(tc.request))
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range tc.want {
			if !strings.Contains(string(body), want) {
				t.Errorf("%q missing in %s", want, body)
			}
		}
	}
}

func TestV34ProtocolStreamToolAndBrokenTerminal(t *testing.T) {
	for _, protocol := range []inferenceProtocol{protocolResponses, protocolAnthropic} {
		for _, complete := range []bool{false, true} {
			w := httptest.NewRecorder()
			p := newProtocolWriter(w, protocol)
			w.Header().Set("Content-Type", "text/event-stream")
			frames := [][]byte{
				backendFormatSSE([]byte(`{"id":"x","model":"m1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"lookup","arguments":"{"}}]},"finish_reason":null}]}`)),
				backendFormatSSE([]byte(`{"id":"x","model":"m1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"a\":1}"}}]},"finish_reason":"tool_calls"}]}`)),
			}
			if complete {
				frames = append(frames, backendFormatSSE([]byte("[DONE]")))
			}
			for _, frame := range frames {
				for _, part := range [][]byte{frame[:3], frame[3:]} {
					if _, err := p.Write(part); err != nil {
						t.Fatal(err)
					}
				}
			}
			p.finish(nil)
			out := w.Body.String()
			if strings.Contains(out, "event: error\n") == complete {
				t.Fatalf("complete=%v, output=%s", complete, out)
			}
			if complete && (!strings.Contains(out, "call_x") || !strings.Contains(out, "lookup")) {
				t.Fatalf("tool call missing: %s", out)
			}
			for _, line := range strings.Split(out, "\n") {
				if raw, ok := strings.CutPrefix(line, "data: "); ok && !json.Valid([]byte(raw)) {
					t.Fatalf("invalid SSE payload: %s", raw)
				}
			}
		}
	}
}
