package api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/routing"
)

func ppuVLLMStream(finish, reasoning, tools string) string {
	return "data: " + `{"id":"cmpl-vllm","object":"chat.completion.chunk","created":10,"model":"m1","kv_transfer_params":null,"prompt_logprobs":null,"prompt_text":null,"prompt_token_ids":null,"choices":[{"index":0,"delta":{"role":"assistant","content":"","reasoning_content":null,"reasoning":"","tool_calls":[],"function_call":null,"refusal":null,"audio":null},"finish_reason":null}]}` + "\n\n" +
		"data: " + fmt.Sprintf(`{"id":"cmpl-vllm","object":"chat.completion.chunk","created":10,"model":"m1","choices":[{"index":0,"delta":{"role":null,"content":"plain completed answer","reasoning_content":%s,"tool_calls":%s,"refusal":null},"finish_reason":null,"token_ids":[37]}]}`, reasoning, tools) + "\n\n" +
		"data: " + fmt.Sprintf(`{"id":"cmpl-vllm","object":"chat.completion.chunk","created":10,"model":"m1","choices":[{"index":0,"delta":{},"finish_reason":%q,"stop_reason":151645,"matched_stop":"<|im_end|>","token_ids":[151645]}]}`, finish) + "\n\n" +
		"data: " + `{"id":"cmpl-vllm","object":"chat.completion.chunk","model":"m1","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2,"total_tokens":14},"metadata":{"backend":"vllm"}}` + "\n\n" +
		"data: [DONE]\n\n"
}

func TestPPUVLLMStreamingCache(t *testing.T) {
	for _, tc := range []struct {
		name, finish, reasoning, tools string
		allowLength, cacheable         bool
	}{
		{"standard empty fields", "stop", "null", "[]", false, true},
		{"nonempty reasoning", "stop", `"let me think"`, "[]", true, false},
		{"nonempty tools", "stop", "null", `[{"id":"call-1","type":"function"}]`, true, false},
		{"length disabled", "length", "null", "[]", false, false},
		{"length enabled", "length", "null", "[]", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := ppuVLLMStream(tc.finish, tc.reasoning, tc.tools)
			collector := newStreamCollector(0)
			collector.allowLengthFinishReason = tc.allowLength
			collector.Write([]byte(body))
			extracted := collector.ExtractChatCompletion(true)
			if (extracted != nil) != tc.cacheable {
				t.Fatalf("guarded extraction got %s, cacheable=%t", extracted, tc.cacheable)
			}
			var calls atomic.Int64
			adapter := engineeringAdapter(func(context.Context, string) (*backend.Response, error) {
				calls.Add(1)
				return &backend.Response{
					StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
					Stream: io.NopCloser(strings.NewReader(body)),
				}, nil
			})
			s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			opts := cache.DefaultOptions()
			opts.StrictCompletion = true
			opts.AllowLengthFinishReason = tc.allowLength
			orch, err := cache.New(opts)
			if err != nil {
				t.Fatal(err)
			}
			s.EnableCache(orch)
			s.cfg.Load().Cache.Singleflight.DeliveryMode = "live_fanout"
			request := strings.TrimSuffix(engineeringStreamRequest, "}") + `,"max_tokens":2}`
			first := doChat(t, s, request)
			second := doChat(t, s, request)
			if first.Code != http.StatusOK || second.Code != http.StatusOK {
				t.Fatalf("upstream delivery failed: %d/%d", first.Code, second.Code)
			}
			stats := orch.Stats()
			if !tc.cacheable {
				if stats.Stores != 0 || calls.Load() != 2 || second.Header().Get("X-Cache-Status") != "MISS" {
					t.Fatalf("unsafe stream was reused: stores=%d calls=%d headers=%v", stats.Stores, calls.Load(), second.Header())
				}
				return
			}
			layer := second.Header().Get("X-Cache-Layer")
			if stats.Stores != 1 || calls.Load() != 1 || second.Header().Get("X-Cache-Status") != "HIT" ||
				(layer != "L1" && layer != "L2") || !strings.Contains(second.Body.String(), `"finish_reason":"`+tc.finish+`"`) ||
				!strings.Contains(second.Body.String(), `"completion_tokens":2`) {
				t.Fatalf("exact replay failed: headers=%v body=%s stores=%d calls=%d", second.Header(), second.Body.String(), stats.Stores, calls.Load())
			}
			assertOneTerminalSSE(t, second.Body.String(), "\n")
			if tc.finish == "length" {
				distinct := doChat(t, s, strings.Replace(request, `"max_tokens":2`, `"max_tokens":3`, 1))
				if distinct.Header().Get("X-Cache-Status") != "MISS" || calls.Load() != 2 {
					t.Fatal("different max_tokens reused the truncated answer")
				}
			}
		})
	}
}

func TestPPUSSELengthStillNeedsSafeTerminalEnvelope(t *testing.T) {
	base := ppuVLLMStream("length", "null", "[]")
	for _, raw := range []string{
		strings.TrimSuffix(base, "data: [DONE]\n\n"),
		strings.Replace(base, `"kv_transfer_params":null`, `"error":{"message":"failed"}`, 1),
		strings.Replace(base, `"prompt_token_ids":null`, `"prompt_token_ids":[151645]`, 1),
		strings.Replace(base, "plain completed answer", "", 1),
	} {
		collector := newStreamCollector(0)
		collector.allowLengthFinishReason = true
		collector.Write([]byte(raw))
		if got := collector.ExtractChatCompletion(true); got != nil {
			t.Fatalf("unsafe length stream admitted: %s", got)
		}
	}
}
