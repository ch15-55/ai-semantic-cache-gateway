package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
)

type answerGuardAdapter struct {
	calls atomic.Int64
	valid atomic.Bool
}

func (a *answerGuardAdapter) Do(_ context.Context, id, _ string, _ []byte, stream bool) (*backend.Response, error) {
	a.calls.Add(1)
	answer := "我收到了这个问题。"
	if a.valid.Load() {
		answer = "面积为 2907 平方厘米。"
	}
	if !stream {
		body, _ := json.Marshal(map[string]any{"id": "guard-origin", "object": "chat.completion", "model": "m1", "choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": answer}}}})
		return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: body, EndpointID: id}, nil
	}
	body := fmt.Sprintf("data: {\"id\":\"guard-origin\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":null}]}\n\ndata: {\"id\":\"guard-origin\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":64,\"completion_tokens\":16,\"total_tokens\":80}}\n\ndata: [DONE]\n\n", answer)
	return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: io.NopCloser(strings.NewReader(body)), EndpointID: id}, nil
}

func (*answerGuardAdapter) Health(context.Context, string, string) error { return nil }

func TestAnswerGuardHTTPAndSSEAdmission(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			adapter := &answerGuardAdapter{}
			s, _, release, _ := overlapFixture(t, adapter, false, false, func(opts *cache.Options) {
				opts.Semantic.AnswerGuard = cache.SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
				opts.Semantic.ContextWindowTokens = 32768
				opts.Semantic.ChunkTokens = 2048
				opts.Semantic.Score.Threshold = .7
				opts.Semantic.Score.Margin = .06
			})
			close(release)
			invoke := func() *httptest.ResponseRecorder {
				body, _ := json.Marshal(map[string]any{"model": "m1", "messages": []map[string]string{{"role": "user", "content": "矩形长51厘米、宽57厘米，求面积，单位用平方厘米。只输出“面积为 N 平方厘米。”"}}, "temperature": 0, "max_tokens": 128, "stream": stream})
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer sk-test")
				rec := httptest.NewRecorder()
				s.handleChatCompletions(&overlapResponseWriter{rec}, req)
				if rec.Code != 200 {
					t.Fatalf("HTTP %d: %s", rec.Code, rec.Body.String())
				}
				return rec
			}
			for i := 0; i < 2; i++ {
				rec := invoke()
				if !strings.Contains(rec.Body.String(), "我收到了这个问题") || rec.Header().Get("X-Cache-Status") == "HIT" {
					t.Fatal("unproved origin was altered or reused")
				}
			}
			if adapter.calls.Load() != 2 || s.cache.Stats().Stores != 0 {
				t.Fatalf("bad output entered cache: calls=%d stats=%+v", adapter.calls.Load(), s.cache.Stats())
			}
			adapter.valid.Store(true)
			first := invoke()
			if !strings.Contains(first.Body.String(), "2907") {
				t.Fatal("valid origin changed")
			}
			second := invoke()
			if second.Header().Get("X-Cache-Status") != "HIT" || adapter.calls.Load() != 3 || !strings.Contains(second.Body.String(), "2907") {
				t.Fatalf("valid origin did not become a real cache hit: calls=%d headers=%v", adapter.calls.Load(), second.Header())
			}
			if stats := s.cache.Stats().Semantic.AnswerGuard; stats == nil || stats.AdmissionRejected < 2 || stats.MathVerified == 0 {
				t.Fatal("guard observations missing")
			}
		})
	}
}
