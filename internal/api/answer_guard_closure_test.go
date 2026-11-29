package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
)

// Development fixture only: the ordinary HTTP adapter still performs all
// protocol parsing; this wrapper directs both registered endpoints to it.
type closureHTTPAdapter struct {
	backend.Adapter
	url string
}

func (a closureHTTPAdapter) Do(ctx context.Context, id, _ string, body []byte, stream bool) (*backend.Response, error) {
	return a.Adapter.Do(ctx, id, a.url, body, stream)
}

const closureQuestion = "矩形长51厘米、宽57厘米，求面积，单位用平方厘米。只输出“面积为 N 平方厘米。”"
const closureAnswer = "面积为 2907 平方厘米。"

func closureJSON(answer, finish string) string {
	value, _ := json.Marshal(map[string]any{"id": "development-origin", "object": "chat.completion", "model": "m1", "choices": []any{map[string]any{"index": 0, "finish_reason": finish, "message": map[string]any{"role": "assistant", "content": answer}}}})
	return string(value)
}

func closureContent(answer string) string {
	return fmt.Sprintf("data: {\"id\":\"development-origin\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":null}]}\n\n", answer)
}

func closureFinish(reason string) string {
	return fmt.Sprintf("data: {\"id\":\"development-origin\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":%q}]}\n\n", reason)
}

const closureDone = "data: [DONE]\n\n"

func closureServer(t *testing.T, origin http.Handler, semanticHit bool) (*Server, *httptest.Server) {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// net/http starts its disconnect watcher after the request body is
		// consumed. Match a real inference endpoint before awaiting cancellation.
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		origin.ServeHTTP(w, r)
	}))
	t.Cleanup(upstream.Close)
	s, _, release, _ := overlapFixture(t, closureHTTPAdapter{backend.NewHTTPAdapterWithTimeout(time.Second), upstream.URL}, false, semanticHit, func(opts *cache.Options) {
		opts.Semantic.AnswerGuard = cache.SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
		opts.Semantic.ContextWindowTokens, opts.Semantic.ChunkTokens = 32768, 2048
		opts.Semantic.Score.Threshold, opts.Semantic.Score.Margin = .7, .06
	})
	close(release)
	gateway := httptest.NewServer(http.HandlerFunc(s.handleChatCompletions))
	t.Cleanup(gateway.Close)
	return s, gateway
}

func closureInvoke(t *testing.T, gateway *httptest.Server, question string, stream bool) (int, http.Header, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"model": "m1", "messages": []map[string]string{{"role": "user", "content": question}}, "temperature": 0, "max_tokens": 128, "stream": stream})
	req, _ := http.NewRequest(http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	resp, err := gateway.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	value, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(value)
}

func TestAnswerClosureSSEUnprovedEnvelope(t *testing.T) {
	content, finish := closureContent(closureAnswer), closureFinish("stop")
	for _, test := range []struct {
		name, wire string
		status     int
	}{
		{"missing_finish", content + closureDone, 200},
		{"error_then_done", content + "data: {\"error\":{\"message\":\"generation failed\"}}\n\n" + closureDone, 200},
		{"error_after_stop", content + finish + "data: {\"error\":{\"message\":\"generation failed\"}}\n\n" + closureDone, 200},
		{"malformed_event", content + "data: {broken-json\n\n" + finish + closureDone, 200},
		{"length_finish", content + closureFinish("length") + closureDone, 200},
		{"length_then_stop", content + closureFinish("length") + finish + closureDone, 200},
		{"tool_then_stop", strings.Replace(content, "\"role\":\"assistant\"", "\"role\":\"assistant\",\"tool_calls\":[{\"id\":\"call\"}]", 1) + finish + closureDone, 200},
		{"wrong_role", strings.Replace(content, "\"role\":\"assistant\"", "\"role\":\"user\"", 1) + finish + closureDone, 200},
		{"wrong_index", strings.Replace(content+finish, "\"index\":0", "\"index\":1", -1) + closureDone, 200},
		{"content_after_finish", finish + content + closureDone, 200},
		{"extra_choice", strings.Replace(content, "\"choices\":[", "\"choices\":[{\"index\":1,\"delta\":{},\"finish_reason\":null},", 1) + finish + closureDone, 200},
		{"duplicate_content", strings.Replace(content, "\"role\":\"assistant\"", "\"role\":\"assistant\",\"content\":\"contradictory\"", 1) + finish + closureDone, 200},
		{"missing_done", content + finish, 200},
		{"http_500", content + finish + closureDone, 500},
		{"http_403", content + finish + closureDone, 403},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.wire)
			}), false)
			for i := 0; i < 2; i++ {
				_, h, value := closureInvoke(t, gateway, closureQuestion, true)
				if h.Get("X-Cache-Status") == "HIT" || h.Get("X-Cache-Status") == "MERGED" {
					t.Errorf("unproved origin replayed: %v", h)
				}
				if !strings.Contains(value, closureAnswer) {
					t.Error("origin content was changed")
				}
			}
			if calls.Load() != 2 || s.cache.Stats().Stores != 0 {
				t.Fatalf("unproved SSE entered cache: calls=%d stats=%+v", calls.Load(), s.cache.Stats())
			}
		})
	}
}

func TestAnswerClosureHTTPUnprovedEnvelope(t *testing.T) {
	good := closureJSON(closureAnswer, "stop")
	for _, test := range []struct {
		name, wire string
		status     int
	}{
		{"wrong_math", closureJSON("面积为 2908 平方厘米。", "stop"), 200},
		{"wrong_unit", closureJSON("面积为 2907 平方米。", "stop"), 200},
		{"wrong_contract", closureJSON("答案是2907平方厘米", "stop"), 200},
		{"length", closureJSON(closureAnswer, "length"), 200},
		{"empty_finish", closureJSON(closureAnswer, ""), 200},
		{"http_error", good, 500},
		{"error_envelope", "{\"error\":{\"message\":\"failure\"}}", 200},
		{"malformed_json", good[:len(good)-1], 200},
		{"duplicate_field", strings.Replace(good, "\"object\":", "\"object\":\"contradictory\",\"object\":", 1), 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.wire)
			}), false)
			for i := 0; i < 2; i++ {
				_, h, value := closureInvoke(t, gateway, closureQuestion, false)
				if h.Get("X-Cache-Status") == "HIT" || h.Get("X-Cache-Status") == "MERGED" {
					t.Error("unproved HTTP origin replayed")
				}
				if test.status == 200 && value != test.wire {
					t.Error("origin response was changed")
				}
			}
			if calls.Load() != 2 || s.cache.Stats().Stores != 0 {
				t.Fatalf("unproved HTTP entered cache: calls=%d stores=%d", calls.Load(), s.cache.Stats().Stores)
			}
		})
	}
}

func TestAnswerClosureOriginalLearningChain(t *testing.T) {
	raw, err := os.ReadFile("../cache/testdata/answer_guard_counterexample.json")
	if err != nil {
		t.Fatal(err)
	}
	var sample struct{ SourceQuestion, TargetQuestion, BadAnswer, GoldAnswer string }
	if err = json.Unmarshal(raw, &sample); err != nil {
		t.Fatal(err)
	}
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			var valid atomic.Bool
			var calls atomic.Int64
			s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				answer := sample.BadAnswer
				if valid.Load() {
					answer = sample.GoldAnswer
				}
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, closureContent(answer)+closureFinish("stop")+closureDone)
				} else {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, closureJSON(answer, "stop"))
				}
			}), true)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); s.cache.RunSemantic(ctx) }()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("semantic worker did not join")
				}
			})
			for _, q := range []string{sample.SourceQuestion, sample.TargetQuestion} {
				_, h, value := closureInvoke(t, gateway, q, stream)
				if h.Get("X-Cache-Status") == "HIT" || !strings.Contains(value, "这是用于压测") {
					t.Fatal("original bad origin changed or reused")
				}
			}
			if calls.Load() != 2 || s.cache.Stats().Stores != 0 {
				t.Fatal("historical bad answer learned")
			}
			valid.Store(true)
			_, _, value := closureInvoke(t, gateway, sample.SourceQuestion, stream)
			if !strings.Contains(value, sample.GoldAnswer) {
				t.Fatal("legitimate origin changed")
			}
			deadline := time.Now().Add(3 * time.Second)
			for s.cache.Stats().Semantic.Stores == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if s.cache.Stats().Semantic.Stores == 0 {
				t.Fatal("valid source not profiled")
			}
			_, h, value := closureInvoke(t, gateway, sample.TargetQuestion, stream)
			if h.Get("X-Cache-Status") != "HIT" || h.Get("X-Cache-Layer") != "L3" || calls.Load() != 3 || !strings.Contains(value, sample.GoldAnswer) {
				t.Fatalf("rewritten request did not hit learned L3: calls=%d headers=%v body=%s", calls.Load(), h, value)
			}
			_, h, _ = closureInvoke(t, gateway, strings.Replace(sample.TargetQuestion, "长 57", "长 58", 1), stream)
			if h.Get("X-Cache-Status") == "HIT" || calls.Load() != 4 {
				t.Fatal("different numeric task reused answer")
			}
		})
	}
}

func TestAnswerClosureLegitimateSSE(t *testing.T) {
	content, finish := closureContent(closureAnswer), closureFinish("stop")
	for _, test := range []struct{ name, wire string }{
		{"ordinary", content + finish + closureDone},
		{"finish_only", content + strings.Replace(finish, "\"delta\":{},", "", 1) + closureDone},
		{"no_space", strings.ReplaceAll(content+finish+closureDone, "data: ", "data:")},
		{"crlf", strings.ReplaceAll(content+finish+closureDone, "\n", "\r\n")},
		{"multiline", strings.Replace(content, "\"choices\":", "\ndata: \"choices\":", 1) + finish + closureDone},
		{"keepalive_usage", ": keepalive\n\nevent: message\nid: transport-id\n" + content + finish + "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":64,\"completion_tokens\":16,\"total_tokens\":80}}\n\n" + closureDone},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, test.wire)
			}), false)
			for i := 0; i < 3; i++ {
				status, h, value := closureInvoke(t, gateway, closureQuestion, true)
				if status != 200 || !strings.Contains(value, closureAnswer) || !strings.Contains(value, "[DONE]") {
					t.Fatalf("valid SSE changed: status=%d body=%s", status, value)
				}
				if i > 0 && h.Get("X-Cache-Status") != "HIT" {
					t.Fatalf("valid SSE not repeatedly cached: %v", h)
				}
			}
			if calls.Load() != 1 || s.cache.Stats().Stores == 0 {
				t.Fatal("legitimate SSE lost admission")
			}
		})
	}
}

func TestAnswerClosureCancellation(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			entered, released := make(chan struct{}), make(chan struct{})
			var calls atomic.Int64
			s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprint(w, closureContent(closureAnswer))
						w.(http.Flusher).Flush()
					}
					close(entered)
					<-r.Context().Done()
					close(released)
					return
				}
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, closureContent(closureAnswer)+closureFinish("stop")+closureDone)
				} else {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, closureJSON(closureAnswer, "stop"))
				}
			}), false)
			body, _ := json.Marshal(map[string]any{"model": "m1", "messages": []map[string]string{{"role": "user", "content": closureQuestion}}, "temperature": 0, "max_tokens": 128, "stream": stream})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(string(body)))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer sk-test")
			clientDone := make(chan struct{})
			go func() {
				defer close(clientDone)
				if resp, err := gateway.Client().Do(req); err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("origin not entered")
			}
			cancel()
			select {
			case <-released:
			case <-time.After(2 * time.Second):
				t.Fatal("origin cancellation not propagated")
			}
			select {
			case <-clientDone:
			case <-time.After(2 * time.Second):
				t.Fatal("client not joined")
			}
			if s.cache.Stats().Stores != 0 {
				t.Fatal("cancelled response entered cache")
			}
			_, h, _ := closureInvoke(t, gateway, closureQuestion, stream)
			if h.Get("X-Cache-Status") == "HIT" || calls.Load() != 2 {
				t.Fatal("cancelled result replayed")
			}
			_, h, _ = closureInvoke(t, gateway, closureQuestion, stream)
			if h.Get("X-Cache-Status") != "HIT" || calls.Load() != 2 {
				t.Fatal("valid recovery did not hit")
			}
		})
	}
}

func TestAnswerClosureCompleteReplayWaiter(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, valid := range []bool{false, true} {
			t.Run(fmt.Sprintf("stream=%v/valid=%v", stream, valid), func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				var releaseOnce sync.Once
				releaseOrigin := func() { releaseOnce.Do(func() { close(release) }) }
				s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(entered)
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprint(w, closureContent(closureAnswer))
						if valid {
							fmt.Fprint(w, closureFinish("stop"))
						}
						fmt.Fprint(w, closureDone)
					} else {
						w.Header().Set("Content-Type", "application/json")
						answer := closureAnswer
						if !valid {
							answer = "面积为 2908 平方厘米。"
						}
						fmt.Fprint(w, closureJSON(answer, "stop"))
					}
				}), false)
				t.Cleanup(releaseOrigin)
				body, _ := json.Marshal(map[string]any{"model": "m1", "messages": []map[string]string{{"role": "user", "content": closureQuestion}}, "temperature": 0, "max_tokens": 128, "stream": stream})
				var parsed chatRequest
				if err := json.Unmarshal(body, &parsed); err != nil {
					t.Fatal(err)
				}
				r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("Authorization", "Bearer sk-test")
				exact, err := s.buildLookup("m1", &s.cfg.Load().Models[0], body, parsed, r)
				if err != nil || !exact.Cacheable {
					t.Fatalf("fixture lookup: %+v %v", exact, err)
				}
				t.Cleanup(func() { forgetNormalizedMessages(body) })
				leaderDone := make(chan struct{})
				go func() { defer close(leaderDone); closureInvoke(t, gateway, closureQuestion, stream) }()
				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					t.Fatal("leader not entered")
				}
				waiterDone := make(chan cache.JoinResult, 1)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				go func() { result, _ := s.cache.Join(ctx, exact.Key, true, exact.Input); waiterDone <- result }()
				select {
				case result := <-waiterDone:
					t.Fatalf("waiter not blocked on leader: %+v", result)
				case <-time.After(10 * time.Millisecond):
				}
				releaseOrigin()
				select {
				case result := <-waiterDone:
					if valid && (result.Entry == nil || !strings.Contains(string(result.Entry.Value), closureAnswer)) {
						t.Fatalf("valid complete replay lost: %+v", result)
					}
					if !valid && result.Entry != nil {
						t.Fatal("unproved origin published to complete-replay waiter")
					}
				case <-ctx.Done():
					t.Fatal("waiter not released")
				}
				select {
				case <-leaderDone:
				case <-ctx.Done():
					t.Fatal("leader not joined")
				}
				if !valid && s.cache.Stats().Stores != 0 {
					t.Fatal("failed leader stored")
				}
			})
		}
	}
}
