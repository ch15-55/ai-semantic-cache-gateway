package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

const cascadeAnswerJSON = `{"id":"strong-id","object":"chat.completion","model":"deployed-large","choices":[{"index":0,"message":{"role":"assistant","content":"Paris is the capital of France."},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":6}}`

func cascadeTestServer(t *testing.T, origin http.HandlerFunc, edit func(*config.Config)) *Server {
	t.Helper()
	upstream := httptest.NewServer(origin)
	t.Cleanup(upstream.Close)
	rule := config.DefaultCascadeRule()
	rule.EntryModel, rule.FastModel, rule.StrongModel = "auto", "small", "large"
	rule.FastCostPer1KTokens, rule.StrongCostPer1KTokens = .2, 1
	cfg := &config.Config{Models: []config.ModelConfig{
		{Name: "small", BackendModel: "deployed-small", MaxContext: 8192, Endpoints: []config.EndpointConfig{{ID: "fast", URL: upstream.URL}}},
		{Name: "large", BackendModel: "deployed-large", MaxContext: 8192, Endpoints: []config.EndpointConfig{{ID: "strong", URL: upstream.URL}}},
	}}
	cfg.Auth.AllowAnonymous = true
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.Routing.Cascade = config.CascadeConfig{Enabled: true, Rules: []config.CascadeRule{rule}}
	if edit != nil {
		edit(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	reg := registry.New(cfg, registry.Options{})
	settings := routing.DefaultConfig()
	settings.MaxConcurrencyPerInstance = 1
	settings.Queue.Enabled = false
	sched, err := routing.NewScheduler(settings, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Close)
	o := cache.DefaultOptions()
	o.L1Admission.Enabled = false
	o.AllowLengthFinishReason = true
	storage, err := cache.New(o)
	if err != nil {
		t.Fatal(err)
	}
	s := New(cfg, nil, backend.NewHTTPAdapter(), routing.NewWeightedRoundRobin())
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 100, SuccessThreshold: 2})
	s.EnableCache(storage)
	s.EnableMetrics(metrics.New())
	return s
}

func cascadeRequestBody(stream bool) string {
	return fmt.Sprintf(`{"model":"auto","messages":[{"role":"user","content":"What is the capital of France?"}],"temperature":0,"stream":%t}`, stream)
}

func serveCascade(s *Server, stream bool, override string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(cascadeRequestBody(stream)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-RouteCache-Cascade", override)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	return w
}

func cascadeSSE(w http.ResponseWriter, text, finish string) {
	w.Header().Set("Content-Type", "text/event-stream")
	for _, data := range []string{
		`{"id":"x","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
		fmt.Sprintf(`{"id":"x","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":%q}}]}`, text),
		fmt.Sprintf(`{"id":"x","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":%q}]}`, finish),
		`{"id":"x","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":6}}`,
		`[DONE]`,
	} {
		fmt.Fprintf(w, "data: %s\n\n", data)
	}
}

func TestCascadeEscalationReleasesAndCachesOnlyStrong(t *testing.T) {
	for _, tc := range []struct {
		name, text, finish, reason string
		stream                     bool
	}{
		{"refused JSON", "我无法确定。", "stop", cascadeRefusal, false},
		{"empty JSON", "  ", "stop", cascadeEmpty, false},
		{"invalid JSON", "", "", cascadeUpstreamError, false},
		{"5xx", "", "503", cascadeUpstreamError, false},
		{"refused SSE", "I cannot answer.", "stop", cascadeRefusal, true},
		{"truncated SSE", "partial words", "length", cascadeTruncated, true},
		{"no body before timeout", "", "timeout", cascadeUpstreamError, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fast, strong atomic.Int32
			var s *Server
			s = cascadeTestServer(t, func(w http.ResponseWriter, req *http.Request) {
				var body struct{ Model string }
				if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				switch body.Model {
				case "deployed-small":
					fast.Add(1)
					switch {
					case tc.finish == "503":
						http.Error(w, "fast failed", http.StatusServiceUnavailable)
					case tc.finish == "timeout":
						w.Header().Set("Content-Type", "text/event-stream")
						w.(http.Flusher).Flush()
						<-req.Context().Done()
					case tc.stream:
						cascadeSSE(w, tc.text, tc.finish)
					case tc.finish == "":
						fmt.Fprint(w, "{invalid")
					default:
						fmt.Fprintf(w, `{"choices":[{"message":{"content":%q},"finish_reason":%q}]}`, tc.text, tc.finish)
					}
				case "deployed-large":
					strong.Add(1)
					inst := s.reg.Get("fast")
					if inst.InFlight() != 0 || inst.LiveWorkSnapshot().Concurrency != 0 {
						t.Error("strong was dispatched before the fast work was released")
					}
					if _, _, lease, err := s.sched.Pick("small", []byte(cascadeRequestBody(false))); err != nil {
						t.Errorf("fast reservation still held: %v", err)
					} else {
						lease.Cancel()
					}
					if tc.stream {
						cascadeSSE(w, "Paris is the capital of France.", "stop")
					} else {
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprint(w, cascadeAnswerJSON)
					}
				default:
					t.Errorf("unexpected forwarded model %q", body.Model)
				}
			}, func(c *config.Config) { c.Retry.FirstChunkTimeoutMS = 200 })
			got := serveCascade(s, tc.stream, "")
			if got.Code != 200 || got.Header().Get("X-RouteCache-Cascade-Tier") != "strong" ||
				got.Header().Get("X-RouteCache-Cascade-Escalated") != "true" ||
				got.Header().Get("X-RouteCache-Cascade-Reason") != tc.reason ||
				!strings.Contains(got.Body.String(), "Paris") || strings.Contains(got.Body.String(), "partial words") ||
				strings.Contains(got.Body.String(), "I cannot answer") || tc.stream && strings.Count(got.Body.String(), "[DONE]") != 1 {
				t.Fatalf("unexpected origin response: status=%d header=%v body=%s", got.Code, got.Header(), got.Body)
			}
			hit := serveCascade(s, !tc.stream, "")
			if hit.Header().Get("X-Cache-Status") != cacheStatusHit || hit.Header().Get("X-RouteCache-Cascade-Model") != "large" ||
				hit.Header().Get("X-RouteCache-Cascade-Escalated") != "false" || !strings.Contains(hit.Body.String(), "Paris") ||
				fast.Load() != 1 || strong.Load() != 1 {
				t.Fatalf("expected strong answer from cache: fast=%d strong=%d header=%v body=%s", fast.Load(), strong.Load(), hit.Header(), hit.Body)
			}
		})
	}
}

func TestCascadeOverrideAndDisabledQualityScreen(t *testing.T) {
	s := cascadeTestServer(t, func(w http.ResponseWriter, req *http.Request) {
		var body struct{ Model string }
		_ = json.NewDecoder(req.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		if body.Model == "deployed-small" {
			fmt.Fprint(w, strings.ReplaceAll(cascadeAnswerJSON, "Paris is the capital of France.", "I cannot answer."))
			return
		}
		fmt.Fprint(w, cascadeAnswerJSON)
	}, func(c *config.Config) { c.Routing.Cascade.Rules[0].EscalateOnLowConfidence = false })
	fast := serveCascade(s, false, "fast")
	strong := serveCascade(s, false, "strong")
	if !strings.Contains(fast.Body.String(), "I cannot answer") || fast.Header().Get("X-RouteCache-Cascade-Escalated") != "false" ||
		!strings.Contains(strong.Body.String(), "Paris") || strong.Header().Get("X-Cache-Status") == cacheStatusHit {
		t.Fatalf("override or tier fence failed: fast=%v strong=%v", fast.Header(), strong.Header())
	}
	list := httptest.NewRecorder()
	s.Handler().ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if strings.Count(list.Body.String(), `"id":"auto"`) != 1 {
		t.Fatalf("logical model list: %s", list.Body)
	}
}

func TestCascadeStreamPrebufferBoundary(t *testing.T) {
	r := config.DefaultCascadeRule()
	r.StreamPrebufferChars = 5
	for _, tc := range []struct{ name, wire, reason string }{
		{"unicode then truncated", "data: {\"choices\":[{\"delta\":{\"content\":\"甲乙丙丁戊\"}}]}\r\n\r\ndata: {\"choices\":[{\"finish_reason\":\"length\"}]}\r\n\r\n", cascadeTruncated},
		{"split refusal", "data: {\"choices\":[{\"delta\":{\"content\":\"我无法\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"确定\"}}]}\n\n", cascadeRefusal},
		{"clean cutoff", "data: {\"choices\": [\r\ndata: {\"delta\":{\"content\":\"甲乙丙丁戊己\"}}]}\r\n\r\n", ""},
		{"no complete frame", "data: {\"choices\":[{}]}\n", cascadeUpstreamError},
		{"empty done", "data: [DONE]\n\n", cascadeEmpty},
		{"error event", "data: {\"error\":{\"message\":\"error\"}}\n\n", cascadeUpstreamError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix, quality := inspectCascadePrelude(bufio.NewReader(strings.NewReader(tc.wire)), &r, 1)
			if quality.reason != tc.reason || string(prefix) != tc.wire {
				t.Fatalf("prefix=%q check=%+v want=%s", prefix, quality, tc.reason)
			}
		})
	}
}

func TestCascadeZeroPrebufferOnlyScreensBeforeFirstByte(t *testing.T) {
	r := config.DefaultCascadeRule()
	r.StreamPrebufferChars = 0
	for _, payload := range []string{"", "data: [DONE]\n\n"} {
		var check cascadeCheck
		resp, err := screenCascadeStream(context.Background(), time.Second, &r, 1, func(context.Context) (*backend.Response, error) {
			return &backend.Response{StatusCode: 200, Stream: io.NopCloser(strings.NewReader(payload))}, nil
		}, &check)
		if err != nil {
			t.Fatal(err)
		}
		if payload == "" && check.reason != cascadeUpstreamError || payload != "" && check.reason != "" {
			t.Fatalf("check with %q: %+v", payload, check)
		}
		if payload != "" {
			got, err := io.ReadAll(resp.Stream)
			if err != nil || string(got) != payload {
				t.Fatalf("zero window changed payload: %q %v", got, err)
			}
		}
		resp.Close()
	}
}

func TestCascadeStreamsPastCutoffAndDoesNotCacheLateTruncation(t *testing.T) {
	finish := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(finish) }) }
	s := cascadeTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"id\":\"fast-id\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Live content\"}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-finish:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n")
	}, func(c *config.Config) { c.Routing.Cascade.Rules[0].StreamPrebufferChars = 5 })
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	defer release()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Post(server.URL+"/v1/chat/completions", "application/json", strings.NewReader(cascadeRequestBody(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line, "Live content") || resp.Header.Get("X-RouteCache-Cascade-Tier") != "fast" {
		t.Fatalf("expected live content before upstream completion: %q %v", line, err)
	}
	release()
	if tail, err := io.ReadAll(reader); err != nil || !strings.Contains(string(tail), `"finish_reason":"length"`) || !strings.Contains(string(tail), "[DONE]") {
		t.Fatalf("late truncation must retain the original SSE tail: %q %v", tail, err)
	}
	if next := serveCascade(s, true, ""); next.Header().Get("X-Cache-Status") != cacheStatusMiss {
		t.Fatalf("late truncated stream reached the cache: %v", next.Header())
	}
}

func TestCascadeLiveFollowerSurvivesLeaderCancellationDuringScreening(t *testing.T) {
	fastStarted, finishFast := make(chan struct{}), make(chan struct{})
	var fastCalls, strongCalls atomic.Int32
	s := cascadeTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Model string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model == "deployed-small" {
			if fastCalls.Add(1) == 1 {
				close(fastStarted)
			}
			select {
			case <-finishFast:
				cascadeSSE(w, "I cannot answer.", "stop")
			case <-r.Context().Done():
			}
			return
		}
		strongCalls.Add(1)
		cascadeSSE(w, "Paris is the capital of France.", "stop")
	}, func(c *config.Config) { c.Cache.Singleflight.DeliveryMode = "live_fanout" })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()
	body := []byte(cascadeRequestBody(true))
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		req := httptest.NewRequestWithContext(leaderCtx, http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
		req.Header.Set("Content-Type", "application/json")
		s.Handler().ServeHTTP(&overlapResponseWriter{httptest.NewRecorder()}, req)
	}()
	select {
	case <-fastStarted:
	case <-ctx.Done():
		t.Fatal("fast attempt did not start")
	}

	// Join synchronously to establish that another subscriber owns the flight
	// before canceling its original HTTP client.
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
	w := &overlapResponseWriter{httptest.NewRecorder()}
	call := chatIngress{cfg: s.cfg.Load(), w: w, r: req, fields: map[string]any{}}
	if err := json.Unmarshal(body, &call.req); err != nil {
		t.Fatal(err)
	}
	initCascade(&call, call.cfg.Routing.Cascade.Rule("auto"))
	lookup, err := s.buildLookup("auto", nil, body, call.req, req)
	if err != nil {
		t.Fatal(err)
	}
	joined, err := s.cache.JoinLive(ctx, lookup.Key, lookup.Cacheable, cache.FanoutOptions{MaxJournalBytes: 8192, MaxSubscribers: 8}, lookup.Input)
	if err != nil || joined.Status != cache.JoinWaiter || joined.Subscription == nil {
		t.Fatalf("failed to join existing flight: %+v %v", joined, err)
	}
	cancelLeader()
	close(finishFast)
	s.serveLiveSubscriber(w, req, joined.Subscription, call.fields, time.Now(), "MERGE_WAITER", false)
	select {
	case <-leaderDone:
	case <-ctx.Done():
		t.Fatal("leader did not settle after delivering the shared result")
	}
	if fastCalls.Load() != 1 || strongCalls.Load() != 1 || w.Code != 200 ||
		w.Header().Get("X-RouteCache-Cascade-Model") != "large" || w.Header().Get("X-RouteCache-Cascade-Reason") != "merged" ||
		!strings.Contains(w.Body.String(), "Paris") || strings.Contains(w.Body.String(), "I cannot answer") {
		t.Fatalf("live follower: fast=%d strong=%d headers=%v body=%s", fastCalls.Load(), strongCalls.Load(), w.Header(), w.Body)
	}
}
