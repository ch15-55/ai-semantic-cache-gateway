package api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

type engineeringAdapter func(context.Context, string) (*backend.Response, error)

func TestEngineeringStrictCacheVLLMNullMetadata(t *testing.T) {
	stream := "data: {\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"prompt_text\":null,\"prompt_token_ids\":null,\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null,\"token_ids\":null}]}\n\n" +
		"data: {\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"\"},\"finish_reason\":\"stop\",\"stop_reason\":null,\"token_ids\":null}]}\n\n" +
		"data: {\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"choices\":[],\"usage\":{\"completion_tokens\":2}}\n\n" +
		"data: [DONE]\n\n"
	for _, tc := range []struct {
		name, payload string
		want          bool
	}{
		{"nullable vLLM metadata", stream, true},
		{"non-null prompt metadata", strings.Replace(stream, `"prompt_text":null`, `"prompt_text":"prompt"`, 1), false},
		{"token metadata array", strings.Replace(stream, `"token_ids":null`, `"token_ids":[7]`, 1), true},
		{"token metadata scalar", strings.Replace(stream, `"token_ids":null`, `"token_ids":7`, 1), false},
		{"stop metadata number", strings.Replace(stream, `"stop_reason":null`, `"stop_reason":7`, 1), true},
		{"stop metadata object", strings.Replace(stream, `"stop_reason":null`, `"stop_reason":{}`, 1), false},
		{"missing terminal event", strings.TrimSuffix(stream, "data: [DONE]\n\n"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newStreamCollector(0)
			c.Write([]byte(tc.payload))
			got := c.ExtractChatCompletion(true)
			if (got != nil) != tc.want || tc.want && !strings.Contains(string(got), `"content":"answer"`) {
				t.Fatalf("strict cache admissible = %v, want %v", got != nil, tc.want)
			}
		})
	}
}

func (a engineeringAdapter) Do(ctx context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	return a(ctx, id)
}

func (engineeringAdapter) Health(context.Context, string, string) error { return nil }

func engineeringStream(text, finish string) *backend.Response {
	data := fmt.Sprintf("data: {\"id\":\"x\",\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":null}]}\n\ndata: {\"id\":\"x\",\"object\":\"chat.completion.chunk\",\"model\":\"m1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":%q}]}\n\ndata: [DONE]\n\n", text, finish)
	return &backend.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: io.NopCloser(strings.NewReader(data))}
}

const engineeringStreamRequest = `{"model":"m1","messages":[{"role":"user","content":"核对工程设置"}],"temperature":0,"stream":true}`

func serveEngineeringStream(ctx context.Context, s *Server) *deadlineResponseWriter {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(engineeringStreamRequest))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	rec := &deadlineResponseWriter{}
	s.handleChatCompletions(rec, req)
	return rec
}

func TestEngineeringUpstreamFailuresRetryAndVoteBeforeHeaders(t *testing.T) {
	for _, tt := range []struct {
		name string
		fail func(context.Context) (*backend.Response, error)
	}{
		{"header_wait", func(ctx context.Context) (*backend.Response, error) { <-ctx.Done(); return nil, ctx.Err() }},
		{"connection_refused", func(context.Context) (*backend.Response, error) { return nil, syscall.ECONNREFUSED }},
		{"upstream_5xx", func(context.Context) (*backend.Response, error) {
			return &backend.Response{StatusCode: http.StatusServiceUnavailable}, nil
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var callsA, callsB atomic.Int32
			ad := engineeringAdapter(func(ctx context.Context, id string) (*backend.Response, error) {
				if id == "a" {
					callsA.Add(1)
					return tt.fail(ctx)
				}
				callsB.Add(1)
				return engineeringStream("retry result", "stop"), nil
			})
			s, reg := retryTestServer(t, ad, &config.Config{Retry: config.RetryConf{FirstChunkTimeoutMS: 30, RetryUpstream5xx: true}})
			s.breakers.FailureThreshold = 1
			s.breakers.Outlier.KeepOne = true
			preferNodeA(t, reg)
			rec := doChat(t, s, engineeringStreamRequest)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "retry result") || callsA.Load() != 1 || callsB.Load() != 1 {
				t.Fatalf("retry failed: status=%d attempts=%d/%d body=%s", rec.Code, callsA.Load(), callsB.Load(), rec.Body.String())
			}
			a, b := reg.Get("a").Snapshot(), reg.Get("b").Snapshot()
			if a.Failures != 1 || a.Breaker != registry.BreakerOpen || b.Breaker != registry.BreakerClosed ||
				a.Signals.Concurrency != 0 || b.Signals.Concurrency != 0 || a.Signals.PrefillInflightTokens != 0 {
				t.Fatalf("failed attempt was not settled: a failures=%d breaker=%s b breaker=%s", a.Failures, a.Breaker, b.Breaker)
			}
		})
	}
}

func TestEngineeringAfterHeadersTimeoutReleasesWithoutRetryOrBreakerVote(t *testing.T) {
	for _, window := range []int{0, 30} {
		t.Run(fmt.Sprint(window), func(t *testing.T) {
			var a, b atomic.Int32
			var writers []*io.PipeWriter
			ad := engineeringAdapter(func(_ context.Context, id string) (*backend.Response, error) {
				if id == "b" {
					b.Add(1)
					return engineeringStream("unexpected retry", "stop"), nil
				}
				a.Add(1)
				r, w := io.Pipe()
				writers = append(writers, w)
				t.Cleanup(func() { _ = w.Close() })
				return &backend.Response{StatusCode: http.StatusOK, Stream: r}, nil
			})
			s, reg := retryTestServer(t, ad, &config.Config{Retry: config.RetryConf{FirstChunkTimeoutMS: 30}})
			s.breakers.FailureThreshold = 1
			s.breakers.Outlier = registry.OutlierConfig{WindowSeconds: window, MinRequests: 1, ErrorRate: .1}
			preferNodeA(t, reg)
			before := reg.Get("a").Snapshot()
			for range 2 {
				rec := doChat(t, s, engineeringStreamRequest)
				if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" ||
					!strings.Contains(rec.Body.String(), `"backend_overloaded"`) {
					t.Fatalf("status=%d headers=%v body=%s", rec.Code, rec.Header(), rec.Body)
				}
				reg.EvaluateOutliers(s.breakers)
			}
			after := reg.Get("a").Snapshot()
			if a.Load() != 2 || b.Load() != 0 || after.Breaker != registry.BreakerClosed ||
				after.Failures != before.Failures || after.Total != before.Total+2 ||
				after.Signals.Concurrency != 0 || after.Signals.PrefillInflightTokens != 0 || after.Signals.TokensInflight != 0 {
				t.Fatalf("overload affected replica health or leaked work: calls=%d/%d before=%+v after=%+v", a.Load(), b.Load(), before, after)
			}
			for _, w := range writers {
				if _, err := w.Write([]byte("data: x\n\n")); err != io.ErrClosedPipe {
					t.Fatalf("timed-out upstream stream was left open: %v", err)
				}
			}
		})
	}
}

func TestEngineeringLiveFanoutCachesOnlyStopAndModesSwitch(t *testing.T) {
	var calls atomic.Int32
	ad := engineeringAdapter(func(_ context.Context, _ string) (*backend.Response, error) {
		if calls.Add(1) <= 2 {
			return engineeringStream("truncated", "length"), nil
		}
		return engineeringStream("complete", "stop"), nil
	})
	cfg := &config.Config{Gateway: config.GatewayConfig{Mode: config.GatewayFull}}
	cfg.Cache.Singleflight.DeliveryMode = "live_fanout"
	s, _ := retryTestServer(t, ad, cfg)
	opts := cache.DefaultOptions()
	opts.StrictCompletion = true
	orchestrator, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(orchestrator)
	for range 2 {
		resp := serveEngineeringStream(context.Background(), s)
		if resp.status != http.StatusOK || !strings.Contains(resp.body.String(), "truncated") || resp.Header().Get("X-Cache-Status") == cacheStatusHit {
			t.Fatalf("truncated upstream behavior changed or cached: %d %s", resp.status, resp.body.String())
		}
	}
	resp := serveEngineeringStream(context.Background(), s)
	if !strings.Contains(resp.body.String(), "complete") {
		t.Fatal("complete origin response was not delivered")
	}
	if hit := doChat(t, s, engineeringStreamRequest); hit.Header().Get("X-Cache-Status") != cacheStatusHit || calls.Load() != 3 {
		t.Fatalf("expected committed stop response hit, got %s, calls=%d", hit.Header().Get("X-Cache-Status"), calls.Load())
	}
	s.SetGatewayMode(config.GatewayRouterOnly)
	routerOnly := doChat(t, s, engineeringStreamRequest)
	if routerOnly.Header().Get("X-Cache-Status") == cacheStatusHit || routerOnly.Header().Get("X-Route-Strategy") == "" {
		t.Fatalf("router-only mode had unsafe path: %+v", routerOnly.Header())
	}
	s.SetGatewayMode(config.GatewayBaseline)
	baseline := doChat(t, s, engineeringStreamRequest)
	if baseline.Header().Get("X-Cache-Status") == cacheStatusHit || baseline.Header().Get("X-Route-Strategy") != "" {
		t.Fatalf("baseline mode used cache or dynamic routing: %+v", baseline.Header())
	}
	s.SetGatewayMode(config.GatewayFull)
	if read := doChat(t, s, engineeringStreamRequest); read.Header().Get("X-Cache-Status") != cacheStatusHit || calls.Load() != 5 {
		t.Fatal("full mode did not recover its original hot entry")
	}
}

func TestEngineeringHundredLiveSubscribersSurviveLeaderDisconnect(t *testing.T) {
	const followers = 99
	runDone := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(runDone) }) }
	defer release()
	started := make(chan struct{}, 1)
	var calls atomic.Int32
	ad := engineeringAdapter(func(ctx context.Context, _ string) (*backend.Response, error) {
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		r, w := io.Pipe()
		go func() {
			defer w.Close()
			select {
			case <-ctx.Done():
			case <-runDone:
				_, _ = io.Copy(w, engineeringStream("shared response", "stop").Stream)
			}
		}()
		return &backend.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: r}, nil
	})
	cfg := &config.Config{}
	cfg.Cache.Singleflight = config.SingleflightConfig{DeliveryMode: "live_fanout", MaxSubscribers: 128}
	s, _ := retryTestServer(t, ad, cfg)
	opts := cache.DefaultOptions()
	opts.FlightShards = 256
	opts.StrictCompletion = true
	o, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(o)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leader, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()
	result := make(chan *deadlineResponseWriter, followers)
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		serveEngineeringStream(leader, s)
	}()
	select {
	case <-ctx.Done():
		t.Fatal("leader did not start")
	case <-started:
	}
	for range followers {
		go func() { result <- serveEngineeringStream(ctx, s) }()
	}
	for o.Stats().SingleflightOK < followers {
		select {
		case <-ctx.Done():
			t.Fatalf("only %d followers joined", o.Stats().SingleflightOK)
		case <-time.After(time.Millisecond):
		}
	}
	cancelLeader()
	release()
	for range followers {
		select {
		case <-ctx.Done():
			t.Fatal("timed out delivering shared stream")
		case got := <-result:
			if got.status != http.StatusOK || !strings.Contains(got.body.String(), "shared response") ||
				!strings.Contains(got.body.String(), "[DONE]") {
				t.Fatalf("follower stream incomplete: %d %s", got.status, got.body.String())
			}
		}
	}
	select {
	case <-leaderDone:
	case <-ctx.Done():
		t.Fatal("leader did not unwind after cancellation")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected one request to the origin, got %d", calls.Load())
	}
}

func TestEngineeringOutlierProbeUsesRealStreamingTTFT(t *testing.T) {
	var nodeACalls int
	slow := true
	ad := engineeringAdapter(func(ctx context.Context, id string) (*backend.Response, error) {
		if id == "a" {
			nodeACalls++
			if slow {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(850 * time.Millisecond):
				}
			} else {
				time.Sleep(2 * time.Millisecond)
			}
		}
		return engineeringStream(id, "stop"), nil
	})
	s, reg := retryTestServer(t, ad, nil)
	cfg := routing.DefaultConfig()
	cfg.Queue.InputBuckets = [2]int{2048, 8192}
	sched, err := routing.NewScheduler(cfg, reg, stagePromptEstimator{})
	if err != nil {
		t.Fatal(err)
	}
	breaker := registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 3,
		Outlier: registry.OutlierConfig{WindowSeconds: 30, MinRequests: 20, ErrorRate: 0.15,
			SlowRatio: 1.5, MinSlowTTFTMS: 800, SlowConfirmTicks: 2, KeepOne: true}}
	s.EnableScheduler(reg, sched, breaker)
	a, b := reg.Get("a"), reg.Get("b")
	for range 2 {
		for range 20 {
			a.ObserveOutlierSample(breaker, 4000, false)
			b.ObserveOutlierSample(breaker, 100, false)
		}
		reg.EvaluateOutliers(breaker)
	}
	reg.EvaluateOutliers(breaker) // Refresh the probe limit from its healthy peer.
	halfOpen := func() {
		t.Helper()
		if !a.TryHalfOpen(breaker) {
			t.Fatal("node was not isolated before the probe")
		}
		for range 3 {
			a.MarkProbeSuccess(breaker)
		}
		if a.Snapshot().Breaker != registry.BreakerHalfOpen {
			t.Fatal("health alone completed recovery")
		}
	}
	const body = "{\"model\":\"m1\",\"messages\":[{\"role\":\"user\",\"content\":\"check\"}],\"stream\":true,\"max_tokens\":16}"
	halfOpen()
	if rec := doChat(t, s, body); rec.Code != 200 || nodeACalls != 1 || a.Snapshot().Breaker != registry.BreakerOpen {
		t.Fatalf("slow upstream was not reopened: status=%d calls=%d state=%s", rec.Code, nodeACalls, a.Snapshot().Breaker)
	}
	slow = false
	halfOpen()
	for i := 1; i <= 3; i++ {
		if rec := doChat(t, s, body); rec.Code != 200 {
			t.Fatalf("qualified probe %d failed: %d", i, rec.Code)
		}
		want := registry.BreakerHalfOpen
		if i == 3 {
			want = registry.BreakerClosed
		}
		if nodeACalls != i+1 || a.Snapshot().Breaker != want {
			t.Fatalf("probe %d calls=%d state=%s, want %s", i, nodeACalls, a.Snapshot().Breaker, want)
		}
	}
}
