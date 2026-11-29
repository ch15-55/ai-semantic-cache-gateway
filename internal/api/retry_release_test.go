package api

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

type retryReleaseStream struct {
	entered, release chan struct{}
	closes           atomic.Int64
	closed           atomic.Bool
}

func (r *retryReleaseStream) Read([]byte) (int, error) { return 0, io.EOF }
func (r *retryReleaseStream) Close() error {
	if r.closes.Add(1) == 1 {
		close(r.entered)
	}
	<-r.release
	r.closed.Store(true)
	return nil
}

type retryReleaseAffinity struct {
	reg               *registry.Registry
	response          *retryReleaseStream
	checks            atomic.Int64
	sawUnreleasedWork atomic.Bool
}

type warmFallbackAffinity struct{}

func (warmFallbackAffinity) PrefixKey([]byte) string { return "shared-prefix" }

func (warmFallbackAffinity) Affinity(_, id string, _ []byte) float64 {
	if id == "a" {
		return .95
	}
	return 0
}

func (p warmFallbackAffinity) PrepareAffinity(model string, body []byte) func(string, float64) float64 {
	return func(id string, _ float64) float64 { return p.Affinity(model, id, body) }
}

func TestRetryReleasesFailedPrefixWarmupBeforePickingColdReplacement(t *testing.T) {
	ad := &scriptedAdapter{behaviour: map[string][]scriptedResult{
		"b": {{status: http.StatusServiceUnavailable}},
		"c": {{status: http.StatusOK}},
	}}
	cfg := &config.Config{Retry: config.RetryConf{RetryUpstream5xx: true}}
	cfg.Auth.APIKeys = []string{"sk-test"}
	cfg.Models = []config.ModelConfig{{Name: "m1", BackendModel: "b1", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "a", URL: "http://a", Weight: 1},
			{ID: "b", URL: "http://b", Weight: 1}, {ID: "c", URL: "http://c", Weight: 1}}}}
	reg := registry.New(cfg, registry.Options{EWMAAlpha: .5})
	routingCfg := routing.DefaultConfig()
	routingCfg.MaxConcurrencyPerInstance = 4
	routingCfg.AffinityQueueSoftLimit = 2
	routingCfg.PrefixMaxReplicas = 4
	routingCfg.AffinityQueueSpill = routing.AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 1, MaxInflight: 3, MaxWaiting: 1}
	sched, err := routing.NewScheduler(routingCfg, reg, stagePromptEstimator{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Close)
	sched.SetAffinityProvider(warmFallbackAffinity{})
	s := New(cfg, nil, ad, routing.NewWeightedRoundRobin())
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
	for range routingCfg.MaxConcurrencyPerInstance {
		reg.Get("a").OnRequestStart()
	}
	// A has the only observed prefix and no admission slot. B is the
	// least-loaded cold candidate, and C can take B's failed warmup.
	reg.Get("c").OnRequestStart()
	res := doChat(t, s, chatBody)
	if res.Code != http.StatusOK || ad.calls["a"] != 0 || ad.calls["b"] != 1 || ad.calls["c"] != 1 || sched.TotalReserved() != 0 {
		t.Fatalf("cold retry got status=%d calls=%v reserved=%d: %s", res.Code, ad.calls, sched.TotalReserved(), res.Body.String())
	}
}

// Observe the real retry selection through M7's public provider contract.
// Checking only inside the second Do misses work released after that Pick.
func (p *retryReleaseAffinity) Affinity(_, _ string, _ []byte) float64 {
	if p.response.closed.Load() {
		p.checks.Add(1)
		view := p.reg.Get("a").Snapshot()
		if view.Signals.TokensInflight != 0 || view.Signals.Concurrency != 0 {
			p.sawUnreleasedWork.Store(true)
		}
	}
	return 0
}

type retryReleaseAdapter struct {
	first  *retryReleaseStream
	target string
	mode   string
	cancel context.CancelFunc
	calls  atomic.Int64
}

func (*retryReleaseAdapter) Health(context.Context, string, string) error { return nil }
func (a *retryReleaseAdapter) Do(ctx context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls.Add(1)
	if id == "a" {
		return &backend.Response{StatusCode: http.StatusServiceUnavailable, EndpointID: id,
			Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: a.first}, nil
	}
	if id != a.target || !a.first.closed.Load() {
		return nil, io.ErrClosedPipe
	}
	if a.mode == "cancel" {
		a.cancel()
		return nil, ctx.Err()
	}
	if a.mode == "transport_error" {
		return nil, io.ErrUnexpectedEOF
	}
	body := "data: {\"choices\":[{\"delta\":{\"content\":\"retry-output\"}}]}\n\n"
	if a.mode == "success" {
		body += "data: [DONE]\n\n"
	}
	return &backend.Response{StatusCode: http.StatusOK, EndpointID: id,
		Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: io.NopCloser(strings.NewReader(body))}, nil
}

func TestRetryReleasesOldWorkBeforeNextSelection(t *testing.T) {
	for _, target := range []string{"b", "c"} {
		for _, mode := range []string{"success", "cancel", "transport_error", "incomplete_stream"} {
			t.Run(target+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				first := &retryReleaseStream{entered: make(chan struct{}), release: make(chan struct{})}
				stagedOverlapCleanup(t, first.release)
				adapter := &retryReleaseAdapter{first: first, target: target, mode: mode, cancel: cancel}
				cfg := &config.Config{}
				cfg.Auth.APIKeys = []string{"sk-test"}
				cfg.Models = []config.ModelConfig{{Name: "m1", BackendModel: "b1", MaxContext: 32768,
					Endpoints: []config.EndpointConfig{{ID: "a", URL: "http://a", Weight: 1},
						{ID: "b", URL: "http://b", Weight: 1}, {ID: "c", URL: "http://c", Weight: 1}}}}
				reg := registry.New(cfg, registry.Options{EWMAAlpha: .5})
				for _, id := range []string{"a", "b", "c"} {
					reg.Get(id).ForceHealthy()
					reg.Get(id).OnRequestEnd(.5, 5000, false)
				}
				reg.Get("a").OnRequestEnd(.99, 1, false)
				if target == "c" {
					reg.Get("b").ForceOpen()
				} else {
					reg.Get("c").ForceOpen()
				}
				sched, err := routing.NewScheduler(routing.DefaultConfig(), reg, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(sched.Close)
				probe := &retryReleaseAffinity{reg: reg, response: first}
				sched.SetAffinityProvider(probe)
				s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
				s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
				var output bytes.Buffer
				s.log = accesslog.New(&output, accesslog.LevelInfo)
				request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(strings.TrimSuffix(chatBody, "}")+`,"stream":true}`)).WithContext(ctx)
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Authorization", "Bearer sk-test")
				writer, done := httptest.NewRecorder(), make(chan struct{})
				go func() { defer close(done); s.handleChatCompletions(writer, request) }()
				overlapSignal(t, first.entered)
				view := reg.Get("a").Snapshot()
				if adapter.calls.Load() != 1 || view.Signals.Concurrency != 1 || view.Signals.TokensInflight <= 0 {
					t.Fatalf("released before actual Close: calls=%d signals=%+v", adapter.calls.Load(), view.Signals)
				}
				close(first.release)
				overlapSignal(t, done)
				row := upstreamTimingRow(t, &output)
				if first.closes.Load() != 1 || adapter.calls.Load() != 2 || probe.checks.Load() == 0 || probe.sawUnreleasedWork.Load() {
					t.Fatalf("retry selection saw stale work: closes=%d calls=%d checks=%d stale=%t row=%v",
						first.closes.Load(), adapter.calls.Load(), probe.checks.Load(), probe.sawUnreleasedWork.Load(), row)
				}
				if row["backend_id"] != target || row["retry_final_backend"] != target || row["retries"] != float64(1) {
					t.Fatalf("retry identity drift: %v", row)
				}
				for _, id := range []string{"a", "b", "c"} {
					view := reg.Get(id).Snapshot()
					if reg.Get(id).InFlightLeakCheck() != 0 || view.Signals.TokensInflight != 0 || view.Signals.ActiveDecode != 0 {
						t.Fatalf("leaked attempt %s: %+v", id, view.Signals)
					}
				}
				if sched.TotalReserved() != 0 || sched.ReservedTokens() != 0 || reg.Get("a").Snapshot().Failures != 1 {
					t.Fatalf("attempt not settled exactly once: reserved=%d tokens=%d failures=%d",
						sched.TotalReserved(), sched.ReservedTokens(), reg.Get("a").Snapshot().Failures)
				}
				if mode == "cancel" && (row["status"] != float64(statusClientClosedRequest) || reg.Get(target).Snapshot().Failures != 0) {
					t.Fatalf("client cancel became upstream failure: %v", row)
				}
				if mode != "success" && reg.Get(target).Snapshot().Signals.EWMASamples != 1 {
					t.Fatalf("canceled or incomplete retry trained backend TTFT: %v", row)
				}
			})
		}
	}
}

func TestRetryStopsAfterCloseWhenClientOrCandidatesLeave(t *testing.T) {
	for _, scenario := range []string{"client_cancel", "capacity", "no_endpoint"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			first := &retryReleaseStream{entered: make(chan struct{}), release: make(chan struct{})}
			stagedOverlapCleanup(t, first.release)
			adapter := &retryReleaseAdapter{first: first, target: "b", mode: "success", cancel: cancel}
			s, reg := queueTestServer(t, adapter, func(q *routing.QueueConfig) { q.Enabled = false }, nil)
			for _, id := range []string{"a", "b"} {
				reg.Get(id).ForceHealthy()
			}
			preferNodeA(t, reg)
			var output bytes.Buffer
			s.log = accesslog.New(&output, accesslog.LevelInfo)
			request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(chatBody)).WithContext(ctx)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer sk-test")
			writer, done := httptest.NewRecorder(), make(chan struct{})
			go func() { defer close(done); s.handleChatCompletions(writer, request) }()
			overlapSignal(t, first.entered)
			wantStatus := statusClientClosedRequest
			switch scenario {
			case "client_cancel":
				cancel()
			case "capacity":
				reg.Get("b").OnRequestStart()
				t.Cleanup(reg.Get("b").OnRequestEndCanceled)
				wantStatus = http.StatusServiceUnavailable
			case "no_endpoint":
				reg.Get("b").ForceOpen()
				wantStatus = http.StatusBadGateway
			}
			close(first.release)
			overlapSignal(t, done)
			row := upstreamTimingRow(t, &output)
			if row["status"] != float64(wantStatus) || adapter.calls.Load() != 1 || first.closes.Load() != 1 ||
				reg.Get("a").Snapshot().Failures != 1 || reg.Get("a").InFlightLeakCheck() != 0 ||
				reg.Get("a").Snapshot().Signals.TokensInflight != 0 || s.sched.TotalReserved() != 0 || s.sched.ReservedTokens() != 0 {
				t.Fatalf("closed attempt retried, panicked, or settled twice: calls=%d closes=%d row=%v a=%+v",
					adapter.calls.Load(), first.closes.Load(), row, reg.Get("a").Snapshot())
			}
			if scenario == "capacity" && writer.Header().Get("Retry-After") != "1" {
				t.Fatal("retry admission failure lost backpressure")
			}
		})
	}
}
