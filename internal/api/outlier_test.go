package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func outlierStreamRequest(i int) string {
	template := strings.TrimSuffix(engineeringStreamRequest, "}") + `,"max_tokens":16}`
	return strings.Replace(template, "核对工程设置", fmt.Sprintf("outlier regression %d", i), 1)
}

func enableShortOutlierTrials(t *testing.T, s *Server, reg *registry.Registry) {
	t.Helper()
	cfg := routing.DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 64
	cfg.Queue.InputBuckets = [2]int{2048, 8192}
	sched, err := routing.NewScheduler(cfg, reg, stagePromptEstimator{})
	if err != nil {
		t.Fatal(err)
	}
	s.EnableScheduler(reg, sched, s.breakers)
}

type cancelAfterLiveFlush struct {
	deadlineResponseWriter
	cancel context.CancelFunc
}

func (w *cancelAfterLiveFlush) FlushError() error {
	w.Flush()
	if w.cancel == nil {
		return os.ErrDeadlineExceeded
	}
	w.cancel()
	return nil
}

func TestOutlierLiveFanoutCanceledReadsDoNotVote(t *testing.T) {
	ad := engineeringAdapter(func(ctx context.Context, _ string) (*backend.Response, error) {
		reader, writer := io.Pipe()
		go func() {
			if _, err := io.WriteString(writer, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n"); err == nil {
				<-ctx.Done()
			}
			_ = writer.CloseWithError(ctx.Err())
		}()
		return &backend.Response{StatusCode: http.StatusOK, Stream: reader}, nil
	})
	cfg := &config.Config{}
	cfg.Cache.Singleflight.DeliveryMode = "live_fanout"
	s, reg := retryTestServer(t, ad, cfg)
	s.EnableCache(mustTestCache(t))
	s.breakers.Outlier = registry.OutlierConfig{WindowSeconds: 30, MinRequests: 20, ErrorRate: .15}
	var log bytes.Buffer
	s.log = accesslog.New(&log, accesslog.LevelInfo)

	const clients = 64
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var group sync.WaitGroup
	for i := range clients {
		group.Go(func() {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(outlierStreamRequest(i)))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer sk-test")
			w := &cancelAfterLiveFlush{}
			if i%2 == 0 {
				w.cancel = cancel // Client disconnect while the upstream read is blocked.
			}
			// The other clients hit a downstream write deadline, with a live request context.
			s.handleChatCompletions(w, r)
		})
	}
	group.Wait()
	if ctx.Err() != nil {
		t.Fatal("the fanout did not unwind after its last subscriber left")
	}
	var rows, canceled int
	dec := json.NewDecoder(&log)
	for dec.More() {
		var row struct {
			Mode     string `json:"cache_delivery_mode"`
			Status   int    `json:"status"`
			Terminal string `json:"terminal"`
		}
		if err := dec.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row.Mode == "live_fanout" {
			rows++
			if row.Status == statusClientClosedRequest && row.Terminal == "client_canceled" {
				canceled++
			}
		}
	}
	if rows != clients || canceled != clients/2 {
		t.Fatalf("live requests=%d, logged 499=%d, want %d/%d", rows, canceled, clients, clients/2)
	}
	reg.EvaluateOutliers(s.breakers)
	for _, node := range reg.Instances("m1") {
		if !node.Healthy || node.Breaker != registry.BreakerClosed || node.Failures != 0 ||
			node.Signals.Concurrency != 0 || node.Signals.TokensInflight != 0 {
			t.Fatalf("cancellations affected instance %s: %+v", node.ID, node)
		}
	}
}

func TestOutlierAcceptedButStalledCohortDoesNotEject(t *testing.T) {
	const requests = 40
	started := make(chan struct{}, requests)
	ad := engineeringAdapter(func(ctx context.Context, _ string) (*backend.Response, error) {
		reader, writer := io.Pipe()
		go func() {
			<-ctx.Done()
			_ = writer.CloseWithError(ctx.Err())
		}()
		started <- struct{}{}
		return &backend.Response{StatusCode: http.StatusOK, Stream: reader}, nil
	})
	cfg := &config.Config{Retry: config.RetryConf{FirstChunkTimeoutMS: 1000}}
	cfg.Cache.Singleflight.DeliveryMode = "live_fanout"
	cfg.Routing.Queue.InputBuckets = []int{2048, 8192}
	s, reg := retryTestServer(t, ad, cfg)
	s.EnableCache(mustTestCache(t))
	s.breakers.Outlier = registry.OutlierConfig{
		WindowSeconds: 30, MinRequests: 20, ErrorRate: .15,
		SlowRatio: 2.5, MinSlowTTFTMS: 20, SlowConfirmTicks: 2,
	}
	enableShortOutlierTrials(t, s, reg)
	for _, id := range []string{"a", "b"} {
		for range s.breakers.Outlier.MinRequests {
			reg.Get(id).ObserveOutlierSample(s.breakers, 5, false)
		}
	}

	var group sync.WaitGroup
	for i := range requests {
		group.Go(func() {
			r := doChat(t, s, outlierStreamRequest(i))
			if r.Code != http.StatusServiceUnavailable || r.Header().Get("Retry-After") == "" ||
				!strings.Contains(r.Body.String(), "backend_overloaded") {
				t.Errorf("request %d: status=%d body=%s", i, r.Code, r.Body.String())
			}
		})
	}
	t.Cleanup(group.Wait)
	for range requests {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("request did not reach the upstream")
		}
	}
	time.Sleep(100 * time.Millisecond) // Cross the configured pending-cohort floor while all streams still await the first event.
	for range 2 {
		reg.EvaluateOutliers(s.breakers)
	}
	for _, node := range reg.Instances("m1") {
		if node.Breaker != registry.BreakerClosed {
			t.Errorf("pending accepted streams ejected %s: %s", node.ID, node.Breaker)
		}
	}
	group.Wait()
	reg.EvaluateOutliers(s.breakers)
	for _, node := range reg.Instances("m1") {
		if !node.Healthy || node.Breaker != registry.BreakerClosed || node.Failures != 0 ||
			node.Signals.Concurrency != 0 || node.Signals.TokensInflight != 0 {
			t.Fatalf("post-header timeouts affected %s: %+v", node.ID, node)
		}
	}
}

func TestOutlierRealUpstreamFailuresStillEjectAndRecover(t *testing.T) {
	for _, name := range []string{"upstream_500", "connection_refused", "live_stream_read"} {
		t.Run(name, func(t *testing.T) {
			failed := true
			var fail func(context.Context) (*backend.Response, error)
			switch name {
			case "upstream_500":
				fail = func(context.Context) (*backend.Response, error) {
					return &backend.Response{StatusCode: http.StatusInternalServerError}, nil
				}
			case "connection_refused":
				origin := httptest.NewServer(http.NotFoundHandler())
				origin.Close()
				client := backend.NewHTTPAdapterWithTimeout(time.Second)
				fail = func(ctx context.Context) (*backend.Response, error) {
					return client.Do(ctx, "a", origin.URL, []byte(engineeringStreamRequest), true)
				}
			case "live_stream_read":
				fail = func(context.Context) (*backend.Response, error) {
					return &backend.Response{StatusCode: http.StatusOK, Stream: io.NopCloser(strings.NewReader(
						"data: {\"choices\":[{\"delta\":{\"content\":\"truncated\"}}]}\n\n"))}, nil
				}
			}
			ad := engineeringAdapter(func(ctx context.Context, id string) (*backend.Response, error) {
				if id == "a" {
					if failed {
						return fail(ctx)
					}
					time.Sleep(2 * time.Millisecond) // Provide a measurable upstream TTFT for the trial.
				}
				return engineeringStream("healthy", "stop"), nil
			})
			cfg := &config.Config{}
			cfg.Cache.Singleflight.DeliveryMode = "live_fanout"
			cfg.Routing.Queue.InputBuckets = []int{2048, 8192}
			s, reg := retryTestServer(t, ad, cfg)
			s.EnableCache(mustTestCache(t))
			s.breakers.Outlier = registry.OutlierConfig{WindowSeconds: 30, MinRequests: 20, ErrorRate: .15, KeepOne: true}
			enableShortOutlierTrials(t, s, reg)
			a, b := reg.Get("a"), reg.Get("b")
			// Keep deterministic delivery to the failing peer while the healthy
			// peer is serving other work and still eligible to survive isolation.
			for range 64 {
				b.OnRequestStart()
			}
			for i := 0; i < 100 && a.Snapshot().Failures < 20; i++ {
				r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(outlierStreamRequest(i)))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("Authorization", "Bearer sk-test")
				s.handleChatCompletions(&deadlineResponseWriter{}, r)
			}
			for range 64 {
				b.OnRequestEndCanceled()
			}
			reg.EvaluateOutliers(s.breakers)
			if av, bv := a.Snapshot(), b.Snapshot(); !av.Healthy || av.Breaker != registry.BreakerOpen ||
				bv.Breaker != registry.BreakerClosed || bv.Failures != 0 {
				t.Fatalf("failed replica was not isolated precisely: bad=%s/%d good=%s/%d", av.Breaker, av.Failures, bv.Breaker, bv.Failures)
			}
			failed = false
			if !a.TryHalfOpen(s.breakers) || a.Snapshot().Breaker != registry.BreakerHalfOpen {
				t.Fatal("cooldown did not advance to half-open")
			}
			for i := 1; i <= s.breakers.SuccessThreshold; i++ {
				r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(outlierStreamRequest(100+i)))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("Authorization", "Bearer sk-test")
				w := &deadlineResponseWriter{}
				s.handleChatCompletions(w, r)
				if w.status != http.StatusOK || !strings.Contains(w.body.String(), "[DONE]") {
					t.Fatalf("recovery stream did not complete: status=%d body=%s", w.status, w.body.String())
				}
				want := registry.BreakerHalfOpen
				if i == s.breakers.SuccessThreshold {
					want = registry.BreakerClosed
				}
				if got := a.Snapshot().Breaker; got != want {
					t.Fatalf("probe %d ended in %s, want %s, backend=%q", i, got, want, w.Header().Get("X-Backend-Id"))
				}
			}
			if a.Snapshot().Breaker != registry.BreakerClosed || b.Snapshot().Breaker != registry.BreakerClosed {
				t.Fatal("successful inference did not restore the failed replica")
			}
		})
	}
}

func TestOutlierExplicitUpstreamBackpressureReleasesWithoutVote(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			capacityResponses := 0
			ad := engineeringAdapter(func(_ context.Context, id string) (*backend.Response, error) {
				if id == "a" {
					capacityResponses++
					return &backend.Response{StatusCode: status, Body: []byte(`{"error":{"code":"backend_overloaded"}}`)}, nil
				}
				return &backend.Response{StatusCode: http.StatusOK}, nil
			})
			s, reg := retryTestServer(t, ad, nil)
			preferNodeA(t, reg)
			s.breakers.Outlier = registry.OutlierConfig{WindowSeconds: 30, MinRequests: 1, ErrorRate: .15}
			for range 20 {
				doChat(t, s, chatBody)
			}
			reg.EvaluateOutliers(s.breakers)
			a := reg.Get("a").Snapshot()
			if capacityResponses < 2 || a.Failures != 0 || a.Breaker != registry.BreakerClosed || a.Signals.Concurrency != 0 {
				t.Fatalf("explicit capacity response affected instance health: %+v", a)
			}
		})
	}
}
