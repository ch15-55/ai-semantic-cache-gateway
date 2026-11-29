package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

type pdTestAdapter func(context.Context, string, []byte, bool) (*backend.Response, error)

func (f pdTestAdapter) Do(ctx context.Context, id, _ string, body []byte, stream bool) (*backend.Response, error) {
	return f(ctx, id, body, stream)
}
func (pdTestAdapter) Health(context.Context, string, string) error { return nil }

const pdTestRequest = `{"model":"public","temperature":0,"max_tokens":12,"max_completion_tokens":12,"stream_options":{"include_usage":true},"opaque":9007199254740993,"messages":[{"role":"user","content":"Count these synthetic records."}]}`
const pdTestResponse = `{"id":"decode","model":"engine","choices":[{"index":0,"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}`

func newPDTestServer(t *testing.T, pd config.DisaggregatedPDConfig, route routing.Config, adapter pdTestAdapter) (*Server, *config.Config) {
	t.Helper()
	cfg := &config.Config{
		Auth:    config.AuthConfig{AllowAnonymous: true},
		Routing: config.RoutingConfig{DisaggregatedPD: pd},
		Models: []config.ModelConfig{{
			Name: "public", BackendModel: "engine", MaxContext: 32768,
			Endpoints: []config.EndpointConfig{
				{ID: "p", URL: "http://localhost:1", Role: config.EndpointPrefill},
				{ID: "d", URL: "http://localhost:2", Role: config.EndpointDecode},
			},
		}},
	}
	reg := registry.New(cfg, registry.Options{})
	scheduler, err := routing.NewScheduler(route, reg, estimate.New())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(scheduler.Close)
	s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
	s.EnableScheduler(reg, scheduler, registry.BreakerConfig{})
	s.EnableMetrics(metrics.New())
	return s, cfg
}

func sendPDTest(t *testing.T, ctx context.Context, s *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	for _, inst := range s.reg.Instances("public") {
		if s.sched.ReservedSnapshot()[inst.ID] != 0 || inst.Signals.Concurrency != 0 ||
			inst.Signals.TokensInflight != 0 || inst.Signals.PrefillInflightTokens != 0 || inst.Signals.ActiveDecode != 0 {
			t.Errorf("work leaked on %s: %+v", inst.ID, inst.Signals)
		}
	}
	return w
}

func TestDisaggregatedPDStagesReleaseBeforeHandoff(t *testing.T) {
	for _, distributed := range []bool{false, true} {
		name := "local"
		if distributed {
			name = "distributed"
		}
		t.Run(name, func(t *testing.T) {
			route := routing.DefaultConfig()
			route.MaxConcurrencyPerInstance = 1
			if distributed {
				addr := os.Getenv("ROUTECACHE_TEST_REDIS")
				if addr == "" {
					t.Skip("requires isolated Redis")
				}
				route.DistributedAdmission = &routing.DistributedAdmissionOptions{
					Addr: addr, KeyPrefix: "rc:test:pd:" + rand.Text() + ":",
					TTL: 10 * time.Second, Heartbeat: time.Second, Timeout: time.Second,
				}
			}
			var s *Server
			var peer *routing.Scheduler
			var requestID string
			var calls []string
			adapter := pdTestAdapter(func(ctx context.Context, id string, body []byte, stream bool) (*backend.Response, error) {
				calls = append(calls, id)
				var msg map[string]json.RawMessage
				if err := json.Unmarshal(body, &msg); err != nil {
					t.Fatal(err)
				}
				if string(msg["model"]) != `"engine"` || string(msg["opaque"]) != "9007199254740993" {
					t.Fatalf("request damaged: %s", body)
				}
				if id == "p" {
					requestID = backend.RequestIDFromContext(ctx)
					if requestID == "" || stream || string(msg["stream"]) != "false" || string(msg["max_tokens"]) != "1" ||
						string(msg["max_completion_tokens"]) != "1" || msg["stream_options"] != nil ||
						string(msg["custom_kv"]) != `{"do_remote_decode":true,"do_remote_prefill":false}` {
						t.Fatalf("wrong prefill request: %s", body)
					}
					return &backend.Response{StatusCode: 200, Body: []byte(`{"custom_kv":{"position":9007199254740993,"do_remote_decode":true}}`)}, nil
				}
				if id != "d" || requestID != backend.RequestIDFromContext(ctx) ||
					string(msg["max_tokens"]) != "12" || string(msg["custom_kv"]) !=
					`{"do_remote_decode":false,"do_remote_prefill":true,"position":9007199254740993}` {
					t.Fatalf("wrong decode request on %s: %s", id, body)
				}
				p := s.reg.Get("p").Snapshot()
				d := s.reg.Get("d").Snapshot()
				if p.Signals.Concurrency != 0 || p.Signals.PrefillInflightTokens != 0 ||
					d.Signals.Concurrency != 1 || d.Signals.PrefillInflightTokens != 0 {
					t.Fatalf("invalid stage ownership: prefill=%+v decode=%+v", p.Signals, d.Signals)
				}
				_, _, lease, err := peer.PickInPDPool("public", body, routing.PDPrefill, nil)
				if err != nil {
					t.Fatalf("prefill slot unavailable during decode: %v", err)
				}
				lease.Cancel()
				if distributed {
					_, _, lease, err = peer.PickInPDPool("public", body, routing.PDDecode, nil)
					lease.Cancel()
					if !errors.Is(err, routing.ErrAllAtCapacity) {
						t.Fatalf("decode distributed slot was not held: %v", err)
					}
				}
				if stream {
					wire := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n" +
						"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
						"data: [DONE]\n\n"
					return &backend.Response{StatusCode: 200, Stream: io.NopCloser(strings.NewReader(wire))}, nil
				}
				return &backend.Response{StatusCode: 200, Body: []byte(pdTestResponse)}, nil
			})
			var cfg *config.Config
			s, cfg = newPDTestServer(t, config.DisaggregatedPDConfig{Enabled: true, KVTransferField: "custom_kv"}, route, adapter)
			var err error
			peer, err = routing.NewScheduler(route, registry.New(cfg, registry.Options{}), estimate.New())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(peer.Close)
			s.EnableCache(mustTestCache(t))
			body := strings.Replace(pdTestRequest, `"stream_options":{"include_usage":true},`, "", 1)
			w := sendPDTest(t, t.Context(), s, body)
			if w.Code != 200 || w.Header().Get(pdModeHeader) != pdDisaggregated ||
				w.Header().Get(pdPrefillHeader) != "p" || w.Header().Get(pdDecodeHeader) != "d" || w.Body.String() != pdTestResponse {
				t.Fatalf("wrong JSON delivery: %d %v %s", w.Code, w.Header(), w.Body.String())
			}
			hit := sendPDTest(t, t.Context(), s, body)
			if hit.Code != 200 || hit.Header().Get("X-Cache-Status") != cacheStatusHit || hit.Header().Get(pdModeHeader) != "" || len(calls) != 2 {
				t.Fatalf("cache should bypass both stages: %d %v %v", hit.Code, hit.Header(), calls)
			}
			streamBody := strings.Replace(pdTestRequest, `"model":`, `"stream":true,"model":`, 1)
			streamBody = strings.Replace(streamBody, "Count these", "List these", 1)
			w = sendPDTest(t, t.Context(), s, streamBody)
			if w.Code != 200 || !strings.Contains(w.Body.String(), "data: [DONE]") || w.Header().Get(pdModeHeader) != pdDisaggregated ||
				strings.Join(calls, "") != "pdpd" {
				t.Fatalf("wrong SSE delivery: %d %v %v %s", w.Code, w.Header(), calls, w.Body.String())
			}
		})
	}
}

func TestDisaggregatedPDPrefillUsesConfirmedBlocks(t *testing.T) {
	route := routing.DefaultConfig()
	route.Weights = routing.Weights{PrefixAffinity: 1}
	var calls []string
	s, cfg := newPDTestServer(t, config.DisaggregatedPDConfig{Enabled: true}, route, func(_ context.Context, id string, _ []byte, _ bool) (*backend.Response, error) {
		calls = append(calls, id)
		if id == "p2" {
			return &backend.Response{StatusCode: 200, Body: []byte(`{"kv_transfer_params":{"remote_engine_id":"p2"}}`)}, nil
		}
		return &backend.Response{StatusCode: 200, Body: []byte(pdTestResponse)}, nil
	})
	model := cfg.Models[0]
	model.Endpoints = append(model.Endpoints, config.EndpointConfig{ID: "p2", URL: "http://localhost:3", Role: config.EndpointPrefill})
	s.reg.UpsertModel(model)
	dir := prefix.NewDirectory(prefix.Options{BlockRunes: 512})
	s.EnablePrefixAffinity(dir)
	events := dir.EnableKVEvents(t.Context(), prefix.KVEventsOptions{Push: true})
	t.Cleanup(events.Close)
	events.SetTargets([]prefix.KVEventTarget{{InstanceID: "p2", RouteModel: "public", EngineModel: "engine"}})
	body := `{"model":"public","messages":[{"role":"system","content":"` + strings.Repeat("档", 8192) +
		`"},{"role":"user","content":"test"}],"max_tokens":16}`
	normalized, err := normalizeMessages([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := events.Push(prefix.KVEvent{Type: prefix.BlockStored, TimestampNS: 1, InstanceID: "p2",
		Model: "engine", BlockHashes: prefix.BuildBlockChain(normalized, "engine", 512).Keys()}); err != nil {
		t.Fatal(err)
	}
	w := sendPDTest(t, t.Context(), s, body)
	if w.Code != 200 || w.Header().Get(pdModeHeader) != pdDisaggregated || strings.Join(calls, ",") != "p2,d" {
		t.Fatalf("known KV should choose p2 for prefill: %v %v %s", calls, w.Header(), w.Body.String())
	}
}

func TestDisaggregatedPDFallbackTimeoutAndCancellation(t *testing.T) {
	noFallback := false
	for _, tc := range []struct {
		name        string
		pd          config.DisaggregatedPDConfig
		prefill     func(context.Context, context.CancelFunc) (*backend.Response, error)
		code        int
		mode        string
		wantPrefill bool
		wantDecode  bool
	}{
		{"short", config.DisaggregatedPDConfig{Enabled: true, MinPromptTokens: 1024}, nil, 200, pdUnified, false, true},
		{"timeout", config.DisaggregatedPDConfig{Enabled: true, PrefillTimeoutMS: 30}, func(ctx context.Context, _ context.CancelFunc) (*backend.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, 200, pdFallback, true, true},
		{"malformed", config.DisaggregatedPDConfig{Enabled: true}, func(context.Context, context.CancelFunc) (*backend.Response, error) {
			return &backend.Response{StatusCode: 200, Body: []byte(`{"kv_transfer_params":null}`)}, nil
		}, 200, pdFallback, true, true},
		{"strict", config.DisaggregatedPDConfig{Enabled: true, FallbackToUnified: &noFallback}, func(context.Context, context.CancelFunc) (*backend.Response, error) {
			return &backend.Response{StatusCode: 503}, nil
		}, 502, pdDisaggregated, true, false},
		{"canceled", config.DisaggregatedPDConfig{Enabled: true}, func(ctx context.Context, cancel context.CancelFunc) (*backend.Response, error) {
			cancel()
			<-ctx.Done()
			return nil, ctx.Err()
		}, 200, pdDisaggregated, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			prefill, decode := false, false
			s, _ := newPDTestServer(t, tc.pd, routing.DefaultConfig(), func(call context.Context, id string, body []byte, _ bool) (*backend.Response, error) {
				if id == "p" {
					prefill = true
					return tc.prefill(call, cancel)
				}
				decode = true
				if strings.Contains(string(body), "kv_transfer_params") {
					t.Fatalf("unified path forwarded transfer field: %s", body)
				}
				return &backend.Response{StatusCode: 200, Body: []byte(pdTestResponse)}, nil
			})
			body := strings.Replace(pdTestRequest, `"opaque":`, `"kv_transfer_params":{"do_remote_decode":true},"opaque":`, 1)
			w := sendPDTest(t, ctx, s, body)
			if w.Code != tc.code || w.Header().Get(pdModeHeader) != tc.mode || prefill != tc.wantPrefill || decode != tc.wantDecode {
				t.Fatalf("HTTP %d, mode %s, prefill=%t decode=%t: %s", w.Code, w.Header().Get(pdModeHeader), prefill, decode, w.Body.String())
			}
		})
	}
}

func TestExtremePDContinuesAfterSoftSLOExpiry(t *testing.T) {
	const ttft = 80 * time.Millisecond
	route := routing.DefaultConfig()
	route.MaxConcurrencyPerInstance = 1
	route.Queue.Enabled = true
	route.Queue.MaxWaitMS = 1000
	route.Queue.RetryIntervalMS = 10
	route.Queue.SLO = &routing.QueueSLOConfig{ShedExpired: true, TopPriority: 3,
		Default: routing.QueueSLOTarget{Tier: "silver", TTFT: ttft, TPOT: time.Second, Priority: 2}}
	entered, release := make(chan struct{}), make(chan struct{})
	s, cfg := newPDTestServer(t, config.DisaggregatedPDConfig{Enabled: true}, route,
		func(ctx context.Context, id string, _ []byte, _ bool) (*backend.Response, error) {
			if id == "p" {
				close(entered)
				select {
				case <-release:
					return &backend.Response{StatusCode: 200, Body: []byte(`{"kv_transfer_params":{"position":1}}`)}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			wire := extremeSSE("content", "completed", "") + extremeSSE("", "", "stop") +
				"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":1,\"total_tokens\":11}}\n\n" + closureDone
			return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}},
				Stream: io.NopCloser(strings.NewReader(wire))}, nil
		})
	cfg.Routing.Queue.SLO = config.QueueSLOConf{Enabled: true, DefaultTier: "silver", DeductEstimatedPrefill: true,
		Tiers: map[string]config.QueueSLOTier{"silver": {TTFTMS: int(ttft.Milliseconds()), TPOTMS: 1000, Priority: 2}}}
	_, _, busy, err := s.sched.PickInPDPool("public", []byte(pdTestRequest), routing.PDDecode, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Cancel()
	gateway := httptest.NewServer(s.Handler())
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	body := strings.Replace(pdTestRequest, `"model":`, `"stream":true,"model":`, 1)
	req := extremeRequest(t, ctx, http.MethodPost, gateway.URL+extremeChat, strings.NewReader(body))
	results := make(chan extremeReply, 1)
	errs := make(chan error, 1)
	go func() {
		resp, err := gateway.Client().Do(req)
		if err != nil {
			errs <- err
			return
		}
		defer resp.Body.Close()
		wire, err := io.ReadAll(resp.Body)
		if err != nil {
			errs <- err
			return
		}
		results <- extremeReply{resp.StatusCode, resp.Header, wire}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("prefill did not start")
	}
	time.Sleep(ttft + 20*time.Millisecond)
	close(release)
	q := s.sched.Queue()
	for q.Depth(routing.LaneShort)+q.Depth(routing.LaneLong) == 0 {
		select {
		case response := <-results:
			t.Fatalf("prefilled request rejected before decode became available: %d %s", response.status, response.body)
		case err := <-errs:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal("prefilled request never entered the decode queue")
		case <-time.After(time.Millisecond):
		}
	}
	busy.Cancel()
	select {
	case reply := <-results:
		reply.expect(t, http.StatusOK, "")
		received := extremeParseSSE(t, reply.body)
		if received.content != "completed" || received.done != 1 || received.errors != 0 {
			t.Fatalf("incomplete decode: %+v", received)
		}
	case err := <-errs:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("decode did not finish")
	}
	extremeWait(t, "late SLO observation", func() bool {
		return extremeCounter(t, s, "routecache_slo_requests_total", map[string]string{"tier": "silver", "outcome": "missed_ttft"}) == 1
	})
}
