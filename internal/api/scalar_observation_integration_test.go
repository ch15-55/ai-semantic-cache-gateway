package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

const scalarSSEBody = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"real\"}}]}\n\ndata: [DONE]\n\n"

// Uses only M3's public HTTPAdapter to establish actual context trace delivery.
func TestScalarHTTPAdapterPropagatesWroteRequest(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "json", true: "sse"}[stream], func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Request-Id") != "scalar-id" {
					t.Error("request ID not propagated")
				}
				_, _ = io.Copy(io.Discard, r.Body)
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, scalarSSEBody)
				} else {
					_, _ = io.WriteString(w, `{"ok":true}`)
				}
			}))
			defer up.Close()
			var writes atomic.Int64
			ctx := backend.WithRequestID(context.Background(), "scalar-id")
			ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
				if info.Err != nil {
					t.Errorf("unexpected request write error: %v", info.Err)
				}
				writes.Add(1)
			}})
			wait := &backend.ConnWait{}
			ctx = backend.WithConnWait(ctx, wait)
			resp, err := backend.NewHTTPAdapter().Do(ctx, "e", up.URL, []byte(`{"model":"m","messages":[]}`), stream)
			if err != nil {
				t.Fatal(err)
			}
			if resp.Stream != nil {
				_, _ = io.Copy(io.Discard, resp.Stream)
			}
			resp.Close()
			if writes.Load() != 1 {
				t.Fatalf("public adapter lost or repeated WroteRequest: %d", writes.Load())
			}
			if !wait.Observed.Load() {
				t.Fatal("existing connection-wait trace was lost")
			}
		})
	}
}

type scalarStaticAdapter struct{ stream, noVisible bool }

func (a *scalarStaticAdapter) Do(ctx context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r := &backend.Response{StatusCode: 200, Header: make(http.Header), EndpointID: id}
	if a.stream {
		r.Header.Set("Content-Type", "text/event-stream")
		body := scalarSSEBody
		if a.noVisible {
			body = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: [DONE]\n\n"
		}
		r.Stream = io.NopCloser(strings.NewReader(body))
	} else {
		r.Body = []byte(`{"choices":[{"message":{"content":"real"}}]}`)
	}
	return r, nil
}
func (*scalarStaticAdapter) Health(context.Context, string, string) error { return nil }

type scalarAccessRecord struct {
	Message      string          `json:"msg"`
	HandlerEnter int64           `json:"handler_enter_unix_ns"`
	Observation  *scalarSnapshot `json:"gateway_observation"`
	VisibleNS    int64           `json:"first_visible_ttft_ns"`
	Status       int             `json:"status"`
}

func scalarHandle(t *testing.T, enabled bool, adapter backend.Adapter, cancel, unauthorized bool) (*httptest.ResponseRecorder, scalarAccessRecord) {
	t.Helper()
	s := phaseTestServer(t, adapter, enabled)
	var log bytes.Buffer
	s.log = accesslog.New(&log, accesslog.LevelInfo)
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(streamChatBody))
	r.Header.Set("Content-Type", "application/json")
	if !unauthorized {
		r.Header.Set("Authorization", "Bearer sk-test")
	}
	if cancel {
		ctx, stop := context.WithCancel(r.Context())
		stop()
		r = r.WithContext(ctx)
	}
	w := httptest.NewRecorder()
	s.handleChatCompletions(w, r)
	var out scalarAccessRecord
	count := 0
	for _, line := range bytes.Split(log.Bytes(), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var record scalarAccessRecord
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatal(err)
		}
		if record.Message == "request" {
			out = record
			count++
		}
	}
	if count != 1 {
		t.Fatalf("request must be logged once: count=%d", count)
	}
	return w, out
}

func TestScalarEnabledOffResponseEquivalence(t *testing.T) {
	for _, stream := range []bool{false, true} {
		off, a := scalarHandle(t, false, &scalarStaticAdapter{stream: stream}, false, false)
		on, b := scalarHandle(t, true, &scalarStaticAdapter{stream: stream}, false, false)
		if a.Observation != nil || a.HandlerEnter != 0 {
			t.Fatal("disabled observer emitted fields")
		}
		if b.Observation == nil || b.HandlerEnter <= 0 {
			t.Fatal("enabled observer missing")
		}
		off.Header().Del("X-Request-Id")
		on.Header().Del("X-Request-Id")
		if off.Code != on.Code || off.Body.String() != on.Body.String() || !reflect.DeepEqual(off.Header(), on.Header()) {
			t.Fatal("observer changed HTTP response")
		}
		o := b.Observation
		if len(o.Attempts) != 1 || o.Attempts[0].Writes != 0 || o.Attempts[0].FirstWrite != nil {
			t.Fatal("stub adapter writes must remain unmeasured")
		}
		if o.ResponseTerminal == nil || o.Finalize.ElapsedNS < o.ResponseTerminal.ElapsedNS {
			t.Fatal("missing terminal/finalize ordering")
		}
		if stream {
			if o.FirstVisible == nil || o.FirstFlush == nil || o.FirstVisible.ElapsedNS != b.VisibleNS || o.FirstFlush.ElapsedNS < o.FirstVisible.ElapsedNS {
				t.Fatalf("visible read/flush not measured: %+v", o)
			}
		} else if o.FirstVisible != nil || o.FirstFlush != nil {
			t.Fatal("nonstream fabricated first visible")
		}
	}
}

func TestScalarErrorCancelAndNoVisible(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		cancel, unauthorized, noVisible bool
		status                          int
	}{
		{"auth", false, true, false, 401}, {"cancel", true, false, false, 499}, {"role_only", false, false, true, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, r := scalarHandle(t, true, &scalarStaticAdapter{stream: true, noVisible: tc.noVisible}, tc.cancel, tc.unauthorized)
			if r.Status != tc.status || r.Observation == nil || r.HandlerEnter <= 0 {
				t.Fatalf("missing terminal record: %+v", r)
			}
			if r.Observation.FirstVisible != nil || r.Observation.FirstFlush != nil {
				t.Fatal("unobserved visible event fabricated")
			}
			if tc.unauthorized && (len(r.Observation.Attempts) != 0 || r.Observation.ResponseTerminal != nil) {
				t.Fatal("early error fabricated dispatch/response witness")
			}
		})
	}
}

func TestScalarCacheReplayHasNoUpstreamEvents(t *testing.T) {
	for _, stream := range []bool{false, true} {
		var output bytes.Buffer
		s := &Server{log: accesslog.New(&output, accesslog.LevelInfo)}
		start := time.Now()
		fields := map[string]any{"request_id": "cache-request", scalarObservationField: &scalarObservation{origin: start}, "handler_enter_unix_ns": start.UnixNano()}
		w := httptest.NewRecorder()
		s.recordCacheHit(fields, cache.LookupResult{Entry: &cache.Entry{Value: []byte(`{"choices":[{"message":{"content":"cached"}}]}`), ContentType: "application/json", StoredAt: start}, Layer: "L2"}, start, w, "cache-request", chatRequest{Stream: stream}, "STORED_HIT")
		var r scalarAccessRecord
		if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &r); err != nil {
			t.Fatal(err)
		}
		if r.Observation == nil || len(r.Observation.Attempts) != 0 || r.Observation.FirstVisible != nil || r.Observation.FirstFlush != nil || r.Observation.ResponseTerminal == nil {
			t.Fatalf("cache path invented upstream/visible events: %+v", r.Observation)
		}
	}
}

func TestScalarLiveSubscriberRecordsOnlyItsDelivery(t *testing.T) {
	cacheStore, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "tenant", Model: "model", ModelRevision: "r", NormalizedMessages: []byte(`[{"role":"user","content":"live"}]`)})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := cacheStore.JoinLive(context.Background(), key, true, cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048})
	if err != nil || joined.Status != cache.JoinLeader {
		t.Fatalf("join: %+v %v", joined, err)
	}
	if !joined.Handle.PublishSSE([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"live\"}}]}\n\n")) || !joined.Handle.PublishSSE([]byte("data: [DONE]\n\n")) {
		t.Fatal("publish failed")
	}
	joined.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	start := time.Now()
	obs := &scalarObservation{origin: start}
	fields := map[string]any{scalarObservationField: obs}
	s := New(&config.Config{}, nil, nil, nil)
	s.serveLiveSubscriber(&deadlineResponseWriter{}, httptest.NewRequest("GET", "/", nil), joined.Subscription, fields, start, "MERGE_WAITER", false)
	snap := obs.snapshot(time.Now())
	if snap.FirstVisible != nil || snap.FirstFlush == nil || snap.ResponseTerminal == nil || snap.TerminalKind != "live_sse_done_flush_return" || len(snap.Attempts) != 0 {
		t.Fatalf("subscriber observation mixed with producer: %+v", snap)
	}
}

func TestScalarSemanticSnapshotOrdinaryScopeAndDefaultOff(t *testing.T) {
	t.Setenv("MAAS_GATEWAY_ENABLE_L3_DIAGNOSTICS", "")
	for _, enabled := range []bool{false, true} {
		var calls atomic.Int64
		deps := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/embed":
				_, _ = io.WriteString(w, `{"data":[{"embedding":[1,0]}]}`)
			case "/collections/l3/points/query":
				_, _ = io.WriteString(w, `{"result":{"points":[]},"status":"ok"}`)
			default:
				t.Errorf("unexpected dependency call: %s", r.URL.Path)
				w.WriteHeader(500)
			}
		}))
		stage1 := false
		opts := cache.DefaultOptions()
		opts.Semantic = &cache.SemanticOptions{Enabled: true, Mode: "enforce", KnowledgeRevision: "kb", QueryBudget: time.Second,
			ContextWindowTokens: 128, ChunkTokens: 64, ProfileQueueCapacity: 4, MaxEntries: 4, TTL: time.Hour,
			DenseCandidates: 2, SparseCandidates: 2, FusedCandidates: 2, RerankCandidates: 2,
			Stage1: cache.Stage1Options{Enabled: &stage1}, Score: cache.SemanticScoreOptions{Question: 1, Threshold: .55, Margin: .05},
			Embedding:   cache.SemanticServiceOptions{Endpoint: deps.URL + "/embed", Model: "embedding", Timeout: time.Second},
			Reranker:    cache.SemanticServiceOptions{Endpoint: deps.URL + "/rerank", Model: "reranker", Timeout: time.Second},
			VectorStore: cache.SemanticVectorStoreOptions{Driver: "qdrant", Address: deps.URL, Collection: "l3"}}
		orch, err := cache.New(opts)
		if err != nil {
			deps.Close()
			t.Fatal(err)
		}
		s := phaseTestServer(t, &scalarStaticAdapter{stream: true}, enabled)
		s.cfg.Load().Cache.L3 = &config.SemanticCacheConfig{Enabled: true, Mode: "enforce", QueryBudgetMS: 1000}
		s.EnableCache(orch)
		var output bytes.Buffer
		s.log = accesslog.New(&output, accesslog.LevelInfo)
		w := doChat(t, s, `{"model":"m1","messages":[{"role":"user","content":"What is the cache lifetime?"}],"stream":true,"temperature":0}`)
		deps.Close()
		if w.Code != 200 {
			t.Fatalf("response changed: %d", w.Code)
		}
		var r map[string]json.RawMessage
		if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &r); err != nil {
			t.Fatal(err)
		}
		if got := len(r["semantic_observation"]) > 0; got != enabled {
			t.Fatalf("scalar opt-in=%t observation=%s", enabled, r["semantic_observation"])
		}
		if len(r["l3_diagnostic"]) != 0 {
			t.Fatal("full trace was widened")
		}
		if calls.Load() != 2 {
			t.Fatalf("observation altered dependency work: %d", calls.Load())
		}
		if enabled && (bytes.Contains(r["semantic_observation"], []byte("lifetime")) || !bytes.Contains(r["semantic_observation"], []byte("embedding"))) {
			t.Fatalf("invalid scalar payload: %s", r["semantic_observation"])
		}
	}
}
