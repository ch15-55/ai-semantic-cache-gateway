package api

import (
	"bytes"
	"context"
	"encoding/base64"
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

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

const overlapQuestion = "跨副本共享缓存层里的条目，默认会保留多长时间？"

type overlapTestAdapter struct {
	started          chan struct{}
	cancelSeen       chan struct{}
	release          chan struct{}
	stream           io.ReadCloser
	waitCancel       bool
	fail             error
	failOnCancel     error
	responseOnCancel bool
	calls            atomic.Int64
}

func (a *overlapTestAdapter) Do(ctx context.Context, id, _ string, _ []byte, wantStream bool) (*backend.Response, error) {
	if a.calls.Add(1) == 1 {
		close(a.started)
	}
	if a.fail != nil {
		return nil, a.fail
	}
	if !wantStream {
		return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: []byte(`{"choices":[{"message":{"content":"upstream"}}]}`), EndpointID: id}, nil
	}
	if a.waitCancel {
		<-ctx.Done()
		if a.cancelSeen != nil {
			close(a.cancelSeen)
		}
		if a.release != nil {
			<-a.release
		}
		cancelErr := ctx.Err()
		if a.failOnCancel != nil {
			cancelErr = a.failOnCancel
		}
		if a.responseOnCancel {
			return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: a.stream, EndpointID: id}, cancelErr
		}
		return nil, cancelErr
	}
	stream := a.stream
	if stream == nil {
		stream = io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"upstream\"}}]}\n\ndata: [DONE]\n\n"))
	}
	return &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: stream, EndpointID: id}, nil
}
func (*overlapTestAdapter) Health(context.Context, string, string) error { return nil }

type overlapDrain struct {
	entered, release chan struct{}
	once             sync.Once
	closed           atomic.Bool
}

func (r *overlapDrain) Read([]byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return 0, io.EOF
}
func (r *overlapDrain) Close() error { r.closed.Store(true); return nil }

func overlapSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("barrier timed out")
	}
}

func overlapFixture(t *testing.T, adapter backend.Adapter, enabled, hit bool, configure ...func(*cache.Options)) (*Server, chan struct{}, chan struct{}, *bytes.Buffer) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var pointMu sync.Mutex
	var storedPoints []map[string]any
	deps := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/embed":
			fmt.Fprint(w, `{"data":[{"embedding":[1,0,0],"index":0}]}`)
		case "/rerank":
			var request struct {
				Model string `json:"model"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
				return
			}
			if request.Model == "fixture-reranker-error" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":4}]}`)
		case "/collections/l3/points":
			var put struct {
				Points []map[string]any `json:"points"`
			}
			if err := json.NewDecoder(r.Body).Decode(&put); err != nil {
				t.Error(err)
				return
			}
			pointMu.Lock()
			storedPoints = put.Points
			pointMu.Unlock()
			fmt.Fprint(w, `{"result":{"status":"completed"},"status":"ok"}`)
		case "/collections/l3/points/scroll":
			pointMu.Lock()
			defer pointMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": storedPoints, "next_page_offset": nil}, "status": "ok"})
		case "/collections/l3/index":
			fmt.Fprint(w, `{"result":{"status":"completed"},"status":"ok"}`)
		case "/collections/l3/points/query":
			var q struct {
				Filter struct {
					Must []struct {
						Key   string `json:"key"`
						Match struct {
							Value any `json:"value"`
						} `json:"match"`
					} `json:"must"`
				} `json:"filter"`
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
				t.Error(err)
				return
			}
			once.Do(func() { close(entered) })
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			points := []map[string]any{}
			if hit {
				pointMu.Lock()
				for _, point := range storedPoints {
					result := make(map[string]any, len(point)+1)
					for key, value := range point {
						result[key] = value
					}
					result["score"] = 1
					points = append(points, result)
				}
				pointMu.Unlock()
			}
			if hit && len(points) == 0 {
				value := []byte(`{"choices":[{"message":{"role":"assistant","content":"cached"}}]}`)
				payload := map[string]any{"entry_kind": "routecache_semantic", "profile_identity_version": "v2",
					"question": overlapQuestion, "evidence": "", "session": "",
					"slots": map[string]string{"negation": "false", "cache_layer": "l2", "question_fact": "cache/l2/lifetime"},
					"value": base64.StdEncoding.EncodeToString(value), "content_type": "application/json",
					"stored_at": time.Now().Add(-time.Minute).Unix(), "expires_at": time.Now().Add(time.Hour).Unix()}
				for _, condition := range q.Filter.Must {
					if strings.HasSuffix(condition.Key, "_scope") {
						payload[condition.Key] = condition.Match.Value
					}
				}
				points = append(points, map[string]any{"id": "candidate-0", "score": 1, "payload": payload})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": points}, "status": "ok"})
		default:
			t.Errorf("unexpected dependency: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(deps.Close)
	stage1 := false
	opts := cache.DefaultOptions()
	opts.Semantic = &cache.SemanticOptions{Enabled: true, Mode: "enforce", KnowledgeRevision: "kb", QueryBudget: time.Second,
		ContextWindowTokens: 128, ChunkTokens: 64, ProfileQueueCapacity: 4, MaxEntries: 4, TTL: time.Hour,
		DenseCandidates: 2, SparseCandidates: 2, FusedCandidates: 2, RerankCandidates: 2,
		Stage1: cache.Stage1Options{Enabled: &stage1}, Score: cache.SemanticScoreOptions{Question: 1, Threshold: .55, Margin: .05},
		Embedding:   cache.SemanticServiceOptions{Endpoint: deps.URL + "/embed", Model: "fixture-embedding", Timeout: time.Second},
		Reranker:    cache.SemanticServiceOptions{Endpoint: deps.URL + "/rerank", Model: "fixture-reranker", Timeout: time.Second},
		VectorStore: cache.SemanticVectorStoreOptions{Driver: "qdrant", Address: deps.URL, Collection: "l3"}}
	for _, configureOptions := range configure {
		configureOptions(&opts)
	}
	o, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := queueTestServer(t, adapter, func(q *routing.QueueConfig) { q.Enabled = false }, nil)
	s.cfg.Load().Cache.L3 = &config.SemanticCacheConfig{Enabled: true, Mode: "enforce", QueryBudgetMS: 1000, OverlapUpstream: enabled}
	s.EnableCache(o)
	var output bytes.Buffer
	s.log = accesslog.New(&output, accesslog.LevelInfo)
	return s, entered, release, &output
}

func overlapRequest(s *Server, ctx context.Context) (*httptest.ResponseRecorder, <-chan struct{}) {
	return overlapRequestStream(s, ctx, true)
}

type overlapResponseWriter struct{ *httptest.ResponseRecorder }

func (*overlapResponseWriter) SetWriteDeadline(time.Time) error { return nil }

func overlapRequestStream(s *Server, ctx context.Context, stream bool) (*httptest.ResponseRecorder, <-chan struct{}) {
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":"m1","messages":[{"role":"user","content":%q}],"stream":%t,"temperature":0,"max_tokens":64}`, overlapQuestion, stream))).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	w, done := httptest.NewRecorder(), make(chan struct{})
	go func() { defer close(done); s.handleChatCompletions(&overlapResponseWriter{w}, r) }()
	return w, done
}

func overlapWork(t *testing.T, s *Server, expected int64) {
	t.Helper()
	var work int64
	for _, id := range []string{"a", "b"} {
		work += s.reg.Get(id).LiveWorkSnapshot().Concurrency
	}
	if work != expected {
		t.Fatalf("actual concurrency=%d want=%d", work, expected)
	}
}

func TestSemanticOverlapMissUsesOnlyOriginalUpstreamAndDefaultStaysSerial(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{})}
			s, lookup, release, output := overlapFixture(t, a, enabled, false)
			w, done := overlapRequest(s, context.Background())
			overlapSignal(t, lookup)
			if enabled {
				overlapSignal(t, a.started)
				select {
				case <-done:
					t.Fatal("wrote/finished before semantic verdict")
				default:
				}
			} else {
				select {
				case <-a.started:
					t.Fatal("default started upstream before semantic verdict")
				default:
				}
			}
			close(release)
			overlapSignal(t, done)
			if a.calls.Load() != 1 || w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") {
				t.Fatalf("calls=%d code=%d body=%s log=%s", a.calls.Load(), w.Code, w.Body, output)
			}
			overlapWork(t, s, 0)
		})
	}
}

func TestSemanticOverlapHitWaitsForDoOrResponseCloseBeforeWorkRelease(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(fmt.Sprint(headers), func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: !headers, cancelSeen: make(chan struct{}), release: make(chan struct{})}
			drain := &overlapDrain{entered: make(chan struct{}), release: make(chan struct{})}
			if headers {
				a.stream = drain
			}
			s, lookup, release, output := overlapFixture(t, a, true, true)
			w, done := overlapRequest(s, context.Background())
			overlapSignal(t, lookup)
			overlapSignal(t, a.started)
			close(release)
			if headers {
				overlapSignal(t, drain.entered)
			} else {
				overlapSignal(t, a.cancelSeen)
			}
			overlapWork(t, s, 1)
			select {
			case <-done:
				t.Fatal("released response before RPC/Close completed")
			default:
			}
			if headers {
				close(drain.release)
			} else {
				close(a.release)
			}
			overlapSignal(t, done)
			if w.Code != 200 || w.Header().Get("X-Cache-Status") != "HIT" || w.Header().Get("X-Backend-Id") != "" || !strings.Contains(w.Body.String(), "cached") {
				t.Fatalf("cache response: code=%d header=%v body=%s log=%s", w.Code, w.Header(), w.Body, output)
			}
			if headers && !drain.closed.Load() {
				t.Fatal("actual upstream not closed")
			}
			if a.calls.Load() != 1 {
				t.Fatal("duplicate upstream")
			}
			overlapWork(t, s, 0)
			for _, id := range []string{"a", "b"} {
				view := s.reg.Get(id).Snapshot()
				if view.Signals.EWMAErrorRate != 0 || view.Signals.EWMASamples != 0 {
					t.Fatalf("cache cancel trained backend: %+v", view.Signals)
				}
			}
		})
	}
}

func TestSemanticOverlapCacheHitCanSurviveRouteFailure(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, a, true, true)
	saturate(t, s, s.reg)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	close(release)
	overlapSignal(t, done)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 0 {
		t.Fatalf("code=%d calls=%d body=%s log=%s", w.Code, a.calls.Load(), w.Body, output)
	}
}

func TestSemanticOverlapClientCancelDrainsBothTasks(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true}
	s, lookup, release, output := overlapFixture(t, a, true, false)
	ctx, cancel := context.WithCancel(context.Background())
	w, done := overlapRequest(s, ctx)
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	cancel()
	close(release)
	overlapSignal(t, done)
	_ = w // A disconnected client has no response status to receive.
	var event map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &event); err != nil || event["status"] != float64(statusClientClosedRequest) || event["terminal"] != "client_canceled" {
		t.Fatalf("cancellation attribution: err=%v log=%s", err, output)
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapHitPreservesEarlierRealUpstreamFailure(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), fail: io.ErrUnexpectedEOF}
	s, lookup, release, output := overlapFixture(t, a, true, true)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, done)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") {
		t.Fatalf("cached response lost: %s log=%s", w.Body, output)
	}
	var errors float64
	for _, id := range []string{"a", "b"} {
		errors += s.reg.Get(id).Snapshot().Signals.EWMAErrorRate
	}
	if errors == 0 || !bytes.Contains(output.Bytes(), []byte(`"semantic_overlap_upstream_failed_before_cache_selection":true`)) {
		t.Fatalf("real upstream error hidden: %s", output)
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapSameKeyHasOneLeaderUpstream(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true}
	s, lookup, release, _ := overlapFixture(t, a, true, true)
	first, firstDone := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	replies := []*httptest.ResponseRecorder{first}
	done := []<-chan struct{}{firstDone}
	for range 5 {
		w, closed := overlapRequest(s, context.Background())
		replies = append(replies, w)
		done = append(done, closed)
	}
	close(release)
	for i, closed := range done {
		overlapSignal(t, closed)
		if replies[i].Code != 200 || !strings.Contains(replies[i].Body.String(), "cached") {
			t.Fatalf("waiter%d lost entry: %s", i, replies[i].Body)
		}
	}
	if a.calls.Load() != 1 {
		t.Fatalf("same-key upstream calls=%d", a.calls.Load())
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapLookupPanicIsReturnedToHandlerOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	o := newSemanticOverlap(ctx, func() cache.SemanticLookupResult { panic("fixture panic") }, cancel)
	defer o.close()
	result := o.wait()
	if result.panicked != "fixture panic" || context.Cause(o.ctx) != errSemanticLookupPanic {
		t.Fatalf("lookup panic lost: %+v", result)
	}
}

type overlapRetryAdapter struct {
	probeAdapter
	first chan struct{}
	once  sync.Once
}

func (a *overlapRetryAdapter) Do(ctx context.Context, id, url string, body []byte, stream bool) (*backend.Response, error) {
	resp, err := a.probeAdapter.Do(ctx, id, url, body, stream)
	a.once.Do(func() { close(a.first) })
	return resp, err
}

func TestSemanticOverlapMissRetryIsAfterVerdictAndNeverOverlaps(t *testing.T) {
	a := &overlapRetryAdapter{probeAdapter: probeAdapter{status: map[string]int{"a": 503}}, first: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, a, true, false)
	preferNodeA(t, s.reg)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.first)
	_, events := a.snapshot()
	if len(events) != 1 {
		t.Fatalf("retry before semantic verdict: %+v", events)
	}
	close(release)
	overlapSignal(t, done)
	peak, events := a.snapshot()
	if w.Code != 200 || len(events) != 2 || peak != 1 || events[1].Start.Before(events[0].End) {
		t.Fatalf("retry overlaps/lost response: events=%+v code=%d log=%s", events, w.Code, output)
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapParallelSpanIsNotAddedTwice(t *testing.T) {
	p, origin := testTimeline()
	p.semanticParallel = true
	p.markCacheSemanticDone(origin.Add(time.Second))
	for _, phase := range p.phaseValues() {
		if phase.name == phaseCacheSemantic {
			t.Fatal("parallel lookup double counted as additive latency")
		}
	}
}

func TestSemanticOverlapCacheCancelDoesNotHideNonCancellationError(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true, failOnCancel: io.ErrUnexpectedEOF}
	s, lookup, release, output := overlapFixture(t, a, true, true)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, done)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") {
		t.Fatalf("cache winner lost: %s", output)
	}
	var failureRate float64
	for _, id := range []string{"a", "b"} {
		failureRate += s.reg.Get(id).Snapshot().Signals.EWMAErrorRate
	}
	if failureRate == 0 {
		t.Fatalf("cache-won context cause hid a non-cancellation fault: %s", output)
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapClientCancelResponseClosesBeforeInflightRelease(t *testing.T) {
	drain := &overlapDrain{entered: make(chan struct{}), release: make(chan struct{})}
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true, responseOnCancel: true, stream: drain}
	s, lookup, release, _ := overlapFixture(t, a, true, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, done := overlapRequest(s, ctx)
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	cancel()
	close(release)
	overlapSignal(t, drain.entered)
	overlapWork(t, s, 1)
	close(drain.release)
	overlapSignal(t, done)
	if !drain.closed.Load() {
		t.Fatal("returned canceled response not closed")
	}
	overlapWork(t, s, 0)
}

func TestSemanticOverlapIneligiblePathsStaySerial(t *testing.T) {
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprint("live=", live), func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{})}
			s, lookup, release, output := overlapFixture(t, a, true, false)
			if live {
				s.cfg.Load().Cache.Singleflight.DeliveryMode = "live_fanout"
			}
			w, done := overlapRequestStream(s, context.Background(), live)
			overlapSignal(t, lookup)
			select {
			case <-a.started:
				t.Fatal("ineligible request started upstream before semantic lookup returned")
			default:
			}
			close(release)
			overlapSignal(t, done)
			if w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || bytes.Contains(output.Bytes(), []byte(`"semantic_overlap_enabled":true`)) {
				t.Fatalf("fallback changed: code=%d body=%s log=%s", w.Code, w.Body, output)
			}
			overlapWork(t, s, 0)
		})
	}
}
