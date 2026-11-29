package api

import (
	"context"
	"encoding/json"
	"errors"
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
	"maas-smart-gateway/internal/routing"
)

func TestRequestExecutionStagedOverlapDoesNotWaitForPlan(t *testing.T) {
	for _, verdict := range []cache.SemanticStage1Verdict{"", cache.SemanticStage1Candidates, cache.SemanticStage1Escalate} {
		e := &requestExecution{done: make(chan struct{}), lookupPriority: true}
		var progress chan cache.SemanticStage1Decision
		if verdict != "" {
			progress = make(chan cache.SemanticStage1Decision, 1)
			progress <- cache.SemanticStage1Decision{Verdict: verdict}
		}
		got, ready := e.awaitStagedDispatch(context.Background(), progress)
		want := string(verdict)
		if want == "" {
			want = "unknown"
		}
		if ready || got != want {
			t.Fatalf("invented final lookup/Stage1: %q %t", got, ready)
		}
	}
}

func TestRequestExecutionStagedOverlapHeadersRetainLookupPriority(t *testing.T) {
	release := make(chan struct{})
	var canceled atomic.Int64
	e := newRequestExecutionWithLookupPriority(context.Background(), func() cache.SemanticLookupResult {
		<-release
		return cache.SemanticLookupResult{Hit: true}
	}, func() { canceled.Add(1) }, true)
	e.upstreamReturned()
	if e.ready() || canceled.Load() != 0 || e.generationContext().Err() != nil {
		t.Fatal("early headers abandoned proof")
	}
	close(release)
	if !e.wait().lookup.Hit || context.Cause(e.generationContext()) != errSemanticCacheWon {
		t.Fatal("lost complete HIT")
	}
	e.upstreamReturned()
	if !e.wait().lookup.Hit {
		t.Fatal("winner selected twice")
	}
	e.close()
	e.close()
	if canceled.Load() != 2 {
		t.Fatalf("cleanup not idempotent: %d", canceled.Load())
	}
}

type stagedOverlapStream struct {
	reader                io.Reader
	reads, closes         atomic.Int64
	closeEntered, release chan struct{}
	once                  sync.Once
}

func (r *stagedOverlapStream) Read(p []byte) (int, error) { r.reads.Add(1); return r.reader.Read(p) }
func (r *stagedOverlapStream) Close() error {
	r.closes.Add(1)
	if r.closeEntered != nil {
		r.once.Do(func() { close(r.closeEntered) })
	}
	if r.release != nil {
		<-r.release
	}
	return nil
}
func stagedOverlapResponse() *stagedOverlapStream {
	return &stagedOverlapStream{reader: strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"upstream\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")}
}

func stagedOverlapCleanup(t *testing.T, channels ...chan struct{}) {
	t.Helper()
	t.Cleanup(func() {
		for _, channel := range channels {
			select {
			case <-channel:
			default:
				close(channel)
			}
		}
	})
}

func TestRequestExecutionStagedOverlapHandlerMissReusesOnlyDo(t *testing.T) {
	stream := stagedOverlapResponse()
	a := &overlapTestAdapter{started: make(chan struct{}), stream: stream}
	s, lookup, release, output := stagedCandidateFixture(t, a, false)
	stagedOverlapCleanup(t, release)
	s.cfg.Load().Cache.L3.OverlapUpstream = true
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	overlapWork(t, s, 1)
	if stream.reads.Load() != 0 {
		t.Fatal("unresolved provenance exposed body")
	}
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || a.calls.Load() != 1 || stream.closes.Load() != 1 || row["request_execution_staged_overlap"] != true || row["request_execution_lookup_abandoned"] != false {
		t.Fatalf("MISS did not reuse sole Do: %v", row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedOverlapHandlerHitClosesBeforeWorkRelease(t *testing.T) {
	stream := stagedOverlapResponse()
	stream.closeEntered, stream.release = make(chan struct{}), make(chan struct{})
	a := &overlapTestAdapter{started: make(chan struct{}), stream: stream}
	s, lookup, release, output := stagedCandidateFixture(t, a, true)
	stagedOverlapCleanup(t, release, stream.release)
	s.cfg.Load().Cache.L3.OverlapUpstream = true
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, stream.closeEntered)
	overlapWork(t, s, 1)
	select {
	case <-done:
		t.Fatal("replayed before Close returned")
	default:
	}
	close(stream.release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	// M3 Close is allowed to drain the discarded reader; none of those bytes
	// may become the client response.
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || strings.Contains(w.Body.String(), "upstream") || stream.closes.Load() != 1 || a.calls.Load() != 1 || row["request_execution_selected_outcome"] != "cache" || row["request_execution_lookup_abandoned"] != false {
		t.Fatalf("HIT/Close ownership changed: %v", row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedOverlapHandlerEarlyErrorStillAllowsHit(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), fail: io.ErrUnexpectedEOF}
	s, lookup, release, output := stagedCandidateFixture(t, a, true)
	stagedOverlapCleanup(t, release)
	s.cfg.Load().Cache.L3.OverlapUpstream = true
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 1 || row["semantic_overlap_upstream_failed_before_cache_selection"] != true {
		t.Fatalf("lost HIT or real error accounting: %v", row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedOverlapHandlerCancelAndBudget(t *testing.T) {
	for _, cancelClient := range []bool{true, false} {
		t.Run(map[bool]string{true: "client_cancel", false: "original_budget"}[cancelClient], func(t *testing.T) {
			stream := stagedOverlapResponse()
			a := &overlapTestAdapter{started: make(chan struct{}), stream: stream}
			s, lookup, release, output := stagedCandidateFixture(t, a, true)
			stagedOverlapCleanup(t, release)
			s.cfg.Load().Cache.L3.OverlapUpstream = true
			s.cfg.Load().Cache.L3.QueryBudgetMS = 500
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w, done := overlapRequest(s, ctx)
			overlapSignal(t, lookup)
			overlapSignal(t, a.started)
			if cancelClient {
				cancel()
			}
			overlapSignal(t, done)
			close(release)
			row := stagedRow(t, output)
			if a.calls.Load() != 1 || stream.closes.Load() != 1 || row["request_execution_lookup_joined"] != true {
				t.Fatalf("pending work leaked: %v", row)
			}
			if cancelClient {
				if row["status"] != float64(statusClientClosedRequest) {
					t.Fatalf("lost 499: %v", row)
				}
			} else if w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || row["semantic_timeout"] != true {
				t.Fatalf("budget did not reuse existing Do: %v", row)
			}
			overlapWork(t, s, 0)
		})
	}
}

func TestRequestExecutionStagedOverlapRealHTTPHeadersThenHit(t *testing.T) {
	headers, canceled := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		close(headers)
		<-r.Context().Done()
		close(canceled)
	}))
	defer upstream.Close()
	a := &requestExecutionHandoffHTTP{inner: backend.NewHTTPAdapterWithTimeout(time.Second), endpoint: upstream.URL, entered: make(chan context.Context, 1), wrote: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, a, true, true)
	stagedOverlapCleanup(t, release)
	s.cfg.Load().Cache.L3.ExecutionCore = "staged"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, done := overlapRequest(s, ctx)
	overlapSignal(t, lookup)
	overlapSignal(t, headers)
	close(release)
	overlapSignal(t, done)
	overlapSignal(t, canceled)
	row := stagedRow(t, output)
	if a.calls.Load() != 1 || a.writes.Load() != 1 || a.writeErrors.Load() != 0 || w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || row["request_execution_selected_outcome"] != "cache" {
		t.Fatalf("real early headers displaced HIT: %v", row)
	}
	if !errors.Is(context.Cause(<-a.entered), errSemanticCacheWon) {
		t.Fatal("unused HTTP generation was not canceled")
	}
	overlapWork(t, s, 0)
}

type liveCancelReader struct {
	ctx                 context.Context
	body                io.Reader
	readStarted, closed chan struct{}
	readOnce, closeOnce sync.Once
	closes              atomic.Int64
}

func (r *liveCancelReader) Read(p []byte) (int, error) {
	r.readOnce.Do(func() { close(r.readStarted) })
	if r.body != nil {
		return r.body.Read(p)
	}
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	case <-r.closed:
		return 0, io.EOF
	}
}
func (r *liveCancelReader) Close() error {
	r.closeOnce.Do(func() { r.closes.Add(1); close(r.closed) })
	return nil
}

type liveCancelHeadersAdapter struct {
	entered     chan context.Context
	headers     chan struct{}
	releaseOnce sync.Once
	stream      atomic.Pointer[liveCancelReader]
	calls       atomic.Int64
	blockBody   bool
}

func (a *liveCancelHeadersAdapter) release()                                     { a.releaseOnce.Do(func() { close(a.headers) }) }
func (a *liveCancelHeadersAdapter) Health(context.Context, string, string) error { return nil }
func (a *liveCancelHeadersAdapter) Do(ctx context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls.Add(1)
	reader := &liveCancelReader{ctx: ctx, readStarted: make(chan struct{}), closed: make(chan struct{})}
	if !a.blockBody {
		reader.body = strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"surviving-waiter\"}}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
	}
	a.stream.Store(reader)
	a.entered <- ctx
	select {
	case <-a.headers:
		return &backend.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, EndpointID: id, Stream: reader}, nil
	case <-ctx.Done():
		reader.Close()
		return nil, ctx.Err()
	}
}

// JoinLive synchronously registers the waiter using only the public M8
// contract. The leader uses the full production handler; the waiter uses the
// same production subscriber function as the HTTP waiter branch. No private
// subscriber count, sleep-based registration guess or extra sentinel is used.
func TestRequestExecutionLiveFanoutLeaderCancelBeforeHeaders(t *testing.T) {
	for _, core := range []string{"legacy", "modular", "staged"} {
		for _, cancelLast := range []bool{false, true} {
			t.Run(core+map[bool]string{false: "/waiter_completes", true: "/last_waiter_cancels"}[cancelLast], func(t *testing.T) {
				a := &liveCancelHeadersAdapter{entered: make(chan context.Context, 1), headers: make(chan struct{}), blockBody: cancelLast}
				s, _ := queueTestServer(t, a, func(q *routing.QueueConfig) { q.Enabled = false }, nil)
				s.EnableCache(mustTestCache(t))
				s.cfg.Load().Cache.Singleflight.DeliveryMode = "live_fanout"
				s.cfg.Load().Cache.L3 = &config.SemanticCacheConfig{ExecutionCore: core, OverlapUpstream: true}
				leaderCtx, cancelLeader := context.WithCancel(context.Background())
				waiterCtx, cancelWaiter := context.WithCancel(context.Background())
				t.Cleanup(func() {
					cancelLeader()
					cancelWaiter()
					a.release()
					if stream := a.stream.Load(); stream != nil {
						stream.Close()
					}
				})
				body := strings.ReplaceAll(streamChatBody, `"hi"`, `"fanout-cancel-before-headers"`)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)).WithContext(leaderCtx)
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer sk-test")
				var chat chatRequest
				if err := json.Unmarshal([]byte(body), &chat); err != nil {
					t.Fatal(err)
				}
				model := s.cfg.Load().Models[0]
				exact, err := s.buildLookup(chat.Model, &model, []byte(body), chat, req)
				if err != nil {
					t.Fatal(err)
				}
				leaderDone := make(chan struct{})
				go func() { defer close(leaderDone); s.handleChatCompletions(newSynchronizedFlushWriter(), req) }()
				var producer context.Context
				select {
				case producer = <-a.entered:
				case <-time.After(3 * time.Second):
					t.Fatal("leader did not enter Do")
				}
				joined, err := s.cache.JoinLive(waiterCtx, exact.Key, true, cache.FanoutOptions{MaxJournalBytes: 16384, MaxSubscribers: 4, MaxSubscriberQueueBytes: 4096, MaxTotalQueueBytes: 16384, MaxActiveFlights: 8})
				if err != nil || joined.Status != cache.JoinWaiter || joined.Subscription == nil {
					t.Fatalf("waiter not synchronously registered: %+v %v", joined, err)
				}
				t.Cleanup(joined.Subscription.Close)
				cancelLeader() // Producer still belongs to the registered waiter.
				if producer.Err() != nil {
					t.Fatal("leader cancellation canceled surviving producer")
				}
				writer := newSynchronizedFlushWriter()
				waiterDone := make(chan struct{})
				fields := map[string]any{}
				go func() {
					defer close(waiterDone)
					s.serveLiveSubscriber(writer, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(waiterCtx), joined.Subscription, fields, time.Now(), "MERGE_WAITER", false)
				}()
				a.release() // Successful headers return after the leader was canceled.
				stream := a.stream.Load()
				if cancelLast {
					overlapSignal(t, stream.readStarted)
					cancelWaiter()
					overlapSignal(t, producer.Done())
				}
				overlapSignal(t, waiterDone)
				overlapSignal(t, leaderDone)
				if a.calls.Load() != 1 || stream.closes.Load() != 1 || s.cache.Stats().InFlight != 0 {
					t.Fatalf("producer/reader/flight leaked: calls=%d closes=%d inFlight=%d", a.calls.Load(), stream.closes.Load(), s.cache.Stats().InFlight)
				}
				overlapWork(t, s, 0)
				if !cancelLast {
					status, body := writer.snapshot()
					if status != http.StatusOK || !strings.Contains(body, "surviving-waiter") {
						t.Fatalf("canceled leader destroyed waiter: status=%d body=%s", status, body)
					}
					assertOneTerminalSSE(t, body, "\n")
				}
			})
		}
	}
}
