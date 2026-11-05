package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
)

// Reused from the frozen A20 diagnostic. Cancellation after callback entry
// still counts as an invocation; it never proves remote cost zero.
// This fixture pauses only the interface handoff, after the actual handler has
// recorded Do and performed its final nonblocking lookup check. The HTTP work
// itself always uses the production backend.HTTPAdapter.
type requestExecutionHandoffHTTP struct {
	inner               *backend.HTTPAdapter
	endpoint            string
	pauseUntilCancel    bool
	entered             chan context.Context
	wrote               chan struct{}
	once                sync.Once
	calls               atomic.Int64
	writes              atomic.Int64
	writeErrors         atomic.Int64
	canceledAtHTTPEntry atomic.Bool
}

func (a *requestExecutionHandoffHTTP) Do(ctx context.Context, id, _ string, body []byte, stream bool) (*backend.Response, error) {
	a.calls.Add(1)
	a.entered <- ctx
	if a.pauseUntilCancel {
		<-ctx.Done()
	}
	a.canceledAtHTTPEntry.Store(ctx.Err() != nil)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		a.writes.Add(1)
		if info.Err != nil {
			a.writeErrors.Add(1)
		}
		a.once.Do(func() { close(a.wrote) })
	}})
	return a.inner.Do(ctx, id, a.endpoint, body, stream)
}
func (a *requestExecutionHandoffHTTP) Health(ctx context.Context, id, url string) error {
	return a.inner.Health(ctx, id, url)
}

func TestRequestExecutionInvokeHandlerAfterCallbackCanHaveDoWithoutHTTP(t *testing.T) {
	var requests atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		t.Error("a request with canceled HTTP-entry context reached upstream")
	}))
	defer upstream.Close()
	adapter := &requestExecutionHandoffHTTP{inner: backend.NewHTTPAdapterWithTimeout(time.Second), endpoint: upstream.URL,
		pauseUntilCancel: true, entered: make(chan context.Context, 1), wrote: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, adapter, true, true)
	s.cfg.Load().Cache.L3.OverlapUpstream = false
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	select {
	case <-adapter.entered:
	case <-time.After(time.Second):
		t.Fatal("modular core did not hand off Do")
	}
	overlapWork(t, s, 1)
	close(release) // A legitimate HIT cancels generation while handoff is paused.
	overlapSignal(t, done)
	var row map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &row); err != nil {
		t.Fatal(err)
	}
	if row["semantic_overlap_do_calls"] != float64(1) || row["request_execution_pre_adapter_callback_entered"] != true || row["request_execution_pre_adapter_skips"] != nil || adapter.calls.Load() != 1 ||
		!adapter.canceledAtHTTPEntry.Load() || adapter.writes.Load() != 0 || requests.Load() != 0 ||
		w.Code != 200 || !strings.Contains(w.Body.String(), "cached") {
		t.Fatalf("handoff witness mismatch: row=%v HTTP-entry-canceled=%v writes=%d requests=%d response=%s",
			row, adapter.canceledAtHTTPEntry.Load(), adapter.writes.Load(), requests.Load(), w.Body)
	}
	overlapWork(t, s, 0)
	t.Logf("actual handler Do_calls=1; production HTTPAdapter entry already canceled; WroteRequest=0; upstream HTTP arrivals=0; cache HIT remains200")
}

func TestRequestExecutionInvokeHandlerWrittenRequestDoesNotProveStage(t *testing.T) {
	var requests, stageEvents atomic.Int64
	received := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		close(received)
		// A legal HTTP application can observe cancellation before recording
		// any stage. This is a protocol counterexample, not the frozen Mock.
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
			t.Error("upstream context did not cancel")
		}
	}))
	defer upstream.Close()
	adapter := &requestExecutionHandoffHTTP{inner: backend.NewHTTPAdapterWithTimeout(time.Second), endpoint: upstream.URL,
		entered: make(chan context.Context, 1), wrote: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, adapter, true, true)
	s.cfg.Load().Cache.L3.OverlapUpstream = false
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, received)
	overlapSignal(t, adapter.wrote)
	overlapWork(t, s, 1)
	close(release)
	overlapSignal(t, done)
	if adapter.calls.Load() != 1 || adapter.canceledAtHTTPEntry.Load() || adapter.writes.Load() != 1 ||
		adapter.writeErrors.Load() != 0 || requests.Load() != 1 || stageEvents.Load() != 0 ||
		w.Code != 200 || !strings.Contains(w.Body.String(), "cached") {
		t.Fatalf("written request witness mismatch: calls=%d writes=%d errors=%d arrivals=%d stages=%d response=%s log=%s",
			adapter.calls.Load(), adapter.writes.Load(), adapter.writeErrors.Load(), requests.Load(), stageEvents.Load(), w.Body, output)
	}
	overlapWork(t, s, 0)
	t.Logf("actual handler Do_calls=1; WroteRequest success=1; upstream HTTP arrivals=1; application stage events=0 after cancellation")
}
