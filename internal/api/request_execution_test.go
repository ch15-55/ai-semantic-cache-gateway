package api

import (
	"bytes"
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
)

func TestRequestExecutionUpstreamSelectionRejectsLateHit(t *testing.T) {
	release := make(chan struct{})
	var canceled atomic.Int64
	e := newRequestExecution(context.Background(), func() cache.SemanticLookupResult {
		<-release // Deliberately model a dependency returning HIT after cancellation.
		return cache.SemanticLookupResult{Hit: true}
	}, func() { canceled.Add(1) })
	e.upstreamReturned()
	if !e.ready() || e.wait().lookup.Hit || e.wait().lookup.Reason != "execution_upstream_selected" {
		t.Fatal("unfinished lookup held the selected upstream")
	}
	if e.generationContext().Err() != nil || canceled.Load() != 1 {
		t.Fatal("selected upstream canceled or abandoned lookup not canceled")
	}
	close(release)
	<-e.done
	if e.wait().lookup.Hit || e.generationContext().Err() != nil {
		t.Fatal("late hit replaced/canceled selected upstream")
	}
	fields := map[string]any{requestExecutionField: e}
	closeRequestExecution(fields, time.Now())
	if fields["request_execution_discarded_lookup_hit"] != true || fields["request_execution_lookup_joined"] != true {
		t.Fatalf("lost work not observed: %v", fields)
	}
	if _, exists := fields[requestExecutionField]; exists {
		t.Fatal("private execution object leaked into access log")
	}
	e.close() // Terminal cleanup is idempotent.
}

func TestRequestExecutionCacheSelectionCancelsOnlyUnusedGeneration(t *testing.T) {
	e := newRequestExecution(context.Background(), func() cache.SemanticLookupResult {
		return cache.SemanticLookupResult{Hit: true}
	}, func() {})
	result := e.wait()
	e.upstreamReturned()
	if !result.lookup.Hit || !e.wait().lookup.Hit || context.Cause(e.generationContext()) != errSemanticCacheWon {
		t.Fatal("cache winner was overwritten")
	}
	e.close()
}

func TestRequestExecutionLookupDeadlineAndFailureFallBack(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(map[bool]string{false: "dependency_failure", true: "timeout"}[timeout], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			e := newRequestExecution(context.Background(), func() cache.SemanticLookupResult {
				if timeout {
					<-ctx.Done()
				}
				return cache.SemanticLookupResult{Failed: true, TimedOut: timeout}
			}, cancel)
			cancel()
			if result := e.wait(); result.lookup.Hit || !result.lookup.Failed || result.lookup.TimedOut != timeout {
				t.Fatalf("invalid fallback: %+v", result)
			}
			if e.generationContext().Err() != nil {
				t.Fatal("lookup failure canceled fallback generation")
			}
			e.close()
		})
	}
}

func TestRequestExecutionConcurrentSelection(t *testing.T) {
	for n := 0; n < 200; n++ {
		start := make(chan struct{})
		e := newRequestExecution(context.Background(), func() cache.SemanticLookupResult {
			<-start
			return cache.SemanticLookupResult{Hit: true}
		}, func() {})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); <-start; e.upstreamReturned() }()
		close(start)
		wg.Wait()
		<-e.done
		result := e.wait()
		if result.lookup.Hit != (context.Cause(e.generationContext()) == errSemanticCacheWon) {
			t.Fatal("result and actual generation cancellation disagree")
		}
		e.close()
	}
}

func TestRequestExecutionHandlerUpstreamHeadersKeepWorkUntilReaderCloses(t *testing.T) {
	drain := &overlapDrain{entered: make(chan struct{}), release: make(chan struct{})}
	a := &overlapTestAdapter{started: make(chan struct{}), stream: drain}
	s, _, _, output := overlapFixture(t, a, false, true)
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, drain.entered)
	overlapWork(t, s, 1)
	select {
	case <-done:
		t.Fatal("headers released complete generation")
	default:
	}
	close(drain.release)
	overlapSignal(t, done)
	overlapWork(t, s, 0)
	if w.Header().Get("X-Cache-Status") != "MISS" || !drain.closed.Load() || a.calls.Load() != 1 {
		t.Fatalf("headers path: header=%v closed=%v calls=%d", w.Header(), drain.closed.Load(), a.calls.Load())
	}
	if !bytes.Contains(output.Bytes(), []byte(`"request_execution_lookup_joined":true`)) {
		t.Fatalf("cleanup cost missing: %s", output)
	}
}

func TestRequestExecutionHandlerHitClosesActualAttemptBeforeRelease(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true, cancelSeen: make(chan struct{}), release: make(chan struct{})}
	s, lookup, release, output := overlapFixture(t, a, false, true)
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, a.cancelSeen)
	overlapWork(t, s, 1)
	close(a.release)
	overlapSignal(t, done)
	overlapWork(t, s, 0)
	if w.Header().Get("X-Cache-Status") != "HIT" || w.Header().Get("X-Backend-Id") != "" || !strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 1 {
		t.Fatalf("cache path: header=%v body=%s log=%s", w.Header(), w.Body, output)
	}
}

func TestRequestExecutionHandlerClientCancelDrains(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true, cancelSeen: make(chan struct{})}
	s, lookup, _, output := overlapFixture(t, a, false, false)
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	ctx, cancel := context.WithCancel(context.Background())
	_, done := overlapRequest(s, ctx)
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	cancel()
	overlapSignal(t, done)
	overlapWork(t, s, 0)
	if !bytes.Contains(output.Bytes(), []byte(`"terminal":"client_canceled"`)) {
		t.Fatalf("cancellation not preserved: %s", output)
	}
}

func TestRequestExecutionHandlerHitPreservesRealUpstreamFailure(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), waitCancel: true, failOnCancel: errors.New("real upstream fault")}
	s, lookup, release, output := overlapFixture(t, a, false, true)
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, done)
	overlapWork(t, s, 0)
	if w.Header().Get("X-Cache-Status") != "HIT" || !bytes.Contains(output.Bytes(), []byte(`"semantic_overlap_upstream_failed_before_cache_selection":true`)) {
		t.Fatalf("real fault hidden: header=%v log=%s", w.Header(), output)
	}
}

func TestRequestExecutionAbandonedLookupDoesNotPublishSemantic(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, _, _, output := overlapFixture(t, a, false, true)
	s.cfg.Load().Cache.L3.ExecutionCore = "modular"
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, done)
	stats, err := json.Marshal(s.cache.Stats())
	if err != nil {
		t.Fatal(err)
	}
	if w.Header().Get("X-Cache-Status") != "MISS" || !bytes.Contains(output.Bytes(), []byte(`"request_execution_semantic_writeback_skipped":true`)) {
		t.Fatalf("abandoned lookup was published or not marked; body=%s stats=%s log=%s", w.Body, stats, output)
	}
}

func TestRequestExecutionAbandonedStreamPreservesExactStoreWithoutSemanticEnqueue(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, _, _, _ := overlapFixture(t, a, false, false)
	trace := &cache.SemanticTrace{}
	in := cache.SemanticInputFromKeyInput(cache.KeyInput{TenantID: "t", Model: "m1", ModelRevision: "v1",
		NormalizedMessages: []byte(`[{"role":"user","content":"test question"}]`)})
	in.Diagnostic = trace
	stream := "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n"
	resp := &backend.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Stream: io.NopCloser(strings.NewReader(stream))}
	fields := map[string]any{"status": 200, "model": "m1", "cache_status": cacheStatusMiss}
	s.pipeStream(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/chat/completions", nil), resp,
		fields, time.Now(), "test-request", "", nil, nil, false, nil,
		streamCacheCtx{state: cacheStatusMiss, semanticIn: in,
			semanticLookup: cache.SemanticLookupResult{Reason: "low_margin"}, semanticAbandoned: true}, nil)
	encoded, err := json.Marshal(trace)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encoded, []byte("final.profile_enqueue")) {
		t.Fatalf("abandoned semantic lookup enqueued a profile: %s", encoded)
	}
	stats, _ := json.Marshal(s.cache.Stats())
	if fields["request_execution_semantic_writeback_skipped"] != true || !bytes.Contains(stats, []byte(`"stores":1`)) {
		t.Fatalf("semantic skip changed exact write or was absent: stats=%s fields=%v", stats, fields)
	}
}

type executionErrorReader struct{}

func (executionErrorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestRequestExecutionHandlerStreamTerminalPaths(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(map[bool]string{false: "done", true: "stream_error"}[broken], func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{})}
			if broken {
				a.stream = io.NopCloser(io.MultiReader(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"), executionErrorReader{}))
			}
			s, _, _, output := overlapFixture(t, a, false, false)
			s.cfg.Load().Cache.L3.ExecutionCore = "modular"
			w, done := overlapRequest(s, context.Background())
			overlapSignal(t, done)
			overlapWork(t, s, 0)
			if a.calls.Load() != 1 || !bytes.Contains(output.Bytes(), []byte(`"request_execution_lookup_joined":true`)) {
				t.Fatalf("terminal cleanup: %s", output)
			}
			if broken {
				if !bytes.Contains(output.Bytes(), []byte(`"status":502`)) || !strings.Contains(w.Body.String(), "upstream_stream_broken") {
					t.Fatalf("partial stream reported complete: body=%s log=%s", w.Body, output)
				}
			} else if w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || !strings.Contains(w.Body.String(), "data: [DONE]") {
				t.Fatalf("normal stream changed: code=%d body=%s", w.Code, w.Body)
			}
		})
	}
}
