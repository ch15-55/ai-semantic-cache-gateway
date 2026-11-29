package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/registry"
)

func upstreamTimingRow(t *testing.T, output *bytes.Buffer) map[string]any {
	t.Helper()
	var row map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &row); err != nil {
		t.Fatalf("access row: %v: %s", err, output)
	}
	return row
}

func TestUpstreamTimingExcludesSerialSemanticWait(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, false)
	stagedOverlapCleanup(t, release)
	s.adapter = upstreamTimingDelayAdapter{inner: a}
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	if a.calls.Load() != 0 {
		t.Fatal("candidate crossed serial dispatch barrier")
	}
	time.Sleep(200 * time.Millisecond)
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	dispatch := row["upstream_attempt_dispatch_elapsed_ns"].(float64)
	visible := row["first_visible_ttft_ns"].(float64)
	upstream := row["upstream_first_visible_ttft_ns"].(float64)
	if w.Code != 200 || dispatch < float64(200*time.Millisecond) ||
		visible-dispatch != upstream || upstream >= dispatch || a.calls.Load() != 1 {
		t.Fatalf("client/backend clocks are mixed: %v", row)
	}
	id := row["backend_id"].(string)
	signals := s.reg.Get(id).Snapshot().Signals
	if signals.EWMASamples != 1 || math.Abs(signals.EWMATTFTMS-upstream/1e6) > 1e-6 {
		t.Fatalf("EWMA contains semantic wait: %+v row=%v", signals, row)
	}
}

func TestUpstreamTimingRoleOnlyPreludeDoesNotTrainFirstToken(t *testing.T) {
	const payload = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":0}}\n\n" +
		"data: [DONE]\n\n"
	inst := &registry.Instance{ID: "role-only", Model: "m1"}
	inst.OnRequestStart()
	start := time.Now().Add(-time.Second)
	fields := map[string]any{"model": "m1", "stream": true, "cache_status": cacheStatusDisabled,
		"upstream_attempt_dispatch_elapsed_ns": int64(900 * time.Millisecond)}
	s := New(testConfig(), nil, nil, nil)
	s.pipeStream(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
		&backend.Response{StatusCode: 200, Stream: io.NopCloser(strings.NewReader(payload))}, fields,
		start, "role-only", inst.ID, inst, nil, false, nil, streamCacheCtx{state: cacheStatusDisabled}, nil)
	if _, ok := fields["upstream_first_visible_ttft_ns"]; ok || inst.Snapshot().Signals.EWMASamples != 0 || inst.InFlightLeakCheck() != 0 {
		t.Fatalf("metadata became a backend first token: fields=%v signals=%+v", fields, inst.Snapshot().Signals)
	}
}

type upstreamTimingDelayAdapter struct{ inner backend.Adapter }

func (a upstreamTimingDelayAdapter) Do(ctx context.Context, id, url string, body []byte, stream bool) (*backend.Response, error) {
	if id == "a" {
		time.Sleep(30 * time.Millisecond)
	} else {
		time.Sleep(5 * time.Millisecond)
	}
	return a.inner.Do(ctx, id, url, body, stream)
}
func (a upstreamTimingDelayAdapter) Health(ctx context.Context, id, url string) error {
	return a.inner.Health(ctx, id, url)
}

type upstreamTimingFailAfterDataWriter struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *upstreamTimingFailAfterDataWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes > 1 {
		return 0, errors.New("client disconnected")
	}
	return w.ResponseRecorder.Write(p)
}

func TestUpstreamTimingRetryUsesFinalAdapterInvocation(t *testing.T) {
	ad := &scriptedAdapter{behaviour: map[string][]scriptedResult{
		"a": {{status: http.StatusServiceUnavailable}},
		"b": {{status: 200, stream: "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"}},
	}}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)
	s.adapter = upstreamTimingDelayAdapter{inner: ad}
	var output bytes.Buffer
	s.log = accesslog.New(&output, accesslog.LevelInfo)
	w := doChat(t, s, strings.TrimSuffix(chatBody, "}")+`,"stream":true}`)
	row := upstreamTimingRow(t, &output)
	if row["upstream_first_visible_ttft_ns"] == nil {
		t.Fatalf("missing final backend first token: %v body=%s", row, w.Body)
	}
	upstream := row["upstream_first_visible_ttft_ns"].(float64)
	if w.Code != 200 || ad.calls["a"] != 1 || ad.calls["b"] != 1 || row["backend_id"] != "b" ||
		row["first_visible_ttft_ns"].(float64)-row["upstream_attempt_dispatch_elapsed_ns"].(float64) != upstream {
		t.Fatalf("retry clock or final identity drifted: %v", row)
	}
	if got := reg.Get("b").Snapshot().Signals.EWMATTFTMS; math.Abs(got-(5000+upstream/1e6)/2) > 1e-6 {
		t.Fatalf("failed attempt contaminated final backend: %f row=%v", got, row)
	}
	for _, id := range []string{"a", "b"} {
		if reg.Get(id).InFlightLeakCheck() != 0 {
			t.Fatalf("retry leaked backend %s", id)
		}
	}
}

func TestUpstreamTimingClientWriteCancellationDoesNotTrain(t *testing.T) {
	inst := &registry.Instance{ID: "write-cancel", Model: "m1"}
	inst.OnRequestEnd(0.5, 100, false)
	inst.OnRequestStart()
	fields := map[string]any{"model": "m1", "stream": true, "cache_status": cacheStatusDisabled,
		"upstream_attempt_dispatch_elapsed_ns": int64(0)}
	s := New(testConfig(), nil, nil, nil)
	s.pipeStream(&upstreamTimingFailAfterDataWriter{ResponseRecorder: httptest.NewRecorder()}, httptest.NewRequest(http.MethodPost, "/", nil),
		&backend.Response{StatusCode: 200, Stream: io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))}, fields,
		time.Now().Add(-time.Millisecond), "write-cancel", inst.ID, inst, nil, false, nil, streamCacheCtx{state: cacheStatusDisabled}, nil)
	if fields["upstream_first_visible_ttft_ns"] == nil || fields["status"] != statusClientClosedRequest ||
		inst.Snapshot().Signals.EWMASamples != 1 || inst.Snapshot().Signals.EWMATTFTMS != 100 || inst.InFlightLeakCheck() != 0 {
		t.Fatalf("cancelled generation: visible=%v status=%v samples=%d EWMA=%f inflight=%d", fields["upstream_first_visible_ttft_ns"], fields["status"], inst.Snapshot().Signals.EWMASamples, inst.Snapshot().Signals.EWMATTFTMS, inst.InFlightLeakCheck())
	}
}

func TestOrdinarySSECancelReleasesSlotAfterBodyCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader, writer := io.Pipe()
	defer writer.Close()
	body := &cleanupGatedSSEBody{
		PipeReader: reader,
		reading:    make(chan struct{}),
		called:     make(chan struct{}),
		done:       make(chan struct{}),
	}
	defer func() {
		select {
		case <-body.done:
		default:
			close(body.done)
		}
	}()
	r := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
	inst := &registry.Instance{ID: "read-cancel", Model: "m1"}
	inst.OnRequestStart()
	fields := map[string]any{"model": "m1"}
	finished := make(chan struct{})
	s := New(testConfig(), nil, nil, nil)
	go func() {
		defer close(finished)
		s.pipeStream(httptest.NewRecorder(), r, &backend.Response{StatusCode: http.StatusOK, Stream: body},
			fields, time.Now(), "read-cancel", inst.ID, inst, nil, false, nil, streamCacheCtx{state: cacheStatusDisabled}, nil)
	}()
	overlapSignal(t, body.reading)
	cancel()
	overlapSignal(t, body.called)
	if got := inst.InFlightLeakCheck(); got != 1 {
		t.Fatalf("upstream slot was released during body cleanup: %d", got)
	}
	close(body.done)
	overlapSignal(t, finished)
	if fields["status"] != statusClientClosedRequest || inst.InFlightLeakCheck() != 0 ||
		inst.Snapshot().Signals.EWMASamples != 0 || inst.Snapshot().Signals.EWMAErrorRate != 0 {
		t.Fatalf("cancellation settlement: status=%v snapshot=%+v", fields["status"], inst.Snapshot())
	}
}

type cleanupGatedSSEBody struct {
	*io.PipeReader
	reading chan struct{}
	called  chan struct{}
	done    chan struct{}
}

func (b *cleanupGatedSSEBody) Read(p []byte) (int, error) {
	select {
	case <-b.reading:
	default:
		close(b.reading)
	}
	return b.PipeReader.Read(p)
}

func (b *cleanupGatedSSEBody) Close() error {
	close(b.called)
	return b.PipeReader.Close()
}

func (b *cleanupGatedSSEBody) StreamCleanupDone() <-chan struct{} { return b.done }

func TestUpstreamTimingNonstreamHasNoFirstTokenSample(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, reg := queueTestServer(t, a, nil, nil)
	var output bytes.Buffer
	s.log = accesslog.New(&output, accesslog.LevelInfo)
	w := doChat(t, s, chatBody)
	row := upstreamTimingRow(t, &output)
	if w.Code != 200 || row["upstream_ttft_unobserved_reason"] != "nonstream_response" || row["upstream_first_visible_ttft_ns"] != nil {
		t.Fatalf("nonstream synthesized first token: %v", row)
	}
	for _, id := range []string{"a", "b"} {
		if reg.Get(id).Snapshot().Signals.EWMASamples != 0 || reg.Get(id).InFlightLeakCheck() != 0 {
			t.Fatalf("nonstream trained or leaked backend %s", id)
		}
	}
}

func TestUpstreamTimingSyncBudgetOverlapDoesNotInventBackendSample(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, true, func(opts *cache.Options) {
		opts.Semantic.SyncBudget = 100 * time.Millisecond
	})
	stagedOverlapCleanup(t, release)
	s.cfg.Load().Cache.L3.OverlapUpstream = true
	s.cfg.Load().Cache.L3.SyncBudgetMS = 100
	start := time.Now()
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if time.Since(start) >= time.Second || w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") ||
		strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 1 || row["semantic_timeout"] != true ||
		row["upstream_ttft_unobserved_reason"] != "semantic_lookup_after_headers" || row["upstream_first_visible_ttft_ns"] != nil {
		t.Fatalf("bounded lookup changed provenance or fabricated timing: %v body=%s", row, w.Body)
	}
	for _, id := range []string{"a", "b"} {
		if s.reg.Get(id).Snapshot().Signals.EWMASamples != 0 || s.reg.Get(id).InFlightLeakCheck() != 0 {
			t.Fatalf("unread body trained or leaked backend %s", id)
		}
	}
	close(release)
}

func TestUpstreamTimingCacheWinnerDoesNotTrainBackend(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, true)
	stagedOverlapCleanup(t, release)
	s.cfg.Load().Cache.L3.OverlapUpstream = true
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapSignal(t, a.started)
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || row["request_execution_selected_outcome"] != "cache" || row["upstream_first_visible_ttft_ns"] != nil {
		t.Fatalf("cache winner became backend first token: %v", row)
	}
	for _, id := range []string{"a", "b"} {
		if s.reg.Get(id).Snapshot().Signals.EWMASamples != 0 || s.reg.Get(id).InFlightLeakCheck() != 0 {
			t.Fatalf("cache winner trained or leaked backend %s", id)
		}
	}
}
