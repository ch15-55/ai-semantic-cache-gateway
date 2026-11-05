package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type acceptanceHTTPFixture struct {
	server                  *httptest.Server
	current, peak           atomic.Int64
	ready, release, entered chan struct{}
	readyOnce, releaseOnce  sync.Once
}

func newAcceptanceHTTPFixture(workers int) *acceptanceHTTPFixture {
	f := &acceptanceHTTPFixture{ready: make(chan struct{}), release: make(chan struct{}), entered: make(chan struct{}, workers)}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			_, _ = w.Write([]byte("ok"))
			return
		}
		n := f.current.Add(1)
		defer f.current.Add(-1)
		for {
			old := f.peak.Load()
			if n <= old || f.peak.CompareAndSwap(old, n) {
				break
			}
		}
		select {
		case f.entered <- struct{}{}:
		default:
		}
		if n == int64(workers) {
			f.readyOnce.Do(func() { close(f.ready) })
		}
		select {
		case <-f.release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(protocolTestSSE))
	}))
	return f
}

func (f *acceptanceHTTPFixture) releaseHandlers() {
	f.releaseOnce.Do(func() { close(f.release) })
}

func (f *acceptanceHTTPFixture) waitReady(ctx context.Context) error {
	select {
	case <-f.ready:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("HTTP fixture readiness failed at peak %d: %w", f.peak.Load(), ctx.Err())
	}
}

func (f *acceptanceHTTPFixture) close() {
	f.releaseHandlers()
	f.server.CloseClientConnections()
	f.server.Close()
}

func TestAcceptanceShards300BoundActualHTTPIntervals(t *testing.T) {
	const workers, records = 300, 601
	fixture := newAcceptanceHTTPFixture(workers)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	control := newRunControl(time.Second, io.Discard)
	client := newHTTPClient()
	defer func() {
		fixture.releaseHandlers()
		control.cancel(context.Canceled)
		cancel()
		client.CloseIdleConnections()
		fixture.close()
	}()
	cfg := Config{BaseURL: fixture.server.URL, RunID: "acceptance-300-transport-only", Concurrency: workers, TraceSendFor: 10 * time.Second, TraceWorkerShards: true, Control: control, RequestTimeout: 12 * time.Second}
	// Establish the fixture's connections before replay timing. Health requests
	// do not enter the measured rows or the handler concurrency counters.
	bootstrap := cfg
	bootstrap.ConnectionWarm = workers
	warmCtx, stopWarm := context.WithTimeout(ctx, 10*time.Second)
	err := warmTraceConnections(warmCtx, client, bootstrap)
	stopWarm()
	if err != nil {
		t.Fatalf("HTTP fixture connection bootstrap: %v", err)
	}
	recs := make([]TraceRecord, records)
	for i := range recs {
		recs[i] = TraceRecord{I: i + 1, Prompt: "synthetic transport test", Stream: true, MaxTokens: 2}
	}
	readyCtx, stopReady := context.WithTimeout(ctx, 10*time.Second)
	defer stopReady()
	readiness := make(chan error, 1)
	go func() {
		err := fixture.waitReady(readyCtx)
		fixture.releaseHandlers()
		if err != nil {
			control.cancel(err)
		}
		readiness <- err
	}()
	rows := runTraceReplay(ctx, cfg, client, recs)
	if err := <-readiness; err != nil {
		t.Fatal(err)
	}
	if len(rows) != records || fixture.peak.Load() != workers {
		t.Fatalf("rows=%d actual HTTP peak=%d", len(rows), fixture.peak.Load())
	}
	if !control.snapshot().AccountingComplete {
		t.Fatal("300-worker controlled accounting not closed")
	}
	for position, row := range rows {
		if row.TraceIndex != position+1 || row.WorkerIndex != position%workers+1 || row.ClientAttempts != 1 || row.HTTPStartedAt.IsZero() || row.TerminalAt.IsZero() {
			t.Fatalf("worker/HTTP identity missing at %d", position)
		}
	}
	if _, err := reconstructedHTTPIntervalPeak(rows, workers); err != nil {
		t.Fatal(err)
	}
	t.Logf("measured rows=%d actual HTTP peak=%d; connection bootstrap excluded", len(rows), fixture.peak.Load())
}

func TestAcceptanceCapacityFixtureMissingWorkersCloses(t *testing.T) {
	fixture := newAcceptanceHTTPFixture(2)
	client := fixture.server.Client()
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		fixture.close()
		client.CloseIdleConnections()
	}()
	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, fixture.server.URL, nil)
		response, _ := client.Do(req)
		if response != nil {
			_ = response.Body.Close()
		}
	}()
	select {
	case <-fixture.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("fixture handler did not start")
	}
	missingCtx, stopWaiting := context.WithCancel(context.Background())
	stopWaiting()
	if err := fixture.waitReady(missingCtx); err == nil || fixture.peak.Load() != 1 {
		t.Fatalf("incomplete fixture qualified: peak=%d error=%v", fixture.peak.Load(), err)
	}
	fixture.releaseHandlers()
	fixture.releaseHandlers() // Cleanup and normal release may both run.
	cancel()
	closed := make(chan struct{})
	go func() {
		fixture.close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("incomplete fixture cleanup blocked")
	}
	select {
	case <-requestDone:
	case <-time.After(2 * time.Second):
		t.Fatal("fixture client did not terminate")
	}
	if fixture.current.Load() != 0 {
		t.Fatal("fixture handlers survived cleanup")
	}
}

func reconstructedHTTPIntervalPeak(rows []Sample, limit int) (int, error) {
	type boundary struct {
		at    time.Time
		delta int
	}
	events := make([]boundary, 0, len(rows)*2)
	for position, row := range rows {
		if row.TerminalAt.Before(row.HTTPStartedAt) {
			return 0, fmt.Errorf("reversed HTTP interval at %d", position)
		}
		events = append(events, boundary{row.HTTPStartedAt, 1}, boundary{row.TerminalAt, -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return events[i].delta < events[j].delta
		}
		return events[i].at.Before(events[j].at)
	})
	active, peak := 0, 0
	for i := 0; i < len(events); {
		// [start,end) occupancy changes once per timestamp. Keep every
		// boundary; a zero-duration interval contributes a net change of zero.
		at, delta := events[i].at, 0
		for i < len(events) && events[i].at.Equal(at) {
			delta += events[i].delta
			i++
		}
		active += delta
		if active < 0 || active > limit {
			return peak, fmt.Errorf("HTTP interval reconstruction exceeded cap: %d", active)
		}
		if active > peak {
			peak = active
		}
	}
	if active != 0 {
		return peak, fmt.Errorf("HTTP intervals left unfinished")
	}
	return peak, nil
}

func TestHTTPIntervalReconstructionBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		intervals [][2]int
		peak      int
		wantError string
	}{
		{"zero-only", [][2]int{{0, 0}}, 0, ""},
		{"mixed", [][2]int{{0, 0}, {0, 2}, {1, 3}, {1, 1}}, 2, ""},
		{"touching", [][2]int{{0, 1}, {1, 2}}, 1, ""},
		{"overlap", [][2]int{{0, 2}, {1, 3}, {1, 2}}, 0, "exceeded cap: 3"},
		{"invalidreverse", [][2]int{{2, 1}}, 0, "reversed"},
		{"disjoint", [][2]int{{0, 1}, {2, 3}}, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1, 0)
			rows := make([]Sample, len(tc.intervals))
			for i, interval := range tc.intervals {
				rows[i].HTTPStartedAt = start.Add(time.Duration(interval[0]) * time.Second)
				rows[i].TerminalAt = start.Add(time.Duration(interval[1]) * time.Second)
			}
			peak, err := reconstructedHTTPIntervalPeak(rows, 2)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("peak/error=%d/%v, want %q", peak, err, tc.wantError)
				}
				return
			}
			if err != nil || peak != tc.peak {
				t.Fatalf("peak/error=%d/%v, want %d/nil", peak, err, tc.peak)
			}
		})
	}
}
