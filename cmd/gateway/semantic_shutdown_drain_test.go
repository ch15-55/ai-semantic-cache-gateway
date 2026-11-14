package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/cache"
)

func awaitSemanticShutdown(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("owned semantic worker did not exit")
	}
}

func TestSemanticShutdownDrainDuration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  time.Duration
		accept bool
	}{
		{"negative", -time.Second, false},
		{"negative_nanosecond", -time.Nanosecond, false},
		{"legacy_zero", 0, true},
		{"positive_nanosecond", time.Nanosecond, true},
		{"eight_seconds", 8 * time.Second, true},
		{"above_limit", 8*time.Second + time.Nanosecond, false},
		{"nine_seconds", 9 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSemanticShutdownDrain(tc.value); (err == nil) != tc.accept {
				t.Fatalf("duration %s: accepted=%v, error=%v", tc.value, tc.accept, err)
			}
		})
	}
}

func TestSemanticShutdownWorkerKeepsValuesUntilOwnedCancellation(t *testing.T) {
	type contextKey struct{}
	parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "preserved"))
	defer cancelParent()
	started := make(chan context.Context, 1)
	var launches atomic.Int64
	worker := startSemanticShutdownWorker(parent, func(ctx context.Context) {
		launches.Add(1)
		started <- ctx
		<-ctx.Done()
	}, func() cache.SemanticQuiesceSnapshot { return cache.SemanticQuiesceSnapshot{} })
	defer worker.cancel()
	var workCtx context.Context
	select {
	case workCtx = <-started:
	case <-time.After(time.Second):
		t.Fatal("worker was not launched")
	}
	cancelParent()
	if workCtx.Err() != nil || workCtx.Value(contextKey{}) != "preserved" {
		t.Fatal("signal cancellation must not cancel opted-in worker or remove context values")
	}
	worker.cancel()
	awaitSemanticShutdown(t, worker.done)
	if launches.Load() != 1 {
		t.Fatal("the original worker must be launched exactly once")
	}
}

func TestSemanticShutdownDrainWaitsForCurrentWorkAndDrainsPending(t *testing.T) {
	started := make(chan context.Context, 1)
	finish := make(chan struct{})
	requested := make(chan struct{})
	var requestedOnce sync.Once
	var active atomic.Int64
	var pending atomic.Int64
	pending.Store(3)
	var httpDrained, wrongOrder atomic.Bool
	worker := startSemanticShutdownWorker(context.Background(), func(ctx context.Context) {
		active.Store(1)
		started <- ctx
		select {
		case <-finish:
			pending.Store(0)
		case <-ctx.Done():
		}
		active.Store(0)
	}, func() cache.SemanticQuiesceSnapshot {
		if !httpDrained.Load() {
			wrongOrder.Store(true)
		}
		snapshot := cache.SemanticQuiesceSnapshot{QueuedTasks: int(pending.Load()), ActiveWork: int(active.Load())}
		requestedOnce.Do(func() { close(requested) })
		return snapshot
	})
	defer worker.cancel()
	var workCtx context.Context
	select {
	case workCtx = <-started:
	case <-time.After(time.Second):
		t.Fatal("worker was not launched")
	}
	type outcome struct {
		receipt semanticShutdownDrainReceipt
		err     error
	}
	result := make(chan outcome, 1)
	go func() {
		r, err := drainSemanticShutdown(time.Second, nil, func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				return errors.New("missing shared deadline")
			}
			httpDrained.Store(true)
			return nil
		}, worker)
		result <- outcome{r, err}
	}()
	select {
	case <-requested:
	case <-time.After(time.Second):
		t.Fatal("drain request missing")
	}
	select {
	case <-result:
		t.Fatal("drain returned before current work joined")
	default:
	}
	if workCtx.Err() != nil {
		t.Fatal("normal drain canceled current work")
	}
	close(finish)
	select {
	case got := <-result:
		if got.err != nil || wrongOrder.Load() || !got.receipt.HTTPDrained || !got.receipt.WorkerJoined || got.receipt.ForcedCancel {
			t.Fatalf("invalid drain result: %+v, %v", got.receipt, got.err)
		}
		if got.receipt.QueuedAtRequest != 3 || got.receipt.ActiveAtRequest != 1 || got.receipt.PendingAfterJoin != 0 || got.receipt.ActiveAfterJoin != 0 {
			t.Fatalf("drain must complete backlog before returning success: %+v", got.receipt)
		}
	case <-time.After(time.Second):
		t.Fatal("drain did not return after actual work completion")
	}
}

func TestSemanticShutdownDrainRejectsPendingAfterJoin(t *testing.T) {
	done := make(chan struct{})
	close(done)
	var canceled int
	worker := &semanticShutdownWorker{cancel: func() { canceled++ }, done: done, quiesce: func() cache.SemanticQuiesceSnapshot {
		return cache.SemanticQuiesceSnapshot{QueuedTasks: 3, ActiveWork: 0}
	}}
	r, err := drainSemanticShutdown(time.Second, nil, func(context.Context) error { return nil }, worker)
	if err == nil || canceled != 1 || !r.ForcedCancel || r.PendingAfterJoin != 3 || r.ActiveAfterJoin != 0 {
		t.Fatalf("undrained pending backlog after join must fail: %+v, %v", r, err)
	}
}

func TestSemanticShutdownDrainRejectsDependencyFailureAfterJoin(t *testing.T) {
	done := make(chan struct{})
	close(done)
	var calls int
	worker := &semanticShutdownWorker{cancel: func() {}, done: done, quiesce: func() cache.SemanticQuiesceSnapshot {
		calls++
		return cache.SemanticQuiesceSnapshot{ProfileFailures: int64(calls - 1)}
	}}
	r, err := drainSemanticShutdown(time.Second, nil, func(context.Context) error { return nil }, worker)
	if err == nil || !r.WorkerJoined || !r.ForcedCancel || r.ProfileFailuresDuringDrain != 1 {
		t.Fatalf("failed writeback was reported as successful drain: %+v, %v", r, err)
	}
}

func TestSemanticShutdownDrainHTTPBeforeFanoutCleanup(t *testing.T) {
	var order []string
	done := make(chan struct{})
	close(done)
	worker := &semanticShutdownWorker{cancel: func() {}, done: done, quiesce: func() cache.SemanticQuiesceSnapshot {
		order = append(order, "quiesce")
		return cache.SemanticQuiesceSnapshot{}
	}}
	r, err := drainSemanticShutdown(time.Second, func() { order = append(order, "fanout_cleanup") }, func(context.Context) error {
		if len(order) != 0 {
			return errors.New("fanout cleanup preceded HTTP drain")
		}
		order = append(order, "http_drained")
		return nil
	}, worker)
	want := []string{"http_drained", "fanout_cleanup", "quiesce", "quiesce"}
	if err != nil || !reflect.DeepEqual(order, want) || !r.FanoutCleanupAfterHTTP || r.ForcedCancel {
		t.Fatalf("unexpected shutdown order: %v, %+v, %v", order, r, err)
	}
}

func TestSemanticShutdownDrainHTTPFailureForcesWorker(t *testing.T) {
	want := errors.New("HTTP drain failure")
	var canceled, requested, canceledFlights int
	worker := &semanticShutdownWorker{cancel: func() { canceled++ }, done: make(chan struct{}), quiesce: func() cache.SemanticQuiesceSnapshot {
		requested++
		return cache.SemanticQuiesceSnapshot{}
	}}
	r, err := drainSemanticShutdown(time.Second, func() { canceledFlights++ }, func(context.Context) error { return want }, worker)
	if !errors.Is(err, want) || canceled != 1 || requested != 0 || canceledFlights != 1 || !r.ForcedCancel || r.HTTPDrained || r.WorkerJoined || r.FanoutCleanupAfterHTTP {
		t.Fatalf("HTTP failure was not forced and retained: %+v, %v", r, err)
	}
	if r.fields()["pending_semantic_tasks"] != nil || r.fields()["active_work_after_join"] != nil {
		t.Fatal("unobserved final snapshot must remain unknown")
	}
}

func TestSemanticShutdownDrainHTTPConsumesSharedDeadline(t *testing.T) {
	var requested, canceled int
	worker := &semanticShutdownWorker{cancel: func() { canceled++ }, done: make(chan struct{}), quiesce: func() cache.SemanticQuiesceSnapshot {
		requested++
		return cache.SemanticQuiesceSnapshot{}
	}}
	r, err := drainSemanticShutdown(20*time.Millisecond, nil, func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	}, worker)
	if !errors.Is(err, context.DeadlineExceeded) || requested != 0 || canceled != 1 || !r.ForcedCancel || r.WorkerJoined {
		t.Fatalf("HTTP phase must not grant a new join budget: %+v, %v", r, err)
	}
}

func TestSemanticShutdownDrainJoinTimeoutForcesWorker(t *testing.T) {
	started := make(chan struct{})
	worker := startSemanticShutdownWorker(context.Background(), func(ctx context.Context) {
		close(started)
		<-ctx.Done()
	}, func() cache.SemanticQuiesceSnapshot {
		return cache.SemanticQuiesceSnapshot{QueuedTasks: 2, ActiveWork: 1}
	})
	defer worker.cancel()
	awaitSemanticShutdown(t, started)
	r, err := drainSemanticShutdown(20*time.Millisecond, nil, func(context.Context) error { return nil }, worker)
	if !errors.Is(err, context.DeadlineExceeded) || !r.HTTPDrained || r.WorkerJoined || !r.ForcedCancel {
		t.Fatalf("unjoined worker must fail, not acknowledge success: %+v, %v", r, err)
	}
	awaitSemanticShutdown(t, worker.done)
}

func TestSemanticShutdownDrainFinalSnapshotUsesSharedDeadline(t *testing.T) {
	done := make(chan struct{})
	close(done)
	var shared context.Context
	var requests, canceled int
	worker := &semanticShutdownWorker{cancel: func() { canceled++ }, done: done, quiesce: func() cache.SemanticQuiesceSnapshot {
		requests++
		if requests == 2 {
			<-shared.Done()
		}
		return cache.SemanticQuiesceSnapshot{}
	}}
	r, err := drainSemanticShutdown(20*time.Millisecond, nil, func(ctx context.Context) error {
		shared = ctx
		return nil
	}, worker)
	if !errors.Is(err, context.DeadlineExceeded) || canceled != 1 || requests != 2 || !r.ForcedCancel {
		t.Fatalf("final proof must not extend the total deadline: %+v, %v", r, err)
	}
}

func TestSemanticShutdownDrainNoWorkerAck(t *testing.T) {
	var output bytes.Buffer
	logger := accesslog.New(&output, accesslog.LevelInfo)
	if err := shutdownWithSemanticDrain(8*time.Second, nil, func(context.Context) error { return nil }, nil, logger); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("expected exactly one acknowledgement, got %d", len(lines))
	}
	var event map[string]any
	if err := json.Unmarshal(lines[0], &event); err != nil {
		t.Fatal(err)
	}
	if event["msg"] != "semantic_shutdown_drained" || event["http_drained"] != true || event["worker_joined"] != true || event["forced_cancel"] != false {
		t.Fatalf("invalid acknowledgement: %v", event)
	}
	for _, key := range []string{"queued_tasks_at_request", "active_work_at_request", "pending_semantic_tasks", "active_work_after_join"} {
		if event[key] != float64(0) {
			t.Fatalf("missing or mistyped zero snapshot %s: %v", key, event[key])
		}
	}
	if event["drain_budget_ms"] != float64(8000) {
		t.Fatal("acknowledgement must retain the shared total budget")
	}
}

func TestSemanticShutdownDrainRejectsActiveAfterJoin(t *testing.T) {
	done := make(chan struct{})
	close(done)
	var canceled int
	worker := &semanticShutdownWorker{cancel: func() { canceled++ }, done: done, quiesce: func() cache.SemanticQuiesceSnapshot {
		return cache.SemanticQuiesceSnapshot{QueuedTasks: 2, ActiveWork: 1}
	}}
	r, err := drainSemanticShutdown(time.Second, nil, func(context.Context) error { return nil }, worker)
	if err == nil || canceled != 1 || !r.ForcedCancel || r.ActiveAfterJoin != 1 {
		t.Fatalf("worker/snapshot inconsistency must fail: %+v, %v", r, err)
	}
}

func TestSemanticShutdownDrainFailureAckHasNoSuccess(t *testing.T) {
	var output bytes.Buffer
	logger := accesslog.New(&output, accesslog.LevelInfo)
	want := errors.New("synthetic drain error")
	worker := &semanticShutdownWorker{cancel: func() {}, done: make(chan struct{})}
	err := shutdownWithSemanticDrain(time.Second, nil, func(context.Context) error { return want }, worker, logger)
	if !errors.Is(err, want) {
		t.Fatal("failure must propagate to a non-zero gateway exit")
	}
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	if len(lines) != 1 || bytes.Contains(output.Bytes(), []byte("semantic_shutdown_drained")) {
		t.Fatal("failed shutdown must not emit a successful acknowledgement")
	}
	var event map[string]any
	if err := json.Unmarshal(lines[0], &event); err != nil {
		t.Fatal(err)
	}
	if event["msg"] != "semantic_shutdown_failed" || event["forced_cancel"] != true || event["error"] == nil {
		t.Fatalf("invalid failure acknowledgement: %v", event)
	}
}
