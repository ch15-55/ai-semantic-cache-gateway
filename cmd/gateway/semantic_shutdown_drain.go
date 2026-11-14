package main

import (
	"context"
	"fmt"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/cache"
)

const maxSemanticShutdownDrain = 8 * time.Second

func validateSemanticShutdownDrain(budget time.Duration) error {
	if budget < 0 || budget > maxSemanticShutdownDrain {
		return fmt.Errorf("-semantic-shutdown-drain 必须为 0 或 (0, 8s]，实际 %s", budget)
	}
	return nil
}

type semanticShutdownWorker struct {
	cancel  context.CancelFunc
	done    <-chan struct{}
	quiesce func() cache.SemanticQuiesceSnapshot
}

// Only the explicit drain mode detaches this existing worker from the signal.
// Every return path in run still cancels its owned context.
func startSemanticShutdownWorker(parent context.Context, run func(context.Context), quiesce func() cache.SemanticQuiesceSnapshot) *semanticShutdownWorker {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	done := make(chan struct{})
	worker := &semanticShutdownWorker{cancel: cancel, done: done, quiesce: quiesce}
	go func() {
		defer close(done)
		run(ctx)
	}()
	return worker
}

type semanticShutdownDrainReceipt struct {
	HTTPDrained, WorkerJoined, Requested, ForcedCancel bool
	FanoutCleanupAfterHTTP                             bool
	QueuedAtRequest, ActiveAtRequest                   int
	PendingAfterJoin, ActiveAfterJoin                  int
	DrainBudgetMS                                      int64
	ProfileFailuresDuringDrain                         int64
	ElapsedMS                                          float64
}

func (r semanticShutdownDrainReceipt) fields() map[string]any {
	values := map[string]any{
		"http_drained": r.HTTPDrained, "worker_joined": r.WorkerJoined,
		"drain_budget_ms": r.DrainBudgetMS, "elapsed_ms": r.ElapsedMS,
		"forced_cancel":             r.ForcedCancel,
		"fanout_cleanup_after_http": r.FanoutCleanupAfterHTTP,
		"queued_tasks_at_request":   nil, "active_work_at_request": nil,
		"pending_semantic_tasks": nil, "active_work_after_join": nil,
		"profile_failures_during_drain": nil,
	}
	if r.Requested {
		values["queued_tasks_at_request"], values["active_work_at_request"] = r.QueuedAtRequest, r.ActiveAtRequest
	}
	if r.WorkerJoined {
		values["pending_semantic_tasks"], values["active_work_after_join"] = r.PendingAfterJoin, r.ActiveAfterJoin
		values["profile_failures_during_drain"] = r.ProfileFailuresDuringDrain
	}
	return values
}

func drainSemanticShutdown(budget time.Duration, cancelFlights func(), shutdownHTTP func(context.Context) error, worker *semanticShutdownWorker, requested ...func(cache.SemanticQuiesceSnapshot)) (receipt semanticShutdownDrainReceipt, err error) {
	started := time.Now()
	receipt.DrainBudgetMS = budget.Milliseconds()
	defer func() { receipt.ElapsedMS = float64(time.Since(started)) / float64(time.Millisecond) }()
	if err := validateSemanticShutdownDrain(budget); err != nil {
		return receipt, err
	}
	if budget == 0 {
		return receipt, fmt.Errorf("semantic shutdown drain is not enabled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	fail := func(err error) (semanticShutdownDrainReceipt, error) {
		if worker != nil {
			receipt.ForcedCancel = true
			worker.cancel()
		}
		if cancelFlights != nil {
			cancelFlights()
		}
		return receipt, err
	}
	if err := shutdownHTTP(ctx); err != nil {
		return fail(fmt.Errorf("HTTP drain failed: %w", err))
	}
	receipt.HTTPDrained = true
	if err := ctx.Err(); err != nil {
		return fail(fmt.Errorf("shutdown budget exhausted after HTTP drain: %w", err))
	}
	if cancelFlights != nil {
		cancelFlights()
		receipt.FanoutCleanupAfterHTTP = true
	}
	if err := ctx.Err(); err != nil {
		return fail(fmt.Errorf("shutdown budget exhausted after fanout cleanup: %w", err))
	}
	if worker == nil {
		receipt.Requested, receipt.WorkerJoined = true, true
		return receipt, nil
	}
	first := worker.quiesce()
	receipt.Requested = true
	receipt.QueuedAtRequest, receipt.ActiveAtRequest = first.QueuedTasks, first.ActiveWork
	if first.QueuedTasks < 0 || first.ActiveWork < 0 {
		return fail(fmt.Errorf("invalid semantic quiesce request snapshot"))
	}
	for _, observe := range requested {
		if observe != nil {
			observe(first)
		}
	}
	select {
	case <-worker.done:
	case <-ctx.Done():
		return fail(fmt.Errorf("semantic worker join failed: %w", ctx.Err()))
	}
	if err := ctx.Err(); err != nil {
		return fail(fmt.Errorf("shutdown budget exhausted at semantic join: %w", err))
	}
	last := worker.quiesce()
	receipt.WorkerJoined = true
	receipt.PendingAfterJoin, receipt.ActiveAfterJoin = last.QueuedTasks, last.ActiveWork
	receipt.ProfileFailuresDuringDrain = last.ProfileFailures - first.ProfileFailures
	if err := ctx.Err(); err != nil {
		return fail(fmt.Errorf("shutdown budget exhausted at final semantic snapshot: %w", err))
	}
	if last.QueuedTasks != 0 || last.ActiveWork != 0 {
		return fail(fmt.Errorf("semantic shutdown left %d pending tasks and %d active work after join", last.QueuedTasks, last.ActiveWork))
	}
	if receipt.ProfileFailuresDuringDrain != 0 {
		return fail(fmt.Errorf("semantic shutdown observed %d new profile dependency failures during drain", receipt.ProfileFailuresDuringDrain))
	}
	worker.cancel()
	return receipt, nil
}

func shutdownWithSemanticDrain(budget time.Duration, cancelFlights func(), shutdownHTTP func(context.Context) error, worker *semanticShutdownWorker, logger *accesslog.Logger) error {
	receipt, err := drainSemanticShutdown(budget, cancelFlights, shutdownHTTP, worker, func(first cache.SemanticQuiesceSnapshot) {
		logger.Info("semantic_shutdown_drain_requested", map[string]any{
			"drain_budget_ms": budget.Milliseconds(), "queued_tasks_at_request": first.QueuedTasks,
			"active_work_at_request": first.ActiveWork, "profile_failures_at_request": first.ProfileFailures,
		})
	})
	values := receipt.fields()
	if err != nil {
		values["error"] = err.Error()
		logger.Error("semantic_shutdown_failed", values)
		return err
	}
	logger.Info("semantic_shutdown_drained", values)
	return nil
}
