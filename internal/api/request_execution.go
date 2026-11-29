// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 拥有语义查询与唯一上游的选择、取消和收口；不实现缓存安全或调度算法。
// 允许修改: internal/api/ 下的文件。
// 接口文档: docs/interfaces/api.md
// ---
package api

import (
	"context"
	"sync"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
)

// semanticExecution is the connection between request orchestration and the
// reused protocol/dispatch path. Only the handler writes responses or releases
// real upstream work. A selected response still owns its work until reader close.
type semanticExecution interface {
	generationContext() context.Context
	cancelGeneration(error)
	invoke(context.Context, func() (*backend.Response, error)) (*backend.Response, error, bool)
	ready() bool
	wait() semanticOverlapResult
	upstreamReturned()
	close()
}

func (o *semanticOverlap) generationContext() context.Context { return o.ctx }
func (o *semanticOverlap) cancelGeneration(err error)         { o.cancel(err) }
func (o *semanticOverlap) upstreamReturned()                  {}

func (o *semanticOverlap) invoke(_ context.Context, call func() (*backend.Response, error)) (*backend.Response, error, bool) {
	resp, err := call()
	return resp, err, true
}

type executionSelection uint8

const (
	executionPending executionSelection = iota
	executionCache
	executionUpstream
)

const requestExecutionField = "_request_execution"

// requestExecution owns one lookup task and one generation context. The mutex
// makes cache completion and upstream-header selection one atomic decision:
// a late HIT cannot cancel a response already selected for delivery.
type requestExecution struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	l3cancel   context.CancelFunc
	done       chan struct{}
	mu         sync.Mutex
	selection  executionSelection
	result     semanticOverlapResult
	actual     semanticOverlapResult
	finished   bool
	closeOnce  sync.Once
	cleanupAt  time.Time
	cleanupEnd time.Time
	trace      *cache.SemanticTrace
	// Explicit staged overlap starts the sole upstream early, but still gives
	// the original bounded lookup its full chance to choose a proved cache HIT.
	lookupPriority bool
}

func newRequestExecution(parent context.Context, lookup func() cache.SemanticLookupResult, cancelLookup context.CancelFunc) *requestExecution {
	return newRequestExecutionWithLookupPriority(parent, lookup, cancelLookup, false)
}

func newRequestExecutionWithLookupPriority(parent context.Context, lookup func() cache.SemanticLookupResult, cancelLookup context.CancelFunc, lookupPriority bool) *requestExecution {
	ctx, cancel := context.WithCancelCause(parent)
	e := &requestExecution{ctx: ctx, cancel: cancel, l3cancel: cancelLookup, done: make(chan struct{}), lookupPriority: lookupPriority}
	go func() {
		result := semanticOverlapResult{}
		defer func() {
			if rec := recover(); rec != nil {
				result.panicked = rec
			}
			result.finished = time.Now()
			e.mu.Lock()
			e.actual = result
			if e.selection != executionUpstream {
				e.result = result
				if result.panicked != nil {
					e.cancel(errSemanticLookupPanic)
				} else if result.lookup.Hit {
					e.selection = executionCache
					e.result.canceled = time.Now()
					e.cancel(errSemanticCacheWon)
				}
			}
			e.finished = true
			e.mu.Unlock()
			cancelLookup()
			close(e.done)
		}()
		result.lookup = lookup()
	}()
	return e
}

func (e *requestExecution) generationContext() context.Context { return e.ctx }
func (e *requestExecution) cancelGeneration(err error)         { e.cancel(err) }

// Stage one reports only whether a real local plan found possible candidates.
// Only that population waits for the existing, independently bounded lookup;
// a definite local MISS or an escalation keeps dispatch overlapped. No backend
// reservation or real work has been acquired while this method waits.
func (e *requestExecution) awaitStagedDispatch(parent context.Context, progress <-chan cache.SemanticStage1Decision) (string, bool) {
	if parent.Err() != nil {
		return "client_canceled", false
	}
	if e.lookupPriority {
		// Do not turn a candidate (or an absent notification) into a MISS.
		// Only dispatch is overlapped; the full lookup still owns provenance.
		select {
		case <-e.done:
			return "lookup_complete", true
		case decision := <-progress:
			switch decision.Verdict {
			case cache.SemanticStage1Candidates, cache.SemanticStage1DefiniteMiss, cache.SemanticStage1Escalate:
				return string(decision.Verdict), false
			}
		default:
		}
		return "unknown", false
	}
	select {
	case <-e.done:
		return "lookup_complete", true
	case decision := <-progress:
		// Stage 1 reports a plan. With overlap disabled, even an escalation
		// must finish the lookup before any origin is selected.
		verdict := "unknown"
		switch decision.Verdict {
		case cache.SemanticStage1Candidates, cache.SemanticStage1DefiniteMiss, cache.SemanticStage1Escalate:
			verdict = string(decision.Verdict)
		}
		select {
		case <-e.done:
			return verdict, true
		case <-parent.Done():
			return verdict, false
		}
	case <-parent.Done():
		return "client_canceled", false
	}
}

// A skip proves only that this callback was not invoked. Cancellation after
// callback entry remains a real invocation; transport and remote work may be
// unknown. Do not hold the selection mutex across a blocking adapter call.
func (e *requestExecution) invoke(sendCtx context.Context, call func() (*backend.Response, error)) (*backend.Response, error, bool) {
	if err := sendCtx.Err(); err != nil {
		return nil, err, false
	}
	resp, err := call()
	return resp, err, true
}

func preAdapterSkipCause(ctx, parent context.Context) string {
	if context.Cause(ctx) == errSemanticCacheWon {
		return "cache_won"
	}
	if parent.Err() != nil {
		return "client_canceled"
	}
	if ctx.Err() == context.DeadlineExceeded {
		return "deadline_exceeded"
	}
	return "context_canceled"
}

func (e *requestExecution) ready() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.finished || e.selection == executionUpstream
}

func (e *requestExecution) wait() semanticOverlapResult {
	e.mu.Lock()
	if e.selection == executionUpstream || e.finished {
		result := e.result
		e.mu.Unlock()
		return result
	}
	e.mu.Unlock()
	<-e.done
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.result
}

// Headers are a selection boundary, never a work-release boundary. Once an
// upstream response is available, unfinished semantic work no longer delays it.
// The canceled lookup is joined at terminal cleanup, before the access record.
func (e *requestExecution) upstreamReturned() {
	e.mu.Lock()
	if !e.lookupPriority && !e.finished && e.selection == executionPending {
		e.selection = executionUpstream
		e.result = semanticOverlapResult{lookup: cache.SemanticLookupResult{Reason: "execution_upstream_selected"}, finished: time.Now()}
		e.l3cancel()
	}
	e.mu.Unlock()
}

func (e *requestExecution) close() {
	e.closeOnce.Do(func() {
		e.cleanupAt = time.Now()
		e.l3cancel()
		e.cancel(context.Canceled)
		<-e.done
		e.cleanupEnd = time.Now()
	})
}

// Cleanup stays inside the full request lifecycle and its measured cost is
// retained even when the last SSE frame has already been flushed.
func closeRequestExecution(fields map[string]any, start time.Time) {
	e, _ := fields[requestExecutionField].(*requestExecution)
	if e == nil {
		return
	}
	delete(fields, requestExecutionField)
	e.close()
	fields["request_execution_cleanup_start_elapsed_ns"] = e.cleanupAt.Sub(start).Nanoseconds()
	fields["request_execution_cleanup_done_elapsed_ns"] = e.cleanupEnd.Sub(start).Nanoseconds()
	fields["request_execution_cleanup_ns"] = e.cleanupEnd.Sub(e.cleanupAt).Nanoseconds()
	fields["request_execution_lookup_joined"] = true
	e.mu.Lock()
	defer e.mu.Unlock()
	fields["request_execution_lookup_abandoned"] = e.selection == executionUpstream
	fields["request_execution_selected_outcome"] = "upstream"
	if e.selection == executionCache {
		fields["request_execution_selected_outcome"] = "cache"
	}
	fields["request_execution_lookup_finished_elapsed_ns"] = e.actual.finished.Sub(start).Nanoseconds()
	fields["request_execution_discarded_lookup_hit"] = e.selection == executionUpstream && e.actual.lookup.Hit
	fields["request_execution_discarded_lookup_panic"] = e.selection == executionUpstream && e.actual.panicked != nil
	if e.selection == executionUpstream {
		fields["request_execution_abandoned_lookup_reason"] = e.actual.lookup.Reason
		fields["request_execution_abandoned_lookup_failed"] = e.actual.lookup.Failed
		fields["request_execution_abandoned_lookup_timed_out"] = e.actual.lookup.TimedOut
		if e.actual.lookup.Observation != nil {
			fields["semantic_observation"] = e.actual.lookup.Observation
		}
		// The task may append to its diagnostic trace until done. Read only
		// after close() has joined it, never at the earlier selection boundary.
		if e.trace != nil {
			fields["l3_diagnostic"] = map[string]any{"request_id": fields["request_id"], "stages": e.trace.Stages}
		}
	}
}
