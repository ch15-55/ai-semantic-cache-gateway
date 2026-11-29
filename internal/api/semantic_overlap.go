// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 显式可选的语义查询与唯一上游等待重叠，不拥有缓存或调度实现。
// 允许修改: internal/api/ 下的文件。
// 禁止修改: M0/M3/M7/M8 源码；仅使用对应接口契约。
// 接口文档: docs/interfaces/api.md
// ---
package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
)

var errSemanticCacheWon = errors.New("semantic cache selected; cancel unused upstream")
var errSemanticLookupPanic = errors.New("semantic lookup panicked; cancel unused upstream")

// A canceled context does not turn an independently returned upstream fault
// into cancellation. HTTP transports may wrap ctx.Err() or its actual cause.
func semanticCacheCancellation(ctx context.Context, err error) bool {
	return context.Cause(ctx) == errSemanticCacheWon &&
		(errors.Is(err, context.Canceled) || errors.Is(err, errSemanticCacheWon))
}

type semanticOverlapResult struct {
	lookup   cache.SemanticLookupResult
	finished time.Time
	canceled time.Time
	panicked any
}

// Only the lookup goroutine writes the buffered result. The handler alone owns
// fields, response writes, Join completion and upstream accounting.
type semanticOverlap struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	l3cancel context.CancelFunc
	done     chan semanticOverlapResult
	result   *semanticOverlapResult
}

func newSemanticOverlap(ctx context.Context, lookup func() cache.SemanticLookupResult, cancel context.CancelFunc) *semanticOverlap {
	generation, generationCancel := context.WithCancelCause(ctx)
	o := &semanticOverlap{ctx: generation, cancel: generationCancel, l3cancel: cancel, done: make(chan semanticOverlapResult, 1)}
	go func() {
		result := semanticOverlapResult{}
		defer func() {
			if rec := recover(); rec != nil {
				result.panicked = rec
				result.finished = time.Now()
				generationCancel(errSemanticLookupPanic)
			}
			cancel()
			o.done <- result
		}()
		result.lookup = lookup()
		result.finished = time.Now()
		if result.lookup.Hit {
			result.canceled = time.Now()
			generationCancel(errSemanticCacheWon)
		}
	}()
	return o
}

func (o *semanticOverlap) ready() bool {
	if o.result != nil {
		return true
	}
	select {
	case result := <-o.done:
		o.result = &result
		return true
	default:
		return false
	}
}

func (o *semanticOverlap) wait() semanticOverlapResult {
	if !o.ready() {
		result := <-o.done
		o.result = &result
	}
	return *o.result
}

func (o *semanticOverlap) close() {
	o.cancel(context.Canceled)
	o.l3cancel()
	o.wait()
}

func (s *Server) overlapJoin(ctx context.Context, lookup cache.LookupResult, fields map[string]any,
	w http.ResponseWriter, requestID string, start time.Time, req chatRequest) (*cache.JoinHandle, bool) {
	entered := time.Now()
	joined, err := s.cache.Join(ctx, lookup.Key, true, lookup.Input)
	fields["gateway_cache_join_ms"] = time.Since(entered).Seconds() * 1000
	if err != nil {
		return nil, false
	}
	switch joined.Status {
	case cache.JoinLeader:
		fields["cache_role"] = "leader"
		fields["cache_delivery_mode"] = joined.DeliveryMode
		fields["delivery_mode"] = joined.DeliveryMode
		return joined.Handle, false
	case cache.JoinUpstreamFailure:
		s.serveJoinedUpstreamFailure(w, fields, start, joined)
		return nil, true
	case cache.JoinStoredHit, cache.JoinWaiter:
		fields["cache_delivery_mode"] = joined.DeliveryMode
		fields["delivery_mode"] = joined.DeliveryMode
		outcome := "STORED_HIT"
		if joined.Status == cache.JoinWaiter {
			outcome = "MERGE_WAITER"
			joined.Layer = "merge"
			fields["cache_join_enter_unix_ns"] = entered.UnixNano()
			fields["cache_join_wake_unix_ns"] = time.Now().UnixNano()
			if joined.Entry != nil {
				fields["cache_leader_complete_unix_ns"] = joined.Entry.StoredAt.UnixNano()
			}
		}
		s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: joined.Entry, Layer: joined.Layer,
			Key: lookup.Key, Decision: lookup.Decision}, start, w, requestID, req, outcome)
		return nil, true
	default:
		return nil, false
	}
}

func (s *Server) observeSemanticResult(fields map[string]any, w http.ResponseWriter, requestID string,
	semantic cache.SemanticLookupResult, started, finished time.Time, trace *cache.SemanticTrace) {
	if semantic.Observation != nil {
		fields["semantic_observation"] = semantic.Observation
	}
	if trace != nil {
		fields["l3_diagnostic"] = map[string]any{"request_id": requestID, "stages": trace.Stages}
	}
	phaseTimelineOf(fields).markCacheSemanticDone(finished)
	l3MS := l3LatencyMS(finished.Sub(started))
	fields["semantic_query_ms"] = int64(l3MS)
	fields["semantic_query_observed"] = true
	if cfg := s.cfg.Load(); cfg != nil && cfg.Cache.L3 != nil && cfg.Cache.L3.CompleteLookup {
		fields["semantic_complete_lookup"] = true
		fields["semantic_decision_complete"] = semantic.DecisionComplete || semantic.Hit
		fields["semantic_performance_budget_ms"] = 0
	}
	if semantic.Reason != "" {
		fields["semantic_reason"] = semantic.Reason
	}
	if semantic.TimedOut {
		fields["semantic_timeout"] = true
	}
	if semantic.Reason == "stage2_admission_rejected" {
		fields["semantic_busy_skip"] = true
	}
	if cfg := s.cfg.Load(); cfg != nil && cfg.Cache.L3 != nil && !cfg.Cache.L3.CompleteLookup && cfg.Cache.L3.SyncBudgetMS > 0 {
		fields["semantic_sync_budget_ms"] = cfg.Cache.L3.SyncBudgetMS
	}
	w.Header().Set(headerSemanticQueryMS, itoa64(int64(l3MS)))
	if s.metrics != nil {
		s.metrics.ObserveL3QueryLatency(metrics.L3StageTotal, l3MS)
		if semantic.Reason == "multimodal" {
			s.metrics.RecordL3InputSkip(semantic.Reason)
		}
	}
	if semantic.Shadow {
		fields["semantic_shadow"] = true
		fields["semantic_score"] = semantic.Score
		fields["semantic_margin"] = semantic.Margin
	}
	if semantic.Failed {
		fields["semantic_failure_open"] = true
	}
}
