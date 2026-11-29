// 模块边界声明
// 职责 发布合并结果、失败通知与锁释放。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"time"
)

// Complete 由 leader 在成功拿到完整结果后调用：写入缓存并唤醒等待者。
//
// 与 Fail 幂等互斥：两者只有一个生效（见 claimFinish）。这一点是必需的——
// 请求路径上会同时存在"正常完成"与"提前返回兜底"两条收尾路径。
func (h *JoinHandle) Complete(value []byte, contentType string, bypassOnly bool, origin ...AnswerOrigin) WritebackStatus {
	if h != nil && !h.orchestrator.exactCompletionAllowed(h.key, value) {
		h.CompleteUncacheable(errors.New("shared cache requires a complete eligible response"))
		return WriteSkipped
	}
	if h == nil || !h.claimFinish() {
		return WriteSkipped
	}

	o, flight := h.orchestrator, h.flight

	// Per-key serialization protects exact Store + call removal while unrelated
	// keys remain able to join. The active call stays visible during Store.
	unlockKey := flight.lockKey(h.storeKey)
	defer unlockKey()
	entry := &Entry{
		Value:       value,
		ContentType: contentType,
		Origin:      answerOrigin(origin),
		StoredAt:    time.Now(),
	}
	status := WriteSkipped
	var generation uint64
	if !bypassOnly && !o.readOnly && len(value) > 0 {
		if pending := o.exactWrites; pending != nil {
			generation = pending.generation.Load()
			flight.mu.Lock()
			completed := flight.calls[h.storeKey]
			flight.mu.Unlock()
			status = pending.submit(h.storeKey, int64(cap(value)), generation, func(write bool) {
				ready := write && o.Store(h.key, value, contentType, false, entry.Origin) == nil
				unlock := flight.lockKey(h.storeKey)
				flight.mu.Lock()
				if flight.calls[h.storeKey] == completed {
					o.removeFlightLocked(flight, h.storeKey, completed)
				}
				flight.mu.Unlock()
				unlock()
				h.releaseLock(ready)
			})
		} else {
			status, _ = o.StoreDeferred(h.key, value, contentType, false, entry.Origin)
		}
	}
	flight.mu.Lock()
	if c, ok := flight.calls[h.storeKey]; ok {
		c.result = entry
		c.queued = status == WriteQueued
		c.writeGeneration = generation
		if c.live != nil {
			c.live.finish(nil)
		}
		c.finishReplay()
		if status != WriteQueued {
			o.removeFlightLocked(flight, h.storeKey, c)
		}
		close(c.done)
	}
	flight.mu.Unlock()

	if status != WriteQueued {
		h.releaseLock(status == WriteStored)
	}
	return status
}

// CompleteUncacheable ends a fully delivered live stream without creating a
// reusable Entry. Complete-replay waiters are released to retry because there
// is no reconstructable response value; live subscribers can finish the frames
// they already received. It is used for complete upstream streams that exceed
// the cache collector limit or cannot be reconstructed into a cache payload.
func (h *JoinHandle) CompleteUncacheable(err error) {
	if h == nil || !h.claimFinish() {
		return
	}
	o, flight := h.orchestrator, h.flight
	unlockKey := flight.lockKey(h.storeKey)
	defer unlockKey()
	flight.mu.Lock()
	if c, ok := flight.calls[h.storeKey]; ok {
		c.err = err
		if c.live != nil {
			c.live.finish(nil)
		}
		c.finishReplay()
		o.removeFlightLocked(flight, h.storeKey, c)
		close(c.done)
	}
	flight.mu.Unlock()
	h.releaseLock(false)
}

// Fail 由 leader 在失败时调用：不写缓存，但必须唤醒等待者。
//
// Fail releases waiters to use the ordinary miss path.
func (h *JoinHandle) Fail(err error) {
	h.fail(err, nil)
}

// FailUpstream500 shares the completed upstream HTTP response with joined
// complete-replay waiters. The body is owned by the caller and must be immutable.
func (h *JoinHandle) FailUpstream500(failure UpstreamFailure) {
	h.fail(errors.New("上游返回 HTTP 500"), &failure)
}

func (h *JoinHandle) fail(err error, failure *UpstreamFailure) {
	if h == nil || !h.claimFinish() {
		return
	}

	o, flight := h.orchestrator, h.flight
	flight.mu.Lock()
	if c, ok := flight.calls[h.storeKey]; ok {
		c.err = err
		if c.replay != nil {
			c.upstreamFailure = failure
		}
		if c.live != nil {
			c.live.finish(err)
		}
		c.finishReplay()
		o.removeFlightLocked(flight, h.storeKey, c)
		close(c.done)
	}
	flight.mu.Unlock()

	if err != nil {
		tracef("join: leader 失败 key=%s err=%v", h.storeKey, err)
	}
	h.releaseLock(false)
}

// CancelFlights cancels active generations during gateway shutdown.
func (o *Orchestrator) CancelFlights() {
	if o == nil || o.flight == nil {
		return
	}
	if len(o.flightShards) == 0 {
		o.flight.cancelActive()
		return
	}
	for _, flight := range o.flightShards {
		flight.cancelActive()
	}
}

// releaseLock 释放跨副本领导权。
//
// 无论成功还是失败都必须释放：失败时若不释放，其他副本只能等租约自然过期，
// 这段时间里同一个键会被**反复重复计算**（每个副本都等不到结果又拿不到锁）。
func (h *JoinHandle) releaseLock(ready bool) {
	if h != nil && h.distributed != nil {
		h.distributed.finish(ready && h.orchestrator.isCurrentVersion(h.key), true)
		return
	}
	if h == nil || h.lockKey == "" || h.orchestrator == nil || h.orchestrator.lock == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	if err := h.orchestrator.lock.Release(ctx, h.lockKey, h.lockToken); err != nil {
		h.orchestrator.lockErrors.Add(1)
	}
}

// InFlight 返回当前进行中的合并调用数，供调试接口使用。
func (o *Orchestrator) InFlight() int {
	if o == nil {
		return 0
	}
	if len(o.flightShards) == 0 {
		return o.flight.inFlight()
	}
	total := 0
	for _, flight := range o.flightShards {
		total += flight.inFlight()
	}
	return total
}

// GetOrCompute 是缓存查询 + 合并计算的组合入口。
//
// compute 只在缓存未命中时被调用，且同一 key 的并发未命中会被合并为一次。
// 适用于"计算是一个纯函数"的场景（例如单元测试与离线预热）。
// 真实请求路径请使用 Join，因为那里的"计算"横跨调度与流式转发。
//
// ctx 只控制"本次调用愿意等多久"：它到期时本次调用立即返回错误，
// 但已经开始的推理会继续跑完并把结果写入缓存，供后续请求复用。
func (o *Orchestrator) GetOrCompute(
	ctx context.Context,
	in KeyInput,
	check CheckInput,
	compute func(ctx context.Context) ([]byte, string, error),
) (result LookupResult, shared bool, err error) {
	lookup, err := o.Lookup(in, check)
	if err != nil {
		return LookupResult{}, false, err
	}
	if lookup.Hit || !lookup.Cacheable {
		return lookup, false, nil
	}

	joined, jerr := o.Join(ctx, lookup.Key, lookup.Cacheable, lookup.Input)
	if jerr != nil {
		return lookup, false, jerr
	}
	switch joined.Status {
	case JoinWaiter, JoinStoredHit:
		lookup.Hit = true
		lookup.Entry = joined.Entry
		lookup.Layer = joined.Layer
		if joined.Status == JoinWaiter {
			lookup.Layer = "merged"
			return lookup, true, nil
		}
		return lookup, false, nil
	case JoinNotApplicable:
		// 并入失败（例如 leader 出错）：本次自行计算。
		value, contentType, cerr := compute(ctx)
		if cerr != nil {
			return lookup, false, cerr
		}
		_ = o.Store(lookup.Key, value, contentType, lookup.Decision.BypassOnly)
		now := time.Now()
		lookup.Hit = true
		lookup.Entry = &Entry{Value: value, ContentType: contentType, StoredAt: now}
		lookup.Layer = "computed"
		return lookup, false, nil
	}

	// leader：执行计算并公布结果。
	value, contentType, cerr := compute(context.Background())
	if cerr != nil {
		joined.Handle.Fail(cerr)
		return lookup, false, cerr
	}
	joined.Handle.Complete(value, contentType, lookup.Decision.BypassOnly)

	now := time.Now()
	lookup.Hit = true
	lookup.Entry = &Entry{Value: value, ContentType: contentType, StoredAt: now}
	lookup.Layer = "computed"
	return lookup, false, nil
}
