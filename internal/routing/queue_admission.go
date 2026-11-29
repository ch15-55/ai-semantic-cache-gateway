// 模块边界声明
// 职责 入队、超时、交付与取消。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"context"
	"time"

	"maas-smart-gateway/internal/registry"
)

// Wait 在队列中排队，直到被放行、被取消或队列关闭。
//
// 返回：
//
//	nil            轮到这个请求再去试一次选点
//	ErrQueueFull   对应档位的等待队列已满（→ 429）
//	ctx.Err()      等待期间被取消（超时 → 503；客户端离开 → 499）
//	ErrQueueClosed 进程退出中
//
// **放行不等于派发成功**：调用方被放行后必须自己重新调用 `Scheduler.Pick`，
// 失败时重新入队。队列不保证有容量可用——它保证的是"不会让所有等待者
// 同时去抢"。
//
// ⚠️ **这个方法是"只有放行、没有复检"的老 API**，保留它是为了兼容既有
// 单测与嵌入式调用方。生产请求路径请用 `Enqueue`：它在放行时**替调用方
// 完成**原子复检，因此不存在"被放行又失败 ⇒ 重新入队"的重入回路。
func (q *Queue) Wait(ctx context.Context, class OutputClass) error {
	if q == nil || !q.cfg.Enabled {
		return ErrQueueDisabled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.SLOEnabled() {
		return q.Enqueue(ctx, class, func() (registry.InstanceView, *Decision, *Lease, error) {
			return registry.InstanceView{}, nil, nil, nil
		}).Err
	}

	lane := LaneOf(class)
	w := &queueWaiter{
		lane: lane, ch: make(chan error, 1), enqueuedAt: time.Now(),
		deadline: time.Now().Add(time.Duration(q.cfg.MaxWaitMS) * time.Millisecond),
	}

	q.mu.Lock()
	if q.closed {
		q.rejectedClose++
		q.mu.Unlock()
		return ErrQueueClosed
	}
	if lane == LaneLong {
		if len(q.long) >= q.cfg.LongCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return ErrQueueFull
		}
		q.long = append(q.long, w)
	} else {
		if len(q.short) >= q.cfg.ShortCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return ErrQueueFull
		}
		q.short = append(q.short, w)
	}
	q.mu.Unlock()

	q.signal()

	select {
	case err := <-w.ch:
		return err
	case <-ctx.Done():
		q.drop(w)
		return ctx.Err()
	}
}

// Enqueue 把一次"因容量不足失败"的请求入队**一次**，并由队列在容量释放
// 事件到达时完成"原子复检 + 选点 + 租约"。
//
// 语义（每一项都是验收要求）：
//
//	只入队一次      调用方拿到返回值后**不得**再次入队；失败即终态。
//	放行即复检      dispatch 由队列在放行时调用，成功才把租约交出去。
//	次数有界        复检次数 <= QueueConfig.MaxRedispatchAttempts。
//	超时/取消分开   队列自己的 deadline → ErrQueueWaitTimeout；
//	                客户端离开 → ctx.Err()。
//	503 有原因      复检用尽时带回 CapacityReason / CapacityDetail。
//
// 返回 `EnqueueOutcome`，其中 `Reentries` 恒为 0 或 1。
func (q *Queue) Enqueue(ctx context.Context, class OutputClass, dispatch DispatchFunc) EnqueueOutcome {
	return q.EnqueueInput(ctx, class, 0, dispatch)
}

// EnqueueInput uses input-token tiers only when a WDRR policy is configured.
func (q *Queue) EnqueueInput(ctx context.Context, class OutputClass, inputTokens int, dispatch DispatchFunc) EnqueueOutcome {
	return q.enqueueInput(ctx, class, inputTokens, "", dispatch, nil)
}

// EnqueueInput reuses Pick for admission and prepares a request's prefix hint once.
func (s *Scheduler) EnqueueInput(ctx context.Context, class OutputClass, inputTokens int, model string, body []byte) EnqueueOutcome {
	return s.EnqueueInputInPDPool(ctx, class, inputTokens, model, body, PDAny)
}

func (s *Scheduler) EnqueueInputInPDPool(ctx context.Context, class OutputClass, inputTokens int, model string, body []byte, pool PDPool) EnqueueOutcome {
	q := s.Queue()
	if target, ok := ctx.Value(queueSLOContextKey{}).(QueueSLOTarget); ok {
		target.schedulingPool = pool
		ctx = WithQueueSLO(ctx, target)
	}
	var affinity func(string) float64
	if pool != PDDecode && q.Enabled() && !q.SLOEnabled() && q.cfg.ReleaseAffinityScan > 1 && ctx.Err() == nil {
		if lookup := s.prepareAffinity(model, body); lookup != nil {
			affinity = func(instanceID string) float64 { return lookup(instanceID, 0) }
		} else if provider, ok := s.affinity.(interface {
			PrefixKeyProvider
			AffinityFromKey
		}); ok {
			if key := provider.PrefixKey(body); key != "" {
				affinity = func(instanceID string) float64 { return provider.AffinityFromKey(model, instanceID, key) }
			}
		}
	}
	return q.enqueueInput(ctx, class, inputTokens, model, func() (registry.InstanceView, *Decision, *Lease, error) {
		return s.PickWithQueueSLO(ctx, model, body, pool, nil)
	}, affinity)
}

func (q *Queue) enqueueInput(ctx context.Context, class OutputClass, inputTokens int, model string, dispatch DispatchFunc, affinity func(string) float64) EnqueueOutcome {
	start := time.Now()
	if q == nil || !q.cfg.Enabled || dispatch == nil {
		return EnqueueOutcome{Err: ErrQueueDisabled, Waited: time.Since(start)}
	}
	if err := ctx.Err(); err != nil {
		return EnqueueOutcome{Err: err, Waited: time.Since(start)}
	}

	lane := q.InputLane(class, inputTokens)
	w := &queueWaiter{
		lane:            lane,
		inputTier:       q.inputTier(inputTokens),
		model:           model,
		ch:              make(chan error, 1),
		enqueuedAt:      start,
		deadline:        start.Add(time.Duration(q.cfg.MaxWaitMS) * time.Millisecond),
		dispatch:        dispatch,
		releaseAffinity: affinity,
	}
	q.setWaiterSLO(ctx, w)

	q.mu.Lock()
	if q.closed {
		q.rejectedClose++
		q.mu.Unlock()
		return EnqueueOutcome{Err: ErrQueueClosed, Waited: time.Since(start)}
	}
	q.observeSLOEstimateLocked(w.slo)
	if w.sloPolicy != nil && w.sloPolicy.ShedExpired {
		now := time.Now()
		q.sweepSLOLocked(now)
		if q.sloExpired(w, now) {
			q.countSLOShedLocked(w)
			q.mu.Unlock()
			return EnqueueOutcome{Err: ErrQueueSLOShed, Waited: time.Since(start)}
		}
	}
	if lane == LaneLong {
		if len(q.long) >= q.cfg.LongCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return EnqueueOutcome{Err: ErrQueueFull, Waited: time.Since(start)}
		}
		q.long = append(q.long, w)
	} else {
		if len(q.short) >= q.cfg.ShortCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return EnqueueOutcome{Err: ErrQueueFull, Waited: time.Since(start)}
		}
		q.short = append(q.short, w)
	}
	q.mu.Unlock()

	// 唤醒调度循环。注意它**不会**立刻替这个等待者做复检：调用方是在
	// `Pick` 已经失败之后才入队的，此刻立即复检几乎必然再失败一次，
	// 而每次失败都吃掉一份复检额度。真正的复检由**容量释放事件**触发
	// （或由节流后的兜底轮询触发）。
	q.signal()

	if deadline := q.sloShedDeadline(w); !deadline.IsZero() {
		return q.waitSLO(ctx, w, deadline, start)
	}
	select {
	case err := <-w.ch:
		return q.finishOutcome(w, err, start)
	case <-ctx.Done():
		live := q.abandon(w)
		return q.abandonedOutcome(w, ctx, live, start)
	}
}

// finishOutcome 汇总一次已交付的入队结果。
func (q *Queue) finishOutcome(w *queueWaiter, err error, start time.Time) EnqueueOutcome {
	q.mu.Lock()
	out := EnqueueOutcome{
		Grant:              w.grant,
		Err:                err,
		Waited:             time.Since(start),
		RedispatchAttempts: w.attempts,
		CapacityReason:     w.reason,
		CapacityDetail:     w.detail,
	}
	q.mu.Unlock()
	if out.RedispatchAttempts > 0 {
		out.Reentries = 1
	}
	if err != nil {
		out.Grant = QueueGrant{}
		out.CapacityAdmissionReason = AdmissionRejectReasonOf(Rejected{
			Reason: out.CapacityReason, Detail: out.CapacityDetail,
		})
	}
	return out
}

// abandonedOutcome 汇总一次"调用方自己离开"的入队结果。
func (q *Queue) abandonedOutcome(w *queueWaiter, ctx context.Context, live bool, start time.Time) EnqueueOutcome {
	q.mu.Lock()
	out := EnqueueOutcome{
		Err:                ctx.Err(),
		Waited:             time.Since(start),
		RedispatchAttempts: w.attempts,
	}
	expired := !w.deadline.IsZero() && !time.Now().Before(w.deadline)
	if live {
		if expired {
			q.timedOut++
		} else {
			q.clientCanceled++
		}
	}
	if out.RedispatchAttempts > 0 {
		out.Reentries = 1
	}
	q.mu.Unlock()
	if expired {
		// 等待上限先到：语义是过载（503），而不是客户端取消（499）。
		out.Err = ErrQueueWaitTimeout
	}
	return out
}

// timeout 把一个到点仍未拿到容量的等待者收尾（503 语义）。
func (q *Queue) timeout(w *queueWaiter) {
	q.mu.Lock()
	// 只有"还在队里"的等待者才计入超时：已经交付过的不能再记一次。
	if w.state == waiterDispatching || w.state == waiterPending {
		q.timedOut++
	}
	q.mu.Unlock()
	q.deliver(w, ErrQueueWaitTimeout)
}

// deliver 把结果交给等待者；若调用方已经离开，则**立即归还**租约。
//
// 归还这一步是必需的：复检可能刚好成功（拿到租约），而调用方在同一瞬间
// 因为超时离开了。归还租约后，并发名额与 Token 工作量可用于下一次放行。
func (q *Queue) deliver(w *queueWaiter, err error) {
	q.mu.Lock()
	abandoned := w.state == waiterAbandoned
	w.state = waiterDone
	g := w.grant
	q.mu.Unlock()

	if abandoned {
		if g.Lease != nil {
			g.Lease.Cancel()
		}
		return
	}
	// 非阻塞发送：等待者可能已经因为超时离开了，此时它不会再接收，
	// 但缓冲容量为 1，发送不会阻塞，也不会 panic。
	select {
	case w.ch <- err:
	default:
	}
}

// abandon 把一个已经离开（超时或取消）的等待者从队列里摘掉。
//
// 返回 true 表示调用方离开时它**还活着**（未交付），调用方据此决定
// 这一次算超时还是算客户端取消——两者必须分开统计。
//
// 找不到它是正常的：它可能已经被取出正在复检（此时由 `deliver` 归还
// 复检得到的租约），也可能已经被放行（此时放行已经发生，无法撤回，
// 只损失一次放行机会，不会造成超卖）。
func (q *Queue) abandon(w *queueWaiter) bool {
	var lease *Lease
	q.mu.Lock()
	live := w.state == waiterPending || w.state == waiterDispatching
	switch w.state {
	case waiterPending:
		if w.lane == LaneLong {
			q.long = removeWaiter(q.long, w)
		} else {
			q.short = removeWaiter(q.short, w)
		}
	case waiterDone:
		// 读掉缓冲的结果并归还可能存在的租约。
		select {
		case <-w.ch:
		default:
		}
		lease = w.grant.Lease
	}
	w.state = waiterAbandoned
	q.mu.Unlock()
	// Cancel 会发布容量释放并再次获取 q.mu，必须在锁外执行。
	if lease != nil {
		lease.Cancel()
	}
	return live
}
