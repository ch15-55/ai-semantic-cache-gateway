package routing

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ------------------------------------------------------------------
// 第 6 步 · 一次入队 + 容量释放精准唤醒
//
// 本文件覆盖验收 ③（Pick 调用次数有界）与 ④（capacity-release 只唤醒
// 对应 lane），以及共享接口冻结 §6 的合并唤醒、释放顺序与 work-conserving。
// ------------------------------------------------------------------

// bareQueueWithWaiter 在**不起调度循环**的队列上手工摆一个等待者。
//
// 与既有 queue_test.go 的 newBareQueue 同一手法：真实 loop 会立刻处理掉
// 第一个等待者，"两档都非空 + 一次定向事件"这种局面根本摆不出来。
func bareQueueWithWaiter(t *testing.T) *Queue {
	t.Helper()
	q := newBareQueue(queueCfg(func(qc *QueueConfig) {
		qc.AgingMS = 0 // 关掉老化，让定向唤醒是唯一的顺序来源
		qc.RetryIntervalMS = 5
	}))
	t.Cleanup(q.Close)
	return q
}

// TestCapacityReleaseWakesOnlyItsLane 是验收 ④。
//
// 构造：短档与长档**都非空**，然后只发布一条**长档**的容量释放事件。
//
//	定向生效 → 放行的是长请求（TargetedGrants=1）
//	未定向   → 既有顺序会先放行短请求（longCredit 只有 0.2 < 1）
//
// 后半段是**反证**：它证明这条断言不是恒真的——没有事件时这次放行
// 一定落在短档上。
func TestCapacityReleaseWakesOnlyItsLane(t *testing.T) {
	// 反证：不发事件。
	control := bareQueueWithWaiter(t)
	sh, lo := enqueue(control, LaneShort), enqueue(control, LaneLong)
	if !control.step(true) {
		t.Fatal("队列非空时 step 应当有动作")
	}
	if control.lastGranted != LaneShort {
		t.Fatalf("反证前提不成立：无事件时应按既有顺序先放行短请求，实际 %s", control.lastGranted)
	}
	select {
	case <-sh:
	default:
		t.Fatal("短请求应已被放行")
	}
	select {
	case <-lo:
		t.Fatal("长请求不应被放行")
	default:
	}

	// 正例：只发一条长档释放事件。
	q := bareQueueWithWaiter(t)
	sh2, lo2 := enqueue(q, LaneShort), enqueue(q, LaneLong)
	q.publishRelease(CapacityRelease{InstanceID: "e1", Lane: LaneLong})
	if !q.step(true) {
		t.Fatal("有事件时 step 应当有动作")
	}
	if q.lastGranted != LaneLong {
		t.Fatalf("长档释放事件应放行长请求，实际放行 %s", q.lastGranted)
	}
	st := q.Stats()
	if st.TargetedGrants != 1 {
		t.Fatalf("定向放行次数应为 1，实际 %d", st.TargetedGrants)
	}
	if st.FallbackGrants != 0 {
		t.Fatalf("目标档非空时不得回退，实际回退 %d 次", st.FallbackGrants)
	}
	select {
	case <-lo2:
	default:
		t.Fatal("长请求应已被放行")
	}
	select {
	case <-sh2:
		t.Fatal("短请求不应被这次长档事件放行（唤醒必须只针对对应 lane）")
	default:
	}
}

// TestCapacityReleaseCoalescesPerInstanceLane 锁定共享契约 §6 的**合并唤醒**。
//
// 同一实例同一档位的多次释放只能产生**一次**唤醒；不同实例（或不同档位）
// 不得被错误合并——后者会让一台实例的容量释放去唤醒另一台的等待者。
func TestCapacityReleaseCoalescesPerInstanceLane(t *testing.T) {
	q := bareQueueWithWaiter(t)

	for i := 0; i < 5; i++ {
		q.publishRelease(CapacityRelease{InstanceID: "e1", Lane: LaneLong, Tokens: 10})
	}
	if got := q.PendingReleases(); got != 1 {
		t.Fatalf("同一实例同一档位的 5 次释放必须合并为 1 条待处理事件，实际 %d", got)
	}
	st := q.Stats()
	if st.ReleaseEvents != 5 {
		t.Fatalf("原始释放次数应为 5，实际 %d", st.ReleaseEvents)
	}
	if st.ReleaseCoalesced != 4 {
		t.Fatalf("被合并掉的次数应为 4，实际 %d", st.ReleaseCoalesced)
	}

	// 不同实例、不同档位都不得合并。
	q.publishRelease(CapacityRelease{InstanceID: "e2", Lane: LaneLong})
	q.publishRelease(CapacityRelease{InstanceID: "e2", Lane: LaneShort})
	if got := q.PendingReleases(); got != 3 {
		t.Fatalf("不同 (instance, lane) 不得合并，待处理事件应为 3，实际 %d", got)
	}

	// 消费一条事件 = 一次唤醒，且这次唤醒被标记为 coalesced。
	_ = q.nextRelease()
	st = q.Stats()
	if got := st.ReleaseWakeups[ReleaseWakeupKey(LaneLong, true)]; got != 1 {
		t.Fatalf("合并唤醒计数应为 1，实际 %d（%+v）", got, st.ReleaseWakeups)
	}
	if got := st.ReleaseWakeups[ReleaseWakeupKey(LaneLong, false)]; got != 0 {
		t.Fatalf("同一条合并事件不得同时计成非合并唤醒，实际 %d", got)
	}
	// 第二条（不同实例）是独立释放 ⇒ 非合并唤醒。
	_ = q.nextRelease()
	st = q.Stats()
	if got := st.ReleaseWakeups[ReleaseWakeupKey(LaneLong, false)]; got != 1 {
		t.Fatalf("独立释放应计为非合并唤醒 1，实际 %d（%+v）", got, st.ReleaseWakeups)
	}
}

// TestCapacityReleaseFallsBackWhenLaneEmpty 锁定 work-conserving：
// 释放事件指向的档位为空时，容量不得空等，必须回退到另一档放行。
func TestCapacityReleaseFallsBackWhenLaneEmpty(t *testing.T) {
	q := bareQueueWithWaiter(t)
	sh := enqueue(q, LaneShort) // 只有短档有等待者
	q.publishRelease(CapacityRelease{InstanceID: "e1", Lane: LaneLong})

	if !q.step(true) {
		t.Fatal("长档为空时应当回退放行短请求（work-conserving）")
	}
	if q.lastGranted != LaneShort {
		t.Fatalf("回退放行应落在短档，实际 %s", q.lastGranted)
	}
	st := q.Stats()
	if st.FallbackGrants != 1 {
		t.Fatalf("回退放行次数应为 1，实际 %d", st.FallbackGrants)
	}
	if st.TargetedGrants != 0 {
		t.Fatalf("回退路径不得计入定向放行，实际 %d", st.TargetedGrants)
	}
	select {
	case <-sh:
	default:
		t.Fatal("短请求应已被放行——空闲容量不允许空等")
	}
}

// ------------------------------------------------------------------
// 一次入队 + 原子复检（真实调度器）
// ------------------------------------------------------------------

// saturatedScheduler 造一个"只剩 1 个并发名额、且已被占住"的调度器。
//
// 返回调度器、注册中心、以及那个占住名额的租约；调用方负责 Cancel 它。
func saturatedScheduler(t *testing.T, mutate func(*QueueConfig)) (*Scheduler, *registry.Registry, *Lease) {
	t.Helper()
	reg := buildRegistry(t, 32768, "e1")
	seedTTFTAndTPOT(reg, "e1", 100, 8)
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.MaxConcurrencyPerInstance = 1
		c.Queue = queueCfg(func(qc *QueueConfig) {
			qc.RetryIntervalMS = 10
			qc.MaxWaitMS = 400
			qc.MaxRedispatchAttempts = 2
			if mutate != nil {
				mutate(qc)
			}
		})
	})
	t.Cleanup(s.Close)
	_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("占位派发应成功: %v", err)
	}
	// 再来一次必须因"并发已满"失败——这是本组用例的前提。
	if _, _, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`)); !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("并发占满后 Pick 应返回 ErrAllAtCapacity，实际 %v", err)
	}
	return s, reg, lease
}

// TestQueueSingleEnqueueBoundsPickCalls 是验收 ③。
//
// 断言两件事：
//
//	① 一次入队内，同一请求的 Pick 调用次数**有上界**（1 + MaxRedispatchAttempts）
//	② 这个上界**与等待窗口无关**：窗口从 100ms 拉到 400ms，调用次数不变。
//
// 第 ② 条正是改造前形态的反面——那时 `queue.Wait` 之后反复 `Pick`，
// 调用次数随等待时长线性增长（`queue_reentries` 同步增长）。
func TestQueueSingleEnqueueBoundsPickCalls(t *testing.T) {
	run := func(t *testing.T, waitMS int) (int, int64, EnqueueOutcome) {
		t.Helper()
		s, _, lease := saturatedScheduler(t, func(qc *QueueConfig) { qc.MaxWaitMS = waitMS })
		defer lease.Cancel()

		calls := 0
		out := s.Queue().Enqueue(context.Background(), OutputClassShort,
			func() (registry.InstanceView, *Decision, *Lease, error) {
				calls++
				return s.Pick("m1", []byte(`{"max_tokens":64}`))
			})
		return calls, int64(s.Queue().Config().MaxRedispatchAttempts), out
	}

	shortCalls, maxAttempts, shortOut := run(t, 100)
	longCalls, _, longOut := run(t, 400)

	// 证据：把两次实测的调用次数打进测试日志，供报告直接引用。
	// 断言的是**上界**与**不随窗口增长**，不是某个具体数字。
	//
	// 计数口径：`calls` 只数**队列内**的复检回调次数；加上入队前那次失败的
	// `Pick`，同一请求的总调用次数是 `1 + calls`。
	t.Logf("一次请求的 Pick 调用次数：窗口 100ms ⇒ 总计 %d 次（队列内复检 %d 次，reentries=%d，err=%v）；"+
		"窗口 400ms ⇒ 总计 %d 次（队列内复检 %d 次，reentries=%d，err=%v）；"+
		"配置上界 = 1 + max_redispatch_attempts(%d) = %d",
		1+shortCalls, shortOut.RedispatchAttempts, shortOut.Reentries, shortOut.Err,
		1+longCalls, longOut.RedispatchAttempts, longOut.Reentries, longOut.Err,
		maxAttempts, 1+maxAttempts)

	bound := int(1 + maxAttempts)
	if shortCalls > bound || longCalls > bound {
		t.Fatalf("一次入队内 Pick 调用次数必须有上界 %d，实际 %d / %d", bound, shortCalls, longCalls)
	}
	if int64(shortCalls) != maxAttempts || int64(longCalls) != maxAttempts {
		t.Fatalf("复检次数应恰好用满配置上限 %d（否则说明上界是松的），实际 %d / %d",
			maxAttempts, shortCalls, longCalls)
	}
	if int64(shortOut.RedispatchAttempts) > maxAttempts || int64(longOut.RedispatchAttempts) > maxAttempts {
		t.Fatalf("复检次数不得超过配置上限 %d：%d / %d",
			maxAttempts, shortOut.RedispatchAttempts, longOut.RedispatchAttempts)
	}
	if longCalls > shortCalls {
		t.Fatalf("Pick 调用次数不得随等待窗口增长：窗口 100ms 用 %d 次，400ms 用 %d 次",
			shortCalls, longCalls)
	}
	for _, out := range []EnqueueOutcome{shortOut, longOut} {
		if out.Reentries != 0 && out.Reentries != 1 {
			t.Fatalf("queue_reentries 必须落在 {0,1}，实际 %d", out.Reentries)
		}
		// 任何失败都必须带回**明确的容量原因**（503 的可归因性）。
		if out.Err == nil {
			t.Fatal("实例一直占满时不应拿到租约")
		}
		if out.CapacityReason == "" {
			t.Fatalf("失败必须带回明确的容量原因，实际 %+v", out)
		}
		if out.CapacityAdmissionReason == "" {
			t.Fatalf("失败必须带回准入拒绝原因枚举，实际 %+v", out)
		}
	}
}

// TestQueueReleaseWakesAndGrantsLease 覆盖共享契约 §6 的完整链路：
// 释放容量 → 发布事件 → 队列唤醒 → **原子复检 + 选点 + 租约** → 交付。
//
// 它同时锁定"一次入队"：Pick 恰好被调用 2 次（入队前那次 + 队列内复检那次），
// `queue_reentries` 恰好为 1。
func TestQueueReleaseWakesAndGrantsLease(t *testing.T) {
	s, _, lease := saturatedScheduler(t, nil)
	q := s.Queue()

	calls := 0
	done := make(chan EnqueueOutcome, 1)
	go func() {
		done <- q.Enqueue(context.Background(), OutputClassShort,
			func() (registry.InstanceView, *Decision, *Lease, error) {
				calls++
				return s.Pick("m1", []byte(`{"max_tokens":64}`))
			})
	}()

	// 等它真的进了队列，再释放容量。
	waitUntil(t, "请求进入等待队列", func() bool { return q.Depth(LaneShort) == 1 })

	// 释放 = 先减可见计数、再发布 capacity-release 事件。
	lease.Cancel()

	var out EnqueueOutcome
	select {
	case out = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("容量释放后队列必须唤醒并完成派发")
	}
	if out.Err != nil {
		t.Fatalf("容量释放后复检应当成功，实际 %v（%+v）", out.Err, out)
	}
	if out.Grant.Lease == nil {
		t.Fatal("复检成功必须交付一个新的 Lease（否则调用方无处释放预留）")
	}
	if out.Grant.View.ID != "e1" {
		t.Fatalf("应派发到 e1，实际 %s", out.Grant.View.ID)
	}
	if out.Reentries != 1 {
		t.Fatalf("成功复检的 queue_reentries 应为 1，实际 %d", out.Reentries)
	}
	if out.RedispatchAttempts != 1 {
		t.Fatalf("成功路径只应复检 1 次，实际 %d", out.RedispatchAttempts)
	}
	if calls != 1 {
		t.Fatalf("队列内应恰好调用 1 次 Pick，实际 %d", calls)
	}
	// 交付的租约必须是真的：Commit / Cancel 都要能正常配对。
	out.Grant.Lease.Commit()
	out.Grant.Lease.Cancel()
	if got := s.ReservedSnapshot()["e1"]; got != 0 {
		t.Fatalf("租约释放后该实例的预留应归零，实际 %d", got)
	}

	st := q.Stats()
	if st.RedispatchSucceeded != 1 {
		t.Fatalf("复检成功计数应为 1，实际 %d", st.RedispatchSucceeded)
	}
	if st.ReleaseEvents == 0 {
		t.Fatal("释放必须发布 capacity-release 事件")
	}
}

// TestQueueReleaseOrderPrecedesWakeup 锁定共享契约 §6 的**释放顺序**：
// 复检被唤醒时，释放的可见计数必须**已经**减掉。
//
// 反例（先唤醒后释放）下，回调里读到的预留数仍是 1——那样这次复检
// 必然落空，既烧掉一次复检额度又虚增唤醒次数。
func TestQueueReleaseOrderPrecedesWakeup(t *testing.T) {
	s, _, lease := saturatedScheduler(t, nil)
	q := s.Queue()

	observed := make(chan int, 1)
	done := make(chan EnqueueOutcome, 1)
	go func() {
		done <- q.Enqueue(context.Background(), OutputClassShort,
			func() (registry.InstanceView, *Decision, *Lease, error) {
				// 复检发生的那一刻，被释放的预留必须已经可见地减少了。
				observed <- s.ReservedSnapshot()["e1"]
				return s.Pick("m1", []byte(`{"max_tokens":64}`))
			})
	}()
	waitUntil(t, "请求进入等待队列", func() bool { return q.Depth(LaneShort) == 1 })
	lease.Cancel()

	select {
	case got := <-observed:
		if got != 0 {
			t.Fatalf("唤醒时释放必须已经生效（预留应为 0），实际读到 %d ⇒ 顺序被颠倒", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("容量释放后复检必须被触发")
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("入队调用没有返回")
	}
}

// TestQueueOutcomesCountedSeparately 锁定"队列满 / 超时 / 客户端取消分别统计"。
func TestQueueOutcomesCountedSeparately(t *testing.T) {
	t.Run("queue_full", func(t *testing.T) {
		q := newBareQueue(queueCfg(func(qc *QueueConfig) { qc.ShortCapacity = 1 }))
		defer q.Close()
		enqueue(q, LaneShort) // 占满唯一等待位

		out := q.Enqueue(context.Background(), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
			return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
		})
		if !errors.Is(out.Err, ErrQueueFull) {
			t.Fatalf("队列满应返回 ErrQueueFull（→429），实际 %v", out.Err)
		}
		st := q.Stats()
		if st.RejectedFull != 1 {
			t.Fatalf("队列满计数应为 1，实际 %d", st.RejectedFull)
		}
		if st.TimedOut != 0 || st.ClientCanceled != 0 {
			t.Fatalf("队列满不得被计成超时或客户端取消：%+v", st)
		}
	})

	t.Run("client_canceled", func(t *testing.T) {
		q := newBareQueue(queueCfg(func(qc *QueueConfig) {
			qc.MaxWaitMS = 5000 // 远大于下面的取消时刻
		}))
		defer q.Close()

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan EnqueueOutcome, 1)
		go func() {
			done <- q.Enqueue(ctx, OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
				return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
			})
		}()
		waitUntil(t, "请求进入等待队列", func() bool { return q.Depth(LaneShort) == 1 })
		cancel()

		out := <-done
		if !errors.Is(out.Err, context.Canceled) {
			t.Fatalf("客户端离开应返回 context.Canceled（→499），实际 %v", out.Err)
		}
		st := q.Stats()
		if st.ClientCanceled != 1 {
			t.Fatalf("客户端取消计数应为 1，实际 %d", st.ClientCanceled)
		}
		if st.TimedOut != 0 {
			t.Fatalf("未到等待上限不得计成超时，实际 %d", st.TimedOut)
		}
		if st.RejectedFull != 0 {
			t.Fatalf("不得计成队列满，实际 %d", st.RejectedFull)
		}
	})

	t.Run("timed_out", func(t *testing.T) {
		// 用**真实调度器**：队列内部的等待上限由 MaxWaitMS 决定，
		// 而调用方的 ctx 不设超时，好让"超时"这件事只可能由队列自己判定。
		s, _, lease := saturatedScheduler(t, func(qc *QueueConfig) {
			qc.MaxWaitMS = 60
			qc.MaxRedispatchAttempts = 1
		})
		defer lease.Cancel()

		out := s.Queue().Enqueue(context.Background(), OutputClassShort,
			func() (registry.InstanceView, *Decision, *Lease, error) {
				return s.Pick("m1", []byte(`{"max_tokens":64}`))
			})
		if out.Err == nil {
			t.Fatal("实例一直占满时不应拿到租约")
		}
		st := s.Queue().Stats()
		if st.ClientCanceled != 0 {
			t.Fatalf("没有客户端取消，不得计入：%+v", st)
		}
		if st.TimedOut+st.RedispatchFailed == 0 {
			t.Fatalf("超时或复检用尽必须被计入，实际 %+v", st)
		}
		// 无论走哪条路径，都必须带回明确的容量原因。
		if out.CapacityReason == "" {
			t.Fatalf("失败必须带回明确的容量原因，实际 %+v", out)
		}
	})
}

// TestQueueGiveUpReportsDominantCapacityReason 锁定"任何 503 都必须有
// 明确的容量原因"：复检用尽时给出的原因必须是**准入的那一维**，
// 而不是一个笼统的过载。
func TestQueueGiveUpReportsDominantCapacityReason(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	seedTTFTAndTPOT(reg, "e1", 100, 8)
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.MaxConcurrencyPerInstance = 1
		c.Queue = queueCfg(func(qc *QueueConfig) {
			qc.RetryIntervalMS = 5
			qc.MaxWaitMS = 400
			qc.MaxRedispatchAttempts = 1
		})
	})
	defer s.Close()

	_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("占位派发应成功: %v", err)
	}
	defer lease.Cancel()

	out := s.Queue().Enqueue(context.Background(), OutputClassShort,
		func() (registry.InstanceView, *Decision, *Lease, error) {
			return s.Pick("m1", []byte(`{"max_tokens":64}`))
		})
	if out.Err == nil {
		t.Fatal("实例占满时不应拿到租约")
	}
	if out.CapacityReason != ReasonConcurrency {
		t.Fatalf("容量原因应为 %s（并发上限），实际 %q（%s）",
			ReasonConcurrency, out.CapacityReason, out.CapacityDetail)
	}
	if out.CapacityAdmissionReason != AdmissionRejectRequestBudget {
		t.Fatalf("准入拒绝原因应为 %s，实际 %s",
			AdmissionRejectRequestBudget, out.CapacityAdmissionReason)
	}
	if !isBusyReason(out.CapacityReason) {
		t.Fatalf("%s 必须属于「忙」族，否则调用方会把它映射成 502 故障", out.CapacityReason)
	}
}

// TestQueueEnqueueDisabledIsExplicit 锁定"队列未启用时不改变任何行为"。
func TestQueueEnqueueDisabledIsExplicit(t *testing.T) {
	var nilQueue *Queue
	out := nilQueue.Enqueue(context.Background(), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
		t.Fatal("未启用时不得调用复检回调")
		return registry.InstanceView{}, nil, nil, nil
	})
	if !errors.Is(out.Err, ErrQueueDisabled) {
		t.Fatalf("nil 队列应返回 ErrQueueDisabled，实际 %v", out.Err)
	}

	off := NewQueue(QueueConfig{})
	defer off.Close()
	called := false
	out = off.Enqueue(context.Background(), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
		called = true
		return registry.InstanceView{}, nil, nil, nil
	})
	if !errors.Is(out.Err, ErrQueueDisabled) {
		t.Fatalf("未启用时应返回 ErrQueueDisabled，实际 %v", out.Err)
	}
	if called {
		t.Fatal("未启用时一次都不得调用复检回调")
	}
	if off.Stats().RedispatchAttempts != 0 {
		t.Fatal("未启用时不得产生任何复检计数")
	}
}

// ------------------------------------------------------------------
// R8 硬断言：短档 aging 不得把长档饿死
// ------------------------------------------------------------------

// grantOrderOf 在不起调度循环的队列上按既有顺序放行到空，返回档位序列。
func grantOrderOf(q *Queue) []QueryLane {
	var order []QueryLane
	for q.grantOne() {
		order = append(order, q.lastGranted)
	}
	return order
}

// TestShortAgingDoesNotStarveLongCredit 是上级（R8 裁决）要求的**硬断言**：
// **短档 aging 生效时，长档的保底（`longCredit`）仍然必须被满足**。
//
// 为什么这条必须单独守：改造后队列里叠了**两个偏置**——
//
//	① 事件定向排在"短优先 + 长保底"之前（§6 要求"只唤醒对应 lane"）
//	② aging 扩展到了短档（否则短请求会被长档的定向唤醒持续阻塞）
//
// 老化对**长档**是一次"透支"（放行后 `longCredit` 归零），对**短档**却
// 没有任何额度代价。因此若老化整体排在保底之前，一批**已老化的短请求**
// 可以一次次插在保底前面，把长请求无限期推后——这正是"短档 aging 生效
// ⇒ 长档被饿死"的形态，与"不得让 long 饥饿"直接冲突。
//
// 断言用的是保底的**定义**（而不是某个魔数）：份额 s 意味着长请求至少
// 每 `ceil(1/s)` 次放行要拿到一次。这里 s = 0.5 ⇒ 长档必须在前 **2** 次
// 放行之内出现，**哪怕短队列里全是已老化的等待者**。
//
// 反证（上级要求）：把短档 aging 关掉（`AgingMS = 0`）重跑同一场景，
// 长档的放行次数与位置**不得显著变化**——本用例断言的是两者**完全相同**。
// 这条反证把"短档 aging 改变了长档待遇"这件事变成可观测的差异：
// 若实现退化成"老化无条件压过保底"，开 aging 的那一轮长档会掉到第 5 位
// （见 REPORT.md 的变异记录），与关 aging 的那一轮不再相等。
func TestShortAgingDoesNotStarveLongCredit(t *testing.T) {
	const share = 0.5
	const shortWaiters = 5

	// run 在同一个场景上跑一次，返回放行顺序与队列统计。
	// agingMS 是唯一变量：0 = 关闭短档 aging（反证用）。
	run := func(agingMS int) ([]QueryLane, QueueStats) {
		q := newBareQueue(queueCfg(func(qc *QueueConfig) {
			qc.LongReservedShare = share
			qc.AgingMS = agingMS
			qc.RetryIntervalMS = 1
		}))
		defer q.Close()
		// 短队列里**全部**是已老化的等待者（年龄远大于阈值）：
		// 这是对长档保底最不利的局面。
		for i := 0; i < shortWaiters; i++ {
			q.short = append(q.short, &queueWaiter{
				lane: LaneShort, ch: make(chan error, 1),
				enqueuedAt: time.Now().Add(-time.Second),
			})
		}
		// 长请求是**新鲜**的（它自己不能靠老化拿位置，只能靠保底）。
		longCh := enqueue(q, LaneLong)
		order := grantOrderOf(q)
		select {
		case <-longCh:
		default:
			t.Fatal("长请求必须被放行（保底不得被短档 aging 压过）")
		}
		return order, q.Stats()
	}

	limit := 1 // ceil(1/share) - 1：份额 0.5 时长档必须在前 2 次放行之内出现
	longPos := func(order []QueryLane) int {
		for i, l := range order {
			if l == LaneLong {
				return i
			}
		}
		return -1
	}

	withAging, st := run(20)
	withoutAging, _ := run(0)

	if len(withAging) != shortWaiters+1 {
		t.Fatalf("短档 aging 生效时应放行全部 %d 个等待者，实际顺序 %v", shortWaiters+1, withAging)
	}
	if st.ShortAgedGrants == 0 {
		t.Fatal("本场景构造有误：短档 aging 应当至少生效一次（否则这条断言没有覆盖 R8）")
	}
	if st.AgedGrants != st.ShortAgedGrants {
		t.Fatalf("本场景没有长档老化，AgedGrants 应全部来自短档：AgedGrants=%d ShortAgedGrants=%d",
			st.AgedGrants, st.ShortAgedGrants)
	}
	pos := longPos(withAging)
	if pos < 0 {
		t.Fatalf("长档必须被放行，实际顺序 %v", withAging)
	}
	if pos > limit {
		t.Fatalf("长档保底未被满足：份额 %.1f 要求长请求在前 %d 次放行内出现，"+
			"实际在第 %d 位（顺序 %v）⇒ 短档 aging 把长档饿死了",
			share, limit+1, pos+1, withAging)
	}
	if st.LongGranted != 1 {
		t.Fatalf("长档放行次数应为 1，实际 %d", st.LongGranted)
	}

	// 反证（上级要求）：把短档 aging 关掉重跑同一场景，长档的待遇
	// **不得显著变化**——这里断言的是**完全相同**（位置与整条顺序）。
	if got := longPos(withoutAging); got != pos {
		t.Fatalf("关掉短档 aging 后长档位置不得变化：开 aging 在第 %d 位，关 aging 在第 %d 位",
			pos+1, got+1)
	}
	if len(withAging) != len(withoutAging) {
		t.Fatalf("两次运行的放行次数应相同：开 %v，关 %v", withAging, withoutAging)
	}
	for i := range withAging {
		if withAging[i] != withoutAging[i] {
			t.Fatalf("短档 aging 不得改变长档的待遇：开 aging %v，关 aging %v", withAging, withoutAging)
		}
	}
}

// TestQueueBoundCriterionIsMachineReadable 把上级采纳的**正式判据**做成
// 机器可读的一行：一次入队内 `Pick` 调用次数的实测值与上界。
//
// 为什么单独一条用例：验收要看 `queue_reentries ∈ {0,1}`，因此这个上界
// 必须能从正式面读出来，而不是只靠"测试通过"这一位信息。三个面：
//
//	① **访问日志**（正式面，逐请求）：`queue_pick_calls` /
//	   `queue_redispatch_attempts` / `queue_reentries`，由 M11 写入；
//	② **运行时诊断**：`QueueStats.RedispatchAttempts/Succeeded/Failed`、
//	   `EnqueueOutcome.RedispatchAttempts/Reentries`；
//	③ **本用例的日志行**：带稳定前缀 `M7-QUEUE-BOUND:`，供压测/验收脚本
//	   grep。**它只在 `go test -v`（或该用例失败）时可见**——`go test`
//	   对通过的包只打印一行 `ok`。验收命令因此固定写成：
//
//	       go test -count=1 -v -run TestQueueBoundCriterionIsMachineReadable \
//	           ./internal/routing/ | grep '^M7-QUEUE-BOUND:'
//
// 用 `fmt.Printf` 而不是 `t.Logf`：前者不经 testing 的缓冲，在任何
// 显示该测试输出的场景下都是原样的单行记录（`t.Logf` 会带缩进与前缀）。
func TestQueueBoundCriterionIsMachineReadable(t *testing.T) {
	s, _, lease := saturatedScheduler(t, nil)
	defer lease.Cancel()

	calls := 0
	out := s.Queue().Enqueue(context.Background(), OutputClassShort,
		func() (registry.InstanceView, *Decision, *Lease, error) {
			calls++
			return s.Pick("m1", []byte(`{"max_tokens":64}`))
		})
	maxAttempts := int64(s.Queue().Config().MaxRedispatchAttempts)
	// 正式判据：同一请求的 Pick 调用次数 <= 1 + max_redispatch_attempts。
	total := int64(1 + calls)
	if total > 1+maxAttempts {
		t.Fatalf("Pick 调用次数 %d 超过正式上界 1 + %d", total, maxAttempts)
	}
	if out.Reentries != 0 && out.Reentries != 1 {
		t.Fatalf("queue_reentries 必须落在 {0,1}，实际 %d", out.Reentries)
	}
	fmt.Printf("M7-QUEUE-BOUND: pick_calls=%d upper_bound=%d max_redispatch_attempts=%d "+
		"queue_reentries=%d redispatch_attempts=%d capacity_reason=%q admission_reason=%q\n",
		total, 1+maxAttempts, maxAttempts, out.Reentries, out.RedispatchAttempts,
		string(out.CapacityReason), out.CapacityAdmissionReason)
}
