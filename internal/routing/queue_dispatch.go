// 模块边界声明
// 职责 唤醒、队列仲裁与重派发。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"errors"
	"slices"
	"time"
)

// signal 非阻塞地唤醒调度循环。
func (q *Queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// loop 是队列的调度循环。
//
// 它与引入第 6 步之前的形态有两个本质区别：
//
//	① **事件驱动**：容量释放事件到达时立刻做一次**定向**放行（+ 原子复检）；
//	   没有事件时不空转——兜底节拍只保证 work-conserving，不是轮询主力。
//	② **兜底节拍与事件分离**：`timer` 只在"确实还有等待者"时才保持武装，
//	   队列空闲时这个 goroutine 完全静默（与"关闭时不遗留 goroutine"同源）。
//
// 节流的必要性：一次容量释放若把全部等待者同时唤醒，它们会同时重新选点、
// 同时失败——后端的瞬时竞争被原样搬进了调度器，队列等于没起作用。
func (q *Queue) loop() {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	var tick <-chan time.Time
	for {
		fallback := false
		select {
		case <-q.stop:
			return
		case <-q.wake:
		case <-tick:
			tick = nil
			fallback = true
		}

		// 一次合并唤醒可补满多个空槽；每次仍经 Pick 原子预留，首次失败即停。
		handled := false
		for q.hasWaiters() && q.hasPendingEvents() {
			select {
			case <-q.stop:
				return
			default:
			}
			if !q.drain(true) {
				break
			}
			handled = true
		}
		// 入队通知只启动定时器，不能消耗已有等待者的复检额度，
		// 也不能不断推迟已武装的兜底节拍。
		if fallback && !handled && q.hasWaiters() {
			q.drain(false)
		}
		if q.hasWaiters() {
			if tick == nil {
				q.armThrottle(timer)
				tick = timer.C
			}
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			tick = nil
		}
	}
}

// armThrottle 武装无释放事件时的兜底节拍，不限制成功派发的吞吐。
//
// 它只"武装"不等待：真正的等待发生在循环顶部的 select，因此事件到达时
// 可以立刻打断节流——这正是事件驱动相对固定轮询的优势。
func (q *Queue) armThrottle(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(time.Duration(q.cfg.RetryIntervalMS) * time.Millisecond)
}

// hasPendingEvents 报告是否还有未消费的容量释放事件。
func (q *Queue) hasPendingEvents() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending) > 0
}

// hasWaiters 报告队列里是否还有等待者。
func (q *Queue) hasWaiters() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.short) > 0 || len(q.long) > 0
}

// step 执行一轮"取等待者 → 放行或原子复检"。
//
// eventDriven 为 true 表示本轮由**容量释放事件**驱动（做定向放行）；
// 为 false 表示兜底节拍（走普通顺序，且跳过刚入队的等待者）。
//
// 返回 false 表示没有可处理的对象（两档都空）。
//
// 定向唤醒是**偏好而不是过滤**：
//
//	事件指定的档位非空  → 从该档取（这就是"只唤醒对应的 lane/tier"）
//	事件指定的档位为空  → 回退到另一档（这就是 work-conserving：
//	                      空闲容量不因为有档位偏好而被浪费）
func (q *Queue) step(eventDriven bool) bool {
	release := pendingRelease{lane: LaneUnspecified}
	if eventDriven {
		release = q.nextRelease()
	}
	handled, _ := q.dispatchNext(release, !eventDriven)
	return handled
}

// drain 使用一次唤醒填充空闲容量。成功才继续，失败即停止；批次最多
// 处理开始时的等待者数，避免取消归还、新入队或持续释放造成无限循环。
func (q *Queue) drain(eventDriven bool) bool {
	release := pendingRelease{lane: LaneUnspecified}
	if eventDriven {
		release = q.nextRelease()
	}
	q.mu.Lock()
	limit := len(q.short) + len(q.long)
	q.mu.Unlock()
	handled := false
	for i := 0; i < limit; i++ {
		select {
		case <-q.stop:
			return handled
		default:
		}
		if release.instance != "" && q.cfg.ReleaseAffinityScan > 1 && i >= release.merged {
			// Let another release use its own affinity hint first. With no
			// pending release, continue filling capacity in the usual order.
			if q.hasPendingEvents() {
				break
			}
			release.instance = ""
		}
		processed, progress := q.dispatchNext(release, !eventDriven)
		handled = handled || processed
		if !progress {
			break
		}
	}
	return handled
}

func (q *Queue) dispatchNext(release pendingRelease, blindGate bool) (bool, bool) {
	eventDriven := !blindGate
	target := release.lane
	if q.SLOEnabled() {
		target = LaneUnspecified
	}
	w, targeted := q.popNext(release, blindGate)
	if w == nil && eventDriven && target != LaneUnspecified {
		// 事件指定的档位为空：**回退**到普通放行，不让容量空等。
		w, _ = q.popNext(pendingRelease{lane: LaneUnspecified}, false)
	}
	if w == nil {
		return false, false
	}
	if w.sloPolicy != nil && w.sloPolicy.WorkConserving {
		defer q.finishSLODispatch(w)
	}
	// 记账分开：定向唤醒真的落到了目标档（TargetedGrants），
	// 还是因为目标档为空/额度不够而回退到了另一档（FallbackGrants）。
	// 后者非零即证明 work-conserving 生效：空闲容量不因为有档位偏好被浪费。
	switch {
	case eventDriven && target != LaneUnspecified && w.lane != target:
		q.mu.Lock()
		q.fallbackGrants++
		q.mu.Unlock()
	case targeted:
		q.mu.Lock()
		q.targetedGrants++
		q.mu.Unlock()
	}
	if w.dispatch == nil {
		// 既有 Wait 路径：放行即可（语义与引入本步之前一致）。
		q.deliver(w, nil)
		return true, false // 未原子预留容量，不能据此连续放行。
	}
	// 到点仍未拿到容量的等待者不再消耗一次完整决策。
	if !w.deadline.IsZero() && !time.Now().Before(w.deadline) {
		q.timeout(w)
		return true, true
	}
	return true, q.redispatch(w)
}

// nextRelease 取出一条待处理的容量释放事件，并记一次唤醒。
//
// merged > 1 表示这次唤醒是**合并**的结果（同一实例同一档位
// 在该事件被消费之前释放了多次）。两档的计数会作为
// `routecache_capacity_release_wakeups_total{lane, coalesced}` 的输入。
func (q *Queue) nextRelease() pendingRelease {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return pendingRelease{lane: LaneUnspecified}
	}
	ev := q.pending[0]
	q.pending = q.pending[1:]
	coalesced := ev.merged > 1
	switch ev.lane {
	case LaneLong:
		if coalesced {
			q.wakeLongCoalesced++
		} else {
			q.wakeLongDirect++
		}
	case LaneShort:
		if coalesced {
			q.wakeShortCoalesced++
		} else {
			q.wakeShortDirect++
		}
	default:
		if coalesced {
			q.wakeAnyCoalesced++
		} else {
			q.wakeAnyDirect++
		}
	}
	return ev
}

// publishRelease 发布一次容量释放事件。
//
// **不导出**（缺陷 F11 的修复）：它是"减少计数"的对偶动作，只允许由
// `Scheduler.releaseReservation` 在**减完之后**调用。导出会让 M7 之外的
// 模块能独立发布一次事件，从而重新制造"只唤醒不释放"的可能——那正是
// 修复前两段式设计的形态。包外调用方一律走 `Scheduler.FinishWork`。
//
// **合并唤醒**：同一实例同一档位的多次释放，如果上一次还没有被消费，
// 就合并成一条（`merged++`），不产生第二次唤醒。没有这一步，一次长请求
// 的每个 decode 进度回调都会变成一次完整的两阶段决策，而它们指向的是
// 同一份刚腾出来的容量——第一次就能把它用掉，后面的全是空转。
//
// 它是**提示**而不是账本：事件丢失不会漏掉容量（循环还有兜底节拍），
// 但它决定了"唤醒是否精准"——没有它，等待者只能靠定时轮询，
// 而轮询在过载时是纯粹的浪费（大多数轮次都注定失败）。
func (q *Queue) publishRelease(ev CapacityRelease) {
	if q == nil || !q.cfg.Enabled {
		return
	}
	q.mu.Lock()
	q.releaseEvents++
	merged := false
	for i := range q.pending {
		if q.pending[i].instance == ev.InstanceID && q.pending[i].lane == ev.Lane {
			q.pending[i].merged++
			q.pending[i].tokens += ev.Tokens
			q.releaseCoalesced++
			merged = true
			break
		}
	}
	if !merged {
		if len(q.pending) >= queueReleaseBacklog {
			q.releaseDropped++
		} else {
			q.pending = append(q.pending, pendingRelease{
				instance: ev.InstanceID, lane: ev.Lane, merged: 1, tokens: ev.Tokens,
			})
		}
	}
	q.mu.Unlock()
	q.signal()
}

// popNext 按放行顺序取一个等待者并完成记账。返回 (等待者, 是否由事件定向)。
//
// 放行顺序（越靠前越优先）：
//
//	① **长档保底额度已到 1** ⇒ 先满足保底（硬承诺）
//	② 老化：某一档的**队首**年龄到阈值
//	③ 事件定向：容量释放事件指定的档位非空 ⇒ 从该档取
//	④ 既有顺序：短优先 / 长兜底
//
// **① 为什么必须排在 ②（老化）之前**：老化对**长档**是一次"透支"
// （放行后额度归零），对**短档**却没有任何额度代价。若老化整体排在
// 保底之前，一批**已老化的短请求**可以一次次插在保底前面，把长请求
// 无限期推后——那正是"短档 aging 生效 ⇒ 长档被饿死"的形态，而它与
// 本项"不得让 long 饥饿"的要求直接冲突。把保底提到最前之后：
//
//	额度 < 1 时老化仍然越过保底（长档老化的既有语义**一字未改**——
//	        额度本来就没到，谈不上"越过"）
//	额度 ≥ 1 时长档先拿（保底是承诺，不是偏好）
//
// ② 排在 ③ 之前：定向唤醒是"效率"考虑，老化是"不被饿死"的活性保证。
// ③ 排在 ④ 之前：这就是"只唤醒对应的 lane/tier"。
//
// blindGate 为 true 时，**普通放行**（④ 与"事件无档位"两种情况之外的
// 兜底节拍）只挑"入队已满一个 RetryIntervalMS"的等待者：刚入队的请求
// 是在 `Pick` 刚刚失败之后进来的，此刻盲试一次几乎必然再失败一次，
// 而每次失败都吃掉一份复检额度。让它等一次事件或等一个节拍，
// 才是"事件驱动而不是轮询"的形态。老化与事件定向不受这条限制。
func (q *Queue) popNext(release pendingRelease, blindGate bool) (*queueWaiter, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.SLOEnabled() {
		return q.popSLOLocked(blindGate, time.Now()), false
	}
	if q.cfg.InputWeights[0] > 0 {
		return q.popWeighted(blindGate, release.instance), false
	}
	target := release.lane

	q.longCredit += q.cfg.LongReservedShare
	if q.longCredit > 1 {
		q.longCredit = 1
	}

	agedLane := q.agedLaneLocked()
	ready := func(w *queueWaiter) bool {
		if !blindGate || w == nil {
			return true
		}
		return time.Since(w.enqueuedAt) >= time.Duration(q.cfg.RetryIntervalMS)*time.Millisecond
	}

	var lane *[]*queueWaiter
	aged, targeted := false, false
	switch {
	case len(q.long) > 0 && q.longCredit >= 1 && ready(q.long[0]):
		// ① 长档保底：与老化、事件定向无关的硬承诺。
		lane = &q.long
	case agedLane == LaneLong && len(q.long) > 0:
		lane, aged = &q.long, true
	case agedLane == LaneShort && len(q.short) > 0:
		lane, aged = &q.short, true
	case target == LaneLong && len(q.long) > 0:
		lane, targeted = &q.long, true
	case target == LaneShort && len(q.short) > 0:
		lane, targeted = &q.short, true
	case len(q.short) > 0 && ready(q.short[0]):
		lane = &q.short
	case len(q.long) > 0 && ready(q.long[0]):
		lane = &q.long
	default:
		return nil, false
	}
	index := 0
	if !aged && release.instance != "" && q.cfg.ReleaseAffinityScan > 1 {
		index = q.affinityIndex(*lane, 0, release.instance, time.Now(), nil)
	}
	w := takeWaiter(lane, index)

	// 长请求的额度结算。
	//
	// 定向放行是一次**透支**：它没有用到保底额度，若照常减 1（或干脆不减），
	// 长请求的长期出队份额会漂到 `LongReservedShare` 之上，反过来饿死短请求。
	// 归零让定向放行的作用严格限定在"这次事件是长档释放的"，
	// 不改变长期的档位构成。
	if w.lane == LaneLong {
		if aged || targeted {
			q.longCredit = 0
		} else {
			q.longCredit -= 1
		}
	}

	q.granted++
	q.lastGranted = w.lane
	if w.lane == LaneLong {
		q.longGranted++
		if aged {
			q.agedGrants++
		}
	} else {
		q.shortGranted++
		if aged {
			q.agedGrants++
			q.shortAged++
		}
	}
	w.state = waiterDispatching
	return w, targeted
}

// agedLaneLocked 返回队首已经老化的档位（未启用 aging 或没有老化时返回 LaneUnspecified）。
//
// 只看**队首**：队列是 FIFO，队首就是最老的；扫全队列取最老只是把 O(1)
// 变成 O(n)，而在 FIFO 下结果相同。
func (q *Queue) agedLaneLocked() QueryLane {
	if q.cfg.AgingMS <= 0 {
		return LaneUnspecified
	}
	threshold := time.Duration(q.cfg.AgingMS) * time.Millisecond
	if len(q.long) > 0 && time.Since(q.long[0].enqueuedAt) >= threshold {
		return LaneLong
	}
	if len(q.short) > 0 && time.Since(q.short[0].enqueuedAt) >= threshold {
		return LaneShort
	}
	return LaneUnspecified
}

// grantOne 放行一个等待者（不加复检）。返回 false 表示没有可放行的对象。
//
// ⚠️ 保留它是因为既有单测用它**直接**驱动"放行顺序"（不起调度循环，
// 手工摆出"长请求先入队、短请求后入队"这类场景）。生产路径一律走
// `step` → `popNext`，两条路径共用同一套顺序与记账，因此不存在两套放行规则。
func (q *Queue) grantOne() bool {
	w, _ := q.popNext(pendingRelease{lane: LaneUnspecified}, false)
	if w == nil {
		return false
	}
	q.deliver(w, nil)
	return true
}

// redispatch 对一个等待者执行"原子复检 + 选点 + 租约"。
//
// 复检**在锁外**执行：`dispatch` 最终会调 `Scheduler.Pick`，而 Pick 要拿
// 调度器锁；释放预留的路径是"持调度器锁 → 拿队列锁"，因此这里必须
// 反过来把队列锁放掉，否则构成自锁死。
func (q *Queue) redispatch(w *queueWaiter) bool {
	q.mu.Lock()
	if w.state == waiterAbandoned {
		q.mu.Unlock()
		return true
	}
	if q.sloExpired(w, time.Now()) {
		q.notifySLOShedLocked(w)
		q.mu.Unlock()
		return true
	}
	w.attempts++
	q.mu.Unlock()
	view, dec, lease, err := w.dispatch()

	q.mu.Lock()
	q.redispatchAttempts++
	if w.state != waiterAbandoned && q.sloExpired(w, time.Now()) {
		q.notifySLOShedLocked(w)
		q.mu.Unlock()
		if lease != nil {
			lease.Cancel()
		}
		return true
	}
	exhausted := err != nil && (w.attempts >= q.cfg.MaxRedispatchAttempts ||
		!errors.Is(err, ErrAllAtCapacity))
	if err == nil {
		q.redispatchSucceeded++
		w.grant = QueueGrant{View: view, Decision: dec, Lease: lease}
		q.mu.Unlock()
		q.deliver(w, nil)
		return true
	}
	q.redispatchFailed++
	if w.state == waiterAbandoned {
		q.mu.Unlock()
		return false
	}
	if q.closed {
		q.mu.Unlock()
		q.deliver(w, ErrQueueClosed)
		return false
	}
	if dec != nil {
		w.reason, w.detail = dominantCapacityReason(dec)
	}
	if !exhausted {
		// 回队**不是**重新入队：等待者从来没有离开过队列，调用方也从未
		// 被唤醒过，因此不产生任何"重入"。
		w.state = waiterPending
		lane := &q.short
		if w.lane == LaneLong {
			lane = &q.long
		}
		index := 0
		if q.cfg.ReleaseAffinityScan > 1 {
			// A waiter selected out of order goes behind older arrivals again.
			for index < len(*lane) && !(*lane)[index].enqueuedAt.After(w.enqueuedAt) {
				index++
			}
		}
		*lane = slices.Insert(*lane, index, w)
		q.mu.Unlock()
		return false
	}
	// 复检次数用尽（或错误性质已变）：以**明确的容量原因**收尾。
	// 宁可给出一个"被哪一维预算挡住"的 503，也不要继续空转——
	// 后者会同时恶化 queue_reentries 与端到端延迟，却换不来成功率。
	q.mu.Unlock()
	q.deliver(w, ErrQueueRedispatch)
	return false
}

// drop 把一个已经离开的等待者从队列里摘掉（`Wait` 路径）。
//
// 与 `abandon` 分开是为了**不改既有语义**：`Wait` 的取消计数叫 `Canceled`
// （客户端语境下的"这次排队作废"），而新路径要把"队列判定超时"与
// "客户端离开"分开，两者用不同的计数器。
func (q *Queue) drop(w *queueWaiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.canceled++
	if w.lane == LaneLong {
		q.long = removeWaiter(q.long, w)
		return
	}
	q.short = removeWaiter(q.short, w)
}

func takeWaiter(list *[]*queueWaiter, index int) *queueWaiter {
	w := (*list)[index]
	if index == 0 {
		(*list)[0] = nil
		*list = (*list)[1:]
	} else {
		*list = slices.Delete(*list, index, index+1)
	}
	return w
}

// affinityIndex runs under the queue lock. The prepared affinity lookup reads
// only the local prefix directory. Admission and lease acquisition stay outside.
func (q *Queue) affinityIndex(waiters []*queueWaiter, head int, instanceID string, now time.Time, eligible func(*queueWaiter) bool) int {
	oldest := waiters[head]
	scan := q.cfg.ReleaseAffinityScan
	if oldest.affinityBypasses >= scan-1 ||
		(!oldest.deadline.IsZero() && !now.Before(oldest.deadline)) {
		return head
	}
	best, bestScore := head, 0.0
	for i := head; i < head+min(scan, len(waiters)-head); i++ {
		w := waiters[i]
		if w.releaseAffinity == nil || (!w.deadline.IsZero() && !now.Before(w.deadline)) ||
			(eligible != nil && !eligible(w)) {
			continue
		}
		if score := w.releaseAffinity(instanceID); score > bestScore {
			if i == head {
				return head
			}
			best, bestScore = i, score
			if score >= 1 {
				break
			}
		}
	}
	if best != head {
		oldest.affinityBypasses++
	}
	return best
}

func removeWaiter(list []*queueWaiter, w *queueWaiter) []*queueWaiter {
	for i, it := range list {
		if it == w {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = nil
			return list[:len(list)-1]
		}
	}
	return list
}

// dominantCapacityReason 从一次失败的决策里取出**主要容量原因**。
//
// 挑第一个属于"忙"族（`blockedByCapacity`）的剔除项：它才是"为什么现在派不出去"
// 的答案。一个候选都没有被剔除（例如全部候选都在原子预留阶段失败）时，
// `Rejected` 里同样是预留失败项，同样属于忙族，因此这条规则覆盖两种形态。
//
// 找不到任何忙族原因时返回空串，调用方（M11）会把 503 的原因写成
// "无明确候选原因"——**不编造原因**比编造一个更安全。
func dominantCapacityReason(dec *Decision) (FilterReason, string) {
	if dec == nil {
		return "", ""
	}
	for _, r := range dec.Rejected {
		if isBusyReason(r.Reason) {
			return r.Reason, r.Detail
		}
	}
	if len(dec.Rejected) > 0 {
		return dec.Rejected[0].Reason, dec.Rejected[0].Detail
	}
	return "", ""
}

// isBusyReason 判断单个原因是否属于"忙"族。
//
// 它必须与 `blockedByCapacity` 共用同一份取值集合：两处各写一份，
// 一次新增取值就会让"某个原因算忙还是算坏"在两处给出不同答案——
// 症状正是本仓库反复强调的那条红线（把过载报成故障，或反过来）。
// 因此这里直接复用 `blockedByCapacity` 的判定，而不是复制一份 switch。
func isBusyReason(reason FilterReason) bool {
	return blockedByCapacity([]Rejected{{Reason: reason}})
}
