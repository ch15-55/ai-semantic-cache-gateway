// 模块边界声明
// 职责 请求合并、跟随者回放与跨实例等待。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
)

// JoinStatus 表示一次合并加入的结果。
type JoinStatus int

// 合并加入的结果类型。
const (
	// JoinLeader 表示本请求成为 leader，需要自己执行后端调用，
	// 并在完成后调用 JoinHandle 的 Complete/Fail 通知等待者。
	JoinLeader JoinStatus = iota
	// JoinWaiter 表示本请求加入了已有调用，result 中已带结果。
	JoinWaiter
	// JoinNotApplicable 表示该请求不参与合并（不可缓存或缓存已命中），
	// 调用方应按普通的未命中路径自行处理。
	JoinNotApplicable
	// JoinStoredHit is returned when a prior lookup missed but the exact entry
	// became visible before a new flight could be installed.
	JoinStoredHit
	// JoinUpstreamFailure delivers the final HTTP 500 to this flight's waiters.
	JoinUpstreamFailure
)

type UpstreamFailure struct {
	ContentType  string
	CacheControl string
	Body         []byte
	Origin       AnswerOrigin
}

// JoinResult 是一次合并加入的结果。
type JoinResult struct {
	Status JoinStatus
	Layer  string
	// DeliveryMode is complete_replay unless JoinLive requested live fanout
	// but this request could not subscribe because the flight/resource was not live.
	DeliveryMode string
	// Entry 仅在 JoinWaiter 时有值。
	Entry *Entry
	// Handle 仅在 JoinLeader 时非 nil。
	Handle *JoinHandle
	// Err 在合并过程中出错时非 nil。
	Err error
	// Subscription is set only by JoinLive for a live leader or waiter.
	Subscription *LiveSubscription
	Failure      *UpstreamFailure
}

// JoinHandle 是 leader 用于通知等待者的句柄。
type JoinHandle struct {
	orchestrator *Orchestrator
	flight       *singleflight
	key          Key
	storeKey     string
	call         *call

	// finished 用原子操作读写，保证 Complete 与 Fail 只有一个能生效。
	//
	// 为什么必须是原子的：原实现是普通 bool 的"检查后置位"，两个调用方
	// （例如流式回放协程里的 Complete，与请求路径上的兜底 Fail）可能
	// 同时通过检查，然后**都去 close 同一个 channel**——Go 会直接 panic
	// （close of closed channel），整个网关进程退出。
	// 这不是理论问题：一旦给请求路径加上兜底 Fail，正常的 Complete
	// 与兜底 Fail 就会天然地并发出现。
	finished atomic.Bool

	// lockKey / lockToken 用于跨副本模式：leader 结束时必须释放分布式锁。
	//
	// 不释放的后果很具体：该 key 在租约到期前（默认 60 秒）无人能再成为
	// leader，如果 leader 是在 Complete 之后忘记释放，那么**同一个键在
	// 整整一个租约期内都无法被重新计算**——缓存淘汰后重新计算会被卡住。
	lockKey     string
	lockToken   string
	distributed *distributedFlightLease
}

// claimFinish 原子地声明"本次调用负责收尾"。
//
// 返回 true 表示调用方赢得了收尾权，必须完成 notification；false 表示
// 已经有人收尾过了，本次调用应当直接返回。
func (h *JoinHandle) claimFinish() bool {
	return h.finished.CompareAndSwap(false, true)
}

// Context is owned by the flight. It ends when the last participant leaves,
// the result is published, or shutdown cancels outstanding flights.
func (h *JoinHandle) Context() context.Context {
	if h != nil && h.call != nil {
		if h.call.live != nil {
			return h.call.live.ctx
		}
		if h.call.replay != nil {
			return h.call.replay.ctx
		}
	}
	return context.Background()
}

// DetachLeader releases the complete-replay leader's HTTP delivery. Existing
// waiters can still receive the shared result.
func (h *JoinHandle) DetachLeader() {
	if h != nil && h.call != nil && h.call.replay != nil {
		h.flight.detachReplayLeader(h.call)
	}
}

// PublishSSE publishes one complete SSE event frame to live subscribers.
func (h *JoinHandle) PublishSSE(frame []byte) bool {
	if h == nil || h.orchestrator == nil {
		return false
	}
	h.flight.mu.Lock()
	c := h.flight.calls[h.storeKey]
	var live *liveFanout
	if c != nil {
		live = c.live
	}
	h.flight.mu.Unlock()
	return live != nil && live.publish(frame)
}

// SetLiveAnswerOrigin supplies provenance before the first event is published.
func (h *JoinHandle) SetLiveAnswerOrigin(origin AnswerOrigin) {
	if h != nil && h.call != nil && h.call.live != nil {
		live := h.call.live
		live.mu.Lock()
		live.origin = origin
		live.mu.Unlock()
	}
}

func (o *Orchestrator) flightFor(key string) *singleflight {
	if len(o.flightShards) == 0 {
		return o.flight
	}
	return o.flightShards[xxhash.Sum64String(key)&uint64(len(o.flightShards)-1)]
}

// Join 尝试把一个缓存未命中的请求并入已有调用。
//
// 这是防击穿（FR-09）在真实请求路径上的接入点。它与 GetOrCompute 的区别：
// GetOrCompute 要求 compute 是一个纯函数并自己完成写缓存；而真实请求路径上，
// "计算"意味着走完整个调度 + 转发 + 流式回放流程，无法塞进一个闭包。
// 因此这里把合并拆成两步：Join 决定角色，leader 事后通过句柄提交结果。
//
// 调用方（leader）必须保证 Complete 或 Fail 恰好被调用一次，
// 否则等待者会一直阻塞。Stop 兜底可以在业务路径遗漏时释放等待者。
// With the answer guard enabled, pass exactly the original LookupResult.Input;
// missing or mismatched input returns JoinNotApplicable without replaying.
func (o *Orchestrator) Join(
	ctx context.Context,
	key Key,
	cacheable bool,
	input ...KeyInput,
) (JoinResult, error) {
	return o.join(ctx, key, cacheable, nil, input...)
}

// JoinLive joins a bounded same-process SSE fanout. If the existing flight is
// not live or has reached its limits it falls back to complete-result waiting.
func (o *Orchestrator) JoinLive(ctx context.Context, key Key, cacheable bool, opts FanoutOptions, input ...KeyInput) (JoinResult, error) {
	if o == nil {
		return JoinResult{Status: JoinNotApplicable}, nil
	}
	o.fanoutBudgetOnce.Do(func() { o.fanoutBudget = newFanoutBudget(opts.MaxTotalQueueBytes) })
	opts.budget = o.fanoutBudget
	return o.join(ctx, key, cacheable, &opts, input...)
}

func (o *Orchestrator) join(
	ctx context.Context,
	key Key,
	cacheable bool,
	liveOpts *FanoutOptions,
	input ...KeyInput,
) (JoinResult, error) {
	if o == nil || !o.policy.Enabled || !cacheable {
		return JoinResult{Status: JoinNotApplicable}, nil
	}
	replay, ok := o.joinReplayInput(key, input)
	if !ok || !o.isCurrentVersion(key) {
		return JoinResult{Status: JoinNotApplicable}, nil
	}

	storeKey := key.String()
	flight := o.flightFor(storeKey)

	flight.mu.Lock()
	c := flight.calls[storeKey]
	flight.mu.Unlock()
	if c != nil {
		return o.followCall(ctx, key, replay, c, liveOpts), nil
	}

	// Serialize only the same key while rechecking storage and installing a
	// leader. This closes Lookup→Join without holding the shard mutex
	// across Redis or cache I/O.
	unlockKey := flight.lockKey(storeKey)
	defer unlockKey()
	flight.mu.Lock()
	c = flight.calls[storeKey]
	flight.mu.Unlock()
	if c != nil {
		unlockKey()
		return o.followCall(ctx, key, replay, c, liveOpts), nil
	}
	if o.distributed != nil {
		return o.joinDistributed(ctx, key, replay, liveOpts, flight, storeKey, unlockKey), nil
	}
	if entry, layer, ok := o.lookupExactQuiet(key, replay); ok {
		return o.storedJoinResult(key, entry, layer), nil
	}
	// **必须先解锁再去做跨副本操作。**
	//
	// 这里踩过一个严重的坑：跨副等待最长 30 秒，而它一度是在持有
	// flight.mu 的情况下执行的——于是任何一个键的等待都会把整个
	// flight 表锁住，所有其它请求的 Join 全部阻塞。测试里表现为
	// 整个测试挂死，生产上则是网关整体停摆。
	// 锁的粒度必须只覆盖"读写 flight 表"这一小段。
	// 本地没有进行中的调用。先尝试获取**跨副本**的领导权。
	//
	// 为什么需要这一步：进程内合并只能管住本副本。N 个副本同时收到同一个
	// 热点请求时，各自都会推理一次，合并收益随副本数线性衰减。
	// 把领导权放到共享存储上，"同一份答案只算一次"才能跨副本成立。
	//
	// 拿不到领导权时**不是失败，而是等待**：另一个副本正在算，等它把结果
	// 写进 L2 即可，这比自己再算一遍便宜得多。
	if o.lock != nil && o.crossReplica {
		token := newLockToken()
		lockCtx, cancelLock := context.WithTimeout(context.Background(), 800*time.Millisecond)
		acquired, lerr := o.lock.Acquire(lockCtx, storeKey, token)
		cancelLock()
		if lerr != nil {
			// 失败开放：锁服务有问题时退化成本地合并，绝不让加锁本身成为故障点。
			o.lockErrors.Add(1)
		}
		if !acquired {
			// 别的副本在算 —— 等它把结果写进 L2。
			e, ok, timedOut := o.waitForRemote(ctx, key, replay)
			if ok {
				o.hits.Add(1)
				o.layerHits[2].Add(1)
				o.singleflightOK.Add(1)
				o.crossReplicaMerged.Add(1)
				return JoinResult{Status: JoinWaiter, Entry: e}, nil
			}
			// 等待超时：可能对方失败或崩了（租约会自动过期）。
			// 此时按"无锁"继续，自己算一遍——宁可重复一次算力，
			// 也不能让请求因为别人出事而失败。
			if timedOut {
				o.crossReplicaTimeouts.Add(1)
			}
		}

		// 成为 leader。释放锁的责任交给 JoinHandle。
		if entry, layer, ok := o.lookupExactQuiet(key, replay); ok {
			_ = o.lock.Release(context.Background(), storeKey, token)
			return o.storedJoinResult(key, entry, layer), nil
		}
		if !o.isCurrentVersion(key) {
			_ = o.lock.Release(context.Background(), storeKey, token)
			return JoinResult{Status: JoinNotApplicable}, nil
		}
		flight.mu.Lock()
		if _, exists := flight.calls[storeKey]; exists {
			// 极小概率的本地竞态：等待期间本副本已有同 key 的 leader。
			flight.mu.Unlock()
			_ = o.lock.Release(context.Background(), storeKey, token)
			return JoinResult{Status: JoinNotApplicable}, nil
		}
		c := &call{done: make(chan struct{}), startedAt: time.Now()}
		var sub *LiveSubscription
		c.live, sub = o.newLiveFanout(liveOpts)
		flight.installReplayLocked(c, ctx, liveOpts)
		flight.calls[storeKey] = c
		flight.mu.Unlock()

		return JoinResult{
			Status:       JoinLeader,
			DeliveryMode: deliveryMode(liveOpts, sub),
			Handle: &JoinHandle{
				orchestrator: o,
				flight:       flight,
				key:          key,
				storeKey:     storeKey,
				call:         c,
				lockKey:      storeKey,
				lockToken:    token,
			},
			Subscription: sub,
		}, nil
	}

	// 成为 leader（单机模式，或跨副本协作未启用）。
	// leader 的推理使用独立的 context：结果要能被复用，就不该由调用方的
	// 超时来决定它是否继续。详见 singleflight 的说明。
	//
	// 注意这里要**重新加锁**：进入本函数时拿的锁已经在上面为了做跨副本
	// 判断而释放了。曾经漏掉这一步，直接 Unlock 一个未持有的互斥量，
	// 触发 "sync: unlock of unlocked mutex" 致命错误——这类错误会直接
	// 终止进程，而不是返回一个可以处理的 error。
	if !o.isCurrentVersion(key) {
		return JoinResult{Status: JoinNotApplicable}, nil
	}
	flight.mu.Lock()
	c = &call{done: make(chan struct{}), startedAt: time.Now()}
	var sub *LiveSubscription
	c.live, sub = o.newLiveFanout(liveOpts)
	flight.installReplayLocked(c, ctx, liveOpts)
	flight.calls[storeKey] = c
	flight.mu.Unlock()

	return JoinResult{
		Status:       JoinLeader,
		DeliveryMode: deliveryMode(liveOpts, sub),
		Handle: &JoinHandle{
			orchestrator: o,
			flight:       flight,
			key:          key,
			storeKey:     storeKey,
			call:         c,
		},
		Subscription: sub,
	}, nil
}

func (o *Orchestrator) newLiveFanout(opts *FanoutOptions) (*liveFanout, *LiveSubscription) {
	if opts == nil {
		return nil, nil
	}
	for {
		active := o.activeFanouts.Load()
		if opts.MaxActiveFlights > 0 && active >= int64(opts.MaxActiveFlights) {
			return nil, nil
		}
		if o.activeFanouts.CompareAndSwap(active, active+1) {
			break
		}
	}
	f := newLiveFanout(*opts)
	sub, err := f.subscribe()
	if err != nil {
		f.cancel()
		o.activeFanouts.Add(-1)
		return nil, nil
	}
	return f, sub
}

func (o *Orchestrator) removeFlightLocked(flight *singleflight, key string, c *call) {
	delete(flight.calls, key)
	if c != nil && c.live != nil {
		o.activeFanouts.Add(-1)
	}
}

func deliveryMode(opts *FanoutOptions, sub *LiveSubscription) string {
	if opts != nil {
		if sub == nil {
			return "fanout_bypassed"
		}
		return "live_fanout"
	}
	return "complete_replay"
}

// Complete-result reads share answer and current-version policy. An invalid
// L1 candidate must not hide a compatible L2 backfill.
func (o *Orchestrator) lookupExactQuiet(key Key, in *SemanticInput) (*Entry, string, bool) {
	for i, layer := range []Store{o.l1, o.l2} {
		if e, ok := getExactLayer(layer, key); ok && o.completeReplayAllowed(key, in, e) {
			if i == 0 {
				return e, "L1", true
			}
			return e, "L2", true
		}
	}
	return nil, "", false
}

func (o *Orchestrator) followCall(ctx context.Context, key Key, in *SemanticInput, c *call, liveOpts *FanoutOptions) JoinResult {
	if !o.isCurrentVersion(key) {
		return JoinResult{Status: JoinNotApplicable}
	}
	flight := o.flightFor(key.String())
	flight.mu.Lock()
	if (c.queued && c.writeGeneration != o.exactWrites.generation.Load()) ||
		(c.live == nil && c.replay != nil && c.replay.ctx.Err() != nil && c.result == nil && c.err == nil) {
		flight.mu.Unlock()
		return JoinResult{Status: JoinNotApplicable}
	}
	mode := deliveryMode(liveOpts, nil)
	if liveOpts != nil && c.live != nil {
		if sub, err := c.live.subscribe(); err == nil {
			c.waiters++
			flight.mu.Unlock()
			o.hits.Add(1)
			o.layerHits[2].Add(1)
			o.singleflightOK.Add(1)
			return JoinResult{Status: JoinWaiter, Subscription: sub, DeliveryMode: "live_fanout"}
		}
	}
	c.waiters++
	flight.mu.Unlock()
	defer func() {
		flight.mu.Lock()
		c.waiters--
		c.cancelReplayIfUnused()
		flight.mu.Unlock()
	}()
	return o.followComplete(ctx, key, in, c, mode)
}

func (o *Orchestrator) followComplete(ctx context.Context, key Key, in *SemanticInput, c *call, mode string) JoinResult {
	select {
	case <-c.done:
		if c.upstreamFailure != nil && ctx.Err() == nil && o.isCurrentVersion(key) {
			return JoinResult{Status: JoinUpstreamFailure, Failure: c.upstreamFailure, DeliveryMode: mode}
		}
		if c.err != nil {
			return JoinResult{Status: JoinNotApplicable, Err: c.err, DeliveryMode: mode}
		}
		if ctx.Err() == nil && (!c.queued || c.writeGeneration == o.exactWrites.generation.Load()) &&
			o.completeReplayAllowed(key, in, c.result) {
			o.hits.Add(1)
			o.layerHits[2].Add(1)
			o.singleflightOK.Add(1)
			return JoinResult{Status: JoinWaiter, Entry: c.result, DeliveryMode: mode}
		}
		return JoinResult{Status: JoinNotApplicable, DeliveryMode: mode}
	case <-ctx.Done():
		return JoinResult{Status: JoinNotApplicable, Err: ctx.Err(), DeliveryMode: mode}
	}
}

// waitForRemote 轮询 L2，等待另一个副本把结果写进来。
//
// 轮询而不是订阅（Pub/Sub）的理由：
//
//	Pub/Sub 需要额外的连接与订阅管理，且在"结果其实已经写好、只是通知丢了"
//	的情况下会白白多等一个超时。而 L2 本身就是结果的权威位置——
//	直接轮询它，语义最简单、不会漏、也不会重复。
//	代价是几次 Redis GET，相对于一次几百毫秒的推理可以忽略。
//
// 用 getQuiet 读取：轮询未命中不是"缓存没命中"这个业务事实，
// 把它计入 miss 会系统性拉低命中率指标。
func (o *Orchestrator) waitForRemote(ctx context.Context, key Key, in *SemanticInput) (*Entry, bool, bool) {
	deadline := time.Now().Add(remoteWaitTimeout)
	// 首次立即查一次：另一个副本可能已经写完了，不必白等一个间隔。
	ticker := time.NewTicker(remotePollInterval)
	defer ticker.Stop()

	lookup := func() (*Entry, bool) {
		if q, ok := o.l2.(rawGetter); ok {
			return q.getQuiet(key.String())
		}
		return o.l2.Get(key.String())
	}

	for {
		if ctx.Err() != nil || !o.isCurrentVersion(key) {
			return nil, false, false
		}
		if e, ok := lookup(); ok {
			if ctx.Err() == nil && o.completeReplayAllowed(key, in, e) {
				return e, true, false
			}
			return nil, false, false
		}
		select {
		case <-ticker.C:
			if time.Now().After(deadline) {
				return nil, false, true
			}
		case <-ctx.Done():
			return nil, false, false
		}
	}
}
