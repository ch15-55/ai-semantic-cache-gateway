package cache

import (
	"context"
	"sync"
	"time"
)

// singleflight 把并发到达的相同请求合并为一次后端调用。
//
// 对应验收项 FR-09：100 并发相同请求，后端调用次数 ≤ 1。
//
// 为什么必须自己做而不是用 golang.org/x/sync/singleflight：
//
//	官方实现让所有等待者共享 leader 的结果，**包括错误**。在网关场景里
//	这恰好是错的——leader 的客户端可能中途断开，导致 leader 被取消，
//	而其他等待者的客户端其实还连着。若把取消错误广播出去，这些本来
//	正常的请求会一起失败，形成"一个用户点取消，拖垮一批请求"的现象。
//
// 上下文语义（这是本实现最容易被误用的地方，因此显式区分）：
//
//	callerCtx —— 只控制"本次调用愿意等多久"。
//	             它到期时调用方立即返回，但**不会**影响 leader 的推理。
//	             用它来中止 leader 会导致"发起方超时 -> 整批合并请求一起失败"。
//
//	leader 的推理使用一个独立的、由合并器自己管理的 context，
//	其生命周期只由合并器决定（当前策略：跑完为止）。
//
// 把两者分开的直接原因：合并的价值在于"结果能被复用"。若允许任意一个
// 调用方中止 leader，那么并发量越高、客户端超时越激进，合并反而越容易
// 整体失败——收益变成了负的。
type singleflight struct {
	mu       sync.Mutex
	calls    map[string]*call
	keyLocks map[string]*keyLock
}

type keyLock struct {
	mu   sync.Mutex
	refs int
}

// call 是一次进行中的调用。
type call struct {
	done chan struct{}
	// live is non-nil only for an explicitly enabled live-fanout flight.
	live   *liveFanout
	replay *completeReplayFlight

	// 以下字段在 done 关闭前由 leader 写入，关闭后只读。
	result          *Entry
	err             error
	upstreamFailure *UpstreamFailure
	queued          bool
	writeGeneration uint64

	// waiters 是当前等待者数量（不含 leader）。
	waiters int

	// startedAt 用于统计合并调用的持续时间。
	startedAt time.Time
}

// Participant changes are serialized by the owning singleflight mutex.
type completeReplayFlight struct {
	ctx        context.Context
	cancel     context.CancelFunc
	stopLeader func() bool
	leaderGone bool
}

func (g *singleflight) installReplayLocked(c *call, caller context.Context, liveOpts *FanoutOptions) {
	if liveOpts != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(caller))
	replay := &completeReplayFlight{ctx: ctx, cancel: cancel}
	c.replay = replay
	replay.stopLeader = context.AfterFunc(caller, func() { g.detachReplayLeader(c) })
}

func (g *singleflight) detachReplayLeader(c *call) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c.replay.leaderGone = true
	c.cancelReplayIfUnused()
}

func (c *call) cancelReplayIfUnused() {
	if c.replay != nil && c.replay.leaderGone && c.waiters == 0 {
		c.replay.cancel()
	}
}

func (c *call) finishReplay() {
	if c.replay != nil {
		c.replay.stopLeader()
		c.replay.cancel()
	}
}

// newSingleflight 创建合并器。
func newSingleflight() *singleflight {
	return &singleflight{calls: make(map[string]*call), keyLocks: make(map[string]*keyLock)}
}

func (g *singleflight) lockKey(key string) func() {
	g.mu.Lock()
	kl := g.keyLocks[key]
	if kl == nil {
		kl = &keyLock{}
		g.keyLocks[key] = kl
	}
	kl.refs++
	g.mu.Unlock()
	kl.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			kl.mu.Unlock()
			g.mu.Lock()
			kl.refs--
			if kl.refs == 0 && g.keyLocks[key] == kl {
				delete(g.keyLocks, key)
			}
			g.mu.Unlock()
		})
	}
}

// do 执行合并调用。
//
// callerCtx 只影响本次调用愿意等待多久，不影响 leader 的推理。
// 返回 shared 表示结果来自其他请求的合并（即本调用不是 leader）。
func (g *singleflight) do(
	callerCtx context.Context,
	key string,
	fn func(ctx context.Context) (*Entry, error),
) (entry *Entry, err error, shared bool) {
	g.mu.Lock()
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		tracef("do: 加入等待 key=%s", key)
		e, werr := g.waitForCall(callerCtx, key, c)
		return e, werr, true
	}

	// 成为 leader。
	c := &call{
		done:      make(chan struct{}),
		startedAt: time.Now(),
	}
	g.calls[key] = c
	g.mu.Unlock()
	tracef("do: 成为 leader key=%s", key)

	// leader 在独立 goroutine 中执行。
	//
	// 这里刻意使用 context.Background() 而不是任何调用方的 context：
	// 推理一旦开始就应当跑完，其结果才能被写入缓存并被后续请求复用。
	// 若绑定调用方 context，发起方一超时整批合并请求就全部失败。
	//
	// 代价：客户端提前断开时，这次推理仍会跑完，浪费一次算力。
	// 这是刻意的取舍——用一次可能的浪费，换取"结果可复用"这一合并的
	// 根本价值。真实环境若需要严格止损，应当由上游的推理超时来控制，
	// 而不是由某个恰好排在队首的客户端来决定。
	go func() {
		tracef("child: 开始执行 fn")
		res, ferr := fn(context.Background())
		tracef("child: fn 已返回 err=%v", ferr)

		g.mu.Lock()
		c.result, c.err = res, ferr
		delete(g.calls, key)
		g.mu.Unlock()

		close(c.done)
		tracef("child: 已 close(c.done)")
	}()

	select {
	case <-c.done:
		tracef("do(leader): done 已关闭")
		return c.result, c.err, false
	case <-callerCtx.Done():
		// 调用方不再等待。leader 继续跑，结果仍会进入缓存。
		tracef("do(leader): callerCtx 结束 (%v)", callerCtx.Err())
		return nil, callerCtx.Err(), false
	}
}

// waitForCall 等待一次已有调用的结果。
func (g *singleflight) waitForCall(callerCtx context.Context, key string, c *call) (*Entry, error) {
	select {
	case <-c.done:
		return c.result, c.err

	case <-callerCtx.Done():
		g.mu.Lock()
		c.waiters--
		g.mu.Unlock()
		return nil, callerCtx.Err()
	}
}

// inFlight 返回当前进行中的合并调用数量，供调试与指标使用。
func (g *singleflight) inFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.calls)
}

func (g *singleflight) cancelActive() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, c := range g.calls {
		c.finishReplay()
		if c.live != nil {
			c.live.finish(context.Canceled)
			c.live.cancel()
		}
	}
}

// waiterCount 返回某个 key 当前的等待者数量，仅用于测试。
func (g *singleflight) waiterCount(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.calls[key]; ok {
		return c.waiters
	}
	return 0
}

// traceHook 是诊断用的可注入回调。生产环境始终为 nil，调用开销仅为一次判空。
// 保留它是为了让这类"并发时序难以复现"的问题可以被一次性定位。
var traceHook func(format string, args ...any)

func tracef(format string, args ...any) {
	if traceHook != nil {
		traceHook(format, args...)
	}
}
