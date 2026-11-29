// --- 模块边界声明 ---
// 模块: M10 限流 (internal/ratelimit/)
// 职责: 租户级与全局的 QPS / 并发限额，固定窗口 + 背压 + 优先级老化。
// 允许修改: 本文件、internal/ratelimit/ 下的文件、config/*.yaml 中的 ratelimit 段。
// 禁止修改: 其他模块不得绕过本包自行限流；超额判定（429）的权威在本包。
// 接口文档: docs/interfaces/ratelimit.md
// 改接口时必须同步: docs/interfaces/ratelimit.md「对外接口」与「变更记录」
// ---

// Package ratelimit 实现租户级限流与并发控制。
//
// 对应 FR-02（租户级 QPS/并发限额、返回明确的 401/429）与 FR-12（背压、
// 优先级老化）。也对应 NFR-02：单个后端故障不应使网关整体不可用——
// 限流是防止"一个租户的突发流量拖垮所有租户"的第一道闸门。
//
// 设计取舍：采用**固定窗口计数**而不是令牌桶。
//
//	令牌桶更平滑，但需要一个后台协程定期补充令牌，或按需计算时间差。
//	固定窗口只需一个整数计数与一个窗口起点，实现与推理都更简单，
//	且"每秒重置"的语义对调用方更可预期（限流阈值就是每秒允许的请求数）。
//
//	代价是边界突发：窗口末尾与下个窗口开头可能连续通过接近 2 倍阈值的请求。
//	对本场景这是可接受的——限流的目的是防止雪崩，不是精确计费。
//	若将来需要更严格的平滑，替换 Limiter 的实现即可，调用方不受影响。
package ratelimit

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
)

// Config 是限流配置。
type Config struct {
	// Enabled 总开关。
	Enabled bool
	// DefaultQPS 是租户的默认每秒请求上限。0 表示不限制。
	DefaultQPS int
	// DefaultBurst 是允许的瞬时并发上限。0 表示不限制。
	//
	// 与 QPS 的区别：QPS 限制"每秒能发起多少请求"，
	// 并发限制"同时在途多少请求"。前者防刷，后者防资源耗尽。
	// 大模型请求耗时可能数十秒，因此并发限制往往比 QPS 更关键。
	DefaultBurst int
	// GlobalQPS 是全局每秒请求上限。0 表示不限制。
	GlobalQPS int
	// GlobalBurst 是全局并发上限。0 表示不限制。
	GlobalBurst int
	// TenantOverrides 是租户级覆盖配置。
	TenantOverrides map[string]TenantLimit
	// IdleTTL 决定一个租户的计数多久未被使用后被回收。
	//
	// 必须回收：租户 ID 来自请求头，若不做回收，攻击者可以用随机
	// 租户 ID 制造无限多的计数条目，把网关内存吃满——限流器本身
	// 反而成了攻击面。
	IdleTTL time.Duration
}

// TenantLimit 是单个租户的限额。
type TenantLimit struct {
	QPS   int
	Burst int
}

// DefaultConfig 返回默认限流配置（默认关闭）。
//
// 默认关闭的理由：限流阈值必须由业务方根据真实容量确定。
// 给一个"看起来合理"的默认值（例如 100 QPS）在生产上可能过于宽松
// 或过于严格，两种都会造成问题。宁可默认不限制，让使用者显式配置。
func DefaultConfig() Config {
	return Config{
		Enabled: false,
		IdleTTL: 10 * time.Minute,
	}
}

// Result 是一次限流判定结果。
type Result struct {
	// Allowed 表示是否放行。
	Allowed bool
	// Dimension 说明被哪个维度拒绝：qps / concurrency / global_qps / global_concurrency。
	Dimension string
	// Tenant 是租户标识。
	Tenant string
	// Limit 是触发拒绝的限额值。
	Limit int
	// RetryAfter 建议的重试等待时间。
	RetryAfter time.Duration
}

// window 是一个租户的固定窗口计数。
type window struct {
	// start 是当前窗口的起点。
	start time.Time
	// count 是本窗口已通过的请求数。
	count int
	// inflight 由租户分片锁保护。
	inflight int
	lastSeen int64 // UnixNano，受租户分片锁保护。
}

const tenantShardCount = 64

type tenantShard struct {
	mu                sync.Mutex
	windows           map[string]*window
	allowed, rejected int64
	_                 [64]byte
}

func (s *tenantShard) reject(result Result) Result {
	s.rejected++
	return result
}

// Limiter 是租户级限流器。
type Limiter struct {
	cfg    Config
	shards [tenantShardCount]tenantShard

	globalWindow   atomic.Pointer[globalQPSWindow]
	globalInflight atomic.Int64
}

// The expiry is immutable once published. A new window allocates once per
// second, while admissions in the same window only contend on the counter.
type globalQPSWindow struct {
	end   time.Time
	count atomic.Int64
}

// New 创建限流器。
func New(cfg Config) *Limiter {
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = 10 * time.Minute
	}
	return &Limiter{cfg: cfg}
}

func (l *Limiter) shardFor(tenant string) *tenantShard {
	return &l.shards[xxhash.Sum64String(tenant)&(tenantShardCount-1)]
}

// Enabled 返回限流是否启用。
func (l *Limiter) Enabled() bool {
	return l != nil && l.cfg.Enabled
}

// Stats 是限流统计。
type Stats struct {
	Enabled  bool  `json:"enabled"`
	Allowed  int64 `json:"allowed"`
	Rejected int64 `json:"rejected"`
	// ActiveTenants 是当前有计数记录的租户数。
	ActiveTenants int `json:"active_tenants"`
	// GlobalInflight 是全局在途请求数。
	GlobalInflight int64 `json:"global_inflight"`
}

// Stats 返回统计。
func (l *Limiter) Stats() Stats {
	if l == nil {
		return Stats{}
	}
	stats := Stats{Enabled: l.cfg.Enabled}
	for i := range l.shards {
		shard := &l.shards[i]
		shard.mu.Lock()
		stats.ActiveTenants += len(shard.windows)
		stats.Allowed += shard.allowed
		stats.Rejected += shard.rejected
		shard.mu.Unlock()
	}
	stats.GlobalInflight = l.globalInflight.Load()
	return stats
}

// limitsFor 返回租户的限额。
func (l *Limiter) limitsFor(tenant string) TenantLimit {
	if ov, ok := l.cfg.TenantOverrides[tenant]; ok {
		return TenantLimit{
			QPS:   firstNonZero(ov.QPS, l.cfg.DefaultQPS),
			Burst: firstNonZero(ov.Burst, l.cfg.DefaultBurst),
		}
	}
	return TenantLimit{QPS: l.cfg.DefaultQPS, Burst: l.cfg.DefaultBurst}
}

// Acquire 尝试占用一个请求名额。
//
// 调用方必须在请求结束后调用 Release，否则并发计数只增不减，
// 该租户会在很短的时间内被永久限流——这是限流器最危险的失效模式。
func (l *Limiter) Acquire(tenant string) Result {
	if l == nil || !l.cfg.Enabled {
		return Result{Allowed: true}
	}

	shard := l.shardFor(tenant)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	globalBurst := int64(l.cfg.GlobalBurst)
	globalBusy := Result{Dimension: "global_concurrency", Limit: l.cfg.GlobalBurst, RetryAfter: time.Second}
	if globalBurst > 0 && l.globalInflight.Load() >= globalBurst {
		return shard.reject(globalBusy)
	}
	now := time.Now()
	globalQPS := int64(l.cfg.GlobalQPS)
	var globalWindow *globalQPSWindow
	if globalQPS > 0 {
		globalWindow = l.currentGlobalWindow(now)
		if globalWindow.count.Load() >= globalQPS {
			if globalBurst > 0 && l.globalInflight.Load() >= globalBurst {
				return shard.reject(globalBusy)
			}
			return shard.reject(globalWindow.throttled(l.cfg.GlobalQPS))
		}
	}

	lim := l.limitsFor(tenant)
	w := shard.windows[tenant]
	if w == nil {
		w = &window{start: now}
		if shard.windows == nil {
			shard.windows = make(map[string]*window)
		}
		shard.windows[tenant] = w
	}
	w.lastSeen = now.UnixNano()
	if lim.QPS > 0 {
		if now.Sub(w.start) >= time.Second {
			w.start, w.count = now, 0
		}
		if w.count >= lim.QPS {
			return shard.reject(Result{Dimension: "qps", Tenant: tenant, Limit: lim.QPS,
				RetryAfter: w.start.Add(time.Second).Sub(now)})
		}
	}
	if lim.Burst > 0 && w.inflight >= lim.Burst {
		return shard.reject(Result{Dimension: "concurrency", Tenant: tenant, Limit: lim.Burst, RetryAfter: time.Second})
	}
	if globalBurst > 0 && !l.reserveGlobalSlot(globalBurst) {
		return shard.reject(globalBusy)
	}

	// A rejection never spends quota in another dimension.
	if globalWindow != nil && !globalWindow.reserve(globalQPS) {
		if globalBurst > 0 {
			l.globalInflight.Add(-1)
		}
		return shard.reject(globalWindow.throttled(l.cfg.GlobalQPS))
	}
	if lim.QPS > 0 {
		w.count++
	}
	if globalBurst <= 0 {
		l.globalInflight.Add(1)
	}
	w.inflight++
	shard.allowed++
	return Result{Allowed: true, Tenant: tenant}
}

func (l *Limiter) currentGlobalWindow(now time.Time) *globalQPSWindow {
	current := l.globalWindow.Load()
	if current != nil && now.Before(current.end) {
		return current
	}
	next := &globalQPSWindow{end: now.Add(time.Second)}
	for !l.globalWindow.CompareAndSwap(current, next) {
		current = l.globalWindow.Load()
		if now.Before(current.end) {
			return current
		}
	}
	return next
}

func (w *globalQPSWindow) throttled(limit int) Result {
	return Result{Dimension: "global_qps", Limit: limit, RetryAfter: max(time.Until(w.end), time.Millisecond)}
}

func (w *globalQPSWindow) reserve(limit int64) bool {
	for n := w.count.Load(); n < limit; n = w.count.Load() {
		if w.count.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

func (l *Limiter) reserveGlobalSlot(limit int64) bool {
	for n := l.globalInflight.Load(); n < limit; n = l.globalInflight.Load() {
		if l.globalInflight.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

// Release 释放一个请求名额。
func (l *Limiter) Release(tenant string) {
	if l == nil || !l.cfg.Enabled {
		return
	}
	shard := l.shardFor(tenant)
	shard.mu.Lock()
	if w := shard.windows[tenant]; w != nil {
		if w.inflight > 0 {
			w.inflight--
			l.globalInflight.Add(-1)
		}
		w.lastSeen = time.Now().UnixNano()
	}
	shard.mu.Unlock()
}

// PurgeIdle 回收空闲租户。分片锁保证仍在途或刚被访问的条目不会被移除。
func (l *Limiter) PurgeIdle() int {
	if l == nil {
		return 0
	}
	cutoff := time.Now().Add(-l.cfg.IdleTTL).UnixNano()
	removed := 0
	for i := range l.shards {
		shard := &l.shards[i]
		shard.mu.Lock()
		for tenant, w := range shard.windows {
			if w.inflight == 0 && w.lastSeen < cutoff {
				delete(shard.windows, tenant)
				removed++
			}
		}
		shard.mu.Unlock()
	}
	return removed
}

// RunJanitor 定期回收空闲租户，直到 stop 被关闭。
func (l *Limiter) RunJanitor(stop <-chan struct{}, interval time.Duration) {
	if l == nil {
		return
	}
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			l.PurgeIdle()
		}
	}
}

// firstNonZero 返回第一个非零值，都为零时返回 0。
func firstNonZero(a, b int) int {
	if a != 0 {
		return a
	}
	return b
}
