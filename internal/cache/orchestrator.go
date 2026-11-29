// 模块边界声明
// 职责 多级缓存装配、生命周期与维护。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Orchestrator 编排多级缓存的查询、合并与回写。
//
// 请求路径中的位置：
//
//	接入/鉴权 → [缓存查询] → 未命中 → 调度选点 → 推理 → [缓存回写] → 返回
//
// 一个刻意的顺序决定：**先查缓存，后选点**。
// 缓存命中时完全不需要调度器介入，也就不会消耗任何后端信号；
// 反之若先选点，缓存命中就白白做了一次无用的调度计算，还会因为
// 在途计数的增减污染调度器看到的负载信号。
type Orchestrator struct {
	toolResults             *toolResultCache
	store                   *MultiStore
	policy                  Policy
	readOnly                bool
	strictCompletion        bool
	reasoningCompletion     bool
	allowLengthFinishReason bool
	exactWrites             *exactWriteback
	flight                  *singleflight
	flightShards            []*singleflight
	activeFanouts           atomic.Int64
	fanoutBudgetOnce        sync.Once
	fanoutBudget            *fanoutBudget

	// l1 与 l2 单独持有，便于分层统计与分层 TTL 控制。
	l1   Store
	l2   Store
	tags *tagRuntime

	// admission is the bounded frequency estimator used only for L2 → L1
	// promotion. It never participates in cache-key construction or response
	// selection, so an approximate estimate cannot affect correctness.
	admission     *tinyLFU
	admissionOpts L1AdmissionOptions

	// 统计
	lookups        atomic.Int64
	hits           atomic.Int64
	misses         atomic.Int64
	bypassed       atomic.Int64
	bypassReasons  sync.Map // Policy reason -> *atomic.Int64.
	stores         atomic.Int64
	storeErrors    atomic.Int64
	singleflightOK atomic.Int64
	// layerHits 的第 3 个槽是 MERGED：SingleFlight 等待者复用的结果。
	//
	// 为什么必须分开：改造前 waiter 分支同时加 hits 与 layerHits[1]（L2），
	// 于是「合并命中」被记成了「L2 命中」——`/debug/cache` 的 L2 命中数被
	// 合并数污染，而「该不该上 Redis」正是看这个数。这是口径缺陷，不是
	// 显示问题。
	layerHits    [3]atomic.Int64 // 0=L1, 1=L2, 2=MERGED
	l1Admissions atomic.Int64
	l1Rejected   atomic.Int64

	// exactBackfillHits 是「L3 之前由 M8 自己复检发现精确层其实已命中」的次数。
	// 它量化的是一个改造前完全不可见的缺陷类别：调用方在 Lookup 与 LookupSemantic
	// 之间留下的时间窗里，同键可能已被并发的 leader 或另一副本写进 L1/L2。
	exactBackfillHits atomic.Int64
	// exactCheckSkipped 是无法重建精确键（NormalizedMessages 非法）而跳过前置
	// 校验的次数。它不是失败：L3 仍受 7 重围栏约束；但它必须可见。
	exactCheckSkipped atomic.Int64

	// activeVersions 是按模型生效的版本围栏。版本切换后，旧请求即使
	// 晚于新版本完成，也只能写它自己的旧命名空间，且会被此围栏拒绝
	// 回填 L1/L2，绝不能污染当前版本。
	activeVersions sync.Map // map[Key.ModelScope]Key.VersionScope
	invalidations  atomic.Int64
	staleStores    atomic.Int64

	// ---- 跨副本协作（仅当 L2 为 Redis 时启用）----
	//
	// lock 负责跨副本的领导者选举；crossReplica 为 false 时走纯本地合并，
	// 逻辑与单机完全一致。
	lock         distLock
	crossReplica bool
	distributed  *distributedSingleflight

	crossReplicaMerged   atomic.Int64
	crossReplicaTimeouts atomic.Int64
	lockErrors           atomic.Int64

	// semantic is the optional L3 ECHO-32 cache.  It is deliberately separate
	// from MultiStore: L1/L2 remain exact-byte caches and cannot accidentally
	// return a semantic candidate.
	semantic *semanticCache
}

// 跨副本等待参数。
//
// remotePollInterval 取 25ms：比一次 Redis GET 的往返（亚毫秒级）大得多，
// 又远小于一次推理（几百毫秒），因此既不会打满 Redis，也不会多等太久。
//
// remoteWaitTimeout 取 30 秒：必须**显著小于**典型推理时长加上租约，
// 否则等待者会在leader明显已经失败的情况下还继续等。超时后自行执行，
// 因此这个值偏大只是浪费一点等待，偏小则会降低合并率——取 30 秒是折中。
const (
	remotePollInterval = 25 * time.Millisecond
	remoteWaitTimeout  = 30 * time.Second
)

// Options 是编排器的构造参数。
type Options struct {
	ToolResult          ToolResultOptions
	ReasoningCompletion bool
	// ReadOnly keeps stored answers immutable during queries. It does not
	// disable lookups, local in-flight delivery or explicit invalidation.
	ReadOnly bool
	// Epoch partitions distributed exact keys and semantic knowledge scopes.
	Epoch uint64
	// StrictCompletion requires a completed plain-text response for shared reuse.
	StrictCompletion bool
	// AllowLengthFinishReason permits a length finish for exact cache only.
	AllowLengthFinishReason bool
	Writeback               ExactWritebackOptions
	Tags                    TagOptions
	FlightShards            int
	// L1Capacity 是 L1 条目上限。
	L1Capacity int
	// L1TTL 是 L1 生存时间。
	L1TTL time.Duration
	// L1Admission controls bounded TinyLFU-style L2 → L1 admission.
	L1Admission L1AdmissionOptions
	// A positive shard count selects byte-bounded W-TinyLFU for L1.
	L1Shards        int
	L1MaxBytes      int64
	L1MaxEntryBytes int64
	L1Compress      bool
	// L2Driver 取值 memory 或 redis。
	L2Driver string
	// L2Addr 是 Redis 地址（driver=redis 时必填）。
	L2Addr string
	// L2Password 是 Redis 认证密码（可选，生产实例通常需要）。
	L2Password string
	// L2DB 是 Redis 逻辑库编号，默认 0。
	L2DB int
	// L2Capacity 是 L2 条目上限。
	L2Capacity int
	// L2TTL 是 L2 生存时间。
	L2TTL        time.Duration
	L2SlidingTTL bool
	L2Compress   bool
	// L2PoolSize / L2MinIdleConns 是 Redis 连接池规模（仅 L2=redis 时生效）。
	//
	// 0 表示未配置，由 M8（store_redis.go）的兜底默认值接管。
	L2PoolSize     int
	L2MinIdleConns int
	// L2DialTimeout / L2ReadTimeout 是 Redis 单次操作的上限（仅 L2=redis 时生效）。
	//
	// 0 表示未配置，由 M8（store_redis.go）的兜底默认值接管。
	L2DialTimeout time.Duration
	L2ReadTimeout time.Duration
	// LockTTL 是跨副本领导者锁的租约时长（仅 L2=redis 时生效）。
	//
	// 取值的含义：持有者崩溃后，该键最多被阻塞这么久就能被其他副本接手。
	// 太小会让慢推理被误判为崩溃（两个副本同时算，白费算力）；
	// 太大则崩溃后的恢复变慢。60 秒是「远大于典型推理时长」与
	// 「故障后能较快恢复」之间的折中。
	LockTTL                 time.Duration
	DistributedSingleflight *DistributedSingleflightOptions
	// Policy 是可缓存性门控。
	Policy Policy
	// Semantic configures the optional ECHO-32 L3 semantic cache.
	// nil (the default) leaves the request path identical to L1/L2-only mode.
	Semantic *SemanticOptions
}

// DefaultOptions 返回默认参数。
//
// TTL 取值的理由：
//   - L1 30 秒：进程内缓存的价值在于吸收瞬时热点（同一批压测流量内），
//     过长会让多副本之间的数据新鲜度差异变大。
//   - L2 30 分钟：跨副本共享层应当覆盖更长的时间窗，否则缓存收益
//     主要来自 L1，L2 的意义就消失了。
func DefaultOptions() Options {
	return Options{
		L1Capacity:  10000,
		L1TTL:       30 * time.Second,
		L1Admission: DefaultL1AdmissionOptions(),
		L2Driver:    "memory",
		L2Capacity:  50000,
		L2TTL:       30 * time.Minute,
		Policy:      DefaultPolicy(),
	}
}

// New 创建缓存编排器。
func New(opts Options) (*Orchestrator, error) {
	if opts.Tags.Enabled && (opts.Tags.MaxTags < 0 || opts.Tags.MaxTagLength < 0 || opts.Tags.MaxKeysPerTag < 0 ||
		(opts.Semantic != nil && opts.Semantic.Enabled && opts.Semantic.VectorStore.Driver == "qdrant")) {
		return nil, errors.New("invalid cache tag options or unsupported semantic store")
	}
	if opts.FlightShards < 0 || opts.FlightShards > 256 || opts.FlightShards&(opts.FlightShards-1) != 0 {
		return nil, errors.New("flight shards must be 0 or a power of two from 1 to 256")
	}
	if d := opts.DistributedSingleflight; d != nil &&
		(opts.L2Driver != "redis" || opts.ReadOnly || !opts.Policy.Enabled || d.LockTTL < 3*time.Millisecond ||
			d.WaitTimeout <= 0 || d.PollFallback <= 0) {
		return nil, errors.New("invalid distributed singleflight options or Redis L2 configuration")
	}
	if opts.Semantic != nil && opts.Semantic.AnswerGuard.Enabled && !opts.Policy.Enabled {
		return nil, errors.New("answer guard requires enabled cache policy")
	}
	if opts.ReadOnly && opts.Semantic != nil && opts.Semantic.Eviction.Enabled {
		return nil, errors.New("semantic eviction cannot maintain a read-only cache")
	}
	if opts.Semantic != nil && !semanticReuseModeValid(opts.Semantic.ReuseShadow.Mode) {
		return nil, errors.New("semantic reuse mode is invalid")
	}
	if opts.Semantic != nil && opts.Semantic.ReuseShadow.Mode == "enforce" && (!opts.Semantic.ReuseShadow.Enabled || !opts.Semantic.Enabled || opts.Semantic.Mode != "enforce" || !opts.Policy.Enabled) {
		return nil, errors.New("semantic reuse enforce requires enabled L3 enforce")
	}
	if opts.Semantic != nil && !opts.Semantic.Enabled && opts.Semantic.ReuseShadow.Enabled {
		return nil, errors.New("semantic reuse shadow requires enabled L3")
	}
	admissionOpts := normalizeL1AdmissionOptions(opts.L1Admission)
	admission := newTinyLFU(admissionOpts)
	var l1 Store
	if opts.L1Shards > 0 {
		sharded, err := newShardedL1(opts, admissionOpts)
		if err != nil {
			return nil, err
		}
		l1, admission = sharded, nil
	} else {
		l1 = NewLRUStore(opts.L1Capacity, opts.L1TTL)
	}
	redisPrefix := DefaultRedisKeyPrefix
	if opts.Epoch > 0 {
		redisPrefix = fmt.Sprintf("routecache:l2-v%d:", opts.Epoch)
	}

	// L2 的构造分两条路：Redis 需要密码/库号等完整参数，
	// 而 NewL2Store 是给"简单工厂"场景（测试、内存驱动）用的便捷入口。
	var (
		l2  Store
		err error
	)
	if opts.L2Driver == "redis" {
		l2, err = NewRedisStore(RedisStoreOptions{
			Addr:                  opts.L2Addr,
			Password:              opts.L2Password,
			DB:                    opts.L2DB,
			KeyPrefix:             redisPrefix,
			SlidingTTL:            opts.L2SlidingTTL,
			Compress:              opts.L2Compress,
			TTL:                   opts.L2TTL,
			DialTimeout:           opts.L2DialTimeout,
			ReadTimeout:           opts.L2ReadTimeout,
			ContextTimeoutEnabled: opts.DistributedSingleflight != nil,
			PoolSize:              opts.L2PoolSize,
			MinIdleConns:          opts.L2MinIdleConns,
		})
	} else {
		l2, err = NewL2Store(opts.L2Driver, opts.L2Addr, opts.L2Capacity, opts.L2TTL)
	}
	if err != nil {
		return nil, err
	}

	o := &Orchestrator{
		store:                   NewMultiStore(l1, l2),
		policy:                  opts.Policy,
		readOnly:                opts.ReadOnly,
		strictCompletion:        opts.StrictCompletion || opts.AllowLengthFinishReason,
		reasoningCompletion:     opts.ReasoningCompletion,
		allowLengthFinishReason: opts.AllowLengthFinishReason,
		exactWrites:             newExactWriteback(opts.Writeback),
		flight:                  newSingleflight(),
		l1:                      l1,
		l2:                      l2,
		admission:               admission,
		admissionOpts:           admissionOpts,
	}
	if opts.FlightShards > 1 {
		o.flightShards = make([]*singleflight, opts.FlightShards)
		o.flightShards[0] = o.flight
		for i := 1; i < len(o.flightShards); i++ {
			o.flightShards[i] = newSingleflight()
		}
	}
	if opts.Semantic != nil && opts.Semantic.Enabled {
		semanticOpts := *opts.Semantic
		semanticOpts.strictCompletion = o.strictCompletion
		semanticOpts.vectorEpoch = opts.Epoch
		semanticOpts.vectorReadOnly = opts.ReadOnly
		if opts.Epoch > 0 {
			semanticOpts.KnowledgeRevision = fmt.Sprintf("epoch:%d:%s", opts.Epoch, semanticOpts.KnowledgeRevision)
		}
		semantic, serr := newSemanticCache(semanticOpts)
		if serr != nil {
			return nil, serr
		}
		o.semantic = semantic
	}
	if opts.Tags.Enabled {
		o.setupTags(opts.Tags)
	}
	o.setupToolResults(opts.ToolResult)

	// 跨副本协作只在 L2 真正共享时才有意义。
	//
	// 内存驱动的 L2 每个副本各存各的，"分布式锁"放上去也不会被别的副本看到，
	// 启用它只会白白增加一次无意义的本地锁操作。因此这里按驱动自动判定，
	// 不额外暴露一个"要不要跨副本"的开关——多一个开关就多一种配错的方式。
	if rs, ok := l2.(*redisStore); ok && !opts.ReadOnly {
		if opts.DistributedSingleflight != nil {
			o.distributed = newDistributedSingleflight(rs, *opts.DistributedSingleflight)
		} else {
			o.crossReplica = true
			o.lock = newRedisLock(rs.Client(), redisPrefix, opts.LockTTL)
		}
	}

	return o, nil
}

// Enabled 返回缓存是否启用。
func (o *Orchestrator) Enabled() bool {
	return o != nil && o.policy.Enabled
}

// SemanticEnabled reports whether the optional L3 was constructed. Shadow
// mode also consumes semantic inputs; callers must not skip it.
func (o *Orchestrator) SemanticEnabled() bool {
	return o != nil && o.semantic != nil
}

// SemanticRerankAvailable reports whether new rerank work may be admitted.
func (o *Orchestrator) SemanticRerankAvailable() bool {
	return o.SemanticEnabled() && !o.semantic.rerankerBlocked()
}

// Policy 返回当前策略。
func (o *Orchestrator) Policy() Policy { return o.policy }

// RunSemantic runs L3's bounded profile worker and exits with ctx.
func (o *Orchestrator) RunSemantic(ctx context.Context) {
	if o != nil && o.semantic != nil {
		o.semantic.run(ctx)
	}
}

// RequestSemanticQuiesce stops new background units without canceling the
// admitted unit. The RunSemantic caller owns the original goroutine's join and
// must retain its context/dependencies until return, or force-cancel on timeout.
func (o *Orchestrator) RequestSemanticQuiesce() SemanticQuiesceSnapshot {
	if o == nil || o.semantic == nil {
		return SemanticQuiesceSnapshot{}
	}
	return o.semantic.requestSemanticQuiesce()
}

// RequestSemanticDrain stops new background admission and index/lifecycle
// maintenance, wakes any waiting profile admission, and drains all already-queued
// background profile tasks before RunSemantic returns.
func (o *Orchestrator) RequestSemanticDrain() SemanticQuiesceSnapshot {
	if o == nil || o.semantic == nil {
		return SemanticQuiesceSnapshot{}
	}
	return o.semantic.requestSemanticDrain()
}

// ProbeSemantic verifies that the configured L3 embedding, vector-store and
// reranker contracts are reachable before this gateway starts serving traffic.
// It performs no cache write and does not include tenant data or user prompts.
func (o *Orchestrator) ProbeSemantic(ctx context.Context) error {
	if o == nil || o.semantic == nil {
		return nil
	}
	return o.semantic.probe(ctx)
}

// PurgeExpired 清理过期条目，返回清理总数。
func (o *Orchestrator) PurgeExpired() int {
	if o == nil {
		return 0
	}
	return o.store.PurgeExpired()
}

// Reset 清空所有层的缓存内容，并重置统计。
//
// 为什么需要这个能力：对照实验要求每一轮从同一状态开始。
// 若第一轮的 Gateway 命中了第二轮遗留的条目，两轮就不可比。
// 仅靠等待自然过期是不够的——L2 的 TTL 是 30 分钟，等不起。
//
// 它同时是演示时的实用功能："清空缓存后重新压测"能让评委直观看到
// 冷启动与热缓存的差异。
func (o *Orchestrator) Reset() {
	if o == nil {
		return
	}
	if p := o.exactWrites; p != nil {
		p.resetGate.Lock()
		defer p.resetGate.Unlock()
		p.generation.Add(1)
	}
	o.store.PurgeAll()
	o.lookups.Store(0)
	o.hits.Store(0)
	o.misses.Store(0)
	o.bypassed.Store(0)
	o.bypassReasons.Clear()
	o.stores.Store(0)
	o.storeErrors.Store(0)
	o.singleflightOK.Store(0)
	o.l1Admissions.Store(0)
	o.l1Rejected.Store(0)
	o.invalidations.Store(0)
	o.staleStores.Store(0)
	o.exactBackfillHits.Store(0)
	o.exactCheckSkipped.Store(0)
	if o.admission != nil {
		o.admission.Reset()
	}
	if o.semantic != nil {
		o.semantic.reset()
	}
	for i := range o.layerHits {
		o.layerHits[i].Store(0)
	}
}

// RunJanitor 定期清理过期条目，直到 ctx 结束。
//
// 为什么需要它：L1/L2 都采用惰性删除，过期条目在被访问前一直占着容量。
// 未命中率高的场景下，过期条目会挤占有效条目的空间，实际可用容量缩水。
func (o *Orchestrator) RunJanitor(ctx context.Context, interval time.Duration) {
	if o == nil {
		return
	}
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.PurgeExpired()
		}
	}
}

// WarmupKeys 返回当前缓存中命中最多的若干键，供预热与调试使用。
//
// 实现放在 L1 上：L1 是本进程的热点视图，预热也应当针对本进程。
func (o *Orchestrator) WarmupKeys(limit int) []string {
	if o == nil || limit <= 0 {
		return nil
	}
	store, ok := o.l1.(interface{ hotKeys() []hotKey })
	if !ok {
		return nil
	}
	all := store.hotKeys()
	sort.Slice(all, func(i, j int) bool { return all[i].hits > all[j].hits })
	if limit > len(all) {
		limit = len(all)
	}
	out := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, all[i].key)
	}
	return out
}
