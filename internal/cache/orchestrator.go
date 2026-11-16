package cache

import (
	"context"
	"errors"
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
	store            *MultiStore
	policy           Policy
	readOnly         bool
	flight           *singleflight
	fanoutBudgetOnce sync.Once
	fanoutBudget     *fanoutBudget

	// l1 与 l2 单独持有，便于分层统计与分层 TTL 控制。
	l1 Store
	l2 Store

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
	// ReadOnly keeps stored answers immutable during queries. It does not
	// disable lookups, local in-flight delivery or explicit invalidation.
	ReadOnly bool
	// L1Capacity 是 L1 条目上限。
	L1Capacity int
	// L1TTL 是 L1 生存时间。
	L1TTL time.Duration
	// L1Admission controls bounded TinyLFU-style L2 → L1 admission.
	L1Admission L1AdmissionOptions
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
	L2TTL time.Duration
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
	LockTTL time.Duration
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
	l1 := NewLRUStore(opts.L1Capacity, opts.L1TTL)

	// L2 的构造分两条路：Redis 需要密码/库号等完整参数，
	// 而 NewL2Store 是给"简单工厂"场景（测试、内存驱动）用的便捷入口。
	var (
		l2  Store
		err error
	)
	if opts.L2Driver == "redis" {
		l2, err = NewRedisStore(RedisStoreOptions{
			Addr:         opts.L2Addr,
			Password:     opts.L2Password,
			DB:           opts.L2DB,
			TTL:          opts.L2TTL,
			DialTimeout:  opts.L2DialTimeout,
			ReadTimeout:  opts.L2ReadTimeout,
			PoolSize:     opts.L2PoolSize,
			MinIdleConns: opts.L2MinIdleConns,
		})
	} else {
		l2, err = NewL2Store(opts.L2Driver, opts.L2Addr, opts.L2Capacity, opts.L2TTL)
	}
	if err != nil {
		return nil, err
	}

	admissionOpts := normalizeL1AdmissionOptions(opts.L1Admission)
	o := &Orchestrator{
		store:         NewMultiStore(l1, l2),
		policy:        opts.Policy,
		readOnly:      opts.ReadOnly,
		flight:        newSingleflight(),
		l1:            l1,
		l2:            l2,
		admission:     newTinyLFU(admissionOpts),
		admissionOpts: admissionOpts,
	}
	if opts.Semantic != nil && opts.Semantic.Enabled {
		semantic, serr := newSemanticCache(*opts.Semantic)
		if serr != nil {
			return nil, serr
		}
		o.semantic = semantic
	}

	// 跨副本协作只在 L2 真正共享时才有意义。
	//
	// 内存驱动的 L2 每个副本各存各的，"分布式锁"放上去也不会被别的副本看到，
	// 启用它只会白白增加一次无意义的本地锁操作。因此这里按驱动自动判定，
	// 不额外暴露一个"要不要跨副本"的开关——多一个开关就多一种配错的方式。
	if rs, ok := l2.(*redisStore); ok && !opts.ReadOnly {
		o.crossReplica = true
		o.lock = newRedisLock(rs.Client(), DefaultRedisKeyPrefix, opts.LockTTL)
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

// Policy 返回当前策略。
func (o *Orchestrator) Policy() Policy { return o.policy }

// Stats 是编排器的对外统计。
//
// 2026-09-26（L3 两阶段改造）**只新增字段、不修改既有字段的含义**：
// `/debug/cache` 是 M11 直接透传这个结构的（见 docs/interfaces/api.md），
// 改名或改语义会打断既有消费者与历史对比。唯一的例外是 `layer_hits`：
// 它把「合并命中」从 L2 里拆了出去（见 Orchestrator.layerHits 的注释），
// 因此 `layer_hits.L2` 的数值会**下降**，那是修正而不是回归。
type Stats struct {
	Enabled        bool             `json:"enabled"`
	Lookups        int64            `json:"lookups"`
	Hits           int64            `json:"hits"`
	Misses         int64            `json:"misses"`
	Bypassed       int64            `json:"bypassed"`
	Stores         int64            `json:"stores"`
	StoreErrors    int64            `json:"store_errors"`
	SingleflightOK int64            `json:"singleflight_merged"`
	L1Admissions   int64            `json:"l1_admissions"`
	L1Rejected     int64            `json:"l1_rejected"`
	HitRate        float64          `json:"hit_rate"`
	LayerHits      map[string]int64 `json:"layer_hits"`
	L1             StoreStats       `json:"l1"`
	L2             StoreStats       `json:"l2"`
	InFlight       int              `json:"in_flight"`
	Invalidations  int64            `json:"l1_invalidations"`
	StaleStores    int64            `json:"stale_store_rejected"`
	Semantic       SemanticStats    `json:"semantic_l3"`

	// Outcomes 把「一次缓存查询的结局」拆成互斥的七类（需求 7）。
	// 它是**诊断口径**：只由 M8 累加，不注册任何 Prometheus 指标
	// （指标名与标签属 M2；见 docs/interfaces/cache.md 的既有处置）。
	Outcomes CacheOutcomes `json:"outcomes"`
}

// CacheOutcomes 是七个互斥结局的计数。
//
// 分类原则：**「判定为非命中」与「没有执行」必须分开**。
// 把「没测到」混进「未命中」，会让一次依赖故障看起来像一次正常的缓存未命中。
type CacheOutcomes struct {
	// ExactL1 / ExactL2：精确层命中（按层拆开，不含量合并复用）。
	ExactL1 int64 `json:"exact_hit_l1"`
	ExactL2 int64 `json:"exact_hit_l2"`
	// SemanticL3：语义层回放（仅 enforce）。
	SemanticL3 int64 `json:"semantic_hit_l3"`
	// Merged：SingleFlight 复用（既不是 L1/L2 读命中，也不是语义命中）。
	Merged int64 `json:"singleflight_merged"`
	// ExactBackfill：L3 查询前由 M8 复检发现的精确命中（含在 ExactL1/L2 里，
	// 单独再记一次是为了让这个缺陷类别可见）。
	ExactBackfill int64 `json:"exact_backfill"`
	// SearchMiss：真的走完了判定链路、结论是未命中。
	SearchMiss int64 `json:"search_miss"`
	// Bypassed：门控或版本围栏拒绝。
	Bypassed int64 `json:"bypassed"`
	// NotExecuted：**没有执行 L3 决策**的次数（依赖熔断、预算不足、并发槽位
	// 拿不到、shadow 抽样之外）。它是「没测到」的总入口，必须独立可见。
	NotExecuted int64 `json:"l3_not_executed"`
}

// SemanticStats contains only counters and never prompts, answers, tenant
// identifiers, API keys, or external service URLs.
type SemanticStats struct {
	ComputationMemo SemanticComputationMemoStats `json:"computation_memo"`
	AnswerGuard     *SemanticAnswerGuardStats    `json:"answer_guard,omitempty"`
	RPC             SemanticRPCStats             `json:"rpc"`
	Lifecycle       *SemanticLifecycleStats      `json:"lifecycle,omitempty"`
	// ReuseShadow observes only; nil means the optional path is disabled.
	ReuseShadow      *SemanticReuseShadowStats `json:"reuse_shadow,omitempty"`
	Enabled          bool                      `json:"enabled"`
	Shadow           bool                      `json:"shadow"`
	Lookups          int64                     `json:"lookups"`
	Hits             int64                     `json:"hits"`
	ShadowCandidates int64                     `json:"shadow_candidates"`
	// ShadowWouldHit counts shadow evaluations that satisfied every gate.  In
	// shadow nothing is replayed, so this is the only way to measure what
	// enforce would have done — and therefore the only way to compare a
	// candidate judgment against the acceptance set without switching modes.
	ShadowWouldHit    int64 `json:"shadow_would_hit"`
	Stores            int64 `json:"stores"`
	DroppedProfiles   int64 `json:"dropped_profiles"`
	CoalescedProfiles int64 `json:"coalesced_profiles"`
	Failures          int64 `json:"failures"`
	Timeouts          int64 `json:"timeouts"`
	// Rejections breaks "no L3 hit" down into one terminal reason per lookup.
	// It stays inside M8's own Stats: the Prometheus namespace belongs to M2,
	// and adding a metric name or label there is a cross-module change.
	Rejections map[string]int64 `json:"rejections"`
	QueryP95MS int64            `json:"query_p95_ms"`

	// ---- L3 两阶段改造新增（只加不改）----
	//
	// Skips 是「没有执行 L3」的每一种原因。它与 Rejections 的区别是根本性的：
	// Rejections 是**判定结论**（这一问不命中），Skips 是**没有判定**。
	// 历史上最贵的一次事故正是这两者被混为一谈：后端没起来时响应里没有
	// X-Cache-Layer，于是所有「必须不命中」的用例都被判成通过。
	Skips SemanticSkips `json:"skips"`
	// Stage 是分阶段计数与延迟。`query_p95_ms` 只有总量，无法回答
	// 「27ms 花在哪一段」，所以每一段各自成环。
	Stage           SemanticStageStats            `json:"stage"`
	SlotObservation *SemanticSlotObservationStats `json:"slot_observation"`
	// Index 是第一阶段本地索引的状态（就绪、条目数、新鲜度）。
	Index              SemanticIndexStats `json:"stage1_index"`
	VectorWarmEnabled  bool               `json:"vectorwarm_enabled"`
	VectorWarmReady    bool               `json:"vectorwarm_ready"`
	VectorWarmEntries  int                `json:"vectorwarm_entries"`
	VectorWarmAttempts int64              `json:"vectorwarm_attempts"`
	VectorWarmSuccess  int64              `json:"vectorwarm_success"`
	VectorWarmErrors   int64              `json:"vectorwarm_errors"`
	VectorWarmResult   string             `json:"vectorwarm_result"`
	// BreakerState 是 L3 依赖熔断的当前状态：0 闭、1 开。
	BreakerState int `json:"breaker_state"`
	// FalsePositives 是**可自证**的误命中次数：同一围栏、同一问题先被 L3 回放，
	// 随后回源得到了不同的答案。它不需要任何外部标注（见 answerDrift）。
	FalsePositives int64 `json:"false_positives"`
	// FalsePositiveSamples 是上述事件的**脱敏**留档（只有哈希与分数）。
	FalsePositiveSamples []SemanticSample `json:"false_positive_samples"`
	// FalseNegativeSources 是潜在漏召回的确定性来源（逐一列出，不做合并）。
	FalseNegativeSources map[string]int64 `json:"false_negative_sources"`
}

// SemanticSkips 是「没有执行 L3 决策」的计数。
type SemanticSkips struct {
	Budget          int64 `json:"budget"`           // 剩余 deadline 不足
	Busy            int64 `json:"busy"`             // 并发槽位拿不到
	BreakerOpen     int64 `json:"breaker_open"`     // 依赖熔断打开
	ShadowUnsampled int64 `json:"shadow_unsampled"` // shadow 抽样之外
	RepeatMiss      int64 `json:"repeat_miss"`      // 负缓存命中
}

// SemanticStageStats 是分阶段计数与有界延迟样本。
//
// **每一个 P95 都必须与它的样本数一起读。** p95Of 在样本环为空时返回 0，
// 而 0ms 是一个"看起来最好"的值——只看 P95 会把「从来没有执行过这一段」
// 读成「这一段快到 0ms」。这是本项目反复踩过的同一类缺陷（"没测到"被当成
// "通过"），所以样本数在这里是 P95 的**必需附注**而不是可选诊断。
type SemanticStageStats struct {
	Stage1DefiniteMiss   int64 `json:"stage1_definite_miss"`
	Stage1IndexCold      int64 `json:"stage1_index_cold"`
	Stage1TooBroad       int64 `json:"stage1_too_broad"`
	Stage1LocalBudget    int64 `json:"stage1_local_budget"`
	Stage2Runs           int64 `json:"stage2_runs"`
	Stage2Narrowed       int64 `json:"stage2_narrowed"`
	Stage2Unnarrowed     int64 `json:"stage2_unnarrowed"`
	SpeculationStarted   int64 `json:"speculation_started"`
	SpeculationReused    int64 `json:"speculation_reused"`
	SpeculationDiscarded int64 `json:"speculation_discarded"`
	Stage1P95US          int64 `json:"stage1_p95_us"`
	EmbedP95MS           int64 `json:"embed_p95_ms"`
	VectorP95MS          int64 `json:"vector_p95_ms"`
	RerankP95MS          int64 `json:"rerank_p95_ms"`
	// 以下四个是对应 P95 的样本数。为 0 时该 P95 无意义（= 该阶段一次都没跑）。
	Stage1Samples int64 `json:"stage1_samples"`
	EmbedSamples  int64 `json:"embed_samples"`
	VectorSamples int64 `json:"vector_samples"`
	RerankSamples int64 `json:"rerank_samples"`
}

// SemanticIndexStats 是第一阶段本地索引的状态。
type SemanticIndexStats struct {
	Ready   bool  `json:"ready"`
	Entries int   `json:"entries"`
	Keys    int   `json:"keys"`
	AgeMS   int64 `json:"age_ms"`
}

// Stats 返回运行统计。
func (o *Orchestrator) Stats() Stats {
	if o == nil {
		return Stats{Enabled: false}
	}
	lookups := o.lookups.Load()
	hits := o.hits.Load()
	rate := 0.0
	if lookups > 0 {
		rate = float64(hits) / float64(lookups)
	}
	// 「语义命中」与「没有执行 L3」各自取一次快照，供 Outcomes 合并。
	var semanticHits, semanticNotExecuted int64
	if o.semantic != nil {
		s := o.semantic
		semanticHits = s.hits.Load()
		semanticNotExecuted = s.skips.budget.Load() + s.skips.busy.Load() +
			s.skips.breakerOpen.Load() + s.skips.shadowUnsampled.Load() +
			s.skips.repeatMiss.Load()
	}
	return Stats{
		Enabled:        o.policy.Enabled,
		Lookups:        lookups,
		Hits:           hits,
		Misses:         o.misses.Load(),
		Bypassed:       o.bypassed.Load(),
		Stores:         o.stores.Load(),
		StoreErrors:    o.storeErrors.Load(),
		SingleflightOK: o.singleflightOK.Load(),
		L1Admissions:   o.l1Admissions.Load(),
		L1Rejected:     o.l1Rejected.Load(),
		HitRate:        rate,
		LayerHits: map[string]int64{
			"L1":     o.layerHits[0].Load(),
			"L2":     o.layerHits[1].Load(),
			"MERGED": o.layerHits[2].Load(),
		},
		L1:            o.l1.Stats(),
		L2:            o.l2.Stats(),
		InFlight:      o.flight.inFlight(),
		Invalidations: o.invalidations.Load(),
		StaleStores:   o.staleStores.Load(),
		Semantic:      o.semanticStats(),
		Outcomes: CacheOutcomes{
			ExactL1:       o.layerHits[0].Load(),
			ExactL2:       o.layerHits[1].Load(),
			SemanticL3:    semanticHits,
			Merged:        o.layerHits[2].Load(),
			ExactBackfill: o.exactBackfillHits.Load(),
			SearchMiss:    o.misses.Load(),
			Bypassed:      o.bypassed.Load(),
			NotExecuted:   semanticNotExecuted,
		},
	}
}

func (o *Orchestrator) semanticStats() SemanticStats {
	if o == nil || o.semantic == nil {
		return SemanticStats{}
	}
	s := o.semantic
	s.stage.mu.Lock()
	stage := SemanticStageStats{
		Stage1DefiniteMiss:   s.stage.definiteMiss.Load(),
		Stage1IndexCold:      s.stage.indexCold.Load(),
		Stage1TooBroad:       s.stage.tooBroad.Load(),
		Stage1LocalBudget:    s.stage.localBudget.Load(),
		Stage2Runs:           s.stage.stage2Runs.Load(),
		Stage2Narrowed:       s.stage.narrowed.Load(),
		Stage2Unnarrowed:     s.stage.unnarrowed.Load(),
		SpeculationStarted:   s.stage.speculationStarted.Load(),
		SpeculationReused:    s.stage.speculationReused.Load(),
		SpeculationDiscarded: s.stage.speculationDiscarded.Load(),
		Stage1P95US:          p95Of(s.stage.stage1US),
		EmbedP95MS:           p95Of(s.stage.embedMS),
		VectorP95MS:          p95Of(s.stage.vectorMS),
		RerankP95MS:          p95Of(s.stage.rerankMS),
		Stage1Samples:        int64(len(s.stage.stage1US)),
		EmbedSamples:         int64(len(s.stage.embedMS)),
		VectorSamples:        int64(len(s.stage.vectorMS)),
		RerankSamples:        int64(len(s.stage.rerankMS)),
	}
	s.stage.mu.Unlock()
	idx := s.index.stats()
	warm := s.cacheVectors.warmStats(s.opts.DisableVectorSnapshotWarm)
	s.fpMu.Lock()
	samples := append([]SemanticSample(nil), s.fpSamples...)
	s.fpMu.Unlock()
	skips := SemanticSkips{
		Budget:          s.skips.budget.Load(),
		Busy:            s.skips.busy.Load(),
		BreakerOpen:     s.skips.breakerOpen.Load(),
		ShadowUnsampled: s.skips.shadowUnsampled.Load(),
		RepeatMiss:      s.skips.repeatMiss.Load(),
	}
	return SemanticStats{
		ComputationMemo: SemanticComputationMemoStats{Embedding: s.embeddingFlights.snapshot(), ProfileEmbedding: s.profileEmbeddingMemoSnapshot(), Rerank: s.rerankMemo.snapshot()},
		AnswerGuard:     s.answerGuardSnapshot(),
		RPC:             s.rpc.snapshot(),
		ReuseShadow:     s.reuseShadow.snapshot(),
		Enabled:         true, Shadow: s.opts.Mode == "shadow", Lookups: s.lookups.Load(), Hits: s.hits.Load(),
		ShadowCandidates: s.shadows.Load(), ShadowWouldHit: s.wouldHits.Load(), Stores: s.stores.Load(),
		DroppedProfiles: s.dropped.Load(), Failures: s.failures.Load(), Timeouts: s.timeouts.Load(),
		CoalescedProfiles: s.coalescedProfiles.Load(),
		Rejections:        s.rejections.snapshot(), QueryP95MS: s.latencyP95MS(),
		Skips: skips, Stage: stage,
		SlotObservation:      s.slotObservations.snapshot(),
		Index:                SemanticIndexStats{Ready: idx.Ready, Entries: idx.Entries, Keys: idx.Keys, AgeMS: idx.AgeMS},
		VectorWarmEnabled:    !s.opts.DisableVectorSnapshotWarm,
		Lifecycle:            s.lifecycle.snapshot(s.queryMemo),
		VectorWarmReady:      warm.Ready,
		VectorWarmEntries:    warm.Entries,
		VectorWarmAttempts:   warm.Attempts,
		VectorWarmSuccess:    warm.Success,
		VectorWarmErrors:     warm.Errors,
		VectorWarmResult:     warm.Result,
		BreakerState:         s.breaker.state(time.Now()),
		FalsePositives:       s.falsePositives.Load(),
		FalsePositiveSamples: samples,
		FalseNegativeSources: map[string]int64{
			// 潜在漏召回的五种来源，逐一列出、不做合并：
			// 漏召回只能被「知道从哪里漏」修掉。
			"stage1_definite_miss": stage.Stage1DefiniteMiss,
			"stage1_local_budget":  stage.Stage1LocalBudget,
			"skip_budget":          skips.Budget,
			"skip_busy":            skips.Busy,
			"skip_breaker_open":    skips.BreakerOpen,
			"skip_repeat_miss":     skips.RepeatMiss,
			"dependency_failure":   s.failures.Load(),
		},
	}
}

// LookupResult 是一次缓存查询的结果。
type LookupResult struct {
	// Hit 表示命中。
	Hit bool
	// Entry 是命中的条目。
	Entry *Entry
	// Layer 是命中所在层，未命中时为空。
	Layer string
	// Key 是本次使用的缓存键。
	Key Key
	// Cacheable 表示策略允许缓存复用；ReadOnly 仍可进一步阻止写回。
	Cacheable bool
	// Decision 是门控判定详情，写入日志用。
	Decision Decision
	// Input is retained for the optional L3 lookup/profile path. It is not
	// serialized or logged and keeps callers from re-parsing request messages.
	Input KeyInput
}

// Lookup 查询缓存。
//
// 无论命中与否都会返回 Key、Cacheable 与 Decision，
// 让调用方在未命中路径上能直接复用这些信息去写缓存与记日志，
// 避免重复计算键与重复做门控判定。
func (o *Orchestrator) Lookup(in KeyInput, check CheckInput) (LookupResult, error) {
	if o == nil || !o.policy.Enabled {
		return LookupResult{Cacheable: false, Decision: Decision{Reason: "缓存未启用"}, Input: in}, nil
	}

	key, err := BuildKey(in)
	if err != nil {
		return LookupResult{}, err
	}

	decision := o.policy.Check(check)
	if o.readOnly && decision.Allowed {
		decision.BypassOnly = true
	}

	o.lookups.Add(1)
	if !o.isCurrentVersion(key) {
		o.bypassed.Add(1)
		return LookupResult{
			Key:       key,
			Cacheable: false,
			Decision:  Decision{Reason: "缓存版本已失效"}, Input: in,
		}, nil
	}

	if !decision.Allowed {
		o.bypassed.Add(1)
		return LookupResult{
			Hit:       false,
			Key:       key,
			Cacheable: false,
			Decision:  decision, Input: in,
		}, nil
	}

	// 逐层查找，记录命中层。
	storeKey := key.String()
	if o.admission != nil {
		o.admission.Increment(storeKey)
	}
	for i, layer := range []Store{o.l1, o.l2} {
		if e, ok := layer.Get(storeKey); ok {
			replay := SemanticInputFromKeyInput(in)
			if !o.completeReplayAllowed(key, &replay, e) {
				continue
			}
			if i > 0 {
				// L2 命中不会无条件回填。一次性扫描流量也会命中 L2，
				// 若立刻把它挤进 L1，会淘汰真正的本机热点。准入器要求
				// 候选已达到最低频率，且不低于当前 LRU 尾部候选。
				_ = o.admitL1(key, e)
			}
			if !o.isCurrentVersion(key) {
				continue
			}
			o.hits.Add(1)
			o.layerHits[i].Add(1)
			return LookupResult{
				Hit:       true,
				Entry:     e,
				Layer:     layer.Name(),
				Key:       key,
				Cacheable: true,
				Decision:  decision, Input: in,
			}, nil
		}
	}

	o.misses.Add(1)
	return LookupResult{
		Hit:       false,
		Key:       key,
		Cacheable: true,
		Decision:  decision, Input: in,
	}, nil
}

// LookupSemantic checks L3 after an exact miss. Dependency errors and budget
// exhaustion are represented in the result and must be treated as a miss.
//
// 与改造前的区别（需求 1）：调用方必须把**精确层的结果**传进来，M8 自己再复检
// 一次 L1/L2，然后才允许进入 L3。理由不是不信任调用方，而是那段顺序在契约里
// 只是**约定**，代码里没有任何东西保证它：
//
//   - `Lookup` 返回未命中之后、`LookupSemantic` 执行之前，同键的 SingleFlight
//     leader 可能已经写好缓存（orchestrator.go 的 Complete → Store）；
//   - 另一个网关副本也可能刚好把同一个键回填进共享 L2。
//
// 两种情况下 L3 都会**回放一个本可精确命中的答案**——绕过精确键的全部语义，
// 而且这条路径在改造前没有任何计数器。现在它有自己的名字：exact_backfill。
// 签名采用**可变参数**是刻意的：`exact` 只是省掉一次键重建，不改变语义
// ——不传时 M8 会由 `in` 精确重建同一个键（见 buildKeyFromSemantic）。
// 这样「L1/L2 先查」这个保证**不依赖任何调用方的配合**，既有调用方与既有
// 单元测试一行都不用改；愿意传的调用方可以省掉那次 SHA-256。
func (o *Orchestrator) LookupSemantic(ctx context.Context, in SemanticInput, exact ...LookupResult) SemanticLookupResult {
	if o == nil || o.semantic == nil {
		in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "l3_disabled_or_unavailable"})
		in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": "l3_disabled_or_unavailable"})
		return SemanticLookupResult{}
	}
	if !o.policy.Enabled {
		o.exactCheckSkipped.Add(1)
		in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "cache_policy_disabled"})
		in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": "cache_policy_disabled"})
		return SemanticLookupResult{Reason: "cache_policy_disabled"}
	}
	var prior LookupResult
	if len(exact) > 0 {
		prior = exact[0]
	}
	if promoted, ok := o.exactGate(in, prior); ok {
		if promoted.Hit {
			in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "exact_backfill", "exact_layer": promoted.Layer})
			in.Diagnostic.Add("final", map[string]any{"outcome": "HIT", "reason": "exact_backfill"})
		} else {
			in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": promoted.Stage1})
			in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": promoted.Stage1})
		}
		return promoted
	}
	if o.semantic.lifecycle != nil || (o.semantic.reuseShadow != nil && o.semantic.reuseShadow.opts.Mode == "enforce") {
		key, err := buildKeyFromSemantic(in)
		in.reuseFinalFence = func() bool { return err == nil && ctx.Err() == nil && o.isCurrentVersion(key) }
	}
	return o.semantic.bindAmbiguousWriteback(in, o.semantic.lookupWithLifecycle(ctx, in))
}

// exactGate 复检精确层。返回 ok=true 表示本次调用已经在精确层得到结论，
// **不得**再进入 L3。
func (o *Orchestrator) exactGate(in SemanticInput, exact LookupResult) (SemanticLookupResult, bool) {
	key := exact.Key
	if key.Hash == "" {
		// 调用方没带键（例如离线验收直接构造 SemanticInput）：由 in 重建。
		// 重建失败时**不**阻断 L3——L3 仍受 7 重围栏约束，不会因此变不安全；
		// 但这条路径必须留下计数，否则「前置校验有没有生效」无法验证。
		rebuilt, err := buildKeyFromSemantic(in)
		if err != nil {
			o.exactCheckSkipped.Add(1)
			return SemanticLookupResult{}, false
		}
		key = rebuilt
	}
	if !o.isCurrentVersion(key) {
		return SemanticLookupResult{Promoted: false, Stage1: "version_fence"}, true
	}
	if exact.Hit {
		if !o.completeReplayAllowed(key, &in, exact.Entry) {
			return SemanticLookupResult{}, false
		}
		return SemanticLookupResult{Hit: true, Entry: exact.Entry, Layer: exact.Layer, Promoted: true}, true
	}
	storeKey := key.String()
	for i, layer := range []Store{o.l1, o.l2} {
		if e, ok := layer.Get(storeKey); ok {
			if !o.completeReplayAllowed(key, &in, e) {
				continue
			}
			if i > 0 {
				_ = o.admitL1(key, e)
			}
			if !o.isCurrentVersion(key) {
				return SemanticLookupResult{Stage1: "version_fence"}, true
			}
			o.exactBackfillHits.Add(1)
			o.layerHits[i].Add(1)
			o.hits.Add(1)
			return SemanticLookupResult{Hit: true, Entry: e, Layer: layer.Name(), Promoted: true}, true
		}
	}
	return SemanticLookupResult{}, false
}

// buildKeyFromSemantic 由 L3 的输入重建精确缓存键。
//
// 它存在的唯一理由是让前置校验在调用方没传键时仍然成立。SemanticInput 与
// KeyInput 的维度是逐一对应的（见 docs/interfaces/cache.md 的「不能因为 L3
// 不构造精确键就漏掉 Extra」），因此这次重建是精确的，不是近似。
func buildKeyFromSemantic(in SemanticInput) (Key, error) {
	return BuildKey(KeyInput{
		TenantID:           in.TenantID,
		Model:              in.Model,
		ModelRevision:      in.ModelRevision,
		NormalizedMessages: in.NormalizedMessages,
		Parameters:         in.Parameters,
		Extra:              in.Extra,
	})
}

// StoreSemantic queues Context Profile construction after a successful origin
// response. Queue saturation is intentionally non-blocking: L3 must never add
// backpressure to a model response.
// Pass this request's final LookupSemantic result unchanged to opt into the
// configured ambiguous-writeback policy. Missing or unbound results retain
// legacy behavior; the exact L1/L2 Store path is independent.
func (o *Orchestrator) StoreSemantic(in SemanticInput, value []byte, contentType string, lookup ...SemanticLookupResult) {
	if o == nil || o.semantic == nil || o.readOnly {
		return
	}
	o.semantic.enqueue(in, value, contentType, lookup...)
}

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

// Store 把一次推理的结果写入缓存。
//
// bypassOnly 为 true 时只跳过写入（用于时效性内容：可以读旧缓存，
// 但不把新结果固化下来）。
func (o *Orchestrator) Store(key Key, value []byte, contentType string, bypassOnly bool) error {
	if o == nil || !o.policy.Enabled || o.readOnly || bypassOnly || len(value) == 0 {
		return nil
	}
	if !o.isCurrentVersion(key) {
		o.staleStores.Add(1)
		return nil
	}

	now := time.Now()
	entry := &Entry{
		Value:       value,
		ContentType: contentType,
		StoredAt:    now,
	}

	// L2 是共享结果层，任何首次推理成功的结果都先写这里。L1 只接收
	// 通过 TinyLFU 准入的热点；这样首次或一次性请求不会污染本机热缓存。
	l2Entry := *entry
	if err := o.l2.Set(key.String(), &l2Entry); err != nil {
		o.storeErrors.Add(1)
		return err
	}
	if err := o.admitL1(key, entry); err != nil {
		o.storeErrors.Add(1)
		return err
	}
	o.stores.Add(1)
	return nil
}

// admitL1 conditionally copies an entry into the local hot cache. The caller
// already owns the response bytes; this method only makes an admission choice
// and deliberately returns no cache hit/miss information.
func (o *Orchestrator) admitL1(key Key, entry *Entry) error {
	if o == nil || o.readOnly || entry == nil {
		return nil
	}
	storeKey := key.String()
	if o.admission == nil {
		// Disabled is the explicit ablation baseline: retain the former
		// write-through behaviour for an apples-to-apples experiment.
		cp := *entry
		cp.ExpiresAt = time.Time{}
		cp.modelScope = key.ModelScope
		cp.versionScope = key.VersionScope
		return o.l1.Set(storeKey, &cp)
	}

	candidateFreq := o.admission.Estimate(storeKey)
	if candidateFreq < o.admissionOpts.MinFrequency {
		o.l1Rejected.Add(1)
		return nil
	}
	if lru, ok := o.l1.(*lruStore); ok {
		if victimKey, full := lru.admissionVictim(); full && candidateFreq < o.admission.Estimate(victimKey) {
			o.l1Rejected.Add(1)
			return nil
		}
	}

	// L1 must use its own short TTL. Never carry the L2 expiry into this copy.
	cp := *entry
	cp.ExpiresAt = time.Time{}
	cp.modelScope = key.ModelScope
	cp.versionScope = key.VersionScope
	if err := o.l1.Set(storeKey, &cp); err != nil {
		return err
	}
	o.l1Admissions.Add(1)
	return nil
}

// isCurrentVersion 判断 key 是否仍属于该模型当前激活的版本。未激活模型
// 保持兼容语义：缓存可独立用于单元测试或离线预热；网关启动时会显式激活。
func (o *Orchestrator) isCurrentVersion(key Key) bool {
	if o == nil || key.ModelScope == "" || key.VersionScope == "" {
		return true
	}
	active, ok := o.activeVersions.Load(key.ModelScope)
	return !ok || active == key.VersionScope
}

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
)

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
}

// JoinHandle 是 leader 用于通知等待者的句柄。
type JoinHandle struct {
	orchestrator *Orchestrator
	key          Key
	storeKey     string
	done         chan struct{}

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
	lockKey   string
	lockToken string
}

// claimFinish 原子地声明"本次调用负责收尾"。
//
// 返回 true 表示调用方赢得了收尾权，必须完成 notification；false 表示
// 已经有人收尾过了，本次调用应当直接返回。
func (h *JoinHandle) claimFinish() bool {
	return h.finished.CompareAndSwap(false, true)
}

// Context is owned by the live flight and is canceled when its last subscriber
// leaves. Non-live handles return a background context.
func (h *JoinHandle) Context() context.Context {
	if h == nil || h.orchestrator == nil {
		return context.Background()
	}
	h.orchestrator.flight.mu.Lock()
	c := h.orchestrator.flight.calls[h.storeKey]
	if c != nil && c.live != nil {
		ctx := c.live.ctx
		h.orchestrator.flight.mu.Unlock()
		return ctx
	}
	h.orchestrator.flight.mu.Unlock()
	return context.Background()
}

// PublishSSE publishes one complete SSE event frame to live subscribers.
func (h *JoinHandle) PublishSSE(frame []byte) bool {
	if h == nil || h.orchestrator == nil {
		return false
	}
	h.orchestrator.flight.mu.Lock()
	c := h.orchestrator.flight.calls[h.storeKey]
	var live *liveFanout
	if c != nil {
		live = c.live
	}
	h.orchestrator.flight.mu.Unlock()
	return live != nil && live.publish(frame)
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

	o.flight.mu.Lock()
	c := o.flight.calls[storeKey]
	o.flight.mu.Unlock()
	if c != nil {
		return o.followCall(ctx, key, replay, c, liveOpts), nil
	}

	// Serialize only the same key while rechecking storage and installing a
	// leader. This closes Lookup→Join without holding the global flight mutex
	// across Redis or cache I/O.
	unlockKey := o.flight.lockKey(storeKey)
	defer unlockKey()
	o.flight.mu.Lock()
	c = o.flight.calls[storeKey]
	o.flight.mu.Unlock()
	if c != nil {
		unlockKey()
		return o.followCall(ctx, key, replay, c, liveOpts), nil
	}
	if entry, layer, ok := o.lookupExactQuiet(key, replay); ok {
		return o.storedJoinResult(key, entry, layer), nil
	}
	// **必须先解锁再去做跨副本操作。**
	//
	// 这里踩过一个严重的坑：跨副等待最长 30 秒，而它一度是在持有
	// o.flight.mu 的情况下执行的——于是任何一个键的等待都会把整个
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
		o.flight.mu.Lock()
		if _, exists := o.flight.calls[storeKey]; exists {
			// 极小概率的本地竞态：等待期间本副本已有同 key 的 leader。
			o.flight.mu.Unlock()
			_ = o.lock.Release(context.Background(), storeKey, token)
			return JoinResult{Status: JoinNotApplicable}, nil
		}
		c := &call{done: make(chan struct{}), startedAt: time.Now()}
		var sub *LiveSubscription
		c.live, sub = o.newLiveFanoutLocked(liveOpts)
		o.flight.calls[storeKey] = c
		o.flight.mu.Unlock()

		return JoinResult{
			Status:       JoinLeader,
			DeliveryMode: deliveryMode(liveOpts, sub),
			Handle: &JoinHandle{
				orchestrator: o,
				key:          key,
				storeKey:     storeKey,
				done:         c.done,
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
	o.flight.mu.Lock()
	c = &call{done: make(chan struct{}), startedAt: time.Now()}
	var sub *LiveSubscription
	c.live, sub = o.newLiveFanoutLocked(liveOpts)
	o.flight.calls[storeKey] = c
	o.flight.mu.Unlock()

	return JoinResult{
		Status:       JoinLeader,
		DeliveryMode: deliveryMode(liveOpts, sub),
		Handle: &JoinHandle{
			orchestrator: o,
			key:          key,
			storeKey:     storeKey,
			done:         c.done,
		},
		Subscription: sub,
	}, nil
}

func (o *Orchestrator) newLiveFanoutLocked(opts *FanoutOptions) (*liveFanout, *LiveSubscription) {
	if opts == nil {
		return nil, nil
	}
	if opts.MaxActiveFlights > 0 {
		active := 0
		for _, c := range o.flight.calls {
			if c.live != nil {
				active++
			}
		}
		if active >= opts.MaxActiveFlights {
			return nil, nil
		}
	}
	f := newLiveFanout(*opts)
	sub, err := f.subscribe()
	if err != nil {
		return nil, nil
	}
	return f, sub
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
		if e, ok := layer.Get(key.String()); ok && o.completeReplayAllowed(key, in, e) {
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
	o.flight.mu.Lock()
	c.waiters++
	if liveOpts != nil && c.live != nil {
		if sub, err := c.live.subscribe(); err == nil {
			o.flight.mu.Unlock()
			o.hits.Add(1)
			o.layerHits[2].Add(1)
			o.singleflightOK.Add(1)
			return JoinResult{Status: JoinWaiter, Subscription: sub, DeliveryMode: "live_fanout"}
		} else {
			o.flight.mu.Unlock()
			return o.followComplete(ctx, key, in, c, "fanout_bypassed")
		}
	}
	mode := deliveryMode(liveOpts, nil)
	o.flight.mu.Unlock()
	return o.followComplete(ctx, key, in, c, mode)
}

func (o *Orchestrator) followComplete(ctx context.Context, key Key, in *SemanticInput, c *call, mode string) JoinResult {
	select {
	case <-c.done:
		if c.err != nil {
			return JoinResult{Status: JoinNotApplicable, Err: c.err, DeliveryMode: mode}
		}
		if ctx.Err() == nil && o.completeReplayAllowed(key, in, c.result) {
			o.hits.Add(1)
			o.layerHits[2].Add(1)
			o.singleflightOK.Add(1)
			return JoinResult{Status: JoinWaiter, Entry: c.result, DeliveryMode: mode}
		}
		return JoinResult{Status: JoinNotApplicable, DeliveryMode: mode}
	case <-ctx.Done():
		o.flight.mu.Lock()
		c.waiters--
		o.flight.mu.Unlock()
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

// Complete 由 leader 在成功拿到完整结果后调用：写入缓存并唤醒等待者。
//
// 与 Fail 幂等互斥：两者只有一个生效（见 claimFinish）。这一点是必需的——
// 请求路径上会同时存在"正常完成"与"提前返回兜底"两条收尾路径。
func (h *JoinHandle) Complete(value []byte, contentType string, bypassOnly bool) {
	if h == nil || !h.claimFinish() {
		return
	}

	o := h.orchestrator

	// Per-key serialization protects exact Store + call removal while unrelated
	// keys remain able to join. The active call stays visible during Store.
	unlockKey := o.flight.lockKey(h.storeKey)
	defer unlockKey()
	// 写入缓存。写失败不影响等待者拿到结果。
	if !bypassOnly && len(value) > 0 {
		if err := o.Store(h.key, value, contentType, false); err != nil {
			o.storeErrors.Add(1)
		}
	}

	now := time.Now()
	entry := &Entry{
		Value:       value,
		ContentType: contentType,
		StoredAt:    now,
	}

	o.flight.mu.Lock()
	if c, ok := o.flight.calls[h.storeKey]; ok {
		c.result = entry
		if c.live != nil {
			c.live.finish(nil)
		}
		delete(o.flight.calls, h.storeKey)
		close(c.done)
	}
	o.flight.mu.Unlock()

	h.releaseLock()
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
	o := h.orchestrator
	unlockKey := o.flight.lockKey(h.storeKey)
	defer unlockKey()
	o.flight.mu.Lock()
	if c, ok := o.flight.calls[h.storeKey]; ok {
		c.err = err
		if c.live != nil {
			c.live.finish(nil)
		}
		delete(o.flight.calls, h.storeKey)
		close(c.done)
	}
	o.flight.mu.Unlock()
	h.releaseLock()
}

// Fail 由 leader 在失败时调用：不写缓存，但必须唤醒等待者。
//
// 关键：失败结果**不**广播给等待者。若广播，一个偶发失败会让所有
// 合并进来的请求一起失败，放大故障影响面。等待者收到失败后走
// JoinNotApplicable 路径自行重试。
func (h *JoinHandle) Fail(err error) {
	if h == nil || !h.claimFinish() {
		return
	}

	o := h.orchestrator
	o.flight.mu.Lock()
	if c, ok := o.flight.calls[h.storeKey]; ok {
		c.err = err
		if c.live != nil {
			c.live.finish(err)
		}
		delete(o.flight.calls, h.storeKey)
		close(c.done)
	}
	o.flight.mu.Unlock()

	if err != nil {
		tracef("join: leader 失败 key=%s err=%v", h.storeKey, err)
	}
	h.releaseLock()
}

// CancelFlights cancels all active live generations during gateway shutdown.
// Complete-replay callers retain their existing shutdown semantics.
func (o *Orchestrator) CancelFlights() {
	if o == nil || o.flight == nil {
		return
	}
	o.flight.mu.Lock()
	for _, c := range o.flight.calls {
		if c.live != nil {
			c.live.finish(context.Canceled)
			c.live.cancel()
		}
	}
	o.flight.mu.Unlock()
}

// releaseLock 释放跨副本领导权。
//
// 无论成功还是失败都必须释放：失败时若不释放，其他副本只能等租约自然过期，
// 这段时间里同一个键会被**反复重复计算**（每个副本都等不到结果又拿不到锁）。
func (h *JoinHandle) releaseLock() {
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
	return o.flight.inFlight()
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
	o.store.PurgeAll()
	o.lookups.Store(0)
	o.hits.Store(0)
	o.misses.Store(0)
	o.bypassed.Store(0)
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
	if o == nil {
		return nil
	}
	lru, ok := o.l1.(*lruStore)
	if !ok {
		return nil
	}

	lru.mu.Lock()
	type pair struct {
		key  string
		hits int64
	}
	all := make([]pair, 0, len(lru.items))
	for _, el := range lru.items {
		item := el.Value.(*listItem)
		all = append(all, pair{key: item.key, hits: item.entry.Hits})
	}
	lru.mu.Unlock()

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
