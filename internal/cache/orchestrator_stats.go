// 模块边界声明
// 职责 缓存和语义阶段统计快照。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"sync/atomic"
	"time"
)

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
	BypassReasons  map[string]int64 `json:"bypass_reasons,omitempty"`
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
	BreakerState      int   `json:"breaker_state"`
	RerankBreakerOpen bool  `json:"rerank_breaker_open"`
	RerankRPCTimeouts int64 `json:"rerank_rpc_timeouts"`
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
	GuardQuestionTooLong int64 `json:"guard_question_too_long"`
	Budget               int64 `json:"budget"`       // 剩余 deadline 不足
	Busy                 int64 `json:"busy"`         // 并发槽位拿不到
	BreakerOpen          int64 `json:"breaker_open"` // 依赖熔断打开
	RerankBreakerOpen    int64 `json:"rerank_breaker_open"`
	RerankPreRPCBudget   int64 `json:"rerank_pre_rpc_budget"`
	ShadowUnsampled      int64 `json:"shadow_unsampled"` // shadow 抽样之外
	RepeatMiss           int64 `json:"repeat_miss"`      // 负缓存命中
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
	var l1 StoreStats
	admissions, rejected := o.l1Admissions.Load(), o.l1Rejected.Load()
	if sharded, ok := o.l1.(*shardedL1); ok {
		l1, admissions, rejected = sharded.statsSnapshot()
	} else {
		l1 = o.l1.Stats()
	}
	var bypassReasons map[string]int64
	o.bypassReasons.Range(func(key, value any) bool {
		if bypassReasons == nil {
			bypassReasons = make(map[string]int64)
		}
		bypassReasons[key.(string)] = value.(*atomic.Int64).Load()
		return true
	})
	return Stats{
		Enabled:        o.policy.Enabled,
		Lookups:        lookups,
		Hits:           hits,
		Misses:         o.misses.Load(),
		Bypassed:       o.bypassed.Load(),
		BypassReasons:  bypassReasons,
		Stores:         o.stores.Load(),
		StoreErrors:    o.storeErrors.Load(),
		SingleflightOK: o.singleflightOK.Load(),
		L1Admissions:   admissions,
		L1Rejected:     rejected,
		HitRate:        rate,
		LayerHits: map[string]int64{
			"L1":     o.layerHits[0].Load(),
			"L2":     o.layerHits[1].Load(),
			"MERGED": o.layerHits[2].Load(),
		},
		L1:            l1,
		L2:            o.l2.Stats(),
		InFlight:      o.InFlight(),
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
		GuardQuestionTooLong: s.skips.guardQuestionTooLong.Load(),
		Budget:               s.skips.budget.Load(),
		Busy:                 s.skips.busy.Load(),
		BreakerOpen:          s.skips.breakerOpen.Load(),
		RerankBreakerOpen:    s.skips.rerankBreakerOpen.Load(),
		RerankPreRPCBudget:   s.skips.rerankPreRPCBudget.Load(),
		ShadowUnsampled:      s.skips.shadowUnsampled.Load(),
		RepeatMiss:           s.skips.repeatMiss.Load(),
	}
	rerankBreakerOpen, rerankRPCTimeouts := s.rerankBreaker.snapshot(time.Now())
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
		RerankBreakerOpen:    rerankBreakerOpen,
		RerankRPCTimeouts:    rerankRPCTimeouts,
		FalsePositives:       s.falsePositives.Load(),
		FalsePositiveSamples: samples,
		FalseNegativeSources: map[string]int64{
			// 潜在漏召回的五种来源，逐一列出、不做合并：
			// 漏召回只能被「知道从哪里漏」修掉。
			"stage1_definite_miss":     stage.Stage1DefiniteMiss,
			"stage1_local_budget":      stage.Stage1LocalBudget,
			"skip_budget":              skips.Budget,
			"skip_busy":                skips.Busy,
			"skip_breaker_open":        skips.BreakerOpen,
			"skip_rerank_breaker_open": skips.RerankBreakerOpen,
			"skip_repeat_miss":         skips.RepeatMiss,
			"dependency_failure":       s.failures.Load(),
		},
	}
}
