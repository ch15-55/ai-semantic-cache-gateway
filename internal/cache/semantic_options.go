// 模块边界声明
// 职责 L3 配置和调优默认值。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"time"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

// SemanticOptions is the M8-side representation of cache.l3.  M12 maps the
// M0 configuration contract to this type so M8 does not import M0.
type SemanticOptions struct {
	DisableTaskAST          bool
	Retrieval               *SemanticRetrievalOptions
	StartupProbe            time.Duration
	ProfileEmbeddingTimeout time.Duration
	SingleTurnOnly          bool
	SkipTemporal            bool
	MinCosine               float64
	FastAcceptCosine        float64
	MinLengthRatio          float64
	MaxLengthRatio          float64
	MaxTemperature          *float64
	strictCompletion        bool
	vectorEpoch             uint64
	vectorReadOnly          bool
	Eviction                SemanticEvictionOptions
	QueryMemo               SemanticQueryMemoOptions
	AnswerGuard             SemanticAnswerGuardOptions
	GuardMode               guardpolicy.GuardMode
	DomainPolicy            *guardpolicy.CompiledPack
	guardRuleObserved       func(string)
	Enabled                 bool
	Mode                    string // shadow or enforce
	KnowledgeRevision       string
	ContextWindowTokens     int
	ChunkTokens             int
	ChunkOverlapTokens      int
	DenseCandidates         int
	SparseCandidates        int
	FusedCandidates         int
	RerankCandidates        int
	QueryBudget             time.Duration
	MaxPromptTokens         int
	MaxQuestionBytes        int
	LongPromptTokens        int
	LongPromptQueryBudget   time.Duration
	// CompleteLookup disables foreground performance deadlines only.
	// Caller cancellation, dependency timeouts and background budgets remain.
	CompleteLookup             bool
	CompleteLookupMaxWorkflows int
	// SyncBudget is an optional ceiling for the whole synchronous lookup.
	// Zero leaves query_budget behavior unchanged. It is not a tuned optimum.
	SyncBudget                time.Duration
	ProfileQueueCapacity      int
	ProfileEmbeddingBatchSize int // 0 or 1 preserves single-profile writes.
	MaxEntries                int
	TTL                       time.Duration
	ShadowSampleRatio         float64
	Score                     SemanticScoreOptions
	Embedding                 SemanticServiceOptions
	Reranker                  SemanticServiceOptions
	VectorStore               SemanticVectorStoreOptions
	// Stage1 配置 L3 第一阶段（本地候选规划）。Enabled=false 是单阶段消融基线。
	Stage1 Stage1Options
	// Tuning 配置第二阶段的准入（有界并发、预算门、熔断）与诊断留档容量。
	Tuning SemanticTuningOptions

	// GracefulProfileSearchRefresh lets retired retrievals finish before retry;
	// stale generations remain unusable. False preserves immediate cancellation.
	GracefulProfileSearchRefresh bool

	// GracefulIndexSearchRefresh independently retires work after a complete
	// background metadata load; false preserves forced index refresh.
	GracefulIndexSearchRefresh bool
	// DisableVectorSnapshotWarm skips optional full-vector background loads.
	// Native retrieval, local-profile vector metadata and all HIT gates remain.
	DisableVectorSnapshotWarm bool

	// SuppressAmbiguousWriteback skips new profiles after an input-bound
	// lookup that was inconclusive or could not complete.
	SuppressAmbiguousWriteback bool
	// CoalesceProfiles merges only equivalent pending profile writes. Disabled
	// by default; changed answers, complete inputs or versions never merge.
	CoalesceProfiles bool
	// CanonicalRerankOrder sorts actual model documents before score memo/flight
	// lookup, then maps scores back to each original candidate. Default false.
	CanonicalRerankOrder bool
	// ReuseShadow observes unproved task pairs without changing cache decisions.
	ReuseShadow SemanticReuseShadowOptions
}

// SemanticScoreOptions is the M8-side scoring contract.  The four weight names
// are kept for M0 compatibility, but their participation is defined as:
//
//   - Question: dense cosine of the user question.  Always present.
//   - Evidence: only independently retrieved knowledge (tool-role messages).
//     A shared system prompt is an isolation scope now, never a score, so a
//     single-turn request contributes no evidence signal at all.
//   - Session: prior-conversation state only; it never contains the current
//     question.  A request without prior turns contributes no session signal.
//   - Slots: reserved.  Key slots are a hard gate — a typed slot conflict
//     returns to origin — and never add soft score, so this weight is ignored.
//
// Weights of the signals that are actually present are renormalised to 1.  A
// single-turn request therefore scores exactly as its question cosine, instead
// of receiving a free 0.35 (unchanged system prompt) plus a free 0.15 (slots).
type SemanticScoreOptions struct {
	Question, Evidence, Session, Slots float64
	Threshold, Margin                  float64
	minDense                           float64
}

type SemanticServiceOptions struct {
	adaptive                     *semanticRerankLimiter
	AllowCrossLingual            bool // Equivalence reranker prompt contract.
	Equivalence                  bool // Require probabilities from an equivalence model.
	Endpoint                     string
	Endpoints                    []string
	Strategy                     string
	Model                        string
	APIKey                       string
	Timeout                      time.Duration
	MaxResponseBytes             int64
	MaxConcurrentDocuments       int           // Reranker only. Zero uses the existing dependency admission.
	MinRPCBudget                 time.Duration // Reranker only. Minimum remaining query time required before dispatch.
	MaxQueueWait                 time.Duration // Reranker only. Bounds admission independently of the query budget.
	MaxProbeLatency              time.Duration // Zero disables timed startup probes.
	DeduplicateEquivalentAnswers bool          // Reranker only. Preserve competing answers and the margin gate.
	pool                         *semanticPool
}

type SemanticVectorStoreOptions struct {
	ScrollPageSize                      int
	Driver, Address, Collection, APIKey string
	SearchConcurrency                   int
	HNSWEF                              int
	SearchTimeout                       time.Duration
	MaxResponseBytes                    int64
}

// normalizeSemanticTuning 用默认值补齐未设置（零值）的准入参数。
//
// 为什么是补齐而不是拒绝：这些参数有明确的、与既有实测一致的默认语义，
// 而直接构造（单元测试、离线验收）不应被迫写全它们。**负数是非法值**，
// 必须拒绝——允许负数只会把「配错了」变成「静默按默认跑」。
// 这与 L1Admission 的 normalizeL1AdmissionOptions 是同一处置方式。
func normalizeSemanticTuning(opts *SemanticOptions) {
	def := DefaultSemanticTuning()
	if opts.Tuning.MaxConcurrentQueries <= 0 {
		opts.Tuning.MaxConcurrentQueries = def.MaxConcurrentQueries
	}
	if opts.Tuning.AcquireTimeout <= 0 {
		opts.Tuning.AcquireTimeout = def.AcquireTimeout
	}
	if opts.Tuning.MinStage2Budget < 0 {
		opts.Tuning.MinStage2Budget = def.MinStage2Budget
	}
	if opts.Tuning.Breaker.FailureThreshold <= 0 {
		opts.Tuning.Breaker.FailureThreshold = def.Breaker.FailureThreshold
	}
	if opts.Tuning.Breaker.Open <= 0 {
		opts.Tuning.Breaker.Open = def.Breaker.Open
	}
	if opts.Tuning.AnswerDriftCapacity <= 0 {
		opts.Tuning.AnswerDriftCapacity = def.AnswerDriftCapacity
	}
	if opts.Tuning.FPSampleCapacity <= 0 {
		opts.Tuning.FPSampleCapacity = def.FPSampleCapacity
	}
	if opts.Stage1.Enabled == nil {
		// 指针语义：nil（配置里没写这一项）= 采用 M8 的默认策略（开启）。
		opts.Stage1.Enabled = DefaultStage1Options().Enabled
	}
	if opts.Stage1.IndexRefresh <= 0 {
		opts.Stage1.IndexRefresh = DefaultStage1Options().IndexRefresh
	}
	if opts.Stage1.PostingFanout <= 0 {
		opts.Stage1.PostingFanout = DefaultStage1Options().PostingFanout
	}
	if opts.Stage1.LocalBudget <= 0 {
		opts.Stage1.LocalBudget = DefaultStage1Options().LocalBudget
	}
	if opts.Stage1.IndexMaxEntries <= 0 {
		opts.Stage1.IndexMaxEntries = opts.MaxEntries
	}
	if opts.Stage1.RepeatMissCapacity <= 0 {
		opts.Stage1.RepeatMissCapacity = DefaultStage1Options().RepeatMissCapacity
	}
}
