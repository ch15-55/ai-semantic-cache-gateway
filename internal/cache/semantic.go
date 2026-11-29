// 模块边界声明
// 职责 L3 请求与结果、缓存状态和构造。
// 接口文档 docs/interfaces/cache.md

package cache

// This file implements the L3 ECHO-32 semantic cache.  It intentionally
// lives behind the exact-cache API: an L3 answer is considered only after an
// L1/L2 miss, and it is never allowed to weaken the exact cache's tenant or
// version isolation.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maas-smart-gateway/internal/cache/guardpolicy"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// SemanticInput deliberately contains the same isolation dimensions used by
// an exact key.  NormalizedMessages must be the output of NormalizeMessages.
type SemanticInput struct {
	// DeliveryContext is the enclosing HTTP request lifetime, independent of
	// the shorter lookup budget. It releases abandoned delivery reservations.
	DeliveryContext    context.Context
	TenantID           string
	Model              string
	ModelRevision      string
	NormalizedMessages []byte
	Parameters         GenerationParams
	// Extra carries every additional namespace fence used by L1/L2.  An L3
	// match must never cross a dimension that makes an exact-cache answer
	// incompatible (for example a model-context capability change).
	Extra map[string]string
	tags  *tagBinding
	// Diagnostic is populated only by the explicitly enabled loopback test observer.
	// A nil value keeps the production request path free of per-request trace work.
	Diagnostic *SemanticTrace
	// Observer opts into bounded scalar diagnostics without enabling text traces.
	Observer *SemanticObserver
	// Progress optionally publishes the actual local plan before stage 2 begins.
	Progress *SemanticLookupProgress
	// QueryBudget and SyncBudget can extend a bounded foreground lookup.
	// Zero inherits the configured budget. The caller deadline still applies.
	QueryBudget     time.Duration
	SyncBudget      time.Duration
	prepared        *semanticPreparedDialogue
	reuseFinalFence func() bool
}

// SemanticInputFromKeyInput preserves the exact cache's tenant/model/version
// and generation-constraint boundaries for an L3 operation.
func SemanticInputFromKeyInput(in KeyInput) SemanticInput {
	input := SemanticInput{
		TenantID:           in.TenantID,
		Model:              in.Model,
		ModelRevision:      in.ModelRevision,
		NormalizedMessages: append([]byte(nil), in.NormalizedMessages...),
		Parameters:         in.Parameters,
		Extra:              cloneStringMap(in.Extra),
		tags:               in.tags,
	}
	input.prepared = &semanticPreparedDialogue{digest: sha256.Sum256(input.NormalizedMessages), dialogue: semanticTexts(input.NormalizedMessages)}
	return input
}

// SemanticLookupResult is never an error for a failed semantic dependency:
// Failed and TimedOut are diagnostic only; callers must fall back to origin.
type SemanticLookupResult struct {
	sourceID string
	Hit      bool
	Entry    *Entry
	Layer    string
	Shadow   bool
	Score    float64
	Margin   float64
	Failed   bool
	TimedOut bool
	// DecisionComplete is observed only in CompleteLookup mode. False also
	// covers unobserved/skipped/failed work; it must not be counted as a MISS.
	DecisionComplete bool
	// Promoted 表示这次命中的是**精确层**（L1/L2），只是它是在 L3 查询之前
	// 由 M8 自己复检发现的（并发的回写、另一副本的回填）。调用方应按 Layer
	// 回放，并且**不得**把它记成语义命中。
	Promoted bool
	// Stage1 记录本次 L3 决策是否经过第一阶段（仅诊断用，不含任何原文）。
	Stage1             string
	Reason             string
	Observation        *SemanticObservation
	ambiguousWriteback *semanticAmbiguousWriteback
	closeNeighborMiss  bool
}

type semanticEntry struct {
	ID, TenantScope, ModelScope, RevisionScope, KnowledgeScope, ConstraintScope, ExtraScope string
	// PromptScope isolates entries by their system prompt.  The system prompt
	// is shared byte-for-byte by every request of one application, so scoring
	// it used to hand every candidate a constant 1.0; as a scope it still
	// prevents an answer produced under a different instruction from being
	// replayed, without inflating any score.
	PromptScope                 string
	tagRefs                     tagSet
	Question, Evidence, Session string
	// Proof from original fields; missing metadata is never known empty history.
	taskContextFree bool
	diagnostic      *SemanticTrace
	diagnosticPath  string
	// Instance-local proof capability, never trusted from vector-store payloads.
	guardedIntegerProof bool
	disableTaskAST      bool
	Slots               map[string]string
	Vector              []float64
	// DenseScore is populated by a remote vector store for a query result.
	// It is transient (never written back) and lets hybrid fusion preserve the
	// store's native similarity rank without requiring vectors in the payload.
	DenseScore                     float64
	Value                          []byte
	ContentType                    string
	Origin                         AnswerOrigin `json:",omitzero"`
	StoredAt, ExpiresAt            time.Time
	LifecycleOwner, LifecycleGroup string
	// Metadata readers hash the original session before dropping its text.
	// Only the stage1 builder uses this private context identity.
	indexSessionDigest [32]byte
}

// SemanticQuiesceSnapshot preserves Quiesce's channel/admitted counts. Drain's
// queued count includes all accepted profiles not yet admitted, even during the
// receive-to-admission gap. ProfileFailures is a monotonic profile-only total.
type SemanticQuiesceSnapshot struct {
	QueuedTasks     int
	ActiveWork      int
	ProfileFailures int64
}

type semanticCache struct {
	lifecycle   *semanticLifecycle
	queryMemo   *semanticQueryMemo
	answerGuard semanticAnswerGuardCounters
	rpc         semanticRPCCounters
	opts        SemanticOptions
	store       semanticStore
	tags        *tagRuntime
	queue       chan semanticTask

	quiesceMu         sync.Mutex
	quiesceCh         chan struct{}
	quiescing         bool
	draining          bool
	activeWork        int
	poppedPending     int
	pendingProfiles   int // Accepted but not started; includes the receive-to-admission gap.
	profileFailures   atomic.Int64
	profileGeneration atomic.Uint64
	profileGate       sync.Mutex // Linearizes publication with Reset even without lifecycle.

	pendingProfileKeys   map[[sha256.Size]byte]*semanticPendingProfile // Protected by quiesceMu; queued work only.
	latestPendingProfile *semanticPendingProfile                       // Only adjacent enqueues merge; preserves A/B/A order across rewrites.
	coalescedProfiles    atomic.Int64

	lookups, hits, shadows, wouldHits, stores, dropped, failures, timeouts atomic.Int64
	rejections                                                             semanticRejections
	latencyMu                                                              sync.Mutex
	latencyMS                                                              []int64 // bounded samples for /debug/cache P95 diagnosis
	latencyNext                                                            int

	// ---- L3 两阶段改造新增状态（2026-09-26）----
	//
	// index 是第一阶段（纯本地候选规划）的索引；sem 是第二阶段的有界并发闸门；
	// breaker 是依赖故障时的快速降级；drift 是「回放答案 ≠ 回源答案」的自证信号。
	// 四者都只在 L3 启用时创建，未启用时不占任何资源。
	index                   *semanticIndex
	sem                     chan struct{}
	vectorSem               chan struct{}
	stage2LastActivity      atomic.Int64
	dependencyContinuations atomic.Int32
	workflowAdmission       semanticWorkflowAdmission
	completeWorkflowOnce    sync.Once
	completeWorkflows       chan struct{}
	completeWorkflowMu      sync.Mutex
	completeWorkflowCalls   map[*semanticCompleteWorkflow]struct{}
	completeWorkflowPauses  int
	completeWorkflowClosed  bool
	slotObservations        semanticSlotObservations
	breaker                 semanticBreaker
	rerankBreaker           semanticRerankBreaker
	poolMetrics             *semanticPoolMetrics
	drift                   *answerDrift
	skips                   semanticSkips
	stage                   semanticStageStats
	falsePositives          atomic.Int64
	answerDrift             atomic.Int64
	fpMu                    sync.Mutex
	fpSamples               []SemanticSample
	// repeatMiss 是「刚判过不命中」的负缓存（默认关闭，见 Stage1Options）。
	repeatMu    sync.Mutex
	repeatUntil map[string]semanticRepeatMiss

	// embedMemo 记住最近问过的句子对应的向量。请求路径为了检索已经算过一次，
	// 异步 profile 紧接着又要为**同一句话**再算一次——两次输入逐字相同、模型相同，
	// 结果必然相同，第二次纯属重复占用 embedding 服务。容量取
	// ProfileQueueCapacity：memo 需要服务的最大对象数就是可能同时待处理的 profile
	// 数，不引入新的可调参数。
	embedMu            sync.Mutex
	profileMemoStats   semanticMemoCounters
	embedMemo          map[string][]float64
	embedOrder         []string
	rerankMemo         semanticRerankMemo
	rerankSlots        chan struct{}
	rerankQueue        chan struct{}
	rerankSem          chan struct{}
	rerankWaiters      atomic.Int32
	embeddingFlights   semanticEmbeddingFlights
	lookupEmbeddings   atomic.Int64
	profileEmbedding   chan struct{}
	profileEmbedMu     sync.Mutex
	cancelProfileEmbed context.CancelCauseFunc
	profileLookups     atomic.Int32
	profileLookupIdle  chan struct{}
	searchFlights      semanticSearchFlights
	cacheVectors       semanticCacheVectors
	reuseShadow        *semanticReuseShadow
	reuseGeneration    atomic.Uint64
}

// semanticLoader 是向量库的**可选**能力：把已有条目的元数据（不含向量、不含答案）
// 读回来，供第一阶段的本地索引在启动期与周期刷新时使用。
//
// 刻意做成可选接口而不是改 semanticStore：现有实现（内存驱动、测试替身）不实现它
// 也不会编译失败，第一阶段会持续升级到第二阶段——**保守方向**，不会因为缺少
// 载入能力而开始否决请求。
type semanticLoader interface {
	Load(ctx context.Context, limit int) ([]semanticEntry, error)
}

// semanticNarrower 是向量库的另一个可选能力：只在第一阶段给出的候选 id 集合内检索。
// 未实现时退回全量检索 + 本地后置收窄，语义等价（不会更差），只是少省一点。
type semanticNarrower interface {
	SearchWithin(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error)
}

// Terminal L3 rejection reasons.  They are counters, not metric labels: the
// metric namespace belongs to M2, so M8 keeps the breakdown inside its own
// Stats() and never registers a new metric name or label value.
//
// slot_conflict / missing_slot / negation_conflict are deliberately separate.
// They point at different problems: a *value* conflict means the corpus or the
// question really differs, a *missing* slot means one side simply did not say
// it (a recall-vs-safety口径 decision), and a *negation* conflict means the two
// sentences assert opposite polarities.  Folding them into one counter hides
// which of the three is costing recall.
const (
	semanticReasonNoCandidates = iota
	semanticReasonFenceConflict
	semanticReasonSlotConflict
	semanticReasonMissingSlot
	semanticReasonNegationConflict
	semanticReasonTargetMismatch
	semanticReasonLowScore
	semanticReasonLowMargin
	semanticReasonTimeout
	semanticReasonDependency
	// 第一阶段（本地候选规划）的两个终结原因。它们与上面十项并列，因为对调用方
	// 而言「这一问为什么没有 L3 命中」是同一类事实；但必须能看出是**本地判掉的**
	// 还是**联网判掉的**——前者零成本，后者已经付过 embedding、检索与重排。
	semanticReasonNoFenceEntries
	semanticReasonNoKeyOverlap
	semanticReasonCount
)

var semanticReasonNames = [semanticReasonCount]string{
	"no_candidates",
	"fence_conflict",
	"slot_conflict",
	"missing_slot",
	"negation_conflict",
	"target_mismatch",
	"low_score",
	"low_margin",
	"timeout",
	"dependency_error",
	"stage1_no_fence_entries",
	"stage1_no_key_overlap",
}

// semanticRejections counts why L3 declined to replay an answer.  Fixed-size
// atomics keep it allocation-free on the request path.
type semanticRejections [semanticReasonCount]atomic.Int64

func (r *semanticRejections) add(reason int) {
	if r == nil || reason < 0 || reason >= semanticReasonCount {
		return
	}
	r[reason].Add(1)
}

func (r *semanticRejections) snapshot() map[string]int64 {
	out := make(map[string]int64, semanticReasonCount)
	if r == nil {
		return out
	}
	for i, name := range semanticReasonNames {
		out[name] = r[i].Load()
	}
	return out
}

func newSemanticCache(opts SemanticOptions) (*semanticCache, error) {
	if !opts.GuardMode.Valid() || opts.GuardMode.Effective() != guardpolicy.Full && !opts.Reranker.Equivalence ||
		opts.DomainPolicy != nil && opts.GuardMode.Effective() != guardpolicy.Full {
		return nil, errors.New("invalid semantic guard mode or domain policy")
	}
	if t := opts.MaxTemperature; t != nil {
		if !(*t >= 0 && *t <= 1) {
			return nil, errors.New("invalid L3 temperature cutoff")
		}
		limit := *t
		opts.MaxTemperature = &limit
	}
	if opts.Reranker.Equivalence {
		if opts.FastAcceptCosine != 0 {
			return nil, errors.New("semantic equivalence requires fast acceptance disabled")
		}
		opts.Score.minDense = opts.MinCosine
	}
	if opts.FastAcceptCosine != 0 {
		if !opts.fastAcceptEnabled() {
			return nil, errors.New("invalid L3 fast acceptance cutoff or missing request guard")
		}
		opts.Score.minDense = opts.MinCosine
	}
	if opts.CompleteLookupMaxWorkflows < 0 {
		return nil, errors.New("complete_lookup_max_workflows must be nonnegative")
	}
	if err := opts.AnswerGuard.validate(opts); err != nil {
		return nil, err
	}
	if !semanticReuseModeValid(opts.ReuseShadow.Mode) {
		return nil, errors.New("semantic reuse mode is invalid")
	}
	if opts.ReuseShadow.Mode == "enforce" && (!opts.ReuseShadow.Enabled || !opts.Enabled || opts.Mode != "enforce") {
		return nil, errors.New("semantic reuse enforce requires enabled L3 enforce")
	}
	if !opts.Enabled && opts.ReuseShadow.Enabled {
		return nil, errors.New("semantic reuse shadow requires enabled L3")
	}
	remoteVector := opts.VectorStore.Driver == "qdrant" || opts.VectorStore.Driver == "redis_stack"
	if opts.VectorStore.HNSWEF < 0 || opts.VectorStore.HNSWEF > 0 && !remoteVector {
		return nil, errors.New("hnsw_ef 必须非负且仅支持远端向量索引")
	}
	if timeout := opts.VectorStore.SearchTimeout; timeout < 0 || timeout > 0 &&
		(opts.VectorStore.Driver != "redis_stack" || opts.QueryBudget > 0 && timeout >= opts.QueryBudget) {
		return nil, errors.New("semantic vector timeout requires Redis Stack and must be shorter than the query budget")
	}
	if opts.VectorStore.ScrollPageSize < 0 || (opts.VectorStore.ScrollPageSize > 0 && opts.VectorStore.Driver != "qdrant") {
		return nil, errors.New("invalid semantic vector scroll page size")
	}
	for _, limit := range []int64{opts.Embedding.MaxResponseBytes, opts.Reranker.MaxResponseBytes, opts.VectorStore.MaxResponseBytes} {
		if _, err := semanticResponseLimit(limit); err != nil {
			return nil, err
		}
	}
	if !opts.Enabled {
		return nil, nil
	}
	if opts.Mode != "shadow" && opts.Mode != "enforce" {
		return nil, fmt.Errorf("L3 mode 非法: %q", opts.Mode)
	}
	if opts.KnowledgeRevision == "" || opts.ContextWindowTokens <= 0 || opts.ChunkTokens <= 0 || opts.ChunkOverlapTokens < 0 || opts.ChunkOverlapTokens >= opts.ChunkTokens || opts.MaxEntries <= 0 || opts.TTL <= 0 || opts.QueryBudget <= 0 || opts.ProfileQueueCapacity <= 0 {
		return nil, errors.New("L3 配置不完整")
	}
	if (opts.Embedding.Endpoint == "" && len(opts.Embedding.Endpoints) == 0) || opts.Embedding.Model == "" ||
		(opts.Reranker.Endpoint == "" && len(opts.Reranker.Endpoints) == 0) || opts.Reranker.Model == "" {
		return nil, errors.New("L3 embedding/reranker 配置不完整")
	}
	if opts.Embedding.Timeout <= 0 || opts.Reranker.Timeout <= 0 {
		return nil, errors.New("L3 服务超时必须为正数")
	}
	if opts.VectorStore.Driver != "memory" && !remoteVector {
		return nil, fmt.Errorf("未知 L3 vector store: %q", opts.VectorStore.Driver)
	}
	if remoteVector && (opts.VectorStore.Address == "" || opts.VectorStore.Collection == "") {
		return nil, errors.New("qdrant address/collection 不能为空")
	}
	if opts.VectorStore.SearchConcurrency < 0 || opts.VectorStore.SearchConcurrency > 0 && !remoteVector {
		return nil, errors.New("独立向量检索并发必须非负且仅支持 qdrant")
	}
	if opts.DenseCandidates <= 0 || opts.SparseCandidates < 0 || opts.FusedCandidates <= 0 || opts.RerankCandidates <= 0 {
		return nil, errors.New("L3 dense/fused/rerank 候选数必须为正数，sparse 候选数必须非负")
	}
	if opts.FusedCandidates > opts.DenseCandidates+opts.SparseCandidates || opts.RerankCandidates > opts.FusedCandidates {
		return nil, errors.New("L3 候选数关系非法")
	}
	if opts.ShadowSampleRatio < 0 || opts.ShadowSampleRatio > 1 {
		return nil, errors.New("L3 shadow sample ratio 非法")
	}
	if n := opts.ProfileEmbeddingBatchSize; n < 0 || n > 4 ||
		n > 1 && (opts.VectorStore.Driver != "redis_stack" || !opts.Stage1.FenceOnly) {
		return nil, errors.New("invalid semantic profile embedding batch size")
	}
	if d := opts.Reranker.MinRPCBudget; d < 0 || d > 0 && (d > opts.Reranker.Timeout || d >= opts.QueryBudget) {
		return nil, errors.New("semantic reranker minimum RPC budget exceeds the service or query budget")
	}
	if d := opts.Reranker.MaxQueueWait; d < 0 || d > 0 &&
		(d >= opts.QueryBudget || d > opts.QueryBudget-opts.Reranker.MinRPCBudget) {
		return nil, errors.New("semantic reranker queue wait exceeds the rerank admission budget")
	}
	if opts.MaxPromptTokens < 0 {
		return nil, errors.New("semantic max prompt tokens must be nonnegative")
	}
	if opts.MaxQuestionBytes < 0 || opts.MaxQuestionBytes > maxEquivalencePairBytes {
		return nil, errors.New("semantic max question bytes must be in [0,3000]")
	}
	if n, d := opts.LongPromptTokens, opts.LongPromptQueryBudget; n < 0 || d < 0 ||
		(n == 0) != (d == 0) || d > opts.QueryBudget {
		return nil, errors.New("invalid semantic long prompt budget")
	}
	for _, d := range []time.Duration{opts.Embedding.MaxProbeLatency, opts.Reranker.MaxProbeLatency} {
		if d < 0 || opts.StartupProbe > 0 && d > opts.StartupProbe {
			return nil, errors.New("invalid semantic dependency startup probe latency")
		}
	}
	if n := opts.Reranker.MaxConcurrentDocuments; n < 0 || n > 32767 || n > 0 && n < opts.RerankCandidates {
		return nil, errors.New("invalid semantic reranker document concurrency")
	}
	weights := opts.Score.Question + opts.Score.Evidence + opts.Score.Session + opts.Score.Slots
	if math.IsNaN(weights) || math.IsInf(weights, 0) || math.Abs(weights-1) > 1e-9 ||
		opts.Score.Question < 0 || opts.Score.Evidence < 0 || opts.Score.Session < 0 || opts.Score.Slots < 0 ||
		opts.Score.Threshold <= 0 || opts.Score.Threshold > 1 || opts.Score.Margin <= 0 || opts.Score.Margin > 1 {
		return nil, errors.New("L3 证据评分配置非法")
	}
	if opts.Mode == "enforce" && !remoteVector {
		return nil, errors.New("L3 enforce requires a remote vector store")
	}
	normalizeSemanticTuning(&opts)
	opts.Stage1.disableTaskAST = opts.DisableTaskAST

	var poolMetrics *semanticPoolMetrics
	var err error
	if len(opts.Embedding.Endpoints)+len(opts.Reranker.Endpoints) > 0 {
		poolMetrics = newSemanticPoolMetrics()
		opts.Embedding.pool, err = newSemanticPool("embedding", opts.Embedding, opts.Tuning.Breaker, poolMetrics)
		if err != nil {
			return nil, err
		}
		opts.Reranker.pool, err = newSemanticPool("reranker", opts.Reranker, opts.Tuning.Breaker, poolMetrics)
		if err != nil {
			return nil, err
		}
	}
	if opts.Reranker.Equivalence {
		ceiling := min(16, opts.Tuning.MaxConcurrentQueries)
		if documents := opts.Reranker.MaxConcurrentDocuments; documents > 0 {
			ceiling = min(ceiling, documents)
		}
		if pool := opts.Reranker.pool; pool != nil {
			for i := range pool.nodes {
				pool.nodes[i].adaptive = newSemanticRerankAIMD(ceiling, opts.Reranker.Timeout)
			}
		} else {
			opts.Reranker.adaptive = &semanticRerankLimiter{controller: newSemanticRerankAIMD(ceiling, opts.Reranker.Timeout)}
		}
	}
	var store semanticStore
	switch opts.VectorStore.Driver {
	case "qdrant":
		store = newQdrantSemanticStore(opts.VectorStore, opts.QueryBudget)
	case "redis_stack":
		store, err = newRedisSemanticStore(opts)
		if err != nil {
			return nil, err
		}
	default:
		store = newSemanticMemoryStore(opts.MaxEntries)
	}
	s := &semanticCache{
		opts:             opts,
		poolMetrics:      poolMetrics,
		store:            store,
		queue:            make(chan semanticTask, opts.ProfileQueueCapacity),
		index:            newSemanticIndex(opts.Stage1, opts.AnswerGuard.Enabled),
		sem:              make(chan struct{}, opts.Tuning.MaxConcurrentQueries),
		drift:            newAnswerDrift(opts.Tuning.AnswerDriftCapacity),
		embedMemo:        make(map[string][]float64),
		profileEmbedding: make(chan struct{}, 1),
		fpSamples:        make([]SemanticSample, 0, opts.Tuning.FPSampleCapacity),
	}
	if opts.ProfileEmbeddingBatchSize > 1 {
		s.profileLookupIdle = make(chan struct{}, 1)
	}
	if n := opts.Reranker.MaxConcurrentDocuments; n > 0 {
		s.rerankSlots = make(chan struct{}, n)
		s.rerankQueue = make(chan struct{}, 1)
	} else if opts.VectorStore.Driver == "redis_stack" {
		s.rerankSem = make(chan struct{}, opts.Tuning.MaxConcurrentQueries)
	}
	if opts.CompleteLookup {
		s.initCompleteWorkflows()
	}
	if opts.VectorStore.SearchConcurrency > 0 {
		s.vectorSem = make(chan struct{}, opts.VectorStore.SearchConcurrency)
	}
	if opts.Stage1.RepeatMissTTL > 0 {
		s.repeatUntil = make(map[string]semanticRepeatMiss)
	}
	s.reuseShadow, err = newSemanticReuseShadow(opts.ReuseShadow, opts.Tuning.FPSampleCapacity)
	if err != nil {
		return nil, err
	}
	s.lifecycle, err = newSemanticLifecycle(opts, store)
	if err != nil {
		return nil, err
	}
	if opts.QueryMemo.Enabled {
		s.queryMemo = &semanticQueryMemo{}
	}
	return s, nil
}
