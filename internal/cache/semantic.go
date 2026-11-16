package cache

// This file implements the L3 ECHO-32 semantic cache.  It intentionally
// lives behind the exact-cache API: an L3 answer is considered only after an
// L1/L2 miss, and it is never allowed to weaken the exact cache's tenant or
// version isolation.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"
)

// SemanticOptions is the M8-side representation of cache.l3.  M12 maps the
// M0 configuration contract to this type so M8 does not import M0.
type SemanticOptions struct {
	Eviction            SemanticEvictionOptions
	QueryMemo           SemanticQueryMemoOptions
	AnswerGuard         SemanticAnswerGuardOptions
	Enabled             bool
	Mode                string // shadow or enforce
	KnowledgeRevision   string
	ContextWindowTokens int
	ChunkTokens         int
	ChunkOverlapTokens  int
	DenseCandidates     int
	SparseCandidates    int
	FusedCandidates     int
	RerankCandidates    int
	QueryBudget         time.Duration
	// SyncBudget is an optional ceiling for the whole synchronous lookup.
	// Zero leaves query_budget behavior unchanged. It is not a tuned optimum.
	SyncBudget           time.Duration
	ProfileQueueCapacity int
	MaxEntries           int
	TTL                  time.Duration
	ShadowSampleRatio    float64
	Score                SemanticScoreOptions
	Embedding            SemanticServiceOptions
	Reranker             SemanticServiceOptions
	VectorStore          SemanticVectorStoreOptions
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

	// SuppressAmbiguousWriteback skips new profiles only for an explicitly
	// supplied, input-bound final enforce low-margin MISS. False preserves learning.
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
}

type SemanticServiceOptions struct {
	Endpoint         string
	Model            string
	APIKey           string
	Timeout          time.Duration
	MaxResponseBytes int64
}

type SemanticVectorStoreOptions struct {
	ScrollPageSize                      int
	Driver, Address, Collection, APIKey string
	SearchConcurrency                   int
	HNSWEF                              int
	MaxResponseBytes                    int64
}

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
	// Diagnostic is populated only by the explicitly enabled loopback test observer.
	// A nil value keeps the production request path free of per-request trace work.
	Diagnostic *SemanticTrace
	// Observer opts into bounded scalar diagnostics without enabling text traces.
	Observer *SemanticObserver
	// Progress optionally publishes the actual local plan before stage 2 begins.
	Progress        *SemanticLookupProgress
	prepared        *semanticPreparedDialogue
	reuseFinalFence func() bool
}

type semanticPreparedDialogue struct {
	digest   [sha256.Size]byte
	dialogue semanticDialogue
}

// SemanticTrace is a request-local, opt-in L3 decision record. Values are
// restricted to test namespaces by the M11 observer and never include vectors.
type SemanticTrace struct {
	Stages []map[string]any `json:"stages"`
}

func (t *SemanticTrace) Add(stage string, fields map[string]any) {
	if t == nil {
		return
	}
	if len(t.Stages) >= semanticDiagnosticWireLimit {
		if len(t.Stages) > 0 { t.Stages[len(t.Stages)-1]["truncated"] = true }; return
	}
	event := map[string]any{"stage": stage, "diagnostic_version": 2}
	for k, v := range semanticDiagnosticFields(fields) {
		event[k] = v
	}
	t.Stages = append(t.Stages, event)
}

func semanticEvidenceScopes(e semanticEntry) map[string]string {
	return map[string]string{"tenant_scope": e.TenantScope, "model_scope": e.ModelScope, "revision_scope": e.RevisionScope, "knowledge_scope": e.KnowledgeScope, "constraint_scope": e.ConstraintScope, "extra_scope": e.ExtraScope, "prompt_scope": e.PromptScope}
}

func semanticEvidenceHash(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

func semanticEvidenceTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UnixNano()
}

// This observes the entry actually selected by the existing decision. It does
// not recheck eligibility or modify an ID, fence, answer, or query result.
func recordSemanticSourceSelected(trace *SemanticTrace, query, selected semanticEntry) {
	if trace == nil {
		return
	}
	observed := time.Now()
	var sessionDigest any
	sessionObserved := query.Session != "" && selected.Session != ""
	if sessionObserved {
		sessionDigest = semanticEvidenceHash([]byte(selected.Session))
	}
	var unexpired any
	if !selected.ExpiresAt.IsZero() {
		unexpired = selected.ExpiresAt.After(observed)
	}
	trace.Add("source_selected", map[string]any{
		"actual_point_id": selected.ID, "value_sha256": semanticEvidenceHash(selected.Value), "value_bytes": len(selected.Value),
		"stored_at_unix_ns": semanticEvidenceTime(selected.StoredAt), "expires_at_unix_ns": semanticEvidenceTime(selected.ExpiresAt),
		"query_scopes": semanticEvidenceScopes(query), "selected_scopes": semanticEvidenceScopes(selected),
		"snapshot_check_unix_ns": observed.UnixNano(), "unexpired_at_snapshot": unexpired,
		"eligibility_check_time_observed": false, "eligibility_checked_at_unix_ns": nil,
		"selected_session_observed": sessionObserved, "selected_session_sha256": sessionDigest,
		"session_observation_note": "decoded nonempty session only; an empty/omitted payload field is not inferred",
	})
}

func (s *semanticCache) profileEnqueueEvidence(in SemanticInput, value []byte) map[string]any {
	if in.Diagnostic == nil {
		return nil
	}
	observed := time.Now()
	input := semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, s.opts.AnswerGuard.Enabled)
	return map[string]any{"full_value_sha256": semanticEvidenceHash(value), "value_bytes": len(value),
		"value_available_before_queue_unix_ns": observed.UnixNano(), "queue_input_scopes": semanticEvidenceScopes(input),
		"scope_provenance": "submitted input via existing semanticEntryFrom; not a persisted profile",
		"accepted":         nil, "persisted": nil, "visible": nil, "actual_point_id": nil}
}

func recordSemanticProfileEnqueue(trace *SemanticTrace, evidence map[string]any, accepted bool) {
	if trace == nil || evidence == nil {
		return
	}
	evidence["accepted"] = accepted
	evidence["queue_result_observed_unix_ns"] = time.Now().UnixNano()
	evidence = semanticDiagnosticFields(evidence)
	// M11 already holds a slice view from LookupSemantic. Update an existing
	// request-local map so the later synchronous Store observation is visible
	// without changing that view's length. Background workers never write here.
	for i := len(trace.Stages) - 1; i >= 0; i-- {
		if trace.Stages[i]["stage"] == "final" {
			trace.Stages[i]["profile_enqueue"] = evidence
			return
		}
	}
	if len(trace.Stages) > 0 && trace.Stages[len(trace.Stages)-1] != nil {
		trace.Stages[len(trace.Stages)-1]["profile_enqueue"] = evidence
		return
	}
	trace.Add("profile_enqueue", evidence)
}

func stage1VerdictName(v stage1Verdict) string {
	switch v {
	case stage1DefiniteMiss:
		return "reject"
	case stage1Candidates:
		return "candidates"
	default:
		return "escalate"
	}
}

func remainingContext(ctx context.Context) time.Duration {
	if d, ok := ctx.Deadline(); ok {
		return time.Until(d)
	}
	return 0
}

func safeSemanticError(err error) string {
	if isSemanticTimeout(err) {
		return "deadline_exceeded"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "dependency_error"
}

func isSemanticTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

func vectorDigest(v []float64) string {
	h := sha256.New()
	var b [8]byte
	for _, f := range v {
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
		_, _ = h.Write(b[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func semanticCandidateTrace(q semanticEntry, items []semanticEntry) []map[string]any {
	out := make([]map[string]any, 0, len(items))
	for _, e := range items {
		out = append(out, map[string]any{"id": e.ID, "dense_score": e.DenseScore, "expires_at": e.ExpiresAt.UTC().Format(time.RFC3339Nano), "scope": map[string]any{"tenant": map[string]any{"query": q.TenantScope, "profile": e.TenantScope, "match": q.TenantScope == e.TenantScope}, "model": map[string]any{"query": q.ModelScope, "profile": e.ModelScope, "match": q.ModelScope == e.ModelScope}, "revision": map[string]any{"query": q.RevisionScope, "profile": e.RevisionScope, "match": q.RevisionScope == e.RevisionScope}, "knowledge": map[string]any{"query": q.KnowledgeScope, "profile": e.KnowledgeScope, "match": q.KnowledgeScope == e.KnowledgeScope}, "constraint": map[string]any{"query": q.ConstraintScope, "profile": e.ConstraintScope, "match": q.ConstraintScope == e.ConstraintScope}, "extra": map[string]any{"query": q.ExtraScope, "profile": e.ExtraScope, "match": q.ExtraScope == e.ExtraScope}, "system_prompt": map[string]any{"query": q.PromptScope, "profile": e.PromptScope, "match": q.PromptScope == e.PromptScope}}, "slots": e.Slots})
	}
	return out
}

func semanticScoreTrace(c []semanticCandidate) []map[string]any {
	out := make([]map[string]any, 0, len(c))
	for _, x := range c {
		out = append(out, map[string]any{"id": x.entry.ID, "semantic": x.semantic, "rerank": x.rerank, "fused": x.score, "rerank_raw": x.logit})
	}
	return out
}

func semanticSlotTrace(q semanticEntry, c []semanticCandidate) []map[string]any {
	out := make([]map[string]any, 0, len(c))
	for _, x := range c {
		mismatch := semanticSlotMismatch(q.Slots, x.entry.Slots)
		reason := "match"
		switch mismatch {
		case semanticSlotValueConflict:
			reason = "value_conflict"
		case semanticSlotMissing:
			reason = "one_sided_missing"
		case semanticSlotNegationConflict:
			reason = "negation_conflict"
		}
		out = append(out, map[string]any{"id": x.entry.ID, "profile_slots": x.entry.Slots, "match": mismatch == semanticSlotMatch, "reason": reason})
	}
	return out
}

func semanticSecondID(c []semanticCandidate) string {
	if len(c) < 2 {
		return ""
	}
	return c[1].entry.ID
}

func semanticDecisionReason(best semanticCandidate, margin float64, opts SemanticScoreOptions, targetMismatch bool) string {
	if targetMismatch {
		return "target_mismatch"
	}
	// Negated `>=` rather than `<`, so a non-finite score resolves to
	// low_score.  With `<`, NaN fails both sides of a healthy comparison and
	// control falls through to "accepted" — reporting the exact opposite of
	// what the caller's acceptance gate (best.semantic >= Threshold) decided.
	if !(best.semantic >= opts.Threshold) || !(best.rerank >= opts.Threshold) {
		return "low_score"
	}
	if margin < opts.Margin {
		return "low_margin"
	}
	return "accepted"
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
	// Promoted 表示这次命中的是**精确层**（L1/L2），只是它是在 L3 查询之前
	// 由 M8 自己复检发现的（并发的回写、另一副本的回填）。调用方应按 Layer
	// 回放，并且**不得**把它记成语义命中。
	Promoted bool
	// Stage1 记录本次 L3 决策是否经过第一阶段（仅诊断用，不含任何原文）。
	Stage1             string
	Reason             string
	Observation        *SemanticObservation
	ambiguousWriteback *semanticAmbiguousWriteback
}

// Immutable, request-local proof issued only by the final public lookup path.
// It is not a cache-key blacklist and is independent of optional diagnostics.
type semanticAmbiguousWriteback struct {
	owner *semanticCache
	input [sha256.Size]byte
}

func semanticWritebackFingerprint(in SemanticInput) ([sha256.Size]byte, bool) {
	raw, err := json.Marshal(struct {
		TenantID, Model, ModelRevision string
		NormalizedMessages             []byte
		Parameters                     GenerationParams
		Extra                          map[string]string
	}{in.TenantID, in.Model, in.ModelRevision, in.NormalizedMessages, in.Parameters, in.Extra})
	if err != nil {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256(raw), true
}

func semanticAmbiguousMiss(result SemanticLookupResult) bool {
	return !result.Hit && !result.Shadow && !result.Failed && !result.TimedOut && !result.Promoted && result.Reason == "low_margin"
}

func (s *semanticCache) bindAmbiguousWriteback(in SemanticInput, result SemanticLookupResult) SemanticLookupResult {
	if !s.opts.SuppressAmbiguousWriteback || s.opts.Mode != "enforce" || !semanticAmbiguousMiss(result) {
		return result
	}
	if fingerprint, ok := semanticWritebackFingerprint(in); ok {
		result.ambiguousWriteback = &semanticAmbiguousWriteback{owner: s, input: fingerprint}
	}
	return result
}

func (s *semanticCache) suppressAmbiguousWriteback(in SemanticInput, decisions []SemanticLookupResult) bool {
	if !s.opts.SuppressAmbiguousWriteback || s.opts.Mode != "enforce" || len(decisions) != 1 {
		return false
	}
	result := decisions[0]
	bound := result.ambiguousWriteback
	if bound == nil || bound.owner != s || !semanticAmbiguousMiss(result) {
		return false
	}
	fingerprint, ok := semanticWritebackFingerprint(in)
	return ok && fingerprint == bound.input
}

type semanticEntry struct {
	ID, TenantScope, ModelScope, RevisionScope, KnowledgeScope, ConstraintScope, ExtraScope string
	// PromptScope isolates entries by their system prompt.  The system prompt
	// is shared byte-for-byte by every request of one application, so scoring
	// it used to hand every candidate a constant 1.0; as a scope it still
	// prevents an answer produced under a different instruction from being
	// replayed, without inflating any score.
	PromptScope                 string
	Question, Evidence, Session string
	// Proof from original fields; missing metadata is never known empty history.
	taskContextFree bool
	diagnostic *SemanticTrace
	diagnosticPath string
	// Instance-local proof capability, never trusted from vector-store payloads.
	guardedIntegerProof bool
	Slots               map[string]string
	Vector              []float64
	// DenseScore is populated by a remote vector store for a query result.
	// It is transient (never written back) and lets hybrid fusion preserve the
	// store's native similarity rank without requiring vectors in the payload.
	DenseScore                     float64
	Value                          []byte
	ContentType                    string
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
	latestPendingProfile *semanticPendingProfile                      // Only adjacent enqueues merge; preserves A/B/A order across rewrites.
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
	slotObservations        semanticSlotObservations
	breaker                 semanticBreaker
	drift                   *answerDrift
	skips                   semanticSkips
	stage                   semanticStageStats
	falsePositives          atomic.Int64
	answerDrift             atomic.Int64
	fpMu                    sync.Mutex
	fpSamples               []SemanticSample
	// repeatMiss 是「刚判过不命中」的负缓存（默认关闭，见 Stage1Options）。
	repeatMu    sync.Mutex
	repeatUntil map[string]time.Time

	// embedMemo 记住最近问过的句子对应的向量。请求路径为了检索已经算过一次，
	// 异步 profile 紧接着又要为**同一句话**再算一次——两次输入逐字相同、模型相同，
	// 结果必然相同，第二次纯属重复占用 embedding 服务。容量取
	// ProfileQueueCapacity：memo 需要服务的最大对象数就是可能同时待处理的 profile
	// 数，不引入新的可调参数。
	embedMu          sync.Mutex
	profileMemoStats semanticMemoCounters
	embedMemo        map[string][]float64
	embedOrder       []string
	rerankMemo       semanticRerankMemo
	embeddingFlights semanticEmbeddingFlights
	searchFlights    semanticSearchFlights
	cacheVectors     semanticCacheVectors
	reuseShadow      *semanticReuseShadow
	reuseGeneration  atomic.Uint64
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

type semanticTask struct {
	in          SemanticInput
	value       []byte
	contentType string
	generation  uint64
	pending     *semanticPendingProfile
}

type semanticStore interface {
	Search(context.Context, semanticEntry, []float64, int) (semanticSearchOutcome, error)
	Put(context.Context, semanticEntry) error
	Probe(context.Context, []float64) error
	PurgeExpired(time.Time) int
	Reset()
}

// semanticSearchOutcome carries the candidates plus the reasons a stored point
// was discarded locally.  Qdrant already filters server-side, but M8 rechecks
// every fence locally; counting those rechecks is what turns "no candidates"
// into an actionable diagnosis.
type semanticSearchOutcome struct {
	Items           []semanticEntry
	FenceRejected   int
	ExpiredRejected int
}

// semanticMemoryStore is intentionally bounded.  It is used for local shadow
// evaluation and tests; enforce configurations are rejected by M0 when they
// select it, but keeping the implementation complete makes shadow useful
// without a Qdrant installation.
type semanticMemoryStore struct {
	mu    sync.Mutex
	max   int
	items map[string]semanticEntry
}

func newSemanticMemoryStore(max int) *semanticMemoryStore {
	return &semanticMemoryStore{max: max, items: make(map[string]semanticEntry)}
}

func (s *semanticMemoryStore) Search(_ context.Context, q semanticEntry, _ []float64, limit int) (semanticSearchOutcome, error) {
	return s.search(q, limit, nil)
}

// SearchWithin 只在给定 id 集合内检索（第一阶段的候选收窄）。
func (s *semanticMemoryStore) SearchWithin(_ context.Context, q semanticEntry, _ []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	if len(ids) == 0 {
		return s.search(q, limit, nil)
	}
	allow := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		allow[id] = struct{}{}
	}
	return s.search(q, limit, allow)
}

func (s *semanticMemoryStore) search(q semanticEntry, limit int, allow map[string]struct{}) (semanticSearchOutcome, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := semanticSearchOutcome{Items: make([]semanticEntry, 0, limit)}
	var diagnosticRows []map[string]any
	diagnosticReturned := 0
	for id, e := range s.items {
		if q.diagnostic != nil && (allow == nil || func() bool { _, ok := allow[id]; return ok }()) { diagnosticReturned++; if len(diagnosticRows) < semanticDiagnosticWireLimit { row := semanticDiagnosticCandidate(q, e, id, 0, true, now); row["profile_payload_sha256"] = semanticDiagnosticDigest(e); row["vector_digest_known"] = len(e.Vector) > 0; diagnosticRows = append(diagnosticRows, row) } }
		if !e.ExpiresAt.After(now) {
			delete(s.items, id)
			out.ExpiredRejected++
			continue
		}
		if allow != nil {
			if _, ok := allow[id]; !ok {
				continue
			}
		}
		if !sameSemanticFence(q, e) {
			out.FenceRejected++
			continue
		}
		out.Items = append(out.Items, cloneSemanticEntry(e))
	}
	semanticDiagnosticSearch(q, diagnosticRows, diagnosticReturned, "memory_iteration_not_ANN_rank", now)
	return out, nil
}

// Load 把已有条目的元数据交给第一阶段的本地索引。它只读内存里的既有条目，
// 顺序不确定（map 迭代），因此调用方不得依赖顺序。
func (s *semanticMemoryStore) Load(_ context.Context, limit int) ([]semanticEntry, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]semanticEntry, 0, len(s.items))
	for _, e := range s.items {
		if !e.ExpiresAt.After(now) {
			continue
		}
		out = append(out, cloneSemanticEntry(e))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}
func (s *semanticMemoryStore) Put(_ context.Context, e semanticEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[e.ID]; !ok && len(s.items) >= s.max {
		var oldest string
		var at time.Time
		for id, item := range s.items {
			if oldest == "" || item.StoredAt.Before(at) {
				oldest, at = id, item.StoredAt
			}
		}
		delete(s.items, oldest)
	}
	s.items[e.ID] = cloneSemanticEntry(e)
	return nil
}
func (s *semanticMemoryStore) Probe(context.Context, []float64) error { return nil }
func (s *semanticMemoryStore) PurgeExpired(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, e := range s.items {
		if !e.ExpiresAt.After(now) {
			delete(s.items, id)
			n++
		}
	}
	return n
}
func (s *semanticMemoryStore) Reset() {
	s.mu.Lock()
	s.items = make(map[string]semanticEntry)
	s.mu.Unlock()
}

func newSemanticCache(opts SemanticOptions) (*semanticCache, error) {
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
	if opts.VectorStore.HNSWEF < 0 || (opts.VectorStore.HNSWEF > 0 && opts.VectorStore.Driver != "qdrant") {
		return nil, errors.New("hnsw_ef 必须非负且仅支持 qdrant")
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
	if opts.Embedding.Endpoint == "" || opts.Embedding.Model == "" || opts.Reranker.Endpoint == "" || opts.Reranker.Model == "" {
		return nil, errors.New("L3 embedding/reranker 配置不完整")
	}
	if opts.Embedding.Timeout <= 0 || opts.Reranker.Timeout <= 0 {
		return nil, errors.New("L3 服务超时必须为正数")
	}
	if opts.VectorStore.Driver != "memory" && opts.VectorStore.Driver != "qdrant" {
		return nil, fmt.Errorf("未知 L3 vector store: %q", opts.VectorStore.Driver)
	}
	if opts.VectorStore.Driver == "qdrant" && (opts.VectorStore.Address == "" || opts.VectorStore.Collection == "") {
		return nil, errors.New("qdrant address/collection 不能为空")
	}
	if opts.VectorStore.SearchConcurrency < 0 || (opts.VectorStore.SearchConcurrency > 0 && opts.VectorStore.Driver != "qdrant") {
		return nil, errors.New("独立向量检索并发必须非负且仅支持 qdrant")
	}
	if opts.DenseCandidates <= 0 || opts.SparseCandidates <= 0 || opts.FusedCandidates <= 0 || opts.RerankCandidates <= 0 {
		return nil, errors.New("L3 候选数必须为正数")
	}
	if opts.FusedCandidates > opts.DenseCandidates+opts.SparseCandidates || opts.RerankCandidates > opts.FusedCandidates {
		return nil, errors.New("L3 候选数关系非法")
	}
	if opts.ShadowSampleRatio < 0 || opts.ShadowSampleRatio > 1 {
		return nil, errors.New("L3 shadow sample ratio 非法")
	}
	weights := opts.Score.Question + opts.Score.Evidence + opts.Score.Session + opts.Score.Slots
	if math.IsNaN(weights) || math.IsInf(weights, 0) || math.Abs(weights-1) > 1e-9 ||
		opts.Score.Question < 0 || opts.Score.Evidence < 0 || opts.Score.Session < 0 || opts.Score.Slots < 0 ||
		opts.Score.Threshold <= 0 || opts.Score.Threshold > 1 || opts.Score.Margin <= 0 || opts.Score.Margin > 1 {
		return nil, errors.New("L3 证据评分配置非法")
	}
	if opts.Mode == "enforce" && opts.VectorStore.Driver != "qdrant" {
		return nil, errors.New("L3 enforce 必须使用 qdrant vector store")
	}
	normalizeSemanticTuning(&opts)

	var store semanticStore
	if opts.VectorStore.Driver == "qdrant" {
		store = newQdrantSemanticStore(opts.VectorStore, opts.QueryBudget)
	} else {
		store = newSemanticMemoryStore(opts.MaxEntries)
	}
	s := &semanticCache{
		opts:      opts,
		store:     store,
		queue:     make(chan semanticTask, opts.ProfileQueueCapacity),
		index:     newSemanticIndex(opts.Stage1, opts.AnswerGuard.Enabled),
		sem:       make(chan struct{}, opts.Tuning.MaxConcurrentQueries),
		drift:     newAnswerDrift(opts.Tuning.AnswerDriftCapacity),
		embedMemo: make(map[string][]float64),
		fpSamples: make([]SemanticSample, 0, opts.Tuning.FPSampleCapacity),
	}
	if opts.VectorStore.SearchConcurrency > 0 {
		s.vectorSem = make(chan struct{}, opts.VectorStore.SearchConcurrency)
	}
	if opts.Stage1.RepeatMissTTL > 0 {
		s.repeatUntil = make(map[string]time.Time)
	}
	var err error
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

// rememberEmbedding keeps the foreground computation for the profile worker.
// Actual embedding input, service identity, fences, evidence and history form
// the key; raw question/profile/answer identity is not changed.
func (s *semanticCache) rememberEmbedding(query semanticEntry, v []float64) {
	if s == nil || query.Question == "" || len(v) == 0 || s.opts.ProfileQueueCapacity <= 0 {
		return
	}
	digest := semanticEmbeddingFlightKey(s.opts.Embedding, query)
	key := hex.EncodeToString(digest[:])
	s.embedMu.Lock()
	defer s.embedMu.Unlock()
	if s.embedMemo == nil {
		s.embedMemo = make(map[string][]float64)
	}
	if _, ok := s.embedMemo[key]; ok {
		return
	}
	if len(s.embedOrder) >= s.opts.ProfileQueueCapacity {
		oldest := s.embedOrder[0]
		s.embedOrder = s.embedOrder[1:]
		delete(s.embedMemo, oldest)
		s.profileMemoStats.capacityEvictions.Add(1)
	}
	s.embedMemo[key] = append([]float64(nil), v...)
	s.embedOrder = append(s.embedOrder, key)
	s.profileMemoStats.stores.Add(1)
}

// embedQuestion reuses only the same embedding computation identity for profile
// work. Capacity remains ProfileQueueCapacity and cancellation still wins over
// a memo hit. The foreground and profile worker use identical actual inputs.
func (s *semanticCache) embedQuestion(ctx context.Context, query semanticEntry) ([]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	question := semanticEmbeddingModelQuestion(query)
	digest := semanticEmbeddingFlightKey(s.opts.Embedding, query)
	key := hex.EncodeToString(digest[:])
	s.embedMu.Lock()
	if v, ok := s.embedMemo[key]; ok {
		out := append([]float64(nil), v...)
		s.profileMemoStats.hits.Add(1)
		s.embedMu.Unlock()
		return out, nil
	}
	if s.opts.ProfileQueueCapacity > 0 {
		s.profileMemoStats.misses.Add(1)
	}
	s.embedMu.Unlock()
	if vector, ok := s.embeddingFlights.completed(ctx, s.opts, query); ok {
		return vector, nil
	}
	return embed(ctx, s.opts.Embedding, question)
}

func (s *semanticCache) enqueue(in SemanticInput, value []byte, contentType string, decisions ...SemanticLookupResult) {
	if s == nil || len(value) == 0 {
		return
	}
	if s.opts.AnswerGuard.Enabled {
		q := semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, s.opts.AnswerGuard.Enabled)
		e := q
		e.Value, e.ContentType = value, contentType
		if !s.guardAnswer(q, e, true).Allowed {
			return
		}
	}
	// Delivery reservations belong to HTTP replay, never to queued learning.
	in.DeliveryContext = nil
	if in.Observer == nil && len(decisions) == 1 && decisions[0].Observation != nil {
		// Retain only the opt-in witness, never the returned snapshot itself.
		in.Observer = &SemanticObserver{}
	}
	evidence := s.profileEnqueueEvidence(in, value)
	// 回源答案与「先前回放给同一问题的答案」比对。**必须放在非阻塞入队之前**：
	// 队列满时会把这次 profile 丢掉（见下），若比对放在 profile 里，丢包就等于
	// 丢掉一次 self-check，而队列满恰恰是流量高峰——最需要这个信号的时候没有它。
	s.checkAnswerDrift(in, value)
	suppress := s.suppressAmbiguousWriteback(in, decisions)
	generation := s.profileGeneration.Load()
	var pendingKey [sha256.Size]byte
	var pendingKeyOK bool
	if s.opts.CoalesceProfiles && !suppress {
		pendingKey, pendingKeyOK = semanticPendingProfileKey(in, value, contentType, generation)
	}
	accepted := false
	suppressed := false
	coalesced := false
	s.quiesceMu.Lock()
	if !s.quiescing && !s.draining {
		if suppress {
			suppressed = true
		} else {
			task := semanticTask{in: in, contentType: contentType, generation: s.profileGeneration.Load()}
			if pendingKeyOK && generation == task.generation {
				if latest := s.latestPendingProfile; latest != nil && latest.key == pendingKey && s.pendingProfileKeys[pendingKey] == latest {
					coalesced = true
					s.coalescedProfiles.Add(1)
				} else {
					task.pending = &semanticPendingProfile{key: pendingKey}
				}
			}
			if !coalesced {
				task.value = append([]byte(nil), value...)
				select {
				case s.queue <- task:
					s.pendingProfiles++
					accepted = true
					s.latestPendingProfile = task.pending
					if task.pending != nil {
						if s.pendingProfileKeys == nil {
							s.pendingProfileKeys = make(map[[sha256.Size]byte]*semanticPendingProfile)
						}
						s.pendingProfileKeys[pendingKey] = task.pending
					}
				default:
				}
			}
		}
	}
	s.quiesceMu.Unlock()
	if !accepted && !suppressed && !coalesced {
		s.dropped.Add(1)
	}
	if suppressed && evidence != nil {
		evidence["suppressed"] = true
		evidence["reason"] = "ambiguous_writeback_suppressed"
	}
	if coalesced && evidence != nil {
		evidence["coalesced"] = true
		evidence["reason"] = "identical_profile_pending"
	}
	recordSemanticProfileEnqueue(in.Diagnostic, evidence, accepted)
}

// checkAnswerDrift 在回源答案上做一次自证一致性比对。开销是一次 SHA-256（只截前
// 16 位十六进制）与一次 map 操作，且只发生在**未命中之后的回源路径**上。
func (s *semanticCache) checkAnswerDrift(in SemanticInput, value []byte) {
	if s == nil || s.drift == nil {
		return
	}
	q := semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, s.opts.AnswerGuard.Enabled)
	if q.Question == "" {
		return
	}
	digest := answerDigest(value)
	if drifted, replayDigest := s.drift.observe(semanticQuestionKey(q), digest, false); drifted {
		s.falsePositives.Add(1)
		s.answerDrift.Add(1)
		s.recordFalsePositive(q, replayDigest, digest, 0, 0)
	}
}

// recordFalsePositive 落一条**脱敏**样本（只有哈希与分数）。容量满时丢弃最旧的
// 一条：留档的目的是让复核有据可查，不是无限留痕。
func (s *semanticCache) recordFalsePositive(q semanticEntry, replayDigest, originDigest string, score, margin float64) {
	if s == nil {
		return
	}
	sample := SemanticSample{
		FenceScope:    ShortHash(semanticFenceKey(q), 16),
		QuestionScope: ShortHash(q.Question, 16),
		ReplayDigest:  replayDigest,
		OriginDigest:  originDigest,
		Score:         score,
		Margin:        margin,
		AtUnixMS:      time.Now().UnixMilli(),
	}
	s.fpMu.Lock()
	defer s.fpMu.Unlock()
	if len(s.fpSamples) >= s.opts.Tuning.FPSampleCapacity && len(s.fpSamples) > 0 {
		s.fpSamples = s.fpSamples[1:]
	}
	s.fpSamples = append(s.fpSamples, sample)
}

// semanticQuestionKey 是「同一围栏 + 同一问题」的比对键。
func semanticQuestionKey(q semanticEntry) string {
	return semanticFenceKey(q) + "\x00" + q.Question
}

func (s *semanticCache) semanticQuiesceSignal() <-chan struct{} {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiesceCh == nil {
		s.quiesceCh = make(chan struct{})
	}
	return s.quiesceCh
}

func (s *semanticCache) requestShutdownSignal(drain bool) SemanticQuiesceSnapshot {
	if s.reuseShadow != nil {
		s.reuseShadow.close()
	}
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiesceCh == nil {
		s.quiesceCh = make(chan struct{})
	}
	if !s.quiescing && !s.draining {
		close(s.quiesceCh)
	}
	if drain {
		s.draining = true
	} else {
		s.quiescing = true
	}
	queued := len(s.queue)
	if drain {
		queued = s.pendingProfiles
	}
	return SemanticQuiesceSnapshot{QueuedTasks: queued, ActiveWork: s.activeWork, ProfileFailures: s.profileFailures.Load()}
}

func (s *semanticCache) requestSemanticQuiesce() SemanticQuiesceSnapshot {
	return s.requestShutdownSignal(false)
}

func (s *semanticCache) requestSemanticDrain() SemanticQuiesceSnapshot {
	return s.requestShutdownSignal(true)
}

func (s *semanticCache) isDraining() bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	return s.draining && !s.quiescing
}

func (s *semanticCache) trackPoppedPending(delta int) {
	s.quiesceMu.Lock()
	s.poppedPending += delta
	s.quiesceMu.Unlock()
}

func (s *semanticCache) beginSemanticProfileWork(forDrain bool) bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiescing {
		return false
	}
	if s.draining && !forDrain {
		return false
	}
	if s.poppedPending > 0 {
		s.poppedPending--
	}
	if s.pendingProfiles > 0 {
		s.pendingProfiles--
	}
	s.activeWork++
	return true
}

func (s *semanticCache) beginSemanticWork() bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiescing || s.draining {
		return false
	}
	s.activeWork++
	return true
}

func (s *semanticCache) endSemanticWork() {
	s.quiesceMu.Lock()
	s.activeWork--
	s.quiesceMu.Unlock()
}

func (s *semanticCache) doSemanticWork(work func()) bool {
	if !s.beginSemanticWork() {
		return false
	}
	defer s.endSemanticWork()
	work()
	return true
}

func (s *semanticCache) drainQueuedProfiles(ctx context.Context) {
	for {
		if ctx.Err() != nil || !s.isDraining() {
			return
		}
		select {
		case task := <-s.queue:
			s.forgetPendingProfile(task)
			s.trackPoppedPending(1)
			release, ok := s.acquireProfileWorkForDrain(ctx, task.in.Observer != nil)
			if !ok {
				return
			}
			func() {
				defer release()
				s.profile(ctx, task)
			}()
		default:
			return
		}
	}
}

func (s *semanticCache) runWorker(ctx context.Context) {
	if s == nil {
		return
	}
	ctx = s.rpcContext(ctx, true)
	defer s.searchFlights.clear()
	if s.lifecycle != nil && s.opts.Eviction.Enabled {
		budget := max(s.opts.Stage1.IndexRefresh, s.opts.QueryBudget)
		loadCtx, cancel := context.WithTimeout(ctx, budget)
		loadCtx = context.WithValue(loadCtx, semanticVectorWarmStopKey{}, s.semanticQuiesceSignal())
		_ = s.doSemanticWork(func() { _ = s.lifecycle.initialize(loadCtx, s.opts.MaxEntries) })
		cancel()
	}
	quiesce := s.semanticQuiesceSignal()
	// 启动期把已有条目的元数据载入第一阶段索引。它是一次性的网络调用（Qdrant
	// scroll / 内存遍历），**不是每请求**；失败不致命：索引保持未就绪，第一阶段
	// 会持续升级到第二阶段，行为与改造前一致。
	if !s.doSemanticWork(func() { s.refreshIndexes(ctx) }) {
		if s.isDraining() {
			s.drainQueuedProfiles(ctx)
		}
		return
	}
	refreshEvery := s.opts.Stage1.IndexRefresh / 2
	if refreshEvery <= 0 {
		refreshEvery = s.opts.Stage1.IndexRefresh
	}
	refresh := time.NewTicker(refreshEvery)
	defer refresh.Stop()
	var maintenance <-chan time.Time
	if s.opts.Eviction.Enabled {
		ticker := time.NewTicker(s.opts.Eviction.Interval)
		defer ticker.Stop()
		maintenance = ticker.C
	}
	var pendingSince time.Time
	for {
		select {
		case <-quiesce:
			if s.isDraining() {
				s.drainQueuedProfiles(ctx)
			}
			return
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-quiesce:
			if s.isDraining() {
				s.drainQueuedProfiles(ctx)
			}
			return
		case <-maintenance:
			if !s.doSemanticWork(func() { s.maintainLifecycle(ctx) }) {
				if s.isDraining() {
					s.drainQueuedProfiles(ctx)
				}
				return
			}
		case task := <-s.queue:
			s.forgetPendingProfile(task)
			s.trackPoppedPending(1)
			if pendingSince.IsZero() {
				pendingSince = time.Now()
			}
			release, ok := s.acquireProfileWorkObservedSince(ctx, task.in.Observer != nil, pendingSince, refresh.C)
			if !ok {
				return
			}
			func() {
				defer release()
				s.profile(ctx, task)
			}()
			if len(s.queue) == 0 {
				pendingSince = time.Time{}
			}
		case <-refresh.C:
			// 刷新与 profile 共用同一个 worker：不额外派生 goroutine（与
			// RunJanitor 的既有风格一致）。代价是刷新期间 profile 会被推迟，
			// 队列满时按既有语义丢弃——`dropped` 计数会如实反映这一点。
			if !s.doSemanticWork(func() { s.recoverLifecycle(ctx); s.refreshIndexes(ctx) }) {
				if s.isDraining() {
					s.drainQueuedProfiles(ctx)
				}
				return
			}
		}
	}
}

// warmIndex 重建第一阶段索引。失败时**不**把索引标成就绪。
func (s *semanticCache) warmIndex(parent context.Context) {
	if s == nil || s.index == nil || !s.opts.Stage1.stage1Enabled() {
		return
	}
	loader, ok := s.store.(semanticLoader)
	if !ok {
		return
	}
	// A complete background snapshot has the index freshness window as its
	// budget. The per-request query budget cannot load a growing collection.
	budget := s.opts.Stage1.IndexRefresh
	if budget <= 0 {
		budget = s.opts.QueryBudget
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	generation := s.index.epoch()
	entries, err := loader.Load(ctx, s.opts.Stage1.IndexMaxEntries)
	if err != nil {
		s.failures.Add(1)
		return
	}
	// The loader's deadline bounds metadata I/O. Preserve the original CPU
	// build's owned lifetime; shutdown/quiesce/Reset still stop publication.
	if !s.index.loadContextGeneration(parent, entries, s.semanticQuiesceSignal(), generation) {
		return
	}
	s.searchFlights.refreshIndex(s.opts.GracefulIndexSearchRefresh)
	select {
	case <-s.semanticQuiesceSignal():
		return
	default:
	}
	if !s.cacheVectors.covers(parent, entries, s.semanticQuiesceSignal()) {
		s.warmCacheVectors(parent)
	}
}

func (s *semanticCache) profile(parent context.Context, task semanticTask) {
	if task.generation != s.profileGeneration.Load() {
		s.dropped.Add(1)
		return
	}
	if parent.Err() != nil {
		return
	}
	vectorGeneration := s.cacheVectors.epoch()
	embeddingGeneration := s.embeddingFlights.epoch()
	base := semanticEntryFrom(task.in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, s.opts.AnswerGuard.Enabled)
	var entries []semanticEntry
	var lifecycleGeneration uint64
	if s.lifecycle != nil {
		s.lifecycle.mu.Lock()
		lifecycleGeneration = s.lifecycle.generation
		s.lifecycle.mu.Unlock()
	}
	if s.lifecycle != nil && s.opts.Eviction.Enabled {
		fingerprint, ok := semanticWritebackFingerprint(task.in)
		if !ok {
			s.dropped.Add(1)
			return
		}
		base.LifecycleOwner = s.opts.Eviction.Owner
		base.LifecycleGroup = hex.EncodeToString(fingerprint[:])
		entries = semanticProfileEntries(base, s.opts.ChunkTokens, s.opts.ChunkOverlapTokens)
		ids := make([]string, len(entries))
		for i, e := range entries {
			ids[i] = semanticID(e)
		}
		if !s.lifecycle.allowProfile(base.LifecycleGroup, ids) {
			s.dropped.Add(1)
			return
		}
	}
	if base.Question == "" {
		s.dropped.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(parent, s.opts.Embedding.Timeout)
	defer cancel()
	v, err := s.embedQuestion(ctx, base)
	if err != nil || len(v) == 0 {
		s.failures.Add(1)
		s.profileFailures.Add(1)
		return
	}
	s.embeddingFlights.remember(parent, s.opts, base, v, embeddingGeneration)
	if entries == nil {
		entries = semanticProfileEntries(base, s.opts.ChunkTokens, s.opts.ChunkOverlapTokens)
	}
	for _, e := range entries {
		if parent.Err() != nil {
			return
		}
		e.Vector = append([]float64(nil), v...)
		e.Value, e.ContentType = task.value, task.contentType
		e.StoredAt = time.Now()
		e.ExpiresAt = e.StoredAt.Add(s.opts.TTL)
		e.ID = semanticID(e)
		writeCtx, writeCancel := context.WithTimeout(parent, s.opts.QueryBudget)
		s.profileGate.Lock()
		if task.generation != s.profileGeneration.Load() {
			s.profileGate.Unlock()
			writeCancel()
			s.dropped.Add(1)
			return
		}
		if s.lifecycle != nil {
			s.lifecycle.gate.Lock()
			{
				s.lifecycle.mu.Lock()
				current := lifecycleGeneration == s.lifecycle.generation
				s.lifecycle.mu.Unlock()
				if !current || task.generation != s.profileGeneration.Load() {
					s.lifecycle.unlockGate()
					s.profileGate.Unlock()
					writeCancel()
					s.dropped.Add(1)
					return
				}
			}
		}
		s.clearQueryMemo()
		if s.lifecycle != nil {
			s.reuseGeneration.Add(2)
		}
		err := s.store.Put(writeCtx, e)
		writeCancel()
		if err == nil && s.lifecycle != nil {
			s.lifecycle.published(e)
		}
		if err != nil && s.lifecycle != nil && s.opts.Eviction.Enabled {
			s.lifecycle.mu.Lock()
			s.lifecycle.stats.Ready = false
			s.lifecycle.stats.Errors++
			s.lifecycle.mu.Unlock()
		}
		s.clearQueryMemo()
		if s.lifecycle != nil {
			s.lifecycle.unlockGate()
		}
		s.profileGate.Unlock()
		if err != nil {
			s.failures.Add(1)
			s.profileFailures.Add(1)
			continue
		}
		s.stores.Add(1)
		// 写进向量库的条目必须同时进本地索引：本进程写的一定在索引里，
		// 第一阶段才敢对「没有候选」下结论。
		if s.opts.Stage1.stage1Enabled() {
			s.index.add(e)
			s.cacheVectors.add(e, s.opts, vectorGeneration)
		}
		s.searchFlights.refreshProfile(s.opts.GracefulProfileSearchRefresh)
		// 新条目落库是负缓存唯一可能漏掉命中的时刻，整体清空是保守选择。
		s.clearRepeatMiss()
		// The profile worker already owns a dependency slot. Prime exact model
		// scores for a recognized, context-free summary while it is off the
		// request path; lookup must still fetch the real entry and pass all gates.
		if _, summary := semanticSummaryRequest(base.Question); summary && base.Evidence == "" && base.Session == "" {
			rankCtx, rankCancel := context.WithTimeout(parent, min(s.opts.QueryBudget, s.opts.Reranker.Timeout))
			_ = s.rerankMemo.prime(rankCtx, s.opts, semanticRerankQuery(base.Question), []semanticCandidate{{entry: e}})
			rankCancel()
		}
	}
}

// lookup is the L3 judgment.  It runs in two stages:
//
//	stage 1 (semantic_stage1.go) — a purely local candidate plan.  Cheap keys,
//	keywords, typed slots and metadata fences are compared **without any network
//	call**; the stage may conclude "no compatible candidate exists", hand back a
//	narrowed candidate id set, or escalate when it cannot decide.
//
//	stage 2 (below) — embedding, vector search and reranking, run only for the
//	candidates stage 1 approved (or for everything, when stage 1 escalated).
//
// Stage 2 keeps the original decision order:
//
//  1. isolation fences (tenant / model / revision / knowledge / constraint /
//     Extra / system prompt) — enforced by the store filter and rechecked here;
//  2. typed key slots — a differing value, a differing unit, a one-sided
//     critical slot or a flipped negation returns to origin;
//  3. absolute relatedness in two independent channels (semantic probability
//     and reranker probability);
//  4. top-1 / top-2 margin between *different* answers.
//
// Shadow records the same decision without replaying it and counts the terminal
// reason, so 误命中 and 召回 can be measured while the deployment stays in
// shadow.  Every failure mode is failure-open: it returns no hit, never an
// error, so a broken dependency can only cost a cache hit.
func (s *semanticCache) lookup(parent context.Context, in SemanticInput) (result SemanticLookupResult) {
	if s == nil {
		return SemanticLookupResult{}
	}
	var observation *SemanticObservation
	var admission *SemanticAdmissionObservation
	var workflow *SemanticWorkflowObservation
	var workflowPool, rerankPool *SemanticPoolObservation
	var embedding, vector, ranking *SemanticDependencyObservation
	if in.Observer != nil {
		observation = &SemanticObservation{Version: 1}
		admission = &observation.Admission
		workflow, workflowPool, rerankPool = &observation.Workflow, &observation.WorkflowPool, &observation.RerankPool
		embedding, vector, ranking = &observation.Embedding, &observation.Vector, &observation.Rerank
		defer func() { result.Observation = observation }()
	}
	parent, cancelBudget := bindSyncBudget(parent, s.opts.SyncBudget)
	defer cancelBudget()
	shadow := s.opts.Mode == "shadow"
	trace := in.Diagnostic
	if trace != nil && admission == nil {
		admission = &SemanticAdmissionObservation{}
		workflow = &SemanticWorkflowObservation{}
		workflowPool = &SemanticPoolObservation{}
	}
	if trace != nil {
		defer func() {
			trace.Add("lookup_return", map[string]any{"observed": true, "hit": result.Hit, "reason": result.Reason, "failed": result.Failed, "timed_out": result.TimedOut})
		}()
	}
	remaining := time.Duration(0)
	if d, ok := parent.Deadline(); ok {
		remaining = time.Until(d)
	}
	if trace != nil {
		trace.Add("entry", map[string]any{"l3_executed": true, "mode": s.opts.Mode, "tenant": in.TenantID, "model": in.Model, "model_revision": in.ModelRevision, "knowledge_revision": s.opts.KnowledgeRevision, "remaining_budget_ms": float64(remaining.Microseconds()) / 1000, "query_budget_ms": float64(s.opts.QueryBudget.Microseconds()) / 1000, "stage1_enabled": s.opts.Stage1.stage1Enabled(), "score_threshold": s.opts.Score.Threshold, "margin_threshold": s.opts.Score.Margin, "threshold_unit": "probability", "dense_candidates": s.opts.DenseCandidates, "sparse_candidates": s.opts.SparseCandidates, "rerank_candidates": s.opts.RerankCandidates, "collection": s.opts.VectorStore.Collection, "embedding_model": s.opts.Embedding.Model})
	}
	if shadow && !sampleSemantic(in, s.opts.ShadowSampleRatio) {
		// 抽样之外同样是「没测」，必须留下计数：shadow 命中率只有在
		// 「分母 = 真正评估过的条数」时才可解释。
		s.skips.shadowUnsampled.Add(1)
		if trace != nil {
			trace.Add("stage1", map[string]any{"status": "skipped", "reason": "shadow_unsampled"})
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "shadow_unsampled"})
		}
		return SemanticLookupResult{}
	}
	started := time.Now()
	defer func() { s.observeLatency(time.Since(started)) }()
	s.lookups.Add(1)
	q := semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, s.opts.AnswerGuard.Enabled)
	q.diagnostic = trace
	if trace != nil {
		trace.Add("query_scopes", map[string]any{"query_scope_values": semanticEvidenceScopes(q), "slots_sha256": semanticDiagnosticDigest(q.Slots), "session_sha256": semanticDiagnosticDigest(q.Session), "evidence_sha256": semanticDiagnosticDigest(q.Evidence), "session_empty": q.Session == "", "evidence_empty": q.Evidence == "", "task_context_free": q.taskContextFree})
	}
	targets := semanticTargetMemo{query: q}
	if s.reuseShadow != nil && s.reuseShadow.opts.Mode == "shadow" {
		defer s.observeReuseShadow(parent, q)
	}
	if q.Question == "" {
		s.rejections.add(semanticReasonNoCandidates)
		if trace != nil {
			trace.Add("stage1", map[string]any{"status": "not_executed", "reason": "empty_question"})
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "empty_question"})
		}
		return SemanticLookupResult{Shadow: shadow, Reason: "empty_question"}
	}

	// ---- 第一阶段：纯本地候选规划（本段内不得有任何网络调用）----
	plan := s.index.plan(q)
	if trace != nil { n := min(len(plan.CandidateIDs), semanticDiagnosticWireLimit); ids := make([]string, n); for i := range ids { ids[i] = semanticDiagnosticDigest(plan.CandidateIDs[i]) }; trace.Add("stage1_ids", map[string]any{"candidate_ids_sha256": ids, "candidate_count": len(plan.CandidateIDs), "captured_count": n, "truncated": n < len(plan.CandidateIDs), "global_rank_known": false}) }
	reuseEnforce := s.reuseEnforceEligible(q)
	if plan.Verdict == stage1DefiniteMiss && plan.ReasonCode == semanticReasonNoFenceEntries {
		reuseEnforce = false
	}
	if !reuseEnforce {
		in.Progress.publish(plan)
	}
	s.observeStage1(plan.Elapsed)
	stage1Status := "executed"
	if !s.opts.Stage1.stage1Enabled() {
		stage1Status = "disabled"
	}
	if trace != nil {
		trace.Add("stage1", map[string]any{"status": stage1Status, "verdict": stage1VerdictName(plan.Verdict), "reason": plan.Reason, "candidate_count": len(plan.CandidateIDs), "elapsed_ms": float64(plan.Elapsed.Microseconds()) / 1000})
	}
	q.diagnosticPath = "normal"
	if reuseEnforce { q.diagnosticPath = "reuse_enforce" }
	if trace != nil { trace.Add("lookup_branch", map[string]any{"path": q.diagnosticPath, "observed": true}) }
	if reuseEnforce {
		result = s.evaluateReuse(parent, q, true, trace, in.reuseFinalFence)
		result.Stage1 = plan.Reason
		outcome := "MISS"
		if result.Hit {
			outcome = "HIT"
		}
		trace.Add("final", map[string]any{"outcome": outcome, "reason": result.Reason, "reuse_mode": "enforce"})
		return result
	}
	switch plan.Verdict {
	case stage1DefiniteMiss:
		s.stage.definiteMiss.Add(1)
		s.rejections.add(plan.ReasonCode)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": plan.Reason})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: plan.Reason}
	case stage1Escalate:
		switch plan.Reason {
		case "index_cold":
			s.stage.indexCold.Add(1)
		case "too_broad":
			s.stage.tooBroad.Add(1)
		case "local_budget":
			s.stage.localBudget.Add(1)
		}
	}
	if s.repeatMissHit(q) {
		s.skips.repeatMiss.Add(1)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "repeat_miss"})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: "repeat_miss", Reason: "repeat_miss"}
	}

	// ---- 第二阶段准入：熔断 / 剩余预算 / 有界并发 ----
	release, ok := s.admitSemanticLookupWorkflowObserved(parent, admission, workflow, workflowPool, q)
	if trace != nil { trace.Add("normal_admission", map[string]any{"accepted": ok, "admission": admission, "workflow": workflow, "workflow_pool": workflowPool}) }
	if !ok {
		reason := "stage2_admission_rejected"
		if trace != nil {
			trace.Add("stage2_admission", map[string]any{"status": "rejected", "reason": reason, "remaining_budget_ms": float64(remainingContext(parent).Microseconds()) / 1000})
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: reason}
	}
	defer release()
	s.stage.stage2Runs.Add(1)

	ctx, cancel := context.WithTimeout(parent, s.opts.QueryBudget)
	defer cancel()
	var speculation *semanticRerankSpeculation
	speculationReused := false
	defer func() {
		if speculation != nil {
			speculation.cancel()
			if !speculationReused {
				s.stage.speculationDiscarded.Add(1)
			}
		}
	}()
	// Single-slot dependencies cannot overlap embedding and reranking.
	// Predicted metadata may skip optional work, but never decide the lookup.
	allowSpeculation := s.sem == nil || cap(s.sem) > 1
	if allowSpeculation && plan.RerankDocument != nil && !targets.mismatch(*plan.RerankDocument) {
		speculation = s.speculateRerankBatchObserved(ctx, q.Question, []semanticEntry{*plan.RerankDocument}, observation != nil)
		if speculation != nil {
			s.stage.speculationStarted.Add(1)
		}
	}
	embedStarted := time.Now()
	v, err := s.timedEmbedObserved(ctx, q, embedding)
	if err != nil {
		semanticObserveTerminal(observation, ctx, "embedding", embedding, err)
		if trace != nil {
			trace.Add("embedding", map[string]any{"status": "failed", "elapsed_ms": float64(time.Since(embedStarted).Microseconds()) / 1000, "error": safeSemanticError(err), "dimension": 0})
		}
		result := s.lookupFailure(ctx, err, plan.Reason)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "failure_open", "reason": result.Reason})
		}
		return result
	}
	if trace != nil {
		trace.Add("embedding", map[string]any{"status": "completed", "elapsed_ms": float64(time.Since(embedStarted).Microseconds()) / 1000, "model": s.opts.Embedding.Model, "dimension": len(v), "vector_sha256": vectorDigest(v)})
	}
	s.rememberEmbedding(q, v)
	if allowSpeculation && speculation == nil && len(plan.CandidateIDs) > 1 {
		if _, supportsNarrowing := s.store.(semanticNarrower); supportsNarrowing {
			if documents := s.cacheVectors.predict(ctx, q, v, plan.CandidateIDs, s.opts); len(documents) > 0 {
				speculation = s.speculateRerankBatchObserved(ctx, q.Question, documents, observation != nil)
				if speculation != nil {
					s.stage.speculationStarted.Add(1)
				}
			}
		}
	}
	searchStarted := time.Now()
	found, err := s.searchObserved(ctx, q, v, maxInt(s.opts.DenseCandidates, s.opts.SparseCandidates), plan.CandidateIDs, vector)
	if err != nil {
		semanticObserveTerminal(observation, ctx, "vector", vector, err)
		if trace != nil {
			trace.Add("qdrant", map[string]any{"status": "failed", "collection": s.opts.VectorStore.Collection, "elapsed_ms": float64(time.Since(searchStarted).Microseconds()) / 1000, "error": safeSemanticError(err)})
		}
		result := s.lookupFailure(ctx, err, plan.Reason)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "failure_open", "reason": result.Reason})
		}
		return result
	}
	searchStatus := "completed"
	if len(found.Items) == 0 {
		searchStatus = "empty_result"
	}
	if trace != nil {
		trace.Add("qdrant", map[string]any{"status": searchStatus, "collection": s.opts.VectorStore.Collection, "elapsed_ms": float64(time.Since(searchStarted).Microseconds()) / 1000, "filter": map[string]any{"entry_kind": "routecache_semantic", "tenant_scope": q.TenantScope, "model_scope": q.ModelScope, "revision_scope": q.RevisionScope, "knowledge_scope": q.KnowledgeScope, "constraint_scope": q.ConstraintScope, "extra_scope": q.ExtraScope, "prompt_scope": q.PromptScope, "stage1_has_id": plan.CandidateIDs}, "limit": maxInt(s.opts.DenseCandidates, s.opts.SparseCandidates), "returned_count": len(found.Items), "rejected_expired": found.ExpiredRejected, "rejected_fence": found.FenceRejected, "candidates": semanticCandidateTrace(q, found.Items)})
	}
	if len(found.Items) == 0 {
		s.breaker.succeed()
		s.rememberRepeatMiss(q)
		s.rejections.add(semanticReasonForEmptySearch(found))
		reason := semanticReasonNames[semanticReasonForEmptySearch(found)]
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: reason}
	}
	candidates, slotTally := hybridCandidates(q, v, found.Items, s.opts)
	if trace != nil { trace.Add("normal_hybrid_set", map[string]any{"candidate_count": len(candidates), "candidate_ids_sha256": semanticDiagnosticCandidateIDs(candidates), "slot_rejections": slotTally, "individual_drop_subgate_known": false}) }
	if len(candidates) == 0 {
		s.breaker.succeed()
		s.rememberRepeatMiss(q)
		s.rejections.add(dominantRejectReason(slotTally))
		reason := semanticReasonNames[dominantRejectReason(slotTally)]
		if trace != nil {
			trace.Add("candidate_validation", map[string]any{"status": "rejected", "reason": reason, "slot_rejections": slotTally})
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: reason}
	}
	fullCandidates := candidates
	if len(candidates) > s.opts.RerankCandidates {
		candidates = shortlistForRerank(candidates, s.opts.RerankCandidates)
	}
	if trace != nil { trace.Add("normal_shortlist", map[string]any{"candidate_count": len(candidates), "candidate_ids_sha256": semanticDiagnosticCandidateIDs(candidates)}) }
	// Only skip scoring if no shortlisted candidate can pass every necessary
	// local hit condition. Candidates outside this batch cannot win the lookup.
	// Never remove individual competitors: they still determine the margin.
	if reason := semanticCertainRejection(q, candidates, s.opts.Score.Threshold, targets.mismatch); reason != 0 {
		if ranking != nil {
			ranking.Mode = semanticRejectionVetoMode(q, fullCandidates, s.opts.Score.Threshold, targets.mismatch)
		}
		s.breaker.succeed()
		s.rejections.add(reason)
		if shadow {
			s.shadows.Add(1)
		} else {
			s.rememberRepeatMiss(q)
		}
		name := semanticReasonNames[reason]
		if trace != nil {
			trace.Add("candidate_validation", map[string]any{"status": "rejected", "reason": name, "candidate_count": len(candidates)})
			trace.Add("rerank", map[string]any{"status": "not_executed", "reason": name})
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": name, "scores_measured": false})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: name}
	}
	rerankStarted := time.Now()
	if trace != nil {
		trace.Add("candidate_validation", map[string]any{"status": "passed", "query_slots": q.Slots, "profiles": semanticSlotTrace(q, candidates)})
	}
	var applyStarted time.Time
	if ranking != nil && speculation != nil {
		applyStarted = time.Now()
	}
	speculated, rerankErr := speculation.apply(ctx, candidates)
	if speculated {
		speculationReused = true
		s.stage.speculationReused.Add(1)
	}
	if !speculated {
		rerankErr = s.timedRerankPoolObserved(ctx, q.Question, candidates, ranking, rerankPool)
	} else if ranking != nil {
		ranking.Mode = "speculative"
		ranking.Caller = semanticObservedSince(applyStarted)
		semanticObserveStatus(ranking, rerankErr)
	}
	rerankElapsed := time.Since(rerankStarted)
	if speculated {
		rerankElapsed = speculation.elapsed
	}
	if err := rerankErr; err != nil {
		semanticObserveTerminal(observation, ctx, "rerank", ranking, err)
		errKind := safeSemanticError(err)
		if trace != nil {
			trace.Add("rerank", map[string]any{"status": "failed", "elapsed_ms": float64(rerankElapsed.Microseconds()) / 1000, "speculative_reuse": speculated, "timeout_ms": s.opts.Reranker.Timeout.Milliseconds(), "error": errKind, "candidates": semanticScoreTrace(candidates)})
		}
		result := s.lookupFailure(ctx, err, plan.Reason)
		finalReason := "dependency_error"
		if isSemanticTimeout(err) {
			finalReason = "reranker_timeout"
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "failure_open", "reason": finalReason})
		}
		return result
	}
	if trace != nil {
		trace.Add("rerank", map[string]any{"status": "completed", "elapsed_ms": float64(rerankElapsed.Microseconds()) / 1000, "speculative_reuse": speculated, "candidates": semanticScoreTrace(candidates)})
	}
	s.breaker.succeed()
	finalizeCandidates(candidates)
	best := candidates[0]
	margin := semanticMargin(candidates)
	allowed := best.semantic >= s.opts.Score.Threshold &&
		best.rerank >= s.opts.Score.Threshold
	// Post-hit target consistency: a high score only proves the two sentences
	// look alike, not that the stored answer answers *this* question.  The
	// winning entry is re-checked with the symmetric claim-scope rule before any
	// answer is allowed to leave the cache.
	targetMismatch := allowed && targets.mismatch(best.entry)
	if targetMismatch {
		allowed = false
	} else if allowed {
		allowed = margin >= s.opts.Score.Margin
	}
	if trace != nil {
		trace.Add("scoring", map[string]any{"candidates": semanticScoreTrace(candidates), "top1_id": best.entry.ID, "top2_id": semanticSecondID(candidates), "top1_fused": best.score, "top1_semantic": best.semantic, "top1_rerank": best.rerank, "margin": margin, "threshold": s.opts.Score.Threshold, "margin_threshold": s.opts.Score.Margin, "threshold_unit": "probability", "target_mismatch": targetMismatch, "accepted": allowed})
		if !allowed && !targetMismatch && semanticDecisionReason(best, margin, s.opts.Score, false) == "low_margin" {
			trace.Add("margin_audit", semanticMarginAudit(q, candidates))
		}
	}
	if shadow {
		s.shadows.Add(1)
		if allowed {
			s.wouldHits.Add(1)
		} else {
			switch {
			case targetMismatch:
				s.rejections.add(semanticReasonTargetMismatch)
			default:
				s.rejections.add(semanticRejectReason(best, margin, s.opts.Score))
			}
		}
		reason := "shadow_observed"
		if !allowed {
			reason = semanticDecisionReason(best, margin, s.opts.Score, targetMismatch)
		}
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Shadow: true, Score: best.score, Margin: margin, Stage1: plan.Reason, Reason: reason}
	}
	if !allowed {
		s.rememberRepeatMiss(q)
		if targetMismatch {
			s.rejections.add(semanticReasonTargetMismatch)
		} else {
			s.rejections.add(semanticRejectReason(best, margin, s.opts.Score))
		}
		reason := semanticDecisionReason(best, margin, s.opts.Score, targetMismatch)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Score: best.score, Margin: margin, Stage1: plan.Reason, Reason: reason}
	}
	if !s.guardAnswer(q, best.entry, false).Allowed {
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "answer_unproved"})
		}
		return SemanticLookupResult{Score: best.score, Margin: margin, Stage1: plan.Reason, Reason: "answer_unproved"}
	}
	s.hits.Add(1)
	// 记下这次回放给出的答案摘要：若同一问题稍后回源得到不同答案，
	// 那是一次可自证的 false positive（见 checkAnswerDrift）。
	s.rememberReplay(q, best.entry.Value)
	if trace != nil {
		recordSemanticSourceSelected(trace, q, best.entry)
		trace.Add("final", map[string]any{"outcome": "HIT", "reason": "accepted", "profile_id": best.entry.ID})
	}
	return SemanticLookupResult{sourceID: best.entry.ID, Hit: true, Entry: &Entry{Value: append([]byte(nil), best.entry.Value...), ContentType: best.entry.ContentType, StoredAt: best.entry.StoredAt, ExpiresAt: best.entry.ExpiresAt}, Layer: "L3", Score: best.score, Margin: margin, Stage1: plan.Reason, Reason: "accepted"}
}

// ---------------------------------------------------------------------------
// 第二阶段的辅助：分阶段计时、收窄检索、准入与负缓存
// ---------------------------------------------------------------------------

func (s *semanticCache) observeStage1(d time.Duration) {
	if s == nil {
		return
	}
	s.stage.mu.Lock()
	defer s.stage.mu.Unlock()
	observeRing(&s.stage.stage1US, &s.stage.stage1Next, d.Microseconds())
}

func (s *semanticCache) timedEmbed(ctx context.Context, question semanticEntry) ([]float64, error) {
	return s.timedEmbedObserved(ctx, question, nil)
}

func (s *semanticCache) timedEmbedObserved(ctx context.Context, question semanticEntry, observation *SemanticDependencyObservation) ([]float64, error) {
	started := time.Now()
	v, err := s.embeddingFlights.runObserved(ctx, s.opts, question, observation, s.embeddingDependencyAdmission())
	elapsed := time.Since(started)
	s.observeStage("embed", elapsed)
	if observation != nil {
		observation.Caller = SemanticObservedDuration{NS: elapsed.Nanoseconds(), Observed: true}
	}
	return v, err
}

func (s *semanticCache) timedRerank(ctx context.Context, question string, candidates []semanticCandidate) error {
	return s.timedRerankObserved(ctx, question, candidates, nil)
}

func (s *semanticCache) timedRerankObserved(ctx context.Context, question string, candidates []semanticCandidate, observation *SemanticDependencyObservation) error {
	return s.timedRerankPoolObserved(ctx, question, candidates, observation, nil)
}

func (s *semanticCache) timedRerankPoolObserved(ctx context.Context, question string, candidates []semanticCandidate, observation *SemanticDependencyObservation, pool *SemanticPoolObservation) error {
	started := time.Now()
	err := s.rerankMemo.runPoolObserved(ctx, s.opts, semanticRerankQuery(question), candidates, observation, pool, s.dependencyAdmission())
	elapsed := time.Since(started)
	s.observeStage("rerank", elapsed)
	if observation != nil {
		observation.Caller = SemanticObservedDuration{NS: elapsed.Nanoseconds(), Observed: true}
	}
	return err
}

func (s *semanticCache) observeStage(kind string, d time.Duration) {
	if s == nil {
		return
	}
	s.stage.mu.Lock()
	defer s.stage.mu.Unlock()
	switch kind {
	case "embed":
		observeRing(&s.stage.embedMS, &s.stage.embedNext, d.Milliseconds())
	case "vector":
		observeRing(&s.stage.vectorMS, &s.stage.vectorNext, d.Milliseconds())
	case "rerank":
		observeRing(&s.stage.rerankMS, &s.stage.rerankNext, d.Milliseconds())
	}
}

// search 只在第一阶段给出的候选集内检索（若向量库支持），否则退回全量检索。
//
// 两条路径**都必须**计数：否则「收窄有没有生效」无法验证，而一个静默失效的
// 收窄会让人误以为两阶段已经省下了开销。
func (s *semanticCache) search(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	return s.searchObserved(ctx, q, vector, limit, ids, nil)
}

func (s *semanticCache) searchObserved(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string, observation *SemanticDependencyObservation) (found semanticSearchOutcome, resultErr error) {
	started := time.Now()
	defer func() {
		elapsed := time.Since(started)
		s.observeStage("vector", elapsed)
		if observation != nil {
			observation.Caller = SemanticObservedDuration{NS: elapsed.Nanoseconds(), Observed: true}
			semanticObserveStatus(observation, resultErr)
		}
	}()
	if store, ok := s.store.(*qdrantSemanticStore); ok {
		if len(ids) > 0 {
			s.stage.narrowed.Add(1)
		}
		started := time.Now()
		retrying := false
		reset := s.searchFlights.resetEpoch()
		for {
			if s.searchFlights.resetEpoch() != reset {
				return semanticSearchOutcome{}, context.Canceled
			}
			found, err := s.searchFlights.runObserved(ctx, s.opts, store, q, vector, limit, ids, observation, s.vectorSearchAdmission())
			if retrying && observation != nil {
				// Caller wall covers all attempts; worker facts below are unknown
				// for the combined refresh/retry chain rather than the final RPC.
				observation.Mode = "refresh_retry"
				observation.GateWait, observation.SharedWait, observation.Work = SemanticObservedDuration{}, SemanticObservedDuration{}, SemanticObservedDuration{}
				observation.RPCObserved = false
			}
			if !errors.Is(err, errSemanticSearchRefresh) {
				return found, err
			}
			if !retrying && s.opts.QueryBudget > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, started.Add(s.opts.QueryBudget))
				defer cancel()
				retrying = true
			}
			if err := ctx.Err(); err != nil {
				return semanticSearchOutcome{}, err
			}
			// Metadata changed: fetch again with a current candidate plan rather
			// than publishing the old snapshot or extending the query budget.
			if s.index != nil && s.opts.Stage1.stage1Enabled() {
				plan := s.index.plan(q)
				if plan.Verdict == stage1DefiniteMiss {
					return semanticSearchOutcome{}, nil
				}
				ids = plan.CandidateIDs
			}
		}
	}
	if len(ids) > 0 {
		if narrower, ok := s.store.(semanticNarrower); ok {
			s.stage.narrowed.Add(1)
			return narrower.SearchWithin(ctx, q, vector, limit, ids)
		}
		s.stage.unnarrowed.Add(1)
	}
	return s.store.Search(ctx, q, vector, limit)
}

// admitStage2 是第二阶段的准入。返回 ok=false 表示本次不发起 L3 查询。
//
// 三条拒绝路径都**不是**「判定为非命中」，而是「没有执行」——它们各自有独立
// 计数器，且都是潜在的漏召回来源，必须能被单独看见。
func (s *semanticCache) admitStage2(parent context.Context) (func(), bool) {
	return s.admitStage2Observed(parent, nil)
}

func (s *semanticCache) admitStage2Observed(parent context.Context, observation *SemanticAdmissionObservation) (func(), bool) {
	if !s.stage2AllowedObserved(parent, observation) {
		return nil, false
	}
	return s.acquireStage2SlotObserved(parent, true, s.sem, s.opts.Tuning.AcquireTimeout, observation)
}

func (s *semanticCache) stage2Allowed(parent context.Context) bool {
	return s.stage2AllowedObserved(parent, nil)
}

func (s *semanticCache) stage2AllowedObserved(parent context.Context, observation *SemanticAdmissionObservation) bool {
	now := time.Now()
	if !s.breaker.allow(now, s.opts.Tuning.Breaker) {
		s.skips.breakerOpen.Add(1)
		semanticObserveAdmission(observation, parent, "entry", "breaker_open", now)
		return false
	}
	if s.opts.Tuning.MinStage2Budget > 0 {
		if dl, ok := parent.Deadline(); ok && time.Until(dl) < s.opts.Tuning.MinStage2Budget {
			s.skips.budget.Add(1)
			semanticObserveAdmission(observation, parent, "entry", "min_budget", now)
			return false
		}
	}
	return true
}

func (s *semanticCache) acquireStage2(parent context.Context, countBusy bool) (func(), bool) {
	return s.acquireStage2Slot(parent, countBusy, s.sem, s.opts.Tuning.AcquireTimeout)
}

func (s *semanticCache) acquireStage2Slot(parent context.Context, countBusy bool, slots chan struct{}, wait time.Duration) (func(), bool) {
	return s.acquireStage2SlotObserved(parent, countBusy, slots, wait, nil)
}

func (s *semanticCache) acquireStage2SlotObserved(parent context.Context, countBusy bool, slots chan struct{}, wait time.Duration, observation *SemanticAdmissionObservation) (func(), bool) {
	var observedStart time.Time
	if observation != nil {
		observedStart = time.Now()
	}
	if parent.Err() != nil {
		s.skips.budget.Add(1)
		semanticObserveAdmission(observation, parent, "query_pool", semanticObservedContext(parent), observedStart)
		return nil, false
	}
	release := func() {
		s.recordStage2Activity()
		<-slots
	}
	select {
	case slots <- struct{}{}:
		s.recordStage2Activity()
		release = semanticObservedContextSlotRelease(parent, release)
		semanticObserveAdmission(observation, parent, "query_pool", "acquired", observedStart)
		return release, true
	default:
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
		s.recordStage2Activity()
		release = semanticObservedContextSlotRelease(parent, release)
		semanticObserveAdmission(observation, parent, "query_pool", "acquired", observedStart)
		return release, true
	case <-timer.C:
		if countBusy {
			s.skips.busy.Add(1)
		}
		semanticObserveAdmission(observation, parent, "query_pool", "acquire_timeout", observedStart)
		return nil, false
	case <-parent.Done():
		s.skips.budget.Add(1)
		semanticObserveAdmission(observation, parent, "query_pool", semanticObservedContext(parent), observedStart)
		return nil, false
	}
}

// repeatMissHit 是「同一围栏 + 同一问题刚判过不命中」的负缓存。默认关闭
// （Stage1Options.RepeatMissTTL = 0）。任何一次成功写入都会整体清空它——
// 那正是它可能漏掉新命中的时刻，清空是正确性上的保守选择。
func (s *semanticCache) repeatMissHit(q semanticEntry) bool {
	if s == nil || s.opts.Stage1.RepeatMissTTL <= 0 || s.repeatUntil == nil {
		return false
	}
	key := semanticQuestionKey(q)
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	until, ok := s.repeatUntil[key]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(s.repeatUntil, key)
		return false
	}
	return true
}

func (s *semanticCache) rememberRepeatMiss(q semanticEntry) {
	if s == nil || s.opts.Stage1.RepeatMissTTL <= 0 || s.repeatUntil == nil {
		return
	}
	key := semanticQuestionKey(q)
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	if len(s.repeatUntil) >= s.opts.Stage1.RepeatMissCapacity {
		s.repeatUntil = make(map[string]time.Time, s.opts.Stage1.RepeatMissCapacity)
	}
	s.repeatUntil[key] = time.Now().Add(s.opts.Stage1.RepeatMissTTL)
}

func (s *semanticCache) rememberReplay(q semanticEntry, value []byte) {
	if s == nil || s.drift == nil {
		return
	}
	s.drift.observe(semanticQuestionKey(q), answerDigest(value), true)
}

// clearRepeatMiss 在**任何**新条目写进向量库后调用。
func (s *semanticCache) clearRepeatMiss() {
	if s == nil || s.repeatUntil == nil {
		return
	}
	s.repeatMu.Lock()
	s.repeatUntil = make(map[string]time.Time, s.opts.Stage1.RepeatMissCapacity)
	s.repeatMu.Unlock()
}

func semanticReasonForEmptySearch(found semanticSearchOutcome) int {
	if found.FenceRejected > 0 {
		return semanticReasonFenceConflict
	}
	return semanticReasonNoCandidates
}

// semanticRejectReason separates "the answer is not relevant enough" from "two
// different answers are equally relevant".  The first is a threshold problem,
// the second is a knowledge-base duplication problem; they need different fixes.
func semanticRejectReason(best semanticCandidate, margin float64, score SemanticScoreOptions) int {
	// Same negated-`>=` form as the acceptance gate in the hit path.  With
	// `<`, NaN passes this branch and the rejection is mislabelled as
	// low_margin — sending diagnosis after a knowledge-base duplicate that
	// does not exist instead of after a score that never became a number.
	if !(best.semantic >= score.Threshold) || !(best.rerank >= score.Threshold) {
		return semanticReasonLowScore
	}
	return semanticReasonLowMargin
}

// probe verifies the exact dependency contracts required by L3 before the
// gateway starts accepting traffic.  Runtime dependency failures still fail
// open, but an unreachable or incompatible deployment must not be declared
// healthy merely because failure-open hides it.
func (s *semanticCache) probe(parent context.Context) error {
	if s == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, s.opts.Embedding.Timeout+s.opts.Reranker.Timeout+s.opts.QueryBudget)
	defer cancel()
	vector, err := embed(ctx, s.opts.Embedding, "routecache readiness probe")
	if err != nil || len(vector) == 0 {
		return errors.New("L3 embedding readiness probe failed")
	}
	if err := s.store.Probe(ctx, vector); err != nil {
		return errors.New("L3 vector store readiness probe failed")
	}
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "routecache readiness probe", Evidence: "gateway semantic cache readiness"}}}
	if err := rerank(ctx, s.opts.Reranker, "routecache readiness probe", candidates); err != nil {
		return errors.New("L3 reranker readiness probe failed")
	}
	return nil
}

func (s *semanticCache) observeLatency(d time.Duration) {
	if s == nil {
		return
	}
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	observeRing(&s.latencyMS, &s.latencyNext, d.Milliseconds())
}

func (s *semanticCache) reset() {
	if s == nil {
		return
	}
	s.profileGate.Lock()
	defer s.profileGate.Unlock()
	if s.lifecycle != nil {
		s.lifecycle.gate.Lock()
		defer s.lifecycle.unlockGate()
		s.profileGeneration.Add(1)
		s.lifecycle.mu.Lock()
		s.lifecycle.generation++
		s.lifecycle.groups = make(map[string]*semanticHeat)
		s.lifecycle.points = make(map[string]string)
		s.lifecycle.stats = SemanticLifecycleStats{Ready: true}
		s.lifecycle.mu.Unlock()
	} else {
		s.profileGeneration.Add(1)
	}
	s.clearQueryMemo()
	s.reuseGeneration.Add(1)
	defer s.reuseGeneration.Add(1)
	s.searchFlights.clear()
	s.slotObservations.current.Store(nil)
	s.store.Reset()
	s.lookups.Store(0)
	s.hits.Store(0)
	s.shadows.Store(0)
	s.wouldHits.Store(0)
	s.stores.Store(0)
	s.dropped.Store(0)
	s.coalescedProfiles.Store(0)
	s.failures.Store(0)
	s.timeouts.Store(0)
	for i := range s.rejections {
		s.rejections[i].Store(0)
	}
	s.latencyMu.Lock()
	s.latencyMS = nil
	s.latencyNext = 0
	s.latencyMu.Unlock()
	s.embedMu.Lock()
	s.profileMemoStats.resetInvalidations.Add(int64(len(s.embedMemo)))
	s.embedMemo = make(map[string][]float64)
	s.embedOrder = nil
	s.embedMu.Unlock()

	// 两阶段改造新增的状态必须一起清空，否则「重置后重跑」的实验里
	// 第一轮的索引/负缓存/熔断状态会污染第二轮，而实验的全部意义就是
	// 每轮从同一状态开始（见 Orchestrator.Reset 的理由）。
	s.rerankMemo.clear()
	s.embeddingFlights.clear()
	s.cacheVectors.clear()
	s.stage2LastActivity.Store(0)
	s.index.reset()
	s.breaker.reset()
	s.drift.reset()
	s.skips.budget.Store(0)
	s.skips.busy.Store(0)
	s.skips.breakerOpen.Store(0)
	s.skips.shadowUnsampled.Store(0)
	s.skips.repeatMiss.Store(0)
	s.stage.definiteMiss.Store(0)
	s.stage.indexCold.Store(0)
	s.stage.tooBroad.Store(0)
	s.stage.localBudget.Store(0)
	s.stage.stage2Runs.Store(0)
	s.stage.narrowed.Store(0)
	s.stage.unnarrowed.Store(0)
	s.stage.speculationStarted.Store(0)
	s.stage.speculationReused.Store(0)
	s.stage.speculationDiscarded.Store(0)
	s.stage.mu.Lock()
	s.stage.stage1US = nil
	s.stage.embedMS = nil
	s.stage.vectorMS = nil
	s.stage.rerankMS = nil
	s.stage.stage1Next, s.stage.embedNext, s.stage.vectorNext, s.stage.rerankNext = 0, 0, 0, 0
	s.stage.mu.Unlock()
	s.falsePositives.Store(0)
	s.answerDrift.Store(0)
	s.fpMu.Lock()
	s.fpSamples = s.fpSamples[:0]
	s.fpMu.Unlock()
	s.clearRepeatMiss()
}

func (s *semanticCache) latencyP95MS() int64 {
	if s == nil {
		return 0
	}
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	if len(s.latencyMS) == 0 {
		return 0
	}
	values := append([]int64(nil), s.latencyMS...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(len(values)*95+99)/100-1]
}

func (s *semanticCache) lookupFailure(ctx context.Context, err error, stage1 string) SemanticLookupResult {
	if errors.Is(err, errSemanticDependencyBusy) {
		s.skips.busy.Add(1)
		return SemanticLookupResult{Stage1: stage1, Reason: "stage2_admission_rejected"}
	}
	// A canceled caller or reset shared task says nothing about dependency health.
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return SemanticLookupResult{Stage1: stage1, Reason: "canceled"}
	}
	s.failures.Add(1)
	// An exhausted request/query budget is not proof of a failed dependency.
	// Keep timeout accounting, but let healthy dependencies serve later queries.
	now := time.Now()
	deadline, hasDeadline := ctx.Deadline()
	budgetExpired := errors.Is(err, errSemanticSharedBudget) || errors.Is(ctx.Err(), context.DeadlineExceeded) || (hasDeadline && !now.Before(deadline))
	if !budgetExpired {
		s.breaker.fail(now, s.opts.Tuning.Breaker)
	}
	if budgetExpired || isSemanticTimeout(err) {
		s.timeouts.Add(1)
		s.rejections.add(semanticReasonTimeout)
		return SemanticLookupResult{TimedOut: true, Failed: true, Stage1: stage1, Reason: "timeout"}
	}
	s.rejections.add(semanticReasonDependency)
	return SemanticLookupResult{Failed: true, Stage1: stage1, Reason: "dependency_error"}
}

type semanticCandidate struct {
	entry semanticEntry
	// score is the fused confidence (semantic × rerank) used for ranking and
	// for the top-1 / top-2 margin.
	score float64
	// semantic is the renormalised blend of the signals that are present.
	semantic float64
	// rerank is sigmoid(logit) of the cross-encoder score.
	rerank float64
	// logit keeps the raw reranker output for diagnosis.  It is never truncated.
	logit float64
}

// semanticSignalScore blends only the signals that actually exist:
//
//   - question: always present (dense cosine);
//   - evidence: only when both sides carry independently retrieved knowledge
//     (tool-role content).  The shared system prompt is an isolation scope now,
//     so it can no longer hand every candidate a free 1.0;
//   - session: only when both sides have prior conversation, and it never
//     contains the current question.
//
// The weight of an absent signal is dropped and the remainder renormalised to
// 1, so a single-turn request scores exactly as its question cosine instead of
// collecting an unconditional +0.35 (evidence) and +0.15 (slots).  The
// configured slot weight is deliberately unused: key slots are a hard gate.
func semanticSignalScore(q, entry semanticEntry, vector []float64, opts SemanticOptions) float64 {
	return semanticSignalScoreWith(q, entry, semanticDenseScore(vector, entry), opts, textSimilarity)
}

func semanticSignalScoreWith(q, entry semanticEntry, dense float64, opts SemanticOptions, similarity func(string, string) float64) float64 {
	blended := opts.Score.Question * dense
	total := opts.Score.Question
	if q.Evidence != "" && entry.Evidence != "" {
		blended += opts.Score.Evidence * similarity(q.Evidence, entry.Evidence)
		total += opts.Score.Evidence
	}
	if q.Session != "" && entry.Session != "" {
		blended += opts.Score.Session * similarity(q.Session, entry.Session)
		total += opts.Score.Session
	}
	if total <= 0 {
		// No usable signal (for example a zero question weight).  Returning 0
		// makes the absolute gate reject instead of guessing.
		return 0
	}
	return clamp01(blended / total)
}

// hybridCandidates fuses dense and lexical ranks, then applies the typed slot
// hard gate.  It also reports how many fused candidates the slot gate removed,
// split by cause, which is the difference between "nothing similar exists",
// "something similar exists but its numbers/units disagree" and "its polarity
// disagrees".
//
// The dense and lexical keys are computed once per item instead of inside the
// sort comparators.  The old comparators recomputed a 512-dimensional cosine on
// every comparison—O(n log n) dot products per query for n candidates—which is
// pure latency on the request path and changes no result.
func hybridCandidates(q semanticEntry, vector []float64, items []semanticEntry, opts SemanticOptions) ([]semanticCandidate, [semanticReasonCount]int) {
	var tally [semanticReasonCount]int
	q.guardedIntegerProof = opts.AnswerGuard.Enabled
	q.Slots = semanticEntryQuestionFactSlots(q)
	if len(items) == 0 {
		return nil, tally
	}
	denseScore := make([]float64, len(items))
	lexicalScore := make([]float64, len(items))
	dense := make([]int, len(items))
	sparse := make([]int, len(items))
	// Request-local token sets: no history or decision survives this lookup.
	tokens := make(map[string]map[string]struct{})
	set := func(text string) map[string]struct{} {
		if cached, ok := tokens[text]; ok {
			return cached
		}
		cached := tokenSet(text)
		tokens[text] = cached
		return cached
	}
	similarity := func(a, b string) float64 {
		if a == "" && b == "" {
			return 1
		}
		if a == "" || b == "" {
			return 0
		}
		return tokenSetSimilarity(set(a), set(b))
	}
	for i := range items {
		denseScore[i] = semanticDenseScore(vector, items[i])
		lexicalScore[i] = similarity(q.Question, items[i].Question)
		dense[i], sparse[i] = i, i
	}
	sort.SliceStable(dense, func(i, j int) bool {
		return denseScore[dense[i]] > denseScore[dense[j]]
	})
	sort.SliceStable(sparse, func(i, j int) bool {
		return lexicalScore[sparse[i]] > lexicalScore[sparse[j]]
	})
	rrf := make(map[int]float64)
	for rank, i := range dense {
		if rank >= opts.DenseCandidates {
			break
		}
		rrf[i] += 1 / float64(60+rank+1)
	}
	for rank, i := range sparse {
		if rank >= opts.SparseCandidates {
			break
		}
		rrf[i] += 1 / float64(60+rank+1)
	}
	idx := make([]int, 0, len(rrf))
	for i := range rrf {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(i, j int) bool {
		if rrf[idx[i]] == rrf[idx[j]] {
			return items[idx[i]].ID < items[idx[j]].ID
		}
		return rrf[idx[i]] > rrf[idx[j]]
	})
	if len(idx) > opts.FusedCandidates {
		idx = idx[:opts.FusedCandidates]
	}
	out := make([]semanticCandidate, 0, len(idx))
	for _, i := range idx {
		entry := items[i]
		entry.guardedIntegerProof = opts.AnswerGuard.Enabled
		entry.Slots = semanticEntryQuestionFactSlots(entry)
		switch semanticSlotMismatch(q.Slots, entry.Slots) {
		case semanticSlotValueConflict:
			tally[semanticReasonSlotConflict]++
			continue
		case semanticSlotMissing:
			tally[semanticReasonMissingSlot]++
			continue
		case semanticSlotNegationConflict:
			tally[semanticReasonNegationConflict]++
			continue
		}
		out = append(out, semanticCandidate{entry: entry, semantic: semanticSignalScoreWith(q, entry, denseScore[i], opts, similarity)})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].semantic == out[j].semantic {
			return out[i].entry.ID < out[j].entry.ID
		}
		return out[i].semantic > out[j].semantic
	})
	return out, tally
}

func semanticCertainRejection(q semanticEntry, candidates []semanticCandidate, threshold float64, target ...func(semanticEntry) bool) int {
	if len(candidates) == 0 {
		return 0
	}
	allLow, possible := true, false
	mismatch := func(entry semanticEntry) bool { return semanticTargetMismatch(q, entry) }
	if len(target) > 0 {
		mismatch = target[0]
	}
	for _, candidate := range candidates {
		allLow = allLow && candidate.semantic < threshold
		possible = possible || !(candidate.semantic < threshold) && !mismatch(candidate.entry)
		if possible {
			return 0
		}
	}
	if allLow {
		return semanticReasonLowScore
	}
	if !possible {
		return semanticReasonTargetMismatch
	}
	return 0
}

// Only observed early returns inspect the pre-shortlist pool. These tags
// distinguish newly skipped foreground scoring from the former uniform veto;
// optional speculation may already have started and is still canceled normally.
func semanticRejectionVetoMode(q semanticEntry, candidates []semanticCandidate, threshold float64, mismatch func(semanticEntry) bool) string {
	allLow, allMismatch := true, true
	for _, candidate := range candidates {
		allLow = allLow && candidate.semantic < threshold
		allMismatch = allMismatch && mismatch(candidate.entry)
	}
	if allLow || allMismatch {
		return ""
	}
	if semanticCertainRejection(q, candidates, threshold, mismatch) != 0 {
		return "mixed_veto"
	}
	return "shortlist_veto"
}

// dominantRejectReason picks the slot-gate cause that removed the most
// candidates, so the diagnostic counter names the主要 reason instead of
// collapsing three different problems into one.
func dominantRejectReason(tally [semanticReasonCount]int) int {
	best, bestN := semanticReasonNoCandidates, 0
	for _, reason := range []int{semanticReasonSlotConflict, semanticReasonMissingSlot, semanticReasonNegationConflict} {
		if tally[reason] > bestN {
			best, bestN = reason, tally[reason]
		}
	}
	return best
}

// shortlistForRerank selects the candidates handed to the cross-encoder within
// the configured rerank budget. Candidates arrive sorted by descending semantic
// probability (the trailing sort in hybridCandidates), so this returns the first
// k of them — the semantic top-k.
//
// 为什么只能是 top-k：最终融合分是 semantic × rerank（finalizeCandidates），
// 而 rerank = rerankProbability(logit) 是 sigmoid，取值落在 [0,1]，所以
// 融合分上界就是候选自己的 semantic。要在 k 个名额里保证「重排融合后的 top-1
// 与全量池一致」是不可实现的：池子有 n > k 个候选时，任取一个 k 元子集 S，
// 总能构造出让某个被丢弃候选的 semantic × rerank 超过 S 内所有候选的 rerank 组合，
// 于是 shortBest ≠ fullBest。没有任何**只依赖 semantic**的选择规则能对全部
// rerank 赋值保住 top-1（保持语义降序前缀还有一个额外好处：入参已经排好序，
// 不必再算 rerank 也无法算——rerank 在 timedRerank 之后才被写入）。
//
// 已知代价：语义分不在前 k 的候选一次都不会被交叉编码器看到。缓解办法只有
// 调大 rerank_candidates，而那是已被实测权衡掉的延迟取舍（见 config 注释里
// r=2/3/5 的 Recall 与 P95 观测值），不在本函数内解决。
//
// 入参保持只读；返回的切片与入参共享底层数组，调用方不得再修改。
func shortlistForRerank(candidates []semanticCandidate, k int) []semanticCandidate {
	if k <= 0 {
		return nil
	}
	if len(candidates) <= k {
		return candidates
	}
	return candidates[:k]
}

// finalizeCandidates fuses the semantic probability with the reranker
// probability and orders the candidate set by the result.
func finalizeCandidates(candidates []semanticCandidate) {
	for i := range candidates {
		candidates[i].score = candidates[i].semantic * candidates[i].rerank
	}
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].score > candidates[j].score })
}

// semanticMargin is top-1 minus the best candidate carrying a *different*
// answer. Complete chat responses may differ only in recognized transport
// metadata; unsupported formats retain their original byte identity. With no
// competing answer the margin is the top-1 score itself.
func semanticMargin(candidates []semanticCandidate) float64 {
	if len(candidates) == 0 {
		return 0
	}
	best := candidates[0].score
	var bestIdentity []byte
	var identified, attempted bool
	for _, c := range candidates[1:] {
		if bytes.Equal(c.entry.Value, candidates[0].entry.Value) {
			continue
		}
		if !attempted {
			bestIdentity, identified = semanticAnswerIdentity(candidates[0].entry.Value)
			attempted = true
		}
		if identified {
			if identity, ok := semanticAnswerIdentity(c.entry.Value); ok && bytes.Equal(identity, bestIdentity) {
				continue
			}
		}
		return best - c.score
	}
	return best
}

// rerank accepts the commonly used {results:[{index,relevance_score}]},
// {data:[{index,score}]} and TEI's bare [{index,score}] contracts. A malformed
// response is a dependency failure, never a reason to guess an answer.
//
// The returned value is the cross-encoder's RAW score.  Measured against the
// local bge-reranker-base behind llama.cpp (/rerank), that value is a logit,
// not a probability: repeated probes returned +10.00, +7.86, +6.62, +2.99,
// +1.04, -0.38 and -10.19.  The previous `clamp01` therefore mapped every
// positive score to 1.0 and every negative one to 0.0 and destroyed the
// separation between candidates.  The raw logit is kept unchanged and mapped
// with a continuous, strictly monotone sigmoid.
func rerank(ctx context.Context, service SemanticServiceOptions, query string, candidates []semanticCandidate) error {
	return rerankWithClient(ctx, service, query, candidates, semanticHTTPClient(service))
}

func rerankWithClient(ctx context.Context, service SemanticServiceOptions, query string, candidates []semanticCandidate, client *http.Client) error {
	if len(candidates) == 0 {
		return nil
	}
	docs := make([]string, len(candidates))
	for i, c := range candidates {
		docs[i] = c.entry.Question + "\n" + c.entry.Evidence
	}
	// Cohere-compatible rerankers use documents, while TEI uses texts. Sending
	// both equivalent string lists keeps the configured service interchangeable;
	// compliant servers ignore the field they do not consume.
	body, _ := json.Marshal(map[string]any{"model": service.Model, "query": query, "documents": docs, "texts": docs})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if service.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+service.APIKey)
	}
	finishObservation := semanticObserveRPC(ctx)
	defer finishObservation()
	semanticRecordRPC(ctx, semanticRPCRerank)
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("reranker HTTP %d", resp.StatusCode)
	}
	var decoded struct {
		Results []struct {
			Index int     `json:"index"`
			Score float64 `json:"relevance_score"`
		} `json:"results"`
		Data []struct {
			Index int     `json:"index"`
			Score float64 `json:"score"`
		} `json:"data"`
	}
	raw, err := readSemanticResponse(resp, service.MaxResponseBytes)
	if err != nil {
		return err
	}
	var tei []struct {
		Index int     `json:"index"`
		Score float64 `json:"score"`
	}
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &tei); err != nil {
			return err
		}
	} else if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	seen := 0
	assign := func(index int, logit float64) {
		if index < 0 || index >= len(candidates) {
			return
		}
		candidates[index].logit = logit
		candidates[index].rerank = rerankProbability(logit)
		seen++
	}
	for _, r := range decoded.Results {
		assign(r.Index, r.Score)
	}
	for _, r := range decoded.Data {
		assign(r.Index, r.Score)
	}
	for _, r := range tei {
		assign(r.Index, r.Score)
	}
	if seen == 0 {
		return errors.New("reranker 未返回候选分数")
	}
	// A candidate the service did not score keeps rerank == 0, which ranks it
	// last and fails the absolute gate; a partial response never promotes an
	// unscored candidate.
	return nil
}

// rerankProbability maps a raw cross-encoder logit to (0,1) continuously.
// Nothing is truncated, so candidate ordering and separation survive the
// mapping; a NaN score is treated as "no evidence" rather than as a hit.
func rerankProbability(logit float64) float64 {
	if math.IsNaN(logit) {
		return 0
	}
	if logit >= 0 {
		return 1 / (1 + math.Exp(-logit))
	}
	e := math.Exp(logit)
	return e / (1 + e)
}

// semanticClients keeps one HTTP client per L3 dependency so that consecutive
// L3 queries reuse a keep-alive connection instead of opening a new one.
//
// The previous implementation built `&http.Client{Timeout: ...}` inside every
// call.  A fresh client means a fresh Transport, so every embedding and every
// rerank paid a TCP handshake again, and the closed sockets piled up in
// TIME_WAIT on a query-per-request workload.  Reuse is the cheapest latency win
// available here and it changes no score, threshold or judgment.
//
// The key is endpoint + timeout, so two configured services with different
// budgets never share a client, and a profile worker racing a request path
// cannot inherit the other's timeout.  The map is bounded by the number of
// configured endpoints, so it needs no eviction.
var semanticClients sync.Map // map[string]*http.Client

func semanticHTTPClient(service SemanticServiceOptions) *http.Client {
	key := service.Endpoint + "\x00" + service.Timeout.String()
	if c, ok := semanticClients.Load(key); ok {
		return c.(*http.Client)
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	client := &http.Client{Timeout: service.Timeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	actual, _ := semanticClients.LoadOrStore(key, client)
	return actual.(*http.Client)
}

// Malformed Location headers fail before CheckRedirect runs. Do not expose
// those target URLs in dependency errors; retain causes for cancellation checks.
type semanticHTTPError struct{ cause error }

func (e semanticHTTPError) Error() string { return "semantic dependency HTTP request failed" }
func (e semanticHTTPError) Unwrap() error { return e.cause }

func doSemanticHTTP(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := client.Do(req)
	if err != nil {
		return nil, semanticHTTPError{cause: err}
	}
	return resp, nil
}

func embed(ctx context.Context, service SemanticServiceOptions, input string) ([]float64, error) {
	return embedWithClient(ctx, service, input, semanticHTTPClient(service))
}

func embedWithClient(ctx context.Context, service SemanticServiceOptions, input string, client *http.Client) ([]float64, error) {
	input = semanticModelQuestion(input)
	body, _ := json.Marshal(map[string]any{"model": service.Model, "input": input})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if service.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+service.APIKey)
	}
	finishObservation := semanticObserveRPC(ctx)
	defer finishObservation()
	semanticRecordRPC(ctx, semanticRPCEmbedding)
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("embedding HTTP %d", resp.StatusCode)
	}
	var decoded struct {
		Data []struct {
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := decodeSemanticResponse(resp, service.MaxResponseBytes, &decoded); err != nil {
		return nil, err
	}
	if len(decoded.Data) == 0 || len(decoded.Data[0].Embedding) == 0 {
		return nil, errors.New("embedding 响应为空")
	}
	return decoded.Data[0].Embedding, nil
}

func semanticEntryFrom(in SemanticInput, knowledge string, contextTokens int, guardedInteger ...bool) semanticEntry {
	var dialogue semanticDialogue
	if in.prepared != nil && sha256.Sum256(in.NormalizedMessages) == in.prepared.digest {
		dialogue = in.prepared.dialogue
	} else {
		dialogue = semanticTexts(in.NormalizedMessages)
	}
	if contextTokens > 0 {
		dialogue.Prompt = clipSemanticText(dialogue.Prompt, contextTokens)
		dialogue.Evidence = clipSemanticText(dialogue.Evidence, contextTokens)
		dialogue.Session = clipSemanticText(dialogue.Session, contextTokens)
	}
	slots := extractSlots(semanticSafetyQuestion(dialogue.Question) + "\n" + dialogue.Evidence)
	setSemanticQuestionFactSlot(slots, dialogue.Question)
	entry := semanticEntry{TenantScope: semanticScope(in.TenantID), ModelScope: semanticScope(in.Model), RevisionScope: semanticScope(in.ModelRevision), KnowledgeScope: semanticScope(knowledge), ConstraintScope: generationScope(in.Parameters), ExtraScope: semanticMapScope(in.Extra), PromptScope: semanticScope(dialogue.Prompt), Question: dialogue.Question, Evidence: dialogue.Evidence, Session: dialogue.Session, Slots: slots}
	entry.taskContextFree = dialogue.Evidence == "" && dialogue.Session == ""
	entry.guardedIntegerProof = len(guardedInteger) != 0 && guardedInteger[0]
	applySemanticTaskQuantifier(entry, slots)
	entry.Slots = semanticEntryQuestionFactSlots(entry)
	return entry
}
func sameSemanticFence(a, b semanticEntry) bool {
	return a.TenantScope == b.TenantScope && a.ModelScope == b.ModelScope && a.RevisionScope == b.RevisionScope && a.KnowledgeScope == b.KnowledgeScope && a.ConstraintScope == b.ConstraintScope && a.ExtraScope == b.ExtraScope && a.PromptScope == b.PromptScope
}
func semanticScope(v string) string { return ShortHash(v, 32) }
func semanticMapScope(v map[string]string) string {
	b, _ := json.Marshal(v)
	return ShortHash(string(b), 32)
}
func generationScope(p GenerationParams) string {
	b, _ := json.Marshal(p)
	return ShortHash(string(b), 32)
}

// semanticRecordKey 是「一道题」的身份，而不是「一段原文」的身份。
//
// 判定链路的**每一步**都已经用规范身份而不是原文：
//   - embedding 的 singleflight 键、rerank 记忆键：semanticModelQuestion
//   - 槽位与安全问句：semanticSafetyQuestion
//   - 命中后的目标一致性复核：topic / count / ordinal / maximum 四元组
//
// 唯独**存储身份**用的是原文加答案字节，于是同一道题的不同改写被存成互不相干
// 的多条记录，每条自带一份答案。后果是 top-1 / top-2 的 margin 门把它们当成
// 「两个不同的答案在竞争」——2026-10-29 的预热组里 2610 条重复请求有 1251 条
// 死在 low_margin，占全部重复未命中的 47.9%，而这些竞争者其实是同一道题。
//
// 这里让存储身份与判定身份对齐：同一道题只留一条记录。
//
// maximum（「控制在三条以内」）是**主张范围**，必须留在身份里：它与「要三个要点」
// 不是同一个主张，而目标一致性复核会把二者判为不匹配。若不区分，一条「以内」
// 记录会覆盖一条普通记录，把后来的普通请求全部打成 target_mismatch。
func semanticRecordKey(e semanticEntry) string {
	key := semanticModelQuestion(e.Question)
	if summary, ok := semanticSummaryRequest(e.Question); ok && summary.maximum {
		key += "\x00maximum"
	}
	return key
}

const semanticProfileIdentityVersion = "v2"

func semanticID(e semanticEntry) string {
	// Ordered JSON strings frame every input and separate the new identity
	// domain from legacy IDs, including when ExtraScope is empty.
	identity, _ := json.Marshal([]string{
		"routecache/semantic-profile/" + semanticProfileIdentityVersion,
		e.TenantScope, e.ModelScope, e.RevisionScope, e.KnowledgeScope,
		e.ConstraintScope, e.ExtraScope, e.PromptScope, semanticRecordKey(e), e.Evidence,
	})
	digest := sha256.Sum256(identity)
	id := hex.EncodeToString(digest[:])
	// Qdrant point IDs accept UUIDs (or integers), not arbitrary hashes.
	return id[:8] + "-" + id[8:12] + "-" + id[12:16] + "-" + id[16:20] + "-" + id[20:32]
}
func cloneSemanticEntry(e semanticEntry) semanticEntry {
	e.Vector = append([]float64(nil), e.Vector...)
	e.Value = append([]byte(nil), e.Value...)
	cp := make(map[string]string, len(e.Slots))
	for k, v := range e.Slots {
		cp[k] = v
	}
	e.Slots = cp
	return e
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// semanticProfileEntries splits long evidence into overlapping profiles.  The
// input token settings are converted with the same conservative four-rune
// approximation used by clipSemanticText; they bound storage and worker cost
// but never change the original request sent to an upstream model.
func semanticProfileEntries(base semanticEntry, chunkTokens, overlapTokens int) []semanticEntry {
	chunks := semanticEvidenceChunks(base.Evidence, chunkTokens, overlapTokens)
	if len(chunks) == 0 {
		chunks = []string{base.Evidence}
	}
	out := make([]semanticEntry, 0, len(chunks))
	for _, evidence := range chunks {
		e := base
		e.Evidence = evidence
		e.Slots = extractSlots(semanticSafetyQuestion(e.Question) + "\n" + evidence)
		setSemanticQuestionFactSlot(e.Slots, e.Question)
		applySemanticTaskQuantifier(e, e.Slots)
		e.Slots = semanticEntryQuestionFactSlots(e)
		out = append(out, e)
	}
	return out
}

func semanticEvidenceChunks(text string, chunkTokens, overlapTokens int) []string {
	if text == "" || chunkTokens <= 0 {
		return nil
	}
	runes := []rune(text)
	size, overlap := chunkTokens*4, overlapTokens*4
	if len(runes) <= size {
		return []string{text}
	}
	step := size - overlap
	out := make([]string, 0, (len(runes)+step-1)/step)
	for start := 0; start < len(runes); start += step {
		end := start + size
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, string(runes[start:end]))
		if end == len(runes) {
			break
		}
	}
	return out
}

// semanticDialogue is the L3 view of a request.  The four parts have distinct
// jobs and must never be mixed:
//
//   - Question: the last user message.  The only retrieval query.
//   - Prompt: every system/developer message.  It is byte-identical across one
//     application's requests, so it is an isolation scope, never a score.
//   - Evidence: tool-role content — knowledge the gateway did not author and
//     that genuinely varies per request.  Without tool messages there is no
//     evidence signal, so evidence scores 0 rather than a free 1.0.
//   - Session: prior conversation (turns before the last user message).  It
//     never contains the current question, which used to be scored twice.
type semanticDialogue struct {
	Question, Prompt, Evidence, Session string
}

// Decode directly from the JSON decoder's input slice instead of first copying
// each content into a RawMessage. messageText retains the existing string and
// multimodal rules, and its returned strings own their decoded bytes.
type semanticMessageText string

func (text *semanticMessageText) UnmarshalJSON(raw []byte) error {
	*text = semanticMessageText(messageText(raw))
	return nil
}

func semanticTexts(raw []byte) semanticDialogue {
	var messages []struct {
		Role    string              `json:"role"`
		Content semanticMessageText `json:"content"`
	}
	if json.Unmarshal(raw, &messages) != nil {
		return semanticDialogue{}
	}
	texts := make([]string, 0, len(messages))
	roles := make([]string, 0, len(messages))
	lastUser := -1
	for _, m := range messages {
		text := strings.TrimSpace(string(m.Content))
		if text == "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(m.Role))
		texts = append(texts, text)
		roles = append(roles, role)
		if role == "user" {
			lastUser = len(texts) - 1
		}
	}
	// A request without a user turn has no retrievable question.  Treating the
	// last arbitrary message as one would let a system-only request search the
	// index with an instruction string.
	if lastUser < 0 {
		return semanticDialogue{}
	}
	out := semanticDialogue{Question: texts[lastUser]}
	systemParts := make([]string, 0, 2)
	evidenceParts := make([]string, 0, 2)
	priorParts := make([]string, 0, len(texts))
	for i, text := range texts {
		switch {
		case roles[i] == "system" || roles[i] == "developer":
			systemParts = append(systemParts, text)
		case roles[i] == "tool" || roles[i] == "function":
			evidenceParts = append(evidenceParts, text)
		case i < lastUser:
			priorParts = append(priorParts, roles[i]+":"+text)
		}
	}
	out.Prompt = strings.Join(systemParts, "\n")
	out.Evidence = strings.Join(evidenceParts, "\n")
	out.Session = strings.Join(priorParts, "\n")
	return out
}

// clipSemanticText applies the configured context budget without requiring a
// model tokenizer on the hot path. It keeps both ends so recent turns and the
// opening system evidence are represented; the configured token value is only
// an approximate rune budget (four runes per token), never a hidden threshold.
func clipSemanticText(text string, tokens int) string {
	limit := tokens * 4
	if limit <= 0 || len(text) <= limit || utf8.RuneCountInString(text) <= limit {
		return text
	}
	head := limit / 2
	if !utf8.ValidString(text) {
		// Keep the original replacement-rune semantics for malformed input.
		runes := []rune(text)
		return string(runes[:head]) + "\n[...context clipped...]\n" + string(runes[len(runes)-(limit-head):])
	}
	start, end := 0, len(text)
	for i := 0; i < head; i++ {
		_, size := utf8.DecodeRuneInString(text[start:])
		start += size
	}
	for i := 0; i < limit-head; i++ {
		_, size := utf8.DecodeLastRuneInString(text[:end])
		end -= size
	}
	return text[:start] + "\n[...context clipped...]\n" + text[end:]
}

func messageText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var b strings.Builder
	for _, p := range parts {
		if p.Type == "text" {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// Typed key slots (the primary safety mechanism of L3)
//
// The previous implementation collected one flat bag of regex hits, so
// "退款上限 100 元" and "退款上限 200 元" both reduced to the same token set and
// looked compatible.  Measured on this machine, neither the embedding cosine
// (真改写 0.819–0.914 vs 错答对 0.873–0.980) nor the bge-reranker-base logit
// (真改写 +6.10/+6.62 vs 错答对 +1.04…+7.86) separates the two classes, so the
// typed slot gate — not the thresholds — is what makes the judgment safe.
//
// Every slot is typed and canonicalised.  A differing value of the same type, a
// differing unit, a one-sided critical slot, or a flipped negation is a hard
// conflict that returns to origin before embedding or reranking is consulted.
// ---------------------------------------------------------------------------

type semanticSlotKind string

const (
	slotAmount       semanticSlotKind = "amount"        // 100 元 / 200 美元 / $30
	slotPercent      semanticSlotKind = "percent"       // 50% / 99.99%
	slotDuration     semanticSlotKind = "duration"      // 30 秒 / 5 分钟 / 200ms（统一折算成秒）
	slotQuantity     semanticSlotKind = "quantity"      // 1000
	slotUnit         semanticSlotKind = "unit"          // token / 字符 / 字节 / 请求
	slotMagnitude    semanticSlotKind = "magnitude"     // 百万 / 千 / 十亿（数量级）
	slotRate         semanticSlotKind = "rate"          // 每秒 / 每分钟 / 每小时
	slotQuantifier   semanticSlotKind = "quantifier"    // 只/少量/一次（限制） vs 全部/完整/任何（不限制）
	slotCacheLayer   semanticSlotKind = "cache_layer"   // L1 / L2 / 第二级 / 进程内 / 跨副本
	slotFact         semanticSlotKind = "question_fact" // requested subject/layer/property, or ambiguous
	slotTaskRelation semanticSlotKind = "task_relation" // complete role-bound task, or ambiguous
	slotLayerOrder   semanticSlotKind = "layer_order"   // 先 L1 再 L2
	slotVersion      semanticSlotKind = "version"       // v2 / version 2 / 2.1.4 / 1.27
	slotDate         semanticSlotKind = "date"          // 2025-01-01 / 2025年1月1日
	slotClock        semanticSlotKind = "clock"         // 10:30 / 上午 9 点
	slotEndpoint     semanticSlotKind = "endpoint"      // /admin/models / X-Cache-Layer
	slotModel        semanticSlotKind = "model"         // qwen2.5-14b-instruct / NVMe / A100 / 10Gbps / x86_64
	slotProduct      semanticSlotKind = "product"       // routecache_ / MAAS_GATEWAY_ / gateway
	slotTier         semanticSlotKind = "tier"          // P0 / info / 二级 / 金牌
	slotEntity       semanticSlotKind = "entity"        // Qdrant / 华东 / 英伟达 / 张伟
	slotNegation     semanticSlotKind = "negation"      // true / false
	// slotTarget 是**名词性目标词**：一句话问的是对象的哪一面（要点 / 风险 /
	// 步骤 / 前提 …）。它**不参与命中前的硬门**，只参与命中后的目标一致性复核，
	// 原因见 semanticTargetConsistencyRules：普通名词在同义改写里经常只出现在
	// 一侧，按「一侧缺失即冲突」会打死真改写。
	slotTarget semanticSlotKind = "target"
)

// semanticSlotRule 定义每种槽位的冲突口径。
//
//	oneSided=true      —— 「关键取值」：一侧有值而另一侧没有就是冲突。
//	                      例：数值、金额、单位、日期、型号、接口路径、等级、实体。
//	                      知识库里的取值必须逐字兼容，「没提」不等于「一样」。
//	oneSidedQuery=true —— 「方向性关键取值」：只有**查询侧**出现而条目侧缺失才算
//	                      冲突。用于量词强度与缓存层级：问「只有 L1 命中会返回
//	                      旧数据吗？」时，条目若只是泛泛地说「缓存命中会返回旧
//	                      数据」，答案不覆盖这个更窄的主张；反过来，条目带限制
//	                      而查询是泛问则仍可回放（「所有副本共用吗」对「跨副本
//	                      共享」）。
//	两者皆 false       —— 「语境修饰」：只有两侧都出现且不一致才算冲突。
//	                      例：缓存层级、数量级、速率。真改写经常省略它们
//	                      （「跨副本那一层的存活时间」省掉了 L2），按一侧缺失
//	                      即拒绝会把真改写全部打成回源。
type semanticSlotRule struct {
	kind          semanticSlotKind
	oneSided      bool
	oneSidedQuery bool
}

var semanticSlotRules = []semanticSlotRule{
	{slotAmount, true, false}, {slotPercent, true, false}, {slotDuration, true, false},
	{slotQuantity, true, false}, {slotUnit, true, false},
	{slotVersion, true, false}, {slotDate, true, false}, {slotClock, true, false},
	{slotEndpoint, true, false}, {slotModel, true, false}, {slotProduct, true, false},
	{slotTier, true, false}, {slotLayerOrder, true, false},
	{slotMagnitude, false, false}, {slotRate, false, false},
	// quantifier 是**带程度的**量词强度，不是二值极性。「只允许降级一次」与
	// 「只放行少量探测流量」都含「只」，但 `once` 与 `some` 是强度不同的主张；
	// 「放行全部流量」与「完整缓存下来」也是 `all` 与 `complete` 的差别。
	// 压成单个布尔值就等于把这三类硬负样本放行（实测各贡献 1 条误命中）。
	{slotQuantifier, false, true},
	// cache_layer 是语境修饰，但**方向性**：查询写明了层级而条目没有，就不能回放
	// ——「L2 缓存 TTL 是 30 秒」曾被回放成一条只写了「超时时间是 30 秒」的条目
	// 的答案，这是错答级缺陷。反过来（条目写了 L2、查询省略层级）仍然放行，
	// 因为真改写会省略它。
	{slotCacheLayer, false, true},
	// unit 是「关键取值」：条目「200 请求每秒」与查询「200」不能因为都写了 200
	// 就被当成同一个问题（实测：把「租户 QPS 上限 200」回放成「网关吞吐 200 请求
	// 每秒」的答案）。代价是「每秒最多发 100 次请求」这类补上单位的问法会回源，
	// 属于保守方向的代价。
	// entity 也只在两侧都出现时比较：条目「Qdrant 集合名是 routecache-l3-dev」的
	// 真改写会说「开发环境的向量集合叫 routecache-l3-dev 吗？」——主题词 Qdrant
	// 被省略了，但型号槽位仍然把两者锁在一起。取值不同（Qdrant 对 Redis）照样拦。
	{slotEntity, false, false},
	{slotTaskRelation, true, false},
}

// slotTarget **刻意不在 semanticSlotRules 里**：这张表是命中前的硬门口径，
// 而普通名词一旦入硬门就会按「一侧缺失即冲突」判死——同义改写里主题词经常只出现
// 在一侧（「这个主题的主要步骤有哪些」对「推进这个主题要分几步走」）。它的落点是
// 命中后的目标一致性复核，见 semanticTargetConsistencyRules。新增词表项时不要
// 顺手把它搬进上面这张表。

// slotAtomRE 一次扫描出全部原子槽位。顺序即优先级：日期、时间、金额、百分比、
// 时长、版本、层级、接口路径必须先于通用拉丁词元与裸数字，否则「100 元」会被
// 拆成 quantity=100、「/admin/models」会被拆成两个普通单词。
// 只保留命名分组，内部一律用非捕获分组，这样「第一个参与匹配的分组」就是命中的
// 槽位类型。
var slotAtomRE = regexp.MustCompile(`(?i)` +
	`(?P<date>\d{4}\s*[-/年]\s*\d{1,2}\s*[-/月]\s*\d{1,2}\s*日?)` + `|` +
	`(?P<clock>\d{1,2}\s*[:：]\s*\d{1,2})` + `|` +
	`(?P<clockcn>(?:上午|下午|凌晨|中午|晚上|早上)?\s*\d{1,2}\s*点(?:\s*\d{1,2}\s*分)?)` + `|` +
	`(?P<amount>\d+(?:\.\d+)?\s*(?:元|块钱|人民币|美元|美金|欧元|日元|港币|usd|cny|rmb|eur|jpy|hkd|\$|＄|￥))` + `|` +
	`(?P<percent>\d+(?:\.\d+)?\s*%)` + `|` +
	`(?P<duration>\d+(?:\.\d+)?\s*(?:毫秒|微秒|纳秒|皮秒|秒钟|秒|分钟|小时|天|周|个月|ms|msec|us|µs|ns|sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|s|h|d))` + `|` +
	`(?P<version>\b(?:版本|version|ver|v)\s*\.?\s*\d+(?:\.\d+)*\b)` + `|` +
	`(?P<semver>\b\d+(?:\.\d+){1,3}\b)` + `|` +
	`(?P<layer>\bl[1-4]\b)` + `|` +
	`(?P<path>/(?:[a-z0-9][a-z0-9._-]*/)*[a-z0-9][a-z0-9._-]*)` + `|` +
	`(?P<token>(?:[a-z][a-z0-9._+#-]*|[0-9][0-9._+#-]*[a-z][a-z0-9._+#-]*))` + `|` +
	`(?P<number>\d+(?:\.\d+)?)`)

// slotUnitRE 读取数字后面紧跟的计量单位。分类词（个/条/次…）先吃掉，再看单位
// 是否在词表里；词表之外的词一律不算单位，避免把「5 次后打开」的「后打开」当成
// 单位造成假冲突。
var slotUnitRE = regexp.MustCompile(`^\s*(?:个|条|项|只|种|次|份|张|名|位|台|块|行|页|节|层|轮|遍)?\s*([a-z]{1,12}|[\p{Han}]{1,4})`)

// Only this adjacent, complete mathematical statement makes "两" redundant:
// the two explicitly written endpoints already define the closed interval.
// Device endpoints, open intervals, incomplete phrases and actual values of 2
// remain ordinary quantities. The capture is the redundant numeral alone.
var semanticClosedIntervalEndpointCountRE = regexp.MustCompile(`闭区间(?:是|为)?\s*[\[［]\s*[-+]?\d+(?:\.\d+)?\s*[,，]\s*[-+]?\d+(?:\.\d+)?\s*[\]］]\s*[,，;；]\s*(两)端(?:都|均)包含\s*(?:[。；;！!?？]|$)`)

// semanticUnitTerms 把同一计量单位的不同写法归一到唯一值。
var semanticUnitTerms = map[string]string{
	"token": "token", "tokens": "token", "令牌": "token",
	"char": "字符", "chars": "字符", "character": "字符", "characters": "字符", "字符": "字符", "字": "字符",
	"byte": "字节", "bytes": "字节", "字节": "字节",
	"word": "词", "words": "词", "词": "词",
	"kb": "kb", "mb": "mb", "gb": "gb", "tb": "tb", "pb": "pb",
	"qps": "qps", "rps": "rps", "tps": "tps", "iops": "iops",
	"req": "请求", "reqs": "请求", "request": "请求", "requests": "请求", "请求": "请求",
	"query": "查询", "queries": "查询", "查询": "查询",
	"conn": "连接", "connection": "连接", "connections": "连接", "连接": "连接",
	"row": "行", "rows": "行", "行": "行", "line": "行", "lines": "行",
	"item": "条", "items": "条", "record": "条", "records": "条", "条": "条",
	"page": "页", "pages": "页", "页": "页",
	"file": "文件", "files": "文件", "文件": "文件",
	"sample": "样本", "samples": "样本", "样本": "样本",
	"epoch": "轮", "epochs": "轮", "轮": "轮", "遍": "遍",
	"batch": "批次", "batches": "批次", "批次": "批次",
	"step": "步", "steps": "步", "步": "步",
	"shard": "分片", "shards": "分片", "分片": "分片",
	"core": "核", "cores": "核", "核": "核",
	"gpu": "gpu", "gpus": "gpu", "npu": "npu",
	"node": "节点", "nodes": "节点", "节点": "节点",
	"instance": "实例", "instances": "实例", "实例": "实例",
	"replica": "副本", "replicas": "副本", "副本": "副本",
	"thread": "线程", "threads": "线程", "线程": "线程",
	"dim": "维度", "dims": "维度", "dimension": "维度", "dimensions": "维度", "维度": "维度",
	"vector": "向量", "vectors": "向量", "向量": "向量",
	"层": "层", "级": "级", "台": "台", "块": "块", "节": "节", "项": "项", "种": "种", "只": "只", "名": "名", "位": "位", "张": "张", "份": "份",
}

// semanticTechStopwords 是高频技术缩写与通用词。它们在同一类问题的不同问法里
// 经常只出现在一侧（「Embedding 模型是 …」对「向量化用的是 …」，「SSE 的完整
// 内容」对「流式响应」），当成取值槽位会造成假冲突，因此不参与硬门。
var semanticTechStopwords = map[string]struct{}{
	"ai": {}, "api": {}, "cdn": {}, "ci": {}, "cli": {}, "cpu": {}, "csv": {}, "db": {},
	"dns": {}, "ewma": {}, "gpu": {}, "grpc": {}, "html": {}, "http": {}, "https": {},
	"id": {}, "iops": {}, "ip": {}, "json": {}, "k8s": {}, "l1": {}, "l2": {}, "l3": {},
	"l4": {}, "llm": {}, "mcp": {}, "ml": {}, "npu": {}, "ocr": {}, "os": {}, "pdf": {},
	"pprof": {}, "qps": {}, "rag": {}, "ram": {}, "rest": {}, "rom": {}, "rps": {},
	"rsa": {}, "sdk": {}, "sla": {}, "sql": {}, "sse": {}, "ssl": {}, "tls": {},
	"tpot": {}, "ttft": {}, "ttl": {}, "ui": {}, "url": {}, "uri": {}, "utc": {},
	"vm": {}, "xml": {}, "yaml": {},
}

// semanticModelSynonyms 把中文写法归一到型号取值：真改写会用中文说同一个型号
// （「万兆网卡」= 10Gbps），而硬负样本换的是另一个型号。
//
// 注意「固态盘」故意不在表内：它是主题词，真改写会省略（「存储介质是 NVMe 吗？」），
// 把它当成关键取值会把真改写打成回源。
var semanticModelSynonyms = map[string]string{
	"万兆": "10gbps", "千兆": "1gbps", "百兆": "100mbps",
	"机械硬盘": "hdd", "机械盘": "hdd",
}

// semanticProductNames 是知识库自有的产品 / 组件 / 服务专名。它们必须参与硬门：
// 「组件名是 gateway」与「组件名是 routecache」是两件不同的事。
var semanticProductNames = map[string]string{
	"gateway": "gateway", "routecache": "routecache", "maas": "maas",
	"maas-smart-gateway": "maas-smart-gateway",
	"vllm-server":        "vllm-server", "mock-backend": "mock-backend", "tgi-server": "tgi-server",
}

// semanticTierNames 是等级 / 优先级 / 日志级别的取值词表。
var semanticTierNames = map[string]string{
	"p0": "p0", "p1": "p1", "p2": "p2", "p3": "p3",
	"trace": "trace", "debug": "debug", "info": "info", "warn": "warn",
	"warning": "warn", "error": "error", "fatal": "fatal",
	"金牌": "金牌", "银牌": "银牌", "铜牌": "铜牌",
}

// semanticEntityTerms 是知识库的实体词表：向量库 / 地域 / 厂商 / 联系人。
// 实体是「关键取值」——词表里的取值不同就是不同的问题。
//
// 这张表按知识库生成、随知识库演进，是 L3 唯一依赖领域词表的地方；未知实体不会
// 被误判成槽位（宁可不拦，也不拦错真改写）。生产环境应把它改成随知识库一起下发的
// 配置，这需要 M0 新增字段（已在 cache.md 的变更记录登记）。
var semanticEntityTerms = map[string][]string{
	"qdrant": {"qdrant"}, "redis": {"redis"}, "milvus": {"milvus"},
	"华东": {"华东"}, "华北": {"华北"}, "华南": {"华南"},
	"英伟达": {"英伟达"}, "华为": {"华为"}, "寒武纪": {"寒武纪"},
	"张伟": {"张伟"}, "李娜": {"李娜"}, "王强": {"王强"}, "陈静": {"陈静"},
	"赵敏": {"赵敏"}, "孙磊": {"孙磊"}, "周涛": {"周涛"},
}

// semanticTargetTerms 是「名词性目标词」词表：一句话问的是对象的哪一面。
// 「这个主题的主要步骤有哪些」与「这个主题的主要风险有哪些」在嵌入余弦与重排
// logit 上都无法区分（两个区间本来就重叠），差别只落在最后这个名词上。
//
// 词表**只服务命中后的目标一致性复核**，不进命中前的硬门（见 slotTarget 的定义）。
// 收录标准是「在问句里承担目标角色、在陈述句里罕见」的抽象名词；「数据」「信息」
// 这类在任何句子里都出现的词不收——它们参与比较只会制造假冲突。
//
// 与实体词表一样，这张表随知识库演进；生产环境应随知识库一起下发（需要 M0 新增
// 字段，已在 cache.md 的变更记录登记）。
var semanticTargetTerms = []string{
	"要点", "重点", "风险", "隐患", "步骤", "环节", "阶段", "顺序", "前提", "条件",
	"优势", "好处", "劣势", "缺点", "限制", "局限", "约束", "目的", "目标", "收益",
	"代价", "成本", "原因", "理由", "后果", "影响", "参数", "返回值", "字段", "默认值",
	"能力", "功能", "特性", "职责", "作用", "用途", "依赖", "端点", "超时", "变量",
	"结论", "章节", "更新", "口径", "标签", "容量", "延迟", "状态", "转移", "权重",
	"惩罚", "模块", "边界", "构成", "分布", "工具", "指标", "级别", "算法", "窗口",
	"哈希", "冲突", "路径", "跳数", "类型", "处理", "变更", "缺陷", "占用", "生命周期",
	"输入", "输出", "层级", "失效", "同步",
	"规则", "例外", "标识", "有效期", "头部", "比例", "偏差", "来源", "判据", "盲区",
	"瓶颈", "原理", "原则", "里程碑", "机制", "架构", "结构", "方案", "策略", "标准",
	"门槛", "阈值", "范围", "场景", "案例", "示例",
}

// slotTargetAlternation 按长度降序拼出词表交替式：长词必须在前，否则「更新周期」
// 会先被「更新」吃掉、「返回值」会先被「返回」吃掉。
func slotTargetAlternation() string {
	terms := append([]string(nil), semanticTargetTerms...)
	sort.SliceStable(terms, func(i, j int) bool {
		return len([]rune(terms[i])) > len([]rune(terms[j]))
	})
	return strings.Join(terms, "|")
}

// slotTargetCueRE / slotTargetTailRE 是 slotTarget 的两种触发形态，都刻意很窄：
//   - 修饰词直接前置：「主要步骤」「核心风险」「关键前提」；
//   - 目标词后紧跟疑问 / 列举尾：「要点是什么」「步骤有哪些」「容量是多少」。
//
// 为什么必须窄：主题词只出现在一侧是**同义改写的常态**（「这个主题的主要步骤有哪些」
// 对「推进这个主题要分几步走」），看到词表命中就产出槽位，会让 slotTarget 在命中后
// 复核里把这些真改写全部打成冲突。实测 echo32 语料 96 条留出集真改写里「主要」
// 出现 0 次，命中这两种形态的全部是普通负样本。
var (
	slotTargetCueRE  = regexp.MustCompile(`(?:主要|核心|关键|重要|常见|典型|根本|直接)(` + slotTargetAlternation() + `)`)
	slotTargetTailRE = regexp.MustCompile(`(` + slotTargetAlternation() + `)(?:是什么|有哪些|是多少|是哪些|有多少|包括哪些|包含哪些|分为哪些|有哪些方面|分别是什么)`)
	// A quantified request also names its answer target: “三个要点。”
	// Keep this narrow; an incidental noun elsewhere in a sentence is not a target.
	slotTargetCountRE = regexp.MustCompile(`(?:[0-9零〇一二两三四五六七八九十百千万]+)\s*(?:个|条|项)(` + slotTargetAlternation() + `)(?:[。？！?，,\s]|$)`)
)

// 中文数词（含组合写法）是阿拉伯数字的**等价写法**，必须归一到同一个 canonical
// 取值——否则「三个周期」与「3 个周期」会被判成不同的关键取值，把真改写打成回源。
//
// 为什么必须单独扫一遍：slotAtomRE 的 12 个分支全部基于 `\d`，中文数词此前**没有
// 任何提取路径**。运行时实测：锚点句「网关连续失败三个周期后熔断」落库的槽位只有
// `{"negation":"false"}`，于是它与「五个周期」在硬门里完全等价，语义缓存把锚点的
// 答案回放给了变异句。同样的泄漏覆盖三 / 五 / 两 / 七 / 十 / 二十 / 五百一十二 /
// 一百零三这类全部写法。
//
// 归一口径与既有槽位逐字一致：数值走 canonicalNumber、时长走 canonicalDuration、
// 单位走同一个 unitAfter / semanticUnitTerms。这样「三个」与「3 个」得到同一个
// quantity，「三分钟」与「3 分钟」得到同一个 duration，「一万」与「10000」得到同一个
// magnitude/quantity。
var (
	// 进入数词串的字。「半」刻意不在（「半开」「半死」不是数量），「兆」「吉」也不在
	// （它们只作量级字，由 slotMagnitudeRE 负责）。
	slotCNNumeralRE = regexp.MustCompile(`[零一二两三四五六七八九十百千万亿]+`)
	// 数词后紧跟的时间单位：命中即折算成 duration，**不再**产出 quantity
	// ——否则「三分钟」会被拆成 quantity=3，而同一个时长换成「180 秒」就是
	// duration，两种写法会被判成冲突。「月」只在「个月」里算时间单位，
	// 避免把「四月」当成 4 个月的时长。
	slotCNDurationRE = regexp.MustCompile(`^\s*(?:个月|毫秒|微秒|纳秒|皮秒|秒钟|分钟|小时|天|周|秒)`)
	// 串中含量级字时，量级取值由组合解析给出（一万 → 10000、三万 → 30000），
	// 不能再让 slotMagnitudeRE 只按量级字给值——那正是「一万条」与「三万条」
	// 都取 10000 的泄漏来源。
	slotCNMagnitudeRE = regexp.MustCompile(`[千万亿]`)
	// 数词后面紧跟这些词时**不是数量**：「二进制」「十进制」里的数词是词的一部分。
	// 表按语料实测补充（echo32 的 tst-prd-component-p1「编译出来的二进制叫 gateway
	// 吗？」曾因此多出 quantity=2，被硬门判成与锚点冲突而回源）。
	slotCNNumeralSkipSuffix = []string{"进制"}
)

// 中文数词的三类字：数字字、节内单位（十/百/千）、节单位（万/亿）。
var (
	cnNumeralDigits     = map[rune]int64{'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
	cnNumeralSmallUnits = map[rune]int64{'十': 10, '百': 100, '千': 1000}
	cnNumeralSections   = map[rune]int64{'万': 10000, '亿': 100000000}
)

// Recognize whole numeral chains before binding a named cache layer. Unknown
// numerals and indefinite/comparative levels cannot prove a replay's scope.
const semanticCacheLevelNumerals = "零〇○一二两兩三四五六七八九十拾百佰千仟万萬亿億兆廿卅卌壹贰貳叁參肆伍陆陸柒捌玖"

// 中文层级写法：第 X 级 / 第 X 层 → 缓存层；其他 X 级 / 两道 → 审批等级。
var (
	slotLevelRE               = regexp.MustCompile(`第[一二三四][级层]|[一二三四]级|两道`)
	slotNamedCacheLevelRE     = regexp.MustCompile(`(?:第)?([0-9` + semanticCacheLevelNumerals + `]+)\s*[级层]\s*(?:共享|本地|内存|语义)?缓存`)
	slotCacheLevelQualifierRE = regexp.MustCompile(`(?:每|各|任|任意|任何|某|随便|高|低|多|少|上|下)(?:了)?$`)
	slotCacheLevelRelativeRE  = regexp.MustCompile(`(?:前|后|次|另|另外|前面|后面|上面|下面|上方|下方|相邻|附近)(?:的)?$`)
	slotCacheLevelDeicticRE   = regexp.MustCompile(`(?:这|那|此|该|本|同|上述|前述|下述|所述)$`)
	slotLayerLevelTerm        = map[string]string{"第一级": "l1", "第一层": "l1", "第二级": "l2", "第二层": "l2", "第三级": "l3", "第三层": "l3", "第四级": "l4", "第四层": "l4"}
	slotTierLevelTerm         = map[string]string{"一级": "一级", "二级": "二级", "三级": "三级", "四级": "四级", "两道": "二级"}
	slotLayerWordRE           = regexp.MustCompile(`进程内|本地内存|跨副本|跨实例|分布式`)
	slotLayerWordTerm         = map[string]string{"进程内": "l1", "本地内存": "l1", "跨副本": "l2", "跨实例": "l2", "分布式": "l2"}
	slotMagnitudeRE           = regexp.MustCompile(`千万|百万|十亿|百亿|万亿|亿|万|千|兆|吉`)
	slotMagnitudeTerm         = map[string]string{"千万": "10000000", "百万": "1000000", "十亿": "1000000000", "百亿": "10000000000", "万亿": "1000000000000", "亿": "100000000", "万": "10000", "千": "1000", "兆": "1000000", "吉": "1000000000"}
	slotRateRE                = regexp.MustCompile(`每秒|每分钟|每小时|每天|每周|每月`)
	slotRateTerm              = map[string]string{"每秒": "秒", "每分钟": "分", "每小时": "时", "每天": "天", "每周": "周", "每月": "月"}
	// 量词强度：长词在前，避免「第一个」被拆成「第一」+「个」之类。
	slotQuantifierRE   = regexp.MustCompile(`第一个|首块|首个|唯一|单一|单独|少量|少数|部分|个别|小批|大批|一次|一遍|全部|所有|全量|全都|一律|任何|任意|完整|总是|始终|从不|绝不|只|仅`)
	slotQuantifierTerm = map[string]string{
		"只": "only", "仅": "only", "唯一": "only", "单一": "only", "单独": "only",
		"少量": "some", "少数": "some", "部分": "some", "个别": "some",
		// 模糊批量：「先预热一小批请求」与「先预热一大批请求」的差别只有这一处，
		// 既不是数字也不是既有强度值，所以补一个 `many`——压成 some/all 都不准确
		// （「一大批」不是「全部」）。实测这是中文数词轴剩下的最后一条泄漏。
		"小批": "some", "大批": "many",
		"首块": "first", "首个": "first", "第一个": "first",
		"一次": "once", "一遍": "once",
		"全部": "all", "所有": "all", "全量": "all", "全都": "all", "一律": "all",
		"任何": "any", "任意": "any",
		"完整": "complete",
		"总是": "always", "始终": "always",
		"从不": "never", "绝不": "never",
	}
	// 顺序主张的提示词；没有它就不产出 layer_order。
	slotSequenceCueRE = regexp.MustCompile(`先|再|然后|之后|接着|依次|顺序|第一步|第二步`)
	// 断言边界：条件从句（…时 / …的话 / …的情况下）之后的才是被主张的内容。
	// 「所有实例都不可用时允许降级」主张的是「允许」，「不可用」只是条件。
	slotAssertionBoundaryRE = regexp.MustCompile(`的话|情况下|前提下|状态下|时`)
	// 这些词里的「时」不是条件从句标记。
	slotTimeWordBefore = map[string]struct{}{"小时": {}, "超时": {}, "同时": {}, "暂时": {}, "及时": {}, "按时": {}, "实时": {}, "此时": {}, "那时": {}, "何时": {}, "有时": {}, "耗时": {}, "定时": {}, "准时": {}, "届时": {}, "顿时": {}, "霎时": {}, "瞬时": {}}
	slotTimeWordAfter  = map[string]struct{}{"时间": {}, "时延": {}, "时长": {}, "时区": {}, "时时": {}, "时候": {}}
)

var (
	slotNegationEN     = regexp.MustCompile(`(?i)\b(?:not|no|never|without|cannot|can't|don't|doesn't|didn't|won't|isn't|aren't|shouldn't|wouldn't|couldn't|nor|none|nothing|neither|disable|disabled|disallow|disallowed|ignore|ignores|ignored|excluding|exclude|excluded|except|skip|skipped|avoid|avoids|avoided|prevent|prevents|prevented|forbid|forbidden|reject|rejects|rejected|deny|denies|denied|off|false)\b`)
	slotNegationCNChar = regexp.MustCompile(`[不无未非没否]`)
	// 否定字后紧跟这些字时不含否定语义（非常、不但、不仅、是否、未来…）。
	slotNegationCNSkip = map[string]struct{}{
		"非常": {}, "不但": {}, "不仅": {}, "不失": {}, "无论": {}, "无关": {},
		"无线": {}, "无数": {}, "是否": {}, "未来": {}, "未免": {}, "无偿": {},
	}
	slotAmountCCY  = regexp.MustCompile(`(?i)^\s*(\d+(?:\.\d+)?)\s*(元|块钱|人民币|美元|美金|欧元|日元|港币|usd|cny|rmb|eur|jpy|hkd|\$|＄|￥)\s*$`)
	slotDurationRE = regexp.MustCompile(`(?i)^\s*(\d+(?:\.\d+)?)\s*(毫秒|微秒|纳秒|皮秒|秒钟|秒|分钟|小时|天|周|个月|ms|msec|us|µs|ns|sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|s|h|d)\s*$`)
	slotVersionRE  = regexp.MustCompile(`(?i)^\s*(?:版本|version|ver|v)\s*\.?\s*(\d+(?:\.\d+)*)\s*$`)
	slotSemverRE   = regexp.MustCompile(`\d+(?:\.\d+)*`)
	slotNumberRE   = regexp.MustCompile(`^\s*(\d+(?:\.\d+)?)`)
	slotDateParts  = regexp.MustCompile(`(\d{1,4})\D+(\d{1,2})\D+(\d{1,2})`)
	slotClockParts = regexp.MustCompile(`(\d{1,2})\s*[:：]\s*(\d{1,2})`)
	slotClockCN    = regexp.MustCompile(`(\d{1,2})\s*点(?:\s*(\d{1,2})\s*分)?`)
)

// extractSlots 返回类型化的关键槽位。同一类型出现多个值时按排序去重后以 "|" 连接，
// 从而让「值集合不同」可被直接比较。negation 永远存在。
func extractSlots(text string) map[string]string {
	slots := extractSemanticBaseSlots(text)
	setSemanticQuestionFactSlot(slots, text)
	setSemanticTaskRelationSlot(slots, text)
	return slots
}

func extractSemanticBaseSlots(text string) map[string]string {
	lower := strings.ToLower(text)
	sets := map[semanticSlotKind]map[string]struct{}{}
	add := func(kind semanticSlotKind, value string) {
		if value == "" {
			return
		}
		if sets[kind] == nil {
			sets[kind] = map[string]struct{}{}
		}
		sets[kind][value] = struct{}{}
	}
	type layerHit struct {
		at    int
		value string
	}
	layers := make([]layerHit, 0, 4)
	addLayer := func(at int, value string) {
		if value == "" {
			return
		}
		add(slotCacheLayer, value)
		layers = append(layers, layerHit{at, value})
	}
	// 拉丁词元先收集，等原子扫描结束后统一分类，避免与其它分支互相吞噬。
	type latinToken struct {
		raw, lower string
	}
	latin := make([]latinToken, 0, 8)
	// magnitudeSpans 记录「数字 + 量级字」组合已经消费掉的区间：一万 / 三万 /
	// 1 万。落在区间里的量级字不再单独产出 magnitude（见 slotMagnitudeRE 扫描）。
	magnitudeSpans := make([][]int, 0, 4)

	names := slotAtomRE.SubexpNames()
	for _, m := range slotAtomRE.FindAllStringSubmatchIndex(text, -1) {
		kind := ""
		for gi := 1; gi < len(names); gi++ {
			if m[2*gi] >= 0 {
				kind = names[gi]
				break
			}
		}
		raw := text[m[0]:m[1]]
		value := strings.ToLower(raw)
		switch kind {
		case "date":
			add(slotDate, canonicalDate(value))
		case "clock", "clockcn":
			add(slotClock, canonicalClock(value))
		case "amount":
			add(slotAmount, canonicalAmount(value))
		case "percent":
			add(slotPercent, canonicalNumber(value)+"%")
		case "duration":
			add(slotDuration, canonicalDuration(value))
		case "version", "semver":
			add(slotVersion, canonicalVersion(value))
		case "layer":
			addLayer(m[0], strings.TrimSpace(value))
		case "path":
			if len(value) >= 5 {
				add(slotEndpoint, strings.TrimRight(value, "."))
			}
		case "token":
			// 句末的英文句点会被词元正则吞进来（"cache." → 含分隔符 → 被误判成
			// 型号），先剥掉尾部的点再做分类。
			if trimmed := strings.TrimRight(raw, "."); trimmed != "" {
				latin = append(latin, latinToken{raw: trimmed, lower: strings.ToLower(trimmed)})
			}
		case "number":
			// 「1 万」与「一万」是同一个数：命中量级字时按组合给出取值，
			// 并记下区间，避免量级字再单独补一个按量级字本身算出来的值。
			if magnitude, start, stop, ok := magnitudeAfter(lower, m[1], value); ok {
				add(slotQuantity, magnitude)
				add(slotMagnitude, magnitude)
				magnitudeSpans = append(magnitudeSpans, []int{start, stop})
				break
			}
			add(slotQuantity, canonicalNumber(value))
			add(slotUnit, unitAfter(lower, m[1]))
		}
	}

	// 中文修饰类槽位（无词边界，单独扫描）。
	scan := func(re *regexp.Regexp, fn func(at int, match string)) {
		for _, loc := range re.FindAllStringIndex(lower, -1) {
			fn(loc[0], lower[loc[0]:loc[1]])
		}
	}
	var namedCacheLevels [][]int
	if strings.Contains(lower, "缓存") {
		namedCacheLevels = slotNamedCacheLevelRE.FindAllStringSubmatchIndex(lower, -1)
	}
	scan(slotLevelRE, func(at int, match string) {
		if positionCovered(at, namedCacheLevels) {
			return
		}
		if strings.HasPrefix(match, "第") {
			addLayer(at, slotLayerLevelTerm[match])
			return
		}
		add(slotTier, slotTierLevelTerm[match])
	})
	for _, match := range namedCacheLevels {
		addLayer(match[0], semanticNamedCacheLevel(lower, match))
	}
	scan(slotLayerWordRE, func(at int, match string) { addLayer(at, slotLayerWordTerm[match]) })

	// 中文数词：与阿拉伯数字共用同一套归一口径（quantity / unit / duration /
	// magnitude），这样「三个」与「3 个」、「三分钟」与「3 分钟」、「一万」与
	// 「10000」在硬门里是同一个取值。层级写法（第一级 / 二级 / 两道）已由上面的
	// 分支负责，这里必须跳过——否则「二级审批」会多出 quantity=2 + unit=级，
	// 把「两道审批」与「二级审批」这类等价写法判成冲突。
	levelSpans := slotLevelRE.FindAllStringIndex(lower, -1)
	levelSpans = append(levelSpans, namedCacheLevels...)
	for _, interval := range semanticClosedIntervalEndpointCountRE.FindAllStringSubmatchIndex(lower, -1) {
		levelSpans = append(levelSpans, interval[2:4])
	}
	for _, loc := range slotCNNumeralRE.FindAllStringIndex(lower, -1) {
		if spanOverlapsAny(loc[0], loc[1], levelSpans) {
			continue
		}
		raw := lower[loc[0]:loc[1]]
		// 「第 + 数词」是序数（第一级 / 第二版 / 第三阶段），「二进制 / 十进制」
		// 里的数词是词的一部分：两者都不表数量，产出它们只会在真改写里制造假冲突。
		if strings.HasSuffix(lower[:loc[0]], "第") || hasAnyPrefix(lower[loc[1]:], slotCNNumeralSkipSuffix) {
			continue
		}
		// 单字「一」在中文里常常不表数量（一个 / 一下 / 一次 / 一样 / 一个月），
		// 同义改写里一侧凭空多出 quantity=1 就足以造成假冲突。它作为数量只出现在
		// 「一万」「一百」「五百一十二」这类组合里，单字一概不产出。
		if raw == "一" {
			continue
		}
		value, ok := parseCNNumber(raw)
		if !ok {
			// 纯量级字串（百万 / 千万 / 百亿 / 万亿）：magnitude 仍由
			// slotMagnitudeRE 给出，但「每百万 token」与「每一百万 token」必须归一
			// 到同一个 quantity，所以多字量级词也要补一个同值 quantity。
			// 单字量级词（千 / 万 / 亿）不补：「万兆网卡」「千字节」里的它们是
			// 单位的一部分，补 quantity 会把这两类真改写打成冲突。
			if term, exists := slotMagnitudeTerm[raw]; exists && len([]rune(raw)) > 1 {
				add(slotQuantity, term)
			}
			// 单位也要一起取：「每百万 token」与「每一百万 token」必须给出同一个
			// unit，否则一侧有 unit、一侧没有，oneSided 口径会判成冲突。
			add(slotUnit, unitAfter(lower, loc[1]))
			continue
		}
		num := strconv.FormatInt(value, 10)
		if unit := slotCNDurationRE.FindString(lower[loc[1]:]); unit != "" {
			// 「三分钟」是时长而不是「数量 3」：折算后与「180 秒」同一个取值。
			add(slotDuration, canonicalDuration(num+strings.TrimSpace(unit)))
			continue
		}
		add(slotQuantity, num)
		add(slotUnit, unitAfter(lower, loc[1]))
		if slotCNMagnitudeRE.MatchString(raw) {
			add(slotMagnitude, num)
			magnitudeSpans = append(magnitudeSpans, []int{loc[0], loc[1]})
		}
	}

	scan(slotMagnitudeRE, func(at int, match string) {
		if positionCovered(at, magnitudeSpans) {
			// 「一万 / 三万」的组合取值已经给出。这里再按量级字补一个 10000，
			// 会让「一万条」与「三万条」重新变成同一个取值——那正是泄漏来源。
			return
		}
		add(slotMagnitude, slotMagnitudeTerm[match])
	})
	scan(slotRateRE, func(_ int, match string) { add(slotRate, slotRateTerm[match]) })
	extractSemanticClaimSlots(lower, add)

	// 拉丁词元分类：等级 / 产品专名 / 下划线前缀 → 各自槽位；其余按「含数字 +
	// 字母」「词中出现大写」「含分隔符」判为型号标识符。
	for _, tok := range latin {
		kind, value := classifyLatinToken(tok.raw, tok.lower)
		add(kind, value)
	}
	for word, value := range semanticModelSynonyms {
		if strings.Contains(lower, word) {
			add(slotModel, value)
		}
	}
	for canonical, aliases := range semanticEntityTerms {
		for _, alias := range aliases {
			if containsSemanticTerm(lower, alias) {
				add(slotEntity, canonical)
				break
			}
		}
	}

	// 多层级同时出现时，顺序本身也是取值：「先 L1 再 L2」与「先 L2 再 L1」不是
	// 同一个问题，而集合比较看不出来。只有出现「先/再/然后…」这类顺序提示词时
	// 才产出顺序槽位——否则「L1 是跨副本共享的」会因为 跨副本→L2 的别名被误判成
	// 一个顺序主张。
	if len(layers) > 1 && slotSequenceCueRE.MatchString(lower) {
		sort.SliceStable(layers, func(i, j int) bool { return layers[i].at < layers[j].at })
		sequence := make([]string, 0, len(layers))
		for _, hit := range layers {
			if n := len(sequence); n > 0 && sequence[n-1] == hit.value {
				continue
			}
			sequence = append(sequence, hit.value)
		}
		if len(sequence) > 1 {
			add(slotLayerOrder, strings.Join(sequence, ">"))
		}
	}

	out := make(map[string]string, len(sets)+1)
	for kind, set := range sets {
		out[string(kind)] = joinSortedSet(set)
	}
	out[string(slotNegation)] = negationValue(lower)
	return out
}

func semanticNamedCacheLevel(text string, match []int) string {
	prefix := strings.TrimSpace(text[:match[0]])
	if slotCacheLevelRelativeRE.MatchString(prefix) {
		return "?"
	}
	if deictic := slotCacheLevelDeicticRE.FindStringIndex(prefix); deictic != nil {
		// A demonstrative is a reference, not the ordinal first layer. Resolve
		// it only from the adjacent explicit scope in the same clause.
		if text[match[2]:match[3]] != "一" {
			return "?"
		}
		context := strings.TrimSpace(strings.TrimSuffix(prefix[:deictic[0]], "的"))
		for word, layer := range slotLayerWordTerm {
			if strings.HasSuffix(context, word) {
				if strings.HasPrefix(text[match[0]:], "第") && layer != "l1" {
					return "?"
				}
				return layer
			}
		}
		return "?"
	}
	if !strings.HasPrefix(text[match[0]:], "第") && !strings.HasPrefix(strings.TrimSpace(text[match[3]:]), "级") {
		return "?"
	}
	if !slotCacheLevelQualifierRE.MatchString(strings.TrimSpace(text[:match[0]])) {
		if layer := slotLayerLevelTerm["第"+text[match[2]:match[3]]+"级"]; layer != "" {
			return layer
		}
	}
	return "?"
}

func semanticUnsupportedCacheLevel(text string) bool {
	if !strings.Contains(text, "缓存") {
		return false
	}
	for _, match := range slotNamedCacheLevelRE.FindAllStringSubmatchIndex(text, -1) {
		if semanticNamedCacheLevel(text, match) == "?" {
			return true
		}
	}
	return false
}

// Both the full slot gate and the post-hit claim check use identical extraction.
// The latter needs only these two kinds, not dates, numbers, units or entities.
func extractSemanticClaimSlots(lower string, add func(semanticSlotKind, string)) {
	for _, loc := range slotQuantifierRE.FindAllStringIndex(lower, -1) {
		add(slotQuantifier, slotQuantifierTerm[lower[loc[0]:loc[1]]])
	}
	// 名词性目标词：只服务命中后的目标一致性复核（见 semanticTargetConsistencyRules），
	// 这里的产出不会进入 slotConflict。
	if semanticTargetCuePresent(lower, false) {
		for _, m := range slotTargetCueRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}
	if semanticTargetCuePresent(lower, true) {
		for _, m := range slotTargetTailRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}
	if strings.ContainsAny(lower, "个条项") {
		for _, m := range slotTargetCountRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}

}

// classifyLatinToken 判断一个拉丁词元是不是「关键取值」。判据刻意保守：只有含
// 数字 + 字母、词中出现大写、或含分隔符（- _ . + #）的词元才算型号 / 接口标识，
// 普通英文词（Embedding / Prometheus）不参与硬门，否则真改写里只出现在一侧的
// 主题词会把命中全部打掉。
func classifyLatinToken(raw, lower string) (semanticSlotKind, string) {
	if len([]rune(lower)) < 2 {
		return "", ""
	}
	if _, ok := semanticTechStopwords[lower]; ok {
		return "", ""
	}
	if value, ok := semanticTierNames[lower]; ok {
		return slotTier, value
	}
	if value, ok := semanticProductNames[lower]; ok {
		return slotProduct, value
	}
	if strings.HasSuffix(lower, "_") {
		// routecache_ / MAAS_GATEWAY_：命名空间前缀天然带下划线，且**大小写是
		// 语义的一部分**——ROUTECACHE_ 与 routecache_ 是两个不同的前缀。
		return slotProduct, raw
	}
	hasDigit, hasLetter, hasInnerUpper := false, false, false
	for i, r := range raw {
		switch {
		case r >= '0' && r <= '9':
			hasDigit = true
		case r >= 'a' && r <= 'z':
			hasLetter = true
		case r >= 'A' && r <= 'Z':
			hasLetter = true
			if i > 0 {
				hasInnerUpper = true
			}
		}
	}
	switch {
	case hasDigit && hasLetter:
		return slotModel, lower
	case hasInnerUpper:
		return slotModel, lower
	case hasLetter && strings.ContainsAny(lower, "-._+#"):
		return slotModel, lower
	}
	return "", ""
}

// containsSemanticTerm 对 ASCII 词做词边界匹配（避免 "no" 命中 "count"），对中文
// 词直接做子串匹配（中文没有空格分词）。
func containsSemanticTerm(text, term string) bool {
	if term == "" {
		return false
	}
	if !isASCIIWord(term) {
		return strings.Contains(text, term)
	}
	for index := 0; index < len(text); {
		at := strings.Index(text[index:], term)
		if at < 0 {
			return false
		}
		at += index
		end := at + len(term)
		beforeOK := at == 0 || !asciiWordByte(text[at-1])
		afterOK := end == len(text) || !asciiWordByte(text[end])
		if beforeOK && afterOK {
			return true
		}
		index = at + 1
	}
	return false
}

func isASCIIWord(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func asciiWordByte(b byte) bool {
	return b == '_' || (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// parseCNNumber 把中文数词解析成数值，供中文数词槽位归一使用。覆盖的写法：
// 三 / 十 / 十五 / 二十 / 二十六 / 三十 / 一百零三 / 五百一十二 / 七百六十八 /
// 一万 / 三万 / 百万 / 千万 / 十亿 / 百亿 / 万亿。
//
// 第二个返回值是 false 时表示这个串**不表数量**，调用方对它不产出任何槽位：
//   - 串里没有任何数字字（「百万」「千」「亿」）：这些量级字的取值仍由
//     slotMagnitudeRE 给出，重复产出只会让「每千 token」多一个多余的关键取值；
//   - 「万 / 亿」之后又出现数字字（「万一」是熟语，不是 10001）。
func parseCNNumber(text string) (int64, bool) {
	runes := []rune(strings.TrimSpace(text))
	if len(runes) == 0 {
		return 0, false
	}
	var total, section, num int64
	hasDigit := false
	afterSection := false
	lastSection := rune(0)
	for _, r := range runes {
		if r == '零' {
			num, afterSection = 0, false
			continue
		}
		if digit, ok := cnNumeralDigits[r]; ok {
			if afterSection {
				return 0, false
			}
			num, hasDigit = digit, true
			continue
		}
		if unit, ok := cnNumeralSmallUnits[r]; ok {
			if num == 0 {
				num = 1 // 十 = 10、十五 = 15
			}
			if r == '十' {
				// 「十」既是单位也是数字：「十亿」「十万」要与「10 亿」归一，
				// 而「百」「千」在这个位置上只是量级字。
				hasDigit = true
			}
			section += num * unit
			num, afterSection = 0, false
			continue
		}
		if unit, ok := cnNumeralSections[r]; ok {
			section += num
			if section == 0 {
				section = 1 // 「万」单字取值与 slotMagnitudeTerm 一致：10000
			}
			if r == '亿' && lastSection == '万' {
				total *= unit // 万亿 = 1e12：上一步已按「万」计入
			} else {
				total += section * unit
			}
			section, num, afterSection, lastSection = 0, 0, true, r
			continue
		}
		return 0, false
	}
	if !hasDigit {
		return 0, false
	}
	return total + section + num, true
}

// positionCovered / spanOverlapsAny 判断某个偏移是否已被更早的分支消费。中文数词
// 与「数字 + 量级字」组合共用它们：同一个位置只允许产出一次取值，否则「三万」既会
// 得到组合值 30000、又会得到量级字本身的 10000，两者都进集合就等于没修。
func positionCovered(at int, spans [][]int) bool {
	for _, s := range spans {
		if at >= s[0] && at < s[1] {
			return true
		}
	}
	return false
}

func spanOverlapsAny(start, end int, spans [][]int) bool {
	for _, s := range spans {
		if start < s[1] && s[0] < end {
			return true
		}
	}
	return false
}

func hasAnyPrefix(text string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(text, p) {
			return true
		}
	}
	return false
}

// magnitudeAfter 处理「数字 + 量级字」的组合写法：`1 万` 与 `一万` 是同一个数，
// 必须归一到同一个取值（10000），否则同义改写里两种写法会被判成不同的关键取值。
// 只认「万」「亿」——「兆」「千」「百」在「512 兆字节」「每千 token」里是单位或独立
// 量级词，纳入乘法合成会把它们算错。
func magnitudeAfter(text string, end int, raw string) (value string, start, stop int, ok bool) {
	if end < 0 || end >= len(text) {
		return "", 0, 0, false
	}
	at := end
	for at < len(text) && (text[at] == ' ' || text[at] == '\t') {
		at++
	}
	scale := float64(0)
	switch {
	case strings.HasPrefix(text[at:], "万"):
		scale = 10000
	case strings.HasPrefix(text[at:], "亿"):
		scale = 100000000
	default:
		return "", 0, 0, false
	}
	f, err := strconv.ParseFloat(canonicalNumber(raw), 64)
	if err != nil {
		return "", 0, 0, false
	}
	return strconv.FormatFloat(f*scale, 'f', -1, 64), at, at + len("万"), true
}

func canonicalNumber(value string) string {
	m := slotNumberRE.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	f, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return m[1]
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func canonicalAmount(value string) string {
	m := slotAmountCCY.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	ccy := strings.ToLower(m[2])
	switch ccy {
	case "元", "块钱", "人民币", "cny", "rmb", "￥":
		ccy = "cny"
	case "美元", "美金", "usd", "$", "＄":
		ccy = "usd"
	case "欧元", "eur":
		ccy = "eur"
	case "日元", "jpy":
		ccy = "jpy"
	case "港币", "hkd":
		ccy = "hkd"
	}
	return canonicalNumber(m[1]) + ccy
}

// canonicalDuration 把时长折算成秒，使「5 分钟」与「300 秒」被视为同一槽位值。
func canonicalDuration(value string) string {
	m := slotDurationRE.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	amount, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return strings.TrimSpace(value)
	}
	unit := strings.ToLower(m[2])
	scale := 1.0
	switch unit {
	case "毫秒", "ms", "msec":
		scale = 0.001
	case "微秒", "us", "µs":
		scale = 0.000001
	case "纳秒", "ns":
		scale = 0.000000001
	case "皮秒":
		scale = 0.000000000001
	case "秒钟", "秒", "sec", "secs", "second", "seconds", "s":
		scale = 1
	case "分钟", "min", "mins", "minute", "minutes":
		scale = 60
	case "小时", "hr", "hrs", "hour", "hours", "h":
		scale = 3600
	case "天", "day", "days", "d":
		scale = 86400
	case "周":
		scale = 604800
	case "个月":
		scale = 2592000
	}
	// 以纳秒为粒度取整，避免 15 微秒这种值被浮点误差写成 0.0000149999…
	return strconv.FormatFloat(math.Round(amount*scale*1e9)/1e9, 'f', -1, 64) + "s"
}

// canonicalVersion 把 "v2" / "version 2" / "2.0" / "2.1.4" / "1.27" 归一到同一个
// 形式，并抹掉末尾的 .0（2.0 与 2 是同一个版本）。
func canonicalVersion(value string) string {
	m := slotSemverRE.FindString(strings.TrimSpace(value))
	if m == "" {
		return strings.TrimSpace(value)
	}
	parts := strings.Split(m, ".")
	for len(parts) > 1 && parts[len(parts)-1] == "0" {
		parts = parts[:len(parts)-1]
	}
	return "v" + strings.Join(parts, ".")
}

func canonicalDate(value string) string {
	m := slotDateParts.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	month, _ := strconv.Atoi(m[2])
	day, _ := strconv.Atoi(m[3])
	return fmt.Sprintf("%s-%02d-%02d", m[1], month, day)
}

func canonicalClock(value string) string {
	hour, minute := 0, 0
	if m := slotClockParts.FindStringSubmatch(value); m != nil {
		hour, _ = strconv.Atoi(m[1])
		minute, _ = strconv.Atoi(m[2])
	} else if m := slotClockCN.FindStringSubmatch(value); m != nil {
		hour, _ = strconv.Atoi(m[1])
		if m[2] != "" {
			minute, _ = strconv.Atoi(m[2])
		}
		switch {
		case strings.Contains(value, "下午"), strings.Contains(value, "晚上"):
			if hour < 12 {
				hour += 12
			}
		case strings.Contains(value, "中午") && hour < 11:
			hour += 12
		}
	} else {
		return strings.TrimSpace(value)
	}
	return fmt.Sprintf("%02d:%02d", hour, minute)
}

// unitAfter 在数字之后取计量单位；不在词表里的词一律不算，避免假冲突。
func unitAfter(text string, end int) string {
	if end <= 0 || end >= len(text) {
		return ""
	}
	m := slotUnitRE.FindStringSubmatch(text[end:])
	if m == nil || len(m) < 2 {
		return ""
	}
	word := strings.ToLower(strings.TrimSpace(m[1]))
	runes := []rune(word)
	for n := len(runes); n > 0; n-- {
		if canonical, ok := semanticUnitTerms[string(runes[:n])]; ok {
			return canonical
		}
	}
	return ""
}

func negationValue(lower string) string {
	assertion := negationAssertion(lower)
	if slotNegationEN.MatchString(assertion) || negationCN(assertion) {
		return "true"
	}
	return "false"
}

// negationAssertion 截出「被主张的内容」：条件从句（…时 / …的话 / …的情况下）
// 之后的才是断言。没有这一步，「所有实例都不可用时不允许降级」与
// 「所有实例都不可用时允许降级」会得到同一个布尔值——前者的两个否定分处条件与
// 断言，后者的否定只在条件里。
//
// 「时」是不是条件从句标记，要看它前一个字或后一个字是不是时间词
// （超时 / 时间 / 时长 / 同时 / 小时 / 时候 …）。窗口按**字符**取：
// 旧实现按字节切窗（text[loc[0]-1:loc[1]] 与 text[loc[0]:loc[1]+1]），
// 多字节汉字下切在字符中间，得到 4 字节的非法片段，永远匹配不上词表里的
// 双字键——两张时间词表因此**从未生效**，每个「时」都被当成了条件从句标记，
// 断言被截断后，落在前半段的否定词会被漏判（实测「不支持超时降级」被当成
// 非否定句）。
func negationAssertion(text string) string {
	boundary := 0
	for _, loc := range slotAssertionBoundaryRE.FindAllStringIndex(text, -1) {
		match := text[loc[0]:loc[1]]
		if match == "时" {
			if _, skip := slotTimeWordBefore[semanticTimeWordBefore(text, loc[0], match)]; skip {
				continue
			}
			if _, skip := slotTimeWordAfter[semanticTimeWordAfter(text, loc[1], match)]; skip {
				continue
			}
		}
		if loc[1] > boundary {
			boundary = loc[1]
		}
	}
	if boundary == 0 {
		return text
	}
	if rest := strings.TrimSpace(text[boundary:]); len([]rune(rest)) >= 2 {
		return rest
	}
	return text
}

// semanticTimeWordBefore 返回「时」前一个**字符**与「时」组成的双字窗口。
// at 是「时」的起始字节偏移；前一个字符不存在时返回空串（此时不匹配任何词）。
func semanticTimeWordBefore(text string, at int, match string) string {
	if at <= 0 {
		return ""
	}
	prev, size := utf8.DecodeLastRuneInString(text[:at])
	if size == 0 || prev == utf8.RuneError {
		return ""
	}
	return string(prev) + match
}

// semanticTimeWordAfter 返回「时」与后一个**字符**组成的双字窗口。
// end 是「时」之后的字节偏移；后一个字符不存在时返回空串。
func semanticTimeWordAfter(text string, end int, match string) string {
	if end >= len(text) {
		return ""
	}
	next, size := utf8.DecodeRuneInString(text[end:])
	if size == 0 || next == utf8.RuneError {
		return ""
	}
	return match + string(next)
}

func negationCN(text string) bool {
	for _, loc := range slotNegationCNChar.FindAllStringIndex(text, -1) {
		next := runeAt(text, loc[1])
		if next == 0 {
			return true
		}
		negator := string(runeAt(text, loc[0]))
		prev := runeAtBefore(text, loc[0])
		// 「是不是…」「会不会…」是 A-不-A 疑问句式，不是否定主张。
		if negator == "不" && next == prev && (next == '是' || next == '会') {
			continue
		}
		// 否定字后紧跟这些字时不含否定语义（非常、不但、不仅、是否、未来…）。
		//
		// 词表里的「是否」以「是」开头，而扫描命中的是「否」，所以只查
		// negator+next（「否健」）永远匹配不到它——这条曾经是死代码，
		// 于是「检查网关是否健康用 /healthz 吗？」被判成否定，与它自己的
		// 肯定式种子产生了假冲突。两个方向的窗口都要查。
		if _, skip := slotNegationCNSkip[negator+string(next)]; skip {
			continue
		}
		if _, skip := slotNegationCNSkip[string(prev)+negator]; skip {
			continue
		}
		return true
	}
	return false
}

func runeAtBefore(text string, byteIndex int) rune {
	if byteIndex <= 0 || byteIndex > len(text) {
		return 0
	}
	r, _ := utf8.DecodeLastRuneInString(text[:byteIndex])
	return r
}

func runeAt(text string, byteIndex int) rune {
	if byteIndex < 0 || byteIndex >= len(text) {
		return 0
	}
	r, _ := utf8.DecodeRuneInString(text[byteIndex:])
	return r
}

func joinSortedSet(set map[string]struct{}) string {
	values := make([]string, 0, len(set))
	for v := range set {
		values = append(values, v)
	}
	sort.Strings(values)
	return strings.Join(values, "|")
}

// slotConflict 是 L3 的第一道硬门。返回 true 表示必须回源：
// 同类型槽位值不同、一侧有关键取值另一侧没有、单位不同、否定极性不同。
//
// 判定口径按 semanticSlotRules 分两类：关键取值（oneSided）一侧缺失即冲突；
// 语境修饰只有两侧都出现且不一致才冲突。这个区分是必须的——「跨副本那一层的
// 存活时间是 1800 秒吗？」省略了 L2，但它是真改写；而「L1 缓存 TTL 是 1800 秒」
// 是必须回源的硬负样本，两者的差别只在层级取值是否被写出来。
func slotConflict(a, b map[string]string) bool {
	return semanticSlotMismatch(a, b) != semanticSlotMatch
}

// semanticSlotMatch / …Conflict 是槽位比较的三种结果。分开计数是刻意的：
// 取值不同、一侧缺失、极性相反指向三种完全不同的处置（改语料 / 调口径 / 改否定识别）。
const (
	semanticSlotMatch = iota
	semanticSlotValueConflict
	semanticSlotMissing
	semanticSlotNegationConflict
)

// semanticSlotMismatch 是 slotConflict 的原因版。否定优先于其余槽位——极性相反时
// 报「取值不同」会误导排查方向。
func semanticSlotMismatch(a, b map[string]string) int {
	if a[string(slotNegation)] != b[string(slotNegation)] {
		return semanticSlotNegationConflict
	}
	if a[string(slotTaskRelation)] == "?" || b[string(slotTaskRelation)] == "?" {
		return semanticSlotMissing
	}
	if strings.ContainsRune(a[string(slotCacheLayer)], '?') || strings.ContainsRune(b[string(slotCacheLayer)], '?') {
		return semanticSlotMissing
	}
	if mismatch := semanticQuestionFactSlotMismatch(a[string(slotFact)], b[string(slotFact)]); mismatch != semanticSlotMatch {
		return mismatch
	}
	for _, rule := range semanticSlotRules {
		av, aok := a[string(rule.kind)]
		bv, bok := b[string(rule.kind)]
		switch {
		case !aok && !bok:
			continue
		case aok != bok:
			if rule.oneSided || (rule.oneSidedQuery && aok) {
				return semanticSlotMissing
			}
		case av != bv:
			return semanticSlotValueConflict
		}
	}
	return semanticSlotMatch
}

// semanticTargetConsistencyRules 列出「主张范围」性质的槽位：它们参与命中前的
// 候选筛选时是**方向性**的（一侧缺失不拦，否则真改写会被打光），但**回放答案**
// 是比「提出候选」更强的动作——一条只主张了「只放行少量」的答案不能回答一个
// 泛问，一条主张了「完整」的答案也不能回答一个没有写清范围的提问。
//
// 这就是命中后的目标一致性校验：分数够高只说明「像」，不说明「答的是同一件事」。
// 实测量化：`tst-neg-halfopen-limited-traffic-p2`（「半开阶段不会把流量全放过
// 吧？」）的槽位是 `negation=true`，与它自己的种子（`only|some`）因极性被判冲突
// 后，Top-1 落到一条主题完全无关的条目「流式响应不会被完整缓存下来」（`complete`）
// 上；两者语义余弦 0.6388、重排 sigmoid 0.6243，双双越过绝对门，于是回放了一个
// 别的问题的答案。加上本校验后该候选被拒。代价是同一形状的真改写也会回源（「熔断
// 半开时会限制试探请求的数量吗？」对同一条 `only|some` 种子），这是刻意选的保守
// 方向：错答是一票否决，少一次命中只损失性能。
//
// cache_layer 刻意**不**在此列：真改写经常整词省略层级（「跨副本那一层…」），
// 对称比较会把它们全部打回源，而 cache_layer 的方向性规则已经覆盖了错答风险。
//
// slotTarget 是 2026-09-25 加入的**第二个**成员，加它的依据是实测而不是直觉：
// 40 条「只差一个名词性目标词」的硬负样本（「这个主题的主要步骤有哪些」对
// 「这个主题的主要风险有哪些」）在命中前的硬门里没有任何冲突——词表命中率
// 20/21 有效泄漏（95.2%），因为**普通名词此前根本不产出任何槽位**。把它加进
// 命中前硬门的代价是成对真改写会大面积回源（主题词只出现在一侧是常态），
// 所以只落在这里：分数够高、词也像，仍然要复核「问的是不是同一面」。
var semanticTargetConsistencyRules = []semanticSlotKind{slotQuantifier, slotTarget}

// semanticTargetMismatch 是命中后的目标一致性校验。与槽位硬门不同，它按**对称**
// 口径比较 semanticTargetConsistencyRules：任一侧写了、另一侧没写、或两侧写得
// 不一样，都算「返回的答案不是回答这个问题的」。
//
// 比较的是**被主张的部分**的量词，不是整句的量词。条件从句里的量词不是主张：
// 「**所有**实例都不可用**时**允许降级到轮询」主张的是「允许降级」，`所有` 只是
// 条件的范围；把它算进主张范围，会让「降级机制允许回落到轮询吗？」这类真改写
// 被误拦。所以这里复用 `negationAssertion` 先截出断言部分再取量词。
// （存储里的 `Slots` 不做这个截断——它同时服务命中前的硬门，改它会改变候选集合并
// 需要重建索引；本校验是命中后独立算的一次更窄的复核。）
func semanticTargetMismatch(q, entry semanticEntry) bool {
	if semanticUnsupportedCacheLevel(q.Question) || semanticUnsupportedCacheLevel(entry.Question) {
		return true
	}
	querySlots, entrySlots := semanticEntryQuestionFactSlots(q), semanticEntryQuestionFactSlots(entry)
	if semanticQuestionFactSlotMismatch(querySlots[string(slotFact)], entrySlots[string(slotFact)]) != semanticSlotMatch {
		return true
	}
	queryTask, queryClosed := semanticClosedTaskProjection(q)
	entryTask, entryClosed := semanticClosedTaskProjection(entry)
	queryStructured := queryClosed && queryTask.structured != nil
	entryStructured := entryClosed && entryTask.structured != nil
	if queryStructured || entryStructured {
		// Complete typed tasks already bind their request, claim scope, all
		// conditions and renderer independently. A lexical target reparsing of
		// format branches would mistake output text for an additional claim.
		return !queryStructured || !entryStructured || queryTask.structured.relation != entryTask.structured.relation
	}
	querySummary, queryIsSummary := semanticSummaryRequest(q.Question)
	entrySummary, entryIsSummary := semanticSummaryRequest(entry.Question)
	if queryIsSummary != entryIsSummary {
		return true
	}
	if queryIsSummary && entryIsSummary {
		if querySummary.topic != entrySummary.topic || querySummary.count != entrySummary.count || querySummary.ordinal != entrySummary.ordinal || (!querySummary.maximum && entrySummary.maximum) {
			return true
		}
	}
	if semanticClaimMismatch(q.Question, entry.Question) {
		return true
	}
	queryClaims := claimScopeSlots(q)
	entryClaims := claimScopeSlots(entry)
	for _, kind := range semanticTargetConsistencyRules {
		if queryClaims[string(kind)] != entryClaims[string(kind)] {
			return true
		}
	}
	// 场景维度与答案形态维度：见 semantic_applicability.go。两条都是命中后
	// 否决，同样不淘汰竞争候选、不改分数与 margin。
	if semanticScenarioMismatch(q, entry) {
		return true
	}
	if semanticAnswerFormMismatch(q, entry) {
		return true
	}
	return false
}

// claimScopeValue 是某个条目在**断言部分**的槽位取值。
func claimScopeValue(e semanticEntry, kind semanticSlotKind) string {
	if kind != slotQuantifier && kind != slotTarget {
		return extractSlots(negationAssertion(semanticSafetyQuestion(e.Question) + "\n" + e.Evidence))[string(kind)]
	}
	return claimScopeSlots(e)[string(kind)]
}

func claimScopeSlots(e semanticEntry) map[string]string {
	text := strings.ToLower(negationAssertion(semanticSafetyQuestion(semanticTaskQuantifierQuestion(e)) + "\n" + e.Evidence))
	sets := map[semanticSlotKind]map[string]struct{}{}
	extractSemanticClaimSlots(text, func(kind semanticSlotKind, value string) {
		if value == "" {
			return
		}
		if sets[kind] == nil {
			sets[kind] = map[string]struct{}{}
		}
		sets[kind][value] = struct{}{}
	})
	out := make(map[string]string, len(sets))
	for kind, values := range sets {
		out[string(kind)] = joinSortedSet(values)
	}
	applySemanticClosedTaskClaims(e, out)
	return out
}

// Reuse target parsing only inside one lookup and only for identical current
// question/evidence bytes. Answers, scores, fences and expiry are never memoized.
type semanticTargetMemo struct {
	query   semanticEntry
	results map[[4]string]bool
}

func (m *semanticTargetMemo) mismatch(entry semanticEntry) bool {
	contextProof := "unproved"
	if entry.taskContextFree {
		contextProof = "free"
	}
	key := [4]string{entry.Question, entry.Evidence, entry.Session, contextProof}
	if value, ok := m.results[key]; ok {
		return value
	}
	value := semanticTargetMismatch(m.query, entry)
	if m.results == nil {
		m.results = make(map[[4]string]bool)
	}
	m.results[key] = value
	return value
}
func textSimilarity(a, b string) float64 {
	if a == "" && b == "" {
		return 1
	}
	if a == "" || b == "" {
		return 0
	}
	sa, sb := tokenSet(a), tokenSet(b)
	return tokenSetSimilarity(sa, sb)
}

func tokenSetSimilarity(sa, sb map[string]struct{}) float64 {
	inter := 0
	for k := range sa {
		if _, ok := sb[k]; ok {
			inter++
		}
	}
	return float64(inter) / float64(len(sa)+len(sb)-inter)
}
func tokenSet(s string) map[string]struct{} {
	out := map[string]struct{}{}
	var b strings.Builder
	flush := func() {
		if b.Len() > 0 {
			out[b.String()] = struct{}{}
			b.Reset()
		}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return out
}
func cosine(a, b []float64) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return clamp01(dot / math.Sqrt(na*nb))
}
func semanticDenseScore(query []float64, entry semanticEntry) float64 {
	if len(entry.Vector) == len(query) && len(query) > 0 {
		return cosine(query, entry.Vector)
	}
	return clamp01(entry.DenseScore)
}

// clamp01 bounds a score to [0,1].  Any non-finite input (NaN, +Inf, -Inf)
// maps to 0, i.e. "no evidence", matching rerankProbability's NaN handling.
//
// The explicit non-finite branch is load-bearing, not defensive padding: for
// NaN both `v < 0` and `v > 1` are false, so the two range comparisons below
// would return NaN unchanged and silently break the [0,1] invariant that
// every caller's threshold comparison and sort relies on.
//
// +Inf deliberately maps to 0 rather than being clamped to 1: a score that is
// not a real number must never be allowed to look like a perfect match.
func clamp01(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
func sampleSemantic(in SemanticInput, ratio float64) bool {
	if ratio >= 1 {
		return true
	}
	if ratio <= 0 {
		return false
	}
	h := sha256.Sum256(in.NormalizedMessages)
	n := uint16(h[0])<<8 | uint16(h[1])
	return float64(n)/65535 < ratio
}
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// qdrantSemanticStore uses Qdrant's REST points API.  The payload carries
// only scoped hashes for isolation dimensions; raw prompt/response data is
// still retained as the cache record and must therefore pass M8's sensitive
// content gate before it can reach this store.
type qdrantSemanticStore struct {
	indexMu       sync.Mutex
	indexedFields int
	opts          SemanticVectorStoreOptions
	client        *http.Client
	timeout       time.Duration
}

func newQdrantSemanticStore(opts SemanticVectorStoreOptions, timeout time.Duration) *qdrantSemanticStore {
	if opts.ScrollPageSize == 0 {
		opts.ScrollPageSize = DefaultSemanticVectorScrollPageSize
	}
	client := semanticHTTPClient(SemanticServiceOptions{Endpoint: opts.Address, Timeout: timeout})
	if opts.SearchConcurrency > 0 {
		// A canceled HTTP caller can leave its dial unwinding. Bound those
		// dials as well as foreground work; reserve one connection for the
		// single background profile/snapshot worker. Never mutate a shared client.
		bounded := *client
		transport := client.Transport.(*http.Transport).Clone()
		capacity := opts.SearchConcurrency + 1
		transport.MaxConnsPerHost = capacity
		transport.MaxIdleConnsPerHost = capacity
		transport.MaxIdleConns = max(transport.MaxIdleConns, capacity)
		bounded.Transport = transport
		client = &bounded
	}
	return &qdrantSemanticStore{opts: opts, timeout: timeout, client: client}
}
func (s *qdrantSemanticStore) endpoint(path string) string {
	return strings.TrimRight(s.opts.Address, "/") + "/collections/" + s.opts.Collection + path
}
func (s *qdrantSemanticStore) do(ctx context.Context, method, path string, body any, target any) error {
	return s.doWithClient(ctx, s.client, method, path, body, target)
}

func (s *qdrantSemanticStore) doWithClient(ctx context.Context, client *http.Client, method, path string, body any, target any) error {
	var r bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&r).Encode(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.endpoint(path), &r)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.opts.APIKey != "" {
		req.Header.Set("api-key", s.opts.APIKey)
	}
	finishObservation := semanticObserveRPC(ctx)
	defer finishObservation()
	semanticRecordRPC(ctx, semanticVectorRPCKind(method, path))
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("qdrant HTTP %d", resp.StatusCode)
	}
	// A successful response, including its trailing bytes, shares one finite
	// response budget. Never use a partial oversized JSON response.
	return decodeSemanticResponse(resp, s.opts.MaxResponseBytes, target)
}
func (s *qdrantSemanticStore) Search(ctx context.Context, q semanticEntry, vector []float64, limit int) (semanticSearchOutcome, error) {
	return s.search(ctx, q, vector, limit, nil)
}

// SearchWithin 把第一阶段的候选集下推给向量库（has_id 过滤）。
//
// 若部署的 Qdrant 不支持 has_id，本次调用会返回错误 —— 调用方（semanticCache.search）
// 不会因此升级为全量检索，而是按 failure-open 回源一次。为了不把「一个可选的
// 优化」变成「一个可用性风险」，生产配置应先用一次探针确认该能力；
// 未确认时把 stage1 关闭（stage1.enabled=false）即可回到完全不变的行为。
func (s *qdrantSemanticStore) SearchWithin(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	if len(ids) == 0 {
		return s.search(ctx, q, vector, limit, nil)
	}
	return s.search(ctx, q, vector, limit, ids)
}

func (s *qdrantSemanticStore) search(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	must := []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}, {"key": "tenant_scope", "match": map[string]string{"value": q.TenantScope}}, {"key": "model_scope", "match": map[string]string{"value": q.ModelScope}}, {"key": "revision_scope", "match": map[string]string{"value": q.RevisionScope}}, {"key": "knowledge_scope", "match": map[string]string{"value": q.KnowledgeScope}}, {"key": "constraint_scope", "match": map[string]string{"value": q.ConstraintScope}}, {"key": "extra_scope", "match": map[string]string{"value": q.ExtraScope}}, {"key": "prompt_scope", "match": map[string]string{"value": q.PromptScope}}}
	if len(ids) > 0 {
		must = append(must, map[string]any{"has_id": ids})
	}
	filter := map[string]any{"must": must}
	body := map[string]any{"query": vector, "filter": filter, "limit": limit, "with_payload": true}
	if s.opts.HNSWEF > 0 {
		body["params"] = map[string]any{"hnsw_ef": s.opts.HNSWEF}
	}
	// A query without dialogue history cannot use the session score. Avoid
	// transferring and decoding potentially large, unused profile histories.
	_, closedTask := semanticClosedTaskProjection(q)
	if q.Session == "" && !closedTask {
		body["with_payload"] = map[string]any{"exclude": []string{"session"}}
	}
	var out struct {
		Result struct {
			Points []struct {
				ID      string         `json:"id"`
				Payload map[string]any `json:"payload"`
				Score   float64        `json:"score"`
			} `json:"points"`
		} `json:"result"`
	}
	err := s.do(ctx, http.MethodPost, "/points/query", body, &out)
	if err != nil {
		return semanticSearchOutcome{}, err
	}
	result := semanticSearchOutcome{Items: make([]semanticEntry, 0, len(out.Result.Points))}
	now := time.Now()
	var diagnosticRows []map[string]any
	for rank, p := range out.Result.Points {
		e, ok := qdrantEntry(p.Payload)
		if q.diagnostic != nil && len(diagnosticRows) < semanticDiagnosticWireLimit { row := semanticDiagnosticCandidate(q, e, p.ID, rank+1, ok, now); row["profile_payload_sha256"] = semanticDiagnosticDigest(p.Payload); row["dense_score"] = p.Score; row["vector_digest_known"] = false; diagnosticRows = append(diagnosticRows, row) }
		if !ok {
			result.FenceRejected++
			continue
		}
		if !e.ExpiresAt.After(now) {
			result.ExpiredRejected++
			continue
		}
		if !sameSemanticFence(q, e) {
			result.FenceRejected++
			continue
		}
		e.ID = p.ID
		e.DenseScore = p.Score
		result.Items = append(result.Items, e)
	}
	semanticDiagnosticSearch(q, diagnosticRows, len(out.Result.Points), "server_response_order", now)
	return result, nil
}

// Load 用 scroll 只取元数据（with_vector=false），供第一阶段的本地索引使用。
//
// 这是**启动期与周期刷新的网络调用，不是每请求**。它刻意不取向量：第一阶段
// 只需要围栏、槽位与关键词，取向量会把这个一次性成本放大到没有必要的量级。
func (s *qdrantSemanticStore) Load(ctx context.Context, limit int) ([]semanticEntry, error) {
	if limit <= 0 {
		limit = DefaultStage1Options().IndexMaxEntries
	}
	body := map[string]any{
		"filter": map[string]any{"must": []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}}},
		"limit":  limit,
		"with_payload": map[string]any{"include": []string{
			"tenant_scope", "model_scope", "revision_scope", "knowledge_scope",
			"constraint_scope", "extra_scope", "prompt_scope", "question", "evidence",
			"slots", "stored_at", "expires_at", "profile_identity_version", "session", "closed_context_free",
		}},
		"with_vector": false,
	}
	var out struct {
		Result struct {
			Points []struct {
				ID      string         `json:"id"`
				Payload map[string]any `json:"payload"`
			} `json:"points"`
			NextPageOffset json.RawMessage `json:"next_page_offset"`
		} `json:"result"`
	}
	client := s.client
	if _, bounded := ctx.Deadline(); bounded {
		// Keep the same connection pool. Only this bounded metadata read uses
		// its caller's background budget rather than the online query timeout.
		background := *client
		background.Timeout = 0
		client = &background
	}
	if err := s.doWithClient(ctx, client, http.MethodPost, "/points/scroll", body, &out); err != nil {
		return nil, err
	}
	if offset := bytes.TrimSpace(out.Result.NextPageOffset); len(offset) > 0 && !bytes.Equal(offset, []byte("null")) {
		return nil, errors.New("semantic index snapshot is incomplete")
	}
	entries := make([]semanticEntry, 0, len(out.Result.Points))
	for _, p := range out.Result.Points {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e, ok := qdrantEntry(p.Payload)
		if !ok || p.ID == "" {
			return nil, errors.New("semantic index snapshot contains an invalid point")
		}
		e.ID = p.ID
		// Keep the proof, not private history, in the vector-free index input.
		e.indexSessionDigest = sha256.Sum256([]byte(e.Session))
		e.Session = ""
		entries = append(entries, e)
	}
	return entries, nil
}
func (s *qdrantSemanticStore) Put(ctx context.Context, e semanticEntry) error {
	payload := map[string]any{"entry_kind": "routecache_semantic", "profile_identity_version": semanticProfileIdentityVersion, "tenant_scope": e.TenantScope, "model_scope": e.ModelScope, "revision_scope": e.RevisionScope, "knowledge_scope": e.KnowledgeScope, "constraint_scope": e.ConstraintScope, "extra_scope": e.ExtraScope, "prompt_scope": e.PromptScope, "question": e.Question, "evidence": e.Evidence, "session": e.Session, "slots": e.Slots, "value": base64.StdEncoding.EncodeToString(e.Value), "content_type": e.ContentType, "stored_at": e.StoredAt.Unix(), "expires_at": e.ExpiresAt.Unix()}
	if e.LifecycleOwner != "" && e.LifecycleGroup != "" {
		payload["lifecycle_owner"] = e.LifecycleOwner
		payload["lifecycle_group"] = e.LifecycleGroup
		payload["lifecycle_created_ms"] = e.StoredAt.UnixMilli()
	}
	payload["closed_context_free"] = e.taskContextFree && e.Evidence == "" && e.Session == ""
	return s.do(ctx, http.MethodPut, "/points?wait=true", map[string]any{"points": []any{map[string]any{"id": e.ID, "vector": e.Vector, "payload": payload}}}, nil)
}
func (s *qdrantSemanticStore) Probe(ctx context.Context, vector []float64) error {
	var out struct {
		Result struct {
			Config struct {
				Params struct {
					Vectors struct {
						Size int `json:"size"`
					} `json:"vectors"`
				} `json:"params"`
			} `json:"config"`
		} `json:"result"`
	}
	if err := s.do(ctx, http.MethodGet, "", nil, &out); err != nil {
		return err
	}
	if out.Result.Config.Params.Vectors.Size != len(vector) {
		return fmt.Errorf("qdrant vector size=%d, embedding size=%d", out.Result.Config.Params.Vectors.Size, len(vector))
	}
	return nil
}
func (s *qdrantSemanticStore) PurgeExpired(time.Time) int { return 0 }
func (s *qdrantSemanticStore) Reset() {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	// A shared collection may contain other data. Delete only RouteCache's
	// explicitly marked semantic entries.
	_ = s.do(ctx, http.MethodPost, "/points/delete?wait=true", map[string]any{"filter": map[string]any{"must": []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}}}}, nil)
}
func qdrantEntry(p map[string]any) (semanticEntry, bool) {
	// Only absence denotes an unversioned legacy profile. An unsupported
	// marker must not silently fall back to legacy on any read path.
	if raw, present := p["profile_identity_version"]; present {
		if version, ok := raw.(string); !ok || version != semanticProfileIdentityVersion {
			return semanticEntry{}, false
		}
	}
	get := func(k string) string { v, _ := p[k].(string); return v }
	evidence, evidenceKnown := p["evidence"].(string)
	session, sessionKnown := p["session"].(string)
	_, sessionPresent := p["session"]
	contextFree := evidenceKnown && sessionKnown && evidence == "" && session == ""
	if marker, present := p["closed_context_free"]; present {
		flag, valid := marker.(bool)
		contextFree = valid && flag && evidenceKnown && evidence == "" && (!sessionPresent || (sessionKnown && session == ""))
	}
	stored, ok1 := p["stored_at"].(float64)
	expires, ok2 := p["expires_at"].(float64)
	value, err := base64.StdEncoding.DecodeString(get("value"))
	if !ok1 || !ok2 || err != nil {
		return semanticEntry{}, false
	}
	slots := map[string]string{}
	if raw, ok := p["slots"].(map[string]any); ok {
		for k, v := range raw {
			if s, ok := v.(string); ok {
				slots[k] = s
			}
		}
	}
	return semanticEntry{TenantScope: get("tenant_scope"), ModelScope: get("model_scope"), RevisionScope: get("revision_scope"), KnowledgeScope: get("knowledge_scope"), ConstraintScope: get("constraint_scope"), ExtraScope: get("extra_scope"), PromptScope: get("prompt_scope"), Question: get("question"), Evidence: evidence, Session: session, taskContextFree: contextFree, Slots: slots, Value: value, ContentType: get("content_type"), StoredAt: time.Unix(int64(stored), 0), ExpiresAt: time.Unix(int64(expires), 0)}, true
}
