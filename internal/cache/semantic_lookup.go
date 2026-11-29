// 模块边界声明
// 职责 Stage-1/Stage-2 查找及失败回落。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"

	"errors"
	"maas-smart-gateway/internal/cache/guardpolicy"
	"time"
)

func remainingContext(ctx context.Context) time.Duration {
	if d, ok := ctx.Deadline(); ok {
		return time.Until(d)
	}
	return 0
}

func safeSemanticError(err error) string {
	if errors.Is(err, errSemanticRerankBreakerOpen) {
		return "reranker_breaker_open"
	}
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
	queryBudget, syncBudget := s.opts.lookupRequestBudgets(in)
	parent, cancelBudget := bindSyncBudget(parent, syncBudget)
	defer cancelBudget()
	if queryBudget != s.opts.lookupQueryBudget() {
		parent = context.WithValue(parent, semanticQueryBudgetKey{}, queryBudget)
	}
	decisionComplete := false
	closeNeighbor := false
	rememberMiss := func(q semanticEntry) {
		if !closeNeighbor {
			s.rememberRepeatMiss(q)
		}
	}
	defer func() { result.closeNeighborMiss = closeNeighbor && !result.Hit }()
	if s.opts.CompleteLookup {
		defer func() {
			result.DecisionComplete = decisionComplete && parent.Err() == nil && !result.Failed && !result.TimedOut
		}()
	}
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
		reportedBudget := queryBudget
		if s.opts.CompleteLookup {
			reportedBudget = s.opts.QueryBudget
		}
		trace.Add("entry", map[string]any{"l3_executed": true, "mode": s.opts.Mode, "tenant": in.TenantID, "model": in.Model, "model_revision": in.ModelRevision, "knowledge_revision": s.opts.KnowledgeRevision, "remaining_budget_ms": float64(remaining.Microseconds()) / 1000, "query_budget_ms": float64(reportedBudget.Microseconds()) / 1000, "stage1_enabled": s.opts.Stage1.stage1Enabled(), "score_threshold": s.opts.Score.Threshold, "margin_threshold": s.opts.Score.Margin, "threshold_unit": "probability", "dense_candidates": s.opts.DenseCandidates, "sparse_candidates": s.opts.SparseCandidates, "rerank_candidates": s.opts.RerankCandidates, "collection": s.opts.VectorStore.Collection, "embedding_model": s.opts.Embedding.Model})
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
	reuseShadow := s.reuseShadow != nil && s.reuseShadow.opts.Mode == "shadow"
	deferSlots := trace == nil && !reuseShadow && s.opts.Stage1.FenceOnly && s.opts.Stage1.stage1Enabled()
	q, prepared, unscoped := s.entryBaseFrom(in, s.opts.AnswerGuard.Enabled)
	if !deferSlots {
		q.completeSemanticEntry(prepared, unscoped)
	}
	q.diagnostic = trace
	if trace != nil {
		trace.Add("query_scopes", map[string]any{"query_scope_values": semanticEvidenceScopes(q), "slots_sha256": semanticDiagnosticDigest(q.Slots), "session_sha256": semanticDiagnosticDigest(q.Session), "evidence_sha256": semanticDiagnosticDigest(q.Evidence), "session_empty": q.Session == "", "evidence_empty": q.Evidence == "", "task_context_free": q.taskContextFree})
	}
	if reuseShadow {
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

	// ---- 第一阶段：候选规划 ----
	plan := s.planSemanticLookup(parent, q)
	noFence := plan.Verdict == stage1DefiniteMiss && plan.ReasonCode == semanticReasonNoFenceEntries
	if deferSlots && !noFence {
		q.completeSemanticEntry(prepared, unscoped)
	}
	options := s.opts
	if trace != nil {
		options.guardRuleObserved = func(rule string) {
			trace.Add("domain_guard", map[string]any{"rule": rule})
		}
	}
	targets := semanticTargetMemo{query: q, options: options}
	if trace != nil {
		n := min(len(plan.CandidateIDs), semanticDiagnosticWireLimit)
		ids := make([]string, n)
		for i := range ids {
			ids[i] = semanticDiagnosticDigest(plan.CandidateIDs[i])
		}
		trace.Add("stage1_ids", map[string]any{"candidate_ids_sha256": ids, "candidate_count": len(plan.CandidateIDs), "captured_count": n, "truncated": n < len(plan.CandidateIDs), "global_rank_known": false})
	}
	reuseEnforce := !noFence && s.opts.GuardMode != guardpolicy.ModelOnly && s.reuseEnforceEligible(q)
	if reuseEnforce || plan.Verdict != stage1DefiniteMiss {
		s.beginProfileLookup()
		defer s.endProfileLookup()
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
	if reuseEnforce {
		q.diagnosticPath = "reuse_enforce"
	}
	if trace != nil {
		trace.Add("lookup_branch", map[string]any{"path": q.diagnosticPath, "observed": true})
	}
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
		decisionComplete = true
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
		decisionComplete = true
		s.skips.repeatMiss.Add(1)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": "repeat_miss"})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: "repeat_miss", Reason: "repeat_miss"}
	}

	// ---- 第二阶段准入：熔断 / 剩余预算 / 有界并发 ----
	release, ok := s.admitSemanticLookupWorkflowObserved(parent, admission, workflow, workflowPool, q)
	if trace != nil {
		trace.Add("normal_admission", map[string]any{"accepted": ok, "admission": admission, "workflow": workflow, "workflow_pool": workflowPool})
	}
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

	ctx, cancel := bindSyncBudget(parent, queryBudget)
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
	strictAnswerGroups := s.opts.Reranker.Equivalence && s.opts.Reranker.DeduplicateEquivalentAnswers
	// Single-slot dependencies cannot overlap embedding and reranking.
	// Predicted metadata lacks the answer bytes needed to choose representatives.
	allowSpeculation := semanticRedisSparseLimit(s.opts) == 0 && !strictAnswerGroups && s.opts.FastAcceptCosine == 0 && s.rerankSlots == nil && (s.sem == nil || cap(s.sem) > 1)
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
		result := s.lookupRetrievalFailure(ctx, err, plan.Reason, semanticEmbeddingStage, embedStarted)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "failure_open", "reason": result.Reason})
		}
		return result
	}
	s.breaker.retrievalSucceeded(semanticEmbeddingStage)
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
	searchLimit := maxInt(s.opts.DenseCandidates, s.opts.SparseCandidates)
	if semanticRedisSparseLimit(s.opts) > 0 {
		searchLimit = s.opts.DenseCandidates
	}
	found, err := s.searchObserved(ctx, q, v, searchLimit, plan.CandidateIDs, vector)
	if err != nil {
		semanticObserveTerminal(observation, ctx, "vector", vector, err)
		if trace != nil {
			trace.Add("qdrant", map[string]any{"status": "failed", "collection": s.opts.VectorStore.Collection, "elapsed_ms": float64(time.Since(searchStarted).Microseconds()) / 1000, "error": safeSemanticError(err)})
		}
		result := s.lookupRetrievalFailure(ctx, err, plan.Reason, semanticVectorStage, searchStarted)
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "failure_open", "reason": result.Reason})
		}
		return result
	}
	s.breaker.retrievalSucceeded(semanticVectorStage)
	if found.IndependentSparse {
		fused := semanticIndependentRRF(found.Items, found.SparseItems, q.Question, s.opts.retrieval())
		if trace != nil {
			trace.Add("redis_rrf", map[string]any{"dense_count": len(found.Items), "sparse_count": len(found.SparseItems),
				"sparse_only_count": len(fused) - len(found.Items), "fused_count": len(fused)})
		}
		found.Items = fused
	}
	searchStatus := "completed"
	if len(found.Items) == 0 {
		searchStatus = "empty_result"
	}
	if trace != nil {
		trace.Add("qdrant", map[string]any{"status": searchStatus, "collection": s.opts.VectorStore.Collection, "elapsed_ms": float64(time.Since(searchStarted).Microseconds()) / 1000, "filter": map[string]any{"entry_kind": "routecache_semantic", "tenant_scope": q.TenantScope, "model_scope": q.ModelScope, "revision_scope": q.RevisionScope, "knowledge_scope": q.KnowledgeScope, "constraint_scope": q.ConstraintScope, "extra_scope": q.ExtraScope, "prompt_scope": q.PromptScope, "stage1_has_id": plan.CandidateIDs}, "limit": searchLimit, "returned_count": len(found.Items), "rejected_expired": found.ExpiredRejected, "rejected_fence": found.FenceRejected, "candidates": semanticCandidateTrace(q, found.Items)})
	}
	if len(found.Items) == 0 {
		s.breaker.succeed()
		decisionComplete = true
		rememberMiss(q)
		s.rejections.add(semanticReasonForEmptySearch(found))
		reason := semanticReasonNames[semanticReasonForEmptySearch(found)]
		if trace != nil {
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": reason})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: reason}
	}
	if s.opts.SuppressAmbiguousWriteback && s.opts.Reranker.Equivalence && !shadow {
		// A failed equivalence check within an existing semantic neighborhood
		// cannot authorize another interchangeable profile. Save the origin
		// response in the exact cache through its independent writeback path.
		for _, entry := range found.Items {
			if semanticDenseScore(v, entry) >= max(0.80, s.opts.MinCosine) {
				closeNeighbor = true
				break
			}
		}
	}
	var candidates []semanticCandidate
	var slotTally [semanticReasonCount]int
	if found.IndependentSparse {
		candidates, slotTally = redisHybridCandidates(q, v, found.Items, found.SparseItems, options)
	} else {
		candidates, slotTally = hybridCandidates(q, v, found.Items, options)
	}
	if trace != nil {
		trace.Add("normal_hybrid_set", map[string]any{"candidate_count": len(candidates), "candidate_ids_sha256": semanticDiagnosticCandidateIDs(candidates), "slot_rejections": slotTally, "individual_drop_subgate_known": false})
	}
	if len(candidates) == 0 {
		s.breaker.succeed()
		decisionComplete = true
		rememberMiss(q)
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
	if strictAnswerGroups {
		// Select the closest entry per answer before counting shortlist slots.
		// A weaker paraphrase must never get another vote on the same answer.
		candidates, _ = deduplicateSemanticRerank(q, candidates, nil)
	}
	if len(candidates) > s.opts.RerankCandidates {
		candidates = shortlistForRerank(candidates, s.opts.RerankCandidates)
	}
	if trace != nil {
		trace.Add("normal_shortlist", map[string]any{"candidate_count": len(candidates), "candidate_ids_sha256": semanticDiagnosticCandidateIDs(candidates)})
	}
	// Skip scoring only if no shortlisted candidate can pass the local gate.
	// Keep distinct answers that compete in the margin calculation.
	if reason := semanticCertainRejection(q, candidates, s.opts.Score.denseThreshold(), targets.mismatch); reason != 0 {
		decisionComplete = true
		if ranking != nil {
			ranking.Mode = semanticRejectionVetoMode(q, fullCandidates, s.opts.Score.denseThreshold(), targets.mismatch)
		}
		s.breaker.succeed()
		s.rejections.add(reason)
		if shadow {
			s.shadows.Add(1)
		} else {
			rememberMiss(q)
		}
		name := semanticReasonNames[reason]
		if trace != nil {
			trace.Add("candidate_validation", map[string]any{"status": "rejected", "reason": name, "candidate_count": len(candidates)})
			trace.Add("rerank", map[string]any{"status": "not_executed", "reason": name})
			trace.Add("final", map[string]any{"outcome": "MISS", "reason": name, "scores_measured": false})
		}
		return SemanticLookupResult{Shadow: shadow, Stage1: plan.Reason, Reason: name}
	}
	best, margin, proven := semanticFastWinner(q, v, fullCandidates, found.Items, s.opts, targets.mismatch)
	allowed, targetMismatch := proven, false
	if proven {
		if ranking != nil {
			ranking.Mode = "fast_accept_cosine"
		}
		if trace != nil {
			trace.Add("rerank", map[string]any{"status": "not_executed", "reason": "fast_accept_cosine"})
		}
	} else {
		original := candidates
		var omitted []semanticCandidate
		single := s.opts.Reranker.Equivalence && !strictAnswerGroups && len(candidates) > 1 &&
			semanticEquivalenceSingleCandidate(q, candidates[0], fullCandidates, s.opts.Score, targets.mismatch)
		if single {
			candidates = candidates[:1]
		} else if s.opts.Reranker.DeduplicateEquivalentAnswers && !strictAnswerGroups {
			candidates, omitted = deduplicateSemanticRerank(q, candidates, targets.mismatch)
		} else if s.opts.FastAcceptCosine != 0 && len(candidates) > 1 && semanticAnswerCompetitor(fullCandidates, q) == -1 {
			candidates = candidates[:1]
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
			if rerankErr == nil && len(omitted) > 0 && len(candidates) > 1 {
				finalizeCandidates(candidates, s.opts.Reranker.Equivalence)
				if semanticRerankNeedsOriginal(q, candidates, omitted, s.opts.Score) {
					if trace != nil {
						trace.Add("rerank_fallback", map[string]any{"reason": "unproved_margin", "documents": len(original)})
					}
					candidates = original
					rerankErr = s.timedRerankPoolObserved(ctx, q.Question, candidates, ranking, rerankPool)
				}
			}
		} else if ranking != nil {
			ranking.Mode = "speculative"
			ranking.Caller = semanticObservedSince(applyStarted)
			semanticObserveStatus(ranking, rerankErr)
		}
		var earlierNo []semanticCandidate
		if rerankErr == nil && single {
			if candidates[0].rerank < max(0.90, s.opts.Score.Threshold) {
				if candidates[0].logit < 0 {
					earlierNo = append(earlierNo, candidates[0])
				}
				candidates = original
				rerankErr = s.timedRerankPoolObserved(ctx, q.Question, candidates, ranking, rerankPool)
			} else if trace != nil {
				trace.Add("rerank_shortcut", map[string]any{"scored_documents": 1, "shortlist_documents": len(original)})
			}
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
			result := s.lookupRerankFailure(ctx, err, plan.Reason)
			if trace != nil {
				reason := result.Reason
				if result.TimedOut {
					reason = "reranker_timeout"
				}
				trace.Add("final", map[string]any{"outcome": "failure_open", "reason": reason})
			}
			return result
		}
		if trace != nil {
			trace.Add("rerank", map[string]any{"status": "completed", "elapsed_ms": float64(rerankElapsed.Microseconds()) / 1000, "speculative_reuse": speculated, "candidates": semanticScoreTrace(candidates)})
		}
		finalizeCandidates(candidates, s.opts.Reranker.Equivalence)
		best = candidates[0]
		if s.opts.Reranker.Equivalence {
			margin = semanticEquivalenceMargin(candidates, q, s.opts.Score, targets.mismatch, earlierNo...)
		} else {
			margin = semanticMargin(candidates, q)
		}
		// Post-hit target consistency: a high score only proves the two sentences
		// look alike, not that the stored answer answers *this* question.  The
		// winning entry is re-checked with the symmetric claim-scope rule before any
		// answer is allowed to leave the cache.
		targetMismatch = semanticAbsoluteScoreAccepted(best, s.opts.Score) && targets.mismatch(best.entry)
		allowed = semanticDecisionReason(best, margin, s.opts.Score, targetMismatch) == "accepted"
	}
	s.breaker.succeed()
	decisionComplete = true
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
		rememberMiss(q)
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
	return SemanticLookupResult{sourceID: best.entry.ID, Hit: true, Entry: &Entry{
		Value: append([]byte(nil), best.entry.Value...), ContentType: best.entry.ContentType,
		Origin: best.entry.Origin, StoredAt: best.entry.StoredAt, ExpiresAt: best.entry.ExpiresAt,
	}, Layer: "L3", Score: best.score, Margin: margin, Stage1: plan.Reason, Reason: "accepted"}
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
	s.profileEmbedMu.Lock()
	s.lookupEmbeddings.Add(1)
	s.cancelBackgroundEmbedding()
	s.profileEmbedMu.Unlock()
	defer s.lookupEmbeddings.Add(-1)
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
	err := s.rerankMemo.runPoolObserved(s.withRerankBreaker(ctx), s.opts, semanticRerankQuery(question), candidates, observation, pool, s.rerankAdmission(len(candidates)))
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
	if semanticDecisionReason(best, margin, score, false) == "low_score" {
		return semanticReasonLowScore
	}
	return semanticReasonLowMargin
}

func (s *semanticCache) lookupFailure(ctx context.Context, err error, stage1 string) SemanticLookupResult {
	return s.recordLookupFailure(ctx, err, stage1, s.breaker.fail)
}

func (s *semanticCache) lookupRetrievalFailure(ctx context.Context, err error, stage1 string, stage semanticRetrievalStage, started time.Time) SemanticLookupResult {
	if !isSemanticTimeout(err) {
		return s.lookupFailure(ctx, err, stage1)
	}
	return s.recordLookupFailure(ctx, err, stage1, func(now time.Time, opts SemanticBreakerOptions) {
		s.breaker.retrievalTimedOut(stage, started, now, opts)
	})
}

func (s *semanticCache) lookupRerankFailure(ctx context.Context, err error, stage1 string) SemanticLookupResult {
	if errors.Is(err, errSemanticRerankBreakerOpen) {
		s.skips.rerankBreakerOpen.Add(1)
		return SemanticLookupResult{Stage1: stage1, Reason: "reranker_breaker_open"}
	}
	if errors.Is(err, errSemanticRerankBudget) {
		s.skips.rerankPreRPCBudget.Add(1)
	}
	// Votes belong to the worker that dispatched the RPC. Waiters may share
	// work or run out of query budget before dispatching anything.
	return s.recordLookupFailure(ctx, err, stage1, nil)
}

func (s *semanticCache) recordLookupFailure(ctx context.Context, err error, stage1 string, vote func(time.Time, SemanticBreakerOptions)) SemanticLookupResult {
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
	if vote != nil && !budgetExpired {
		vote(now, s.opts.Tuning.Breaker)
	}
	if budgetExpired || isSemanticTimeout(err) {
		s.timeouts.Add(1)
		s.rejections.add(semanticReasonTimeout)
		return SemanticLookupResult{TimedOut: true, Failed: true, Stage1: stage1, Reason: "timeout"}
	}
	s.rejections.add(semanticReasonDependency)
	return SemanticLookupResult{Failed: true, Stage1: stage1, Reason: "dependency_error"}
}
