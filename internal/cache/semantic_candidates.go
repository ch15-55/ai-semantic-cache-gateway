// 模块边界声明
// 职责 混合候选融合、排序与拒绝判定。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"crypto/sha256"
	"math"
	"sort"
	"strings"
	"unicode"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

type semanticCandidate struct {
	denseScore float64
	entry      semanticEntry
	// A native lexical candidate below the dense floor needs independently
	// matching explicit facts and a stronger model verdict.
	sparseAnchor bool
	// score is the fused normalized signal (semantic × rerank) used for ranking and
	// for the top-1 / top-2 margin.
	score float64
	// semantic is the renormalised blend of the signals that are present.
	semantic float64
	// rerank is sigmoid(logit) of the cross-encoder score.
	rerank float64
	// logit retains raw evidence for diagnosis and normalization-tie ordering.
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
	q.disableTaskAST = opts.DisableTaskAST
	q.Slots = semanticEntryQuestionFactSlots(q)
	if len(items) == 0 {
		return nil, tally
	}
	denseScore := make([]float64, len(items))
	lexicalScore := make([]float64, len(items))
	dense := make([]int, 0, len(items))
	sparse := make([]int, 0, len(items))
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
	retrieval := opts.retrieval()
	queryBridge := retrieval.Lexicon.Signature(semanticSparseText(q.Question))
	sparseWeight := make([]float64, len(items))
	for i := range items {
		if len(items[i].Question) > maxSemanticGuardQuestionBytes {
			tally[semanticReasonSlotConflict]++
			continue
		}
		denseScore[i] = semanticDenseScore(vector, items[i])
		if !semanticCandidateAllowed(opts, q, items[i], denseScore[i]) {
			tally[semanticReasonLowScore]++
			continue
		}
		lexicalScore[i] = similarity(q.Question, items[i].Question)
		if retrieval.Lexicon != nil || retrieval.Multilingual {
			entryBridge := retrieval.Lexicon.Signature(semanticSparseText(items[i].Question))
			lexicalScore[i] = bilingualLexicalSimilarity(lexicalScore[i], queryBridge, entryBridge)
			sparseWeight[i] = retrieval.sparseWeight(queryBridge, entryBridge)
		} else {
			sparseWeight[i] = 1
		}
		dense = append(dense, i)
		sparse = append(sparse, i)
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
		rrf[i] += 1 / float64(semanticRRFOffset+rank+1)
	}
	for rank, i := range sparse {
		if rank >= opts.SparseCandidates {
			break
		}
		rrf[i] += sparseWeight[i] / float64(semanticRRFOffset+rank+1)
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
		entry.disableTaskAST = opts.DisableTaskAST
		entry.Slots = semanticEntryQuestionFactSlots(entry)
		if reason := semanticCandidateSlotRejection(q, entry, opts); reason != 0 {
			tally[reason]++
			continue
		}
		out = append(out, semanticCandidate{entry: entry, denseScore: denseScore[i], semantic: semanticSignalScoreWith(q, entry, denseScore[i], opts, similarity)})
	}
	sortSemanticCandidateSignals(out)
	return out, tally
}

func semanticCandidateSlotRejection(q, entry semanticEntry, opts SemanticOptions) int {
	if opts.GuardMode == guardpolicy.ModelOnly {
		return 0
	}
	if opts.Reranker.Equivalence && (opts.constraintConflict(q.Question, entry.Question) ||
		semanticComparisonConflict(q.Question, entry.Question) || semanticExplicitPolarityConflict(q.Question, entry.Question)) {
		return semanticReasonSlotConflict
	}
	if opts.VectorStore.Driver == "redis_stack" && !opts.Reranker.Equivalence && semanticNegatedPredicateMismatch(q.Question, entry.Question) {
		return semanticReasonNegationConflict
	}
	switch semanticSlotMismatch(q.Slots, entry.Slots, opts.Reranker.Equivalence) {
	case semanticSlotValueConflict:
		return semanticReasonSlotConflict
	case semanticSlotMissing:
		return semanticReasonMissingSlot
	case semanticSlotNegationConflict:
		return semanticReasonNegationConflict
	default:
		return 0
	}
}

func sortSemanticCandidateSignals(out []semanticCandidate) {
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].semantic == out[j].semantic {
			return out[i].entry.ID < out[j].entry.ID
		}
		return out[i].semantic > out[j].semantic
	})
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
		aboveFloor := semanticCandidateAboveFloor(candidate, threshold)
		allLow = allLow && !aboveFloor
		possible = possible || aboveFloor && !mismatch(candidate.entry)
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
		allLow = allLow && !semanticCandidateAboveFloor(candidate, threshold)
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
	if best == semanticReasonNoCandidates && tally[semanticReasonLowScore] > 0 {
		return semanticReasonLowScore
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
