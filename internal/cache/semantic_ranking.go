package cache

import (
	"bytes"
	"math"
	"sort"
)

// These are normalized model signals, not calibrated probabilities that a
// cached answer is correct. Ranking and authorization deliberately stay separate.
func semanticUnitScore(value float64) bool {
	return value >= 0 && value <= 1
}

func (o SemanticScoreOptions) denseThreshold() float64 {
	if o.minDense > 0 {
		return o.minDense
	}
	return o.Threshold
}

func semanticCandidateAboveFloor(c semanticCandidate, floor float64) bool {
	if c.sparseAnchor {
		floor *= semanticSparseDenseFraction
	}
	return c.semantic >= floor
}

func semanticModelScoreAccepted(c semanticCandidate, minRerank float64) bool {
	return semanticUnitScore(c.semantic) && semanticUnitScore(c.rerank) &&
		!math.IsNaN(c.logit) && !math.IsInf(c.logit, 0) &&
		semanticUnitScore(minRerank) && c.rerank >= minRerank
}

func semanticAbsoluteScoreAccepted(best semanticCandidate, opts SemanticScoreOptions) bool {
	minRerank := opts.Threshold
	if best.sparseAnchor && best.semantic < opts.denseThreshold() {
		minRerank = max(minRerank, semanticSparseRerankFloor)
	}
	return semanticCandidateAboveFloor(best, opts.denseThreshold()) && semanticModelScoreAccepted(best, minRerank)
}

func semanticDecisionReason(best semanticCandidate, margin float64, opts SemanticScoreOptions, targetMismatch bool) string {
	if targetMismatch {
		return "target_mismatch"
	}
	if !semanticAbsoluteScoreAccepted(best, opts) || math.IsNaN(margin) || math.IsInf(margin, 0) {
		return "low_score"
	}
	if !semanticUnitScore(opts.Margin) || margin < opts.Margin {
		return "low_margin"
	}
	return "accepted"
}

// Keep the original fusion and margin units. Extra ordering keys only resolve
// exact numerical ties; they never add an artificial score or confidence gap.
func finalizeCandidates(candidates []semanticCandidate, model ...bool) {
	for i := range candidates {
		candidate := &candidates[i]
		candidate.score = 0
		if semanticUnitScore(candidate.semantic) && semanticUnitScore(candidate.rerank) {
			candidate.score = candidate.semantic * candidate.rerank
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := &candidates[i], &candidates[j]
		if len(model) > 0 && model[0] && a.logit != b.logit {
			return a.logit > b.logit
		}
		for _, pair := range [][2]float64{{a.score, b.score}, {a.rerank, b.rerank}, {a.semantic, b.semantic}, {a.logit, b.logit}} {
			left, right := pair[0], pair[1]
			if math.IsNaN(left) || math.IsInf(left, 0) {
				left = math.Inf(-1)
			}
			if math.IsNaN(right) || math.IsInf(right, 0) {
				right = math.Inf(-1)
			}
			if left != right {
				return left > right
			}
		}
		if a.entry.ID != b.entry.ID {
			return a.entry.ID < b.entry.ID
		}
		if a.entry.Question != b.entry.Question {
			return a.entry.Question < b.entry.Question
		}
		if a.entry.Evidence != b.entry.Evidence {
			return a.entry.Evidence < b.entry.Evidence
		}
		if a.entry.Session != b.entry.Session {
			return a.entry.Session < b.entry.Session
		}
		return bytes.Compare(a.entry.Value, b.entry.Value) < 0
	})
}

// Suppress competition only for strict identity or separately proved answer
// equivalence. Unknown formats and unproved body differences remain rivals.
func semanticAnswerCompetitor(candidates []semanticCandidate, query ...semanticEntry) int {
	if len(candidates) == 0 {
		return -1
	}
	matcher := newSemanticAnswerMatcher(candidates[0].entry, query...)
	for i := 1; i < len(candidates); i++ {
		candidate := candidates[i]
		if equivalent, _ := matcher.equivalent(candidate.entry); equivalent {
			continue
		}
		return i
	}
	return -1
}

// Compare likelihood ratios before sigmoid saturation. Only plausible,
// structurally valid competitors can require a larger difference.
func semanticEquivalenceMargin(candidates []semanticCandidate, query semanticEntry, opts SemanticScoreOptions, mismatch func(semanticEntry) bool, earlierNo ...semanticCandidate) float64 {
	best := candidates[0]
	// An explicit NO must fail even if the configured margin is zero.
	if best.logit < 0 {
		return -1
	}
	matcher := newSemanticAnswerMatcher(best.entry, query)
	for _, other := range earlierNo {
		if same, _ := matcher.equivalent(other.entry); same {
			return -1
		}
	}
	margin := 1.0
	for _, other := range candidates[1:] {
		same, _ := matcher.equivalent(other.entry)
		if same && other.logit < 0 {
			return -1
		}
		if !semanticCandidateAboveFloor(other, opts.denseThreshold()) || mismatch(other.entry) {
			continue
		}
		// Reject when a conflicting, closer question makes the result
		// ambiguous. Even a strong YES needs adequate dense support.
		denseLead := other.denseScore - best.denseScore
		if denseLead > 0 && other.rerank <= 0.25 && (best.rerank < 0.90 || denseLead >= 0.15) {
			margin = 0
			continue
		}
		if !same && semanticModelScoreAccepted(other, opts.Threshold) {
			margin = min(margin, 2*rerankProbability(best.logit-other.logit)-1)
		}
	}
	return margin
}

func semanticMargin(candidates []semanticCandidate, query ...semanticEntry) float64 {
	if len(candidates) == 0 {
		return 0
	}
	if index := semanticAnswerCompetitor(candidates, query...); index >= 0 {
		return candidates[0].score - candidates[index].score
	}
	return candidates[0].score
}

// A dense top candidate still needs a YES/NO score. A second document can
// be skipped only if it cannot yield an eligible distinct answer.
func semanticEquivalenceSingleCandidate(q semanticEntry, top semanticCandidate, set []semanticCandidate, opts SemanticScoreOptions, mismatch func(semanticEntry) bool) bool {
	if top.denseScore < 0.92 || top.semantic < opts.denseThreshold() || mismatch(top.entry) {
		return false
	}
	matcher := newSemanticAnswerMatcher(top.entry, q)
	for _, other := range set {
		if other.entry.ID == top.entry.ID || !semanticCandidateAboveFloor(other, opts.denseThreshold()) || mismatch(other.entry) {
			continue
		}
		if same, _ := matcher.equivalent(other.entry); !same {
			return false
		}
	}
	return true
}

// Keep the closest representative of each mutually equivalent answer group.
// A non-nil target gate preserves eligibility distinctions for relevance scoring.
func deduplicateSemanticRerank(q semanticEntry, candidates []semanticCandidate, mismatch func(semanticEntry) bool) (representatives, omitted []semanticCandidate) {
	if len(candidates) < 2 {
		return candidates, nil
	}
	groups := make([][]semanticCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		matched := false
		matcher := newSemanticAnswerMatcher(candidate.entry, q)
		for i, group := range groups {
			equivalent := true
			for _, member := range group {
				same, _ := matcher.equivalent(member.entry)
				if !same || (mismatch != nil && mismatch(candidate.entry) != mismatch(member.entry)) {
					equivalent = false
					break
				}
			}
			if equivalent {
				groups[i] = append(group, candidate)
				matched = true
				break
			}
		}
		if !matched {
			groups = append(groups, []semanticCandidate{candidate})
		}
	}
	if len(groups) == len(candidates) {
		return candidates, nil
	}
	representatives = make([]semanticCandidate, 0, len(groups))
	omitted = make([]semanticCandidate, 0, len(candidates)-len(groups))
	for _, group := range groups {
		best := 0
		for index := 1; index < len(group); index++ {
			if group[index].denseScore > group[best].denseScore {
				best = index
			}
		}
		representatives = append(representatives, group[best])
		omitted = append(omitted, group[:best]...)
		omitted = append(omitted, group[best+1:]...)
	}
	return representatives, omitted
}

// In a mixed set an omitted paraphrase may have scored higher than its
// representative. Its semantic score bounds its product with rerank in [0,1].
// If that bound cannot prove the same winner and margin decision, score the
// original shortlist before accepting or rejecting the candidate.
func semanticRerankNeedsOriginal(q semanticEntry, ranked, omitted []semanticCandidate, score SemanticScoreOptions) bool {
	best := ranked[0]
	matcher := newSemanticAnswerMatcher(best.entry, q)
	canPass := semanticAbsoluteScoreAccepted(best, score) && semanticMargin(ranked, q) >= score.Margin
	for _, candidate := range omitted {
		if candidate.semantic >= best.score {
			return true
		}
		if equivalent, _ := matcher.equivalent(candidate.entry); !equivalent && canPass && best.score-candidate.semantic < score.Margin {
			return true
		}
	}
	return false
}
