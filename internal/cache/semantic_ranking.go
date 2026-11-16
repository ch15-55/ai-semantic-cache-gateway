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

func semanticAbsoluteScoreAccepted(best semanticCandidate, opts SemanticScoreOptions) bool {
	return semanticUnitScore(best.semantic) && semanticUnitScore(best.rerank) &&
		!math.IsNaN(best.logit) && !math.IsInf(best.logit, 0) &&
		semanticUnitScore(opts.Threshold) &&
		best.semantic >= opts.Threshold && best.rerank >= opts.Threshold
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
func finalizeCandidates(candidates []semanticCandidate) {
	for i := range candidates {
		candidate := &candidates[i]
		candidate.score = 0
		if semanticUnitScore(candidate.semantic) && semanticUnitScore(candidate.rerank) {
			candidate.score = candidate.semantic * candidate.rerank
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := &candidates[i], &candidates[j]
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

func semanticMargin(candidates []semanticCandidate, query ...semanticEntry) float64 {
	if len(candidates) == 0 {
		return 0
	}
	if index := semanticAnswerCompetitor(candidates, query...); index >= 0 {
		return candidates[0].score - candidates[index].score
	}
	return candidates[0].score
}
