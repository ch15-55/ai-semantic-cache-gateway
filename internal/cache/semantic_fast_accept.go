package cache

func (opts SemanticOptions) fastAcceptEnabled() bool {
	return opts.MinCosine > 0 && opts.FastAcceptCosine >= max(0.95, opts.MinCosine) && opts.FastAcceptCosine <= 1 &&
		opts.VectorStore.Driver == "redis_stack" && opts.strictCompletion && opts.SingleTurnOnly &&
		opts.SkipTemporal && opts.MaxTemperature != nil && *opts.MaxTemperature >= 0 && *opts.MaxTemperature <= 0.30 &&
		opts.MinLengthRatio > 0 && opts.MinLengthRatio <= 1 && opts.MaxLengthRatio >= 1
}

// Match on measured dense scores after the normal retrieval and slot gates.
// A plausible different answer can block fast acceptance even just below the
// normal candidate cutoff or outside the rerank shortlist.
func semanticFastWinner(q semanticEntry, vector []float64, candidates []semanticCandidate, retrieved []semanticEntry,
	opts SemanticOptions, mismatch func(semanticEntry) bool) (semanticCandidate, float64, bool) {
	if !opts.fastAcceptEnabled() || len(candidates) == 0 || !q.taskContextFree || temporalQuestion.MatchString(q.Question) {
		return semanticCandidate{}, 0, false
	}
	best := candidates[0]
	entry := best.entry
	if opts.retrieval().Multilingual {
		if _, _, across := semanticCrossScriptLengths(q.Question, entry.Question); across {
			return semanticCandidate{}, 0, false
		}
	}
	dense := semanticDenseScore(vector, entry)
	if dense < opts.FastAcceptCosine || best.semantic < opts.Score.denseThreshold() || dense < opts.Score.Margin ||
		!entry.taskContextFree || !semanticCandidateAllowed(opts, q, entry, dense) || !sameSemanticFence(q, entry) || temporalQuestion.MatchString(entry.Question) ||
		!semanticLengthAllowed(q.Question, entry.Question, max(0.80, opts.MinLengthRatio), min(1.25, opts.MaxLengthRatio)) ||
		q.Slots[string(slotFact)] != entry.Slots[string(slotFact)] ||
		semanticSlotMismatch(q.Slots, entry.Slots) != semanticSlotMatch ||
		semanticPredicateMismatch(q.Question, entry.Question, false) || mismatch(entry) {
		return semanticCandidate{}, 0, false
	}

	matcher := newSemanticAnswerMatcher(entry, q)
	margin := dense
	for _, other := range retrieved {
		gap := dense - semanticDenseScore(vector, other)
		if gap >= margin || !sameSemanticFence(q, other) || !completeStopAnswer(other.Value) {
			continue
		}
		other.disableTaskAST = opts.DisableTaskAST
		other.Slots = semanticEntryQuestionFactSlots(other)
		if semanticSlotMismatch(q.Slots, other.Slots) != semanticSlotMatch ||
			semanticNegatedPredicateMismatch(q.Question, other.Question) {
			continue
		}
		if equal, _ := matcher.equivalent(other); !equal {
			margin = gap
			if margin < opts.Score.Margin {
				return semanticCandidate{}, 0, false
			}
		}
	}
	best.score = dense
	return best, margin, true
}
