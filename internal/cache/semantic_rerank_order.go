package cache

import (
	"cmp"
	"slices"
)

// Order the actual model documents, not just their cache digest. Keep duplicate
// documents and their independent answers as separate candidates throughout.
func semanticCanonicalRerankCandidates(candidates []semanticCandidate) ([]semanticCandidate, []int) {
	order := make([]int, len(candidates))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		left, right := candidates[a].entry, candidates[b].entry
		if value := cmp.Compare(left.Question+"\n"+left.Evidence, right.Question+"\n"+right.Evidence); value != 0 {
			return value
		}
		for _, pair := range [][2]string{{left.TenantScope, right.TenantScope}, {left.ModelScope, right.ModelScope},
			{left.RevisionScope, right.RevisionScope}, {left.KnowledgeScope, right.KnowledgeScope},
			{left.ConstraintScope, right.ConstraintScope}, {left.ExtraScope, right.ExtraScope}, {left.PromptScope, right.PromptScope}} {
			if value := cmp.Compare(pair[0], pair[1]); value != 0 {
				return value
			}
		}
		return 0
	})
	ordered := make([]semanticCandidate, len(candidates))
	for i, original := range order {
		ordered[i] = candidates[original]
	}
	return ordered, order
}

func semanticRestoreRerankScores(candidates, ordered []semanticCandidate, order []int) {
	for i, original := range order {
		candidates[original].logit, candidates[original].rerank = ordered[i].logit, ordered[i].rerank
	}
}
