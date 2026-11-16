package cache

import "bytes"

// semanticMarginAudit observes the already-ranked batch only. Answer identity
// equality is not independent business truth and never grants an extra HIT.
func semanticMarginAudit(q semanticEntry, candidates []semanticCandidate) map[string]any {
	rows := make([]map[string]any, 0, min(2, len(candidates)))
	var firstIdentity []byte
	var firstRecognized bool
	if len(candidates) != 0 {
		firstIdentity, firstRecognized = semanticAnswerIdentity(candidates[0].entry.Value)
	}
	competitor := -1
	for i, candidate := range candidates {
		identity, recognized := semanticAnswerIdentity(candidate.entry.Value)
		equivalent := bytes.Equal(candidate.entry.Value, candidates[0].entry.Value) ||
			(firstRecognized && recognized && bytes.Equal(identity, firstIdentity))
		if i > 0 && !equivalent && competitor < 0 {
			competitor = i
		}
		if i > 1 {
			continue
		}
		var identityDigest any
		if recognized {
			identityDigest = semanticEvidenceHash(identity)
		}
		rows = append(rows, map[string]any{
			"rank": i + 1, "point_id_sha256": semanticDiagnosticDigest(candidate.entry.ID),
			"profile_scope_values": semanticEvidenceScopes(candidate.entry), "seven_scope_match": sameSemanticFence(q, candidate.entry),
			"task_facts_sha256": semanticDiagnosticDigest(semanticEntryQuestionFactSlots(candidate.entry)),
			"question_sha256":   semanticEvidenceHash([]byte(candidate.entry.Question)),
			"evidence_sha256":   semanticEvidenceHash([]byte(candidate.entry.Evidence)), "session_sha256": semanticEvidenceHash([]byte(candidate.entry.Session)),
			"answer_bytes_sha256": semanticEvidenceHash(candidate.entry.Value), "answer_identity_recognized": recognized,
			"answer_identity_sha256": identityDigest, "answer_equivalent_to_top1": equivalent,
			"semantic": candidate.semantic, "rerank": candidate.rerank, "fused": candidate.score,
		})
	}
	var competitorRank any
	if competitor >= 0 {
		competitorRank = competitor + 1
	}
	return map[string]any{"top_two": rows, "first_different_answer_rank": competitorRank,
		"ranked_candidate_count": len(candidates), "independent_answer_truth_observed": false}
}
