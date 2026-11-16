package cache

// semanticMarginAudit observes the already-ranked batch using the same answer
// equivalence as the decision. It never changes a score or grants an extra HIT.
func semanticMarginAudit(q semanticEntry, candidates []semanticCandidate) map[string]any {
	rows := make([]map[string]any, 0, min(2, len(candidates)))
	var matcher *semanticAnswerMatcher
	if len(candidates) != 0 {
		matcher = newSemanticAnswerMatcher(candidates[0].entry, q)
	}
	competitor := semanticAnswerCompetitor(candidates, q)
	var competitorEvidence any
	for i, candidate := range candidates {
		identity, recognized := semanticAnswerIdentity(candidate.entry.Value)
		equivalent, proof := matcher.equivalent(candidate.entry)
		if i > 1 && i != competitor {
			continue
		}
		var identityDigest any
		if recognized {
			identityDigest = semanticEvidenceHash(identity)
		}
		row := map[string]any{
			"rank": i + 1, "point_id_sha256": semanticDiagnosticDigest(candidate.entry.ID),
			"profile_scope_values": semanticEvidenceScopes(candidate.entry), "seven_scope_match": sameSemanticFence(q, candidate.entry),
			"task_facts_sha256": semanticDiagnosticDigest(semanticEntryQuestionFactSlots(candidate.entry)),
			"question_sha256":   semanticEvidenceHash([]byte(candidate.entry.Question)),
			"evidence_sha256":   semanticEvidenceHash([]byte(candidate.entry.Evidence)), "session_sha256": semanticEvidenceHash([]byte(candidate.entry.Session)),
			"answer_bytes_sha256": semanticEvidenceHash(candidate.entry.Value), "answer_identity_recognized": recognized,
			"answer_identity_sha256": identityDigest, "answer_equivalent_to_top1": equivalent,
			"answer_equivalence_basis": proof,
			"semantic":                 candidate.semantic, "rerank": candidate.rerank, "fused": candidate.score, "raw_logit": candidate.logit,
		}
		if i < 2 {
			rows = append(rows, row)
		}
		if i == competitor {
			competitorEvidence = row
		}
	}
	var competitorRank any
	if competitor >= 0 {
		competitorRank = competitor + 1
	}
	return map[string]any{"top_two": rows, "first_different_answer_rank": competitorRank,
		"first_different_answer": competitorEvidence, "score_calibrated": false,
		"ranked_candidate_count": len(candidates), "independent_answer_truth_observed": false}
}
