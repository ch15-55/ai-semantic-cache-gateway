package cache

import (
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func TestSemanticRankingDeterministicIncludingSaturatedScores(t *testing.T) {
	base := []semanticCandidate{
		{entry: semanticEntry{ID: "a", Value: []byte("other")}, semantic: .98, rerank: rerankProbability(90), logit: 90},
		{entry: semanticEntry{ID: "z", Value: []byte("best")}, semantic: .98, rerank: rerankProbability(100), logit: 100},
		{entry: semanticEntry{ID: "b", Value: []byte("same strength")}, semantic: .98, rerank: rerankProbability(90), logit: 90},
	}
	rng := rand.New(rand.NewSource(41))
	for i := 0; i < 128; i++ {
		candidates := append([]semanticCandidate(nil), base...)
		rng.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
		finalizeCandidates(candidates)
		got := []string{candidates[0].entry.ID, candidates[1].entry.ID, candidates[2].entry.ID}
		if !reflect.DeepEqual(got, []string{"z", "a", "b"}) {
			t.Fatalf("saturated scores depend on arrival order: %v", got)
		}
		if margin := semanticMargin(candidates); margin != 0 {
			t.Fatalf("tie resolution manufactured confidence: %g", margin)
		}
	}
}

func TestSemanticRankingTieDoesNotAuthorizeReuse(t *testing.T) {
	options := SemanticScoreOptions{Threshold: .92, Margin: .08}
	for _, id := range []string{"alpha", "zeta"} {
		candidates := []semanticCandidate{
			{entry: semanticEntry{ID: id, Value: []byte("answer one")}, semantic: .99, rerank: .99},
			{entry: semanticEntry{ID: "middle", Value: []byte("answer two")}, semantic: .99, rerank: .99},
		}
		finalizeCandidates(candidates)
		if got := semanticDecisionReason(candidates[0], semanticMargin(candidates), options, false); got != "low_margin" {
			t.Fatalf("deterministic first place must not resolve answer ambiguity: %s", got)
		}
	}
}

func TestSemanticRankingRejectsNonfiniteAndOutOfRangeEvidence(t *testing.T) {
	opts := SemanticScoreOptions{Threshold: .92, Margin: .08}
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -.1, 1.01} {
		for _, candidate := range []semanticCandidate{{semantic: bad, rerank: .99}, {semantic: .99, rerank: bad}} {
			if got := semanticDecisionReason(candidate, .2, opts, false); got != "low_score" {
				t.Fatalf("invalid evidence accepted: %+v, reason=%s", candidate, got)
			}
		}
	}
	for _, margin := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got := semanticDecisionReason(semanticCandidate{semantic: .99, rerank: .99}, margin, opts, false); got == "accepted" {
			t.Fatalf("invalid margin accepted: %v", margin)
		}
	}
}

func TestSemanticRankingStrongWinnerAndRealAnswerCompetitor(t *testing.T) {
	candidates := []semanticCandidate{
		{entry: semanticEntry{ID: "winner", Value: []byte("answer A")}, semantic: .99, rerank: .99},
		{entry: semanticEntry{ID: "duplicate", Value: []byte("answer A")}, semantic: .98, rerank: .99},
		{entry: semanticEntry{ID: "rival", Value: []byte("answer B")}, semantic: .8, rerank: .8},
	}
	finalizeCandidates(candidates)
	margin := semanticMargin(candidates)
	if math.Abs(margin-(.99*.99-.8*.8)) > 1e-12 {
		t.Fatalf("margin used a duplicate answer: %g", margin)
	}
	if reason := semanticDecisionReason(candidates[0], margin, SemanticScoreOptions{Threshold: .92, Margin: .08}, false); reason != "accepted" {
		t.Fatalf("clear winner rejected: %s", reason)
	}
	if reason := semanticDecisionReason(candidates[0], margin, SemanticScoreOptions{Threshold: .92, Margin: .08}, true); reason != "target_mismatch" {
		t.Fatalf("ranking bypassed target proof: %s", reason)
	}
	audit := semanticMarginAudit(semanticEntry{}, candidates)
	if audit["first_different_answer_rank"] != 3 {
		t.Fatalf("audit confused the second record with the competing answer: %+v", audit)
	}
	rival, ok := audit["first_different_answer"].(map[string]any)
	if !ok || rival["rank"] != 3 || rival["point_id_sha256"] != semanticDiagnosticDigest("rival") {
		t.Fatalf("real competitor is missing from the audit: %+v", rival)
	}
}
