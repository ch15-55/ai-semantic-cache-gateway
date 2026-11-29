package cache

import (
	"cmp"
	"encoding/json"
	"math"
	"os"
	"slices"
	"testing"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

type routeBPair struct {
	ID                string `json:"id"`
	AnchorID          string `json:"anchor_id"`
	Query, Anchor     string
	QueryLang         string `json:"query_lang"`
	AnchorLang        string `json:"anchor_lang"`
	Positive          bool
	Score             *float64
	QueryVector       []float64 `json:"query_vector"`
	AnchorVector      []float64 `json:"anchor_vector"`
	MultiQueryVector  []float64 `json:"multi_query_vector"`
	MultiAnchorVector []float64 `json:"multi_anchor_vector"`
}

type routeBCount struct {
	Positive, Negative         int
	Scored, Reused, FalseReuse int
	DenseTop1, DenseTop8       int
	HybridTop1, HybridTop8     int
	Reasons                    map[string]int
}

func TestRouteBFrozenL2(t *testing.T) {
	input, output := os.Getenv("ROUTECACHE_ROUTE_B_L2_INPUT"), os.Getenv("ROUTECACHE_ROUTE_B_L2_RECEIPT")
	if input == "" || output == "" {
		t.Skip("set frozen L2 vectors and output path for the route B diagnostic")
	}
	raw, err := os.ReadFile(input)
	if err != nil {
		t.Fatal(err)
	}
	var rows []routeBPair
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	dimensions := []int{512, 512, 384, 384}
	anchors := map[string]routeBPair{}
	var positives, scored int
	for _, row := range rows {
		anchors[row.AnchorID] = row
		if row.Positive {
			positives++
		}
		if row.Score != nil {
			scored++
		}
		for i, vector := range [][]float64{row.QueryVector, row.AnchorVector, row.MultiQueryVector, row.MultiAnchorVector} {
			if len(vector) != dimensions[i] {
				t.Fatalf("expected %d dimensions, got %d for %s", dimensions[i], len(vector), row.ID)
			}
		}
	}
	if positives != 260 || len(rows) != 400 || len(anchors) != 80 {
		t.Fatalf("wrong frozen corpus: positives=%d rows=%d anchors=%d", positives, len(rows), len(anchors))
	}
	var ids []string
	for id := range anchors {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	base := SemanticOptions{
		MinCosine: .66, MinLengthRatio: .55, MaxLengthRatio: 1.65, DenseCandidates: 8, SparseCandidates: 8, FusedCandidates: 8,
		Score:    SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, minDense: .66, Threshold: .657, Margin: .30},
		Reranker: SemanticServiceOptions{Equivalence: true},
	}
	type perRow struct {
		ID, Direction, Reason string
		Positive              bool
		Cosine                float64
		LogOdds               *float64
		DenseRank, HybridRank int
	}
	type result struct {
		Arms                           map[string]map[string]*routeBCount
		Rows                           map[string][]perRow
		Anchors, RowsScored, RowsTotal int
	}
	stats := result{map[string]map[string]*routeBCount{}, map[string][]perRow{}, len(anchors), scored, len(rows)}
	for _, arm := range []struct {
		name                 string
		multilingual, bridge bool
		mode                 guardpolicy.GuardMode
	}{
		{"bge_lexical_full", false, false, guardpolicy.Full},
		{"bge_bridge_full", false, true, guardpolicy.Full},
		{"bge_bridge_generic_only", false, true, guardpolicy.GenericOnly},
		{"e5_dense_first_full", true, false, guardpolicy.Full},
		{"e5_dense_first_generic_only", true, false, guardpolicy.GenericOnly},
	} {
		opts := base
		opts.GuardMode = arm.mode
		retrieval := SemanticRetrievalOptions{Multilingual: arm.multilingual}
		if arm.bridge {
			retrieval.Lexicon = base.retrieval().Lexicon
		}
		opts.Retrieval = &retrieval
		stats.Arms[arm.name] = map[string]*routeBCount{}
		var seeds []semanticEntry
		for _, id := range ids {
			row := anchors[id]
			vector := row.AnchorVector
			if arm.multilingual {
				vector = row.MultiAnchorVector
			}
			entry := semanticEntry{ID: id, Question: row.Anchor, Vector: vector}
			entry.Slots = semanticInitialSlots(entry)
			seeds = append(seeds, entry)
		}
		for _, row := range rows {
			q := semanticEntry{Question: row.Query}
			q.Slots = semanticInitialSlots(q)
			vector, anchorVector := row.QueryVector, row.AnchorVector
			if arm.multilingual {
				vector, anchorVector = row.MultiQueryVector, row.MultiAnchorVector
			}
			anchor := semanticEntry{ID: row.AnchorID, Question: row.Anchor, Vector: anchorVector}
			anchor.Slots = semanticInitialSlots(anchor)
			denseScore := cosine(vector, anchorVector)
			// Only its paired warmup prompt supplies replay evidence in this
			// diagnostic. The cross-scope rank below is retrieval-only.
			candidates, rejected := hybridCandidates(q, vector, []semanticEntry{anchor}, opts)
			reason := "judge_unavailable"
			match := func(e semanticEntry) bool { return semanticTargetMismatchWith(q, e, opts) }
			switch {
			case len(candidates) == 0:
				reason = "candidate_gate"
				if rejected[semanticReasonLowScore] > 0 {
					reason = "dense_or_length_gate"
				}
			case match(anchor):
				reason = "target_mismatch"
			case row.Score != nil:
				candidates[0].logit = *row.Score
				candidates[0].rerank = rerankProbability(*row.Score)
				margin := semanticEquivalenceMargin(candidates, q, opts.Score, match)
				reason = semanticDecisionReason(candidates[0], margin, opts.Score, false)
			}
			denseRank, hybridRank := 0, 0
			if row.Positive {
				denseRank, hybridRank = routeBRanks(q, vector, seeds, anchor.ID, retrieval)
			}
			direction := row.AnchorLang + "->" + row.QueryLang
			for _, key := range []string{direction, "all"} {
				count := stats.Arms[arm.name][key]
				if count == nil {
					count = &routeBCount{Reasons: map[string]int{}}
					stats.Arms[arm.name][key] = count
				}
				count.Reasons[reason]++
				if row.Score != nil {
					count.Scored++
				}
				if row.Positive {
					count.Positive++
					if reason == "accepted" {
						count.Reused++
					}
					if denseRank == 1 {
						count.DenseTop1++
					}
					if denseRank > 0 && denseRank <= 8 {
						count.DenseTop8++
					}
					if hybridRank == 1 {
						count.HybridTop1++
					}
					if hybridRank > 0 && hybridRank <= 8 {
						count.HybridTop8++
					}
				} else {
					count.Negative++
					if reason == "accepted" {
						count.FalseReuse++
					}
				}
			}
			stats.Rows[arm.name] = append(stats.Rows[arm.name], perRow{row.ID, direction, reason, row.Positive, denseScore, row.Score, denseRank, hybridRank})
		}
	}
	data, err := json.Marshal(stats)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("frozen L2 diagnostic: %d positive, %d hard negatives, %d judge scores", positives, len(rows)-positives, scored)
}

func routeBRanks(query semanticEntry, vector []float64, anchors []semanticEntry, anchorID string, retrieval SemanticRetrievalOptions) (int, int) {
	type rank struct {
		entry         semanticEntry
		dense, sparse float64
	}
	queryTerms := map[string]struct{}{}
	for _, term := range semanticSparseTerms(query, retrieval.Lexicon) {
		queryTerms[term] = struct{}{}
	}
	ranked := make([]rank, 0, len(anchors))
	for _, anchor := range anchors {
		terms := semanticSparseTerms(anchor, retrieval.Lexicon)
		var n int
		for _, term := range terms {
			if _, ok := queryTerms[term]; ok {
				n++
			}
		}
		ranked = append(ranked, rank{anchor, cosine(vector, anchor.Vector), float64(n) / math.Sqrt(float64(max(1, len(terms))))})
	}
	slices.SortStableFunc(ranked, func(a, b rank) int { return cmp.Compare(b.dense, a.dense) })
	var denseRank int
	for i, r := range ranked {
		if r.entry.ID == anchorID {
			denseRank = i + 1
			break
		}
	}
	var dense, sparse []semanticEntry
	for _, r := range ranked[:min(len(ranked), 8)] {
		dense = append(dense, r.entry)
	}
	slices.SortStableFunc(ranked, func(a, b rank) int {
		if a.sparse == b.sparse {
			return cmp.Compare(a.entry.ID, b.entry.ID)
		}
		return cmp.Compare(b.sparse, a.sparse)
	})
	for _, r := range ranked[:min(len(ranked), 8)] {
		if r.sparse > 0 {
			sparse = append(sparse, r.entry)
		}
	}
	fused := semanticIndependentRRF(dense, sparse, query.Question, retrieval)
	for i, e := range fused {
		if e.ID == anchorID {
			return denseRank, i + 1
		}
	}
	return denseRank, 0
}
