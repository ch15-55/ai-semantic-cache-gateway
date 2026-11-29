// 模块边界声明
// 职责 验证 Redis Stack 词法召回、融合和 L3 授权边界。

package cache

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSemanticSparseTermsCoverMixedIdentifiers(t *testing.T) {
	e := semanticEntry{Question: "验正Ａ-107 的 iOS 4.2 EU 扩展版（@tag:{a}|b*）", Slots: map[string]string{"entity": "EU"}}
	terms := semanticSparseTerms(e, SemanticOptions{}.retrieval().Lexicon)
	for _, key := range []string{"eentity=eu", "ia-107", "w107", "wios", "i4.2", "weu", "g验正", "g扩展"} {
		if !slices.Contains(terms, key[:1]+hex.EncodeToString([]byte(key[1:]))) {
			t.Errorf("missing feature %q", key)
		}
	}
	for _, term := range terms {
		if _, err := hex.DecodeString(term[1:]); err != nil {
			t.Fatalf("unescaped query term %q", term)
		}
	}
	e.Question = strings.Repeat("abc甲乙 三四 ", 512)
	if got := semanticSparseTerms(e, SemanticOptions{}.retrieval().Lexicon); len(got) > semanticSparseTermLimit || len(got) != len(semanticSparseTerms(e, SemanticOptions{}.retrieval().Lexicon)) {
		t.Fatalf("unexpected feature cap or nondeterminism: %d", len(got))
	}
}

func TestSemanticIndependentRRFUsesBothRanks(t *testing.T) {
	a := semanticEntry{ID: "a", DenseScore: .89}
	b := semanticEntry{ID: "b", DenseScore: .83}
	c := semanticEntry{ID: "c", DenseScore: .70}
	overlap := b
	overlap.DenseScore = .60
	got := semanticIndependentRRF([]semanticEntry{a, b}, []semanticEntry{c, overlap, overlap}, "", SemanticRetrievalOptions{})
	if len(got) != 3 || got[0].ID != "b" || got[0].DenseScore != b.DenseScore || got[1].ID != "a" || got[2].ID != "c" {
		t.Fatalf("RRF rank or source score lost: %+v", got)
	}
}

func TestRedisHybridSearchIsIndependentAndFenced(t *testing.T) {
	addr := os.Getenv("ROUTECACHE_TEST_REDIS_STACK")
	if addr == "" {
		t.Skip("set ROUTECACHE_TEST_REDIS_STACK to isolated Redis Stack with ON_TIMEOUT FAIL")
	}
	opts := SemanticOptions{vectorEpoch: uint64(time.Now().UnixNano()), MaxEntries: 32, QueryBudget: time.Second,
		MinLengthRatio: .5, MaxLengthRatio: 2, SparseCandidates: 8,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack", Address: addr, Collection: "hybrid-search-test"},
		Reranker:    SemanticServiceOptions{Equivalence: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	open := func(opts SemanticOptions) *redisSemanticStore {
		t.Helper()
		s, err := newRedisSemanticStore(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			s.Reset()
			_ = s.client.Do(context.Background(), "FT.DROPINDEX", s.index).Err()
			_ = s.client.Close()
		})
		if err := s.Probe(ctx, []float64{1, 0, 0}); err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open(opts)
	opts.SparseCandidates = 0
	dense := open(opts)
	if dense.index == s.index || dense.prefix == s.prefix || dense.quota == s.quota {
		t.Fatal("dense and hybrid profiles share a namespace")
	}
	if err := s.Probe(ctx, []float64{1, 0, 0}); err != nil {
		t.Fatalf("hybrid index must be reusable: %v", err)
	}

	query := semanticEntryFrom(SemanticInput{TenantID: "hybrid-t", Model: "m", ModelRevision: "m1",
		NormalizedMessages: json.RawMessage("[{\"role\":\"user\",\"content\":\"A-107 的 iOS 4.2 EU 校验真伪？\"}]")}, "kb1", 1024)
	now := time.Now()
	entry := func(id int, text string, vector []float64) semanticEntry {
		e := query
		e.ID = fmt.Sprintf("00000000-0000-0000-0000-%012d", id)
		e.Question, e.Vector, e.Slots = text, vector, nil
		e.Value, e.ContentType = []byte(engineeringAnswer), "application/json"
		e.StoredAt, e.ExpiresAt = now, now.Add(time.Minute)
		return e
	}
	decoy := entry(1, "检查后端健康状态以及系统内部告警的处置方案", []float64{1, 0, 0})
	target := entry(2, "EU 校验 A-107 能否运行 iOS 4.2？", []float64{.60, .80, 0})
	long := entry(3, strings.Repeat(target.Question, 10), decoy.Vector)
	foreignScopes := []func(*semanticEntry){
		func(e *semanticEntry) { e.TenantScope = semanticScope("other") },
		func(e *semanticEntry) { e.ModelScope = semanticScope("other") },
		func(e *semanticEntry) { e.RevisionScope = semanticScope("other") },
		func(e *semanticEntry) { e.KnowledgeScope = semanticScope("other") },
		func(e *semanticEntry) { e.ConstraintScope = semanticScope("other") },
		func(e *semanticEntry) { e.ExtraScope = semanticScope("other") },
		func(e *semanticEntry) { e.PromptScope = semanticScope("other") },
	}
	all := []semanticEntry{decoy, target, long}
	for i, mutate := range foreignScopes {
		foreign := entry(i+4, target.Question, decoy.Vector)
		mutate(&foreign)
		all = append(all, foreign)
	}
	for _, e := range all {
		if err := s.Put(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	out, err := s.Search(ctx, query, decoy.Vector, 1)
	if err != nil || !out.IndependentSparse || len(out.Items) != 1 || out.Items[0].ID != decoy.ID ||
		len(out.SparseItems) != 1 || out.SparseItems[0].ID != target.ID ||
		math.Abs(out.SparseItems[0].DenseScore-.60) > .0001 {
		t.Fatalf("unexpected fenced retrieval: %+v, %v", out, err)
	}
	out, err = s.SearchWithin(ctx, query, decoy.Vector, 1, []string{decoy.ID})
	if err != nil || len(out.Items) != 1 || len(out.SparseItems) != 0 {
		t.Fatalf("lexical search escaped Stage-1 IDs: %+v, %v", out, err)
	}
	out, err = dense.Search(ctx, query, decoy.Vector, 1)
	if err != nil || out.IndependentSparse || len(out.Items) != 0 || len(out.SparseItems) != 0 {
		t.Fatalf("dense mode read hybrid profiles: %+v, %v", out, err)
	}
}

func TestSemanticEquivalenceRejectsChangedDurationAndHTTPHeader(t *testing.T) {
	settings := SemanticOptions{Reranker: SemanticServiceOptions{Equivalence: true}}
	for _, tc := range []struct {
		name, left, right string
		want              int
	}{
		{"different duration", "L1 的 TTL 是 30 毫秒吗？", "L1 的 TTL 是 30 秒吗？", semanticReasonSlotConflict},
		{"same duration", "L1 的 TTL 是 30 秒吗？", "L1 的 TTL 是 30000 毫秒吗？", 0},
		{"different header", "命中层级由 X-Cache-Status 响应头标识吗？", "命中层级由 X-Cache-Layer 响应头标识吗？", semanticReasonSlotConflict},
		{"same header", "命中层级由 X-Cache-Layer 响应头标识吗？", "Does the x-cache-layer HTTP header identify layer?", 0},
		{"unrelated identifier", "读取 x-stream-fast 设备配置", "读取 x-stream-slow 设备配置", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := semanticEntry{Question: tc.left, Slots: extractSlots(tc.left)}
			b := semanticEntry{Question: tc.right, Slots: extractSlots(tc.right)}
			if got := semanticCandidateSlotRejection(a, b, settings); got != tc.want {
				t.Fatalf("slot decision: got %d want %d (%v vs %v)", got, tc.want, a.Slots, b.Slots)
			}
		})
	}
}

func TestSemanticSparseRescueRequiresExplicitAnchorAndChecksMargin(t *testing.T) {
	q := semanticEntry{Question: "存活探针是否使用 /healthz？"}
	q.Slots = extractSlots(q.Question)
	e := semanticEntry{ID: "a", Question: "健康检查走 /healthz 吗？", DenseScore: .62, Value: reuseShadowAnswer("A")}
	e.Slots = extractSlots(e.Question)
	opts := SemanticOptions{MinCosine: .66, FusedCandidates: 8,
		Reranker: SemanticServiceOptions{Equivalence: true},
		Score:    SemanticScoreOptions{Question: 1, minDense: .66, Threshold: .657, Margin: .30}}
	if c, _ := redisHybridCandidates(q, nil, []semanticEntry{e}, nil, opts); len(c) != 0 {
		t.Fatal("dense-only low cosine bypassed the floor")
	}
	c, _ := redisHybridCandidates(q, nil, []semanticEntry{e}, []semanticEntry{e}, opts)
	if len(c) != 1 || !c[0].sparseAnchor {
		t.Fatalf("lexical candidate with matching endpoint must reach rerank: %+v", c)
	}
	c[0].logit, c[0].rerank = 2, rerankProbability(2)
	if semanticAbsoluteScoreAccepted(c[0], opts.Score) {
		t.Fatal("low cosine bypassed the stronger model gate")
	}
	c[0].logit, c[0].rerank = 3, rerankProbability(3)
	if !semanticAbsoluteScoreAccepted(c[0], opts.Score) {
		t.Fatal("strongly equivalent anchored candidate did not pass the absolute gate")
	}
	other := c[0]
	other.entry.ID, other.entry.Value = "b", reuseShadowAnswer("B")
	other.logit, other.rerank = 2.9, rerankProbability(2.9)
	margin := semanticEquivalenceMargin([]semanticCandidate{c[0], other}, q, opts.Score, func(semanticEntry) bool { return false })
	if got := semanticDecisionReason(c[0], margin, opts.Score, false); got != "low_margin" {
		t.Fatalf("a closely ranked different answer must block replay: %s", got)
	}
	e.Slots = extractSlots("/readyz")
	if c, _ := redisHybridCandidates(q, nil, []semanticEntry{e}, []semanticEntry{e}, opts); len(c) != 0 {
		t.Fatal("mismatched endpoint bypassed the floor")
	}
}
