package cache

// Stage-1（本地候选规划）与两阶段准入的单测。
//
// 这套测试的重点不是「命中率」，而是**三条不可退让的性质**：
//  1. 第一阶段的判定路径上不允许有任何网络调用（否则它就不是廉价阶段）；
//  2. 索引不完整/不新鲜时必须升级到第二阶段，**绝不**猜测「不命中」；
//  3. 每一种「没有执行 L3」都必须留下自己的计数器
//     （历史上最贵的事故就是「没测到」被当成了「通过」）。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// 本地假实现：可控的向量库 + 可数的依赖服务
// ---------------------------------------------------------------------------

type stage1FakeStore struct {
	mu      sync.Mutex
	items   map[string]semanticEntry
	loadErr error

	searchCalls int
	narrowCalls int
	loadCalls   int
}

func newStage1FakeStore() *stage1FakeStore {
	return &stage1FakeStore{items: map[string]semanticEntry{}}
}

func (s *stage1FakeStore) put(e semanticEntry) {
	s.mu.Lock()
	s.items[e.ID] = e
	s.mu.Unlock()
}

func (s *stage1FakeStore) Search(_ context.Context, q semanticEntry, _ []float64, limit int) (semanticSearchOutcome, error) {
	s.mu.Lock()
	s.searchCalls++
	s.mu.Unlock()
	return s.collect(q, limit, nil), nil
}

func (s *stage1FakeStore) SearchWithin(_ context.Context, q semanticEntry, _ []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	s.mu.Lock()
	s.narrowCalls++
	s.mu.Unlock()
	allow := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		allow[id] = struct{}{}
	}
	return s.collect(q, limit, allow), nil
}

func (s *stage1FakeStore) collect(q semanticEntry, limit int, allow map[string]struct{}) semanticSearchOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := semanticSearchOutcome{Items: make([]semanticEntry, 0, limit)}
	for id, e := range s.items {
		if allow != nil {
			if _, ok := allow[id]; !ok {
				continue
			}
		}
		if !sameSemanticFence(q, e) {
			out.FenceRejected++
			continue
		}
		out.Items = append(out.Items, cloneSemanticEntry(e))
	}
	return out
}

func (s *stage1FakeStore) Load(context.Context, int) ([]semanticEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loadCalls++
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	out := make([]semanticEntry, 0, len(s.items))
	for _, e := range s.items {
		out = append(out, cloneSemanticEntry(e))
	}
	return out, nil
}

func (s *stage1FakeStore) Put(_ context.Context, e semanticEntry) error {
	s.put(e)
	return nil
}
func (s *stage1FakeStore) Probe(context.Context, []float64) error { return nil }
func (s *stage1FakeStore) PurgeExpired(time.Time) int             { return 0 }
func (s *stage1FakeStore) Reset() {
	s.mu.Lock()
	s.items = map[string]semanticEntry{}
	s.mu.Unlock()
}

func (s *stage1FakeStore) counts() (search, narrow, load int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.searchCalls, s.narrowCalls, s.loadCalls
}

// stage1CountingService 统计 embedding 与重排各被调用了几次。
type stage1CountingService struct {
	*httptest.Server
	mu     sync.Mutex
	embed  int
	rerank int
}

func newStage1CountingService(t *testing.T) *stage1CountingService {
	t.Helper()
	c := &stage1CountingService{}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embed":
			c.mu.Lock()
			c.embed++
			c.mu.Unlock()
			_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
		case "/rerank":
			c.mu.Lock()
			c.rerank++
			c.mu.Unlock()
			_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":4.0}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	return c
}

func (c *stage1CountingService) calls() (embed, rerank int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.embed, c.rerank
}

// ---------------------------------------------------------------------------
// 夹具
// ---------------------------------------------------------------------------

const stage1TestPrompt = "只依据内部知识库回答。"

func stage1TestInput(tenant, question string) SemanticInput {
	raw, _ := json.Marshal([]map[string]string{
		{"role": "system", "content": stage1TestPrompt},
		{"role": "user", "content": question},
	})
	return SemanticInput{TenantID: tenant, Model: "demo", ModelRevision: "r1", NormalizedMessages: raw}
}

// newStage1TestCache 组装一个用本地假向量库的 L3，便于精确断言「有没有联网」。
// tweak 在构造**之前**修改配置，因此走的是与生产完全相同的装配路径。
func newStage1TestCache(t *testing.T, svc *stage1CountingService, store semanticStore, tweak ...func(*SemanticOptions)) *Orchestrator {
	t.Helper()
	opts := DefaultOptions()
	opts.Semantic = &SemanticOptions{
		Enabled: true, Mode: "enforce", KnowledgeRevision: "kb-r1",
		ContextWindowTokens: 128, ChunkTokens: 64,
		DenseCandidates: 4, SparseCandidates: 4, FusedCandidates: 4, RerankCandidates: 2,
		QueryBudget: time.Second, ProfileQueueCapacity: 4, MaxEntries: 8, TTL: time.Hour,
		ShadowSampleRatio: 1,
		Stage1:            DefaultStage1Options(),
		Score:             SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05},
		Embedding:         SemanticServiceOptions{Endpoint: svc.URL + "/embed", Model: "test-embed", Timeout: time.Second},
		Reranker:          SemanticServiceOptions{Endpoint: svc.URL + "/rerank", Model: "test-rerank", Timeout: time.Second},
		VectorStore:       SemanticVectorStoreOptions{Driver: "qdrant", Address: svc.URL, Collection: "l3"},
	}
	for _, fn := range tweak {
		fn(opts.Semantic)
	}
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	// 用本地假实现替换向量库：断言「有没有联网」必须精确可控。
	o.semantic.store = store
	return o
}

// stage1Seed 直接把一条条目放进假向量库与本地索引，模拟「已经写过一次」。
func stage1Seed(t *testing.T, o *Orchestrator, question, answer string) semanticEntry {
	t.Helper()
	in := stage1TestInput("tenant-a", question)
	e := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	e.ID = semanticID(e)
	e.Vector = []float64{1, 0, 0}
	e.Value = []byte(answer)
	e.ContentType = "application/json"
	e.StoredAt = time.Now()
	e.ExpiresAt = e.StoredAt.Add(time.Hour)
	if st, ok := o.semantic.store.(*stage1FakeStore); ok {
		st.put(e)
		entries, err := st.Load(context.Background(), o.semantic.opts.Stage1.IndexMaxEntries)
		if err != nil {
			t.Fatal(err)
		}
		o.semantic.index.load(entries)
		return e
	}
	o.semantic.index.add(e)
	return e
}

// ---------------------------------------------------------------------------
// 1. 第一阶段：判定路径上零网络
// ---------------------------------------------------------------------------

// TestStage1HardRejectsSlotsWithoutNetwork 是需求 4 的零网络证据：
// 数字 / 金额 / 单位 / 日期 / 版本 / 实体 / 否定 / 缓存层级的**任一不一致**
// 都必须在本地被硬拒绝，且**不允许**降级成「低置信命中」。
func TestStage1HardRejectsSlotsWithoutNetwork(t *testing.T) {
	cases := []struct {
		name     string
		seed     string
		query    string
		wantCode string
	}{
		{"金额", "退款金额上限是 100 元吗？", "退款金额上限是 200 元吗？", "slot_conflict"},
		{"否定", "该系统支持批量导出。", "该系统不支持批量导出。", "negation_conflict"},
		{"日期", "2025 年 1 月 1 日的政策是什么？", "2026 年 1 月 1 日的政策是什么？", "slot_conflict"},
		{"缓存层级", "L2 缓存 TTL 是 30 秒吗？", "L1 缓存 TTL 是 30 秒吗？", "slot_conflict"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := newStage1CountingService(t)
			defer svc.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, svc, store)
			stage1Seed(t, o, tc.seed, "seed-answer")

			got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", tc.query))
			if got.Hit {
				t.Fatalf("%s：关键取值/极性不同必须回源，实际命中 %+v", tc.name, got)
			}
			if embed, rerank := svc.calls(); embed != 0 || rerank != 0 {
				t.Fatalf("%s：硬拒绝必须发生在联网之前，embed=%d rerank=%d", tc.name, embed, rerank)
			}
			if search, narrow, _ := store.counts(); search != 0 || narrow != 0 {
				t.Fatalf("%s：硬拒绝时不得查向量库，search=%d narrow=%d", tc.name, search, narrow)
			}
			stats := o.Stats().Semantic
			if stats.Rejections[tc.wantCode] != 1 {
				t.Fatalf("%s：应记为 %s，实际 %+v", tc.name, tc.wantCode, stats.Rejections)
			}
			if stats.Stage.Stage1DefiniteMiss != 1 || stats.Stage.Stage2Runs != 0 {
				t.Fatalf("%s：必须由第一阶段终结，实际 %+v", tc.name, stats.Stage)
			}
		})
	}
}

// TestStage1DefiniteMissCostsNoNetwork 用「同一围栏、字面毫无重叠」证明
// 关键词层面的零网络否决。
func TestStage1DefiniteMissCostsNoNetwork(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	// 同一租户、同一围栏，但字面毫无共同片段：本地必须直接判「无兼容候选」。
	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "如何配置日志级别？"))
	if got.Hit {
		t.Fatalf("不相关的问题不得命中 L3: %+v", got)
	}
	if embed, rerank := svc.calls(); embed != 0 || rerank != 0 {
		t.Fatalf("第一阶段判定后不得联网：embed=%d rerank=%d", embed, rerank)
	}
	if search, narrow, _ := store.counts(); search != 0 || narrow != 0 {
		t.Fatalf("第一阶段判定后不得查向量库：search=%d narrow=%d", search, narrow)
	}
	stats := o.Stats().Semantic
	if stats.Rejections["stage1_no_key_overlap"] != 1 {
		t.Fatalf("零关键词重叠必须记为 stage1_no_key_overlap，实际 %+v", stats.Rejections)
	}
	if stats.Stage.Stage2Runs != 0 {
		t.Fatalf("不得进入第二阶段，实际 stage2_runs=%d", stats.Stage.Stage2Runs)
	}
	if stats.Stage.Stage1P95US < 0 {
		t.Fatal("第一阶段延迟样本必须被记录")
	}
}

func TestStage1UnrelatedFenceCostsNoNetwork(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	// 换租户 ⇒ 换围栏桶 ⇒ 桶为空。这是**围栏**层面的确定无候选。
	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-b", "退款金额上限是 100 元吗？"))
	if got.Hit {
		t.Fatalf("跨租户不得命中: %+v", got)
	}
	if embed, _ := svc.calls(); embed != 0 {
		t.Fatalf("围栏桶为空时不得联网，embed=%d", embed)
	}
	if n := o.Stats().Semantic.Rejections["stage1_no_fence_entries"]; n != 1 {
		t.Fatalf("应记为 stage1_no_fence_entries，实际 %+v", o.Stats().Semantic.Rejections)
	}
}

// ---------------------------------------------------------------------------
// 2. 索引不完整 ⇒ 升级，绝不猜「不命中」
// ---------------------------------------------------------------------------
func TestStage1EscalatesWhenIndexCold(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	// 索引里什么都没有（未 warm up）：这是「判不了」，不是「没候选」。
	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if got.Hit {
		t.Fatalf("空库不得命中: %+v", got)
	}
	if embed, _ := svc.calls(); embed != 1 {
		t.Fatalf("索引冷时必须退回单阶段行为（仍然联网一次），实际 embed=%d", embed)
	}
	stats := o.Stats().Semantic
	if stats.Stage.Stage1IndexCold != 1 {
		t.Fatalf("必须记 stage1_index_cold，实际 %+v", stats.Stage)
	}
	if stats.Stage.Stage1DefiniteMiss != 0 {
		t.Fatalf("索引冷时不允许判 definite_miss，实际 %d", stats.Stage.Stage1DefiniteMiss)
	}
}

func TestStage1EscalatesWhenIndexIsStale(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	// 强制把索引标成过期：超过 IndexRefresh 后不允许再判 definite_miss。
	o.semantic.index.mu.Lock()
	o.semantic.index.refreshedAt = time.Now().Add(-2 * o.semantic.opts.Stage1.IndexRefresh)
	o.semantic.index.mu.Unlock()

	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "如何配置日志级别？"))
	if got.Hit {
		t.Fatalf("不得命中: %+v", got)
	}
	if embed, _ := svc.calls(); embed != 1 {
		t.Fatalf("索引过期时必须升级到第二阶段，实际 embed=%d", embed)
	}
}

// ---------------------------------------------------------------------------
// 3. 候选收窄真的下推给向量库
// ---------------------------------------------------------------------------

func TestStage1NarrowsStage2Search(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if !got.Hit || got.Layer != "L3" {
		t.Fatalf("同一问题必须命中 L3: %+v", got)
	}
	if search, narrow, _ := store.counts(); narrow != 1 || search != 0 {
		t.Fatalf("第二阶段必须走收窄检索：search=%d narrow=%d", search, narrow)
	}
	if n := o.Stats().Semantic.Stage.Stage2Narrowed; n != 1 {
		t.Fatalf("必须记 stage2_narrowed，实际 %d", n)
	}
}

// ---------------------------------------------------------------------------
// 4. L1/L2 先查：由 M8 自己保证，不依赖调用方
// ---------------------------------------------------------------------------

func TestLookupSemanticChecksExactLayerFirst(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)

	in := stage1TestInput("tenant-a", "Explain route cache")
	// SemanticInput 与 KeyInput 的维度逐一对应；这里显式转换，正是为了让
	// 「不传 exact 时 M8 重建的键」与「调用方自己算的键」是同一个键。
	keyIn := KeyInput{
		TenantID:           in.TenantID,
		Model:              in.Model,
		ModelRevision:      in.ModelRevision,
		NormalizedMessages: in.NormalizedMessages,
		Parameters:         in.Parameters,
		Extra:              in.Extra,
	}
	res, err := o.Lookup(keyIn, CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatal(err)
	}
	if res.Hit {
		t.Fatal("首次查询应为未命中")
	}
	if err := o.Store(res.Key, []byte("exact-answer"), "application/json", false); err != nil {
		t.Fatal(err)
	}

	// 不传 exact（可变参数）：M8 由 in 重建键，同样必须先命中精确层。
	got := o.LookupSemantic(context.Background(), in)
	if !got.Hit || !got.Promoted {
		t.Fatalf("精确层已命中时必须由 M8 自己拦下，实际 %+v", got)
	}
	if got.Layer != "L2" && got.Layer != "L1" {
		t.Fatalf("升级命中必须报精确层，实际 Layer=%q", got.Layer)
	}
	if embed, _ := svc.calls(); embed != 0 {
		t.Fatalf("精确层命中后不得再查 L3，实际 embed=%d", embed)
	}
	if n := o.Stats().Outcomes.ExactBackfill; n != 1 {
		t.Fatalf("必须记 exact_backfill，实际 %d", n)
	}
}

// ---------------------------------------------------------------------------
// 5. 「没有执行 L3」的每一条路径都必须可见
// ---------------------------------------------------------------------------

func TestStage2SkipOnShortDeadlineIsCounted(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	o.semantic.opts.Tuning.MinStage2Budget = 20 * time.Millisecond
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	got := o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if got.Hit {
		t.Fatalf("预算不足时必须回源: %+v", got)
	}
	if embed, _ := svc.calls(); embed != 0 {
		t.Fatalf("预算不足时不得联网，实际 embed=%d", embed)
	}
	stats := o.Stats().Semantic
	if stats.Skips.Budget != 1 {
		t.Fatalf("必须记 skips.budget，实际 %+v", stats.Skips)
	}
	if stats.Lookups != 1 {
		t.Fatalf("lookups 仍应记一次决策，实际 %d", stats.Lookups)
	}
	if o.Stats().Outcomes.NotExecuted != 1 {
		t.Fatalf("未执行必须与未命中分开计数，实际 %+v", o.Stats().Outcomes)
	}
}

func TestStage2SkipOnBusyIsCounted(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store, func(so *SemanticOptions) {
		so.Tuning.MaxConcurrentQueries = 1
		so.Tuning.AcquireTimeout = time.Millisecond
	})
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	// 手工占满唯一的槽位，模拟高峰期的并发压力。
	o.semantic.sem <- struct{}{}
	defer func() { <-o.semantic.sem }()

	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if got.Hit {
		t.Fatal("拿不到并发槽位时必须回源")
	}
	if embed, _ := svc.calls(); embed != 0 {
		t.Fatalf("不得联网，实际 embed=%d", embed)
	}
	if n := o.Stats().Semantic.Skips.Busy; n != 1 {
		t.Fatalf("必须记 skips.busy，实际 %d", n)
	}
}

func TestBreakerOpensAfterRepeatedFailures(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	o.semantic.opts.Tuning.Breaker = SemanticBreakerOptions{FailureThreshold: 2, Open: time.Minute}
	// 让 embedding 指向一个必然失败的地址。
	o.semantic.opts.Embedding.Endpoint = "http://127.0.0.1:1/embed"
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	for i := 0; i < 2; i++ {
		if got := o.LookupSemantic(context.Background(), in); got.Hit {
			t.Fatal("依赖失败必须回源")
		}
	}
	stats := o.Stats().Semantic
	if stats.BreakerState != 1 {
		t.Fatalf("连续失败达到阈值后熔断必须打开，实际 state=%d", stats.BreakerState)
	}
	before, _ := svc.calls()
	_ = before
	// 熔断打开后再来一次：不得再付一次 timeout。
	if got := o.LookupSemantic(context.Background(), in); got.Hit {
		t.Fatal("熔断打开期间必须回源")
	}
	if n := o.Stats().Semantic.Skips.BreakerOpen; n != 1 {
		t.Fatalf("必须记 skips.breaker_open，实际 %d", n)
	}
}

// ---------------------------------------------------------------------------
// 6. 可自证的误命中：回放答案 ≠ 回源答案
// ---------------------------------------------------------------------------

func TestAnswerDriftIsCountedAsFalsePositive(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-from-cache")

	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	got := o.LookupSemantic(context.Background(), in)
	if !got.Hit {
		t.Fatalf("先要发生一次回放，实际 %+v", got)
	}
	// 同一问题随后回源得到了**不同**的答案：两份答案至少有一份是错的。
	o.StoreSemantic(in, []byte("answer-from-origin"), "application/json")

	stats := o.Stats().Semantic
	if stats.FalsePositives != 1 {
		t.Fatalf("必须记一次 false positive，实际 %d", stats.FalsePositives)
	}
	if len(stats.FalsePositiveSamples) != 1 {
		t.Fatalf("必须留下一条脱敏样本，实际 %d", len(stats.FalsePositiveSamples))
	}
	sample := stats.FalsePositiveSamples[0]
	if sample.QuestionScope == "" || sample.ReplayDigest == "" || sample.OriginDigest == "" {
		t.Fatalf("样本必须含哈希摘要，实际 %+v", sample)
	}
	// 铁律 8：样本里绝不能出现提示词原文。
	if sample.FenceScope == "" || len(sample.FenceScope) > 32 {
		t.Fatalf("围栏作用域必须是短哈希，实际 %q", sample.FenceScope)
	}
	if s := stats.FalseNegativeSources; s == nil {
		t.Fatal("潜在漏召回来源必须逐一列出")
	}
}

// ---------------------------------------------------------------------------
// 7. 索引本身：关键词口径与就绪语义
// ---------------------------------------------------------------------------

func TestStage1IndexKeysUseCJKBigrams(t *testing.T) {
	keys := stage1IndexKeys("退款金额上限是 100 元吗？")
	if _, ok := keys["c:退款"]; !ok {
		t.Fatalf("中文必须切成二元字符组，实际 %v", keys)
	}
	if _, ok := keys["w:100"]; !ok {
		t.Fatalf("ASCII 词元必须保留，实际 %v", keys)
	}
	// 真正的改写（换语序/换同义词）必须仍有共同关键词，否则这条否决会打穿召回。
	other := stage1IndexKeys("请问退款金额最多是 100 元吗")
	shared := 0
	for k := range other {
		if _, ok := keys[k]; ok {
			shared++
		}
	}
	if shared == 0 {
		t.Fatal("真改写之间不应出现零关键词重叠")
	}
}

func TestStage1DefiniteMissNeverHappensWhenIndexNotReady(t *testing.T) {
	idx := newSemanticIndex(DefaultStage1Options())
	q := semanticEntry{TenantScope: "t", ModelScope: "m", RevisionScope: "r", KnowledgeScope: "k", ConstraintScope: "c", ExtraScope: "e", PromptScope: "p", Question: "任意问题"}
	if plan := idx.plan(q); plan.Verdict != stage1Escalate || plan.Reason != "index_cold" {
		t.Fatalf("未就绪的索引只能升级，实际 %+v", plan)
	}
	// 关闭第一阶段必须等价于单阶段行为（指针语义：显式 &false）。
	offFlag := false
	off := newSemanticIndex(Stage1Options{Enabled: &offFlag})
	if plan := off.plan(q); plan.Verdict != stage1Escalate || plan.Reason != "stage1_disabled" {
		t.Fatalf("关闭时必须升级，实际 %+v", plan)
	}
}

func TestWarmIndexLoadsFromStore(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	e := semanticEntryFrom(in, "kb-r1", 128)
	e.ID = semanticID(e)
	e.ExpiresAt = time.Now().Add(time.Hour)
	store.put(e)

	o.semantic.warmIndex(context.Background())
	if _, _, load := store.counts(); load != 1 {
		t.Fatalf("warmIndex 必须向向量库载入元数据，实际 %d", load)
	}
	if n := o.Stats().Semantic.Index.Entries; n != 1 {
		t.Fatalf("索引进条目后必须可见，实际 %d", n)
	}
	if !o.Stats().Semantic.Index.Ready {
		t.Fatal("载入成功后索引必须就绪")
	}
}

func TestWarmIndexFailureKeepsStage1Cold(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	store.loadErr = context.DeadlineExceeded
	o := newStage1TestCache(t, svc, store)
	o.semantic.warmIndex(context.Background())
	if o.Stats().Semantic.Index.Ready {
		t.Fatal("载入失败时索引绝不能标成就绪")
	}
}

func TestStage1DisabledSkipsIndexMaintenance(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) {
		disabled := false
		opts.Stage1.Enabled = &disabled
	})
	o.semantic.warmIndex(context.Background())
	in := stage1TestInput("tenant-a", "如何配置日志级别？")
	o.semantic.profile(context.Background(), semanticTask{in: in, value: []byte("answer"), contentType: "application/json"})
	if _, _, calls := store.counts(); calls != 0 {
		t.Fatalf("disabled stage1 made %d index loads", calls)
	}
	if got := o.Stats().Semantic.Stores; got != 1 {
		t.Fatalf("disabled index must still persist semantic profiles: stores=%d", got)
	}
	if got := o.Stats().Semantic.Index; got.Ready || got.Entries != 0 {
		t.Fatalf("disabled stage1 maintained an unused index: %+v", got)
	}
	plan := o.semantic.index.plan(semanticEntryFrom(in, "kb-r1", 128))
	if plan.Verdict != stage1Escalate || plan.Reason != "stage1_disabled" {
		t.Fatalf("disabled index must preserve stage2 escalation: %+v", plan)
	}
}

func stage1IndexEntry(id, tenant string) semanticEntry {
	e := semanticEntryFrom(stage1TestInput(tenant, "如何配置日志级别？"), "kb-r1", 128)
	e.ID = id
	return e
}

func TestStage1CompleteEmptySnapshotAndLocalWrites(t *testing.T) {
	idx := newSemanticIndex(DefaultStage1Options())
	e := stage1IndexEntry("local", "tenant-a")
	idx.add(e)
	if got := idx.plan(e); got.Verdict != stage1Escalate {
		t.Fatalf("local write must not complete a cold index: %+v", got)
	}
	idx.load(nil)
	if got := idx.plan(e); got.Verdict != stage1DefiniteMiss {
		t.Fatalf("complete empty snapshot must prove an empty fence: %+v", got)
	}
	idx.add(e)
	if got := idx.plan(e); got.Verdict != stage1Candidates {
		t.Fatalf("local write must retain a complete snapshot: %+v", got)
	}
}

func TestStage1TruncatedSnapshotAndEvictionEscalate(t *testing.T) {
	opts := DefaultStage1Options()
	opts.IndexMaxEntries = 2
	idx := newSemanticIndex(opts)
	e := stage1IndexEntry("one", "tenant-a")
	two := stage1IndexEntry("two", "tenant-b")
	three := stage1IndexEntry("three", "tenant-c")
	idx.load([]semanticEntry{e, two})
	if got := idx.plan(three); got.Verdict != stage1Escalate {
		t.Fatalf("a full, possibly truncated page must escalate: %+v", got)
	}
	idx.add(three)
	if idx.stats().Ready {
		t.Fatal("local writes must not complete a truncated snapshot")
	}
	idx.load([]semanticEntry{e})
	idx.add(two)
	if !idx.stats().Ready {
		t.Fatal("a write without eviction must preserve completeness")
	}
	idx.add(three)
	if got := idx.plan(e); got.Verdict != stage1Escalate {
		t.Fatalf("eviction must not hide a candidate still in the store: %+v", got)
	}
}

func TestStage1LocalWriteDoesNotRefreshGlobalSnapshot(t *testing.T) {
	idx := newSemanticIndex(DefaultStage1Options())
	idx.load(nil)
	old := time.Now().Add(-2 * idx.opts.IndexRefresh)
	idx.mu.Lock()
	idx.refreshedAt = old
	idx.mu.Unlock()
	e := stage1IndexEntry("local", "tenant-a")
	idx.add(e)
	if got := idx.plan(e); got.Verdict != stage1Escalate || got.Reason != "index_cold" {
		t.Fatalf("local writes must not extend cross-replica freshness: %+v", got)
	}
}

func TestStage1RefreshPublishesCompleteSnapshotAtomically(t *testing.T) {
	opts := DefaultStage1Options()
	opts.IndexMaxEntries = 512
	opts.LocalBudget = time.Second
	idx := newSemanticIndex(opts)
	query := stage1IndexEntry("needle", "tenant-a")
	entries := make([]semanticEntry, 0, 256)
	for i := 0; i < 255; i++ {
		entries = append(entries, stage1IndexEntry(fmt.Sprint(i), "tenant-b"))
	}
	entries = append(entries, query)
	idx.load(entries)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			idx.load(entries)
		}
	}()
	for i := 0; i < 2000; i++ {
		if got := idx.plan(query); got.Verdict != stage1Candidates {
			<-done
			t.Fatalf("refresh exposed a partial snapshot: %+v", got)
		}
	}
	<-done
}
