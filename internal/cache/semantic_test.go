package cache

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestSemanticCacheEnforceHonorsFenceAndSlots(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)

	in := semanticTestInput("tenant-a", "How much is the 2025 plan?")
	o.StoreSemantic(in, []byte(`{"answer":"100"}`), "application/json")
	waitForSemanticStore(t, o)

	got := o.LookupSemantic(context.Background(), in)
	if !got.Hit || got.Entry == nil || string(got.Entry.Value) != `{"answer":"100"}` {
		t.Fatalf("相同语义与围栏应命中 L3: %+v", got)
	}
	if got.Layer != "L3" {
		t.Fatalf("L3 命中层应标为 L3，实际 %q", got.Layer)
	}
	if otherTenant := o.LookupSemantic(context.Background(), semanticTestInput("tenant-b", "How much is the 2025 plan?")); otherTenant.Hit {
		t.Fatal("不同租户绝不能命中 L3 条目")
	}
	if changedSlot := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "How much is the 2026 plan?")); changedSlot.Hit {
		t.Fatal("日期关键槽位不同必须回源，不能语义命中")
	}
	if missingSlot := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "How much is the plan?")); missingSlot.Hit {
		t.Fatal("缺失关键日期不能被视为与带日期请求兼容")
	}
	withDifferentExtra := semanticTestInput("tenant-a", "How much is the 2025 plan?")
	withDifferentExtra.Extra = map[string]string{"max_ctx": "4096"}
	if got := o.LookupSemantic(context.Background(), withDifferentExtra); got.Hit {
		t.Fatal("L3 必须继承 L1/L2 的额外命名空间围栏")
	}
}

func TestSemanticCacheShadowNeverReturnsEntry(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "shadow")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)
	in := semanticTestInput("tenant-a", "Explain route cache")
	o.StoreSemantic(in, []byte(`{"answer":"cached"}`), "application/json")
	waitForSemanticStore(t, o)
	got := o.LookupSemantic(context.Background(), in)
	if got.Hit || !got.Shadow {
		t.Fatalf("shadow 只可记录候选、不得回放答案: %+v", got)
	}
	if o.Stats().Semantic.ShadowCandidates != 1 {
		t.Fatalf("应记录一次 shadow 候选，实际 %+v", o.Stats().Semantic)
	}
}

func TestSemanticCacheFailureOpen(t *testing.T) {
	opts := DefaultOptions()
	opts.Semantic = &SemanticOptions{
		Enabled: true, Mode: "enforce", KnowledgeRevision: "kb-r1", ContextWindowTokens: 128, ChunkTokens: 64, DenseCandidates: 2, SparseCandidates: 2, FusedCandidates: 2, RerankCandidates: 1,
		QueryBudget: 20 * time.Millisecond, ProfileQueueCapacity: 2, MaxEntries: 2, TTL: time.Hour,
		Score:       SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05},
		Embedding:   SemanticServiceOptions{Endpoint: "http://127.0.0.1:1", Model: "test", Timeout: 10 * time.Millisecond},
		Reranker:    SemanticServiceOptions{Endpoint: "http://127.0.0.1:1", Model: "test", Timeout: 10 * time.Millisecond},
		VectorStore: SemanticVectorStoreOptions{Driver: "qdrant", Address: "http://127.0.0.1:1", Collection: "l3"},
	}
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	got := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "will fail open"))
	if got.Hit || !got.Failed {
		t.Fatalf("Embedding 依赖异常应 failure-open: %+v", got)
	}
}

func TestRerankSendsCohereAndTEICompatibleDocumentLists(t *testing.T) {
	var got struct {
		Documents []string `json:"documents"`
		Texts     []string `json:"texts"`
	}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":0.99}]}`))
	}))
	defer service.Close()

	candidates := []semanticCandidate{{entry: semanticEntry{Question: "What is semantic caching?", Evidence: "It reuses verified answers."}}}
	err := rerank(context.Background(), SemanticServiceOptions{Endpoint: service.URL, Model: "test-reranker", Timeout: time.Second}, "Explain semantic caching", candidates)
	if err != nil {
		t.Fatalf("rerank: %v", err)
	}
	if len(got.Documents) != 1 || len(got.Texts) != 1 || got.Documents[0] != got.Texts[0] {
		t.Fatalf("rerank request must carry equivalent documents and texts: %+v", got)
	}
}

func TestRerankAcceptsTEIBareArrayResponse(t *testing.T) {
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"index":0,"score":0.99}]`))
	}))
	defer service.Close()

	candidates := []semanticCandidate{{entry: semanticEntry{Question: "What is semantic caching?", Evidence: "It reuses verified answers."}}}
	if err := rerank(context.Background(), SemanticServiceOptions{Endpoint: service.URL, Model: "test-reranker", Timeout: time.Second}, "Explain semantic caching", candidates); err != nil {
		t.Fatalf("rerank must accept TEI response: %v", err)
	}
}

func TestSemanticCacheRejectsUnsafeDirectOptions(t *testing.T) {
	opts := DefaultOptions()
	opts.Semantic = &SemanticOptions{
		Enabled: true, Mode: "enforce", KnowledgeRevision: "kb-r1", ContextWindowTokens: 128, ChunkTokens: 64, DenseCandidates: 2, SparseCandidates: 2, FusedCandidates: 2, RerankCandidates: 1,
		QueryBudget: time.Second, ProfileQueueCapacity: 2, MaxEntries: 2, TTL: time.Hour,
		Score:       SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05},
		Embedding:   SemanticServiceOptions{Endpoint: "http://127.0.0.1:8100/embed", Model: "test", Timeout: time.Second},
		Reranker:    SemanticServiceOptions{Endpoint: "http://127.0.0.1:8101/rerank", Model: "test", Timeout: time.Second},
		VectorStore: SemanticVectorStoreOptions{Driver: "memory"},
	}
	if _, err := New(opts); err == nil {
		t.Fatal("M8 直接构造 enforce + memory 必须失败，不能只依赖 M0 校验")
	}
	opts.Semantic.Mode = "shadow"
	opts.Semantic.Score.Question = .5
	if _, err := New(opts); err == nil {
		t.Fatal("M8 直接构造时非法评分权重必须失败")
	}
}

func TestSemanticProfileEntriesUseConfiguredChunks(t *testing.T) {
	base := semanticEntry{Question: "question", Evidence: "abcdefghijklmnop"}
	entries := semanticProfileEntries(base, 2, 1) // 8 runes per chunk, 4 runes overlap.
	if len(entries) != 3 {
		t.Fatalf("分块数错误：want 3, got %d", len(entries))
	}
	if entries[0].Evidence != "abcdefgh" || entries[1].Evidence != "efghijkl" || entries[2].Evidence != "ijklmnop" {
		t.Fatalf("分块或重叠没有按配置生效: %#v", entries)
	}
}

// TestSemanticCacheABComparison is a deterministic small-scale A/B probe. It
// uses two byte-distinct paraphrases: L1/L2 must call origin twice, whereas an
// enabled enforce L3 may replay the first answer for the second request.
func TestSemanticCacheABComparison(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	first := semanticTestInput("tenant-a", "What is the route cache plan?")
	paraphrase := semanticTestInput("tenant-a", "Explain the plan for route cache.")

	baselineCalls, baselineElapsed := runSemanticABCase(t, nil, first, paraphrase)
	l3 := newSemanticTestOrchestrator(t, service.URL, "enforce")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go l3.RunSemantic(ctx)
	l3Calls, l3Elapsed := runSemanticABCase(t, l3, first, paraphrase)

	if baselineCalls != 2 {
		t.Fatalf("L1/L2 基线的不同字节请求应两次回源，实际 %d", baselineCalls)
	}
	if l3Calls != 1 {
		t.Fatalf("L3 enforce 应让语义复述少一次回源，实际 %d", l3Calls)
	}
	t.Logf("A/B（两条语义复述请求）：L1/L2 回源=%d，用时=%s；L3 enforce 回源=%d，用时=%s", baselineCalls, baselineElapsed.Round(time.Millisecond), l3Calls, l3Elapsed.Round(time.Millisecond))
}

func TestSemanticCacheRecordsActualLookupLatency(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "shadow")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)
	in := semanticTestInput("tenant-a", "Explain route cache latency")
	o.StoreSemantic(in, []byte(`{"answer":"cached"}`), "application/json")
	waitForSemanticStore(t, o)
	// Measure a cold model lookup; profile-time vector reuse can legitimately
	// remove the injected embedding delay from a warm lookup.
	o.semantic.embeddingFlights.clear()

	start := time.Now()
	_ = o.LookupSemantic(context.Background(), in)
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("测试服务应注入可观测延迟，实际 %s", elapsed)
	}
	if got := o.Stats().Semantic.QueryP95MS; got < 20 {
		t.Fatalf("L3 QueryP95MS 必须记录完整查询耗时，实际 %dms", got)
	}
}

func TestSemanticProbeVerifiesAllEnforceDependencies(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	if err := o.ProbeSemantic(context.Background()); err != nil {
		t.Fatalf("完整的 L3 测试依赖应通过就绪检查: %v", err)
	}
}

func TestSemanticProbeRejectsQdrantDimensionMismatch(t *testing.T) {
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/collections/l3" {
			_, _ = w.Write([]byte(`{"result":{"config":{"params":{"vectors":{"size":2}}}}}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer service.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: service.URL, Collection: "l3"}, time.Second)
	if err := store.Probe(context.Background(), []float64{1, 0, 0}); err == nil {
		t.Fatal("Qdrant 向量维度与 Embedding 不一致必须拒绝启动")
	}
}

func TestResetClearsSemanticProfilesAndStats(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)
	in := semanticTestInput("tenant-a", "Explain reset behavior")
	o.StoreSemantic(in, []byte(`{"answer":"cached"}`), "application/json")
	waitForSemanticStore(t, o)
	if got := o.LookupSemantic(context.Background(), in); !got.Hit {
		t.Fatalf("重置前应命中 L3: %+v", got)
	}
	o.Reset()
	if stats := o.Stats().Semantic; stats.Lookups != 0 || stats.Hits != 0 || stats.Stores != 0 || stats.QueryP95MS != 0 {
		t.Fatalf("重置必须清空 L3 统计: %+v", stats)
	}
	if got := o.LookupSemantic(context.Background(), in); got.Hit {
		t.Fatalf("重置后不得保留 L3 profile: %+v", got)
	}
}

func runSemanticABCase(t *testing.T, semantic *Orchestrator, first, paraphrase SemanticInput) (int, time.Duration) {
	t.Helper()
	start := time.Now()
	calls := 0
	answer := []byte(`{"answer":"RouteCache is a gateway cache."}`)
	for _, in := range []SemanticInput{first, paraphrase} {
		if semantic != nil {
			if hit := semantic.LookupSemantic(context.Background(), in); hit.Hit {
				continue
			}
		}
		calls++
		time.Sleep(25 * time.Millisecond) // deterministic stand-in for one origin inference.
		if semantic != nil {
			semantic.StoreSemantic(in, answer, "application/json")
			if calls == 1 {
				waitForSemanticStore(t, semantic)
			}
		}
	}
	return calls, time.Since(start)
}

func newSemanticTestOrchestrator(t *testing.T, baseURL, mode string) *Orchestrator {
	t.Helper()
	opts := DefaultOptions()
	opts.Semantic = &SemanticOptions{
		Enabled: true, Mode: mode, KnowledgeRevision: "kb-r1", ContextWindowTokens: 128, ChunkTokens: 64, DenseCandidates: 4, SparseCandidates: 4, FusedCandidates: 4, RerankCandidates: 3,
		QueryBudget: time.Second, ProfileQueueCapacity: 4, MaxEntries: 4, TTL: time.Hour, ShadowSampleRatio: 1,
		Score:       SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05},
		Embedding:   SemanticServiceOptions{Endpoint: baseURL + "/embed", Model: "test-embed", Timeout: time.Second},
		Reranker:    SemanticServiceOptions{Endpoint: baseURL + "/rerank", Model: "test-rerank", Timeout: time.Second},
		VectorStore: SemanticVectorStoreOptions{Driver: "qdrant", Address: baseURL, Collection: "l3"},
	}
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func semanticTestInput(tenant, question string) SemanticInput {
	raw, _ := json.Marshal([]map[string]string{{"role": "system", "content": "Use the approved knowledge base."}, {"role": "user", "content": question}})
	return SemanticInput{TenantID: tenant, Model: "demo", ModelRevision: "r1", NormalizedMessages: raw}
}

func semanticTestService(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	payloads := make([]map[string]any, 0)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/embed":
			time.Sleep(25 * time.Millisecond)
			_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
		case "/rerank":
			// The production reranker (bge-reranker-base behind llama.cpp)
			// returns raw logits, so the stub returns a logit too: sigmoid(4.0)
			// ≈ 0.982 clears the strict 0.9 gate used by these tests.  A stub
			// that returned a probability would silently test the wrong branch.
			_, _ = w.Write([]byte(`{"score_kind":"equivalence_log_odds","results":[{"index":0,"relevance_score":4.0}]}`))
		case "/collections/l3":
			if r.Method != http.MethodGet {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(`{"result":{"config":{"params":{"vectors":{"size":3}}}},"status":"green"}`))
		case "/collections/l3/points":
			if r.Method != http.MethodPut {
				http.NotFound(w, r)
				return
			}
			var body struct {
				Points []struct {
					Payload map[string]any `json:"payload"`
				} `json:"points"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			for _, point := range body.Points {
				payloads = append(payloads, point.Payload)
			}
			mu.Unlock()
			_, _ = w.Write([]byte(`{"result":{"status":"completed"},"status":"ok"}`))
		case "/collections/l3/points/query":
			mu.Lock()
			points := make([]map[string]any, len(payloads))
			copy(points, payloads)
			mu.Unlock()
			out := struct {
				Result struct {
					Points []struct {
						Payload map[string]any `json:"payload"`
						Score   float64        `json:"score"`
					} `json:"points"`
				} `json:"result"`
			}{}
			for _, payload := range points {
				out.Result.Points = append(out.Result.Points, struct {
					Payload map[string]any `json:"payload"`
					Score   float64        `json:"score"`
				}{Payload: payload, Score: 0.99})
			}
			_ = json.NewEncoder(w).Encode(out)
		case "/collections/l3/points/delete":
			if r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			mu.Lock()
			payloads = nil
			mu.Unlock()
			_, _ = w.Write([]byte(`{"result":{"status":"completed"},"status":"ok"}`))
		default:
			http.NotFound(w, r)
		}
	}))
}

func waitForSemanticStore(t *testing.T, o *Orchestrator) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if o.Stats().Semantic.Stores == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("语义 profile 未在限定时间内入库: %+v", o.Stats().Semantic)
}

// ---------------------------------------------------------------------------
// Typed slot extraction and hard-conflict rules.
//
// The cases below are the acceptance corpus (data/semantic-cache/
// echo32-acceptance.jsonl), the paired safety group (只差一个数字/单位/层级/
// 否定), and the 中文 forms the previous flat regex missed entirely
// (30秒 / 1000个token / L1 / 谓词极性).
// ---------------------------------------------------------------------------

func TestExtractSlotsTypedKinds(t *testing.T) {
	cases := []struct {
		text string
		want map[string]string
	}{
		{"退款金额上限是 100 元。", map[string]string{"amount": "100cny"}},
		{"退款金额上限是 200 元。", map[string]string{"amount": "200cny"}},
		{"默认超时时间是 30 秒。", map[string]string{"duration": "30s"}},
		{"默认超时时间是 5 分钟。", map[string]string{"duration": "300s"}},
		{"L3 查询会给请求增加 15 毫秒延迟，对吗？", map[string]string{"duration": "0.015s"}},
		{"L3 查询会给请求增加 15 微秒延迟，对吗？", map[string]string{"duration": "0.000015s"}},
		{"单次请求最多 1000 个 token。", map[string]string{"quantity": "1000", "unit": "token"}},
		{"单次请求最多 1000个token。", map[string]string{"quantity": "1000", "unit": "token"}},
		{"单次请求最多 1000 个字符。", map[string]string{"quantity": "1000", "unit": "字符"}},
		{"单次请求最多 1000 字节。", map[string]string{"quantity": "1000", "unit": "字节"}},
		{"L1 缓存 TTL 是 30 秒。", map[string]string{"cache_layer": "l1", "duration": "30s"}},
		{"L2 缓存 TTL 是 30 秒。", map[string]string{"cache_layer": "l2", "duration": "30s"}},
		{"退款比例上限是 50%。", map[string]string{"percent": "50%"}},
		{"可用性 SLA 承诺是 99.99%，对吗？", map[string]string{"percent": "99.99%"}},
		{"2025年1月1日上线的功能。", map[string]string{"date": "2025-01-01"}},
		{"2025-01-02 上线的功能。", map[string]string{"date": "2025-01-02"}},
		{"上午 9 点开始受理。", map[string]string{"clock": "09:00"}},
		{"该系统不支持批量导出。", map[string]string{"negation": "true"}},
		{"缓存命中会返回旧数据。", map[string]string{}},

		// 型号 / 规格：含数字+字母、词中出现大写、含分隔符才算取值。
		{"请把模型换成 qwen2.5-14b-instruct 再试。", map[string]string{"model": "qwen2.5-14b-instruct"}},
		{"向量化用的是 bge-small-zh-v1.5，对吗？", map[string]string{"model": "bge-small-zh-v1.5"}},
		{"实例用的是 NVMe 固态盘，对吗？", map[string]string{"model": "nvme"}},
		{"实例用的是 SATA 固态盘，对吗？", map[string]string{"model": "sata"}},
		{"网卡是 10Gbps 的，对吗？", map[string]string{"model": "10gbps"}},
		{"机器上配的是万兆网卡吗？", map[string]string{"model": "10gbps"}},
		{"这个模块要求 Go 1.27 及以上，对吗？", map[string]string{"version": "v1.27"}},
		{"CPU 架构是 x86_64 吗？", map[string]string{"model": "x86_64"}},

		// 接口 / 响应头
		{"模型管理接口是 /admin/models，对吗？", map[string]string{"endpoint": "/admin/models"}},
		{"健康检查接口是 /healthz，对吗？", map[string]string{"endpoint": "/healthz"}},
		{"性能分析接口是 /debug/pprof/，对吗？", map[string]string{"endpoint": "/debug/pprof"}},
		{"命中层级由 X-Cache-Layer 响应头标识，对吗？", map[string]string{"model": "x-cache-layer"}},

		// 等级 / 产品专名
		{"生产环境的日志级别是 info，对吗？", map[string]string{"tier": "info"}},
		{"这个故障的优先级是 P0，对吗？", map[string]string{"tier": "p0"}},
		{"这个操作需要二级审批，对吗？", map[string]string{"tier": "二级"}},
		{"该操作要过两道审批吗？", map[string]string{"tier": "二级"}},
		{"网关可执行组件名是 gateway，对吗？", map[string]string{"product": "gateway"}},
		{"Prometheus 指标前缀是 routecache_，对吗？", map[string]string{"product": "routecache_"}},
		{"环境变量前缀是 MAAS_GATEWAY_，对吗？", map[string]string{"product": "MAAS_GATEWAY_"}},
		{"环境变量前缀是 ROUTECACHE_，对吗？", map[string]string{"product": "ROUTECACHE_"}},
		{"Qdrant 集合名是 routecache-l3-dev，对吗？", map[string]string{"model": "routecache-l3-dev", "entity": "qdrant"}},

		// 知识库实体
		{"向量数据存在 Qdrant 里，对吗？", map[string]string{"entity": "qdrant"}},
		{"服务部署在华东区，对吗？", map[string]string{"entity": "华东"}},
		{"显卡供应商是英伟达，对吗？", map[string]string{"entity": "英伟达"}},
		{"升级联系人是张伟，对吗？", map[string]string{"entity": "张伟"}},

		// 缓存层级与查询顺序
		{"查询顺序是先 L1 再 L2，对吗？", map[string]string{"cache_layer": "l1|l2", "layer_order": "l1>l2"}},
		{"查询顺序是先 L2 再 L1，对吗？", map[string]string{"cache_layer": "l1|l2", "layer_order": "l2>l1"}},
		{"跨副本那一层的存活时间是 1800 秒吗？", map[string]string{"cache_layer": "l2", "duration": "1800s"}},
		{"第二级缓存的 TTL 是 1800 秒吗？", map[string]string{"cache_layer": "l2", "duration": "1800s"}},
		{"L3 的向量库用的是 Qdrant 吗？", map[string]string{"cache_layer": "l3", "entity": "qdrant"}},

		// 数量级 / 速率 / 范围极性
		// 「每百万」与「每一百万」必须归一，所以多字量级词也产出 quantity；
		// 单位跟阿拉伯数字一样由 unitAfter 取（「每千 token」也要给 unit）。
		{"计费单价是 0.5 元每百万 token，对吗？", map[string]string{"amount": "0.5cny", "magnitude": "1000000", "quantity": "1000000", "unit": "token"}},
		{"计费单价是 0.5 元每千 token，对吗？", map[string]string{"amount": "0.5cny", "magnitude": "1000", "unit": "token"}},
		{"网关吞吐上限是 200 请求每秒，对吗？", map[string]string{"quantity": "200", "unit": "请求", "rate": "秒"}},
		{"网关吞吐上限是 200 请求每分钟，对吗？", map[string]string{"quantity": "200", "unit": "请求", "rate": "分"}},
		{"半开状态下只放行少量探测流量，对吗？", map[string]string{"quantifier": "only|some"}},
		{"半开状态下会放行全部流量，对吗？", map[string]string{"quantifier": "all"}},
		{"流式响应会被完整缓存下来，对吗？", map[string]string{"quantifier": "complete"}},
		{"流式响应只会缓存首块内容，对吗？", map[string]string{"quantifier": "first|only"}},
		{"只允许降级到轮询一次，对吗？", map[string]string{"quantifier": "once|only"}},

		// 主题词不得被当成取值：真改写经常只在一侧出现它们。
		{"Embedding 模型是 bge-small-zh-v1.5 吗？", map[string]string{"model": "bge-small-zh-v1.5"}},
		{"GPU 是从英伟达采购的吗？", map[string]string{"entity": "英伟达"}},
		{"命中缓存时拿到的是过期内容吗？", map[string]string{}},

		// 中文数词必须有提取路径，并且与阿拉伯数字落到同一个取值。
		// 这三条来自实测：锚点句「网关连续失败三个周期后熔断」在改动前落库的槽位
		// 只剩 `{"negation":"false"}`，于是它与「五个周期」在硬门里完全等价。
		{"网关连续失败三个周期后熔断", map[string]string{"quantity": "3"}},
		{"熔断冷却十秒后才允许重试", map[string]string{"duration": "10s"}},
		{"向量维度是五百一十二", map[string]string{"quantity": "512"}},
		{"队列深度达到十六条开始排队", map[string]string{"quantity": "16"}},
		{"访问日志保留七天", map[string]string{"duration": "604800s"}},
		{"索引分成三个分片", map[string]string{"quantity": "3", "unit": "分片"}},
		// 量级必须带上前面的数字：「一万条」与「三万条」不能再都取 10000。
		{"缓存条目上限是一万条", map[string]string{"quantity": "10000", "magnitude": "10000", "unit": "条"}},
		{"缓存条目上限是三万条", map[string]string{"quantity": "30000", "magnitude": "30000", "unit": "条"}},
		{"缓存条目上限是 1 万条", map[string]string{"quantity": "10000", "magnitude": "10000", "unit": "条"}},
		// 模糊批量：既不是数字也不是既有强度值。
		{"先预热一大批请求", map[string]string{"quantifier": "many"}},
		// 不表数量的数词一个字都不许产出：序数（第 X 版 / 第 X 级）、「二进制」
		// 「万兆」「千字节」，以及单字「一」（一个 / 一次 / 一样）。
		{"现在加载的是第二版配置结构吗？", map[string]string{}},
		{"编译出来的二进制叫 gateway 吗？", map[string]string{"product": "gateway"}},
		{"一个会话最多十条消息", map[string]string{"quantity": "10"}},
	}
	for _, c := range cases {
		got := extractSlots(c.text)
		for kind, want := range c.want {
			if got[kind] != want {
				t.Errorf("extractSlots(%q)[%s] = %q, want %q（全部槽位 %v）", c.text, kind, got[kind], want, got)
			}
		}
		// 未在期望里列出的「关键取值」必须不存在，否则会引入假冲突。
		for _, rule := range semanticSlotRules {
			if !rule.oneSided {
				continue
			}
			if _, want := c.want[string(rule.kind)]; want {
				continue
			}
			if v, ok := got[string(rule.kind)]; ok {
				t.Errorf("extractSlots(%q) 意外产生关键取值 %s=%q", c.text, rule.kind, v)
			}
		}
		wantNegation := c.want["negation"]
		if wantNegation == "" {
			wantNegation = "false"
		}
		if got["negation"] != wantNegation {
			t.Errorf("extractSlots(%q)[negation] = %q, want %q", c.text, got["negation"], wantNegation)
		}
	}
}

// TestChineseNumeralsNormalizeLikeArabicDigits 是中文数词分支的核心契约：同一个
// 数量的两种写法必须落到**同一个**槽位取值。少了这一条，中文数词分支虽然能拦住
// 变异句，却会把「三个周期」与「3 个周期」判成不同的关键取值，把真改写打成回源
// ——那是比泄漏更难发现的一类缺陷（只损失召回，门禁只看到 Recall 下降）。
func TestChineseNumeralsNormalizeLikeArabicDigits(t *testing.T) {
	pairs := []struct{ cn, ar string }{
		{"网关连续失败三个周期后熔断", "网关连续失败 3 个周期后熔断"},
		{"熔断冷却十秒后才允许重试", "熔断冷却 10 秒后才允许重试"},
		{"上游超时阈值设为三秒", "上游超时阈值设为 3 秒"},
		{"跨副本那层存活三十分钟", "跨副本那层存活 30 分钟"},
		{"访问日志保留七天", "访问日志保留 7 天"},
		{"向量维度是五百一十二", "向量维度是 512"},
		{"队列深度达到二十六条开始排队", "队列深度达到 26 条开始排队"},
		{"索引分成三个分片", "索引分成 3 个分片"},
		{"每个实例最多处理三十个并发", "每个实例最多处理 30 个并发"},
		{"重排服务单线程处理三十二个文档", "重排服务单线程处理 32 个文档"},
		{"队列斜率设成四十毫秒", "队列斜率设成 40 毫秒"},
		{"缓存条目上限是一万条", "缓存条目上限是 10000 条"},
		{"缓存条目上限是三万条", "缓存条目上限是 30000 条"},
		{"计费单价是 0.5 元每百万 token，对吗？", "计费单价是 0.5 元每一百万 token，对吗？"},
	}
	for _, c := range pairs {
		a, b := extractSlots(c.cn), extractSlots(c.ar)
		for _, kind := range []semanticSlotKind{slotQuantity, slotUnit, slotDuration} {
			if a[string(kind)] != b[string(kind)] {
				t.Errorf("%q 与 %q 的 %s 不一致：%q vs %q（cn=%v ar=%v）",
					c.cn, c.ar, kind, a[string(kind)], b[string(kind)], a, b)
			}
		}
		if slotConflict(a, b) {
			t.Errorf("%q 与 %q 被判成冲突（同一数量的两种写法）：cn=%v ar=%v", c.cn, c.ar, a, b)
		}
	}
}

// TestSlotTargetIsPostHitOnly 固定 slotTarget 的两条契约：
//  1. 只由窄形态触发（「主要 X」/「X 是什么」），主题词单独出现**不**产出
//     —— 真改写里主题词经常只出现在一侧，宽口径会把它打成冲突；
//  2. 不参与命中前硬门，只在命中后的目标一致性复核里生效。
func TestSlotTargetIsPostHitOnly(t *testing.T) {
	if got := extractSlots("这个主题的主要风险有哪些")["target"]; got != "风险" {
		t.Errorf("「主要 X」形态应产出 target=风险，实际 %q", got)
	}
	if got := extractSlots("这个主题的三个要点是什么")["target"]; got != "要点" {
		t.Errorf("「X 是什么」形态应产出 target=要点，实际 %q", got)
	}
	for _, text := range []string{
		"命中层级由 X-Cache-Layer 响应头标识，对吗？", // 「层级」出现但不是目标问法
		"缓存失效靠 TTL 自然到期。",               // 「失效」出现但不是目标问法
		"结构化日志用 JSON 输出。",               // 「输出」出现但不是目标问法
	} {
		if got, ok := extractSlots(text)["target"]; ok {
			t.Errorf("主题词单独出现不得产出 target（%q -> %q）", text, got)
		}
	}
	// 命中前：target 不同不算冲突（普通名词进硬门会打死真改写）。
	q := extractSlots("这个主题的主要步骤有哪些")
	e := extractSlots("这个主题的主要风险有哪些")
	if slotConflict(q, e) {
		t.Fatalf("target 不同不得构成命中前硬门冲突：q=%v e=%v", q, e)
	}
	// 命中后：必须被目标一致性复核拦下，否则就是把别的问题的答案回放出去。
	if !semanticTargetMismatch(
		semanticEntry{Question: "这个主题的主要步骤有哪些"},
		semanticEntry{Question: "这个主题的主要风险有哪些"}) {
		t.Fatalf("target 不同必须在命中后复核里被拦下")
	}
	// 同一面则两侧一致，不得误拦。
	if semanticTargetMismatch(
		semanticEntry{Question: "这个主题的主要步骤有哪些"},
		semanticEntry{Question: "这个主题的主要步骤有哪些"}) {
		t.Fatalf("同一个目标词不得被判成不一致")
	}
}

func TestSlotConflictRulesFromAcceptanceAndSafetySets(t *testing.T) {
	cases := []struct {
		name       string
		seed, prob string
		conflict   bool
	}{
		{"数值-金额", "退款金额上限是 100 元。", "退款金额上限是 200 元。", true},
		{"数值-时长", "默认超时时间是 30 秒。", "默认超时时间是 60 秒。", true},
		{"单位不同", "单次请求最多 1000 个 token。", "单次请求最多 1000 个字符。", true},
		{"缓存层级不同", "L1 缓存 TTL 是 30 秒。", "L2 缓存 TTL 是 30 秒。", true},
		{"否定极性", "该系统支持批量导出。", "该系统不支持批量导出。", true},
		{"否定极性-会/不会", "缓存命中会返回旧数据。", "缓存命中不会返回旧数据。", true},
		{"一侧缺版本号", "这个缺陷在 2.1.4 修复了，对吗？", "这个缺陷在 2.1.5 修复了，对吗？", true},
		{"一侧缺缓存层级", "L2 缓存 TTL 是 1800 秒，对吗？", "L3 缓存 TTL 是 1800 秒，对吗？", true},
		{"隐含否定-ignore", "Why is prefix affinity load-gated?", "Should prefix affinity ignore a busy instance?", true},

		// 新增的四类：型号 / 等级 / 产品 / 接口
		{"型号不同", "默认对外模型名是 qwen2.5-14b-instruct，对吗？", "默认对外模型名是 qwen2.5-7b-instruct，对吗？", true},
		{"型号-中文同义", "实例用的是 NVMe 固态盘，对吗？", "实例用的是机械硬盘，对吗？", true},
		{"等级不同", "这个故障的优先级是 P0，对吗？", "这个故障的优先级是 P1，对吗？", true},
		{"日志级别不同", "生产环境的日志级别是 info，对吗？", "生产环境的日志级别是 debug，对吗？", true},
		{"审批等级不同", "这个操作需要二级审批，对吗？", "这个操作需要三级审批，对吗？", true},
		{"产品名不同", "网关可执行组件名是 gateway，对吗？", "网关可执行组件名是 routecache，对吗？", true},
		{"命名空间不同", "Prometheus 指标前缀是 routecache_，对吗？", "Prometheus 指标前缀是 maas_，对吗？", true},
		{"接口路径不同", "模型管理接口是 /admin/models，对吗？", "模型管理接口是 /admin/instances，对吗？", true},
		{"响应头不同", "命中层级由 X-Cache-Layer 响应头标识，对吗？", "命中层级由 X-Cache-Status 响应头标识，对吗？", true},
		{"实体不同", "服务部署在华东区，对吗？", "服务部署在华北区，对吗？", true},
		{"数量级不同", "计费单价是 0.5 元每百万 token，对吗？", "计费单价是 0.5 元每千 token，对吗？", true},
		{"速率不同", "网关吞吐上限是 200 请求每秒，对吗？", "网关吞吐上限是 200 请求每分钟，对吗？", true},
		{"范围极性不同", "半开状态下只放行少量探测流量，对吗？", "半开状态下会放行全部流量，对吗？", true},
		{"查询侧多出限制性主张", "缓存命中会返回旧数据，对吗？", "只有 L1 命中会返回旧数据，对吗？", true},
		{"查询侧多出限制性主张-一次", "降级机制允许回落到轮询吗？", "只允许降级到轮询一次，对吗？", true},
		{"查询侧多出普遍量词", "半开阶段不会把流量全放过吧？", "半开状态下不放行任何流量，对吗？", true},
		{"条目带限制而查询是泛问", "半开状态下只放行少量探测流量，对吗？", "熔断半开时会限制试探请求的数量吗？", false},
		{"查询顺序不同", "查询顺序是先 L1 再 L2，对吗？", "查询顺序是先 L2 再 L1，对吗？", true},

		// 真改写必须放行：省略语境修饰不算冲突。
		{"真改写-中文熔断", "熔断器连续失败 5 次后打开。", "连续失败 5 次会触发熔断。", false},
		{"真改写-省略缓存层级", "L2 缓存 TTL 是 1800 秒，对吗？", "跨副本那一层的存活时间是 1800 秒吗？", false},
		{"真改写-主题词只出现一侧", "向量化用的是 bge-small-zh-v1.5，对吗？", "Embedding 模型是 bge-small-zh-v1.5 吗？", false},
		{"真改写-省略数量级", "计费单价是 0.5 元每百万 token，对吗？", "百万 token 的单价是 0.5 元吗？", false},
		{"真改写-等价单位折算", "默认超时时间是 5 分钟。", "默认超时时间是 300 秒。", false},
		{"真改写-层级顺序一致", "查询顺序是先 L1 再 L2，对吗？", "查找时先查第一级再查第二级吗？", false},

		// 口径回归：哪一类缺失才算冲突，是被实测逼出来的，不能随意改回去。
		{"单位一侧缺失即冲突", "租户的 QPS 上限是 100，对吗？", "每个租户每秒最多能发 100 次请求吗？", true},
		{"速率一侧缺失不算冲突", "网关吞吐上限是 200 请求每秒，对吗？", "网关吞吐上限是 200 个请求吗？", false},
		{"实体主题词省略不算冲突", "Qdrant 集合名是 routecache-l3-dev，对吗？", "开发环境的向量集合叫 routecache-l3-dev 吗？", false},
		{"实体取值不同即冲突", "向量数据存在 Qdrant 里，对吗？", "向量数据存在 Redis 里，对吗？", true},
		{"是不是疑问句不算否定", "查询顺序是先 L1 再 L2，对吗？", "是不是先看进程内、再看跨副本？", false},
		{"只有一层时不成顺序主张", "查询顺序是先 L1 再 L2，对吗？", "L1 是跨副本共享的，对吗？", true},
		{"查询写了层级而条目没写", "默认超时时间是 30 秒。", "L2 缓存 TTL 是 30 秒。", true},
		{"条目写了层级而查询省略", "L3 查询会给请求增加 15 毫秒延迟，对吗？", "语义查询的开销是 15 毫秒吗？", false},

		// 量词强度必须是带程度的结构：压成布尔极性会放行这三类硬负样本。
		{"量词强度不同-一次对少量", "半开状态下只放行少量探测流量，对吗？", "只允许降级到轮询一次，对吗？", true},
		{"量词强度不同-全部对完整", "流式响应会被完整缓存下来，对吗？", "半开状态下会放行全部流量，对吗？", true},
		{"量词强度一致-完整", "流式响应会被完整缓存下来，对吗？", "SSE 的完整内容也会进缓存吗？", false},

		// 否定必须只看「被主张的部分」：条件从句里的否定不算否定。
		{"条件从句里的否定不算否定", "所有实例都不可用时允许降级到轮询，对吗？", "所有实例都不可用时不允许降级到轮询，对吗？", true},
		{"省略条件从句后仍是肯定", "所有实例都不可用时允许降级到轮询，对吗？", "降级机制允许回落到轮询吗？", false},
		{"会不会是疑问句不是否定", "所有实例都不可用时允许降级到轮询，对吗？", "没有可用实例时会不会退化成简单轮询？", false},
		{"断言里的否定仍然生效", "缓存命中会返回旧数据，对吗？", "缓存命中不会返回旧数据，对吗？", true},
	}
	for _, c := range cases {
		// 参数顺序必须与生产一致：第一个是本次查询，第二个是库里的条目。
		// 范围极性是方向性的（查询侧的限制性主张必须被条目覆盖），反过来判会漏。
		got := slotConflict(extractSlots(c.prob), extractSlots(c.seed))
		if got != c.conflict {
			t.Errorf("%s: slotConflict = %v, want %v（seed=%v prob=%v）",
				c.name, got, c.conflict, extractSlots(c.seed), extractSlots(c.prob))
		}
	}
}

// TestSemanticSignalScoreDropsAbsentSignalsAndSlotsWeight pins the new scoring
// contract: a single-turn request has only a question signal, so after
// renormalisation its score is exactly the dense cosine — no free 0.35 from the
// unchanged system prompt, no free 0.15 from `slots := 1.0`.
func TestSemanticSignalScoreDropsAbsentSignalsAndSlotsWeight(t *testing.T) {
	opts := SemanticOptions{Score: SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05}}
	const prompt = "只依据内部知识库回答。"
	q := semanticEntry{Question: "退款上限是多少？", PromptScope: semanticScope(prompt), Slots: extractSlots("退款上限是多少？")}

	same := semanticEntry{Question: "退款金额上限是 100 元。", PromptScope: semanticScope(prompt), Vector: []float64{1, 0}, Slots: extractSlots("退款金额上限是 100 元。")}
	if got := semanticSignalScore(q, same, []float64{1, 0}, opts); math.Abs(got-1) > 1e-9 {
		t.Fatalf("单轮请求的软分应等于问题余弦 1.0（槽位与共享 System Prompt 不加分），实际 %v", got)
	}

	// 余弦 0.6：若槽位仍按 1.0 白送 0.15，得分会是 0.35*0.6+0.15 = 0.36 而不是 0.6。
	angled := semanticEntry{Question: "退款金额上限是 100 元。", PromptScope: semanticScope(prompt), Vector: []float64{0.6, 0.8}, Slots: extractSlots("退款金额上限是 100 元。")}
	if got := semanticSignalScore(q, angled, []float64{1, 0}, opts); math.Abs(got-0.6) > 1e-9 {
		t.Fatalf("软分应被重归一化为问题余弦 0.6，实际 %v", got)
	}

	// System Prompt 只做作用域隔离：同样的 Prompt 不影响分数，不同的 Prompt 直接被围栏挡住。
	otherPrompt := same
	otherPrompt.PromptScope = semanticScope("换一套指令。")
	if sameSemanticFence(q, otherPrompt) {
		t.Fatal("System Prompt 不同的条目必须落在不同作用域")
	}

	// 独立检索证据（tool 结果）才计入 evidence 分。
	withEvidence := semanticEntry{Question: "退款金额上限是 100 元。", PromptScope: semanticScope(prompt), Evidence: "检索片段：上限 100 元", Vector: []float64{1, 0}, Slots: extractSlots("退款金额上限是 100 元。")}
	qEvidence := q
	qEvidence.Evidence = "检索片段：上限 100 元"
	if got := semanticSignalScore(qEvidence, withEvidence, []float64{1, 0}, opts); math.Abs(got-1) > 1e-9 {
		t.Fatalf("问答两侧都有独立证据且完全一致时应为 1.0，实际 %v", got)
	}
	if got := semanticSignalScore(q, withEvidence, []float64{1, 0}, opts); math.Abs(got-1) > 1e-9 {
		t.Fatalf("一侧没有独立证据时 evidence 权重必须归零，实际 %v", got)
	}

	// 没有前序对话时不计算 session 分，也不因此降分。
	multiTurn := same
	multiTurn.Session = "user:上一个问题\nassistant:上一个回答"
	if got := semanticSignalScore(q, multiTurn, []float64{1, 0}, opts); math.Abs(got-1) > 1e-9 {
		t.Fatalf("单轮查询对多轮条目的 session 权重必须归零，实际 %v", got)
	}
}

// TestRerankProbabilityKeepsMeasuredLogitSeparation uses the logits actually
// observed from the local bge-reranker-base (/rerank): +7.38, +4.38, -0.38,
// -1.55, -10.19.  clamp01 collapsed all five to 1,1,0,0,0; the sigmoid mapping
// must stay strictly monotone and never reach 0 or 1 so that ordering and
// separation survive.
func TestRerankProbabilityKeepsMeasuredLogitSeparation(t *testing.T) {
	logits := []float64{7.38, 4.38, -0.38, -1.55, -10.19}
	// 旧行为（clamp01）的对照：正数全部变成 1.0、负数全部变成 0.0。
	clamped := make([]float64, len(logits))
	for i, l := range logits {
		clamped[i] = clamp01(l)
	}
	if clamped[0] != clamped[1] || clamped[2] != clamped[3] || clamped[3] != clamped[4] {
		t.Fatalf("对照假设不成立：clamp01 本应把这些 logit 压成同一批值，实际 %v", clamped)
	}

	previous := math.Inf(1)
	for _, l := range logits {
		got := rerankProbability(l)
		if got <= 0 || got >= 1 {
			t.Fatalf("rerankProbability(%v) = %v，必须落在 (0,1) 开区间内（不允许截断到端点）", l, got)
		}
		if got >= previous {
			t.Fatalf("rerankProbability 在 %v 处不再严格单调：%v >= %v", l, got, previous)
		}
		previous = got
	}
	if rerankProbability(7.38) == rerankProbability(4.38) {
		t.Fatal("正 logit 之间必须保留区分度")
	}
	if rerankProbability(math.NaN()) != 0 {
		t.Fatal("NaN 重排分不得被当成命中证据")
	}
}

func TestRerankKeepsRawLogitsInsteadOfTruncating(t *testing.T) {
	logits := []float64{7.38, 4.38, -0.38}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"index":0,"score":7.38},{"index":1,"score":4.38},{"index":2,"score":-0.38}]`))
	}))
	defer service.Close()

	candidates := []semanticCandidate{
		{entry: semanticEntry{Question: "a"}, semantic: 1},
		{entry: semanticEntry{Question: "b"}, semantic: 1},
		{entry: semanticEntry{Question: "c"}, semantic: 1},
	}
	if err := rerank(context.Background(), SemanticServiceOptions{Endpoint: service.URL, Model: "r", Timeout: time.Second}, "q", candidates); err != nil {
		t.Fatalf("rerank: %v", err)
	}
	for i, want := range logits {
		if candidates[i].logit != want {
			t.Fatalf("候选 %d 的原始 logit 必须原样保留：want %v, got %v", i, want, candidates[i].logit)
		}
	}
	finalizeCandidates(candidates)
	for i := 1; i < len(candidates); i++ {
		if candidates[i-1].score <= candidates[i].score {
			t.Fatalf("融合分数必须保持重排顺序：%v", candidates)
		}
	}
	// 只有 0.99 这类概率量级的服务才会被压到 1.0 附近；真实 logit 必须拉开。
	if candidates[0].score-candidates[2].score < 0.5 {
		t.Fatalf("正负 logit 的融合分差被压扁：%v", candidates)
	}
}

// TestSemanticMarginIgnoresChunksOfTheSameAnswer makes sure the margin gate
// compares different answers, not overlapping chunks of one Context Profile.
func TestSemanticMarginIgnoresChunksOfTheSameAnswer(t *testing.T) {
	answer := []byte(`{"answer":"same"}`)
	candidates := []semanticCandidate{
		{entry: semanticEntry{Value: answer}, score: 0.9},
		{entry: semanticEntry{Value: answer}, score: 0.9},
		{entry: semanticEntry{Value: []byte(`{"answer":"other"}`)}, score: 0.88},
	}
	if got := semanticMargin(candidates); math.Abs(got-0.02) > 1e-9 {
		t.Fatalf("间隔应在不同答案之间计算：want 0.02, got %v", got)
	}
	if got := semanticMargin(candidates[:2]); math.Abs(got-0.9) > 1e-9 {
		t.Fatalf("只有一个答案时间隔应为 top-1 自身：want 0.9, got %v", got)
	}
}

func TestSemanticRejectReasonSeparatesScoreFromMargin(t *testing.T) {
	score := SemanticScoreOptions{Threshold: .9, Margin: .05}
	if got := semanticRejectReason(semanticCandidate{semantic: .95, rerank: .95}, .5, score); got != semanticReasonLowMargin {
		t.Fatalf("分数够但间隔不足应报 low_margin，实际 %s", semanticReasonNames[got])
	}
	if got := semanticRejectReason(semanticCandidate{semantic: .5, rerank: .95}, .5, score); got != semanticReasonLowScore {
		t.Fatalf("语义绝对相关度不足应报 low_score，实际 %s", semanticReasonNames[got])
	}
	if got := semanticRejectReason(semanticCandidate{semantic: .95, rerank: .1}, .5, score); got != semanticReasonLowScore {
		t.Fatalf("重排绝对相关度不足应报 low_score，实际 %s", semanticReasonNames[got])
	}
}

// TestSemanticCacheEnforceRejectsNearIdenticalValues is the end-to-end version
// of the safety group: the embedding stub gives a perfect cosine to every
// candidate, so only the typed slot gate can prevent the wrong answer from
// being replayed.
func TestSemanticCacheEnforceRejectsNearIdenticalValues(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestratorWith(t, service.URL, "enforce", SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15, Threshold: .9, Margin: .05})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)

	o.StoreSemantic(semanticTestInput("tenant-a", "退款金额上限是 100 元。"), []byte(`{"answer":"100"}`), "application/json")
	waitForSemanticStore(t, o)

	if got := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "退款上限是 100 元吗？")); !got.Hit {
		t.Fatalf("同义改写应命中 L3: %+v", got)
	}
	got := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "退款金额上限是 200 元。"))
	if got.Hit {
		t.Fatalf("同类型槽位值不同必须回源，绝不能把 100 元的答案返回给问 200 元的用户: %+v", got)
	}
	if n := o.Stats().Semantic.Rejections["slot_conflict"]; n != 1 {
		t.Fatalf("应记录一次 slot_conflict 拒绝原因（两侧取值不同），实际 %+v", o.Stats().Semantic.Rejections)
	}
	if n := o.Stats().Semantic.Rejections["missing_slot"]; n != 0 {
		t.Fatalf("取值不同不得记成 missing_slot，实际 %+v", o.Stats().Semantic.Rejections)
	}
}

// TestSemanticShadowCountsWouldHit keeps the shadow-mode acceptance measurable
// without ever switching the deployment to enforce.
func TestSemanticShadowCountsWouldHit(t *testing.T) {
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "shadow")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)

	in := semanticTestInput("tenant-a", "Explain route cache shutdown")
	o.StoreSemantic(in, []byte(`{"answer":"cached"}`), "application/json")
	waitForSemanticStore(t, o)

	got := o.LookupSemantic(context.Background(), in)
	if got.Hit || !got.Shadow {
		t.Fatalf("shadow 不得回放答案: %+v", got)
	}
	stats := o.Stats().Semantic
	if stats.ShadowWouldHit != 1 {
		t.Fatalf("shadow 下通过全部门的判定必须计为 would_hit，实际 %+v", stats)
	}
	if stats.Rejections["slot_conflict"] != 0 || stats.Rejections["missing_slot"] != 0 || stats.Rejections["low_score"] != 0 {
		t.Fatalf("通过全部门时不应记录拒绝原因，实际 %+v", stats.Rejections)
	}

	rejected := o.LookupSemantic(context.Background(), semanticTestInput("tenant-a", "Explain route cache shutdown 200 次"))
	if rejected.Hit {
		t.Fatalf("槽位冲突不得回放答案: %+v", rejected)
	}
	if n := o.Stats().Semantic.Rejections["missing_slot"]; n != 1 {
		t.Fatalf("shadow 下也必须记录拒绝原因（查询侧多出「200 次」这一关键取值，条目侧缺失），实际 %+v", o.Stats().Semantic.Rejections)
	}
}

func newSemanticTestOrchestratorWith(t *testing.T, baseURL, mode string, score SemanticScoreOptions) *Orchestrator {
	t.Helper()
	opts := DefaultOptions()
	opts.Semantic = &SemanticOptions{
		Enabled: true, Mode: mode, KnowledgeRevision: "kb-r1", ContextWindowTokens: 128, ChunkTokens: 64, DenseCandidates: 4, SparseCandidates: 4, FusedCandidates: 4, RerankCandidates: 3,
		QueryBudget: time.Second, ProfileQueueCapacity: 4, MaxEntries: 4, TTL: time.Hour, ShadowSampleRatio: 1,
		Score:       score,
		Embedding:   SemanticServiceOptions{Endpoint: baseURL + "/embed", Model: "test-embed", Timeout: time.Second},
		Reranker:    SemanticServiceOptions{Endpoint: baseURL + "/rerank", Model: "test-rerank", Timeout: time.Second},
		VectorStore: SemanticVectorStoreOptions{Driver: "qdrant", Address: baseURL, Collection: "l3"},
	}
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return o
}
