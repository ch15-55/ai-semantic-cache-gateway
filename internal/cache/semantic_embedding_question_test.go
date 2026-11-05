package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestSemanticEmbeddingFactActualInputsAndMemo(t *testing.T) {
	var mu sync.Mutex
	var inputs []string
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		inputs = append(inputs, body.Input)
		mu.Unlock()
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer service.Close()
	opts := SemanticOptions{TTL: time.Hour, QueryBudget: time.Second,
		Embedding: SemanticServiceOptions{Endpoint: service.URL, Model: "test", Timeout: time.Second}}
	first := semanticEntry{Question: "请说明，按这项服务的设置，三级缓存条目的默认存活时长是多少？", TenantScope: "tenant-a"}
	second := first
	second.Question = "我想了解，关于这套系统的配置值，第三级缓存里的记录默认有效期有多长？"
	var direct semanticEmbeddingFlights
	for _, query := range []semanticEntry{first, second} {
		if _, err := direct.run(context.Background(), opts, query); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	actual := append([]string(nil), inputs...)
	inputs = nil
	mu.Unlock()
	if len(actual) != 2 || actual[0] != actual[1] {
		t.Fatalf("equivalent fact actual embedding HTTP inputs differ: %q", actual)
	}
	opts.ProfileQueueCapacity = 32
	var memo semanticEmbeddingFlights
	for _, query := range []semanticEntry{first, second} {
		if _, err := memo.run(context.Background(), opts, query); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	calls := len(inputs)
	mu.Unlock()
	if calls != 1 || semanticEmbeddingFlightKey(opts.Embedding, first) != semanticEmbeddingFlightKey(opts.Embedding, second) {
		t.Fatalf("equivalent actual model computation did not reuse its memo: calls=%d", calls)
	}
	if semanticRecordKey(first) == semanticRecordKey(second) || semanticRerankQuery(first.Question) == semanticRerankQuery(second.Question) {
		t.Fatal("embedding normalization changed raw profile identity or reranker query")
	}
}

func TestSemanticEmbeddingFactRetainsUnmodeledInputs(t *testing.T) {
	var mu sync.Mutex
	var inputs []string
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		inputs = append(inputs, body.Input)
		mu.Unlock()
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer service.Close()
	opts := SemanticOptions{QueryBudget: time.Second, Embedding: SemanticServiceOptions{Endpoint: service.URL, Model: "test", Timeout: time.Second}}
	var flights semanticEmbeddingFlights
	for _, question := range []string{
		"甲项目第三级缓存条目的默认有效期是多少？",
		"第三级缓存过期后，默认有效期是多少？",
		"第三级缓存已写入记录时，默认有效期是多少？",
		"第三级缓存的默认有效期是30秒吗？",
		"第三级缓存的默认有效期是多少？请用三句话回答。",
		"每个嵌入向量的维数和集合条目数分别是多少？",
		"请计算整数1000000000与700000000的和，只返回精确整数结果。",
		"请计算整数1000000001与700000001的和，只返回精确整数结果。",
		"当前这一级缓存的默认有效期是多少？",
		"第三级缓存的默认有效期是多少？是否仍然适用？",
		"请说明「第三级缓存的默认有效期是多少？」。",
		"第三级缓存的默认有效期是多少？\n请保持原格式。",
	} {
		query := semanticEntry{Question: question}
		if _, err := flights.run(context.Background(), opts, query); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		actual := inputs[len(inputs)-1]
		mu.Unlock()
		if actual != semanticModelQuestion(question) {
			t.Errorf("unmodeled semantic constraint disappeared from actual HTTP input: %q -> %q", question, actual)
		}
	}
}

func TestSemanticEmbeddingFactContextKeysAndRawIdentity(t *testing.T) {
	service := SemanticServiceOptions{Endpoint: "endpoint", Model: "model", APIKey: "identity"}
	base := semanticEntry{Question: "第三级缓存条目的默认存活时长是多少？"}
	key := semanticEmbeddingFlightKey(service, base)
	for _, change := range []func(*semanticEntry){
		func(q *semanticEntry) { q.TenantScope = "other" }, func(q *semanticEntry) { q.ModelScope = "other" },
		func(q *semanticEntry) { q.RevisionScope = "other" }, func(q *semanticEntry) { q.KnowledgeScope = "other" },
		func(q *semanticEntry) { q.ConstraintScope = "other" }, func(q *semanticEntry) { q.ExtraScope = "other" },
		func(q *semanticEntry) { q.PromptScope = "other" }, func(q *semanticEntry) { q.Evidence = "other" },
		func(q *semanticEntry) { q.Session = "other" },
		func(q *semanticEntry) { q.Question = "第三级缓存条目的当前存活时长是多少？" },
		func(q *semanticEntry) { q.Question = "第二级缓存条目的默认存活时长是多少？" },
		func(q *semanticEntry) { q.Question += "请用一句话回答。" },
	} {
		other := base
		change(&other)
		if semanticEmbeddingFlightKey(service, other) == key {
			t.Fatalf("changed context or requirement shared embedding computation: %+v", other)
		}
	}
	normalized := semanticEmbeddingModelQuestion(base)
	if normalized == base.Question || semanticEmbeddingModelQuestion(semanticEntry{Question: normalized}) != normalized {
		t.Fatal("known embedding input must normalize idempotently")
	}
	if semanticRecordKey(base) != base.Question || semanticRerankQuery(base.Question) != base.Question {
		t.Fatal("embedding helper escaped into raw identity or reranking")
	}
}

func TestSemanticEmbeddingFactProfileAndForegroundUseSameActualInput(t *testing.T) {
	var mu sync.Mutex
	var inputs []string
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		inputs = append(inputs, body.Input)
		mu.Unlock()
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer service.Close()
	opts := SemanticOptions{TTL: time.Hour, QueryBudget: time.Second, ProfileQueueCapacity: 8,
		Embedding: SemanticServiceOptions{Endpoint: service.URL, Model: "test", Timeout: time.Second}}
	s := &semanticCache{opts: opts}
	prime := semanticEntry{Question: "三级缓存条目的默认有效期是多少？", TenantScope: "tenant"}
	query := prime
	query.Question = "第三级缓存里的记录默认存活时长有多长？"
	vector, err := s.embedQuestion(context.Background(), prime)
	if err != nil {
		t.Fatal(err)
	}
	s.embeddingFlights.remember(context.Background(), opts, prime, vector, s.embeddingFlights.epoch())
	if !s.embeddingFlights.cached(opts, query) {
		t.Fatal("real profile vector did not make equivalent foreground input hot")
	}
	if _, err := s.timedEmbed(context.Background(), query); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	calls := len(inputs)
	mu.Unlock()
	if calls != 1 {
		t.Fatalf("profile and foreground duplicated real embedding: %q", inputs)
	}
	other := prime
	other.TenantScope = "other"
	if _, err := s.embedQuestion(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	calls = len(inputs)
	mu.Unlock()
	if calls != 2 {
		t.Fatal("profile computation leaked across tenant fences")
	}
}

func TestSemanticEmbeddingFactLookupStillRetrievesAndReranks(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, service, store)
	prime := stage1TestInput("tenant-a", "第三级缓存的默认存活时长是多少？")
	o.semantic.profile(context.Background(), semanticTask{in: prime, value: []byte("third-layer-lifetime"), contentType: "application/json"})
	entries, err := store.Load(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	o.semantic.index.load(entries)
	embed, rank := service.calls()
	query := stage1TestInput("tenant-a", "请说明，按这项服务的设置，三级缓存的默认存活时长是多少？")
	result := o.LookupSemantic(context.Background(), query)
	if !result.Hit || result.Entry == nil || string(result.Entry.Value) != "third-layer-lifetime" {
		t.Fatalf("equivalent known fact failed its independent raw decision: %+v", result)
	}
	afterEmbed, afterRank := service.calls()
	if afterEmbed != embed || afterRank != rank+1 {
		t.Fatalf("embedding reuse changed independent raw-query reranking: %d/%d -> %d/%d", embed, rank, afterEmbed, afterRank)
	}
	search, narrow, _ := store.counts()
	if search+narrow == 0 {
		t.Fatal("embedding memo bypassed real store retrieval")
	}
	negative := stage1TestInput("tenant-a", "请说明，按这项服务的设置，第二级缓存的默认存活时长是多少？")
	if wrong := o.LookupSemantic(context.Background(), negative); wrong.Hit {
		t.Fatal("model normalization bypassed the raw layer fence")
	}
}

func TestSemanticEmbeddingFactStableOnlyLimitsAndObservation(t *testing.T) {
	var mu sync.Mutex
	var inputs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		inputs = append(inputs, body.Input)
		mu.Unlock()
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer server.Close()
	opts := SemanticOptions{QueryBudget: time.Second, Embedding: SemanticServiceOptions{Endpoint: server.URL, Model: "test", Timeout: time.Second}}
	var flights semanticEmbeddingFlights
	for _, pair := range [][2]string{
		{"第三级缓存当前配置的存活时间是多少？", "第三级缓存实际存活时间是多少？"},
		{"第三级缓存目前配置的有效期是多少？", "第三级缓存现在实际存活时间是多少？"},
		{"第三级缓存的有效期是多少？", "第三级缓存的最大有效期是多少？"},
		{"嵌入向量的维数是多少？", "嵌入向量的最大维数是多少？"},
		{"嵌入向量的维数是多少？", "嵌入向量的维数上限是多少？"},
	} {
		for _, question := range pair {
			if _, err := flights.run(context.Background(), opts, semanticEntry{Question: question}); err != nil {
				t.Fatal(err)
			}
		}
		mu.Lock()
		left, right := inputs[len(inputs)-2], inputs[len(inputs)-1]
		mu.Unlock()
		if left == right || semanticEmbeddingFlightKey(opts.Embedding, semanticEntry{Question: pair[0]}) == semanticEmbeddingFlightKey(opts.Embedding, semanticEntry{Question: pair[1]}) {
			t.Errorf("different configuration/observation/upper-bound semantics shared actual input/key: %q / %q -> %q / %q", pair[0], pair[1], left, right)
		}
	}
	for _, question := range []string{"第三级缓存当前有多少条记录？", "向量集合当前有多少条记录？", "重排接口一次实际接收多少条候选？"} {
		if _, err := flights.run(context.Background(), opts, semanticEntry{Question: question}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		actual := inputs[len(inputs)-1]
		mu.Unlock()
		if actual != semanticModelQuestion(question) {
			t.Errorf("runtime quantity was recast as configuration: %q -> %q", question, actual)
		}
	}
}

func TestSemanticEmbeddingFactRetainsDeploymentAndQuantityScope(t *testing.T) {
	var mu sync.Mutex
	var inputs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		inputs = append(inputs, body.Input)
		mu.Unlock()
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer server.Close()
	opts := SemanticOptions{QueryBudget: time.Second, Embedding: SemanticServiceOptions{Endpoint: server.URL, Model: "test", Timeout: time.Second}}
	var flights semanticEmbeddingFlights
	for _, pair := range [][2]string{
		{"进程内重排接口单次输入候选数量上限是多少？", "跨副本重排接口单次输入候选数量上限是多少？"},
		{"共享向量集合最大条目数是多少？", "本地向量集合最大条目数是多少？"},
		{"L3缓存每批最多保存多少条记录？", "L3缓存最多保存多少条记录？"},
		{"每次请求L3缓存最多保存多少条记录？", "L3缓存最多保存多少条记录？"},
		{"L3缓存每条记录最多写入多少个条目？", "L3缓存最多保留多少个条目？"},
	} {
		for _, question := range pair {
			if _, err := flights.run(context.Background(), opts, semanticEntry{Question: question}); err != nil {
				t.Fatal(err)
			}
		}
		mu.Lock()
		left, right := inputs[len(inputs)-2], inputs[len(inputs)-1]
		mu.Unlock()
		if left == right || semanticEmbeddingFlightKey(opts.Embedding, semanticEntry{Question: pair[0]}) == semanticEmbeddingFlightKey(opts.Embedding, semanticEntry{Question: pair[1]}) {
			t.Errorf("deployment or per-unit relationship disappeared from actual input/key: %q / %q -> %q / %q", pair[0], pair[1], left, right)
		}
		if left != semanticModelQuestion(pair[0]) {
			t.Errorf("unsupported deployment/per-unit relationship must retain original input: %q -> %q", pair[0], left)
		}
	}
}
