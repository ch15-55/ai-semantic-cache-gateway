package cache

import (
	"context"
	"errors"
	"io"
	"maas-smart-gateway/internal/cache/legacyguard"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func rootfixSemanticOptions() SemanticOptions {
	temperature := 0.30
	return SemanticOptions{
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
		MinCosine:   .78, FastAcceptCosine: .95, MinLengthRatio: .55, MaxLengthRatio: 1.65,
		strictCompletion: true, SingleTurnOnly: true, SkipTemporal: true, MaxTemperature: &temperature,
		DenseCandidates: 4, SparseCandidates: 4, FusedCandidates: 4,
		Score: SemanticScoreOptions{Question: 1, Threshold: .92, Margin: .08, minDense: .78},
	}
}

func rootfixCandidatePair(query, source string) (semanticEntry, semanticEntry) {
	entry := func(question string) semanticEntry {
		return semanticEntry{
			Question: question, Slots: extractSlots(question), taskContextFree: true,
			DenseScore: .99, Value: []byte(engineeringAnswer),
		}
	}
	return entry(query), entry(source)
}

func TestSemanticConfirmationTailsKeepAssertionPolarity(t *testing.T) {
	const anchor = "熔断器连续失败 5 次后会打开，对吗？"
	for _, tail := range []string{"没错吧？", "没记错吧？", "我没记错吧？", "没记错的话？", "对不对？", "是否属实？", "确认一下？", "请问属实吗？"} {
		q, e := rootfixCandidatePair("熔断器连续失败 5 次后会打开，"+tail, anchor)
		candidates, _ := hybridCandidates(q, nil, []semanticEntry{e}, rootfixSemanticOptions())
		if len(candidates) != 1 || semanticTargetMismatch(q, e) {
			t.Errorf("confirmation %q rejected: %v vs %v", tail, q.Slots, e.Slots)
		}
	}
	for _, pair := range [][2]string{
		{"配置没错，对吗？", "配置有错，对吗？"},
		{"配置没错吧？", "配置有错吧？"},
		{"熔断器不会打开，没记错吧？", "熔断器会打开，没记错吧？"},
		{"校准不能出错，是否属实？", "校准能出错，是否属实？"},
	} {
		left, right := extractSlots(pair[0]), extractSlots(pair[1])
		if left[string(slotNegation)] != "true" || right[string(slotNegation)] != "false" ||
			semanticSlotMismatch(left, right) != semanticSlotNegationConflict {
			t.Errorf("assertion polarity lost: %q %v vs %v", pair, left, right)
		}
	}
}

func TestSemanticRedisNegatedParaphrasesAndHardConflicts(t *testing.T) {
	opts := rootfixSemanticOptions()
	for _, pair := range [][2]string{
		{"我记得SLA 没达标每天赔 1000 元，没记错吧？", "SLA 没达标每天赔 1000 元，对吗？"},
		{"借问一句，shadow 模式不会改变返回给用户的结果，是否属实？", "shadow 模式不会改变返回给用户的结果，对吗？"},
		{"未命中的请求会被写进知识库，请问属实吗？", "未命中的请求会被写进知识库，对吗？"},
		{"当所有实例都不可用时，允许降级到轮询，对吧？", "所有实例都不可用时允许降级到轮询，对吗？"},
		{"敏感内容禁止被缓存，是吗？", "敏感内容不可以被缓存，对吗？"},
	} {
		q, e := rootfixCandidatePair(pair[0], pair[1])
		candidates, _ := hybridCandidates(q, nil, []semanticEntry{e}, opts)
		if semanticNegatedPredicateMismatch(q.Question, e.Question) || len(candidates) != 1 || semanticTargetMismatch(q, e) {
			t.Errorf("equivalent pair rejected: %q, query=%v, seed=%v, targetMismatch=%v", pair, q.Slots, e.Slots, semanticTargetMismatch(q, e))
		}
	}
	for _, pair := range [][2]string{
		{"未接通电源时是否校准？", "接通电源时是否校准？"},
		{"设备允许自动复位，对吗？", "设备禁止自动复位，对吗？"},
		{"未命中的请求不会写入知识库，对吗？", "未命中的请求会写入知识库，没记错吧？"},
		{"设备禁止自动复位，对吗？", "设备禁止自动调温，没错吧？"},
		{"该地区不会开放网吧？", "该地区不会开放网？"},
		{"设备禁止访问网吧？", "设备禁止访问网？"},
		{"当所有实例都不可用时禁止降级到轮询", "当所有实例都不可用时禁止降级到随机路由"},
		{"当所有实例都不可用时禁止降级到轮询", "当仅一个实例不可用时禁止降级到轮询"},
	} {
		for range 2 {
			q, e := rootfixCandidatePair(pair[0], pair[1])
			candidates, _ := hybridCandidates(q, nil, []semanticEntry{e}, opts)
			if !semanticNegatedPredicateMismatch(q.Question, e.Question) || len(candidates) != 0 {
				t.Errorf("different negative predicates passed: %q", pair)
			}
			pair[0], pair[1] = pair[1], pair[0]
		}
	}
	for _, pair := range [][2]string{
		{"敏感内容禁止被缓存，是吗？", "敏感内容不可以被缓存，对吗？"},
		{"麻烦看下，流式响应会被完整缓存下来，对吗？", "流式响应会被完整缓存下来，对吗？"},
	} {
		q, e := rootfixCandidatePair(pair[0], pair[1])
		candidates, _ := hybridCandidates(q, nil, []semanticEntry{e}, opts)
		if len(candidates) != 1 {
			t.Fatalf("reranker did not get the broader candidate: %q", pair)
		}
		if _, _, ok := semanticFastWinner(q, nil, candidates, []semanticEntry{e}, opts, func(e semanticEntry) bool {
			return semanticTargetMismatch(q, e)
		}); ok {
			t.Errorf("cosine-only path bypassed its stricter predicate or length gate: %q", pair)
		}
	}
}

func TestSemanticOutputFormatAndByteCapacityGuards(t *testing.T) {
	for _, tc := range []struct{ source, query, changed string }{
		{"模型量化格式是 f16，对吗？", "请问，模型量化格式是 f16，是否属实？", "模型量化格式是 int8，没错吧？"},
		{"L2 缓存容量上限是 512 兆字节，对吗？", "L2 缓存容量上限是 512 MB，没记错吧？", "L2 缓存容量上限是 1024 兆字节，对吗？"},
	} {
		q, e := rootfixCandidatePair(tc.query, tc.source)
		bad := extractSlots(tc.changed)
		for _, slots := range []map[string]string{q.Slots, e.Slots} {
			if slots[string(slotTaskRelation)] == "?" || slots[string(slotFact)] == "?" {
				t.Fatalf("concrete claim became ambiguous: %v", slots)
			}
		}
		if semanticSlotMismatch(q.Slots, e.Slots) != semanticSlotMatch || semanticTargetMismatch(q, e) {
			t.Errorf("incompatible paraphrase %q: %v vs %v", tc.query, q.Slots, e.Slots)
		}
		if semanticSlotMismatch(bad, e.Slots) == semanticSlotMatch {
			t.Errorf("changed fact passed: %q", tc.changed)
		}
	}
	for alias, unit := range map[string]string{"千字节": "kb", "兆字节": "mb", "吉字节": "gb", "太字节": "tb"} {
		text := "L2 缓存容量上限是 512 " + alias + "，对吗？"
		e := semanticEntry{Question: text, Slots: map[string]string{"cache_layer": "l2", "quantity": "512", "negation": "false", "question_fact": "?"}}
		slots := semanticEntryQuestionFactSlots(e)
		if slots[string(slotUnit)] != unit || slots[string(slotFact)] != "cache/l2/byte_capacity" || slots[string(slotQuantity)] != "512" {
			t.Errorf("capacity unit or old profile migration failed: %q: %v", alias, slots)
		}
		if got := semanticRequestedUnit("L2 缓存上限是多少" + alias + "？"); got != unit {
			t.Errorf("requested unit %q = %q", alias, got)
		}
	}
	ascii := semanticEntry{Question: "L2 缓存容量上限是 512MB，对吗？", Slots: map[string]string{"cache_layer": "l2", "model": "512mb", "negation": "false"}}
	if slots := semanticEntryQuestionFactSlots(ascii); slots[string(slotQuantity)] != "512" || slots[string(slotUnit)] != "mb" || slots[string(slotModel)] != "" {
		t.Fatalf("legacy compact storage value was not reprojected: %v", slots)
	}
	if got := semanticQuestionFactValue("L2 缓存的容量上限是多少？"); got != "?" {
		t.Errorf("capacity without a unit or value lost ambiguity: %q", got)
	}
	if legacyguard.SplitOutput("日志格式是 JSON，对吗？").Present {
		t.Fatal("a storage format became a response contract")
	}
	for _, question := range []string{"计算面积，按自定义格式答复。", "计算面积，格式如下。", "计算面积，以专有格式显示。", "计算面积，输出格式要求保留九位。"} {
		if c := legacyguard.SplitOutput(question); !c.Present || c.Valid {
			t.Errorf("unknown explicit output contract was accepted: %q", question)
		}
	}
}

func TestSemanticRootfixReasonAndClaimAliases(t *testing.T) {
	q, e := rootfixCandidatePair("流式响应会被整体写入缓存，确认一下？", "流式响应会被完整缓存下来，对吗？")
	if semanticSlotMismatch(q.Slots, e.Slots) != semanticSlotMatch || semanticTargetMismatch(q, e) {
		t.Fatal("整体 should preserve the complete-stream claim")
	}
	if !semanticTargetMismatch(semanticEntry{Question: "流式响应会被部分缓存下来，对吗？"}, e) {
		t.Fatal("partial stream should stay distinct")
	}
	if semanticClaimMismatch("归属团队是平台组", "由平台组负责") || !semanticClaimMismatch("归属团队是平台组", "由调度组负责") {
		t.Fatal("owner team alias lost its value check")
	}
	e.DenseScore = .50
	_, tally := hybridCandidates(q, nil, []semanticEntry{e}, rootfixSemanticOptions())
	if got := dominantRejectReason(tally); got != semanticReasonLowScore {
		t.Fatalf("filtered candidates reported %s", semanticReasonNames[got])
	}
	tally[semanticReasonMissingSlot]++
	if got := dominantRejectReason(tally); got != semanticReasonMissingSlot {
		t.Fatalf("slot violation was masked by %s", semanticReasonNames[got])
	}
}

func TestSemanticRerankRPCBreakerLeavesFastAcceptAvailable(t *testing.T) {
	var calls atomic.Int32
	ranker := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer ranker.Close()
	service := newStage1CountingService(t)
	defer service.Close()
	o := newStage1TestCache(t, service, newStage1FakeStore())
	s := o.semantic
	rankOpts := rootfixSemanticOptions()
	s.opts.FastAcceptCosine, s.opts.MinCosine = rankOpts.FastAcceptCosine, rankOpts.MinCosine
	s.opts.strictCompletion, s.opts.SingleTurnOnly, s.opts.SkipTemporal = true, true, true
	s.opts.MaxTemperature = rankOpts.MaxTemperature
	s.opts.MinLengthRatio, s.opts.MaxLengthRatio = rankOpts.MinLengthRatio, rankOpts.MaxLengthRatio
	s.opts.VectorStore.Driver = "redis_stack"
	s.opts.Reranker.Endpoint, s.opts.Reranker.Timeout = ranker.URL, 30*time.Millisecond
	s.opts.Reranker.MinRPCBudget = 10 * time.Millisecond
	s.opts.Tuning.Breaker = SemanticBreakerOptions{FailureThreshold: 2, Open: time.Minute}
	documents := []semanticCandidate{{entry: semanticEntry{Question: "document"}}}
	short, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := s.timedRerank(short, "no time to dispatch", documents); !isSemanticTimeout(err) {
		t.Fatalf("missing pre-RPC budget rejection: %v", err)
	}
	for i, query := range []string{"first", "second"} {
		if err := s.timedRerank(context.Background(), query, documents); !isSemanticTimeout(err) {
			t.Fatalf("real timeout %d did not reach the worker: %v", i, err)
		}
		if wantOpen := i == 1; o.SemanticRerankAvailable() == wantOpen {
			t.Fatalf("breaker voted incorrectly at RPC %d", i)
		}
	}
	err := s.timedRerank(context.Background(), "third", documents)
	result := s.lookupRerankFailure(context.Background(), err, "candidates")
	if !errors.Is(err, errSemanticRerankBreakerOpen) || result.Reason != "reranker_breaker_open" || calls.Load() != 2 {
		t.Fatalf("open reranker breaker didn't skip: result=%+v err=%v calls=%d", result, err, calls.Load())
	}
	const question = "模型量化格式是 f16，对吗？"
	input := stage1TestInput("tenant-a", question)
	temperature := 0.0
	input.Parameters.Temperature = &temperature
	entry := s.entryFrom(input, false)
	entry.ID = semanticID(entry)
	entry.Vector, entry.Value = []float64{1, 0, 0}, []byte(engineeringAnswer)
	entry.ExpiresAt = time.Now().Add(time.Hour)
	s.store.(*stage1FakeStore).put(entry)
	s.index.load([]semanticEntry{entry})
	if hit := s.lookup(context.Background(), input); !hit.Hit {
		t.Fatalf("open reranker breaker stopped high-cosine lookup: %+v", hit)
	}
	stats := o.Stats().Semantic
	if stats.BreakerState != 0 || !stats.RerankBreakerOpen || stats.RerankRPCTimeouts != 2 || stats.Skips.RerankBreakerOpen != 1 || calls.Load() != 2 {
		t.Fatalf("breaker stats or RPC count incorrect: %+v calls=%d", stats.Skips, calls.Load())
	}
}

func TestSemanticRerankCanceledNativeBatchQuarantinesRedisRerankOnly(t *testing.T) {
	var calls atomic.Int32
	started, releaseNative := make(chan struct{}), make(chan struct{})
	ranker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-releaseNative
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":8}]}`))
	}))
	defer ranker.Close()
	defer close(releaseNative)
	s := &semanticCache{
		store: &redisSemanticStore{}, sem: make(chan struct{}, 1), vectorSem: make(chan struct{}, 1),
		rerankSlots: make(chan struct{}, 1), rerankQueue: make(chan struct{}, 1),
		opts: SemanticOptions{
			ProfileQueueCapacity: 16, QueryBudget: time.Second,
			Tuning:   SemanticTuningOptions{AcquireTimeout: 100 * time.Millisecond, Breaker: SemanticBreakerOptions{FailureThreshold: 2, Open: time.Minute}},
			Reranker: SemanticServiceOptions{Endpoint: ranker.URL, Timeout: time.Second},
		},
	}
	candidates := func() []semanticCandidate {
		return []semanticCandidate{{entry: semanticEntry{Question: "document"}}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.timedRerank(ctx, "canceled after dispatch", candidates()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("rerank did not dispatch")
	}
	if len(s.sem) != 0 || len(s.rerankSlots) != 1 {
		t.Fatal("Redis reranking did not own only the document slot")
	}
	embedDone, err := s.embeddingDependencyAdmission()(context.Background())
	if err != nil {
		t.Fatalf("embedding blocked by reranking: %v", err)
	}
	searchDone, err := s.vectorSearchAdmission()(context.Background())
	if err != nil {
		embedDone()
		t.Fatalf("Redis search blocked by embedding and reranking: %v", err)
	}
	searchDone()
	embedDone()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("rerank cancellation: %v", err)
	}
	waitSemanticFlightTest(t, func() bool { return s.rerankBreaker.blocked(time.Now()) && len(s.rerankSlots) == 0 })
	s.rerankBreaker.reset()
	for range 8 {
		if err := s.timedRerank(context.Background(), "would overrun the backend", candidates()); !errors.Is(err, errSemanticRerankBreakerOpen) {
			t.Fatalf("native work lease leaked through after cancellation/reset: %v", err)
		}
	}
	if calls.Load() != 1 || len(s.rerankSlots) != 0 || len(s.rerankQueue) != 0 {
		t.Fatalf("native RPCs=%d slots=%d queue=%d", calls.Load(), len(s.rerankSlots), len(s.rerankQueue))
	}
}

func TestSemanticRerankBreakerAdmitsOneRecoveryProbe(t *testing.T) {
	var breaker semanticRerankBreaker
	now := time.Now()
	opts := SemanticBreakerOptions{FailureThreshold: 1, Open: time.Second}
	generation, probe, err := breaker.begin(now)
	if err != nil || probe {
		t.Fatalf("new breaker was not closed: probe=%v err=%v", probe, err)
	}
	breaker.finish(generation, probe, 100*time.Millisecond, opts, now, context.Background(), context.DeadlineExceeded)
	later := now.Add(time.Minute)
	generation, probe, err = breaker.begin(later)
	if err != nil || !probe {
		t.Fatalf("cooled breaker did not admit a probe: probe=%v err=%v", probe, err)
	}
	if _, _, err := breaker.begin(later); !errors.Is(err, errSemanticRerankBreakerOpen) {
		t.Fatalf("a second probe was permitted: %v", err)
	}
	breaker.finish(generation, probe, 100*time.Millisecond, opts, later, context.Background(), nil)
	if _, probe, err := breaker.begin(later); probe || err != nil {
		t.Fatalf("successful probe did not reopen capacity: probe=%v err=%v", probe, err)
	}
}

func TestSemanticRerankDrainWindowDoesNotEscalateBeforeFailureThreshold(t *testing.T) {
	var breaker semanticRerankBreaker
	opts := SemanticBreakerOptions{FailureThreshold: 3, Open: 1500 * time.Millisecond}
	const drain = 300 * time.Millisecond
	now := time.Now()
	for i := range opts.FailureThreshold {
		generation, probe, err := breaker.begin(now)
		if err != nil || probe {
			t.Fatalf("short drain opened the health circuit at RPC %d: probe=%v err=%v", i, probe, err)
		}
		breaker.finish(generation, probe, drain, opts, now, context.Background(), context.DeadlineExceeded)
		if !breaker.blocked(now.Add(drain / 2)) {
			t.Fatal("timed-out native batch reentered before draining")
		}
		now = now.Add(drain)
	}
	if !breaker.blocked(now) {
		t.Fatal("the third failure should open the full breaker")
	}
	if _, probe, err := breaker.begin(now.Add(opts.Open)); err != nil || !probe {
		t.Fatalf("completed breaker cooldown should admit one probe: probe=%v err=%v", probe, err)
	}
}

func TestSemanticRerankPreRPCBudgetIsObservableWithoutVoting(t *testing.T) {
	s := &semanticCache{}
	result := s.lookupRerankFailure(context.Background(), errSemanticRerankBudget, "candidates")
	if !result.TimedOut || s.skips.rerankPreRPCBudget.Load() != 1 {
		t.Fatalf("pre-RPC rejection was not recorded: %+v", result)
	}
	if blocked, timeouts := s.rerankBreaker.snapshot(time.Now()); blocked || timeouts != 0 {
		t.Fatalf("an unstarted RPC affected the breaker: blocked=%v rpc_timeouts=%d", blocked, timeouts)
	}
}

func TestSemanticRedisSpeculationUsesSpareRerankCapacity(t *testing.T) {
	s := &semanticCache{store: &redisSemanticStore{}, sem: make(chan struct{}, 1), rerankSem: make(chan struct{}, 2)}
	admission := s.speculativeDependencyAdmission()
	release, err := admission(context.Background())
	if err != nil || len(s.rerankSem) != 1 || len(s.sem) != 0 {
		t.Fatalf("optional rerank uses the wrong capacity: %v", err)
	}
	defer release()
	if _, err := admission(context.Background()); !errors.Is(err, errSemanticDependencyBusy) || len(s.rerankSem) != 1 {
		t.Fatalf("optional rerank exceeded its share: %v", err)
	}
}

func TestSemanticOverloadBudgetReachesRerankMemoWorker(t *testing.T) {
	var calls atomic.Int32
	ranker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":8}]}`))
	}))
	defer ranker.Close()
	s := &semanticCache{
		store: &redisSemanticStore{}, rerankSlots: make(chan struct{}, 1), rerankQueue: make(chan struct{}, 1),
		opts: SemanticOptions{
			QueryBudget: 60 * time.Millisecond, SyncBudget: 80 * time.Millisecond,
			ProfileQueueCapacity: 4, TTL: time.Hour,
			Reranker: SemanticServiceOptions{Endpoint: ranker.URL, Model: "fixture", Timeout: 70 * time.Millisecond,
				MinRPCBudget: 20 * time.Millisecond, MaxConcurrentDocuments: 1},
		},
	}
	docs := []semanticCandidate{{entry: semanticEntry{Question: "doc"}}}
	s.rerankSlots <- struct{}{}
	if err := s.timedRerank(context.Background(), "base", docs); !errors.Is(err, errSemanticRerankBudget) {
		t.Fatalf("normal budget should reject without an RPC, got %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("RPC ran while documents were blocked")
	}

	query, syncBudget := s.opts.lookupRequestBudgets(SemanticInput{
		QueryBudget: 500 * time.Millisecond, SyncBudget: 550 * time.Millisecond,
	})
	if query != 500*time.Millisecond || syncBudget != 550*time.Millisecond {
		t.Fatalf("wrong overload budgets %v/%v", query, syncBudget)
	}
	ctx, cancel := context.WithTimeout(context.Background(), syncBudget)
	defer cancel()
	ctx = context.WithValue(ctx, semanticQueryBudgetKey{}, query)
	ctx, cancelQuery := bindSyncBudget(ctx, query)
	defer cancelQuery()
	done := make(chan error, 1)
	go func() { done <- s.timedRerank(ctx, "overload", docs) }()
	// Keep a real queued worker past the ordinary deadline.
	waitSemanticFlightTest(t, func() bool { return len(s.rerankQueue) == 1 })
	time.Sleep(s.opts.QueryBudget)
	<-s.rerankSlots
	if err := <-done; err != nil || calls.Load() != 1 {
		t.Fatalf("extended worker should dispatch one RPC after ordinary budget, calls=%d err=%v", calls.Load(), err)
	}
	if s.opts.QueryBudget != 60*time.Millisecond || s.opts.Reranker.Timeout != 70*time.Millisecond {
		t.Fatal("per-request budget changed shared options")
	}
}
