package cache

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestGenericSemanticLiteralGuardsAcrossDomains(t *testing.T) {
	tests := []struct {
		domain, anchor, paraphrase string
		conflicts                  []string
	}{
		{
			"finance",
			"请给出产品 FN-42 的年度费率，单位为百分比。",
			"能否说明产品 FN-42 的年费率是多少百分比？",
			[]string{
				"产品 FN-43 的年费率是多少百分比？",
				"产品 FN-42 的年费率是多少基点？",
				"产品 FN-42 的年费率不是按百分比表达吗？",
			},
		},
		{
			"operations",
			"能否确认链路 OP-17 的读超时要求为 350 毫秒？",
			"链路 OP-17 的读超时是否设在 350 毫秒？",
			[]string{
				"链路 OP-18 的读超时是否设在 350 毫秒？",
				"链路 OP-17 的读超时是否设在 351 毫秒？",
				"链路 OP-17 的读超时是否设在 350 秒？",
				"链路 OP-17 的读超时是否不设在 350 毫秒？",
			},
		},
		{
			"knowledge",
			"请给出月球样品 LK-005 的直径，单位为毫米。",
			"能不能报告月球样品 LK-005 的直径有多少毫米？",
			[]string{
				"月球样品 LK-006 的直径有多少毫米？",
				"月球样品 LK-005 的直径有多少厘米？",
				"月球样品 LK-005 的直径是否不会超过规定范围？",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.domain, func(t *testing.T) {
			source := semanticEntry{Question: tc.anchor, Slots: extractSlots(tc.anchor)}
			q := semanticEntry{Question: tc.paraphrase, Slots: extractSlots(tc.paraphrase)}
			if reason := semanticSlotMismatch(q.Slots, source.Slots); reason != semanticSlotMatch || semanticTargetMismatch(q, source) {
				t.Fatalf("paraphrase rejected: reason=%d, query=%v, source=%v, target=%v", reason, q.Slots, source.Slots, semanticTargetMismatch(q, source))
			}
			for _, text := range tc.conflicts {
				slots := extractSlots(text)
				if semanticSlotMismatch(slots, source.Slots) == semanticSlotMatch {
					t.Fatalf("conflict passed: %q, %v vs %v", text, slots, source.Slots)
				}
			}
		})
	}
}

func TestGenericEngineeringUnitsAndQuestionBoundaries(t *testing.T) {
	tests := map[string]string{
		"读请求内存上限是多少 GB？":  "gb",
		"高速缓存容量是几MB？":     "mb",
		"内存写入允许多少 bytes？": "byte",
		"缓冲区容量是多少字节？":     "byte",
		"已占用多少 tokens？":   "token",
		"达到几 QPS？":        "qps",
		"超过多少 RPS？":       "rps",
		"可以重试几次？":         "次",
		"最多能存几条呢？":        "条",
		"一共有几个？":          "个",
		"校准间隔有几个月？":       "month",
		"观测已过几年？":         "year",
		"监视器几乎每秒报告一次":     "",
		"这个几何模型有误差吗？":     "",
		"字段包含几GB_v2吗？":    "",
	}
	for question, want := range tests {
		if got := semanticRequestedUnit(question); got != want {
			t.Errorf("%q requested unit = %q, want %q", question, got, want)
		}
	}
	gb := extractSlots("内存上限多少 GB？")
	mb := extractSlots("内存上限多少 MB？")
	if semanticSlotMismatch(gb, mb) == semanticSlotMatch {
		t.Fatalf("different output units passed: %v vs %v", gb, mb)
	}
}

func TestFastAcceptRequiredRPCStallsOpenBreaker(t *testing.T) {
	for _, stage := range []string{"embedding", "redis_stack"} {
		t.Run(stage, func(t *testing.T) {
			embed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stage == "embedding" {
					// Consume the request before simulating a service that never replies.
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					<-r.Context().Done()
					return
				}
				_, _ = w.Write([]byte(semanticEmbeddingTestVector))
			}))
			defer embed.Close()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			opts := SemanticOptions{FastAcceptCosine: .95, QueryBudget: time.Second, SyncBudget: time.Second,
				Mode: "enforce", Embedding: SemanticServiceOptions{Endpoint: embed.URL, Timeout: 25 * time.Millisecond},
				VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack", Address: listener.Addr().String(),
					Collection: "stalled", SearchTimeout: 25 * time.Millisecond},
				vectorEpoch: 1, DenseCandidates: 1, Tuning: DefaultSemanticTuning()}
			opts.Tuning.Breaker = SemanticBreakerOptions{FailureThreshold: 2, Open: time.Minute}
			index, err := newRedisSemanticStore(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer index.client.Close()
			s := &semanticCache{opts: opts, store: index, sem: make(chan struct{}, opts.Tuning.MaxConcurrentQueries)}
			in := SemanticInput{Model: "m", NormalizedMessages: []byte(
				`[{"role":"user","content":"What is the memory limit?"}]`)}
			for range opts.Tuning.Breaker.FailureThreshold {
				if got := s.lookup(context.Background(), in); !got.TimedOut {
					t.Fatalf("required %s RPC did not report its own timeout: %+v", stage, got)
				}
			}
			if got := s.lookup(context.Background(), in); got.Reason != "stage2_admission_rejected" || s.skips.breakerOpen.Load() != 1 {
				t.Fatalf("required %s RPC stall did not open the breaker: %+v", stage, got)
			}
		})
	}
}

func TestGenericPolarityKeepsNegationInsideInterrogatives(t *testing.T) {
	for _, q := range []string{"能否批准这项请求", "是否启用报警", "能不能执行校准", "可不可以重启", "是否可以读到温度", "要不要确认结果"} {
		if got := negationValue(q); got != "false" {
			t.Errorf("%q polarity = %s", q, got)
		}
	}
	for _, q := range []string{"不会开始观测", "不能跳过校准", "不要启用警报", "仍未重启", "不启用返还", "是否不启用", "能不能不要自动调整"} {
		if got := negationValue(q); got != "true" {
			t.Errorf("%q polarity = %s", q, got)
		}
	}
}

func TestGenericFastAcceptChecksAllRetrievedDifferentAnswers(t *testing.T) {
	temp := 0.30
	opts := SemanticOptions{SingleTurnOnly: true, SkipTemporal: true, strictCompletion: true, MaxTemperature: &temp,
		MinCosine: 0.95, FastAcceptCosine: 0.95, MinLengthRatio: 0.80, MaxLengthRatio: 1.25,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
		Score:       SemanticScoreOptions{Threshold: 0.92, Margin: 0.08, minDense: 0.85}}
	entry := func(question string) semanticEntry {
		return semanticEntry{Question: question, taskContextFree: true, Slots: extractSlots(question),
			ModelScope: "model", PromptScope: "prompt", Value: []byte(engineeringAnswer)}
	}
	q := entry("能否说明雷达 RD-07 的脉冲持续多少毫秒？")
	best := entry("请告诉我雷达 RD-07 的脉冲时长是多少毫秒？")
	best.DenseScore = 0.98
	recheck := func(e semanticEntry) bool { return semanticTargetMismatch(q, e) }
	run := func(winner semanticEntry, others ...semanticEntry) bool {
		_, _, ok := semanticFastWinner(q, nil, []semanticCandidate{{entry: winner, semantic: winner.DenseScore}}, append([]semanticEntry{winner}, others...), opts, recheck)
		return ok
	}
	equivalent := best
	equivalent.DenseScore = 0.97
	if !run(best, equivalent) {
		t.Fatal("same answer incorrectly narrowed the margin")
	}
	competitor := equivalent
	competitor.DenseScore = 0.94 // Below the shortlist threshold, still within the dense margin.
	competitor.Value = []byte(strings.Replace(engineeringAnswer, "中文答案", "不同答案", 1))
	if run(best, competitor) {
		t.Fatal("different near answer bypassed reranking")
	}
	grey := best
	grey.DenseScore = 0.949
	if run(grey) {
		t.Fatal("gray candidate bypassed reranking")
	}
	for _, changed := range []semanticEntry{
		entry("请告诉我雷达 RD-08 的脉冲时长是多少毫秒？"),
		entry("请告诉我雷达 RD-07 的脉冲时长是多少分钟？"),
		entry("请告诉我雷达 RD-07 当前的脉冲时长是多少毫秒？"),
	} {
		changed.DenseScore = 1
		if run(changed) {
			t.Fatalf("incompatible candidate accepted: %s", changed.Question)
		}
	}
	foreign := best
	foreign.PromptScope = "other"
	if run(foreign) {
		t.Fatal("different system scope bypassed reranking")
	}
	foreign = best
	foreign.ModelScope = "other"
	if run(foreign) {
		t.Fatal("different model scope bypassed reranking")
	}
}

func TestRedisStackEmbeddingUsesRawDistinctQuestions(t *testing.T) {
	var inputs []string
	seen := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input string
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		seen <- body.Input
		_, _ = w.Write([]byte(semanticEmbeddingTestVector))
	}))
	defer server.Close()

	opts := SemanticOptions{QueryBudget: time.Second, TTL: time.Minute, ProfileQueueCapacity: 8,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
		Embedding:   SemanticServiceOptions{Endpoint: server.URL, Model: "test", Timeout: time.Second}}
	var flights semanticEmbeddingFlights
	for _, text := range []string{"请说明，温度 AL-11 的读数是多少摄氏度？", "能否提供温度 AL-11 的测量值，单位为摄氏度？",
		"请说明，温度 AL-11 的读数是多少摄氏度？"} {
		if _, err := flights.run(context.Background(), opts, semanticEntry{Question: text}); err != nil {
			t.Fatal(err)
		}
	}
	for len(seen) > 0 {
		inputs = append(inputs, <-seen)
	}
	if len(inputs) != 2 || inputs[0] != "请说明，温度 AL-11 的读数是多少摄氏度？" ||
		inputs[1] != "能否提供温度 AL-11 的测量值，单位为摄氏度？" {
		t.Fatalf("ONNX wire text or memo identity changed: %q", inputs)
	}
}

func TestGenericRedisPromptScopeIncludesInstructionsAndRoles(t *testing.T) {
	s := &semanticCache{opts: SemanticOptions{ContextWindowTokens: 5, VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"}}}
	entry := func(role, text string) semanticEntry {
		raw, err := json.Marshal([]map[string]string{{"role": role, "content": text}, {"role": "user", "content": "能否说明天线 RD-07 的增益？"}})
		if err != nil {
			t.Fatal(err)
		}
		return s.entryFrom(SemanticInput{Model: "m", NormalizedMessages: raw}, false)
	}
	filler := strings.Repeat("甲", 90)
	first := entry("system", filler+"遵循规则一"+filler)
	if sameSemanticFence(first, entry("system", filler+"遵循规则二"+filler)) {
		t.Fatal("different instructions outside the scoring window shared the scope")
	}
	if sameSemanticFence(first, entry("developer", filler+"遵循规则一"+filler)) {
		t.Fatal("different instruction roles shared the scope")
	}
}

func TestGenericDistinctNegatedPredicatesNeverReachRanking(t *testing.T) {
	q := semanticEntry{Question: "设施 NT-31 不应自动断电吗？"}
	e := semanticEntry{Question: "设施 NT-31 不应自动降温吗？", DenseScore: 1}
	q.Slots, e.Slots = extractSlots(q.Question), extractSlots(e.Question)
	if semanticSlotMismatch(q.Slots, e.Slots) != semanticSlotMatch {
		t.Fatal("fixture must isolate the predicate guard from the polarity bit")
	}
	opts := SemanticOptions{DenseCandidates: 1, SparseCandidates: 1, FusedCandidates: 1,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"}}
	candidates, tally := hybridCandidates(q, nil, []semanticEntry{e}, opts)
	if len(candidates) != 0 || tally[semanticReasonNegationConflict] != 1 {
		t.Fatalf("different negated predicates reached ranking: %v %v", candidates, tally)
	}
	if semanticNegatedPredicateMismatch("能否校准设施 NT-31", "设施 NT-31 是否可以校准") {
		t.Fatal("question particles were mistaken for negation")
	}
	if !semanticNegatedPredicateMismatch("未接通电源时是否校准？", "接通电源时是否校准？") {
		t.Fatal("negative condition was ignored")
	}
}

func TestGenericRerankTimeoutDoesNotOpenRetrievalBreaker(t *testing.T) {
	s := &semanticCache{opts: SemanticOptions{FastAcceptCosine: 0.95}}
	s.opts.Tuning.Breaker = SemanticBreakerOptions{FailureThreshold: 1, Open: time.Minute}
	result := s.lookupRerankFailure(context.Background(), context.DeadlineExceeded, "rerank")
	if !result.TimedOut || s.timeouts.Load() != 1 || s.breaker.state(time.Now()) != 0 {
		t.Fatalf("optional reranker timeout should be counted with retrieval still open: %+v", result)
	}
	s.lookupFailure(context.Background(), context.DeadlineExceeded, "embedding")
	if s.breaker.state(time.Now()) == 0 {
		t.Fatal("the required retrieval dependency no longer trips the breaker")
	}
}
