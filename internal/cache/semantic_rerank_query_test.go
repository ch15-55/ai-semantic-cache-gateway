package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestSemanticRerankQueryPreservesConstraints(t *testing.T) {
	tests := []struct{ raw, want string }{
		{"我想了解一下：失败 5 次后不再重试吗？请简洁作答。", "失败 5 次后不再重试吗？请简洁作答。"},
		{"请问: /v1/chat/completions 支持 v2 吗？", "/v1/chat/completions 支持 v2 吗？"},
		{"请问: 告警标题为错误：超时吗？", "告警标题为错误：超时吗？"},
		{"有个问题想请教：我想了解：账号是 acme 吗？", "账号是 acme 吗？"},
		{"请解释一下：SDK 1.8.0 受支持吗？", "请解释一下：SDK 1.8.0 受支持吗？"},
		{"请直接回答：100 元能退款吗？", "请直接回答：100 元能退款吗？"},
		{"希望得到明确回答：L3 是 shadow 吗？", "希望得到明确回答：L3 是 shadow 吗？"},
		{"请问一下能退款吗？", "请问一下能退款吗？"},
		{"请问：", "请问："},
		{"请问：\"请简洁作答\"是什么意思？", "请问：\"请简洁作答\"是什么意思？"},
		{"请问：`POST` 合法吗？", "请问：`POST` 合法吗？"},
		{"请问：《接口手册》正确吗？", "请问：《接口手册》正确吗？"},
		{"请问：『L3』是什么意思？", "请问：『L3』是什么意思？"},
		{"请问：第一行\n第二行", "请问：第一行\n第二行"},
		{"日志内容请问：5 次", "日志内容请问：5 次"},
		{"请依据已有知识回答：能退款吗？", "请依据已有知识回答：能退款吗？"},
		{"请查一下索引 RC075服务的缓存保留时长是多少小时？", "索引 RC075服务的缓存保留时长是多少小时？"},
		{"能否说明索引 RC075服务的缓存保留时长是多少小时？", "索引 RC075服务的缓存保留时长是多少小时？"},
		{"想查询索引 RC075服务的缓存保留时长，单位为小时。", "想查询索引 RC075服务的缓存保留时长，单位为小时。"},
		{"系统不会关闭，没记错吧？", "系统不会关闭，对吗？"},
		{"如果索引未接通，缓存保留时长是多少小时，是否属实？", "如果索引未接通，缓存保留时长是多少小时，是否属实？"},
	}
	for _, tt := range tests {
		if got := semanticRerankQuery(tt.raw); got != tt.want {
			t.Errorf("query %q: got %q, want %q", tt.raw, got, tt.want)
		}
		if got := semanticRerankQuery(tt.want); got != tt.want {
			t.Errorf("not idempotent: %q -> %q", tt.want, got)
		}
	}
}

func TestSemanticRerankQueryMemoUsesActualModelInput(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Query     string   `json:"query"`
			Documents []string `json:"documents"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Query != "question 请简洁作答。" || len(body.Documents) != 2 || body.Documents[0] != "first\nevidence" {
			t.Errorf("altered model inputs: %+v", body)
		}
		calls.Add(1)
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":3},{"index":1,"relevance_score":2}]}`))
	}))
	defer server.Close()
	s := &semanticCache{opts: rerankMemoTestOptions(server)}
	for _, question := range []string{"请问：question 请简洁作答。", "我想了解：question 请简洁作答。"} {
		candidates := rerankMemoTestCandidates()
		if err := s.timedRerank(context.Background(), question, candidates); err != nil {
			t.Fatal(err)
		}
		if candidates[0].entry.Question != "first" || candidates[0].rerank != rerankProbability(3) {
			t.Fatalf("candidate changed or scores missing: %+v", candidates[0])
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("exact normalized inputs were not reused: %d", calls.Load())
	}
}

func TestSemanticRerankMemoCoalescesOnlyEquivalentCourtesyInputs(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Documents []string
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Documents) != 1 {
			t.Errorf("invalid rerank body: %+v %v", body, err)
		}
		calls.Add(1)
		_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":3}]}`))
	}))
	defer server.Close()
	s := &semanticCache{opts: rerankMemoTestOptions(server)}
	const query = "索引 RC075 的缓存保留时长是多少小时？"
	for _, tc := range []struct{ prefix, document string }{
		{"请查一下", "索引 RC075 的缓存存 24 小时，没记错吧？"},
		{"能否说明", "索引 RC075 的缓存存 24 小时，是否属实？"},
		{"请核对", "索引 RC075 的缓存存 48 小时，对吗？"},
	} {
		candidates := []semanticCandidate{{entry: semanticEntry{Question: tc.document}}}
		if err := s.timedRerank(context.Background(), tc.prefix+query, candidates); err != nil || candidates[0].logit != 3 {
			t.Fatalf("missing score for %q: %v", tc.document, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one shared model computation and one different fact: %d", calls.Load())
	}
}
