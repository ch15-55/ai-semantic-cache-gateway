package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSemanticAnswerEquivalenceTrimsOuterWhitespace(t *testing.T) {
	positive := semanticCandidate{entry: semanticEntry{Value: reuseShadowAnswer("REF-4B55F3785E47")}, logit: 2, denseScore: .93}
	negative := semanticCandidate{entry: semanticEntry{Value: reuseShadowAnswer("REF-4B55F3785E47 \t\n")}, logit: -2, denseScore: .91}
	q := semanticEntry{}
	if same, reason := newSemanticAnswerMatcher(positive.entry).equivalent(negative.entry); !same || reason != "decoded_text" {
		t.Fatalf("whitespace variants must be the same decoded answer: %t %s", same, reason)
	}
	rows := []semanticCandidate{positive, negative}
	representatives, omitted := deduplicateSemanticRerank(q, rows, nil)
	if len(representatives) != 1 || len(omitted) != 1 || representatives[0].logit != 2 || omitted[0].logit != -2 {
		t.Fatalf("answer group not deduplicated: %d results, %d omitted", len(representatives), len(omitted))
	}
	compatible := func(semanticEntry) bool { return false }
	for _, got := range []float64{
		semanticEquivalenceMargin(rows, q, SemanticScoreOptions{}, compatible),
		semanticEquivalenceMargin(representatives, q, SemanticScoreOptions{}, compatible, omitted...),
	} {
		if got != -1 {
			t.Fatalf("same-answer NO missed: margin=%v", got)
		}
	}
}

// These checks exercise the actual lookup, including ranking and replay gates.
// The numerical oracle is independent of the model's synthetic relevance score.
func TestSemanticAnswerEquivalenceLookup(t *testing.T) {
	question := "已知矩形的长为 3 厘米，宽为 4 厘米；请计算其面积，以平方厘米为单位。"
	for _, tc := range []struct {
		name, question, left, right string
		hit                         bool
	}{
		{"proved_number_presentation", question, "12平方厘米", "面积为12.0平方厘米。", true},
		{"actual_wrong_value", question, "12平方厘米", "面积为13平方厘米。", false},
		{"wrong_dimension", question, "12平方厘米", "周长为14厘米。", false},
		{"unproved_config_answer", "共享缓存的默认过期时间是多少？", "1800秒", "30分钟", false},
		{"mock_echo_remains_competitor", "共享缓存的默认过期时间是多少？", "[mock:a] 针对原问句的模拟回答", "[mock:b] 针对另一个问句的模拟回答", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/embed":
					_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0]}]}`))
				case "/rerank":
					var body struct{ Documents []string }
					if json.NewDecoder(r.Body).Decode(&body) != nil {
						t.Error("bad rerank request")
						http.Error(w, "bad request", 400)
						return
					}
					rows := make([]map[string]any, len(body.Documents))
					for i := range rows {
						rows[i] = map[string]any{"index": i, "relevance_score": 10 - float64(i)*.01}
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"results": rows})
				default:
					http.NotFound(w, r)
				}
			}))
			defer service.Close()
			o := newSemanticTestOrchestrator(t, service.URL, "enforce")
			o.semantic.opts.Score.Threshold = .92
			o.semantic.opts.Score.Margin = .08
			o.semantic.opts.RerankCandidates = 2
			input := semanticTestInput("test-equivalence", tc.question)
			q := semanticEntryFrom(input, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			store := newStage1FakeStore()
			for i, text := range []string{tc.left, tc.right} {
				e := q
				e.ID = fmt.Sprintf("candidate-%d", i)
				e.Vector = []float64{1, 0}
				e.Value = reuseShadowAnswer(text)
				e.ContentType = "application/json"
				e.ExpiresAt = time.Now().Add(time.Hour)
				store.put(e)
			}
			o.semantic.store = store
			o.semantic.warmIndex(context.Background())
			got := o.LookupSemantic(context.Background(), input)
			if got.Hit != tc.hit {
				t.Fatalf("hit=%v want=%v reason=%s score=%g margin=%g", got.Hit, tc.hit, got.Reason, got.Score, got.Margin)
			}
			if tc.hit && (got.Entry == nil || !bytes.Equal(got.Entry.Value, reuseShadowAnswer(tc.left)) || got.Margin < .08) {
				t.Fatal("verified reuse changed the original answer or lost its margin")
			}
			if !tc.hit && got.Reason != "low_margin" {
				t.Fatalf("negative bypassed the intended competing-answer path: %s", got.Reason)
			}
		})
	}
}

func answerEquivalenceEntries(t *testing.T) (semanticEntry, semanticEntry, semanticEntry) {
	t.Helper()
	in := semanticTestInput("test-equivalence", "已知矩形的长为 3 厘米，宽为 4 厘米；请计算其面积，以平方厘米为单位。")
	q := semanticEntryFrom(in, "kb-r1", 128)
	a, b := q, q
	a.Value, b.Value = reuseShadowAnswer("12平方厘米"), reuseShadowAnswer("面积为12.0平方厘米。")
	return q, a, b
}

func TestSemanticAnswerEquivalenceProofBoundaries(t *testing.T) {
	changes := map[string]func(*semanticEntry, *semanticEntry, *semanticEntry){
		"wrong_number":         func(q, a, b *semanticEntry) { b.Value = reuseShadowAnswer("面积为13平方厘米。") },
		"wrong_dimension":      func(q, a, b *semanticEntry) { b.Value = reuseShadowAnswer("周长为14厘米。") },
		"required_output_unit": func(q, a, b *semanticEntry) { b.Value = reuseShadowAnswer("面积为1200平方毫米。") },
		"unknown_answer_prose": func(q, a, b *semanticEntry) {
			b.Value = reuseShadowAnswer("面积为12平方厘米，但还有附加条件。")
		},
		"wrong_source_task":    func(q, a, b *semanticEntry) { b.Question = strings.ReplaceAll(b.Question, "4 厘米", "5 厘米") },
		"unconsumed_condition": func(q, a, b *semanticEntry) { q.Question += "另外还要扣除边框。" },
		"context_not_proved":   func(q, a, b *semanticEntry) { b.taskContextFree = false },
		"query_history":        func(q, a, b *semanticEntry) { q.Session = "prior condition" },
		"source_history":       func(q, a, b *semanticEntry) { b.Session = "prior condition" },
		"source_evidence":      func(q, a, b *semanticEntry) { b.Evidence = "other source" },
		"empty_scope":          func(q, a, b *semanticEntry) { q.TenantScope, a.TenantScope, b.TenantScope = "", "", "" },
		"tenant":               func(q, a, b *semanticEntry) { b.TenantScope += "x" },
		"model_scope":          func(q, a, b *semanticEntry) { b.ModelScope += "x" },
		"revision":             func(q, a, b *semanticEntry) { b.RevisionScope += "x" },
		"knowledge":            func(q, a, b *semanticEntry) { b.KnowledgeScope += "x" },
		"parameters":           func(q, a, b *semanticEntry) { b.ConstraintScope += "x" },
		"extra":                func(q, a, b *semanticEntry) { b.ExtraScope += "x" },
		"prompt":               func(q, a, b *semanticEntry) { b.PromptScope += "x" },
		"truncated_response": func(q, a, b *semanticEntry) {
			b.Value = bytes.ReplaceAll(b.Value, []byte(`"stop"`), []byte(`"length"`))
		},
		"different_response_model": func(q, a, b *semanticEntry) {
			var body map[string]any
			_ = json.Unmarshal(b.Value, &body)
			body["model"] = "different-model"
			b.Value, _ = json.Marshal(body)
		},
		"literal_output_contract": func(q, a, b *semanticEntry) {
			q.Question += "只输出“面积为 N 平方厘米。”"
		},
		"unknown_configuration_truth": func(q, a, b *semanticEntry) {
			q.Question, a.Question, b.Question = "缓存过期时间是多少？", "缓存过期时间是多少？", "缓存过期时间是多少？"
			a.Value, b.Value = reuseShadowAnswer("1800秒"), reuseShadowAnswer("30分钟")
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			q, a, b := answerEquivalenceEntries(t)
			change(&q, &a, &b)
			if equivalent, basis := newSemanticAnswerMatcher(a, q).equivalent(b); equivalent {
				t.Fatalf("unproved answer equivalence accepted via %s", basis)
			}
		})
	}
}

func TestSemanticAnswerEquivalenceUnicode(t *testing.T) {
	response := func(content string) []byte {
		return semanticIdentityTestResponse(`[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":` + content + `}}]`)
	}
	for _, tc := range []struct {
		name, left, right string
		same              bool
	}{
		{"ascii_escape", `"A"`, `"\u0041"`, true},
		{"chinese_escape", `"答案"`, `"\u7b54\u6848"`, true},
		{"surrogate_pair", `"😀"`, `"\ud83d\ude00"`, true},
		{"escaped_backslash", `"\\u0041"`, `"A"`, false},
		{"isolated_high", `"�"`, `"\ud800"`, false},
		{"isolated_low", `"�"`, `"\udfff"`, false},
		{"wrong_pair", `"�A"`, `"\ud800\u0041"`, false},
		{"different_actual_text", `"缓存1800秒"`, `"缓存3600秒"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := semanticEntry{Value: response(tc.left)}, semanticEntry{Value: response(tc.right)}
			equivalent, _ := newSemanticAnswerMatcher(a).equivalent(b)
			if equivalent != tc.same {
				t.Fatalf("equivalence=%v want=%v", equivalent, tc.same)
			}
		})
	}
}

func TestSemanticAnswerEquivalenceKeepsRealCompetitorAndScoreGates(t *testing.T) {
	q, a, b := answerEquivalenceEntries(t)
	a.ID, b.ID = "winner", "equivalent"
	rival := b
	rival.ID, rival.Value = "wrong", reuseShadowAnswer("13平方厘米")
	candidates := []semanticCandidate{{entry: a, semantic: .99, rerank: .99}, {entry: b, semantic: .98, rerank: .99}, {entry: rival, semantic: .98, rerank: .98}}
	finalizeCandidates(candidates)
	if semanticAnswerCompetitor(candidates, q) != 2 {
		t.Fatal("a true wrong-answer rival was removed")
	}
	opts := SemanticScoreOptions{Threshold: .92, Margin: .08}
	if semanticDecisionReason(candidates[0], semanticMargin(candidates, q), opts, false) != "low_margin" {
		t.Fatal("wrong-answer competition was bypassed")
	}
	if semanticReuseMargin(candidates[:1], candidates[1:], q) >= .08 {
		t.Fatal("unranked competitor upper bound disappeared")
	}
	candidates = candidates[:2]
	if semanticMargin(candidates, q) < .08 {
		t.Fatal("verified equivalent still competes")
	}
	if semanticDecisionReason(semanticCandidate{semantic: .91, rerank: .99}, semanticMargin(candidates, q), opts, false) != "low_score" {
		t.Fatal("equivalence bypassed absolute relevance")
	}
	if semanticDecisionReason(candidates[0], semanticMargin(candidates, q), opts, true) != "target_mismatch" {
		t.Fatal("equivalence bypassed target consistency")
	}
	audit := semanticMarginAudit(q, candidates)
	rows := audit["top_two"].([]map[string]any)
	if rows[1]["answer_equivalence_basis"] != "verified_rectangle" || rows[1]["answer_equivalent_to_top1"] != true {
		t.Fatal("audit and actual margin disagree")
	}
}

func TestSemanticAnswerEquivalenceArithmeticMatrix(t *testing.T) {
	// Integer products and altered values are generated independently of the
	// production rational-number parser, using deterministic bounded inputs.
	for a := 2; a <= 9; a++ {
		for b := 3; b <= 7; b++ {
			question := fmt.Sprintf("已知矩形的长为 %d 厘米，宽为 %d 厘米；请计算其面积，以平方厘米为单位。", a, b)
			q := semanticEntryFrom(semanticTestInput("test-matrix", question), "kb-r1", 128)
			left, right := q, q
			left.Value = reuseShadowAnswer(fmt.Sprintf("%d平方厘米", a*b))
			right.Value = reuseShadowAnswer(fmt.Sprintf("面积为%d.0平方厘米。", a*b))
			if same, _ := newSemanticAnswerMatcher(left, q).equivalent(right); !same {
				t.Fatalf("equivalent product rejected: %d * %d", a, b)
			}
			right.Value = reuseShadowAnswer(fmt.Sprintf("面积为%d平方厘米。", a*b+1))
			if same, _ := newSemanticAnswerMatcher(left, q).equivalent(right); same {
				t.Fatalf("wrong product accepted: %d * %d", a, b)
			}
		}
	}
}
