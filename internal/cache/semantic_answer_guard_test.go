package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"maas-smart-gateway/internal/cache/taskast"

	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

type answerGuardCounterexample struct{ SourceQuestion, TargetQuestion, BadAnswer, GoldAnswer string }

func TestSemanticAnswerGuardExplicitIntegerOutput(t *testing.T) {
	opts := SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	for _, question := range []string{
		"请计算整数1000000000000与700000000000的和，只返回精确整数结果。",
		"计算这两个数的差。仅输出一个整数，不要解释。",
	} {
		q := semanticEntry{Question: question, taskContextFree: true}
		for _, answer := range []string{"已完成计算。", question, "答案是1700000000000", "1700000000000\n这是计算结果。", "1.5"} {
			e := q
			e.Value = reuseShadowAnswer(answer)
			if result := semanticCheckAnswer(q, e, opts); result.Allowed || result.Reason != "answer_output_contract" {
				t.Fatalf("explicit integer output admitted %q: %+v", answer, result)
			}
		}
		e := q
		e.Value = reuseShadowAnswer("1700000000000")
		if result := semanticCheckAnswer(q, e, opts); !result.Allowed || result.MathVerified || result.Reason != "schema_only" {
			t.Fatalf("legitimate integer format for %q was rejected or claimed fact-proved: %+v", question, result)
		}
	}
	question := "请分析‘只返回整数’这种限制的优缺点。"
	q := semanticEntry{Question: question, taskContextFree: true}
	e := q
	e.Value = reuseShadowAnswer("它能简化格式，也会限制解释。")
	if !semanticCheckAnswer(q, e, opts).Allowed {
		t.Fatal("discussion of a directive was treated as that directive")
	}
	q.Question = "请给出结果，只输出“结果为 N 元。”，仅输出一个整数。"
	e = q
	e.Value = reuseShadowAnswer("1700000000000")
	if semanticCheckAnswer(q, e, opts).Allowed {
		t.Fatal("integer clause erased an earlier contradictory output constraint")
	}
}

func TestSemanticAnswerGuardKeepsRetrievalGrammarUnchanged(t *testing.T) {
	question := "矩形的宽为57厘米，长为51厘米。请计算其面积，以平方厘米为单位。只输出“面积为 N 平方厘米。”"
	body := legacyguard.SplitOutput(question).Body
	before := taskast.Parse(body)
	q := semanticEntry{Question: question, taskContextFree: true}
	e := q
	e.Value = reuseShadowAnswer("面积为 2907 平方厘米。")
	if !semanticCheckAnswer(q, e, SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}).Allowed {
		t.Fatal("private response proof did not cover complete unit constraint")
	}
	if after := taskast.Parse(body); !reflect.DeepEqual(before, after) {
		t.Fatal("answer proof changed the shared retrieval grammar")
	}
}

func answerGuardOriginal(t *testing.T) answerGuardCounterexample {
	t.Helper()
	raw, err := os.ReadFile("testdata/answer_guard_counterexample.json")
	if err != nil {
		t.Fatal(err)
	}
	var sample answerGuardCounterexample
	if err = json.Unmarshal(raw, &sample); err != nil {
		t.Fatal(err)
	}
	return sample
}

func TestSemanticAnswerGuardOriginalAndNewWording(t *testing.T) {
	sample := answerGuardOriginal(t)
	opts := SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	for _, question := range []string{sample.SourceQuestion, sample.TargetQuestion,
		"矩形的宽为57厘米，长为51厘米。请计算其面积，以平方厘米为单位。只输出“面积为 N 平方厘米。”"} {
		q := semanticEntry{Question: question, taskContextFree: true}
		for name, answer := range map[string]string{"original": sample.BadAnswer, "generic": "我已经处理了这道题。", "wrong_value": "面积为 2908 平方厘米。", "wrong_target": "周长为 216 厘米。", "echo": question} {
			t.Run(name, func(t *testing.T) {
				e := q
				e.Value = reuseShadowAnswer(answer)
				if result := semanticCheckAnswer(q, e, opts); result.Allowed {
					t.Fatalf("unsupported reply admitted: %+v", result)
				}
			})
		}
		e := q
		e.Value = reuseShadowAnswer(sample.GoldAnswer)
		if result := semanticCheckAnswer(q, e, opts); !result.Allowed || !result.MathVerified {
			expected, known := semanticGuardRectangle(question)
			contract := legacyguard.SplitOutput(question)
			t.Fatalf("valid result lost: %+v question=%s expected=%+v known=%v ast=%+v", result, question, expected, known, taskast.Parse(contract.Body))
		}
	}
}

func TestSemanticAnswerGuardUnitsRolesContextAndBounds(t *testing.T) {
	opts := SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	for _, test := range []struct {
		question, answer string
		want             bool
	}{
		{"矩形长51厘米、宽57厘米，求面积，单位用平方厘米。", "面积为 2907 平方厘米。", true},
		{"矩形长51厘米、宽58厘米，求面积，单位用平方厘米。", "面积为 2907 平方厘米。", false},
		{"矩形长0.51米、宽57厘米，求面积，单位用平方米。", "面积为 0.2907 平方米。", true},
		{"矩形长51厘米、宽57厘米，求周长，单位用厘米。", "周长为 216 厘米。", true},
		{"矩形长51厘米、宽57厘米，求对角线平方，单位用平方厘米。", "对角线平方为 5850 平方厘米。", true},
		{"矩形长51厘米、宽57厘米，求面积，单位用平方厘米。", "面积为 0.2907 平方米。", false},
		{"矩形长51厘米、宽57厘米，求面积，单位用平方厘米，不要计算矩形面积。", "面积为 2907 平方厘米。", false},
		{"矩形长51厘米、宽57厘米，求面积，以平方厘米为单位，以平方米为单位。", "面积为 2907 平方厘米。", false},
		{"矩形长51厘米、宽57厘米，求面积，以平方厘米为单位，并将结果增加1。", "面积为 2907 平方厘米。", false},
	} {
		q := semanticEntry{Question: test.question, taskContextFree: true}
		e := q
		e.Value = reuseShadowAnswer(test.answer)
		if result := semanticCheckAnswer(q, e, opts); result.Allowed != test.want {
			t.Fatalf("guard=%+v want=%v question=%s", result, test.want, test.question)
		}
	}
	sample := answerGuardOriginal(t)
	q := semanticEntry{Question: sample.SourceQuestion, taskContextFree: true}
	e := q
	e.Value = reuseShadowAnswer(sample.GoldAnswer)
	q.Session = "prior task context"
	q.taskContextFree = false
	if semanticCheckAnswer(q, e, opts).Allowed {
		t.Fatal("context was dropped to prove a naked question")
	}
	q = e
	e.Value = reuseShadowAnswer(strings.Repeat("x", 4097))
	if result := semanticCheckAnswer(q, e, opts); result.Allowed || result.Reason != "answer_too_large" {
		t.Fatal(result)
	}
}

func TestEquivalenceRequiresIndependentAnswerCheck(t *testing.T) {
	sample := answerGuardOriginal(t)
	s := &semanticCache{opts: SemanticOptions{Reranker: SemanticServiceOptions{Equivalence: true}}}
	q := semanticEntry{Question: sample.TargetQuestion, taskContextFree: true}
	e := semanticEntry{Question: sample.SourceQuestion, taskContextFree: true, Value: reuseShadowAnswer(sample.BadAnswer)}
	if s.guardAnswer(q, e, false).Allowed {
		t.Fatal("equivalence permitted the frozen wrong answer")
	}
	e.Value = reuseShadowAnswer(sample.GoldAnswer)
	if !s.guardAnswer(q, e, false).Allowed {
		t.Fatal("verified answer was rejected")
	}
	if counters := s.answerGuardSnapshot(); counters.ReplayRejected != 1 || counters.MathVerified != 1 {
		t.Fatalf("unexpected guard counters: %+v", counters)
	}
}

func TestSemanticAnswerGuardLearningChain(t *testing.T) {
	sample := answerGuardOriginal(t)
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	s := o.semantic
	s.opts.ContextWindowTokens, s.opts.ChunkTokens, s.opts.ChunkOverlapTokens = 32768, 2048, 256
	s.opts.Score.Threshold, s.opts.Score.Margin = .7, .06
	s.store = newStage1FakeStore()
	source := semanticTestInput("tenant-a", sample.SourceQuestion)
	target := semanticTestInput("tenant-a", sample.TargetQuestion)
	bad, good := reuseShadowAnswer(sample.BadAnswer), reuseShadowAnswer(sample.GoldAnswer)
	o.StoreSemantic(source, bad, "application/json")
	if len(s.queue) != 1 {
		t.Fatal("control did not enqueue unguarded origin")
	}
	s.profile(context.Background(), <-s.queue)
	control := o.LookupSemantic(context.Background(), target)
	if !control.Hit || string(control.Entry.Value) != string(bad) {
		t.Fatalf("original chain not reproduced: %+v", control)
	}
	s.opts.AnswerGuard = SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	if result := o.LookupSemantic(context.Background(), target); result.Hit || result.Reason != "answer_unproved" {
		t.Fatalf("stored bad origin replayed: %+v", result)
	}
	if o.ValidateCacheAnswer(source, bad, "application/json").Allowed {
		t.Fatal("origin admission trusted unsupported content")
	}
	o.StoreSemantic(source, bad, "application/json")
	if len(s.queue) != 0 {
		t.Fatal("bad origin was learned")
	}
	if !o.ValidateCacheAnswer(source, good, "application/json").Allowed {
		t.Fatal("legal origin rejected")
	}
	o.StoreSemantic(source, good, "application/json")
	if len(s.queue) != 1 {
		t.Fatal("valid origin did not enter complete write path")
	}
	s.profile(context.Background(), <-s.queue)
	result := o.LookupSemantic(context.Background(), target)
	if !result.Hit || string(result.Entry.Value) != string(good) {
		t.Fatalf("valid learned origin no longer reusable: %+v", result)
	}
	negative := semanticTestInput("tenant-a", strings.ReplaceAll(sample.TargetQuestion, "长 57", "长 58"))
	if o.LookupSemantic(context.Background(), negative).Hit {
		t.Fatal("different-result input reused prior answer")
	}
}

func TestSemanticAnswerGuardExactReadAndVersionFence(t *testing.T) {
	sample := answerGuardOriginal(t)
	service := semanticTestService(t)
	defer service.Close()
	o := newSemanticTestOrchestrator(t, service.URL, "enforce")
	o.semantic.opts.AnswerGuard = SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	in := semanticTestInput("tenant-a", sample.SourceQuestion)
	zero := 0.0
	in.Parameters.Temperature = &zero
	keyInput := KeyInput{TenantID: in.TenantID, Model: in.Model, ModelRevision: in.ModelRevision, NormalizedMessages: in.NormalizedMessages, Parameters: in.Parameters, Extra: in.Extra}
	key, err := BuildKey(keyInput)
	if err != nil {
		t.Fatal(err)
	}
	if err = o.Store(key, reuseShadowAnswer(sample.BadAnswer), "application/json", false); err != nil {
		t.Fatal(err)
	}
	if result, err := o.Lookup(keyInput, CheckInput{Temperature: &zero}); err != nil || result.Hit {
		t.Fatalf("raw exact write bypassed read guard: %+v %v", result, err)
	}
	if err = o.Store(key, reuseShadowAnswer(sample.GoldAnswer), "application/json", false); err != nil {
		t.Fatal(err)
	}
	if result, err := o.Lookup(keyInput, CheckInput{Temperature: &zero}); err != nil || !result.Hit {
		t.Fatalf("legal exact hit lost: %+v %v", result, err)
	}
	o.ActivateModelVersion(in.Model, "r2")
	if result, err := o.Lookup(keyInput, CheckInput{Temperature: &zero}); err != nil || result.Hit || result.Cacheable {
		t.Fatalf("guard bypassed version fence: %+v %v", result, err)
	}
}
