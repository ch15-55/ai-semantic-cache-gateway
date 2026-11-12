package cache

import (
	"reflect"
	"strings"
	"testing"
)

func astCoreGrammar() semanticASTGrammar {
	return semanticASTGrammar{Kind: "length_conversion", Lexicon: []string{"长度", "为", "求", "结果", "它的", "另一个", "分别", "条件", "元素"}, Finish: func(p *semanticASTState) bool { return p.Facts["value"] != "" && p.Facts["source_unit"] != "" }, Rules: []semanticASTRule{
		{"given", func(p *semanticASTState) bool {
			if !p.Seq("长度", "为") {
				return false
			}
			if _, ok := p.Number("value"); !ok {
				return false
			}
			if _, ok := p.Unit("source_unit", "length"); !ok {
				return false
			}
			return p.Entity("length", "mention")
		}},
		{"request", func(p *semanticASTState) bool { return p.Seq("求", "结果") && p.Request("converted_length") }},
		{"reference", func(p *semanticASTState) bool {
			return p.Take("它的") && p.Ref("length") && p.Take("结果") && p.Request("converted_length")
		}},
	}}
}

func TestSemanticASTCompleteOwnershipAndReferences(t *testing.T) {
	g := astCoreGrammar()
	for _, body := range []string{"长度为5厘米。求结果。", "长度为5厘米。它的结果。求结果。", "长度 为 5 厘米\n求结果。"} {
		got := semanticASTRun(body, []semanticASTGrammar{g})
		if got.HardReject || len(got.Candidates) != 1 {
			t.Fatalf("complete %q: %+v", body, got)
		}
	}
	for _, body := range []string{"它的结果。长度为5厘米。", "长度为5厘米。天气晴。求结果。", "长度为5厘米。另一个长度为5厘米。求结果。", "长度为5厘米。条件为1。求结果。"} {
		got := semanticASTRun(body, []semanticASTGrammar{g})
		if !got.HardReject && len(got.Candidates) != 0 {
			t.Fatalf("unproved %q: %+v", body, got)
		}
	}
}

func TestSemanticASTAmbiguityConflictAndTypedTokens(t *testing.T) {
	g := astCoreGrammar()
	got := semanticASTRun("长度为5厘米。长度为6厘米。求结果。", []semanticASTGrammar{g})
	if !got.HardReject {
		t.Fatal("contradictory complete facts accepted")
	}
	other := g
	other.Kind = "other_meaning"
	got = semanticASTRun("长度为5厘米。求结果。", []semanticASTGrammar{g, other})
	if !got.HardReject || got.Reason != "ambiguous_ast" {
		t.Fatalf("ambiguity: %+v", got)
	}
	got = semanticASTRun("长度为5厘米。求结果。", []semanticASTGrammar{g, g})
	if got.HardReject || len(got.Candidates) != 1 {
		t.Fatalf("same AST duplicate: %+v", got)
	}
	bypass := semanticASTGrammar{Kind: "bad", Finish: func(*semanticASTState) bool { return true }, Rules: []semanticASTRule{{"bad", func(p *semanticASTState) bool { p.Pos = len(p.Tokens); return p.Request("x") }}}}
	got = semanticASTRun("5厘米", []semanticASTGrammar{bypass})
	if len(got.Candidates) != 0 {
		t.Fatal("number/unit without typed role accepted")
	}
	choice := semanticASTGrammar{Kind: "choice", Lexicon: []string{"值"}, Finish: func(*semanticASTState) bool { return true }, Rules: []semanticASTRule{{"choice", func(p *semanticASTState) bool {
		return p.Choose(func(q *semanticASTState) bool {
			if !q.Take("值") {
				return false
			}
			_, ok := q.Number("a")
			return ok && q.Request("a")
		}, func(q *semanticASTState) bool {
			if !q.Take("值") {
				return false
			}
			_, ok := q.Number("b")
			return ok && q.Request("b")
		})
	}}}}
	got = semanticASTRun("值5", []semanticASTGrammar{choice})
	if !got.HardReject || got.Reason != "ambiguous_ast" || len(got.Candidates) != 2 {
		t.Fatalf("local first-success ambiguity hidden: %+v", got)
	}
}

func TestSemanticASTLexicalUnitBoundariesAndList(t *testing.T) {
	tokens, ok := semanticASTTokens("分别条件元素5厘米两圈", []string{"分别", "条件", "元素", "5厘米", "两圈"})
	if !ok || len(tokens) != 10 || tokens[0].Text+tokens[1].Text != "分别" || tokens[6].Kind != "number" || tokens[7].Kind != "unit" || tokens[8].Value != "2" || tokens[9].Kind != "unit" {
		t.Fatalf("tokens: %+v", tokens)
	}
	tokens, _ = semanticASTTokens("[3,1,3]", nil)
	p := &semanticASTState{Tokens: tokens, Facts: map[string]string{}, Attrs: map[string]string{}, typed: map[int]bool{}}
	got, ok := p.List("members")
	if !ok || got != "1,3" || p.conflict || !p.End() {
		t.Fatalf("list: %q %+v", got, p)
	}
}

func TestSemanticASTCanonicalAdapterCannotDropOperation(t *testing.T) {
	g := semanticASTGrammar{Kind: "operation", Lexicon: []string{"操作"}, Rules: []semanticASTRule{{"operation", func(p *semanticASTState) bool {
		return p.Take("操作") && p.Attr("traversals", "2") && p.Request("perimeter")
	}}}, Finish: func(*semanticASTState) bool { return true }}
	got := semanticASTRun("操作", []semanticASTGrammar{g})
	if !got.HardReject {
		t.Fatal("unchecked operation attribute disappeared from canonical facts")
	}
	g.Finish = func(p *semanticASTState) bool { return p.CanonicalAttrs(map[string]string{"traversals": "1"}) }
	got = semanticASTRun("操作", []semanticASTGrammar{g})
	if !got.HardReject {
		t.Fatal("two traversals projected to one perimeter")
	}
}

func TestSemanticASTBodyWhitespaceKeepsOutputLiteral(t *testing.T) {
	q := "矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方厘米。”"
	control, _ := semanticTaskV5Proof(q)
	if control == nil {
		t.Fatal("control task")
	}
	spaced := "矩形长19厘米、\n宽7厘米。\n请填写面积数值。只输出“面积为 N 平方厘米。”"
	got, _ := semanticTaskV5Proof(spaced)
	if got == nil || got.relation != control.relation {
		t.Fatal("proof-only body line separator changed task")
	}
	for _, changed := range []string{
		"矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方毫米。”",
		"矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N\n平方厘米。”",
		"矩形长19厘米、宽7厘米。请填写面积数值并说明推导。只输出“面积为 N 平方厘米。”",
		"它的长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方厘米。”",
	} {
		view, _ := semanticTaskV5Proof(changed)
		if view != nil {
			t.Fatalf("unproved body/output accepted: %q", changed)
		}
	}
}

func TestSemanticASTImmutableGrammarReuse(t *testing.T) {
	fresh := append(semanticASTMathGrammars(), semanticASTLogicGrammars()...)
	shared := semanticASTAllGrammars()
	if len(fresh) != len(shared) {
		t.Fatal("different grammars")
	}
	for index, grammar := range fresh {
		if grammar.Kind != shared[index].Kind || !reflect.DeepEqual(grammar.Lexicon, shared[index].Lexicon) {
			t.Fatal("lexicons merged or reordered")
		}
		for _, body := range []string{"分别条件元素，平方厘米2厘米。", "矩形长19厘米、宽7厘米，求面积。", "未知天气5公斤。", "任务开始时刻为22:39。"} {
			plain, ok := semanticASTTokens(body, grammar.Lexicon)
			compiled, compiledOK := semanticASTTokensCompiled(body, shared[index].compiled)
			if ok != compiledOK || !reflect.DeepEqual(plain, compiled) {
				t.Fatal("compiled lexical data changed typed tokens/spans")
			}
		}
	}
	body := "矩形长19厘米、宽7厘米，求面积。"
	if a, b := semanticASTRun(body, fresh), semanticASTRun(body, shared); !reflect.DeepEqual(a, b) {
		t.Fatalf("immutable grammar changed AST: %+v %+v", a, b)
	}
}

func TestSemanticASTFiniteSearchLimitsNeverFallBack(t *testing.T) {
	for _, body := range []string{strings.Repeat("矩形", 1100), strings.Repeat("请计算面积。", 180), strings.Repeat("同一", 2000)} {
		got := semanticASTRun(body, semanticASTAllGrammars())
		if !got.HardReject || got.Reason != "limits" {
			t.Fatalf("unbounded or weak fallback for %d bytes: %+v", len(body), got)
		}
		if view, _ := semanticTaskV5Proof(body + "只输出“面积为 N 平方厘米。”"); view != nil {
			t.Fatal("limit was bypassed by compatibility parser")
		}
	}
}
