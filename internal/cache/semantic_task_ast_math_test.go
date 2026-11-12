package cache

import (
	"reflect"
	"testing"
)

func semanticASTMathTestProof(t *testing.T, text, kind string) semanticASTCandidate {
	t.Helper()
	got := semanticASTRun(text, semanticASTMathGrammars())
	if got.HardReject || len(got.Candidates) != 1 || got.Candidates[0].Kind != kind {
		tokens, _ := semanticASTTokens(text, semanticASTMathGrammars()[0].Lexicon)
		t.Logf("tokens=%+v", tokens)
		t.Fatalf("incomplete/ambiguous mathematical program: kind=%s got=%+v text=%s", kind, got, text)
	}
	return got.Candidates[0]
}

func TestSemanticASTMathCompositionalRoles(t *testing.T) {
	for _, test := range []struct {
		kind  string
		forms []string
	}{
		{"length_conversion", []string{
			"这段长度已经量得43厘米。若改用毫米记录，同一长度应记为多少毫米？",
			"所给长度为43厘米，请给出以毫米计的长度。",
			"原始长度是43厘米；换成毫米表示，求换算结果。",
			"把43厘米换算为毫米。",
			"43厘米等于多少毫米？",
			"请给出43厘米所对应的毫米数值，长度本身保持完全相同。",
		}},
		{"rectangle", []string{
			"要计算一块矩形所占的面积，已知它的宽为7厘米、长为19厘米。面积的数值是多少？",
			"矩形长19厘米、宽7厘米。请填写面积数值。",
			"求矩形面积；长是19厘米，宽是7厘米。",
			"一块宽7厘米、长19厘米的矩形，求面积。",
			"矩形的长和宽分别为19厘米和7厘米，求面积。",
			"长19厘米且宽7厘米的矩形，覆盖的面积有多少平方厘米？",
		}},
		{"inventory", []string{
			"补货结束时库存需恰好有91件，而仓库目前只有23件商品。还应购入多少件？",
			"当前库存为23件。目标库存是91件，求补货数量。",
			"仓库已有23件，要求总库存达到91件。求差额。",
			"库存目标为91件，仓库已有23件，求补货件数。",
			"把库存补至91件，当前库存为23件。需要购买多少件？",
			"请计算把商品库存从现有的23件补足到91件所需的进货件数。",
			"将仓库库存从23件补足到91件，差额就是需要补进的数量。",
		}},
		{"volume_ratio", []string{
			"红颜料的用量已确定为17毫升；这次配色要求蓝颜料的体积恰好达到红颜料的5倍。应取多少毫升蓝颜料？",
			"红颜料为17毫升；蓝颜料体积必须是红颜料的5倍，求蓝颜料体积。",
			"配方要求按体积每1份红颜料配5份蓝颜料；红颜料为17毫升，求蓝颜料体积。",
			"蓝颜料与红颜料的体积比为5:1，红颜料为17毫升，求蓝颜料体积。",
			"请按蓝颜料体积等于红颜料体积乘以5的配比，计算使用17毫升红颜料时的蓝颜料用量。",
		}},
	} {
		t.Run(test.kind, func(t *testing.T) {
			first := semanticASTMathTestProof(t, test.forms[0], test.kind)
			for _, form := range test.forms[1:] {
				got := semanticASTMathTestProof(t, form, test.kind)
				aFacts, bFacts := semanticASTCopy(first.Facts), semanticASTCopy(got.Facts)
				if test.kind == "rectangle" {
					for _, facts := range []map[string]string{aFacts, bFacts} {
						if explicit := facts["output_unit"]; explicit != "" {
							want := facts["a_unit"]
							if facts["task"] == "area" || facts["task"] == "diagonal_squared" {
								want += "2"
							}
							if explicit != want {
								t.Fatal("explicit output dimension not preserved")
							}
							delete(facts, "output_unit") // As in production, only after dimensional proof.
						}
					}
				}
				if !reflect.DeepEqual(aFacts, bFacts) || first.Target != got.Target {
					t.Fatalf("equivalent composed roles differ: first=%+v got=%+v", first, got)
				}
			}
		})
	}
}

func TestSemanticASTMathRejectsUnownedAndChangedRoles(t *testing.T) {
	controls := []struct{ kind, text string }{
		{"length_conversion", "这段长度已经量得43厘米。若改用毫米记录，同一长度应记为多少毫米？"},
		{"rectangle", "矩形长19厘米、宽7厘米，求面积。"},
		{"inventory", "仓库目前只有23件，目标库存是91件。求补货数量。"},
		{"volume_ratio", "红颜料为17毫升，蓝颜料体积等于红颜料的5倍，求蓝颜料体积。"},
	}
	for _, test := range controls {
		semanticASTMathTestProof(t, test.text, test.kind)
		for _, extra := range []string{
			"只有工作日适用。", "除非下雨。", "先扣除2件。", "请解释过程。", "不要求结果。", "还需要另一个对象。",
		} {
			got := semanticASTRun(test.text+extra, semanticASTMathGrammars())
			if len(got.Candidates) != 0 && !got.HardReject {
				t.Fatalf("unowned condition/entity/request passed: %s + %s", test.kind, extra)
			}
		}
	}
	for _, text := range []string{
		"矩形长19厘米、宽7厘米，求面积。再求周长。",
		"矩形长19厘米、宽7厘米，求面积。请用平方厘米表示对角线平方。",
		"矩形长19厘米、宽7厘米，求面积。另一个矩形长19厘米、宽7厘米。",
		"这块矩形长19厘米、宽7厘米，求面积。那块矩形长19厘米、宽7厘米。",
		"矩形长19厘米、宽7厘米，求相邻两条边长度的总和。",
		"矩形长19厘米、宽7厘米，求各条边长度平方的总和。",
		"现货为23件，总库存为91件，求补货数量。",
		"现货为23件，过去目标为91件，求补货数量。",
		"仓库目前有23件，后来增加91件，求补货数量。",
		"红颜料与蓝颜料之比为1:5，红颜料为17毫升，求蓝颜料体积。",
		"请按蓝颜料体积等于红颜料体积乘以5的配比，计算使用17毫升红颜料时且下雨时的蓝颜料用量。",
		"红颜料为17毫升，蓝颜料体积达到红颜料的5倍，求蓝颜料体积。",
		"配方要求每1份红颜料配5份蓝颜料；红颜料为17毫升，求蓝颜料体积。",
		"红颜料为17毫升，蓝颜料体积等于红颜料的5倍，求蓝颜料体积。多少红颜料？",
		"红颜料为17毫升，蓝颜料体积等于红颜料的5倍，求蓝颜料体积。它的体积为20毫升。",
	} {
		got := semanticASTRun(text, semanticASTMathGrammars())
		if len(got.Candidates) != 0 && !got.HardReject {
			t.Fatalf("different role/scope/target passed: %s -> %+v", text, got)
		}
	}
}

func TestSemanticASTMathTargetsAndGeometryOperators(t *testing.T) {
	area := semanticASTMathTestProof(t, "矩形长19厘米、宽7厘米，求面积。", "rectangle")
	repeat := semanticASTMathTestProof(t, "矩形长19厘米、宽7厘米，求面积。请填写面积数值。", "rectangle")
	if !reflect.DeepEqual(area.Facts, repeat.Facts) {
		t.Fatal("same target repeat changed facts")
	}
	perimeter := semanticASTMathTestProof(t, "一块矩形的宽为7厘米、长为19厘米。沿它的边界完整走一圈，周长是多少厘米？", "rectangle")
	sumEdges := semanticASTMathTestProof(t, "请计算矩形各条边长度的总和：其中长是19厘米，宽是7厘米。", "rectangle")
	if sumEdges.Facts["task"] != "perimeter" {
		t.Fatal("sum of all edges was lost")
	}
	if perimeter.Facts["task"] != "perimeter" || perimeter.Target == area.Target {
		t.Fatal("traversal operator was lost")
	}
	diagonal := semanticASTMathTestProof(t, "矩形长19厘米、宽7厘米，求对角线长度的平方。", "rectangle")
	if diagonal.Facts["task"] != "diagonal_squared" || diagonal.Target == area.Target {
		t.Fatal("diagonal square collapsed into area")
	}
	for _, text := range []string{
		"矩形两边分别为6厘米和6厘米，求面积。",
		"矩形长19厘米、宽7厘米。沿它的边界完整走两圈，周长是多少厘米？",
		"矩形长19厘米、宽7厘米，求面积。宽是8厘米。",
	} {
		got := semanticASTRun(text, semanticASTMathGrammars())
		if len(got.Candidates) != 0 && !got.HardReject {
			t.Fatalf("ambiguous/inconsistent geometry passed: %s", text)
		}
	}
	semanticASTMathTestProof(t, "矩形两条邻边分别为6厘米和6厘米，求面积。", "rectangle")
}

func TestSemanticASTMathNumbersUnitsRemainTyped(t *testing.T) {
	cm := semanticASTMathTestProof(t, "所给长度为43厘米，求等长的毫米数。", "length_conversion")
	mm := semanticASTMathTestProof(t, "所给长度为43毫米，求等长的厘米数。", "length_conversion")
	if reflect.DeepEqual(cm.Facts, mm.Facts) {
		t.Fatal("conversion direction was lost")
	}
	got := semanticASTRun("每1毫升红颜料配5升蓝颜料；红颜料为17毫升，求蓝颜料体积。", semanticASTMathGrammars())
	if len(got.Candidates) != 0 && !got.HardReject {
		t.Fatal("recipe unit mismatch was canceled")
	}
}

func TestSemanticASTMathActualEntryEntityAndOutput(t *testing.T) {
	body := "这块矩形长19厘米、宽7厘米，求面积。"
	footer := "只输出“面积为 N 平方厘米。”"
	if view, recognized := semanticTaskV5Proof(body + footer); !recognized || view == nil {
		t.Fatal("self-contained explicit deictic+noun was treated as context reference")
	}
	for _, question := range []string{
		body + "那块矩形长19厘米、宽7厘米。" + footer,
		body + "另一个矩形长19厘米、宽7厘米。" + footer,
		"这块矩形长19厘米、宽7厘米。那块矩形长19厘米、宽7厘米。求这块矩形面积。" + footer,
		"它的长19厘米、宽7厘米，求面积。" + footer,
		"矩形长19厘米、宽7厘米，求面积，单位用平方毫米。" + footer,
		body + "请解释推导。" + footer,
	} {
		if view, _ := semanticTaskV5Proof(question); view != nil {
			t.Fatalf("entry accepted extra entity/context/output: %s", question)
		}
	}
}

func TestSemanticASTMathInventoryDesiredGoalScope(t *testing.T) {
	footer := "只答“需要补货 N 件。”"
	for _, body := range []string{
		"补货结束时库存需恰好有91件，当前库存为23件。求补货数量。",
		"补货后库存应为91件，当前库存为23件。求补货数量。",
		"补货后库存定为91件，当前库存为23件。求补货数量。",
	} {
		if view, recognized := semanticTaskV5Proof(body + footer); view == nil || !recognized {
			t.Fatalf("explicit desired goal rejected: %s", body)
		}
	}
	for _, body := range []string{
		"预期库存达到91件，当前库存为23件。求补货数量。",
		"补货结束时库存有91件，当前库存为23件。求补货数量。",
		"补货后库存为91件，当前库存为23件。求补货数量。",
		"库存最低为91件，当前库存为23件。求补货数量。",
		"要求库存至少达到91件，当前库存为23件。求补货数量。",
	} {
		if view, _ := semanticTaskV5Proof(body + footer); view != nil {
			t.Fatalf("unproved forecast/current/minimum became desired goal: %s", body)
		}
	}
}
