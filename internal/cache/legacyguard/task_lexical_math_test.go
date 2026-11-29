package legacyguard

import (
	"reflect"
	"strings"
	"testing"
)

func TestSemanticLexicalMathIndependentComponentOrder(t *testing.T) {
	tests := []struct {
		kind, a, b string
	}{
		{"length_conversion", "现有记录为27厘米，求等长的毫米数值。", "请给出以毫米计的长度；所给长度为27厘米。"},
		{"rectangle", "要填写这块矩形的面积，已知它的宽为8厘米，长为19厘米，求面积。", "求面积；矩形的长度为19厘米，宽度为8厘米。"},
		{"rectangle", "请填写周长数值；矩形长19厘米、宽8厘米。", "求周长；已知长19厘米、宽8厘米的矩形。"},
		{"inventory", "目标库存是91件，当前只有23件；求补货数量。", "仓库已有23件，要求总库存达到91件。求差额。"},
		{"volume_ratio", "配方要求蓝色体积等于红色体积的5倍。红色部分已经量好，共17毫升；求蓝颜料应取多少毫升。", "红颜料为17毫升；蓝颜料体积必须是红颜料的5倍，计算蓝颜料体积。"},
	}
	for _, test := range tests {
		t.Run(test.kind+test.a[:3], func(t *testing.T) {
			a, aok := semanticLexicalMathBody(test.kind, test.a)
			b, bok := semanticLexicalMathBody(test.kind, test.b)
			if !aok || !bok || !reflect.DeepEqual(a, b) {
				t.Fatalf("independent components differ: a=%v/%v b=%v/%v", a, aok, b, bok)
			}
			for _, extra := range []string{"仅周末适用。", "另求周长。", "但先扣除2件。", "不需要结果。", "请解释完整过程。"} {
				if _, ok := semanticLexicalMathBody(test.kind, test.a+extra); ok {
					t.Fatalf("unowned extra condition/request passed: %q", extra)
				}
			}
		})
	}
}

func TestSemanticLexicalMathPreservesDifferentRolesAndTargets(t *testing.T) {
	controls := []struct{ kind, text string }{
		{"length_conversion", "所给长度为27厘米，求等长的毫米数值。"},
		{"rectangle", "矩形长19厘米、宽8厘米，求面积。"},
		{"inventory", "当前只有23件，目标库存是91件，求补货数量。"},
		{"volume_ratio", "红颜料为17毫升，蓝颜料体积等于红颜料的5倍，求蓝颜料体积。"},
	}
	for _, test := range controls {
		original, ok := semanticLexicalMathBody(test.kind, test.text)
		if !ok {
			t.Fatalf("control failed: %s", test.kind)
		}
		for _, changed := range []string{
			strings.Replace(test.text, "27厘米", "27毫米", 1),
			strings.Replace(test.text, "求面积", "求对角线平方", 1),
			strings.Replace(test.text, "23件，目标库存是91件", "91件，目标库存是23件", 1),
			strings.Replace(test.text, "红颜料为17毫升", "蓝颜料为17毫升", 1),
		} {
			if changed == test.text {
				continue
			}
			if got, valid := semanticLexicalMathBody(test.kind, changed); valid && reflect.DeepEqual(got, original) {
				t.Fatal("numeric role/direction/target changed without changing proof")
			}
		}
	}
}

func TestSemanticLexicalRectangleTargetSetAndPairScope(t *testing.T) {
	control := "矩形长17厘米、宽6厘米，求面积。"
	a, aok := semanticLexicalMathBody("rectangle", control)
	b, bok := semanticLexicalMathBody("rectangle", control+"请填写面积数值。")
	if !aok || !bok || !reflect.DeepEqual(a, b) {
		t.Fatal("same target repetition must be idempotent")
	}
	for _, query := range []string{
		control + "求对角线平方。",
		control + "请用平方厘米计对角线平方。",
		"矩形两边分别为6厘米和6厘米，求面积。",
		control + "长19厘米。",
		control + "面积不少于5平方厘米才计算。",
	} {
		if _, ok := semanticLexicalMathBody("rectangle", query); ok {
			t.Fatalf("different/ambiguous target or dimension passed: %s", query)
		}
	}
	if _, ok := semanticLexicalMathBody("rectangle", "矩形两条邻边分别为6厘米和6厘米，求面积。"); !ok {
		t.Fatal("explicit equal adjacent dimensions were ambiguous")
	}
}

func TestSemanticLexicalRatioEveryColorRequiresARole(t *testing.T) {
	control := "红颜料为17毫升，蓝颜料体积等于红颜料的5倍，求蓝颜料体积。"
	for _, extra := range []string{"多少红色颜料？", "红色颜料多少？", "所需红色颜料。", "蓝色比红色多5毫升。", "改用升输出。"} {
		if _, ok := semanticLexicalMathBody("volume_ratio", control+extra); ok {
			t.Fatalf("extra color/relationship/output was unowned: %s", extra)
		}
	}
}

func TestSemanticLexicalMathOwnedSubjectAndRequestPredicates(t *testing.T) {
	for _, test := range []struct{ kind, text string }{
		{"length_conversion", "一根线段量得43厘米，现改用毫米作为长度单位，求对应读数。"},
		{"length_conversion", "长度数据仍表示同一距离：已知厘米数为43，请填写其毫米数。"},
		{"length_conversion", "待核对的是毫米表示的长度，而原测量值是43厘米。请完成这次换算。"},
		{"rectangle", "请计算平面矩形的面积；两项边长数据分别为长17厘米和宽6厘米。"},
		{"rectangle", "请填写面积数值，单位用平方厘米。对象是长17厘米、宽6厘米的矩形。"},
		{"rectangle", "矩形的长为17厘米，宽为6厘米。求面积；宽度是6.0厘米。"},
	} {
		if _, ok := semanticLexicalMathBody(test.kind, test.text); !ok {
			t.Fatalf("typed subject/request composition failed: %s", test.text)
		}
		if _, ok := semanticLexicalMathBody(test.kind, "除非下雨。"+test.text); ok {
			t.Fatal("unowned leading world condition was removed")
		}
	}
}
