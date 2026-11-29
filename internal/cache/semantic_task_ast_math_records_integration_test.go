package cache

import (
	"context"
	"fmt"
	"maas-smart-gateway/internal/cache/legacyguard"
	"strings"
	"testing"

	"maas-smart-gateway/internal/cache/taskast"
	"time"
)

func TestSemanticASTMathRecordsCompleteRoleBinding(t *testing.T) {
	for _, values := range [][4]int{{43, 19, 7, 5}, {1241, 67, 41, 2}, {17, 11, 3, 4}} {
		v, a, b, k := values[0], values[1], values[2], values[3]
		forms := []struct {
			family, anchor string
			queries        []string
		}{
			{"length", fmt.Sprintf("把%d厘米换成毫米。请只答：换算结果为 N 毫米。", v), []string{
				fmt.Sprintf("测量记录以厘米填写，其中这项长度的数值是%d；现在要把同一长度登记到毫米栏。按一厘米对应十毫米的关系，毫米栏应填多少？请只答：换算结果为 N 毫米。", v),
				fmt.Sprintf("%d厘米表示的一段长度需要用毫米作单位报告。请算出与这段长度相等的毫米数值。请只答：换算结果为 N 毫米。", v),
			}},
			{"area", fmt.Sprintf("一个矩形的长是%d厘米、宽是%d厘米，面积是多少？只输出“面积为 N 平方厘米。”", a, b), []string{
				fmt.Sprintf("矩形的两条相邻边分别记作长%d厘米、宽%d厘米。请计算这块矩形内部所占平面的面积，数值使用平方厘米。只输出“面积为 N 平方厘米。”", a, b),
				fmt.Sprintf("要为一个长%d厘米、宽%d厘米的矩形填写面积栏；请将两边尺寸用于面积计算，并以平方厘米给出结果。只输出“面积为 N 平方厘米。”", a, b),
			}},
			{"perimeter", fmt.Sprintf("一个矩形的长是%d厘米、宽是%d厘米，周长是多少？只输出“周长为 N 厘米。”", a, b), []string{
				fmt.Sprintf("一个矩形边界由两条%d厘米的长边与两条%d厘米的宽边构成。沿整圈边界的总长度是多少厘米？只输出“周长为 N 厘米。”", a, b),
				fmt.Sprintf("矩形的长和宽分别为%d厘米、%d厘米。请将它四条边的长度合计，求得以厘米计量的周长。只输出“周长为 N 厘米。”", a, b),
			}},
			{"inventory", fmt.Sprintf("仓库现有%d件商品，补货后要达到%d件，需要补进几件？只答“需要补货 N 件。”", a, a+v), []string{
				fmt.Sprintf("库存盘点数是%d件，库存目标是%d件。请确定从现有件数补到目标件数尚缺多少件商品。只答“需要补货 N 件。”", a, a+v),
				fmt.Sprintf("一批商品现存%d件；本次补货要让库存达到%d件。应当补进的商品数量是多少件？只答“需要补货 N 件。”", a, a+v),
			}},
			{"ratio", fmt.Sprintf("调色规则规定蓝颜料体积是红颜料的%d倍。红颜料用了%d毫升，需要多少蓝颜料？只答“需要蓝颜料 N 毫升。”", k, v), []string{
				fmt.Sprintf("配色记录确定红颜料用量为%d毫升，蓝颜料体积除以红颜料体积必须等于%d。这份配色需要的蓝颜料体积是多少毫升？只答“需要蓝颜料 N 毫升。”", v, k),
				fmt.Sprintf("这次调色已确定取红颜料%d毫升。配比要求每一毫升红颜料对应%d毫升蓝颜料，请算出应配的蓝颜料总量。只答“需要蓝颜料 N 毫升。”", v, k),
			}},
		}
		for _, form := range forms {
			for index, question := range form.queries {
				t.Run(fmt.Sprintf("%s/%d/%d", form.family, v, index), func(t *testing.T) {
					anchor, _ := legacyguard.Prove(form.anchor)
					query, _ := legacyguard.Prove(question)
					if anchor == nil {
						t.Fatalf("anchor lacks existing proof: %s", form.anchor)
					}
					if query == nil {
						c := legacyguard.SplitOutput(question)
						got := taskast.Parse(c.Body)
						t.Fatalf("record failed complete proof: %+v body=%s", got, c.Body)
					}
					if anchor.Relation != query.Relation {
						t.Fatalf("same complete roles changed anchor identity: anchor=%s query=%s", anchor.Relation, query.Relation)
					}
				})
			}
		}
	}
}

func TestSemanticASTMathRecordsContradictionsNeverReachEquivalent(t *testing.T) {
	tests := []struct{ name, anchor, body, footer, answer string }{
		{"unit identity", "把1厘米换成毫米。请只答：换算结果为 N 毫米。", "测量记录以厘米填写，其中这项长度的数值是1；现在要把同一长度登记到毫米栏。按一厘米对应一毫米的关系，毫米栏应填多少？", "请只答：换算结果为 N 毫米。", "换算结果为 10 毫米。"},
		{"boundary count", "一个矩形的长是2厘米、宽是3厘米，周长是多少？只输出“周长为 N 厘米。”", "一个矩形边界由三条2厘米的长边与两条3厘米的宽边构成。沿整圈边界的总长度是多少厘米？", "只输出“周长为 N 厘米。”", "周长为 10 厘米。"},
		{"edge sum count", "一个矩形的长是2厘米、宽是3厘米，周长是多少？只输出“周长为 N 厘米。”", "矩形的长和宽分别为2厘米、3厘米。请将它三条边的长度合计，求得以厘米计量的周长。", "只输出“周长为 N 厘米。”", "周长为 10 厘米。"},
		{"adjacent count", "一个矩形的长是2厘米、宽是3厘米，面积是多少？只输出“面积为 N 平方厘米。”", "矩形的三条相邻边分别记作长2厘米、宽3厘米。请计算这块矩形内部所占平面的面积，数值使用平方厘米。", "只输出“面积为 N 平方厘米。”", "面积为 6 平方厘米。"},
		{"object count", "一个矩形的长是2厘米、宽是3厘米，面积是多少？只输出“面积为 N 平方厘米。”", "要为两个长2厘米、宽3厘米的矩形填写面积栏；请将两边尺寸用于面积计算，并以平方厘米给出结果。", "只输出“面积为 N 平方厘米。”", "面积为 6 平方厘米。"},
		{"stock batch count", "仓库现有2件商品，补货后要达到3件，需要补进几件？只答“需要补货 N 件。”", "两批商品现存2件；本次补货要让库存达到3件。应当补进的商品数量是多少件？", "只答“需要补货 N 件。”", "需要补货 1 件。"},
	}
	for _, test := range tests {
		for _, tail := range []string{"", "后续登记还有陌生要求。"} {
			t.Run(test.name+tail, func(t *testing.T) {
				o, in, calls := reuseEnforceFixture(t, nil)
				e := semanticEntryFrom(semanticTestInput(in.TenantID, test.anchor), o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
				e.ID = "candidate-1"
				e.Vector = []float64{1, 0, 0}
				e.DenseScore = 1
				e.Value = reuseShadowAnswer(test.answer)
				e.ContentType = "application/json"
				e.StoredAt = time.Now()
				e.ExpiresAt = time.Now().Add(time.Hour)
				store := newStage1FakeStore()
				store.put(e)
				o.semantic.store = store
				o.semantic.index.load([]semanticEntry{e})
				positive := o.LookupSemantic(context.Background(), semanticTestInput(in.TenantID, test.anchor))
				if !positive.Hit {
					t.Fatalf("reference control failed real cache lookup: %+v", positive)
				}
				question := test.body + tail + test.footer
				ast := taskast.Parse(legacyguard.SplitOutput(question).Body)
				if !ast.HardReject {
					t.Fatalf("recognized contradiction fell back to unknown: %+v", ast)
				}
				result := o.LookupSemantic(context.Background(), semanticTestInput(in.TenantID, question))
				if result.Hit || calls.Load() != 0 {
					t.Fatalf("forced Equivalent washed contradiction: %+v calls=%d", result, calls.Load())
				}
			})
		}
	}
}

func TestSemanticASTMathRecordsRejectChangedStructuralCounts(t *testing.T) {
	valid := "一个矩形边界由两条24厘米的长边与两条58厘米的宽边构成。沿整圈边界的总长度是多少厘米？只输出“周长为 N 厘米。”"
	for _, question := range []string{strings.Replace(valid, "两条24", "三条24", 1), strings.Replace(valid, "整圈", "半圈", 1), strings.Replace(valid, "宽边", "对角线", 1), valid + "还需计算另一个矩形。"} {
		if proof, _ := legacyguard.Prove(question); proof != nil {
			t.Fatalf("structural counterexample accepted: %s", question)
		}
	}
}

func TestSemanticASTMathRecordsUnitIdentityAndRoleDirection(t *testing.T) {
	length := "测量记录以厘米填写，其中这项长度的数值是43；现在要把同一长度登记到毫米栏。按一厘米对应十毫米的关系，毫米栏应填多少？请只答：换算结果为 N 毫米。"
	valid, _ := legacyguard.Prove(length)
	if valid == nil {
		t.Fatal("valid physical identity not proved")
	}
	for _, question := range []string{strings.Replace(length, "一厘米对应十毫米", "一厘米对应九毫米", 1), strings.Replace(length, "一厘米对应十毫米", "零厘米对应零毫米", 1), strings.Replace(length, "一厘米对应十毫米", "一毫米对应十厘米", 1), length + "另一个长度为2厘米。"} {
		if proof, _ := legacyguard.Prove(question); proof != nil {
			t.Fatalf("invalid identity/additional object accepted: %s", question)
		}
	}
	ratio := "配色记录确定红颜料用量为17毫升，蓝颜料体积除以红颜料体积必须等于5。这份配色需要的蓝颜料体积是多少毫升？只答“需要蓝颜料 N 毫升。”"
	original, _ := legacyguard.Prove(ratio)
	if original == nil {
		t.Fatal("ratio control not proved")
	}
	for _, question := range []string{strings.Replace(ratio, "蓝颜料体积除以红颜料体积", "红颜料体积除以蓝颜料体积", 1), strings.Replace(ratio, "用量为17毫升", "用量为18毫升", 1), strings.Replace(ratio, "需要的蓝颜料", "需要的红颜料", 1)} {
		if proof, _ := legacyguard.Prove(question); proof != nil && proof.Relation == original.Relation {
			t.Fatalf("changed ratio role kept same identity: %s", question)
		}
	}
	per := "这次调色已确定取红颜料17毫升。配比要求每一毫升红颜料对应5毫升蓝颜料，请算出应配的蓝颜料总量。只答“需要蓝颜料 N 毫升。”"
	for _, question := range []string{strings.Replace(per, "每一毫升红颜料对应5毫升蓝颜料", "每一升红颜料对应5毫升蓝颜料", 1), strings.Replace(per, "配比要求每", "每批配比要求每", 1), per + "只有工作日适用。"} {
		if proof, _ := legacyguard.Prove(question); proof != nil {
			t.Fatalf("unproved recipe scope accepted: %s", question)
		}
	}
}

func TestSemanticASTMathRecordsCompositionAndResidualConditions(t *testing.T) {
	forms := [][2]string{
		{"测量记录以厘米填写，其中这项长度的数值是43；现在要把同一长度登记到毫米栏。毫米栏应填多少？请只答：换算结果为 N 毫米。", "测量记录以厘米填写，现在要把同一长度登记到毫米栏。其中这项长度的数值是43；毫米栏应填多少？请只答：换算结果为 N 毫米。"},
		{"库存盘点数是23件，库存目标是91件。请确定从现有件数补到目标件数尚缺多少件商品。只答“需要补货 N 件。”", "库存目标是91件。库存盘点数是23件。请确定从现有件数补到目标件数尚缺多少件商品。只答“需要补货 N 件。”"},
		{"配色记录确定红颜料用量为17毫升，蓝颜料体积除以红颜料体积必须等于5。这份配色需要的蓝颜料体积是多少毫升？只答“需要蓝颜料 N 毫升。”", "蓝颜料体积除以红颜料体积必须等于5。配色记录确定红颜料用量为17毫升。这份配色需要的蓝颜料体积是多少毫升？只答“需要蓝颜料 N 毫升。”"},
	}
	for index, pair := range forms {
		a, _ := legacyguard.Prove(pair[0])
		b, _ := legacyguard.Prove(pair[1])
		if a == nil || b == nil || a.Relation != b.Relation {
			t.Fatalf("independent clauses did not compose: case=%d a=%v b=%v", index, a, b)
		}
		for _, condition := range []string{"如果下雨则改用其他规则。", "先扣除2件。", "还需说明原因。", "另一批商品也有23件。"} {
			contract := legacyguard.SplitOutput(pair[0])
			question := contract.Body + condition + strings.TrimPrefix(pair[0], contract.Body)
			if proof, _ := legacyguard.Prove(question); proof != nil {
				t.Fatalf("unowned condition accepted: %s", question)
			}
		}
	}
}
