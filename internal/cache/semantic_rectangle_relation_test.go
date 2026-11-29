package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"strings"
	"testing"
)

func TestSemanticRectangleRelationsBindDimensionsAndRequestedUnits(t *testing.T) {
	base := "长方形长 17 厘米、宽 9 厘米，求面积，单位用平方厘米。"
	identity := legacyguard.Relation(base)
	if identity == "" || identity == "?" {
		t.Fatal("complete rectangle task was not bound")
	}
	for _, question := range []string{
		"长方形长 17 厘米、宽 9 厘米，求对角线长度的平方，单位用平方厘米。",
		"长方形长 17 厘米、宽 9 厘米，求周长，单位用厘米。",
		"长方形长 17 毫米、宽 9 厘米，求面积，单位用平方厘米。",
		"长方形长 17 厘米、宽 9 毫米，求面积，单位用平方厘米。",
		"长方形长 17 厘米、宽 9 厘米，求面积，单位用平方米。",
	} {
		other := legacyguard.Relation(question)
		if other == "" || other == "?" || other == identity {
			t.Fatal("a different target, edge role, or unit did not have its own complete relation")
		}
		if semanticSlotMismatch(extractSlots(base), extractSlots(question)) == semanticSlotMatch {
			t.Fatal("a changed rectangle task passed the hard gate")
		}
	}
	for _, question := range []string{
		"长方形长 9 厘米、宽 17 厘米，求面积，单位用平方厘米。",
		"已知矩形宽 9 厘米而长 17 厘米，面积应为多少平方厘米？",
		"请给出面积的数值，使用平方厘米作单位；图形为长 17 厘米、宽 9 厘米的长方形。",
		"长方形长 17.0 cm、宽 9.0 cm，求面积，单位用 cm^2。",
		"长方形长 17 cm、宽 9 cm，求面积，单位用 cm²。",
		"长方形长 17 cm、宽 9 cm，求面积，单位用 cm2。",
	} {
		if got := legacyguard.Relation(question); got != identity {
			t.Fatalf("explicit equivalent units/roles changed the task: %q", got)
		}
	}
}

func TestSemanticRectangleRelationsRejectUnsupportedGeometry(t *testing.T) {
	for _, question := range []string{
		"长方形长 17 厘米、宽 9 厘米，求对角线长度，单位用厘米。",
		"长方形长 17 厘米、宽 9 厘米，求面积的平方，单位用平方厘米。",
		"长方形长 17 厘米、宽 9 厘米，求这两条给定边长度的绝对差，单位用厘米。",
		"长方形长 17 厘米、宽 9 厘米，求周长的一半，单位用厘米。",
		"长方形长 17 厘米、宽 9 厘米，求面积和周长，单位用平方厘米。",
		"长方形长 17 厘米、宽 9 厘米，求面积，单位用平方厘米。请扣除孔洞。",
		"长方形长 17 厘米、宽 9 厘米，求面积，单位用平方厘米，但有一个缺角。",
		"长方形长 17 厘米、宽 9 厘米，求面积，单位用厘米。",
		"长方形长 17 厘米、宽 9 厘米，求周长，单位用平方厘米。",
		"长方形长 0 厘米、宽 9 厘米，求面积，单位用平方厘米。",
		"长方形长 -17 厘米、宽 9 厘米，求面积，单位用平方厘米。",
		"长方形长 17 英寸、宽 9 英寸，求面积，单位用平方英寸。",
		"长方形长 17 CM、宽 9 CM，求面积，单位用 CM2。",
		"长方形长 17 厘米，求面积，单位用平方厘米。",
		"长方形的面积为 17 平方厘米，求周长，单位用厘米。",
	} {
		if got := legacyguard.Relation(question); got != "?" {
			t.Fatalf("unsupported detected geometry was normalized: %q", got)
		}
		if slots := extractSlots(question); semanticSlotMismatch(slots, slots) != semanticSlotMissing {
			t.Fatal("ambiguous geometry matched itself")
		}
	}
	for _, question := range []string{
		"长方形面积的公式是什么？",
		"矩形周长和对角线平方的关系如何证明？",
		"如何计算长方形面积并换算成平方米？",
		"矩形有 4 个直角，如何证明对角线性质？",
		"长方体的体积公式是什么？",
	} {
		if got := legacyguard.Relation(question); got != "" {
			t.Fatal("ordinary geometry knowledge question became a numeric task")
		}
	}
}

func TestSemanticRectangleRelationsDeriveFromLegacyQuestions(t *testing.T) {
	for _, pair := range semanticIndependentRelationPairs {
		if !strings.HasPrefix(pair.name, "rectangle_") {
			continue
		}
		entry := semanticEntryFrom(stage1TestInput("tenant-a", pair.source), "kb-r1", 128)
		entry.ID = pair.name
		delete(entry.Slots, string(slotTaskRelation))
		opts := DefaultStage1Options()
		opts.LocalBudget = 0
		index := newSemanticIndex(opts)
		index.load([]semanticEntry{entry})
		query := semanticEntryFrom(stage1TestInput("tenant-a", pair.paraphrase), "kb-r1", 128)
		if plan := index.plan(query); plan.Verdict != stage1Candidates || len(plan.CandidateIDs) != 1 || plan.CandidateIDs[0] != entry.ID {
			t.Fatalf("legacy payload lost the equivalent task: %+v", plan)
		}
		// A stale or forged serialized identity must not overwrite what this
		// candidate's actual question asks, including outside stage-one planning.
		entry.Question = pair.opposite
		entry.Slots[string(slotTaskRelation)] = legacyguard.Relation(pair.source)
		derived := semanticEntryQuestionFactSlots(entry)
		if derived[string(slotTaskRelation)] != legacyguard.Relation(pair.opposite) || semanticSlotMismatch(query.Slots, derived) == semanticSlotMatch {
			t.Fatal("stale rectangle relation escaped candidate-side recomputation")
		}
	}
}
