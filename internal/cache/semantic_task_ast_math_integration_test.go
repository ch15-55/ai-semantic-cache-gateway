package cache

import (
	"testing"

	"maas-smart-gateway/internal/cache/legacyguard"
)

func TestSemanticASTMathActualEntryEntityAndOutput(t *testing.T) {
	body := "这块矩形长19厘米、宽7厘米，求面积。"
	footer := "只输出“面积为 N 平方厘米。”"
	if view, recognized := legacyguard.Prove(body + footer); !recognized || view == nil {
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
		if view, _ := legacyguard.Prove(question); view != nil {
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
		if view, recognized := legacyguard.Prove(body + footer); view == nil || !recognized {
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
		if view, _ := legacyguard.Prove(body + footer); view != nil {
			t.Fatalf("unproved forecast/current/minimum became desired goal: %s", body)
		}
	}
}
