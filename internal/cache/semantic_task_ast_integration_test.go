package cache

import (
	"encoding/json"
	"maas-smart-gateway/internal/cache/legacyguard"
	"strings"
	"testing"
)

func TestSemanticASTBodyWhitespaceKeepsOutputLiteral(t *testing.T) {
	q := "矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方厘米。”"
	control, _ := legacyguard.Prove(q)
	if control == nil {
		t.Fatal("control task")
	}
	spaced := "矩形长19厘米、\n宽7厘米。\n请填写面积数值。只输出“面积为 N 平方厘米。”"
	got, _ := legacyguard.Prove(spaced)
	if got == nil || got.Relation != control.Relation {
		t.Fatal("proof-only body line separator changed task")
	}
	for _, changed := range []string{
		"矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方毫米。”",
		"矩形长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N\n平方厘米。”",
		"矩形长19厘米、宽7厘米。请填写面积数值并说明推导。只输出“面积为 N 平方厘米。”",
		"它的长19厘米、宽7厘米。请填写面积数值。只输出“面积为 N 平方厘米。”",
	} {
		view, _ := legacyguard.Prove(changed)
		if view != nil {
			t.Fatalf("unproved body/output accepted: %q", changed)
		}
	}
}

func TestSemanticASTLimitCannotFallBackAcrossCacheAdapter(t *testing.T) {
	for _, body := range []string{strings.Repeat("矩形", 1100), strings.Repeat("请计算面积。", 180), strings.Repeat("同一", 2000)} {
		if view, _ := legacyguard.Prove(body + "只输出“面积为 N 平方厘米。”"); view != nil {
			t.Fatal("limit was bypassed by compatibility parser")
		}
	}
}

func TestTaskASTCanBeDisabledForARealEntry(t *testing.T) {
	question := "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出一个整数。"
	raw, _ := json.Marshal([]map[string]string{{"role": "user", "content": question}})
	input := SemanticInput{NormalizedMessages: raw}
	enabled := (&semanticCache{}).entryFrom(input, true)
	disabled := (&semanticCache{opts: SemanticOptions{DisableTaskAST: true}}).entryFrom(input, true)
	if enabled.Question != question || !disabled.disableTaskAST {
		t.Fatalf("invalid fixture or missing entry mode: %q", enabled.Question)
	}
	on, proved := semanticClosedTaskProjection(enabled)
	off, _ := semanticClosedTaskProjection(disabled)
	if !proved || on.Structured == nil || off.Structured != nil {
		t.Fatalf("symbolic result: enabled=%+v disabled=%+v", on, off)
	}
}
