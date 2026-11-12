package cache

import (
	"strings"
	"testing"
)

func TestClosedIntervalRedundantEndpointCountDoesNotRejectParaphrase(t *testing.T) {
	query := extractSlots("合格范围含下限 3 与上限 14，当前为 6，能通过吗？说明当前值及范围。")
	for _, phrase := range []string{"两端都包含", "两端均包含"} {
		anchor := extractSlots("允许读数的闭区间是 [3, 14]，" + phrase + "。读数 6 是否允许？请同时给出读数和区间。")
		if semanticSlotMismatch(query, anchor) != semanticSlotMatch {
			t.Fatalf("redundant endpoint count rejected the same interval: query=%v anchor=%v", query, anchor)
		}
	}
}

func TestClosedIntervalExceptionPreservesRealQuantitiesAndBoundaries(t *testing.T) {
	for _, text := range []string{
		"闭区间是 [2, 14]，两端都包含。读数 6 是否允许？",
		"链路两端均包含设备，每端连接 3 个端口。",
		"两台设备分别执行 3 加 14。",
		"两台设备分别执行 3 乘 14。",
		"闭区间是 [3, 14]，两端都包含 2 个端口。",
		"开区间是 (3, 14)，两端都包含。",
		"闭区间是 [3, 14]。设备说明两端都包含。",
		"闭区间是 [3, 14]，两端都不包含。",
	} {
		if !containsString(strings.Split(extractSlots(text)["quantity"], "|"), "2") {
			t.Fatal("the interval exception removed a real or unsupported endpoint quantity")
		}
	}
	closed := extractSlots("允许读数的闭区间是 [3, 14]，两端都包含。读数 3 是否允许？")
	for _, different := range []string{
		"允许读数的开区间是 (3, 14)，两端都不包含。读数 3 是否允许？",
		"允许读数的区间是 [3, 14)，不包含上端点。读数 3 是否允许？",
		"允许读数的闭区间是 [3, 15]，两端均包含。读数 3 是否允许？",
	} {
		if semanticSlotMismatch(extractSlots(different), closed) == semanticSlotMatch {
			t.Fatal("a changed interval or endpoint-inclusion rule passed the slot gate")
		}
	}
}

func TestSameNumbersDifferentOperationsKeepCompetingAnswers(t *testing.T) {
	// These are deliberately different answers, even when the quantity bag is
	// identical. This narrow interval fix does not claim to parse arithmetic or
	// conversion direction; end-to-end quality still needs scored hard negatives.
	for _, answers := range [][2]string{{"3 + 14 = 17", "3 * 14 = 42"}, {"3 cm = 30 mm", "3 mm = 0.3 cm"}} {
		candidates := []semanticCandidate{}
		for i, answer := range answers {
			value := semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":"` + answer + `"},"finish_reason":"stop"}]`)
			candidates = append(candidates, semanticCandidate{entry: semanticEntry{Value: value}, score: .95 - float64(i)*.01})
		}
		if semanticMargin(candidates) >= .08 {
			t.Fatal("different operations or unit directions lost their answer competition")
		}
	}
}
