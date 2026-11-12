package cache

import (
	"fmt"
	"strings"
	"testing"
)

func TestSemanticASTLogicRecordRoles(t *testing.T) {
	for _, n := range []int{13, 3786, 9001} {
		footer := fmt.Sprintf("输出“通过：请求数量 %d，允许集合为 [7, %d, 9901]。”；若不通过，将开头写成“不通过”。", n, n)
		anchor := fmt.Sprintf("请求数量为%d。数量在[7,%d,9901]中全部通过，数量不在该集合中全部不通过。请判断结果。", n, n) + footer
		bodies := []string{
			fmt.Sprintf("数量审核的完整允许名单为 [7, %d, 9901]。一个请求当且仅当它的数量是名单中的某个值才通过；未列出的任何数量都不通过。本次提交数量 %d，请确定审核结果。", n, n),
			fmt.Sprintf("此次要检查数量为 %d 的请求。可通过的数量恰好只有集合 [7, %d, 9901] 内的全部元素，没有其他允许值；属于这个集合就通过，不属于就不通过。请作出判断。", n, n),
		}
		for i, body := range bodies {
			assertRecordSameTask(t, fmt.Sprintf("set-%d-%d", n, i), anchor, body+footer)
			for _, extra := range []string{"还要求数量为偶数。", "另一个请求数量为8。", "只在周末允许。", "也允许9999。"} {
				if view, _ := semanticTaskV5Proof(body + extra + footer); view != nil {
					t.Errorf("accepted unowned set condition %q", extra)
				}
			}
		}
	}
	for _, clock := range []struct{ h, m, duration int }{{22, 39, 1780}, {0, 0, 1}, {9, 57, 3007}} {
		footer := "只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。"
		anchor := fmt.Sprintf("开始当天编号为第0天，开始时刻为%02d:%02d，任务持续%d分钟。完成时间是第几天几点几分？", clock.h, clock.m, clock.duration) + footer
		bodies := []string{
			fmt.Sprintf("将任务开始所在的日期编号为第 0 天，开始钟面时间为 %02d:%02d。从这个时刻连续运行 %d 分钟后即完成；请把完成时刻写成日期编号以及时、分。", clock.h, clock.m, clock.duration),
			fmt.Sprintf("时间轴以开始当天为第 0 天。任务起点在该天 %02d:%02d，完成点在起点之后 %d 分钟，中途连续计时。请算出完成点的天数编号和钟面时刻。", clock.h, clock.m, clock.duration),
		}
		for i, body := range bodies {
			assertRecordSameTask(t, fmt.Sprintf("time-%d-%d", clock.h, i), anchor, body+footer)
			for _, extra := range []string{"暂停10分钟。", "另一个任务在第1天开始。", "仅在周末运行。", "还需解释过程。"} {
				if view, _ := semanticTaskV5Proof(body + extra + footer); view != nil {
					t.Errorf("accepted unowned temporal constraint %q", extra)
				}
			}
		}
	}
}

func TestSemanticASTLogicRecordRejectsMissingOrContradictoryRoles(t *testing.T) {
	setFooter := "输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。"
	set := "数量审核的完整允许名单为 [7,13,29]。一个请求当且仅当它的数量是名单中的某个值才通过；未列出的任何数量都不通过。本次提交数量13，请确定审核结果。"
	timeFooter := "只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。"
	time := "将任务开始所在的日期编号为第0天，开始钟面时间为22:39。从这个时刻连续运行1780分钟后即完成；请把完成时刻写成日期编号以及时、分。"
	bad := []struct{ question, name string }{
		{strings.Replace(set, "当且仅当", "仅当", 1) + setFooter, "necessary-only-clause"},
		{strings.Replace(set, "一个请求", "两个请求", 1) + setFooter, "multiple-rule-subjects"},
		{strings.Replace(set, "完整允许名单", "示例名单", 1) + setFooter, "nonclosed-list"},
		{strings.Replace(set, "某个值才通过", "某个值才不通过", 1) + setFooter, "reversed-policy"},
		{strings.Replace(time, "开始钟面时间", "完成钟面时间", 1) + timeFooter, "wrong-given-event"},
		{strings.Replace(time, "22:39", "22:60", 1) + timeFooter, "invalid-clock"},
		{strings.Replace(time, "1780分钟", "1780千克", 1) + timeFooter, "wrong-duration-unit"},
		{strings.Replace(time, "完成时刻写成", "开始时刻写成", 1) + timeFooter, "same-event-request"},
		{"任务起点在该天22:39，完成点在起点之后1780分钟，中途连续计时。请算出完成点的天数编号和钟面时刻。" + timeFooter, "footer-cannot-supply-origin"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if view, _ := semanticTaskV5Proof(tc.question); view != nil {
				t.Fatalf("proved invalid task: %+v", view)
			}
		})
	}
}

func assertRecordSameTask(t *testing.T, name, anchor, question string) {
	t.Helper()
	a, _ := semanticTaskV5Proof(anchor)
	b, _ := semanticTaskV5Proof(question)
	if a == nil || b == nil || a.relation != b.relation {
		t.Errorf("%s: task proof differs; anchor=%+v query=%+v", name, a, b)
	}
}

func TestSemanticASTLogicRecordHardClauseSurvivesUnknownRemainder(t *testing.T) {
	cases := []string{
		"数量审核的完整允许名单为[2,13,29]。两个请求当且仅当它的数量是名单中的某个值才通过。尚需办理登记。",
		"将任务开始所在的日期编号为第0天，开始钟面时间为10:15。从这个时刻连续运行1小时后即完成；请把完成时刻写成日期编号以及时、小时。尚需办理登记。",
	}
	for _, body := range cases {
		r := semanticASTRun(body, semanticASTAllGrammars())
		if !r.HardReject || r.Reason != "proven_contradiction" {
			t.Errorf("known invalid clause escaped into unknown: %+v", r)
		}
	}
}
