package taskast

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestSemanticASTLogicComposition(t *testing.T) {
	cases := []struct{ kind, body string }{
		{"account_and_quota", "账户现处于未停用状态，可用额度为1081。审核采用完整的双向规则：账户未停用且额度达到1030或更高时允许操作，除此之外一律拒绝。请核验该账户的操作权限。"},
		{"set_membership", "本次申请的数量为13。审核的完整规则是：数量在[7,13,29]中的申请全部通过，数量不在这个集合中的申请全部不通过。请给出本次审核结果。"},
		{"interval_membership", "当前读数是23。判定规则完整规定：从11到37的所有读数均允许，两个端点也允许，其余读数均不允许。请判断当前读数是否允许。"},
		{"elapsed_time", "把任务启动的这一天编号为第0天。启动时钟为22:39，任务随后不间断地持续1780分钟。完成时是第几天的几点几分？"},
		{"linear_tariff", "这件包裹的重量为31千克。运费按以下办法结算：重量在6千克以内（含界限）一律为25元；若超过界限，仍收这笔基础费，并仅对超出的重量按每千克2元另计。应付运费是多少？"},
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			r := semanticASTRun(tc.body, semanticASTLogicGrammars())
			if r.HardReject || len(r.Candidates) != 1 || r.Candidates[0].Kind != tc.kind {
				t.Fatalf("parse %+v; furthest %s", r, astLogicTestFurthest(tc.body, tc.kind))
			}
		})
	}
}

func TestSemanticASTLogicPredicateCombinations(t *testing.T) {
	cases := []struct{ kind, body string }{
		{"account_and_quota", "请判断操作能否获准。获准与“账户未停用，并且可用额度至少为37”完全等价；任一要求不满足都会被拒绝。现有信息是账户未停用，可用额度41。"},
		{"interval_membership", "请核验读数23：允许的充要条件是读数不小于11且不大于37，不满足这个条件便不允许。"},
		{"set_membership", "请检查数量为13的请求能否通过审核。通过审核与请求数量等于集合[7,13,29]中某个值这两件事互为充要条件。"},
		{"linear_tariff", "请依收费规则核算9千克包裹的运费：基础费6元涵盖不超过3千克的重量，重于该界限时，只把多出的千克数乘以2元再加到基础费上。"},
		{"elapsed_time", "从第0天的10:15起连续计时35分钟，任务在计时结束时完成。请确定完成对应的天数和时刻。"},
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			r := semanticASTRun(tc.body, semanticASTLogicGrammars())
			if r.HardReject || len(r.Candidates) != 1 || r.Candidates[0].Kind != tc.kind {
				t.Fatalf("parse %+v; furthest %s", r, astLogicTestFurthest(tc.body, tc.kind))
			}
		})
	}
}

func TestSemanticASTLogicCanonicalAttrsRejectUnknown(t *testing.T) {
	p := &semanticASTState{Facts: map[string]string{"required": "enabled", "actual": "enabled", "cmp": ">=", "minimum": "7", "quota": "9"}, Attrs: map[string]string{"_account_iff": "true", "_account_condition": "true", "_unknown_world_condition": "true"}}
	if astLogicAccountFinish(p) {
		t.Fatal("discarded unverified semantic attr")
	}
	p = &semanticASTState{Facts: map[string]string{"members": "7,9", "request": "7"}, Attrs: map[string]string{"_set_closed": "necessary-only"}}
	if astLogicSetFinish(p) {
		t.Fatal("promoted different closed-policy attribute")
	}
}

func TestSemanticASTLogicRejectUnownedMeaning(t *testing.T) {
	controls := []struct{ kind, body string }{
		{"account_and_quota", "账户未停用，额度为21。允许操作当且仅当账户未停用且额度至少20。请给出操作结果。"},
		{"set_membership", "请求数量为13。数量在[7,13,29]中全部通过，数量不在该集合中全部不通过。请判断结果。"},
		{"interval_membership", "读数为23。从11到37的所有读数均允许，两端也允许，其他值均不允许。请判断结果。"},
		{"elapsed_time", "开始当天编号为第0天，开始时刻为10:15，任务持续35分钟。完成时间是第几天几点几分？"},
		{"linear_tariff", "包裹重量为9千克。重量在3千克以内收6元。超出部分每千克加2元。请给出运费。"},
	}
	for _, tc := range controls {
		t.Run(tc.kind, func(t *testing.T) {
			r := semanticASTRun(tc.body, semanticASTLogicGrammars())
			if r.HardReject || len(r.Candidates) != 1 {
				t.Fatalf("control %+v; furthest %s", r, astLogicTestFurthest(tc.body, tc.kind))
			}
			for _, suffix := range []string{"仅在工作日。", "还要求解释推导。", "另一个账户未停用。", "若更重。"} {
				q := semanticASTRun(tc.body+suffix, semanticASTLogicGrammars())
				if !q.HardReject && len(q.Candidates) > 0 {
					t.Errorf("accepted extra %q", suffix)
				}
			}
		})
	}
}

func TestSemanticASTLogicPolicyAndRoleSafety(t *testing.T) {
	bad := []string{
		"账户未停用，额度为21。只有账户未停用且额度至少20才允许操作。请给出操作结果。",
		"请求数量为13。完整名单为[7,13,29]。仅名单内数量通过审核。请判断结果。",
		"读数为23。仅[11,37]这一含两端的数值段可以获准。请判断结果。",
		"包裹重量为9千克。重量在3千克以内收6元。超出部分每千克加2元。若更重。请给出运费。",
		"包裹重量为9千克。重量在3千克以内收6元。超过时。超出部分每千克加2元。请给出运费。",
		"开始当天编号为第0天。完成时刻为10:15，任务持续35分钟。完成时间是第几天几点几分？",
	}
	for _, body := range bad {
		r := semanticASTRun(body, semanticASTLogicGrammars())
		if !r.HardReject && len(r.Candidates) > 0 {
			t.Errorf("accepted bad %q", body)
		}
	}
}

func TestSemanticASTLogicRolesAndRepeatedTargets(t *testing.T) {
	same := []struct{ a, b string }{
		{"账户未停用，额度为41。允许操作当且仅当账户未停用且额度至少37。请给出操作结果。", "请给出操作结果。额度为41，账户未停用。允许操作当且仅当额度至少37且账户未停用。请核验操作结果。"},
		{"请求数量为13。数量在[7,13,29]中全部通过，数量不在该集合中全部不通过。请判断结果。", "请求数量为13。数量在[29,7,13]中全部通过，数量不在该集合中全部不通过。请判断结果。请给出审核结果。"},
		{"读数为23。从11到37的所有读数均允许，两端也允许，其他值均不允许。请判断结果。", "请核验读数23。允许当且仅当读数不大于37且不小于11。请判断结果。"},
	}
	for _, tc := range same {
		a, b := semanticASTRun(tc.a, semanticASTLogicGrammars()), semanticASTRun(tc.b, semanticASTLogicGrammars())
		if a.HardReject || b.HardReject || len(a.Candidates) != 1 || len(b.Candidates) != 1 || !reflect.DeepEqual(a.Candidates[0].Facts, b.Candidates[0].Facts) || a.Candidates[0].Target != b.Candidates[0].Target {
			t.Errorf("same roles diverged: a=%+v b=%+v", a, b)
		}
	}
	distinct := []struct{ a, b string }{
		{"账户未停用，额度为41。允许操作当且仅当账户未停用且额度至少37。请给出操作结果。", "账户未停用，额度为37。允许操作当且仅当账户未停用且额度至少41。请给出操作结果。"},
		{"开始当天编号为第0天，开始时刻为10:15，任务持续35分钟。求完成时间。", "完成当天编号为第0天，完成时刻为10:15，任务持续35分钟。求开始时间。"},
		{"包裹重量为9千克。重量在3千克以内收6元。超出部分每千克加2元。请给出运费。", "包裹重量为3千克。重量在9千克以内收6元。超出部分每千克加2元。请给出运费。"},
	}
	for _, tc := range distinct {
		a, b := semanticASTRun(tc.a, semanticASTLogicGrammars()), semanticASTRun(tc.b, semanticASTLogicGrammars())
		if a.HardReject || b.HardReject || len(a.Candidates) != 1 || len(b.Candidates) != 1 {
			t.Errorf("missing independent positive a=%+v b=%+v", a, b)
			continue
		}
		if reflect.DeepEqual(a.Candidates[0].Facts, b.Candidates[0].Facts) {
			t.Errorf("different roles merged: %v", a.Candidates[0].Facts)
		}
	}
	bad := []string{
		"开始当天编号为第0天，开始时刻为10:15，任务持续35分钟。求完成时间。求开始时间。",
		"从第0天的10:15起连续计时35分钟，任务持续35分钟。求完成时间。",
		"从第0天的10:15起连续计时35分钟，任务在计时结束后等待2分钟完成。求完成时间。",
		"请核验读数23。允许的充要条件是读数大于11且不大于37。",
		"请依收费规则核算9千克包裹的运费：基础费6元涵盖不超过3千克的重量，重于该界限时，只把全部千克数乘以2元再加到基础费上。",
		"请依收费规则核算9千克包裹的运费：基础费6元涵盖不超过3千克的重量，重于该界限时，只把多出的千克数除以2元再加到基础费上。",
	}
	for _, body := range bad {
		r := semanticASTRun(body, semanticASTLogicGrammars())
		if !r.HardReject && len(r.Candidates) > 0 {
			t.Errorf("unsafe role/scope accepted %q", body)
		}
	}
}

func TestSemanticASTLogicAllAttrsValidated(t *testing.T) {
	states := []struct {
		finish       func(*semanticASTState) bool
		facts, attrs map[string]string
	}{
		{astLogicAccountFinish, map[string]string{"required": "enabled", "actual": "enabled", "cmp": ">=", "minimum": "7", "quota": "9"}, map[string]string{"_account_iff": "true", "_account_condition": "true"}},
		{astLogicSetFinish, map[string]string{"members": "7,9", "request": "7"}, map[string]string{"_set_closed": "true"}},
		{astLogicIntervalFinish, map[string]string{"lower": "7", "upper": "9", "reading": "8"}, map[string]string{"_interval_inside": "true", "_interval_outside": "true", "_interval_closed": "true"}},
		{astLogicTimeFinish, map[string]string{"day": "0", "hour": "3", "minute": "11", "duration": "17", "given": "start", "asked": "end"}, map[string]string{"_time_origin": "start", "_time_elapsed": "true", "_duration_unit": "min"}},
		{astLogicTariffFinish, map[string]string{"base": "3", "fee": "6", "rate": "2", "usage": "9", "unit": "kg"}, map[string]string{"_tariff_base": "true", "_tariff_extra": "true", "_rate_unit": "kg", "_usage_unit": "kg"}},
	}
	for i, tc := range states {
		good := &semanticASTState{Facts: semanticASTCopy(tc.facts), Attrs: semanticASTCopy(tc.attrs)}
		if !tc.finish(good) {
			t.Errorf("valid attrs %d rejected", i)
		}
		bad := &semanticASTState{Facts: semanticASTCopy(tc.facts), Attrs: semanticASTCopy(tc.attrs)}
		bad.Attrs["_extra_world_predicate"] = "true"
		if tc.finish(bad) {
			t.Errorf("unknown semantic attr %d lost at canonical adapter", i)
		}
	}
}

func astLogicTestFurthest(body, kind string) string {
	for _, g := range semanticASTLogicGrammars() {
		if g.Kind != kind {
			continue
		}
		toks, _ := semanticASTTokens(body, g.Lexicon)
		initial := &semanticASTState{Tokens: toks, Facts: map[string]string{}, Attrs: map[string]string{}, targets: map[string]bool{}, entities: map[string]bool{}, typed: map[int]bool{}}
		queue := []*semanticASTState{initial}
		seen := map[string]bool{}
		best := initial
		for len(queue) > 0 && len(seen) < 1024 {
			p := queue[len(queue)-1]
			queue = queue[:len(queue)-1]
			for !p.End() && semanticASTSeparator(p.Peek()) {
				p.Pos++
			}
			k := semanticASTStateKey(p)
			if seen[k] {
				continue
			}
			seen[k] = true
			if p.Pos > best.Pos {
				best = p
			}
			for _, r := range g.Rules {
				plans := [][]int{nil}
				seenPlans := map[string]bool{}
				for len(plans) > 0 && len(seenPlans) < 64 {
					plan := plans[len(plans)-1]
					plans = plans[:len(plans)-1]
					for len(plan) > 0 && plan[len(plan)-1] == 0 {
						plan = plan[:len(plan)-1]
					}
					key := fmt.Sprint(plan)
					if seenPlans[key] {
						continue
					}
					seenPlans[key] = true
					q := p.Clone()
					start := q.Pos
					trace := &semanticASTChoice{plan: plan}
					q.choice = trace
					parsed := r.Parse(q)
					q.choice = nil
					prefix := []int{}
					for index, count := range trace.counts {
						chosen := 0
						if index < len(plan) {
							chosen = plan[index]
						}
						for alternate := 0; alternate < count; alternate++ {
							if alternate != chosen {
								plans = append(plans, append(append([]int{}, prefix...), alternate))
							}
						}
						prefix = append(prefix, chosen)
					}
					if parsed && q.Pos > start {
						queue = append(queue, q)
					}
				}
			}
		}
		var tail []string
		for i := best.Pos; i < len(toks); i++ {
			tail = append(tail, fmt.Sprintf("%s/%s", toks[i].Text, toks[i].Kind))
		}
		return fmt.Sprintf("pos%d/%d facts%v attrs%v tail%s", best.Pos, len(toks), best.Facts, best.Attrs, strings.Join(tail, " "))
	}
	return "unknown-kind"
}
