package cache

import (
	"strings"
	"testing"
)

func outputTestFacts(values map[string]string) map[string]string {
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func TestSemanticTaskOutputSplitAndScalarBinding(t *testing.T) {
	length := map[string]string{"value": "12", "source_unit": "cm", "target_unit": "mm"}
	var signature string
	for _, suffix := range []string{
		"请只答：换算结果为 N 毫米。",
		"回复格式固定为“换算结果为 N 毫米。”",
		"输出“换算结果为 N 毫米。”即可。",
		"答复沿用以下格式：换算结果为 N 毫米。",
		"请按此格式答复：换算结果为 N 毫米。",
	} {
		contract := semanticSplitTaskOutput("任务正文。" + suffix)
		if contract.Body != "任务正文。" || !contract.Present || !contract.Valid {
			t.Fatalf("split %q: %#v", suffix, contract)
		}
		got, ok := semanticBindTaskOutput(contract, "length_conversion", length)
		if !ok || got == "" {
			t.Fatalf("bind %q: %q %v", suffix, got, ok)
		}
		if signature != "" && got != signature {
			t.Fatalf("instruction wording changed the same complete renderer: %q", suffix)
		}
		signature = got
	}
	plain := semanticSplitTaskOutput("任务正文。")
	if plain.Present || !plain.Valid || plain.Body != "任务正文。" {
		t.Fatalf("no-format split: %#v", plain)
	}
	if got, ok := semanticBindTaskOutput(plain, "length_conversion", length); !ok || got == signature {
		t.Fatal("unspecified output must remain distinguishable from an exact renderer")
	}
}

func TestSemanticTaskOutputScalarTargetsAndUnits(t *testing.T) {
	cases := []struct {
		name, kind, renderer string
		facts                map[string]string
	}{
		{"area", "rectangle", "面积为 N 平方厘米。", map[string]string{"a": "3", "a_unit": "cm", "b": "4", "b_unit": "cm", "task": "area"}},
		{"perimeter", "rectangle", "周长为 N 厘米。", map[string]string{"a": "3", "a_unit": "cm", "b": "4", "b_unit": "cm", "task": "perimeter"}},
		{"diagonal_squared", "rectangle", "对角线平方为 N 平方厘米。", map[string]string{"a": "3", "a_unit": "cm", "b": "4", "b_unit": "cm", "task": "diagonal_squared"}},
		{"ratio", "volume_ratio", "需要蓝颜料 N 毫升。", map[string]string{"left": "red", "left_n": "1", "right": "blue", "right_n": "2", "known_role": "red", "known_n": "12", "known_unit": "ml", "ask_role": "blue", "ask_unit": "ml"}},
		{"inventory", "inventory", "需要补货 N 件。", map[string]string{"stock": "12", "target": "20"}},
		{"tariff", "linear_tariff", "运费为 N 元。", map[string]string{"base": "2", "fee": "5", "rate": "3", "usage": "10", "unit": "kg", "money": "cny"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			contract := semanticSplitTaskOutput("任务正文。答复沿用以下格式：" + test.renderer)
			if _, ok := semanticBindTaskOutput(contract, test.kind, test.facts); !ok {
				t.Fatal("complete scalar contract rejected")
			}
			wrong := outputTestFacts(test.facts)
			switch test.kind {
			case "rectangle":
				wrong["output_unit"] = "mm2"
			case "volume_ratio":
				wrong["ask_role"] = "red"
			case "inventory":
				wrong["target"] = "?"
			case "linear_tariff":
				wrong["money"] = "usd"
			}
			if _, ok := semanticBindTaskOutput(contract, test.kind, wrong); ok {
				t.Fatal("conflicting output role/unit was accepted")
			}
		})
	}
	rect := cases[0].facts
	for _, renderer := range []string{"面积为 N 平方毫米。", "周长为 N 平方厘米。", "面积为 N 厘米。"} {
		contract := semanticSplitTaskOutput("任务正文。答复沿用以下格式：" + renderer)
		if _, ok := semanticBindTaskOutput(contract, "rectangle", rect); ok {
			t.Fatalf("unsupported conversion/target accepted: %s", renderer)
		}
	}
	mixed := outputTestFacts(rect)
	mixed["b_unit"] = "m"
	contract := semanticSplitTaskOutput("任务正文。答复沿用以下格式：面积为 N 平方厘米。")
	if _, ok := semanticBindTaskOutput(contract, "rectangle", mixed); ok {
		t.Fatal("mixed-unit conversion was accepted")
	}
}

func TestSemanticTaskOutputDecisionEchoAndAllBranches(t *testing.T) {
	interval := "允许：读数 12，允许的闭区间为 [10, 20]。"
	facts := map[string]string{"lower": "10", "upper": "20", "reading": "12", "closed_lower": "true", "closed_upper": "true", "policy": "allow"}
	var signature string
	for _, suffix := range []string{
		"按“" + interval + "”或将开头换成“不允许”回复。",
		"答复沿用以下格式：" + interval + "不允许时仅把开头的允许改为不允许。",
	} {
		contract := semanticSplitTaskOutput("任务正文。" + suffix)
		got, ok := semanticBindTaskOutput(contract, "interval_membership", facts)
		if !ok || !strings.Contains(got, "不允许") {
			t.Fatalf("both bound branches missing: %q", got)
		}
		if signature != "" && signature != got {
			t.Fatal("same interval renderer did not canonicalize")
		}
		signature = got
	}
	for _, mutation := range []map[string]string{
		{"lower": "9"}, {"reading": "13"}, {"closed_upper": "false"}, {"policy": "deny"},
	} {
		wrong := outputTestFacts(facts)
		for key, value := range mutation {
			wrong[key] = value
		}
		c := semanticSplitTaskOutput("任务正文。答复沿用以下格式：" + interval + "不允许时仅把开头的允许改为不允许。")
		if _, ok := semanticBindTaskOutput(c, "interval_membership", wrong); ok {
			t.Fatal("conflicting interval echo/predicate accepted")
		}
	}
	set := "通过：请求数量 5，允许集合为 [3, 5, 8]。"
	sf := map[string]string{"members": "3,5,8", "request": "5", "policy": "allow"}
	sc := semanticSplitTaskOutput("任务正文。输出“" + set + "”；若不通过，将开头写成“不通过”。")
	if _, ok := semanticBindTaskOutput(sc, "set_membership", sf); !ok {
		t.Fatal("complete set renderer rejected")
	}
	withMarker := semanticSplitTaskOutput("任务正文。答案格式为“" + set + "”；若不通过，将开头写成“不通过”。")
	if withMarker.Body != "任务正文。" || !withMarker.Valid {
		t.Fatal("complete format marker was mistaken for a later branch instruction")
	}
	if a, aok := semanticBindTaskOutput(sc, "set_membership", sf); aok {
		if b, bok := semanticBindTaskOutput(withMarker, "set_membership", sf); !bok || a != b {
			t.Fatal("format marker changed a complete renderer")
		}
	}
	sf["members"] = "3,5,9"
	if _, ok := semanticBindTaskOutput(sc, "set_membership", sf); ok {
		t.Fatal("unbound whitelist echo accepted")
	}
}

func TestSemanticTaskOutputAccountIFFAndCompleteRenderer(t *testing.T) {
	allow := "允许操作：账户未停用，额度 12 满足不少于 10 的要求。"
	disabled := "拒绝操作：账户已停用。"
	insufficient := "拒绝操作：账户未停用，但额度 12 低于 10 的要求。"
	facts := map[string]string{"minimum": "10", "quota": "12", "required": "enabled", "actual": "enabled", "cmp": ">=", "scope": "iff"}
	forms := []string{
		"满足规则时答“" + allow + "”；已停用时答“" + disabled + "”；其余情况答“" + insufficient + "”",
		"答复沿用以下格式：" + allow + "若已停用则为“" + disabled + "”；若未停用但额度不足则为“" + insufficient + "”",
	}
	var signature string
	for _, form := range forms {
		c := semanticSplitTaskOutput("任务正文。" + form)
		got, ok := semanticBindTaskOutput(c, "account_and_quota", facts)
		if !ok || !strings.Contains(got, "disabled-first") {
			t.Fatalf("complete conditional renderer rejected: %#v", c)
		}
		if signature != "" && got != signature {
			t.Fatal("same three renderers differ by instruction wording")
		}
		signature = got
	}
	for _, scope := range []string{"necessary", "sufficient", "?"} {
		wrong := outputTestFacts(facts)
		wrong["scope"] = scope
		if _, ok := semanticBindTaskOutput(semanticSplitTaskOutput("任务正文。"+forms[1]), "account_and_quota", wrong); ok {
			t.Fatalf("format promoted %s predicate to iff", scope)
		}
	}
	conflict := strings.Replace(forms[1], "低于 10", "低于 11", 1)
	if _, ok := semanticBindTaskOutput(semanticSplitTaskOutput("任务正文。"+conflict), "account_and_quota", facts); ok {
		t.Fatal("an unused branch's conflicting threshold was dropped")
	}
}

func TestSemanticTaskOutputRelativeTime(t *testing.T) {
	facts := map[string]string{"day": "0", "hour": "23", "minute": "50", "duration": "20", "given": "start", "asked": "end"}
	c := semanticSplitTaskOutput("任务正文。使用 24 小时制并输出“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”")
	if _, ok := semanticBindTaskOutput(c, "elapsed_time", facts); !ok || c.Body != "任务正文。" {
		t.Fatalf("relative completion renderer rejected: %#v", c)
	}
	for _, mutation := range []map[string]string{{"day": "1"}, {"given": "end"}, {"asked": "start"}, {"minute": "60"}, {"duration": "1/2"}} {
		wrong := outputTestFacts(facts)
		for key, value := range mutation {
			wrong[key] = value
		}
		if _, ok := semanticBindTaskOutput(c, "elapsed_time", wrong); ok {
			t.Fatal("unbound/unsupported time contract accepted")
		}
	}
}

func TestSemanticTaskOutputUnknownSuffixNeverFallsBack(t *testing.T) {
	for _, suffix := range []string{
		"答复沿用以下格式：结果为 N 毫米。且周末不允许。",
		"答复沿用以下格式：若工作日则结果为 N 毫米。",
		"答复沿用以下格式：结果为 N 毫米。并解释过程。",
		"答复沿用以下格式：{\"result\":N}",
		"请只答：结果为 N 毫米。再输出库存。",
		"回复格式固定为“结果为 N 毫米。",
		"答案格式另行约定。",
		"仅输出数字。",
	} {
		c := semanticSplitTaskOutput("任务正文。" + suffix)
		if !c.Present || c.Valid {
			t.Fatalf("unknown output contract lost: %#v", c)
		}
		if _, ok := semanticBindTaskOutput(c, "length_conversion", map[string]string{"value": "12", "source_unit": "cm", "target_unit": "mm"}); ok {
			t.Fatal("invalid explicit format fell back to body")
		}
	}
}
