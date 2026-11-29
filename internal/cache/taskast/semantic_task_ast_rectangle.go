package taskast

import (
	"strings"
)

func semanticASTRectNoun(p *semanticASTState, required bool) bool {
	if p.Take("它", "其") {
		p.Optional("的")
		return p.Ref("rectangle")
	}
	mode, ok := semanticASTMathObjectPrefix(p, "块", "张", "片", "个")
	if !ok {
		return false
	}
	p.Optional("平面")
	if !p.Take("矩形", "长方形") {
		return !required && mode == "mention"
	}
	p.Optional("纸板", "薄片", "卡片", "材料", "区域", "边框", "板")
	p.Optional("的")
	return p.Entity("rectangle", mode) && p.Attr("shape", "rectangle")
}

func semanticASTRectEntity(p *semanticASTState) bool {
	if p.Take("的") {
		if !semanticASTMathRequired(p, "a", "a_unit", "b", "b_unit") || !p.Ref("rectangle") || !p.Take("矩形", "长方形") {
			return false
		}
		p.Optional("纸板", "薄片", "卡片", "材料", "区域", "边框", "板")
		return p.Attr("shape", "rectangle")
	}
	semanticASTMathIntro(p)
	p.Optional("对象")
	p.Optional("是")
	return semanticASTRectNoun(p, true)
}

func semanticASTRectDimension(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	p.Optional("且", "并且")
	if p.Take("其中") && !p.Ref("rectangle") {
		return false
	}
	start := p.Clone()
	if !semanticASTRectNoun(p, false) {
		return false
	}
	if p.Pos == start.Pos {
		p.Entity("rectangle", "mention")
	}
	var value, unit string
	switch {
	case p.Take("长", "长度"):
		value, unit = "a", "a_unit"
	case p.Take("宽", "宽度"):
		value, unit = "b", "b_unit"
	default:
		return false
	}
	p.Optional("的")
	p.Optional("为", "是", "有", "量得", "测得")
	if _, ok := p.Number(value); !ok {
		return false
	}
	if _, ok := p.Unit(unit, "length"); !ok {
		return false
	}
	return true
}

func semanticASTRectPair(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	if !p.End() && p.Tokens[p.Pos].Kind != "number" {
		if !semanticASTRectNoun(p, false) {
			return false
		}
	}
	if n, ok := p.Number("_pair_count"); !ok || n != "2" {
		return false
	}
	p.Optional("条")
	adjacent := p.Take("邻边", "相邻边")
	if !adjacent {
		p.Optional("相邻")
		if !p.Take("边") {
			return false
		}
	}
	p.Optional("的")
	p.Optional("长度")
	if !p.Take("分别") {
		return false
	}
	p.Optional("长", "为", "是")
	if _, ok := p.Number("a"); !ok {
		return false
	}
	if _, ok := p.Unit("a_unit", "length"); !ok {
		return false
	}
	if !p.Take("和", "与", "、", "，", ",") {
		return false
	}
	if _, ok := p.Number("b"); !ok {
		return false
	}
	if _, ok := p.Unit("b_unit", "length"); !ok {
		return false
	}
	if adjacent {
		p.Attr("explicit_adjacent", "true")
	}
	p.Attr("unlabeled_pair", "true")
	return true
}

func semanticASTRectLabeledPair(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	if !semanticASTRectNoun(p, false) {
		return false
	}
	if !p.Take("长", "长度") || !p.Take("和", "与", "、", "，", ",") || !p.Take("宽", "宽度") {
		return false
	}
	p.Optional("的")
	if !p.Take("分别") {
		return false
	}
	p.Optional("为", "是")
	if _, ok := p.Number("a"); !ok {
		return false
	}
	if _, ok := p.Unit("a_unit", "length"); !ok {
		return false
	}
	if !p.Take("和", "与", "、", "，", ",") {
		return false
	}
	if _, ok := p.Number("b"); !ok {
		return false
	}
	if _, ok := p.Unit("b_unit", "length"); !ok {
		return false
	}
	return p.Entity("rectangle", "mention")
}

func semanticASTRectRelativeOpen(p *semanticASTState) bool {
	n, ok := p.Number("_object_count")
	if !ok || n != "1" || !p.Take("块", "张", "片", "个") {
		return false
	}
	if p.Peek() != "长" && p.Peek() != "长度" && p.Peek() != "宽" && p.Peek() != "宽度" {
		return false
	}
	return p.Entity("rectangle", "declare")
}

func semanticASTRectTarget(p *semanticASTState) (string, bool) {
	if p.Take("各") {
		p.Optional("条")
		if !p.Take("边") || !p.Take("长度", "长") {
			return "", false
		}
		p.Optional("的")
		if !p.Take("总和") {
			return "", false
		}
		return "perimeter", true
	}
	if p.Take("面积") {
		return "area", true
	}
	if p.Take("周长") {
		return "perimeter", true
	}
	if p.Take("对角线") {
		p.Optional("长度")
		p.Optional("的")
		if !p.Take("平方") {
			return "", false
		}
		return "diagonal_squared", true
	}
	return "", false
}

func semanticASTRectRequest(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		hasAsk := semanticASTMathAskPrefix(q)
		if !semanticASTRectNoun(q, false) {
			return false
		}
		q.Optional("所占", "占用", "覆盖")
		q.Optional("的")
		target, ok := semanticASTRectTarget(q)
		if !ok {
			return false
		}
		tail := semanticASTMathAskTail(q)
		if !hasAsk && !tail {
			return false
		}
		// An explicit requested dimension belongs to the task, not to prose.
		if _, ok := q.Unit("output_unit", "area"); !ok {
			q.Unit("output_unit", "length")
		}
		return q.Fact("task", target) && q.Request(target)
	}, func(q *semanticASTState) bool {
		if q.Facts["task"] == "" {
			return false
		}
		q.Optional("要", "需要")
		q.Optional("记下", "填写", "给出")
		q.Optional("的")
		if !q.Take("所求数值", "数值", "结果", "值") {
			return false
		}
		if !semanticASTMathAskTail(q) {
			return false
		}
		return q.Request(q.Facts["task"])
	})
}

func semanticASTRectTraversal(p *semanticASTState) bool {
	if !p.Take("沿", "沿着", "绕") {
		return false
	}
	if !semanticASTRectNoun(p, true) {
		return false
	}
	p.Optional("的")
	if !p.Take("边界", "周围") {
		return false
	}
	p.Optional("完整")
	if !p.Take("走", "走完") {
		return false
	}
	n, ok := p.Number("_turns")
	if !ok || n != "1" {
		return false
	}
	if _, ok := p.Unit("_turn_unit", "turn"); !ok {
		return false
	}
	return p.Fact("task", "perimeter") && p.Request("perimeter")
}

func semanticASTRectUnit(p *semanticASTState) bool {
	p.Optional("请")
	if p.Take("用", "以") {
		if _, ok := p.Unit("output_unit", "area"); !ok {
			if _, ok = p.Unit("output_unit", "length"); !ok {
				return false
			}
		}
		if !p.Take("计", "表示") {
			return false
		}
		target, ok := semanticASTRectTarget(p)
		return ok && p.Fact("task", target) && p.Request(target)
	}
	if !p.Take("单位") || !p.Take("用", "为", "是") {
		return false
	}
	if _, ok := p.Unit("output_unit", "area"); ok {
		return true
	}
	_, ok := p.Unit("output_unit", "length")
	return ok
}

func semanticASTRectFinish(p *semanticASTState) bool {
	if p.Attrs["shape"] != "rectangle" || !semanticASTMathRequired(p, "a", "a_unit", "b", "b_unit", "task") ||
		p.Facts["a"] == "0" || p.Facts["b"] == "0" || strings.HasPrefix(p.Facts["a"], "-") || strings.HasPrefix(p.Facts["b"], "-") {
		return false
	}
	if p.Attrs["unlabeled_pair"] == "true" && p.Attrs["explicit_adjacent"] != "true" &&
		PhysicalLength(p.Facts["a"], p.Facts["a_unit"]).Cmp(PhysicalLength(p.Facts["b"], p.Facts["b_unit"])) == 0 {
		return false
	}
	if p.Facts["a"]+"\x00"+p.Facts["a_unit"] > p.Facts["b"]+"\x00"+p.Facts["b_unit"] {
		p.Facts["a"], p.Facts["b"] = p.Facts["b"], p.Facts["a"]
		p.Facts["a_unit"], p.Facts["b_unit"] = p.Facts["b_unit"], p.Facts["a_unit"]
	}
	return p.CanonicalAttrs(map[string]string{"_object_count": "1", "shape": "rectangle", "_pair_count": "2", "explicit_adjacent": "true", "unlabeled_pair": "true", "_turns": "1", "_turn_unit": "turn"})
}
