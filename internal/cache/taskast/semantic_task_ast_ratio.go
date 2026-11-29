package taskast

import (
	"strings"
)

func semanticASTRatioColor(p *semanticASTState, role string) bool {
	var color string
	if p.Take("红色", "红") {
		color = "red"
	} else if p.Take("蓝色", "蓝") {
		color = "blue"
	} else {
		return false
	}
	p.Optional("颜料")
	p.Optional("部分")
	return p.Fact(role, color) && p.Entity("pigment-"+color, "mention")
}

func semanticASTRatioQuantityNoun(p *semanticASTState) {
	p.Optional("的")
	p.Optional("体积", "用量", "量")
}

func semanticASTRatioGiven(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		q.Optional("现", "现在")
		if !semanticASTRatioColor(q, "known_role") {
			return false
		}
		semanticASTRatioQuantityNoun(q)
		q.Optional("已经", "已")
		q.Optional("确定", "量好", "量取")
		q.Optional("，", ",")
		if !semanticASTMathCopula(q) {
			return false
		}
		if _, ok := q.Number("known_n"); !ok {
			return false
		}
		_, ok := q.Unit("known_unit", "volume")
		return ok
	}, func(q *semanticASTState) bool {
		if !q.Take("已准备", "准备", "已用", "量取") {
			return false
		}
		if _, ok := q.Number("known_n"); !ok {
			return false
		}
		if _, ok := q.Unit("known_unit", "volume"); !ok {
			return false
		}
		return semanticASTRatioColor(q, "known_role")
	})
}

func semanticASTRatioEquation(p *semanticASTState) bool {
	p.Optional("请")
	p.Optional("这次", "本次")
	p.Optional("配色", "调色", "配方", "规则")
	p.Optional("要求", "规定", "采用", "按")
	if !semanticASTRatioColor(p, "right") {
		return false
	}
	semanticASTRatioQuantityNoun(p)
	p.Optional("应", "须", "必须", "应当")
	if p.Take("恰好", "正好") {
		if !p.Take("达到", "为", "是", "等于") {
			return false
		}
	} else if !p.Take("等于", "为", "是", "必须是", "应等于", "规定为") {
		return false
	}
	if !semanticASTRatioColor(p, "left") {
		return false
	}
	semanticASTRatioQuantityNoun(p)
	p.Optional("的")
	if p.Take("乘以") {
		if _, ok := p.Number("right_n"); !ok {
			return false
		}
	} else {
		if _, ok := p.Number("right_n"); !ok || !p.Take("倍") {
			return false
		}
	}
	p.Optional("的要求", "的配比")
	return p.Fact("left_n", "1") && p.Attr("ratio_rule", "equality")
}

func semanticASTRatioPer(p *semanticASTState) bool {
	p.Optional("配方", "配色", "调色")
	p.Optional("要求", "规定")
	volumeBasis := p.Take("按体积")
	p.Optional("按", "按照")
	if !p.Take("每") {
		return false
	}
	if _, ok := p.Number("left_n"); !ok {
		return false
	}
	// A recipe part is a dimensionless coefficient; a volume recipe must use
	// the same physical unit on both sides before the units can be canceled.
	q := p.Clone()
	unit, volume := q.Unit("_ratio_left_unit", "volume")
	if volume {
		*p = *q
	} else if _, ok := p.Unit("_ratio_left_unit", "part"); !ok || !volumeBasis {
		return false
	}
	if !semanticASTRatioColor(p, "left") {
		return false
	}
	p.Optional("需", "需要", "要", "应")
	if !p.Take("配", "配制", "加", "加入") {
		return false
	}
	if _, ok := p.Number("right_n"); !ok {
		return false
	}
	if volume {
		other, ok := p.Unit("_ratio_right_unit", "volume")
		if !ok || other != unit {
			return false
		}
	} else if _, ok := p.Unit("_ratio_right_unit", "part"); !ok {
		return false
	}
	if !semanticASTRatioColor(p, "right") {
		return false
	}
	return p.Attr("ratio_rule", "equality") && p.Attr("ratio_basis", "volume")
}

func semanticASTRatioPair(p *semanticASTState) bool {
	p.Optional("配方", "配色", "调色")
	p.Optional("要求", "规定")
	if !semanticASTRatioColor(p, "left") || !p.Take("和", "与", "、", "，", ",") || !semanticASTRatioColor(p, "right") {
		return false
	}
	p.Optional("的")
	if !p.Take("体积") || !p.Take("比", "之比") {
		return false
	}
	if !p.Take("为", "是", "等于") {
		return false
	}
	if _, ok := p.Number("left_n"); !ok {
		return false
	}
	if !p.Take(":", "：", "∶", "比") {
		return false
	}
	if _, ok := p.Number("right_n"); !ok {
		return false
	}
	return p.Attr("ratio_rule", "equality")
}

func semanticASTRatioRequest(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		hasAsk := semanticASTMathAskPrefix(q)
		q.Optional("待配", "所需")
		if !semanticASTRatioColor(q, "ask_role") {
			return false
		}
		semanticASTRatioQuantityNoun(q)
		q.Optional("应", "应当", "需要", "要", "该")
		q.Optional("取", "用", "量取", "加入")
		q.Optional("是", "为")
		if q.Take("多少", "几") {
			q.Unit("ask_unit", "volume")
		} else if !hasAsk {
			return false
		}
		return q.Request("ratio_volume")
	}, func(q *semanticASTState) bool {
		q.Optional("请")
		q.Optional("应", "应当", "需要", "要")
		if !q.Take("取", "用", "量取", "加入") || !q.Take("多少", "几") {
			return false
		}
		if _, ok := q.Unit("ask_unit", "volume"); !ok {
			return false
		}
		if !semanticASTRatioColor(q, "ask_role") {
			return false
		}
		return q.Request("ratio_volume")
	})
}

func semanticASTRatioInputRequest(p *semanticASTState) bool {
	if !semanticASTMathAskPrefix(p) || !p.Take("使用", "用", "量取") {
		return false
	}
	if _, ok := p.Number("known_n"); !ok {
		return false
	}
	if _, ok := p.Unit("known_unit", "volume"); !ok {
		return false
	}
	if !semanticASTRatioColor(p, "known_role") || !p.Take("时") {
		return false
	}
	p.Optional("的")
	if !semanticASTRatioColor(p, "ask_role") {
		return false
	}
	semanticASTRatioQuantityNoun(p)
	return p.Request("ratio_volume")
}

func semanticASTRatioPending(p *semanticASTState) bool {
	if !semanticASTRatioColor(p, "pending_role") || !p.Take("尚未", "还未") || !p.Take("量取", "量好") {
		return false
	}
	return true
}

func semanticASTRatioFinish(p *semanticASTState) bool {
	if p.Attrs["ratio_rule"] != "equality" || !semanticASTMathRequired(p, "left", "right", "left_n", "right_n", "known_role", "known_n", "known_unit", "ask_role") ||
		p.Facts["left"] == p.Facts["right"] || p.Facts["known_role"] == p.Facts["ask_role"] ||
		p.Facts["left_n"] == "0" || p.Facts["right_n"] == "0" || strings.HasPrefix(p.Facts["left_n"], "-") || strings.HasPrefix(p.Facts["right_n"], "-") || strings.HasPrefix(p.Facts["known_n"], "-") {
		return false
	}
	if pending := p.Facts["pending_role"]; pending != "" {
		if pending != p.Facts["ask_role"] || pending == p.Facts["known_role"] {
			return false
		}
		delete(p.Facts, "pending_role")
	}
	if p.Facts["ask_unit"] == "" {
		p.Facts["ask_unit"] = p.Facts["known_unit"]
	}
	if p.Facts["left"] > p.Facts["right"] {
		p.Facts["left"], p.Facts["right"] = p.Facts["right"], p.Facts["left"]
		p.Facts["left_n"], p.Facts["right_n"] = p.Facts["right_n"], p.Facts["left_n"]
	}
	expected := map[string]string{"ratio_rule": "equality", "ratio_basis": "volume"}
	if left, right := p.Attrs["_ratio_left_unit"], p.Attrs["_ratio_right_unit"]; left != "" || right != "" {
		if left != right || left != "ml" && left != "l" && left != "part" {
			return false
		}
		expected["_ratio_left_unit"], expected["_ratio_right_unit"] = left, right
	}
	return p.CanonicalAttrs(expected)
}
