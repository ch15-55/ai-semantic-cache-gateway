package taskast

import (
	"math/big"
)

// Set and interval productions share decision predicates but keep their
// domains separate. A reference never supplies a missing domain.
func astLogicSetHeader(p *semanticASTState) bool      { return astLogicDecisionHeader(p, "set") }
func astLogicIntervalHeader(p *semanticASTState) bool { return astLogicDecisionHeader(p, "interval") }
func astLogicDecisionHeader(p *semanticASTState, kind string) bool {
	p.Optional("审核的", "审核", "判定的", "判定", "数量审核", "判定规则", "审核规则")
	p.Optional("完整", "完整的")
	if !p.Take("规则", "完整规则", "规定", "完整规定", "标准", "完整标准") {
		return false
	}
	p.Optional("完整规定", "规定", "是", "为", "如下")
	p.Optional("：", ":")
	return p.Attr("_"+kind+"_header", "true")
}
func astLogicSetNoun(p *semanticASTState) bool {
	p.Optional("该", "这个", "这份")
	return p.Take("集合", "名单", "清单", "白名单", "该集合", "这个集合", "该名单", "这个名单", "这份名单", "这份清单")
}
func astLogicSetDefinition(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			q.Optional("完整", "全部")
			if !q.Take("允许的数量", "允许数量", "全部允许数量", "全部可通过数量", "可通过数量", "准许数量") {
				return false
			}
			q.Optional("的", "全部", "完整", "枚举")
			if !astLogicSetNoun(q) {
				q.Optional("取值")
			}
			astLogicCopula(q)
			if _, ok := q.List("members"); !ok {
				return false
			}
			q.Entity("set", "mention")
			return q.Attr("_set_closed", "true")
		},
		func(q *semanticASTState) bool {
			q.Optional("完整")
			if !q.Take("许可", "允许", "准许", "白名单") {
				return false
			}
			q.Optional("的", "完整")
			if q.Peek() != "[" && !astLogicSetNoun(q) {
				return false
			}
			astLogicCopula(q)
			if _, ok := q.List("members"); !ok {
				return false
			}
			q.Entity("set", "mention")
			return q.Attr("_set_closed", "true")
		},
		func(q *semanticASTState) bool {
			if !astLogicSetNoun(q) {
				return false
			}
			astLogicCopula(q)
			if _, ok := q.List("members"); !ok {
				return false
			}
			return q.Entity("set", "mention")
		},
	)
}
func astLogicSetEquivalence(p *semanticASTState) bool {
	if !astLogicPass(p, true) {
		return false
	}
	p.Optional("审核")
	if p.Take("当且仅当", "如且仅如") {
		if !astLogicSetMembership(p, true) {
			return false
		}
		return p.Attr("_set_closed", "true")
	}
	if !p.Take("与", "和") || !p.Take("请求数量", "请求数", "数量") || !p.Take("等于", "相等于") {
		return false
	}
	if !astLogicSetNoun(p) {
		return false
	}
	if _, ok := p.List("members"); !ok {
		return false
	}
	p.Entity("set", "mention")
	p.Optional("中", "中的")
	if !p.Take("某个", "任意一个") || !p.Take("值", "元素") {
		return false
	}
	p.Optional("这")
	arity, ok := p.Number("_equivalence_arity")
	if !ok || arity != "2" {
		return false
	}
	if _, ok := p.Unit("_equivalence_classifier", "count"); !ok || !p.Take("事") {
		return false
	}
	if !p.Take("互为") || !p.Take("充要条件", "必要且充分条件", "必要充分条件") {
		return false
	}
	return p.Attr("_set_closed", "true")
}
func astLogicSetMembership(p *semanticASTState, inside bool) bool {
	p.Optional("数量", "申请数量", "请求数量", "请求数", "该数", "数量的")
	if inside {
		if !p.Take("在", "属于", "位于", "落在") {
			return false
		}
	} else {
		if !p.Take("不在", "不属于", "未在") {
			return false
		}
	}
	if p.Peek() == "[" || p.Peek() == "【" {
		if _, ok := p.List("members"); !ok {
			return false
		}
		p.Entity("set", "mention")
	} else {
		if !astLogicSetNoun(p) || !p.Ref("set") {
			return false
		}
	}
	p.Optional("中", "内", "中的", "内的")
	p.Optional("的", "申请", "数量", "数值", "值")
	return true
}
func astLogicPass(p *semanticASTState, yes bool) bool {
	if yes {
		return p.Take("通过", "允许", "准许", "都通过", "全部通过", "均通过", "一律通过")
	}
	return p.Take("不通过", "不允许", "不能通过", "均不通过", "全部不通过", "都不通过", "一律不通过")
}
func astLogicSetInside(p *semanticASTState) bool {
	p.Optional("若", "如果")
	if !astLogicSetMembership(p, true) {
		return false
	}
	p.Optional("全部", "均", "都", "一律", "就", "则", "便", "即")
	if !astLogicPass(p, true) {
		return false
	}
	return p.Attr("_set_inside", "true")
}
func astLogicSetOutside(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			q.Optional("若", "如果")
			if !astLogicSetMembership(q, false) {
				return false
			}
			q.Optional("全部", "均", "都", "一律", "就", "则", "便", "即")
			return astLogicPass(q, false) && q.Attr("_set_outside", "true")
		},
		func(q *semanticASTState) bool {
			if q.Attrs["_set_inside"] != "true" && q.Attrs["_set_closed"] != "true" || !q.Ref("set") {
				return false
			}
			if !q.Take("其余", "其他数量", "其余数量", "其他情况", "除此之外", "未列出的") {
				return false
			}
			q.Optional("数量", "申请", "任何数量", "值")
			q.Optional("全部", "均", "都", "一律")
			return astLogicPass(q, false) && q.Attr("_set_outside", "true")
		},
	)
}
func astLogicSetValue(p *semanticASTState) bool {
	astLogicPlease(p)
	command := p.Optional("检查", "判断", "判定", "审核", "核验")
	p.Optional("本次", "这次", "此次", "当前", "本次申请", "本次请求")
	p.Optional("提交")
	p.Optional("申请", "请求")
	p.Optional("的")
	if !p.Take("请求量", "请求数量", "请求数", "数量") {
		return false
	}
	astLogicCopula(p)
	if _, ok := p.Number("request"); !ok {
		return false
	}
	p.Entity("application", "mention")
	if command {
		p.Optional("的")
		p.Optional("请求", "申请")
		if !p.Take("能否", "是否", "可否") || !astLogicPass(p, true) {
			return false
		}
		p.Optional("审核")
		return p.Request("membership")
	}
	return true
}

func astLogicSetAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	if !p.Take("给出", "判断", "判定", "审核", "核验", "求", "作出判断", "给出判断", "确定") {
		return false
	}
	p.Optional("本次", "这次", "此次")
	p.Optional("审核", "申请", "请求", "数量", "的")
	p.Optional("审核结果", "结果", "结论", "是否通过", "是否允许", "能否通过", "是否属于该集合")
	return p.Request("membership")
}
func astLogicSetFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "members", "request") ||
		p.Attrs["_set_closed"] != "true" && (p.Attrs["_set_inside"] != "true" || p.Attrs["_set_outside"] != "true") {
		return false
	}
	if !p.Fact("policy", "allow") {
		return false
	}
	return p.CanonicalAttrs(map[string]string{"_set_header": "true", "_set_closed": "true", "_set_inside": "true", "_set_outside": "true", "_equivalence_arity": "2", "_equivalence_classifier": "item", "_set_request_count": "1"})
}
func astLogicIntervalBounds(p *semanticASTState) bool {
	if p.Take("闭区间") {
		if !p.Take("[") {
			return false
		}
		if _, ok := p.Number("lower"); !ok {
			return false
		}
		if !p.Take(",", "，") {
			return false
		}
		if _, ok := p.Number("upper"); !ok || !p.Take("]") {
			return false
		}
		return p.Attr("_interval_closed", "true") && p.Entity("interval", "mention")
	}
	if !p.Take("从") {
		return false
	}
	if _, ok := p.Number("lower"); !ok || !p.Take("到", "至") {
		return false
	}
	if _, ok := p.Number("upper"); !ok {
		return false
	}
	return p.Entity("interval", "mention")
}
func astLogicIntervalComparison(p *semanticASTState) bool {
	atom := func(q *semanticASTState) bool {
		q.Optional("读数", "数值", "值")
		if astLogicGE(q) || q.Take(">=", "≥") {
			if _, ok := q.Number("lower"); !ok {
				return false
			}
			return q.Attr("_interval_lower", "true")
		}
		if q.Take("至多", "至多达到", "不超过", "不高于", "不大于", "小于或等于", "小于等于", "<=", "≤") {
			if _, ok := q.Number("upper"); !ok {
				return false
			}
			return q.Attr("_interval_upper", "true")
		}
		return false
	}
	if !atom(p) || !p.Take("且", "并且", "和", "与", "而且") || !atom(p) {
		return false
	}
	if p.Attrs["_interval_lower"] != "true" || p.Attrs["_interval_upper"] != "true" {
		return false
	}
	p.Entity("interval", "mention")
	return p.Attr("_interval_closed", "true")
}
func astLogicIntervalInequality(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			if !astLogicPass(q, true) {
				return false
			}
			q.Optional("的")
			if !q.Take("充要条件", "必要且充分条件", "必要充分条件") {
				return false
			}
			astLogicCopula(q)
			if !astLogicIntervalComparison(q) {
				return false
			}
			return q.Attr("_interval_inside", "true") && q.Attr("_interval_outside", "true")
		},
		func(q *semanticASTState) bool {
			if !astLogicPass(q, true) || !q.Take("当且仅当", "如且仅如") || !astLogicIntervalComparison(q) {
				return false
			}
			return q.Attr("_interval_inside", "true") && q.Attr("_interval_outside", "true")
		},
		func(q *semanticASTState) bool {
			head := q.Optional("若", "如果")
			if !astLogicIntervalComparison(q) {
				return false
			}
			marker := q.Optional("时", "就", "则", "便", "即")
			if !head && !marker {
				return false
			}
			if !astLogicPass(q, true) {
				return false
			}
			return q.Attr("_interval_inside", "true")
		},
		func(q *semanticASTState) bool {
			if !astLogicIntervalComparison(q) || !q.Take("是", "为") {
				return false
			}
			q.Optional("允许的", "允许", "准入的", "准入")
			if !q.Take("充要条件", "必要且充分条件", "必要充分条件") {
				return false
			}
			return q.Attr("_interval_inside", "true") && q.Attr("_interval_outside", "true")
		},
	)
}

func astLogicIntervalInside(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			q.Optional("采用", "使用")
			if !astLogicIntervalBounds(q) {
				return false
			}
			q.Optional("的")
			q.Optional("所有", "全部")
			q.Optional("读数", "数值", "值")
			q.Optional("均", "都", "一律", "全部")
			if !astLogicPass(q, true) {
				return false
			}
			return q.Attr("_interval_inside", "true")
		},
		func(q *semanticASTState) bool {
			if !q.Take("区间内", "范围内", "该段内") || !q.Ref("interval") {
				return false
			}
			q.Optional("全部", "均", "都", "一律")
			if !astLogicPass(q, true) {
				return false
			}
			return q.Attr("_interval_inside", "true")
		},
	)
}
func astLogicIntervalOutside(p *semanticASTState) bool {
	if !p.Ref("interval") {
		return false
	}
	if p.Take("不满足") {
		p.Optional("这个", "该", "这")
		if !p.Take("条件") || p.Attrs["_interval_lower"] != "true" || p.Attrs["_interval_upper"] != "true" {
			return false
		}
		p.Optional("便", "就", "则")
	} else {
		if !p.Take("其余", "其余读数", "其他读数", "其他数值", "其他值", "范围外", "区间外", "其他情况", "除此之外") {
			return false
		}
		p.Optional("读数", "数值", "值")
		p.Optional("均", "都", "全部", "一律")
	}
	return astLogicPass(p, false) && p.Attr("_interval_outside", "true")
}

func astLogicIntervalEndpoints(p *semanticASTState) bool {
	if !p.Ref("interval") {
		return false
	}
	if !p.Take("两端", "两个端点", "两个边界值", "两个边界") {
		n, ok := p.Number("_endpoint_count")
		if !ok || n != "2" {
			return false
		}
		p.Optional("个")
		if !p.Take("端点", "边界值", "边界") {
			return false
		}
	}
	p.Optional("也", "均", "都", "也都")
	if !p.Take("允许", "算在内", "均算在内", "都算在内", "在内") {
		return false
	}
	return p.Attr("_interval_closed", "true")
}
func astLogicIntervalReading(p *semanticASTState) bool {
	astLogicPlease(p)
	command := p.Optional("核验", "检查", "判断", "判定", "审核")
	p.Optional("当前", "本次", "这次", "当前的", "本次的", "现有")
	if !p.Take("读数", "当前读数", "本次读数", "这次读数", "数值", "待判断值", "当前值", "测得") {
		return false
	}
	astLogicCopula(p)
	if _, ok := p.Number("reading"); !ok {
		return false
	}
	p.Entity("reading", "mention")
	if command {
		return p.Request("membership")
	}
	return true
}
func astLogicIntervalAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	if !p.Take("判断", "判定", "审核", "核验", "检查", "给出判断", "作出判断", "给出") {
		return false
	}
	p.Optional("当前", "本次", "该")
	p.Optional("读数", "数值", "值", "当前读数")
	p.Optional("是否允许", "是否通过", "能否通过", "是否可被允许", "是否属于这一允许范围", "结果", "结论", "的准入结论")
	return p.Request("membership")
}
func astLogicIntervalFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "lower", "upper", "reading") || p.Attrs["_interval_inside"] != "true" || p.Attrs["_interval_outside"] != "true" || p.Attrs["_interval_closed"] != "true" {
		return false
	}
	a, ok := new(big.Rat).SetString(p.Facts["lower"])
	if !ok {
		return false
	}
	b, ok := new(big.Rat).SetString(p.Facts["upper"])
	if !ok || a.Cmp(b) > 0 {
		return false
	}
	if !p.Fact("closed_lower", "true") || !p.Fact("closed_upper", "true") || !p.Fact("policy", "allow") {
		return false
	}
	return p.CanonicalAttrs(map[string]string{"_interval_header": "true", "_interval_inside": "true", "_interval_outside": "true", "_interval_closed": "true", "_interval_lower": "true", "_interval_upper": "true", "_endpoint_count": "2"})
}
