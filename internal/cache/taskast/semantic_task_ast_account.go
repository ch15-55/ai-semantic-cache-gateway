package taskast

func astLogicAccountSubject(p *semanticASTState) bool {
	p.Optional("该", "这个", "本", "当前", "本次", "这次", "待审核的", "这次的")
	if p.Take("账户", "账户的") {
		return p.Entity("account", "mention")
	}
	if p.Take("它", "其") {
		return p.Ref("account")
	}
	return false
}
func astLogicState(p *semanticASTState, role string) bool {
	p.Optional("目前", "当前", "现", "现处于")
	p.Optional("处于", "状态")
	astLogicCopula(p)
	if p.Take("未停用", "未停用的", "正常") {
		p.Optional("状态")
		return p.Fact(role, "enabled")
	}
	if p.Take("已停用", "停用", "停用的") {
		p.Optional("状态")
		return p.Fact(role, "disabled")
	}
	return false
}
func astLogicQuotaNoun(p *semanticASTState) bool {
	p.Optional("当前", "现有", "当前可用", "手头")
	p.Optional("可用")
	return p.Take("额度")
}
func astLogicGE(p *semanticASTState) bool {
	return p.Take("达到", "至少达到", "至少为", "至少", "大于或等于", "大于等于", "不少于", "不低于", "不小于", "不得低于")
}
func astLogicAllow(p *semanticASTState) bool {
	if p.Take("允许操作", "准许操作", "获准操作", "操作允许", "操作获准") {
		return true
	}
	if !p.Take("允许", "准许", "获准", "批准", "放行") {
		return false
	}
	p.Optional("操作", "本次操作", "此次操作")
	return true
}
func astLogicDeny(p *semanticASTState) bool {
	if p.Take("不允许操作", "拒绝操作") {
		return true
	}
	if !p.Take("拒绝", "不允许", "不能", "无法") {
		return false
	}
	p.Optional("操作", "批准", "放行", "获准")
	return true
}
func astLogicAccountCondition(p *semanticASTState) bool {
	state := func(q *semanticASTState) bool { return astLogicAccountSubject(q) && astLogicState(q, "required") }
	quota := func(q *semanticASTState) bool {
		if !astLogicQuotaNoun(q) || !astLogicGE(q) {
			return false
		}
		if _, ok := q.Number("minimum"); !ok {
			return false
		}
		q.Optional("或以上", "以上")
		if q.Take("或") && !q.Take("更高", "以上") {
			return false
		}
		return q.Fact("cmp", ">=")
	}
	ok := astLogicTry(p,
		func(q *semanticASTState) bool {
			if !state(q) {
				return false
			}
			astLogicComma(q)
			return q.Take("且", "和", "并且", "与", "而且") && quota(q)
		},
		func(q *semanticASTState) bool {
			if !quota(q) {
				return false
			}
			astLogicComma(q)
			return q.Take("且", "和", "并且", "与", "而且") && state(q)
		},
	)
	return ok && p.Attr("_account_condition", "true")
}
func astLogicAccountHeader(p *semanticASTState) bool {
	p.Optional("审核", "判定", "操作")
	p.Optional("的")
	p.Optional("采用", "使用")
	p.Optional("完整")
	p.Optional("的")
	p.Optional("双向")
	p.Optional("的")
	if !p.Take("规则", "完整规则", "判定规则", "审核规则", "标准", "完整标准", "判定标准") {
		return false
	}
	p.Optional("是", "为", "规定", "完整规定", "要求")
	p.Optional("：", ":")
	return true
}

func astLogicAccountGivenHeader(p *semanticASTState) bool {
	p.Optional("现有", "当前", "本次")
	if !p.Take("信息", "资料") || !p.Take("是", "为", "显示") {
		return false
	}
	p.Optional("：", ":")
	return true
}
func astLogicAccountIff(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			if !astLogicAllow(q) || !q.Take("与", "和") {
				return false
			}
			quoted := q.Take("“", "\"")
			if !astLogicAccountCondition(q) {
				return false
			}
			if quoted && !q.Take("”", "\"") {
				return false
			}
			q.Optional("完全")
			if !q.Take("等价", "完全等价") {
				return false
			}
			return q.Attr("_account_iff", "true")
		},
		func(q *semanticASTState) bool {
			if !astLogicAllow(q) {
				return false
			}
			q.Optional("的")
			if q.Take("当且仅当", "如且仅如") {
				if !astLogicAccountCondition(q) {
					return false
				}
			} else {
				if !q.Take("充要条件", "必要且充分条件", "必要充分条件") {
					return false
				}
				astLogicCopula(q)
				if !astLogicAccountCondition(q) {
					return false
				}
			}
			return q.Attr("_account_iff", "true")
		},
		func(q *semanticASTState) bool {
			if !q.Take("当且仅当", "如且仅如") || !astLogicAccountCondition(q) {
				return false
			}
			q.Optional("时")
			if !astLogicAllow(q) {
				return false
			}
			return q.Attr("_account_iff", "true")
		},
		func(q *semanticASTState) bool {
			if !astLogicAccountCondition(q) || !q.Take("是", "为") {
				return false
			}
			if !astLogicAllow(q) {
				return false
			}
			q.Optional("的")
			if !q.Take("充要条件", "必要且充分条件", "必要充分条件") {
				return false
			}
			return q.Attr("_account_iff", "true")
		},
	)
}
func astLogicAccountForward(p *semanticASTState) bool {
	head := p.Optional("若", "如果")
	if !astLogicAccountCondition(p) {
		return false
	}
	marker := p.Optional("时", "成立时", "满足时")
	consequence := p.Take("就", "便", "则", "即")
	if !head && !marker && !consequence {
		return false
	}
	if !astLogicAllow(p) {
		return false
	}
	return p.Attr("_account_forward", "true")
}
func astLogicAccountConverse(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			if !q.Take("只有") || !astLogicAccountCondition(q) || !q.Take("才", "才能") || !astLogicAllow(q) {
				return false
			}
			return q.Attr("_account_reverse", "true")
		},
		func(q *semanticASTState) bool {
			if q.Attrs["_account_condition"] != "true" {
				return false
			}
			if !q.Take("除此之外", "其他情况", "其余", "否则") {
				return false
			}
			q.Optional("均", "都", "一律", "全部")
			if !astLogicDeny(q) {
				return false
			}
			return q.Attr("_account_reverse", "true")
		},
		func(q *semanticASTState) bool {
			if q.Attrs["_account_condition"] != "true" || !q.Take("任") {
				return false
			}
			n, ok := q.Number("_any_count")
			if !ok || n != "1" {
				return false
			}
			q.Optional("个", "条")
			if !q.Take("条件", "要求") || !q.Take("不成立", "不满足") {
				return false
			}
			q.Optional("都", "都会", "会", "便", "就", "则")
			q.Optional("被")
			if !astLogicDeny(q) {
				return false
			}
			return q.Attr("_account_reverse", "true")
		},
		func(q *semanticASTState) bool {
			if q.Attrs["_account_condition"] != "true" {
				return false
			}
			q.Optional("这")
			n, ok := q.Number("_condition_count")
			if !ok || n != "2" {
				return false
			}
			q.Optional("个", "项")
			if !q.Take("条件") {
				return false
			}
			q.Optional("都", "均", "同时")
			if !q.Take("成立", "满足", "达到") {
				return false
			}
			q.Optional("时", "就", "便", "则")
			if !astLogicAllow(q) {
				return false
			}
			return q.Attr("_account_forward", "true")
		},
	)
}
func astLogicAccountActual(p *semanticASTState) bool {
	return astLogicAccountSubject(p) && astLogicState(p, "actual")
}
func astLogicAccountQuota(p *semanticASTState) bool {
	q := p.Clone()
	if astLogicAccountSubject(q) {
		q.Optional("的")
	}
	if !astLogicQuotaNoun(q) {
		return false
	}
	astLogicCopula(q)
	if _, ok := q.Number("quota"); !ok {
		return false
	}
	q.Entity("account", "mention")
	*p = *q
	return true
}
func astLogicAccountAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	if !p.Take("核验", "核查", "检查", "检验", "判定", "判断", "给出", "作出", "审核", "核对", "作出判断", "给出判断") {
		return false
	}
	p.Optional("本次", "此次", "这次")
	if astLogicAccountSubject(p) {
		p.Optional("的")
	}
	if p.Take("操作权限", "操作结果", "审核结果", "申请结果", "结果", "结论", "是否允许操作", "能否操作", "可否操作") {
		return p.Request("decision")
	}
	if !p.Take("操作") {
		return false
	}
	if p.Take("能否", "是否", "可否") && !astLogicAllow(p) {
		return false
	}
	return p.Request("decision")
}
func astLogicAccountFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "required", "actual", "cmp", "minimum", "quota") ||
		p.Attrs["_account_iff"] != "true" && (p.Attrs["_account_forward"] != "true" || p.Attrs["_account_reverse"] != "true") {
		return false
	}
	if !p.Fact("scope", "iff") {
		return false
	}
	return p.CanonicalAttrs(map[string]string{"_account_condition": "true", "_account_iff": "true", "_account_forward": "true", "_account_reverse": "true", "_condition_count": "2", "_any_count": "1"})
}
func astLogicRequired(p *semanticASTState, keys ...string) bool {
	for _, k := range keys {
		if p.Facts[k] == "" {
			return false
		}
	}
	return true
}
