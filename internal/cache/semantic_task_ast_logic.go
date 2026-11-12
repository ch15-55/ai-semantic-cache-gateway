package cache

import (
	"math/big"
	"strings"
)

// The logic grammar composes typed predicates, facts and requests. In
// particular, a rule header is not a proof of its converse: both branches (or
// an explicit biconditional) must be owned before the adapter emits iff.
func semanticASTLogicGrammars() []semanticASTGrammar {
	lex := strings.Fields(`充要 必要 充分 项 互为 乘以 涵盖 余下 应  等价 完全等价 互为 事 任 会 都会 被 条 达到至少 至少为 条件的 要求 对应 涵盖 依 根据 再 乘以 再加到 基础费上 数 多出的 计时的 结束时 现有信息 是 启动的 审核的 通过审核 能否获准 操作能否获准 通过的  完整准入条件 完整准入标准 完整判断条件 准入 这两个条件 两项条件 两项 个 在场 条件成立 账户 操作 权限 审核 批准 放行 允许 准许 获准 拒绝 未停用 已停用 停用 正常 可用 额度 状态 目前 当前 现 处于 为 是 的 且 和 并且 而且 与 又 既 两项 都 均 全部 所有 每个 任一 之外 其余 否则 完整 双向 当且仅当 如且仅如 充要条件 必要且充分条件 必要充分条件 必要条件 充分条件 时 才 就 便 即 至少 达到 大于或等于 大于等于 不少于 不低于 不小于 不得低于 至少达到 更高 或 以上 规定 规则 采用 依据 取决于 判断 判定 核验 核查 检查 检验 结果 结论 给出 本次 这次 此次 请 请问 该 这个 本 这 它 其 此 这些 两个 条件 满足 成立 不满足 不成立 同时 此时 仅 只 只有 只要 能否 是否 可否 能 可以 不能 不允许 不通过 通过 无法 不 停用的 未停用的 已经 合取 完全 决定 由 作为 采用的 先 资料 信息 显示 看 先看 现有 手头 待审核 核验的 并 采用完整 采用的完整 规则完整 之外的 其他 其它 任何 任何的 一律 一概 必须 要求 需要 也 则 允许操作 准许操作 拒绝操作 获准操作 不允许操作 操作允许 操作获准 操作权限 审核结果 操作结果 申请结果 作出 作出判断 给出判断 核对 检查的 符合 不符合 除此之外 以外 否 这两个 两项条件 两个条件 两条 两条条件 完全规定 完整规则 完整标准 判定规则 审核规则 判定标准 审核标准 审核只以 数量 申请 请求 请求量 请求数量 请求数 本次申请 本次请求 待判断 待审核的 申请的 请求的 数量的 集合 名单 清单 白名单 完整名单 完整清单 枚举 全部取值 取值 许可 允许数量 可通过数量 准许数量 允许的数量 全部允许数量 全部可通过数量 属于 不属于 在 不在 位于 落在 落入 落于 内 外 中 中的 内的 外的 中是 内是 均不通过 全部不通过 都不通过 一律不通过 都通过 全部通过 均通过 一律通过 其他情况 其他数量 其余数量 未列出的 未列出 所列 列出的 列出 列为 给定 完整给定 完整给出 列好 列在 包含 等于 相等 某个 元素 本身 全部通过的 以 为准 仅以 完全由 完全以 就是 即为 恰为 等同于 清单内 清单外 名单内 名单外 集合内 集合外 该集合 这个集合 该名单 这个名单 这份名单 这份清单 闭区间 开区间 区间 范围 上下限 下限 上限 范围下限 范围上限 读数 数值 值 测得 待判断值 当前值 这次读数 本次读数 当前读数 从 到 至 之间 两端 端点 边界 两个端点 两个边界 两个边界值 含 含两端 含边界 都算在内 均算在内 允许范围 允许集合 完整允许集合 范围内 范围外 区间内 区间外 在内 大于 小于 高于 低于 至多 不超过 不高于 不大于 小于或等于 小于等于 至多达到 不得高于 以及 同时满足 未同时满足 全部满足 均满足 任一不满足 任意 满足时 其余读数 其他读数 其他值 其他数值 数值段 一段 这一段 这一 该段 该范围 这个范围 任务 工作 启动 开始 完成 结束 开工 时刻 时钟 钟点 时间 日 日期 当天 启动当天 开始当天 完成当天 开始那天 这一天 那天 这天 这日 起始日 起始日期 启动当日 开工当天 完成当日 结束当天 第 天 编号 记为 记作 设为 称为 定为 把 将 起点 开始时刻 启动时刻 完成时刻 结束时刻 起始时刻 起始钟点 启动时钟 开始钟点 起始日期编号 开始当天编号 开工当天编号 连续 不间断 随后 然后 持续 耗时 时长 持续时间 运行 执行 进行 经过 用时 计时 起算 起 起始 之后 后 即完成 到结束 确定 得到 求 计算 填写 填 记录 记下 应填 应为 应 多少 几天 第几天 几点 几分 几点几分 哪天何时 何时 天数 日期编号 天数编号 钟点和日期 日期编号与钟点 日期编号和钟点 天数和时刻 天数与钟点 天数及时间 时间和日期 最终 最初 最初的 开工时刻 待填写 待记录 跨过 零点 随之 递增 不间断地 连续地 开始的 结束的 完成的 起始的 总 耗用 包裹 货物 待寄件 这件 本件 整件 一件 本包裹 实际 重量 重 运费 运价 费用 总运费 总费用 总价 合计 应付 结算 收费 计费 办法 标准 两段 基础费 基础运费 基础费用 基础收费 首重 起步费 基础 这笔 此笔 以内 以下 及以下 不多于 覆盖 包住 包含在 含在 前 统一 收 收取 收入 只收 一律为 统一为 界限 门槛 该界限 这个界限 此界限 此重量 此门槛 这重量 超过 超出 超重 多出 超出的 重于 重量的 部分 那部分 那 多出的重量 超过的重量 超出的重量 超出重量 超重部分 超出部分 余下重量 剩余重量 超出的千克数 重于此门槛的部分 高出这个重量的部分 若 如果 超过时 若更重 更重 仍 仍然 照收 仍收 保留 按 以每 每 另 另计 另收 加 加收 追加 另行 加到 加到基础费 加到基础费上 计价 组成 及 加上 并加到基础费 并加到基础费上 不追加 未超出 未超重 不足或等于 足额 单位 使用 采用的是 核算 还需 还应 多少费用 多少运费 需要支付 支付 应支付 应付的 仅对 只对 这件包裹 本次包裹 适用 各 自此 这时 个 也都 状态为 状态是 如下 当前可用 当 条件时 两项都满足 两项均满足 全部成立 其余情况 其余值 时钟时间 成立时 条件不成立 条件不满足 才能 超重时 其余的 判定规则完整规定`)
	lex = append(lex, strings.Fields("提交 恰好 没有 时间轴 所在 钟面 点 写成 中途")...)
	return []semanticASTGrammar{
		{Kind: "account_and_quota", Lexicon: lex, Rules: []semanticASTRule{
			{"account.header", astLogicAccountHeader}, {"account.given-header", astLogicAccountGivenHeader}, {"account.iff", astLogicAccountIff},
			{"account.forward", astLogicAccountForward}, {"account.converse", astLogicAccountConverse},
			{"account.actual", astLogicAccountActual}, {"account.quota", astLogicAccountQuota},
			{"account.request", astLogicAccountAsk},
		}, Finish: astLogicAccountFinish},
		{Kind: "set_membership", Lexicon: lex, Rules: []semanticASTRule{
			{"set.record-definition", astLogicSetRecordDefinition}, {"set.record-equivalence", astLogicSetRecordEquivalence},
			{"set.record-value", astLogicSetRecordValue}, {"set.closed-rest", astLogicSetClosedRest}, {"set.elliptic-outside", astLogicSetEllipticOutside},
			{"set.header", astLogicSetHeader}, {"set.equivalence", astLogicSetEquivalence}, {"set.definition", astLogicSetDefinition},
			{"set.inside", astLogicSetInside}, {"set.outside", astLogicSetOutside},
			{"set.request-value", astLogicSetValue}, {"set.request", astLogicSetAsk},
		}, Finish: astLogicSetFinish},
		{Kind: "interval_membership", Lexicon: lex, Rules: []semanticASTRule{
			{"interval.header", astLogicIntervalHeader}, {"interval.inequality", astLogicIntervalInequality}, {"interval.inside", astLogicIntervalInside},
			{"interval.outside", astLogicIntervalOutside}, {"interval.endpoints", astLogicIntervalEndpoints},
			{"interval.reading", astLogicIntervalReading}, {"interval.request", astLogicIntervalAsk},
		}, Finish: astLogicIntervalFinish},
		{Kind: "elapsed_time", Lexicon: lex, Rules: []semanticASTRule{
			{"time.record-origin", astLogicTimeRecordOrigin}, {"time.record-clock", astLogicTimeRecordClock},
			{"time.forward-reference", astLogicTimeForwardReference}, {"time.continuity", astLogicTimeContinuity}, {"time.record-request", astLogicTimeRecordAsk},
			{"time.origin", astLogicTimeOrigin}, {"time.timer", astLogicTimeTimer}, {"time.timer-end", astLogicTimeTimerEnd}, {"time.clock", astLogicTimeClock},
			{"time.duration", astLogicTimeDuration}, {"time.request", astLogicTimeAsk},
			{"time.calendar", astLogicTimeCalendar},
		}, Finish: astLogicTimeFinish},
		{Kind: "linear_tariff", Lexicon: lex, Rules: []semanticASTRule{
			{"tariff.header", astLogicTariffHeader}, {"tariff.base", astLogicTariffBase},
			{"tariff.extra", astLogicTariffExtra}, {"tariff.excess-product", astLogicTariffProduct}, {"tariff.retain-base", astLogicTariffRetain},
			{"tariff.usage", astLogicTariffUsage}, {"tariff.quantity-request", astLogicTariffQuantityAsk}, {"tariff.request", astLogicTariffAsk},
		}, Finish: astLogicTariffFinish},
	}
}

func astLogicTry(p *semanticASTState, choices ...func(*semanticASTState) bool) bool {
	return p.Choose(choices...)
}

func astLogicCopula(p *semanticASTState) {
	p.Optional("为", "是", "记为", "设为", "等于", "恰为")
}
func astLogicComma(p *semanticASTState) { p.Optional("，", ",", "；", ";") }
func astLogicPlease(p *semanticASTState) {
	q := p.Clone()
	// 请求 is the noun "request", not the polite particle 请 followed by 求.
	if q.Take("请求") {
		return
	}
	p.Optional("请", "请问")
}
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

func astLogicTaskSubject(p *semanticASTState) bool {
	p.Optional("该", "这个", "本次", "这次", "这项", "一项")
	if p.Take("任务", "工作") {
		return p.Entity("task", "mention")
	}
	if p.Take("它", "其") {
		return p.Ref("task")
	}
	return false
}
func astLogicEvent(p *semanticASTState) (string, bool) {
	if p.Take("开始", "启动", "开工", "起始") {
		return "start", true
	}
	if p.Take("完成", "结束") {
		return "end", true
	}
	return "", false
}
func astLogicTimeOrigin(p *semanticASTState) bool {
	p.Optional("把", "将", "以")
	astLogicTaskSubject(p)
	event, ok := astLogicEvent(p)
	if !ok {
		if p.Take("启动当天", "开始当天", "开始那天", "起始日", "起始日期", "启动当日", "开工当天", "开始当天编号", "起始日期编号", "开工当天编号") {
			event = "start"
		} else if p.Take("完成当天", "完成当日", "结束当天") {
			event = "end"
		} else {
			return false
		}
	}
	p.Optional("的")
	if p.Take("这", "那") {
		if !p.End() && p.Tokens[p.Pos].Kind == "number" {
			n, ok := p.Number("_day_reference_count")
			if !ok || n != "1" {
				return false
			}
		}
		if !p.Take("天", "日") {
			return false
		}
	} else {
		p.Optional("当天", "日", "日期", "天")
	}
	p.Optional("编号")
	if !p.Take("为", "是", "编号", "记为", "记作", "设为", "定为", "称为", "作为") {
		return false
	}
	p.Optional("为", "是")
	if !p.Take("第") {
		return false
	}
	if _, ok := p.Number("day"); !ok || !p.Take("天") {
		return false
	}
	p.Entity("task", "mention")
	return p.Attr("_time_origin", event)
}
func astLogicClock(p *semanticASTState) bool {
	if _, ok := p.Number("hour"); !ok || !p.Take(":", "：") {
		return false
	}
	if _, ok := p.Number("minute"); !ok {
		return false
	}
	return true
}
func astLogicTimeClock(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			astLogicTaskSubject(q)
			event, ok := astLogicEvent(q)
			if !ok {
				if q.Take("起点", "开始时刻", "启动时刻", "起始时刻", "起始钟点", "启动时钟", "开始钟点", "开工时刻") {
					event = "start"
				} else if q.Take("完成时刻", "结束时刻") {
					event = "end"
				} else {
					return false
				}
			}
			q.Optional("的")
			if !q.Optional("时刻", "时钟", "钟点", "时间") {
				q.Optional("时")
			}
			astLogicCopula(q)
			if q.Take("第") {
				if _, ok := q.Number("day"); !ok || !q.Take("天") {
					return false
				}
				q.Optional("的")
				q.Attr("_time_origin", event)
			}
			if !astLogicClock(q) {
				return false
			}
			q.Entity("task", "mention")
			return q.Fact("given", event)
		},
		func(q *semanticASTState) bool {
			astLogicTaskSubject(q)
			q.Optional("在", "从")
			if !q.Take("第") {
				return false
			}
			if _, ok := q.Number("day"); !ok || !q.Take("天") {
				return false
			}
			q.Optional("的")
			if !astLogicClock(q) {
				return false
			}
			event, ok := astLogicEvent(q)
			if !ok {
				return false
			}
			q.Entity("task", "mention")
			return q.Attr("_time_origin", event) && q.Fact("given", event)
		},
	)
}
func astLogicTimeTimer(p *semanticASTState) bool {
	if !p.Take("从", "自") || !p.Take("第") {
		return false
	}
	if _, ok := p.Number("day"); !ok || !p.Take("天") {
		return false
	}
	p.Optional("的")
	if !astLogicClock(p) || !p.Take("起", "起算") {
		return false
	}
	if !p.Take("连续", "不间断", "连续地", "不间断地") || !p.Take("计时") {
		return false
	}
	if _, ok := p.Number("duration"); !ok {
		return false
	}
	if _, ok := p.Unit("_duration_unit", "duration"); !ok {
		return false
	}
	p.Entity("timer", "declare")
	return p.Attr("_time_timer", "true") && p.Attr("_time_origin", "start") && p.Fact("given", "start")
}
func astLogicTimeTimerEnd(p *semanticASTState) bool {
	if !astLogicTaskSubject(p) || !p.Take("在") || !p.Take("计时") || !p.Ref("timer") || !p.Take("结束") || !p.Take("时") || !p.Take("完成", "结束") {
		return false
	}
	return p.Attr("_time_elapsed", "true") && p.Attr("_time_timer_end_tie", "true")
}
func astLogicTimeDuration(p *semanticASTState) bool {
	astLogicTaskSubject(p)
	p.Optional("的")
	p.Optional("随后", "然后", "从此刻", "自此")
	p.Optional("连续", "不间断", "不间断地", "连续地")
	if !p.Take("持续", "耗时", "时长", "持续时间", "运行", "执行", "进行", "经过", "用时", "计时") {
		return false
	}
	astLogicCopula(p)
	if _, ok := p.Number("duration"); !ok {
		return false
	}
	if _, ok := p.Unit("_duration_unit", "duration"); !ok {
		return false
	}
	p.Optional("后", "之后")
	p.Optional("即完成", "到结束")
	p.Entity("task", "mention")
	return p.Attr("_time_elapsed", "true")
}
func astLogicTimeAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	command := p.Optional("计算", "确定", "给出", "填写", "求", "记录", "记下")
	astLogicTaskSubject(p)
	event, ok := astLogicEvent(p)
	if !ok {
		return false
	}
	p.Optional("对应")
	p.Optional("的")
	noun := p.Optional("时间", "时刻", "钟点")
	if !noun {
		p.Optional("时")
	}
	if p.Take("是", "为") {
		p.Optional("第几天", "几天")
		p.Optional("的", "及", "和", "与")
		if !p.Take("几点几分", "几点", "何时") {
			return false
		}
	} else if !p.Take("日期编号与钟点", "日期编号和钟点", "天数和时刻", "天数与钟点", "天数及时间", "天数编号和时钟时间", "第几天及几点几分", "哪天何时") {
		if !command || !noun {
			return false
		}
	}
	p.Optional("待填写", "待记录")
	return p.Fact("asked", event) && p.Request(event)
}

func astLogicTimeCalendar(p *semanticASTState) bool {
	if !p.Take("跨过") || !p.Take("零点") || !p.Take("时") || !p.Take("天数") {
		return false
	}
	p.Optional("随之")
	return p.Take("递增")
}
func astLogicTimeFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "day", "hour", "minute", "duration", "given", "asked") || p.Attrs["_time_elapsed"] != "true" || p.Attrs["_time_origin"] != p.Facts["given"] || p.Facts["given"] == p.Facts["asked"] {
		return false
	}
	if !semanticLexicalInteger(p.Facts["day"], ^uint64(0)) || !semanticLexicalInteger(p.Facts["hour"], 23) || !semanticLexicalInteger(p.Facts["minute"], 59) {
		return false
	}
	if p.Attrs["_time_timer"] == "true" && p.Attrs["_time_timer_end_tie"] != "true" {
		return false
	}
	d, ok := new(big.Rat).SetString(p.Facts["duration"])
	if !ok || d.Sign() < 0 {
		return false
	}
	if p.Attrs["_duration_unit"] == "h" {
		d.Mul(d, big.NewRat(60, 1))
	} else if p.Attrs["_duration_unit"] != "min" {
		return false
	}
	if !d.IsInt() {
		return false
	}
	p.Facts["duration"] = d.RatString()
	return p.CanonicalAttrs(map[string]string{"_time_origin": p.Facts["given"], "_duration_unit": p.Attrs["_duration_unit"], "_time_elapsed": "true", "_time_timer": "true", "_time_timer_end_tie": "true", "_day_reference_count": "1", "_clock_minute_label": "min"})
}

func astLogicShipment(p *semanticASTState) bool {
	p.Optional("当前", "该", "这个", "本次", "这", "本", "整")
	if !p.End() && p.Tokens[p.Pos].Kind == "number" {
		count, ok := p.Number("_shipment_count")
		if !ok || count != "1" {
			return false
		}
		if _, ok := p.Unit("_shipment_classifier", "count"); !ok && !p.Take("个") {
			return false
		}
	} else if !p.End() && p.Tokens[p.Pos].Kind == "unit" {
		if _, ok := p.Unit("_shipment_classifier", "count"); !ok {
			return false
		}
	}
	if p.Take("包裹", "货物", "待寄件") {
		return p.Entity("shipment", "mention")
	}
	if p.Take("它", "其") {
		return p.Ref("shipment")
	}
	return false
}

func astLogicTariffHeader(p *semanticASTState) bool {
	if !p.Take("运费", "收费", "计费", "费用", "运价") {
		return false
	}
	p.Optional("按", "的")
	p.Optional("以下", "如下", "这", "两段")
	if !p.Take("办法", "标准", "规则", "结算", "计费", "计算") {
		return false
	}
	p.Optional("结算", "如下", "为", "是")
	p.Optional("：", ":")
	return true
}
func astLogicMoney(p *semanticASTState, role string) bool {
	if _, ok := p.Number(role); !ok {
		return false
	}
	_, ok := p.Unit("_"+role+"_money", "currency")
	return ok
}
func astLogicTariffBase(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			q.Optional("包裹", "整件")
			if !q.Take("重量", "包裹重", "重") {
				return false
			}
			q.Optional("在", "为", "是")
			prefixInclusive := q.Take("不超过", "不多于", "至多", "小于或等于", "小于等于")
			if _, ok := q.Number("base"); !ok {
				return false
			}
			if _, ok := q.Unit("unit", "mass"); !ok {
				return false
			}
			if !prefixInclusive && !q.Take("以内", "及以下") {
				return false
			}
			if q.Take("（", "(") {
				q.Optional("含", "包含")
				if !q.Take("界限", "边界", "端点") || !q.Take("）", ")") {
					return false
				}
			} else {
				q.Optional("含端点", "含界限", "含边界")
			}
			q.Optional("时")
			q.Optional("一律", "统一", "只")
			if !q.Take("为", "是", "收", "收取", "收费", "只收", "一律为", "统一为") {
				return false
			}
			if !astLogicMoney(q, "fee") {
				return false
			}
			q.Entity("tariff", "mention")
			return q.Attr("_tariff_base", "true")
		},
		func(q *semanticASTState) bool {
			if !q.Take("基础费", "基础运费", "基础费用", "基础收费") {
				return false
			}
			astLogicCopula(q)
			if !astLogicMoney(q, "fee") || !q.Take("覆盖", "涵盖", "包住", "包含") {
				return false
			}
			if !q.Take("不超过", "不多于", "至多") {
				return false
			}
			if _, ok := q.Number("base"); !ok {
				return false
			}
			if _, ok := q.Unit("unit", "mass"); !ok {
				return false
			}
			q.Optional("的")
			q.Optional("重量", "部分", "包裹")
			q.Entity("tariff", "mention")
			return q.Attr("_tariff_base", "true")
		},
	)
}
func astLogicTariffRetain(p *semanticASTState) bool {
	if p.Attrs["_tariff_base"] != "true" {
		return false
	}
	p.Optional("超出时", "超重时", "超过时")
	if !p.Take("仍", "仍然", "照收", "仍收") {
		return false
	}
	p.Optional("收", "收取", "照收")
	p.Optional("这笔", "此笔", "该")
	if !p.Take("基础费", "基础运费", "基础费用") {
		return false
	}
	return p.Attr("_tariff_retain", "true")
}

func astLogicExcessReference(p *semanticASTState) bool {
	if !p.Ref("tariff") {
		return false
	}
	return p.Take("界限", "门槛", "该界限", "这个界限", "此界限", "此重量", "此门槛", "这重量")
}
func astLogicTariffHead(p *semanticASTState) bool {
	if !p.Take("若", "如果") {
		return false
	}
	p.Optional("重量", "包裹重", "包裹重量")
	if p.Take("超过", "超出") {
		if !astLogicExcessReference(p) {
			return false
		}
	} else if !p.Take("更重") {
		return false
	}
	p.Optional("时")
	astLogicComma(p)
	return true
}

func astLogicTariffExtra(p *semanticASTState) bool {
	// A conditional head is only owned together with its complete consequent.
	head := p.Clone()
	if astLogicTariffHead(head) {
		*p = *head
	}
	retained := false
	q := p.Clone()
	if astLogicTariffRetain(q) {
		*p = *q
		retained = true
		astLogicComma(p)
		p.Optional("并", "并且")
	}
	p.Optional("仅对", "只对", "只将", "仅", "只有")
	if !p.Take("超出的重量", "超出部分", "超重部分", "多出的重量", "超过的重量", "超出重量", "余下重量", "剩余重量", "重于此门槛的部分", "高出这个重量的部分") {
		if !p.Take("超过", "超出") {
			return false
		}
		if _, ok := p.Number("_base_echo"); !ok {
			return false
		}
		if _, ok := p.Unit("_base_echo_unit", "mass"); !ok {
			return false
		}
		p.Optional("的", "那")
		if !p.Take("部分", "重量") {
			return false
		}
	}
	p.Optional("的", "部分", "的部分", "才")
	p.Optional("按", "以")
	if !p.Take("每", "以每") {
		return false
	}
	if !p.End() && p.Tokens[p.Pos].Kind == "number" {
		denominator, ok := p.Number("_rate_denominator")
		if !ok || denominator != "1" {
			return false
		}
	}
	if _, ok := p.Unit("_rate_unit", "mass"); !ok {
		return false
	}
	additive := p.Take("另计", "另收", "加收", "加", "追加")
	if !astLogicMoney(p, "rate") {
		return false
	}
	if p.Take("追加", "加到基础费", "加到基础费上", "并加到基础费", "并加到基础费上", "另计", "另收", "加收") {
		additive = true
	} else {
		p.Optional("计价", "计费")
	}
	if !additive && !retained && p.Attrs["_tariff_retain"] != "true" {
		return false
	}
	return p.Attr("_tariff_extra", "true")
}
func astLogicTariffProduct(p *semanticASTState) bool {
	if p.Take("重于", "高于", "超过", "超出") {
		if !astLogicExcessReference(p) || !p.Take("时") {
			return false
		}
		astLogicComma(p)
	} else if !p.Ref("tariff") {
		return false
	}
	p.Optional("只", "仅")
	if !p.Take("把", "将") || !p.Take("多出", "超出", "超过") {
		return false
	}
	p.Optional("的")
	if _, ok := p.Unit("_excess_unit", "mass"); !ok || !p.Take("数") || !p.Take("乘以") {
		return false
	}
	if !astLogicMoney(p, "rate") {
		return false
	}
	if !p.Take("再") {
		return false
	}
	if !p.Take("加到") || !p.Take("基础费", "基础运费") || !p.Take("上") {
		return false
	}
	p.Attr("_rate_unit", p.Attrs["_excess_unit"])
	return p.Attr("_tariff_extra", "true")
}
func astLogicTariffQuantityAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	if p.Take("依", "根据", "按") {
		if !p.Take("收费", "计费", "运费") || !p.Take("规则", "标准") {
			return false
		}
	}
	if !p.Take("核算", "计算", "结算", "给出", "求") {
		return false
	}
	if _, ok := p.Number("usage"); !ok {
		return false
	}
	if _, ok := p.Unit("_usage_unit", "mass"); !ok {
		return false
	}
	if !p.Take("包裹", "货物", "待寄件") {
		return false
	}
	p.Entity("shipment", "mention")
	p.Optional("的")
	if !p.Take("运费", "总运费", "费用", "总费用") {
		return false
	}
	return p.Request("total-fee")
}
func astLogicTariffUsage(p *semanticASTState) bool {
	if !astLogicShipment(p) {
		return false
	}
	p.Optional("的", "实际")
	p.Optional("实际")
	p.Optional("重量", "重")
	astLogicCopula(p)
	if _, ok := p.Number("usage"); !ok {
		return false
	}
	_, ok := p.Unit("_usage_unit", "mass")
	return ok
}
func astLogicTariffAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	p.Optional("应付", "应支付", "应付的", "支付", "需要支付", "结算", "核算", "求", "计算", "给出", "填写", "确定")
	p.Optional("该", "该件", "这件", "本件")
	p.Optional("的")
	if !p.Take("运费", "总运费", "费用", "总费用", "总价", "合计") {
		return false
	}
	p.Optional("是", "为")
	p.Optional("多少", "多少费用", "多少运费")
	return p.Request("total-fee")
}
func astLogicTariffFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "base", "fee", "rate", "usage", "unit") || p.Attrs["_tariff_base"] != "true" || p.Attrs["_tariff_extra"] != "true" || p.Attrs["_rate_unit"] != p.Facts["unit"] || p.Attrs["_usage_unit"] != p.Facts["unit"] {
		return false
	}
	if v := p.Attrs["_base_echo"]; v != "" && (v != p.Facts["base"] || p.Attrs["_base_echo_unit"] != p.Facts["unit"]) {
		return false
	}
	for _, key := range []string{"base", "fee", "rate", "usage"} {
		n, ok := new(big.Rat).SetString(p.Facts[key])
		if !ok || n.Sign() < 0 {
			return false
		}
	}
	if p.Facts["unit"] != "kg" || !p.Fact("money", "cny") {
		return false
	}
	return p.CanonicalAttrs(map[string]string{"_fee_money": "cny", "_rate_money": "cny", "_shipment_classifier": "item", "_shipment_count": "1", "_tariff_base": "true", "_tariff_extra": "true", "_tariff_retain": "true", "_rate_unit": "kg", "_usage_unit": "kg", "_base_echo_unit": "kg", "_base_echo": p.Facts["base"], "_excess_unit": "kg", "_rate_denominator": "1"})
}
