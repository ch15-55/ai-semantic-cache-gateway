package taskast

import (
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
