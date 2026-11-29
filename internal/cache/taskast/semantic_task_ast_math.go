package taskast

import (
	"strings"
)

// Mathematical productions consume typed quantities and scoped predicates.
// Function words are admitted only at a production's grammatical positions;
// there is no residue vocabulary and output renderers never supply a fact.
func semanticASTMathGrammars() []semanticASTGrammar {
	lexicon := strings.Fields(`若 现 从 成 才 才能 买 到 之 且 并且 各 总和 其中 所 对应 完全 求出 进货 使用 就是 即 这 那 该 本 段 根 块 张 片 个 条 边 一律 的 其 它 同一 所给 已知 已 已经 已测得 现有 原 原始 当前 目前 现在 而 在 以 用 按 把 让 将 对于 对象 是 为 有 共 共有 量得 测得 确定 记录 标注 写 写作 记 记下 表示 计 作为 单位 数据 仍 本身 保持 相同 等长 等值 同 距离 长度 线段 测量 值 测量值 原测量值 测量记录 记录员 需 需要 要 应 应当 应该 须 必须 恰好 正好 等于 达到 改用 换用 换成 转换 转换为 换算 改为 统一为 重新 完成 进行 做 这次 本次 对应 结果 数值 读数 数 多少 几 求 计算 算出 给出 填写 填 登记 标注 核对 确认 请 请问 问 待求 所求 待核对 待 知道 要求 后 前 时 结束 补货 完 补完 补齐 补足 补到 补至 入库 补进 新增 增加 增加到 购入 采购 购买 还 尚 再 只 只有 只剩 尚未 还未 未 备齐 差 差额 目标 库存 总库存 存货 现货 实有 仓库 货架 里 中 商品 货物 总量 总数 数量 件数 计划 希望 设 定 设为 定为 目标量 目标库存 预期 最终 现存 已有 备 有了 已备 盘点 清点 到 所欠 货 补 缺口 够 为了 为达到 达成 所需
		平面 矩形 长方形 纸板 薄片 卡片 材料 区域 边框 板 宽 宽度 长 邻边 相邻 边长 分别 和 与 以及 所占 占 占用 覆盖 内部 面积 周长 对角线 平方 全部 边界 总长度 总长 相加 合起来 沿 沿着 完整 走 走完 绕 周围 计量 无 其它
		红 红色 蓝 蓝色 颜料 部分 配色 调色 配方 规则 体积 用量 量 取 量取 量好 准备 给定 配 配制 加 加入 每 倍 乘以 除以 相比 必须是 应等于 规定为 配比 比 之比 按照 采用 该用 该量 待配 仍然 尚缺`)
	grammars := []semanticASTGrammar{
		{Kind: "length_conversion", Lexicon: lexicon, Rules: []semanticASTRule{
			{Name: "length.given", Parse: semanticASTLengthGiven},
			{Name: "length.transform", Parse: semanticASTLengthTransform},
			{Name: "length.correspondence", Parse: semanticASTLengthCorrespondence},
			{Name: "length.representation", Parse: semanticASTLengthRepresentation},
			{Name: "length.request", Parse: semanticASTLengthRequest},
			{Name: "length.invariant", Parse: semanticASTLengthInvariant},
		}, Finish: semanticASTLengthFinish},
		{Kind: "rectangle", Lexicon: lexicon, Rules: []semanticASTRule{
			{Name: "rectangle.dimension", Parse: semanticASTRectDimension},
			{Name: "rectangle.pair", Parse: semanticASTRectPair},
			{Name: "rectangle.labeled-pair", Parse: semanticASTRectLabeledPair},
			{Name: "rectangle.relative-open", Parse: semanticASTRectRelativeOpen},
			{Name: "rectangle.request", Parse: semanticASTRectRequest},
			{Name: "rectangle.traversal", Parse: semanticASTRectTraversal},
			{Name: "rectangle.unit", Parse: semanticASTRectUnit},
			{Name: "rectangle.entity", Parse: semanticASTRectEntity},
		}, Finish: semanticASTRectFinish},
		{Kind: "inventory", Lexicon: lexicon, Rules: []semanticASTRule{
			{Name: "inventory.current", Parse: semanticASTStockCurrent},
			{Name: "inventory.goal", Parse: semanticASTStockGoal},
			{Name: "inventory.transition", Parse: semanticASTStockTransition},
			{Name: "inventory.request", Parse: semanticASTStockRequest},
			{Name: "inventory.request-alias", Parse: semanticASTStockRequestAlias},
		}, Finish: semanticASTStockFinish},
		{Kind: "volume_ratio", Lexicon: lexicon, Rules: []semanticASTRule{
			{Name: "ratio.given", Parse: semanticASTRatioGiven},
			{Name: "ratio.equation", Parse: semanticASTRatioEquation},
			{Name: "ratio.per", Parse: semanticASTRatioPer},
			{Name: "ratio.pair", Parse: semanticASTRatioPair},
			{Name: "ratio.request", Parse: semanticASTRatioRequest},
			{Name: "ratio.input-request", Parse: semanticASTRatioInputRequest},
			{Name: "ratio.pending", Parse: semanticASTRatioPending},
		}, Finish: semanticASTRatioFinish},
	}
	for index := range grammars {
		grammars[index].Lexicon = append(grammars[index].Lexicon, semanticASTMathRecordLexicon()...)
		grammars[index].Rules = append(grammars[index].Rules, semanticASTMathRecordRules(grammars[index].Kind)...)
	}
	return grammars
}

func semanticASTMathTry(p *semanticASTState, alternatives ...func(*semanticASTState) bool) bool {
	return p.Choose(alternatives...)
}

func semanticASTMathRequired(p *semanticASTState, roles ...string) bool {
	for _, role := range roles {
		if p.Facts[role] == "" {
			return false
		}
	}
	return true
}

func semanticASTMathCopula(p *semanticASTState) bool {
	return p.Take("为", "是", "有", "共有", "共", "记录为", "记为", "写为", "写作", "量得", "测得", "给定为", "确定为")
}

func semanticASTMathIntro(p *semanticASTState) {
	p.Optional("而")
	p.Optional("已知", "已测得", "现有", "对于")
}

func semanticASTMathAskPrefix(p *semanticASTState) bool {
	p.Optional("请", "请问")
	p.Optional("要", "需要", "需", "应", "应当", "应该", "还应", "还需要", "还需")
	return p.Take("求出", "求", "计算", "算出", "给出", "填写", "填", "登记", "标注", "核对", "确认", "知道", "记下")
}

func semanticASTMathAskTail(p *semanticASTState) bool {
	p.Optional("的")
	p.Optional("数值", "数", "值", "结果", "数量", "件数")
	p.Optional("应", "应当", "应该")
	p.Optional("是", "为", "有")
	return p.Take("多少", "几")
}

func semanticASTMathCount(p *semanticASTState, role string) bool {
	_, ok := p.Number(role)
	if !ok {
		return false
	}
	_, ok = p.Unit("_count_unit", "count")
	return ok
}

func semanticASTMathObjectPrefix(p *semanticASTState, classifiers ...string) (mode string, ok bool) {
	if p.Take("那") {
		p.Take(classifiers...)
		return "declare", true
	}
	if p.Take("这", "该", "本") {
		p.Take(classifiers...)
		return "mention", true
	}
	q := p.Clone()
	if n, yes := q.Number("_object_count"); yes {
		if n != "1" || !q.Take(classifiers...) {
			return "", false
		}
		*p = *q
		return "declare", true
	}
	return "mention", true
}
