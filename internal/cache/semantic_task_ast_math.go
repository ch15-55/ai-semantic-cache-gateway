package cache

import "strings"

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

func semanticASTLengthSubject(p *semanticASTState, required bool) bool {
	if p.Take("它", "其") {
		p.Optional("的")
		p.Optional("长度")
		return p.Ref("physical-length")
	}
	if p.Take("同一", "等长", "等值") {
		p.Optional("段")
		if !p.Take("长度", "距离", "线段") {
			return false
		}
		return p.Ref("physical-length")
	}
	mode, ok := semanticASTMathObjectPrefix(p, "段", "根")
	if !ok {
		return false
	}
	p.Optional("原始", "原", "所给")
	if !p.Take("长度", "线段", "测量值", "原测量值", "测量记录", "记录") {
		return !required && mode == "mention"
	}
	p.Optional("的")
	return p.Entity("physical-length", mode)
}

func semanticASTLengthGiven(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	p.Optional("当前", "目前", "现在")
	if !semanticASTLengthSubject(p, true) {
		return false
	}
	p.Optional("已经", "已")
	p.Optional("确定")
	if !semanticASTMathCopula(p) {
		return false
	}
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	return true
}

func semanticASTLengthTransform(p *semanticASTState) bool {
	p.Optional("请")
	p.Optional("把", "将")
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	p.Optional("的")
	p.Optional("长度")
	if p.Take("等于") {
		if !p.Take("多少") {
			return false
		}
	} else {
		if !p.Take("换算", "转换", "换成", "改用") {
			return false
		}
		p.Optional("成", "为", "用")
	}
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	p.Optional("记录", "表示")
	return p.Entity("physical-length", "mention") && p.Request("length_conversion")
}

func semanticASTLengthCorrespondence(p *semanticASTState) bool {
	if !semanticASTMathAskPrefix(p) {
		return false
	}
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	p.Optional("的")
	if !p.Take("所对应", "对应") {
		return false
	}
	p.Optional("的")
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	if !p.Take("数", "数值", "长度", "结果") {
		return false
	}
	return p.Entity("physical-length", "mention") && p.Request("length_conversion")
}

func semanticASTLengthRepresentation(p *semanticASTState) bool {
	// The optional hypothetical scopes only the representation change itself.
	p.Optional("若", "现", "现在")
	p.Optional("请")
	if p.Take("把", "将") {
		if !semanticASTLengthSubject(p, true) {
			return false
		}
		p.Optional("的")
		p.Optional("单位", "计量单位")
		if !p.Take("改为", "统一为", "转换为", "换成") {
			return false
		}
	} else if !p.Take("改用", "换用", "换成", "转换为", "以", "用") {
		return false
	}
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	p.Optional("重新")
	p.Optional("记录", "标注", "表示", "计", "作为长度单位", "作为单位")
	p.Optional("的")
	p.Optional("等长", "等值")
	p.Optional("长度", "数值", "数")
	return p.Request("length_conversion")
}

func semanticASTLengthRequest(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		if semanticASTMathAskPrefix(q) {
			q.Optional("其")
			q.Optional("等长", "等值", "对应")
			q.Optional("的")
			if q.Take("以", "用") {
				if _, ok := q.Unit("target_unit", "length"); !ok {
					return false
				}
				q.Optional("计", "表示")
				q.Optional("的")
				if !q.Take("长度", "数值", "数", "结果") {
					return false
				}
			} else if _, ok := q.Unit("target_unit", "length"); ok {
				q.Optional("计")
				q.Optional("的")
				q.Optional("长度", "数值", "数")
			} else if !q.Take("换算结果", "对应读数", "数值", "换算", "长度") {
				return false
			}
			return q.Request("length_conversion")
		}
		return false
	}, func(q *semanticASTState) bool {
		if !semanticASTLengthSubject(q, true) {
			return false
		}
		q.Optional("应", "应该", "应当")
		if !q.Take("记为", "记录为", "写为", "写作", "是", "为") {
			return false
		}
		if !q.Take("多少", "几") {
			return false
		}
		if _, ok := q.Unit("target_unit", "length"); !ok {
			return false
		}
		return q.Request("length_conversion")
	}, func(q *semanticASTState) bool {
		q.Optional("请")
		if !q.Take("完成", "进行", "做") {
			return false
		}
		q.Optional("这次", "本次")
		q.Optional("长度")
		if !q.Take("换算") {
			return false
		}
		return q.Request("length_conversion")
	})
}

func semanticASTLengthInvariant(p *semanticASTState) bool {
	if !semanticASTLengthSubject(p, true) {
		return false
	}
	p.Optional("数据", "本身")
	p.Optional("仍", "仍然")
	if p.Take("表示") {
		if !p.Take("同一") || !p.Take("距离", "长度") {
			return false
		}
	} else {
		if !p.Take("保持") {
			return false
		}
		p.Optional("完全")
		if !p.Take("相同", "等长") {
			return false
		}
	}
	return true
}

func semanticASTLengthFinish(p *semanticASTState) bool {
	return semanticASTMathRequired(p, "value", "source_unit", "target_unit") && !strings.HasPrefix(p.Facts["value"], "-") &&
		p.CanonicalAttrs(map[string]string{"_object_count": "1"})
}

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
		semanticRectanglePhysicalLength(p.Facts["a"], p.Facts["a_unit"]).Cmp(semanticRectanglePhysicalLength(p.Facts["b"], p.Facts["b_unit"])) == 0 {
		return false
	}
	if p.Facts["a"]+"\x00"+p.Facts["a_unit"] > p.Facts["b"]+"\x00"+p.Facts["b_unit"] {
		p.Facts["a"], p.Facts["b"] = p.Facts["b"], p.Facts["a"]
		p.Facts["a_unit"], p.Facts["b_unit"] = p.Facts["b_unit"], p.Facts["a_unit"]
	}
	return p.CanonicalAttrs(map[string]string{"_object_count": "1", "shape": "rectangle", "_pair_count": "2", "explicit_adjacent": "true", "unlabeled_pair": "true", "_turns": "1", "_turn_unit": "turn"})
}

func semanticASTStockSubject(p *semanticASTState) bool {
	p.Optional("仓库", "货架")
	p.Optional("里", "中")
	p.Optional("的")
	if p.Take("商品", "货物") {
		p.Optional("库存", "总数", "总量")
		return true
	}
	return p.Take("库存", "总库存", "存货", "现货", "总量", "总数")
}

func semanticASTStockCurrent(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	p.Optional("仓库", "货架")
	p.Optional("里", "中")
	p.Optional("目前", "当前", "现在", "现存", "实有", "补货前")
	p.Optional("的")
	p.Optional("库存", "总库存", "存货", "现货", "商品", "货物")
	if !p.Take("已有", "现有", "已经有", "只有", "只剩", "有", "为", "是", "共", "已备", "现存") {
		return false
	}
	if !semanticASTMathCount(p, "stock") {
		return false
	}
	p.Optional("商品", "货物", "货")
	return p.Entity("stock", "mention")
}

func semanticASTStockGoal(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		q.Optional("补货")
		if !q.Take("库存", "总库存") || !q.Take("目标") {
			return false
		}
		q.Optional("为", "是", "设为", "定为")
		if !semanticASTMathCount(q, "target") {
			return false
		}
		return q.Entity("stock", "mention")
	}, func(q *semanticASTState) bool {
		q.Optional("计划", "希望", "要求", "要", "需要")
		q.Optional("把", "将")
		q.Optional("库存", "总库存", "总数", "总量")
		if !q.Take("补到", "补至", "补齐为", "补足为") {
			return false
		}
		if !semanticASTMathCount(q, "target") {
			return false
		}
		return q.Entity("stock", "mention")
	}, func(q *semanticASTState) bool {
		q.Optional("此次", "这次", "本次")
		if !q.Take("目标", "目标库存", "目标量") {
			return false
		}
		q.Optional("库存", "总库存", "总量", "总数")
		q.Optional("设为", "定为", "为", "是")
		q.Optional("恰好", "正好")
		if !semanticASTMathCount(q, "target") {
			return false
		}
		return q.Entity("stock", "mention")
	}, func(q *semanticASTState) bool {
		q.Optional("此次", "这次", "本次")
		if !q.Take("计划", "希望", "要求") {
			return false
		}
		q.Optional("把", "让")
		if !semanticASTStockSubject(q) {
			return false
		}
		q.Optional("恰好", "正好")
		if !q.Take("达到", "为", "是", "补齐为", "补足为", "补到", "补至") {
			return false
		}
		if !semanticASTMathCount(q, "target") {
			return false
		}
		return q.Entity("stock", "mention")
	}, func(q *semanticASTState) bool {
		if !q.Take("补货", "补齐", "补完", "备齐") {
			return false
		}
		q.Optional("结束", "完成")
		if !q.Take("后", "时") {
			return false
		}
		q.Optional("的")
		if !semanticASTStockSubject(q) {
			return false
		}
		desired := q.Optional("需", "需要", "应", "应当", "要求")
		q.Optional("恰好", "正好")
		if q.Take("定为", "设为") {
			desired = true
		} else if !q.Take("有", "为", "是", "达到", "应为", "应达到") {
			return false
		}
		if !semanticASTMathCount(q, "target") {
			return false
		}
		scope := "after_state_unproved"
		if desired {
			scope = "desired"
		}
		return q.Entity("stock", "mention") && q.Attr("_goal_scope", scope)
	})
}

func semanticASTStockTransition(p *semanticASTState) bool {
	p.Optional("这次", "本次")
	hasAsk := semanticASTMathAskPrefix(p)
	p.Optional("要", "需", "需要", "计划")
	p.Optional("把", "将")
	if !semanticASTStockSubject(p) || !p.Take("从") {
		return false
	}
	p.Optional("现有", "已有", "当前", "目前")
	p.Optional("的")
	if !semanticASTMathCount(p, "stock") {
		return false
	}
	if !p.Take("补到", "补至", "补足到", "补齐到", "增加到") {
		return false
	}
	if !semanticASTMathCount(p, "target") {
		return false
	}
	if hasAsk {
		p.Optional("所需")
		p.Optional("的")
		if !p.Take("进货", "补货", "补进", "购入", "采购") {
			return false
		}
		if !semanticASTMathCountNoun(p) {
			return false
		}
		p.Request("target_gap")
	}
	return p.Entity("stock", "mention")
}

func semanticASTMathCountNoun(p *semanticASTState) bool {
	if p.Take("数量") {
		return true
	}
	q := p.Clone()
	if _, ok := q.Unit("_ask_count_noun", "count"); !ok || !q.Take("数") {
		return false
	}
	*p = *q
	return true
}

func semanticASTStockRequest(p *semanticASTState) bool {
	p.Optional("请", "请问")
	p.Optional("仓库")
	hasAsk := semanticASTMathAskPrefix(p)
	p.Optional("还", "尚", "应", "需", "需要", "应当")
	p.Optional("再")
	if p.Take("购入", "采购", "购买", "买", "入库", "补进", "补货", "新增", "补齐", "补足") {
		p.Optional("的")
		if !semanticASTMathCountNoun(p) {
			if !p.Take("多少", "几") {
				return false
			}
			if _, ok := p.Unit("_ask_count", "count"); !ok {
				return false
			}
		} else if !hasAsk {
			if !semanticASTMathAskTail(p) {
				return false
			}
			p.Unit("_ask_count", "count")
		}
	} else if !p.Take("差额", "缺口") || !hasAsk {
		return false
	}
	return p.Request("target_gap")
}

func semanticASTStockRequestAlias(p *semanticASTState) bool {
	if !p.Take("差额", "缺口") || !p.Take("就是", "即", "等于") {
		return false
	}
	p.Optional("需", "需要", "应")
	if !p.Take("补进", "补货", "进货", "购入", "采购") {
		return false
	}
	p.Optional("的")
	if !semanticASTMathCountNoun(p) {
		return false
	}
	return p.Request("target_gap")
}

func semanticASTStockFinish(p *semanticASTState) bool {
	return semanticASTMathRequired(p, "stock", "target") && !strings.HasPrefix(p.Facts["stock"], "-") && !strings.HasPrefix(p.Facts["target"], "-") &&
		p.CanonicalAttrs(map[string]string{"_count_unit": "item", "_ask_count": "item", "_ask_count_noun": "item", "_goal_scope": "desired"})
}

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
