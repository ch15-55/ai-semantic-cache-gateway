package cache

import "strings"

// Record clauses bind the same typed roles as the existing task grammars.
// A field name, cardinality or unit identity has its own production; none is
// discarded as residue and output renderers cannot provide a missing fact.
func semanticASTMathRecordLexicon() []string {
	return strings.Fields(`项 栏 关系 报告 相等 使用 记作 尺寸 用于 整圈 由 构成 长边 宽边 合计 求得 盘点数 批 达到 应当 除以 这份 总量 原始表格 作 来 这项 该项 该段 这块 使`)
}

func semanticASTMathRecordRules(kind string) []semanticASTRule {
	switch kind {
	case "length_conversion":
		return []semanticASTRule{{"length.record-unit", semanticASTLengthRecordUnit}, {"length.record-value", semanticASTLengthRecordValue}, {"length.record-target", semanticASTLengthRecordTarget}, {"length.unit-identity", semanticASTLengthUnitIdentity}, {"length.relative-value", semanticASTLengthRelativeValue}, {"length.relative-request", semanticASTLengthRelativeRequest}}
	case "rectangle":
		return []semanticASTRule{{"rectangle.record-pair", semanticASTRectRecordPair}, {"rectangle.relative-record", semanticASTRectRelativeRecord}, {"rectangle.record-area", semanticASTRectRecordArea}, {"rectangle.record-unit", semanticASTRectRecordUnit}, {"rectangle.boundary-pairs", semanticASTRectBoundaryPairs}, {"rectangle.boundary-total", semanticASTRectBoundaryTotal}, {"rectangle.edge-sum", semanticASTRectEdgeSum}}
	case "inventory":
		return []semanticASTRule{{"inventory.record-current", semanticASTStockRecordCurrent}, {"inventory.record-goal", semanticASTStockRecordGoal}, {"inventory.record-gap", semanticASTStockRecordGap}}
	case "volume_ratio":
		return []semanticASTRule{{"ratio.record-given", semanticASTRatioRecordGiven}, {"ratio.quotient", semanticASTRatioQuotient}, {"ratio.record-per", semanticASTRatioRecordPer}, {"ratio.record-request", semanticASTRatioRecordRequest}}
	}
	return nil
}

func semanticASTLengthRecordUnit(p *semanticASTState) bool {
	if !p.Take("测量记录", "原始记录", "原始表格") || !p.Take("以", "用") {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	if !p.Take("填写", "记录", "登记") {
		return false
	}
	return p.Entity("physical-length", "mention")
}

func semanticASTLengthRecordValue(p *semanticASTState) bool {
	p.Optional("其中")
	if !p.Take("这项", "该项", "这段", "该段") || !p.Take("长度") || !p.Ref("physical-length") {
		return false
	}
	p.Optional("的")
	if !p.Take("数值", "值") || !semanticASTMathCopula(p) {
		return false
	}
	_, ok := p.Number("value")
	return ok
}

func semanticASTLengthRecordTarget(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		q.Optional("现在", "目前")
		q.Optional("要", "需要")
		if !q.Take("把", "将") || !q.Take("同一", "这项", "该项", "这段", "该段") || !q.Take("长度") || !q.Ref("physical-length") || !q.Take("登记到", "填写到", "记录到") {
			return false
		}
		if _, ok := q.Unit("target_unit", "length"); !ok {
			return false
		}
		return q.Take("栏") && q.Request("length_conversion")
	}, func(q *semanticASTState) bool {
		if _, ok := q.Unit("target_unit", "length"); !ok || !q.Take("栏") || !q.Ref("physical-length") {
			return false
		}
		q.Optional("应", "应当", "需要")
		return q.Take("填", "填写", "登记") && q.Take("多少") && q.Request("length_conversion")
	})
}

func semanticASTLengthUnitIdentity(p *semanticASTState) bool {
	if !p.Take("按", "按照") || !p.Ref("physical-length") {
		return false
	}
	a, ok := p.Number("_identity_a")
	if !ok {
		return false
	}
	au, ok := p.Unit("_identity_a_unit", "length")
	if !ok {
		return false
	}
	if !p.Take("对应", "等于") {
		return false
	}
	b, ok := p.Number("_identity_b")
	if !ok {
		return false
	}
	bu, ok := p.Unit("_identity_b_unit", "length")
	if !ok || !p.Take("的关系") {
		return false
	}
	x, y := semanticRectanglePhysicalLength(a, au), semanticRectanglePhysicalLength(b, bu)
	if x.Sign() <= 0 || y.Sign() <= 0 || x.Cmp(y) != 0 {
		p.conflict = true
		p.hardConflict = true
		return true
	}
	for _, key := range []string{"_identity_a", "_identity_a_unit", "_identity_b", "_identity_b_unit"} {
		delete(p.Attrs, key)
	}
	return true
}

func semanticASTLengthRelativeValue(p *semanticASTState) bool {
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok || !p.Take("表示的") {
		return false
	}
	n, ok := p.Number("_object_count")
	if !ok {
		return false
	}
	if !p.Take("段") || !p.Take("长度") || !p.Take("需要", "要") || !p.Take("以", "用") {
		return false
	}
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	if !p.Take("作", "作为") || !p.Take("单位") || !p.Take("报告", "记录", "表示") {
		return false
	}
	if n != "1" {
		p.conflict = true
		p.hardConflict = true
	}
	return p.Entity("physical-length", "declare") && p.Request("length_conversion")
}

func semanticASTLengthRelativeRequest(p *semanticASTState) bool {
	if !semanticASTMathAskPrefix(p) {
		return false
	}
	if !p.Take("与") || !p.Take("这段", "该段", "同一") || !p.Take("长度") || !p.Ref("physical-length") || !p.Take("相等") {
		return false
	}
	p.Optional("的")
	if _, ok := p.Unit("target_unit", "length"); !ok || !p.Take("数值", "数", "值") {
		return false
	}
	return p.Request("length_conversion")
}

func semanticASTRectRecordPair(p *semanticASTState) bool {
	if !semanticASTRectNoun(p, false) {
		return false
	}
	n, ok := p.Number("_pair_count")
	if !ok {
		return false
	}
	p.Optional("条")
	if !p.Take("相邻") || !p.Take("边") || !p.Take("分别") || !p.Take("记作", "记录为", "标注为") || !p.Take("长", "长度") {
		return false
	}
	if _, ok := p.Number("a"); !ok {
		return false
	}
	if _, ok := p.Unit("a_unit", "length"); !ok {
		return false
	}
	if !p.Take("、", "和", "与", "，", ",") || !p.Take("宽", "宽度") {
		return false
	}
	if _, ok := p.Number("b"); !ok {
		return false
	}
	if _, ok := p.Unit("b_unit", "length"); !ok {
		return false
	}
	if n != "2" {
		p.conflict = true
		p.hardConflict = true
	}
	return p.Entity("rectangle", "mention") && p.Attr("shape", "rectangle") && p.Attr("explicit_adjacent", "true")
}

func semanticASTRectRelativeRecord(p *semanticASTState) bool {
	p.Optional("要", "需要")
	if !p.Take("为") {
		return false
	}
	n, ok := p.Number("_object_count")
	if !ok {
		return false
	}
	if !p.Take("个", "块", "张", "片") || !p.Take("长", "长度") {
		return false
	}
	if _, ok := p.Number("a"); !ok {
		return false
	}
	if _, ok := p.Unit("a_unit", "length"); !ok {
		return false
	}
	if !p.Take("、", "和", "与", "，", ",") || !p.Take("宽", "宽度") {
		return false
	}
	if _, ok := p.Number("b"); !ok {
		return false
	}
	if _, ok := p.Unit("b_unit", "length"); !ok {
		return false
	}
	if !p.Take("的") || !p.Take("矩形", "长方形") || !p.Take("填写") || !p.Take("面积栏", "面积") {
		return false
	}
	if n != "1" {
		p.conflict = true
		p.hardConflict = true
	}
	return p.Entity("rectangle", "declare") && p.Attr("shape", "rectangle") && p.Fact("task", "area") && p.Request("area")
}

func semanticASTRectRecordArea(p *semanticASTState) bool {
	p.Optional("请")
	if !p.Take("计算", "求", "算出") || !p.Take("这块", "该块", "这个", "该") || !p.Ref("rectangle") || !p.Take("矩形", "长方形") {
		return false
	}
	p.Optional("内部")
	if !p.Take("所占") || !p.Take("平面") {
		return false
	}
	p.Optional("的")
	return p.Take("面积") && p.Fact("task", "area") && p.Request("area")
}

func semanticASTRectRecordUnit(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		if !q.Take("数值") || !q.Take("使用", "用", "以") {
			return false
		}
		_, ok := q.Unit("output_unit", "area")
		return ok
	}, func(q *semanticASTState) bool {
		q.Optional("请")
		if !q.Take("将", "把") {
			return false
		}
		n, ok := q.Number("_record_side_count")
		if !ok {
			return false
		}
		if !q.Take("边") || !q.Take("尺寸") || !q.Ref("rectangle") || !semanticASTMathRequired(q, "a", "a_unit", "b", "b_unit") || !q.Take("用于") || !q.Take("面积") || !q.Take("计算") {
			return false
		}
		delete(q.Attrs, "_record_side_count")
		if n != "2" {
			q.conflict = true
			q.hardConflict = true
		}
		return q.Fact("task", "area") && q.Request("area")
	}, func(q *semanticASTState) bool {
		q.Optional("并")
		if !q.Take("以", "用") {
			return false
		}
		if _, ok := q.Unit("output_unit", "area"); !ok || !q.Take("给出") || !q.Take("结果") || q.Facts["task"] != "area" {
			return false
		}
		return q.Request("area")
	})
}

func semanticASTRectBoundaryPairs(p *semanticASTState) bool {
	if !semanticASTRectNoun(p, true) || !p.Take("边界") || !p.Take("由") {
		return false
	}
	validCount := true
	for i, role := range []string{"a", "b"} {
		key := "_boundary_count_" + role
		n, ok := p.Number(key)
		if !ok {
			return false
		}
		validCount = validCount && n == "2"
		if !p.Take("条") {
			return false
		}
		if _, ok := p.Number(role); !ok {
			return false
		}
		if _, ok := p.Unit(role+"_unit", "length"); !ok {
			return false
		}
		p.Optional("的")
		if i == 0 {
			if !p.Take("长边") || !p.Take("与", "和", "、") {
				return false
			}
		} else if !p.Take("宽边") {
			return false
		}
		delete(p.Attrs, key)
	}
	if !p.Take("构成") {
		return false
	}
	if !validCount {
		p.conflict = true
		p.hardConflict = true
	}
	return true
}

func semanticASTRectBoundaryTotal(p *semanticASTState) bool {
	if !p.Take("沿", "沿着") || !p.Take("整") {
		return false
	}
	if _, ok := p.Unit("_turn_unit", "turn"); !ok || !p.Ref("rectangle") || !p.Take("边界") {
		return false
	}
	p.Attr("_turns", "1")
	p.Optional("的")
	if !p.Take("总长度", "总长") || !p.Take("是") || !p.Take("多少") {
		return false
	}
	if _, ok := p.Unit("output_unit", "length"); !ok {
		return false
	}
	return p.Fact("task", "perimeter") && p.Request("perimeter")
}

func semanticASTRectEdgeSum(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		q.Optional("请")
		if !q.Take("将", "把") || !q.Take("它", "其") || !q.Ref("rectangle") {
			return false
		}
		n, ok := q.Number("_edge_sum_count")
		if !ok {
			return false
		}
		if !q.Take("条") || !q.Take("边") || !q.Take("的") || !q.Take("长度") || !q.Take("合计", "相加") {
			return false
		}
		delete(q.Attrs, "_edge_sum_count")
		if n != "4" {
			q.conflict = true
			q.hardConflict = true
		}
		return q.Fact("task", "perimeter") && q.Request("perimeter")
	}, func(q *semanticASTState) bool {
		if !q.Take("求得", "求出") || !q.Take("以", "用") {
			return false
		}
		if _, ok := q.Unit("output_unit", "length"); !ok || !q.Take("计量") {
			return false
		}
		q.Optional("的")
		return q.Take("周长") && q.Fact("task", "perimeter") && q.Request("perimeter")
	})
}

func semanticASTStockRecordCurrent(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		if !q.Take("库存") || !q.Take("盘点数") || !q.Take("是", "为") || !semanticASTMathCount(q, "stock") {
			return false
		}
		return q.Entity("stock", "mention")
	}, func(q *semanticASTState) bool {
		n, ok := q.Number("_record_batch")
		if !ok {
			return false
		}
		if !q.Take("批") || !q.Take("商品") || !q.Take("现存", "已有", "现有") || !semanticASTMathCount(q, "stock") {
			return false
		}
		delete(q.Attrs, "_record_batch")
		if n != "1" {
			q.conflict = true
			q.hardConflict = true
		}
		return q.Entity("stock", "declare")
	})
}

func semanticASTStockRecordGoal(p *semanticASTState) bool {
	p.Optional("本次", "这次")
	if !p.Take("补货") || !p.Take("要", "需要") || !p.Take("让", "使") || !p.Take("库存") || !p.Take("达到") || !semanticASTMathCount(p, "target") {
		return false
	}
	return p.Entity("stock", "mention")
}

func semanticASTStockRecordGap(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		q.Optional("请")
		if !q.Take("确定", "计算", "算出") || !q.Take("从") || !q.Take("现有") || !semanticASTMathCountNoun(q) || !q.Ref("stock") || !semanticASTMathRequired(q, "stock", "target") || !q.Take("补到") || !q.Take("目标") || !semanticASTMathCountNoun(q) || !q.Take("尚缺") || !q.Take("多少") {
			return false
		}
		if _, ok := q.Unit("_record_gap_unit", "count"); !ok {
			return false
		}
		if !q.Take("商品") {
			return false
		}
		delete(q.Attrs, "_record_gap_unit")
		return q.Request("target_gap")
	}, func(q *semanticASTState) bool {
		if !q.Take("应当", "应", "应该") || !q.Take("补进") {
			return false
		}
		q.Optional("的")
		if !q.Take("商品") || !q.Take("数量") || !q.Take("是") || !q.Take("多少") {
			return false
		}
		if _, ok := q.Unit("_record_gap_unit", "count"); !ok {
			return false
		}
		delete(q.Attrs, "_record_gap_unit")
		return q.Ref("stock") && q.Request("target_gap")
	})
}

func semanticASTRatioRecordGiven(p *semanticASTState) bool {
	p.Optional("这次", "本次")
	if !p.Take("配色记录", "调色") {
		return false
	}
	p.Optional("确定", "已确定取")
	if !semanticASTRatioColor(p, "known_role") {
		return false
	}
	semanticASTRatioQuantityNoun(p)
	p.Optional("为", "是")
	if _, ok := p.Number("known_n"); !ok {
		return false
	}
	_, ok := p.Unit("known_unit", "volume")
	return ok
}

func semanticASTRatioQuotient(p *semanticASTState) bool {
	if !semanticASTRatioColor(p, "right") || !p.Take("体积") || !p.Take("除以") || !semanticASTRatioColor(p, "left") || !p.Take("体积") || !p.Take("必须") || !p.Take("等于") {
		return false
	}
	if _, ok := p.Number("right_n"); !ok {
		return false
	}
	return p.Fact("left_n", "1") && p.Attr("ratio_rule", "equality")
}

func semanticASTRatioRecordPer(p *semanticASTState) bool {
	if !p.Take("配比") || !p.Take("要求") || !p.Take("每") {
		return false
	}
	if _, ok := p.Number("left_n"); !ok {
		return false
	}
	_, ok := p.Unit("_ratio_left_unit", "volume")
	if !ok || !semanticASTRatioColor(p, "left") || !p.Take("对应") {
		return false
	}
	if _, ok := p.Number("right_n"); !ok {
		return false
	}
	_, ok = p.Unit("_ratio_right_unit", "volume")
	if !ok || !semanticASTRatioColor(p, "right") {
		return false
	}
	return p.Attr("ratio_rule", "equality") && p.Attr("ratio_basis", "volume")
}

func semanticASTRatioRecordRequest(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		if !q.Take("这", "本") {
			return false
		}
		if _, ok := q.Unit("_record_recipe_unit", "part"); !ok || !q.Take("配色") || q.Attrs["ratio_rule"] != "equality" || !q.Take("需要的") || !semanticASTRatioColor(q, "ask_role") || !q.Take("体积") || !q.Take("是") || !q.Take("多少") {
			return false
		}
		if _, ok := q.Unit("ask_unit", "volume"); !ok {
			return false
		}
		delete(q.Attrs, "_record_recipe_unit")
		return q.Request("ratio_volume")
	}, func(q *semanticASTState) bool {
		if !semanticASTMathAskPrefix(q) || !q.Take("应配的") || !semanticASTRatioColor(q, "ask_role") || !q.Take("总量") {
			return false
		}
		return q.Request("ratio_volume")
	})
}
