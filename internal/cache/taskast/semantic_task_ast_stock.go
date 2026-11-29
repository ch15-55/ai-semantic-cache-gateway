package taskast

import (
	"strings"
)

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
