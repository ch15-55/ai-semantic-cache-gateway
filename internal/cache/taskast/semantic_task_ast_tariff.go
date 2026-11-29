package taskast

import (
	"math/big"
)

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
