package cache

import "strings"

const semanticTariffUnit = `(?:千克|kg|件|次|tokens|token|请求)`

var semanticTariffPatterns = []semanticRelationPattern{
	semanticTaskPattern(`运费规则[:：]首(?P<included>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)收(?P<base>` + semanticRelationNumber + `)元[，,]超出部分每(?P<rate_unit>` + semanticTariffUnit + `)另收(?P<rate>` + semanticRelationNumber + `)元[。]包裹重(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)[，,]总运费是多少`),
	semanticTaskPattern(`请依此计价[:：]首(?P<included>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)收(?P<base>` + semanticRelationNumber + `)元[，,]超出部分每(?P<rate_unit>` + semanticTariffUnit + `)另收(?P<rate>` + semanticRelationNumber + `)元[。]重量为(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)时费用合计多少`),
	semanticTaskPattern(`若包裹有(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)[，,]且首(?P<included>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)收(?P<base>` + semanticRelationNumber + `)元[，,]超出部分每(?P<rate_unit>` + semanticTariffUnit + `)另收(?P<rate>` + semanticRelationNumber + `)元[，,]请计算最终运费`),
	semanticTaskPattern(`请结算包裹运费[:：]重量(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)[；;]含(?P<included>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)的基础费为(?P<base>` + semanticRelationNumber + `)元[，,]此后按每(?P<rate_unit>` + semanticTariffUnit + `)(?P<rate>` + semanticRelationNumber + `)元加收`),
	semanticTaskPattern(`基础(?P<base>` + semanticRelationNumber + `)元覆盖前(?P<included>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)[，,]每超出一(?P<rate_unit>` + semanticTariffUnit + `)加(?P<rate>` + semanticRelationNumber + `)元[。]寄送(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)共支付多少`),
	semanticTaskPattern(`计费规则[:：]前(?P<included>`+semanticRelationNumber+`)(?P<unit>`+semanticTariffUnit+`)免费[，,]超出部分每(?P<rate_unit>`+semanticTariffUnit+`)(?:收|收费)(?P<rate>`+semanticRelationNumber+`)元[。；;](?:已使用|使用量为|本次使用)(?P<usage>`+semanticRelationNumber+`)(?P<usage_unit>`+semanticTariffUnit+`)[，,](?:总费用是多少|应支付多少元)`, "base", "0"),
	semanticTaskPattern(`(?:本次)?使用(?P<usage>`+semanticRelationNumber+`)(?P<usage_unit>`+semanticTariffUnit+`)[，,]免费额度为(?P<included>`+semanticRelationNumber+`)(?P<unit>`+semanticTariffUnit+`)[，,]超过后按每(?P<rate_unit>`+semanticTariffUnit+`)(?P<rate>`+semanticRelationNumber+`)元收费[，,]求总费用`, "base", "0"),
}

func semanticTariffTaskDetected(text string) bool {
	return semanticRelationHasAny(text, "运费", "费用", "计价", "结算", "基础费", "基础", "免费额度", "免费") &&
		strings.Contains(text, "每") && semanticRelationHasAny(text, "超出", "超过", "此后")
}

func semanticTariffCanonicalUnit(unit string) string {
	if unit == "千克" {
		return "kg"
	}
	if unit == "tokens" {
		return "token"
	}
	return unit
}

func semanticTariffRelation(f map[string]string) string {
	included, base, rate, usage := semanticRelationNumeric(f["included"]), semanticRelationNumeric(f["base"]), semanticRelationNumeric(f["rate"]), semanticRelationNumeric(f["usage"])
	unit := semanticTariffCanonicalUnit(f["unit"])
	if included == "" || base == "" || rate == "" || usage == "" || unit == "" ||
		unit != semanticTariffCanonicalUnit(f["rate_unit"]) || unit != semanticTariffCanonicalUnit(f["usage_unit"]) {
		return "?"
	}
	return semanticRelationSignature("linear_tariff", unit, included, base, rate, usage, "cny", "total")
}
