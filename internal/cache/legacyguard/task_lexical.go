package legacyguard

import (
	"math/big"
	"regexp"
	"strings"
	"unicode"
)

// A lexical proof assigns every semantic byte to a given, rule, or request
// component. It never drops a bag of familiar words. Spans retain the original
// compact-input offsets; punctuation is the only unowned residue permitted.
type semanticClauseSpan struct {
	start, end int
	owner      string
}

type semanticLexicalTask struct {
	rest    string
	facts   map[string]string
	valid   bool
	spans   []semanticClauseSpan
	owned   []bool
	targets map[string]bool
}

func newSemanticLexicalTask(text string) *semanticLexicalTask {
	return &semanticLexicalTask{rest: text, facts: map[string]string{}, valid: true, owned: make([]bool, len(text)), targets: map[string]bool{}}
}

func (p *semanticLexicalTask) request(target string) {
	if target == "" {
		p.valid = false
		return
	}
	p.targets[target] = true
	if len(p.targets) != 1 {
		p.valid = false
	}
}

func (p *semanticLexicalTask) set(key, value string) {
	if key == "_request" {
		p.request(value)
		return
	}
	value = semanticLexicalFact(key, value)
	if value == "" {
		p.valid = false
		return
	}
	if old, found := p.facts[key]; found && old != value {
		p.valid = false
	}
	p.facts[key] = value
}

func (p *semanticLexicalTask) take(re *regexp.Regexp, owner string, defaults ...string) int {
	if owner == "" || len(defaults)%2 != 0 {
		p.valid = false
		return 0
	}
	matches := re.FindAllStringSubmatchIndex(p.rest, -1)
	if len(matches) > 64 || len(p.spans)+len(matches) > 128 {
		p.valid = false
		return 0
	}
	raw := p.rest
	remaining := []byte(p.rest)
	for _, match := range matches {
		if match[0] == match[1] {
			p.valid = false
			continue
		}
		for pos := match[0]; pos < match[1]; pos++ {
			if p.owned[pos] {
				p.valid = false
			}
			p.owned[pos] = true
			remaining[pos] = ' '
		}
		p.spans = append(p.spans, semanticClauseSpan{match[0], match[1], owner})
		for i, name := range re.SubexpNames() {
			if name != "" && match[2*i] >= 0 {
				p.set(name, raw[match[2*i]:match[2*i+1]])
			}
		}
		for i := 0; i < len(defaults); i += 2 {
			p.set(defaults[i], defaults[i+1])
		}
	}
	p.rest = string(remaining)
	return len(matches)
}

func (p *semanticLexicalTask) complete(required ...string) bool {
	if !p.valid || len(p.targets) > 1 {
		return false
	}
	for _, key := range required {
		if p.facts[key] == "" {
			return false
		}
	}
	for _, r := range p.rest {
		if !unicode.IsSpace(r) && !strings.ContainsRune("，,。；;：:、？！?!“”\"（）()[]", r) {
			return false
		}
	}
	return true
}

func semanticLexicalKind(body string) string {
	if !semanticRelationNumericProbeRE.MatchString(body) {
		return ""
	}
	var kinds []string
	add := func(kind string, yes bool) {
		if yes {
			kinds = append(kinds, kind)
		}
	}
	add("rectangle", semanticRelationHasAny(body, "矩形", "长方形"))
	add("inventory", semanticRelationHasAny(body, "库存", "仓库", "补货", "入库", "现货", "货架", "盘点"))
	add("volume_ratio", semanticRelationHasAny(body, "颜料", "配色", "调色") || semanticRelationHasAny(body, "红色", "蓝色") && semanticRelationVolumeProbeRE.MatchString(body) && semanticRelationHasAny(body, "倍", "体积", "用量", "配方"))
	add("linear_tariff", semanticRelationHasAny(body, "运费", "运价", "包裹", "计费", "收费", "费用") && semanticRelationHasAny(body, "超", "基础费", "首重"))
	add("elapsed_time", semanticRelationHasAny(body, "分钟", "小时") && semanticRelationHasAny(body, "时刻", "开始", "启动", "起点", "开工", "完成", "结束"))
	add("account_and_quota", strings.Contains(body, "账户") && strings.Contains(body, "额度"))
	interval := semanticRelationHasAny(body, "读数", "数值", "当前值", "待判断值", "闭区间", "范围下限") && semanticRelationHasAny(body, "区间", "低于", "高于", "至少", "至多", "上下限", "边界", "端点", "范围", "含两端", "数值段")
	add("interval_membership", interval)
	add("set_membership", !interval && semanticRelationListProbeRE.MatchString(body) && semanticRelationHasAny(body, "集合", "名单", "清单", "取值", "请求数量", "请求量", "请求的数量"))
	add("length_conversion", !semanticRelationHasAny(body, "矩形", "长方形") && semanticRelationHasAny(body, "毫米", "厘米", "千米", "线段") && semanticRelationHasAny(body, "长度", "等长", "换算", "改用", "换成", "转换", "折合", "测量值", "计量"))
	if len(kinds) != 1 {
		if len(kinds) > 1 {
			return "?"
		}
		return ""
	}
	return kinds[0]
}

func semanticLexicalBody(kind, body string) (map[string]string, bool) {
	switch kind {
	case "length_conversion", "rectangle", "inventory", "volume_ratio":
		return semanticLexicalMathBody(kind, body)
	}
	p := newSemanticLexicalTask(body)
	var ok bool
	switch kind {
	case "account_and_quota":
		ok = semanticLexicalAccount(p)
	case "set_membership":
		ok = semanticLexicalSet(p)
	case "interval_membership":
		ok = semanticLexicalInterval(p)
	case "elapsed_time":
		ok = semanticLexicalTime(p)
	case "linear_tariff":
		ok = semanticLexicalTariff(p)
	}
	return p.facts, ok
}

func semanticLexicalDuration(p *semanticLexicalTask) bool {
	if p.facts["duration_unit"] == "小时" {
		value, ok := new(big.Rat).SetString(p.facts["duration"])
		if !ok {
			return false
		}
		p.facts["duration"] = value.Mul(value, big.NewRat(60, 1)).RatString()
	}
	delete(p.facts, "duration_unit")
	return !strings.HasPrefix(p.facts["duration"], "-")
}
