package cache

import (
	"encoding/json"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// The v5 view is a proof of a complete, context-free task AND its output
// contract. Clauses are parsed independently (including role bindings), so
// their order and harmless object descriptions need not be identical. Every
// remaining token must belong to the bounded grammar; an unconsumed condition,
// number, unit or instruction invalidates the whole proof.
type semanticTaskV5View struct {
	kind, relation string
	facts          map[string]string
}

type semanticTaskBody struct {
	rest  string
	facts map[string]string
	valid bool
}

func semanticV5RE(text string) *regexp.Regexp { return regexp.MustCompile(text) }

func semanticV5Body(text string) *semanticTaskBody {
	return &semanticTaskBody{rest: text, facts: map[string]string{}, valid: true}
}

func (p *semanticTaskBody) set(key, value string) {
	if value == "" {
		p.valid = false
		return
	}
	if old, exists := p.facts[key]; exists && old != value {
		p.valid = false
	}
	p.facts[key] = value
}

func (p *semanticTaskBody) take(re *regexp.Regexp, defaults ...string) int {
	matches := re.FindAllStringSubmatchIndex(p.rest, -1)
	if len(matches) > 64 {
		p.valid = false
		return 0
	}
	var out strings.Builder
	start := 0
	for _, match := range matches {
		out.WriteString(p.rest[start:match[0]])
		out.WriteByte(' ')
		for i, name := range re.SubexpNames() {
			if name != "" && match[2*i] >= 0 {
				p.set(name, p.rest[match[2*i]:match[2*i+1]])
			}
		}
		for i := 0; i < len(defaults); i += 2 {
			p.set(defaults[i], defaults[i+1])
		}
		start = match[1]
	}
	if len(matches) != 0 {
		out.WriteString(p.rest[start:])
		p.rest = out.String()
	}
	return len(matches)
}

func (p *semanticTaskBody) numeric(keys ...string) bool {
	for _, key := range keys {
		value := semanticRelationNumeric(p.facts[key])
		if value == "" {
			return false
		}
		p.facts[key] = value
	}
	return p.valid
}

func (p *semanticTaskBody) complete(re *regexp.Regexp, required ...string) bool {
	if !p.valid || !re.MatchString(p.rest) {
		return false
	}
	for _, key := range required {
		if p.facts[key] == "" {
			return false
		}
	}
	return true
}

func semanticV5Remainder(terms ...string) *regexp.Regexp {
	// Longest first is only an efficiency choice; the anchored regexp still
	// has to account for the entire remainder. No wildcard Chinese text.
	sort.SliceStable(terms, func(i, j int) bool { return len(terms[i]) > len(terms[j]) })
	for i := range terms {
		terms[i] = regexp.QuoteMeta(terms[i])
	}
	return semanticV5RE(`^(?:[\s，,。；;：:、？！?!“”"（）()\[\]]|` + strings.Join(terms, "|") + `)*$`)
}

func semanticTaskV5Proof(question string) (*semanticTaskV5View, bool) {
	if len(question) > 16384 || strings.Contains(question, "`") || semanticRelationSplitNumberRE.MatchString(question) {
		return nil, false
	}
	contract := semanticSplitTaskOutput(question)
	if !contract.Present {
		return nil, false
	}
	if !contract.Valid || strings.ContainsAny(contract.Raw, "\r\n") {
		return nil, true
	}
	ast := semanticASTRun(contract.Body, semanticASTAllGrammars())
	if ast.HardReject {
		return nil, true
	}
	if len(ast.Candidates) == 1 {
		candidate := ast.Candidates[0]
		return semanticTaskBindView(contract, candidate.Kind, candidate.Facts)
	}
	body := strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, contract.Body)
	kind := semanticV5TaskKind(body)
	if kind == "" || kind == "?" {
		if lexicalKind := semanticLexicalKind(body); lexicalKind != "" && lexicalKind != "?" {
			kind = lexicalKind
		}
	}
	if kind == "" {
		return nil, false
	}
	p := semanticV5Body(body)
	var ok bool
	switch kind {
	case "length_conversion":
		ok = semanticV5LengthBody(p)
	case "rectangle":
		ok = semanticV5RectangleBody(p)
	case "inventory":
		ok = semanticV5InventoryBody(p)
	case "volume_ratio":
		ok = semanticV5RatioBody(p)
	case "linear_tariff":
		ok = semanticV5TariffBody(p)
	case "elapsed_time":
		ok = semanticV5TimeBody(p)
	case "account_and_quota":
		ok = semanticV5AccountBody(p)
	case "set_membership":
		ok = semanticV5SetBody(p)
	case "interval_membership":
		ok = semanticV5IntervalBody(p)
	}
	if !ok {
		if facts, proved := semanticLexicalBody(kind, body); proved {
			p.facts = facts
		} else {
			return nil, true
		}
	}
	return semanticTaskBindView(contract, kind, p.facts)
}

// All task parsers share the complete, independent renderer binder. A parsed
// AST cannot borrow missing facts from its renderer or retry a weaker parser
// after the binder rejects its requested unit, literal, or conditional branch.
func semanticTaskBindView(contract semanticTaskOutputContract, kind string, facts map[string]string) (*semanticTaskV5View, bool) {
	renderer, ok := semanticBindTaskOutput(contract, kind, facts)
	if !ok {
		return nil, true
	}
	if _, repeatedUnit := facts["output_unit"]; repeatedUnit {
		if kind != "rectangle" {
			return nil, true // Only the rectangle binder validates this field.
		}
		// The independent renderer binder just proved the explicit body unit
		// identical to its output unit. Keep that constraint once, in the full
		// renderer identity; never discard it before this validation.
		withoutRepeatedUnit := make(map[string]string, len(facts)-1)
		for key, value := range facts {
			if key != "output_unit" {
				withoutRepeatedUnit[key] = value
			}
		}
		facts = withoutRepeatedUnit
	}
	fields, err := json.Marshal(facts) // string map keys are deterministically sorted
	if err != nil {
		return nil, true
	}
	return &semanticTaskV5View{kind: kind, facts: facts, relation: semanticRelationSignature("closed_task_v5", kind, string(fields), renderer)}, true
}

func semanticV5TaskKind(body string) string {
	// Detection is deliberately wider than the accepted grammars. Related but
	// incomplete tasks are UNKNOWN, rather than escaping a one-sided hard gate.
	if !semanticRelationNumericProbeRE.MatchString(body) {
		return ""
	}
	kinds := make([]string, 0, 2)
	add := func(kind string, found bool) {
		if found {
			kinds = append(kinds, kind)
		}
	}
	add("rectangle", semanticRelationHasAny(body, "矩形", "长方形"))
	add("inventory", semanticRelationHasAny(body, "补货", "库存", "现货", "货架", "这批货"))
	add("volume_ratio", semanticRelationHasAny(body, "颜料", "配色", "调色"))
	add("linear_tariff", semanticTariffTaskDetected(body) || (strings.Contains(body, "基础费") && strings.Contains(body, "元/")) || (strings.Contains(body, "运价") && strings.Contains(body, "每")))
	add("elapsed_time", semanticRelationHasAny(body, "分钟", "小时") && semanticRelationHasAny(body, "开始", "启动", "起点", "开工", "完成", "结束"))
	add("account_and_quota", strings.Contains(body, "账户") && strings.Contains(body, "额度"))
	add("interval_membership", semanticRelationHasAny(body, "闭区间", "读数", "至少") && semanticRelationHasAny(body, "区间", "至多", "不大于", "边界", "端点", "范围"))
	add("set_membership", semanticRelationListProbeRE.MatchString(body) && semanticRelationHasAny(body, "集合", "白名单", "取值", "中的一个", "中的值"))
	add("length_conversion", semanticRelationHasAny(body, "厘米", "毫米", "千米", "线段", "长度单位") && semanticRelationHasAny(body, "换", "改用", "单位表示", "统一以"))
	if len(kinds) != 1 {
		if len(kinds) != 0 {
			return "?"
		}
		return ""
	}
	return kinds[0]
}

var (
	v5LengthDirectRE      = semanticV5RE(`(?:把|将)?(?P<value>` + semanticRelationNumber + `)(?P<source_unit>` + semanticRelationLength + `)(?:换算|转换|折合|折算|换)(?:为|成)(?P<target_unit>` + semanticRelationLength + `)`)
	v5LengthValueRE       = semanticV5RE(`(?:长度(?:用(?P<source_unit>厘米|毫米|千米|米)(?:记录|填写))?(?:为|是)|长度表里填的是|原始数据是|一个)(?P<value>` + semanticRelationNumber + `)(?P<source_unit2>` + semanticRelationLength + `)?(?:长的线段)?`)
	v5LengthTargetRE      = semanticV5RE(`(?:(?:同一长度)?(?:改用|若统一以|以)|目标单位是|换(?:算)?成)(?P<target_unit>` + semanticRelationLength + `)(?:为单位表示|表示|填写|以后)?`)
	v5LengthScalarRE      = semanticV5RE(`(?:有一个)?长度数值(?P<value>` + semanticRelationNumber + `)[，,]它的单位是(?P<source_unit>` + semanticRelationLength + `)`)
	v5LengthRequestRE     = semanticV5RE(`(?:换算后的长度数值|这个数值|应填|是多少|多少)(?:是多少|应填多少)?[？?]?`)
	v5LengthRemainder     = semanticV5Remainder("请做长度单位换算", "长度单位换算", "一个", "长度", "换算结果", "以", "为单位表示", "应填", "这个数值", "它", "同一", "请", "若", "后", "是", "为", "多少")
	v5InventoryStockRE    = semanticV5RE(`(?:仓库现有|库存盘点数为|货架目前存放|这批货还剩|目前只有|当前只有|现货数量是|现有库存|当前库存|目前库存|已有库存)(?P<stock>` + semanticRelationNumber + `)件(?:商品|货)?`)
	v5InventoryTargetRE   = semanticV5RE(`(?:补货后要达到|目标库存(?:设为|是)|这次将总数补至|计划补足到总共|补货目标是让库存总量达到|要补到总库存|要补到|目标为)(?P<target>` + semanticRelationNumber + `)件`)
	v5InventoryRequestRE  = semanticV5RE(`(?:需要补进几件|求从现有数量补足到目标的差额|请算补货量|补进的数量应是多少|还差多少件需要补上|应该新增几件货|需要补货多少件|还需补多少件|应再补多少件)`)
	v5InventoryRemainder  = semanticV5Remainder("而", "请", "计算")
	v5RectangleLengthRE   = semanticV5RE(`(?:长度|长)(?:为|是|量得)?(?P<a>` + semanticRelationNumber + `)(?P<a_unit>` + semanticRelationLength + `)`)
	v5RectangleWidthRE    = semanticV5RE(`(?:宽度|宽)(?:为|是|量得)?(?P<b>` + semanticRelationNumber + `)(?P<b_unit>` + semanticRelationLength + `)`)
	v5RectangleAdjacentRE = semanticV5RE(`(?:两条邻边|两条相邻边|相邻的两边|两(?:条)?边)(?:的长度)?分别(?:长|为|是)?(?P<a>` + semanticRelationNumber + `)(?P<a_unit>` + semanticRelationLength + `)(?:和|、|，|,)(?P<b>` + semanticRelationNumber + `)(?P<b_unit>` + semanticRelationLength + `)`)
	v5RectangleTaskRE     = semanticV5RE(`(?:对角线(?:长度)?的平方|对角线平方|面积|周长|边框一周的长度|四边总长|边界总长|沿它的边界绕一整圈有多长)`)
	v5RectangleRemainder  = semanticV5Remainder("已知一张", "已知", "一个", "一块", "这块", "这张", "这个", "请把", "请计算", "请给出", "算出来", "求", "计算", "对", "矩形", "长方形", "纸板", "边框", "薄片", "区域", "所占的", "围成它的", "它的", "的", "其", "是多少", "有多大")
)

func semanticV5LengthBody(p *semanticTaskBody) bool {
	p.take(v5LengthDirectRE)
	p.take(v5LengthScalarRE)
	p.take(v5LengthValueRE)
	p.take(v5LengthTargetRE)
	p.take(v5LengthRequestRE)
	if p.facts["source_unit2"] != "" {
		if p.facts["source_unit"] != "" && semanticLengthUnit(p.facts["source_unit"]) != semanticLengthUnit(p.facts["source_unit2"]) {
			return false
		}
		p.facts["source_unit"] = p.facts["source_unit2"]
		delete(p.facts, "source_unit2")
	}
	if !p.complete(v5LengthRemainder, "value", "source_unit", "target_unit") || !p.numeric("value") {
		return false
	}
	p.facts["source_unit"], p.facts["target_unit"] = semanticLengthUnit(p.facts["source_unit"]), semanticLengthUnit(p.facts["target_unit"])
	return p.facts["source_unit"] != "" && p.facts["target_unit"] != ""
}

func semanticV5InventoryBody(p *semanticTaskBody) bool {
	p.take(v5InventoryStockRE)
	p.take(v5InventoryTargetRE)
	asked := p.take(v5InventoryRequestRE)
	return asked > 0 && p.complete(v5InventoryRemainder, "stock", "target") && p.numeric("stock", "target")
}

func semanticV5RectangleBody(p *semanticTaskBody) bool {
	// Mark adjacency before consuming dimensions so an equal unlabeled pair
	// cannot silently become a square. Unequal physical sides prove adjacency
	// in a rectangle; equal sides need explicit adjacency or length/width.
	adjacent := semanticRelationHasAny(p.rest, "邻边", "相邻")
	paired := p.take(v5RectangleAdjacentRE) > 0
	p.take(v5RectangleLengthRE)
	p.take(v5RectangleWidthRE)
	tasks := v5RectangleTaskRE.FindAllString(p.rest, -1)
	if len(tasks) != 1 {
		return false
	}
	task := ""
	switch tasks[0] {
	case "面积":
		task = "area"
	case "周长", "边框一周的长度", "四边总长", "边界总长", "沿它的边界绕一整圈有多长":
		task = "perimeter"
	default:
		task = "diagonal_squared"
	}
	p.take(v5RectangleTaskRE)
	if !p.complete(v5RectangleRemainder, "a", "b", "a_unit", "b_unit") || !p.numeric("a", "b") || strings.HasPrefix(p.facts["a"], "-") || strings.HasPrefix(p.facts["b"], "-") || p.facts["a"] == "0" || p.facts["b"] == "0" {
		return false
	}
	p.facts["a_unit"], p.facts["b_unit"] = semanticLengthUnit(p.facts["a_unit"]), semanticLengthUnit(p.facts["b_unit"])
	if p.facts["a_unit"] == "" || p.facts["b_unit"] == "" || (paired && !adjacent && semanticRectanglePhysicalLength(p.facts["a"], p.facts["a_unit"]).Cmp(semanticRectanglePhysicalLength(p.facts["b"], p.facts["b_unit"])) == 0) {
		return false
	}
	if p.facts["a"]+"\x00"+p.facts["a_unit"] > p.facts["b"]+"\x00"+p.facts["b_unit"] {
		p.facts["a"], p.facts["b"] = p.facts["b"], p.facts["a"]
		p.facts["a_unit"], p.facts["b_unit"] = p.facts["b_unit"], p.facts["a_unit"]
	}
	p.set("task", task)
	return true
}

const v5Color = `(?:红色颜料|蓝色颜料|红颜料|蓝颜料|红色部分|蓝色部分|红色那份|蓝色那份|红色|蓝色|红|蓝)`

var (
	v5RatioMultipleRE = semanticV5RE(`(?P<right>` + v5Color + `)(?:的)?(?:体积|用量|体积应|的体积应)?(?:应等于|等于|规定为|规定是|必须是|取|是|为)(?P<left>` + v5Color + `)(?:体积|用量)?的(?P<right_n>` + semanticRelationNumber + `)倍`)
	v5RatioQuotientRE = semanticV5RE(`(?P<right>` + v5Color + `)(?:用量|体积)除以(?P<left>` + v5Color + `)(?:用量|体积)等于(?P<right_n>` + semanticRelationNumber + `)`)
	v5RatioPerRE      = semanticV5RE(`每(?:用)?(?P<left_n>` + semanticRelationNumber + `)(?P<ratio_unit>` + semanticRelationVolume + `)(?P<left>` + v5Color + `)[，,]?(?:就要配|需配|需要|要配)(?P<right_n>` + semanticRelationNumber + `)(?P<ratio_unit2>` + semanticRelationVolume + `)(?P<right>` + v5Color + `)`)
	v5RatioPairRE     = semanticV5RE(`(?P<left>红)[、，,](?P<right>蓝)颜料按体积(?P<left_n>` + semanticRelationNumber + `)[∶:：比](?P<right_n>` + semanticRelationNumber + `)(?:配合|混合)`)
	v5RatioKnownRE    = semanticV5RE(`(?P<known_role>` + v5Color + `)(?:量取|已经量取|用了|有|是|为)(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)`)
	v5RatioAskA       = semanticV5RE(`(?:需要|需|要配|要加)(?:多少)?(?P<ask_unit>` + semanticRelationVolume + `)?(?P<ask_role>` + v5Color + `)(?:的用量|用量)?`)
	v5RatioAskB       = semanticV5RE(`(?P<ask_role>` + v5Color + `)(?:该用|该量|应是|用量是)(?:多少)(?P<ask_unit>` + semanticRelationVolume + `)?`)
	v5RatioAskC       = semanticV5RE(`求相配的(?P<ask_role>` + v5Color + `)用量`)
	v5RatioRemainder  = semanticV5Remainder("调色规则规定", "调配时", "配方中", "一份配色要求", "现在", "所需", "若", "后", "请", "要", "的体积应", "多少")
	v5TariffBaseA     = semanticV5RE(`(?:不超过|首段|前)(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)(?:以内)?(?:统一付|统一|一共收费|收)(?P<fee>` + semanticRelationNumber + `)元`)
	v5TariffBaseB     = semanticV5RE(`(?:基础费)(?P<fee>` + semanticRelationNumber + `)元包含前(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)`)
	v5TariffBaseC     = semanticV5RE(`(?P<fee>` + semanticRelationNumber + `)元可寄不超过(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)的包裹`)
	v5TariffBaseD     = semanticV5RE(`(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)以内统一(?P<fee>` + semanticRelationNumber + `)元`)
	v5TariffExtraA    = semanticV5RE(`(?:超出部分|超出的|超出这一重量的部分|仅超出部分)(?:按)?每(?P<rate_unit>` + semanticTariffUnit + `)(?:再收|另付|加|另收|再加收)?(?P<rate>` + semanticRelationNumber + `)元(?:再加收)?`)
	v5TariffExtraB    = semanticV5RE(`超过这部分的重量另按(?P<rate>` + semanticRelationNumber + `)元/(?P<rate_unit>` + semanticTariffUnit + `)收费`)
	v5TariffExtraC    = semanticV5RE(`超过(?P<base_echo>` + semanticRelationNumber + `)(?P<base_echo_unit>` + semanticTariffUnit + `)时[，,]每多一(?P<rate_unit>` + semanticTariffUnit + `)另计(?P<rate>` + semanticRelationNumber + `)元`)
	v5TariffUsageRE   = semanticV5RE(`(?:包裹重|本件实际重量为|包裹重量|实际重|重|一件)(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)(?:的(?:这件)?包裹)?`)
	v5TariffRequestRE = semanticV5RE(`(?:求总运费|总共应付多少运费|应收多少|请算运费|请核算运费|运费多少|总运费是多少)`)
	v5TariffRemainder = semanticV5Remainder("寄件运费规则是", "运价规定", "收费办法为", "按如下标准计费", "的包裹", "本件", "这件", "包裹", "重量", "请", "计算")
	v5TimeOriginRE    = semanticV5RE(`(?:把开始当天记作第|以开工那天作为第)(?P<day>` + semanticRelationNumber + `)天`)
	v5TimeClockRE     = semanticV5RE(`(?:第(?P<day>` + semanticRelationNumber + `)天|当天|开工钟点是)(?P<hour>\d{1,2})[:：](?P<minute>\d{2})`)
	v5TimeDurationRE  = semanticV5RE(`(?:连续进行|起经过|经过|用时|要运行|持续|耗时|运行)(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)`)
	v5TimeGivenRE     = semanticV5RE(`(?:开始|启动|起点为|工作从|开工钟点是)`)
	v5TimeAskRE       = semanticV5RE(`(?:求完成时刻|请算届时是哪天几点|请推算任务的结束时间|到哪一天的什么时刻才完成|何时结束|请计算完成的天数与钟点|完成时间)`)
	v5TimeRemainder   = semanticV5Remainder("任务在", "任务", "的任务", "的工作", "工作从", "工作", "开始", "启动", "后完成", "后", "从", "起点为", "请", "使用24小时制并", "结束时间")
)

func semanticV5Color(value string) string {
	if strings.HasPrefix(value, "红") {
		return "red"
	}
	if strings.HasPrefix(value, "蓝") {
		return "blue"
	}
	return ""
}

func semanticV5RatioBody(p *semanticTaskBody) bool {
	rules := p.take(v5RatioMultipleRE, "left_n", "1") + p.take(v5RatioQuotientRE, "left_n", "1") + p.take(v5RatioPerRE) + p.take(v5RatioPairRE)
	p.take(v5RatioKnownRE)
	asks := p.take(v5RatioAskC) + p.take(v5RatioAskB) + p.take(v5RatioAskA)
	if rules != 1 || asks != 1 || !p.complete(v5RatioRemainder, "left", "right", "left_n", "right_n", "known_role", "known_n", "known_unit", "ask_role") || !p.numeric("left_n", "right_n", "known_n") {
		return false
	}
	for _, key := range []string{"left", "right", "known_role", "ask_role"} {
		p.facts[key] = semanticV5Color(p.facts[key])
		if p.facts[key] == "" {
			return false
		}
	}
	if p.facts["left"] == p.facts["right"] || p.facts["left_n"] == "0" || p.facts["right_n"] == "0" || strings.HasPrefix(p.facts["left_n"], "-") || strings.HasPrefix(p.facts["right_n"], "-") {
		return false
	}
	p.facts["known_unit"] = semanticVolumeUnit(p.facts["known_unit"])
	if p.facts["ask_unit"] == "" {
		p.facts["ask_unit"] = p.facts["known_unit"]
	} else {
		p.facts["ask_unit"] = semanticVolumeUnit(p.facts["ask_unit"])
	}
	if p.facts["known_unit"] == "" || p.facts["ask_unit"] == "" {
		return false
	}
	if p.facts["ratio_unit"] != "" {
		if semanticVolumeUnit(p.facts["ratio_unit"]) != semanticVolumeUnit(p.facts["ratio_unit2"]) {
			return false
		}
		delete(p.facts, "ratio_unit")
		delete(p.facts, "ratio_unit2")
	}
	if p.facts["left"] > p.facts["right"] {
		p.facts["left"], p.facts["right"] = p.facts["right"], p.facts["left"]
		p.facts["left_n"], p.facts["right_n"] = p.facts["right_n"], p.facts["left_n"]
	}
	return true
}

func semanticV5TariffBody(p *semanticTaskBody) bool {
	bases := p.take(v5TariffBaseA) + p.take(v5TariffBaseB) + p.take(v5TariffBaseC) + p.take(v5TariffBaseD)
	extras := p.take(v5TariffExtraA) + p.take(v5TariffExtraB) + p.take(v5TariffExtraC)
	p.take(v5TariffUsageRE)
	asks := p.take(v5TariffRequestRE)
	if bases != 1 || extras != 1 || asks != 1 || !p.complete(v5TariffRemainder, "base", "fee", "rate", "usage", "unit", "rate_unit", "usage_unit") || !p.numeric("base", "fee", "rate", "usage") {
		return false
	}
	p.facts["unit"] = semanticTariffCanonicalUnit(p.facts["unit"])
	if p.facts["unit"] != semanticTariffCanonicalUnit(p.facts["rate_unit"]) || p.facts["unit"] != semanticTariffCanonicalUnit(p.facts["usage_unit"]) {
		return false
	}
	if p.facts["base_echo"] != "" && (semanticRelationNumeric(p.facts["base_echo"]) != p.facts["base"] || semanticTariffCanonicalUnit(p.facts["base_echo_unit"]) != p.facts["unit"]) {
		return false
	}
	for _, key := range []string{"rate_unit", "usage_unit", "base_echo", "base_echo_unit"} {
		delete(p.facts, key)
	}
	p.set("money", "cny")
	return true
}

func semanticV5TimeBody(p *semanticTaskBody) bool {
	origin := p.take(v5TimeOriginRE)
	clocks := p.take(v5TimeClockRE)
	durations := p.take(v5TimeDurationRE)
	asks := p.take(v5TimeAskRE)
	given := p.take(v5TimeGivenRE)
	if origin+given == 0 || clocks != 1 || durations != 1 || asks != 1 || !p.complete(v5TimeRemainder, "day", "hour", "minute", "duration", "duration_unit") || !p.numeric("day", "hour", "minute", "duration") {
		return false
	}
	// Clock validation is exact and bounded; relative-day math is not guessed
	// from modulo clocks. Only explicit forward start -> end is supported here.
	if strings.ContainsAny(p.facts["day"]+p.facts["hour"]+p.facts["minute"], "/-") || p.facts["hour"] == "24" || len(p.facts["hour"]) > 2 || len(p.facts["minute"]) > 2 || p.facts["hour"] > "99" {
		return false
	}
	hour, hourErr := strconv.ParseUint(p.facts["hour"], 10, 64)
	minute, minuteErr := strconv.ParseUint(p.facts["minute"], 10, 64)
	_, dayErr := strconv.ParseUint(p.facts["day"], 10, 64)
	if hourErr != nil || minuteErr != nil || dayErr != nil || hour > 23 || minute > 59 || strings.HasPrefix(p.facts["duration"], "-") {
		return false
	}
	if p.facts["duration_unit"] == "小时" {
		value, ok := new(big.Rat).SetString(p.facts["duration"])
		if !ok {
			return false
		}
		p.facts["duration"] = value.Mul(value, big.NewRat(60, 1)).RatString()
	}
	delete(p.facts, "duration_unit")
	p.set("given", "start")
	p.set("asked", "end")
	return true
}

var (
	v5AccountIffA         = semanticV5RE(`(?:操作允许当且仅当|允许操作的充要条件是)账户(?P<required>` + semanticRelationState + `)(?:并且|且)(?:可用)?额度(?P<cmp>不少于|至少为?|达到|大于或等于)(?P<minimum>` + semanticRelationNumber + `)(?:或以上)?`)
	v5AccountIffC         = semanticV5RE(`规则规定[:：]账户(?P<required>` + semanticRelationState + `)(?:并且|且)(?:可用)?额度(?P<cmp>不少于|至少为?|达到|大于或等于)(?P<minimum>` + semanticRelationNumber + `)(?:或以上)?[，,]两项同时成立当且仅当允许操作`)
	v5AccountIffB         = semanticV5RE(`必要且充分条件为[“"](?P<required>` + semanticRelationState + `)[”"]和[“"]可用额度(?P<cmp>大于或等于|不少于|至少)(?P<minimum>` + semanticRelationNumber + `)[”"]同时成立`)
	v5AccountOnlyA        = semanticV5RE(`只有账户(?P<required>` + semanticRelationState + `)且额度(?P<cmp>不少于|至少为?|大于或等于)(?P<minimum>` + semanticRelationNumber + `)才允许操作`)
	v5AccountOnlyB        = semanticV5RE(`只有[“"](?P<required>` + semanticRelationState + `)[”"]和[“"]额度(?P<cmp>不少于|至少为?|大于或等于)(?P<minimum>` + semanticRelationNumber + `)[”"]同时满足才放行`)
	v5AccountSufficient   = semanticV5RE(`(?:这两个条件满足便允许|同时满足就一定放行)`)
	v5AccountActual       = semanticV5RE(`(?:当前账户|账户状态是|这个账户状态为|本账户|账户)(?P<actual>` + semanticRelationState + `)`)
	v5AccountQuota        = semanticV5RE(`(?:当前)?(?:可用|现有)?额度(?:为|是)?(?P<quota>` + semanticRelationNumber + `)`)
	v5AccountAsk          = semanticV5RE(`(?:请给出判断|请审核这次操作|请判断|应如何判定|请审核|判定规则完整如下)`)
	v5AccountRemainder    = semanticV5Remainder("判定规则完整如下", "规则规定", "现有", "本", "且", "这个", "账户", "当前", "状态为")
	v5SetIffA             = semanticV5RE(`请求数量属于集合(?P<members>` + semanticRelationList + `)当且仅当审核通过`)
	v5SetIffB             = semanticV5RE(`审核通过当且仅当请求的数量是(?P<members>` + semanticRelationList + `)中的一个`)
	v5SetClosedA          = semanticV5RE(`可通过审核的数量只有(?P<members>` + semanticRelationList + `)这(?P<arity>[一二三四五六七八九十0-9]+)个取值[，,]其余数量均不通过`)
	v5SetClosedB          = semanticV5RE(`允许的数量取值完整列为(?P<members>` + semanticRelationList + `)[，,]且仅这些取值能通过`)
	v5SetClosedC          = semanticV5RE(`只准许请求数量取(?P<members>` + semanticRelationList + `)中的值[，,]并且取这些值均通过`)
	v5SetWhitelist        = semanticV5RE(`完整白名单(?P<members>` + semanticRelationList + `)`)
	v5SetWhitelistRule    = semanticV5RE(`在名单中便通过[，,]不在便不通过`)
	v5SetRequest          = semanticV5RE(`(?:此次请求数量为|现申请|检查数量|此次数量是|请求数量为|当前数量)(?P<request>` + semanticRelationNumber + `)`)
	v5SetAsk              = semanticV5RE(`(?:请判断|审核结论是什么|应判通过还是不通过|是否通过)`)
	v5SetRemainder        = semanticV5Remainder("请按", "请", "且", "这次")
	v5IntervalNecessary   = semanticV5RE(`读数处于闭区间\[(?P<lower>` + semanticRelationNumber + `)[,，](?P<upper>` + semanticRelationNumber + `)\]时才允许[，,]而且该区间内都允许`)
	v5IntervalRange       = semanticV5RE(`允许的读数范围从(?P<lower>` + semanticRelationNumber + `)到(?P<upper>` + semanticRelationNumber + `)[，,]两个端点都包括在内[，,]范围外不允许`)
	v5IntervalComparisons = semanticV5RE(`(?:允许条件恰好是读数不小于(?P<lower>` + semanticRelationNumber + `)并且不大于(?P<upper>` + semanticRelationNumber + `)|[“"]至少(?P<lower2>` + semanticRelationNumber + `)且至多(?P<upper2>` + semanticRelationNumber + `)[”"]这项完整准入规则)`)
	v5IntervalAllA        = semanticV5RE(`从(?P<lower>` + semanticRelationNumber + `)到(?P<upper>` + semanticRelationNumber + `)的读数全部允许[，,]边界也算[；;]其他读数均不允许`)
	v5IntervalAllB        = semanticV5RE(`闭区间\[(?P<lower>` + semanticRelationNumber + `)[,，](?P<upper>` + semanticRelationNumber + `)\]内所有读数都允许[，,]区间外都不允许`)
	v5IntervalReading     = semanticV5RE(`(?:当前读数为|现有读数|请审核读数|读数|测得|检查数值)(?P<reading>` + semanticRelationNumber + `)`)
	v5IntervalAsk         = semanticV5RE(`(?:是否允许|该不该允许|请判断|应作何判断|是否符合)`)
	v5IntervalRemainder   = semanticV5Remainder("请", "检查", "且")
)

func semanticV5AccountBody(p *semanticTaskBody) bool {
	iff := p.take(v5AccountIffA) + p.take(v5AccountIffB) + p.take(v5AccountIffC)
	necessary := p.take(v5AccountOnlyA) + p.take(v5AccountOnlyB)
	sufficient := p.take(v5AccountSufficient)
	p.take(v5AccountActual)
	p.take(v5AccountQuota)
	asks := p.take(v5AccountAsk)
	if iff+necessary != 1 || sufficient > 1 || (iff != 0 && sufficient != 0) || asks == 0 || !p.complete(v5AccountRemainder, "required", "actual", "minimum", "quota", "cmp") || !p.numeric("minimum", "quota") {
		return false
	}
	scope := "necessary"
	if iff == 1 || (necessary == 1 && sufficient == 1) {
		scope = "iff"
	}
	p.facts["required"], p.facts["actual"] = semanticAccountState(p.facts["required"]), semanticAccountState(p.facts["actual"])
	p.facts["cmp"] = ">=" // Each accepted comparison above is explicitly inclusive.
	p.set("scope", scope)
	return true
}

func semanticV5Members(raw string) (string, int, bool) {
	members := semanticRelationListSplitRE.Split(strings.Trim(raw, "[]"), -1)
	if len(members) == 0 || len(members) > 64 {
		return "", 0, false
	}
	set := map[string]struct{}{}
	for _, raw := range members {
		number := semanticRelationNumeric(raw)
		if number == "" {
			return "", 0, false
		}
		set[number] = struct{}{}
	}
	values := make([]string, 0, len(set))
	for value := range set {
		values = append(values, value)
	}
	sort.Strings(values)
	return strings.Join(values, ","), len(values), true
}

func semanticV5SetBody(p *semanticTaskBody) bool {
	rules := p.take(v5SetIffA) + p.take(v5SetIffB) + p.take(v5SetClosedA) + p.take(v5SetClosedB) + p.take(v5SetClosedC)
	whitelist := p.take(v5SetWhitelist)
	branches := p.take(v5SetWhitelistRule)
	if whitelist != branches || whitelist > 1 || rules+whitelist != 1 {
		return false
	}
	p.take(v5SetRequest)
	p.take(v5SetAsk)
	// A bound, complete two-branch set renderer also explicitly asks the
	// membership decision. It supplies no world fact: the closed rule and
	// request remain mandatory here and every renderer echo is checked later.
	if !p.complete(v5SetRemainder, "members", "request") || !p.numeric("request") {
		return false
	}
	members, count, ok := semanticV5Members(p.facts["members"])
	if !ok {
		return false
	}
	if arity := p.facts["arity"]; arity != "" {
		value, err := strconv.Atoi(arity)
		if err != nil {
			value = map[string]int{"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}[arity]
		}
		if value != count {
			return false
		}
		delete(p.facts, "arity")
	}
	p.facts["members"] = members
	p.set("policy", "allow")
	return true
}

func semanticV5IntervalBody(p *semanticTaskBody) bool {
	directRequest := strings.Contains(p.rest, "请审核读数")
	rules := p.take(v5IntervalNecessary) + p.take(v5IntervalRange) + p.take(v5IntervalComparisons) + p.take(v5IntervalAllA) + p.take(v5IntervalAllB)
	p.take(v5IntervalReading)
	asks := p.take(v5IntervalAsk)
	if p.facts["lower2"] != "" {
		p.set("lower", p.facts["lower2"])
		p.set("upper", p.facts["upper2"])
		delete(p.facts, "lower2")
		delete(p.facts, "upper2")
	}
	if rules != 1 || (asks == 0 && !directRequest) || !p.complete(v5IntervalRemainder, "lower", "upper", "reading") || !p.numeric("lower", "upper", "reading") {
		return false
	}
	lower, _ := new(big.Rat).SetString(p.facts["lower"])
	upper, _ := new(big.Rat).SetString(p.facts["upper"])
	if lower.Cmp(upper) > 0 {
		return false
	}
	p.set("closed_lower", "true")
	p.set("closed_upper", "true")
	p.set("policy", "allow")
	return true
}
