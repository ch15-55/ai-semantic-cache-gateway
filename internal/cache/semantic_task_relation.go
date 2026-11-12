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

// These finite, complete task grammars add role bindings to the existing
// number/negation gates. They do not infer arbitrary mathematical meaning.
// Related but unsupported statements are ambiguous and cannot be reused.
const (
	semanticRelationNumber = `[-+]?\d+(?:\.\d+)?`
	semanticRelationLength = `(?:毫米|厘米|千米|米|mm|cm|km|m)`
	semanticRelationVolume = `(?:毫升|升|ml|mL|l|L)`
	semanticRelationRole   = `[\p{Han}A-Za-z][\p{Han}A-Za-z0-9_-]{0,11}?`
	semanticRelationState  = `(?:没有被停用|未被停用|没有停用|未停用|已被停用|已停用|停用)`
	semanticRelationCmp    = `(?:不少于|不低于|不小于|至少|达到|大于|高于|不大于|不高于|至多|小于|低于|等于)`
	semanticRelationList   = `(?:\[` + semanticRelationNumber + `(?:[,，、]` + semanticRelationNumber + `)*\]|` + semanticRelationNumber + `(?:[,，、]` + semanticRelationNumber + `)+)`
)

type semanticRelationPattern struct {
	re       *regexp.Regexp
	defaults map[string]string
}

func semanticTaskPattern(expression string, defaults ...string) semanticRelationPattern {
	p := semanticRelationPattern{re: regexp.MustCompile("^(?:" + expression + ")[。？！?!]*$"), defaults: map[string]string{}}
	for i := 0; i < len(defaults); i += 2 {
		p.defaults[defaults[i]] = defaults[i+1]
	}
	return p
}

var (
	semanticRelationSplitNumberRE  = regexp.MustCompile(`[0-9]\s+[0-9.]|\.\s+[0-9]|[A-Za-z]\s+[A-Za-z]`)
	semanticRelationListSplitRE    = regexp.MustCompile(`[,，、]`)
	semanticRelationListProbeRE    = regexp.MustCompile(`\[[-+]?\d|\d+[,，、]\d+`)
	semanticRelationLengthProbeRE  = regexp.MustCompile(`(?i:` + semanticRelationNumber + semanticRelationLength + `|(?:换算为|换算成|转换为|折合为|折合成|折算为|折算成)` + semanticRelationLength + `)`)
	semanticRelationLengthTargetRE = regexp.MustCompile(`(?i:(?:用|以|对应的|多少)` + semanticRelationLength + `)`)
	semanticRelationVolumeProbeRE  = regexp.MustCompile(`(?i:` + semanticRelationNumber + `(?:毫升|升|ml|l))`)
	semanticRelationNumericProbeRE = regexp.MustCompile(semanticRelationNumber)
	semanticRelationDayClockRE     = regexp.MustCompile(`第` + semanticRelationNumber + `天\d{1,2}[:：]\d{2}`)
	semanticConversionPatterns     = []semanticRelationPattern{
		semanticTaskPattern(`(?:请)?(?:把|将)?(?P<value>` + semanticRelationNumber + `)(?P<source>` + semanticRelationLength + `)(?:换算|转换|折合|折算)(?:为|成)(?P<target>` + semanticRelationLength + `)(?:[，,]?(?:结果|换算结果)(?:是|为)?多少)?`),
		semanticTaskPattern(`长度为(?P<value>` + semanticRelationNumber + `)(?P<source>` + semanticRelationLength + `)时[，,]用(?P<target>` + semanticRelationLength + `)表示应写成多少`),
		semanticTaskPattern(`请以(?P<target>` + semanticRelationLength + `)为单位表示一段(?P<value>` + semanticRelationNumber + `)(?P<source>` + semanticRelationLength + `)长的线段`),
		semanticTaskPattern(`一根线段长(?P<value>` + semanticRelationNumber + `)(?P<source>` + semanticRelationLength + `)[，,]对应的(?P<target>` + semanticRelationLength + `)数是多少`),
		semanticTaskPattern(`(?P<value>` + semanticRelationNumber + `)(?P<source>` + semanticRelationLength + `)(?:等于|相当于)多少(?P<target>` + semanticRelationLength + `)`),
	}
	semanticRatioPatterns = []semanticRelationPattern{
		semanticTaskPattern(`调色用(?P<known_role>`+semanticRelationRole+`)(?P<known_n>`+semanticRelationNumber+`)(?P<known_unit>`+semanticRelationVolume+`)[。，,]每份(?P<left>`+semanticRelationRole+`)要搭配(?P<right_n>`+semanticRelationNumber+`)份同体积(?P<right>`+semanticRelationRole+`)[。]请算所需(?P<ask_role>`+semanticRelationRole+`)的(?P<ask_unit>`+semanticRelationVolume+`)数`, "left_n", "1"),
		semanticTaskPattern(`(?P<right>`+semanticRelationRole+`)用量规定为(?P<left>`+semanticRelationRole+`)的(?P<right_n>`+semanticRelationNumber+`)倍[；;]现有(?P<known_role>`+semanticRelationRole+`)(?P<known_n>`+semanticRelationNumber+`)(?P<known_unit>`+semanticRelationVolume+`)[，,]完成这份配方需用(?P<ask_role>`+semanticRelationRole+`)多少(?P<ask_unit>`+semanticRelationVolume+`)`, "left_n", "1"),
		semanticTaskPattern(`(?:配色时|配比规则[:：])?每(?P<left_n>` + semanticRelationNumber + `)(?P<unit>` + semanticRelationVolume + `)(?P<left>` + semanticRelationRole + `)(?:需要|应配)(?P<right_n>` + semanticRelationNumber + `)(?P<unit2>` + semanticRelationVolume + `)(?P<right>` + semanticRelationRole + `)[。；;](?:已有|现有)(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)(?P<known_role>` + semanticRelationRole + `)[，,](?:需|需要)多少(?P<ask_role>` + semanticRelationRole + `)`),
		semanticTaskPattern(`(?P<left>` + semanticRelationRole + `)与(?P<right>` + semanticRelationRole + `)的体积比为(?P<left_n>` + semanticRelationNumber + `)比(?P<right_n>` + semanticRelationNumber + `)[，,](?P<known_role>` + semanticRelationRole + `)取(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)[，,]应配(?P<ask_role>` + semanticRelationRole + `)多少(?P<ask_unit>` + semanticRelationVolume + `)`),
		semanticTaskPattern(`按(?P<left>` + semanticRelationRole + `)(?P<left_n>` + semanticRelationNumber + `)[、，,](?P<right>` + semanticRelationRole + `)(?P<right_n>` + semanticRelationNumber + `)的体积配方[，,]使用(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)(?P<known_role>` + semanticRelationRole + `)时(?P<ask_role>` + semanticRelationRole + `)用量是多少`),
		semanticTaskPattern(`若(?P<right>`+semanticRelationRole+`)体积必须是(?P<left>`+semanticRelationRole+`)的(?P<right_n>`+semanticRelationNumber+`)倍[，,](?P<known_role>`+semanticRelationRole+`)用了(?P<known_n>`+semanticRelationNumber+`)(?P<known_unit>`+semanticRelationVolume+`)[，,]要加多少(?P<ask_unit>`+semanticRelationVolume+`)(?P<ask_role>`+semanticRelationRole+`)`, "left_n", "1"),
		semanticTaskPattern(`(?P<left>` + semanticRelationRole + `)和(?P<right>` + semanticRelationRole + `)按体积比(?P<left_n>` + semanticRelationNumber + `)(?:比|[:：])(?P<right_n>` + semanticRelationNumber + `)混合[，,]现有(?P<known_role>` + semanticRelationRole + `)(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)[，,]需要多少(?P<ask_role>` + semanticRelationRole + `)`),
	}
	semanticAccountPatterns = []semanticRelationPattern{
		semanticTaskPattern(`两项许可条件必须同时满足[:：]账户(?P<required>` + semanticRelationState + `)[，,]额度(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)[。]现额度为(?P<quota>` + semanticRelationNumber + `)且账户处于(?P<actual>` + semanticRelationState + `)状态[，,]能操作吗[？?]请给出依据`),
		semanticTaskPattern(`请判断并说明是否可操作[。]账户目前(?P<actual>` + semanticRelationState + `)[，,]可用额度(?P<quota>` + semanticRelationNumber + `)[；;]规定账户须(?P<required>` + semanticRelationState + `)[、，,]并且额度须(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)`),
		semanticTaskPattern(`只有账户(?P<required>` + semanticRelationState + `)且额度(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)才允许操作[。]账户(?P<actual>` + semanticRelationState + `)[，,]额度为(?P<quota>` + semanticRelationNumber + `)[，,]是否允许[？?]请说明判断依据`),
		semanticTaskPattern(`操作要求账户(?P<required>` + semanticRelationState + `)并且可用额度(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)[。]当前账户(?P<actual>` + semanticRelationState + `)[、，,]额度(?P<quota>` + semanticRelationNumber + `)[，,]应批准还是拒绝[？?]说明原因`),
		semanticTaskPattern(`审批必须同时满足[“"](?P<required>` + semanticRelationState + `)[”"]和[“"]额度(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)[”"][。]额度现为(?P<quota>` + semanticRelationNumber + `)[，,]账户(?P<actual>` + semanticRelationState + `)[，,]请判定并解释`),
		semanticTaskPattern(`若停用账户不能操作[，,]且最低可用额度为(?P<minimum>`+semanticRelationNumber+`)[，,]对(?P<actual>`+semanticRelationState+`)且额度为(?P<quota>`+semanticRelationNumber+`)的账户应作何处理[？?]说明依据`, "required", "未停用", "cmp", "不少于"),
		semanticTaskPattern(`(?:规则|准入规则|操作规则)(?:要求|规定)账户(?P<required>` + semanticRelationState + `)并且额度(?P<cmp>` + semanticRelationCmp + `)(?P<minimum>` + semanticRelationNumber + `)[。；;]实际账户(?P<actual>` + semanticRelationState + `)[，,]可用额度(?P<quota>` + semanticRelationNumber + `)[，,]是否准许操作`),
	}
	semanticSetPatterns = []semanticRelationPattern{
		semanticTaskPattern(`申请批量为(?P<request>`+semanticRelationNumber+`)[，,]规则给出的全部可选数量是(?P<members>`+semanticRelationList+`)[。]请列出允许集合并作准入判断`, "policy", "允许"),
		semanticTaskPattern(`可用的批量取值仅有(?P<members>`+semanticRelationList+`)[，,]当前选了(?P<request>`+semanticRelationNumber+`)[。]请说明这一数量是否获准[，,]并列明可用取值`, "policy", "允许"),
		semanticTaskPattern(`只(?P<policy>允许|禁止)这些批量数量[:：](?P<members>` + semanticRelationList + `)件[。]请求(?P<request>` + semanticRelationNumber + `)件能否通过[？?]回答时列出(?P<mentioned_policy>允许|禁止)集合`),
		semanticTaskPattern(`(?P<policy>允许|禁止)批量集合为(?P<members>` + semanticRelationList + `)[，,]此次申请数量(?P<request>` + semanticRelationNumber + `)[，,]是否可接受[？?]给出集合依据`),
		semanticTaskPattern(`请检查数量(?P<request>` + semanticRelationNumber + `)是否属于(?P<policy>允许|禁止)集合(?P<members>` + semanticRelationList + `)[，,]并列明判定使用的集合`),
		semanticTaskPattern(`规则限制批量必须取(?P<members>`+semanticRelationList+`)之一[，,]当前为(?P<request>`+semanticRelationNumber+`)[，,]请判断是否通过并注明允许值`, "policy", "允许"),
		semanticTaskPattern(`(?P<policy>允许|禁止|许可|排除)的?(?:取值|数量)?集合(?:为|是)(?P<members>` + semanticRelationList + `)[，,](?:请求|申请)(?:数量)?(?:为|是)?(?P<request>` + semanticRelationNumber + `)件?[，,]?(?:能否|是否)(?:通过|接受|获准)`),
	}
	semanticInventoryPatterns = []semanticRelationPattern{
		semanticTaskPattern(`请确定订货件数[:：]现存(?P<stock>`+semanticRelationNumber+`)件[，,]补齐后的总量应是(?P<other>`+semanticRelationNumber+`)件`, "mode", "target_gap"),
		semanticTaskPattern(`为达到(?P<other>`+semanticRelationNumber+`)件的备货目标[，,]在已有(?P<stock>`+semanticRelationNumber+`)件的基础上还需增补几件`, "mode", "target_gap"),
		semanticTaskPattern(`仓库现有(?P<stock>`+semanticRelationNumber+`)件货[，,]要补到(?P<other>`+semanticRelationNumber+`)件[，,]需要补货多少件`, "mode", "target_gap"),
		semanticTaskPattern(`库存从(?P<stock>`+semanticRelationNumber+`)件增加至(?P<other>`+semanticRelationNumber+`)件[，,]补货量应是多少`, "mode", "target_gap"),
		semanticTaskPattern(`目标库存是(?P<other>`+semanticRelationNumber+`)件[，,]当前只有(?P<stock>`+semanticRelationNumber+`)件[，,]还差多少件`, "mode", "target_gap"),
		semanticTaskPattern(`已有(?P<stock>`+semanticRelationNumber+`)件可用库存[，,]若希望最终达到(?P<other>`+semanticRelationNumber+`)件[，,]应再购入多少件`, "mode", "target_gap"),
		semanticTaskPattern(`现有库存(?P<stock>`+semanticRelationNumber+`)件[，,]目标是(?P<other>`+semanticRelationNumber+`)件[，,]还需要补多少件`, "mode", "target_gap"),
		semanticTaskPattern(`仓库原有(?P<stock>`+semanticRelationNumber+`)件[，,]后来又增加(?P<other>`+semanticRelationNumber+`)件[，,]现在总共多少件`, "mode", "arrival_sum"),
		semanticTaskPattern(`现有库存(?P<stock>`+semanticRelationNumber+`)件[，,]又到货(?P<other>`+semanticRelationNumber+`)件[，,]目前库存合计多少件`, "mode", "arrival_sum"),
	}
	semanticTimePatterns = []semanticRelationPattern{
		semanticTaskPattern(`任务在第(?P<day>` + semanticRelationNumber + `)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})(?P<given>开始|完成)[，,](?:总共)?持续(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)[，,](?:它)?何时(?P<asked>完成|开始)[？?]请注明天数和时分`),
		semanticTaskPattern(`从第(?P<day>`+semanticRelationNumber+`)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})起计(?P<duration>`+semanticRelationNumber+`)(?P<duration_unit>分钟|小时)[，,]终止时刻是哪一天几点几分`, "given", "开始", "asked", "完成"),
		semanticTaskPattern(`一项耗时(?P<duration>`+semanticRelationNumber+`)(?P<duration_unit>分钟|小时)的工作于第(?P<day>`+semanticRelationNumber+`)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})启动[，,]求结束的天数及时间`, "given", "开始", "asked", "完成"),
		semanticTaskPattern(`请推算截止时刻[:：]起点为第(?P<day>`+semanticRelationNumber+`)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})[，,]时长为(?P<duration>`+semanticRelationNumber+`)(?P<duration_unit>分钟|小时)[，,]答案需含第几天与时分`, "given", "开始", "asked", "完成"),
		semanticTaskPattern(`开始时刻为第(?P<day>`+semanticRelationNumber+`)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})[，,]持续(?P<duration>`+semanticRelationNumber+`)(?P<duration_unit>分钟|小时)[，,]求完成时刻`, "given", "开始", "asked", "完成"),
		semanticTaskPattern(`完成时刻为第(?P<day>`+semanticRelationNumber+`)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})[，,]耗时(?P<duration>`+semanticRelationNumber+`)(?P<duration_unit>分钟|小时)[，,]求开始时刻`, "given", "完成", "asked", "开始"),
	}
)

func semanticTaskRelationValue(text string) string {
	if view, recognized := semanticTaskV5Proof(strings.TrimSpace(text)); recognized {
		if view == nil {
			return "?"
		}
		return view.relation
	}
	text = strings.TrimSpace(text)
	unsupportedWhitespace := strings.ContainsAny(text, "\n\r`") || semanticRelationSplitNumberRE.MatchString(text)
	text = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, text)
	conversion := semanticRelationLengthProbeRE.MatchString(text) && (semanticRelationHasAny(text, "换算", "折合", "折算", "转换") || (semanticRelationLengthTargetRE.MatchString(text) && semanticRelationHasAny(text, "表示", "对应", "等于", "相当于")))
	numeric := semanticRelationNumericProbeRE.MatchString(text)
	ratio := numeric && semanticRelationHasAny(text, "多少", "所需", "需用") && (semanticRelationHasAny(text, "体积比", "体积配方", "配比规则") || (semanticRelationVolumeProbeRE.MatchString(text) && semanticRelationHasAny(text, "每", "倍") && semanticRelationHasAny(text, "需要", "需多少", "要加", "搭配", "需用")))
	account := numeric && strings.Contains(text, "账户") && strings.Contains(text, "停用") && semanticRelationHasAny(text, "要求", "规则", "只有", "必须", "不能操作", "规定", "只要", "即可", "须")
	set := (strings.Contains(text, "集合") || strings.Contains(text, "批量")) && semanticRelationHasAny(text, "允许", "禁止", "许可", "排除", "必须取", "仅有", "全部可选") && semanticRelationListProbeRE.MatchString(text) && semanticRelationHasAny(text, "请求", "申请", "当前为", "检查数量", "是否属于", "当前选了")
	inventory := numeric && semanticRelationHasAny(text, "多少", "几件", "订货件数") && semanticRelationHasAny(text, "库存", "仓库", "存货", "订货", "备货") && semanticRelationHasAny(text, "补", "增加", "原有", "到货", "购入", "目标")
	timeWindow := semanticRelationDayClockRE.MatchString(text) && semanticRelationHasAny(text, "持续", "耗时", "时长", "起计")
	rectangle := numeric && semanticRectangleTaskDetected(text)
	tariff := numeric && semanticTariffTaskDetected(text)
	types := 0
	for _, detected := range []bool{conversion, ratio, account, set, inventory, timeWindow, rectangle, tariff} {
		if detected {
			types++
		}
	}
	if types == 0 {
		return ""
	}
	if types != 1 || unsupportedWhitespace {
		return "?"
	}
	switch {
	case conversion:
		return semanticRelationFromPatterns(text, semanticConversionPatterns, func(f map[string]string) string {
			value := semanticRelationNumeric(f["value"])
			if value == "" {
				return "?"
			}
			source, target := semanticLengthUnit(f["source"]), semanticLengthUnit(f["target"])
			if source == "" || target == "" {
				return "?"
			}
			return semanticRelationSignature("length_conversion", value, source, target)
		})
	case ratio:
		return semanticRelationFromPatterns(text, semanticRatioPatterns, semanticRatioRelation)
	case account:
		return semanticRelationFromPatterns(text, semanticAccountPatterns, func(f map[string]string) string {
			minimum, quota := semanticRelationNumeric(f["minimum"]), semanticRelationNumeric(f["quota"])
			if minimum == "" || quota == "" {
				return "?"
			}
			return semanticRelationSignature("account_and_quota", "necessary", semanticAccountState(f["required"]), semanticAccountState(f["actual"]), semanticQuotaComparator(f["cmp"]), minimum, quota)
		})
	case set:
		return semanticRelationFromPatterns(text, semanticSetPatterns, func(f map[string]string) string {
			policy := semanticSetPolicy(f["policy"])
			if f["mentioned_policy"] != "" && semanticSetPolicy(f["mentioned_policy"]) != policy {
				return "?"
			}
			members := strings.Trim(f["members"], "[]")
			values := map[string]bool{}
			for _, member := range semanticRelationListSplitRE.Split(members, -1) {
				value := semanticRelationNumeric(member)
				if value == "" {
					return "?"
				}
				values[value] = true
			}
			ordered := make([]string, 0, len(values))
			for value := range values {
				ordered = append(ordered, value)
			}
			sort.Strings(ordered)
			request := semanticRelationNumeric(f["request"])
			if request == "" {
				return "?"
			}
			return semanticRelationSignature("set_membership", policy, strings.Join(ordered, ","), request)
		})
	case inventory:
		return semanticRelationFromPatterns(text, semanticInventoryPatterns, func(f map[string]string) string {
			stock, other := semanticRelationNumeric(f["stock"]), semanticRelationNumeric(f["other"])
			if stock == "" || other == "" {
				return "?"
			}
			return semanticRelationSignature("inventory", f["mode"], stock, other)
		})
	case rectangle:
		return semanticRelationFromPatterns(text, semanticRectanglePatterns, semanticRectangleRelation)
	case tariff:
		return semanticRelationFromPatterns(text, semanticTariffPatterns, semanticTariffRelation)
	default:
		return semanticRelationFromPatterns(text, semanticTimePatterns, semanticTimeRelation)
	}
}

func semanticRelationFromPatterns(text string, patterns []semanticRelationPattern, encode func(map[string]string) string) string {
	result := ""
	for _, pattern := range patterns {
		match := pattern.re.FindStringSubmatch(text)
		if match == nil {
			continue
		}
		fields := make(map[string]string, len(match)+len(pattern.defaults))
		for key, value := range pattern.defaults {
			fields[key] = value
		}
		for i, key := range pattern.re.SubexpNames() {
			if i > 0 && key != "" {
				fields[key] = match[i]
			}
		}
		value := encode(fields)
		if value == "?" || (result != "" && result != value) {
			return "?"
		}
		result = value
	}
	if result == "" {
		return "?"
	}
	return result
}

func semanticRelationSignature(kind string, fields ...string) string {
	raw, _ := json.Marshal(append([]string{kind}, fields...))
	return string(raw)
}

func semanticRelationNumeric(value string) string {
	// Fixed parser precision bound, not a tunable runtime budget. Reject rather
	// than feed attacker-sized integers into exact arithmetic or round values.
	if len(value) > 64 {
		return ""
	}
	number, ok := new(big.Rat).SetString(value)
	if !ok || number.Sign() < 0 {
		return ""
	}
	return number.RatString()
}

func semanticTimeRelation(fields map[string]string) string {
	day, dayErr := strconv.ParseUint(fields["day"], 10, 64)
	hour, hourErr := strconv.ParseUint(fields["hour"], 10, 64)
	minute, minuteErr := strconv.ParseUint(fields["minute"], 10, 64)
	durationValue := semanticRelationNumeric(fields["duration"])
	duration, ok := new(big.Rat).SetString(durationValue)
	if dayErr != nil || hourErr != nil || minuteErr != nil || hour > 23 || minute > 59 || !ok || duration.Sign() < 0 || fields["given"] == fields["asked"] {
		return "?"
	}
	if fields["duration_unit"] == "小时" {
		duration.Mul(duration, big.NewRat(60, 1))
	}
	clock := strconv.FormatUint(hour, 10) + ":" + strconv.FormatUint(minute, 10)
	return semanticRelationSignature("elapsed_time", fields["given"], strconv.FormatUint(day, 10), clock, duration.RatString(), fields["asked"])
}

func semanticLengthUnit(value string) string {
	switch value {
	case "毫米", "mm":
		return "mm"
	case "厘米", "cm":
		return "cm"
	case "千米", "km":
		return "km"
	case "米", "m":
		return "m"
	default:
		return ""
	}
}

func semanticVolumeUnit(value string) string {
	switch value {
	case "毫升", "ml", "mL":
		return "ml"
	case "升", "l", "L":
		return "l"
	default:
		return ""
	}
}

func semanticRatioRole(value string) string {
	for _, color := range []string{"红", "蓝", "黄", "绿", "黑", "白"} {
		if value == color+"颜料" || value == color+"色" {
			return color
		}
	}
	return value
}

func semanticRatioRelation(f map[string]string) string {
	left, right := semanticRatioRole(f["left"]), semanticRatioRole(f["right"])
	knownRole, askedRole := semanticRatioRole(f["known_role"]), semanticRatioRole(f["ask_role"])
	leftN, rightN, knownN := semanticRelationNumeric(f["left_n"]), semanticRelationNumeric(f["right_n"]), semanticRelationNumeric(f["known_n"])
	if left == right || leftN == "" || rightN == "" || leftN == "0" || rightN == "0" || knownN == "" || (knownRole != left && knownRole != right) || (askedRole != left && askedRole != right) {
		return "?"
	}
	if f["unit"] != "" && semanticVolumeUnit(f["unit"]) != semanticVolumeUnit(f["unit2"]) {
		return "?"
	}
	knownUnit, askedUnit := semanticVolumeUnit(f["known_unit"]), semanticVolumeUnit(f["ask_unit"])
	if knownUnit == "" {
		return "?"
	}
	if askedUnit == "" {
		askedUnit = knownUnit
	}
	if left > right {
		left, right, leftN, rightN = right, left, rightN, leftN
	}
	return semanticRelationSignature("volume_ratio", left, leftN, right, rightN, knownRole, knownN, knownUnit, askedRole, askedUnit)
}

func semanticAccountState(value string) string {
	if semanticRelationHasAny(value, "未", "没有") {
		return "enabled"
	}
	return "disabled"
}

func semanticQuotaComparator(value string) string {
	switch value {
	case "不少于", "不低于", "不小于", "至少", "达到":
		return ">="
	case "大于", "高于":
		return ">"
	case "不大于", "不高于", "至多":
		return "<="
	case "小于", "低于":
		return "<"
	default:
		return "="
	}
}

func semanticSetPolicy(value string) string {
	if value == "禁止" || value == "排除" {
		return "deny"
	}
	return "allow"
}

func setSemanticTaskRelationSlot(slots map[string]string, text string) {
	delete(slots, string(slotTaskRelation))
	if value := semanticTaskRelationValue(text); value != "" {
		slots[string(slotTaskRelation)] = value
	}
}

func semanticRelationHasAny(text string, terms ...string) bool {
	for _, term := range terms {
		if strings.Contains(text, term) {
			return true
		}
	}
	return false
}
