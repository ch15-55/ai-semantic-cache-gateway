package legacyguard

// --- 模块边界声明 ---
// M8: bounded output-contract parsing only. Body task facts are supplied by the
// task parser; formatting text never supplies missing world facts or answers.

import (
	"encoding/json"
	"math/big"
	"regexp"
	"sort"
	"strings"
)

type OutputContract struct {
	Body, Raw      string
	Present, Valid bool
}

type semanticOutputSpec struct {
	class, label, unit string
	echo               []string
	renderers          []string
}

var semanticOutputMarkers = []string{
	"答复沿用以下格式：", "答复沿用以下格式:", "请按此格式答复：", "请按此格式答复:",
	"回复格式固定为", "格式固定为", "输出格式为", "答案格式为", "答案写成", "结果须为",
	"使用 24 小时制并输出", "使用24小时制并输出",
	"请只答：", "请只答:", "只输出", "仅输出", "只按“", "只按\"",
	"请用“", "请用\"", "只答“", "只答\"", "输出“", "输出\"",
	"回复“", "回复\"", "写成“", "写成\"", "按“", "按\"",
	"满足规则时答",
}

var semanticUnknownOutputFormatRE = regexp.MustCompile(`(?:输出|回复|答复|答案)\s*格式|格式要求|格式\s*(?:输出|作答|回复|答复)|(?:^|[\n，,。；;：:])\s*(?:请\s*)?格式\s*(?:为|如下)|(?:按(?:照)?|以)[^\n，,。；;？！?!]{0,24}格式`)

// SplitOutput extracts only a final, completely understood output
// clause. An unknown explicit format remains Present but invalid: callers must
// not fall back to the unformatted task.
func SplitOutput(question string) OutputContract {
	result := OutputContract{Body: question, Valid: true}
	start, marker := -1, ""
	for _, candidate := range semanticOutputMarkers {
		if index := strings.Index(question, candidate); index >= 0 &&
			(start < 0 || index < start || index == start && len(candidate) > len(marker)) {
			start, marker = index, candidate
		}
	}
	if start < 0 {
		if semanticUnknownOutputFormatRE.MatchString(question) {
			result.Present, result.Valid = true, false
			return result
		}
		for _, signal := range []string{"只输出", "仅输出", "只答", "输出为", "输出：", "输出:"} {
			if strings.Contains(question, signal) {
				result.Present, result.Valid = true, false
				return result
			}
		}
		return result
	}
	result.Present = true
	result.Body = strings.TrimSpace(question[:start])
	offset := start + len(marker)
	if marker == "满足规则时答" {
		offset = start
	} else if strings.HasSuffix(marker, "“") {
		offset -= len("“")
	} else if strings.HasSuffix(marker, "\"") {
		offset--
	}
	result.Raw = strings.TrimSpace(question[offset:])
	_, result.Valid = semanticParseTaskOutput(result.Raw)
	result.Valid = result.Valid && result.Body != ""
	return result
}

const semanticOutputNumber = "[+-]?(?:[0-9]+(?:[.][0-9]+)?|[0-9]+/[0-9]+)"

var (
	semanticOutputScalar       = regexp.MustCompile("^(换算结果为|结果为|数值为|面积为|周长为|对角线平方为|需要蓝颜料|需要红颜料|需要补货|运费为|总运费为) *N *(平方毫米|平方厘米|平方米|平方千米|毫米|厘米|千米|米|毫升|升|件|元|mm²|cm²|m²|km²|mm2|cm2|m2|km2|mm|cm|km|m|ml|mL|l|L|CNY)。$")
	semanticOutputTime         = regexp.MustCompile("^(完成时间为|结束时间为|开始时间为)第 D 天 HH:MM（(开始|完成)当天为第 0 天）。$")
	semanticOutputInterval     = regexp.MustCompile("^允许：读数 (" + semanticOutputNumber + ")，允许的闭区间为 [[]" + "(" + semanticOutputNumber + "), *(" + semanticOutputNumber + ")[]]。$")
	semanticOutputSet          = regexp.MustCompile("^通过：请求数量 (" + semanticOutputNumber + ")，允许集合为 ([[][^][]+[]])。$")
	semanticOutputAllow        = regexp.MustCompile("^允许操作：账户未停用，额度 (" + semanticOutputNumber + ") 满足不少于 (" + semanticOutputNumber + ") 的要求。$")
	semanticOutputInsufficient = regexp.MustCompile("^拒绝操作：账户未停用，但额度 (" + semanticOutputNumber + ") 低于 (" + semanticOutputNumber + ") 的要求。$")
)

func semanticOutputQuotedHead(raw string) (head, rest string, ok bool) {
	for _, pair := range [][2]string{{"“", "”"}, {"\"", "\""}} {
		if strings.HasPrefix(raw, pair[0]) {
			tail := raw[len(pair[0]):]
			index := strings.Index(tail, pair[1])
			if index < 0 {
				return "", "", false
			}
			return tail[:index], tail[index+len(pair[1]):], true
		}
	}
	if index := strings.Index(raw, "。"); index >= 0 {
		return raw[:index+len("。")], raw[index+len("。"):], true
	}
	return "", "", false
}

func semanticOutputPlainTail(tail string) bool {
	switch strings.TrimSpace(tail) {
	case "", "。", "即可。", "作答。", "回复。", "给出结果。":
		return true
	default:
		return false
	}
}

func semanticParseTaskOutput(raw string) (semanticOutputSpec, bool) {
	if spec, ok := semanticParseAccountOutput(raw); ok {
		return spec, true
	}
	head, tail, ok := semanticOutputQuotedHead(raw)
	if !ok {
		return semanticOutputSpec{}, false
	}
	if match := semanticOutputInterval.FindStringSubmatch(head); match != nil {
		switch strings.TrimSpace(tail) {
		case "或将开头换成“不允许”回复。", "或将开头换成“不允许”。",
			"或将开头换成“不允许”给出结果。", "不允许时仅把开头的允许改为不允许。":
			return semanticOutputSpec{class: "interval", echo: match[1:], renderers: []string{head, "不" + head}}, true
		default:
			return semanticOutputSpec{}, false
		}
	}
	if match := semanticOutputSet.FindStringSubmatch(head); match != nil {
		switch strings.TrimSpace(tail) {
		case "；若不通过，将开头写成“不通过”。", "不通过时仅把开头的通过改为不通过。":
			return semanticOutputSpec{class: "set", echo: match[1:], renderers: []string{head, "不" + head}}, true
		default:
			return semanticOutputSpec{}, false
		}
	}
	if !semanticOutputPlainTail(tail) {
		return semanticOutputSpec{}, false
	}
	if match := semanticOutputScalar.FindStringSubmatch(head); match != nil {
		return semanticOutputSpec{class: "scalar", label: match[1], unit: match[2], renderers: []string{head}}, true
	}
	if match := semanticOutputTime.FindStringSubmatch(head); match != nil {
		return semanticOutputSpec{class: "time", label: match[1], echo: match[2:], renderers: []string{head}}, true
	}
	return semanticOutputSpec{}, false
}

func semanticParseAccountOutput(raw string) (semanticOutputSpec, bool) {
	var allow, disabled, insufficient string
	if strings.HasPrefix(raw, "满足规则时答") {
		var rest string
		var ok bool
		allow, rest, ok = semanticOutputQuotedHead(strings.TrimPrefix(raw, "满足规则时答"))
		if !ok || !strings.HasPrefix(rest, "；已停用时答") {
			return semanticOutputSpec{}, false
		}
		disabled, rest, ok = semanticOutputQuotedHead(strings.TrimPrefix(rest, "；已停用时答"))
		if !ok || !strings.HasPrefix(rest, "；其余情况答") {
			return semanticOutputSpec{}, false
		}
		insufficient, rest, ok = semanticOutputQuotedHead(strings.TrimPrefix(rest, "；其余情况答"))
		if !ok || strings.TrimSpace(rest) != "" && strings.TrimSpace(rest) != "。" {
			return semanticOutputSpec{}, false
		}
	} else {
		var rest string
		var ok bool
		allow, rest, ok = semanticOutputQuotedHead(raw)
		if !ok || !strings.HasPrefix(rest, "若已停用则为") {
			return semanticOutputSpec{}, false
		}
		disabled, rest, ok = semanticOutputQuotedHead(strings.TrimPrefix(rest, "若已停用则为"))
		if !ok || !strings.HasPrefix(rest, "；若未停用但额度不足则为") {
			return semanticOutputSpec{}, false
		}
		insufficient, rest, ok = semanticOutputQuotedHead(strings.TrimPrefix(rest, "；若未停用但额度不足则为"))
		if !ok || strings.TrimSpace(rest) != "" && strings.TrimSpace(rest) != "。" {
			return semanticOutputSpec{}, false
		}
	}
	a := semanticOutputAllow.FindStringSubmatch(allow)
	i := semanticOutputInsufficient.FindStringSubmatch(insufficient)
	if a == nil || i == nil || disabled != "拒绝操作：账户已停用。" {
		return semanticOutputSpec{}, false
	}
	return semanticOutputSpec{
		class: "account", echo: []string{a[1], a[2], i[1], i[2]},
		renderers: []string{allow, disabled, insufficient},
	}, true
}

func semanticOutputNumeric(value string) (string, bool) {
	if value == "" || len(value) > 64 {
		return "", false
	}
	number, ok := new(big.Rat).SetString(value)
	if !ok {
		return "", false
	}
	return number.RatString(), true
}

func semanticOutputEqualNumber(left, right string) bool {
	a, aok := semanticOutputNumeric(left)
	b, bok := semanticOutputNumeric(right)
	return aok && bok && a == b
}

func semanticOutputNonnegative(value string) bool {
	canonical, ok := semanticOutputNumeric(value)
	if !ok {
		return false
	}
	number, _ := new(big.Rat).SetString(canonical)
	return number.Sign() >= 0
}

func semanticOutputIntegerIn(value string, lower, upper int64) bool {
	canonical, ok := semanticOutputNumeric(value)
	if !ok {
		return false
	}
	number, _ := new(big.Rat).SetString(canonical)
	return number.IsInt() && number.Cmp(new(big.Rat).SetInt64(lower)) >= 0 &&
		number.Cmp(new(big.Rat).SetInt64(upper)) <= 0
}

func semanticOutputLengthUnit(unit string) bool {
	switch unit {
	case "mm", "cm", "m", "km":
		return true
	default:
		return false
	}
}

func semanticOutputRequired(facts map[string]string, keys ...string) bool {
	for _, key := range keys {
		if facts[key] == "" || facts[key] == "?" {
			return false
		}
	}
	return true
}

func semanticOutputUnit(unit string) string {
	switch unit {
	case "毫米", "mm":
		return "mm"
	case "厘米", "cm":
		return "cm"
	case "米", "m":
		return "m"
	case "千米", "km":
		return "km"
	case "平方毫米", "mm²", "mm2", "mm^2":
		return "mm2"
	case "平方厘米", "cm²", "cm2", "cm^2":
		return "cm2"
	case "平方米", "m²", "m2", "m^2":
		return "m2"
	case "平方千米", "km²", "km2", "km^2":
		return "km2"
	case "毫升", "ml", "mL":
		return "ml"
	case "升", "l", "L":
		return "l"
	case "元", "CNY", "cny":
		return "cny"
	case "件":
		return "count"
	default:
		return ""
	}
}

func semanticOutputNumbers(values string) ([]string, bool) {
	values = strings.TrimSpace(values)
	if strings.HasPrefix(values, "[") && strings.HasSuffix(values, "]") {
		values = values[1 : len(values)-1]
	}
	parts := strings.Split(values, ",")
	result := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, part := range parts {
		value, ok := semanticOutputNumeric(strings.TrimSpace(part))
		if !ok || seen[value] {
			return nil, false
		}
		seen[value] = true
		result = append(result, value)
	}
	sort.Strings(result)
	return result, len(result) > 0
}

func semanticBindTaskOutput(contract OutputContract, kind string, facts map[string]string) (string, bool) {
	if !contract.Valid {
		return "", false
	}
	if !contract.Present {
		return "output:unspecified", true
	}
	spec, ok := semanticParseTaskOutput(contract.Raw)
	if !ok {
		return "", false
	}
	typed := ""
	switch spec.class {
	case "scalar":
		typed, ok = semanticBindScalarOutput(spec, kind, facts)
	case "account":
		ok = kind == "account_and_quota" &&
			semanticOutputRequired(facts, "minimum", "quota", "required", "actual", "cmp", "scope") &&
			facts["required"] == "enabled" &&
			(facts["actual"] == "enabled" || facts["actual"] == "disabled") &&
			facts["cmp"] == ">=" && facts["scope"] == "iff" &&
			semanticOutputEqualNumber(spec.echo[0], facts["quota"]) &&
			semanticOutputEqualNumber(spec.echo[1], facts["minimum"]) &&
			semanticOutputEqualNumber(spec.echo[2], facts["quota"]) &&
			semanticOutputEqualNumber(spec.echo[3], facts["minimum"])
		typed = "allow iff enabled and quota>=minimum; disabled-first; else insufficient"
	case "interval":
		ok = kind == "interval_membership" &&
			semanticOutputRequired(facts, "lower", "upper", "reading", "closed_lower", "closed_upper", "policy") &&
			facts["closed_lower"] == "true" && facts["closed_upper"] == "true" && facts["policy"] == "allow" &&
			semanticOutputEqualNumber(spec.echo[0], facts["reading"]) &&
			semanticOutputEqualNumber(spec.echo[1], facts["lower"]) &&
			semanticOutputEqualNumber(spec.echo[2], facts["upper"])
		typed = "allow iff lower<=reading<=upper"
	case "set":
		members, mok := semanticOutputNumbers(facts["members"])
		echo, eok := semanticOutputNumbers(spec.echo[1])
		ok = kind == "set_membership" &&
			semanticOutputRequired(facts, "members", "request", "policy") &&
			facts["policy"] == "allow" && mok && eok && strings.Join(members, ",") == strings.Join(echo, ",") &&
			semanticOutputEqualNumber(spec.echo[0], facts["request"])
		typed = "pass iff request in complete members"
	case "time":
		want := "end"
		if spec.label == "开始时间为" {
			want = "start"
		}
		origin := "start"
		if spec.echo[0] == "完成" {
			origin = "end"
		}
		ok = kind == "elapsed_time" &&
			semanticOutputRequired(facts, "day", "hour", "minute", "duration", "given", "asked") &&
			facts["given"] == origin && facts["asked"] == want &&
			semanticOutputEqualNumber(facts["day"], "0") &&
			semanticOutputIntegerIn(facts["hour"], 0, 23) &&
			semanticOutputIntegerIn(facts["minute"], 0, 59)
		duration, dok := semanticOutputNumeric(facts["duration"])
		if dok {
			number, _ := new(big.Rat).SetString(duration)
			dok = number.IsInt() && number.Sign() >= 0
		}
		ok = ok && dok
		typed = "relative-day:0; clock:24h; day:D; hour:HH; minute:MM; asked:" + want + "; origin:" + origin
	default:
		return "", false
	}
	if !ok {
		return "", false
	}
	encoded, err := json.Marshal([]any{"output-v1", kind, spec.class, typed, spec.renderers})
	return string(encoded), err == nil
}

func semanticBindScalarOutput(spec semanticOutputSpec, kind string, facts map[string]string) (string, bool) {
	unit := semanticOutputUnit(spec.unit)
	generic := spec.label == "结果为" || spec.label == "数值为"
	switch kind {
	case "length_conversion":
		ok := semanticOutputRequired(facts, "value", "source_unit", "target_unit") &&
			semanticOutputNonnegative(facts["value"]) &&
			semanticOutputLengthUnit(semanticOutputUnit(facts["source_unit"])) &&
			semanticOutputLengthUnit(unit) && unit == semanticOutputUnit(facts["target_unit"]) &&
			(generic || spec.label == "换算结果为")
		return "length:" + unit, ok
	case "rectangle":
		if !semanticOutputRequired(facts, "a", "a_unit", "b", "b_unit", "task") {
			return "", false
		}
		base := semanticOutputUnit(facts["a_unit"])
		if !semanticOutputLengthUnit(base) || base != semanticOutputUnit(facts["b_unit"]) ||
			!semanticOutputNonnegative(facts["a"]) || !semanticOutputNonnegative(facts["b"]) ||
			semanticOutputEqualNumber(facts["a"], "0") || semanticOutputEqualNumber(facts["b"], "0") {
			return "", false
		}
		want, label := base, "周长为"
		switch facts["task"] {
		case "area":
			want, label = base+"2", "面积为"
		case "diagonal_squared":
			want, label = base+"2", "对角线平方为"
		case "perimeter":
		default:
			return "", false
		}
		if explicit := facts["output_unit"]; explicit != "" && semanticOutputUnit(explicit) != want {
			return "", false
		}
		return facts["task"] + ":" + unit, unit == want && (generic || spec.label == label)
	case "volume_ratio":
		ok := semanticOutputRequired(facts, "left", "left_n", "right", "right_n", "known_role", "known_n", "known_unit", "ask_role", "ask_unit") &&
			(facts["left"] == "red" && facts["right"] == "blue" || facts["left"] == "blue" && facts["right"] == "red") &&
			(facts["ask_role"] == "red" || facts["ask_role"] == "blue") &&
			(facts["known_role"] == "red" || facts["known_role"] == "blue") &&
			facts["known_role"] != facts["ask_role"] &&
			semanticOutputNonnegative(facts["left_n"]) && !semanticOutputEqualNumber(facts["left_n"], "0") &&
			semanticOutputNonnegative(facts["right_n"]) && !semanticOutputEqualNumber(facts["right_n"], "0") &&
			semanticOutputNonnegative(facts["known_n"]) &&
			(unit == "ml" || unit == "l") && unit == semanticOutputUnit(facts["ask_unit"]) &&
			unit == semanticOutputUnit(facts["known_unit"])
		label := "需要蓝颜料"
		if facts["ask_role"] == "red" {
			label = "需要红颜料"
		}
		return "volume:" + facts["ask_role"] + ":" + unit, ok && (generic || spec.label == label)
	case "inventory":
		ok := semanticOutputRequired(facts, "stock", "target") &&
			semanticOutputNonnegative(facts["stock"]) && semanticOutputNonnegative(facts["target"]) && unit == "count" &&
			(generic || spec.label == "需要补货")
		return "stock-deficit:count", ok
	case "linear_tariff":
		ok := semanticOutputRequired(facts, "base", "fee", "rate", "usage", "unit", "money") &&
			semanticOutputNonnegative(facts["base"]) && semanticOutputNonnegative(facts["fee"]) &&
			semanticOutputNonnegative(facts["rate"]) && semanticOutputNonnegative(facts["usage"]) && facts["unit"] == "kg" &&
			unit == "cny" && facts["money"] == "cny" &&
			(generic || spec.label == "运费为" || spec.label == "总运费为")
		return "total-fee:cny", ok
	default:
		return "", false
	}
}
