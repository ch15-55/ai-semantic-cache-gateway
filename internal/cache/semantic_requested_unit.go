package cache

import (
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	semanticUnitDeclarationRE = regexp.MustCompile(`(?i)^(?:(?:单位\s*(?:[：:]|为|是|用)|units?\s*[:=])\s*(.+)|以\s*(.+?)\s*为单位[?？。.!！]*)$`)
	semanticUnitQuestionRE    = semanticUnitQuestionPattern()
	semanticInlineUnitCN      = regexp.MustCompile(`(?i)(以|按照?|用|采用|换算[为成]|折算[为成]|记为|(?:计量)?单位\s*[为是:：])\s*(` + semanticUnitAliases() + `)`)
	semanticInlineUnitEN      = regexp.MustCompile(`(?i)\b(?:in\b|as\b|by\b|using\b|units?\s*[:=])\s*(` + semanticUnitAliases() + `)`)
	semanticInlineUnitUseCN   = regexp.MustCompile(`^(?:为单位|登记|记录|填写|输出|返回|表示|计算|统计|计价|显示|上报|存储)`)
	semanticUnitRequestShift  = regexp.MustCompile(`(?i)(?:现(?:在)?|接下来)(?:请|需要|改用)|\bnow\s+please\b`)
	semanticValueDirectiveRE  = regexp.MustCompile(`(?i)^(?:(?:另|还|再)?(?:请|烦请|麻烦|劳驾)(?:你|您)?\s*|please\s+)?(?:给出|提供|列出|说明|查询|确认|核对|核实|解释|计算|比较|give\b|state\b|report\b|show\b|list\b|explain\b)\s*\S`)
)

// These are unit symbols and linguistic aliases. A request for output in
// minutes differs from one in hours, even when asserted durations can convert.
var semanticMeasurementUnits = map[string]string{
	"毫秒": "ms", "ms": "ms", "milliseconds": "ms",
	"微秒": "µs", "µs": "µs", "us": "µs", "microseconds": "µs",
	"纳秒": "ns", "ns": "ns", "nanoseconds": "ns",
	"秒": "s", "秒钟": "s", "s": "s", "seconds": "s", "second": "s",
	"分钟": "min", "min": "min", "minutes": "min", "minute": "min",
	"小时": "h", "h": "h", "hr": "h", "hours": "h", "hour": "h",
	"天": "day", "日": "day", "days": "day", "day": "day",
	"周": "week", "weeks": "week", "week": "week",
	"月": "month", "个月": "month", "months": "month", "month": "month",
	"年": "year", "years": "year", "year": "year",
	"kb": "kb", "mb": "mb", "gb": "gb", "tb": "tb",
	"千字节": "kb", "兆字节": "mb", "吉字节": "gb", "太字节": "tb",
	"字节": "byte", "bytes": "byte", "byte": "byte",
	"tokens": "token", "token": "token", "qps": "qps", "rps": "rps",
	"次": "次", "条": "条", "个": "个",
	"百分比": "%", "%": "%", "％": "%", "percent": "%",
	"基点": "bp", "bp": "bp", "bps": "bp",
	"元": "cny", "人民币元": "cny", "cny": "cny",
	"美元": "usd", "usd": "usd", "欧元": "eur", "eur": "eur",
	"毫米": "mm", "mm": "mm", "厘米": "cm", "cm": "cm",
	"千米": "km", "公里": "km", "km": "km", "米": "m", "meters": "m",
	"平方毫米": "mm²", "平方厘米": "cm²", "平方米": "m²", "平方千米": "km²",
	"立方毫米": "mm³", "立方厘米": "cm³", "立方米": "m³", "立方千米": "km³",
	"公斤": "kg", "千克": "kg", "kg": "kg", "克": "g", "grams": "g",
	"摄氏度": "°c", "°c": "°c", "华氏度": "°f", "°f": "°f",
	"赫兹": "hz", "hz": "hz", "千赫": "khz", "khz": "khz",
}

func semanticUnitAliases() string {
	units := make([]string, 0, len(semanticMeasurementUnits))
	for alias := range semanticMeasurementUnits {
		units = append(units, regexp.QuoteMeta(alias))
	}
	// Prefer the full alias when several aliases share a prefix.
	slices.SortFunc(units, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	return strings.Join(units, "|")
}

// An attached 几 must introduce a known unit. Defer the complete token
// boundary check to semanticMeasurementUnit.
func semanticUnitQuestionPattern() *regexp.Regexp {
	return regexp.MustCompile(`(?i)多少\s*|\bhow many\s+|几\s+|几(` + semanticUnitAliases() + `)`)
}

var semanticUnitTokenRE = regexp.MustCompile(`^[\p{Han}]{1,4}|^(?:°?[a-zµμ]+|[%％])`)

func semanticMeasurementUnit(text string) string {
	text = strings.TrimSpace(strings.ToLower(text))
	token := semanticUnitTokenRE.FindString(text)
	if token == "" {
		return ""
	}
	// ASCII unit symbols must end at an actual word boundary. Chinese
	// question particles can immediately follow the unit.
	first, _ := utf8.DecodeRuneInString(token)
	if !unicode.Is(unicode.Han, first) {
		next, _ := utf8.DecodeRuneInString(text[len(token):])
		if !unicode.Is(unicode.Han, next) && (unicode.IsLetter(next) || unicode.IsDigit(next) || next == '_') {
			return ""
		}
		return semanticMeasurementUnits[token]
	}
	runes := []rune(token)
	for n := len(runes); n > 0; n-- {
		symbol := string(runes[:n])
		unit := semanticMeasurementUnits[symbol]
		switch unit {
		case "次", "条", "个":
			// A classifier attached to a noun describes what is counted.
			// Only a standalone classifier specifies an output unit.
			tail := strings.TrimLeftFunc(text[len(symbol):], func(r rune) bool {
				return unicode.IsSpace(r) || strings.ContainsRune("吗么呢吧啊呀", r)
			})
			if tail != "" {
				first, _ := utf8.DecodeRuneInString(tail)
				if !unicode.IsPunct(first) {
					return ""
				}
			}
		}
		if unit != "" {
			return unit
		}
	}
	return ""
}

func semanticDeclaredUnit(clause string) string {
	m := semanticUnitDeclarationRE.FindStringSubmatch(clause)
	if m == nil {
		return ""
	}
	label := m[1] + m[2]
	if unit := semanticMeasurementUnit(label); unit != "" {
		return unit
	}
	if literal := strings.TrimSpace(strings.TrimRight(label, "?？。.!！")); literal != "" {
		return "literal:" + literal
	}
	return ""
}

func semanticRequestedUnit(text string) string {
	return semanticRequestedUnits(text, true)
}

func semanticRequestedUnits(text string, inline bool) string {
	// Numeric output annotations can be standalone clauses of a request.
	var units map[string]struct{}
	add := func(unit string) {
		if unit == "" {
			return
		}
		if units == nil {
			units = make(map[string]struct{}, 1)
		}
		units[unit] = struct{}{}
	}
	for _, loc := range semanticUnitQuestionRE.FindAllStringSubmatchIndex(text, -1) {
		start := loc[1]
		if loc[2] >= 0 {
			start = loc[2]
		}
		add(semanticMeasurementUnit(text[start:]))
	}
	if inline {
		addInlineSemanticUnits(text, add)
	}
	for _, clause := range semanticFactClauses(text) {
		add(semanticDeclaredUnit(clause.text))
	}
	return joinSortedSet(units)
}

func addInlineSemanticUnits(text string, add func(string)) {
	// A transition to a new request can follow a description of the unit
	// already used in a source record. Leave the original question-unit and
	// standalone declaration grammars intact; apply the boundary to inline cues.
	inline := text
	if transition := semanticUnitRequestShift.FindStringIndex(text); transition != nil &&
		!strings.Contains(text[:transition[0]], "请") && !strings.HasPrefix(strings.TrimSpace(text), "以") {
		inline = text[transition[0]:]
	}
	for _, loc := range semanticInlineUnitCN.FindAllStringSubmatchIndex(inline, -1) {
		cue := inline[loc[2]:loc[3]]
		if cue == "以" && runeAtBefore(inline, loc[0]) == '可' {
			continue // 可以 is a modal, not a unit directive.
		}
		tail := strings.TrimSpace(inline[loc[1]:])
		first, _ := utf8.DecodeRuneInString(tail)
		if tail == "" || unicode.IsPunct(first) || semanticInlineUnitUseCN.MatchString(tail) {
			add(semanticMeasurementUnits[strings.ToLower(inline[loc[4]:loc[5]])])
		}
	}
	for _, loc := range semanticInlineUnitEN.FindAllStringSubmatchIndex(inline, -1) {
		next := runeAt(inline, loc[1])
		if !unicode.IsLetter(next) && !unicode.IsDigit(next) && next != '_' {
			add(semanticMeasurementUnits[strings.ToLower(inline[loc[2]:loc[3]])])
		}
	}
}

func semanticDurationUnit(unit string) bool {
	switch unit {
	case "ns", "µs", "ms", "s", "min", "h", "day", "week", "month", "year":
		return true
	default:
		return false
	}
}
