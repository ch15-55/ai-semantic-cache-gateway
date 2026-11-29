package cache

import (
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const semanticLiteralStatementMaxBytes = 768

const semanticConversionNumber = `([+-]?[0-9]{1,12}(?:\.[0-9]{1,12})?|[零〇一二两三四五六七八九十百千万]{1,12})`
const semanticAreaUnits = `平方毫米|平方厘米|平方米|平方公里|平方千米|公顷|亩|m²|m2|ha`

var (
	semanticQuotedEntityRE = regexp.MustCompile(`《([^《》\r\n]{1,64})》|「([^「」\r\n]{1,64})」|『([^『』\r\n]{1,64})』|“([^“”\r\n]{1,64})”`)
	semanticAssignmentRE   = regexp.MustCompile(`(?i)(原始值|原值|初始值|默认值|实际值|登记值|记录值|配置值|设定值|\boriginal\s+value\b|\bassigned\s+value\b)\s*(?:为|是|[:：=]|\bis\b)\s*([^\s\p{Z}。；;，,！!？?]+)`)
	semanticConversionRE   = regexp.MustCompile(semanticConversionPattern(semanticAreaUnits + "|" + semanticUnitAliases()))
	semanticAreaSourceRE   = regexp.MustCompile(`(?i)^[\s]*(?:请问|请说明|请计算)?\s*` + semanticConversionNumber +
		`\s*(` + semanticAreaUnits + `)(?:地)?(?:的)?\s*(?:多大面积|面积(?:有)?多大|面积(?:是|有)?多少)[。.!?？]*\s*$`)
	semanticInlineSourceRE = regexp.MustCompile(`(?im)^[ \t]*(?:(?:本次)?(?:补充|参考|给定|提供)(?:资料|材料|文档|证据)|资料|材料|文档|证据|reference(?: material)?|provided context|context|evidence)[ \t]*[:：]`)
	semanticInlineAskRE    = regexp.MustCompile(`(?im)^[ \t]*(?:问题|问|question|query)[ \t]*[:：]`)
)

func semanticQuotedEntities(text string) string {
	if len(text) > semanticLiteralStatementMaxBytes || !strings.ContainsAny(text, "《「『“") {
		return ""
	}
	var entities []string
	for _, match := range semanticQuotedEntityRE.FindAllStringSubmatch(text, -1) {
		for _, group := range match[1:] {
			name := strings.TrimSpace(group)
			if strings.ContainsFunc(name, func(r rune) bool { return unicode.Is(unicode.Han, r) }) {
				entities = append(entities, name)
			}
		}
	}
	if len(entities) == 0 {
		return ""
	}
	return semanticDiagnosticDigest(entities)
}

func semanticLiteralAssignments(text string) string {
	if len(text) > semanticLiteralStatementMaxBytes {
		return ""
	}
	var bindings []string
	for _, match := range semanticAssignmentRE.FindAllStringSubmatch(text, -1) {
		label := strings.ToLower(strings.Join(strings.Fields(match[1]), " "))
		if label == "原值" || label == "原始值" {
			label = "original value"
		}
		value := strings.Trim(match[2], "《》「」『』“”\".")
		switch value {
		case "", "多少", "什么", "何值":
			continue
		}
		bindings = append(bindings, label, value)
	}
	if len(bindings) == 0 {
		return ""
	}
	return semanticDiagnosticDigest(bindings)
}

func semanticConversionPattern(units string) string {
	return `(?i)^\s*(?:请问|请计算|请|convert\s+)?\s*(?:把|将)?\s*` + semanticConversionNumber +
		`\s*(` + units + `)(?:地)?\s*(?:等于|相当于|折合(?:成|为)?|换算(?:成|为)?|转换(?:成|为)?|换成|合|=|to\b|in\b)` +
		`\s*(?:多少|几)?\s*(` + units + `)\s*(?:是多少|是多少呢|是多少单位|多少|等于多少|呢|怎么换算)?[?？。.!！]*\s*$`
}

func semanticConversionUnit(unit string) string {
	unit = strings.ToLower(unit)
	switch unit {
	case "亩":
		return "亩"
	case "公顷", "ha":
		return "ha"
	case "平方公里":
		return "km²"
	case "m2", "m²":
		return "m²"
	default:
		return semanticMeasurementUnits[unit]
	}
}

func semanticConversionIdentity(text string) string {
	if len(text) > semanticLiteralStatementMaxBytes {
		return ""
	}
	match := semanticConversionRE.FindStringSubmatch(text)
	to := ""
	if match != nil {
		to = semanticConversionUnit(match[3])
	} else if match = semanticAreaSourceRE.FindStringSubmatch(text); match == nil {
		return ""
	}
	value := match[1]
	if n, ok := new(big.Rat).SetString(value); ok {
		value = n.RatString()
	} else if n, ok := parseCNNumber(value); ok {
		value = strconv.FormatInt(n, 10)
	}
	return semanticDiagnosticDigest([]string{value, semanticConversionUnit(match[2]), to})
}

// Even the same attached source cannot establish equivalence between two
// different extraction requests. Keep this fence separate from lexical score.
func semanticInlineSourceIdentity(text string) string {
	if semanticInlineEvidence(text) == "" {
		return ""
	}
	return semanticDiagnosticDigest(strings.ReplaceAll(text, "\r\n", "\n"))
}

// Keep the evidence separate so equivalence can compare the source without
// requiring byte-identical wording of the question that follows.
func semanticInlineEvidence(text string) string {
	heading := semanticInlineSourceRE.FindStringIndex(text)
	if heading == nil {
		return ""
	}
	remainder := text[heading[1]:]
	ask := semanticInlineAskRE.FindStringIndex(remainder)
	if ask == nil || strings.TrimSpace(remainder[:ask[0]]) == "" || strings.TrimSpace(remainder[ask[1]:]) == "" {
		return ""
	}
	return strings.ReplaceAll(strings.TrimSpace(remainder[:ask[0]]), "\r\n", "\n")
}
