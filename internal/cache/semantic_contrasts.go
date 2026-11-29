package cache

import (
	"math/big"
	"regexp"
	"strings"
)

// A contrast is applied only when both texts identify exactly one value
// for the same property. Unspecified and ambiguous properties stay undecided.
type semanticContrast struct {
	first, second *regexp.Regexp
}

func newSemanticContrast(first, second string) semanticContrast {
	return semanticContrast{regexp.MustCompile("(?i)" + first), regexp.MustCompile("(?i)" + second)}
}

func (c semanticContrast) value(text string) uint8 {
	first := c.first.MatchString(text)
	second := c.second.MatchString(c.first.ReplaceAllString(text, " "))
	if first == second {
		return 0
	}
	if first {
		return 1
	}
	return 2
}

var semanticContrasts = [...]semanticContrast{
	newSemanticContrast(`未(?:完成)?接地|没有接地|\b(?:ungrounded|not (?:yet )?grounded)\b`,
		`接地|\bgrounded\b`),
	newSemanticContrast(`未(?:能)?通过(?:风险)?(?:审计|审查)|(?:审计|审查)(?:尚)?未通过|\b(?:failed (?:the )?(?:audit|review)|did not pass (?:the )?(?:audit|review))\b`,
		`通过(?:风险)?(?:审计|审查)|(?:审计|审查)(?:已(?:经)?)?通过|\b(?:passed (?:the )?(?:audit|review)|audit[- ]passed)\b`),
	newSemanticContrast(`未(?:经)?(?:验证|核实)|\b(?:not (?:yet )?verified|unverified)\b`,
		`已(?:经)?(?:验证|核实)|\bverified\b`),
	newSemanticContrast(`禁用|停用|未启用|\b(?:disabled|not enabled)\b`,
		`启用|已(?:经)?开启|\benabled\b`),
	newSemanticContrast(`收货(?:地址|联系人)|配送(?:地址|联系人)|\b(?:shipping|delivery) (?:address|contact)\b`,
		`账单(?:地址|联系人)|开票(?:地址|联系人)|\b(?:billing|invoicing) (?:address|contact)\b`),
	newSemanticContrast(`借方|\bdebit(?:s| note| adjustment| reversal)?\b`,
		`贷方|\bcredit(?: note| adjustment| reversal| entry)\b`),
	newSemanticContrast(`删除|清除|移除数据|\b(?:delete|deleting|erase|erasure)\b`,
		`匿名化|脱敏|去标识|\b(?:anonymi[sz](?:e|ing|ation)|de[- ]identif(?:y|ication))\b`),
	newSemanticContrast(`私有云|专有云|\bprivate cloud\b`, `公有云|公共云|\bpublic cloud\b`),
	newSemanticContrast(`上(?:一个|一|个)\s*(?:(?:自然|日历)?(?:周|月)|calendar\s+(?:week|month)\b)|\b(?:previous|last) calendar (?:week|month)\b`,
		semanticRollingDays.String()),
	newSemanticContrast(`(?:开始|启动|开放|结束|到期|截止|生效|维护窗口|deadline)\s*(?:之前|前)|\bbefore (?:the )?(?:[a-z]+ )?(?:start|deadline|window|launch|begins|starts)\b`,
		`(?:开始|启动|开放|结束|到期|截止|生效|维护窗口|deadline)\s*(?:之后|后)|\bafter (?:the )?(?:[a-z]+ )?(?:start|deadline|window|launch|begins|starts)\b`),
}

var (
	semanticStorageSize    = regexp.MustCompile(`(?i)\b(\d+(?:\.\d+)?)\s*([kmgt]i?b|bytes?)\b`)
	semanticStorageFactors = map[string]int64{
		"byte": 1, "bytes": 1,
		"kb": 1000, "mb": 1000 * 1000, "gb": 1000 * 1000 * 1000, "tb": 1000 * 1000 * 1000 * 1000,
		"kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
	}
)

func semanticStorageBytes(text string) *big.Rat {
	matches := semanticStorageSize.FindAllStringSubmatch(text, 2)
	if len(matches) != 1 {
		return nil
	}
	m := matches[0]
	size, ok := new(big.Rat).SetString(m[1])
	if !ok {
		return nil
	}
	return size.Mul(size, big.NewRat(semanticStorageFactors[strings.ToLower(m[2])], 1))
}

const semanticResourceLabel = `([A-Z][a-z][A-Za-z0-9._-]+)`

var semanticResourceNames = [...]struct{ before, after *regexp.Regexp }{
	semanticResourcePattern("服务", "services?"),
	semanticResourcePattern("证书", "certificates?"),
	semanticResourcePattern("租户", "tenants?"),
	semanticResourcePattern("区域", "regions?"),
}

func semanticResourcePattern(zh, en string) struct{ before, after *regexp.Regexp } {
	return struct{ before, after *regexp.Regexp }{
		regexp.MustCompile(`\b` + semanticResourceLabel + `\s+(?:` + zh + `|(?i:` + en + `)\b)`),
		regexp.MustCompile(`(?:` + zh + `|\b(?i:` + en + `))\s+` + semanticResourceLabel + `\b`),
	}
}

func semanticNamedResource(text string, before, after *regexp.Regexp) string {
	name := ""
	for _, pattern := range []*regexp.Regexp{before, after} {
		for _, match := range pattern.FindAllStringSubmatch(text, -1) {
			current := strings.ToLower(match[1])
			if name != "" && name != current {
				return ""
			}
			name = current
		}
	}
	return name
}

func semanticExplicitContrastConflict(a, b string) bool {
	for _, contrast := range semanticContrasts {
		if left := contrast.value(a); left != 0 {
			if right := contrast.value(b); right != 0 && left != right {
				return true
			}
		}
	}
	if left := semanticStorageBytes(a); left != nil {
		if right := semanticStorageBytes(b); right != nil && left.Cmp(right) != 0 {
			return true
		}
	}
	for _, rule := range semanticResourceNames {
		if left := semanticNamedResource(a, rule.before, rule.after); left != "" {
			if right := semanticNamedResource(b, rule.before, rule.after); right != "" && left != right {
				return true
			}
		}
	}
	return false
}
