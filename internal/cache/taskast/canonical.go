package taskast

import (
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// AccountStatePattern describes the bounded state aliases shared by the parsers.
const AccountStatePattern = `(?:没有被停用|未被停用|没有停用|未停用|已被停用|已停用|停用)`

var accountStateRE = regexp.MustCompile("^" + AccountStatePattern + "$")
var memberSeparator = regexp.MustCompile(`[,，、]`)

func CanonicalFact(key, value string) string {
	switch key {
	case "value", "a", "b", "stock", "target", "left_n", "right_n", "known_n", "base", "fee", "rate", "usage", "base_echo", "minimum", "quota", "lower", "upper", "reading", "request", "day", "hour", "minute", "duration":
		return CanonicalNumber(value)
	case "source_unit", "target_unit", "a_unit", "b_unit":
		return LengthUnit(value)
	case "known_unit", "ask_unit", "ratio_unit", "ratio_unit2":
		return VolumeUnit(value)
	case "left", "right", "known_role", "ask_role", "pending_role":
		if value == "red" || value == "blue" {
			return value
		}
		return Color(value)
	case "unit", "rate_unit", "usage_unit", "base_echo_unit":
		return TariffUnit(value)
	case "actual", "required":
		if value == "enabled" || value == "disabled" {
			return value
		}
		if !accountStateRE.MatchString(value) {
			return ""
		}
		return AccountState(value)
	case "cmp", "lower_cmp", "upper_cmp":
		switch value {
		case ">=", "≥", "不少于", "不低于", "不小于", "不得低于", "至少", "至少为", "至少达到", "达到", "达到至少", "大于等于", "大于或等于", "或以上":
			return ">="
		case "<=", "≤", "不大于", "不高于", "不得高于", "至多", "至多为", "至多达到", "小于等于", "小于或等于":
			return "<="
		case ">", "大于", "高于":
			return ">"
		case "<", "小于", "低于":
			return "<"
		case "=", "等于":
			return "="
		default:
			return ""
		}
	case "members":
		result, _, ok := CanonicalMembers(value)
		if !ok {
			return ""
		}
		return result
	}
	return value
}

func CanonicalNumber(value string) string {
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

func LengthUnit(value string) string {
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

func VolumeUnit(value string) string {
	switch value {
	case "毫升", "ml", "mL":
		return "ml"
	case "升", "l", "L":
		return "l"
	default:
		return ""
	}
}

func CanonicalMembers(raw string) (string, int, bool) {
	members := memberSeparator.Split(strings.Trim(raw, "[]"), -1)
	if len(members) == 0 || len(members) > 64 {
		return "", 0, false
	}
	set := map[string]struct{}{}
	for _, raw := range members {
		number := CanonicalNumber(raw)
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

func Color(value string) string {
	if strings.HasPrefix(value, "红") {
		return "red"
	}
	if strings.HasPrefix(value, "蓝") {
		return "blue"
	}
	return ""
}

func TariffUnit(unit string) string {
	if unit == "千克" {
		return "kg"
	}
	if unit == "tokens" {
		return "token"
	}
	return unit
}

func AccountState(value string) string {
	if strings.Contains(value, "未") || strings.Contains(value, "没有") {
		return "enabled"
	}
	return "disabled"
}

func BoundedInteger(value string, max uint64) bool {
	number, err := strconv.ParseUint(value, 10, 64)
	return err == nil && number <= max
}

func PhysicalLength(number, unit string) *big.Rat {
	n, _ := new(big.Rat).SetString(number)
	factor := map[string]int64{"mm": 1, "cm": 10, "m": 1000, "km": 1000000}[unit]
	return n.Mul(n, big.NewRat(factor, 1))
}
