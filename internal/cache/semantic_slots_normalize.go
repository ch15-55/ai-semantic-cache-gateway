// 模块边界声明
// 职责 数字、金额、用量和时间槽位规范化。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// parseCNNumber 把中文数词解析成数值，供中文数词槽位归一使用。覆盖的写法：
// 三 / 十 / 十五 / 二十 / 二十六 / 三十 / 一百零三 / 五百一十二 / 七百六十八 /
// 一万 / 三万 / 百万 / 千万 / 十亿 / 百亿 / 万亿。
//
// 第二个返回值是 false 时表示这个串**不表数量**，调用方对它不产出任何槽位：
//   - 串里没有任何数字字（「百万」「千」「亿」）：这些量级字的取值仍由
//     slotMagnitudeRE 给出，重复产出只会让「每千 token」多一个多余的关键取值；
//   - 「万 / 亿」之后又出现数字字（「万一」是熟语，不是 10001）。
func parseCNNumber(text string) (int64, bool) {
	runes := []rune(strings.TrimSpace(text))
	if len(runes) == 0 {
		return 0, false
	}
	var total, section, num int64
	hasDigit := false
	afterSection := false
	lastSection := rune(0)
	for _, r := range runes {
		if r == '零' {
			num, afterSection = 0, false
			continue
		}
		if digit, ok := cnNumeralDigits[r]; ok {
			if afterSection {
				return 0, false
			}
			num, hasDigit = digit, true
			continue
		}
		if unit, ok := cnNumeralSmallUnits[r]; ok {
			if num == 0 {
				num = 1 // 十 = 10、十五 = 15
			}
			if r == '十' {
				// 「十」既是单位也是数字：「十亿」「十万」要与「10 亿」归一，
				// 而「百」「千」在这个位置上只是量级字。
				hasDigit = true
			}
			section += num * unit
			num, afterSection = 0, false
			continue
		}
		if unit, ok := cnNumeralSections[r]; ok {
			section += num
			if section == 0 {
				section = 1 // 「万」单字取值与 slotMagnitudeTerm 一致：10000
			}
			if r == '亿' && lastSection == '万' {
				total *= unit // 万亿 = 1e12：上一步已按「万」计入
			} else {
				total += section * unit
			}
			section, num, afterSection, lastSection = 0, 0, true, r
			continue
		}
		return 0, false
	}
	if !hasDigit {
		return 0, false
	}
	return total + section + num, true
}

// positionCovered / spanOverlapsAny 判断某个偏移是否已被更早的分支消费。中文数词
// 与「数字 + 量级字」组合共用它们：同一个位置只允许产出一次取值，否则「三万」既会
// 得到组合值 30000、又会得到量级字本身的 10000，两者都进集合就等于没修。
func positionCovered(at int, spans [][]int) bool {
	for _, s := range spans {
		if at >= s[0] && at < s[1] {
			return true
		}
	}
	return false
}

func spanOverlapsAny(start, end int, spans [][]int) bool {
	for _, s := range spans {
		if start < s[1] && s[0] < end {
			return true
		}
	}
	return false
}

func hasAnyPrefix(text string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(text, p) {
			return true
		}
	}
	return false
}

// magnitudeAfter 处理「数字 + 量级字」的组合写法：`1 万` 与 `一万` 是同一个数，
// 必须归一到同一个取值（10000），否则同义改写里两种写法会被判成不同的关键取值。
// 只认「万」「亿」——「兆」「千」「百」在「512 兆字节」「每千 token」里是单位或独立
// 量级词，纳入乘法合成会把它们算错。
func magnitudeAfter(text string, end int, raw string) (value string, start, stop int, ok bool) {
	if end < 0 || end >= len(text) {
		return "", 0, 0, false
	}
	at := end
	for at < len(text) && (text[at] == ' ' || text[at] == '\t') {
		at++
	}
	scale := float64(0)
	switch {
	case strings.HasPrefix(text[at:], "万"):
		scale = 10000
	case strings.HasPrefix(text[at:], "亿"):
		scale = 100000000
	default:
		return "", 0, 0, false
	}
	f, err := strconv.ParseFloat(canonicalNumber(raw), 64)
	if err != nil {
		return "", 0, 0, false
	}
	return strconv.FormatFloat(f*scale, 'f', -1, 64), at, at + len("万"), true
}

func canonicalNumber(value string) string {
	m := slotNumberRE.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	f, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return m[1]
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func canonicalAmount(value string) string {
	m := slotAmountCCY.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	ccy := strings.ToLower(m[2])
	switch ccy {
	case "元", "块钱", "人民币", "cny", "rmb", "￥":
		ccy = "cny"
	case "美元", "美金", "usd", "$", "＄":
		ccy = "usd"
	case "欧元", "eur":
		ccy = "eur"
	case "日元", "jpy":
		ccy = "jpy"
	case "港币", "hkd":
		ccy = "hkd"
	}
	return canonicalNumber(m[1]) + ccy
}

// canonicalDuration 把时长折算成秒，使「5 分钟」与「300 秒」被视为同一槽位值。
func canonicalDuration(value string) string {
	m := slotDurationRE.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	amount, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return strings.TrimSpace(value)
	}
	unit := strings.ToLower(m[2])
	scale := 1.0
	switch unit {
	case "毫秒", "ms", "msec":
		scale = 0.001
	case "微秒", "us", "µs":
		scale = 0.000001
	case "纳秒", "ns":
		scale = 0.000000001
	case "皮秒":
		scale = 0.000000000001
	case "秒钟", "秒", "sec", "secs", "second", "seconds", "s":
		scale = 1
	case "分钟", "min", "mins", "minute", "minutes":
		scale = 60
	case "小时", "hr", "hrs", "hour", "hours", "h":
		scale = 3600
	case "天", "day", "days", "d":
		scale = 86400
	case "周":
		scale = 604800
	case "个月":
		scale = 2592000
	}
	// 以纳秒为粒度取整，避免 15 微秒这种值被浮点误差写成 0.0000149999…
	return strconv.FormatFloat(math.Round(amount*scale*1e9)/1e9, 'f', -1, 64) + "s"
}

// canonicalVersion 把 "v2" / "version 2" / "2.0" / "2.1.4" / "1.27" 归一到同一个
// 形式，并抹掉末尾的 .0（2.0 与 2 是同一个版本）。
func canonicalVersion(value string) string {
	m := slotSemverRE.FindString(strings.TrimSpace(value))
	if m == "" {
		return strings.TrimSpace(value)
	}
	parts := strings.Split(m, ".")
	for len(parts) > 1 && parts[len(parts)-1] == "0" {
		parts = parts[:len(parts)-1]
	}
	return "v" + strings.Join(parts, ".")
}

func canonicalDate(value string) string {
	m := slotDateParts.FindStringSubmatch(value)
	if m == nil {
		return strings.TrimSpace(value)
	}
	month, _ := strconv.Atoi(m[2])
	day, _ := strconv.Atoi(m[3])
	return fmt.Sprintf("%s-%02d-%02d", m[1], month, day)
}

func canonicalClock(value string) string {
	hour, minute := 0, 0
	if m := slotClockParts.FindStringSubmatch(value); m != nil {
		hour, _ = strconv.Atoi(m[1])
		minute, _ = strconv.Atoi(m[2])
	} else if m := slotClockCN.FindStringSubmatch(value); m != nil {
		hour, _ = strconv.Atoi(m[1])
		if m[2] != "" {
			minute, _ = strconv.Atoi(m[2])
		}
		switch {
		case strings.Contains(value, "下午"), strings.Contains(value, "晚上"):
			if hour < 12 {
				hour += 12
			}
		case strings.Contains(value, "中午") && hour < 11:
			hour += 12
		}
	} else {
		return strings.TrimSpace(value)
	}
	return fmt.Sprintf("%02d:%02d", hour, minute)
}

// unitAfter 在数字之后取计量单位；不在词表里的词一律不算，避免假冲突。
func unitAfter(text string, end int) string {
	if end <= 0 || end >= len(text) {
		return ""
	}
	m := slotUnitRE.FindStringSubmatch(text[end:])
	if m == nil || len(m) < 2 {
		return ""
	}
	word := strings.ToLower(strings.TrimSpace(m[1]))
	runes := []rune(word)
	for n := len(runes); n > 0; n-- {
		if canonical, ok := semanticUnitTerms[string(runes[:n])]; ok {
			return canonical
		}
	}
	return ""
}
