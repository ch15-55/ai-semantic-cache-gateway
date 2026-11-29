package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

var (
	semanticHTTPHeaderContext     = regexp.MustCompile(`(?i)响应头|请求头|HTTP\s*(?:报头|标头|首部)|\bheaders?\b`)
	semanticHTTPHeaderName        = regexp.MustCompile(`(?i)\bx-[a-z0-9]+(?:-[a-z0-9]+)*\b`)
	semanticExclusionAliases      = regexp.MustCompile("剔除|排除|除去|不包括|不包含|不计入|不计|不纳入|不含|不算|别算")
	semanticIncompleteAliases     = regexp.MustCompile("尚未|还没有|还没|还未")
	semanticComparisonRE          = regexp.MustCompile("(?i)小于或等于|小于等于|早于或等于|不晚于|不大于|不超过|不高于|至多|及以下|等于或高于|高于或等于|大于或等于|大于等于|不早于|不低于|不少于|至少|及以上|严格早于|严格晚于|早于|晚于|小于|大于|低于|高于|之前|以前|之后|以后|<=|>=|[<≤>≥]|\\b(?:at or below|at or above|no later than|at most|at least|no earlier than|before|after|less than or equal to|greater than or equal to|less than|greater than|above|below)\\b")
	semanticNumericComparisonEN   = regexp.MustCompile("(?i)\\b(over|under)\\s+[+-]?[0-9]")
	semanticNumericComparisonCN   = regexp.MustCompile(`(不(?:得|可|能)?超过|超过)\s*[\p{Nd}零一二两三四五六七八九十百千]`)
	semanticBoundaryIncluded      = regexp.MustCompile("含当天|包含当天|包括当天|含当日|包含当日|包含边界|包括边界|含本数")
	semanticBoundaryNote          = regexp.MustCompile("(?:边界日|当天|当日|截止日)(?:排除|不计|不算)|(?:排除|不计|不算)(?:边界日|当天|当日|截止日)")
	semanticMembershipExcluded    = regexp.MustCompile("(?i)排除|\\b(?:exclude[sd]?|excluding|not include|without)\\b")
	semanticMembershipIncluded    = regexp.MustCompile("(?i)包含|纳入|计入|算上|\\b(?:include[sd]?|including|inclusive of)\\b")
	semanticPermissionExcluded    = regexp.MustCompile("(?i)不允许|不可以|不支持|不应|不得|不可|禁止|严禁|\\b(?:forbid[sd]?|disallow[sd]?|prohibit[sd]?)\\b")
	semanticPermissionIncluded    = regexp.MustCompile("(?i)允许|可以|支持|\\b(?:allow[sd]?|permit[sd]?)\\b")
	semanticFormatOutputCN        = regexp.MustCompile(`(?:导出|输出|生成|保存|转换|存储|返回)\s*(?:为|成)\s*([A-Z][A-Z0-9_-]{1,15})|(?:按|以)\s*([A-Z][A-Z0-9_-]{1,15})\s*格式`)
	semanticFormatOutputEN        = regexp.MustCompile(`\b(?i:export|output|render|save|convert)\b[^?.!;\n]{0,100}?\b(?i:as|to)\s+(?:(?i:an?)\s+)?([A-Z][A-Z0-9_-]{1,15})\b`)
	semanticFormatOutputPrefixEN  = regexp.MustCompile(`\b([A-Z][A-Z0-9_-]{1,15})\s+(?i:export|output|file format)\b`)
	semanticDelimiterCN           = regexp.MustCompile(`(?:制表符|逗号|分号|竖线|管道符|空格)(?:分隔|作为?分隔符)`)
	semanticDelimiterEN           = regexp.MustCompile(`(?i)\b(?:tab|comma|semicolon|pipe|space|whitespace)(?:[- ]delimited|[- ]separated|\s+as\s+(?:the|a)\s+delimiter)\b`)
	semanticDeploymentEnvironment = regexp.MustCompile(`(?:预发布|预发|预生产|生产|测试|开发|灰度|线上|线下)\s*(?:环境|部署|集群|服务器|实例|节点|数据库|库)|(?i:\b(?:production|prod|staging|test|development|dev)\s+(?:environment|deployment|cluster|server|instance|node|database)\b)`)
	semanticTaskSummary           = regexp.MustCompile(`(?i)总结|概括|生成摘要|\bsummari[sz](?:e|ed|ing|ation)\b`)
	semanticTaskTranslation       = regexp.MustCompile(`(?i)翻译|译(?:成|为|作)|\btranslat(?:e|ed|ing|ion)\b`)
	semanticStatePredicate        = regexp.MustCompile(`已经(?:完成)?|已(?:完成)?|尚未(?:完成)?|还没有(?:完成)?|还没(?:完成)?|还未(?:完成)?|没有(?:完成)?|未(?:完成)?|完成`)
	semanticStateAction           = regexp.MustCompile(`^\p{Han}{1,4}`)
	semanticRollingDays           = regexp.MustCompile(`(?i)(?:过去|最近|近|此前|前)\s*[0-9一二两三四五六七八九十百]+\s*(?:天|日)|\b(?:last|past|previous|trailing|rolling)\s+(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|fourteen|thirty)\s+days?\b`)
	semanticPreviousCalendarMonth = regexp.MustCompile(`(?i)(?:上一个|上个|上一|上)\s*(?:自然|日历)?月|\b(?:(?:last|previous) calendar month|last month)\b`)
)

const semanticLifecycleENNumber = `\d+(?:\.\d+)?|a|an|one|two|three|four|five|six|seven|eight|nine|ten`

var (
	semanticLifecycleDurationCN    = regexp.MustCompile(`(?:暂停|暂时停用?|先停|停用|取消)\s*(?:(?:(?:现有|当前|该|[\p{Han}A-Za-z0-9_-]{1,12}(?:版|级))\s*)?(?:订阅|套餐|会员|账号|账户|授权|服务|计划))?\s*(?:为期|持续)?\s*(\d+(?:\.\d+)?|` + slotCNNumeralRE.String() + `)\s*(个月|星期|礼拜|周|天|日|小时|分钟|秒钟|秒)`)
	semanticLifecycleDurationEN    = regexp.MustCompile(`(?i)\b(?:pause[ds]?|pausing|suspend(?:ed|s|ing)?|cancel(?:l?ed|l?ing|s)?)\s+(?:(?:[\pL\pN_-]+\s+){0,4}(?:subscription|membership|account|license|service|plan)\s+)?for\s+(` + semanticLifecycleENNumber + `)\s+(months?|weeks?|days?|hours?|minutes?|seconds?)\b`)
	semanticLifecycleDurationRange = regexp.MustCompile(`(?i)^\s*(?:或(?:者)?|至|到|[-–~～]|\b(?:or|to)\b)\s*(?:[\p{Nd}零一二两三四五六七八九十百]|\b(?:` + semanticLifecycleENNumber + `)\b)`)
	semanticLifecycleNumbers       = map[string]string{"a": "1", "an": "1", "one": "1", "two": "2", "three": "3",
		"four": "4", "five": "5", "six": "6", "seven": "7", "eight": "8", "nine": "9", "ten": "10"}
)

// Capture a duration next to a lifecycle action, with an optional subject.
// Do not bind durations from another clause or compare a choice as one value.
func semanticLifecycleDuration(text string) (kind, value string) {
	for _, pattern := range []*regexp.Regexp{semanticLifecycleDurationCN, semanticLifecycleDurationEN} {
		for _, match := range pattern.FindAllStringSubmatchIndex(text, -1) {
			if value != "" || semanticLifecycleDurationRange.MatchString(text[match[1]:]) {
				return "", ""
			}
			amount := strings.ToLower(text[match[2]:match[3]])
			if n, ok := parseCNNumber(amount); ok {
				amount = strconv.FormatInt(n, 10)
			} else if n, ok := semanticLifecycleNumbers[amount]; ok {
				amount = n
			}
			unit := strings.ToLower(text[match[4]:match[5]])
			switch unit {
			case "个月", "month", "months":
				kind, value = "calendar_month", canonicalNumber(amount)
			case "week", "weeks", "星期", "礼拜":
				kind, value = "fixed", canonicalDuration(amount+"周")
			case "日":
				kind, value = "fixed", canonicalDuration(amount+"天")
			default:
				kind, value = "fixed", canonicalDuration(amount+unit)
			}
		}
	}
	return kind, value
}

// Keep the action paired with its polarity. A different word order, object
// modifier, or surrounding request must not erase the asserted action.
func semanticPredicateStateConflict(a, b string, pack *guardpolicy.CompiledPack) bool {
	if !strings.ContainsAny(a, "已未没完") || !strings.ContainsAny(b, "已未没完") {
		return false
	}
	const (
		complete = 1 << iota
		incomplete
	)
	states := func(text string) map[string]uint8 {
		text = semanticPredicateCore(text)
		result := make(map[string]uint8)
		for _, hit := range semanticStatePredicate.FindAllStringIndex(text, -1) {
			marker := text[hit[0]:hit[1]]
			if marker == "完成" && strings.ContainsRune("否没未需待", runeAtBefore(text, hit[0])) {
				continue
			}
			action := semanticStateAction.FindString(text[hit[1]:])
			if action == "" {
				continue
			}
			action = pack.Rewrite(action)
			for i := range action {
				if utf8.RuneCountInString(action[:i]) == 2 {
					action = action[:i]
					break
				}
			}
			state := uint8(incomplete)
			if strings.HasPrefix(marker, "已") || marker == "完成" {
				state = complete
			}
			result[action] |= state
		}
		return result
	}
	left := states(a)
	if len(left) == 0 {
		return false
	}
	right := states(b)
	for action, value := range left {
		if other := right[action]; other != 0 && value&other == 0 {
			return true
		}
	}
	return false
}

func semanticCanonicalNegation(text string) string {
	return semanticIncompleteAliases.ReplaceAllString(semanticExclusionAliases.ReplaceAllString(text, "排除"), "未")
}

func semanticExplicitPolarityConflict(a, b string) bool {
	membership := func(text string) (excluded, included bool) {
		text = semanticBoundaryNote.ReplaceAllString(semanticCanonicalNegation(text), "")
		excluded = semanticMembershipExcluded.MatchString(text)
		included = semanticMembershipIncluded.MatchString(semanticMembershipExcluded.ReplaceAllString(text, ""))
		return
	}
	ax, ai := membership(a)
	bx, bi := membership(b)
	if ax != bx && ai != bi && ax == bi && ai == bx {
		return true
	}
	// Question alternatives have no asserted polarity.
	permission := func(text string) (denied, permitted bool) {
		text = semanticWithoutPolarityQuestions(negationAssertion(text))
		denied = semanticPermissionExcluded.MatchString(text)
		permitted = semanticPermissionIncluded.MatchString(semanticPermissionExcluded.ReplaceAllString(text, ""))
		return
	}
	ax, ai = permission(a)
	bx, bi = permission(b)
	return ax != bx && ai != bi && ax == bi && ai == bx
}

func semanticComparisonBounds(text string) string {
	bounds := make(map[string]struct{})
	inclusive := semanticBoundaryIncluded.MatchString(semanticCanonicalNegation(text))
	// Tax basis is a price property; its wording is not a time bound.
	if strings.Contains(text, "税") || strings.Contains(strings.ToLower(text), "tax") {
		text = guardpolicy.Default().Mask("tax_basis", text)
	}
	text = strings.ToLower(text)
	words := semanticComparisonRE.FindAllString(text, -1)
	for _, pattern := range []*regexp.Regexp{semanticNumericComparisonEN, semanticNumericComparisonCN} {
		for _, match := range pattern.FindAllStringSubmatch(text, -1) {
			words = append(words, match[1])
		}
	}
	for _, word := range words {
		var op string
		switch word {
		case "小于或等于", "小于等于", "早于或等于", "不晚于", "不大于", "不超过", "不得超过", "不可超过", "不能超过", "不高于", "至多", "及以下", "<=", "≤", "no later than", "at most", "less than or equal to", "at or below":
			op = "<="
		case "等于或高于", "高于或等于", "大于或等于", "大于等于", "不早于", "不低于", "不少于", "至少", "及以上", ">=", "≥", "no earlier than", "at least", "greater than or equal to", "at or above":
			op = ">="
		case "严格早于", "早于", "小于", "低于", "之前", "以前", "<", "before", "less than", "below", "under":
			op = "<"
		default:
			op = ">"
		}
		if inclusive && len(op) == 1 {
			op += "="
		}
		bounds[op] = struct{}{}
	}
	return joinSortedSet(bounds)
}

func semanticComparisonConflict(a, b string) bool {
	left, right := semanticComparisonBounds(a), semanticComparisonBounds(b)
	return left != "" && right != "" && left != right
}

// A sequence of assertions followed by a separate task can carry mutable input
// data and rules. Without an explicit source heading and question boundary,
// keep the whole statement in scope instead of guessing which clauses are
// evidence and which clauses the model should paraphrase.
func semanticUnscopedAssertions(text string) bool {
	if semanticInlineEvidence(text) != "" {
		return false
	}
	statements := 0
	hasText, heading, clauseList := false, false, false
	for i, r := range text {
		switch r {
		case '?', '？':
			return false
		case ':', '：':
			if statements == 0 && hasText {
				heading = true
			}
		case ';', '；':
			clauseList = clauseList || heading
		case '.', '。':
			tail := text[i+utf8.RuneLen(r):]
			next, _ := utf8.DecodeRuneInString(tail)
			gap := unicode.IsSpace(next)
			if r == '.' && !gap {
				continue
			}
			if hasText {
				statements++
				hasText = false
			}
			if statements > 1 && (gap || clauseList) && strings.TrimSpace(tail) != "" {
				return true
			}
		default:
			hasText = hasText || !unicode.IsSpace(r)
		}
	}
	return false
}

// Prefer explicit requested properties over literal overlap. An omitted
// property remains undecided and reaches the model.
func semanticEquivalenceConstraintConflict(a, b string) bool {
	return (SemanticOptions{}).constraintConflict(a, b)
}

func semanticGenericConstraintConflict(a, b string) bool {
	if len(a) > maxSemanticGuardQuestionBytes || len(b) > maxSemanticGuardQuestionBytes {
		return true
	}
	if a == b {
		return false
	}
	if (strings.ContainsRune(a, '\n') || strings.ContainsRune(b, '\n')) &&
		semanticInlineEvidence(a) != semanticInlineEvidence(b) {
		return true
	}
	// Legacy profiles can still carry the earlier prompt scope.
	if a != b && (semanticUnscopedAssertions(a) || semanticUnscopedAssertions(b)) {
		return true
	}
	if semanticNumericBoundScopeConflict(a, b) {
		return true
	}
	if left := semanticExplicitHTTPHeaders(a); left != "" {
		if right := semanticExplicitHTTPHeaders(b); right != "" && left != right {
			return true
		}
	}
	window := func(text string) (rolling, calendar bool) {
		return semanticRollingDays.MatchString(text), semanticPreviousCalendarMonth.MatchString(text)
	}
	rollingA, calendarA := window(a)
	rollingB, calendarB := window(b)
	if rollingA != rollingB && calendarA != calendarB && rollingA == calendarB && rollingB == calendarA {
		return true
	}
	envA, envB := semanticEnvironmentClass(a), semanticEnvironmentClass(b)
	if envA != "" && envB != "" && envA != envB {
		return true
	}
	taskA, taskB := semanticExplicitOperation(a), semanticExplicitOperation(b)
	if taskA != "" && taskB != "" && taskA != taskB {
		return true
	}
	encodingA, encodingB := semanticOutputEncoding(a), semanticOutputEncoding(b)
	if encodingA != "" && encodingB != "" && encodingA != encodingB {
		return true
	}
	languageA, languageB := semanticOutputLanguage(a), semanticOutputLanguage(b)
	if languageA != "" && languageB != "" && languageA != languageB {
		return true
	}
	return false
}

func (o SemanticOptions) constraintConflict(a, b string) bool {
	if o.GuardMode == guardpolicy.ModelOnly {
		return false
	}
	if semanticGenericConstraintConflict(a, b) ||
		o.retrieval().Multilingual && a != b && semanticExplicitContrastConflict(a, b) {
		return true
	}
	if a == b {
		return false
	}
	if o.GuardMode == guardpolicy.GenericOnly {
		return semanticPredicateStateConflict(a, b, nil)
	}
	if kind, left := semanticLifecycleDuration(a); kind != "" {
		if other, right := semanticLifecycleDuration(b); other == kind && left != right {
			return o.domainConflict("lifecycle_duration")
		}
	}
	pack := o.DomainPolicy
	if pack == nil {
		pack = guardpolicy.Default()
	}
	if semanticPredicateStateConflict(a, b, pack) {
		return true
	}
	conflict, rule := pack.HasConflict(a, b)
	return conflict && o.domainConflict(rule)
}

func (o SemanticOptions) domainConflict(rule string) bool {
	if o.guardRuleObserved != nil {
		o.guardRuleObserved(rule)
	}
	return true
}

func semanticExplicitHTTPHeaders(text string) string {
	if !semanticHTTPHeaderContext.MatchString(text) {
		return ""
	}
	names := make(map[string]struct{})
	for _, name := range semanticHTTPHeaderName.FindAllString(text, -1) {
		names[strings.ToLower(name)] = struct{}{}
	}
	return joinSortedSet(names)
}

// Text formats with a defined delimiter share an encoding with the explicit
// delimiter description. An explicit separator overrides a format's default.
func semanticOutputEncoding(text string) string {
	names := make(map[string]struct{})
	for _, pattern := range []*regexp.Regexp{semanticDelimiterCN, semanticDelimiterEN} {
		for _, description := range pattern.FindAllString(strings.ToLower(text), -1) {
			switch {
			case strings.HasPrefix(description, "制表符") || strings.HasPrefix(description, "tab"):
				names["delimited:tab"] = struct{}{}
			case strings.HasPrefix(description, "逗号") || strings.HasPrefix(description, "comma"):
				names["delimited:comma"] = struct{}{}
			case strings.HasPrefix(description, "分号") || strings.HasPrefix(description, "semicolon"):
				names["delimited:semicolon"] = struct{}{}
			case strings.HasPrefix(description, "竖线") || strings.HasPrefix(description, "管道符") || strings.HasPrefix(description, "pipe"):
				names["delimited:pipe"] = struct{}{}
			default:
				names["delimited:space"] = struct{}{}
			}
		}
	}
	if len(names) > 1 {
		return ""
	}
	if len(names) == 1 {
		return joinSortedSet(names)
	}
	for _, pattern := range []*regexp.Regexp{semanticFormatOutputCN, semanticFormatOutputEN, semanticFormatOutputPrefixEN} {
		for _, format := range pattern.FindAllStringSubmatch(text, -1) {
			for _, name := range format[1:] {
				switch strings.ToLower(name) {
				case "":
					continue
				case "csv":
					names["delimited:comma"] = struct{}{}
				case "tsv":
					names["delimited:tab"] = struct{}{}
				default:
					names[strings.ToLower(name)] = struct{}{}
				}
			}
		}
	}
	if len(names) != 1 {
		return ""
	}
	return joinSortedSet(names)
}

func semanticEnvironmentClass(text string) string {
	classes := make(map[string]struct{})
	for _, match := range semanticDeploymentEnvironment.FindAllString(strings.ToLower(text), -1) {
		switch {
		case strings.HasPrefix(match, "预") || strings.HasPrefix(match, "staging"):
			classes["staging"] = struct{}{}
		case strings.HasPrefix(match, "生产") || strings.HasPrefix(match, "线上") || strings.HasPrefix(match, "prod"):
			classes["production"] = struct{}{}
		case strings.HasPrefix(match, "测试") || strings.HasPrefix(match, "test"):
			classes["test"] = struct{}{}
		case strings.HasPrefix(match, "开发") || strings.HasPrefix(match, "dev"):
			classes["development"] = struct{}{}
		case strings.HasPrefix(match, "灰度"):
			classes["canary"] = struct{}{}
		default:
			classes["offline"] = struct{}{}
		}
	}
	return joinSortedSet(classes)
}

func semanticExplicitOperation(text string) string {
	translation := semanticTaskTranslation.MatchString(text) || semanticTranslationWording.MatchString(text)
	summary := semanticTaskSummary.MatchString(text)
	if translation == summary {
		return ""
	}
	if translation {
		return "translation"
	}
	return "summary"
}

var semanticQuestionDuration = regexp.MustCompile(
	`(?i)(?:\d+(?:\.\d+)?|` + slotCNNumeralRE.String() + `)\s*(?:个)?(?:毫秒|秒钟|秒|分钟|小时|天|日|周|个月)|\b(?:` +
		semanticLifecycleENNumber + `)\s+(?:business )?(?:seconds?|minutes?|hours?|days?|weeks?|months?)\b`)
var semanticQuestionDurationBound = regexp.MustCompile(
	`(?i)(?:(?:小于(?:或等于)?|大于(?:或等于)?|少于|超过|不超过|不低于|至少|至多|<=|>=|[<≤>≥])|\b(?:less than|greater than|at most|at least|no more than|fewer than|under|over|within))\s*(?:` +
		semanticQuestionDuration.String() + `)|(?:` + semanticQuestionDuration.String() + `)\s*(?:之内|以内|内)`)

// A scalar comparison and an exclusive scope assertion ask different
// things. Omitted numbers alone do not establish a conflict.
func semanticNumericBoundScopeConflict(a, b string) bool {
	// An explicit bound on a duration restricts the answer scope. Keep
	// equivalent formulations that still specify a duration eligible.
	if (semanticQuestionDurationBound.MatchString(a) && !semanticQuestionDuration.MatchString(b)) ||
		(semanticQuestionDurationBound.MatchString(b) && !semanticQuestionDuration.MatchString(a)) {
		return true
	}
	numeric := func(text string) bool {
		return legacyguard.ContainsNumber(text) || slotCNNumeralRE.MatchString(text)
	}
	numericA, numericB := numeric(a), numeric(b)
	if numericA == numericB {
		return false
	}
	if !numericA {
		a, b = b, a
	}
	if semanticQuestionForm(a) != semanticFormPolar || semanticQuestionForm(b) != semanticFormPolar ||
		semanticComparisonBounds(a) == "" || semanticComparisonBounds(b) != "" || semanticFactLimitRE.MatchString(b) {
		return false
	}
	return claimScopeSlots(semanticEntry{Question: b})[string(slotQuantifier)] == "only"
}

// Only canonical, explicit properties veto equivalence before inference.
var semanticHardEquivalenceSlots = []semanticSlotKind{
	slotAmount, slotPercent, slotDate, slotWeekday, slotClock, slotDuration, slotVersion, slotEndpoint,
	slotConversion, slotAssignment, slotInlineSource, slotLayerOrder, slotCacheLayer,
}

func semanticEquivalenceSlotMismatch(a, b map[string]string) int {
	for _, kind := range semanticHardEquivalenceSlots {
		left, right := a[string(kind)], b[string(kind)]
		if left != "" && right != "" && left != right &&
			!strings.ContainsRune(left, '?') && !strings.ContainsRune(right, '?') {
			return semanticSlotValueConflict
		}
	}
	// Generic quantities may incorporate pieces of a formatted date. Apply
	// this veto only to standalone quantities, not alternate date renderings.
	if a[string(slotDate)] == "" && b[string(slotDate)] == "" {
		left, right := a[string(slotQuantity)], b[string(slotQuantity)]
		if left != "" && right != "" && left != right {
			return semanticSlotValueConflict
		}
	}
	left, right := a[string(slotModel)], b[string(slotModel)]
	opaque := func(s string) bool { return strings.ContainsAny(s, "0123456789") }
	if left != right && (opaque(left) || opaque(right)) {
		if left == "" || right == "" {
			return semanticSlotMissing
		}
		return semanticSlotValueConflict
	}
	return semanticSlotMatch
}
