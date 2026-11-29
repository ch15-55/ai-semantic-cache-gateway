package cache

// Explicit property guards supplement the existing typed values. Equal amounts
// or names do not prove equal claims: a deposit is not a refund limit, and the
// approver is not the on-call person. These rules inspect asserted values, never
// bare topic words, and do not replace embedding, reranking, or their thresholds.
//
// Most claim:<property> comparisons are directional: a query explicitly asserting a property must
// find that property with the same value in the candidate. Missing query claims
// impose no restriction. This deliberately loses recall when a true paraphrase
// asserts a value in a grammar these narrow rules do not recognise on the stored
// side; it does not make low-information questions automatically uncacheable.

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	semanticQueryTargetClaim = "claim:query_target"
	semanticPolarityClaim    = "claim:polarity"
	semanticConfirmationTail = `我没记错吧|没记错吧|没记错的话|没错吧|对不对|是不是这样|是这样吗|是否属实|请问属实吗|请问对吗|可以确认吗|确认一下|是否正确|对吧|是吗|对吗|有误吗`

	semanticPositivePolarityCN = `允许|启用|开启|放行|开放|支持|同意|批准`
	semanticNegativeWordCN     = `禁止|严禁|禁用|停用|关闭|拒绝|拦截|屏蔽|排除|取消`
	semanticNegativePolarityCN = `不允许|不支持|不得|不可|` + semanticNegativeWordCN
	semanticPositivePolarityEN = `\b(?:allows?|allowed|permits?|permitted|enables?|enabled|opens?|opened|supports?|supported|accepts?|accepted)\b`
	semanticNegativePolarityEN = `\b(?:forbids?|forbidden|prohibits?|prohibited|disables?|disabled|den(?:y|ies|ied)|rejects?|rejected|blocks?|blocked)\b`
)

var (
	semanticPositivePolarity          = "(?:" + semanticPositivePolarityCN + "|" + semanticPositivePolarityEN + ")"
	semanticNegativePolarity          = "(?:" + semanticNegativePolarityCN + "|" + semanticNegativePolarityEN + ")"
	semanticPolarityRE                = regexp.MustCompile("(?i)(" + semanticNegativePolarity + ")|(" + semanticPositivePolarity + ")")
	semanticNegativePolarityRE        = regexp.MustCompile("(?i)" + semanticNegativePolarity)
	semanticPolarityQuestionRE        = semanticPolarityQuestionPattern()
	semanticPassivePolarityQuestionRE = regexp.MustCompile(`((?:会|将)(?:被|遭到)\s*)(?:` + semanticNegativeWordCN + `)([^，,。；;！？!?\n]*[吗么呢][?？]?)`)
	semanticPolarityNominalRE         = regexp.MustCompile(`(?:` + semanticNegativeWordCN + `)(\s*(?:时间|时刻|日期|期限|原因|条件|步骤|比例|数量|上限|阈值|规则|字段|按钮|选项)\s*(?:是|为|[:：]|[?？]|$))`)
	semanticPolarityCourtesyRE        = regexp.MustCompile(`(?i)^(?:(?:烦请|麻烦|劳驾|请)(?:你|您)?(?:帮忙|帮我|帮)?(?:核对|确认|检查|问一下|问|核实|查阅)?\s*|please\s+)`)
	semanticPolarityConfirmRE         = regexp.MustCompile(`[\p{Z}\s，,；;。.!！?？、]+(?:` + semanticConfirmationTail + `)[\p{Z}\s。.!！?？]*$`)
	semanticPredicateCourtesyRE       = regexp.MustCompile(`^(?:(?:请问一下|请问|借问一句|我记得|问一下|请教下|麻烦看下|麻烦核对|烦请确认|核对一下|确认下|请核对|请确认)[\p{Z}\s，,：:]+|请问|我记得)`)
	semanticPermissionDenialRE        = regexp.MustCompile(`(?:不可以|不允许|不可|严禁|禁止)\s*被`)
	semanticQueryTargetRE             = []*regexp.Regexp{
		regexp.MustCompile(`(?:查询项|核对项|检索项|确认项|查询字段|核对字段|目标字段|返回字段|查询指标|核对指标|关注项|关注指标|查询属性|目标属性|查询目标)\s*(?:是|为|[:：])\s*([^，,。；;！？!?\s]+)`),
		regexp.MustCompile(`(?:^|[，,。；;])\s*(?:要|需(?:要)?)(?:查询|核对|检索|确认)\s*([\p{Han}A-Za-z0-9_.-]+)\s*(?:[，,。；;！？!?]|$)`),
		regexp.MustCompile(`的\s*([\p{Han}A-Za-z0-9_.-]+?)\s*(?:如何|怎么|怎样)(?:登记|记录|填写|填报)\s*[?？]`),
		regexp.MustCompile(`(?:^|[，,；;])\s*(?:记录|登记|填写)\s*([\p{Han}A-Za-z0-9_.-]+)\s*[，,]\s*[\p{Han}A-Za-z0-9_.-]+\s*(?:计量)?单位\s*[是为:：]`),
		regexp.MustCompile(`(?i)\b(?:query|target|requested|check)\s*(?:item|field|attribute|metric|property)\b\s*(?:is\b|=|:)\s*([A-Za-z0-9_.-]+)`),
	}
)

func semanticPolarityQuestionPattern() *regexp.Regexp {
	const choice = `\s*(?:还是|或者|或|/|\bor\b)\s*`
	forms := []string{
		"可不可以",
		semanticPositivePolarity + choice + semanticNegativePolarity,
		semanticNegativePolarity + choice + semanticPositivePolarity,
	}
	for _, word := range strings.Split(semanticPositivePolarityCN+"|"+semanticNegativePolarityCN, "|") {
		_, size := utf8.DecodeRuneInString(word)
		if !strings.HasPrefix(word, "不") {
			forms = append(forms, word[:size]+"(?:"+word[size:]+")?不"+word)
		}
	}
	return regexp.MustCompile("(?i)" + strings.Join(forms, "|"))
}

func semanticWithoutPolarityQuestions(text string) string {
	// All alternatives need a negation or choice marker. The ASCII letters
	// in "or" have no additional Unicode simple-fold partners.
	if strings.ContainsAny(text, "不或/") || strings.Contains(text, "还是") ||
		strings.Contains(text, "or") || strings.Contains(text, "OR") || strings.Contains(text, "Or") || strings.Contains(text, "oR") {
		text = semanticPolarityQuestionRE.ReplaceAllString(text, " ")
	}
	if strings.Contains(text, "会被") || strings.Contains(text, "会遭到") ||
		strings.Contains(text, "将被") || strings.Contains(text, "将遭到") {
		text = semanticPassivePolarityQuestionRE.ReplaceAllString(text, "${1} ${2}")
	}
	return text
}

func semanticClaimPolarity(text string) string {
	text = semanticWithoutPolarityQuestions(semanticStripConfirmationTail(text))
	positive, negative := false, false
	for _, match := range semanticPolarityRE.FindAllStringSubmatchIndex(text, -1) {
		isNegative := match[2] >= 0
		// An adjacent negator reverses a bare predicate, e.g. 未停用.
		if strings.ContainsRune("不未无没非", runeAtBefore(text, match[0])) {
			isNegative = !isNegative
		}
		negative = negative || isNegative
		positive = positive || !isNegative
	}
	switch {
	case positive && !negative:
		return "positive"
	case negative && !positive:
		return "negative"
	default:
		return ""
	}
}

func semanticStripConfirmationTail(text string) string {
	return semanticPolarityConfirmRE.ReplaceAllString(text, "")
}

func semanticPredicateCore(text string) string {
	text = semanticStripConfirmationTail(strings.TrimSpace(text))
	text = semanticPredicateCourtesyRE.ReplaceAllString(text, "")
	text = strings.TrimRight(strings.TrimSpace(text), "？?。！!")
	return strings.Join(strings.Fields(text), " ")
}

// A confirmation particle and standalone courtesy are outside the predicate.
// Retain the clause itself, including its action and scope.
func semanticWordNegatedPredicates(text string) string {
	text = semanticCanonicalNegation(text)
	if !semanticNegativePolarityRE.MatchString(text) {
		return ""
	}
	var claims []string
	for _, clause := range semanticFactClauses(text) {
		if !semanticNegativePolarityRE.MatchString(clause.text) {
			continue
		}
		value := semanticPolarityCourtesyRE.ReplaceAllString(clause.text, "")
		value = strings.TrimSpace(strings.TrimRight(value, "?？!！"))
		value = strings.TrimRight(value, "吗么呢")
		claims = append(claims, strings.Join(strings.Fields(value), " "))
	}
	return strings.Join(claims, "\n")
}

type semanticGuardRule struct {
	property string
	pattern  *regexp.Regexp
}

var semanticGuardRules = []semanticGuardRule{
	{"vector_storage", regexp.MustCompile(`向量(?:数据)?\s*(?:存在|存于|保存在|存放在|存储在|储存在|落在|放在)\s*([A-Za-z][A-Za-z0-9_.-]*)`)},
	{"vector_storage", regexp.MustCompile(`(?:用|使用|采用)\s*([A-Za-z][A-Za-z0-9_.-]*)\s*(?:做|作为|用于)\s*向量(?:存储|库)`)},
	{"vector_storage", regexp.MustCompile(`向量(?:存储|库)(?:后端)?\s*(?:是|为|采用|使用)\s*([A-Za-z][A-Za-z0-9_.-]*)`)},
	{"runtime_mode", regexp.MustCompile(`(?i)(?:当前|现在|目前)(?:正在)?(?:是不是|是否是|是|为|跑在|运行在|处于|采用|使用|配置为|设置为)\s*(shadow|影子|enforce|强制|正式)(?:模式)?`)},
	{"storage_tier", regexp.MustCompile(`(热|温|冷|归档)存储`)},
	{"default_state", regexp.MustCompile(`(?:默认|缺省)(?:为|是|会|处于)?\s*(开启|启用|打开|开着|关闭|禁用|关掉|关着)`)},
	{"plan", regexp.MustCompile(`(?:用的是|订阅的是|买的是|购买的是|采用的是|使用的是|选择的是|套餐是|套餐为|版本是|版本为|是|为|用)\s*([\p{Han}A-Za-z0-9_-]+?版)(?:套餐|服务|订阅)?`)},
	{"risk", regexp.MustCompile(`风险(?:等级|级别)?\s*(?:是|为|[:：])\s*(极高|极低|较高|较低|高|中|低)`)},
	{"risk", regexp.MustCompile(`(极高|极低|较高|较低|高|中|低)风险`)},
	{"environment", regexp.MustCompile(`(预发布|预发|预生产|生产|测试|开发|灰度|线上|线下)环境`)},
	{"owner_team", regexp.MustCompile(`(?:归属团队\s*(?:是|为)|由|归|属于|owner\s*(?:是|为)|负责团队\s*(?:是|为)|责任团队\s*(?:是|为))\s*([\p{Han}A-Za-z0-9_-]+?(?:组|团队))`)},
	{"owner_team", regexp.MustCompile(`(?:owner|负责人|维护团队)\s*(?:是|为)\s*([\p{Han}A-Za-z0-9_-]+?(?:组|团队))`)},
	{"tenant", regexp.MustCompile(`租户\s+([A-Za-z0-9][A-Za-z0-9_.-]*)`)},
	{"tenant", regexp.MustCompile(`([A-Za-z0-9][A-Za-z0-9_.-]*)\s*(?:这个|该)?租户`)},
	{"oncall", regexp.MustCompile(`(?i)(?:值班(?:人|人员|负责人)?|值班的|oncall)\s*(?:是|为|由|[:：])\s*([\p{Han}A-Za-z][\p{Han}A-Za-z ._-]*?)(?:吗|对吗|吧|[?？。，,！!]|$)`)},
	{"approver", regexp.MustCompile(`(?:审批人|批准人|审批者|审核人)\s*(?:是|为|由|[:：])\s*([\p{Han}A-Za-z][\p{Han}A-Za-z ._-]*?)(?:吗|对吗|吧|[?？。，,！!]|$)`)},
	{"approver", regexp.MustCompile(`由\s*([\p{Han}A-Za-z][\p{Han}A-Za-z ._-]*?)\s*(?:审批|批准|审核)`)},
}

var semanticGuardAmountRE = regexp.MustCompile(`(?i)\d+(?:\.\d+)?\s*(?:元|块钱|人民币|美元|美金|欧元|日元|港币|usd|cny|rmb|eur|jpy|hkd|\$|＄|￥)`)

var semanticGuardCachedResponseRE = regexp.MustCompile(`直接回放|回放给(?:用户|客户端)|复用缓存(?:答案|结果|响应)|(?:返回|回放|复用)缓存(?:的)?(?:答案|结果|响应)`)
var semanticGuardCacheAnswerRE = regexp.MustCompile(`缓存(?:的)?(?:答案|结果|响应)`)
var semanticGuardOriginResponseRE = regexp.MustCompile(`(?:回源|上游)(?:的)?(?:答案|结果|响应)|(?:用户|客户端)(?:拿到|收到)(?:的)?(?:还是|是)?(?:原来|原始)(?:的)?答案|(?:返回|回送)(?:给(?:用户|客户端))?(?:的)?(?:原来|原始)(?:的)?答案`)
var semanticGuardAPIVersionRE = regexp.MustCompile(`(?i)\bv\s*\d+(?:\.\d+)*\b`)
var semanticGuardMissSubjectRE = regexp.MustCompile(`(?:未命中|没有命中|不命中)(?:的)?(?:请求|响应|结果|条目|记录|查询)`)
var semanticGuardRestartRE = regexp.MustCompile(`(?i)重启|重新启动|restart`)
var semanticGuardCacheObjectRE = regexp.MustCompile(`(?i)缓存|\bcache\b|\bl[1-4]\b`)
var semanticGuardCacheLossRE = regexp.MustCompile(`清空|清除|丢失|丢弃|丢|不见|消失|失效`)
var semanticGuardCacheMissEventRE = regexp.MustCompile(`(?i)(?:未命中|没有命中|不命中|没命中)(?:时|后|的(?:请求|查询|响应|结果)|也会|会)|\b(?:cache\s+)?miss\b`)
var semanticGuardCacheWriteRE = regexp.MustCompile(`(?i)(?:写入|写进|写到|存入|存进|保存到)\s*(?:缓存|知识库|l[1-4]\b)|(?:请求|查询|响应|结果|答案).*?(?:存起来|缓存起来)`)

// Only an explicit positive delivery claim establishes a response source.
// Negating cached delivery does not prove origin delivery. Existing negation
// parsing keeps “会不会/是否/是不是” interrogatives from becoming negatives.
// Mentioning both sources positively is ambiguous and adds no source guard.
func semanticGuardResponseSource(text string) string {
	cached, origin := false, false
	for _, clause := range strings.FieldsFunc(text, func(r rune) bool { return strings.ContainsRune("，,。；;！？!?\n", r) }) {
		if negationValue(strings.ToLower(clause)) == "true" || strings.Contains(clause, "禁止") {
			continue
		}
		cached = cached || semanticGuardCachedResponseRE.MatchString(clause)
		if strings.Contains(clause, "拿到") || strings.Contains(clause, "收到") {
			cached = cached || semanticGuardCacheAnswerRE.MatchString(clause)
		}
		origin = origin || semanticGuardOriginResponseRE.MatchString(clause)
	}
	if cached == origin {
		return ""
	}
	if cached {
		return "cache"
	}
	return "origin"
}

func semanticQueryTargets(text string) string {
	values := make(map[string]struct{}, 1)
	for language, pattern := range semanticQueryTargetRE {
		for _, match := range pattern.FindAllStringSubmatch(text, -1) {
			value := strings.ToLower(strings.TrimRight(match[1], ".吗么呢吧"))
			switch {
			case language < len(semanticQueryTargetRE)-1:
				size := utf8.RuneCountInString(value)
				if size < 2 || size > 24 || strings.HasPrefix(value, "什么") || strings.HasPrefix(value, "哪") || value == "何项" || value == "为何" {
					continue
				}
			default:
				if len(value) < 2 || len(value) > 32 || value == "what" || value == "which" {
					continue
				}
			}
			values[value] = struct{}{}
		}
	}
	return joinSortedSet(values)
}

// semanticGuardSlots extracts transient claims from original question text.
// Nothing is persisted: old profiles are checked with the same rules as new
// ones, and the candidate/margin computation is left unchanged.
func semanticGuardSlots(text string) map[string]string {
	sets := make(map[string]map[string]struct{})
	add := func(key, value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		if sets[key] == nil {
			sets[key] = make(map[string]struct{})
		}
		sets[key][value] = struct{}{}
	}
	// Chinese entries in semanticTierNames cannot reach classifyLatinToken.
	// Scan the already-defined Chinese values directly; do not add new tiers.
	for term, canonical := range semanticTierNames {
		if strings.IndexFunc(term, func(r rune) bool { return unicode.Is(unicode.Han, r) }) >= 0 && strings.Contains(text, term) {
			add(string(slotTier), canonical)
		}
	}
	for _, rule := range semanticGuardRules {
		if rule.property == "runtime_mode" && !semanticGuardCacheObjectRE.MatchString(text) {
			continue
		}
		if rule.property == "plan" && !strings.Contains(text, "套餐") && !strings.Contains(text, "订阅") && !strings.Contains(text, "账号") && !strings.Contains(text, "租户") && !strings.Contains(text, "买") {
			// “第二版配置结构” is a schema version, not a subscription plan.
			continue
		}
		for _, match := range rule.pattern.FindAllStringSubmatch(text, -1) {
			value := strings.TrimSpace(match[1])
			// An interrogative asks for a value; it does not assert one. Keep
			// open questions out of guards without excluding real names such as
			// 何雨晴 merely because they begin with 何.
			if value == "谁" || value == "何人" || strings.HasPrefix(value, "什么") || strings.HasPrefix(value, "哪") {
				continue
			}
			if rule.property == "environment" && value == "线上" {
				value = "生产"
			}
			if rule.property == "vector_storage" {
				// A vector's storage backend is not the cache's process scope.
				// Bind explicit storage relations, without a backend name list.
				value = strings.ToLower(value)
			}
			if rule.property == "runtime_mode" {
				// Selecting the active mode and describing behaviour under a mode
				// are different claims; conditional mentions add no active mode.
				if strings.EqualFold(value, "shadow") || value == "影子" {
					value = "shadow"
				} else {
					value = "enforce"
				}
			}
			if rule.property == "default_state" {
				switch value {
				case "开启", "启用", "打开", "开着":
					value = "on"
				default:
					value = "off"
				}
			}
			add("claim:"+rule.property, value)
		}
	}
	add(semanticQueryTargetClaim, semanticQueryTargets(text))
	add(semanticPolarityClaim, semanticClaimPolarity(negationAssertion(text)))
	add("claim:response_source", semanticGuardResponseSource(text))
	// Bind amounts only inside a clause that actually states a monetary value.
	// Topic-only text such as “退款机制有哪些” creates no monetary claim.
	for _, clause := range strings.FieldsFunc(text, func(r rune) bool { return strings.ContainsRune("，,。；;！？!?\n", r) }) {
		// Writing an unanswered request after a miss is a different policy from
		// excluding sensitive requests. Require an event and a concrete write
		// relation in this clause; anonymous request wording needs no cache noun.
		if semanticGuardCacheMissEventRE.MatchString(clause) && semanticGuardCacheWriteRE.MatchString(clause) {
			add("claim:cache_write_trigger", "miss")
		}
		// Cache locality does not answer a question about its restart lifecycle.
		// Require the object, event and an explicit loss/invalidation effect in
		// the same clause; a bare cache/restart topic creates no extra claim.
		if semanticGuardCacheObjectRE.MatchString(clause) && semanticGuardRestartRE.MatchString(clause) && semanticGuardCacheLossRE.MatchString(clause) {
			add("claim:cache_lifecycle", "restart")
		}
		// A model/field/schema release and an API release can share the same
		// bare version. Bind it to API only when this clause names an API.
		if strings.Contains(clause, "接口") || containsSemanticTerm(strings.ToLower(clause), "api") {
			for _, version := range semanticGuardAPIVersionRE.FindAllString(clause, -1) {
				add("claim:api_version", canonicalVersion(version))
			}
		}
		if containsSemanticTerm(strings.ToLower(clause), "schema") || strings.Contains(clause, "结构") || strings.Contains(clause, "格式") || (strings.Contains(clause, "配置") && strings.Contains(clause, "版本")) {
			for _, version := range semanticGuardAPIVersionRE.FindAllString(clause, -1) {
				add("claim:schema_version", canonicalVersion(version))
			}
		}
		if !semanticGuardAmountRE.MatchString(clause) {
			continue
		}
		for _, role := range []struct {
			name  string
			words []string
		}{
			{"refund", []string{"退款", "退费", "退还"}},
			{"deposit", []string{"押金", "保证金"}},
			{"coupon", []string{"优惠券", "代金券", "抵用券", "礼券"}},
			{"invoice_fee", []string{"发票", "纸票", "工本费"}},
			{"penalty", []string{"违约", "赔偿", "赔付", "赔"}},
			{"overage_price", []string{"超额", "超量"}},
		} {
			for _, cue := range role.words {
				if strings.Contains(clause, cue) {
					add("claim:amount_role", role.name)
					break
				}
			}
		}
	}
	out := make(map[string]string, len(sets))
	for key, values := range sets {
		out[key] = joinSortedSet(values)
	}
	return out
}

// semanticClaimMismatch is a post-hit veto only. It neither drops competing
// candidates nor changes scores/margins, and never accepts a rejected hit.
func semanticClaimMismatch(queryText, entryText string, model ...bool) bool {
	equivalence := len(model) > 0 && model[0]
	// A negative status modifying a subject is not a negative predicate:
	// “未命中的请求会写入” and “未命中的请求不会写入” assert opposites.
	// Recheck transiently so profiles written with the old slots remain safe.
	qAssertion := semanticGuardMissSubjectRE.ReplaceAllString(queryText, "状态主体")
	eAssertion := semanticGuardMissSubjectRE.ReplaceAllString(entryText, "状态主体")
	if (qAssertion != queryText || eAssertion != entryText) && negationValue(strings.ToLower(qAssertion)) != negationValue(strings.ToLower(eAssertion)) {
		return true
	}
	query, entry := semanticGuardSlots(queryText), semanticGuardSlots(entryText)
	if q, e := query[semanticQueryTargetClaim], entry[semanticQueryTargetClaim]; q != e &&
		(!equivalence || (q != "" && e != "")) {
		return true
	}
	if q, e := query[semanticPolarityClaim], entry[semanticPolarityClaim]; !equivalence && q != "" && e != "" && q != e {
		return true
	}
	for key, value := range query {
		if key == semanticPolarityClaim || key == semanticQueryTargetClaim ||
			(!strings.HasPrefix(key, "claim:") && key != string(slotTier)) {
			continue
		}
		other, found := entry[key]
		if !found || value != other {
			return true
		}
	}
	return false
}
