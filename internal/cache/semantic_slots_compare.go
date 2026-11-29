// 模块边界声明
// 职责 否定、槽位冲突与请求目标一致性。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"maas-smart-gateway/internal/cache/guardpolicy"
	"sort"
	"strings"
	"unicode/utf8"
)

func semanticNegatedPredicateMismatch(a, b string) bool {
	return semanticPredicateMismatch(a, b, true)
}

// Reranked lookups may align explicit aliases of the same negative action.
// The cosine-only path requires the original predicate after courtesy removal.
func semanticPredicateMismatch(a, b string, reranked bool) bool {
	left := semanticPredicateCore(strings.ToLower(semanticSafetyQuestion(a)))
	right := semanticPredicateCore(strings.ToLower(semanticSafetyQuestion(b)))
	if reranked {
		left, right = semanticCanonicalNegation(left), semanticCanonicalNegation(right)
	}
	if left == right {
		return false
	}
	literalLeft, literalRight := semanticPolarityPredicateText(left), semanticPolarityPredicateText(right)
	mismatch := semanticLegacyNegationValue(literalLeft) == "true" || semanticLegacyNegationValue(literalRight) == "true" ||
		semanticWordNegatedPredicates(literalLeft) != semanticWordNegatedPredicates(literalRight)
	if !mismatch || !reranked {
		return mismatch
	}
	left, right = semanticPermissionDenialRE.ReplaceAllString(left, "禁止被"), semanticPermissionDenialRE.ReplaceAllString(right, "禁止被")
	if left == right {
		return false
	}
	leftAssertion, rightAssertion := negationAssertion(left), negationAssertion(right)
	if leftAssertion == left || rightAssertion == right ||
		strings.TrimLeft(leftAssertion, " ，,：:") != strings.TrimLeft(rightAssertion, " ，,：:") {
		return true
	}
	leftCondition := strings.TrimSuffix(left, leftAssertion)
	rightCondition := strings.TrimSuffix(right, rightAssertion)
	return !semanticFailureState(leftCondition) || semanticConditionKey(leftCondition) != semanticConditionKey(rightCondition)
}

// A negative operation used as the name of a field (e.g. 停用时间) is not
// an asserted negative predicate. Keep the term in the explicit claim parser.
func semanticPolarityPredicateText(text string) string {
	text = semanticWithoutPolarityQuestions(text)
	if !strings.ContainsAny(text, "禁停关拒拦屏排取") {
		return text
	}
	return semanticPolarityNominalRE.ReplaceAllString(text, "${1}")
}

func negationValue(lower string) string {
	assertion := semanticPolarityPredicateText(negationAssertion(semanticStripConfirmationTail(lower)))
	if semanticNegativePolarityRE.MatchString(assertion) {
		return "true"
	}
	return semanticLegacyNegationValue(assertion)
}

func semanticLegacyNegationValue(text string) string {
	if slotNegationEN.MatchString(text) || negationCN(text) {
		return "true"
	}
	return "false"
}

// negationAssertion 截出「被主张的内容」：条件从句（…时 / …的话 / …的情况下）
// 之后的才是断言。没有这一步，「所有实例都不可用时不允许降级」与
// 「所有实例都不可用时允许降级」会得到同一个布尔值——前者的两个否定分处条件与
// 断言，后者的否定只在条件里。
//
// 「时」是不是条件从句标记，要看它前一个字或后一个字是不是时间词
// （超时 / 时间 / 时长 / 同时 / 小时 / 时候 …）。窗口按**字符**取：
// 旧实现按字节切窗（text[loc[0]-1:loc[1]] 与 text[loc[0]:loc[1]+1]），
// 多字节汉字下切在字符中间，得到 4 字节的非法片段，永远匹配不上词表里的
// 双字键——两张时间词表因此**从未生效**，每个「时」都被当成了条件从句标记，
// 断言被截断后，落在前半段的否定词会被漏判（实测「不支持超时降级」被当成
// 非否定句）。
func negationAssertion(text string) string {
	boundary := 0
	for _, loc := range slotAssertionBoundaryRE.FindAllStringIndex(text, -1) {
		match := text[loc[0]:loc[1]]
		if match == "时" {
			if _, skip := slotTimeWordBefore[semanticTimeWordBefore(text, loc[0], match)]; skip {
				continue
			}
			if _, skip := slotTimeWordAfter[semanticTimeWordAfter(text, loc[1], match)]; skip {
				continue
			}
		}
		if loc[1] > boundary {
			boundary = loc[1]
		}
	}
	if boundary == 0 {
		return text
	}
	if rest := strings.TrimSpace(text[boundary:]); len([]rune(rest)) >= 2 {
		return rest
	}
	return text
}

// semanticTimeWordBefore 返回「时」前一个**字符**与「时」组成的双字窗口。
// at 是「时」的起始字节偏移；前一个字符不存在时返回空串（此时不匹配任何词）。
func semanticTimeWordBefore(text string, at int, match string) string {
	if at <= 0 {
		return ""
	}
	prev, size := utf8.DecodeLastRuneInString(text[:at])
	if size == 0 || prev == utf8.RuneError {
		return ""
	}
	return string(prev) + match
}

// semanticTimeWordAfter 返回「时」与后一个**字符**组成的双字窗口。
// end 是「时」之后的字节偏移；后一个字符不存在时返回空串。
func semanticTimeWordAfter(text string, end int, match string) string {
	if end >= len(text) {
		return ""
	}
	next, size := utf8.DecodeRuneInString(text[end:])
	if size == 0 || next == utf8.RuneError {
		return ""
	}
	return match + string(next)
}

func negationCN(text string) bool {
	for _, loc := range slotNegationCNChar.FindAllStringIndex(text, -1) {
		next := runeAt(text, loc[1])
		if next == 0 {
			return true
		}
		negator := string(runeAt(text, loc[0]))
		prev := runeAtBefore(text, loc[0])
		// A-不-A and 有-没-有 ask for polarity. Continue scanning for
		// negation in the proposition, such as 是否不允许 or 能不能不执行.
		if next == prev && (negator == "不" && strings.ContainsRune("是会能可要该对行好", next) ||
			negator == "没" && next == '有') {
			continue
		}
		// 否定字后紧跟这些字时不含否定语义（非常、不但、不仅、是否、未来…）。
		//
		// 词表里的「是否」以「是」开头，而扫描命中的是「否」，所以只查
		// negator+next（「否健」）永远匹配不到它——这条曾经是死代码，
		// 于是「检查网关是否健康用 /healthz 吗？」被判成否定，与它自己的
		// 肯定式种子产生了假冲突。两个方向的窗口都要查。
		if _, skip := slotNegationCNSkip[negator+string(next)]; skip {
			continue
		}
		if _, skip := slotNegationCNSkip[string(prev)+negator]; skip {
			continue
		}
		return true
	}
	return false
}

func runeAtBefore(text string, byteIndex int) rune {
	if byteIndex <= 0 || byteIndex > len(text) {
		return 0
	}
	r, _ := utf8.DecodeLastRuneInString(text[:byteIndex])
	return r
}

func runeAt(text string, byteIndex int) rune {
	if byteIndex < 0 || byteIndex >= len(text) {
		return 0
	}
	r, _ := utf8.DecodeRuneInString(text[byteIndex:])
	return r
}

func joinSortedSet(set map[string]struct{}) string {
	values := make([]string, 0, len(set))
	for v := range set {
		values = append(values, v)
	}
	sort.Strings(values)
	return strings.Join(values, "|")
}

// slotConflict 是 L3 的第一道硬门。返回 true 表示必须回源：
// 同类型槽位值不同、一侧有关键取值另一侧没有、单位不同、否定极性不同。
//
// 判定口径按 semanticSlotRules 分两类：关键取值（oneSided）一侧缺失即冲突；
// 语境修饰只有两侧都出现且不一致才冲突。这个区分是必须的——「跨副本那一层的
// 存活时间是 1800 秒吗？」省略了 L2，但它是真改写；而「L1 缓存 TTL 是 1800 秒」
// 是必须回源的硬负样本，两者的差别只在层级取值是否被写出来。
func slotConflict(a, b map[string]string) bool {
	return semanticSlotMismatch(a, b) != semanticSlotMatch
}

// semanticSlotMatch / …Conflict 是槽位比较的三种结果。分开计数是刻意的：
// 取值不同、一侧缺失、极性相反指向三种完全不同的处置（改语料 / 调口径 / 改否定识别）。
const (
	semanticSlotMatch = iota
	semanticSlotValueConflict
	semanticSlotMissing
	semanticSlotNegationConflict
)

// semanticSlotMismatch 是 slotConflict 的原因版。否定优先于其余槽位——极性相反时
// 报「取值不同」会误导排查方向。
func semanticSlotMismatch(a, b map[string]string, model ...bool) int {
	if len(model) > 0 && model[0] {
		return semanticEquivalenceSlotMismatch(a, b)
	}
	if a[string(slotNegation)] != b[string(slotNegation)] {
		return semanticSlotNegationConflict
	}
	if a[string(slotTaskRelation)] == "?" || b[string(slotTaskRelation)] == "?" {
		return semanticSlotMissing
	}
	if strings.ContainsRune(a[string(slotCacheLayer)], '?') || strings.ContainsRune(b[string(slotCacheLayer)], '?') {
		return semanticSlotMissing
	}
	if mismatch := semanticSlotFactMismatch(a, b); mismatch != semanticSlotMatch {
		return mismatch
	}
	for _, rule := range semanticSlotRules {
		av, aok := a[string(rule.kind)]
		bv, bok := b[string(rule.kind)]
		switch {
		case !aok && !bok:
			continue
		case aok != bok:
			if rule.oneSided || (rule.oneSidedQuery && aok) {
				return semanticSlotMissing
			}
		case av != bv:
			return semanticSlotValueConflict
		}
	}
	return semanticSlotMatch
}

// semanticTargetConsistencyRules 列出「主张范围」性质的槽位：它们参与命中前的
// 候选筛选时是**方向性**的（一侧缺失不拦，否则真改写会被打光），但**回放答案**
// 是比「提出候选」更强的动作——一条只主张了「只放行少量」的答案不能回答一个
// 泛问，一条主张了「完整」的答案也不能回答一个没有写清范围的提问。
//
// 这就是命中后的目标一致性校验：分数够高只说明「像」，不说明「答的是同一件事」。
// 实测量化：`tst-neg-halfopen-limited-traffic-p2`（「半开阶段不会把流量全放过
// 吧？」）的槽位是 `negation=true`，与它自己的种子（`only|some`）因极性被判冲突
// 后，Top-1 落到一条主题完全无关的条目「流式响应不会被完整缓存下来」（`complete`）
// 上；两者语义余弦 0.6388、重排 sigmoid 0.6243，双双越过绝对门，于是回放了一个
// 别的问题的答案。加上本校验后该候选被拒。代价是同一形状的真改写也会回源（「熔断
// 半开时会限制试探请求的数量吗？」对同一条 `only|some` 种子），这是刻意选的保守
// 方向：错答是一票否决，少一次命中只损失性能。
//
// cache_layer 刻意**不**在此列：真改写经常整词省略层级（「跨副本那一层…」），
// 对称比较会把它们全部打回源，而 cache_layer 的方向性规则已经覆盖了错答风险。
//
// slotTarget 是 2026-09-25 加入的**第二个**成员，加它的依据是实测而不是直觉：
// 40 条「只差一个名词性目标词」的硬负样本（「这个主题的主要步骤有哪些」对
// 「这个主题的主要风险有哪些」）在命中前的硬门里没有任何冲突——词表命中率
// 20/21 有效泄漏（95.2%），因为**普通名词此前根本不产出任何槽位**。把它加进
// 命中前硬门的代价是成对真改写会大面积回源（主题词只出现在一侧是常态），
// 所以只落在这里：分数够高、词也像，仍然要复核「问的是不是同一面」。
var semanticTargetConsistencyRules = []semanticSlotKind{slotQuantifier, slotTarget}

// semanticTargetMismatch 是命中后的目标一致性校验。与槽位硬门不同，它按**对称**
// 口径比较 semanticTargetConsistencyRules：任一侧写了、另一侧没写、或两侧写得
// 不一样，都算「返回的答案不是回答这个问题的」。
//
// 比较的是**被主张的部分**的量词，不是整句的量词。条件从句里的量词不是主张：
// 「**所有**实例都不可用**时**允许降级到轮询」主张的是「允许降级」，`所有` 只是
// 条件的范围；把它算进主张范围，会让「降级机制允许回落到轮询吗？」这类真改写
// 被误拦。所以这里复用 `negationAssertion` 先截出断言部分再取量词。
// （存储里的 `Slots` 不做这个截断——它同时服务命中前的硬门，改它会改变候选集合并
// 需要重建索引；本校验是命中后独立算的一次更窄的复核。）
func semanticTargetMismatch(q, entry semanticEntry, model ...bool) bool {
	return semanticTargetMismatchWith(q, entry, SemanticOptions{Reranker: SemanticServiceOptions{
		Equivalence: len(model) > 0 && model[0],
	}})
}

func semanticTargetMismatchWith(q, entry semanticEntry, options SemanticOptions) bool {
	q.disableTaskAST, entry.disableTaskAST = options.DisableTaskAST, options.DisableTaskAST
	equivalence := options.Reranker.Equivalence
	if equivalence && (q.Evidence != entry.Evidence || q.Session != entry.Session) {
		return true
	}
	if options.GuardMode == guardpolicy.ModelOnly {
		return false
	}
	if equivalence && (semanticComparisonConflict(q.Question, entry.Question) ||
		semanticExplicitPolarityConflict(q.Question, entry.Question) ||
		options.constraintConflict(q.Question, entry.Question)) {
		return true
	}
	if semanticUnsupportedCacheLevel(q.Question) || semanticUnsupportedCacheLevel(entry.Question) {
		return true
	}
	querySlots, entrySlots := semanticEntryQuestionFactSlots(q), semanticEntryQuestionFactSlots(entry)
	if equivalence && semanticEquivalenceSlotMismatch(querySlots, entrySlots) != semanticSlotMatch {
		return true
	}
	if reason := semanticSlotFactMismatch(querySlots, entrySlots); !equivalence && reason != semanticSlotMatch {
		return true
	}
	queryTask, queryClosed := semanticClosedTaskProjection(q)
	entryTask, entryClosed := semanticClosedTaskProjection(entry)
	queryStructured := queryClosed && queryTask.Structured != nil
	entryStructured := entryClosed && entryTask.Structured != nil
	if queryStructured || entryStructured {
		// Complete typed tasks already bind their request, claim scope, all
		// conditions and renderer independently. A lexical target reparsing of
		// format branches would mistake output text for an additional claim.
		return !queryStructured || !entryStructured || queryTask.Structured.Relation != entryTask.Structured.Relation
	}
	if !equivalence && semanticComparisonConflict(q.Question, entry.Question) {
		return true
	}
	querySummary, queryIsSummary := semanticSummaryRequest(q.Question)
	entrySummary, entryIsSummary := semanticSummaryRequest(entry.Question)
	if queryIsSummary != entryIsSummary {
		return true
	}
	if queryIsSummary && entryIsSummary {
		if querySummary.topic != entrySummary.topic || querySummary.count != entrySummary.count || querySummary.ordinal != entrySummary.ordinal || (!querySummary.maximum && entrySummary.maximum) {
			return true
		}
	}
	if equivalence {
		// Scope and explicitly typed tasks are checked above. The model
		// adjudicates inferred target words and one-sided phrasing.
		return false
	}
	if semanticClaimMismatch(q.Question, entry.Question) {
		return true
	}
	queryClaims := claimScopeSlots(q)
	entryClaims := claimScopeSlots(entry)
	for _, kind := range semanticTargetConsistencyRules {
		left, right := queryClaims[string(kind)], entryClaims[string(kind)]
		if left != right {
			return true
		}
	}
	// 场景维度与答案形态维度：见 semantic_applicability.go。两条都是命中后
	// 否决，同样不淘汰竞争候选、不改分数与 margin。
	if semanticScenarioMismatch(q, entry) {
		return true
	}
	if semanticAnswerFormMismatch(q, entry) {
		return true
	}
	return false
}

// claimScopeValue 是某个条目在**断言部分**的槽位取值。
func claimScopeValue(e semanticEntry, kind semanticSlotKind) string {
	if kind != slotQuantifier && kind != slotTarget {
		return extractSlots(negationAssertion(semanticSafetyQuestion(e.Question) + "\n" + e.Evidence))[string(kind)]
	}
	return claimScopeSlots(e)[string(kind)]
}

func claimScopeSlots(e semanticEntry) map[string]string {
	text := strings.ToLower(negationAssertion(semanticSafetyQuestion(semanticTaskQuantifierQuestion(e)) + "\n" + e.Evidence))
	sets := map[semanticSlotKind]map[string]struct{}{}
	extractSemanticClaimSlots(text, func(kind semanticSlotKind, value string) {
		if value == "" {
			return
		}
		if sets[kind] == nil {
			sets[kind] = map[string]struct{}{}
		}
		sets[kind][value] = struct{}{}
	})
	out := make(map[string]string, len(sets))
	for kind, values := range sets {
		out[string(kind)] = joinSortedSet(values)
	}
	applySemanticClosedTaskClaims(e, out)
	return out
}

// Reuse target parsing only inside one lookup and only for identical current
// question/evidence bytes. Answers, scores, fences and expiry are never memoized.
type semanticTargetMemo struct {
	query   semanticEntry
	options SemanticOptions
	results map[[4]string]bool
}

func (m *semanticTargetMemo) mismatch(entry semanticEntry) bool {
	contextProof := "unproved"
	if entry.taskContextFree {
		contextProof = "free"
	}
	key := [4]string{entry.Question, entry.Evidence, entry.Session, contextProof}
	if value, ok := m.results[key]; ok {
		return value
	}
	value := semanticTargetMismatchWith(m.query, entry, m.options)
	if m.results == nil {
		m.results = make(map[[4]string]bool)
	}
	m.results[key] = value
	return value
}
