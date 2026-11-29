package cache

// ---------------------------------------------------------------------------
// 答案适用性复核（命中后否决）
//
// 分数够高只说明两句话「像」，不说明缓存里的答案「答的是当前这个问题」。
// 本文件补两条与既有目标一致性校验（semanticTargetMismatch）并列的适用性
// 维度。两条都是**命中后的否决**：不淘汰竞争候选、不改分数与 margin、
// 也不接受任何已被拒绝的命中——语义与 semanticTargetMismatch 完全一致。
//
// 1) 场景维度（semanticScenarioMismatch）
//
//	「当向量库不可用时，第二层共享缓存默认存活时长会变成多少？」问的是
//	**某个状态下的取值**，条目给的是**常规/默认取值**。两条文本相似度很高，
//	但断言的不是同一个事实。旧实现之所以放行，是因为条件从句里的状态
//	没有进入任何槽位：命中前的硬门两侧槽位完全相同（只有 negation=false），
//	命中后的主张范围复核两侧也都是空，于是两条检查都「通过」。
//	现在要求：**问句提出的异常状态必须被条目覆盖**，否则回源。
//
// 2) 答案形态维度（semanticAnswerFormMismatch）
//
//	「……的条目数上限跟它的过期时长是同一个配置项吗？」是非题，期望的答案是
//	「是/否」；条目给的却是一个容量数值。形态不同就是答非所问。
//	现在要求：**取值答案与是非答案不能互换**；陈述型条目（给出一个事实）
//	可以回答任何问句——「退款金额上限是 100 元。」必须能回答
//	「退款上限是 100 元吗？」。
//
// 两条规则都取「宁可回源」的方向：错答是一票否决级问题，少一次命中只损失性能。
// ---------------------------------------------------------------------------

import (
	"regexp"
	"strings"
	"unicode"
)

// semanticPolarMarkers 是把问句判成「是非题」的结构性标记。
//
// 这里只收**句法标记**（助动词/反问结构），不收任何主题词：判据是问句的
// 形态，不是它谈的是什么。主题词一旦进来，就会退化成对具体问句的特判。
var semanticPolarMarkers = []string{
	"是否", "是不是", "能不能", "可不可以", "能否", "可否", "有没有", "对不对", "行不行", "好不好",
}

// semanticFormValueMarkers 是「取值题」的标记：问的是某个值或某份清单。
var semanticFormValueMarkers = []string{
	"多少", "什么", "哪些", "哪个", "多久", "多长", "多大", "多快", "多高", "多远", "何时", "如何", "怎么",
}

// semanticFormFewRE 认「几 + 量词」这种取值问法（「几条」「几分钟」）。
// 单字「几」不作标记：「几乎」不是问数量。
var semanticFormFewRE = regexp.MustCompile(`几[个条项次秒分天小时月层份倍种台家页行轮遍]|[几]分钟`)

// semanticAnswerForm 是问句的**答案形态**。
type semanticAnswerForm int

const (
	// semanticFormStatement 陈述：给出一个事实（条目侧最常见）。
	semanticFormStatement semanticAnswerForm = iota
	// semanticFormValue 取值题：期望一个值或一份清单。
	semanticFormValue
	// semanticFormPolar 是非题：期望「是/否」。
	semanticFormPolar
)

// semanticPolarQuestion 报告问句是不是**是非题**：答案是「是/否」而不是一个取值。
func semanticPolarQuestion(text string) bool {
	lower := strings.ToLower(text)
	for _, marker := range semanticPolarMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	trimmed := strings.TrimRight(strings.TrimSpace(lower), "？?。.!！；;，,")
	for _, particle := range []string{"吗", "嘛", "吧"} {
		if strings.HasSuffix(trimmed, particle) {
			return true
		}
	}
	// English: a leading auxiliary verb makes the sentence a yes/no question.
	if fields := strings.Fields(trimmed); len(fields) > 0 {
		switch fields[0] {
		case "is", "are", "was", "were", "am", "do", "does", "did",
			"can", "could", "should", "shall", "will", "would", "has", "have", "had":
			return true
		}
	}
	return false
}

// semanticQuestionForm 判定问句的答案形态。
//
// 判据全是**句法**层面的：反问标记与疑问助词（是非题）、疑问词（取值题），
// 都没有任何主题词。形态只描述「期望什么形状的答案」，不描述谈的是什么。
func semanticQuestionForm(text string) semanticAnswerForm {
	lower := strings.ToLower(strings.TrimSpace(text))
	core := semanticStripConfirmationTail(lower)
	confirmed := core != lower
	lower = core
	polar := semanticPolarQuestion(lower)
	// A leading question about the ability to respond can embed a value
	// question. Its polite matrix clause does not set the answer type.
	start := strings.TrimLeft(strings.TrimPrefix(lower, "请问"), " ，,：:")
	leadingAux := strings.HasPrefix(start, "能否") || strings.HasPrefix(start, "能不能") ||
		strings.HasPrefix(start, "可否") || strings.HasPrefix(start, "可不可以") ||
		strings.HasPrefix(start, "是否可以") || strings.HasPrefix(start, "是否能")
	if polar && !leadingAux {
		return semanticFormPolar
	}
	for _, marker := range semanticFormValueMarkers {
		if strings.Contains(lower, marker) {
			return semanticFormValue
		}
	}
	// An inline rendering unit can be stated in a context clause without
	// asking a value question. Keep the grammatical form detector independent.
	if semanticFormFewRE.MatchString(lower) || semanticRequestedUnits(lower, false) != "" {
		return semanticFormValue
	}
	if polar || confirmed {
		return semanticFormPolar
	}
	return semanticFormStatement
}

// semanticFormCompatible 报告「问句的期望答案形态」与「条目给出的答案形态」
// 是否兼容。
//
//   - 陈述可以回答任何问句：条目给的是事实，而事实既能回答取值题，
//     也能回答是非题（「退款上限是 100 元吗？」对「退款金额上限是 100 元。」）。
//   - 取值答案与是非答案**不能互换**：问「多少」给「是/否」，或问
//     「是不是同一个配置项」给一个容量数值，都是答非所问。
func semanticFormCompatible(query, entry semanticAnswerForm) bool {
	if query == semanticFormStatement || entry == semanticFormStatement {
		return true
	}
	return query == entry
}

// semanticAnswerFormMismatch 报告问句与条目的**答案形态**是否不兼容。
//
// 形态只取自**问句**本身：条目里可能附带了答案正文，而正文里出现问句形态
// 并不改变这条记录回答的是哪一类问题。
func semanticAnswerFormMismatch(q, entry semanticEntry) bool {
	return !semanticFormCompatible(semanticQuestionForm(q.Question), semanticQuestionForm(entry.Question))
}

// semanticClauseSplit 把文本切成子句：标点与换行是子句边界。
//
// 「。」这类句末标点会切句，但「.」不切——英文句子与形如 cache.l2.ttl_seconds
// 的标识符里都有它。
func semanticClauseSplit(text string) []string {
	var out []string
	var b strings.Builder
	for _, r := range text {
		switch r {
		case '，', ',', '。', '；', ';', '：', ':', '！', '!', '？', '?', '\n', '\r', '、':
			if b.Len() > 0 {
				out = append(out, b.String())
				b.Reset()
			}
		default:
			b.WriteRune(r)
		}
	}
	if b.Len() > 0 {
		out = append(out, b.String())
	}
	return out
}

// semanticClauseCondition 返回子句里的**条件从句**：条件标记之前的部分；
// 没有条件标记则返回空串。
//
// 只取子句里的第一个标记：条件从句是「在这个前提下」的那一段，取后面的
// 标记会把断言内容一起吞进来（条目侧往往是「问句 + 答案正文」两段文本，
// 跨句取边界会把上一句的断言当成条件）。
//
// 时间词窗口按**字符**取，复用 semanticTimeWordBefore / semanticTimeWordAfter
// ——与 negationAssertion 同一套口径（该函数原先按字节切窗，两张时间词表
// 从未生效，已于 2026-10-30 修正）。
func semanticClauseCondition(clause string) string {
	for _, loc := range slotAssertionBoundaryRE.FindAllStringIndex(clause, -1) {
		match := clause[loc[0]:loc[1]]
		if match == "时" {
			if _, skip := slotTimeWordBefore[semanticTimeWordBefore(clause, loc[0], match)]; skip {
				continue
			}
			if _, skip := slotTimeWordAfter[semanticTimeWordAfter(clause, loc[1], match)]; skip {
				continue
			}
		}
		cut := len([]rune(clause[:loc[0]]))
		if cut <= 0 {
			return ""
		}
		return strings.TrimSpace(string([]rune(clause)[:cut]))
	}
	return ""
}

// semanticFailureState 报告条件从句是否描述了一个**异常/失效状态**。
//
// 判据是条件从句里出现否定字：不/无/未/非/没/否。复用既有的否定识别
// （含「是否/非常/不但/不仅/未来…」等不表否定的例外），不另立词表。
func semanticFailureState(clause string) bool {
	if clause == "" {
		return false
	}
	lower := strings.ToLower(clause)
	return slotNegationEN.MatchString(lower) || negationCN(lower)
}

// semanticConditionKey 把条件从句归一成语义比较用的键：去掉连接词、指示词、
// 标点与空白。两侧键相同才认为「同一个场景」。
func semanticConditionKey(clause string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(clause) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	s := b.String()
	for _, prefix := range []string{"当", "在", "如果", "若", "假如", "假设", "一旦", "由于", "因为", "对于", "关于", "按照", "遇到"} {
		for strings.HasPrefix(s, prefix) && len([]rune(s)) > len([]rune(prefix))+1 {
			s = strings.TrimPrefix(s, prefix)
		}
	}
	for _, filler := range []string{"那种", "这种", "的"} {
		s = strings.ReplaceAll(s, filler, "")
	}
	return s
}

// semanticFailureConditionKeys 返回文本里所有「异常状态条件从句」的归一键。
//
// 只收**异常/失效状态**：常规触发条件（「触发打分时」）与默认态（「默认情况下」）
// 不在这里——它们是语境，不是会改变取值的前提。
func semanticFailureConditionKeys(text string) []string {
	var out []string
	for _, clause := range semanticClauseSplit(semanticStripConfirmationTail(text)) {
		condition := semanticClauseCondition(clause)
		if condition == "" || !semanticFailureState(condition) {
			continue
		}
		key := semanticConditionKey(condition)
		if key == "" {
			continue
		}
		out = append(out, key)
	}
	return out
}

// semanticScenarioMismatch 报告问句的场景是否落在条目覆盖范围之外。
//
// 口径（只取「宁可回源」的方向）：
//   - 问句没有提出异常状态 → 放行。条件从句是**语境**而不是主张，
//     「所有实例都不可用时允许降级到轮询」这类条目仍然可以回答泛问。
//   - 问句提出了异常状态、条目没有 → 拒绝。条目给的是常规取值，
//     回答不了「在该状态下会变成多少」。
//   - 两侧都提出了异常状态 → 必须能确认是同一个场景，否则拒绝。
func semanticScenarioMismatch(q, entry semanticEntry) bool {
	queryKeys := semanticFailureConditionKeys(q.Question)
	if len(queryKeys) == 0 {
		return false
	}
	entryKeys := semanticFailureConditionKeys(entry.Question + "\n" + entry.Evidence)
	if len(entryKeys) == 0 {
		return true
	}
	for _, key := range queryKeys {
		covered := false
		for _, entryKey := range entryKeys {
			if entryKey == key {
				covered = true
				break
			}
		}
		if !covered {
			return true
		}
	}
	return false
}
