package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"regexp"
	"strings"
)

// semanticQuestionFact is a requested subject/property relationship, not a bag
// of topic words. Unsupported or multiple requested facts fail closed.
type semanticQuestionFact struct {
	Subject, Property, Layer string
	Ambiguous                bool
}

type semanticFactClause struct {
	text        string
	coordinated bool
}

var (
	semanticFactClauseRE      = regexp.MustCompile(`[?？，,。；;\n]|(以及|并且|同时|另外|此外)`)
	semanticFactCountRE       = regexp.MustCompile(`(?i)多少|几(?:个|条|项|篇|维|个?分量)|how many`)
	semanticFactVectorRE      = regexp.MustCompile(`(?i)向量|嵌入|\b(?:vector|vectors|embedding|embeddings)\b`)
	semanticFactCollectionRE  = regexp.MustCompile(`(?i)集合|\b(?:collection|collections)\b`)
	semanticFactScoringRE     = regexp.MustCompile(`打分|排序|评分`)
	semanticFactPerCallRE     = regexp.MustCompile(`每次|单次|一次|每批|单批|一批|每轮|单轮|一轮|重排调用|per call|per request`)
	semanticFactCacheLayerRE  = regexp.MustCompile(`(?:跨副本|跨实例|进程内|本地内存)(?:的)?(?:那|这)?一?层`)
	semanticFactConfirmRE     = regexp.MustCompile(`^(?:` + semanticConfirmationTail + `)[\p{Z}\s。.!！?？]*$`)
	semanticChineseByteUnitRE = regexp.MustCompile(`[千兆吉太]字节`)
	semanticFactByteValueRE   = regexp.MustCompile(`(?i)(?:[0-9]+(?:\.[0-9]+)?|[零〇一二两三四五六七八九十百千万亿]+)\s*(?:[kmgt]b\b|bytes?\b|[千兆吉太]?字节)`)
	semanticFactCourtesyRE    = regexp.MustCompile(`^(?:(?:请|烦请|麻烦|辛苦)(?:你|您)?(?:予以|提供|帮忙)?(?:解释|说明|解答)(?:一下)?|(?:谢谢|感谢|多谢)(?:你|您)?(?:的)?(?:帮助|解释|说明)?)[?？!！\s]*$`)
	semanticAdditionalAskRE   = regexp.MustCompile(`(?i)^(?:[另还再并](?:请|烦请|麻烦|劳驾)|(?:please\s+)?(?:also|additionally)\b)`)
	semanticFactRerankerRE    = regexp.MustCompile(`(?i)重排|\b(?:rerank|reranker|reranking)\b`)
	semanticFactDimensionRE   = regexp.MustCompile(`(?i)维数|维度|多少维|几维|坐标分量|坐标个数|坐标数量|数值分量|多少(?:个)?坐标|几个坐标|\b(?:dimension|dimensions|dimensionality|dims)\b|(?:向量|嵌入)(?:的)?长度.*配置|配置.*(?:向量|嵌入)(?:的)?长度`)
	semanticFactOtherVectorRE = regexp.MustCompile(`(?i)范数|模长|欧氏|精度|数据类型|\b(?:norm|euclidean|magnitude|dtype|precision)\b`)
	semanticFactRowRE         = regexp.MustCompile(`(?i)条目|记录|键值对|缓存项|键|\b(?:entry|entries|record|records|key|keys)\b`)
	semanticFactRowAskRE      = regexp.MustCompile(`(?i)(?:多少|几)(?:个|条|项)?\s*(?:缓存|数据)?(?:条目|记录|键值对|缓存项|键)|(?:条目|记录|键值对|缓存项|键)(?:数|数量|容量|上限)|(?:条目|记录|缓存项|键)(?:最多)?有(?:多少|几)(?:个|条|项)|how many\s+(?:entries|records|keys)`)
	semanticFactCandidateRE   = regexp.MustCompile(`(?i)候选|\b(?:candidate|candidates)\b`)
	semanticFactInputRE       = regexp.MustCompile(`(?i)输入|送入|送给|送往|提交|带上|所带|接收|处理|参加|参与|考虑|传入|传给|发送|携带|放入|包含|\b(?:input|receive|accept)\b`)
	semanticFactLimitRE       = regexp.MustCompile(`(?i)上限|最多|最大|允许保留|能装|装下|容纳|能保存|能存|能放|可放|能占|容量|\b(?:max|maximum|limit|capacity)\b`)
	semanticFactLifetimeRE    = regexp.MustCompile(`(?i)有效期|有效时间|有效时长|失效窗口|过期窗口|过期时间|过期时长|存活时长|存活时间|生存时间|生存时长|保留时长|保留时间|留存时长|留存时间|留存周期|保存时长|失效时间|\bttl\b`)
	semanticFactTimeAskRE     = regexp.MustCompile(`多久|多长时间|多少时间|什么时候|何时|几秒|几分钟|几小时|几天|how long`)
	semanticFactRetainRE      = regexp.MustCompile(`保留|保存|存活|存放|存在|有效|到期|过期|失效|清掉|清理|清除|删除|淘汰`)
)

type semanticFactSubjects struct {
	cache, vector, collection, reranker, scoring bool
}

func semanticFactSubjectsIn(text string) semanticFactSubjects {
	return semanticFactSubjects{
		cache:      semanticGuardCacheObjectRE.MatchString(text) || semanticFactCacheLayerRE.MatchString(text),
		vector:     semanticFactVectorRE.MatchString(text),
		collection: semanticFactCollectionRE.MatchString(text),
		reranker:   semanticFactRerankerRE.MatchString(text),
		scoring:    semanticFactScoringRE.MatchString(text),
	}
}

func (s semanticFactSubjects) any() bool {
	return s.cache || s.vector || s.collection || s.reranker || s.scoring
}

func semanticFactRequested(text string) bool {
	return semanticQuestionForm(text) != semanticFormStatement || strings.ContainsAny(text, "?？") ||
		semanticFactCountRE.MatchString(text) || strings.Contains(text, "哪种") || strings.Contains(text, "哪一种") ||
		strings.Contains(text, "how long") || strings.Contains(text, "what is")
}

// Preserve question marks and remember conjunctions that signal an additional request.
func semanticFactClauses(text string) []semanticFactClause {
	var clauses []semanticFactClause
	start, coordinated := 0, false
	for _, boundary := range semanticFactClauseRE.FindAllStringSubmatchIndex(text, -1) {
		end := boundary[0]
		if mark := text[end:boundary[1]]; mark == "?" || mark == "？" {
			end = boundary[1]
		}
		if part := strings.TrimSpace(text[start:end]); part != "" {
			clauses = append(clauses, semanticFactClause{text: part, coordinated: coordinated})
			coordinated = false
		}
		coordinated = coordinated || boundary[2] >= 0
		start = boundary[1]
	}
	if part := strings.TrimSpace(text[start:]); part != "" {
		clauses = append(clauses, semanticFactClause{text: part, coordinated: coordinated})
	}
	return clauses
}

// Reuse the existing unit reader/canonical table; a generic how-many cue is
// never itself a fact or evidence of the requested subject.
func semanticFactQuestionUnit(text string) string {
	for _, loc := range semanticFactCountRE.FindAllStringIndex(text, -1) {
		if unit := unitAfter(text, loc[1]); unit != "" {
			return unit
		}
	}
	return ""
}

func semanticIsByteUnit(unit string) bool {
	return unit == "字节" || unit == "byte" || unit == "kb" || unit == "mb" || unit == "gb" || unit == "tb"
}

func semanticQuestionFactFrom(text string) semanticQuestionFact {
	lower := strings.ToLower(semanticSafetyQuestion(text))
	if strings.Contains(lower, "分别") {
		return semanticQuestionFact{Ambiguous: true}
	}
	var result semanticQuestionFact
	uncoveredRequest := false
	context := ""
	clauses := semanticFactClauses(lower)
	for i, clause := range clauses {
		part := clause.text
		if semanticFactCourtesyRE.MatchString(part) || semanticUnitDeclarationRE.MatchString(part) {
			continue
		}
		if semanticFactConfirmRE.MatchString(part) && context != "" {
			part = context + "，" + part
		}
		direct := semanticFactSubjectsIn(part)
		// Only an adjacent unit declaration can qualify a value directive.
		// An inline unit belongs to its own question and cannot activate another clause.
		declaredUnit := ""
		if i+1 < len(clauses) {
			declaredUnit = semanticDeclaredUnit(clauses[i+1].text)
		}
		if !semanticFactRequested(part) && !(declaredUnit != "" && semanticValueDirectiveRE.MatchString(part)) {
			// A directive can render the preceding answer. Treat it as an
			// additional request only if it has a subject or an additive cue.
			if semanticAdditionalAskRE.MatchString(part) || ((direct.any() || clause.coordinated) && semanticValueDirectiveRE.MatchString(part)) {
				uncoveredRequest = true
			} else if direct.any() {
				context = part
			}
			continue
		}
		subjects := direct
		if !subjects.any() {
			subjects = semanticFactSubjectsIn(context)
		}
		unit := semanticFactQuestionUnit(part)
		requestedUnit := semanticRequestedUnit(part)
		if requestedUnit == "" {
			requestedUnit = declaredUnit
		}
		lifetime := semanticFactLifetimeRE.MatchString(part) ||
			((semanticDurationUnit(requestedUnit) || semanticFactTimeAskRE.MatchString(part)) && semanticFactRetainRE.MatchString(part))
		dimension := semanticFactDimensionRE.MatchString(part) || unit == semanticUnitTerms["dimension"]
		count := semanticFactCountRE.MatchString(part) || strings.Contains(part, "数量") ||
			strings.Contains(part, "条目数") || strings.Contains(part, "记录数") || strings.Contains(part, "上限")
		limit := semanticFactLimitRE.MatchString(part)
		var facts []semanticQuestionFact
		if subjects.vector && semanticFactOtherVectorRE.MatchString(part) {
			return semanticQuestionFact{Ambiguous: true}
		}
		if dimension && subjects.vector && (subjects.reranker || subjects.scoring) {
			return semanticQuestionFact{Ambiguous: true}
		}
		if dimension && subjects.vector {
			facts = append(facts, semanticQuestionFact{Subject: "embedding_vector", Property: "dimension"})
		}
		if lifetime && subjects.cache {
			facts = append(facts, semanticQuestionFact{Subject: "cache", Property: "lifetime"})
		}
		if semanticFactRowAskRE.MatchString(part) {
			property := "entry_count"
			if limit {
				property = "entry_capacity"
			}
			if subjects.cache && subjects.collection {
				return semanticQuestionFact{Ambiguous: true}
			}
			if subjects.cache {
				facts = append(facts, semanticQuestionFact{Subject: "cache", Property: property})
			} else if subjects.collection {
				facts = append(facts, semanticQuestionFact{Subject: "vector_collection", Property: property})
			}
		}
		assertedBytes := semanticQuestionForm(part) == semanticFormPolar && semanticFactByteValueRE.MatchString(part)
		if limit && subjects.cache && (assertedBytes || count && (semanticIsByteUnit(unit) || semanticIsByteUnit(requestedUnit))) {
			facts = append(facts, semanticQuestionFact{Subject: "cache", Property: "byte_capacity"})
		}
		// An explicit reranker per-call candidate-limit noun phrase also
		// denotes its input bound without requiring a redundant input verb.
		// Output/selected candidates remain unsupported by this relation.
		inputBound := subjects.reranker && semanticFactPerCallRE.MatchString(part) && limit &&
			!strings.Contains(part, "输出") && !strings.Contains(part, "返回") &&
			!strings.Contains(part, "选出") && !strings.Contains(part, "筛选")
		// A scoring alias needs candidate processing and per-call scope; a
		// lone scoring/ranking word never establishes a reranker subject.
		candidateInput := semanticFactCandidateRE.MatchString(part) &&
			!strings.Contains(part, "输出") && !strings.Contains(part, "返回") &&
			!strings.Contains(part, "选出") && !strings.Contains(part, "筛选") &&
			(semanticFactInputRE.MatchString(part) || inputBound ||
				(subjects.scoring && semanticFactPerCallRE.MatchString(part) && strings.Contains(part, "看到")))
		rerankerInput := subjects.reranker ||
			(subjects.scoring && semanticFactPerCallRE.MatchString(part))
		if count && rerankerInput && candidateInput {
			property := "input_candidate_count"
			if limit {
				property = "input_candidate_limit"
			}
			facts = append(facts, semanticQuestionFact{Subject: "reranker", Property: property})
		}
		if len(facts) == 0 && count && subjects.collection && subjects.vector && !dimension && !semanticFactRowRE.MatchString(part) {
			property := "vector_count"
			if limit {
				property = "vector_capacity"
			}
			facts = append(facts, semanticQuestionFact{Subject: "vector_collection", Property: property})
		}
		if len(facts) > 1 {
			return semanticQuestionFact{Ambiguous: true}
		}
		if len(facts) == 0 {
			// A named field on an external record is guarded by the symmetric
			// field claim. It does not imply a RouteCache lifetime query.
			if lifetime && !subjects.any() && !dimension && !semanticFactRowAskRE.MatchString(part) {
				if target := semanticQueryTargets(lower); target != "" && !strings.ContainsRune(target, '|') && strings.Contains(part, target) {
					uncoveredRequest = true
					continue
				}
			}
			// Known numerical/property questions with no reliable relationship
			// remain ambiguous. Ordinary untyped questions keep unknown facts.
			if (subjects.any() && (count || lifetime || dimension || semanticFactTimeAskRE.MatchString(part) || strings.Contains(part, "容量"))) || lifetime || dimension || semanticFactRowAskRE.MatchString(part) || (count && semanticFactCandidateRE.MatchString(part)) {
				return semanticQuestionFact{Ambiguous: true}
			}
			// Keep an independent unsupported question even if a different
			// clause supplies a known fact, regardless of clause order.
			uncoveredRequest = true
			continue
		}
		fact := facts[0]
		if fact.Subject == "cache" {
			layerText := part
			if !direct.cache {
				layerText = context
			}
			fact.Layer = extractSemanticBaseSlots(layerText)[string(slotCacheLayer)]
			if strings.ContainsAny(fact.Layer, "|?") {
				return semanticQuestionFact{Ambiguous: true}
			}
		}
		if result.Subject != "" && result != fact {
			return semanticQuestionFact{Ambiguous: true}
		}
		result = fact
		if direct.any() {
			context = part
		}
	}
	if uncoveredRequest && result.Subject != "" {
		return semanticQuestionFact{Ambiguous: true}
	}
	return result
}

func semanticQuestionFactValue(text string) string {
	fact := semanticQuestionFactFrom(text)
	if fact.Ambiguous {
		return "?"
	}
	if fact.Subject == "" {
		return ""
	}
	return fact.Subject + "/" + fact.Layer + "/" + fact.Property
}

func setSemanticQuestionFactSlot(slots map[string]string, question string) {
	delete(slots, string(slotFact))
	if value := semanticQuestionFactValue(question); value != "" {
		slots[string(slotFact)] = value
	}
	delete(slots, string(slotRequestedUnit))
	if unit := semanticRequestedUnit(question); unit != "" {
		slots[string(slotRequestedUnit)] = unit
	}
}

func semanticQuestionFactSlotMismatch(query, source string) int {
	if query == "?" || source == "?" {
		return semanticSlotMissing
	}
	if query == "" {
		return semanticSlotMatch
	}
	if source == "" {
		return semanticSlotMissing
	}
	q, s := strings.Split(query, "/"), strings.Split(source, "/")
	if len(q) != 3 || len(s) != 3 {
		return semanticSlotMissing
	}
	if q[0] != s[0] || q[2] != s[2] {
		return semanticSlotValueConflict
	}
	if q[1] != "" && s[1] == "" {
		return semanticSlotMissing
	}
	if q[1] != "" && q[1] != s[1] {
		return semanticSlotValueConflict
	}
	return semanticSlotMatch
}

// A missing inferred topic is weak evidence when both requests explicitly
// name the same output unit. Known conflicts, ambiguity and explicit scope
// constraints remain vetoes. Fast acceptance still requires equal facts.
func semanticSlotFactMismatch(a, b map[string]string) int {
	q, s := a[string(slotFact)], b[string(slotFact)]
	reason := semanticQuestionFactSlotMismatch(q, s)
	unit := a[string(slotRequestedUnit)]
	if reason == semanticSlotMissing && s == "" && q != "?" && unit != "" && unit == b[string(slotRequestedUnit)] &&
		a[string(slotCacheLayer)] == "" && b[string(slotCacheLayer)] == "" {
		return semanticSlotMatch
	}
	return reason
}

func semanticQuestionFactMismatch(query, source string) int {
	return semanticQuestionFactSlotMismatch(semanticQuestionFactValue(query), semanticQuestionFactValue(source))
}

// Recompute from this entry's actual question (and evidence for task relations).
// Old serialized slots cannot supply or borrow a requested fact or relation.
func semanticEntryQuestionFactSlots(entry semanticEntry) map[string]string {
	safetyText := semanticSafetyQuestion(entry.Question) + "\n" + entry.Evidence
	return semanticEntryFactSlots(entry, safetyText, false)
}

func semanticInitialSlots(entry semanticEntry) map[string]string {
	safetyText := semanticSafetyQuestion(entry.Question) + "\n" + entry.Evidence
	entry.Slots = extractSemanticBaseSlots(safetyText)
	setSemanticQuestionFactSlot(entry.Slots, entry.Question)
	setSemanticTaskRelationSlot(entry.Slots, safetyText, entry.disableTaskAST)
	applySemanticTaskQuantifier(entry, entry.Slots)
	return semanticEntryFactSlots(entry, safetyText, true)
}

func semanticEntryFactSlots(entry semanticEntry, safetyText string, fresh bool) map[string]string {
	value, unit := entry.Slots[string(slotFact)], entry.Slots[string(slotRequestedUnit)]
	relation := entry.Slots[string(slotTaskRelation)]
	negation := entry.Slots[string(slotNegation)]
	weekday := entry.Slots[string(slotWeekday)]
	if !fresh {
		value, unit = semanticQuestionFactValue(entry.Question), semanticRequestedUnit(entry.Question)
		relation = legacyguard.Relation(safetyText, entry.disableTaskAST)
		lower := strings.ToLower(safetyText)
		weekday = semanticWeekdays(lower)
		// Upgrade older extracted assertions without discarding a narrower
		// stored polarity (for example an independently proved task view).
		if negation != "" && negation == semanticLegacyNegationValue(negationAssertion(lower)) {
			negation = negationValue(lower)
		}
	}
	view, projected := semanticClosedTaskProjection(entry)
	literalText, conversion := entry.Question, ""
	if projected && view.Structured != nil {
		// The complete task proof already binds the renderer and conversion.
		literalText = legacyguard.SplitOutput(semanticSafetyQuestion(entry.Question)).Body
	} else {
		conversion = semanticConversionIdentity(entry.Question)
	}
	var updated map[string]string
	for kind, value := range map[semanticSlotKind]string{
		slotLiteralEntity: semanticQuotedEntities(literalText),
		slotAssignment:    semanticLiteralAssignments(literalText),
		slotConversion:    conversion,
		slotInlineSource:  semanticInlineSourceIdentity(entry.Question),
		slotWeekday:       weekday,
	} {
		key := string(kind)
		if entry.Slots[key] != value {
			if updated == nil {
				updated = make(map[string]string)
			}
			updated[key] = value
		}
	}
	if semanticChineseByteUnitRE.MatchString(safetyText) || semanticFactByteValueRE.MatchString(safetyText) || strings.Contains(safetyText, "整体") {
		// Old profiles predate these aliases. Reproject only the affected
		// base slots from the actual text before comparing them.
		extracted := extractSemanticBaseSlots(safetyText)
		for _, kind := range []semanticSlotKind{slotUnit, slotMagnitude, slotQuantity, slotModel, slotQuantifier} {
			key := string(kind)
			if entry.Slots[key] != extracted[key] {
				if updated == nil {
					updated = make(map[string]string, 3)
				}
				updated[key] = extracted[key]
			}
		}
	}
	if !projected && (!entry.taskContextFree || entry.Evidence != "" || entry.Session != "") {
		if _, structured := semanticClosedTaskProof(entry.Question, entry.disableTaskAST); structured {
			// Never inherit a projection when history was not loaded or the
			// original task had context. Rebuild raw slots and fail closed.
			slots := extractSemanticBaseSlots(safetyText)
			setSemanticQuestionFactSlot(slots, entry.Question)
			slots[string(slotTaskRelation)] = "?"
			return slots
		}
	}
	if !projected && len(updated) == 0 && entry.Slots[string(slotFact)] == value && entry.Slots[string(slotRequestedUnit)] == unit &&
		entry.Slots[string(slotTaskRelation)] == relation && entry.Slots[string(slotNegation)] == negation {
		return entry.Slots
	}
	slots := make(map[string]string, len(entry.Slots)+2)
	for key, item := range entry.Slots {
		slots[key] = item
	}
	for key, item := range updated {
		if item == "" {
			delete(slots, key)
		} else {
			slots[key] = item
		}
	}
	slots[string(slotNegation)] = negation
	delete(slots, string(slotFact))
	if value != "" {
		slots[string(slotFact)] = value
	}
	delete(slots, string(slotRequestedUnit))
	if unit != "" {
		slots[string(slotRequestedUnit)] = unit
	}
	delete(slots, string(slotTaskRelation))
	if relation != "" {
		slots[string(slotTaskRelation)] = relation
	}
	if projected {
		applySemanticClosedTaskViewSlots(view, slots)
	}
	return slots
}
