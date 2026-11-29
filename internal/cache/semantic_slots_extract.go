// 模块边界声明
// 职责 语义条目构造、身份和槽位提取。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

func (s *semanticCache) entryFrom(in SemanticInput, guardedInteger bool) semanticEntry {
	entry, prepared, unscoped := s.entryBaseFrom(in, guardedInteger)
	entry.completeSemanticEntry(prepared, unscoped)
	return entry
}

func (s *semanticCache) entryBaseFrom(in SemanticInput, guardedInteger bool) (semanticEntry, *semanticPreparedDialogue, bool) {
	entry, prepared := semanticEntryBaseFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens, guardedInteger)
	entry.disableTaskAST = s.opts.DisableTaskAST
	if !s.opts.SingleTurnOnly {
		if scope, ok := semanticMultiTurnScope(in.NormalizedMessages, nil); ok {
			entry.PromptScope = scope
		}
	} else {
		entry.PromptScope = semanticExactPromptScope(in.NormalizedMessages)
	}
	unscoped := s.opts.Reranker.Equivalence && semanticUnscopedAssertions(entry.Question)
	if unscoped {
		entry.PromptScope = semanticScope("inline-assertions\x00" + entry.PromptScope + "\x00" + entry.Question)
	}
	return entry, prepared, unscoped
}

func semanticEntryBaseFrom(in SemanticInput, knowledge string, contextTokens int, guardedInteger bool) (semanticEntry, *semanticPreparedDialogue) {
	var dialogue semanticDialogue
	var prepared *semanticPreparedDialogue
	if in.prepared != nil && sha256.Sum256(in.NormalizedMessages) == in.prepared.digest {
		prepared = in.prepared
		dialogue = prepared.dialogue
	} else {
		dialogue = semanticTexts(in.NormalizedMessages)
	}
	if contextTokens > 0 {
		dialogue.Prompt = clipSemanticText(dialogue.Prompt, contextTokens)
		dialogue.Evidence = clipSemanticText(dialogue.Evidence, contextTokens)
		dialogue.Session = clipSemanticText(dialogue.Session, contextTokens)
	}
	entry := semanticEntry{TenantScope: semanticScope(in.TenantID), ModelScope: semanticScope(in.Model), RevisionScope: semanticScope(in.ModelRevision), KnowledgeScope: semanticScope(knowledge), ConstraintScope: generationScope(in.Parameters), ExtraScope: semanticMapScope(in.Extra), PromptScope: semanticScope(dialogue.Prompt), Question: dialogue.Question, Evidence: dialogue.Evidence, Session: dialogue.Session}
	entry.tagRefs = in.tags.set()
	entry.taskContextFree = dialogue.Evidence == "" && dialogue.Session == ""
	entry.guardedIntegerProof = guardedInteger
	return entry, prepared
}

func (entry *semanticEntry) completeSemanticEntry(prepared *semanticPreparedDialogue, unscoped bool) {
	entry.Slots = prepared.initialSlots(*entry)
	if unscoped {
		entry.taskContextFree = false
	}
}

func (p *semanticPreparedDialogue) initialSlots(entry semanticEntry) map[string]string {
	if p == nil {
		return semanticInitialSlots(entry)
	}
	p.slotsOnce.Do(func() {
		p.slotEvidence, p.slotSession = entry.Evidence, entry.Session
		p.slotGuardedInteger, p.slotDisableTaskAST = entry.guardedIntegerProof, entry.disableTaskAST
		p.slots = semanticInitialSlots(entry)
	})
	if p.slotEvidence != entry.Evidence || p.slotSession != entry.Session || p.slotGuardedInteger != entry.guardedIntegerProof || p.slotDisableTaskAST != entry.disableTaskAST {
		return semanticInitialSlots(entry)
	}
	// Lookup and writeback may independently revise derived slots.
	// Keep the prepared input immutable across those callers.
	return cloneStringMap(p.slots)
}

func sameSemanticFence(a, b semanticEntry) bool {
	return a.TenantScope == b.TenantScope && a.ModelScope == b.ModelScope && a.RevisionScope == b.RevisionScope && a.KnowledgeScope == b.KnowledgeScope && a.ConstraintScope == b.ConstraintScope && a.ExtraScope == b.ExtraScope && a.PromptScope == b.PromptScope
}

func semanticScope(v string) string { return ShortHash(v, 32) }

func semanticMapScope(v map[string]string) string {
	b, _ := json.Marshal(v)
	return ShortHash(string(b), 32)
}

func generationScope(p GenerationParams) string {
	b, _ := json.Marshal(p)
	return ShortHash(string(b), 32)
}

// semanticRecordKey 是「一道题」的身份，而不是「一段原文」的身份。
//
// 判定链路的**每一步**都已经用规范身份而不是原文：
//   - embedding 的 singleflight 键、rerank 记忆键：semanticModelQuestion
//   - 槽位与安全问句：semanticSafetyQuestion
//   - 命中后的目标一致性复核：topic / count / ordinal / maximum 四元组
//
// 唯独**存储身份**用的是原文加答案字节，于是同一道题的不同改写被存成互不相干
// 的多条记录，每条自带一份答案。后果是 top-1 / top-2 的 margin 门把它们当成
// 「两个不同的答案在竞争」——2026-10-29 的预热组里 2610 条重复请求有 1251 条
// 死在 low_margin，占全部重复未命中的 47.9%，而这些竞争者其实是同一道题。
//
// 这里让存储身份与判定身份对齐：同一道题只留一条记录。
//
// maximum（「控制在三条以内」）是**主张范围**，必须留在身份里：它与「要三个要点」
// 不是同一个主张，而目标一致性复核会把二者判为不匹配。若不区分，一条「以内」
// 记录会覆盖一条普通记录，把后来的普通请求全部打成 target_mismatch。
func semanticRecordKey(e semanticEntry) string {
	key := semanticModelQuestion(e.Question)
	if summary, ok := semanticSummaryRequest(e.Question); ok && summary.maximum {
		key += "\x00maximum"
	}
	return key
}

const semanticProfileIdentityVersion = "v2"

func semanticID(e semanticEntry) string {
	// Ordered JSON strings frame every input and separate the new identity
	// domain from legacy IDs, including when ExtraScope is empty.
	identity, _ := json.Marshal([]string{
		"routecache/semantic-profile/" + semanticProfileIdentityVersion,
		e.TenantScope, e.ModelScope, e.RevisionScope, e.KnowledgeScope,
		e.ConstraintScope, e.ExtraScope, e.PromptScope, semanticRecordKey(e), e.Evidence,
	})
	digest := sha256.Sum256(identity)
	id := hex.EncodeToString(digest[:])
	// Qdrant point IDs accept UUIDs (or integers), not arbitrary hashes.
	return id[:8] + "-" + id[8:12] + "-" + id[12:16] + "-" + id[16:20] + "-" + id[20:32]
}

func cloneSemanticEntry(e semanticEntry) semanticEntry {
	e.Vector = append([]float64(nil), e.Vector...)
	e.Value = append([]byte(nil), e.Value...)
	cp := make(map[string]string, len(e.Slots))
	for k, v := range e.Slots {
		cp[k] = v
	}
	e.Slots = cp
	return e
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// extractSlots 返回类型化的关键槽位。同一类型出现多个值时按排序去重后以 "|" 连接，
// 从而让「值集合不同」可被直接比较。negation 永远存在。
func extractSlots(text string) map[string]string {
	slots := extractSemanticBaseSlots(text)
	setSemanticQuestionFactSlot(slots, text)
	setSemanticTaskRelationSlot(slots, text)
	return slots
}

func extractSemanticBaseSlots(text string) map[string]string {
	lower := strings.ToLower(text)
	sets := map[semanticSlotKind]map[string]struct{}{}
	add := func(kind semanticSlotKind, value string) {
		if value == "" {
			return
		}
		if sets[kind] == nil {
			sets[kind] = map[string]struct{}{}
		}
		sets[kind][value] = struct{}{}
	}
	add(slotWeekday, semanticWeekdays(lower))
	type layerHit struct {
		at    int
		value string
	}
	layers := make([]layerHit, 0, 4)
	addLayer := func(at int, value string) {
		if value == "" {
			return
		}
		add(slotCacheLayer, value)
		layers = append(layers, layerHit{at, value})
	}
	// 拉丁词元先收集，等原子扫描结束后统一分类，避免与其它分支互相吞噬。
	type latinToken struct {
		raw, lower string
	}
	latin := make([]latinToken, 0, 8)
	// magnitudeSpans 记录「数字 + 量级字」组合已经消费掉的区间：一万 / 三万 /
	// 1 万。落在区间里的量级字不再单独产出 magnitude（见 slotMagnitudeRE 扫描）。
	magnitudeSpans := make([][]int, 0, 4)
	lastNumberEnd := -1

	names := slotAtomRE.SubexpNames()
	var atoms [][]int
	if semanticAtomPossible(text) {
		atoms = slotAtomRE.FindAllStringSubmatchIndex(text, -1)
	}
	for _, m := range atoms {
		kind := ""
		for gi := 1; gi < len(names); gi++ {
			if m[2*gi] >= 0 {
				kind = names[gi]
				break
			}
		}
		raw := text[m[0]:m[1]]
		value := strings.ToLower(raw)
		switch kind {
		case "date":
			add(slotDate, canonicalDate(value))
		case "clock", "clockcn":
			add(slotClock, canonicalClock(value))
		case "amount":
			add(slotAmount, canonicalAmount(value))
		case "percent":
			add(slotPercent, canonicalNumber(value)+"%")
		case "duration":
			add(slotDuration, canonicalDuration(value))
		case "version", "semver":
			add(slotVersion, canonicalVersion(value))
		case "layer":
			addLayer(m[0], strings.TrimSpace(value))
		case "path":
			if len(value) >= 5 {
				add(slotEndpoint, strings.TrimRight(value, "."))
			}
		case "token":
			// 句末的英文句点会被词元正则吞进来（"cache." → 含分隔符 → 被误判成
			// 型号），先剥掉尾部的点再做分类。
			if trimmed := strings.TrimRight(raw, "."); trimmed != "" {
				token := strings.ToLower(trimmed)
				if capacity := slotAttachedByteValueRE.FindStringSubmatch(token); capacity != nil {
					add(slotQuantity, canonicalNumber(capacity[1]))
					add(slotUnit, semanticUnitTerms[capacity[2]])
				} else if lastNumberEnd < 0 || !semanticIsByteUnit(semanticUnitTerms[token]) ||
					strings.Trim(text[lastNumberEnd:m[0]], " \t") != "" {
					latin = append(latin, latinToken{raw: trimmed, lower: token})
				}
			}
		case "number":
			// 「1 万」与「一万」是同一个数：命中量级字时按组合给出取值，
			// 并记下区间，避免量级字再单独补一个按量级字本身算出来的值。
			if magnitude, start, stop, ok := magnitudeAfter(lower, m[1], value); ok {
				add(slotQuantity, magnitude)
				add(slotMagnitude, magnitude)
				magnitudeSpans = append(magnitudeSpans, []int{start, stop})
				break
			}
			add(slotQuantity, canonicalNumber(value))
			add(slotUnit, unitAfter(lower, m[1]))
			lastNumberEnd = m[1]
		}
	}

	// 中文修饰类槽位（无词边界，单独扫描）。
	scan := func(re *regexp.Regexp, fn func(at int, match string)) {
		for _, loc := range re.FindAllStringIndex(lower, -1) {
			fn(loc[0], lower[loc[0]:loc[1]])
		}
	}
	var namedCacheLevels [][]int
	if strings.Contains(lower, "缓存") {
		namedCacheLevels = slotNamedCacheLevelRE.FindAllStringSubmatchIndex(lower, -1)
	}
	scan(slotLevelRE, func(at int, match string) {
		if positionCovered(at, namedCacheLevels) {
			return
		}
		if strings.HasPrefix(match, "第") {
			addLayer(at, slotLayerLevelTerm[match])
			return
		}
		add(slotTier, slotTierLevelTerm[match])
	})
	for _, match := range namedCacheLevels {
		addLayer(match[0], semanticNamedCacheLevel(lower, match))
	}
	scan(slotLayerWordRE, func(at int, match string) { addLayer(at, slotLayerWordTerm[match]) })

	// 中文数词：与阿拉伯数字共用同一套归一口径（quantity / unit / duration /
	// magnitude），这样「三个」与「3 个」、「三分钟」与「3 分钟」、「一万」与
	// 「10000」在硬门里是同一个取值。层级写法（第一级 / 二级 / 两道）已由上面的
	// 分支负责，这里必须跳过——否则「二级审批」会多出 quantity=2 + unit=级，
	// 把「两道审批」与「二级审批」这类等价写法判成冲突。
	levelSpans := slotLevelRE.FindAllStringIndex(lower, -1)
	levelSpans = append(levelSpans, namedCacheLevels...)
	for _, interval := range semanticClosedIntervalEndpointCountRE.FindAllStringSubmatchIndex(lower, -1) {
		levelSpans = append(levelSpans, interval[2:4])
	}
	for _, loc := range slotCNNumeralRE.FindAllStringIndex(lower, -1) {
		if spanOverlapsAny(loc[0], loc[1], levelSpans) {
			continue
		}
		raw := lower[loc[0]:loc[1]]
		if raw == "千" && strings.HasPrefix(lower[loc[1]:], "字节") {
			continue
		}
		// 「第 + 数词」是序数（第一级 / 第二版 / 第三阶段），「二进制 / 十进制」
		// 里的数词是词的一部分：两者都不表数量，产出它们只会在真改写里制造假冲突。
		if strings.HasSuffix(lower[:loc[0]], "第") || hasAnyPrefix(lower[loc[1]:], slotCNNumeralSkipSuffix) {
			continue
		}
		// 单字「一」在中文里常常不表数量（一个 / 一下 / 一次 / 一样 / 一个月），
		// 同义改写里一侧凭空多出 quantity=1 就足以造成假冲突。它作为数量只出现在
		// 「一万」「一百」「五百一十二」这类组合里，单字一概不产出。
		if raw == "一" {
			continue
		}
		value, ok := parseCNNumber(raw)
		if !ok {
			// 纯量级字串（百万 / 千万 / 百亿 / 万亿）：magnitude 仍由
			// slotMagnitudeRE 给出，但「每百万 token」与「每一百万 token」必须归一
			// 到同一个 quantity，所以多字量级词也要补一个同值 quantity。
			// 单字量级词（千 / 万 / 亿）不补：「万兆网卡」「千字节」里的它们是
			// 单位的一部分，补 quantity 会把这两类真改写打成冲突。
			if term, exists := slotMagnitudeTerm[raw]; exists && len([]rune(raw)) > 1 {
				add(slotQuantity, term)
			}
			// 单位也要一起取：「每百万 token」与「每一百万 token」必须给出同一个
			// unit，否则一侧有 unit、一侧没有，oneSided 口径会判成冲突。
			add(slotUnit, unitAfter(lower, loc[1]))
			continue
		}
		num := strconv.FormatInt(value, 10)
		if unit := slotCNDurationRE.FindString(lower[loc[1]:]); unit != "" {
			// 「三分钟」是时长而不是「数量 3」：折算后与「180 秒」同一个取值。
			add(slotDuration, canonicalDuration(num+strings.TrimSpace(unit)))
			continue
		}
		add(slotQuantity, num)
		add(slotUnit, unitAfter(lower, loc[1]))
		if slotCNMagnitudeRE.MatchString(raw) {
			add(slotMagnitude, num)
			magnitudeSpans = append(magnitudeSpans, []int{loc[0], loc[1]})
		}
	}

	scan(slotMagnitudeRE, func(at int, match string) {
		if positionCovered(at, magnitudeSpans) ||
			(semanticUnitTerms[match+"字节"] != "" && strings.HasPrefix(lower[at+len(match):], "字节")) {
			// 「一万 / 三万」的组合取值已经给出。这里再按量级字补一个 10000，
			// 会让「一万条」与「三万条」重新变成同一个取值——那正是泄漏来源。
			return
		}
		add(slotMagnitude, slotMagnitudeTerm[match])
	})
	scan(slotRateRE, func(_ int, match string) { add(slotRate, slotRateTerm[match]) })
	extractSemanticClaimSlots(lower, add)

	// 拉丁词元分类：等级 / 产品专名 / 下划线前缀 → 各自槽位；其余按「含数字 +
	// 字母」「词中出现大写」「含分隔符」判为型号标识符。
	for _, tok := range latin {
		kind, value := classifyLatinToken(tok.raw, tok.lower)
		add(kind, value)
	}
	for word, value := range semanticModelSynonyms {
		if strings.Contains(lower, word) {
			add(slotModel, value)
		}
	}
	for canonical, aliases := range semanticEntityTerms {
		for _, alias := range aliases {
			if containsSemanticTerm(lower, alias) {
				add(slotEntity, canonical)
				break
			}
		}
	}

	// 多层级同时出现时，顺序本身也是取值：「先 L1 再 L2」与「先 L2 再 L1」不是
	// 同一个问题，而集合比较看不出来。只有出现「先/再/然后…」这类顺序提示词时
	// 才产出顺序槽位——否则「L1 是跨副本共享的」会因为 跨副本→L2 的别名被误判成
	// 一个顺序主张。
	if len(layers) > 1 && slotSequenceCueRE.MatchString(lower) {
		sort.SliceStable(layers, func(i, j int) bool { return layers[i].at < layers[j].at })
		sequence := make([]string, 0, len(layers))
		for _, hit := range layers {
			if n := len(sequence); n > 0 && sequence[n-1] == hit.value {
				continue
			}
			sequence = append(sequence, hit.value)
		}
		if len(sequence) > 1 {
			add(slotLayerOrder, strings.Join(sequence, ">"))
		}
	}

	out := make(map[string]string, len(sets)+1)
	for kind, set := range sets {
		out[string(kind)] = joinSortedSet(set)
	}
	out[string(slotNegation)] = negationValue(lower)
	return out
}

// Every atom needs an ASCII digit or an ASCII letter. Case-insensitive Go
// regexes may also match Kelvin sign and long s through Unicode simple-fold.
func semanticAtomPossible(text string) bool {
	for i := 0; i < len(text); i++ {
		ch := text[i]
		if ch >= '0' && ch <= '9' || ch|0x20 >= 'a' && ch|0x20 <= 'z' {
			return true
		}
	}
	return strings.Contains(text, "K") || strings.Contains(text, "ſ")
}

func semanticWeekdays(lower string) string {
	var days map[string]struct{}
	for _, day := range semanticWeekdayRE.FindAllString(lower, -1) {
		if days == nil {
			days = make(map[string]struct{})
		}
		switch day[len(day)-3:] {
		case "一":
			day = "mon"
		case "二":
			day = "tue"
		case "三":
			day = "wed"
		case "四":
			day = "thu"
		case "五":
			day = "fri"
		case "六":
			day = "sat"
		case "日", "天":
			day = "sun"
		default:
			day = day[:3]
		}
		days[day] = struct{}{}
	}
	return joinSortedSet(days)
}

func semanticNamedCacheLevel(text string, match []int) string {
	prefix := strings.TrimSpace(text[:match[0]])
	if slotCacheLevelRelativeRE.MatchString(prefix) {
		return "?"
	}
	if deictic := slotCacheLevelDeicticRE.FindStringIndex(prefix); deictic != nil {
		// A demonstrative is a reference, not the ordinal first layer. Resolve
		// it only from the adjacent explicit scope in the same clause.
		if text[match[2]:match[3]] != "一" {
			return "?"
		}
		context := strings.TrimSpace(strings.TrimSuffix(prefix[:deictic[0]], "的"))
		for word, layer := range slotLayerWordTerm {
			if strings.HasSuffix(context, word) {
				if strings.HasPrefix(text[match[0]:], "第") && layer != "l1" {
					return "?"
				}
				return layer
			}
		}
		return "?"
	}
	if !strings.HasPrefix(text[match[0]:], "第") && !strings.HasPrefix(strings.TrimSpace(text[match[3]:]), "级") {
		return "?"
	}
	if !slotCacheLevelQualifierRE.MatchString(strings.TrimSpace(text[:match[0]])) {
		if layer := slotLayerLevelTerm["第"+text[match[2]:match[3]]+"级"]; layer != "" {
			return layer
		}
	}
	return "?"
}

func semanticUnsupportedCacheLevel(text string) bool {
	if !strings.Contains(text, "缓存") {
		return false
	}
	for _, match := range slotNamedCacheLevelRE.FindAllStringSubmatchIndex(text, -1) {
		if semanticNamedCacheLevel(text, match) == "?" {
			return true
		}
	}
	return false
}

// Both the full slot gate and the post-hit claim check use identical extraction.
// The latter needs only these two kinds, not dates, numbers, units or entities.
func extractSemanticClaimSlots(lower string, add func(semanticSlotKind, string)) {
	for _, loc := range slotQuantifierRE.FindAllStringIndex(lower, -1) {
		add(slotQuantifier, slotQuantifierTerm[lower[loc[0]:loc[1]]])
	}
	// 名词性目标词：只服务命中后的目标一致性复核（见 semanticTargetConsistencyRules），
	// 这里的产出不会进入 slotConflict。
	if semanticTargetCuePresent(lower, false) {
		for _, m := range slotTargetCueRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}
	if semanticTargetCuePresent(lower, true) {
		for _, m := range slotTargetTailRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}
	if strings.ContainsAny(lower, "个条项") {
		for _, m := range slotTargetCountRE.FindAllStringSubmatch(lower, -1) {
			add(slotTarget, m[1])
		}
	}

}

// classifyLatinToken 判断一个拉丁词元是不是「关键取值」。判据刻意保守：只有含
// 数字 + 字母、词中出现大写、或含分隔符（- _ . + #）的词元才算型号 / 接口标识，
// 普通英文词（Embedding / Prometheus）不参与硬门，否则真改写里只出现在一侧的
// 主题词会把命中全部打掉。
func classifyLatinToken(raw, lower string) (semanticSlotKind, string) {
	if len([]rune(lower)) < 2 {
		return "", ""
	}
	if _, ok := semanticTechStopwords[lower]; ok {
		return "", ""
	}
	if value, ok := semanticTierNames[lower]; ok {
		return slotTier, value
	}
	if value, ok := semanticProductNames[lower]; ok {
		return slotProduct, value
	}
	if strings.HasSuffix(lower, "_") {
		// routecache_ / MAAS_GATEWAY_：命名空间前缀天然带下划线，且**大小写是
		// 语义的一部分**——ROUTECACHE_ 与 routecache_ 是两个不同的前缀。
		return slotProduct, raw
	}
	hasDigit, hasLetter, hasInnerUpper := false, false, false
	for i, r := range raw {
		switch {
		case r >= '0' && r <= '9':
			hasDigit = true
		case r >= 'a' && r <= 'z':
			hasLetter = true
		case r >= 'A' && r <= 'Z':
			hasLetter = true
			if i > 0 {
				hasInnerUpper = true
			}
		}
	}
	switch {
	case hasDigit && hasLetter:
		return slotModel, lower
	case hasInnerUpper:
		return slotModel, lower
	case hasLetter && strings.ContainsAny(lower, "-._+#"):
		return slotModel, lower
	}
	return "", ""
}

// containsSemanticTerm 对 ASCII 词做词边界匹配（避免 "no" 命中 "count"），对中文
// 词直接做子串匹配（中文没有空格分词）。
func containsSemanticTerm(text, term string) bool {
	if term == "" {
		return false
	}
	if !isASCIIWord(term) {
		return strings.Contains(text, term)
	}
	for index := 0; index < len(text); {
		at := strings.Index(text[index:], term)
		if at < 0 {
			return false
		}
		at += index
		end := at + len(term)
		beforeOK := at == 0 || !asciiWordByte(text[at-1])
		afterOK := end == len(text) || !asciiWordByte(text[end])
		if beforeOK && afterOK {
			return true
		}
		index = at + 1
	}
	return false
}

func isASCIIWord(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func asciiWordByte(b byte) bool {
	return b == '_' || (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}
