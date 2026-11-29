package cache

import (
	"sort"
	"time"
)

// plan 是第一阶段的决策本体。**本条路径上不允许出现任何网络调用。**
//
// 判定顺序（每一步的理由都在 L3-DESIGN.md §2.3）：
//  1. 索引就绪且新鲜？否则升级（index_cold）。
//  2. 围栏桶为空？⇒ 确定无候选（no_fence_entries）。
//  3. 关键词并集 ∩ 围栏桶为空？⇒ 确定无候选（no_key_overlap）。
//  4. 并集过宽？⇒ 升级（too_broad）。
//  5. 用**既有**的 semanticSlotMismatch 对候选集做硬门；全被丢掉 ⇒ 确定无候选。
func (x *semanticIndex) plan(q semanticEntry, equivalence ...bool) stage1Plan {
	start := time.Now()
	if x == nil || !x.opts.stage1Enabled() {
		return stage1Plan{Verdict: stage1Escalate, Reason: "stage1_disabled"}
	}
	if q.guardedIntegerProof != x.guardedIntegerProof || q.disableTaskAST != x.opts.disableTaskAST {
		q.guardedIntegerProof = x.guardedIntegerProof
		q.disableTaskAST = x.opts.disableTaskAST
		q.Slots = semanticEntryQuestionFactSlots(q)
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.ready || time.Since(x.refreshedAt) > x.opts.IndexRefresh {
		return stage1Plan{Verdict: stage1Escalate, Reason: "index_cold", Elapsed: time.Since(start)}
	}

	bucket := x.byFence[semanticFenceKey(q)]
	if len(bucket) == 0 {
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: "no_fence_entries", ReasonCode: semanticReasonNoFenceEntries, Elapsed: time.Since(start)}
	}

	if len(equivalence) > 0 && equivalence[0] {
		return stage1Plan{Verdict: stage1Escalate, Reason: "equivalence_dense", Elapsed: time.Since(start)}
	}

	// 槽位交集（需求 4 的零网络硬拒绝）。
	//
	// 查询侧一旦出现某个 oneSided / oneSidedQuery 槽位的取值 V，存活条目就**必须**
	// 也断言 V（证明见 semanticSlotMismatch 的三种口径）。因此「没有任何条目断言 V」
	// 就等于「所有条目都会被硬门拒掉」——这是一个可以在本地、在毫秒内、
	// 不碰网络地得到证明的结论。数字、日期、金额、单位、版本、实体、否定与
	// 缓存层级这几类硬拒绝全部走这条路径。
	restricted, exhausted := x.quantityRestriction(q, bucket, start)
	if exhausted {
		return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
	}
	if len(restricted) == 0 {
		restricted = bucket
	}
	for _, kind := range stage1RestrictKindOrder {
		value, ok := q.Slots[kind]
		if !ok {
			continue
		}
		ids := x.bySlot[stage1SlotFingerprint(kind, value)]
		if len(ids) == 0 {
			code := x.emptySlotReason(restricted, q, kind, start)
			return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
		}
		// The maintained polarity count proves the entire fence already matches.
		// Keep the read-only fence bucket instead of copying it on every lookup.
		if kind == string(slotNegation) && (value == "false" || value == "true") &&
			x.firstSlots[stage1FirstSlotGroup{semanticFenceKey(q), value}].total == len(bucket) {
			if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
				return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
			}
			continue
		}
		small, large := ids, restricted
		if len(small) > len(large) {
			small, large = large, small
		}
		next := make(map[string]struct{}, len(small))
		for id := range small {
			if _, ok := large[id]; ok {
				next[id] = struct{}{}
			}
		}
		if len(next) == 0 {
			code := x.emptySlotReason(restricted, q, kind, start)
			return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
		}
		restricted = next
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
		}
	}

	hits := make(map[string]struct{})
	for key := range stage1IndexKeys(q.Question + "\n" + q.Evidence) {
		ids := x.byKey[key]
		if len(ids) == 0 {
			continue
		}
		small, large := ids, restricted
		if len(small) > len(large) {
			small, large = large, small
		}
		for id := range small {
			if _, ok := large[id]; ok {
				hits[id] = struct{}{}
			}
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
		}
	}
	if len(hits) == 0 {
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: "no_key_overlap", ReasonCode: semanticReasonNoKeyOverlap, Elapsed: time.Since(start)}
	}
	if x.opts.PostingFanout > 0 && len(hits) > x.opts.PostingFanout {
		return stage1Plan{Verdict: stage1Escalate, Reason: "too_broad", Elapsed: time.Since(start)}
	}

	keep := make([]string, 0, len(hits))
	var tally [semanticReasonCount]int
	for id := range hits {
		entry, ok := x.entries[id]
		if !ok {
			continue
		}
		switch semanticSlotMismatch(q.Slots, entry.slots) {
		case semanticSlotValueConflict:
			tally[semanticReasonSlotConflict]++
		case semanticSlotMissing:
			tally[semanticReasonMissingSlot]++
		case semanticSlotNegationConflict:
			tally[semanticReasonNegationConflict]++
		default:
			keep = append(keep, id)
		}
	}
	if len(keep) == 0 {
		code := dominantRejectReason(tally)
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
	}
	// 候选顺序必须确定：map 迭代顺序随机，会污染可复现的对比实验。
	sort.Strings(keep)
	plan := stage1Plan{Verdict: stage1Candidates, CandidateIDs: keep}
	if len(keep) == 1 {
		entry := x.entries[keep[0]]
		plan.RerankDocument = &semanticEntry{ID: entry.id, Question: entry.question, Evidence: entry.evidence, taskContextFree: entry.taskContextFree, guardedIntegerProof: x.guardedIntegerProof, TenantScope: q.TenantScope, ModelScope: q.ModelScope, RevisionScope: q.RevisionScope, KnowledgeScope: q.KnowledgeScope, ConstraintScope: q.ConstraintScope, ExtraScope: q.ExtraScope, PromptScope: q.PromptScope}
	}
	if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
		return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
	}
	plan.Elapsed = time.Since(start)
	return plan
}

// A selective quantity posting avoids copying a broad polarity/slot prefix.
// Use it only after proving the complete hard intersection is nonempty: then
// every original prefix is nonempty and the fixed-order rejection attribution
// is unchanged. Empty/absent/nonselective seeds retain the original path.
// The caller holds RLock and still applies every original gate afterwards.
func (x *semanticIndex) quantityRestriction(q semanticEntry, bucket map[string]struct{}, start time.Time) (map[string]struct{}, bool) {
	value, ok := q.Slots[string(slotQuantity)]
	if !ok {
		return nil, false
	}
	quantity := x.bySlot[stage1SlotFingerprint(string(slotQuantity), value)]
	if len(quantity) == 0 || len(quantity) >= len(bucket) {
		return nil, false
	}
	postings := make([]map[string]struct{}, 0, len(stage1RestrictKindOrder))
	for _, kind := range stage1RestrictKindOrder {
		if value, ok := q.Slots[kind]; ok {
			ids := x.bySlot[stage1SlotFingerprint(kind, value)]
			if len(ids) == 0 {
				return nil, false
			}
			postings = append(postings, ids)
		}
	}
	var restricted map[string]struct{}
	for id := range quantity {
		_, matches := bucket[id]
		for _, ids := range postings {
			if !matches {
				break
			}
			_, matches = ids[id]
		}
		if matches {
			if restricted == nil {
				restricted = make(map[string]struct{}, len(quantity))
			}
			restricted[id] = struct{}{}
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return nil, true
		}
	}
	return restricted, false
}

func (x *semanticIndex) emptySlotReason(set map[string]struct{}, q semanticEntry, kind string, start time.Time) int {
	negation := q.Slots[string(slotNegation)]
	if len(semanticSlotRules) > 0 && kind == string(semanticSlotRules[0].kind) && semanticSlotRules[0].oneSided && negation != "" {
		// This intersection is already proven empty. Negation is the sole
		// preceding restriction, so every surviving entry either lacks this
		// first slot or asserts a different value. Count both causes exactly.
		counts := x.firstSlots[stage1FirstSlotGroup{semanticFenceKey(q), negation}]
		if counts.total == len(set) && counts.total > 0 {
			var tally [semanticReasonCount]int
			tally[semanticReasonSlotConflict] = counts.present
			tally[semanticReasonMissingSlot] = counts.total - counts.present
			return dominantRejectReason(tally)
		}
	}
	return x.dominantSlotReason(set, q, start)
}

// dominantSlotReason 在「交集已被某个槽位打成空」时，对上一轮存活集合给出
// **占多数**的终结原因，使计数与既有 rejections 的口径（取值不同 / 一侧缺失 /
// 极性相反三类分开）保持一致。
//
// 扫描是有界的：集合最多是围栏桶的大小，且每一步都在本地预算内完成。
func (x *semanticIndex) dominantSlotReason(set map[string]struct{}, q semanticEntry, start time.Time) int {
	var tally [semanticReasonCount]int
	for id := range set {
		entry, ok := x.entries[id]
		if !ok {
			continue
		}
		switch semanticSlotMismatch(q.Slots, entry.slots) {
		case semanticSlotValueConflict:
			tally[semanticReasonSlotConflict]++
		case semanticSlotMissing:
			tally[semanticReasonMissingSlot]++
		case semanticSlotNegationConflict:
			tally[semanticReasonNegationConflict]++
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			break
		}
	}
	return dominantRejectReason(tally)
}
