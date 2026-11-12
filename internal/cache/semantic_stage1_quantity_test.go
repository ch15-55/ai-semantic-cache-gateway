package cache

import (
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"
)

func stage1FullScanIDs(x *semanticIndex, q semanticEntry) []string {
	keys := stage1IndexKeys(q.Question + "\n" + q.Evidence)
	var ids []string
next:
	for id, entry := range x.entries {
		if entry.fence != semanticFenceKey(q) {
			continue
		}
		for _, kind := range stage1RestrictKindOrder {
			if value, ok := q.Slots[kind]; ok {
				if candidate, present := entry.slots[kind]; !present || candidate != value {
					continue next
				}
			}
		}
		if semanticSlotMismatch(q.Slots, entry.slots) != semanticSlotMatch {
			continue
		}
		for key := range keys {
			if _, ok := entry.keys[key]; ok {
				ids = append(ids, id)
				break
			}
		}
	}
	sort.Strings(ids)
	return ids
}

func TestStage1QuantityRestrictionEquivalentToOriginalPath(t *testing.T) {
	opts := DefaultStage1Options()
	opts.IndexMaxEntries, opts.LocalBudget, opts.PostingFanout = 0, 0, 0
	opts.IndexRefresh = time.Hour
	var entries, queries []semanticEntry
	for i := 0; i < 96; i++ {
		e := stage1IndexEntry(fmt.Sprint(i), "tenant-a")
		e.Question = "alpha shared beta"
		e.Slots = map[string]string{
			string(slotNegation): fmt.Sprint(i%3 == 0),
			string(slotQuantity): fmt.Sprint(i % 12),
		}
		for j, rule := range semanticSlotRules {
			if rule.kind == slotQuantity || rule.kind == slotTaskRelation {
				continue // Task relations are derived from the real question.
			}
			if i%(j+2) == 0 {
				e.Slots[string(rule.kind)] = fmt.Sprint(i % 2)
			}
		}
		entries = append(entries, e)
		queries = append(queries, e)
	}
	for _, change := range []func(*semanticEntry){
		func(q *semanticEntry) { delete(q.Slots, string(slotQuantity)) },
		func(q *semanticEntry) { q.Slots[string(slotQuantity)] = "absent" },
		func(q *semanticEntry) { q.Slots[string(slotUnit)] = "conflict" },
		func(q *semanticEntry) { q.Slots[string(slotNegation)] = "true" },
		func(q *semanticEntry) { q.Slots[string(slotTaskRelation)] = "?" },
		func(q *semanticEntry) { q.Question = "gamma delta" },
		func(q *semanticEntry) { q.TenantScope += "-other" },
		func(q *semanticEntry) { q.ModelScope += "-other" },
		func(q *semanticEntry) { q.RevisionScope += "-other" },
		func(q *semanticEntry) { q.KnowledgeScope += "-other" },
		func(q *semanticEntry) { q.ConstraintScope += "-other" },
		func(q *semanticEntry) { q.ExtraScope += "-other" },
		func(q *semanticEntry) { q.PromptScope += "-other" },
	} {
		q := entries[1]
		q.Slots = cloneStringMap(q.Slots)
		change(&q)
		queries = append(queries, q)
	}

	// Add only other-fence entries to the reference index. Padding each global
	// quantity posting to the target fence size disables the selective helper,
	// exercising the unchanged fixed-order path without duplicating the planner.
	padded := append([]semanticEntry(nil), entries...)
	quantities := make(map[string]struct{})
	for _, q := range queries {
		if value, ok := q.Slots[string(slotQuantity)]; ok {
			quantities[value] = struct{}{}
		}
	}
	for value := range quantities {
		for i := range entries {
			e := entries[1]
			e.ID = fmt.Sprintf("padding-%s-%d", value, i)
			e.TenantScope += "-reference"
			e.Slots = map[string]string{string(slotQuantity): value, string(slotNegation): "false"}
			padded = append(padded, e)
		}
	}
	idx, reference := newSemanticIndex(opts), newSemanticIndex(opts)
	idx.load(entries)
	reference.load(padded)
	fastPaths := 0
	for _, fanout := range []int{0, 2} {
		idx.opts.PostingFanout, reference.opts.PostingFanout = fanout, fanout
		for i, q := range queries {
			if seed, exhausted := reference.quantityRestriction(q, reference.byFence[semanticFenceKey(q)], time.Now()); len(seed) != 0 || exhausted {
				t.Fatalf("query %d: reference must use original path", i)
			}
			if seed, _ := idx.quantityRestriction(q, idx.byFence[semanticFenceKey(q)], time.Now()); len(seed) > 0 {
				fastPaths++
			}
			got, want := idx.plan(q), reference.plan(q)
			got.Elapsed, want.Elapsed = 0, 0
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("query %d fanout %d: optimized=%+v original=%+v", i, fanout, got, want)
			}
			if fanout == 0 {
				ids := stage1FullScanIDs(idx, q)
				if len(ids) > 0 && (got.Verdict != stage1Candidates || !reflect.DeepEqual(got.CandidateIDs, ids)) {
					t.Fatalf("query %d: lost full-scan candidates: got=%+v want=%v", i, got, ids)
				}
			}
		}
	}
	if fastPaths == 0 {
		t.Fatal("test did not exercise the selective path")
	}
	// Neither path may consume or mutate shared posting sets.
	idx.opts.PostingFanout = 0
	if got := idx.plan(entries[1]); got.Verdict != stage1Candidates {
		t.Fatalf("repeated lookup lost candidates: %+v", got)
	}
}

func TestStage1QuantityRestrictionNeverReturnsPartialBudgetResult(t *testing.T) {
	opts := DefaultStage1Options()
	opts.LocalBudget = time.Millisecond
	idx := newSemanticIndex(opts)
	e := stage1IndexEntry("match", "tenant-a")
	e.Slots = map[string]string{string(slotQuantity): "7", string(slotNegation): "false"}
	other := e
	other.ID = "other"
	other.Slots = map[string]string{string(slotQuantity): "8", string(slotNegation): "false"}
	idx.load([]semanticEntry{e, other})
	seed, exhausted := idx.quantityRestriction(e, idx.byFence[semanticFenceKey(e)], time.Now().Add(-time.Hour))
	if !exhausted || seed != nil {
		t.Fatalf("expired budget must discard even a nonempty partial seed: seed=%v exhausted=%v", seed, exhausted)
	}
}
