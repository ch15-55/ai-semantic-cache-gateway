package cache

import (
	"encoding/json"
	"maas-smart-gateway/internal/cache/legacyguard"
	"reflect"
	"strings"
	"testing"
)

func taskViewEntry(t *testing.T, text string) semanticEntry {
	t.Helper()
	raw, _ := json.Marshal([]map[string]string{{"role": "user", "content": text}})
	normalized, err := NormalizeMessages(raw)
	if err != nil {
		t.Fatal(err)
	}
	return semanticEntryFrom(SemanticInput{NormalizedMessages: normalized, Parameters: GenerationParams{Temperature: &zeroTemp}}, "kb-r1", 128)
}

var closedTaskViewPairs = []semanticRelationTestPair{
	{"inventory", "仓库现有23件货，要补到91件，需要补货多少件？", "目标库存是91件，当前只有23件，还差多少件？", "仓库原有23件，后来又增加91件，现在总共多少件？"},
	{"ratio", "配比规则：每1毫升甲液需要5毫升乙液。已有17毫升甲液，需多少乙液？", "若乙液体积必须是甲液的5倍，甲液用了17毫升，要加多少毫升乙液？", "配比规则：每1毫升甲液需要5毫升乙液。已有17毫升乙液，需多少甲液？"},
	{"set", "只允许这些批量数量：3、12、19件。请求12件能否通过？回答时列出允许集合。", "请检查数量12是否属于允许集合[3,12,19]，并列明判定使用的集合。", "只禁止这些批量数量：3、12、19件。请求12件能否通过？回答时列出禁止集合。"},
	{"rectangle", "长方形长14毫米、宽6毫米，求面积，单位用平方毫米。", "矩形两边分别为6毫米和14毫米，请计算它的面积（平方毫米）。", "长方形长14毫米、宽6毫米，求对角线长度的平方，单位用平方毫米。"},
	{"tariff", "运费规则：首7千克收29元，超出部分每千克另收3元。包裹重19千克，总运费是多少？", "请依此计价：首7千克收29元，超出部分每千克另收3元。重量为19千克时费用合计多少？", "运费规则：首7千克收3元，超出部分每千克另收29元。包裹重19千克，总运费是多少？"},
	{"free_quota", "计费规则：前75次免费，超出部分每次收费4元。已使用103次，总费用是多少？", "使用103次，免费额度为75次，超过后按每次4元收费，求总费用。", "计费规则：前103次免费，超出部分每次收费4元。已使用75次，总费用是多少？"},
	{"necessary", "只有账户未停用且额度不少于48才允许操作。账户未停用，额度为59，是否允许？请说明判断依据。", "操作要求账户未停用并且可用额度至少48。当前账户未停用、额度59，应批准还是拒绝？说明原因。", "账户未停用且额度不少于48即可操作。账户未停用，额度为59，是否允许？请说明判断依据。"},
}

func TestClosedTaskViewPreservesIndependentEquivalentsAndRejectsChangedRoles(t *testing.T) {
	for _, pair := range closedTaskViewPairs {
		t.Run(pair.name, func(t *testing.T) {
			a, b, opposite := taskViewEntry(t, pair.source), taskViewEntry(t, pair.paraphrase), taskViewEntry(t, pair.opposite)
			if _, ok := semanticClosedTaskProjection(a); !ok {
				t.Fatal("source was not independently proved")
			}
			if _, ok := semanticClosedTaskProjection(b); !ok {
				t.Fatal("query was not independently proved")
			}
			if semanticSlotMismatch(a.Slots, b.Slots) != semanticSlotMatch || semanticSlotMismatch(b.Slots, a.Slots) != semanticSlotMatch || semanticTargetMismatch(a, b) || semanticTargetMismatch(b, a) {
				t.Fatalf("equivalent tasks failed: a=%v b=%v claims=%v/%v", a.Slots, b.Slots, claimScopeSlots(a), claimScopeSlots(b))
			}
			if semanticSlotMismatch(a.Slots, opposite.Slots) == semanticSlotMatch && !semanticTargetMismatch(a, opposite) {
				t.Fatal("changed rule passed")
			}
			idx := newSemanticIndex(DefaultStage1Options())
			a.ID = "native"
			idx.load([]semanticEntry{a})
			if got := idx.plan(b); got.Verdict != stage1Candidates {
				t.Fatalf("entry view did not reach stage1: %+v", got)
			}
		})
	}
}

func TestClosedTaskViewReprojectsLegacySlotsEvenWhenRelationIsUnchanged(t *testing.T) {
	for _, pair := range closedTaskViewPairs {
		entry := taskViewEntry(t, pair.paraphrase)
		legacy := entry
		legacy.Slots = extractSlots(semanticSafetyQuestion(entry.Question))
		legacy.Slots[string(slotTaskRelation)] = entry.Slots[string(slotTaskRelation)]
		before := cloneStringMap(legacy.Slots)
		got := semanticEntryQuestionFactSlots(legacy)
		if !reflect.DeepEqual(got, entry.Slots) {
			t.Fatalf("%s: unchanged relation retained stale slots: got=%v want=%v", pair.name, got, entry.Slots)
		}
		if !reflect.DeepEqual(before, legacy.Slots) {
			t.Fatal("reader mutated shared legacy slots")
		}
	}
}

func TestClosedTaskViewDoesNotHideConstraintsContextOrConcreteFacts(t *testing.T) {
	for _, pair := range closedTaskViewPairs {
		for _, suffix := range []string{"只返回数字。", "必须给出完整推导。", "如果额度不足则按另一规则处理。"} {
			entry := taskViewEntry(t, pair.paraphrase+suffix)
			if _, ok := semanticClosedTaskProjection(entry); ok {
				t.Fatal("task proof swallowed an extra output/logic condition")
			}
		}
		e := semanticEntry{Question: pair.paraphrase, Slots: extractSlots(pair.paraphrase), Evidence: "额外规则"}
		if _, ok := semanticClosedTaskProjection(e); ok {
			t.Fatal("projection hid external evidence")
		}
		e.Evidence, e.Session = "", "先前会话"
		if _, ok := semanticClosedTaskProjection(e); ok {
			t.Fatal("projection hid session context")
		}
	}
	e := taskViewEntry(t, closedTaskViewPairs[2].paraphrase)
	slots := cloneStringMap(e.Slots)
	slots[string(slotFact)] = "vector_collection//entry_count"
	applySemanticClosedTaskSlots(e, slots)
	if slots[string(slotFact)] != "vector_collection//entry_count" {
		t.Fatal("projection removed a concrete configuration fact")
	}
	for _, question := range []string{
		"允许的数量包括[3,12,19]，请求12件是否通过？",
		"允许集合至少有[3,12,19]，申请12件能否通过？",
		"只有库存达到91件才允许发货，当前23件，是否允许？",
		"计费规则：前75次免费，超出部分每件收费4元。已使用103次，总费用是多少？",
		"计费规则：前75次免费，超出部分每次收费4元并向上取整。已使用103次，总费用是多少？",
	} {
		if _, ok := semanticClosedTaskProjection(taskViewEntry(t, question)); ok {
			t.Fatal("open set, conditional logic, units or rounding were silently normalized")
		}
	}
}

func TestRectangleViewRequiresProvenDimensionsAndKeepsUnits(t *testing.T) {
	for _, question := range []string{
		"矩形两边分别为8厘米和8厘米，请计算它的面积（平方厘米）。",
		"矩形两边分别为1米和100厘米，请计算它的面积（平方厘米）。",
	} {
		if got := legacyguard.Relation(question); got != "?" {
			t.Fatalf("opposite equal sides were assumed adjacent: %q", got)
		}
	}
	a := taskViewEntry(t, "长方形长8厘米、宽8厘米，求面积，单位用平方厘米。")
	b := taskViewEntry(t, "矩形的两条邻边分别为8厘米和8厘米，请计算它的面积（平方厘米）。")
	if semanticSlotMismatch(a.Slots, b.Slots) != semanticSlotMatch || semanticTargetMismatch(a, b) {
		t.Fatal("explicit equal adjacent dimensions were lost")
	}
	c := taskViewEntry(t, "长方形长8毫米、宽8厘米，求面积，单位用平方厘米。")
	if semanticSlotMismatch(a.Slots, c.Slots) == semanticSlotMatch {
		t.Fatal("dimension units were decoupled from values")
	}
}

func TestClosedTaskViewRejectsUnknownContextEvenWithStoredProjection(t *testing.T) {
	q := taskViewEntry(t, closedTaskViewPairs[0].source)
	for _, change := range []func(*semanticEntry){
		func(e *semanticEntry) { e.taskContextFree = false },
		func(e *semanticEntry) { e.Session = "private prior conversation" },
		func(e *semanticEntry) { e.Evidence = "another rule" },
	} {
		e := taskViewEntry(t, closedTaskViewPairs[0].paraphrase)
		change(&e) // Keep the already projected stored slots deliberately.
		before := cloneStringMap(e.Slots)
		slots := semanticEntryQuestionFactSlots(e)
		if slots[string(slotTaskRelation)] != "?" || semanticSlotMismatch(q.Slots, slots) == semanticSlotMatch {
			t.Fatal("stored projection bypassed unknown/nonempty context")
		}
		if !reflect.DeepEqual(before, e.Slots) {
			t.Fatal("reader mutated projected payload")
		}
		metadata := semanticVectorMetadata(e)
		if metadata.Session != "" || metadata.taskContextFree {
			t.Fatal("vector metadata retained history or invented a free-context proof")
		}
		idx := newSemanticIndex(DefaultStage1Options())
		e.ID = "history"
		idx.load([]semanticEntry{e})
		if idx.entries[e.ID].taskContextFree {
			t.Fatal("index lost the nonempty-context guard")
		}
	}
}

func TestClosedTaskContextQdrantPresenceAndMetadataProof(t *testing.T) {
	want := taskViewEntry(t, closedTaskViewPairs[0].paraphrase)
	base := func() map[string]any {
		slots := map[string]any{}
		for k, v := range want.Slots {
			slots[k] = v
		}
		return map[string]any{"question": want.Question, "evidence": "", "session": "", "slots": slots, "stored_at": float64(1), "expires_at": float64(9999999999)}
	}
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any)
		free   bool
	}{
		{"legacy explicit empty", func(p map[string]any) {}, true},
		{"missing session", func(p map[string]any) { delete(p, "session") }, false},
		{"missing evidence", func(p map[string]any) { delete(p, "evidence") }, false},
		{"null session", func(p map[string]any) { p["session"] = nil }, false},
		{"history", func(p map[string]any) { p["session"] = "private history" }, false},
		{"typed proof metadata", func(p map[string]any) { delete(p, "session"); p["closed_context_free"] = true }, true},
		{"false proof", func(p map[string]any) { p["closed_context_free"] = false }, false},
		{"bad proof", func(p map[string]any) { p["closed_context_free"] = "true" }, false},
		{"proof contradicts history", func(p map[string]any) { p["closed_context_free"] = true; p["session"] = "private history" }, false},
		{"proof contradicts type", func(p map[string]any) { p["closed_context_free"] = true; p["session"] = 7 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := base()
			tc.mutate(payload)
			e, ok := qdrantEntry(payload)
			if !ok || e.taskContextFree != tc.free {
				t.Fatal("context presence/type proof was not preserved")
			}
			m := semanticVectorMetadata(e)
			if m.Session != "" || m.Value != nil || m.taskContextFree != tc.free {
				t.Fatal("metadata leaked history or changed proof")
			}
			slots := semanticEntryQuestionFactSlots(m)
			if tc.free {
				if !reflect.DeepEqual(slots, want.Slots) {
					t.Fatal("proved legacy context did not reproject")
				}
			} else if slots[string(slotTaskRelation)] != "?" {
				t.Fatal("unknown metadata borrowed a stored projection")
			}
		})
	}
}

func TestClosedTaskTargetMemoSeparatesContextProof(t *testing.T) {
	q := taskViewEntry(t, closedTaskViewPairs[0].source)
	profile := taskViewEntry(t, closedTaskViewPairs[0].paraphrase)
	m := semanticTargetMemo{query: q}
	if m.mismatch(profile) {
		t.Fatal("proved equivalent profile rejected")
	}
	unknown := profile
	unknown.taskContextFree = false
	if !m.mismatch(unknown) {
		t.Fatal("unknown history borrowed proved target memo")
	}
	history := profile
	history.Session = "prior task"
	if !m.mismatch(history) {
		t.Fatal("nonempty history borrowed no-history target memo")
	}
}

func TestClosedTaskNumericPrecisionIsBounded(t *testing.T) {
	long := strings.Repeat("9", 65)
	for _, question := range []string{
		"长方形长" + long + "厘米、宽7厘米，求面积，单位用平方厘米。",
		"把" + long + "厘米换算为毫米。",
		"开始时刻为第1天08:00，持续" + long + "分钟，求完成时刻。",
	} {
		if legacyguard.Relation(question) != "?" {
			t.Fatal("unbounded numeric operand was accepted")
		}
	}
}

func TestClosedRatioNativeAugmentGrammarHasCompleteRoleProof(t *testing.T) {
	source := taskViewEntry(t, closedTaskViewPairs[1].source)
	for _, text := range []string{
		"调色用甲液17毫升，每份甲液要搭配5份同体积乙液。请算所需乙液的毫升数。",
		"乙液用量规定为甲液的5倍；现有甲液17毫升，完成这份配方需用乙液多少毫升？",
	} {
		entry := taskViewEntry(t, text)
		if semanticSlotMismatch(source.Slots, entry.Slots) != semanticSlotMatch || semanticTargetMismatch(source, entry) || semanticTargetMismatch(entry, source) {
			t.Fatal("complete augmented ratio lost a role or unit")
		}
	}
}
