package cache

import (
	"encoding/json"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

func TestSemanticPreparedDialoguePreservesFencesAndClipping(t *testing.T) {
	messages, err := json.Marshal([]map[string]string{
		{"role": "system", "content": "请依据资料回答。所有实例必须限制并发。"},
		{"role": "user", "content": "L3 缓存如何限制并发？"},
	})
	if err != nil {
		t.Fatal(err)
	}
	in := SemanticInputFromKeyInput(KeyInput{TenantID: "tenant", Model: "model", ModelRevision: "v1", NormalizedMessages: messages, Extra: map[string]string{"capability": "a"}})
	for _, tokens := range []int{0, 1, 128} {
		for _, knowledge := range []string{"v1", "v2"} {
			fresh := in
			fresh.prepared = nil
			if !reflect.DeepEqual(semanticEntryFrom(in, knowledge, tokens), semanticEntryFrom(fresh, knowledge, tokens)) {
				t.Fatalf("prepared dialogue changed entry at tokens=%d knowledge=%s", tokens, knowledge)
			}
		}
	}
	before := semanticEntryFrom(in, "v1", 0)
	messages[0] = ' '
	if !reflect.DeepEqual(before, semanticEntryFrom(in, "v1", 0)) {
		t.Fatal("input retained caller-owned message bytes")
	}
	in.NormalizedMessages = []byte(`[{"role":"user","content":"所有实例都不可用时可以回退吗？"}]`)
	fresh := in
	fresh.prepared = nil
	after := semanticEntryFrom(in, "v1", 0)
	if reflect.DeepEqual(before, after) || !reflect.DeepEqual(after, semanticEntryFrom(fresh, "v1", 0)) {
		t.Fatal("mutated messages reused stale prepared dialogue")
	}
}

func TestSemanticPreparedSlotsDoNotAliasOrBorrowProof(t *testing.T) {
	input := stage1TestInput("tenant-a", "矩形长 3 厘米、宽 4 厘米，求面积，以平方厘米为单位。仅输出一个整数。")
	in := SemanticInputFromKeyInput(KeyInput{TenantID: input.TenantID, Model: input.Model,
		ModelRevision: input.ModelRevision, NormalizedMessages: input.NormalizedMessages})
	first := semanticEntryFrom(in, "kb-r1", 128, true)
	first.Slots[string(slotNegation)] = "changed by caller"
	for _, guarded := range []bool{true, false} {
		unprepared := in
		unprepared.prepared = nil
		got := semanticEntryFrom(in, "kb-r2", 1, guarded)
		want := semanticEntryFrom(unprepared, "kb-r2", 1, guarded)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("prepared slots changed for guarded=%t: %v versus %v", guarded, got.Slots, want.Slots)
		}
	}
}

func TestSemanticClaimProjectionMatchesFullSlotExtraction(t *testing.T) {
	texts := []string{"", "所有实例不可用时，只放行部分探测流量吗？", "核心机制是什么？", "3 个机制包括哪些？", "一条路径是什么？", "少量、唯一、完整、首块", "\xff所有机制\xfe有哪些"}
	parts := []string{"所有", "部分", "仅", "主要", "核心", "机制", "错误", "路径", "是什么", "有哪些", "3个", "三条", "一项", "不可用时", "如果", "时间", "L2", "100ms", "/health", "v1.2", "？", "\n"}
	rng := rand.New(rand.NewSource(29))
	for range 1000 {
		var text strings.Builder
		for range rng.Intn(12) {
			text.WriteString(parts[rng.Intn(len(parts))])
		}
		texts = append(texts, text.String())
	}
	for _, text := range texts {
		entry := semanticEntry{Question: text, Evidence: "所有请求必须限流。"}
		full := extractSlots(negationAssertion(semanticSafetyQuestion(entry.Question) + "\n" + entry.Evidence))
		projected := claimScopeSlots(entry)
		for _, kind := range semanticTargetConsistencyRules {
			if projected[string(kind)] != full[string(kind)] {
				t.Fatalf("claim projection changed %s for %q: %v / %v", kind, text, projected, full)
			}
		}
	}
}

func TestSemanticTargetMemoUsesCurrentCandidateText(t *testing.T) {
	query := semanticEntry{Question: "所有实例都不可用时可以回退吗？"}
	memo := semanticTargetMemo{query: query}
	entries := []semanticEntry{
		query,
		{Question: "部分实例不可用时可以回退吗？"},
		{Question: query.Question, Evidence: "所有请求必须限流。"},
		{Question: "可以回退吗？", Evidence: "部分请求必须限流。"},
	}
	for pass := 0; pass < 2; pass++ {
		for _, entry := range entries {
			if memo.mismatch(entry) != semanticTargetMismatch(query, entry) {
				t.Fatalf("cached decision differs for current candidate: %#v", entry)
			}
		}
	}
	if len(memo.results) != len(entries) {
		t.Fatal("changed question/evidence shared a memo key")
	}
}
