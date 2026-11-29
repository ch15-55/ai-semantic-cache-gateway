package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

func TestMultiTurnSameHistoryReusesAndDifferentHistoryCannot(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)

	anchor := "请简要说明「防火墙维护与日志审计」的七个要点。"
	rewrite := "请概括「防火墙维护与日志审计」的七个关键要点。"
	input := func(history, question string) SemanticInput {
		in := stage1TestInput("tenant-a", question)
		in.NormalizedMessages = fmt.Appendf(nil, `[{"role":"system","content":"读取会话笔记"},{"role":"user","content":"审阅防火墙维护记录"},{"role":"assistant","content":%q},{"role":"user","content":%q}]`, history, question)
		return in
	}
	stored := o.semantic.entryFrom(input("记录 A", anchor), false)
	stored.ID, stored.Vector = semanticID(stored), []float64{1, 0, 0}
	stored.Value, stored.StoredAt = []byte("A 的七个要点"), time.Now()
	stored.ExpiresAt = stored.StoredAt.Add(time.Hour)
	store.put(stored)
	o.semantic.index.load([]semanticEntry{stored})

	same := input("记录 A", rewrite)
	if entry := o.semantic.entryFrom(same, false); entry.Question != rewrite || !sameSemanticFence(entry, stored) {
		t.Fatalf("same history or final query lost: %+v", entry)
	}
	if got := o.LookupSemantic(context.Background(), same); !got.Hit || string(got.Entry.Value) != string(stored.Value) {
		t.Fatalf("rewritten question did not reuse its own history: %+v", got)
	}
	other := input("记录 B", anchor)
	if entry := o.semantic.entryFrom(other, false); sameSemanticFence(entry, stored) {
		t.Fatal("different assistant histories share a fence")
	}
	if got := o.LookupSemantic(context.Background(), other); got.Hit {
		t.Fatalf("different histories reused an answer: %+v", got)
	}
}

func TestMultiTurnRejectsUnsafeHistory(t *testing.T) {
	semantic := semanticCache{}
	for _, raw := range []string{
		`[{"role":"user","content":"first"},{"role":"assistant","content":""},{"role":"user","content":"summary"}]`,
		`[{"role":"tool","content":"changed records","tool_call_id":"write"},{"role":"user","content":"summary"}]`,
		`[{"role":"assistant","content":"called","tool_calls":[]},{"role":"user","content":"summary"}]`,
		`[{"role":"user","content":"summary"},{"role":"assistant","content":"completion prefix"}]`,
	} {
		in := SemanticInput{NormalizedMessages: json.RawMessage(raw)}
		if semantic.semanticRequestAllowed(in) {
			t.Errorf("unsafe history admitted: %s", raw)
		}
	}
}
