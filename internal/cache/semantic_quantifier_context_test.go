package cache

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestSemanticOutputOnlyQuantifierContext(t *testing.T) {
	for _, closing := range []string{"只需回答这一项。", "我只需要了解这一配置。"} {
		question := "L2缓存的默认有效期是多少？" + closing
		in := stage1TestInput("tenant-a", question)
		entry := semanticEntryFrom(in, "kb-r1", 128)
		if entry.Question != question || entry.Slots[string(slotQuantifier)] != "" || claimScopeValue(entry, slotQuantifier) != "" {
			t.Fatalf("generic output closing changed raw text or leaked into task claim: %+v", entry)
		}
		if semanticRawQuantifierValue(question) != "only" || !strings.Contains(semanticEmbeddingModelQuestion(entry), closing) {
			t.Fatal("model/output input must retain the original output request")
		}
	}
}

func TestSemanticOutputOnlyKeepsTaskConstraints(t *testing.T) {
	for _, tc := range []struct{ question, want string }{
		{"半开阶段只允许少量探测请求吗？只需回答这一项。", "only|some"},
		{"重排一次最多能输入多少条候选？只需回答这一项。", "once"},
		{"全部实例都不可用时只允许探测一次吗？只需回答这一项。", "all|once|only"},
		{"每次重排仅接收部分候选吗？仅需回答该配置问题。", "only|some"},
		{"L2缓存默认多久过期？只返回数字。", "only"},
		{"L2缓存默认多久过期？仅输出JSON。", "only"},
		{"L2缓存默认多久过期？只给一个结果。", "only"},
		{"L2缓存默认多久过期？仅用三个字。", "only"},
		{"L2缓存默认多久过期？仅返回第一项。", "only"},
		{"L2缓存默认多久过期？只返回名字且不带单位。", "only"},
		{"L2缓存默认多久过期？不只需回答这一项。", "only"},
		{"L2缓存默认多久过期？“只需回答这一项。”", "only"},
		{"L2缓存默认多久过期？只需回答这一项。\n附加上下文", "only"},
		{"历史记录中的L2缓存默认多久过期？只需回答这一项。", "only"},
		{"根据上一轮的设置，L2缓存默认多久过期？只需回答这一项。", "only"},
		{"根据上述证据，调用重排接口时，一次最多会带上多少条候选？只需回答这一项。", "once|only"},
		{"参照先前材料，重排一次最多能输入多少条候选？仅需回答该配置问题。", "once|only"},
		{"引用以上论述，全部实例都不可用时只允许探测一次吗？只需回答这一项。", "all|once|only"},
		{"下述信息中的L2缓存默认多久过期？我仅需要了解该配置。", "only"},
		{"L2缓存默认多久过期？只需回答这一项。L1呢？", "only"},
		{"请问：L2缓存默认多久过期？只需回答这一项。", "only"},
		{"只需回答这一项。", "only"},
		{"？只需回答这一项。", "only"},
		{"L2缓存的默认有效期是多少？仅需回答该配置问题。", "only"},
		{"L2缓存的默认有效期是多少？我仅需要了解该配置。", "only"},
	} {
		entry := semanticEntryFrom(stage1TestInput("tenant-a", tc.question), "kb-r1", 128)
		if got := entry.Slots[string(slotQuantifier)]; got != tc.want {
			t.Errorf("%q: quantifier=%q want=%q", tc.question, got, tc.want)
		}
	}
	for _, body := range []string{"当前配置的L2缓存只保存部分条目吗？", "L2缓存总是只缓存一部分请求吗？", "每批重排只允许处理部分候选吗？"} {
		if extractSlots(body)[string(slotQuantifier)] != extractSlots(body + "只需回答这一项。")[string(slotQuantifier)] {
			t.Errorf("task qualifier changed: %q", body)
		}
	}
	withEvidence := semanticEntryFrom(stage1TestInput("tenant-a", "L2缓存默认多久过期？只需回答这一项。"), "kb-r1", 128)
	withEvidence.Evidence = "历史文案只需回答这一项。"
	if got := claimScopeValue(withEvidence, slotQuantifier); got != "only" {
		t.Fatalf("evidence/context must retain conservative interpretation: %q", got)
	}
	if extractSlots("不允许仅回放缓存结果吗？只需回答这一项。")[string(slotNegation)] != "true" {
		t.Fatal("negation must remain")
	}
}

func TestSemanticOutputOnlyObservedS3StillFailsFinalGate(t *testing.T) {
	const prime = "调用重排接口时，一次最多会带上多少条候选？"
	for _, question := range []string{
		"想确认一下，针对这里正在使用的设置，调用重排接口时一批最多能提交多少条候选？只需回答这一项。",
		"想确认一下，针对这里正在使用的设置，重排接口一批处理的候选数量最多是多少？我只需要了解这一配置。",
	} {
		t.Run(question, func(t *testing.T) {
			svc := newStage1CountingService(t)
			defer svc.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, svc, store)
			defer o.RequestSemanticQuiesce()
			source := stage1Seed(t, o, prime, "verified-source")
			in := stage1TestInput("tenant-a", question)
			query := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			if query.Slots[string(slotQuantifier)] != "" || source.Slots[string(slotQuantifier)] != "once" || !semanticTargetMismatch(query, source) {
				t.Fatalf("must retain missing true-once distinction: query=%+v source=%+v", query.Slots, source.Slots)
			}
			result := o.LookupSemantic(context.Background(), in)
			if result.Hit || result.Reason != "target_mismatch" {
				t.Fatalf("output-only change must not manufacture S3 HIT: %+v", result)
			}
		})
	}
}

func TestSemanticOutputOnlyEquivalentOnceFixture(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) { opts.Score.Threshold = .55 })
	defer o.RequestSemanticQuiesce()
	const body = "重排接口一次最多能输入多少条候选？"
	stage1Seed(t, o, body, "verified-source")
	result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", body+"只需回答这一项。"))
	if !result.Hit || result.Entry == nil || string(result.Entry.Value) != "verified-source" {
		t.Fatalf("equal true-once task with generic closing must still traverse full lookup: %+v", result)
	}
	embedCalls, rankCalls := svc.calls()
	search, narrow, _ := o.semantic.store.(*stage1FakeStore).counts()
	if embedCalls == 0 || rankCalls == 0 || search+narrow == 0 {
		t.Fatalf("fixture bypassed a real dependency stage: embed=%d rank=%d search=%d", embedCalls, rankCalls, search+narrow)
	}
}

func TestSemanticOutputOnlyHistoryAndModelInputRemain(t *testing.T) {
	const question = "L2缓存默认多久过期？只需回答这一项。"
	raw, _ := json.Marshal([]map[string]string{{"role": "user", "content": "只允许少量探测一次。"}, {"role": "assistant", "content": "保留该限制。"}, {"role": "user", "content": question}})
	in := stage1TestInput("tenant-a", question)
	in.NormalizedMessages = raw
	entry := semanticEntryFrom(in, "kb-r1", 128)
	if entry.Session == "" || entry.Question != question || entry.Slots[string(slotQuantifier)] != "only" || semanticEmbeddingModelQuestion(entry) != semanticModelQuestion(question) {
		t.Fatal("history or contextual model-input guard changed")
	}
	plain := semanticEntryFrom(stage1TestInput("tenant-a", question), "kb-r1", 128)
	if normalized := semanticEmbeddingModelQuestion(plain); normalized != semanticModelQuestion(question) && !strings.Contains(normalized, "语义限定=only。") {
		t.Fatalf("existing embedding template's literal qualifier changed: %q", normalized)
	}
}

func TestSemanticOutputOnlyRawAndTaskViewsDoNotRecurse(t *testing.T) {
	const question = "L2缓存的默认有效期是多少？只需回答这一项。"
	if extractSlots(question)[string(slotQuantifier)] != "only" {
		t.Fatal("raw extractor must retain its literal quantifier")
	}
	entry := semanticEntryFrom(stage1TestInput("tenant-a", question), "kb-r1", 128)
	if entry.Slots[string(slotQuantifier)] != "" || claimScopeValue(entry, slotQuantifier) != "" || entry.Question != question {
		t.Fatalf("high-level task view did not complete with stable raw text: %+v", entry)
	}
	for _, question := range []string{"根据材料里的说明，L2缓存的默认有效期是多少？只需回答这一项。", "Given the earlier evidence, L2缓存的默认有效期是多少？只需回答这一项。", "<context>L2缓存</context>的默认有效期是多少？只需回答这一项。"} {
		entry := semanticEntryFrom(stage1TestInput("tenant-a", question), "kb-r1", 128)
		if entry.Slots[string(slotQuantifier)] != "only" || semanticTaskQuantifierQuestion(entry) != question {
			t.Errorf("not fully covered task must retain raw quantifier: %q", question)
		}
	}
}

func TestSemanticOutputOnlyEvidenceAndProfileIndexKeepOriginalData(t *testing.T) {
	const question = "L2缓存的默认有效期是多少？只需回答这一项。"
	const evidence = "只允许少量探测一次，且不允许全部通过。"
	raw, _ := json.Marshal([]map[string]string{{"role": "user", "content": question}, {"role": "tool", "content": evidence}})
	in := stage1TestInput("tenant-a", question)
	in.NormalizedMessages = raw
	entry := semanticEntryFrom(in, "kb-r1", 128)
	if entry.Evidence != evidence || semanticTaskQuantifierQuestion(entry) != question || entry.Slots[string(slotQuantifier)] != "all|once|only|some" || claimScopeValue(entry, slotQuantifier) != "all|once|only|some" {
		t.Fatalf("evidence constraints were overwritten by question scope: %+v claims=%+v", entry, claimScopeSlots(entry))
	}
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) { opts.Score.Threshold = .55 })
	defer o.RequestSemanticQuiesce()
	const value = "真实答案原文：只允许一次。only once; 不允许全部通过。"
	input := stage1TestInput("tenant-a", question)
	o.semantic.profile(context.Background(), semanticTask{in: input, value: []byte(value), contentType: "application/json"})
	entries, err := store.Load(context.Background(), 8)
	if err != nil || len(entries) != 1 {
		t.Fatalf("profile missing: %v %+v", err, entries)
	}
	source := entries[0]
	if source.Question != question || string(source.Value) != value || source.Slots[string(slotQuantifier)] != "" {
		t.Fatalf("raw profile/Value drifted or task quantifier was not applied: %+v", source)
	}
	o.semantic.index.load(entries)
	query := semanticEntryFrom(input, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	plan := o.semantic.index.plan(query)
	if len(plan.CandidateIDs) != 1 || plan.CandidateIDs[0] != source.ID {
		t.Fatalf("profile index disagrees with task view: %+v", plan)
	}
	if result := o.LookupSemantic(context.Background(), input); !result.Hit || result.Entry == nil || string(result.Entry.Value) != value {
		t.Fatalf("existing answer bytes/decision path changed: %+v", result)
	}
}
