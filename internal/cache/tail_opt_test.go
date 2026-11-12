package cache

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSyncBudgetExpiresWithoutCancelingSharedEmbeddingWaiter(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	c := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	query := semanticEmbeddingTestQuery()
	parent, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	short, cancel := bindSyncBudget(parent, 200*time.Millisecond)
	defer cancel()
	a := startSemanticEmbeddingTest(c, short, query)
	request := service.next(t)
	b := startSemanticEmbeddingTest(c, parent, query)
	waitSemanticEmbeddingWaiters(t, c, query, 2)
	if got := awaitSemanticEmbeddingTest(t, a); !errors.Is(got.err, context.DeadlineExceeded) {
		t.Fatalf("budget did not expire: %v", got.err)
	}
	waitSemanticEmbeddingWaiters(t, c, query, 1)
	request.respond(semanticEmbeddingTestVector)
	if got := awaitSemanticEmbeddingTest(t, b); got.err != nil || got.vector[0] != 1 {
		t.Fatalf("budget canceled a live shared waiter: %+v", got)
	}
	if service.calls.Load() != 1 {
		t.Fatal("budget duplicated shared embedding work")
	}
}

func TestBindSyncBudgetDoesNotExtendCallerDeadline(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	got, stop := bindSyncBudget(parent, 20*time.Millisecond)
	defer stop()
	deadline, ok := got.Deadline()
	parentDeadline, _ := parent.Deadline()
	if !ok || !deadline.Equal(parentDeadline) {
		t.Fatal("existing caller deadline must stay in force")
	}
	long, stopLong := context.WithTimeout(context.Background(), time.Minute)
	defer stopLong()
	bounded, stopBounded := bindSyncBudget(long, 20*time.Millisecond)
	defer stopBounded()
	boundedDeadline, _ := bounded.Deadline()
	if time.Until(boundedDeadline) > 25*time.Millisecond {
		t.Fatal("a long caller deadline bypassed the total lookup budget")
	}
	fresh, stopFresh := bindSyncBudget(context.Background(), 20*time.Millisecond)
	defer stopFresh()
	if _, ok := fresh.Deadline(); !ok {
		t.Fatal("undeadlined lookup must receive the sync budget")
	}
	untouched, stopUntouched := bindSyncBudget(context.Background(), 0)
	defer stopUntouched()
	if _, ok := untouched.Deadline(); ok {
		t.Fatal("zero sync budget must not add a deadline")
	}
}

func TestMissConversionPreservesTenantAndGenerationFences(t *testing.T) {
	raw := []byte(`{"tenant_id":"tenant-a","model":"mock","model_revision":"r1","messages":[{"role":"user","content":"historical question"}],"count":5,"tail":true,"answer":"{}","parameters":{"temperature":0,"max_tokens":512,"top_p":0.9},"extra":{"max_ctx":"32768"}}`)
	p, err := ConvertMissCorpus(raw, MissConversionOptions{})
	if err != nil || len(p.Preheat) != 1 {
		t.Fatalf("conversion failed: %+v %v", p, err)
	}
	x := p.Preheat[0]
	if x.TenantID != "tenant-a" || x.Parameters.MaxTokens == nil || *x.Parameters.MaxTokens != 512 || x.Parameters.TopP == nil || x.Extra["max_ctx"] != "32768" {
		t.Fatalf("preheat lost a fence: %+v", x)
	}
}

func TestMissConversionKeepsFencesAndSkipsUnsafeRows(t *testing.T) {
	corpus := strings.Join([]string{
		`{"messages":[{"role":"user","content":"训练问题一"}],"model":"mock","model_revision":"v1","count":4,"tail":true,"cacheable":true,"fence":"ok","temperature":0,"answer":"{\"ok\":1}"}`,
		`{"messages":[{"role":"user","content":"只出现一次"}],"model":"mock","count":1,"tail":true,"fence":"ok","answer":"no"}`,
		`{"messages":[{"role":"user","content":"新问题"}],"model":"mock","count":9,"tail":true,"reason":"new","answer":"no"}`,
		`{"messages":[{"role":"user","content":"还没建索引"}],"model":"mock","count":9,"tail":true,"indexed":false,"answer":"no"}`,
		`{"messages":[{"role":"user","content":"查询忙"}],"model":"mock","count":9,"tail":true,"reason":"busy_skip","answer":"no"}`,
		`{"messages":[{"role":"user","content":"围栏拒绝"}],"model":"mock","count":9,"tail":true,"fence":"slot_conflict","answer":"no"}`,
		`{"messages":[{"role":"user","content":"温度不为零"}],"model":"mock","count":9,"tail":true,"fence":"ok","temperature":0.7,"answer":"no"}`,
		`{"messages":[{"role":"user","content":"温度默认值未知"}],"model":"mock","count":9,"tail":true,"fence":"ok","answer":"no"}`,
	}, "\n")
	plan, err := ConvertMissCorpus([]byte(corpus), MissConversionOptions{MinRepeats: 3, TailOnly: true, Policy: DefaultPolicy()})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Stats.Preheated != 1 || plan.Stats.SkippedRare != 1 || plan.Stats.SkippedNew != 1 ||
		plan.Stats.SkippedUnindexed != 1 || plan.Stats.SkippedBusy != 1 || plan.Stats.SkippedFence != 3 {
		t.Fatalf("classification changed: %+v", plan.Stats)
	}
	if strings.Contains(string(plan.Preheat[0].NormalizedMessages), "api_key") {
		t.Fatal("preheat must not invent credentials")
	}
}
