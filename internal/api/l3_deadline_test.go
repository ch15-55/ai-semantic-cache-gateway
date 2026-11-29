package api

import (
	"context"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

// TestL3DeadlineIsScopedToTheQueryNotTheRequest 是 T-2 修复的**作用域判据**。
//
// 背景：M8 的 L3 预算门（`semanticCache.admitStage2`）要求父上下文**带 deadline**，
// 而修前 M11 传进去的是没有任何 deadline 的请求上下文 ⇒ 那道门结构上不可能触发
// （实测 `parent.Deadline() ok=false`）。修法是给 L3 查询派生一个**子上下文**并把
// 截止时刻锚在语义调用起点上。
//
// ⚠️ 这条修法有一个**致命**的错误形态：把 deadline 直接装在**主请求 ctx** 上。
// L3 预算是几十毫秒量级，而真实推理要数秒 ⇒ 那样会让**每一个正常请求**在处理到
// 数十毫秒时被取消（客户端看到取消/失败），直接违反"零客户端取消、零未完成请求"。
//
// 本用例钉住三个事实：
//
//	① 子上下文**有** deadline（否则门还是不触发）；
//	② 父上下文**没有** deadline（否则修法退化成"给全请求装 deadline"）；
//	③ 取消子上下文**不影响**父上下文（`Join`、选点、上游调用继续用父 ctx）。
func TestL3DeadlineIsScopedToTheQueryNotTheRequest(t *testing.T) {
	// 请求上下文：与生产路径同形——由 http 请求派生，只带 request_id，不带 deadline。
	reqCtx := context.Background()
	reqCtx = context.WithValue(reqCtx, ctxKeyForTest{}, "req-1")
	if _, ok := reqCtx.Deadline(); ok {
		t.Fatal("前置条件不成立：请求上下文不该有 deadline")
	}

	// 与 `handleChatCompletions` 里同一形状：锚在语义调用起点 + L3 预算。
	requestStart := time.Now()
	l3ctx, l3cancel := l3CallContext(reqCtx, requestStart, 45*time.Millisecond)

	// ① 子上下文有 deadline。
	dl, ok := l3ctx.Deadline()
	if !ok {
		t.Fatal("L3 子上下文必须有 deadline，否则 M8 的预算门仍然结构上不可能触发")
	}
	if want := requestStart.Add(45 * time.Millisecond); !dl.Equal(want) {
		t.Fatalf("deadline 应锚在语义调用起点 + 预算（%v），实际 %v", want, dl)
	}
	// ② 父上下文仍然没有 deadline —— **这是防止方案甲退化的闸门**。
	if _, ok := reqCtx.Deadline(); ok {
		t.Fatal("主请求上下文不得继承 L3 的 deadline：真实推理要数秒，" +
			"给全请求装几十毫秒的 deadline 会取消每一个正常请求")
	}

	// ③ 取消子上下文不得向上传播。
	l3cancel()
	if reqCtx.Err() != nil {
		t.Fatalf("取消 L3 子上下文把请求上下文也取消了（%v）：上游调用会因此中断", reqCtx.Err())
	}
	if l3ctx.Err() == nil {
		t.Fatal("子上下文应已被取消")
	}
	if got, _ := reqCtx.Value(ctxKeyForTest{}).(string); got != "req-1" {
		t.Fatalf("父上下文的值不得被影响，实际 %q", got)
	}
}

type ctxKeyForTest struct{}

// TestL3QueryBudgetComesFromAnExistingKey 钉住"不新增配置键"。
//
// 预算必须来自**已有的** `cache.l3.query_budget_ms`；L3 未启用 / 未配置 / 配成 0 时
// 返回 0 ⇒ 调用方**不装 deadline**，行为与引入本项之前逐位一致（也给"关掉这个
// 机制"留了一个不需要新增键的出口）。
func TestL3QueryBudgetComesFromAnExistingKey(t *testing.T) {
	s := &Server{}

	if got := s.l3QueryBudget(nil); got != 0 {
		t.Errorf("配置为 nil 时应返回 0，实际 %s", got)
	}
	if got := s.l3QueryBudget(&config.Config{}); got != 0 {
		t.Errorf("未配置 cache.l3 时应返回 0，实际 %s", got)
	}

	disabled := &config.Config{}
	disabled.Cache.L3 = &config.SemanticCacheConfig{Enabled: false, QueryBudgetMS: 45}
	if got := s.l3QueryBudget(disabled); got != 0 {
		t.Errorf("L3 未启用时应返回 0（不装 deadline），实际 %s", got)
	}

	enabled := &config.Config{}
	enabled.Cache.L3 = &config.SemanticCacheConfig{Enabled: true, QueryBudgetMS: 45}
	if got := s.l3QueryBudget(enabled); got != 45*time.Millisecond {
		t.Errorf("应取 cache.l3.query_budget_ms = 45ms，实际 %s", got)
	}

	zero := &config.Config{}
	zero.Cache.L3 = &config.SemanticCacheConfig{Enabled: true, QueryBudgetMS: 0}
	if got := s.l3QueryBudget(zero); got != 0 {
		t.Errorf("预算为 0 时应返回 0（不装 deadline），实际 %s", got)
	}
}

// TestL3BudgetGateArithmeticMatchesTheDocumentedConstruct 把"什么构造才会触发"
// 变成可判定的算术，避免验收时用一组**永远不可能触发**的构造去证明"门没生效"。
//
// 门判据（`semanticCache.admitStage2`）：`time.Until(parent.Deadline()) <
// MinStage2Budget` 即跳过第二阶段。而 `parent.Deadline() = 语义调用起点 + queryBudget`
// ⇒ 触发条件等价于：
//
//	语义查询已消耗时间 > queryBudget − minStage2Budget
//
// 因此 `query_budget_ms: 20000` + `min_stage2_budget_ms: 5000` **不可能触发**
// （需要先消耗 15 秒）；必须让两者**接近**才可判定。
func TestL3BudgetGateArithmeticMatchesTheDocumentedConstruct(t *testing.T) {
	cases := []struct {
		name            string
		query, minStage int
		elapsedMS       int
		want            bool
	}{
		{"父构造 20000/5000，已消耗 1ms", 20000, 5000, 1, false},
		{"父构造 20000/5000，已消耗 16000ms", 20000, 5000, 16000, true},
		{"可判定构造 20000/19999，已消耗 2ms", 20000, 19999, 2, true},
		{"可判定构造 20000/19999，已消耗 0ms", 20000, 19999, 0, false},
		{"示例配置 45/20，已消耗 30ms", 45, 20, 30, true},
		{"示例配置 45/20，已消耗 5ms", 45, 20, 5, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			requestStart := time.Now()
			deadline := requestStart.Add(time.Duration(c.query) * time.Millisecond)
			now := requestStart.Add(time.Duration(c.elapsedMS) * time.Millisecond)
			triggered := deadline.Sub(now) < time.Duration(c.minStage)*time.Millisecond
			if triggered != c.want {
				t.Fatalf("query=%dms min_stage2=%dms elapsed=%dms ⇒ 触发=%v，期望 %v",
					c.query, c.minStage, c.elapsedMS, triggered, c.want)
			}
		})
	}
}

func TestL3CallBudgetSurvivesPreprocessingAndPreservesCallerDeadline(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	time.Sleep(30 * time.Millisecond) // A slow body/exact lookup before L3 begins.
	child, finish := l3CallContext(parent, time.Now(), 20*time.Millisecond)
	defer finish()
	if child.Err() != nil {
		t.Fatal("preprocessing consumed the semantic call budget")
	}
	<-child.Done()
	if parent.Err() != nil {
		t.Fatal("L3 expiry canceled fallback/generation")
	}
	caller, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	bounded, end := l3CallContext(caller, time.Now(), time.Second)
	defer end()
	<-bounded.Done()
	if caller.Err() != context.DeadlineExceeded {
		t.Fatal("semantic budget bypassed caller deadline")
	}
}

func TestL3OverloadBudgetRequiresSameModelBacklog(t *testing.T) {
	fixture, _, _, _ := overlapFixture(t, &overlapTestAdapter{}, false, false)
	s, reg := queueTestServer(t, nil, nil, nil)
	s.EnableCache(fixture.Cache())
	cfg := s.cfg.Load()
	cfg.Cache.L3 = &config.SemanticCacheConfig{
		Enabled: true, QueryBudgetMS: 45, SyncBudgetMS: 60,
		OverloadQueryBudgetMS: 200, OverloadSyncBudgetMS: 230,
	}
	assertBudget := func(model string, wantQuery, wantSync time.Duration) {
		t.Helper()
		if query, syncBudget := s.l3OverloadBudgets(cfg, model); query != wantQuery || syncBudget != wantSync {
			t.Fatalf("%s budgets = %v/%v, want %v/%v", model, query, syncBudget, wantQuery, wantSync)
		}
	}
	assertBudget("m1", 0, 0)
	saturate(t, s, reg)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Scheduler().EnqueueInput(ctx, routing.OutputClassShort, 0, "m1", []byte(chatBody))
	}()
	defer func() { cancel(); <-done }()
	for !s.Scheduler().Queue().HasWaitingModel("m1") {
		select {
		case <-ctx.Done():
			t.Fatal("model waiter didn't reach routing queue")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	assertBudget("some-other-model", 0, 0)
	assertBudget("m1", 200*time.Millisecond, 230*time.Millisecond)
	cfg.Cache.L3.OverloadSyncBudgetMS = 0
	assertBudget("m1", 200*time.Millisecond, 200*time.Millisecond)
	cfg.Cache.L3.OverloadQueryBudgetMS = 0
	assertBudget("m1", 0, 0)
	cfg.Cache.L3.OverloadSyncBudgetMS = 80
	assertBudget("m1", 0, 80*time.Millisecond)
	cfg.Cache.L3.CompleteLookup = true
	assertBudget("m1", 0, 0)
}
