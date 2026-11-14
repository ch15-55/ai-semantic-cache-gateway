package cache

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func integerReuseOrchestrator(t *testing.T, url string, guard bool, store *stage1FakeStore) *Orchestrator {
	t.Helper()
	seed := newSemanticTestOrchestrator(t, url, "enforce")
	semantic := seed.semantic.opts
	semantic.ContextWindowTokens, semantic.ChunkTokens, semantic.ChunkOverlapTokens = 32768, 2048, 256
	semantic.MaxEntries = 64
	semantic.Score.Threshold, semantic.Score.Margin = .7, .06
	semantic.RerankCandidates = 2
	semantic.AnswerGuard = SemanticAnswerGuardOptions{Enabled: guard, MaxAnswerBytes: 4096}
	semantic.Stage1 = DefaultStage1Options()
	semantic.Stage1.LocalBudget = 10 * time.Millisecond
	opts := DefaultOptions()
	opts.Semantic = &semantic
	o, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	o.semantic.store = store
	return o
}

func integerReuseWorker(t *testing.T, o *Orchestrator) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); o.RunSemantic(ctx) }()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("semantic worker did not join")
		}
	}
}

func integerReuseWait(t *testing.T, check func() bool) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("development profile/index did not become ready")
}

func TestGuardedIntegerReusePipeline(t *testing.T) {
	for _, tc := range []struct{ name, source, target, answer string }{
		{"area", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出一个整数。", "矩形长9厘米、宽14厘米，求面积，以平方厘米为单位。仅输出一个整数。", "126"},
		{"perimeter", "矩形长13厘米、宽7厘米，求周长，以厘米为单位。只返回整数。", "矩形长7厘米、宽13厘米，求周长，以厘米为单位。只返回整数。", "40"},
		{"mixed_units", "矩形长1.6米、宽25厘米，求面积，以平方厘米为单位。仅输出整数。", "矩形长25厘米、宽1.6米，求面积，以平方厘米为单位。仅输出整数。", "4000"},
		{"diagonal_squared", "矩形长8厘米、宽15厘米，求对角线平方，以平方厘米为单位。只输出一个整数。", "矩形长15厘米、宽8厘米，求对角线平方，以平方厘米为单位。只输出一个整数。", "289"},
	} {
		for _, guard := range []bool{false, true} {
			mode := "off"
			if guard {
				mode = "guard"
			}
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				service := semanticTestService(t)
				defer service.Close()
				store := newStage1FakeStore()
				o := integerReuseOrchestrator(t, service.URL, guard, store)
				stop := integerReuseWorker(t, o)
				source, target := semanticTestInput("integer-development", tc.source), semanticTestInput("integer-development", tc.target)
				value := reuseShadowAnswer(tc.answer)
				o.StoreSemantic(source, value, "application/json")
				integerReuseWait(t, func() bool { return o.semantic.stores.Load() == 1 && o.semantic.index.stats().Entries == 1 })
				result := o.LookupSemantic(context.Background(), target)
				t.Logf("guard=%v learned=%d result_hit=%v reason=%s", guard, o.semantic.stores.Load(), result.Hit, result.Reason)
				if result.Hit != guard {
					t.Errorf("paraphrase hit=%v want=%v reason=%s", result.Hit, guard, result.Reason)
				}
				if result.Hit && string(result.Entry.Value) != string(value) {
					t.Error("wrong response reused")
				}
				stop()
				// Persistence drops all private capabilities. Known empty history is
				// preserved explicitly, as the native payload does; facts are rederived.
				store.mu.Lock()
				for id, entry := range store.items {
					raw, _ := json.Marshal(entry)
					var cold semanticEntry
					_ = json.Unmarshal(raw, &cold)
					cold.taskContextFree = entry.taskContextFree
					store.items[id] = cold
				}
				store.mu.Unlock()
				recovered := integerReuseOrchestrator(t, service.URL, guard, store)
				stopRecovered := integerReuseWorker(t, recovered)
				defer stopRecovered()
				integerReuseWait(t, func() bool {
					return recovered.semantic.index.stats().Ready && recovered.semantic.index.stats().Entries == 1
				})
				result = recovered.LookupSemantic(context.Background(), target)
				if result.Hit != guard {
					t.Errorf("restart paraphrase hit=%v want=%v reason=%s", result.Hit, guard, result.Reason)
				}
				if guard {
					off := integerReuseOrchestrator(t, service.URL, false, store)
					stopOff := integerReuseWorker(t, off)
					integerReuseWait(t, func() bool { return off.semantic.index.stats().Ready && off.semantic.index.stats().Entries == 1 })
					if off.LookupSemantic(context.Background(), target).Hit {
						t.Error("persisted slots enabled a disabled proof capability")
					}
					stopOff()
				}
				other := semanticTestInput("other-tenant", tc.target)
				if recovered.LookupSemantic(context.Background(), other).Hit {
					t.Fatal("cross tenant reuse")
				}
				changed := semanticTestInput("integer-development", strings.Replace(tc.target, "以平方厘米为单位", "以平方毫米为单位", 1))
				if changed.NormalizedMessages != nil && tc.name != "perimeter" && recovered.LookupSemantic(context.Background(), changed).Hit {
					t.Fatal("output unit conflict reused")
				}
				if tc.name == "area" {
					for _, question := range []string{
						"矩形长21厘米、宽6厘米，求面积，以平方厘米为单位。仅输出一个整数。",
						"矩形长14厘米、宽9厘米，求面积。仅输出一个整数。",
						"矩形长14厘米、宽9厘米，求面积，以平方厘米为单位，将结果增加1。仅输出一个整数。",
					} {
						if recovered.LookupSemantic(context.Background(), semanticTestInput("integer-development", question)).Hit {
							t.Fatal("same-result different facts or incomplete body was reused")
						}
					}
				}
			})
		}
	}
}
