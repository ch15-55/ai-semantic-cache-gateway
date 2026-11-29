package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"maas-smart-gateway/internal/cache/taskast"

	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func reuseEnforceFixture(t *testing.T, review http.HandlerFunc) (*Orchestrator, SemanticInput, *atomic.Int64) {
	o, in, calls := reuseShadowFixture(t, review)
	o.semantic.reuseShadow.opts.Mode = "enforce"
	o.semantic.reuseShadow.stats.Mode = "enforce"
	return o, in, calls
}

func TestSemanticReuseEnforceReturnsActualHit(t *testing.T) {
	o, in, calls := reuseEnforceFixture(t, nil)
	in.Progress = NewSemanticLookupProgress()
	in.Diagnostic = &SemanticTrace{}
	query := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
	cached := o.semantic.store.(*stage1FakeStore).items["candidate-1"]
	if !semanticReuseEnforceSlots(query, cached) {
		t.Fatalf("fixture hard slots differ: q=%v e=%v", semanticReuseOriginalSlots(query), semanticReuseOriginalSlots(cached))
	}
	result := o.LookupSemantic(context.Background(), in)
	if !result.Hit || result.Entry == nil || result.Layer != "L3" || result.Shadow || result.Promoted || result.Reason != "reuse_verified" || calls.Load() != 1 {
		t.Fatalf("not a true verified L3 result: %+v stats=%+v", result, o.Stats().Semantic.ReuseShadow)
	}
	answer, ok := semanticReuseAnswerText(semanticEntry{Value: result.Entry.Value})
	if !ok || answer != "换算结果为 12410 毫米。" {
		t.Fatal("full cached answer not returned")
	}
	if result.Score <= 0 || result.Margin < o.semantic.opts.Score.Margin || o.Stats().Semantic.Hits != 1 || o.Stats().Semantic.Rejections["missing_slot"] != 0 {
		t.Fatal("hit accounting/score/margin incorrect")
	}
	select {
	case plan := <-in.Progress.Stage1():
		t.Fatalf("old local conclusion published before reuse result: %+v", plan)
	default:
	}
	found := false
	for _, stage := range in.Diagnostic.Stages {
		if stage["stage"] == "stage1" && stage["verdict"] == "reject" {
			found = true
		}
	}
	if !found {
		t.Fatal("actual old local rejection was hidden/fabricated")
	}
	store := o.semantic.store.(*stage1FakeStore)
	store.mu.Lock()
	entry := store.items["candidate-1"]
	store.mu.Unlock()
	result.Entry.Value[0] = 'x'
	if entry.Value[0] == 'x' {
		t.Fatal("returned bytes alias cached value")
	}
}

func TestSemanticReuseEnforceModelDeclines(t *testing.T) {
	for _, decision := range []string{"different", "unknown", "malformed", "truncated", "error"} {
		t.Run(decision, func(t *testing.T) {
			o, in, calls := reuseEnforceFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if decision == "error" {
					http.Error(w, "private error", 503)
					return
				}
				finish := "stop"
				text := fmt.Sprintf(`{"decision":%q}`, decision)
				if decision == "malformed" {
					text = "not json"
				}
				if decision == "truncated" {
					text = `{"decision":"equivalent"}`
					finish = "length"
				}
				_, _ = fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant","content":%q},"finish_reason":%q}]}`, text, finish)
			})
			result := o.LookupSemantic(context.Background(), in)
			if result.Hit || result.Entry != nil || calls.Load() != 1 || o.Stats().Semantic.Hits != 0 {
				t.Fatal("non-Equivalent response replayed")
			}
		})
	}
}

func TestSemanticReuseEnforceFinalFences(t *testing.T) {
	for _, name := range []string{"version", "reset", "quiesce", "cancel", "expiry"} {
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			o, in, _ := reuseEnforceFixture(t, func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"equivalent\"}"},"finish_reason":"stop"}]}`))
			})
			var expiresAt time.Time
			waitLimit := time.Second
			if name == "expiry" {
				// Keep the model call alive past this fixed TTL so this case
				// proves the final expiry fence, rather than a prefilter/timeout.
				o.semantic.opts.QueryBudget = 5 * time.Second
				o.semantic.opts.SyncBudget = 5 * time.Second
				o.semantic.reuseShadow.opts.Timeout = 5 * time.Second
				o.semantic.reuseShadow.verifier.options.Timeout = 5 * time.Second
				o.semantic.reuseShadow.verifier.client.Timeout = 5 * time.Second
				waitLimit = 3 * time.Second
				store := o.semantic.store.(*stage1FakeStore)
				store.mu.Lock()
				entry := store.items["candidate-1"]
				expiresAt = time.Now().Add(2 * time.Second)
				entry.ExpiresAt = expiresAt
				store.items[entry.ID] = entry
				store.mu.Unlock()
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan SemanticLookupResult, 1)
			go func() { done <- o.LookupSemantic(ctx, in) }()
			select {
			case <-entered:
			case <-time.After(waitLimit):
				t.Fatal("review not entered")
			}
			switch name {
			case "version":
				o.ActivateModelVersion("demo", "r2")
			case "reset":
				o.Reset()
			case "quiesce":
				o.RequestSemanticQuiesce()
			case "cancel":
				cancel()
			case "expiry":
				if !time.Now().Before(expiresAt) {
					t.Fatal("expiry fixture expired before review entered")
				}
				time.Sleep(time.Until(expiresAt) + time.Millisecond)
				if time.Now().Before(expiresAt) {
					t.Fatal("expiry fixture released before fixed TTL")
				}
			}
			close(release)
			select {
			case result := <-done:
				if result.Hit || result.Entry != nil || o.Stats().Semantic.Hits != 0 {
					t.Fatalf("stale/canceled answer escaped: %+v", result)
				}
				if name == "expiry" {
					stats := o.Stats().Semantic.ReuseShadow
					if result.Reason != "reuse_final_fence" || stats.Equivalent != 1 || stats.Errors != 0 || stats.Canceled != 0 {
						t.Fatalf("expiry was not rejected by final TTL fence: result=%+v stats=%+v", result, stats)
					}
				}
			case <-time.After(waitLimit):
				t.Fatal("cancellation did not finish")
			}
		})
	}
}

func TestSemanticReuseEnforceQueryBudgetAndAdmission(t *testing.T) {
	t.Run("query budget", func(t *testing.T) {
		o, in, _ := reuseEnforceFixture(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		o.semantic.opts.QueryBudget = 25 * time.Millisecond
		started := time.Now()
		result := o.LookupSemantic(context.Background(), in)
		if result.Hit || time.Since(started) > 250*time.Millisecond {
			t.Fatal("reuse escaped original query budget")
		}
	})
	t.Run("shared capacity", func(t *testing.T) {
		o, in, calls := reuseEnforceFixture(t, nil)
		for i := 0; i < cap(o.semantic.sem); i++ {
			o.semantic.sem <- struct{}{}
		}
		defer func() {
			for len(o.semantic.sem) > 0 {
				<-o.semantic.sem
			}
		}()
		result := o.LookupSemantic(context.Background(), in)
		if result.Hit || calls.Load() != 0 {
			t.Fatal("reuse bypassed original dependency capacity")
		}
	})
}

func TestSemanticReuseEnforceMarginKeepsEveryRival(t *testing.T) {
	a := semanticCandidate{entry: semanticEntry{Value: reuseShadowAnswer("A")}, score: .9}
	b := semanticCandidate{entry: semanticEntry{Value: reuseShadowAnswer("B")}, score: .5}
	c := semanticCandidate{entry: semanticEntry{Value: reuseShadowAnswer("C")}, semantic: .89}
	if margin := semanticReuseMargin([]semanticCandidate{a, b}, []semanticCandidate{c}); margin < .0099 || margin > .0101 {
		t.Fatalf("higher unranked rival was ignored: %f", margin)
	}
	c.entry.Value = reuseShadowAnswer("A")
	if margin := semanticReuseMargin([]semanticCandidate{a, b}, []semanticCandidate{c}); margin < .3999 || margin > .4001 {
		t.Fatalf("same answer became a false competitor: %f", margin)
	}
	o, in, calls := reuseEnforceFixture(t, nil)
	store := o.semantic.store.(*stage1FakeStore)
	store.mu.Lock()
	entry := store.items["candidate-1"]
	entry.ID = "candidate-2"
	entry.Value = reuseShadowAnswer("换算结果为 999 毫米。")
	store.items[entry.ID] = entry
	store.mu.Unlock()
	result := o.LookupSemantic(context.Background(), in)
	if result.Hit || calls.Load() != 0 || result.Reason != "reuse_score_or_margin" {
		t.Fatal("equal-scored rival answer did not block before model")
	}
}

func TestSemanticReuseEnforceUnsupportedBodyCannotBeWashed(t *testing.T) {
	for _, name := range []string{"hard reject", "binder failure", "unknown format", "missing task scope"} {
		t.Run(name, func(t *testing.T) {
			o, in, calls := reuseEnforceFixture(t, nil)
			question := reuseShadowQuestion
			switch name {
			case "hard reject":
				question = "矩形的长是5厘米，长是6厘米，宽是3厘米。求面积。请只答：面积为 N 平方厘米。"
			case "binder failure":
				question = "把1241厘米换成毫米。请只答：换算结果为 N 米。"
			case "unknown format":
				question = reuseTestReplace(t, question, "换算结果为 N 毫米。", "随便输出一个JSON。")
			case "missing task scope":
				question = "第九级缓存到底如何处理这项记录？"
			}
			in = semanticTestInput(in.TenantID, question)
			ast := taskast.Parse(legacyguard.SplitOutput(question).Body)
			if name == "hard reject" && !ast.HardReject {
				t.Fatalf("fixture did not prove AST HardReject: %+v", ast)
			}
			if name == "binder failure" && len(ast.Candidates) == 0 {
				t.Fatalf("fixture did not prove complete AST before binder rejection: %+v", ast)
			}
			result := o.LookupSemantic(context.Background(), in)
			if result.Hit || calls.Load() != 0 {
				t.Fatalf("non-grammar uncertainty was washed by model: %+v", result)
			}
		})
	}
}

func TestSemanticReuseEnforceRetainsOtherMissingSlots(t *testing.T) {
	for _, kind := range []semanticSlotKind{slotAmount, slotPercent, slotDuration, slotQuantity, slotUnit, slotVersion, slotDate, slotClock, slotEndpoint, slotModel, slotProduct, slotTier, slotLayerOrder, slotCacheLayer} {
		t.Run(string(kind), func(t *testing.T) {
			o, in, _ := reuseEnforceFixture(t, nil)
			q := semanticEntryFrom(in, o.semantic.opts.KnowledgeRevision, o.semantic.opts.ContextWindowTokens)
			e := o.semantic.store.(*stage1FakeStore).items["candidate-1"]
			// Actual source text creates a one-sided key; no serialized slot mutation.
			prefix := map[semanticSlotKind]string{slotAmount: "价格100元。", slotPercent: "折扣15%。", slotDuration: "等待180秒。", slotQuantity: "增加99件。", slotUnit: "数量1241 gb。", slotVersion: "版本v9。", slotDate: "在2026-11-12执行。", slotClock: "在12:34执行。", slotEndpoint: "访问/admin/cache。", slotModel: "模型Qwen27B。", slotProduct: "产品routecache。", slotTier: "等级P1。", slotLayerOrder: "先L1再L2。", slotCacheLayer: "L2缓存。"}[kind]
			q.Question = prefix + q.Question
			if semanticReuseOriginalSlots(q)[string(kind)] == "" {
				t.Fatalf("fixture lacks original key: %s", kind)
			}
			if semanticReuseEnforceSlots(q, e) {
				t.Fatalf("other key/missing constraint delegated to model: %s", kind)
			}
		})
	}
}

func TestSemanticReuseEnforceDependencyFailureAccounting(t *testing.T) {
	o, in, calls := reuseEnforceFixture(t, nil)
	o.semantic.opts.Embedding.Endpoint += "-missing"
	result := o.LookupSemantic(context.Background(), in)
	stats := o.Stats().Semantic
	if result.Hit || !result.Failed || result.TimedOut || calls.Load() != 0 || stats.Failures != 1 || stats.Rejections["dependency_error"] != 1 {
		t.Fatalf("dependency failure masked: %+v %+v", result, stats)
	}
}

func TestSemanticReuseEnforceIndependentAnswerContract(t *testing.T) {
	o, in, calls := reuseEnforceFixture(t, nil)
	store := o.semantic.store.(*stage1FakeStore)
	store.mu.Lock()
	e := store.items["candidate-1"]
	e.Value = reuseShadowAnswer("换算结果为 12410 米。")
	store.items[e.ID] = e
	store.mu.Unlock()
	result := o.LookupSemantic(context.Background(), in)
	if result.Hit || calls.Load() != 0 || result.Reason != "reuse_answer_contract" {
		t.Fatal("wrong renderer was sent to model for laundering")
	}
}

func TestSemanticReuseEnforceModeConstruction(t *testing.T) {
	for _, mode := range []string{"invalid", "enforce"} {
		t.Run(mode, func(t *testing.T) {
			semantic := SemanticOptions{ReuseShadow: SemanticReuseShadowOptions{Mode: mode}}
			if s, err := newSemanticCache(semantic); s != nil || err == nil {
				t.Fatal("disabled direct constructor accepted invalid mode")
			}
			opts := DefaultOptions()
			opts.Semantic = &semantic
			if o, err := New(opts); o != nil || err == nil {
				t.Fatal("disabled cache constructor accepted invalid mode")
			}
		})
	}
}
