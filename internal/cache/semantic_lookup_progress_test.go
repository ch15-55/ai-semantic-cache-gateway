package cache

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type semanticEmptyFenceHook struct{}

func (semanticEmptyFenceHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (semanticEmptyFenceHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (semanticEmptyFenceHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "ft.search" {
			cmd.(*redis.Cmd).SetVal([]any{int64(0)})
			return nil
		}
		return next(ctx, cmd)
	}
}

func TestSemanticFenceOnlyMissDefersSlotsButKeepsTrace(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) {
		opts.Stage1.FenceOnly = true
	})
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer client.Close()
	client.AddHook(semanticEmptyFenceHook{})
	o.semantic.store = &redisSemanticStore{client: client, index: "fixture"}
	raw := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	in := SemanticInputFromKeyInput(KeyInput{TenantID: raw.TenantID, Model: raw.Model,
		ModelRevision: raw.ModelRevision, NormalizedMessages: raw.NormalizedMessages})
	plain := o.LookupSemantic(context.Background(), in)
	if plain.Hit || plain.Reason != "no_fence_entries" || in.prepared.slots != nil {
		t.Fatalf("fence-only miss did not defer slots: %+v, %v", plain, in.prepared.slots)
	}
	in.Diagnostic = &SemanticTrace{}
	traced := o.LookupSemantic(context.Background(), in)
	if traced.Hit || traced.Reason != plain.Reason || in.prepared.slots == nil {
		t.Fatalf("diagnostic fence must keep the original slots: %+v", traced)
	}
	digest := semanticDiagnosticDigest(o.semantic.entryFrom(in, false).Slots)
	for _, stage := range in.Diagnostic.Stages {
		if stage["stage"] == "query_scopes" && stage["slots_sha256"] == digest {
			return
		}
	}
	t.Fatal("diagnostic slots digest was lost")
}

func TestSemanticLookupProgressActualPlans(t *testing.T) {
	for _, tc := range []struct {
		name, tenant, question, reason string
		seed, disable, hit, network    bool
		verdict                        SemanticStage1Verdict
	}{
		{name: "candidates", tenant: "tenant-a", question: "退款金额上限是 100 元吗？", seed: true, hit: true, network: true, verdict: SemanticStage1Candidates},
		{name: "definite_miss", tenant: "tenant-b", question: "退款金额上限是 100 元吗？", seed: true, verdict: SemanticStage1DefiniteMiss, reason: "no_fence_entries"},
		{name: "cold", tenant: "tenant-a", question: "退款金额上限是 100 元吗？", network: true, verdict: SemanticStage1Escalate, reason: "index_cold"},
		{name: "disabled", tenant: "tenant-a", question: "退款金额上限是 100 元吗？", seed: true, disable: true, hit: true, network: true, verdict: SemanticStage1Escalate, reason: "stage1_disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newStage1CountingService(t)
			defer svc.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) {
				if tc.disable {
					disabled := false
					opts.Stage1.Enabled = &disabled
				}
			})
			if tc.seed {
				stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
			}
			in := stage1TestInput(tc.tenant, tc.question)
			in.Progress = NewSemanticLookupProgress()
			// No receiver runs during lookup: the optional notification cannot
			// become a new dependency or change the final cache decision.
			got := o.LookupSemantic(context.Background(), in)
			if got.Hit != tc.hit {
				t.Fatalf("hit=%v want=%v result=%+v", got.Hit, tc.hit, got)
			}
			select {
			case plan := <-in.Progress.Stage1():
				if plan.Verdict != tc.verdict || plan.Reason != tc.reason || (plan.CandidateCount > 0) != (tc.verdict == SemanticStage1Candidates) {
					t.Fatalf("plan=%+v want verdict=%s reason=%s", plan, tc.verdict, tc.reason)
				}
			default:
				t.Fatal("actual plan was not published")
			}
			select {
			case extra := <-in.Progress.Stage1():
				t.Fatalf("extra decision: %+v", extra)
			default:
			}
			embed, rerank := svc.calls()
			search, narrow, _ := store.counts()
			if (embed+rerank+search+narrow > 0) != tc.network {
				t.Fatalf("network counts embed=%d rerank=%d search=%d narrow=%d", embed, rerank, search, narrow)
			}
		})
	}
}

func TestSemanticLookupProgressBeforeDependency(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "hit", true: "dependency_error"}[fail], func(t *testing.T) {
			progress := NewSemanticLookupProgress()
			first := make(chan SemanticStage1Decision, 1)
			missing := make(chan struct{}, 1)
			release := make(chan struct{})
			var once, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			svc := &stage1CountingService{}
			svc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				once.Do(func() {
					select {
					case plan := <-progress.Stage1():
						first <- plan
					default:
						missing <- struct{}{}
					}
				})
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				if fail {
					http.Error(w, "dependency failed", http.StatusServiceUnavailable)
					return
				}
				if r.URL.Path == "/embed" {
					_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
				} else {
					_, _ = w.Write([]byte(`{"results":[{"index":0,"relevance_score":4.0}]}`))
				}
			}))
			defer svc.Close()
			defer unblock()
			o := newStage1TestCache(t, svc, newStage1FakeStore())
			stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
			in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
			in.Progress = progress
			done := make(chan SemanticLookupResult, 1)
			go func() { done <- o.LookupSemantic(context.Background(), in) }()
			select {
			case plan := <-first:
				if plan.Verdict != SemanticStage1Candidates || plan.CandidateCount != 1 {
					t.Fatalf("plan before network=%+v", plan)
				}
			case <-missing:
				t.Fatal("network began before the local plan was available")
			case <-time.After(time.Second):
				t.Fatal("no dependency request")
			}
			select {
			case got := <-done:
				t.Fatalf("plan prematurely completed lookup: %+v", got)
			default:
			}
			unblock()
			select {
			case got := <-done:
				if got.Hit == fail || (fail && got.Reason != "dependency_error") {
					t.Fatalf("final result=%+v fail=%v", got, fail)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("lookup failed to finish")
			}
		})
	}
}

func TestSemanticLookupProgressEarlyExitAndDisabled(t *testing.T) {
	var absent *SemanticLookupProgress
	var zero SemanticLookupProgress
	if absent.Stage1() != nil || zero.Stage1() != nil {
		t.Fatal("nil and zero progress must disable notification")
	}
	for _, progress := range []*SemanticLookupProgress{nil, &zero, NewSemanticLookupProgress()} {
		var disabled *Orchestrator
		got := disabled.LookupSemantic(context.Background(), SemanticInput{Progress: progress})
		if got.Hit {
			t.Fatal("disabled L3 hit")
		}
		select {
		case plan := <-progress.Stage1():
			t.Fatalf("early exit fabricated a plan: %+v", plan)
		default:
		}
	}
}

func TestSemanticLookupProgressPreplanningExit(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	o := newStage1TestCache(t, svc, newStage1FakeStore())
	for _, exact := range []bool{false, true} {
		in := stage1TestInput("tenant-a", "")
		if exact {
			in = stage1TestInput("tenant-a", "如何配置日志级别？")
		}
		in.Progress = NewSemanticLookupProgress()
		prior := LookupResult{}
		if exact {
			prior = LookupResult{Hit: true, Layer: "L1", Entry: &Entry{Value: []byte("answer")}}
		}
		got := o.LookupSemantic(context.Background(), in, prior)
		if got.Hit != exact {
			t.Fatalf("exact=%v result=%+v", exact, got)
		}
		select {
		case plan := <-in.Progress.Stage1():
			t.Fatalf("preplanning exit fabricated a plan: %+v", plan)
		default:
		}
	}
	if embed, rerank := svc.calls(); embed+rerank != 0 {
		t.Fatalf("preplanning exits called dependencies: %d/%d", embed, rerank)
	}
}

func TestSemanticLookupProgressCancellationPreserved(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	o := newStage1TestCache(t, svc, newStage1FakeStore())
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	in.Progress = NewSemanticLookupProgress()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := o.LookupSemantic(ctx, in)
	if got.Hit {
		t.Fatalf("canceled lookup hit: %+v", got)
	}
	select {
	case plan := <-in.Progress.Stage1():
		if plan.Verdict != SemanticStage1Candidates {
			t.Fatalf("canceled lookup changed the actual local plan: %+v", plan)
		}
	default:
		t.Fatal("executed local plan missing")
	}
	if embed, rerank := svc.calls(); embed+rerank != 0 {
		t.Fatalf("canceled lookup called dependencies: %d/%d", embed, rerank)
	}
}
