package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func completeLookupFixture(t *testing.T, blockedPath string, tweak func(*SemanticOptions)) (*Orchestrator, <-chan struct{}, chan struct{}, <-chan struct{}) {
	t.Helper()
	entered, release, canceled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var enteredOnce, canceledOnce sync.Once
	svc := &stage1CountingService{}
	svc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == blockedPath {
			enteredOnce.Do(func() { close(entered) })
			select {
			case <-release:
			case <-r.Context().Done():
				canceledOnce.Do(func() { close(canceled) })
				return
			}
		}
		switch r.URL.Path {
		case "/embed":
			_, _ = io.WriteString(w, `{"data":[{"embedding":[1,0,0]}]}`)
		case "/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":8}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(svc.Close)
	o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) {
		opts.CompleteLookup = true
		opts.SyncBudget = 20 * time.Millisecond
		opts.QueryBudget = 40 * time.Millisecond
		opts.Embedding.Timeout, opts.Reranker.Timeout = time.Second, time.Second
		opts.Tuning = DefaultSemanticTuning()
		opts.Tuning.MaxConcurrentQueries = 1 // Exercise each real stage, without optional speculation.
		opts.Tuning.MinStage2Budget = 0
		opts.Stage1.LocalBudget = time.Second
		if tweak != nil {
			tweak(opts)
		}
	})
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
	return o, entered, release, canceled
}

func completeLookupSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("complete lookup did not reach expected lifecycle event")
	}
}

func TestSemanticCompleteLookupFinishesSlowDependency(t *testing.T) {
	for _, path := range []string{"/embed", "/rerank"} {
		t.Run(path, func(t *testing.T) {
			o, entered, release, _ := completeLookupFixture(t, path, nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
			in.Observer = &SemanticObserver{}
			done := make(chan SemanticLookupResult, 1)
			go func() { done <- o.LookupSemantic(ctx, in) }()
			completeLookupSignal(t, entered)
			select {
			case result := <-done:
				t.Fatalf("performance budget cut off complete lookup: %+v", result)
			case <-time.After(150 * time.Millisecond):
			}
			close(release)
			select {
			case result := <-done:
				if !result.Hit || !result.DecisionComplete || result.Failed || result.TimedOut || string(result.Entry.Value) != "answer-100" {
					t.Fatalf("late completed lookup did not preserve hit: %+v", result)
				}
				if result.Observation == nil || result.Observation.Embedding.Status != "completed" || result.Observation.Rerank.Status != "completed" {
					t.Fatal("complete lookup lost existing stage observations")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("complete lookup did not finish after service returned")
			}
			if len(o.semantic.sem) != 0 {
				t.Fatal("completed lookup leaked its admission slot")
			}
		})
	}
}

func TestSemanticCompleteLookupPreservesCancellationAndFaultTimeout(t *testing.T) {
	for _, parentCancel := range []bool{true, false} {
		name := "dependency_timeout"
		if parentCancel {
			name = "parent_cancel"
		}
		t.Run(name, func(t *testing.T) {
			o, entered, _, canceled := completeLookupFixture(t, "/embed", func(opts *SemanticOptions) {
				if !parentCancel {
					opts.Embedding.Timeout = 150 * time.Millisecond
				}
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan SemanticLookupResult, 1)
			go func() {
				done <- o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
			}()
			completeLookupSignal(t, entered)
			if parentCancel {
				cancel()
			}
			select {
			case result := <-done:
				if result.Hit || result.DecisionComplete {
					t.Fatalf("unfinished work was reported as a decision: %+v", result)
				}
				if parentCancel && (result.Reason != "canceled" || result.Failed) {
					t.Fatalf("caller cancellation became a dependency failure: %+v", result)
				}
				if !parentCancel && (!result.Failed || !result.TimedOut || ctx.Err() != nil) {
					t.Fatalf("dependency fault timeout was disabled or canceled parent: %+v", result)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("complete lookup lost cancellation/fault exit")
			}
			completeLookupSignal(t, canceled)
			if len(o.semantic.sem) != 0 {
				t.Fatal("aborted lookup leaked its admission slot")
			}
		})
	}
}

func TestSemanticCompleteLookupDistinguishesMissFromAdmissionSkip(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", func(opts *SemanticOptions) { opts.CompleteLookupMaxWorkflows = 1 })
	miss := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 200 元吗？"))
	if miss.Hit || !miss.DecisionComplete || miss.Reason != "slot_conflict" {
		t.Fatalf("complete local proof lost MISS identity: %+v", miss)
	}
	_, release, err := o.semantic.acquireCompleteWorkflow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	skipped := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if skipped.Hit || skipped.DecisionComplete || skipped.Reason != "stage2_admission_rejected" {
		t.Fatalf("resource rejection was mislabeled complete MISS: %+v", skipped)
	}
}

func TestSemanticCompleteLookupKeepsLifecycleWaitCancelable(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	s.opts.CompleteLookup = true
	s.opts.SyncBudget = 10 * time.Millisecond
	s.opts.QueryBudget = 20 * time.Millisecond
	s.opts.Tuning.MaxConcurrentQueries = 1
	s.lifecycle.opts.PublicationWait = true
	s.lifecycle.gate.Lock()
	defer s.lifecycle.unlockGate()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() { done <- s.lookupWithLifecycle(ctx, SemanticInput{}) }()
	waitLifecycleReadSlot(t, s.lifecycle)
	select {
	case result := <-done:
		t.Fatalf("publication wait inherited a performance deadline: %+v", result)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case result := <-done:
		if result.DecisionComplete || len(s.lifecycle.readWaiters) != 0 {
			t.Fatalf("canceled publication wait leaked or declared a decision: %+v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("publication wait ignored caller cancellation")
	}
}

func TestSemanticCompleteLookupVectorWaitHasNoPerformanceDeadline(t *testing.T) {
	s := &semanticCache{opts: SemanticOptions{CompleteLookup: true, QueryBudget: 10 * time.Millisecond}, vectorSem: make(chan struct{}, 1)}
	s.vectorSem <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		release, err := s.vectorSearchAdmission()(ctx)
		if release != nil {
			release()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("already admitted vector work was cut off: %v", err)
	case <-time.After(70 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled || len(s.vectorSem) != 1 {
			t.Fatalf("vector wait lost cancellation or released another owner's slot: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("vector worker wait ignored caller cancellation")
	}
	<-s.vectorSem
}

func TestSemanticCompleteLookupSharedSearchLifecycle(t *testing.T) {
	for _, mode := range []string{"complete", "refresh", "parent_cancel", "dependency_timeout"} {
		t.Run(mode, func(t *testing.T) {
			s := newSemanticSearchTestService(t)
			s.cache.opts.CompleteLookup = true
			s.cache.opts.QueryBudget = 20 * time.Millisecond
			if mode == "dependency_timeout" {
				old := s.cache.store.(*qdrantSemanticStore)
				s.cache.store = newQdrantSemanticStore(old.opts, 150*time.Millisecond)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startSemanticSearchTest(s, ctx, semanticEmbeddingTestQuery())
			request := s.next(t)
			select {
			case result := <-done:
				t.Fatalf("shared search retained query performance deadline: %v", result.err)
			case <-time.After(70 * time.Millisecond):
			}
			switch mode {
			case "parent_cancel":
				cancel()
			case "dependency_timeout":
				// The store's independent I/O timeout still terminates a hung RPC.
			case "refresh":
				s.cache.searchFlights.refresh()
				completeLookupSignal(t, request.canceled)
				request = s.next(t)
				close(request.release)
			default:
				close(request.release)
			}
			select {
			case result := <-done:
				switch mode {
				case "parent_cancel":
					if result.err != context.Canceled {
						t.Fatalf("lost parent cancellation: %v", result.err)
					}
					completeLookupSignal(t, request.canceled)
				case "dependency_timeout":
					if !isSemanticTimeout(result.err) || ctx.Err() != nil {
						t.Fatalf("lost independent vector fault timeout: %v", result.err)
					}
					completeLookupSignal(t, request.canceled)
				default:
					if result.err != nil || len(result.result.Items) != 1 {
						t.Fatalf("complete search lost actual result: %+v", result)
					}
				}
			case <-time.After(2 * time.Second):
				t.Fatal("shared vector work lost lifecycle ownership")
			}
		})
	}
}

func TestSemanticCompleteLookupSharedSearchWaiterOwnership(t *testing.T) {
	for _, cancelLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel_last=%t", cancelLast), func(t *testing.T) {
			s := newSemanticSearchTestService(t)
			s.cache.opts.CompleteLookup = true
			s.cache.opts.QueryBudget = 20 * time.Millisecond
			firstCtx, cancelFirst := context.WithCancel(context.Background())
			defer cancelFirst()
			secondCtx, cancelSecond := context.WithCancel(context.Background())
			defer cancelSecond()
			first := startSemanticSearchTest(s, firstCtx, semanticEmbeddingTestQuery())
			request := s.next(t)
			second := startSemanticSearchTest(s, secondCtx, semanticEmbeddingTestQuery())
			waitSemanticSearchWaiters(t, s, 2)
			cancelFirst()
			if result := awaitSemanticSearchTest(t, first); result.err != context.Canceled {
				t.Fatalf("canceled waiter returned a result: %v", result.err)
			}
			waitSemanticSearchWaiters(t, s, 1)
			select {
			case <-request.canceled:
				t.Fatal("departing waiter canceled surviving shared work")
			case <-time.After(70 * time.Millisecond):
			}
			if cancelLast {
				cancelSecond()
				if result := awaitSemanticSearchTest(t, second); result.err != context.Canceled {
					t.Fatalf("last cancellation lost ownership: %v", result.err)
				}
				completeLookupSignal(t, request.canceled)
			} else {
				close(request.release)
				if result := awaitSemanticSearchTest(t, second); result.err != nil || len(result.result.Items) != 1 {
					t.Fatalf("surviving waiter failed: %+v", result)
				}
			}
			fresh := startSemanticSearchTest(s, context.Background(), semanticEmbeddingTestQuery())
			close(s.next(t).release)
			if result := awaitSemanticSearchTest(t, fresh); result.err != nil || s.calls.Load() != 2 {
				t.Fatalf("completed/canceled work leaked into a new flight: %+v", result)
			}
		})
	}
}

type completeLookupWriteBudgetStore struct {
	*stage1FakeStore
	deadline chan time.Time
}

func (s *completeLookupWriteBudgetStore) Put(ctx context.Context, _ semanticEntry) error {
	deadline, _ := ctx.Deadline()
	s.deadline <- deadline
	<-ctx.Done()
	return ctx.Err()
}

func TestSemanticCompleteLookupPreservesBackgroundWriteBudget(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", nil)
	store := &completeLookupWriteBudgetStore{stage1FakeStore: newStage1FakeStore(), deadline: make(chan time.Time, 1)}
	o.semantic.store = store
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.semantic.profile(ctx, semanticTask{in: stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"), value: []byte("answer-100"), contentType: "application/json", generation: o.semantic.profileGeneration.Load()})
	}()
	select {
	case deadline := <-store.deadline:
		if deadline.IsZero() || time.Until(deadline) > o.semantic.opts.QueryBudget {
			t.Fatal("complete lookup removed background write QueryBudget")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("background write did not run")
	}
	completeLookupSignal(t, done)
	if ctx.Err() != nil {
		t.Fatal("background budget changed its parent lifetime")
	}
}

func TestSemanticCompleteLookupDecisionEvidence(t *testing.T) {
	for _, reason := range []string{"no_candidates", "low_score", "low_margin", "target_mismatch", "dependency_error"} {
		t.Run(reason, func(t *testing.T) {
			svc := &stage1CountingService{}
			svc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reason == "dependency_error" {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if r.URL.Path == "/embed" {
					_, _ = io.WriteString(w, `{"data":[{"embedding":[1,0,0]}]}`)
					return
				}
				var request struct {
					Documents []string `json:"documents"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					return
				}
				results := make([]map[string]any, len(request.Documents))
				for i := range results {
					results[i] = map[string]any{"index": i, "relevance_score": 8}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
			}))
			defer svc.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) {
				opts.CompleteLookup = true
				opts.Tuning = DefaultSemanticTuning()
				opts.Tuning.MaxConcurrentQueries = 1
				if reason == "low_score" {
					opts.Score.Threshold = 1 // Finite logit cannot satisfy this gate.
				}
			})
			query, seed := "退款金额上限是 100 元吗？", "退款金额上限是 100 元吗？"
			if reason == "target_mismatch" {
				seed, query = zzFuncSeed, zzFuncNeg
			}
			if reason != "no_candidates" {
				first := stage1Seed(t, o, seed, "first answer")
				if reason == "low_margin" {
					second := cloneSemanticEntry(first)
					second.ID += "-competitor"
					second.Value = []byte("different answer")
					store.put(second)
					o.semantic.index.load([]semanticEntry{first, second})
				}
			}
			result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", query))
			if result.Hit || result.Reason != reason || result.DecisionComplete != (reason != "dependency_error") {
				t.Fatalf("incorrect decision completeness for %s: %+v", reason, result)
			}
		})
	}
}
