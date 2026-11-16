package cache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSemanticSyncBudgetIncludesLifecycleReadWait(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	l := s.lifecycle
	l.opts.PublicationWait = true
	s.opts.QueryBudget = time.Second
	s.opts.SyncBudget = 25 * time.Millisecond
	s.opts.Tuning.MaxConcurrentQueries = 1
	l.gate.Lock()
	defer l.unlockGate()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() { done <- s.lookupWithLifecycle(parent, SemanticInput{}) }()
	select {
	case result := <-done:
		if result.Hit || result.Reason != "lifecycle_mutation" || l.stats.ReadWaitCanceled != 1 || len(l.readWaiters) != 0 {
			t.Fatalf("bad bounded publication wait: result=%+v stats=%+v", result, l.stats)
		}
		if parent.Err() != nil {
			t.Fatal("L3 budget canceled its request parent")
		}
	case <-time.After(300 * time.Millisecond):
		cancel()
		<-done
		t.Fatal("lifecycle read wait bypassed the shorter sync budget")
	}
}

func TestSemanticSyncBudgetIncludesStage2Admission(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) {
		opts.SyncBudget = 25 * time.Millisecond
		opts.Tuning = DefaultSemanticTuning()
		opts.Tuning.AcquireTimeout = time.Second
		opts.Tuning.MinStage2Budget = 0
	})
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
	for i := 0; i < cap(o.semantic.sem); i++ {
		o.semantic.sem <- struct{}{}
	}
	defer func() {
		for len(o.semantic.sem) > 0 {
			<-o.semantic.sem
		}
	}()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() {
		done <- o.LookupSemantic(parent, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	}()
	select {
	case result := <-done:
		if result.Hit || result.Reason != "stage2_admission_rejected" || o.semantic.skips.budget.Load() != 1 {
			t.Fatalf("bad bounded admission: %+v", result)
		}
		if parent.Err() != nil {
			t.Fatal("L3 budget canceled its request parent")
		}
	case <-time.After(300 * time.Millisecond):
		cancel()
		<-done
		t.Fatal("stage2 admission bypassed sync budget")
	}
	if embed, rerank := svc.calls(); embed != 0 || rerank != 0 {
		t.Fatalf("rejected admission started dependency work: %d/%d", embed, rerank)
	}
}

func TestSemanticSyncBudgetCancelsSlowDependency(t *testing.T) {
	for _, path := range []string{"/embed", "/rerank"} {
		t.Run(path, func(t *testing.T) {
			started, canceled := make(chan struct{}), make(chan struct{})
			svc := &stage1CountingService{}
			svc.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.URL.Path == path {
					close(started)
					<-r.Context().Done()
					close(canceled)
					return
				}
				_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
			}))
			defer svc.Close()
			o := newStage1TestCache(t, svc, newStage1FakeStore(), func(opts *SemanticOptions) {
				opts.SyncBudget = 100 * time.Millisecond
				opts.Tuning = DefaultSemanticTuning()
				opts.Tuning.MaxConcurrentQueries = 1 // Disable optional speculation.
				opts.Tuning.MinStage2Budget = 0
			})
			stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan SemanticLookupResult, 1)
			go func() {
				done <- o.LookupSemantic(parent, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("slow dependency did not start")
			}
			select {
			case result := <-done:
				if result.Hit || !result.TimedOut || result.Reason != "timeout" {
					t.Fatalf("dependency ignored local budget: %+v", result)
				}
				if parent.Err() != nil {
					t.Fatal("local lookup deadline canceled request parent")
				}
			case <-time.After(time.Second):
				cancel()
				<-done
				t.Fatal("lookup did not return after sync budget")
			}
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("last waiter left dependency work running")
			}
		})
	}
}

type syncBudgetDeadlineStore struct {
	*stage1FakeStore
	deadline time.Time
}

func (s *syncBudgetDeadlineStore) Search(ctx context.Context, _ semanticEntry, _ []float64, _ int) (semanticSearchOutcome, error) {
	s.deadline, _ = ctx.Deadline()
	return semanticSearchOutcome{}, nil
}

func (s *syncBudgetDeadlineStore) SearchWithin(ctx context.Context, _ semanticEntry, _ []float64, _ int, _ []string) (semanticSearchOutcome, error) {
	s.deadline, _ = ctx.Deadline()
	return semanticSearchOutcome{}, nil
}

func TestSemanticSyncBudgetIsNotRestartedAfterPublicationWait(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := &syncBudgetDeadlineStore{stage1FakeStore: newStage1FakeStore()}
	o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) {
		opts.SyncBudget = time.Second
		opts.QueryBudget = 2 * time.Second
	})
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
	lifecycle, _ := lifecycleTestCache(t)
	l := lifecycle.lifecycle
	l.opts.PublicationWait = true
	o.semantic.lifecycle = l
	l.gate.Lock()
	held := true
	defer func() {
		if held {
			l.unlockGate()
		}
	}()
	done := make(chan SemanticLookupResult, 1)
	go func() {
		done <- o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	}()
	waitLifecycleReadSlot(t, l)
	entered := time.Now()
	time.Sleep(40 * time.Millisecond)
	l.unlockGate()
	held = false
	select {
	case result := <-done:
		if result.Hit || store.deadline.IsZero() || store.deadline.After(entered.Add(o.semantic.opts.SyncBudget)) {
			t.Fatalf("publication wait reset lookup budget: result=%+v deadline=%v entered=%v", result, store.deadline, entered)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lookup did not finish after publication")
	}
}

func TestSemanticSyncBudgetKeepsStage1DefiniteMissLocal(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store, func(opts *SemanticOptions) { opts.SyncBudget = time.Second })
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := o.LookupSemantic(parent, stage1TestInput("tenant-b", "退款金额上限是 100 元吗？"))
	if result.Hit || result.Reason != "no_fence_entries" || parent.Err() != nil {
		t.Fatalf("changed local miss or parent lifetime: %+v", result)
	}
	embed, rerank := svc.calls()
	search, narrow, _ := store.counts()
	if embed+rerank+search+narrow != 0 {
		t.Fatalf("local miss started dependencies: embed=%d rerank=%d search=%d narrow=%d", embed, rerank, search, narrow)
	}
}
