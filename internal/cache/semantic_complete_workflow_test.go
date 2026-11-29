package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func waitCompleteWorkflows(t *testing.T, s *semanticCache, count int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for len(s.completeWorkflows) != count {
		if time.Now().After(deadline) {
			t.Fatalf("complete workflow tickets=%d, want %d", len(s.completeWorkflows), count)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSemanticCompleteLookupV2WaitsForQuerySlot(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", nil)
	s := o.semantic
	s.sem <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() {
		done <- o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	}()
	waitCompleteWorkflows(t, s, 1)
	select {
	case result := <-done:
		t.Fatalf("complete query was cut off while waiting for owned slot: %+v", result)
	case <-time.After(70 * time.Millisecond):
	}
	<-s.sem
	select {
	case result := <-done:
		if !result.Hit || !result.DecisionComplete {
			t.Fatalf("delayed query lost its real decision: %+v", result)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("query slot wait deadlocked")
	}
	waitCompleteWorkflows(t, s, 0)
	if cap(s.completeWorkflows) != 64 || cap(s.sem) != 1 || len(s.sem) != 0 {
		t.Fatal("workflow default changed actual work slots or leaked admission")
	}
}

func TestSemanticCompleteLookupV2BoundsSameKeyWaiters(t *testing.T) {
	o, entered, _, canceled := completeLookupFixture(t, "/embed", func(opts *SemanticOptions) {
		opts.CompleteLookupMaxWorkflows = 2
	})
	s := o.semantic
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 2)
	in := stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")
	go func() { done <- o.LookupSemantic(ctx, in) }()
	completeLookupSignal(t, entered)
	go func() { done <- o.LookupSemantic(ctx, in) }()
	waitCompleteWorkflows(t, s, 2)
	observed := in
	observed.Observer = &SemanticObserver{}
	result := o.LookupSemantic(context.Background(), observed)
	if result.Hit || result.DecisionComplete || result.Reason != "stage2_admission_rejected" || result.Observation == nil {
		t.Fatalf("same-key callers escaped finite admission: %+v", result)
	}
	cancel()
	for range 2 {
		select {
		case result := <-done:
			if result.DecisionComplete || result.Failed {
				t.Fatalf("cancellation became a completed decision or service failure: %+v", result)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("canceled ticket holder did not return")
		}
	}
	completeLookupSignal(t, canceled)
	waitCompleteWorkflows(t, s, 0)
	if len(s.sem) != 0 {
		t.Fatal("canceled complete query leaked a work slot")
	}
}

func TestSemanticCompleteLookupV2ModelSlotOwnership(t *testing.T) {
	for _, stage := range []string{"embedding", "rerank"} {
		for _, end := range []string{"complete", "parent_cancel", "reset", "shutdown", "fault_timeout"} {
			t.Run(stage+"/"+end, func(t *testing.T) {
				path := ""
				if end == "fault_timeout" {
					path = "/embed"
					if stage == "rerank" {
						path = "/rerank"
					}
				}
				o, entered, _, canceled := completeLookupFixture(t, path, func(opts *SemanticOptions) {
					opts.Embedding.Timeout, opts.Reranker.Timeout = 50*time.Millisecond, 50*time.Millisecond
				})
				s := o.semantic
				// Exercise the production Qdrant dependency-admission branch;
				// this test invokes only real HTTP model work, not vector search.
				s.store = &qdrantSemanticStore{}
				s.sem <- struct{}{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if stage == "embedding" {
						_, err := s.timedEmbed(ctx, semanticEmbeddingTestQuery())
						done <- err
					} else {
						done <- s.timedRerank(ctx, "refund", []semanticCandidate{{entry: semanticEntry{Question: "refund"}}})
					}
				}()
				select {
				case err := <-done:
					t.Fatalf("slot wait consumed performance/service timeout: %v", err)
				case <-time.After(120 * time.Millisecond):
				}
				switch end {
				case "parent_cancel":
					cancel()
				case "reset":
					s.embeddingFlights.clear()
					s.rerankMemo.clear()
				case "shutdown":
					s.requestSemanticQuiesce()
				default:
					<-s.sem
				}
				if end == "fault_timeout" {
					completeLookupSignal(t, entered)
				}
				select {
				case err := <-done:
					if end == "complete" && err != nil {
						t.Fatalf("released model worker did not complete: %v", err)
					}
					if end == "fault_timeout" && !isSemanticTimeout(err) {
						t.Fatalf("actual RPC lost independent fault timeout: %v", err)
					}
					if end != "complete" && end != "fault_timeout" && !errors.Is(err, context.Canceled) {
						t.Fatalf("worker cancellation lost ownership: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("model admission did not finish or cancel")
				}
				if end == "fault_timeout" {
					completeLookupSignal(t, canceled)
				}
				if end != "complete" && end != "fault_timeout" {
					if len(s.sem) != 1 {
						t.Fatal("cancellation released another owner's work slot")
					}
					<-s.sem
				}
				if len(s.sem) != 0 {
					t.Fatal("model work leaked a slot")
				}
			})
		}
	}
}

func TestSemanticCompleteLookupV2ParallelQueriesFinish(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", func(opts *SemanticOptions) {
		opts.CompleteLookupMaxWorkflows = 6
		opts.Tuning.MaxConcurrentQueries = 2
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan SemanticLookupResult, 6)
	for range 6 {
		go func() {
			done <- o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
		}()
	}
	for range 6 {
		result := <-done
		if !result.Hit || !result.DecisionComplete {
			t.Fatalf("bounded parallel query did not complete: %+v", result)
		}
	}
	waitCompleteWorkflows(t, o.semantic, 0)
}

func TestSemanticCompleteLookupV2ResetCancelsReaderBeforeWriterLock(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", nil)
	s := o.semantic
	s.lifecycle = &semanticLifecycle{stats: SemanticLifecycleStats{Ready: true}}
	s.sem <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() {
		done <- o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	}()
	waitCompleteWorkflows(t, s, 1)
	deadline := time.Now().Add(time.Second)
	for s.lifecycle.gate.TryLock() {
		s.lifecycle.unlockGate()
		if time.Now().After(deadline) {
			t.Fatal("query did not hold the lifecycle reader")
		}
		time.Sleep(time.Millisecond)
	}
	reset := make(chan struct{})
	go func() { o.Reset(); close(reset) }()
	completeLookupSignal(t, reset)
	select {
	case result := <-done:
		if result.Hit || result.DecisionComplete || result.Failed {
			t.Fatalf("Reset delivered a stale or completed result: %+v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("Reset waited for its own uncanceled reader")
	}
	waitCompleteWorkflows(t, s, 0)
	if len(s.sem) != 1 {
		t.Fatal("Reset released another slot owner's token")
	}
	<-s.sem
	_, release, err := s.acquireCompleteWorkflow(context.Background())
	if err != nil {
		t.Fatalf("Reset did not reopen complete admission: %v", err)
	}
	release()
}

func TestSemanticCompleteLookupV2ResetPauseAndCloseOwnership(t *testing.T) {
	o, _, _, _ := completeLookupFixture(t, "", nil)
	s := o.semantic
	first := s.cancelCompleteWorkflows(false)
	second := s.cancelCompleteWorkflows(false)
	first()
	first() // A duplicate completion cannot resume the other reset.
	if _, _, err := s.acquireCompleteWorkflow(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatal("first reset resumed a still-paused admission")
	}
	s.requestSemanticQuiesce()
	second()
	if _, _, err := s.acquireCompleteWorkflow(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatal("Reset resumed a permanently closed admission")
	}
}

func TestSemanticCompleteLookupV2SharedWorkerKeepsSurvivingWaiter(t *testing.T) {
	for _, stage := range []string{"embedding", "rerank"} {
		t.Run(stage, func(t *testing.T) {
			o, _, _, _ := completeLookupFixture(t, "", func(opts *SemanticOptions) {
				opts.Embedding.Timeout, opts.Reranker.Timeout = 50*time.Millisecond, 50*time.Millisecond
			})
			s := o.semantic
			s.store = &qdrantSemanticStore{}
			s.sem <- struct{}{}
			firstCtx, cancelFirst := context.WithTimeout(context.Background(), 80*time.Millisecond)
			defer cancelFirst()
			secondCtx, cancelSecond := context.WithCancel(context.Background())
			defer cancelSecond()
			invoke := func(ctx context.Context, done chan<- error) {
				if stage == "embedding" {
					_, err := s.timedEmbed(ctx, semanticEmbeddingTestQuery())
					done <- err
				} else {
					done <- s.timedRerank(ctx, "refund", []semanticCandidate{{entry: semanticEntry{Question: "refund"}}})
				}
			}
			first, second := make(chan error, 1), make(chan error, 1)
			go invoke(firstCtx, first)
			go invoke(secondCtx, second)
			if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("waiter's own/background budget was lost: %v", err)
			}
			select {
			case err := <-second:
				t.Fatalf("early waiter deadline killed surviving shared work: %v", err)
			case <-time.After(70 * time.Millisecond):
			}
			<-s.sem
			select {
			case err := <-second:
				if err != nil {
					t.Fatalf("surviving shared model caller failed: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("shared model waiter deadlocked")
			}
			joins := s.embeddingFlights.stats.joins.Load()
			if stage == "rerank" {
				joins = s.rerankMemo.stats.joins.Load()
			}
			if joins != 1 || len(s.sem) != 0 {
				t.Fatal("test did not share one worker or leaked its slot")
			}
		})
	}
}
