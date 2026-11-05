package cache

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func TestSemanticObservationBoundedJSONAndMissing(t *testing.T) {
	if size := unsafe.Sizeof(SemanticObservation{}); size > 512 {
		t.Fatalf("snapshot bytes=%d >512", size)
	}
	if size := unsafe.Sizeof(semanticWorkObservation{}); size > 128 {
		t.Fatalf("worker facts bytes=%d >128", size)
	}
	observed := SemanticObservedDuration{NS: 9223372036854775807, Observed: true}
	phase := SemanticDependencyObservation{Mode: "refresh_retry", Status: "completed", Gate: "continuation_waiting", Caller: observed, GateWait: observed, SharedWait: observed, Work: observed, Remaining: observed, RPCObserved: true, RPCStarted: true, RPCCompleted: true}
	full := SemanticObservation{Version: 1, Admission: SemanticAdmissionObservation{Site: "embedding", Subgate: "continuation_waiting", Wait: observed, Remaining: observed}, Embedding: phase, Vector: phase, Rerank: phase}
	encoded, err := json.Marshal(full)
	if err != nil || len(encoded) > 1536 {
		t.Fatalf("snapshot JSON bytes=%d err=%v: %s", len(encoded), err, encoded)
	}
	t.Logf("snapshot=%dB, max-width scalar JSON=%dB", unsafe.Sizeof(full), len(encoded))
	full.Workflow = SemanticWorkflowObservation{Limit: 65535, ActiveKeys: 65535, Observed: true, MemoChecked: true}
	full.WorkflowPool = SemanticPoolObservation{Used: 32767, Limit: 32767, Continuations: -32768, Observed: true}
	full.RerankPool = full.WorkflowPool
	encoded, err = json.Marshal(full)
	if err != nil || len(encoded) > 1536 {
		t.Fatalf("occupancy max JSON bytes=%d err=%v", len(encoded), err)
	}
	t.Logf("max-width occupancy JSON=%dB worker facts=%dB", len(encoded), unsafe.Sizeof(semanticWorkObservation{}))
	frozenDuration := SemanticObservedDuration{NS: int64(time.Second), Observed: true}
	frozenPhase := SemanticDependencyObservation{Mode: "refresh_retry", Status: "completed", Gate: "continuation_waiting", Caller: frozenDuration, GateWait: frozenDuration, SharedWait: frozenDuration, Work: frozenDuration, Remaining: frozenDuration, RPCObserved: true}
	full.Admission.Wait, full.Admission.Remaining = frozenDuration, frozenDuration
	full.Embedding, full.Vector, full.Rerank = frozenPhase, frozenPhase, frozenPhase
	full.Workflow = SemanticWorkflowObservation{Limit: 1024, ActiveKeys: 1024, Observed: true, MemoChecked: true, MemoHit: true}
	full.WorkflowPool = SemanticPoolObservation{Used: 4, Limit: 4, Continuations: 1024, Observed: true}
	full.RerankPool = full.WorkflowPool
	encoded, err = json.Marshal(full)
	if err != nil || len(encoded) > 1536 {
		t.Fatalf("frozen-range JSON bytes=%d err=%v", len(encoded), err)
	}
	t.Logf("frozen 4/32/1024/1s range JSON=%dB", len(encoded))
	for _, tc := range []struct {
		d    SemanticObservedDuration
		want string
	}{{SemanticObservedDuration{}, "null"}, {SemanticObservedDuration{Observed: true}, "0"}} {
		got, _ := json.Marshal(tc.d)
		if string(got) != tc.want {
			t.Fatalf("duration=%s want %s", got, tc.want)
		}
	}
	encoded, _ = json.Marshal(SemanticDependencyObservation{})
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"caller_ns", "gate_wait_ns", "shared_wait_ns", "work_ns", "remaining_ns", "rpc_started", "rpc_done"} {
		if decoded[key] != nil {
			t.Fatalf("missing %s=%v", key, decoded[key])
		}
	}
}

func TestSemanticObservationAdmissionSubgates(t *testing.T) {
	ctx := context.Background()
	query := semanticEntry{Question: "query"}
	t.Run("workflow_capacity_and_cancel", func(t *testing.T) {
		var a semanticWorkflowAdmission
		var o SemanticAdmissionObservation
		release, ok := a.acquireObserved(ctx, query, 1, &o)
		if !ok || o.Subgate != "acquired" || !o.Wait.Observed || o.Remaining.Observed {
			t.Fatalf("%+v", o)
		}
		defer release()
		_, ok = a.acquireObserved(ctx, semanticEntry{Question: "other"}, 1, &o)
		if ok || o.Subgate != "capacity" {
			t.Fatalf("%+v", o)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, ok = a.acquireObserved(canceled, query, 1, &o)
		if ok || o.Subgate != "canceled" {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("budget", func(t *testing.T) {
		s := &semanticCache{opts: SemanticOptions{Tuning: SemanticTuningOptions{MinStage2Budget: time.Hour}}}
		deadline, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		var o SemanticAdmissionObservation
		if s.stage2AllowedObserved(deadline, &o) || o.Subgate != "min_budget" || !o.Remaining.Observed {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("breaker", func(t *testing.T) {
		s := &semanticCache{opts: SemanticOptions{Tuning: SemanticTuningOptions{Breaker: SemanticBreakerOptions{FailureThreshold: 1, Open: time.Hour}}}}
		s.breaker.fail(time.Now(), s.opts.Tuning.Breaker)
		var o SemanticAdmissionObservation
		if s.stage2AllowedObserved(ctx, &o) || o.Subgate != "breaker_open" {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("query_pool_timeout_and_cancel", func(t *testing.T) {
		s := &semanticCache{sem: make(chan struct{}, 1)}
		s.sem <- struct{}{}
		var o SemanticAdmissionObservation
		if _, ok := s.acquireStage2SlotObserved(ctx, true, s.sem, time.Millisecond, &o); ok || o.Subgate != "acquire_timeout" {
			t.Fatalf("%+v", o)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, ok := s.acquireStage2SlotObserved(canceled, true, s.sem, time.Second, &o); ok || o.Subgate != "canceled" {
			t.Fatalf("%+v", o)
		}
	})
	for _, tc := range []struct {
		name     string
		priority bool
		vector   bool
		gate     string
	}{
		{"embedding_priority", true, false, "continuation_waiting"},
		{"embedding_pool", false, false, "pool_full"},
		{"vector_pool", false, true, "acquire_timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &semanticCache{sem: make(chan struct{}, 1), opts: SemanticOptions{QueryBudget: time.Millisecond}, store: &qdrantSemanticStore{}}
			s.sem <- struct{}{}
			if tc.priority {
				s.dependencyContinuations.Store(1)
			}
			admission := s.embeddingDependencyAdmission()
			if tc.vector {
				s.vectorSem = make(chan struct{}, 1)
				s.vectorSem <- struct{}{}
				admission = s.vectorSearchAdmission()
			}
			workCtx, w := semanticObserveWork(ctx, true)
			_, err := acquireSemanticDependency(workCtx, []semanticDependencyAdmission{admission})
			if !errors.Is(err, errSemanticDependencyBusy) || w.phase.Gate != tc.gate || !w.phase.GateWait.Observed || w.phase.RPCStarted {
				t.Fatalf("err=%v phase=%+v", err, w.phase)
			}
		})
	}
	t.Run("continuation_timeout", func(t *testing.T) {
		s := &semanticCache{sem: make(chan struct{}, 1), opts: SemanticOptions{Tuning: SemanticTuningOptions{AcquireTimeout: time.Millisecond}}, store: &qdrantSemanticStore{}}
		s.sem <- struct{}{}
		workCtx, w := semanticObserveWork(ctx, true)
		_, err := acquireSemanticDependency(workCtx, []semanticDependencyAdmission{s.dependencyAdmission()})
		if !errors.Is(err, errSemanticDependencyBusy) || w.phase.Gate != "acquire_timeout" || s.dependencyContinuations.Load() != 0 {
			t.Fatalf("err=%v %+v", err, w.phase)
		}
	})
}

func TestSemanticObservationDirectResetAndRetiredCapacity(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	s := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	query := semanticEmbeddingTestQuery()
	s.opts.ProfileQueueCapacity = 0
	var direct SemanticDependencyObservation
	done := make(chan error, 1)
	go func() { _, err := s.timedEmbedObserved(context.Background(), query, &direct); done <- err }()
	service.next(t).respond(semanticEmbeddingTestVector)
	if err := <-done; err != nil || direct.Mode != "direct" || direct.SharedWait.Observed || !direct.Work.Observed || !direct.RPCStarted {
		t.Fatalf("err=%v %+v", err, direct)
	}
	s.opts.ProfileQueueCapacity, s.opts.TTL = 8, time.Hour
	var reset SemanticDependencyObservation
	go func() { _, err := s.timedEmbedObserved(context.Background(), query, &reset); done <- err }()
	_ = service.next(t)
	s.embeddingFlights.clear()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("reset err=%v", err)
	}
	if reset.Status != "canceled" {
		t.Fatalf("%+v", reset)
	}
	s.embeddingFlights.mu.Lock()
	memo := len(s.embeddingFlights.entries)
	s.embeddingFlights.mu.Unlock()
	if memo != 0 {
		t.Fatal("reset published stale memo")
	}

	f := semanticSearchFlights{retired: map[*semanticSearchFlight]struct{}{new(semanticSearchFlight): {}}}
	var vector SemanticDependencyObservation
	_, err := f.runObserved(context.Background(), SemanticOptions{QueryBudget: time.Second, Tuning: SemanticTuningOptions{MaxConcurrentQueries: 1}}, &qdrantSemanticStore{}, query, []float64{1}, 1, nil, &vector)
	if !errors.Is(err, errSemanticDependencyBusy) || vector.Gate != "retired_capacity" || vector.RPCStarted || !vector.RPCObserved {
		t.Fatalf("err=%v %+v", err, vector)
	}
}

func TestSemanticObservationRerankSharingMemo(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	opts.QueryBudget = time.Second
	var memo semanticRerankMemo
	var first, joined, cached SemanticDependencyObservation
	done := make(chan error, 2)
	go func() {
		done <- memo.runObserved(context.Background(), opts, "query", rerankMemoTestCandidates(), &first)
	}()
	request := service.next(t)
	go func() {
		done <- memo.runObserved(context.Background(), opts, "query", rerankMemoTestCandidates(), &joined)
	}()
	waitSemanticFlightWaiters(t, &memo, opts, "query", 2)
	request.respond(semanticFlightTestScores)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if first.Mode != "new" || joined.Mode != "join" || !joined.Work.Observed || !joined.RPCCompleted || service.calls.Load() != 1 {
		t.Fatalf("first=%+v join=%+v", first, joined)
	}
	if err := memo.runObserved(context.Background(), opts, "query", rerankMemoTestCandidates(), &cached); err != nil || cached.Mode != "memo" || cached.Work.Observed || !cached.RPCObserved || cached.RPCStarted {
		t.Fatalf("err=%v %+v", err, cached)
	}
}

func TestSemanticObservationVectorSharing(t *testing.T) {
	service := newSemanticSearchTestService(t)
	s := service.cache
	var first, joined SemanticDependencyObservation
	done := make(chan error, 2)
	query := semanticEmbeddingTestQuery()
	go func() {
		_, err := s.searchObserved(context.Background(), query, []float64{1}, 1, nil, &first)
		done <- err
	}()
	request := service.next(t)
	go func() {
		_, err := s.searchObserved(context.Background(), query, []float64{1}, 1, nil, &joined)
		done <- err
	}()
	waitSemanticFlightTest(t, func() bool {
		s.searchFlights.mu.Lock()
		defer s.searchFlights.mu.Unlock()
		for _, call := range s.searchFlights.flights {
			if call.waiters == 2 {
				return true
			}
		}
		return false
	})
	close(request.release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if first.Mode != "new" || joined.Mode != "join" || !joined.SharedWait.Observed || joined.GateWait.Observed || joined.Gate != "not_required" || !joined.Work.Observed || !joined.RPCCompleted || !joined.Caller.Observed || service.calls.Load() != 1 {
		t.Fatalf("first=%+v join=%+v", first, joined)
	}
}

func TestSemanticObservationEmbeddingSharingAndCancellation(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	s := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	s.opts.TTL = time.Hour
	query := semanticEmbeddingTestQuery()
	var first, joined SemanticDependencyObservation
	doneFirst := make(chan error, 1)
	doneJoined := make(chan error, 1)
	go func() { _, err := s.timedEmbedObserved(context.Background(), query, &first); doneFirst <- err }()
	request := service.next(t)
	go func() { _, err := s.timedEmbedObserved(context.Background(), query, &joined); doneJoined <- err }()
	waitSemanticEmbeddingWaiters(t, s, query, 2)
	request.respond(semanticEmbeddingTestVector)
	if err := <-doneFirst; err != nil {
		t.Fatal(err)
	}
	if err := <-doneJoined; err != nil {
		t.Fatal(err)
	}
	if first.Mode != "new" || joined.Mode != "join" || service.calls.Load() != 1 || !joined.SharedWait.Observed || joined.GateWait.Observed || joined.Gate != "not_required" || !joined.Work.Observed || !joined.RPCStarted || !joined.RPCCompleted {
		t.Fatalf("first=%+v joined=%+v", first, joined)
	}
	var memo SemanticDependencyObservation
	if _, err := s.timedEmbedObserved(context.Background(), query, &memo); err != nil || memo.Mode != "memo" || !memo.Caller.Observed || memo.Work.Observed || memo.GateWait.Observed || !memo.RPCObserved || memo.RPCStarted || service.calls.Load() != 1 {
		t.Fatalf("err=%v memo=%+v", err, memo)
	}

	query.Question = "canceled question"
	ctx, cancel := context.WithCancel(context.Background())
	var canceled SemanticDependencyObservation
	doneCanceled := make(chan error, 1)
	go func() { _, err := s.timedEmbedObserved(ctx, query, &canceled); doneCanceled <- err }()
	_ = service.next(t)
	workerDone := semanticEmbeddingTestDone(s, query)
	cancel()
	if err := <-doneCanceled; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	snapshot := canceled
	if snapshot.RPCObserved || snapshot.Work.Observed || snapshot.Status != "canceled" || !snapshot.SharedWait.Observed {
		t.Fatalf("partial=%+v", snapshot)
	}
	awaitSemanticFlightDone(t, workerDone)
	if !reflect.DeepEqual(snapshot, canceled) {
		t.Fatal("worker changed returned receiver")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := json.Marshal(snapshot); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
}

func TestSemanticObservationUnobservedSharedWorkStaysUnknown(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	s := &semanticCache{opts: semanticEmbeddingTestOptions(service)}
	query := semanticEmbeddingTestQuery()
	plain := startSemanticEmbeddingTest(s, context.Background(), query)
	request := service.next(t)
	var observed SemanticDependencyObservation
	done := make(chan error, 1)
	go func() { _, err := s.timedEmbedObserved(context.Background(), query, &observed); done <- err }()
	waitSemanticEmbeddingWaiters(t, s, query, 2)
	request.respond(semanticEmbeddingTestVector)
	if got := awaitSemanticEmbeddingTest(t, plain); got.err != nil {
		t.Fatal(got.err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if observed.Mode != "join" || !observed.SharedWait.Observed || observed.Work.Observed || observed.RPCObserved {
		t.Fatalf("%+v", observed)
	}
}

func TestSemanticObservationLookupOffOnEquivalent(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	o := newStage1TestCache(t, service, newStage1FakeStore())
	stage1Seed(t, o, "解释语义缓存", "verified answer")
	input := stage1TestInput("tenant-a", "解释语义缓存")
	off := o.semantic.lookup(context.Background(), input)
	if off.Observation != nil {
		t.Fatal("off allocated snapshot")
	}
	input.Observer = &SemanticObserver{}
	on := o.semantic.lookup(context.Background(), input)
	if on.Observation == nil || !on.Observation.Embedding.Caller.Observed {
		t.Fatalf("%+v", on)
	}
	on.Observation = nil
	if !reflect.DeepEqual(off, on) {
		t.Fatalf("off=%+v on=%+v", off, on)
	}
}

func TestSemanticObservationWorkflowWitnessWithIdlePool(t *testing.T) {
	s := &semanticCache{sem: make(chan struct{}, 4), opts: SemanticOptions{TTL: time.Hour, ProfileQueueCapacity: 1024}, store: &qdrantSemanticStore{}}
	ctx := context.Background()
	for _, q := range []string{"one", "two", "three", "four"} {
		release, ok := s.workflowAdmission.acquire(ctx, semanticEntry{Question: q}, 4)
		if !ok {
			t.Fatal("seed workflow rejected")
		}
		defer release()
	}
	query := semanticEmbeddingTestQuery()
	var admission SemanticAdmissionObservation
	var workflow SemanticWorkflowObservation
	var pool SemanticPoolObservation
	_, ok := s.admitSemanticLookupWorkflowObserved(ctx, &admission, &workflow, &pool, query)
	if ok || workflow.Limit != 4 || workflow.ActiveKeys != 4 || !workflow.MemoChecked || workflow.MemoHit || !workflow.Observed || !pool.Observed || pool.Used != 0 || pool.Limit != 4 {
		t.Fatalf("admission=%+v workflow=%+v pool=%+v", admission, workflow, pool)
	}
	s.embeddingFlights.remember(ctx, s.opts, query, []float64{1}, s.embeddingFlights.epoch())
	release, ok := s.admitSemanticLookupWorkflowObserved(ctx, &admission, &workflow, &pool, query)
	if !ok {
		t.Fatalf("hot workflow rejected: %+v", admission)
	}
	defer release()
	if workflow.Limit != 1024 || workflow.ActiveKeys != 4 || !workflow.MemoHit || pool.Used != 0 {
		t.Fatalf("workflow=%+v pool=%+v", workflow, pool)
	}
	if semanticPoolObservation(make(chan struct{}, 32768), 0).Observed || semanticPoolObservation(s.sem, 32768).Observed {
		t.Fatal("overflow must be unknown")
	}
	if got := semanticPoolObservation(s.sem, -1); !got.Observed || got.Continuations != -1 {
		t.Fatalf("signed anomaly lost: %+v", got)
	}
}

func TestSemanticObservationSlotsProfileAndContinuation(t *testing.T) {
	s := &semanticCache{sem: make(chan struct{}, 4), store: &qdrantSemanticStore{}}
	profile, ok := s.acquireProfileWorkObserved(context.Background(), true)
	if !ok {
		t.Fatal("profile admission failed")
	}
	workCtx, w := semanticObserveWork(context.Background(), true)
	rank, err := acquireSemanticDependency(workCtx, []semanticDependencyAdmission{s.dependencyAdmission()})
	if err != nil {
		t.Fatal(err)
	}
	if !w.pool.Observed || w.pool.Used != 2 || w.pool.Limit != 4 || w.pool.Continuations != 1 {
		t.Fatalf("pool=%+v", w.pool)
	}
	before := s.slotObservations.snapshot()
	if before == nil || before.Classes[semanticSlotProfile].Active != 1 || before.Classes[semanticSlotContinuation].Active != 1 {
		t.Fatalf("%+v", before)
	}
	rank()
	profile()
	after := s.slotObservations.snapshot()
	for _, class := range []int{semanticSlotProfile, semanticSlotContinuation} {
		got := after.Classes[class]
		if got.AcquireCalls != 1 || got.HoldStarted != 1 || got.HoldFinished != 1 || got.Active != 0 || !got.FirstCall.Observed || got.LastCall.NS < got.FirstCall.NS || got.HoldNS < 0 {
			t.Fatalf("%+v", got)
		}
	}
	if before.Classes[semanticSlotProfile].Active != 1 {
		t.Fatal("published stats mutated")
	}
	encoded, _ := json.Marshal(after)
	t.Logf("slot Stats JSON=%dB", len(encoded))
}

func TestSemanticObservationSlotCallTimestampOrder(t *testing.T) {
	t.Run("earlier_sample_published_last", func(t *testing.T) {
		var counter semanticSlotCounter
		sampled := make(chan int64)
		publishEarlier := make(chan struct{})
		done := make(chan struct{})
		go func() {
			counter.calls.Add(1)
			earlier := time.Since(semanticStage2Clock).Nanoseconds() + 1
			sampled <- earlier
			<-publishEarlier
			counter.recordCallStamp(earlier)
			close(done)
		}()
		earlier := <-sampled
		later := time.Since(semanticStage2Clock).Nanoseconds() + 1
		for later <= earlier {
			later = time.Since(semanticStage2Clock).Nanoseconds() + 1
		}
		counter.calls.Add(1)
		counter.recordCallStamp(later)
		close(publishEarlier)
		<-done
		if first, last := counter.firstCall.Load(), counter.lastCall.Load(); first != earlier || last != later || counter.calls.Load() != 2 {
			t.Fatalf("earlier_sampled=%d later_sampled=%d first=%d last=%d calls=%d", earlier, later, first, last, counter.calls.Load())
		}
		t.Logf("earlier_sampled=%d later_sampled=%d first=%d last=%d calls=2", earlier, later, counter.firstCall.Load(), counter.lastCall.Load())
	})
	t.Run("concurrent_acquisitions_use_monotonic_clock", func(t *testing.T) {
		var counters semanticSlotObservations
		var workers sync.WaitGroup
		start := make(chan struct{})
		for range 32 {
			workers.Go(func() {
				<-start
				counters.acquireCall(semanticSlotContinuation)
			})
		}
		before := time.Since(semanticStage2Clock).Nanoseconds() + 1
		close(start)
		workers.Wait()
		after := time.Since(semanticStage2Clock).Nanoseconds() + 1
		stats := counters.snapshot().Classes[semanticSlotContinuation]
		if stats.AcquireCalls != 32 || !stats.FirstCall.Observed || !stats.LastCall.Observed || stats.FirstCall.NS < before || stats.LastCall.NS > after || stats.FirstCall.NS > stats.LastCall.NS {
			t.Fatalf("clock bounds [%d,%d]: %+v", before, after, stats)
		}
	})
}

func TestSemanticObservationSlotCounterResetAndDefaultOff(t *testing.T) {
	var counters semanticSlotObservations
	old := counters.acquireCall(semanticSlotEmbedding)
	oldRelease := semanticObservedSlotRelease(func() {}, old)
	counters.current.Store(nil)
	fresh := counters.acquireCall(semanticSlotEmbedding)
	freshRelease := semanticObservedSlotRelease(func() {}, fresh)
	oldRelease()
	got := counters.snapshot()
	if got.Classes[semanticSlotEmbedding].HoldFinished != 0 || got.Classes[semanticSlotEmbedding].Active != 1 {
		t.Fatalf("old owner contaminated reset: %+v", got)
	}
	freshRelease()
	if got.Classes[semanticSlotEmbedding].Active != 1 {
		t.Fatal("snapshot mutated")
	}
	s := &semanticCache{}
	noop := func() {}
	allocs := testing.AllocsPerRun(100, func() {
		ctx, w := semanticObserveWork(context.Background(), false)
		if w != nil {
			panic("off worker observation")
		}
		s.observeSlotCall(ctx, semanticSlotEmbedding)
		semanticObservedSlotRelease(noop, nil)()
	})
	if allocs != 0 || s.slotObservations.snapshot() != nil {
		t.Fatalf("off helper allocs=%v stats=%+v", allocs, s.slotObservations.snapshot())
	}
	t.Logf("off observation helpers allocations/run=%v", allocs)
}

func TestSemanticObservationProfileMarkerDoesNotRetainSnapshot(t *testing.T) {
	s := &semanticCache{queue: make(chan semanticTask, 2)}
	in := stage1TestInput("tenant-a", "第二层共享缓存默认保留多长时间？")
	before := semanticEntryFrom(in, "knowledge", 1024)
	returned := &SemanticObservation{Version: 1}
	s.enqueue(in, []byte("answer"), "text/plain", SemanticLookupResult{Observation: returned})
	task := <-s.queue
	if task.in.Observer == nil {
		t.Fatal("actual result witness lost")
	}
	after := semanticEntryFrom(task.in, "knowledge", 1024)
	if !reflect.DeepEqual(before, after) || semanticID(before) != semanticID(after) || semanticEmbeddingModelQuestion(before) != semanticEmbeddingModelQuestion(after) {
		t.Fatal("marker changed semantic input/identity")
	}
	returned.Workflow.Limit = 99
	s.enqueue(in, []byte("answer"), "text/plain")
	if plain := <-s.queue; plain.in.Observer != nil {
		t.Fatal("observation became sticky")
	}
}

func TestSemanticObservationSpeculationOwnsOneSlotForSharedRequests(t *testing.T) {
	service := newSemanticFlightTestService(t)
	opts := rerankMemoTestOptions(service.server)
	opts.QueryBudget = time.Second
	s := &semanticCache{sem: make(chan struct{}, 4), store: &qdrantSemanticStore{}, opts: opts}
	candidates := rerankMemoTestCandidates()
	entries := []semanticEntry{candidates[0].entry, candidates[1].entry}
	speculation := s.speculateRerankBatchObserved(context.Background(), "query", entries, true)
	if speculation == nil {
		t.Fatal("speculation did not start")
	}
	defer speculation.cancel()
	request := service.next(t)
	var joined SemanticDependencyObservation
	done := make(chan error, 1)
	go func() {
		done <- s.timedRerankObserved(context.Background(), "query", rerankMemoTestCandidates(), &joined)
	}()
	waitSemanticFlightWaiters(t, &s.rerankMemo, opts, "query", 2)
	request.respond(semanticFlightTestScores)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if ok, err := speculation.apply(context.Background(), candidates); !ok || err != nil {
		t.Fatalf("apply=%v err=%v", ok, err)
	}
	stats := s.slotObservations.snapshot()
	got := stats.Classes[semanticSlotSpeculation]
	if joined.Mode != "join" || service.calls.Load() != 1 || got.HoldStarted != 1 || got.HoldFinished != 1 || got.Active != 0 || stats.Classes[semanticSlotContinuation].AcquireCalls != 0 {
		t.Fatalf("joined=%+v stats=%+v", joined, stats)
	}
}

func TestSemanticObservationCanceledWorkerReleasesObservedSlot(t *testing.T) {
	service := newSemanticEmbeddingTestService(t)
	s := &semanticCache{opts: semanticEmbeddingTestOptions(service), sem: make(chan struct{}, 4), store: &qdrantSemanticStore{}}
	query := semanticEmbeddingTestQuery()
	ctx, cancel := context.WithCancel(context.Background())
	var phase SemanticDependencyObservation
	result := make(chan error, 1)
	go func() { _, err := s.timedEmbedObserved(ctx, query, &phase); result <- err }()
	_ = service.next(t)
	done := semanticEmbeddingTestDone(s, query)
	if got := s.slotObservations.snapshot().Classes[semanticSlotEmbedding]; got.Active != 1 || got.HoldStarted != 1 || got.HoldFinished != 0 {
		t.Fatalf("before cancel=%+v", got)
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	frozen := phase
	awaitSemanticFlightDone(t, done)
	got := s.slotObservations.snapshot().Classes[semanticSlotEmbedding]
	if got.HoldStarted != 1 || got.HoldFinished != 1 || got.Active != 0 || len(s.sem) != 0 {
		t.Fatalf("cleanup=%+v pool=%d", got, len(s.sem))
	}
	if !reflect.DeepEqual(phase, frozen) {
		t.Fatal("cleanup backfilled canceled snapshot")
	}
}
