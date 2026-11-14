package cache

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestSemanticDrainCompletesBacklogWithoutIdleDelay(t *testing.T) {
	s, service, store := profilePriorityTestCache(t)
	s.opts.QueryBudget = time.Hour
	s.opts.Stage1.IndexRefresh = time.Hour
	s.recordStage2Activity()

	const total = 4
	for i := 0; i < total; i++ {
		s.enqueue(stage1TestInput("tenant-a", fmt.Sprintf("drain backlog question %d", i)), []byte("answer"), "application/json")
	}

	_, done := startProfilePriorityTestWorker(t, s)
	waitSemanticFlightTest(t, func() bool {
		s.quiesceMu.Lock()
		defer s.quiesceMu.Unlock()
		return len(s.queue) == total-1 && s.poppedPending == 1
	})

	o := &Orchestrator{semantic: s}
	initial := o.RequestSemanticDrain()
	if initial.QueuedTasks != total {
		t.Fatalf("expected %d pending tasks at drain request (queued + popped), got %+v", total, initial)
	}

	awaitSemanticFlightDone(t, done)

	final := o.RequestSemanticDrain()
	if final.QueuedTasks != 0 || final.ActiveWork != 0 {
		t.Fatalf("expected zero pending/active after drain join, got %+v", final)
	}
	if gotStores := s.stores.Load(); gotStores != total {
		t.Fatalf("stores = %d, want %d", gotStores, total)
	}
	if embed, _ := service.calls(); embed != total {
		t.Fatalf("embedding calls = %d, want %d", embed, total)
	}
	store.mu.Lock()
	persisted := len(store.items)
	store.mu.Unlock()
	if persisted != total {
		t.Fatalf("persisted items = %d, want %d", persisted, total)
	}
}

func TestSemanticDrainPreservesAlreadyPoppedTask(t *testing.T) {
	s, service, _ := profilePriorityTestCache(t)
	s.opts.QueryBudget = time.Hour
	s.opts.Stage1.IndexRefresh = time.Hour
	s.opts.Tuning.MaxConcurrentQueries = 1
	s.sem = make(chan struct{}, 1)

	release, admitted := s.admitStage2(context.Background())
	if !admitted {
		t.Fatal("foreground query slot was not admitted")
	}
	s.enqueue(stage1TestInput("tenant-a", "single popped waiting task"), []byte("answer"), "application/json")

	_, done := startProfilePriorityTestWorker(t, s)
	waitSemanticFlightTest(t, func() bool {
		s.quiesceMu.Lock()
		defer s.quiesceMu.Unlock()
		return len(s.queue) == 0 && s.poppedPending == 1
	})

	o := &Orchestrator{semantic: s}
	duringWait := o.RequestSemanticDrain()
	if duringWait.QueuedTasks != 1 || duringWait.ActiveWork != 0 {
		release()
		t.Fatalf("popped task waiting for slot must remain accounted for in drain snapshot: %+v", duringWait)
	}

	release()
	awaitSemanticFlightDone(t, done)

	after := o.RequestSemanticDrain()
	if after.QueuedTasks != 0 || after.ActiveWork != 0 || s.stores.Load() != 1 {
		t.Fatalf("popped task was dropped or left unfinished: snap=%+v stores=%d", after, s.stores.Load())
	}
	if embed, _ := service.calls(); embed != 1 {
		t.Fatalf("embedding calls = %d, want 1", embed)
	}
}

func TestSemanticDrainStopsAtCanceledDeadline(t *testing.T) {
	s, _, _, started, release, canceled, _ := semanticQuiesceHTTPFixture(t)
	for i := 0; i < 3; i++ {
		s.enqueue(stage1TestInput("tenant-a", fmt.Sprintf("bounded deadline item %d", i)), []byte("answer"), "application/json")
	}

	cancel, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, started)

	o := &Orchestrator{semantic: s}
	initial := o.RequestSemanticDrain()
	if initial.ActiveWork != 1 || initial.QueuedTasks != 2 {
		close(release)
		t.Fatalf("unexpected drain request snapshot: %+v", initial)
	}

	cancel()
	awaitSemanticFlightDone(t, canceled)
	awaitSemanticFlightDone(t, done)

	final := o.RequestSemanticDrain()
	if final.ActiveWork != 0 || final.QueuedTasks != 2 {
		t.Fatalf("canceled drain must keep honest undrained backlog count: %+v", final)
	}
}

func TestSemanticDrainRejectsNewEnqueueAfterDrainRequest(t *testing.T) {
	o := &Orchestrator{semantic: &semanticCache{queue: make(chan semanticTask, 2)}}
	o.RequestSemanticDrain()
	o.StoreSemantic(stage1TestInput("tenant-a", "post-drain enqueue"), []byte("answer"), "application/json")
	if got := o.semantic.dropped.Load(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	if snap := o.RequestSemanticDrain(); snap.QueuedTasks != 0 || snap.ActiveWork != 0 {
		t.Fatalf("post-drain enqueue entered queue: %+v", snap)
	}
}

func TestSemanticQuiesceTakesPrecedenceOverDrain(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	s.enqueue(stage1TestInput("tenant-a", "retained task after quiesce"), []byte("answer"), "application/json")
	o := &Orchestrator{semantic: s}
	o.RequestSemanticQuiesce()
	o.RequestSemanticDrain()
	_, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, done)
	if snap := o.RequestSemanticQuiesce(); snap.QueuedTasks != 1 || s.stores.Load() != 0 {
		t.Fatalf("quiesce precedence violated: snap=%+v stores=%d", snap, s.stores.Load())
	}
}

func TestSemanticDrainCountsAcceptedTaskBeforePopTracking(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	s.enqueue(stage1TestInput("tenant-a", "accepted task at receive boundary"), []byte("answer"), "application/json")
	// Pause the worker at the exact boundary after receive, before pop tracking.
	<-s.queue
	o := &Orchestrator{semantic: s}
	if snap := o.RequestSemanticDrain(); snap.QueuedTasks != 1 || snap.ActiveWork != 0 {
		t.Fatalf("receive-to-admission task disappeared: %+v", snap)
	}
	o.RequestSemanticQuiesce()
	if snap := o.RequestSemanticDrain(); snap.QueuedTasks != 1 || snap.ActiveWork != 0 {
		t.Fatalf("quiesce precedence concealed unfinished drain work: %+v", snap)
	}
}

func TestSemanticDrainReportsProfileDependencyFailure(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "development dependency failure", http.StatusServiceUnavailable)
	}))
	defer failed.Close()
	s.opts.Embedding.Endpoint = failed.URL
	s.enqueue(stage1TestInput("tenant-a", "failed dependency drain"), []byte("answer"), "application/json")
	o := &Orchestrator{semantic: s}
	o.RequestSemanticDrain()
	_, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, done)
	if snap := o.RequestSemanticDrain(); snap.ProfileFailures != 1 || snap.QueuedTasks != 0 || snap.ActiveWork != 0 || s.stores.Load() != 0 {
		t.Fatalf("failed dependency was concealed: %+v stores=%d", snap, s.stores.Load())
	}
}

func TestSemanticDrainClosesConcurrentProducerAdmission(t *testing.T) {
	s, _, _ := profilePriorityTestCache(t)
	o := &Orchestrator{semantic: s}
	var producers sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		producers.Add(1)
		go func(i int) {
			defer producers.Done()
			<-start
			s.enqueue(stage1TestInput("tenant-a", fmt.Sprintf("producer %d", i)), []byte("answer"), "application/json")
		}(i)
	}
	close(start)
	o.RequestSemanticDrain()
	producers.Wait()
	queued := len(s.queue)
	if snap := o.RequestSemanticDrain(); snap.QueuedTasks != queued || int64(queued)+s.dropped.Load() != 32 {
		t.Fatalf("accepted/rejected producer accounting inconsistent: %+v queued=%d dropped=%d", snap, queued, s.dropped.Load())
	}
	s.enqueue(stage1TestInput("tenant-a", "after drain"), []byte("answer"), "application/json")
	if len(s.queue) != queued || int64(queued)+s.dropped.Load() != 33 {
		t.Fatal("new work entered after closed admission")
	}
}

func TestSemanticDrainDoesNotRepublishPreResetQueue(t *testing.T) {
	s, _, store := profilePriorityTestCache(t)
	o := &Orchestrator{semantic: s}
	s.enqueue(stage1TestInput("tenant-a", "queued before reset"), []byte("answer"), "application/json")
	s.reset()
	o.RequestSemanticDrain()
	_, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, done)
	store.mu.Lock()
	persisted := len(store.items)
	store.mu.Unlock()
	if persisted != 0 || s.stores.Load() != 0 {
		t.Fatalf("pre-Reset queued task republished: entries=%d stores=%d", persisted, s.stores.Load())
	}
}

func TestSemanticDrainDoesNotPublishResetDuringEmbedding(t *testing.T) {
	s, _, store := profilePriorityTestCache(t)
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0,0]}]}`))
	}))
	defer func() { once.Do(func() { close(release) }); server.Close() }()
	s.opts.Embedding.Endpoint = server.URL
	s.enqueue(stage1TestInput("tenant-a", "reset while embedding"), []byte("answer"), "application/json")
	_, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, started)
	s.reset()
	(&Orchestrator{semantic: s}).RequestSemanticDrain()
	once.Do(func() { close(release) })
	awaitSemanticFlightDone(t, done)
	store.mu.Lock()
	persisted := len(store.items)
	store.mu.Unlock()
	if persisted != 0 || s.stores.Load() != 0 {
		t.Fatalf("Reset during embedding was bypassed: entries=%d stores=%d", persisted, s.stores.Load())
	}
}
