package cache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type semanticQuiesceLoadStore struct {
	*stage1FakeStore
	started  chan struct{}
	release  chan struct{}
	canceled chan struct{}
}

func (s *semanticQuiesceLoadStore) Load(ctx context.Context, _ int) ([]semanticEntry, error) {
	close(s.started)
	select {
	case <-s.release:
		return nil, nil
	case <-ctx.Done():
		close(s.canceled)
		return nil, ctx.Err()
	}
}

func TestSemanticQuiesceNilAndStickyBeforeRun(t *testing.T) {
	var absent *Orchestrator
	if got := absent.RequestSemanticQuiesce(); got != (SemanticQuiesceSnapshot{}) {
		t.Fatal("nil orchestrator did not return an empty snapshot")
	}
	store := newStage1FakeStore()
	s := &semanticCache{store: store, queue: make(chan semanticTask, 2)}
	s.queue <- semanticTask{value: []byte("first queued")}
	s.queue <- semanticTask{value: []byte("second queued")}
	o := &Orchestrator{semantic: s}
	var requests sync.WaitGroup
	for i := 0; i < 8; i++ {
		requests.Add(1)
		go func() {
			defer requests.Done()
			if got := o.RequestSemanticQuiesce(); got.QueuedTasks != 2 || got.ActiveWork != 0 {
				t.Errorf("unexpected concurrent snapshot: %+v", got)
			}
		}()
	}
	requests.Wait()
	done := make(chan struct{})
	go func() { defer close(done); o.RunSemantic(context.Background()) }()
	awaitSemanticFlightDone(t, done)
	if _, _, loads := store.counts(); loads != 0 {
		t.Fatal("a delayed original worker started after quiesce")
	}
	o.StoreSemantic(stage1TestInput("tenant-a", "如何配置日志级别？"), []byte("too late"), "application/json")
	if got := o.RequestSemanticQuiesce(); got.QueuedTasks != 2 || got.ActiveWork != 0 || s.dropped.Load() != 1 {
		t.Fatalf("quiesce was not sticky or enqueue became blocking: %+v", got)
	}
}

func TestSemanticQuiesceAdmittedMetadataFinishes(t *testing.T) {
	store := &semanticQuiesceLoadStore{stage1FakeStore: newStage1FakeStore(),
		started: make(chan struct{}), release: make(chan struct{}), canceled: make(chan struct{})}
	stage1 := DefaultStage1Options()
	stage1.IndexRefresh = time.Hour
	s := &semanticCache{store: store, queue: make(chan semanticTask, 2), index: newSemanticIndex(stage1),
		opts: SemanticOptions{Stage1: stage1, QueryBudget: time.Second}}
	s.queue <- semanticTask{value: []byte("pending")}
	o := &Orchestrator{semantic: s}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); o.RunSemantic(ctx) }()
	awaitSemanticFlightDone(t, store.started)
	if got := o.RequestSemanticQuiesce(); got.ActiveWork != 1 || got.QueuedTasks != 1 {
		t.Fatalf("admitted metadata did not appear in the request snapshot: %+v", got)
	}
	select {
	case <-store.canceled:
		t.Fatal("quiesce canceled an admitted original metadata read")
	case <-done:
		t.Fatal("worker joined before its admitted metadata read finished")
	default:
	}
	close(store.release)
	awaitSemanticFlightDone(t, done)
	if got := o.RequestSemanticQuiesce(); got.ActiveWork != 0 || got.QueuedTasks != 1 || ctx.Err() != nil {
		t.Fatalf("metadata completion drained queued work or canceled the parent: %+v", got)
	}
}

type semanticQuiesceHTTPStore struct {
	*stage1FakeStore
	url string
}

func (s *semanticQuiesceHTTPStore) Put(ctx context.Context, entry semanticEntry) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, s.url, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return errors.New("synthetic profile write failed")
	}
	if _, err = io.Copy(io.Discard, response.Body); err != nil {
		return err
	}
	return s.stage1FakeStore.Put(ctx, entry)
}

func semanticQuiesceHTTPFixture(t *testing.T) (*semanticCache, *stage1CountingService, *stage1FakeStore, <-chan struct{}, chan<- struct{}, <-chan struct{}, *atomic.Int32) {
	t.Helper()
	s, embedding, store := profilePriorityTestCache(t)
	s.opts.QueryBudget = time.Second
	s.opts.Stage1.IndexRefresh = time.Hour
	started, release, canceled, cleanup := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			close(canceled)
		case <-cleanup:
		}
	}))
	t.Cleanup(func() { close(cleanup); server.Close() })
	s.store = &semanticQuiesceHTTPStore{stage1FakeStore: store, url: server.URL}
	return s, embedding, store, started, release, canceled, calls
}

func TestSemanticQuiesceAdmittedProfileRPCFinishes(t *testing.T) {
	s, embedding, store, started, release, canceled, calls := semanticQuiesceHTTPFixture(t)
	s.enqueue(stage1TestInput("tenant-a", "opaque shutdown work item one"), []byte("first answer"), "application/json")
	s.enqueue(stage1TestInput("tenant-a", "opaque shutdown work item two"), []byte("pending answer"), "application/json")
	_, done := startProfilePriorityTestWorker(t, s)
	awaitSemanticFlightDone(t, started)
	o := &Orchestrator{semantic: s}
	if got := o.RequestSemanticQuiesce(); got.ActiveWork != 1 || got.QueuedTasks != 1 {
		t.Fatalf("actual original profile RPC not registered: %+v", got)
	}
	select {
	case <-canceled:
		t.Fatal("quiesce aborted the original HTTP write")
	case <-done:
		t.Fatal("worker returned while original HTTP write remained admitted")
	default:
	}
	close(release)
	awaitSemanticFlightDone(t, done)
	if got := o.RequestSemanticQuiesce(); got.ActiveWork != 0 || got.QueuedTasks != 1 || s.stores.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("drain started pending learning or lost admitted learning: %+v", got)
	}
	if embed, _ := embedding.calls(); embed != 1 {
		t.Fatal("pending profile sent another embedding request")
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.items) != 1 {
		t.Fatal("original write did not persist exactly its admitted task")
	}
}

func TestSemanticQuiesceForceCancelAfterJoinTimeout(t *testing.T) {
	for _, mode := range []string{"legacy_context", "quiesce_timeout"} {
		t.Run(mode, func(t *testing.T) {
			s, _, _, started, _, canceled, calls := semanticQuiesceHTTPFixture(t)
			s.enqueue(stage1TestInput("tenant-a", "opaque blocked shutdown work"), []byte("answer"), "application/json")
			cancel, done := startProfilePriorityTestWorker(t, s)
			awaitSemanticFlightDone(t, started)
			if mode == "quiesce_timeout" {
				if got := (&Orchestrator{semantic: s}).RequestSemanticQuiesce(); got.ActiveWork != 1 {
					t.Fatal("blocked original work was not admitted")
				}
				join, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer stop()
				select {
				case <-done:
					t.Fatal("bounded join falsely succeeded before work completed")
				case <-join.Done():
				}
			}
			cancel()
			awaitSemanticFlightDone(t, done)
			awaitSemanticFlightDone(t, canceled)
			if got := (&Orchestrator{semantic: s}).RequestSemanticQuiesce(); got.ActiveWork != 0 || s.stores.Load() != 0 || calls.Load() != 1 {
				t.Fatalf("force-cancel published work or leaked admission: %+v", got)
			}
		})
	}
}

func TestSemanticQuiesceWakesProfileAdmissionAndTick(t *testing.T) {
	t.Run("waiting", func(t *testing.T) {
		s, service, _ := profilePriorityTestCache(t)
		s.opts.QueryBudget = time.Hour
		s.opts.Stage1.IndexRefresh = time.Hour
		release, ok := s.admitStage2(context.Background())
		if !ok {
			t.Fatal("foreground query was not admitted")
		}
		defer release()
		s.enqueue(stage1TestInput("tenant-a", "unadmitted waiting work"), []byte("answer"), "application/json")
		_, done := startProfilePriorityTestWorker(t, s)
		waitSemanticFlightTest(t, func() bool { return len(s.queue) == 0 })
		if got := (&Orchestrator{semantic: s}).RequestSemanticQuiesce(); got.ActiveWork != 0 {
			t.Fatal("claimed but unadmitted work was mislabeled active")
		}
		awaitSemanticFlightDone(t, done)
		if embed, _ := service.calls(); embed != 0 || s.stores.Load() != 0 || len(s.sem) != 1 {
			t.Fatal("quiesce started waiting work or released another owner's slot")
		}
	})
	t.Run("ready_refresh_tick", func(t *testing.T) {
		s, _, store := profilePriorityTestCache(t)
		enabled := true
		s.opts.Stage1.Enabled = &enabled
		s.opts.Stage1.IndexRefresh = time.Hour
		s.opts.QueryBudget = time.Hour
		release, ok := s.admitStage2(context.Background())
		if !ok {
			t.Fatal("foreground query was not admitted")
		}
		defer release()
		tick := make(chan time.Time, 1)
		tick <- time.Now()
		(&Orchestrator{semantic: s}).RequestSemanticQuiesce()
		if release, ok := s.acquireProfileWork(context.Background(), tick); ok {
			release()
			t.Fatal("ready tick/capacity bypassed sticky quiesce")
		}
		if _, _, loads := store.counts(); loads != 0 {
			t.Fatal("quiesce started another metadata read")
		}
	})
}

func TestSemanticQuiesceAdmissionLinearizesWithRequest(t *testing.T) {
	for i := 0; i < 32; i++ {
		s := &semanticCache{queue: make(chan semanticTask, 1)}
		o := &Orchestrator{semantic: s}
		start, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		allowed := make(chan bool, 1)
		go func() {
			defer close(done)
			<-start
			allowed <- s.doSemanticWork(func() { <-release })
		}()
		close(start)
		snapshot := o.RequestSemanticQuiesce()
		close(release)
		awaitSemanticFlightDone(t, done)
		admitted := <-allowed
		if (snapshot.ActiveWork == 1) != admitted || snapshot.ActiveWork < 0 || snapshot.ActiveWork > 1 {
			t.Fatalf("work admission was not linearized with quiesce: %+v admitted=%v", snapshot, admitted)
		}
		if s.doSemanticWork(func() { t.Fatal("post-quiesce work executed") }) {
			t.Fatal("sticky quiesce admitted another unit")
		}
		if final := o.RequestSemanticQuiesce(); final.ActiveWork != 0 {
			t.Fatalf("admitted original unit did not leave: %+v", final)
		}
	}
}
