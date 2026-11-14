package cache

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestSemanticProfileBacklogSharesDeferralAndPersistsUnderQueries(t *testing.T) {
	s, service, store := profilePriorityTestCache(t)
	s.opts.QueryBudget = 100 * time.Millisecond
	s.opts.Tuning.MaxConcurrentQueries = 3
	s.sem = make(chan struct{}, 3)
	release, ok := s.admitStage2(context.Background())
	if !ok {
		t.Fatal("foreground work was not admitted")
	}
	defer release()
	const tasks = 32
	s.opts.ProfileQueueCapacity = tasks
	s.queue = make(chan semanticTask, tasks)
	for i := range tasks {
		s.enqueue(stage1TestInput("tenant-a", fmt.Sprintf("后台完整画像任务%d", i)), []byte(fmt.Sprintf("answer %d", i)), "application/json")
	}
	_, done := startProfilePriorityTestWorker(t, s)
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for s.stores.Load() != tasks {
		select {
		case <-deadline.C:
			t.Fatalf("per-task deferral starved a nonempty backlog: stores=%d queued=%d", s.stores.Load(), len(s.queue))
		case <-poll.C:
		}
	}
	if got := s.requestSemanticQuiesce(); got.QueuedTasks != 0 {
		t.Fatalf("successful stores did not consume the real backlog: %+v", got)
	}
	awaitSemanticFlightDone(t, done)
	if s.dropped.Load() != 0 || len(s.sem) != 1 {
		t.Fatal("learning dropped work or consumed the foreground owner's slot")
	}
	if calls, _ := service.calls(); calls != tasks {
		t.Fatalf("not every real task embedded: %d", calls)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.items) != tasks {
		t.Fatalf("queue consumption was not real persistence: %d", len(store.items))
	}
}

// The context schedules cancellation at an exact local build checkpoint,
// without races against a wall-clock sleep or a test hook in production.
type semanticIndexCheckpointContext struct {
	context.Context
	calls, at int
	action    func()
}

func (c *semanticIndexCheckpointContext) Err() error {
	c.calls++
	if c.calls == c.at {
		c.action()
	}
	return c.Context.Err()
}

func semanticTailIndexEntries(count int) []semanticEntry {
	entries := make([]semanticEntry, count)
	for i := range entries {
		entries[i] = semanticEntry{ID: fmt.Sprintf("entry-%05d", i), Question: "不可由索引推出答案的完整元数据", Slots: map[string]string{"source": "original"}}
	}
	return entries
}

func TestSemanticIndexBuildCancellationRetainsCompleteSnapshot(t *testing.T) {
	for _, mode := range []string{"context", "quiesce"} {
		t.Run(mode, func(t *testing.T) {
			x := newSemanticIndex(DefaultStage1Options())
			x.load(semanticTailIndexEntries(1))
			before := x.stats()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := make(chan struct{})
			checkpoint := &semanticIndexCheckpointContext{Context: ctx, at: 8, action: cancel}
			if mode == "quiesce" {
				checkpoint.action = func() { close(stop) }
			}
			if x.loadContext(checkpoint, semanticTailIndexEntries(33000), stop) {
				t.Fatal("canceled 33k rebuild published an incomplete snapshot")
			}
			if checkpoint.calls > 9 || x.stats().Entries != before.Entries || !x.stats().Ready {
				t.Fatal("local rebuild ignored cancellation or destroyed the old complete snapshot")
			}
		})
	}
}

func TestSemanticIndexBuildResetRejectsOldGeneration(t *testing.T) {
	x := newSemanticIndex(DefaultStage1Options())
	x.load(semanticTailIndexEntries(1))
	checkpoint := &semanticIndexCheckpointContext{Context: context.Background(), at: 8, action: x.reset}
	if x.loadContext(checkpoint, semanticTailIndexEntries(16), nil) {
		t.Fatal("pre-Reset build published into the new generation")
	}
	if got := x.stats(); got.Ready || got.Entries != 0 {
		t.Fatalf("Reset resurrected a stale index: %+v", got)
	}
}

type semanticHeldResetLoader struct {
	*stage1FakeStore
	started, release chan struct{}
	entries          []semanticEntry
}

func (s *semanticHeldResetLoader) Load(ctx context.Context, _ int) ([]semanticEntry, error) {
	entries := append([]semanticEntry(nil), s.entries...)
	close(s.started)
	select {
	case <-s.release:
		return entries, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSemanticIndexRefreshResetDuringLoadRejectsOldRPC(t *testing.T) {
	for _, published := range []bool{false, true} {
		t.Run(fmt.Sprintf("new_snapshot_%t", published), func(t *testing.T) {
			service, store := newStage1CountingService(t), newStage1FakeStore()
			t.Cleanup(service.Close)
			s := newStage1TestCache(t, service, store, func(opts *SemanticOptions) {
				opts.Stage1.IndexRefresh = time.Hour
				opts.DisableVectorSnapshotWarm = true
			}).semantic
			loader := &semanticHeldResetLoader{stage1FakeStore: store, started: make(chan struct{}),
				release: make(chan struct{}), entries: semanticTailIndexEntries(2)}
			s.store = loader
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			t.Cleanup(func() { cancel(); awaitSemanticFlightDone(t, done) })
			go func() { defer close(done); s.warmIndex(ctx) }()
			awaitSemanticFlightDone(t, loader.started)
			s.reset()
			if published {
				entry := semanticTailIndexEntries(1)[0]
				entry.ID = "new-generation"
				s.index.load([]semanticEntry{entry})
			}
			s.index.mu.RLock()
			before := s.index.refreshedAt
			s.index.mu.RUnlock()
			close(loader.release)
			awaitSemanticFlightDone(t, done)
			got := s.index.stats()
			if got.Ready != published || got.Entries != map[bool]int{false: 0, true: 1}[published] {
				t.Fatalf("old metadata RPC overwrote Reset/new generation: %+v", got)
			}
			s.index.mu.RLock()
			defer s.index.mu.RUnlock()
			if !s.index.refreshedAt.Equal(before) {
				t.Fatal("old metadata RPC refreshed the new generation's freshness")
			}
			if published {
				if _, ok := s.index.entries["new-generation"]; !ok {
					t.Fatal("old metadata completion replaced a newer complete snapshot")
				}
			}
		})
	}
}

type semanticCompletedLoadBarrier struct {
	*stage1FakeStore
	completed, release chan struct{}
	loadContext        context.Context
	entries            []semanticEntry
}

func (s *semanticCompletedLoadBarrier) Load(ctx context.Context, _ int) ([]semanticEntry, error) {
	// The complete metadata result already exists. Hold its return separately
	// to make expiry of the I/O-only child context deterministic.
	entries := append([]semanticEntry(nil), s.entries...)
	s.loadContext = ctx
	close(s.completed)
	<-s.release
	return entries, nil
}

func TestSemanticIndexRefreshBuildUsesOwnedContext(t *testing.T) {
	for _, terminal := range []string{"owned_alive", "owned_canceled", "quiesce", "reset"} {
		t.Run(terminal, func(t *testing.T) {
			service, store := newStage1CountingService(t), newStage1FakeStore()
			t.Cleanup(service.Close)
			s := newStage1TestCache(t, service, store, func(opts *SemanticOptions) {
				opts.Stage1.IndexRefresh = 5 * time.Millisecond
				opts.DisableVectorSnapshotWarm = true
			}).semantic
			loader := &semanticCompletedLoadBarrier{stage1FakeStore: store, completed: make(chan struct{}),
				release: make(chan struct{}), entries: semanticTailIndexEntries(16)}
			s.store = loader
			parent, cancel := context.WithCancel(context.Background())
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(loader.release) }) }
			done := make(chan struct{})
			t.Cleanup(func() { cancel(); release(); awaitSemanticFlightDone(t, done) })
			go func() { defer close(done); s.warmIndex(parent) }()
			awaitSemanticFlightDone(t, loader.completed)
			awaitSemanticFlightDone(t, loader.loadContext.Done())
			if loader.loadContext.Err() != context.DeadlineExceeded || parent.Err() != nil {
				t.Fatal("fixture did not expire only the metadata child's deadline")
			}
			switch terminal {
			case "owned_canceled":
				cancel()
			case "quiesce":
				s.requestSemanticQuiesce()
			case "reset":
				s.reset()
			}
			release()
			awaitSemanticFlightDone(t, done)
			got := s.index.stats()
			if terminal == "owned_alive" {
				if !got.Ready || got.Entries != len(loader.entries) || parent.Err() != nil {
					t.Fatalf("expired I/O child prevented a complete owned CPU build: %+v", got)
				}
			} else if got.Ready || got.Entries != 0 {
				t.Fatalf("%s published after its ownership ended: %+v", terminal, got)
			}
		})
	}
}

func TestSemanticIndexRefreshReusesOnlyIdenticalDerivation(t *testing.T) {
	base := semanticEntryFrom(stage1TestInput("tenant-a", "一段绳子长1241厘米，把它换算成毫米，只返回精确整数结果。"), "knowledge", 32768)
	base.ID = "anchor"
	x := newSemanticIndex(DefaultStage1Options())
	x.load([]semanticEntry{base})
	old := x.entries[base.ID]
	x.load([]semanticEntry{base})
	if fmt.Sprintf("%p", old.slots) != fmt.Sprintf("%p", x.entries[base.ID].slots) {
		t.Fatal("unchanged complete derivation was needlessly recomputed")
	}
	changes := map[string]func(*semanticEntry){
		"binder":        func(e *semanticEntry) { e.Question += "并同时说明推导过程。" },
		"evidence":      func(e *semanticEntry) { e.Evidence = "有明确附加条件" },
		"session":       func(e *semanticEntry) { e.Session = "不可丢弃的历史" },
		"context_proof": func(e *semanticEntry) { e.taskContextFree = !e.taskContextFree },
		"raw_slots":     func(e *semanticEntry) { e.Slots = cloneStringMap(e.Slots); e.Slots["extra"] = "changed" },
		"tenant":        func(e *semanticEntry) { e.TenantScope += "changed" },
		"model":         func(e *semanticEntry) { e.ModelScope += "changed" },
		"revision":      func(e *semanticEntry) { e.RevisionScope += "changed" },
		"knowledge":     func(e *semanticEntry) { e.KnowledgeScope += "changed" },
		"constraint":    func(e *semanticEntry) { e.ConstraintScope += "changed" },
		"extra_scope":   func(e *semanticEntry) { e.ExtraScope += "changed" },
		"prompt_scope":  func(e *semanticEntry) { e.PromptScope += "changed" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			x.load([]semanticEntry{base})
			previous := x.entries[base.ID]
			entry := base
			change(&entry)
			x.load([]semanticEntry{entry})
			got := x.entries[base.ID]
			if got.sourceDigest == previous.sourceDigest || fmt.Sprintf("%p", got.slots) == fmt.Sprintf("%p", previous.slots) {
				t.Fatal("changed derivation reused a published proof")
			}
			if !reflect.DeepEqual(got.slots, semanticEntryQuestionFactSlots(entry)) {
				t.Fatal("rebuilt slots differ from a fresh independent derivation")
			}
			if !reflect.DeepEqual(old.slots, semanticEntryQuestionFactSlots(base)) {
				t.Fatal("refresh mutated an older published proof")
			}
		})
	}
}

func TestSemanticIndexRefreshRetainsOriginalSessionIdentity(t *testing.T) {
	base := semanticTailIndexEntries(1)[0]
	base.indexSessionDigest = sha256.Sum256([]byte("original full private session"))
	x := newSemanticIndex(DefaultStage1Options())
	x.load([]semanticEntry{base})
	previous := x.entries[base.ID]
	base.indexSessionDigest = sha256.Sum256([]byte("different full private session"))
	x.load([]semanticEntry{base})
	if x.entries[base.ID].sourceDigest == previous.sourceDigest {
		t.Fatal("dropping session text erased its derivation identity")
	}
}
