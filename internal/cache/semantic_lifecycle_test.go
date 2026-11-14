package cache

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

type lifecycleTestStore struct {
	heat       []semanticHeat
	deleted    [][]string
	deleteErr  error
	load       func()
	flush      func()
	flushErr   error
	deleteCall func(context.Context)
}

func TestSemanticLifecycleCombinedBudgetOverflow(t *testing.T) {
	opts := SemanticOptions{Eviction: testEvictionOptions(), QueryBudget: time.Nanosecond}
	opts.Eviction.WorkBudget = time.Duration(1<<63 - 1)
	opts.Eviction.Interval = opts.Eviction.WorkBudget
	if _, err := newSemanticLifecycle(opts, nil); err == nil || !strings.Contains(err.Error(), "overflow duration") {
		t.Fatalf("combined duration was not rejected: %v", err)
	}
}

func (f *lifecycleTestStore) loadLifecycle(context.Context, string, int) ([]semanticHeat, error) {
	if f.load != nil {
		f.load()
	}
	return f.heat, nil
}
func (f *lifecycleTestStore) flushLifecycle(context.Context, string, []semanticHeat) error {
	if f.flush != nil {
		f.flush()
	}
	return f.flushErr
}
func (f *lifecycleTestStore) deleteLifecycle(ctx context.Context, _ string, ids []string) error {
	if f.deleteCall != nil {
		f.deleteCall(ctx)
	}
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.deleted = append(f.deleted, append([]string(nil), ids...))
	return nil
}

func TestSemanticLifecycleSchedulingBudgetFinishesAdmittedMutation(t *testing.T) {
	s, store := lifecycleTestCache(t)
	s.opts.QueryBudget = time.Second
	s.lifecycle.opts.WorkBudget = 50 * time.Millisecond
	var canceled bool
	store.deleteCall = func(ctx context.Context) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("mutation lost its owned deadline")
		}
		time.Sleep(time.Until(deadline.Add(-s.opts.QueryBudget)) + 2*time.Millisecond)
		canceled = ctx.Err() != nil
	}
	s.maintainLifecycle(context.Background())
	if len(store.deleted) != 1 || canceled || s.lifecycle.stats.Errors != 0 {
		t.Fatalf("admitted mutation was clipped or another batch started after budget: calls=%d canceled=%v stats=%+v", len(store.deleted), canceled, s.lifecycle.stats)
	}
}

func lifecycleTestCache(t *testing.T) (*semanticCache, *lifecycleTestStore) {
	t.Helper()
	opts := testEvictionOptions()
	l := &semanticLifecycle{opts: opts, maxPoints: 100, groups: map[string]*semanticHeat{}, points: map[string]string{}, stats: SemanticLifecycleStats{Ready: true}}
	fake := &lifecycleTestStore{}
	l.store = fake
	now := time.Now()
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("g%03d", i)
		l.groups[id] = &semanticHeat{Group: id, Owner: opts.Owner, PointIDs: []string{id}, Created: now.Add(-time.Hour), Expires: now.Add(time.Hour)}
		l.points[id] = id
	}
	return &semanticCache{opts: SemanticOptions{Eviction: opts}, lifecycle: l, index: newSemanticIndex(DefaultStage1Options()), queryMemo: &semanticQueryMemo{}}, fake
}

func TestSemanticLifecycleHeatPersistenceLeavesQueryGateOpen(t *testing.T) {
	s, store := lifecycleTestCache(t)
	s.lifecycle.groups["g079"].dirty = true
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	store.flush = func() { close(started); <-release }
	go func() { s.maintainLifecycle(context.Background()); close(done) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("heat persistence did not start")
	}
	if !s.lifecycle.gate.TryRLock() {
		t.Error("heat-only persistence excluded query decisions")
	} else {
		ctx, cancel := context.WithCancel(context.Background())
		entry := &Entry{}
		if !s.lifecycle.bindDelivery(ctx, "g079", entry) {
			t.Error("could not reserve retained answer")
		}
		entry.CompleteSemanticDelivery(true)
		cancel()
		s.lifecycle.gate.RUnlock()
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("maintenance did not join")
	}
	if !s.lifecycle.groups["g079"].dirty {
		t.Fatal("old persistence cleared the concurrent successful hit")
	}
}

func TestSemanticLifecycleFailedHeatCannotStarveEviction(t *testing.T) {
	s, store := lifecycleTestCache(t)
	s.lifecycle.groups["g079"].dirty = true
	store.flushErr = context.DeadlineExceeded
	s.maintainLifecycle(context.Background())
	if len(store.deleted) == 0 || s.lifecycle.stats.Deleted == 0 || s.lifecycle.stats.Errors != 1 {
		t.Fatalf("heat failure starved eligible deletion: %+v", s.lifecycle.stats)
	}
	if !s.lifecycle.groups["g079"].dirty {
		t.Fatal("failed persistence lost dirty heat")
	}
}

func TestSemanticLifecycleHeatFlushOldResetGeneration(t *testing.T) {
	s, store := lifecycleTestCache(t)
	s.lifecycle.groups["g079"].dirty = true
	store.flush = func() {
		s.lifecycle.mu.Lock()
		defer s.lifecycle.mu.Unlock()
		s.lifecycle.generation++
		s.lifecycle.groups = map[string]*semanticHeat{"g079": {Group: "g079", Owner: s.lifecycle.opts.Owner, PointIDs: []string{"g079"}, dirty: true}}
		s.lifecycle.stats = SemanticLifecycleStats{Ready: true}
	}
	if err := s.flushLifecycleHeat(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !s.lifecycle.groups["g079"].dirty || s.lifecycle.stats.Flushes != 0 {
		t.Fatal("old flush acknowledged a replacement group after Reset")
	}
}

func TestSemanticLifecycleDeliveryProtectsAndConfirmsOnce(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entry := &Entry{}
	if !s.lifecycle.bindDelivery(ctx, "g000", entry) {
		t.Fatal("delivery reservation failed")
	}
	s.maintainLifecycle(context.Background())
	l := s.lifecycle
	if l.groups["g000"] == nil || l.stats.Deleted != 20 || len(l.groups) != 60 {
		t.Fatalf("protected group or low watermark failed: %+v", l.stats)
	}
	if l.stats.ConfirmedHits != 0 {
		t.Fatal("selection counted as delivered hit")
	}
	entry.CompleteSemanticDelivery(true)
	entry.CompleteSemanticDelivery(true)
	entry.CompleteSemanticDelivery(false)
	if l.stats.ConfirmedHits != 1 || l.stats.ActiveDeliveries != 0 || l.groups["g000"].LastHit.IsZero() {
		t.Fatal("delivery was not exactly once")
	}
	if s.reuseGeneration.Load()%2 != 0 {
		t.Fatal("maintenance left reviewed reuse in reset generation")
	}
}

func TestSemanticLifecycleFailedDeletionRetainsStateAndInvalidates(t *testing.T) {
	s, fake := lifecycleTestCache(t)
	fake.deleteErr = errors.New("ambiguous deletion")
	s.maintainLifecycle(context.Background())
	if len(s.lifecycle.groups) != 80 || s.lifecycle.stats.Errors != 1 || s.queryMemo.invalidations == 0 {
		t.Fatal("failed DELETE published local removal or retained memo")
	}
	if s.reuseGeneration.Load()%2 != 0 {
		t.Fatal("failed mutation broke reviewed reuse")
	}
	fake.deleteErr = nil
	s.maintainLifecycle(context.Background())
	if len(s.lifecycle.groups) != 60 {
		t.Fatal("idempotent retry did not reach low watermark")
	}
}

func TestSemanticLifecycleCancelledReceiptReleasesWithoutHit(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	entry := &Entry{}
	s.lifecycle.bindDelivery(ctx, "g000", entry)
	cancel()
	deadline := time.Now().Add(time.Second)
	for {
		stats := s.lifecycle.snapshot(nil)
		if stats.ActiveDeliveries == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cancelled delivery leaked a reservation")
		}
		runtime.Gosched()
	}
	entry.CompleteSemanticDelivery(true)
	if s.lifecycle.snapshot(nil).ConfirmedHits != 0 {
		t.Fatal("cancelled replay counted as delivered")
	}
}

func TestSemanticLifecycleLoadCannotPublishAcrossReset(t *testing.T) {
	s, fake := lifecycleTestCache(t)
	started, release := make(chan struct{}), make(chan struct{})
	fake.load = func() { close(started); <-release }
	done := make(chan error, 1)
	go func() { done <- s.lifecycle.initialize(context.Background(), 100) }()
	<-started
	s.lifecycle.mu.Lock()
	s.lifecycle.generation++
	s.lifecycle.mu.Unlock()
	close(release)
	if err := <-done; err == nil {
		t.Fatal("old lifecycle snapshot published after reset")
	}
	if len(s.lifecycle.groups) != 80 {
		t.Fatal("old state replaced by stale load")
	}
}

func TestSemanticLifecycleFlushPreservesConcurrentHit(t *testing.T) {
	s, fake := lifecycleTestCache(t)
	h := s.lifecycle.groups["g000"]
	h.dirty = true
	fake.flush = func() { s.lifecycle.mu.Lock(); h.hit(time.Now(), s.lifecycle.opts); s.lifecycle.mu.Unlock() }
	if err := s.flushLifecycleHeat(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !h.dirty {
		t.Fatal("concurrent hit lost by batch flush completion")
	}
	ids := make([]string, 101)
	if s.lifecycle.allowProfile("new", ids) {
		t.Fatal("metadata point bound ignored")
	}
}
