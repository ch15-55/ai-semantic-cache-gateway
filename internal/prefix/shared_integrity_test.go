package prefix

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type refreshedSharedObservation struct{ at time.Time }

func (s *refreshedSharedObservation) Publish(context.Context, string, string, time.Time) error {
	return nil
}
func (s *refreshedSharedObservation) Forget(context.Context, string) error { return nil }
func (s *refreshedSharedObservation) Snapshot(context.Context) (map[string]map[string]time.Time, error) {
	return map[string]map[string]time.Time{"prefix": {"node": s.at}}, nil
}

func TestSharedTimestampRefreshDoesNotInventAdditionalRecords(t *testing.T) {
	s := &refreshedSharedObservation{at: time.Now().Add(-time.Second)}
	d := NewDirectory(Options{Shared: s})
	for i := 0; i < 3; i++ {
		s.at = s.at.Add(time.Millisecond)
		if merged, err := d.SyncFromShared(context.Background()); err != nil || merged != 1 {
			t.Fatalf("merge %d: merged=%d err=%v", i, merged, err)
		}
	}
	if got := d.Stats().Records; got != 1 {
		t.Fatalf("timestamp updates inflated prefix/instance pair count to %d", got)
	}
	d.Forget("node")
	if got := d.Stats().Records; got != 0 {
		t.Fatalf("record count leaked after forgetting only pair: %d", got)
	}
}

type blockedSharedPublisher struct {
	started  chan struct{}
	finished chan struct{}
	release  chan struct{}
	calls    atomic.Int64
}

func (s *blockedSharedPublisher) Publish(ctx context.Context, _, _ string, _ time.Time) error {
	s.calls.Add(1)
	s.started <- struct{}{}
	defer func() { s.finished <- struct{}{} }()
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (*blockedSharedPublisher) Snapshot(context.Context) (map[string]map[string]time.Time, error) {
	return nil, nil
}
func (*blockedSharedPublisher) Forget(context.Context, string) error { return nil }

func TestSlowSharedStoreCannotCreateUnboundedPublishers(t *testing.T) {
	for _, budget := range []int{1, 3, 16} {
		t.Run(fmt.Sprintf("budget-%d", budget), func(t *testing.T) {
			testSlowSharedStoreBudget(t, budget)
		})
	}
}

func testSlowSharedStoreBudget(t *testing.T, budget int) {
	s := &blockedSharedPublisher{started: make(chan struct{}, 80), finished: make(chan struct{}, 80), release: make(chan struct{})}
	d := NewDirectory(Options{Shared: s, MaxSharedPublishes: budget})
	defer close(s.release)
	for i := 0; i < budget; i++ {
		d.Observe(fmt.Sprintf("initial-%d", i), "node")
	}
	for i := 0; i < budget; i++ {
		select {
		case <-s.started:
		case <-time.After(time.Second):
			t.Fatal("publishers did not reach the blocking store")
		}
	}
	for i := 0; i < 64; i++ {
		d.Observe(fmt.Sprintf("overflow-%d", i), "node")
	}
	if got := d.Stats().SharedErrors; got != 64 {
		t.Fatalf("expected 64 bounded best-effort drops, got %d", got)
	}
	if got := s.calls.Load(); got != int64(budget) {
		t.Fatalf("slow shared store accepted %d concurrent publishers, budget %d", got, budget)
	}
	if d.Weight("overflow-63", "node") <= 0 {
		t.Fatal("dropped remote publication lost the local observation")
	}
}
