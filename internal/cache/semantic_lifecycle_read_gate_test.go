package cache

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func waitLifecycleReadSlot(t *testing.T, l *semanticLifecycle) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		l.mu.Lock()
		n := len(l.readWaiters)
		l.mu.Unlock()
		if n == 1 {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("reader did not enter the bounded wait slot")
}

func TestSemanticLifecycleReadWaitPublication(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	l := s.lifecycle
	l.opts.PublicationWait = true
	l.gate.Lock()
	held := true
	defer func() {
		if held {
			l.unlockGate()
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		ok := l.lockReadGate(ctx, 1)
		if ok {
			l.gate.RUnlock()
		}
		done <- ok
	}()
	waitLifecycleReadSlot(t, l)
	select {
	case <-done:
		t.Fatal("reader crossed an active mutation")
	default:
	}
	l.unlockGate()
	held = false
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("reader did not resume after publication")
		}
	case <-time.After(time.Second):
		t.Fatal("lost publication notification")
	}
	if l.stats.ReadWaits != 1 || l.stats.ReadWaitRejected != 0 || len(l.readWaiters) != 0 {
		t.Fatalf("bad wait accounting: %+v", l.stats)
	}
}

func TestSemanticLifecycleReadWaitBoundAndCancel(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	l := s.lifecycle
	l.opts.PublicationWait = true
	l.gate.Lock()
	defer l.unlockGate()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		ok := l.lockReadGate(ctx, 1)
		if ok {
			l.gate.RUnlock()
		}
		done <- ok
	}()
	waitLifecycleReadSlot(t, l)
	if l.lockReadGate(context.Background(), 1) {
		l.gate.RUnlock()
		t.Fatal("unbounded second waiter admitted")
	}
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("canceled waiter acquired read gate")
		}
	case <-time.After(time.Second):
		t.Fatal("wait ignored request cancellation")
	}
	if l.stats.ReadWaits != 1 || l.stats.ReadWaitRejected != 1 || l.stats.ReadWaitCanceled != 1 || len(l.readWaiters) != 0 {
		t.Fatalf("bad bounded cancellation: %+v", l.stats)
	}
}

func TestSemanticLifecycleReadWaitDisabled(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	l := s.lifecycle
	l.gate.Lock()
	defer l.unlockGate()
	if l.lockReadGate(context.Background(), 1) {
		l.gate.RUnlock()
		t.Fatal("disabled wait crossed mutation")
	}
	if l.readWaiters != nil || l.stats.ReadWaits != 0 {
		t.Fatal("disabled wait changed old admission path")
	}
}

func TestSemanticLifecycleUnreadyDoesNotPublishUnpinnedHit(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	s.lifecycle.stats.Ready = false
	result := s.lookupWithLifecycle(context.Background(), SemanticInput{})
	if result.Hit || result.Reason != "lifecycle_not_ready" {
		t.Fatalf("unloaded ownership metadata was treated as unmanaged: %+v", result)
	}
}

func TestSemanticLifecycleReadWaitOwnsQueryBudget(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	l := s.lifecycle
	l.opts.PublicationWait = true
	s.opts.QueryBudget = 20 * time.Millisecond
	s.opts.Tuning.MaxConcurrentQueries = 1
	l.gate.Lock()
	defer l.unlockGate()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan SemanticLookupResult, 1)
	go func() { done <- s.lookupWithLifecycle(parent, SemanticInput{}) }()
	select {
	case result := <-done:
		if result.Hit || l.stats.ReadWaitCanceled != 1 || len(l.readWaiters) != 0 {
			t.Fatalf("unbounded publication wait: %+v stats=%+v", result, l.stats)
		}
	case <-time.After(time.Second):
		t.Fatal("caller without deadline bypassed QueryBudget")
	}
}
