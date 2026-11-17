package routing

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func TestQueueCoalescedReleaseFillsAvailableSlots(t *testing.T) {
	q := newBareQueue(queueCfg(func(c *QueueConfig) {
		c.RetryIntervalMS = 1000
		c.ShortCapacity = 4096
	}))
	defer q.Close()
	var slots atomic.Int64
	slots.Store(64)
	for i := 0; i < 4096; i++ {
		q.short = append(q.short, &queueWaiter{
			lane: LaneShort, ch: make(chan error, 1), enqueuedAt: time.Now(),
			dispatch: func() (registry.InstanceView, *Decision, *Lease, error) {
				if slots.Add(-1) < 0 {
					return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
				}
				return registry.InstanceView{}, nil, nil, nil
			},
		})
	}
	for i := 0; i < 64; i++ {
		q.publishRelease(CapacityRelease{InstanceID: "e1", Lane: LaneShort})
	}
	go q.loop()
	deadline := time.Now().Add(500 * time.Millisecond)
	for q.Stats().RedispatchAttempts < 65 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	st := q.Stats()
	if st.RedispatchSucceeded != 64 || st.RedispatchFailed != 1 || st.ShortDepth != 4096-64 {
		t.Fatalf("one coalesced wake must fill 64 slots then stop at capacity: %+v", st)
	}
	if st.ReleaseWakeups[ReleaseWakeupKey(LaneShort, true)] != 1 {
		t.Fatal("release events must remain coalesced")
	}
}

func TestQueueArrivalSignalsDoNotSpendRetryBudget(t *testing.T) {
	q := newBareQueue(queueCfg(func(c *QueueConfig) { c.RetryIntervalMS = 1000 }))
	defer q.Close()
	q.short = append(q.short, &queueWaiter{
		lane: LaneShort, ch: make(chan error, 1), enqueuedAt: time.Now().Add(-time.Second),
		dispatch: func() (registry.InstanceView, *Decision, *Lease, error) {
			return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
		},
	})
	go q.loop()
	for i := 0; i < 20; i++ {
		q.signal() // New arrivals have not released any backend capacity.
		time.Sleep(time.Millisecond)
	}
	if st := q.Stats(); st.RedispatchAttempts != 0 {
		t.Fatalf("arrival notifications consumed the head request's retry budget: %+v", st)
	}
}

func TestQueueCanceledDispatchFailureIsNotRequeued(t *testing.T) {
	q := bareQueueWithWaiter(t)
	w := &queueWaiter{lane: LaneShort, ch: make(chan error, 1), state: waiterDispatching}
	w.dispatch = func() (registry.InstanceView, *Decision, *Lease, error) {
		q.abandon(w)
		return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
	}
	q.redispatch(w)
	if q.Depth(LaneShort) != 0 || w.state != waiterAbandoned {
		t.Fatal("canceled request was resurrected after a failed dispatch")
	}
}

func TestQueueAbandonDeliveredLeaseReleasesOutsideLock(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Queue = queueCfg(nil)
	})
	_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatal(err)
	}
	q := s.Queue()
	w := &queueWaiter{lane: LaneShort, ch: make(chan error, 1), state: waiterDone,
		grant: QueueGrant{Lease: lease}}
	w.ch <- nil
	done := make(chan struct{})
	go func() { q.abandon(w); close(done) }()
	select {
	case <-done:
		defer s.Close()
		if s.TotalReserved() != 0 {
			t.Fatal("abandoned grant leaked a reservation")
		}
	case <-time.After(time.Second):
		t.Fatal("canceling a delivered lease deadlocked queue capacity release")
	}
}

func TestQueueFallbackFillsCapacityWithoutRelease(t *testing.T) {
	q := NewQueue(queueCfg(func(c *QueueConfig) { c.RetryIntervalMS = 5 }))
	defer q.Close()
	q.mu.Lock()
	for i := 0; i < 64; i++ {
		q.short = append(q.short, &queueWaiter{
			lane: LaneShort, ch: make(chan error, 1), enqueuedAt: time.Now().Add(-time.Second),
			dispatch: func() (registry.InstanceView, *Decision, *Lease, error) {
				return registry.InstanceView{}, nil, nil, nil
			},
		})
	}
	q.mu.Unlock()
	q.signal()
	deadline := time.Now().Add(150 * time.Millisecond)
	for q.Depth(LaneShort) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q.Depth(LaneShort) != 0 {
		t.Fatal("idle capacity waited one retry interval per request")
	}
}

func TestQueueRemoveWaiterPreservesOrderAndClearsReference(t *testing.T) {
	a, b, c := &queueWaiter{}, &queueWaiter{}, &queueWaiter{}
	backing := []*queueWaiter{a, b, c}
	got := removeWaiter(backing, b)
	if len(got) != 2 || got[0] != a || got[1] != c || backing[2] != nil {
		t.Fatal("removal must preserve FIFO and release the canceled request reference")
	}
}

func TestQueueConcurrent4096KeepsAtomicCapacity(t *testing.T) {
	const count, capacity = 4096, 64
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.MaxConcurrencyPerInstance = capacity
		c.Queue = queueCfg(func(qc *QueueConfig) {
			qc.ShortCapacity = count
			qc.MaxWaitMS = 20000
			qc.MaxRedispatchAttempts = 0
		})
	})
	defer s.Close()
	s.SetLogDecisions(false)
	body := []byte(`{"max_tokens":64}`)
	leases := make([]*Lease, capacity)
	for i := range leases {
		_, _, lease, err := s.Pick("m1", body)
		if err != nil {
			t.Fatal(err)
		}
		leases[i] = lease
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	done := make(chan error, count)
	for i := 0; i < count; i++ {
		go func() {
			out := s.Queue().Enqueue(ctx, OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
				return s.Pick("m1", body)
			})
			err := out.Err
			if out.Grant.Lease != nil {
				if got := s.TotalReserved(); got > capacity {
					err = fmt.Errorf("oversold: %d > %d", got, capacity)
				}
				out.Grant.Lease.Cancel()
			}
			done <- err
		}()
	}
	waitUntil(t, "4096 requests queued", func() bool { return s.Queue().Depth(LaneShort) == count })
	for _, lease := range leases {
		lease.Cancel()
	}
	for i := 0; i < count; i++ {
		if err := <-done; err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if s.TotalReserved() != 0 || s.ReservedTokens() != 0 || s.Queue().Depth(LaneShort) != 0 {
		t.Fatal("capacity or waiting requests leaked after drain")
	}
}
