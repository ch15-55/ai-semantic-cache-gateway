package routing

import (
	"errors"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func TestSLOQueueWorkConservingHardCutoff(t *testing.T) {
	policy := &QueueSLOConfig{ShedExpired: true, TopPriority: 3, WorkConserving: true, PrefillFloor: 10 * time.Millisecond}
	now := time.Now()
	makeWaiter := func(remaining time.Duration) *queueWaiter {
		return &queueWaiter{sloPolicy: policy, enqueuedAt: now.Add(-time.Second), deadline: now.Add(time.Second),
			slo: (QueueSLOTarget{Priority: 1, TTFT: time.Second, Deadline: now.Add(remaining)}).WithEstimatedPrefill(100 * time.Millisecond)}
	}
	q := &Queue{}
	equal, newer := makeWaiter(10*time.Millisecond), makeWaiter(40*time.Millisecond)
	if q.sloExpired(equal, now) || !q.sloExpired(equal, now.Add(time.Nanosecond)) {
		t.Fatal("the hard floor must use a strict budget inequality")
	}
	if !q.sloBefore(newer, equal, now) {
		t.Fatal("among soft-overdue jobs of one tier, prefer the one with remaining slack")
	}
	earlier, later := makeWaiter(110*time.Millisecond), makeWaiter(140*time.Millisecond)
	if !q.sloBefore(earlier, later, now) || !q.sloBefore(earlier, newer, now) {
		t.Fatal("use deadline order for work still inside the soft cutoff")
	}

	live := NewQueue(QueueConfig{Enabled: true, RetryIntervalMS: 2, MaxWaitMS: 1000, SLO: policy})
	t.Cleanup(live.Close)
	goal := (QueueSLOTarget{Priority: 1, TTFT: 2 * time.Second,
		Deadline: now.Add(800 * time.Millisecond)}).WithEstimatedPrefill(time.Second)
	out := live.Enqueue(WithQueueSLO(t.Context(), goal), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
		return registry.InstanceView{}, nil, nil, nil
	})
	if out.Err != nil || out.RedispatchAttempts != 1 {
		t.Fatalf("soft-overdue but feasible job was not dispatched: %+v", out)
	}
}

func TestSLOQueueWorkConservingGoldDemand(t *testing.T) {
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: "m", MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}},
	}}}, registry.Options{})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1
	cfg.Queue = DefaultQueueConfig()
	cfg.Queue.Enabled = true
	cfg.Queue.SLO = &QueueSLOConfig{ShedExpired: true, TopPriority: 3, WorkConserving: true, GoldBurstWindow: 500 * time.Millisecond}
	s, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)

	now := time.Now().Add(-10 * time.Millisecond)
	pick := func(priority int, arrival time.Time) (*Lease, *Decision, error) {
		target := QueueSLOTarget{Tier: "silver", Priority: priority, TTFT: time.Second, Deadline: arrival.Add(time.Second)}
		_, dec, lease, err := s.PickWithQueueSLO(WithQueueSLO(t.Context(), target), "m", nil, PDAny, nil)
		return lease, dec, err
	}
	gold, _, err := pick(3, now)
	if err != nil {
		t.Fatal(err)
	}
	defer gold.Cancel()
	silver, _, err := pick(2, now)
	if err != nil {
		t.Fatalf("a single active Gold should leave the unused slot dispatchable: %v", err)
	}
	silver.Cancel()
	another, _, err := pick(3, now.Add(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	another.Cancel()
	// A burst can outlast the arrival window while Gold is still in flight.
	gold.sloHeadroom.mu.Lock()
	gold.sloHeadroom.burst.until = now.Add(-time.Millisecond)
	gold.sloHeadroom.mu.Unlock()
	if lease, dec, err := pick(2, now); lease != nil || dec == nil || !dec.SLOHeadroom || !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("active Gold burst did not reserve the final slot: %v %+v %v", lease, dec, err)
	}
	// Complete a registered lease and retain headroom across the quiet gap.
	gold.releaseSLOHeadroom(true)
	state := gold.sloHeadroom
	state.mu.Lock()
	held := sloHasGoldDemand(cfg.Queue.SLO, state, s.Queue(), "m", PDAny, time.Now())
	expired := sloHasGoldDemand(cfg.Queue.SLO, state, s.Queue(), "m", PDAny, time.Now().Add(time.Second))
	state.mu.Unlock()
	if !held || expired {
		t.Fatalf("Gold hysteresis: held=%v expired=%v", held, expired)
	}
	var b goldBurst
	b.observe(now, 40*time.Millisecond)
	b.observe(now.Add(time.Millisecond), 40*time.Millisecond)
	until := b.until
	b.observe(now.Add(time.Millisecond), 40*time.Millisecond)
	if !b.until.Equal(until) || !b.until.Equal(now.Add(41*time.Millisecond)) {
		t.Fatalf("repeat redispatch extended demand: %v", b)
	}
}
