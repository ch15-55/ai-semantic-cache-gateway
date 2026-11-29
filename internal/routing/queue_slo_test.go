package routing

import (
	"context"
	"errors"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func TestSLOQueueUsesPriorityEDDAndAging(t *testing.T) {
	now := time.Now()
	cfg := &QueueSLOConfig{ShedExpired: false, TopPriority: 3, AgingBoost: time.Second}
	q := &Queue{cfg: QueueConfig{SLO: cfg}}
	makeWaiter := func(tier string, priority int, remaining, age time.Duration) *queueWaiter {
		return &queueWaiter{lane: LaneShort, enqueuedAt: now.Add(-age),
			slo: QueueSLOTarget{Tier: tier, Priority: priority, Deadline: now.Add(remaining)}}
	}
	goldLater := makeWaiter("gold", 3, 3*time.Second, 0)
	goldEarlier := makeWaiter("gold", 3, 2*time.Second, 0)
	silver := makeWaiter("silver", 2, time.Second, 0)
	aged := makeWaiter("best-effort", 1, 4*time.Second, 2*time.Second)
	expired := makeWaiter("gold", 3, -time.Second, 4*time.Second)
	q.short = []*queueWaiter{goldLater, silver, goldEarlier, expired, aged}
	for i, want := range []*queueWaiter{aged, goldEarlier, goldLater, silver, expired} {
		if got := q.popSLOLocked(false, now); got != want {
			t.Fatalf("position %d: got %p want %p", i, got, want)
		}
	}
}

func TestSLOQueueShedsWithoutDispatch(t *testing.T) {
	q := NewQueue(QueueConfig{Enabled: true, RetryIntervalMS: 250, MaxWaitMS: 1000,
		SLO: &QueueSLOConfig{ShedExpired: true, Default: QueueSLOTarget{Tier: "silver", TTFT: 25 * time.Millisecond, Priority: 2}}})
	t.Cleanup(q.Close)
	attempted := make(chan struct{}, 1)
	out := q.Enqueue(context.Background(), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
		attempted <- struct{}{}
		return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
	})
	if !errors.Is(out.Err, ErrQueueSLOShed) || out.RedispatchAttempts != 0 || len(attempted) != 0 {
		t.Fatalf("expired request got dispatched: %+v", out)
	}
	if row := q.SLOStats()["silver"]; row.Waiting != 0 || row.Shed != 1 {
		t.Fatalf("shed not accounted for exactly once: %+v", row)
	}
}

func TestSLOQueueEstimatedPrefillClampsAndShedsBeforeRedispatch(t *testing.T) {
	ingress := time.Now()
	target := QueueSLOTarget{Tier: "gold", TTFT: time.Second, Deadline: ingress.Add(time.Second)}
	target = target.WithEstimatedPrefill(1100 * time.Millisecond)
	if !target.DispatchDeadline.Equal(ingress) || target.Estimate().DispatchDeadlineMS != 0 {
		t.Fatalf("dispatch cutoff not clamped: %+v", target)
	}
	target = target.WithEstimatedPrefill(960 * time.Millisecond)
	q := NewQueue(QueueConfig{Enabled: true, RetryIntervalMS: 500, MaxWaitMS: 1000,
		SLO: &QueueSLOConfig{ShedExpired: true}})
	t.Cleanup(q.Close)
	out := q.Enqueue(WithQueueSLO(t.Context(), target), OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
		t.Error("expired request reached redispatch")
		return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
	})
	if !errors.Is(out.Err, ErrQueueSLOShed) || out.RedispatchAttempts != 0 {
		t.Fatalf("wrong outcome: %+v", out)
	}
	row := q.SLOStats()["gold"]
	if row.Shed != 1 || row.Waiting != 0 || row.QueueSLOEstimate == nil ||
		row.EstimatedPrefillMS != 960 || row.DispatchDeadlineMS != 40 {
		t.Fatalf("wrong diagnostic: %+v", row)
	}
}

func TestSLOQueueHeadroomKeepsLastSlotForGold(t *testing.T) {
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: "m", MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}},
	}}}, registry.Options{})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1
	cfg.Queue = DefaultQueueConfig()
	cfg.Queue.Enabled = true
	cfg.Queue.SLO = &QueueSLOConfig{ShedExpired: true, TopPriority: 3}
	s, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	now := time.Now()
	pick := func(priority int, estimated bool) (registry.InstanceView, *Decision, *Lease, error) {
		target := QueueSLOTarget{Priority: priority, TTFT: time.Second, Deadline: now.Add(time.Second)}
		if estimated {
			target = target.WithEstimatedPrefill(40 * time.Millisecond)
		}
		return s.PickWithQueueSLO(WithQueueSLO(t.Context(), target), "m", nil, PDAny, nil)
	}

	view, decision, firstGold, err := pick(3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer firstGold.Cancel()
	inst := reg.Get(view.ID)
	inst.OnRequestStart()
	work := inst.BeginWork(decision.RequiredTokens)
	firstGold.Commit()
	if _, dec, lease, err := pick(2, true); !errors.Is(err, ErrAllAtCapacity) || lease != nil || dec == nil || !dec.SLOHeadroom {
		t.Fatalf("silver consumed last slot: %+v %v %v", dec, lease, err)
	}
	_, _, unmodified, err := pick(2, false)
	if err != nil {
		t.Fatalf("legacy path must have no headroom: %v", err)
	}
	unmodified.Cancel()
	_, _, secondGold, err := pick(3, true)
	if err != nil {
		t.Fatalf("gold could not use headroom: %v", err)
	}
	secondGold.Cancel()
	inst.OnRequestEndCanceled()
	s.FinishWork(work, view.ID, OutputClassShort, firstGold)
	// Explicitly cancel the already finished lease to verify idempotence.
	firstGold.Cancel()
	if got := firstGold.sloHeadroom.goldActive; got != 0 {
		t.Fatalf("gold lease count = %d", got)
	}
}

func TestSLOQueueHeadroomUsesOneReloadSnapshot(t *testing.T) {
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: "m", MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}},
	}}}, registry.Options{})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1
	cfg.Queue.Enabled = true
	s, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	now := time.Now()
	active := &HotConfig{maxConc: 2, weights: cfg.Weights, slo: &QueueSLOConfig{TopPriority: 3, WorkConserving: true}}
	inactive := &HotConfig{maxConc: 1, weights: cfg.Weights}
	s.sloHeadroom.Store(sloHeadroomKey{model: "m", pool: PDAny}, &sloHeadroom{burst: goldBurst{until: now.Add(time.Minute)}})
	reg.Get("a").OnRequestStart()
	defer reg.Get("a").OnRequestEndCanceled()

	s.InstallHotConfig(active)
	snapshot := s.routeConfig()
	s.InstallHotConfig(inactive)
	if s.isLastSLOSlot(snapshot, "m", PDAny, nil) || !s.isLastSLOSlot(s.routeConfig(), "m", PDAny, nil) {
		t.Fatal("last-slot check did not honor its captured concurrency limit")
	}

	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				s.InstallHotConfig(active)
				s.InstallHotConfig(inactive)
			}
		}
	}()
	defer func() { close(stop); <-done }()
	ctx := WithQueueSLO(t.Context(), QueueSLOTarget{Priority: 2, Deadline: now.Add(time.Minute), TTFT: time.Minute})
	for i := 0; i < 2000; i++ {
		_, decision, lease, err := s.PickWithQueueSLO(ctx, "m", nil, PDAny, nil)
		if err != nil || lease == nil || decision.SLOHeadroom {
			t.Fatalf("pick combined incompatible reload snapshots: %+v %v", decision, err)
		}
		lease.Cancel()
	}
}
