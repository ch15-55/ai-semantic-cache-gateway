package routing

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func firstTokenScheduler(t *testing.T, capacity int64, queue bool) *Scheduler {
	t.Helper()
	reg := buildRegistry(t, 32768, "fast", "slow")
	for id, latency := range map[string]float64{"fast": 2000, "slow": 4000} {
		instance := reg.Get(id)
		instance.ForceHealthy()
		instance.OnRequestStart()
		instance.OnRequestEnd(.2, latency, false)
	}
	cfg := DefaultConfig()
	cfg.Strategy = StrategyFirstToken
	cfg.MaxConcurrencyPerInstance = capacity
	cfg.Queue.Enabled = queue
	cfg.Queue.MaxWaitMS = 2000
	cfg.Queue.RetryIntervalMS = 1000
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestFirstTokenPrefersLatencyThenFallsBackAtCapacity(t *testing.T) {
	s := firstTokenScheduler(t, 2, false)
	for i, want := range []string{"fast", "fast", "slow", "slow"} {
		view, decision, lease, err := s.Pick("m1", nil)
		if err != nil || view.ID != want {
			t.Fatalf("pick %d: got %s, %v; want %s", i, view.ID, err, want)
		}
		t.Cleanup(lease.Cancel)
		if decision.CostUnit != "ms" || decision.PredictedTTFTMS < 2000 {
			t.Fatalf("missing first-token decision evidence: %+v", decision)
		}
	}
	if _, _, _, err := s.Pick("m1", nil); !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("saturated nodes must enter the existing capacity path: %v", err)
	}
}

func TestFirstTokenExplainAndUnknownValues(t *testing.T) {
	s := firstTokenScheduler(t, 2, false)
	scores, _, _, err := s.Explain("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, score := range scores {
		want := float64(2000)
		if score.InstanceID == "slow" {
			want = 4000
		}
		if score.Cost != want || score.PredictedTTFTMS != want {
			t.Fatalf("Explain differs from Pick scoring: %+v", score)
		}
	}
	if got := firstTokenCost(math.NaN(), 2500, 3000); got != 2500 {
		t.Fatalf("unknown observation must use a nonzero median: %v", got)
	}
	if got := firstTokenCost(0, 0, 3000); got != 3000 {
		t.Fatalf("cold cluster must use configured fallback: %v", got)
	}
}

func TestFirstTokenTieKeepsLatencyBandFixed(t *testing.T) {
	scores := []ScoreBreakdown{
		{InstanceID: "fast", Cost: 2000, EffectiveInflight: 8},
		{InstanceID: "peer", Cost: 2004, EffectiveInflight: 2},
		{InstanceID: "slow", Cost: 2008, EffectiveInflight: 0},
	}
	if got := firstTokenPreferred(scores, 5); got.InstanceID != "peer" {
		t.Fatalf("load balancing must not widen the original best-latency band: %+v", got)
	}
}

func TestFirstTokenQueueWakesOnFastCapacityRelease(t *testing.T) {
	s := firstTokenScheduler(t, 1, true)
	body := []byte(`{"max_tokens":64}`)
	_, _, fast, err := s.Pick("m1", body)
	if err != nil {
		t.Fatal(err)
	}
	_, _, slow, err := s.Pick("m1", body)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Cancel()
	done := make(chan EnqueueOutcome, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() {
		done <- s.Queue().Enqueue(ctx, OutputClassShort, func() (registry.InstanceView, *Decision, *Lease, error) {
			return s.Pick("m1", body)
		})
	}()
	waitUntil(t, "first-token request queued", func() bool { return s.Queue().Depth(LaneShort) == 1 })
	fast.Cancel()
	select {
	case outcome := <-done:
		if outcome.Err != nil || outcome.Grant.View.ID != "fast" || outcome.Reentries != 1 {
			t.Fatalf("released fast node must receive the queued request once: %+v", outcome)
		}
		outcome.Grant.Lease.Cancel()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("capacity-release event must wake before the one-second polling interval")
	}
}

func TestFirstTokenStaleProbeIsAtomicAndCanRecover(t *testing.T) {
	s := firstTokenScheduler(t, 64, false)
	s.reg.Get("slow").SetLastSampleAtForTest(time.Now().Add(-stalenessFull - time.Second))
	var wg sync.WaitGroup
	var mu sync.Mutex
	var leases []*Lease
	probes := 0
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			view, _, lease, err := s.Pick("m1", nil)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			leases = append(leases, lease)
			if view.ID == "slow" {
				probes++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if probes != 1 {
		t.Fatalf("stale idle node must receive one probe, not a burst: %d", probes)
	}
	for _, lease := range leases {
		lease.Cancel()
	}
	for i := 0; i < 16; i++ {
		s.reg.Get("slow").OnRequestStart()
		s.reg.Get("slow").OnRequestEnd(.2, 500, false)
	}
	view, _, lease, err := s.Pick("m1", nil)
	if err != nil || view.ID != "slow" {
		t.Fatalf("fresh recovered latency must participate immediately: %s, %v", view.ID, err)
	}
	lease.Cancel()
}

func TestFirstTokenColdProbeDiscoversEachIdleNode(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	for _, id := range []string{"a", "b", "c", "d"} {
		reg.Get(id).ForceHealthy()
	}
	cfg := DefaultConfig()
	cfg.Strategy = StrategyFirstToken
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	seen := map[string]bool{}
	for i := 0; i < 4; i++ {
		view, decision, lease, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if seen[view.ID] || decision.Strategy != "first_token_cold_probe" {
			t.Fatalf("idle unknown node must get a real sample before another warm-node pick: %s, %s", view.ID, decision.Strategy)
		}
		seen[view.ID] = true
		reg.Get(view.ID).OnRequestStart()
		reg.Get(view.ID).OnRequestEnd(.2, 200+float64(i)*100, false)
	}
	_, decision, lease, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	lease.Cancel()
	if decision.Strategy == "first_token_cold_probe" {
		t.Fatal("observed nodes must return to normal latency ordering")
	}
}

func TestFirstTokenColdProbeIsAtomicWithKnownCapacity(t *testing.T) {
	reg := buildRegistry(t, 32768, "known", "unknown")
	for _, id := range []string{"known", "unknown"} {
		reg.Get(id).ForceHealthy()
	}
	reg.Get("known").OnRequestStart()
	reg.Get("known").OnRequestEnd(.2, 200, false)
	cfg := DefaultConfig()
	cfg.Strategy = StrategyFirstToken
	cfg.MaxConcurrencyPerInstance = 64
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var leases []*Lease
	probes := 0
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			view, _, lease, err := s.Pick("m1", nil)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			leases = append(leases, lease)
			if view.ID == "unknown" {
				probes++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	for _, lease := range leases {
		lease.Cancel()
	}
	if probes != 1 {
		t.Fatalf("known node has capacity; unknown node should receive one probe, got %d", probes)
	}
}
