package routing

import (
	"errors"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func TestEngineeringInputQueueWeightAndAging(t *testing.T) {
	q := &Queue{cfg: QueueConfig{InputBuckets: [2]int{2048, 8192}, InputWeights: [3]int{5, 3, 2}, AgingMS: 500}}
	now := time.Now()
	for range 12 {
		q.short = append(q.short, &queueWaiter{lane: LaneShort, inputTier: 0, enqueuedAt: now},
			&queueWaiter{lane: LaneShort, inputTier: 1, enqueuedAt: now})
		q.long = append(q.long, &queueWaiter{lane: LaneLong, inputTier: 2, enqueuedAt: now})
	}
	var granted [3]int
	for range 10 {
		w, _ := q.popNext(pendingRelease{lane: LaneUnspecified}, false)
		if w == nil {
			t.Fatal("pending input tiers stalled")
		}
		granted[w.inputTier]++
	}
	if granted != [3]int{5, 3, 2} {
		t.Fatalf("expected 5:3:2, got %v", granted)
	}
	q.long[0].enqueuedAt = now.Add(-time.Second)
	if w, _ := q.popNext(pendingRelease{lane: LaneUnspecified}, false); w == nil || w.inputTier != 2 {
		t.Fatal("oldest long request was not served")
	}
}

func TestQueueReleaseAffinityUsesInstanceWithinEffectiveTier(t *testing.T) {
	q := &Queue{cfg: QueueConfig{
		Enabled: true, InputWeights: [3]int{5, 3, 2}, AgingMS: 10000, ReleaseAffinityScan: 3,
	}}
	now := time.Now()
	head := &queueWaiter{lane: LaneShort, inputTier: 1, enqueuedAt: now.Add(-20 * time.Second)}
	matchesB := func(id string) float64 {
		if id == "b" {
			return 1
		}
		return 0
	}
	fresh := &queueWaiter{lane: LaneShort, inputTier: 1, enqueuedAt: now.Add(-5 * time.Second), releaseAffinity: matchesB}
	warm := &queueWaiter{
		lane: LaneShort, inputTier: 0, enqueuedAt: now.Add(-time.Second),
		releaseAffinity: matchesB, ch: make(chan error, 1),
		dispatch: func() (registry.InstanceView, *Decision, *Lease, error) {
			return registry.InstanceView{}, nil, nil, ErrAllAtCapacity
		},
	}
	q.cfg.MaxRedispatchAttempts = 2
	q.short = []*queueWaiter{head, fresh, warm}

	q.publishRelease(CapacityRelease{InstanceID: "b", Lane: LaneLong})
	if !q.step(true) || warm.attempts != 1 || fresh.attempts != 0 {
		t.Fatal("release did not select the matching waiter in the promoted tier")
	}
	if q.short[0] != head || q.short[2] != warm {
		t.Fatal("failed affinity dispatch should return behind the older waiter")
	}
	if w, _ := q.popNext(pendingRelease{lane: LaneUnspecified}, false); w != head {
		t.Fatal("dispatch without an instance hint should select the older waiter")
	}
}

func TestQueueReleaseAffinityBoundsWindowAndOvertaking(t *testing.T) {
	q := &Queue{cfg: QueueConfig{InputWeights: [3]int{5, 3, 2}, ReleaseAffinityScan: 2}}
	now := time.Now()
	head := &queueWaiter{lane: LaneShort, enqueuedAt: now}
	next := &queueWaiter{lane: LaneShort, enqueuedAt: now.Add(time.Millisecond)}
	matches := func(id string) float64 {
		if id == "b" {
			return 1
		}
		return 0
	}
	warm := &queueWaiter{lane: LaneShort, enqueuedAt: now.Add(2 * time.Millisecond), releaseAffinity: matches}
	q.short = []*queueWaiter{head, next, warm}
	release := pendingRelease{instance: "b", lane: LaneShort}
	if w, _ := q.popNext(release, false); w != head {
		t.Fatal("affinity selection exceeded the configured window")
	}
	if w, _ := q.popNext(release, false); w != warm {
		t.Fatal("matching waiter inside the window was not selected")
	}
	q.short = append(q.short, &queueWaiter{lane: LaneShort, enqueuedAt: now.Add(3 * time.Millisecond), releaseAffinity: matches})
	if w, _ := q.popNext(release, false); w != next {
		t.Fatal("the same head was bypassed more than the configured limit")
	}
}

func TestQueueReleaseAffinityRanksWaitersWithoutOvertakingWarmHead(t *testing.T) {
	q := &Queue{cfg: QueueConfig{ReleaseAffinityScan: 4}}
	now := time.Now()
	head := &queueWaiter{}
	weak := &queueWaiter{releaseAffinity: func(string) float64 { return .25 }}
	strong := &queueWaiter{releaseAffinity: func(string) float64 { return .75 }}
	peers := []*queueWaiter{head, weak, strong, strong}
	if index := q.affinityIndex(peers, 0, "node", now, nil); index != 2 || head.affinityBypasses != 1 {
		t.Fatalf("expected earliest highest score, index=%d bypasses=%d", index, head.affinityBypasses)
	}
	head.releaseAffinity = weak.releaseAffinity
	if index := q.affinityIndex(peers, 0, "node", now, nil); index != 0 || head.affinityBypasses != 1 {
		t.Fatalf("warm head overtaken, index=%d bypasses=%d", index, head.affinityBypasses)
	}
}

func TestEngineeringClusterKVQueuesOnlyWithMeasuredPressure(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	cfg := DefaultConfig()
	cfg.KVSoftLimit, cfg.KVClusterLimit, cfg.KVHardLimit = 0.75, 0.90, 0.92
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"e1", "e2"} {
		reg.Get(id).UpdateMetrics(registry.BackendMetrics{KVCacheUsage: registry.Some(0.91)})
	}
	if _, dec, _, err := s.Pick("m1", nil); !errors.Is(err, ErrAllAtCapacity) || dec == nil || len(dec.Rejected) != 2 {
		t.Fatalf("saturated cluster did not enter the capacity queue path: %v, %+v", err, dec)
	}
	reg.Get("e2").MarkMetricsStale()
	if _, _, lease, err := s.Pick("m1", nil); err != nil {
		t.Fatalf("missing telemetry caused cluster-wide rejection: %v", err)
	} else {
		lease.Cancel()
	}
}

func TestBlueprintEffectiveKVChargesPrefillAndReservations(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	cfg := DefaultConfig()
	cfg.Weights = Weights{GPU: 1}
	cfg.KVCapacityTokens = 131072
	cfg.KVSoftLimit, cfg.KVClusterLimit, cfg.KVHardLimit = 0.75, 0.90, 0.92
	s := newSchedulerFromConfig(t, cfg, reg, 100)
	a := reg.Get("e1")
	setKVUsage(reg, "e1", 0.60, true)
	setKVUsage(reg, "e2", 0.83, true)

	pick := func(want string) *Decision {
		t.Helper()
		view, dec, lease, err := s.Pick("m1", nil)
		lease.Cancel()
		if err != nil || view.ID != want {
			if dec != nil {
				for _, c := range dec.Candidates {
					t.Logf("%s cost=%v gpu_norm=%v", c.InstanceID, c.Cost, c.GPUNorm)
				}
				t.Logf("rejected = %+v", dec.Rejected)
			}
			t.Fatalf("pick = %s, want %s: %v", view.ID, want, err)
		}
		return dec
	}
	checkPressure := func(want float64) {
		t.Helper()
		v := a.Snapshot()
		load := &schedLoad{reservedTokens: map[string]int64{v.ID: s.reservedTokensFor(v.ID)}}
		got, ok := s.effectiveKVPressure(v, load, cfg.KVCapacityTokens)
		if !ok || got < want-1e-9 || got > want+1e-9 {
			t.Fatalf("effective KV = %v (%v), want %v", got, ok, want)
		}
	}
	checkPressure(0.60)
	pick("e1")

	work := a.BeginPrefillWork(24576, 24576)
	defer work.Finish()
	checkPressure(0.7875)
	pick("e1")

	reserve := s.tryReserve(reserveRequest{InstanceID: "e1", RequiredTokens: 20480})
	if !reserve.OK {
		t.Fatalf("reserve: %+v", reserve)
	}
	defer s.newLease("e1", 20480).Cancel()
	checkPressure(0.94375)
	dec := pick("e2")
	if len(dec.Rejected) != 1 || dec.Rejected[0].InstanceID != "e1" || dec.Rejected[0].Reason != ReasonCapacityGate {
		t.Fatalf("expected effective KV rejection: %+v", dec.Rejected)
	}

	work.StartDecode()
	checkPressure(0.75625)
	pick("e1")
}

func TestBlueprintHalfOpenAdmitsOnlyOneShortStream(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	breaker := registry.BreakerConfig{FailureThreshold: 1, SuccessThreshold: 3,
		Outlier: registry.OutlierConfig{WindowSeconds: 30}}
	node := reg.Get("e1")
	node.MarkProbeFailure(breaker, "unavailable")
	if !node.TryHalfOpen(breaker) {
		t.Fatal("did not enter half-open")
	}
	node.MarkProbeSuccess(breaker)

	cfg := DefaultConfig()
	cfg.Queue.InputBuckets = [2]int{2048, 8192}
	short := newSchedulerFromConfig(t, cfg, reg, 128)
	long := newSchedulerFromConfig(t, cfg, reg, 2048)
	pick := func(s *Scheduler, body string, want string) *Lease {
		t.Helper()
		view, _, lease, err := s.Pick("m1", []byte(body))
		if err != nil || view.ID != want {
			lease.Cancel()
			t.Fatalf("pick = %s, want %s: %v", view.ID, want, err)
		}
		return lease
	}

	const stream = "{\"stream\":true,\"max_tokens\":16}"
	pick(long, stream, "e2").Cancel()
	pick(short, "{\"stream\":true,\"max_tokens\":4096}", "e2").Cancel()
	pick(short, "{\"stream\":false,\"max_tokens\":16}", "e2").Cancel()
	trial := pick(short, stream, "e1")
	defer trial.Cancel()
	if trial.InferenceProbe() == nil || !node.Snapshot().ProbeInFlight {
		t.Fatal("short stream did not obtain a trial")
	}
	pick(short, stream, "e2").Cancel()
	trial.Cancel()
	if node.Snapshot().ProbeInFlight {
		t.Fatal("cancel did not release the trial")
	}
	pick(short, stream, "e1").Cancel()
}
