package routing

import (
	"sync"
	"testing"

	"maas-smart-gateway/internal/registry"
)

func holdSoftPDWork(t *testing.T, inst *registry.Instance, prompt int64, decode bool) {
	t.Helper()
	inst.OnRequestStart()
	work := inst.BeginPrefillWork(prompt+128, prompt)
	if decode {
		work.StartDecode()
	}
	t.Cleanup(func() {
		work.Finish()
		inst.OnRequestEndCanceled()
	})
}

func softPDTestScheduler(t *testing.T, reg *registry.Registry, prompt int, enabled bool) *Scheduler {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Weights = Weights{Concurrency: 1}
	cfg.SoftPD.Enabled = enabled
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: prompt})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func assertSoftPDPick(t *testing.T, s *Scheduler, exclude map[string]bool, wantID, wantRole string) *Decision {
	t.Helper()
	v, decision, lease, err := s.PickExcluding("m1", nil, exclude)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Cancel()
	if v.ID != wantID || decision.SoftPDRole != wantRole {
		t.Fatalf("picked %s with role %s, want %s with role %s", v.ID, decision.SoftPDRole, wantID, wantRole)
	}
	return decision
}

func TestSoftPDLongBurstAndNoAlternativeFallback(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	for range 3 {
		holdSoftPDWork(t, reg.Get("a"), 8192, false)
	}
	for range 2 {
		holdSoftPDWork(t, reg.Get("b"), 256, true)
	}
	assertSoftPDPick(t, softPDTestScheduler(t, reg, 8192, false), nil, "b", "")
	s := softPDTestScheduler(t, reg, 8192, true)
	assertSoftPDPick(t, s, nil, "a", softPDPrefillIsolated)
	fallback := assertSoftPDPick(t, s, map[string]bool{"a": true}, "b", softPDFallback)
	if _, ok := fallback.Candidates[0].Contribution["soft_pd"]; ok {
		t.Fatal("the sole decode-heavy candidate should keep its base cost")
	}
}

func TestSoftPDProtectsShortAndFallsBackToBaseCost(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	holdSoftPDWork(t, reg.Get("a"), 8192, false)
	for range 2 {
		holdSoftPDWork(t, reg.Get("b"), 256, true)
	}
	off := softPDTestScheduler(t, reg, 256, false)
	on := softPDTestScheduler(t, reg, 256, true)
	assertSoftPDPick(t, off, nil, "a", "")
	assertSoftPDPick(t, on, nil, "b", softPDDecodeProtected)
	holdSoftPDWork(t, reg.Get("b"), 8192, false)
	base := assertSoftPDPick(t, off, nil, "a", "")
	fallback := assertSoftPDPick(t, on, nil, "a", softPDFallback)
	if base.Cost != fallback.Cost {
		t.Fatalf("fallback cost %v differs from base cost %v", fallback.Cost, base.Cost)
	}
}

func TestSoftPDClassifiesRemainingPrefill(t *testing.T) {
	cfg := DefaultConfig().SoftPD
	v := registry.InstanceView{Signals: registry.Signals{ActiveDecode: 2}}
	for _, tc := range []struct {
		coverage, pressure float64
		role               string
	}{
		{0, 1, softPDPrefillIsolated},
		{0.5, 1, softPDPrefillIsolated},
		{0.6, 0, softPDDecodeProtected},
		{0.75, 0, softPDPrefixExempt},
	} {
		if got := scoreSoftPD(cfg, 8192, tc.coverage, v, 2); got.role != tc.role || got.pressure != tc.pressure {
			t.Errorf("coverage %v: got %+v, want %s / %v", tc.coverage, got, tc.role, tc.pressure)
		}
	}
}

func TestSoftPDLongBurstAccountsForFirstTokenHandoff(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	for range 3 {
		holdSoftPDWork(t, reg.Get("a"), 8192, false)
	}
	holdSoftPDWork(t, reg.Get("b"), 256, false)
	assertSoftPDPick(t, softPDTestScheduler(t, reg, 8192, false), nil, "b", "")
	assertSoftPDPick(t, softPDTestScheduler(t, reg, 8192, true), nil, "a", softPDPrefillIsolated)
}

func TestSoftPDShortReusesDecodeWithHeadroom(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	holdSoftPDWork(t, reg.Get("b"), 256, true)
	cfg := DefaultConfig()
	cfg.Weights = Weights{Concurrency: .7, Queue: .3}
	cfg.SoftPD.Enabled = true
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 256})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	assertSoftPDPick(t, s, nil, "b", softPDDecodeProtected)
	holdSoftPDWork(t, reg.Get("b"), 256, true)
	assertSoftPDPick(t, s, nil, "a", softPDDecodeProtected)
}

func TestSoftPDConcurrentScoringAndPhaseHandoffs(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	long := softPDTestScheduler(t, reg, 8192, true)
	short := softPDTestScheduler(t, reg, 256, true)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, s := range []*Scheduler{long, short} {
		for range 8 {
			workers.Go(func() {
				<-start
				for range 24 {
					v, decision, lease, err := s.Pick("m1", nil)
					if err != nil {
						t.Error(err)
						return
					}
					if decision.SoftPDRole == "" {
						t.Error("missing soft PD role")
					}
					inst := reg.Get(v.ID)
					inst.OnRequestStart()
					work := inst.BeginPrefillWork(decision.RequiredTokens, int64(decision.PromptTokens))
					lease.Commit()
					work.StartDecode()
					work.Finish()
					inst.OnRequestEndCanceled()
				}
			})
		}
	}
	close(start)
	workers.Wait()
	for _, v := range reg.RoutingInstances("m1") {
		if v.Signals.Concurrency != 0 || v.Signals.PrefillInflightTokens != 0 || v.Signals.ActiveDecode != 0 {
			t.Errorf("%s leaked work counters", v.ID)
		}
	}
}
