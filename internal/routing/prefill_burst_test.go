package routing

import (
	"math"
	"math/rand"
	"sync"
	"testing"

	"maas-smart-gateway/internal/registry"
)

func prefillBurstScheduler(t *testing.T, penalty float64) *Scheduler {
	t.Helper()
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	for _, id := range []string{"a", "b", "c", "d"} {
		inst := reg.Get(id)
		for i := 0; i < 15; i++ {
			inst.OnRequestStart()
			work := inst.BeginPrefillWork(200, 130)
			work.StartDecode()
			if id == "a" && i < 14 {
				work.Finish()
				inst.OnRequestEndCanceled()
			}
		}
		inst.UpdateMetrics(registry.BackendMetrics{
			Running:      registry.Some(inst.InFlight()),
			Waiting:      registry.Some(int64(0)),
			KVCacheUsage: registry.Some(0.02),
		})
	}

	cfg := DefaultConfig()
	cfg.Weights = Weights{GPU: .35, Queue: .25, EWMATTFT: .20, ContextMismatch: .20, PrefixAffinity: .40}
	cfg.MaxConcurrencyPerInstance = 32
	cfg.KVSoftLimit, cfg.KVHardLimit, cfg.KVCapacityTokens = .75, .92, 131072
	cfg.PrefillBurstCost = penalty
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 130})
	if err != nil {
		t.Fatal(err)
	}
	s.rnd = rand.New(rand.NewSource(1))
	t.Cleanup(s.Close)
	return s
}

var prefillBurstBody = []byte(`{"stream":true,"max_tokens":64}`)

func TestWeightedPrefillBurstConcurrentDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
	}{
		{"twelve", 12},
		{"sixteen", 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := prefillBurstScheduler(t, .16)
			start := make(chan struct{})
			chosen := make(chan string, tc.n)
			var workers sync.WaitGroup
			for i := 0; i < tc.n; i++ {
				workers.Go(func() {
					<-start
					v, _, lease, err := s.Pick("m1", prefillBurstBody)
					if err != nil {
						t.Error(err)
						return
					}
					// Keep all leases pending through the same collector snapshot.
					t.Cleanup(lease.Cancel)
					chosen <- v.ID
				})
			}
			close(start)
			workers.Wait()
			close(chosen)
			counts := make(map[string]int)
			for id := range chosen {
				counts[id]++
			}
			for _, id := range []string{"a", "b", "c", "d"} {
				if counts[id] != tc.n/4 {
					t.Fatalf("concurrent placement = %v, want %d per replica", counts, tc.n/4)
				}
			}
		})
	}
}

func TestWeightedPrefillBurstSequentialHandoff(t *testing.T) {
	for _, penalty := range []float64{0, .16} {
		s := prefillBurstScheduler(t, penalty)
		counts := make(map[string]int)
		for i := 0; i < 12; i++ {
			v, decision, lease, err := s.Pick("m1", prefillBurstBody)
			if err != nil {
				t.Fatal(err)
			}
			counts[v.ID]++
			inst := s.reg.Get(v.ID)
			inst.OnRequestStart()
			work := inst.BeginPrefillWork(decision.RequiredTokens, int64(decision.PromptTokens))
			lease.Commit()
			t.Cleanup(func() {
				work.Finish()
				inst.OnRequestEndCanceled()
			})
			if penalty > 0 && i < 8 {
				scores := make(map[string]float64)
				for _, row := range decision.Candidates {
					scores[row.InstanceID] = row.Cost
				}
				t.Logf("pick %d = %s, costs %v", i+1, v.ID, scores)
			}
		}

		if penalty == 0 {
			if counts["a"] < 10 {
				t.Fatalf("control failed to reproduce old burst: %v", counts)
			}
		} else {
			for _, id := range []string{"a", "b", "c", "d"} {
				if counts[id] != 3 {
					t.Fatalf("committed prefill placement = %v, want 3 per replica", counts)
				}
			}
		}
	}
}

func TestWeightedPrefillBurstChargesTokensUntilDecode(t *testing.T) {
	s := prefillBurstScheduler(t, .16)
	inst := s.reg.Get("a")
	inst.OnRequestStart()
	work := inst.BeginPrefillWork(2400, 2000)
	t.Cleanup(func() { work.Finish(); inst.OnRequestEndCanceled() })
	explain := func() ScoreBreakdown {
		t.Helper()
		rows, _, _, err := s.Explain("m1", prefillBurstBody)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.InstanceID == "a" {
				return row
			}
		}
		t.Fatal("replica a missing from Explain")
		return ScoreBreakdown{}
	}
	pending := explain()
	want := .16 * 2000 / 512
	if pending.PrefillInflight != 1 || pending.PrefillTokens != 2000 || math.Abs(pending.Contribution["prefill_burst"]-want) > 1e-9 {
		t.Fatalf("wrong token-adjusted prefill cost: %+v", pending)
	}
	work.StartDecode()
	got := explain()
	if got.PrefillInflight != 0 || got.PrefillTokens != 0 || got.Contribution["prefill_burst"] != 0 {
		t.Fatalf("active decode was charged as prefill: %+v", got)
	}
}

func TestWeightedPrefillBurstSpreadsLongInputsAcrossFourReplicas(t *testing.T) {
	s := prefillBurstScheduler(t, .16)
	s.est = fakeEstimator{tokens: 4500}
	counts := make(map[string]int)
	for range 12 {
		view, decision, lease, err := s.Pick("m1", prefillBurstBody)
		if err != nil {
			t.Fatal(err)
		}
		inst := s.reg.Get(view.ID)
		inst.OnRequestStart()
		work := inst.BeginPrefillWork(decision.RequiredTokens, int64(decision.PromptTokens))
		lease.Commit()
		t.Cleanup(func() { work.Finish(); inst.OnRequestEndCanceled() })
		counts[view.ID]++
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		if counts[id] != 3 {
			t.Fatalf("4500-token burst placement = %v, want three per replica", counts)
		}
	}
}
