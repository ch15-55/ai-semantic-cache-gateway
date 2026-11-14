package routing

import (
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func capacityScheduler(t *testing.T, enabled bool) (*Scheduler, *registry.Registry) {
	t.Helper()
	r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "node", URL: "http://node", Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: enabled})
	r.Get("node").ForceHealthy()
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1
	s, err := NewScheduler(cfg, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, r
}

func TestCapacityObserverCountsOnlySuccessfulAdmissionAndKeepsCancel(t *testing.T) {
	s, r := capacityScheduler(t, true)
	_, dec, lease, err := s.Pick("model", nil)
	if err != nil {
		t.Fatal(err)
	}
	if dec.Capacity == nil || dec.Capacity.Snapshot().Selected.Admitted != 1 {
		t.Fatal("successful admission missing")
	}
	if _, _, _, err = s.Pick("model", nil); err == nil {
		t.Fatal("observer bypassed capacity")
	}
	if r.Get("node").Snapshot().Capacity.Captured.Admitted != 1 {
		t.Fatal("rejected request counted as admitted")
	}
	lease.Cancel()
	lease.Cancel()
	got := r.Get("node").Snapshot()
	if got.Capacity.Captured.Admitted != 1 || got.Capacity.Captured.DoStarted != 0 || s.reservedFor("node") != 0 {
		t.Fatal("cancel altered facts or leaked reserve")
	}
	_, next, second, err := s.Pick("model", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Cancel()
	if next.Capacity.Snapshot().Selected.Admitted != 2 || next.Capacity.PrepareDoEntry().StartDo().ActualDo.DoStarted != 1 {
		t.Fatal("admission and actual Do conflated")
	}
}

func TestCapacityObserverOffOnPreservesDecisionAndLease(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		s, r := capacityScheduler(t, enabled)
		v, dec, lease, err := s.Pick("model", nil)
		if err != nil {
			t.Fatal(err)
		}
		if v.ID != "node" || dec.Chosen != "node" || (dec.Capacity != nil) != enabled {
			t.Fatal("unexpected selection")
		}
		r.Get("node").OnRequestStart()
		lease.Commit()
		lease.Cancel()
		if s.reservedFor("node") != 0 || r.Get("node").Snapshot().Signals.Concurrency != 1 {
			t.Fatal("lease behavior changed")
		}
	}
}

func TestCapacityObserverSpeedSwapAndSaturatedFastNode(t *testing.T) {
	for _, swapped := range []bool{false, true} {
		for _, saturated := range []bool{false, true} {
			var reference string
			for _, enabled := range []bool{false, true} {
				r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
					Endpoints: []config.EndpointConfig{{ID: "left", URL: "http://left", Weight: 1}, {ID: "right", URL: "http://right", Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: enabled})
				fast, slow := "left", "right"
				if swapped {
					fast, slow = slow, fast
				}
				for id, ttft := range map[string]float64{fast: 120, slow: 260} {
					in := r.Get(id)
					in.ForceHealthy()
					in.OnRequestStart()
					in.OnRequestEnd(.5, ttft, false)
				}
				if saturated {
					r.Get(fast).OnRequestStart()
				}
				cfg := DefaultConfig()
				cfg.MaxConcurrencyPerInstance = 1
				cfg.Weights = Weights{EWMATTFT: 1}
				cfg.TieEpsilon, cfg.HysteresisBonus, cfg.ExplorationBonus = 0, 0, 0
				s, err := NewScheduler(cfg, r, nil)
				if err != nil {
					t.Fatal(err)
				}
				v, _, lease, err := s.Pick("model", nil)
				if err != nil {
					s.Close()
					t.Fatal(err)
				}
				lease.Cancel()
				s.Close()
				want := fast
				if saturated {
					want = slow
				}
				if v.ID != want {
					t.Fatalf("swapped=%v saturated=%v observer=%v chose %s want %s", swapped, saturated, enabled, v.ID, want)
				}
				if enabled && v.ID != reference {
					t.Fatal("observer changed directed outcome")
				}
				reference = v.ID
			}
		}
	}
}
