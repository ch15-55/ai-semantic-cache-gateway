package routing

import (
	"testing"

	"maas-smart-gateway/internal/registry"
)

// These directed cases use only pre-dispatch registry observations. They do
// not assert queueing/throughput gains, which require the live paired runs.
func TestOriginTTFTWeightDirected(t *testing.T) {
	for _, tc := range []struct {
		name, faster string
		cap          int64
		busy         int
		observedFast float64
		wantFast     bool
	}{
		{"identity_a", "a", 0, 16, 120, true},
		{"identity_b", "b", 0, 16, 120, true},
		{"fast_at_capacity", "a", 16, 16, 120, false},
		{"fast_queue_visible_in_ttft", "a", 0, 24, 800, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "a", "b")
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = tc.cap
			cfg.OutputPools = DefaultOutputPoolConfig()
			cfg.OutputPools.Enabled = true
			cfg.DefaultOutputTokens = 128
			medium := *cfg.OutputPools.MediumWeights
			medium.EWMATTFT = 20
			cfg.OutputPools.MediumWeights = &medium
			cfg.TieEpsilon = .0001
			cfg.ExplorationBonus = 0
			for _, id := range []string{"a", "b"} {
				in := reg.Get(id)
				in.ForceHealthy()
				in.UpdateMetrics(registry.BackendMetrics{GPUUsage: registry.Some(.1), Waiting: registry.Some(int64(0))})
				ttft, inflight := 260.0, 0
				if id == tc.faster {
					ttft, inflight = tc.observedFast, tc.busy
				}
				scaleObservation(reg, id, ttft, 8, inflight)
			}
			s, err := NewScheduler(cfg, reg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			for k := 0; k < 32; k++ {
				v, _, lease, err := s.Pick("m1", nil)
				if err != nil {
					t.Fatal(err)
				}
				lease.Cancel()
				if (v.ID == tc.faster) != tc.wantFast {
					t.Fatalf("chosen=%s faster=%s wantFast=%v", v.ID, tc.faster, tc.wantFast)
				}
			}
			if s.TotalReserved() != 0 {
				t.Fatal("reservation leaked")
			}
		})
	}
}

func TestOriginTTFTWeightKeepsFasterPeerOutOfQueue(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	for _, id := range []string{"a", "b"} {
		reg.Get(id).ForceHealthy()
		reg.Get(id).UpdateMetrics(registry.BackendMetrics{GPUUsage: registry.Some(0.0), Waiting: registry.Some(int64(0))})
	}
	scaleObservation(reg, "a", 120, 8, 16)
	scaleObservation(reg, "b", 120, 8, 8)
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 0
	cfg.OutputPools = DefaultOutputPoolConfig()
	cfg.OutputPools.Enabled = true
	cfg.DefaultOutputTokens = 128
	medium := *cfg.OutputPools.MediumWeights
	medium.EWMATTFT = 20
	cfg.OutputPools.MediumWeights = &medium
	cfg.TieEpsilon, cfg.ExplorationBonus = .0001, 0
	s, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for k := 0; k < 64; k++ {
		v, _, lease, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if v.ID != "b" {
			t.Fatal("sent work to busy peer while equally fast peer had spare capacity")
		}
	}
}
