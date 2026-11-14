package routing

import (
	"testing"

	"maas-smart-gateway/internal/registry"
)

func TestOriginFirstTokenBandAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ttft       [3]float64
		load       [3]int
		cap        int64
		down, want string
	}{
		{"latency_jitter_with_spare_fast_peer", [3]float64{200, 230, 400}, [3]int{16, 8, 0}, 0, "", "b"},
		{"identity_a", [3]float64{200, 400, 400}, [3]int{}, 0, "", "a"},
		{"identity_b", [3]float64{400, 200, 400}, [3]int{}, 0, "", "b"},
		{"fast_capacity_exhausted", [3]float64{200, 400, 500}, [3]int{16, 0, 0}, 16, "", "b"},
		{"fast_unhealthy", [3]float64{200, 230, 400}, [3]int{}, 0, "a", "b"},
		{"observed_fast_queue_cost_changed", [3]float64{800, 400, 500}, [3]int{24, 0, 0}, 0, "", "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "a", "b", "c")
			for j, id := range []string{"a", "b", "c"} {
				reg.Get(id).ForceHealthy()
				reg.Get(id).UpdateMetrics(registry.BackendMetrics{GPUUsage: registry.Some(0.0), Waiting: registry.Some(int64(0))})
				scaleObservation(reg, id, tc.ttft[j], 8, tc.load[j])
			}
			if tc.down != "" {
				reg.Get(tc.down).ForceOpen()
			}
			cfg := DefaultConfig()
			cfg.Strategy = StrategyFirstToken
			cfg.MaxConcurrencyPerInstance = tc.cap
			cfg.TieEpsilon = .25
			s, err := NewScheduler(cfg, reg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			for j := 0; j < 16; j++ {
				v, _, lease, err := s.Pick("m1", nil)
				if err != nil {
					t.Fatal(err)
				}
				lease.Cancel()
				if v.ID != tc.want {
					t.Fatalf("want %s got %s", tc.want, v.ID)
				}
			}
			if s.TotalReserved() != 0 {
				t.Fatal("lease leaked")
			}
		})
	}
}
