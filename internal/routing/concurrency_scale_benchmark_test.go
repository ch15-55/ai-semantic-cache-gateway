package routing

import (
	"fmt"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// Offline selection only: no network, backend work or throughput claim.
func BenchmarkConcurrencyScalePick(b *testing.B) {
	benchmarkConcurrencyScale(b, false)
}

func BenchmarkConcurrencyScaleExplain(b *testing.B) {
	benchmarkConcurrencyScale(b, true)
}

func benchmarkConcurrencyScale(b *testing.B, explain bool) {
	for _, nodes := range []int{2, 8, 32, 128} {
		b.Run(fmt.Sprintf("nodes_%d", nodes), func(b *testing.B) {
			eps := make([]config.EndpointConfig, nodes)
			for i := range eps {
				eps[i] = config.EndpointConfig{ID: fmt.Sprintf("n%03d", i), URL: "http://backend.invalid", Weight: 1}
			}
			reg := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "m1", BackendModel: "m1", MaxContext: 32768, Endpoints: eps}}}, registry.Options{})
			for _, ep := range eps {
				inst := reg.Get(ep.ID)
				inst.ForceHealthy()
				inst.OnRequestDecode(.2, 12, 50)
				inst.OnRequestStart()
			}
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 1024
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 100})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			s.SetLogDecisions(true)
			body := []byte(`{"model":"m1","max_tokens":64,"stream":true}`)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if explain {
					rows, _, _, err := s.Explain("m1", body)
					if err != nil || len(rows) != nodes {
						b.Fatalf("Explain: %v, rows=%d", err, len(rows))
					}
					continue
				}
				_, decision, lease, err := s.Pick("m1", body)
				if err != nil {
					b.Fatal(err)
				}
				if len(decision.Candidates) != nodes || len(decision.Candidates[0].DecisionInputs) == 0 {
					b.Fatal("missing decision evidence")
				}
				lease.Cancel()
			}
		})
	}
}
