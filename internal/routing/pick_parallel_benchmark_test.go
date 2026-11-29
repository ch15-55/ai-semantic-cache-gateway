package routing

import (
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func BenchmarkSchedulerPickParallel(b *testing.B) {
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: "m1", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{
			{ID: "a", Weight: 1}, {ID: "b", Weight: 1},
			{ID: "c", Weight: 1}, {ID: "d", Weight: 1},
		},
	}}}, registry.Options{})
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1280
	cfg.AffinityQueueSoftRatio = .85
	cfg.PrefillBurstCost = .16
	cfg.Weights = Weights{Concurrency: .55, Queue: .15, EWMATTFT: .15, TPOT: .15, PrefixAffinity: 4.25}
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 2048})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	body := []byte(`{"model":"m1","max_tokens":32,"stream":true}`)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			view, decision, lease, err := s.Pick("m1", body)
			if err != nil {
				b.Error(err)
				return
			}
			inst := reg.Get(view.ID)
			inst.OnRequestStart()
			work := inst.BeginPrefillWork(decision.RequiredTokens, int64(decision.PromptTokens))
			lease.Commit()
			work.StartDecode()
			s.FinishWork(work, view.ID, OutputClassShort)
			inst.OnRequestEndCanceled()
		}
	})
}
