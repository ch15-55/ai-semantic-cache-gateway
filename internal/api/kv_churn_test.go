package api

import (
	"fmt"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestKVChurnChangesContinuationRoutingAndRecovers(t *testing.T) {
	const model = "model"
	const halfLife = 120 * time.Millisecond
	dir := prefix.NewDirectory(prefix.Options{BlockRunes: 32})
	kv := dir.EnableKVEvents(t.Context(), prefix.KVEventsOptions{Push: true, ChurnHalfLife: halfLife})
	defer kv.Close()
	reg := registry.New(&config.Config{Models: []config.ModelConfig{{
		Name: model, MaxContext: 32768, Endpoints: []config.EndpointConfig{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}},
	}}}, registry.Options{})
	cfg := routing.DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 8
	cfg.Weights = routing.Weights{Concurrency: .5, PrefixAffinity: 3}
	cfg.AffinityQueueSoftLimit = 4
	cfg.AffinityQueueSpill = routing.AffinityQueueSpill{
		StickySecondary: true, MinReusedTokens: 1, MaxInflight: 6, MaxWaiting: 2,
	}
	s, err := routing.NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetLogDecisions(true)
	s.SetAffinityProvider(newAffinityProvider(dir))
	kv.SetTargets([]prefix.KVEventTarget{
		{InstanceID: "a", EngineModel: model, RouteModel: model},
		{InstanceID: "b", EngineModel: model, RouteModel: model},
	})

	body := []byte(`{"messages":[{"role":"system","content":"Consult the recorded station schedule before returning the result."},{"role":"user","content":"Which station?"},{"role":"assistant","content":"Station five."},{"role":"user","content":"Is it active?"}]}`)
	norm, err := normalizeMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	chain := dir.Blocks(norm, model)
	keys := chain.Keys()
	dir.ObserveBlocks(chain, "a") // This is the known previous-turn owner.
	var unrelated []string
	for i := range 32 {
		unrelated = append(unrelated, fmt.Sprintf("block:%016x", 400+i))
	}
	var sequence int64
	push := func(id string, kind prefix.KVEventType, snapshot bool, blocks []string) {
		t.Helper()
		sequence++
		if err := kv.Push(prefix.KVEvent{InstanceID: id, Model: model, Type: kind, Snapshot: snapshot,
			BlockHashes: blocks, TimestampNS: sequence}); err != nil {
			t.Fatal(err)
		}
	}
	push("a", prefix.BlockStored, true, append(append([]string{}, keys...), unrelated...))
	push("b", prefix.BlockStored, true, keys)
	pick := func(want string) routing.ScoreBreakdown {
		t.Helper()
		view, decision, lease, err := s.Pick(model, body)
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Cancel()
		if view.ID != want {
			t.Fatalf("wanted %s, picked %s, candidates %+v", want, view.ID, decision.Candidates)
		}
		for _, row := range decision.Candidates {
			if row.InstanceID == "a" {
				t.Logf("chosen %s, a raw %.3f, churn %.3f, gate %.3f, sticky %t",
					view.ID, row.AffinityRaw, row.KVEvictionPressure, row.KVEvictionGate, row.ContinuationSticky)
				return row
			}
		}
		t.Fatal("missing a score")
		return routing.ScoreBreakdown{}
	}
	if first := pick("a"); first.AffinityRaw != 1 || !first.ContinuationSticky || first.KVEvictionPressure != 0 {
		t.Fatal("initial continuation is not warm and sticky")
	}
	push("a", prefix.BlockRemoved, false, unrelated)
	if during := pick("b"); during.AffinityRaw != 1 || during.KVEvictionPressure < .55 ||
		during.KVEvictionGate > .2 || during.ContinuationSticky {
		t.Fatalf("removing unrelated blocks did not reduce the reward of this still-hot prefix: %+v", during)
	}
	push("a", prefix.AllBlocksCleared, false, nil)
	push("a", prefix.BlockStored, true, keys)
	if clear := pick("b"); clear.KVEvictionPressure < .8 || clear.AffinityRaw != 1 {
		t.Fatal("clear pressure should survive immediate prefix repopulation")
	}
	time.Sleep(4 * halfLife)
	if recovered := pick("a"); recovered.KVEvictionPressure <= 0 || recovered.KVEvictionPressure > .1 || !recovered.ContinuationSticky {
		t.Fatal("continuation did not recover as eviction pressure decayed")
	}
}
