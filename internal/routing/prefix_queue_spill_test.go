package routing

import (
	"errors"
	"reflect"
	"testing"

	"maas-smart-gateway/internal/registry"
)

func TestStickyPrefixCapacityFallbackSerializesColdLeases(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c")
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 4
	cfg.AffinityQueueSoftLimit = 2
	cfg.PrefixMaxReplicas = 4
	cfg.AffinityQueueSpill = AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 192, MaxInflight: 3, MaxWaiting: 1}
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 8192})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	s.SetAffinityProvider(blockQueueAffinity{fakeAffinity: &fakeAffinity{weights: map[string]float64{"a": .95}}, key: "shared-prefix"})
	for range cfg.MaxConcurrencyPerInstance {
		reg.Get("a").OnRequestStart()
	}
	body := []byte("shared-prefix")
	first, decision, lease, err := s.Pick("m1", body)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lease.Cancel)
	if first.ID == "a" || !decision.PrefixQueueSpill || !reflect.DeepEqual(decision.PrefixHotReplicas, []string{"a"}) || lease.prefixWarmup == nil {
		t.Fatalf("cold fallback %s: spill=%t hot=%v tracked=%t", first.ID, decision.PrefixQueueSpill, decision.PrefixHotReplicas, lease.prefixWarmup != nil)
	}
	reg.Get(first.ID).OnRequestStart()
	lease.Commit()
	if _, _, other, err := s.Pick("m1", body); !errors.Is(err, ErrAllAtCapacity) {
		other.Cancel()
		t.Fatalf("a second cold prefill passed while the first was in flight: %v", err)
	}
	reg.Get(first.ID).OnRequestEnd(.5, 0, true)
	lease.Cancel()
	next, _, retry, err := s.PickExcluding("m1", body, map[string]bool{first.ID: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(retry.Cancel)
	if next.ID == "a" || next.ID == first.ID || retry.prefixWarmup == nil {
		t.Fatalf("failed warmup did not release reservation for a replacement: %s -> %s", first.ID, next.ID)
	}
}

func TestStickyPrefixSpillsToIdleColdWhenWarmBecomesUnavailableDuringWarmup(t *testing.T) {
	for name, full := range map[string]bool{"full": true, "unhealthy": false} {
		t.Run(name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "a", "b", "c")
			cfg := DefaultConfig()
			cfg.MaxConcurrencyPerInstance = 4
			cfg.AffinityQueueSoftLimit = 2
			cfg.PrefixMaxReplicas = 4
			cfg.AffinityQueueSpill = AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 192, MaxInflight: 3, MaxWaiting: 1}
			s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 8192})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			s.SetAffinityProvider(blockQueueAffinity{fakeAffinity: &fakeAffinity{weights: map[string]float64{"a": .95}}, key: "shared-prefix"})
			body := []byte("shared-prefix")
			for range 3 {
				reg.Get("a").OnRequestStart()
			}
			pending, _, first, err := s.Pick("m1", body)
			if err != nil || pending.ID == "a" || first.prefixWarmup == nil {
				t.Fatalf("expected a cold warmup under soft pressure: %s, %v", pending.ID, err)
			}
			t.Cleanup(first.Cancel)
			if full {
				reg.Get("a").OnRequestStart()
			} else {
				reg.Get("a").ForceOpen()
			}
			reg.Get(pending.ID).OnRequestStart()
			first.Commit()
			next, decision, lease, err := s.Pick("m1", body)
			if err != nil {
				t.Fatalf("idle cold replica should absorb warm capacity overflow: %v", err)
			}
			t.Cleanup(lease.Cancel)
			if next.ID == "a" || next.ID == pending.ID || !decision.PrefixQueueSpill || lease.prefixWarmup == nil {
				t.Fatalf("unexpected overflow: instance=%s decision=%+v", next.ID, decision)
			}
		})
	}
}

func TestStickyPrefixCapacityFallbackHonorsWarmLimit(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c")
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 4
	cfg.AffinityQueueSoftLimit = 2
	cfg.PrefixMaxReplicas = 2
	cfg.AffinityQueueSpill = AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 192, MaxInflight: 3, MaxWaiting: 1}
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 8192})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	s.SetAffinityProvider(blockQueueAffinity{fakeAffinity: &fakeAffinity{weights: map[string]float64{"a": .95, "b": .95}}, key: "shared-prefix"})
	for _, id := range []string{"a", "b"} {
		for range cfg.MaxConcurrencyPerInstance {
			reg.Get(id).OnRequestStart()
		}
	}
	_, decision, lease, err := s.Pick("m1", []byte("shared-prefix"))
	if !errors.Is(err, ErrAllAtCapacity) || decision == nil || !reflect.DeepEqual(decision.PrefixHotReplicas, []string{"a", "b"}) {
		lease.Cancel()
		t.Fatalf("expected the replica cap to block a third cold copy: %v", err)
	}
}

func TestStickyPrefixSpillExpandsOnlyAfterObservedWarmth(t *testing.T) {
	state := &modelPickState{warmups: make(map[string]*prefixWarmup)}
	ctx := scoreContext{
		Config: scoreConfig{
			AffinityQueueSoftLimit: 163,
			PrefixMaxReplicas:      4,
			AffinityQueueSpill:     AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 192, MaxInflight: 186, MaxWaiting: 19},
		},
		AffinityKey: "shared-prefix", ColdPrefixObserved: true, promptTokens: 8192,
		pressureAffinity: func(string, float64) float64 { return 1 },
	}
	heat := map[string]float64{"a": .95}
	load := map[string]int64{}
	decision := &Decision{}
	plan := func() (prefixSpillPlan, []ScoreBreakdown) {
		var scores []ScoreBreakdown
		for _, id := range []string{"a", "b", "c", "d"} {
			scores = append(scores, ScoreBreakdown{InstanceID: id, AffinityRaw: heat[id],
				AffinityNorm: heat[id], EffectiveInflight: load[id]})
		}
		out := rankPrefixQueueSpill(ctx, state, scores, 4.25, decision)
		stableSortScores(scores)
		return out, scores
	}
	steady, scores := plan()
	if steady.pressured || steady.warming != "" || scores[0].InstanceID != "a" {
		t.Fatalf("steady requests lost their primary: %+v", steady)
	}
	load["a"] = 8
	for level := 1; level < 4; level++ {
		if level == 3 {
			for node := range heat {
				load[node] = 12
			}
		}
		spill, scores := plan()
		if !spill.holdCold || spill.warming == "" || scores[0].InstanceID != spill.warming ||
			len(decision.PrefixHotReplicas) != level || heat[spill.warming] > 0 {
			t.Fatalf("level %d did not reserve a cold destination: %+v %+v", level, spill, decision.PrefixHotReplicas)
		}
		state.warmups[ctx.AffinityKey] = &prefixWarmup{instance: spill.warming}
		waiting, _ := plan()
		if !waiting.holdCold || waiting.warming != "" || len(decision.PrefixHotReplicas) != level {
			t.Fatalf("level %d admitted another unconfirmed destination: %+v", level, waiting)
		}
		heat[spill.warming], load[spill.warming] = .9, 5
	}
	load["a"] = 16
	spill, scores := plan()
	if spill.warming != "" || spill.holdCold || scores[0].InstanceID == "a" ||
		!reflect.DeepEqual(decision.PrefixHotReplicas, []string{"a", "b", "c", "d"}) {
		t.Fatalf("spill did not use the lightest observed node: %+v %+v", spill, decision.PrefixHotReplicas)
	}
}

func TestStickyPrefixColdCopyRequiresPressureForLongInputs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tokens int
		base   int64
		skew   int64
		queue  int64
		warm   bool
	}{
		{name: "light load keeps the absolute gap", tokens: 8192, base: 3, skew: 2, warm: true},
		{name: "moderate prompt warms on skew", tokens: 8192, skew: 4, warm: true},
		{name: "long prompt stays on warm replica under mild skew", tokens: 16384, skew: 4},
		{name: "long prompt warms on severe skew", tokens: 16384, skew: 10, warm: true},
		{name: "real queue permits long prompt warmup", tokens: 16384, skew: 4, queue: 1, warm: true},
		{name: "busy cluster avoids a marginal cold copy", tokens: 8192, base: 120, skew: 12, queue: 1},
		{name: "busy cluster accepts a clearly lighter cold replica", tokens: 8192, base: 120, skew: 15, queue: 1, warm: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := scoreContext{
				Config: scoreConfig{
					AffinityQueueSoftLimit: 163,
					PrefixMaxReplicas:      4,
					PrefixEarlyWarmMax:     8192,
					AffinityQueueSpill:     AffinityQueueSpill{StickySecondary: true, MinReusedTokens: 192, MaxInflight: 186, MaxWaiting: 19},
				},
				AffinityKey: "shared-prefix", ColdPrefixObserved: true, promptTokens: tc.tokens,
				pressureAffinity: func(string, float64) float64 { return 1 },
			}
			warm := ScoreBreakdown{InstanceID: "a", AffinityRaw: .95, AffinityNorm: .95, EffectiveInflight: tc.base + tc.skew, RawQueue: tc.queue}
			if tc.queue > 0 {
				warm.BackendQueueRank = 2
			}
			scores := []ScoreBreakdown{warm, {InstanceID: "b", EffectiveInflight: tc.base}}
			plan := rankPrefixQueueSpill(ctx, &modelPickState{}, scores, 4.25, &Decision{})
			if (plan.warming == "b") != tc.warm {
				t.Fatalf("unexpected cold-copy decision: %+v", plan)
			}
		})
	}
}

func TestStickyPrefixKeepsAffinityAboveSoftLimitWithoutQueue(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 128
	cfg.AffinityQueueSoftRatio = .85
	cfg.AffinityQueueSpill = AffinityQueueSpill{
		StickySecondary: true, MinReusedTokens: 192, MaxInflightRatio: .97, MaxWaitingRatio: .10,
	}
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 4096})
	if err != nil {
		t.Fatal(err)
	}
	s.SetAffinityProvider(&fakeAffinity{weights: map[string]float64{"a": .9}})
	ctx := scoreContext{Config: scoreConfigFrom(cfg), ConfigSet: true, promptTokens: 4096,
		Load: &schedLoad{peerCount: 4, minPeerRunning: 124}, pressureAffinity: func(string, float64) float64 { return .9 }}
	view := registry.InstanceView{ID: "a", Model: "m1", Signals: registry.Signals{
		Concurrency: 125, QueueDepthVal: true, BackendRunning: 125, BackendRunningVal: true,
	}}
	stats := registry.ClusterStats{InstanceCount: 4, HealthyCount: 4, TotalConcurrency: 498, MaxConcurrency: 126}
	balanced := s.scoreWith(view, 4096, stats, cfg.Weights, nil, ctx)
	if balanced.BackendQueueRank != 0 || !balanced.PrefixQueuePreferred || balanced.AffinityNorm <= 0 {
		t.Fatalf("balanced execution lost affinity: %+v", balanced)
	}
	stats.TotalConcurrency = 450
	ctx.Load.minPeerRunning = 112
	skewed := s.scoreWith(view, 4096, stats, cfg.Weights, nil, ctx)
	if skewed.BackendQueueRank != 1 || skewed.AffinityNorm != 0 {
		t.Fatalf("skewed backend escaped the slot taper: %+v", skewed)
	}
	stats.TotalConcurrency = 498
	ctx.Load.minPeerRunning = 124
	view.Signals.QueueDepth = 1
	queued := s.scoreWith(view, 4096, stats, cfg.Weights, nil, ctx)
	if queued.BackendQueueRank != 2 || queued.AffinityNorm != 0 {
		t.Fatalf("measured queue bypassed the occupancy gate: %+v", queued)
	}
}
