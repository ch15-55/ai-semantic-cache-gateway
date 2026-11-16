package routing

import (
	"math"
	"reflect"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func TestWeightedTPOTTokenEligibility(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)
	defer s.Close()
	w := DefaultWeights()
	w.TPOT = .2
	now := time.Now()
	base := reg.Instances("m1")[0]
	base.Signals.InstantTPOTTokenMS = 10
	base.Signals.InstantTPOTTokenSamples = 1
	base.Signals.InstantTPOTTokenAt = now
	base.Signals.InstantTPOTMS = 999 // Wrong units must never feed the term.
	base.Signals.InstantTPOTSamples = 10
	base.Signals.InstantTPOTAt = now
	for _, tc := range []struct {
		name  string
		edit  func(*registry.Signals)
		valid bool
	}{
		{"fresh_usage", func(*registry.Signals) {}, true},
		{"missing", func(s *registry.Signals) { s.InstantTPOTTokenSamples = 0 }, false},
		{"stale", func(s *registry.Signals) { s.InstantTPOTTokenAt = now.Add(-stalenessFull - time.Second) }, false},
		{"no_timestamp", func(s *registry.Signals) { s.InstantTPOTTokenAt = time.Time{} }, false},
		{"future", func(s *registry.Signals) { s.InstantTPOTTokenAt = now.Add(time.Hour) }, false},
		{"derived", func(s *registry.Signals) { s.InstantTPOTTokenDerived = true }, false},
		{"zero", func(s *registry.Signals) { s.InstantTPOTTokenMS = 0 }, false},
		{"nan", func(s *registry.Signals) { s.InstantTPOTTokenMS = math.NaN() }, false},
		{"infinity", func(s *registry.Signals) { s.InstantTPOTTokenMS = math.Inf(1) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := base
			tc.edit(&v.Signals)
			b := s.score(v, 100, registry.ClusterStats{}, w, nil)
			if tc.valid {
				if !b.TPOTValid || b.TPOTSource != "instant_token" || b.RawTPOTMS != 10 || b.TPOTNorm != .2 || b.TPOTTokenFallbackReason != "" {
					t.Fatalf("token-unit signal not consumed: %+v", b)
				}
				for _, e := range decisionInputsFor(v, b) {
					if e.Field == "effective_tpot_ms" && (e.Source != "request_path_ewma" || !e.SourceSampleAt.Equal(now) || e.FallbackUsed || !e.Valid || e.Value != float64(10)) {
						t.Fatalf("effective provenance differs from selected signal: %+v", e)
					}
				}
			} else if b.TPOTValid || b.TPOTNorm != .5 || b.TPOTSource != "none" || b.TPOTTokenFallbackReason == "" {
				t.Fatalf("invalid/tokenless source must stay neutral, not use chunks: %+v", b)
			}
		})
	}
}

func TestWeightedTPOTTokenKeepsLegacyFallbacks(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)
	defer s.Close()
	w := DefaultWeights()
	w.TPOT = .2
	v := reg.Instances("m1")[0]
	v.Signals.EWMATPOTSamples = 1
	v.Signals.EWMATPOTMS = 7
	v.Signals.LastDecodeSampleAt = time.Now()
	v.Signals.BackendTPOTMSVal = true
	v.Signals.BackendTPOTMS = 13
	stats := registry.ClusterStats{MedianTPOTMS: 20}
	for _, tc := range []struct {
		source string
		value  float64
	}{{"ewma", 7}, {"backend", 13}, {"cluster", 20}} {
		b := s.score(v, 100, stats, w, nil)
		if b.TPOTSource != tc.source || b.RawTPOTMS != tc.value || !b.TPOTValid {
			t.Fatalf("fallback changed: want %s/%v got %+v", tc.source, tc.value, b)
		}
		v.Signals.EWMATPOTSamples = 0
		if tc.source == "backend" {
			v.Signals.BackendTPOTMSVal = false
		}
	}
}

func TestWeightedTPOTTokenDisabledBitIdentity(t *testing.T) {
	for _, strategy := range []string{StrategyWeightedCost, StrategyFirstToken, StrategyEstimatedCompletion, StrategyCapacityAware, StrategyServiceCurve} {
		for _, weight := range []float64{0, .2} {
			if strategy == StrategyWeightedCost && weight > 0 {
				continue
			}
			reg := buildRegistry(t, 32768, "e1")
			s := newSchedWith(t, reg, 100, func(c *Config) { c.Strategy = strategy })
			w := DefaultWeights()
			w.TPOT = weight
			v := reg.Instances("m1")[0]
			before := s.score(v, 100, registry.ClusterStats{}, w, nil)
			v.Signals.InstantTPOTTokenMS = 99999
			v.Signals.InstantTPOTTokenSamples = 100
			v.Signals.InstantTPOTTokenAt = time.Now()
			after := s.score(v, 100, registry.ClusterStats{}, w, nil)
			if math.Float64bits(before.Cost) != math.Float64bits(after.Cost) || !reflect.DeepEqual(before, after) {
				t.Fatalf("inactive source changed score: strategy=%s weight=%v", strategy, weight)
			}
			s.Close()
		}
	}
}

func TestWeightedTPOTTokenActualPick(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	for i, id := range []string{"e1", "e2"} {
		inst := reg.Get(id)
		work := inst.BeginWork(128)
		work.StartDecode()
		for n := 1; n <= 4; n++ {
			time.Sleep(time.Duration(1+i*8) * time.Millisecond)
			work.Advance(int64(n))
		}
		work.Finish()
		inst.OnRequestDecodeUnit(1, 0, 128, 4, 0)
		if inst.Snapshot().Signals.EWMATPOTSamples != 0 {
			t.Fatal("fixture must have no pure backend timing")
		}
	}
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Weights = Weights{TPOT: 1}
		c.TPOTNormalizeMS = 1
		c.TieEpsilon = 0
		c.ExplorationBonus = 0
	})
	defer s.Close()
	for n := 0; n < 8; n++ {
		inst, d, lease, err := s.Pick("m1", []byte(`{"max_tokens":128,"stream":true}`))
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if inst.ID != "e1" || d.Chosen != "e1" {
			t.Fatalf("actual Pick ignored token speeds: selected=%s scheduler=%s", inst.ID, d.Chosen)
		}
		for _, c := range d.Candidates {
			if c.TPOTSource != "instant_token" || !c.TPOTValid {
				t.Fatalf("actual candidate source missing: %+v", c)
			}
		}
	}
}
