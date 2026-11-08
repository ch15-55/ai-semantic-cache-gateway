package routing

import (
	"math"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func scaleScheduler(t *testing.T, cap int64) (*Scheduler, *registry.Registry) {
	t.Helper()
	r := buildRegistry(t, 32768, "a", "b")
	for _, id := range []string{"a", "b"} {
		r.Get(id).ForceHealthy()
	}
	c := DefaultConfig()
	c.MaxConcurrencyPerInstance = cap
	c.TieEpsilon, c.HysteresisBonus, c.ExplorationBonus = 0, 0, 0
	c.Weights = Weights{Concurrency: .25, EWMATTFT: .2, TPOT: .2}
	s, err := NewScheduler(c, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, r
}

func scaleObservation(r *registry.Registry, id string, ttft, tpot float64, inflight int) {
	i := r.Get(id)
	i.OnRequestStart()
	i.OnRequestEnd(.2, ttft, false)
	i.OnRequestDecode(.2, tpot, 50)
	for n := 0; n < inflight; n++ {
		i.OnRequestStart()
	}
}

func scaleRows(t *testing.T, s *Scheduler) map[string]ScoreBreakdown {
	t.Helper()
	rows, _, _, err := s.Explain("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]ScoreBreakdown{}
	for _, row := range rows {
		out[row.InstanceID] = row
	}
	return out
}

// Changing a nonbinding admission ceiling must not erase the effect of a
// burst that arrived after the last external telemetry sample.
func TestConcurrencyScaleLooseCeilingDoesNotHideCurrentLoad(t *testing.T) {
	var previous map[string]ScoreBreakdown
	for _, cap := range []int64{64, 1024, 4096} {
		s, r := scaleScheduler(t, cap)
		scaleObservation(r, "a", 120, 8, 48)
		scaleObservation(r, "b", 240, 16, 16)
		rows := scaleRows(t, s)
		if rows["a"].Cost <= rows["b"].Cost {
			t.Fatalf("current imbalance was hidden by ceiling %d: a=%g b=%g", cap, rows["a"].Cost, rows["b"].Cost)
		}
		if previous != nil {
			for id, row := range rows {
				if row.Cost != previous[id].Cost || row.ConcurrencyNorm != previous[id].ConcurrencyNorm {
					t.Fatalf("nonbinding ceiling changed %s score", id)
				}
			}
		}
		previous = rows
	}
}

func TestConcurrencyScalePreservesMeasuredSpeedPreference(t *testing.T) {
	for _, faster := range []string{"a", "b"} {
		s, r := scaleScheduler(t, 1024)
		for _, id := range []string{"a", "b"} {
			ttft, tpot := 240.0, 16.0
			if id == faster {
				ttft, tpot = 120, 8
			}
			scaleObservation(r, id, ttft, tpot, 16)
		}
		chosen, _, lease, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatal(err)
		}
		lease.Cancel()
		if chosen.ID != faster {
			t.Fatalf("speed preference followed ID instead of observation: want %s got %s", faster, chosen.ID)
		}
	}
}

func TestConcurrencyScaleUncommittedBurstAndCancel(t *testing.T) {
	s, _ := scaleScheduler(t, 1024)
	s.cfg.Weights = Weights{Concurrency: 1}
	var leases []*Lease
	for n := 0; n < 64; n++ {
		_, _, lease, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatal(err)
		}
		leases = append(leases, lease)
	}
	rows := scaleRows(t, s)
	if math.Abs(float64(rows["a"].EffectiveInflight-rows["b"].EffectiveInflight)) > 1 {
		t.Fatal("uncommitted work was invisible during the burst")
	}
	for _, row := range rows {
		if row.ConcurrencyScale != 32 || row.ConcurrencyNorm != 1 {
			t.Fatalf("reservation scale missing: %+v", row)
		}
	}
	for _, lease := range leases {
		lease.Cancel()
		lease.Cancel()
	}
	if s.TotalReserved() != 0 {
		t.Fatal("cancellation leaked reservations")
	}
	for _, row := range scaleRows(t, s) {
		if row.ConcurrencyScale != 1 || row.ConcurrencyNorm != 0 {
			t.Fatal("cancellation did not restore idle state")
		}
	}
}

func TestConcurrencyScaleCommitKeepsRealWorkVisible(t *testing.T) {
	s, r := scaleScheduler(t, 1024)
	chosen, _, lease, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	before := scaleRows(t, s)[chosen.ID]
	i := r.Get(chosen.ID)
	i.OnRequestStart()
	work := i.BeginWork(lease.RequiredTokens())
	lease.Commit()
	lease.Commit()
	lease.Cancel()
	after := scaleRows(t, s)[chosen.ID]
	if before.EffectiveInflight != 1 || after.EffectiveInflight != 1 || before.ConcurrencyNorm != after.ConcurrencyNorm || s.TotalReserved() != 0 {
		t.Fatal("reservation-to-real-work handoff changed occupancy")
	}
	i.OnRequestEndCanceled()
	s.FinishWork(work, chosen.ID, OutputClassShort)
	for _, row := range scaleRows(t, s) {
		if row.EffectiveInflight != 0 || row.ConcurrencyNorm != 0 {
			t.Fatal("completed work remained in score")
		}
	}
}

func TestConcurrencyScaleKeepsMissingAndStaleSignalsUnknown(t *testing.T) {
	s, r := scaleScheduler(t, 1024)
	scaleObservation(r, "b", 240, 16, 4)
	r.Get("a").OnRequestStart()
	unknown := scaleRows(t, s)["a"]
	if unknown.RawTTFTMS != 240 || unknown.RawTPOTMS != 16 || unknown.GPUNorm != .5 || unknown.QueueNorm != .5 || unknown.DecodeQueueNorm != .5 || unknown.DecodeTokensNorm != .5 {
		t.Fatal("missing external metrics were treated as idle/fast")
	}
	r.Get("a").OnRequestEnd(.2, 1, false)
	r.Get("a").OnRequestDecode(.2, 1, 50)
	r.Get("a").SetLastSampleAtForTest(time.Now().Add(-time.Minute))
	r.Get("a").SetLastDecodeSampleAtForTest(time.Now().Add(-time.Minute))
	stale := scaleRows(t, s)["a"]
	if stale.RawTTFTMS != 240 || stale.RawTPOTMS != 16 || !stale.TTFTStale {
		t.Fatal("stale historical speed bypassed existing fallback")
	}
}

func TestConcurrencyScalePickAndExplainAgree(t *testing.T) {
	s, r := scaleScheduler(t, 1024)
	scaleObservation(r, "a", 120, 8, 10)
	scaleObservation(r, "b", 240, 16, 5)
	s.reserve("a")
	defer s.Release("a")
	explained := scaleRows(t, s)
	_, d, lease, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	lease.Cancel()
	for _, row := range d.Candidates {
		want := explained[row.InstanceID]
		if row.Cost != want.Cost || row.ConcurrencyScale != 11 || row.ConcurrencyScale != want.ConcurrencyScale {
			t.Fatal("Pick and Explain used different scale")
		}
		found := false
		for _, in := range row.DecisionInputs {
			if in.Field == "concurrency_scale" && in.Valid && in.Value == row.ConcurrencyScale {
				found = true
			}
		}
		if !found {
			t.Fatal("decision omitted scale evidence")
		}
	}
}

func TestConcurrencyScaleOtherStrategyNormalizationUnchanged(t *testing.T) {
	s, r := scaleScheduler(t, 1024)
	s.cfg.Strategy = StrategyEstimatedCompletion
	scaleObservation(r, "a", 120, 8, 10)
	scaleObservation(r, "b", 240, 16, 5)
	for _, row := range scaleRows(t, s) {
		if row.ConcurrencyScale != 1024 || row.ConcurrencyNorm != float64(row.EffectiveInflight)/1024 {
			t.Fatal("non-weighted strategy normalization changed")
		}
	}
}
