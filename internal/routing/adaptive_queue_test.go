package routing

import (
	"errors"
	"math"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func queueAdaptiveTestConfig() Config {
	c := DefaultConfig()
	c.Queue = queueCfg(nil)
	c.Adaptive.Enabled = true
	c.Adaptive.MinSlots = 4
	c.Adaptive.InitialSlots = 16
	c.Adaptive.MaxSlots = 64
	c.Adaptive.IncreaseStep = 4
	c.Adaptive.DecreaseFactor = .75
	c.Adaptive.CooldownMS = 1000
	c.Adaptive.WorsenWindows = 3
	c.Adaptive.TailAlpha = 1
	c.MaxConcurrencyPerInstance = 64
	return c
}

func adaptiveQueueView(at time.Time, n int, ttft, tpot float64) registry.InstanceView {
	v := registry.InstanceView{ID: "e1"}
	v.Signals.EWMASamples = int64(n)
	v.Signals.EWMATTFTMS = ttft
	v.Signals.LastSampleAt = at
	v.Signals.EWMATPOTSamples = int64(n)
	v.Signals.EWMATPOTMS = tpot
	v.Signals.LastDecodeSampleAt = at
	return v
}

func TestQueueAdaptiveNewSamplesAndChunkIndependence(t *testing.T) {
	for _, chunks := range []float64{1, 8, 32} {
		c := queueAdaptiveTestConfig()
		s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
		defer s.Close()
		now := time.Now()
		v := adaptiveQueueView(now, 10, 200, 8)
		v.Signals.RecentTPOTMS = []float64{8 * chunks, 9 * chunks, 8 * chunks}
		s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 64)
		for i := 0; i < 100; i++ {
			if got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(2*time.Second), true, 16, 64); got.Slots != 16 {
				t.Fatal("re-reading one observation changed capacity")
			}
		}
		v.Signals.EWMASamples += 16
		v.Signals.LastSampleAt = now.Add(2 * time.Second)
		got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(2*time.Second), true, 16, 64)
		if got.Slots != 20 || got.TailCrossUnit {
			t.Fatalf("chunk size %.0f changed the same completion feedback: %+v", chunks, got)
		}
	}
}

func TestQueueAdaptiveHoldsWithoutDemandOrFreshEvidence(t *testing.T) {
	for _, invalid := range []string{"idle", "stale", "future", "nan", "missing"} {
		t.Run(invalid, func(t *testing.T) {
			c := queueAdaptiveTestConfig()
			s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
			defer s.Close()
			now := time.Now()
			v := adaptiveQueueView(now, 10, 200, 8)
			inflight := int64(16)
			if invalid == "idle" {
				inflight = 2
			}
			s.adaptiveQueueObserve(v, c.Adaptive, now, true, inflight, 64)
			v = adaptiveQueueView(now.Add(2*time.Second), 26, 200, 8)
			switch invalid {
			case "stale":
				v.Signals.LastSampleAt = now.Add(-time.Minute)
			case "future":
				v.Signals.LastSampleAt = now.Add(time.Minute)
			case "nan":
				v.Signals.EWMATTFTMS = math.NaN()
			case "missing":
				v.Signals.EWMASamples = 0
			}
			if got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(2*time.Second), true, inflight, 64); got.Slots != 16 {
				t.Fatalf("%s evidence changed capacity: %+v", invalid, got)
			}
		})
	}
}

func TestQueueAdaptiveRejectsProbeWithoutThroughputGain(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 64)
	probeAt := now.Add(2 * time.Second)
	if got := s.adaptiveQueueObserve(adaptiveQueueView(probeAt, 26, 200, 8), c.Adaptive, probeAt, true, 16, 64); got.Slots != 20 {
		t.Fatalf("initial probe: %+v", got)
	}
	// Two seconds for the previous residence time, then three independent bad windows.
	at := now.Add(4 * time.Second)
	s.adaptiveQueueObserve(adaptiveQueueView(at, 32, 400, 16), c.Adaptive, at, true, 20, 64)
	for i := 1; i <= 3; i++ {
		at = now.Add(time.Duration(4+3*i) * time.Second)
		got := s.adaptiveQueueObserve(adaptiveQueueView(at, 32+9*i, 400, 16), c.Adaptive, at, true, 20, 64)
		if i < 3 && got.Slots != 20 {
			t.Fatal("one noisy window triggered a rollback")
		}
		if i == 3 && (got.Slots != 15 || got.TransitionReason != ControlTransitionDecrease) {
			t.Fatalf("persistent regression did not back off: %+v", got)
		}
	}
}

func TestQueueAdaptiveBoundsAndErrors(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := adaptiveQueueView(now, 10, 200, 8)
	got := s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 12)
	if got.Slots != 12 {
		t.Fatal("hard execution limit was exceeded")
	}
	v.Signals.EWMAErrorRate = .2
	got = s.adaptiveQueueObserve(v, c.Adaptive, now.Add(time.Second), true, 12, 12)
	if got.Slots != 9 {
		t.Fatalf("fresh errors did not reduce admission: %+v", got)
	}
	for i := 0; i < 50; i++ {
		if got = s.adaptiveQueueObserve(v, c.Adaptive, now.Add(2*time.Second), true, 12, 12); got.Slots != 9 {
			t.Fatal("unchanged error observation was counted repeatedly")
		}
	}
	// A configured minimum must not override a stricter execution cap.
	if got = s.adaptiveQueueObserve(v, c.Adaptive, now, false, 12, 2); got.Slots != 2 {
		t.Fatal("minimum escaped the hard cap")
	}
}

func TestQueueAdaptiveMissingBackendTimingUsesTTFT(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := adaptiveQueueView(now, 10, 200, 0)
	s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 64)
	v = adaptiveQueueView(now.Add(2*time.Second), 26, 200, 0)
	got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(2*time.Second), true, 16, 64)
	if got.Slots != 20 || got.TailValid {
		t.Fatalf("missing optional token timing should not disable TTFT/completion feedback: %+v", got)
	}
}

func TestQueueAdaptiveReadOnlyDoesNotTrain(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := adaptiveQueueView(now, 10, 200, 8)
	s.adaptiveQueueObserve(v, c.Adaptive, now, false, 16, 64)
	if len(s.ControlSnapshot()) != 0 {
		t.Fatal("read-only diagnostics created training state")
	}
	s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 64)
	before := s.ControlSnapshot()["e1"]
	s.adaptiveQueueObserve(adaptiveQueueView(now.Add(2*time.Second), 26, 200, 8), c.Adaptive, now.Add(2*time.Second), false, 16, 64)
	if after := s.ControlSnapshot()["e1"]; before != after {
		t.Fatal("diagnostic read advanced the controller")
	}
}

func TestQueueAdaptiveCapsPrefillBeforeDecode(t *testing.T) {
	c := queueAdaptiveTestConfig()
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedulerFromConfig(t, c, reg, 100)
	defer s.Close()
	for i := 0; i < 16; i++ {
		_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		work := reg.Get("e1").BeginWork(64)
		defer work.Finish()
		reg.Get("e1").OnRequestStart()
		defer reg.Get("e1").OnRequestEnd(1, 0, false)
		lease.Commit()
	}
	_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if lease != nil {
		lease.Cancel()
	}
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("prefill bypassed the learned request limit: %v", err)
	}
}

func TestQueueAdaptiveReleasesExcessAfterDemandFalls(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 64)
	at := now.Add(2 * time.Second)
	if got := s.adaptiveQueueObserve(adaptiveQueueView(at, 26, 200, 8), c.Adaptive, at, true, 16, 64); got.Slots != 20 {
		t.Fatalf("loaded instance did not grow: %+v", got)
	}
	at = now.Add(4 * time.Second)
	s.adaptiveQueueObserve(adaptiveQueueView(at, 42, 100, 8), c.Adaptive, at, true, 2, 64)
	at = now.Add(7 * time.Second)
	if got := s.adaptiveQueueObserve(adaptiveQueueView(at, 46, 100, 8), c.Adaptive, at, true, 2, 64); got.Slots != 16 {
		t.Fatalf("low demand retained excess learned capacity: %+v", got)
	}
}

func TestQueueAdaptiveCompletionBurstDoesNotImmediatelyGrow(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 64)
	at := now.Add(2 * time.Second)
	s.adaptiveQueueObserve(adaptiveQueueView(at, 26, 200, 8), c.Adaptive, at, true, 16, 64)
	at = now.Add(4 * time.Second)
	s.adaptiveQueueObserve(adaptiveQueueView(at, 42, 200, 8), c.Adaptive, at, true, 20, 64)
	// Even twenty completions in one second cannot establish sustained capacity.
	at = now.Add(5 * time.Second)
	if got := s.adaptiveQueueObserve(adaptiveQueueView(at, 62, 200, 8), c.Adaptive, at, true, 20, 64); got.Slots != 20 {
		t.Fatal("a sub-residence completion burst changed capacity")
	}
	for i := 1; i <= 3; i++ {
		at = now.Add(time.Duration(4+3*i) * time.Second)
		got := s.adaptiveQueueObserve(adaptiveQueueView(at, 42+30*i, 200, 8), c.Adaptive, at, true, 20, 64)
		want := int64(20)
		if i == 3 {
			want = 24
		}
		if got.Slots != want {
			t.Fatalf("window %d: slots=%d, want %d", i, got.Slots, want)
		}
	}
}

func TestQueueAdaptiveRetainsErrorDuringCooldown(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := adaptiveQueueView(now, 10, 200, 8)
	s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 64)
	s.control["e1"].lastAdjustAt = now
	v.Signals.EWMAErrorRate = .2
	if got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(time.Millisecond), true, 16, 64); got.Slots != 16 {
		t.Fatal("error backoff ignored cooldown")
	}
	if got := s.adaptiveQueueObserve(v, c.Adaptive, now.Add(time.Second), true, 16, 64); got.Slots != 12 {
		t.Fatal("fresh error was lost during cooldown")
	}
}

func TestQueueAdaptiveCanBackOffAtGlobalHardCap(t *testing.T) {
	c := queueAdaptiveTestConfig()
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 20)
	at := now.Add(2 * time.Second)
	s.adaptiveQueueObserve(adaptiveQueueView(at, 26, 200, 8), c.Adaptive, at, true, 16, 20)
	at = now.Add(4 * time.Second)
	// At the global ceiling, the hard filter admits a candidate for control
	// evaluation only after one existing request completes (19 live + 1 new).
	s.adaptiveQueueObserve(adaptiveQueueView(at, 32, 400, 16), c.Adaptive, at, true, 19, 20)
	for i := 1; i <= 3; i++ {
		at = now.Add(time.Duration(4+3*i) * time.Second)
		got := s.adaptiveQueueObserve(adaptiveQueueView(at, 32+9*i, 400, 16), c.Adaptive, at, true, 19, 20)
		if i == 3 && got.Slots != 15 {
			t.Fatalf("global ceiling masked overload feedback: %+v", got)
		}
	}
}
