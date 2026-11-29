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
	if !s.control["e1"].queueAdaptive.slowStartExited {
		t.Fatal("a new error must leave slow start during cooldown")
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

func TestQueueAdaptiveInitialProbeRequiresACompletedTurnover(t *testing.T) {
	c := queueAdaptiveTestConfig()
	c.Adaptive.InitialSlots = 32
	c.Adaptive.MaxSlots = 256
	c.Adaptive.IncreaseStep = 8
	c.Adaptive.CooldownMS = 2000
	c.Adaptive.WorsenWindows = 2
	c.MaxConcurrencyPerInstance = 256
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	observe := func(seconds, completions int, inflight int64) controlVerdict {
		at := now.Add(time.Duration(seconds) * time.Second)
		return s.adaptiveQueueObserve(adaptiveQueueView(at, 100+completions, 200, 8), c.Adaptive, at, true, inflight, 256)
	}

	observe(0, 0, 32)
	// Two leading completions are not representative of a full loaded window.
	if got := observe(4, 2, 32); got.Slots != 32 {
		t.Fatalf("first few completions started a probe: %+v", got)
	}
	if got := observe(8, 32, 32); got.Slots != 40 {
		t.Fatalf("full turnover did not seed the initial probe: %+v", got)
	}
	if rate := s.ControlSnapshot()["e1"].AdaptiveObservedRPS; rate != 4 {
		t.Fatalf("initial observed rate = %v, want 4", rate)
	}

	observe(16, 64, 40) // The first probe's residence time has elapsed.
	if got := observe(26, 104, 40); got.Slots != 40 {
		t.Fatalf("probe grew after only one healthy window: %+v", got)
	}
	if got := observe(36, 144, 40); got.Slots != 48 {
		t.Fatalf("two full healthy windows did not advance the probe: %+v", got)
	}
}

func TestQueueAdaptiveSelfRelativeDeadband(t *testing.T) {
	for _, tc := range []struct {
		name        string
		completions int
		ttft, tpot  float64
		backoff     bool
	}{
		{"ordinary_drift", 792, 210, 8.1, false},
		{"latency_with_nearly_flat_completion_rate", 816, 231, 8, true},
		{"latency_with_completion_gain", 817, 240, 8, false},
		{"rate_at_drop_threshold", 736, 200, 8, false},
		{"material_rate_drop_alone", 735, 190, 8, true},
		{"token_latency_with_flat_rate", 800, 200, 9.3, true},
		{"missing_token_latency", 800, 200, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := queueAdaptiveTestConfig()
			s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
			defer s.Close()
			now := time.Now()
			s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 64)
			at := now.Add(2 * time.Second)
			s.adaptiveQueueObserve(adaptiveQueueView(at, 26, 200, 8), c.Adaptive, at, true, 16, 64)
			at = now.Add(4 * time.Second)
			s.adaptiveQueueObserve(adaptiveQueueView(at, 40, 200, 8), c.Adaptive, at, true, 20, 64)
			for i := 1; i <= c.Adaptive.WorsenWindows; i++ {
				at = now.Add(time.Duration(4+100*i) * time.Second)
				s.adaptiveQueueObserve(adaptiveQueueView(at, 40+i*tc.completions, tc.ttft, tc.tpot), c.Adaptive, at, true, 20, 64)
			}
			got := s.ControlSnapshot()["e1"]
			if (got.Decreases > 0) != tc.backoff {
				t.Fatalf("decreases = %d; want backoff %v", got.Decreases, tc.backoff)
			}
		})
	}
}

func TestQueueAdaptiveSlowStartExitsPermanentlyAfterGrowthStalls(t *testing.T) {
	c := queueAdaptiveTestConfig()
	c.Adaptive.InitialSlots = 32
	c.Adaptive.MaxSlots = 256
	c.Adaptive.IncreaseStep = 8
	c.Adaptive.CooldownMS = 2000
	c.Adaptive.WorsenWindows = 2
	c.KVSoftLimit = .75
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	observe := func(seconds, count int, inflight int64, ttft float64) controlVerdict {
		at := now.Add(time.Duration(seconds) * time.Second)
		v := adaptiveQueueView(at, count, ttft, 8)
		v.Signals.MetricsScrapedAt = at
		v.Signals.QueueDepthVal = true
		// Enough headroom for completion-based slow start only.
		v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal = .60, true
		return s.adaptiveQueueObserve(v, c.Adaptive, at, true, inflight, 256)
	}
	for _, step := range []struct {
		at, count       int
		inflight, slots int64
		ttft            float64
	}{
		{0, 100, 32, 32, 200},
		{8, 132, 32, 48, 200},  // Complete the seed turnover.
		{16, 164, 48, 48, 200}, // Finish settling the first probe.
		{28, 224, 48, 72, 220}, // One window with 25% completion-rate gain.
		{38, 274, 72, 72, 220},
		{54, 354, 72, 72, 220}, // Growth stalls and slow start exits.
		{70, 434, 72, 80, 220}, // Two healthy windows permit ordinary growth.
		{85, 510, 80, 80, 220},
		{101, 606, 80, 80, 220}, // Strong growth cannot restart slow start.
	} {
		if got := observe(step.at, step.count, step.inflight, step.ttft); got.Slots != step.slots {
			t.Fatalf("at %ds: %+v; want %d slots", step.at, got, step.slots)
		}
	}
}

func TestQueueAdaptiveEarlyRampBeforeFirstCompletion(t *testing.T) {
	c := queueAdaptiveTestConfig()
	c.Adaptive.InitialSlots = 32
	c.Adaptive.IncreaseStep = 8
	c.Adaptive.CooldownMS = 2000
	c.KVSoftLimit = .75
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := registry.InstanceView{ID: "e1"}
	v.Signals.QueueDepthVal = true
	v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal = .25, true

	for _, step := range []struct {
		atMS, scrapedMS int
		inflight, slots int64
	}{
		{0, -200, 32, 32},
		{1000, -200, 32, 32}, // A pre-load scrape cannot authorize a step.
		{1100, 1000, 32, 48},
		{1200, 1000, 48, 48},
		{2000, 1990, 48, 48}, // Fresh headroom still observes the short cooldown.
		{2100, 2090, 48, 64},
		{3300, 3290, 63, 64}, // The hard cap still applies.
	} {
		v.Signals.MetricsScrapedAt = now.Add(time.Duration(step.scrapedMS) * time.Millisecond)
		at := now.Add(time.Duration(step.atMS) * time.Millisecond)
		if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, step.inflight, 64); got.Slots != step.slots {
			t.Fatalf("at %d ms: %+v; want %d slots", step.atMS, got, step.slots)
		}
	}
	if got := s.ControlSnapshot()["e1"]; got.Increases != 2 || got.Decreases != 0 {
		t.Fatalf("expected two early increases and no decreases: %+v", got)
	}
}

func TestQueueAdaptiveEarlyRampStopsOnBackendQueue(t *testing.T) {
	c := queueAdaptiveTestConfig()
	c.Adaptive.InitialSlots = 32
	c.Adaptive.IncreaseStep = 8
	c.Adaptive.CooldownMS = 2000
	c.Adaptive.WorsenWindows = 2
	c.KVSoftLimit = .75
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()
	v := registry.InstanceView{ID: "e1"}
	v.Signals.QueueDepthVal, v.Signals.BackendRunningVal = true, true
	v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal = .25, true

	for _, step := range []struct {
		atMS                              int
		waiting, running, inflight, slots int64
	}{
		{0, 0, 24, 32, 32},
		{200, 8, 31, 32, 32},
		{400, 8, 31, 32, 32}, // Confirmed pressure with one vacant slot holds.
		{600, 8, 24, 32, 24}, // A sustained backlog can still reduce slots.
		{2600, 0, 24, 24, 24},
		{3600, 0, 24, 24, 24},
	} {
		at := now.Add(time.Duration(step.atMS) * time.Millisecond)
		v.Signals.MetricsScrapedAt, v.Signals.QueueDepth, v.Signals.BackendRunning = at, step.waiting, step.running
		if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, step.inflight, 64); got.Slots != step.slots {
			t.Fatalf("at %d ms: %+v; want %d slots", step.atMS, got, step.slots)
		}
	}
	if got := s.ControlSnapshot()["e1"]; got.Increases != 0 || got.Decreases != 1 {
		t.Fatalf("queue pressure should only cause a decrease: %+v", got)
	}
}

func TestQueueAdaptiveLightQueueUsesOrdinaryProbe(t *testing.T) {
	c := queueAdaptiveTestConfig()
	c.Adaptive.InitialSlots = 80
	c.Adaptive.MaxSlots = 128
	c.Adaptive.IncreaseStep = 8
	c.Adaptive.CooldownMS = 2000
	c.Adaptive.WorsenWindows = 2
	c.MaxConcurrencyPerInstance = 128
	c.KVSoftLimit = .75
	s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
	defer s.Close()
	now := time.Now()

	for _, step := range []struct {
		atMS, completed         int
		waiting, running, slots int64
	}{
		{0, 0, 0, 80, 80},
		{200, 0, 1, 78, 80},
		{400, 0, 1, 78, 80},
		{1200, 0, 0, 80, 80},  // Clearing the queue cannot restart the early ramp.
		{8000, 80, 9, 80, 88}, // 9 of 80 is below the steady-state brake threshold.
	} {
		at := now.Add(time.Duration(step.atMS) * time.Millisecond)
		v := adaptiveQueueView(at, step.completed, 200, 8)
		v.Signals.MetricsScrapedAt = at
		v.Signals.QueueDepth, v.Signals.QueueDepthVal = step.waiting, true
		v.Signals.BackendRunning, v.Signals.BackendRunningVal = step.running, true
		v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal = .25, true
		if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, 80, 128); got.Slots != step.slots {
			t.Fatalf("at %d ms: %+v; want %d slots", step.atMS, got, step.slots)
		}
	}
}

func TestQueueAdaptiveEarlyRampKVLimitIsSticky(t *testing.T) {
	for _, limit := range []float64{0, .75} {
		c := queueAdaptiveTestConfig()
		c.KVSoftLimit = limit
		s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
		defer s.Close()
		now := time.Now()
		v := registry.InstanceView{ID: "e1"}
		v.Signals.QueueDepthVal, v.Signals.KVCacheUsageVal = true, true
		v.Signals.MetricsScrapedAt = now
		s.adaptiveQueueObserve(v, c.Adaptive, now, true, 16, 64)

		at := now.Add(time.Second)
		v.Signals.MetricsScrapedAt = at
		v.Signals.KVCacheUsage = .50
		if limit > 0 {
			v.Signals.KVCacheUsage = limit * .70
		}
		if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, 16, 64); got.Slots != 16 {
			t.Fatalf("KV at the early ramp limit should prevent growth: %+v", got)
		}
		at = at.Add(time.Second)
		v.Signals.MetricsScrapedAt, v.Signals.KVCacheUsage = at, .25
		if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, 16, 64); got.Slots != 16 {
			t.Fatalf("KV recovery restarted early ramp: %+v", got)
		}
	}
}

func TestQueueAdaptiveBackendPressureUsesDistinctFreshScrapes(t *testing.T) {
	for _, kind := range []string{"queue", "kv"} {
		t.Run(kind, func(t *testing.T) {
			c := queueAdaptiveTestConfig()
			c.Adaptive.InitialSlots = 32
			c.Adaptive.IncreaseStep = 8
			c.Adaptive.WorsenWindows = 2
			c.KVSoftLimit = .75
			s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
			defer s.Close()
			now := time.Now()
			v := adaptiveQueueView(now, 100, 200, 8)
			v.Signals.QueueDepthVal, v.Signals.KVCacheUsageVal = true, true
			v.Signals.MetricsScrapedAt = now
			v.Signals.KVCacheUsage = .5
			before := v
			s.adaptiveQueueObserve(v, c.Adaptive, now, true, 32, 64)
			at := now.Add(8 * time.Second)
			v.Signals.EWMASamples, v.Signals.LastSampleAt = 132, at
			v.Signals.MetricsScrapedAt = at
			v.Signals.BackendRunning, v.Signals.BackendRunningVal = 16, true
			if kind == "queue" {
				v.Signals.QueueDepth = 4
			} else {
				v.Signals.KVCacheUsage = c.KVSoftLimit
			}
			if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, 32, 64); got.Slots != 32 {
				t.Fatalf("first pressure sample allowed slot change: %+v", got)
			}
			if got := s.adaptiveQueueObserve(v, c.Adaptive, at.Add(100*time.Millisecond), true, 32, 64); got.Slots != 32 {
				t.Fatalf("repeated scrape was counted twice: %+v", got)
			}
			before.Signals.EWMASamples, before.Signals.LastSampleAt = 132, at
			before.Signals.MetricsScrapedAt = at.Add(-200 * time.Millisecond)
			if got := s.adaptiveQueueObserve(before, c.Adaptive, at.Add(110*time.Millisecond), true, 32, 64); got.Slots != 32 {
				t.Fatalf("out-of-order clear scrape unblocked growth: %+v", got)
			}
			next := at.Add(200 * time.Millisecond)
			v.Signals.MetricsScrapedAt = next
			if got := s.adaptiveQueueObserve(v, c.Adaptive, next, true, 32, 64); got.Slots != 24 {
				t.Fatalf("confirmed pressure did not reduce by one step toward running count: %+v", got)
			}
		})
	}
}

func TestQueueAdaptiveUnknownBackendLoadUsesOrdinaryProbing(t *testing.T) {
	for _, tc := range []struct {
		name       string
		scrapeAge  time.Duration
		queueValid bool
		kvValid    bool
	}{
		{"missing", 0, false, false},
		{"expired", stalenessGrace + time.Millisecond, true, true},
		{"future", -time.Millisecond, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := queueAdaptiveTestConfig()
			c.KVSoftLimit = .75
			s := newSchedulerFromConfig(t, c, buildRegistry(t, 32768, "e1"), 100)
			defer s.Close()
			now := time.Now()
			s.adaptiveQueueObserve(adaptiveQueueView(now, 10, 200, 8), c.Adaptive, now, true, 16, 64)
			at := now.Add(2 * time.Second)
			v := adaptiveQueueView(at, 26, 200, 8)
			v.Signals.MetricsScrapedAt = at.Add(-tc.scrapeAge)
			v.Signals.QueueDepth, v.Signals.QueueDepthVal = 5, tc.queueValid
			v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal = .95, tc.kvValid
			if got := s.adaptiveQueueObserve(v, c.Adaptive, at, true, 16, 64); got.Slots != 20 {
				t.Fatalf("missing load evidence changed ordinary probing: %+v", got)
			}
		})
	}
}
