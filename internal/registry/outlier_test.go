package registry

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

func TestEngineeringPrefillWorkReleasesOnDecodeAndAbort(t *testing.T) {
	inst := testRegistry().Get("e1")
	first := inst.BeginPrefillWork(120, 100)
	second := inst.BeginPrefillWork(65, 50)
	if got := inst.Snapshot().Signals.PrefillInflightTokens; got != 150 {
		t.Fatalf("registered prefill = %d", got)
	}
	first.StartDecode()
	first.StartDecode()
	first.Finish()
	if got := inst.Snapshot().Signals.PrefillInflightTokens; got != 50 {
		t.Fatalf("finish released an already-accounted prefill: %d", got)
	}
	second.Finish()
	second.StartDecode()
	second.Finish()
	if sig := inst.Snapshot().Signals; sig.PrefillInflightTokens != 0 || sig.ActiveDecode != 0 || sig.TokensInflight != 0 {
		t.Fatalf("work remained after first-token and cancel paths: %+v", sig)
	}
}

func TestHealthyEjectionsSurviveRecovery(t *testing.T) {
	inst := testRegistry().Get("e1")
	cfg := BreakerConfig{FailureThreshold: 3}
	inst.MarkProbeFailure(cfg, "test")
	inst.MarkProbeFailure(cfg, "test")
	inst.MarkProbeSuccess(cfg)
	view := inst.Snapshot()
	if !view.Healthy || view.HealthyEjections != 1 {
		t.Fatalf("recovered instance recorded %d ejections, healthy=%t", view.HealthyEjections, view.Healthy)
	}
}

func TestEngineeringOutlierKeepsOneAndRequiresHealthyProbes(t *testing.T) {
	r := testRegistry()
	a, b := r.Get("e1"), r.Get("e2")
	cfg := BreakerConfig{FailureThreshold: 3, SuccessThreshold: 3, Cooldown: 10 * time.Second,
		Outlier: OutlierConfig{WindowSeconds: 30, MinRequests: 20, ErrorRate: 0.15, SlowRatio: 1.5, MaxCooldown: time.Minute, KeepOne: true}}
	for range 2 {
		for range 20 {
			a.ObserveOutlierSample(cfg, 100, false)
			b.ObserveOutlierSample(cfg, 4000, false)
		}
		r.EvaluateOutliers(cfg)
	}
	if a.Snapshot().Breaker != BreakerClosed || b.Snapshot().Breaker != BreakerOpen {
		t.Fatalf("unexpected passive states: %s / %s", a.Snapshot().Breaker, b.Snapshot().Breaker)
	}
	for range 20 {
		a.ObserveOutlierSample(cfg, 0, true)
	}
	r.EvaluateOutliers(cfg)
	if a.Snapshot().Breaker != BreakerClosed {
		t.Fatal("passive outlier removal ejected the last healthy node")
	}
	b.mu.Lock()
	b.openedAt = time.Now().Add(-11 * time.Second)
	b.mu.Unlock()
	if !b.TryHalfOpen(cfg) || !b.Snapshot().ProbeOnly {
		t.Fatal("cooldown did not yield probe-only half-open state")
	}
	b.MarkProbeFailure(cfg, "failed probe")
	b.mu.RLock()
	next := b.breakerCooldown(cfg)
	b.mu.RUnlock()
	if next != 20*time.Second || b.Snapshot().Breaker != BreakerOpen {
		t.Fatalf("failed half-open probe next cooldown = %v", next)
	}
}

func TestOutlierRecoveryRequiresRealFastInference(t *testing.T) {
	r := fourOutlierNodes()
	peer, slow := r.Get("a"), r.Get("d")
	cfg := BreakerConfig{FailureThreshold: 3, SuccessThreshold: 3, Cooldown: 10 * time.Second,
		Outlier: blueprintOutlierConfig()}
	for range cfg.Outlier.SlowConfirmTicks {
		for _, id := range []string{"a", "b", "c"} {
			for range cfg.Outlier.MinRequests {
				r.Get(id).ObserveOutlierSample(cfg, 100, false)
			}
		}
		for range cfg.Outlier.MinRequests {
			slow.ObserveOutlierSample(cfg, 4000, false)
		}
		r.EvaluateOutliers(cfg)
	}
	if slow.Snapshot().Breaker != BreakerOpen || peer.Snapshot().Breaker != BreakerClosed {
		t.Fatal("4s outlier was not isolated during the 30s window")
	}
	enterHalfOpen := func(want time.Duration) {
		t.Helper()
		slow.mu.Lock()
		got := slow.breakerCooldown(cfg)
		slow.openedAt = time.Now().Add(-want / 2)
		slow.mu.Unlock()
		if got != want || slow.TryHalfOpen(cfg) {
			t.Fatalf("cooldown = %s, want %s", got, want)
		}
		slow.mu.Lock()
		slow.openedAt = time.Now().Add(-want - time.Second)
		slow.mu.Unlock()
		if !slow.TryHalfOpen(cfg) {
			t.Fatal("expired cooldown did not enter half-open")
		}
		for range 6 {
			slow.MarkProbeSuccess(cfg) // /health keeps returning 200.
			slow.MarkRequestSuccess(cfg)
		}
		if slow.Snapshot().Breaker != BreakerHalfOpen {
			t.Fatal("health or old inference completions restored a slow node")
		}
	}

	enterHalfOpen(10 * time.Second)
	trial, ok := slow.AdmitInference(true)
	if !ok || trial == nil {
		t.Fatal("unable to reserve short inference trial")
	}
	trial.ObserveTTFT(cfg, 4000)
	if slow.Snapshot().Breaker != BreakerOpen {
		t.Fatal("4s first token did not immediately reopen")
	}
	enterHalfOpen(20 * time.Second)
	if probe, ok := slow.AdmitInference(true); ok || probe != nil {
		t.Fatal("a trial from the prior interval still owns the slot")
	}
	trial.Finish(cfg, 100, false) // stale success from the earlier half-open interval.
	trial, _ = slow.AdmitInference(true)
	trial.Finish(cfg, 0, true) // inference timed out.
	if slow.Snapshot().Breaker != BreakerOpen {
		t.Fatal("inference failure did not reopen")
	}
	enterHalfOpen(40 * time.Second)
	trial, _ = slow.AdmitInference(true)
	trial.ObserveTTFT(cfg, 4000)
	trial.Finish(cfg, 4000, false)
	enterHalfOpen(60 * time.Second)
	trial, _ = slow.AdmitInference(true)
	trial.Finish(cfg, 0, false) // no first-token observation.
	for i := 1; i <= cfg.SuccessThreshold; i++ {
		trial, ok = slow.AdmitInference(true)
		if !ok || trial == nil {
			t.Fatalf("successful trial %d was not admitted", i)
		}
		trial.ObserveTTFT(cfg, 100)
		trial.Finish(cfg, 100, false)
		want := BreakerHalfOpen
		if i == cfg.SuccessThreshold {
			want = BreakerClosed
		}
		if got := slow.Snapshot().Breaker; got != want {
			t.Fatalf("successful trial %d yielded %s, want %s", i, got, want)
		}
	}
	slow.mu.RLock()
	defer slow.mu.RUnlock()
	if slow.breakerOpens != 0 || slow.breakerCooldown(cfg) != cfg.Cooldown {
		t.Fatal("completed recovery did not reset backoff")
	}
}

func fourOutlierNodes() *Registry {
	model := config.ModelConfig{Name: "m1", BackendModel: "b1", MaxContext: 32768}
	for _, id := range []string{"a", "b", "c", "d"} {
		model.Endpoints = append(model.Endpoints, config.EndpointConfig{ID: id, URL: "http://" + id, Weight: 1})
	}
	return New(&config.Config{Models: []config.ModelConfig{model}}, Options{})
}

func blueprintOutlierConfig() OutlierConfig {
	return OutlierConfig{WindowSeconds: 30, MinRequests: 20, ErrorRate: .15, SlowRatio: 2.5,
		MinSlowTTFTMS: 800, SlowConfirmTicks: 2, MaxCooldown: time.Minute, KeepOne: true}
}

func TestOutlierSlowVotesNeedFreshEvidence(t *testing.T) {
	if got := outlierMedian([]float64{170, 170, 240, 480}); got != 205 {
		t.Fatalf("median of four nodes = %g, want 205", got)
	}
	r := fourOutlierNodes()
	cfg := BreakerConfig{Outlier: blueprintOutlierConfig()}
	start := time.Now()
	for _, id := range []string{"a", "b", "c", "d"} {
		for range cfg.Outlier.MinRequests {
			r.Get(id).observeOutlierSample(cfg, start, 125, OutlierNoFailure)
		}
	}
	d := r.Get("d")
	for tick := 1; tick <= 6; tick++ {
		at := start.Add(time.Duration(tick) * 200 * time.Millisecond)
		d.observeOutlierSample(cfg, at, 450, OutlierNoFailure)
		r.evaluateOutliers(cfg, at)
		if d.Snapshot().Breaker != BreakerClosed {
			t.Fatal("ordinary 450ms queue jitter ejected a healthy replica")
		}
	}
	burst := start.Add(1400 * time.Millisecond)
	for range 3 {
		d.observeOutlierSample(cfg, burst, 1800, OutlierNoFailure)
	}
	r.evaluateOutliers(cfg, burst)
	if d.outlierSlowVotes[outlierShortPrompt].ticks != 1 || d.Snapshot().Breaker != BreakerClosed {
		t.Fatal("single fresh batch either failed to vote or immediately ejected the replica")
	}
	r.evaluateOutliers(cfg, burst.Add(200*time.Millisecond))
	r.evaluateOutliers(cfg, burst.Add(400*time.Millisecond))
	if d.outlierSlowVotes[outlierShortPrompt].ticks != 1 || d.Snapshot().Breaker != BreakerClosed {
		t.Fatal("historical samples voted again in an empty collection cycle")
	}
	r.evaluateOutliers(cfg, burst.Add(2100*time.Millisecond))
	if d.outlierSlowVotes[outlierShortPrompt].ticks != 0 {
		t.Fatal("stale slow vote survived the confirmation window")
	}
	next := burst.Add(2200 * time.Millisecond)
	d.observeOutlierSample(cfg, next, 3800, OutlierNoFailure)
	r.evaluateOutliers(cfg, next)
	r.evaluateOutliers(cfg, next.Add(100*time.Millisecond))
	d.observeOutlierSample(cfg, next.Add(300*time.Millisecond), 3800, OutlierNoFailure)
	r.evaluateOutliers(cfg, next.Add(300*time.Millisecond))
	if d.Snapshot().Breaker != BreakerOpen {
		t.Fatal("fresh 3.8s observations did not isolate across an empty scrape")
	}
}

func TestOutlierComparesMediumPromptsAgainstSameInputBand(t *testing.T) {
	cfg := BreakerConfig{Outlier: blueprintOutlierConfig()}
	cfg.Outlier.MinSlowTTFTMS = 2500
	r := fourOutlierNodes()
	now := time.Now()
	for _, id := range []string{"a", "b", "c", "d"} {
		for range cfg.Outlier.MinRequests {
			r.Get(id).observeOutlierSample(cfg, now, 100, OutlierNoFailure)
		}
	}
	d := r.Get("d")
	for range cfg.Outlier.MinRequests {
		d.observeOutlierSampleInBand(cfg, now, 3800, OutlierNoFailure, outlierMediumPrompt)
	}
	r.evaluateOutliers(cfg, now)
	r.evaluateOutliers(cfg, now.Add(time.Second))
	if d.Snapshot().Breaker != BreakerClosed || d.outlierSlowVotes[outlierMediumPrompt].ticks != 0 {
		t.Fatal("short peer samples made a medium-only observation an outlier")
	}
	for tick := 1; tick <= 2; tick++ {
		at := now.Add(time.Duration(tick) * 1500 * time.Millisecond)
		for _, id := range []string{"a", "b", "c"} {
			for range cfg.Outlier.MinRequests {
				r.Get(id).observeOutlierSampleInBand(cfg, at, 650, OutlierNoFailure, outlierMediumPrompt)
			}
		}
		d.observeOutlierSampleInBand(cfg, at, 3800, OutlierNoFailure, outlierMediumPrompt)
		r.evaluateOutliers(cfg, at)
	}
	if d.Snapshot().Breaker != BreakerOpen {
		t.Fatal("sustained slow medium prompts did not isolate the replica")
	}
	for _, id := range []string{"a", "b", "c"} {
		if r.Get(id).Snapshot().Breaker != BreakerClosed {
			t.Fatalf("healthy comparison replica %s was ejected", id)
		}
	}
}

func TestErrorRateTransitionReportsOnlyFailureReasonsInItsWindow(t *testing.T) {
	transitions := make(chan BreakerTransition, 4)
	model := config.ModelConfig{Name: "m", Endpoints: []config.EndpointConfig{{ID: "a"}, {ID: "b"}}}
	r := New(&config.Config{Models: []config.ModelConfig{model}}, Options{
		ObserveBreakerTransition: func(event BreakerTransition) { transitions <- event },
	})
	cfg := BreakerConfig{Outlier: blueprintOutlierConfig()}
	now := time.Now().Truncate(time.Second)
	a := r.Get("a")
	a.observeOutlierSample(cfg, now.Add(-30*time.Second), 0, OutlierStatus5xx)
	a.observeOutlierSample(cfg, now.Add(time.Second), 0, OutlierUnclassified)
	for range 15 {
		a.observeOutlierSample(cfg, now, 100, OutlierNoFailure)
	}
	for _, kind := range []OutlierFailure{OutlierTransport, OutlierTransport, OutlierStatus5xx, OutlierResponseHeaderTimeout, OutlierStreamRead} {
		a.observeOutlierSample(cfg, now.Add(-29*time.Second), 0, kind)
	}
	r.evaluateOutliers(cfg, now)
	select {
	case event := <-transitions:
		want := &OutlierWindow{WindowSeconds: 30, Requests: 20, Failures: 5, ErrorRate: .25,
			FailureReasons: map[string]int{"transport": 2, "status_5xx": 1, "response_header_timeout": 1, "stream_read": 1}}
		if event.InstanceID != "a" || event.Reason != "error_rate_outlier" || event.Next != BreakerOpen ||
			!reflect.DeepEqual(event.OutlierWindow, want) {
			t.Fatalf("transition=%+v window=%+v, want %+v", event, event.OutlierWindow, want)
		}
	default:
		t.Fatal("no error-rate outlier transition")
	}
}

func TestOutlierDetectsFourSecondStallBeforeCompletion(t *testing.T) {
	r := fourOutlierNodes()
	cfg := BreakerConfig{Outlier: blueprintOutlierConfig()}
	dispatch := time.Now()
	for _, id := range []string{"a", "b", "c", "d"} {
		for range cfg.Outlier.MinRequests {
			r.Get(id).observeOutlierSample(cfg, dispatch, 125, OutlierNoFailure)
		}
	}
	r.evaluateOutliers(cfg, dispatch)
	for range 5 {
		r.Get("d").BeginOutlierFirstToken(cfg, dispatch)
		fast := r.Get("c").BeginOutlierFirstToken(cfg, dispatch)
		fast.Finish()
		fast.Finish()
	}
	for tick := 1; tick <= 15; tick++ {
		at := dispatch.Add(time.Duration(tick) * 200 * time.Millisecond)
		r.evaluateOutliers(cfg, at)
	}
	d := r.Get("d")
	if d.Snapshot().Breaker != BreakerOpen || d.openedAt.Sub(dispatch) >= 3*time.Second {
		t.Fatalf("4s stall did not isolate in time: state=%s at %v", d.Snapshot().Breaker, d.openedAt.Sub(dispatch))
	}
	for _, id := range []string{"a", "b", "c"} {
		if r.Get(id).Snapshot().Breaker != BreakerClosed {
			t.Fatalf("healthy peer %s was ejected", id)
		}
	}
}

func TestConcurrentFailureTransitionsKeepOneAndReportLiveCapacity(t *testing.T) {
	model := config.ModelConfig{Name: "m", Endpoints: []config.EndpointConfig{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}}}
	transitions := make(chan BreakerTransition, 8)
	r := New(&config.Config{Models: []config.ModelConfig{model}}, Options{
		ObserveBreakerTransition: func(event BreakerTransition) { transitions <- event },
	})
	cfg := BreakerConfig{FailureThreshold: 1, SuccessThreshold: 1, Outlier: OutlierConfig{KeepOne: true}}
	var group sync.WaitGroup
	for _, v := range r.Instances("m") {
		group.Go(func() { r.Get(v.ID).MarkRequestFailure(cfg) })
	}
	group.Wait()
	counts := map[int]bool{}
	for len(transitions) > 0 {
		event := <-transitions
		if event.Reason != "consecutive_failures" || event.LiveInstances != 4 ||
			event.Previous != BreakerClosed || event.Next != BreakerOpen {
			t.Fatalf("wrong isolation event: %+v", event)
		}
		counts[event.ServingInstances] = true
	}
	if len(counts) != 3 || !counts[1] || !counts[2] || !counts[3] {
		t.Fatalf("keep_one serving counts = %v", counts)
	}
	for _, v := range r.Instances("m") {
		if v.Breaker == BreakerClosed {
			r.Get(v.ID).MarkProbeFailure(cfg, "unreachable")
		}
	}
	event := <-transitions
	if event.Reason != "probe_failure" || event.Healthy || event.LiveInstances != 3 || event.ServingInstances != 0 {
		t.Fatalf("active failure was not distinguished: %+v", event)
	}
}

func TestQueuePressureDoesNotTurnSlowSamplesIntoFailedHealth(t *testing.T) {
	r := fourOutlierNodes()
	cfg := BreakerConfig{FailureThreshold: 3, Outlier: blueprintOutlierConfig()}
	busy := r.Get("d")
	busy.UpdateMetrics(BackendMetrics{Waiting: Some(int64(8))})
	for range 4 {
		for range cfg.Outlier.MinRequests {
			for _, id := range []string{"a", "b", "c"} {
				r.Get(id).ObserveOutlierSample(cfg, 100, false)
			}
			busy.ObserveOutlierSample(cfg, 15000, false)
		}
		r.EvaluateOutliers(cfg)
	}
	if !busy.Snapshot().Healthy || busy.Snapshot().Breaker != BreakerClosed {
		t.Fatal("queued replica was treated as a failed replica")
	}
}
