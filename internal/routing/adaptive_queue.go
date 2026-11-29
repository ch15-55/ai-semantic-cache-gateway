// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 有界排队模式下按后端余量与完成请求反馈探测执行槽位。
// 允许修改: internal/routing/；接口文档 docs/interfaces/routing.md。
// 禁止修改: 其他模块实现；槽位边界、基础步长和窗口来自既有配置。
// ---

package routing

import (
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

const (
	adaptiveQueueLatencyThreshold  = 1.15
	adaptiveQueueFlatRateThreshold = 1.02
	adaptiveQueueRateDropThreshold = 0.92
	adaptiveQueueSlowStartGrowth   = 1.08
)

type adaptiveQueueState struct {
	windowAt          time.Time
	windowSamples     int64
	lastSampleAt      time.Time
	peakInflight      int64
	saturated         bool
	settleUntil       time.Time
	rate              float64
	referenceRate     float64
	referenceTTFT     float64
	referenceTPOT     float64
	lastErrorRate     float64
	errorPending      bool
	probing           bool
	slowStartExited   bool
	earlyRampExited   bool
	earlyRampLoadedAt time.Time
	backendSampleAt   time.Time
	backendPressured  bool
	pressureStreak    int
}

func adaptiveFinitePositive(v float64) bool {
	return v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func queueAdaptiveEnabled(cfg Config) bool {
	return cfg.Adaptive.Enabled && cfg.Queue.Enabled && !cfg.TailGuard.Enabled && !cfg.AmplificationGuard.Enabled
}

// observeBackendPressure uses only fresh fields from the latest metrics scrape.
// A repeated scheduler pick cannot turn one overloaded scrape into a full streak.
func (q *adaptiveQueueState) observeBackendPressure(sig registry.Signals, now time.Time, kvSoftLimit float64, confirm int) (pressured, headroom, earlyHeadroom bool, running int64) {
	at := sig.MetricsScrapedAt
	if at.Before(q.backendSampleAt) {
		age := now.Sub(q.backendSampleAt)
		return q.backendPressured && age >= 0 && age <= stalenessGrace, false, false, 0
	}
	age := now.Sub(at)
	if at.IsZero() || age < 0 || age > stalenessGrace || sig.MetricsStaleReason != "" {
		q.backendPressured, q.pressureStreak = false, 0
		return false, false, false, 0
	}

	queueValid := sig.QueueDepthVal && sig.QueueDepth >= 0
	kvValid := sig.KVCacheUsageVal && sig.KVCacheUsage >= 0 && sig.KVCacheUsage <= 1
	queued := queueValid && sig.QueueDepth > 0
	queuePressure := queued
	if sig.BackendRunningVal && sig.BackendRunning >= 0 {
		running = sig.BackendRunning
		queuePressure = queued && sig.QueueDepth >= max(4, running/8)
	}
	pressured = queuePressure || (kvValid && kvSoftLimit > 0 && sig.KVCacheUsage >= kvSoftLimit)
	earlyKVLimit := 0.50
	if kvSoftLimit > 0 {
		earlyKVLimit = kvSoftLimit * 0.70
	}
	q.earlyRampExited = q.earlyRampExited || queued || (kvValid && sig.KVCacheUsage >= earlyKVLimit)
	q.slowStartExited = q.slowStartExited || queued
	if !pressured {
		q.pressureStreak = 0
	} else if at.After(q.backendSampleAt) {
		q.pressureStreak = min(q.pressureStreak+1, confirm)
	}
	q.backendSampleAt, q.backendPressured = at, pressured
	headroom = queueValid && !queued && kvValid && kvSoftLimit > 0 && sig.KVCacheUsage < kvSoftLimit
	earlyHeadroom = queueValid && !queued && kvValid && sig.KVCacheUsage < earlyKVLimit
	return pressured, headroom, earlyHeadroom, running
}

// adaptiveQueueObserve uses completed-request feedback and live backend load.
// SSE block timing is deliberately absent: chunking must not change capacity.
func (s *Scheduler) adaptiveQueueObserve(v registry.InstanceView, ac AdaptiveConcurrencyConfig, now time.Time, advance bool, inflight, hardCap int64) controlVerdict {
	if hardCap > 0 && ac.MaxSlots > hardCap {
		ac.MaxSlots = hardCap
	}
	if ac.MinSlots > ac.MaxSlots {
		ac.MinSlots = ac.MaxSlots
	}
	initial := clampSlots(ac.InitialSlots, ac)
	count := int64(v.Signals.EWMASamples)
	at := v.Signals.LastSampleAt
	ttft := v.Signals.EWMATTFTMS
	tokenValid := v.Signals.EWMATPOTSamples > 0 && adaptiveFinitePositive(v.Signals.EWMATPOTMS) &&
		!v.Signals.LastDecodeSampleAt.IsZero() && !v.Signals.LastDecodeSampleAt.After(now) && now.Sub(v.Signals.LastDecodeSampleAt) <= stalenessFull
	tpot := 0.0
	if tokenValid {
		tpot = v.Signals.EWMATPOTMS
	}
	out := controlVerdict{Enabled: true, Slots: initial, TailMS: tpot, TailValid: tokenValid,
		TailUnit: tailUnitToken, Samples: int(v.Signals.EWMATPOTSamples)}
	out.SamplesSufficient = count >= int64(ac.WorsenWindows)
	out.BaselineStale = at.IsZero() || at.After(now) || now.Sub(at) > stalenessFull
	if !at.IsZero() && !at.After(now) {
		out.BaselineAgeMS = now.Sub(at).Milliseconds()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.control[v.ID]
	if st == nil {
		st = &controlState{slots: initial, initialized: true}
		if advance {
			if s.control == nil {
				s.control = make(map[string]*controlState)
			}
			s.control[v.ID] = st
		}
	}
	out.Slots = clampSlots(st.slots, ac)
	out.TransitionReason = st.lastTransition
	if !advance {
		return out
	}
	st.slots = out.Slots
	if st.queueAdaptive == nil {
		st.queueAdaptive = &adaptiveQueueState{windowAt: now, windowSamples: count, lastErrorRate: v.Signals.EWMAErrorRate, slowStartExited: adaptiveFinitePositive(v.Signals.EWMAErrorRate)}
	}
	q := st.queueAdaptive
	loadedAt := func(n int64) bool {
		// The global hard filter may reject a full instance before this
		// controller runs. Its next eligible Pick has one pending request and
		// hardCap-1 live/reserved requests; that is still full offered demand.
		return n >= st.slots || (hardCap == st.slots && n == st.slots-1)
	}
	finish := func(reason string) controlVerdict {
		st.setTransition(reason, now)
		out.Slots, out.TransitionReason = st.slots, reason
		out.FloorShare = floorShareOf(st)
		return out
	}
	resetWindow := func() {
		q.windowAt, q.windowSamples, q.lastSampleAt = now, count, at
		q.peakInflight, q.saturated = inflight, loadedAt(inflight)
	}
	cooldown := time.Duration(ac.CooldownMS) * time.Millisecond
	residence := func(slots int64, rate float64) time.Duration {
		if rate > 0 {
			if d := time.Duration(float64(slots) / rate * float64(time.Second)); d > cooldown {
				return d
			}
		}
		return cooldown
	}
	cooldownPassed := st.lastAdjustAt.IsZero() || now.Sub(st.lastAdjustAt) >= cooldown
	reduceTo := func(target int64) controlVerdict {
		target = clampSlots(target, ac)
		if target >= st.slots {
			return finish(ControlTransitionHoldHysteresis)
		}
		settle := residence(st.slots, q.rate)
		q.slowStartExited = true
		st.slots, st.lastAdjustAt = target, now
		st.decreases++
		st.worsenStreak, st.stableStreak = 0, 0
		q.referenceRate, q.rate, q.probing = 0, 0, false
		q.settleUntil = now.Add(settle)
		resetWindow()
		return finish(ControlTransitionDecrease)
	}
	reduce := func() controlVerdict {
		target := int64(math.Floor(float64(st.slots) * ac.DecreaseFactor))
		return reduceTo(min(target, st.slots-1))
	}
	// A newly increased error EWMA is fresh negative evidence even when failed
	// requests produce no usable TTFT. Re-reading the same value cannot shrink.
	errRate := v.Signals.EWMAErrorRate
	errorIncreased := !math.IsNaN(errRate) && !math.IsInf(errRate, 0) && errRate > q.lastErrorRate
	if !math.IsNaN(errRate) && !math.IsInf(errRate, 0) && errRate >= 0 {
		q.lastErrorRate = errRate
	}
	q.errorPending = q.errorPending || errorIncreased
	pressured, backendHeadroom, earlyHeadroom, running := q.observeBackendPressure(v.Signals, now, s.cfg.KVSoftLimit, ac.WorsenWindows)
	if errorIncreased || pressured {
		q.slowStartExited = true
	}
	if q.errorPending && cooldownPassed {
		q.errorPending = false
		return reduce()
	}
	if pressured {
		st.stableStreak = 0
		// A scrape can catch one completion before the replacement is dispatched.
		if q.pressureStreak >= ac.WorsenWindows && running > 0 && running <= st.slots-2 &&
			cooldownPassed && !now.Before(q.settleUntil) {
			q.pressureStreak = 0
			return reduceTo(max(running, st.slots-ac.IncreaseStep))
		}
	}
	if count < q.windowSamples {
		q.referenceRate, q.rate, q.probing = 0, 0, false
		resetWindow()
		return finish(ControlTransitionHoldNoSample)
	}
	// Start a loaded window when this instance first fills. Idle time before a
	// burst must not dilute the measured completion rate.
	if loadedAt(inflight) && !q.saturated {
		resetWindow()
	}
	if inflight > q.peakInflight {
		q.peakInflight = inflight
	}
	baseline := ac.BaselineFor(v.ID)
	if baseline == 0 && !q.earlyRampExited && !q.slowStartExited && !q.errorPending &&
		st.decreases == 0 && st.slots < ac.MaxSlots && loadedAt(inflight) {
		if q.earlyRampLoadedAt.IsZero() {
			q.earlyRampLoadedAt = now
		}
		since := st.lastAdjustAt
		if since.IsZero() {
			since = q.earlyRampLoadedAt
		}
		// Wait for telemetry collected under this load. An idle scrape taken
		// before the current slots filled cannot justify another increase.
		if earlyHeadroom && q.backendSampleAt.After(q.earlyRampLoadedAt) &&
			now.Sub(since) >= max(500*time.Millisecond, cooldown/2) {
			room := ac.MaxSlots - st.slots
			step := min(ac.IncreaseStep, room)
			q.settleUntil, q.probing = now.Add(residence(st.slots, q.rate)), q.referenceRate > 0
			st.slots, st.lastAdjustAt = st.slots+step+min(step, room-step), now
			st.increases++
			st.worsenStreak, st.stableStreak = 0, 0
			q.earlyRampLoadedAt = time.Time{}
			resetWindow()
			return finish(ControlTransitionIncrease)
		}
	}
	if out.BaselineStale {
		if now.Sub(q.windowAt) > stalenessFull {
			q.saturated, q.referenceRate, q.rate = false, 0, 0
		}
		return finish(ControlTransitionHoldStaleBaseline)
	}
	if !adaptiveFinitePositive(ttft) || !out.SamplesSufficient {
		return finish(ControlTransitionHoldNoSample)
	}
	if now.Before(q.settleUntil) {
		return finish(ControlTransitionHoldCooldown)
	}
	if !q.settleUntil.IsZero() {
		q.settleUntil = time.Time{}
		resetWindow() // Exclude completions from the previous slot setting.
		return finish(ControlTransitionHoldCooldown)
	}
	// A window shorter than one residence time can mistake a completion burst
	// for sustained capacity. Keep the accepted reference fixed during a probe.
	window := residence(st.slots, q.referenceRate)
	minimumCompleted := int64(ac.WorsenWindows)
	if q.referenceRate == 0 && q.saturated {
		// Seed the residence estimate with one loaded turnover. The first few
		// completions alone can make the following probe wait far too long.
		minimumCompleted = max(minimumCompleted, st.slots)
	}
	if now.Sub(q.windowAt) < window || !at.After(q.lastSampleAt) || count-q.windowSamples < minimumCompleted {
		return finish(ControlTransitionHoldNoSample)
	}
	elapsed := now.Sub(q.windowAt).Seconds()
	if elapsed <= 0 {
		return finish(ControlTransitionHoldNoSample)
	}
	rate := float64(count-q.windowSamples) / elapsed
	if !adaptiveFinitePositive(rate) {
		return finish(ControlTransitionHoldNoSample)
	}
	st.samples++
	if st.slots <= ac.MinSlots {
		st.floorSamples++
	}
	st.lastReadingAt, st.guardLastSample = at, int(count)
	st.lastBaselineAge = time.Duration(out.BaselineAgeMS) * time.Millisecond
	st.lastTail, st.lastBaseline = tpot, q.referenceTPOT
	out.BaselineMS = q.referenceTPOT
	if q.rate == 0 {
		q.rate = rate
	} else {
		q.rate = ac.TailAlpha*rate + (1-ac.TailAlpha)*q.rate
	}
	loaded, peak := loadedAt(q.peakInflight), q.peakInflight
	resetWindow()
	if !loaded {
		// One unsaturated completion window ends the early ramp after demand has filled a limit.
		q.earlyRampExited = q.earlyRampExited || st.increases > 0 || !q.earlyRampLoadedAt.IsZero()
		q.referenceRate, q.rate, q.probing = 0, 0, false
		st.worsenStreak, st.stableStreak = 0, 0
		// Release learned excess capacity after demand falls; keep the startup
		// budget for the next burst. Error backoff can go below that budget.
		target := peak + ac.IncreaseStep
		if target < initial {
			target = initial
		}
		if target < st.slots {
			q.slowStartExited = true
			st.slots, st.lastAdjustAt = clampSlots(target, ac), now
			st.decreases++
			return finish(ControlTransitionDecrease)
		}
		return finish(ControlTransitionHoldHysteresis)
	}
	if baseline > 0 && !tokenValid {
		return finish(ControlTransitionHoldNoSample)
	}
	worseLatency := ttft > q.referenceTTFT || (tpot > 0 && q.referenceTPOT > 0 && tpot > q.referenceTPOT)
	worse := (baseline > 0 && tpot > baseline) || (q.referenceRate > 0 && q.rate <= q.referenceRate && worseLatency)
	if baseline == 0 && q.referenceRate > 0 {
		ttftWorse := ttft > q.referenceTTFT*adaptiveQueueLatencyThreshold
		tpotWorse := tokenValid && q.referenceTPOT > 0 && tpot > q.referenceTPOT*adaptiveQueueLatencyThreshold
		worse = (q.rate <= q.referenceRate*adaptiveQueueFlatRateThreshold && (ttftWorse || tpotWorse)) ||
			q.rate < q.referenceRate*adaptiveQueueRateDropThreshold
		if ttftWorse || q.rate < q.referenceRate*adaptiveQueueSlowStartGrowth {
			q.slowStartExited = true
		}
	}
	if worse {
		st.worsenStreak++
		st.stableStreak = 0
		if st.worsenStreak >= ac.WorsenWindows {
			return reduce()
		}
		return finish(ControlTransitionHoldHysteresis)
	}
	st.worsenStreak = 0
	if pressured {
		return finish(ControlTransitionHoldHysteresis)
	}
	st.stableStreak++
	// The first complete loaded window seeds the first probe. Later probes
	// remain in slow start only while the measured reference is improving.
	fastProbe := baseline == 0 && !q.slowStartExited && st.decreases == 0 && backendHeadroom && !q.errorPending
	if q.probing && !fastProbe && st.stableStreak < ac.WorsenWindows {
		return finish(ControlTransitionHoldHysteresis)
	}
	q.referenceRate, q.referenceTTFT, q.referenceTPOT = q.rate, ttft, tpot
	q.probing = false
	room := ac.MaxSlots - st.slots
	step := min(ac.IncreaseStep, room)
	if fastProbe {
		step = max(step+min(step, room-step), min(st.slots/2, room))
	}
	target := st.slots + step
	if target > st.slots {
		// Wait at least one estimated residence time before measuring the probe.
		// This uses observed completions, not a model-specific latency constant.
		settle := residence(st.slots, q.rate)
		q.settleUntil, q.probing = now.Add(settle), true
		st.slots, st.lastAdjustAt = target, now
		st.increases++
		st.stableStreak = 0
		return finish(ControlTransitionIncrease)
	}
	return finish(ControlTransitionHoldHysteresis)
}
