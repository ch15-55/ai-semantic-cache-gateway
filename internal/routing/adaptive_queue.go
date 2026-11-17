// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 有界排队模式下按完成请求反馈探测执行槽位。
// 允许修改: internal/routing/；接口文档 docs/interfaces/routing.md。
// 禁止修改: 其他模块实现；所有步长、边界、窗口均来自既有配置。
// ---

package routing

import (
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

type adaptiveQueueState struct {
	windowAt      time.Time
	windowSamples int64
	lastSampleAt  time.Time
	peakInflight  int64
	saturated     bool
	settleUntil   time.Time
	rate          float64
	referenceRate float64
	referenceTTFT float64
	referenceTPOT float64
	lastErrorRate float64
	errorPending  bool
	probing       bool
}

func adaptiveFinitePositive(v float64) bool {
	return v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func queueAdaptiveEnabled(cfg Config) bool {
	return cfg.Adaptive.Enabled && cfg.Queue.Enabled && !cfg.TailGuard.Enabled && !cfg.AmplificationGuard.Enabled
}

// adaptiveQueueObserve consumes completed-request counters and upstream TTFT.
// SSE block timing is deliberately absent: chunking must not change capacity.
// A probe is rejected only after fresh windows show worse latency without more
// completions. Bounds remain authoritative even when feedback is unavailable.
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
		st.queueAdaptive = &adaptiveQueueState{windowAt: now, windowSamples: count, lastErrorRate: v.Signals.EWMAErrorRate}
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
	reduce := func() controlVerdict {
		settle := residence(st.slots, q.rate)
		target := clampSlots(int64(math.Floor(float64(st.slots)*ac.DecreaseFactor)), ac)
		if target >= st.slots {
			target = clampSlots(st.slots-1, ac)
		}
		if target == st.slots {
			return finish(ControlTransitionHoldHysteresis)
		}
		st.slots, st.lastAdjustAt = target, now
		st.decreases++
		st.worsenStreak, st.stableStreak = 0, 0
		q.referenceRate, q.rate, q.probing = 0, 0, false
		q.settleUntil = now.Add(settle)
		resetWindow()
		return finish(ControlTransitionDecrease)
	}
	// A newly increased error EWMA is fresh negative evidence even when failed
	// requests produce no usable TTFT. Re-reading the same value cannot shrink.
	errRate := v.Signals.EWMAErrorRate
	errorIncreased := !math.IsNaN(errRate) && !math.IsInf(errRate, 0) && errRate > q.lastErrorRate
	if !math.IsNaN(errRate) && !math.IsInf(errRate, 0) && errRate >= 0 {
		q.lastErrorRate = errRate
	}
	q.errorPending = q.errorPending || errorIncreased
	if q.errorPending && (st.lastAdjustAt.IsZero() || now.Sub(st.lastAdjustAt) >= cooldown) {
		q.errorPending = false
		return reduce()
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
	if now.Sub(q.windowAt) < window || !at.After(q.lastSampleAt) || count-q.windowSamples < int64(ac.WorsenWindows) {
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
		q.referenceRate, q.rate, q.probing = 0, 0, false
		st.worsenStreak, st.stableStreak = 0, 0
		// Release learned excess capacity after demand falls; keep the startup
		// budget for the next burst. Error backoff can go below that budget.
		target := peak + ac.IncreaseStep
		if target < initial {
			target = initial
		}
		if target < st.slots {
			st.slots, st.lastAdjustAt = clampSlots(target, ac), now
			st.decreases++
			return finish(ControlTransitionDecrease)
		}
		return finish(ControlTransitionHoldHysteresis)
	}
	baseline := ac.BaselineFor(v.ID)
	if baseline > 0 && !tokenValid {
		return finish(ControlTransitionHoldNoSample)
	}
	worseLatency := ttft > q.referenceTTFT || (tpot > 0 && q.referenceTPOT > 0 && tpot > q.referenceTPOT)
	worse := (baseline > 0 && tpot > baseline) || (q.referenceRate > 0 && q.rate <= q.referenceRate && worseLatency)
	if worse {
		st.worsenStreak++
		st.stableStreak = 0
		if st.worsenStreak >= ac.WorsenWindows {
			return reduce()
		}
		return finish(ControlTransitionHoldHysteresis)
	}
	st.worsenStreak = 0
	st.stableStreak++
	if q.probing && st.stableStreak < ac.WorsenWindows {
		return finish(ControlTransitionHoldHysteresis)
	}
	q.referenceRate, q.referenceTTFT, q.referenceTPOT = q.rate, ttft, tpot
	q.probing = false
	target := clampSlots(st.slots+ac.IncreaseStep, ac)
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
