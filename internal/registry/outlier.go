package registry

import (
	"math"
	"sort"
	"time"
)

type OutlierConfig struct {
	WindowSeconds    int
	MinRequests      int
	ErrorRate        float64
	SlowRatio        float64
	MinSlowTTFTMS    float64
	SlowConfirmTicks int
	MaxCooldown      time.Duration
	KeepOne          bool
}

var outlierLatencyBounds = [...]float64{
	10, 20, 40, 60, 85, 120, 170, 240, 340, 480, 680, 800, 960,
	1360, 1920, 2700, 3800, 5400, 7600, 10800, 15200, 21600, 30000, 60000,
}

// OutlierFailure identifies the outcome of a request's vote in the window.
type OutlierFailure uint8

const (
	OutlierNoFailure OutlierFailure = iota
	OutlierTransport
	OutlierStatus5xx
	OutlierResponseHeaderTimeout
	OutlierStreamRead
	OutlierUnclassified
	outlierFailureKinds
)

var outlierFailureNames = [...]string{
	OutlierTransport:             "transport",
	OutlierStatus5xx:             "status_5xx",
	OutlierResponseHeaderTimeout: "response_header_timeout",
	OutlierStreamRead:            "stream_read",
	OutlierUnclassified:          "unclassified",
}

// OutlierWindow is the snapshot that triggered an error-rate transition.
type OutlierWindow struct {
	WindowSeconds  int            `json:"window_seconds"`
	Requests       int            `json:"requests"`
	Failures       int            `json:"failures"`
	ErrorRate      float64        `json:"error_rate"`
	FailureReasons map[string]int `json:"failure_reasons"`
}

type outlierBucket struct {
	second   int64
	requests int
	failures [outlierFailureKinds]int
	latency  [outlierInputBands]outlierHistogram
}

const (
	outlierShortPrompt = iota
	outlierMediumPrompt
	outlierInputBands
)

type outlierHistogram = [len(outlierLatencyBounds) + 1]int

type outlierSlowVote struct {
	ticks int
	last  time.Time
}

type outlierHistory struct {
	buckets [60]outlierBucket
	fresh   [outlierInputBands]outlierHistogram
	maxTTFT [outlierInputBands]float64
	pending map[*OutlierFirstToken]struct{}
}

// OutlierFirstToken tracks a dispatched short stream awaiting response headers.
// A cohort can reveal a stall before completion.
type OutlierFirstToken struct {
	instance *Instance
	dispatch time.Time
}

func (in *Instance) BeginOutlierFirstToken(cfg BreakerConfig, dispatch time.Time) *OutlierFirstToken {
	if in == nil || cfg.Outlier.WindowSeconds <= 0 {
		return nil
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.breaker != BreakerClosed || in.hasObservedQueueLocked() {
		return nil
	}
	if in.outlier == nil {
		in.outlier = new(outlierHistory)
	}
	if in.outlier.pending == nil {
		in.outlier.pending = make(map[*OutlierFirstToken]struct{})
	}
	t := &OutlierFirstToken{instance: in, dispatch: dispatch}
	in.outlier.pending[t] = struct{}{}
	return t
}

func (t *OutlierFirstToken) Finish() {
	if t == nil {
		return
	}
	in := t.instance
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.outlier != nil {
		delete(in.outlier.pending, t)
	}
}

func (in *Instance) ObserveOutlierSample(cfg BreakerConfig, ttftMS float64, failed bool) {
	failure := OutlierNoFailure
	if failed {
		failure = OutlierUnclassified
	}
	in.ObserveOutlierResult(cfg, ttftMS, failure)
}

func (in *Instance) ObserveOutlierResult(cfg BreakerConfig, ttftMS float64, failure OutlierFailure) {
	in.observeOutlierSample(cfg, time.Now(), ttftMS, failure)
}

func (in *Instance) observeOutlierSample(cfg BreakerConfig, now time.Time, ttftMS float64, failure OutlierFailure) {
	in.observeOutlierSampleInBand(cfg, now, ttftMS, failure, outlierShortPrompt)
}

// ObserveMediumPromptOutlierResult records a completed stream from the second input bucket.
func (in *Instance) ObserveMediumPromptOutlierResult(cfg BreakerConfig, ttftMS float64, failure OutlierFailure) {
	in.observeOutlierSampleInBand(cfg, time.Now(), ttftMS, failure, outlierMediumPrompt)
}

func (in *Instance) observeOutlierSampleInBand(cfg BreakerConfig, now time.Time, ttftMS float64, failure OutlierFailure, band int) {
	if cfg.Outlier.WindowSeconds <= 0 {
		return
	}
	second := now.Unix()
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.breaker != BreakerClosed {
		return
	}
	if in.outlier == nil {
		in.outlier = new(outlierHistory)
	}
	buckets := &in.outlier.buckets
	bucket := &buckets[second%int64(len(buckets))]
	if bucket.second != second {
		*bucket = outlierBucket{second: second}
	}
	bucket.requests++
	if failure != OutlierNoFailure {
		if failure >= outlierFailureKinds {
			failure = OutlierUnclassified
		}
		bucket.failures[failure]++
	} else if ttftMS > 0 && !math.IsInf(ttftMS, 0) && !in.hasObservedQueueLocked() {
		i := sort.SearchFloat64s(outlierLatencyBounds[:], ttftMS)
		bucket.latency[band][i]++
		in.outlier.fresh[band][i]++
		in.outlier.maxTTFT[band] = max(in.outlier.maxTTFT[band], ttftMS)
	}
}

type outlierSample struct {
	instance               *Instance
	requests, failureCount int
	failures               [outlierFailureKinds]int
	rate, ewma             float64
	bands                  [outlierInputBands]outlierLatencySample
}

type outlierLatencySample struct {
	timed                   int
	p95, freshP95, freshMax float64
}

func (in *Instance) outlierSample(now time.Time, cfg OutlierConfig) (outlierSample, bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.healthy || in.breaker != BreakerClosed {
		clear(in.outlierSlowVotes[:])
		return outlierSample{}, false
	}
	s := outlierSample{instance: in, ewma: in.signals.EWMATTFTMS}
	if in.outlier == nil {
		return s, true
	}
	var counts [outlierInputBands]outlierHistogram
	for _, b := range in.outlier.buckets {
		if b.second <= now.Unix()-int64(cfg.WindowSeconds) || b.second > now.Unix() {
			continue
		}
		s.requests += b.requests
		for reason, count := range b.failures {
			s.failures[reason] += count
			s.failureCount += count
		}
		for band, histogram := range b.latency {
			for i, count := range histogram {
				s.bands[band].timed += count
				counts[band][i] += count
			}
		}
	}
	if s.requests > 0 {
		s.rate = float64(s.failureCount) / float64(s.requests)
	}
	for band, histogram := range in.outlier.fresh {
		sample := &s.bands[band]
		sample.p95 = outlierP95(counts[band], sample.timed)
		freshCount := 0
		for _, n := range histogram {
			freshCount += n
		}
		sample.freshP95 = outlierP95(histogram, freshCount)
		sample.freshMax = in.outlier.maxTTFT[band]
	}
	clear(in.outlier.fresh[:])
	clear(in.outlier.maxTTFT[:])
	return s, true
}

func (s outlierSample) failureWindow(windowSeconds int) *OutlierWindow {
	reasons := make(map[string]int)
	for reason, count := range s.failures {
		if count > 0 {
			reasons[outlierFailureNames[reason]] = count
		}
	}
	return &OutlierWindow{WindowSeconds: windowSeconds, Requests: s.requests,
		Failures: s.failureCount, ErrorRate: s.rate, FailureReasons: reasons}
}

func outlierP95(counts outlierHistogram, samples int) float64 {
	if samples > 0 {
		rank := samples - samples/20
		for i, count := range counts {
			rank -= count
			if rank <= 0 {
				return outlierLatencyBounds[min(i, len(outlierLatencyBounds)-1)]
			}
		}
	}
	return 0
}

func outlierMedian(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	return (sorted[(n-1)/2] + sorted[n/2]) / 2
}

// A majority of the active short cohort must be stalled well past the
// absolute floor before outstanding requests can provide a slow vote.
func (in *Instance) outlierStalledLocked(now time.Time, cfg BreakerConfig, slowLimit float64) bool {
	if in.outlier == nil {
		return false
	}
	pending := in.outlier.pending
	minPending := max(2, cfg.Outlier.MinRequests/4)
	if len(pending) < minPending {
		return false
	}
	stallMS := max(slowLimit, 2*cfg.Outlier.MinSlowTTFTMS)
	overdue := 0
	for t := range pending {
		if float64(now.Sub(t.dispatch))/float64(time.Millisecond) > stallMS {
			overdue++
		}
	}
	return overdue >= minPending && overdue > len(pending)/2
}

// EvaluateOutliers is called by the collector. Passive isolation keeps one
// probe-healthy instance eligible if configured for availability.
func (r *Registry) EvaluateOutliers(cfg BreakerConfig) {
	r.evaluateOutliers(cfg, time.Now())
}

func (r *Registry) evaluateOutliers(cfg BreakerConfig, now time.Time) {
	if cfg.Outlier.WindowSeconds <= 0 {
		return
	}
	for _, model := range r.Models() {
		var nodes []outlierSample
		var isolated []*Instance
		var latencies [outlierInputBands][]float64
		for _, view := range r.Instances(model) {
			inst := r.Get(view.ID)
			if inst == nil {
				continue
			}
			if view.ProbeOnly && view.Breaker != BreakerClosed {
				isolated = append(isolated, inst)
				continue
			}
			if sample, ok := inst.outlierSample(now, cfg.Outlier); ok {
				nodes = append(nodes, sample)
				for band, observed := range sample.bands {
					if observed.timed >= cfg.Outlier.MinRequests {
						latencies[band] = append(latencies[band], observed.p95)
					}
				}
			}
		}
		var limits [outlierInputBands]float64
		for band, values := range latencies {
			sort.Float64s(values)
			limits[band] = max(cfg.Outlier.MinSlowTTFTMS, cfg.Outlier.SlowRatio*outlierMedian(values))
		}
		// Half-open inference trials always use the short input bucket.
		probeLimit := limits[outlierShortPrompt]
		if len(latencies[outlierShortPrompt]) > 0 && probeLimit > 0 {
			for _, inst := range isolated {
				inst.mu.Lock()
				if inst.probeOnly && inst.breaker != BreakerClosed {
					inst.outlierTTFTLimit = probeLimit
				}
				inst.mu.Unlock()
			}
		}
		sort.SliceStable(nodes, func(i, j int) bool { return nodes[i].ewma > nodes[j].ewma })
		for _, node := range nodes {
			inst := node.instance
			inst.mu.Lock()
			if inst.breaker == BreakerClosed && inst.healthy {
				queued := inst.hasObservedQueueLocked()
				confirmedSlow := false
				for band, sample := range node.bands {
					limit := limits[band]
					eligible := len(latencies[band]) > 1 && limit > 0 && !queued
					freshSlow := sample.timed >= cfg.Outlier.MinRequests && sample.p95 > limit &&
						sample.freshP95 > limit && sample.freshMax > cfg.Outlier.MinSlowTTFTMS
					vote := &inst.outlierSlowVotes[band]
					if eligible && (freshSlow || band == outlierShortPrompt && inst.outlierStalledLocked(now, cfg, limit)) {
						vote.ticks++
						vote.last = now
					} else if !eligible || sample.freshMax > 0 || now.Sub(vote.last) > 2*time.Second {
						// An empty scrape neither confirms nor immediately clears a vote.
						*vote = outlierSlowVote{}
					}
					confirmedSlow = confirmedSlow || vote.ticks >= max(2, cfg.Outlier.SlowConfirmTicks)
				}
				errorOutlier := node.requests >= cfg.Outlier.MinRequests && node.rate > cfg.Outlier.ErrorRate
				reason := ""
				var window *OutlierWindow
				if errorOutlier {
					reason = "error_rate_outlier"
					window = node.failureWindow(cfg.Outlier.WindowSeconds)
				} else if confirmedSlow {
					reason = "slow_outlier"
				}
				if reason != "" && inst.openBreakerLocked(cfg, now, reason, true, window) {
					inst.outlierTTFTLimit = probeLimit
				}
			}
			inst.mu.Unlock()
		}
	}
}

func (in *Instance) openBreakerLocked(cfg BreakerConfig, now time.Time, reason string, healthy bool, window *OutlierWindow) bool {
	if !in.setServingStateWithWindowLocked(servingState{healthy, BreakerOpen, cfg.Outlier.WindowSeconds > 0},
		reason, healthy && cfg.Outlier.KeepOne, window) {
		return false
	}
	in.openedAt = now
	in.breakerOpens = min(16, in.breakerOpens+1)
	in.consecutiveSuccesses = 0
	in.invalidateInferenceProbeLocked()
	in.outlier = nil
	clear(in.outlierSlowVotes[:])
	return true
}

func (in *Instance) hasObservedQueueLocked() bool {
	return in.signals.QueueDepthVal && in.signals.QueueDepth > 0
}

func (in *Instance) breakerCooldown(cfg BreakerConfig) time.Duration {
	if cfg.Outlier.MaxCooldown <= 0 {
		return cfg.Cooldown
	}
	delay := cfg.Cooldown
	for i := 1; i < in.breakerOpens && delay < cfg.Outlier.MaxCooldown; i++ {
		delay = min(2*delay, cfg.Outlier.MaxCooldown)
	}
	return delay
}

// InferenceProbe owns the single in-flight trial for one half-open interval.
// An old trial cannot change the state after a health failure or a reset.
type InferenceProbe struct {
	instance    *Instance
	invalidated bool // Protected by instance.mu; the slot is held until settlement.
}

func (in *Instance) invalidateInferenceProbeLocked() {
	if in.inferenceProbe != nil {
		in.inferenceProbe.invalidated = true
	}
}

// AdmitInference rechecks health and breaker state at scheduler reservation.
// An ordinary dispatch has no trial. Only a qualifying request can own a trial.
func (in *Instance) AdmitInference(shortStream bool) (*InferenceProbe, bool) {
	if view := in.routingView.Load(); view != nil && view.Healthy && view.Breaker == BreakerClosed {
		return nil, true
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.healthy || in.breaker == BreakerOpen {
		return nil, false
	}
	if in.breaker != BreakerHalfOpen || !in.probeOnly {
		return nil, true
	}
	if !shortStream || in.inferenceProbe != nil || in.hasObservedQueueLocked() {
		return nil, false
	}
	probe := &InferenceProbe{instance: in}
	in.inferenceProbe = probe
	in.publishRoutingLocked()
	return probe, true
}

// ObserveTTFT reopens as soon as a trial is measurably slow.
func (p *InferenceProbe) ObserveTTFT(cfg BreakerConfig, ttftMS float64) {
	if p == nil {
		return
	}
	in := p.instance
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.inferenceProbe == p && !p.invalidated && !in.hasObservedQueueLocked() && in.slowProbeLocked(cfg, ttftMS) {
		in.openBreakerLocked(cfg, time.Now(), "slow_outlier", in.healthy, nil)
	}
}

// Finish counts only a completed inference with observed, acceptable TTFT.
func (p *InferenceProbe) Finish(cfg BreakerConfig, ttftMS float64, failed bool) {
	if p == nil {
		return
	}
	in := p.instance
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.inferenceProbe != p {
		return
	}
	in.inferenceProbe = nil
	in.publishRoutingLocked()
	if p.invalidated {
		return
	}
	if failed {
		in.openBreakerLocked(cfg, time.Now(), "consecutive_failures", in.healthy, nil)
		return
	}
	if in.slowProbeLocked(cfg, ttftMS) {
		if !in.hasObservedQueueLocked() {
			in.openBreakerLocked(cfg, time.Now(), "slow_outlier", in.healthy, nil)
		}
		return
	}
	if !(ttftMS > 0) || math.IsInf(ttftMS, 0) {
		return
	}
	in.consecutiveSuccesses++
	if in.consecutiveSuccesses >= cfg.SuccessThreshold {
		in.setServingStateLocked(servingState{healthy: in.healthy, breaker: BreakerClosed}, "inference_success", false)
		in.consecutiveSuccesses = 0
		in.consecutiveFailures = 0
		in.breakerOpens = 0
		in.outlierTTFTLimit = 0
	}
}

func (in *Instance) slowProbeLocked(cfg BreakerConfig, ttftMS float64) bool {
	limit := in.outlierTTFTLimit
	if fallback := float64(cfg.ProbeTTFTLimit) / float64(time.Millisecond); fallback > 0 && (limit <= 0 || fallback < limit) {
		limit = fallback
	}
	return limit > 0 && ttftMS > limit
}

// Cancel releases an unused or canceled trial without a health vote.
func (p *InferenceProbe) Cancel() {
	if p == nil {
		return
	}
	in := p.instance
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.inferenceProbe == p {
		in.inferenceProbe = nil
		in.publishRoutingLocked()
	}
}
