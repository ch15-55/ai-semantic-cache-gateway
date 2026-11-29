// Module: M7 routing. Prediction residuals are completed-request observations.
package routing

import (
	"math"
	"sort"
	"time"
)

const (
	PredictionGuardShadow            = "shadow"
	PredictionGuardEnforce           = "enforce"
	PredictionResidualSourceWindow   = "completed_request_quantile"
	PredictionResidualSourceFallback = "configured_min_sample_fallback"
)

const (
	DefaultPredictionGuardWindowSamples           = 256
	DefaultPredictionGuardWindowTTLMS             = 900000
	DefaultPredictionGuardMinSamples              = 30
	DefaultPredictionGuardQuantile                = 0.90
	DefaultPredictionGuardFallbackUnderestimateMS = 100.0
	DefaultPredictionGuardStaleAfterMS            = 5000
	DefaultPredictionGuardStalePenaltyMS          = 50.0
	DefaultPredictionGuardUncertaintyMS           = 25.0
)

// PredictionGuardConfig is opt-in. Shadow observes; enforce uses conservative
// TTFT for service-curve choices or to narrow existing weighted-cost ties.
type PredictionGuardConfig struct {
	Enabled                 bool
	Mode                    string
	WindowSamples           int
	WindowTTLMS             int
	MinSamples              int
	UnderestimateQuantile   float64
	FallbackUnderestimateMS float64
	StaleAfterMS            int
	StalePenaltyMS          float64
	UncertaintyMS           float64
	WeightedCostMaxDelta    float64
	WeightedTPOTMaxRatio    float64
	WeightedInflightMax     int64
}

func DefaultPredictionGuardConfig() PredictionGuardConfig {
	return PredictionGuardConfig{
		Mode:                    PredictionGuardShadow,
		WindowSamples:           DefaultPredictionGuardWindowSamples,
		WindowTTLMS:             DefaultPredictionGuardWindowTTLMS,
		MinSamples:              DefaultPredictionGuardMinSamples,
		UnderestimateQuantile:   DefaultPredictionGuardQuantile,
		FallbackUnderestimateMS: DefaultPredictionGuardFallbackUnderestimateMS,
		StaleAfterMS:            DefaultPredictionGuardStaleAfterMS,
		StalePenaltyMS:          DefaultPredictionGuardStalePenaltyMS,
		UncertaintyMS:           DefaultPredictionGuardUncertaintyMS,
	}
}

func normalizePredictionGuardConfig(c PredictionGuardConfig) PredictionGuardConfig {
	d := DefaultPredictionGuardConfig()
	if c.Mode == "" {
		c.Mode = d.Mode
	}
	if c.WindowSamples <= 0 {
		c.WindowSamples = d.WindowSamples
	}
	if c.WindowTTLMS <= 0 {
		c.WindowTTLMS = d.WindowTTLMS
	}
	if c.MinSamples <= 0 {
		c.MinSamples = d.MinSamples
	}
	if c.UnderestimateQuantile <= 0 || c.UnderestimateQuantile >= 1 || math.IsNaN(c.UnderestimateQuantile) {
		c.UnderestimateQuantile = d.UnderestimateQuantile
	}
	if c.FallbackUnderestimateMS <= 0 {
		c.FallbackUnderestimateMS = d.FallbackUnderestimateMS
	}
	if c.StaleAfterMS <= 0 {
		c.StaleAfterMS = d.StaleAfterMS
	}
	if c.StalePenaltyMS <= 0 {
		c.StalePenaltyMS = d.StalePenaltyMS
	}
	if c.UncertaintyMS <= 0 {
		c.UncertaintyMS = d.UncertaintyMS
	}
	return c
}

type ttftResidualSample struct {
	valueMS float64
	at      time.Time
}
type ttftResidualWindow struct {
	ring       []ttftResidualSample
	next       int
	count      int
	quantileMS float64
	values     []float64
}

type predictionResidualKey struct {
	backendID          string
	identityGeneration uint64
	class              OutputClass
}

// activatePredictionIdentity retires windows from an older registration or
// backend deployment before a candidate can use them. The generation is from
// M4's consistent InstanceView, so unchanged reloads retain samples while
// identity changes and delete/re-register get isolated namespaces.
func (s *Scheduler) activatePredictionIdentity(backendID string, identityGeneration uint64) {
	if s == nil || backendID == "" {
		return
	}
	s.predictionMu.Lock()
	if s.predictionIdentity == nil {
		s.predictionIdentity = make(map[string]uint64)
	}
	previous, exists := s.predictionIdentity[backendID]
	if exists && previous != identityGeneration {
		for key := range s.predictionResidual {
			if key.backendID == backendID {
				delete(s.predictionResidual, key)
			}
		}
	}
	s.predictionIdentity[backendID] = identityGeneration
	s.predictionMu.Unlock()
}

// ObserveTTFTResidual records actual-minus-predicted TTFT from a completed
// backend-generating request. It maintains a bounded sorted window without
// steady-state allocation, on completion rather than on route selection.
func (s *Scheduler) ObserveTTFTResidual(backendID string, identityGeneration uint64, class OutputClass, residualMS float64) {
	if s == nil || backendID == "" || !s.cfg.PredictionGuard.Enabled || math.IsNaN(residualMS) || math.IsInf(residualMS, 0) {
		return
	}
	cfg := s.cfg.PredictionGuard
	s.predictionMu.Lock()
	now := time.Now()
	if current, exists := s.predictionIdentity[backendID]; exists && current != identityGeneration {
		// An in-flight request completed against the retired backend identity.
		// Its sample is valid for diagnostics but must not train the new backend.
		s.predictionMu.Unlock()
		return
	}
	key := predictionResidualKey{backendID: backendID, identityGeneration: identityGeneration, class: class}
	w := s.predictionResidual[key]
	if w == nil || len(w.ring) != cfg.WindowSamples {
		w = &ttftResidualWindow{ring: make([]ttftResidualSample, cfg.WindowSamples), values: make([]float64, 0, cfg.WindowSamples)}
		if s.predictionResidual == nil {
			s.predictionResidual = make(map[predictionResidualKey]*ttftResidualWindow)
		}
		s.predictionResidual[key] = w
	}
	expireTTFTResiduals(w, now, cfg)
	if w.count == len(w.ring) {
		removeTTFTResidualValue(w, w.ring[w.next].valueMS)
	}
	w.ring[w.next] = ttftResidualSample{valueMS: residualMS, at: now}
	w.next = (w.next + 1) % len(w.ring)
	if w.count < len(w.ring) {
		w.count++
	}
	i := sort.SearchFloat64s(w.values, residualMS)
	w.values = append(w.values, 0)
	copy(w.values[i+1:], w.values[i:])
	w.values[i] = residualMS
	updateTTFTResidualQuantile(w, cfg)
	s.predictionMu.Unlock()
}

func removeTTFTResidualValue(w *ttftResidualWindow, value float64) {
	i := sort.SearchFloat64s(w.values, value)
	copy(w.values[i:], w.values[i+1:])
	w.values = w.values[:len(w.values)-1]
}

func expireTTFTResiduals(w *ttftResidualWindow, now time.Time, cfg PredictionGuardConfig) {
	for w.count > 0 && cfg.WindowTTLMS > 0 {
		i := (w.next - w.count + len(w.ring)) % len(w.ring)
		if now.Sub(w.ring[i].at) <= time.Duration(cfg.WindowTTLMS)*time.Millisecond {
			break
		}
		removeTTFTResidualValue(w, w.ring[i].valueMS)
		w.ring[i] = ttftResidualSample{}
		w.count--
	}
}

func updateTTFTResidualQuantile(w *ttftResidualWindow, cfg PredictionGuardConfig) {
	if len(w.values) == 0 {
		w.quantileMS = 0
		return
	}
	idx := int(math.Ceil(cfg.UnderestimateQuantile*float64(len(w.values)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(w.values) {
		idx = len(w.values) - 1
	}
	w.quantileMS = w.values[idx]
}

func (s *Scheduler) ttftResidualSnapshot(backendID string, identityGeneration uint64, class OutputClass, now time.Time) (float64, int) {
	if s == nil {
		return 0, 0
	}
	s.predictionMu.Lock()
	defer s.predictionMu.Unlock()
	if s.predictionIdentity == nil {
		s.predictionIdentity = make(map[string]uint64)
	}
	if s.predictionResidual == nil {
		s.predictionResidual = make(map[predictionResidualKey]*ttftResidualWindow)
	}
	if current, exists := s.predictionIdentity[backendID]; exists && current != identityGeneration {
		for key := range s.predictionResidual {
			if key.backendID == backendID {
				delete(s.predictionResidual, key)
			}
		}
	}
	s.predictionIdentity[backendID] = identityGeneration
	key := predictionResidualKey{backendID: backendID, identityGeneration: identityGeneration, class: class}
	w := s.predictionResidual[key]
	if w == nil {
		return 0, 0
	}
	// Completion already computed the quantile. Recompute only when the oldest
	// retained sample expires, keeping route reads allocation-free and O(1).
	if w.count > 0 && s.cfg.PredictionGuard.WindowTTLMS > 0 {
		oldest := w.ring[(w.next-w.count+len(w.ring))%len(w.ring)]
		if now.Sub(oldest.at) > time.Duration(s.cfg.PredictionGuard.WindowTTLMS)*time.Millisecond {
			expireTTFTResiduals(w, now, s.cfg.PredictionGuard)
			updateTTFTResidualQuantile(w, s.cfg.PredictionGuard)
		}
	}
	return w.quantileMS, w.count
}

func (s *Scheduler) applyPredictionGuard(b *ScoreBreakdown, class OutputClass, cfg PredictionGuardConfig, now time.Time, cell ServiceCell, cellValid bool) {
	if b == nil || !cfg.Enabled || b.PredictedTTFTMS <= 0 {
		return
	}
	cfg = normalizePredictionGuardConfig(cfg)
	q, samples := s.ttftResidualSnapshot(b.InstanceID, b.BackendIdentityGeneration, class, now)
	source := PredictionResidualSourceWindow
	if samples < cfg.MinSamples {
		q = cfg.FallbackUnderestimateMS
		source = PredictionResidualSourceFallback
	}
	if q < 0 {
		q = 0
	}
	var ageMS float64
	valid := cellValid && !cell.SignalAt.IsZero()
	stalePenalty := 0.0
	if valid {
		ageMS = math.Max(0, float64(now.Sub(cell.SignalAt))/float64(time.Millisecond))
		if ageMS > float64(cfg.StaleAfterMS) {
			stalePenalty = cfg.StalePenaltyMS
		}
	} else {
		stalePenalty = cfg.StalePenaltyMS
	}
	b.ConservativeTTFTMS = b.PredictedTTFTMS + q + stalePenalty
	b.TTFTUnderestimateQMS = q
	b.TTFTResidualSamples = samples
	b.TTFTResidualSource = source
	b.TTFTSignalAgeMS = ageMS
	b.TTFTSignalValid = valid
	b.TTFTStalePenaltyMS = stalePenalty
	b.TTFTUncertaintyMS = cfg.UncertaintyMS
	b.PredictionGuardMode = cfg.Mode
	if cfg.Mode == PredictionGuardEnforce {
		b.PredictionGuardReason = "conservative_ttft_enforced"
	} else {
		b.PredictionGuardReason = "shadow_only_no_selection_change"
	}
}

// Weighted routing uses its existing request-path EWMA as the prediction base.
// Only completed residuals for this identity and output class calibrate the tail.
func (s *Scheduler) applyWeightedPredictionGuard(b *ScoreBreakdown, class OutputClass, cfg PredictionGuardConfig, now, signalAt time.Time, sampled bool) {
	if !cfg.Enabled || b.RawTTFTMS <= 0 || math.IsNaN(b.RawTTFTMS) || math.IsInf(b.RawTTFTMS, 0) {
		return
	}
	b.PredictedTTFTMS = b.RawTTFTMS
	s.applyPredictionGuard(b, class, cfg, now, ServiceCell{SignalAt: signalAt}, sampled)
}

func weightedTTFTTrusted(b *ScoreBreakdown, cfg PredictionGuardConfig) bool {
	return weightedTTFTCalibrated(b, cfg) && b.TTFTSignalAgeMS <= float64(cfg.StaleAfterMS)
}

func weightedTTFTCalibrated(b *ScoreBreakdown, cfg PredictionGuardConfig) bool {
	return b.TTFTSignalValid &&
		b.TTFTResidualSource == PredictionResidualSourceWindow && b.TTFTResidualSamples >= cfg.MinSamples &&
		b.ConservativeTTFTMS > 0 && !math.IsNaN(b.ConservativeTTFTMS) && !math.IsInf(b.ConservativeTTFTMS, 0)
}

func weightedTTFTTieEpsilon(scored []ScoreBreakdown, bestCost, epsilon float64, cfg PredictionGuardConfig) float64 {
	if !cfg.Enabled || cfg.Mode != PredictionGuardEnforce || cfg.WeightedCostMaxDelta <= epsilon {
		return epsilon
	}
	low, high := math.Inf(1), math.Inf(-1)
	baseLow, baseHigh := math.Inf(1), math.Inf(-1)
	hasFresh := false
	for i := range scored {
		b := &scored[i]
		if b.Cost-bestCost <= cfg.WeightedCostMaxDelta && weightedTTFTCalibrated(b, cfg) {
			low = math.Min(low, b.ConservativeTTFTMS)
			high = math.Max(high, b.ConservativeTTFTMS)
			baseLow = math.Min(baseLow, b.PredictedTTFTMS)
			baseHigh = math.Max(baseHigh, b.PredictedTTFTMS)
			hasFresh = hasFresh || weightedTTFTTrusted(b, cfg)
		}
	}
	if hasFresh && high-low > cfg.UncertaintyMS && baseHigh-baseLow > cfg.UncertaintyMS {
		return cfg.WeightedCostMaxDelta
	}
	return epsilon
}

// The guard only narrows the existing cost tie. Missing/stale measurements stay
// eligible, and the full scored list remains available for lease fallback.
func weightedTPOTTrusted(b *ScoreBreakdown, cfg PredictionGuardConfig) bool {
	return b.TPOTSignalValid && b.TPOTValid && b.TPOTSource == "ewma" &&
		b.TPOTSignalAgeMS <= float64(cfg.StaleAfterMS) && b.RawTPOTMS > 0 &&
		!math.IsNaN(b.RawTPOTMS) && !math.IsInf(b.RawTPOTMS, 0)
}

func weightedDecodeEligible(b *ScoreBreakdown, cfg PredictionGuardConfig, tpotBudget float64) bool {
	if cfg.WeightedInflightMax > 0 && b.EffectiveInflight >= cfg.WeightedInflightMax {
		return false
	}
	return tpotBudget <= 0 || !weightedTPOTTrusted(b, cfg) || b.RawTPOTMS <= tpotBudget
}

func weightedTTFTTieCutoff(scored []ScoreBreakdown, bestCost, epsilon float64, cfg PredictionGuardConfig) float64 {
	best := math.Inf(1)
	baseLow, baseHigh := math.Inf(1), math.Inf(-1)
	for i := range scored {
		b := &scored[i]
		if b.Cost-bestCost <= epsilon && weightedTTFTCalibrated(b, cfg) {
			baseLow = math.Min(baseLow, b.PredictedTTFTMS)
			baseHigh = math.Max(baseHigh, b.PredictedTTFTMS)
		}
		if b.Cost-bestCost <= epsilon && weightedTTFTTrusted(b, cfg) {
			best = math.Min(best, b.ConservativeTTFTMS)
		}
	}
	cutoff := best + cfg.UncertaintyMS
	tpotBudget := 0.0
	if cfg.WeightedTPOTMaxRatio >= 1 {
		lowest := math.Inf(1)
		for i := range scored {
			if scored[i].Cost-bestCost <= epsilon && weightedTTFTTrusted(&scored[i], cfg) && scored[i].ConservativeTTFTMS <= cutoff && weightedTPOTTrusted(&scored[i], cfg) {
				lowest = math.Min(lowest, scored[i].RawTPOTMS)
			}
		}
		if !math.IsInf(lowest, 1) {
			tpotBudget = lowest * cfg.WeightedTPOTMaxRatio
		}
	}
	hasDecodeAlternative := cfg.WeightedTPOTMaxRatio < 1 && cfg.WeightedInflightMax <= 0
	for i := 0; !hasDecodeAlternative && i < len(scored); i++ {
		b := &scored[i]
		if b.Cost-bestCost <= epsilon && weightedTTFTTrusted(b, cfg) && b.ConservativeTTFTMS <= cutoff && weightedDecodeEligible(b, cfg, tpotBudget) {
			hasDecodeAlternative = true
			break
		}
	}
	for i := range scored {
		b := &scored[i]
		b.TPOTBudgetMS = tpotBudget
		b.WeightedDecodeBudgetFallback = !math.IsInf(best, 1) && !hasDecodeAlternative
		if b.Cost-bestCost <= epsilon && weightedTTFTTrusted(b, cfg) && (b.WeightedDecodeBudgetFallback || weightedDecodeEligible(b, cfg, tpotBudget)) && b.ConservativeTTFTMS <= cutoff {
			b.TTFTNearBest = true
			if cfg.Mode == PredictionGuardEnforce {
				b.PredictionGuardReason = "weighted_cost_near_best_ttft"
				if b.WeightedDecodeBudgetFallback {
					b.PredictionGuardReason = "weighted_cost_decode_budget_fallback"
				}
			}
		}
	}
	if cfg.Mode != PredictionGuardEnforce || baseHigh-baseLow <= cfg.UncertaintyMS {
		return math.Inf(1)
	}
	return cutoff
}

func weightedTTFTEligible(b *ScoreBreakdown, cfg PredictionGuardConfig, cutoff float64) bool {
	if cfg.Mode == PredictionGuardEnforce && !math.IsInf(cutoff, 1) && !b.WeightedDecodeBudgetFallback && !weightedDecodeEligible(b, cfg, b.TPOTBudgetMS) {
		return false
	}
	if weightedTTFTTrusted(b, cfg) {
		return b.ConservativeTTFTMS <= cutoff
	}
	// A stale calibrated node may recover, so an idle node stays eligible.
	// While that observation is in flight, avoid repeatedly preferring its old
	// slow estimate. Unknown nodes and the full capacity fallback are unchanged.
	if weightedTTFTCalibrated(b, cfg) && b.EffectiveInflight > 0 {
		return b.ConservativeTTFTMS <= cutoff
	}
	return true
}

func markPredictionGuardNearBest(candidates []ScoreBreakdown, uncertaintyMS float64) {
	best := math.Inf(1)
	for _, b := range candidates {
		if b.ConservativeTTFTMS > 0 && b.ConservativeTTFTMS < best {
			best = b.ConservativeTTFTMS
		}
	}
	if math.IsInf(best, 1) {
		return
	}
	for i := range candidates {
		if candidates[i].ConservativeTTFTMS > 0 && candidates[i].ConservativeTTFTMS-best <= uncertaintyMS {
			candidates[i].TTFTNearBest = true
			if candidates[i].PredictionGuardMode == PredictionGuardEnforce {
				candidates[i].PredictionGuardReason = "enforce_near_best_within_uncertainty"
			} else {
				candidates[i].PredictionGuardReason = "shadow_near_best_within_uncertainty"
			}
		}
	}
}

// applyConservativeTTFTBudgets makes the opt-in enforce mode use the
// conservative estimate in the existing service-curve TTFT budget and score.
// It does not add an admission gate or reject requests; the existing lease
// reservation and service-curve candidate ordering remain authoritative.
func applyConservativeTTFTBudgets(candidates []ScoreBreakdown) {
	for i := range candidates {
		b := &candidates[i]
		if b.SignalConfidence == ConfidenceInvalid || b.ConservativeTTFTMS <= 0 {
			continue
		}
		b.TTFTSlackMS = b.TTFTBudgetMS - b.ConservativeTTFTMS
		ttftOK := b.TTFTBudgetMS > 0 && b.ConservativeTTFTMS <= b.TTFTBudgetMS
		tpotOK := b.TPOTBudgetMS > 0 && b.PredictedTPOTMS > 0 && b.PredictedTPOTMS <= b.TPOTBudgetMS
		switch {
		case b.TTFTBudgetMS <= 0 || b.TPOTBudgetMS <= 0:
			b.ViolationReason = ViolationNone
		case !ttftOK && !tpotOK:
			b.ViolationReason = ViolationBothOver
		case !ttftOK:
			b.ViolationReason = ViolationTTFTOver
		case !tpotOK:
			b.ViolationReason = ViolationTPOTOver
		default:
			b.ViolationReason = ViolationNone
		}
		ttftRatio := math.Inf(1)
		if b.TTFTBudgetMS > 0 {
			ttftRatio = b.ConservativeTTFTMS / b.TTFTBudgetMS
		}
		tpotRatio := math.Inf(1)
		if b.TPOTBudgetMS > 0 && b.PredictedTPOTMS > 0 {
			tpotRatio = b.PredictedTPOTMS / b.TPOTBudgetMS
		}
		b.MaxSlackRatio = math.Max(ttftRatio, tpotRatio)
		if math.IsInf(b.MaxSlackRatio, 1) {
			b.MaxSlackRatio = costNoBudget
		}
		b.Cost = b.MaxSlackRatio
		b.CostUnit = "ratio"
	}
}

// pickCapacityWeightedPredictionGuardTie samples only a scheduler-approved tie
// set whose conservative TTFT values are inside the configured uncertainty
// window. Per-backend capacity must be valid for every member; otherwise the
// caller keeps the deterministic service-curve choice.
func (s *Scheduler) pickCapacityWeightedPredictionGuardTie(ties []ScoreBreakdown, uncertaintyMS float64) (ScoreBreakdown, bool) {
	if s == nil || len(ties) < 2 || uncertaintyMS < 0 {
		return ScoreBreakdown{}, false
	}
	bestTTFT := math.Inf(1)
	for _, candidate := range ties {
		if candidate.ConservativeTTFTMS <= 0 {
			return ScoreBreakdown{}, false
		}
		if candidate.ConservativeTTFTMS < bestTTFT {
			bestTTFT = candidate.ConservativeTTFTMS
		}
	}
	near := make([]ScoreBreakdown, 0, len(ties))
	total := 0.0
	for _, candidate := range ties {
		if candidate.ConservativeTTFTMS-bestTTFT <= uncertaintyMS {
			if !candidate.PredictionGuardCapacityValid || candidate.PredictionGuardCapacityTokensPS <= 0 {
				return ScoreBreakdown{}, false
			}
			near = append(near, candidate)
			total += candidate.PredictionGuardCapacityTokensPS
		}
	}
	if len(near) < 2 || total <= 0 || math.IsInf(total, 0) || math.IsNaN(total) {
		return ScoreBreakdown{}, false
	}
	s.rndMu.Lock()
	r := s.rnd.Float64() * total
	s.rndMu.Unlock()
	for _, candidate := range near {
		r -= candidate.PredictionGuardCapacityTokensPS
		if r < 0 {
			candidate.PredictionGuardReason = "capacity_share_within_ttft_uncertainty"
			candidate.TTFTNearBest = true
			return candidate, true
		}
	}
	chosen := near[len(near)-1]
	chosen.PredictionGuardReason = "capacity_share_within_ttft_uncertainty"
	chosen.TTFTNearBest = true
	return chosen, true
}
