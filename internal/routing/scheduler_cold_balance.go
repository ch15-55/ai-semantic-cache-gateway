package routing

import "maas-smart-gateway/internal/registry"

const coldDispatchWindowSize = 4096

type coldDispatchWindow struct {
	claims  int
	counts  map[string]int64
	pending map[string]int64
}

func (s *Scheduler) modelPickState(model string) *modelPickState {
	state, ok := s.prefillPicks.Load(model)
	if !ok {
		state, _ = s.prefillPicks.LoadOrStore(model, &modelPickState{})
	}
	return state.(*modelPickState)
}

func coldReplicaGroup(scores []ScoreBreakdown) bool {
	if len(scores) < 2 {
		return false
	}
	for i := range scores {
		row := &scores[i]
		if row.AffinityRaw > 0 || row.ContinuationSticky || row.PrefixQueuePreferred {
			return false
		}
	}
	return true
}

// Compare service cost independently of the load signals that respond to
// the dispatches themselves. Hard capacity and any explicit queue priority
// still form the eligible set before cold dispatch balancing.
func coldReplicaEligibility(best ScoreBreakdown, weights Weights, epsilon float64) func(*ScoreBreakdown) bool {
	sum := weights.Sum()
	steadyCost := func(row *ScoreBreakdown) float64 {
		if sum <= 0 {
			return row.Cost
		}
		transient := weights.Concurrency*row.ConcurrencyNorm + weights.Queue*row.QueueNorm + weights.EWMATTFT*row.TTFTNorm
		return row.Cost - transient/sum
	}
	baseline := steadyCost(&best)
	return func(row *ScoreBreakdown) bool {
		return steadyCost(row) <= baseline+epsilon
	}
}

// Charge a tentative dispatch while selecting among comparable cold replicas.
// Recent dispatches correct cumulative skew, and live load plus pending claims
// spreads concurrent picks before their local reservations have been published.
func (s *Scheduler) claimColdReplica(model string, scores []ScoreBreakdown, eligible func(*ScoreBreakdown) bool) (ScoreBreakdown, func(string)) {
	state := s.modelPickState(model)
	state.mu.Lock()
	window := state.coldDispatch
	if window == nil || window.claims == coldDispatchWindowSize {
		window = &coldDispatchWindow{counts: make(map[string]int64, len(scores)), pending: make(map[string]int64, len(scores))}
		state.coldDispatch = window
	}

	best := &scores[0]
	var bestActive int64
	for i := range scores {
		row := &scores[i]
		if i != 0 && !eligible(row) {
			continue
		}
		active := row.EffectiveInflight
		if s.reg != nil {
			active = s.effectiveInflight(registry.InstanceView{ID: row.InstanceID})
		}
		active += window.pending[row.InstanceID]
		weight, bestWeight := int64(max(1, row.endpointWeight)), int64(max(1, best.endpointWeight))
		ownLoad, bestLoad := active*bestWeight, bestActive*weight
		if i == 0 || ownLoad < bestLoad || (ownLoad == bestLoad &&
			window.counts[row.InstanceID]*bestWeight < window.counts[best.InstanceID]*weight) {
			best, bestActive = row, active
		}
	}
	picked := best.InstanceID
	window.claims++
	window.counts[picked]++
	window.pending[picked]++
	state.mu.Unlock()

	return *best, func(actual string) {
		state.mu.Lock()
		defer state.mu.Unlock()
		window.pending[picked]--
		if actual != picked {
			window.counts[picked]--
			if actual != "" {
				window.counts[actual]++
			}
		}
	}
}
