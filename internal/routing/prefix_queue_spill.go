package routing

import (
	"math"
	"sort"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

const (
	prefixWarmSkew            = 2
	prefixSkewStart           = 3
	prefixSkewFull            = 10
	defaultPrefixEarlyWarmMax = 8 * 1024
)

type prefixWarmup struct {
	instance         string
	capacityFallback bool
	finished         atomic.Bool
}

type prefixSpillPlan struct {
	primary           string
	warming           string
	holdCold          bool
	allowIdleFallback bool
	hasWarmReplica    bool
	hasAvailableWarm  bool
	warmLimitReached  bool
	pressured         bool
}

// Only an observed warm node joins the spill pool. A new cold destination
// receives one reservation, which is held until it is observed or finishes.
func rankPrefixQueueSpill(ctx scoreContext, state *modelPickState, scores []ScoreBreakdown, affinityWeight float64, decision *Decision) prefixSpillPlan {
	cfg := ctx.Config
	soft, spill := cfg.affinityQueueThresholds(0)
	if !spill.StickySecondary || ctx.AffinityKey == "" || ctx.pressureAffinity == nil ||
		ctx.promptTokens < spill.MinReusedTokens || affinityWeight <= 0 || soft <= 0 || spill.MaxInflight <= soft {
		return prefixSpillPlan{}
	}
	warm := make([]string, 0, min(len(scores), max(2, cfg.PrefixMaxReplicas)))
	decision.PrefixHotReplicas = warm
	if len(scores) == 0 || state == nil {
		return prefixSpillPlan{}
	}
	key := ctx.AffinityKey
	home := state.coldHomes.owners[key]
	var primary, lightest *ScoreBreakdown
	minInflight := scores[0].EffectiveInflight
	for i := range scores {
		row := &scores[i]
		minInflight = min(minInflight, row.EffectiveInflight)
		row.prefixObserved = ctx.ColdPrefixObserved && row.AffinityRaw*float64(ctx.promptTokens) >= float64(spill.MinReusedTokens)
		if !row.prefixObserved {
			if !ctx.ColdPrefixObserved && row.InstanceID == ctx.ColdPrefixHome {
				primary = row
			}
			continue
		}
		warm = append(warm, row.InstanceID)
		if primary == nil || preferWarmReplica(row, primary, home) {
			primary = row
		}
		if lightest == nil || preferWarmHeadroom(row, lightest) {
			lightest = row
		}
	}
	warm = append(warm, ctx.filteredWarmReplicas...)
	sort.Strings(warm)
	decision.PrefixHotReplicas = warm

	pending := state.warmups[key]
	if pending != nil {
		at := sort.SearchStrings(warm, pending.instance)
		if pending.finished.Load() || (at < len(warm) && warm[at] == pending.instance) {
			delete(state.warmups, key)
			pending = nil
		}
	}
	maxWarm := max(2, cfg.PrefixMaxReplicas)
	plan := prefixSpillPlan{
		holdCold:          pending != nil,
		hasWarmReplica:    len(warm) > 0,
		hasAvailableWarm:  lightest != nil,
		warmLimitReached:  len(warm) >= maxWarm,
		allowIdleFallback: len(warm) < maxWarm,
	}
	if pending != nil && pending.capacityFallback {
		for _, row := range scores {
			if row.InstanceID == pending.instance {
				// A live emergency warmup already covers this capacity loss.
				plan.allowIdleFallback = false
				break
			}
		}
	}
	if primary == nil {
		return plan
	}
	plan.primary = primary.InstanceID
	if home != primary.InstanceID {
		state.coldHomes.set(key, primary.InstanceID)
	}

	pressure := prefixSpillPressure(*primary, minInflight, decision.ClusterMedianTTFTMS, spill.MaxWaiting)
	balanced := minInflight >= soft-prefixSkewStart && primary.EffectiveInflight-minInflight < prefixSkewStart && !prefixQueueMeasured(primary)
	if balanced {
		pressure = 0
	}
	primary.Cost += affinityWeight * primary.AffinityNorm * pressure
	primary.AffinityNorm *= 1 - pressure

	pick := primary
	if lightest != nil && !balanced && (pressure > 0 || primary.EffectiveInflight-lightest.EffectiveInflight >= prefixWarmSkew) {
		pick = lightest
	}
	allPressed := lightest != nil && !balanced
	reused := primary.AffinityRaw * float64(ctx.promptTokens)
	// A very long prefix ties up prefill for longer during a cold copy.
	// Require stronger pressure before copying it, or expanding beyond three
	// established replicas. Use the scheduler's upper input bucket boundary.
	earlyWarmMax := cfg.PrefixEarlyWarmMax
	if earlyWarmMax <= 0 {
		earlyWarmMax = defaultPrefixEarlyWarmMax
	}
	expansionSkew := int64(prefixWarmSkew)
	if reused < 4096 || reused > float64(earlyWarmMax) || len(warm) >= 3 {
		expansionSkew = prefixSkewFull
	}
	for i := range scores {
		row := &scores[i]
		if row.prefixObserved && !prefixQueueMeasured(row) && row.EffectiveInflight-minInflight < expansionSkew {
			allPressed = false
		}
	}
	if pending == nil && allPressed && !plan.warmLimitReached && reused >= 4*float64(spill.MinReusedTokens) && state.hasWarmupCapacity() {
		// Use the configured spill headroom as a relative load gap. A
		// small absolute difference at high occupancy offers little help
		// after paying for a cold KV copy.
		slotMargin := float64(spill.MaxInflight-soft) / float64(spill.MaxInflight)
		coldGap := max(int64(prefixWarmSkew), int64(math.Ceil(float64(minInflight)*slotMargin)))
		var chosen *ScoreBreakdown
		var bestHash uint64
		for i := range scores {
			row := &scores[i]
			if row.prefixObserved || prefixQueueMeasured(row) ||
				lightest.EffectiveInflight-row.EffectiveInflight < coldGap {
				continue
			}
			hash := xxhash.Sum64String(key + "\x00" + row.InstanceID)
			if chosen == nil || hash > bestHash || (hash == bestHash && row.InstanceID < chosen.InstanceID) {
				chosen, bestHash = row, hash
			}
		}
		if chosen != nil {
			pick = chosen
			plan.warming, plan.holdCold = chosen.InstanceID, true
		}
	}
	for i := range scores {
		row := &scores[i]
		viable := row.KVEvictionGate == 0 || row.KVEvictionGate >= .5
		row.PrefixQueuePreferred = row == pick && viable
		row.PrefixQueueFallback = row != pick && row.prefixObserved && viable
	}
	plan.pressured = pressure > 0 || pick != primary
	return plan
}

// Claim a pending cold copy before any synchronous admission RPC. Recheck
// because the plan can race with another request ranking this same prefix.
func (state *modelPickState) claimWarmup(key, instance string, idleFallback, noAvailableWarm bool) *prefixWarmup {
	state.mu.Lock()
	defer state.mu.Unlock()
	if pending := state.warmups[key]; pending != nil && !pending.finished.Load() &&
		(!idleFallback || pending.capacityFallback || pending.instance == instance) {
		return nil
	}
	if !state.hasWarmupCapacity() {
		return nil
	}
	if state.warmups == nil {
		state.warmups = make(map[string]*prefixWarmup)
	}
	warmup := &prefixWarmup{instance: instance, capacityFallback: idleFallback || noAvailableWarm}
	state.warmups[key] = warmup
	return warmup
}

func (state *modelPickState) hasWarmupCapacity() bool {
	if len(state.warmups) >= maxColdPrefixHomes {
		for key, request := range state.warmups {
			if request.finished.Load() {
				delete(state.warmups, key)
			}
		}
	}
	return len(state.warmups) < maxColdPrefixHomes
}

func preferWarmReplica(row, primary *ScoreBreakdown, home string) bool {
	if row.KVEvictionGate != primary.KVEvictionGate {
		return row.residentAffinity() > primary.residentAffinity()
	}
	return row.InstanceID == home || (primary.InstanceID != home && row.AffinityRaw > primary.AffinityRaw)
}

func preferWarmHeadroom(row, lightest *ScoreBreakdown) bool {
	shaky := row.KVEvictionGate > 0 && row.KVEvictionGate < .5
	otherShaky := lightest.KVEvictionGate > 0 && lightest.KVEvictionGate < .5
	if shaky != otherShaky {
		return !shaky
	}
	return prefixLessLoaded(row, lightest)
}

func (b *ScoreBreakdown) residentAffinity() float64 {
	if b.KVEvictionGate > 0 {
		return b.AffinityRaw * b.KVEvictionGate
	}
	return b.AffinityRaw
}

func prefixLessLoaded(left, right *ScoreBreakdown) bool {
	if left.EffectiveInflight != right.EffectiveInflight {
		return left.EffectiveInflight < right.EffectiveInflight
	}
	if left.RawQueue != right.RawQueue {
		return left.RawQueue < right.RawQueue
	}
	return left.PrefillInflight < right.PrefillInflight ||
		(left.PrefillInflight == right.PrefillInflight && left.Cost < right.Cost)
}

func prefixQueueMeasured(row *ScoreBreakdown) bool {
	return row.BackendQueueRank == 2 && row.RawQueue > 0
}

func prefixSpillPressure(row ScoreBreakdown, clusterMinimum int64, medianTTFT float64, waitingLimit int64) float64 {
	pressure := clamp01(float64(row.EffectiveInflight-clusterMinimum-prefixSkewStart) / (prefixSkewFull - prefixSkewStart))
	if prefixQueueMeasured(&row) {
		pressure = max(pressure, clamp01(float64(row.RawQueue)/float64(max(int64(1), waitingLimit))))
	}
	if medianTTFT > 0 && !row.TTFTStale && row.EffectiveInflight >= prefixSkewStart {
		pressure = max(pressure, clamp01((row.RawTTFTMS/medianTTFT-1.25)/0.75))
	}
	return pressure
}
