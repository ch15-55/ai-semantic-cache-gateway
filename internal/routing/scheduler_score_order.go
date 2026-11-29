// 模块边界声明
// 职责 候选成本排序和加权打散。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"sort"
	"time"
)

// explorationWindow 是探索奖励达到满额所需的时间。
const explorationWindow = 15 * time.Second

// setETACosts imputes missing ETA from the candidate median. With no
// observations, the rows retain their weighted cost.
func setETACosts(scored []ScoreBreakdown, etaValid map[string]bool) bool {
	valid := make([]float64, 0, len(scored))
	for i := range scored {
		if etaValid[scored[i].InstanceID] {
			valid = append(valid, scored[i].EtaMS)
		}
	}
	if len(valid) == 0 {
		return false
	}
	imputed := medianOf(valid)
	for i := range scored {
		row := &scored[i]
		if !etaValid[row.InstanceID] {
			row.EtaMS = imputed
			row.EtaImputed = true
			row.EtaSource = "none"
		}
		row.Cost = row.EtaMS
		row.CostUnit = "ms"
	}
	return true
}

// pickRandomAmongTies 在分差极小的候选集合中按"更优者权重更大"做随机抽取。
//
// Cost defines the tie set. Configured endpoint weights bias the lottery
// within that set without admitting a higher-cost or gated endpoint.
func (s *Scheduler) pickRandomAmongTies(scored []ScoreBreakdown, bestCost, epsilon float64) ScoreBreakdown {
	return s.pickRandomAmongTiesGuarded(scored, bestCost, epsilon, PredictionGuardConfig{})
}

func (s *Scheduler) pickRandomAmongTiesGuarded(scored []ScoreBreakdown, bestCost, epsilon float64, guard PredictionGuardConfig) ScoreBreakdown {
	originalEpsilon := epsilon
	cutoff := math.Inf(1)
	if guard.Enabled {
		guard = normalizePredictionGuardConfig(guard)
		epsilon = weightedTTFTTieEpsilon(scored, bestCost, epsilon, guard)
		cutoff = weightedTTFTTieCutoff(scored, bestCost, epsilon, guard)
		if guard.Mode == PredictionGuardEnforce && math.IsInf(cutoff, 1) {
			epsilon = originalEpsilon
		}
	}
	poolBest, poolEpsilon := bestCost, epsilon
	if guard.Enabled && guard.Mode == PredictionGuardEnforce && !math.IsInf(cutoff, 1) {
		// Cost relaxation admits faster nodes; it does not widen the lottery.
		// Keep the original cost priority inside the guarded candidate pool.
		bestEligible := math.Inf(1)
		for i := range scored {
			if scored[i].Cost-poolBest <= poolEpsilon && weightedTTFTEligible(&scored[i], guard, cutoff) {
				bestEligible = math.Min(bestEligible, scored[i].Cost)
			}
		}
		if !math.IsInf(bestEligible, 1) {
			bestCost, epsilon = bestEligible, originalEpsilon
		}
	}
	// 只记下标。ScoreBreakdown 很大，按值再拷一份 ties 会在每次决策上复制整行。
	// 抽签用的仍是 Cost 与原来的随机权重，选中的还是 scored 里的同一行。
	n := 0
	only := 0
	totalW := 0.0
	for i := range scored {
		if scored[i].Cost-poolBest <= poolEpsilon && scored[i].Cost-bestCost <= epsilon && (!guard.Enabled || weightedTTFTEligible(&scored[i], guard, cutoff)) {
			n++
			only = i
			totalW += ((epsilon - (scored[i].Cost - bestCost)) + 1e-9) * float64(max(1, scored[i].endpointWeight))
		}
	}
	if n == 0 {
		return scored[0]
	}
	if n == 1 {
		return scored[only]
	}

	// 权重与"成本优势"成正比：成本越接近最优，权重越大，但不再是最低分必胜。
	// 这样既保持了偏好，又避免了确定性选择——若每次都选最低分，
	// 两个几乎等价的节点之间会形成固定偏好，负载均衡随之失效。
	s.rndMu.Lock()
	r := s.rnd.Float64() * totalW
	s.rndMu.Unlock()

	acc := 0.0
	for i := range scored {
		if scored[i].Cost-poolBest <= poolEpsilon && scored[i].Cost-bestCost <= epsilon && (!guard.Enabled || weightedTTFTEligible(&scored[i], guard, cutoff)) {
			// Recompute the same weights in the same order, without allocating
			// per-request index and weight slices. The RNG draw is unchanged.
			acc += ((epsilon - (scored[i].Cost - bestCost)) + 1e-9) * float64(max(1, scored[i].endpointWeight))
			if r <= acc {
				return scored[i]
			}
		}
	}
	return scored[only]
}

// Sort compact indices first, then move each large diagnostic row once per
// permutation cycle. Stable equal-cost order and all evidence stay intact.
func stableSortScores(scored []ScoreBreakdown) {
	if len(scored) < 2 {
		return
	}
	order := make([]int, len(scored))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		left, right := &scored[order[i]], &scored[order[j]]
		if left.ContinuationSticky != right.ContinuationSticky {
			return left.ContinuationSticky
		}
		if left.PrefixQueuePreferred != right.PrefixQueuePreferred {
			return left.PrefixQueuePreferred
		}
		if left.PrefixQueueFallback != right.PrefixQueueFallback {
			return left.PrefixQueueFallback
		}
		if left.BackendQueueRank != right.BackendQueueRank {
			return left.BackendQueueRank < right.BackendQueueRank
		}
		return left.Cost < right.Cost
	})
	for i := range order {
		if order[i] == i {
			continue
		}
		saved := scored[i]
		j := i
		for order[j] != i {
			next := order[j]
			scored[j] = scored[next]
			order[j] = j
			j = next
		}
		scored[j] = saved
		order[j] = j
	}
}
