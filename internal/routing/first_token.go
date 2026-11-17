// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 可选的首字延迟优先排序；复用现有硬过滤、原子准入及容量释放队列。
// 允许修改: internal/routing/。
// 禁止修改: 不读Mock参数，不迁移已派发请求，不绕过容量预算。
// 接口文档: docs/interfaces/routing.md
// ---

package routing

import (
	"maas-smart-gateway/internal/registry"
	"math"
	"time"
)

// firstTokenCost uses observed latency, including observed queueing. It is not
// a prediction of an unobserved future completion. Unknown values never mean zero.
func firstTokenCost(observed, median, fallback float64) float64 {
	for _, value := range []float64{observed, median, fallback} {
		if value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0) {
			return value
		}
	}
	return math.MaxFloat64
}

// Normalize observed total TTFT to the current input using separately measured
// prefill, never by pretending total TTFT itself is a prefill observation.
func inputFirstTokenCost(v registry.InstanceView, observed float64, tokens int) float64 {
	sig := v.Signals
	if tokens <= 0 || sig.PrefillSamples == 0 || sig.EWMAPrefillMS <= 0 || sig.EWMAPrefillMSPerToken <= 0 ||
		(!sig.LastPrefillSampleAt.IsZero() && time.Since(sig.LastPrefillSampleAt) > stalenessFull) {
		return observed
	}
	cost := math.Max(0, observed-sig.EWMAPrefillMS) + sig.EWMAPrefillMSPerToken*float64(tokens)
	if math.IsNaN(cost) || math.IsInf(cost, 0) || cost <= 0 {
		return observed
	}
	return cost
}

func applyInputFirstTokenCost(b *ScoreBreakdown, v registry.InstanceView, tokens int, cfg Config) {
	if cfg.Strategy != StrategyFirstToken || !cfg.InputIsolation.Enabled {
		return
	}
	b.Cost = inputFirstTokenCost(v, b.Cost, tokens)
	b.PredictedTTFTMS = b.Cost
}

// firstTokenPreferred only balances load inside the best latency band. A lower
// concurrency cannot promote a materially slower candidate above that band.
// Pick still rechecks all budgets atomically and tries the remaining candidates
// if the preferred node filled after the scoring snapshot.
func firstTokenPreferred(sorted []ScoreBreakdown, epsilon float64) ScoreBreakdown {
	best := sorted[0]
	limit := best.Cost + epsilon
	for _, candidate := range sorted[1:] {
		if candidate.Cost > limit {
			break
		}
		// An imputed latency is not evidence that an unknown peer is equally
		// fast. Its first sample is obtained through the bounded probe below.
		if (!best.TTFTSignalValid && candidate.TTFTSignalValid) ||
			(candidate.TTFTSignalValid == best.TTFTSignalValid && candidate.EffectiveInflight < best.EffectiveInflight) {
			best = candidate
		}
	}
	return best
}

// Probe idle unknown nodes before their imputed latency attracts normal traffic.
// Previously observed nodes are probed only when stale and outside the best band.
// Pick caps this particular reservation at one, including concurrent selectors.
// A stale slow estimate cannot attract a burst merely by decaying to the median.
func firstTokenProbe(sorted []ScoreBreakdown, epsilon float64) (ScoreBreakdown, bool) {
	limit := sorted[0].Cost + epsilon
	var oldest ScoreBreakdown
	found := false
	for _, candidate := range sorted {
		if candidate.EffectiveInflight != 0 {
			continue
		}
		if !candidate.TTFTSignalValid {
			return candidate, true
		}
		if candidate.Cost <= limit ||
			candidate.TTFTSignalAgeMS < float64(stalenessFull/time.Millisecond) {
			continue
		}
		if !found || candidate.TTFTSignalAgeMS > oldest.TTFTSignalAgeMS {
			oldest, found = candidate, true
		}
	}
	return oldest, found
}
