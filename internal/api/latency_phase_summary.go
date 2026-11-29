package api

import (
	"math"
	"sort"
)

// ttftTopPhases 是 TTFT 的**可加构成**。
//
// 它们的和 = TTFT 减去未观测的部分。关键约束：conn_wait / backend_queue /
// prefill **不在**这一层——它们是 upstream_headers 内部的子段，
// 与 upstream_headers 相加会把同一段时间算两遍。
var ttftTopPhases = []string{
	phaseGatewayAuth, phaseGatewayParse, phaseCacheExact, phaseCacheSemantic,
	phaseQueueWait, phaseDispatch, phaseRetry, phaseUpstreamHeader, phaseFirstToken,
}

// upstreamSubPhases 是 upstream_headers（派发 → 上游响应头）的内部构成。
//
// 时间关系：upstream_headers = 连接池等待 + 网络 + 上游排队 + 上游 prefill。
// 上游自报的排队与 prefill 只覆盖"上游收到请求之后"的那一段，
// 剩下的部分归到 upstream_other。
var upstreamSubPhases = []string{phaseConnWait, phaseBackendQueue, phasePrefill}

// phaseUpstreamOther 是 upstream_headers 里没有被上述子段解释掉的部分。
const phaseUpstreamOther = "upstream_other"

// tpotWindowPhases 是 TPOT 侧落在**同一个解码窗口内**的量。
//
// 它们不是可加的分解：batch_wait（间隙）与 prefill_interference（重叠）
// 都是解码窗口的**子集**，且彼此可能重叠。因此这里报的是
// "占解码窗口的比例"，两个数可以相加超过 100%。
var tpotWindowPhases = []string{phaseBatchWait, phasePrefillOverlap}

// summarizeTTFT 汇总 TTFT 口径。
//
// 构成是**可加的**：顶层段之和 = 已计入部分；覆盖率 = 已计入 / TTFT。
// upstream_headers 的内部构成单独列出，避免与顶层重复计入同一段时间。
func summarizeTTFT(samples []phaseSample, slowFraction float64) map[string]any {
	usable := make([]phaseSample, 0, len(samples))
	for _, s := range samples {
		if s.ttftValid {
			usable = append(usable, s)
		}
	}
	base := summarizeCommon(usable, slowFraction, func(s phaseSample) float64 { return s.ttftMS })

	topSums := map[string]float64{}
	subSums := map[string]float64{}
	var accounted, total float64
	for _, s := range base.slow {
		total += s.ttftMS
		for _, name := range ttftTopPhases {
			if v, ok := valueOf(s, name); ok {
				topSums[name] += v
				accounted += v
			}
		}
		for _, name := range upstreamSubPhases {
			if v, ok := valueOf(s, name); ok {
				subSums[name] += v
			}
		}
	}
	share := map[string]float64{}
	for _, name := range ttftTopPhases {
		if accounted > 0 {
			share[name] = topSums[name] / accounted
		}
	}

	// upstream_headers 的内部构成：没被解释掉的部分显式列为 upstream_other。
	upstreamTotal := topSums[phaseUpstreamHeader]
	breakdown := map[string]float64{}
	explained := 0.0
	for _, name := range upstreamSubPhases {
		breakdown[name] = subSums[name]
		explained += subSums[name]
	}
	if upstreamTotal > explained {
		breakdown[phaseUpstreamOther] = upstreamTotal - explained
	}
	breakdownShare := map[string]float64{}
	if upstreamTotal > 0 {
		for name, value := range breakdown {
			breakdownShare[name] = value / upstreamTotal
		}
	}

	slow := map[string]any{
		"count":                 len(base.slow),
		"phase_share":           share,
		"phase_mean_ms":         phaseMeans(base.slow, ttftTopPhases),
		"accounted_ms":          accounted,
		"total_ms":              total,
		"coverage_ratio":        coverage(accounted, total),
		"by_instance":           base.byInstance,
		"upstream_breakdown":    breakdownShare,
		"upstream_breakdown_ms": breakdown,
		"straggler_ratio_p50":   base.stragglerP50,
		"straggler_ratio_p90":   base.stragglerP90,
		"straggler_ratio_p99":   base.stragglerP99,
	}
	base.out["slow_tail"] = slow
	return base.out
}

// summarizeTPOT 汇总 TPOT 口径。
//
// 解码窗口是整体；batch_wait 与 prefill_interference 是窗口内部的量，
// 报"占窗口的比例"，不做可加分解。
func summarizeTPOT(samples []phaseSample, slowFraction float64) map[string]any {
	usable := make([]phaseSample, 0, len(samples))
	for _, s := range samples {
		if s.tpotValid {
			usable = append(usable, s)
		}
	}
	base := summarizeCommon(usable, slowFraction, func(s phaseSample) float64 { return s.tpotMS })

	windowSums := map[string]float64{}
	var total float64
	for _, s := range base.slow {
		total += s.tpotMS
		for _, name := range tpotWindowPhases {
			if v, ok := valueOf(s, name); ok {
				windowSums[name] += v
			}
		}
	}
	share := map[string]float64{}
	for _, name := range tpotWindowPhases {
		if total > 0 {
			share[name] = windowSums[name] / total
		}
	}
	base.out["slow_tail"] = map[string]any{
		"count":               len(base.slow),
		"window_share":        share,
		"window_mean_ms":      phaseMeans(base.slow, tpotWindowPhases),
		"total_ms":            total,
		"by_instance":         base.byInstance,
		"straggler_ratio_p50": base.stragglerP50,
		"straggler_ratio_p90": base.stragglerP90,
		"straggler_ratio_p99": base.stragglerP99,
	}
	return base.out
}

// commonSummary 是两个口径共用的骨架：分位数、慢尾集合、实例集中度、拖尾倍率。
type commonSummary struct {
	out          map[string]any
	slow         []phaseSample
	byInstance   map[string]int
	stragglerP50 float64
	stragglerP90 float64
	stragglerP99 float64
}

func summarizeCommon(samples []phaseSample, slowFraction float64, valueOf func(phaseSample) float64) commonSummary {
	result := commonSummary{out: map[string]any{}}
	if len(samples) == 0 {
		result.out["observed"] = 0
		return result
	}
	sorted := make([]phaseSample, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return valueOf(sorted[i]) < valueOf(sorted[j]) })

	values := make([]float64, 0, len(sorted))
	for _, s := range sorted {
		values = append(values, valueOf(s))
	}
	slowN := int(float64(len(sorted))*slowFraction + 0.999999)
	if slowN < 1 {
		slowN = 1
	}
	if slowN > len(sorted) {
		slowN = len(sorted)
	}
	result.slow = sorted[len(sorted)-slowN:]

	byInstance := map[string]int{}
	stragglers := make([]float64, 0, len(result.slow))
	for _, s := range result.slow {
		id := s.instance
		if id == "" {
			id = "unassigned"
		}
		byInstance[id]++
		if s.stragglerValid {
			stragglers = append(stragglers, s.stragglerRatio)
		}
	}
	sort.Float64s(stragglers)
	result.byInstance = byInstance
	if len(stragglers) > 0 {
		result.stragglerP50 = percentile(stragglers, 0.50)
		result.stragglerP90 = percentile(stragglers, 0.90)
		result.stragglerP99 = percentile(stragglers, 0.99)
	}

	result.out["observed"] = len(sorted)
	result.out["p50_ms"] = percentile(values, 0.50)
	result.out["p90_ms"] = percentile(values, 0.90)
	result.out["p99_ms"] = percentile(values, 0.99)
	result.out["max_ms"] = percentile(values, 1.0)
	return result
}

func valueOf(sample phaseSample, name string) (float64, bool) {
	for _, v := range sample.values {
		if v.name == name && v.observed {
			return v.ms, true
		}
	}
	return 0, false
}

func phaseMeans(slow []phaseSample, names []string) map[string]float64 {
	out := map[string]float64{}
	if len(slow) == 0 {
		return out
	}
	sums := map[string]float64{}
	for _, s := range slow {
		for _, name := range names {
			if v, ok := valueOf(s, name); ok {
				sums[name] += v
			}
		}
	}
	for _, name := range names {
		out[name] = sums[name] / float64(len(slow))
	}
	return out
}

func coverage(accounted, total float64) float64 {
	if total <= 0 {
		return 0
	}
	return accounted / total
}

// percentile 返回已排序切片的分位数。
//
// 用最近秩法（nearest-rank）而不是线性插值：分位数在这里的用途是
// "最慢的那批请求，这一段占了多少"，不需要插值带来的小数。
// 空切片返回 0，调用方负责区分"没有样本"与"样本为 0"。
func percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
