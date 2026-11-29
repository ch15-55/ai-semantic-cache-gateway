// 模块边界声明
// 职责 拐点估计、可信度与放大因子。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"sort"
	"time"
)

// estimateKnee 在线估计该实例的拐点并发与放大斜率。
//
// # 判据
//
// 把窗口样本按"观测到的解码流数"归档，每档只保留**该档最低的 TPOT**
// （同一并发下最好的一次观测，噪声不会让拐点提前）：
//
//	minTPOT = 各档最低 TPOT 的最小值
//	拐点    = 从低到高扫描，**第一个** TPOT > minTPOT × (1 + tolerance)
//	          的档位之前的那个档位
//
// 取"第一个越界档位之前"而不是"最后一个未越界档位"：非单调噪声下后者会
// 让拐点跳到很后面（中间某个高并发档偶然测到一个低值），从而把放大
// 整段忽略掉——那正是"明明已经越了拐点，预测值却还在按低负载算"。
//
// 斜率 = 越界各档 `(bestTPOT_c / minTPOT − 1) / (c − knee)` 的中位数。
// 用中位数而不是最小二乘：样本少、又天然带噪，中位数对单个离群点免疫。
//
// # 容差与"单步放大比例"的关系（必须一起读）
//
// 判据是"相对最低观测上浮**超过** tolerance"，因此容差决定了能分辨多大的
// 单步放大：本机 Mock 每多一条流约放大 8%，若容差取默认的 0.10，则第一条
// 越界流那一档（1.08 倍）**判不出越界**，拐点估计整体滞后一档 ⇒ 放大被
// 低估，而"低估放大"是危险方向（预测值偏乐观 → 正好把流量灌进已经越了
// 拐点的实例）。**容差必须小于期望分辨的单步放大比例**：接 8%/条的后端
// 应配 0.05。这条关系写进契约而不是留在代码里，因为它是一个**可调参数
// 与后端特性之间的耦合**，调错时症状是"拐点看起来比实际晚一档"。
//
// **样本不足时返回估计失败**（kneeEstimated=false），由调用方用配置的
// 兜底拐点与兜底斜率——绝不用 0 或 1 顶替（那会让"还不了解这台实例"
// 看起来"它没有拐点、怎么压都不会慢"）。
func estimateKnee(st *serviceCellState, now time.Time, ttl time.Duration, cfg ServiceCurveConfig) (knee float64, slope float64, estimated bool, baseTPOTMS float64) {
	if cfg.DecodeExposureTraining {
		return estimateExposureKnee(st, now, ttl)
	}
	best := map[int]float64{}
	for i := 0; i < st.count; i++ {
		s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
		if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
			continue
		}
		if s.tpotMS <= 0 {
			continue
		}
		conc := int(math.Round(s.streams))
		if cfg.DecodeExposureTraining {
			var ok bool
			conc, ok = s.decodeExposure.DecodeLoadP95()
			if !ok {
				continue
			}
		}
		if conc < 1 {
			conc = 1
		}
		if cur, ok := best[conc]; !ok || s.tpotMS < cur {
			best[conc] = s.tpotMS
		}
	}
	if len(best) < 2 {
		// 只有一个并发档位：**无法**回答"过没过拐点"，但**可以**给出基准
		// 速率（那一档上的最好观测就是它在低负载下的服务速率）。
		// 这是刻意的区分：曲线要能工作，拐点估计可以等到有第二个档位。
		one := 0.0
		for _, v := range best {
			one = v
		}
		return 0, 0, false, one
	}
	levels := make([]int, 0, len(best))
	for c := range best {
		levels = append(levels, c)
	}
	sort.Ints(levels)

	minTPOT := math.Inf(1)
	for _, c := range levels {
		if best[c] < minTPOT {
			minTPOT = best[c]
		}
	}
	if !(minTPOT > 0) || math.IsInf(minTPOT, 0) {
		return 0, 0, false, 0
	}

	tol := cfg.KneeTolerance
	if tol <= 0 {
		tol = DefaultServiceCurveKneeTolerance
	}
	knee = float64(levels[0])
	crossed := make([]int, 0, len(levels))
	hit := false
	for _, c := range levels {
		if best[c] > minTPOT*(1+tol) {
			hit = true
			crossed = append(crossed, c)
			continue
		}
		if !hit {
			knee = float64(c)
		}
	}
	if !hit {
		// 整个窗口里都没有越过容差：拐点在观测范围之上，取最高档。
		// 这是**有依据的估计**（"至少到这一档还没有明显放大"），
		// 与"样本不足"是两件事。
		return float64(levels[len(levels)-1]), 0, true, minTPOT
	}
	if len(crossed) == 0 {
		crossed = append(crossed, levels[len(levels)-1])
	}
	slopes := make([]float64, 0, len(crossed))
	for _, c := range crossed {
		if float64(c) <= knee {
			continue
		}
		slopes = append(slopes, (best[c]/minTPOT-1)/(float64(c)-knee))
	}
	slope = 0.0
	if len(slopes) > 0 {
		slope = medianOf(slopes)
	}
	// 基准速率 = **拐点以内**观测到的最好一次 TPOT。
	//
	// 用"拐点以内"而不是"整个窗口的最小值"：越界样本偶然测到一个低值
	// （上游抖动、请求特别短）会把基准压到不真实的水平，随后乘放大系数
	// 会得到偏乐观的预测——方向危险。窗口里没有拐点以内的样本时
	// （样本从高并发开始）退回全局最小值，并如实由调用方按 medium 置信度处理。
	base := math.Inf(1)
	for _, c := range levels {
		if float64(c) <= knee && best[c] < base {
			base = best[c]
		}
	}
	if math.IsInf(base, 0) {
		base = minTPOT
	}
	return knee, slope, true, base
}

// estimateExposureKnee fits each request's TPOT against its complete
// duration-weighted decode-load distribution. A scalar P95 would pair a
// whole-request TPOT with only the tail of its load trajectory.
func estimateExposureKnee(st *serviceCellState, now time.Time, ttl time.Duration) (float64, float64, bool, float64) {
	type point struct {
		tpot, mean float64
		bins       [decodeExposureBuckets]uint32
		duration   uint64
	}
	points := make([]point, 0, st.count)
	var globalBase float64
	for i := 0; i < st.count; i++ {
		s := st.ring[(st.head-st.count+i+len(st.ring))%len(st.ring)]
		if (!s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl) || s.tpotMS <= 0 || s.decodeExposure.DurationMS == 0 || s.decodeExposure.AllValidMS*5 < s.decodeExposure.DurationMS*4 {
			continue
		}
		p := point{tpot: s.tpotMS, bins: s.decodeExposure.AllInflightMS, duration: s.decodeExposure.AllValidMS}
		for n, ms := range p.bins {
			p.mean += float64(n) * float64(ms)
		}
		p.mean /= float64(p.duration)
		points = append(points, p)
		if globalBase == 0 || p.tpot < globalBase {
			globalBase = p.tpot
		}
	}
	if len(points) < 2 {
		return 0, 0, false, globalBase
	}
	bestErr := math.Inf(1)
	bestKnee, bestSlope, bestBase := 0.0, 0.0, globalBase
	for candidate := 1; candidate < decodeExposureBuckets-1; candidate++ {
		base := math.Inf(1)
		for _, p := range points {
			var atOrBelow uint64
			for n := 0; n <= candidate; n++ {
				atOrBelow += uint64(p.bins[n])
			}
			if atOrBelow*20 >= p.duration*19 && p.tpot < base {
				base = p.tpot
			}
		}
		if math.IsInf(base, 0) || base <= 0 {
			continue
		}
		xs, ys := make([]float64, 0, len(points)), make([]float64, 0, len(points))
		for _, p := range points {
			var excess float64
			for n, ms := range p.bins {
				if n > candidate {
					excess += float64(n-candidate) * float64(ms)
				}
			}
			x := excess / float64(p.duration)
			xs = append(xs, x)
			ys = append(ys, p.tpot/base-1)
		}
		ratios := make([]float64, 0, len(xs))
		for i, x := range xs {
			if x > 0 && ys[i] > 0 {
				ratios = append(ratios, ys[i]/x)
			}
		}
		if len(ratios) == 0 {
			continue
		}
		candidateSlope := medianOf(ratios)
		if candidateSlope < 0 || math.IsNaN(candidateSlope) || math.IsInf(candidateSlope, 0) {
			continue
		}
		residuals := make([]float64, len(xs))
		for i := range xs {
			residuals[i] = math.Abs(ys[i] - candidateSlope*xs[i])
		}
		err := medianOf(residuals)
		if err < bestErr {
			bestErr, bestKnee, bestSlope, bestBase = err, float64(candidate), candidateSlope, base
		}
	}
	if bestKnee == 0 {
		return 0, 0, false, globalBase
	}
	return bestKnee, bestSlope, true, bestBase
}

// confidenceOf 依据窗口样本数与口径给出置信度（取值见 §4 冻结枚举）。
func confidenceOf(agg serviceCellAgg, cfg ServiceCurveConfig) string {
	minSamples := cfg.MinSamples
	if minSamples <= 0 {
		minSamples = DefaultServiceCurveMinSamples
	}
	if agg.samples <= 0 || agg.tpotSamples <= 0 {
		// 无样本 ⇒ invalid。**不允许**用 0 顶替，也不允许把"不知道"
		// 当成"很快"（那会把流量灌进一个我们完全不了解的实例）。
		return ConfidenceInvalid
	}
	if agg.samples < minSamples || agg.tpotSamples < minSamples {
		// 样本不足 ⇒ low。规则要求**不做负面推断**：它照常参与比较。
		return ConfidenceLow
	}
	return ConfidenceHigh
}

// amplificationAt 计算"当前流数相对拐点的放大系数"。
//
// 只描述**流量**这一维（流数超出拐点多少）；Token 工作量那一维在
// serviceCurve 里用同一个斜率单独算，两者取较大者而不是相乘——
// 它们描述的是同一件事的两种测量，相乘等于把同一份负载计两次
// （与 decode_queue / queue 同源那条约定的理由相同）。
func amplificationAt(streams, knee, slope float64, cfg ServiceCurveConfig) float64 {
	maxAmp := cfg.MaxAmplification
	if maxAmp < 1 {
		maxAmp = DefaultServiceCurveMaxAmplification
	}
	if knee <= 0 {
		knee = DefaultServiceCurveKneeFallbackStreams
	}
	excess := streams - knee
	if excess <= 0 {
		return 1.0
	}
	amp := 1.0 + slope*excess
	if amp > maxAmp {
		amp = maxAmp
	}
	if amp < 1 {
		amp = 1
	}
	return amp
}
