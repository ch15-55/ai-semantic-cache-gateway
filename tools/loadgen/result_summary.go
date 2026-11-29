// 模块边界声明
// 职责 延迟、吞吐和缓存结果统计。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

// computeSemantics 按逐请求标记算出语义缓存的正确性四象限。
//
// 为什么把它放在 loadgen 里而不是留给分析脚本：
//
//	判定需要的两样东西——`expected_l3_hit`（期望）与 `X-Cache-Layer`（实测）
//	——只有压测器在请求现场同时拿得到。放在这里算，报告里的每个数字
//	仍然可以由 CSV 逐行复算（同样的判据，同样的列）。
//
// 指纹一致性怎么判（重要，避免过度声称）：
//
//	一条命中行返回的答案，若其指纹出现在**该意图真实生成过**的响应集合里，
//	就认为答案一致；若不在，它必然来自别的意图 —— 那是「命中后答案不一致」。
//	该意图一次真实响应都没有（例如首条就命中）时记"无法核对"，
//	不硬判成不一致。
func computeSemantics(samples []Sample) SemanticStat {
	st := SemanticStat{ByRewriteKind: map[string]KindStat{}}

	// 按轨迹序（非轨迹模式退化为样本序号）还原真实发生顺序：
	// "哪一条先生成了答案"只在这个顺序下才有意义。
	ordered := make([]Sample, len(samples))
	copy(ordered, samples)
	sort.SliceStable(ordered, func(a, b int) bool {
		if ordered[a].TraceIndex != ordered[b].TraceIndex {
			return ordered[a].TraceIndex < ordered[b].TraceIndex
		}
		return ordered[a].Index < ordered[b].Index
	})

	// own 收集每个意图"真实生成"（非命中）过的响应指纹。
	//
	// ⚠️ 这里**必须包含预热段**：预热段才是把每条锚点的答案灌进缓存的那一段，
	// 计量段的命中回放的往往正是预热段存下的那份答案。只统计计量段会把
	// "命中返回了预热段的答案"误判成"答案不一致"——实测踩过这个坑：
	// 第一版把预热段排除在外，88 条 L3 命中里 64 条被错报为不一致。
	own := map[string]map[string]struct{}{}
	for _, s := range ordered {
		if s.AnswerFingerprint == "" || cacheHit(s) || s.InFlight || s.Error != "" {
			continue
		}
		if s.IntentID == "" {
			continue
		}
		set := own[s.IntentID]
		if set == nil {
			set = map[string]struct{}{}
			own[s.IntentID] = set
		}
		set[s.AnswerFingerprint] = struct{}{}
	}

	// ownerOf：指纹 -> 它可能是哪些意图的答案（用于归因"命中返回了谁的答案"）。
	ownerOf := map[string]map[string]struct{}{}
	for intent, set := range own {
		for fp := range set {
			owners := ownerOf[fp]
			if owners == nil {
				owners = map[string]struct{}{}
				ownerOf[fp] = owners
			}
			owners[intent] = struct{}{}
		}
	}

	for _, s := range ordered {
		if !sampleCounts(s) {
			continue
		}
		if s.AnswerFingerprint != "" {
			st.FingerprintRows++
		}
		ks := st.ByRewriteKind[s.RewriteKind]
		ks.Rows++

		hit := cacheHit(s)
		switch {
		case s.CacheLayer == "L1":
			ks.L1Hits++
		case s.CacheLayer == "L2":
			ks.L2Hits++
		case s.CacheLayer == "L3":
			ks.L3Hits++
		case hit:
			ks.OtherHits++
		default:
			ks.NoCacheHit++
		}
		st.ByRewriteKind[s.RewriteKind] = ks

		if s.ExpectedL3Hit {
			st.ExpectedTrueRows++
			if !hit {
				st.ExpectedTrueNoCache++
			}
		}
		if s.RewriteKind == rewriteKindLight || s.RewriteKind == rewriteKindMedium || s.RewriteKind == rewriteKindHeavy {
			st.RewriteRows++
			if s.CacheLayer == "L3" {
				st.RewriteL3++
			}
		}
		if !s.ExpectedL3Hit && s.CacheLayer == "L3" {
			st.UnexpectedL3++
			switch s.RewriteKind {
			case rewriteKindNeg:
				st.UnexpectedL3Negative++
			case rewriteKindDist:
				st.UnexpectedL3Distinct++
			}
			// 归因：这次命中返回的到底是谁的答案。
			owners := ownerOf[s.AnswerFingerprint]
			_, sameIntent := owners[s.IntentID]
			crossIntent := false
			onAnchor := false
			for o := range owners {
				if o != s.IntentID {
					crossIntent = true
				}
				if strings.HasPrefix(o, "anchor-") {
					onAnchor = true
				}
			}
			if onAnchor {
				st.UnexpectedL3OnAnchorAnswer++
			}
			switch {
			case sameIntent && !crossIntent:
				st.UnexpectedL3SameIntent++
			case crossIntent:
				st.UnexpectedL3CrossIntent++
			default:
				st.UnexpectedL3Unattributed++
			}
		}
		if s.CacheLayer != "L3" {
			continue
		}
		st.L3HitRows++
		if s.AnswerFingerprint == "" {
			st.L3HitUnverifiable++
			continue
		}
		set := own[s.IntentID]
		if len(set) == 0 {
			st.L3HitUnverifiable++
			continue
		}
		if _, ok := set[s.AnswerFingerprint]; ok {
			st.L3HitConsistent++
		} else {
			st.L3HitInconsistent++
		}
	}
	return st
}

// sampleCounts 判断一条样本是否进入统计（与 summarize 的口径一致）。
func sampleCounts(s Sample) bool {
	return !s.Warmup && !s.InFlight && s.Error == ""
}

// measuredDispatchRate uses client-local request start times from the measured
// segment. Planned trace rate is not evidence that the client actually kept up.
func measuredDispatchRate(samples []Sample) float64 {
	var first, last time.Time
	count := 0
	for _, sample := range samples {
		if sample.Warmup || sample.StartedAt.IsZero() {
			continue
		}
		count++
		if first.IsZero() || sample.StartedAt.Before(first) {
			first = sample.StartedAt
		}
		if last.IsZero() || sample.StartedAt.After(last) {
			last = sample.StartedAt
		}
	}
	if count < 2 || !last.After(first) {
		return 0
	}
	return float64(count-1) / last.Sub(first).Seconds()
}

// cacheHit 判断这条样本是否以任意形式命中了缓存。
func cacheHit(s Sample) bool {
	if s.CacheLayer != "" {
		return true
	}
	return s.CacheState == "HIT" || s.CacheState == "MERGED"
}

// summarize 计算汇总统计。
func summarize(cfg Config, samples []Sample, deadline time.Time) *Result {
	res := &Result{
		Protocol:    cfg.Protocol,
		Label:       cfg.Label,
		BaseURL:     cfg.BaseURL,
		Concurrency: cfg.Concurrency,
		TargetRPS:   cfg.TargetRPS,
		Mode:        modeOf(cfg),
		Duration:    cfg.Duration,
		Samples:     samples,
		Total:       len(samples),
		TracePath:   cfg.TracePath,
		TraceMode:   cfg.TraceMode,
		PlannedSpan: cfg.PlannedSpan,

		RepeatMode:    cfg.RepeatMode,
		NegativeRatio: cfg.NegativeRatio,
		NegativeShare: cfg.NegativeShare,
	}

	var (
		ttfts           []float64
		visibleTTFTs    []float64
		tpots           []float64
		mockDecodeTPOTs []float64
		totals          []float64
		repTTFT         []float64
		newTTFT         []float64
		lags            []float64
		allToken        int
	)
	// 按缓存状态分桶：整体延迟与"未命中延迟"必须能分开报告。
	byCache := map[string]*cacheAcc{}
	cacheOutcomeCounts := map[string]int{}
	missingVisibleContent := 0
	expectedMockDecode := 0
	observedMockDecode := 0
	// 按输出长度档位分桶（未启用 -length-mix 时不会产生任何桶）。
	byLength := map[string]*lengthAcc{}

	for _, s := range samples {
		if cfg.Control != nil && !s.DispatchGranted {
			continue
		}
		if s.Warmup {
			// 预热样本写入 CSV（原始数据要完整、可审计），但不进统计。
			res.WarmupSamples++
			continue
		}
		if s.RequestState == "outside_send_window" {
			res.OutsideSendWindow++
			continue
		}
		outcome := normalizedCacheOutcome(s)
		cacheOutcomeCounts[outcome]++
		if s.InFlight {
			// 压测窗口边界上仍在飞行的请求：单独计数，不计入失败率，
			// 也不参与延迟统计（它们的耗时被窗口截断，不代表真实延迟）。
			//
			// 轨迹模式下不应出现：轨迹是有限集合，跑完为止。
			// 若这里非零，说明触发了 -trace-timeout 兜底，本轮数据不可用。
			res.InFlight++
			continue
		}
		if s.Error != "" {
			res.Failed++
			continue
		}
		res.Success++
		if s.StatusCode == http.StatusOK && !hasVisibleMeasurement(s) {
			missingVisibleContent++
		}
		if s.FirstVisibleTTFTUpperBound {
			res.FirstVisibleTTFTUpperBoundCount++
		}
		if s.StatusCode == http.StatusOK && hasModelDecode(s) {
			expectedMockDecode++
			if s.MockDecodeDiagnostic {
				observedMockDecode++
			}
		}
		ttfts = append(ttfts, s.TTFTMS)
		if hasVisibleMeasurement(s) {
			visibleTTFTs = append(visibleTTFTs, s.FirstVisibleTTFTMS)
		}
		totals = append(totals, s.TotalMS)
		lags = append(lags, s.DispatchLagMS)
		if s.TPOTMS > 0 && hasModelDecode(s) {
			tpots = append(tpots, s.TPOTMS)
		}
		if s.MockDecodeDiagnostic && s.MockDecodeTPOTMS > 0 && hasModelDecode(s) {
			mockDecodeTPOTs = append(mockDecodeTPOTs, s.MockDecodeTPOTMS)
		}
		allToken += s.PromptTokens + s.CompletionTokens
		if hasModelDecode(s) {
			res.BackendGenerations++
			res.BackendOutputTokens += s.CompletionTokens
		}

		key := s.CacheState
		if key == "" {
			// 直连后端不会返回 X-Cache-Status：这些请求等价于"全部未命中"。
			key = "NONE"
		}
		acc := byCache[key]
		if acc == nil {
			acc = &cacheAcc{}
			byCache[key] = acc
		}
		acc.ttft = append(acc.ttft, s.TTFTMS)
		if s.MockDecodeDiagnostic && s.MockDecodeTPOTMS > 0 && hasModelDecode(s) {
			acc.tpot = append(acc.tpot, s.MockDecodeTPOTMS)
		}

		// 按长度档位累加实测输出长度与延迟。
		// 只统计**参与统计的样本**（预热/失败/窗口边界未完成都已在上方 continue 掉），
		// 与整体的口径保持同一分母定义。
		if s.LengthTier != "" {
			lacc := byLength[s.LengthTier]
			if lacc == nil {
				lacc = &lengthAcc{}
				byLength[s.LengthTier] = lacc
			}
			lacc.ceiling = s.MaxTokens
			lacc.completion = append(lacc.completion, float64(s.CompletionTokens))
			lacc.ttft = append(lacc.ttft, s.TTFTMS)
			if s.MockDecodeDiagnostic && s.MockDecodeTPOTMS > 0 && hasModelDecode(s) {
				lacc.tpot = append(lacc.tpot, s.MockDecodeTPOTMS)
			}
		}

		switch s.CacheState {
		case "HIT":
			res.CacheHits++
		case "MERGED":
			res.CacheMerged++
		case "MISS":
			res.CacheMiss++
		case "BYPASS":
			res.CacheBypass++
		}

		if s.Kind == "repeat" {
			repTTFT = append(repTTFT, s.TTFTMS)
			res.RepeatCount++
		} else {
			newTTFT = append(newTTFT, s.TTFTMS)
			res.NewCount++
		}
	}

	// 总数只算参与统计的样本：预热被排除在外，否则 offered rate 会被稀释。
	res.Total = res.Success + res.Failed + res.InFlight

	res.ByCache = make(map[string]CacheStat, len(byCache))
	for k, acc := range byCache {
		res.ByCache[k] = CacheStat{
			Count:     len(acc.ttft),
			TPOTCount: len(acc.tpot),
			TTFTMean:  mean(acc.ttft),
			TTFTP50:   percentile(acc.ttft, 50),
			TTFTP95:   percentile(acc.ttft, 95),
			TTFTP99:   percentile(acc.ttft, 99),
			TPOTMean:  mean(acc.tpot),
			TPOTP99:   percentile(acc.tpot, 99),
		}
	}

	res.LagP50 = percentile(lags, 50)
	res.LagP95 = percentile(lags, 95)
	res.LagP99 = percentile(lags, 99)
	res.LagMax = percentile(lags, 100)

	// 按输出长度档位汇总（实测值，用于回答"各档实际输出长度分布"）。
	// 每档的"能不能区分"由**实测** completion_tokens 区间判定，不依赖对后端的假设。
	res.LengthMixSpec = cfg.LengthMixSpec
	res.LengthTierOrder = sortedLengthTierNames(cfg.LengthMix)
	res.ByLengthTier = summarizeLengthTiers(cfg.LengthMix, byLength)
	if cfg.LengthMix != nil {
		res.LengthTiersDistinct, res.LengthTierOverlap = lengthDistinct(cfg.LengthMix, res.ByLengthTier)
	}

	res.Semantic = computeSemantics(samples)
	res.MissingVisibleContent = missingVisibleContent
	res.ExpectedMockDecode = expectedMockDecode
	res.ObservedMockDecode = observedMockDecode
	res.CacheOutcomeCounts = cacheOutcomeCounts

	res.TTFTMean = mean(ttfts)
	res.TTFTP50 = percentile(ttfts, 50)
	res.TTFTP95 = percentile(ttfts, 95)
	res.TTFTP99 = percentile(ttfts, 99)
	res.FirstVisibleTTFTMean = mean(visibleTTFTs)
	res.FirstVisibleTTFTP50 = percentile(visibleTTFTs, 50)
	res.FirstVisibleTTFTP95 = percentile(visibleTTFTs, 95)
	res.FirstVisibleTTFTP99 = percentile(visibleTTFTs, 99)
	res.TotalP99 = percentile(totals, 99)
	// `tpot_ms` is actual Mock decode TPOT; frame-interval estimates remain
	// in their legacy CSV column and cannot satisfy a Mock TPOT observation.
	_ = tpots
	res.TPOTMean = mean(mockDecodeTPOTs)
	res.TPOTCount = len(mockDecodeTPOTs)
	res.TPOTP50 = percentile(mockDecodeTPOTs, 50)
	res.TPOTP99 = percentile(mockDecodeTPOTs, 99)

	res.RepeatTTFTP99 = percentile(repTTFT, 99)
	res.NewTTFTP99 = percentile(newTTFT, 99)

	// 吞吐按实际压测窗口计算，而不是用标称时长。
	// 标称时长会低估 QPS（收尾阶段请求数变少），让数据看起来更差。
	if len(samples) > 0 {
		first := samples[0].StartedAt
		last := deadline
		for _, s := range samples {
			if s.StartedAt.Before(first) {
				first = s.StartedAt
			}
		}
		window := last.Sub(first).Seconds()
		if window > 0 {
			res.QPS = float64(res.Total) / window
			res.TokensPerSec = float64(allToken) / window
		}
	}
	if cfg.TraceMode {
		// Trace summaries report measured-window throughput. The full process
		// wall time includes warmup and would dilute QPS even though warmup is
		// excluded from Total and latency percentiles.
		measuredRate := measuredDispatchRate(samples)
		res.QPS = measuredRate
		if res.Total > 0 {
			res.TokensPerSec = measuredRate * float64(allToken) / float64(res.Total)
		}
	}

	// 开环模式的有效性校验：实际派发速率是否真的达到了设定值。
	//
	// 这一项必须显式报出来。不报的话，"worker 数不够导致速率被截断"
	// 会伪装成"被测系统很慢"，而且两个面被截断的程度不同，
	// 对照实验的比较前提已经在无声中失效——这是最难察觉的一类测量错误。
	if cfg.TargetRPS > 0 {
		if cfg.TraceMode {
			// 轨迹的计划速率只代表要求 loadgen 做什么；这里改用实际派发
			// 的 client-local start 时刻，预热记录不进入速率分母。
			res.OfferedRate = measuredDispatchRate(samples)
		} else {
			res.OfferedRate = float64(res.Total) / cfg.Duration.Seconds()
		}
		res.RateDeficitPct = (cfg.TargetRPS - res.OfferedRate) / cfg.TargetRPS * 100
		res.RateOK = res.OfferedRate >= cfg.TargetRPS*0.95
		if !res.RateOK {
			// 刻意不理会 -quiet：这是"本次数据是否有效"的警告，
			// 被静默掉的无效数据比没有数据更危险。
			fmt.Printf("\n[警告] 开环速率未达标：目标 %.1f req/s，实际 %.2f req/s（缺口 %.1f%%）。\n"+
				"  这通常意味着 worker 数不足：每个 worker 必须等上一个请求返回才能取下一个节拍，\n"+
				"  实际速率被压到 并发数÷平均耗时。本次运行**不能**作为有效的开环对照数据。\n"+
				"  建议：-concurrency 至少取 目标速率×平均耗时×2（当前 %d，建议 ≥ %d）。\n",
				cfg.TargetRPS, res.OfferedRate, res.RateDeficitPct,
				cfg.Concurrency, suggestWorkers(cfg.TargetRPS, res.QPS, cfg.Concurrency))
		}
	}

	return res
}

// hasModelDecode reports whether this request performed its own backend
// generation. Cache replay and merge waiters have no decode interval, even if
// an old capture or test fixture accidentally carries a positive TPOT value.
func hasModelDecode(s Sample) bool {
	outcome := strings.TrimSpace(s.CacheOutcome)
	if outcome == "" {
		switch s.CacheState {
		case "HIT":
			outcome = "STORED_HIT"
		case "MERGED":
			outcome = "MERGE_WAITER"
		default:
			outcome = s.CacheState
		}
	}
	switch outcome {
	case "MISS", "BYPASS", "DISABLED", "NONE", "":
		return true
	case "STORED_HIT", "MERGE_WAITER":
		return false
	default:
		// Unknown cache outcomes are not evidence of model decode work.
		return false
	}
}

// suggestWorkers 给出让开环速率达标的建议并发数。
//
// 估算依据：单请求平均耗时 ≈ 并发数 ÷ 实际速率（利特尔法则）。
// 有了它就能反推"要撑起目标速率需要多少 worker"。
// 取 2 倍余量，使耗时的瞬时波动不会再次把速率截断。
func suggestWorkers(targetRPS, achievedQPS float64, workers int) int {
	if achievedQPS <= 0 || workers <= 0 {
		return workers * 2
	}
	avgLatency := float64(workers) / achievedQPS
	need := int(targetRPS*avgLatency*2) + 1
	if need < workers {
		return workers
	}
	return need
}

// modeOf 返回负载模式名称。
func modeOf(cfg Config) string {
	if cfg.TargetRPS > 0 {
		return "open"
	}
	return "closed"
}

// mean 计算均值。
func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum float64
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

// percentile 计算分位数（线性插值）。
//
// 用线性插值而不是"取第 k 个元素"：请求数不多时（例如几百条），
// 取整会让 P99 落在某一个具体请求上，抖动很大，跑三轮得到的结论
// 可能完全相反。插值让分位数对样本量不那么敏感。
func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := make([]float64, len(xs))
	copy(cp, xs)
	sort.Float64s(cp)

	if len(cp) == 1 {
		return cp[0]
	}
	rank := (p / 100.0) * float64(len(cp)-1)
	lo := int(rank)
	hi := lo + 1
	if hi >= len(cp) {
		return cp[len(cp)-1]
	}
	frac := rank - float64(lo)
	return cp[lo]*(1-frac) + cp[hi]*frac
}
