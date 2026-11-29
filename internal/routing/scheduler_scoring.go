// 模块边界声明
// 职责 成本模型和候选打分。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// scoreContext 是一次打分中**所有候选共享**的输入。
//
// 单独打包而不是让每个候选各自去算：集群 decode 压力中位数是跨实例的量，
// 若在每个候选内部重新计算，同一批候选可能用了不同的基准——
// 那正是"同一时刻两个实例各自算出不同中位数"这类无法解释的偏差的来源。
type scoreContext struct {
	// Config shares this Pick/Explain call's already locked configuration copy.
	// ConfigSet preserves standalone scoring helpers without a shared snapshot.
	Config           scoreConfig
	ConfigSet        bool
	AffinityOverride affinityOverrideInput
	// OverloadStates 是各实例当前的三级过载状态（未启用过载门时为 nil）。
	OverloadStates map[string]OverloadState

	// PrefixKey 是本次请求的可共享前缀标识（来自 M9，经 M12 注入的
	// `PrefixKeyProvider`）。空串表示没有可共享前缀 ⇒ 热点治理不生效。
	//
	// 它放在 scoreContext 而不是各候选里：同一次决策的全部候选看的是
	// **同一个**前缀，各算一遍不仅浪费哈希，还会在"前缀哈希缓存按请求体
	// 失效"的边界上出现同一批候选用了两个不同哈希的不可解释状态。
	PrefixKey string
	// Load 是本次决策开始时的预留与派发份额快照。非空时，打分和硬过滤
	// 不再为每个候选重新抢 s.mu。数值口径与逐候选加锁相同，只是同一次
	// 决策里 32 个候选共用这一份读数。
	Load *schedLoad
	// AffinityKey 是同一份前缀哈希，专供亲和权重查询。
	// 热点份额关闭时 PrefixKey 保持为空（那一层仍不参与），但打分仍然
	// 需要这一次哈希，否则每个候选都会重新规范化请求体。
	AffinityKey          string
	pressureAffinity     func(string, float64) float64
	continuationInstance string
	evictionAt           time.Time
	ColdPrefixHome       string
	ColdPrefixObserved   bool
	filteredWarmReplicas []string
	promptTokens         int
	softPDLegacyCoverage float64
	affinityRequestLimit int64
	// ClusterSize 是本次决策的**候选实例数**，用于把热点份额上限表达成
	// "公平份额的 (1 + cumulative_share_margin) 倍"。
	//
	// 用候选数而不是"配置里的实例总数"：分母必须是**当前真正在竞争这个
	// 前缀的实例数**，否则扩容/缩容期间份额判据会指向一个不存在的集群。
	ClusterSize int
}

// scoreConfig contains the fields shared by every candidate in one decision.
type scoreConfig struct {
	PrefillBurstCost          float64
	KVEvictionGamma           float64
	SoftPD                    config.SoftPDConf
	AffinityQueueSoftLimit    int64
	AffinityQueueSoftRatio    float64
	AffinityQueueSpill        AffinityQueueSpill
	PrefixMaxReplicas         int
	PrefixEarlyWarmMax        int
	KVSoftLimit               float64
	KVCapacityTokens          int64
	Strategy                  string
	TPOTSignalEvidence        bool
	MaxConcurrencyPerInstance int64
	TTFTNormalizeMS           float64
	QueueNormalize            float64
	TPOTNormalizeMS           float64
	DecodeQueueNormalize      float64
	DecodeTokensNormalize     float64
	HysteresisBonus           float64
	ExplorationBonus          float64
	AffinityOverride          AffinityOverrideConfig
	// CumulativeShareMargin 是"份额上限的余量"，热点前缀的**软归属**上限
	// 复用它：`cap = (1/cluster_size) × (1 + margin)`。
	//
	// 复用一个既有键而不是新增：它与既有的"派发份额门控"回答的是**同一个
	// 问题**（"某一侧是不是长期拿走了大部分流量"），只是分母从"全实例"
	// 收窄到"单前缀"。给两处各配一个余量只会多出一种配错的方式。
	CumulativeShareMargin float64
}

// scoreConfigSnapshot loads the current configuration for standalone scoring.
func (s *Scheduler) scoreConfigSnapshot() scoreConfig {
	return scoreConfigFrom(s.cfg)
}

func scoreConfigFrom(c Config) scoreConfig {
	return scoreConfig{
		PrefillBurstCost:          c.PrefillBurstCost,
		KVEvictionGamma:           c.KVEvictionGamma,
		SoftPD:                    c.SoftPD,
		AffinityQueueSoftLimit:    c.AffinityQueueSoftLimit,
		AffinityQueueSoftRatio:    c.AffinityQueueSoftRatio,
		AffinityQueueSpill:        c.AffinityQueueSpill,
		PrefixMaxReplicas:         c.PrefixMaxReplicas,
		PrefixEarlyWarmMax:        c.Queue.InputBuckets[1],
		KVSoftLimit:               c.KVSoftLimit,
		KVCapacityTokens:          c.KVCapacityTokens,
		Strategy:                  c.Strategy,
		TPOTSignalEvidence:        c.PredictionGuard.Enabled && c.PredictionGuard.WeightedTPOTMaxRatio >= 1,
		MaxConcurrencyPerInstance: c.MaxConcurrencyPerInstance,
		TTFTNormalizeMS:           c.TTFTNormalizeMS,
		QueueNormalize:            c.QueueNormalize,
		TPOTNormalizeMS:           c.TPOTNormalizeMS,
		DecodeQueueNormalize:      c.DecodeQueueNormalize,
		DecodeTokensNormalize:     c.DecodeTokensNormalize,
		HysteresisBonus:           c.HysteresisBonus,
		ExplorationBonus:          c.ExplorationBonus,
		AffinityOverride:          c.AffinityOverride,
		CumulativeShareMargin:     c.CumulativeShareMargin,
	}
}

// score 计算单个实例的成本分。
//
// decode 负载的中位数基准经 stats.MedianTPOTMS 传入（调用方已用
// freshMedianTPOT 覆盖过），与 MedianTTFTMS 的处理方式完全对称。
func (s *Scheduler) score(v registry.InstanceView, requiredTokens int, stats registry.ClusterStats, w Weights, body []byte) ScoreBreakdown {
	return s.scoreWith(v, requiredTokens, stats, w, body, scoreContext{})
}

func (s *Scheduler) scoreWith(v registry.InstanceView, requiredTokens int, stats registry.ClusterStats, w Weights, body []byte, sc scoreContext) ScoreBreakdown {
	// Pick/Explain already acquired the config once. All their candidates use
	// that same copy; standalone score calls still acquire their own snapshot.
	var scfg scoreConfig
	if sc.ConfigSet {
		scfg = sc.Config
	} else {
		scfg = s.scoreConfigSnapshot()
	}

	// 有效的在途负载：真实在途 + 尚未提交的预留。
	// 评分必须看到与硬过滤同一份口径，否则会出现
	// "过滤时说它满了、评分时又说它很空"的自相矛盾。
	prefillEnabled := scfg.Strategy == StrategyWeightedCost && scfg.PrefillBurstCost > 0
	var inflight, prefillInflight, prefillTokens int64
	if prefillEnabled {
		inflight, prefillInflight, prefillTokens = s.prefillBurstLoad(v, sc.Load)
	} else {
		inflight = s.effectiveInflightFrom(v, sc.Load)
	}

	b := ScoreBreakdown{
		InstanceID:                v.ID,
		endpointWeight:            v.Weight,
		Capacity:                  v.Capacity,
		BackendIdentityGeneration: v.IdentityGeneration,
		RawInflight:               v.Signals.Concurrency,
		EffectiveInflight:         inflight,
		PrefillInflight:           prefillInflight,
		PrefillTokens:             prefillTokens,
		RawQueue:                  v.Signals.QueueDepth,
		RawGPU:                    v.Signals.GPUUsage,
		GPUDataValid:              v.Signals.GPUValid,
	}
	soft, spill := scfg.affinityQueueThresholds(sc.affinityRequestLimit)
	affinityHeadroom := 1.0
	balancedWithoutQueue := false
	running := inflight
	if limit := soft; scfg.Strategy == StrategyWeightedCost && limit > 0 {
		if v.Signals.BackendRunningVal {
			running = max(running, v.Signals.BackendRunning)
		}
		switch {
		case v.Signals.QueueDepthVal && v.Signals.QueueDepth > 0:
			b.BackendQueueRank = 2
		case running >= limit:
			b.BackendQueueRank = 1
		}
		taper := max(1, min(float64(limit), scfg.QueueNormalize))
		affinityHeadroom = clamp01(float64(limit-running) / taper)
		if b.BackendQueueRank != 0 {
			affinityHeadroom = 0
		}
		if spill.StickySecondary && b.BackendQueueRank == 1 && v.Signals.QueueDepthVal && stats.HealthyCount > 1 {
			balancedWithoutQueue = sc.Load != nil && sc.Load.peerCount > 1 &&
				sc.Load.minPeerRunning >= limit-prefixSkewStart && running-sc.Load.minPeerRunning < prefixSkewStart
			if balancedWithoutQueue {
				// Live zero waiting distinguishes balanced execution from the
				// inferred queue. Actual admission limits still govern slots.
				b.BackendQueueRank = 0
				affinityHeadroom = 1
			}
		}
	}

	// --- 显存/计算水位 ---
	// 数据无效时用 0.5 而不是 0：既不能假设它空闲（会灌流量），
	// 也不该假设它满载（会饿死它）。取中间值表示"不确定"。
	if v.Signals.GPUValid {
		b.GPUNorm = clamp01(v.Signals.GPUUsage)
	} else {
		b.GPUNorm = 0.5
	}
	kvPressure, kvMeasured := 0.0, false
	if scfg.KVSoftLimit > 0 {
		kvPressure, kvMeasured = s.effectiveKVPressure(v, sc.Load, scfg.KVCapacityTokens)
		if kvMeasured {
			b.GPUNorm = kvPressure
		}
	}

	// --- 并发占比 ---
	// Weighted cost compares current demand; a loose safety ceiling must not
	// erase the effect of locally added work between backend scrapes. Other
	// strategies retain their original diagnostic/fallback normalization.
	denom := float64(stats.MaxConcurrency)
	if scfg.Strategy == StrategyWeightedCost {
		if sc.Load != nil {
			denom = float64(sc.Load.concurrencyScale)
		}
	} else if maxConc := float64(scfg.MaxConcurrencyPerInstance); maxConc > denom {
		denom = maxConc
	}
	if denom <= 0 {
		denom = 1
	}
	b.ConcurrencyScale = denom
	b.ConcurrencyNorm = clamp01(float64(inflight) / denom)

	// --- EWMA TTFT ---
	// 冷启动偏置处理：没有样本的节点用集群中位数作为初值，
	// 而不是 0。否则新节点会被判定为"最快"从而瞬间吸走全部流量。
	ttft := v.Signals.EWMATTFTMS
	if v.Signals.EWMASamples == 0 {
		ttft = stats.MedianTTFTMS
	} else {
		ttft = s.applyStalenessDecay(ttft, stats.MedianTTFTMS, v.Signals)
	}
	b.RawTTFTMS = ttft

	// 记录该实例的 EWMA 是否被判定为"信号陈旧"。
	// 若大量候选都陈旧，说明采样率不足，应当调采集周期而不是继续调权重。
	b.TTFTStale = v.Signals.EWMASamples > 0 && ttft != v.Signals.EWMATTFTMS
	ttftNorm := scfg.TTFTNormalizeMS
	if ttftNorm <= 0 {
		ttftNorm = 3000
	}
	b.TTFTNorm = clamp01(ttft / ttftNorm)

	// --- 队列深度 ---
	if v.Signals.QueueDepthVal {
		qNorm := scfg.QueueNormalize
		if qNorm <= 0 {
			qNorm = 16
		}
		b.QueueNorm = clamp01(float64(v.Signals.QueueDepth) / qNorm)
	} else {
		b.QueueNorm = 0.5
	}
	if scfg.KVSoftLimit > 0 && scfg.MaxConcurrencyPerInstance > 0 {
		pending := max(inflight, v.Signals.BackendRunning) + v.Signals.QueueDepth
		b.QueueNorm = clamp01(float64(pending) / float64(scfg.MaxConcurrencyPerInstance))
	}

	// --- decode 负载（TPOT 感知路由）---
	//
	// 这一组回答的是"长输出请求该发给谁"。TTFT 只覆盖 prefill：
	// 一个 TTFT 很低但 decode 很慢、或 decode 队列已经排满的实例，
	// 对长输出请求恰恰是最差的选择——而这类请求正是 TPOT 指标关注的
	// 那部分流量。四个因子都遵守同一条语义：
	//
	//	信号有效 → 归一化到 0~1
	//	信号缺失 → 取 0.5（不确定），**绝不当成 0**
	//
	// 取 0 会让"我们不了解的实例"看起来 decode 最空闲，从而吸走全部流量。
	tpotNormMS := scfg.TPOTNormalizeMS
	decodeQueueNorm := scfg.DecodeQueueNormalize
	decodeTokensNorm := scfg.DecodeTokensNormalize
	if tpotNormMS <= 0 {
		tpotNormMS = 50
	}
	if decodeQueueNorm <= 0 {
		decodeQueueNorm = 16
	}
	if decodeTokensNorm <= 0 {
		decodeTokensNorm = 2048
	}

	// TPOT：优先用网关请求路径的 EWMA（所有后端都可得），
	// 其次用后端自报的区间 TPOT，再次回退集群中位数，
	// 三者都没有时按不确定处理。
	//
	// 只用**新鲜**样本：与 applyStalenessDecay 解决的问题同源——
	// 一个很久没被采样的实例，它的 EWMA 停在过去的观测上，
	// 把它当作当前速度会让倾斜自我强化（详细分析见 applyStalenessDecay）。
	// Only the explicitly enabled weighted TPOT term consumes token-unit
	// progress observations. Never substitute the helper's chunk-unit fallback.
	var tokenTPOT float64
	var tokenTPOTValid bool
	if scfg.Strategy == StrategyWeightedCost && w.TPOT > 0 {
		sig := v.Signals
		switch {
		case sig.InstantTPOTTokenSamples <= 0:
			b.TPOTTokenFallbackReason = "no token-unit TPOT sample"
		case sig.InstantTPOTTokenDerived:
			b.TPOTTokenFallbackReason = "token-unit TPOT uses configured chunk conversion"
		case sig.InstantTPOTTokenMS <= 0 || math.IsNaN(sig.InstantTPOTTokenMS) || math.IsInf(sig.InstantTPOTTokenMS, 0):
			b.TPOTTokenFallbackReason = "invalid token-unit TPOT value"
		case sig.InstantTPOTTokenAt.IsZero():
			b.TPOTTokenFallbackReason = "token-unit TPOT timestamp missing"
		case time.Since(sig.InstantTPOTTokenAt) < 0 || time.Since(sig.InstantTPOTTokenAt) > stalenessFull:
			b.TPOTTokenFallbackReason = "token-unit TPOT timestamp outside freshness window"
		default:
			value, valid, source := s.pickInstantTPOT(v, stats)
			if valid && source == "instant_token" {
				tokenTPOT, tokenTPOTValid = value, true
			} else {
				b.TPOTTokenFallbackReason = "token-unit TPOT expired before selection"
			}
		}
	}
	switch {
	case tokenTPOTValid:
		b.RawTPOTMS = tokenTPOT
		b.TPOTSource = "instant_token"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(tokenTPOT / tpotNormMS)
		if scfg.TPOTSignalEvidence {
			b.TPOTSignalValid = true
			b.TPOTSignalAgeMS = math.Max(0, time.Since(v.Signals.InstantTPOTTokenAt).Seconds()*1000)
		}
	case v.Signals.EWMATPOTSamples > 0:
		tpot := s.applyDecodeStalenessDecay(v.Signals.EWMATPOTMS, stats.MedianTPOTMS, v.Signals)
		b.RawTPOTMS = tpot
		b.TPOTSource = "ewma"
		if scfg.TPOTSignalEvidence && !v.Signals.LastDecodeSampleAt.IsZero() {
			b.TPOTSignalValid = true
			b.TPOTSignalAgeMS = math.Max(0, time.Since(v.Signals.LastDecodeSampleAt).Seconds()*1000)
		}
		b.TPOTValid = true
		b.TPOTNorm = clamp01(tpot / tpotNormMS)
	case v.Signals.BackendTPOTMSVal:
		b.RawTPOTMS = v.Signals.BackendTPOTMS
		b.TPOTSource = "backend"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(v.Signals.BackendTPOTMS / tpotNormMS)
	case stats.MedianTPOTMS > 0:
		b.RawTPOTMS = stats.MedianTPOTMS
		b.TPOTSource = "cluster"
		b.TPOTValid = true
		b.TPOTNorm = clamp01(stats.MedianTPOTMS / tpotNormMS)
	default:
		b.TPOTSource = "none"
		b.TPOTValid = false
		b.TPOTNorm = 0.5
	}

	if v.Signals.DecodeQueueDepthVal {
		b.RawDecodeQueue = v.Signals.DecodeQueueDepth
		b.DecodeQueueValid = true
		b.DecodeQueueNorm = clamp01(float64(v.Signals.DecodeQueueDepth) / decodeQueueNorm)
	} else {
		b.DecodeQueueValid = false
		b.DecodeQueueNorm = 0.5
	}

	if v.Signals.DecodingTokensVal {
		b.RawDecodingTokens = v.Signals.DecodingTokens
		b.DecodeTokensValid = true
		b.DecodeTokensNorm = clamp01(float64(v.Signals.DecodingTokens) / decodeTokensNorm)
	} else {
		b.DecodeTokensValid = false
		b.DecodeTokensNorm = 0.5
	}

	if v.Signals.LongRequestSamples > 0 {
		b.RawLongRequest = v.Signals.LongRequestRatio
		b.LongRequestValid = true
		b.LongRequestNorm = clamp01(v.Signals.LongRequestRatio)
	} else {
		b.LongRequestValid = false
		b.LongRequestNorm = 0.5
	}

	// --- 上下文适配度 ---
	//
	// 目标有两层，且它们方向相反，必须同时表达：
	//
	//	1. **别浪费稀缺的长上下文**：4K 请求占满一个 32K 实例是浪费，
	//	   因为长上下文实例是少数。所以容量越富余，成本越高（waste 项）。
	//	2. **别把请求塞到容量边缘**：占用率接近上限时，KV cache 没有腾挪
	//	   空间，长尾延迟与失败概率都会上升。所以越接近上限，成本越高（risk 项）。
	//
	// 旧实现只有 `ratio := need / MaxCtx` 且直接当作成本，方向与注释所述**相反**：
	// ratio 越小成本越低，于是 4K 请求会优先选 32K 实例而不是 8K 实例——
	// 恰好是注释里说要避免的那件事。实测影响：长上下文节点被小请求占满，
	// 真正需要它的长请求只能去小节点，然后被硬过滤剔除。
	//
	// 现在的形态是"带安全余量的最佳适配"（best fit）：
	//
	//	waste = 1 - ratio                 容量富余带来的浪费
	//	risk  = clamp01((ratio-0.8)/0.1)^2 逼近上限带来的风险（0.9 以上由硬过滤拦截）
	//	cost  = 0.7*waste + 0.3*risk
	//
	// 取 0.7/0.3 的理由：浪费是"长期的资源错配"，风险是"这一次可能变慢"，
	// 前者在容量分层明显的集群里更常见也更贵，因此权重更高；
	// 但 risk 不能省——省掉它会让 90% 占用的实例看起来和 20% 占用一样好。
	if v.MaxCtx > 0 && requiredTokens > 0 {
		ratio := clamp01(float64(requiredTokens) / float64(v.MaxCtx))
		waste := 1 - ratio
		const riskStart, riskFull = 0.80, 0.90
		risk := 0.0
		if ratio > riskStart {
			risk = (ratio - riskStart) / (riskFull - riskStart)
			risk = clamp01(risk)
			risk *= risk // 平方：靠近上限时惩罚急剧上升，远离时几乎无感
		}
		b.ContextNorm = clamp01(0.7*waste + 0.3*risk)
		b.ContextRatio = ratio
	} else {
		b.ContextNorm = 0
		b.ContextRatio = 0
	}

	var prefixCoverage float64
	// --- 前缀亲和度（奖励项）---
	//
	// 亲和度必须经过负载门控，这是本项设计中最关键的一步。
	//
	// 问题：如果只因为"某实例很可能缓存了这个前缀"就把请求送过去，
	// 而该实例已经很拥堵，那么省下的 prefill 时间远小于多排的队列时间，
	// 净效果是**延迟变差**。
	//
	// 这不是理论担忧：赛题的压测流量是 50% 重复请求，热点前缀会高度集中
	// 在少数几个前缀上。亲和不加门控会把大量请求持续引向同一批实例，
	// 恰好把负载均衡破坏掉，直接推高 P99——而 P99 正是决赛 30 分的指标。
	//
	// 门控方式：用"剩余容量"作为缩放系数。实例越空闲，亲和奖励越接近满额；
	// 越接近饱和，奖励越趋近 0，负载保护自然接管决策。
	if s.affinity != nil {
		var raw float64
		if sc.pressureAffinity != nil {
			usage := v.Signals.KVCacheUsage
			if kvMeasured {
				usage = kvPressure
			}
			raw = sc.pressureAffinity(v.ID, usage)
		} else {
			raw = s.affinityWeight(v.Model, v.ID, body, sc.AffinityKey)
		}
		raw = clamp01(raw)
		// g_evict = exp(-gamma * e). Use the discounted affinity for sticky
		// priorities and prefill estimates as well as the scoring reward.
		gate := 1.0
		if provider, ok := s.affinity.(kvEvictionProvider); ok && scfg.KVEvictionGamma > 0 {
			now := sc.evictionAt
			if now.IsZero() {
				now = time.Now()
			}
			if e := provider.KVEvictionPressure(v.Model, v.ID, now); e > 0 {
				b.KVEvictionPressure = clamp01(e)
				gate = math.Exp(-scfg.KVEvictionGamma * b.KVEvictionPressure)
				b.KVEvictionGate = gate
			}
		}
		if v.ID == sc.continuationInstance && scfg.Strategy == StrategyWeightedCost && w.PrefixAffinity > 0 &&
			raw*gate >= .50 && b.BackendQueueRank == 0 && v.Signals.QueueDepth == 0 &&
			(!kvMeasured || kvPressure < scfg.KVSoftLimit) {
			limit := scfg.MaxConcurrencyPerInstance
			if soft > 0 {
				limit = soft
			}
			running := inflight
			if v.Signals.BackendRunningVal {
				running = max(running, v.Signals.BackendRunning)
			}
			// Without a configured limit, an idle replica still proves headroom.
			b.ContinuationSticky = running < max(1, int64(math.Ceil(.85*float64(limit))))
		}
		if scfg.SoftPD.Enabled {
			prefixCoverage = raw * gate
			if sc.pressureAffinity == nil {
				prefixCoverage *= sc.softPDLegacyCoverage
			}
		}
		coldHome := raw == 0 && !sc.ColdPrefixObserved && sc.ColdPrefixHome != "" && v.ID == sc.ColdPrefixHome
		warm := raw*gate*float64(sc.promptTokens) >= float64(spill.MinReusedTokens)
		prefixPreference := spill.MinReusedTokens > 0 && w.PrefixAffinity > 0 && sc.pressureAffinity != nil
		if balancedWithoutQueue && prefixPreference && warm {
			b.PrefixQueuePreferred = true
		} else if !balancedWithoutQueue && scfg.Strategy == StrategyWeightedCost &&
			soft > 0 && spill.MaxInflight > soft && spill.MaxWaiting >= 0 && prefixPreference &&
			(warm || (coldHome && gate >= .5 && sc.promptTokens >= spill.MinReusedTokens)) {
			spillRunning, waiting := running, v.Signals.QueueDepth
			estimatedWaiting := max(0, inflight-soft)
			// For observed reuse, a lower live count near the soft line can
			// account for waiters that already drained since the last scrape.
			if !coldHome && inflight >= soft && running > inflight && v.Signals.QueueDepthVal {
				spillRunning = inflight
				if waiting > spill.MaxWaiting && running-inflight >= waiting-spill.MaxWaiting {
					waiting = min(waiting, estimatedWaiting+1)
				}
			}
			if spillRunning < spill.MaxInflight && (coldHome || estimatedWaiting <= spill.MaxWaiting) &&
				(b.BackendQueueRank == 0 || (v.Signals.QueueDepthVal && waiting <= spill.MaxWaiting)) {
				b.PrefixQueuePreferred = true
				slotHeadroom := clamp01(float64(spill.MaxInflight-spillRunning) / float64(spill.MaxInflight-soft))
				queueHeadroom := 1.0
				if v.Signals.QueueDepthVal {
					queueHeadroom = clamp01(1 - float64(waiting)/(float64(spill.MaxWaiting)+1))
				}
				affinityHeadroom = min(slotHeadroom, queueHeadroom)
			}
		}
		if coldHome {
			raw = 0.5
		}
		gd := s.gateDetailAt(v, stats, sc.Load)
		gd.Instant = min(gd.Instant, affinityHeadroom)
		gd.Final = min(gd.Final, affinityHeadroom)
		if balancedWithoutQueue && b.PrefixQueuePreferred && v.Signals.EWMAErrorRate == 0 {
			gd.Instant = max(gd.Instant, .25)
			gd.Final = max(gd.Final, .25)
		}
		if kvMeasured {
			gd.Final *= clamp01((scfg.KVSoftLimit - kvPressure) / (scfg.KVSoftLimit - 0.40))
		}
		gd.Final *= gate
		b.AffinityRaw = raw
		b.AffinityGate = gd.Final
		b.InstantGate = gd.Instant
		b.DispatchGate = gd.Dispatch
		b.DispatchShare = gd.Share

		// ---- 动态覆盖前缀亲和（第 5 项方案）----
		//
		// 亲和能省 prefill，但会把相同前缀的请求持续引向同一个实例，
		// 把那个实例的 decode 压力推高——收益被它自己造成的排队吃回去。
		// 这一层按"该实例的 decode 压力相对集群中位数的倍数"缩放亲和奖励：
		//
		//	压力正常      → 系数 1，前缀命中收益全部保留
		//	超过 1.2 倍   → 线性降权
		//	达到 1.5 倍   → 系数 0，打破亲和、换实例
		//	过载门判定过载 → 系数 0（与过载门协同，不重复实现剔除判定）
		//
		// **未启用时系数精确等于 1.0，且下面的乘法被整体跳过**，
		// 因此 AffinityNorm 与引入本机制之前逐位一致。
		// 联合决策的收益侧读数（只有开关开启时才计算：关闭时本层
		// **一次都不参与**，`AffinityNorm` 与引入本项之前逐位一致）。
		var benefit prefixBenefit
		if scfg.AffinityOverride.Enabled {
			benefit = s.prefixBenefitOf(v, stats, time.Now(), true)
		}
		ovr := s.affinityOverrideFor(v, stats, sc.AffinityOverride, sc.OverloadStates[v.ID], scfg.AffinityOverride, benefit)
		if balancedWithoutQueue && b.PrefixQueuePreferred && (ovr.Mode == AffinityOverrideReduce || ovr.Mode == AffinityOverrideBreak) {
			ovr.Factor = 1
			ovr.Mode = AffinityOverrideKeep
		}
		if ovr.Factor == 0 {
			b.PrefixQueuePreferred = false
		}
		b.AffinityOverrideFactor = ovr.Factor
		b.AffinityOverrideMode = ovr.Mode
		b.RawDecodePressure = ovr.Pressure
		b.DecodePressureValid = ovr.PressureValid
		b.ClusterMedianDecodePressure = ovr.MedianPressure
		b.DecodePressureRatio = ovr.Ratio

		norm := raw * gd.Final
		if ovr.Factor != 1 {
			norm *= ovr.Factor
		}

		// ---- 前缀缓存与负载的**联合**决策（第 8 项方案）----
		//
		// 这一层建立在上面两层之上，回答的是它们都回答不了的两个问题：
		//
		//	① 这笔前缀命中**值不值**？
		//	   ratio = prefix_saving_ms / decode_pressure_ms
		//	   ——"多压 1ms 的 decode 积压，能换回几毫秒的 prefill 节省"。
		//	   比值 ≥ 1 时压力判据**不应**据此打破亲和（换回来的不少于
		//	   压进去的）。它作用在 `affinityOverrideFor` 内部（见
		//	   prefixBenefitSoftensPressure），因此 "mode=break ⇒ factor=0"
		//	   这条既有不变式仍然成立。
		//
		//	② 这个热点前缀是不是被**某个实例吃成了独占**？
		//	   factor = clamp01(cap / share)，cap = (1/cluster_size) × (1+margin)
		//	   ——软归属：超发越多惩罚越重，但不归零（归零会让"它是唯一
		//	   持有者"这一事实也一起丢掉）。
		//
		// 两者共用同一个开关（`routing.affinity_override.enabled`）：
		// 它们都属于"按负载约束亲和"这一层，拆成两个开关只会多出一种
		// "一个开一个关"的不可解释状态。**关闭时两者的乘法被整体跳过**。
		if scfg.AffinityOverride.Enabled {
			if f, _, ok := s.prefixHotShareFactor(
				sc.PrefixKey, v.ID, sc.ClusterSize, scfg.CumulativeShareMargin); ok && f < 1 {
				norm *= f
			}
			if ovr.BenefitSoftened {
				s.noteBenefitSoftened(v.ID)
			}
			// 热点份额系数只影响亲和（奖励项），**不影响任何硬过滤或准入**：
			// 打破亲和 ≠ 剔除实例。这条边界与既有覆盖机制完全一致。
		}
		b.AffinityNorm = norm
	}

	// --- 加权求和 ---
	gpu := w.GPU * b.GPUNorm
	concurrency := w.Concurrency * b.ConcurrencyNorm
	ttftCost := w.EWMATTFT * b.TTFTNorm
	queue := w.Queue * b.QueueNorm
	contextCost := w.ContextMismatch * b.ContextNorm
	affinity := -(w.PrefixAffinity * b.AffinityNorm)

	// decode 负载四项。权重为 0 时它们的贡献恒为 0（不依赖信号是否有效，
	// 因为 0 乘以任何有限数都是 0），这就是"向后兼容"的实现保证。
	tpot := w.TPOT * b.TPOTNorm
	decodeQueue := w.DecodeQueue * b.DecodeQueueNorm
	decodeTokens := w.DecodeTokens * b.DecodeTokensNorm
	longRequest := w.LongRequest * b.LongRequestNorm

	// 错误率作为乘性惩罚而非加性因子。
	//
	// 理由：错误率高说明这个节点正在出问题，无论它当前多空闲都不该派流量。
	// 加性因子会被"很空闲"这一项抵消掉，乘性惩罚才能保证错误率高的节点
	// 在任何情况下都被压到后面。
	errPenalty := 1.0 + 2.0*clamp01(v.Signals.EWMAErrorRate)

	// Keep the original addition order, without reading diagnostic maps back
	// into the routing calculation for every candidate.
	base := gpu + concurrency + ttftCost + queue + contextCost + affinity +
		tpot + decodeQueue + decodeTokens + longRequest

	// 归一化到 0~1 便于跨配置比较（权重和可能不为 1）。
	// 归一化放在乘性惩罚之前，保证"错误率翻倍则成本翻倍"这一语义清晰。
	if sum := w.Sum(); sum > 0 {
		base /= sum
	}

	cost := base * errPenalty
	b.Contribution = map[string]float64{
		"gpu": gpu, "concurrency": concurrency, "ewma_ttft": ttftCost,
		"queue": queue, "context": contextCost, "affinity": affinity,
		"ewma_tpot": tpot, "decode_queue": decodeQueue,
		"decode_tokens": decodeTokens, "long_request": longRequest,
		"error_penalty": cost - base,
	}
	if prefillEnabled {
		// Fixed-size input blocks give the same cost to a pending long request
		// regardless of the length of the request currently being routed.
		const prefillBlockTokens = 512
		pending := max(float64(prefillInflight), float64(prefillTokens)/prefillBlockTokens)
		penalty := scfg.PrefillBurstCost * pending
		cost += penalty
		b.Contribution["prefill_burst"] = penalty
	}

	// 迟滞：给当前已承载流量的节点一点优势，减少决策抖动。
	if scfg.HysteresisBonus > 0 && v.Signals.Concurrency > 0 {
		cost -= scfg.HysteresisBonus
	}

	// 探索奖励：长时间没被选中（因此没有新样本）的实例获得一点成本优势。
	//
	// 为什么必须有这一项：一个实例一旦因为某个原因失宠（EWMA 偏高、
	// 刚被熔断过、启动晚了），它就收不到流量；收不到流量就没有新样本；
	// 没有新样本，它的 EWMA 就一直是那个偏高的旧值——于是它永远失宠。
	//
	// 现实表现就是"两个同规格实例，一个忙死一个闲着"，整体 P99 变差
	// （实测中确曾出现 70/30 的倾斜）。
	//
	// 探索奖励打破这个闭环：越久没被采样，优势越大，最终会被选中一次；
	// 一旦选中并产生新样本，EWMA 就会更新，评估回到真实水平。
	// 幅度刻意很小（默认 0.02，约为成本满量程的 2%），
	// 只够把长期被忽略的节点拉回竞争，不会干扰正常的负载判断。
	if scfg.ExplorationBonus > 0 && !v.Signals.LastSampleAt.IsZero() {
		idle := time.Since(v.Signals.LastSampleAt)
		if idle > stalenessGrace {
			// 归一化到 [0,1]，超过探索窗口即给满额奖励。
			ratio := float64(idle-stalenessGrace) / float64(explorationWindow)
			if ratio > 1 {
				ratio = 1
			}
			cost -= scfg.ExplorationBonus * ratio
			b.ExplorationBonus = scfg.ExplorationBonus * ratio
		}
	}

	b.Cost = cost
	if scfg.SoftPD.Enabled {
		b.softPD = scoreSoftPD(scfg.SoftPD, sc.promptTokens, prefixCoverage, v, b.EffectiveInflight)
	}
	if scfg.Strategy == StrategyFirstToken {
		b.Cost = firstTokenCost(b.RawTTFTMS, stats.MedianTTFTMS, scfg.TTFTNormalizeMS)
		if v.Signals.EWMASamples > 0 && v.Signals.EWMATTFTMS > 0 &&
			!math.IsNaN(v.Signals.EWMATTFTMS) && !math.IsInf(v.Signals.EWMATTFTMS, 0) {
			// Missing fresh traffic must not make a known slow node look fast.
			observed := firstTokenCost(v.Signals.EWMATTFTMS, b.Cost, scfg.TTFTNormalizeMS)
			b.Cost = math.Max(b.Cost, observed)
			b.TTFTSignalValid = true
			if !v.Signals.LastSampleAt.IsZero() {
				b.TTFTSignalAgeMS = math.Max(0, float64(time.Since(v.Signals.LastSampleAt))/float64(time.Millisecond))
			}
		}
		b.CostUnit = "ms"
		b.PredictedTTFTMS = b.Cost
	}
	return b
}

// clamp01 把值限制到 [0,1]。
func clamp01(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
