// 模块边界声明
// 职责 硬过滤、策略选择与候选排序编排。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"time"

	"maas-smart-gateway/internal/registry"
)

func (s *Scheduler) pickPrepared(model string, body []byte, pool PDPool, exclude map[string]bool, cfg Config, logDecisions bool,
	weights Weights, class OutputClass, needTokens, expectedOutput, requiredTokens, workTokens int,
	affinityKey string, pressureAffinity func(string, float64) float64, continuationInstance string, recheckPrefill bool,
	decision *Decision, scoreBuffer *[]ScoreBreakdown, slo *sloDispatch,
) (registry.InstanceView, *Decision, *Lease, error) {
	*decision = Decision{
		Model:                model,
		Candidates:           []ScoreBreakdown{},
		Rejected:             []Rejected{},
		PromptTokens:         needTokens,
		ExpectedOutputTokens: expectedOutput,
		RequiredTokens:       int64(workTokens),
		CostUnit:             "cost",
		OutputClass:          class.String(),
	}

	queuePressure := cfg.AffinityQueueSoftLimit > 0 || cfg.AffinityQueueSoftRatio > 0
	load := s.captureSchedLoad()

	views := s.reg.RoutingInstances(model)
	if pool != PDAny {
		kept := views[:0]
		for _, view := range views {
			if pool.Matches(view.Role) {
				kept = append(kept, view)
			}
		}
		views = kept
	}
	if cfg.Strategy == StrategyWeightedCost {
		load.setConcurrencyScale(views)
	}
	clusterViews := views
	if len(exclude) > 0 {
		kept := make([]registry.InstanceView, 0, len(views))
		for _, v := range views {
			if exclude[v.ID] {
				continue
			}
			kept = append(kept, v)
		}
		views = kept
	}
	if len(views) == 0 {
		return registry.InstanceView{}, nil, nil, ErrNoEndpoint
	}
	var pickState *modelPickState
	if cfg.Strategy == StrategyWeightedCost && queuePressure && affinityKey != "" {
		pickState = s.modelPickState(model)
	}

	load.inferenceProbeEligible = shortInferenceProbeRequest(views, body, needTokens, class, cfg)
	if cfg.KVClusterLimit > 0 {
		if pressure, measured := s.clusterKVPressure(clusterViews, load, cfg.KVCapacityTokens); measured && pressure >= cfg.KVClusterLimit {
			detail := fmt.Sprintf("集群有效 KV 压力 %.2f 达到 %.2f", pressure, cfg.KVClusterLimit)
			for _, view := range views {
				if view.Healthy && view.Breaker == registry.BreakerClosed {
					decision.Rejected = append(decision.Rejected, Rejected{InstanceID: view.ID, Reason: ReasonCapacityGate, Detail: detail})
				}
			}
			if len(decision.Rejected) > 0 {
				s.filteredOut.Add(1)
				return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
			}
		}
	}

	// 集群统计在硬过滤**之前**算：过载门要拿 TPOT 中位数做基准，
	// 而它属于第一阶段判定的一部分。TTFT / TPOT / prefill 三个基准
	// 都只统计**新鲜**样本，理由见 freshMedian* 的说明。
	// 用上面刚取到的 views，避免 Stats 再把 32 份快照（含 TPOT 窗口）复制一遍。
	stats := registry.StatsFromViews(clusterViews)
	stats.MedianTTFTMS = freshMedianTTFT(views, stats.MedianTTFTMS)
	decision.ClusterMedianTTFTMS = stats.MedianTTFTMS
	stats.MedianTPOTMS = freshMedianTPOT(views, stats.MedianTPOTMS)
	clusterPrefill := freshMedianPrefill(views, 0)

	// ---------- 第一阶段：硬过滤 ----------
	//
	// **五个容器全部惰性分配**（热路径复核点名的一处开销）：原来的写法
	// 即使对应的机制全部关闭（默认配置）也会在每次 `Pick` 上分配
	// `overloadEval` / `overloadState` / `gateOnly` / `controlByInstance` /
	// `budgetByInstance` 五个容器。契约说的是"关闭时一次都不读"——读确实
	// 不发生，但**分配发生了**，而分配发生在每一次请求上（N=2 时这五个
	// map 的代价超过排序本身）。改成按需创建之后，"关闭时不分配"成为
	// 可复核的性能承诺，对开启的路径没有语义变化：nil map 的读、len 与
	// range 都与空 map 等价，写入前统一判空创建。
	// Baselines above already consumed the full snapshot. Affinity override
	// and prefix warmth evidence still need the unfiltered set.
	trackPrefixWarmth := cfg.AffinityQueueSpill.StickySecondary && affinityKey != "" &&
		pressureAffinity != nil && needTokens >= cfg.AffinityQueueSpill.MinReusedTokens
	candidates := views[:0]
	if cfg.AffinityOverride.Enabled || trackPrefixWarmth {
		candidates = make([]registry.InstanceView, 0, len(views))
	}
	var overloadEval map[string]overloadSignals
	var overloadState map[string]OverloadState
	// gateOnly 收集"只被准入门挡住"的候选，供回退策略使用。
	//
	// 这个集合必须只装**仅因准入门**被剔除的实例：一旦混进不健康或已熔断的
	// 实例，回退就会把一个坏节点重新放回候选集——那正是 ErrNoEndpoint/
	// ErrAllAtCapacity 分离要防的事（把过载报成故障、把故障当成过载）。
	var gateOnly []registry.InstanceView
	// pickNow 是本次决策的统一时刻。三个控制器（KV 迟滞、AIMD、尾保护）
	// 与冷却判定共用它：各自 time.Now() 会让同一次决策内部的时间基准
	// 前后不一致，冷却期在边界上就会多算或少算一次。
	pickNow := time.Now()
	// controlByInstance 记录本次决策对每个候选的控制器判定与**生效预算**。
	//
	// 它必须被原子预留路径复用（见下方 order 循环）：读检查与预留各算一遍
	// 必然分叉，而分叉的症状正是"过滤时说还装得下、预留时又说装不下"。
	var controlByInstance map[string]controlVerdict
	var budgetByInstance map[string]AdmissionBudget
	contextRejected := 0
	for _, v := range views {
		if reason, detail, drop := s.hardFilterLoaded(v, requiredTokens, cfg.ContextHardRatio, load); drop {
			if reason == ReasonContextFull {
				contextRejected++
			}
			decision.Rejected = append(decision.Rejected, Rejected{
				InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
			})
			continue
		}
		// 长短请求分池：超长档的独立实例池与严格 Token 配额。
		//
		// 它排在基础硬过滤之后、过载门**之前**：池是拓扑约束
		// （"这个实例根本不属于该池"），负载约束次之；而且过载门会推进
		// 带记忆的状态机，让一个不属于该池的实例被推进状态机是无意义的扰动。
		//
		// 与过载门的关系是**协同而不是重复**：拥塞态"只接短请求"仍然由
		// 过载门（`CongestedMaxOutputTokens`，默认 256，与分池的中/长档
		// 边界同口径）负责，分池一律不判断"实例忙不忙"——
		// 两处各写一遍同一件事，必然会在某次改动里分叉。
		if cfg.OutputPools.Enabled {
			if reason, detail, drop := poolVerdict(v, s.effectiveTokensInflightFrom(v, load), class, cfg.OutputPools); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// 三级过载门：加权评分只能"少选"，这里是"禁止选"。
		// 它排在基础硬过滤之后——一个不健康或已熔断的实例不该推进
		// 过载状态机，"它坏了吗"与"它忙吗"是两件不同的事。
		if cfg.Overload.Enabled {
			var sig overloadSignals
			reason, detail, drop := s.overloadVerdict(v, stats, expectedOutput, cfg, &sig)
			if overloadEval == nil {
				overloadEval = make(map[string]overloadSignals, len(views))
				overloadState = make(map[string]OverloadState, len(views))
			}
			overloadEval[v.ID] = sig
			overloadState[v.ID] = s.overloadStateOf(v.ID)
			if drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// KV 压力硬过滤（第 7 项）：到临界值直接把实例移出候选集，
		// 而不是在混合评分里轻微扣分——混合评分只能"少选"它，
		// 只要它的分数仍是全场最低，流量终究会灌进去。
		//
		// 只在 capacity_aware 策略下生效：这是第 7 项改造的一部分，
		// 与"改准则"这件事捆在一起，避免出现"用着加权成本、却被
		// 一条新硬过滤悄悄改变候选集"的不可解释状态。
		if cfg.Strategy == StrategyCapacityAware {
			if reason, detail, drop := s.kvPressureVerdict(v, cfg.Capacity, true); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: reason, Detail: detail, Stage: RejectStageFilter,
				})
				continue
			}
		}
		// 真正的网关准入（第 8 项）：queue gate 与 capacity gate **分开**。
		//
		// 排在过载门之后、打分之前：过载门回答的是"这个实例还能不能接活"
		// （带迟滞的综合判定），准入门回答的是"按这台自己的预算，现在还
		// 塞得进吗"。两者判定对象不同，因此都不重复实现对方。
		//
		// 生效预算由 effectiveAdmissionBudget 合成（配置预算 ⊕ 动态并发 ⊕
		// 尾保护），并且**同一份预算**会被用到下面的原子预留上：两处各自
		// 算一遍必然分叉，症状是"过滤时说还装得下、预留时又说装不下"。
		if budget, cv, active := s.effectiveAdmissionBudget(v, cfg, pickNow, true); active {
			if controlByInstance == nil {
				controlByInstance = make(map[string]controlVerdict, len(views))
				budgetByInstance = make(map[string]AdmissionBudget, len(views))
			}
			controlByInstance[v.ID] = cv
			budgetByInstance[v.ID] = budget
			if gateReason, gateDetail, gate, dim, drop := s.admissionVerdict(v, cfg, budget, class); drop {
				decision.Rejected = append(decision.Rejected, Rejected{
					InstanceID: v.ID, Reason: gateReason, Detail: gateDetail,
					Stage: RejectStageFilter, Gate: gate, Dimension: dim,
				})
				if cfg.Admission.Fallback != AdmissionFallbackOff && budget.MaxWaitingRequests > 0 {
					// 只有**被配置的 queue gate** 挡住时才允许回退放宽：
					// 动态并发与尾保护的结论是"这台现在真的不能再接"，
					// 用回退把它们绕过去等于取消整个控制回路。
					gateOnly = append(gateOnly, v)
				}
				continue
			}
		}
		candidates = append(candidates, v)
	}
	decision.FallbackGatedInstances = len(gateOnly)
	if cfg.InputIsolation.Enabled {
		kept, extra := s.applyInputIsolation(candidates, needTokens, stats, cfg, load)
		if len(extra) > 0 {
			decision.Rejected = append(decision.Rejected, extra...)
		}
		candidates = kept
		decision.InputClass = InputClassShort
		if needTokens >= cfg.InputIsolation.InputTokenThreshold {
			decision.InputClass = InputClassLong
		}
	}

	// ---------- TTFT / TPOT 双池：资源隔离 ----------
	//
	// 放在输入隔离之后：两者都是"把候选限制在某个集合里"的过滤，
	// 先做输入隔离再做分池，剔除原因才各自单一（否则一次剔除会同时
	// 背上两个原因，指标上无法回答"是长度把它挡住的还是池把它挡住的"）。
	//
	// 分池关闭时这一段整体跳过：候选集合、评分与准入都不受影响。
	if cfg.Pools.Enabled {
		poolClass := PoolClassOf(expectedOutput, cfg.Pools)
		kept, extra := s.applyPoolIsolation(candidates, poolClass, cfg, load)
		if len(extra) > 0 {
			decision.Rejected = append(decision.Rejected, extra...)
		}
		candidates = kept
		decision.PoolClass = poolClass
	}

	if len(candidates) == 0 {
		if view, decided, lease := s.reserveAdmissionFallback(cfg, decision, gateOnly, stats, class, workTokens, affinityKey, logDecisions, slo); lease != nil {
			return view, decided, lease, nil
		}
		if decision.SLOHeadroom {
			return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
		}
		s.filteredOut.Add(1)
		if contextRejected == len(views) {
			return registry.InstanceView{}, decision, nil, ErrContextLengthExceeded
		}
		// 区分"后端坏了"与"后端只是忙"。
		//
		// 只要有可承载本请求的副本因容量被挡住，就允许等候容量释放。
		// 详见 ErrAllAtCapacity 的说明。
		if blockedByCapacity(decision.Rejected) {
			return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
		}
		return registry.InstanceView{}, decision, nil, ErrNoEndpoint
	}

	// ---------- 第二阶段：打散与选点 ----------
	//
	// 三种策略共用同一套候选、同一套原子准入，只在"谁更优先"这一步分叉：
	//
	//	weighted_cost        取加权成本分最低（既有行为）
	//	estimated_completion 取预计完成时间最短
	//	capacity_aware       取 work / capacity × kv_pressure_penalty 最小（第 7 项）
	//
	// 为什么要新增后一种：加权评分与 ETA 都把"已有工作量"与"后端消化速度"
	// 压进同一个标量里，于是"8ms/Token 的实例上有 6 条流"与"14ms/Token 的
	// 实例上有 6 条流"会被算成一样忙。work/capacity 把它们分开：
	// 分子只描述"有多少活"，分母只描述"消化得多快"。
	if cap(*scoreBuffer) < len(candidates) {
		*scoreBuffer = make([]ScoreBreakdown, 0, len(candidates))
	}
	scored := (*scoreBuffer)[:0]
	var etaValid map[string]bool
	if cfg.Strategy == StrategyEstimatedCompletion {
		etaValid = make(map[string]bool, len(candidates))
	}
	// 亲和覆盖的跨候选输入：集群 decode 压力中位数只算一次，供全部候选共用。
	//
	// 中位数在硬过滤**之前**用 `views` 计算，与 TTFT / TPOT 中位数的处理
	// 完全一致——基准必须来自同一批实例，否则"相对中位数多少倍"这句话
	// 在过滤前与过滤后会指向两个不同的含义。
	//
	// 未启用时**一次都不算**（Enabled 为 false 时连中位数都不需要）：
	// 这既是性能考虑，也让"关闭时不做任何多余计算"成为可复核的事实。
	ovrCtx := scoreContext{Config: scoreConfigFrom(cfg), ConfigSet: true, OverloadStates: overloadState, Load: load, promptTokens: needTokens, evictionAt: pickNow}
	if cfg.AffinityOverride.Enabled {
		ovrCtx.AffinityOverride.Enabled = true
		ovrCtx.AffinityOverride.MedianPressure, ovrCtx.AffinityOverride.MedianValid =
			s.clusterMedianDecodePressure(views, stats)
		// 第 8 项方案：热点前缀的份额上限需要"本次决策的候选实例数"作分母，
		// 以及"本次请求的前缀标识"作键。两者都只在开关开启时取——
		// 关闭时连前缀哈希都不算（prefixKeyOf 不被调用）。
		ovrCtx.PrefixKey = affinityKey
		ovrCtx.ClusterSize = len(candidates)
	}
	ovrCtx.AffinityKey = affinityKey
	ovrCtx.pressureAffinity = pressureAffinity
	ovrCtx.continuationInstance = continuationInstance
	ovrCtx.softPDLegacyCoverage = s.softPDLegacyCoverage(ovrCtx, body)
	s.applyColdPrefixHint(&ovrCtx, model, body, candidates, pickState, true)
	capacityMode := cfg.Strategy == StrategyCapacityAware
	// 服务曲线 + 双预算 slack（第 11 项）。与 capacityMode 一样是**开关即
	// strategy**：其余三条路径一次都不读 ServiceCurveConfig，因此 OFF 面的
	// 选点与成本分与引入本项之前逐位一致。
	serviceMode := cfg.Strategy == StrategyServiceCurve
	firstTokenMode := cfg.Strategy == StrategyFirstToken
	for _, v := range candidates {
		ovrCtx.affinityRequestLimit = budgetByInstance[v.ID].MaxInflightRequests
		b := s.scoreWith(v, requiredTokens, stats, weights, body, ovrCtx)
		b.PromptTokens = needTokens
		applyInputFirstTokenCost(&b, v, needTokens, cfg)
		b.ExpectedOutputTokens = expectedOutput
		b.OutputClass = class.String()
		b.EffectiveTokensInflight = s.effectiveTokensInflightFrom(v, load)
		b.RawTokensInflight = v.Signals.TokensInflight
		if pool == PDDecode {
			b.Cost = decodeWorkCost(v, b.EffectiveTokensInflight, s.effectiveInflightFrom(v, load), expectedOutput)
			b.CostUnit = "tokens"
		} else if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			s.applyWeightedPredictionGuard(&b, class, cfg.PredictionGuard, pickNow, v.Signals.LastSampleAt, v.Signals.EWMASamples > 0)
		}
		if cfg.Overload.Enabled {
			if ev, ok := overloadEval[v.ID]; ok {
				b.TokenRatio = ev.TokenRatio
				b.TPOTWorsenStreak = ev.WorsenStreak
			}
			b.OverloadState = overloadState[v.ID].String()
		}
		// 动态并发与尾保护的读数（本次决策已由准入门那段推进过一次，
		// 这里只是把它写进明细，**不重复调用控制器**——重复调用会让
		// 冷却判定与连续窗口计数被同一次决策算两遍）。
		if cv, ok := controlByInstance[v.ID]; ok && cv.Enabled {
			b.AdaptiveSlots = cv.Slots
			b.TailGuard = cv.InGuard
			b.TailGuardReason = cv.GuardReason
			b.TailMS = cv.TailMS
			b.BaselineTPOTMS = cv.BaselineMS
			b.TailValid = cv.TailValid
			b.AmplificationGuard = cv.InAmpGuard
			b.AmplificationReason = cv.AmpReason
			if cv.InGuard {
				decision.TailGuardInstances = append(decision.TailGuardInstances,
					v.ID+":"+cv.GuardReason)
			}
			if cv.InAmpGuard {
				decision.AmplificationGuardInstances = append(decision.AmplificationGuardInstances,
					v.ID+":"+cv.AmpReason)
			}
		}
		if cfg.Strategy == StrategyEstimatedCompletion {
			eta := s.estimateEta(v, needTokens, expectedOutput, stats, clusterPrefill, cfg)
			b.EtaMS = clampEta(eta.EtaMS)
			b.EtaQueueMS, b.EtaPrefillMS, b.EtaDecodeMS = eta.QueueMS, eta.PrefillMS, eta.DecodeMS
			b.EtaSource = eta.Source
			b.DecodeCapacity = eta.Capacity
			b.InstantTPOTMS = eta.TPOTMS
			b.InstantTPOTValid = eta.TPOTValid
			etaValid[v.ID] = eta.Valid
		}
		if capacityMode {
			// 第 7 项：用 work/capacity 取代加权成本作为排序键。
			//
			// scoreWith 仍然跑了一遍（它填的是亲和三层缩放、门控、TTFT/TPOT
			// 分量等**解释性**字段，与选点无关），我们只覆盖排序键 `Cost`
			// 与它的单位。这样做的代价是每次决策多算一遍加权成本，
			// 换来的是"capacity_aware 模式下的决策日志依然能回答
			// 亲和为什么被削"——那正是消融实验需要的数据。
			work := s.capacityScoreOf(v, stats, cfg.Capacity, true)
			b.Cost = work.Score
			b.CostUnit = "capacity"
			b.CapacityWork = work.Total
			b.CapacityWorkRunning = work.Running
			b.CapacityWorkWaiting = work.Waiting
			b.CapacityWorkTokens = work.Tokens
			b.CapacityTokensPerSec = work.TokensPerSecond
			b.CapacitySource = work.CapacitySource
			b.CapacityStale = work.CapacityStale
			b.WaitingRequestsSource = work.WaitingSrc
			b.KVPressurePenalty = work.KVPenalty
			b.KVPressureRatio = work.KVRatio
			b.KVPressureValid = work.KVValid
			b.P95TPOTMS = work.P95TPOTMS
			b.PredictedWaitMS = work.PredictedWaitMS
			b.Uncertainty = work.Uncertainty
		}
		if serviceMode {
			// ---- 服务曲线与双目标预测（第 11 项）----
			//
			// 三个自变量一起读：
			//
			//	projected_decode_load     投影 Token 工作量（含本次请求）
			//	projected_decode_tokens   投影在途输出 Token（含本次预计输出）
			//	projected_active_streams  投影解码流数（含本次请求）
			//
			// 预测用的基准 TPOT、拐点与斜率都取**该实例该档**的窗口观测，
			// 因此快慢实例可以有完全不同的拐点——这正是"服务曲线"取代
			// 一个集群级常数（EWMA TPOT）的意义所在。
			cell, cellOK := s.ServiceCellFor(v.ID, class)
			proj := s.projectService(v, stats, cell, cellOK,
				needTokens, expectedOutput, workTokens, 0, clusterPrefill, cfg)
			b.PredictedTTFTMS = proj.PredictedTTFTMS
			b.PredictedTPOTMS = proj.PredictedTPOTMS
			b.PredictedQueueWaitMS = proj.QueueWaitMS
			b.PredictedPrefillMS = proj.PrefillMS
			b.ShadowPredictedQueueWaitMS = proj.ShadowPredictedQueueWaitMS
			b.QueuePredictionSource = proj.QueuePredictionSource
			b.QueueModelConfidence = proj.QueueModelConfidence
			b.QueueModelKneePressure = proj.QueueModelKneePressure
			b.QueueModelSlopeMSPerPressure = proj.QueueModelSlopeMSPerPressure
			b.QueueModelSamples = proj.QueueModelSamples
			b.QueueModelValid = proj.QueueModelValid
			b.ProjectedDecodeLoad = proj.ProjectedLoad
			b.DecodeLoadComparison = proj.DecodeLoadComparison
			b.ProjectedDecodeTokens = proj.ProjectedTokens
			b.ProjectedActiveStreams = proj.ProjectedStreams
			b.KneeConcurrency = proj.Knee
			b.ServiceAmplification = proj.Amplification
			b.SignalConfidence = proj.Confidence
			b.ServiceCurveSource = proj.TPOTSource
			b.TPOTCaliber = proj.TPOTCaliber
			b.ServiceCellSamples = proj.CellSamples
			s.applyPredictionGuard(&b, class, cfg.PredictionGuard, pickNow, cell, cellOK)
			if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
				capacity := s.capacityOf(v, stats, cfg.Capacity, pickNow, true)
				b.PredictionGuardCapacityTokensPS = capacity.TokensPerSecond
				b.PredictionGuardCapacitySource = capacity.Source
				b.PredictionGuardCapacityValid = capacity.TokensPerSecond > 0 && !capacity.Stale &&
					(capacity.Source == "fresh" || capacity.Source == "last")
				if !b.PredictionGuardCapacityValid && b.PredictionGuardReason != "" {
					b.PredictionGuardReason = "conservative_ttft_enforced_capacity_unavailable"
				}
			}
			// 前缀节省 Token：**门控后**口径（缺陷 A4 的修复）。
			//
			// 口径说明：M9 的 AffinityProvider 只给 0~1 的亲和度，不给
			// token 数；后端的前缀命中计数器是**实例级累计值**、不带档位，
			// 因此这里只能用"亲和度 × 输入 Token"作为可省输入量的估计。
			//
			// ⚠️ 这里的亲和度必须是**门控后**的 `AffinityNorm`（四层缩放的
			// 乘积），不能是未经门控的 `AffinityRaw`：本字段就是 tie 次序
			// 的排序键（`service_curve` 模式下由它定序），用 `AffinityRaw`
			// 会让 `affinity_override.break_ratio` 名义上"打破同前缀堆积"
			// 却对选点顺序零影响。统一由 `TieSavingTokens()` 现算，因此
			// **不存在**可以被赋值成一个未门控值的路径。
			b.PrefixSavingTokens = b.TieSavingTokens()
		}
		scored = append(scored, b)
	}
	if serviceMode && cfg.PredictionGuard.Enabled {
		markPredictionGuardNearBest(scored, cfg.PredictionGuard.UncertaintyMS)
	}
	decision.Candidates = scored

	strategy := "lowest_cost"
	tieStrategy := "tie_break_weighted_random"
	if pool == PDDecode {
		strategy, tieStrategy = "lowest_decode_work", "decode_work_tie_weighted_random"
		decision.CostUnit = "tokens"
	}
	if capacityMode {
		strategy, tieStrategy = strategyLowestCapacity, strategyCapacityTie
		decision.CostUnit = "capacity"
	}
	// 服务曲线模式：先把**按档预算**推导出来并填进每个候选
	// （预算缺失时退化为候选参考量，来源记在 BudgetSource 上），
	// 排序键 `Cost` 随之变成 max(预测/预算) 的比值。
	if serviceMode {
		strategy, tieStrategy = strategyLowestServiceCurve, strategyServiceCurveTie
		decision.CostUnit = "ratio"
		base := s.baselineFor(class, cfg.ServiceCurve, pickNow, true)
		s.applyBudgets(scored, base, cfg.ServiceCurve)
		if len(scored) > 0 {
			// 全部候选共享同一个预算来源（预算是按档的，不是按实例的），
			// 因此读第一条就够。applyBudgets 可能把来源从 none 改写成
			// candidates，所以必须**在它之后**读。
			decision.BudgetSource = scored[0].BudgetSource
		} else {
			decision.BudgetSource = base.Source
		}
		if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
			applyConservativeTTFTBudgets(scored)
		}
	}
	if firstTokenMode {
		strategy, tieStrategy = "lowest_first_token", "first_token_tie_lowest_inflight"
		decision.CostUnit = "ms"
	}
	etaMode := cfg.Strategy == StrategyEstimatedCompletion && setETACosts(scored, etaValid)
	if etaMode {
		strategy, tieStrategy = "lowest_eta", "eta_tie_break_weighted_random"
		decision.CostUnit = "ms"
	}

	if trackPrefixWarmth && len(scored) < len(views) {
		// An unavailable admission slot does not invalidate observed KV warmth.
		for _, v := range views {
			eligible := false
			for _, row := range scored {
				if row.InstanceID == v.ID {
					eligible = true
					break
				}
			}
			if eligible || !v.Healthy {
				continue
			}
			usage, _ := s.effectiveKVPressure(v, load, cfg.KVCapacityTokens)
			if pressureAffinity(v.ID, usage)*float64(needTokens) >= float64(cfg.AffinityQueueSpill.MinReusedTokens) {
				ovrCtx.filteredWarmReplicas = append(ovrCtx.filteredWarmReplicas, v.ID)
			}
		}
	}
	// Prefix ranking shares only local warmup state. Reserve candidates after
	// releasing it so distributed admission cannot stall unrelated picks.
	var warmupState *modelPickState
	if trackPrefixWarmth && pickState != nil {
		warmupState = pickState
		warmupState.mu.Lock()
	}
	spillPlan := rankPrefixQueueSpill(ovrCtx, warmupState, scored, weights.PrefixAffinity, decision)
	if warmupState != nil {
		warmupState.mu.Unlock()
	}
	applySoftPD(scored, cfg.SoftPD)

	// 找最低成本 / 最短预计完成时间。
	stableSortScores(scored)
	best := scored[0]
	preferredGroup := scored
	if best.ContinuationSticky || queuePressure {
		for i := 1; i < len(scored); i++ {
			if scored[i].ContinuationSticky != best.ContinuationSticky ||
				scored[i].PrefixQueuePreferred != best.PrefixQueuePreferred ||
				scored[i].BackendQueueRank != best.BackendQueueRank {
				preferredGroup = scored[:i]
				break
			}
		}
	}

	// 分差极小时用加权随机打散，避免所有请求同时涌向同一个节点。
	// 这是"抖动"与"稳定"之间的关键平衡点：完全按最低分会在
	// 两个几乎等价的节点间产生确定性偏好，失去负载均衡意义。
	//
	// ETA 模式下 TieEpsilon 按**相对比例**使用（TieEpsilon × 最优 ETA）：
	// 同名的 0.02 在成本分上是绝对差，在毫秒上是 0.02ms——后者小到
	// 任何两次观测的差异都会超过它，等于把打散关掉。
	//
	// 容量感知模式下 TieEpsilon **收窄**（`routing.capacity.tie_epsilon`
	// 默认 0.002，比基础值窄一个数量级）：work/capacity 的量纲与归一化
	// 成本分不同，而 0.02 在该量纲上足以把一个明显更忙的实例拉进抽签池，
	// 于是"明明有更空的节点，请求却被随机打到了忙节点上"。
	epsilon := cfg.TieEpsilon
	if etaMode || firstTokenMode {
		epsilon = cfg.TieEpsilon * best.Cost
	}
	if capacityMode && cfg.Capacity.TieEpsilon > 0 {
		epsilon = cfg.Capacity.TieEpsilon
	}
	if pool != PDDecode && cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
		epsilon = weightedTTFTTieEpsilon(preferredGroup, best.Cost, epsilon, cfg.PredictionGuard)
	}
	// tie 打散与主路径必须用**同一个准则**：两者的排序键都是 `Cost`
	// （加权成本模式下是归一化成本分，预计完成时间模式下是毫秒 ETA，
	// 容量感知模式下是 work/capacity），打散只是把"最低分必胜"放宽成
	// "分差在 epsilon 内按优势加权随机"。
	// 因此这里**不**把 `weights` 传进 tie 路径——按档权重/亲和项已经在
	// 打分阶段通过 Cost 参与比较，再在 tie 阶段用一次等于同一次决策里
	// 混用两套准则（详见 docs/interfaces/routing.md 的 Tie-break 条款）。
	preferred := best
	firstTokenProbeID := ""
	var finishCold func(string)
	if firstTokenMode {
		preferred = firstTokenPreferred(scored, epsilon)
		if preferred.InstanceID != best.InstanceID {
			strategy = tieStrategy
		}
		if probe, ok := firstTokenProbe(scored, epsilon); ok {
			preferred, firstTokenProbeID = probe, probe.InstanceID
			strategy = "first_token_stale_probe"
			if !probe.TTFTSignalValid {
				strategy = "first_token_cold_probe"
			}
		}
	} else if serviceMode {
		// ---- 服务曲线模式的选择顺序（冻结，不得颠倒）----
		//
		//	① 硬过滤已在第一阶段完成（这里只看到活下来的候选）；
		//	② 优先**同时**满足双预算者；
		//	③ 否则取 max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget) 最小者；
		//	④ 平局（比值落在 tie 阈值内）再用 prefix saving / queue wait /
		//	   fair-share 赤字 / 派发份额 / 实例 ID 定序；
		//	⑤ prefix affinity **只是软奖励**：它只在 ④ 里出现，永远不可能
		//	   把一个违约候选提到一个达标候选之前——② 已经把池子分开了。
		//
		// 注意这里**不走** `pickRandomAmongTies`：那条路径的排序键只有
		// `Cost`，而本模式的两个分组（达标 / 违约）需要显式区分，
		// 且 ④ 的定序键是四个业务量而不是随机权重。
		ids := make([]string, 0, len(scored))
		for _, c := range scored {
			ids = append(ids, c.InstanceID)
		}
		fsIn := s.fairShareInputFor(ids, class, cfg.FairShare.Enabled)
		chosen, strat := s.serviceCurveChoose(scored, cfg, fsIn)
		preferred = chosen
		strategy = strat
	} else if pool == PDAny && cfg.Strategy == StrategyWeightedCost && affinityKey == "" &&
		pressureAffinity != nil && weights.PrefixAffinity > 0 && !cfg.SoftPD.Enabled &&
		!cfg.PredictionGuard.Enabled && !cfg.FairShare.Enabled && !cfg.DecodeGuard.Enabled &&
		cfg.MaxConcurrencyPerInstance > 0 && coldReplicaGroup(scored) {
		eligible := coldReplicaEligibility(best, weights, epsilon)
		preferred, finishCold = s.claimColdReplica(model, preferredGroup, eligible)
		if preferred.InstanceID != best.InstanceID {
			strategy = "cold_dispatch_balance"
		}
	} else if len(preferredGroup) > 1 && (preferredGroup[1].Cost-best.Cost) <= epsilon {
		if pool != PDDecode && cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			preferred = s.pickRandomAmongTiesGuarded(preferredGroup, best.Cost, cfg.TieEpsilon, cfg.PredictionGuard)
		} else {
			preferred = s.pickRandomAmongTies(preferredGroup, best.Cost, epsilon)
		}
		strategy = tieStrategy
	}
	// 记录"评分首选"（未经 tie / DRR / 回退改写）与实际派发对象的差别。
	// 两个字段一起构成 M2 侧 predicted_backend 与 redirect 归因的输入。
	decision.Predicted = best.InstanceID
	decision.TieBroken = preferred.InstanceID != best.InstanceID

	// 第 9 项：按「后端 × 输出长度档位」的 DRR 份额约束。
	//
	// 它排在评分与 tie 之后、原子准入之前：**评分决定顺序，DRR 决定份额**。
	// 首选在这一档上的份额还没拿够时 DRR 不做任何事（绝大多数决策走这条
	// 路径），只有首选已经超发时才把它改到额度更足的候选上。
	//
	// ⚠️ **service_curve 模式不走这条"选点后改写"（缺陷 D1 的修复）**。
	//
	// 规范把 fair-share 定为**第三层（比值接近时的平局判据）**，而本段在
	// `serviceCurveChoose` 返回之后**无条件**生效，于是它可以推翻第 ①②③ 层：
	// 实测 42 次预热请求里 **21 次**被改派到双预算**都违约**的实例
	// （`cost=1.42` / `violation_reason=both_over_budget`），而同一次决策的
	// `route_predicted_backend` 指向的是达标的那台（`cost=0.72`）。
	// 也就是说"分层排序本身是对的"，被推翻的是分层。
	//
	// 修复形态：service_curve 模式下 DRR **只作为第四层的一个平局键**参与
	// （`serviceCurveChoose` 的"④ 稳定次序"里的 `dispatched.deficitOf`
	// 赤字降序），因此它**结构上不可能**把一个违约候选提到达标候选之前——
	// ③ 已经把池子分开了，④ 只在池内定序。其余策略（加权成本 / 容量感知 /
	// 预计完成时间）没有预算分层，本段语义**一字未改**。
	if pool != PDDecode && cfg.FairShare.Enabled {
		choice := s.fairShareChoose(preferred.InstanceID, preferredGroup, class, cfg.FairShare)
		if !serviceMode && !firstTokenMode {
			decision.FairShareBucket = choice.Bucket
			decision.FairShareDeficit = choice.Deficit
			if choice.Redirected {
				decision.FairShareRedirected = true
				decision.FairShareFrom = choice.From
				strategy = "fair_share_redirect"
				for _, c := range scored {
					if c.InstanceID == choice.Chosen {
						preferred = c
						break
					}
				}
			}
		} else {
			// 只读归因：选点已经由 ①②③④ 定下，这里**不再改写** `preferred`，
			// 只把被选中者在这一档上的赤字与桶名记进决策，供
			// `?explain=` 与访问日志回答"DRR 当时看到的是什么"。
			//
			// 刻意不填 `FairShareRedirected=true`：在本模式下它恒为 false
			// 才与"DRR 没有改写选点"这一事实一致（该字段是 M2 归因口径的
			// 输入，写反了会把"分层生效"读成"被 DRR 推翻"）。
			decision.FairShareBucket = displayBucket(preferred.InstanceID, class)
			decision.FairShareDeficit = choice.Deficit
		}
	}

	if cfg.DecodeGuard.Enabled {
		// S1's preference is left intact until here. A single guard snapshot
		// and any one redirect are serialized through the original reservation.
		s.guardPickMu.Lock()
		defer s.guardPickMu.Unlock()
		preferred = s.applyDecodeGuard(preferred, candidates, decision, cfg.DecodeGuard)
		if decision.DecodeGuard.Redirected {
			strategy = "s1_decode_guard_redirect"
		}
	}

	view, result, lease, err := s.reserveCandidates(&cfg, class, workTokens, decision, candidates, scored, preferred,
		budgetByInstance, load, pickState, spillPlan, affinityKey, ovrCtx.PrefixKey, strategy,
		firstTokenProbeID, firstTokenMode, serviceMode, recheckPrefill, logDecisions, slo)
	if finishCold != nil {
		finishCold(view.ID)
	}
	return view, result, lease, err
}
