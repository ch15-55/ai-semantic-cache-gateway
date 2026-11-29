// 模块边界声明
// 职责 按候选顺序提交原子准入并记录派发结果。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"slices"
	"time"

	"maas-smart-gateway/internal/registry"
)

// Only replicas rejected by local queue gates are eligible for this fallback.
// Every fallback still passes the shared hard concurrency limit.
func (s *Scheduler) reserveAdmissionFallback(cfg Config, decision *Decision, gateOnly []registry.InstanceView,
	stats registry.ClusterStats, class OutputClass, workTokens int, affinityKey string, logDecisions bool, slo *sloDispatch,
) (registry.InstanceView, *Decision, *Lease) {
	if !cfg.Admission.Enabled || cfg.Admission.Fallback == AdmissionFallbackOff {
		return registry.InstanceView{}, nil, nil
	}
	remaining := gateOnly
	for len(remaining) > 0 {
		view, work, ok := s.admissionFallback(remaining, stats, cfg)
		if !ok {
			break
		}
		req := reserveRequest{
			Capacity: view.PrepareCapacityAdmission(), InstanceID: view.ID, CheckBreaker: true,
			MaxConc: cfg.MaxConcurrencyPerInstance, RequiredTokens: int64(workTokens),
			TokenBudget: tokenBudgetFor(cfg, class), Class: class, PrefixKey: affinityKey, slo: slo,
		}
		out := s.tryReserveDispatch(req, decision.Model, cfg.MaxConcurrencyPerInstance)
		if out.sloHeld {
			decision.SLOHeadroom = true
			return registry.InstanceView{}, decision, nil
		}
		if !out.OK {
			decision.Rejected = append(decision.Rejected, Rejected{
				InstanceID: view.ID, Reason: out.Reason, Detail: out.Detail,
				Stage: RejectStageReserve, Gate: out.Gate, Dimension: out.Dimension,
			})
			if !out.globalRejected || len(remaining) == 1 {
				break
			}
			remaining = slices.DeleteFunc(slices.Clone(remaining), func(v registry.InstanceView) bool { return v.ID == view.ID })
			continue
		}

		decision.Chosen = view.ID
		if cfg.SoftPD.Enabled {
			decision.SoftPDRole = softPDFallback
		}
		decision.Cost = work.Score
		decision.CostUnit = "capacity"
		decision.Strategy = strategyFallbackLeastPressure
		if cfg.Admission.Fallback == AdmissionFallbackP2C {
			decision.Strategy = strategyFallbackP2C
		}
		decision.FallbackBypassedGates = true
		decision.OutputPoolBudget = req.TokenBudget
		for _, candidateView := range gateOnly {
			candidateCost := s.capacityScoreOf(candidateView, stats, cfg.Capacity, false).Score
			if candidateView.ID == view.ID {
				candidateCost = work.Score
			}
			decision.Candidates = append(decision.Candidates, ScoreBreakdown{
				InstanceID: candidateView.ID, BackendIdentityGeneration: candidateView.IdentityGeneration, Cost: candidateCost, CostUnit: "capacity",
			})
		}
		s.totalDecisions.Add(1)
		if cfg.FairShare.Enabled {
			s.fairShareCommit(view.ID, class)
		}
		decision.DecidedAt = time.Now()
		decision.Capacity = req.Capacity
		picked, decided, lease, _ := s.finishPick(view, decision, req.RequiredTokens, class, out)
		if logDecisions {
			attachDecisionInputs(decision, gateOnly)
		}
		return picked, decided, lease
	}
	return registry.InstanceView{}, nil, nil
}

func (s *Scheduler) reserveCandidates(cfg *Config, class OutputClass, workTokens int,
	decision *Decision, candidates []registry.InstanceView, scored []ScoreBreakdown, preferred ScoreBreakdown,
	budgetByInstance map[string]AdmissionBudget, load *schedLoad, pickState *modelPickState,
	spillPlan prefixSpillPlan, affinityKey, prefixKey, strategy, firstTokenProbeID string,
	firstTokenMode, serviceMode, recheckPrefill, logDecisions bool, slo *sloDispatch,
) (registry.InstanceView, *Decision, *Lease, error) {
	// ---------- 第三阶段：原子准入 ----------
	//
	// 为什么必须把"检查并发上限"和"占住名额"合成一个原子步骤：
	//
	//	硬过滤里的并发检查是**读**，reserve 是**写**。两者之间隔着打分与
	//	排序，中间有可观的时间窗。一批并发决策会在这个窗口里
	//	**同时读到同一个旧值、同时通过检查**，然后一起 reserve——
	//	于是全部被接纳，实例并发冲到上限之上。
	//
	//	实测证据：3 个实例、上限 8、100 个并发 goroutine，
	//	仅靠"先检查后预留"时并发峰值达到 10~13（上限的 1.25~1.6 倍）。
	//	这不是理论问题：超卖直接变成后端的排队深度，而排队正是 P99 的主要来源。
	//
	// 现在的顺序：按成本从低到高**依次尝试原子预留**，第一个成功的就是选中者。
	// 首选仍是原来的最低成本（或 tie-break 结果），它失败时自然退到次优——
	// 这比"直接拒绝"更好：容量还在别的实例上，没必要让请求失败。
	//
	// Token 预算的检查与并发检查必须在**同一个原子步骤**里完成，
	// 理由与上面完全相同：硬过滤阶段读到的 tokens_inflight 是**读**，
	// 而一批几乎同时到达的长请求会同时读到"预算还剩一点"，
	// 然后一起涌进同一个实例，把 Token 工作量撑到预算之上——
	// 而且撑上去之后要靠进度回调才慢慢降下来，过载状态会持续很久。
	maxConc := cfg.MaxConcurrencyPerInstance
	requiredWork := int64(workTokens)
	tokenBudget := tokenBudgetFor(*cfg, class)
	decision.OutputPoolBudget = tokenBudget
	// 第 8 项：三项准入预算必须与并发名额、Token 预算、Token 速率在
	// **同一个原子步骤**里判定。只在硬过滤里读一遍是不够的：读检查与
	// 预留之间隔着打分与排序，一批并发决策会同时读到"还没到预算"，
	// 然后一起把工作量灌进去——这正是禁止事项 12 在准入维度上的形态。
	// A slow node must get a trial even while its pre-ejection cost is high.
	// The trial still passes the normal policy filters and final reservation.
	if load.inferenceProbeEligible {
		for _, v := range candidates {
			if v.Breaker != registry.BreakerHalfOpen || !v.ProbeOnly || v.ProbeInFlight {
				continue
			}
			for _, row := range scored {
				if row.InstanceID == v.ID {
					preferred = row
					break
				}
			}
			break
		}
	}
	admissionBudget := cfg.Admission.BudgetFor(preferred.InstanceID)
	// Try the preference once, then the existing sorted rows. Copying another
	// full diagnostic table here cost tens of KB for every 32-node decision.
	skippedForWarmup := false
	attempts := len(scored)
	if spillPlan.holdCold && spillPlan.allowIdleFallback {
		// Only try held cold nodes after the regular candidates fail admission.
		attempts += len(scored)
	}
	for i := -1; i < attempts; i++ {
		c := preferred
		idleFallback := i >= len(scored)
		switch {
		case idleFallback:
			c = scored[i-len(scored)]
			if c.prefixObserved || c.InstanceID == spillPlan.warming || c.EffectiveInflight != 0 || c.RawQueue != 0 {
				continue
			}
		case i >= 0:
			c = scored[i]
			if c.InstanceID == preferred.InstanceID {
				continue
			}
		}
		if !c.prefixObserved && (spillPlan.warmLimitReached || spillPlan.holdCold && c.InstanceID != spillPlan.warming) && !idleFallback {
			skippedForWarmup = true
			continue
		}
		warming := !c.prefixObserved && (spillPlan.hasWarmReplica || idleFallback)
		req := reserveRequest{
			InstanceID:      c.InstanceID,
			CheckBreaker:    true,
			AllowProbe:      load.inferenceProbeEligible,
			MaxConc:         maxConc,
			RequiredTokens:  requiredWork,
			TokenBudget:     tokenBudget,
			Admission:       admissionBudget,
			Class:           class,
			PrefixKey:       prefixKey,
			AdmissionOn:     cfg.Admission.Enabled,
			checkPrefill:    recheckPrefill && len(scored) > 1 && cfg.Strategy == StrategyWeightedCost && cfg.PrefillBurstCost > 0,
			prefillReserved: load.reserved[c.InstanceID],
			prefillCount:    c.PrefillInflight,
			prefillTokens:   c.PrefillTokens,
			slo:             slo,
		}
		if s.reg != nil && s.reg.CapacityObserverEnabled() {
			for _, v := range candidates {
				if v.ID == c.InstanceID {
					req.Capacity = v.PrepareCapacityAdmission()
					break
				}
			}
		}
		// 按实例取预算：Overrides 是按实例声明的，用首选的预算去判别的实例
		if i == -1 && c.InstanceID == firstTokenProbeID {
			req.MaxConc = 1
		}
		// 会让"我给 mock-a 配了 6 条流"对 mock-a 之外的候选也生效。
		//
		// **优先用硬过滤阶段算出的那份生效预算**（含动态并发与尾保护），
		// 而不是在这里重算一遍：重算会让"读检查"与"原子判定"看到两个
		// 不同的槽位数——而控制器的槽位在两次调用之间就会被推进。
		if b, ok := budgetByInstance[c.InstanceID]; ok {
			req.Admission = b
			req.AdmissionOn = true
		} else if cfg.Admission.Enabled {
			req.Admission = cfg.Admission.BudgetFor(c.InstanceID)
		}
		var warmup *prefixWarmup
		if warming {
			warmup = pickState.claimWarmup(affinityKey, c.InstanceID, idleFallback, !spillPlan.hasAvailableWarm)
			if warmup == nil {
				skippedForWarmup = true
				continue
			}
		}
		out := s.tryReserveDispatch(req, decision.Model, maxConc)
		if !out.OK && warmup != nil {
			warmup.finished.Store(true)
		}
		if out.sloHeld {
			decision.SLOHeadroom = true
			return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
		}
		if out.prefillChanged {
			return registry.InstanceView{}, nil, nil, errPrefillChanged
		}
		if out.OK {
			decision.Capacity = req.Capacity
			decision.Chosen = c.InstanceID
			decision.SoftPDRole = c.softPD.decisionRole()
			decision.PrefixQueueSpill = warming || spillPlan.pressured && c.InstanceID != spillPlan.primary
			decision.Cost = c.Cost
			decision.Strategy = strategy
			if firstTokenMode {
				if firstTokenProbeID != "" && c.InstanceID != firstTokenProbeID {
					decision.Strategy = "first_token_capacity_fallback"
				}
				decision.PredictedTTFTMS = c.PredictedTTFTMS
			}
			if out.Probe != nil {
				decision.Strategy = "outlier_inference_probe"
			}
			// 服务曲线：把**实际派发对象**的预测/预算/松弛读数写到决策层。
			//
			// 写在这里而不是写"评分首选"的读数：`Decision.Cost` 与
			// `Decision.Chosen` 都描述实际派发对象，三处口径必须一致，
			// 否则访问日志里"预测值"与"选中的是谁"会对不上。
			if serviceMode || (cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled) {
				decision.PredictedTTFTMS = c.PredictedTTFTMS
				decision.PredictedTPOTMS = c.PredictedTPOTMS
				decision.TTFTBudgetMS = c.TTFTBudgetMS
				decision.TPOTBudgetMS = c.TPOTBudgetMS
				decision.TTFTSlackMS = c.TTFTSlackMS
				decision.TPOTSlackMS = c.TPOTSlackMS
				decision.ViolationReason = c.ViolationReason
				decision.SignalConfidence = c.SignalConfidence
				decision.PrefixSavingTokens = c.PrefixSavingTokens
				decision.ProjectedDecodeLoad = c.ProjectedDecodeLoad
				decision.ProjectedDecodeTokens = c.ProjectedDecodeTokens
				decision.ProjectedActiveStreams = c.ProjectedActiveStreams
				decision.ServiceCurveSource = c.ServiceCurveSource
				decision.TPOTCaliber = c.TPOTCaliber
				decision.ConservativeTTFTMS = c.ConservativeTTFTMS
				decision.TTFTUnderestimateQMS = c.TTFTUnderestimateQMS
				decision.TTFTResidualSamples = c.TTFTResidualSamples
				decision.TTFTResidualSource = c.TTFTResidualSource
				decision.TTFTSignalAgeMS = c.TTFTSignalAgeMS
				decision.TTFTSignalValid = c.TTFTSignalValid
				decision.TTFTStalePenaltyMS = c.TTFTStalePenaltyMS
				decision.TTFTUncertaintyMS = c.TTFTUncertaintyMS
				decision.TTFTNearBest = c.TTFTNearBest
				decision.PredictionGuardMode = c.PredictionGuardMode
				decision.PredictionGuardReason = c.PredictionGuardReason
			}
			s.totalDecisions.Add(1)
			// 第 9 项：赤字只在**真正派发成功**时扣减。
			// 用首选去扣会让"没派发出去的实例被记一次超发"，份额随之漂移。
			if cfg.FairShare.Enabled {
				s.fairShareCommit(c.InstanceID, class)
			}
			// 回查选中实例的完整信息。
			for _, v := range candidates {
				if v.ID == c.InstanceID {
					decision.DecidedAt = time.Now()
					s.finishDecodeGuardDecision(decision, c.InstanceID, decision.DecidedAt)
					picked, decided, lease, err := s.finishPick(v, decision, requiredWork, class, out)
					if lease != nil {
						lease.prefixWarmup = warmup
					}
					if logDecisions {
						attachDecisionInputs(decision, candidates)
					}
					return picked, decided, lease, err
				}
			}
			out.Probe.Cancel()
			if slo != nil && slo.gold {
				slo.state.mu.Lock()
				slo.state.goldActive--
				slo.state.mu.Unlock()
			}
			out.distributed.release()
			if warmup != nil {
				warmup.finished.Store(true)
			}
			s.releaseReservation(c.InstanceID, requiredWork, LaneOf(class))
			break
		}
		// 预留失败的原因可能是并发上限、Token 预算、Token 速率，
		// 也可能是第 8 项的三项准入预算。它们的 detail 必须能区分——
		// 只看"预留失败"四个字无法判断该扩并发、该削峰还是该放宽速率。
		//
		// Stage 标为 reserve：它与硬过滤的剔除在指标上必须分开，
		// 否则"这个实例现在不该接"与"它刚刚被抢走了名额"会混成一类。
		decision.Rejected = append(decision.Rejected, Rejected{
			InstanceID: c.InstanceID,
			Reason:     out.Reason,
			Detail:     out.Detail,
			Stage:      RejectStageReserve,
			Gate:       out.Gate,
			Dimension:  out.Dimension,
		})
	}

	s.filteredOut.Add(1)
	if skippedForWarmup || blockedByCapacity(decision.Rejected) {
		return registry.InstanceView{}, decision, nil, ErrAllAtCapacity
	}
	return registry.InstanceView{}, decision, nil, ErrNoEndpoint
}
