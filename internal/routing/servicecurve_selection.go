// 模块边界声明
// 职责 双预算、分层选点及公平份额排序。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"sort"
)

// ---------------------------------------------------------------- 预算与打分

// costNoBudget 是 service_curve 策略下"**没有任何一维预算可比**"时的排序键。
//
// # 为什么必须存在、且必须有限
//
// 候选行的 `cost` 就是本策略的排序键（`ScoreBreakdown.Cost = MaxSlackRatio`），
// 而它在"按档基线还没预热完 + 候选也拿不到预测值"的**每一个新进程的第一次
// 请求**上都会落到"两个预算都是 0"这一格。修前那一格写的是
// `math.MaxFloat64 / 4`（`+Inf` 的替身），于是第一次请求必然把一个 ~4.5e307
// 的数写进 `cost` 遥测——一个既不可比又不像错的数，会被任何基于 cost 的
// 对比与报告当成真实读数。
//
// # 为什么取 1.0
//
// 比值量纲下 1.0 是"预测恰好等于预算"的分界点，是这一维上语义最中性的**有限**
// 值；而更重要的是：这一格里**全部候选都取同一个值**（`ttftBudget`/`tpotBudget`
// 是每次 `applyBudgets` 对整个候选集算一次），因此第 ③ 步 `max(比值) 最小者`
// 必然平局，选点由第 ④ 步的稳定次序决出——**与修前逐位一致**（修前它们也全是
// 同一个哨兵值）。换句话说：换成有限值只影响遥测，不影响决策。
//
// "这次没有预算"由 `BudgetSource = none`（投影成 `budget_source="unavailable"`）
// 与 `SignalConfidence = invalid` **显式**承载。
const costNoBudget = 1.0

// applyBudgets 把按档预算与松弛量填进候选明细。
//
// 预算缺失时（Source 为 none）用**候选自身预测值的中位数**作为参考量，
// 并把来源记成 candidates。理由：`ratio` 的形态必须保持可比（否则同一次
// 决策里一部分候选有比值、一部分没有），但参考量已经不是达标线，
// 因此 `BudgetSource` 会被标成 candidates 且在报告中单列——这正是
// "样本不足必须显式标出来"的落点。
//
// **预算不可用不等于"没有违约"**：违约原因按冻结枚举 §3 留 `none`
// （"没有观测到违约"），而"无法判定"这件事由 `SignalConfidence`
// （invalid / low）与 `BudgetSource` 承载。§3 是封闭枚举，不得为它新增取值。
func (s *Scheduler) applyBudgets(scored []ScoreBreakdown, base baselineReading, cfg ServiceCurveConfig) {
	ttftBudget := 0.0
	if base.TTFTValid {
		ttftBudget = cfg.TTFTBudgetRatio * base.TTFTP99MS
	}
	tpotBudget := 0.0
	if base.TPOTValid {
		tpotBudget = cfg.TPOTBudgetRatio * base.TPOTP99MS
	}

	source := base.Source
	if ttftBudget <= 0 || tpotBudget <= 0 {
		// 候选参考量：只用**算得出预测值**的候选，算不出的不参与
		// （与 freshMedian* 只统计新鲜样本同一条理由）。
		ttfts := make([]float64, 0, len(scored))
		tpots := make([]float64, 0, len(scored))
		for _, b := range scored {
			if b.PredictedTTFTMS > 0 {
				ttfts = append(ttfts, b.PredictedTTFTMS)
			}
			if b.PredictedTPOTMS > 0 {
				tpots = append(tpots, b.PredictedTPOTMS)
			}
		}
		if ttftBudget <= 0 && len(ttfts) > 0 {
			ttftBudget = cfg.TTFTBudgetRatio * medianOf(ttfts)
		}
		if tpotBudget <= 0 && len(tpots) > 0 {
			tpotBudget = cfg.TPOTBudgetRatio * medianOf(tpots)
		}
		if ttftBudget > 0 || tpotBudget > 0 {
			source = BudgetSourceCandidates
		} else {
			source = BudgetSourceNone
		}
	}

	for i := range scored {
		b := &scored[i]
		b.BudgetSource = source
		b.TTFTBudgetMS = ttftBudget
		b.TPOTBudgetMS = tpotBudget
		b.TTFTSlackMS = ttftBudget - b.PredictedTTFTMS
		b.TPOTSlackMS = tpotBudget - b.PredictedTPOTMS

		ttftOK := ttftBudget > 0 && b.PredictedTTFTMS > 0 && b.PredictedTTFTMS <= ttftBudget
		tpotOK := tpotBudget > 0 && b.PredictedTPOTMS > 0 && b.PredictedTPOTMS <= tpotBudget
		switch {
		case b.SignalConfidence == ConfidenceInvalid:
			// 预测不可用 ⇒ 无法判定违约。留给 none，靠 SignalConfidence
			// 与 BudgetSource 说明"这次没法比较"。
			b.ViolationReason = ViolationNone
		case ttftBudget <= 0 || tpotBudget <= 0:
			b.ViolationReason = ViolationNone
		case !ttftOK && !tpotOK:
			b.ViolationReason = ViolationBothOver
		case !ttftOK:
			b.ViolationReason = ViolationTTFTOver
		case !tpotOK:
			b.ViolationReason = ViolationTPOTOver
		default:
			b.ViolationReason = ViolationNone
		}

		ttftRatio := math.Inf(1)
		if ttftBudget > 0 && b.PredictedTTFTMS > 0 {
			ttftRatio = b.PredictedTTFTMS / ttftBudget
		}
		tpotRatio := math.Inf(1)
		if tpotBudget > 0 && b.PredictedTPOTMS > 0 {
			tpotRatio = b.PredictedTPOTMS / tpotBudget
		}
		// max(比值)：两个目标里更差的那个说了算。用 max 而不是加权和，
		// 是因为"一项目标达标、另一项严重超标"与"两项都略超"对用户是
		// 完全不同的事，加权和会把后者排在前面。
		b.MaxSlackRatio = math.Max(ttftRatio, tpotRatio)
		if math.IsInf(b.MaxSlackRatio, 1) {
			// **没有任何一维可比** ⇒ 不做除法、也不把无界代价写进遥测。
			//
			// 修前这里写的是 `math.MaxFloat64 / 4`（`+Inf` 的替身），后果是在
			// service_curve 模式下**每个进程的第一次请求必然**把一个 ~4.5e307
			// 的荒谬数写进候选行的 `cost`（实测：全新进程第 1 次请求
			// `cost=44942328371557892703631855932926089199517641881461249149729369200789315195007134690147389658191719542885114738378595616058580331722366045692116886675884379246512477644137820519061372522597332236018967127113783485576145809225805737041452139833030837068699456551036180792184544295229824970312601006546031214592.0000`，
			// 而同一次请求的 `ttft_budget_ms` / `tpot_budget_ms` 都是 0 —— 按档
			// 基线还没预热完）。选点本身不受影响（全部候选同为该哨兵 ⇒ 第 ③ 步
			// 平局 ⇒ 由第 ④ 步的稳定次序决出），但它**污染任何基于 cost 的遥测与
			// 对比**，而那正是本轮报告与压测结论要读的数。
			//
			// 取 `costNoBudget`：**有限、有界、且这一格里所有候选同值** ⇒
			// 选点结果与修前**逐位一致**，只是不再吐出一个荒谬数。
			// "这次没有预算"这件事由 `BudgetSource`（`none` ⇒ 投影成
			// `budget_source="unavailable"`）与 `SignalConfidence=invalid`
			// **显式**承载，而不是靠一个巨大的数暗示。
			b.MaxSlackRatio = costNoBudget
		}
		// 排序键与主路径共用 `Cost`：比值量纲。
		b.Cost = b.MaxSlackRatio
		b.CostUnit = "ratio"
	}
}

// serviceCurveChoose 按用户给定的四级顺序在候选里取舍。
//
// 顺序（**严格按此顺序，不得颠倒**）：
//
//	①   硬过滤已经在 Pick 的第一阶段完成（本函数只看到活下来的候选）；
//	①.5 **TTFT 预算硬过滤**：shadow/off 用原预测，enforce 用 conservative TTFT；
//	     只保留「生效首字估计 ≤ 预算」的候选；
//	     若一个都没有则退化为全部候选（绝不返回空集 ⇒ 不会因此 503）；
//	②   在 ①.5 的幸存者里，优先同时满足双预算者；
//	③   否则在这些幸存者里取 max(比值) 最小者；
//	④   平局（比值落在 tie_epsilon 内）再比：
//	     prefix saving 降序 → 预计排队等待升序 → DRR 赤字降序 → 派发份额升序
//	   → 实例 ID 升序（保证可复现）；
//	   ⚠️ 这里的 "prefix saving" 是**门控后**的 `TieSavingTokens()`，
//	   不是未门控的 `PrefixSavingTokens` 字段（缺陷 A4 的修复点）。
//	⑤   前缀亲和只是**软奖励**：它只出现在 ④ 里，永远不可能把一个违约的
//	   候选提到一个达标的候选之前——①.5 与 ② 已经把池子分开了。
//
// ①.5 的由来（2026-09-27，阶段 1 实测）：只有 ② 的双预算偏好时，快实例
// 常因 TPOT 一维超预算而使 ② 选不出人，决策退到 ③ 的弱相对判据，
// 于是 TTFT 预算不再参与决策，慢实例继续接活、池化 P99 被钉在慢副本平台期。
// 把 TTFT 提为硬门之后，慢实例只有在**没有任何**候选满足 TTFT 预算时才会被选。
//
// 返回被选中的候选与命中的策略名。
func (s *Scheduler) serviceCurveChoose(scored []ScoreBreakdown, cfg Config, dispatched *fairShareChooseInput) (ScoreBreakdown, string) {
	if len(scored) == 0 {
		return ScoreBreakdown{}, strategyLowestServiceCurve
	}

	// ①.5 TTFT 预算**硬过滤**。
	//
	// 只保留「生效首字估计未超预算」的候选。shadow/off 用 predicted TTFT，
	// enforce 用 conservative TTFT。若一个都没有（全部超预算，或全部
	// 预测不可用），则退化为全部候选——**绝不返回空集**：空集会变成 503，
	// 而"过载时拒绝"不是允许的收益来源。
	//
	// 为什么必须排在 ② 之前：② 要求**双**预算同时满足。当快实例只差 TPOT
	// 一维时（实测 `p1-on-ttft-fixed` 面：mock-a 有 616 次 `tpot_over_budget`），
	// ② 一个候选都选不出来，于是退到 ③ 的弱相对判据——
	// **TTFT 预算这一维就完全不再参与决策**，慢实例只要"相对没更差"就能继续接活。
	// 硬过滤把 TTFT 变成参与决策的门，而不是被 TPOT 一维掩盖的软偏好。
	ttftCompliant := make([]ScoreBreakdown, 0, len(scored))
	for _, b := range scored {
		ttftMS := serviceCurveTTFTForSelection(b, cfg.PredictionGuard)
		if b.SignalConfidence == ConfidenceInvalid {
			continue
		}
		if b.TTFTBudgetMS > 0 && ttftMS > 0 && ttftMS <= b.TTFTBudgetMS {
			ttftCompliant = append(ttftCompliant, b)
		}
	}
	survivors := scored
	if len(ttftCompliant) > 0 {
		survivors = ttftCompliant
	}

	// ② 在**通过 TTFT 硬过滤的**候选里，优先同时满足双预算者。
	// `SignalConfidence == invalid` 的候选**不进入这个集合**：
	// 无法证明它达标，就不能说它达标。
	compliant := make([]ScoreBreakdown, 0, len(survivors))
	for _, b := range survivors {
		ttftMS := serviceCurveTTFTForSelection(b, cfg.PredictionGuard)
		if b.SignalConfidence == ConfidenceInvalid {
			continue
		}
		if b.TTFTBudgetMS > 0 && b.TPOTBudgetMS > 0 &&
			ttftMS > 0 && b.PredictedTPOTMS > 0 &&
			ttftMS <= b.TTFTBudgetMS && b.PredictedTPOTMS <= b.TPOTBudgetMS {
			compliant = append(compliant, b)
		}
	}
	pool := compliant
	if len(pool) == 0 {
		// ③ 都不满足：仍在**通过 TTFT 硬过滤**的候选里取 max(比值) 最小者。
		pool = survivors
	}

	best := pool[0]
	for _, b := range pool[1:] {
		if b.MaxSlackRatio < best.MaxSlackRatio {
			best = b
		}
	}

	epsilon := cfg.ServiceCurve.TieEpsilon
	if epsilon <= 0 {
		epsilon = cfg.TieEpsilon
	}
	if epsilon <= 0 {
		epsilon = DefaultServiceCurveTieEpsilon
	}
	// tie 判据是**比值差**（无量纲）：成本分模式下同一个 epsilon 是绝对差，
	// 而比值的绝对差本来就等于相对差，因此这里不需要再乘 best。
	ties := make([]ScoreBreakdown, 0, len(pool))
	for _, b := range pool {
		if b.MaxSlackRatio-best.MaxSlackRatio <= epsilon {
			ties = append(ties, b)
		}
	}
	if cfg.PredictionGuard.Enabled && cfg.PredictionGuard.Mode == PredictionGuardEnforce {
		if chosen, ok := s.pickCapacityWeightedPredictionGuardTie(ties, cfg.PredictionGuard.UncertaintyMS); ok {
			return chosen, "prediction_guard_capacity_share"
		}
	}
	if len(ties) <= 1 {
		return best, strategyLowestServiceCurve
	}

	// ④ 稳定次序。**前缀亲和（prefix saving）排在第一位，但只在 tie 内生效**。
	//
	// ⚠️ 排序键必须取**门控后**的值：`TieSavingTokens()` 由 `AffinityNorm`
	// 现算，而 `AffinityNorm` 是四层缩放的乘积（`AffinityGate` ×
	// `affinity_override` 系数 × 热点前缀份额 × 前缀收益闸）。
	//
	// 历史缺陷（A4，本次修复）：这里读的是 `PrefixSavingTokens` 字段，
	// 它由**未门控**的 `AffinityRaw` 折算 ⇒ 四层门控只作用于加权贡献，
	// 不作用于 tie 次序。症状是 `affinity_override.break_ratio`（"打破同前缀
	// 堆积"）在本模式下对选点顺序**完全没有影响**——而本模式正是被评测的那个模式。
	//
	// 唯一的例外是显式回退开关 `TieSavingUsesRawAffinity`：它存在只为
	// "逐位恢复改动前的排序"，默认关闭。
	//
	// ⚠️ 回退分支**当场用 `AffinityRaw` 现算**，而不是读 `PrefixSavingTokens`
	// 字段：那个字段现在填的已经是门控值（缺陷 A4 的两处赋值点已改），
	// 若这里仍读字段，回退开关会静默失效（"配置了却看不出差别"）。
	// 未门控变体因此**只在这个显式分支里存在**，排序方拿不到它。
	rawTieSaving := cfg.ServiceCurve.TieSavingUsesRawAffinity
	tieSavingOf := func(b ScoreBreakdown) int64 {
		if rawTieSaving {
			if !(b.AffinityRaw > 0) || b.PromptTokens <= 0 {
				return 0
			}
			return int64(math.Round(b.residentAffinity() * float64(b.PromptTokens)))
		}
		return b.TieSavingTokens()
	}
	sort.SliceStable(ties, func(i, j int) bool {
		a, b := ties[i], ties[j]
		sa, sb := tieSavingOf(a), tieSavingOf(b)
		if sa != sb {
			return sa > sb
		}
		if a.PredictedQueueWaitMS != b.PredictedQueueWaitMS {
			return a.PredictedQueueWaitMS < b.PredictedQueueWaitMS
		}
		if dispatched != nil {
			da, oka := dispatched.deficitOf(a.InstanceID)
			db, okb := dispatched.deficitOf(b.InstanceID)
			if oka && okb && da != db {
				return da > db
			}
		}
		if a.DispatchShare != b.DispatchShare {
			return a.DispatchShare < b.DispatchShare
		}
		return a.InstanceID < b.InstanceID
	})
	return ties[0], strategyServiceCurveTie
}

func serviceCurveTTFTForSelection(b ScoreBreakdown, guard PredictionGuardConfig) float64 {
	if guard.Enabled && guard.Mode == PredictionGuardEnforce && b.ConservativeTTFTMS > 0 {
		return b.ConservativeTTFTMS
	}
	return b.PredictedTTFTMS
}

// fairShareChooseInput 是 serviceCurveChoose 需要的 DRR 赤字读数。
//
// 单独包一层而不是直接依赖 map：没有启用 DRR 时它是 nil，
// 而 tie 顺序里的 DRR 一项必须**整体跳过**（否则"没开 DRR"会变成
// "所有候选赤字都是 0、比较恒等"，看起来一样但语义不同）。
type fairShareChooseInput struct {
	deficits map[string]float64
}

func (f *fairShareChooseInput) deficitOf(instanceID string) (float64, bool) {
	if f == nil || f.deficits == nil {
		return 0, false
	}
	v, ok := f.deficits[instanceID]
	return v, ok
}

// fairShareInputFor 读取各候选在当前档位上的 DRR 赤字，供 tie 次序使用。
//
// 未启用 DRR 时返回 nil（而不是"每台赤字都是 0"）：tie 次序里的 DRR 一项
// 必须**整体跳过**，否则"没开 DRR"会变成"所有候选在这一项上相等"——
// 表面上结果一样，但一旦将来 DRR 的默认值变化，两处的行为就会分叉。
func (s *Scheduler) fairShareInputFor(ids []string, class OutputClass, enabled bool) *fairShareChooseInput {
	if !enabled || len(ids) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &fairShareChooseInput{deficits: make(map[string]float64, len(ids))}
	for _, id := range ids {
		if b, ok := s.fairShare[drrKey(id, class)]; ok {
			out.deficits[id] = b.deficit
		}
	}
	return out
}
