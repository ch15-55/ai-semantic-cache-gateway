// 模块边界声明
// 职责 调度解释与服务曲线、容量视图。
// 接口文档 docs/interfaces/api.md

package api

import (
	"net/http"
	"time"

	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// explainRouting 输出某模型各候选实例的实时打分明细。
//
// 这是排查"调度倾斜"的专用观测入口：只有看到同一时刻每个实例的
// 成本分项（GPU / 并发 / TTFT / 队列 / 亲和处理 / 探索奖励），
// 才能判断是哪个因子把决策推向了一侧。
// 纯看最终流量分布只能知道"倾斜了"，无法知道"为什么"。
func (s *Server) explainRouting(w http.ResponseWriter, model string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.sched == nil {
		writeJSON(w, map[string]any{"enabled": false, "note": "调度器未启用"})
		return
	}

	breakdowns, stats, reserved, err := s.sched.Explain(model, nil)
	if err != nil {
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}

	type item struct {
		Instance      string             `json:"instance"`
		Cost          float64            `json:"cost"`
		Contribution  map[string]float64 `json:"contribution"`
		Reserved      int                `json:"reserved"`
		TTFTUsedMS    float64            `json:"ttft_used_ms"`
		TTFTStale     bool               `json:"ttft_stale"`
		AffinityRaw   float64            `json:"affinity_raw"`
		AffinityGate  float64            `json:"affinity_gate"`
		InstantGate   float64            `json:"instant_gate"`
		DispatchGate  float64            `json:"dispatch_gate"`
		DispatchShare float64            `json:"dispatch_share"`
		Exploration   float64            `json:"exploration_bonus"`
		GPUNorm       float64            `json:"gpu_norm"`
		ConcNorm      float64            `json:"concurrency_norm"`
		QueueNorm     float64            `json:"queue_norm"`

		// 剩余 Token 工作量与预计完成时间。
		//
		// 这几个字段是排查"这个实例为什么被避开"的第一手证据：
		// 只看最终选点无法区分"它积压太多（排队项）"、"它 prefill 慢
		// （输入长不划算）"还是"它 decode 慢（输出长不划算）"，
		// 而三者的处置方式完全不同。
		TokensInflight   int64   `json:"tokens_inflight"`
		EtaMS            float64 `json:"eta_ms"`
		EtaQueueMS       float64 `json:"eta_queue_ms"`
		EtaPrefillMS     float64 `json:"eta_prefill_ms"`
		EtaDecodeMS      float64 `json:"eta_decode_ms"`
		EtaSource        string  `json:"eta_source"`
		EtaImputed       bool    `json:"eta_imputed"`
		DecodeCapacity   float64 `json:"decode_capacity"`
		InstantTPOTMS    float64 `json:"instant_tpot_ms"`
		InstantTPOTValid bool    `json:"instant_tpot_valid"`
		OverloadState    string  `json:"overload_state"`
		TokenRatio       float64 `json:"token_ratio"`

		// 动态覆盖前缀亲和（第 5 项方案，**纯新增字段**）。
		//
		// 亲和度有三层缩放：前缀原始亲和度（命中收益）→ 负载门控
		// （实例整体忙不忙）→ TPOT 过载保护（decode 压力相对集群的倍数）。
		// 分开暴露才能回答"亲和收益被谁吃掉了"，而只看 affinity_effective
		// 会让两种机制互相抵消、无法归因。
		AffinityOverrideFactor float64 `json:"affinity_override_factor"`
		AffinityOverrideMode   string  `json:"affinity_override_mode"`
		DecodePressureMS       float64 `json:"decode_pressure_ms"`
		DecodePressureValid    bool    `json:"decode_pressure_valid"`
		ClusterPressureMS      float64 `json:"cluster_median_pressure_ms"`
		DecodePressureRatio    float64 `json:"decode_pressure_ratio"`
		AffinityEffective      float64 `json:"affinity_effective"`

		// ---- 第 8 项方案：前缀缓存 × 负载的联合决策（**纯新增字段**）----
		//
		// §8 冻结的字段名：`affinity_raw`（既有）/ `affinity_pressure_penalty`
		// / `affinity_effective`（既有）/ `prefix_hit_tokens`。
		//
		// `affinity_pressure_penalty` 的取值口径**必须写明**，否则两种读法
		// 会得出相反结论：它取的是**生效的惩罚系数**（1 = 没有惩罚、
		// 0 = 亲和被完全打破），与 `affinity_override_factor` 是同一个数。
		// 之所以同时暴露两个名字：前者是冻结接口要求的对外名，
		// 后者是既有字段（不得改名的向后兼容约束）。
		AffinityPressurePenalty float64 `json:"affinity_pressure_penalty"`
		// PrefixJointHitTokens 是该实例最近区间**实际命中**的前缀 token 数，
		// 取自 m7-control 的前缀联合快照。
		//
		// ⚠️ 它**不再叫** `prefix_hit_tokens`：那个键保留 m11 的口径
		// （优先 `prefix_saving_tokens`，否则 M4 累计值，由
		// `prefix_hit_tokens_source` 标明来源）。同一个键三个值源是不可接受的。
		PrefixJointHitTokens int64 `json:"prefix_joint_hit_tokens"`
		// PrefixSavingMS / PrefixSavingPressureRatio 是"这笔亲和划不划算"。
		PrefixSavingMS            float64 `json:"prefix_saving_ms"`
		PrefixSavingPressureRatio float64 `json:"prefix_saving_pressure_ratio"`
		PrefixSavingRatioValid    bool    `json:"prefix_saving_ratio_valid"`
		// AffinityHotShareFactor 是热点前缀的软归属系数（1 = 未超份额上限）。
		AffinityHotShareFactor float64 `json:"affinity_hot_share_factor"`
		// AffinityBenefitSoftenedTotal 是"收益闸"累计生效次数：压力判据本来
		// 要降权/打破亲和，但前缀命中换回的 prefill 时间不少于它压进去的
		// decode 积压，因此整笔保留。
		//
		// 给累计次数而不是给当次的布尔量：当次结论挂在候选明细上，
		// 而候选明细是 M7 的 `ScoreBreakdown`（其新增字段由 **m7-signals**
		// 拥有，见 B15 §0）。在字段所有权冻结期间，M7 用自己拥有的
		// 累计计数保留可归因性，避免"软化发生了但看在眼里什么都没有"。
		AffinityBenefitSoftenedTotal int64 `json:"affinity_benefit_softened_total"`

		// 容量感知评分（改造 1，**纯新增字段**）。
		//
		// 这一组分量的唯一用途是回答"这个候选的 work/capacity 是怎么来的"：
		// 是它上面活多（work_running / work_waiting / work_tokens），
		// 还是它消化得慢（tokens_per_second），还是它被 KV 压力罚了
		// （kv_pressure_penalty）。三者的处置方式完全不同——削峰、换实例、等显存。
		//
		// capacity_source 特别重要：`last` 表示本次**没有**新样本、
		// 沿用的是上一次有效值（这是刻意的设计，避免样本稀疏时抖动），
		// 而 `cluster` / `min` 是兜底值。只看数字无法区分这三者。
		CapacityWork       float64 `json:"capacity_work"`
		CapacityRunning    float64 `json:"capacity_work_running"`
		CapacityWaiting    float64 `json:"capacity_work_waiting"`
		CapacityTokens     float64 `json:"capacity_work_tokens"`
		CapacityTokensPerS float64 `json:"capacity_tokens_per_second"`
		CapacitySource     string  `json:"capacity_source"`
		CapacityStale      bool    `json:"capacity_stale"`
		WaitingSrc         string  `json:"waiting_requests_source"`
		KVPressurePenalty  float64 `json:"kv_pressure_penalty"`
		KVPressureRatio    float64 `json:"kv_pressure_ratio"`
		KVPressureValid    bool    `json:"kv_pressure_valid"`

		// 服务曲线与双预算 slack（**纯新增字段**）。
		//
		// 字段名与共享接口冻结表 §2 逐字对应：predicted_ttft_ms /
		// predicted_tpot_ms / ttft_budget_ms / tpot_budget_ms /
		// ttft_slack_ms / tpot_slack_ms / violation_reason /
		// signal_confidence / prefix_saving_tokens / projected_decode_load。
		//
		// 为什么必须逐个露出来：只看"选中了谁"回答不了"为什么是它"。
		// 预测值与预算放在一起，读者才能自己算比值；松弛量给出"差多少"；
		// 违约原因把"刚踩线"与"超一倍"分开（两者的下一步动作不同）。
		PredictedTTFTMS              float64                       `json:"predicted_ttft_ms"`
		PredictedTPOTMS              float64                       `json:"predicted_tpot_ms"`
		TTFTBudgetMS                 float64                       `json:"ttft_budget_ms"`
		TPOTBudgetMS                 float64                       `json:"tpot_budget_ms"`
		TTFTSlackMS                  float64                       `json:"ttft_slack_ms"`
		TPOTSlackMS                  float64                       `json:"tpot_slack_ms"`
		ViolationReason              string                        `json:"violation_reason"`
		SignalConfidence             string                        `json:"signal_confidence"`
		PrefixSavingTokens           int64                         `json:"prefix_saving_tokens"`
		ProjectedDecodeLoad          float64                       `json:"projected_decode_load"`
		DecodeLoadComparison         *routing.DecodeLoadComparison `json:"decode_load_comparison,omitempty"`
		ProjectedDecodeTokens        int64                         `json:"projected_decode_tokens"`
		ProjectedActiveStreams       float64                       `json:"projected_active_streams"`
		PredictedQueueWaitMS         float64                       `json:"predicted_queue_wait_ms"`
		PredictedPrefillMS           float64                       `json:"predicted_prefill_ms"`
		ShadowPredictedQueueWaitMS   float64                       `json:"shadow_predicted_queue_wait_ms,omitempty"`
		QueuePredictionSource        string                        `json:"queue_prediction_source,omitempty"`
		QueueModelConfidence         string                        `json:"queue_model_confidence,omitempty"`
		QueueModelKneePressure       float64                       `json:"queue_model_knee_pressure,omitempty"`
		QueueModelSlopeMSPerPressure float64                       `json:"queue_model_slope_ms_per_pressure,omitempty"`
		QueueModelSamples            int                           `json:"queue_model_samples,omitempty"`
		QueueModelValid              bool                          `json:"queue_model_valid,omitempty"`
		ServiceAmplification         float64                       `json:"service_amplification"`
		BudgetSource                 string                        `json:"budget_source"`
		ServiceCurveSource           string                        `json:"service_curve_source"`
		TPOTCaliber                  string                        `json:"tpot_caliber"`

		// 窗口运行量（共享接口冻结表 §8 要求的 per-instance 运行量，
		// **纯新增字段**）。它们回答"这个数是实测的还是兜底的"：
		//
		//	knee_concurrency         该实例该档的拐点并发（在线估计或兜底）
		//	sample_count             窗口内有效样本数
		//	confidence               与 signal_confidence 同源（单元格口径）
		//	signal_ts_ms             最近一次样本的时刻（Unix 毫秒）
		//	inflight_output_tokens   在途工作量里属于输出的部分（估算，Token）
		//	decode_throughput_tok_s  **每流**输出吞吐（Token/秒，= 1000/纯 TPOT）
		//	prefix_hit_tokens        后端自报的前缀缓存命中累计 Token（可能无效）
		KneeConcurrency    float64 `json:"knee_concurrency"`
		SampleCount        int     `json:"sample_count"`
		ServiceCellSamples int     `json:"service_cell_samples"`
		Confidence         string  `json:"confidence"`
		// SignalTSMS / DecodeThroughputTokS 只在**有真实来源**时才出现：
		// 写 0 会被读成"实测为零"，而这两个量都不可能真的为零（前者是样本
		// 时刻，后者是 1000/纯TPOT）。因此带 `omitempty`——"未知 ≠ 0"。
		SignalTSMS           int64   `json:"signal_ts_ms,omitempty"`
		InflightOutputTokens float64 `json:"inflight_output_tokens"`
		DecodeThroughputTokS float64 `json:"decode_throughput_tok_s,omitempty"`
		// ServiceCellPrefixHitTokens 是 m7-signals **服务曲线单元格**里的命中
		// Token 数（每输出 Token 口径体系的一员），按 `service_cell_*` 前缀
		// 与 m11 的 `prefix_hit_tokens` 区分——两者是不同物理量。
		ServiceCellPrefixHitTokens float64 `json:"service_cell_prefix_hit_tokens"`
		PrefixHitValid             bool    `json:"prefix_hit_valid"`

		// guard 四元组与亲和收益闸（**纯新增字段**；字段定义由 m7-signals
		// 落地、**值由 m7-control 填**，见 FROZEN-INTERFACES §5 与 routing.md）。
		GuardState            string  `json:"guard_state"`
		TransitionReason      string  `json:"transition_reason"`
		BaselineAgeMS         float64 `json:"baseline_age_ms"`
		PrefixBenefitSoftened bool    `json:"prefix_benefit_softened"`
	}
	// cellAt 取该候选在**本次请求档位**上的窗口读数。
	//
	// 档位从候选明细自己的 `OutputClass` 读（而不是重新算一遍）：
	// 两条路径各算一次必然漂移，而 Explain 的意义就在于"诊断看到的
	// 与决策用的是同一个数"。
	cellAt := func(instanceID, class string) routing.ServiceCell {
		if s.sched == nil {
			return routing.ServiceCell{}
		}
		cls, ok := routing.ParseOutputClass(class)
		if !ok {
			return routing.ServiceCell{}
		}
		cell, _ := s.sched.ServiceCellFor(instanceID, cls)
		return cell
	}
	// 前缀联合决策的 per-instance 运行量（**只读一次**，供全部候选用）。
	// 它与上面 `control`/`prefixJoint` 的取法相同：同一份快照喂给两个形态，
	// 避免"explain 里的命中 token 数"与"实例列表里的"不是同一个数。
	var prefixJoint map[string]routing.PrefixControlView
	if s.sched != nil {
		prefixJoint = s.sched.PrefixControlSnapshot()
	}
	items := make([]map[string]any, 0, len(breakdowns))

	// 每个候选要附带的 per-instance 运行量（冻结 §8）与近期观测。
	//
	// 先在循环外取一次注册中心快照：在循环里各取一次会让同一份响应里
	// 出现"来自不同时刻"的读数，而诊断接口的全部价值就在于
	// "这一屏说的是同一时刻的状态"。
	views := map[string]registry.InstanceView{}
	runtime := map[string]map[string]any{}
	if s.reg != nil {
		for _, v := range s.reg.AllInstances() {
			views[v.ID] = v
			runtime[v.ID] = s.instanceRuntimeFacts(v)
		}
	}
	var control map[string]routing.ControlStateView
	if s.sched != nil {
		control = s.sched.ControlSnapshot()
	}

	for i := range breakdowns {
		b := &breakdowns[i]

		// 服务曲线单元格（本次请求档位）与前缀联合读数：**每个候选各取一次**。
		// 档位从候选明细自己的 `OutputClass` 读，避免两条路径各算一次而漂移。
		cell := cellAt(b.InstanceID, b.OutputClass)
		pj := prefixJoint[b.InstanceID]
		base := item{
			Instance: b.InstanceID, Cost: b.Cost, Contribution: b.Contribution,
			Reserved: reserved[b.InstanceID], TTFTUsedMS: b.RawTTFTMS,
			TTFTStale: b.TTFTStale, AffinityRaw: b.AffinityRaw,
			AffinityGate: b.AffinityGate, Exploration: b.ExplorationBonus,
			InstantGate: b.InstantGate, DispatchGate: b.DispatchGate,
			DispatchShare: b.DispatchShare,
			GPUNorm:       b.GPUNorm, ConcNorm: b.ConcurrencyNorm, QueueNorm: b.QueueNorm,

			TokensInflight:   b.EffectiveTokensInflight,
			EtaMS:            b.EtaMS,
			EtaQueueMS:       b.EtaQueueMS,
			EtaPrefillMS:     b.EtaPrefillMS,
			EtaDecodeMS:      b.EtaDecodeMS,
			EtaSource:        b.EtaSource,
			EtaImputed:       b.EtaImputed,
			DecodeCapacity:   b.DecodeCapacity,
			InstantTPOTMS:    b.InstantTPOTMS,
			InstantTPOTValid: b.InstantTPOTValid,
			OverloadState:    b.OverloadState,
			TokenRatio:       b.TokenRatio,

			AffinityOverrideFactor: b.AffinityOverrideFactor,
			AffinityOverrideMode:   b.AffinityOverrideMode,
			DecodePressureMS:       b.RawDecodePressure,
			DecodePressureValid:    b.DecodePressureValid,
			ClusterPressureMS:      b.ClusterMedianDecodePressure,
			DecodePressureRatio:    b.DecodePressureRatio,
			AffinityEffective:      b.AffinityNorm,

			// 第 8 项：联合决策的对外字段（见 item 的说明）。
			// 它们取自**同一份**前缀收益快照，因此与 `/debug/instances`
			// 里的 `prefix_joint` 是同一个数——两处各算一遍会让
			// "报告里说的"与"页面上看的"分叉。
			//
			// `affinity_pressure_penalty` 与 `affinity_override_factor`
			// **是同一个数**：前者是 B15 §8 冻结的对外名，后者是既有字段名
			// （向后兼容，不得改名）。两者都表示"生效的惩罚系数"，
			// 1 = 没有惩罚、0 = 亲和被完全打破。
			AffinityPressurePenalty:      b.AffinityOverrideFactor,
			PrefixJointHitTokens:         pj.HitTokens,
			PrefixSavingMS:               pj.SavingMS,
			PrefixSavingPressureRatio:    pj.SavingPressureRatio,
			PrefixSavingRatioValid:       pj.RatioValid,
			AffinityHotShareFactor:       pj.HotShareFactor,
			AffinityBenefitSoftenedTotal: pj.BenefitSoftenedTotal,

			// 容量感知评分（改造 1，**纯新增字段**）。
			CapacityWork:       b.CapacityWork,
			CapacityRunning:    b.CapacityWorkRunning,
			CapacityWaiting:    b.CapacityWorkWaiting,
			CapacityTokens:     b.CapacityWorkTokens,
			CapacityTokensPerS: b.CapacityTokensPerSec,
			CapacitySource:     b.CapacitySource,
			CapacityStale:      b.CapacityStale,
			WaitingSrc:         b.WaitingRequestsSource,
			KVPressurePenalty:  b.KVPressurePenalty,
			KVPressureRatio:    b.KVPressureRatio,
			KVPressureValid:    b.KVPressureValid,

			// 服务曲线与双预算 slack（**纯新增字段**，字段名与冻结表 §2 一致）。
			PredictedTTFTMS:              b.PredictedTTFTMS,
			PredictedTPOTMS:              b.PredictedTPOTMS,
			TTFTBudgetMS:                 b.TTFTBudgetMS,
			TPOTBudgetMS:                 b.TPOTBudgetMS,
			TTFTSlackMS:                  b.TTFTSlackMS,
			TPOTSlackMS:                  b.TPOTSlackMS,
			ViolationReason:              b.ViolationReason,
			SignalConfidence:             b.SignalConfidence,
			PrefixSavingTokens:           b.PrefixSavingTokens,
			ProjectedDecodeLoad:          b.ProjectedDecodeLoad,
			DecodeLoadComparison:         b.DecodeLoadComparison,
			ProjectedDecodeTokens:        b.ProjectedDecodeTokens,
			ProjectedActiveStreams:       b.ProjectedActiveStreams,
			PredictedQueueWaitMS:         b.PredictedQueueWaitMS,
			PredictedPrefillMS:           b.PredictedPrefillMS,
			ShadowPredictedQueueWaitMS:   b.ShadowPredictedQueueWaitMS,
			QueuePredictionSource:        b.QueuePredictionSource,
			QueueModelConfidence:         b.QueueModelConfidence,
			QueueModelKneePressure:       b.QueueModelKneePressure,
			QueueModelSlopeMSPerPressure: b.QueueModelSlopeMSPerPressure,
			QueueModelSamples:            b.QueueModelSamples,
			QueueModelValid:              b.QueueModelValid,
			ServiceAmplification:         b.ServiceAmplification,
			BudgetSource:                 b.BudgetSource,
			ServiceCurveSource:           b.ServiceCurveSource,
			TPOTCaliber:                  b.TPOTCaliber,

			// 窗口运行量（§8 的 per-instance 项）。
			KneeConcurrency:            b.KneeConcurrency,
			SampleCount:                b.SampleCount,
			ServiceCellSamples:         b.ServiceCellSamples,
			Confidence:                 b.SignalConfidence,
			SignalTSMS:                 cellTSMS(cell),
			InflightOutputTokens:       cell.InflightOutputTokens,
			DecodeThroughputTokS:       cell.DecodeTokensPerSec,
			ServiceCellPrefixHitTokens: cell.PrefixHitTokens,
			PrefixHitValid:             cell.PrefixHitValid,

			// guard 四元组与亲和收益闸（值由 m7-control 填）。
			GuardState:            b.GuardState,
			TransitionReason:      b.TransitionReason,
			BaselineAgeMS:         b.BaselineAgeMS,
			PrefixBenefitSoftened: b.PrefixBenefitSoftened,
		}

		// 既有字段的 JSON 形状**逐位不变**：先按原结构体序列化一次，
		// 再在上面合并新增键。直接改成 map 手写全部键会有两个风险——
		// 漏写一个既有键（静默破坏向后兼容）、以及 int64 走 float64
		// 丢精度（UseNumber 正是为了避免后者）。
		m, err := structToJSONMap(base)
		if err != nil {
			m = map[string]any{}
		}

		// ---- 冻结 §2：十个调度决策字段（纯新增键）----
		//
		// `?explain=` 里没有 Decision 对象（M7 的 Explain 只返回候选明细），
		// 因此这里只从 `ScoreBreakdown` 解析。**这是与 Pick 的一处已知差异**：
		// 若 M7 把这十个字段只写在 Decision 上，`?explain=` 里就不会出现。
		// 差异本身已登记在 docs/interfaces/api.md。
		for k, v := range projectCandidateFields(nil, b) {
			m[k] = v
		}
		if b.PredictionGuardMode != "" {
			m["prediction_guard"] = map[string]any{
				"mode": b.PredictionGuardMode, "output_class": b.OutputClass,
				"conservative_ttft_ms": b.ConservativeTTFTMS, "residual_samples": b.TTFTResidualSamples,
				"residual_source": b.TTFTResidualSource, "signal_valid": b.TTFTSignalValid,
				"signal_age_ms": b.TTFTSignalAgeMS, "near_best": b.TTFTNearBest,
				"reason": b.PredictionGuardReason,
			}
		}

		// ---- 冻结 §5：守卫四元组（纯新增键）----
		var cv *routing.ControlStateView
		if control != nil {
			if c, ok := control[b.InstanceID]; ok {
				cv = &c
			}
		}
		var view *registry.InstanceView
		if v, ok := views[b.InstanceID]; ok {
			view = &v
		}
		for k, v := range guardFacts(view, cv, b, time.Now()) {
			m[k] = v
		}

		// ---- 冻结 §8：per-instance 运行量（纯新增键）----
		//
		// ⚠️ `nil` **不得覆盖本行已有的真值**：`instanceRuntimeFacts` 现在对三个
		// 条件键是**无条件写**（没有来源就写 `nil`），而本行的
		// `signal_ts_ms` / `decode_throughput_tok_s` 还有一路来自**服务曲线
		// 单元格**（见 `item` 的字段注释）——那是一个真的读数，被 `null` 覆盖
		// 等于把窗口读数抹掉。下面的 `completeFrozenConditionalKeys` 会把这一路
		// 的真伪与来源名补成 `live` / `m11_service_cell`。
		for k, v := range runtime[b.InstanceID] {
			// E3：候选行没有这些键的值键，因此它们的真伪键与来源名在这一面上
			// 只会给一个**不存在**的值键作证。登记表在 projection.go，逐键带理由
			// （不能写成通用规则：M7 的五个透传键也是"没有同名值键"的形态，
			// 而它们被裁决 3 明确要求保持排除）。
			if reason, skip := candidateRowOmittedRuntimeKeys[k]; skip {
				_ = reason
				continue
			}
			if v == nil {
				// ⚠️ 空串与 nil 一样算"**没有值**"：本行的 `confidence` 会被
				// §4 的别名（`signal_confidence` 字符串）落成 `""`，而 §8 的
				// `confidence` 是 M4 的 0..1 浮点。若让 `""` 挡住运行时的
				// `nil`，响应里就会同时出现 `confidence: ""` 与
				// `metrics_confidence_source: "unavailable"`——值在、真伪说没有，
				// 正是 D3 那一类违约。
				if old, ok := m[k]; ok && old != nil && old != "" {
					continue
				}
			}
			m[k] = v
		}
		// `*_source` 的语义三值词汇（上级裁决 1/1c/1d）：M7 拥有取值词汇的
		// 那几个 `*_source` 由**收口点**就地重映射成 `{live, config, unavailable}`，
		// M7 原值搬进 `*_provenance`（带 `m7_` 前缀）。**不改 M7 的代码或
		// 契约**：M7 结构体与 M2 的 `instance_capacity_source` 标签取的都是
		// M7 原值（见 `frozenPassthroughSources` 的说明）。
		//
		// ⚠️ **这里不再直接调用 `remapPassthroughSources`**（修 E2 时留下的
		// 第二次调用）。调用点只能有一个，而它属于收口点
		// `finalizeProjectionRow(faceExplainCandidate, …)`——放在本行会让同一行
		// 被重映射两次，而重映射**不是**幂等的：第二遍的输入已经是冻结三值
		// （`live` 不在 M7 的词汇里），于是被判成 `unavailable`。
		// 实测后果：`budget_source` 等五个 M7 透传键在**真实有来源**时被写成
		// `unavailable`（探针实测 `raw "candidates" -> classify "live"` 之后
		// 又出现 `raw "live" -> classify "unavailable"`）。
		//
		// 为什么现有断言抓不到它：这五个键按裁决 3 **被排除在 R2/R4 之外**
		// （值键只能猜），而 `unavailable` 又是合法三值之一 ⇒ R3 也放行。
		// "排除"换来的代价就是这类缺陷必须由**专门**的用例守（见
		// `TestPassthroughSourceKeepsLiveValueOnRealSignal` 与
		// `TestFinalizeProjectionRowIsIdempotent`）。
		// D2 余项 + 判据 7：`guard_state` / `transition_reason` 必须**有意发射**
		// **合法枚举值**，不能靠 `structToJSONMap` 把结构体零值序列化出来的
		// `""` 带出去。
		//
		// 为什么 `""` 是违规而不是"无值"：冻结 §5 的合法取值只有
		// `normal` / `tail_guard` / `amp_guard`（`transition_reason` 是那 11 个
		// 迁移原因 + M7 的 `none` 哨兵），**没有空串**。把值改成 `null` 也不行
		// ——那是把"这三个键可以 null"的授权（**只授权了 §8-(b) 的三个键**）
		// 再扩一次权，正是 R1 刚犯的错。
		//
		// 三条理由（上级裁决）：
		//   ① §5 是冻结枚举，发 `null` 会让值键违反它自己的冻结类型；
		//   ② `config` 标签本身就是诚实装置：它明说"此值非来自观测"；
		//      控制器关与控制器开但零观测的**认识论地位相同**（都无观测），
		//      同一种编码是原则；
		//   ③ 反对 `slots = 0` 的理由是"数值 0 落在合法值域内、与未知不可
		//      分辨"；枚举 `normal` 不构成这种二义，二义由 `config` 消解。
		if state, _ := m["guard_state"].(string); state == "" {
			m["guard_state"] = routing.GuardStateNormal
			m["guard_state_source"] = sourceRankOf(cv, inputStatic)
			m["guard_state_provenance"] = provenanceDefault
		} else {
			// 值存在 ⇒ 同级真伪键必须存在（"已经有 `*_source` 的键，
			// 既有就必须处处都有"）。输入集与 `guardFacts` 共用同一个
			// `guardStateInputs`，两处不可能漂移。
			if _, has := m["guard_state_source"]; !has {
				m["guard_state_source"] = sourceRankOf(cv, guardStateInputs(cv, state)...)
				m["guard_state_provenance"] = provenanceControl
			}
		}
		if reason, _ := m["transition_reason"].(string); reason == "" {
			// `transition_reason` 落在 §5 的冻结枚举里 ⇒ `""` 与 `guard_state`
			// 的 `""` 同样非法。它在候选行上同样由零值意外发射。
			// **不需要**伴生 `*_source`（判据 3 不要求）—— 这里修的是**取值合法性**，
			// 与"要不要来源键"是两件事。
			m["transition_reason"] = routing.ControlTransitionNone
		}
		// R2/R3/R4 的机械保证点**不在这里**：它由 `finalizeProjectionRow` 在本行
		// 完全构造好之后统一跑（见下面的收口点）。放在中间会让"保证点之后又写进去
		// 的来源键"（例如 `prefix_hit_tokens_source`）落在线外——E2 的教训正是
		// "接了保证点"不等于"接在了正确的位置上"。
		// 冻结枚举字符串字段的**唯一**归一化点：`structToJSONMap` 会把未解析
		// 字段的零值 `""` 当真实值发出去（实测四个键同时中招：`violation_reason`
		// / `signal_confidence` / `guard_state` / `transition_reason`），这里按
		// 登记表换成**冻结表自己定义**的哨兵。
		//
		// ⚠️ `/debug/instances` 的 `signals` 面**不含** `violation_reason` 与
		// `signal_confidence`（它们只出现在 `?explain=` 的候选行上），因此那里
		// 无需归一化；`guard_state` / `transition_reason` 在该面已由
		// `firstNonEmpty` 有意发射。
		normalizeFrozenEnums(m)
		// 冻结 §8 的三个条件键（`slots` / `decode_throughput_tok_s` /
		// `signal_ts_ms`）**恒出现**（上级裁决 §8-(b)）：没有来源时写 `null`
		// 并把原因写进 `*_source`，绝不写 0、也绝不让键消失。
		//
		// 这里必须在**合并之后**做：本行的 `signal_ts_ms` 与
		// `decode_throughput_tok_s` 还有一路来自服务曲线单元格的真值
		// （见上面 `item` 的字段注释），它不是"没有来源"。
		completeFrozenConditionalKeys(m)

		// ---- 冻结 §8：亲和四元组 ----
		//
		// `affinity_raw` / `affinity_effective` 与既有字段
		// `affinity_raw`（已存在）取同一个值，只是保证冻结契约要求的
		// 三个键都在；`affinity_pressure_penalty` 是新增键，
		// 取本次生效的 TPOT 过载保护系数（未启用时精确等于 1.0）。
		m["affinity_raw"] = b.AffinityRaw
		m["affinity_pressure_penalty"] = b.AffinityOverrideFactor
		m["affinity_effective"] = b.AffinityNorm
		// 前缀命中的 token 数：优先取 M7 的 prefix_saving_tokens（本次决策口径），
		// 缺失时回落到 M4 的累计命中计数（实例口径）。两者口径不同，
		// 因此用 `prefix_hit_tokens_source` 标明取的是哪一个。
		if v, ok := m["prefix_saving_tokens"]; ok {
			m["prefix_hit_tokens"] = v
			m["prefix_hit_tokens_source"] = deriveFrozenSource(sourceLive)
			m["prefix_hit_tokens_provenance"] = provenancePrefixSaving
		} else if _, ok := m["prefix_hit_tokens"]; ok {
			m["prefix_hit_tokens_source"] = deriveFrozenSource(sourceLive)
			m["prefix_hit_tokens_provenance"] = provenanceBackendCache
		}
		// ⚠️ D3（上级裁决）：这里**不再**把 `signal_confidence` 拷进 `confidence`。
		//
		// 这两个键**不是同一个物理量**，只是历史上被当成"同一个值两个名字"：
		//
		//	signal_confidence  §4 的**枚举字符串**（high/medium/low/invalid）
		//	confidence         §8 的 **M4 0..1 浮点**（MetricsConfidence）
		//
		// 拷贝会把 §8 的 `confidence` 变成一个字符串（M7 没给时就是 `""`），
		// 于是 `metrics_confidence_source` 去描述一个**不是它前缀所指数值**的
		// 来源——那正是本轮一路在裁的"一个键两个语义"。现在 `confidence`
		// 只由 `instanceRuntimeFacts` 写（不可用时 `null`）。

		// ---- 近期信号：**同一个** DecodeObservation（冻结 §1 的第四处投影）----
		if s.stats != nil {
			if obs, age, ok := s.stats.lastDecodeObservation(b.InstanceID); ok {
				m["decode_observation"] = obs
				m["decode_observation_age_ms"] = age
			}
		}

		items = append(items, finalizeProjectionRow(faceExplainCandidate, m))
	}

	writeJSON(w, map[string]any{
		"model":             model,
		"cluster_median_ms": stats.MedianTTFTMS,
		"cluster_inflight":  stats.TotalConcurrency,
		"healthy":           stats.HealthyCount,
		"candidates":        items,
		// B15 冻结 §2 的可用性自述（**纯新增字段**）。
		//
		// 消费者看到某个候选缺 `predicted_ttft_ms` 时，必须能区分
		// "M7 还没落地"与"这一次这个候选真的没有值"——没有这个字段时
		// 两者在响应里长得一模一样。合并顺序：先 M7 后 M11。
		"m7_projection": map[string]any{
			"available": m7ProjectionAvailable(breakdowns),
			"keys":      projectionKeys,
			"note": "available=false 表示 M7 侧尚未提供冻结 §2 的字段" +
				"（合并顺序：m7-signals → m7-admit → m7-control → l3-m8 → m11-project）；" +
				"available=true 而某个候选缺键表示该候选本次确实没有该值",
		},
		// 第 6 项：网关排队与背压的实时状态（**纯新增字段**）。
		//
		// 队列深度是"背压这一层有没有在工作"的直接证据：非 0 说明有请求
		// 正在等待容量，而不是被立刻拒绝。它随请求进出队列更新，
		// 空闲时保持上一次的值（与 Gauge 的语义一致）。
		"queue": s.queueSnapshot(),
		// 改造 1：各实例当前的实时吞吐估计与它的来源（**纯新增字段**）。
		//
		// 与 queue 同一约定：未启用容量感知评分时返回
		// `{"enabled": false}`，而不是写一组空表——空表会让人以为
		// "机制开着但还没有样本"。
		"capacity": s.capacitySnapshot(),
		// 改造 2：三项准入预算与各实例当前读数的对照（**纯新增字段**）。
		"admission": s.admissionSnapshot(),
		// 改造 3：各 {实例 × 档位} 桶的赤字与累计派发次数（**纯新增字段**）。
		// 后者是"ON 面与 OFF 面请求构成是否一致"最直接的证据。
		"fair_share": s.fairShareSnapshot(),
		// 服务曲线：各 {实例 × 档位} 单元格的实时观测汇总（**纯新增字段**）。
		//
		// 与 queue / capacity 同一约定：未启用 service_curve 策略时也返回
		// 单元格（窗口是观测面），但会带上策略名，便于确认"这轮按哪套准则选点"。
		"service_curve": s.serviceCurveSnapshot(),
	})
}

// serviceCurveSnapshot 汇总服务曲线的窗口读数与生效形态。
func (s *Server) serviceCurveSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.ServiceCurveConfig()
	cells := s.sched.ServiceCurveSnapshot()
	out := make(map[string]any, len(cells))
	for k, v := range cells {
		out[k] = v
	}
	return map[string]any{
		"enabled":     s.sched.Strategy() == routing.StrategyServiceCurve,
		"strategy":    s.sched.Strategy(),
		"description": cfg.ServiceCurveDescription(s.sched.Strategy()),
		"cells":       out,
	}
}

// cellTSMS 把窗口的样本时刻转成 Unix 毫秒（零值返回 0，表示"没有样本"）。
//
// 用毫秒时间戳而不是格式化字符串：报告脚本要把它与访问日志、CSV 的
// 时间轴对齐，时间戳是唯一不会被时区与格式反复折腾的形式。
func cellTSMS(cell routing.ServiceCell) int64 {
	if cell.SignalAt.IsZero() {
		return 0
	}
	return cell.SignalAt.UnixMilli()
}

// capacitySnapshot 汇总容量感知评分的实时状态。
func (s *Server) capacitySnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.CapacityConfig()
	if s.sched.Strategy() != routing.StrategyCapacityAware {
		return map[string]any{
			"enabled":  false,
			"strategy": s.sched.Strategy(),
			"note":     "容量感知评分只在 routing.strategy=capacity_aware 时生效",
		}
	}
	return map[string]any{
		"enabled":           true,
		"tokens_per_second": s.sched.CapacitySnapshot(),
		"source":            s.sched.CapacitySourceSnapshot(),
		"queue_weight":      cfg.QueueWeight,
		"token_weight":      cfg.TokenWeight,
		"target_tokens":     cfg.TargetTokens,
		"kv_hard_threshold": cfg.KVPressureThreshold,
		"kv_exit_threshold": cfg.KVPressureExitThreshold,
		"tie_epsilon":       cfg.TieEpsilon,
	}
}
