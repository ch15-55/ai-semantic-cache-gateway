package api

import (
	"encoding/json"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
	"time"
)

// recordDecisionMetrics 记录一次调度决策的全部指标。
//
// fields 非 nil 时，额外把**选中实例**的亲和分层明细写进访问日志。
// 这是第 5 项方案「把前缀命中收益与 TPOT 过载保护分开呈现」的日志侧落点：
// 指标面看 `affinity_override_total{mode}` 的分布，日志面看单次请求的
// 逐层系数。两者缺一不可——指标回答"整体发生了多少次"，日志回答
// "这一次为什么被削"。
func (s *Server) recordDecisionMetrics(model string, dec *routing.Decision, fields map[string]any) {
	if s.metrics == nil || dec == nil {
		return
	}

	s.metrics.RecordRouteDecision(model, dec.Chosen, dec.Strategy, dec.Cost)

	// 按输出长度档位的路由分布：分池实验的**唯一**直接证据。
	//
	// `route_decisions_total` 只回答"总共去了哪几台"，回答不了
	// "长请求去了哪几台"——而分池的全部命题都在后半句上。分池关闭时
	// 同样记录：档位分类不依赖分池开关，两轮实验的按档分布因此可比。
	s.metrics.RecordOutputClassDecision(model, dec.Chosen, dec.OutputClass)

	// 亲和度与门控系数：只记录真正参与过打分的候选。
	// 全部为 0 说明该请求没有可共享前缀，记录它们只会污染分布。
	for i := range dec.Candidates {
		c := &dec.Candidates[i]
		if c.AffinityRaw > 0 {
			s.metrics.RecordAffinity(model, c.AffinityRaw, c.AffinityGate)

			// 第 5 项：亲和奖励的三层缩放分开记录。
			//
			// `affinity_raw` / `affinity_gate` 回答"命中收益有多强、
			// 实例整体忙不忙"，`affinity_override_*` 回答"decode 压力的
			// 相对倍数又削掉了多少"。三者合成最终生效值——分开记录之后，
			// 报告里可以同时给出两条独立结论，而不会互相抵消。
			if c.AffinityOverrideMode != "" {
				s.metrics.RecordAffinityOverride(model, c.AffinityOverrideMode, c.AffinityOverrideFactor)
			}
		}
		if c.InstanceID == dec.Chosen && fields != nil && c.AffinityRaw > 0 {
			fields["affinity_prefix_raw"] = c.AffinityRaw
			fields["affinity_gate"] = c.AffinityGate
			fields["affinity_override_factor"] = c.AffinityOverrideFactor
			fields["affinity_override_mode"] = c.AffinityOverrideMode
			fields["affinity_effective"] = c.AffinityNorm
			if c.DecodePressureValid {
				fields["affinity_decode_pressure_ms"] = c.RawDecodePressure
				fields["affinity_cluster_pressure_ms"] = c.ClusterMedianDecodePressure
			}
		}
	}

	// 硬过滤剔除原因：直接对应任务书的过滤规则，
	// 用于验证"节点不健康/熔断/容量不足"等规则确实在生效。
	s.recordRejections(model, dec)

	// ---- 归因面：predicted / redirect / 预测值 / 守卫 ----
	s.recordAttribution(model, dec, fields)
}

// recordAttribution 记录"评分首选 vs 实际派发"以及预测值与守卫状态。
//
// 这一组回答的是**"路由决策被谁改写了"**：
//
//	predicted_backend_total    评分首选是谁（没有任何约束时会发给谁）
//	decision_redirect_total    实际对象与首选不同的次数与原因
//	predicted_eta / wait       当时预计还要等多久
//	scheduler_fallback_total   回退放行的策略
//
// 为什么要分开记而不是只看 route_decisions_total{backend_id}：
// 后者只有"实际去了哪"，没有"本来该去哪"。于是"DRR 份额约束把多少流量
// 从快节点挪走了"这个问题在指标上无法回答——而它正是"是谁把 mock-a 的
// 并发压下来的"最可能的那一个答案。
func (s *Server) recordAttribution(model string, dec *routing.Decision, fields map[string]any) {
	if s.metrics == nil || dec == nil {
		return
	}
	s.metrics.RecordPredictedBackend(model, dec.Predicted)

	// 改写的四个原因互斥且**有优先级**：回退最优先（连首选都没有），
	// 其次是 DRR，再次是预留失败退到次优，最后是 tie 打散。
	// 只记一个原因而不是四个计数：多个原因同时成立时叠加会让
	// "这一次到底为什么换了"仍然无法回答。
	switch {
	case dec.FallbackBypassedGates:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectFallback)
		s.metrics.RecordSchedulerFallback(model, dec.Strategy)
	case dec.FairShareRedirected:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectFairShare)
	case dec.Predicted != "" && dec.Chosen != "" && dec.Predicted != dec.Chosen:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectReserveRetry)
	case dec.TieBroken:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectTieBreak)
	}
	if dec.FallbackBypassedGates {
		fields["route_fallback_bypassed_gates"] = true
	}
	if dec.Predicted != "" && dec.Predicted != dec.Chosen {
		fields["route_predicted_backend"] = dec.Predicted
	}
	if len(dec.AmplificationGuardInstances) > 0 {
		fields["amplification_guard"] = dec.AmplificationGuardInstances
	}

	// 选中候选的预测值：只在确实有预测时写入。
	var chosen *routing.ScoreBreakdown
	for i := range dec.Candidates {
		c := &dec.Candidates[i]
		if c.InstanceID != dec.Chosen {
			continue
		}
		chosen = c
		if c.EtaMS > 0 {
			s.metrics.ObservePredictedEta(model, dec.Strategy, c.EtaMS/1000.0)
		}
		if c.PredictedWaitMS > 0 {
			s.metrics.ObservePredictedWait(model, dec.OutputClass, c.PredictedWaitMS/1000.0)
		}
		if c.AdaptiveSlots > 0 {
			fields["adaptive_slots"] = c.AdaptiveSlots
		}
		if c.TailValid {
			fields["tail_ms"] = c.TailMS
			fields["tail_baseline_ms"] = c.BaselineTPOTMS
		}
		break
	}

	// ---- 冻结 §2 / §5 / §8：把这次决策完整投影到访问日志与 Prometheus ----
	s.projectDecision(dec, chosen, fields)
}

// projectDecision 把一次决策的冻结 §2 字段与 §5 四元组投影到
// 访问日志（字段）与 Prometheus（新家族）。
//
// 它是"同一个量在三个面上同源"的关键：`?explain=` 的候选行、访问日志的
// 字段、Prometheus 的标签/观测值**全部来自这里解析出的同一份投影**，
// 不存在"日志里是 A、指标里是 B"的可能。
//
// 档位（tier）由 M7 提供（`dec.OutputClass`），M11 **不自己算档位**——
// 档位口径属于 M7，在接入层复制一份必然与 M7 漂移。
func (s *Server) projectDecision(dec *routing.Decision, chosen *routing.ScoreBreakdown, fields map[string]any) {
	if dec == nil {
		return
	}
	if fields != nil {
		// 档位写进请求级 fields：收尾时算预测偏差要用到它
		// （偏差直方图按 tier 分层）。
		if dec.OutputClass != "" {
			fields["output_class"] = dec.OutputClass
		}
	}

	// §2 十个字段：决策层优先，缺了就用被选中候选的。
	proj := projectDecisionFields(dec, chosen)
	if len(proj) == 0 && chosen == nil {
		// M7 尚未提供这些字段（合并顺序：先 M7 后 M11）。
		// 此时**不写任何键**——写 0 会被读成"M7 说预算是 0"。
		return
	}

	// §5 四元组：控制器状态 + 被选中候选的打分明细 + M4 信号回落。
	var cv *routing.ControlStateView
	var view *registry.InstanceView
	if dec.Chosen != "" && s.sched != nil {
		if snap := s.sched.ControlSnapshot(); snap != nil {
			if c, ok := snap[dec.Chosen]; ok {
				cv = &c
			}
		}
	}
	if dec.Chosen != "" && s.reg != nil {
		if in := s.reg.Get(dec.Chosen); in != nil {
			v := in.Snapshot()
			view = &v
		}
	}
	guard := guardFacts(view, cv, chosen, time.Now())

	// 访问日志。
	writeSchedLogFields(fields, proj, guard)

	// Prometheus（冻结 §7）。tier 不在枚举内时**跳过整组**而不是折叠：
	// 折叠会让"取值集合 ≤ 冻结条目数"这条基数断言失效。
	if s.metrics == nil {
		return
	}
	tier, ok := metrics.NormalizeTier(dec.OutputClass)
	if !ok {
		return
	}
	recordSchedProjectionMetrics(s.metrics, model0(fields), dec.Chosen, tier, proj)
}

// model0 从请求级字段里取模型名（缺失时回落到 "unknown"，与 recordRequestMetrics 一致）。
func model0(fields map[string]any) string {
	if fields == nil {
		return "unknown"
	}
	if m, ok := fields["model"].(string); ok && m != "" {
		return m
	}
	return "unknown"
}

// recordRejections 记录一次决策里全部候选的剔除，按**阶段**分派到不同指标。
//
// 它从 recordDecisionMetrics 里拆出来，是因为**失败路径也必须调用它**：
// `Pick` 返回错误时调用方不会走 recordDecisionMetrics（没有选中者、
// 没有成本分可记），于是"所有候选都被剔除"这条路径上的全部拒绝此前
// **一条指标都没有**。而它恰恰是最需要被看见的那一类——整类拒绝不可见，
// 排查时只能去访问日志里读一段中文文本。
//
// 分派规则（`Rejected.Stage` / `Rejected.Gate`）：
//
//	Stage = reserve            原子预留失败 → admission_reserve_rejected_total
//	Stage = filter 且 Gate 非空  准入门的剔除 → admission_gate_total（带 gate/dimension）
//	其余（既有硬过滤）                        → backend_rejected_total
//
// 既有硬过滤的剔除**同时**走 backend_rejected_total，语义与改动前一致：
// 只是标签取值集合新增了几个 FilterReason（新增方向，不是改既有值）。
// 准入门的剔除写了两个指标：`backend_rejected_total` 回答"这个实例被剔了
// 多少次"，`admission_gate_total` 回答"是哪道门、哪个维度"。
func (s *Server) recordRejections(model string, dec *routing.Decision) {
	if s.metrics == nil || dec == nil {
		return
	}
	for i := range dec.Rejected {
		r := &dec.Rejected[i]
		if r.InstanceID == "" {
			continue
		}
		if r.StageOrDefault() == routing.RejectStageReserve {
			s.metrics.RecordAdmissionReserveRejected(r.InstanceID, string(r.Reason))
			continue
		}
		if r.Gate != "" {
			s.metrics.RecordAdmissionGate(r.InstanceID, r.Gate, r.Dimension)
		}
		s.metrics.RecordRejection(r.InstanceID, string(r.Reason))
		// KV 临界值剔除：**独立指标 + 与既有家族双写**。
		//
		// 双写是刻意的：`backend_rejected_total` 的取值集合因此**不变**
		// （既有看板与告警不受影响），而任务书 §七 要的
		// `kv_capacity_rejected_total` 同时成为一条可独立查询的时间序列。
		// 这与 `admission_gate_total` 的处理方式完全同构。
		if r.Reason == routing.ReasonKVPressure {
			s.metrics.RecordKVCapacityRejected(r.InstanceID)
		}
	}
}

// parseUsage 从响应体中提取 token 用量。
//
// 提取失败（非 JSON、缺少 usage 字段）时返回 ok=false，由调用方决定
// 是否记录。不要把解析失败当成 0——那会把"没测到"混进"用了 0 个 token"，
// 破坏吞吐统计的可信度。
func parseUsage(body []byte) (prompt, completion int, ok bool) {
	if len(body) == 0 {
		return 0, 0, false
	}
	var doc struct {
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &doc); err != nil || doc.Usage == nil {
		return 0, 0, false
	}
	return doc.Usage.PromptTokens, doc.Usage.CompletionTokens, true
}
