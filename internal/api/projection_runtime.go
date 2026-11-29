// 模块边界声明
// 职责 请求运行态诊断投影。
// 接口文档 docs/interfaces/api.md

package api

import (
	"time"

	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// ------------------------------------------------------------------ §5 运行时事实

// guardFacts 汇总冻结 §5 的守卫四元组，并声明每个数的来源。
//
// 入参按优先级排列：
//
//	cv   M7 控制器的只读视图（ControlStateView）
//	sb   被选中候选的打分明细（含 TailGuard / TailGuardReason / BaselineTPOTMS）
//	v    M4 的实例快照（回落来源：样本数、decode 样本时刻）
//
// 三处都拿不到时，**该键不出现**，而不是填 0。
func guardFacts(v *registry.InstanceView, cv *routing.ControlStateView, sb *routing.ScoreBreakdown, now time.Time) map[string]any {
	out := map[string]any{}

	// ---- guard_state（封闭枚举，冻结 §5）----
	//
	// `*_source` 按**格序继承**定值（裁决 1d）：结果 rank = 全部输入 rank 的
	// 最小值。两个可能输入的真伪由 M7 **已暴露的可观测性**给出（不新增 M7 能力）：
	//
	//	cv  M7 控制器视图：`SampleCount > 0` ⇒ live；`== 0` ⇒ **config**
	//	    控制器启用但**从未观测**时 `GuardStateName()` 是 **零值兜底**
	//	    （`normal`），那不是"观测到的 normal"。
	//	sb  本次决策的实时打分明细 ⇒ live
	//
	// ⚠️ **禁止按来源名直译**：把 `m7_control` 机械改名成 `live` 会把一个
	// "含糊但错"的名字升级成"明确而错"的断言——洗白就从"标注不当"变成
	// "主动作伪"。真伪必须由**输入集**推出来。
	if s, ok := resolveBinding(m7GuardBindings[0], cv, sb); ok {
		if state, ok := s.(string); ok && state != "" {
			// 输入集由**唯一**的 `guardStateInputs` 给出：`normal` 是零值
			// 兜底（配置默认态），不是"观测到的 normal"；但它是**配置默认
			// 状态**而不是"无值"，所以值保持 `"normal"`、真伪记 `config`
			// ——这一格**不该写 null**。
			out["guard_state"] = state
			out["guard_state_source"] = sourceRankOf(cv, guardStateInputs(cv, state)...)
			out["guard_state_provenance"] = provenanceControl
		}
	}
	if _, ok := out["guard_state"]; !ok {
		// 回落：用既有的两个布尔位合成 §5 的枚举。
		// 这不是"第二套计算"——它读的就是 M7 已经写好的 InGuard / InAmpGuard，
		// 只是把两个布尔折成冻结要求的单一枚举，并显式标注来源。
		inTailCV := cv != nil && cv.InGuard
		inAmpCV := cv != nil && cv.InAmpGuard
		// ScoreBreakdown 侧的候选级读数（控制器未启用时它是唯一来源）。
		inTailSB := sb != nil && sb.TailGuard
		inAmpSB := sb != nil && sb.AmplificationGuard
		switch {
		case inTailCV || inTailSB:
			out["guard_state"] = metrics.GuardStateTail
			out["guard_state_source"] = sourceRankOf(cv,
				sourceInputs(cv, inTailCV, inputControl, inTailSB, inputDecide)...)
			out["guard_state_provenance"] = provenanceDerived
		case inAmpCV || inAmpSB:
			out["guard_state"] = metrics.GuardStateAmp
			out["guard_state_source"] = sourceRankOf(cv,
				sourceInputs(cv, inAmpCV, inputControl, inAmpSB, inputDecide)...)
			out["guard_state_provenance"] = provenanceDerived
		default:
			if cv != nil {
				out["guard_state"] = metrics.GuardStateNormal
				out["guard_state_source"] = sourceRankOf(cv,
					guardStateInputs(cv, metrics.GuardStateNormal)...)
				out["guard_state_provenance"] = provenanceDerived
			}
		}
	}

	// ---- transition_reason（封闭枚举，冻结 §5）----
	//
	// **只接受 M7 提供的枚举值**。既有字段 `GuardReason` / `TailGuardReason`
	// 是一段中文自由文本（"在途 N > 拐点 K 且尾延迟…"），把它当作
	// transition_reason 会：① 让 Prometheus 标签取值随文案漂移；
	// ② 让 §5 的"取值 ≤ 11 项"这条上界断言失效。
	// 自由文本改走 `guard_reason_text`（只进 JSON 与日志，永不进标签）。
	if s, ok := resolveBinding(m7GuardBindings[1], cv, sb); ok {
		if reason, ok := s.(string); ok && reason != "" {
			out["transition_reason"] = reason
			// 只在 reason 非空时写 ⇒ 这一次确实观测到了迁移。
			out["transition_reason_source"] = sourceRankOf(cv,
				append(controlInputs(cv), inputDecide)...)
			out["transition_reason_provenance"] = provenanceControl
		}
	}
	if cv != nil {
		if text := cv.GuardReason; text != "" {
			out["guard_reason_text"] = text
		} else if text := cv.AmpReason; text != "" {
			out["guard_reason_text"] = text
		}
	}
	if _, ok := out["guard_reason_text"]; !ok && sb != nil {
		switch {
		case sb.TailGuardReason != "":
			out["guard_reason_text"] = sb.TailGuardReason
		case sb.AmplificationReason != "":
			out["guard_reason_text"] = sb.AmplificationReason
		}
	}

	// ---- sample_count（守卫所依据的 decode 样本数）----
	if n, ok := resolveBinding(m7GuardBindings[2], cv, sb); ok {
		if count, ok := n.(int64); ok && count > 0 {
			out["sample_count"] = count
			// `count > 0` 本身就是"观测发生过"的证据。
			out["sample_count_source"] = sourceRankOf(cv,
				append(controlInputs(cv), inputMeasured)...)
			out["sample_count_provenance"] = provenanceControl
		}
	}
	if _, ok := out["sample_count"]; !ok && v != nil {
		// 回落：M4 的**每请求**纯解码 TPOT 样本数。守卫的尾延迟就是
		// 从这一族观测里取的，因此这是同一个物理量，不是替代品。
		if n := v.Signals.EWMATPOTSamples; n > 0 {
			out["sample_count"] = n
			out["sample_count_source"] = sourceRankOf(cv, inputM4Sample)
			out["sample_count_provenance"] = provenanceDecodeSamples
		}
	}

	// ---- baseline_age_ms（基线年龄）----
	// ⚠️ **年龄 0 不等于"实测年龄为 0"**：控制器从未观测过基线时 cv 给的
	// `BaselineAgeMS` 是零值——"没有基线"被编码成了 0，与 `instances[].slots = 0`
	// 是同一类**静默的错误值**。因此要求 `cv.SampleCount > 0` 才接受 cv 的年龄；
	// 否则**不写这个键**，交给下面 M4 的样本时刻回落（"拿不到就没有这个键"，
	// 而不是写一个读起来像"刚测过、年龄为 0"的数）。
	// 输入集 = {控制器可观测性, 本次决策明细}。
	//
	//	零观测（cv.SampleCount == 0） ⇒ **config**：年龄兜底来自配置基线，
	//	                              不是实测
	//	控制器关（cv == nil）        ⇒ **unavailable**（配合下面的自洽收敛，
	//	                              值会被写成 `null` 而不是假 0）
	//	有基线样本                   ⇒ live
	if age, ok := resolveBinding(m7GuardBindings[3], cv, sb); ok {
		if a, ok := age.(float64); ok && a >= 0 {
			// `inputControl` **无条件**进输入集：控制器关（cv == nil）时它解析成
			// unavailable ⇒ 配合下面的自洽收敛，值会写成 `null` 而不是那个
			// **假 0**（"没有基线"被编码成 `0`，读起来却像"刚测过、年龄为 0"）。
			ins := []sourceInput{inputControl, inputDecide}
			out["baseline_age_ms"] = int64(a)
			out["baseline_age_source"] = sourceRankOf(cv, ins...)
			out["baseline_age_provenance"] = provenanceControl
		}
	}
	if _, ok := out["baseline_age_ms"]; !ok && v != nil {
		// 回落：用**产生基线的那个样本**的时刻算年龄。
		// `LastDecodeSampleAt` 与 `LastSampleAt` 必须分开（非流式请求会更新
		// 后者却不产生 TPOT 样本），因此这里优先取前者。
		at := v.Signals.LastDecodeSampleAt
		prov := provenanceDecodeAge
		if at.IsZero() {
			at = v.Signals.LastSampleAt
			prov = provenanceTTFTAge
		}
		if !at.IsZero() {
			if age := now.Sub(at).Milliseconds(); age >= 0 {
				// 年龄 = 真实时钟 − M4 的**样本时刻**：输入是 live 的样本时刻
				// ⇒ 按格序继承为 live。
				out["baseline_age_ms"] = age
				out["baseline_age_source"] = sourceRankOf(cv, inputM4Sample)
				out["baseline_age_provenance"] = prov
			}
		}
	}
	if sb != nil {
		if sb.BaselineTPOTMS > 0 {
			out["baseline_ms"] = sb.BaselineTPOTMS
		}
		if sb.TailValid {
			out["tail_ms"] = sb.TailMS
		}
	}
	return out
}

// finalizeProjectionRow 是**每一个投影面**写出去之前的唯一收口点。
//
// 顺序固定，且顺序本身是契约：
//
//	remapPassthroughSources     先把 M7 的词汇映射成冻结三值（R3 的前置）
//	normalizeFrozenEnums        冻结枚举的空串换成冻结表自己定义的哨兵
//	applyCandidateEnumAliases   候选行的 §4 枚举别名（`confidence`）
//	completeFrozenConditionalKeys §8 三个条件键的三件套恒出现
//	enforceSourceConsistency    R2 / R3 / R4 的统一兜底
//
// 保证点是**幂等**的：重复调用不会改变结果（R2 收敛后再看仍然自洽）。
func finalizeProjectionRow(face string, row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	for _, f := range projectionFaces {
		if f.name != face {
			continue
		}
		if f.candidateSemantics {
			remapPassthroughSources(row)
			normalizeFrozenEnums(row)
			// 别名必须在 `normalizeFrozenEnums` **之后**：它取的是
			// `signal_confidence` 归一化后的取值，两者因此**永远**是同一个
			// 合法编码（否则会出现 `signal_confidence=invalid` 而
			// `confidence` 还是空串这种自相矛盾）。
			for _, a := range candidateRowEnumAliases {
				src, _ := row[a.source].(string)
				if src == "" {
					src = a.sentinel
				}
				row[a.alias] = src
			}
			completeFrozenConditionalKeys(row)
		}
		break
	}
	enforceSourceConsistency(row)
	return row
}

// completeFrozenConditionalKeys 保证三个条件键的三件套**恒出现**且互相自洽。
//
// 调用点是 `?explain=` 候选行的合成处（结构体 + 新增键合并之后）——只有在
// 那一点上，"这一行最终有没有值"才是已知的。
//
//	有值（非 nil） ⇒ 真伪必须是 live 或 config，且来源名非空
//	没有值        ⇒ 值写 nil（JSON null）、真伪写 unavailable、来源名写空串
//
// **绝不用 nil 覆盖真值**：本行的 `signal_ts_ms` / `decode_throughput_tok_s`
// 可能来自**服务曲线单元格**（见 `item` 的字段注释），那一路同样是真的、
// 同样是 live，只是来源名不同 ⇒ 有值时只把来源名改记为 `m11_service_cell`，
// 并按其输入集的格序继承算出真伪（单元格读数由 M7 的 live 观测聚合而来
// ⇒ 仍是 live）。
func completeFrozenConditionalKeys(row map[string]any) {
	for _, p := range frozenConditionalKeys {
		value, hasValue := row[p[0]]
		src, _ := row[p[1]].(string)
		if hasValue && value != nil {
			if _, ok := sourceRank[src]; !ok || src == sourceUnavailable {
				// 值来自服务曲线单元格（本行结构体自带），它是 M7 的 live 观测
				// 聚合 ⇒ 真伪由 helper 按输入集给出，这里是 `inputMeasured`。
				row[p[1]] = sourceRankOf(nil, inputMeasured)
			}
			if prov, _ := row[p[2]].(string); prov == "" {
				row[p[2]] = provenanceServiceCell
			}
			continue
		}
		row[p[0]] = nil
		row[p[1]] = sourceRankOf(nil, inputAbsent)
		// 不可用时**没有来源名**：写空串而不是删键，让"恒出现"对三件套
		// 一体成立（裁决 2：凡出现这三键处，值键 + 同级 `*_source` 键恒出现）。
		row[p[2]] = ""
	}
}

// instanceRuntimeFacts 汇总冻结 §8 要求的 per-instance 运行量。
//
// 全部是**读**：`/debug/instances?explain=` 与 `/debug/instances` 两个面
// 共用同一个函数，因此"诊断接口的值与诊断接口的值对不上"这类问题
// 从结构上就不会发生。
//
// 与决策无关的兜底一律不写：拿不到就**没有这个键**。
func (s *Server) instanceRuntimeFacts(v registry.InstanceView) map[string]any {
	out := map[string]any{
		// inflight 与 inflight_output_tokens 是网关侧的**权威值**，
		// 0 是真实值（确实空闲），因此无条件写入。
		"inflight":               v.Signals.Concurrency,
		"inflight_output_tokens": v.Signals.TokensInflight,
	}

	// ---- 拐点并发（放大守卫与"越拐点占比"必须用同一个数）----
	if s.sched != nil {
		out["knee_concurrency"] = s.sched.AmplificationKnee()
	} else {
		out["knee_concurrency"] = routing.DefaultAmplificationKneeInflight
	}

	// ---- 控制器槽位、吞吐、容量来源、守卫四元组 ----
	var cv *routing.ControlStateView
	var throughput map[string]float64
	var capSource map[string]string
	if s.sched != nil {
		if snap := s.sched.ControlSnapshot(); snap != nil {
			if c, ok := snap[v.ID]; ok {
				cv = &c
			}
		}
		throughput = s.sched.CapacitySnapshot()
		capSource = s.sched.CapacitySourceSnapshot()
	}
	// `slots` 是冻结 §8 的 per-instance 运行量之一 ⇒ **恒出现**（上级裁决 §8-(b)）。
	//
	// 没有来源时写 `null` 而**不写 0**：0 会被读成"控制器开着且收敛到 0 个
	// 槽位"，与"控制器根本没启用"是两件事；可判定性由 `slots_source` 保住。
	// 不写 0 也不省略，正是"未知 ≠ 0"在**冻结契约要求必须包含**时的正确形态。
	if cv != nil && cv.Slots > 0 {
		out["slots"] = cv.Slots
		out["slots_source"] = slotsFrozenSource(cv)
		out["slots_provenance"] = provenanceControl
	} else {
		out["slots"] = nil
		out["slots_source"] = sourceRankOf(nil, inputAbsent)
		out["slots_provenance"] = ""
	}
	// 同上：`decode_throughput_tok_s` 恒出现，没有来源时 `null` + 来源声明。
	if tps, ok := throughput[v.ID]; ok {
		out["decode_throughput_tok_s"] = tps
	} else {
		out["decode_throughput_tok_s"] = nil
	}
	src := capSource[v.ID]
	if _, ok := capSource[v.ID]; !ok || src == "" {
		src = "none"
	}
	// M7 的既有五值词汇回答的是"用了哪一套口径"，而 `*_source` 回答的是
	// "这值是不是真的"——两者不是同一个问题。按格序映射成冻结三值，M7 原值
	// 整体搬进 `*_provenance`（裁决 1/1c/1d）。
	out["decode_throughput_source"] = sourceRankOf(cv, capacityInputs(src)...)
	if out["decode_throughput_source"] == sourceUnavailable {
		// R4：没有来源就没有来源名。留下 `m7_capacity_none` 会让"没有来源"
		// 与"来源是 M7 的 none"在同一个字段里各说各话。
		out["decode_throughput_provenance"] = ""
	} else {
		out["decode_throughput_provenance"] = "m7_capacity_" + src
	}

	// ---- 样本数与置信度 ----
	//
	// 两者都是"这个数凭什么可信"的答案；分开成多个键而不是一个综合分，
	// 是因为样本少（还没测够）与信号陈旧（测过但过期了）需要不同的处置。
	out["sample_count"] = v.Signals.EWMATPOTSamples
	out["instant_sample_count"] = v.Signals.InstantTPOTSamples
	out["long_request_samples"] = v.Signals.LongRequestSamples
	out["ttft_sample_count"] = v.Signals.EWMASamples
	// `confidence` 由上面的 D3 分支写（不可用时 `nil`），这里不再直接赋值。
	// D3：`confidence` 这一对原先叫 `confidence_source`，但它描述的是
	// **M4 的 0..1 浮点**，而同一个响应里 `confidence` 还可能被 §4 的别名
	// （`signal_confidence` 字符串）覆盖 ⇒ 一个 `*_source` 描述了一个不是它
	// 前缀所指数值的来源。改名成 `metrics_confidence_source`，与已在位的
	// 无歧义键 `metrics_confidence` 配套。
	//
	// 值键本身**不可用时写 `null`**（而不是 0 或空串）：0 会被读成
	// "置信度为 0（很低）"，与"没有置信度"是两回事。
	if v.Signals.MetricsConfidence > 0 {
		out["confidence"] = v.Signals.MetricsConfidence
		out["metrics_confidence_source"] = sourceRankOf(cv, inputM4Sample)
		out["metrics_confidence_provenance"] = provenanceMetricsConf
	} else {
		out["confidence"] = nil
		out["metrics_confidence_source"] = sourceRankOf(cv, inputAbsent)
		out["metrics_confidence_provenance"] = ""
	}

	// ---- 信号时间戳 ----
	//
	// `signal_ts_ms` 是**绝对时刻**（unix 毫秒），既有的 `signal_age_ms`
	// 是相对年龄。两个都留：绝对时刻能跨机器对时，相对年龄能直接读。
	// 时间戳取 decode 样本（TPOT 的锚点），没有时回落到业务样本。
	// `signal_ts_ms` 同样是冻结 §8 的 per-instance 运行量 ⇒ **恒出现**；
	// 没有来源时 `null` + `signal_ts_source = "unavailable"`。
	if !v.Signals.LastDecodeSampleAt.IsZero() {
		out["signal_ts_ms"] = v.Signals.LastDecodeSampleAt.UnixMilli()
		out["signal_ts_source"] = sourceRankOf(cv, inputM4Sample)
		out["signal_ts_provenance"] = provenanceDecodeSample
		out["decode_signal_age_ms"] = v.Signals.WithElapsed().Milliseconds()
	} else if !v.Signals.LastSampleAt.IsZero() {
		out["signal_ts_ms"] = v.Signals.LastSampleAt.UnixMilli()
		out["signal_ts_source"] = sourceRankOf(cv, inputM4Sample)
		out["signal_ts_provenance"] = provenanceTTFTSample
	} else {
		out["signal_ts_ms"] = nil
		out["signal_ts_source"] = sourceUnavailable
		out["signal_ts_provenance"] = ""
	}
	out["updated_ts_ms"] = v.Signals.UpdatedAt.UnixMilli()

	// ---- 前缀命中的 token 数（后端自报，唯一可验证的亲和反馈）----
	out["prefix_hit_tokens"] = v.Signals.BackendPrefixCachedTokens
	out["prefix_hit_tokens_valid"] = v.Signals.BackendPrefixCachedTokensVal
	if v.Signals.BackendPrefixCacheHitRateVal {
		out["prefix_hit_rate"] = v.Signals.BackendPrefixCacheHitRate
	}

	// ---- 守卫四元组 ----
	//
	// 年龄的定义是"距现在多久"，因此这里必须用真实时钟，
	// 而不是上面那个信号时刻。
	for k, val := range guardFacts(&v, cv, nil, time.Now()) {
		out[k] = val
	}
	if cv != nil {
		out["guard_entries_total"] = cv.GuardEntries
		out["guard_exits_total"] = cv.GuardExits
		out["amp_guard_entries_total"] = cv.AmpEntries
		out["amp_guard_exits_total"] = cv.AmpExits
	}

	return out
}
