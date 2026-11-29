// 模块边界声明
// 职责 访问日志和 Prometheus 的调度事实投影。
// 接口文档 docs/interfaces/api.md

package api

import (
	"maas-smart-gateway/internal/metrics"
)

// writeSchedLogFields 把冻结 §2 / §5 的字段写进访问日志。
//
// **既有字段一字未改**：这里只新增键，不覆盖任何既有键。
// 只有在 M7 提供了对应值时键才出现——日志里"键不存在"与"值是 0"
// 必须可区分（访问日志是排查"为什么这次没算出来"的第一现场）。
//
// 脱敏（铁律 8）：写进去的全部是数值、枚举与短枚举文本；
// 没有任何提示词、密钥、租户或个人数据。
func writeSchedLogFields(fields map[string]any, proj map[string]any, guard map[string]any) {
	if fields == nil {
		return
	}
	for _, k := range projectionKeys {
		if v, ok := proj[k]; ok {
			fields[k] = v
		}
	}
	// 亲和四元组的日志侧别名（§8 的 per-instance 命名）。
	// `affinity_raw` / `affinity_effective` 与既有的 `affinity_prefix_raw`
	// **取值相同**，只是多暴露一个与冻结契约同名的键。
	if v, ok := proj["prefix_saving_tokens"]; ok {
		fields["prefix_hit_tokens"] = v
	}
	for _, k := range []string{"guard_state", "transition_reason", "sample_count", "baseline_age_ms"} {
		if v, ok := guard[k]; ok {
			fields[k] = v
		}
	}
	if v, ok := guard["guard_reason_text"]; ok {
		// 自由文本只进日志与 JSON，**永不进标签**（见 guardFacts 的说明）。
		fields["guard_reason_text"] = v
	}
	if v, ok := guard["baseline_age_source"]; ok {
		fields["baseline_age_source"] = v
	}
	if v, ok := guard["sample_count_source"]; ok {
		fields["sample_count_source"] = v
	}
}

// ------------------------------------------------------------------ 投影到 Prometheus

// recordSchedProjectionMetrics 把一次决策的冻结 §7 指标写入 M2。
//
// 全部经 M2 的封闭枚举闸门：`violation_reason` / `signal_confidence` /
// `tier` 三者中任何一个不在枚举内时**跳过该次写入**，而不是折叠成 "other"。
// 折叠会凭空多出一个取值，让"取值集合 ≤ 冻结条目数"这条断言失效。
//
// `predicted_*` 只在这里被写进日志字段（供请求收尾时算偏差），
// **不作为标签**——冻结 §7 明文禁止把动态预算值放进标签。
func recordSchedProjectionMetrics(m *metrics.Metrics, model, backend, tier string, proj map[string]any) {
	if m == nil || backend == "" {
		return
	}
	if reason, ok := projectionString(proj, "violation_reason"); ok {
		m.RecordSchedViolation(backend, tier, reason)
	}
	if conf, ok := projectionString(proj, "signal_confidence"); ok {
		m.RecordSchedConfidence(backend, conf)
	}
	if slack, ok := projectionFloat(proj, "ttft_slack_ms"); ok {
		m.ObserveSchedSlack(metrics.KindTTFT, tier, slack)
	}
	if slack, ok := projectionFloat(proj, "tpot_slack_ms"); ok {
		m.ObserveSchedSlack(metrics.KindTPOT, tier, slack)
	}
	if tokens, ok := projectionInt(proj, "prefix_saving_tokens"); ok {
		m.ObserveSchedPrefixSaving(backend, tokens)
	}
	if load, ok := projectionFloat(proj, "projected_decode_load"); ok {
		m.ObserveSchedProjectedDecodeLoad(backend, load)
	}
}

// observePredictionError 在请求收尾时把"预测 − 实际"写进直方图（冻结 §7）。
//
// 为什么必须等到收尾才写：决策时只有预测值，没有实际值。把预测值先写进
// `fields`（请求级作用域）再在这里配对，是唯一不需要新增状态存储的做法。
//
// `kind` 取冻结 §7 的 {ttft, tpot}；`tier` 取 M7 的输出档位。
// 实际值缺失（没观察到首 Token / 观测被禁用）时**不写**：用 0 当实际值
// 会把偏差算成"预测值本身"，在图上表现为一条贴着 y=x​的假直线。
func observePredictionError(m *metrics.Metrics, kind, tier string, predicted, actual float64, actualValid bool) {
	if m == nil || !actualValid {
		return
	}
	m.ObserveSchedPredictionError(kind, tier, predicted-actual)
}

// projectionFloat / projectionInt / projectionString 是投影 map 的类型安全读取。
//
// 单独抽出来是因为投影值来自反射，可能因 M7 改了字段宽度而变成
// int64 而不是 int；直接 `.(float64)` 断言失败会静默丢掉整条观测。
func projectionFloat(m map[string]any, key string) (float64, bool) {
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	}
	return 0, false
}

func projectionInt(m map[string]any, key string) (int64, bool) {
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	}
	return 0, false
}

func projectionString(m map[string]any, key string) (string, bool) {
	v, ok := m[key]
	if !ok {
		return "", false
	}
	if s, ok := v.(string); ok && s != "" {
		return s, true
	}
	return "", false
}

// factInt64 / factFloat / factString 是给**诊断响应结构体**用的取值器。
//
// 它们与上面的 projection* 的区别是"缺失时给零值"而不是"给 (0,false)"：
// 诊断响应里的一个 JSON 字段要么出现要么不出现，而结构体字段必然参与序列化。
// 因此这里统一配 `omitempty`（见 handleDebugInstances 的 signalView），
// 让"缺失"表现为**键不出现**，与 `?explain=` 的 map 语义一致。
// firstNonEmpty 在取值器给不出字符串时回落成一个**有意默认**的真伪值。
//
// 用于"值键本身有合法默认值"的面（例如 `guard_state` 默认 `normal`）：
// 此时真伪是 `config`（"此值非来自观测"）而不是 `unavailable`。
func firstNonEmpty(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

// factInt64Ptr / factFloatPtr 与 factInt64 / factFloat 的区别是"缺失时给 nil
// 而不是零值"。冻结 §8-(b) 的三个条件键必须能在响应里表达"没有这个值"，
// 而结构体字段的零值会序列化成 **0（假 0）**——因此这三个键的字段是**指针**，
// 且**不得带 `omitempty`**（裁决 2b：用 `omitempty` 把假 0 换成"键缺失"是
// 被明确否决的形态，`null` 才是裁决要求的形态）。
func factInt64Ptr(m map[string]any, key string) *int64 {
	if v, ok := projectionInt(m, key); ok {
		return &v
	}
	return nil
}

func factFloatPtr(m map[string]any, key string) *float64 {
	if v, ok := projectionFloat(m, key); ok {
		return &v
	}
	return nil
}

func factInt64(m map[string]any, key string) int64 {
	v, _ := projectionInt(m, key)
	return v
}

func factFloat(m map[string]any, key string) float64 {
	v, _ := projectionFloat(m, key)
	return v
}

func factString(m map[string]any, key string) string {
	v, _ := projectionString(m, key)
	return v
}
