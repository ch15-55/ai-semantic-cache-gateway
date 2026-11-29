// 模块边界声明
// 职责 访问日志和请求决策留证。
// 接口文档 docs/interfaces/api.md

package api

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"maas-smart-gateway/internal/routing"
)

// logAccess 输出一条访问日志，并记录请求级指标。
// 网关内部错误同时以 error 级输出，便于在日志里快速筛出异常。
func (s *Server) logAccess(fields map[string]any, start time.Time) {
	closeRequestExecution(fields, start)
	s.recordCascade(fields)
	s.recordDisaggregatedPD(fields)
	if observation := scalarObservationOf(fields); observation != nil {
		delete(fields, scalarObservationField)
		fields["gateway_observation"] = observation.snapshot(time.Now())
	}
	// 指标记录放在这里而不是各个返回点：logAccess 是所有路径的必经之处
	// （正常、错误、取消都经过），在这里记录可以保证不漏记。
	// 曾出现过"某个返回分支忘了记指标"导致监控长期偏低的教训。
	s.recordRequestMetrics(fields, start)
	if fields["protocol"] == string(protocolOpenAIChat) && s.metrics != nil {
		status, _ := fields["status"].(int)
		s.metrics.RecordProtocolRequest(string(protocolOpenAIChat), fieldsBool(fields, "stream"), status)
	}
	if _, ok := fields["queue_wait_ms"]; ok {
		fields["queue_wait_observed"] = true
	}
	s.observeFlow(fields)
	s.observeMissTail(fields)

	// 分段归因：取出私有时间线并写入样本缓冲。
	//
	// 必须在写访问日志**之前**删除该键，否则这个指针会被序列化进日志正文
	// （既无用又难看）。
	if phases, ok := fields[phaseTimelineField].(*phaseTimeline); ok {
		delete(fields, phaseTimelineField)
		s.observePhases(phases, fields)
	}

	// 冻结 §1 / 任务书要求：**每一条**请求都要带可判定其 TPOT 口径的字段。
	// 幂等——已经产生过 DecodeObservation 的请求会直接返回。
	s.finalizeDecodeCaliber(fields)
	if slo, ok := fields[sloObservationField].(*sloObservation); ok {
		s.finishSLO(fields, start, slo)
		delete(fields, sloObservationField)
		delete(fields, sloAnchorTokensField)
	}

	if s.log == nil {
		return
	}
	fields["duration_ms"] = time.Since(start).Milliseconds()
	status, _ := fields["status"].(int)
	if status >= 500 {
		s.log.Error("request", fields)
		return
	}
	if status >= 400 {
		s.log.Warn("request", fields)
		return
	}
	s.log.Info("request", fields)
}

// recordDecisionEvidence runs strictly after Pick has selected/reserved an
// instance. It copies the immutable values captured by Scheduler; it performs
// no registry reads and cannot feed values back into scoring or selection.
func (s *Server) recordDecisionEvidence(fields map[string]any, dec *routing.Decision, selected string) {
	if dec == nil || selected == "" || dec.DecidedAt.IsZero() {
		return
	}
	if dec.PrefixHotReplicas != nil {
		fields["prefix_hot_replicas"] = dec.PrefixHotReplicas
		fields["prefix_queue_spill"] = dec.PrefixQueueSpill
	} else {
		delete(fields, "prefix_hot_replicas")
		delete(fields, "prefix_queue_spill")
	}
	scalarObservationOf(fields).capacityChoice(dec.Capacity)
	if dec.DecodeGuard != nil {
		fields["decode_guard_decision"] = dec.DecodeGuard
	}
	if dec.SoftPDRole != "" {
		fields["soft_pd_role"] = dec.SoftPDRole
		if s.metrics != nil {
			s.metrics.SoftPDDecisions.WithLabelValues(dec.Model, dec.SoftPDRole).Inc()
		}
	}
	// Preserve the selected backend's decision-time prediction for completion
	// calibration. The nested evidence is diagnostic; M11 needs these scalar
	// values on the request record to pair them with the eventual backend TTFT.
	fields["output_class"] = dec.OutputClass
	fields["estimated_prompt_tokens"] = dec.PromptTokens
	fields["expected_output_tokens"] = dec.ExpectedOutputTokens
	if dec.InputClass != "" {
		fields["input_class"] = dec.InputClass
	}
	for _, candidate := range dec.Candidates {
		if candidate.InstanceID == selected {
			fields["predicted_ttft_ms"] = candidate.PredictedTTFTMS
			fields["predicted_queue_wait_ms"] = candidate.PredictedQueueWaitMS
			fields["predicted_prefill_ms"] = candidate.PredictedPrefillMS
			fields["queue_pressure_at_decision"] = candidate.ProjectedActiveStreams
			fields["service_curve_amplification"] = candidate.ServiceAmplification
			if candidate.ServiceAmplification > 0 {
				fields["service_curve_base_tpot_ms"] = candidate.PredictedTPOTMS / candidate.ServiceAmplification
			}
			fields["backend_identity_generation"] = candidate.BackendIdentityGeneration
			break
		}
	}
	// Selected prediction/identity fields above also serve calibration and metrics.
	// Full candidate evidence is optional and can dominate high-RPS allocations.
	if cfg := s.cfg.Load(); cfg != nil && cfg.Routing.LogDecisions != nil && !*cfg.Routing.LogDecisions {
		return
	}
	inputs := make([]map[string]any, 0)
	candidateIDs := make([]string, 0, len(dec.Candidates))
	scores := make([]map[string]any, 0, len(dec.Candidates))
	selectionReason := dec.PredictionGuardReason
	for _, c := range dec.Candidates {
		candidateIDs = append(candidateIDs, c.InstanceID)
		scores = append(scores, map[string]any{
			"backend_id": c.InstanceID, "output_class": c.OutputClass,
			"backend_identity_generation": c.BackendIdentityGeneration,
			"selected_by_scheduler":       c.InstanceID == selected, "selection_strategy": dec.Strategy,
			"cost": c.Cost, "cost_unit": c.CostUnit,
			"contributions": c.Contribution, "service_curve_source": c.ServiceCurveSource,
			"signal_confidence": c.SignalConfidence, "predicted_ttft_ms": c.PredictedTTFTMS,
			"predicted_tpot_ms":                 c.PredictedTPOTMS,
			"predicted_queue_wait_ms":           c.PredictedQueueWaitMS,
			"predicted_prefill_ms":              c.PredictedPrefillMS,
			"ttft_budget_ms":                    c.TTFTBudgetMS,
			"tpot_budget_ms":                    c.TPOTBudgetMS,
			"ttft_slack_ms":                     c.TTFTSlackMS,
			"tpot_slack_ms":                     c.TPOTSlackMS,
			"max_slack_ratio":                   c.MaxSlackRatio,
			"violation_reason":                  c.ViolationReason,
			"shadow_predicted_queue_wait_ms":    c.ShadowPredictedQueueWaitMS,
			"queue_prediction_source":           c.QueuePredictionSource,
			"queue_model_confidence":            c.QueueModelConfidence,
			"queue_model_knee_pressure":         c.QueueModelKneePressure,
			"queue_model_slope_ms_per_pressure": c.QueueModelSlopeMSPerPressure,
			"queue_model_samples":               c.QueueModelSamples,
			"queue_model_valid":                 c.QueueModelValid,
			"service_curve_amplification":       c.ServiceAmplification,
			"service_curve_base_tpot_ms": func() float64 {
				if c.ServiceAmplification <= 0 {
					return 0
				}
				return c.PredictedTPOTMS / c.ServiceAmplification
			}(),
			"projected_decode_load": c.ProjectedDecodeLoad, "projected_decode_tokens": c.ProjectedDecodeTokens,
			"decode_load_comparison":                      c.DecodeLoadComparison,
			"projected_active_streams":                    c.ProjectedActiveStreams,
			"conservative_ttft_ms":                        c.ConservativeTTFTMS,
			"ttft_underestimate_q_ms":                     c.TTFTUnderestimateQMS,
			"ttft_residual_samples":                       c.TTFTResidualSamples,
			"ttft_residual_source":                        c.TTFTResidualSource,
			"ttft_signal_age_ms":                          optionalAge(c.TTFTSignalAgeMS, c.TTFTSignalValid),
			"ttft_signal_valid":                           c.TTFTSignalValid,
			"ttft_stale_penalty_ms":                       c.TTFTStalePenaltyMS,
			"ttft_uncertainty_ms":                         c.TTFTUncertaintyMS,
			"ttft_near_best":                              c.TTFTNearBest,
			"prediction_guard_capacity_tokens_per_second": c.PredictionGuardCapacityTokensPS,
			"prediction_guard_capacity_source":            c.PredictionGuardCapacitySource,
			"prediction_guard_capacity_valid":             c.PredictionGuardCapacityValid,
			"prediction_guard_mode":                       c.PredictionGuardMode,
			"prediction_guard_reason":                     c.PredictionGuardReason,
		})
		if c.Capacity != nil {
			scores[len(scores)-1]["capacity_observation"] = *c.Capacity
		}
		for _, in := range c.DecisionInputs {
			ageMS := any(nil)
			var sampleAt any
			if !in.SourceSampleAt.IsZero() {
				sampleAt = in.SourceSampleAt
				ageMS = float64(dec.DecidedAt.Sub(in.SourceSampleAt).Microseconds()) / 1000
			}
			inputs = append(inputs, map[string]any{
				"candidate_backend_id": c.InstanceID, "field": in.Field, "value": in.Value,
				"valid": in.Valid, "participated": in.Participated, "source": in.Source, "source_sample_timestamp": sampleAt,
				"age_at_decision_ms": ageMS, "fallback_used": in.FallbackUsed,
				"fallback_reason": in.FallbackReason,
			})
		}
	}
	snapshot := map[string]any{
		"request_id": fields["request_id"], "trace_index": fields["trace_index"],
		"snapshot_timestamp": dec.DecidedAt, "decision_timestamp": dec.DecidedAt, "candidate_backend_ids": candidateIDs,
		"candidate_scores": scores, "fields": inputs, "selected_backend": selected,
		"decision_backend_matches_scheduler_choice": selected == dec.Chosen,
		"prediction_guard_mode":                     dec.PredictionGuardMode,
		"prediction_guard_selection_reason":         selectionReason,
		"rejected_candidates":                       dec.Rejected,
		"prefix_hot_replicas":                       dec.PrefixHotReplicas,
		"prefix_queue_spill":                        dec.PrefixQueueSpill,
	}
	allFallbacks := false
	allBackendOnly := true
	for _, in := range inputs {
		if in["participated"] == true {
			if in["fallback_used"] == true {
				allFallbacks = true
			}
			if in["source"] != "backend_scrape" {
				allBackendOnly = false
			}
		}
	}
	snapshot["fallback_used"] = allFallbacks
	snapshot["full_backend_telemetry"] = allBackendOnly && !allFallbacks
	switch {
	case allFallbacks:
		snapshot["telemetry_provenance_class"] = "mixed_with_fallback"
	case !allBackendOnly:
		snapshot["telemetry_provenance_class"] = "mixed_backend_and_nonbackend"
	default:
		snapshot["telemetry_provenance_class"] = "backend_scrape_only"
	}
	fields["route_decision_evidence"] = appendEvidence(fields["route_decision_evidence"], snapshot)
}

// parseMockStageTiming validates the optional online Mock header. Because the
// response arrives after routing, this measurement can calibrate later requests only.
func parseMockStageTiming(header string) (queueMS, prefillMS float64, ok bool) {
	if header == "" {
		return 0, 0, false
	}
	parts := strings.Split(header, ";")
	values := make(map[string]string, len(parts))
	for _, part := range parts {
		key, value, found := strings.Cut(part, "=")
		if !found || key == "" || value == "" {
			return 0, 0, false
		}
		if _, exists := values[key]; exists {
			return 0, 0, false
		}
		values[key] = value
	}
	if values["contract"] != "mock_stage_v1" {
		return 0, 0, false
	}
	queueMS, errQ := strconv.ParseFloat(values["queue_ms"], 64)
	prefillMS, errP := strconv.ParseFloat(values["prefill_ms"], 64)
	if errQ != nil || errP != nil || queueMS < 0 || prefillMS < 0 ||
		math.IsNaN(queueMS) || math.IsInf(queueMS, 0) || math.IsNaN(prefillMS) || math.IsInf(prefillMS, 0) {
		return 0, 0, false
	}
	return queueMS, prefillMS, true
}

func optionalAge(ageMS float64, valid bool) any {
	if !valid {
		return nil
	}
	return ageMS
}

func appendEvidence(existing any, item map[string]any) []map[string]any {
	if list, ok := existing.([]map[string]any); ok {
		return append(list, item)
	}
	return []map[string]any{item}
}

// clientIP 提取客户端地址，用于日志与后续的按来源限流。
func clientIP(r *http.Request) string {
	if v := r.Header.Get("X-Forwarded-For"); v != "" {
		if i := strings.IndexByte(v, ','); i > 0 {
			return strings.TrimSpace(v[:i])
		}
		return strings.TrimSpace(v)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
