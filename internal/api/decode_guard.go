// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 将完整真实回源的首正文与生成计时事实交给 M7 DG22 观测接口。
// 接口文档: docs/interfaces/api.md
// ---
package api

import (
	"math"
	"time"

	"maas-smart-gateway/internal/routing"
)

// reportDecodeGuardObservation consumes actual in-process event times. The
// backend's completed-generation timing is a target, never an input feature.
func (s *Server) reportDecodeGuardObservation(decision *routing.Decision, firstVisibleAt time.Time, sample serviceCurveTPOTSample, fields map[string]any) {
	if s == nil || s.sched == nil || decision == nil || decision.DecodeGuard == nil || fields == nil {
		return
	}
	fields["decode_guard_observation_submitted"] = false
	status, statusKnown := fields["status"].(int)
	cacheState, _ := fields["cache_status"].(string)
	backendID, _ := fields["backend_id"].(string)
	if !statusKnown || status < 200 || status >= 300 || fields["backend_generation_complete"] != true ||
		fields["stream"] != true || (cacheState != cacheStatusDisabled && cacheState != cacheStatusMiss) ||
		fields["terminal"] != nil && fields["terminal"] != "" ||
		backendID == "" || backendID != decision.DecodeGuard.Chosen {
		fields["decode_guard_observation_exclusion"] = "not_complete_successful_backend_stream"
		return
	}
	if retries, exists := fields["retries"]; exists && retries != 0 {
		fields["decode_guard_observation_exclusion"] = "retried_request"
		return
	}
	if !sample.Valid || sample.Unit != "ms/mock_output_work_unit" ||
		sample.Source != "response.mock_diagnostic.decode_wall_ms" || sample.TPOTMS <= 0 ||
		math.IsNaN(sample.TPOTMS) || math.IsInf(sample.TPOTMS, 0) {
		fields["decode_guard_observation_exclusion"] = "backend_timing_unavailable_or_unit_mismatch"
		return
	}
	selectedAt := decision.DecodeGuard.SelectedAt
	if selectedAt.IsZero() || firstVisibleAt.IsZero() || !firstVisibleAt.After(selectedAt) {
		fields["decode_guard_observation_exclusion"] = "missing_select_to_first_visible_interval"
		return
	}
	tMS := float64(firstVisibleAt.Sub(selectedAt)) / float64(time.Millisecond)
	observedAt := time.Now()
	s.sched.ObserveDecodeGuard(routing.DecodeGuardObservation{
		Decision: decision.DecodeGuard, InstanceID: backendID, ObservedAt: observedAt,
		PromptTokens: decision.PromptTokens, ExpectedOutput: decision.ExpectedOutputTokens,
		TMS: tMS, DMS: sample.TPOTMS, Valid: true, Source: sample.Source, Unit: sample.Unit,
	})
	fields["decode_guard_observation_submitted"] = true
	fields["decode_guard_observation_at"] = observedAt
	fields["decode_guard_observed_t_ms"] = tMS
	fields["decode_guard_observed_d_ms"] = sample.TPOTMS
	fields["decode_guard_observation_source"] = sample.Source
	fields["decode_guard_observation_unit"] = sample.Unit
}
