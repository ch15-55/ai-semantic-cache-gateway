package routing

import (
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// PDPool scopes a pick, including its capacity rechecks, to one role.
type PDPool uint8

const (
	PDAny PDPool = iota
	PDPrefill
	PDDecode
	PDUnified
)

func (p PDPool) Matches(role config.EndpointRole) bool {
	switch p {
	case PDPrefill:
		return role == config.EndpointPrefill
	case PDDecode:
		return role == config.EndpointDecode
	case PDUnified:
		return role == config.EndpointDecode || role == config.EndpointBoth || role == ""
	default:
		return true
	}
}

func (s *Scheduler) EstimatePromptTokens(model string, body []byte) int {
	if s.est == nil {
		return 0
	}
	return s.est.EstimateContextTokens(model, body)
}

func decodeWorkCost(v registry.InstanceView, work, inflight int64, output int) float64 {
	remaining := max(0, work-v.Signals.PrefillInflightTokens)
	if v.Signals.DecodingTokensVal {
		remaining = max(remaining, v.Signals.DecodingTokens)
	}
	if remaining == 0 && inflight > 0 {
		return float64(inflight) * float64(max(1, output))
	}
	return float64(remaining)
}
