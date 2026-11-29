// 模块边界声明
// 职责 同副本 Prefill 与 Decode 的阶段压力评分。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

const (
	softPDPrefillIsolated = "prefill_isolated"
	softPDDecodeProtected = "decode_protected"
	softPDPrefixExempt    = "prefix_exempt"
	softPDFallback        = "fallback"
)

type softPDScore struct {
	role             string
	pressure         float64
	serving          bool
	decodeRoom       bool
	decodeCongestion float64
	isolatedPrefill  bool
	idleDecode       bool
}

type legacyPrefixTokenProvider interface {
	LegacyPrefixTokens(body []byte) int
}

func (s *Scheduler) softPDLegacyCoverage(sc scoreContext, body []byte) float64 {
	if !sc.Config.SoftPD.Enabled || sc.promptTokens < sc.Config.SoftPD.LongPromptTokens ||
		sc.pressureAffinity != nil || sc.AffinityKey == "" {
		return 0
	}
	if p, ok := s.affinity.(legacyPrefixTokenProvider); ok {
		return clamp01(float64(p.LegacyPrefixTokens(body)) / float64(sc.promptTokens))
	}
	return 0
}

func scoreSoftPD(cfg config.SoftPDConf, prompt int, cachedRatio float64, v registry.InstanceView, inflight int64) softPDScore {
	score := softPDScore{serving: v.Healthy && v.Breaker == registry.BreakerClosed}
	prefillHeavy := v.Signals.PrefillInflightTokens >= cfg.PrefillHeavyTokens
	switch {
	case prompt >= cfg.LongPromptTokens && cachedRatio >= cfg.PrefixHitExemptRatio:
		score.role = softPDPrefixExempt
	case float64(prompt)*(1-cachedRatio) >= float64(cfg.LongPromptTokens):
		score.role = softPDPrefillIsolated
		decoding := v.Signals.ActiveDecode
		if !prefillHeavy {
			// Small prefills and reservations can reach decode before this
			// long prefill completes, even before the first content is seen.
			decoding = max(decoding, inflight)
		} else if decoding > 0 {
			// Extending an active overlap puts the same streams at risk again.
			decoding = max(decoding, cfg.DecodeHeavyActive)
		}
		load := clamp01(float64(decoding) / float64(cfg.DecodeHeavyActive))
		score.pressure = load * (2 - load)
	default:
		score.role = softPDDecodeProtected
		if prefillHeavy {
			score.isolatedPrefill = v.Signals.ActiveDecode == 0
			score.pressure = 1
		} else {
			active := max(inflight, v.Signals.ActiveDecode)
			score.idleDecode = active == 0 && v.Signals.QueueDepth == 0
			score.decodeRoom = active > 0 && active < cfg.DecodeHeavyActive && v.Signals.QueueDepth == 0
			score.decodeCongestion = softPDDecodeCongestion(active, cfg.DecodeHeavyActive, v.Signals.QueueDepth)
		}
	}
	return score
}

// A half-full decode lane can still absorb a short request. Above that
// point, ramp towards full pressure before the hard decode-heavy threshold.
func softPDDecodeCongestion(active, heavy, queued int64) float64 {
	if queued > 0 {
		return 1
	}
	load := float64(active) / float64(max(1, heavy))
	return clamp01((load - .5) / .40)
}

func applySoftPD(rows []ScoreBreakdown, cfg config.SoftPDConf) {
	if !cfg.Enabled {
		return
	}
	compatible, isolatedPrefill := false, false
	idleDecode := 0
	quietestDecode := 1.0
	for i := range rows {
		score := rows[i].softPD
		isolatedPrefill = isolatedPrefill || score.serving && score.isolatedPrefill
		if score.serving && score.pressure < 1 {
			compatible = true
			if score.idleDecode {
				idleDecode++
			}
			if score.decodeRoom {
				quietestDecode = min(quietestDecode, score.decodeCongestion)
			}
		}
	}
	if !compatible {
		return
	}
	// Preserve the last idle replica for a future prefill burst when the
	// available Decode lanes still have room for more short requests.
	spread := 1.0
	if idleDecode == 1 && !isolatedPrefill {
		spread = .25
	}
	// Admission still sees every candidate. Heavy replicas receive the same
	// penalty, preserving their base order if lighter replicas run out of slots.
	for i := range rows {
		row := &rows[i]
		score := row.softPD
		penalty := cfg.IsolatePenalty * score.pressure
		if score.idleDecode && quietestDecode < 1 {
			penalty = cfg.IsolatePenalty * .75 * (1 - quietestDecode*spread)
		} else if idleDecode > 0 && score.role == softPDDecodeProtected {
			congestion := score.decodeCongestion
			if score.decodeRoom {
				congestion *= spread
			}
			penalty = max(penalty, cfg.IsolatePenalty*.85*congestion)
		}
		if penalty > 0 {
			row.Cost += penalty
			row.Contribution["soft_pd"] = penalty
		}
	}
}

func (s softPDScore) decisionRole() string {
	if s.pressure >= 1 {
		return softPDFallback
	}
	return s.role
}

// SoftPDInstanceState is the live phase load shown by /debug/instances.
type SoftPDInstanceState struct {
	PrefillInflightTokens int64  `json:"prefill_inflight_tokens"`
	ActiveDecode          int64  `json:"active_decode"`
	Role                  string `json:"role"`
}

func (s *Scheduler) SoftPDInstanceView(v registry.InstanceView) *SoftPDInstanceState {
	if s == nil {
		return nil
	}
	cfg := s.routeConfig().SoftPD
	if !cfg.Enabled {
		return nil
	}
	prefillHeavy := v.Signals.PrefillInflightTokens >= cfg.PrefillHeavyTokens
	decodeHeavy := v.Signals.ActiveDecode >= cfg.DecodeHeavyActive
	role := "balanced"
	switch {
	case prefillHeavy && decodeHeavy:
		role = "mixed"
	case prefillHeavy:
		role = "prefill_heavy"
	case decodeHeavy:
		role = "decode_heavy"
	}
	return &SoftPDInstanceState{v.Signals.PrefillInflightTokens, v.Signals.ActiveDecode, role}
}
