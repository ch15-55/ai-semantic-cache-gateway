package routing

import "maas-smart-gateway/internal/registry"

func (s *Scheduler) effectiveKVPressure(v registry.InstanceView, load *schedLoad, capacity int64) (float64, bool) {
	usage, ok := s.kvUsageFor(v)
	if !ok || capacity <= 0 {
		return clamp01(usage), ok
	}
	unobserved := v.Signals.PrefillInflightTokens
	if load != nil {
		unobserved += load.reservedTokens[v.ID]
	}
	return clamp01(usage + float64(unobserved)/float64(capacity)), true
}

// prefillBurstLoad reads the reservation snapshot before the live counters, so
// OnRequestStart -> Commit cannot make an in-flight request disappear.
func (s *Scheduler) prefillBurstLoad(v registry.InstanceView, load *schedLoad) (inflight, pending, tokens int64) {
	if load == nil {
		load = s.captureSchedLoad()
	}
	work := registry.LiveWorkCounters{
		Concurrency:           v.Signals.Concurrency,
		ActiveDecode:          v.Signals.ActiveDecode,
		PrefillInflightTokens: v.Signals.PrefillInflightTokens,
	}
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			work = inst.LiveWorkSnapshot()
		}
	}
	inflight = work.Concurrency + int64(load.reserved[v.ID])
	return inflight, max(0, inflight-work.ActiveDecode), max(0, work.PrefillInflightTokens+load.reservedTokens[v.ID])
}

// clusterKVPressure applies only when every serving replica has a measurement.
func (s *Scheduler) clusterKVPressure(views []registry.InstanceView, load *schedLoad, capacity int64) (float64, bool) {
	var total float64
	serving := 0
	for _, v := range views {
		if !v.Healthy || v.Breaker != registry.BreakerClosed {
			continue
		}
		usage, measured := s.effectiveKVPressure(v, load, capacity)
		if !measured {
			return 0, false
		}
		total += usage
		serving++
	}
	if serving == 0 {
		return 0, false
	}
	return total / float64(serving), true
}
