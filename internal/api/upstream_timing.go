package api

import "time"

// Backend feedback uses the actual final adapter invocation, independently of
// the client clock. An unread response held behind semantic proof is unknown.
func recordUpstreamFirstVisible(fields map[string]any, start, at time.Time) {
	if fields["upstream_ttft_unobserved_reason"] != nil {
		return
	}
	dispatchNS, ok := fields["upstream_attempt_dispatch_elapsed_ns"].(int64)
	if !ok {
		return
	}
	ns := at.Sub(start).Nanoseconds() - dispatchNS
	if ns <= 0 {
		return
	}
	fields["upstream_first_visible_ttft_ns"] = ns
	fields["upstream_first_visible_ttft_ms"] = float64(ns) / float64(time.Millisecond)
}

func upstreamFirstVisibleTTFTMS(fields map[string]any) float64 {
	if fields["upstream_ttft_unobserved_reason"] != nil {
		return 0 // No sample, never a measured zero-latency backend.
	}
	if ns, ok := fields["upstream_first_visible_ttft_ns"].(int64); ok && ns > 0 {
		return float64(ns) / float64(time.Millisecond)
	}
	return 0
}
