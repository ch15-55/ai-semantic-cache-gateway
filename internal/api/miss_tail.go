package api

import (
	"net/http"
	"sort"
	"sync"
	"time"
)

// MissTail keeps a bounded sample of exact misses. It stores no prompt text,
// credentials, or cross-process clock subtraction.
type MissTail struct {
	mu       sync.Mutex
	capacity int
	window   time.Duration
	slow     float64
	started  time.Time
	next     int
	full     bool
	samples  []missSample
}

type missSample struct {
	OffsetMS     int64
	InputTokens  int
	OutputTokens int
	Instance     string
	Layer        string
	Reason       string
	TTFTMS       int64
	TTFTKnown    bool
	Stages       map[string]missStage
}

type missStage struct {
	Observed bool
	MS       float64
	Source   string
}

func newMissTail(capacity int, window time.Duration, slow float64) *MissTail {
	if capacity <= 0 {
		capacity = 4096
	}
	if window <= 0 {
		window = 10 * time.Second
	}
	if slow <= 0 || slow > 1 {
		slow = 0.01
	}
	return &MissTail{
		capacity: capacity,
		window:   window,
		slow:     slow,
		started:  time.Now(),
		samples:  make([]missSample, capacity),
	}
}

func (m *MissTail) add(sample missSample) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.samples[m.next] = sample
	m.next = (m.next + 1) % m.capacity
	if m.next == 0 {
		m.full = true
	}
	m.mu.Unlock()
}

func (m *MissTail) snapshot() map[string]any {
	if m == nil {
		return map[string]any{"enabled": false}
	}
	m.mu.Lock()
	n := m.next
	if m.full {
		n = m.capacity
	}
	copied := make([]missSample, 0, n)
	if m.full {
		copied = append(copied, m.samples[m.next:]...)
		copied = append(copied, m.samples[:m.next]...)
	} else {
		copied = append(copied, m.samples[:m.next]...)
	}
	window := m.window
	slow := m.slow
	m.mu.Unlock()

	ranked := make([]missSample, 0, len(copied))
	for _, sample := range copied {
		if sample.TTFTKnown {
			ranked = append(ranked, sample)
		}
	}
	sort.Slice(ranked, func(i, j int) bool { return ranked[i].TTFTMS < ranked[j].TTFTMS })
	slowN := 0
	if len(ranked) > 0 {
		slowN = int(float64(len(ranked))*slow + 0.999999)
		if slowN < 1 {
			slowN = 1
		}
		if slowN > len(ranked) {
			slowN = len(ranked)
		}
	}
	slowest := ranked
	if slowN > 0 {
		slowest = ranked[len(ranked)-slowN:]
	}
	return map[string]any{
		"enabled":         true,
		"samples":         len(copied),
		"ttft_observed":   len(ranked),
		"slow_fraction":   slow,
		"slow_samples":    len(slowest),
		"window_ms":       window.Milliseconds(),
		"all":             missComposition(copied, window),
		"slowest":         missComposition(slowest, window),
		"stage_sources":   missStageSources(copied),
		"unobserved_note": "缺少真实观测来源的阶段保持 unobserved，不用跨进程时钟相减补数",
	}
}

func missComposition(samples []missSample, window time.Duration) map[string]any {
	input := map[string]int{}
	output := map[string]int{}
	period := map[string]int{}
	node := map[string]int{}
	reason := map[string]int{}
	for _, sample := range samples {
		input[tokenBucket(sample.InputTokens)]++
		output[tokenBucket(sample.OutputTokens)]++
		period[periodBucket(sample.OffsetMS, window)]++
		id := sample.Instance
		if id == "" {
			id = "unassigned"
		}
		node[id]++
		key := sample.Layer + "/" + sample.Reason
		if sample.Reason == "" {
			key = sample.Layer + "/unspecified"
		}
		reason[key]++
	}
	return map[string]any{
		"count": len(samples), "input_tokens": input, "output_tokens": output,
		"window": period, "instance": node, "layer_reason": reason,
	}
}

func missStageSources(samples []missSample) map[string]map[string]int {
	out := map[string]map[string]int{}
	for _, name := range []string{"client_dispatch", "connection_pool", "gateway_queue", "cache_query", "backend_queue", "prefill"} {
		out[name] = map[string]int{"observed": 0, "unobserved": 0}
	}
	for _, sample := range samples {
		for name, counts := range out {
			stage, ok := sample.Stages[name]
			if ok && stage.Observed {
				counts["observed"]++
			} else {
				counts["unobserved"]++
			}
		}
	}
	return out
}

func tokenBucket(n int) string {
	switch {
	case n < 0:
		return "unknown"
	case n < 128:
		return "0-127"
	case n < 512:
		return "128-511"
	case n < 2048:
		return "512-2047"
	default:
		return "2048+"
	}
}

func periodBucket(offsetMS int64, window time.Duration) string {
	width := window.Milliseconds()
	if width <= 0 {
		width = 10000
	}
	if offsetMS < 0 {
		offsetMS = 0
	}
	return "w" + itoa64(offsetMS/width)
}

func (s *Server) observeMissTail(fields map[string]any) {
	if s == nil || s.missTail == nil {
		return
	}
	status, _ := fields["cache_status"].(string)
	if status != cacheStatusMiss {
		return
	}
	sample := missSample{
		OffsetMS:     time.Since(s.missTail.started).Milliseconds(),
		InputTokens:  knownTokenCount(fields, "prompt_tokens", "estimated_prompt_tokens"),
		OutputTokens: knownTokenCount(fields, "completion_tokens", "expected_output_tokens"),
		Instance:     stringField(fields, "backend_id"),
		Layer:        "L1/L2",
		Reason:       stringField(fields, "cache_reason"),
		Stages:       map[string]missStage{},
	}
	if reason := stringField(fields, "semantic_reason"); reason != "" {
		sample.Layer = "L3"
		sample.Reason = reason
	}
	if ttft, ok := fields["ttft_ms"].(int64); ok && ttft >= 0 {
		sample.TTFTMS = ttft
		sample.TTFTKnown = true
	}
	sample.Stages["client_dispatch"] = missStage{Source: "not_observable_in_gateway"}
	sample.Stages["connection_pool"] = stageFrom(fields, "conn_wait_observed", "conn_wait_ms", "gateway_httptrace")
	sample.Stages["gateway_queue"] = stageFrom(fields, "queue_wait_observed", "queue_wait_ms", "gateway_queue")
	sample.Stages["cache_query"] = stageFrom(fields, "semantic_query_observed", "semantic_query_ms", "gateway_lookup")
	sample.Stages["backend_queue"] = stageFrom(fields, "stage_timing_valid", "stage_queue_wait_ms", "backend_header")
	sample.Stages["prefill"] = stageFrom(fields, "stage_timing_valid", "stage_prefill_ms", "backend_header")
	s.missTail.add(sample)
}

func knownTokenCount(fields map[string]any, actual, estimate string) int {
	for _, key := range []string{actual, estimate} {
		if _, exists := fields[key]; exists {
			if n := intField(fields, key); n > 0 {
				return n
			}
		}
	}
	return -1
}

func stageFrom(fields map[string]any, flag, value, source string) missStage {
	observed, _ := fields[flag].(bool)
	if !observed {
		return missStage{Source: "unobserved"}
	}
	return missStage{Observed: true, MS: floatField(fields, value), Source: source}
}

func intField(fields map[string]any, key string) int {
	switch v := fields[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	default:
		return 0
	}
}

func stringField(fields map[string]any, key string) string {
	v, _ := fields[key].(string)
	return v
}

func floatField(fields map[string]any, key string) float64 {
	switch v := fields[key].(type) {
	case float64:
		return v
	case int64:
		return float64(v)
	case int:
		return float64(v)
	default:
		return 0
	}
}

func (s *Server) handleMissTail(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, s.missTail.snapshot())
}
