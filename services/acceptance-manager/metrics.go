package main

import (
	"encoding/json"
	"math"
	"os"
	"sort"
	"time"
)

type Quantiles struct {
	P50       *float64 `json:"p50_ms"`
	P95       *float64 `json:"p95_ms"`
	P99       *float64 `json:"p99_ms"`
	Samples   int      `json:"samples"`
	Algorithm string   `json:"algorithm"`
	Unit      string   `json:"unit"`
	Label     string   `json:"label"`
}
type MetricSet struct {
	Planned                int            `json:"planned"`
	Granted                int            `json:"granted"`
	Started                int            `json:"started"`
	Completed              int            `json:"completed"`
	Succeeded              int            `json:"succeeded"`
	Failed                 int            `json:"failed"`
	Unfinished             int            `json:"unfinished"`
	NotDispatched          int            `json:"not_dispatched"`
	HTTPInflight           int            `json:"http_inflight"`
	StartedRPS             float64        `json:"started_rps"`
	CompletedRPS           float64        `json:"completed_rps"`
	SuccessRPS             float64        `json:"success_rps"`
	ErrorRate              *float64       `json:"error_rate"`
	ObservedSeconds        float64        `json:"observed_seconds"`
	HTTP429                int            `json:"http_429"`
	HTTP503                int            `json:"http_503"`
	OtherFailures          int            `json:"other_failures"`
	TTFT                   Quantiles      `json:"ttft"`
	Generation             Quantiles      `json:"generation"`
	TPOT                   Quantiles      `json:"tpot"`
	MockQueue              Quantiles      `json:"mock_queue"`
	MockDecode             Quantiles      `json:"mock_decode"`
	TPOTUnavailableReasons map[string]int `json:"tpot_unavailable_reasons"`
	CacheHitsByLayer       map[string]int `json:"cache_hits_by_layer"`
	UnknownLayerHits       int            `json:"unknown_layer_hits"`
}
type Point struct {
	Sequence      uint64   `json:"sequence"`
	GapBefore     bool     `json:"gap_before"`
	Elapsed       float64  `json:"elapsed_seconds"`
	TTFTP50       *float64 `json:"ttft_p50_ms"`
	TTFTP95       *float64 `json:"ttft_p95_ms"`
	TTFTP99       *float64 `json:"ttft_p99_ms"`
	GenerationP99 *float64 `json:"generation_p99_ms"`
	TPOTP99       *float64 `json:"tpot_p99_ms"`
	StartedRPS    float64  `json:"started_rps"`
	CompletedRPS  float64  `json:"completed_rps"`
	SuccessRPS    float64  `json:"success_rps"`
	Inflight      int      `json:"http_inflight"`
	Errors        int      `json:"errors"`
}
type Snapshot struct {
	TaskID                  string               `json:"task_id"`
	Sequence                uint64               `json:"sequence"`
	At                      time.Time            `json:"at"`
	Mode                    string               `json:"mode"`
	State                   string               `json:"state"`
	Provisional             bool                 `json:"provisional"`
	Elapsed                 float64              `json:"elapsed_seconds"`
	Concurrency             int                  `json:"configured_concurrency"`
	TokenObservationProfile string               `json:"token_observation_profile"`
	PlannedRepeatRatio      *float64             `json:"planned_repeat_ratio"`
	ActualCacheHitRatio     *float64             `json:"actual_cache_hit_ratio"`
	Cumulative              MetricSet            `json:"cumulative"`
	Rolling                 MetricSet            `json:"rolling_60s"`
	Point                   Point                `json:"point"`
	MockQueueObservation    MockQueueObservation `json:"mock_queue_observation"`
	Message                 string               `json:"message"`
}

type liveSample struct {
	Index                 int               `json:"trace_index"`
	RunID                 string            `json:"run_id"`
	RequestID             string            `json:"request_id"`
	Granted               bool              `json:"dispatch_granted"`
	Warmup                bool              `json:"warmup"`
	Failed                bool              `json:"failed"`
	Complete              bool              `json:"complete"`
	Status                *int              `json:"status"`
	Started               *time.Time        `json:"started_at"`
	HTTPStarted           *time.Time        `json:"http_started_at"`
	Terminal              *time.Time        `json:"terminal_at"`
	Finished              *time.Time        `json:"finished_at"`
	Class                 string            `json:"terminal_class"`
	TransportClass        string            `json:"transport_error_class"`
	ControlCause          string            `json:"control_cause"`
	Cache                 string            `json:"cache_status"`
	CacheLayer            string            `json:"cache_layer"`
	Backend               string            `json:"backend_id"`
	TTFT                  *float64          `json:"ttft_ms"`
	Generation            *float64          `json:"generation_ms"`
	TPOT                  *float64          `json:"tpot_ms"`
	MockQueueMS           *float64          `json:"mock_queue_ms"`
	MockDecode            *float64          `json:"decode_tpot_ms"`
	OutputUnits           int               `json:"output_units"`
	UsageObserved         bool              `json:"usage_observed"`
	OutputUnitsValid      bool              `json:"output_units_valid"`
	FirstContentObserved  bool              `json:"first_content_observed"`
	MockWorkUnits         bool              `json:"mock_work_units"`
	TokenObservation      *tokenObservation `json:"token_observation,omitempty"`
	TPOTUnavailableReason string            `json:"tpot_unavailable_reason,omitempty"`
	FirstContentNS        *int64            `json:"first_content_elapsed_ns"`
	LastContentNS         *int64            `json:"last_content_elapsed_ns"`
	Total                 float64           `json:"total_ms"`
}
type lifecycle struct {
	Schema    string `json:"schema"`
	Event     string `json:"event"`
	RunID     string `json:"run_id"`
	Index     int    `json:"trace_index"`
	Warmup    bool   `json:"warmup"`
	AtNS      int64  `json:"event_unix_ns"`
	ElapsedNS int64  `json:"event_elapsed_ns"`
}
type interval struct {
	Start    time.Time
	Terminal time.Time
	RunID    string
}

func quantile(values []float64, unit, label string) Quantiles {
	q := Quantiles{Samples: len(values), Algorithm: "nearest_rank", Unit: unit, Label: label}
	if len(values) == 0 {
		return q
	}
	sort.Float64s(values)
	at := func(p float64) *float64 { v := values[int(math.Ceil(p*float64(len(values))))-1]; return &v }
	q.P50 = at(.5)
	q.P95 = at(.95)
	q.P99 = at(.99)
	return q
}
func validNumber(v *float64) bool {
	return v != nil && !math.IsNaN(*v) && !math.IsInf(*v, 0) && *v >= 0
}
func metrics(j *job, start, end time.Time) MetricSet {
	x := MetricSet{Planned: j.planned, ObservedSeconds: end.Sub(start).Seconds(), TPOTUnavailableReasons: map[string]int{}, CacheHitsByLayer: map[string]int{"L1": 0, "L2": 0, "L3": 0}}
	if x.ObservedSeconds < .001 {
		x.ObservedSeconds = .001
	}
	var ttft, generation, decode, tpots, queues []float64
	for _, v := range j.intervals {
		if !v.Start.IsZero() && !v.Start.Before(start) && !v.Start.After(end) {
			x.Started++
		}
		if !v.Start.IsZero() && (v.Terminal.IsZero() || v.Terminal.After(end)) && !v.Start.After(end) {
			x.HTTPInflight++
		}
	}
	granted := j.control.Granted
	seenGranted := 0
	for _, s := range j.samples {
		if s.Warmup {
			continue
		}
		if s.Granted {
			seenGranted++
		}
		if !s.Granted || s.Terminal == nil {
			continue
		}
		if s.Terminal.Before(start) || s.Terminal.After(end) {
			continue
		}
		x.Completed++
		if v, reason := qualifiedTPOT(s, j.tokenProfile); v != nil {
			tpots = append(tpots, *v)
		} else {
			x.TPOTUnavailableReasons[reason]++
		}
		if s.Cache == "HIT" || s.Cache == "hit" {
			switch s.CacheLayer {
			case "L1", "L2", "L3":
				x.CacheHitsByLayer[s.CacheLayer]++
			default:
				x.UnknownLayerHits++
			}
		}
		if s.Class == "success" && !s.Failed {
			x.Succeeded++
		} else {
			x.Failed++
			if s.Status != nil && *s.Status == 429 {
				x.HTTP429++
			} else if s.Status != nil && *s.Status == 503 {
				x.HTTP503++
			} else {
				x.OtherFailures++
			}
		}
		if validNumber(s.TTFT) {
			ttft = append(ttft, *s.TTFT)
		}
		if validNumber(s.Generation) {
			generation = append(generation, *s.Generation)
		}
		if validNumber(s.MockQueueMS) {
			queues = append(queues, *s.MockQueueMS)
		}
		if validNumber(s.MockDecode) {
			decode = append(decode, *s.MockDecode)
		}
	}
	if granted < seenGranted {
		granted = seenGranted
	}
	if granted < len(j.intervals) {
		granted = len(j.intervals)
	}
	x.Granted = granted
	x.NotDispatched = j.planned - granted
	if x.NotDispatched < 0 {
		x.NotDispatched = 0
	}
	terminalAll := 0
	for _, s := range j.samples {
		if s.Granted && s.Terminal != nil {
			terminalAll++
		}
	}
	x.Unfinished = granted - terminalAll
	if x.Unfinished < 0 {
		x.Unfinished = 0
	}
	x.StartedRPS = float64(x.Started) / x.ObservedSeconds
	x.CompletedRPS = float64(x.Completed) / x.ObservedSeconds
	x.SuccessRPS = float64(x.Succeeded) / x.ObservedSeconds
	if x.Completed > 0 {
		v := float64(x.Failed) / float64(x.Completed)
		x.ErrorRate = &v
	}
	x.TTFT = quantile(ttft, "ms", "原请求准备起点至首个有效内容；含失败请求中可观测样本")
	x.Generation = quantile(generation, "ms", "首末有效内容接收时间差，可能含不完整响应的已观测生成片段")
	label := "未登记可靠 token 观测能力；改看生成窗口"
	if normalizedTokenProfile(j.tokenProfile) == tokenObservationProfileVerified {
		label = "上游 usage 经真实 token bytes 核对；首末内容接收分块时序估算，非逐 token 时间戳"
	}
	x.TPOT = quantile(tpots, "ms/token", label)
	x.MockQueue = quantile(queues, "ms", "Mock 内部实际 queue_wall_ms；按真实 request_id 关联，不代表网关队列")
	x.MockDecode = quantile(decode, "ms/work_unit", "Mock 后端生成耗时/工作单位；不是 token TPOT")
	return x
}

func (m *Manager) aggregate(j *job, now time.Time) {
	t := m.tasks[j.id]
	start := j.started
	if start.IsZero() {
		start = t.Created
	}
	rollingStart := now.Add(-60 * time.Second)
	if rollingStart.Before(start) {
		rollingStart = start
	}
	intervalStart := j.lastTick
	if intervalStart.IsZero() {
		intervalStart = start
	}
	x := metrics(j, start, now)
	rolling := metrics(j, rollingStart, now)
	pointMetrics := metrics(j, intervalStart, now)
	p := Point{Sequence: j.snapshot.Sequence + 1, GapBefore: !j.lastTick.IsZero() && now.Sub(j.lastTick) > 2500*time.Millisecond, Elapsed: now.Sub(start).Seconds(), TTFTP50: pointMetrics.TTFT.P50, TTFTP95: pointMetrics.TTFT.P95, TTFTP99: pointMetrics.TTFT.P99, GenerationP99: pointMetrics.Generation.P99, TPOTP99: pointMetrics.TPOT.P99, StartedRPS: pointMetrics.StartedRPS, CompletedRPS: pointMetrics.CompletedRPS, SuccessRPS: pointMetrics.SuccessRPS, Inflight: x.HTTPInflight, Errors: pointMetrics.Failed}
	var ratio *float64
	hits, started := 0, 0
	for _, s := range j.samples {
		if s.HTTPStarted == nil {
			continue
		}
		started++
		if s.Cache == "HIT" || s.Cache == "hit" {
			hits++
		}
	}
	if started > 0 {
		v := float64(hits) / float64(started)
		ratio = &v
	}
	j.snapshot = Snapshot{MockQueueObservation: j.mockQueue, TaskID: j.id, Sequence: j.snapshot.Sequence + 1, At: now, Mode: t.Mode, State: t.State, Provisional: !terminalState(t.State), Elapsed: p.Elapsed, Concurrency: t.Concurrency, TokenObservationProfile: normalizedTokenProfile(j.tokenProfile), PlannedRepeatRatio: j.snapshot.PlannedRepeatRatio, ActualCacheHitRatio: ratio, Cumulative: x, Rolling: rolling, Point: p, Message: t.Message}
	j.points = append(j.points, p)
	if len(j.points) > 3600 {
		copy(j.points, j.points[len(j.points)-3600:])
		j.points = j.points[:3600]
	}
	j.lastTick = now
}
func (m *Manager) snapshot(id string) Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j := m.jobs[id]; j != nil {
		s := j.snapshot
		t := m.tasks[id]
		s.TaskID = id
		s.Mode = t.Mode
		s.State = t.State
		s.Provisional = !terminalState(t.State)
		s.Concurrency = t.Concurrency
		s.TokenObservationProfile = normalizedTokenProfile(t.TokenObservationProfile)
		s.Message = t.Message
		if s.Cumulative.TTFT.Algorithm == "" {
			empty := metrics(j, t.Created, time.Now().UTC())
			s.Cumulative = empty
			s.Rolling = empty
			s.At = time.Now().UTC()
		}
		return s
	}
	var s Snapshot
	b, e := os.ReadFile(m.taskPath(id, "snapshot.json"))
	if e == nil {
		_ = json.Unmarshal(b, &s)
	}
	if t := m.tasks[id]; t != nil {
		s.TaskID = id
		s.State = t.State
		s.Mode = t.Mode
		s.Provisional = !terminalState(t.State)
		s.Message = t.Message
	}
	return s
}
