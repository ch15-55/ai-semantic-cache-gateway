package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

type histogram struct {
	buckets map[float64]uint64
	count   uint64
	sum     float64
}

func readHistogram(m scrape, name, model string) histogram {
	out := histogram{buckets: make(map[float64]uint64)}
	for _, mm := range m[name].GetMetric() {
		h := mm.GetHistogram()
		if h == nil || !forModel(mm, model) {
			continue
		}
		out.count += h.GetSampleCount()
		out.sum += h.GetSampleSum()
		for _, bucket := range h.GetBucket() {
			out.buckets[bucket.GetUpperBound()] += bucket.GetCumulativeCount()
		}
	}
	return out
}

func finite(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

func deltaHistogram(now, prev histogram, q float64) *float64 {
	if now.count <= prev.count || now.sum < prev.sum {
		return nil
	}
	count := now.count - prev.count
	if q == 0 {
		return finite((now.sum - prev.sum) * 1000 / float64(count))
	}
	bounds := make([]float64, 0, len(now.buckets))
	for b := range now.buckets {
		if !math.IsInf(b, 0) {
			bounds = append(bounds, b)
		}
	}
	sort.Float64s(bounds)
	rank := q * float64(count)
	var last uint64
	var left float64
	for _, b := range bounds {
		if now.buckets[b] < prev.buckets[b] {
			return nil
		}
		n := now.buckets[b] - prev.buckets[b]
		if float64(n) >= rank && n > last {
			return finite(1000 * (left + (b-left)*(rank-float64(last))/float64(n-last)))
		}
		left, last = b, n
	}
	return nil
}

type cacheCounters struct {
	Enabled   *bool            `json:"enabled,omitempty"`
	Lookups   int64            `json:"lookups"`
	LayerHits map[string]int64 `json:"layer_hits"`
	Outcomes  struct {
		SemanticHit int64 `json:"semantic_hit_l3"`
	} `json:"outcomes"`
	Semantic struct {
		Skips struct {
			Breaker int64 `json:"breaker_open"`
			Rerank  int64 `json:"rerank_breaker_open"`
		} `json:"skips"`
	} `json:"semantic_l3"`
}

type replica struct {
	ID      string   `json:"id"`
	Model   string   `json:"model"`
	Healthy bool     `json:"healthy"`
	Breaker string   `json:"breaker"`
	SoftPD  *pdState `json:"soft_pd,omitempty"`
	Slots   *int64   `json:"slots"`
	Total   int64    `json:"total_requests"`
	Signals struct {
		Inflight    int64   `json:"inflight"`
		KV          float64 `json:"backend_kv_cache_usage"`
		KVValid     bool    `json:"backend_kv_cache_usage_valid"`
		Prefix      float64 `json:"backend_prefix_cache_hit_rate"`
		PrefixValid bool    `json:"backend_prefix_cache_hit_rate_valid"`
		TTFT        float64 `json:"ewma_ttft_ms"`
		TPOT        float64 `json:"ewma_tpot_ms"`
		TPOTValid   bool    `json:"ewma_tpot_valid"`
		Samples     int64   `json:"samples"`
	} `json:"signals"`
}

type metricPoint struct {
	Count      float64
	Success    float64
	Errors     float64
	Rejected   float64
	Inflight   *float64
	Generation *float64
	TTFT, TPOT histogram
}

func metricsFor(m scrape, model string) metricPoint {
	p := metricPoint{
		TTFT: readHistogram(m, "routecache_ttft_seconds", model),
		TPOT: readHistogram(m, "routecache_decode_tpot_seconds", model),
	}
	for _, mm := range m["routecache_requests_total"].GetMetric() {
		if !forModel(mm, model) {
			continue
		}
		status, _ := strconv.Atoi(metricLabel(mm, "status"))
		val := metricValue(mm)
		p.Count += val
		switch {
		case status >= 200 && status < 300:
			p.Success += val
		case status == 429:
			p.Rejected += val
		case status >= 500 && status < 600:
			p.Errors += val
		}
	}
	for _, mm := range m["routecache_inflight_requests"].GetMetric() {
		p.Inflight = finite(metricValue(mm))
	}
	for _, mm := range m["process_start_time_seconds"].GetMetric() {
		p.Generation = finite(metricValue(mm))
	}
	return p
}

type nodePoint struct {
	Inflight int64    `json:"inflight"`
	KV       *float64 `json:"kv"`
}

type chartPoint struct {
	Time     time.Time            `json:"time"`
	RPS      *float64             `json:"rps"`
	Inflight *float64             `json:"in_flight"`
	P50      *float64             `json:"ttft_p50_ms"`
	P95      *float64             `json:"ttft_p95_ms"`
	P99      *float64             `json:"ttft_p99_ms"`
	TPOT     *float64             `json:"tpot_ms"`
	HitRate  *[3]float64          `json:"hit_rates"`
	Nodes    map[string]nodePoint `json:"nodes"`
}

type sampleSet struct {
	time    time.Time
	metrics *metricPoint
	cache   *cacheCounters
	nodes   map[string]int64
}

type monitorReply struct {
	Time     time.Time         `json:"time"`
	Point    chartPoint        `json:"point"`
	History  []chartPoint      `json:"history"`
	Source   map[string]string `json:"sources"`
	Metrics  map[string]any    `json:"prometheus"`
	Debug    map[string]any    `json:"debug"`
	Replicas []replica         `json:"replicas"`
	CV       *float64          `json:"cv"`
	Limit    *int64            `json:"configured_limit"`
	Live     map[string]any    `json:"comparison"`
	V2       engineTelemetry   `json:"v2"`
}

type monitorState struct {
	mu         sync.Mutex
	revision   uint64
	ready      bool
	series     []chartPoint
	previous   sampleSet
	window     []sampleSet
	reply      monitorReply
	limit      *int64
	configPath string
}

func instanceCV(window []sampleSet, current sampleSet) *float64 {
	if len(current.nodes) < 2 {
		return nil
	}
	for _, prev := range window {
		if current.time.Sub(prev.time) < 3*time.Second || len(prev.nodes) != len(current.nodes) {
			continue
		}
		var values []float64
		for id, now := range current.nodes {
			then, exists := prev.nodes[id]
			if !exists || now < then {
				break
			}
			values = append(values, float64(now-then))
		}
		if len(values) != len(current.nodes) {
			continue
		}
		var avg float64
		for _, v := range values {
			avg += v
		}
		avg /= float64(len(values))
		if avg == 0 {
			return nil
		}
		var variance float64
		for _, v := range values {
			variance += (v - avg) * (v - avg)
		}
		return finite(math.Sqrt(variance/float64(len(values))) / avg)
	}
	return nil
}

func layerRate(cur, prev *cacheCounters) *[3]float64 {
	if cur == nil || prev == nil || cur.Lookups <= prev.Lookups {
		return nil
	}
	den := float64(cur.Lookups - prev.Lookups)
	rate := [3]float64{}
	for i, k := range []string{"L1", "L2", "L3"} {
		n := cur.LayerHits[k] - prev.LayerHits[k]
		if k == "L3" {
			n = cur.Outcomes.SemanticHit - prev.Outcomes.SemanticHit
		}
		if n < 0 || float64(n) > den {
			return nil
		}
		rate[i] = float64(n) / den
	}
	return &rate
}

func (a *app) getMonitor(w http.ResponseWriter, r *http.Request) {
	ok(w, a.monitorSnapshot(r.Context()))
}

func (a *app) monitorSnapshot(ctx context.Context) monitorReply {
	s := a.siteView()
	m := &a.monitor
	m.mu.Lock()
	if !m.ready || m.revision != s.revision || time.Since(m.reply.Time) >= 950*time.Millisecond {
		a.refreshMonitor(ctx, s, m)
	}
	reply := m.reply
	m.mu.Unlock()
	return reply
}

func (a *app) refreshMonitor(ctx context.Context, s siteSettings, m *monitorState) {
	now := time.Now()
	if !m.ready || m.revision != s.revision {
		m.ready, m.revision = true, s.revision
		m.series, m.window = nil, nil
		m.previous = sampleSet{}
		m.configPath, m.limit = "", nil
	}
	reply := monitorReply{Time: now, Source: make(map[string]string), Metrics: make(map[string]any), Debug: make(map[string]any), Replicas: []replica{}}
	point := chartPoint{Time: now, Nodes: make(map[string]nodePoint)}
	cur := sampleSet{time: now, nodes: make(map[string]int64)}
	paths := []string{"metrics", "cache", "instances", "pressure", "affinity"}
	type response struct {
		body   []byte
		status int
		err    error
	}
	results := make([]response, len(paths))
	var wg sync.WaitGroup
	for i, name := range paths {
		wg.Go(func() {
			path, key := "/metrics", ""
			if name != "metrics" {
				path, key = "/debug/"+name, s.GatewayKey
			}
			if name == "affinity" {
				key = s.GatewayAdminKey
			}
			b, code, err := fetch(ctx, a.probe, "GET", s.Gateway+path, key)
			results[i] = response{b, code, err}
		})
	}
	wg.Wait()
	var metrics scrape
	var affinity, cache []byte
	for i, result := range results {
		name := paths[i]
		if result.err != nil || result.status != 200 {
			reply.Source[name] = fmt.Sprintf("不可用（HTTP %d）", result.status)
			continue
		}
		reply.Source[name] = "ok"
		if name == "metrics" {
			scr, err := parseScrape(result.body)
			if err == nil && len(scr) > 0 {
				metrics = scr
				p := metricsFor(scr, s.Model)
				cur.metrics = &p
			} else {
				reply.Source[name] = "Prometheus 解析失败"
			}
			continue
		}
		var raw map[string]any
		if json.Unmarshal(result.body, &raw) != nil || raw == nil {
			reply.Source[name] = "JSON 解析失败"
			continue
		}
		if name != "affinity" {
			reply.Debug[name] = a.mask.value(raw)
		}
		switch name {
		case "affinity":
			affinity = result.body
		case "cache":
			cache = result.body
			var c cacheCounters
			if json.Unmarshal(result.body, &c) == nil && (c.Enabled == nil || *c.Enabled) {
				cur.cache = &c
			}
		case "instances":
			var rows struct {
				Instances []replica `json:"instances"`
			}
			if json.Unmarshal(result.body, &rows) != nil {
				continue
			}
			for _, v := range rows.Instances {
				if v.Model != s.Model {
					continue
				}
				v = a.safeReplica(v)
				var kv *float64
				if v.Signals.KVValid {
					kv = finite(v.Signals.KV)
				}
				reply.Replicas = append(reply.Replicas, v)
				point.Nodes[v.ID] = nodePoint{v.Signals.Inflight, kv}
				cur.nodes[v.ID] = v.Total
			}
		}
	}
	reply.V2 = a.telemetry(metrics, s.Model, reply.Replicas, affinity, cache)
	previous := m.previous
	windowSeconds := now.Sub(previous.time).Seconds()
	if p := cur.metrics; p != nil {
		reply.Metrics["requests_total"] = p.Count
		reply.Metrics["success_total"] = p.Success
		reply.Metrics["errors_5xx"] = p.Errors
		reply.Metrics["rejected_429"] = p.Rejected
		reply.Metrics["ttft_samples_total"] = p.TTFT.count
		reply.Metrics["decode_tpot_samples_total"] = p.TPOT.count
		point.Inflight = p.Inflight
		if old := previous.metrics; old != nil && windowSeconds > 0 && windowSeconds <= 5 &&
			p.Count >= old.Count && p.Success >= old.Success &&
			(p.Generation == nil || old.Generation == nil || *p.Generation == *old.Generation) {
			point.RPS = finite((p.Success - old.Success) / windowSeconds)
			point.P50 = deltaHistogram(p.TTFT, old.TTFT, .50)
			point.P95 = deltaHistogram(p.TTFT, old.TTFT, .95)
			point.P99 = deltaHistogram(p.TTFT, old.TTFT, .99)
			point.TPOT = deltaHistogram(p.TPOT, old.TPOT, 0)
		}
	}
	if cur.cache != nil {
		reply.Metrics["l3_breaker_skips"] = cur.cache.Semantic.Skips.Breaker + cur.cache.Semantic.Skips.Rerank
	}
	if windowSeconds > 0 && windowSeconds <= 5 {
		point.HitRate = layerRate(cur.cache, previous.cache)
	}
	for len(m.window) > 0 && now.Sub(m.window[0].time) > 30*time.Second {
		m.window = m.window[1:]
	}
	if len(cur.nodes) > 0 {
		reply.CV = instanceCV(m.window, cur)
		m.window = append(m.window, cur)
	}
	m.previous = cur
	if path := a.process.view().Config; m.limit == nil || m.configPath != path {
		m.configPath, m.limit = path, nil
		if path != "" {
			s.managed = path
		}
		if doc, err := configSource(s, ""); err == nil {
			if node, _ := yamlField(doc, "routing.max_concurrency_per_instance", nil); node != nil {
				if n, err := strconv.ParseInt(node.Value, 10, 64); err == nil && n > 0 {
					m.limit = &n
				}
			}
		}
	}
	reply.Limit = m.limit
	first := 0
	for first < len(m.series) && (now.Sub(m.series[first].Time) > 120*time.Second || len(m.series)-first >= 120) {
		first++
	}
	m.series = append(append([]chartPoint{}, m.series[first:]...), point)
	reply.History, reply.Point = m.series, point
	reply.Live = a.liveComparison(s, point)
	m.reply = reply
}
