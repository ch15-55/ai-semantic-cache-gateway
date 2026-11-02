package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
)

type MockDemoConfig struct {
	Scenario    string   `json:"scenario"`
	Path        string   `json:"path"`
	MaxRequests int      `json:"max_requests"`
	RepeatRatio *float64 `json:"repeat_ratio,omitempty"`
}
type MockDemoEntry struct {
	Index         int    `json:"index"`
	Kind          string `json:"kind"`
	SourceIndex   int    `json:"source_index"`
	IdentityIndex int    `json:"identity_index"`
	PromptSHA256  string `json:"prompt_sha256"`
	Prompt        string `json:"prompt"`
	AtMS          int64  `json:"at_ms"`
}
type MockDemoPlan struct {
	Schema         string          `json:"schema"`
	Planned        int             `json:"planned"`
	NewRequests    int             `json:"new_requests"`
	RepeatRequests int             `json:"repeat_requests"`
	RepeatRatio    float64         `json:"repeat_ratio"`
	InputSHA256    string          `json:"input_sha256"`
	PlanSHA256     string          `json:"plan_sha256"`
	RepeatStartMS  int64           `json:"repeat_start_ms"`
	Entries        []MockDemoEntry `json:"entries"`
}

func digestJSON(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (m *Manager) mockConcurrency() int {
	n := m.maxConcurrency()
	if n > 200 {
		n = 200
	}
	return n
}

func defaultDemoMock(s string) *MockConfig {
	c := &MockConfig{Preset: "轻量正常服务", Seed: 20261102, PrefillMS: 30, DecodeMS: 2, TokensMin: 16, TokensMax: 32, BatchMax: 1, QueueThreshold: 16, QueueSlopeMS: 40, QueueCapMS: 100, PrefixCapacity: 0, PrefixFactor: .25, MaxInflight: 200}
	if s == "backpressure" {
		c.Preset = "负载退化"
		c.MaxInflight = 2
		c.QueueThreshold = 1
		c.QueueSlopeMS = 100
		c.QueueCapMS = 500
	}
	if s == "failure" {
		c.UnavailableRate = .2
		c.OverloadRate = .2
	}
	return c
}

// Normalization is shared by preview and the real dispatch entry. It does not
// create directories, leases or processes and never changes supplied templates.
func (m *Manager) normalizeMockDemo(q TaskRequest) (TaskRequest, *MockDemoPlan, *apiError) {
	if q.MockDemo == nil {
		return q, nil, nil
	}
	fail := func(field, msg string) (TaskRequest, *MockDemoPlan, *apiError) {
		return q, nil, &apiError{Code: "invalid_mock_demo", Message: msg, Field: field}
	}
	c := *q.MockDemo
	q.MockDemo = &c
	if q.Mode == "" {
		q.Mode = "mock"
	}
	if q.Kind == "" {
		q.Kind = "custom"
	}
	if q.Mode != "mock" || q.Kind != "custom" {
		return fail("mock_demo", "Mock 演示只允许 mock/custom")
	}
	if c.Scenario == "" {
		c.Scenario = "cache"
	}
	if c.Path == "" {
		c.Path = "gateway"
	}
	if c.Scenario != "normal" && c.Scenario != "cache" && c.Scenario != "backpressure" && c.Scenario != "failure" {
		return fail("mock_demo.scenario", "未知演示场景")
	}
	if c.Path != "direct" && c.Path != "gateway" {
		return fail("mock_demo.path", "仅允许 direct/gateway，不接收任意目标 URL")
	}
	if c.MaxRequests == 0 {
		c.MaxRequests = 64
	}
	if c.MaxRequests < 1 || c.MaxRequests > m.c.MaxRequests || c.MaxRequests > 100000 {
		return fail("mock_demo.max_requests", fmt.Sprintf("请求预算必须为 1–%d，未自动截断", m.c.MaxRequests))
	}
	if c.RepeatRatio == nil {
		v := .5
		if c.Scenario == "normal" {
			v = 0
		}
		c.RepeatRatio = &v
	}
	if math.IsNaN(*c.RepeatRatio) || math.IsInf(*c.RepeatRatio, 0) || *c.RepeatRatio < 0 || *c.RepeatRatio >= 1 {
		return fail("mock_demo.repeat_ratio", "重复率须为 0（含）到 1（不含）")
	}
	if q.Concurrency == 0 {
		q.Concurrency = 2
		if c.Scenario == "backpressure" {
			q.Concurrency = 8
		}
	}
	if q.Concurrency > m.mockConcurrency() {
		return fail("concurrency", fmt.Sprintf("Mock 并发上限为 %d", m.mockConcurrency()))
	}
	if q.Duration == 0 {
		q.Duration = 30
	}
	if q.Mock == nil {
		q.Mock = defaultDemoMock(c.Scenario)
	}
	if q.Model == "" && m.resource != nil {
		q.Model = m.resource.MockModel
	}
	if e := validateRequest(q); e != nil {
		return q, nil, e
	}
	repeats := int(math.Floor(float64(c.MaxRequests) * *c.RepeatRatio))
	news := c.MaxRequests - repeats
	if len(q.Inputs) > news {
		return fail("inputs", "NEW 请求数不足以保留全部输入模板；请增加请求预算或降低重复率")
	}
	p := &MockDemoPlan{Schema: "routecache-mock-demo-plan-v1", Planned: c.MaxRequests, NewRequests: news, RepeatRequests: repeats, RepeatRatio: float64(repeats) / float64(c.MaxRequests), InputSHA256: digestJSON(struct {
		Inputs []string
		System string
	}{q.Inputs, q.SystemPrompt}), Entries: make([]MockDemoEntry, 0, c.MaxRequests)}
	total := len(q.SystemPrompt)
	longest := 0
	for i := 1; i <= news; i++ {
		source := (i - 1) % len(q.Inputs)
		prompt := q.Inputs[source] + "\n[RouteCache demo sample " + strconv.Itoa(i) + "]"
		if len(prompt) > 64<<10 {
			return fail("inputs", fmt.Sprintf("展开样本 %d 超过 64 KiB；输入未截断", i))
		}
		total += len(prompt)
		if len(prompt) > longest {
			longest = len(prompt)
		}
		sum := sha256.Sum256([]byte(prompt))
		p.Entries = append(p.Entries, MockDemoEntry{Index: i, Kind: "new", SourceIndex: source + 1, IdentityIndex: i, PromptSHA256: hex.EncodeToString(sum[:]), Prompt: prompt})
	}
	// Every unique NEW can finish before a REPEAT is eligible. This conservative
	// upper bound uses the actual selected Mock curve, including prompt growth.
	if repeats > 0 {
		per := float64(q.Mock.QueueCapMS) + float64(q.Mock.PrefillMS)*(1+float64((longest+len(q.SystemPrompt))/100)*.25) + float64(q.Mock.DecodeMS*q.Mock.TokensMax)*q.Mock.BatchMax + 250
		p.RepeatStartMS = int64(math.Ceil(float64((news+q.Concurrency-1)/q.Concurrency) * per))
		if p.RepeatStartMS >= int64(q.Duration)*1000 {
			return fail("duration_seconds", "最长时长不足以完成 NEW 批次后再派发 REPEAT；请增加时长或减少请求/延迟")
		}
	}
	for i := 0; i < repeats; i++ {
		v := p.Entries[i%news]
		v.Index = news + i + 1
		v.Kind = "repeat"
		v.AtMS = p.RepeatStartMS
		p.Entries = append(p.Entries, v)
		total += len(v.Prompt)
	}
	if total > 4<<20 {
		return fail("inputs", "展开后的请求文本总量超过 4 MiB；未截断输入")
	}
	// The digest deliberately excludes arm path and task identity, but binds every
	// execution parameter, original private template, schedule and seed.
	normalized := q
	dc := c
	dc.Path = ""
	normalized.MockDemo = &dc
	p.PlanSHA256 = digestJSON(struct {
		Request TaskRequest
		Entries []MockDemoEntry
	}{normalized, p.Entries})
	var traceBytes int64
	for _, v := range p.Entries {
		b, _ := json.Marshal(map[string]any{"i": v.Index, "at_ms": v.AtMS, "kind": v.Kind, "prompt": v.Prompt, "system": q.SystemPrompt, "max_tokens": q.Mock.TokensMax, "stream": true})
		traceBytes += int64(len(b) + 1)
	}
	if traceBytes > m.c.MaxTraceBytes {
		return fail("inputs", "完整展开轨迹超过安装容量；未创建任务")
	}
	if b, e := json.Marshal(p); e != nil || len(b) > 25<<20 {
		return fail("inputs", "展开预览计划超过 25 MiB；整批拒绝，未截断")
	}
	return q, p, nil
}

func (m *Manager) handleMockDemo(w http.ResponseWriter, r *http.Request, path string) {
	switch {
	case path == "capabilities" && r.Method == "GET":
		m.mu.Lock()
		defer m.mu.Unlock()
		model := ""
		if m.resource != nil {
			model = m.resource.MockModel
		}
		reply(w, 200, map[string]any{"version": version, "available": m.resourceAllows("mock") && !m.blocked && !m.stopping, "model_id": model, "max_concurrency": m.mockConcurrency(), "max_requests": m.c.MaxRequests, "default_max_requests": 64, "default_duration_seconds": 30, "default_concurrency": 2, "scenarios": []string{"normal", "cache", "backpressure", "failure"}, "runtime_owned": m.desktop != nil, "comparison_busy": m.comparisonActive != ""})
	case path == "preview" && r.Method == "POST":
		var q TaskRequest
		if !decode(w, r, &q) {
			return
		}
		if q.MockDemo == nil {
			q.MockDemo = &MockDemoConfig{}
		}
		q, p, e := m.normalizeMockDemo(q)
		if e != nil {
			reply(w, 400, e)
			return
		}
		reply(w, 200, map[string]any{"normalized_request": q, "plan": p, "formal_acceptance": false})
	case path == "runtime/shutdown" && r.Method == "POST":
		m.shutdownDesktop(w, r)
	case path == "comparisons" || strings.HasPrefix(path, "comparisons/"):
		m.handleComparison(w, r, strings.TrimPrefix(path, "comparisons"))
	default:
		fail(w, 404, "not_found", "Mock 演示接口不存在")
	}
}

func (m *Manager) resourceID() string {
	if m.resource == nil {
		return ""
	}
	return m.resource.ResourceID
}

func demoPlanSummary(j *job) any {
	if j.demoPlan == nil {
		return nil
	}
	p := j.demoPlan
	return map[string]any{"plan_sha256": p.PlanSHA256, "input_sha256": p.InputSHA256, "planned": p.Planned, "new_requests": p.NewRequests, "repeat_requests": p.RepeatRequests, "repeat_ratio": p.RepeatRatio, "repeat_start_ms": p.RepeatStartMS}
}
