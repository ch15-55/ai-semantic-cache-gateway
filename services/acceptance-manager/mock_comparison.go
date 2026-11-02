package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type comparisonContextKey struct{}
type MockImprovement struct {
	TTFTP99       *float64 `json:"ttft_p99"`
	GenerationP99 *float64 `json:"generation_p99"`
	SuccessRPS    *float64 `json:"success_rps"`
}
type MockComparison struct {
	ID               string          `json:"id"`
	State            string          `json:"state"`
	Created          time.Time       `json:"created_at"`
	Updated          time.Time       `json:"updated_at"`
	Request          TaskRequest     `json:"request"`
	PlanSHA256       string          `json:"plan_sha256"`
	DirectTaskID     *string         `json:"direct_task_id"`
	GatewayTaskID    *string         `json:"gateway_task_id"`
	StopRequested    bool            `json:"stop_requested"`
	Comparable       bool            `json:"comparable"`
	Reasons          []string        `json:"reasons"`
	DirectSnapshot   *Snapshot       `json:"direct_snapshot"`
	GatewaySnapshot  *Snapshot       `json:"gateway_snapshot"`
	Improvement      MockImprovement `json:"improvement_percent"`
	FormalAcceptance bool            `json:"formal_acceptance"`
	Key              string          `json:"idempotency_key"`
	BodyHash         string          `json:"body_hash"`
}

func comparisonTerminal(state string) bool {
	return state == "finalized" || state == "stopped" || state == "failed" || state == "interrupted"
}
func (m *Manager) comparisonPath(id string) string {
	return filepath.Join(m.c.DataDir, "comparisons", id+".json")
}
func (m *Manager) initComparisons() error {
	m.comparisons = map[string]*MockComparison{}
	dir := filepath.Join(m.c.DataDir, "comparisons")
	if e := os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	items, e := os.ReadDir(dir)
	if e != nil {
		return e
	}
	if len(items) > m.c.MaxHistory {
		return errors.New("comparison history exceeds capacity")
	}
	for _, entry := range items {
		id := strings.TrimSuffix(entry.Name(), ".json")
		if entry.IsDir() || !validID(id) || entry.Name() != id+".json" {
			continue
		}
		info, e := entry.Info()
		if e != nil || info.Size() > 25<<20 {
			return errors.New("comparison history unavailable or oversized")
		}
		var c MockComparison
		if e = readDemoJSON(m.comparisonPath(id), &c); e != nil || c.ID != id {
			return errors.New("comparison history corrupt")
		}
		if !comparisonTerminal(c.State) {
			c.State = "interrupted"
			c.Comparable = false
			c.Reasons = append(c.Reasons, "manager_restart_interrupted_comparison")
			c.Updated = time.Now().UTC()
			if e = writeJSON(m.comparisonPath(id), c); e != nil {
				return e
			}
		}
		m.comparisons[id] = &c
	}
	return nil
}
func (m *Manager) saveComparison(c *MockComparison) bool {
	c.Updated = time.Now().UTC()
	if writeJSON(m.comparisonPath(c.ID), c) != nil {
		m.blocked = true
		c.State = "failed"
		c.Comparable = false
		c.Reasons = append(c.Reasons, "comparison_persistence_failed")
		return false
	}
	return true
}
func (m *Manager) comparisonView(id string) MockComparison {
	m.mu.Lock()
	c := *m.comparisons[id]
	c.Reasons = append([]string{}, c.Reasons...)
	m.mu.Unlock()
	c.Key = ""
	c.BodyHash = ""
	if c.DirectTaskID != nil {
		s := m.snapshot(*c.DirectTaskID)
		c.DirectSnapshot = &s
	}
	if c.GatewayTaskID != nil {
		s := m.snapshot(*c.GatewayTaskID)
		c.GatewaySnapshot = &s
	}
	return c
}
func (m *Manager) handleComparison(w http.ResponseWriter, r *http.Request, path string) {
	if path == "" && r.Method == "POST" {
		m.createComparison(w, r)
		return
	}
	if path == "" && r.Method == "GET" {
		m.mu.Lock()
		ids := make([]string, 0, len(m.comparisons))
		for id := range m.comparisons {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return m.comparisons[ids[i]].Created.After(m.comparisons[ids[j]].Created) })
		m.mu.Unlock()
		if len(ids) > 50 {
			ids = ids[:50]
		}
		out := make([]MockComparison, 0, len(ids))
		for _, id := range ids {
			out = append(out, m.comparisonView(id))
		}
		reply(w, 200, map[string]any{"items": out, "next_cursor": ""})
		return
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) > 2 || !validID(parts[0]) {
		fail(w, 404, "not_found", "对照不存在")
		return
	}
	id := parts[0]
	m.mu.Lock()
	c := m.comparisons[id]
	if c == nil {
		m.mu.Unlock()
		fail(w, 404, "not_found", "对照不存在")
		return
	}
	if len(parts) == 2 && parts[1] == "stop" && r.Method == "POST" {
		if !comparisonTerminal(c.State) {
			c.StopRequested = true
			for _, tid := range []*string{c.DirectTaskID, c.GatewayTaskID} {
				if tid != nil {
					if j := m.jobs[*tid]; j != nil {
						j.requestStop()
					}
				}
			}
			m.saveComparison(c)
		}
		m.mu.Unlock()
		reply(w, 200, m.comparisonView(id))
		return
	}
	m.mu.Unlock()
	if len(parts) == 1 && r.Method == "GET" {
		reply(w, 200, m.comparisonView(id))
		return
	}
	fail(w, 404, "not_found", "对照接口不存在")
}
func (m *Manager) createComparison(w http.ResponseWriter, r *http.Request) {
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
	q.MockDemo.Path = "direct"
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 8 || len(key) > 128 {
		fail(w, 400, "invalid_idempotency_key", "Idempotency-Key 长度须为 8–128")
		return
	}
	hash := digestJSON(q)
	m.mu.Lock()
	for _, c := range m.comparisons {
		if c.Key == key {
			if c.BodyHash != hash {
				m.mu.Unlock()
				fail(w, 409, "idempotency_conflict", "相同幂等键对应不同对照参数")
				return
			}
			id := c.ID
			m.mu.Unlock()
			reply(w, 200, m.comparisonView(id))
			return
		}
	}
	if m.stopping || m.blocked {
		m.mu.Unlock()
		fail(w, 409, "reconciliation_required", "存在待核清资源或正在停服")
		return
	}
	if m.comparisonActive != "" || len(m.jobs) > 0 || m.probeActive {
		m.mu.Unlock()
		fail(w, 409, "resource_busy", "独立资源已有活动任务或对照")
		return
	}
	if !m.resourceAllows("mock") {
		m.mu.Unlock()
		fail(w, 409, "resource_not_dedicated", "Mock 对照只允许独立安装资源")
		return
	}
	if len(m.comparisons) >= m.c.MaxHistory || len(m.tasks)+2 > m.c.MaxHistory {
		m.mu.Unlock()
		fail(w, 409, "history_capacity", "完整保留两 arm 所需历史容量不足")
		return
	}
	now := time.Now().UTC()
	c := &MockComparison{ID: newID(), State: "queued", Created: now, Updated: now, Request: q, PlanSHA256: p.PlanSHA256, Reasons: []string{}, Key: key, BodyHash: hash}
	m.comparisons[c.ID] = c
	m.comparisonActive = c.ID
	if !m.saveComparison(c) {
		m.comparisonActive = ""
		m.mu.Unlock()
		fail(w, 500, "storage_error", "对照计划无法持久化；未派发")
		return
	}
	id := c.ID
	m.mu.Unlock()
	reply(w, 201, m.comparisonView(id))
	go m.runComparison(id)
}

type internalResponse struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (r *internalResponse) Header() http.Header { return r.header }
func (r *internalResponse) WriteHeader(c int)   { r.code = c }
func (r *internalResponse) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = 200
	}
	return r.body.Write(b)
}
func (m *Manager) runComparison(id string) {
	defer func() {
		m.mu.Lock()
		if m.comparisonActive == id {
			m.comparisonActive = ""
		}
		m.mu.Unlock()
	}()
	for _, arm := range []string{"direct", "gateway"} {
		m.mu.Lock()
		c := m.comparisons[id]
		if c.StopRequested || m.stopping || m.blocked {
			if c.StopRequested || m.stopping {
				c.State = "stopped"
				c.Reasons = append(c.Reasons, "comparison_stopped")
			} else {
				c.State = "failed"
				c.Reasons = append(c.Reasons, "resource_reconciliation_required")
			}
			m.saveComparison(c)
			m.mu.Unlock()
			return
		}
		q := c.Request
		demo := *q.MockDemo
		demo.Path = arm
		q.MockDemo = &demo
		c.State = "running_" + arm
		if !m.saveComparison(c) {
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		b, _ := json.Marshal(q)
		req, _ := http.NewRequestWithContext(context.WithValue(context.Background(), comparisonContextKey{}, id), "POST", "http://127.0.0.1/api/v1/tasks", bytes.NewReader(b))
		req.Header.Set("Idempotency-Key", "comparison-"+id+"-"+arm)
		capture := &internalResponse{header: make(http.Header)}
		m.createTask(capture, req)
		var task Task
		m.mu.Lock()
		c = m.comparisons[id]
		if capture.code != 201 && capture.code != 200 || json.Unmarshal(capture.body.Bytes(), &task) != nil || !validID(task.ID) {
			var api apiError
			_ = json.Unmarshal(capture.body.Bytes(), &api)
			c.State = "failed"
			c.Reasons = append(c.Reasons, "arm_create_failed_"+arm+":"+api.Code)
			m.saveComparison(c)
			m.mu.Unlock()
			return
		}
		tid := task.ID
		if arm == "direct" {
			c.DirectTaskID = &tid
		} else {
			c.GatewayTaskID = &tid
		}
		if !m.saveComparison(c) {
			if j := m.jobs[tid]; j != nil {
				j.requestStop()
			}
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		for {
			m.mu.Lock()
			c = m.comparisons[id]
			j := m.jobs[tid]
			if j != nil && (c.StopRequested || m.stopping) {
				j.requestStop()
			}
			done := j == nil
			state := m.tasks[tid].State
			m.mu.Unlock()
			if done {
				if state != "finalized" {
					m.mu.Lock()
					c = m.comparisons[id]
					c.State = "failed"
					c.Reasons = append(c.Reasons, "arm_not_sealed_"+arm)
					m.saveComparison(c)
					m.mu.Unlock()
					return
				}
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	m.finalizeComparison(id)
}
func improvement(base, current *float64, higher bool) *float64 {
	if base == nil || current == nil || *base <= 0 {
		return nil
	}
	v := (*base - *current) / *base * 100
	if higher {
		v = -v
	}
	return &v
}
func (m *Manager) finalizeComparison(id string) {
	view := m.comparisonView(id)
	reasons := []string{}
	if view.StopRequested {
		reasons = append(reasons, "comparison_stopped")
	}
	plans := []MockDemoPlan{{}, {}}
	for i, tid := range []*string{view.DirectTaskID, view.GatewayTaskID} {
		if tid == nil {
			reasons = append(reasons, "missing_arm")
			continue
		}
		var report struct {
			Accounting bool          `json:"accounting_sealed"`
			Errors     []string      `json:"audit_errors"`
			Control    controlReport `json:"control"`
		}
		if readJSONFile(m.taskPath(*tid, "report.json"), &report) != nil || !report.Accounting || len(report.Errors) > 0 {
			reasons = append(reasons, "arm_audit_failed")
		} else if report.Control.Outcome != "completed" && report.Control.Outcome != "completed_with_failures" {
			reasons = append(reasons, "arm_not_normally_completed")
		}
		if readDemoJSON(m.taskPath(*tid, "mock-demo-plan.json"), &plans[i]) != nil || plans[i].PlanSHA256 != view.PlanSHA256 {
			reasons = append(reasons, "arm_plan_identity_mismatch")
		}
	}
	a, b := view.DirectSnapshot, view.GatewaySnapshot
	if a == nil || b == nil {
		reasons = append(reasons, "arm_snapshot_missing")
	} else {
		n := view.Request.MockDemo.MaxRequests
		if a.Cumulative.Started != n || b.Cumulative.Started != n || a.Cumulative.Completed != n || b.Cumulative.Completed != n || a.Cumulative.Unfinished != 0 || b.Cumulative.Unfinished != 0 || a.Cumulative.NotDispatched != 0 || b.Cumulative.NotDispatched != 0 {
			reasons = append(reasons, "actual_request_population_incomplete_or_different")
		}
		if a.Cumulative.TTFT.P99 == nil || b.Cumulative.TTFT.P99 == nil || a.Cumulative.Generation.P99 == nil || b.Cumulative.Generation.P99 == nil {
			reasons = append(reasons, "latency_observation_missing")
		}
		if a.Cumulative.Failed != b.Cumulative.Failed {
			reasons = append(reasons, "latency_populations_differ_due_to_failures")
		}
	}
	if view.DirectTaskID != nil && view.GatewayTaskID != nil && len(plans[0].Entries) > 0 {
		sa, ea := m.requestSamples(*view.DirectTaskID)
		sb, eb := m.requestSamples(*view.GatewayTaskID)
		if ea != nil || eb != nil {
			reasons = append(reasons, "request_observation_missing")
		} else {
			for _, v := range plans[0].Entries {
				if v.Kind != "new" {
					continue
				}
				x, xok := sa[v.Index]
				y, yok := sb[v.Index]
				if !xok || !yok || x.Failed != y.Failed || (!x.Failed && (!x.OutputUnitsValid || !y.OutputUnitsValid || x.OutputUnits != y.OutputUnits)) {
					reasons = append(reasons, "new_request_workload_or_outcome_mismatch")
					break
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.comparisons[id]
	c.DirectSnapshot = a
	c.GatewaySnapshot = b
	c.Reasons = reasons
	c.Comparable = len(reasons) == 0
	c.State = "finalized"
	if c.StopRequested {
		c.State = "stopped"
		c.Comparable = false
	}
	if c.Comparable {
		c.Improvement.TTFTP99 = improvement(a.Cumulative.TTFT.P99, b.Cumulative.TTFT.P99, false)
		c.Improvement.GenerationP99 = improvement(a.Cumulative.Generation.P99, b.Cumulative.Generation.P99, false)
		c.Improvement.SuccessRPS = improvement(&a.Cumulative.SuccessRPS, &b.Cumulative.SuccessRPS, true)
	}
	m.saveComparison(c)
}
