package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type controlReport struct {
	Schema             string         `json:"schema"`
	Outcome            string         `json:"outcome"`
	PerformanceValid   bool           `json:"performance_valid"`
	State              string         `json:"state"`
	Planned            int            `json:"planned"`
	NotDispatched      int            `json:"not_dispatched"`
	Granted            int            `json:"granted"`
	Terminals          int            `json:"terminal_count"`
	GrantedAfterStop   int            `json:"granted_after_stop"`
	AccountingComplete bool           `json:"accounting_complete"`
	OutputsFlushed     bool           `json:"outputs_flushed"`
	Accepted           bool           `json:"control_accepted"`
	Errors             []string       `json:"errors"`
	DrainTimedOut      bool           `json:"drain_timed_out"`
	TerminalClasses    map[string]int `json:"terminals"`
	TransportFailures  map[string]int `json:"transport_failures"`
}
type tail struct {
	offset  int64
	pending string
}
type job struct {
	id                string
	lease             *os.File
	leasePath         string
	stdin             io.WriteCloser
	cmd               *exec.Cmd
	mock              *exec.Cmd
	mockDone          chan error
	stop              chan struct{}
	stopOnce          sync.Once
	started, lastTick time.Time
	planned           int
	control           controlReport
	samples           map[int]liveSample
	intervals         map[int]interval
	runID             string
	tails             map[string]*tail
	points            []Point
	snapshot          Snapshot
	observeError      string
	finalEvent        bool
	replay            *replaySource
	tokenProfile      string
	demoPlan          *MockDemoPlan
	mockStages        map[string]mockStageObservation
	mockQueue         MockQueueObservation
}

func (j *job) requestStop() { j.stopOnce.Do(func() { close(j.stop) }) }
func (j *job) release(clear bool) {
	if clear && j.leasePath != "" {
		_ = os.Remove(j.leasePath + ".json")
	}
	if j.lease != nil {
		_ = j.lease.Close()
		j.lease = nil
	}
}

func (m *Manager) prepare(t *Task, q TaskRequest) (*job, error) {
	if e := m.validateCreateBudget(q); e != nil {
		return nil, errors.New(e.Message)
	}
	j := &job{id: t.ID, stop: make(chan struct{}), planned: m.c.MaxRequests, samples: map[int]liveSample{}, intervals: map[int]interval{}, tails: map[string]*tail{}, tokenProfile: normalizedTokenProfile(t.TokenObservationProfile)}
	if q.MockDemo != nil {
		_, plan, pe := m.normalizeMockDemo(q)
		if pe != nil {
			return nil, errors.New(pe.Message)
		}
		j.planned = plan.Planned
		j.demoPlan = plan
	}
	if q.Mode == "replay" {
		return m.prepareReplay(j, t, q)
	}
	var e error
	j.lease, e = exclusiveLock(m.resource.LeasePath)
	if e != nil {
		return nil, errors.New("资源由其他管理服务持有")
	}
	j.leasePath = m.resource.LeasePath
	if _, e = os.Stat(j.leasePath + ".json"); e == nil {
		j.release(false)
		return nil, errors.New("资源存在未结清租约")
	}
	if e = writeJSON(j.leasePath+".json", map[string]any{"schema": "acceptance-resource-lease-v1", "task_id": t.ID, "resource_id": m.resource.ResourceID, "manager_pid": os.Getpid(), "created_at": t.Created}); e != nil {
		j.release(false)
		return nil, errors.New("资源租约无法持久化")
	}
	f, e := os.OpenFile(m.taskPath(t.ID, "trace.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		j.release(true)
		return nil, errors.New("无法创建输入轨迹")
	}
	buffer := bufio.NewWriterSize(f, 64<<10)
	enc := json.NewEncoder(buffer)
	var bytes int64
	seen := map[string]bool{}
	repeats := 0
	maxTokens := 512
	if q.Mock != nil {
		maxTokens = q.Mock.TokensMax
	}
	for i := 0; i < j.planned; i++ {
		prompt := q.Inputs[i%len(q.Inputs)]
		kind := "new"
		var atMS int64
		if j.demoPlan != nil {
			prompt = j.demoPlan.Entries[i].Prompt
			atMS = j.demoPlan.Entries[i].AtMS
		}
		if seen[prompt] {
			kind = "repeat"
			repeats++
		}
		seen[prompt] = true
		row := map[string]any{"i": i + 1, "at_ms": atMS, "kind": kind, "prompt": prompt, "system": q.SystemPrompt, "max_tokens": maxTokens, "stream": true}
		b, _ := json.Marshal(row)
		bytes += int64(len(b) + 1)
		if bytes > m.c.MaxTraceBytes {
			f.Close()
			_ = os.Remove(m.taskPath(t.ID, "trace.jsonl"))
			j.release(true)
			return nil, errors.New("展开后的完整轨迹超过安装容量；所有输入均未派发，请减少条数或长度")
		}
		if e = enc.Encode(row); e != nil {
			f.Close()
			j.release(true)
			return nil, errors.New("输入轨迹写入失败")
		}
	}
	if e = buffer.Flush(); e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e != nil || closeErr != nil {
		j.release(true)
		return nil, errors.New("输入轨迹持久化失败")
	}
	if j.demoPlan != nil {
		if e = writeJSON(m.taskPath(t.ID, "mock-demo-plan.json"), j.demoPlan); e != nil {
			j.release(true)
			return nil, errors.New("演示计划无法持久化")
		}
	}
	ratio := float64(repeats) / float64(j.planned)
	j.snapshot.PlannedRepeatRatio = &ratio
	systemHash := sha256.Sum256([]byte(q.SystemPrompt))
	if e = writeJSON(m.taskPath(t.ID, "plan.json"), map[string]any{"schema": "acceptance-custom-plan-v1", "planned": j.planned, "accepted_inputs": len(q.Inputs), "planned_repeat_ratio": ratio, "max_tokens": maxTokens, "execution": "closed-loop finite trace; may exhaust before requested duration", "formal_acceptance": false, "input_identity": hashFile(m.taskPath(t.ID, "trace.jsonl")), "system_prompt_sha256": fmt.Sprintf("%x", systemHash[:]), "system_prompt_bytes": len(q.SystemPrompt), "mock_prefix_scenario_enabled": q.SystemPrompt != "", "token_observation_profile": j.tokenProfile, "logprobs_request_enabled": j.tokenProfile == tokenObservationProfileVerified, "token_timing_basis": "content_event_receive_estimate", "max_concurrency_capability": m.maxConcurrency(), "manager_version": version, "mock_config": q.Mock, "mock_demo": q.MockDemo, "mock_demo_plan": demoPlanSummary(j)}); e != nil {
		j.release(true)
		return nil, errors.New("执行计划无法持久化")
	}
	return j, nil
}

func (m *Manager) run(j *job, q TaskRequest) {
	if q.Mode == "replay" {
		m.runReplay(j, q)
		return
	}
	if !m.gatewayOwned() {
		m.finishFailure(j, "专属网关管理认证未通过；未启动任何测试请求", true)
		return
	}
	if q.Mode == "mock" {
		if e := m.startMock(j, q); e != nil {
			m.finishFailure(j, "专属 Mock 启动失败："+e.Error()+"；未发出测试请求", true)
			return
		}
		if (q.MockDemo == nil || q.MockDemo.Path != "direct") && !m.registerTaskMock(j, q) {
			m.finishFailure(j, "专属 Mock 网关路由或每任务缓存版本注册失败；未发出测试请求", true)
			return
		}
	}
	loadURL, loadKey := m.c.GatewayURL, m.gatewayKey
	if q.MockDemo != nil && q.MockDemo.Path == "direct" {
		loadURL = m.resource.MockURL
		loadKey = "task-owned-mock-no-auth"
	}
	args := []string{"-url", loadURL, "-model", q.Model, "-key-env", "ROUTECACHE_LOADGEN_API_KEY", "-trace", m.taskPath(j.id, "trace.jsonl"), "-rps", "0", "-concurrency", strconv.Itoa(q.Concurrency), "-stream=true", "-request-timeout", fmt.Sprintf("%ds", m.c.RequestTimeoutSeconds), "-trace-send-for", fmt.Sprintf("%ds", q.Duration), "-trace-timeout", fmt.Sprintf("%ds", q.Duration+m.c.RequestTimeoutSeconds+m.c.DrainSeconds+10), "-drain", fmt.Sprintf("%ds", m.c.DrainSeconds), "-out-dir", m.taskPath(j.id, ""), "-csv", "requests.csv", "-live-jsonl", "samples.jsonl", "-lifecycle-jsonl", "lifecycle.jsonl", "-diagnostic-events", "diagnostics.jsonl", "-control-stdin", "-label", j.id}
	if q.Mode == "mock" {
		args = append(args, "-presentation-jsonl", "presentation.jsonl", "-response-evidence", "responses.jsonl.gz")
	}
	if q.Mode == "real" && j.tokenProfile == tokenObservationProfileVerified {
		args = append(args, "-token-observation-profile", j.tokenProfile)
	}
	cmd := exec.Command(m.c.LoadgenPath, args...)
	configureLoadgenProcess(cmd)
	cmd.Dir = m.taskPath(j.id, "")
	cmd.Env = append(os.Environ(), "ROUTECACHE_LOADGEN_API_KEY="+loadKey)
	stdin, e := cmd.StdinPipe()
	if e != nil {
		m.finishFailure(j, "无法创建控制管道", true)
		return
	}
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		stdin.Close()
		m.finishFailure(j, "无法创建状态管道", true)
		return
	}
	cmd.Stderr = io.Discard
	m.mu.Lock()
	j.cmd = cmd
	j.stdin = stdin
	j.started = time.Now().UTC()
	t := m.tasks[j.id]
	t.State = "running"
	t.Message = fmt.Sprintf("最多 %d 个请求或最长 %d 秒，先到者停止发送并排空；当前统计暂定", j.planned, q.Duration)
	t.Updated = j.started
	persistErr := m.persist(t)
	m.aggregate(j, j.started)
	m.mu.Unlock()
	if persistErr != nil {
		stdin.Close()
		m.finishFailure(j, "任务状态持久化失败；未启动负载", true)
		return
	}
	if e = cmd.Start(); e != nil {
		stdin.Close()
		m.finishFailure(j, "loadgen 无法启动，请核对安装完整性", true)
		return
	}
	if e = writeJSON(m.taskPath(j.id, "process.json"), map[string]any{"pid": cmd.Process.Pid, "task_id": j.id, "started_at": j.started, "executable_sha256": hashFile(m.c.LoadgenPath)}); e != nil {
		m.mu.Lock()
		j.observeError = "process_identity_persistence_failed"
		m.mu.Unlock()
		j.requestStop()
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		scan := bufio.NewScanner(stdout)
		scan.Buffer(make([]byte, 4096), 1<<20)
		for scan.Scan() {
			var event struct {
				Event   string        `json:"control_event"`
				Control controlReport `json:"control"`
			}
			if json.Unmarshal(scan.Bytes(), &event) != nil || event.Event == "" {
				continue
			}
			m.mu.Lock()
			j.control = event.Control
			if event.Event == "FINALIZED" {
				j.finalEvent = true
			}
			if event.Control.State == "DRAINING" || event.Control.State == "DISPATCH_STOPPED" {
				t := m.tasks[j.id]
				t.State = "draining"
				t.Message = "已停止派发，正在排空与核对完整失败分母"
				t.Updated = time.Now().UTC()
				if m.persist(t) != nil {
					m.blocked = true
					j.observeError = "state_persistence_failed"
				}
			}
			m.mu.Unlock()
		}
		if scan.Err() != nil {
			m.mu.Lock()
			j.observeError = "control_stream_failed"
			m.mu.Unlock()
			j.requestStop()
		}
	}()
	// Drain stdout to EOF before Wait closes StdoutPipe. Otherwise a fast child
	// exit can race the FINALIZED read and falsely invalidate complete evidence.
	done := make(chan error, 1)
	go func() { <-readDone; done <- cmd.Wait() }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	watchdog := time.NewTimer(time.Duration(q.Duration+m.c.RequestTimeoutSeconds+m.c.DrainSeconds+20) * time.Second)
	defer watchdog.Stop()
	stop := j.stop
	var waitErr error
	exited := false
	for !exited {
		select {
		case <-stop:
			_ = json.NewEncoder(stdin).Encode(map[string]string{"op": "stop", "reason": "desktop_or_observer_stop"})
			stop = nil
		case <-ticker.C:
			if q.Mode == "mock" {
				m.observeMockQueue(j)
			}
			m.observe(j)
			if size, e := directoryBytes(m.taskPath(j.id, ""), m.c.MaxTaskBytes); e != nil || size >= m.c.MaxTaskBytes {
				m.mu.Lock()
				j.observeError = "task_storage_limit_or_scan_failure"
				m.mu.Unlock()
				j.requestStop()
			}
			m.mu.Lock()
			m.aggregate(j, time.Now().UTC())
			snap := j.snapshot
			points := append([]Point{}, j.points...)
			m.mu.Unlock()
			if writeJSON(m.taskPath(j.id, "snapshot.json"), snap) != nil || writeJSON(m.taskPath(j.id, "points.json"), points) != nil {
				m.mu.Lock()
				j.observeError = "live_persistence_failed"
				m.mu.Unlock()
				j.requestStop()
			}
		case waitErr = <-done:
			exited = true
		case <-watchdog.C:
			_ = json.NewEncoder(stdin).Encode(map[string]string{"op": "cancel", "reason": "manager_watchdog"})
			select {
			case waitErr = <-done:
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
				waitErr = <-done
			}
			m.mu.Lock()
			j.observeError = "manager_watchdog"
			m.mu.Unlock()
			exited = true
		}
	}
	_ = stdin.Close()
	<-readDone
	m.observe(j)
	m.stopMock(j)
	m.observe(j)
	m.mu.Lock()
	audit := m.audit(j, waitErr)
	t = m.tasks[j.id]
	if len(audit) == 0 {
		t.State = "finalized"
		t.Message = "停止、排空及账本交叉核对完成，运行结局：" + j.control.Outcome + "；自定义结果不构成冻结协议验收结论"
		t.ReportAvailable = true
	} else {
		t.State = "failed"
		t.Message = "最终证据未通过完整性核对；失败及未知分母保留"
		t.ReportAvailable = knownChildExit(waitErr) && j.observeError != "manager_watchdog"
	}
	t.Updated = time.Now().UTC()
	m.aggregate(j, t.Updated)
	var plan json.RawMessage
	_ = readJSONFile(m.taskPath(j.id, "plan.json"), &plan)
	var mockActual json.RawMessage
	if q.Mode == "mock" {
		_ = readJSONFile(m.taskPath(j.id, "mock-effective-status.json"), &mockActual)
	}
	var unknownRequests any
	if len(audit) == 0 {
		unknownRequests = j.snapshot.Cumulative.Unfinished
	}
	report := map[string]any{"schema": "routecache-acceptance-report-v1", "version": version, "task": *t, "snapshot": j.snapshot, "formal_acceptance": false, "accounting_sealed": len(audit) == 0, "performance_valid": len(audit) == 0 && j.control.PerformanceValid, "diagnostic_report": len(audit) > 0, "unknown_requests": unknownRequests, "last_observed_unfinished": j.snapshot.Cumulative.Unfinished, "backend_type": q.Mode, "scope": "custom bounded task observations; no formal performance verdict", "mock_demo": q.MockDemo, "tpot_limitation": tokenMetricLimitation(j.tokenProfile), "token_observation_profile": j.tokenProfile, "observation_overhead": map[string]any{"request_logprobs": j.tokenProfile == tokenObservationProfileVerified, "token_byte_verification": j.tokenProfile == tokenObservationProfileVerified, "ui_push_hz": 1}, "audit_errors": audit, "planned": j.planned, "control": j.control, "files_sha256": m.sealedFiles(j), "sealed_at": t.Updated, "mock_config": q.Mock, "mock_actual": mockActual, "plan": plan, "manager_auth_proxy_in_path": q.Mode == "real" && m.models[q.Model].LocalProcessID == ""}
	writeErr := writeJSON(m.taskPath(j.id, "snapshot.json"), j.snapshot)
	if writeErr == nil {
		writeErr = writeJSON(m.taskPath(j.id, "points.json"), j.points)
	}
	if writeErr == nil {
		writeErr = writeJSON(m.taskPath(j.id, "report.json"), report)
	}
	if writeErr == nil {
		writeErr = m.persist(t)
	}
	if writeErr != nil {
		t.State = "failed"
		t.ReportAvailable = false
		t.Message = "封存写入失败，资源保留待人工核查"
		m.blocked = true
		j.release(false)
	} else {
		if len(audit) == 0 {
			j.release(true)
		} else {
			m.blocked = true
			j.release(false)
		}
	}
	delete(m.jobs, j.id)
	m.mu.Unlock()
}

func (m *Manager) finishFailure(j *job, message string, ownedExited bool) {
	m.stopMock(j)
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[j.id]
	t.State = "failed"
	t.Message = message
	t.Updated = time.Now().UTC()
	m.aggregate(j, t.Updated)
	e := m.persist(t)
	_ = writeJSON(m.taskPath(j.id, "snapshot.json"), j.snapshot)
	if e != nil {
		m.blocked = true
	}
	j.release(ownedExited && e == nil)
	delete(m.jobs, j.id)
}

func (m *Manager) observe(j *job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, name := range []string{"samples.jsonl", "lifecycle.jsonl"} {
		if j.tails[name] == nil {
			j.tails[name] = &tail{}
		}
		e := readLines(m.taskPath(j.id, name), j.tails[name], func(b []byte) error {
			if name == "samples.jsonl" {
				var s liveSample
				if json.Unmarshal(b, &s) != nil || s.Index < 1 || s.Index > j.planned {
					return errors.New("invalid_sample")
				}
				if _, ok := j.samples[s.Index]; ok {
					return errors.New("duplicate_sample")
				}
				if s.RunID == "" {
					return errors.New("missing_run_id")
				}
				if j.runID == "" {
					j.runID = s.RunID
				}
				if j.runID != s.RunID {
					return errors.New("mixed_run_identity")
				}
				sanitizeTokenMetric(&s, j.tokenProfile)
				if stage, ok := j.mockStages[s.RequestID]; ok {
					s.MockQueueMS = stage.QueueMS
				}
				j.samples[s.Index] = s
				return nil
			}
			var event lifecycle
			if json.Unmarshal(b, &event) != nil || event.Schema != "loadgen_http_lifecycle_v1" || event.Index < 1 || event.Index > j.planned || event.RunID == "" {
				return errors.New("invalid_lifecycle")
			}
			if event.Warmup {
				return errors.New("unexpected_warmup")
			}
			v := j.intervals[event.Index]
			if v.RunID != "" && v.RunID != event.RunID {
				return errors.New("lifecycle_run_mismatch")
			}
			v.RunID = event.RunID
			at := time.Unix(0, event.AtNS).UTC()
			switch event.Event {
			case "http_start":
				if !v.Start.IsZero() {
					return errors.New("duplicate_http_start")
				}
				v.Start = at
			case "http_terminal":
				if !v.Terminal.IsZero() {
					return errors.New("duplicate_http_terminal")
				}
				v.Terminal = at
			default:
				return errors.New("invalid_lifecycle_event")
			}
			j.intervals[event.Index] = v
			return nil
		})
		if e != nil {
			j.observeError = e.Error()
			j.requestStop()
		}
	}
	if m.tasks[j.id].Mode == "mock" {
		if e := observeMockStages(j, m.taskPath(j.id, "mock-stages.jsonl")); e != nil {
			j.observeError = e.Error()
			j.requestStop()
		}
	}
}

func readLines(path string, t *tail, accept func([]byte) error) error {
	f, e := os.Open(path)
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return errors.New("observation_open_failed")
	}
	defer f.Close()
	if _, e = f.Seek(t.offset, io.SeekStart); e != nil {
		return e
	}
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, e := r.ReadString('\n')
		t.offset += int64(len(line))
		if len(t.pending)+len(line) > 1<<20 {
			return errors.New("observation_line_too_large")
		}
		if e == io.EOF {
			t.pending += line
			return nil
		}
		if e != nil {
			return e
		}
		line = t.pending + line
		t.pending = ""
		if err := accept([]byte(strings.TrimSuffix(line, "\n"))); err != nil {
			return err
		}
	}
}

func (m *Manager) audit(j *job, exit error) []string {
	errorsOut := []string{}
	errorSeen := map[string]bool{}
	add := func(s string) {
		if !errorSeen[s] {
			errorSeen[s] = true
			errorsOut = append(errorsOut, s)
		}
	}
	code := 0
	if exit != nil {
		var childExit *exec.ExitError
		if !errors.As(exit, &childExit) {
			add("loadgen_exit_unknown")
		} else {
			code = childExit.ExitCode()
		}
	}
	if !accountedExit(code, j.control.Outcome) {
		add("loadgen_exit_or_outcome_not_accounted")
	}
	if j.observeError != "" {
		add(j.observeError)
	}
	if j.control.Schema != "loadgen_control_v1" || !j.finalEvent || j.control.State != "FINALIZED" || !j.control.AccountingComplete || !j.control.OutputsFlushed || !j.control.Accepted || j.control.GrantedAfterStop != 0 || len(j.control.Errors) > 0 {
		add("control_not_finalized_or_unaccounted")
	}
	if j.control.Planned != j.planned || len(j.samples) != j.planned || j.control.NotDispatched+j.control.Granted != j.planned {
		add("planned_live_control_count_mismatch")
	}
	f, e := os.Open(m.taskPath(j.id, "requests.csv"))
	if e != nil {
		add("csv_missing")
		return errorsOut
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	header, e := r.Read()
	if e != nil {
		add("csv_header_invalid")
		return errorsOut
	}
	cols := map[string]int{}
	for i, s := range header {
		cols[s] = i
	}
	for _, s := range []string{"trace_index", "terminal_class", "run_id", "dispatch_granted", "http_started_at", "terminal_at"} {
		if _, ok := cols[s]; !ok {
			add("csv_missing_" + s)
			return errorsOut
		}
	}
	seen := map[int]bool{}
	granted, terminals, starts := 0, 0, 0
	for {
		row, e := r.Read()
		if e == io.EOF {
			break
		}
		if e != nil || len(row) != len(header) {
			add("csv_row_invalid")
			break
		}
		id, e := strconv.Atoi(row[cols["trace_index"]])
		s, ok := j.samples[id]
		if e != nil || !ok || seen[id] {
			add("csv_duplicate_or_missing_identity")
			continue
		}
		seen[id] = true
		if s.RunID != row[cols["run_id"]] || s.Class != row[cols["terminal_class"]] {
			add("csv_live_identity_or_terminal_mismatch")
		}
		if s.TokenObservation != nil && s.TokenObservation.State == "valid" {
			if _, why := qualifiedTPOT(s, j.tokenProfile); why != "" {
				add("invalid_verified_token_proof")
			}
		}
		if row[cols["dispatch_granted"]] == "true" {
			granted++
			terminals++
			if s.Terminal == nil {
				add("terminal_time_missing")
			}
			at, e := time.Parse(time.RFC3339Nano, row[cols["terminal_at"]])
			if e != nil || s.Terminal == nil || !at.Equal(*s.Terminal) {
				add("csv_live_terminal_clock_mismatch")
			}
		}
		v, has := j.intervals[id]
		if row[cols["http_started_at"]] != "" {
			starts++
			if !has || v.Start.IsZero() || v.Terminal.IsZero() || v.Terminal.Before(v.Start) || v.RunID != s.RunID {
				add("http_interval_unclosed_or_missing")
			}
			at, e := time.Parse(time.RFC3339Nano, row[cols["http_started_at"]])
			if e != nil || !at.Equal(v.Start) || s.HTTPStarted == nil || !at.Equal(*s.HTTPStarted) || s.Terminal == nil || !v.Terminal.Equal(*s.Terminal) {
				add("csv_live_http_interval_clock_mismatch")
			}
		} else if has {
			add("unexpected_http_interval")
		}
	}
	if len(seen) != j.planned || granted != j.control.Granted || terminals != j.control.Terminals || starts != len(j.intervals) {
		add("csv_control_lifecycle_count_mismatch")
	}
	for _, t := range j.tails {
		if t.pending != "" {
			add("partial_jsonl_tail")
		}
	}
	for _, name := range []string{"diagnostics.jsonl.summary.json"} {
		var summary struct {
			EventsWritten uint64 `json:"events_written"`
			EventsDropped uint64 `json:"events_dropped"`
			WriteErrors   uint64 `json:"write_errors"`
			Error         string `json:"write_error"`
			ClosedNS      int64  `json:"closed_unix_ns"`
		}
		b, e := os.ReadFile(m.taskPath(j.id, name))
		if e != nil || json.Unmarshal(b, &summary) != nil || summary.EventsDropped != 0 || summary.WriteErrors != 0 || summary.Error != "" || summary.ClosedNS <= 0 {
			add("observation_summary_invalid_" + name)
		}
		f, e := os.Open(m.taskPath(j.id, "diagnostics.jsonl"))
		if e != nil {
			add("diagnostics_missing")
		} else {
			scan := bufio.NewScanner(f)
			scan.Buffer(make([]byte, 4096), 1<<20)
			var count uint64
			for scan.Scan() {
				var event struct {
					RunID  string `json:"run_id"`
					Index  int    `json:"trace_index"`
					Warmup bool   `json:"warmup"`
				}
				if json.Unmarshal(scan.Bytes(), &event) != nil || event.RunID != j.runID || event.Index < 1 || event.Index > j.planned || event.Warmup {
					add("diagnostics_identity_invalid")
					break
				}
				count++
			}
			if scan.Err() != nil || count != summary.EventsWritten {
				add("diagnostics_count_invalid")
			}
			f.Close()
		}
	}
	errorsOut = append(errorsOut, m.auditSidecars(j)...)
	return errorsOut
}

func hashFile(path string) string {
	f, e := os.Open(path)
	if e != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, e = io.Copy(h, f); e != nil {
		return ""
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}
func directoryBytes(root string, limit int64) (int64, error) {
	var total int64
	e := filepath.WalkDir(root, func(path string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if d.Type()&os.ModeSymlink != 0 {
			return errors.New("owned task tree contains symlink")
		}
		if d.IsDir() {
			return nil
		}
		info, e := d.Info()
		if e != nil {
			return e
		}
		total += info.Size()
		if total >= limit {
			return filepath.SkipAll
		}
		return nil
	})
	return total, e
}

func knownChildExit(e error) bool {
	if e == nil {
		return true
	}
	var child *exec.ExitError
	return errors.As(e, &child) && child.ExitCode() >= 0
}
func accountedExit(code int, outcome string) bool {
	expected := map[int]string{0: "completed", 1: "completed_with_failures", 2: "aborted", 3: "drain_timeout"}
	v, ok := expected[code]
	return ok && v == outcome
}

func (m *Manager) gatewayOwned() bool {
	if m.resource == nil || m.adminKey == "" || m.gatewayKey == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, e := httpJSON(ctx, "GET", strings.TrimRight(m.c.GatewayURL, "/")+"/admin/models", m.adminKey, nil)
	if e != nil {
		return false
	}
	defer resp.Body.Close()
	_, e = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return e == nil && resp.StatusCode == 200
}
