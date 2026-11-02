package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type Task struct {
	ID                      string          `json:"id"`
	State                   string          `json:"state"`
	Mode                    string          `json:"mode"`
	Kind                    string          `json:"kind"`
	Model                   string          `json:"model"`
	Concurrency             int             `json:"concurrency"`
	Duration                int             `json:"duration_seconds"`
	Created                 time.Time       `json:"created_at"`
	Updated                 time.Time       `json:"updated_at"`
	Message                 string          `json:"message"`
	ReportAvailable         bool            `json:"report_available"`
	Idempotency             string          `json:"-"`
	BodyHash                string          `json:"-"`
	Mock                    *MockConfig     `json:"mock_config,omitempty"`
	MockDemo                *MockDemoConfig `json:"mock_demo,omitempty"`
	ReplayID                string          `json:"replay_id,omitempty"`
	TokenObservationProfile string          `json:"token_observation_profile"`
}
type storedTask struct {
	Task Task   `json:"task"`
	Key  string `json:"idempotency_key"`
	Hash string `json:"body_hash"`
}
type TaskRequest struct {
	Mode         string          `json:"mode"`
	Kind         string          `json:"kind"`
	Model        string          `json:"model"`
	Concurrency  int             `json:"concurrency"`
	Duration     int             `json:"duration_seconds"`
	Inputs       []string        `json:"inputs"`
	ReplayID     string          `json:"replay_id,omitempty"`
	Mock         *MockConfig     `json:"mock_config,omitempty"`
	SystemPrompt string          `json:"system_prompt,omitempty"`
	MockDemo     *MockDemoConfig `json:"mock_demo,omitempty"`
}
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field,omitempty"`
	Line    int    `json:"line,omitempty"`
}
type Manager struct {
	mu                          sync.Mutex
	c                           Config
	token, gatewayKey, adminKey string
	resource                    *resourceManifest
	blocked                     bool
	tasks                       map[string]*Task
	keys                        map[string]string
	jobs                        map[string]*job
	models                      map[string]modelConnection
	subscribers                 chan struct{}
	probeActive                 bool
	stopping                    bool
	launch                      func(*job, TaskRequest)
	credentials                 map[string]discoveryCredential
	localModels                 *localModelManager
	standard                    *standardManager
	comparisons                 map[string]*MockComparison
	comparisonActive            string
	desktop                     *desktopRuntime
	shutdown                    chan struct{}
}

func newManager(c Config, token string) (*Manager, error) {
	if c.MaxConcurrency < 0 || c.MaxConcurrency > 300 {
		return nil, errors.New("max_concurrency must be 1..300 or omitted")
	}
	if c.MaxConcurrency == 0 {
		c.MaxConcurrency = 200
	}
	if c.LocalPortStart == 0 {
		c.LocalPortStart = 19500
	}
	if c.LocalPortEnd == 0 {
		c.LocalPortEnd = 19599
	}
	m := &Manager{c: c, token: token, tasks: map[string]*Task{}, keys: map[string]string{}, jobs: map[string]*job{}, models: map[string]modelConnection{}, subscribers: make(chan struct{}, c.MaxSubscribers), credentials: map[string]discoveryCredential{}}
	if c.GatewayKeyFile != "" {
		var e error
		m.gatewayKey, e = readSecret(c.GatewayKeyFile)
		if e != nil {
			return nil, errors.New("gateway credential unavailable")
		}
	}
	if c.GatewayAdminKeyFile != "" {
		var e error
		m.adminKey, e = readSecret(c.GatewayAdminKeyFile)
		if e != nil {
			return nil, errors.New("gateway administration credential unavailable")
		}
	}
	if c.ServerMode == "dedicated" {
		if !filepath.IsAbs(c.ResourceManifest) || validURL(c.GatewayURL, true) != nil || !filepath.IsAbs(c.LoadgenPath) {
			return nil, errors.New("dedicated installation manifest, loopback gateway and absolute loadgen path required")
		}
		var resource resourceManifest
		b, e := os.ReadFile(c.ResourceManifest)
		if e != nil || json.Unmarshal(b, &resource) != nil {
			return nil, errors.New("dedicated resource manifest unavailable")
		}
		if resource.Schema != "dedicated-installed-v1" || resource.ResourceID == "" || resource.GatewayURL != c.GatewayURL || !filepath.IsAbs(resource.LeasePath) || (resource.Mode != "real" && resource.Mode != "mock" && resource.Mode != "hybrid") {
			return nil, errors.New("dedicated resource manifest mismatch")
		}
		m.resource = &resource
		if m.gatewayKey == "" {
			return nil, errors.New("dedicated gateway credential required")
		}
		if resource.Mode == "mock" || resource.Mode == "hybrid" {
			if !filepath.IsAbs(resource.MockPath) || validURL(resource.MockURL, true) != nil || resource.MockModel == "" {
				return nil, errors.New("dedicated Mock executable, URL and model required")
			}
			m.models[resource.MockModel] = modelConnection{ModelID: resource.MockModel, Mode: "mock", Status: "ready"}
		}
		if _, e = os.Stat(resource.LeasePath + ".json"); e == nil {
			m.blocked = true
		} else if !os.IsNotExist(e) {
			return nil, e
		}
	} else if c.ServerMode != "shared" {
		return nil, errors.New("server_mode must be shared or dedicated")
	}
	if e := os.MkdirAll(filepath.Join(c.DataDir, "tasks"), 0700); e != nil {
		return nil, e
	}
	entries, e := os.ReadDir(filepath.Join(c.DataDir, "tasks"))
	if e != nil {
		return nil, e
	}
	for _, entry := range entries {
		if !entry.IsDir() || !validID(entry.Name()) {
			continue
		}
		var s storedTask
		b, e := os.ReadFile(filepath.Join(c.DataDir, "tasks", entry.Name(), "task.json"))
		if e != nil || json.Unmarshal(b, &s) != nil {
			return nil, errors.New("task state corrupt; manual recovery required")
		}
		t := s.Task
		t.Idempotency = s.Key
		t.BodyHash = s.Hash
		if t.ID != entry.Name() || !validID(t.ID) {
			return nil, errors.New("persisted task identity mismatch")
		}
		if !terminalState(t.State) {
			t.State = "interrupted"
			t.Message = "管理服务异常退出；任务状态未知，需核对进程及账本，资源锁未清除"
			t.ReportAvailable = false
			t.Updated = time.Now().UTC()
			m.blocked = true
			if e = writeJSON(filepath.Join(c.DataDir, "tasks", t.ID, "task.json"), storedTask{t, s.Key, s.Hash}); e != nil {
				return nil, e
			}
		}
		m.tasks[t.ID] = &t
		m.keys[s.Key] = t.ID
	}
	if b, e := os.ReadFile(filepath.Join(c.DataDir, "models.json")); e == nil {
		if json.Unmarshal(b, &m.models) != nil {
			return nil, errors.New("model store corrupt")
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	for id, c := range m.models {
		if !validTokenProfile(c.TokenObservationProfile) {
			return nil, errors.New("unsupported stored token observation profile")
		}
		if c.Mode == "real" {
			c.Status = "pending_verification"
			m.models[id] = c
		}
	}
	if e := m.initLocalModels(); e != nil {
		return nil, e
	}
	if e := m.initStandard(); e != nil {
		return nil, e
	}
	if e := m.initComparisons(); e != nil {
		return nil, e
	}
	return m, nil
}

func terminalState(s string) bool { return s == "finalized" || s == "failed" || s == "interrupted" }
func validID(s string) bool {
	if len(s) != 32 {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func newID() string {
	b := make([]byte, 16)
	if _, e := rand.Read(b); e != nil {
		panic(e)
	}
	return hex.EncodeToString(b)
}
func writeJSON(path string, v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	f, e := os.OpenFile(path+".tmp", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer os.Remove(path + ".tmp")
	if _, e = f.Write(b); e != nil {
		f.Close()
		return e
	}
	if e = f.Sync(); e != nil {
		f.Close()
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	return os.Rename(path+".tmp", path)
}
func (m *Manager) taskPath(id, name string) string {
	return filepath.Join(m.c.DataDir, "tasks", id, name)
}
func (m *Manager) persist(t *Task) error {
	return writeJSON(m.taskPath(t.ID, "task.json"), storedTask{*t, t.Idempotency, t.BodyHash})
}
func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, code, message string) {
	reply(w, status, apiError{Code: code, Message: message})
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 25<<20)
	b, e := io.ReadAll(r.Body)
	if e != nil || !utf8.Valid(b) || !validSurrogates(b) {
		fail(w, 400, "invalid_input", "请求过大或不是有效 UTF-8/Unicode")
		return false
	}
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(&struct{}{}) != io.EOF {
		fail(w, 400, "invalid_input", "JSON 格式或字段无效")
		return false
	}
	return true
}
func validSurrogates(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		if i+1 >= len(b) {
			return false
		}
		if b[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(b) {
			return false
		}
		v, e := strconv.ParseUint(string(b[i+2:i+6]), 16, 16)
		if e != nil {
			return false
		}
		if v >= 0xD800 && v <= 0xDBFF {
			if i+12 > len(b) || string(b[i+6:i+8]) != "\\u" {
				return false
			}
			low, e := strconv.ParseUint(string(b[i+8:i+12]), 16, 16)
			if e != nil || low < 0xDC00 || low > 0xDFFF {
				return false
			}
			i += 11
		} else if v >= 0xDC00 && v <= 0xDFFF {
			return false
		} else {
			i += 5
		}
	}
	return true
}

func (m *Manager) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/connectors/") {
		m.proxy(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if !bearer(r, m.token) {
		fail(w, 401, "unauthorized", "管理认证失败")
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/api/v1")
	if p == r.URL.Path {
		fail(w, 404, "not_found", "接口不存在")
		return
	}
	if p == "/local-models" || strings.HasPrefix(p, "/local-models/") {
		m.handleLocalModels(w, r)
		return
	}
	if p == "/standard" || strings.HasPrefix(p, "/standard/") {
		m.handleStandard(w, r)
		return
	}
	if strings.HasPrefix(p, "/mock-demo/") {
		m.handleMockDemo(w, r, strings.TrimPrefix(p, "/mock-demo/"))
		return
	}
	switch {
	case p == "/health" && r.Method == "GET":
		m.health(w)
	case p == "/models" && r.Method == "GET":
		m.listModels(w, r)
	case p == "/model-connections/discover" && r.Method == "POST":
		m.discover(w, r)
	case p == "/model-connections" && r.Method == "POST":
		m.connectModel(w, r)
	case p == "/tasks" && r.Method == "POST":
		m.createTask(w, r)
	case p == "/tasks" && r.Method == "GET":
		m.listTasks(w, r)
	case strings.HasPrefix(p, "/tasks/"):
		m.taskRoute(w, r, strings.TrimPrefix(p, "/tasks/"))
	default:
		fail(w, 404, "not_found", "接口不存在")
	}
}

func validateRequest(q TaskRequest) *apiError {
	if q.MockDemo != nil && (q.Mode != "mock" || q.Kind != "custom") {
		return &apiError{Code: "invalid_input", Message: "Mock 演示仅允许 mock/custom", Field: "mock_demo"}
	}
	if q.Mode != "real" && q.Mode != "mock" && q.Mode != "replay" {
		return &apiError{Code: "invalid_input", Message: "运行模式无效", Field: "mode"}
	}
	if q.Kind != "custom" && q.Kind != "standard" {
		return &apiError{Code: "invalid_input", Message: "测试种类无效", Field: "kind"}
	}
	if q.Concurrency < 1 || q.Concurrency > 300 {
		return &apiError{Code: "invalid_input", Message: "并发度必须为 1–300 的整数，且不超过服务器能力", Field: "concurrency"}
	}
	if q.Duration < 1 || q.Duration > 3600 {
		return &apiError{Code: "invalid_input", Message: "时长必须为 1–3600 秒的整数", Field: "duration_seconds"}
	}
	if strings.TrimSpace(q.Model) == "" || len(q.Model) > 256 {
		return &apiError{Code: "invalid_input", Message: "请选择明确模型", Field: "model"}
	}
	if len(q.Inputs) < 1 || len(q.Inputs) > 10000 {
		return &apiError{Code: "invalid_input", Message: "输入条数必须为 1–10000", Field: "inputs"}
	}
	if q.Mode == "mock" {
		if q.Mock == nil {
			return &apiError{Code: "invalid_input", Message: "Mock 必须明确选择并保存参数", Field: "mock_config"}
		}
		if message := q.Mock.validate(); message != "" {
			return &apiError{Code: "invalid_input", Message: message, Field: "mock_config"}
		}
	} else if q.Mock != nil {
		return &apiError{Code: "invalid_input", Message: "真实模式不能带 Mock 参数", Field: "mock_config"}
	}
	if !utf8.ValidString(q.SystemPrompt) || len(q.SystemPrompt) > 64<<10 {
		return &apiError{Code: "invalid_input", Message: "共享系统前缀必须为有效 Unicode 且不超过 64 KiB", Field: "system_prompt"}
	}
	total := len(q.SystemPrompt)
	for i, s := range q.Inputs {
		total += len(s)
		if !utf8.ValidString(s) || strings.TrimSpace(s) == "" || len(s) > 64<<10 {
			return &apiError{Code: "invalid_input", Message: "输入为空、Unicode 无效或超过 64 KiB", Field: fmt.Sprintf("inputs[%d]", i), Line: i + 1}
		}
	}
	if total > 4<<20 {
		return &apiError{Code: "invalid_input", Message: "输入总大小超过 4 MiB", Field: "inputs"}
	}
	return nil
}

func (m *Manager) createTask(w http.ResponseWriter, r *http.Request) {
	var q TaskRequest
	if !decode(w, r, &q) {
		return
	}
	var normalizeError *apiError
	q, _, normalizeError = m.normalizeMockDemo(q)
	if normalizeError != nil {
		reply(w, 400, normalizeError)
		return
	}
	if e := validateRequest(q); e != nil {
		reply(w, 400, e)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 8 || len(key) > 128 {
		fail(w, 400, "invalid_idempotency_key", "Idempotency-Key 长度须为 8–128")
		return
	}
	body, _ := json.Marshal(q)
	hash := sha256.Sum256(body)
	hashText := hex.EncodeToString(hash[:])
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, ok := m.keys[key]; ok {
		t := m.tasks[id]
		if t.BodyHash != hashText {
			fail(w, 409, "idempotency_conflict", "相同幂等键对应不同参数")
			return
		}
		reply(w, 200, *t)
		return
	}
	if cid, ok := r.Context().Value(comparisonContextKey{}).(string); ok {
		if comparison := m.comparisons[cid]; comparison == nil || comparison.StopRequested || m.comparisonActive != cid {
			fail(w, 409, "comparison_stopped", "对照已停止，不启动后续arm")
			return
		}
	}
	if e := m.validateCreateBudget(q); e != nil {
		reply(w, 400, e)
		return
	}
	if q.Kind == "standard" {
		fail(w, 409, "standard_not_admitted", "标准 D/O 必须使用已批准配对输入、签名及独立审计，目前启动关闭")
		return
	}
	if m.blocked && q.Mode != "replay" || m.stopping {
		fail(w, 409, "reconciliation_required", "存在未核清任务、租约或正在停服，禁止启动")
		return
	}
	if len(m.tasks) >= m.c.MaxHistory {
		fail(w, 409, "history_capacity", "历史容量已满，请由管理员归档后再运行；旧记录未删除")
		return
	}
	if q.Mode != "replay" && !m.resourceAllows(q.Mode) {
		fail(w, 409, "resource_not_dedicated", "仅允许独立安装并登记的同模式资源；共享真实启动关闭")
		return
	}
	if len(m.jobs) > 0 || m.probeActive || (m.comparisonActive != "" && r.Context().Value(comparisonContextKey{}) != m.comparisonActive) {
		fail(w, 409, "resource_busy", "独立资源已有任务或接入探测")
		return
	}
	if q.Mode != "replay" {
		model, ok := m.models[q.Model]
		if !ok || model.Status != "ready" || model.Mode != q.Mode {
			fail(w, 409, "model_not_ready", "模型尚未接入验证")
			return
		}
		if !validTokenProfile(model.TokenObservationProfile) {
			fail(w, 409, "token_profile_unavailable", "模型观测能力未登记，未派发")
			return
		}
	}
	id := newID()
	dir := m.taskPath(id, "")
	if e := os.Mkdir(dir, 0700); e != nil {
		fail(w, 500, "storage_error", "无法建立任务目录")
		return
	}
	now := time.Now().UTC()
	t := &Task{ID: id, State: "queued", Mode: q.Mode, Kind: q.Kind, Model: q.Model, Concurrency: q.Concurrency, Duration: q.Duration, Created: now, Updated: now, Message: "等待启动", Idempotency: key, BodyHash: hashText, Mock: q.Mock, MockDemo: q.MockDemo, ReplayID: q.ReplayID}
	t.TokenObservationProfile = tokenObservationProfileOff
	if q.Mode == "real" {
		t.TokenObservationProfile = normalizedTokenProfile(m.models[q.Model].TokenObservationProfile)
	}
	j, e := m.prepare(t, q)
	if e != nil {
		for _, name := range []string{"trace.jsonl", "plan.json", "mock-demo-plan.json"} {
			_ = os.Remove(m.taskPath(id, name))
		}
		_ = os.Remove(dir)
		fail(w, 409, "resource_or_plan_error", e.Error())
		return
	}
	if e = writeJSON(m.taskPath(id, "request.json"), q); e == nil {
		e = m.persist(t)
	}
	if e != nil {
		j.release(false)
		m.blocked = true
		fail(w, 500, "storage_error", "任务持久化失败，未发起负载")
		return
	}
	m.tasks[id] = t
	m.keys[key] = id
	m.jobs[id] = j
	reply(w, 201, *t)
	if m.launch != nil {
		go m.launch(j, q)
	} else {
		go m.run(j, q)
	}
}

func (m *Manager) listTasks(w http.ResponseWriter, r *http.Request) {
	limit := boundedLimit(r, 50, 50)
	m.mu.Lock()
	defer m.mu.Unlock()
	items := make([]Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		items = append(items, *t)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Created.After(items[j].Created) })
	before := r.URL.Query().Get("before")
	if before != "" {
		found := -1
		for i, t := range items {
			if t.ID == before {
				found = i
				break
			}
		}
		if found < 0 {
			fail(w, 400, "invalid_cursor", "历史游标无效")
			return
		}
		items = items[found+1:]
	}
	next := ""
	if len(items) > limit {
		items = items[:limit]
		next = items[len(items)-1].ID
	}
	reply(w, 200, map[string]any{"items": items, "next_cursor": next})
}
func boundedLimit(r *http.Request, def, max int) int {
	var n int
	if _, e := fmt.Sscan(r.URL.Query().Get("limit"), &n); e != nil || n < 1 {
		return def
	}
	if n > max {
		return max
	}
	return n
}

func (m *Manager) health(w http.ResponseWriter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ready := m.resource != nil && !m.blocked && !m.stopping
	replay := false
	for _, t := range m.tasks {
		if terminalState(t.State) && t.Mode != "replay" {
			replay = true
			break
		}
	}
	_, trustErr := m.standardTrust(time.Now().UTC())
	_, runnerErr := m.standardRunner()
	standardReady := ready && trustErr == nil && runnerErr == nil && len(m.jobs) == 0 && !m.probeActive && m.comparisonActive == ""
	reply(w, 200, map[string]any{"version": version, "status": "ok", "server_mode": m.c.ServerMode, "real_start_enabled": ready && m.resourceAllows("real"), "model_connection_enabled": ready && m.resourceAllows("real"), "standard_start_enabled": standardReady, "mock_available": ready && m.resourceAllows("mock"), "replay_available": replay, "resource_busy": len(m.jobs) > 0 || m.probeActive || m.comparisonActive != "", "resource_id": m.resourceID(), "mock_max_concurrency": m.mockConcurrency(), "reconciliation_required": m.blocked, "max_concurrency": m.maxConcurrency(), "max_requests": m.c.MaxRequests, "max_trace_bytes": m.c.MaxTraceBytes, "max_task_bytes": m.c.MaxTaskBytes, "message": "最多请求预算或最长时长先到者停止发送并排空；标准必须单独通过签名、冻结协议 runner 与资源准入"})
}

func (m *Manager) taskRoute(w http.ResponseWriter, r *http.Request, path string) {
	parts := strings.Split(path, "/")
	if len(parts) > 4 || !validID(parts[0]) {
		fail(w, 404, "not_found", "任务不存在")
		return
	}
	id := parts[0]
	op := ""
	if len(parts) >= 2 {
		op = parts[1]
	}
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		fail(w, 404, "not_found", "任务不存在")
		return
	}
	copyTask := *t
	j := m.jobs[id]
	m.mu.Unlock()
	if op == "" && r.Method == "GET" {
		reply(w, 200, copyTask)
		return
	}
	if op == "stop" && r.Method == "POST" {
		m.mu.Lock()
		if j != nil && !terminalState(t.State) {
			j.requestStop()
			t.State = "stop_requested"
			t.Message = "已请求停止发送，正在等待排空与归账"
			t.Updated = time.Now().UTC()
			if m.persist(t) != nil {
				m.blocked = true
			}
		}
		copyTask = *t
		m.mu.Unlock()
		reply(w, 200, copyTask)
		return
	}
	if r.Method != "GET" {
		fail(w, 405, "method_not_allowed", "方法不支持")
		return
	}
	if op == "requests" {
		m.requests(w, r, id, parts[2:])
		return
	}
	if op == "artifacts" && len(parts) == 3 {
		m.artifact(w, r, id, parts[2])
		return
	}
	if op == "configuration" {
		m.serveFileJSON(w, m.taskPath(id, "request.json"))
		return
	}
	if op == "report" {
		if !copyTask.ReportAvailable {
			fail(w, 409, "report_not_sealed", "最终账本尚未封存")
			return
		}
		m.serveFileJSON(w, m.taskPath(id, "report.json"))
		return
	}
	if op == "snapshot" {
		reply(w, 200, m.snapshot(id))
		return
	}
	if op == "points" {
		m.taskPoints(w, r, id)
		return
	}
	if op == "events" {
		m.events(w, r, id)
		return
	}
	fail(w, 404, "not_found", "接口不存在")
}
func (m *Manager) serveFileJSON(w http.ResponseWriter, path string) {
	b, e := os.ReadFile(path)
	if e != nil {
		fail(w, 500, "storage_error", "已封存文件无法读取")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(b)
}
func (m *Manager) events(w http.ResponseWriter, r *http.Request, id string) {
	select {
	case m.subscribers <- struct{}{}:
		defer func() { <-m.subscribers }()
	default:
		fail(w, 429, "observer_capacity", "观察客户端数量已达上限")
		return
	}
	f, ok := w.(http.Flusher)
	if !ok {
		fail(w, 500, "stream_unavailable", "流不可用")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Second))
		s := m.snapshot(id)
		b, _ := json.Marshal(s)
		if _, e := fmt.Fprintf(w, "id: %d\nevent: snapshot\ndata: %s\n\n", s.Sequence, b); e != nil {
			return
		}
		f.Flush()
		if !s.Provisional {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
		}
	}
}
