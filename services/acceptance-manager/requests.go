package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Detail views are bounded separately from the complete statistical denominator.
func (m *Manager) requestSamples(id string) (map[int]liveSample, error) {
	m.mu.Lock()
	if j := m.jobs[id]; j != nil {
		out := make(map[int]liveSample, len(j.samples))
		for k, v := range j.samples {
			out[k] = v
		}
		for i, v := range j.intervals {
			if _, ok := out[i]; !ok {
				start := v.Start
				out[i] = liveSample{Index: i, RunID: v.RunID, Granted: true, HTTPStarted: &start, Class: "http_inflight"}
			}
		}
		m.mu.Unlock()
		return out, nil
	}
	profile := tokenObservationProfileOff
	if task := m.tasks[id]; task != nil {
		profile = normalizedTokenProfile(task.TokenObservationProfile)
	}
	m.mu.Unlock()
	out := map[int]liveSample{}
	f, e := os.Open(m.taskPath(id, "samples.jsonl"))
	if os.IsNotExist(e) {
		return out, nil
	}
	if e != nil {
		return nil, e
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 4096), 1<<20)
	for s.Scan() {
		var row liveSample
		if json.Unmarshal(s.Bytes(), &row) != nil {
			return nil, fmt.Errorf("sample_invalid")
		}
		if len(out) >= 100000 {
			return nil, fmt.Errorf("sample_capacity")
		}
		sanitizeTokenMetric(&row, profile)
		out[row.Index] = row
	}
	return out, s.Err()
}

func (m *Manager) requests(w http.ResponseWriter, r *http.Request, id string, path []string) {
	samples, e := m.requestSamples(id)
	if e != nil {
		fail(w, 500, "observation_unavailable", "请求观测无法读取")
		return
	}
	if len(path) == 0 {
		ids := make([]int, 0, len(samples))
		for i := range samples {
			ids = append(ids, i)
		}
		sort.Ints(ids)
		cursor := 0
		if raw := r.URL.Query().Get("before"); raw != "" {
			v, e := strconv.Atoi(raw)
			if e != nil {
				fail(w, 400, "invalid_cursor", "请求游标无效")
				return
			}
			cursor = v
		}
		n := boundedLimit(r, 100, 100)
		items := []liveSample{}
		next := ""
		for _, i := range ids {
			if i <= cursor {
				continue
			}
			if len(items) == n {
				next = strconv.Itoa(items[len(items)-1].Index)
				break
			}
			items = append(items, samples[i])
		}
		reply(w, 200, map[string]any{"items": items, "next_cursor": next})
		return
	}
	index, e := strconv.Atoi(path[0])
	if e != nil || index < 1 {
		fail(w, 400, "invalid_index", "请求序号无效")
		return
	}
	sample, ok := samples[index]
	if !ok {
		fail(w, 404, "not_observed", "请求尚未产生终态样本，或该序号不在计划中")
		return
	}
	if len(path) == 2 && path[1] == "download" {
		m.downloadResponse(w, r, id, index)
		return
	}
	if len(path) != 1 {
		fail(w, 404, "not_found", "接口不存在")
		return
	}
	dataID := id
	m.mu.Lock()
	if task := m.tasks[id]; task != nil && task.Mode == "replay" {
		dataID = task.ReplayID
	}
	m.mu.Unlock()
	lifecycleEvents, _ := matchingEvents(m.taskPath(dataID, "lifecycle.jsonl"), index, "", 4, 64<<10)
	presentation, presentationError := matchingEvents(m.taskPath(dataID, "presentation.jsonl"), index, "", 10000, 3<<20)
	stages, _ := matchingEvents(m.taskPath(dataID, "mock-stages.jsonl"), 0, sample.RequestID, 4, 64<<10)
	var input any
	var configuration TaskRequest
	if b, e := os.ReadFile(m.taskPath(dataID, "request.json")); e == nil && json.Unmarshal(b, &configuration) == nil && len(configuration.Inputs) > 0 {
		sourceIndex := (index - 1) % len(configuration.Inputs)
		text := configuration.Inputs[sourceIndex]
		identityIndex := index
		originalText := text
		if configuration.MockDemo != nil {
			var plan MockDemoPlan
			if readDemoJSON(m.taskPath(dataID, "mock-demo-plan.json"), &plan) != nil || index > len(plan.Entries) {
				fail(w, 500, "plan_unavailable", "展开输入计划无法核对，未推定请求身份")
				return
			}
			entry := plan.Entries[index-1]
			sourceIndex = entry.SourceIndex - 1
			identityIndex = entry.IdentityIndex
			text = entry.Prompt
			if sourceIndex < 0 || sourceIndex >= len(configuration.Inputs) {
				fail(w, 500, "plan_unavailable", "展开输入来源无效")
				return
			}
			originalText = configuration.Inputs[sourceIndex]
		}
		sum := sha256.Sum256([]byte(text))
		systemHash := sha256.Sum256([]byte(configuration.SystemPrompt))
		input = map[string]any{"source_index": sourceIndex + 1, "identity_index": identityIndex, "original_text": originalText, "sha256": hex.EncodeToString(sum[:]), "text": text, "system_prompt_sha256": hex.EncodeToString(systemHash[:]), "system_prompt_bytes": len(configuration.SystemPrompt)}
	}
	message := "所有指标来自完整请求账；网关队列未提供。SSE data 事件不是 tokenizer token。"
	if index > 8 {
		message += "此请求不在前 8 个展示身份中；完整已采集响应可单独下载。"
	}
	if presentationError != nil {
		message += "流展示观测不完整，未伪造或静默截断。"
	}
	reason := ""
	if sample.Failed {
		reason = sample.Class
	}
	reply(w, 200, map[string]any{"sample": sample, "lifecycle": lifecycleEvents, "presentation": presentation, "mock_stages": stages, "gateway_queue_ms": nil, "terminal_failure_reason": reason, "input": input, "message": message})
}

func matchingEvents(path string, index int, requestID string, maxRows, maxBytes int) ([]json.RawMessage, error) {
	out := []json.RawMessage{}
	f, e := os.Open(path)
	if os.IsNotExist(e) {
		return out, nil
	}
	if e != nil {
		return out, e
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 4096), 3<<20)
	total := 0
	for s.Scan() {
		b := s.Bytes()
		if requestID != "" {
			brace := strings.IndexByte(string(b), '{')
			if brace < 0 {
				continue
			}
			b = b[brace:]
		} else if index == 0 {
			return out, nil
		}
		var v struct {
			Index     int    `json:"trace_index"`
			RequestID string `json:"request_id"`
		}
		if json.Unmarshal(b, &v) != nil {
			continue
		}
		if requestID != "" && v.RequestID != requestID || requestID == "" && v.Index != index {
			continue
		}
		total += len(b)
		if len(out) >= maxRows || total > maxBytes {
			return out, fmt.Errorf("detail_observation_capacity_exceeded")
		}
		out = append(out, append(json.RawMessage{}, b...))
	}
	return out, s.Err()
}

func (m *Manager) downloadResponse(w http.ResponseWriter, r *http.Request, id string, index int) {
	m.mu.Lock()
	task := *m.tasks[id]
	m.mu.Unlock()
	if task.Mode != "mock" {
		fail(w, 409, "private_response_unavailable", "真实模式未保存可导出的内容；不会返回私密提示词")
		return
	}
	if !terminalState(task.State) {
		fail(w, 409, "response_not_closed", "完整响应文件尚未关闭，请在停止排空后下载")
		return
	}
	f, e := os.Open(m.taskPath(id, "responses.jsonl.gz"))
	if e != nil {
		fail(w, 404, "response_unavailable", "未采集该响应")
		return
	}
	defer f.Close()
	gz, e := gzip.NewReader(f)
	if e != nil {
		fail(w, 500, "response_invalid", "响应归档无效")
		return
	}
	defer gz.Close()
	s := bufio.NewScanner(gz)
	s.Buffer(make([]byte, 4096), 6<<20)
	for s.Scan() {
		var row struct {
			Index    int    `json:"trace_index"`
			Body     []byte `json:"response_entity_base64"`
			Exceeded bool   `json:"capture_limit_exceeded"`
			Error    string `json:"capture_error"`
		}
		if json.Unmarshal(s.Bytes(), &row) != nil {
			fail(w, 500, "response_invalid", "响应记录无效")
			return
		}
		if row.Index != index {
			continue
		}
		if row.Exceeded || row.Error != "" {
			fail(w, 409, "capture_incomplete", "响应采集超限或失败，不能作为完整内容下载")
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"response-%d.sse.txt\"", index))
		_, _ = w.Write(row.Body)
		return
	}
	if e = s.Err(); e != nil && e != io.EOF {
		fail(w, 500, "response_invalid", "响应归档读取失败")
		return
	}
	fail(w, 404, "response_unavailable", "该请求未发出 HTTP 或未留下响应实体")
}

func (m *Manager) artifact(w http.ResponseWriter, r *http.Request, id, name string) {
	allowed := map[string]bool{"requests.csv": true, "requests_control.json": true, "requests_summary.json": true, "requests.csv.manifest.json": true, "diagnostics.jsonl.summary.json": true, "samples.jsonl": true, "lifecycle.jsonl": true, "presentation.jsonl": true, "responses.jsonl.gz": true, "responses.jsonl.gz.index.jsonl": true, "responses.jsonl.gz.summary.json": true, "mock-effective-config.json": true, "mock-effective-status.json": true, "plan.json": true, "mock-demo-plan.json": true, "mock-stages.jsonl": true}
	if !allowed[name] {
		fail(w, 404, "not_found", "文件不在下载白名单")
		return
	}
	m.mu.Lock()
	t := *m.tasks[id]
	m.mu.Unlock()
	if t.State != "finalized" && t.State != "failed" {
		fail(w, 409, "artifact_not_closed", "文件尚未可靠关闭；未知任务需先人工核对")
		return
	}
	f, e := os.Open(m.taskPath(id, name))
	if e != nil {
		fail(w, 404, "artifact_unavailable", "未采集该文件")
		return
	}
	defer f.Close()
	info, e := f.Stat()
	if e != nil {
		fail(w, 500, "storage_error", "文件状态不可读")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"%s\"", name))
	http.ServeContent(w, r, name, info.ModTime(), f)
}
