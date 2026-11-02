package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type mockStageObservation struct {
	Event     string   `json:"event"`
	RequestID string   `json:"request_id"`
	QueueMS   *float64 `json:"queue_wall_ms"`
	NodeID    string   `json:"node_id"`
	Status    string   `json:"status"`
}
type MockQueueObservation struct {
	Waiting        *float64   `json:"waiting"`
	Running        *float64   `json:"running_including_waiting"`
	ObservedAt     *time.Time `json:"observed_at"`
	Source         string     `json:"source"`
	GatewayQueueMS *float64   `json:"gateway_queue_ms"`
}

func (m *Manager) observeMockQueue(j *job) {
	if j.mock == nil || m.resource == nil {
		return
	}
	client := &http.Client{Timeout: 300 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, e := client.Get(m.resource.MockURL + "/metrics")
	v := MockQueueObservation{Source: "task-owned Mock /metrics; waiting overlaps running; gateway queue unavailable"}
	if e == nil {
		if resp.StatusCode == 200 {
			scan := bufio.NewScanner(io.LimitReader(resp.Body, 1<<20))
			for scan.Scan() {
				line := scan.Text()
				if strings.HasPrefix(line, "#") {
					continue
				}
				parts := strings.Fields(line)
				if len(parts) != 2 {
					continue
				}
				value, e := strconv.ParseFloat(parts[1], 64)
				if e != nil || value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
					continue
				}
				if strings.HasPrefix(parts[0], "vllm:num_requests_waiting{") {
					copy := value
					v.Waiting = &copy
				}
				if strings.HasPrefix(parts[0], "vllm:num_requests_running{") {
					copy := value
					v.Running = &copy
				}
			}
			if scan.Err() != nil {
				v.Waiting = nil
				v.Running = nil
			}
		}
		resp.Body.Close()
		now := time.Now().UTC()
		v.ObservedAt = &now
	}
	m.mu.Lock()
	j.mockQueue = v
	m.mu.Unlock()
}
func observeMockStages(j *job, path string) error {
	if j.mockStages == nil {
		j.mockStages = map[string]mockStageObservation{}
	}
	if j.tails["mock-stages.jsonl"] == nil {
		j.tails["mock-stages.jsonl"] = &tail{}
	}
	return readLines(path, j.tails["mock-stages.jsonl"], func(b []byte) error {
		brace := strings.IndexByte(string(b), '{')
		if brace < 0 {
			return nil
		}
		var stage mockStageObservation
		if json.Unmarshal(b[brace:], &stage) != nil || stage.Event != "mock_request_stages" {
			return nil
		}
		if stage.RequestID == "" {
			return nil
		}
		if _, exists := j.mockStages[stage.RequestID]; exists {
			stage.QueueMS = nil
			stage.Status = "ambiguous_multiple_backend_attempts"
		}
		if len(j.mockStages) >= j.planned*4 {
			return errors.New("mock_stage_capacity_exceeded")
		}
		j.mockStages[stage.RequestID] = stage
		for index, s := range j.samples {
			if s.RequestID == stage.RequestID {
				s.MockQueueMS = nil
				if validNumber(stage.QueueMS) {
					s.MockQueueMS = stage.QueueMS
				}
				j.samples[index] = s
			}
		}
		return nil
	})
}
