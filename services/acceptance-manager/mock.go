package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

type MockConfig struct {
	Preset          string  `json:"preset"`
	Seed            int64   `json:"seed"`
	PrefillMS       int     `json:"prefill_ms"`
	DecodeMS        int     `json:"decode_ms"`
	TokensMin       int     `json:"tokens_min"`
	TokensMax       int     `json:"tokens_max"`
	BatchThreshold  int     `json:"batch_threshold"`
	BatchSlope      float64 `json:"batch_slope"`
	BatchMax        float64 `json:"batch_max"`
	QueueThreshold  int     `json:"queue_threshold"`
	QueueSlopeMS    int     `json:"queue_slope_ms"`
	QueueCapMS      int     `json:"queue_cap_ms"`
	PrefixCapacity  int     `json:"prefix_cache_capacity"`
	PrefixFactor    float64 `json:"prefix_hit_factor"`
	MaxInflight     int     `json:"max_inflight"`
	ErrorRate       float64 `json:"error_rate"`
	OverloadRate    float64 `json:"overload_rate"`
	UnavailableRate float64 `json:"unavailable_rate"`
}

func (c MockConfig) validate() string {
	in := func(v, min, max int) bool { return v >= min && v <= max }
	finite := func(v, min, max float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= min && v <= max }
	if c.Preset != "轻量正常服务" && c.Preset != "较高首字延迟" && c.Preset != "慢速生成" && c.Preset != "负载退化" {
		return "请选择四个已命名预设之一；高级修改将保留实际参数快照"
	}
	if !in(c.PrefillMS, 0, 10000) || !in(c.DecodeMS, 1, 1000) || !in(c.TokensMin, 1, 4096) || !in(c.TokensMax, c.TokensMin, 4096) || !in(c.BatchThreshold, 0, 200) || !finite(c.BatchSlope, 0, 1) || !finite(c.BatchMax, 1, 16) || !in(c.QueueThreshold, 0, 200) || !in(c.QueueSlopeMS, 0, 1000) || !in(c.QueueCapMS, 0, 10000) || !in(c.PrefixCapacity, 0, 4096) || !finite(c.PrefixFactor, 0, 1) || !in(c.MaxInflight, 1, 200) || !finite(c.ErrorRate, 0, 1) || !finite(c.OverloadRate, 0, 1) || !finite(c.UnavailableRate, 0, 1) || c.ErrorRate+c.OverloadRate+c.UnavailableRate > 1 {
		return "Mock 参数超出明确上限，或三类注入概率之和超过 1"
	}
	return ""
}
func (c MockConfig) args(addr, model, node string) []string {
	return []string{"-addr", addr, "-node-id", node, "-model-name", model, "-seed", strconv.FormatInt(c.Seed, 10), "-base-latency-ms", strconv.Itoa(c.PrefillMS), "-tpot-ms", strconv.Itoa(c.DecodeMS), "-tokens-min", strconv.Itoa(c.TokensMin), "-tokens-max", strconv.Itoa(c.TokensMax), "-tpot-batch-profile", "legacy", "-tpot-batch-threshold", strconv.Itoa(c.BatchThreshold), "-tpot-batch-slope", fmt.Sprint(c.BatchSlope), "-tpot-max-multiple", fmt.Sprint(c.BatchMax), "-queue-threshold", strconv.Itoa(c.QueueThreshold), "-queue-slope-ms", strconv.Itoa(c.QueueSlopeMS), "-max-queue-delay-ms", strconv.Itoa(c.QueueCapMS), "-prefix-cache-capacity", strconv.Itoa(c.PrefixCapacity), "-prefix-cache-hit-factor", fmt.Sprint(c.PrefixFactor), "-max-inflight", strconv.Itoa(c.MaxInflight), "-error-rate", fmt.Sprint(c.ErrorRate), "-overload-rate", fmt.Sprint(c.OverloadRate), "-diagnostic-timings", "-stage-timing-header"}
}

func (m *Manager) startMock(j *job, q TaskRequest) error {
	resource := m.resource
	if !m.resourceAllows("mock") || q.Mock == nil {
		return errors.New("Mock resource unavailable")
	}
	u, e := url.Parse(resource.MockURL)
	if e != nil {
		return e
	}
	// A live unrelated listener is never claimed or killed. Only our new child is owned.
	listener, e := net.Listen("tcp", u.Host)
	if e != nil {
		return errors.New("dedicated Mock port already occupied")
	}
	_ = listener.Close()
	log, e := os.OpenFile(m.taskPath(j.id, "mock-stages.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	args := q.Mock.args(u.Host, resource.MockModel, "acceptance-mock-"+j.id)
	if q.MockDemo != nil {
		args = append(args, "-deterministic-request-seed=true")
	}
	if q.Mock.UnavailableRate > 0 {
		args = append(args, "-unavailable-rate", fmt.Sprint(q.Mock.UnavailableRate))
	}
	cmd := exec.Command(resource.MockPath, args...)
	configureOwnedProcess(cmd)
	// M13 emits mock_request_stages on stdout. Preserve both streams in the
	// task-owned diagnostic file; request detail matches the actual request ID.
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.Dir = m.taskPath(j.id, "")
	if e = cmd.Start(); e != nil {
		log.Close()
		return e
	}
	j.mock = cmd
	j.mockDone = make(chan error, 1)
	go func() { e := cmd.Wait(); _ = log.Close(); j.mockDone <- e }()
	if e = writeJSON(m.taskPath(j.id, "mock-process.json"), map[string]any{"pid": cmd.Process.Pid, "binary_sha256": hashFile(resource.MockPath), "version": version, "seed": q.Mock.Seed, "config": q.Mock, "scope": "task-owned isolated Mock; measured work units are not tokenizer tokens"}); e != nil {
		m.stopMock(j)
		return e
	}
	client := &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for i := 0; i < 50; i++ {
		select {
		case <-j.stop:
			m.stopMock(j)
			return errors.New("stopped before readiness")
		case <-j.mockDone:
			j.mock = nil
			return errors.New("Mock exited during readiness")
		default:
		}
		resp, e := client.Get(resource.MockURL + "/health")
		if e == nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode == 200 {
				for _, name := range []string{"config", "status"} {
					status, e := client.Get(resource.MockURL + "/admin/" + name)
					if e != nil {
						return e
					}
					var v json.RawMessage
					b, e := io.ReadAll(io.LimitReader(status.Body, 1<<20))
					status.Body.Close()
					if e != nil || status.StatusCode != 200 || json.Unmarshal(b, &v) != nil {
						return errors.New("Mock configuration verification failed")
					}
					if name == "status" {
						var actual struct {
							Version string `json:"version"`
							Seed    int64  `json:"seed"`
							Node    string `json:"node_id"`
							Model   string `json:"model_name"`
						}
						if json.Unmarshal(b, &actual) != nil || actual.Version != version || actual.Seed != q.Mock.Seed || actual.Node != "acceptance-mock-"+j.id || actual.Model != resource.MockModel {
							return errors.New("Mock identity, seed or version mismatch")
						}
					}
					if q.MockDemo != nil {
						var actual struct {
							Deterministic   bool    `json:"deterministic_request_seed"`
							Profile         string  `json:"deterministic_request_profile"`
							UnavailableRate float64 `json:"unavailable_rate"`
						}
						if json.Unmarshal(b, &actual) != nil || !actual.Deterministic || actual.Profile != "seed-messages-sha256-v1" || actual.UnavailableRate != q.Mock.UnavailableRate {
							return errors.New("Mock demo deterministic profile or injection mismatch")
						}
					}
					if name == "config" && !verifyMockConfig(b, *q.Mock) {
						return errors.New("Mock effective parameters differ from requested configuration")
					}
					if e = writeJSON(m.taskPath(j.id, "mock-effective-"+name+".json"), v); e != nil {
						return e
					}
				}
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	m.stopMock(j)
	return errors.New("Mock readiness timeout")
}

func verifyMockConfig(b []byte, c MockConfig) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(b, &fields) != nil {
		return false
	}
	expected := map[string]float64{"base_latency_ms": float64(c.PrefillMS), "tpot_ms": float64(c.DecodeMS), "tokens_min": float64(c.TokensMin), "tokens_max": float64(c.TokensMax), "tpot_batch_threshold": float64(c.BatchThreshold), "tpot_batch_slope": c.BatchSlope, "tpot_max_multiple": c.BatchMax, "queue_threshold": float64(c.QueueThreshold), "queue_slope_ms": float64(c.QueueSlopeMS), "max_queue_delay_ms": float64(c.QueueCapMS), "prefix_cache_capacity": float64(c.PrefixCapacity), "prefix_cache_hit_factor": c.PrefixFactor, "max_inflight": float64(c.MaxInflight), "error_rate": c.ErrorRate, "overload_rate": c.OverloadRate}
	if c.UnavailableRate > 0 {
		expected["unavailable_rate"] = c.UnavailableRate
	}
	for key, want := range expected {
		var actual float64
		if json.Unmarshal(fields[key], &actual) != nil || actual != want {
			return false
		}
	}
	return true
}
func (m *Manager) stopMock(j *job) {
	if j.mock == nil {
		return
	}
	_ = signalOwnedProcess(j.mock)
	select {
	case <-j.mockDone:
	case <-time.After(2 * time.Second):
		_ = j.mock.Process.Kill()
		<-j.mockDone
	}
	j.mock = nil
}

func (m *Manager) registerTaskMock(j *job, q TaskRequest) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	body := gatewayModelRegistration{Name: q.Model, BackendModel: m.resource.MockModel, CacheRevision: "acceptance-task-" + j.id, Endpoints: []gatewayEndpointRegistration{{ID: "acceptance-mock-" + j.id, URL: m.resource.MockURL, MetricsAdapter: "vllm"}}}
	resp, e := httpJSON(ctx, "POST", strings.TrimRight(m.c.GatewayURL, "/")+"/admin/models", m.adminKey, body)
	if e != nil {
		return false
	}
	defer resp.Body.Close()
	_, e = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if e != nil || resp.StatusCode < 200 || resp.StatusCode > 299 {
		return false
	}
	if !m.registrationMatches(ctx, body) {
		return false
	}
	if !m.waitEndpoint(ctx, q.Model, "acceptance-mock-"+j.id) {
		return false
	}
	return writeJSON(m.taskPath(j.id, "gateway-task-registration.json"), map[string]any{"model": q.Model, "cache_revision": "acceptance-task-" + j.id, "endpoint_id": "acceptance-mock-" + j.id, "scope": "dedicated installed gateway only; old task cache cannot satisfy new task"}) == nil
}
