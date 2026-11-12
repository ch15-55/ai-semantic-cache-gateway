package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func httpTestCluster(t *testing.T) *Cluster {
	t.Helper()
	profile := testProfile()
	for index := range profile.TimingCells {
		profile.TimingCells[index].DurationNS = 1
	}
	cluster, err := newCluster(profile, nil, false, true)
	if err != nil {
		t.Fatal(err)
	}
	cluster.Start(context.Background())
	t.Cleanup(cluster.Close)
	return cluster
}

func TestHTTPStreamingEmitsOneContentEventPerCompletedWorkUnit(t *testing.T) {
	cluster := httpTestCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"test-model","messages":[{"role":"user","content":"x"}],"max_tokens":3,"mock_input_units":5,"stream":true}`)).WithContext(ctx)
	request.Header.Set("X-Request-ID", "stream-test")
	recorder := httptest.NewRecorder()
	handler(cluster, "r0").ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d, body=%s", recorder.Code, recorder.Body.String())
	}
	if recorder.Header().Get("X-Mock-Calibration-Status") != "synthetic-test-only" {
		t.Fatal("response must retain its non-measured calibration label")
	}
	contents, finished, done := 0, 0, 0
	var usage map[string]any
	for _, event := range strings.Split(recorder.Body.String(), "\n\n") {
		if !strings.HasPrefix(event, "data: ") {
			continue
		}
		value := strings.TrimPrefix(event, "data: ")
		if value == "[DONE]" {
			done++
			continue
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(value), &body); err != nil {
			t.Fatal(err)
		}
		if body["id"] != "chatcmpl-mock-r0-stream-test" {
			t.Fatalf("unexpected response identity %v", body["id"])
		}
		if count, ok := body["usage"].(map[string]any); ok {
			usage = count
		}
		for _, value := range body["choices"].([]any) {
			choice := value.(map[string]any)
			if choice["finish_reason"] == "stop" {
				finished++
			}
			if delta, ok := choice["delta"].(map[string]any); ok && delta["content"] != nil {
				if delta["content"] != "x" {
					t.Fatalf("each content event must contain exactly one simulated unit: %v", delta)
				}
				contents++
			}
		}
	}
	if contents != 3 || finished != 1 || done != 1 || usage["prompt_tokens"] != float64(5) || usage["completion_tokens"] != float64(3) {
		t.Fatalf("contents=%d finish=%d DONE=%d usage=%v body=%s", contents, finished, done, usage, recorder.Body.String())
	}
}

func TestHTTPNonStreamingReportsEstimatedInputAndExactOutput(t *testing.T) {
	cluster := httpTestCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	recorder := httptest.NewRecorder()
	handler(cluster, "r0").ServeHTTP(recorder, httptest.NewRequest(http.MethodPost,
		"/v1/chat/completions", strings.NewReader(
			`{"model":"test-model","messages":[{"role":"user","content":"xx"}],"max_tokens":2}`)).WithContext(ctx))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	usage := body["usage"].(map[string]any)
	choice := body["choices"].([]any)[0].(map[string]any)
	content := choice["message"].(map[string]any)["content"]
	if content != "xx" || usage["prompt_tokens"] != float64(4) || usage["completion_tokens"] != float64(2) {
		t.Fatalf("content=%v usage=%v", content, usage)
	}
}

func TestHTTPValidationRejectsInvalidWorkBeforeAdmission(t *testing.T) {
	cluster := &Cluster{profile: &Profile{
		CalibrationStatus: "estimated",
		Model:             ModelProfile{ID: "test-model"},
		Replicas:          []ReplicaProfile{{ID: "replica0", MaxContextUnits: 16}},
	}}
	cases := []struct {
		name string
		body string
		code int
	}{
		{"missing_output_limit", `{"model":"test-model","messages":[{"role":"user","content":"x"}]}`, http.StatusBadRequest},
		{"wrong_model", `{"model":"wrong","messages":[{"role":"user","content":"x"}],"max_tokens":2}`, http.StatusBadRequest},
		{"invalid_input_units", `{"model":"test-model","messages":[{"role":"user","content":"x"}],"max_tokens":2,"mock_input_units":0}`, http.StatusBadRequest},
		{"context_overflow", `{"model":"test-model","messages":[{"role":"user","content":"x"}],"max_tokens":15,"mock_input_units":2}`, http.StatusRequestEntityTooLarge},
		{"two_documents", `{"model":"test-model","messages":[{"role":"user","content":"x"}],"max_tokens":2} {}`, http.StatusBadRequest},
		{"oversized", `{"model":"test-model","messages":[{"role":"user","content":"` + strings.Repeat("x", 1<<20) + `"}],"max_tokens":2}`, http.StatusBadRequest},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler(cluster, "replica0").ServeHTTP(recorder, httptest.NewRequest(http.MethodPost,
				"/v1/chat/completions", strings.NewReader(test.body)))
			if recorder.Code != test.code {
				t.Fatalf("status=%d, want %d; body=%s", recorder.Code, test.code, recorder.Body.String())
			}
			if strings.Contains(recorder.Body.String(), "[DONE]") {
				t.Fatal("rejected work must not have a successful streaming terminal")
			}
		})
	}
}
