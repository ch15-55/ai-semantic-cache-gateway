// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 验证 DG22 生产观测桥接、排除条件和真实工作排空。
// 接口文档: docs/interfaces/api.md
// ---
package api

import (
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/routing"
)

const decodeGuardChatBody = `{"model":"m1","messages":[{"role":"user","content":"hi"}],"max_tokens":16,"stream":true}`

type decodeGuardMockAdapter struct {
	calls      int
	failAt     int
	incomplete bool
}

func (a *decodeGuardMockAdapter) Do(_ context.Context, endpointID, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls++
	if a.calls == a.failAt {
		return &backend.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: []byte(`{"error":"retry fixture"}`), EndpointID: endpointID}, nil
	}
	// A real pre-body interval keeps the first-visible timestamp distinct from
	// final selection even on hosts with coarse wall-clock sampling.
	time.Sleep(3 * time.Millisecond)
	payload := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"fixture\"}}]}\n\n"
	if !a.incomplete {
		payload += "data: {\"choices\":[],\"usage\":{\"completion_tokens\":16},\"mock_diagnostic\":{\"contract\":\"mock_decode_v1\",\"generation_complete\":true,\"decode_wall_ms\":160,\"output_work_units\":16,\"output_work_unit\":\"mock_output_work_unit\"}}\n\n" +
			"data: [DONE]\n\n"
	}
	return &backend.Response{StatusCode: http.StatusOK, Header: http.Header{}, Stream: io.NopCloser(strings.NewReader(payload)), EndpointID: endpointID}, nil
}

func (*decodeGuardMockAdapter) Health(context.Context, string, string) error { return nil }

func decodeGuardTestServer(t *testing.T, adapter *decodeGuardMockAdapter) *Server {
	t.Helper()
	s, _ := queueTestServer(t, adapter, func(q *routing.QueueConfig) { q.Enabled = false }, func(c *routing.Config) {
		c.DecodeGuard.Enabled = true
	})
	return s
}

func TestDecodeGuardFedByProductionHandlerAndWorkDrains(t *testing.T) {
	adapter := &decodeGuardMockAdapter{}
	s := decodeGuardTestServer(t, adapter)
	for request := 0; request < 6; request++ {
		recorder := doChat(t, s, decodeGuardChatBody)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status=%d body=%s", request, recorder.Code, recorder.Body.String())
		}
	}
	snapshot := s.sched.DecodeGuardSnapshot()
	if snapshot.WarmupPicks != 4 || snapshot.NativePicks != 2 || snapshot.FitObservations != 2 {
		t.Fatalf("production bridge must skip 4 initialization observations and feed 2 native completions: %+v", snapshot)
	}
	for _, view := range s.reg.AllInstances() {
		if view.Signals.Concurrency != 0 || view.Signals.TokensInflight != 0 || view.Signals.ActiveDecode != 0 {
			t.Fatalf("real request work leaked: %+v", view.Signals)
		}
	}
}

func TestDecodeGuardProductionRetryAndIncompleteDoNotTrain(t *testing.T) {
	for _, name := range []string{"retry", "incomplete"} {
		t.Run(name, func(t *testing.T) {
			adapter := &decodeGuardMockAdapter{}
			s := decodeGuardTestServer(t, adapter)
			for request := 0; request < 4; request++ {
				if rec := doChat(t, s, decodeGuardChatBody); rec.Code != http.StatusOK {
					t.Fatal("initialization fixture failed")
				}
			}
			if name == "retry" {
				adapter.failAt = 5
			} else {
				adapter.incomplete = true
			}
			doChat(t, s, decodeGuardChatBody)
			if snapshot := s.sched.DecodeGuardSnapshot(); snapshot.FitObservations != 0 || snapshot.CalibrationObservations != 0 {
				t.Fatalf("%s incorrectly entered guard history: %+v", name, snapshot)
			}
			for _, view := range s.reg.AllInstances() {
				if view.Signals.Concurrency != 0 || view.Signals.TokensInflight != 0 || view.Signals.ActiveDecode != 0 {
					t.Fatalf("%s work leaked: %+v", name, view.Signals)
				}
			}
		})
	}
}

func TestDecodeGuardCompletionExclusions(t *testing.T) {
	for _, name := range []string{"hit", "merged", "bypass", "canceled", "failed", "incomplete", "nonstream", "retry", "wrong_unit", "missing_timing", "nonfinite_timing", "wrong_source", "wrong_backend", "no_first_content", "content_before_selection"} {
		t.Run(name, func(t *testing.T) {
			s := decodeGuardTestServer(t, &decodeGuardMockAdapter{})
			selected := time.Now()
			decision := &routing.Decision{PromptTokens: 5, ExpectedOutputTokens: 16,
				DecodeGuard: &routing.DecodeGuardDecision{SelectedAt: selected, Chosen: "a"}}
			fields := map[string]any{"status": 200, "stream": true, "cache_status": cacheStatusDisabled,
				"backend_generation_complete": true, "backend_id": "a"}
			sample := serviceCurveTPOTSample{Valid: true, TPOTMS: 10, Source: "response.mock_diagnostic.decode_wall_ms", Unit: "ms/mock_output_work_unit"}
			first := selected.Add(time.Millisecond)
			switch name {
			case "hit":
				fields["cache_status"] = cacheStatusHit
			case "merged":
				fields["cache_status"] = cacheStatusMerged
			case "bypass":
				fields["cache_status"] = cacheStatusBypass
			case "canceled":
				fields["terminal"] = "client_canceled"
			case "failed":
				fields["status"] = 502
			case "incomplete":
				fields["backend_generation_complete"] = false
			case "nonstream":
				fields["stream"] = false
			case "retry":
				fields["retries"] = 1
			case "wrong_unit":
				sample.Unit = "ms/backend_output_token"
			case "missing_timing":
				sample.Valid = false
			case "nonfinite_timing":
				sample.TPOTMS = math.Inf(1)
			case "wrong_source":
				sample.Source = "gateway.visible_delivery"
			case "wrong_backend":
				fields["backend_id"] = "b"
			case "no_first_content":
				first = time.Time{}
			case "content_before_selection":
				first = selected.Add(-time.Millisecond)
			}
			s.reportDecodeGuardObservation(decision, first, sample, fields)
			if fields["decode_guard_observation_submitted"] != false {
				t.Fatalf("invalid target was submitted: %#v", fields)
			}
		})
	}
}
