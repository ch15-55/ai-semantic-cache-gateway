package api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/routing"
)

type stagePromptEstimator struct{}

func (stagePromptEstimator) EstimateContextTokens(string, []byte) int { return 20 }

func TestParseMockStageTimingValidityAndUnits(t *testing.T) {
	valid := "contract=mock_stage_v1;queue_ms=12.500;prefill_ms=18.250"
	q, p, ok := parseMockStageTiming(valid)
	if !ok || q != 12.5 || p != 18.25 {
		t.Fatalf("valid stage header mismatch: %v %v %v", q, p, ok)
	}
	for _, header := range []string{
		"", "contract=mock_stage_v2;queue_ms=1;prefill_ms=1",
		"contract=mock_stage_v1;queue_ms=NaN;prefill_ms=1",
		"contract=mock_stage_v1;queue_ms=-1;prefill_ms=1",
		"contract=mock_stage_v1;queue_ms=1;prefill_ms=Inf",
		"contract=mock_stage_v1;queue_ms=1;queue_ms=2;prefill_ms=1",
	} {
		if _, _, ok := parseMockStageTiming(header); ok {
			t.Errorf("accepted invalid stage header %q", header)
		}
	}
}

func TestMockStageHeaderCalibratesOnlyAfterRealHTTPCompletion(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Mock-Stage-Timing", "contract=mock_stage_v1;queue_ms=14.000;prefill_ms=40.000")
		f := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		f.Flush()
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":8,\"total_tokens\":28}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		f.Flush()
	}))
	defer upstream.Close()
	adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
	s, reg := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	s.Scheduler().Close()
	sc := routing.DefaultConfig()
	sc.Strategy = routing.StrategyServiceCurve
	sc.Queue = routing.DefaultQueueConfig()
	sc.Queue.Enabled = false
	sc.ServiceCurve.TTFTQueueMode = "observed"
	sc.ServiceCurve.MinSamples = 1
	sched, err := routing.NewScheduler(sc, reg, stagePromptEstimator{})
	if err != nil {
		t.Fatal(err)
	}
	s.sched = sched
	defer s.Scheduler().Close()
	if rec := doChat(t, s, streamChatBody); rec.Code != http.StatusOK {
		t.Fatalf("real HTTP generation failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	cells := s.Scheduler().ServiceCurveSnapshot()
	if len(cells) != 1 {
		t.Fatalf("expected the selected backend stage sample after response completion, got %#v", cells)
	}
	for key, cell := range cells {
		if cell.QueueModelSamples != 1 || cell.QueueRateMSPerPressure <= 0 || cell.PurePrefillMSPerToken <= 0 {
			t.Fatalf("valid response stages were not calibrated for subsequent requests: %s %+v", key, cell)
		}
	}
}

// This fixture crosses the real HTTPAdapter, SSE parser, handler completion
// callback, and M7 window. Its payload is Mock-owned diagnostic data, not
// llama.cpp token timing.
func TestMockDiagnosticHTTPCompletionTrainsAndChangesExplainSource(t *testing.T) {
	const output = 16
	var upstream *httptest.Server
	upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		f := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		f.Flush()
		started := time.Now()
		for i := 0; i < output; i++ {
			time.Sleep(time.Millisecond)
		}
		wallMS := float64(time.Since(started).Microseconds()) / 1000
		final := fmt.Sprintf(`{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":%d,"total_tokens":%d},"mock_diagnostic":{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":%.3f,"output_work_units":%d,"output_work_unit":"mock_output_work_unit"}}`, output, 12+output, wallMS, output)
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", final)
		f.Flush()
	}))
	defer upstream.Close()
	adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
	s, reg := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, func(c *routing.Config) {
		c.Strategy = routing.StrategyServiceCurve
		c.ServiceCurve.MinSamples = routing.DefaultServiceCurveMinSamples
	})
	defer s.Scheduler().Close()
	// Keep the same backend×class cell selected so the existing 8-sample gate
	// is reached without changing selection rules or candidate membership.
	reg.Get("b").ForceOpen()
	body := strings.Replace(streamChatBody, `"max_tokens":8`, `"max_tokens":16`, 1)
	if source := serviceCurveSourceForTest(t, s, "a", body); source == "service_cell" {
		t.Fatal("empty service window unexpectedly reports a completed-request source")
	}
	for i := 0; i < routing.DefaultServiceCurveMinSamples; i++ {
		rec := doChat(t, s, body)
		if rec.Code != http.StatusOK {
			t.Fatalf("HTTP request %d status=%d response=%s", i+1, rec.Code, rec.Body.String())
		}
		snapshot := s.Scheduler().ServiceCurveSnapshot()
		if i < routing.DefaultServiceCurveMinSamples-1 {
			for _, cell := range snapshot {
				if cell.TPOTSamples >= routing.DefaultServiceCurveMinSamples {
					t.Fatalf("window reached threshold too early: %+v", cell)
				}
			}
		}
	}
	snapshot := s.Scheduler().ServiceCurveSnapshot()
	if len(snapshot) != 1 {
		t.Fatalf("expected one backend×class window, got %#v", snapshot)
	}
	for key, cell := range snapshot {
		if !strings.HasPrefix(key, "a|") || cell.TPOTSamples != routing.DefaultServiceCurveMinSamples ||
			cell.Samples != routing.DefaultServiceCurveMinSamples || cell.PureDecodeTPOTMS <= 0 {
			t.Fatalf("Mock completion samples did not reach the intended M7 cell: %s %+v", key, cell)
		}
	}
	if source := serviceCurveSourceForTest(t, s, "a", body); source != "service_cell" {
		t.Fatalf("M7 Explain source did not switch to completed-request window: %q", source)
	}
}

func serviceCurveSourceForTest(t *testing.T, s *Server, backendID, body string) string {
	t.Helper()
	breakdowns, _, _, err := s.Scheduler().Explain("m1", []byte(body))
	if err != nil {
		t.Fatalf("M7 Explain: %v", err)
	}
	for _, row := range breakdowns {
		if row.InstanceID == backendID {
			return row.ServiceCurveSource
		}
	}
	t.Fatalf("M7 Explain did not return backend %q", backendID)
	return ""
}

func TestMockDiagnosticHTTPRejectsBadUnitsCountsAndIncompleteCompletion(t *testing.T) {
	const output = 16
	tests := []struct {
		name, diagnostic string
		usageOutput      int
		done             bool
	}{
		{name: "missing measured timing", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"output_work_units":16,"output_work_unit":"mock_output_work_unit"}`, usageOutput: output, done: true},
		{name: "wrong timing field unit", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_us":120000,"output_work_units":16,"output_work_unit":"mock_output_work_unit"}`, usageOutput: output, done: true},
		{name: "missing work unit", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":120,"output_work_units":16}`, usageOutput: output, done: true},
		{name: "wrong work unit", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":120,"output_work_units":16,"output_work_unit":"token"}`, usageOutput: output, done: true},
		{name: "usage and diagnostic count mismatch", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":120,"output_work_units":16,"output_work_unit":"mock_output_work_unit"}`, usageOutput: output - 1, done: true},
		{name: "missing terminal marker", diagnostic: `{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":120,"output_work_units":16,"output_work_unit":"mock_output_work_unit"}`, usageOutput: output, done: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				f := w.(http.Flusher)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
				f.Flush()
				time.Sleep(time.Millisecond)
				final := fmt.Sprintf(`{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":%d,"total_tokens":%d},"mock_diagnostic":%s}`, tc.usageOutput, 12+tc.usageOutput, tc.diagnostic)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", final)
				if tc.done {
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
				}
				f.Flush()
			}))
			defer upstream.Close()
			adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
			s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			defer s.Scheduler().Close()
			body := strings.Replace(streamChatBody, `"max_tokens":8`, `"max_tokens":16`, 1)
			rec := doChat(t, s, body)
			if rec.Code != http.StatusOK {
				t.Fatalf("HTTP status=%d response=%s", rec.Code, rec.Body.String())
			}
			for key, cell := range s.Scheduler().ServiceCurveSnapshot() {
				if cell.TPOTSamples != 0 || cell.PureDecodeTPOTMS != 0 {
					t.Fatalf("invalid/incomplete Mock response entered TPOT training window %s: %+v", key, cell)
				}
			}
		})
	}
}

func TestLlamaHTTPRejectsUsageCountMismatch(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		_, _ = io.WriteString(w, `data: {"usage":{"prompt_tokens":12,"completion_tokens":15,"total_tokens":27}}`+"\n\n")
		_, _ = io.WriteString(w, `data: {"timings":{"predicted_n":16,"predicted_ms":120,"predicted_per_token_ms":8}}`+"\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()
	adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
	s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	defer s.Scheduler().Close()
	body := strings.Replace(streamChatBody, `"max_tokens":8`, `"max_tokens":16`, 1)
	rec := doChat(t, s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP status=%d response=%s", rec.Code, rec.Body.String())
	}
	for key, cell := range s.Scheduler().ServiceCurveSnapshot() {
		if cell.TPOTSamples != 0 || cell.PureDecodeTPOTMS != 0 {
			t.Fatalf("llama usage/timing count mismatch entered TPOT window %s: %+v", key, cell)
		}
	}
}

func TestMockDiagnosticHTTPCacheReplayAndMergeWaiterDoNotTrain(t *testing.T) {
	for _, mode := range []string{"replay", "merge"} {
		t.Run(mode, func(t *testing.T) {
			release := make(chan struct{})
			started := make(chan struct{}, 2)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				f := w.(http.Flusher)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
				f.Flush()
				started <- struct{}{}
				if mode == "merge" {
					<-release
				}
				const output = 8
				final := `{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":8,"total_tokens":20},"mock_diagnostic":{"contract":"mock_decode_v1","generation_complete":true,"decode_wall_ms":16,"output_work_units":8,"output_work_unit":"mock_output_work_unit"}}`
				_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", final)
				f.Flush()
			}))
			defer upstream.Close()
			adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
			s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			defer s.Scheduler().Close()
			s.EnableCache(mustTestCache(t))
			s.cfg.Load().Cache.Singleflight.DeliveryMode = "complete_replay"
			body := strings.Replace(streamChatBody, `"max_tokens":8`, `"max_tokens":8`, 1)
			if mode == "replay" {
				miss := doChat(t, s, body)
				if miss.Code != http.StatusOK {
					t.Fatalf("leader request status=%d body=%s", miss.Code, miss.Body.String())
				}
				wait := 0
				for _, cell := range s.Scheduler().ServiceCurveSnapshot() {
					wait += cell.TPOTSamples
				}
				hit := doChat(t, s, body)
				if hit.Code != http.StatusOK || wait != 1 {
					t.Fatalf("replay status=%d initial trained=%d", hit.Code, wait)
				}
				for key, cell := range s.Scheduler().ServiceCurveSnapshot() {
					if cell.TPOTSamples != 1 {
						t.Fatalf("cache replay added a sample %s: %+v", key, cell)
					}
				}
				return
			}

			leader := newSynchronizedFlushWriter()
			leaderDone := make(chan struct{})
			go func() {
				defer close(leaderDone)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer sk-test")
				s.handleChatCompletions(leader, req)
			}()
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("leader never reached HTTP backend")
			}
			awaitFlush(t, leader)
			waiter := newSynchronizedFlushWriter()
			waiterDone := make(chan struct{})
			go func() {
				defer close(waiterDone)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer sk-test")
				s.handleChatCompletions(waiter, req)
			}()
			select {
			case <-waiterDone:
				t.Fatal("merge waiter completed before the held leader")
			case <-time.After(25 * time.Millisecond):
			}
			close(release)
			select {
			case <-leaderDone:
			case <-time.After(3 * time.Second):
				t.Fatal("leader did not finish")
			}
			select {
			case <-waiterDone:
			case <-time.After(3 * time.Second):
				t.Fatal("merge waiter did not finish")
			}
			for key, cell := range s.Scheduler().ServiceCurveSnapshot() {
				if cell.TPOTSamples != 1 {
					t.Fatalf("merge waiter added a sample %s: %+v", key, cell)
				}
			}
		})
	}
}

func TestMockDiagnosticHTTPCancelDoesNotTrain(t *testing.T) {
	started := make(chan struct{}, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		f := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		f.Flush()
		started <- struct{}{}
		<-r.Context().Done()
	}))
	defer upstream.Close()
	adapter := &redirectedHTTPAdapter{base: upstream.URL, a: backend.NewHTTPAdapter()}
	s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	defer s.Scheduler().Close()
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(streamChatBody)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.handleChatCompletions(httptest.NewRecorder(), req)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("request did not reach HTTP backend")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled request did not finish")
	}
	if len(s.Scheduler().ServiceCurveSnapshot()) != 0 {
		t.Fatalf("canceled request entered training window: %+v", s.Scheduler().ServiceCurveSnapshot())
	}
}

var _ backend.Adapter = (*redirectedHTTPAdapter)(nil)
