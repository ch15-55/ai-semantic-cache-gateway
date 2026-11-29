package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
)

func TestRequestExecutionStagedPlanPopulation(t *testing.T) {
	for _, verdict := range []cache.SemanticStage1Verdict{cache.SemanticStage1DefiniteMiss, cache.SemanticStage1Escalate, "unrecognized"} {
		t.Run(string(verdict), func(t *testing.T) {
			e := &requestExecution{done: make(chan struct{})}
			progress := make(chan cache.SemanticStage1Decision)
			result := make(chan bool, 1)
			go func() {
				got, ready := e.awaitStagedDispatch(context.Background(), progress)
				want := string(verdict)
				if verdict == "unrecognized" {
					want = "unknown"
				}
				result <- ready && got == want
			}()
			progress <- cache.SemanticStage1Decision{Verdict: verdict}
			select {
			case <-result:
				t.Fatal("staged dispatch released before lookup completed")
			default:
			}
			close(e.done)
			if !<-result {
				t.Fatal("staged dispatch lost the plan after lookup completed")
			}
		})
	}
}

func TestRequestExecutionStagedCandidateWaitAndCancellation(t *testing.T) {
	for _, terminal := range []string{"lookup_done", "client_canceled"} {
		t.Run(terminal, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			e := &requestExecution{done: make(chan struct{})}
			progress := make(chan cache.SemanticStage1Decision)
			got := make(chan bool, 1)
			go func() { _, ready := e.awaitStagedDispatch(parent, progress); got <- ready }()
			progress <- cache.SemanticStage1Decision{Verdict: cache.SemanticStage1Candidates}
			e.mu.Lock() // Waiting for M8 must not hold the selection mutex.
			select {
			case <-got:
				t.Fatal("candidate dispatched before lookup ended")
			default:
			}
			if terminal == "lookup_done" {
				close(e.done)
			} else {
				cancel()
			}
			select {
			case ready := <-got:
				if ready != (terminal == "lookup_done") {
					t.Fatalf("terminal readiness=%t", ready)
				}
			case <-time.After(time.Second):
				t.Fatal("terminal did not unblock staged wait")
			}
			e.mu.Unlock()
		})
	}
}

func TestRequestExecutionStagedEarlyCompletionWithoutPlan(t *testing.T) {
	e := &requestExecution{done: make(chan struct{})}
	close(e.done)
	verdict, ready := e.awaitStagedDispatch(context.Background(), nil)
	if !ready || verdict != "lookup_complete" {
		t.Fatalf("early completion lost: %q %t", verdict, ready)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if verdict, ready := e.awaitStagedDispatch(ctx, nil); ready || verdict != "client_canceled" {
		t.Fatalf("already canceled parent lost precedence: %q %t", verdict, ready)
	}
}

func stagedRow(t *testing.T, output *bytes.Buffer) map[string]any {
	t.Helper()
	var row map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &row); err != nil {
		t.Fatalf("access row: %v: %s", err, output)
	}
	if row["request_execution_core"] != "staged" || row["request_execution_lookup_joined"] != true {
		t.Fatalf("staged core did not join real lookup: %v", row)
	}
	return row
}

// Public StoreSemantic/RunSemantic prepare a real local candidate. The HTTP
// fixture keeps the subsequent real vector query behind an explicit barrier.
func stagedCandidateFixture(t *testing.T, a *overlapTestAdapter, hit bool, configure ...func(*cache.Options)) (*Server, chan struct{}, chan struct{}, *bytes.Buffer) {
	t.Helper()
	stage1Enabled := true
	s, lookup, release, output := overlapFixture(t, a, false, hit, func(opts *cache.Options) {
		opts.Semantic.Stage1.Enabled = nil
		for _, configureOptions := range configure {
			configureOptions(opts)
		}
		if enabled := opts.Semantic.Stage1.Enabled; enabled != nil {
			stage1Enabled = *enabled
		}
	})
	s.cfg.Load().Cache.L3.ExecutionCore = "staged"
	s.phaseStats = newPhaseStats(32, 0.1)
	body := []byte(fmt.Sprintf(`{"model":"m1","messages":[{"role":"user","content":%q}],"stream":true,"temperature":0,"max_tokens":64}`, overlapQuestion))
	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	model := s.cfg.Load().Models[0]
	exact, err := s.buildLookup("m1", &model, body, req, r)
	if err != nil {
		t.Fatal(err)
	}
	in := cache.SemanticInputFromKeyInput(exact.Input)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.cache.RunSemantic(ctx) }()
	t.Cleanup(func() { cancel(); overlapSignal(t, done); forgetNormalizedMessages(body) })
	s.cache.StoreSemantic(in, []byte(`{"choices":[{"message":{"role":"assistant","content":"cached"}}]}`), "application/json")
	deadline := time.Now().Add(2 * time.Second)
	for stats := s.cache.Stats().Semantic; stats.Stores == 0 || (stage1Enabled && (!stats.Index.Ready || stats.Index.Entries == 0)); stats = s.cache.Stats().Semantic {
		if time.Now().After(deadline) {
			t.Fatalf("public profile did not finish: %+v", s.cache.Stats().Semantic)
		}
		time.Sleep(time.Millisecond)
	}
	return s, lookup, release, output
}

func TestRequestExecutionStagedHandlerCandidateHitNeverDispatches(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, true)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapWork(t, s, 0)
	if a.calls.Load() != 0 {
		t.Fatal("possible HIT crossed adapter boundary before lookup conclusion")
	}
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 0 || row["semantic_overlap_do_calls"] != float64(0) || row["request_execution_stage1_verdict"] != "candidates" {
		t.Fatalf("staged HIT mismatch: calls=%d code=%d row=%v body=%s", a.calls.Load(), w.Code, row, w.Body)
	}
	for _, field := range []string{"semantic_overlap_do_start_elapsed_ns", "semantic_overlap_do_return_elapsed_ns", "semantic_overlap_response_close_elapsed_ns", "semantic_overlap_returned_status", "gateway_dispatch_started_elapsed_ms"} {
		if _, exists := row[field]; exists {
			t.Fatalf("zero Do created %s", field)
		}
	}
	observation, ok := row["gateway_observation"].(map[string]any)
	attempts, _ := observation["attempts"].([]any)
	if !ok || len(attempts) != 0 {
		t.Fatalf("zero Do created an empty dispatch attempt: %v", observation)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedHandlerCandidateFailureAndTimeout(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprint(timeout), func(t *testing.T) {
			a := &overlapTestAdapter{started: make(chan struct{})}
			s, lookup, release, output := stagedCandidateFixture(t, a, true, func(opts *cache.Options) {
				if !timeout {
					opts.Semantic.Reranker.Model = "fixture-reranker-error"
				}
			})
			if timeout {
				// Leave enough time for instrumented embedding work to reach the
				// vector barrier. The fixture tests cancellation at that barrier,
				// not a 10 ms wall-clock performance requirement.
				s.cfg.Load().Cache.L3.QueryBudgetMS = 500
			}
			w, done := overlapRequest(s, context.Background())
			overlapSignal(t, lookup)
			if !timeout {
				close(release)
			}
			overlapSignal(t, done)
			if timeout {
				close(release)
			}
			row := stagedRow(t, output)
			if a.calls.Load() != 1 || w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || row["semantic_failure_open"] != true || (timeout && row["semantic_timeout"] != true) {
				t.Fatalf("candidate failure did not fail open: timeout=%t calls=%d failure=%v timeoutField=%v reason=%v", timeout, a.calls.Load(), row["semantic_failure_open"], row["semantic_timeout"], row["semantic_reason"])
			}
			overlapWork(t, s, 0)
		})
	}
}

func TestRequestExecutionStagedHandlerCandidateMissDispatchesOnce(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, false)
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	overlapWork(t, s, 0)
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "upstream") || a.calls.Load() != 1 || row["request_execution_stage1_verdict"] != "candidates" {
		t.Fatalf("candidate MISS did not use one upstream: calls=%d row=%v", a.calls.Load(), row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedHandlerCandidateClientCancel(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	s, lookup, release, output := stagedCandidateFixture(t, a, true)
	ctx, cancel := context.WithCancel(context.Background())
	_, done := overlapRequest(s, ctx)
	overlapSignal(t, lookup)
	cancel()
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if a.calls.Load() != 0 || row["status"] != float64(statusClientClosedRequest) {
		t.Fatalf("candidate cancel dispatched or misclassified: calls=%d row=%v", a.calls.Load(), row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedHandlerEscalateHitNeverDispatches(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{})}
	stage1 := false
	s, lookup, release, output := stagedCandidateFixture(t, a, true, func(opts *cache.Options) {
		opts.Semantic.Stage1.Enabled = &stage1
	})
	w, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	if a.calls.Load() != 0 {
		t.Fatal("escalated lookup dispatched before it concluded")
	}
	close(release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "cached") || a.calls.Load() != 0 || row["semantic_overlap_do_calls"] != float64(0) || row["request_execution_stage1_verdict"] != "escalate" {
		t.Fatalf("escalated HIT dispatched: calls=%d code=%d row=%v", a.calls.Load(), w.Code, row)
	}
}

func TestRequestExecutionStagedHandlerEscalateRetainsCloseBoundary(t *testing.T) {
	drain := &overlapDrain{entered: make(chan struct{}), release: make(chan struct{})}
	a := &overlapTestAdapter{started: make(chan struct{}), stream: drain}
	s, lookup, release, output := overlapFixture(t, a, false, false)
	s.cfg.Load().Cache.L3.ExecutionCore = "staged"
	_, done := overlapRequest(s, context.Background())
	overlapSignal(t, lookup)
	close(release)
	overlapSignal(t, a.started)
	overlapSignal(t, drain.entered)
	overlapWork(t, s, 1)
	close(drain.release)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if a.calls.Load() != 1 || !drain.closed.Load() || row["request_execution_stage1_verdict"] != "escalate" {
		t.Fatalf("escalate lost original response ownership: %v", row)
	}
	overlapWork(t, s, 0)
}

func TestRequestExecutionStagedHandlerEscalateStreamError(t *testing.T) {
	a := &overlapTestAdapter{started: make(chan struct{}), stream: io.NopCloser(strings.NewReader("data: {\"error\":{\"message\":\"fixture\"}}\n\n"))}
	s, _, release, output := overlapFixture(t, a, false, false)
	s.cfg.Load().Cache.L3.ExecutionCore = "staged"
	_, done := overlapRequest(s, context.Background())
	close(release)
	overlapSignal(t, a.started)
	overlapSignal(t, done)
	row := stagedRow(t, output)
	if a.calls.Load() != 1 || row["terminal"] == "sse_done" {
		t.Fatalf("stream error was replaced by successful completion: %v", row)
	}
	overlapWork(t, s, 0)
}
