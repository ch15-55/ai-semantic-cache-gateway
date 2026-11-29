package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPDInterferenceBoundAndDisabledDefault(t *testing.T) {
	var pd pdInterference
	pd.pendingPrefill.Store(pdReferenceTokens)
	base := 2 * time.Millisecond
	if pd.stepDelay(base) != base {
		t.Fatal("default Mock has decode interference")
	}
	if err := pd.configure(0.5, 2); err != nil {
		t.Fatal(err)
	}
	if got := pd.stepDelay(base); got != 3*time.Millisecond {
		t.Fatalf("one unit of prefill: delay %v", got)
	}
	pd.pendingPrefill.Store(4 * pdReferenceTokens)
	if got := pd.stepDelay(base); got != 4*time.Millisecond {
		t.Fatalf("cap: delay %v", got)
	}
	for _, invalid := range [][2]float64{{-1, 2}, {math.NaN(), 2}, {1, 0.9}, {1, math.Inf(1)}} {
		if err := pd.configure(invalid[0], invalid[1]); err == nil {
			t.Fatalf("accepted invalid settings %v", invalid)
		}
	}
}

func TestPDInterferenceDisappearsAtPrefillCancellation(t *testing.T) {
	var pd pdInterference
	if err := pd.configure(1, 3); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan bool, 1)
	go func() { done <- pd.prefill(ctx, time.Minute, 2*pdReferenceTokens, 0.5) }()
	deadline := time.Now().Add(time.Second)
	for pd.pendingPrefill.Load() == 0 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := pd.stepDelay(time.Millisecond); got != 2*time.Millisecond {
		t.Errorf("active prefill: delay %v", got)
	}
	cancel()
	if <-done || pd.pendingPrefill.Load() != 0 || pd.stepDelay(time.Millisecond) != time.Millisecond {
		t.Fatal("canceled prefill left interference behind")
	}
}

func TestPDInterferenceWallTPOTMatchesStreamDiagnostic(t *testing.T) {
	e := newEngine("pd-test")
	e.tpot = 500 * time.Microsecond
	e.diagnosticTimings = true
	if err := e.pd.configure(1, 2); err != nil {
		t.Fatal(err)
	}
	e.pd.pendingPrefill.Store(pdReferenceTokens)
	req := &chatRequest{Model: "mock", Messages: []chatMessage{{Role: "user", Content: "test"}}, Stream: true}
	rec := httptest.NewRecorder()
	stage := &requestStageLog{FirstContentElapsedMS: -1}
	e.streamResponse(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), req, 8, 16, time.Now(), stage)
	if stage.Status != "completed" || stage.OutputWorkUnits != 16 || stage.PDInterferenceSteps != 16 ||
		stage.PDInterferenceExtraMS != 8 || stage.DecodeWallTPOTMS != stage.DecodeWallMS/16 || stage.DecodeWallTPOTMS < 1 {
		t.Fatalf("invalid measured stage: %+v", stage)
	}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.Contains(line, `"mock_diagnostic"`) {
			continue
		}
		var out chatResponse
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &out); err != nil {
			t.Fatal(err)
		}
		if diag := out.MockDiagnostic; diag == nil || diag.DecodeWallTPOTMS != stage.DecodeWallTPOTMS || diag.OutputWorkUnits != 16 {
			t.Fatalf("diagnostic differs from stage: %+v", diag)
		}
		return
	}
	t.Fatal("missing Mock diagnostic")
}
