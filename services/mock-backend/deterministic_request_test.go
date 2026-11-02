package main

import (
	"bytes"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTaskRequestSeedDoesNotShiftWhenOtherPromptsAreCached(t *testing.T) {
	engine, _ := newEngineWithRNGSeed("demo", 123)
	engine.deterministicRequestSeed = true
	prompt := []chatMessage{{Role: "user", Content: "same-new-input"}}
	want := engine.requestInt(prompt, "tokens", 20, 80)
	wantError := engine.requestFloat(prompt, "error")
	for index := 0; index < 100; index++ {
		other := []chatMessage{{Role: "user", Content: index}}
		engine.requestInt(other, "tokens", 20, 80)
		engine.requestInt(prompt, "queue", 0, 40000)
		engine.randFloat()
	}
	if got := engine.requestInt(prompt, "tokens", 20, 80); got != want {
		t.Fatalf("cache-skipped requests shifted work units: %d != %d", got, want)
	}
	if got := engine.requestFloat(prompt, "error"); got != wantError {
		t.Fatal("other requests shifted controlled error selection")
	}
}

func TestDefaultRequestRandomRetainsHistoricalDrawSequence(t *testing.T) {
	engine, _ := newEngineWithRNGSeed("legacy", 123)
	oracle := rand.New(rand.NewSource(123))
	for index := 0; index < 32; index++ {
		if got, want := engine.requestFloat(nil, "error"), oracle.Float64(); got != want {
			t.Fatal("legacy float changed")
		}
		if got, want := engine.requestInt(nil, "tokens", 20, 80), oracle.Intn(61)+20; got != want {
			t.Fatal("legacy integer changed")
		}
	}
}

func TestTaskUnavailableInjectionAndRequestIdentity(t *testing.T) {
	var logs lockedBuffer
	oldOutput, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(&logs)
	log.SetFlags(0)
	log.SetPrefix("")
	handled := 0
	waitForStages := func() ([]byte, bool) {
		deadline := time.Now().Add(2 * time.Second)
		for {
			logs.mu.Lock()
			raw := append([]byte(nil), logs.b.Bytes()...)
			logs.mu.Unlock()
			if bytes.Count(raw, []byte("\n")) == handled {
				return raw, true
			}
			if time.Now().After(deadline) {
				return raw, false
			}
			time.Sleep(time.Millisecond)
		}
	}
	t.Cleanup(func() {
		if _, complete := waitForStages(); !complete {
			t.Error("HTTP requests returned before their stage records were observed")
		}
		log.SetOutput(oldOutput)
		log.SetFlags(oldFlags)
		log.SetPrefix(oldPrefix)
	})
	engine, _ := newEngineWithRNGSeed("demo", 123)
	engine.deterministicRequestSeed = true
	engine.unavailableRate = 1
	body, _ := json.Marshal(chatRequest{Model: "mock", Messages: []chatMessage{{Role: "user", Content: "test"}}})
	for _, identity := range []string{"owned-request", ""} {
		request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
		if identity != "" {
			request.Header.Set("X-Request-Id", identity)
		}
		response := httptest.NewRecorder()
		engine.handleChat(response, request)
		handled++
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status %d", response.Code)
		}
		got := response.Header().Get("X-Request-Id")
		if got == "" || (identity != "" && got != identity) {
			t.Fatal("request stage correlation identity missing")
		}
	}
	if engine.rejected.Load() != 0 || engine.failed.Load() != 2 {
		t.Fatal("injected unavailable was counted as capacity rejection")
	}
	raw, complete := waitForStages()
	if !complete {
		t.Fatalf("missing request stage records: %q", raw)
	}
	for index, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var stage requestStageLog
		if err := json.Unmarshal(line, &stage); err != nil {
			t.Fatalf("stage record is not pure JSON: %v (%q)", err, line)
		}
		if stage.RequestID == "" || (index == 0 && stage.RequestID != "owned-request") || stage.Status != "injected_503" || stage.OutputWorkUnits != 0 {
			t.Fatalf("injected request stage did not reconcile: %#v", stage)
		}
	}
}
