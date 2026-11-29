package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The same test can run against the original source as a negative control.
// It inspects actual emitted SSE, modeled work and text, not just struct tags.
func TestMockStreamEnvelopeKeepsRoleAndPayloadSeparate(t *testing.T) {
	e := newEngine("envelope-test")
	before := e.runtimeConfig()
	req := &chatRequest{Model: "mock", Messages: []chatMessage{{Role: "user", Content: "describe a test cache"}}, Stream: true}
	rec := httptest.NewRecorder()
	stage := &requestStageLog{FirstContentElapsedMS: -1}
	e.streamResponse(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), req, 8, 9, time.Now(), stage)
	var text strings.Builder
	roles, finishes, done := 0, 0, 0
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			done++
			continue
		}
		var body struct {
			Choices []struct {
				Delta  map[string]json.RawMessage `json:"delta"`
				Finish *string                    `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &body); err != nil {
			t.Fatal(err)
		}
		for _, choice := range body.Choices {
			if raw, ok := choice.Delta["role"]; ok {
				var role string
				if err := json.Unmarshal(raw, &role); err != nil || role != "assistant" {
					t.Fatalf("explicit invalid/empty SSE role: %s", raw)
				}
				roles++
			}
			if raw, ok := choice.Delta["content"]; ok {
				var content string
				if err := json.Unmarshal(raw, &content); err != nil {
					t.Fatalf("content must be actual text, got %s", raw)
				}
				text.WriteString(content)
			}
			if choice.Finish != nil {
				if *choice.Finish != "stop" || len(choice.Delta) != 0 {
					t.Fatalf("terminal delta must be empty with stop: %s", payload)
				}
				finishes++
			}
		}
	}
	if roles != 1 || finishes != 1 || done != 1 {
		t.Fatalf("role/stop/DONE counts = %d/%d/%d", roles, finishes, done)
	}
	if want := strings.Join(e.makeOutputTokens(req, 9), ""); text.String() != want {
		t.Fatal("transport repair changed deterministic output text")
	}
	if stage.OutputWorkUnits != 9 || !reflect.DeepEqual(before, e.runtimeConfig()) {
		t.Fatal("transport repair changed modeled work or runtime timing configuration")
	}
}

func TestMockNonstreamMessageSchemaUnchanged(t *testing.T) {
	b, err := json.Marshal(chatMessage{})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["role"]; !ok {
		t.Fatal("nonstream/request role schema changed")
	}
	if _, ok := fields["content"]; !ok {
		t.Fatal("nonstream/request content schema changed")
	}
}
