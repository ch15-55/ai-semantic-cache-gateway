package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// The HTTP surface is deliberately limited to synthetic text work. A supplied
// mock_input_units value is a simulator input, never a tokenizer measurement.
type httpChatRequest struct {
	Model          string        `json:"model"`
	Messages       []httpMessage `json:"messages"`
	MaxTokens      *int          `json:"max_tokens"`
	Stream         bool          `json:"stream"`
	MockInputUnits *int          `json:"mock_input_units"`
}

type httpMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func handler(c *Cluster, replicaID string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		writeHTTPJSON(w, http.StatusOK, map[string]any{"status": "ok", "replica_id": replicaID,
			"calibration_status": c.profile.CalibrationStatus, "simulated": true})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, c.Metrics(replicaID))
	})
	mux.HandleFunc("/admin/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		writeHTTPJSON(w, http.StatusOK, c.Snapshot(replicaID))
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			methodError(w)
			return
		}
		serveChat(c, replicaID, w, r)
	})
	return mux
}

func methodError(w http.ResponseWriter) {
	writeHTTPJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": map[string]any{
		"type": "mock_error", "message": "method not allowed"}})
}

func writeHTTPJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func mockHTTPError(c *Cluster, w http.ResponseWriter, status int, message string) {
	writeHTTPJSON(w, status, map[string]any{"error": map[string]any{"type": "mock_error", "message": message},
		"mock_simulation": map[string]any{"calibration_status": c.profile.CalibrationStatus, "output_unit": "mock_output_work_unit"}})
}

func serveChat(c *Cluster, replicaID string, w http.ResponseWriter, r *http.Request) {
	var req httpChatRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := decoder.Decode(&req); err != nil {
		mockHTTPError(c, w, http.StatusBadRequest, "invalid or oversized text request")
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		mockHTTPError(c, w, http.StatusBadRequest, "expected one JSON request")
		return
	}
	if req.Model != c.profile.Model.ID || len(req.Messages) == 0 || req.MaxTokens == nil || *req.MaxTokens <= 0 {
		mockHTTPError(c, w, http.StatusBadRequest, "model, messages and positive max_tokens are required")
		return
	}
	inputUnits := 0
	inputBasis := "legacy approximate text estimator; not tokenizer tokens"
	if req.MockInputUnits != nil {
		if *req.MockInputUnits <= 0 {
			mockHTTPError(c, w, http.StatusBadRequest, "mock_input_units must be positive")
			return
		}
		inputUnits = *req.MockInputUnits
		inputBasis = "explicit mock_input_units; not tokenizer tokens"
	} else {
		// Match the historical M13 estimator for the text-only surface. The old
		// estimator counts each rune equally and charges four wrapper units.
		for _, message := range req.Messages {
			inputUnits += utf8.RuneCountInString(message.Content) + 4
		}
		inputUnits = inputUnits/2 + 1
	}
	var replica *ReplicaProfile
	for i := range c.profile.Replicas {
		if c.profile.Replicas[i].ID == replicaID {
			replica = &c.profile.Replicas[i]
			break
		}
	}
	if replica == nil {
		mockHTTPError(c, w, http.StatusServiceUnavailable, "replica unavailable")
		return
	}
	if inputUnits > replica.MaxContextUnits || *req.MaxTokens > replica.MaxContextUnits-inputUnits {
		mockHTTPError(c, w, http.StatusRequestEntityTooLarge, "input plus requested output exceeds max_context_units")
		return
	}
	flusher, canFlush := w.(http.Flusher)
	if req.Stream && !canFlush {
		mockHTTPError(c, w, http.StatusInternalServerError, "streaming unavailable")
		return
	}
	id := r.Header.Get("X-Request-Id")
	if id == "" {
		var identity [16]byte
		if _, err := rand.Read(identity[:]); err != nil {
			mockHTTPError(c, w, http.StatusInternalServerError, "request identity unavailable")
			return
		}
		id = hex.EncodeToString(identity[:])
	}
	request, err := c.Submit(replicaID, id, inputUnits, *req.MaxTokens)
	if err != nil {
		status := http.StatusServiceUnavailable
		if typed, ok := err.(interface{ HTTPStatus() int }); ok {
			status = typed.HTTPStatus()
		}
		mockHTTPError(c, w, status, err.Error())
		return
	}
	defer c.Cancel(request)
	w.Header().Set("X-Request-Id", id)
	w.Header().Set("X-Mock-Node", replicaID)
	w.Header().Set("X-Mock-Calibration-Status", c.profile.CalibrationStatus)
	simulation := map[string]any{"calibration_status": c.profile.CalibrationStatus,
		"output_unit": "mock_output_work_unit", "input_basis": inputBasis}
	responseID := "chatcmpl-mock-" + replicaID + "-" + id
	created := time.Now().Unix()
	chunk := func(choices []any, usage any) map[string]any {
		value := map[string]any{"id": responseID, "object": "chat.completion.chunk", "created": created,
			"model": req.Model, "choices": choices, "mock_simulation": simulation}
		if usage != nil {
			value["usage"] = usage
		}
		return value
	}
	send := func(value any) bool {
		data, err := json.Marshal(value)
		if err != nil {
			return false
		}
		if _, err = fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		if !send(chunk([]any{map[string]any{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil}}, nil)) {
			return
		}
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case _, open := <-request.Events:
			if open {
				if req.Stream && !send(chunk([]any{map[string]any{"index": 0, "delta": map[string]any{"content": "x"}, "finish_reason": nil}}, nil)) {
					return
				}
				continue
			}
			generated, terminalErr := c.Result(request)
			if terminalErr != nil {
				if req.Stream {
					_ = send(map[string]any{"error": map[string]any{"type": "mock_error", "message": terminalErr.Error()}, "mock_simulation": simulation})
				} else {
					mockHTTPError(c, w, http.StatusServiceUnavailable, terminalErr.Error())
				}
				return
			}
			usage := map[string]any{"prompt_tokens": inputUnits, "completion_tokens": generated, "total_tokens": inputUnits + generated}
			if req.Stream {
				if !send(chunk([]any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}}, nil)) {
					return
				}
				if !send(chunk([]any{}, usage)) {
					return
				}
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			} else {
				writeHTTPJSON(w, http.StatusOK, map[string]any{"id": responseID, "object": "chat.completion", "created": created,
					"model": req.Model, "choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": strings.Repeat("x", generated)}, "finish_reason": "stop"}},
					"usage": usage, "mock_simulation": simulation})
			}
			return
		}
	}
}
