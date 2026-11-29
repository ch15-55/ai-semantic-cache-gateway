package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

const (
	mockPDPrefill = "prefill"
	mockPDDecode  = "decode"
	mockPDBoth    = "both"
	mockPDUnified = "unified"
	// Inline short prefill on a decode node uses its own lightweight lane.
	mockPDInlineTokens = 1024
)

type mockPD struct {
	role    string
	handoff time.Duration
}

type mockPDTransfer struct {
	DoRemoteDecode  bool    `json:"do_remote_decode"`
	DoRemotePrefill bool    `json:"do_remote_prefill"`
	RemoteEngineID  string  `json:"remote_engine_id"`
	SessionID       string  `json:"kv_session_id"`
	PrefillWallMS   float64 `json:"prefill_wall_ms"`
	PrefillTokens   int     `json:"prefill_tokens"`
	InputSHA256     string  `json:"input_sha256"`
	RequestID       string  `json:"request_id,omitempty"`
}

func (p *mockPD) configure(role string, handoffMS int) error {
	switch role {
	case "", mockPDPrefill, mockPDDecode, mockPDBoth:
	default:
		return fmt.Errorf("pd-role must be empty, prefill, decode or both")
	}
	handoff, err := durationMilliseconds(strconv.Itoa(handoffMS))
	if err != nil {
		return fmt.Errorf("invalid kv-handoff-ms: %w", err)
	}
	p.role, p.handoff = role, handoff
	return nil
}

func (p mockPD) selectStage(req *chatRequest, requestID string, tokens int) (string, mockPDTransfer, error) {
	var transfer mockPDTransfer
	if p.role == "" {
		return "", transfer, nil
	}
	if len(req.KVTransfer) > 0 && json.Unmarshal(req.KVTransfer, &transfer) != nil {
		return "", transfer, fmt.Errorf("kv_transfer_params must be an object")
	}
	switch {
	case transfer.DoRemoteDecode:
		if p.role == mockPDDecode || transfer.DoRemotePrefill || req.Stream || req.MaxTokens == nil || *req.MaxTokens != 1 {
			return "", transfer, fmt.Errorf("remote decode requires a prefill node and a one-token JSON request")
		}
		return mockPDPrefill, transfer, nil
	case transfer.DoRemotePrefill:
		if p.role == mockPDPrefill || transfer.RemoteEngineID == "" || len(transfer.SessionID) < 26 ||
			transfer.PrefillWallMS < 0 || transfer.PrefillTokens != tokens ||
			transfer.InputSHA256 != pdInputDigest(req) || transfer.RequestID != "" && transfer.RequestID != requestID {
			return "", transfer, fmt.Errorf("invalid KV handoff for this decode request")
		}
		return mockPDDecode, transfer, nil
	case p.role == mockPDPrefill:
		return "", transfer, fmt.Errorf("prefill node requires a remote decode request")
	default:
		return mockPDUnified, transfer, nil
	}
}

func pdInputDigest(req *chatRequest) string {
	raw, _ := json.Marshal(req.Messages)
	sum := sha256.Sum256(append(append([]byte(req.Model), 0), raw...))
	return hex.EncodeToString(sum[:])
}

func (e *Engine) runMockPrefill(ctx context.Context, delay time.Duration, tokens int, fraction float64) bool {
	if e.physicalPD.role != "" && (!e.pd.enabled() || e.physicalPD.role == mockPDDecode && tokens < mockPDInlineTokens) {
		return waitPDStep(ctx, delay)
	}
	return e.pd.prefill(ctx, delay, tokens, fraction)
}

func (e *Engine) returnPDHandoff(w http.ResponseWriter, r *http.Request, req *chatRequest, tokens int, stage *requestStageLog) {
	transfer := mockPDTransfer{
		DoRemotePrefill: true, RemoteEngineID: e.nodeID, SessionID: rand.Text(), PrefillWallMS: stage.PrefillWallMS,
		PrefillTokens: tokens, InputSHA256: pdInputDigest(req), RequestID: r.Header.Get("X-Request-Id"),
	}
	stage.PDKVSessionID = transfer.SessionID
	stage.Status = "completed"
	stage.GenerationDoneElapsedMS = stage.PrefillEndElapsedMS
	e.completed.Add(1)
	e.setStageTimingHeader(w, tokens, stage)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"kv_transfer_params": transfer})
}
