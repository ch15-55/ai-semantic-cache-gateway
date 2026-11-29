// 模块边界声明
// 职责 按 SSE 事件和逻辑输出轨道脱敏，生成合法的增量帧。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"

	"maas-smart-gateway/internal/backend"
)

const maxPIITracks = 128

var errPIIFrame = errors.New("invalid upstream event in PII redaction")

type piiTrackKey struct {
	choice, tool int
	field        string
}

type piiSSE struct {
	p        *piiRedactor
	data     sseDataLines
	tracks   map[piiTrackKey]*piiWindow
	order    []piiTrackKey
	envelope map[string]any
	emit     func([]byte) error
}

func newPIISSE(p *piiRedactor, emit func([]byte) error) *piiSSE {
	return &piiSSE{p: p, tracks: make(map[piiTrackKey]*piiWindow), emit: emit}
}

func (s *piiSSE) line(line []byte) error {
	payload, err := s.data.line(bytes.TrimRight(line, "\r\n"), 1<<20)
	if err != nil {
		return errPIIFrame
	}
	if len(payload) == 0 {
		if bytes.HasPrefix(line, []byte(":")) {
			return s.emit([]byte(": keepalive\n\n"))
		}
		return nil
	}
	if bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
		if err := s.flushChoice(-1); err != nil {
			return err
		}
		return s.emit([]byte("data: [DONE]\n\n"))
	}
	event, ok := piiJSONObject(payload)
	if !ok {
		return errPIIFrame
	}
	if value, ok := event["error"]; ok {
		if err := s.flushChoice(-1); err != nil {
			return err
		}
		event["error"] = s.p.scrubValue(value)
	}
	s.envelope = piiEnvelope(event)
	choices, _ := event["choices"].([]any)
	for i, raw := range choices {
		choice, ok := raw.(map[string]any)
		if !ok {
			return errPIIFrame
		}
		index := piiIndex(choice["index"], i)
		final := choice["finish_reason"] != nil
		if delta, ok := choice["delta"].(map[string]any); ok {
			if err := s.delta(delta, index, final); err != nil {
				return err
			}
		}
		if message, ok := choice["message"].(map[string]any); ok {
			s.p.scrubMessage(message)
		}
		if final {
			if err := s.flushChoice(index); err != nil {
				return err
			}
		}
	}
	return s.event(event)
}

func (s *piiSSE) delta(delta map[string]any, choice int, final bool) error {
	for _, field := range piiTextFields {
		if err := s.value(delta, piiTrackKey{choice: choice, tool: -1, field: field}, field, final); err != nil {
			return err
		}
	}
	if call, ok := delta["function_call"].(map[string]any); ok {
		if err := s.value(call, piiTrackKey{choice: choice, tool: -1, field: "function_call"}, "arguments", final); err != nil {
			return err
		}
	}
	calls, _ := delta["tool_calls"].([]any)
	for i, raw := range calls {
		call, _ := raw.(map[string]any)
		if function, ok := call["function"].(map[string]any); ok {
			key := piiTrackKey{choice: choice, tool: piiIndex(call["index"], i), field: "tool_calls"}
			if err := s.value(function, key, "arguments", final); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *piiSSE) value(obj map[string]any, key piiTrackKey, field string, final bool) error {
	value, exists := obj[field]
	if !exists {
		return nil
	}
	part, ok := value.(string)
	if !ok {
		obj[field] = s.p.scrubValue(value)
		return nil
	}
	window, exists := s.tracks[key]
	if !exists {
		if len(s.tracks) >= maxPIITracks {
			return errPIIFrame
		}
		window = s.p.window()
		s.tracks[key] = window
		s.order = append(s.order, key)
	}
	obj[field] = window.push(part, final)
	return nil
}

func (s *piiSSE) flushChoice(choice int) error {
	remaining := s.order[:0]
	for _, key := range s.order {
		if choice >= 0 && key.choice != choice {
			remaining = append(remaining, key)
			continue
		}
		text := s.tracks[key].push("", true)
		delete(s.tracks, key)
		if text == "" {
			continue
		}
		delta := map[string]any{key.field: text}
		args := map[string]any{"arguments": text}
		switch key.field {
		case "tool_calls":
			delta[key.field] = []any{map[string]any{"index": key.tool, "function": args}}
		case "function_call":
			delta[key.field] = args
		}
		event := piiEnvelope(s.envelope)
		event["choices"] = []any{map[string]any{"index": key.choice, "delta": delta, "finish_reason": nil}}
		if err := s.event(event); err != nil {
			return err
		}
	}
	s.order = remaining
	return nil
}

func (s *piiSSE) event(event map[string]any) error {
	body, err := json.Marshal(event)
	if err != nil {
		return errPIIFrame
	}
	return s.emit(backend.FormatSSE(body))
}

func piiEnvelope(event map[string]any) map[string]any {
	out := map[string]any{"object": "chat.completion.chunk"}
	for _, key := range []string{"id", "object", "created", "model", "system_fingerprint"} {
		if value, ok := event[key]; ok {
			out[key] = value
		}
	}
	return out
}

func piiIndex(v any, fallback int) int {
	if n, ok := v.(json.Number); ok {
		if i, err := strconv.Atoi(string(n)); err == nil && i >= 0 {
			return i
		}
	}
	return fallback
}
