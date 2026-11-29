package api

import (
	"bytes"
	"encoding/json"
	"strings"

	"maas-smart-gateway/internal/cache"
)

func isSSEDoneLine(line []byte) bool {
	line = bytes.TrimSpace(line)
	return bytes.HasPrefix(line, []byte("data:")) && bytes.Equal(bytes.TrimSpace(line[len("data:"):]), []byte("[DONE]"))
}

// cacheStreamObject rejects ambiguity before normalization can erase it.
// sseJSONField also rejects duplicate, escaped and case-aliased field names.
func cacheStreamObject(raw []byte, allowed ...string) (map[string]json.RawMessage, bool) {
	var object map[string]json.RawMessage
	if json.Unmarshal(raw, &object) != nil || object == nil {
		return nil, false
	}
	for key := range object {
		known := false
		for _, name := range allowed {
			if key == name {
				known = true
				break
			}
		}
		if !known {
			return nil, false
		}
		if _, ok := sseJSONField(raw, []byte(key)); !ok {
			return nil, false
		}
	}
	return object, true
}

func cacheStreamMetadataIsNull(object map[string]json.RawMessage, fields ...string) bool {
	for _, field := range fields {
		if value, exists := object[field]; exists && !bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return false
		}
	}
	return true
}

// cacheStreamEnvelope proves the original SSE is one completed ordinary text
// choice. A synthesized finish_reason must never serve as completion evidence.
// It runs only during bounded cache extraction, after forwarding the source.
func cacheStreamEnvelope(raw []byte, allowLength bool) [][]byte {
	return cacheStreamEnvelopeFor(raw, allowLength, false)
}

func cacheStreamEnvelopeFor(raw []byte, allowLength, toolCompletion bool, allowReasoning ...bool) [][]byte {
	var data []string
	var payloads [][]byte
	finished, done, content, toolCalls := false, false, false, false
	id, model := "", ""
	consume := func() bool {
		if len(data) == 0 {
			return true
		}
		payload := []byte(strings.Join(data, "\n"))
		data = nil
		if bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
			if done || !finished {
				return false
			}
			done = true
			return true
		}
		if done {
			return false
		}
		chunk, ok := cacheStreamObject(payload, "id", "object", "created", "model", "choices", "usage", "system_fingerprint", "service_tier",
			"timings", "mock_diagnostic", "prompt_text", "prompt_token_ids", "kv_transfer_params", "prompt_logprobs", "metadata", "error")
		if !ok || !cacheStreamMetadataIsNull(chunk, "prompt_text", "prompt_token_ids") || !cache.EmptyCompletionField(chunk["error"]) {
			return false
		}
		payloads = append(payloads, payload)
		for key, prior := range map[string]*string{"id": &id, "model": &model} {
			if value, exists := chunk[key]; exists {
				var next string
				if json.Unmarshal(value, &next) != nil || *prior != "" && next != *prior {
					return false
				}
				*prior = next
			}
		}
		if value, exists := chunk["object"]; exists {
			var object string
			if json.Unmarshal(value, &object) != nil || object != "chat.completion.chunk" && object != "chat.completion" {
				return false
			}
		}
		var choices []json.RawMessage
		if json.Unmarshal(chunk["choices"], &choices) != nil || choices == nil || len(choices) > 1 {
			return false
		}
		if len(choices) == 0 {
			return true
		} // usage-only terminal metadata
		if finished {
			return false
		}
		choice, ok := cacheStreamObject(choices[0], "index", "delta", "message", "finish_reason", "logprobs", "stop_reason", "matched_stop", "token_ids")
		if !ok || !cacheStreamChoiceMetadata(choice) ||
			string(bytes.TrimSpace(choice["index"])) != "0" {
			return false
		}
		messages := 0
		for _, key := range []string{"delta", "message"} {
			value, exists := choice[key]
			if !exists {
				continue
			}
			message, ok := cacheStreamObject(value, "role", "content", "reasoning_content", "reasoning", "tool_calls", "function_call", "refusal", "audio")
			if !ok {
				return false
			}
			if toolCompletion && !cache.EmptyCompletionField(message["tool_calls"]) {
				if key != "delta" {
					return false
				}
				delete(message, "tool_calls")
				toolCalls = true
			}
			if !cache.ReplayableCompletionMessage(message, len(allowReasoning) > 0 && allowReasoning[0]) {
				return false
			}
			messages++
			if role, exists := message["role"]; exists && !bytes.Equal(bytes.TrimSpace(role), []byte("null")) {
				var text string
				if json.Unmarshal(role, &text) != nil || text != "assistant" {
					return false
				}
			}
			if value, exists := message["content"]; exists && !bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				var text string
				if json.Unmarshal(value, &text) != nil {
					return false
				}
				content = content || strings.TrimSpace(text) != ""
			}
		}
		if messages > 1 {
			return false
		}
		if value, exists := choice["finish_reason"]; exists && !bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			var reason string
			if json.Unmarshal(value, &reason) != nil ||
				toolCompletion && reason != "tool_calls" ||
				!toolCompletion && !(reason == "stop" || allowLength && reason == "length") {
				return false
			}
			finished = true
		}
		return messages == 1 || finished
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			if !consume() {
				return nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "data":
			data = append(data, value)
		case "event":
			if value != "" && value != "message" {
				return nil
			}
		case "id", "retry":
		default:
			return nil
		}
	}
	if len(data) != 0 || !finished || !done || !(toolCompletion && toolCalls || !toolCompletion && content) {
		return nil
	}
	return payloads
}

// These fields are validated as metadata and discarded by stream extraction.
func cacheStreamChoiceMetadata(choice map[string]json.RawMessage) bool {
	stop := bytes.TrimSpace(choice["stop_reason"])
	if len(stop) > 0 && !bytes.Equal(stop, []byte("null")) &&
		stop[0] != '"' && stop[0] != '-' && (stop[0] < '0' || stop[0] > '9') {
		return false
	}
	tokens := bytes.TrimSpace(choice["token_ids"])
	return len(tokens) == 0 || bytes.Equal(tokens, []byte("null")) || tokens[0] == '['
}
