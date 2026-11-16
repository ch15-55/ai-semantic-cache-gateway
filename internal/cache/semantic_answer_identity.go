package cache

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

// semanticAnswerIdentity removes only transport metadata from a recognized
// complete chat response. RawMessage preserves all answer numbers and strings;
// unsupported responses retain their original byte identity in semanticMargin.
func semanticAnswerIdentity(value []byte) ([]byte, bool) {
	if !utf8.Valid(value) || !json.Valid(value) {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.UseNumber()
	if !semanticUniqueJSONValue(decoder) {
		return nil, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, false
	}
	var response map[string]json.RawMessage
	if json.Unmarshal(value, &response) != nil || response == nil {
		return nil, false
	}
	for key := range response {
		switch key {
		case "id", "object", "created", "model", "choices", "usage", "system_fingerprint", "service_tier":
		default:
			return nil, false
		}
	}
	if !semanticJSONString(response["object"], "chat.completion") || !semanticJSONStringType(response["model"]) {
		return nil, false
	}
	if id, ok := response["id"]; ok && !semanticJSONStringType(id) {
		return nil, false
	}
	if created, ok := response["created"]; ok && !semanticMetadataInteger(created) {
		return nil, false
	}
	if usage, ok := response["usage"]; ok && !semanticUsageMetadata(usage) {
		return nil, false
	}
	for _, key := range []string{"system_fingerprint", "service_tier"} {
		if raw, ok := response[key]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && !semanticJSONStringType(raw) {
			return nil, false
		}
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(response["choices"], &choices) != nil || len(choices) == 0 {
		return nil, false
	}
	indexes := map[string]bool{}
	for _, choice := range choices {
		for key := range choice {
			switch key {
			case "index", "message", "finish_reason", "logprobs":
			default:
				return nil, false
			}
		}
		if !semanticMetadataInteger(choice["index"]) || !semanticJSONStringType(choice["finish_reason"]) {
			return nil, false
		}
		index := string(bytes.TrimSpace(choice["index"]))
		if indexes[index] {
			return nil, false
		}
		indexes[index] = true
		if logprobs, ok := choice["logprobs"]; ok && !semanticJSONKinds(logprobs, "{") {
			return nil, false
		}
		var message map[string]json.RawMessage
		if json.Unmarshal(choice["message"], &message) != nil || !semanticJSONString(message["role"], "assistant") {
			return nil, false
		}
		for key := range message {
			switch key {
			case "role":
			case "content":
				if !semanticJSONKinds(message[key], "\"[") {
					return nil, false
				}
			case "refusal":
				if !semanticJSONKinds(message[key], "\"") {
					return nil, false
				}
			case "tool_calls", "annotations":
				if !semanticJSONKinds(message[key], "[") {
					return nil, false
				}
			case "function_call", "audio":
				if !semanticJSONKinds(message[key], "{") {
					return nil, false
				}
			default:
				return nil, false
			}
		}
		if len(message) == 1 {
			return nil, false
		}
		// Preserve every answer field, array order and primitive JSON token.
	}
	delete(response, "id")
	delete(response, "created")
	delete(response, "usage")
	identity, err := json.Marshal(response)
	if err != nil {
		return nil, false
	}
	return semanticAnswerObjectOrder(identity)
}

// JSON object member order has no answer meaning. Normalize only that order:
// numbers never pass through float64, strings (including tool arguments) keep
// their original JSON tokens, and arrays retain their positions. Unsupported
// escaped object keys remain byte-identified rather than decoding lossily.
func semanticAnswerObjectOrder(raw json.RawMessage) ([]byte, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, false
	}
	switch raw[0] {
	case '{':
		var object map[string]json.RawMessage
		if json.Unmarshal(raw, &object) != nil {
			return nil, false
		}
		for key, value := range object {
			if strings.ContainsRune(key, utf8.RuneError) {
				return nil, false
			}
			ordered, ok := semanticAnswerObjectOrder(value)
			if !ok {
				return nil, false
			}
			object[key] = ordered
		}
		ordered, err := json.Marshal(object)
		return ordered, err == nil
	case '[':
		var array []json.RawMessage
		if json.Unmarshal(raw, &array) != nil {
			return nil, false
		}
		for i, value := range array {
			ordered, ok := semanticAnswerObjectOrder(value)
			if !ok {
				return nil, false
			}
			array[i] = ordered
		}
		ordered, err := json.Marshal(array)
		return ordered, err == nil
	default:
		return raw, true
	}
}

func semanticJSONString(raw json.RawMessage, expected string) bool {
	var value string
	return json.Unmarshal(raw, &value) == nil && value == expected
}

func semanticJSONStringType(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	var value string
	return len(raw) > 0 && raw[0] == '"' && json.Unmarshal(raw, &value) == nil
}

func semanticJSONKinds(raw json.RawMessage, starts string) bool {
	raw = bytes.TrimSpace(raw)
	return bytes.Equal(raw, []byte("null")) || (len(raw) > 0 && bytes.IndexByte([]byte(starts), raw[0]) >= 0)
}

func semanticMetadataInteger(raw json.RawMessage) bool {
	_, err := strconv.ParseUint(string(bytes.TrimSpace(raw)), 10, 64)
	return err == nil
}

func semanticUsageMetadata(raw json.RawMessage) bool {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return true
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return false
	}
	for key, value := range fields {
		switch key {
		case "prompt_tokens", "completion_tokens", "total_tokens":
			if !semanticMetadataInteger(value) {
				return false
			}
		case "prompt_tokens_details", "completion_tokens_details":
			if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				continue
			}
			var details map[string]json.RawMessage
			if json.Unmarshal(value, &details) != nil || details == nil {
				return false
			}
			for detail, count := range details {
				switch detail {
				case "cached_tokens", "audio_tokens", "reasoning_tokens", "accepted_prediction_tokens", "rejected_prediction_tokens":
				default:
					return false
				}
				if !semanticMetadataInteger(count) {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

// Reject duplicate object keys at every depth before decoding maps: silently
// replacing one choice/content/tool field would destroy answer identity.
func semanticUniqueJSONValue(decoder *json.Decoder) bool {
	token, err := decoder.Token()
	if err != nil {
		return false
	}
	delimiter, compound := token.(json.Delim)
	if !compound {
		return true
	}
	if delimiter != '{' && delimiter != '[' {
		return false
	}
	var seen map[string]struct{}
	if delimiter == '{' {
		seen = map[string]struct{}{}
	}
	for decoder.More() {
		if delimiter == '{' {
			key, err := decoder.Token()
			if err != nil {
				return false
			}
			name, ok := key.(string)
			if !ok {
				return false
			}
			if _, duplicate := seen[name]; duplicate {
				return false
			}
			seen[name] = struct{}{}
		}
		if !semanticUniqueJSONValue(decoder) {
			return false
		}
	}
	closing, err := decoder.Token()
	return err == nil && ((delimiter == '{' && closing == json.Delim('}')) || (delimiter == '[' && closing == json.Delim(']')))
}
