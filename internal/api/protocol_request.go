package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"

	"maas-smart-gateway/internal/cache"
)

type inferenceProtocol string

const (
	protocolOpenAIChat inferenceProtocol = "openai_chat"
	protocolResponses  inferenceProtocol = "openai_responses"
	protocolAnthropic  inferenceProtocol = "anthropic_messages"
)

func (s *Server) registerProtocolRoutes(mux *http.ServeMux) {
	settings := s.cfg.Load().Server.Protocols
	if settings.OpenAIResponses {
		mux.HandleFunc("POST /v1/responses", s.protocolHandler(protocolResponses))
	}
	if settings.AnthropicMessages {
		mux.HandleFunc("POST /v1/messages", s.protocolHandler(protocolAnthropic))
	}
}

func (s *Server) protocolHandler(protocol inferenceProtocol) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		output := newProtocolWriter(w, protocol)
		s.handleChat(output, r, output)
		output.finish(r.Context().Err())
		if s.metrics != nil {
			status := output.status
			if status == 0 {
				status = statusClientClosedRequest
			}
			s.metrics.RecordProtocolRequest(string(protocol), output.requestStream, status)
		}
	}
}

type protocolObject = map[string]json.RawMessage

type protocolChatMessage struct {
	Role       string           `json:"role"`
	Content    any              `json:"content"`
	Calls      []map[string]any `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
}

func decodeProtocolRequest(protocol inferenceProtocol, body []byte) ([]byte, bool, error) {
	var request protocolObject
	if !cache.ToolJSONUnambiguous(body) || json.Unmarshal(body, &request) != nil || request == nil {
		return nil, false, fmt.Errorf("expected a unique JSON object")
	}
	var stream bool
	if raw := request["stream"]; raw != nil && json.Unmarshal(raw, &stream) != nil {
		return nil, false, fmt.Errorf("stream must be a boolean")
	}

	chat := make(map[string]any)
	for key, value := range request {
		switch key {
		case "model", "stream", "temperature", "top_p", "metadata", cacheTagsField:
			chat[key] = value
		case "tool_choice", "tools":
			// Function schemas differ between the public protocols.
		default:
			if err := protocol.copyParam(chat, key, value); err != nil {
				return nil, stream, err
			}
		}
	}
	var model string
	if err := json.Unmarshal(request["model"], &model); err != nil || model == "" {
		return nil, stream, fmt.Errorf("model must be a non-empty string")
	}
	for _, key := range []string{"temperature", "top_p"} {
		if raw := request[key]; raw != nil {
			var number float64
			if err := json.Unmarshal(raw, &number); err != nil {
				return nil, stream, fmt.Errorf("%s must be a number", key)
			}
		}
	}
	if raw, ok := chat["max_tokens"]; ok {
		var tokens int
		if err := json.Unmarshal(raw.(json.RawMessage), &tokens); err != nil || tokens <= 0 {
			return nil, stream, fmt.Errorf("the token limit must be a positive integer")
		}
	} else if protocol == protocolAnthropic {
		return nil, stream, fmt.Errorf("max_tokens is required")
	}

	var messages []protocolChatMessage
	var err error
	if protocol == protocolResponses {
		messages, err = responsesMessages(request["instructions"], request["input"])
	} else {
		messages, err = anthropicMessages(request["system"], request["messages"])
	}
	if err != nil {
		return nil, stream, err
	}
	chat["messages"] = messages
	if raw := request["tools"]; !protocolNull(raw) {
		tools, err := protocolTools(protocol, raw)
		if err != nil {
			return nil, stream, err
		}
		chat["tools"] = tools
	}
	if raw := request["tool_choice"]; !protocolNull(raw) {
		if err := protocolToolChoice(chat, protocol, raw); err != nil {
			return nil, stream, err
		}
	}
	if stream {
		chat["stream_options"] = map[string]bool{"include_usage": true}
	}
	encoded, err := json.Marshal(chat)
	return encoded, stream, err
}

func (p inferenceProtocol) copyParam(chat map[string]any, key string, raw json.RawMessage) error {
	if p == protocolResponses {
		switch key {
		case "input", "instructions":
			return nil
		case "max_output_tokens":
			if !protocolNull(raw) {
				chat["max_tokens"] = raw
			}
			return nil
		case "reasoning":
			if protocolNull(raw) {
				return nil
			}
			var reasoning map[string]*string
			if json.Unmarshal(raw, &reasoning) != nil {
				return fmt.Errorf("reasoning must be an object")
			}
			for name, value := range reasoning {
				switch name {
				case "effort":
					if value != nil {
						chat["reasoning_effort"] = *value
					}
				case "summary":
					if value != nil {
						return fmt.Errorf("reasoning summaries require an upstream summaries API")
					}
				default:
					return fmt.Errorf("unsupported reasoning field %q", name)
				}
			}
			return nil
		case "parallel_tool_calls":
			var parallel bool
			if json.Unmarshal(raw, &parallel) != nil {
				return fmt.Errorf("parallel_tool_calls must be a boolean")
			}
			chat[key] = raw
			return nil
		case "store":
			if protocolNull(raw) || bytes.Equal(raw, []byte("false")) {
				return nil
			}
		}
	} else {
		switch key {
		case "messages", "system":
			return nil
		case "max_tokens":
			chat[key] = raw
			return nil
		case "stop_sequences":
			var stops []string
			if json.Unmarshal(raw, &stops) != nil {
				return fmt.Errorf("stop_sequences must contain strings")
			}
			chat["stop"] = stops
			return nil
		}
	}
	return fmt.Errorf("unsupported request field %q", key)
}

func protocolNull(raw []byte) bool {
	return len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func protocolString(raw []byte) string {
	var text string
	_ = json.Unmarshal(raw, &text)
	return text
}

func protocolArray(raw []byte) ([]json.RawMessage, bool) {
	var items []json.RawMessage
	err := json.Unmarshal(raw, &items)
	return items, err == nil && items != nil
}

func protocolText(raw []byte) (string, bool) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var text string
	err := json.Unmarshal(raw, &text)
	return text, err == nil
}

func protocolImage(url, detail string) map[string]any {
	image := map[string]string{"url": url}
	if detail != "" {
		image["detail"] = detail
	}
	return map[string]any{"type": "image_url", "image_url": image}
}

func protocolTextPart(raw []byte) (map[string]any, error) {
	text, ok := protocolText(raw)
	if !ok {
		return nil, fmt.Errorf("text block requires a string")
	}
	return map[string]any{"type": "text", "text": text}, nil
}

func newProtocolToolCall(id, name, arguments string) map[string]any {
	return map[string]any{"id": id, "type": "function", "function": map[string]string{"name": name, "arguments": arguments}}
}
