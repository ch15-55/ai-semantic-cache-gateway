package api

import (
	"encoding/json"
	"fmt"
	"strings"

	"maas-smart-gateway/internal/cache"
)

func anthropicMessages(system, raw []byte) ([]protocolChatMessage, error) {
	items, ok := protocolArray(raw)
	if !ok || len(items) == 0 {
		return nil, fmt.Errorf("messages must be a non-empty array")
	}
	messages := make([]protocolChatMessage, 0, len(items)+1)
	if !protocolNull(system) {
		if text, ok := protocolText(system); ok {
			messages = append(messages, protocolChatMessage{Role: "system", Content: text})
		} else {
			blocks, ok := protocolArray(system)
			if !ok {
				return nil, fmt.Errorf("system must be a string or text block array")
			}
			parts := make([]map[string]any, 0, len(blocks))
			for _, raw := range blocks {
				var block protocolObject
				if json.Unmarshal(raw, &block) != nil || protocolString(block["type"]) != "text" {
					return nil, fmt.Errorf("system supports only text blocks")
				}
				part, err := protocolTextPart(block["text"])
				if err != nil {
					return nil, err
				}
				parts = append(parts, part)
			}
			if len(parts) > 0 {
				messages = append(messages, protocolChatMessage{Role: "system", Content: parts})
			}
		}
	}
	for _, item := range items {
		var message protocolObject
		if json.Unmarshal(item, &message) != nil || message == nil {
			return nil, fmt.Errorf("invalid message")
		}
		role := protocolString(message["role"])
		if role != "user" && role != "assistant" {
			return nil, fmt.Errorf("unsupported message role %q", role)
		}
		var err error
		messages, err = appendAnthropicMessage(messages, role, message["content"])
		if err != nil {
			return nil, err
		}
	}
	return messages, nil
}

func appendAnthropicMessage(messages []protocolChatMessage, role string, raw []byte) ([]protocolChatMessage, error) {
	if text, ok := protocolText(raw); ok {
		return append(messages, protocolChatMessage{Role: role, Content: text}), nil
	}
	items, ok := protocolArray(raw)
	if !ok || len(items) == 0 {
		return nil, fmt.Errorf("message content must be a string or non-empty block array")
	}
	var parts []map[string]any
	var calls []map[string]any
	flush := func() {
		if len(parts) > 0 || len(calls) > 0 {
			message := protocolChatMessage{Role: role, Calls: calls}
			if len(parts) > 0 {
				message.Content = parts
			}
			messages = append(messages, message)
			parts, calls = nil, nil
		}
	}
	for _, item := range items {
		var block protocolObject
		if json.Unmarshal(item, &block) != nil || block == nil {
			return nil, fmt.Errorf("invalid content block")
		}
		switch kind := protocolString(block["type"]); kind {
		case "text", "image":
			part, err := anthropicPart(block)
			if err != nil {
				return nil, err
			}
			parts = append(parts, part)
		case "tool_use":
			id, name := protocolString(block["id"]), protocolString(block["name"])
			args := block["input"]
			if role != "assistant" || id == "" || name == "" || len(args) == 0 || args[0] != '{' {
				return nil, fmt.Errorf("invalid assistant tool_use block")
			}
			calls = append(calls, newProtocolToolCall(id, name, string(args)))
		case "tool_result":
			id := protocolString(block["tool_use_id"])
			if role != "user" || id == "" {
				return nil, fmt.Errorf("invalid user tool_result block")
			}
			content, err := anthropicResultText(block["content"])
			if err != nil {
				return nil, err
			}
			flush()
			messages = append(messages, protocolChatMessage{Role: "tool", ToolCallID: id, Content: content})
		default:
			return nil, fmt.Errorf("unsupported content type %q", kind)
		}
	}
	flush()
	return messages, nil
}

func anthropicResultText(raw []byte) (string, error) {
	if text, ok := protocolText(raw); ok || protocolNull(raw) {
		return text, nil
	}
	items, ok := protocolArray(raw)
	if !ok {
		return "", fmt.Errorf("tool_result content must be a string or text array")
	}
	var text strings.Builder
	for _, item := range items {
		var block protocolObject
		if json.Unmarshal(item, &block) != nil || protocolString(block["type"]) != "text" {
			return "", fmt.Errorf("tool_result supports only text blocks")
		}
		value, ok := protocolText(block["text"])
		if !ok {
			return "", fmt.Errorf("tool_result text must be a string")
		}
		text.WriteString(value)
	}
	return text.String(), nil
}

func anthropicPart(block protocolObject) (map[string]any, error) {
	if protocolString(block["type"]) == "text" {
		return protocolTextPart(block["text"])
	}
	var source protocolObject
	if json.Unmarshal(block["source"], &source) != nil || source == nil {
		return nil, fmt.Errorf("image requires a source object")
	}
	switch protocolString(source["type"]) {
	case "url":
		if url := protocolString(source["url"]); url != "" {
			return protocolImage(url, ""), nil
		}
	case "base64":
		media, data := protocolString(source["media_type"]), protocolString(source["data"])
		if strings.HasPrefix(media, "image/") && !strings.ContainsAny(media, ",;\r\n") && data != "" {
			return protocolImage("data:"+media+";base64,"+data, ""), nil
		}
	}
	return nil, fmt.Errorf("unsupported image source")
}

func anthropicToolInput(arguments string) (json.RawMessage, bool) {
	raw := strings.TrimSpace(arguments)
	return json.RawMessage(raw), strings.HasPrefix(raw, "{") && cache.ToolJSONUnambiguous([]byte(raw))
}
