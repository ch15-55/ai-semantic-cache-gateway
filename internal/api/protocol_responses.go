package api

import (
	"encoding/json"
	"fmt"
)

func responsesMessages(instructions, input []byte) ([]protocolChatMessage, error) {
	messages := make([]protocolChatMessage, 0, 2)
	if !protocolNull(instructions) {
		prompt, ok := protocolText(instructions)
		if !ok {
			return nil, fmt.Errorf("instructions must be a string")
		}
		if prompt != "" {
			messages = append(messages, protocolChatMessage{Role: "system", Content: prompt})
		}
	}
	if text, ok := protocolText(input); ok {
		return append(messages, protocolChatMessage{Role: "user", Content: text}), nil
	}
	items, ok := protocolArray(input)
	if !ok && len(input) > 0 && input[0] == '{' {
		items = []json.RawMessage{input}
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("input must be a string, item or non-empty item array")
	}
	var parts []map[string]any
	flushParts := func() {
		if len(parts) > 0 {
			messages = append(messages, protocolChatMessage{Role: "user", Content: parts})
			parts = nil
		}
	}
	for _, item := range items {
		var object protocolObject
		if json.Unmarshal(item, &object) != nil || object == nil {
			return nil, fmt.Errorf("invalid input item")
		}
		kind := protocolString(object["type"])
		if kind == "input_text" || kind == "input_image" {
			part, err := responsesPart(object)
			if err != nil {
				return nil, err
			}
			parts = append(parts, part)
			continue
		}
		flushParts()
		switch kind {
		case "", "message":
			role := protocolString(object["role"])
			switch role {
			case "user", "assistant", "system", "developer":
			default:
				return nil, fmt.Errorf("unsupported input role %q", role)
			}
			content, err := responsesContent(object["content"])
			if err != nil {
				return nil, err
			}
			messages = append(messages, protocolChatMessage{Role: role, Content: content})
		case "function_call":
			id, name := protocolString(object["call_id"]), protocolString(object["name"])
			args, ok := protocolText(object["arguments"])
			if id == "" || name == "" || !ok {
				return nil, fmt.Errorf("function_call requires call_id, name and arguments")
			}
			call := newProtocolToolCall(id, name, args)
			if n := len(messages); n > 0 && len(messages[n-1].Calls) > 0 {
				messages[n-1].Calls = append(messages[n-1].Calls, call)
			} else {
				messages = append(messages, protocolChatMessage{Role: "assistant", Calls: []map[string]any{call}})
			}
		case "function_call_output":
			id := protocolString(object["call_id"])
			result, ok := protocolText(object["output"])
			if id == "" || !ok {
				return nil, fmt.Errorf("function_call_output requires call_id and string output")
			}
			messages = append(messages, protocolChatMessage{Role: "tool", ToolCallID: id, Content: result})
		default:
			return nil, fmt.Errorf("unsupported input type %q", kind)
		}
	}
	flushParts()
	return messages, nil
}

func responsesContent(raw []byte) (any, error) {
	if value, ok := protocolText(raw); ok {
		return value, nil
	}
	items, ok := protocolArray(raw)
	if !ok || len(items) == 0 {
		return nil, fmt.Errorf("input message content must be a string or non-empty content array")
	}
	parts := make([]map[string]any, 0, len(items))
	for _, item := range items {
		var object protocolObject
		if json.Unmarshal(item, &object) != nil || object == nil {
			return nil, fmt.Errorf("invalid input content block")
		}
		part, err := responsesPart(object)
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, nil
}

func responsesPart(part protocolObject) (map[string]any, error) {
	switch kind := protocolString(part["type"]); kind {
	case "input_text", "output_text":
		return protocolTextPart(part["text"])
	case "input_image":
		url := protocolString(part["image_url"])
		if url == "" {
			return nil, fmt.Errorf("input_image requires image_url")
		}
		detail := protocolString(part["detail"])
		if !protocolNull(part["detail"]) && detail == "" {
			return nil, fmt.Errorf("invalid image detail")
		}
		return protocolImage(url, detail), nil
	default:
		return nil, fmt.Errorf("unsupported content type %q", kind)
	}
}
