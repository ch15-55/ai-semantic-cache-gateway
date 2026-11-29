package api

import (
	"encoding/json"
	"fmt"
)

func protocolTools(protocol inferenceProtocol, raw []byte) ([]map[string]any, error) {
	items, ok := protocolArray(raw)
	if !ok {
		return nil, fmt.Errorf("tools must be an array")
	}
	tools := make([]map[string]any, 0, len(items))
	names := make(map[string]bool, len(items))
	for _, item := range items {
		var tool, function protocolObject
		if json.Unmarshal(item, &tool) != nil || tool == nil {
			return nil, fmt.Errorf("expected a function tool declaration")
		}
		kind := protocolString(tool["type"])
		switch {
		case protocol == protocolResponses && kind == "function":
			if raw := tool["function"]; !protocolNull(raw) {
				if json.Unmarshal(raw, &function) != nil || function == nil {
					return nil, fmt.Errorf("expected a function object")
				}
			} else {
				function = tool
			}
		case protocol == protocolAnthropic && (kind == "" || kind == "custom"):
			function = tool
		default:
			return nil, fmt.Errorf("unsupported tool type %q", kind)
		}
		name := protocolString(function["name"])
		if name == "" || names[name] {
			return nil, fmt.Errorf("function tools require unique names")
		}
		names[name] = true
		wrapped := map[string]any{"name": name}
		for _, key := range []string{"description", "strict", "parameters", "annotations", "x-read-only"} {
			if raw := function[key]; raw != nil {
				wrapped[key] = raw
			}
		}
		if protocol == protocolAnthropic {
			if raw := function["input_schema"]; !protocolNull(raw) {
				wrapped["parameters"] = raw
			} else {
				return nil, fmt.Errorf("Anthropic tools require input_schema")
			}
		}
		toolDeclaration := map[string]any{"type": "function", "function": wrapped}
		for _, key := range []string{"annotations", "x-read-only"} {
			if raw := tool[key]; raw != nil {
				toolDeclaration[key] = raw
				if tool["function"] == nil {
					delete(wrapped, key)
				}
			}
		}
		tools = append(tools, toolDeclaration)
	}
	return tools, nil
}

func protocolToolChoice(chat map[string]any, protocol inferenceProtocol, raw []byte) error {
	choice := protocolString(raw)
	if protocol == protocolResponses && (choice == "auto" || choice == "none" || choice == "required") {
		chat["tool_choice"] = choice
		return nil
	}
	var object protocolObject
	if json.Unmarshal(raw, &object) != nil || object == nil {
		return fmt.Errorf("invalid tool_choice")
	}
	kind := protocolString(object["type"])
	if protocol == protocolAnthropic {
		if raw := object["disable_parallel_tool_use"]; !protocolNull(raw) {
			var disabled bool
			if json.Unmarshal(raw, &disabled) != nil {
				return fmt.Errorf("disable_parallel_tool_use must be a boolean")
			}
			chat["parallel_tool_calls"] = !disabled
		}
		switch kind {
		case "auto", "none":
			chat["tool_choice"] = kind
			return nil
		case "any":
			chat["tool_choice"] = "required"
			return nil
		case "tool":
			kind = "function"
		default:
			return fmt.Errorf("unsupported tool_choice type")
		}
	}
	if name := protocolString(object["name"]); kind == "function" && name != "" {
		chat["tool_choice"] = map[string]any{"type": "function", "function": map[string]string{"name": name}}
		return nil
	}
	return fmt.Errorf("invalid function tool_choice")
}
