package cache

import (
	"bytes"
	"encoding/json"
	"strings"
)

func (o *Orchestrator) exactCompletionAllowed(key Key, value []byte) bool {
	if !key.readOnlyToolScope && !o.strictCompletion {
		return true
	}
	return completeAnswerFor(value, o.allowLengthFinishReason, o.reasoningCompletion) ||
		key.readOnlyToolScope && completeReadOnlyToolAnswer(value, nil, false, o.reasoningCompletion)
}

func completeReadOnlyToolAnswer(value, tools []byte, checkNames bool, allowReasoning ...bool) bool {
	if !ToolJSONUnambiguous(value) {
		return false
	}
	var response map[string]json.RawMessage
	if json.Unmarshal(value, &response) != nil || toolText(response["object"]) != "chat.completion" ||
		toolText(response["model"]) == "" || toolText(response["id"]) == "" || !EmptyCompletionField(response["error"]) {
		return false
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(response["choices"], &choices) != nil || len(choices) != 1 {
		return false
	}
	choice := choices[0]
	if string(choice["index"]) != "0" || toolText(choice["finish_reason"]) != "tool_calls" {
		return false
	}
	var message map[string]json.RawMessage
	if json.Unmarshal(choice["message"], &message) != nil || toolText(message["role"]) != "assistant" {
		return false
	}
	for key := range message {
		switch key {
		case "role", "tool_calls":
		case "reasoning_content":
			if len(allowReasoning) == 0 || !allowReasoning[0] || !semanticAnswerStringWellFormed(message[key]) {
				return false
			}
		case "content":
			raw := message[key]
			if len(raw) == 0 || raw[0] != '"' && string(raw) != "null" {
				return false
			}
		default:
			return false
		}
	}
	var calls []map[string]json.RawMessage
	if json.Unmarshal(message["tool_calls"], &calls) != nil || len(calls) == 0 {
		return false
	}
	names := declaredTools(tools)
	ids := make(map[string]bool, len(calls))
	for _, call := range calls {
		name, ok := parsedToolCall(call)
		id := toolText(call["id"])
		if !ok || ids[id] || checkNames && !names[name] {
			return false
		}
		ids[id] = true
	}
	return true
}

func parsedToolCall(call map[string]json.RawMessage) (string, bool) {
	if len(call) != 3 || toolText(call["type"]) != "function" || strings.TrimSpace(toolText(call["id"])) == "" {
		return "", false
	}
	var function map[string]json.RawMessage
	if json.Unmarshal(call["function"], &function) != nil || len(function) != 2 {
		return "", false
	}
	name := strings.TrimSpace(toolText(function["name"]))
	args := bytes.TrimSpace([]byte(toolText(function["arguments"])))
	return name, name != "" && len(args) > 0 && args[0] == '{' && ToolJSONUnambiguous(args)
}

func declaredTools(raw []byte) map[string]bool {
	var declarations []struct {
		Function struct{ Name string } `json:"function"`
	}
	if json.Unmarshal(raw, &declarations) != nil {
		return nil
	}
	names := make(map[string]bool, len(declarations))
	for _, tool := range declarations {
		names[strings.TrimSpace(tool.Function.Name)] = true
	}
	return names
}
