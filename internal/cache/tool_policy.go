package cache

import (
	"bytes"
	"encoding/json"
	"maps"
	"strings"
	"unicode/utf8"
)

type ToolPolicyOutcome string

const (
	ToolAllowedReadOnly ToolPolicyOutcome = "allowed_readonly"
	ToolDeniedWrite     ToolPolicyOutcome = "denied_write"
	ToolDeniedAll       ToolPolicyOutcome = "denied_all"
	ToolDeniedInvalid   ToolPolicyOutcome = "denied_invalid"
)

const exactReadOnlyToolScope = "_routecache_read_only_tools"

func toolPolicyScope(extra map[string]string, decision Decision) map[string]string {
	if decision.ToolOutcome != ToolAllowedReadOnly {
		return extra
	}
	scoped := maps.Clone(extra)
	if scoped == nil {
		scoped = make(map[string]string, 1)
	}
	scoped[exactReadOnlyToolScope] = "v1"
	return scoped
}

// ToolJSONUnambiguous checks raw JSON before canonicalization can erase duplicates.
func ToolJSONUnambiguous(raw []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return utf8.Valid(raw) && json.Valid(raw) && semanticUniqueJSONValue(decoder)
}

func (params GenerationParams) hasLegacyTools() bool {
	if len(params.Extra) == 0 {
		return false
	}
	var extra map[string]json.RawMessage
	if json.Unmarshal(params.Extra, &extra) != nil {
		return true
	}
	_, legacy := toolChoiceAndLegacy(extra)
	return legacy
}

func toolChoiceAndLegacy(extra map[string]json.RawMessage) (json.RawMessage, bool) {
	for key := range extra {
		switch strings.ToLower(key) {
		case "tools", "functions", "function_call":
			return nil, true
		case "tool_choice":
			if key != "tool_choice" {
				return nil, true
			}
		}
	}
	return extra["tool_choice"], false
}

func (p Policy) toolPolicyInput(in CheckInput, params GenerationParams, messages []byte) CheckInput {
	if !p.DenyTools || len(p.ReadOnlyTools) == 0 && !p.AutoDetectReadonlyAnnotations {
		return in
	}
	in.Messages = messages
	if len(params.Tools) > 0 {
		in.Tools = params.Tools
	}
	if len(params.Extra) != 0 {
		var extra map[string]json.RawMessage
		if json.Unmarshal(params.Extra, &extra) != nil {
			in.legacyTools = true
		} else {
			in.ToolChoice, in.legacyTools = toolChoiceAndLegacy(extra)
		}
	}
	return in
}

func (p Policy) checkToolPolicy(in CheckInput) ToolPolicyOutcome {
	if !p.DenyTools {
		return ""
	}
	if len(p.ReadOnlyTools) == 0 && !p.AutoDetectReadonlyAnnotations {
		if in.HasToolChoice || hasTools(in.Tools) {
			return ToolDeniedAll
		}
		return ""
	}
	if in.legacyTools {
		return ToolDeniedInvalid
	}
	if !p.AutoDetectReadonlyAnnotations || !hasTools(in.Tools) {
		history, outcome := p.checkToolHistory(in.Messages, nil)
		if outcome != "" {
			return outcome
		}
		if (len(in.Tools) == 0 || p.AutoDetectReadonlyAnnotations && !hasTools(in.Tools)) && !history && !in.HasToolChoice && len(in.ToolChoice) == 0 {
			return ""
		}
	}
	var tools []json.RawMessage
	if !ToolJSONUnambiguous(in.Tools) || json.Unmarshal(in.Tools, &tools) != nil || len(tools) == 0 {
		return ToolDeniedInvalid
	}
	declared := make(map[string]bool, len(tools))
	for _, tool := range tools {
		var declaration map[string]json.RawMessage
		if json.Unmarshal(tool, &declaration) != nil || toolText(declaration["type"]) != "function" {
			return ToolDeniedInvalid
		}
		for key := range declaration {
			switch key {
			case "type", "function":
			case "annotations", "x-read-only":
				if p.AutoDetectReadonlyAnnotations {
					continue
				}
				fallthrough
			default:
				return ToolDeniedInvalid
			}
		}
		var function map[string]json.RawMessage
		if json.Unmarshal(declaration["function"], &function) != nil || function == nil {
			return ToolDeniedInvalid
		}
		name := strings.TrimSpace(toolText(function["name"]))
		if name == "" || declared[name] {
			return ToolDeniedInvalid
		}
		if !p.allowsReadOnlyTool(name, declaration, function) {
			return ToolDeniedWrite
		}
		if !validToolSchema(function, p.AutoDetectReadonlyAnnotations) {
			return ToolDeniedInvalid
		}
		declared[name] = true
	}
	if p.AutoDetectReadonlyAnnotations {
		if _, outcome := p.checkToolHistory(in.Messages, declared); outcome != "" {
			return outcome
		}
	}
	if in.HasToolChoice || len(in.ToolChoice) > 0 {
		return p.checkToolChoice(in.ToolChoice, declared)
	}
	return ToolAllowedReadOnly
}

func validToolSchema(function map[string]json.RawMessage, allowAnnotations bool) bool {
	for key, raw := range function {
		switch key {
		case "name":
		case "description":
			if len(raw) == 0 || raw[0] != '"' {
				return false
			}
		case "parameters":
			if len(raw) == 0 || raw[0] != '{' {
				return false
			}
		case "strict":
			if string(raw) != "true" && string(raw) != "false" && string(raw) != "null" {
				return false
			}
		case "annotations", "x-read-only":
			if !allowAnnotations {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (p Policy) checkToolChoice(raw []byte, declared map[string]bool) ToolPolicyOutcome {
	switch toolText(raw) {
	case "none", "auto", "required":
		return ToolAllowedReadOnly
	}
	var choice, function map[string]json.RawMessage
	if !ToolJSONUnambiguous(raw) || json.Unmarshal(raw, &choice) != nil || len(choice) != 2 ||
		toolText(choice["type"]) != "function" || json.Unmarshal(choice["function"], &function) != nil || len(function) != 1 {
		return ToolDeniedInvalid
	}
	name := strings.TrimSpace(toolText(function["name"]))
	if name == "" {
		return ToolDeniedInvalid
	}
	if !declared[name] {
		if !p.explicitReadOnlyTool(name) {
			return ToolDeniedWrite
		}
		return ToolDeniedInvalid
	}
	return ToolAllowedReadOnly
}

func (p Policy) explicitReadOnlyTool(name string) bool {
	for _, allowed := range p.ReadOnlyTools {
		if strings.TrimSpace(allowed) == name {
			return true
		}
	}
	return false
}

func (p Policy) checkToolHistory(raw []byte, declared map[string]bool) (bool, ToolPolicyOutcome) {
	if len(raw) == 0 {
		return false, ""
	}
	var messages []map[string]json.RawMessage
	if json.Unmarshal(raw, &messages) != nil {
		return false, ToolDeniedInvalid
	}
	var calls map[string]bool
	seen := false
	for _, message := range messages {
		role := toolText(message["role"])
		if ambiguousMessageFields(message) || !absentToolField(message["function_call"]) || role == "function" {
			// The legacy call/result format is outside the typed allowlist.
			return true, ToolDeniedInvalid
		}
		if !absentToolField(message["tool_calls"]) {
			var list []json.RawMessage
			if !ToolJSONUnambiguous(message["tool_calls"]) || json.Unmarshal(message["tool_calls"], &list) != nil ||
				len(list) > 0 && role != "assistant" {
				return true, ToolDeniedInvalid
			}
			seen = seen || len(list) != 0
			if calls == nil && len(list) != 0 {
				calls = make(map[string]bool)
			}
			for _, raw := range list {
				var call map[string]json.RawMessage
				if json.Unmarshal(raw, &call) != nil || len(call) != 3 || toolText(call["type"]) != "function" {
					return true, ToolDeniedInvalid
				}
				id := toolText(call["id"])
				if id == "" || calls[id] {
					return true, ToolDeniedInvalid
				}
				name, ok := parsedToolCall(call)
				if !ok {
					return true, ToolDeniedInvalid
				}
				if !declared[name] && !p.explicitReadOnlyTool(name) {
					return true, ToolDeniedWrite
				}
				calls[id] = true
			}
		}
		if role == "tool" || !absentToolField(message["tool_call_id"]) {
			id := toolText(message["tool_call_id"])
			if role != "tool" || !calls[id] {
				return true, ToolDeniedInvalid
			}
			delete(calls, id)
			seen = true
		}
	}
	return seen, ""
}

func absentToolField(raw []byte) bool {
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}

func ambiguousMessageFields(message map[string]json.RawMessage) bool {
	for key := range message {
		switch canonical := strings.ToLower(key); canonical {
		case "role", "content", "tool_calls", "tool_call_id", "function_call":
			if key != canonical {
				return true
			}
		}
	}
	return false
}

func toolText(raw []byte) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}
