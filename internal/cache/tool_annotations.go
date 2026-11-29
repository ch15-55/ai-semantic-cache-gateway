package cache

import (
	"encoding/json"
	"strings"
)

func (p Policy) allowsReadOnlyTool(name string, declarations ...map[string]json.RawMessage) bool {
	readOnly := p.explicitReadOnlyTool(name)
	for _, declaration := range declarations {
		annotated, denied := readOnlyToolAnnotation(declaration)
		if denied {
			return false
		}
		readOnly = readOnly || p.AutoDetectReadonlyAnnotations && annotated
	}
	return readOnly
}

func readOnlyToolAnnotation(declaration map[string]json.RawMessage) (readOnly, denied bool) {
	var annotations map[string]json.RawMessage
	if raw := declaration["annotations"]; raw != nil {
		if !ToolJSONUnambiguous(raw) || json.Unmarshal(raw, &annotations) != nil || annotations == nil {
			return false, true
		}
	}
	for key, raw := range annotations {
		switch strings.ToLower(key) {
		case "destructivehint":
			if key != "destructiveHint" || string(raw) != "false" {
				return false, true
			}
		case "readonlyhint":
			if key != "readOnlyHint" || !toolAnnotationBool(raw) {
				return false, true
			}
			readOnly = readOnly || string(raw) == "true"
		case "x-read-only":
			if key != "x-read-only" || !toolAnnotationBool(raw) {
				return false, true
			}
			readOnly = readOnly || string(raw) == "true"
		}
	}
	if raw := declaration["x-read-only"]; raw != nil {
		if !toolAnnotationBool(raw) {
			return false, true
		}
		readOnly = readOnly || string(raw) == "true"
	}
	return readOnly, false
}

func toolAnnotationBool(raw []byte) bool {
	return string(raw) == "true" || string(raw) == "false"
}
