package cache

import (
	"bytes"
	"encoding/json"
)

// StripCompletionReasoning makes a delivery-only view without mutating a
// shared cache entry. The boolean reports whether a non-empty track existed.
func StripCompletionReasoning(value []byte) ([]byte, bool) {
	if !bytes.Contains(value, []byte(`"reasoning_content"`)) && !bytes.Contains(value, []byte(`\u`)) {
		return value, false
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(value, &root) != nil {
		return value, false
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(root["choices"], &choices) != nil {
		return value, false
	}
	changed, hasReasoning := false, false
	for _, choice := range choices {
		var message map[string]json.RawMessage
		if json.Unmarshal(choice["message"], &message) != nil {
			continue
		}
		if reasoning, ok := message["reasoning_content"]; ok {
			hasReasoning = hasReasoning || !EmptyCompletionField(reasoning)
			delete(message, "reasoning_content")
			choice["message"], _ = json.Marshal(message)
			changed = true
		}
	}
	if !changed {
		return value, false
	}
	root["choices"], _ = json.Marshal(choices)
	stripped, err := json.Marshal(root)
	if err != nil {
		return value, hasReasoning
	}
	return stripped, hasReasoning
}
