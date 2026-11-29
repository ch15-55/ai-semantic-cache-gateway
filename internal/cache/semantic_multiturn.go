package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
)

// LongPromptPrefixScope adds an exact-content fence before content whitespace
// normalization. The final user text is excluded so paraphrases can share it.
func LongPromptPrefixScope(raw []byte) string {
	if len(raw) < 16<<10 {
		return ""
	}
	scope, _ := semanticMultiTurnScope(raw, nil)
	return scope
}

// semanticMultiTurnScope fences the entire normalized history before retrieval.
// The final user text is the retrieval query. Its other fields still affect scope.
func semanticMultiTurnScope(normalized []byte, temporal *regexp.Regexp) (string, bool) {
	var messages []json.RawMessage
	if json.Unmarshal(normalized, &messages) != nil || len(messages) == 0 {
		return "", false
	}
	digest := sha256.New()
	writeSemanticRerankKey(digest, "routecache/multi-turn/v1")
	for i, raw := range messages {
		var message map[string]json.RawMessage
		if json.Unmarshal(raw, &message) != nil || ambiguousMessageFields(message) {
			return "", false
		}
		var role, content string
		if json.Unmarshal(message["role"], &role) != nil ||
			json.Unmarshal(message["content"], &content) != nil || strings.TrimSpace(content) == "" {
			return "", false
		}
		switch role {
		case "system", "developer", "user", "assistant":
		default:
			return "", false
		}
		if message["tool_calls"] != nil || message["function_call"] != nil || message["tool_call_id"] != nil ||
			role == "user" && temporal != nil && temporal.MatchString(content) {
			return "", false
		}
		if i == len(messages)-1 {
			if role != "user" {
				return "", false
			}
			delete(message, "content")
			raw, _ = json.Marshal(message)
		}
		writeSemanticRerankKey(digest, string(raw))
	}
	return hex.EncodeToString(digest.Sum(nil)[:16]), true
}
