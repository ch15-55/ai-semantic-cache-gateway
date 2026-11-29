package cache

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"
)

func completeStopAnswer(value []byte) bool {
	return completeAnswer(value, false)
}

func completeAnswer(value []byte, allowLength bool) bool {
	return completeAnswerFor(value, allowLength, false)
}

func completeAnswerFor(value []byte, allowLength, allowReasoning bool) bool {
	if !utf8.Valid(value) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.UseNumber()
	if !semanticUniqueJSONValue(decoder) {
		return false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return false
	}
	var response map[string]json.RawMessage
	if json.Unmarshal(value, &response) != nil || !semanticJSONString(response["object"], "chat.completion") ||
		!semanticJSONStringType(response["model"]) || !EmptyCompletionField(response["error"]) {
		return false
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(response["choices"], &choices) != nil || len(choices) != 1 {
		return false
	}
	choice := choices[0]
	if !bytes.Equal(bytes.TrimSpace(choice["index"]), []byte("0")) ||
		!(semanticJSONString(choice["finish_reason"], "stop") || allowLength && semanticJSONString(choice["finish_reason"], "length")) {
		return false
	}
	var message map[string]json.RawMessage
	if json.Unmarshal(choice["message"], &message) != nil || !semanticJSONString(message["role"], "assistant") {
		return false
	}
	if !ReplayableCompletionMessage(message, allowReasoning) {
		return false
	}
	var text string
	raw := bytes.TrimSpace(message["content"])
	return semanticAnswerStringWellFormed(raw) && json.Unmarshal(raw, &text) == nil && strings.TrimSpace(text) != ""
}

// EmptyCompletionField accepts the placeholders used in text-only responses.
func EmptyCompletionField(raw json.RawMessage) bool {
	value := bytes.TrimSpace(raw)
	if len(value) == 0 || bytes.Equal(value, []byte("null")) || bytes.Equal(value, []byte(`""`)) {
		return true
	}
	return len(value) >= 2 && value[0] == '[' && value[len(value)-1] == ']' && len(bytes.TrimSpace(value[1:len(value)-1])) == 0
}

// PlainCompletionMessage rejects content that is lost in text-only replay.
func PlainCompletionMessage(message map[string]json.RawMessage) bool {
	return ReplayableCompletionMessage(message, false)
}

// ReplayableCompletionMessage permits the reasoning track only when the
// exact-cache transport keeps it, leaving text-only consumers unchanged.
func ReplayableCompletionMessage(message map[string]json.RawMessage, allowReasoning bool) bool {
	for _, key := range []string{"reasoning_content", "reasoning", "tool_calls", "function_call", "refusal", "audio"} {
		raw := message[key]
		if !EmptyCompletionField(raw) && !(key == "reasoning_content" && allowReasoning && semanticAnswerStringWellFormed(raw)) {
			return false
		}
	}
	return true
}

// StrictCompletionEnabled controls transport completion checks even with L3 disabled.
func (o *Orchestrator) StrictCompletionEnabled() bool {
	return o != nil && o.strictCompletion
}

func (o *Orchestrator) AllowsLengthFinishReason() bool {
	return o != nil && o.allowLengthFinishReason
}

func (o *Orchestrator) AllowsReasoningCompletion() bool {
	return o != nil && o.reasoningCompletion
}

// joinReplayInput binds the request used by the answer guard to the exact key.
// Legacy key-only callers remain supported with the answer guard disabled.
func (o *Orchestrator) joinReplayInput(key Key, input []KeyInput) (*SemanticInput, bool) {
	if len(input) == 0 {
		return nil, !o.AnswerGuardEnabled() && !key.readOnlyToolScope
	}
	if len(input) != 1 {
		return nil, false
	}
	rebuilt, err := BuildKey(input[0])
	if err != nil || rebuilt != key {
		return nil, false
	}
	if !o.AnswerGuardEnabled() && !key.readOnlyToolScope {
		return nil, true
	}
	in := SemanticInputFromKeyInput(input[0])
	return &in, true
}

// completeReplayAllowed applies current policy to historical entries and to
// completed flights alike. Live production is not a completed answer replay.
func (o *Orchestrator) completeReplayAllowed(key Key, in *SemanticInput, entry *Entry) bool {
	if entry == nil || !o.isCurrentVersion(key) {
		return false
	}
	if !o.exactCompletionAllowed(key, entry.Value) {
		return false
	}
	if key.readOnlyToolScope {
		if in == nil {
			return false
		}
		if completeReadOnlyToolAnswer(entry.Value, in.Parameters.Tools, true, o.reasoningCompletion) {
			return o.isCurrentVersion(key)
		}
		if !completeAnswerFor(entry.Value, o.allowLengthFinishReason, o.reasoningCompletion) {
			return false
		}
	}
	if o.AnswerGuardEnabled() {
		if in == nil || !o.cachedAnswerAllowed(*in, entry) {
			return false
		}
	}
	// Validation can overlap a model revision change.
	return o.isCurrentVersion(key)
}

// Called only with a guarded lookupExactQuiet result. Promotion and lock
// release may have overlapped a revision change since that read completed.
func (o *Orchestrator) storedJoinResult(key Key, entry *Entry, layer string) JoinResult {
	if layer != "L1" {
		_ = o.admitL1(key, entry)
	}
	if !o.isCurrentVersion(key) {
		return JoinResult{Status: JoinNotApplicable}
	}
	o.hits.Add(1)
	if layer == "L1" {
		o.layerHits[0].Add(1)
	} else {
		o.layerHits[1].Add(1)
	}
	return JoinResult{Status: JoinStoredHit, Entry: entry, Layer: layer}
}
