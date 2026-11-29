package cache

import (
	"bytes"
	"encoding/json"
	"maas-smart-gateway/internal/cache/legacyguard"
	"strconv"
	"strings"
)

// This request-local matcher distinguishes byte identity, decoded presentation
// identity and independently verified numerical equivalence. Model scores never
// establish equivalence, and unsupported answers remain real competitors.
type semanticAnswerMatcher struct {
	best                  semanticEntry
	query                 *semanticEntry
	attempted             bool
	identity              []byte
	recognized            bool
	presentationAttempted bool
	text                  string
	envelope              []byte
	presentationOK        bool
}

func newSemanticAnswerMatcher(best semanticEntry, query ...semanticEntry) *semanticAnswerMatcher {
	m := &semanticAnswerMatcher{best: best}
	if len(query) > 0 {
		m.query = &query[0]
	}
	return m
}

func (m *semanticAnswerMatcher) equivalent(entry semanticEntry) (bool, string) {
	if bytes.Equal(m.best.Value, entry.Value) {
		return true, "bytes"
	}
	if !m.attempted {
		m.identity, m.recognized = semanticAnswerIdentity(m.best.Value)
		m.attempted = true
	}
	if !m.recognized {
		return false, "distinct"
	}
	other, recognized := semanticAnswerIdentity(entry.Value)
	if !recognized {
		return false, "distinct"
	}
	if bytes.Equal(m.identity, other) {
		return true, "identity"
	}
	if !m.presentationAttempted {
		m.text, m.envelope, m.presentationOK = semanticAnswerPresentation(m.identity)
		m.presentationAttempted = true
	}
	if !m.presentationOK {
		return false, "distinct"
	}
	text, envelope, ok := semanticAnswerPresentation(other)
	if !ok || !bytes.Equal(m.envelope, envelope) {
		return false, "distinct"
	}
	if strings.TrimSpace(m.text) == strings.TrimSpace(text) {
		return true, "decoded_text"
	}
	if m.query != nil && semanticProvenRectangleAnswers(*m.query, m.best, entry, m.text, text) {
		return true, "verified_rectangle"
	}
	return false, "distinct"
}

// identity has already passed the strict complete-response parser. Preserve all
// fields except the single plain assistant content being compared separately.
func semanticAnswerPresentation(identity []byte) (string, []byte, bool) {
	var response map[string]json.RawMessage
	if json.Unmarshal(identity, &response) != nil {
		return "", nil, false
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(response["choices"], &choices) != nil || len(choices) != 1 {
		return "", nil, false
	}
	choice := choices[0]
	if string(bytes.TrimSpace(choice["index"])) != "0" || !semanticJSONString(choice["finish_reason"], "stop") {
		return "", nil, false
	}
	var message map[string]json.RawMessage
	if json.Unmarshal(choice["message"], &message) != nil || len(message) != 2 || !semanticJSONString(message["role"], "assistant") {
		return "", nil, false
	}
	raw := bytes.TrimSpace(message["content"])
	if !semanticAnswerStringWellFormed(raw) {
		return "", nil, false
	}
	var text string
	if json.Unmarshal(raw, &text) != nil || strings.TrimSpace(text) == "" {
		return "", nil, false
	}
	message["content"] = json.RawMessage(`""`)
	choice["message"], _ = json.Marshal(message)
	response["choices"], _ = json.Marshal(choices)
	encoded, err := json.Marshal(response)
	if err != nil {
		return "", nil, false
	}
	envelope, ok := semanticAnswerObjectOrder(encoded)
	return text, envelope, ok
}

// encoding/json replaces unpaired UTF-16 surrogate escapes with U+FFFD.
// Reject them before decoding so malformed answers cannot equal valid text.
func semanticAnswerStringWellFormed(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || !json.Valid(raw) {
		return false
	}
	hex := func(at int) (uint64, bool) {
		if at+4 > len(raw)-1 {
			return 0, false
		}
		n, err := strconv.ParseUint(string(raw[at:at+4]), 16, 16)
		return n, err == nil
	}
	for i := 1; i < len(raw)-1; i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		value, ok := hex(i + 1)
		if !ok {
			return false
		}
		i += 4
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value >= 0xd800 && value <= 0xdbff {
			if i+6 >= len(raw)-1 || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, ok := hex(i + 3)
			if !ok || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

// Equality is proved against the original query AND each original source task.
// Unknown configuration questions, echoed prompts and arbitrary prose do not
// have this proof. All seven scopes and complete context metadata are required.
func semanticProvenRectangleAnswers(q, a, b semanticEntry, left, right string) bool {
	if !legacyguard.DetectRectangle(q.Question) {
		return false
	}
	for _, entry := range []semanticEntry{q, a, b} {
		if !entry.taskContextFree || entry.Evidence != "" || entry.Session != "" || !sameSemanticFence(q, entry) {
			return false
		}
		for _, scope := range semanticEvidenceScopes(entry) {
			if scope == "" {
				return false
			}
		}
	}
	questions := []string{q.Question, a.Question, b.Question}
	for i, question := range questions {
		proof, known := semanticGuardRectangle(question, [...]bool{q.disableTaskAST, a.disableTaskAST, b.disableTaskAST}[i])
		if !known || proof == nil {
			return false
		}
		answers := []string{left, right}
		if i == 1 {
			answers = answers[:1]
		} else if i == 2 {
			answers = answers[1:]
		}
		for _, answer := range answers {
			if !semanticGuardOutputContract(question, answer) || !legacyguard.CheckOutput(question, answer) || !proof.Matches(answer) {
				return false
			}
		}
	}
	return true
}
