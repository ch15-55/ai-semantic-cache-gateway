// 模块边界声明
// 职责 对话消息读取及槽位输入裁剪。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"unicode/utf8"
)

type semanticPreparedDialogue struct {
	digest                    [sha256.Size]byte
	dialogue                  semanticDialogue
	slotsOnce                 sync.Once
	slotEvidence, slotSession string
	slotGuardedInteger        bool
	slotDisableTaskAST        bool
	slots                     map[string]string
}

// semanticDialogue is the L3 view of a request.  The four parts have distinct
// jobs and must never be mixed:
//
//   - Question: the last user message.  The only retrieval query.
//   - Prompt: every system/developer message.  It is byte-identical across one
//     application's requests, so it is an isolation scope, never a score.
//   - Evidence: tool-role content — knowledge the gateway did not author and
//     that genuinely varies per request.  Without tool messages there is no
//     evidence signal, so evidence scores 0 rather than a free 1.0.
//   - Session: prior conversation (turns before the last user message).  It
//     never contains the current question, which used to be scored twice.
type semanticDialogue struct {
	Question, Prompt, Evidence, Session string
}

// Decode directly from the JSON decoder's input slice instead of first copying
// each content into a RawMessage. messageText retains the existing string and
// multimodal rules, and its returned strings own their decoded bytes.
type semanticMessageText string

func (text *semanticMessageText) UnmarshalJSON(raw []byte) error {
	*text = semanticMessageText(messageText(raw))
	return nil
}

func semanticTexts(raw []byte) semanticDialogue {
	var messages []struct {
		Role    string              `json:"role"`
		Content semanticMessageText `json:"content"`
	}
	if json.Unmarshal(raw, &messages) != nil {
		return semanticDialogue{}
	}
	texts := make([]string, 0, len(messages))
	roles := make([]string, 0, len(messages))
	lastUser := -1
	for _, m := range messages {
		text := strings.TrimSpace(string(m.Content))
		if text == "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(m.Role))
		texts = append(texts, text)
		roles = append(roles, role)
		if role == "user" {
			lastUser = len(texts) - 1
		}
	}
	// A request without a user turn has no retrievable question.  Treating the
	// last arbitrary message as one would let a system-only request search the
	// index with an instruction string.
	if lastUser < 0 {
		return semanticDialogue{}
	}
	out := semanticDialogue{Question: texts[lastUser]}
	systemParts := make([]string, 0, 2)
	evidenceParts := make([]string, 0, 2)
	priorParts := make([]string, 0, len(texts))
	for i, text := range texts {
		switch {
		case roles[i] == "system" || roles[i] == "developer":
			systemParts = append(systemParts, text)
		case roles[i] == "tool" || roles[i] == "function":
			evidenceParts = append(evidenceParts, text)
		case i < lastUser:
			priorParts = append(priorParts, roles[i]+":"+text)
		}
	}
	out.Prompt = strings.Join(systemParts, "\n")
	out.Evidence = strings.Join(evidenceParts, "\n")
	out.Session = strings.Join(priorParts, "\n")
	return out
}

// clipSemanticText applies the configured context budget without requiring a
// model tokenizer on the hot path. It keeps both ends so recent turns and the
// opening system evidence are represented; the configured token value is only
// an approximate rune budget (four runes per token), never a hidden threshold.
func clipSemanticText(text string, tokens int) string {
	limit := tokens * 4
	if limit <= 0 || len(text) <= limit || utf8.RuneCountInString(text) <= limit {
		return text
	}
	head := limit / 2
	if !utf8.ValidString(text) {
		// Keep the original replacement-rune semantics for malformed input.
		runes := []rune(text)
		return string(runes[:head]) + "\n[...context clipped...]\n" + string(runes[len(runes)-(limit-head):])
	}
	start, end := 0, len(text)
	for i := 0; i < head; i++ {
		_, size := utf8.DecodeRuneInString(text[start:])
		start += size
	}
	for i := 0; i < limit-head; i++ {
		_, size := utf8.DecodeLastRuneInString(text[:end])
		end -= size
	}
	return text[:start] + "\n[...context clipped...]\n" + text[end:]
}

func messageText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var b strings.Builder
	for _, p := range parts {
		if p.Type == "text" {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}
