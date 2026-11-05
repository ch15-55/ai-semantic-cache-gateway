package cache

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// Only these complete, generic closing requests do not quantify the task.
// Formatting, units, value/answer counts and unknown output constraints stay raw.
var semanticOutputOnlyClosingRE = regexp.MustCompile(`^(?:(?:请)?(?:只需|仅需)回答(?:这一项|该配置问题|这一配置问题)|我(?:只|仅)需要了解(?:这一|这项|该)配置)$`)

func semanticOutputOnlyClosingSpan(text string) (start, end int) {
	trimmed := strings.TrimSpace(text)
	if !strings.Contains(trimmed, "只需") && !strings.Contains(trimmed, "仅需") && !strings.Contains(trimmed, "只需要") && !strings.Contains(trimmed, "仅需要") {
		return -1, -1
	}
	if strings.ContainsAny(trimmed, "\n\r`\"'“”‘’「」『』《》«»") {
		return -1, -1
	}
	question := strings.IndexAny(text, "?？")
	if question < 0 || strings.TrimSpace(text[:question]) == "" {
		return -1, -1
	}
	_, width := utf8.DecodeRuneInString(text[question:])
	start = question + width
	if strings.ContainsAny(text[start:], "?？") {
		return -1, -1
	}
	closing := strings.TrimSpace(text[start:])
	closing = strings.TrimRight(closing, "。.!！")
	if !semanticOutputOnlyClosingRE.MatchString(closing) {
		return -1, -1
	}
	return start, len(text)
}

// This high-level view is never called by extractSlots or raw claim extraction.
// The existing embedding text helper can therefore use those raw parsers without
// recursion. Its closed vocabulary must completely cover the stable task first.
func semanticTaskQuantifierQuestion(entry semanticEntry) string {
	start, end := semanticOutputOnlyClosingSpan(entry.Question)
	if start < 0 || entry.Evidence != "" || entry.Session != "" ||
		semanticEmbeddingModelQuestion(entry) == semanticModelQuestion(entry.Question) {
		return entry.Question
	}
	closing := strings.NewReplacer("只", "", "仅", "").Replace(entry.Question[start:end])
	return entry.Question[:start] + closing + entry.Question[end:]
}

func applySemanticTaskQuantifier(entry semanticEntry, slots map[string]string) {
	question := semanticTaskQuantifierQuestion(entry)
	if question == entry.Question {
		return
	}
	value := semanticRawQuantifierValue(strings.ToLower(semanticSafetyQuestion(question) + "\n" + entry.Evidence))
	if value == "" {
		delete(slots, string(slotQuantifier))
	} else {
		slots[string(slotQuantifier)] = value
	}
}

// The embedding template retains its existing literal model input even when
// task-quantifier interpretation excludes a generic output-only closing.
func semanticRawQuantifierValue(text string) string {
	values := make(map[string]struct{})
	for _, loc := range slotQuantifierRE.FindAllStringIndex(text, -1) {
		values[slotQuantifierTerm[text[loc[0]:loc[1]]]] = struct{}{}
	}
	return joinSortedSet(values)
}
