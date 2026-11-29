package cache

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

var semanticRerankValueCourtesyRE = regexp.MustCompile(`^(?:(?:能否|可否|烦请)说明|(?:请|麻烦)(?:帮忙确认|查一下|核对|明确|告知|说明)|想查询)\s*`)

// semanticRerankQuery removes a delimited preamble or a courtesy phrase
// introducing an independently recognizable value question.
// Retrieval, slot checks and answer validation continue to use the raw question.
// Output instructions, quoted material and the question body stay intact.
func semanticRerankQuery(question string) string {
	question = semanticModelQuestion(question)
	if strings.ContainsAny(question, "\n\r`\"'“”‘’「」『』《》«»") {
		return question
	}
	query := question
	for {
		separator := strings.IndexAny(query, "：:")
		if separator < 0 {
			return semanticRerankCourtesyQuestion(query)
		}
		_, width := utf8.DecodeRuneInString(query[separator:])
		prefix, body := query[:separator], query[separator+width:]
		if strings.TrimSpace(body) == "" {
			return query
		}
		switch strings.TrimSpace(prefix) {
		case "请问", "请问一下", "我想了解", "我想了解一下", "想了解", "想了解一下",
			"我想请教", "想向你请教", "我想向你请教", "有个问题想请教", "我有个问题想请教",
			"请帮我确认", "帮我确认", "我需要确认一件事", "请看下面的问题", "关于这个问题", "麻烦核实":
			query = strings.TrimSpace(body)
		default:
			return query
		}
	}
}

func semanticRerankCourtesyQuestion(question string) string {
	if strings.ContainsAny(question, "\n\r`\"'“”‘’「」『』《》«»") {
		return question
	}
	if prefix := semanticRerankValueCourtesyRE.FindStringIndex(question); prefix != nil {
		body := question[prefix[1]:]
		if (strings.ContainsAny(body, "？?") || semanticFactCountRE.MatchString(body)) &&
			semanticQuestionForm(body) == semanticFormValue && semanticQuestionForm(question) == semanticFormValue {
			question = body
		}
	}
	if core := semanticStripConfirmationTail(question); core != question && semanticQuestionForm(question) == semanticFormPolar {
		return core + "，对吗？"
	}
	return question
}

func semanticRerankDocument(entry semanticEntry) string {
	question := entry.Question
	if entry.Evidence == "" {
		question = semanticRerankCourtesyQuestion(question)
	}
	return question + "\n" + entry.Evidence
}
