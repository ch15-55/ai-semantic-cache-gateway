package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"maas-smart-gateway/internal/cache/bilingual"
)

const (
	defaultMaxQuestionBytes       = 2800
	maxSemanticGuardQuestionBytes = 3000
	// The equivalence sidecar bounds the combined UTF-8 bytes of both questions.
	maxEquivalencePairBytes = 3000
)

var temporalQuestion = regexp.MustCompile(`(?i)今天|今日|明天|昨天|当前|实时|最新|现在|目前|此刻|近日|截至|至今|本周|本月|本年度|\b(today|yesterday|tomorrow|right now|real[- ]time|current|currently|latest|as of|this week|this month)\b`)
var equivalenceTemporalQuestion = regexp.MustCompile(`(?i)今天|今日|明天|昨天|实时|最新|此刻|(?:当前|现在|目前)(?:的|是|为)?\s*(?:几点|几号|日期|时间[是为]|天气|气温|股价|行情|汇率|价格|库存|余额|新闻)|近日|截至|至今|本周|本月|本年度|\b(today|yesterday|tomorrow|right now|real[- ]time|(?:current|currently)\s+(?:date|time|weather|temperature|price|exchange rate|inventory|balance)|latest|as of|this week|this month)\b`)

func (s *semanticCache) semanticRequestRejection(in SemanticInput) string {
	limit := s.opts.questionByteLimit()
	if len(in.NormalizedMessages) > limit && len(semanticTexts(in.NormalizedMessages).Question) > limit {
		return "guard_question_too_long"
	}
	if limit := s.opts.MaxPromptTokens; limit > 0 && semanticPromptTokens(in) > limit {
		return "prompt_too_long"
	}
	if !s.semanticRequestAllowed(in) {
		if hasMultimodalContent(in.NormalizedMessages) {
			return "multimodal"
		}
		return "request_ineligible"
	}
	return ""
}

func (opts SemanticOptions) questionByteLimit() int {
	if opts.MaxQuestionBytes == 0 {
		return defaultMaxQuestionBytes
	}
	return opts.MaxQuestionBytes
}

func hasMultimodalContent(normalized []byte) bool {
	if !bytes.Contains(normalized, []byte(`"content":[`)) {
		return false
	}
	var messages []struct {
		Content json.RawMessage
	}
	if json.Unmarshal(normalized, &messages) != nil {
		return false
	}
	for _, m := range messages {
		if len(m.Content) == 0 || m.Content[0] != '[' {
			continue
		}
		var parts []struct{ Type string }
		if json.Unmarshal(m.Content, &parts) != nil {
			continue
		}
		for _, p := range parts {
			if p.Type != "" && p.Type != "text" {
				return true
			}
		}
	}
	return false
}

// semanticRequestAllowed checks eligibility independent of prompt length.
func (s *semanticCache) semanticRequestAllowed(in SemanticInput) bool {
	if limit := s.opts.MaxTemperature; limit != nil {
		t := in.Parameters.Temperature
		if t == nil || !(*t >= 0 && *t <= *limit) {
			return false
		}
	}
	if len(in.Parameters.Tools) > 0 {
		return false
	}
	temporalGuard := temporalQuestion
	if s.opts.Reranker.Equivalence {
		temporalGuard = equivalenceTemporalQuestion
	}
	if !s.opts.SingleTurnOnly {
		if in.Parameters.HasToolChoice() || in.Parameters.hasLegacyTools() {
			return false
		}
		if !s.opts.SkipTemporal {
			temporalGuard = nil
		}
		_, ok := semanticMultiTurnScope(in.NormalizedMessages, temporalGuard)
		return ok
	}
	var messages []struct {
		Role         string          `json:"role"`
		Content      json.RawMessage `json:"content"`
		ToolCalls    json.RawMessage `json:"tool_calls"`
		FunctionCall json.RawMessage `json:"function_call"`
	}
	if json.Unmarshal(in.NormalizedMessages, &messages) != nil {
		return false
	}
	user := false
	for _, m := range messages {
		if len(m.ToolCalls) != 0 || len(m.FunctionCall) != 0 {
			return false
		}
		var text string
		if len(m.Content) == 0 || m.Content[0] != '"' || json.Unmarshal(m.Content, &text) != nil {
			return false
		}
		switch m.Role {
		case "system", "developer":
			if user {
				return false
			}
		case "user":
			if user || strings.TrimSpace(text) == "" || s.opts.SkipTemporal && temporalGuard.MatchString(text) {
				return false
			}
			user = true
		default:
			return false
		}
	}
	return user
}

// Isolation hashes complete role-framed instructions, including content beyond
// the scoring context window. Concatenated text cannot alias message boundaries.
func semanticExactPromptScope(normalized []byte) string {
	var messages []struct {
		Role    string
		Content json.RawMessage
	}
	digest := sha256.New()
	if json.Unmarshal(normalized, &messages) == nil {
		for _, msg := range messages {
			if msg.Role == "system" || msg.Role == "developer" {
				writeSemanticRerankKey(digest, msg.Role)
				writeSemanticRerankKey(digest, string(msg.Content))
			}
		}
	}
	return hex.EncodeToString(digest.Sum(nil)[:16])
}

func semanticCandidateAllowed(opts SemanticOptions, query, candidate semanticEntry, cosine float64) bool {
	return semanticCandidateAllowedAt(opts, query, candidate, cosine, opts.MinCosine)
}

func semanticCandidateAllowedAt(opts SemanticOptions, query, candidate semanticEntry, cosine, floor float64) bool {
	if cosine < floor || len(candidate.Question) > opts.questionByteLimit() ||
		opts.strictCompletion && !completeStopAnswer(candidate.Value) ||
		opts.Reranker.Equivalence && len(query.Question)+len(candidate.Question) > maxEquivalencePairBytes {
		return false
	}
	return semanticLengthAllowedForMode(query.Question, candidate.Question, opts.MinLengthRatio, opts.MaxLengthRatio, opts.retrieval().Multilingual)
}

func semanticLengthAllowed(query, candidate string, minRatio, maxRatio float64) bool {
	return semanticLengthAllowedForMode(query, candidate, minRatio, maxRatio, false)
}

func semanticLengthAllowedForMode(query, candidate string, minRatio, maxRatio float64, multilingual bool) bool {
	if minRatio == 0 && maxRatio == 0 {
		return true
	}
	queryLength, candidateLength := utf8.RuneCountInString(query), utf8.RuneCountInString(candidate)
	if multilingual {
		if q, c, across := semanticCrossScriptLengths(query, candidate); across {
			queryLength, candidateLength = q, c
		}
	}
	if queryLength == 0 {
		return false
	}
	ratio := float64(candidateLength) / float64(queryLength)
	return (minRatio == 0 || ratio >= minRatio) && (maxRatio == 0 || ratio <= maxRatio)
}

func semanticCrossScriptLengths(a, b string) (int, int, bool) {
	units := func(text string) (int, bilingual.Signature) {
		var length int
		var scripts bilingual.Signature
		for _, r := range text {
			switch {
			case unicode.Is(unicode.Han, r):
				scripts.Han = true
				length += 3
			case unicode.Is(unicode.Latin, r):
				scripts.Latin = true
				length++
			case unicode.IsLetter(r), unicode.IsDigit(r):
				length += 2
			}
		}
		return length, scripts
	}
	left, ls := units(a)
	right, rs := units(b)
	return left, right, ls.AcrossScripts(rs)
}
