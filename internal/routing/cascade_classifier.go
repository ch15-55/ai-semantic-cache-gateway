package routing

import (
	"bytes"
	"encoding/json"
	"strings"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
)

const (
	CascadeFast   = "fast"
	CascadeStrong = "strong"
)

type CascadeInput struct {
	Messages       json.RawMessage
	Tools          json.RawMessage
	ToolChoice     json.RawMessage
	ResponseFormat json.RawMessage
	Override       string
}

type CascadeFeatures struct {
	PromptTokens       int  `json:"prompt_tokens"`
	Turns              int  `json:"turns"`
	CodeFence          bool `json:"code_fence"`
	TechnicalReasoning bool `json:"technical_reasoning"`
	MultiStep          bool `json:"multi_step"`
	StructuredOutput   bool `json:"structured_output"`
	Tools              bool `json:"tools"`
}

type CascadeDecision struct {
	Tier        string
	TargetModel string
	Score       float64
	Reason      string
	Features    CascadeFeatures
}

var cascadeTechnical = cascadeKeywords{
	phrases: []string{"证明", "推导", "重构", "调试", "编程", "代码", "时间复杂度", "算法", "系统设计", "系统架构", "数学归纳"},
	words: []string{"sql", "debug", "implement", "refactor", "algorithm", "prove", "derive", "recurrence",
		"time complexity", "system design", "system architecture", "mathematical proof",
		"write code", "write a function", "write the function", "write a program", "write the program"},
}

var cascadeMultiStep = cascadeKeywords{
	phrases: []string{"逐步推理", "分步推导", "多步推理", "逐步分析", "一步一步"},
	words:   []string{"step by step", "step-by-step", "multi-step", "multi step", "reason through"},
}

type cascadeKeywords struct{ phrases, words []string }

func (k cascadeKeywords) matches(text string) bool {
	for _, phrase := range k.phrases {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	for _, word := range k.words {
		for start := 0; start < len(text); {
			i := strings.Index(text[start:], word)
			if i < 0 {
				break
			}
			i += start
			end := i + len(word)
			if (i == 0 || !cascadeWordByte(text[i-1])) && (end == len(text) || !cascadeWordByte(text[end])) {
				return true
			}
			start = end
		}
	}
	return false
}

func cascadeWordByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_'
}

// ClassifyCascade uses only request content and the selected rule.
func ClassifyCascade(rule *config.CascadeRule, in CascadeInput) CascadeDecision {
	f := cascadeFeatures(in)
	score := 0.25*min(1, float64(f.PromptTokens)/float64(max(1, rule.LongPromptTokens))) +
		0.09*float64(min(3, max(0, f.Turns-1)))
	if f.CodeFence {
		score += 0.56
	}
	if f.TechnicalReasoning {
		score += 0.58
	}
	if f.MultiStep {
		score += 0.55
	}
	if f.StructuredOutput {
		score += 0.56
	}
	if f.Tools {
		score += 0.15
	}
	d := CascadeDecision{Tier: CascadeFast, TargetModel: rule.FastModel,
		Score: min(1, score), Reason: "simple", Features: f}
	strong := func(reason string) CascadeDecision {
		d.Tier, d.TargetModel, d.Reason = CascadeStrong, rule.StrongModel, reason
		return d
	}
	override := strings.ToLower(strings.TrimSpace(in.Override))
	switch {
	case rule.AllowHeaderOverride && override == CascadeFast:
		d.Reason = "header_fast"
	case rule.AllowHeaderOverride && override == CascadeStrong:
		return strong("header_strong")
	case f.PromptTokens > rule.LongPromptTokens:
		return strong("long_prompt")
	case rule.EscalateOnTools && f.Tools:
		return strong("tools")
	case d.Score >= rule.ComplexityThreshold:
		return strong("complexity")
	}
	return d
}

func cascadeFeatures(in CascadeInput) CascadeFeatures {
	f := CascadeFeatures{
		PromptTokens: 3,
		Tools:        cascadeJSONPresent(in.Tools) || len(in.ToolChoice) != 0,
	}
	if cascadeJSONPresent(in.ResponseFormat) {
		var format struct{ Type string }
		f.StructuredOutput = json.Unmarshal(in.ResponseFormat, &format) != nil || format.Type != "text"
		f.PromptTokens += len(in.ResponseFormat)/4 + 1
	}
	if cascadeJSONPresent(in.Tools) {
		f.PromptTokens += len(in.Tools)/4 + 1
	}
	var messages []struct {
		Role      string          `json:"role"`
		Content   json.RawMessage `json:"content"`
		ToolCalls json.RawMessage `json:"tool_calls"`
	}
	if json.Unmarshal(in.Messages, &messages) != nil {
		f.PromptTokens += len(in.Messages)/2 + 1
		return f
	}
	for _, m := range messages {
		f.PromptTokens += 4
		if m.Role == "user" {
			f.Turns++
		}
		if cascadeJSONPresent(m.ToolCalls) {
			f.PromptTokens += len(m.ToolCalls)/4 + 1
		}
		var text string
		if json.Unmarshal(m.Content, &text) == nil {
			f.addText(text)
			continue
		}
		var parts []struct {
			Text     string          `json:"text"`
			ImageURL json.RawMessage `json:"image_url"`
		}
		if json.Unmarshal(m.Content, &parts) != nil {
			f.PromptTokens += len(m.Content)/4 + 1
			continue
		}
		for _, part := range parts {
			f.addText(part.Text)
			if cascadeJSONPresent(part.ImageURL) {
				f.PromptTokens += 256
			}
		}
	}
	return f
}

func (f *CascadeFeatures) addText(text string) {
	f.PromptTokens += estimate.TextTokens(text)
	f.CodeFence = f.CodeFence || strings.Contains(text, "```")
	if !f.TechnicalReasoning || !f.MultiStep {
		lower := strings.ToLower(text)
		f.TechnicalReasoning = f.TechnicalReasoning || cascadeTechnical.matches(lower)
		f.MultiStep = f.MultiStep || cascadeMultiStep.matches(lower)
	}
}

func cascadeJSONPresent(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && !bytes.Equal(raw, []byte("null")) &&
		!(raw[0] == '[' && raw[len(raw)-1] == ']' && len(bytes.TrimSpace(raw[1:len(raw)-1])) == 0)
}
