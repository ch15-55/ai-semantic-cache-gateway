package api

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
)

const (
	cascadeRefusal       = "refusal"
	cascadeTruncated     = "truncated"
	cascadeEmpty         = "empty"
	cascadeUpstreamError = "upstream_error"
)

type cascadeUsage struct {
	Prompt     int `json:"prompt_tokens"`
	Completion int `json:"completion_tokens"`
}

type cascadeContent struct {
	Text         json.RawMessage `json:"content"`
	Refusal      string          `json:"refusal"`
	ToolCalls    json.RawMessage `json:"tool_calls"`
	FunctionCall json.RawMessage `json:"function_call"`
}

type cascadeAnswer struct {
	Choices []struct {
		Index   int            `json:"index"`
		Message cascadeContent `json:"message"`
		Delta   cascadeContent `json:"delta"`
		Finish  string         `json:"finish_reason"`
	} `json:"choices"`
	Usage *cascadeUsage   `json:"usage"`
	Error json.RawMessage `json:"error"`
}

type cascadeChoice struct {
	text     strings.Builder
	visible  int
	toolCost int
	finished bool
}

type cascadeCheck struct {
	reason    string
	usage     *cascadeUsage
	generated int
}

func (c *cascadeChoice) add(content cascadeContent, finish string, rule *config.CascadeRule) string {
	text := cascadeText(content.Text)
	if text != "" {
		c.text.WriteString(text)
		for _, r := range text {
			if !unicode.IsSpace(r) {
				c.visible++
			}
		}
	}
	for _, raw := range []json.RawMessage{content.ToolCalls, content.FunctionCall} {
		raw = bytes.TrimSpace(raw)
		if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) && !bytes.Equal(raw, []byte("[]")) && !bytes.Equal(raw, []byte("{}")) {
			c.toolCost += len(raw)/4 + 1
		}
	}
	c.finished = c.finished || finish != ""
	switch {
	case strings.TrimSpace(content.Refusal) != "" || finish == "content_filter" ||
		rule != nil && text != "" && rule.Refuses(c.text.String()):
		c.toolCost += estimate.TextTokens(content.Refusal)
		return cascadeRefusal
	case finish == "length":
		return cascadeTruncated
	case c.finished && !c.hasOutput():
		return cascadeEmpty
	}
	return ""
}

func (c *cascadeChoice) hasOutput() bool { return c.visible > 0 || c.toolCost > 0 }

func (c *cascadeChoice) tokens() int { return estimate.TextTokens(c.text.String()) + c.toolCost }

func cascadeText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var joined strings.Builder
	for _, part := range parts {
		joined.WriteString(part.Text)
	}
	return joined.String()
}

func checkCascadeJSON(body []byte, rule *config.CascadeRule, expected int) cascadeCheck {
	var result cascadeAnswer
	if len(bytes.TrimSpace(body)) == 0 {
		return cascadeCheck{reason: cascadeEmpty}
	}
	if json.Unmarshal(body, &result) != nil || cascadeHasError(result.Error) {
		return cascadeCheck{reason: cascadeUpstreamError}
	}
	check := cascadeCheck{usage: result.Usage}
	if len(result.Choices) < expected {
		check.reason = cascadeEmpty
	}
	for _, choice := range result.Choices {
		var seen cascadeChoice
		reason := seen.add(choice.Message, choice.Finish, rule)
		if reason == "" && !seen.hasOutput() {
			reason = cascadeEmpty
		}
		if check.reason == "" || reason == cascadeRefusal || check.reason == cascadeEmpty && reason == cascadeTruncated {
			check.reason = reason
		}
		check.generated += seen.tokens()
	}
	return check
}

func cascadeHasError(raw json.RawMessage) bool { return len(raw) != 0 && string(raw) != "null" }
