package routing

import (
	"encoding/json"
	"strings"
	"testing"

	"maas-smart-gateway/internal/config"
)

func cascadeInput(text string) CascadeInput {
	encoded, _ := json.Marshal(text)
	return CascadeInput{Messages: json.RawMessage(`[{"role":"user","content":` + string(encoded) + `}]`)}
}

func TestCascadeClassifier(t *testing.T) {
	rule := config.DefaultCascadeRule()
	rule.FastModel, rule.StrongModel = "small", "large"
	for _, tc := range []struct {
		name, text, tools, choice, format, override, want string
	}{
		{name: "simple", text: "What is the capital of France?", want: "simple"},
		{name: "Chinese", text: "请证明这个命题", want: "complexity"},
		{name: "English", text: "Implement a group query", want: "complexity"},
		{name: "word boundary", text: "Name a proofreader and a debugger", want: "simple"},
		{name: "SQL", text: "Find the cause in this SQL", want: "complexity"},
		{name: "fence", text: "Look at ```x=1```", want: "complexity"},
		{name: "multi step", text: "Explain step by step", want: "complexity"},
		{name: "structured", text: "hello", format: `{"type":"json_schema"}`, want: "complexity"},
		{name: "text format", text: "hello", format: `{"type":"text"}`, want: "simple"},
		{name: "tools", text: "hello", tools: `[{"type":"function"}]`, want: "tools"},
		{name: "empty list", text: "hello", tools: `[ ]`, want: "simple"},
		{name: "choice", text: "hello", choice: `"required"`, want: "tools"},
		{name: "long over tools", text: strings.Repeat("甲", 2049), tools: `[{"type":"function"}]`, want: "long_prompt"},
		{name: "fast before long", text: strings.Repeat("a", 10000), override: " FAST ", want: "header_fast"},
		{name: "strong override", text: "hello", override: "strong", want: "header_strong"},
		{name: "auto", text: "hello", override: "auto", want: "simple"},
		{name: "unknown override", text: "hello", override: "other", want: "simple"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := cascadeInput(tc.text)
			in.Tools, in.ToolChoice = json.RawMessage(tc.tools), json.RawMessage(tc.choice)
			in.ResponseFormat, in.Override = json.RawMessage(tc.format), tc.override
			d := ClassifyCascade(&rule, in)
			wantTier, wantModel := CascadeStrong, "large"
			if tc.want == "simple" || tc.want == "header_fast" {
				wantTier, wantModel = CascadeFast, "small"
			}
			if d.Reason != tc.want || d.Tier != wantTier || d.TargetModel != wantModel || d.Score < 0 || d.Score > 1 {
				t.Fatalf("decision %+v, want %s %s", d, wantTier, tc.want)
			}
		})
	}
}

func TestCascadeClassifierThresholdAndFeatureBoundaries(t *testing.T) {
	r := config.DefaultCascadeRule()
	input := cascadeInput("abcd")
	r.LongPromptTokens = 8
	if got := ClassifyCascade(&r, input); got.Features.PromptTokens != 8 || got.Reason != "simple" {
		t.Fatalf("equal long boundary: %+v", got)
	}
	r.ComplexityThreshold = ClassifyCascade(&r, input).Score
	if got := ClassifyCascade(&r, input); got.Reason != "complexity" {
		t.Fatalf("equal score boundary: %+v", got)
	}
	r.ComplexityThreshold, r.LongPromptTokens = .55, 100
	r.AllowHeaderOverride, r.EscalateOnTools = false, false
	input.Override, input.ToolChoice = "strong", json.RawMessage(`"required"`)
	if got := ClassifyCascade(&r, input); got.Reason != "simple" || !got.Features.Tools {
		t.Fatalf("disabled overrides: %+v", got)
	}
	input.Messages = json.RawMessage(`[{"role":"user","content":"one"},{"role":"assistant","content":"two"},{"role":"user","content":[{"type":"text","text":"three"},{"type":"image_url","image_url":{"url":"mock"}}]}]`)
	if got := ClassifyCascade(&r, input); got.Reason != "long_prompt" || got.Features.Turns != 2 {
		t.Fatalf("conversation and image features: %+v", got)
	}
}

func BenchmarkCascadeClassifier(b *testing.B) {
	rule := config.DefaultCascadeRule()
	for _, tc := range []struct{ name, text string }{
		{"simple", "What is the capital of France?"},
		{"complex", "请证明递推式的时间复杂度，并逐步推理"},
		{"long", strings.Repeat("在新的章节中补充上下文。", 280)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			in := cascadeInput(tc.text)
			b.ReportAllocs()
			for b.Loop() {
				_ = ClassifyCascade(&rule, in)
			}
		})
	}
}
