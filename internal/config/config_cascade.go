package config

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
)

type CascadeConfig struct {
	Enabled bool          `yaml:"enabled"`
	Rules   []CascadeRule `yaml:"rules"`
}

type CascadeRule struct {
	EntryModel              string   `yaml:"entry_model"`
	FastModel               string   `yaml:"fast_model"`
	StrongModel             string   `yaml:"strong_model"`
	ComplexityThreshold     float64  `yaml:"complexity_threshold"`
	LongPromptTokens        int      `yaml:"long_prompt_tokens"`
	EscalateOnTools         bool     `yaml:"escalate_on_tools"`
	EscalateOnLowConfidence bool     `yaml:"escalate_on_low_confidence"`
	StreamPrebufferChars    int      `yaml:"stream_prebuffer_chars"`
	RefusalPatterns         []string `yaml:"refusal_patterns"`
	FastCostPer1KTokens     float64  `yaml:"fast_cost_per_1k_tokens"`
	StrongCostPer1KTokens   float64  `yaml:"strong_cost_per_1k_tokens"`
	AllowHeaderOverride     bool     `yaml:"allow_header_override"`
	refusals                []*regexp.Regexp
}

func DefaultCascadeRule() CascadeRule {
	return CascadeRule{
		ComplexityThreshold: 0.55, LongPromptTokens: 2048,
		EscalateOnTools: true, EscalateOnLowConfidence: true,
		StreamPrebufferChars: 128, AllowHeaderOverride: true,
	}
}

// Decode through the parent decoder to preserve KnownFields on rules.
func (r *CascadeRule) UnmarshalYAML(unmarshal func(any) error) error {
	type rule CascadeRule
	defaults := rule(DefaultCascadeRule())
	if err := unmarshal(&defaults); err != nil {
		return err
	}
	*r = CascadeRule(defaults)
	return nil
}

func (c CascadeConfig) Rule(model string) *CascadeRule {
	if c.Enabled {
		for i := range c.Rules {
			if c.Rules[i].EntryModel == model {
				return &c.Rules[i]
			}
		}
	}
	return nil
}

func (c CascadeConfig) UsesTarget(model string) bool {
	if c.Enabled {
		for _, r := range c.Rules {
			if r.FastModel == model || r.StrongModel == model {
				return true
			}
		}
	}
	return false
}

func (c CascadeConfig) ValidateTargets(models []ModelConfig) error {
	if !c.Enabled {
		return nil
	}
	names := make(map[string]bool, len(models))
	for _, model := range models {
		names[model.Name] = true
	}
	for i, rule := range c.Rules {
		if !names[rule.FastModel] || !names[rule.StrongModel] || rule.FastModel == rule.StrongModel {
			return fmt.Errorf("routing.cascade.rules[%d] requires two distinct configured models", i)
		}
		if !validCascadeName(rule.FastModel) || !validCascadeName(rule.StrongModel) {
			return fmt.Errorf("routing.cascade.rules[%d] target names must be safe for HTTP headers", i)
		}
	}
	return nil
}

func (c *CascadeConfig) validate(models []ModelConfig) error {
	if !c.Enabled {
		return nil
	}
	if len(c.Rules) == 0 {
		return errors.New("routing.cascade.enabled requires at least one rule")
	}
	if err := c.ValidateTargets(models); err != nil {
		return err
	}
	seen := make(map[string]bool, len(c.Rules))
	for i := range c.Rules {
		r := &c.Rules[i]
		path := fmt.Sprintf("routing.cascade.rules[%d]", i)
		if !validCascadeName(r.EntryModel) || seen[r.EntryModel] {
			return fmt.Errorf("%s.entry_model must be non-empty, unique and safe for HTTP headers", path)
		}
		seen[r.EntryModel] = true
		if !(r.ComplexityThreshold > 0 && r.ComplexityThreshold <= 1) {
			return fmt.Errorf("%s.complexity_threshold must be in (0,1]", path)
		}
		if r.LongPromptTokens <= 0 || r.StreamPrebufferChars < 0 || r.StreamPrebufferChars > 65536 {
			return fmt.Errorf("%s requires positive long_prompt_tokens and stream_prebuffer_chars in [0,65536]", path)
		}
		if !validCascadeCost(r.FastCostPer1KTokens) || !validCascadeCost(r.StrongCostPer1KTokens) {
			return fmt.Errorf("%s token prices must be finite and non-negative", path)
		}
		patterns := make([]*regexp.Regexp, 0, len(r.RefusalPatterns))
		for j, pattern := range r.RefusalPatterns {
			compiled, err := regexp.Compile(pattern)
			if err != nil || compiled.MatchString("") {
				return fmt.Errorf("%s.refusal_patterns[%d] must be a valid non-empty match", path, j)
			}
			patterns = append(patterns, compiled)
		}
		r.refusals = patterns
	}
	return nil
}

func validCascadeName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name && strings.IndexFunc(name, func(r rune) bool {
		return r < 32 || r == 127
	}) < 0
}

func validCascadeCost(n float64) bool { return n >= 0 && !math.IsInf(n, 0) }

var defaultCascadeRefusal = regexp.MustCompile(`(?i)我无法确定|无法回答|无法确定|我不确定|不能回答|需要更强(?:的)?模型|无法提供(?:准确|可靠)的回答|\b(?:i (?:cannot|can't|can not|am unable to) (?:answer|determine)|i(?: am|['’]m) not (?:sure|certain)|(?:need|requires?) a stronger model)\b`)

// Refuses matches the built-in signals and the rule's compiled additions.
func (r *CascadeRule) Refuses(text string) bool {
	if defaultCascadeRefusal.MatchString(text) {
		return true
	}
	for _, re := range r.refusals {
		if re.MatchString(text) {
			return true
		}
	}
	return false
}
