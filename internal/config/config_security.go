// 模块边界声明
// 职责 流式输出脱敏配置及规则校验。
// 接口文档 docs/interfaces/config.md

package config

import (
	"fmt"
	"regexp"
	"regexp/syntax"
)

type SecurityConfig struct {
	PIIRedaction PIIRedactionConfig `yaml:"pii_redaction"`
}

type PIIRedactionConfig struct {
	Enabled        bool            `yaml:"enabled"`
	Mode           string          `yaml:"mode"`
	LookbackRunes  int             `yaml:"lookback_runes"`
	CustomPatterns []PIICustomRule `yaml:"custom_patterns"`
}

type PIICustomRule struct {
	Name        string `yaml:"name"`
	Pattern     string `yaml:"pattern"`
	Replacement string `yaml:"replacement"`
}

func (c PIIRedactionConfig) EffectiveMode() string {
	if c.Mode == "" {
		return "mask"
	}
	return c.Mode
}

func (c PIIRedactionConfig) EffectiveLookback() int {
	if c.LookbackRunes == 0 {
		return 32
	}
	return c.LookbackRunes
}

var piiRuleName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,47}$`)

func (c PIIRedactionConfig) validate() error {
	if mode := c.EffectiveMode(); mode != "mask" && mode != "block" {
		return fmt.Errorf("security.pii_redaction.mode must be mask or block")
	}
	if c.LookbackRunes < 0 || c.LookbackRunes > 256 {
		return fmt.Errorf("security.pii_redaction.lookback_runes must be in [0,256]")
	}
	if len(c.CustomPatterns) > 16 {
		return fmt.Errorf("security.pii_redaction.custom_patterns supports up to 16 rules")
	}
	seen := map[string]bool{
		"phone": true, "id_card": true, "bank_card": true, "email": true,
		"api_key": true, "bearer_token": true, "private_key": true, "window_overflow": true,
	}
	for i, rule := range c.CustomPatterns {
		if !piiRuleName.MatchString(rule.Name) || seen[rule.Name] || len(rule.Pattern) > 512 || len(rule.Replacement) > 256 {
			return fmt.Errorf("security.pii_redaction.custom_patterns[%d] has an invalid or duplicate rule", i)
		}
		seen[rule.Name] = true
		re, err := syntax.Parse(rule.Pattern, syntax.Perl)
		if err != nil || piiNullable(re) {
			return fmt.Errorf("security.pii_redaction.custom_patterns[%d] requires a valid, non-empty RE2 match", i)
		}
		prog, err := syntax.Compile(re.Simplify())
		if err != nil || len(prog.Inst) > 2048 {
			return fmt.Errorf("security.pii_redaction.custom_patterns[%d] is too complex", i)
		}
	}
	return nil
}

func piiNullable(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpLiteral, syntax.OpCharClass, syntax.OpAnyChar, syntax.OpAnyCharNotNL, syntax.OpNoMatch:
		return false
	case syntax.OpCapture, syntax.OpPlus:
		return piiNullable(re.Sub[0])
	case syntax.OpRepeat:
		return re.Min == 0 || piiNullable(re.Sub[0])
	case syntax.OpConcat:
		for _, sub := range re.Sub {
			if !piiNullable(sub) {
				return false
			}
		}
		return true
	case syntax.OpAlternate:
		for _, sub := range re.Sub {
			if piiNullable(sub) {
				return true
			}
		}
		return false
	default:
		return true
	}
}
