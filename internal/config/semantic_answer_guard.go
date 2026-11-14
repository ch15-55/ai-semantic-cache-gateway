package config

import "errors"

// SemanticAnswerGuardConfig bounds independent checks before cache admission
// and replay. It does not certify arbitrary model factual correctness.
type SemanticAnswerGuardConfig struct {
	Enabled        bool  `yaml:"enabled"`
	MaxAnswerBytes int64 `yaml:"max_answer_bytes"`
}

func (c *SemanticCacheConfig) validateAnswerGuard() error {
	g := c.AnswerGuard
	limit := c.MaxResponseBytes
	if limit == 0 {
		limit = 64 << 20
	} // Existing M0/M8 response-limit contract.
	if g.MaxAnswerBytes < 0 {
		return errors.New("cache.l3.answer_guard.max_answer_bytes cannot be negative")
	}
	if g.Enabled && (!c.Enabled || c.Mode != "enforce" || g.MaxAnswerBytes <= 0 || g.MaxAnswerBytes > limit) {
		return errors.New("cache.l3.answer_guard requires enforce L3 and a positive bound within max_response_bytes")
	}
	return nil
}
