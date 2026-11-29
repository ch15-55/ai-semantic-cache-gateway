package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"

	"errors"
	"sync/atomic"
)

type SemanticAnswerGuardOptions struct {
	Enabled        bool
	MaxAnswerBytes int64
}

// AnswerCacheDecision is a bounded content-admission result, not a certificate
// of arbitrary model factual correctness. Reasons never contain response text.
type AnswerCacheDecision struct {
	Allowed      bool
	MathVerified bool
	Reason       string
}

type SemanticAnswerGuardStats struct {
	Checked           int64 `json:"checked"`
	MathVerified      int64 `json:"math_verified"`
	SchemaOnly        int64 `json:"schema_only"`
	AdmissionRejected int64 `json:"admission_rejected"`
	ReplayRejected    int64 `json:"replay_rejected"`
}

type semanticAnswerGuardCounters struct {
	checked, proved, schema, admissionRejected, replayRejected atomic.Int64
}

func (o SemanticAnswerGuardOptions) validate(opts SemanticOptions) error {
	limit, err := semanticResponseLimit(opts.VectorStore.MaxResponseBytes)
	if err != nil {
		return err
	}
	if o.MaxAnswerBytes < 0 || o.Enabled && (!opts.Enabled || opts.Mode != "enforce" || o.MaxAnswerBytes <= 0 || o.MaxAnswerBytes > limit) {
		return errors.New("answer guard requires enforce L3 and a positive bounded response size")
	}
	return nil
}

func (s *semanticCache) answerGuardSnapshot() *SemanticAnswerGuardStats {
	if s == nil || !s.opts.AnswerGuard.Enabled && !s.opts.Reranker.Equivalence {
		return nil
	}
	c := &s.answerGuard
	return &SemanticAnswerGuardStats{Checked: c.checked.Load(), MathVerified: c.proved.Load(), SchemaOnly: c.schema.Load(), AdmissionRejected: c.admissionRejected.Load(), ReplayRejected: c.replayRejected.Load()}
}

func (s *semanticCache) guardAnswer(q, e semanticEntry, admission bool) AnswerCacheDecision {
	if s == nil {
		return AnswerCacheDecision{Allowed: true, Reason: "disabled"}
	}
	opts := s.opts.AnswerGuard
	if !opts.Enabled {
		if admission || !s.opts.Reranker.Equivalence {
			return AnswerCacheDecision{Allowed: true, Reason: "disabled"}
		}
		// The judge only checks question equivalence. Check the selected L3
		// answer independently without changing exact-cache admission policy.
		opts.MaxAnswerBytes = DefaultSemanticResponseMaxBytes
	}
	s.answerGuard.checked.Add(1)
	result := semanticCheckAnswer(q, e, opts)
	if result.MathVerified {
		s.answerGuard.proved.Add(1)
	}
	if result.Allowed && !result.MathVerified {
		s.answerGuard.schema.Add(1)
	}
	if !result.Allowed {
		if admission {
			s.answerGuard.admissionRejected.Add(1)
		} else {
			s.answerGuard.replayRejected.Add(1)
		}
	}
	return result
}

// AnswerGuardEnabled reports the immutable admission mode; nil is disabled.
func (o *Orchestrator) AnswerGuardEnabled() bool {
	return o != nil && o.semantic != nil && o.semantic.opts.AnswerGuard.Enabled
}

// ValidateCacheAnswer must precede Store/JoinHandle.Complete on an untrusted
// origin response. The HTTP caller still returns that original response.
func (o *Orchestrator) ValidateCacheAnswer(in SemanticInput, value []byte, contentType string) AnswerCacheDecision {
	toolScope := in.Extra[exactReadOnlyToolScope] == "v1"
	allowReasoning := o.AllowsReasoningCompletion()
	if toolScope && completeReadOnlyToolAnswer(value, in.Parameters.Tools, true, allowReasoning) {
		return AnswerCacheDecision{Allowed: true, Reason: "complete_readonly_tool_response"}
	}
	if (o.StrictCompletionEnabled() || toolScope) && !completeAnswerFor(value, o.AllowsLengthFinishReason(), allowReasoning) {
		return AnswerCacheDecision{Reason: "incomplete_response"}
	}
	if o == nil || o.semantic == nil || !o.semantic.opts.AnswerGuard.Enabled {
		return AnswerCacheDecision{Allowed: true, Reason: "disabled"}
	}
	q := o.semantic.entryFrom(in, false)
	e := q
	e.Value, e.ContentType = o.exactAnswerGuardValue(value), contentType
	return o.semantic.guardAnswer(q, e, true)
}

func (o *Orchestrator) cachedAnswerAllowed(in SemanticInput, entry *Entry) bool {
	if o == nil || o.semantic == nil || !o.semantic.opts.AnswerGuard.Enabled {
		return true
	}
	if entry == nil {
		return false
	}
	q := o.semantic.entryFrom(in, false)
	e := q
	e.Value, e.ContentType = o.exactAnswerGuardValue(entry.Value), entry.ContentType
	return o.semantic.guardAnswer(q, e, false).Allowed
}

func (o *Orchestrator) exactAnswerGuardValue(value []byte) []byte {
	stripped, hasReasoning := StripCompletionReasoning(value)
	if hasReasoning && o.reasoningCompletion && completeAnswerFor(value, o.allowLengthFinishReason, true) {
		return stripped
	}
	return value
}

func semanticCheckAnswer(q, e semanticEntry, opts SemanticAnswerGuardOptions) AnswerCacheDecision {
	if int64(len(e.Value)) > opts.MaxAnswerBytes {
		return AnswerCacheDecision{Reason: "answer_too_large"}
	}
	answer, complete := semanticReuseAnswerText(e)
	if !complete {
		return AnswerCacheDecision{Reason: "answer_envelope_unproved"}
	}
	result := AnswerCacheDecision{Allowed: true, Reason: "schema_only"}
	for i, task := range []semanticEntry{q, e} {
		if i == 1 && e.Question == q.Question {
			continue
		}
		if !semanticGuardOutputContract(task.Question, answer) {
			return AnswerCacheDecision{Reason: "answer_output_contract"}
		}
		if !task.taskContextFree || task.Session != "" || task.Evidence != "" {
			if legacyguard.DetectRectangle(task.Question) {
				return AnswerCacheDecision{Reason: "answer_context_unproved"}
			}
			continue
		}
		expected, known := semanticGuardRectangle(task.Question, task.disableTaskAST)
		if !known {
			continue
		}
		if expected == nil || !expected.Matches(answer) {
			return AnswerCacheDecision{Reason: "answer_math_unproved"}
		}
		result.MathVerified, result.Reason = true, "rectangle_verified"
	}
	return result
}

func semanticGuardRectangle(question string, disableAST ...bool) (*legacyguard.RectangleAnswer, bool) {
	return legacyguard.Rectangle(question, semanticSafetyQuestion, disableAST...)
}

func semanticGuardOutputContract(question, answer string) bool {
	return legacyguard.CheckGuardedOutput(question, answer)
}
