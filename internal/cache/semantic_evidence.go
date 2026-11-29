// 模块边界声明
// 职责 语义阶段诊断、候选及写回留证。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"time"
)

// SemanticTrace is a request-local, opt-in L3 decision record. Values are
// restricted to test namespaces by the M11 observer and never include vectors.
type SemanticTrace struct {
	Stages []map[string]any `json:"stages"`
}

func (t *SemanticTrace) Add(stage string, fields map[string]any) {
	if t == nil {
		return
	}
	if len(t.Stages) >= semanticDiagnosticWireLimit {
		if len(t.Stages) > 0 {
			t.Stages[len(t.Stages)-1]["truncated"] = true
		}
		return
	}
	event := map[string]any{"stage": stage, "diagnostic_version": 2}
	for k, v := range semanticDiagnosticFields(fields) {
		event[k] = v
	}
	t.Stages = append(t.Stages, event)
}

func semanticEvidenceScopes(e semanticEntry) map[string]string {
	return map[string]string{"tenant_scope": e.TenantScope, "model_scope": e.ModelScope, "revision_scope": e.RevisionScope, "knowledge_scope": e.KnowledgeScope, "constraint_scope": e.ConstraintScope, "extra_scope": e.ExtraScope, "prompt_scope": e.PromptScope}
}

func semanticEvidenceHash(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

func semanticEvidenceTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UnixNano()
}

// This observes the entry actually selected by the existing decision. It does
// not recheck eligibility or modify an ID, fence, answer, or query result.
func recordSemanticSourceSelected(trace *SemanticTrace, query, selected semanticEntry) {
	if trace == nil {
		return
	}
	observed := time.Now()
	var sessionDigest any
	sessionObserved := query.Session != "" && selected.Session != ""
	if sessionObserved {
		sessionDigest = semanticEvidenceHash([]byte(selected.Session))
	}
	var unexpired any
	if !selected.ExpiresAt.IsZero() {
		unexpired = selected.ExpiresAt.After(observed)
	}
	trace.Add("source_selected", map[string]any{
		"actual_point_id": selected.ID, "value_sha256": semanticEvidenceHash(selected.Value), "value_bytes": len(selected.Value),
		"stored_at_unix_ns": semanticEvidenceTime(selected.StoredAt), "expires_at_unix_ns": semanticEvidenceTime(selected.ExpiresAt),
		"query_scopes": semanticEvidenceScopes(query), "selected_scopes": semanticEvidenceScopes(selected),
		"snapshot_check_unix_ns": observed.UnixNano(), "unexpired_at_snapshot": unexpired,
		"eligibility_check_time_observed": false, "eligibility_checked_at_unix_ns": nil,
		"selected_session_observed": sessionObserved, "selected_session_sha256": sessionDigest,
		"session_observation_note": "decoded nonempty session only; an empty/omitted payload field is not inferred",
	})
}

func (s *semanticCache) profileEnqueueEvidence(in SemanticInput, value []byte) map[string]any {
	if in.Diagnostic == nil {
		return nil
	}
	observed := time.Now()
	input, _, _ := s.entryBaseFrom(in, s.opts.AnswerGuard.Enabled)
	return map[string]any{"full_value_sha256": semanticEvidenceHash(value), "value_bytes": len(value),
		"value_available_before_queue_unix_ns": observed.UnixNano(), "queue_input_scopes": semanticEvidenceScopes(input),
		"scope_provenance": "submitted input via existing semanticEntryFrom; not a persisted profile",
		"accepted":         nil, "persisted": nil, "visible": nil, "actual_point_id": nil}
}

func recordSemanticProfileEnqueue(trace *SemanticTrace, evidence map[string]any, accepted bool) {
	if trace == nil || evidence == nil {
		return
	}
	evidence["accepted"] = accepted
	evidence["queue_result_observed_unix_ns"] = time.Now().UnixNano()
	evidence = semanticDiagnosticFields(evidence)
	// M11 already holds a slice view from LookupSemantic. Update an existing
	// request-local map so the later synchronous Store observation is visible
	// without changing that view's length. Background workers never write here.
	for i := len(trace.Stages) - 1; i >= 0; i-- {
		if trace.Stages[i]["stage"] == "final" {
			trace.Stages[i]["profile_enqueue"] = evidence
			return
		}
	}
	if len(trace.Stages) > 0 && trace.Stages[len(trace.Stages)-1] != nil {
		trace.Stages[len(trace.Stages)-1]["profile_enqueue"] = evidence
		return
	}
	trace.Add("profile_enqueue", evidence)
}

func stage1VerdictName(v stage1Verdict) string {
	switch v {
	case stage1DefiniteMiss:
		return "reject"
	case stage1Candidates:
		return "candidates"
	default:
		return "escalate"
	}
}

func vectorDigest(v []float64) string {
	h := sha256.New()
	var b [8]byte
	for _, f := range v {
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
		_, _ = h.Write(b[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func semanticCandidateTrace(q semanticEntry, items []semanticEntry) []map[string]any {
	out := make([]map[string]any, 0, len(items))
	for _, e := range items {
		out = append(out, map[string]any{"id": e.ID, "dense_score": e.DenseScore, "expires_at": e.ExpiresAt.UTC().Format(time.RFC3339Nano), "scope": map[string]any{"tenant": map[string]any{"query": q.TenantScope, "profile": e.TenantScope, "match": q.TenantScope == e.TenantScope}, "model": map[string]any{"query": q.ModelScope, "profile": e.ModelScope, "match": q.ModelScope == e.ModelScope}, "revision": map[string]any{"query": q.RevisionScope, "profile": e.RevisionScope, "match": q.RevisionScope == e.RevisionScope}, "knowledge": map[string]any{"query": q.KnowledgeScope, "profile": e.KnowledgeScope, "match": q.KnowledgeScope == e.KnowledgeScope}, "constraint": map[string]any{"query": q.ConstraintScope, "profile": e.ConstraintScope, "match": q.ConstraintScope == e.ConstraintScope}, "extra": map[string]any{"query": q.ExtraScope, "profile": e.ExtraScope, "match": q.ExtraScope == e.ExtraScope}, "system_prompt": map[string]any{"query": q.PromptScope, "profile": e.PromptScope, "match": q.PromptScope == e.PromptScope}}, "slots": e.Slots})
	}
	return out
}

func semanticScoreTrace(c []semanticCandidate) []map[string]any {
	out := make([]map[string]any, 0, len(c))
	for _, x := range c {
		out = append(out, map[string]any{"id": x.entry.ID, "semantic": x.semantic, "rerank": x.rerank, "fused": x.score, "rerank_raw": x.logit})
	}
	return out
}

func semanticSlotTrace(q semanticEntry, c []semanticCandidate) []map[string]any {
	out := make([]map[string]any, 0, len(c))
	for _, x := range c {
		mismatch := semanticSlotMismatch(q.Slots, x.entry.Slots)
		reason := "match"
		switch mismatch {
		case semanticSlotValueConflict:
			reason = "value_conflict"
		case semanticSlotMissing:
			reason = "one_sided_missing"
		case semanticSlotNegationConflict:
			reason = "negation_conflict"
		}
		out = append(out, map[string]any{"id": x.entry.ID, "profile_slots": x.entry.Slots, "match": mismatch == semanticSlotMatch, "reason": reason})
	}
	return out
}

func semanticSecondID(c []semanticCandidate) string {
	if len(c) < 2 {
		return ""
	}
	return c[1].entry.ID
}

func semanticEvidenceChunks(text string, chunkTokens, overlapTokens int) []string {
	if text == "" || chunkTokens <= 0 {
		return nil
	}
	runes := []rune(text)
	size, overlap := chunkTokens*4, overlapTokens*4
	if len(runes) <= size {
		return []string{text}
	}
	step := size - overlap
	out := make([]string, 0, (len(runes)+step-1)/step)
	for start := 0; start < len(runes); start += step {
		end := start + size
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, string(runes[start:end]))
		if end == len(runes) {
			break
		}
	}
	return out
}
