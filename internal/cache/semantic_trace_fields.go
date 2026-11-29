package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
	"time"
)

// This is a diagnostic wire-format truncation bound, not a cache/query budget.
const semanticDiagnosticWireLimit = 128

func semanticDiagnosticDigest(value any) string {
	body, err := json.Marshal(value)
	if err != nil {
		body = []byte("UNKNOWN_UNENCODABLE")
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func semanticDiagnosticCode(value string) bool {
	if len(value) == 0 || len(value) > 80 {
		return false
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-' && r != '.' {
			return false
		}
	}
	return true
}

func semanticDiagnosticOpaque(value any, key string, private bool) any {
	switch key {
	case "top1_id", "top2_id", "profile_id", "id", "actual_point_id":
		if value == nil {
			return nil
		}
		if text, ok := value.(string); ok && text == "" {
			return ""
		}
		return semanticDiagnosticDigest(value)
	case "stage1_has_id":
		if value == nil {
			return nil
		}
		ids, ok := value.([]string)
		if !ok {
			return map[string]any{"status": "UNKNOWN_ID_LIST", "observed": false}
		}
		n := min(len(ids), semanticDiagnosticWireLimit)
		out := make([]string, n)
		for i := range out {
			if ids[i] != "" {
				out[i] = semanticDiagnosticDigest(ids[i])
			}
		}
		if n < len(ids) {
			return map[string]any{"items": out, "truncated": true, "omitted": len(ids) - n}
		}
		return out
	case "tenant", "model", "model_revision", "knowledge_revision", "collection", "embedding_model", "slots", "question", "answer", "evidence", "session", "context":
		private = true
	}
	if private {
		return semanticDiagnosticDigest(value)
	}
	switch v := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, json.Number:
		return value
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return map[string]any{"status": "UNKNOWN_NONFINITE", "observed": false}
		}
		return v
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return map[string]any{"status": "UNKNOWN_NONFINITE", "observed": false}
		}
		return v
	case string:
		if v == "" {
			return v
		}
		if len(v) == 64 {
			if _, err := hex.DecodeString(v); err == nil {
				return v
			}
		}
		switch key {
		case "stage", "status", "outcome", "reason", "site", "subgate", "path", "kind", "verdict", "mode", "raw_order_kind":
			if semanticDiagnosticCode(v) {
				return v
			}
		}
		return semanticDiagnosticDigest(v)
	case map[string]string:
		out := make(map[string]string, len(v))
		for k, item := range v {
			out[k] = semanticDiagnosticOpaque(item, k, false).(string)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			if k == "actual_point_id" || k == "id" {
				if text, ok := item.(string); ok {
					out[k+"_sha256"] = semanticDiagnosticDigest(text)
					out[k] = nil
					continue
				}
			}
			if k == "stage1_has_id" {
				out["stage1_has_id_sha256"] = semanticDiagnosticOpaque(item, k, false)
				out[k] = nil
				continue
			}
			out[k] = semanticDiagnosticOpaque(item, k, false)
		}
		return out
	case []map[string]any:
		items := make([]any, min(len(v), semanticDiagnosticWireLimit))
		for i := range items {
			items[i] = v[i]
		}
		out := semanticDiagnosticOpaque(items, key, false)
		if len(items) < len(v) {
			return map[string]any{"items": out, "truncated": true, "omitted": len(v) - len(items)}
		}
		return out
	case []string:
		items := make([]any, min(len(v), semanticDiagnosticWireLimit))
		for i := range items {
			items[i] = v[i]
		}
		out := semanticDiagnosticOpaque(items, key, false)
		if len(items) < len(v) {
			return map[string]any{"items": out, "truncated": true, "omitted": len(v) - len(items)}
		}
		return out
	case []any:
		n := len(v)
		if n > semanticDiagnosticWireLimit {
			n = semanticDiagnosticWireLimit
		}
		out := make([]any, n)
		for i := range out {
			out[i] = semanticDiagnosticOpaque(v[i], key, false)
		}
		if n < len(v) {
			return map[string]any{"items": out, "truncated": true, "omitted": len(v) - n}
		}
		return out
	default:
		body, err := json.Marshal(value)
		if err != nil {
			return map[string]any{"status": "UNKNOWN_UNENCODABLE", "observed": false}
		}
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		var normalized any
		if decoder.Decode(&normalized) != nil {
			return map[string]any{"status": "UNKNOWN_UNENCODABLE", "observed": false}
		}
		return semanticDiagnosticOpaque(normalized, key, false)
	}
}

func semanticDiagnosticFields(fields map[string]any) map[string]any {
	return semanticDiagnosticOpaque(fields, "", false).(map[string]any)
}

func semanticDiagnosticCandidate(q, e semanticEntry, id string, rank int, decoded bool, now time.Time) map[string]any {
	row := map[string]any{"point_id_sha256": semanticDiagnosticDigest(id), "raw_rank": rank,
		"raw_rank_known": rank > 0, "payload_decoded": decoded, "eligible": false}
	if !decoded {
		row["status"] = "payload_decode_rejected"
		row["expiry_pass"], row["seven_scope_match"] = nil, nil
		return row
	}
	checks := map[string]bool{"tenant_scope": q.TenantScope == e.TenantScope, "model_scope": q.ModelScope == e.ModelScope,
		"revision_scope": q.RevisionScope == e.RevisionScope, "knowledge_scope": q.KnowledgeScope == e.KnowledgeScope,
		"constraint_scope": q.ConstraintScope == e.ConstraintScope, "extra_scope": q.ExtraScope == e.ExtraScope,
		"prompt_scope": q.PromptScope == e.PromptScope}
	row["seven_scope_match"], row["profile_scope_values"] = checks, semanticEvidenceScopes(e)
	row["expiry_pass"] = e.ExpiresAt.After(now)
	row["seven_scope_check_executed"] = e.ExpiresAt.After(now)
	row["expires_unix_ns"] = e.ExpiresAt.UnixNano()
	row["slots_sha256"] = semanticDiagnosticDigest(e.Slots)
	row["profile_session_empty"], row["profile_evidence_empty"], row["profile_task_context_free"] = e.Session == "", e.Evidence == "", e.taskContextFree
	row["status"] = "eligible_returned"
	if !e.ExpiresAt.After(now) {
		row["status"] = "expired_rejected"
		row["seven_scope_match"] = nil
	} else if !sameSemanticFence(q, e) {
		row["status"] = "fence_rejected"
	} else {
		row["eligible"] = true
	}
	return row
}

func semanticDiagnosticSearch(q semanticEntry, rows []map[string]any, returned int, order string, now time.Time) {
	if q.diagnostic == nil {
		return
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if row["eligible"] == true {
			ids = append(ids, semanticDiagnosticDigest(map[string]any{"point_id_sha256": row["point_id_sha256"], "profile_payload_sha256": row["profile_payload_sha256"]}))
		}
	}
	sort.Strings(ids)
	q.diagnostic.Add("store_candidates", map[string]any{"path": q.diagnosticPath,
		"query_scope_values": semanticEvidenceScopes(q), "as_of_unix_ns": now.UnixNano(),
		"raw_order_kind": order, "raw_returned_count": returned, "captured_count": len(rows), "truncated": returned > len(rows), "candidates": rows,
		"global_unfiltered_rank_known":  false,
		"eligible_returned_point_count": len(ids), "eligible_returned_pointset_sha256": semanticDiagnosticDigest(ids),
		"eligible_returned_pointset_complete": returned == len(rows),
		"whole_scope_universe_complete":       false, "fence_rejected_counter_includes_payload_decode": true})
}

func semanticDiagnosticReject(trace *SemanticTrace, path, subgate string) {
	if trace != nil {
		trace.Add("reuse_gate", map[string]any{"path": path, "outcome": "REJECT", "site": "evaluateReuse", "subgate": subgate})
	}
}

func semanticDiagnosticCandidateIDs(candidates []semanticCandidate) []string {
	ids := make([]string, min(len(candidates), semanticDiagnosticWireLimit))
	for i := range ids {
		ids[i] = semanticDiagnosticDigest(candidates[i].entry.ID)
	}
	return ids
}
