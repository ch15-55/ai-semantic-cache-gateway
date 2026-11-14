package cache

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSemanticSourceEvidenceSelectedUsesActualEntryWithoutPayload(t *testing.T) {
	query := semanticEntry{TenantScope: "query-tenant", ModelScope: "query-model", RevisionScope: "qr", KnowledgeScope: "qk", ConstraintScope: "qc", ExtraScope: "qe", PromptScope: "qp"}
	selected := semanticEntry{ID: "opaque-existing-id", Value: []byte("private source answer"), Session: "unobserved history", TenantScope: "selected-tenant", ModelScope: "selected-model", RevisionScope: "sr", KnowledgeScope: "sk", ConstraintScope: "sc", ExtraScope: "se", PromptScope: "sp", StoredAt: time.Unix(1700000000, 123), ExpiresAt: time.Now().Add(time.Hour)}
	before := bytes.Clone(selected.Value)
	trace := &SemanticTrace{}
	recordSemanticSourceSelected(trace, query, selected)
	if len(trace.Stages) != 1 {
		t.Fatalf("stages=%v", trace.Stages)
	}
	event := trace.Stages[0]
	if event["actual_point_id"] != nil || event["actual_point_id_sha256"] != semanticDiagnosticDigest(selected.ID) || event["value_sha256"] != semanticEvidenceHash(before) || event["stored_at_unix_ns"] != selected.StoredAt.UnixNano() {
		t.Fatalf("wrong actual source metadata: %v", event)
	}
	if event["query_scopes"].(map[string]string)["tenant_scope"] != semanticDiagnosticDigest("query-tenant") || event["selected_scopes"].(map[string]string)["extra_scope"] != semanticDiagnosticDigest("se") {
		t.Fatal("query and selected scopes were not retained separately")
	}
	if event["selected_session_observed"] != false || event["selected_session_sha256"] != nil || event["eligibility_checked_at_unix_ns"] != nil {
		t.Fatal("unobserved fields must remain explicit null/false")
	}
	raw, _ := json.Marshal(event)
	if strings.Contains(string(raw), "private source answer") || strings.Contains(string(raw), "unobserved history") || !bytes.Equal(before, selected.Value) {
		t.Fatal("diagnostic leaked or modified source payload")
	}
}

func TestSemanticSourceEvidenceEnqueuePreservesCapturedStageViewAndAdmission(t *testing.T) {
	trace := &SemanticTrace{}
	trace.Add("final", map[string]any{"outcome": "MISS"})
	view := trace.Stages // M11 takes this view before normal StoreSemantic.
	in := SemanticInput{TenantID: "test-tenant", Model: "test-model", ModelRevision: "r1", NormalizedMessages: []byte(`[{"role":"user","content":"source question"}]`), Diagnostic: trace}
	s := &semanticCache{queue: make(chan semanticTask, 1)}
	value := []byte("complete origin bytes")
	s.enqueue(in, value, "application/json")
	metadata := view[0]["profile_enqueue"].(map[string]any)
	if len(trace.Stages) != 1 || metadata["accepted"] != true || metadata["persisted"] != nil || metadata["visible"] != nil || metadata["actual_point_id"] != nil {
		t.Fatalf("enqueue claims more than actual admission: %v", metadata)
	}
	if metadata["full_value_sha256"] != semanticEvidenceHash(value) || metadata["queue_input_scopes"].(map[string]string)["tenant_scope"] != semanticDiagnosticDigest(semanticScope(in.TenantID)) {
		t.Fatal("enqueue did not bind the actual input/value")
	}
	value[0] = 'X'
	if task := <-s.queue; string(task.value) != "complete origin bytes" {
		t.Fatal("existing queue copy semantics changed")
	}
	s.queue <- semanticTask{}
	s.enqueue(in, []byte("next origin"), "application/json")
	if view[0]["profile_enqueue"].(map[string]any)["accepted"] != false || s.dropped.Load() != 1 {
		t.Fatal("queue saturation was not preserved/observed")
	}
}

func TestSemanticSourceEvidenceDefaultOffAllocatesNothing(t *testing.T) {
	s := &semanticCache{}
	in := SemanticInput{}
	entry := semanticEntry{}
	value := []byte("payload")
	allocs := testing.AllocsPerRun(100, func() {
		recordSemanticSourceSelected(nil, entry, entry)
		evidence := s.profileEnqueueEvidence(in, value)
		recordSemanticProfileEnqueue(nil, evidence, true)
	})
	if allocs != 0 {
		t.Fatalf("disabled diagnostics allocate: %v", allocs)
	}
}
