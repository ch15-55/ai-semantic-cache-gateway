package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSemanticLifecycleQdrantScopePaginationAndGroups(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		raw, _ := json.Marshal(body)
		if !strings.Contains(string(raw), `"lifecycle_owner"`) || !strings.Contains(string(raw), `"owned"`) || body["with_vector"] != false {
			t.Error("unscoped or vector-loading metadata request")
		}
		fields := body["with_payload"].(map[string]any)["include"].([]any)
		for _, field := range fields {
			if field == "value" || field == "question" || field == "session" {
				t.Error("private body requested")
			}
		}
		calls++
		payload := func(group string) map[string]any {
			return map[string]any{"lifecycle_owner": "owned", "lifecycle_group": group, "stored_at": 1000, "expires_at": 2000}
		}
		points := []any{map[string]any{"id": "point-a", "payload": payload("g")}, map[string]any{"id": "point-b", "payload": payload("h")}}
		var next any = "point-b"
		if calls%2 == 0 {
			points = []any{map[string]any{"id": "point-c", "payload": payload("g")}}
			next = nil
		}
		json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": points, "next_page_offset": next}})
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "owned", MaxResponseBytes: 65536}, time.Second)
	heat, err := store.loadLifecycle(context.Background(), "owned", 3)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(heat) != 2 || len(heat[0].PointIDs) != 2 || heat[0].Group != "g" {
		t.Fatalf("paged grouping failed: %+v", heat)
	}
	if _, err := store.loadLifecycle(context.Background(), "owned", 2); err == nil {
		t.Fatal("partial over-capacity snapshot accepted")
	}
}

func TestSemanticLifecycleQdrantMutationHasOwnerAndIDs(t *testing.T) {
	paths := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.URL.Query().Get("wait") != "true" {
			t.Error("unconfirmed mutation")
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body)
		for _, required := range []string{"entry_kind", "routecache_semantic", "lifecycle_owner", "owned", "has_id", "point-a"} {
			if !strings.Contains(string(raw), required) {
				t.Errorf("missing mutation scope %s", required)
			}
		}
		if strings.HasSuffix(r.URL.Path, "batch") && (!strings.Contains(string(raw), "set_payload") || !strings.Contains(string(raw), "lifecycle_group")) {
			t.Error("missing grouped heat update")
		}
		w.Write([]byte(`{"status":"ok","result":{}}`))
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "owned", MaxResponseBytes: 65536}, time.Second)
	heat := semanticHeat{Group: "g", Owner: "owned", PointIDs: []string{"point-a"}, Created: time.Now()}
	if err := store.flushLifecycle(context.Background(), "owned", []semanticHeat{heat}); err != nil {
		t.Fatal(err)
	}
	if err := store.deleteLifecycle(context.Background(), "owned", heat.PointIDs); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 {
		t.Fatal("mutations not observed")
	}
	if err := store.deleteLifecycle(context.Background(), "", heat.PointIDs); err == nil {
		t.Fatal("empty owner allowed")
	}
	if err := store.deleteLifecycle(context.Background(), "owned", nil); err == nil {
		t.Fatal("empty selection allowed")
	}
	heat.Owner = "foreign"
	if err := store.flushLifecycle(context.Background(), "owned", []semanticHeat{heat}); err == nil {
		t.Fatal("foreign heat allowed")
	}
	if len(paths) != 2 {
		t.Fatal("invalid mutation reached the server")
	}
}
