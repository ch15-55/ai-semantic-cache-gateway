package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticQdrantLoadRequestsOnlyIndexMetadata(t *testing.T) {
	in := stage1TestInput("tenant-a", "如何配置日志级别？")
	e := semanticEntryFrom(in, "kb-r1", 128)
	e.ID = "a6216c83-731a-4f53-9698-930815a813ae"
	e.StoredAt, e.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
	e.Value = bytes.Repeat([]byte("large-answer"), 10000)
	e.Session, e.taskContextFree = "private prior history", false
	var point map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			var body struct{ Points []map[string]any }
			_ = json.NewDecoder(r.Body).Decode(&body)
			point = body.Points[0]
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		var body struct {
			WithPayload struct{ Include []string } `json:"with_payload"`
			WithVector  bool                       `json:"with_vector"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if body.WithVector || len(body.WithPayload.Include) == 0 {
			t.Error("metadata selector required")
		}
		payload := map[string]any{}
		for _, key := range body.WithPayload.Include {
			if key == "value" || key == "content_type" {
				t.Errorf("unneeded index field: %s", key)
			}
			payload[key] = point["payload"].(map[string]any)[key]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": []any{map[string]any{"id": e.ID, "payload": payload}}, "next_page_offset": nil}})
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
	if err := store.Put(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	entries, err := store.Load(context.Background(), 100)
	if err != nil || len(entries) != 1 {
		t.Fatalf("load: %v %v", entries, err)
	}
	if !sameSemanticFence(e, entries[0]) || !reflect.DeepEqual(e.Slots, entries[0].Slots) || entries[0].Question != e.Question || len(entries[0].Value) != 0 || entries[0].Session != "" || entries[0].taskContextFree {
		t.Fatal("index metadata changed or answer retained")
	}
	index := newSemanticIndex(DefaultStage1Options())
	index.load(entries)
	if plan := index.plan(e); plan.Verdict != stage1Candidates || len(plan.CandidateIDs) != 1 || plan.CandidateIDs[0] != e.ID {
		t.Fatalf("metadata-only plan: %+v", plan)
	}
}

func TestSemanticReadResponsesReuseConnection(t *testing.T) {
	for _, dependency := range []string{"embedding", "qdrant"} {
		t.Run(dependency, func(t *testing.T) {
			var connections atomic.Int64
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if dependency == "embedding" {
					_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0]}]}`))
				} else {
					_, _ = w.Write([]byte(`{"result":{}}`))
				}
				w.(http.Flusher).Flush()
				_, _ = w.Write([]byte(strings.Repeat(" ", 8192)))
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.Start()
			defer server.Close()
			store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
			for i := 0; i < 2; i++ {
				var err error
				if dependency == "embedding" {
					_, err = embed(context.Background(), SemanticServiceOptions{Endpoint: server.URL, Timeout: time.Second}, "query")
				} else {
					var target map[string]any
					err = store.do(context.Background(), http.MethodPost, "/points/query", nil, &target)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if got := connections.Load(); got != 1 {
				t.Fatalf("%s reads opened %d connections", dependency, got)
			}
		})
	}
}

func TestSemanticResponseDrainHonorsContextDeadline(t *testing.T) {
	for _, dependency := range []string{"embedding", "qdrant"} {
		t.Run(dependency, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if dependency == "embedding" {
					_, _ = w.Write([]byte(`{"data":[{"embedding":[1,0]}]}`))
				} else {
					_, _ = w.Write([]byte(`{"result":{}}`))
				}
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
				case <-time.After(time.Second):
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			var err error
			if dependency == "embedding" {
				_, err = embed(ctx, SemanticServiceOptions{Endpoint: server.URL, Timeout: time.Second}, "query")
			} else {
				store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
				var target map[string]any
				err = store.do(ctx, http.MethodPost, "/points/query", nil, &target)
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s drain ignored request deadline: %v", dependency, err)
			}
		})
	}
}

func TestSemanticQdrantWritesReuseConnection(t *testing.T) {
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat(" ", 8192) + `{"status":"ok"}`))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
	for i := 0; i < 2; i++ {
		if err := store.do(context.Background(), http.MethodPut, "/points", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("profile writes opened %d connections, want one reused connection", got)
	}
}

func TestSemanticQdrantSearchOmitsOnlyUnusedSession(t *testing.T) {
	for _, history := range []string{"", "previous conversation"} {
		t.Run(history, func(t *testing.T) {
			q := semanticEntryFrom(stage1TestInput("tenant-a", "如何配置日志级别？"), "kb-r1", 128)
			q.Session = history
			e := q
			e.Session = "stored conversation"
			e.ID = "a6216c83-731a-4f53-9698-930815a813ae"
			e.StoredAt, e.ExpiresAt = time.Now(), time.Now().Add(time.Hour)
			e.Value = []byte("cached answer")
			var point map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if r.Method == http.MethodPut {
					point = body["points"].([]any)[0].(map[string]any)
					_, _ = w.Write([]byte(`{"status":"ok"}`))
					return
				}
				payload := point["payload"].(map[string]any)
				if history == "" {
					selector, ok := body["with_payload"].(map[string]any)
					if !ok || !reflect.DeepEqual(selector["exclude"], []any{"session"}) {
						t.Errorf("selector: %v", body["with_payload"])
					}
					delete(payload, "session")
				} else if body["with_payload"] != true {
					t.Error("session scoring requires stored history")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": []any{map[string]any{"id": e.ID, "payload": payload, "score": .9}}}})
			}))
			defer server.Close()
			store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
			if err := store.Put(context.Background(), e); err != nil {
				t.Fatal(err)
			}
			found, err := store.Search(context.Background(), q, []float64{1}, 10)
			if err != nil || len(found.Items) != 1 {
				t.Fatalf("search: %+v %v", found, err)
			}
			got := found.Items[0]
			if !bytes.Equal(got.Value, e.Value) || (history != "" && got.Session != e.Session) {
				t.Fatal("answer/history changed")
			}
			e.DenseScore = .9
			opts := SemanticOptions{Score: SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15}}
			if semanticSignalScore(q, got, nil, opts) != semanticSignalScore(q, e, nil, opts) {
				t.Fatal("payload selection changed semantic score")
			}
		})
	}
}

func TestSemanticQdrantLoadRejectsPartialSnapshot(t *testing.T) {
	for _, offset := range []string{`"more-points"`, `123`, `null`} {
		t.Run(offset, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"result":{"points":[],"next_page_offset":` + offset + `}}`))
			}))
			defer server.Close()
			store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
			entries, err := store.Load(context.Background(), 100)
			if offset == "null" {
				if err != nil || len(entries) != 0 {
					t.Fatalf("complete empty snapshot: entries=%v err=%v", entries, err)
				}
			} else if err == nil {
				t.Fatal("partial snapshot must not authorize local definite misses")
			}
		})
	}
}

func TestSemanticQdrantLoadPreservesPointIDForStage1(t *testing.T) {
	in := stage1TestInput("tenant-a", "如何配置日志级别？")
	e := semanticEntryFrom(in, "kb-r1", 128)
	e.ID = "a6216c83-731a-4f53-9698-930815a813ae"
	e.StoredAt = time.Now()
	e.ExpiresAt = e.StoredAt.Add(time.Hour)
	e.Value = []byte("answer")
	var point map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			var body struct {
				Points []map[string]any `json:"points"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Points) != 1 {
				t.Errorf("invalid point write: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			point = body.Points[0]
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": []any{point}, "next_page_offset": nil}})
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test"}, time.Second)
	if err := store.Put(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	entries, err := store.Load(context.Background(), 100)
	if err != nil || len(entries) != 1 || entries[0].ID != e.ID {
		t.Fatalf("scroll lost point identity: entries=%v err=%v", entries, err)
	}
	index := newSemanticIndex(DefaultStage1Options())
	index.load(entries)
	plan := index.plan(semanticEntryFrom(in, "kb-r1", 128))
	if plan.Verdict != stage1Candidates || len(plan.CandidateIDs) != 1 || plan.CandidateIDs[0] != e.ID {
		t.Fatalf("persisted point must remain a stage1 candidate: %+v", plan)
	}
	delete(point, "id")
	if _, err := store.Load(context.Background(), 100); err == nil {
		t.Fatal("missing point identity must not authorize an empty complete index")
	}
}
