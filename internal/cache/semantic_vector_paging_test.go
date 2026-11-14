package cache

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSemanticVectorWarmPagedAndBounded(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Limit  int    `json:"limit"`
			Offset string `json:"offset"`
		}
		json.NewDecoder(r.Body).Decode(&request)
		if request.Limit != 1 {
			t.Error("background response page not bounded")
		}
		index := 0
		if request.Offset == "a" {
			index = 1
		} else if request.Offset == "b" {
			index = 2
		} else if request.Offset != "" {
			t.Error("unexpected scroll offset")
		}
		id := []string{"a", "b", "c"}[index]
		var next any = id
		if index == 2 {
			next = nil
		}
		calls++
		point := map[string]any{"id": id, "vector": []float64{1, 0, 0}, "payload": map[string]any{"stored_at": time.Now().Unix(), "expires_at": time.Now().Add(time.Hour).Unix()}}
		json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": []any{point}, "next_page_offset": next}})
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test", ScrollPageSize: 1}, time.Second)
	entries, err := store.LoadVectors(context.Background(), 3)
	if err != nil || len(entries) != 3 || calls != 3 {
		t.Fatalf("complete paged snapshot failed: %d %d %v", len(entries), calls, err)
	}
	if _, err := store.LoadVectors(context.Background(), 2); !errors.Is(err, errSemanticVectorSnapshotIncomplete) {
		t.Fatalf("over-capacity snapshot accepted: %v", err)
	}
}

func TestSemanticVectorWarmStopsBetweenPages(t *testing.T) {
	stop := make(chan struct{})
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		point := map[string]any{"id": "a", "vector": []float64{1, 0, 0}, "payload": map[string]any{"stored_at": time.Now().Unix(), "expires_at": time.Now().Add(time.Hour).Unix()}}
		json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"points": []any{point}, "next_page_offset": "a"}})
		close(stop)
	}))
	defer server.Close()
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test", ScrollPageSize: 1}, time.Second)
	ctx := context.WithValue(context.Background(), semanticVectorWarmStopKey{}, (<-chan struct{})(stop))
	entries, err := store.LoadVectors(ctx, 3)
	if !errors.Is(err, context.Canceled) || len(entries) != 0 || calls != 1 {
		t.Fatalf("quiesce retained partial snapshot or started another page: %d %d %v", len(entries), calls, err)
	}
}

func TestSemanticVectorWarmUsesOwnedBackgroundWindow(t *testing.T) {
	store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
	s := semanticWarmTestCache(store)
	s.opts.QueryBudget = time.Millisecond * 100
	s.opts.Stage1.IndexRefresh = time.Second
	store.loadVectors = func(ctx context.Context, _ int) ([]semanticEntry, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) <= s.opts.QueryBudget {
			t.Error("background snapshot still uses short foreground total window")
		}
		return nil, nil
	}
	s.warmCacheVectors(context.Background())
	if !s.cacheVectors.warmStats(false).Ready || s.opts.QueryBudget != time.Millisecond*100 {
		t.Fatal("background fix changed query budget or failed publication")
	}
}

func TestSemanticMetadataRefreshReusesCoveredVectorSnapshot(t *testing.T) {
	entry := vectorPredictionTestEntries()[0]
	store := &semanticWarmTestStore{semanticMemoryStore: newSemanticMemoryStore(3)}
	store.items[entry.ID] = entry
	store.loadVectors = func(context.Context, int) ([]semanticEntry, error) { return []semanticEntry{entry}, nil }
	s := semanticWarmTestCache(store)
	s.warmIndex(context.Background())
	s.warmIndex(context.Background())
	if store.metadataCalls != 2 || store.vectorCalls != 1 {
		t.Fatal("unchanged metadata triggered redundant full-vector transfer")
	}
	entry.Question = "updated question"
	store.items[entry.ID] = entry
	s.warmIndex(context.Background())
	if store.vectorCalls != 2 {
		t.Fatal("changed metadata did not reload vectors")
	}
}
