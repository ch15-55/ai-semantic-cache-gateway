package cache

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQdrantHNSWEFRequestAndFlightIdentity(t *testing.T) {
	received := make(chan map[string]json.RawMessage, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		received <- body
		_, _ = w.Write([]byte(`{"result":{"points":[]}}`))
	}))
	defer server.Close()
	query, vector := semanticEntry{}, []float64{1, 2}
	var previous [32]byte
	for _, ef := range []int{0, 64, 256} {
		store := newQdrantSemanticStore(SemanticVectorStoreOptions{Driver: "qdrant", Address: server.URL, Collection: "test", HNSWEF: ef}, time.Second)
		for _, ids := range [][]string{nil, {"candidate"}} {
			if _, err := store.SearchWithin(context.Background(), query, vector, 2, ids); err != nil {
				t.Fatal(err)
			}
			body := <-received
			params, exists := body["params"]
			if ef == 0 && exists {
				t.Fatal("zero EF changed the original Qdrant request")
			}
			if ef > 0 {
				var decoded struct {
					EF int `json:"hnsw_ef"`
				}
				if !exists || json.Unmarshal(params, &decoded) != nil || decoded.EF != ef {
					t.Fatal("configured EF was not forwarded")
				}
			}
		}
		key := semanticQdrantSearchKey(store, query, vector, 2, nil)
		if key == previous {
			t.Fatal("different EF values shared a Qdrant flight identity")
		}
		previous = key
	}
}

func TestSemanticHNSWEFRejectsInvalidDirectOptions(t *testing.T) {
	for _, vector := range []SemanticVectorStoreOptions{{Driver: "qdrant", HNSWEF: -1}, {Driver: "memory", HNSWEF: 64}} {
		if _, err := newSemanticCache(SemanticOptions{VectorStore: vector}); err == nil {
			t.Fatal("invalid direct EF options were accepted")
		}
	}
}
