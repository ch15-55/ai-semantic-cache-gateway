package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestSemanticProbeUsesConfiguredEmbeddingModelDimension(t *testing.T) {
	for _, tc := range []struct {
		model string
		dim   int
	}{{"BAAI/bge-small-zh-v1.5", 512}, {"BAAI/bge-m3", 1024}} {
		t.Run(tc.model, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/embed":
					var req struct{ Model string }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != tc.model {
						t.Errorf("embedding model = %q, want %q: %v", req.Model, tc.model, err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					vector := make([]float64, tc.dim)
					vector[0] = 1
					_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"embedding": vector}}})
				case "/collections/model-index":
					_, _ = fmt.Fprintf(w, `{"result":{"config":{"params":{"vectors":{"size":%d}}}}}`, tc.dim)
				case "/rerank":
					budget, err := strconv.Atoi(r.Header.Get("X-RouteCache-Rerank-Budget-Ms"))
					if err != nil || budget <= 0 || budget > 400 {
						t.Errorf("rerank budget = %d ms, %v", budget, err)
					}
					_, _ = fmt.Fprint(w, `{"score_kind":"equivalence_log_odds","results":[{"index":0,"relevance_score":4}]}`)
				default:
					http.NotFound(w, r)
				}
			})
			server := httptest.NewServer(handler)
			defer server.Close()
			s := &semanticCache{
				opts: SemanticOptions{
					QueryBudget: time.Second,
					Embedding:   SemanticServiceOptions{Model: tc.model, Endpoint: server.URL + "/embed", Timeout: time.Second},
					Reranker:    SemanticServiceOptions{Endpoint: server.URL + "/rerank", Timeout: 400 * time.Millisecond, Equivalence: true},
				},
				store: newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "model-index"}, time.Second),
			}
			if err := s.probe(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
