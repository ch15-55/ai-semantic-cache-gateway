package cache

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSemanticDependenciesRejectOversizedChunkedResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() // exercise absent Content-Length, not just a header check
		body := `{"result":{}}`
		switch r.URL.Path {
		case "/embed":
			body = `{"data":[{"embedding":[1,2]}]}`
		case "/rerank":
			body = `{"results":[{"index":0,"relevance_score":4}]}`
		}
		_, _ = io.WriteString(w, body+strings.Repeat(" ", 256))
	}))
	defer server.Close()
	ctx := context.Background()
	if vector, err := embed(ctx, SemanticServiceOptions{Endpoint: server.URL + "/embed", Model: "test", Timeout: time.Second, MaxResponseBytes: 64}, "input"); !errors.Is(err, errSemanticResponseTooLarge) || vector != nil {
		t.Fatalf("embedding used a valid JSON prefix of an oversized response: vector=%v err=%v", vector, err)
	}
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "candidate"}}}
	if err := rerank(ctx, SemanticServiceOptions{Endpoint: server.URL + "/rerank", Model: "test", Timeout: time.Second, MaxResponseBytes: 64}, "query", candidates); !errors.Is(err, errSemanticResponseTooLarge) || candidates[0].rerank != 0 {
		t.Fatalf("reranker used a partial oversized response: err=%v", err)
	}
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "test", MaxResponseBytes: 64}, time.Second)
	var target map[string]any
	if err := store.do(ctx, http.MethodGet, "", nil, &target); !errors.Is(err, errSemanticResponseTooLarge) {
		t.Fatalf("Qdrant decoded an oversized response: %v", err)
	}
	if err := store.do(ctx, http.MethodPut, "", nil, nil); !errors.Is(err, errSemanticResponseTooLarge) {
		t.Fatalf("Qdrant success drain was not bounded: %v", err)
	}
}

func TestSemanticResponseLimitExactBoundaryAndInvalidOptions(t *testing.T) {
	for _, size := range []int{32, 33} {
		response := &http.Response{Body: io.NopCloser(strings.NewReader(`{"ok":true}` + strings.Repeat(" ", size-len(`{"ok":true}`)))), ContentLength: -1}
		var value map[string]bool
		err := decodeSemanticResponse(response, 32, &value)
		_ = response.Body.Close()
		if size == 32 && (err != nil || !value["ok"]) {
			t.Fatalf("exactly-at-limit response rejected: %v", err)
		}
		if size == 33 && !errors.Is(err, errSemanticResponseTooLarge) {
			t.Fatalf("limit+1 response accepted: %v", err)
		}
	}
	for _, limit := range []int64{-1, math.MaxInt64} {
		for _, target := range []string{"embedding", "reranker", "vector"} {
			opts := SemanticOptions{}
			switch target {
			case "embedding":
				opts.Embedding.MaxResponseBytes = limit
			case "reranker":
				opts.Reranker.MaxResponseBytes = limit
			case "vector":
				opts.VectorStore.MaxResponseBytes = limit
			}
			if _, err := newSemanticCache(opts); err == nil {
				t.Fatalf("direct Go options accepted invalid %s response bound %d", target, limit)
			}
		}
	}
	if got, err := semanticResponseLimit(0); err != nil || got != DefaultSemanticResponseMaxBytes {
		t.Fatalf("old zero-valued callers lost the finite default: %d, %v", got, err)
	}
}

func TestSemanticResponseDoesNotAcceptMultipleJSONValues(t *testing.T) {
	response := &http.Response{Body: io.NopCloser(strings.NewReader(`{"ok":true} {"untrusted":true}`)), ContentLength: -1}
	defer response.Body.Close()
	var value map[string]bool
	if err := decodeSemanticResponse(response, 128, &value); err == nil {
		t.Fatal("multiple dependency JSON values were accepted")
	}
}
