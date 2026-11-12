package cache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticDependenciesRejectRedirectsWithoutDisclosingTargets(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var forwarded atomic.Int32
		destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			forwarded.Add(1)
			_, _ = io.WriteString(w, `{"data":[{"embedding":[1]}],"results":[{"index":0,"relevance_score":4}],"result":{}}`)
		}))
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", destination.URL+"/redirected?token=private-redirect-fixture")
			w.WriteHeader(status)
		}))
		assertSemanticDependencyFailures(t, upstream.URL)
		upstream.Close()
		destination.Close()
		if forwarded.Load() != 0 {
			t.Fatalf("HTTP %d forwarded %d dependency requests to an unconfigured destination", status, forwarded.Load())
		}
	}
	malformed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://%zz/?token=private-redirect-fixture")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer malformed.Close()
	assertSemanticDependencyFailures(t, malformed.URL)
}

func assertSemanticDependencyFailures(t *testing.T, address string) {
	t.Helper()
	service := SemanticServiceOptions{Endpoint: address, APIKey: "synthetic-key", Timeout: time.Second}
	if vector, err := embed(context.Background(), service, "synthetic private query"); err == nil || vector != nil {
		t.Error("embedding accepted a redirected response")
	} else if strings.Contains(err.Error(), "private-redirect-fixture") || strings.Contains(err.Error(), "%zz") {
		t.Error("embedding disclosed a redirect target")
	}
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "synthetic private evidence"}}}
	if err := rerank(context.Background(), service, "synthetic private query", candidates); err == nil || candidates[0].rerank != 0 {
		t.Error("reranker accepted a redirected response")
	} else if strings.Contains(err.Error(), "private-redirect-fixture") || strings.Contains(err.Error(), "%zz") {
		t.Error("reranker disclosed a redirect target")
	}
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: address, Collection: "synthetic", APIKey: "synthetic-key"}, time.Second)
	var result map[string]any
	if err := store.do(context.Background(), http.MethodPut, "", map[string]string{"payload": "synthetic private answer"}, &result); err == nil {
		t.Error("Qdrant accepted a redirected response")
	} else if strings.Contains(err.Error(), "private-redirect-fixture") || strings.Contains(err.Error(), "%zz") {
		t.Error("Qdrant disclosed a redirect target")
	}
}

func TestSemanticHTTPErrorPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = doSemanticHTTP(semanticHTTPClient(SemanticServiceOptions{Endpoint: req.URL.String(), Timeout: time.Second}), req); !errors.Is(err, context.Canceled) {
		t.Fatal("sanitized dependency error lost cancellation identity")
	}
}
