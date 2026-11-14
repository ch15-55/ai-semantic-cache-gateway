package cache

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticRPCCountersObserveActualCalls(t *testing.T) {
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/embed":
			fmt.Fprint(w, `{"data":[{"embedding":[1,0]}]}`)
		case "/rerank":
			fmt.Fprint(w, `{"results":[{"index":0,"relevance_score":2}]}`)
		default:
			fmt.Fprint(w, `{"result":{}}`)
		}
	}))
	defer server.Close()
	s := &semanticCache{}
	lookup := s.rpcContext(context.Background(), false)
	background := s.rpcContext(context.Background(), true)
	service := SemanticServiceOptions{Endpoint: server.URL + "/embed", Timeout: time.Second}
	if _, err := embedWithClient(lookup, service, "test", server.Client()); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(lookup)
	cancel()
	if _, err := embedWithClient(canceled, service, "test", server.Client()); err == nil {
		t.Fatal("canceled call succeeded")
	}
	service.Endpoint = server.URL + "/rerank"
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "test"}}}
	if err := rerankWithClient(lookup, service, "test", candidates, server.Client()); err != nil {
		t.Fatal(err)
	}
	if err := rerankWithClient(lookup, service, "test", nil, server.Client()); err != nil {
		t.Fatal(err)
	}
	store := newQdrantSemanticStore(SemanticVectorStoreOptions{Address: server.URL, Collection: "owned"}, time.Second)
	for _, call := range []struct {
		ctx          context.Context
		method, path string
	}{
		{lookup, "POST", "/points/query"}, {lookup, "POST", "/points"},
		{background, "POST", "/points/scroll"}, {background, "PUT", "/points?wait=true"},
		{background, "POST", "/points/batch?wait=true"}, {background, "POST", "/points/delete?wait=true"},
	} {
		if err := store.do(call.ctx, call.method, call.path, map[string]any{}, nil); err != nil {
			t.Fatal(err)
		}
	}
	stats := s.rpc.snapshot()
	if stats.Lookup != (SemanticRPCCalls{Embedding: 2, Rerank: 1, VectorSearch: 1, VectorOther: 1}) ||
		stats.Background != (SemanticRPCCalls{VectorScroll: 1, VectorPut: 1, HeatWrite: 1, VectorDelete: 1}) {
		t.Fatalf("wrong split: %+v", stats)
	}
	if received.Load() != 8 {
		t.Fatalf("server received %d; canceled attempt must not reach server", received.Load())
	}
}
