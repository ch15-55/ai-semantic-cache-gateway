package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestSemanticEmbeddingRetriesOnlyTransientFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		cancel bool
		want   int
	}{
		{name: "stale EOF", err: io.EOF, want: 2},
		{name: "reset", err: syscall.ECONNRESET, want: 2},
		{name: "early adapter gateway error", status: http.StatusBadGateway, want: 2},
		{name: "invalid input", status: http.StatusBadRequest, want: 1},
		{name: "server failure", status: http.StatusInternalServerError, want: 1},
		{name: "canceled", err: io.EOF, cancel: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &semanticCache{}
			ctx, cancel := context.WithCancel(s.rpcContext(context.Background(), false))
			defer cancel()
			var calls int
			var firstDeadline time.Time
			transport := semanticReuseReviewTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				body, err := io.ReadAll(req.Body)
				req.Body.Close()
				if err != nil || string(body) != `{"input":"question","model":"bge"}` ||
					req.Method != http.MethodPost || req.Header.Get("Authorization") != "Bearer secret" {
					t.Fatalf("bad request %d: %s %v", calls, body, err)
				}
				deadline, ok := req.Context().Deadline()
				if !ok || (calls == 2 && deadline != firstDeadline) {
					t.Fatalf("attempt %d changed the time budget: %s vs %s", calls, deadline, firstDeadline)
				}
				if calls == 1 {
					firstDeadline = deadline
					if tc.cancel {
						cancel()
					}
					if tc.err != nil {
						return nil, tc.err
					}
					return &http.Response{StatusCode: tc.status, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusOK,
					Body: io.NopCloser(strings.NewReader(`{"data":[{"embedding":[1,0]}]}`))}, nil
			})
			service := SemanticServiceOptions{Endpoint: "http://localhost/embeddings", Model: "bge", APIKey: "secret", Timeout: time.Second}
			out, err := embedWithClient(ctx, service, "question", &http.Client{Transport: transport})
			if calls != tc.want || s.rpc.snapshot().Lookup.Embedding != int64(tc.want) {
				t.Fatalf("calls=%d, counted=%d, want %d", calls, s.rpc.snapshot().Lookup.Embedding, tc.want)
			}
			if tc.want == 2 && (err != nil || len(out) != 2) || tc.want == 1 && err == nil {
				t.Fatalf("vector=%v err=%v", out, err)
			}
		})
	}
	if retrySemanticEmbedding(errSemanticEmbeddingBadGateway, time.Second) || retrySemanticEmbedding(errors.New("bad connection"), 0) {
		t.Fatal("late gateway errors and unrelated failures must not be retried")
	}
}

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
