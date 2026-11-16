package cache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestSemanticRerankScoresRequireCompleteUnambiguousBatch(t *testing.T) {
	for name, body := range map[string]string{
		"missing competitor": `{"results":[{"index":0,"relevance_score":10}]}`,
		"duplicate index":    `{"results":[{"index":0,"relevance_score":10},{"index":0,"relevance_score":9}]}`,
		"out of range":       `{"results":[{"index":0,"relevance_score":10},{"index":2,"relevance_score":9}]}`,
		"negative index":     `{"results":[{"index":0,"relevance_score":10},{"index":-1,"relevance_score":9}]}`,
		"missing index":      `{"results":[{"relevance_score":10},{"index":1,"relevance_score":9}]}`,
		"missing score":      `{"results":[{"index":0,"relevance_score":10},{"index":1}]}`,
		"null score":         `{"results":[{"index":0,"relevance_score":10},{"index":1,"relevance_score":null}]}`,
		"mixed envelopes":    `{"results":[{"index":0,"relevance_score":10}],"data":[{"index":1,"score":9}]}`,
		"duplicate member":   `{"results":[{"index":0,"relevance_score":10},{"index":0,"index":1,"relevance_score":9}]}`,
		"nonfinite":          `{"results":[{"index":0,"relevance_score":10},{"index":1,"relevance_score":1e309}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
			defer server.Close()
			candidates := []semanticCandidate{
				{entry: semanticEntry{ID: "first", Question: "question", Value: []byte("answer one")}, semantic: .99, rerank: .7, logit: 1},
				{entry: semanticEntry{ID: "second", Question: "question", Value: []byte("answer two")}, semantic: .99, rerank: .8, logit: 2},
			}
			before := append([]semanticCandidate(nil), candidates...)
			if err := rerankWithClient(context.Background(), SemanticServiceOptions{Endpoint: server.URL}, "query", candidates, server.Client()); err == nil {
				t.Fatal("invalid batch could fabricate a high-margin winner")
			}
			if !reflect.DeepEqual(before, candidates) {
				t.Fatal("failed batch published partial scores")
			}
		})
	}
}

func TestSemanticRerankScoresFormatsPreserveRawLogitsAndIndexMapping(t *testing.T) {
	for _, body := range []string{
		`{"results":[{"index":1,"relevance_score":-2},{"index":0,"relevance_score":0}]}`,
		`{"data":[{"index":1,"score":-2},{"index":0,"score":0}]}`,
		`[{"index":1,"score":-2},{"index":0,"score":0}]`,
	} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
			defer server.Close()
			candidates := []semanticCandidate{{entry: semanticEntry{Question: "first"}}, {entry: semanticEntry{Question: "second"}}}
			if err := rerankWithClient(context.Background(), SemanticServiceOptions{Endpoint: server.URL}, "query", candidates, server.Client()); err != nil {
				t.Fatal(err)
			}
			if candidates[0].logit != 0 || candidates[0].rerank != .5 || candidates[1].logit != -2 || candidates[1].rerank != rerankProbability(-2) {
				t.Fatalf("raw logits/index mapping lost: %+v", candidates)
			}
		})
	}
}
