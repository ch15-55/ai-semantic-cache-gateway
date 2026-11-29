package cache

import (
	"context"
	"runtime/pprof"
	"strings"
	"sync/atomic"
)

// SemanticRPCCalls counts dependency client invocations, including failed or
// canceled attempts. A memo/local hit does not increment these counters.
type SemanticRPCCalls struct {
	Embedding    int64 `json:"embedding"`
	Rerank       int64 `json:"rerank"`
	VectorSearch int64 `json:"vector_search"`
	VectorScroll int64 `json:"vector_scroll"`
	VectorPut    int64 `json:"vector_put"`
	HeatWrite    int64 `json:"heat_write"`
	VectorDelete int64 `json:"vector_delete"`
	VectorOther  int64 `json:"vector_other"`
}

type SemanticRPCStats struct {
	Lookup     SemanticRPCCalls `json:"lookup"`
	Background SemanticRPCCalls `json:"background"`
}

const (
	semanticRPCEmbedding = iota
	semanticRPCRerank
	semanticRPCSearch
	semanticRPCScroll
	semanticRPCPut
	semanticRPCHeat
	semanticRPCDelete
	semanticRPCOther
	semanticRPCCount
)

type semanticRPCCounters struct {
	calls        [2][semanticRPCCount]atomic.Int64
	rerankActive atomic.Int64
}
type semanticRPCContextKey struct{}
type semanticRPCContext struct {
	counters   *semanticRPCCounters
	background bool
}

// Labels attribute sampled in-process CPU. Remote service CPU remains a
// separate process measurement; RPC counts are not estimates of remote CPU.
func (s *semanticCache) lookupWithLifecycle(ctx context.Context, in SemanticInput) (result SemanticLookupResult) {
	pprof.Do(ctx, pprof.Labels("routecache_semantic_lane", "lookup"), func(ctx context.Context) {
		result = s.lookupLifecycleDecision(ctx, in)
	})
	return result
}

func (s *semanticCache) run(ctx context.Context) {
	pprof.Do(ctx, pprof.Labels("routecache_semantic_lane", "background"), s.runWorker)
}

func (s *semanticCache) rpcContext(ctx context.Context, background bool) context.Context {
	return context.WithValue(ctx, semanticRPCContextKey{}, semanticRPCContext{&s.rpc, background})
}

func semanticRecordRPC(ctx context.Context, kind int) {
	if state, ok := ctx.Value(semanticRPCContextKey{}).(semanticRPCContext); ok {
		lane := 0
		if state.background {
			lane = 1
		}
		state.counters.calls[lane][kind].Add(1)
	}
}

func semanticVectorRPCKind(method, path string) int {
	switch {
	case strings.Contains(path, "/scroll"):
		return semanticRPCScroll
	case strings.Contains(path, "/search"), strings.Contains(path, "/query"):
		return semanticRPCSearch
	case strings.Contains(path, "/batch"):
		return semanticRPCHeat
	case strings.Contains(path, "/delete"):
		return semanticRPCDelete
	case method == "PUT" && strings.HasPrefix(path, "/points"):
		return semanticRPCPut
	default:
		return semanticRPCOther
	}
}

func (c *semanticRPCCounters) snapshot() SemanticRPCStats {
	read := func(lane int) SemanticRPCCalls {
		calls := &c.calls[lane]
		return SemanticRPCCalls{Embedding: calls[semanticRPCEmbedding].Load(), Rerank: calls[semanticRPCRerank].Load(),
			VectorSearch: calls[semanticRPCSearch].Load(), VectorScroll: calls[semanticRPCScroll].Load(),
			VectorPut: calls[semanticRPCPut].Load(), HeatWrite: calls[semanticRPCHeat].Load(),
			VectorDelete: calls[semanticRPCDelete].Load(), VectorOther: calls[semanticRPCOther].Load()}
	}
	return SemanticRPCStats{Lookup: read(0), Background: read(1)}
}
