// 模块边界声明
// 职责 Rerank 客户端及判等分数解释。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"
)

// rerank accepts the commonly used {results:[{index,relevance_score}]},
// {data:[{index,score}]} and TEI's bare [{index,score}] contracts. A malformed
// response is a dependency failure, never a reason to guess an answer.
//
// The returned value is the cross-encoder's RAW score.  Measured against the
// local bge-reranker-base behind llama.cpp (/rerank), that value is a logit,
// not a probability: repeated probes returned +10.00, +7.86, +6.62, +2.99,
// +1.04, -0.38 and -10.19.  The previous `clamp01` therefore mapped every
// positive score to 1.0 and every negative one to 0.0 and destroyed the
// separation between candidates.  The raw logit is kept unchanged and mapped
// with sigmoid. Finite-precision saturation is resolved by the raw-logit
// ordering tiebreak; the normalized margin is never enlarged by that tiebreak.
func rerank(ctx context.Context, service SemanticServiceOptions, query string, candidates []semanticCandidate) error {
	return rerankWithClient(ctx, service, query, candidates, nil)
}

func rerankWithClient(ctx context.Context, service SemanticServiceOptions, query string, candidates []semanticCandidate, client *http.Client) error {
	if len(candidates) == 0 {
		return nil
	}
	_, err := runSemanticPool(ctx, service, func(ctx context.Context, endpoint SemanticServiceOptions) (struct{}, error) {
		return struct{}{}, rerankEndpoint(ctx, endpoint, query, candidates, client)
	})
	return err
}

func rerankEndpoint(ctx context.Context, service SemanticServiceOptions, query string, candidates []semanticCandidate, client *http.Client) (resultErr error) {
	if client == nil {
		client = semanticHTTPClient(service)
	}
	docs := make([]string, len(candidates))
	for i, c := range candidates {
		docs[i] = semanticRerankDocument(c.entry)
	}
	// Cohere-compatible rerankers use documents, while TEI uses texts. Sending
	// both equivalent string lists keeps the configured service interchangeable;
	// compliant servers ignore the field they do not consume.
	body, _ := json.Marshal(map[string]any{"model": service.Model, "query": query, "documents": docs, "texts": docs})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if service.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+service.APIKey)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if service.Equivalence {
		if service.AllowCrossLingual {
			req.Header.Set("X-RouteCache-Cross-Lingual", "1")
		}
		budget := client.Timeout
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return context.DeadlineExceeded
			}
			if budget <= 0 || remaining < budget {
				budget = remaining
			}
		}
		if budget > 0 {
			req.Header.Set("X-RouteCache-Rerank-Budget-Ms", strconv.FormatInt(max(1, budget.Milliseconds()), 10))
		}
	}
	if limiter := service.adaptive; limiter != nil {
		started := time.Now()
		if !limiter.acquire(started) {
			semanticObserveGate(ctx, "reranker_adaptive_busy")
			return errSemanticDependencyBusy
		}
		defer func() { limiter.finish(started, resultErr) }()
	}
	if cache, _ := ctx.Value(semanticRerankBreakerKey{}).(*semanticCache); cache != nil && service.pool == nil {
		generation, probe, err := cache.rerankBreaker.begin(time.Now())
		if err != nil {
			return err
		}
		opts := cache.opts.Tuning.Breaker
		var drainWindow time.Duration
		if cache.rerankSlots != nil {
			drainWindow = service.Timeout
			if opts.Open > 0 {
				drainWindow = min(drainWindow, opts.Open)
			}
		}
		defer func() {
			cache.rerankBreaker.finish(generation, probe, drainWindow, opts, time.Now(), ctx, resultErr)
		}()
	}
	finishObservation := semanticObserveRerankRPC(ctx, docs)
	defer finishObservation()
	semanticRecordRPC(ctx, semanticRPCRerank)
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return semanticRerankHTTPError(resp.StatusCode)
	}
	raw, err := readSemanticResponse(resp, service.MaxResponseBytes)
	if err != nil {
		return err
	}
	if service.Equivalence {
		var envelope struct {
			ScoreKind string `json:"score_kind"`
		}
		if json.Unmarshal(raw, &envelope) != nil || envelope.ScoreKind != "equivalence_log_odds" {
			return errors.New("reranker response does not contain equivalence log odds")
		}
	}
	scores, err := decodeSemanticRerankScores(raw, len(candidates))
	if err != nil {
		return err
	}
	for index, logit := range scores {
		candidates[index].logit = logit
		candidates[index].rerank = rerankProbability(logit)
	}
	return nil
}

// rerankProbability normalizes a finite logit. Float64 sigmoid can saturate;
// raw logits therefore remain an ordering tiebreak, never an invented margin.
// A normalized score is not calibrated answer-correctness probability.
func rerankProbability(logit float64) float64 {
	if math.IsNaN(logit) || math.IsInf(logit, 0) {
		return 0
	}
	if logit >= 0 {
		return 1 / (1 + math.Exp(-logit))
	}
	e := math.Exp(logit)
	return e / (1 + e)
}
