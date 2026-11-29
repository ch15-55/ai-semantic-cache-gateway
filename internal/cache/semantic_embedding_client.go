// 模块边界声明
// 职责 Embedding 客户端、连接复用及故障重试。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"maas-smart-gateway/internal/backend"
)

// rememberEmbedding keeps the foreground computation for the profile worker.
// Actual embedding input, service identity, non-generation scopes, evidence and
// history form the key; raw question/profile/answer identity is not changed.
func (s *semanticCache) rememberEmbedding(query semanticEntry, v []float64) {
	if s == nil || query.Question == "" || len(v) == 0 || s.opts.ProfileQueueCapacity <= 0 {
		return
	}
	digest := s.opts.embeddingKey(query)
	key := hex.EncodeToString(digest[:])
	s.embedMu.Lock()
	defer s.embedMu.Unlock()
	if s.embedMemo == nil {
		s.embedMemo = make(map[string][]float64)
	}
	if _, ok := s.embedMemo[key]; ok {
		return
	}
	if len(s.embedOrder) >= s.opts.ProfileQueueCapacity {
		oldest := s.embedOrder[0]
		s.embedOrder = s.embedOrder[1:]
		delete(s.embedMemo, oldest)
		s.profileMemoStats.capacityEvictions.Add(1)
	}
	s.embedMemo[key] = append([]float64(nil), v...)
	s.embedOrder = append(s.embedOrder, key)
	s.profileMemoStats.stores.Add(1)
}

// embedQuestion reuses only the same embedding computation identity for profile
// work. Capacity remains ProfileQueueCapacity and cancellation still wins over
// a memo hit. The foreground and profile worker use identical actual inputs.
func (s *semanticCache) embedQuestion(ctx context.Context, query semanticEntry) ([]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	question := s.opts.embeddingQuestion(query)
	digest := semanticEmbeddingInputKey(s.opts.Embedding, query, question)
	if vector := s.cachedProfileEmbedding(ctx, query, digest); vector != nil {
		return vector, nil
	}
	// Defer only missing vectors. Already computed vectors can still be
	// written while lookup is busy or the online breaker is cooling down.
	if s.profileEmbedding != nil {
		select {
		case s.profileEmbedding <- struct{}{}:
			defer func() { <-s.profileEmbedding }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.breaker.state(time.Now()) != 0 {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	ctx, release, ok := s.beginBackgroundEmbedding(ctx)
	if !ok {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	defer release()
	vector, err := embed(context.WithValue(ctx, semanticProfileEmbeddingKey{}, true), s.profileEmbeddingService(), question)
	if context.Cause(ctx) == errSemanticProfileEmbeddingDeferred {
		return nil, errSemanticProfileEmbeddingDeferred
	}
	return vector, err
}

func (s *semanticCache) cachedProfileEmbedding(ctx context.Context, query semanticEntry, digest [sha256.Size]byte) []float64 {
	key := hex.EncodeToString(digest[:])
	s.embedMu.Lock()
	if vector, ok := s.embedMemo[key]; ok {
		s.profileMemoStats.hits.Add(1)
		out := append([]float64(nil), vector...)
		s.embedMu.Unlock()
		return out
	}
	if s.opts.ProfileQueueCapacity > 0 {
		s.profileMemoStats.misses.Add(1)
	}
	s.embedMu.Unlock()
	vector, _ := s.embeddingFlights.completed(ctx, s.opts, query)
	return vector
}

func (s *semanticCache) profileEmbeddingService() SemanticServiceOptions {
	service := s.opts.Embedding
	if s.opts.ProfileEmbeddingTimeout > 0 {
		service.Timeout = s.opts.ProfileEmbeddingTimeout
	}
	return service
}

// semanticClients keeps one HTTP client per L3 dependency so that consecutive
// L3 queries reuse a keep-alive connection instead of opening a new one.
//
// The previous implementation built `&http.Client{Timeout: ...}` inside every
// call.  A fresh client means a fresh Transport, so every embedding and every
// rerank paid a TCP handshake again, and the closed sockets piled up in
// TIME_WAIT on a query-per-request workload.  Reuse is the cheapest latency win
// available here and it changes no score, threshold or judgment.
//
// The key is endpoint + timeout, so two configured services with different
// budgets never share a client, and a profile worker racing a request path
// cannot inherit the other's timeout.  The map is bounded by the number of
// configured endpoints, so it needs no eviction.
var semanticClients sync.Map // map[string]*http.Client

func semanticHTTPClient(service SemanticServiceOptions) *http.Client {
	key := service.Endpoint + "\x00" + service.Timeout.String()
	if c, ok := semanticClients.Load(key); ok {
		return c.(*http.Client)
	}
	transport := &http.Transport{
		Proxy:               backend.ProxyUnlessLoopback,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     90 * time.Second,
	}
	client := &http.Client{Timeout: service.Timeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	actual, _ := semanticClients.LoadOrStore(key, client)
	return actual.(*http.Client)
}

// Malformed Location headers fail before CheckRedirect runs. Do not expose
// those target URLs in dependency errors; retain causes for cancellation checks.
type semanticHTTPError struct{ cause error }

func (e semanticHTTPError) Error() string { return "semantic dependency HTTP request failed" }

func (e semanticHTTPError) Unwrap() error { return e.cause }

func doSemanticHTTP(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := client.Do(req)
	if err != nil {
		return nil, semanticHTTPError{cause: err}
	}
	return resp, nil
}

func embed(ctx context.Context, service SemanticServiceOptions, input string) ([]float64, error) {
	return embedWithClient(ctx, service, input, nil)
}

func embedWithClient(ctx context.Context, service SemanticServiceOptions, input string, client *http.Client) ([]float64, error) {
	return runSemanticPool(ctx, service, func(ctx context.Context, endpoint SemanticServiceOptions) ([]float64, error) {
		data, err := embedInputWithClient(ctx, endpoint, input, client)
		if err != nil {
			return nil, err
		}
		if len(data) == 0 || len(data[0].Embedding) == 0 {
			return nil, errors.New("embedding 响应为空")
		}
		return data[0].Embedding, nil
	})
}

type semanticEmbeddingDatum struct {
	Index     *int      `json:"index"`
	Embedding []float64 `json:"embedding"`
}

var errSemanticEmbeddingBadGateway = errors.New("embedding HTTP 502")

func embedInputWithClient(ctx context.Context, service SemanticServiceOptions, input any, client *http.Client) ([]semanticEmbeddingDatum, error) {
	if client == nil {
		client = semanticHTTPClient(service)
	}
	timeout := service.Timeout
	if client.Timeout > 0 && (timeout <= 0 || client.Timeout < timeout) {
		timeout = client.Timeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	body, _ := json.Marshal(map[string]any{"model": service.Model, "input": input})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	priority := "lookup"
	if background, _ := ctx.Value(semanticProfileEmbeddingKey{}).(bool); background {
		priority = "background"
	}
	req.Header.Set("X-RouteCache-Embedding-Priority", priority)
	if service.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+service.APIKey)
	}
	finishObservation := semanticObserveRPC(ctx)
	defer finishObservation()
	started := time.Now()
	data, err := requestSemanticEmbedding(client, req, service.MaxResponseBytes)
	if service.pool != nil || ctx.Err() != nil || !retrySemanticEmbedding(err, time.Since(started)) {
		return data, err
	}
	// Embedding is read-only. Replay the POST body once under the same deadline.
	retry := req.Clone(ctx)
	retry.Body = io.NopCloser(bytes.NewReader(body))
	return requestSemanticEmbedding(client, retry, service.MaxResponseBytes)
}

func retrySemanticEmbedding(err error, elapsed time.Duration) bool {
	// Older llama adapters convert an early socket failure to a generic 502.
	if errors.Is(err, errSemanticEmbeddingBadGateway) {
		return elapsed <= 25*time.Millisecond
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	// Winsock reports native WSAECONNABORTED and WSAECONNRESET errno values.
	return runtime.GOOS == "windows" && (errors.Is(err, syscall.Errno(10053)) || errors.Is(err, syscall.Errno(10054)))
}

func requestSemanticEmbedding(client *http.Client, req *http.Request, maxResponseBytes int64) ([]semanticEmbeddingDatum, error) {
	ctx := req.Context()
	if deadline, ok := ctx.Deadline(); ok {
		budget := time.Until(deadline)
		if budget > 0 {
			req.Header.Set("X-RouteCache-Embedding-Timeout-Ms", strconv.FormatInt(max(1, budget.Milliseconds()), 10))
		}
	}
	semanticRecordRPC(ctx, semanticRPCEmbedding)
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusBadGateway {
		return nil, errSemanticEmbeddingBadGateway
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("embedding HTTP %d", resp.StatusCode)
	}
	var decoded struct {
		Data []semanticEmbeddingDatum `json:"data"`
	}
	if err := decodeSemanticResponse(resp, maxResponseBytes, &decoded); err != nil {
		return nil, err
	}
	return decoded.Data, nil
}
