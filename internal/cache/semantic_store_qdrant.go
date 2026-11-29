// 模块边界声明
// 职责 Qdrant 存储实现和载荷映射。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// qdrantSemanticStore uses Qdrant's REST points API.  The payload carries
// only scoped hashes for isolation dimensions; raw prompt/response data is
// still retained as the cache record and must therefore pass M8's sensitive
// content gate before it can reach this store.
type qdrantSemanticStore struct {
	indexMu       sync.Mutex
	indexedFields int
	opts          SemanticVectorStoreOptions
	client        *http.Client
	timeout       time.Duration
}

func newQdrantSemanticStore(opts SemanticVectorStoreOptions, timeout time.Duration) *qdrantSemanticStore {
	if opts.ScrollPageSize == 0 {
		opts.ScrollPageSize = DefaultSemanticVectorScrollPageSize
	}
	client := semanticHTTPClient(SemanticServiceOptions{Endpoint: opts.Address, Timeout: timeout})
	if opts.SearchConcurrency > 0 {
		// A canceled HTTP caller can leave its dial unwinding. Bound those
		// dials as well as foreground work; reserve one connection for the
		// single background profile/snapshot worker. Never mutate a shared client.
		bounded := *client
		transport := client.Transport.(*http.Transport).Clone()
		capacity := opts.SearchConcurrency + 1
		transport.MaxConnsPerHost = capacity
		transport.MaxIdleConnsPerHost = capacity
		transport.MaxIdleConns = max(transport.MaxIdleConns, capacity)
		bounded.Transport = transport
		client = &bounded
	}
	return &qdrantSemanticStore{opts: opts, timeout: timeout, client: client}
}

func (s *qdrantSemanticStore) endpoint(path string) string {
	return strings.TrimRight(s.opts.Address, "/") + "/collections/" + s.opts.Collection + path
}

func (s *qdrantSemanticStore) do(ctx context.Context, method, path string, body any, target any) error {
	return s.doWithClient(ctx, s.client, method, path, body, target)
}

func (s *qdrantSemanticStore) doWithClient(ctx context.Context, client *http.Client, method, path string, body any, target any) error {
	var r bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&r).Encode(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.endpoint(path), &r)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.opts.APIKey != "" {
		req.Header.Set("api-key", s.opts.APIKey)
	}
	finishObservation := semanticObserveRPC(ctx)
	defer finishObservation()
	semanticRecordRPC(ctx, semanticVectorRPCKind(method, path))
	resp, err := doSemanticHTTP(client, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("qdrant HTTP %d", resp.StatusCode)
	}
	// A successful response, including its trailing bytes, shares one finite
	// response budget. Never use a partial oversized JSON response.
	return decodeSemanticResponse(resp, s.opts.MaxResponseBytes, target)
}

func (s *qdrantSemanticStore) Search(ctx context.Context, q semanticEntry, vector []float64, limit int) (semanticSearchOutcome, error) {
	return s.search(ctx, q, vector, limit, nil)
}

// SearchWithin 把第一阶段的候选集下推给向量库（has_id 过滤）。
//
// 若部署的 Qdrant 不支持 has_id，本次调用会返回错误 —— 调用方（semanticCache.search）
// 不会因此升级为全量检索，而是按 failure-open 回源一次。为了不把「一个可选的
// 优化」变成「一个可用性风险」，生产配置应先用一次探针确认该能力；
// 未确认时把 stage1 关闭（stage1.enabled=false）即可回到完全不变的行为。
func (s *qdrantSemanticStore) SearchWithin(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	if len(ids) == 0 {
		return s.search(ctx, q, vector, limit, nil)
	}
	return s.search(ctx, q, vector, limit, ids)
}

func (s *qdrantSemanticStore) search(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	must := []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}, {"key": "tenant_scope", "match": map[string]string{"value": q.TenantScope}}, {"key": "model_scope", "match": map[string]string{"value": q.ModelScope}}, {"key": "revision_scope", "match": map[string]string{"value": q.RevisionScope}}, {"key": "knowledge_scope", "match": map[string]string{"value": q.KnowledgeScope}}, {"key": "constraint_scope", "match": map[string]string{"value": q.ConstraintScope}}, {"key": "extra_scope", "match": map[string]string{"value": q.ExtraScope}}, {"key": "prompt_scope", "match": map[string]string{"value": q.PromptScope}}}
	if len(ids) > 0 {
		must = append(must, map[string]any{"has_id": ids})
	}
	filter := map[string]any{"must": must}
	body := map[string]any{"query": vector, "filter": filter, "limit": limit, "with_payload": true}
	if s.opts.HNSWEF > 0 {
		body["params"] = map[string]any{"hnsw_ef": s.opts.HNSWEF}
	}
	// A query without dialogue history cannot use the session score. Avoid
	// transferring and decoding potentially large, unused profile histories.
	_, closedTask := semanticClosedTaskProjection(q)
	if q.Session == "" && !closedTask {
		body["with_payload"] = map[string]any{"exclude": []string{"session"}}
	}
	var out struct {
		Result struct {
			Points []struct {
				ID      string         `json:"id"`
				Payload map[string]any `json:"payload"`
				Score   float64        `json:"score"`
			} `json:"points"`
		} `json:"result"`
	}
	err := s.do(ctx, http.MethodPost, "/points/query", body, &out)
	if err != nil {
		return semanticSearchOutcome{}, err
	}
	result := semanticSearchOutcome{Items: make([]semanticEntry, 0, len(out.Result.Points))}
	now := time.Now()
	var diagnosticRows []map[string]any
	for rank, p := range out.Result.Points {
		e, ok := qdrantEntry(p.Payload)
		if q.diagnostic != nil && len(diagnosticRows) < semanticDiagnosticWireLimit {
			row := semanticDiagnosticCandidate(q, e, p.ID, rank+1, ok, now)
			row["profile_payload_sha256"] = semanticDiagnosticDigest(p.Payload)
			row["dense_score"] = p.Score
			row["vector_digest_known"] = false
			diagnosticRows = append(diagnosticRows, row)
		}
		if !ok {
			result.FenceRejected++
			continue
		}
		if !e.ExpiresAt.After(now) {
			result.ExpiredRejected++
			continue
		}
		if !sameSemanticFence(q, e) {
			result.FenceRejected++
			continue
		}
		e.ID = p.ID
		e.DenseScore = p.Score
		result.Items = append(result.Items, e)
	}
	semanticDiagnosticSearch(q, diagnosticRows, len(out.Result.Points), "server_response_order", now)
	return result, nil
}

// Load 用 scroll 只取元数据（with_vector=false），供第一阶段的本地索引使用。
//
// 这是**启动期与周期刷新的网络调用，不是每请求**。它刻意不取向量：第一阶段
// 只需要围栏、槽位与关键词，取向量会把这个一次性成本放大到没有必要的量级。
func (s *qdrantSemanticStore) Load(ctx context.Context, limit int) ([]semanticEntry, error) {
	if limit <= 0 {
		limit = DefaultStage1Options().IndexMaxEntries
	}
	body := map[string]any{
		"filter": map[string]any{"must": []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}}},
		"limit":  limit,
		"with_payload": map[string]any{"include": []string{
			"tenant_scope", "model_scope", "revision_scope", "knowledge_scope",
			"constraint_scope", "extra_scope", "prompt_scope", "question", "evidence",
			"slots", "stored_at", "expires_at", "profile_identity_version", "session", "closed_context_free",
		}},
		"with_vector": false,
	}
	var out struct {
		Result struct {
			Points []struct {
				ID      string         `json:"id"`
				Payload map[string]any `json:"payload"`
			} `json:"points"`
			NextPageOffset json.RawMessage `json:"next_page_offset"`
		} `json:"result"`
	}
	client := s.client
	if _, bounded := ctx.Deadline(); bounded {
		// Keep the same connection pool. Only this bounded metadata read uses
		// its caller's background budget rather than the online query timeout.
		background := *client
		background.Timeout = 0
		client = &background
	}
	if err := s.doWithClient(ctx, client, http.MethodPost, "/points/scroll", body, &out); err != nil {
		return nil, err
	}
	if offset := bytes.TrimSpace(out.Result.NextPageOffset); len(offset) > 0 && !bytes.Equal(offset, []byte("null")) {
		return nil, errors.New("semantic index snapshot is incomplete")
	}
	entries := make([]semanticEntry, 0, len(out.Result.Points))
	for _, p := range out.Result.Points {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e, ok := qdrantEntry(p.Payload)
		if !ok || p.ID == "" {
			return nil, errors.New("semantic index snapshot contains an invalid point")
		}
		e.ID = p.ID
		// Keep the proof, not private history, in the vector-free index input.
		e.indexSessionDigest = sha256.Sum256([]byte(e.Session))
		e.Session = ""
		entries = append(entries, e)
	}
	return entries, nil
}

func semanticPayload(e semanticEntry) map[string]any {
	payload := map[string]any{"entry_kind": "routecache_semantic", "profile_identity_version": semanticProfileIdentityVersion, "tenant_scope": e.TenantScope, "model_scope": e.ModelScope, "revision_scope": e.RevisionScope, "knowledge_scope": e.KnowledgeScope, "constraint_scope": e.ConstraintScope, "extra_scope": e.ExtraScope, "prompt_scope": e.PromptScope, "question": e.Question, "evidence": e.Evidence, "session": e.Session, "slots": e.Slots, "value": base64.StdEncoding.EncodeToString(e.Value), "content_type": e.ContentType, "stored_at": e.StoredAt.Unix(), "expires_at": e.ExpiresAt.Unix()}
	if e.Origin.CascadeTier != "" {
		payload["cascade_tier"] = e.Origin.CascadeTier
	}
	if e.LifecycleOwner != "" && e.LifecycleGroup != "" {
		payload["lifecycle_owner"] = e.LifecycleOwner
		payload["lifecycle_group"] = e.LifecycleGroup
		payload["lifecycle_created_ms"] = e.StoredAt.UnixMilli()
	}
	payload["closed_context_free"] = e.taskContextFree && e.Evidence == "" && e.Session == ""
	if len(e.tagRefs.Names) > 0 {
		payload["cache_tags"] = e.tagRefs.Names
	}
	return payload
}

func (s *qdrantSemanticStore) Put(ctx context.Context, e semanticEntry) error {
	payload := semanticPayload(e)
	return s.do(ctx, http.MethodPut, "/points?wait=true", map[string]any{"points": []any{map[string]any{"id": e.ID, "vector": e.Vector, "payload": payload}}}, nil)
}

func (s *qdrantSemanticStore) Probe(ctx context.Context, vector []float64) error {
	var out struct {
		Result struct {
			Config struct {
				Params struct {
					Vectors struct {
						Size int `json:"size"`
					} `json:"vectors"`
				} `json:"params"`
			} `json:"config"`
		} `json:"result"`
	}
	if err := s.do(ctx, http.MethodGet, "", nil, &out); err != nil {
		return err
	}
	if out.Result.Config.Params.Vectors.Size != len(vector) {
		return fmt.Errorf("qdrant vector size=%d, embedding size=%d", out.Result.Config.Params.Vectors.Size, len(vector))
	}
	return nil
}

func (s *qdrantSemanticStore) PurgeExpired(time.Time) int { return 0 }

func (s *qdrantSemanticStore) Reset() {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	// A shared collection may contain other data. Delete only RouteCache's
	// explicitly marked semantic entries.
	_ = s.do(ctx, http.MethodPost, "/points/delete?wait=true", map[string]any{"filter": map[string]any{"must": []map[string]any{{"key": "entry_kind", "match": map[string]string{"value": "routecache_semantic"}}}}}, nil)
}

func qdrantEntry(p map[string]any) (semanticEntry, bool) {
	// Only absence denotes an unversioned legacy profile. An unsupported
	// marker must not silently fall back to legacy on any read path.
	if raw, present := p["profile_identity_version"]; present {
		if version, ok := raw.(string); !ok || version != semanticProfileIdentityVersion {
			return semanticEntry{}, false
		}
	}
	get := func(k string) string { v, _ := p[k].(string); return v }
	evidence, evidenceKnown := p["evidence"].(string)
	session, sessionKnown := p["session"].(string)
	_, sessionPresent := p["session"]
	contextFree := evidenceKnown && sessionKnown && evidence == "" && session == ""
	if marker, present := p["closed_context_free"]; present {
		flag, valid := marker.(bool)
		contextFree = valid && flag && evidenceKnown && evidence == "" && (!sessionPresent || (sessionKnown && session == ""))
	}
	stored, ok1 := p["stored_at"].(float64)
	expires, ok2 := p["expires_at"].(float64)
	value, err := base64.StdEncoding.DecodeString(get("value"))
	if !ok1 || !ok2 || err != nil {
		return semanticEntry{}, false
	}
	slots := map[string]string{}
	if raw, ok := p["slots"].(map[string]any); ok {
		for k, v := range raw {
			if s, ok := v.(string); ok {
				slots[k] = s
			}
		}
	}
	return semanticEntry{TenantScope: get("tenant_scope"), ModelScope: get("model_scope"), RevisionScope: get("revision_scope"), KnowledgeScope: get("knowledge_scope"), ConstraintScope: get("constraint_scope"), ExtraScope: get("extra_scope"), PromptScope: get("prompt_scope"), Question: get("question"), Evidence: evidence, Session: session, taskContextFree: contextFree, Slots: slots, Value: value, ContentType: get("content_type"), Origin: AnswerOrigin{CascadeTier: get("cascade_tier")}, StoredAt: time.Unix(int64(stored), 0), ExpiresAt: time.Unix(int64(expires), 0)}, true
}
