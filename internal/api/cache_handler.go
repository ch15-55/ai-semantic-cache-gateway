package api

import (
	"crypto/sha256"
	"encoding/json"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"net/http"
	"sync"
	"time"
)

// 缓存状态取值。会写入响应头 X-Cache-Status 与访问日志的 cache_status 字段。
//
// 之所以要区分这么多种"未命中"：压测报告需要解释"缓存为什么没起作用"。
// 如果只有 hit/miss 两种状态，一个因 temperature>0 而完全无法缓存的流量
// 会看起来像"缓存实现有问题"，排查方向会被完全带偏。
const (
	cacheStatusHit      = "HIT"
	cacheStatusMerged   = "MERGED"
	cacheStatusMiss     = "MISS"
	cacheStatusBypass   = "BYPASS"
	cacheStatusDisabled = "DISABLED"
	cacheStatusError    = "ERROR"
)

// 允许调用方显式绕过缓存的请求头。
// 典型用途：前端的"重新生成"按钮，或压测脚本构造的对照流量。
const headerCacheControl = "X-Cache-Control"

// headerCacheOutcome separates stored reads from singleflight waiters while
// preserving the established X-Cache-Status values.
const headerCacheOutcome = "X-Cache-Outcome"

// headerSemanticQueryMS is emitted only after an L3 lookup. It carries a
// rounded duration, no prompt/candidate data, and lets the independent
// acceptance runner calculate semantic-query P95 without parsing logs.
const headerSemanticQueryMS = "X-Semantic-Query-Ms"

// l3LatencyMS 是 L3 查询耗时在三个对外面上的**唯一取值点**。
//
// 三个面（访问日志字段 `semantic_query_ms`、响应头
// `X-Semantic-Query-Ms`、Prometheus 的 `routecache_l3_query_latency_ms`）
// 都必须取这一个函数的返回值。分别写 `elapsed.Seconds()*1000` /
// `elapsed.Milliseconds()` / `elapsed.Microseconds()/1000` 会让三者在
// 取整上各差一毫秒，而"响应头说 12ms、指标里最近的样本是 11.7ms"
// 这种不一致在排查时无法归因到任何一处。
//
// 取整口径固定为**毫秒截断**（`Milliseconds()`），与既有响应头一致。
func l3LatencyMS(elapsed time.Duration) float64 {
	return float64(elapsed.Milliseconds())
}

// normalizeMessages 从请求体中取出 messages 并规范化。
//
// 单独抽出这个函数是为了让"构造缓存键"与"提取前缀亲和"共用同一份
// 规范化结果。两处若各自规范化，任何细微差异都会导致同一条请求
// 在缓存与亲和两个子系统里被当成不同的提示词。
// normMemo keeps one request's normalized messages for the second reader
// (cache key, then prefix affinity). Semantic traffic is unique per request,
// so this is not a cross-request hit cache. The entry only has to survive
// LookupSemantic, whose budget is 100ms, before Pick hashes the same body.
const normMemoCap = 4096

var normMemo = struct {
	sync.Mutex
	items    map[[32]byte][]byte
	prefixes map[[32]byte]string
}{}

// A normalized body is only needed while its handler is running. Deleting an
// entry cannot invalidate slices already held by concurrent identical requests;
// another reader can always rebuild the same canonical bytes on a miss.
func forgetNormalizedMessages(body []byte) {
	key := sha256.Sum256(body)
	normMemo.Lock()
	delete(normMemo.items, key)
	delete(normMemo.prefixes, key)
	normMemo.Unlock()
}

func normalizeMessages(body []byte) ([]byte, error) {
	return normalizeMessagesWith(body, nil, false)
}

// normalizeMessagesWith 与 normalizeMessages 相同。haveMessages 为 true 时
// 直接使用接入层已经解出的 messages，不再把整份请求体解析第二遍。
func normalizeMessagesWith(body []byte, messages json.RawMessage, haveMessages bool) ([]byte, error) {
	var key [32]byte
	if len(body) > 0 {
		key = sha256.Sum256(body)
		normMemo.Lock()
		if cached, ok := normMemo.items[key]; ok {
			normMemo.Unlock()
			return cached, nil
		}
		normMemo.Unlock()
	}

	rawMessages := messages
	if !haveMessages {
		var raw struct {
			Messages json.RawMessage `json:"messages"`
		}
		if err := json.Unmarshal(body, &raw); err != nil {
			return nil, err
		}
		rawMessages = raw.Messages
	}
	normalized, err := cache.NormalizeMessages(rawMessages)
	if err != nil || len(body) == 0 {
		return normalized, err
	}

	normMemo.Lock()
	if normMemo.items == nil {
		normMemo.items = make(map[[32]byte][]byte, normMemoCap)
	}
	// Keep active readers reusable during overload rather than evicting every
	// entry at once. A full memo only skips retaining this new result.
	if len(normMemo.items) < normMemoCap {
		normMemo.items[key] = normalized
	}
	normMemo.Unlock()
	return normalized, nil
}

// buildLookup 构造缓存键并执行一次查询。
func (s *Server) buildLookup(
	model string,
	modelCfg *config.ModelConfig,
	body []byte,
	req chatRequest,
	r *http.Request,
	access ...map[string]any,
) (cache.LookupResult, error) {
	started := time.Now()
	raw, ok := lookupParameterFields(body)
	var params cache.GenerationParams
	var err error
	if ok {
		params, err = cache.ExtractParamsFromFields(raw)
	} else {
		params, err = cache.ExtractParams(body)
	}
	if err != nil {
		return cache.LookupResult{}, err
	}

	normalized, err := normalizeMessagesWith(body, req.Messages, true)
	if err != nil {
		return cache.LookupResult{}, err
	}

	principal := s.principalFromRequest(r)

	keyInput := cache.KeyInput{
		TenantID:           principal.TenantID,
		Model:              model,
		ModelRevision:      modelRevision(modelCfg),
		NormalizedMessages: normalized,
		Parameters:         params,
		Extra:              namespaceExtras(modelCfg),
	}
	if s.cache.SemanticEnabled() {
		if scope := cache.LongPromptPrefixScope(req.Messages); scope != "" {
			if keyInput.Extra == nil {
				keyInput.Extra = make(map[string]string, 1)
			}
			keyInput.Extra["long_prompt_prefix"] = scope
		}
	}
	if req.pii != nil {
		if keyInput.Extra == nil {
			keyInput.Extra = make(map[string]string, 1)
		}
		keyInput.Extra["pii_redaction"] = req.pii.revision
	}
	if req.cascadeScope != "" {
		if keyInput.ModelRevision == "" {
			keyInput.ModelRevision = model
		}
		if keyInput.Extra == nil {
			keyInput.Extra = make(map[string]string, 1)
		}
		keyInput.Extra["cascade"] = req.cascadeScope
	}

	checkInput := cache.CheckInput{
		Temperature:    params.Temperature,
		Tools:          params.Tools,
		HasToolChoice:  params.HasToolChoice(),
		ResponseFormat: params.ResponseFormat,
		Stream:         req.Stream,
		ForceBypass:    wantsBypass(r) || req.invalidCacheTags || req.cascadeMulti,
		Text:           cache.CollectText(normalized),
	}
	if !checkInput.ForceBypass && len(req.cacheTags) > 0 {
		if err := s.cache.BindTags(r.Context(), &keyInput, req.cacheTags); err != nil {
			checkInput.ForceBypass = true
			if len(access) > 0 {
				access[0]["cache_tags_reason"] = "generation_unavailable"
			}
		}
	}

	// 上下文长度只用于"超长请求不缓存"的判断，用体量近似即可，
	// 不必调用估算器做完整解析——这里已经在关键路径上了。
	checkInput.EstimatedTokens = len(normalized) / 2

	lookupStarted := time.Now()
	var result cache.LookupResult
	if req.toolPolicy != nil {
		result, err = s.cache.LookupWithPolicy(keyInput, checkInput, s.cachePolicy(req.toolPolicy))
	} else {
		result, err = s.cache.Lookup(keyInput, checkInput)
	}
	if len(access) > 0 {
		access[0]["gateway_cache_input_ms"] = lookupStarted.Sub(started).Seconds() * 1000
		access[0]["gateway_cache_exact_ms"] = time.Since(lookupStarted).Seconds() * 1000
	}
	return result, err
}

func (s *Server) cachePolicy(override *config.CachePolicyConfig) cache.Policy {
	policy := s.cache.Policy()
	if override != nil {
		policy.DenyTools = override.DenyTools
		policy.ReadOnlyTools = override.ReadOnlyTools
		policy.AutoDetectReadonlyAnnotations = override.AutoDetectReadonlyAnnotations
	}
	return policy
}
