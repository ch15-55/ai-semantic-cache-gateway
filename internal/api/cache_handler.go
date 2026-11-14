package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

// serveLiveSubscriber streams one subscriber's independent view of a flight.
// Writes happen only in this goroutine; the upstream producer only publishes
// complete frames into the bounded cache journal.
func (s *Server) serveLiveSubscriber(w http.ResponseWriter, r *http.Request, sub *cache.LiveSubscription, fields map[string]any, start time.Time, outcome string, headersPrepared bool) {
	observation := scalarObservationOf(fields)
	defer sub.Close()
	if outcome == "MERGE_WAITER" {
		fields["cache_status"] = cacheStatusMerged
		s.recordHitMetrics(cacheStatusMerged, "merge")
	} else {
		fields["cache_status"] = cacheStatusMiss
	}
	fields["cache_outcome"] = outcome
	if outcome == "MERGE_WAITER" {
		fields["cache_layer"] = "merge"
	}
	fields["cache_delivery_mode"] = "live_fanout"
	fields["delivery_mode"] = "live_fanout"
	if !headersPrepared {
		w.Header().Set("X-Cache-Status", fields["cache_status"].(string))
		w.Header().Set(headerCacheOutcome, outcome)
		w.Header().Set("X-Singleflight-Delivery-Mode", "live_fanout")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		fields["status"] = http.StatusInternalServerError
		fields["error"] = "live fanout requires a flushing ResponseWriter"
		s.logAccess(fields, start)
		return
	}
	timeoutMS := s.cfg.Load().Cache.SingleflightSettings().SubscriberWriteTimeoutMS
	controller := http.NewResponseController(w)
	started := false
	complete := false
	frameCount := int64(0)
	writeFrame := func(frame []byte) error {
		if err := controller.SetWriteDeadline(time.Now().Add(time.Duration(timeoutMS) * time.Millisecond)); err != nil {
			return err
		}
		if !started {
			w.WriteHeader(http.StatusOK)
			started = true
		}
		n, err := w.Write(frame)
		if err == nil && n != len(frame) {
			err = io.ErrShortWrite
		}
		if err == nil {
			flusher.Flush()
		}
		return err
	}

	for {
		frame, ok, err := sub.Next(r.Context())
		if err != nil {
			if r.Context().Err() != nil {
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
				fields["delivery_complete"] = false
			} else {
				fields["error"] = err.Error()
				fields["delivery_complete"] = false
				if started {
					// 错误帧构造失败时不写畸形帧（`data: ` 后跟空载荷会让 SDK 二次报错），
					// 但这次失败不能没有遥测：原因并进既有 error 字段，状态码照下面口径记。
					payload, marshalErr := json.Marshal(ErrorResponse{Error: APIError{Message: "上游流式响应不完整: " + err.Error(), Type: ErrTypeUpstream, Code: "upstream_stream_broken"}})
					if marshalErr != nil {
						fields["error"] = "上游流式响应不完整: " + err.Error() + "；构造错误帧失败: " + marshalErr.Error()
					} else {
						_ = writeFrame(append(append([]byte("data: "), payload...), '\n', '\n'))
					}
					// HTTP 头已随首帧提交（见上面的 writeFrame），线上的状态码改不动、只能是
					// 200。访问日志的 status 与 requests_total 不跟着说谎：交付不完整一律记
					// 502，与「响应头尚未提交」的分支同码，也与 delivery_complete=false 同口径。
					fields["status"] = http.StatusBadGateway
				} else {
					WriteError(w, ErrGatewayInternal("流式响应未能完成"))
					fields["status"] = http.StatusBadGateway
				}
			}
			break
		}
		if !ok {
			complete = true
			fields["status"] = http.StatusOK
			break
		}
		if err := writeFrame(frame); err != nil {
			fields["error"] = "写 live fanout 响应失败: " + err.Error()
			fields["delivery_complete"] = false
			if r.Context().Err() != nil {
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
			} else {
				// 同上：响应已开始而交付不完整（写超时/短写），不得记 200。
				fields["status"] = http.StatusBadGateway
			}
			break
		}
		frameCount++
		if frameCount == 1 {
			at := time.Now()
			fields["cache_first_frame_unix_ns"] = at.UnixNano()
			fields["ttft_ns"] = at.Sub(start).Nanoseconds()
			// 只有"本次请求自己没有跑后端"的交付才允许把样本归入 cache 后端：合并等待者
			// 回放的是另一次生成的 prefix/tail，而 leader 的直播交付（outcome=MISS）背后
			// 是真实后端实例，写 cache 会把后端样本记进缓存组（见 docs/interfaces/api.md
			// 的「TTFT 残差反馈 M7」：不得把样本归入 cache 后端）。
			if outcome == "MERGE_WAITER" {
				fields["ttft_metric_backend_id"] = "cache"
			}
		}
		if !fieldsBool(fields, "cache_first_visible_seen") && sseFrameHasVisibleContent(frame) {
			at := time.Now()
			fields["cache_first_visible_seen"] = true
			fields["cache_first_visible_unix_ns"] = at.UnixNano()
			fields["first_visible_ttft_ns"] = at.Sub(start).Nanoseconds()
			observation.flushed(at)
		}
		if observation != nil && bytes.Equal(bytes.TrimSpace(frame), []byte("data: [DONE]")) {
			observation.responseTerminal(time.Now(), "live_sse_done_flush_return")
		}
	}
	fields["sse_frame_count"] = frameCount
	if complete {
		fields["delivery_complete"] = true
	}
}

func fieldsBool(fields map[string]any, key string) bool {
	v, _ := fields[key].(bool)
	return v
}

// sseFrameHasVisibleContent validates the complete event and inspects only
// choices[].delta.content. A single data line is borrowed without copying;
// multiline events are joined according to SSE semantics.
func sseFrameHasVisibleContent(frame []byte) bool {
	var data []byte
	combined := false
	for len(frame) > 0 {
		line := frame
		if i := bytes.IndexByte(frame, '\n'); i >= 0 {
			line, frame = frame[:i], frame[i+1:]
		} else {
			frame = nil
		}
		line = bytes.TrimSuffix(line, []byte("\r"))
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		value := bytes.TrimSpace(line[len("data:"):])
		if data == nil {
			data = value
			continue
		}
		if !combined {
			data = append([]byte(nil), data...)
			combined = true
		}
		data = append(data, '\n')
		data = append(data, value...)
	}
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return false
	}
	if !json.Valid(data) {
		return false
	}
	if visible, handled := sseJSONVisibleContent(data); handled {
		return visible
	}
	var payload struct {
		Choices []struct {
			Delta struct {
				Content json.RawMessage `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &payload) != nil {
		return false
	}
	for _, choice := range payload.Choices {
		content := bytes.TrimSpace(choice.Delta.Content)
		// Unmarshal above has already validated the value. A JSON string
		// with anything between its quotes decodes to non-empty text; an
		// array with any element retains the existing visible-parts rule.
		if len(content) > 2 && (content[0] == '"' ||
			(content[0] == '[' && len(bytes.TrimSpace(content[1:len(content)-1])) > 0)) {
			return true
		}
	}
	return false
}

// sseVisibilityObserver observes event boundaries without buffering delivery.
// ReadBytes owns each line, so the first data line can be borrowed until the
// separator; only multi-data events need a bounded private concatenation.
type sseVisibilityObserver struct {
	limit    int
	data     []byte
	combined bool
	overflow bool
}

func (o *sseVisibilityObserver) Observe(line []byte) (bool, time.Time) {
	if bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")) {
		data, overflow := o.data, o.overflow
		*o = sseVisibilityObserver{limit: o.limit}
		if overflow || len(data) == 0 {
			return false, time.Time{}
		}
		at := time.Now()
		return sseFrameHasVisibleContent(data), at
	}
	if o.overflow || !bytes.HasPrefix(line, []byte("data:")) {
		return false, time.Time{}
	}
	if len(line) > o.limit-len(o.data) {
		o.data = nil
		o.overflow = true
		return false, time.Time{}
	}
	if o.data == nil {
		o.data = line
		return false, time.Time{}
	}
	need := len(o.data) + len(line)
	if !o.combined || need > cap(o.data) {
		capacity := min(o.limit, max(need, 2*len(o.data)))
		data := make([]byte, len(o.data), capacity)
		copy(data, o.data)
		o.data = data
		o.combined = true
	}
	o.data = append(o.data, line...)
	return false, time.Time{}
}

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
) (cache.LookupResult, error) {
	params, err := cache.ExtractParams(body)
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

	checkInput := cache.CheckInput{
		Temperature:    params.Temperature,
		Tools:          params.Tools,
		ResponseFormat: params.ResponseFormat,
		Stream:         req.Stream,
		ForceBypass:    wantsBypass(r),
		Text:           cache.CollectText(normalized),
	}

	// 上下文长度只用于"超长请求不缓存"的判断，用体量近似即可，
	// 不必调用估算器做完整解析——这里已经在关键路径上了。
	checkInput.EstimatedTokens = len(normalized) / 2

	return s.cache.Lookup(keyInput, checkInput)
}

// recordCacheHit 把命中的缓存条目回放给客户端。
//
// wantStream 来自本次请求的 stream 字段，决定回放形态。
func (s *Server) recordCacheHit(
	fields map[string]any,
	lookup cache.LookupResult,
	start time.Time,
	w http.ResponseWriter,
	requestID string,
	wantStream bool,
	outcome string,
) {
	defer lookup.Entry.CompleteSemanticDelivery(false)
	// cache_status 必须在**任何提前返回之前**写入 fields。
	//
	// 这一点极易被忽略：fields 是访问日志与请求级指标的载体，
	// 若在缓存命中路径上忘了写，requests_total 里这批请求会被记成
	// cache_status="disabled"，而 /debug/cache 统计的命中数却正常。
	// 结果是"缓存统计说有命中，但指标里看不到命中"——
	// 对账不上，排查方向会被完全带偏。这类不一致必须在源头消除。
	status := cacheStatusHit
	if outcome == "MERGE_WAITER" {
		status = cacheStatusMerged
	}
	fields["cache_status"] = status
	fields["cache_outcome"] = outcome
	fields["cache_layer"] = lookup.Layer
	fields["cache_age_ms"] = time.Since(lookup.Entry.StoredAt).Milliseconds()

	// 命中路径与合并路径都走这里，统一记录指标。
	s.recordHitMetrics(status, lookup.Layer)

	contentType := lookup.Entry.ContentType
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}

	w.Header().Set("X-Cache-Status", status)
	w.Header().Set(headerCacheOutcome, outcome)
	mode, _ := fields["cache_delivery_mode"].(string)
	if mode == "" {
		mode = "complete_replay"
	}
	fields["cache_delivery_mode"] = mode
	fields["delivery_mode"] = mode
	w.Header().Set("X-Singleflight-Delivery-Mode", mode)
	setUnixTimeHeader(w.Header(), "X-Cache-Join-Enter-Unix-Ns", fields["cache_join_enter_unix_ns"])
	setUnixTimeHeader(w.Header(), "X-Cache-Join-Wake-Unix-Ns", fields["cache_join_wake_unix_ns"])
	setUnixTimeHeader(w.Header(), "X-Cache-Leader-Complete-Unix-Ns", fields["cache_leader_complete_unix_ns"])
	w.Header().Set("X-Cache-Layer", lookup.Layer) // 表达交付来源；显式 overlap 路径可能另有已取消的上游工作。
	w.Header().Set("Age", itoa64(int64(time.Since(lookup.Entry.StoredAt).Seconds())))

	// 命中路径不经过后端，因此不设置 X-Backend-Id：
	// 那个头表达的是"这个响应由哪个实例产出"，缓存命中时它没有意义，
	// 填一个值反而会误导排障。
	//
	// 回放方式必须服从**本次请求**要什么，而不是缓存条目恰好是什么形态。
	// 同一个内容可能被非流式请求写入、被流式请求读出；若按条目形态决定，
	// 一个 stream=true 的客户端会收到 Content-Type: application/json 的
	// 完整对象，SDK 按 SSE 解析时直接报错。
	delivered := false
	if wantStream {
		firstWriteAt := time.Time{}
		err := replayAsStream(w, contentType, lookup.Entry.Value, func() {
			if firstWriteAt.IsZero() {
				firstWriteAt = time.Now()
			}
		})
		delivered = err == nil
		if !firstWriteAt.IsZero() {
			s.recordCacheTTFT(fields, start, firstWriteAt)
			fields["cache_first_write_unix_ns"] = firstWriteAt.UnixNano()
		}
		if err != nil {
			fields["error"] = "写缓存流响应失败: " + err.Error()
			fields["delivery_complete"] = false
		}
	} else {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		err := writeCacheBody(w, lookup.Entry.Value, func() {
			firstWriteAt := time.Now()
			s.recordCacheTTFT(fields, start, firstWriteAt)
			fields["cache_first_write_unix_ns"] = firstWriteAt.UnixNano()
		})
		delivered = err == nil
		if err != nil {
			fields["error"] = "写缓存响应失败: " + err.Error()
			fields["delivery_complete"] = false
		}
	}

	lookup.Entry.CompleteSemanticDelivery(delivered)
	if observation := scalarObservationOf(fields); observation != nil {
		observation.responseTerminal(time.Now(), "cache_response_write_return")
	}
	fields["status"] = http.StatusOK
	s.logAccess(fields, start)
}

func setUnixTimeHeader(h http.Header, name string, value any) {
	if at, ok := value.(int64); ok && at > 0 {
		h.Set(name, strconv.FormatInt(at, 10))
	}
}

func (s *Server) recordCacheTTFT(fields map[string]any, start, firstWriteAt time.Time) {
	fields["ttft_metric_backend_id"] = "cache"
	fields["ttft_ns"] = firstWriteAt.Sub(start).Nanoseconds()
}

func writeCacheBody(w http.ResponseWriter, payload []byte, onFirstWrite func()) error {
	n, err := w.Write(payload)
	if n > 0 && onFirstWrite != nil {
		onFirstWrite()
	}
	if err != nil {
		return err
	}
	if n < len(payload) {
		return io.ErrShortWrite
	}
	return nil
}

// recordHitMetrics 记录一次缓存命中的指标。
//
// 单独抽出是因为命中路径有两个入口（直接命中已缓存条目、被 SingleFlight
// 合并），两处必须记录一致的指标，否则命中率会因入口不同而口径不一。
func (s *Server) recordHitMetrics(state string, layer string) {
	if s.metrics == nil {
		return
	}
	s.metrics.RecordCacheLookup(metricsCacheResult(state))
	if layer != "" {
		// 层标签用 "merge" 表达"未命中任何层但被合并"，
		// 与 L1/L2 区分开——它不走存储层，无法归入任何一层。
		s.metrics.RecordCacheLayerHit(layer)
	}
}

// storeCacheEntry 把后端响应写入缓存。
func (s *Server) storeCacheEntry(
	key cache.Key,
	value []byte,
	contentType string,
	bypassOnly bool,
	fields map[string]any,
) {
	if s.cache == nil || len(value) == 0 {
		return
	}
	if err := s.cache.Store(key, value, contentType, bypassOnly); err != nil {
		fields["cache_store_error"] = err.Error()
		return
	}
	if !bypassOnly {
		fields["cache_stored"] = true
	}
}

// Principal 是一次请求已确认的身份。
//
// 它由**鉴权结果**派生，而不是由请求头声明：租户标识是缓存键的第一维度、
// 也是限流的计价单位，一旦可以由调用方自选，就等于允许任何持有合法密钥的
// 调用方读写别人的缓存命名空间、消耗别人的配额。
type Principal struct {
	// TenantID 是缓存隔离与限流的维度。不可由调用方直接指定。
	TenantID string
	// KeyID 是身份来源标识（密钥哈希或 "anonymous"），用于审计与诊断。
	KeyID string
	// Source 说明租户标识是怎么来的，取值：
	//   "key_map"      来自配置的 key_tenants 映射
	//   "trusted_proxy" 来自可信代理转发的 X-Tenant-Id
	//   "key_hash"     由密钥哈希兜底派生
	//   "anonymous"    匿名模式
	//
	// 单独记录它的理由是排障：当"某个租户的缓存命中率异常"时，
	// 第一件要确认的就是这个租户标识到底是谁给的。
	Source string
}

// principalFromRequest 在鉴权之后构造身份。
//
// 取值优先级（与旧实现的关键差别在顺序上）：
//
//  1. 配置里的 key_tenants 映射 —— 显式、可审计，是生产上的正路；
//  2. **仅当请求来自可信代理时**才采信 X-Tenant-Id；
//  3. 否则用密钥哈希派生（不同密钥天然隔离，且不可伪造）。
//
// 旧实现把 X-Tenant-Id 放在第一位且不做来源校验，任何调用方都能
// 通过一个请求头把自己的租户改成别人的——缓存隔离与租户限流同时失效。
func (s *Server) principalFromRequest(r *http.Request) Principal {
	key := extractAPIKey(r)

	if key != "" {
		s.identityMu.RLock()
		tenant, mapped := s.keyTenants[key]
		s.identityMu.RUnlock()
		if mapped && tenant != "" {
			return Principal{TenantID: tenant, KeyID: cache.ShortHash(key, 16), Source: "key_map"}
		}
	}

	if key == "" {
		// 匿名模式（仅开发环境）：所有匿名请求共享一个命名空间。
		// 生产必须启用鉴权，因此不会走到这里。
		return Principal{TenantID: "anonymous", KeyID: "anonymous", Source: "anonymous"}
	}

	keyID := cache.ShortHash(key, 16)
	if v := strings.TrimSpace(r.Header.Get("X-Tenant-Id")); v != "" && s.fromTrustedProxy(r) {
		return Principal{TenantID: v, KeyID: keyID, Source: "trusted_proxy"}
	}

	return Principal{TenantID: "key:" + keyID, KeyID: keyID, Source: "key_hash"}
}

// fromTrustedProxy 判断请求是否来自配置中的可信反向代理。
//
// 未配置 trusted_proxies 时一律返回 false（不采信任何自带的租户头）——
// 默认安全：忘了配置的后果是"租户头被忽略"，而不是"租户头可伪造"。
func (s *Server) fromTrustedProxy(r *http.Request) bool {
	s.identityMu.RLock()
	proxies := s.trustedProxies
	s.identityMu.RUnlock()
	if len(proxies) == 0 {
		return false
	}

	// 只认 TCP 对端地址，绝不能用 clientIP(r)：
	// clientIP 在没有 XFF 时才回落到 RemoteAddr，而 X-Forwarded-For 是
	// 调用方可以任意伪造的头。拿它判断"是否来自可信代理"，等于让任何
	// 持合法业务密钥的人自封为可信代理，再用 X-Tenant-Id 冒充任意租户。
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	for _, p := range proxies {
		if p == host {
			return true
		}
		// 支持 CIDR 写法（例如 10.0.0.0/8）。
		if _, ipnet, err := net.ParseCIDR(p); err == nil {
			if ip := net.ParseIP(host); ip != nil && ipnet.Contains(ip) {
				return true
			}
		}
	}
	return false
}

// modelRevision 返回参与缓存键的模型版本标识。
//
// 权威来源是配置中的 cache_revision。旧配置没有该字段时，M0 会在加载时
// 兼容性回填 backend_model；接入层不再自行猜测版本语义。
func modelRevision(m *config.ModelConfig) string {
	if m == nil {
		return ""
	}
	if m.CacheRevision != "" {
		return m.CacheRevision
	}
	if m.BackendModel != "" {
		return m.BackendModel
	}
	return m.Name
}

// namespaceExtras 返回额外的命名空间维度。
//
// 对应任务书 9.2：模型版本、System Prompt、知识库版本或安全策略版本
// 变化时，切换命名空间即可让旧缓存整体失效，无需全量扫描删除。
func namespaceExtras(m *config.ModelConfig) map[string]string {
	if m == nil {
		return nil
	}
	out := map[string]string{}
	// 上下文容量参与命名空间：容量变化说明实例规格变了，
	// 对同一提示词的处理结果可能不同。
	if m.MaxContext > 0 {
		out["max_ctx"] = itoa64(int64(m.MaxContext))
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// wantsBypass 判断调用方是否显式要求绕过缓存。
func wantsBypass(r *http.Request) bool {
	v := strings.ToLower(strings.TrimSpace(r.Header.Get(headerCacheControl)))
	switch v {
	case "no-cache", "no-store", "bypass":
		return true
	}
	return false
}

// replayAsStream 把缓存的非流式响应体按 SSE 形式回放。
//
// 场景：客户端以 stream=true 请求，但该请求此前已被以非流式或流式形式
// 缓存过完整内容。此时直接把完整内容作为一个 SSE 数据块发回，
// 后面补 [DONE]，客户端仍能按标准 SSE 解析。
//
// 这个取舍的代价是"命中缓存时没有逐 token 的流式体验"，收益是
// 省掉一次完整推理。对一个以降低 TTFT 为目标的网关来说，
// 一次性拿到全部内容在延迟上严格优于逐步生成，因此是划算的。
func replayAsStream(w http.ResponseWriter, contentType string, payload []byte, onFirstWrite func()) error {
	flusher, ok := w.(http.Flusher)
	if !ok {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		return writeCacheBody(w, payload, onFirstWrite)
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// 缓存中存的是完整的 OpenAI chat.completion 对象；
	// 这里包成 chat.completion.chunk 形状，保持与真实流式一致的结构。
	wrapped := wrapAsChunk(payload)
	first := backendFormatSSE(wrapped)
	n, err := w.Write(first)
	if n > 0 && onFirstWrite != nil {
		onFirstWrite()
	}
	if err != nil {
		return err
	}
	if n < len(first) {
		return io.ErrShortWrite
	}
	done := []byte("data: [DONE]\n\n")
	n, err = w.Write(done)
	if err != nil {
		return err
	}
	if n < len(done) {
		return io.ErrShortWrite
	}
	flusher.Flush()
	return nil
}

// wrapAsChunk 把完整响应包装成单个流式分片。
//
// 若包装失败（例如字节不是合法 JSON），返回原始字节：
// 宁可结构不完全标准，也不要因为包装失败而丢内容。
func wrapAsChunk(payload []byte) []byte {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		return payload
	}

	// 取出 choices[0].message.content 与 finish_reason。
	var choices []struct {
		Message struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"message"`
		FinishReason *string `json:"finish_reason"`
	}
	if raw, ok := obj["choices"]; ok {
		if err := json.Unmarshal(raw, &choices); err != nil || len(choices) == 0 {
			return payload
		}
	} else {
		return payload
	}

	finish := "stop"
	if choices[0].FinishReason != nil {
		finish = *choices[0].FinishReason
	}

	chunk := map[string]any{
		"id":      json.RawMessage(`"cached"`),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   json.RawMessage(`"cached"`),
		"choices": []map[string]any{{
			"index":         0,
			"delta":         map[string]any{"role": "assistant", "content": choices[0].Message.Content},
			"finish_reason": finish,
		}},
	}
	if v, ok := obj["id"]; ok {
		chunk["id"] = v
	}
	if v, ok := obj["model"]; ok {
		chunk["model"] = v
	}
	if v, ok := obj["usage"]; ok {
		chunk["usage"] = v
	}

	out, err := json.Marshal(chunk)
	if err != nil {
		return payload
	}
	return out
}

// backendFormatSSE 把数据封装为一条 SSE 事件。
func backendFormatSSE(data []byte) []byte {
	var buf bytes.Buffer
	buf.Grow(len(data) + 8)
	buf.WriteString("data: ")
	buf.Write(data)
	buf.WriteString("\n\n")
	return buf.Bytes()
}

// streamCollector 把流式响应的分片收集起来，供写入缓存使用。
//
// 说明：这里收集的是**原始 SSE 文本**。写缓存时我们保存的是完整内容，
// 而不是分片序列——因为分片边界是实现细节，不同引擎的切分方式不同，
// 保存分片序列会让命中回放变得脆弱。回放时统一包装成单个分片
// （见 replayAsStream），结构上仍然合法。
//
// 收集器同时承担"提取 usage"的职责：TPOT 需要输出 Token 数才能计算，
// 而 usage 通常只出现在流末尾的那个分片里。让收集器顺带记录 usage，
// 可以避免为了这一项再遍历一遍全部字节。
type streamCollector struct {
	buf bytes.Buffer
	// limit 是收集上限，防止超长响应把内存吃满。
	limit int
	// overflow 表示已超限，此时放弃缓存该响应。
	overflow bool

	// completionTokens 是从 usage 分片中解析出的输出 Token 数。
	completionTokens int
	// promptTokens 是输入 Token 数。
	promptTokens int
	// usageSeen 表示是否成功解析到 usage。
	usageSeen bool

	// timingsChunk 是流里**最后一个**含 `timings` 的完整 SSE 事件 data 载荷。
	//
	// 为什么保留"最后一个"而不是第一个：实测 llama.cpp `:9101` 的 15 个 chunk 里
	// **只有末块**（带 finish_reason 的那一个）携带 `timings`，中间块一个都没有。
	// 取最后一次见到的，对"只在末块出现"与"每块都带且为累计值"两种后端都成立。
	//
	// 为什么不在热路径上直接解析：中间事件不需要解析，收尾时只解析一次。
	timingsChunk []byte
	// mockDiagnosticChunk preserves the distinct, explicitly Mock-only timing
	// envelope. It must never be parsed as llama.cpp `timings`.
	mockDiagnosticChunk []byte
	sseLine             []byte
	sseEventData        []byte
}

// newStreamCollector 创建收集器。
func newStreamCollector(limit int) *streamCollector {
	if limit <= 0 {
		limit = 1 << 20 // 1 MiB
	}
	return &streamCollector{limit: limit}
}

// Write 收集一个分片，并顺带解析其中的 usage。
func (c *streamCollector) Write(p []byte) {
	if c.overflow {
		return
	}
	if c.buf.Len()+len(p) > c.limit {
		c.overflow = true
		return
	}
	c.buf.Write(p)
	c.sseLine = append(c.sseLine, p...)
	for {
		nl := bytes.IndexByte(c.sseLine, '\n')
		if nl < 0 {
			break
		}
		line := bytes.TrimSuffix(c.sseLine[:nl], []byte{'\r'})
		line = append([]byte(nil), line...)
		c.sseLine = append(c.sseLine[:0], c.sseLine[nl+1:]...)
		if len(line) == 0 {
			c.scanEventData(c.sseEventData)
			c.sseEventData = c.sseEventData[:0]
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			value := line[len("data:"):]
			if len(value) > 0 && value[0] == ' ' {
				value = value[1:]
			}
			if len(c.sseEventData) > 0 {
				c.sseEventData = append(c.sseEventData, '\n')
			}
			c.sseEventData = append(c.sseEventData, value...)
		}
	}
}

func (c *streamCollector) scanEventData(payload []byte) {
	if len(payload) == 0 || bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
		return
	}
	if !c.usageSeen && bytes.Contains(payload, []byte(`"usage"`)) {
		prompt, completion, ok := parseUsage(payload)
		if ok {
			c.promptTokens, c.completionTokens, c.usageSeen = prompt, completion, true
		}
	}
	if bytes.Contains(payload, []byte(`"timings"`)) {
		c.timingsChunk = append(c.timingsChunk[:0], payload...)
	}
	if bytes.Contains(payload, []byte(`"mock_diagnostic"`)) {
		c.mockDiagnosticChunk = append(c.mockDiagnosticChunk[:0], payload...)
	}
}

// 完整 SSE 事件收齐后只保留最后一个携带 `timings` 的 data payload。
//
// ⚠️ **"末块必须被解析、中间块不需要"是刻意分开的两件事**，后来者不要为了
// 省一次 `bytes.Contains` 把这里也短路掉：
//
//	中间块：`timings` 整块不存在（9101 实测 13/14 个内容块都没有），
//	        一次 `bytes.Contains` 就返回，**不做 JSON 解析**；
//	末块  ：`timings.predicted_n` 是 llama.cpp 上**唯一**可得的输出 Token 数
//	        （它默认不发 `usage`），少了它整条纯解码 TPOT 链路就没有样本。
//
// 因此这里只做两件事：廉价预筛 + 保存原文。真正的解析发生在流式收尾，
// 每次请求**恰好一次**，而不是每个事件解析一次。
// Event data is joined with the SSE-required newline before JSON parsing so
// valid payloads split across multiple data lines remain recognizable.

// ExtractChatCompletion 从收集到的 SSE 文本中还原完整响应体。
// 若无法还原（例如没有 content），返回 nil。
func (c *streamCollector) ExtractChatCompletion(guarded bool) []byte {
	if c.overflow {
		return nil
	}
	var payloads [][]byte
	if guarded {
		payloads = cacheStreamEnvelope(c.buf.Bytes())
		if payloads == nil {
			return nil
		}
	} else {
		// Preserve the default-off transport contract. Guarded admission must
		// inspect the original events before this legacy normalization.
		for _, line := range strings.Split(c.buf.String(), "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			payload := strings.TrimPrefix(line, "data: ")
			if payload != "[DONE]" && payload != "" {
				payloads = append(payloads, []byte(payload))
			}
		}
	}

	var (
		id      string
		model   string
		content strings.Builder
		usage   json.RawMessage
		finish  string
		created int64
	)

	for _, payload := range payloads {
		var chunk struct {
			ID      string          `json:"id"`
			Model   string          `json:"model"`
			Created int64           `json:"created"`
			Usage   json.RawMessage `json:"usage"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(payload, &chunk); err != nil {
			if guarded {
				return nil
			}
			continue
		}

		if chunk.ID != "" {
			id = chunk.ID
		}
		if chunk.Model != "" {
			model = chunk.Model
		}
		if chunk.Created != 0 {
			created = chunk.Created
		}
		if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
			usage = chunk.Usage
		}
		for _, ch := range chunk.Choices {
			content.WriteString(ch.Delta.Content)
			content.WriteString(ch.Message.Content)
			if ch.FinishReason != nil {
				finish = *ch.FinishReason
			}
		}
	}

	if content.Len() == 0 {
		// 没有正文（例如纯工具调用）：放弃缓存，避免缓存一份空答。
		return nil
	}
	if finish == "" {
		finish = "stop" // Reachable only in the legacy, guard-disabled path.
	}
	if created == 0 {
		created = time.Now().Unix()
	}

	full := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": created,
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": content.String()},
			"finish_reason": finish,
		}},
	}
	if len(usage) > 0 {
		full["usage"] = usage
	}

	out, err := json.Marshal(full)
	if err != nil {
		return nil
	}
	return out
}

// drainAndClose 读空并关闭，用于确保连接可复用。
func drainAndClose(rc io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 4096))
	_ = rc.Close()
}

// itoa64 是 strconv.FormatInt 的本地封装。
func itoa64(n int64) string {
	return strconv.FormatInt(n, 10)
}
