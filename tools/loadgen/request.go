// 模块边界声明
// 职责 HTTP 客户端及压测请求执行。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
)

const maxHTTPConnectionsPerHost = 4096

// newHTTPClient 创建压测用的 HTTP 客户端。
//
// Client.Timeout 保持为 0；每个逻辑请求由有限 context deadline 保护。
// 连接建立另有 5s 期限，重定向被禁用。
func newHTTPClient(dialConcurrency ...int) *http.Client {
	capacity := defaultDialConcurrency
	if len(dialConcurrency) > 0 && dialConcurrency[0] > 0 {
		capacity = dialConcurrency[0]
	}
	return &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext: limitConcurrentDials(protocolDialContext, capacity),
			// One gateway host. Concurrency is the number of in-flight
			// connections; an idle cap below that closes the extras and
			// their TIME_WAIT entries share the ephemeral port range with
			// the gateway's own upstream dials.
			MaxIdleConns:        8192,
			MaxIdleConnsPerHost: 4096,
			// Also bound pending dials: Windows socket close can block, so
			// an unlimited dial fanout can exhaust OS threads.
			MaxConnsPerHost: maxHTTPConnectionsPerHost,
			IdleConnTimeout: 90 * time.Second,
			// 关闭压缩：避免解压开销混入延迟测量。
			DisableCompression: true,
		},
	}
}

func newProtocolHTTPClient(cfg Config) *http.Client {
	client := newHTTPClient(cfg.DialConcurrency)
	if cfg.HTTP2 {
		protocols := new(http.Protocols)
		protocols.SetHTTP2(true)
		protocols.SetUnencryptedHTTP2(true)
		client.Transport.(*http.Transport).Protocols = protocols
		if cfg.HTTP2Shards > 1 {
			client.Transport = newShardedTransport(client.Transport.(*http.Transport), cfg.HTTP2Shards)
		}
	}
	return client
}

// reqSpec 描述"要发哪一条请求"。
//
// 抽出来的原因：轨迹回放需要逐条指定 Prompt / System / max_tokens / stream，
// 而开环与闭环模式这些字段来自 Config。若给两条路径各写一份 HTTP 逻辑，
// 两面（以及两种模式）的测量口径迟早会漂移——那正是对照实验最怕的事。
type reqSpec struct {
	Index      int
	TraceIndex int
	Warmup     bool
	Kind       string
	System     string
	Prompt     string
	MaxTokens  int
	Stream     bool
	// LengthTier 是这条请求所属的输出长度档位（空 = 未启用混合长度）。
	LengthTier string
	// CacheCtl 是 Cache-Control 请求头，用于显式要求绕过缓存（BYPASS 对照）。
	CacheCtl string
	// ScheduledAt / DispatchLag 记录"计划派发时刻"与迟到量。
	ScheduledAt time.Time
	DispatchLag float64
	// WorkerIndex is the 1-based shard worker in closed-loop sharded replay;
	// zero means the shared FIFO scheduler was used.
	WorkerIndex int
	// Pick 是这条请求的正确性标记（意图 / 期望命中 / 期望答案 / 改写形态）。
	Pick promptPick
}

// doRequest 执行一次请求并测量指标（由当前负载模式推导请求参数）。
//
// tierName / maxTokens 由调用方按全局请求序号从档位表取出（见 Config.requestLength）：
// 未启用混合长度时这是 ("", cfg.MaxTokens)，与历史行为一致。
func doRequest(
	ctx context.Context,
	client *http.Client,
	cfg Config,
	systemPrompt string,
	pick promptPick,
	kind string,
	idx int,
	tierName string,
	maxTokens int,
	warmup bool,
) Sample {
	return doRequestWith(ctx, client, cfg, reqSpec{
		Index:      idx,
		Kind:       kind,
		System:     systemPrompt,
		Prompt:     pick.Prompt,
		MaxTokens:  maxTokens,
		LengthTier: tierName,
		Stream:     cfg.Stream,
		Pick:       pick,
		Warmup:     warmup,
	})
}

// doRequestWith 执行一次请求并测量指标。
func doRequestWith(
	ctx context.Context,
	client *http.Client,
	cfg Config,
	spec reqSpec,
) (s Sample) {
	s = Sample{
		Index:         spec.Index,
		TraceIndex:    spec.TraceIndex,
		Warmup:        spec.Warmup,
		Kind:          spec.Kind,
		StartedAt:     time.Now(),
		DispatchLagMS: spec.DispatchLag,
		LengthTier:    spec.LengthTier,
		MaxTokens:     spec.MaxTokens,
		WorkerIndex:   spec.WorkerIndex,

		IntentID:         spec.Pick.IntentID,
		ExpectedL3Hit:    spec.Pick.ExpectedL3Hit,
		ExpectedAnswerID: spec.Pick.ExpectedAnswerID,
		RewriteKind:      spec.Pick.RewriteKind,
		Mutation:         spec.Pick.Mutation,
		ChangedSlots:     spec.Pick.ChangedSlots,
	}
	// 实时诊断上下文：默认关闭时为 nil，热路径上只有一次 nil 判断。
	if cfg.DiagSink != nil {
		s.diag = newDiagRequest(cfg.DiagSink, cfg.RunID, spec.Index, spec.TraceIndex, spec.Warmup)
		defer s.diag.finish()
	}

	start := s.StartedAt
	s.tokenObserver = newTokenObserver(cfg.TokenObservationProfile)
	s.ScheduledAt = spec.ScheduledAt
	if !spec.ScheduledAt.IsZero() {
		s.DispatchLagNS = start.Sub(spec.ScheduledAt).Nanoseconds()
		s.DispatchLagMS = durationMS(start.Sub(spec.ScheduledAt))
	}
	s.TargetURL = selectTarget(cfg, spec.TraceIndex, spec.Warmup)
	s.RunID = cfg.RunID
	parentCtx := ctx
	ctx, cancel := context.WithTimeout(ctx, effectiveRequestTimeout(cfg))
	defer cancel()
	var capture *responseCapture
	defer func() {
		original := s.Error
		finishRequestAudit(&s, parentCtx, ctx, spec.Stream)
		if cfg.Control != nil && original != "" && s.TransportErrorClass != "context_cancelled" {
			s.Error = original
		}
		s.TokenObservation = s.tokenObserver.finish(s, spec.Stream)
		if capture != nil {
			cfg.ResponseEvidence.capture(capture, &s)
			if cfg.ResponseEvidence.failure() != nil && cfg.Control != nil {
				cfg.Control.controlFailure("response_evidence_capture_failed")
			}
		}
		if cfg.PresentationSink.failure() != nil && cfg.Control != nil {
			cfg.Control.controlFailure("presentation_write_failed")
		}
	}()
	s.presentation = cfg.PresentationSink
	s.RequestState = "started"
	messages := make([]map[string]string, 0, 2)
	if spec.System != "" {
		messages = append(messages, map[string]string{"role": "system", "content": spec.System})
	}
	messages = append(messages, map[string]string{"role": "user", "content": spec.Prompt})

	payload := map[string]any{
		"model":       cfg.Model,
		"messages":    messages,
		"temperature": 0, // temperature>0 会被缓存门控拒绝，压测必须用 0 才测得到缓存
		"max_tokens":  spec.MaxTokens,
		"stream":      spec.Stream,
	}
	if cfg.TokenObservationProfile == verifiedTokenProfile {
		payload["logprobs"] = true
	}

	// 流式请求必须显式要求返回 usage。
	//
	// 这是 OpenAI 规范的行为：流式响应默认**不**在末尾附带 usage 块，
	// 只有 stream_options.include_usage=true 时才会带。
	//
	// 这个疏漏的后果不是"少一个字段"，而是**整个 TPOT 指标报废**：
	// TPOT 必须用真实的 completion_tokens 计算（分片数取决于引擎的分块策略，
	// 用它算出的值跨引擎不可比），拿不到 usage 就只能留 0。
	//
	// 实测踩过：接真机（llama.cpp）后 TPOT 与 tokens/s 全为 0，
	// 而接自研 Mock 时正常——因为 Mock 无条件附带 usage，
	// 把"客户端没要"这个差异掩盖掉了。**只有换成真机才会暴露**。
	if spec.Stream {
		payload["stream_options"] = map[string]any{"include_usage": true}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		s.Error = err.Error()
		return s
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		s.TargetURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		s.Error = err.Error()
		return s
	}
	req.Header.Set("Content-Type", "application/json")
	// Observability-only trace identity. The gateway records this value in its
	// access log; it is not part of the request body or router scoring inputs.
	req.Header.Set("X-Trace-Index", strconv.Itoa(spec.TraceIndex))
	if cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	}
	if cfg.TenantHeader != "" {
		req.Header.Set("X-Tenant-Id", cfg.TenantHeader)
	}
	if spec.Stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	if spec.CacheCtl != "" {
		req.Header.Set("Cache-Control", spec.CacheCtl)
	}

	if cfg.RunID != "" {
		req.Header.Set("X-Loadgen-Run-Id", cfg.RunID)
	}
	req = attachConnectionTrace(req, &s)
	if cfg.Control != nil && ctx.Err() != nil {
		return s
	}
	s.ClientAttempts = 1
	ready := time.Now()
	if cfg.Control != nil {
		s.HTTPStartedAt = ready.UTC()
	}
	s.PrepNS = ready.Sub(start).Nanoseconds()
	req.Header.Set("X-Client-Ready-Unix-Nano", strconv.FormatInt(ready.UnixNano(), 10))
	if cfg.ResponseEvidence != nil {
		capture = newResponseCapture(req, body, cfg.ResponseEvidence.effectiveRequestLimit())
	}
	if err := cfg.LifecycleSink.event("http_start", s, ready); err != nil {
		s.ClientAttempts = 0
		s.HTTPStartedAt = time.Time{}
		s.Error = "HTTP lifecycle observation failed before send"
		if cfg.Control != nil {
			cfg.Control.controlFailure("lifecycle_write_failed")
		}
		return s
	}
	resp, err := client.Do(req)
	if resp != nil {
		if capture != nil {
			capture.status = resp.StatusCode
			capture.responseHeaders = evidenceHeaders(resp.Header, true)
			capture.uncompressed = resp.Uncompressed
		}
		s.ResponseHeadersAvailableNS = time.Since(start).Nanoseconds()
		s.ResponseHeadersAvailableObserved = true
	}
	if err != nil {
		if cfg.Control != nil {
			s.TransportError = err.Error()
			s.TransportErrorClass = transportClass(err)
		}
		s.TotalElapsedNS = time.Since(start).Nanoseconds()
		s.TotalMS = durationMS(time.Duration(s.TotalElapsedNS))
		s.TTFTMS = s.TotalMS
		if parentCtx.Err() != nil {
			// 请求 context 结束 = Drain 宽限已过仍未返回。
			// 这类样本的耗时被窗口截断，不代表真实延迟，
			// 因此单独标记为 InFlight，不参与延迟与失败率统计。
			//
			// 正常情况下走不到这里：窗口结束只停止**派发**，
			// 在途请求会用 Drain 的宽限跑完（见 Config.Drain）。
			s.InFlight = true
			s.Error = "Drain 宽限内仍未返回"
		} else {
			s.Error = err.Error()
			// 实时登记具体传输错误：外部触发器据此判断是否在异常窗口内
			// 启动短时 runtime trace。
			//
			// 只有**真正的传输失败**才登记：parentCtx 已结束说明是 drain 宽限
			// 到期后的在途截断（CSV 记为 in_flight），不是传输故障。
			s.diag.transportError(s.Error, s.TotalElapsedNS)
		}
		return s
	}
	defer func() {
		if err := resp.Body.Close(); err != nil && capture != nil {
			capture.closeError = err.Error()
		}
	}()

	s.StatusCode = resp.StatusCode
	s.RequestID = resp.Header.Get("X-Request-Id")
	s.BackendID = resp.Header.Get("X-Backend-Id")
	s.CacheState = resp.Header.Get("X-Cache-Status")
	s.CacheOutcome = resp.Header.Get("X-Cache-Outcome")
	if s.CacheOutcome == "" {
		s.CacheOutcome = map[string]string{"HIT": "STORED_HIT", "MERGED": "MERGE_WAITER", "MISS": "MISS"}[s.CacheState]
	}
	s.CacheJoinEnterUnixNS = parseOptionalInt64(resp.Header.Get("X-Cache-Join-Enter-Unix-Ns"))
	s.CacheJoinWakeUnixNS = parseOptionalInt64(resp.Header.Get("X-Cache-Join-Wake-Unix-Ns"))
	s.CacheLeaderCompleteUnixNS = parseOptionalInt64(resp.Header.Get("X-Cache-Leader-Complete-Unix-Ns"))
	// X-Cache-Layer 是 L3 语义缓存验收的判定头（"命中了哪一层"）。
	// 缺头表示这次请求没有走缓存（直连后端或 MISS）。
	s.CacheLayer = resp.Header.Get("X-Cache-Layer")

	var responseBody io.Reader = resp.Body
	if capture != nil {
		responseBody = io.TeeReader(resp.Body, capture)
	}
	if spec.Stream {
		measureStream(responseBody, &s, start)
	} else {
		measureWhole(responseBody, &s, start)
	}
	return s
}
