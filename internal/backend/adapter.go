// --- 模块边界声明 ---
// 模块: M3 上游适配 (internal/backend/)
// 职责: 屏蔽 vLLM / TensorRT-LLM / Mock 的差异，向上提供统一的推理调用与流式透传。
// 允许修改: 本文件、internal/backend/ 下的文件。新增后端类型时只在本包内实现 Adapter。
// 禁止修改: 其他模块只通过 Adapter 接口调用上游，不得自行向推理服务发 HTTP 请求。
// 接口文档: docs/interfaces/backend.md
// 改接口时必须同步: docs/interfaces/backend.md「对外接口」与「变更记录」
// ---

// Package backend 负责与后端推理服务通信。
//
// 设计要点：
//   - 适配器接口屏蔽 vLLM / TensorRT-LLM / Mock 的差异（对应 NFR-08）；
//   - 流式响应必须逐块转交，不做整体缓冲，否则会破坏 TTFT；
//   - 客户端断开时，上游请求必须随之取消，避免为已离开的客户端继续生成
//     （对应 FR-07「断开连接不遗留长期任务」）。
package backend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Request 是转发给后端的聊天补全请求。
//
// 这里只声明网关需要读写的最小字段集，其余字段（如 tools、response_format、
// top_p）通过 Raw 原样透传，保证"业务无感"：网关不认识的新参数不会被丢掉。
type Request struct {
	Model  string          `json:"model"`
	Stream bool            `json:"stream,omitempty"`
	Raw    json.RawMessage `json:"-"`
}

// Response 是后端返回的结果。
type Response struct {
	StatusCode int
	Header     http.Header
	// Body 仅在非流式响应时可用（已完整读入）。
	Body []byte
	// Stream 仅在流式响应时可用，调用方负责关闭。
	Stream io.ReadCloser
	// EndpointID 记录实际服务该请求的实例，用于日志与指标归因。
	EndpointID     string
	cleanupTimeout time.Duration
	closeOnce      sync.Once
	cleanupInit    sync.Once
	cleanupDone    chan struct{}
	bodyCloseOnce  sync.Once
	lifecycle      *streamContext
}

var completedCleanup = func() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// StreamCleanupNotifier is an optional capability for bodies whose Close API
// returns before their owned resources/cleanup worker have actually exited.
// The body owns this notification; it must not alias a Close-call marker.
type StreamCleanupNotifier interface {
	StreamCleanupDone() <-chan struct{}
}

// CleanupDone observes the actual cleanup owner, including a running timer
// callback and the underlying body Close. It does not start a streaming drain.
// Response literals are supported; callers must not copy a Response after use.
func (r *Response) CleanupDone() <-chan struct{} {
	if r == nil {
		return completedCleanup
	}
	r.cleanupInit.Do(func() { r.cleanupDone = make(chan struct{}) })
	if r.Stream == nil {
		r.Close()
	}
	return r.cleanupDone
}

// Abort interrupts a Read without starting another reader or drain. It shares
// the body's single effective Close with normal cleanup and its timer. Abort
// alone is not cleanup completion: stop the reader, CloseWithReader, then wait
// on CleanupDone before returning the reader or its upstream accounts.
func (r *Response) Abort() {
	if r != nil {
		// Cancel the actual retained upstream request first. HTTP body Close
		// may otherwise return before transport's own asynchronous drain has
		// released a blocked Read. Normal DONE cleanup does not use Abort.
		r.lifecycle.close()
		r.closeBody()
	}
}

func (r *Response) closeBody() {
	r.bodyCloseOnce.Do(func() {
		if r.Stream != nil {
			_ = r.Stream.Close()
			if notifier, ok := r.Stream.(StreamCleanupNotifier); ok {
				<-notifier.StreamCleanupDone()
			}
		}
	})
}

// MarkStreamComplete hands HTTP trailer cleanup to the bounded drain.
func (r *Response) MarkStreamComplete() {
	if r != nil {
		r.lifecycle.markComplete()
	}
}

// Close 释放响应持有的连接。
//
// **关闭之前必须把剩余字节读干净**，否则 http.Transport 不会复用这条连接。
//
// 这是本项目影响最大的一个缺陷，也是 Go 流式代理最经典的坑：
//
//	SSE 转发在读到 `data: [DONE]` 时就 return 了，而 HTTP 分块编码的
//	结束标记（`0\r\n\r\n`）还没被读走。此时直接 Close，Transport 判定
//	"响应体未读完"，于是**丢弃连接而不是放回连接池**。
//	结果是每个流式请求烧掉一条 TCP 连接，端口进入 TIME_WAIT。
//
// 实测后果：Windows 默认动态端口范围约 16384 个、TIME_WAIT 约 120 秒，
// 60 req/s × 1 个上游连接/请求 ≈ 120 条/秒，**约 136 秒后端口耗尽**。
// 表现是压测跑到第 100 秒左右吞吐开始下滑，10 分钟后全部 160 个 worker
// 卡死、吞吐从 60 掉到 12 req/s——而 goroutine 栈显示它们只是卡在
// net/http 的 roundTrip 上等一个永远不会来的响应头。查了很多轮
// 才从"连接为什么没被复用"这个角度找到真因。
//
// 读干净之后连接回到池里，稳态下上游连接数等于并发数（十几条），
// 端口不再增长。
//
// 字节上限与仅在 Close 阶段启动的时间上限共同限制异常上游收尾。
func (r *Response) Close() {
	r.CloseWithReader(nil)
}

// CloseWithReader synchronously drains the same reader used for SSE forwarding.
// Its cleanup deadline covers buffered-reader reads as well as the HTTP body.
// If background cleanup won closeOnce, this call retains its legacy non-waiting
// behavior. Pool users must explicitly observe CleanupDone as well.
func (r *Response) CloseWithReader(pre io.Reader) {
	if r == nil {
		return
	}
	r.cleanupInit.Do(func() { r.cleanupDone = make(chan struct{}) })
	r.closeOnce.Do(func() { r.drain(pre) })
}

// CloseInBackground 先把 bufio 里已经读到的尾部读完，再归还连接。
// 调用本身不等待。紧接着的 Close 是空操作，处理函数可以先把响应结束标记
// 交还给客户端。pre 必须是包着 Stream 的同一个缓冲读取器，不能另起一次读。
func (r *Response) CloseInBackground(pre io.Reader) {
	if r == nil {
		return
	}
	if r.Stream == nil {
		r.Close()
		return
	}
	r.cleanupInit.Do(func() { r.cleanupDone = make(chan struct{}) })
	r.closeOnce.Do(func() { go r.drain(pre) })
}

func (r *Response) drain(pre io.Reader) {
	defer close(r.cleanupDone)
	defer r.lifecycle.close()
	stream := r.Stream
	if stream == nil {
		return
	}
	budget := r.cleanupTimeout
	if budget <= 0 {
		budget = defaultResponseHeaderTimeout
	}
	timerDone := make(chan struct{})
	timer := time.AfterFunc(budget, func() {
		defer close(timerDone)
		r.closeBody()
	})
	defer func() {
		stopped := timer.Stop()
		r.closeBody()
		if !stopped {
			<-timerDone
		}
	}()
	if pre != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(pre, 1<<20))
	}
	// Normal EOF returns the connection to the pool. A stalled trailer is
	// interrupted by closing the HTTP body, without timing the generation.
	_, _ = io.Copy(io.Discard, io.LimitReader(stream, 1<<20))
}

// Adapter 是与后端推理服务交互的统一接口。
type Adapter interface {
	// Do 发送一次推理请求。body 是已经改写好 model 字段的请求体。
	Do(ctx context.Context, endpointID, baseURL string, body []byte, stream bool) (*Response, error)
	// Health 探测实例健康状态，供 P1 的注册中心与熔断器使用。
	Health(ctx context.Context, endpointID, baseURL string) error
}

// HTTPAdapter 是基于 HTTP 的通用适配器，适用于 vLLM、TensorRT-LLM、
// Ollama 以及本仓库的 Mock 服务（它们都提供 OpenAI 兼容接口）。
type HTTPAdapter struct {
	client *http.Client
	// path 是补全接口路径，默认 /v1/chat/completions。
	path string
	// healthPath 是健康检查路径，默认 /health。
	healthPath     string
	cleanupTimeout time.Duration
}

// DefaultChatPath 是 OpenAI 兼容的聊天补全路径。
const DefaultChatPath = "/v1/chat/completions"

// DefaultHealthPath 是默认健康检查路径。
const DefaultHealthPath = "/health"

const defaultResponseHeaderTimeout = 60 * time.Second

const maxNonStreamingResponseBytes = 32 << 20

// ErrResponseTooLarge prevents a truncated upstream body from being accepted or cached.
var ErrResponseTooLarge = errors.New("upstream response exceeds the non-streaming size limit")

// ErrUpstreamRedirect prevents an upstream from forwarding prompts to another URL.
var ErrUpstreamRedirect = errors.New("upstream redirects are not allowed")

// Transport errors may contain an untrusted Location URL, including its query.
// Keep the cause for cancellation/timeout classification without logging it.
type upstreamTransportError struct{ cause error }

func (e upstreamTransportError) Error() string { return "upstream transport failed" }
func (e upstreamTransportError) Unwrap() error { return e.cause }

// NewHTTPAdapter 创建 HTTP 适配器。
//
// 关键取舍：这里刻意不设置 http.Client.Timeout。
// 原因是大模型流式生成长回答可能持续数十秒到数分钟，Client.Timeout 会在
// 中途切断连接并破坏 TPOT 统计。超时控制改为：
//   - 非流式：由调用方通过 context 设置上限；
//   - 流式：不做总时长限制，只依赖客户端断开与首 Token 超时。
//
// **但"不设总超时"不等于"什么都不设"**：必须设置 ResponseHeaderTimeout。
// 见 NewHTTPAdapterWithTimeout 的说明。
func NewHTTPAdapter() *HTTPAdapter {
	return NewHTTPAdapterWithTimeout(0)
}

// NewHTTPAdapterWithTimeout 创建适配器并指定等待响应头的上限。
//
// headerTimeout <= 0 时使用 60 秒默认值。
//
// 为什么要专门加这个参数（实测缺陷）：
//
//	长稳测试中出现"极少数请求永久挂起"：goroutine 栈显示它们卡在
//	net/http 的 roundTrip 上等待响应头，而后端当时是健康的。
//	根因是**没有做任何超时**——一个连接在发完请求后不再回应，
//	这个请求就永久占用一个客户端连接与一个 goroutine。
//	压测里表现为吞吐缓慢下滑：worker 被逐个卡死，10 分钟后
//	全部 worker 都被占满，整个压测彻底停摆（实测吞吐 60 → 12 req/s）。
//
//	ResponseHeaderTimeout 只覆盖"发出请求 → 收到响应头"这一段，
//	已经开始传输的流式响应不受影响，因此它正好卡在正确的位置：
//	堵住无限等待，又不打断长回答的生成。
func NewHTTPAdapterWithTimeout(headerTimeout time.Duration) *HTTPAdapter {
	return NewHTTPAdapterWithPool(headerTimeout, 0, 0, 0)
}

// NewHTTPAdapterWithPool configures bounded connection reuse. Zero or
// negative idle-pool sizes retain the existing 512 global / 64 per-host
// defaults. maxConnsPerHost caps dialing, active, and idle connections to
// one upstream. Zero leaves that cap unset. The idle cap alone does not:
// HTTP/1 keeps one request per connection, and every extra dial is closed
// again while Transport.idleMu is held. On a 32-upstream bench that close
// path fills the ephemeral port range and the next dial blocks in bind.
func NewHTTPAdapterWithPool(headerTimeout time.Duration, maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost int) *HTTPAdapter {
	if headerTimeout <= 0 {
		headerTimeout = defaultResponseHeaderTimeout
	}
	if maxIdleConns <= 0 {
		maxIdleConns = 512
	}
	if maxIdleConnsPerHost <= 0 {
		maxIdleConnsPerHost = 64
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: boundedDialContext((&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext, maxConnsPerHost),
		MaxIdleConns:          maxIdleConns,
		MaxIdleConnsPerHost:   maxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		// 等待响应头的上限。这是本项目最关键的一个超时：
		// 没有它，一个"哑"连接就能永久吃掉一个请求槽位。
		ResponseHeaderTimeout: headerTimeout,
		// 流式响应需要及时把字节交给上层，禁用自动压缩以免引入缓冲。
		DisableCompression: true,
		ForceAttemptHTTP2:  true,
		// 32 KiB covers a burst of SSE frames without a syscall per chunk.
		// net/http returns bytes already read; it does not wait to fill this.
		ReadBufferSize:  32 << 10,
		WriteBufferSize: 32 << 10,
		MaxConnsPerHost: maxConnsPerHost,
	}
	return &HTTPAdapter{
		client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return ErrUpstreamRedirect
		}},
		path:           DefaultChatPath,
		healthPath:     DefaultHealthPath,
		cleanupTimeout: headerTimeout,
	}
}

// NewHTTPAdapterWithHTTP2 opts into multiplexed HTTP/2 on trusted plain TCP
// endpoints. Those endpoints must support unencrypted HTTP/2.
func NewHTTPAdapterWithHTTP2(headerTimeout time.Duration, maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost int, unencrypted bool) *HTTPAdapter {
	adapter := NewHTTPAdapterWithPool(headerTimeout, maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost)
	if unencrypted {
		protocols := new(http.Protocols)
		protocols.SetHTTP2(true)
		protocols.SetUnencryptedHTTP2(true)
		adapter.client.Transport.(*http.Transport).Protocols = protocols
	}
	return adapter
}

type connWaitKey struct{}

// NewHTTPAdapterWithDialLimit bounds simultaneous connection establishment
// independently of active streams. Zero preserves the existing pool behavior.
func NewHTTPAdapterWithDialLimit(timeout time.Duration, idle, idleHost, conns int, http2 bool, dials int) *HTTPAdapter {
	a := NewHTTPAdapterWithHTTP2(timeout, idle, idleHost, conns, http2)
	transport := a.client.Transport.(*http.Transport)
	transport.DialContext = boundedDialContext(transport.DialContext, dials)
	return a
}

// ConnWait records one request's pool wait inside this process.
type ConnWait struct {
	NS       atomic.Int64
	Observed atomic.Bool
}

// WithConnWait attaches an optional same-process connection-pool observation.
// A nil sink leaves the request path unchanged.
func WithConnWait(ctx context.Context, wait *ConnWait) context.Context {
	if wait == nil {
		return ctx
	}
	return context.WithValue(ctx, connWaitKey{}, wait)
}

func connWaitFrom(ctx context.Context) *ConnWait {
	wait, _ := ctx.Value(connWaitKey{}).(*ConnWait)
	return wait
}

// Do 发送推理请求。
func (a *HTTPAdapter) Do(ctx context.Context, endpointID, baseURL string, body []byte, stream bool) (*Response, error) {
	var lifecycle *streamContext
	if stream {
		ctx, lifecycle = newStreamContext(ctx)
	}
	retained := false
	defer func() {
		if !retained {
			lifecycle.close()
		}
	}()
	url := strings.TrimRight(baseURL, "/") + a.path

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("构造上游请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	// 透传 request_id 便于全链路排查（上游若支持会写入自己的日志）。
	if rid := RequestIDFromContext(ctx); rid != "" {
		req.Header.Set("X-Request-Id", rid)
	}
	if wait := connWaitFrom(req.Context()); wait != nil {
		var started atomic.Int64
		trace := &httptrace.ClientTrace{
			GetConn: func(string) { started.Store(time.Now().UnixNano()) },
			GotConn: func(httptrace.GotConnInfo) {
				at := started.Swap(0)
				if at <= 0 {
					return
				}
				wait.NS.Add(time.Now().UnixNano() - at)
				wait.Observed.Store(true)
			},
		}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	}

	resp, err := a.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrUpstreamRedirect) {
			return nil, ErrUpstreamRedirect
		}
		return nil, upstreamTransportError{cause: err}
	}

	out := &Response{
		StatusCode:     resp.StatusCode,
		Header:         resp.Header.Clone(),
		EndpointID:     endpointID,
		cleanupTimeout: a.cleanupTimeout,
	}

	// 判定是否真的是流式：既要客户端要流式，也要上游确实返回了事件流。
	// 上游可能因为不支持而退回 JSON，此时必须按非流式处理，否则上层会
	// 把一个完整的 JSON 当成 SSE 转发出去，客户端会解析失败。
	contentType := resp.Header.Get("Content-Type")
	if stream && strings.HasPrefix(contentType, "text/event-stream") {
		out.Stream = resp.Body
		out.lifecycle = lifecycle
		retained = true
		return out, nil
	}

	defer func() { _ = resp.Body.Close() }()
	// 限制读入量，防止异常上游返回超大响应体拖垮网关。
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxNonStreamingResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("读取上游响应失败: %w", err)
	}
	if len(data) > maxNonStreamingResponseBytes {
		return nil, ErrResponseTooLarge
	}
	out.Body = data
	return out, nil
}

// Health 探测实例健康。
func (a *HTTPAdapter) Health(ctx context.Context, endpointID, baseURL string) error {
	url := strings.TrimRight(baseURL, "/") + a.healthPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrUpstreamRedirect) {
			return ErrUpstreamRedirect
		}
		return upstreamTransportError{cause: err}
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("健康检查返回 HTTP %d", resp.StatusCode)
}

// ---- request_id 透传 ----

type ctxKey int

const requestIDKey ctxKey = iota

// WithRequestID 把 request_id 放入 context。
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestIDFromContext 从 context 取出 request_id，不存在时返回空串。
func RequestIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}

// ---- SSE 工具 ----

// FormatSSE 把一段 data 内容封装成一条 SSE 事件。
func FormatSSE(data []byte) []byte {
	out := make([]byte, 0, len(data)+8)
	out = append(out, "data: "...)
	out = append(out, data...)
	out = append(out, '\n', '\n')
	return out
}

// SSEDone 是流结束标记。
var SSEDone = []byte("data: [DONE]\n\n")

// IsSSEDone 判断一行是否为结束标记。
func IsSSEDone(line []byte) bool {
	return bytes.Equal(bytes.TrimSpace(line), []byte("data: [DONE]"))
}

// ErrClientGone 表示客户端已断开。上层可用它区分"用户取消"与"上游故障"。
var ErrClientGone = errors.New("客户端已断开连接")

// IsClientGone 判断错误是否由客户端断开引起。
func IsClientGone(err error) bool { return errors.Is(err, ErrClientGone) }

// sseReaderPool 复用 64KiB 的 SSE 行缓冲。每个上游流以前都新建一块，
// 5000 RPS 下这是每秒上百兆的短命分配。缓冲只活在单次读取里，
// 归还前 Reset 到空 reader，避免把上一个响应体留在池里。
var sseReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(emptySSEReader{}, 64<<10)
	},
}

type emptySSEReader struct{}

func (emptySSEReader) Read([]byte) (int, error) { return 0, io.EOF }

// NewSSEReader 构造带缓冲的 SSE 行读取器。
// 用完必须调用 ReleaseSSEReader，否则缓冲不会回到池里（退化为原先的一次分配）。
func NewSSEReader(r io.Reader) *bufio.Reader {
	br := sseReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

// ReleaseSSEReader 把 NewSSEReader 取出的缓冲还回池中。br 归还后不得再读。
func ReleaseSSEReader(br *bufio.Reader) {
	if br == nil {
		return
	}
	br.Reset(emptySSEReader{})
	sseReaderPool.Put(br)
}
