package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

type testFramePublisher struct{ frames [][]byte }

func (p *testFramePublisher) PublishSSE(b []byte) bool {
	p.frames = append(p.frames, append([]byte(nil), b...))
	return true
}

func TestSplitSSEFrameHandlesLFCRLFAndMultipleFrames(t *testing.T) {
	input := []byte("data: one\r\n\r\ndata: two\n\npartial")
	first, rest, ok := splitSSEFrame(input)
	if !ok || string(first) != "data: one\r\n\r\n" {
		t.Fatalf("first=%q ok=%v", first, ok)
	}
	second, rest, ok := splitSSEFrame(rest)
	if !ok || string(second) != "data: two\n\n" || string(rest) != "partial" {
		t.Fatalf("second=%q rest=%q ok=%v", second, rest, ok)
	}
	if _, _, ok := splitSSEFrame(rest); ok {
		t.Fatal("partial frame must not be published")
	}
}

func TestLiveFanoutResponseWriterPublishesOnlyCompleteFrames(t *testing.T) {
	p := &testFramePublisher{}
	w := newLiveFanoutResponseWriter(make(http.Header), p, 1024)
	if _, err := w.Write([]byte("data: one\n")); err != nil {
		t.Fatal(err)
	}
	if len(p.frames) != 0 {
		t.Fatal("incomplete SSE frame was published")
	}
	if _, err := w.Write([]byte("\ndata: two\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	if len(p.frames) != 2 || string(p.frames[0]) != "data: one\n\n" || string(p.frames[1]) != "data: two\r\n\r\n" {
		t.Fatalf("published frames: %q", p.frames)
	}
}

func TestLiveFanoutResponseWriterFinishRejectsIncompleteEvent(t *testing.T) {
	p := &testFramePublisher{}
	w := newLiveFanoutResponseWriter(make(http.Header), p, 1024)
	if _, err := w.Write([]byte("data: partial\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err == nil {
		t.Fatal("EOF inside an SSE event must be treated as incomplete")
	}
	if len(p.frames) != 0 {
		t.Fatalf("partial event was published: %q", p.frames)
	}
}

func TestSSEFrameVisibleContentClassification(t *testing.T) {
	if sseFrameHasVisibleContent([]byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")) {
		t.Fatal("role-only frame is not visible text")
	}
	if !sseFrameHasVisibleContent([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")) {
		t.Fatal("content frame should be visible")
	}
	if sseFrameHasVisibleContent([]byte("data: [DONE]\n\n")) {
		t.Fatal("terminal event is not visible content")
	}
	if sseFrameHasVisibleContent([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n")) {
		t.Fatal("empty content is not visible text")
	}
	if !sseFrameHasVisibleContent([]byte("data: {\"choices\":[{\"delta\":{\"content\":[{\"type\":\"text\",\"text\":\"a\"}]}}]}\n")) {
		t.Fatal("non-empty content array should be visible")
	}
	if sseFrameHasVisibleContent([]byte("data: {\"choices\":[{\"delta\":{\"content\":[]}}]}\n")) {
		t.Fatal("empty content array is not visible text")
	}
}

type deadlineResponseWriter struct {
	header  http.Header
	body    bytes.Buffer
	status  int
	flushes int
}

func (w *deadlineResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *deadlineResponseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}
func (w *deadlineResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.body.Write(p)
}
func (w *deadlineResponseWriter) Flush()                             { w.flushes++ }
func (w *deadlineResponseWriter) SetWriteDeadline(_ time.Time) error { return nil }

func TestServeLiveSubscriberWritesPrefixTailAndDeliveryMode(t *testing.T) {
	cfg := &config.Config{}
	s := New(cfg, nil, nil, nil)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "test", Model: "m", ModelRevision: "r", NormalizedMessages: []byte(`[ {"role":"user","content":"x"} ]`)})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := o.JoinLive(context.Background(), key, true, cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048})
	if err != nil || joined.Status != cache.JoinLeader {
		t.Fatalf("join=%+v err=%v", joined, err)
	}
	if !joined.Handle.PublishSSE([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")) {
		t.Fatal("publish failed")
	}
	joined.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	w := &deadlineResponseWriter{}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	fields := map[string]any{}
	s.serveLiveSubscriber(w, r, joined.Subscription, fields, time.Now(), "MERGE_WAITER", false)
	if w.status != http.StatusOK || w.flushes != 1 {
		t.Fatalf("status=%d flushes=%d", w.status, w.flushes)
	}
	if got := w.Header().Get("X-Singleflight-Delivery-Mode"); got != "live_fanout" {
		t.Fatalf("delivery mode=%q", got)
	}
	if fields["cache_status"] != cacheStatusMerged || fields["delivery_complete"] != true || fields["first_visible_ttft_ns"] == nil || fields["ttft_metric_backend_id"] != "cache" {
		t.Fatalf("delivery evidence=%v", fields)
	}
}

// TestServeLiveSubscriberLeaderMissKeepsBackendAttribution 守住：直播交付的 leader
// 请求背后是真实后端实例，不得把它的 TTFT 样本归入 backend_id="cache"（见
// docs/interfaces/api.md 的「TTFT 残差反馈 M7」：不得把样本归入 cache 后端）。
func TestServeLiveSubscriberLeaderMissKeepsBackendAttribution(t *testing.T) {
	cfg := &config.Config{}
	s := New(cfg, nil, nil, nil)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "test", Model: "m", ModelRevision: "r", NormalizedMessages: []byte(`[{"role":"user","content":"miss-attribution"}]`)})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := o.JoinLive(context.Background(), key, true, cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048})
	if err != nil || joined.Status != cache.JoinLeader {
		t.Fatalf("join=%+v err=%v", joined, err)
	}
	if !joined.Handle.PublishSSE([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")) {
		t.Fatal("publish failed")
	}
	joined.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)
	w := &deadlineResponseWriter{}
	fields := map[string]any{}
	s.serveLiveSubscriber(w, httptest.NewRequest(http.MethodGet, "/", nil), joined.Subscription, fields, time.Now(), "MISS", false)
	if _, ok := fields["ttft_ns"].(int64); !ok {
		t.Fatalf("live MISS must keep its own delivery clock: %v", fields)
	}
	if v, ok := fields["ttft_metric_backend_id"]; ok {
		t.Fatalf("live MISS must not be attributed to the cache backend, got %v", v)
	}
	if fields["cache_status"] != cacheStatusMiss || fields["cache_outcome"] != "MISS" {
		t.Fatalf("cache evidence=%v", fields)
	}
	if got := w.Header().Get("X-Cache-Status"); got != "MISS" {
		t.Fatalf("X-Cache-Status=%q", got)
	}
}

// TestServeLiveSubscriberUpstreamBreakAfterHeadersIsNotLoggedAsSuccess 守住状态码口径：
// 首帧写出后响应头已提交，线上的状态码只能是 200；但上游随后断开时交付并不完整，
// 访问日志的 status（同时是 requests_total 的 status 标签值）不得记 200，否则
// /metrics 会把一次交付不完整统计成成功（见 docs/interfaces/api.md 的 delivery_complete 一行）。
func TestServeLiveSubscriberUpstreamBreakAfterHeadersIsNotLoggedAsSuccess(t *testing.T) {
	cfg := &config.Config{}
	s := New(cfg, nil, nil, nil)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "test", Model: "m", ModelRevision: "r", NormalizedMessages: []byte(`[{"role":"user","content":"upstream-break"}]`)})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := o.JoinLive(context.Background(), key, true, cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048})
	if err != nil || joined.Status != cache.JoinLeader {
		t.Fatalf("join=%+v err=%v", joined, err)
	}
	if !joined.Handle.PublishSSE([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")) {
		t.Fatal("publish failed")
	}
	// LiveSubscription.Next 先排空已入队的事件、再报错 ⇒ 这次断开落在「响应头已提交」
	// 的分支（已经交出一帧后才发现上游失败）。
	joined.Handle.Fail(errors.New("上游连接中断"))
	w := &deadlineResponseWriter{}
	fields := map[string]any{}
	s.serveLiveSubscriber(w, httptest.NewRequest(http.MethodGet, "/", nil), joined.Subscription, fields, time.Now(), "MISS", false)
	if w.status != http.StatusOK {
		t.Fatalf("线上状态码=%d；响应头已提交后不可更改，应为 200", w.status)
	}
	if fields["delivery_complete"] != false {
		t.Fatalf("delivery_complete=%v，want false", fields["delivery_complete"])
	}
	status, ok := fields["status"].(int)
	if !ok {
		t.Fatalf("status 缺失或类型不符: %v", fields["status"])
	}
	if status == http.StatusOK {
		t.Fatalf("交付不完整却记了 200：%v", fields)
	}
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d，want 502", status)
	}
	if fields["sse_frame_count"] != int64(1) {
		t.Fatalf("sse_frame_count=%v，want 1（断开前已交付一帧）", fields["sse_frame_count"])
	}
}

func TestServeLiveSubscriberDisconnectReleasesOnlyItsSubscription(t *testing.T) {
	cfg := &config.Config{}
	s := New(cfg, nil, nil, nil)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "test", Model: "m", ModelRevision: "r", NormalizedMessages: []byte(`[{"role":"user","content":"disconnect"}]`)})
	if err != nil {
		t.Fatal(err)
	}
	opts := cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 3, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048}
	leader, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || leader.Subscription == nil {
		t.Fatalf("leader=%+v err=%v", leader, err)
	}
	waiter, err := o.JoinLive(context.Background(), key, true, opts)
	if err != nil || waiter.Subscription == nil {
		t.Fatalf("waiter=%+v err=%v", waiter, err)
	}
	flightCtx := leader.Handle.Context()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serveLiveSubscriber(&deadlineResponseWriter{}, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx), waiter.Subscription, map[string]any{}, time.Now(), "MERGE_WAITER", false)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("disconnected subscriber goroutine did not exit")
	}
	select {
	case <-flightCtx.Done():
		t.Fatal("one waiter disconnect canceled a flight still owned by the leader")
	default:
	}
	leader.Subscription.Close()
	select {
	case <-flightCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("last subscriber exit did not cancel the flight")
	}
	leader.Handle.Fail(context.Canceled)
}

func TestServeLiveSubscriberShutdownReturnsAndReleasesSubscription(t *testing.T) {
	cfg := &config.Config{}
	s := New(cfg, nil, nil, nil)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	key, err := cache.BuildKey(cache.KeyInput{TenantID: "test", Model: "m", ModelRevision: "r", NormalizedMessages: []byte(`[{"role":"user","content":"shutdown"}]`)})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := o.JoinLive(context.Background(), key, true, cache.FanoutOptions{MaxJournalBytes: 1024, MaxSubscribers: 2, MaxSubscriberQueueBytes: 1024, MaxTotalQueueBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serveLiveSubscriber(&deadlineResponseWriter{}, httptest.NewRequest(http.MethodGet, "/", nil), joined.Subscription, map[string]any{}, time.Now(), "MERGE_WAITER", false)
	}()
	o.CancelFlights()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown left a subscriber goroutine blocked")
	}
	joined.Handle.Fail(context.Canceled)
}

type barrierStreamAdapter struct {
	calls       atomic.Int64
	first       chan struct{}
	continueGen chan struct{}
	once        sync.Once
	releaseOnce sync.Once
}

func (a *barrierStreamAdapter) release() { a.releaseOnce.Do(func() { close(a.continueGen) }) }

func (a *barrierStreamAdapter) Do(ctx context.Context, endpointID, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls.Add(1)
	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		if _, err := fmt.Fprint(pw, "data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\n"); err != nil {
			return
		}
		a.once.Do(func() { close(a.first) })
		select {
		case <-a.continueGen:
		case <-ctx.Done():
			return
		}
		_, _ = fmt.Fprint(pw,
			"data: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2}}\n\n",
			"data: [DONE]\n\n")
	}()
	return &backend.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, EndpointID: endpointID, Stream: pr}, nil
}

func (a *barrierStreamAdapter) Health(context.Context, string, string) error { return nil }

type synchronizedFlushWriter struct {
	header http.Header
	mu     sync.Mutex
	body   bytes.Buffer
	status int
	flush  chan struct{}
}

func newSynchronizedFlushWriter() *synchronizedFlushWriter {
	return &synchronizedFlushWriter{header: make(http.Header), flush: make(chan struct{}, 16)}
}
func (w *synchronizedFlushWriter) Header() http.Header { return w.header }
func (w *synchronizedFlushWriter) WriteHeader(code int) {
	w.mu.Lock()
	if w.status == 0 {
		w.status = code
	}
	w.mu.Unlock()
}
func (w *synchronizedFlushWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.body.Write(p)
}
func (w *synchronizedFlushWriter) Flush() {
	select {
	case w.flush <- struct{}{}:
	default:
	}
}
func (w *synchronizedFlushWriter) SetWriteDeadline(time.Time) error { return nil }
func (w *synchronizedFlushWriter) snapshot() (int, string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status, w.body.String()
}
func awaitFlush(t *testing.T, w *synchronizedFlushWriter) {
	t.Helper()
	select {
	case <-w.flush:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a streamed SSE event")
	}
}

func TestLiveFanoutProductionHandlerSharesOneGenerationAndLateJoinPrefix(t *testing.T) {
	adapter := &barrierStreamAdapter{first: make(chan struct{}), continueGen: make(chan struct{})}
	s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	s.EnableCache(mustTestCache(t))
	s.cfg.Load().Cache.Singleflight.DeliveryMode = "live_fanout"
	defer adapter.release()
	body := strings.ReplaceAll(streamChatBody, `"hi"`, `"live-fanout-unique-body"`)
	leaderWriter := newSynchronizedFlushWriter()
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-test")
		s.handleChatCompletions(leaderWriter, req)
	}()
	select {
	case <-adapter.first:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not start upstream generation")
	}
	awaitFlush(t, leaderWriter)

	waiterWriter := newSynchronizedFlushWriter()
	waiterDone := make(chan struct{})
	go func() {
		defer close(waiterDone)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-test")
		s.handleChatCompletions(waiterWriter, req)
	}()
	awaitFlush(t, waiterWriter) // The already-produced prefix must be delivered before the producer continues.
	adapter.release()
	select {
	case <-leaderDone:
	case <-time.After(3 * time.Second):
		t.Fatal("leader handler did not finish")
	}
	select {
	case <-waiterDone:
	case <-time.After(3 * time.Second):
		t.Fatal("waiter handler did not finish")
	}
	leaderStatus, leaderBody := leaderWriter.snapshot()
	waiterStatus, waiterBody := waiterWriter.snapshot()
	if adapter.calls.Load() != 1 {
		t.Fatalf("backend generations=%d, want exactly one", adapter.calls.Load())
	}
	if leaderStatus != http.StatusOK || waiterStatus != http.StatusOK || leaderBody != waiterBody {
		t.Fatalf("leader/waiter status=%d/%d, bodies identical=%v", leaderStatus, waiterStatus, leaderBody == waiterBody)
	}
	assertOneTerminalSSE(t, leaderBody, "\n")
	assertOneTerminalSSE(t, waiterBody, "\n")
	if !strings.Contains(waiterBody, `"content":"a"`) || !strings.Contains(waiterBody, `"content":"b"`) {
		t.Fatalf("waiter did not receive complete prefix+tail: %s", waiterBody)
	}
}

func mustTestCache(t *testing.T) *cache.Orchestrator {
	t.Helper()
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	return o
}
