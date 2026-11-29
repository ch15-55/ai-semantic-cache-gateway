package api

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/routing"
)

const terminalTestTimeout = 2 * time.Second

type terminalFramingAdapter struct {
	lineEnding string
	calls      atomic.Int32
}

func (a *terminalFramingAdapter) Do(_ context.Context, endpointID, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls.Add(1)
	eol := a.lineEnding
	if eol == "" {
		eol = "\n"
	}
	frame := func(payload string) string { return "data: " + payload + eol + eol }
	body := frame(`{"id":"framing-test","object":"chat.completion.chunk","created":1,"model":"b1","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`) +
		frame(`{"id":"framing-test","object":"chat.completion.chunk","created":1,"model":"b1","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}`) +
		frame(`{"id":"framing-test","object":"chat.completion.chunk","created":1,"model":"b1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`) +
		"data: [DONE]" + eol + eol
	return &backend.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		EndpointID: endpointID,
		Stream:     io.NopCloser(bytes.NewReader([]byte(body))),
	}, nil
}

func (a *terminalFramingAdapter) Health(context.Context, string, string) error { return nil }

func assertOneTerminalSSE(t *testing.T, body, ending string) {
	t.Helper()
	if got := strings.Count(body, "data: [DONE]"); got != 1 {
		t.Fatalf("terminal marker count=%d, want 1; body suffix=%q", got, body[max(0, len(body)-64):])
	}
	if !strings.HasSuffix(body, "data: [DONE]"+ending+ending) {
		t.Fatalf("terminal event is not delimited with %q: suffix=%q", ending, body[max(0, len(body)-64):])
	}
}

func assertReplayUsageTail(t *testing.T, body string) {
	t.Helper()
	frames := strings.Split(strings.TrimSpace(body), "\n\n")
	if len(frames) != 3 || !strings.Contains(frames[0], `"finish_reason":"stop"`) ||
		strings.Contains(frames[0], `"usage"`) || !strings.Contains(frames[1], `"choices":[]`) ||
		!strings.Contains(frames[1], `"completion_tokens":2`) || frames[2] != "data: [DONE]" {
		t.Fatalf("invalid replay usage sequence: %s", body)
	}
}

func TestIncompleteUpstreamSSEDoesNotEmitDone(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"eof", io.EOF}, {"transport_truncation", io.ErrUnexpectedEOF}} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := engineeringAdapter(func(context.Context, string) (*backend.Response, error) {
				prefix := strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
				return &backend.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Stream:     io.NopCloser(io.MultiReader(prefix, iotest.ErrReader(tc.err))),
				}, nil
			})
			server, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			cache := mustTestCache(t)
			server.EnableCache(cache)

			reply := doChat(t, server, streamChatBody)
			body := reply.Body.String()
			if reply.Code != http.StatusOK || !strings.Contains(body, `"content":"partial"`) ||
				!strings.Contains(body, `"code":"upstream_stream_broken"`) || strings.Contains(body, "data: [DONE]") {
				t.Fatalf("unexpected incomplete stream response: %d %s", reply.Code, body)
			}
			if stats := cache.Stats(); stats.Stores != 0 || stats.InFlight != 0 {
				t.Fatalf("truncated response was written or left a flight open: %+v", stats)
			}
		})
	}
}

func TestCleanHTTPEOFWithoutFinishDoesNotCompleteSSE(t *testing.T) {
	for _, mode := range []string{"complete_replay", "live_fanout"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int64
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, closureContent("第一帧")+closureContent("第二帧"))
			}))
			defer origin.Close()
			adapter := closureHTTPAdapter{backend.NewHTTPAdapterWithTimeout(time.Second), origin.URL}
			s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			s.cfg.Load().Cache.Singleflight.DeliveryMode = mode
			s.cfg.Load().Retry.FirstChunkTimeoutMS = 1000
			s.EnableCache(mustTestCache(t))
			gateway := httptest.NewServer(http.HandlerFunc(s.handleChatCompletions))
			defer gateway.Close()
			for range 2 {
				status, headers, body := closureInvoke(t, gateway, "ordinary clean EOF fixture", true)
				if status != http.StatusOK || headers.Get("X-Cache-Status") != cacheStatusMiss ||
					!strings.Contains(body, "第二帧") || strings.Count(body, `"code":"upstream_stream_broken"`) != 1 ||
					strings.Contains(body, "[DONE]") {
					t.Fatalf("unexpected incomplete SSE: %d %v %s", status, headers, body)
				}
			}
			if stats := s.cache.Stats(); stats.Stores != 0 || stats.InFlight != 0 || calls.Load() != 2 {
				t.Fatalf("ordinary EOF left a reusable entry or a flight: calls=%d stats=%+v", calls.Load(), stats)
			}
		})
	}
}

func TestPooledFirstSSEReaderPreservesLongUTF8AndBufferedTail(t *testing.T) {
	long := closureContent(strings.Repeat("长🧪", 21000)) + closureFinish("stop") + closureDone
	if len(long) <= 128<<10 {
		t.Fatal("fixture must exceed 128 KiB")
	}
	for _, wire := range []string{long, closureContent("下一条") + closureFinish("stop") + closureDone} {
		resp, err := boundFirstChunk(context.Background(), time.Second, func(context.Context) (*backend.Response, error) {
			return &backend.Response{StatusCode: http.StatusOK, Stream: io.NopCloser(strings.NewReader(wire))}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		reader := backend.NewSSEReader(resp.Stream)
		var all strings.Builder
		for {
			line, err := reader.ReadString('\n')
			all.WriteString(line)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		resp.CloseWithReader(reader)
		<-resp.CleanupDone()
		backend.ReleaseSSEReader(reader)
		if got := all.String(); got != wire {
			t.Fatalf("pooled read changed the SSE stream: got %d bytes, want %d", len(got), len(wire))
		}
	}
}

func TestCompleteReplayMissTerminalSSEUsesCompleteLFAndCRLFFraming(t *testing.T) {
	for _, tc := range []struct {
		name string
		eol  string
	}{{name: "LF", eol: "\n"}, {name: "CRLF", eol: "\r\n"}} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := &terminalFramingAdapter{lineEnding: tc.eol}
			s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
			s.EnableCache(mustTestCache(t))
			s.cfg.Load().Cache.Singleflight.DeliveryMode = "complete_replay"
			body := strings.ReplaceAll(streamChatBody, `"hi"`, `"terminal-miss-`+tc.name+`"`)

			miss := doChat(t, s, body)
			if miss.Code != http.StatusOK || miss.Header().Get(headerCacheOutcome) != "MISS" {
				t.Fatalf("MISS status=%d outcome=%q body=%s", miss.Code, miss.Header().Get(headerCacheOutcome), miss.Body.String())
			}
			if miss.Header().Get("X-Singleflight-Delivery-Mode") != "complete_replay" {
				t.Fatalf("MISS delivery mode=%q", miss.Header().Get("X-Singleflight-Delivery-Mode"))
			}
			assertOneTerminalSSE(t, miss.Body.String(), tc.eol)
			if adapter.calls.Load() != 1 {
				t.Fatalf("backend generations=%d, want 1", adapter.calls.Load())
			}
		})
	}
}

func TestCompleteReplayStoredHitTerminalSSEHasOneDelimitedDone(t *testing.T) {
	adapter := &terminalFramingAdapter{}
	s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	s.EnableCache(mustTestCache(t))
	s.cfg.Load().Cache.Singleflight.DeliveryMode = "complete_replay"
	body := strings.ReplaceAll(streamChatBody, `"hi"`, `"terminal-stored-hit"`)

	miss := doChat(t, s, body)
	assertOneTerminalSSE(t, miss.Body.String(), "\n")
	hit := doChat(t, s, strings.TrimSuffix(body, "}")+`,"stream_options":{"include_usage":true}}`)
	if hit.Code != http.StatusOK || hit.Header().Get(headerCacheOutcome) != "STORED_HIT" {
		t.Fatalf("STORED_HIT status=%d outcome=%q body=%s", hit.Code, hit.Header().Get(headerCacheOutcome), hit.Body.String())
	}
	if hit.Header().Get("X-Singleflight-Delivery-Mode") != "complete_replay" {
		t.Fatalf("STORED_HIT delivery mode=%q", hit.Header().Get("X-Singleflight-Delivery-Mode"))
	}
	assertOneTerminalSSE(t, hit.Body.String(), "\n")
	assertReplayUsageTail(t, hit.Body.String())
	withoutUsage := strings.TrimSuffix(body, "}") + `,"stream_options":{"include_usage":false}}`
	if omitted := doChat(t, s, withoutUsage).Body.String(); strings.Contains(omitted, `"usage"`) {
		t.Fatalf("replay included unrequested usage: %s", omitted)
	}
	if adapter.calls.Load() != 1 {
		t.Fatalf("backend generations=%d, want 1", adapter.calls.Load())
	}
}

func TestCompleteReplayMergeWaiterTerminalSSEHasOneDelimitedDone(t *testing.T) {
	adapter := &barrierStreamAdapter{first: make(chan struct{}), continueGen: make(chan struct{})}
	s, _ := queueTestServer(t, adapter, func(qc *routing.QueueConfig) { qc.Enabled = false }, nil)
	s.EnableCache(mustTestCache(t))
	s.cfg.Load().Cache.Singleflight.DeliveryMode = "complete_replay"
	defer adapter.release()
	body := strings.ReplaceAll(streamChatBody, `"hi"`, `"terminal-merge-waiter"`)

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
	case <-time.After(terminalTestTimeout):
		t.Fatal("leader did not begin generation")
	}
	awaitFlush(t, leaderWriter)

	waiterWriter := newSynchronizedFlushWriter()
	waiterDone := make(chan struct{})
	go func() {
		defer close(waiterDone)
		waiterBody := strings.TrimSuffix(body, "}") + `,"stream_options":{"include_usage":true}}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(waiterBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-test")
		s.handleChatCompletions(waiterWriter, req)
	}()
	// The complete-replay waiter is intentionally held until the leader commits.
	select {
	case <-waiterDone:
		t.Fatal("MERGE_WAITER completed before the leader")
	case <-time.After(20 * time.Millisecond):
	}
	adapter.release()
	select {
	case <-leaderDone:
	case <-time.After(terminalTestTimeout):
		t.Fatal("leader did not finish")
	}
	select {
	case <-waiterDone:
	case <-time.After(terminalTestTimeout):
		t.Fatal("MERGE_WAITER did not finish")
	}
	leaderStatus, leaderBody := leaderWriter.snapshot()
	waiterStatus, waiterBody := waiterWriter.snapshot()
	if leaderStatus != http.StatusOK || waiterStatus != http.StatusOK {
		t.Fatalf("leader/waiter status=%d/%d", leaderStatus, waiterStatus)
	}
	if waiterWriter.Header().Get(headerCacheOutcome) != "MERGE_WAITER" {
		t.Fatalf("waiter cache outcome=%q", waiterWriter.Header().Get(headerCacheOutcome))
	}
	if waiterWriter.Header().Get("X-Singleflight-Delivery-Mode") != "complete_replay" {
		t.Fatalf("waiter delivery mode=%q", waiterWriter.Header().Get("X-Singleflight-Delivery-Mode"))
	}
	assertOneTerminalSSE(t, leaderBody, "\n")
	assertOneTerminalSSE(t, waiterBody, "\n")
	assertReplayUsageTail(t, waiterBody)
	if !strings.Contains(waiterBody, `"content":"ab"`) {
		t.Fatalf("MERGE_WAITER response lost content: %s", waiterBody)
	}
	if adapter.calls.Load() != 1 {
		t.Fatalf("backend generations=%d, want 1", adapter.calls.Load())
	}
}

func TestTerminalSSEBlankLinePreservesLFAndCRLF(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{"data: [DONE]\n", "\n"},
		{"data: [DONE]\r\n", "\r\n"},
		{"data: [DONE]", "\n\n"},
		{"data: [DONE]\r", "\n\r\n"},
	} {
		got := terminalSSEBlankLine([]byte(tc.line))
		if string(got) != tc.want {
			t.Errorf("terminalSSEBlankLine(%q)=%q, want %q", tc.line, got, tc.want)
		}
	}
}
