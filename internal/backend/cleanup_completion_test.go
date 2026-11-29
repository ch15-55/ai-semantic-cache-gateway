// --- 模块边界声明 ---
// 模块: M3 上游适配 (internal/backend/)
// 职责: 真实读取、取消与异步资源 owner 的清理完成屏障回归。
// 允许修改: internal/backend/ 下的文件。
// 接口文档: docs/interfaces/backend.md
// ---

package backend

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Close interrupts the real pipe reader, while a separate resource owner
// retains the writer until explicitly released. Its notification is not a
// marker for the Close API returning.
type heldCleanupStream struct {
	reader       *io.PipeReader
	writer       *io.PipeWriter
	closeStarted chan struct{}
	ownerGate    chan struct{}
	ownerDone    chan struct{}
	closeOnce    sync.Once
	releaseOnce  sync.Once
	closeCalls   atomic.Int32
}

func newHeldCleanupStream(t *testing.T) *heldCleanupStream {
	t.Helper()
	pr, pw := io.Pipe()
	b := &heldCleanupStream{
		reader: pr, writer: pw, closeStarted: make(chan struct{}),
		ownerGate: make(chan struct{}), ownerDone: make(chan struct{}),
	}
	go func() {
		<-b.closeStarted
		<-b.ownerGate
		_ = b.writer.Close()
		close(b.ownerDone)
	}()
	t.Cleanup(func() {
		b.release()
		_ = b.Close()
		awaitCleanupEvent(t, "fixture resource owner", b.ownerDone)
	})
	return b
}

func (b *heldCleanupStream) Read(p []byte) (int, error) { return b.reader.Read(p) }
func (b *heldCleanupStream) Close() error {
	b.closeCalls.Add(1)
	b.closeOnce.Do(func() {
		_ = b.reader.Close()
		close(b.closeStarted)
	})
	return nil
}
func (b *heldCleanupStream) StreamCleanupDone() <-chan struct{} { return b.ownerDone }
func (b *heldCleanupStream) release() {
	b.releaseOnce.Do(func() { close(b.ownerGate) })
}

type cleanupReadObserver struct {
	io.Reader
	entered chan struct{}
	errors  chan error
	start   sync.Once
}

func (r *cleanupReadObserver) Read(p []byte) (int, error) {
	r.start.Do(func() { close(r.entered) })
	n, err := r.Reader.Read(p)
	if err != nil {
		select {
		case r.errors <- err:
		default:
		}
	}
	return n, err
}

func awaitCleanupEvent(t *testing.T, name string, event <-chan struct{}) {
	t.Helper()
	select {
	case <-event:
	case <-time.After(2 * time.Second):
		t.Fatalf("waiting for %s", name)
	}
}

func requireCleanupPending(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("response cleanup completed before the actual stream resource owner")
	default:
	}
}

func TestResponseAbortCleanupWaitsForReaderAndStreamOwner(t *testing.T) {
	body := newHeldCleanupStream(t)
	upstreamCtx, lifecycle := newStreamContext(context.Background())
	response := &Response{Stream: body, lifecycle: lifecycle, cleanupTimeout: time.Hour}
	done := response.CleanupDone()
	reader := NewSSEReader(body)
	readEnd := make(chan error, 1)
	go func() { _, err := reader.ReadBytes('\n'); readEnd <- err }()
	abortEnd := make(chan struct{})
	go func() { response.Abort(); close(abortEnd) }()
	awaitCleanupEvent(t, "actual upstream context cancellation", upstreamCtx.Done())
	awaitCleanupEvent(t, "body Close", body.closeStarted)
	select {
	case err := <-readEnd:
		if err == nil {
			t.Fatal("Abort did not interrupt the real reader")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Abort left the real reader blocked")
	}
	// The forwarding read has ended before the same reader changes owner.
	pre := &cleanupReadObserver{Reader: reader, entered: make(chan struct{}), errors: make(chan error, 1)}
	closeEnd := make(chan struct{})
	go func() { response.CloseWithReader(pre); close(closeEnd) }()
	awaitCleanupEvent(t, "same-reader cleanup", pre.entered)
	requireCleanupPending(t, done)
	body.release()
	awaitCleanupEvent(t, "body resource owner", body.ownerDone)
	awaitCleanupEvent(t, "Abort return", abortEnd)
	awaitCleanupEvent(t, "synchronous cleanup return", closeEnd)
	awaitCleanupEvent(t, "response cleanup", done)
	ReleaseSSEReader(reader)
	response.Abort()
	response.Close()
	if body.closeCalls.Load() != 1 {
		t.Fatalf("duplicate cleanup closed the body %d times", body.closeCalls.Load())
	}
}

func TestResponseCleanupTimerAbortAndReadErrorShareOneOwner(t *testing.T) {
	body := newHeldCleanupStream(t)
	upstreamCtx, lifecycle := newStreamContext(context.Background())
	response := &Response{Stream: body, lifecycle: lifecycle, cleanupTimeout: 20 * time.Millisecond}
	reader := NewSSEReader(body)
	pre := &cleanupReadObserver{Reader: reader, entered: make(chan struct{}), errors: make(chan error, 1)}
	done := response.CleanupDone()
	response.CloseInBackground(pre)
	awaitCleanupEvent(t, "cleanup read", pre.entered)
	// The pipe remains open and no Abort has run: only the cleanup timer can
	// close it here, so this event witnesses the real timer callback.
	awaitCleanupEvent(t, "timer body close", body.closeStarted)
	select {
	case <-pre.errors:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup timer did not interrupt the real reader")
	}
	abortEnd := make(chan struct{})
	go func() { response.Abort(); close(abortEnd) }()
	awaitCleanupEvent(t, "Abort cancellation while timer closes", upstreamCtx.Done())
	response.Close() // Legacy API returns while background cleanup still owns it.
	requireCleanupPending(t, done)
	body.release()
	awaitCleanupEvent(t, "Abort return", abortEnd)
	awaitCleanupEvent(t, "response cleanup after timer and owner", done)
	ReleaseSSEReader(reader)
	response.Abort()
	response.Close()
	if body.closeCalls.Load() != 1 {
		t.Fatalf("timer/Abort/Close competition closed the body %d times", body.closeCalls.Load())
	}
}

func TestHTTPAdapterAbortedStreamDoesNotCancelNextRequest(t *testing.T) {
	t.Run("http1-default", func(t *testing.T) { testHTTPAdapterAbortedStream(t, false) })
	t.Run("h2c", func(t *testing.T) { testHTTPAdapterAbortedStream(t, true) })
}

func testHTTPAdapterAbortedStream(t *testing.T, h2c bool) {
	t.Helper()
	stop, firstCanceled := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if gotH2 := r.ProtoMajor == 2; gotH2 != h2c {
			t.Errorf("unexpected origin protocol %s", r.Proto)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		if calls.Add(1) == 1 {
			_, _ = io.WriteString(w, "data: first\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				close(firstCanceled)
			case <-stop:
			}
			return
		}
		_, _ = io.WriteString(w, "data: second\n\n")
		_, _ = w.Write(SSEDone)
	}))
	if h2c {
		server.Config.Protocols = new(http.Protocols)
		server.Config.Protocols.SetUnencryptedHTTP2(true)
	}
	server.Start()
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(stop) })
	adapter := NewHTTPAdapterWithTimeout(time.Second)
	if h2c {
		adapter = NewHTTPAdapterWithHTTP2(time.Second, 0, 0, 0, true)
	}
	t.Cleanup(adapter.client.CloseIdleConnections)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	first, err := adapter.Do(ctx, "first", server.URL, []byte(`{}`), true)
	if err != nil {
		t.Fatal(err)
	}
	reader := NewSSEReader(first.Stream)
	line, err := reader.ReadBytes('\n')
	if err != nil || string(line) != "data: first\n" {
		first.Abort()
		first.CloseWithReader(reader)
		ReleaseSSEReader(reader)
		t.Fatalf("first stream: %q %v", line, err)
	}
	cancel()
	first.Abort()
	first.CloseWithReader(reader)
	awaitCleanupEvent(t, "first local cleanup", first.CleanupDone())
	ReleaseSSEReader(reader)
	awaitCleanupEvent(t, "httptest cancellation receipt", firstCanceled)
	// Independent request context and real transport; no assumption that the
	// aborted connection is reusable or that a model physically stopped.
	nextCtx, nextCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer nextCancel()
	next, err := adapter.Do(nextCtx, "next", server.URL, []byte(`{}`), true)
	if err != nil {
		t.Fatalf("next request inherited prior cancellation: %v", err)
	}
	counted := &backendCloseCounter{ReadCloser: next.Stream}
	next.Stream = counted
	data, err := io.ReadAll(next.Stream)
	if err != nil || !strings.Contains(string(data), "data: second\n") || !strings.Contains(string(data), "data: [DONE]\n") {
		next.Abort()
		next.Close()
		t.Fatalf("next stream incomplete: %q %v", data, err)
	}
	next.MarkStreamComplete()
	next.Close()
	awaitCleanupEvent(t, "next cleanup", next.CleanupDone())
	next.Abort()
	next.Abort()
	next.Close()
	if counted.closed.Load() != 1 {
		t.Fatalf("normal completion and repeated Abort closed the body %d times", counted.closed.Load())
	}
}
