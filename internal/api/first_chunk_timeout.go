package api

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/backend"
)

var (
	errFirstChunkTimeout             = errors.New("upstream timed out before SSE response headers")
	errFirstChunkAfterHeadersTimeout = errors.New("upstream first SSE event timed out after response headers")
)

const maxFirstSSEPrelude = 256 << 10

var firstSSEReaderPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, 8192) },
}

func releaseFirstSSEReader(reader *bufio.Reader) {
	reader.Reset(nil)
	firstSSEReaderPool.Put(reader)
}

type firstSSEReadError struct{ error }

func (e firstSSEReadError) Unwrap() error { return e.error }

// boundFirstChunk owns the deadline until a full data event is buffered. The
// attempt context is still alive after that event, and replay preserves bytes.
func boundFirstChunk(parent context.Context, budget time.Duration, do func(context.Context) (*backend.Response, error)) (*backend.Response, error) {
	ctx, cancel := context.WithCancelCause(parent)
	var accepted atomic.Bool
	expired := make(chan struct{})
	timer := time.AfterFunc(budget, func() {
		cause := errFirstChunkTimeout
		if accepted.Load() {
			cause = errFirstChunkAfterHeadersTimeout
		}
		cancel(cause)
		close(expired)
	})
	stop := func() error {
		if !timer.Stop() {
			<-expired
		}
		return context.Cause(ctx)
	}
	resp, err := do(ctx)
	if err == nil && resp != nil && resp.StatusCode == http.StatusOK && resp.Stream != nil {
		accepted.Store(true)
	}
	if err != nil || resp == nil || resp.Stream == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		cause := stop()
		cancel(nil)
		if cause != nil {
			if resp != nil {
				resp.Close()
			}
			return nil, cause
		}
		return resp, err
	}
	origin := resp.Stream
	stopClose := context.AfterFunc(ctx, resp.Abort)
	reader := firstSSEReaderPool.Get().(*bufio.Reader)
	reader.Reset(origin)
	prelude, err := readFirstSSEEvent(reader)
	stopClose()
	if cause := stop(); cause != nil {
		// Join the cancellation path through the response's single body close
		// before returning the prelude reader to the pool.
		resp.Abort()
		err = cause
	} else if err != nil {
		err = firstSSEReadError{err}
	}
	if err != nil {
		cancel(err)
		resp.CloseWithReader(reader)
		<-resp.CleanupDone()
		releaseFirstSSEReader(reader)
		return nil, err
	}
	resp.Stream = &bufferedSSEStream{
		ReadCloser: origin,
		reader:     io.MultiReader(bytes.NewReader(prelude), reader),
		buffer:     reader,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	return resp, nil
}

func readFirstSSEEvent(reader *bufio.Reader) ([]byte, error) {
	var prelude []byte
	hasData := false
	lineStart := 0
	for len(prelude) < maxFirstSSEPrelude {
		part, err := reader.ReadSlice('\n')
		if len(part) > maxFirstSSEPrelude-len(prelude) {
			break
		}
		prelude = append(prelude, part...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return nil, err
		}
		line := bytes.TrimSpace(prelude[lineStart:])
		lineStart = len(prelude)
		if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = bytes.TrimSpace(data)
			if bytes.Equal(data, []byte("[DONE]")) && !hasData {
				return nil, io.ErrUnexpectedEOF
			}
			hasData = hasData || len(data) > 0
		}
		if hasData && len(line) == 0 {
			return prelude, nil
		}
	}
	return nil, errors.New("upstream SSE prelude exceeds the first-chunk limit")
}

type bufferedSSEStream struct {
	io.ReadCloser
	readMu sync.Mutex
	reader io.Reader
	buffer *bufio.Reader
	cancel context.CancelCauseFunc
	done   chan struct{}
	once   sync.Once
	err    error
}

func (s *bufferedSSEStream) Read(b []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.reader == nil {
		return 0, io.ErrClosedPipe
	}
	return s.reader.Read(b)
}

func (s *bufferedSSEStream) Close() error {
	s.once.Do(func() {
		defer close(s.done)
		defer s.cancel(nil)
		s.err = s.ReadCloser.Close()
		s.readMu.Lock()
		s.reader = nil
		releaseFirstSSEReader(s.buffer)
		s.buffer = nil
		s.readMu.Unlock()
	})
	return s.err
}

func (s *bufferedSSEStream) StreamCleanupDone() <-chan struct{} {
	if source, ok := s.ReadCloser.(backend.StreamCleanupNotifier); ok {
		if done := source.StreamCleanupDone(); done != nil {
			return done
		}
	}
	return s.done
}
