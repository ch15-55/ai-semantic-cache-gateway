package api

import (
	"context"
	"io"
	"net/http"

	"maas-smart-gateway/internal/cache"
)

// The request goroutine owns this writer. Once delivery ends, it can keep
// collecting the origin response for joined waiters without writing to the
// detached HTTP client.
type completeReplayWriter struct {
	http.ResponseWriter
	client     context.Context
	flight     *cache.JoinHandle
	ctx        context.Context
	controller *http.ResponseController
	gone       bool
}

func (w *completeReplayWriter) detach() {
	if !w.gone {
		w.gone = true
		w.flight.DetachLeader()
	}
}

func (w *completeReplayWriter) clientGone() bool {
	if w.client.Err() != nil {
		w.detach()
	}
	return w.gone
}

func (w *completeReplayWriter) WriteHeader(code int) {
	if !w.clientGone() {
		w.ResponseWriter.WriteHeader(code)
	}
}

func (w *completeReplayWriter) Write(p []byte) (int, error) {
	if !w.clientGone() {
		n, err := w.ResponseWriter.Write(p)
		if err == nil && n == len(p) {
			return n, nil
		}
		w.detach()
	}
	if w.ctx.Err() != nil {
		return 0, io.ErrClosedPipe
	}
	return len(p), nil
}

func (w *completeReplayWriter) Flush() { _ = w.FlushError() }

func (w *completeReplayWriter) FlushError() error {
	if !w.clientGone() {
		if err := w.controller.Flush(); err == nil {
			return nil
		}
		w.detach()
	}
	return w.ctx.Err()
}
