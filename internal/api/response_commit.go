package api

import "net/http"

// responseCommit tracks whether an error can still change the HTTP status.
// Unwrap preserves ResponseController access to the original connection.
type responseCommit struct {
	http.ResponseWriter
	committed bool
}

func (w *responseCommit) WriteHeader(status int) {
	if status >= 200 {
		w.committed = true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseCommit) Write(body []byte) (int, error) {
	w.committed = true
	return w.ResponseWriter.Write(body)
}

func (w *responseCommit) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type flushingResponseCommit struct {
	*responseCommit
}

func (w *flushingResponseCommit) Flush() {
	_ = w.FlushError()
}

func (w *flushingResponseCommit) FlushError() error {
	w.committed = true
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func trackResponseCommit(w http.ResponseWriter) (http.ResponseWriter, *responseCommit) {
	state := &responseCommit{ResponseWriter: w}
	if _, ok := w.(http.Flusher); ok {
		return &flushingResponseCommit{responseCommit: state}, state
	}
	return state, state
}
