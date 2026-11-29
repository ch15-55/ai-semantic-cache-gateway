package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const protocolOutputLimit = 16 << 20

type protocolWriter struct {
	http.ResponseWriter
	protocol      inferenceProtocol
	requestStream bool
	status        int
	committed     bool
	pending       []byte
	data          sseDataLines
	output        protocolOutput
}

func newProtocolWriter(w http.ResponseWriter, protocol inferenceProtocol) *protocolWriter {
	p := &protocolWriter{ResponseWriter: w, protocol: protocol}
	p.output.protocol = protocol
	p.output.send = p.sendEvent
	return p
}

func (w *protocolWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *protocolWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *protocolWriter) commit() {
	if !w.committed {
		w.committed = true
		w.Header().Del("Content-Length")
		if w.status == 0 {
			w.status = http.StatusOK
		}
		w.ResponseWriter.WriteHeader(w.status)
	}
}

func (w *protocolWriter) streaming() bool {
	return w.status < 300 && strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream")
}

func (w *protocolWriter) Flush() { _ = w.FlushError() }

func (w *protocolWriter) FlushError() error {
	if !w.streaming() {
		return nil
	}
	w.commit()
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *protocolWriter) Write(p []byte) (int, error) {
	var err error
	if w.streaming() {
		err = w.writeStream(p)
	} else {
		err = w.writeJSON(p)
	}
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *protocolWriter) writeJSON(p []byte) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if w.status >= 300 {
		return w.sendJSON(protocolErrorBody(w.protocol, w.status, p))
	}
	w.output.requestID = w.Header().Get("X-Request-Id")
	if err := w.output.accept(p); err != nil || !w.output.finishedChoice() {
		w.status = http.StatusBadGateway
		return w.sendJSON(protocolErrorBody(w.protocol, w.status, nil))
	}
	if err := w.output.finishCalls(); err != nil {
		w.status = http.StatusBadGateway
		return w.sendJSON(protocolErrorBody(w.protocol, w.status, nil))
	}
	return w.sendJSON(w.output.result(false))
}

func (w *protocolWriter) sendJSON(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	w.commit()
	return writeCacheBody(w.ResponseWriter, append(raw, '\n'), nil)
}

func (w *protocolWriter) writeStream(p []byte) error {
	if w.output.terminal {
		return nil
	}
	w.output.stream = true
	if len(p) > protocolOutputLimit-len(w.pending) {
		return w.streamError()
	}
	w.pending = append(w.pending, p...)
	rest := w.pending
	for len(rest) > 0 {
		line, tail, ok := bytes.Cut(rest, []byte{'\n'})
		if !ok {
			break
		}
		rest = tail
		data, err := w.data.line(line, protocolOutputLimit)
		if err != nil {
			return w.streamError()
		}
		if len(data) == 0 {
			continue
		}
		w.output.requestID = w.Header().Get("X-Request-Id")
		if bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) {
			if !w.output.finishedChoice() {
				return w.streamError()
			}
			err := w.output.complete()
			if errors.Is(err, errProtocolPayload) {
				return w.streamError()
			}
			return err
		}
		if err := w.output.accept(data); err != nil {
			if errors.Is(err, errProtocolPayload) {
				return w.streamError()
			}
			return err
		}
	}
	w.pending = append(w.pending[:0], rest...)
	return nil
}

func (w *protocolWriter) sendEvent(kind string, data map[string]any) error {
	w.commit()
	data["type"] = kind
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	frame := append([]byte("event: "+kind+"\ndata: "), raw...)
	return writeCacheBody(w.ResponseWriter, append(frame, '\n', '\n'), nil)
}

func (w *protocolWriter) streamError() error {
	if w.output.terminal {
		return nil
	}
	w.output.terminal = true
	value := protocolErrorBody(w.protocol, http.StatusBadGateway, nil)
	if w.protocol == protocolResponses {
		return w.output.sendEvent("error", map[string]any{
			"code": "upstream_stream_broken", "message": "Upstream did not produce a complete chat stream", "param": nil,
		})
	}
	return w.sendEvent("error", value)
}

func (w *protocolWriter) finish(clientErr error) {
	if clientErr != nil {
		return
	}
	if w.streaming() {
		if !w.output.terminal {
			_ = w.streamError()
			_ = w.FlushError()
		}
	} else {
		w.commit()
	}
}

func protocolErrorBody(protocol inferenceProtocol, status int, raw []byte) map[string]any {
	var source ErrorResponse
	_ = json.Unmarshal(raw, &source)
	if source.Error.Message == "" {
		source.Error = APIError{Message: "Upstream request failed", Code: "upstream_error", Type: ErrTypeAPI}
	}
	if protocol == protocolResponses {
		return map[string]any{"error": source.Error}
	}
	kind := ErrTypeAPI
	switch status {
	case http.StatusUnauthorized:
		kind = ErrTypeAuthentication
	case http.StatusForbidden:
		kind = ErrTypePermission
	case http.StatusNotFound:
		kind = ErrTypeNotFound
	case http.StatusTooManyRequests:
		kind = ErrTypeRateLimit
	case http.StatusServiceUnavailable:
		kind = ErrTypeOverloaded
	default:
		if status >= 400 && status < 500 {
			kind = ErrTypeInvalidRequest
		}
	}
	detail := map[string]string{"type": kind, "message": source.Error.Message}
	if source.Error.Code == "budget_exceeded" || source.Error.Code == "tpm_exceeded" {
		detail["code"] = source.Error.Code
	}
	return map[string]any{"type": "error", "error": detail}
}

// sseDataLines reassembles the data fields of one event, including CRLF and
// multiline data, without retaining bytes across completed events.
type sseDataLines []byte

func (s *sseDataLines) line(line []byte, limit int) ([]byte, error) {
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) == 0 {
		data := *s
		*s = (*s)[:0]
		return data, nil
	}
	if !bytes.HasPrefix(line, []byte("data:")) {
		return nil, nil
	}
	line = bytes.TrimPrefix(line[len("data:"):], []byte{' '})
	if len(line) >= limit-len(*s) {
		return nil, io.ErrShortBuffer
	}
	if len(*s) > 0 {
		*s = append(*s, '\n')
	}
	*s = append(*s, line...)
	return nil, nil
}
