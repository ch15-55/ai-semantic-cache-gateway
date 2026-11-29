package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const defaultReadBodyTimeout = 30 * time.Second

// Only the upload is timed. A successful read clears the deadline before
// dispatch, so long-running generations and SSE remain independent.
func inferenceBodyDeadline(w http.ResponseWriter, ms int) *http.ResponseController {
	timeout := defaultReadBodyTimeout
	if ms > 0 {
		timeout = time.Duration(ms) * time.Millisecond
	}
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(timeout))
	return controller
}

func readInferenceBody(w http.ResponseWriter, r *http.Request, limit int64, deadline *http.ResponseController) ([]byte, *APIError) {
	closeHTTP1 := func() {
		if r.ProtoMajor == 1 {
			w.Header().Set("Connection", "close")
		}
	}
	if r.ContentLength > limit {
		closeHTTP1()
		return nil, ErrBodyTooLarge(limit)
	}
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	charset := params["charset"]
	if err != nil || mediaType != "application/json" || charset != "" && !strings.EqualFold(charset, "utf-8") ||
		len(r.Header.Values("Content-Type")) > 1 {
		closeHTTP1()
		return nil, &APIError{Message: "Content-Type must be application/json", Type: ErrTypeInvalidRequest, Code: "unsupported_media_type"}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err == nil {
		_ = deadline.SetReadDeadline(time.Time{})
		return body, nil
	}
	closeHTTP1()
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, ErrBodyTooLarge(limit)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return nil, &APIError{Message: "Request body read deadline exceeded", Type: ErrTypeInvalidRequest, Code: "read_body_timeout"}
	}
	return nil, &APIError{Message: "Unable to read request body", Type: ErrTypeInvalidRequest, Code: "read_body_failed"}
}

func nonemptyMessageArray(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 2 && raw[0] == '[' && len(bytes.TrimSpace(raw[1:len(raw)-1])) > 0
}

func invalidInferenceTokenLimit(req chatRequest) string {
	switch {
	case req.MaxTokens != nil && *req.MaxTokens <= 0:
		return "max_tokens"
	case req.MaxCompletionTokens != nil && *req.MaxCompletionTokens <= 0:
		return "max_completion_tokens"
	default:
		return ""
	}
}

func decodeChatRequest(body []byte, checkKeys bool, req *chatRequest) error {
	if checkKeys && !utf8.Valid(body) {
		return errors.New("invalid UTF-8 JSON")
	}
	if err := json.Unmarshal(body, req); err != nil {
		return err
	}
	if checkKeys {
		if _, unique := skipUniqueJSONValue(body, 0); !unique {
			return errors.New("JSON objects must have unique keys")
		}
	}
	return nil
}

// The body has already passed json.Unmarshal. Scan only its structure and
// decode object keys while leaving large text and image values in place.
func skipUniqueJSONValue(body []byte, offset int) (int, bool) {
	offset = skipWS(body, offset)
	var end byte
	switch body[offset] {
	case '{':
		end = '}'
	case '[':
		end = ']'
	default:
		return skipValue(body, offset)
	}
	var seen map[string]struct{}
	if end == '}' {
		seen = make(map[string]struct{})
	}
	for offset = skipWS(body, offset+1); body[offset] != end; offset = skipWS(body, offset+1) {
		if seen != nil {
			key, afterKey, ok := parseJSONString(body, offset)
			if !ok {
				return offset, false
			}
			if _, duplicate := seen[key]; duplicate {
				return offset, false
			}
			seen[key] = struct{}{}
			offset = skipWS(body, afterKey) + 1
		}
		after, ok := skipUniqueJSONValue(body, offset)
		if !ok {
			return offset, false
		}
		offset = skipWS(body, after)
		if body[offset] == end {
			break
		}
	}
	return offset + 1, true
}
