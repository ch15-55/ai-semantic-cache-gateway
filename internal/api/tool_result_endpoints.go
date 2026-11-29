package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"maas-smart-gateway/internal/cache"
)

func (s *Server) registerToolResultRoutes(mux *http.ServeMux) {
	if s.cache.ToolResultsEnabled() {
		mux.HandleFunc("/v1/tools/cache/lookup", s.toolResultHandler(false))
		mux.HandleFunc("/v1/tools/cache/store", s.toolResultHandler(true))
	}
}

func (s *Server) toolResultHandler(store bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		release, authErr := s.authorizeLimited(w, r, make(map[string]any))
		if authErr != nil {
			WriteError(w, authErr)
			return
		}
		if release != nil {
			defer release()
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxRequestBody()))
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			WriteError(w, ErrBodyTooLarge(tooLarge.Limit))
			return
		}
		var request cache.ToolResultRequest
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err != nil || !cache.ToolJSONUnambiguous(body) || decoder.Decode(&request) != nil {
			WriteError(w, ErrBadJSON("expected a single tool result cache object"))
			return
		}

		tenant := s.principalFromRequest(r).TenantID
		_, _, tools := s.inferenceConfig()
		policy := s.cachePolicy(tools)
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		outcome := "stored"
		var result json.RawMessage
		if store {
			err = s.cache.StoreToolResult(ctx, tenant, request, policy)
		} else {
			result, err = s.cache.LookupToolResult(ctx, tenant, request, policy)
			outcome = "miss"
			if result != nil {
				outcome = "hit"
			}
		}
		if err != nil {
			s.writeToolResultError(w, err)
			return
		}
		s.metrics.RecordToolResultCache(outcome, 1)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if result == nil {
			writeJSON(w, map[string]string{"outcome": outcome})
		} else {
			writeJSON(w, map[string]any{"outcome": outcome, "result": result})
		}
	}
}

func (s *Server) writeToolResultError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, cache.ErrToolResultDenied):
		s.metrics.RecordToolResultCache("denied_write", 1)
		WriteError(w, &APIError{Type: ErrTypePermission, Code: "denied_write", Message: "Tool is not declared read-only"})
	case errors.Is(err, cache.ErrToolResultReadOnly):
		WriteError(w, &APIError{Type: ErrTypePermission, Code: "cache_read_only", Message: "The cache is read-only"})
	case errors.Is(err, cache.ErrToolResultRequest):
		WriteError(w, ErrBadJSON("invalid tool name, arguments, result or cache tags"))
	default:
		WriteError(w, &APIError{Type: ErrTypeOverloaded, Code: "tool_result_cache_unavailable", Message: "Tool result cache operation could not be completed"})
	}
}
