package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

func (s *Server) handleInvalidateTags(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		WriteError(w, &APIError{Message: "仅支持 POST 方法。", Type: ErrTypeInvalidRequest, Code: "method_not_allowed"})
		return
	}
	if !s.cache.TagsEnabled() {
		http.NotFound(w, r)
		return
	}
	var request struct {
		Tenant string   `json:"tenant"`
		Tags   []string `json:"tags"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, s.maxRequestBody()))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		WriteError(w, ErrBadJSON("expected an object with tenant and tags"))
		return
	}
	if decoder.Decode(new(any)) != io.EOF {
		WriteError(w, ErrBadJSON("expected a single JSON object"))
		return
	}
	if strings.TrimSpace(request.Tenant) == "" {
		WriteError(w, ErrMissingParam("tenant"))
		return
	}
	// The optional legacy business-key fallback has no cross-tenant authority.
	if len(s.adminKeys) == 0 && s.principalFromRequest(r).TenantID != request.Tenant {
		WriteError(w, ErrAdminForbidden())
		return
	}
	tags, err := s.cache.NormalizeTags(request.Tags)
	if err != nil {
		WriteError(w, invalidCacheTagRequest(err.Error()))
		return
	}
	if len(tags) == 0 {
		WriteError(w, ErrMissingParam("tags"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	receipt, err := s.cache.InvalidateTags(ctx, request.Tenant, tags)
	s.metrics.RecordCacheTagInvalidation("L1", receipt.Outcomes["L1"], receipt.L1Deleted)
	s.metrics.RecordCacheTagInvalidation("L2", receipt.Outcomes["L2"], receipt.L2Deleted)
	s.metrics.RecordCacheTagInvalidation("L3", receipt.Outcomes["L3"], receipt.L3Deleted)
	s.metrics.RecordToolResultCache("invalidated", receipt.ToolResultDeleted)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	writeJSON(w, receipt)
}
