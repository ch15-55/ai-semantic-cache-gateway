package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

const cacheTagsHeader = "X-RouteCache-Cache-Tags"
const cacheTagsField = "routecache_cache_tags"

// readCacheTags strips the gateway extension before the body reaches either
// key construction or upstream dispatch. OpenAI metadata and raw field values
// are preserved, including repeated unrelated fields.
func (s *Server) readCacheTags(r *http.Request, body []byte) ([]byte, []string, error) {
	var raw []string
	for _, header := range r.Header.Values(cacheTagsHeader) {
		raw = append(raw, strings.Split(header, ",")...)
	}
	var malformed bool
	if bytes.Contains(body, []byte(cacheTagsField)) || bytes.Contains(body, []byte("\\u")) {
		body, _ = stripCacheTagFields(body, true, func(value []byte) {
			var tags []string
			if len(value) == 0 || value[0] != '[' || json.Unmarshal(value, &tags) != nil {
				malformed = true
				return
			}
			raw = append(raw, tags...)
		})
	}
	if malformed {
		return body, nil, errors.New("invalid_tag_metadata")
	}
	tags, err := s.cache.NormalizeTags(raw)
	return body, tags, err
}

// The body has already been validated by encoding/json. Keep value spans to
// avoid changing the interpretation of fields unrelated to gateway metadata.
func stripCacheTagFields(body []byte, root bool, read func([]byte)) ([]byte, bool) {
	i := skipWS(body, 0)
	if i >= len(body) || body[i] != '{' {
		return body, false
	}
	out := make([]byte, 1, len(body))
	out[0] = '{'
	changed := false
	for i = skipWS(body, i+1); i < len(body) && body[i] != '}'; i = skipWS(body, i+1) {
		start := i
		key, next, ok := parseJSONString(body, i)
		if !ok {
			return body, false
		}
		i = skipWS(body, skipWS(body, next)+1)
		end, ok := skipValue(body, i)
		if !ok {
			return body, false
		}
		value, keep := body[i:end], true
		switch {
		case key == cacheTagsField:
			read(value)
			keep, changed = false, true
		case root && key == "metadata":
			if edited, stripped := stripCacheTagFields(value, false, read); stripped {
				value, changed = edited, true
				keep = len(edited) > len("{}")
			}
		}
		if keep {
			if len(out) > 1 {
				out = append(out, ',')
			}
			out = append(out, body[start:i]...)
			out = append(out, value...)
		}
		i = skipWS(body, end)
		if i < len(body) && body[i] == '}' {
			break
		}
	}
	if !changed {
		return body, false
	}
	return append(out, '}'), true
}

func invalidCacheTagRequest(reason string) *APIError {
	return &APIError{Message: "Invalid cache tags: " + reason, Type: ErrTypeInvalidRequest, Code: "invalid_cache_tags"}
}
