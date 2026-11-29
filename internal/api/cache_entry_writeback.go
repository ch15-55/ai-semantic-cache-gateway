package api

import (
	"maas-smart-gateway/internal/cache"
)

// storeCacheEntry 把后端响应写入缓存。
func (s *Server) storeCacheEntry(
	key cache.Key,
	value []byte,
	contentType string,
	bypassOnly bool,
	fields map[string]any,
	origin ...cache.AnswerOrigin,
) {
	if s.cache == nil || len(value) == 0 {
		return
	}
	status, err := s.cache.StoreDeferred(key, value, contentType, bypassOnly, origin...)
	if err != nil {
		fields["cache_store_error"] = err.Error()
		return
	}
	recordCacheWriteback(fields, status)
}

func recordCacheWriteback(fields map[string]any, status cache.WritebackStatus) {
	fields["cache_stored"] = status == cache.WriteStored
	if status == cache.WriteQueued || status == cache.WriteDropped || status == cache.WriteFailed {
		fields["cache_writeback"] = string(status)
	}
}
