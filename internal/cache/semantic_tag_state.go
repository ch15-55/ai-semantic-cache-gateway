package cache

import (
	"context"
	"time"
)

type semanticRepeatMiss struct {
	until time.Time
	tags  tagSet
	fence string
}

func (s *semanticCache) putProfile(ctx context.Context, entry semanticEntry, tags *tagBinding) error {
	if tags != nil {
		if !s.tags.current(ctx, tags) {
			return errTagStale
		}
		if remote, ok := s.store.(*redisSemanticStore); ok {
			return remote.put(ctx, entry, tags)
		}
	}
	return s.store.Put(ctx, entry)
}

func (s *semanticCache) forgetTags(tags tagSet) {
	s.index.forgetTags(tags)
	s.cacheVectors.forgetTags(tags)
	s.queryMemo.forgetTagged(func(binding *tagBinding) bool {
		return binding.tagSet.intersects(tags)
	})
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	for key, miss := range s.repeatUntil {
		if miss.tags.intersects(tags) {
			delete(s.repeatUntil, key)
		}
	}
}

func (c *semanticCacheVectors) forgetTags(tags tagSet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++ // An overlapping warm snapshot cannot restore removed records.
	for id, element := range c.entries {
		if element.Value.(semanticEntry).tagRefs.intersects(tags) {
			delete(c.entries, id)
			c.order.Remove(element)
		}
	}
}

func (m *semanticQueryMemo) forgetTagged(match func(*tagBinding) bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.generation++ // Reject publication from a lookup overlapping invalidation.
	m.invalidations++
	for key, element := range m.entries {
		entry := element.Value.(semanticQueryMemoEntry)
		if entry.tags != nil && match(entry.tags) {
			delete(m.entries, key)
			m.order.Remove(element)
			m.bytes -= semanticDecisionBytes(entry.result)
		}
	}
}

func (s *semanticCache) clearProfileQueryMemo(tags *tagBinding) {
	if tags == nil {
		s.clearQueryMemo()
		return
	}
	s.queryMemo.forgetTagged(func(other *tagBinding) bool { return other.fence == tags.fence })
}

func (s *semanticCache) clearProfileRepeatMiss(entry semanticEntry) {
	if len(entry.tagRefs.Names) == 0 {
		s.clearRepeatMiss()
		return
	}
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	for key, miss := range s.repeatUntil {
		if miss.fence == entry.ExtraScope {
			delete(s.repeatUntil, key)
		}
	}
}
