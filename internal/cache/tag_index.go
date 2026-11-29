package cache

import "sync"

type scopedTag struct{ scope, name string }

// tagIndex has one membership per resident key and tag. The store removes
// memberships under its own entry lock on replacement, expiry or eviction.
type tagIndex struct {
	mu    sync.Mutex
	limit int
	byTag map[scopedTag]map[string]struct{}
}

func (x *tagIndex) add(key string, tags tagSet) bool {
	if x == nil || len(tags.Names) == 0 {
		return true
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.byTag == nil {
		x.byTag = make(map[scopedTag]map[string]struct{})
	}
	for _, name := range tags.Names {
		set := x.byTag[scopedTag{tags.Scope, name}]
		if x.limit > 0 && len(set) >= x.limit {
			if _, exists := set[key]; !exists {
				return false
			}
		}
	}
	for _, name := range tags.Names {
		indexKey := scopedTag{tags.Scope, name}
		set := x.byTag[indexKey]
		if set == nil {
			set = make(map[string]struct{})
			x.byTag[indexKey] = set
		}
		set[key] = struct{}{}
	}
	return true
}

func (x *tagIndex) remove(key string, tags tagSet) {
	if x == nil || len(tags.Names) == 0 {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, name := range tags.Names {
		indexKey := scopedTag{tags.Scope, name}
		set := x.byTag[indexKey]
		delete(set, key)
		if len(set) == 0 {
			delete(x.byTag, indexKey)
		}
	}
}

func (x *tagIndex) members(tags tagSet) map[string]struct{} {
	keys := make(map[string]struct{})
	if x == nil {
		return keys
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, name := range tags.Names {
		for key := range x.byTag[scopedTag{tags.Scope, name}] {
			keys[key] = struct{}{}
		}
	}
	return keys
}

func (x *tagIndex) clear() {
	if x != nil {
		x.mu.Lock()
		x.byTag = nil
		x.mu.Unlock()
	}
}

type localTaggedStore interface {
	deleteTags(tagSet) int
}
