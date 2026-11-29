package cache

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type tagRuntime struct {
	opts   TagOptions
	gate   sync.Mutex // Serializes tagged exact writes with local invalidation.
	local  localTagVersions
	remote [2]*redisTagIndex // L2, L3.
	node   string
}

const localTagVersionCapacity = 100000

type localTagVersion struct {
	key   scopedTag
	token string
}

// Missing and evicted versions always get a fresh token, so a stale in-flight
// request cannot become current again after the bounded version LRU turns over.
type localTagVersions struct {
	mu    sync.Mutex
	items map[scopedTag]*list.Element
	order list.List
}

func (v *localTagVersions) versions(tags tagSet, invalidate, create bool) []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]string, len(tags.Names))
	if v.items == nil && create {
		v.items = make(map[scopedTag]*list.Element)
	}
	for i, name := range tags.Names {
		key := scopedTag{tags.Scope, name}
		if old := v.items[key]; old != nil {
			token := old.Value.(localTagVersion).token
			if !invalidate {
				if create {
					v.order.MoveToFront(old)
				}
				out[i] = token
				continue
			}
			v.order.Remove(old)
		}
		if create {
			out[i] = newTagVersion()
			v.items[key] = v.order.PushFront(localTagVersion{key, out[i]})
			if len(v.items) > localTagVersionCapacity {
				old := v.order.Back()
				delete(v.items, old.Value.(localTagVersion).key)
				v.order.Remove(old)
			}
		}
	}
	return out
}

func (o *Orchestrator) setupTags(opts TagOptions) {
	t := &tagRuntime{opts: opts.defaults(), node: newTagVersion()}
	o.tags = t
	index := &tagIndex{limit: t.opts.MaxKeysPerTag}
	switch l1 := o.l1.(type) {
	case *lruStore:
		l1.tags = index
	case *shardedL1:
		l1.tags = index
		for i := range l1.shards {
			l1.shards[i].tags = index
		}
	}
	switch l2 := o.l2.(type) {
	case *memoryStore:
		l2.tags = &tagIndex{limit: t.opts.MaxKeysPerTag}
	case *redisStore:
		l2.tags = &redisTagIndex{client: l2.client, namespace: l2.prefix, prefix: l2.prefix, limit: t.opts.MaxKeysPerTag}
		t.remote[0] = l2.tags
	}
	if o.semantic != nil {
		o.semantic.tags = t
		switch l3 := o.semantic.store.(type) {
		case *semanticMemoryStore:
			l3.tags = &tagIndex{limit: t.opts.MaxKeysPerTag}
		case *redisSemanticStore:
			l3.tags = &redisTagIndex{client: l3.client, namespace: l3.index, prefix: l3.prefix, quota: l3.quota, slot: 1, limit: t.opts.MaxKeysPerTag}
			t.remote[1] = l3.tags
		}
	}
}

func (t *tagRuntime) primary() *redisTagIndex {
	if t.remote[0] != nil {
		return t.remote[0]
	}
	return t.remote[1]
}

func (t *tagRuntime) snapshot(ctx context.Context, binding *tagBinding) error {
	if t.primary() == nil {
		binding.versions[0] = t.local.versions(binding.tagSet, false, true)
		return nil
	}
	for _, remote := range t.remote {
		if remote == nil {
			continue
		}
		versions, err := remote.snapshot(ctx, binding.tagSet)
		if err != nil {
			return err
		}
		binding.versions[remote.slot] = versions
	}
	return nil
}

func (t *tagRuntime) current(ctx context.Context, binding *tagBinding) bool {
	if t.primary() == nil {
		return slices.Equal(t.local.versions(binding.tagSet, false, false), binding.versions[0])
	}
	for _, remote := range t.remote {
		if remote != nil && !remote.current(ctx, binding) {
			return false
		}
	}
	return true
}

// TagInvalidationResult counts physical deletions performed by this request.
type TagInvalidationResult struct {
	TagsProcessed     int                          `json:"tags_processed"`
	L1Deleted         int                          `json:"l1_deleted"`
	L2Deleted         int                          `json:"l2_deleted"`
	L3Deleted         int                          `json:"l3_deleted"`
	ToolResultDeleted int                          `json:"tool_result_deleted,omitempty"`
	DurationMS        float64                      `json:"duration_ms"`
	Outcomes          map[string]string            `json:"layer_outcomes"`
	Generations       map[string]map[string]string `json:"tag_generations,omitempty"`
}

// InvalidateTags operates on the authenticated target tenant and normalized
// tags. On a partial failure, callers get per-layer outcomes and can retry.
func (o *Orchestrator) InvalidateTags(ctx context.Context, tenant string, normalized []string) (TagInvalidationResult, error) {
	var result TagInvalidationResult
	if !o.TagsEnabled() || tenant == "" || len(normalized) == 0 {
		return result, errors.New("tag invalidation requires enabled tags, a tenant and tags")
	}
	start := time.Now()
	t := o.tags
	selection := tagSet{Scope: semanticScope(tenant), Names: normalized}
	result.TagsProcessed = len(normalized)
	result.Outcomes = map[string]string{"L1": "success", "L2": "success", "L3": "disabled"}
	result.Generations = make(map[string]map[string]string)
	t.gate.Lock()
	defer t.gate.Unlock()
	if o.semantic != nil {
		o.semantic.profileGate.Lock()
		defer o.semantic.profileGate.Unlock()
	}

	if t.primary() == nil {
		versions := t.local.versions(selection, true, true)
		local := make(map[string]string, len(normalized))
		for i, name := range normalized {
			local[name] = versions[i]
		}
		result.Generations["local"] = local
	}
	var failures []error
	n2, err := result.invalidateLayer(ctx, "L2", selection, t.remote[0], o.l2)
	result.L2Deleted = n2
	if err != nil {
		result.Outcomes["L2"] = "error"
		failures = append(failures, fmt.Errorf("L2: %w", err))
	}
	if o.semantic != nil {
		n3, err := result.invalidateLayer(ctx, "L3", selection, t.remote[1], o.semantic.store)
		result.L3Deleted, result.Outcomes["L3"] = n3, "success"
		if err != nil {
			result.Outcomes["L3"] = "error"
			failures = append(failures, fmt.Errorf("L3: %w", err))
		}
	}
	result.L1Deleted = o.clearLocalTags(selection)
	if o.ToolResultsEnabled() {
		count, err := o.toolResults.invalidate(ctx, selection)
		result.ToolResultDeleted, result.Outcomes["tool_result"] = count, "success"
		if err != nil {
			result.Outcomes["tool_result"] = "error"
			failures = append(failures, fmt.Errorf("tool result: %w", err))
		}
	}
	if t.primary() != nil {
		o.publishTagInvalidation(ctx, selection)
	}
	result.DurationMS = float64(time.Since(start)) / float64(time.Millisecond)
	return result, errors.Join(failures...)
}

func (r *TagInvalidationResult) invalidateLayer(ctx context.Context, layer string, tags tagSet, remote *redisTagIndex, local any) (int, error) {
	if remote == nil {
		return local.(localTaggedStore).deleteTags(tags), nil
	}
	version := newTagVersion()
	count, err := remote.invalidate(ctx, tags, version)
	if err == nil {
		generations := make(map[string]string, len(tags.Names))
		for _, tag := range tags.Names {
			generations[tag] = version
		}
		r.Generations[layer] = generations
	}
	return count, err
}

// clearLocalTags is called while the tag gate and, when present, profile gate
// are held. Those locks prevent local publication after the indexed deletion.
func (o *Orchestrator) clearLocalTags(tags tagSet) int {
	deleted := o.l1.(localTaggedStore).deleteTags(tags)
	if o.semantic != nil {
		o.semantic.forgetTags(tags)
	}
	return deleted
}

type tagInvalidationNotice struct {
	tagSet
	Node string `json:"node"`
}

func (o *Orchestrator) tagChannel() (*redis.Client, string) {
	r := o.tags.primary()
	return r.client, r.namespace + "tag-invalidation"
}

func (o *Orchestrator) publishTagInvalidation(ctx context.Context, tags tagSet) {
	client, channel := o.tagChannel()
	message, _ := json.Marshal(tagInvalidationNotice{tagSet: tags, Node: o.tags.node})
	// A lost notice only delays memory reclamation. Request keys always read
	// shared generations, including after a subscriber reconnects.
	_ = client.Publish(ctx, channel, message).Err()
}

func (o *Orchestrator) RunTagInvalidationSubscriber(ctx context.Context) {
	if !o.TagsEnabled() || o.tags.primary() == nil {
		return
	}
	client, channel := o.tagChannel()
	sub := client.Subscribe(ctx, channel)
	defer sub.Close()
	messages := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}
			var notice tagInvalidationNotice
			if json.Unmarshal([]byte(msg.Payload), &notice) == nil && notice.Node != o.tags.node &&
				semanticRedisTag.MatchString(notice.Scope) && len(notice.Names) > 0 {
				o.applyTagInvalidationNotice(notice.tagSet)
			}
		}
	}
}

func (o *Orchestrator) applyTagInvalidationNotice(tags tagSet) {
	o.tags.gate.Lock()
	defer o.tags.gate.Unlock()
	if o.semantic != nil {
		o.semantic.profileGate.Lock()
		defer o.semantic.profileGate.Unlock()
	}
	o.clearLocalTags(tags)
	if local, ok := o.l2.(localTaggedStore); ok {
		local.deleteTags(tags)
	}
	if o.semantic != nil {
		if local, ok := o.semantic.store.(localTaggedStore); ok {
			local.deleteTags(tags)
		}
	}
}
