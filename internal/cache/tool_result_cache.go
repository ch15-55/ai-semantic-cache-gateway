package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type ToolResultOptions struct {
	Enabled    bool
	TTL        time.Duration
	MaxEntries int
}

type toolResultCache struct {
	local    *lruStore
	index    *redisTagIndex
	ttl      time.Duration
	capacity int
}

var (
	ErrToolResultDenied   = errors.New("tool is not an allowed read-only tool")
	ErrToolResultRequest  = errors.New("invalid tool result cache request")
	ErrToolResultReadOnly = errors.New("cache is read-only")
)

type ToolResultRequest struct {
	Name        string          `json:"tool_name"`
	Arguments   json.RawMessage `json:"arguments"`
	Annotations json.RawMessage `json:"annotations,omitempty"`
	ReadOnly    json.RawMessage `json:"x-read-only,omitempty"`
	Tags        []string        `json:"tags,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
}

func (o *Orchestrator) setupToolResults(opts ToolResultOptions) {
	if !opts.Enabled {
		return
	}
	if opts.TTL <= 0 {
		opts.TTL = 300 * time.Second
	}
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = 4096
	}
	c := &toolResultCache{ttl: opts.TTL, capacity: opts.MaxEntries}
	if l2, ok := o.l2.(*redisStore); ok {
		prefix := "routecache:tool-result:" + l2.prefix
		c.index = &redisTagIndex{client: l2.client, prefix: prefix, namespace: prefix, quota: prefix + "quota"}
	} else {
		c.local = NewLRUStore(c.capacity, c.ttl).(*lruStore)
	}
	if o.TagsEnabled() {
		limit := o.tags.opts.MaxKeysPerTag
		if c.index != nil {
			c.index.limit = limit
		} else {
			c.local.tags = &tagIndex{limit: limit}
		}
	}
	o.toolResults = c
}

func (o *Orchestrator) ToolResultsEnabled() bool { return o != nil && o.toolResults != nil }

func (o *Orchestrator) toolResultKey(tenant string, request ToolResultRequest, policies ...Policy) (string, tagSet, error) {
	name := strings.TrimSpace(request.Name)
	if name == "" || len(name) > 256 || tenant == "" {
		return "", tagSet{}, ErrToolResultRequest
	}
	declaration := map[string]json.RawMessage{"annotations": request.Annotations, "x-read-only": request.ReadOnly}
	policy := o.policy
	if len(policies) != 0 {
		policy = policies[0]
	}
	if !policy.allowsReadOnlyTool(name, declaration) {
		return "", tagSet{}, ErrToolResultDenied
	}
	if !ToolJSONUnambiguous(request.Arguments) {
		return "", tagSet{}, ErrToolResultRequest
	}
	arguments, err := canonicalJSON(request.Arguments)
	if err != nil {
		return "", tagSet{}, ErrToolResultRequest
	}
	var tags tagSet
	if len(request.Tags) > 0 {
		if !o.TagsEnabled() {
			return "", tagSet{}, ErrToolResultRequest
		}
		names, err := o.NormalizeTags(request.Tags)
		if err != nil {
			return "", tagSet{}, ErrToolResultRequest
		}
		tags = tagSet{Scope: semanticScope(tenant), Names: names}
	}
	identity, _ := json.Marshal([2]string{tenant, name})
	h := sha256.New()
	_, _ = h.Write(identity)
	_, _ = h.Write(arguments)
	return hex.EncodeToString(h.Sum(nil)), tags, nil
}

// LookupToolResult reads the independent tenant-scoped cache. Tags are bound
// at store time and are not a required part of the lookup request.
func (o *Orchestrator) LookupToolResult(ctx context.Context, tenant string, request ToolResultRequest, policies ...Policy) (json.RawMessage, error) {
	key, _, err := o.toolResultKey(tenant, request, policies...)
	if err != nil {
		return nil, err
	}
	c := o.toolResults
	if c.local != nil {
		if entry, ok := c.local.Get(key); ok {
			return json.RawMessage(entry.Value), nil
		}
		return nil, nil
	}
	raw, err := c.index.client.Get(ctx, c.index.prefix+key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err == nil && !json.Valid(raw) {
		return nil, errors.New("invalid stored tool result")
	}
	return raw, err
}

func (o *Orchestrator) StoreToolResult(ctx context.Context, tenant string, request ToolResultRequest, policies ...Policy) error {
	key, tags, err := o.toolResultKey(tenant, request, policies...)
	if err != nil {
		return err
	}
	if o.readOnly {
		return ErrToolResultReadOnly
	}
	if !ToolJSONUnambiguous(request.Result) {
		return ErrToolResultRequest
	}
	c := o.toolResults
	binding := &tagBinding{tagSet: tags}
	if c.local != nil {
		if o.TagsEnabled() {
			o.tags.gate.Lock()
			defer o.tags.gate.Unlock()
		}
		return c.local.Set(key, &Entry{Value: request.Result, StoredAt: time.Now(), tags: binding})
	}
	if len(tags.Names) > 0 {
		versions, err := c.index.snapshot(ctx, tags)
		if err != nil {
			return err
		}
		binding.versions[c.index.slot] = versions
	}
	valueKey := c.index.prefix + key
	keys := c.index.keys(tags, valueKey, c.index.quota)
	args := c.index.argsWithVersions([]any{
		[]byte(request.Result), max(int64(1), c.ttl.Milliseconds()), c.capacity, c.index.limit, key, c.index.prefix,
	}, binding)
	return tagWriteResult(putToolResult.Run(ctx, c.index.client, keys, args...).Int())
}

func (c *toolResultCache) invalidate(ctx context.Context, tags tagSet) (int, error) {
	if c.local != nil {
		return c.local.deleteTags(tags), nil
	}
	return c.index.invalidate(ctx, tags, newTagVersion())
}

// Replacing an entry removes its old tag memberships in the same operation
// as the write. The quota orders live entries by expiry, with a stable key tie-break.
var putToolResult = redis.NewScript(redisTagWriteHelpers + `
	local key, quota = KEYS[1], KEYS[2]
	local ttl, capacity = tonumber(ARGV[2]), tonumber(ARGV[3])
	local metadata = key .. ':memberships'
	local admitted = tagCanWrite(3, 7, key, tonumber(ARGV[4]))
	if admitted ~= 1 then return admitted end
	local clock = redis.call('TIME')
	local now = clock[1] * 1000 + clock[2] / 1000
	redis.call('ZREMRANGEBYSCORE', quota, '-inf', now)
	local function removeMemberships(entry)
		local meta = entry .. ':memberships'
		for _, set in ipairs(redis.call('SMEMBERS', meta)) do
			redis.call('SREM', set, entry)
		end
		redis.call('DEL', meta)
	end
	removeMemberships(key)
	redis.call('ZREM', quota, ARGV[5])
	for i = 1, redis.call('ZCARD', quota) - capacity + 1 do
		local oldest = redis.call('ZPOPMIN', quota)[1]
		local entry = ARGV[6] .. oldest
		removeMemberships(entry)
		redis.call('DEL', entry)
	end
	redis.call('SET', key, ARGV[1], 'PX', ttl)
	tagRemember(3, key, ttl)
	for i = 4, #KEYS, 2 do redis.call('SADD', metadata, KEYS[i]) end
	redis.call('PEXPIRE', metadata, ttl)
	redis.call('ZADD', quota, now + ttl, ARGV[5])
	if redis.call('PTTL', quota) < ttl then redis.call('PEXPIRE', quota, ttl) end
	return 1
`)
