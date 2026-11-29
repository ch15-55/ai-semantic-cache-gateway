package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Each backing store owns its generations and its inverted index. Including
// both in the request fence also covers deployments with separate Redis DBs.
type redisTagIndex struct {
	client    *redis.Client
	namespace string
	prefix    string
	quota     string
	slot      int
	limit     int
}

func (r *redisTagIndex) keyScope(tenantScope string) string {
	return semanticScope(r.namespace + "\x00" + tenantScope)
}

func (r *redisTagIndex) keys(tags tagSet, keys ...string) []string {
	scope := r.keyScope(tags.Scope)
	for _, name := range tags.Names {
		suffix := scope + ":" + name
		keys = append(keys, "rc:tag-gen:"+suffix, "rc:tag:"+suffix)
	}
	return keys
}

var readTagVersions = redis.NewScript(`
	local result = {}
	for i, key in ipairs(KEYS) do
		local token = redis.call('GET', key)
		if not token then
			token = ARGV[1]
			redis.call('SET', key, token, 'PX', ARGV[2])
		else
			redis.call('PEXPIRE', key, ARGV[2])
		end
		result[i] = token
	end
	return result
`)

func (r *redisTagIndex) generationKeys(tags tagSet) []string {
	scope := r.keyScope(tags.Scope)
	keys := make([]string, 0, len(tags.Names))
	for _, name := range tags.Names {
		keys = append(keys, "rc:tag-gen:"+scope+":"+name)
	}
	return keys
}

func (r *redisTagIndex) snapshot(ctx context.Context, tags tagSet) ([]string, error) {
	return readTagVersions.Run(ctx, r.client, r.generationKeys(tags), newTagVersion(), tagVersionTTL.Milliseconds()).StringSlice()
}

func (r *redisTagIndex) current(ctx context.Context, b *tagBinding) bool {
	got, err := r.client.MGet(ctx, r.generationKeys(b.tagSet)...).Result()
	if err != nil || len(got) != len(b.Names) {
		return false
	}
	for i, version := range got {
		if version != b.versions[r.slot][i] {
			return false
		}
	}
	return true
}

// All write scripts verify every generation and reserve every membership
// before writing a value. Index TTL follows the longest associated entry.
const redisTagWriteHelpers = `
	local function tagCanWrite(firstKey, firstVersion, entryKey, limit)
		for i = firstKey, #KEYS, 2 do
			if redis.call('GET', KEYS[i]) ~= ARGV[firstVersion + (i-firstKey)/2] then
				return -1
			end
		end
		for i = firstKey+1, #KEYS, 2 do
			local set = KEYS[i]
			if redis.call('SISMEMBER', set, entryKey) == 0 and redis.call('SCARD', set) >= limit then
				for _, member in ipairs(redis.call('SMEMBERS', set)) do
					if redis.call('EXISTS', member) == 0 then redis.call('SREM', set, member) end
				end
				if redis.call('SCARD', set) >= limit then return -2 end
			end
		end
		return 1
	end
	local function tagRemember(firstKey, entryKey, ttl)
		for i = firstKey+1, #KEYS, 2 do
			local set = KEYS[i]
			redis.call('SADD', set, entryKey)
			if redis.call('PTTL', set) < ttl then redis.call('PEXPIRE', set, ttl) end
		end
	end
`

var putTaggedExact = redis.NewScript(redisTagWriteHelpers + `
	local ttl = tonumber(ARGV[2])
	local admitted = tagCanWrite(2, 4, KEYS[1], tonumber(ARGV[3]))
	if admitted ~= 1 then return admitted end
	redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl)
	tagRemember(2, KEYS[1], ttl)
	return 1
`)

var renewTaggedExact = redis.NewScript(redisTagWriteHelpers + `
	local ttl = tonumber(ARGV[1])
	local value = redis.call('GET', KEYS[1])
	if not value then return false end
	if tagCanWrite(2, 3, KEYS[1], tonumber(ARGV[2])) ~= 1 then return false end
	redis.call('PEXPIRE', KEYS[1], ttl)
	tagRemember(2, KEYS[1], ttl)
	return value
`)

var invalidateRedisTags = redis.NewScript(`
	local receipt = redis.call('GET', KEYS[1])
	if receipt then return tonumber(receipt) end
	local count = 0
	local prefix = ARGV[3]
	local semantic = ARGV[4] == '1'
	for i = 3, #KEYS, 2 do
		redis.call('SET', KEYS[i], ARGV[1], 'PX', ARGV[2])
	end
	for i = 4, #KEYS, 2 do
		local batch, ids = {}, {}
		local function flush()
			if #batch == 0 then return end
			count = count + redis.call('DEL', unpack(batch))
			if semantic then redis.call('ZREM', KEYS[2], unpack(ids)) end
			batch, ids = {}, {}
		end
		for _, key in ipairs(redis.call('SMEMBERS', KEYS[i])) do
			if string.sub(key, 1, #prefix) == prefix then
				batch[#batch+1] = key
				if semantic then ids[#ids+1] = string.sub(key, #prefix+1) end
				if #batch == 256 then flush() end
			end
		end
		flush()
		redis.call('DEL', KEYS[i])
	end
	redis.call('SET', KEYS[1], count, 'PX', 60000)
	return count
`)

func (r *redisTagIndex) invalidate(ctx context.Context, tags tagSet, token string) (int, error) {
	quota := r.quota
	semantic := 1
	if quota == "" {
		quota, semantic = r.prefix, 0
	}
	return invalidateRedisTags.Run(ctx, r.client, r.keys(tags, "rc:tag-receipt:"+token, quota),
		token, tagVersionTTL.Milliseconds(), r.prefix, semantic).Int()
}

func tagWriteResult(n int, err error) error {
	if err != nil {
		return err
	}
	switch n {
	case -1:
		return errTagStale
	case -2:
		return errTagCapacity
	default:
		return nil
	}
}

func (r *redisTagIndex) argsWithVersions(args []any, b *tagBinding) []any {
	for _, version := range b.versions[r.slot] {
		args = append(args, version)
	}
	return args
}

func (r *redisTagIndex) setExact(ctx context.Context, key string, ttl time.Duration, raw []byte, b *tagBinding) error {
	args := r.argsWithVersions([]any{raw, max(int64(1), ttl.Milliseconds()), r.limit}, b)
	return tagWriteResult(putTaggedExact.Run(ctx, r.client, r.keys(b.tagSet, key), args...).Int())
}

func (r *redisTagIndex) renewExact(ctx context.Context, key string, ttl time.Duration, b *tagBinding) ([]byte, error) {
	args := r.argsWithVersions([]any{ttl.Milliseconds(), r.limit}, b)
	raw, err := renewTaggedExact.Run(ctx, r.client, r.keys(b.tagSet, key), args...).Text()
	return []byte(raw), err
}
