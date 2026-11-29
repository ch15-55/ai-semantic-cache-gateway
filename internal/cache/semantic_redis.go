package cache

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"

	"maas-smart-gateway/internal/cache/bilingual"
)

var semanticRedisCollection = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var semanticRedisTag = regexp.MustCompile(`^[0-9a-f]{32}$`)

type redisSemanticStore struct {
	client               *redis.Client
	index, prefix, quota string
	maxEntries, ef       int
	sparseLimit          int
	lexicon              *bilingual.Lexicon
	searchTimeout        time.Duration
	readOnly             bool
	multilingual         bool
	minLength, maxLength float64
	lengthIndexed        atomic.Bool
	tags                 *redisTagIndex
}

func newRedisSemanticStore(opts SemanticOptions) (*redisSemanticStore, error) {
	v := opts.VectorStore
	if opts.vectorEpoch == 0 || !semanticRedisCollection.MatchString(v.Collection) || opts.Eviction.Enabled {
		return nil, errors.New("invalid Redis Stack semantic namespace or eviction mode")
	}
	conf := &redis.Options{Addr: v.Address}
	if strings.Contains(v.Address, "://") {
		var err error
		conf, err = redis.ParseURL(v.Address)
		if err != nil {
			return nil, errors.New("invalid Redis Stack address")
		}
	}
	if v.APIKey != "" {
		conf.Password = v.APIKey
	}
	conf.Protocol = 2
	conf.MaxRetries = -1
	conf.ContextTimeoutEnabled = true
	prefix := fmt.Sprintf("routecache:sem-v%d:%s:", opts.vectorEpoch, v.Collection)
	sparseLimit := semanticRedisSparseLimit(opts)
	lexicon := opts.retrieval().Lexicon
	if sparseLimit > 0 {
		// Version the hash prefix as well as the index and expiry quota.
		// A rolling deployment stays isolated from dense-only profiles.
		prefix += "hybrid2:" + lexicon.Fingerprint() + ":"
	}
	ef := v.HNSWEF
	if ef == 0 {
		ef = 40
	}
	timeout := v.SearchTimeout
	if timeout <= 0 {
		timeout = opts.QueryBudget / 3
	}
	return &redisSemanticStore{
		client: redis.NewClient(conf), index: prefix + "idx", prefix: prefix + "doc:", quota: prefix + "expiry",
		maxEntries: opts.MaxEntries, ef: ef, sparseLimit: sparseLimit, lexicon: lexicon, searchTimeout: timeout, readOnly: opts.vectorReadOnly,
		minLength: opts.MinLengthRatio, maxLength: opts.MaxLengthRatio, multilingual: opts.retrieval().Multilingual,
	}, nil
}

// A single server-side operation enforces the shared entry cap and the TTL.
const putSemanticRedisBody = `
	local ts = redis.call('TIME')
	local now = ts[1]*1000 + math.floor(ts[2]/1000)
	redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
	if not redis.call('ZSCORE', KEYS[1], ARGV[1]) and redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then
		local old = redis.call('ZPOPMIN', KEYS[1], 1)
		if old[1] and string.match(old[1], '^[0-9a-f]+$') then redis.call('UNLINK', ARGV[4]..old[1]) end
	end
	redis.call('HSET', KEYS[2], unpack(ARGV, fieldStart))
	redis.call('PEXPIRE', KEYS[2], ARGV[2])
	redis.call('ZADD', KEYS[1], now+tonumber(ARGV[2]), ARGV[1])
`

var putSemanticRedis = redis.NewScript("local fieldStart = 5\n" + putSemanticRedisBody + "\nreturn 1")

var putTaggedSemanticRedis = redis.NewScript(redisTagWriteHelpers + `
	local admitted = tagCanWrite(3, 6, KEYS[2], tonumber(ARGV[5]))
	if admitted ~= 1 then return admitted end
	local fieldStart = 6 + (#KEYS-2)/2
` + putSemanticRedisBody + `
	tagRemember(3, KEYS[2], tonumber(ARGV[2]))
	return 1
`)

func redisSemanticVector(vector []float64) ([]byte, error) {
	if len(vector) == 0 || len(vector) > 65536 {
		return nil, errors.New("invalid semantic vector dimension")
	}
	b := make([]byte, 0, 4*len(vector))
	for _, v := range vector {
		if math.IsNaN(v) || math.Abs(v) > math.MaxFloat32 {
			return nil, errors.New("non-finite semantic vector component")
		}
		b = binary.LittleEndian.AppendUint32(b, math.Float32bits(float32(v)))
	}
	return b, nil
}

var redisScopeFields = [...]string{
	"tenant_scope", "model_scope", "revision_scope", "knowledge_scope", "constraint_scope", "extra_scope", "prompt_scope",
}

func redisSemanticScopes(e semanticEntry) [7]string {
	return [7]string{e.TenantScope, e.ModelScope, e.RevisionScope, e.KnowledgeScope, e.ConstraintScope, e.ExtraScope, e.PromptScope}
}

func (s *redisSemanticStore) Probe(ctx context.Context, vector []float64) error {
	config, err := s.client.Do(ctx, "FT.CONFIG", "GET", "ON_TIMEOUT").Slice()
	if err != nil || !redisSearchFailsOnTimeout(config) {
		return errors.New("Redis Stack must use ON_TIMEOUT FAIL")
	}
	if !s.readOnly {
		args := []any{"FT.CREATE", s.index, "ON", "HASH", "PREFIX", 1, s.prefix, "SCHEMA", "idtag", "TAG", "q_len", "NUMERIC"}
		for _, field := range redisScopeFields {
			args = append(args, field, "TAG")
		}
		if s.tags != nil {
			args = append(args, "cache_tags", "TAG", "CASESENSITIVE")
		}
		if s.sparseLimit > 0 {
			args = append(args, redisSemanticLexicalField, "TEXT", "NOSTEM")
		}
		args = append(args, "vector", "VECTOR", "HNSW", 12, "TYPE", "FLOAT32", "DIM", len(vector),
			"DISTANCE_METRIC", "COSINE", "M", 16, "EF_CONSTRUCTION", 200, "EF_RUNTIME", s.ef)
		err := s.client.Do(ctx, args...).Err()
		switch {
		case err == nil:
			s.lengthIndexed.Store(true)
		case !strings.EqualFold(err.Error(), "Index already exists"):
			return err
		case s.minLength != 0 || s.maxLength != 0:
			if err := s.addLengthSchema(ctx); err != nil {
				return err
			}
			s.lengthIndexed.Store(true)
		}
		if err != nil && s.tags != nil {
			if err := s.client.Do(ctx, "FT.ALTER", s.index, "SCHEMA", "ADD", "cache_tags", "TAG", "CASESENSITIVE").Err(); err != nil &&
				!strings.EqualFold(err.Error(), "Duplicate field in schema - cache_tags") {
				return err
			}
		}
	} else if s.minLength != 0 || s.maxLength != 0 {
		reply, err := s.client.Do(ctx, "FT.INFO", s.index).Slice()
		if err != nil {
			return err
		}
		s.lengthIndexed.Store(redisSemanticLengthSchema(reply))
	}
	if s.sparseLimit > 0 {
		info, err := s.client.Do(ctx, "FT.INFO", s.index).Slice()
		if err != nil || !redisSemanticSchemaField(info, redisSemanticLexicalField, "TEXT") {
			return errors.New("Redis Stack hybrid index is missing its lexical schema")
		}
	}
	filter := "*"
	if s.lengthIndexed.Load() {
		filter = "(@q_len:[0 +inf] | -@q_len:[-inf +inf])"
	}
	_, err = s.search(ctx, filter, vector, 1)
	return err
}

func (s *redisSemanticStore) addLengthSchema(ctx context.Context) error {
	err := s.client.Do(ctx, "FT.ALTER", s.index, "SCHEMA", "ADD", "q_len", "NUMERIC").Err()
	if err == nil || strings.EqualFold(err.Error(), "Duplicate field in schema - q_len") {
		return nil
	}
	return err
}

func redisSemanticLengthSchema(info []any) bool {
	return redisSemanticSchemaField(info, "q_len", "NUMERIC")
}

func redisSemanticSchemaField(info []any, field, fieldType string) bool {
	for i := 0; i+1 < len(info); i += 2 {
		if info[i] != "attributes" {
			continue
		}
		attributes, _ := info[i+1].([]any)
		for _, raw := range attributes {
			values, _ := raw.([]any)
			var name, kind string
			for j, item := range values {
				switch item {
				case "attribute":
					if j+1 < len(values) {
						name, _ = values[j+1].(string)
					}
				case "type":
					if j+1 < len(values) {
						kind, _ = values[j+1].(string)
					}
				}
			}
			if name == field && kind == fieldType {
				return true
			}
		}
		break
	}
	return false
}

func redisSearchFailsOnTimeout(config []any) bool {
	if len(config) != 1 {
		return false
	}
	values, ok := config[0].([]any)
	if !ok || len(values) != 2 {
		return false
	}
	name, _ := values[0].(string)
	value, _ := values[1].(string)
	return strings.EqualFold(name, "ON_TIMEOUT") && strings.EqualFold(value, "FAIL")
}

func (s *redisSemanticStore) Put(ctx context.Context, e semanticEntry) error {
	return s.put(ctx, e, nil)
}

func (s *redisSemanticStore) put(ctx context.Context, e semanticEntry, binding *tagBinding) error {
	id := strings.ReplaceAll(e.ID, "-", "")
	if s.readOnly || !semanticRedisTag.MatchString(id) {
		return errors.New("semantic record cannot be stored in Redis Stack")
	}
	ttl := time.Until(e.ExpiresAt).Milliseconds()
	if ttl <= 0 {
		return nil
	}
	vector, err := redisSemanticVector(e.Vector)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(semanticPayload(e))
	if err != nil {
		return err
	}
	args := []any{id, ttl, s.maxEntries, s.prefix}
	key := s.prefix + id
	keys := []string{s.quota, key}
	script := putSemanticRedis
	if binding != nil {
		script = putTaggedSemanticRedis
		args = s.tags.argsWithVersions(append(args, s.tags.limit), binding)
		keys = s.tags.keys(binding.tagSet, keys...)
		args = append(args, "cache_tags", strings.Join(e.tagRefs.Names, ","))
	}
	args = append(args, "idtag", id, "q_len", utf8.RuneCountInString(e.Question), "vector", vector, "payload", payload)
	for i, scope := range redisSemanticScopes(e) {
		if !semanticRedisTag.MatchString(scope) {
			return errors.New("invalid semantic cache scope")
		}
		args = append(args, redisScopeFields[i], scope)
	}
	if s.sparseLimit > 0 {
		args = append(args, redisSemanticLexicalField, strings.Join(semanticSparseTerms(e, s.lexicon), " "))
	}
	finish := semanticObserveRPC(ctx)
	defer finish()
	semanticRecordRPC(ctx, semanticRPCPut)
	return tagWriteResult(script.Run(ctx, s.client, keys, args...).Int())
}

func redisSemanticFenceFilter(q semanticEntry) ([]string, error) {
	filter := make([]string, 0, len(redisScopeFields))
	for i, scope := range redisSemanticScopes(q) {
		if !semanticRedisTag.MatchString(scope) {
			return nil, errors.New("invalid semantic query scope")
		}
		filter = append(filter, "@"+redisScopeFields[i]+":{"+scope+"}")
	}
	return filter, nil
}

func (s *semanticCache) planSemanticLookup(ctx context.Context, q semanticEntry) stage1Plan {
	if !s.opts.Stage1.FenceOnly || !s.opts.Stage1.stage1Enabled() {
		return s.index.plan(q, s.opts.Reranker.Equivalence)
	}
	started := time.Now()
	store, ok := s.store.(*redisSemanticStore)
	if ok && store.fenceAbsent(ctx, q, s.opts.Stage1.LocalBudget) {
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: "no_fence_entries",
			ReasonCode: semanticReasonNoFenceEntries, Elapsed: time.Since(started)}
	}
	return stage1Plan{Verdict: stage1Escalate, Reason: "fence_unproven", Elapsed: time.Since(started)}
}

// Query the same index and exact fences that KNN uses, without needing a
// vector. A local metadata snapshot can miss writes from another gateway.
func (s *redisSemanticStore) fenceAbsent(ctx context.Context, q semanticEntry, budget time.Duration) bool {
	filter, err := redisSemanticFenceFilter(q)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if ctx.Err() != nil {
		return false
	}
	// Probe requires ON_TIMEOUT FAIL, so a server-side timeout cannot pass
	// as an empty result. Count-only replies contain just the total.
	semanticRecordRPC(ctx, semanticRPCOther)
	reply, err := s.client.Do(ctx, "FT.SEARCH", s.index, strings.Join(filter, " "),
		"LIMIT", 0, 0, "TIMEOUT", max(1, budget.Milliseconds()), "DIALECT", 2).Slice()
	if err != nil || ctx.Err() != nil || len(reply) != 1 {
		return false
	}
	count, ok := reply[0].(int64)
	return ok && count == 0
}

func (s *redisSemanticStore) Search(ctx context.Context, q semanticEntry, vector []float64, limit int) (semanticSearchOutcome, error) {
	return s.SearchWithin(ctx, q, vector, limit, nil)
}

func (s *redisSemanticStore) SearchWithin(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	filter, err := redisSemanticFenceFilter(q)
	if err != nil {
		return semanticSearchOutcome{}, err
	}
	if len(ids) > 0 {
		tags := make([]string, 0, len(ids))
		for _, id := range ids {
			id = strings.ReplaceAll(id, "-", "")
			if semanticRedisTag.MatchString(id) {
				tags = append(tags, id)
			}
		}
		if len(tags) == 0 {
			return semanticSearchOutcome{}, nil
		}
		filter = append(filter, "@idtag:{"+strings.Join(tags, "|")+"}")
	}
	// Legacy q_len stores raw rune counts. Translated candidates are checked
	// after retrieval using the same pairwise length rule as in-memory candidates.
	if !s.multilingual && s.lengthIndexed.Load() && (s.minLength != 0 || s.maxLength != 0) {
		length := utf8.RuneCountInString(q.Question)
		if length == 0 {
			return semanticSearchOutcome{}, nil
		}
		minimum, maximum := "-inf", "+inf"
		if s.minLength != 0 {
			minimum = strconv.FormatFloat(math.Ceil(math.Nextafter(float64(length)*s.minLength, math.Inf(-1))), 'f', 0, 64)
		}
		upper := math.Nextafter(float64(length)*s.maxLength, math.Inf(1))
		if s.maxLength > 0 && !math.IsInf(upper, 1) {
			maximum = strconv.FormatFloat(math.Floor(upper), 'f', 0, 64)
		}
		// Legacy hashes may lack q_len during a rolling upgrade. The check
		// below applies to their decoded question as well.
		filter = append(filter, "(@q_len:["+minimum+" "+maximum+"] | -@q_len:[-inf +inf])")
	}
	query := strings.Join(filter, " ")
	if s.sparseLimit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.searchTimeout)
		defer cancel()
	}
	hits, err := s.search(ctx, query, vector, limit)
	if err != nil {
		return semanticSearchOutcome{}, err
	}
	out := semanticSearchOutcome{IndependentSparse: s.sparseLimit > 0}
	var lexical []semanticEntry
	if out.IndependentSparse {
		lexical, err = s.searchSparse(ctx, query, q, vector)
		if err != nil {
			return semanticSearchOutcome{}, err
		}
	}
	now := time.Now()
	retain := func(rows []semanticEntry) []semanticEntry {
		valid := rows[:0]
		for _, e := range rows {
			if !sameSemanticFence(q, e) {
				out.FenceRejected++
			} else if !e.ExpiresAt.After(now) {
				out.ExpiredRejected++
			} else if semanticLengthAllowedForMode(q.Question, e.Question, s.minLength, s.maxLength, s.multilingual) {
				valid = append(valid, e)
			}
		}
		return valid
	}
	out.Items, out.SparseItems = retain(hits), retain(lexical)
	return out, nil
}

func (s *redisSemanticStore) search(ctx context.Context, filter string, vector []float64, limit int) ([]semanticEntry, error) {
	blob, err := redisSemanticVector(vector)
	if err != nil || limit <= 0 {
		return nil, err
	}
	// Set a separate deadline. A Redis stall can then vote before the
	// caller's overall query budget expires.
	ctx, cancel := context.WithTimeout(ctx, s.searchTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline)
	query := fmt.Sprintf("(%s)=>[KNN %d @vector $v AS distance]", filter, limit)
	finish := semanticObserveRPC(ctx)
	defer finish()
	semanticRecordRPC(ctx, semanticRPCSearch)
	reply, err := s.client.Do(ctx, "FT.SEARCH", s.index, query, "PARAMS", 2, "v", blob,
		"SORTBY", "distance", "ASC", "RETURN", 2, "distance", "payload", "LIMIT", 0, limit,
		"TIMEOUT", max(1, budget.Milliseconds()), "DIALECT", 2).Slice()
	if redis.HasErrorPrefix(err, "Timeout limit was reached") {
		return nil, context.DeadlineExceeded
	}
	if err != nil {
		return nil, err
	}
	var out []semanticEntry
	for i := 1; i+1 < len(reply); i += 2 {
		key, _ := reply[i].(string)
		fields, _ := reply[i+1].([]any)
		var payload, distance string
		for j := 0; j+1 < len(fields); j += 2 {
			switch fields[j] {
			case "payload":
				payload, _ = fields[j+1].(string)
			case "distance":
				distance, _ = fields[j+1].(string)
			}
		}
		d, err := strconv.ParseFloat(distance, 64)
		const cosineRoundoff = 1e-6
		if p, ok := s.decode(key, payload); ok && err == nil && d >= -cosineRoundoff && d <= 2+cosineRoundoff {
			p.DenseScore = 1 - max(0, min(2, d))
			out = append(out, p)
		}
	}
	return out, nil
}

func (s *redisSemanticStore) decode(key, payload string) (semanticEntry, bool) {
	id, found := strings.CutPrefix(key, s.prefix)
	if !found || !semanticRedisTag.MatchString(id) {
		return semanticEntry{}, false
	}
	var fields map[string]any
	if json.Unmarshal([]byte(payload), &fields) != nil {
		return semanticEntry{}, false
	}
	e, ok := qdrantEntry(fields)
	if raw, _ := fields["cache_tags"].([]any); len(raw) > 0 {
		e.tagRefs.Scope = e.TenantScope
		for _, item := range raw {
			if name, good := item.(string); good {
				e.tagRefs.Names = append(e.tagRefs.Names, name)
			}
		}
	}
	e.ID = id[:8] + "-" + id[8:12] + "-" + id[12:16] + "-" + id[16:20] + "-" + id[20:]
	return e, ok
}

func (s *redisSemanticStore) Load(ctx context.Context, limit int) ([]semanticEntry, error) {
	var out []semanticEntry
	for offset := 0; offset < limit; offset += 128 {
		semanticRecordRPC(ctx, semanticRPCScroll)
		ids, err := s.client.ZRevRange(ctx, s.quota, int64(offset), int64(min(offset+128, limit)-1)).Result()
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		reads := make([]*redis.StringCmd, len(ids))
		semanticRecordRPC(ctx, semanticRPCScroll)
		_, err = s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			for i, id := range ids {
				reads[i] = pipe.HGet(ctx, s.prefix+id, "payload")
			}
			return nil
		})
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		for i, result := range reads {
			if p, ok := s.decode(s.prefix+ids[i], result.Val()); ok && p.ExpiresAt.After(time.Now()) {
				out = append(out, p)
			}
		}
	}
	return out, nil
}

func (s *redisSemanticStore) PurgeExpired(time.Time) int { return 0 }

func (s *redisSemanticStore) Reset() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Keep the shared HNSW index. Remove only records owned by this epoch.
	redis.NewScript(`
		local ids = redis.call('ZRANGE', KEYS[1], 0, -1)
		for _,id in ipairs(ids) do
			if string.match(id, '^[0-9a-f]+$') then redis.call('UNLINK',ARGV[1]..id) end
		end
		return redis.call('DEL', KEYS[1])
	`).Run(ctx, s.client, []string{s.quota}, s.prefix)
}
