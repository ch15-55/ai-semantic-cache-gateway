package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultRedisKeyPrefix 是 L2 键的公共前缀。
//
// 加前缀的原因：生产上 Redis 常常与其它业务共用一个实例，
// 没有命名空间时一段 `KEYS *` 或一次 FLUSHDB 就是事故。
// 前缀也让"清空本网关的缓存"能精确执行，而不影响邻居。
const DefaultRedisKeyPrefix = "routecache:l2:"

// redisStore 是 L2 的 Redis 实现，提供**真正的跨进程/跨副本共享**。
//
// 与 memoryStore 的区别不只是"存到别处"：
//
//	memoryStore  单副本内的"更大更久"的缓存；多副本时各存各的，
//	             缓存命中率随副本数下降（N 个副本命中率掉到 1/N 量级）
//	redisStore   所有副本共享同一份数据，命中率与副本数无关；
//	             也正因如此，它才是"多级缓存"里 L2 应有的形态
//
// 关键设计取舍：
//
//  1. **过期交给 Redis 自己管**（SET ... PX）。不自己判断过期时间，
//     避免"客户端时钟与 Redis 时钟不一致"导致的提前命中/提前失效。
//  2. **容量交给 Redis 的淘汰策略**。本实现不维护客户端侧容量上限，
//     因为多副本各自计数必然不一致，客户端计数只会给出错误结论。
//     容量请通过 `maxmemory` + `maxmemory-policy allkeys-lru` 配置。
//  3. **统计分两类**：命中/未命中是本地进程计数（无法跨副本合并，
//     也不应合并——每个副本关心的是自己看到的命中情况）；
//     条目数来自 Redis 的 DBSIZE，带 5 秒缓存，避免每次查询都打一次 RTT。
//  4. **失败不致命**：Redis 抖动时 Get 返回未命中、Set 记录错误计数，
//     请求继续走后端而不是直接失败。缓存是加速手段，不是依赖项。
type redisStore struct {
	client     *redis.Client
	prefix     string
	ttl        time.Duration
	slidingTTL bool
	compress   bool
	tags       *redisTagIndex

	// 本地统计
	hits    atomic.Int64
	misses  atomic.Int64
	errs    atomic.Int64
	sets    atomic.Int64
	deletes atomic.Int64

	// 条目数缓存：DBSIZE 是 O(1) 但仍是一次 RTT，
	// 而 Stats() 会被指标采集器每 5 秒调用一次，没必要每次都打。
	entriesMu     sync.Mutex
	entriesCache  int
	entriesExpiry time.Time
}

// RedisStoreOptions 描述 Redis 连接参数。
type RedisStoreOptions struct {
	Addr     string
	Password string
	DB       int
	// KeyPrefix 是所有键的公共前缀；为空时使用 DefaultRedisKeyPrefix。
	KeyPrefix  string
	SlidingTTL bool
	Compress   bool
	// TTL 是条目默认生存时间。
	TTL time.Duration
	// DialTimeout / ReadTimeout 控制单次操作的上限。
	//
	// 必须有超时：Redis 卡住时不能把网关的请求一起拖死。
	// 取 500ms 量级——缓存查询位于请求关键路径上，
	// 慢一点的缓存还不如没有缓存（后端推理是几百毫秒，缓存查询不能占到这个量级）。
	DialTimeout           time.Duration
	ReadTimeout           time.Duration
	ContextTimeoutEnabled bool
	// PoolSize / MinIdleConns 控制连接池规模。
	//
	// 0 表示未配置，取下面的兜底默认值（64 / 2）。
	PoolSize     int
	MinIdleConns int
}

// NewRedisStore 创建 Redis L2 并做一次连通性检查。
//
// 为什么启动时必须 PING：
//
//	配置里显式写了 `driver: redis`，就是明确的意图声明。
//	若连不上却静默退化成单机缓存，多副本部署时"缓存共享"这个前提
//	会在无人察觉的情况下失效——两个副本各存各的，命中率腰斩，
//	而所有指标看起来都正常。这类"配置生效但语义悄悄降级"的问题
//	比启动失败难查得多，因此这里选择**快速失败并给出可操作的提示**。
func NewRedisStore(opts RedisStoreOptions) (Store, error) {
	if strings.TrimSpace(opts.Addr) == "" {
		return nil, errors.New("cache.l2.driver=redis 需要配置 cache.l2.redis_addr")
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = DefaultRedisKeyPrefix
	}
	dialTimeout, readTimeout, ttl, poolSize, minIdleConns := resolveRedisOptions(opts)

	client := redis.NewClient(&redis.Options{
		Addr:                  opts.Addr,
		Password:              opts.Password,
		DB:                    opts.DB,
		DialTimeout:           dialTimeout,
		ReadTimeout:           readTimeout,
		WriteTimeout:          readTimeout,
		ContextTimeoutEnabled: opts.ContextTimeoutEnabled,
		// 连接池：与网关自身的并发量匹配即可，开太大只是浪费 Redis 的 fd。
		PoolSize:     poolSize,
		MinIdleConns: minIdleConns,
	})

	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout+2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf(
			"无法连接 Redis（addr=%s）: %w。请确认 Redis 已启动且地址正确；"+
				"若只做单机演示，可把 cache.l2.driver 改为 memory",
			opts.Addr, err)
	}

	return &redisStore{client: client, prefix: prefix, ttl: ttl, slidingTTL: opts.SlidingTTL, compress: opts.Compress}, nil
}

// Redis 连接池规模的兜底默认值。
//
// 与网关自身的并发量匹配即可，开太大只是浪费 Redis 的 fd。
const (
	DefaultRedisPoolSize     = 64
	DefaultRedisMinIdleConns = 2
)

// resolveRedisOptions 把「未配置」（零值或负值）换算成兜底默认值。
//
// 单独成函数是为了能离线验证兜底口径：NewRedisStore 启动时要 PING，
// 没有真实 Redis 的机器上没法验证「不写新键时到底取到什么值」。
func resolveRedisOptions(opts RedisStoreOptions) (dialTimeout, readTimeout, ttl time.Duration, poolSize, minIdleConns int) {
	dialTimeout = opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 2 * time.Second
	}
	readTimeout = opts.ReadTimeout
	if readTimeout <= 0 {
		// 500ms：缓存查询在请求关键路径上，必须比后端推理快一个数量级。
		readTimeout = 500 * time.Millisecond
	}
	ttl = opts.TTL
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	poolSize = opts.PoolSize
	if poolSize <= 0 {
		poolSize = DefaultRedisPoolSize
	}
	minIdleConns = opts.MinIdleConns
	if minIdleConns <= 0 {
		minIdleConns = DefaultRedisMinIdleConns
	}
	return
}

// Name 返回层名。
func (s *redisStore) Name() string { return "L2" }

// redisKey 给业务键加上命名空间前缀。
func (s *redisStore) redisKey(key string) string { return s.prefix + key }

var redisGlobEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`)

func (s *redisStore) namespacePattern() string { return redisGlobEscaper.Replace(s.prefix) + "*" }

// KeyPrefix is a literal namespace, never a Redis glob supplied by a caller.
// Keep the prefix guard even after escaping so a scan cannot delete neighbors.
func (s *redisStore) namespaceKeys(keys []string) []string {
	owned := keys[:0]
	for _, key := range keys {
		if strings.HasPrefix(key, s.prefix) {
			owned = append(owned, key)
		}
	}
	return owned
}

// storedEntry 是落盘的条目形态。
//
// 直接存 Entry 的 JSON 会带上 Go 的 time.Time 结构（冗长），
// 而且 Hits 这类"本地统计"字段不该跨副本共享（另一个副本的命中次数
// 与本副本的命中率无关）。因此定义独立的线格式。
type storedEntry struct {
	Value       []byte       `json:"v"`
	ContentType string       `json:"ct"`
	Origin      AnswerOrigin `json:"origin,omitzero"`
	StoredAt    int64        `json:"st"` // Unix 毫秒
}

// Get 读取条目。
//
// 任何 Redis 错误都按"未命中"处理并计入错误统计：缓存查询失败不应让请求失败。
func (s *redisStore) Get(key string) (*Entry, bool) {
	return s.getExact(key, nil)
}

func (s *redisStore) getExact(key string, tags *tagBinding) (*Entry, bool) {
	e, ok, failed := s.get(key, s.slidingTTL, tags)
	if ok {
		s.hits.Add(1)
	} else {
		s.misses.Add(1)
	}
	if failed {
		s.errs.Add(1)
	}
	return e, ok
}

// getQuiet 与 Get 相同但**不修改任何统计**。
//
// 供跨副本等待者轮询使用：轮询产生的未命中不是"缓存没命中"这个业务事实，
// 而是"结果还没算出来"，把它计入 miss 会系统性拉低缓存命中率指标。
func (s *redisStore) getQuiet(key string) (*Entry, bool) {
	e, ok, _ := s.get(key, false, nil)
	return e, ok
}

// get 是底层读取，返回 (条目, 是否命中, 是否发生了错误)。
func (s *redisStore) get(key string, renew bool, tags *tagBinding) (*Entry, bool, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	return s.getContext(ctx, key, renew, tags)
}

func (s *redisStore) getContext(ctx context.Context, key string, renew bool, tags *tagBinding) (*Entry, bool, bool) {
	redisKey := s.redisKey(key)
	var raw []byte
	var err error
	if renew && tags != nil {
		raw, err = s.tags.renewExact(ctx, redisKey, s.ttl, tags)
	} else if renew {
		raw, err = s.client.GetEx(ctx, redisKey, s.ttl).Bytes()
	} else {
		raw, err = s.client.Get(ctx, redisKey).Bytes()
	}
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, false
		}
		return nil, false, true
	}

	var se storedEntry
	if err := decodeRedisEntry(raw, &se); err != nil {
		// A concurrent writer may already have replaced the corrupted record.
		deleteCorruptRedisEntry.Run(ctx, s.client, []string{redisKey}, raw)
		return nil, false, true
	}
	expiresAt := time.UnixMilli(se.StoredAt).Add(s.ttl)
	if renew {
		expiresAt = time.Now().Add(s.ttl)
	}

	return &Entry{
		Value:       se.Value,
		ContentType: se.ContentType,
		Origin:      se.Origin,
		StoredAt:    time.UnixMilli(se.StoredAt),
		tags:        tags,
		// 过期时间由 Redis 掌握，这里回填一个近似值仅用于上层日志展示。
		ExpiresAt: expiresAt,
	}, true, false
}

// Set 写入条目。
//
// TTL 的确定方式：若条目自带 ExpiresAt，就用它减去当前时间（这样上层
// 可以用更短的 TTL 覆盖默认值）；否则用默认 TTL。
func (s *redisStore) Set(key string, entry *Entry) error {
	if entry == nil {
		return errors.New("entry 不能为空")
	}
	ttl := s.ttl
	if !entry.ExpiresAt.IsZero() {
		if d := time.Until(entry.ExpiresAt); d > 0 {
			ttl = d
		} else {
			// 已经过期的条目直接丢弃，不写进 Redis。
			return nil
		}
	}

	stored := entry.StoredAt
	if stored.IsZero() {
		stored = time.Now()
	}
	raw, err := json.Marshal(storedEntry{
		Value:       entry.Value,
		ContentType: entry.ContentType,
		Origin:      entry.Origin,
		StoredAt:    stored.UnixMilli(),
	})
	if err != nil {
		s.errs.Add(1)
		return fmt.Errorf("序列化缓存条目失败: %w", err)
	}
	if s.compress {
		raw = compressRedisEntry(raw)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	redisKey := s.redisKey(key)
	if entry.tags != nil {
		err = s.tags.setExact(ctx, redisKey, ttl, raw, entry.tags)
	} else {
		err = s.client.Set(ctx, redisKey, raw, ttl).Err()
	}
	if err != nil {
		if errors.Is(err, errTagStale) {
			return err
		}
		s.errs.Add(1)
		return fmt.Errorf("写入 Redis 失败: %w", err)
	}
	s.sets.Add(1)
	return nil
}

// Delete 删除条目。
func (s *redisStore) Delete(key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	if err := s.client.Del(ctx, s.redisKey(key)).Err(); err != nil {
		s.errs.Add(1)
		return fmt.Errorf("删除 Redis 键失败: %w", err)
	}
	s.deletes.Add(1)
	return nil
}

// Stats 返回统计。
//
// 条目数用 SCAN 计数而不是 DBSIZE：DBSIZE 会统计整个 DB，
// 而本网关只应报告自己的命名空间——共用实例时 DBSIZE 会把邻居的数据算进来，
// 得出"缓存条目数几十万"这种误导性数字。
func (s *redisStore) Stats() StoreStats {
	return StoreStats{
		Entries: s.cachedEntries(),
		Hits:    s.hits.Load(),
		Misses:  s.misses.Load(),
		Errors:  s.errs.Load(),
		// Evictions / Expired 由 Redis 自己管理，客户端无法准确观测。
		// 这里如实返回 0，而不是编一个看起来合理的数字。
		Evictions: 0,
		Expired:   0,
	}
}

// cachedEntries 统计命名空间内的键数量，结果缓存 5 秒。
func (s *redisStore) cachedEntries() int {
	s.entriesMu.Lock()
	defer s.entriesMu.Unlock()
	if time.Now().Before(s.entriesExpiry) {
		return s.entriesCache
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var cursor uint64
	count := 0
	// SCAN 的 COUNT 只是提示，单次通常返回略多于 COUNT 的键；
	// 上限 100 轮是为了防止超大 keyspace 把 Stats() 拖成慢操作。
	for i := 0; i < 100; i++ {
		keys, next, err := s.client.Scan(ctx, cursor, s.namespacePattern(), 500).Result()
		if err != nil {
			s.errs.Add(1)
			// 查不到就沿用上次的值，避免指标在 Redis 抖动时跳到 0。
			s.entriesExpiry = time.Now().Add(5 * time.Second)
			return s.entriesCache
		}
		count += len(s.namespaceKeys(keys))
		cursor = next
		if cursor == 0 {
			break
		}
	}
	s.entriesCache = count
	s.entriesExpiry = time.Now().Add(5 * time.Second)
	return count
}

// PurgeAll 清空本命名空间下的全部条目。
//
// 这是 `/debug/cache?action=reset` 的落点，对照实验每一轮都依赖它
// 把两个面拉回同一起点。**必须真正清空 Redis**，否则多副本部署下
// 重置只清了本地 L1，L2 里的旧答案会让下一轮命中率虚高、
// 让对照实验的前提失效。
//
// 用 SCAN + 分批 DEL 而不是 FLUSHDB：后者会清掉同一实例上其它业务的键。
//
// **多轮扫描直到没有可删的键**，而不是"扫一遍就收工"：
//
//	Redis 的 SCAN 明确不保证"迭代期间新增或删除的元素一定被返回"。
//	实测就遇到过：写入 2 个键后调用一次 PurgeAll，仍有 1 个残留，
//	再调一次才归零。对缓存清空来说这个语义是不够的——
//	调用方（对照实验脚本）没有办法知道"要清几次才干净"。
//	多轮扫描把"清干净"变成实现自己的责任，调用方只需调一次。
//
// 上限 10 轮是防御性的：正常的 keyspace 一两轮就能清空，
// 若持续有并发写入，也只是让清空变成"尽力而为"而不是无限循环。
func (s *redisStore) PurgeAll() int {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	totalDeleted := 0
	for pass := 0; pass < 10; pass++ {
		deletedThisPass := 0

		var cursor uint64
		for i := 0; i < 1000; i++ {
			keys, next, err := s.client.Scan(ctx, cursor, s.namespacePattern(), 500).Result()
			if err != nil {
				s.errs.Add(1)
				return totalDeleted
			}
			keys = s.namespaceKeys(keys)
			if len(keys) > 0 {
				deleted, err := s.client.Del(ctx, keys...).Result()
				if err != nil {
					s.errs.Add(1)
					return totalDeleted
				}
				deletedThisPass += int(deleted)
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}

		totalDeleted += deletedThisPass
		s.deletes.Add(int64(deletedThisPass))
		if deletedThisPass == 0 {
			// 本轮一个键都没删到，说明已经干净了。
			break
		}
	}

	s.entriesMu.Lock()
	s.entriesCache = 0
	s.entriesExpiry = time.Now().Add(5 * time.Second)
	s.entriesMu.Unlock()
	return totalDeleted
}

// Close 释放连接池。
func (s *redisStore) Close() error { return s.client.Close() }

// Client 返回底层客户端，供跨副本协作（分布式锁、前缀目录）复用同一连接池。
func (s *redisStore) Client() *redis.Client { return s.client }

// Ping 探测连通性，供健康检查与诊断接口使用。
func (s *redisStore) Ping(ctx context.Context) error { return s.client.Ping(ctx).Err() }
