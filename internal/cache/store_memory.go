package cache

import (
	"container/list"
	"fmt"
	"sync"
	"time"
)

// memoryStore 是跨"网关副本"共享语义的内存实现。
//
// 为什么需要它而不是直接依赖 Redis：
// 赛题要求"评审环境可快速拉起服务"。若 L2 强依赖 Redis，评审机器上没有
// Redis 时网关就无法启动，或者要退化成纯 L1——两者都不合适。
// 这里用一个独立于 L1 的进程内存储来表达 L2 的语义（容量更大、TTL 更长、
// 淘汰策略不同），从而在零依赖环境下也能验证编排逻辑与键设计是否正确。
//
// 重要说明：它不提供真正的跨进程共享。单副本部署下行为等价，
// 多副本部署必须切换到 Redis 实现（见 store_redis.go 的接口约定）。
type memoryStore struct {
	mu       sync.RWMutex
	items    map[string]*Entry
	ttl      time.Duration
	capacity int
	tags     *tagIndex

	// order 是按首次写入时间维护的淘汰顺序。
	// 与 L1 的 LRU 不同，L2 用 FIFO + 容量上限：跨副本共享的缓存
	// 很难维护一致的访问顺序，用 FIFO 更简单且行为可预测。
	order     *list.List
	positions map[string]*list.Element

	hits      int64
	misses    int64
	evictions int64
	expired   int64
}

// NewMemoryStore 创建内存 L2。
// capacity <= 0 时使用默认容量 50000；ttl <= 0 时使用默认 30 分钟。
func NewMemoryStore(capacity int, ttl time.Duration) Store {
	if capacity <= 0 {
		capacity = 50000
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	return &memoryStore{
		items:     make(map[string]*Entry, capacity),
		ttl:       ttl,
		capacity:  capacity,
		order:     list.New(),
		positions: make(map[string]*list.Element, capacity),
	}
}

// Name 返回层名。
func (s *memoryStore) Name() string { return "L2" }

// Get 读取条目。
func (s *memoryStore) Get(key string) (*Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[key]

	if !ok {
		s.misses++
		return nil, false
	}

	if e.Expired(time.Now()) {
		s.removeLocked(key)
		s.expired++
		s.misses++
		return nil, false
	}

	e.Hits++
	s.hits++
	cp := *e
	return &cp, true
}

// Set 写入条目。
func (s *memoryStore) Set(key string, entry *Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entry.ExpiresAt.IsZero() {
		entry.ExpiresAt = entry.StoredAt.Add(s.ttl)
	}
	if !s.tags.add(key, entry.tags.set()) {
		return errTagCapacity
	}

	if _, exists := s.items[key]; !exists {
		s.positions[key] = s.order.PushBack(key)
	}
	s.items[key] = entry

	// 按 FIFO 淘汰，直到回到容量以内。
	for len(s.items) > s.capacity {
		oldest := s.order.Front().Value.(string)
		s.removeLocked(oldest)
		s.evictions++
	}
	return nil
}

// Delete 删除条目。
func (s *memoryStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(key)
	return nil
}

// removeLocked removes both the value and its FIFO position. Stale positions
// must not survive deletion/expiry and evict a later insertion of the same key.
func (s *memoryStore) removeLocked(key string) {
	if entry := s.items[key]; entry != nil {
		s.tags.remove(key, entry.tags.set())
	}
	delete(s.items, key)
	if position := s.positions[key]; position != nil {
		s.order.Remove(position)
		delete(s.positions, key)
	}
}

func (s *memoryStore) deleteTags(tags tagSet) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := s.tags.members(tags)
	for key := range keys {
		s.removeLocked(key)
	}
	return len(keys)
}

// Stats 返回统计。
func (s *memoryStore) Stats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return StoreStats{
		Entries:   len(s.items),
		Hits:      s.hits,
		Misses:    s.misses,
		Evictions: s.evictions,
		Expired:   s.expired,
	}
}

// PurgeExpired 清理过期条目。
func (s *memoryStore) PurgeExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	removed := 0
	for k, e := range s.items {
		if e.Expired(now) {
			s.removeLocked(k)
			s.expired++
			removed++
			continue
		}
	}
	return removed
}

// NewL2Store 按驱动名创建 L2 存储。
//
// memory：进程内实现，零依赖，单副本语义等价；多副本时各存各的。
// redis ：真正的跨副本共享层（见 store_redis.go）。
//
// 两个驱动都必须实现完整的 Store 接口，编排逻辑对它们一视同仁——
// 这是当初把 Store 抽象成接口的目的。
func NewL2Store(driver string, addr string, capacity int, ttl time.Duration) (Store, error) {
	switch driver {
	case "", "memory":
		return NewMemoryStore(capacity, ttl), nil
	case "redis":
		if addr == "" {
			return nil, fmt.Errorf("cache.l2.driver=redis 需要配置 cache.l2.redis_addr")
		}
		return NewRedisStore(RedisStoreOptions{Addr: addr, TTL: ttl})
	default:
		return nil, fmt.Errorf("未知的 L2 驱动: %q（可选 memory / redis）", driver)
	}
}

// MultiStore 把多层缓存聚合成一个 Store，用于统一的统计与清理入口。
//
// 读取顺序即层的顺序（L1 → L2）：越靠前的层越快。
type MultiStore struct {
	layers []Store
}

// NewMultiStore 创建多层聚合。
func NewMultiStore(layers ...Store) *MultiStore {
	return &MultiStore{layers: layers}
}

// Name 返回聚合层名。
func (m *MultiStore) Name() string { return "multi" }

// Layers 返回各层，供调试接口与指标分别暴露。
func (m *MultiStore) Layers() []Store { return m.layers }

// Get 按层顺序查找，但不做回填。
//
// L2 → L1 的提升需要 TinyLFU 准入比较，属于 Orchestrator 的策略职责；
// MultiStore 只保留无策略的存储聚合语义，避免旁路调用绕开准入门槛。
func (m *MultiStore) Get(key string) (*Entry, bool) {
	for _, layer := range m.layers {
		if e, ok := layer.Get(key); ok {
			return e, true
		}
	}
	return nil, false
}

// Set 写入所有层。
//
// **每一层使用独立的 Entry 副本**。这不是防御性编程，而是修一个实测缺陷：
//
//	Entry 是指针，各层在 Set 时会按自己的 TTL 填充 ExpiresAt。
//	若把同一个指针传给所有层，先写的那层就替所有层定下了过期时间。
//	由于写入顺序是 L1 → L2，L1 的短 TTL（默认 30 秒）会覆盖 L2 的长 TTL
//	（默认 30 分钟）——实测在 Redis 里观察到的 TTL 是 29 秒而不是 1800 秒。
//	后果是跨副本共享层形同虚设：它和进程内缓存同时过期，
//	多副本部署时"一份数据被所有副本共用"这个核心价值完全丧失。
//
// 用副本而不是"先算好 ExpiresAt 再传下去"，是因为不同层本就该有不同 TTL，
// 让每层按自己的配置决定才是正确的语义。
func (m *MultiStore) Set(key string, entry *Entry) error {
	var firstErr error
	for _, layer := range m.layers {
		cp := *entry
		if err := layer.Set(key, &cp); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Delete 从所有层删除。
func (m *MultiStore) Delete(key string) error {
	var firstErr error
	for _, layer := range m.layers {
		if err := layer.Delete(key); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Stats 汇总所有层的统计。
func (m *MultiStore) Stats() StoreStats {
	var out StoreStats
	for _, layer := range m.layers {
		s := layer.Stats()
		out.Entries += s.Entries
		out.Hits += s.Hits
		out.Misses += s.Misses
		out.Evictions += s.Evictions
		out.Expired += s.Expired
		out.Errors += s.Errors
	}
	return out
}

// PurgeExpired 清理所有层的过期条目。
func (m *MultiStore) PurgeExpired() int {
	total := 0
	for _, layer := range m.layers {
		if p, ok := layer.(interface{ PurgeExpired() int }); ok {
			total += p.PurgeExpired()
		}
	}
	return total
}

// PurgeAll 清空所有层的全部条目（不区分是否过期），返回删除总数。
//
// 直接调用 layer.PurgeAll() 而不做类型断言：PurgeAll 已在 Store 接口里，
// 编译器保证每层都实现了它。早先用 `layer.(interface{ PurgeAll() })` 探测时，
// 一次"给 PurgeAll 加个 int 返回值"的重构就让断言静默失配，
// 清空 Redis 的能力被无声关掉——编译通过、单元测试全绿，
// 只有端到端观察"清空后 Redis 里还有键"才会发现。
func (m *MultiStore) PurgeAll() int {
	total := 0
	for _, layer := range m.layers {
		total += layer.PurgeAll()
	}
	return total
}

// PurgeAll 清空全部条目并重置统计，返回删除的条目数。
func (s *memoryStore) PurgeAll() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.items)
	s.tags.clear()
	s.items = make(map[string]*Entry, s.capacity)
	s.order.Init()
	s.positions = make(map[string]*list.Element, s.capacity)
	s.hits, s.misses, s.evictions, s.expired = 0, 0, 0, 0
	return n
}
