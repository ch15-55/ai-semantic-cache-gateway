package cache

import (
	"container/list"
	"slices"
	"sync"
	"time"
)

type AnswerOrigin struct {
	CascadeTier string `json:"cascade_tier,omitempty"`
}

func answerOrigin(origin []AnswerOrigin) AnswerOrigin {
	if len(origin) > 0 {
		return origin[0]
	}
	return AnswerOrigin{}
}

// Entry 是缓存中的一条记录。
type Entry struct {
	// Value 是完整响应体。存原始字节而非解析后的结构，
	// 命中时可直接回放给客户端，避免反序列化再序列化的开销。
	Value []byte
	// ContentType 是原始响应的 Content-Type，回放时一并返回。
	ContentType string
	Origin      AnswerOrigin
	// StoredAt 是写入时间。
	StoredAt time.Time
	// ExpiresAt 是过期时间。
	ExpiresAt time.Time
	// Hits 是该条目的命中次数，用于统计"热点内容"。
	Hits int64

	// modelScope / versionScope 是 L1 内部元数据，用于版本切换时精确
	// 清理一个模型的本地热点。它们不序列化到 L2，也不会影响响应内容。
	modelScope       string
	versionScope     string
	semanticDelivery *semanticDelivery
	tags             *tagBinding
}

// Expired 判断条目是否已过期。
func (e *Entry) Expired(now time.Time) bool {
	return !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt)
}

// Store 是多级缓存中某一层的统一接口。
//
// 抽象成接口的目的：L2 在"未部署 Redis"与"已部署 Redis"两种环境下
// 使用不同实现，而编排逻辑完全不变。这也是让网关保持零外部依赖
// 又不牺牲生产可用性的关键。
type Store interface {
	Get(key string) (*Entry, bool)
	Set(key string, entry *Entry) error
	Delete(key string) error
	// Stats 返回该层的运行统计。
	Stats() StoreStats
	// Name 返回层名称，用于日志与指标。
	Name() string
	// PurgeAll 清空本层全部条目，返回删除的条目数。
	//
	// **它必须在接口里，而不是靠 type assertion 去探测**。
	// 这里踩过一个很有代表性的坑：早先 MultiStore 用
	//
	//	if p, ok := layer.(interface{ PurgeAll() }); ok { p.PurgeAll() }
	//
	// 来分发。后来为了让日志能报出删除条数，把 redisStore.PurgeAll 的签名
	// 从 `PurgeAll()` 改成 `PurgeAll() int`——返回值变了，结构化类型断言
	// 就不再匹配，于是**清空 Redis 的逻辑被静默关闭**：
	// 编译通过、单元测试（直接调 PurgeAll 的那些）也通过，
	// 只有端到端观察"清空后 Redis 里还有键"才会发现。
	//
	// 把方法放进接口后，任何签名不一致都会在编译期报错，
	// 而不是在运行时退化成"这个能力不存在"。
	PurgeAll() int
}

// StoreStats 是单层缓存的统计。
type StoreStats struct {
	Entries   int
	Hits      int64
	Misses    int64
	Evictions int64
	Expired   int64
	Errors    int64
}

// HitRate 返回命中率（无请求时返回 0）。
func (s StoreStats) HitRate() float64 {
	total := s.Hits + s.Misses
	if total == 0 {
		return 0
	}
	return float64(s.Hits) / float64(total)
}

// lruStore 是带 TTL 的进程内 LRU 缓存。
//
// 实现选择 container/list + map 而非引入第三方 LRU 库：
// 需求很明确（O(1) 的 Get/Set/淘汰 + TTL），几十行即可覆盖，
// 且能把"过期条目在读取时惰性删除"这一关键行为写清楚。
// 引入依赖反而是更大的维护负担。
type lruStore struct {
	mu       sync.Mutex
	capacity int
	ttl      time.Duration
	items    map[string]*list.Element
	tags     *tagIndex
	// order 的头部是最新使用，尾部是最久未使用。
	order *list.List

	hits      int64
	misses    int64
	evictions int64
	expired   int64
}

// listItem 是 list 中保存的元素。
type listItem struct {
	key   string
	entry *Entry
}

type hotKey struct {
	key  string
	hits int64
}

func (s *lruStore) hotKeys() []hotKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]hotKey, 0, len(s.items))
	for _, el := range s.items {
		item := el.Value.(*listItem)
		keys = append(keys, hotKey{item.key, item.entry.Hits})
	}
	return keys
}

// NewLRUStore 创建进程内 LRU 缓存。
// capacity <= 0 时使用默认容量 10000；ttl <= 0 表示不过期。
func NewLRUStore(capacity int, ttl time.Duration) Store {
	if capacity <= 0 {
		capacity = 10000
	}
	return &lruStore{
		capacity: capacity,
		ttl:      ttl,
		items:    make(map[string]*list.Element, capacity),
		order:    list.New(),
	}
}

// Name 返回层名。
func (s *lruStore) Name() string { return "L1" }

// Get 读取条目。过期条目会被惰性删除。
func (s *lruStore) Get(key string) (*Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	el, ok := s.items[key]
	if !ok {
		s.misses++
		return nil, false
	}

	item := el.Value.(*listItem)
	if item.entry.Expired(time.Now()) {
		// 惰性删除：不额外起清理协程，读取时顺手清掉。
		// 代价是过期条目会占着容量直到被访问或淘汰，
		// 但换来的是零后台开销，对本场景更划算。
		s.removeLocked(el)
		s.expired++
		s.misses++
		return nil, false
	}

	s.order.MoveToFront(el)
	item.entry.Hits++
	s.hits++
	cp := *item.entry
	return &cp, true
}

// Set 写入条目。
func (s *lruStore) Set(key string, entry *Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ttl > 0 && entry.ExpiresAt.IsZero() {
		entry.ExpiresAt = entry.StoredAt.Add(s.ttl)
	}
	if !s.tags.add(key, entry.tags.set()) {
		return errTagCapacity
	}

	if el, ok := s.items[key]; ok {
		item := el.Value.(*listItem)
		previous, next := item.entry.tags.set(), entry.tags.set()
		for _, name := range previous.Names {
			if previous.Scope != next.Scope || !slices.Contains(next.Names, name) {
				s.tags.remove(key, tagSet{Scope: previous.Scope, Names: []string{name}})
			}
		}
		item.entry = entry
		s.order.MoveToFront(el)
		return nil
	}

	el := s.order.PushFront(&listItem{key: key, entry: entry})
	s.items[key] = el

	for s.order.Len() > s.capacity {
		oldest := s.order.Back()
		if oldest == nil {
			break
		}
		s.removeLocked(oldest)
		s.evictions++
	}
	return nil
}

// admissionVictim returns the current LRU victim only while the store is full.
// Expired tail entries are removed first, so an admission decision never
// compares a live L2 candidate with data that is already unusable.
func (s *lruStore) admissionVictim() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for {
		oldest := s.order.Back()
		if oldest == nil {
			return "", false
		}
		item := oldest.Value.(*listItem)
		if !item.entry.Expired(now) {
			if s.order.Len() < s.capacity {
				return "", false
			}
			return item.key, true
		}
		s.removeLocked(oldest)
		s.expired++
	}
}

// Delete 删除条目。
func (s *lruStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.items[key]; ok {
		s.removeLocked(el)
	}
	return nil
}

func (s *lruStore) removeLocked(el *list.Element) {
	item := el.Value.(*listItem)
	s.tags.remove(item.key, item.entry.tags.set())
	s.order.Remove(el)
	delete(s.items, item.key)
}

func (s *lruStore) deleteTags(tags tagSet) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := 0
	for key := range s.tags.members(tags) {
		if el := s.items[key]; el != nil {
			s.removeLocked(el)
			deleted++
		}
	}
	return deleted
}

// invalidateModelScope 删除属于一个对外模型的本地热点。版本切换时不能
// 简单清空整个 L1：那会让一个模型的发布把其它模型的热点一起冲掉。
func (s *lruStore) invalidateModelScope(scope string) int {
	if scope == "" {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for el := s.order.Back(); el != nil; {
		prev := el.Prev()
		item := el.Value.(*listItem)
		if item.entry.modelScope == scope {
			s.removeLocked(el)
			removed++
		}
		el = prev
	}
	return removed
}

// Stats 返回统计。
func (s *lruStore) Stats() StoreStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return StoreStats{
		Entries:   s.order.Len(),
		Hits:      s.hits,
		Misses:    s.misses,
		Evictions: s.evictions,
		Expired:   s.expired,
	}
}

// PurgeExpired 主动清理全部过期条目，返回清理数量。
//
// 惰性删除之外仍需要这个接口：容量紧张时，过期条目会挤占有效条目的空间。
// 由上层按较低频率（例如每分钟）调用一次即可。
func (s *lruStore) PurgeExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	removed := 0
	for el := s.order.Back(); el != nil; {
		prev := el.Prev()
		item := el.Value.(*listItem)
		if item.entry.Expired(now) {
			s.removeLocked(el)
			s.expired++
			removed++
		}
		el = prev
	}
	return removed
}

// PurgeAll 清空全部条目并重置统计，返回删除的条目数。
func (s *lruStore) PurgeAll() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.items)
	s.tags.clear()
	s.items = make(map[string]*list.Element, s.capacity)
	s.order.Init()
	s.hits, s.misses, s.evictions, s.expired = 0, 0, 0, 0
	return n
}
