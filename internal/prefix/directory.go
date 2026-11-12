// --- 模块边界声明 ---
// 模块: M9 前缀亲和 (internal/prefix/)
// 职责: 提取提示词前缀、维护"前缀 → 实例"的亲和目录，并在多副本之间共享。
// 允许修改: 本文件、internal/prefix/ 下的文件、config/*.yaml 中的 prefix 段。
// 禁止修改: 共享键前缀是跨副本契约，与 M8 的 L2 键空间相邻，改动需同时确认 cache.md。
// 接口文档: docs/interfaces/prefix.md
// 改接口时必须同步: docs/interfaces/prefix.md 与 docs/interfaces/cache.md
// ---

// Package prefix 维护"提示词前缀 → 后端实例"的亲和目录。
//
// 赛题原文点名："针对重复的系统提示词（System Prompt）或高频问答，设计一套
// 应用层或推理层的前缀缓存（Prefix Cache）机制，以减少重复计算。"
//
// 推理层的前缀复用由 vLLM 等引擎完成（开启 enable_prefix_caching 后，引擎
// 会自动复用已计算的 KV 状态）。网关不参与 KV 计算，但能做一件引擎做不到的
// 事：**决定这个请求该发给谁**。
//
// 具体问题：如果一个长 System Prompt 已经在实例 A 上计算过，而网关因为
// 负载均衡把同样前缀的新请求发给了实例 B，那么 A 上那份 KV 缓存就白算了，
// B 必须从零重算整个前缀——这正是"重复计算"的来源。
//
// 本包解决的就是这一步：记住哪个前缀在哪个实例上出现过，让调度器优先把
// 同前缀请求送回同一实例，从而让推理层的前缀缓存真正被命中。
//
// 设计上最关键的一条约束（见 Weight 的说明）：**亲和度不能压倒负载保护**。
package prefix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultTTL 是亲和记录的有效期。
//
// 取值理由：vLLM 的 KV 缓存会在显存压力下被换出，换出后亲和记录就失效了。
// 5 分钟是一个偏保守的估计——宁可多失效几次（损失少量亲和收益），
// 也不要把请求送到一个早已没有该前缀缓存的实例上（白跑一趟且更慢）。
//
// 若将来能从引擎侧读到真实的 prefix cache 命中率，应当用它来动态校准这个值。
const DefaultTTL = 5 * time.Minute

// MaxPrefixTokens 是参与前缀计算的 token 上限。
//
// 只取前缀而不是整段提示词，原因有两点：
//  1. 前缀缓存复用的就是前半段，后半段本来就不同；
//  2. 长对话里真正共享的通常只有系统提示词与最初几轮。
//
// 取 2048 token 量级：足以覆盖典型的 System Prompt，又不至于让哈希
// 计算在关键路径上变贵。
const MaxPrefixTokens = 2048

// DefaultMaxEntries bounds distinct prefix keys in a directory.
const DefaultMaxEntries = 16384

// DefaultMaxSharedPublishes bounds asynchronous work for any SharedStore.
const DefaultMaxSharedPublishes = 16

// Directory 是亲和目录。
type Directory struct {
	mu sync.RWMutex

	// entries: 前缀哈希 → 该前缀在各实例上的最后出现时间。
	//
	// 内层用 map[string]time.Time 而不是"只记最后一个实例"，是因为同一个
	// 前缀很可能在多个实例上都出现过（例如滚动发布期间、或请求被分散发送）。
	// 此时任选一个健康的都是对的，但需要知道全部候选。
	entries map[string]map[string]time.Time

	// 反向索引：实例 → 该实例上出现过的全部前缀哈希。
	//
	// 存在的意义是实例下线时能 O(1) 找到并清除它的全部记录。
	// 若没有这个索引，实例下线后其亲和记录会一直留在目录里，
	// 把流量持续引向一个已经不存在的节点。
	byInstance map[string]map[string]struct{}

	ttl time.Duration
	// Distinct prefix keys and per-prefix instance records have separate bounds.
	maxEntries            int
	maxInstancesPerPrefix int

	// shared 是可选的跨副本共享后端（见 shared.go）。
	//
	// 为 nil 时目录是纯进程内的，行为与之前完全一致——单副本部署不需要它，
	// 也没有必要为它付出任何开销。
	shared       SharedStore
	publishSlots chan struct{}

	// 统计
	records       atomic.Int64
	lookups       atomic.Int64
	hits          atomic.Int64
	evicted       atomic.Int64
	pruned        atomic.Int64
	capacityDrops atomic.Int64
	// sharedPublish / sharedMerge 用于回答"共享到底有没有在工作"。
	// 没有这两个计数时，"跨副本亲和"只能靠观察流量分布间接推断。
	sharedPublish atomic.Int64
	sharedMerge   atomic.Int64
	sharedErrors  atomic.Int64
}

// Options 是目录构造参数。
type Options struct {
	TTL                   time.Duration
	MaxInstancesPerPrefix int
	// Nonpositive values use the exported defaults; configuration validation
	// rejects negative user-supplied values before construction.
	MaxEntries         int
	MaxSharedPublishes int
	// Shared 为 nil 时目录只在进程内生效。
	Shared SharedStore
}

// NewDirectory 创建亲和目录。
func NewDirectory(opts Options) *Directory {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	maxInst := opts.MaxInstancesPerPrefix
	if maxInst <= 0 {
		maxInst = 8
	}
	maxEntries := opts.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntries
	}
	maxPublishes := opts.MaxSharedPublishes
	if maxPublishes <= 0 {
		maxPublishes = DefaultMaxSharedPublishes
	}
	return &Directory{
		entries:               make(map[string]map[string]time.Time),
		byInstance:            make(map[string]map[string]struct{}),
		ttl:                   ttl,
		maxEntries:            maxEntries,
		maxInstancesPerPrefix: maxInst,
		shared:                opts.Shared,
		publishSlots:          make(chan struct{}, maxPublishes),
	}
}

// Stats 是目录统计。
type Stats struct {
	// Prefixes 是目录中记录的前缀数量。
	Prefixes int `json:"prefixes"`
	// Instances 是有记录的实例数量。
	Instances int `json:"instances"`
	// Records 是前缀-实例对的总数。
	Records int64 `json:"records"`
	// Lookups 是亲和查询次数。
	Lookups int64 `json:"lookups"`
	// Hits 是查询到亲和的次数。
	Hits int64 `json:"hits"`
	// HitRate 是亲和命中率。
	HitRate float64 `json:"hit_rate"`
	// Evicted 是因子前缀实例数超限而淘汰的记录数。
	Evicted int64 `json:"evicted"`
	// Pruned 是过期清理掉的记录数。
	Pruned int64 `json:"pruned"`
	// TTLSeconds 是当前 TTL。
	TTLSeconds int `json:"ttl_seconds"`
	// MaxInstancesPerPrefix 是单前缀的实例记录上限。
	MaxInstancesPerPrefix int   `json:"max_instances_per_prefix"`
	MaxEntries            int   `json:"max_entries"`
	MaxSharedPublishes    int   `json:"max_shared_publishes"`
	CapacityDrops         int64 `json:"capacity_drops"`

	// ---- 跨副本共享（未启用时全为 false/0）----
	//
	// SharedPublished / SharedMerged 存在的意义是回答"共享到底有没有在工作"。
	// 只有 SharedEnabled 而不看这两个计数时，无法区分
	// "共享正常但副本间确实没有共同前缀" 与 "共享配了但一条也没发布出去"。
	SharedEnabled   bool  `json:"shared_enabled"`
	SharedPublished int64 `json:"shared_published"`
	SharedMerged    int64 `json:"shared_merged"`
	SharedErrors    int64 `json:"shared_errors"`
}

// Stats 返回目录统计。
func (d *Directory) Stats() Stats {
	if d == nil {
		return Stats{}
	}
	d.mu.RLock()
	prefixes := len(d.entries)
	instances := len(d.byInstance)
	maxInst := d.maxInstancesPerPrefix
	d.mu.RUnlock()

	lookups := d.lookups.Load()
	hits := d.hits.Load()
	rate := 0.0
	if lookups > 0 {
		rate = float64(hits) / float64(lookups)
	}
	return Stats{
		Prefixes:              prefixes,
		Instances:             instances,
		Records:               d.records.Load(),
		Lookups:               lookups,
		Hits:                  hits,
		HitRate:               rate,
		Evicted:               d.evicted.Load(),
		Pruned:                d.pruned.Load(),
		TTLSeconds:            int(d.ttl.Seconds()),
		MaxInstancesPerPrefix: maxInst,
		MaxEntries:            d.maxEntries,
		MaxSharedPublishes:    cap(d.publishSlots),
		CapacityDrops:         d.capacityDrops.Load(),
		SharedEnabled:         d.shared != nil,
		SharedPublished:       d.sharedPublish.Load(),
		SharedMerged:          d.sharedMerge.Load(),
		SharedErrors:          d.sharedErrors.Load(),
	}
}

// Observe 记录"某个前缀在某实例上被服务过"。
//
// 调用时机很关键：必须在推理**成功**之后调用。若在请求发出时就记录，
// 一次失败的推理也会留下亲和记录，把后续请求引向一个其实没有该缓存的实例，
// 反而比不做亲和更差（多绕一次路，且仍然要从零计算）。
func (d *Directory) Observe(prefixHash, instanceID string) {
	if d == nil || prefixHash == "" || instanceID == "" {
		return
	}

	now := time.Now()

	d.mu.Lock()

	insts, ok := d.entries[prefixHash]
	if !ok {
		if len(d.entries) >= d.maxEntries {
			d.capacityDrops.Add(1)
			d.mu.Unlock()
			return
		}
		insts = make(map[string]time.Time, 2)
		d.entries[prefixHash] = insts
	}

	_, existed := insts[instanceID]
	insts[instanceID] = now

	if !existed {
		d.records.Add(1)

		// 维护反向索引。
		set, ok := d.byInstance[instanceID]
		if !ok {
			set = make(map[string]struct{}, 8)
			d.byInstance[instanceID] = set
		}
		set[prefixHash] = struct{}{}
	}

	// 单个前缀的实例数超限时，淘汰最旧的那几个。
	//
	// 目的：防止某个被极高频访问的前缀把目录撑大。保留最近出现过的实例
	// 就足够——刚服务过的实例最可能仍有 KV 缓存。
	if len(insts) > d.maxInstancesPerPrefix {
		d.evictOldestLocked(prefixHash, insts)
	}
	shared := d.shared
	// 记录完成后再发布，且发布失败不影响本地记录。
	//
	// 顺序很关键：本地记录是亲和的实际生效依据，共享只是让它跨副本可见。
	// 若反过来（先发布再记录），一次 Redis 抖动就会让这条观察在本地也丢掉，
	// 把"共享是增强"变成"共享是单点"。
	if shared != nil {
		d.sharedPublish.Add(1)
	}
	d.mu.Unlock()

	// 发布放在锁外执行：Redis 往返有毫秒级耗时，而这里持有的是目录的全局写锁，
	// 所有副本的 Observe/Weight 都要抢它。把网络调用放在锁内会直接拖慢调度热路径。
	if shared != nil {
		d.publishAsync(shared, prefixHash, instanceID, now)
	}
}

// publishAsync 在后台把一次观察发布到共享存储。
//
// 用后台 goroutine 而不是同步等待：Observe 发生在请求成功返回之后，
// 此时网关已经可以给客户端回响应了，让 Redis 的往返去占用请求处理时间没有意义。
// 代价是进程在发布完成前退出会丢掉这一条记录——亲和本就是软提示，
// 丢一条只影响一次 KV 复用，不影响正确性。
func (d *Directory) publishAsync(s SharedStore, prefixHash, instanceID string, at time.Time) {
	select {
	case d.publishSlots <- struct{}{}:
	default:
		d.sharedErrors.Add(1)
		return
	}
	go func() {
		defer func() { <-d.publishSlots }()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.Publish(ctx, prefixHash, instanceID, at); err != nil {
			d.sharedErrors.Add(1)
		}
	}()
}

// SyncFromShared 从共享存储拉取其他副本观察到的亲和记录并合并到本地。
//
// 合并规则：**取每个 (前缀, 实例) 对中更新的时间**。
//
//	不能用"后者覆盖前者"，因为拉取顺序不确定；也不能用"只增不改"，
//	因为那会让旧时间一直压着新时间，导致 TTL 判断错误
//	（一个刚被服务过的实例会显示成很久没出现，进而被优先级判低）。
func (d *Directory) SyncFromShared(ctx context.Context) (int, error) {
	if d.shared == nil {
		return 0, nil
	}
	remote, err := d.shared.Snapshot(ctx)
	if err != nil {
		d.sharedErrors.Add(1)
		return 0, err
	}

	merged := 0
	d.mu.Lock()
	defer d.mu.Unlock()
	for prefixHash, insts := range remote {
		if prefixHash == "" || len(insts) == 0 {
			continue
		}
		local, ok := d.entries[prefixHash]
		if !ok {
			if len(d.entries) >= d.maxEntries {
				d.capacityDrops.Add(1)
				continue
			}
			local = make(map[string]time.Time, min(len(insts), d.maxInstancesPerPrefix))
			d.entries[prefixHash] = local
		}
		for inst, at := range insts {
			if inst == "" {
				continue
			}
			prev, existed := local[inst]
			if existed && !at.After(prev) {
				continue
			}
			local[inst] = at
			merged++
			if !existed {
				d.records.Add(1)
				set, ok := d.byInstance[inst]
				if !ok {
					set = make(map[string]struct{}, 8)
					d.byInstance[inst] = set
				}
				set[prefixHash] = struct{}{}
			}
			if len(local) > d.maxInstancesPerPrefix {
				d.evictOldestLocked(prefixHash, local)
			}
		}
	}
	if merged > 0 {
		d.sharedMerge.Add(int64(merged))
	}
	return merged, nil
}

// RunSharedSync 周期性从共享存储同步，直到 ctx 结束。
//
// 周期取 3 秒：亲和是软提示，收敛慢几秒只影响"少复用几次 KV"，
// 而更密的周期只会增加 Redis 负载（每次都是一次全量 SCAN + HGETALL）。
func (d *Directory) RunSharedSync(ctx context.Context, interval time.Duration) {
	if d == nil || d.shared == nil {
		return
	}
	if interval <= 0 {
		interval = 3 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, _ = d.SyncFromShared(syncCtx)
			cancel()
		}
	}
}

// SharedEnabled 返回是否启用了跨副本共享。
func (d *Directory) SharedEnabled() bool {
	return d != nil && d.shared != nil
}

// evictOldestLocked 淘汰某前缀下最旧的实例记录。调用方必须已持有写锁。
func (d *Directory) evictOldestLocked(prefixHash string, insts map[string]time.Time) {
	type pair struct {
		id string
		at time.Time
	}
	all := make([]pair, 0, len(insts))
	for id, at := range insts {
		all = append(all, pair{id, at})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })

	excess := len(all) - d.maxInstancesPerPrefix
	for i := 0; i < excess; i++ {
		delete(insts, all[i].id)
		if set, ok := d.byInstance[all[i].id]; ok {
			delete(set, prefixHash)
			if len(set) == 0 {
				delete(d.byInstance, all[i].id)
			}
		}
		d.records.Add(-1)
		d.evicted.Add(1)
	}
}

// Weight 计算某个实例对某个前缀的亲和权重，取值 [0,1]。
//
// 这是本包的核心算法，包含两个刻意的设计决定：
//
// **决定一：按时间线性衰减，而不是命中了就一直给满分。**
//
// 亲和记录有 TTL，但记录过期不代表"刚好在 TTL 那一刻，引擎侧的 KV 缓存
// 也同时消失"。真实的 KV 换出是渐进的。用线性衰减表达这种不确定性：
// 刚服务过（权重 ≈1）时信心足，接近 TTL 时信心接近 0。这样即使记录还
// 没被清理，调度器也不会为一个可能已经失效的亲和付出太多代价。
//
// **决定二：返回原始的亲和强度，不在这里做负载门控。**
//
// 负载门控（"节点已经很忙时不应为了亲和再灌流量"）放在调度器里做，
// 因为只有调度器同时看得到负载信号。本函数只回答"这个实例有多可能
// 还持有该前缀的缓存"，不回答"该不该把请求给它"——职责分离。
func (d *Directory) Weight(prefixHash, instanceID string) float64 {
	if d == nil || prefixHash == "" || instanceID == "" {
		return 0
	}

	now := time.Now()

	d.mu.RLock()
	d.lookups.Add(1)
	insts, ok := d.entries[prefixHash]
	var at time.Time
	var found bool
	if ok {
		at, found = insts[instanceID]
	}
	ttl := d.ttl
	d.mu.RUnlock()

	if !found {
		return 0
	}

	age := now.Sub(at)
	if age < 0 {
		// 时钟回拨（NTP 校正等）：按"刚发生"处理，不返回负权重。
		age = 0
	}
	if age >= ttl {
		return 0
	}

	w := 1.0 - float64(age)/float64(ttl)
	if w < 0 {
		w = 0
	}
	if w > 1 {
		w = 1
	}

	d.hits.Add(1)
	return w
}

// Forget 清除某个实例的全部亲和记录。
//
// 调用时机：实例下线或被熔断摘除时。若不清除，亲和记录会把流量持续
// 引向一个已经不可用的节点，直到 TTL 自然过期——这段时间里所有
// 依赖亲和的路由决策都是错的。
func (d *Directory) Forget(instanceID string) int {
	if d == nil || instanceID == "" {
		return 0
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	set, ok := d.byInstance[instanceID]
	if !ok {
		return 0
	}
	// 共享层也要清：实例已经下线，别的副本若继续从共享存储读到
	// "这个前缀属于它"，就会把流量持续引向一个不存在的节点。
	if d.shared != nil {
		shared := d.shared
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shared.Forget(ctx, instanceID); err != nil {
				d.sharedErrors.Add(1)
			}
		}()
	}

	removed := 0
	for prefixHash := range set {
		if insts, ok := d.entries[prefixHash]; ok {
			if _, exists := insts[instanceID]; exists {
				delete(insts, instanceID)
				d.records.Add(-1)
				removed++
			}
			if len(insts) == 0 {
				delete(d.entries, prefixHash)
			}
		}
	}
	delete(d.byInstance, instanceID)
	return removed
}

// Clear 清空全部亲和记录并重置统计。
//
// 用途：对照实验每一轮开始前必须清空——否则上一轮的亲和记录会把
// 新请求引向"曾经缓存过该前缀但现在已经清空缓存"的实例，
// 让这一轮的调度决策基于过时信息。
func (d *Directory) Clear() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.entries = make(map[string]map[string]time.Time)
	d.byInstance = make(map[string]map[string]struct{})
	d.mu.Unlock()

	d.records.Store(0)
	d.lookups.Store(0)
	d.hits.Store(0)
	d.evicted.Store(0)
	d.pruned.Store(0)

	// 共享层也要清：否则下一次同步会把刚清掉的记录原样拉回来，
	// 表现为"调了 reset 但亲和立刻又有了"——对照实验会因此失去干净的起点。
	if d.shared != nil {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := clearShared(ctx, d.shared); err != nil {
				d.sharedErrors.Add(1)
			}
		}()
	}
}

// clearShared 清空共享存储中的全部亲和记录。
//
// 用 Forget 逐实例删太慢，这里直接把所有亲和键删掉。
// 之所以放在 prefix 包而不是 SharedStore 接口里：接口只需要"按实例忘掉"这一
// 生产语义，而"整体清空"是实验/运维工具的需求，不该污染生产接口。
func clearShared(ctx context.Context, s SharedStore) error {
	if rs, ok := s.(*redisShared); ok {
		var cursor uint64
		for i := 0; i < 200; i++ {
			keys, next, err := rs.client.Scan(ctx, cursor, rs.keyPrefix+"*", 200).Result()
			if err != nil {
				return err
			}
			if len(keys) > 0 {
				if err := rs.client.Del(ctx, keys...).Err(); err != nil {
					return err
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	}
	return nil
}

// Prune 清理全部过期记录，返回清理数量。
func (d *Directory) Prune() int {
	if d == nil {
		return 0
	}

	now := time.Now()

	d.mu.Lock()
	defer d.mu.Unlock()

	cutoff := now.Add(-d.ttl)
	removed := 0

	for prefixHash, insts := range d.entries {
		for instanceID, at := range insts {
			if at.Before(cutoff) {
				delete(insts, instanceID)
				d.records.Add(-1)
				removed++
				if set, ok := d.byInstance[instanceID]; ok {
					delete(set, prefixHash)
					if len(set) == 0 {
						delete(d.byInstance, instanceID)
					}
				}
			}
		}
		if len(insts) == 0 {
			delete(d.entries, prefixHash)
		}
	}

	d.pruned.Add(int64(removed))
	return removed
}

// ---- 前缀提取 ----

// message 是规范化后的单条消息（字段由 cache 包的规范化逻辑保证顺序）。
type message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// ExtractPrefix 从规范化 messages 中提取"可共享的前缀"并返回其哈希。
//
// 提取规则（保守，只取确定能共享的部分）：
//   - 连续的 system 消息全部纳入前缀；
//   - 其后按顺序纳入完整的 user/assistant 轮次，直到达到 token 上限；
//   - **不纳入最后一条 user 消息**——它是本次问题本身，几乎不与他人共享，
//     把它算进前缀只会让哈希几乎不可能相同，亲和永远命中不了。
//
// 这条"排除最后一条 user 消息"的规则是本函数最关键的一点：
// 前缀缓存的复用对象是"对话的历史部分"，而不是"当前这个问题"。
//
// 返回空字符串表示该请求没有可共享的前缀（例如只有一轮对话且没有 system）。
func ExtractPrefix(normalizedMessages []byte) string {
	msgs, ok := parseMessages(normalizedMessages)
	if !ok || len(msgs) == 0 {
		return ""
	}

	// 找出最后一条 user 消息的位置，前缀只取它之前的内容。
	lastUserIdx := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == "user" {
			lastUserIdx = i
			break
		}
	}
	// 没有 user 消息（异常请求）或它就在开头（无可共享历史）时，
	// 只保留 system 部分。
	end := lastUserIdx
	if end < 0 {
		end = len(msgs)
	}

	prefix := make([]message, 0, end)
	budget := MaxPrefixTokens
	for i := 0; i < end; i++ {
		cost := estimateMessageTokens(msgs[i])
		if budget-cost < 0 && len(prefix) > 0 {
			break
		}
		prefix = append(prefix, msgs[i])
		budget -= cost
	}

	if len(prefix) == 0 {
		return ""
	}

	// 只有 system 消息且极短时，不值得做亲和：几乎所有请求都共享同一段
	// 短系统提示词，亲和退化成"总是命中"，反而会破坏负载均衡。
	if len(prefix) == 1 && estimateMessageTokens(prefix[0]) < 16 {
		return ""
	}

	raw, err := json.Marshal(prefix)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// PrefixTokens 返回前缀的估算 token 数，供日志与统计使用。
func PrefixTokens(normalizedMessages []byte) int {
	msgs, ok := parseMessages(normalizedMessages)
	if !ok {
		return 0
	}
	total := 0
	for _, m := range msgs {
		if m.Role == "user" {
			break
		}
		total += estimateMessageTokens(m)
	}
	return total
}

// parseMessages 解析规范化后的 messages。
func parseMessages(raw []byte) ([]message, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var msgs []message
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, false
	}
	return msgs, true
}

// estimateMessageTokens 估算一条消息的 token 数。
//
// 与 estimate 包的口径保持一致（中日韩 1:1、其他 4:1）。
// 这里只需要量级准确，因此内联一份轻量实现，避免为前缀提取引入
// 跨包依赖与额外的错误处理分支。
func estimateMessageTokens(m message) int {
	text := string(m.Content)
	cjk, other := 0, 0
	for _, r := range text {
		if r > 0x2E80 {
			cjk++
		} else {
			other++
		}
	}
	// +4 是角色标签等包装开销。
	n := cjk + other/4 + 4
	if n < 1 {
		n = 1
	}
	return n
}
