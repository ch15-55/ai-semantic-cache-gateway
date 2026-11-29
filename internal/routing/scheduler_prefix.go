// 模块边界声明
// 职责 前缀亲和及冷前缀预热选点。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"time"

	"github.com/cespare/xxhash/v2"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// AffinityProvider 提供前缀亲和度查询（P3 阶段接入）。
type AffinityProvider interface {
	// Affinity 返回 0~1 的亲和度：1 表示该实例很可能已缓存该前缀。
	Affinity(model, instanceID string, body []byte) float64
}

// PrefixKeyProvider 是 `AffinityProvider` 的**可选扩展**：给出请求的
// 「可共享前缀标识」（M9 的 `ExtractPrefix` 哈希）。
//
// # 为什么必须是独立接口而不是给 AffinityProvider 加一个方法
//
// 加方法会**破坏所有既有实现**——包括各单测里的假实现（`fakeAffinity` 等）
// 与任何外部注入点。而"热点前缀份额"这一层是**纯新增**的能力，它不应该是
// 一个破坏性的接口变更。用类型断言按需发现：
//
//	if pk, ok := s.affinity.(PrefixKeyProvider); ok { key = pk.PrefixKey(body) }
//
// 未实现该接口时（例如只实现了 `Affinity` 的假实现）本层**整体退化为
// 不生效**：份额无法按前缀区分，于是 `prefixHotShareFactor` 返回 1.0、
// 路由行为与引入本层之前逐位一致。这是刻意的降级语义——"认不出前缀"
// 时不做任何猜测。
//
// # 为什么 M7 不自己算前缀哈希
//
// 前缀哈希的定义在 M9（`ExtractPrefix`），而它与 M8 的
// `NormalizeMessages` 之间是**隐式的字节级契约**（`docs/interfaces/prefix.md`）。
// 在 M7 里再算一遍必然与 M9 的定义漂移，症状是"亲和开了但热点治理从不生效"。
type PrefixKeyProvider interface {
	// PrefixKey 返回本次请求的可共享前缀标识；空串表示没有可共享前缀。
	PrefixKey(body []byte) string
}

// AffinityFromKey 是可选扩展。Pick 对同一请求只算一次前缀哈希，
// 再按实例取权重。不实现它的假亲和仍走 Affinity(body)。
type AffinityFromKey interface {
	AffinityFromKey(model, instanceID, prefixKey string) float64
}

type PressureAffinityProvider interface {
	PrepareAffinity(model string, body []byte) func(instanceID string, kvUsage float64) float64
}

type kvEvictionProvider interface {
	KVEvictionPressure(model, instance string, now time.Time) float64
}

type continuationAffinityProvider interface {
	PrepareContinuationAffinity(model string, body []byte) (func(string, float64) float64, string)
}

func (s *Scheduler) prepareRoutingAffinity(model string, body []byte) (func(string, float64) float64, string) {
	if provider, ok := s.affinity.(continuationAffinityProvider); ok {
		return provider.PrepareContinuationAffinity(model, body)
	}
	return s.prepareAffinity(model, body), ""
}

func (s *Scheduler) prepareAffinity(model string, body []byte) func(string, float64) float64 {
	if provider, ok := s.affinity.(PressureAffinityProvider); ok {
		return provider.PrepareAffinity(model, body)
	}
	return nil
}

// SetAffinityProvider 注入前缀亲和度提供者（P3 阶段调用）。
func (s *Scheduler) SetAffinityProvider(p AffinityProvider) { s.affinity = p }

// prefixJointEnabled 报告「前缀缓存与负载的联合决策」层是否启用。
//
// 单独抽出来是为了让"关闭时一次都不参与"成为可复核的事实：关闭时
// 前缀份额与命中增量**一条都不记**，调度器状态与引入本层之前逐位一致。
func (s *Scheduler) prefixJointEnabled() bool {
	if s == nil {
		return false
	}
	return s.cfg.AffinityOverride.Enabled
}

// commitPrefixDispatch 记录一次成功派发对前缀份额与命中统计的贡献。
func (s *Scheduler) commitPrefixDispatch(prefixKey, instanceID string) {
	if s == nil || instanceID == "" || !s.prefixJointEnabled() {
		return
	}
	s.commitPrefixShare(prefixKey, instanceID)
	// 实际命中的前缀 token 来自后端自报的累计计数器，只能在"刚刚服务完
	// 一次请求"的时刻取增量。取快照而不是持有实例指针：快照是一致性只读，
	// 而这里读的是信号字段。
	if s.reg != nil {
		if inst := s.reg.Get(instanceID); inst != nil {
			s.observePrefixBenefit(inst.Snapshot(), time.Now())
		}
	}
}

// prefixKeyOf 返回本次请求的可共享前缀标识。
//
// 通过**可选接口** `PrefixKeyProvider` 发现能力（见该接口的说明）：
// 提供方没有实现它时返回空串，热点治理整体退化为不生效，而**不做任何猜测**
// ——在 M7 里重算一遍前缀哈希会与 M9 的定义漂移（它们之间还有一条与 M8 的
// 隐式字节级契约）。
func (s *Scheduler) prefixKeyOf(body []byte) string {
	if s == nil || len(body) == 0 {
		return ""
	}
	s.mu.Lock()
	p := s.affinity
	s.mu.Unlock()
	pk, ok := p.(PrefixKeyProvider)
	if !ok {
		return ""
	}
	return pk.PrefixKey(body)
}

// scoreWith 是 score 的完整形态，额外接收跨候选共享的打分上下文。
// affinityWeight 优先用本轮已经算好的前缀哈希。没有哈希或提供方
// 不支持按键查询时，退回按请求体计算，分数与原来的 Affinity 相同。
func (s *Scheduler) affinityWeight(model, instanceID string, body []byte, prefixKey string) float64 {
	if s == nil || s.affinity == nil {
		return 0
	}
	if prefixKey != "" {
		if keyed, ok := s.affinity.(AffinityFromKey); ok {
			return keyed.AffinityFromKey(model, instanceID, prefixKey)
		}
	}
	return s.affinity.Affinity(model, instanceID, body)
}

// affinityQueueThresholds resolves ratios using the applicable request cap.
// Decode-only limits describe a different stage and are not request slots.
func (cfg scoreConfig) affinityQueueThresholds(admissionLimit int64) (int64, AffinityQueueSpill) {
	soft, spill := cfg.AffinityQueueSoftLimit, cfg.AffinityQueueSpill
	if cfg.AffinityQueueSoftRatio == 0 && spill.MaxInflightRatio == 0 && spill.MaxWaitingRatio == 0 {
		return soft, spill
	}
	capacity := cfg.MaxConcurrencyPerInstance
	if admissionLimit > 0 && (capacity <= 0 || admissionLimit < capacity) {
		capacity = admissionLimit
	}
	if capacity <= 0 {
		return soft, spill
	}
	if cfg.AffinityQueueSoftRatio > 0 {
		soft = max(1, config.AffinityQueueRatioSlots(capacity, cfg.AffinityQueueSoftRatio))
	}
	if spill.MaxInflightRatio > 0 {
		spill.MaxInflight = max(1, config.AffinityQueueRatioSlots(capacity, spill.MaxInflightRatio))
	}
	if spill.MaxWaitingRatio > 0 {
		spill.MaxWaiting = config.AffinityQueueRatioSlots(capacity, spill.MaxWaitingRatio)
	}
	// A small dynamic cap can collapse the spill interval after rounding.
	if spill.MaxWaiting >= spill.MaxInflight {
		spill.MaxInflight = 0
	}
	return soft, spill
}

// coldPrefixHomeCandidate selects a deterministic HRW rendezvous home replica
// among current candidates for an unseen shareable prefix so first-wave bursts
// converge instead of spraying KV cache across every replica.
func coldPrefixHomeCandidate(prefixKey string, candidates []registry.InstanceView) string {
	if prefixKey == "" || len(candidates) == 0 {
		return ""
	}
	bestID := ""
	var bestScore uint64
	for _, v := range candidates {
		score := xxhash.Sum64String(prefixKey + "\x00" + v.ID)
		if bestID == "" || score > bestScore || (score == bestScore && v.ID < bestID) {
			bestID, bestScore = v.ID, score
		}
	}
	return bestID
}

const maxColdPrefixHomes = 4096

// coldPrefixHomes retains the most recently assigned distinct keys in FIFO order.
// It is accessed under the model's prefix state lock.
type coldPrefixHomes struct {
	owners map[string]string
	counts map[string]int
	keys   []string
	next   int
}

func (h *coldPrefixHomes) set(key, owner string) {
	if h.owners == nil {
		h.owners = make(map[string]string)
		h.counts = make(map[string]int)
	}
	old := h.owners[key]
	if old == "" {
		if len(h.keys) == maxColdPrefixHomes {
			evicted := h.keys[h.next]
			old = h.owners[evicted]
			delete(h.owners, evicted)
			h.keys[h.next] = key
			h.next = (h.next + 1) % maxColdPrefixHomes
		} else {
			h.keys = append(h.keys, key)
		}
	}
	if old != "" {
		if h.counts[old] == 1 {
			delete(h.counts, old)
		} else {
			h.counts[old]--
		}
	}
	h.owners[key] = owner
	h.counts[owner]++
}

func (s *Scheduler) balancedColdPrefixHome(key string, candidates []registry.InstanceView, load *schedLoad, homes *coldPrefixHomes) string {
	owner := homes.owners[key]
	best := ""
	var bestLoad int64
	var bestHash uint64
	for _, v := range candidates {
		if !v.Healthy {
			continue
		}
		if v.ID == owner {
			return owner
		}
		live := s.effectiveInflightFrom(v, load)
		count, bestCount := homes.counts[v.ID], homes.counts[best]
		hash := xxhash.Sum64String(key + "\x00" + v.ID)
		if best == "" || count < bestCount || (count == bestCount &&
			(live < bestLoad || (live == bestLoad && (hash > bestHash || (hash == bestHash && v.ID < best))))) {
			best, bestLoad, bestHash = v.ID, live, hash
		}
	}
	return best
}

// A real hit supersedes the cold home. Explain can read the table without
// assigning entries. The prefix provider is queried before locking the table.
func (s *Scheduler) applyColdPrefixHint(sc *scoreContext, model string, body []byte, candidates []registry.InstanceView, state *modelPickState, assign bool) {
	if s.affinity == nil || sc.AffinityKey == "" || len(candidates) == 0 {
		return
	}
	cfg := sc.Config
	soft, spill := cfg.affinityQueueThresholds(0)
	balance := cfg.Strategy == StrategyWeightedCost && soft > 0 && spill.MaxInflight > soft &&
		spill.MinReusedTokens > 0 && sc.promptTokens >= spill.MinReusedTokens && sc.pressureAffinity != nil
	if !balance && len(candidates) == 1 {
		return
	}
	for _, v := range candidates {
		if balance && !v.Healthy {
			continue
		}
		var raw float64
		if sc.pressureAffinity != nil {
			usage, _ := s.effectiveKVPressure(v, sc.Load, sc.Config.KVCapacityTokens)
			raw = sc.pressureAffinity(v.ID, usage)
		} else {
			raw = s.affinityWeight(model, v.ID, body, sc.AffinityKey)
		}
		if raw > 0 {
			sc.ColdPrefixObserved = true
			sc.ColdPrefixHome = ""
			return
		}
	}
	sc.ColdPrefixObserved = false
	if !balance {
		sc.ColdPrefixHome = coldPrefixHomeCandidate(sc.AffinityKey, candidates)
		return
	}
	var empty coldPrefixHomes
	homes := &empty
	if state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		homes = &state.coldHomes
	}
	key := sc.AffinityKey
	sc.ColdPrefixHome = s.balancedColdPrefixHome(key, candidates, sc.Load, homes)
	if assign && state != nil && sc.ColdPrefixHome != "" && sc.ColdPrefixHome != homes.owners[key] {
		homes.set(key, sc.ColdPrefixHome)
	}
}
