package api

import (
	"crypto/sha256"
	"time"

	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/routing"
)

// affinityProvider 把前缀亲和目录适配成调度器需要的接口。
//
// 适配层存在的理由：调度器只需要"给定模型、实例、请求体，返回 0~1 的亲和度"，
// 而目录的实现细节（哈希怎么算、TTL 多长、反向索引怎么维护）不应泄露给调度器。
// 这样 P3 之后若把目录换成 Redis 共享实现，调度器一行都不用改。
type affinityProvider struct {
	dir *prefix.Directory
}

// newAffinityProvider 创建适配器。
func newAffinityProvider(dir *prefix.Directory) *affinityProvider {
	return &affinityProvider{dir: dir}
}

func (p *affinityProvider) KVEvictionPressure(model, instance string, now time.Time) float64 {
	return p.dir.KVEvents().ChurnPressure(model, instance, now)
}

// Affinity 实现 routing.AffinityProvider，返回该实例对当前请求前缀的亲和度。
func (p *affinityProvider) Affinity(model, instanceID string, body []byte) float64 {
	if p == nil || p.dir == nil {
		return 0
	}
	if lookup := p.PrepareAffinity(model, body); lookup != nil {
		return lookup(instanceID, 0)
	}
	hash := p.prefixHash(body)
	if hash == "" {
		return 0
	}
	return p.dir.Weight(hash, instanceID)
}

// PrepareAffinity builds the immutable request chain once for all candidates.
func (p *affinityProvider) PrepareAffinity(model string, body []byte) func(string, float64) float64 {
	lookup, _ := p.PrepareContinuationAffinity(model, body)
	return lookup
}

func (p *affinityProvider) PrepareContinuationAffinity(model string, body []byte) (func(string, float64) float64, string) {
	if p == nil || !p.dir.BlockMode() || len(body) == 0 {
		return nil, ""
	}
	normalized, err := normalizeMessages(body)
	if err != nil {
		return nil, ""
	}
	chain := p.dir.RequestBlocks(normalized, model, body)
	return func(instanceID string, kvUsage float64) float64 {
		return p.dir.BlockWeight(chain, instanceID, kvUsage)
	}, p.dir.ContinuationInstance(chain)
}

// prefixHash 计算本次请求体的前缀哈希。
//
// 这里故意不加跨请求缓存。原先的单槽缓存用一把全局锁保住“上一份 body”，
// 比较时还会把整段 body 转成 string。并发下不同请求会互相覆盖这个槽，
// 于是每个候选都在同一把锁里重新规范化并哈希。16 个实例时，这条锁把
// Pick 的 P50 拖到数秒，请求在进后端之前就排完了。
// 一次决策只算一次哈希，由调度器把结果放进 scoreContext.AffinityKey。
//
// 空请求体直接返回空哈希：诊断接口会以 nil body 打分，不能把这次结果
// 留给下一次真实请求。
func (p *affinityProvider) prefixHash(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	key := sha256.Sum256(body)
	normMemo.Lock()
	if hash, ok := normMemo.prefixes[key]; ok {
		normMemo.Unlock()
		return hash
	}
	normMemo.Unlock()
	normalized, err := normalizeMessages(body)
	if err != nil {
		// 无法规范化（messages 结构异常）：本次不做亲和。
		return ""
	}
	hash := prefix.ExtractPrefix(normalized)
	normMemo.Lock()
	if _, active := normMemo.items[key]; active {
		if normMemo.prefixes == nil {
			normMemo.prefixes = make(map[[32]byte]string)
		}
		normMemo.prefixes[key] = hash
	}
	normMemo.Unlock()
	return hash
}

// AffinityFromKey 用已经算好的前缀哈希取亲和度，不再碰请求体。
func (p *affinityProvider) AffinityFromKey(model, instanceID, prefixKey string) float64 {
	if p == nil || p.dir == nil || prefixKey == "" {
		return 0
	}
	return p.dir.Weight(prefixKey, instanceID)
}

// PrefixKey 实现 routing.PrefixKeyProvider（**M7 第 8 项方案的可选扩展**）。
//
// 调度器的"热点前缀份额上限 / 软归属"需要按**前缀**分组统计派发份额，
// 而前缀哈希的定义在 M9（`ExtractPrefix`）、其入参规范化契约在 M8
// （`NormalizeMessages`）。把哈希算在 M7 会与 M9 的定义漂移，因此由本适配器
// ——唯一同时握有 M8 与 M9 的地方——把它暴露出去。
//
// 它**不改变** `Affinity` 的任何行为：同一个 `prefixHash` 缓存被两者共用，
// 因此每个请求仍然只算一次规范化 + 哈希。
func (p *affinityProvider) PrefixKey(body []byte) string {
	if p == nil || p.dir == nil {
		return ""
	}
	return p.prefixHash(body)
}

// LegacyPrefixTokens returns the amount covered by a whole-prefix hit.
func (p *affinityProvider) LegacyPrefixTokens(body []byte) int {
	normalized, err := normalizeMessages(body)
	if err != nil {
		return 0
	}
	return prefix.ShareablePrefixTokens(normalized)
}

// Observe 在推理成功后记录亲和。
//
// 必须在**成功后**调用。若在请求发出时就记录，一次失败的推理也会留下
// 亲和记录，把后续请求引向一个其实没有该缓存的实例——那比不做亲和更差，
// 因为请求多绕一次路，却仍然要从零计算整个前缀。
func (p *affinityProvider) Observe(body []byte, instanceID string) {
	if p == nil || p.dir == nil {
		return
	}
	hash := p.prefixHash(body)
	if hash == "" {
		return
	}
	p.dir.Observe(hash, instanceID)
}

func (p *affinityProvider) observeModel(body []byte, model, instanceID string) {
	if !p.dir.BlockMode() {
		p.Observe(body, instanceID)
		return
	}
	normalized, err := normalizeMessages(body)
	if err == nil {
		p.dir.ObserveBlocks(p.dir.Blocks(normalized, model), instanceID)
	}
}

// Forget 清除某实例的亲和记录。
func (p *affinityProvider) Forget(instanceID string) int {
	if p == nil || p.dir == nil {
		return 0
	}
	return p.dir.Forget(instanceID)
}

// Prune 清理过期亲和记录。
func (p *affinityProvider) Prune() int {
	if p == nil || p.dir == nil {
		return 0
	}
	return p.dir.Prune()
}

// Clear 清空全部亲和记录。
func (p *affinityProvider) Clear() {
	if p == nil || p.dir == nil {
		return
	}
	p.dir.Clear()
}

// Stats 返回目录统计。
func (p *affinityProvider) Stats() prefix.Stats {
	if p == nil || p.dir == nil {
		return prefix.Stats{}
	}
	return p.dir.Stats()
}

// 编译期断言：适配器必须满足调度器的接口。
var _ routing.AffinityProvider = (*affinityProvider)(nil)
var _ routing.AffinityFromKey = (*affinityProvider)(nil)

// 编译期断言：适配器必须满足调度器**可选**的前缀标识扩展（第 8 项方案的
// 热点前缀治理依赖它；不实现时该层整体退化为不生效，而不是编译失败）。
var _ routing.PrefixKeyProvider = (*affinityProvider)(nil)
