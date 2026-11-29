// 模块边界声明
// 职责 缓存命中、写回及淘汰指标。
// 接口文档 docs/interfaces/metrics.md

package metrics

// CacheResult 是缓存查询结果的标签取值。
type CacheResult string

// 缓存查询结果的标签取值。
const (
	CacheResultHit      CacheResult = "HIT"
	CacheResultMiss     CacheResult = "MISS"
	CacheResultMerged   CacheResult = "MERGED"
	CacheResultBypass   CacheResult = "BYPASS"
	CacheResultError    CacheResult = "ERROR"
	CacheResultDisabled CacheResult = "DISABLED"
)

// RecordCacheLookup 记录一次缓存查询。
func (m *Metrics) RecordCacheLookup(result CacheResult) {
	if m == nil {
		return
	}
	m.CacheLookups.WithLabelValues(string(result)).Inc()
}

// RecordCacheLayerHit 记录某层命中。
func (m *Metrics) RecordCacheLayerHit(layer string) {
	if m == nil {
		return
	}
	m.CacheLayerHits.WithLabelValues(layer).Inc()
}

// CacheLayerSnapshot 是某一层的容量快照。
type CacheLayerSnapshot struct {
	Layer     string
	Entries   int
	Evictions int64
	Expired   int64
}

// UpdateCacheLayers 更新各层的容量指标。
func (m *Metrics) UpdateCacheLayers(layers ...CacheLayerSnapshot) {
	if m == nil {
		return
	}
	for _, l := range layers {
		m.CacheEntries.WithLabelValues(l.Layer).Set(float64(l.Entries))
	}
}

// RecordEviction 记录一次淘汰。
func (m *Metrics) RecordEviction(layer, reason string) {
	if m == nil {
		return
	}
	m.CacheEvictions.WithLabelValues(layer, reason).Inc()
}

// RecordCacheStore 记录一次缓存写入的结果。
//
// 这两个家族（cache_stores_total / cache_store_errors_total）**此前已定义
// 但生产路径零调用者**：它们只出现在测试里，于是"缓存写入失败了没有"
// 在 /metrics 上恒为 0——一个看起来一切正常、实际什么都没测到的读数。
// 本方法把它们接到真实的写入路径上（见 M11 的 storeCacheEntry 与流式
// 合并路径）。
func (m *Metrics) RecordCacheStore(ok bool) {
	if m == nil {
		return
	}
	if ok {
		m.CacheStores.Inc()
		return
	}
	m.CacheStoreErrors.Inc()
}
