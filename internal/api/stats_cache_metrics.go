package api

import (
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/routing"
)

// syncCache 同步缓存分层状态。
func (c *StatsCollector) syncCache(m *metrics.Metrics) {
	orch := c.server.Cache()
	if orch == nil {
		return
	}
	st := orch.Stats()
	m.UpdateCacheLayers(
		metrics.CacheLayerSnapshot{Layer: "L1", Entries: st.L1.Entries, Evictions: st.L1.Evictions, Expired: st.L1.Expired},
		metrics.CacheLayerSnapshot{Layer: "L2", Entries: st.L2.Entries, Evictions: st.L2.Evictions, Expired: st.L2.Expired},
	)

	// SingleFlight 合并数是单调递增的累计值，而 Prometheus Counter
	// 只支持 Add 增量，因此这里做差分。用差分而不是直接 Add(累计值)，
	// 否则每次同步都会把历史值再加一遍，指标会指数膨胀。
	if delta := st.SingleflightOK - c.lastMerged; delta > 0 {
		m.CacheMerged.Add(float64(delta))
		c.lastMerged = st.SingleflightOK
	}

	// ---- 三个"已定义但生产零调用者"的家族在这里接线 ----
	//
	// `cache_stores_total` / `cache_store_errors_total` / `cache_evictions_total`
	// 此前已在本模块定义、也有写入方法，**但生产路径上一次都没被调用**：
	// 它们只出现在测试里，于是 `/metrics` 上恒为 0——
	// 一个看起来"缓存写入零失败"、实际什么都没测到的读数。
	//
	// 接线点选在采集侧而不是逐个写入点，理由是**覆盖完整**：
	// 缓存写入有三条路径（非流式直存、流式 leader 写、SingleFlight 移交），
	// 逐点插桩漏掉任何一条都会重新制造同一个盲区；而 M8 的 Stats 是
	// 这三条路径的公共汇合点。代价是"最坏延迟一个采集周期"——
	// 对"缓存写入失败了没有"这类秒级告警完全够用，且不改变任何写入语义。
	//
	// 差分而不是直接 Add：这三个量在 M8 里都是累计值（与 SingleflightOK 同）。
	if delta := st.Stores - c.lastCacheStores; delta > 0 {
		m.CacheStores.Add(float64(delta))
		c.lastCacheStores = st.Stores
	}
	if delta := st.StoreErrors - c.lastCacheStoreErrors; delta > 0 {
		m.CacheStoreErrors.Add(float64(delta))
		c.lastCacheStoreErrors = st.StoreErrors
	}
	// 淘汰按层与原因分开：`capacity`（容量淘汰）与 `expired`（过期清理）
	// 的处置完全不同——前者说明容量配小了，后者说明 TTL 到了。
	// 合并成一个数会让"该扩容还是该调 TTL"无法回答。
	evict := func(layer, reason string, delta int64) {
		for i := int64(0); i < delta; i++ {
			m.RecordEviction(layer, reason)
		}
	}
	if delta := st.L1.Evictions - c.lastL1Evictions; delta > 0 {
		evict("L1", "capacity", delta)
		c.lastL1Evictions = st.L1.Evictions
	}
	if delta := st.L1.Expired - c.lastL1Expired; delta > 0 {
		evict("L1", "expired", delta)
		c.lastL1Expired = st.L1.Expired
	}
	if delta := st.L2.Evictions - c.lastL2Evictions; delta > 0 {
		evict("L2", "capacity", delta)
		c.lastL2Evictions = st.L2.Evictions
	}
	if delta := st.L2.Expired - c.lastL2Expired; delta > 0 {
		evict("L2", "expired", delta)
		c.lastL2Expired = st.L2.Expired
	}
}

// syncCapacityReleaseWakeups 把 M7 的 `QueueStats.ReleaseWakeups` 透传成
// `routecache_capacity_release_wakeups_total{lane, coalesced}`（冻结 §6 / §7，D8）。
//
// # 为什么必须在采集侧接线
//
// 这个家族在 M2 里**有定义、有写入方法，生产路径上一次都没被调用过**
// （D8：两次队列饱和压测之后 `/metrics` 里连一条序列都没有）。后果不是
// "少了一个数"，而是"合并唤醒到底有没有生效"这条**可证伪的验收条件**
// 没有任何数据可读：`coalesced="false"` 的速率与请求速率是否同阶，
// 只能靠读 M7 的代码猜。一个注册了却永远不动的 Counter 比没有更糟——
// 它看起来是一条已经接好的链路，读到 0 的人会得出"合并完美生效"。
//
// # 为什么由 M11 透传，而不是 M7 自己计数
//
// M7 的契约（`docs/interfaces/routing.md`「调试入口」）明文指定
// `QueueStats.ReleaseWakeups` 是**数据源**、**M11 只做透传**——
// 两处各数一遍必然分叉，而分叉之后没有任何一个面能判断谁错。
// M11 因此只做三件事：读 M7 的累计计数、做差分、按 M2 的枚举写入；
// **不判断一次唤醒"应该"算合并还是独立**（那是 M7 的口径，见 `nextRelease`）。
//
// # 三态：未启用时不写入
//
//	调度器不存在 / 队列不存在 / 队列未启用 → **一条都不写**
//	   这一层根本没在工作。写一组 0 会读成"队列开着且零唤醒"，
//	   与 `queueSnapshot` 在未启用时返回 `{"enabled": false}` 同一条约定。
//	队列启用 → `ReleaseWakeups` 里缺席的键就是**真零**（累计计数器）：
//	   但它不产生序列——只有真实发生过唤醒的 `(lane, coalesced)` 组合
//	   才会有序列。这是 Prometheus 延迟建序列的常规形态，不是"漏了一条"。
//
// ⚠️ **`unspecified` 档的唤醒在这里被 M2 的枚举挡住**：M7 的
// `ReleaseWakeups` 有 6 个键（两档 × 合并/独立 + 无档位 × 合并/独立），
// 而 M2 的 `ReleaseLanes` 只有 `short` / `long`（标签枚举是 Grafana 红线，
// 不得在本轮改动）。因此"无档位唤醒"（`Scheduler.Release(id)` 这类
// 只有实例 ID 的旧调用点）进不了这个家族。这是**有意的丢弃而不是静默
// 丢失**：`QueueStats.ReleaseWakeups["unspecified|*"]` 仍然可读，
// 需要它时走 `/debug/queue` 一类的运行时诊断面。
func (c *StatsCollector) syncCapacityReleaseWakeups(m *metrics.Metrics) {
	if c == nil || c.server == nil || m == nil || c.lastReleaseWakeups == nil {
		return
	}
	sched := c.server.Scheduler()
	if sched == nil {
		return
	}
	queue := sched.Queue()
	if queue == nil || !queue.Enabled() {
		return
	}
	st := queue.Stats()

	for _, lane := range metrics.ReleaseLanes {
		// 档位名在两套命名空间里各有一份（M2 的标签值 / M7 的 String()）。
		// 对照表放在这里、而不是自己拼字符串：拼错的表现是"一条永远为 0
		// 的序列"，而不是报错，属于最难发现的一类缺陷。
		qLane, ok := releaseLaneOf(lane)
		if !ok {
			continue
		}
		for _, coalesced := range []bool{true, false} {
			key := routing.ReleaseWakeupKey(qLane, coalesced)
			cur := st.ReleaseWakeups[key]
			prev := c.lastReleaseWakeups[key]
			if cur < prev {
				// 计数器回退（队列被重建 / 进程内换了队列实例）：以当前值
				// 为新基线。负增量不得写进 Counter——Prometheus 会拒绝，
				// 而"拒绝"在生产上表现为整次抓取失败。
				c.lastReleaseWakeups[key] = cur
				continue
			}
			// 逐次写入而不是 `Add(增量)`：M2 的写入方法语义是
			// "记录**一次**唤醒"，一次释放事件合并了多少次唤醒由 M7 决定，
			// M11 不能把它折算成一个自己发明的数。
			for i := prev; i < cur; i++ {
				m.RecordCapacityReleaseWakeup(lane, coalesced)
			}
			c.lastReleaseWakeups[key] = cur
		}
	}
}

// releaseLaneOf 把 M2 的 lane 标签值映射回 M7 的档位常量。
//
// 返回 false 表示这个标签值没有对应的档位（枚举漂移），调用方**跳过**
// 而不是兜底到 `LaneUnspecified`：兜底会让"两档之一改名"表现为
// "无档位唤醒突然有了数"，把一个编译期就能发现的问题推迟到观测期。
func releaseLaneOf(lane string) (routing.QueryLane, bool) {
	switch lane {
	case metrics.ReleaseLaneShort:
		return routing.LaneShort, true
	case metrics.ReleaseLaneLong:
		return routing.LaneLong, true
	default:
		return routing.LaneUnspecified, false
	}
}
