// 模块边界声明
// 职责 集群聚合统计。
// 接口文档 docs/interfaces/registry.md

package registry

// ---- 集群级统计 ----

// ClusterStats 是某模型的集群级统计，用于给新节点提供合理的初值。
type ClusterStats struct {
	// MedianTTFTMS 是各实例 EWMA TTFT 的中位数。
	MedianTTFTMS float64
	// MedianTPOTMS 是各实例 EWMA TPOT 的中位数（毫秒），口径与 MedianTTFTMS 一致。
	//
	// 存在的理由与 TTFT 完全相同：一个还没有任何 decode 观测的实例，
	// 它的 EWMATPOTMS 是 0，若直接参与打分就会被读成"每 Token 零耗时"，
	// 也就是"无限快"，从而把全部长输出请求吸过去。用集群中位数给它一个
	// 合理的起点，才能让它以平均水平先参与竞争。
	//
	// 只统计 EWMATPOTSamples > 0 的实例；一个都没有时为 0，
	// 调用方（M7）据此按"不确定"处理，而不是按 0 处理。
	MedianTPOTMS float64
	// MaxConcurrency 是各实例当前并发的最大值，用于归一化。
	MaxConcurrency int64
	// TotalConcurrency 是集群当前在途请求总数。
	//
	// 用于计算"某个实例占了多大比例"——这是公平份额门控的输入。
	// 只看单实例的绝对值无法判断它是否被倾斜：5 个在途在两个实例间
	// 是均衡的，但集中在一个实例上就是倾斜。
	TotalConcurrency int64
	// InstanceCount 是实例总数。
	InstanceCount int
	// HealthyCount 是健康实例数。
	HealthyCount int
}

// Stats 计算某模型的集群统计。
//
// 为什么要用中位数给新节点做初值：新节点没有任何历史样本，
// 若把它的 EWMA TTFT 当作 0，它会被判定为"最快节点"而瞬间吸走全部流量
// （这就是冷启动偏置）。用集群中位数可以让新节点先以平均水平参与竞争。
func (r *Registry) Stats(model string) ClusterStats {
	return StatsFromViews(r.Instances(model))
}

// StatsFromViews 用调用方已经持有的实例快照计算集群统计。
// Pick 刚调用过 Instances，再调 Stats 会把同一批实例连同 RecentTPOTMS 窗口再复制一遍。
// 数字与对这批快照调用 Stats 相同：健康数、并发和中位数都只来自这些视图。
func StatsFromViews(views []InstanceView) ClusterStats {
	stats := ClusterStats{InstanceCount: len(views)}
	var ttfts []float64
	var tpots []float64
	for _, v := range views {
		if v.Healthy && v.Breaker != BreakerOpen {
			stats.HealthyCount++
		}
		if v.Signals.EWMASamples > 0 {
			ttfts = append(ttfts, v.Signals.EWMATTFTMS)
		}
		// TPOT 中位数只用**有 decode 样本**的实例估计。
		// 混入"样本数为 0、EWMA 恰为 0"的实例会把中位数拉低，
		// 让整个集群的 TPOT 基准失真——这与 TTFT 侧的处理同源。
		if v.Signals.EWMATPOTSamples > 0 {
			tpots = append(tpots, v.Signals.EWMATPOTMS)
		}
		if v.Signals.Concurrency > stats.MaxConcurrency {
			stats.MaxConcurrency = v.Signals.Concurrency
		}
		// 在途总数用于公平份额计算。只统计健康实例：
		// 不健康实例的在途请求不计入分母，否则会人为抬高"公平份额"，
		// 让健康实例的占比显得更低，从而失去约束作用。
		if v.Healthy && v.Breaker != BreakerOpen {
			stats.TotalConcurrency += v.Signals.Concurrency
		}
	}

	if len(ttfts) > 0 {
		stats.MedianTTFTMS = median(ttfts)
	}
	if len(tpots) > 0 {
		stats.MedianTPOTMS = median(tpots)
	}
	return stats
}

// median 计算中位数（不修改入参切片顺序）。
func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := make([]float64, len(xs))
	copy(cp, xs)
	// 插入排序：实例数量级很小（个位到几十），比 sort.Slice 更省开销。
	for i := 1; i < len(cp); i++ {
		v := cp[i]
		j := i - 1
		for j >= 0 && cp[j] > v {
			cp[j+1] = cp[j]
			j--
		}
		cp[j+1] = v
	}
	n := len(cp)
	if n%2 == 1 {
		return cp[n/2]
	}
	return (cp[n/2-1] + cp[n/2]) / 2
}
