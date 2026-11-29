// 模块边界声明
// 职责 样本时效衰减、负载保护和公平份额门控。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"sort"
	"time"

	"maas-smart-gateway/internal/registry"
)

// applyStalenessDecay 按信号新鲜度把 EWMA 向集群中位数回退。
//
// 解决的是一个自增强的流量倾斜问题，它源于"被摘除的节点反而看起来更快"：
//
//  1. 实例 A 因故被熔断摘除，这段时间它收不到任何请求；
//  2. A 的 EWMA 停在被摘除前的观测上，而实例 B 承接了全部流量；
//  3. B 因为排队等待，EWMA 升高（这是真实的、由负载导致的）；
//  4. A 恢复后，调度器比较 498ms(A) 与 783ms(B)，判定 A 更快；
//  5. 大量流量涌向 A，A 随即排队，P99 恶化；B 又变空闲……
//
// 结果就是本应分担负载的两个实例，实际变成"一个忙死一个闲着"，
// 整体 P99 明显变差。实测中这个倾斜可以达到 75% / 25%。
//
// 修正方式：一个很久没被采样的 EWMA 不代表它现在的速度，只代表
// "我们对它当前状态不了解"。因此按时间线性地把它的 TTFT 拉回集群基准——
// 刚恢复时先按平均水平参与竞争，随着它重新收到请求、产生新样本，
// EWMA 会自然收敛到真实值。
//
// 阈值取值：
//
//	grace 5 秒 ≈ 一个指标采集周期（collector 默认 5s）。超过一个周期
//	没有新样本，就说明这个实例在当前流量分布下没被选中，
//	它的 EWMA 已经不能代表"现在的它"。
//	full 20 秒 ≈ 两个熔断冷却（默认 10s）。保证被摘除过的节点恢复后
//	在 20 秒内以基准水平参与竞争，而不会长期带着旧观测占优。
const (
	stalenessGrace = 5 * time.Second
	stalenessFull  = 20 * time.Second
)

func (s *Scheduler) applyStalenessDecay(current, baseline float64, sig registry.Signals) float64 {
	if sig.LastSampleAt.IsZero() {
		// 没有时间戳（例如测试构造的信号或历史数据）：
		// 无法判断新鲜度，按原值使用，不引入额外不确定性。
		return current
	}

	stale := time.Since(sig.LastSampleAt)
	if stale <= stalenessGrace {
		return current
	}
	if stale >= stalenessFull {
		return baseline
	}

	ratio := float64(stale-stalenessGrace) / float64(stalenessFull-stalenessGrace)
	return current*(1-ratio) + baseline*ratio
}

// applyDecodeStalenessDecay 与 applyStalenessDecay 同构，作用于 decode 阶段的
// TPOT 样本，新鲜度依据 LastDecodeSampleAt。
//
// 为什么需要独立一份而不是复用同一个：TTFT 与 TPOT 的样本来源不同——
// **非流式请求贡献 TTFT 却不贡献 TPOT**（网关拿不到它的输出 Token 数）。
// 若两者共用 LastSampleAt，一批非流式流量就会把一个早已过期的 TPOT 样本
// 刷成"新鲜"，于是按陈旧值做出的判断继续自我强化，而表面上一切正常。
func (s *Scheduler) applyDecodeStalenessDecay(current, baseline float64, sig registry.Signals) float64 {
	if sig.LastDecodeSampleAt.IsZero() {
		// 没有时间戳（测试构造的信号或历史数据）：按原值使用，不引入额外不确定性。
		return current
	}
	if baseline <= 0 {
		// 集群里没有任何新鲜 TPOT 样本，没有可回退的基准。
		// 这里刻意不像 TTFT 那样回退到 0：TPOT 回退到 0 会被读成
		// "每 Token 零耗时"，即"无限快"，那是一个危险的方向。
		return current
	}

	stale := time.Since(sig.LastDecodeSampleAt)
	if stale <= stalenessGrace {
		return current
	}
	if stale >= stalenessFull {
		return baseline
	}
	ratio := float64(stale-stalenessGrace) / float64(stalenessFull-stalenessGrace)
	return current*(1-ratio) + baseline*ratio
}

// freshMedianTPOT 计算**仅基于新鲜 TPOT 样本**的中位数。
//
// 与 freshMedianTTFT 同一口径、同一理由：陈旧样本携带的是过期信息，
// 让它参与估计会把基准本身带偏，从而让倾斜"看起来合理"。
func freshMedianTPOT(views []registry.InstanceView, fallback float64) float64 {
	var scratch [64]float64
	fresh := scratch[:0]
	if len(views) > len(scratch) {
		fresh = make([]float64, 0, len(views))
	}
	for _, v := range views {
		if v.Signals.EWMATPOTSamples == 0 {
			continue
		}
		if !v.Signals.LastDecodeSampleAt.IsZero() &&
			time.Since(v.Signals.LastDecodeSampleAt) > stalenessFull {
			continue
		}
		fresh = append(fresh, v.Signals.EWMATPOTMS)
	}
	if len(fresh) == 0 {
		return fallback
	}
	return medianInPlace(fresh)
}

// freshMedianTTFT 计算**仅基于新鲜样本**的 TTFT 中位数。
//
// 为什么不能直接用全体样本的中位数作为回退基准：
//
//	集群中位数本身会被"被压垮的节点"抬高。设想 A 陈旧（300ms）、
//	B 正在承压（800ms），全体中位数是 550ms——正好落在两者之间。
//	把 A 拉到 550ms 之后，A 仍然比 B 快，倾向依然存在，
//	只是幅度小了一点。倾斜没有被真正消除。
//
//	正确做法是只用**新鲜样本**估计"这个集群在正常情况下的水平"。
//	陈旧样本携带的是过期信息，参与估计只会污染基准。
//	若所有样本都陈旧（极少见），退回全体中位数，至少不比现状更差。
func freshMedianTTFT(views []registry.InstanceView, fallback float64) float64 {
	var scratch [64]float64
	fresh := scratch[:0]
	if len(views) > len(scratch) {
		fresh = make([]float64, 0, len(views))
	}
	for _, v := range views {
		if v.Signals.EWMASamples == 0 {
			continue
		}
		if !v.Signals.LastSampleAt.IsZero() &&
			time.Since(v.Signals.LastSampleAt) > stalenessFull {
			continue
		}
		fresh = append(fresh, v.Signals.EWMATTFTMS)
	}
	if len(fresh) == 0 {
		return fallback
	}
	return medianInPlace(fresh)
}

// medianOf 计算中位数（不修改入参顺序）。
func medianOf(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := make([]float64, len(xs))
	copy(cp, xs)
	return medianInPlace(cp)
}

// medianInPlace only receives scratch slices owned by the calling operation.
func medianInPlace(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Float64s(xs)
	n := len(xs)
	if n%2 == 1 {
		return xs[n/2]
	}
	return (xs[n/2-1] + xs[n/2]) / 2
}

// loadGate 返回负载门控系数，取值 [0,1]，1 表示"完全空闲，亲和奖励可以给满"。
//
// 门控有两个维度，缺一不可：
//
//  1. **绝对负载**：显存、队列、并发、错误率。只要有一个维度饱和，
//     这个实例就不适合再接收"为了亲和"的流量。
//
//  2. **相对负载**（fairShareGate）：该实例在当前在途请求中的占比
//     是否已明显超过公平份额。
//
// 第二项是实测中补上的。仅看绝对负载不够——曾出现这样的情况：
// 两个同规格实例，因为亲和记录只存在于其中一个上，全部流量都压给它，
// 另一个完全空闲；而承压实例的绝对负载只有约 20%，绝对门控完全不生效。
// 结果是单实例吞吐被压到 5.7 req/s、P99 反而比不走网关更差。
//
// 根因在于：亲和是一个**持续存在**的奖励（记录在 TTL 内不衰减、
// 且每次成功都会刷新），一旦某个实例占先就会一直占先，
// 没有任何机制把它拉回来。必须有一个按比例分配的上限约束它，
// 否则亲和会退化成"永远只用一个实例"。
// loadGateAt 是 loadGate 的入口，负责把"预留"计入相对负载判断。
//
// 为什么要单独一层：公平份额门控必须看到**有效的**在途量
// （真实在途 + 未释放的预留），否则同一批次内的并发决策
// 会基于同一份旧快照一起涌向同一实例。详见 reserve 的说明。
//
// 关键点：**分子与分母都要计入预留**。
// 只把分子（本实例）加上预留、分母仍用真实总数，会人为抬高占比，
// 让所有实例看起来都超额——门控会无差别地把亲和全部取消，
// 等于把优化关掉。曾经只改分子时就是这个后果。
func (s *Scheduler) loadGateAt(v registry.InstanceView, stats registry.ClusterStats) float64 {
	return s.gateDetailAt(v, stats, nil).Final
}

// gateDetail 是负载门控的分解结果，供诊断接口与决策日志使用。
//
// 为什么要把两道门控的值都留出来：最终只暴露一个 AffinityGate 时，
// 无法判断某次取消亲和到底是"绝对负载高"还是"份额超了"——
// 而这两者的处置方式完全不同（前者要扩容量，后者是调度算法问题）。
type gateDetail struct {
	// Final 是最终生效的门控系数，等于各分量取最小值。
	Final float64
	// Instant 是瞬时并发/绝对负载门控的系数。
	Instant float64
	// Dispatch 是派发份额门控的系数。ShareValid 为 false 时它等于 1。
	Dispatch float64
	// Share 是该实例近期派发占比，ShareValid 为 false 时无意义。
	Share      float64
	ShareValid bool
}

// gateDetailAt 计算负载门控及其分解。
//
// 两道门控取**最小值**（即最严格的一个）而不是相乘：
// 相乘会让两道都不严重的门控叠加成严重惩罚（0.8×0.8=0.64），
// 使亲和在最需要它的时候被过度压制；取最小值则保证
// "只有真正触发的那一道"决定结果，可解释性也更强。
func (s *Scheduler) gateDetailAt(v registry.InstanceView, stats registry.ClusterStats, load *schedLoad) gateDetail {
	mine := s.effectiveInflightFrom(v, load)

	// 分母：所有候选实例的有效在途之和。
	var totalReserved int64
	if load != nil {
		totalReserved = int64(load.totalReserved)
	} else {
		totalReserved = int64(s.totalReserved())
	}
	total := stats.TotalConcurrency + totalReserved

	instant := s.loadGateWithCap(v.Signals, stats, mine, total, s.maxConcurrencyForGate(load))

	gd := gateDetail{Final: instant, Instant: instant, Dispatch: 1}

	// 读一次配置：门控余量可在配置里调整或关闭（0 = 关闭）。
	var margin float64
	if load != nil {
		margin = load.margin
	} else {
		margin = s.cfg.CumulativeShareMargin
	}

	// 第二道：派发份额门控。原理见 cumulativeShareGate。
	var share float64
	var ok bool
	if load != nil {
		share, ok = load.dispatchShare(v.ID)
	} else {
		share, ok = s.dispatchShare(v.ID)
	}
	if ok {
		gd.Share = share
		gd.ShareValid = true
		gd.Dispatch = cumulativeShareGate(share, stats, margin)
		gd.Final = math.Min(instant, gd.Dispatch)
	}

	return gd
}

// cumulativeShareGate 依据"该实例在近期派发中的占比"削减亲和奖励。
//
// 它与 fairShareGate 形状相同、阈值不同，差别在于输入量的**噪声水平**：
//
//	fairShareGate      输入瞬时并发占比，噪声大 → 必须留 1.0 倍余量（到 2 倍份额才归零）
//	cumulativeShareGate 输入衰减派发份额，噪声小 → 可以收紧到 0.5 倍余量
//
// 门槛为什么能收紧：之前把瞬时门控收紧到 0.25 倍余量时实测失稳
// （吞吐掉到 6.3 req/s、失败 114 次），原因是**噪声信号 + 激进阈值**
// 让门控在临界点反复抖动，调度在"给亲和 / 不给亲和"之间来回切换。
// 派发份额把噪声压掉了，同样的收紧不再引起抖动，而是形成平滑的负反馈。
//
// margin <= 0 表示关闭这道门控，直接返回 1（完全放行）。默认即为关闭。
//
// **关于这道门控的真实定位（消融实验结论，如实记录）**：
// 它最初是为了解决"两个相同实例长期 80/20 倾斜"而加的。
// 但后续定位到倾斜的真正原因是**熔断被客户端取消误触发**
// （见 registry.OnRequestEndCanceled）。修好之后：
//
//	不修 cancel：倾斜 70/30，P99 925.9ms
//	修 cancel   ：倾斜 50.6/49.4，P99 452.0ms
//
// 在此基础上做消融（其余条件完全相同，只改这一个参数）：
//
//	开启（0.5）：最大倾斜 3.0%，P99 452.0ms，吞吐 22.97 req/s
//	关闭（0）  ：最大倾斜 3.4%，P99 452.0ms，吞吐 22.88 req/s
//
// 差异落在噪声内，因此默认关闭。保留实现是为了在实例数更多、
// 或出现慢速漂移时可以用配置重新启用，而不必改代码。
func cumulativeShareGate(share float64, stats registry.ClusterStats, margin float64) float64 {
	if margin <= 0 {
		// 门控被显式关闭。
		return 1
	}

	healthy := stats.HealthyCount
	if healthy <= 1 {
		// 单实例部署下无所谓公平，亲和应完整生效。
		return 1
	}

	fair := 1.0 / float64(healthy)
	if share <= fair {
		return 1
	}
	excess := (share - fair) / (fair * margin)
	if excess >= 1 {
		return 0
	}
	return 1 - excess
}

func (s *Scheduler) maxConcurrencyForGate(load *schedLoad) int64 {
	if load != nil {
		return load.maxConc
	}
	return s.maxConcPerInstance()
}

// loadGate 保留原签名，供测试与不关心预留的调用方使用。
func (s *Scheduler) loadGate(sig registry.Signals, stats registry.ClusterStats) float64 {
	return s.loadGateWithCap(sig, stats, sig.Concurrency, stats.TotalConcurrency, s.maxConcurrencyForGate(nil))
}

func (s *Scheduler) loadGateWithCap(sig registry.Signals, stats registry.ClusterStats, inflight, totalInflight, maxConc int64) float64 {
	gate := 1.0

	// 显存水位：信号无效时按不确定处理（0.5），与评分逻辑保持一致。
	if sig.GPUValid {
		gate = math.Min(gate, 1.0-clamp01(sig.GPUUsage))
	} else {
		gate = math.Min(gate, 0.5)
	}

	// 队列深度：常规低并发保持 16 上界；高并发副本按容量等比放大，避免轻度波动归零。
	if sig.QueueDepthVal {
		queueNorm := 16.0
		if maxConc > 64 {
			queueNorm = max(16.0, float64(maxConc)/4.0)
		}
		gate = math.Min(gate, 1.0-clamp01(float64(sig.QueueDepth)/queueNorm))
	}

	// 实例自身上报的并发：低并发配置保持 32 参考点（兼容既有契约），
	// 高并发副本（maxConc > 64）按 1.5*maxConc 缩放，使满标称并发仍保留门控余量。
	if sig.BackendRunningVal {
		runningNorm := 32.0
		if maxConc > 64 {
			runningNorm = float64(maxConc) * 1.5
		}
		gate = math.Min(gate, 1.0-clamp01(float64(sig.BackendRunning)/runningNorm))
	}

	// 错误率高的实例即使是空闲的，也不该因为亲和而拿到流量。
	gate = math.Min(gate, 1.0-clamp01(sig.EWMAErrorRate))

	// 相对负载：超过公平份额的部分按比例削减亲和奖励。
	effectiveStats := stats
	effectiveStats.TotalConcurrency = totalInflight
	gate = math.Min(gate, fairShareGate(inflight, effectiveStats))

	if gate < 0 {
		return 0
	}
	return gate
}

// fairShareGate 依据"该实例在在途请求中的占比"削减亲和奖励。
//
//	占比 ≤ 公平份额        → 系数 1，不打折
//	占比达到 2 倍公平份额   → 系数 0，亲和奖励完全取消
//
// 门槛取 1.25 倍（而不是 2 倍）是实测调出来的。原取 2 倍时，
// 亲和仍然会形成自增强闭环：
//
//	某实例先服务了热点前缀 → 该前缀的亲和记录只存在于它身上
//	→ 所有同前缀请求都倾向它 → 它承接约 60% 流量
//	→ 占比 1.2 倍公平份额，门控只削掉两成亲和（0.20 → 0.16）
//	→ 0.16 的奖励仍然压过其他实例 → 占比继续上升 → 锁定在 60/40
//
// 实测在 14 req/s、16 并发下，这个闭环让单实例承压 60%，
// P99 从 680ms 恶化到 1270ms。分段采样显示倾斜从第 10 秒就已经形成。
//
// 收紧到 1.25 倍后，占比一旦超过公平份额 25% 就完全取消亲和奖励，
// 环流被打断：超额实例失去亲和优势，请求自然回到空闲实例，
// 而后者一旦服务了该前缀也会建立起自己的亲和记录。
//
// 之所以不取"超过即归零"（1.0 倍）：真实流量本就不均匀，且计数有精度限制，
// 留 25% 余量可避免门控在临界点上频繁抖动。
//
// 只在有多个健康实例时生效：单实例部署下无所谓公平，亲和应完整生效。
func fairShareGate(concurrency int64, stats registry.ClusterStats) float64 {
	healthy := stats.HealthyCount
	if healthy <= 1 {
		return 1
	}

	totalInflight := stats.TotalConcurrency
	if totalInflight <= 0 {
		// 集群当前完全空闲：没有倾斜可言，亲和可以完整生效。
		//
		// 这一条很关键：压测与生产中都大量存在"上一个请求刚结束、
		// 下一个还没进来"的间隙。若此时代码按 0 占比处理，
		// 亲和就会被无谓地取消掉，等于把优化白白关掉。
		return 1
	}

	share := float64(concurrency) / float64(totalInflight)
	fair := 1.0 / float64(healthy)

	if share <= fair {
		return 1
	}
	excess := (share - fair) / (fair * fairShareMargin)
	if excess >= 1 {
		return 0
	}
	return 1 - excess
}

// fairShareMargin 是"超出公平份额多少比例即完全取消亲和"的余量。
//
// 取 1.0（即占比达到 2 倍公平份额时归零）是实测选定的值。
// 曾收紧到 0.25 试图更激进地打断亲和闭环，结果反而更差：
// 门控过于频繁地取消亲和，使调度在"给亲和 / 不给亲和"之间来回切换，
// 实测出现吞吐掉到 6.3 req/s、失败 114 次的失稳。
//
// 结论：这个参数当前不是主要矛盾。真正导致高负载下 P99 变差的是
// 后端瞬时并发尖峰（见 artifacts/P5_FINDINGS.md 的分析），
// 继续收紧门控只会引入新的失稳。
const fairShareMargin = 1.0
