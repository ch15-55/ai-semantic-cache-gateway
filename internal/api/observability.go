package api

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"sync"
	"time"

	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// metricsCacheResult 把内部缓存状态常量映射为指标标签值。
//
// 单独做一层映射而不是直接把 cacheStatus 字符串当标签：标签值属于
// 对外契约（Grafana 面板、告警规则都依赖它），而内部常量可能重命名。
// 两者解耦后，内部改名不会静默破坏已上线的看板。
func metricsCacheResult(state string) metrics.CacheResult {
	switch state {
	case cacheStatusHit:
		return metrics.CacheResultHit
	case cacheStatusMerged:
		return metrics.CacheResultMerged
	case cacheStatusMiss:
		return metrics.CacheResultMiss
	case cacheStatusBypass:
		return metrics.CacheResultBypass
	case cacheStatusError:
		return metrics.CacheResultError
	default:
		return metrics.CacheResultDisabled
	}
}

// recordRequestMetrics 记录一次请求的最终指标。
//
// 由 defer 在处理器返回时调用，保证无论是正常返回、错误返回还是
// panic 恢复后，指标都被记录一次。漏记会让 QPS 与错误率长期偏低，
// 而监控数据偏低比偏高更危险——它会掩盖真实故障。
func (s *Server) recordRequestMetrics(fields map[string]any, start time.Time) {
	addTTFTPredictionResidual(fields)
	if s.sched != nil && fields["ttft_prediction_residual_valid"] == true {
		// Calibration must be keyed by the backend that generated the request.
		// `ttft_metric_backend_id=cache` is the cache-write clock and must not
		// turn a backend MISS into a synthetic "cache" residual bucket.
		backend, _ := fields["backend_id"].(string)
		if backend == "" {
			backend, _ = fields["ttft_metric_backend_id"].(string)
		}
		class, _ := fields["output_class"].(string)
		identityGeneration, _ := fields["backend_identity_generation"].(uint64)
		if parsed, ok := routing.ParseOutputClass(class); ok {
			if residual, ok := fields["ttft_prediction_residual_ms"].(float64); ok && backend != "" {
				s.sched.ObserveTTFTResidual(backend, identityGeneration, parsed, residual)
			}
		}
	}
	if s.metrics == nil {
		return
	}

	model, _ := fields["model"].(string)
	if model == "" {
		model = "unknown"
	}
	status, _ := fields["status"].(int)
	cacheStatus, _ := fields["cache_status"].(string)
	stream, _ := fields["stream"].(bool)

	s.metrics.RecordRequest(model, status, string(metricsCacheResult(cacheStatus)), stream, time.Since(start))

	backendID, _ := fields["backend_id"].(string)
	if metricBackendID, ok := fields["ttft_metric_backend_id"].(string); ok && metricBackendID != "" {
		backendID = metricBackendID
	}
	if backendID != "" {
		ttftDuration := time.Duration(0)
		if ttftNS, ok := fields["ttft_ns"].(int64); ok && ttftNS > 0 {
			ttftDuration = time.Duration(ttftNS)
		} else if ttft, ok := fields["ttft_ms"].(int64); ok && ttft > 0 {
			ttftDuration = time.Duration(ttft) * time.Millisecond
		}
		if ttftDuration > 0 {
			s.metrics.ObserveTTFT(model, backendID, string(metricsCacheResult(cacheStatus)), ttftDuration)

			// ---- 冻结 §7：TTFT 维度的预测偏差 ----
			//
			// 决策时把 predicted_ttft_ms 写进了请求级 fields，实际 TTFT
			// 在这里才知道。两者配对即得偏差。**实际值缺失时不写**：
			// 用 0 当实际值会画出一条贴着 y=x 的假直线，
			// 而那正是"预测很准"的图形特征——一个会导致错误结论的假象。
			if tier, ok := metrics.NormalizeTier(decisionTier(fields)); ok {
				if predicted, ok := fields["predicted_ttft_ms"].(float64); ok && fields["ttft_prediction_residual_valid"] == true {
					observePredictionError(s.metrics, metrics.KindTTFT, tier, predicted, upstreamFirstVisibleTTFTMS(fields), true)
				}
			}
		}
	}
}

// addTTFTPredictionResidual pairs the decision-time prediction with the
// completed request's actual first-token time. Positive values mean the
// predictor underestimated latency. Cache replay and merge waiters are
// excluded because they did not execute this request on a backend.
func addTTFTPredictionResidual(fields map[string]any) {
	if fields == nil {
		return
	}
	status, _ := fields["status"].(int)
	terminal, _ := fields["terminal"].(string)
	if status < 200 || status >= 300 || terminal != "" {
		return
	}
	if stream, _ := fields["stream"].(bool); !stream || fields["backend_generation_complete"] != true {
		return
	}
	cacheStatus, _ := fields["cache_status"].(string)
	if cacheStatus == "HIT" || cacheStatus == "MERGED" || cacheStatus == "STORED_HIT" || cacheStatus == "MERGE_WAITER" {
		return
	}
	predicted, predictedOK := fields["predicted_ttft_ms"].(float64)
	if !predictedOK || predicted <= 0 || math.IsNaN(predicted) || math.IsInf(predicted, 0) {
		return
	}
	actual := upstreamFirstVisibleTTFTMS(fields)
	if actual <= 0 {
		return
	}
	fields["ttft_prediction_residual_valid"] = true
	fields["ttft_prediction_residual_ms"] = actual - predicted
}

// decisionTier 从请求级字段里取本次的输出长度档位。
//
// 档位由 M7 在决策时写入 `fields["output_class"]`（M11 不自己算档位——
// 档位口径属于 M7，复制一份到接入层必然与 M7 漂移）。
func decisionTier(fields map[string]any) string {
	tier, _ := fields["output_class"].(string)
	return tier
}

// recordCacheLookupMetric 记录一次缓存查询结果。
func (s *Server) recordCacheLookupMetric(state string, layer string) {
	if s.metrics == nil {
		return
	}
	s.metrics.RecordCacheLookup(metricsCacheResult(state))
	if layer != "" {
		s.metrics.RecordCacheLayerHit(layer)
	}
}

// StatsCollector 周期性把注册中心与缓存的运行时状态同步为指标。
//
// 为什么需要它：实例健康、熔断状态、EWMA TTFT、缓存条目数都是持续变化的
// 状态量，用 Gauge 表达。若只在请求路径上更新，没有请求时看板就会显示
// 停滞的旧值，无法反映真实状态。
type StatsCollector struct {
	server   *Server
	registry *registry.Registry
	interval time.Duration

	// lastMerged 记录上次同步时的合并累计值，用于对单调递增的量做差分。
	lastMerged int64
	// lastCacheStores / lastCacheStoreErrors / lastCacheEvictions 同理：
	// 缓存侧的三个家族在 M8 里是**累计量**，而 Prometheus Counter 只接受
	// Add 增量，因此必须在采集侧做差分（与 lastMerged 同一处理）。
	lastCacheStores      int64
	lastCacheStoreErrors int64
	lastL1Evictions      int64
	lastL1Expired        int64
	lastL2Evictions      int64
	lastL2Expired        int64

	// lastControl 记录上一轮各实例的守卫累计计数，用于把"进入 / 退出次数"
	// 这类**累计量**转成 Counter 增量。
	lastControl map[string]controlCounters

	// inflightWindow 是"在途请求数是否越过放大拐点"的采样窗口。
	//
	// 为什么需要它而不是直接从直方图读：Prometheus 侧当然可以算出
	// `1 − rate(bucket{le="6"})`，但那是**查询期**的事；而诊断报告里需要
	// 一个**当场可引用**的数（"mock-a 有 x% 的采样时间处在放大区"）。
	// 窗口很小（32 个采样点），只服务于这个 Gauge，不参与任何控制律。
	inflightWindow map[string]*inflightSamples

	// tpotWindow 是纯解码 TPOT 的**按 {模型 × 档位}** 滚动窗口，
	// 用于在进程内算出 P95 / P99（任务书要求这两个量**独立**）。
	tpotWindow map[string]*tpotSamples

	// tpotMu 保护 tpotWindow **以及窗口内的样本本身**
	// （`tpotSamples.values` / `next` / `filled`）。
	//
	// 为什么必须有这把锁（**实测崩溃，不是预防性改动**）：一次真机对照轮次里
	// 网关进程以 `fatal error: concurrent map writes` 直接退出，随后该轮全部
	// 请求连接被拒（实测 240/240 失败）。栈顶就是 `observeDecode` 里对
	// `tpotWindow` 的写入：请求 goroutine 在写这张表，而**采集 goroutine**
	// 同时在 `flushDecodeTPOTQuantiles` 里 range 它（每 `metrics.stats_interval_ms`
	// 一次），两边都没有锁。`decodeMu` 只覆盖 `lastDecode` / `lastDecodeAt`
	// 两张表，这张表是后来加的，没有一并纳入。
	//
	// 顺带修掉同一处的一个数据竞争：`tpotSamples.observe`（请求 goroutine）
	// 与 `tpotSamples.quantile`（采集 goroutine）读写同一个定长环形缓冲，
	// 无锁并发会同时产出**撕裂的分位数**与竞态告警。因此这里的锁粒度取
	// "整张表 + 样本"，而不是只锁 map。
	//
	// 注意：`fatal error` 是**不可恢复**的（不是 panic，`recover()` 拦不住），
	// 所以这一处只能靠加锁，不能靠兜底。
	tpotMu sync.Mutex

	// lastDecode / lastDecodeAt 是每个实例**最近一次**的 DecodeObservation
	// 及其发生时刻，供 `?explain=` 的"近期信号"读取（冻结 §1 的第四处投影）。
	//
	// 只保留最近一次而不是一个窗口：诊断接口要回答的是"这台现在凭什么
	// 被这样调度"，而调度器读的就是最近一次观测（经 M4 的 EWMA）。
	// 保留历史会让接口显示一个与决策依据无关的数。
	//
	// map 的键是**实例 ID**（不是模型×档位）：近期信号是"这台机器上发生了什么"。
	// 只在请求 goroutine 上写、在诊断请求上读，用下面的 mu 保护。
	lastDecode   map[string]DecodeObservation
	lastDecodeAt map[string]time.Time
	// decodeMu 保护上面两张表。粒度取整张表而不是每实例一条：
	// 写入频率是"每请求一次"，竞争可以忽略，而一把锁让"读两张表看到
	// 不一致的快照"这类问题从结构上消失。
	decodeMu sync.RWMutex

	// lastGuardReason 记录上一轮各实例的守卫迁移原因，用于把轮询到的
	// "当前原因"转成边沿触发的计数（见 recordGuardProjection）。
	lastGuardReason map[string]string

	// lastReleaseWakeups 记录上一轮各 `(lane, coalesced)` 的**累计**唤醒
	// 次数（键与 `QueueStats.ReleaseWakeups` 一致，由 M7 的
	// `ReleaseWakeupKey` 拼出）。
	//
	// 需要它的原因与 lastMerged / lastControl 完全相同：M7 侧是累计量，
	// 而 Prometheus Counter 只接受增量。直接 `Add(累计值)` 会让每次同步
	// 都把历史再加一遍，指标指数膨胀。
	lastReleaseWakeups map[string]int64
}

// controlCounters 是一个实例的守卫累计计数快照（差分用）。
type controlCounters struct {
	guardEntries int64
	guardExits   int64
	guardDec     int64
	guardInc     int64
	ampEntries   int64
	ampExits     int64
	ampDec       int64
	ampInc       int64
	known        bool
}

// inflightSamples 是一个实例的在途采样窗口（定长环形）。
type inflightSamples struct {
	values []int64
	next   int
	filled bool
	above  int
}

// observe 记录一个采样值并返回（当前窗口内越过拐点的占比, 是否已有样本）。
//
// 用定长窗口而不是"累计计数"：拐点是可配置的，配置一变，累计计数的
// 历史部分就带着旧拐点的口径。窗口只有 32 个点，拐点改变后最多 32 个
// 采集周期就完全换血，而采集周期是秒级——口径漂移被限制在一个很短的时间里。
func (s *inflightSamples) observe(v, knee int64, window int) (float64, bool) {
	if s.values == nil {
		s.values = make([]int64, window)
	}
	// 滑出窗口的那个值要先从"越界计数"里扣掉，否则占比只增不减。
	if s.filled && s.values[s.next] > knee {
		s.above--
	}
	s.values[s.next] = v
	if v > knee {
		s.above++
	}
	s.next = (s.next + 1) % window
	if s.next == 0 {
		s.filled = true
	}
	n := s.next
	if s.filled {
		n = window
	}
	if n == 0 {
		return 0, false
	}
	return float64(s.above) / float64(n), true
}

// tpotSamples 是一个 {模型 × 档位} 的纯解码 TPOT 滚动窗口。
type tpotSamples struct {
	values []float64
	next   int
	filled bool
}

const (
	// inflightSampleWindow 是在途采样窗口长度（个采样点）。
	inflightSampleWindow = 32
	// tpotSampleWindow 是解码 TPOT 分位数的滚动窗口长度（个样本）。
	//
	// 取 512：分位数需要足够的样本才有意义，而 512 个样本在 23 req/s 下
	// 约 22 秒的流量——与"一个实验轮次的时间尺度"同量级，既不会把
	// 实验早期的状态一直带在后面，也不会因为样本太少而不稳。
	tpotSampleWindow = 512
)

// quantile 返回窗口内（已填充部分）的 q 分位（线性插值，与 M7 的
// percentileOf 同一口径——两处的分位数若口径不同，报告里就没法互相对照）。
func (s *tpotSamples) quantile(q float64) (float64, bool) {
	n := s.next
	if s.filled {
		n = len(s.values)
	}
	if n == 0 {
		return 0, false
	}
	sorted := make([]float64, n)
	copy(sorted, s.values[:n])
	sort.Float64s(sorted)
	if n == 1 {
		return sorted[0], true
	}
	pos := q * float64(n-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo], true
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac, true
}

func (s *tpotSamples) observe(v float64) {
	if s.values == nil {
		s.values = make([]float64, tpotSampleWindow)
	}
	s.values[s.next] = v
	s.next = (s.next + 1) % len(s.values)
	if s.next == 0 {
		s.filled = true
	}
}

// NewStatsCollector 创建状态同步器。
//
// 它同时在 Server 上挂一条自引用：请求收尾路径需要把每一个纯解码 TPOT
// 样本喂进滚动窗口（见 Server.stats 的说明）。挂接发生在这里而不是
// `Run` 里，是因为 `Run` 是后台 goroutine，而喂样本发生在请求 goroutine
// 上——两者之间必须有一次**先于任何请求**的发布，构造函数是唯一
// 满足这个时序的位置（main 在启动 HTTP 服务之前构造它）。
func NewStatsCollector(s *Server, reg *registry.Registry, interval time.Duration) *StatsCollector {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	c := &StatsCollector{
		server:             s,
		registry:           reg,
		interval:           interval,
		lastControl:        make(map[string]controlCounters),
		inflightWindow:     make(map[string]*inflightSamples),
		tpotWindow:         make(map[string]*tpotSamples),
		lastDecode:         make(map[string]DecodeObservation),
		lastDecodeAt:       make(map[string]time.Time),
		lastGuardReason:    make(map[string]string),
		lastReleaseWakeups: make(map[string]int64),
	}
	if s != nil {
		s.stats = c
	}
	return c
}

// Run 周期同步，直到 ctx 结束。
func (c *StatsCollector) Run(ctx context.Context) {
	if c.server == nil || c.server.metrics == nil {
		return
	}

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	c.sync()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.sync()
		}
	}
}

// sync 执行一次同步。
func (c *StatsCollector) sync() {
	m := c.server.metrics
	if m == nil {
		return
	}

	c.syncInstances(m)
	c.syncCache(m)
	// 容量释放唤醒（冻结 §6/§7 的 D8）：M7 只提供累计计数，消费方是
	// `routecache_capacity_release_wakeups_total`，因此与缓存侧同样在
	// 采集周期上做差分透传。
	c.syncCapacityReleaseWakeups(m)
	// 纯解码 TPOT 的 P95 / P99 在采集周期上重算（样本写入不排序，
	// 否则排序会落进请求路径）。
	c.flushDecodeTPOTQuantiles(m)
}

// syncInstances 同步实例状态。
func (c *StatsCollector) syncInstances(m *metrics.Metrics) {
	if c.registry == nil {
		return
	}
	views := c.registry.AllInstances()
	// 过载状态在 M7（它才做"该不该选"的判断），不在 M4 的快照里。
	// 过载门未启用时返回空 map，此时对应的 Gauge 不写入。
	overload := map[string]string{}
	var sched *routing.Scheduler
	if s := c.server.Scheduler(); s != nil {
		sched = s
		overload = s.OverloadSnapshot()
	}
	// 控制器与吞吐：两者都来自 M7 的**同一份状态**，因此在这里取一次。
	//
	// 这一组是"是谁把并发压下来的"的直接答案：
	//
	//	adaptive_slots      控制器当前收敛到几个槽位（生效预算的上界）
	//	tail_guard_state    尾保护有没有在压
	//	amp_guard_state     放大守卫有没有在压
	//	output_tokens_per_s 选点当时认为这台有多快（容量评分的分母）
	//	capacity_source     这个快速度是实测的还是兜底的
	var control map[string]routing.ControlStateView
	var throughput map[string]float64
	var capSource map[string]string
	if sched != nil {
		control = sched.ControlSnapshot()
		throughput = sched.CapacitySnapshot()
		capSource = sched.CapacitySourceSnapshot()
	}
	// 拐点：放大守卫与"越过拐点的采样占比"**必须用同一个数**。
	// M7 未启用放大守卫时该键仍有默认值（6），因此这个 Gauge 在
	// 守卫关闭时同样有定义——它描述的是后端的物理拐点，与守卫开不开无关。
	knee := routing.DefaultAmplificationKneeInflight
	if sched != nil {
		knee = sched.AmplificationKnee()
	}
	items := make([]metrics.InstanceSnapshot, 0, len(views))
	for _, v := range views {
		// 瞬时 TPOT 优先，回退到请求结束后的 EWMA TPOT。
		//
		// 为什么优先瞬时值：decode_pressure（= tokens_inflight × TPOT）
		// 回答的是"现在把这些积压做完要多久"，而"现在"的速度正是瞬时值
		// 在测的量。EWMA 是请求结束后的观测，对正在进行的负载反应慢——
		// 用它会系统性低估正在变慢的实例的压力。
		tpotMS := v.Signals.EWMATPOTMS
		tpotValid := v.Signals.EWMATPOTSamples > 0
		instantValid := v.Signals.InstantTPOTSamples > 0 && v.Signals.InstantTPOTMS > 0
		if instantValid {
			tpotMS = v.Signals.InstantTPOTMS
			tpotValid = true
		}

		snap := metrics.InstanceSnapshot{
			ID:       v.ID,
			Model:    v.Model,
			Healthy:  v.Healthy,
			Breaker:  int(v.Breaker),
			Inflight: v.Signals.Concurrency,
			// EWMA 在内部以毫秒存储，指标统一用秒。
			EWMATTFT: v.Signals.EWMATTFTMS / 1000.0,
			GPU:      v.Signals.GPUUsage,
			GPUValid: v.Signals.GPUValid,
			Failures: v.Failures,

			// ---- decode 负载 ----
			//
			// TPOT 与长请求占比来自**网关请求路径**（样本数 > 0 即有效），
			// 与 /metrics 采集成功与否无关；其余三项来自后端采集，
			// 有效性直接取 M4 的有效位。
			//
			// 单位：M4 的 EWMATPOTMS 是毫秒，指标口径与 instance_ewma_ttft_seconds
			// 保持一致，因此这里同样 /1000 转成秒。
			EWMATPOT:              v.Signals.EWMATPOTMS / 1000.0,
			EWMATPOTValid:         v.Signals.EWMATPOTSamples > 0,
			DecodeQueue:           v.Signals.DecodeQueueDepth,
			DecodeQueueValid:      v.Signals.DecodeQueueDepthVal,
			DecodingTokens:        v.Signals.DecodingTokens,
			DecodingTokensValid:   v.Signals.DecodingTokensVal,
			LongRequestRatio:      v.Signals.LongRequestRatio,
			LongRequestRatioValid: v.Signals.LongRequestSamples > 0,
			KVCacheUsage:          v.Signals.KVCacheUsage,
			KVCacheUsageValid:     v.Signals.KVCacheUsageVal,

			// ---- 剩余 Token 工作量与三级过载门 ----
			//
			// 前两项是网关侧权威值：始终写入，0 表示确实空闲，
			// 而不是"采集不到"。
			TokensInflight: v.Signals.TokensInflight,
			ActiveDecode:   v.Signals.ActiveDecode,
			// 瞬时 TPOT 只在有过瞬时样本时写入。
			InstantTPOT:      v.Signals.InstantTPOTMS / 1000.0,
			InstantTPOTValid: instantValid,
			// decode_pressure = tokens_inflight × EWMA_TPOT。
			//
			// 量纲是"毫秒"：Token 数 × 每 Token 毫秒数 = 把当前在途 Token
			// **串行**处理完所需的时间。它是预计排队时间的分子——M7 除以
			// 实例的并行度就得到排队时间。这里按仓库的秒制约定 /1000。
			DecodePressure:      float64(v.Signals.TokensInflight) * tpotMS / 1000.0,
			DecodePressureValid: tpotValid,
		}
		if state, ok := overload[v.ID]; ok {
			snap.OverloadValid = true
			switch state {
			case routing.OverloadCongested.String():
				snap.Overload = routing.OverloadCongested.StateCode()
			case routing.OverloadOverloaded.String():
				snap.Overload = routing.OverloadOverloaded.StateCode()
			default:
				snap.Overload = routing.OverloadNormal.StateCode()
			}
		}
		items = append(items, snap)

		// ---- 归因面：在途分布、吞吐、控制器与守卫状态 ----
		//
		// 全部由**本次采样**派生，因此不需要额外的读取或锁。
		c.recordInflightAndControl(m, v, snap.Inflight, knee, control, throughput, capSource)
	}
	m.UpdateInstances(items)
}

// recordInflightAndControl 写入某实例的归因读数。
//
// 拆成独立的函数而不是继续堆在 syncInstances 里：syncInstances 负责
// "M4 快照 → M2 实例快照"的搬运，而这里负责"M7 控制器状态 → M2 归因读数"
// 的搬运，两者的数据来源与失效模式都不同（前者是后端状态，后者是网关
// 自己的控制回路）。
func (c *StatsCollector) recordInflightAndControl(
	m *metrics.Metrics,
	v registry.InstanceView,
	inflight int64,
	knee int64,
	control map[string]routing.ControlStateView,
	throughput map[string]float64,
	capSource map[string]string,
) {
	// 在途请求数的**分布**：每次采集观察一个当前值。
	//
	// 这是本次唯一一个"靠反复采样才有意义"的读数。既有的
	// instance_inflight 是 Gauge，只有瞬时值 —— p50 / p90 / p99 与
	// "conc > 拐点的占比"都无法从它得到，而"mock-a 的生命周期并发
	// 到底被压到了几"正是本次归因必须回答的问题。
	m.ObserveInstanceInflight(v.ID, v.Model, inflight)

	w := c.inflightWindow[v.ID]
	if w == nil {
		w = &inflightSamples{}
		c.inflightWindow[v.ID] = w
	}
	if ratio, ok := w.observe(inflight, knee, inflightSampleWindow); ok {
		m.SetInstanceInflightAboveKnee(v.ID, v.Model, ratio)
	}

	// 实时吞吐：值已在 M7 算好（CapacitySnapshot），这里只搬运。
	if tps, ok := throughput[v.ID]; ok {
		m.SetInstanceThroughput(v.ID, v.Model, tps)
	}
	// 吞吐来源：四选一，切换时把旧值清零（否则会留下两条同时为 1 的序列）。
	if src, ok := capSource[v.ID]; ok {
		m.ClearInstanceCapacitySources(v.ID, v.Model, []string{"fresh", "last", "cluster", "min", "stale", "none"}, src)
		m.SetInstanceCapacitySource(v.ID, v.Model, src)
	}

	// 控制器与两个守卫。
	//
	// "有效性"用**控制器是否启用**表达：未启用时不写这两个 Gauge，
	// 与 instance_gpu_usage_ratio / instance_overload_state 同一约定——
	// 写 0 会让人以为"守卫开着且一切正常"。
	if cv, ok := control[v.ID]; ok && cv.Slots > 0 {
		m.SetControlState(v.ID, v.Model, cv.Slots, cv.InGuard, true, cv.InAmpGuard, true)
		c.recordGuardTransitions(m, v, cv)
	}
	c.recordGuardProjection(m, v, control)
}

// recordGuardProjection 把冻结 §5 的三条守卫读数写进 Prometheus。
//
//	guard_state            当前处于三个枚举状态中的哪一个（Gauge，切换时旧值写 0）
//	guard_transition_total 迁移**原因**的计数（Counter，边沿触发）
//	guard_baseline_age_ms  基线年龄（Gauge）
//
// # 为什么迁移原因用"边沿触发"计数
//
// M11 是按采集周期**轮询** M7 的只读视图的，看不到事件流；因此只能
// "发现原因与上一轮不同就记一次"。这与 `recordGuardTransitions` 对
// `guard_transitions_total` 的差分处理是同一手法，但必须写清它的边界：
//
//	同一个采集周期内原因变化两次 → 只记最后一次。
//
// 采集周期是秒级（见 NewStatsCollector），而守卫状态的迁移受冷却与滞回
// 约束（`hold_cooldown` / `hold_hysteresis`），秒级内的双跳是被刻意抑制的。
// **精确计数应由 M7 的迁移事件直接写这一个家族**——那需要 M7 侧接线，
// 已登记在报告的越界/依赖清单里；M11 不实现迁移判定（铁律 1）。
func (c *StatsCollector) recordGuardProjection(
	m *metrics.Metrics,
	v registry.InstanceView,
	control map[string]routing.ControlStateView,
) {
	cv, ok := control[v.ID]
	if !ok {
		return
	}
	facts := guardFacts(nil, &cv, nil, time.Now())

	if state, ok := facts["guard_state"].(string); ok && state != "" {
		m.SetGuardState(v.ID, state)
	}
	if age, ok := facts["baseline_age_ms"].(int64); ok {
		m.SetGuardBaselineAge(v.ID, float64(age))
	}

	reason, _ := facts["transition_reason"].(string)
	prev := c.lastGuardReason[v.ID]
	if reason != "" && reason != prev {
		m.RecordGuardTransitionReason(v.ID, reason)
	}
	// 原因消失（守卫退出且 M7 不再提供原因）时把上一轮清空，
	// 否则"退出后再次以同一原因进入"不会被计数——那正是最该被看见的一次。
	c.lastGuardReason[v.ID] = reason
}

// recordGuardTransitions 把 ControlSnapshot 里的**累计计数**转成 Counter 增量。
//
// 为什么必须差分：`guardEntries` 这类量在 M7 里是"自进程启动以来的累计值"，
// 而 Prometheus 的 Counter 只能 Add 增量；直接 Add 累计值会每轮再加一遍，
// 指标指数膨胀（同一个坑在 `lastMerged` 上已经踩过一次）。
//
// 首次见到某实例时只登记基线、不补记历史：进程启动到现在的那一段
// 没有对应的"发生时刻"，补记会让第一轮出现一个无法归因的巨大台阶。
func (c *StatsCollector) recordGuardTransitions(m *metrics.Metrics, v registry.InstanceView, cv routing.ControlStateView) {
	cur := controlCounters{
		guardEntries: cv.GuardEntries,
		guardExits:   cv.GuardExits,
		guardDec:     cv.Decreases,
		guardInc:     cv.Increases,
		ampEntries:   cv.AmpEntries,
		ampExits:     cv.AmpExits,
		ampDec:       cv.AmpDecreases,
		ampInc:       cv.AmpIncreases,
		known:        true,
	}
	prev, seen := c.lastControl[v.ID]
	c.lastControl[v.ID] = cur
	if !seen {
		return
	}
	emit := func(guard, event string, delta int64) {
		for i := int64(0); i < delta; i++ {
			m.RecordGuardTransition(v.ID, v.Model, guard, event)
		}
	}
	emit(routing.GuardKindTail, metrics.GuardEventEnter, cur.guardEntries-prev.guardEntries)
	emit(routing.GuardKindTail, metrics.GuardEventExit, cur.guardExits-prev.guardExits)
	emit(routing.GuardKindTail, metrics.GuardEventDecrease, cur.guardDec-prev.guardDec)
	emit(routing.GuardKindTail, metrics.GuardEventIncrease, cur.guardInc-prev.guardInc)
	emit(routing.GuardKindAmplification, metrics.GuardEventEnter, cur.ampEntries-prev.ampEntries)
	emit(routing.GuardKindAmplification, metrics.GuardEventExit, cur.ampExits-prev.ampExits)
	emit(routing.GuardKindAmplification, metrics.GuardEventDecrease, cur.ampDec-prev.ampDec)
	emit(routing.GuardKindAmplification, metrics.GuardEventIncrease, cur.ampInc-prev.ampInc)
}

// observeDecode 消费**一个** DecodeObservation（冻结 §1 的第四与第五处投影）。
//
// 它做两件事，两件都只读同一个不可变值：
//
//	① 把纯解码 TPOT 喂进 {模型 × 档位} 滚动窗口（P95 / P99 两个独立 Gauge）
//	② 记住每个实例**最近一次**的观测，供 `?explain=` 的"近期信号"读取
//
// 与 `routecache_decode_tpot_seconds` 直方图**由同一个对象派生**：
// 两处的样本必须同源，否则分位数与分布会对不上，而且对不上时无法判断
// 是哪一边错了。
//
// ⚠️ 只有 `obs.Valid` 的样本才进窗口。命中/回放（`cache_replay`）与
// 各种"测不出来"的样本进来会把 0 值混进 TPOT 分位，让一个其实很慢的
// 实例看起来变快——冻结 §1 明文禁止。
//
// 为什么分位数要在进程内算：任务书 §七 要求 `decode_tpot_p95` 与
// `decode_tpot_p99` **独立**，而唯一的每实例纯解码直方图没有 `instance`
// 标签（加标签属于 M2 高危红线）。进程内滚动窗口是那条红线之外唯一能
// 给出"当场可引用的 P95 / P99"的路子。
func (c *StatsCollector) observeDecode(
	m *metrics.Metrics,
	backendID, model, class string,
	obs DecodeObservation,
) {
	if c == nil {
		return
	}
	// ② 近期信号：**无论是否有效都记**。诊断接口要回答的恰恰可能是
	// "这台最近一次观测为什么被禁用了"，只记有效样本会让这个问题无解。
	if backendID != "" {
		c.decodeMu.Lock()
		c.lastDecode[backendID] = obs
		c.lastDecodeAt[backendID] = time.Now()
		c.decodeMu.Unlock()
	}
	if !obs.Valid || m == nil || model == "" || class == "" || obs.TPOTPureMS <= 0 {
		return
	}
	// ① 滚动窗口。
	//
	// 取窗口与写样本必须在**同一把锁**内：漏掉任何一半，`observeDecode`
	// 都会与采集 goroutine 的 range/quantile 撞车（实测 `fatal error:
	// concurrent map writes`，整进程退出）。样本写入本身很短（一次数组
	// 赋值），因此这里不需要为"锁的持有时间"做取舍。
	key := model + "\x00" + class
	c.tpotMu.Lock()
	w := c.tpotWindow[key]
	if w == nil {
		w = &tpotSamples{}
		c.tpotWindow[key] = w
	}
	w.observe(obs.TPOTPureMS / 1000.0)
	c.tpotMu.Unlock()
	// 每个样本都刷新一次 Gauge 会让写入变成热路径上的 O(n log n) 排序；
	// 而这两个 Gauge 的消费方是"秒级看板"，不需要比样本更细的粒度。
	// 因此只在采集周期上算（见 sync）。
}

// lastDecodeObservation 返回某实例最近一次的纯解码观测及其年龄。
//
// 第三个返回值为 false 表示该实例还没有任何观测——此时调用方必须
// **不写**这个键，而不是写一个零值观测：零值观测的 `Valid=false`
// 与"真的观测过一次但失败了"在语义上完全不同。
func (c *StatsCollector) lastDecodeObservation(backendID string) (DecodeObservation, int64, bool) {
	if c == nil || backendID == "" {
		return DecodeObservation{}, 0, false
	}
	c.decodeMu.RLock()
	defer c.decodeMu.RUnlock()
	obs, ok := c.lastDecode[backendID]
	if !ok {
		return DecodeObservation{}, 0, false
	}
	at := c.lastDecodeAt[backendID]
	age := time.Since(at).Milliseconds()
	if age < 0 {
		age = 0
	}
	return obs, age, true
}

// flushDecodeTPOTQuantiles 在每个采集周期上重算并写入分位数 Gauge。
//
// 两个阶段刻意分开：**先在锁内把分位数算完并抄出来，再在锁外写指标**。
// 排序 512 个样本是这条路径上最贵的一步，把它留在锁内会让请求 goroutine
// 在自己的收尾路径上等一次排序。样本集合、分位数口径与写入的值
// **与改动前逐位相同**——只是不再与 `observeDecode` 抢同一张 map。
func (c *StatsCollector) flushDecodeTPOTQuantiles(m *metrics.Metrics) {
	type windowQuantiles struct {
		model, class string
		p95, p99     float64
	}
	var out []windowQuantiles
	c.tpotMu.Lock()
	for key, w := range c.tpotWindow {
		model, class := key, ""
		if i := indexByte(key, 0); i >= 0 {
			model, class = key[:i], key[i+1:]
		}
		p95, ok := w.quantile(0.95)
		if !ok {
			continue
		}
		p99, _ := w.quantile(0.99)
		out = append(out, windowQuantiles{model: model, class: class, p95: p95, p99: p99})
	}
	c.tpotMu.Unlock()
	for _, q := range out {
		m.SetDecodeTPOTQuantiles(q.model, q.class, q.p95, q.p99)
	}
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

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

// recordDecisionMetrics 记录一次调度决策的全部指标。
//
// fields 非 nil 时，额外把**选中实例**的亲和分层明细写进访问日志。
// 这是第 5 项方案「把前缀命中收益与 TPOT 过载保护分开呈现」的日志侧落点：
// 指标面看 `affinity_override_total{mode}` 的分布，日志面看单次请求的
// 逐层系数。两者缺一不可——指标回答"整体发生了多少次"，日志回答
// "这一次为什么被削"。
func (s *Server) recordDecisionMetrics(model string, dec *routing.Decision, fields map[string]any) {
	if s.metrics == nil || dec == nil {
		return
	}

	s.metrics.RecordRouteDecision(model, dec.Chosen, dec.Strategy, dec.Cost)

	// 按输出长度档位的路由分布：分池实验的**唯一**直接证据。
	//
	// `route_decisions_total` 只回答"总共去了哪几台"，回答不了
	// "长请求去了哪几台"——而分池的全部命题都在后半句上。分池关闭时
	// 同样记录：档位分类不依赖分池开关，两轮实验的按档分布因此可比。
	s.metrics.RecordOutputClassDecision(model, dec.Chosen, dec.OutputClass)

	// 亲和度与门控系数：只记录真正参与过打分的候选。
	// 全部为 0 说明该请求没有可共享前缀，记录它们只会污染分布。
	for i := range dec.Candidates {
		c := &dec.Candidates[i]
		if c.AffinityRaw > 0 {
			s.metrics.RecordAffinity(model, c.AffinityRaw, c.AffinityGate)

			// 第 5 项：亲和奖励的三层缩放分开记录。
			//
			// `affinity_raw` / `affinity_gate` 回答"命中收益有多强、
			// 实例整体忙不忙"，`affinity_override_*` 回答"decode 压力的
			// 相对倍数又削掉了多少"。三者合成最终生效值——分开记录之后，
			// 报告里可以同时给出两条独立结论，而不会互相抵消。
			if c.AffinityOverrideMode != "" {
				s.metrics.RecordAffinityOverride(model, c.AffinityOverrideMode, c.AffinityOverrideFactor)
			}
		}
		if c.InstanceID == dec.Chosen && fields != nil && c.AffinityRaw > 0 {
			fields["affinity_prefix_raw"] = c.AffinityRaw
			fields["affinity_gate"] = c.AffinityGate
			fields["affinity_override_factor"] = c.AffinityOverrideFactor
			fields["affinity_override_mode"] = c.AffinityOverrideMode
			fields["affinity_effective"] = c.AffinityNorm
			if c.DecodePressureValid {
				fields["affinity_decode_pressure_ms"] = c.RawDecodePressure
				fields["affinity_cluster_pressure_ms"] = c.ClusterMedianDecodePressure
			}
		}
	}

	// 硬过滤剔除原因：直接对应任务书的过滤规则，
	// 用于验证"节点不健康/熔断/容量不足"等规则确实在生效。
	s.recordRejections(model, dec)

	// ---- 归因面：predicted / redirect / 预测值 / 守卫 ----
	s.recordAttribution(model, dec, fields)
}

// recordAttribution 记录"评分首选 vs 实际派发"以及预测值与守卫状态。
//
// 这一组回答的是**"路由决策被谁改写了"**：
//
//	predicted_backend_total    评分首选是谁（没有任何约束时会发给谁）
//	decision_redirect_total    实际对象与首选不同的次数与原因
//	predicted_eta / wait       当时预计还要等多久
//	scheduler_fallback_total   回退放行的策略
//
// 为什么要分开记而不是只看 route_decisions_total{backend_id}：
// 后者只有"实际去了哪"，没有"本来该去哪"。于是"DRR 份额约束把多少流量
// 从快节点挪走了"这个问题在指标上无法回答——而它正是"是谁把 mock-a 的
// 并发压下来的"最可能的那一个答案。
func (s *Server) recordAttribution(model string, dec *routing.Decision, fields map[string]any) {
	if s.metrics == nil || dec == nil {
		return
	}
	s.metrics.RecordPredictedBackend(model, dec.Predicted)

	// 改写的四个原因互斥且**有优先级**：回退最优先（连首选都没有），
	// 其次是 DRR，再次是预留失败退到次优，最后是 tie 打散。
	// 只记一个原因而不是四个计数：多个原因同时成立时叠加会让
	// "这一次到底为什么换了"仍然无法回答。
	switch {
	case dec.FallbackBypassedGates:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectFallback)
		s.metrics.RecordSchedulerFallback(model, dec.Strategy)
	case dec.FairShareRedirected:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectFairShare)
	case dec.Predicted != "" && dec.Chosen != "" && dec.Predicted != dec.Chosen:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectReserveRetry)
	case dec.TieBroken:
		s.metrics.RecordDecisionRedirect(model, metrics.RedirectTieBreak)
	}
	if dec.FallbackBypassedGates {
		fields["route_fallback_bypassed_gates"] = true
	}
	if dec.Predicted != "" && dec.Predicted != dec.Chosen {
		fields["route_predicted_backend"] = dec.Predicted
	}
	if len(dec.AmplificationGuardInstances) > 0 {
		fields["amplification_guard"] = dec.AmplificationGuardInstances
	}

	// 选中候选的预测值：只在确实有预测时写入。
	var chosen *routing.ScoreBreakdown
	for i := range dec.Candidates {
		c := &dec.Candidates[i]
		if c.InstanceID != dec.Chosen {
			continue
		}
		chosen = c
		if c.EtaMS > 0 {
			s.metrics.ObservePredictedEta(model, dec.Strategy, c.EtaMS/1000.0)
		}
		if c.PredictedWaitMS > 0 {
			s.metrics.ObservePredictedWait(model, dec.OutputClass, c.PredictedWaitMS/1000.0)
		}
		if c.AdaptiveSlots > 0 {
			fields["adaptive_slots"] = c.AdaptiveSlots
		}
		if c.TailValid {
			fields["tail_ms"] = c.TailMS
			fields["tail_baseline_ms"] = c.BaselineTPOTMS
		}
		break
	}

	// ---- 冻结 §2 / §5 / §8：把这次决策完整投影到访问日志与 Prometheus ----
	s.projectDecision(dec, chosen, fields)
}

// projectDecision 把一次决策的冻结 §2 字段与 §5 四元组投影到
// 访问日志（字段）与 Prometheus（新家族）。
//
// 它是"同一个量在三个面上同源"的关键：`?explain=` 的候选行、访问日志的
// 字段、Prometheus 的标签/观测值**全部来自这里解析出的同一份投影**，
// 不存在"日志里是 A、指标里是 B"的可能。
//
// 档位（tier）由 M7 提供（`dec.OutputClass`），M11 **不自己算档位**——
// 档位口径属于 M7，在接入层复制一份必然与 M7 漂移。
func (s *Server) projectDecision(dec *routing.Decision, chosen *routing.ScoreBreakdown, fields map[string]any) {
	if dec == nil {
		return
	}
	if fields != nil {
		// 档位写进请求级 fields：收尾时算预测偏差要用到它
		// （偏差直方图按 tier 分层）。
		if dec.OutputClass != "" {
			fields["output_class"] = dec.OutputClass
		}
	}

	// §2 十个字段：决策层优先，缺了就用被选中候选的。
	proj := projectDecisionFields(dec, chosen)
	if len(proj) == 0 && chosen == nil {
		// M7 尚未提供这些字段（合并顺序：先 M7 后 M11）。
		// 此时**不写任何键**——写 0 会被读成"M7 说预算是 0"。
		return
	}

	// §5 四元组：控制器状态 + 被选中候选的打分明细 + M4 信号回落。
	var cv *routing.ControlStateView
	var view *registry.InstanceView
	if dec.Chosen != "" && s.sched != nil {
		if snap := s.sched.ControlSnapshot(); snap != nil {
			if c, ok := snap[dec.Chosen]; ok {
				cv = &c
			}
		}
	}
	if dec.Chosen != "" && s.reg != nil {
		if in := s.reg.Get(dec.Chosen); in != nil {
			v := in.Snapshot()
			view = &v
		}
	}
	guard := guardFacts(view, cv, chosen, time.Now())

	// 访问日志。
	writeSchedLogFields(fields, proj, guard)

	// Prometheus（冻结 §7）。tier 不在枚举内时**跳过整组**而不是折叠：
	// 折叠会让"取值集合 ≤ 冻结条目数"这条基数断言失效。
	if s.metrics == nil {
		return
	}
	tier, ok := metrics.NormalizeTier(dec.OutputClass)
	if !ok {
		return
	}
	recordSchedProjectionMetrics(s.metrics, model0(fields), dec.Chosen, tier, proj)
}

// model0 从请求级字段里取模型名（缺失时回落到 "unknown"，与 recordRequestMetrics 一致）。
func model0(fields map[string]any) string {
	if fields == nil {
		return "unknown"
	}
	if m, ok := fields["model"].(string); ok && m != "" {
		return m
	}
	return "unknown"
}

// recordRejections 记录一次决策里全部候选的剔除，按**阶段**分派到不同指标。
//
// 它从 recordDecisionMetrics 里拆出来，是因为**失败路径也必须调用它**：
// `Pick` 返回错误时调用方不会走 recordDecisionMetrics（没有选中者、
// 没有成本分可记），于是"所有候选都被剔除"这条路径上的全部拒绝此前
// **一条指标都没有**。而它恰恰是最需要被看见的那一类——整类拒绝不可见，
// 排查时只能去访问日志里读一段中文文本。
//
// 分派规则（`Rejected.Stage` / `Rejected.Gate`）：
//
//	Stage = reserve            原子预留失败 → admission_reserve_rejected_total
//	Stage = filter 且 Gate 非空  准入门的剔除 → admission_gate_total（带 gate/dimension）
//	其余（既有硬过滤）                        → backend_rejected_total
//
// 既有硬过滤的剔除**同时**走 backend_rejected_total，语义与改动前一致：
// 只是标签取值集合新增了几个 FilterReason（新增方向，不是改既有值）。
// 准入门的剔除写了两个指标：`backend_rejected_total` 回答"这个实例被剔了
// 多少次"，`admission_gate_total` 回答"是哪道门、哪个维度"。
func (s *Server) recordRejections(model string, dec *routing.Decision) {
	if s.metrics == nil || dec == nil {
		return
	}
	for i := range dec.Rejected {
		r := &dec.Rejected[i]
		if r.InstanceID == "" {
			continue
		}
		if r.StageOrDefault() == routing.RejectStageReserve {
			s.metrics.RecordAdmissionReserveRejected(r.InstanceID, string(r.Reason))
			continue
		}
		if r.Gate != "" {
			s.metrics.RecordAdmissionGate(r.InstanceID, r.Gate, r.Dimension)
		}
		s.metrics.RecordRejection(r.InstanceID, string(r.Reason))
		// KV 临界值剔除：**独立指标 + 与既有家族双写**。
		//
		// 双写是刻意的：`backend_rejected_total` 的取值集合因此**不变**
		// （既有看板与告警不受影响），而任务书 §七 要的
		// `kv_capacity_rejected_total` 同时成为一条可独立查询的时间序列。
		// 这与 `admission_gate_total` 的处理方式完全同构。
		if r.Reason == routing.ReasonKVPressure {
			s.metrics.RecordKVCapacityRejected(r.InstanceID)
		}
	}
}

// parseUsage 从响应体中提取 token 用量。
//
// 提取失败（非 JSON、缺少 usage 字段）时返回 ok=false，由调用方决定
// 是否记录。不要把解析失败当成 0——那会把"没测到"混进"用了 0 个 token"，
// 破坏吞吐统计的可信度。
func parseUsage(body []byte) (prompt, completion int, ok bool) {
	if len(body) == 0 {
		return 0, 0, false
	}
	var doc struct {
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &doc); err != nil || doc.Usage == nil {
		return 0, 0, false
	}
	return doc.Usage.PromptTokens, doc.Usage.CompletionTokens, true
}
