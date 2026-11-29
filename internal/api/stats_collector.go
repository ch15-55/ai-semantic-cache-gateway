package api

import (
	"context"
	"maas-smart-gateway/internal/registry"
	"math"
	"sort"
	"sync"
	"time"
)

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
