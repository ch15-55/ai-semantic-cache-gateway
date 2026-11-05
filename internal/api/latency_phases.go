// --- 模块边界声明 ---
// 模块: M11 接入 (internal/api/)
// 职责: 请求级 TTFT / TPOT 分段归因。把一条请求在网关内经历的时间拆成
//       可比较的若干段，并回答"尾巴由哪一段贡献"。
// 允许修改: internal/api/。
// 禁止修改: 不读 Mock 参数，不改写既有指标口径，不在其它模块复制计算逻辑。
// 接口文档: docs/interfaces/api.md
// ---

package api

import (
	"math"
	"net/http"
	"sort"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// 为什么要有这一层
// ---------------------------------------------------------------------------
//
// 既有字段 queue_wait_ms / semantic_query_ms / stage_prefill_ms / conn_wait_ms
// 是**散落的孤点**：每一个单独看都成立，但它们合不成一条时间线。
// 于是"排队段占 TTFT 的 P99 百分之几"这个问题在今天无法回答——
// 不是没有数据，而是这些数据没有共同的原点与共同的终点，无法相减。
//
// 本层的做法：
//
//  1. 只在**进程内**用单调时钟打点，全部事件都从"请求进入 handler 的那一刻"
//     起算。跨进程时钟相减是禁止的（见 miss_tail.go 的既有约定），
//     因此本层不引入任何跨进程时间戳。
//  2. 打点只记录**事件时刻**，相减发生在请求结束之后。
//     这样"某一段到底是多少"由同一处代码计算，不会出现两个地方各算一次、
//     相差一毫秒却无法归因的情况。
//  3. 缺失的段保持"未观测"，不用 0 充数，也不拿别的段的值顶替。
//     真实上游（vLLM / llama.cpp）不回传 prefill 段，此时 prefill 就是未观测；
//     把它填成 0 会让"prefill 占多少"永远得到"占 0%"这个看起来很美的错答案。
//
// 分段口径（TTFT 侧）：
//
//	gateway_auth     鉴权 + 限流
//	gateway_parse    读请求体 + JSON 解析 + 字段校验
//	cache_exact      L1/L2 精确缓存查询
//	cache_semantic   L3 语义缓存查询
//	queue_wait       网关排队（选点失败后进有界队列等待）
//	dispatch         选点完成 → 发出上游请求
//	conn_wait        上游连接池等待
//	upstream_headers 发出上游 → 收到上游响应头（后端排队 + prefill 的上界）
//	backend_queue    上游自报的排队等待（仅回传阶段计时的上游可得）
//	prefill          上游自报的 prefill（同上）
//	retry            失败尝试所耗的时间合计
//	first_token      上游响应头 → 首个可见内容
//
// 分段口径（TPOT 侧）：
//
//	decode               首可见内容 → 末可见内容
//	batch_wait           解码窗口内超过自身中位间隔的间隙合计（等 batch 轮转）
//	prefill_interference 解码窗口与同实例其它请求 TTFT 窗口的重叠（prefill 插队的代理量）
//
// 三个 TPOT 分段都是**代理量**而不是直接测量：网关看不见上游内部的 batch 与
// prefill 调度，能看见的只有"上游某段时间在忙"和"我的解码间隙不均匀"。
// 因此它们的绝对值不可当作上游内部耗时，只能用于**比较**
// （哪一段在慢尾样本里占得多）。

const (
	phaseGatewayAuth    = "gateway_auth"
	phaseGatewayParse   = "gateway_parse"
	phaseCacheExact     = "cache_exact"
	phaseCacheSemantic  = "cache_semantic"
	phaseQueueWait      = "queue_wait"
	phaseDispatch       = "dispatch"
	phaseConnWait       = "conn_wait"
	phaseUpstreamHeader = "upstream_headers"
	phaseBackendQueue   = "backend_queue"
	phasePrefill        = "prefill"
	phaseRetry          = "retry"
	phaseFirstToken     = "first_token"
	phaseDecode         = "decode"
	phaseBatchWait      = "batch_wait"
	phasePrefillOverlap = "prefill_interference"
)

// phaseTimelineField 是时间线在请求字段表里的私有键。
//
// 放在 fields 里而不是层层加参数，是因为请求路径上已经有十几处在传递
// fields（排队、选点、流式转发都在用），再加一个参数会让每一次函数签名
// 变更都变成跨模块的破坏性改动。该键在 logAccess 里被取出并删除，
// 不会进入访问日志（见 s.observePhases 的调用点）。
const phaseTimelineField = "_latency_phase_timeline"

// phaseGapLimit 限制单请求保留的解码间隙个数。
//
// 上限的理由：间隙只用于判断"某一段间隙是否明显大于自身中位数"，
// 几百个样本已经足够稳定；无限增长会让高并发长输出请求占住可观的内存。
const phaseGapLimit = 256

// phaseTimeline 记录单条请求在网关内的时间线。
//
// 零值不可用，必须由 newPhaseTimeline 创建：所有方法都对 nil 接收者安全，
// 这样"分段诊断未启用"时请求路径上只有一个 nil 判断，不改变任何行为。
type phaseTimeline struct {
	origin time.Time

	markAuth     time.Time
	markParse    time.Time
	markCache    time.Time
	markSemantic time.Time
	markDecision time.Time
	markQueue    time.Time
	markQueueEnd time.Time
	markDispatch time.Time
	markHeaders  time.Time
	markFirst    time.Time
	markLast     time.Time
	// A semantic lookup overlapping routing/upstream is reported separately in
	// the access row; its full span is not an additive TTFT phase.
	semanticParallel bool

	// 外部观测值：只有真的观测到才写，缺失保持 0 且 observed=false。
	connWaitMS       float64
	connWaitObserved bool
	backendQueueMS   float64
	prefillMS        float64
	stagesObserved   bool

	retryMS       float64
	retryAttempts int

	instance         string
	instanceEWMATPOT float64

	// gaps 是解码窗口内相邻可见内容之间的间隙。
	gaps []float64

	// recorded 保证同一条请求只被计入一次。
	//
	// live-fanout 模式下，订阅者拿到的是 leader 的 fields 副本，
	// 于是同一个时间线可能被两条终止路径各观察一次。
	// 不去重就会把一条请求算成两条，慢尾构成随之被稀释。
	recorded bool
}

func newPhaseTimeline(origin time.Time) *phaseTimeline {
	return &phaseTimeline{origin: origin}
}

// markAuthDone 记录鉴权与限流结束的时刻。
func (p *phaseTimeline) markAuthDone(at time.Time) {
	if p == nil {
		return
	}
	p.markAuth = at
}

// markParseDone 记录请求体读取与解析结束的时刻。
func (p *phaseTimeline) markParseDone(at time.Time) {
	if p == nil {
		return
	}
	p.markParse = at
}

// markCacheExactDone 记录 L1/L2 精确查询结束的时刻。
func (p *phaseTimeline) markCacheExactDone(at time.Time) {
	if p == nil {
		return
	}
	p.markCache = at
}

// markCacheSemanticDone 记录 L3 语义查询结束的时刻。
func (p *phaseTimeline) markCacheSemanticDone(at time.Time) {
	if p == nil {
		return
	}
	p.markSemantic = at
}

// markDecisionDone 记录选点结束的时刻。
func (p *phaseTimeline) markDecisionDone(at time.Time) {
	if p == nil {
		return
	}
	p.markDecision = at
}

// markQueueStart 记录进入网关队列的时刻。
func (p *phaseTimeline) markQueueStart(at time.Time) {
	if p == nil {
		return
	}
	p.markQueue = at
}

// markQueueEnd 记录离开网关队列的时刻。
func (p *phaseTimeline) markQueueFinished(at time.Time) {
	if p == nil {
		return
	}
	p.markQueueEnd = at
}

// markDispatch 记录向上游发出请求的时刻。
func (p *phaseTimeline) markDispatched(at time.Time) {
	if p == nil {
		return
	}
	p.markDispatch = at
}

// markHeaders 记录收到上游响应头的时刻。
//
// 这一刻把"网关这一侧"与"上游那一侧"分开：此前全是网关自己的耗时，
// 此后到首字之间发生的事都属于上游（排队 + prefill + 首批调度）。
func (p *phaseTimeline) markHeadersReceived(at time.Time) {
	if p == nil {
		return
	}
	p.markHeaders = at
}

// markVisible 记录一次可见内容事件的到达时刻。
//
// 首条与末条分别用于 TTFT 与解码窗口；中间的相邻间隔用于识别 batch 轮转。
func (p *phaseTimeline) markVisible(at time.Time) {
	if p == nil {
		return
	}
	if p.markFirst.IsZero() {
		p.markFirst = at
	} else if !p.markLast.IsZero() {

		gap := at.Sub(p.markLast).Seconds() * 1000
		if gap > 0 {
			if len(p.gaps) < phaseGapLimit {
				p.gaps = append(p.gaps, gap)
			}
		}
	}
	p.markLast = at
}

// setConnWait 记录上游连接池等待耗时。
func (p *phaseTimeline) setConnWait(ms float64) {
	if p == nil {
		return
	}
	p.connWaitMS = ms
	p.connWaitObserved = true
}

// setUpstreamStages 记录上游自报的排队与 prefill 耗时。
//
// 只在真的收到阶段计时时才写：真实上游不回传这个头，此时这两段保持未观测，
// 而不是被当作 0。
func (p *phaseTimeline) setUpstreamStages(queueMS, prefillMS float64) {
	if p == nil {
		return
	}
	p.backendQueueMS = queueMS
	p.prefillMS = prefillMS
	p.stagesObserved = true
}

// addRetryMS 累加一次失败尝试所耗的时间。
func (p *phaseTimeline) addRetryMS(ms float64) {
	if p == nil {
		return
	}
	p.retryMS += ms
	p.retryAttempts++
}

// setInstance 记录最终生效的实例。
func (p *phaseTimeline) setInstance(id string) {
	if p == nil {
		return
	}
	p.instance = id
}

// setInstanceEWMATPOT 记录该实例在本请求开始前的 TPOT EWMA。
//
// 取值时机很关键：必须是**本请求自己的样本写入之前**，否则"本请求比同实例
// 基线慢多少"会把它自己算进基线里，慢请求被自己的快请求掩盖。
func (p *phaseTimeline) setInstanceEWMATPOT(ms float64) {
	if p == nil {
		return
	}
	p.instanceEWMATPOT = ms
}

// phaseValue 是一个分段的取值。
//
// observed=false 表示"这一段没有观测到"，与"观测到 0 毫秒"是两回事：
// 前者不能参与占比计算，后者可以。
type phaseValue struct {
	name     string
	ms       float64
	observed bool
}

// phaseValues 返回时间线的分段取值。
//
// 相减全部在进程内完成；任何缺失的中间事件都会让依赖它的段变为未观测，
// 而不是产生一个看起来合理的数字。
func (p *phaseTimeline) phaseValues() []phaseValue {
	if p == nil {
		return nil
	}
	out := make([]phaseValue, 0, 15)
	add := func(name string, ms float64, observed bool) {
		if !observed || ms < 0 {
			return
		}
		out = append(out, phaseValue{name: name, ms: ms, observed: true})
	}
	add(phaseGatewayAuth, elapsedMS(p.origin, p.markAuth), !p.markAuth.IsZero())
	add(phaseGatewayParse, elapsedMS(p.markAuth, p.markParse), !p.markParse.IsZero())
	add(phaseCacheExact, elapsedMS(p.markParse, p.markCache), !p.markCache.IsZero())
	add(phaseCacheSemantic, elapsedMS(p.markCache, p.markSemantic), !p.markSemantic.IsZero() && !p.semanticParallel)
	// 排队段：入队到出队。没排过队就是"未观测"，不是 0 毫秒。
	add(phaseQueueWait, elapsedMS(p.markQueue, p.markQueueEnd), !p.markQueue.IsZero() && !p.markQueueEnd.IsZero())
	// 派发段：从选点结束（或出队）到真正发出上游请求。
	//
	// 这里要**减去**重试段：markDispatched 记的是最后一次尝试的派发时刻，
	// 而从选点结束到它之间的窗口里，包含了失败尝试的整段往返。
	// 不减掉的话，同一段时间会被 dispatch 与 retry 各算一次，
	// 顶层构成的和就会超过 TTFT。
	dispatchFrom := p.markDecision
	if !p.markQueueEnd.IsZero() {
		dispatchFrom = p.markQueueEnd
	}
	dispatchMS := elapsedMS(dispatchFrom, p.markDispatch)
	if p.retryAttempts > 0 {
		dispatchMS -= p.retryMS
		if dispatchMS < 0 {
			dispatchMS = 0
		}
	}
	add(phaseDispatch, dispatchMS, !dispatchFrom.IsZero() && !p.markDispatch.IsZero())
	add(phaseConnWait, p.connWaitMS, p.connWaitObserved)
	add(phaseUpstreamHeader, elapsedMS(p.markDispatch, p.markHeaders), !p.markDispatch.IsZero() && !p.markHeaders.IsZero())
	add(phaseBackendQueue, p.backendQueueMS, p.stagesObserved)
	add(phasePrefill, p.prefillMS, p.stagesObserved)
	add(phaseRetry, p.retryMS, p.retryAttempts > 0)
	add(phaseFirstToken, elapsedMS(p.markHeaders, p.markFirst), !p.markHeaders.IsZero() && !p.markFirst.IsZero())
	// 解码窗口：只有一条可见内容时窗口长度为 0，那不是"解码耗时为 0"，
	// 而是"没有可观测的解码段"。此时按未观测处理，避免它以 0 参与占比。
	decodeWindow := elapsedMS(p.markFirst, p.markLast)
	add(phaseDecode, decodeWindow, decodeWindow > 0)
	return out
}

func elapsedMS(from, to time.Time) float64 {
	if from.IsZero() || to.IsZero() {
		return 0
	}
	d := to.Sub(from)
	if d < 0 {
		return 0
	}
	return float64(d.Nanoseconds()) / 1e6
}

// batchWaitMS 估计解码窗口内"等 batch 轮转"的时间。
//
// 判据：间隙明显大于**本请求自身**的中位间隔才算异常。
//
// 为什么用自身中位数而不是全局阈值：不同模型的 decode 速度差一个数量级，
// 固定阈值要么全不算、要么全算。自身中位数把"这台机器本来就这么慢"和
// "这一轮被卡住了"区分开——前者不是 batch 轮转。
//
// 阈值取 2 倍：低于 2 倍的间隙属于正常抖动（调度、GC、读缓冲），
// 高于 2 倍才说明有一个真实的等待。
func (p *phaseTimeline) batchWaitMS() float64 {
	if p == nil || len(p.gaps) == 0 {
		return 0
	}
	sorted := make([]float64, len(p.gaps))
	copy(sorted, p.gaps)
	sort.Float64s(sorted)
	median := sorted[len(sorted)/2]
	if median <= 0 {
		return 0
	}
	var wait float64
	for _, g := range p.gaps {
		if g > 2*median {
			wait += g - median
		}
	}
	return wait
}

// ---------------------------------------------------------------------------
// 样本环形缓冲
// ---------------------------------------------------------------------------

// phaseSample 是一条请求的分段样本。
type phaseSample struct {
	ttftMS    float64
	ttftValid bool
	tpotMS    float64
	tpotValid bool
	instance  string

	values []phaseValue

	// stragglerRatio 是本请求的纯解码 TPOT 与该实例 TPOT 基线之比。
	stragglerRatio float64
	stragglerValid bool
}

// phaseStats 保存有界的分段样本并给出聚合视图。
//
// 有界环形缓冲而不是全量保留：分段样本的用途是回答"最近的尾巴由哪段贡献"，
// 不是做长期趋势分析。保留最近 N 条让内存占用与并发量级脱钩。
type phaseStats struct {
	mu           sync.Mutex
	capacity     int
	slowFraction float64
	next         int
	full         bool
	samples      []phaseSample

	// windows 记录每个实例上最近若干条请求的 TTFT 窗口 [start, end]。
	//
	// 用途是识别"我的解码窗口里，同实例上还有别的请求正在跑 TTFT"——
	// 那是 prefill 插队的代理信号。保留窗口而不是保留事件流，
	// 是因为重叠计算只需要区间。
	windows map[string][]phaseWindow
}

type phaseWindow struct {
	start time.Time
	end   time.Time
}

func newPhaseStats(capacity int, slowFraction float64) *phaseStats {
	if capacity <= 0 {
		capacity = 4096
	}
	if slowFraction <= 0 || slowFraction > 1 {
		slowFraction = 0.01
	}
	return &phaseStats{
		capacity:     capacity,
		slowFraction: slowFraction,
		samples:      make([]phaseSample, capacity),
		windows:      map[string][]phaseWindow{},
	}
}

func (p *phaseStats) add(sample phaseSample) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.samples[p.next] = sample
	p.next = (p.next + 1) % p.capacity
	if p.next == 0 {
		p.full = true
	}
	p.mu.Unlock()
}

// noteWindow 记录一条请求在某实例上的 TTFT 窗口。
func (p *phaseStats) noteWindow(instance string, start, end time.Time) {
	if p == nil || instance == "" || start.IsZero() || end.IsZero() || !end.After(start) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	list := append(p.windows[instance], phaseWindow{start: start, end: end})
	// 只保留最近的若干条：重叠判断只需要近期窗口，
	// 留着几小时前的窗口只会让"曾经很忙"看起来像"现在很忙"。
	if len(list) > 256 {
		list = list[len(list)-256:]
	}
	p.windows[instance] = list
}

// overlapWithOtherRequests 计算本请求解码窗口与同实例其它请求 TTFT 窗口的重叠时长。
//
// 这是 prefill 插队的**代理量**：网关看不见上游内部有没有在跑 prefill，
// 只能看见"在我解码的这段时间里，同一台机器上还有别的请求处在 TTFT 阶段"。
// 重叠越长，说明这台机器越可能在抢我的解码步。
//
// 返回值是下界：别的请求处在 TTFT 窗口内不代表它一定在 prefill
// （也可能在等队列或刚拿到首字），因此这个量只用于**比较**。
func (p *phaseStats) overlapWithOtherRequests(instance string, from, to time.Time) float64 {
	if p == nil || instance == "" || from.IsZero() || to.IsZero() || !to.After(from) {
		return 0
	}
	p.mu.Lock()
	list := p.windows[instance]
	p.mu.Unlock()
	var overlap time.Duration
	for _, w := range list {
		// 只统计与本请求解码窗口有交集的区间。
		start := w.start
		if start.Before(from) {
			start = from
		}
		end := w.end
		if end.After(to) {
			end = to
		}
		if end.After(start) {
			overlap += end.Sub(start)
		}
	}
	return float64(overlap.Nanoseconds()) / 1e6
}

// snapshot 给出分段聚合视图。
func (p *phaseStats) snapshot() map[string]any {
	if p == nil {
		return map[string]any{"enabled": false}
	}
	p.mu.Lock()
	n := p.next
	if p.full {
		n = p.capacity
	}
	copied := make([]phaseSample, 0, n)
	if p.full {
		copied = append(copied, p.samples[p.next:]...)
		copied = append(copied, p.samples[:p.next]...)
	} else {
		copied = append(copied, p.samples[:p.next]...)
	}
	slowFraction := p.slowFraction
	p.mu.Unlock()

	return map[string]any{
		"enabled":       true,
		"samples":       len(copied),
		"slow_fraction": slowFraction,
		"ttft":          summarizeTTFT(copied, slowFraction),
		"tpot":          summarizeTPOT(copied, slowFraction),
		"notes": []string{
			"所有分段都在网关进程内用单调时钟测量，不做跨进程相减。",
			"未观测到的段不计入占比，也不以 0 充数；coverage 给出已计入部分占 TTFT 的比例。",
			"TTFT 的构成是可加的；conn_wait / backend_queue / prefill 是 upstream_headers 的子段，单独列在 upstream_breakdown。",
			"TPOT 侧的 batch_wait 与 prefill_interference 是解码窗口的子集（彼此可能重叠），报的是占窗口的比例。",
			"batch_wait 与 prefill_interference 是代理量，只用于横向比较，不是上游内部耗时。",
		},
	}
}

// ttftTopPhases 是 TTFT 的**可加构成**。
//
// 它们的和 = TTFT 减去未观测的部分。关键约束：conn_wait / backend_queue /
// prefill **不在**这一层——它们是 upstream_headers 内部的子段，
// 与 upstream_headers 相加会把同一段时间算两遍。
var ttftTopPhases = []string{
	phaseGatewayAuth, phaseGatewayParse, phaseCacheExact, phaseCacheSemantic,
	phaseQueueWait, phaseDispatch, phaseRetry, phaseUpstreamHeader, phaseFirstToken,
}

// upstreamSubPhases 是 upstream_headers（派发 → 上游响应头）的内部构成。
//
// 时间关系：upstream_headers = 连接池等待 + 网络 + 上游排队 + 上游 prefill。
// 上游自报的排队与 prefill 只覆盖"上游收到请求之后"的那一段，
// 剩下的部分归到 upstream_other。
var upstreamSubPhases = []string{phaseConnWait, phaseBackendQueue, phasePrefill}

// phaseUpstreamOther 是 upstream_headers 里没有被上述子段解释掉的部分。
const phaseUpstreamOther = "upstream_other"

// tpotWindowPhases 是 TPOT 侧落在**同一个解码窗口内**的量。
//
// 它们不是可加的分解：batch_wait（间隙）与 prefill_interference（重叠）
// 都是解码窗口的**子集**，且彼此可能重叠。因此这里报的是
// "占解码窗口的比例"，两个数可以相加超过 100%。
var tpotWindowPhases = []string{phaseBatchWait, phasePrefillOverlap}

// summarizeTTFT 汇总 TTFT 口径。
//
// 构成是**可加的**：顶层段之和 = 已计入部分；覆盖率 = 已计入 / TTFT。
// upstream_headers 的内部构成单独列出，避免与顶层重复计入同一段时间。
func summarizeTTFT(samples []phaseSample, slowFraction float64) map[string]any {
	usable := make([]phaseSample, 0, len(samples))
	for _, s := range samples {
		if s.ttftValid {
			usable = append(usable, s)
		}
	}
	base := summarizeCommon(usable, slowFraction, func(s phaseSample) float64 { return s.ttftMS })

	topSums := map[string]float64{}
	subSums := map[string]float64{}
	var accounted, total float64
	for _, s := range base.slow {
		total += s.ttftMS
		for _, name := range ttftTopPhases {
			if v, ok := valueOf(s, name); ok {
				topSums[name] += v
				accounted += v
			}
		}
		for _, name := range upstreamSubPhases {
			if v, ok := valueOf(s, name); ok {
				subSums[name] += v
			}
		}
	}
	share := map[string]float64{}
	for _, name := range ttftTopPhases {
		if accounted > 0 {
			share[name] = topSums[name] / accounted
		}
	}

	// upstream_headers 的内部构成：没被解释掉的部分显式列为 upstream_other。
	upstreamTotal := topSums[phaseUpstreamHeader]
	breakdown := map[string]float64{}
	explained := 0.0
	for _, name := range upstreamSubPhases {
		breakdown[name] = subSums[name]
		explained += subSums[name]
	}
	if upstreamTotal > explained {
		breakdown[phaseUpstreamOther] = upstreamTotal - explained
	}
	breakdownShare := map[string]float64{}
	if upstreamTotal > 0 {
		for name, value := range breakdown {
			breakdownShare[name] = value / upstreamTotal
		}
	}

	slow := map[string]any{
		"count":                 len(base.slow),
		"phase_share":           share,
		"phase_mean_ms":         phaseMeans(base.slow, ttftTopPhases),
		"accounted_ms":          accounted,
		"total_ms":              total,
		"coverage_ratio":        coverage(accounted, total),
		"by_instance":           base.byInstance,
		"upstream_breakdown":    breakdownShare,
		"upstream_breakdown_ms": breakdown,
		"straggler_ratio_p50":   base.stragglerP50,
		"straggler_ratio_p90":   base.stragglerP90,
		"straggler_ratio_p99":   base.stragglerP99,
	}
	base.out["slow_tail"] = slow
	return base.out
}

// summarizeTPOT 汇总 TPOT 口径。
//
// 解码窗口是整体；batch_wait 与 prefill_interference 是窗口内部的量，
// 报"占窗口的比例"，不做可加分解。
func summarizeTPOT(samples []phaseSample, slowFraction float64) map[string]any {
	usable := make([]phaseSample, 0, len(samples))
	for _, s := range samples {
		if s.tpotValid {
			usable = append(usable, s)
		}
	}
	base := summarizeCommon(usable, slowFraction, func(s phaseSample) float64 { return s.tpotMS })

	windowSums := map[string]float64{}
	var total float64
	for _, s := range base.slow {
		total += s.tpotMS
		for _, name := range tpotWindowPhases {
			if v, ok := valueOf(s, name); ok {
				windowSums[name] += v
			}
		}
	}
	share := map[string]float64{}
	for _, name := range tpotWindowPhases {
		if total > 0 {
			share[name] = windowSums[name] / total
		}
	}
	base.out["slow_tail"] = map[string]any{
		"count":               len(base.slow),
		"window_share":        share,
		"window_mean_ms":      phaseMeans(base.slow, tpotWindowPhases),
		"total_ms":            total,
		"by_instance":         base.byInstance,
		"straggler_ratio_p50": base.stragglerP50,
		"straggler_ratio_p90": base.stragglerP90,
		"straggler_ratio_p99": base.stragglerP99,
	}
	return base.out
}

// commonSummary 是两个口径共用的骨架：分位数、慢尾集合、实例集中度、拖尾倍率。
type commonSummary struct {
	out          map[string]any
	slow         []phaseSample
	byInstance   map[string]int
	stragglerP50 float64
	stragglerP90 float64
	stragglerP99 float64
}

func summarizeCommon(samples []phaseSample, slowFraction float64, valueOf func(phaseSample) float64) commonSummary {
	result := commonSummary{out: map[string]any{}}
	if len(samples) == 0 {
		result.out["observed"] = 0
		return result
	}
	sorted := make([]phaseSample, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return valueOf(sorted[i]) < valueOf(sorted[j]) })

	values := make([]float64, 0, len(sorted))
	for _, s := range sorted {
		values = append(values, valueOf(s))
	}
	slowN := int(float64(len(sorted))*slowFraction + 0.999999)
	if slowN < 1 {
		slowN = 1
	}
	if slowN > len(sorted) {
		slowN = len(sorted)
	}
	result.slow = sorted[len(sorted)-slowN:]

	byInstance := map[string]int{}
	stragglers := make([]float64, 0, len(result.slow))
	for _, s := range result.slow {
		id := s.instance
		if id == "" {
			id = "unassigned"
		}
		byInstance[id]++
		if s.stragglerValid {
			stragglers = append(stragglers, s.stragglerRatio)
		}
	}
	sort.Float64s(stragglers)
	result.byInstance = byInstance
	if len(stragglers) > 0 {
		result.stragglerP50 = percentile(stragglers, 0.50)
		result.stragglerP90 = percentile(stragglers, 0.90)
		result.stragglerP99 = percentile(stragglers, 0.99)
	}

	result.out["observed"] = len(sorted)
	result.out["p50_ms"] = percentile(values, 0.50)
	result.out["p90_ms"] = percentile(values, 0.90)
	result.out["p99_ms"] = percentile(values, 0.99)
	result.out["max_ms"] = percentile(values, 1.0)
	return result
}

func valueOf(sample phaseSample, name string) (float64, bool) {
	for _, v := range sample.values {
		if v.name == name && v.observed {
			return v.ms, true
		}
	}
	return 0, false
}

func phaseMeans(slow []phaseSample, names []string) map[string]float64 {
	out := map[string]float64{}
	if len(slow) == 0 {
		return out
	}
	sums := map[string]float64{}
	for _, s := range slow {
		for _, name := range names {
			if v, ok := valueOf(s, name); ok {
				sums[name] += v
			}
		}
	}
	for _, name := range names {
		out[name] = sums[name] / float64(len(slow))
	}
	return out
}

func coverage(accounted, total float64) float64 {
	if total <= 0 {
		return 0
	}
	return accounted / total
}

// percentile 返回已排序切片的分位数。
//
// 用最近秩法（nearest-rank）而不是线性插值：分位数在这里的用途是
// "最慢的那批请求，这一段占了多少"，不需要插值带来的小数。
// 空切片返回 0，调用方负责区分"没有样本"与"样本为 0"。
func percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// ---------------------------------------------------------------------------
// 接入点
// ---------------------------------------------------------------------------

// phaseTimelineOf 从请求字段表里取回时间线。
func phaseTimelineOf(fields map[string]any) *phaseTimeline {
	if fields == nil {
		return nil
	}
	p, _ := fields[phaseTimelineField].(*phaseTimeline)
	return p
}

// observePhases 把一条请求的分段样本写入环形缓冲。
//
// 由 logAccess 调用——它是所有终止路径的必经之处（正常、错误、取消都经过），
// 在这里收口可以保证不漏记，也不会漏掉异常分支。
func (s *Server) observePhases(p *phaseTimeline, fields map[string]any) {
	if s == nil || s.phaseStats == nil || p == nil {
		return
	}
	// 同一条请求只计一次（live-fanout 的订阅者会拿到 leader 的时间线副本）。
	if p.recorded {
		return
	}
	p.recorded = true
	values := p.phaseValues()

	sample := phaseSample{
		instance: p.instance,
		values:   values,
	}

	// TTFT：首个可见内容相对请求起点的时长。
	if !p.markFirst.IsZero() {
		sample.ttftMS = elapsedMS(p.origin, p.markFirst)
		sample.ttftValid = true
	}
	// TPOT：纯解码窗口（首字→末字），与既有 tpot_pure 口径同源。
	decodeWindow := elapsedMS(p.markFirst, p.markLast)
	if sample.ttftValid && decodeWindow > 0 {
		sample.tpotMS = decodeWindow
		sample.tpotValid = true
	}
	// 拖尾倍率：本请求的**每 token 间隔**与该实例 TPOT 基线之比。
	//
	// 分子直接取既有的 `tpot_pure_ms`（冻结 §1 的唯一计算点已经算好的纯解码
	// 每 token 值），**不在这里重新除一次**：
	//
	//   · 重新除会变成第二个 TPOT 计算点，破坏"纯解码 TPOT 只算一次"这条硬规则；
	//   · 拿解码窗口（毫秒）去除以基线（毫秒/token）是把两个不同量纲相除，
	//     得到的数字只反映输出长度，与"慢"无关。
	//
	// 两个分子分母都是每 token 值，比值无量纲。
	if p.instanceEWMATPOT > 0 {
		if pure, ok := fields["tpot_pure_ms"].(float64); ok && pure > 0 {
			sample.stragglerRatio = pure / p.instanceEWMATPOT
			sample.stragglerValid = true
		}
	}

	// TPOT 侧的三个段。
	if len(values) > 0 {
		batch := p.batchWaitMS()
		overlap := s.phaseStats.overlapWithOtherRequests(p.instance, p.markFirst, p.markLast)
		extra := make([]phaseValue, 0, 2)
		if batch > 0 {
			extra = append(extra, phaseValue{name: phaseBatchWait, ms: batch, observed: true})
		}
		if overlap > 0 {
			extra = append(extra, phaseValue{name: phasePrefillOverlap, ms: overlap, observed: true})
		}
		sample.values = append(values, extra...)
	}

	// 记录本请求自己的 TTFT 窗口，供后续请求判断 prefill 插队。
	if p.instance != "" && !p.markDispatch.IsZero() && !p.markFirst.IsZero() {
		s.phaseStats.noteWindow(p.instance, p.markDispatch, p.markFirst)
	}

	s.phaseStats.add(sample)
	for _, value := range sample.values {
		if value.observed {
			s.metrics.ObserveLatencyPhase(p.instance, value.name, value.ms/1000)
		}
	}

	// 把分段写进访问日志字段，便于按请求核对。
	if fields != nil {
		flat := make(map[string]any, len(sample.values))
		for _, v := range sample.values {
			flat[v.name+"_ms"] = v.ms
		}
		fields["phase_segments"] = flat
	}
}

// handleLatencyPhases 暴露分段归因视图。
//
// 路径与其它 /debug/* 一致，复用同一套鉴权。
func (s *Server) handleLatencyPhases(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, s.phaseStats.snapshot())
}
