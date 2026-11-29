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
	"sort"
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
