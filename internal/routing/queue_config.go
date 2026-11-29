// 模块边界声明
// 职责 等待通道、队列配置及默认值。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"math"
)

// QueryLane 是等待队列的档位。
//
// 只有两档，而不是与输出档位一一对应：队列要解决的是"短请求优先、
// 长请求保底"这一对矛盾，再细分只会让保留份额的语义变得无法解释。
type QueryLane int

const (
	// LaneShort 是短请求档（输出档位 short / medium）。
	LaneShort QueryLane = iota
	// LaneLong 是长请求档（输出档位 long / xlong）。
	LaneLong
	// LaneUnspecified 表示**没有档位信息**。
	//
	// 两个来源会用到它：
	//
	//	① `Scheduler.Release(id)` 这类只有实例 ID 的旧调用点；
	//	② 容量释放事件队列为空时的普通放行（work-conserving 路径）。
	//
	// 它**不是**第三档队列：`Depth(LaneUnspecified)` 与 `LaneOf` 都
	// 不会产生它。它的含义是"这次唤醒不针对任何一档"，因此放行顺序
	// 完全退回既有的"短优先 + 长保底"规则。
	LaneUnspecified
)

// String 返回档位名，用于诊断与指标。
func (l QueryLane) String() string {
	switch l {
	case LaneLong:
		return "long"
	case LaneUnspecified:
		return "unspecified"
	default:
		return "short"
	}
}

// LaneOf 把输出长度档位归入等待队列的档位。
//
// 边界与 `routing.output_pools` 的档位口径同源：short / medium 是短队列，
// long / xlong 是长队列。**档位分类是纯函数，与分池开关无关**——
// 这样"分池开 / 关"两轮的排队行为仍然来自同一个口径。
func LaneOf(class OutputClass) QueryLane {
	if class == OutputClassLong || class == OutputClassXLong {
		return LaneLong
	}
	return LaneShort
}

// ParseOutputClass 把档位名解析回枚举，供 M11 从 `Decision.OutputClass`
// （字符串）取回枚举后调用 `Queue.Wait` / `Queue.Enqueue`。
//
// 为什么不直接把 `Decision.OutputClass` 改成枚举：它是日志字段与 M2 指标
// 的标签值来源，字符串形式是对外口径。加一个解析函数比改字段的波及面小。
//
// 未识别的名字返回 false，调用方应按短档处理（短档是优先档，
// 让无法归类的请求走优先路径，比让它们排到长请求后面更安全）。
func ParseOutputClass(name string) (OutputClass, bool) {
	for i, n := range OutputClassNames {
		if n == name {
			return OutputClass(i), true
		}
	}
	return OutputClassShort, false
}

// ---------------------------------------------------------------- 配置

// QueueConfig 是网关排队与背压的配置。
//
// **Enabled 默认 false**：关闭时不构造队列、不改变任何请求路径行为——
// 过载请求仍然立刻返回 503，与引入本机制之前完全一致。
type QueueConfig struct {
	SLO *QueueSLOConfig
	// ReleaseAffinityScan bounds the number of waiters considered for the
	// instance that released capacity. Zero keeps the original order.
	ReleaseAffinityScan int
	InputBuckets        [2]int
	InputWeights        [3]int
	// Enabled 是总开关。
	Enabled bool

	// ShortCapacity / LongCapacity 是两个等待队列的容量（等待中的请求数）。
	//
	// 0 表示未配置，由 `DefaultQueueConfig()` 接管。
	ShortCapacity int
	LongCapacity  int

	// LongReservedShare 是长请求的最低出队份额（0~1）。
	LongReservedShare float64

	// MaxWaitMS 是排队等待的上限（毫秒）。
	MaxWaitMS int

	// RetryIntervalMS 是放行的节流间隔（毫秒）。
	RetryIntervalMS int

	// TokenRatePerInstance 是每实例的 Token 工作量速率上限（Token/秒）。
	// 0 表示不限制。
	TokenRatePerInstance float64

	// TokenBurstPerInstance 是每实例 Token 速率桶的容量（Token 数）。
	// 0 表示未配置，按 `rate × 1 秒` 推导。
	TokenBurstPerInstance int64

	// AgingMS 是长请求的**老化阈值**（毫秒）。0 = 不启用 aging。
	//
	// 放行顺序是"短请求优先 + 长请求保底份额"，而保底份额按**次数**分配、
	// 不看等待时长：在"短请求持续到达"的负载下，一个长请求可以一次次被
	// 保底额度排在后面，长期拿不到放行机会。年龄一旦达到本阈值，该长请求
	// **越过保底额度**直接放行一次，放行后额度归零（不累积，
	// 否则老化会把"短请求优先"整个推翻）。
	//
	// 第 6 步扩展：**两档的队首都会老化**。长档需要它是因为保底份额按
	// 次数分配；短档需要它是因为容量释放事件可以被长档持续定向占用
	// （长请求释放的槽位只唤醒长档等待者），短请求同样可能被排到后面。
	// "既不让 short 被 long 阻塞，也不让 long 饥饿"这两件事各有一条
	// 老化路径，缺一条就有一档会被饿死。
	AgingMS int

	// MaxRedispatchAttempts 是一次入队内**最多**执行多少次
	// "原子复检 + 选点 + 租约"（第 6 步新增）。
	//
	// **为什么必须有一个上限**：改造前的形态是 M11 在 `queue.Wait` 之后
	// 反复调用 `Pick`，被放行几次就重入几次（实测 `queue_reentries` 随
	// 等待时长线性增长）。上限把"同一请求的 Pick 调用次数"钉成
	// `1 + MaxRedispatchAttempts`，使"高频重入"在结构上不可能发生。
	//
	// ⚠️ **语义变更（缺陷 D2 的修复）**：本字段的**未配置语义**由
	// "默认 3"改为"由等待窗口推导"：
	//
	//	未配置（<= 0） ⇒ max(ceil(MaxWaitMS / RetryIntervalMS) + 1, 下限 3)
	//	已配置        ⇒ 该值本身
	//
	// 理由是额度按**次**计费、而触发复检的兜底节拍每 `RetryIntervalMS`
	// 一次：额度固定为 3 时，一次入队的**有效等待上限**是"3 × 节拍"
	// （交付配置 50ms ⇒ ≈150ms），与 `MaxWaitMS` 声明的窗口相差一个
	// 数量级以上——实测 `max_wait_ms=4000` 时 6/6 请求在 **51–102ms**
	// 就被 503，ON 配置 `max_wait_ms=2000` 下 174 个样本
	// `queue_redispatch_attempts=3`、最短等待 **75ms**。
	//
	// 推导之后额度不会在声明窗口用完之前耗尽，"等待上限"重新等于
	// `MaxWaitMS`。它仍然是一个**有界的资源约束**（Pick 次数上界 =
	// 1 + 推导值，且每次复检都受节拍节流）；显式配置 3 可逐位恢复旧行为。
	MaxRedispatchAttempts int
}

// 队列的默认参数。
const (
	// DefaultQueueShortCapacity 是短请求等待队列的默认容量。
	//
	// 取 256：它是"网关愿意为过载请求暂存多少等待者"的上限。取得太小
	// 会让背压退化成直接拒绝（队列永远是满的），取得太大会让等待上限
	// 变成真正的耗时来源——每个等待者都会占住一个 goroutine 与一份请求体。
	DefaultQueueShortCapacity = 256
	// DefaultQueueLongCapacity 是长请求等待队列的默认容量。
	//
	// 取 64，明显小于短队列：一条 1024 Token 的请求在队列里占用的时间与
	// 资源都远大于一条 32 Token 的请求，共用或等大的容量会让长请求把
	// 等待位全部占满，把短请求挡在门外。
	DefaultQueueLongCapacity = 64
	// DefaultQueueLongReservedShare 是长请求的默认最低出队份额。
	//
	// 取 0.2：每 5 次放行至少留 1 次给长请求。"短请求优先"若没有这条约束，
	// 在持续有短请求到达时会让长请求永远排不到——而长请求正是高负载下
	// TPOT 恶化的主要来源，也是最先被饿死的那一类。
	DefaultQueueLongReservedShare = 0.2
	// DefaultQueueMaxWaitMS 是默认的等待上限（毫秒）。
	//
	// 取 2000：它直接叠加在 TTFT 上，因此不能大；但太小则队列几乎不起作用
	// （后端还没来得及腾出容量就超时了）。2 秒与实测的 P99 端到端耗时同量级。
	DefaultQueueMaxWaitMS = 2000
	// DefaultQueueRetryIntervalMS 是默认的放行节流间隔（毫秒）。
	//
	// 取 50：无释放事件时最多每秒启动 20 次兜底复检；容量释放可立即唤醒，
	// 成功后串行补满空槽，不以这个间隔限制吞吐，也不广播唤醒全部请求。
	DefaultQueueRetryIntervalMS = 50
	// DefaultQueueMaxRedispatchAttempts 是复检尝试上限的**下限**。
	//
	// ⚠️ 它**不是**未配置时的生效值（缺陷 D2 的修复）：未配置时生效值由
	// `derivedRedispatchAttempts` 按等待窗口推导。保留 3 作为下限的理由与
	// 它当初作为默认值的理由相同——入队后的第一次复检几乎必然失败
	// （`blindGate` 就是为了这个），只给一次额度等于把队列关掉。
	DefaultQueueMaxRedispatchAttempts = 3
	// queueReleaseBacklog 是未消费容量释放事件的 FIFO 上限。
	//
	// 事件是**提示**而不是账本：积压超过上限时丢弃新事件不会漏掉容量，
	// 因为放行循环本身还有定时轮询这条 work-conserving 兜底路径。
	// 不设上限的话，一个长时间没有等待者的队列会把事件无限攒下去。
	queueReleaseBacklog = 64
)

// DefaultQueueConfig 返回队列的默认参数（**Enabled 为 false**）。
func DefaultQueueConfig() QueueConfig {
	return QueueConfig{
		Enabled:               false,
		ShortCapacity:         DefaultQueueShortCapacity,
		LongCapacity:          DefaultQueueLongCapacity,
		LongReservedShare:     DefaultQueueLongReservedShare,
		MaxWaitMS:             DefaultQueueMaxWaitMS,
		RetryIntervalMS:       DefaultQueueRetryIntervalMS,
		TokenRatePerInstance:  0,
		TokenBurstPerInstance: 0,
		MaxRedispatchAttempts: DefaultQueueMaxRedispatchAttempts,
	}
}

// normalizeQueueConfig 把"配置里没写"（0 值）的参数替换成默认值。
//
// 逐字段兜底，理由与 normalizeOverloadConfig 相同：只配了等待上限的部署
// 不应该因此丢掉两个队列容量。
func normalizeQueueConfig(c QueueConfig) QueueConfig {
	d := DefaultQueueConfig()
	if c.ShortCapacity <= 0 {
		c.ShortCapacity = d.ShortCapacity
	}
	if c.LongCapacity <= 0 {
		c.LongCapacity = d.LongCapacity
	}
	if c.LongReservedShare <= 0 {
		c.LongReservedShare = d.LongReservedShare
	}
	if c.LongReservedShare >= 1 {
		// 份额为 1 会让长请求完全独占放行，短请求永远排不到——
		// 与"短请求优先"的初衷正好相反。这里收敛到默认值而不是照单全收。
		c.LongReservedShare = d.LongReservedShare
	}
	if c.MaxWaitMS <= 0 {
		c.MaxWaitMS = d.MaxWaitMS
	}
	if c.RetryIntervalMS <= 0 {
		c.RetryIntervalMS = d.RetryIntervalMS
	}
	if c.TokenRatePerInstance < 0 {
		c.TokenRatePerInstance = 0
	}
	if c.TokenBurstPerInstance < 0 {
		c.TokenBurstPerInstance = 0
	}
	if c.AgingMS < 0 {
		c.AgingMS = 0
	}
	// 老化阈值必须小于等待上限：否则长请求在被老化放行之前就已经先超时了，
	// aging 看上去开着、实际永远不会生效（超时先到）。M0 也会拦一次，
	// 这里兜底是为了让直接构造 Config 的调用方（测试、嵌入式使用）不会
	// 拿到一个静默失效的组合。
	if c.AgingMS > 0 && c.AgingMS >= c.MaxWaitMS {
		c.AgingMS = 0
	}
	// 突发额度未配置时按"一秒的持续额度"推导：既允许正常的批处理突发，
	// 又不至于让速率限制形同虚设。至少为 1，否则任何请求都过不去。
	if c.TokenBurstPerInstance == 0 && c.TokenRatePerInstance > 0 {
		c.TokenBurstPerInstance = int64(math.Ceil(c.TokenRatePerInstance))
		if c.TokenBurstPerInstance < 1 {
			c.TokenBurstPerInstance = 1
		}
	}
	// 复检尝试上限至少为 1：0 会让队列永远不做任何复检，
	// 于是"入队"退化成"直接 503"，队列形同虚设。
	//
	// 未配置（<= 0）时**按等待窗口推导**，而不是取常数 3：见
	// `derivedRedispatchAttempts` 与 `QueueConfig.MaxRedispatchAttempts`
	// 的说明（缺陷 D2 —— 有效等待上限必须由 `max_wait_ms` 决定）。
	if c.MaxRedispatchAttempts <= 0 {
		c.MaxRedispatchAttempts = derivedRedispatchAttempts(c.MaxWaitMS, c.RetryIntervalMS)
	}
	return c
}

// derivedRedispatchAttempts 由等待窗口与放行节拍推导复检额度（缺陷 D2）。
//
// 触发复检的两条路径是"容量释放事件"与"兜底节拍"，后者每
// `retryIntervalMS` 一次。若额度固定为常数，一次入队的有效等待上限就是
// `额度 × 节拍`，与 `maxWaitMS` 无关——实测 `max_wait_ms=4000` /
// `retry_interval_ms=50` 时请求在 51–102ms 被 503（额度 3），而配置声明
// 的是 4000ms。推导式给出的是"窗口内每个节拍各一次，外加入队时的首次
// 复检"，因此额度不会在窗口用完之前耗尽。
//
// 推导值恒 >= DefaultQueueMaxRedispatchAttempts：推导只应**放宽**额度，
// 不应把既有部署的额度压到 3 以下（那会让修复在某些配置上变成收紧）。
func derivedRedispatchAttempts(maxWaitMS, retryIntervalMS int) int {
	if maxWaitMS <= 0 || retryIntervalMS <= 0 {
		return DefaultQueueMaxRedispatchAttempts
	}
	// ceil + 1：加的那一次是入队后的首次复检（它不受节拍门控）。
	n := (maxWaitMS+retryIntervalMS-1)/retryIntervalMS + 1
	if n < DefaultQueueMaxRedispatchAttempts {
		n = DefaultQueueMaxRedispatchAttempts
	}
	return n
}

// QueueDescription 返回一句话描述生效形态，供启动日志确认。
func (c QueueConfig) QueueDescription() string {
	if !c.Enabled {
		return "off"
	}
	return fmt.Sprintf(
		"on(short_cap=%d, long_cap=%d, long_share=%.2f, max_wait=%dms, retry_interval=%dms, "+
			"token_rate=%g/s, token_burst=%d, aging=%dms, max_redispatch=%d)",
		c.ShortCapacity, c.LongCapacity, c.LongReservedShare,
		c.MaxWaitMS, c.RetryIntervalMS, c.TokenRatePerInstance, c.TokenBurstPerInstance,
		c.AgingMS, c.MaxRedispatchAttempts)
}
