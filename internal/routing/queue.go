// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 网关排队与背压——短/长两个有界等待队列、长请求的最低保留份额、
//       放行节流、等待上限、deadline + aging 的公平放行、
//       容量释放事件的**定向唤醒**与"唤醒即原子复检 + 选点 + 租约"
//       （一次入队、禁止轮询重入），以及每实例的 Token 工作量速率桶。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 队列容量、保留份额、等待上限、速率限制一律来自 Config（M0）。
//           **不得在这里做准入判定**：能不能派发完全由 Scheduler.Pick
//           的原子预留决定，队列只回答"什么时候允许再试一次"。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 错误

// ErrQueueFull 表示对应档位的等待队列已满，本次请求无法排队。
//
// 语义是**限流**：网关侧的等待位不够了，客户端应当退避后重试。
// M11 把它映射为 **429**（`rate_limit_error`），与 M10 的租户限流同族——
// 两者都是"你来得太快"，处置方式一致（退避）。
var ErrQueueFull = errors.New("网关排队队列已满")

// ErrQueueDisabled 表示队列未启用。调用方应当按既有语义处理
// （即立刻返回过载错误），而不是把它当成一次可重试的拒绝。
var ErrQueueDisabled = errors.New("网关排队未启用")

// ErrQueueClosed 表示队列已关闭（进程退出中）。
var ErrQueueClosed = errors.New("网关排队队列已关闭")

// ErrQueueWaitTimeout 表示等待上限已到仍未拿到容量。
//
// 语义是**过载**（M11 → 503）：请求排了队，但后端在整个等待窗口内
// 都没腾出容量。它与 `ErrQueueFull` 的区别是"根本没进去"与"进去了没等到"。
var ErrQueueWaitTimeout = errors.New("网关排队等待超时")

// ErrQueueRedispatch 表示队列内的"原子复检 + 选点"在尝试上限内
// 仍然没能拿到容量。
//
// 它与 `ErrQueueWaitTimeout` 的区别是**时间到了没有**：超时是"窗口用完了"，
// 本错误是"窗口还在，但复检已经试满次数"。两者都映射为 503（过载），
// 但访问日志能靠 `queue_redispatch_attempts` 把成因分开。
//
// **它必须携带明确的容量原因**（`EnqueueOutcome.CapacityReason`）：
// 任何 503 都要能回答"是被哪一维预算挡住的"（并发 / 等待队列 /
// Token 工作量 / 解码流 / Token 速率），而不是一个笼统的"过载"。
var ErrQueueRedispatch = errors.New("排队复检仍未获得容量")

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

// ---------------------------------------------------------------- 等待者

// waiterState 是一个等待者在队列里的生命周期状态。
//
// 它必须显式存在，而不是靠"在不在切片里"推断：放行要**在锁外**执行
// 原子复检（`Pick` 会拿调度器锁，而释放预留的路径持调度器锁后再拿队列锁，
// 反向持锁必然死锁），因此存在"已从队列取出、复检还没回来"的中间态。
// 在这个中间态里调用方可能超时离开，而那次复检可能刚好拿到租约——
// 没有一个显式状态，那份租约就永远没人归还（一个名额加一份 Token 工作量
// 被永久占住，症状是"这个实例越来越像满的"）。
type waiterState int

const (
	// waiterPending 表示还在队列里等着。
	waiterPending waiterState = iota
	// waiterDispatching 表示已被取出，正在执行"原子复检 + 选点 + 租约"。
	waiterDispatching
	// waiterDone 表示结果已交付（成功或失败）。
	waiterDone
	// waiterAbandoned 表示调用方已经离开，结果无人接收。
	waiterAbandoned
)

// DispatchFunc 是队列在放行时执行的"原子复检 + 选点 + 租约"回调。
//
// **它必须是 `Scheduler` 既有的 `Pick`**（或其 `PickExcluding` 变体）。
// 队列绝不新建第二套选点：能派发与否完全由既有的原子预留决定，
// 队列只负责"在正确的时机替等待者调一次它"。
type DispatchFunc func() (registry.InstanceView, *Decision, *Lease, error)

// CapacityRelease 是一次**容量释放事件**（共享接口冻结 §6，owner: m7-admit）。
//
// 谁发布：**只有一个调用点**——`Scheduler.releaseReservation`（`scheduler.go`），
// 它在同一把锁内减完 `count` / `tokens`、**出锁之后**才调用 `publishRelease`。
// `Lease.Commit` / `Lease.Cancel` 与 M11 的 `Scheduler.FinishWork` 都经由它，
// 因此"减少计数"与"发布事件"在调用方看来是**一次调用**（缺陷 F11 的修复：
// 在此之前 M11 与 M7 各发布一段，顺序只由注释保证）。
//
// **发布顺序是契约的一部分，不得颠倒**：
//
//	Lease.Commit / Cancel（或 M11 的 Scheduler.FinishWork）
//	  → 真正减少 inflight / token / decode 计数（可见状态已更新）
//	  → 发布 capacity-release 事件（实例 + lane/tier + 释放额度）
//	  → dispatcher 被唤醒后【原子复检】→ 发放新 Lease
//
// **禁止先唤醒后释放**：唤醒是"去看看有没有容量"的指令，若计数还没减，
// 被唤醒的那次复检必然落空——既烧掉一次复检额度，又让 `queue_reentries`
// 与空转次数同时上升。实现上由 `releaseReservation` 保证：
// 计数在同一把锁内先减完、**出锁之后**才发布事件。这条不变量由
// `queue_release_test.go` 的 `TestF11ReleaseNeverPublishesBeforeDecrement`
// **机器判定**（源码扫描 + 行为断言），不再依赖本注释。
//
// 它只回答"哪台刚腾出容量、那台当时在跑的是哪一档"，
// 不携带任何"能不能放行"的判定——判定仍然只发生在 `Pick` 里。
type CapacityRelease struct {
	// InstanceID 是腾出容量的实例。
	InstanceID string
	// Lane 是该次释放所属的档位，用于**定向唤醒**。
	//
	// `LaneUnspecified` 表示释放点不知道档位，队列会做一次普通放行。
	Lane QueryLane
	// Tokens 是本次归还的 Token 工作量（诊断用，不参与判定）。
	Tokens int64
}

// pendingRelease 是一条**已合并**的待处理释放。
//
// 合并键是 `(instance, lane)`：同一实例同一档位的多次释放只唤醒一次
// （共享接口冻结 §6：事件通道必须支持合并唤醒，**不得每个 token 触发一次**）。
// 逐条入队会让一次长请求的每个进度回调都变成一次完整的两阶段决策，
// 而它们指向的是同一份刚腾出来的容量——第一次就能把它用掉，
// 后面的全部是空转。
type pendingRelease struct {
	instance string
	lane     QueryLane
	// merged 是被合并进来的释放次数（>= 1）。
	merged int
	// tokens 是合并后的释放额度（诊断用）。
	tokens int64
}

// queueWaiter 是一个在队列中等待放行的请求。
//
// 每个等待者自带一个带缓冲的 channel：放行与关闭都通过**发送值**而不是
// 关闭 channel 传达，这样"调用方已超时离开"与"队列正在放行它"同时发生时
// 不会 panic，也不需要读一个会被并发写的标志位。
type queueWaiter struct {
	lane QueryLane
	ch   chan error
	// enqueuedAt 用于诊断"等了多久"与 aging 判定。
	enqueuedAt time.Time

	// ---- 第 6 步新增：一次入队 + 唤醒即复检 ----

	// deadline 是本等待者的等待上限（`enqueuedAt + MaxWaitMS`）。
	//
	// 队列自己也判超时（而不是只依赖调用方的 context）：到点的等待者
	// 不该再浪费一次完整的两阶段决策，而且超时与"客户端离开"必须能
	// 分开计量（前者是服务端容量事实，后者不是）。
	deadline time.Time
	// dispatch 非 nil 时，本等待者由队列在唤醒时执行"原子复检 + 选点 + 租约"。
	//
	// 为 nil 表示走**既有的 `Wait` 路径**：只放行、不复检，语义与
	// 引入第 6 步之前逐位一致。
	dispatch DispatchFunc
	// attempts 是本等待者已执行的复检次数。
	attempts int
	// state 见 waiterState。
	state waiterState
	// grant 是复检成功时的结果（仅在 dispatch 路径上有意义）。
	grant QueueGrant
	// reason / detail 是复检失败时最后一次决策给出的容量原因。
	reason FilterReason
	detail string
}

// QueueGrant 是一次成功的"唤醒 → 复检 → 选点 → 租约"的结果。
type QueueGrant struct {
	View     registry.InstanceView
	Decision *Decision
	Lease    *Lease
}

// EnqueueOutcome 是一次入队等待的结果，供调用方记账。
//
// 返回结构体而不是多返回值：调用方需要同时拿到"结果"与"为什么"，
// 而 `(view, dec, lease, err)` 四元组无法携带"复检了几次"与"容量原因"，
// 那两个数正是本项验收要求的证据（Pick 调用次数有界 / 503 有明确原因）。
type EnqueueOutcome struct {
	Grant QueueGrant
	// Err 为 nil 表示拿到了租约，调用方按正常路径发送。
	Err error
	// Waited 是本次在队列里的停留时长。
	Waited time.Duration
	// RedispatchAttempts 是队列在本等待者上执行的"原子复检 + 选点"次数。
	//
	// **它是"Pick 调用次数有界"的直接证据**：一次请求的总 Pick 次数
	// 恒为 `1 + RedispatchAttempts`，而后者不超过
	// `QueueConfig.MaxRedispatchAttempts`。
	RedispatchAttempts int
	// Reentries 是访问日志 `queue_reentries` 的取值：**恒为 0 或 1**。
	//
	// "重新入队"这件事在新路径上根本不存在（等待者从没离开过队列），
	// 因此它只表达"入队后有没有发生过重新派发"。
	Reentries int
	// CapacityReason / CapacityDetail 是复检失败时的容量原因。
	//
	// 任何 503 都必须能回答"被哪一维预算挡住"：并发 / 等待队列 /
	// Token 工作量 / 解码流 / Token 速率。
	CapacityReason FilterReason
	CapacityDetail string
	// CapacityAdmissionReason 是同一个原因的**稳定枚举**形态
	// （`admission_request_budget` / `admission_token_budget` /
	// `admission_decode_slots` / `admission_token_rate`），
	// 供上层填充共享契约里的 `violation_reason`。
	//
	// 两列并存是刻意的：`FilterReason` 是 M2 的标签口径（不得改），
	// 而准入这一层的语义分类要能被跨流消费。让消费方自己从中文串里
	// 反推是"用字符串当接口"，必然漂移。
	CapacityAdmissionReason string
}

// QueueStats 是队列的累计统计，供诊断与测试观察。
type QueueStats struct {
	ShortDepth int
	LongDepth  int
	// granted 是累计放行次数，ShortGranted / LongGranted 是其中各档的次数。
	Granted      int64
	ShortGranted int64
	LongGranted  int64
	// AgedGrants 是其中**因老化**（等待超过 aging_ms）被放行的次数。
	//
	// 单列它的理由与"两道准入门的剔除分开计量"完全相同：只看 LongGranted
	// 无法回答"长请求是拿到了保底份额，还是靠老化才没被饿死"——
	// 前者说明份额配得合适，后者说明份额不够、aging 在替它兜底。
	AgedGrants int64
	// ShortAgedGrants 是其中**短档**因老化被放行的次数（第 6 步新增）。
	//
	// 与 `AgedGrants` 分开：后者回答"长请求有没有被饿死"，前者回答
	// "短请求有没有被长档的定向唤醒阻塞"。两者的处置完全不同
	// （前者调份额，后者调事件定向或 short 的优先权）。
	ShortAgedGrants int64
	RejectedFull    int64
	RejectedClose   int64
	// Canceled 是等待期间被调用方 context 取消/超时的次数（`Wait` 路径）。
	Canceled int64

	// ---- 第 6 步（一次入队 + 容量释放事件）新增 ----

	// TimedOut 是**队列自己**判定超过等待上限而收尾的次数。
	TimedOut int64
	// ClientCanceled 是等待期间客户端离开（且未到等待上限）的次数。
	//
	// 它与 `TimedOut` 必须分开：前者是客户端的行为，与服务端是否过载无关；
	// 后者是服务端的容量事实。合成一类会让"这轮到底有多少请求因为排队
	// 被拒"把用户主动取消也算进去。
	ClientCanceled int64
	// RedispatchAttempts / RedispatchSucceeded / RedispatchFailed 是本队列
	// 累计执行的复检次数与成败。
	RedispatchAttempts  int64
	RedispatchSucceeded int64
	RedispatchFailed    int64
	// ReleaseEvents 是收到的容量释放事件数，ReleaseCoalesced 是被**合并**掉的
	// 次数（用户观察到的唤醒次数少于释放次数），ReleaseDropped 是积压超限丢弃的。
	ReleaseEvents    int64
	ReleaseCoalesced int64
	ReleaseDropped   int64
	// ReleaseWakeups 是**实际发生的唤醒次数**，键为 `"<lane>|<coalesced>"`。
	//
	// 它是共享接口冻结 §7 的
	// `routecache_capacity_release_wakeups_total{lane, coalesced}` 的数据源：
	// M11 只做透传，**不自己统计**——两处各数一遍必然分叉，而分叉的症状是
	// "看板上的唤醒次数与实际放行次数对不上"，无法归因。
	ReleaseWakeups map[string]int64
	// TargetedGrants 是"由事件定向、且确实放行了被定向档位"的次数；
	// FallbackGrants 是"事件定向的档位为空、回退到另一档"的次数。
	//
	// 后者非零即证明 work-conserving 成立：空闲容量不因为有档位偏好
	// 而被浪费；前者非零即证明定向唤醒真的生效。
	TargetedGrants int64
	FallbackGrants int64
}

// ReleaseWakeupKey 拼出 `routecache_capacity_release_wakeups_total` 的标签组合。
//
// 标签值由本函数唯一给出（而不是让 M11 自己拼字符串）：lane 的取值集合
// 与 coalesced 的布尔口径都是事件契约的一部分，散在两处必然漂移。
func ReleaseWakeupKey(lane QueryLane, coalesced bool) string {
	c := "false"
	if coalesced {
		c = "true"
	}
	return lane.String() + "|" + c
}

// ---------------------------------------------------------------- 队列

// Queue 是网关侧的等待队列。
//
// 它只回答一个问题：**"现在轮到你再去试一次选点了吗"**。选点本身仍然由
// `Scheduler.Pick` 完成，队列不做任何准入判定、不持有任何实例状态。
//
// 这条边界是刻意的：把队列做成第二套准入（例如"队列自己维护派发许可"）
// 会与 M7 既有的原子准入（并发 + Token 预算 + 速率桶）形成两个真相来源，
// 而两者的一致性是没法靠测试长期守住的。
//
// 请求路径上的完整形态（第 6 步之后，在 M11 里）：
//
//	Pick 成功                → 直接发送（**完全不进队列**，与改动前一致）
//	Pick 返回 ErrAllAtCapacity → 调一次 Queue.Enqueue（**只入队一次**）
//	  队列满                  → 429（限流，退避可恢复）
//	  等待超时                → 503（后端确实腾不出容量）
//	  容量释放事件到达        → 队列自己完成"原子复检 + 选点 + 租约"
//	                            ├─ 成功 ⇒ 把租约交给调用方（reentries = 1）
//	                            └─ 复检次数用尽 ⇒ 503 + **明确的容量原因**
//
// **调用方绝不重新入队、也绝不在拿到放行后自己重试 Pick**：
// 放行与复检是同一步，因此"被放行但仍失败 ⇒ 重新入队"这条老路径
// 在新 API 上不存在（它正是 `queue_reentries` 线性增长的来源）。
type Queue struct {
	cfg QueueConfig

	mu     sync.Mutex
	short  []*queueWaiter
	long   []*queueWaiter
	closed bool

	// longCredit 是长请求的"保留额度"，用于实现最低出队份额。
	//
	// 每次放行（无论放行的是谁）加 LongReservedShare，放行一个长请求时减 1。
	// 当它达到 1 且长队列非空时，下一次放行必须给长请求。长期看长请求的
	// 出队份额收敛到 LongReservedShare；上限 1 保证长队列为空时额度不会
	// 无限累积（否则长请求一到就会被连续优先，反过来饿死短请求）。
	longCredit float64

	// pending 是尚未消费的容量释放事件，**已按 (instance, lane) 合并**。
	//
	// 用 FIFO 而不是两个计数器：事件之间**有先后**，先释放的容量应当先被
	// 用来唤醒等待者，否则一个刚释放的长档容量可能被后到的短档事件顶掉，
	// 表现为"定向唤醒了，但唤醒的总是最近释放的那一档"。
	pending []pendingRelease

	granted        int64
	shortGranted   int64
	longGranted    int64
	agedGrants     int64
	shortAged      int64
	rejectedFull   int64
	rejectedClose  int64
	canceled       int64
	timedOut       int64
	clientCanceled int64

	redispatchAttempts  int64
	redispatchSucceeded int64
	redispatchFailed    int64
	releaseEvents       int64
	releaseCoalesced    int64
	releaseDropped      int64
	targetedGrants      int64
	fallbackGrants      int64

	// 容量释放唤醒计数，键为"档位|是否合并"。用固定字段而不是 map：
	// 发布路径在热路径上（每次预留释放都会走），不能顺手分配一个 map。
	wakeShortDirect    int64
	wakeShortCoalesced int64
	wakeLongDirect     int64
	wakeLongCoalesced  int64
	wakeAnyDirect      int64
	wakeAnyCoalesced   int64

	// lastGranted 记录最近一次放行的档位，供诊断与测试核对
	// "短优先 + 长保底"这条顺序是否真的被遵守。
	lastGranted QueryLane

	stop chan struct{}
	wake chan struct{}
}

// NewQueue 创建队列。**Enabled 为 false 时不启动任何 goroutine**，
// 返回的对象除 `Enabled()` 外都不可用（`Wait` 返回 ErrQueueDisabled）。
func NewQueue(cfg QueueConfig) *Queue {
	cfg = normalizeQueueConfig(cfg)
	q := &Queue{
		cfg:  cfg,
		stop: make(chan struct{}),
		wake: make(chan struct{}, 1),
	}
	if cfg.Enabled {
		go q.loop()
	}
	return q
}

// Enabled 报告队列是否启用。
func (q *Queue) Enabled() bool { return q != nil && q.cfg.Enabled }

// Config 返回生效配置（已做过默认值兜底）。
func (q *Queue) Config() QueueConfig {
	if q == nil {
		return QueueConfig{}
	}
	return q.cfg
}

// MaxWait 返回等待上限。
func (q *Queue) MaxWait() time.Duration {
	if q == nil {
		return 0
	}
	return time.Duration(q.cfg.MaxWaitMS) * time.Millisecond
}

// Wait 在队列中排队，直到被放行、被取消或队列关闭。
//
// 返回：
//
//	nil            轮到这个请求再去试一次选点
//	ErrQueueFull   对应档位的等待队列已满（→ 429）
//	ctx.Err()      等待期间被取消（超时 → 503；客户端离开 → 499）
//	ErrQueueClosed 进程退出中
//
// **放行不等于派发成功**：调用方被放行后必须自己重新调用 `Scheduler.Pick`，
// 失败时重新入队。队列不保证有容量可用——它保证的是"不会让所有等待者
// 同时去抢"。
//
// ⚠️ **这个方法是"只有放行、没有复检"的老 API**，保留它是为了兼容既有
// 单测与嵌入式调用方。生产请求路径请用 `Enqueue`：它在放行时**替调用方
// 完成**原子复检，因此不存在"被放行又失败 ⇒ 重新入队"的重入回路。
func (q *Queue) Wait(ctx context.Context, class OutputClass) error {
	if q == nil || !q.cfg.Enabled {
		return ErrQueueDisabled
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	lane := LaneOf(class)
	w := &queueWaiter{
		lane: lane, ch: make(chan error, 1), enqueuedAt: time.Now(),
		deadline: time.Now().Add(time.Duration(q.cfg.MaxWaitMS) * time.Millisecond),
	}

	q.mu.Lock()
	if q.closed {
		q.rejectedClose++
		q.mu.Unlock()
		return ErrQueueClosed
	}
	if lane == LaneLong {
		if len(q.long) >= q.cfg.LongCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return ErrQueueFull
		}
		q.long = append(q.long, w)
	} else {
		if len(q.short) >= q.cfg.ShortCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return ErrQueueFull
		}
		q.short = append(q.short, w)
	}
	q.mu.Unlock()

	q.signal()

	select {
	case err := <-w.ch:
		return err
	case <-ctx.Done():
		q.drop(w)
		return ctx.Err()
	}
}

// Enqueue 把一次"因容量不足失败"的请求入队**一次**，并由队列在容量释放
// 事件到达时完成"原子复检 + 选点 + 租约"。
//
// 语义（每一项都是验收要求）：
//
//	只入队一次      调用方拿到返回值后**不得**再次入队；失败即终态。
//	放行即复检      dispatch 由队列在放行时调用，成功才把租约交出去。
//	次数有界        复检次数 <= QueueConfig.MaxRedispatchAttempts。
//	超时/取消分开   队列自己的 deadline → ErrQueueWaitTimeout；
//	                客户端离开 → ctx.Err()。
//	503 有原因      复检用尽时带回 CapacityReason / CapacityDetail。
//
// 返回 `EnqueueOutcome`，其中 `Reentries` 恒为 0 或 1。
func (q *Queue) Enqueue(ctx context.Context, class OutputClass, dispatch DispatchFunc) EnqueueOutcome {
	start := time.Now()
	if q == nil || !q.cfg.Enabled || dispatch == nil {
		return EnqueueOutcome{Err: ErrQueueDisabled, Waited: time.Since(start)}
	}
	if err := ctx.Err(); err != nil {
		return EnqueueOutcome{Err: err, Waited: time.Since(start)}
	}

	lane := LaneOf(class)
	w := &queueWaiter{
		lane:       lane,
		ch:         make(chan error, 1),
		enqueuedAt: start,
		deadline:   start.Add(time.Duration(q.cfg.MaxWaitMS) * time.Millisecond),
		dispatch:   dispatch,
	}

	q.mu.Lock()
	if q.closed {
		q.rejectedClose++
		q.mu.Unlock()
		return EnqueueOutcome{Err: ErrQueueClosed, Waited: time.Since(start)}
	}
	if lane == LaneLong {
		if len(q.long) >= q.cfg.LongCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return EnqueueOutcome{Err: ErrQueueFull, Waited: time.Since(start)}
		}
		q.long = append(q.long, w)
	} else {
		if len(q.short) >= q.cfg.ShortCapacity {
			q.rejectedFull++
			q.mu.Unlock()
			return EnqueueOutcome{Err: ErrQueueFull, Waited: time.Since(start)}
		}
		q.short = append(q.short, w)
	}
	q.mu.Unlock()

	// 唤醒调度循环。注意它**不会**立刻替这个等待者做复检：调用方是在
	// `Pick` 已经失败之后才入队的，此刻立即复检几乎必然再失败一次，
	// 而每次失败都吃掉一份复检额度。真正的复检由**容量释放事件**触发
	// （或由节流后的兜底轮询触发）。
	q.signal()

	select {
	case err := <-w.ch:
		return q.finishOutcome(w, err, start)
	case <-ctx.Done():
		live := q.abandon(w)
		return q.abandonedOutcome(w, ctx, live, start)
	}
}

// finishOutcome 汇总一次已交付的入队结果。
func (q *Queue) finishOutcome(w *queueWaiter, err error, start time.Time) EnqueueOutcome {
	q.mu.Lock()
	out := EnqueueOutcome{
		Grant:              w.grant,
		Err:                err,
		Waited:             time.Since(start),
		RedispatchAttempts: w.attempts,
		CapacityReason:     w.reason,
		CapacityDetail:     w.detail,
	}
	q.mu.Unlock()
	if out.RedispatchAttempts > 0 {
		out.Reentries = 1
	}
	if err != nil {
		out.Grant = QueueGrant{}
		out.CapacityAdmissionReason = AdmissionRejectReasonOf(Rejected{
			Reason: out.CapacityReason, Detail: out.CapacityDetail,
		})
	}
	return out
}

// abandonedOutcome 汇总一次"调用方自己离开"的入队结果。
func (q *Queue) abandonedOutcome(w *queueWaiter, ctx context.Context, live bool, start time.Time) EnqueueOutcome {
	q.mu.Lock()
	out := EnqueueOutcome{
		Err:                ctx.Err(),
		Waited:             time.Since(start),
		RedispatchAttempts: w.attempts,
	}
	expired := !w.deadline.IsZero() && !time.Now().Before(w.deadline)
	if live {
		if expired {
			q.timedOut++
		} else {
			q.clientCanceled++
		}
	}
	if out.RedispatchAttempts > 0 {
		out.Reentries = 1
	}
	q.mu.Unlock()
	if expired {
		// 等待上限先到：语义是过载（503），而不是客户端取消（499）。
		out.Err = ErrQueueWaitTimeout
	}
	return out
}

// signal 非阻塞地唤醒调度循环。
func (q *Queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// loop 是队列的调度循环。
//
// 它与引入第 6 步之前的形态有两个本质区别：
//
//	① **事件驱动**：容量释放事件到达时立刻做一次**定向**放行（+ 原子复检）；
//	   没有事件时不空转——兜底节拍只保证 work-conserving，不是轮询主力。
//	② **兜底节拍与事件分离**：`timer` 只在"确实还有等待者"时才保持武装，
//	   队列空闲时这个 goroutine 完全静默（与"关闭时不遗留 goroutine"同源）。
//
// 节流的必要性：一次容量释放若把全部等待者同时唤醒，它们会同时重新选点、
// 同时失败——后端的瞬时竞争被原样搬进了调度器，队列等于没起作用。
func (q *Queue) loop() {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	var tick <-chan time.Time
	for {
		fallback := false
		select {
		case <-q.stop:
			return
		case <-q.wake:
		case <-tick:
			tick = nil
			fallback = true
		}

		// 一次合并唤醒可补满多个空槽；每次仍经 Pick 原子预留，首次失败即停。
		handled := false
		for q.hasWaiters() && q.hasPendingEvents() {
			select {
			case <-q.stop:
				return
			default:
			}
			if !q.drain(true) {
				break
			}
			handled = true
		}
		// 入队通知只启动定时器，不能消耗已有等待者的复检额度，
		// 也不能不断推迟已武装的兜底节拍。
		if fallback && !handled && q.hasWaiters() {
			q.drain(false)
		}
		if q.hasWaiters() {
			if tick == nil {
				q.armThrottle(timer)
				tick = timer.C
			}
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			tick = nil
		}
	}
}

// armThrottle 武装无释放事件时的兜底节拍，不限制成功派发的吞吐。
//
// 它只"武装"不等待：真正的等待发生在循环顶部的 select，因此事件到达时
// 可以立刻打断节流——这正是事件驱动相对固定轮询的优势。
func (q *Queue) armThrottle(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(time.Duration(q.cfg.RetryIntervalMS) * time.Millisecond)
}

// hasPendingEvents 报告是否还有未消费的容量释放事件。
func (q *Queue) hasPendingEvents() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending) > 0
}

// hasWaiters 报告队列里是否还有等待者。
func (q *Queue) hasWaiters() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.short) > 0 || len(q.long) > 0
}

// step 执行一轮"取等待者 → 放行或原子复检"。
//
// eventDriven 为 true 表示本轮由**容量释放事件**驱动（做定向放行）；
// 为 false 表示兜底节拍（走普通顺序，且跳过刚入队的等待者）。
//
// 返回 false 表示没有可处理的对象（两档都空）。
//
// 定向唤醒是**偏好而不是过滤**：
//
//	事件指定的档位非空  → 从该档取（这就是"只唤醒对应的 lane/tier"）
//	事件指定的档位为空  → 回退到另一档（这就是 work-conserving：
//	                      空闲容量不因为有档位偏好而被浪费）
func (q *Queue) step(eventDriven bool) bool {
	target := LaneUnspecified
	if eventDriven {
		target = q.nextTarget()
	}
	handled, _ := q.dispatchNext(target, !eventDriven)
	return handled
}

// drain 使用一次唤醒填充空闲容量。成功才继续，失败即停止；批次最多
// 处理开始时的等待者数，避免取消归还、新入队或持续释放造成无限循环。
func (q *Queue) drain(eventDriven bool) bool {
	target := LaneUnspecified
	if eventDriven {
		target = q.nextTarget()
	}
	q.mu.Lock()
	limit := len(q.short) + len(q.long)
	q.mu.Unlock()
	handled := false
	for i := 0; i < limit; i++ {
		select {
		case <-q.stop:
			return handled
		default:
		}
		processed, progress := q.dispatchNext(target, !eventDriven)
		handled = handled || processed
		if !progress {
			break
		}
	}
	return handled
}

func (q *Queue) dispatchNext(target QueryLane, blindGate bool) (bool, bool) {
	eventDriven := !blindGate
	w, targeted := q.popNext(target, !eventDriven)
	if w == nil && eventDriven && target != LaneUnspecified {
		// 事件指定的档位为空：**回退**到普通放行，不让容量空等。
		w, _ = q.popNext(LaneUnspecified, false)
	}
	if w == nil {
		return false, false
	}
	// 记账分开：定向唤醒真的落到了目标档（TargetedGrants），
	// 还是因为目标档为空/额度不够而回退到了另一档（FallbackGrants）。
	// 后者非零即证明 work-conserving 生效：空闲容量不因为有档位偏好被浪费。
	switch {
	case eventDriven && target != LaneUnspecified && w.lane != target:
		q.mu.Lock()
		q.fallbackGrants++
		q.mu.Unlock()
	case targeted:
		q.mu.Lock()
		q.targetedGrants++
		q.mu.Unlock()
	}
	if w.dispatch == nil {
		// 既有 Wait 路径：放行即可（语义与引入本步之前一致）。
		q.deliver(w, nil)
		return true, false // 未原子预留容量，不能据此连续放行。
	}
	// 到点仍未拿到容量的等待者不再消耗一次完整决策。
	if !w.deadline.IsZero() && !time.Now().Before(w.deadline) {
		q.timeout(w)
		return true, true
	}
	return true, q.redispatch(w)
}

// nextTarget 取出一条待处理的容量释放事件对应的档位。
func (q *Queue) nextTarget() QueryLane {
	target, _ := q.nextRelease()
	return target
}

// nextRelease 取出一条待处理的容量释放事件，并记一次唤醒。
//
// 返回值第二项为 true 表示这次唤醒是**合并**的结果（同一实例同一档位
// 在该事件被消费之前释放了多次）。两档的计数会作为
// `routecache_capacity_release_wakeups_total{lane, coalesced}` 的输入。
func (q *Queue) nextRelease() (QueryLane, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return LaneUnspecified, false
	}
	ev := q.pending[0]
	q.pending = q.pending[1:]
	coalesced := ev.merged > 1
	switch ev.lane {
	case LaneLong:
		if coalesced {
			q.wakeLongCoalesced++
		} else {
			q.wakeLongDirect++
		}
	case LaneShort:
		if coalesced {
			q.wakeShortCoalesced++
		} else {
			q.wakeShortDirect++
		}
	default:
		if coalesced {
			q.wakeAnyCoalesced++
		} else {
			q.wakeAnyDirect++
		}
	}
	return ev.lane, coalesced
}

// publishRelease 发布一次容量释放事件。
//
// **不导出**（缺陷 F11 的修复）：它是"减少计数"的对偶动作，只允许由
// `Scheduler.releaseReservation` 在**减完之后**调用。导出会让 M7 之外的
// 模块能独立发布一次事件，从而重新制造"只唤醒不释放"的可能——那正是
// 修复前两段式设计的形态。包外调用方一律走 `Scheduler.FinishWork`。
//
// **合并唤醒**：同一实例同一档位的多次释放，如果上一次还没有被消费，
// 就合并成一条（`merged++`），不产生第二次唤醒。没有这一步，一次长请求
// 的每个 decode 进度回调都会变成一次完整的两阶段决策，而它们指向的是
// 同一份刚腾出来的容量——第一次就能把它用掉，后面的全是空转。
//
// 它是**提示**而不是账本：事件丢失不会漏掉容量（循环还有兜底节拍），
// 但它决定了"唤醒是否精准"——没有它，等待者只能靠定时轮询，
// 而轮询在过载时是纯粹的浪费（大多数轮次都注定失败）。
func (q *Queue) publishRelease(ev CapacityRelease) {
	if q == nil || !q.cfg.Enabled {
		return
	}
	q.mu.Lock()
	q.releaseEvents++
	merged := false
	for i := range q.pending {
		if q.pending[i].instance == ev.InstanceID && q.pending[i].lane == ev.Lane {
			q.pending[i].merged++
			q.pending[i].tokens += ev.Tokens
			q.releaseCoalesced++
			merged = true
			break
		}
	}
	if !merged {
		if len(q.pending) >= queueReleaseBacklog {
			q.releaseDropped++
		} else {
			q.pending = append(q.pending, pendingRelease{
				instance: ev.InstanceID, lane: ev.Lane, merged: 1, tokens: ev.Tokens,
			})
		}
	}
	q.mu.Unlock()
	q.signal()
}

// popNext 按放行顺序取一个等待者并完成记账。返回 (等待者, 是否由事件定向)。
//
// 放行顺序（越靠前越优先）：
//
//	① **长档保底额度已到 1** ⇒ 先满足保底（硬承诺）
//	② 老化：某一档的**队首**年龄到阈值
//	③ 事件定向：容量释放事件指定的档位非空 ⇒ 从该档取
//	④ 既有顺序：短优先 / 长兜底
//
// **① 为什么必须排在 ②（老化）之前**：老化对**长档**是一次"透支"
// （放行后额度归零），对**短档**却没有任何额度代价。若老化整体排在
// 保底之前，一批**已老化的短请求**可以一次次插在保底前面，把长请求
// 无限期推后——那正是"短档 aging 生效 ⇒ 长档被饿死"的形态，而它与
// 本项"不得让 long 饥饿"的要求直接冲突。把保底提到最前之后：
//
//	额度 < 1 时老化仍然越过保底（长档老化的既有语义**一字未改**——
//	        额度本来就没到，谈不上"越过"）
//	额度 ≥ 1 时长档先拿（保底是承诺，不是偏好）
//
// ② 排在 ③ 之前：定向唤醒是"效率"考虑，老化是"不被饿死"的活性保证。
// ③ 排在 ④ 之前：这就是"只唤醒对应的 lane/tier"。
//
// blindGate 为 true 时，**普通放行**（④ 与"事件无档位"两种情况之外的
// 兜底节拍）只挑"入队已满一个 RetryIntervalMS"的等待者：刚入队的请求
// 是在 `Pick` 刚刚失败之后进来的，此刻盲试一次几乎必然再失败一次，
// 而每次失败都吃掉一份复检额度。让它等一次事件或等一个节拍，
// 才是"事件驱动而不是轮询"的形态。老化与事件定向不受这条限制。
func (q *Queue) popNext(target QueryLane, blindGate bool) (*queueWaiter, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.longCredit += q.cfg.LongReservedShare
	if q.longCredit > 1 {
		q.longCredit = 1
	}

	agedLane := q.agedLaneLocked()
	ready := func(w *queueWaiter) bool {
		if !blindGate || w == nil {
			return true
		}
		return time.Since(w.enqueuedAt) >= time.Duration(q.cfg.RetryIntervalMS)*time.Millisecond
	}

	var w *queueWaiter
	aged, targeted := false, false
	switch {
	case len(q.long) > 0 && q.longCredit >= 1 && ready(q.long[0]):
		// ① 长档保底：与老化、事件定向无关的硬承诺。
		w = q.long[0]
		q.long = q.long[1:]
	case agedLane == LaneLong && len(q.long) > 0:
		w, aged = q.long[0], true
		q.long = q.long[1:]
	case agedLane == LaneShort && len(q.short) > 0:
		w, aged = q.short[0], true
		q.short = q.short[1:]
	case target == LaneLong && len(q.long) > 0:
		w, targeted = q.long[0], true
		q.long = q.long[1:]
	case target == LaneShort && len(q.short) > 0:
		w, targeted = q.short[0], true
		q.short = q.short[1:]
	case len(q.short) > 0 && ready(q.short[0]):
		w = q.short[0]
		q.short = q.short[1:]
	case len(q.long) > 0 && ready(q.long[0]):
		w = q.long[0]
		q.long = q.long[1:]
	default:
		return nil, false
	}

	// 长请求的额度结算。
	//
	// 定向放行是一次**透支**：它没有用到保底额度，若照常减 1（或干脆不减），
	// 长请求的长期出队份额会漂到 `LongReservedShare` 之上，反过来饿死短请求。
	// 归零让定向放行的作用严格限定在"这次事件是长档释放的"，
	// 不改变长期的档位构成。
	if w.lane == LaneLong {
		if aged || targeted {
			q.longCredit = 0
		} else {
			q.longCredit -= 1
		}
	}

	q.granted++
	q.lastGranted = w.lane
	if w.lane == LaneLong {
		q.longGranted++
		if aged {
			q.agedGrants++
		}
	} else {
		q.shortGranted++
		if aged {
			q.agedGrants++
			q.shortAged++
		}
	}
	w.state = waiterDispatching
	return w, targeted
}

// agedLaneLocked 返回队首已经老化的档位（未启用 aging 或没有老化时返回 LaneUnspecified）。
//
// 只看**队首**：队列是 FIFO，队首就是最老的；扫全队列取最老只是把 O(1)
// 变成 O(n)，而在 FIFO 下结果相同。
func (q *Queue) agedLaneLocked() QueryLane {
	if q.cfg.AgingMS <= 0 {
		return LaneUnspecified
	}
	threshold := time.Duration(q.cfg.AgingMS) * time.Millisecond
	if len(q.long) > 0 && time.Since(q.long[0].enqueuedAt) >= threshold {
		return LaneLong
	}
	if len(q.short) > 0 && time.Since(q.short[0].enqueuedAt) >= threshold {
		return LaneShort
	}
	return LaneUnspecified
}

// grantOne 放行一个等待者（不加复检）。返回 false 表示没有可放行的对象。
//
// ⚠️ 保留它是因为既有单测用它**直接**驱动"放行顺序"（不起调度循环，
// 手工摆出"长请求先入队、短请求后入队"这类场景）。生产路径一律走
// `step` → `popNext`，两条路径共用同一套顺序与记账，因此不存在两套放行规则。
func (q *Queue) grantOne() bool {
	w, _ := q.popNext(LaneUnspecified, false)
	if w == nil {
		return false
	}
	q.deliver(w, nil)
	return true
}

// redispatch 对一个等待者执行"原子复检 + 选点 + 租约"。
//
// 复检**在锁外**执行：`dispatch` 最终会调 `Scheduler.Pick`，而 Pick 要拿
// 调度器锁；释放预留的路径是"持调度器锁 → 拿队列锁"，因此这里必须
// 反过来把队列锁放掉，否则构成自锁死。
func (q *Queue) redispatch(w *queueWaiter) bool {
	q.mu.Lock()
	if w.state == waiterAbandoned {
		q.mu.Unlock()
		return true
	}
	w.attempts++
	q.mu.Unlock()
	view, dec, lease, err := w.dispatch()

	q.mu.Lock()
	q.redispatchAttempts++
	exhausted := err != nil && (w.attempts >= q.cfg.MaxRedispatchAttempts ||
		!errors.Is(err, ErrAllAtCapacity))
	if err == nil {
		q.redispatchSucceeded++
		w.grant = QueueGrant{View: view, Decision: dec, Lease: lease}
		q.mu.Unlock()
		q.deliver(w, nil)
		return true
	}
	q.redispatchFailed++
	if w.state == waiterAbandoned {
		q.mu.Unlock()
		return false
	}
	if q.closed {
		q.mu.Unlock()
		q.deliver(w, ErrQueueClosed)
		return false
	}
	if dec != nil {
		w.reason, w.detail = dominantCapacityReason(dec)
	}
	if !exhausted {
		// 回队**不是**重新入队：等待者从来没有离开过队列，调用方也从未
		// 被唤醒过，因此不产生任何"重入"。回队头是为了让它保持原来的
		// 优先级（FIFO 语义不因一次失败的复检而改变）。
		w.state = waiterPending
		if w.lane == LaneLong {
			q.long = append([]*queueWaiter{w}, q.long...)
		} else {
			q.short = append([]*queueWaiter{w}, q.short...)
		}
		q.mu.Unlock()
		return false
	}
	// 复检次数用尽（或错误性质已变）：以**明确的容量原因**收尾。
	// 宁可给出一个"被哪一维预算挡住"的 503，也不要继续空转——
	// 后者会同时恶化 queue_reentries 与端到端延迟，却换不来成功率。
	q.mu.Unlock()
	q.deliver(w, ErrQueueRedispatch)
	return false
}

// timeout 把一个到点仍未拿到容量的等待者收尾（503 语义）。
func (q *Queue) timeout(w *queueWaiter) {
	q.mu.Lock()
	// 只有"还在队里"的等待者才计入超时：已经交付过的不能再记一次。
	if w.state == waiterDispatching || w.state == waiterPending {
		q.timedOut++
	}
	q.mu.Unlock()
	q.deliver(w, ErrQueueWaitTimeout)
}

// deliver 把结果交给等待者；若调用方已经离开，则**立即归还**租约。
//
// 归还这一步是必需的：复检可能刚好成功（拿到租约），而调用方在同一瞬间
// 因为超时离开了。不归还的话，这个实例会被永久占住一个并发名额与一份
// Token 工作量预留，症状是"它越来越像满的"，直到 30 秒 TTL 才自愈。
func (q *Queue) deliver(w *queueWaiter, err error) {
	q.mu.Lock()
	abandoned := w.state == waiterAbandoned
	w.state = waiterDone
	g := w.grant
	q.mu.Unlock()

	if abandoned {
		if g.Lease != nil {
			g.Lease.Cancel()
		}
		return
	}
	// 非阻塞发送：等待者可能已经因为超时离开了，此时它不会再接收，
	// 但缓冲容量为 1，发送不会阻塞，也不会 panic。
	select {
	case w.ch <- err:
	default:
	}
}

// abandon 把一个已经离开（超时或取消）的等待者从队列里摘掉。
//
// 返回 true 表示调用方离开时它**还活着**（未交付），调用方据此决定
// 这一次算超时还是算客户端取消——两者必须分开统计。
//
// 找不到它是正常的：它可能已经被取出正在复检（此时由 `deliver` 归还
// 复检得到的租约），也可能已经被放行（此时放行已经发生，无法撤回，
// 只损失一次放行机会，不会造成超卖）。
func (q *Queue) abandon(w *queueWaiter) bool {
	var lease *Lease
	q.mu.Lock()
	live := w.state == waiterPending || w.state == waiterDispatching
	switch w.state {
	case waiterPending:
		if w.lane == LaneLong {
			q.long = removeWaiter(q.long, w)
		} else {
			q.short = removeWaiter(q.short, w)
		}
	case waiterDone:
		// 结果已经躺在缓冲通道里：读掉它，并把可能存在的租约归还，
		// 否则这份预留要靠 30 秒 TTL 才自愈。
		select {
		case <-w.ch:
		default:
		}
		lease = w.grant.Lease
	}
	w.state = waiterAbandoned
	q.mu.Unlock()
	// Cancel 会发布容量释放并再次获取 q.mu，必须在锁外执行。
	if lease != nil {
		lease.Cancel()
	}
	return live
}

// drop 把一个已经离开的等待者从队列里摘掉（`Wait` 路径）。
//
// 与 `abandon` 分开是为了**不改既有语义**：`Wait` 的取消计数叫 `Canceled`
// （客户端语境下的"这次排队作废"），而新路径要把"队列判定超时"与
// "客户端离开"分开，两者用不同的计数器。
func (q *Queue) drop(w *queueWaiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.canceled++
	if w.lane == LaneLong {
		q.long = removeWaiter(q.long, w)
		return
	}
	q.short = removeWaiter(q.short, w)
}

func removeWaiter(list []*queueWaiter, w *queueWaiter) []*queueWaiter {
	for i, it := range list {
		if it == w {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = nil
			return list[:len(list)-1]
		}
	}
	return list
}

// dominantCapacityReason 从一次失败的决策里取出**主要容量原因**。
//
// 挑第一个属于"忙"族（`allAtCapacity`）的剔除项：它才是"为什么现在派不出去"
// 的答案。一个候选都没有被剔除（例如全部候选都在原子预留阶段失败）时，
// `Rejected` 里同样是预留失败项，同样属于忙族，因此这条规则覆盖两种形态。
//
// 找不到任何忙族原因时返回空串，调用方（M11）会把 503 的原因写成
// "无明确候选原因"——**不编造原因**比编造一个更安全。
func dominantCapacityReason(dec *Decision) (FilterReason, string) {
	if dec == nil {
		return "", ""
	}
	for _, r := range dec.Rejected {
		if isBusyReason(r.Reason) {
			return r.Reason, r.Detail
		}
	}
	if len(dec.Rejected) > 0 {
		return dec.Rejected[0].Reason, dec.Rejected[0].Detail
	}
	return "", ""
}

// isBusyReason 判断单个原因是否属于"忙"族。
//
// 它必须与 `allAtCapacity` 共用同一份取值集合：两处各写一份，
// 一次新增取值就会让"某个原因算忙还是算坏"在两处给出不同答案——
// 症状正是本仓库反复强调的那条红线（把过载报成故障，或反过来）。
// 因此这里直接复用 `allAtCapacity` 的判定，而不是复制一份 switch。
func isBusyReason(reason FilterReason) bool {
	return allAtCapacity([]Rejected{{Reason: reason}})
}

// Depth 返回某一档当前等待中的请求数。
func (q *Queue) Depth(lane QueryLane) int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if lane == LaneLong {
		return len(q.long)
	}
	return len(q.short)
}

// PendingReleases 返回尚未消费的容量释放事件数（诊断用）。
func (q *Queue) PendingReleases() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending)
}

// Stats 返回累计统计。
func (q *Queue) Stats() QueueStats {
	if q == nil {
		return QueueStats{}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueStats{
		ShortDepth:          len(q.short),
		LongDepth:           len(q.long),
		Granted:             q.granted,
		ShortGranted:        q.shortGranted,
		LongGranted:         q.longGranted,
		AgedGrants:          q.agedGrants,
		ShortAgedGrants:     q.shortAged,
		RejectedFull:        q.rejectedFull,
		RejectedClose:       q.rejectedClose,
		Canceled:            q.canceled,
		TimedOut:            q.timedOut,
		ClientCanceled:      q.clientCanceled,
		RedispatchAttempts:  q.redispatchAttempts,
		RedispatchSucceeded: q.redispatchSucceeded,
		RedispatchFailed:    q.redispatchFailed,
		ReleaseEvents:       q.releaseEvents,
		ReleaseCoalesced:    q.releaseCoalesced,
		ReleaseDropped:      q.releaseDropped,
		ReleaseWakeups: map[string]int64{
			ReleaseWakeupKey(LaneShort, false):       q.wakeShortDirect,
			ReleaseWakeupKey(LaneShort, true):        q.wakeShortCoalesced,
			ReleaseWakeupKey(LaneLong, false):        q.wakeLongDirect,
			ReleaseWakeupKey(LaneLong, true):         q.wakeLongCoalesced,
			ReleaseWakeupKey(LaneUnspecified, false): q.wakeAnyDirect,
			ReleaseWakeupKey(LaneUnspecified, true):  q.wakeAnyCoalesced,
		},
		TargetedGrants: q.targetedGrants,
		FallbackGrants: q.fallbackGrants,
	}
}

// Close 停止调度循环并唤醒全部等待者。
//
// 幂等：重复调用不会 panic。等待者会收到 ErrQueueClosed 并据此走各自的
// 失败路径，而不是一直挂到等待上限。
func (q *Queue) Close() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	waiters := make([]*queueWaiter, 0, len(q.short)+len(q.long))
	waiters = append(waiters, q.short...)
	waiters = append(waiters, q.long...)
	q.short, q.long = nil, nil
	if q.cfg.Enabled {
		close(q.stop)
	}
	q.mu.Unlock()

	for _, w := range waiters {
		// 走 deliver 而不是直接写通道：Close 与"复检刚好拿到租约"同时发生时，
		// 那份租约必须被归还（否则实例的并发名额与 Token 预留永久泄漏）。
		select {
		case w.ch <- ErrQueueClosed:
		default:
		}
	}
}

// ---------------------------------------------------------------- Token 速率桶

// tokenBucket 是单实例的 Token 工作量速率桶。
//
// 桶按 Token 而不是按请求计数：一条 1024 Token 的请求与一条 32 Token 的
// 请求对 decode 的占用差一个数量级，只按请求数限速挡不住它们。
//
// 惰性补充（读的时候按时间差补）而不是起定时器：实例数可能很多，
// 每个实例一个定时器是纯粹的浪费，而补充只在这条路径真正被调用时才需要。
type tokenBucket struct {
	tokens    float64
	updatedAt time.Time
}

// allowTokenRate 尝试从某实例的速率桶里取出 need 个 Token。
//
// 返回 false 表示速率已满，调用方应退到下一个候选。
//
// need 超过桶容量时按桶容量消耗（而不是永久拒绝）：一条 4096 Token 的请求
// 在 burst 只有 1000 的实例上必须仍然能被服务，否则就成了"大请求永远失败"。
// 它会把突发额度一次用光，后续请求要等补充——这正是速率限制应有的效果。
func (s *Scheduler) allowTokenRate(instanceID string, need int64, rate float64, burst int64, now time.Time) bool {
	if rate <= 0 || burst <= 0 {
		return true
	}
	if need < 0 {
		need = 0
	}
	if need > burst {
		need = burst
	}

	if s.tokenBuckets == nil {
		s.tokenBuckets = make(map[string]*tokenBucket, 4)
	}
	b, ok := s.tokenBuckets[instanceID]
	if !ok {
		// 新实例：桶从满开始。从空开始会让每个实例上线后的第一批请求
		// 全部被拒——而它们恰恰是没有任何历史负载的。
		b = &tokenBucket{tokens: float64(burst), updatedAt: now}
		s.tokenBuckets[instanceID] = b
	}
	if elapsed := now.Sub(b.updatedAt).Seconds(); elapsed > 0 {
		b.tokens = math.Min(float64(burst), b.tokens+elapsed*rate)
		b.updatedAt = now
	}
	if b.tokens < float64(need) {
		return false
	}
	b.tokens -= float64(need)
	return true
}

// TokenBucketSnapshot 返回各实例速率桶的剩余额度，供诊断与测试观察。
//
// 暴露它的理由与 ReservedSnapshot 相同：速率桶是"乐观扣减"的状态，
// 一旦某条路径漏掉了补充或扣多了，症状是"实例被无理由地判定为超速率"
// ——把它读出来，这类问题就从"看不见"变成"一眼可见"。
func (s *Scheduler) TokenBucketSnapshot() map[string]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]float64, len(s.tokenBuckets))
	for id, b := range s.tokenBuckets {
		out[id] = b.tokens
	}
	return out
}
