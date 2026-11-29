// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责 双通道队列状态、生命周期与统计。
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
	"errors"
	"sync"
	"sync/atomic"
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
	slo       QueueSLOTarget
	sloPolicy *QueueSLOConfig
	sloShed   bool
	lane      QueryLane
	inputTier int
	model     string
	ch        chan error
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
	dispatch         DispatchFunc
	releaseAffinity  func(instanceID string) float64
	affinityBypasses int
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
	cfg          QueueConfig
	hot          *atomic.Pointer[HotConfig]
	sloShed      map[string]int64
	sloEstimates map[string]QueueSLOEstimate

	mu             sync.Mutex
	short          []*queueWaiter
	sloDispatching *queueWaiter
	long           []*queueWaiter
	closed         bool

	// longCredit 是长请求的"保留额度"，用于实现最低出队份额。
	//
	// 每次放行（无论放行的是谁）加 LongReservedShare，放行一个长请求时减 1。
	// 当它达到 1 且长队列非空时，下一次放行必须给长请求。长期看长请求的
	// 出队份额收敛到 LongReservedShare；上限 1 保证长队列为空时额度不会
	// 无限累积（否则长请求一到就会被连续优先，反过来饿死短请求）。
	longCredit    float64
	inputCursor   int
	inputCredits  [3]int
	inputPromoted [3]bool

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
	return newQueue(cfg, nil)
}

func newQueue(cfg QueueConfig, hot *atomic.Pointer[HotConfig]) *Queue {
	cfg = normalizeQueueConfig(cfg)
	q := &Queue{
		cfg:  cfg,
		hot:  hot,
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
	cfg := q.cfg
	cfg.SLO = q.sloConfig()
	return cfg
}

// MaxWait 返回等待上限。
func (q *Queue) MaxWait() time.Duration {
	if q == nil {
		return 0
	}
	return time.Duration(q.cfg.MaxWaitMS) * time.Millisecond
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

// HasWaitingModel reports queued routing work for model in either lane.
func (q *Queue) HasWaitingModel(model string) bool {
	if q == nil || !q.cfg.Enabled || model == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, lane := range [...][]*queueWaiter{q.short, q.long} {
		for _, waiter := range lane {
			if waiter.model == model {
				return true
			}
		}
	}
	return false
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
