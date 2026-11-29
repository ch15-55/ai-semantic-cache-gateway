// 模块边界声明
// 职责 原子并发和 Token 准入、释放及唤醒。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"encoding/json"
	"fmt"
	"time"

	"maas-smart-gateway/internal/registry"
)

// maxConcPerInstance 读取单实例并发上限。
func (s *Scheduler) maxConcPerInstance() int64 {
	if hot := s.hot.Load(); hot != nil {
		return hot.maxConc
	}
	return s.cfg.MaxConcurrencyPerInstance
}

// tokenBudgetFor 返回某档本次生效的 Token 工作量预算。
//
// 两段来源，顺序不能反：过载门的通用预算先给出基线，超长档的专属配额
// 再**覆盖**它（0 表示沿用基线）。未启用分池时 TokenBudgetFor 返回基线
// 原值，因此这一层在 OFF 面是恒等变换。
func tokenBudgetFor(cfg Config, class OutputClass) int64 {
	base := int64(0)
	if cfg.Overload.Enabled {
		base = cfg.Overload.TokenBudgetPerInstance
	}
	return cfg.OutputPools.TokenBudgetFor(class, base)
}

// reserveRequest 是一次原子预留的全部输入。
//
// 打包成结构体而不是继续加位置参数：第 8 项让预留条件从三个（并发 /
// Token 预算 / 速率）变成六个（再加等待队列 / 在途 Token / 解码流），
// 六个同类型的参数按位置传递时，一次笔误就是"用等待队列预算去判解码流"，
// 而它不会报错、只会静默地按错的预算放行。
type reserveRequest struct {
	InstanceID      string
	Capacity        *registry.CapacityAdmission
	CheckBreaker    bool
	AllowProbe      bool
	checkPrefill    bool
	prefillReserved int
	prefillCount    int64
	prefillTokens   int64
	slo             *sloDispatch
	// MaxConc 是单实例请求并发上限（0 = 不限制）。
	MaxConc int64
	// RequiredTokens 是本次要预留的 Token 工作量。
	RequiredTokens int64
	// TokenBudget 是通用 Token 预算（0 = 不限制）。
	TokenBudget int64

	// Admission 是第 8 项的三项准入预算。
	Admission AdmissionBudget
	// Class 是本次请求的输出长度档位。
	//
	// 它只影响解码流槽位那一维（long / xlong 用满上限，short / medium
	// 先让出 `reserved_decode_slots_long` 个）。放在这里而不是让调用方
	// 预先改好预算：预算的"生效值"必须由**同一处**推导，否则硬过滤的
	// 读检查与这里的原子判定会各算一遍，分叉的症状正是
	// "过滤时说它还装得下、预留时又说装不下"。
	Class OutputClass
	// AdmissionOn 表示这次预留是否要判定 Admission。
	//
	// 回退路径（`routing.admission.fallback`）传 false：它的全部意义就是
	// 在预算已满时仍然把请求放出去。用一个显式开关而不是"传一个全 0 的
	// Admission"，是因为全 0 的语义是"不限制"，与"这次不判"在日志里
	// 无法区分。
	AdmissionOn bool

	// PrefixKey 是本次请求的可共享前缀标识（M9 的哈希）。
	//
	// **只用于前缀热点治理的派发计数**（`commitPrefixShare`），不参与
	// 任何准入判定。放在这里而不是让调用方事后单独调一次：派发计数的
	// 记录点必须与 `dispatches` 在**同一处**——两处各记一次就会分叉，
	// 症状是"份额与实际流量对不上"而无法归因。
	//
	// 空串表示"这个请求没有可共享前缀"，此时本层不记任何份额。
	PrefixKey string
}

// reserveOutcome 是一次原子预留的结果。
//
// 它同时承载"成没成"与"为什么没成"，并且把准入门与维度一起带出来：
// 调用方要把它们写进 `Rejected.Gate` / `Rejected.Dimension` 供 M2 分开计量，
// 让调用方从 Detail 字符串里反推门名是"用字符串当接口"，必然漂移。
type reserveOutcome struct {
	OK             bool
	prefillChanged bool
	sloHeld        bool
	Probe          *registry.InferenceProbe
	distributed    *distributedAdmissionLease
	globalRejected bool
	Reason         FilterReason
	Detail         string
	Gate           string
	Dimension      string
}

// reserveFailure 描述一次预留失败，但**不做字符串格式化**。
//
// 拒绝在过载时是常见路径。先取出预算及计数，退出分片锁后再格式化描述。
//
// 把"判到什么"与"怎么描述"分开之后，临界区只写结构体字面量（零分配），
// `Detail` 的**内容逐字不变**（访问日志与既有测试都依赖它）。
type reserveFailure struct {
	prefillChanged bool
	Reason         FilterReason
	Gate           string
	Dimension      string
	Format         string
	Args           []any
}

// outcome 在锁外完成格式化。
func (f *reserveFailure) outcome() reserveOutcome {
	if f == nil {
		return reserveOutcome{OK: true}
	}
	if f.prefillChanged {
		return reserveOutcome{prefillChanged: true}
	}
	return reserveOutcome{
		Reason:    f.Reason,
		Gate:      f.Gate,
		Dimension: f.Dimension,
		Detail:    fmt.Sprintf(f.Format, f.Args...),
	}
}

// tryReserve 原子地尝试为实例预留一个名额与一份 Token 工作量。
//
// 返回 ok=false 时同时给出**剔除原因与说明**，供决策日志与 M2 的
// `backend_rejected_total{reason}` 使用。原因必须由本函数给出而不是由
// 调用方猜测：多种拒绝条件（并发上限 / Token 预算 / Token 速率 /
// 等待队列 / 在途 Token / 解码流）在调用方看来都只是"预留失败"，
// 让调用方去猜必然猜错。
//
// tokenBudget <= 0 表示不做 Token 预算约束（过载门未启用时的行为），
// 此时它退化成原来的纯并发预留。
//
// 持实例账本的分片锁完成准入判定和写入，读侧从已发布的账本取快照。
//
// 读的顺序（先预留、后实时值）见 effectiveInflight 的说明：
// 反过来会出现"漏算一个正在占用的名额"的情况，方向是危险的。
//
// **字符串格式化在临界区之外完成**（见 reserveFailure）：判定在锁内、
// 描述在锁外，Detail 的内容不变。
func (s *Scheduler) tryReserve(req reserveRequest) reserveOutcome {
	return s.tryReserveDispatch(req, "", 0)
}

func (s *Scheduler) tryReserveDispatch(req reserveRequest, model string, limit int64) reserveOutcome {
	instanceID := req.InstanceID
	if instanceID == "" {
		return reserveOutcome{Reason: ReasonModelMissing, Detail: "实例 ID 为空"}
	}
	requiredTokens := req.RequiredTokens
	if requiredTokens < 0 {
		requiredTokens = 0
	}
	var remote *distributedAdmissionLease
	if d := s.distributedAdmission; d != nil && limit > 0 {
		// Both reservations must succeed before dispatch is recorded. Holding
		// Redis briefly before local admission keeps Redis I/O out of the
		// reservation shard and avoids charging local rate limits on rejection.
		var admitted bool
		remote, admitted = d.acquire(model, instanceID, limit)
		if !admitted {
			return reserveOutcome{Reason: ReasonConcurrency, Gate: GateCapacity, Dimension: DimensionInflightRequests,
				Detail: "Redis 分布式准入未放行", globalRejected: true}
		}
	}
	var probe *registry.InferenceProbe
	var out reserveOutcome
	if req.slo == nil {
		out = s.tryReserveLocked(req, requiredTokens, &probe).outcome()
	} else {
		out = req.slo.reserve(s, req, model, requiredTokens, &probe)
	}
	if out.OK {
		out.Probe = probe
		out.distributed = remote
		s.recordDispatch(instanceID)
		s.commitPrefixDispatch(req.PrefixKey, instanceID)
	} else {
		probe.Cancel()
		remote.release()
	}
	return out
}

// tryReserveLocked 是 tryReserve 的临界区部分，返回仍未格式化的失败描述。
func (s *Scheduler) tryReserveLocked(req reserveRequest, requiredTokens int64, probe **registry.InferenceProbe) *reserveFailure {
	instanceID := req.InstanceID
	maxConc := req.MaxConc
	tokenBudget := req.TokenBudget

	sh := s.reservationShard(instanceID)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	var live int64
	var liveTokens int64
	var liveActiveDecode int64
	var livePrefillTokens int64
	var inst *registry.Instance
	r := sh.load(instanceID)
	if s.reg != nil {
		inst = s.reg.Get(instanceID)
		if inst == nil && req.CheckBreaker {
			return &reserveFailure{Reason: ReasonModelMissing, Format: "实例已从注册中心移除"}
		}
		if inst != nil {
			counters := inst.LiveWorkSnapshot()
			live = counters.Concurrency
			// 实时值而不是快照：一批并发决策若都基于同一份过期快照，
			// 会一起通过预算检查，然后一起把工作量灌进去。
			liveTokens = counters.TokensInflight
			// 解码流数同样取实时值：硬过滤读到的是快照，
			// 而一批并发决策会同时读到"槽位还没满"然后一起涌进去。
			liveActiveDecode = counters.ActiveDecode
			livePrefillTokens = counters.PrefillInflightTokens
		}
	}

	if maxConc > 0 && live+int64(r.count) >= maxConc {
		return &reserveFailure{Reason: ReasonConcurrency,
			Format: "原子预留失败：实时在途 %d + 预留 %d 已达上限 %d",
			Args:   []any{live, r.count, maxConc}}
	}
	// Token 预算：连"已经预留出去但还没移交"的部分一起算，
	// 否则同一批并发决策之间互相看不见，预算形同虚设。
	if tokenBudget > 0 && liveTokens+r.tokens+requiredTokens > tokenBudget {
		return &reserveFailure{Reason: ReasonConcurrency,
			Format: "原子预留失败：Token 工作量 %d + 预留 %d + 本次 %d 已超预算 %d",
			Args:   []any{liveTokens, r.tokens, requiredTokens, tokenBudget}}
	}

	// 第 8 项：三项准入预算的**原子**判定。
	//
	// 只在硬过滤里做读检查是不够的（禁止事项 12 的同一条理由）：读检查与
	// 预留之间隔着打分与排序，一批并发决策会同时读到"还没到预算"，
	// 然后一起把工作量灌进去，把预算撑到之上。
	//
	// 与硬过滤的判定顺序一致（queue gate 在前、capacity gate 在后）：
	// 两处给出同一个原因，指标上才不会出现"同一个批次里一半记成 queue、
	// 一半记成 capacity"的分叉。
	//
	// 两个维度的比较口径**刻意不同**，与各自的物理含义对应：
	//
	//	流数 / 等待数    是"个数"，判据是 `当前 >= 上限`（再多一个就超了）
	//	Token 工作量     是"总量"，判据是 `当前 + 本次 > 上限`
	//	                 —— 与既有 tokenBudget 的判据一致，恰好用满是允许的
	if req.AdmissionOn {
		if b := req.Admission; b.MaxInflightRequests > 0 || b.MaxWaitingRequests > 0 ||
			b.MaxInflightTokens > 0 || b.MaxDecodeStreams > 0 || b.MaxConns > 0 {
			waiting := live - liveActiveDecode + int64(r.count)
			if waiting < 0 {
				waiting = 0
			}
			streams := liveActiveDecode + int64(r.count)
			if streams < 0 {
				streams = 0
			}
			// 按实例并发**最先判**：它是"这台还能不能接"最直接的物理约束，
			// 计数口径（在途 + 未提交预留）与硬过滤的读检查完全一致。
			if b.MaxInflightRequests > 0 && live+int64(r.count) >= b.MaxInflightRequests {
				return &reserveFailure{Reason: ReasonConcurrency, Gate: GateCapacity, Dimension: DimensionInflightRequests,
					Format: "原子预留失败：在途 %d + 预留 %d 已达该实例并发上限 %d",
					Args:   []any{live, r.count, b.MaxInflightRequests}}
			}
			if b.MaxConns > 0 && live+int64(r.count) >= b.MaxConns {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionConnections,
					Format: "原子预留失败：在途连接 %d + 预留 %d 已达该实例上限 %d",
					Args:   []any{live, r.count, b.MaxConns}}
			}
			if b.MaxWaitingRequests > 0 && waiting >= b.MaxWaitingRequests {
				return &reserveFailure{Reason: ReasonQueueGate, Gate: GateQueue, Dimension: DimensionWaitingRequests,
					Format: "原子预留失败：等待中请求 %d 已达该实例上限 %d",
					Args:   []any{waiting, b.MaxWaitingRequests}}
			}
			if b.MaxInflightTokens > 0 && liveTokens+r.tokens+requiredTokens > b.MaxInflightTokens {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionInflightTokens,
					Format: "原子预留失败：在途 Token 工作量 %d + 预留 %d + 本次 %d 已超该实例预算 %d",
					Args:   []any{liveTokens, r.tokens, requiredTokens, b.MaxInflightTokens}}
			}
			if limit := effectiveDecodeStreamLimit(b, req.Class); limit > 0 && streams >= limit {
				return &reserveFailure{Reason: ReasonCapacityGate, Gate: GateCapacity, Dimension: DimensionDecodeStreams,
					Format: "原子预留失败：解码流 %d 已达 %s 档生效槽位 %d",
					Args:   []any{streams, req.Class.String(), limit}}
			}
		}
	}
	// A still-pending reservation added since scoring can make the chosen
	// instance lose its prefill advantage. Rescore outside the admission lock.
	if req.checkPrefill && r.count > req.prefillReserved && (live-liveActiveDecode+int64(r.count) > req.prefillCount ||
		livePrefillTokens+r.tokens > req.prefillTokens) {
		return &reserveFailure{prefillChanged: true}
	}

	// 每实例 Token 速率限制（第 6 项方案）。
	//
	// 与上面两项在**同一个原子步骤**里判定，理由完全相同：读检查与预留
	// 之间隔着打分与排序，一批并发决策会同时读到"还有额度"然后一起把
	// 流量灌进去，速率限制随之失效。
	//
	// 整条规则跟随 `routing.queue.enabled`：速率限制是第 6 项背压机制的
	// 一部分，与"网关排队"同属一层。合成一个开关之后，"这轮实验开没开
	// 背压"在配置里一眼可见，且关闭时这一层**一次都不参与**——
	// 这是"关闭时路由行为与改动前逐位一致"的实现保证。
	rate, burst := float64(0), int64(0)
	if cfg := s.cfg.Queue; cfg.Enabled {
		rate = cfg.TokenRatePerInstance
		burst = cfg.TokenBurstPerInstance
	}
	if req.CheckBreaker && inst != nil {
		var allowed bool
		*probe, allowed = inst.AdmitInference(req.AllowProbe)
		if !allowed {
			return &reserveFailure{Reason: ReasonBreakerOpen, Format: "熔断探测不可用"}
		}
	}
	if rate > 0 && burst > 0 && !sh.allowTokenRate(instanceID, requiredTokens, rate, burst, time.Now()) {
		return &reserveFailure{Reason: ReasonTokenRate,
			Format: "Token 速率已达上限（%g Token/s，突发 %d），本次需要 %d Token",
			Args:   []any{rate, burst, requiredTokens}}
	}

	r.count++
	req.Capacity.Admit()
	r.tokens += requiredTokens
	sh.storeLocked(instanceID, r)
	s.reservationTotal.Add(1)
	return nil
}

// reserve 为实例预留一个名额（不检查并发上限）。
//
// 绝大多数调用方应该走 Pick 的原子准入路径（tryReserve）。
// 这个不带上限检查的版本只用于测试与诊断脚本中手工构造"已有预留"的场景。
func (s *Scheduler) reserve(instanceID string) {
	_ = s.tryReserve(reserveRequest{InstanceID: instanceID})
}

// blockedByCapacity reports a viable replica held back by capacity. Other
// replicas being isolated cannot turn that replica's backpressure into a 502.
func blockedByCapacity(rejected []Rejected) bool {
	poolsExcluded := 0
	for _, r := range rejected {
		switch r.Reason {
		case ReasonConcurrency, ReasonOverloaded, ReasonCongested, ReasonXLongQuota, ReasonTokenRate,
			ReasonQueueGate, ReasonCapacityGate, ReasonInputReserved:
			return true
		case ReasonOutputPoolExcluded:
			poolsExcluded++
		}
	}
	return poolsExcluded > 0 && poolsExcluded == len(rejected)
}

func shortInferenceProbeRequest(views []registry.InstanceView, body []byte, inputTokens int, class OutputClass, cfg Config) bool {
	limit := cfg.Queue.InputBuckets[0]
	if limit <= 0 {
		limit = cfg.OutputPools.ShortMaxTokens
	}
	if class != OutputClassShort || inputTokens <= 0 || inputTokens >= limit {
		return false
	}
	for _, v := range views {
		if v.Breaker == registry.BreakerHalfOpen && v.ProbeOnly && !v.ProbeInFlight {
			var req struct {
				Stream bool
			}
			return json.Unmarshal(body, &req) == nil && req.Stream
		}
	}
	return false
}

// hardFilter 判定一个实例是否应被剔除。
//
// requiredTokens 是"输入 + 输出 + 安全余量"，hardRatio 是容量硬上限比例。
func (s *Scheduler) hardFilter(v registry.InstanceView, requiredTokens int, hardRatio float64) (FilterReason, string, bool) {
	return s.hardFilterLoaded(v, requiredTokens, hardRatio, nil)
}

func (s *Scheduler) hardFilterLoaded(v registry.InstanceView, requiredTokens int, hardRatio float64, load *schedLoad) (FilterReason, string, bool) {
	if !v.Healthy {
		return ReasonNotHealthy, v.LastErr, true
	}
	if v.Breaker == registry.BreakerOpen {
		return ReasonBreakerOpen, "熔断冷却中", true
	}
	if v.Breaker == registry.BreakerHalfOpen && v.ProbeOnly &&
		(load == nil || !load.inferenceProbeEligible || v.ProbeInFlight) {
		return ReasonBreakerOpen, "熔断半开探测中", true
	}
	if load != nil && load.kvHardLimit > 0 {
		if pressure, measured := s.effectiveKVPressure(v, load, load.kvCapacityTokens); measured && pressure >= load.kvHardLimit {
			return ReasonCapacityGate, fmt.Sprintf("有效 KV 压力 %.2f 达到 %.2f", pressure, load.kvHardLimit), true
		}
	}

	// 上下文容量：按比例留余量，而不是"刚好放得下就放行"。
	//
	// 旧判定是 requiredTokens > MaxCtx，即允许请求把上下文用到 100%。
	// 边缘状态下 KV cache 没有腾挪空间，后端更容易出现长尾甚至失败；
	// 而且 chat 模板本身也要占 token，实际可用量比 MaxCtx 更小。
	if v.MaxCtx > 0 && requiredTokens > 0 {
		if hardRatio <= 0 {
			hardRatio = 0.90
		}
		ratio := float64(requiredTokens) / float64(v.MaxCtx)
		if ratio > hardRatio {
			return ReasonContextFull,
				fmt.Sprintf("需要 %d tokens 占实例上限 %d 的 %.0f%%（硬上限 %.0f%%）",
					requiredTokens, v.MaxCtx, ratio*100, hardRatio*100), true
		}
	}

	var maxConc int64
	if load != nil {
		maxConc = load.maxConc
	} else {
		maxConc = s.maxConcPerInstance()
	}

	// 用 effectiveInflight（真实在途 + 未提交的预留）而不是裸的在途计数：
	// 决策发生在 OnRequestStart 之前，裸计数看不到"刚被派发出去但还没开始"的请求，
	// 同批次的并发决策会一起涌向同一个实例。
	inflight := s.effectiveInflightFrom(v, load)
	if maxConc > 0 && inflight >= maxConc && load != nil {
		// A captured reservation may already have been committed into live
		// work. Recheck both under the admission lock before rejecting, using
		// the same lock order as tryReserve. Final admission still rechecks.
		live, reserved := s.currentInflight(v)
		inflight = live + reserved
	}
	if maxConc > 0 && inflight >= maxConc {
		return ReasonConcurrency,
			fmt.Sprintf("在途 %d（含未提交预留）已达上限 %d", inflight, maxConc), true
	}
	return "", "", false
}
