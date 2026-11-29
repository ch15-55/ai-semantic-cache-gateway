// 模块边界声明
// 职责 调度读取的在途、预留与派发份额快照。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"maas-smart-gateway/internal/registry"
)

const dispatchDecay = 0.995

// dispatchShare 返回某实例在近期派发中的占比。
//
// 为什么不能只用瞬时并发做公平判断：
//
//	公平份额门控原本读 `Signals.Concurrency`（当前在途数），
//	但并发数波动极大——实测 23 req/s 下两个实例的在途数是 8 与 2，
//	占比 80%/20%。按"超过 2 倍公平份额才取消亲和"的规则，
//	80% 离 200% 的门槛还差得远，**门控完全不生效**。
//	结果是亲和形成自增强闭环：某一侧占先后持续占据约 80% 流量。
//
//	派发计数是累积量，比瞬时并发稳定一个数量级，
//	能真实反映"这一侧是不是长期拿走了大部分流量"。
//
// 返回 (占比, 是否可用)。样本不足时返回 false，调用方退回用瞬时并发。
func (s *Scheduler) dispatchShare(instanceID string) (float64, bool) {
	return s.dispatch.Load().share(instanceID)
}

// dispatchMinSamples 是派发份额可用的最小有效样本量。
//
// 衰减计数的有效样本量约为 1/(1-dispatchDecay) = 200，
// 取 30 作为下限：低于它说明服务刚启动或长时间空闲，
// 此时占比的分母太小、噪声太大，不如让调用方退回瞬时并发。
//
// 注意阈值不能取得太高：样本是从 0 开始积累的，
// 门槛就是"门控失效期"的长度。30 次派发在 23 req/s 下约 1.3 秒，
// 而若取 200（即一个完整窗口），服务启动后头 8.7 秒门控都不生效，
// 足够亲和把倾斜建立起来。
const dispatchMinSamples = 30.0

// reservedTokensFor 返回某实例已预留但尚未移交的 Token 工作量。
func (s *Scheduler) reservedTokensFor(instanceID string) int64 {
	return s.reservationShard(instanceID).load(instanceID).tokens
}

// overloadStateOf 读取某实例当前的过载状态（**不推进状态机**）。
//
// 与 updateOverloadState 分开的理由：诊断接口（Explain）必须保持只读契约，
// 而"推进状态机"是一次写。让诊断行为改变被诊断的系统，
// 与 M9 里"空 body 不写亲和缓存"要防的是同一类问题。
func (s *Scheduler) overloadStateOf(instanceID string) OverloadState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.overload[instanceID]; ok {
		return rec.state
	}
	return OverloadNormal
}

// reservation 是一个实例的预留记录。
type reservation struct {
	count int
	// tokens 是该实例已预留但尚未移交的 Token 工作量之和。
	//
	// 它与 count 必须一起维护：只预留并发名额时，一批长请求会同时
	// 通过 Token 预算检查（因为它们的排查看的是同一个历史值），
	// 然后一起涌入——这正是"并发请求同时看到实例空闲"在 Token 维度上的形态。
	tokens int64
}

// reservedFor 返回实例当前的预留数。只有租约结算才归还名额，
// 因为超时清除仍可提交的租约会释放同一个名额两次。
func (s *Scheduler) reservedFor(instanceID string) int {
	return s.reservationShard(instanceID).load(instanceID).count
}

// effectiveInflight 返回"真实在途 + 未提交的预留"，作为准入与公平份额判断的输入。
//
// 必须把两者相加，而不是只用真实在途：
// 真实在途滞后于决策，而预留正是为了补上这段滞后。
//
// **读取顺序是关键，不能颠倒。** 必须"先读预留，再读真实在途"：
//
//	提交路径是 OnRequestStart()（真实 +1）→ Commit()（预留 -1），
//	两步之间必然存在一个窗口。若先读真实在途、后读预留，
//	就可能读到"真实 +1 之前"的值与"预留 -1 之后"的值，
//	两者相加为 0 —— 一个正在被占用的名额被完全漏掉，准入就会超卖。
//	反过来（先预留后真实）最坏情况是短暂多算一个（读到了 -1 之前的预留
//	与 +1 之后的真实），方向是**保守**的：宁可少放一个，也不超卖。
//
// 另外这里刻意不使用调用方传入的 InstanceView.Signals.Concurrency：
// 快照是 Pick 开始时取的，几十个并发决策之间它已经过期，
// 用它做准入判断会让同一批请求一起挤进同一个实例——
// 实测中并发峰值冲到上限的 1.5 倍（上限 8 实测峰值 12）。
func (s *Scheduler) effectiveInflight(v registry.InstanceView) int64 {
	return s.effectiveInflightFrom(v, nil)
}

func (s *Scheduler) effectiveInflightFrom(v registry.InstanceView, load *schedLoad) int64 {
	// 1) 先读预留。
	var reserved int64
	if load != nil {
		reserved = int64(load.reserved[v.ID])
	} else {
		reserved = int64(s.reservedFor(v.ID))
	}

	// 2) 再读注册中心里的**实时**在途计数。
	live := v.Signals.Concurrency
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			live = inst.InFlight()
		}
	}
	return live + reserved
}

// schedLoad 是一次 Pick/Explain 开始时的调度读数。
//
// 打分公式不变。变化只在读取次数：原先每个候选都会重新锁 s.mu
// 去读预留、Token 预留、派发份额和门控余量。32 个候选、数千个并发
// Pick 会在这把锁上排成队。这里在决策开始时读一次，本轮候选共用。
// tryReserve 与租约释放仍读实时表，快照不参与准入提交。
type schedLoad struct {
	inferenceProbeEligible bool
	kvHardLimit            float64
	kvCapacityTokens       int64
	maxConc                int64
	concurrencyScale       int64
	minPeerRunning         int64
	peerCount              int
	reserved               map[string]int
	reservedTokens         map[string]int64
	totalReserved          int
	dispatch               *dispatchSnapshot
	margin                 float64
}

// setConcurrencyScale uses one common pre-selection snapshot for all nodes.
// Include uncommitted reservations so a burst remains visible before BeginWork.
// The admission ceiling is a safety limit, not the scale of current demand.
func (load *schedLoad) setConcurrencyScale(views []registry.InstanceView) {
	load.concurrencyScale = 1
	load.peerCount = 0
	for _, v := range views {
		n := v.Signals.Concurrency + int64(load.reserved[v.ID])
		load.concurrencyScale = max(load.concurrencyScale, n)
		if v.Healthy && v.Breaker != registry.BreakerOpen {
			if v.Signals.BackendRunningVal {
				n = max(n, v.Signals.BackendRunning)
			}
			if load.peerCount == 0 || n < load.minPeerRunning {
				load.minPeerRunning = n
			}
			load.peerCount++
		}
	}
}

// dispatchShare 与 Scheduler.dispatchShare 同一口径，只是不再加锁。
func (load *schedLoad) dispatchShare(instanceID string) (float64, bool) {
	if load == nil {
		return 0, false
	}
	return load.dispatch.share(instanceID)
}

// captureSchedLoad snapshots the published shards before reading live work.
func (s *Scheduler) captureSchedLoad() *schedLoad {
	cfg := &s.cfg
	load := &schedLoad{
		kvHardLimit:      cfg.KVHardLimit,
		kvCapacityTokens: cfg.KVCapacityTokens,
		maxConc:          cfg.MaxConcurrencyPerInstance,
		margin:           cfg.CumulativeShareMargin,
		dispatch:         s.dispatch.Load(),
	}
	for i := range s.reservations {
		if shard := s.reservations[i].reservations.Load(); shard != nil {
			for id, r := range *shard {
				if load.reserved == nil {
					load.reserved = make(map[string]int, 4)
					load.reservedTokens = make(map[string]int64, 4)
				}
				load.reserved[id] = r.count
				load.reservedTokens[id] = r.tokens
				load.totalReserved += r.count
			}
		}
	}
	return load
}

// effectiveTokensInflightFrom 与 effectiveTokensInflight 同序：先预留，后实时。
// load 非空时预留来自本次决策的快照，不再为每个候选锁 s.mu。
func (s *Scheduler) effectiveTokensInflightFrom(v registry.InstanceView, load *schedLoad) int64 {
	var reserved int64
	if load != nil {
		reserved = load.reservedTokens[v.ID]
	} else {
		reserved = s.reservedTokensFor(v.ID)
	}
	live := v.Signals.TokensInflight
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			live = inst.TokensInflight()
		}
	}
	return live + reserved
}

// ReservedSnapshot 返回各实例当前的预留数，供诊断接口观测。
//
// 存在的理由：预留是"乐观计数"，任何一条漏掉 Release 的路径都会让它
// 持续偏高，进而让公平份额门控把健康实例误判为超额并长期剔除——
// 表现为"请求在网关内挂起、实例被无理由跳过"。
// 把预留数暴露出来，这类泄漏就从"看不见"变成"一眼可见"。
func (s *Scheduler) ReservedSnapshot() map[string]int {
	out := s.captureSchedLoad().reserved
	if out == nil {
		out = make(map[string]int)
	}
	return out
}

// TotalReserved 返回全部实例的预留总数。
func (s *Scheduler) TotalReserved() int { return s.totalReserved() }

// ResetDispatchForTest 清空派发份额统计、预留计数与过载状态机。
//
// 仅供对照实验与诊断接口使用，不应出现在请求路径上。
//
// 为什么必须能清空：派发份额与过载状态都是**跨请求累积**的状态，
// 对照实验的每一轮若继承上一轮的倾斜历史或过载状态，第二轮的头几秒
// 会基于上一轮的状态做决策，两轮就不再是独立样本。
//
// 清空 reserved 在请求在途时调用是安全的：漏掉的 Release 只会
// 命中不存在的键并直接返回，不会把计数减成负数。
func (s *Scheduler) ResetDispatchForTest() {
	if s == nil {
		return
	}
	for i := range s.reservations {
		s.reservations[i].mu.Lock()
	}
	for i := range s.reservations {
		s.reservations[i].reservations.Store(nil)
	}
	s.reservationTotal.Store(0)
	for i := range s.reservations {
		s.reservations[i].mu.Unlock()
	}
	s.dispatchMu.Lock()
	s.dispatch.Store(nil)
	s.dispatchMu.Unlock()
	s.mu.Lock()
	s.overload = nil
	s.mu.Unlock()
}

// totalReserved 返回全部实例的预留总数。
func (s *Scheduler) totalReserved() int {
	return int(s.reservationTotal.Load())
}
