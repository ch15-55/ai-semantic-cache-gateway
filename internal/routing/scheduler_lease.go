// 模块边界声明
// 职责 预留租约及提交取消。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"sync"
	"time"

	"maas-smart-gateway/internal/registry"
)

// Lease 是一次调度决策的准入租约。
//
// 它修复的是一个"双计数"缺陷。原实现的生命周期是：
//
//	Pick          → reserve(id)          预留 +1
//	OnRequestStart→ Concurrency +1       真实在途 +1
//	请求结束       → defer Release(id)    预留 -1
//
// 于是**整个请求期间**该实例的 effectiveInflight = 真实在途 + 预留 = 2。
// 在并发上限为 4 的实例上，只要 2 个请求在飞，硬过滤与评分就会认为它已经满了——
// 把一个半空的实例判成满载，把流量赶向其它实例，甚至在全部实例都"看起来满"
// 时返回 503。并发越高，这个偏差越大（上限 N 的实例实际只能容纳 N/2）。
//
// 正确的生命周期是让预留的使命在**真实在途生效那一刻**就结束：
//
//	view, dec, lease, err := Pick(...)
//	defer lease.Cancel()    // 任何提前返回都自动释放预留
//	inst.OnRequestStart()   // 真实在途 +1
//	lease.Commit()          // 预留移交：此后该请求只被计一次
//
// Commit 与 Cancel 都幂等，且都只释放一次预留；
// 先 Commit 后 Cancel（defer 的常规顺序）不会重复扣减。
//
// 租约同时持有**并发名额**与**Token 工作量**两份预留，两者一起释放。
// 第二份是本次新增的：它让"防止并发请求同时看到实例空闲后一起涌入"
// 这条保证从"请求数"扩展到"Token 工作量"。
type Lease struct {
	s          *Scheduler
	instanceID string
	// requiredTokens 是本次决策预占的 Token 工作量。
	// 它与 Decision.RequiredTokens 是同一个数，M11 在移交时会用同一个值
	// 调 inst.BeginWork，因此两份计数能无缝接续。
	requiredTokens int64
	// lane 是本次请求所属的等待队列档位（第 6 步新增）。
	//
	// 它存在的唯一目的是让**容量释放事件**能精准唤醒对应档位的等待者：
	// 释放发生在 Commit / Cancel 上，而那两个方法本身不知道请求是长是短。
	// 由构造方（Pick）把档位带进来，事件才不需要在释放点重新推断——
	// 那种推断必然要读决策或不完整的配置，两处各推一遍迟早分叉。
	lane QueryLane
	// longInput marks a lease that holds one long-input reservation.
	longInput bool
	// poolHeld marks a lease that occupies its instance's owning-pool
	// reserved capacity. Released together with the long-input hold.
	poolHeld              bool
	probe                 *registry.InferenceProbe
	prefixWarmup          *prefixWarmup
	distributed           *distributedAdmissionLease
	sloHeadroom           *sloHeadroom
	sloGoldBudget         time.Duration
	sloGoldWorkConserving bool
	sloReleased           sync.Once

	mu        sync.Mutex
	done      bool
	committed bool
}

// newLease 构造一个已持有预留的租约。
func (s *Scheduler) newLease(instanceID string, requiredTokens int64) *Lease {
	return &Lease{s: s, instanceID: instanceID, requiredTokens: requiredTokens, lane: LaneUnspecified}
}

// newLeaseForClass 构造租约并带上请求的档位（供容量释放事件定向唤醒）。
func (s *Scheduler) newLeaseForClass(instanceID string, requiredTokens int64, class OutputClass) *Lease {
	return &Lease{
		s:              s,
		instanceID:     instanceID,
		requiredTokens: requiredTokens,
		lane:           LaneOf(class),
	}
}

// RequiredTokens 返回本租约预占的 Token 工作量。
//
// 存在的理由：M11 需要用它作为 `inst.BeginWork` 的入参。
// 让调用方从租约里取而不是自己重算，是"预占与登记用同一个数"的实现保证。
func (l *Lease) RequiredTokens() int64 {
	if l == nil {
		return 0
	}
	return l.requiredTokens
}

// InstanceID 返回租约对应的实例。
func (l *Lease) InstanceID() string {
	if l == nil {
		return ""
	}
	return l.instanceID
}

// InferenceProbe returns the trial the caller settles after Commit.
func (l *Lease) InferenceProbe() *registry.InferenceProbe {
	if l == nil {
		return nil
	}
	return l.probe
}

// Commit 把预留移交给真实在途计数。
//
// 调用时机：必须在 inst.OnRequestStart() **之后**。
// 提前调用会让"决策 → 计数"的环路出现一个空窗：预留已释放而真实计数还没加上，
// 同批次的其它决策就会重复选中同一个实例——那正是预留要解决的问题。
func (l *Lease) Commit() {
	if l == nil || l.s == nil {
		return
	}
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return
	}
	l.done, l.committed = true, true
	longInput := l.longInput
	poolHeld := l.poolHeld
	l.mu.Unlock()
	if longInput {
		l.s.releaseLongInput(l.instanceID)
	}
	if poolHeld {
		l.s.releasePoolHold(l.instanceID)
	}
	l.s.releaseReservation(l.instanceID, l.requiredTokens, l.lane)
}

// Cancel 释放预留而不提交。
//
// 用于所有"选点之后、发出请求之前"的提前返回路径（选点失败、请求体改写失败等）。
// 已发放的名额由 Commit 或 Cancel 归还。
func (l *Lease) Cancel() {
	if l == nil || l.s == nil {
		return
	}
	if l.prefixWarmup != nil {
		l.prefixWarmup.finished.Store(true)
	}
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return
	}
	l.done = true
	longInput := l.longInput
	poolHeld := l.poolHeld
	l.mu.Unlock()
	l.probe.Cancel()
	l.releaseSLOHeadroom(false)
	l.distributed.release()
	if longInput {
		l.s.releaseLongInput(l.instanceID)
	}
	if poolHeld {
		l.s.releasePoolHold(l.instanceID)
	}
	l.s.releaseReservation(l.instanceID, l.requiredTokens, l.lane)
}

// Committed 报告租约是否已提交，供测试与诊断使用。
func (l *Lease) Committed() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.committed
}
