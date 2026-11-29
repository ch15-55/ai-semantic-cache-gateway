// 模块边界声明
// 职责 按实例限速和令牌桶快照。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"time"
)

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
func (sh *reservationShard) allowTokenRate(instanceID string, need int64, rate float64, burst int64, now time.Time) bool {
	if rate <= 0 || burst <= 0 {
		return true
	}
	if need < 0 {
		need = 0
	}
	if need > burst {
		need = burst
	}

	if sh.tokenBuckets == nil {
		sh.tokenBuckets = make(map[string]*tokenBucket, 1)
	}
	b, ok := sh.tokenBuckets[instanceID]
	if !ok {
		// 新实例：桶从满开始。从空开始会让每个实例上线后的第一批请求
		// 全部被拒——而它们恰恰是没有任何历史负载的。
		b = &tokenBucket{tokens: float64(burst), updatedAt: now}
		sh.tokenBuckets[instanceID] = b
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
	out := make(map[string]float64)
	for i := range s.reservations {
		sh := &s.reservations[i]
		sh.mu.Lock()
		for id, b := range sh.tokenBuckets {
			out[id] = b.tokens
		}
		sh.mu.Unlock()
	}
	return out
}
