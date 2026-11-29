// 模块边界声明
// 职责 熔断状态、探测与健康转移。
// 接口文档 docs/interfaces/registry.md

package registry

import (
	"time"
)

// BreakerState 是熔断器状态。
type BreakerState int

// 熔断器状态定义。
const (
	// BreakerClosed 正常放行，只统计失败。
	BreakerClosed BreakerState = iota
	// BreakerOpen 直接拒绝，不再打到后端。
	BreakerOpen
	// BreakerHalfOpen 只放少量探测请求，用于判断是否恢复。
	BreakerHalfOpen
)

// String 返回状态的可读名称，用于日志与指标。
func (s BreakerState) String() string {
	switch s {
	case BreakerOpen:
		return "open"
	case BreakerHalfOpen:
		return "half_open"
	default:
		return "closed"
	}
}

// ---- 健康与熔断 ----

// BreakerConfig 是熔断器的阈值配置。
type BreakerConfig struct {
	ProbeTTFTLimit time.Duration // Optional absolute cap for real half-open inference.
	// FailureThreshold 是连续失败多少次后打开熔断。
	FailureThreshold int
	// SuccessThreshold 是半开状态下连续成功多少次后完全关闭熔断。
	SuccessThreshold int
	// Cooldown 是熔断打开后保持多久才允许进入半开探测。
	Cooldown time.Duration
	Outlier  OutlierConfig
}

// DefaultBreakerConfig 返回一组保守的默认阈值。
//
// 取值理由：参与竞评的环境里单次推理失败往往意味着节点真的有问题，
// 因此 3 次连续失败即熔断；冷却 10 秒既不会让故障节点长期占用候选集，
// 也不会因为一次网络抖动就长时间摘除一个健康节点。
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		FailureThreshold: 3,
		SuccessThreshold: 2,
		Cooldown:         10 * time.Second,
	}
}

// MarkProbeSuccess 记录一次主动探测成功。
func (in *Instance) MarkProbeSuccess(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()
	defer in.publishRoutingLocked()

	in.lastProbeErr = ""
	in.consecutiveFailures = 0
	if in.breaker == BreakerHalfOpen && !in.probeOnly {
		in.consecutiveSuccesses++
		if in.consecutiveSuccesses >= cfg.SuccessThreshold {
			in.setServingStateLocked(servingState{healthy: true, breaker: BreakerClosed}, "probe_success", false)
			in.consecutiveSuccesses = 0
			in.breakerOpens = 0
			return
		}
	} else if in.breaker == BreakerClosed {
		in.consecutiveSuccesses = 0
	}
	in.setServingStateLocked(servingState{true, in.breaker, in.probeOnly}, "probe_success", false)
}

// MarkProbeFailure 记录一次主动探测失败。
func (in *Instance) MarkProbeFailure(cfg BreakerConfig, reason string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	defer in.publishRoutingLocked()

	in.lastProbeErr = reason
	in.consecutiveFailures++
	in.consecutiveSuccesses = 0

	if in.breaker == BreakerHalfOpen && in.probeOnly ||
		in.breaker != BreakerOpen && in.consecutiveFailures >= cfg.FailureThreshold {
		in.openBreakerLocked(cfg, time.Now(), "probe_failure", false, nil)
	} else {
		in.setServingStateLocked(servingState{false, in.breaker, in.probeOnly}, "probe_failure", false)
	}
}

// MarkRequestFailure 记录一次业务请求失败（被动熔断依据）。
//
// 与探测失败的区别：业务失败率上升比探测失败更早、更真实地反映问题，
// 但单次业务失败可能只是某个超大请求超时，因此这里用更高的阈值。
func (in *Instance) MarkRequestFailure(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.breaker == BreakerHalfOpen && in.probeOnly {
		return // Only the current inference trial can vote here.
	}
	in.consecutiveFailures++
	in.consecutiveSuccesses = 0
	if cfg.Outlier.WindowSeconds <= 0 && in.breaker != BreakerOpen && in.consecutiveFailures >= cfg.FailureThreshold {
		in.openBreakerLocked(cfg, time.Now(), "consecutive_failures", in.healthy, nil)
	}
}

// MarkRequestSuccess 记录一次业务请求成功。
func (in *Instance) MarkRequestSuccess(cfg BreakerConfig) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.consecutiveFailures = 0
	switch in.breaker {
	case BreakerHalfOpen:
		if in.probeOnly {
			return
		}
		in.consecutiveSuccesses++
		if in.consecutiveSuccesses >= cfg.SuccessThreshold {
			in.setServingStateLocked(servingState{healthy: true, breaker: BreakerClosed}, "inference_success", false)
			in.consecutiveSuccesses = 0
			in.breakerOpens = 0
		}
	case BreakerOpen:
		// 已打开状态下不放行请求，不会走到这里。
	default:
		in.setServingStateLocked(servingState{true, in.breaker, in.probeOnly}, "inference_success", false)
	}
}

// TryHalfOpen 在冷却期结束后把熔断器推进到半开状态。
// 返回 true 表示本次调用成功切换到半开（调用方应放行少量探测请求）。
func (in *Instance) TryHalfOpen(cfg BreakerConfig) bool {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.breaker != BreakerOpen {
		return false
	}
	if time.Since(in.openedAt) < in.breakerCooldown(cfg) {
		return false
	}
	in.setServingStateLocked(servingState{in.healthy, BreakerHalfOpen, cfg.Outlier.WindowSeconds > 0}, "cooldown_elapsed", false)
	in.consecutiveSuccesses = 0
	return true
}

// ForceOpen 手动摘除实例，供管理接口与故障演练使用。
func (in *Instance) ForceOpen() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.lastProbeErr = "被管理接口手动摘除"
	in.setServingStateLocked(servingState{breaker: BreakerOpen, probeOnly: in.probeOnly}, "manual_open", false)
	in.openedAt = time.Now()
	in.invalidateInferenceProbeLocked()
	in.publishRoutingLocked()
}

// ForceHealthy 手动恢复实例。
func (in *Instance) ForceHealthy() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.lastProbeErr = ""
	defer in.publishRoutingLocked()
	in.setServingStateLocked(servingState{healthy: true, breaker: BreakerClosed}, "manual_recovery", false)
	in.breakerOpens = 0
	in.inferenceProbe = nil
	in.outlierTTFTLimit = 0
	in.outlier = nil
	clear(in.outlierSlowVotes[:])
	in.consecutiveFailures = 0
	in.consecutiveSuccesses = 0
	in.lastProbeErr = ""
}
