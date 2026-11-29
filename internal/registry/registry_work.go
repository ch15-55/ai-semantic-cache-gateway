// 模块边界声明
// 职责 请求在途和解码工作量记账。
// 接口文档 docs/interfaces/registry.md

package registry

import (
	"time"
)

// ---- 请求生命周期回调 ----

// OnRequestStart 在请求发往实例前调用，增加在途计数。
func (in *Instance) OnRequestStart() {
	in.mu.Lock()
	in.signals.Concurrency++
	in.totalRequests++
	in.publishWorkLocked()
	in.mu.Unlock()
}

// OnRequestEnd 在请求结束后调用，减少在途计数并更新 EWMA。
//
// ttftMS 为 0 表示"本次没有有效的延迟样本"（例如失败请求），
// 此时只更新错误率与在途计数，**不更新延迟 EWMA**。
//
// 为什么必须区分：失败请求的耗时反映的是"等了多久才放弃"，
// 不是实例的服务速度。把超时请求的 20 秒耗时喂进 EWMA，
// 会让该实例的延迟估值长期失真，进而被调度器持续排除、
// 被熔断反复摘除，形成自我维持的降级。
//
// 这里同时承担"被动健康判定"的职责：即使主动探测还没发现问题，
// 连续的错误响应也应当让节点降级——真实故障往往先体现在错误率上。
func (in *Instance) OnRequestEnd(alpha float64, ttftMS float64, failed bool) {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.signals.Concurrency > 0 {
		in.signals.Concurrency--
	}

	if failed {
		in.totalFailures++
	}

	// 关键规则：**失败请求永不贡献延迟样本**，无论调用方传了什么耗时。
	//
	// 把这条规则放在函数内部强制、而不是依赖调用方记得传 0：
	// 调用方很容易顺手把"实际耗时"传进来（那看起来是很自然的做法），
	// 而一次超时请求的耗时（实测见过 20 秒）会立刻把 EWMA 推到荒谬的水平，
	// 进而让该实例被调度器长期排除、被熔断反复摘除，形成自我维持的降级。
	//
	// 这类"调用方一不小心就触发"的陷阱应当由被调用方封死。
	hasLatencySample := ttftMS > 0 && !failed

	// EWMA 更新：样本数从 0 开始时，第一个样本直接作为初值，
	// 避免因为初值为 0 需要很久才能收敛到真实水平。
	if in.signals.EWMASamples == 0 {
		if hasLatencySample {
			in.signals.EWMATTFTMS = ttftMS
			in.signals.EWMASamples = 1
			in.signals.LastSampleAt = time.Now()
		}
		if failed {
			in.signals.EWMAErrorRate = 1
		} else {
			in.signals.EWMAErrorRate = 0
		}
	} else {
		if hasLatencySample {
			in.signals.EWMATTFTMS = alpha*ttftMS + (1-alpha)*in.signals.EWMATTFTMS
			in.signals.EWMASamples++
			in.signals.LastSampleAt = time.Now()
		}
		var errSample float64
		if failed {
			errSample = 1
		}
		in.signals.EWMAErrorRate = alpha*errSample + (1-alpha)*in.signals.EWMAErrorRate
	}

	in.signals.UpdatedAt = time.Now()
	in.publishRoutingLocked()
	in.publishWorkLocked()
}

// OnRequestDecode 记录一次成功请求在 **decode 阶段**的观测：TPOT 与输出长度。
//
// 调用时机：请求正常结束之后，由 M11 用网关侧已经算好的值调用。
// **失败请求与客户端取消的请求不得调用**——与 OnRequestEnd 的规则同源：
// 失败请求的耗时反映"等了多久才放弃"，不是实例的解码速度。
//
// 两个入参都是"这一次观测到的原始值"，传 0 表示本次没有对应样本：
//
//	tpotMS > 0            本次有有效的 TPOT 样本（毫秒/输出 Token）
//	completionTokens > 0  本次有有效的输出长度样本（Token 数）
//
// # tpotMS 的口径（必须是纯 decode，不含网关排队）
//
// 入库的口径是**纯 decode TPOT**——M11 的 `DecodeObservation.TPOTPureMS`
// （冻结 §1 的唯一构造点），也就是访问日志 `tpot_pure_ms` 与 M2
// `decode_tpot_seconds` / `decode_tpot_p95|p99` 用的同一个数。理由：`EWMATPOTMS` 是调度器预测 decode 耗时的输入，而网关
// 排队已经由预测里的"预计排队时间"那一项单独承担；把排队再混进 TPOT 等于
// 把同一段时间计两次，并且让"预测 vs 实测"的比对失去意义。
// **含网关排队的那个数仍然存在**：访问日志 `tpot_ms` 与 M2 的 `tpot_seconds`
// 一字未改（已发布口径），只是不再喂进本函数。
//
// 拿不到纯 decode 时（排队时长 ≥ 生成阶段），调用方传 `tpotMS = 0`：
// 本次**不产生 TPOT 样本**，但输出长度样本照记。不得用含排队的值顶替——
// 那会让两个口径在本函数里悄然合流。
//
// 为什么 TPOT 走请求路径，而不是只依赖后端 /metrics：
//
//  1. **可得性**。后端 TPOT 指标只在部分引擎上存在（vLLM 有
//     time_per_output_token 直方图，llama.cpp 只有累计计数，Mock 没有）。
//     而"长输出请求优先发给 TPOT 低的实例"这条策略必须在所有后端上都能
//     工作——否则它在 Mock 与 llama.cpp 上完全失效，等于没做。
//  2. **不重复劳动、不产生第二套口径**。网关本来就在请求结束时算出了
//     TPOT（用于 M2 的 tpot_seconds 直方图），再解析一遍同一物理量的
//     后端指标只会让两条来源悄悄漂移。
//
// 平滑口径与 EWMASamples 的 TTFT **逐一对应**：同一 alpha、首个样本直接
// 作为初值、样本数为 0 时上层不得把值当成 0 使用。
func (in *Instance) OnRequestDecode(alpha float64, tpotMS float64, completionTokens int) {
	in.mu.Lock()
	defer in.mu.Unlock()
	defer in.publishRoutingLocked()

	// alpha 非法时与 OnRequestEnd / Registry.New 保持同一个兜底值，
	// 避免同一份数据在两条路径上被不同的平滑强度处理。
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}
	s := &in.signals

	// --- TPOT EWMA ---
	if tpotMS > 0 {
		if s.EWMATPOTSamples == 0 {
			// 第一个样本直接作为初值：从 0 开始做 EWMA 需要很多轮才能
			// 收敛到真实量级，而在这期间该实例会被误判为"TPOT 极低"。
			s.EWMATPOTMS = tpotMS
		} else {
			s.EWMATPOTMS = alpha*tpotMS + (1-alpha)*s.EWMATPOTMS
		}
		s.EWMATPOTSamples++
		s.LastDecodeSampleAt = time.Now()
	}

	// --- 长请求占比 EWMA ---
	if completionTokens > 0 {
		threshold := in.longOutputTokens
		if threshold <= 0 {
			threshold = DefaultLongOutputTokens
		}
		var sample float64
		if completionTokens >= threshold {
			sample = 1
		}
		if s.LongRequestSamples == 0 {
			s.LongRequestRatio = sample
		} else {
			s.LongRequestRatio = alpha*sample + (1-alpha)*s.LongRequestRatio
		}
		s.LongRequestSamples++
	}

	s.UpdatedAt = time.Now()
}

// ResetForTest 复位实例的全部运行状态：在途计数、EWMA、熔断、统计。//
// 为什么需要它：
//
//  1. **对照实验要求每轮从同一状态开始**。若上一轮把某个实例的 EWMA
//     推高或触发过熔断，下一轮的测量就不是从同一基线出发，两轮不可比。
//     实测中出现过连续多轮测量时第 2/3 轮崩溃的情况。
//
//  2. **在途计数一旦泄漏就无法自愈**。`OnRequestStart` 与 `OnRequestEnd`
//     必须严格配对；若某个异常路径漏掉了 OnRequestEnd，计数会永久偏高，
//     进而让公平份额门控认为该实例"已超额"，把它长期排除在候选之外——
//     表现为所有流量都涌向另一个实例。
//
// 它是运维与实验工具，不是正常请求路径的一部分。
func (in *Instance) ResetForTest() {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.signals = Signals{UpdatedAt: time.Now()}
	in.lastProbeErr = ""
	in.setServingStateLocked(servingState{healthy: true, breaker: BreakerClosed}, "reset", false)
	in.consecutiveFailures = 0
	in.consecutiveSuccesses = 0
	in.openedAt = time.Time{}
	in.breakerOpens = 0
	in.probeOnly = false
	in.inferenceProbe = nil
	in.outlierTTFTLimit = 0
	in.outlier = nil
	clear(in.outlierSlowVotes[:])
	in.lastProbeErr = ""
	in.totalRequests = 0
	in.totalFailures = 0
	in.healthyEjections = 0
	in.publishRoutingLocked()
	in.publishWorkLocked()
}

// InFlightLeakCheck 返回当前在途计数，供自检接口判断是否发生泄漏。
//
// 正常情况下，一个长时间没有新请求的实例，其在途计数应当回到 0。
// 若长时间保持非 0，说明有 OnRequestEnd 没有被调用。
func (in *Instance) InFlightLeakCheck() int64 {
	return in.InFlight()
}

// InFlight 返回**实时**的在途请求数。
//
// 与 Snapshot().Signals.Concurrency 的区别：后者是快照值，可能已经过期。
// 准入控制（并发上限判断）必须用实时值——一批并发决策若都基于同一份
// 过期快照，会一起选中同一个实例，把该实例瞬间压到上限之上。
func (in *Instance) InFlight() int64 {
	return in.LiveWorkSnapshot().Concurrency
}

// SetLastSampleAtForTest 仅供测试使用：手动设置最后采样时间，
// 用于构造"信号陈旧"这一在真实场景中需要等待数十秒才能出现的状态。
func (in *Instance) SetLastSampleAtForTest(at time.Time) {
	in.mu.Lock()
	in.signals.LastSampleAt = at
	in.publishRoutingLocked()
	in.mu.Unlock()
}

// SetLastDecodeSampleAtForTest 仅供测试使用：手动设置最后 **decode 样本** 时刻。
//
// 与 SetLastSampleAtForTest 分开的理由与字段本身一致：TTFT 与 TPOT 的
// 新鲜度必须能独立构造，否则"非流式流量刷新了 LastSampleAt、
// 使陈旧 TPOT 看起来新鲜"这条缺陷就无法在测试里复现。
func (in *Instance) SetLastDecodeSampleAtForTest(at time.Time) {
	in.mu.Lock()
	in.signals.LastDecodeSampleAt = at
	in.publishRoutingLocked()
	in.mu.Unlock()
}

// OnRequestEndCanceled 记录一次"客户端主动取消"的请求结束。
//
// 这类请求既不是成功也不是失败，因此它**只释放在途计数**，
// 不碰延迟 EWMA、不碰错误率 EWMA、也不给熔断器投票。
//
// 为什么不能算失败（这是实测暴露出来的真实缺陷）：
//
//	上游请求的 context 直接派生自 HTTP 请求的 context，
//	客户端一旦断开，正在等待响应的上游调用就会以 context canceled
//	失败返回。若把它记成后端失败，那么**每按一次停止按钮、
//	每关一个页面、每压测一轮收尾**，都会给后端投一票失败。
//	熔断阈值是连续 3 次失败——也就是说连按三次停止就能把一个
//	完全健康的后端摘除 10 秒。
//
// 实测证据（23 req/s 开环压测，两个参数完全一致的后端）：
//
//	第 3 秒 mock-b 的熔断被打开，此后 11 秒它收到 0 个请求，
//	全部流量压向 mock-a；P99 从 450ms 恶化到 925ms，
//	累计分布 70/30，且下一次收尾轮到另一个实例，倾斜方向来回翻转。
//	日志里对应的是成片的
//	`error="请求上游失败: Post ...: context canceled" status=502`。
//
// 为什么也不能算成功：后端可能正处于故障中（客户端等不到响应才主动
// 断开）。把取消记成成功，会让半开状态下的熔断器被一串"取消"关闭，
// 掩盖真实故障。因此这里保持严格中立。
func (in *Instance) OnRequestEndCanceled() {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.signals.Concurrency > 0 {
		in.signals.Concurrency--
		in.publishWorkLocked()
	}
}
