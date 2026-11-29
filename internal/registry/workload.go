// --- 模块边界声明 ---
// 模块: M4 实例注册与熔断 (internal/registry/)
// 职责: 持有模型拓扑与实例运行时状态；本文件只负责「实例剩余 Token 工作量」
//       这一组状态的记录：tokens_inflight、活跃解码数、瞬时 TPOT、prefill 样本。
//       它是**纯状态容器**：不做决策、不判定过载、不选实例。
// 允许修改: 本文件、internal/registry/ 下的文件。
// 禁止修改: 判定「该不该选它」属于 M7；本文件只回答「状态是什么」。
// 接口文档: docs/interfaces/registry.md
// 改接口时必须同步: docs/interfaces/registry.md
// ---

package registry

import (
	"sync"
	"time"
)

// 为什么需要「Token 工作量」这一组状态：
//
// 既有的 EWMA TPOT 只在**请求结束**时更新，对 256 Token 的长请求反应太慢——
// 一个实例正在被三条长请求压着时，在 EWMA 上仍然显示着"上一轮的 8ms"。
// 把调度对象从「实例当前分数」升级为「剩余 Token 工作量 + 预计完成时间」，
// 前提是先能在请求进行中看见"还剩多少 Token 要做"。
//
// 本文件提供的状态全部来自**网关请求路径**，不依赖后端 /metrics：
// 后端不暴露任何 decode 指标时（本机 Mock 就是这种情况），这一组信号依然完整。
//
// WorkTicket 的生命周期与 routing.Lease 刻意保持同构——它们解答的是同一类
// 问题（乐观计数必须配对释放），因此必须用同一种方式阅读：
//
//	ticket := inst.BeginWork(expectedTokens)   // Token 工作量 +expected
//	defer ticket.Finish()                      // 任何返回路径都释放（幂等）
//	... 首 Token 到达 ...
//	ticket.StartDecode()                       // 活跃解码数 +1
//	... 每 N 块或每 T 毫秒 ...
//	ticket.Advance(generatedTokens)            // 扣减剩余量 + 更新瞬时 TPOT
//
// 为什么不把「多久更新一次」的节流也放在这里：那是调用方的上报口径
// （routing.progress 配置），M4 只负责"给多少记多少"。

// ---------------------------------------------------------------- TPOT 口径
//
// 本仓库里出现过两种互不相同却同名的「TPOT」：
//
//	① 含网关排队  (总耗时 − TTFT) / (输出 Token 数 − 1)
//	   → 访问日志 tpot_ms、M2 的 tpot_seconds（**已发布口径，刻意保留不动**）
//	② 纯 decode   (生成阶段墙钟 − 网关排队) / (输出 Token 数 − 1)
//	   → 访问日志 tpot_pure_ms、M2 的 decode_tpot_seconds 与 decode_tpot_p95|p99
//
// 两者在高负载下可以差一个量级（网关排队与 decode 时间同阶），因此
// 「调度器的预测值」必须与被报告的那个数同源，否则"预测 vs 实测"的比对
// 没有意义。
//
// # 唯一**构造点**在 M11，本函数只是 M4 侧的**消费/访问器**
//
// 冻结 §1 规定：`decodeMS / max(completionTokens − 1, 1)` 的**唯一构造点**
// 是 M11 流式收尾构造的 `DecodeObservation`（`internal/api/decode_observation.go`
// 的 `newDecodeObservation`，分母由该文件的 `decodeMSFloor` 形成一次）。
// **M4 只读消费**：本函数不再做那次除法、也不再形成分母，只对已经算好的值
// 应用本模块的有效性口径。
//
// 历史（审计用）：本函数此前自己算 `decodeMS / float64(max(completionTokens−1, 1))`，
// 并被写成"纯 decode TPOT 的唯一实现"。合并后唯一构造点归一到了 M11 的
// `DecodeObservation`，本函数随之降级——否则全仓会有**两个**分母形成点，
// 而合并审查的判据正是"是否存在第二处 `DecodeMS /` 或 `/ (输出 Token 数 − 1)`"
// （`internal/api/projection_test.go` 的 `TestSingleTPOTComputationSite`
// 扫描全仓生产源码守住这条，它能识别 `denom := completionTokens − 1` 这种
// 先算分母再除的写法）。
//
// 有效性（返回的 ok）刻意要求"值存在且为正"：单 Token 响应、非流式请求、
// 命中回放都没有可测的 decode 间隔，此时**不产生样本**，而不是用 0 或含排队
// 的值顶替——一个没有物理含义的数一旦进入比较，就是一次错误决策的起点
// （"未知 ≠ 0"）。
func PureDecodeTPOTMS(pureTPOTMS float64, valid bool) (float64, bool) {
	if !valid || pureTPOTMS <= 0 {
		return 0, false
	}
	return pureTPOTMS, true
}

// WorkTicket 是一次请求的 Token 工作量凭据。
//
// 它是**按请求**的对象，必须与该请求的结束严格配对；不释放会让实例的
// tokens_inflight 永久偏高，进而把健康实例误判为过载——与 Lease 漏释放
// 的后果属于同一类（表现为"实例被无理由跳过"）。
//
// 全部方法对 nil 接收者安全，且 Finish 幂等：调用方可以放心地
// `defer ticket.Finish()` 而不必关心是否已经手工释放过。
type WorkTicket struct {
	inst *Instance

	mu sync.Mutex

	// expected 是本次请求的预计总 Token 工作量（prompt 估算 + 预计输出）。
	expected int64
	// outstanding 是当前仍计入实例 tokens_inflight 的量。
	outstanding int64
	prefill     int64
	// generated 是最近一次上报的「已生成输出块（chunk）数」。
	//
	// 单位是**输出增量块**而不是精确 token：OpenAI 兼容实现（含本仓库的
	// Mock）每个 chunk 携带一个 token 的增量文本，但网关不对它做分词，
	// 因此这里如实按"块"计数。它用于表达进度，不用于对外宣称 token 数。
	generated int64

	// started 表示已经收到首 Token（进入 decode 阶段）。
	started bool
	// done 表示已经释放。
	done bool

	// lastAt 是上一次 TPOT 采样时刻，用于把两次更新之间的区间耗时
	// 换算成区间 TPOT。只在采样点上推进，因此"每 N 块或每 T 毫秒"
	// 的口径直接决定了这个区间的长度。
	lastAt time.Time
}

// BeginWork 登记一次请求的预计 Token 工作量，返回可配对的凭据。
//
// expectedTokens 应取「prompt 估算 + 预计输出」。预计输出优先用请求里的
// max_tokens（保守估计），拿不到时用配置的默认输出长度。
//
// 负值按 0 处理：一个负数的工作量会把 tokens_inflight 拉低，
// 让本该被判定为过载的实例看起来更空闲，方向是危险的。
func (in *Instance) BeginWork(expectedTokens int64) *WorkTicket {
	return in.BeginPrefillWork(expectedTokens, 0)
}

// BeginPrefillWork separates pending prompt work from the output token budget.
func (in *Instance) BeginPrefillWork(expectedTokens, promptTokens int64) *WorkTicket {
	if in == nil {
		return nil
	}
	if expectedTokens < 0 {
		expectedTokens = 0
	}
	promptTokens = max(0, min(promptTokens, expectedTokens))
	t := &WorkTicket{inst: in, expected: expectedTokens, outstanding: expectedTokens, prefill: promptTokens}
	in.mu.Lock()
	in.signals.TokensInflight += expectedTokens
	in.signals.PrefillInflightTokens += promptTokens
	in.signals.UpdatedAt = time.Now()
	in.publishWorkLocked()
	in.mu.Unlock()
	return t
}

// StartDecode 标记该请求已收到首 Token，进入 decode 阶段。
//
// 幂等：重复调用只会计一次活跃解码数。首 Token 之前调用它没有意义
// （那时请求还在 prefill / 排队），因此调用点必须放在"确实收到首 Token"处。
func (t *WorkTicket) StartDecode() {
	if t == nil || t.inst == nil {
		return
	}
	t.mu.Lock()
	if t.done || t.started {
		t.mu.Unlock()
		return
	}
	t.started = true
	t.lastAt = time.Now()

	// Keep the ticket locked until its real decode count is registered.
	// Otherwise Finish can settle started=true before ActiveDecode is added,
	// leaving the subsequent increment permanently unbalanced.
	t.inst.mu.Lock()
	t.inst.signals.PrefillInflightTokens -= t.prefill
	t.prefill = 0
	t.inst.signals.ActiveDecode++
	t.inst.signals.UpdatedAt = time.Now()
	t.inst.publishWorkLocked()
	t.inst.mu.Unlock()
	t.mu.Unlock()
}

// Advance 上报一次进度：已生成输出块数的**绝对值**。
//
// 两个副作用：
//
//  1. **扣减剩余工作量**。tokens_inflight 随进度下降，因此"还剩多少 Token
//     要做"始终反映当下，而不是请求开始时的估算。请求正常结束、失败、
//     客户端断开时由 Finish 做最后一次扣减。
//  2. **更新瞬时 TPOT**。两次上报之间的区间耗时除以区间内新增的输出块数，
//     得到这一小段窗口的 TPOT，再用配置的 alpha 平滑写入 InstantTPOTMS。
//     与"请求结束后才更新 EWMA"相比，这条链路在长请求进行到一半时就已经
//     能反映出实例正在变慢。
//
// 进度回退（传进来的值小于上次）被忽略而不是当成负增量：负的 TPOT
// 会被读成"这个实例解码最快"，从而把它优先选中——一个由上报抖动
// 引发的错误决策。
func (t *WorkTicket) Advance(generatedTokens int64) {
	if t == nil || t.inst == nil {
		return
	}
	if generatedTokens < 0 {
		generatedTokens = 0
	}

	t.mu.Lock()
	if t.done || generatedTokens <= t.generated {
		t.mu.Unlock()
		return
	}
	if generatedTokens > t.expected {
		generatedTokens = t.expected
	}
	deltaTokens := generatedTokens - t.generated
	now := time.Now()
	deltaMS := float64(now.Sub(t.lastAt).Milliseconds())

	newOutstanding := t.expected - generatedTokens
	deltaOutstanding := newOutstanding - t.outstanding
	t.outstanding = newOutstanding
	t.generated = generatedTokens
	started := t.started
	shouldSample := started && deltaTokens > 0 && deltaMS > 0 && !t.lastAt.IsZero()
	rawTPOT := 0.0
	if shouldSample {
		rawTPOT = deltaMS / float64(deltaTokens)
		t.lastAt = now
	}
	alpha := t.inst.instantTPOTAlpha

	// Settle the counter adjustment before Finish can release the remainder.
	t.inst.mu.Lock()
	t.inst.signals.TokensInflight += deltaOutstanding
	if t.inst.signals.TokensInflight < 0 {
		// 自愈：任何一条漏配对的路径都不应让总量变成负数——
		// 负数会让"剩余工作量"看起来比真实值更小（更空闲），方向危险。
		t.inst.signals.TokensInflight = 0
	}
	if shouldSample {
		s := &t.inst.signals
		if s.InstantTPOTSamples == 0 {
			// 第一个样本直接作为初值，与 EWMA TTFT / EWMA TPOT 的口径一致：
			// 从 0 开始做 EWMA 需要多轮才能收敛到真实量级，
			// 而在这期间该实例会被误判为"解码极快"。
			s.InstantTPOTMS = rawTPOT
		} else {
			s.InstantTPOTMS = alpha*rawTPOT + (1-alpha)*s.InstantTPOTMS
		}
		s.InstantTPOTSamples++
		s.InstantTPOTAt = now
		appendTPOTWindow(s, rawTPOT, t.inst.tpotWindow)
	}
	s := &t.inst.signals
	s.UpdatedAt = now
	if shouldSample {
		t.inst.publishRoutingLocked()
	}
	t.inst.publishWorkLocked()
	t.inst.mu.Unlock()
	t.mu.Unlock()
}

// Finish 释放该请求占用的 Token 工作量，幂等。
//
// **失败、超时与客户端断开都必须调用它**。断开是最容易被漏掉的一条：
// 用户按一次停止按钮，后端连接被取消，若这时不扣减，实例的 tokens_inflight
// 会永久保留这个请求的预计输出量，于是它越来越"像过载"，
// 最终被调度器无理由地跳过——而它其实是健康的、甚至已经空闲。
func (t *WorkTicket) Finish() {
	if t == nil || t.inst == nil {
		return
	}
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return
	}
	t.done = true
	outstanding := t.outstanding
	started := t.started
	prefill := t.prefill
	t.prefill = 0
	t.outstanding = 0
	t.mu.Unlock()

	t.inst.mu.Lock()
	t.inst.signals.TokensInflight -= outstanding
	t.inst.signals.PrefillInflightTokens -= prefill
	if t.inst.signals.TokensInflight < 0 {
		t.inst.signals.TokensInflight = 0
	}
	if started && t.inst.signals.ActiveDecode > 0 {
		t.inst.signals.ActiveDecode--
	}
	t.inst.signals.UpdatedAt = time.Now()
	t.inst.publishWorkLocked()
	t.inst.mu.Unlock()
}

// Outstanding 返回该请求当前仍计入实例的总量，供诊断与测试使用。
func (t *WorkTicket) Outstanding() int64 {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.outstanding
}

// Generated 返回最近一次上报的已生成输出块数。
func (t *WorkTicket) Generated() int64 {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.generated
}

// Decoding 报告该请求是否已进入 decode 阶段。
func (t *WorkTicket) Decoding() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.started
}

// appendTPOTWindow 把一次原始 TPOT 观测追加进循环窗口。
//
// 窗口的用途是判定「连续多个窗口 TPOT 恶化」：单次观测会被瞬时抖动影响，
// 连续多次都高于基准才是"这个实例正在持续变慢"的证据。
// 窗口长度由配置给出（routing.progress.tpot_window），不在本模块硬编码。
func appendTPOTWindow(s *Signals, raw float64, window int) {
	if window <= 0 {
		window = DefaultTPOTWindow
	}
	if len(s.RecentTPOTMS) >= window {
		// 丢弃最旧的一条，保留最近 window 条。
		copy(s.RecentTPOTMS, s.RecentTPOTMS[len(s.RecentTPOTMS)-window+1:])
		s.RecentTPOTMS = s.RecentTPOTMS[:window-1]
	}
	s.RecentTPOTMS = append(s.RecentTPOTMS, raw)
}

// OnPrefillSample 记录一次请求路径上的 prefill 观测。
//
// 入参是"这次观测到的原始值"，任一为 0 表示本次没有有效样本：
//
//	ttftMS > 0        本次首 Token 延迟（毫秒）
//	promptTokens > 0  本次输入侧 Token 数（M6 的估算值，见 routing.Decision.PromptTokens）
//
// 为什么用 TTFT / promptTokens 作为「每 Token prefill 耗时」：
// 预计完成时间需要把"输入有多长"换算成时间，而 TTFT 的主要成分正是
// prefill（外加排队与网络）。除以输入长度把它折算成"每 token 的 prefill
// 代价"，就能让长输入的请求在公式里正确地更贵。
//
// 平滑口径与 EWMA TTFT / EWMA TPOT 完全一致（同一 alpha、首个样本直接
// 作为初值、样本数为 0 时上层不得把值当成 0 使用）。
//
// **只在流式路径上调用**：非流式请求拿不到真实的首 Token 时刻，
// 传进来的"TTFT"其实是整段耗时，把它当 prefill 会系统性高估。
func (in *Instance) OnPrefillSample(alpha float64, ttftMS float64, promptTokens int) {
	if in == nil || ttftMS <= 0 || promptTokens <= 0 {
		return
	}
	if alpha <= 0 || alpha >= 1 {
		// 与 OnRequestEnd / OnRequestDecode / Registry.New 保持同一个兜底值，
		// 避免同一份数据在三条路径上被不同的平滑强度处理。
		alpha = 0.2
	}

	perToken := ttftMS / float64(promptTokens)

	in.mu.Lock()
	defer in.mu.Unlock()
	s := &in.signals
	if s.PrefillSamples == 0 {
		s.EWMAPrefillMSPerToken = perToken
		s.EWMAPrefillMS = ttftMS
	} else {
		s.EWMAPrefillMSPerToken = alpha*perToken + (1-alpha)*s.EWMAPrefillMSPerToken
		s.EWMAPrefillMS = alpha*ttftMS + (1-alpha)*s.EWMAPrefillMS
	}
	s.PrefillSamples++
	now := time.Now()
	// prefill 与 decode 的新鲜度必须分开记录，理由与 LastDecodeSampleAt
	// 和 LastSampleAt 分开完全相同：非流式流量会刷新 LastSampleAt，
	// 却不产生任何 prefill 样本。
	s.LastPrefillSampleAt = now
	s.UpdatedAt = now
	in.publishRoutingLocked()
}

// ---- 实时读接口（并发安全） ----

// TokensInflight 返回该实例当前的预计剩余 Token 总量（实时值）。
//
// 与 Snapshot().Signals.TokensInflight 的区别和 InFlight 完全一致：
// 后者是快照值，可能已经过期。Token 预算的准入判断必须用实时值，
// 否则一批并发决策会基于同一份过期快照一起涌进同一个实例。
func (in *Instance) TokensInflight() int64 {
	return in.LiveWorkSnapshot().TokensInflight
}

// ActiveDecode 返回该实例当前处于 decode 阶段的活跃请求数（实时值）。
func (in *Instance) ActiveDecode() int64 {
	return in.LiveWorkSnapshot().ActiveDecode
}

// LiveWorkCounters is a coherent read of the counters used for admission.
type LiveWorkCounters struct {
	Concurrency           int64
	TokensInflight        int64
	ActiveDecode          int64
	PrefillInflightTokens int64
}

// LiveWorkSnapshot reads one published generation of the admission counters.
func (in *Instance) LiveWorkSnapshot() LiveWorkCounters {
	if snapshot := in.liveWork.Load(); snapshot != nil {
		return snapshot.LiveWorkCounters
	}
	return LiveWorkCounters{}
}

// InstantTPOTMS 返回实时瞬时 TPOT（毫秒/输出块）与是否有样本。
func (in *Instance) InstantTPOTMS() (float64, bool) {
	in.mu.RLock()
	defer in.mu.RUnlock()
	if in.signals.InstantTPOTSamples == 0 {
		return 0, false
	}
	return in.signals.InstantTPOTMS, true
}

// SetTokensInflightForTest 仅供测试：直接设置实时 Token 工作量。
//
// 存在理由与 SetLastSampleAtForTest 一致：真实场景下要通过
// BeginWork / Advance / Finish 才能构造出"实例上压着 20000 Token 积压"
// 这一状态，而测试需要能精确地把它设成任意值——尤其是反复越过
// 过载门的进入与恢复阈值，以验证迟滞确实生效。
//
// **不得在请求路径上调用它。**
func (in *Instance) SetTokensInflightForTest(tokens int64) {
	if in == nil {
		return
	}
	if tokens < 0 {
		tokens = 0
	}
	in.mu.Lock()
	in.signals.TokensInflight = tokens
	in.signals.UpdatedAt = time.Now()
	in.publishWorkLocked()
	in.mu.Unlock()
}

// SetRecentTPOTForTest 仅供测试：直接设置 TPOT 观测窗口的内容。
//
// 存在的理由：窗口内容本应由连续的进度回调产生，而"连续多个窗口都恶化"
// 这条判据需要精确构造 N 个高于阈值的历史观测。靠 sleep 去凑会引入
// 与调度本身无关的时序抖动，让测试变成概率性的。
//
// **不得在请求路径上调用它。**
func (in *Instance) SetRecentTPOTForTest(window []float64) {
	if in == nil {
		return
	}
	in.mu.Lock()
	cp := make([]float64, len(window))
	copy(cp, window)
	in.signals.RecentTPOTMS = cp
	in.publishRoutingLocked()
	in.mu.Unlock()
}
