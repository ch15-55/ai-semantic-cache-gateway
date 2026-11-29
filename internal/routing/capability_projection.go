package routing

import (
	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 提供者与投影

// CapabilityProvider 是**能力信号的注入点**（由组合根 M12 注入）。
//
// 它与 `AffinityProvider` / `KneeSource` 是同一个模式：M7 定义接口，
// 别的模块提供实现。第二个返回值为 false 表示"这个实例现在没有能力集"，
// 此时调用方**必须**回落到 `ProjectRegistrySignals`（M4 既有信号），
// 而不是回落成一组 0。
type CapabilityProvider interface {
	Capabilities(instanceID string) (*CapabilitySet, bool)
}

// ProjectRegistrySignals 把 M4 **已经发布**的 `Signals` 投影成能力集。
//
// 这是"今天就能用"的那一半：M4 的字段表（见 docs/interfaces/registry.md）
// 已经带了 prefill/decode 吞吐、TPOT、KV 使用率、前缀命中、排队数、活跃流数。
// 本函数**只做改名与单位标注**，不推导、不插值、不填默认值；M4 标为无效位的
// 字段在本层同样是 unavailable/invalid（见下）。
//
// 为什么不是"从 M4 再要一批字段"：那需要改 M4 的 `Signals` 与 `BackendMetrics`
// （跨模块，铁律 5）。M4 表达不了的量（KV 字节、KV 块表、在途 prompt token、
// 专家压力）正是 `CapabilityProvider` 这条缝存在的理由。
//
// 无效位到三态的映射（**刻意区分**）：
//
//	M4 *Val == true          → available
//	M4 *Val == false         → unavailable（M4 的 `None[T]` 语义就是"没采到"）
//	M4 结构上没有这个字段    → unavailable，且 source 写明"registry.Signals 无此口径"
func ProjectRegistrySignals(instID string, sig registry.Signals) *CapabilitySet {
	cs := NewCapabilitySet(instID, BackendKindUnknown, "registry-projection")
	cs.At = sig.UpdatedAt

	setFromOptional := func(id SignalID, val float64, ok bool, source string) {
		if ok {
			cs.Set(id, Available(val, source).At(sig.UpdatedAt))
			return
		}
		cs.Set(id, Unavailable(source, "M4 的有效位为 false：本次没有采到（≠ 0）").At(sig.UpdatedAt))
	}

	setFromOptional(SignalPrefillRate, sig.BackendPromptTokensPS, sig.BackendPromptTokensPSVal,
		"registry.Signals.BackendPromptTokensPS")
	setFromOptional(SignalDecodeRate, sig.BackendDecodeTokensPS, sig.BackendDecodeTokensPSVal,
		"registry.Signals.BackendDecodeTokensPS")
	setFromOptional(SignalPureTPOT, sig.BackendTPOTMS, sig.BackendTPOTMSVal,
		"registry.Signals.BackendTPOTMS")
	setFromOptional(SignalKVPressure, sig.KVCacheUsage, sig.KVCacheUsageVal,
		"registry.Signals.KVCacheUsage")
	setFromOptional(SignalPrefixHitTokens, float64(sig.BackendPrefixCachedTokens), sig.BackendPrefixCachedTokensVal,
		"registry.Signals.BackendPrefixCachedTokens（累计计数器，用 CounterBaseline 取增量）")
	setFromOptional(SignalWaitingRequests, float64(sig.QueueDepth), sig.QueueDepthVal,
		"registry.Signals.QueueDepth")

	// ActiveDecodeStreams 在 M4 里是**网关侧权威值**（始终有效，0 是真零）。
	// 它的 source 必须写明是网关侧而不是后端自报，否则会被当成后端读数引用。
	cs.Set(SignalActiveDecodeStreams, Available(float64(sig.ActiveDecode), "gateway:registry.Signals.ActiveDecode（网关侧权威值，不是后端自报）").At(sig.UpdatedAt))
	// InflightOutputTokens 同理：M4 的 TokensInflight 是网关侧的"剩余输出 Token
	// 估计"，不是后端自报的在途输出 token。来源必须可区分。
	cs.Set(SignalInflightOutputTokens, Available(float64(sig.TokensInflight), "gateway:registry.Signals.TokensInflight（网关侧估计，不是后端自报）").At(sig.UpdatedAt))

	// 以下四个 M4 的 Signals **结构上没有对应口径**，且都被实测确认在本机后端上
	// 不存在。写 Unavailable 而不是省略，是为了让"缺"在 Descriptor 里可见。
	cs.Set(SignalKVBytes, Unavailable("registry.Signals", "M4 只有 KV 使用率比例，无字节口径；本机三种后端也不发布字节数"))
	cs.Set(SignalKVBlocks, Unavailable("registry.Signals", "M4 无块表口径；本机三种后端都不实现分块 KV"))
	cs.Set(SignalInflightPromptTokens, Unavailable("registry.Signals", "M4 无按 prompt/output 拆分的在途 token 口径；本机三种后端也不发布"))
	cs.Set(SignalExpertPressure, Unavailable("registry.Signals", "M4 无专家维度口径；本机三种后端都非 MoE"))

	return cs
}

// SetCapabilityProvider 注入能力信号提供者。
//
// **未注入时（nil）本层完全不参与任何决策**：`kvUsageFor` 逐字返回 M4 的
// 既有信号，与不引入本项时逐位一致。这条与 `SetKneeSource` / `SetAffinityProvider`
// 是同一个契约。
func (s *Scheduler) SetCapabilityProvider(p CapabilityProvider) {
	s.mu.Lock()
	s.capProvider = p
	s.mu.Unlock()
}

// capabilityProviderOf 读当前注入的提供者（加锁读，避免与 SetCapabilityProvider 竞争）。
func (s *Scheduler) capabilityProviderOf() CapabilityProvider {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.capProvider
}

// CapabilitiesFor 返回某实例**本次生效**的能力集：注入的提供者优先，
// 否则回落到 M4 的信号投影。
//
// 它只读、不推进任何状态机，因此可以安全地被诊断接口（`?explain=`）调用。
func (s *Scheduler) CapabilitiesFor(v registry.InstanceView) *CapabilitySet {
	if p := s.capabilityProviderOf(); p != nil {
		if cs, ok := p.Capabilities(v.ID); ok && cs != nil {
			if cs.BackendKind == "" || cs.BackendKind == BackendKindUnknown {
				cs.BackendKind = BackendKindUnknown
			}
			return cs
		}
	}
	return ProjectRegistrySignals(v.ID, v.Signals)
}

// kvUsageFor 是 KV Cache 使用率的**唯一解析点**。
//
// 它把"KV 压力从哪儿来"收敛成一处，让 `capacity.go` 的硬过滤与软惩罚共享
// 同一个来源。契约（顺序不可反）：
//
//	注入的提供者给出 available → 用它
//	注入的提供者给出 unavailable/invalid → **跳过判定**，不回落到 M4
//	未注入提供者 → 逐字返回 M4 的 `KVCacheUsage / KVCacheUsageVal`
//
// 第二条是关键：提供者一旦接管，就必须能表达"现在没有 KV 信号"。
// 若此时回落到 M4，就会出现"提供者说没有、M4 里却还留着上一次的旧值"
// 这种两个来源打架的状态——而那正是 `MarkMetricsStale` 保留旧值的语义
// 试图避免的混淆。
//
// 返回 `(0, false)` 表示"没有可用读数"。调用方**必须**据此跳过判定；
// 把 false 当成 0 会把一个 KV 已饱和的实例当成"压力降到 0"而放回候选集，
// 同时清掉迟滞抑制状态（见 capability_test.go 的
// `TestAbsentKVSignalDoesNotClearHysteresisAsZeroLoad`）。
func (s *Scheduler) kvUsageFor(v registry.InstanceView) (float64, bool) {
	if p := s.capabilityProviderOf(); p != nil {
		if cs, ok := p.Capabilities(v.ID); ok && cs != nil {
			val, ok2 := cs.Get(SignalKVPressure).Float()
			return val, ok2
		}
	}
	return v.Signals.KVCacheUsage, v.Signals.KVCacheUsageVal
}
