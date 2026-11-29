// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 后端能力适配层——把「某一种后端自报了什么」翻译成 M7 决策代码可以依赖的
//
//	一组**通用能力信号**，并给出「这个信号到底有没有」的三态答案
//	（available / invalid / unavailable）。
//
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 本层不引入任何阈值、权重或超时；它只搬运"有没有"这件事。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---
//
// # 本层存在的唯一理由
//
// 「后端没有这个量」与「这个量恰好是 0」是两件完全不同的事。把它们压成同一个
// float64 是本仓库反复踩到的同一个坑：admission 与排序都会把 0 读成「负载极低」，
// 于是流量被灌进一个我们其实一无所知的实例。
//
// 本机实测的三种后端正好覆盖了这条边界：
//
//	Mock(M13)   kv_cache_usage_perc 真实存在，未跑请求时**就是 0.0000**（真零）
//	llama.cpp   **结构上不存在** KV 句柄、KV 块表、KV 字节数、专家压力
//	            ⇒ 这四个必须是 unavailable，绝不能是 0
//
// 因此本层把「有没有」编码进**类型**而不是编码进数值：
//
//  1. `SignalState` 的**零值是 Unavailable**——`var sv SignalValue` 就是"没有"，
//     任何忘记初始化的路径都不会意外得到"有信号"。这条与 `registry.Optional`
//     的零值语义（`Valid=false`）一致，但更强：见下一条。
//  2. `SignalValue` 的字段全部不导出，且**没有任何访问器返回裸 float64**：
//     `Float()` 返回 `(float64, bool)`。Go 不允许把多值调用写进表达式，
//     所以 `if sv.Float() < 0.9 { ... }` **编译不过**——"必须判有效位"这件事
//     由编译器强制，而不是靠评审。`registry.Optional` 的 `Value` 是导出字段，
//     读它不需要判 `Valid`，本层刻意不重复那个弱点。
//  3. `SignalValue` 是结构体 ⇒ `<` / `>` 对它不成立，不可能被拿去和 0 比较。
//  4. 确实需要默认值的调用点必须显式写 `FloatOr(def)`；生产代码里禁止
//     `FloatOr(0)`（由 `capability_test.go` 的源码扫描守卫机械检查），
//     因为"缺席时按 0 处理"正是本层要消灭的那个动作。
package routing

import (
	"fmt"
	"strings"
	"time"
)

// ---------------------------------------------------------------- 信号标识

// SignalID 是 M7 决策代码使用的**通用能力信号**名。
//
// 它是稳定标识：后端适配器把它自报的字段名映射到这些 ID，决策代码只认这些 ID。
// 换后端时改的是适配器，不是决策代码。
type SignalID string

// 12 个能力信号。名字与语义在此冻结；顺序即 AllSignalIDs 的顺序。
const (
	// SignalPrefillRate 是 prefill（输入处理）吞吐，单位 token/秒，越高越好。
	SignalPrefillRate SignalID = "prefill_rate"
	// SignalDecodeRate 是 decode（输出生成）吞吐，单位 token/秒，越高越好。
	SignalDecodeRate SignalID = "decode_rate"
	// SignalPureTPOT 是纯 decode 的每输出 Token 耗时，单位**毫秒/token**，越低越好。
	//
	// 口径与 B15 §1 的 `tpot_pure_ms` 一致：只含 decode 阶段，不含排队与 prefill。
	// M7 只消费，不做 `decode_ms / (completion_tokens-1)` 那次除法（全仓唯一
	// 计算点在 M11 的流式收尾）。
	SignalPureTPOT SignalID = "pure_tpot"
	// SignalKVPressure 是 KV Cache 压力，0~1 的比例，越高越差。
	SignalKVPressure SignalID = "kv_pressure"
	// SignalKVBytes 是 KV Cache 占用的**字节数**，越高越差。
	//
	// ⚠️ 字节数与 token 数不可互换：本机 Mock 只发布 `kv_pool_tokens`（token 数），
	// 未发布每 token 字节数，因此 Mock 上本信号为 **unavailable**（见适配器文件）。
	SignalKVBytes SignalID = "kv_bytes"
	// SignalKVBlocks 是 KV Cache 的**块表**占用，单位块数，越高越差。
	//
	// ⚠️ 只有实现了 PagedAttention 一类分块 KV 的引擎才有这个量。
	SignalKVBlocks SignalID = "kv_blocks"
	// SignalPrefixHitTokens 是被前缀缓存命中的 token 数，单位 token，越高越好
	// （省下的 prefill 工作量）。
	//
	// ⚠️ **累计计数器**，不是瞬时值。要当速率或"本轮省了多少"用时必须取增量
	// （用 CounterBaseline），跨请求批次直接相减是错的。
	SignalPrefixHitTokens SignalID = "prefix_hit_tokens"
	// SignalActiveDecodeStreams 是**当前**处于 decode 阶段的活跃流数，越低越好。
	SignalActiveDecodeStreams SignalID = "active_decode_streams"
	// SignalInflightPromptTokens 是在途请求尚未处理完的 prompt token 数，越低越好。
	//
	// ⚠️ 本机三种后端**都不发布**这个量（llama.cpp 的 `prompt_tokens_total` 是
	// 已完成请求的累计值，vLLM/Mock 只有请求数没有 token 数）⇒ 实测为 unavailable。
	SignalInflightPromptTokens SignalID = "inflight_prompt_tokens"
	// SignalInflightOutputTokens 是在途请求尚未产出的输出 token 数，越低越好。
	SignalInflightOutputTokens SignalID = "inflight_output_tokens"
	// SignalWaitingRequests 是等待被调度（排队）的请求数，越低越好。
	SignalWaitingRequests SignalID = "waiting_requests"
	// SignalExpertPressure 是 MoE 专家负载压力（0~1），越低越好。
	//
	// ⚠️ **可选信号**：只有 MoE 模型 + 暴露专家维度指标的引擎才有。
	// 本机三个后端（含 llama.cpp 真机）都没有 ⇒ 实测为 unavailable。
	SignalExpertPressure SignalID = "expert_pressure"
)

// AllSignalIDs 是全部信号的**固定顺序**列表。
//
// 固定顺序的意义与 `CandidatesFrom` 按 ID 排序同源：同一份输入必须产生同一份
// 描述文本，否则启动日志与报告无法逐字比对。
var AllSignalIDs = []SignalID{
	SignalPrefillRate,
	SignalDecodeRate,
	SignalPureTPOT,
	SignalKVPressure,
	SignalKVBytes,
	SignalKVBlocks,
	SignalPrefixHitTokens,
	SignalActiveDecodeStreams,
	SignalInflightPromptTokens,
	SignalInflightOutputTokens,
	SignalWaitingRequests,
	SignalExpertPressure,
}

// SignalKind 说明一个信号该怎么被消费。
//
// 它存在的理由：`CounterBaseline` 的"取增量"要求必须能从信号本身看出来，
// 而不是靠调用者记得住。
type SignalKind string

const (
	// KindGauge 是瞬时量，可以直接比较。
	KindGauge SignalKind = "gauge"
	// KindCumulativeCounter 是**进程生命周期累计值**：只能取增量，不能直接比较。
	KindCumulativeCounter SignalKind = "counter"
	// KindDerived 是由其它已发布字段按一个写明的公式算出来的量。
	// 它必须能与"直接读到的量"区分开，否则"这个数是实测的还是算的"无从回答。
	KindDerived SignalKind = "derived"
)

// SignalSpec 是一个信号的静态说明（单位、种类、方向、口径坑）。
//
// 与映射表同一份来源：报告里的表就是由这张表生成的，避免文档与代码漂移。
type SignalSpec struct {
	ID   SignalID
	Unit string
	Kind SignalKind
	// HigherIsWorse 为 true 表示数值越大越差（压力型），为 false 表示越大越好
	// （容量/收益型）。这个方向**必须显式写出来**：把方向搞反的后果与把
	// "缺席"当成 0 是同一量级的错误。
	HigherIsWorse bool
	Note          string
}

// signalSpecs 是全部信号的规格表。
var signalSpecs = map[SignalID]SignalSpec{
	SignalPrefillRate: {SignalPrefillRate, "token/s", KindDerived, false,
		"prefill 吞吐。实测：llama.cpp 由 Δprompt_tokens_total/Δprompt_seconds_total 得到（两个累计量，必须取增量）；Mock 未发布任何 prefill 计数 ⇒ unavailable"},
	SignalDecodeRate: {SignalDecodeRate, "token/s", KindDerived, false,
		"decode 吞吐。实测：llama.cpp 由 Δtokens_predicted_total/Δtokens_predicted_seconds_total 得到；Mock 由 /admin/status.tpot_effective_ms 取倒数得到（与 pure_tpot 同源，不构成独立信息）"},
	SignalPureTPOT: {SignalPureTPOT, "ms/token", KindDerived, true,
		"纯 decode 每 Token 耗时。实测：Mock 直接发布 /admin/status.tpot_effective_ms；llama.cpp 由 Δtokens_predicted_seconds_total/Δtokens_predicted_total 得到"},
	SignalKVPressure: {SignalKVPressure, "0~1", KindGauge, true,
		"KV Cache 使用率。实测：Mock 发布 vllm:kv_cache_usage_perc（未跑请求时是**真零** 0.0000）；llama.cpp 结构上不暴露 ⇒ unavailable"},
	SignalKVBytes: {SignalKVBytes, "byte", KindGauge, true,
		"KV Cache 字节数。⚠️ Mock 的 kv_pool_tokens=65536 是 **token 数**，每 token 字节数未发布 ⇒ 在本机所有后端上 unavailable（不得由 token 数换算成字节）"},
	SignalKVBlocks: {SignalKVBlocks, "block", KindGauge, true,
		"KV 块表占用。实测：本机无任何块表（Mock 的 kv_tokens_per_req=512 是标量，不是块表）⇒ unavailable"},
	SignalPrefixHitTokens: {SignalPrefixHitTokens, "token", KindCumulativeCounter, false,
		"前缀缓存命中的 token 数（**累计**）。实测：Mock 发布 vllm:prefix_cache_hits_total（未跑请求时是真零）；llama.cpp 发布 llamacpp:prompt_tokens_cached_total（实测 1.019e6）"},
	SignalActiveDecodeStreams: {SignalActiveDecodeStreams, "stream", KindGauge, true,
		"当前 decode 活跃流数。实测：Mock 发布 vllm:num_requests_running；llama.cpp 发布 llamacpp:requests_processing（当前处理数）与 llamacpp:n_busy_slots_per_decode（批宽均值，不是流数）"},
	SignalInflightPromptTokens: {SignalInflightPromptTokens, "token", KindGauge, true,
		"在途未处理完的 prompt token 数。实测：三种后端都不发布 ⇒ unavailable（llama.cpp 的 prompt_tokens_total 是**已完成**请求的累计值）"},
	SignalInflightOutputTokens: {SignalInflightOutputTokens, "token", KindGauge, true,
		"在途未产出的输出 token 数。实测：Mock 发布 vllm:num_decoding_tokens（= /admin/status.decoding_tokens）；llama.cpp 与真 vLLM 都不发布 ⇒ unavailable"},
	SignalWaitingRequests: {SignalWaitingRequests, "request", KindGauge, true,
		"等待调度的请求数。实测：Mock 发布 vllm:num_requests_waiting（真实排队数）；llama.cpp 发布 llamacpp:requests_deferred"},
	SignalExpertPressure: {SignalExpertPressure, "0~1", KindGauge, true,
		"MoE 专家压力（**可选信号**）。实测：本机三种后端都无专家/层维度指标 ⇒ unavailable；不得伪造"},
}

// SignalSpecOf 返回一个信号的静态说明。未知 ID 返回 false。
func SignalSpecOf(id SignalID) (SignalSpec, bool) {
	sp, ok := signalSpecs[id]
	return sp, ok
}

// ParseSignalID 把字符串还原成 SignalID（用于配置或诊断输入）。
// 未知名字返回 false 而不是零值 ID——静默接受一个拼错的信号名会变成
// "这条规则永远不生效"，与本仓库对标签过滤口径的处理同源。
func ParseSignalID(s string) (SignalID, bool) {
	id := SignalID(strings.TrimSpace(strings.ToLower(s)))
	if _, ok := signalSpecs[id]; !ok {
		return "", false
	}
	return id, true
}

// ---------------------------------------------------------------- 三态与取值

// SignalState 是一个信号本次的可用性状态。
//
// **零值必须是 Unavailable**：这是本层最重要的一条不变式。任何"忘了赋值"的
// 路径都必须落到"没有这个信号"，而不是落到"值为 0 的有效信号"。
type SignalState uint8

const (
	// SignalUnavailable 表示**结构上就没有这个量**：后端不暴露它，适配器没有它，
	// 或者提供者没有注入。这不是错误，是事实，且是终态（在换后端之前不会变）。
	SignalUnavailable SignalState = iota
	// SignalInvalid 表示**本该有，但本次读数不能用**：采集失败、计数器回退
	// （引擎重启）、时间窗为零、单位对不上。它与 Unavailable 的区别是
	// "下次可能就好"——归因与处置完全不同，因此必须分开。
	SignalInvalid
	// SignalAvailable 表示这个数是真的读到了。**值为 0 时它就是真零**
	// （例如 Mock 未跑请求时的 kv_cache_usage_perc = 0.0000）。
	SignalAvailable
)

// String 返回稳定的英文标识，供日志、诊断接口与测试断言使用。
func (s SignalState) String() string {
	switch s {
	case SignalAvailable:
		return "available"
	case SignalInvalid:
		return "invalid"
	default:
		return "unavailable"
	}
}

// Known 表示这个状态是否携带一个可用的数。
func (s SignalState) Known() bool { return s == SignalAvailable }

// SignalValue 是一次能力信号的取值。
//
// 字段**全部不导出**，且没有任何访问器返回裸 float64：见文件头的设计说明。
// 构造只能用 Unavailable / Invalid / Available 三个函数。
type SignalValue struct {
	state  SignalState
	value  float64
	source string
	note   string
	at     time.Time
}

// Unavailable 构造"结构上不存在这个量"。
//
// source 写清"在哪里找过而没有"（例：`llamacpp:/metrics`），因为"没有"
// 这个结论必须可复核——否则它和"我们忘了接"无法区分。
func Unavailable(source, note string) SignalValue {
	return SignalValue{state: SignalUnavailable, source: source, note: note}
}

// Invalid 构造"本该有但本次读数无效"。value 恒为 0 且不会外泄（Float 返回 ok=false）。
func Invalid(source, note string) SignalValue {
	return SignalValue{state: SignalInvalid, source: source, note: note}
}

// Available 构造一个真实读到的值。**value 可以是 0**——那就是真零。
func Available(value float64, source string) SignalValue {
	return SignalValue{state: SignalAvailable, value: value, source: source}
}

// At 记录这个读数的时刻，返回副本（其余字段保持不变）。
func (v SignalValue) At(t time.Time) SignalValue { v.at = t; return v }

// WithNote 附加一条口径说明，返回副本。
func (v SignalValue) WithNote(note string) SignalValue { v.note = note; return v }

// State 返回三态。
func (v SignalValue) State() SignalState { return v.state }

// Available 是 State() == SignalAvailable 的简写。
func (v SignalValue) Available() bool { return v.state == SignalAvailable }

// Float 返回值与"这个值能不能用"。
//
// **这是唯一的取值入口，且它必须被当成两值调用来用。** Go 不允许把多值调用
// 写进表达式，因此 `if sv.Float() < 0.9` 是编译错误——"忘了判有效位"这件事
// 在类型层面被挡住，而不是靠人记得。
func (v SignalValue) Float() (float64, bool) {
	if v.state != SignalAvailable {
		return 0, false
	}
	return v.value, true
}

// FloatOr 返回显式给定的默认值。
//
// ⚠️ 只允许在"缺席时的默认语义确实就是 def"的地方使用。生产代码里禁止
// `FloatOr(0)`：那正是本层要消灭的动作（缺席被当成"负载为 0"）。
// 由 capability_test.go 的源码扫描守卫机械检查。
func (v SignalValue) FloatOr(def float64) float64 {
	if v.state == SignalAvailable {
		return v.value
	}
	return def
}

// Source 说明这个数是从哪儿来的（后端字段名 / 适配器名 / 推导公式 / 网关侧）。
func (v SignalValue) Source() string { return v.source }

// Note 是口径说明或"为什么没有"的原因。
func (v SignalValue) Note() string { return v.note }

// At0 返回读数时刻（零值表示未记录）。
func (v SignalValue) At0() time.Time { return v.at }

// Describe 生成一行可读描述，形如 `kv_pressure=unavailable(source=llamacpp:/metrics)`。
func (v SignalValue) Describe(id SignalID) string {
	switch v.state {
	case SignalAvailable:
		return fmt.Sprintf("%s=%.4g(source=%s)", id, v.value, v.source)
	case SignalInvalid:
		return fmt.Sprintf("%s=invalid(source=%s, %s)", id, v.source, v.note)
	default:
		return fmt.Sprintf("%s=unavailable(source=%s)", id, v.source)
	}
}

// ---------------------------------------------------------------- 后端种类

// BackendKind 是后端的**引擎种类**，不是实例 ID。
//
// 适配器按种类注册：新增一种引擎 = 新增一个适配器 + 一次 Register，
// M7 的决策代码一行不动。这正是本层要提供的那个缝。
type BackendKind string

const (
	BackendKindUnknown  BackendKind = "unknown"
	BackendKindMock     BackendKind = "mock"     // M13 services/mock-backend
	BackendKindLlamaCpp BackendKind = "llamacpp" // llama.cpp llama-server
	BackendKindVLLM     BackendKind = "vllm"
	BackendKindSGLang   BackendKind = "sglang"
	BackendKindDeepSeek BackendKind = "deepseek"
)

// ParseBackendKind 归一化一个后端种类名。空串或未知名落到 Unknown
// （**不报错**：拓扑里写了一个我们还不认识的名字，正确的降级是"什么信号都没有"，
// 而不是让网关起不来；具体处置由调用方按 Unknown 决定）。
func ParseBackendKind(s string) BackendKind {
	switch BackendKind(strings.TrimSpace(strings.ToLower(s))) {
	case BackendKindMock:
		return BackendKindMock
	case BackendKindLlamaCpp:
		return BackendKindLlamaCpp
	case BackendKindVLLM:
		return BackendKindVLLM
	case BackendKindSGLang:
		return BackendKindSGLang
	case BackendKindDeepSeek:
		return BackendKindDeepSeek
	default:
		return BackendKindUnknown
	}
}

// ---------------------------------------------------------------- 能力集

// CapabilitySet 是**一个实例**在一次读数上的全部能力信号。
//
// 零值 `CapabilitySet{}` 是合法的，且语义是"什么信号都没有"：
// map 为 nil 时 Get 返回 SignalValue 零值，而它的零值状态恰好是 Unavailable。
// 这条让"忘了初始化"与"后端确实什么都没报"给出同一个正确答案。
type CapabilitySet struct {
	InstanceID  string
	BackendKind BackendKind
	Adapter     string
	At          time.Time
	// signals 只在构造时写入，之后只读 ⇒ 不需要加锁。
	signals map[SignalID]SignalValue
}

// NewCapabilitySet 构造一个空的能力集（全部信号为 unavailable）。
func NewCapabilitySet(instanceID string, kind BackendKind, adapter string) *CapabilitySet {
	return &CapabilitySet{
		InstanceID:  instanceID,
		BackendKind: kind,
		Adapter:     adapter,
		signals:     make(map[SignalID]SignalValue, len(AllSignalIDs)),
	}
}

// Set 写入一个信号。nil 接收者是空操作（便于"没有适配器"的路径少写判断）。
func (c *CapabilitySet) Set(id SignalID, v SignalValue) {
	if c == nil {
		return
	}
	if c.signals == nil {
		c.signals = make(map[SignalID]SignalValue, len(AllSignalIDs))
	}
	c.signals[id] = v
}

// Get 返回一个信号。未知 ID、nil 接收者、未写入的 ID 一律返回
// **零值 SignalValue**，即 unavailable。
func (c *CapabilitySet) Get(id SignalID) SignalValue {
	if c == nil {
		return SignalValue{}
	}
	return c.signals[id]
}

// Available 是 Get(id).Available() 的简写。
func (c *CapabilitySet) Available(id SignalID) bool { return c.Get(id).Available() }

// State 是 Get(id).State() 的简写。
func (c *CapabilitySet) State(id SignalID) SignalState { return c.Get(id).State() }

// IDs 返回**全部 12 个信号 ID**（固定顺序），不只是被写入的那些。
//
// 返回全集而不是"有值的那些"是刻意的：诊断接口要能回答"这个实例上
// kv_blocks 是缺的"，而只列有值项时"缺"是不可见的。
func (c *CapabilitySet) IDs() []SignalID {
	out := make([]SignalID, len(AllSignalIDs))
	copy(out, AllSignalIDs)
	return out
}

// Counts 返回三种状态各有多少个信号。用于一句话摘要与验收。
func (c *CapabilitySet) Counts() (available, invalid, unavailable int) {
	for _, id := range AllSignalIDs {
		switch c.State(id) {
		case SignalAvailable:
			available++
		case SignalInvalid:
			invalid++
		default:
			unavailable++
		}
	}
	return
}

// Descriptor 生成一行诊断描述，按 AllSignalIDs 顺序列出全部 12 个信号。
//
// 与 `PoolDescription()` / `AdmissionDescription()` 同一风格：启动日志与
// 报告里"这一轮到底有哪些信号是真的"必须能一眼确认。
func (c *CapabilitySet) Descriptor() string {
	if c == nil {
		return "capability(nil)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "capability(instance=%s kind=%s adapter=%s",
		c.InstanceID, c.BackendKind, c.Adapter)
	for _, id := range AllSignalIDs {
		b.WriteString(" ")
		b.WriteString(c.Get(id).Describe(id))
	}
	b.WriteString(")")
	return b.String()
}

// Missing 返回**声明上应该有、但本次没拿到**的信号 ID（按固定顺序）。
//
// 它把"缺"变成一次可直接调用的计算：`unavailable` 与 `invalid` 都算缺，
// 但两者在 Describe 里可区分。
func (c *CapabilitySet) Missing() []SignalID {
	var out []SignalID
	for _, id := range AllSignalIDs {
		if !c.Available(id) {
			out = append(out, id)
		}
	}
	return out
}
