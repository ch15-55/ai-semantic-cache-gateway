package routing

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---------------------------------------------------------------- 提供的缝

// RawBackendReport 是后端**自报的原始读数**，尚未翻译成能力信号。
//
// 它刻意不包含任何 HTTP 客户端：本层**不发起网络请求**。采集（M5 的
// `/metrics` 循环、或组合根对 `/props`、`/admin/status` 的一次抓取）由
// 对应模块负责，本层只在拿到文本/字段之后做纯函数翻译。
//
// 这样切分的原因：M5 已经有 `MetricsAdapter` 这条采集缝（含超时、体积上限、
// 标签过滤、失败降级），在 M7 里再写一条 HTTP 采集循环就是复制一份逻辑，
// 违反铁律 4。
type RawBackendReport struct {
	Kind BackendKind
	// Text 是后端自描述文档的原文（可为空）。
	Text string
	// Fields 是已解析出的标量字段。键是**后端发布的原始名字**（Prometheus 指标名
	// 逐字，或自描述 JSON 的键名逐字），不做任何改写——改名会让"这个字段到底
	// 是不是我说的那个"无法回溯。
	Fields map[string]float64
	// At 是本次读数的时刻。
	At time.Time
	// Rates 是本轮由累计计数器推导出的速率读数，由 `DeriveCapabilities` 在
	// 调用适配器之前用 `RateDeriver` 填好。适配器是纯函数，不持有跨轮基线；
	// 为空时速率类信号一律 unavailable。
	Rates map[SignalID]SignalValue
}

// Rate 取一个已推导的速率信号。第二个返回值为 false 表示本轮没有（尚未建立
// 基线、计数器回退、或后端没发布那对计数器）。
func (r RawBackendReport) Rate(id SignalID) (SignalValue, bool) {
	v, ok := r.Rates[id]
	return v, ok
}

// Field 取一个原始字段。第二个返回值为 false 表示**后端没有发布这个名字**——
// 与"发布了 0"是两件事，这正是本层存在的理由。
func (r RawBackendReport) Field(name string) (float64, bool) {
	v, ok := r.Fields[name]
	return v, ok
}

// CapabilityAdapter 是**后端能力适配器**的缝。
//
// 新增 vLLM / SGLang / DeepSeek（或任何引擎）只需三步，且**不碰 M7 的决策代码**：
//
//  1. 在本包新增一个类型实现下面的三个方法；
//  2. 在 init 或装配期调用 RegisterCapabilityAdapter；
//  3. 在 docs/interfaces/routing.md 的映射表里登记它自报的字段名。
//
// 三个方法的契约：
//
//	Kind      这个适配器认哪种引擎。
//	Profile   这种引擎**结构上**能提供哪些信号（静态声明，与具体读数无关）。
//	          未在 Profile 里声明的信号，即使原始字段里恰好有同名项也**不得采纳**——
//	          "碰巧同名的字段"是本仓库标签过滤那次的同类陷阱。
//	RateSpecs 这种引擎上"必须由累计计数器取增量才能得到"的信号（可为空）。
//	          适配器本身**不持有基线**：基线由调用方的 `RateDeriver` 拥有，
//	          算好后经 `RawBackendReport.Rates` 传进来。
//	Adapt     **纯函数**：不发起网络请求、不写全局状态、不读 Config 之外的配置。
//	          只在"完全无法翻译"时返回 error；部分信号可用是**正常返回**。
type CapabilityAdapter interface {
	Kind() BackendKind
	Profile() CapabilityProfile
	RateSpecs() []RateSpec
	Adapt(instID string, raw RawBackendReport) (*CapabilitySet, error)
}

// DeriveCapabilities 是一次**完整**的翻译：先用 rates 把累计计数器换算成速率，
// 再让适配器把直接读到的值与推导值合成能力集。
//
// rates 由调用方持有（它带跨轮基线）。rates 为 nil 时速率类信号一律 unavailable
// ——这比"用 0 顶替"安全得多：0 会被读成"这个实例解码零耗时"。
func DeriveCapabilities(a CapabilityAdapter, rates *RateDeriver, instID string, raw RawBackendReport) (*CapabilitySet, error) {
	if a == nil {
		return nil, fmt.Errorf("routing: 能力适配器为空")
	}
	if rates != nil {
		raw.Rates = rates.Derive(raw, raw.At)
	}
	return a.Adapt(instID, raw)
}

// CapabilityProfile 是一种引擎的**静态能力声明**：它结构上有没有这些量。
//
// 它与"本次读到了没有"是两件事：Profile 说"llama.cpp 没有 KV 句柄"，
// 而本次读数可能因为采集失败而为 invalid。两者分开，报告里才能区分
// "引擎不支持"与"这次没采到"。
type CapabilityProfile struct {
	Kind BackendKind
	// Name 是人类可读的引擎名（例：`llama.cpp (llama-server)`）。
	Name string
	// Declared 是结构上存在的信号 ID 集合。
	Declared map[SignalID]bool
	// Verified 为 true 表示这份声明**实测确认过**（本轮有真机/真端点读数）；
	// 为 false 表示它来自引擎文档，属于**假设**，必须在报告里标 assumed。
	Verified bool
	// Note 是这份声明的口径说明。
	Note string
}

// NewCapabilityProfile 构造一份能力声明。
func NewCapabilityProfile(kind BackendKind, name string, verified bool, note string, ids ...SignalID) CapabilityProfile {
	p := CapabilityProfile{
		Kind:     kind,
		Name:     name,
		Declared: make(map[SignalID]bool, len(ids)),
		Verified: verified,
		Note:     note,
	}
	for _, id := range ids {
		p.Declared[id] = true
	}
	return p
}

// Declares 表示这份声明里有没有某个信号。
func (p CapabilityProfile) Declares(id SignalID) bool { return p.Declared[id] }

// Missing 返回**声明为不存在**的信号（按固定顺序）。这就是"这个后端上
// 为什么是 unavailable"的答案，且它来自声明而不是来自一次失败。
func (p CapabilityProfile) Missing() []SignalID {
	var out []SignalID
	for _, id := range AllSignalIDs {
		if !p.Declared[id] {
			out = append(out, id)
		}
	}
	return out
}

// Descriptor 生成一行声明摘要。
func (p CapabilityProfile) Descriptor() string {
	ids := make([]string, 0, len(p.Declared))
	for _, id := range AllSignalIDs {
		if p.Declared[id] {
			ids = append(ids, string(id))
		}
	}
	ver := "assumed"
	if p.Verified {
		ver = "measured"
	}
	return fmt.Sprintf("capability_profile(kind=%s name=%q evidence=%s declared=%d/%d [%s])",
		p.Kind, p.Name, ver, len(ids), len(AllSignalIDs), strings.Join(ids, " "))
}

// 适配器注册表。按 Kind 索引；重复注册同名 Kind 会 panic——静默覆盖会让
// "到底是哪个适配器在跑"变成不可知，而这类问题只在生产上暴露。
var (
	adapterMu sync.RWMutex
	adapters  = map[BackendKind]CapabilityAdapter{}
)

// RegisterCapabilityAdapter 注册一个适配器。同一 Kind 重复注册会 panic。
func RegisterCapabilityAdapter(a CapabilityAdapter) {
	if a == nil {
		panic("routing: 注册 nil 能力适配器")
	}
	k := a.Kind()
	if k == BackendKindUnknown || k == "" {
		panic("routing: 能力适配器不得注册到 unknown 种类")
	}
	adapterMu.Lock()
	defer adapterMu.Unlock()
	if _, dup := adapters[k]; dup {
		panic(fmt.Sprintf("routing: 能力适配器 %s 重复注册", k))
	}
	adapters[k] = a
}

// CapabilityAdapterFor 返回某种引擎的适配器。未注册时第二个返回值为 false——
// **不返回一个"什么都不会做"的适配器**：那会让"这个引擎还没接"与
// "这个引擎接了但没有信号"在调用方看来一模一样。
func CapabilityAdapterFor(kind BackendKind) (CapabilityAdapter, bool) {
	adapterMu.RLock()
	defer adapterMu.RUnlock()
	a, ok := adapters[kind]
	return a, ok
}

// RegisteredCapabilityAdapters 返回已注册的引擎种类（按名字排序），供诊断。
func RegisteredCapabilityAdapters() []BackendKind {
	adapterMu.RLock()
	defer adapterMu.RUnlock()
	out := make([]BackendKind, 0, len(adapters))
	for k := range adapters {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ErrCapabilityAdapterNotImplemented 表示这种引擎的声明已经有了，但翻译实现
// 还没写。它必须是一个**显式错误**：返回一个空能力集会让调用方以为
// "这个引擎什么信号都没有"，而真相是"我们还没做"。
type capabilityAdapterNotImplementedError struct{ kind BackendKind }

func (e capabilityAdapterNotImplementedError) Error() string {
	return fmt.Sprintf("routing: 后端能力适配器 %s 只有声明、尚未实现翻译（Adapt 未实现）", e.kind)
}

// ErrCapabilityAdapterNotImplemented 的可比较单值形式。
var ErrCapabilityAdapterNotImplemented = capabilityAdapterNotImplementedError{}
