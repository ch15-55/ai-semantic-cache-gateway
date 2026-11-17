// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 真正的网关准入——queue gate（后端等待队列）与 capacity gate
//       （在途 Token 预算 / 解码流槽位）分开维护、分开拒绝、分开计量，
//       并在全部候选都只是"被门挡住"时按配置给出压力最低的回退放行。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 三项预算一律来自 Config（M0），不得硬编码。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 门的名字

// 准入门与预算维度的稳定名字。
//
// 它们会作为 M2 的 `admission_gate_total{gate,dimension}` 标签值，
// **一旦发布就不得再改**：改了会打断时序数据。常量集中在 M7 定义、
// M2 只做字符串透传，是为了让"门叫什么"只有一个真相来源。
const (
	// GateQueue 是 queue gate：后端等待队列长度超预算。
	GateQueue = "queue"
	// GateCapacity 是 capacity gate：在途 Token 预算或解码流槽位超预算。
	GateCapacity = "capacity"

	// DimensionWaitingRequests 是 queue gate 观察的维度。
	DimensionWaitingRequests = "waiting_requests"
	// DimensionInflightTokens 是 capacity gate 的 Token 维度。
	DimensionInflightTokens = "inflight_tokens"
	// DimensionDecodeStreams 是 capacity gate 的流数维度。
	DimensionDecodeStreams = "decode_streams"
	// DimensionInflightRequests 是 capacity gate 的**按实例并发**维度。
	//
	// 它与 DimensionDecodeStreams 的区别是**计数口径**：后者只数已经收到首
	// Token 的流（decode 阶段），前者数**全部在途请求**（含首 Token 之前）。
	// 实验里关心的量（请求生命周期内的并发 `c_life`）对应的是**后者**：
	// 一个请求从被派发到结束，整段时间都占着一个槽位。
	DimensionInflightRequests = "inflight_requests"
	// DimensionConnections counts in-flight upstream requests. Idle pool sockets stay on M3.
	DimensionConnections = "connections"
)

// ---------------------------------------------------------------- 拒绝原因（共享契约）
//
// `AdmissionRejectReason` 是**准入被拒原因**的稳定枚举，owner 是 M7 准入
// （共享接口冻结 §0 / §3）。它与两个既有物件的分工必须分清：
//
//	FilterReason         M7 → M2 的 `backend_rejected_total{reason}` 标签值。
//	                     **既有字符串一字不得改**，只能新增取值。
//	AdmissionRejectReason 准入这一层的**语义分类**，供上层（m7-signals 的
//	                     `violation_reason`、`?explain=`、访问日志）消费。
//
// **为什么必须四值分开**：它们回答四个完全不同的问题——
//
//	请求数预算满  该削峰或换后端（流量整形）
//	Token 预算满  该扩容（容量）
//	解码槽位满    该加实例（并发度）
//	Token 速率满  该降注入速率（流量整形）
//
// 合并成一个 `admission_rejected` 之后，"这一轮到底该做哪一件事"
// 在任何一个指标面上都无法回答。
const (
	// AdmissionRejectNone 表示没有准入维度的拒绝。
	AdmissionRejectNone = ""
	// AdmissionRejectRequestBudget 是请求数（在途 / 等待中）预算被突破。
	AdmissionRejectRequestBudget = "admission_request_budget"
	// AdmissionRejectTokenBudget 是**输出 Token 工作量**预算被突破。
	AdmissionRejectTokenBudget = "admission_token_budget"
	// AdmissionRejectDecodeSlots 是解码流槽位预算被突破。
	AdmissionRejectDecodeSlots = "admission_decode_slots"
	// AdmissionRejectTokenRate 是每实例 Token 速率桶被取空。
	AdmissionRejectTokenRate = "admission_token_rate"
)

// AdmissionRejectReasonOf 把一次剔除/预留失败映射到准入拒绝原因。
//
// **纯函数、无状态**：它不改任何判定，只把已经发生的拒绝翻译成稳定枚举。
// 这样"请求数 vs Token 预算分开"这件事可以在不触碰任何既有
// `FilterReason` 字符串、不新增任何 M2 标签值的前提下被断言。
//
// 映射规则（按维度优先，维度缺失时退回原因）：
//
//	decode_streams     → admission_decode_slots
//	inflight_tokens    → admission_token_budget
//	inflight_requests  → admission_request_budget
//	waiting_requests   → admission_request_budget（等待位也是请求数预算）
//	ReasonTokenRate    → admission_token_rate
//	ReasonQueueGate    → admission_request_budget
//	ReasonCapacityGate → admission_token_budget（维度缺失时的兜底）
//	ReasonConcurrency  → admission_request_budget（全局并发上限）
func AdmissionRejectReasonOf(r Rejected) string {
	switch r.Dimension {
	case DimensionDecodeStreams:
		return AdmissionRejectDecodeSlots
	case DimensionInflightTokens:
		return AdmissionRejectTokenBudget
	case DimensionInflightRequests, DimensionWaitingRequests:
		return AdmissionRejectRequestBudget
	}
	switch r.Reason {
	case ReasonTokenRate:
		return AdmissionRejectTokenRate
	case ReasonQueueGate:
		return AdmissionRejectRequestBudget
	case ReasonCapacityGate:
		return AdmissionRejectTokenBudget
	case ReasonConcurrency:
		return AdmissionRejectRequestBudget
	}
	return AdmissionRejectNone
}

// AdmissionRejectReason 返回一次决策里**主要**的准入拒绝原因。
//
// 取第一个能被归类的剔除项：与 `dominantCapacityReason` 同一口径
// （先出现的候选就是评分首选附近的那一个），两处规则一致才不会出现
// "访问日志说 A、指标说 B"。
func (d *Decision) AdmissionRejectReason() string {
	if d == nil {
		return AdmissionRejectNone
	}
	for _, r := range d.Rejected {
		if reason := AdmissionRejectReasonOf(r); reason != AdmissionRejectNone {
			return reason
		}
	}
	return AdmissionRejectNone
}

// AdmissionRejectReasons 返回一次决策里出现过的**全部**准入拒绝原因（去重、保序）。
//
// 与 `AdmissionRejectReason()` 分开：后者回答"这一次主要被谁挡住"，
// 前者回答"这一次有哪几维预算同时告警"。把两者合成一个会让
// "只差一维"与"四维全满"看起来一样。
func (d *Decision) AdmissionRejectReasons() []string {
	if d == nil {
		return nil
	}
	seen := make(map[string]bool, 4)
	out := make([]string, 0, 4)
	for _, r := range d.Rejected {
		reason := AdmissionRejectReasonOf(r)
		if reason == AdmissionRejectNone || seen[reason] {
			continue
		}
		seen[reason] = true
		out = append(out, reason)
	}
	return out
}

// 回退策略名（`routing.admission.fallback`）。
const (
	// AdmissionFallbackOff 表示不做回退：全部候选被门挡住时按既有语义
	// 返回 ErrAllAtCapacity（M11 交给网关等待队列，最终 429/503）。
	// **这是默认值**，也是"OFF 面行为不变"的保证。
	AdmissionFallbackOff = "off"
	// AdmissionFallbackP2C 是 Power-of-Two-Choices：随机取两个被门挡住的
	// 候选，取压力（work/capacity）较小的那个放行。
	AdmissionFallbackP2C = "p2c"
	// AdmissionFallbackLeastPressure 是直接在全部被门挡住的候选里取压力最小者。
	AdmissionFallbackLeastPressure = "least_pressure"
)

// 回退路径写入 Decision.Strategy 的标签值。
const (
	strategyFallbackP2C           = "fallback_p2c"
	strategyFallbackLeastPressure = "fallback_least_pressure"
)

// ---------------------------------------------------------------- 配置

// AdmissionBudget 是**单个后端**独立维护的三项准入预算。
//
// 三项都为 0 表示该项不限制。三者合起来覆盖了请求在一个后端上的两个阶段：
//
//	max_waiting_requests  请求已发出、还没开始解码（排队 + prefill）
//	max_decode_streams    请求正在解码（并发槽位）
//	max_inflight_tokens   该后端上所有在途请求的 Token 工作量总和
//
// 为什么要分成三个而不是一个"并发上限"：三者的瓶颈与处置方式完全不同。
// 等待队列长意味着"该换一个后端或削峰"，Token 预算满意味着"该扩容"，
// 解码流满意味着"该加实例"。合成一个数之后，指标上无法回答"该做哪件事"。
type AdmissionBudget struct {
	// MaxInflightRequests 是该实例允许的**在途请求数**上限（0 = 不限制）。
	//
	// 它与 `routing.max_concurrency_per_instance` 是同一个量（请求数），
	// 区别只在**作用域**：后者对所有实例生效且只有一个值，前者**按实例**
	// 声明。
	//
	// **为什么必须有按实例的版本**：两个后端能承受的并发差一个数量级是常态。
	// 本机 Mock 就是最直接的例子——`tpotForCurrentLoad()` 在 `inflight ≤ 6`
	// 时精确返回 tpot、从 7 起按 `0.08/条` 放大（封顶 4×），因此
	// **"无放大"要求每台 ≤ 6**；但两台的实际负载分布完全不同（快节点吸走
	// 大部分长请求），用一个全局 32 等于把放大区间 `[7, 32]` 整个放开。
	// 反事实实测：把快节点的生命周期并发压回 ≤ 6，逐后端 P99 降幅从
	// `−0.9%~+9.2%` 跳到 **+25%** 以上。
	MaxInflightRequests int64 `yaml:"max_inflight_requests"`

	// MaxWaitingRequests 是该实例允许的等待中请求数上限（0 = 不限制）。
	//
	// "等待中"的口径见 waitingRequestsOf：优先用后端自报的队列深度，
	// 拿不到时用「网关侧在途数 − 正在解码的流数」。
	MaxWaitingRequests int64 `yaml:"max_waiting_requests"`

	// MaxInflightTokens 是该实例在途 Token 工作量的上限（0 = 不限制）。
	//
	// 它数的是 Token 而不是请求：一条 1024 Token 的请求与一条 32 Token 的
	// 请求对 decode 的占用差一个数量级，只按请求数限流挡不住它们。
	MaxInflightTokens int64 `yaml:"max_inflight_tokens"`

	// MaxDecodeStreams 是该实例允许的**解码流数**上限（0 = 不限制）。
	//
	// 语义就是"并发槽位"，但数的是**已经进入 decode 阶段**的流
	// （M11 在收到首 Token 时调 `StartDecode`），再加上尚未移交的预留。
	// 它与 `routing.max_concurrency_per_instance` 的区别是观察点不同：
	// 后者数"所有在途请求"，会在 prefill 阶段就挡住请求；前者只在
	// decode 阶段生效，配合 MaxWaitingRequests 分别约束两个阶段。
	MaxDecodeStreams int64 `yaml:"max_decode_streams"`

	// ReservedDecodeStreamsLong 是为 long / xlong 档**预留**的解码槽位数。
	//
	// 语义（只在 `MaxDecodeStreams > 0` 且本字段 > 0 时生效）：
	//
	//	long / xlong 档   生效槽位 = MaxDecodeStreams
	//	short / medium 档 生效槽位 = MaxDecodeStreams − ReservedDecodeStreamsLong
	//
	// **为什么需要它**（规范 §三 明确要求"long/xlong 需预留解码槽位"）：
	// 一条长请求一旦开始 decode 就占用槽位很久，而短请求到达更频繁。
	// 不预留时，一个被短请求持续填满的实例会把长请求全部挡在门外——
	// 症状是"长请求的 P99 比短请求高一个数量级，而实例看起来并不满"，
	// 因为挡住长请求的那些槽位全被短请求占着。
	//
	// 预留是**单向**的：它只收紧短档的额度，不改变长档的额度，
	// 也不新开一条准入路径（仍然走同一个 admissionVerdict / tryReserve）。
	ReservedDecodeStreamsLong int64 `yaml:"reserved_decode_slots_long"`
	// MaxConns limits in-flight upstream requests for this instance. 0 means unlimited.
	MaxConns int64 `yaml:"max_conns"`
}

// effectiveDecodeStreamLimit 返回某档位本次生效的解码流上限。
//
// 只有 long / xlong 档能用满预算，short / medium 档要先让出
// `ReservedDecodeStreamsLong` 个槽位。保留数被夹在 [0, MaxDecodeStreams)
// 之内：等于或超过上限会让短档的额度变成 0 或负数，等价于把短请求
// 全部关掉，而配置看上去只是"给长请求留一点余量"。
func effectiveDecodeStreamLimit(b AdmissionBudget, class OutputClass) int64 {
	if b.MaxDecodeStreams <= 0 {
		return 0
	}
	if b.ReservedDecodeStreamsLong <= 0 {
		return b.MaxDecodeStreams
	}
	if LaneOf(class) == LaneLong {
		return b.MaxDecodeStreams
	}
	reserved := b.ReservedDecodeStreamsLong
	if reserved >= b.MaxDecodeStreams {
		// 夹到"上限 − 1"而不是 0：给短档留一条流，避免一个配错的保留数
		// 让短请求彻底不可用（M0 会拒绝加载这种配置，这里是兜底）。
		reserved = b.MaxDecodeStreams - 1
	}
	return b.MaxDecodeStreams - reserved
}

// AdmissionConfig 是网关准入的配置，全部来自 M0 的 `routing.admission`。
//
// **`Enabled` 默认 false**：关闭时三个预算一次都不读、回退策略不生效，
// 选点、成本分与错误码与引入本项之前逐位一致。
type AdmissionConfig struct {
	// Enabled 是总开关。
	Enabled bool `yaml:"enabled"`

	// Default 是全部实例共用的三项预算。
	Default AdmissionBudget `yaml:"default"`

	// Overrides 是**按实例 ID** 覆盖的三项预算（未列出的字段沿用 Default）。
	//
	// 为什么必须支持按实例覆盖：三个预算是"这个后端能吃多少"的声明，
	// 而两个后端的规格本来就可以不同（本机 Mock 的 mock-a 是 8ms/Token、
	// mock-b 是 14ms/Token，能同时承受的并发流数差一倍以上）。只给一个
	// 全局数字，要么掐死快节点、要么压垮慢节点。
	Overrides map[string]AdmissionBudget `yaml:"overrides"`

	// Fallback 是"全部候选都被准入门挡住"时的处置：
	//
	//	off             不做回退（默认）：按既有语义返回 ErrAllAtCapacity，
	//	                由 M11 的网关等待队列接管（队列满 → 429 / 超时 → 503）
	//	p2c             随机取两个被挡住的候选，放行压力较小的那个
	//	least_pressure  在全部被挡住的候选里放行压力最小的那个
	//
	// **默认 off 是刻意的**。p2c / least_pressure 都会**绕过**准入门
	// （否则回退没有意义），也就是说它们允许预算被超出——这是一只
	// "宁可超出预算也不要 503"的泄压阀，是否要付这个代价必须由部署方
	// 显式声明，而不是由默认值替它决定。
	Fallback string `yaml:"fallback"`

	// Knee 是**按每个实例自己的服务曲线拐点**收紧准入预算的参数（默认关闭）。
	//
	// 为什么它必须挂在准入之下而不是另起一套：knee 只改**生效预算的推导**
	// （`effectiveAdmissionBudget`），判定仍然只发生在 `admissionVerdict`
	// （硬过滤读检查）与 `tryReserve`（原子判定）两处。做成第二套准入
	// 就是两个真相来源（禁止事项 24 的同一条理由）。
	//
	// 为什么不能把"全局 cap = N"当成 knee 的替代：两个实例的拐点本来就不同
	// （本机 Mock 的启动参数 tpot 8ms / 14ms、base 120 / 260），用一个全局
	// 常数要么掐死快节点、要么压垮慢节点。见 knee.go。
	Knee KneeConfig `yaml:"knee"`
}

// DefaultAdmissionConfig 返回准入的默认参数（**Enabled 为 false**）。
//
// 三项预算默认为 0（不限制），回退默认 off：即使有人只打开了 Enabled
// 而没有配任何预算，行为也与引入本项之前完全一致（因为没有一项预算会触发）。
func DefaultAdmissionConfig() AdmissionConfig {
	return AdmissionConfig{
		Enabled:   false,
		Default:   AdmissionBudget{},
		Overrides: nil,
		Fallback:  AdmissionFallbackOff,
		Knee:      DefaultKneeConfig(),
	}
}

// normalizeAdmissionConfig 收敛未配置的取值。
//
// 负数的预算没有意义（会让实例永久不可用），统一收敛到 0（不限制）。
// 未知的回退策略名收敛到 off：一个拼错的策略名若被静默当成某个回退，
// 压测结果就无法解释了——而 M0 的 Validate 会在加载阶段先拦一次。
func normalizeAdmissionConfig(a AdmissionConfig) AdmissionConfig {
	a.Default = normalizeAdmissionBudget(a.Default)
	if len(a.Overrides) > 0 {
		norm := make(map[string]AdmissionBudget, len(a.Overrides))
		for id, b := range a.Overrides {
			if strings.TrimSpace(id) == "" {
				continue
			}
			norm[id] = normalizeAdmissionBudget(b)
		}
		a.Overrides = norm
	}
	switch a.Fallback {
	case AdmissionFallbackOff, AdmissionFallbackP2C, AdmissionFallbackLeastPressure:
	default:
		a.Fallback = AdmissionFallbackOff
	}
	// knee 的参数逐字段兜底：只配了 `min_streams` 的部署不应该因此丢掉
	// 样本门槛与两个折算倍数（与 normalizeAdmissionBudget 同一约定）。
	a.Knee = normalizeKneeConfig(a.Knee)
	return a
}

func normalizeAdmissionBudget(b AdmissionBudget) AdmissionBudget {
	if b.MaxInflightRequests < 0 {
		b.MaxInflightRequests = 0
	}
	if b.MaxWaitingRequests < 0 {
		b.MaxWaitingRequests = 0
	}
	if b.MaxInflightTokens < 0 {
		b.MaxInflightTokens = 0
	}
	if b.MaxDecodeStreams < 0 {
		b.MaxDecodeStreams = 0
	}
	if b.ReservedDecodeStreamsLong < 0 {
		b.ReservedDecodeStreamsLong = 0
	}
	if b.MaxConns < 0 {
		b.MaxConns = 0
	}
	return b
}

// BudgetFor 返回某实例生效的三项预算（Default 被 Overrides 逐字段覆盖）。
//
// 逐字段覆盖而不是整体替换：只写了 max_decode_streams 的实例不应该因此
// 丢掉 Default 里的 Token 预算——那会让"我只改了一项"变成"另外两项被静默
// 取消限制"。这与 M12 装配各段路由配置的口径一致。
func (a AdmissionConfig) BudgetFor(instanceID string) AdmissionBudget {
	out := a.Default
	if len(a.Overrides) == 0 {
		return out
	}
	ov, ok := a.Overrides[instanceID]
	if !ok {
		return out
	}
	if ov.MaxInflightRequests > 0 {
		out.MaxInflightRequests = ov.MaxInflightRequests
	}
	if ov.MaxWaitingRequests > 0 {
		out.MaxWaitingRequests = ov.MaxWaitingRequests
	}
	if ov.MaxInflightTokens > 0 {
		out.MaxInflightTokens = ov.MaxInflightTokens
	}
	if ov.MaxDecodeStreams > 0 {
		out.MaxDecodeStreams = ov.MaxDecodeStreams
	}
	if ov.ReservedDecodeStreamsLong > 0 {
		out.ReservedDecodeStreamsLong = ov.ReservedDecodeStreamsLong
	}
	if ov.MaxConns > 0 {
		out.MaxConns = ov.MaxConns
	}
	return out
}

// AdmissionDescription 返回一句话描述生效形态，供启动日志确认。
//
// 存在的理由与 PoolDescription / QueueDescription 相同：本项的参数分散在
// 总开关、三项默认预算、按实例覆盖表与回退策略里，"这轮实验到底把哪台
// 压到了多少"必须能一眼确认，而不是回去逐字读 YAML。
func (a AdmissionConfig) AdmissionDescription() string {
	if !a.Enabled {
		return "off"
	}
	overrides := make([]string, 0, len(a.Overrides))
	for id := range a.Overrides {
		b := a.BudgetFor(id)
		overrides = append(overrides, fmt.Sprintf("%s(reqs=%d,wait=%d,tokens=%d,streams=%d)",
			id, b.MaxInflightRequests, b.MaxWaitingRequests, b.MaxInflightTokens, b.MaxDecodeStreams))
	}
	// 排序后再拼接：map 遍历顺序随机，不排序会让同一次实验的两条启动日志
	// 看起来不一样，事后比对时会被误判成"配置变了"。
	sort.Strings(overrides)
	ov := "none"
	if len(overrides) > 0 {
		ov = strings.Join(overrides, " ")
	}
	return fmt.Sprintf(
		"on(default(reqs=%d,wait=%d,tokens=%d,streams=%d), overrides=%s, fallback=%s, knee=%s)",
		a.Default.MaxInflightRequests, a.Default.MaxWaitingRequests, a.Default.MaxInflightTokens,
		a.Default.MaxDecodeStreams, ov, a.Fallback, a.Knee.KneeDescription())
}

// ---------------------------------------------------------------- 判定

// admissionObservation 是一次准入判定读到的三个量。
//
// 单独打包是为了让"判定"与"计量"用同一份读数：指标里的 waiting/streams
// 与真正决定剔除的那两个数必须是同一时刻的同一份值，否则
// "为什么这台被挡了"在指标上无法复现。
type admissionObservation struct {
	// InflightRequests 是全部在途请求数（含未提交预留、含首 Token 之前）。
	InflightRequests int64
	WaitingRequests  int64
	InflightTokens   int64
	DecodeStreams    int64
}

// observeAdmission 读某实例的三个准入量。
//
// reserved 是调度器侧**未提交的预留**（并发名额与 Token 工作量两项），
// 必须加进去：硬过滤读到的是**读**，而一批几乎同时到达的请求会同时读到
// "还没到预算"，然后一起把工作量灌进去——这正是禁止事项 12 在准入维度上
// 的形态。
func (s *Scheduler) observeAdmission(v registry.InstanceView) admissionObservation {
	waiting, _ := waitingRequestsOf(v)
	reserved := s.reservedFor(v.ID)
	streams := v.Signals.ActiveDecode
	// 与 effectiveInflight / effectiveTokensInflight 同一口径：能拿到
	// 实时值就用实时值，快照可能已经过期，而"槽位是不是刚好满了"
	// 对一批并发决策来说是同一时刻的同一个答案。
	if s.reg != nil {
		if inst := s.reg.Get(v.ID); inst != nil {
			streams = inst.ActiveDecode()
		}
	}
	if streams < 0 {
		streams = 0
	}
	streams += int64(reserved)
	return admissionObservation{
		InflightRequests: s.effectiveInflight(v),
		WaitingRequests:  int64(waiting),
		InflightTokens:   s.effectiveTokensInflight(v),
		DecodeStreams:    streams,
	}
}

// admissionVerdict 判定某实例是否被准入门剔除。
//
// 返回的顺序是 (原因, 说明, 门的名字, 预算维度, 是否剔除)。
// **门的名字与维度必须与原因一起返回**：调用方要把它们写进
// `Rejected.Gate` / `Rejected.Dimension` 供 M2 分开计量，
// 让调用方从 Detail 字符串里反推门名是"用字符串当接口"，必然漂移。
//
// budget 由调用方给出（已折进动态并发控制器收紧后的槽位）：把"生效预算"
// 的计算放在调用方，是为了让硬过滤的**读检查**与 `tryReserve` 的**原子判定**
// 用同一份预算——两处各自算一遍必然分叉，而分叉的症状是
// "过滤时说它还装得下、预留时又说装不下"。
//
// 判定顺序是 queue gate **在前**、capacity gate 在后：
// 等待队列已经超预算意味着"连排都排不进去了"，此时再去看 decode 槽位
// 得到的结论没有额外信息，而先判 queue 能让"该削峰还是该扩容"这个
// 问题在指标上只落到一个门上。
//
// class 是本次请求的输出长度档位，只影响**解码流槽位**这一维：
// long / xlong 用满 `max_decode_streams`，short / medium 先让出
// `reserved_decode_slots_long` 个（见 effectiveDecodeStreamLimit）。
// 其余三维与档位无关。
func (s *Scheduler) admissionVerdict(
	v registry.InstanceView,
	cfg Config,
	budget AdmissionBudget,
	class OutputClass,
) (FilterReason, string, string, string, bool) {
	obs := s.observeAdmission(v)

	// 按实例并发放在最前：它是"这台还能不能接"最直接的一条物理约束，
	// 而且计数口径（全部在途请求）与实验里关心的 c_life 完全对应。
	if budget.MaxInflightRequests > 0 && obs.InflightRequests >= budget.MaxInflightRequests {
		return ReasonConcurrency, fmt.Sprintf(
				"capacity gate：在途请求 %d 已达该实例并发上限 %d",
				obs.InflightRequests, budget.MaxInflightRequests),
			GateCapacity, DimensionInflightRequests, true
	}
	if budget.MaxConns > 0 && obs.InflightRequests >= budget.MaxConns {
		return ReasonCapacityGate, fmt.Sprintf(
				"capacity gate：在途连接 %d 已达该实例上限 %d",
				obs.InflightRequests, budget.MaxConns),
			GateCapacity, DimensionConnections, true
	}
	if budget.MaxWaitingRequests > 0 && obs.WaitingRequests >= budget.MaxWaitingRequests {
		return ReasonQueueGate, fmt.Sprintf(
				"queue gate：等待中请求 %d 已达该实例上限 %d（后端队列已排满）",
				obs.WaitingRequests, budget.MaxWaitingRequests),
			GateQueue, DimensionWaitingRequests, true
	}
	if budget.MaxInflightTokens > 0 && obs.InflightTokens >= budget.MaxInflightTokens {
		return ReasonCapacityGate, fmt.Sprintf(
				"capacity gate：在途 Token 工作量 %d 已达该实例预算 %d",
				obs.InflightTokens, budget.MaxInflightTokens),
			GateCapacity, DimensionInflightTokens, true
	}
	if limit := effectiveDecodeStreamLimit(budget, class); limit > 0 && obs.DecodeStreams >= limit {
		detail := fmt.Sprintf(
			"capacity gate：解码流 %d 已达该实例槽位上限 %d", obs.DecodeStreams, limit)
		if limit != budget.MaxDecodeStreams {
			// 短档让出保留槽位时把两个数都写出来：只说"上限 4"会让
			// 看到配置里写着 6 的人以为配置没生效。
			detail = fmt.Sprintf(
				"capacity gate：解码流 %d 已达 %s 档生效槽位 %d（上限 %d − 为长请求保留 %d）",
				obs.DecodeStreams, class.String(), limit,
				budget.MaxDecodeStreams, budget.ReservedDecodeStreamsLong)
		}
		return ReasonCapacityGate, detail, GateCapacity, DimensionDecodeStreams, true
	}
	return "", "", "", "", false
}

// effectiveAdmissionBudget 返回某实例本次**生效**的三项准入预算。
//
// 它把三个来源合成为一份预算，供硬过滤与原子预留共用：
//
//	配置预算（`routing.admission`，按实例覆盖后的值）
//	动态并发控制器（AIMD）当前收敛到的槽位
//	尾保护态（把槽位压到当前在途水平 ⇒ 不再放行新请求）
//
// 三者取**较小者**：配置是部署方声明的硬上限，控制器只应在它之内收紧；
// 尾保护是控制器里更强的一档。反过来（控制器能放宽到配置之上）会让
// "我配了 6、实际跑到 20"这种无法解释的状态出现。
//
// gateActive 报告是否**有任何**一层在约束：三层全关时返回 false，
// 调用方据此完全跳过准入门——这是"OFF 面逐位一致"的实现保证。
func (s *Scheduler) effectiveAdmissionBudget(
	v registry.InstanceView,
	cfg Config,
	now time.Time,
	advance bool,
) (AdmissionBudget, controlVerdict, bool) {
	// 先把配置预算取出来，作为控制器的工作区间上限传进去（§ controlObserve
	// 的 streamCap 说明：不传就会与生效预算脱节）。
	configured := cfg.Admission.BudgetFor(v.ID)

	// knee（第 5 步）：把**这个实例自己的**服务曲线拐点折进三项预算。
	//
	// 关闭时这一段一次都不读（kneeEnabled 为 false ⇒ kneeLimit 保持 0、
	// streamCap 就是配置值），因此选点、成本分与错误码与引入本项之前
	// 逐位一致——与 queue / capacity / fair_share 的兼容性约定同构。
	kneeActive := s.kneeEnabled(cfg)
	var kneeLimit int64
	if kneeActive {
		limit, _, _ := s.kneeStreamLimit(v, cfg)
		kneeLimit = effectiveKneeStreamLimit(limit, configured.MaxDecodeStreams, cfg.Admission.Knee)
	}

	// 控制器的工作区间上限必须同时受配置与 knee 约束：只传配置值会让
	// AIMD 的内部槽位涨到 knee 之上（"内部值 64、生效值 4"的脱节形态）。
	streamCap := configured.MaxDecodeStreams
	if kneeActive && (streamCap <= 0 || kneeLimit < streamCap) {
		streamCap = kneeLimit
	}
	cv := s.controlObserveWithKnee(v, cfg, now, advance, streamCap, kneeLimit)
	gateActive := cfg.Admission.Enabled || cv.Enabled
	if !gateActive {
		return AdmissionBudget{}, cv, false
	}
	budget := configured
	if cv.Enabled {
		// 传进 streamCap 之后 cv.Slots 已经 ≤ configured.MaxDecodeStreams，
		// 这个 min 现在是恒等变换——保留它是为了让"生效预算只有一个来源"
		// 这件事在代码上仍然显式可见（而不是靠"上游一定夹过"的隐含前提）。
		budget.MaxDecodeStreams = cv.effectiveStreamBudget(budget.MaxDecodeStreams)
		// A queue-feedback slot covers the entire upstream request, including
		// prefill. Decode-only limits would admit a burst before StartDecode.
		if queueAdaptiveEnabled(cfg) && (budget.MaxInflightRequests <= 0 || cv.Slots < budget.MaxInflightRequests) {
			budget.MaxInflightRequests = cv.Slots
		}
	}
	if kneeActive {
		// 三项预算**分离**地由 knee 推导，各自保留独立上限与独立拒绝原因：
		//
		//	请求数       在途请求数（knee × request_factor）
		//	Token 工作量 long / xlong 按**预计 decode token** 计费
		//	              （knee × tokens_per_stream）
		//	解码流槽位   knee（夹在配置上限与地板之间）
		//
		// 三项不合并成"一个准入预算"：它们回答的是三个不同的问题
		// （还能排进几条 / 还能压多少工作量 / 还能开几条流），
		// 合并之后指标上再也无法回答"这一轮到底该做哪件事"。
		budget = kneeBudgetFor(budget, kneeLimit, cfg.Admission.Knee)
	}
	// 三层都关或全为"不限制"时仍然跳过：`max_decode_streams` 被控制器
	// 收紧成 0 是不可能的（下界 >= 1），因此这里的判断只处理
	// "只开了控制器但控制器没给出槽位"这种构造异常。
	if budget.MaxInflightRequests <= 0 && budget.MaxWaitingRequests <= 0 &&
		budget.MaxInflightTokens <= 0 && budget.MaxDecodeStreams <= 0 && budget.MaxConns <= 0 {
		return AdmissionBudget{}, cv, false
	}
	return budget, cv, true
}

// EffectiveAdmissionBudgetFor 返回某实例本次**生效**的准入预算（只读诊断口）。
//
// 存在的理由与 AdmissionSnapshot 相同：knee 之后"生效预算"由配置、控制器
// 与拐点三层合成，"验收要求里说的每个实例各自的槽位上限是多少"必须能
// 直接读出来，而不是从拒绝明细里反推。advance=false ⇒ **不推进**任何
// 控制器状态机（诊断不得改变被诊断的系统）。
func (s *Scheduler) EffectiveAdmissionBudgetFor(instanceID string) (AdmissionBudget, bool) {
	if s == nil || s.reg == nil {
		return AdmissionBudget{}, false
	}
	s.mu.Lock()
	cfg := s.cfg
	s.mu.Unlock()
	inst := s.reg.Get(instanceID)
	if inst == nil {
		return AdmissionBudget{}, false
	}
	budget, _, active := s.effectiveAdmissionBudget(inst.Snapshot(), cfg, time.Now(), false)
	return budget, active
}

// ---------------------------------------------------------------- 回退

// admissionFallback 在"全部候选都只是被准入门挡住"时选一个放行对象。
//
// 返回 (选中实例, 它的容量读数, 是否成功)。pressure 用的是与容量感知评分
// 同一个函数 capacityScoreOf：**同一批候选的压力必须在同一个口径下比较**，
// 另起一套"压力"定义等于在同一个决策里混用两个准则。
//
// 注意本函数**不写任何状态**（不推进 EWMA、不推进 KV 迟滞、不预留）：
// 真正放行由调用方走 tryReserve 完成，判定与预留必须分开，
// 否则"判定通过了但预留失败"会留下一次无法解释的代价。
func (s *Scheduler) admissionFallback(
	views []registry.InstanceView,
	stats registry.ClusterStats,
	cfg Config,
) (registry.InstanceView, capacityWork, bool) {
	if len(views) == 0 {
		return registry.InstanceView{}, capacityWork{}, false
	}

	type item struct {
		view registry.InstanceView
		work capacityWork
	}
	items := make([]item, 0, len(views))
	for _, v := range views {
		items = append(items, item{view: v, work: s.capacityScoreOf(v, stats, cfg.Capacity, false)})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].work.Score < items[j].work.Score })

	if cfg.Admission.Fallback == AdmissionFallbackP2C && len(items) > 2 {
		// Power-of-Two-Choices：随机取两个，取压力较小者。
		//
		// 它比"直接取全局最小"更抗拥塞：全局最小要求读到全集群的准确压力，
		// 而压力是带噪声的观测；只比较两个随机样本时，噪声不会系统性地
		// 把流量引向同一个节点（这正是 p2c 在负载均衡里的原始动机）。
		s.mu.Lock()
		i := s.rnd.Intn(len(items))
		j := s.rnd.Intn(len(items) - 1)
		if j >= i {
			j++
		}
		s.mu.Unlock()
		a, b := items[i], items[j]
		if b.work.Score < a.work.Score {
			a = b
		}
		return a.view, a.work, true
	}
	return items[0].view, items[0].work, true
}

// ---------------------------------------------------------------- 状态

// AdmissionSnapshot 返回各实例当前的三个准入量，供诊断与测试观察。
//
// 与 ReservedSnapshot / TokenBucketSnapshot 同一用途：准入量是
// "读数 → 判定 → 预留"三步之间的输入，一旦哪一步读错了口径，
// 症状是"实例被无理由地挡在门外"——把它读出来，这类问题就从
// "看不见"变成"一眼可见"。
func (s *Scheduler) AdmissionSnapshot() map[string]admissionObservation {
	out := make(map[string]admissionObservation)
	if s == nil || s.reg == nil {
		return out
	}
	for _, v := range s.reg.AllInstances() {
		out[v.ID] = s.observeAdmission(v)
	}
	return out
}
