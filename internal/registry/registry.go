// --- 模块边界声明 ---
// 模块: M4 实例注册与熔断 (internal/registry/)
// 职责 实例注册、装配和查询。
//       并向调度器提供一致快照。只提供事实，不替调度器做决策。
// 允许修改: 本文件、internal/registry/ 下的文件。
// 禁止修改: 其他模块只读 Signals / InstanceView / ClusterStats 快照；
//           写入口只有本包记录方法（OnRequestEnd 等），不得直接改写实例状态。
// 接口文档: docs/interfaces/registry.md
// 改接口时必须同步: docs/interfaces/registry.md 与 docs/interfaces/metrics.md（GPUUsage 量纲）
// ---

// Package registry 维护后端模型实例的注册信息与运行状态。
//
// 职责边界（对应任务书 7.1 的"治理层"）：
//   - 保存实例的静态配置（地址、权重、上下文上限）；
//   - 维护实例的动态状态（健康、熔断、实时负载信号）；
//   - 为调度器提供"可读的一致快照"，但**不替调度器做决策**。
//
// 之所以把状态收敛到一处而不是散落在调度器里：调度器需要同时看到健康、
// 负载和熔断三类信息才能做硬过滤，分散保存必然导致某处读到过期状态。
package registry

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/config"
)

// Instance 是一个后端实例的完整状态。
type Instance struct {
	ID                 string
	Model              string
	URL                string
	apiKey             string
	BackendModel       string
	Role               config.EndpointRole
	Revision           string
	IdentityGeneration uint64
	Weight             int
	MaxCtx             int

	// longOutputTokens 是"长输出请求"的判定阈值（输出 Token 数）。
	//
	// 它决定 LongRequestRatio 的含义，因此与 alpha 一样属于**必须来自
	// 配置**的参数，而不是散落在比较逻辑里的魔法数字。
	longOutputTokens int

	// instantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数（来自配置）。
	//
	// 它与 ewmaAlpha 分开：瞬时值的更新频率高一个数量级（每 N 块或每 T 毫秒
	// 一次，而不是每请求一次），用过重的平滑会让"实时"名不副实。
	instantTPOTAlpha float64
	// tpotWindow 是"连续多个窗口 TPOT 恶化"所用的观测窗口长度（来自配置）。
	tpotWindow int

	// fallbackChunkTokens 是"输出块 → 输出 Token"的兜底折算系数（来自配置）。
	// 0 表示不做折算（不写单位正确的那一份瞬时 TPOT）。
	fallbackChunkTokens float64

	mu          sync.RWMutex
	routingView atomic.Pointer[InstanceView]
	liveWork    atomic.Pointer[liveWorkSnapshot]

	// 健康探测状态
	healthy bool
	// lastProbeErr 记录最近一次探测失败原因，用于日志与看板。
	lastProbeErr string
	// consecutiveFailures 是连续失败次数，达到阈值触发熔断。
	consecutiveFailures int
	// consecutiveSuccesses 是半开状态下的连续成功次数。
	consecutiveSuccesses int

	// 熔断器
	breaker        BreakerState
	breakerTracker *breakerStateTracker
	// openedAt 是熔断打开的时刻，用于计算冷却时间。
	openedAt         time.Time
	breakerOpens     int
	probeOnly        bool
	outlier          *outlierHistory
	outlierSlowVotes [outlierInputBands]outlierSlowVote
	outlierTTFTLimit float64
	inferenceProbe   *InferenceProbe

	// 负载信号
	signals Signals

	// 统计
	healthyEjections int64
	totalRequests    int64
	totalFailures    int64
	capacityLedger   *capacityLedger
}

// InstanceView 是 Instance 的一致性只读快照。
//
// 调度器只读快照而不是直接读 Instance，避免在打分过程中实例状态被
// 采集协程并发修改，导致同一次决策里各项信号来自不同时刻。
type InstanceView struct {
	Capacity           *CapacityObservation `json:"capacity_observation,omitempty"`
	capacityLedger     *capacityLedger
	ID                 string
	Model              string
	URL                string
	apiKey             string
	BackendModel       string
	Role               config.EndpointRole `json:"role,omitempty"`
	Revision           string
	IdentityGeneration uint64
	Weight             int
	MaxCtx             int
	Healthy            bool
	Breaker            BreakerState
	ProbeOnly          bool
	ProbeInFlight      bool
	Signals            Signals
	LastErr            string
	Total              int64
	Failures           int64
	HealthyEjections   int64
	// CapturedAt is the instant the read-only signal snapshot was copied.
	// It is evidence metadata only and is never consumed by routing scores.
	CapturedAt time.Time
}

// APIKey returns the credential captured with this instance's URL.
func (v InstanceView) APIKey() string { return v.apiKey }

// Snapshot 返回实例的一致性快照。
func (in *Instance) Snapshot() InstanceView {
	return in.snapshotWithHistory(nil, 0)
}

// snapshotWithHistory copies disjoint, capacity-limited windows into one arena
// owned by this batch. Neither live state nor another view can be mutated by
// changing or appending to a returned history slice.
func (in *Instance) snapshotWithHistory(history *[]float64, instances int) InstanceView {
	in.mu.RLock()
	defer in.mu.RUnlock()
	view := in.viewLocked()
	view.Signals.RecentTPOTMS = copyTPOTHistory(view.Signals.RecentTPOTMS, history, instances)
	view.Capacity = view.capacityLedger.snapshot()
	view.CapturedAt = time.Now()
	return view
}

func copyTPOTHistory(window []float64, history *[]float64, instances int) []float64 {
	if len(window) == 0 {
		return window
	}
	if history == nil {
		result := make([]float64, len(window))
		copy(result, window)
		return result
	}
	if *history == nil {
		*history = make([]float64, 0, instances*len(window))
	}
	start := len(*history)
	*history = append(*history, window...)
	end := len(*history)
	return (*history)[start:end:end]
}

func (in *Instance) viewLocked() InstanceView {
	return InstanceView{
		capacityLedger:     in.capacityLedger,
		ID:                 in.ID,
		Model:              in.Model,
		URL:                in.URL,
		apiKey:             in.apiKey,
		BackendModel:       in.BackendModel,
		Role:               in.Role,
		Revision:           in.Revision,
		IdentityGeneration: in.IdentityGeneration,
		Weight:             in.Weight,
		MaxCtx:             in.MaxCtx,
		Healthy:            in.healthy,
		Breaker:            in.breaker,
		ProbeOnly:          in.probeOnly,
		ProbeInFlight:      in.inferenceProbe != nil,
		Signals:            in.signals,
		LastErr:            in.lastProbeErr,
		Total:              in.totalRequests,
		Failures:           in.totalFailures,
		HealthyEjections:   in.healthyEjections,
	}
}

// Registry 是全部实例的注册中心。
type Registry struct {
	breakerTracker     *breakerStateTracker
	capacityClock      *capacityClock
	mu                 sync.RWMutex
	routingIndex       atomic.Pointer[routingIndex]
	topologyEpoch      atomic.Uint64
	byModel            map[string][]*Instance
	byID               map[string]*Instance
	modelCfg           map[string]config.ModelConfig
	identityGeneration uint64
	// ewmaAlpha 是 EWMA 平滑系数，来自配置（routing.ewma_alpha）。
	ewmaAlpha float64
	// longOutputTokens 是长输出请求判定阈值，来自配置
	// （collector.long_output_tokens），由 New 兜底。
	longOutputTokens int
	// instantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数，来自配置
	// （routing.progress.instant_alpha），由 New 兜底。
	instantTPOTAlpha float64
	// tpotWindow 是 TPOT 观测窗口长度，来自配置
	// （routing.progress.tpot_window），由 New 兜底。
	tpotWindow int
	// fallbackChunkTokens 是"输出块 → 输出 Token"的兜底折算系数，来自配置
	// （routing.progress.fallback_tokens_per_chunk）。0 表示不做折算。
	fallbackChunkTokens float64
}

// DefaultLongOutputTokens 是"长输出请求"判定阈值的默认值（输出 Token 数）。
//
// 取 256 的理由：它同时是长输出压测的目标长度，用它作为"长请求"的门槛，
// 可以让"长请求占比"这个信号与压测口径直接对齐——压测把输出拉到 256 时，
// LongRequestRatio 应当接近 1，这是一个可自检的一致性。
const DefaultLongOutputTokens = 256

// DefaultInstantTPOTAlpha 是瞬时 TPOT 的默认 EWMA 平滑系数。
//
// 取 0.3 而不是与 EWMA TTFT / EWMA TPOT 相同的 0.2：瞬时 TPOT 的观测窗口
// 是"每 N 个输出块或每 T 毫秒"（默认 16 块 / 500ms），比"每请求一次"
// 密得多。同样的 alpha 在高频采样下反应偏慢，会让"实时"退化成"略快一点"。
//
// 它仍然不是"不平滑"：瞬时窗口里的原始 TPOT 抖动很大（首块、批大小变化、
// 网络抖动），不平滑会让调度在实例之间来回跳。
const DefaultInstantTPOTAlpha = 0.3

// DefaultTPOTWindow 是"连续多个窗口 TPOT 恶化"判定的默认窗口长度。
//
// 取 8：默认的进度上报口径是每 16 个输出块一次，8 个窗口约覆盖 128 个
// 输出块的观测——足够把单次抖动与"持续变慢"区分开，又不至于迟钝到
// 一个已经明显退化的实例仍被当成正常。
const DefaultTPOTWindow = 8

// Options 是注册中心的构造参数。
type Options struct {
	// ObserveBreakerTransition must not call back into the registry or scheduler.
	ObserveBreakerTransition func(BreakerTransition)
	CapacityObserverEnabled  bool
	// EWMAAlpha 是 EWMA 平滑系数，取值范围 (0,1)。越大越贴近瞬时值。
	// 默认 0.2 表示新样本占 20% 权重，能在"反应快"与"不抖动"之间取得平衡。
	EWMAAlpha float64
	// LongOutputTokens 是长输出请求的判定阈值（输出 Token 数）。
	// 非法值（<=0）回落 DefaultLongOutputTokens。
	//
	// 它由调用方（M12）从 collector.long_output_tokens 读出后传入；
	// 与熔断阈值一样，阈值不保存在本模块的常量里由调用方决定。
	LongOutputTokens int
	// InstantTPOTAlpha 是瞬时 TPOT 的 EWMA 平滑系数，取值 (0,1)。
	// 非法值（<=0 或 >=1）回落 DefaultInstantTPOTAlpha。
	//
	// 与 LongOutputTokens 一样由调用方（M12）从 routing.progress.instant_alpha
	// 读出后传入：平滑强度改变的是**信号口径**，不该藏在实现里。
	InstantTPOTAlpha float64
	// TPOTWindow 是"连续多个窗口 TPOT 恶化"判定所用的观测窗口长度。
	// 非法值（<=0）回落 DefaultTPOTWindow。
	TPOTWindow int

	// FallbackTokensPerChunk 是"输出块 → 输出 Token"的兜底折算系数，
	// 只在**拿不到流末 usage** 时用于把块口径的瞬时 TPOT 折算成 Token 口径。
	//
	// 由调用方（M12）从 `routing.progress.fallback_tokens_per_chunk` 读出后传入。
	// 0（默认）表示**不做折算**：此时不写单位正确的那一份信号，
	// `estimated_completion` 继续用块口径的瞬时值——与引入 M6 修正之前一致。
	FallbackTokensPerChunk float64
}

// New 依据配置构建注册中心。
func New(cfg *config.Config, opts Options) *Registry {
	alpha := opts.EWMAAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	longTokens := opts.LongOutputTokens
	if longTokens <= 0 {
		longTokens = DefaultLongOutputTokens
	}

	instantAlpha := opts.InstantTPOTAlpha
	if instantAlpha <= 0 || instantAlpha >= 1 {
		instantAlpha = DefaultInstantTPOTAlpha
	}

	tpotWindow := opts.TPOTWindow
	if tpotWindow <= 0 {
		tpotWindow = DefaultTPOTWindow
	}

	r := &Registry{
		breakerTracker:      &breakerStateTracker{models: make(map[string]map[*Instance]servingState), observe: opts.ObserveBreakerTransition},
		capacityClock:       newCapacityClock(opts.CapacityObserverEnabled),
		byModel:             make(map[string][]*Instance),
		byID:                make(map[string]*Instance),
		modelCfg:            make(map[string]config.ModelConfig),
		ewmaAlpha:           alpha,
		longOutputTokens:    longTokens,
		instantTPOTAlpha:    instantAlpha,
		tpotWindow:          tpotWindow,
		fallbackChunkTokens: opts.FallbackTokensPerChunk,
	}

	for _, m := range cfg.Models {
		r.modelCfg[m.Name] = m
		for _, e := range m.Endpoints {
			// 走与运行时新增相同的构造路径。
			//
			// 这里原本有一份重复的构造代码，直接写 MaxCtx: m.MaxContext。
			// 重复的代价是两条路径会悄悄分叉：给 EndpointConfig 加上
			// 实例级 max_context 之后，**运行时新增**的实例会用实例级容量，
			// 而**启动时加载**的实例仍用模型级容量——同一个配置项在两条
			// 路径上行为不同，属于最难排查的一类不一致。
			inst := r.newInstance(e, m)
			r.byModel[m.Name] = append(r.byModel[m.Name], inst)
			r.byID[e.ID] = inst
			r.breakerTracker.attach(inst)
		}
	}
	r.topologyEpoch.Add(1)
	r.publishRoutingIndexLocked()
	return r
}

// Models 返回全部已注册的模型名。
func (r *Registry) Models() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.byModel))
	for k := range r.byModel {
		out = append(out, k)
	}
	return out
}

// ModelConfig 返回模型的静态配置。
func (r *Registry) ModelConfig(model string) (config.ModelConfig, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	m, ok := r.modelCfg[model]
	return m, ok
}

// Instances 返回某模型下全部实例的快照。
func (r *Registry) Instances(model string) []InstanceView {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := r.byModel[model]

	out := make([]InstanceView, 0, len(list))
	var history []float64
	for _, in := range list {
		out = append(out, in.snapshotWithHistory(&history, len(list)))
	}
	return out
}

// AllInstances 返回全部实例的快照，供 /metrics 与调试接口使用。
func (r *Registry) AllInstances() []InstanceView {
	r.mu.RLock()
	ids := make([]string, 0, len(r.byID))
	for id := range r.byID {
		ids = append(ids, id)
	}
	r.mu.RUnlock()

	out := make([]InstanceView, 0, len(ids))
	for _, id := range ids {
		if in := r.Get(id); in != nil {
			out = append(out, in.Snapshot())
		}
	}
	return out
}

// Get 按 ID 取实例。
func (r *Registry) Get(id string) *Instance {
	epoch := r.topologyEpoch.Load()
	if index := r.routingIndex.Load(); index != nil && epoch%2 == 0 && r.topologyEpoch.Load() == epoch {
		return index.byID[id]
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byID[id]
}

// EWMAAlpha 返回配置的平滑系数。
func (r *Registry) EWMAAlpha() float64 { return r.ewmaAlpha }

// String 便于日志输出实例状态。
func (v InstanceView) String() string {
	return fmt.Sprintf("%s(model=%s healthy=%v breaker=%s inflight=%d ttft=%.1fms err=%.3f)",
		v.ID, v.Model, v.Healthy, v.Breaker, v.Signals.Concurrency,
		v.Signals.EWMATTFTMS, v.Signals.EWMAErrorRate)
}

// OnRequestDecodeUnit 是 OnRequestDecode 的**单位修正版**：除了原有的两项
// 观测（TPOT EWMA、长请求占比），额外把块口径的瞬时 TPOT 折算成
// **毫秒/输出 Token**，写入 InstantTPOTTokenMS 一族。
//
// # 它修的是什么
//
// `Signals.InstantTPOTMS` 的单位是**毫秒/输出块**，而块大小由后端决定
// （本机 Mock 是 `step = len(runes)/completionTokens + 1`），逐档相差约
// 10 倍 ⇒ **同一个实例、同一时刻的瞬时 TPOT 取决于在跑的是哪一档请求**。
// `estimated_completion` 把它当首选信号，于是排序键本身带上了档位尺度。
//
// **既有信号的语义一字未改**：`estimated_completion` 之外的策略一次都不读
// 新字段；读新字段的那条路只在它**有效**时才用（见 M7 的 pickInstantTPOT），
// 因此拿不到 usage 也不会退化。
//
// # 折算口径
//
//	实测：factor = 本次已生成块数 / (输出 Token 数 − 1)   ← 流末 usage 给出
//	折算：factor = fallbackTokensPerChunk 的倒数            ← 配置给出，标记 Derived
//
// generatedChunks 与 completionTokens 都 > 0 且 completionTokens > 1 时走实测；
// 否则若 fallbackTokensPerChunk > 0 走折算；两者都不成立时**不写新信号**
// （把未知当成 0 会让该实例看起来"每 Token 零耗时"，方向危险）。
func (in *Instance) OnRequestDecodeUnit(
	alpha float64,
	tpotMS float64,
	completionTokens int,
	generatedChunks int64,
	fallbackTokensPerChunk float64,
) {
	// 先跑原有的两项观测：单位修正**不改**既有口径，只是在它之上多记一份。
	in.OnRequestDecode(alpha, tpotMS, completionTokens)

	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	in.mu.Lock()
	defer in.mu.Unlock()
	s := &in.signals

	// 块口径的瞬时值必须存在且新鲜，否则没有可折算的源。
	if s.InstantTPOTSamples <= 0 || s.InstantTPOTMS <= 0 {
		return
	}

	blockTPOT := s.InstantTPOTMS
	factor := 0.0
	derived := false
	switch {
	case completionTokens > 1 && generatedChunks > 0:
		// 实测：块/Token 比值。
		factor = float64(generatedChunks) / float64(completionTokens-1)
	case fallbackTokensPerChunk > 0:
		// 折算：假定 1 个块 = fallbackTokensPerChunk 个 Token ⇒
		// 毫秒/Token = 毫秒/块 × (块/Token) = 毫秒/块 ÷ fallbackTokensPerChunk。
		if fallbackTokensPerChunk > 0 {
			factor = 1.0 / fallbackTokensPerChunk
			derived = true
		}
	}
	if factor <= 0 {
		return
	}

	tokenTPOT := blockTPOT * factor
	if tokenTPOT <= 0 {
		return
	}
	if s.InstantTPOTTokenSamples == 0 {
		// 首个样本直接作初值，与其余四路 EWMA 的处理一致。
		s.InstantTPOTTokenMS = tokenTPOT
	} else {
		s.InstantTPOTTokenMS = alpha*tokenTPOT + (1-alpha)*s.InstantTPOTTokenMS
	}
	s.InstantTPOTTokenSamples++
	s.InstantTPOTTokenAt = time.Now()
	// Derived 表示**本次样本**是否来自折算；它是"这一个样本的可信度"，
	// 不是"整条序列的可信度"（序列里混着两种样本时，最后一次为准）。
	s.InstantTPOTTokenDerived = derived
	s.UpdatedAt = time.Now()
	in.publishRoutingLocked()
}
