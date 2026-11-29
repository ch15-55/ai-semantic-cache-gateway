// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责 Scheduler 的装配、生命周期和选点归还入口。
//       本模块是"选哪个实例"这一决策的唯一权威。
// 允许修改: 本文件、internal/routing/ 下的文件、config/*.yaml 中的 routing 段。
// 禁止修改: 其他模块不得复制过滤或评分规则；权重与门控默认值变更必须走接口文档。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

// Package routing 实现两阶段调度：硬过滤 + 多因子成本评分。
//
// 设计依据（任务书 8.1）：
//
//	第一阶段 HardFilter：剔除模型/版本不匹配、健康检查失败、熔断打开、
//	                     上下文容量不足、已达并发上限的实例；
//	第二阶段 Cost 评分：对候选实例计算成本，取最低分；分差极小时用加权
//	                     随机打散，避免所有请求同时涌向同一节点。
//
// 为什么是"打分"而不是"规则优先级"：
// 规则优先级（先按显存排、显存相同再按并发排）在高维场景下会产生字典序偏差——
// 一个显存 0.30 但并发爆满的节点会排在显存 0.31 的空闲节点之前。
// 加权求和把多个维度折算到同一量纲，才能真实反映"综合成本"。
package routing

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/registry"
)

// Estimator 提供请求侧的上下文长度估计，用于计算上下文不匹配度。
type Estimator interface {
	// EstimateContextTokens 估算请求需要的上下文长度（Token 数）。
	EstimateContextTokens(model string, body []byte) int
}

type modelPickState struct {
	mu           sync.Mutex
	coldHomes    coldPrefixHomes
	warmups      map[string]*prefixWarmup
	coldDispatch *coldDispatchWindow
}

// Scheduler 实现两阶段调度。
type Scheduler struct {
	sloHeadroom          sync.Map   // model -> *sloHeadroom
	prefillPicks         sync.Map   // model -> *modelPickState, protects prefix ownership and warmups.
	guardPickMu          sync.Mutex // guard snapshot -> selection -> successful reservation, and registration handoff
	guardStateMu         sync.Mutex
	decodeGuard          *decodeGuardState
	cfg                  Config // immutable after construction
	distributedAdmission *distributedAdmission
	weights              atomic.Pointer[Weights]
	hot                  *atomic.Pointer[HotConfig]
	topologyGate         *sync.RWMutex
	reg                  *registry.Registry
	est                  Estimator
	affinity             AffinityProvider

	// mu 保护用量估计和可选控制器状态。
	mu               sync.Mutex
	rndMu            sync.Mutex
	rnd              *rand.Rand
	reservations     [32]reservationShard
	reservationTotal atomic.Int64
	// longInputHeld counts leases that occupy a long-input reservation.
	longInputHeld map[string]int64
	// poolAccounting 记录各实例上"归属池保留容量"的占用。
	//
	// 与 longInputHeld 同构：只在预留阶段计数，请求真正开始后由真实在途
	// 计数接管。分池关闭时它从不被查询。
	poolAccounting   *PoolAccounting
	pressureOffered  atomic.Int64
	pressureAccepted atomic.Int64

	// dispatches 是各实例的**指数衰减**派发计数，用于计算稳定的流量份额。
	// 相比瞬时并发，这个量才能真正反映"某一侧是否长期占据多数流量"。
	// 详见 dispatchShare 的说明。
	dispatchMu sync.Mutex
	dispatch   atomic.Pointer[dispatchSnapshot]

	// overload 记录各实例的三级过载状态机（含迟滞）。
	//
	// 状态放在调度器而不是注册中心：注册中心只回答"状态是什么"，
	// "该不该选它"是 M7 的职责（见 M4 接口文档的禁止事项第 1 条）。
	overload map[string]*overloadRecord

	// queue 是网关侧的等待队列（第 6 项）。默认配置下 Enabled 为 false。
	queue *Queue

	// capacity 是各实例的实时输出 Token 吞吐估计（第 7 项）。
	// 它与 overload 一样是**带记忆的调度器状态**，因此禁止事项 2
	// （Pick 路径不得修改 M4 的实例信号）不受影响——它不写 M4。
	capacity map[string]*capacityState

	// fairShare 是各 {实例 × 输出档位} 组合的 DRR 赤字（第 9 项）。
	fairShare map[string]*drrBucket

	// control 是各实例的动态并发 / 尾保护状态（AIMD + tail guard）。
	control map[string]*controlState

	// serviceWin 是 {后端 × 输出档位} 的服务曲线观测窗口与按档基线。
	//
	// 与 overload / capacity / fairShare 一样是**调度器自己的状态**：
	// 它由 M11 上报的观测驱动（ObserveDecode），一个字节都不写 M4。
	// 未启用 service_curve 策略时也会被填充——窗口是观测面，
	// 不是开关的一部分（理由见 Config.ServiceCurve 的说明）。
	serviceWin *serviceWindow
	// predictionResidual contains bounded completed-request TTFT residual windows.
	predictionMu       sync.Mutex
	predictionResidual map[predictionResidualKey]*ttftResidualWindow
	predictionIdentity map[string]uint64

	// kneeSource 是 M7 信号层提供的"纯 TPOT 随负载曲线"拐点读取口
	// （见 knee.go）。默认 nil —— 此时 knee 路径不生效，
	// 准入预算与引入本项之前逐位一致。
	//
	// 它可以由 `SetKneeSource` 显式注入，也可以在 `NewScheduler` 里
	// **自动接管**：注册中心若已实现 `KneeSource`（信号层合并之后就是
	// 这种情况），M12 一行都不用改。
	kneeSource KneeSource

	// capProvider 是**后端能力信号**的注入点（见 capability.go）。
	// 默认 nil —— 此时能力层完全不参与决策，KV 判定逐字读 M4 的
	// `KVCacheUsage / KVCacheUsageVal`，与不引入本项时逐位一致。
	//
	// 它与 kneeSource / affinity 是同一个模式：M7 定义接口，组合根 M12
	// 提供实现（能力适配器把"每种引擎自报了什么"翻译成通用信号）。
	// 由 SetCapabilityProvider 注入。
	capProvider CapabilityProvider

	// pureTPOT 是 B15 §1 的 `DecodeObservation` 在调度器侧的只读来源
	// （由组合根 M12 注入）。
	//
	// **为什么 M7 必须走这条来源而不是自己算**：§1 规定
	// `tpot_pure_ms = decode_ms / max(completion_tokens-1, 1)` 只允许有一个
	// 计算点（M11 流式收尾）。M7 只消费、不做那个除法。未注入时控制器的
	// 行为是一条**有标记的降级路径**（见 control.go 的 tailOfAt）。
	pureTPOT PureTPOTSource

	// prefixBenefit 是各实例的「前缀命中收益」状态（第 8 项）。
	//
	// 它记录**实际命中**的 prefix token 增量（来自 M4 的后端自报计数器），
	// 用于把"前缀节省的 prefill 时间"与"当前的 decode 压力"放在同一个
	// 量纲上比较。只用能减少 prefill 的命中计入收益。
	prefixBenefit map[string]*prefixBenefitState
	// prefixHit 是各实例最近一次**通过了单价策略**的逐请求 prefill 边际单价。
	//
	// 它是 `prefixBenefit` 的**单价来源**（不再是 M4 的 EWMA prefill 速率）：
	// 后者是"TTFT / 全量 prompt token"，在几乎全命中的负载上把命中 token
	// 也计进了分母 ⇒ 系统性低估；而逐请求的 `prompt_ms / prompt_n` 在
	// `prompt_n = 1` 时又系统性高估 44 倍。**两者都不可用作单价**，
	// 因此单价只从"通过 `TimingPolicy` 判定的边际样本"取，取不到就
	// `Valid=false`（拒绝读数），绝不拿一个算出来的数顶替。
	prefixHit map[string]prefixHitReading
	// prefixShare 是各前缀在各实例上的**衰减派发份额**（热点治理）。
	prefixShare sync.Map // prefix -> *prefixShareSlot

	// timing 是构造时归一化后的单价策略（`Config.Timing` 的只读快照）。
	timing TimingPolicy

	// 决策日志开关
	logDecisions atomic.Bool

	// 统计
	totalDecisions atomic.Int64
	filteredOut    atomic.Int64
}

// NewScheduler 创建调度器。
func NewScheduler(cfg Config, reg *registry.Registry, est Estimator) (*Scheduler, error) {
	if d := cfg.DistributedAdmission; d != nil && (d.Addr == "" || d.TTL < time.Millisecond ||
		d.Heartbeat < time.Millisecond || d.Heartbeat > (d.TTL-1)/2 ||
		d.Timeout < time.Millisecond || cfg.MaxConcurrencyPerInstance <= 0) {
		return nil, errors.New("invalid distributed admission options or instance concurrency limit")
	}
	if err := cfg.Weights.Validate(); err != nil {
		return nil, err
	}
	if cfg.TTFTNormalizeMS <= 0 {
		cfg.TTFTNormalizeMS = 3000
	}
	if cfg.QueueNormalize <= 0 {
		cfg.QueueNormalize = 16
	}
	if cfg.TPOTNormalizeMS <= 0 {
		cfg.TPOTNormalizeMS = 50
	}
	if cfg.DecodeQueueNormalize <= 0 {
		cfg.DecodeQueueNormalize = 16
	}
	if cfg.DecodeTokensNormalize <= 0 {
		cfg.DecodeTokensNormalize = 2048
	}
	if cfg.TieEpsilon <= 0 {
		cfg.TieEpsilon = 0.02
	}
	// 预计完成时间调度与过载门的默认值兜底。
	//
	// 与上面几项同一约定：0 表示"配置里没写"，由本模块的 Default*() 接管。
	// Strategy 为空串时归一化为加权成本模式——**空串必须等价于"未启用新策略"**，
	// 否则一个没写 routing.strategy 的配置会走进新路径，
	// "新旧行为逐位一致"这条兼容性保证就不成立了。
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyWeightedCost
	}
	if err := cfg.SoftPD.Validate(cfg.Strategy); err != nil {
		return nil, err
	}
	cfg.DecodeGuard = normalizeDecodeGuardConfig(cfg.DecodeGuard)
	if err := validateDecodeGuardConfig(cfg.DecodeGuard, cfg.Strategy); err != nil {
		return nil, err
	}
	if cfg.DecodeCapacity <= 0 {
		cfg.DecodeCapacity = DefaultDecodeCapacity
	}
	if cfg.DefaultOutputTokens <= 0 {
		cfg.DefaultOutputTokens = DefaultOutputTokens
	}
	if cfg.MaxTokensScanBytes <= 0 {
		cfg.MaxTokensScanBytes = DefaultMaxTokensScanBytes
	}
	cfg.Overload = normalizeOverloadConfig(cfg.Overload)
	// 分池阈值的兜底与过载门同一约定：0 表示"配置里没写"。
	// 权重指针不兜底——nil 表示"这一档沿用基础权重"，是有意义的取值。
	cfg.OutputPools = normalizeOutputPoolConfig(cfg.OutputPools)
	cfg.InputIsolation = normalizeInputIsolation(cfg.InputIsolation)
	// 亲和覆盖与排队的阈值同理：0 表示"配置里没写"。
	cfg.AffinityOverride = normalizeAffinityOverrideConfig(cfg.AffinityOverride)
	cfg.Queue = normalizeQueueConfig(cfg.Queue)
	// 第 7~9 项的参数同理：0 表示"配置里没写"。三项都不会在任何未显式
	// 启用对应开关的部署里被读到，因此默认配置下调度器与引入它们之前同构。
	cfg.Capacity = normalizeCapacityConfig(cfg.Capacity)
	cfg.Admission = normalizeAdmissionConfig(cfg.Admission)
	cfg.FairShare = normalizeFairShareConfig(cfg.FairShare)
	// 动态并发与尾保护的参数同理。
	cfg.Adaptive = normalizeAdaptiveConfig(cfg.Adaptive)
	cfg.TailGuard = normalizeTailGuardConfig(cfg.TailGuard)
	// 放大守卫：拐点必须有一个正数（0 = 未配置），否则"在途 > 拐点"永远
	// 不成立，守卫静默失效。normalize 与 M0 的校验都保证这一点。
	cfg.AmplificationGuard = normalizeAmplificationGuardConfig(cfg.AmplificationGuard)
	// 服务曲线与双预算打分的参数同理：0 表示"配置里没写"。
	//
	// 拐点兜底**复用** `routing.amplification_guard.knee_inflight`（不新增键）：
	// 同一个系统里出现两个描述"后端从第几条流开始放大"的数，只会让报告里的
	// 占比无法解释——这与 M2 的 `instance_inflight_above_knee_ratio` 必须与
	// 放大守卫共用同一个拐点是同一条理由。只有连它也不可用时才用包内默认值。
	cfg.ServiceCurve = normalizeServiceCurveConfig(cfg.ServiceCurve)
	cfg.PredictionGuard = normalizePredictionGuardConfig(cfg.PredictionGuard)
	if cfg.ServiceCurve.KneeFallbackStreams <= 0 {
		if cfg.AmplificationGuard.KneeInflight > 0 {
			cfg.ServiceCurve.KneeFallbackStreams = float64(cfg.AmplificationGuard.KneeInflight)
		} else {
			cfg.ServiceCurve.KneeFallbackStreams = DefaultServiceCurveKneeFallbackStreams
		}
	}
	hot := new(atomic.Pointer[HotConfig])
	s := &Scheduler{
		cfg: cfg,
		reg: reg,
		est: est,
		hot: hot,
		// 单价策略的只读快照：0 值回落到 DefaultTimingPolicy()（铁律 6）。
		timing: normalizeTimingPolicy(cfg.Timing),
		// 队列是唯一会起 goroutine 的配置项；未启用时 NewQueue 不起任何
		// goroutine，因此默认配置下调度器与引入它之前完全同构。
		queue: newQueue(cfg.Queue, hot),
		// 固定种子不可取：那会让所有网关副本做出完全相同的选择，
		// 在压测里表现为"打散失效"。这里用时间种子。
		rnd:                rand.New(rand.NewSource(time.Now().UnixNano())),
		predictionResidual: make(map[predictionResidualKey]*ttftResidualWindow),
		predictionIdentity: make(map[string]uint64),
		// 分池账本：分池关闭时它从不被查询，账本恒为空。
		poolAccounting: NewPoolAccounting(),
	}
	s.logDecisions.Store(true)
	if cfg.DistributedAdmission != nil {
		s.distributedAdmission = newDistributedAdmission(*cfg.DistributedAdmission)
	}
	// knee 信号源的**自动接管**（第 5 步）。
	//
	// 注册中心（M4）若已经实现了 `KneeSource`——也就是 m7-signals 把
	// "纯 TPOT 随负载曲线"的在线拐点挂到 M4 之后——M7 直接用它，
	// 不需要 M12 增加任何装配参数。
	//
	// 这是一次类型断言，M7 不 import 任何新东西、也不改 M4 的实现。
	// 断言失败（今天就是这种情况）⇒ kneeSource 为 nil ⇒ knee 路径在
	// `routing.admission.enabled` 打开且显式配置 `knee.enabled: true`
	// 之前完全不生效，行为与引入本项之前逐位一致。
	if ks, ok := any(reg).(KneeSource); ok {
		s.kneeSource = ks
	}
	return s, nil
}

// Queue 返回网关等待队列（未启用时返回的对象 Enabled() 为 false）。
//
// M11 用它做背压编排：`Pick` 返回 `ErrAllAtCapacity` 时先尝试排队，
// 而不是立刻把请求变成 503。
func (s *Scheduler) Queue() *Queue {
	if s == nil {
		return nil
	}
	return s.queue
}

// AffinityOverrideConfig 返回当前生效的亲和覆盖配置（只读快照）。
//
// 暴露它的理由与 `OverloadSnapshot` 相同：第 5 项的整个机制由三个阈值与
// 一个开关共同决定，"这轮实验到底开没开、阈值是多少"必须能一眼确认，
// 而不是靠回读 YAML 再对照代码默认值。
func (s *Scheduler) AffinityOverrideConfig() AffinityOverrideConfig {
	return s.cfg.AffinityOverride
}

// CapacityConfig 返回当前生效的容量感知评分配置（只读快照）。
//
// 与 AffinityOverrideConfig 同一用途：改造 1 的生效形态由十个字段共同决定，
// "这轮实验的 work 权重与 KV 阈值到底是多少"必须能一眼确认。
func (s *Scheduler) CapacityConfig() CapacityConfig {
	return s.cfg.Capacity
}

// AdmissionConfig 返回当前生效的网关准入配置（只读快照）。
func (s *Scheduler) AdmissionConfig() AdmissionConfig {
	return s.cfg.Admission
}

// FairShareEnabled 报告按档公平调度是否启用。
func (s *Scheduler) FairShareEnabled() bool {
	if s == nil {
		return false
	}
	return s.cfg.FairShare.Enabled
}

// Strategy 返回当前生效的调度策略名。
//
// 暴露它的理由：`/debug/instances?explain=` 的诊断结论**依赖策略**——
// 容量感知模式下的 cost 单位是 work/capacity，不是归一化成本分。
// 不把这个前提一起返回，读到的数字会被按错误的量纲解释。
func (s *Scheduler) Strategy() string {
	return s.cfg.Strategy
}

// Close 释放调度器持有的后台资源（当前只有队列的放行调度循环）。
//
// 幂等。未启用队列时是空操作。M12 必须在进程退出路径上调用它，
// 否则残留的 goroutine 会让优雅退出检查（goroutine 数不归零）失效。
func (s *Scheduler) Close() {
	if s == nil {
		return
	}
	if s.queue != nil {
		s.queue.Close()
	}
	if d := s.distributedAdmission; d != nil {
		d.cancel()
		_ = d.client.Close()
	}
}

func (s *Scheduler) EstimateQueuedInput(model string, body []byte) int {
	if s.est == nil || s.queue == nil || s.queue.cfg.InputWeights[0] <= 0 {
		return 0
	}
	return s.est.EstimateContextTokens(model, body)
}

// SetWeights 热更新权重，返回是否成功。
func (s *Scheduler) SetWeights(w Weights) error {
	if err := w.Validate(); err != nil {
		return err
	}
	s.weights.Store(&w)
	return nil
}

// Weights 返回当前权重。
func (s *Scheduler) Weights() Weights {
	return s.routeConfig().Weights
}

func (s *Scheduler) routeConfig() Config {
	cfg := s.cfg
	if hot := s.hot.Load(); hot != nil {
		cfg.Weights, cfg.MaxConcurrencyPerInstance, cfg.SoftPD, cfg.Queue.SLO = hot.weights, hot.maxConc, hot.softPD, hot.slo
	}
	if w := s.weights.Load(); w != nil {
		cfg.Weights = *w
	}
	return cfg
}

// SetLogDecisions 控制是否记录决策明细（压测时可关闭以降低开销）。
func (s *Scheduler) SetLogDecisions(on bool) {
	s.logDecisions.Store(on)
}

// Stats 返回调度器统计。
func (s *Scheduler) Stats() (decisions, filteredOut int64) {
	return s.totalDecisions.Load(), s.filteredOut.Load()
}

// Pick 执行一次调度决策，并返回一个准入租约。
// needContextTokens 为请求预估的上下文长度，用于容量与不匹配度计算。
//
// 返回值中的 *Lease 是本轮修复的核心（见 Lease 的说明）：
// 调用方必须么 Commit（正常路径）要么 Cancel（提前返回），否则预留会一直挂着。
// 惯用法：
//
//	view, dec, lease, err := sched.Pick(model, body)
//	if err != nil { return err }
//	defer lease.Cancel()   // 任何提前返回都自动释放预留
//	inst.OnRequestStart()
//	lease.Commit()         // 预留立刻移交，此后只算一份
func (s *Scheduler) Pick(model string, body []byte) (registry.InstanceView, *Decision, *Lease, error) {
	return s.PickExcluding(model, body, nil)
}

// PickExcluding 与 Pick 相同，但把 exclude 中的实例排除在候选之外。
//
// 用途是跨节点重试：第一次失败的实例不应被再次选中——
// 在同一个坏节点上重试只会把延迟翻倍，还多烧一次后端资源。
//
// 全部候选都被排除时返回 ErrNoEndpoint 而不是 ErrAllAtCapacity：
// "没有别的节点可试了"与"大家都忙"是两件事，前者说明重试没有意义，
// 后者说明应当退避后再试。
func (s *Scheduler) PickExcluding(model string, body []byte, exclude map[string]bool) (registry.InstanceView, *Decision, *Lease, error) {
	return s.PickInPDPool(model, body, PDAny, exclude)
}

func (s *Scheduler) PickInPDPool(model string, body []byte, pool PDPool, exclude map[string]bool) (registry.InstanceView, *Decision, *Lease, error) {
	if s.topologyGate != nil {
		s.topologyGate.RLock()
		defer s.topologyGate.RUnlock()
	}
	return s.pickInPDPool(s.routeConfig(), model, body, pool, exclude, nil)
}

func (s *Scheduler) pickInPDPool(cfg Config, model string, body []byte, pool PDPool, exclude map[string]bool, slo *sloDispatch) (registry.InstanceView, *Decision, *Lease, error) {
	logDecisions := s.logDecisions.Load()
	needTokens := s.EstimatePromptTokens(model, body)
	if pool == PDDecode {
		cfg.Strategy = StrategyWeightedCost
		cfg.AffinityOverride.Enabled = false
		cfg.AffinityQueueSoftLimit, cfg.AffinityQueueSoftRatio = 0, 0
		cfg.SoftPD.Enabled = false
	}
	// 预计输出长度：优先用请求里的 max_tokens（保守估计），拿不到时用配置默认值。
	expectedOutput := parseExpectedOutputTokens(body, cfg)

	// ---------- 长短请求分池：档位与权重 ----------
	//
	// 档位只由**预计输出长度**决定，是一次纯函数调用（无副作用、无状态）。
	// 「无法准确预测时用 max_tokens 作为保守估计」这条要求的落点就在
	// parseExpectedOutputTokens + Classify 这两步：它们回答的是"这个请求
	// 最坏情况下要占多久 decode"，而不是"它一定会生成这么多"。
	//
	// 分池关闭时档位仍然算出来（供日志与 M2 指标按档归属），但它**不参与
	// 任何决策**：权重仍是 cfg.Weights、候选集合不变、Token 预算不变。
	// 这就是"关闭时路由行为与改动前逐位一致"的实现保证。
	class := cfg.OutputPools.Classify(expectedOutput)
	weights := cfg.Weights
	if cfg.OutputPools.Enabled {
		weights = cfg.OutputPools.WeightsFor(class, cfg.Weights)
	}
	// 容量判断用的需求量（**与引入预计输出之前逐位一致**）：
	// 只按输入 + 安全余量判定"装不装得下"。把预计输出并进这里会改变
	// 既有硬过滤的通过率，从而破坏"新调度模式关闭时路由行为与改动前一致"
	// 这条兼容性保证——容量的余量本来就由 ContextHardRatio 的 10% 承担。
	// 实际占用 = 输入 + 输出 + 模板开销。只按输入判断容量会在
	// "输入放得下、输出放不下"时把请求送进装不下它的实例。
	requiredTokens := needTokens + cfg.ContextSafetyMarginTokens

	// Token 工作量（**不同口径，不要混用**）：这是"这次请求预计要在实例上
	// 做多少 Token 的计算"，用于 Token 预算预占与剩余工作量登记，
	// 它必须包含预计输出——一个 256 Token 输出的请求与一个 16 Token 的请求
	// 对实例的占用差一个数量级，而容量判断不关心这件事。
	workTokens := needTokens + expectedOutput + cfg.ContextSafetyMarginTokens
	if pool == PDDecode {
		workTokens = expectedOutput
	}
	if workTokens < 0 {
		workTokens = 0
	}
	affinityKey, continuationInstance := "", ""
	var pressureAffinity func(string, float64) float64
	if pool != PDDecode {
		if s.affinity != nil || cfg.AffinityOverride.Enabled {
			affinityKey = s.prefixKeyOf(body)
		}
		pressureAffinity, continuationInstance = s.prepareRoutingAffinity(model, body)
	}
	if slo != nil && !slo.gold && slo.precheck(s, model) {
		return registry.InstanceView{}, &Decision{Model: model, OutputClass: class.String(), SLOHeadroom: true}, nil, ErrAllAtCapacity
	}
	s.pressureOffered.Add(1)
	var scored []ScoreBreakdown
	decision := new(Decision)
	// Limit retries under a continuous burst. The final pass still performs
	// every hard admission check under the same instance shard.
	for rescores := 0; ; rescores++ {
		view, result, lease, err := s.pickPrepared(model, body, pool, exclude, cfg, logDecisions, weights,
			class, needTokens, expectedOutput, requiredTokens, workTokens, affinityKey, pressureAffinity, continuationInstance,
			rescores < 16, decision, &scored, slo)
		if err != errPrefillChanged {
			return view, result, lease, err
		}
	}
}

var errPrefillChanged = errors.New("prefill load advanced during scoring")

// releaseReservation 释放一次预留（并发名额与 Token 工作量一起）。
//
// 由 Lease.Commit（预留移交给真实计数）与 Lease.Cancel（提前返回）调用。
// 手工调用它只应该出现在"确实需要绕过租约"的场景；正常请求路径一律走租约，
// 否则又会回到"某条分支漏掉释放、预留长期偏高"的老问题上。
//
// tokens 传 0 表示调用方不知道该次预留占用多少 Token 工作量
// （兼容只有"实例 ID"可用的旧调用点）。此时按当前预留的**平均值**释放，
// 而不是整份清零：清零会让仍在途的其它预留的工作量凭空消失，
// 使 Token 预算暂时低估、放进来过多请求。
//
// lane 是该次释放所属的档位，用于**容量释放事件的定向唤醒**（第 6 步）。
// 它是"提示"而不是"判定"：`LaneUnspecified` 表示释放点不知道档位，
// 队列会做一次普通的放行；这不会造成任何正确性问题，只影响唤醒精度。
func (s *Scheduler) releaseReservation(instanceID string, tokens int64, lane QueryLane) {
	if s == nil || instanceID == "" {
		return
	}
	sh := s.reservationShard(instanceID)
	sh.mu.Lock()
	r := sh.load(instanceID)
	if r.count <= 0 {
		sh.mu.Unlock()
		return
	}
	if tokens <= 0 && r.tokens > 0 {
		tokens = r.tokens / int64(r.count)
	}
	r.tokens -= tokens
	if r.tokens < 0 {
		r.tokens = 0
	}
	r.count--
	sh.storeLocked(instanceID, r)
	s.reservationTotal.Add(-1)
	q := s.queue
	sh.mu.Unlock()

	// 先发布释放后的账本，再通知可能回调 Pick 的队列。
	if q != nil && q.Enabled() {
		q.publishRelease(CapacityRelease{InstanceID: instanceID, Lane: lane, Tokens: tokens})
	}
}

// WorkFinisher 是"减少 inflight / Token / decode 计数"的能力形状。
//
// 它由 **M4 的 `*registry.WorkTicket` 满足**（`Finish()` 幂等、nil 安全）。
// 刻意声明成本地接口而不是 import M4：M7 只需要"能 Finish"这一件事，
// 依赖方向（M7 → M0, M4）与铁律 1 都不允许 M7 反向定义 M4 的类型，
// 而 `interface{ Finish() }` 让调用方零适配——这正是"接口文档足够用"的形态。
//
// **为什么必须由 M7 来调用它**（缺陷 F11）：`work.Finish()` 是"减少计数"、
// `publishRelease` 是"唤醒"。修复前它们分居 M11 与 M7 两段，顺序只由
// `internal/api/server.go` 的一条注释保证，全仓没有任何机器判据。
// 现在计数与发布在 `FinishWork` 的**同一次调用**里，且顺序写死在实现里，
// 调用方**没有**"只发布不减少"的写法可用。
type WorkFinisher interface {
	Finish()
}

// FinishWork 是 M7 侧**唯一的请求结束入口**（缺陷 F11 的修复）。
//
// 它在**一次调用**里完成两件事，且顺序不可颠倒：
//
//	① work.Finish()  —— 真正减少 inflight / Token 工作量 / decode 流计数
//	② publishRelease —— 发布一次容量释放事件（实例 + lane）
//
// **为什么必须是一个函数而不是两行相邻的调用**：F11 之前，"先释放后唤醒"
// 这条不变量只由一条注释保证，而释放点有两个（M11 的结束路径与 M7 的
// `Lease.Commit/Cancel`），全仓没有断言或结构约束。注释不会在重构时报警。
// 现在：
//
//	· 调用方只有 `FinishWork` 一个口，**拿不到**"只发布、不减少"的组合；
//	· `Queue.publishRelease` 已收回包内 ⇒ M7 之外的模块无法发布事件；
//	· 两处发布点（本函数与 `releaseReservation`）都保证"先减后发"，由
//	   `queue_release_test.go` 的 `TestF11ReleaseNeverPublishesBeforeDecrement`
//	   **源码扫描 + 行为**双重判定：把顺序倒过来、或在别处补一次发布，
//	   该用例变红。
//
// ⚠️ 它不减预留计数：并发名额与 Token 预留在请求**开始**时已由
// `Lease.Commit` 归还（那样才能让"决策 → 计数"的环路没有空窗）。
// 请求结束时 M7 侧仍持有的是"已提交的在途"，它的计数权威在 M4 的
// `WorkTicket` 上，因此由入参 `work` 承担。在本函数里再减一次预留会把
// **别的**在途请求的预留偷掉，使实例被低估。
//
// 它不改变任何调度判定：能不能放行仍然只由 `Pick` 的原子准入决定，
// 事件只是"这里刚腾出容量"的提示。
func (s *Scheduler) FinishWork(work WorkFinisher, instanceID string, class OutputClass, leases ...*Lease) {
	if s == nil || instanceID == "" {
		return
	}
	// ① 先减计数（M4 的 WorkTicket.Finish；幂等、nil 安全）。
	if work != nil {
		work.Finish()
	}
	for _, lease := range leases {
		if lease != nil {
			lease.releaseSLOHeadroom(true)
			lease.distributed.release()
		}
	}
	// ② 在归还在途名额后发布事件。
	s.publishCapacityRelease(instanceID, LaneOf(class))
}

// publishCapacityRelease 发布一次容量释放事件（不触及 M7 的预留账本）。
//
// 与 `releaseReservation` 的区别只有一个：后者同时归还并发名额与 Token
// 预留，本函数只发事件。两条路径都满足"发布晚于计数变化"：
//
//	releaseReservation: 锁内 r.count-- / r.tokens -=  → 出锁 → publishRelease
//	FinishWork:         work.Finish()（减少 M4 计数） →      publishRelease
//
// 之所以保留两个入口而不是合并：它们分别对应"预留的归还"与"在途的归还"，
// 是**两个不同时点**的释放（开始 / 结束），合并会让其中一个时点失去唤醒。
// 但它们共用**同一个** `Queue` 与同一个 `publishRelease`，不存在第二套队列。
func (s *Scheduler) publishCapacityRelease(instanceID string, lane QueryLane) {
	q := s.Queue()
	if q == nil || !q.Enabled() {
		return
	}
	q.publishRelease(CapacityRelease{InstanceID: instanceID, Lane: lane})
}

// NotifyCapacityRelease 是 F11 修复**之后保留的兼容入口**。
//
// Deprecated: 它没有 M4 的工作凭据（`WorkFinisher`），因此**结构上无法**
// 保证"先减计数、再唤醒"——它只能发布事件。请改用
//
//	Scheduler.FinishWork(work, instanceID, class)
//
// 它一次调用就完成"减少计数 + 发布释放"，调用方不可能只做一半。
// 保留本方法只是为了不让既有调用方在**非本模块**的改动落地前编译不过；
// 一旦 M11 改调 `FinishWork`，本方法应予删除（已登记在
// `docs/interfaces/routing.md` 的变更记录里）。
func (s *Scheduler) NotifyCapacityRelease(instanceID string, class OutputClass) {
	if s == nil || instanceID == "" {
		return
	}
	s.publishCapacityRelease(instanceID, LaneOf(class))
}

// Release 释放之前为实例预留的名额。
//
// 保留它是为了兼容"先 reserve 再手工配对"的调用方（主要是测试）。
// 生产请求路径应该用 Pick 返回的 Lease——它同时携带并发与 Token
// 两份预留，而这里只能按平均值猜测 Token 部分。
func (s *Scheduler) Release(instanceID string) {
	s.releaseReservation(instanceID, 0, LaneUnspecified)
}
