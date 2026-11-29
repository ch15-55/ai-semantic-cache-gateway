// 模块边界声明
// 职责 剔除原因、决策解释与候选证据。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"fmt"
	"math"
	"strings"
	"time"

	"maas-smart-gateway/internal/registry"
)

// FilterReason 说明一个实例为何被剔除。
type FilterReason string

// 硬过滤的剔除原因。
//
// **既有五个字符串是 M2 指标标签口径，不得改动**（改了会打断时序数据）。
// 下面两个是本次新增的取值，属于"新增枚举值"而不是"改既有值"：
// `backend_rejected_total{reason}` 会多出两个可能取值，既有取值与含义不变。
const (
	ReasonNotHealthy   FilterReason = "节点不健康"
	ReasonBreakerOpen  FilterReason = "熔断已打开"
	ReasonContextFull  FilterReason = "上下文容量不足"
	ReasonConcurrency  FilterReason = "已达并发上限"
	ReasonModelMissing FilterReason = "模型不在该实例上"

	// ReasonCongested 表示实例处于「拥塞」级：只接短请求，本次请求的
	// 预计输出超过拥塞态允许的长度。它与 ReasonOverloaded 分开的理由是
	// 处置方式不同——拥塞意味着"换个短请求还能进"，过载意味着"谁都别进"。
	ReasonCongested FilterReason = "实例拥塞（仅接短请求）"
	// ReasonOverloaded 表示实例处于「过载」级：暂时不接收新的生成请求。
	//
	// 它与 ReasonConcurrency 的区别是判定依据不同：
	// 前者按**剩余 Token 工作量与 decode 压力**判定（可以远早于并发打满
	// 就触发），后者只看并发请求数。两者都会导致 503 而不是 502。
	ReasonOverloaded FilterReason = "实例过载"

	// ReasonOutputPoolExcluded 表示长短请求分池把该实例排除在本次请求的
	// 档位池之外（超长档配置了专属实例池，本实例不在其中）。
	//
	// 它与 ReasonNotHealthy 的区别必须保留：前者是**拓扑/策略约束**
	// （实例是好的，只是不该接这类请求），后者是实例确实有问题。
	// 合并成一个值会让"该扩池还是该修实例"无法从指标上回答。
	ReasonOutputPoolExcluded FilterReason = "不在超长档实例池"
	// ReasonXLongQuota 表示超长档在该实例上的严格 Token 配额已满。
	//
	// 它与 ReasonOverloaded 的区别是判定依据不同：后者看实例整体负载，
	// 前者只看超长档自己的工作占用了多少——两者可以各自独立触发。
	ReasonXLongQuota FilterReason = "超长档 Token 配额已满"

	// ReasonTokenRate 表示该实例的 Token 工作量速率桶已空（第 6 项方案的
	// 每实例 Token 速率限制）。
	//
	// 它与 ReasonConcurrency 的区别是判定依据不同：后者数**请求数**，
	// 前者数**Token 工作量**。一条 1024 Token 的请求与一条 32 Token 的请求
	// 对 decode 的占用差一个数量级，只按请求数限速挡不住它们。
	//
	// 它与 ReasonXLongQuota 的区别是**性质**不同：配额是"这个实例上允许
	// 压多少工作量"（容量约束），速率是"允许以多快的速度往里压"（流量整形）。
	// 合并成一个值会让"该扩容还是该削峰"无法从指标上回答。
	ReasonTokenRate FilterReason = "实例 Token 速率已达上限"

	// ReasonQueueGate 表示实例的**等待队列**已达该实例自己的预算
	// （`routing.admission` 的 queue gate）。
	//
	// 它与 ReasonCapacityGate 是**两个不同的原因，绝不能合并**：
	// 等待队列长说明"该换一个后端或削峰"（流量整形问题），
	// 容量预算满说明"该扩容"（容量问题）。合并成一个值之后，
	// 指标上再也无法回答"这一轮到底该做哪件事"。
	//
	// 它与 ReasonConcurrency 也不同：后者数**所有在途请求**（含正在解码的），
	// 前者只数**还没开始解码**的那部分。一个实例可以并发数不高而等待很深
	// （prefill 慢），也可以并发数已满而等待为 0（全是长 decode）。
	ReasonQueueGate FilterReason = "实例等待队列已达上限"

	// ReasonCapacityGate 表示实例的**解码容量预算**已满
	// （`routing.admission` 的 in-flight Token 预算或解码流槽位预算）。
	//
	// 具体是 Token 维度还是流数维度，记在 `Rejected.Dimension` 里
	// （`inflight_tokens` / `decode_streams`）：两者的处置方式不同
	// （调预算 vs 加实例），而它们同属"容量"这一族因此共用一个原因。
	ReasonCapacityGate FilterReason = "实例准入容量预算已满"

	// ReasonKVPressure 表示实例的 KV Cache 使用率已达临界值，被容量感知
	// 评分的硬过滤剔除。
	//
	// 它与 ReasonOverloaded 的区别：后者是四级状态机的综合判定（Token 预算、
	// TPOT 相对中位数、decode 队列、KV 四个条件任一满足），前者只看 KV
	// 这一个物理量。两者可以各自独立触发，合并会让"到底是哪一项触发的"
	// 无法从指标上回答。
	ReasonKVPressure FilterReason = "KV 压力已达临界值"
)

// RejectStage 说明一次剔除发生在准入流程的哪一阶段。
//
// 它存在的唯一理由是**计量**：硬过滤的剔除与原子预留的失败在调用方看来
// 都只是"这个候选没被选中"，而两者的处置方式完全不同——
// 硬过滤失败说明"这个实例现在不该接"，预留失败说明"它刚刚在你眼皮底下
// 被别人抢走了名额"。不分开就只能看到一类含糊的"拒绝"。
type RejectStage string

const (
	// RejectStageFilter 是硬过滤阶段（含长短分池、过载门、准入门）。
	RejectStageFilter RejectStage = "filter"
	// RejectStageReserve 是原子预留阶段（并发名额 / Token 预算 /
	// Token 速率 / 准入预算四个条件在同一临界区内判定）。
	RejectStageReserve RejectStage = "reserve"
)

// Rejected 记录一个被剔除的实例及原因。
type Rejected struct {
	InstanceID string
	Reason     FilterReason
	Detail     string

	// Stage 说明该剔除发生在硬过滤还是原子预留阶段。
	// **零值等价于 RejectStageFilter**：既有构造点不写它时语义不变。
	Stage RejectStage

	// Gate 是准入门（gate）的名字：`queue` / `capacity`。
	// 仅当该剔除由 `routing.admission` 的门判定时非空。
	Gate string

	// Dimension 是被突破的预算维度：`waiting_requests` /
	// `inflight_tokens` / `decode_streams`。
	Dimension string
}

// StageOrDefault 返回生效的阶段（零值按硬过滤处理）。
func (r Rejected) StageOrDefault() RejectStage {
	if r.Stage == "" {
		return RejectStageFilter
	}
	return r.Stage
}

// DecisionInputEvidence records the immutable candidate values visible to the
// scorer. It is diagnostic metadata; the scoring path never reads this slice.
type DecisionInputEvidence struct {
	Field          string    `json:"field"`
	Value          any       `json:"value"`
	Valid          bool      `json:"valid"`
	Participated   bool      `json:"participated"`
	Source         string    `json:"source"`
	SourceSampleAt time.Time `json:"source_sample_timestamp"`
	FallbackUsed   bool      `json:"fallback_used"`
	FallbackReason string    `json:"fallback_reason,omitempty"`
}

// Decision 是一次调度决策的完整记录。
type Decision struct {
	SLOHeadroom       bool                        `json:"slo_headroom,omitempty"`
	Capacity          *registry.CapacityAdmission `json:"-"`
	DecodeGuard       *DecodeGuardDecision        `json:"decode_guard,omitempty"`
	Model             string
	Chosen            string
	PrefixHotReplicas []string `json:"prefix_hot_replicas,omitempty"`
	PrefixQueueSpill  bool     `json:"prefix_queue_spill"`
	Cost              float64
	Strategy          string
	DecidedAt         time.Time `json:"decision_timestamp"`

	// 关键：记录为什么没选别人。这是"决策日志可解释"的核心证据，
	// 也是消融实验（逐个关闭特征看收益变化）的数据基础。
	Candidates []ScoreBreakdown
	SoftPDRole string
	Rejected   []Rejected

	// ClusterMedianTTFTMS 记录本次决策使用的集群中位数，
	// 用于说明新节点的 EWMA 初值来源。
	ClusterMedianTTFTMS float64

	// ---- 剩余 Token 工作量的交接信息 ----
	//
	// 这三个字段是 M7 与 M11 之间的**工作量交接契约**：M7 在准入时按
	// RequiredTokens 做 Token 预算预占，M11 在真正发出请求后按同一个值
	// 调 `inst.BeginWork(RequiredTokens)`。两边用同一个数，交接才不会
	// 出现"预占了 1000、实际登记了 1200"这类偏移。
	//
	// PromptTokens         本次请求的输入 Token 估算（M6 口径）
	// ExpectedOutputTokens 预计输出长度（max_tokens，或配置默认值）
	// RequiredTokens       预占与登记的总工作量（= 前两者 + 安全余量）
	PromptTokens         int
	ExpectedOutputTokens int
	RequiredTokens       int64

	// CostUnit 说明 Decision.Cost 的单位："cost"（归一化成本分）或 "ms"（预计完成时间）。
	CostUnit string

	// OutputClass 是本次请求的输出长度档位（short / medium / long / xlong）。
	//
	// **分池关闭时它也会被填上**：档位分类是一次纯函数调用（只读
	// `ExpectedOutputTokens`），不参与选点。把它始终填上，是为了让
	// "分池开 / 关"两轮实验的按档统计来自同一个口径——关闭那轮若没有档位，
	// 对照就只剩总量，无法回答"分池把长请求挪走了多少"。
	OutputClass string
	// InputClass is short or long when input isolation is enabled. Empty means the switch is off.
	InputClass string

	// PoolClass 是本次请求所属的延迟池：ttft 或 tpot。
	//
	// 空串表示分池开关是关的（未启用时调度器不读它）。
	// 它与 OutputClass 是**两个正交**的维度：OutputClass 按输出长度分档
	// （用于权重与 Token 配额），PoolClass 按"这段延迟对谁更敏感"分池
	// （用于资源隔离）。两者都按输出长度判定，但用途不同。
	PoolClass string

	// OutputPoolBudget 是本次生效的 Token 工作量预算（按档覆盖后的值）。
	// 0 表示没有任何 Token 预算约束（过载门与超长档配额都未启用）。
	OutputPoolBudget int64

	// ---- 第 8 项：网关准入的回退放行 ----
	//
	// FallbackBypassedGates 为 true 表示本次**没有任何候选能通过准入门**，
	// 是 `routing.admission.fallback` 的策略让请求仍然被派发出去的
	// （因此实例的三项预算当时是超出的）。它是排查"为什么这台被压过了头"
	// 的第一手证据——没有它，超预算的派发在决策日志里与正常派发无法区分。
	FallbackBypassedGates bool
	// FallbackGatedInstances 是本次因准入门被剔除的实例数（含未走回退时）。
	FallbackGatedInstances int

	// ---- 第 9 项：按后端 × 输出档位的公平调度 ----
	//
	// FairShareRedirected 为 true 表示 DRR 把评分首选改成了别的实例
	// （该实例在这一档上的份额已经拿够）。
	FairShareRedirected bool
	// FairShareFrom 是被改掉的原评分首选。
	FairShareFrom string
	// FairShareBucket 是本次决策所属的桶（`<instance>|<class>`）。
	FairShareBucket string
	// FairShareDeficit 是选中桶在本次判定前的赤字。
	FairShareDeficit float64

	// TailGuardInstances 是本次决策中**处于尾保护态**的实例及其进入原因
	// （`<instance>:<reason>`）。
	//
	// 单独记录而不是只放进每个候选的明细：规范要求"记录进入、退出与触发
	// 原因"，而"这一轮有没有进过保护、因为什么"必须在决策层就能一眼看到，
	// 不必逐候选翻。
	TailGuardInstances []string

	// AmplificationGuardInstances 是本次决策中**处于放大守卫态**的实例及其
	// 进入原因（`<instance>:<reason>`）。与 TailGuardInstances 同一形态、
	// 同一理由：两个守卫各自回答一个不同的问题，合并成一列之后
	// "这一轮是谁把并发压下来的"就无法从决策日志里读出来。
	AmplificationGuardInstances []string

	// Predicted 是**评分阶段的首选**（排序键最小的那个候选），
	// 即"如果没有任何份额约束与随机打散，这次会发给谁"。
	//
	// 它与 Chosen（实际派发对象）的差别由三个机制造成，必须能分开归因：
	//
	//	tie 打散     分差在 epsilon 内时按优势加权随机（TieBroken）
	//	DRR 份额约束 首选在该档上已经超发（FairShareRedirected / FairShareFrom）
	//	准入回退     全部候选被门挡住时按压力放行（FallbackBypassedGates）
	//
	// 没有它时，"predicted_backend 与 actual_backend 不一致"这件事只能靠
	// 逐条比对访问日志，而它恰恰是回答"是谁把并发压下来了"的第一手证据。
	Predicted string

	// TieBroken 表示 Predicted 与 tie 之后的首选不同（见上）。
	TieBroken bool

	// ---- 服务曲线与双预算 slack（service_curve 策略）----
	//
	// 这一组是**选中候选**的读数（逐个候选的读数在 Decision.Candidates 里）。
	// 字段名与用户给定的口径逐字对应（Go 侧用大驼峰，JSON 侧用下划线名）：
	//
	//	predicted_ttft_ms / predicted_tpot_ms   双目标预测值
	//	ttft_budget_ms / tpot_budget_ms         双预算
	//	ttft_slack_ms / tpot_slack_ms           双松弛（负 = 违约）
	//	violation_reason                        违约原因（空串 = 双达标）
	//	signal_confidence                       invalid / low / ok
	//	prefix_saving_tokens                    前缀亲和折算的可省 Token（软奖励）
	//	projected_decode_load                   投影 decode 负载（Token 工作量）
	//
	// 放在 Decision 上而不是只放在候选明细里：访问日志与决策日志只带一份
	// Decision，而"这一次的预测值与预算"是解释选点的第一手证据——
	// 缺了它，报告里只能看到"选了谁"，看不到"为什么是它"。
	PredictedTTFTMS     float64
	PredictedTPOTMS     float64
	TTFTBudgetMS        float64
	TPOTBudgetMS        float64
	TTFTSlackMS         float64
	TPOTSlackMS         float64
	ViolationReason     string
	SignalConfidence    string
	PrefixSavingTokens  int64
	ProjectedDecodeLoad float64
	// ProjectedDecodeTokens / ProjectedActiveStreams 是投影负载的另两个分量
	// （在途输出 Token 与解码流数），service_curve 的三个自变量必须一起读。
	ProjectedDecodeTokens  int64
	ProjectedActiveStreams float64
	// BudgetSource 说明本次预算的来源（config / frozen / provisional /
	// candidates / none），与每个候选上的同名读数一致。
	BudgetSource string
	// ServiceCurveSource 是选中候选基准 TPOT 的来源，TPOTCaliber 是它的口径。
	ServiceCurveSource    string
	TPOTCaliber           string
	ConservativeTTFTMS    float64
	TTFTUnderestimateQMS  float64
	TTFTResidualSamples   int
	TTFTResidualSource    string
	TTFTSignalAgeMS       float64
	TTFTSignalValid       bool
	TTFTStalePenaltyMS    float64
	TTFTUncertaintyMS     float64
	TTFTNearBest          bool
	PredictionGuardMode   string
	PredictionGuardReason string
}

// Explain 生成决策的可读说明，写入访问日志。
func (d *Decision) Explain() string {
	if d == nil {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("选中 ")
	sb.WriteString(d.Chosen)
	sb.WriteString(fmt.Sprintf(" (cost=%.4f, 策略=%s)", d.Cost, d.Strategy))
	if len(d.Rejected) > 0 {
		sb.WriteString("; 剔除 ")
		for i, r := range d.Rejected {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(r.InstanceID)
			sb.WriteString("(")
			sb.WriteString(string(r.Reason))
			sb.WriteString(")")
		}
	}
	return sb.String()
}

// Explain 返回一次"只打分不决策"的诊断结果，用于排查调度倾斜。
//
// 与 Pick 的区别：它不预留、不改变任何状态，因此可以随时调用而
// 不影响线上行为。存在的理由是——调度倾斜这类问题**只看最终分布
// 无法定位**：必须看到同一时刻两个实例各自的成本分项，
// 才能判断是哪个因子把决策推向了一侧。
//
// 返回每个候选的完整 ScoreBreakdown、集群统计与预留状态。
func (s *Scheduler) Explain(model string, body []byte) ([]ScoreBreakdown, registry.ClusterStats, map[string]int, error) {
	if s.reg == nil {
		return nil, registry.ClusterStats{}, nil, ErrNoEndpoint
	}

	cfg := s.routeConfig()
	load := s.captureSchedLoad()

	views := s.reg.RoutingInstances(model)
	if len(views) == 0 {
		return nil, registry.ClusterStats{}, nil, ErrNoEndpoint
	}
	if cfg.Strategy == StrategyWeightedCost {
		load.setConcurrencyScale(views)
	}

	stats := registry.StatsFromViews(views)
	stats.MedianTTFTMS = freshMedianTTFT(views, stats.MedianTTFTMS)
	stats.MedianTPOTMS = freshMedianTPOT(views, stats.MedianTPOTMS)
	clusterPrefill := freshMedianPrefill(views, 0)

	needTokens := 0
	if s.est != nil {
		needTokens = s.est.EstimateContextTokens(model, body)
	}
	expectedOutput := parseExpectedOutputTokens(body, cfg)

	// 诊断口径与决策口径保持一致：分池开启时按同一档位权重打分，
	// 否则 Explain 给出的成本分与真正决定选点的成本分不是同一个数——
	// 那会让"看一眼"得出的结论与线上行为相反。
	class := cfg.OutputPools.Classify(expectedOutput)
	weights := cfg.Weights
	if cfg.OutputPools.Enabled {
		weights = cfg.OutputPools.WeightsFor(class, cfg.Weights)
	}
	// 诊断口径与决策口径**必须逐字一致**（本次修正的一处既有差异）：
	//
	//	Pick   传给 scoreWith 的是 requiredTokens = needTokens + ContextSafetyMarginTokens
	//	Explain 此前传的是 needTokens
	//
	// 两者相差一个安全余量（默认 128），于是同一个实例的 `ContextRatio`
	// 在决策路径与诊断路径上不是同一个数——`/debug/instances?explain=`
	// 给出的"为什么它被避开"因此可能指向一个线上并不成立的结论。
	// 本次把它对齐，并把 `workTokens`（Token 工作量口径，含预计输出）
	// 按同一公式算出来，供服务曲线的 projected_decode_load 使用。
	requiredTokens := needTokens + cfg.ContextSafetyMarginTokens
	workTokens := needTokens + expectedOutput + cfg.ContextSafetyMarginTokens
	if workTokens < 0 {
		workTokens = 0
	}

	out := make([]ScoreBreakdown, 0, len(views))
	// 诊断口径与决策口径保持一致：亲和覆盖的集群中位数用同一批实例、
	// 同一套 TPOT 取值规则算出来，否则"看一眼"得到的覆盖系数与线上
	// 真正生效的不是同一个数。
	ovrCtx := scoreContext{Config: scoreConfigFrom(cfg), ConfigSet: true, Load: load, promptTokens: needTokens, evictionAt: time.Now()}
	if cfg.AffinityOverride.Enabled {
		ovrCtx.AffinityOverride.Enabled = true
		ovrCtx.AffinityOverride.MedianPressure, ovrCtx.AffinityOverride.MedianValid =
			s.clusterMedianDecodePressure(views, stats)
		ovrCtx.OverloadStates = make(map[string]OverloadState, len(views))
		for _, v := range views {
			ovrCtx.OverloadStates[v.ID] = s.overloadStateOf(v.ID)
		}
		// 与 Pick 同口径：诊断看到的亲和有效值必须就是决定选点的那个值。
		// ⚠️ 已知差异（先于本次改动存在）：诊断接口以 nil body 调用打分，
		// 因此 PrefixKey 在诊断面上恒为空串 ⇒ 热点份额系数不参与诊断打分。
		// 这与 ContextNorm 的口径差异同源（诊断与决策的输入不同），
		// 在接口文档里写明。
		ovrCtx.PrefixKey = s.prefixKeyOf(body)
		ovrCtx.ClusterSize = len(views)
		ovrCtx.AffinityKey = ovrCtx.PrefixKey
	} else if s.affinity != nil {
		ovrCtx.AffinityKey = s.prefixKeyOf(body)
	}
	ovrCtx.pressureAffinity, ovrCtx.continuationInstance = s.prepareRoutingAffinity(model, body)
	ovrCtx.softPDLegacyCoverage = s.softPDLegacyCoverage(ovrCtx, body)
	state, _ := s.prefillPicks.Load(model)
	pickState, _ := state.(*modelPickState)
	s.applyColdPrefixHint(&ovrCtx, model, body, views, pickState, false)
	for _, v := range views {
		// Explain observes the same per-instance limit without advancing the controller.
		budget, cv, _ := s.effectiveAdmissionBudget(v, cfg, time.Now(), false)
		ovrCtx.affinityRequestLimit = budget.MaxInflightRequests
		b := s.scoreWith(v, requiredTokens, stats, weights, body, ovrCtx)
		b.PromptTokens = needTokens
		applyInputFirstTokenCost(&b, v, needTokens, cfg)
		b.ExpectedOutputTokens = expectedOutput
		b.OutputClass = class.String()
		b.EffectiveTokensInflight = s.effectiveTokensInflightFrom(v, load)
		b.RawTokensInflight = v.Signals.TokensInflight
		if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled {
			s.applyWeightedPredictionGuard(&b, class, cfg.PredictionGuard, time.Now(), v.Signals.LastSampleAt, v.Signals.EWMASamples > 0)
		}
		if cfg.Overload.Enabled {
			// 只读当前状态，**不推进状态机**：诊断行为不得改变被诊断的系统。
			ev := s.evaluateOverload(v, stats, cfg)
			b.TokenRatio = ev.TokenRatio
			b.TPOTWorsenStreak = ev.WorsenStreak
			b.OverloadState = s.overloadStateOf(v.ID).String()
		}
		if cfg.Strategy == StrategyEstimatedCompletion {
			eta := s.estimateEta(v, needTokens, expectedOutput, stats, clusterPrefill, cfg)
			b.EtaMS = clampEta(eta.EtaMS)
			b.EtaQueueMS, b.EtaPrefillMS, b.EtaDecodeMS = eta.QueueMS, eta.PrefillMS, eta.DecodeMS
			b.EtaSource = eta.Source
			b.EtaImputed = !eta.Valid
			b.DecodeCapacity = eta.Capacity
			b.InstantTPOTMS = eta.TPOTMS
			b.InstantTPOTValid = eta.TPOTValid
			b.Cost = b.EtaMS
			b.CostUnit = "ms"
		}
		if cfg.Strategy == StrategyCapacityAware {
			// 容量感知模式下 Explain 必须用**同一个准则**算出 Cost，
			// 否则诊断接口给出的成本分与真正决定选点的那个数不是一回事——
			// 那会让"看一眼"得出的结论与线上行为相反（与分池、亲和覆盖
			// 在 Explain 上的处理同一条要求）。
			//
			// advance=false：**只读最近一次有效吞吐，不推进 EWMA**。
			// 让诊断行为改变被诊断的系统，与禁止事项 11 对过载状态机的要求
			// 同源。代价是诊断看到的吞吐是"上一次写入的值"而不是含本次
			// 观测的新值——这个偏差在 `capacity_source=last` 上是可见的。
			work := s.capacityScoreOf(v, stats, cfg.Capacity, false)
			b.Cost = work.Score
			b.CostUnit = "capacity"
			b.CapacityWork = work.Total
			b.CapacityWorkRunning = work.Running
			b.CapacityWorkWaiting = work.Waiting
			b.CapacityWorkTokens = work.Tokens
			b.CapacityTokensPerSec = work.TokensPerSecond
			b.CapacitySource = work.CapacitySource
			b.CapacityStale = work.CapacityStale
			b.WaitingRequestsSource = work.WaitingSrc
			b.KVPressurePenalty = work.KVPenalty
			b.KVPressureRatio = work.KVRatio
			b.KVPressureValid = work.KVValid
			b.P95TPOTMS = work.P95TPOTMS
			b.PredictedWaitMS = work.PredictedWaitMS
			b.Uncertainty = work.Uncertainty
			// KV 硬过滤的状态也**只读**地标出来：否则诊断看到某个实例
			// 分数最低却"没被选中"，会以为调度器选错了，而真相是它被
			// 硬过滤剔除了。advance=false 保证这一步不推进迟滞状态。
			if _, detail, drop := s.kvPressureVerdict(v, cfg.Capacity, false); drop {
				b.OverloadState = string(ReasonKVPressure) + ": " + detail
			}
		}
		if cfg.Strategy == StrategyServiceCurve {
			// 服务曲线模式下 Explain 必须用**同一个函数**算出预测值与
			// 排序键，否则诊断接口给出的比值与真正决定选点的那个数
			// 不是一回事——那会让"看一眼"得出的结论与线上行为相反
			// （与分池、亲和覆盖、容量感知在 Explain 上的处理同一条要求）。
			//
			// 与 Pick 的唯一差别是 `advance=false` 的预算推导：
			// **不冻结**按档基线（冻结写状态）。这与禁止事项 11
			// "不得在 Explain 路径上推进过载状态机"同源。
			cell, cellOK := s.ServiceCellFor(v.ID, class)
			proj := s.projectService(v, stats, cell, cellOK,
				needTokens, expectedOutput, workTokens, 0, clusterPrefill, cfg)
			b.PredictedTTFTMS = proj.PredictedTTFTMS
			b.PredictedTPOTMS = proj.PredictedTPOTMS
			b.PredictedQueueWaitMS = proj.QueueWaitMS
			b.PredictedPrefillMS = proj.PrefillMS
			b.ShadowPredictedQueueWaitMS = proj.ShadowPredictedQueueWaitMS
			b.QueuePredictionSource = proj.QueuePredictionSource
			b.QueueModelConfidence = proj.QueueModelConfidence
			b.QueueModelKneePressure = proj.QueueModelKneePressure
			b.QueueModelSlopeMSPerPressure = proj.QueueModelSlopeMSPerPressure
			b.QueueModelSamples = proj.QueueModelSamples
			b.QueueModelValid = proj.QueueModelValid
			b.ProjectedDecodeLoad = proj.ProjectedLoad
			b.DecodeLoadComparison = proj.DecodeLoadComparison
			b.ProjectedDecodeTokens = proj.ProjectedTokens
			b.ProjectedActiveStreams = proj.ProjectedStreams
			b.KneeConcurrency = proj.Knee
			b.ServiceAmplification = proj.Amplification
			b.SignalConfidence = proj.Confidence
			b.ServiceCurveSource = proj.TPOTSource
			b.TPOTCaliber = proj.TPOTCaliber
			b.ServiceCellSamples = proj.CellSamples
			b.CostUnit = "ratio"
			// 诊断面与决策面同口径：这里的 `PrefixSavingTokens` 与 `Pick`
			// 里填的是**同一个**门控后排序键（`TieSavingTokens()`）。
			// 两处必须同一语义：诊断面若仍填未门控值，"排序键用了什么"
			// 在 `?explain=` 上就不可复核（缺陷 A4 的报告面残留）。
			b.PrefixSavingTokens = b.TieSavingTokens()
		}
		// 动态并发与尾保护：**只读**（advance=false），不推进冷却、
		// 不推进连续窗口计数、不改变槽位。诊断行为不得改变被诊断的系统。
		if cv.Enabled {
			b.AdaptiveSlots = cv.Slots
			b.TailGuard = cv.InGuard
			b.TailGuardReason = cv.GuardReason
			b.TailMS = cv.TailMS
			b.BaselineTPOTMS = cv.BaselineMS
			b.TailValid = cv.TailValid
		}
		out = append(out, b)
	}
	applySoftPD(out, cfg.SoftPD)

	reserved := make(map[string]int, len(views))
	for _, v := range views {
		reserved[v.ID] = s.reservedFor(v.ID)
	}

	// 服务曲线：预算与排序键在所有候选算完之后统一填。
	// **advance=false**：不冻结按档基线（诊断不得改变被诊断的系统）。
	if cfg.Strategy == StrategyServiceCurve {
		base := s.baselineFor(class, cfg.ServiceCurve, time.Now(), false)
		s.applyBudgets(out, base, cfg.ServiceCurve)
	}
	if cfg.Strategy == StrategyWeightedCost && cfg.PredictionGuard.Enabled && len(out) > 0 {
		bestCost := out[0].Cost
		for i := range out {
			bestCost = math.Min(bestCost, out[i].Cost)
		}
		epsilon := weightedTTFTTieEpsilon(out, bestCost, cfg.TieEpsilon, cfg.PredictionGuard)
		weightedTTFTTieCutoff(out, bestCost, epsilon, cfg.PredictionGuard)
	}

	return out, stats, reserved, nil
}

// attachDecisionInputs runs only after a selected backend has been fixed. It
// adds provenance to already-computed scores and cannot affect ranking.
func attachDecisionInputs(dec *Decision, views []registry.InstanceView) {
	byID := make(map[string]*registry.InstanceView, len(views))
	var latestTTFTSample, latestTPOTSample time.Time
	for i := range views {
		v := &views[i]
		byID[v.ID] = v
		if v.Signals.EWMASamples > 0 && (v.Signals.LastSampleAt.IsZero() || time.Since(v.Signals.LastSampleAt) <= stalenessFull) && v.Signals.LastSampleAt.After(latestTTFTSample) {
			latestTTFTSample = v.Signals.LastSampleAt
		}
		if v.Signals.EWMATPOTSamples > 0 && (v.Signals.LastDecodeSampleAt.IsZero() || time.Since(v.Signals.LastDecodeSampleAt) <= stalenessFull) && v.Signals.LastDecodeSampleAt.After(latestTPOTSample) {
			latestTPOTSample = v.Signals.LastDecodeSampleAt
		}
	}
	for i := range dec.Candidates {
		if v, ok := byID[dec.Candidates[i].InstanceID]; ok {
			dec.Candidates[i].DecisionInputs = decisionInputsFor(*v, dec.Candidates[i])
			for j := range dec.Candidates[i].DecisionInputs {
				e := &dec.Candidates[i].DecisionInputs[j]
				if e.Source == "cluster_aggregate" {
					switch e.Field {
					case "ewma_ttft_ms":
						e.SourceSampleAt = latestTTFTSample
					case "effective_tpot_ms":
						e.SourceSampleAt = latestTPOTSample
					}
				}
			}
		}
	}
}

// decisionInputsFor snapshots the exact per-candidate inputs that can feed
// routing. Values come only from InstanceView captured before selection;
// unavailable values retain their explicit fallback provenance.
func decisionInputsFor(v registry.InstanceView, b ScoreBreakdown) []DecisionInputEvidence {
	s := v.Signals
	localAt := v.CapturedAt
	if localAt.IsZero() {
		localAt = s.UpdatedAt
	}
	backendAt := s.MetricsScrapedAt
	items := make([]DecisionInputEvidence, 0, 23)
	add := func(name string, value any, valid bool, participated bool, source string, at time.Time, fallback string) {
		items = append(items, DecisionInputEvidence{Field: name, Value: value, Valid: valid, Participated: participated, Source: source, SourceSampleAt: at, FallbackUsed: fallback != "", FallbackReason: fallback})
	}
	backend := func(name string, value any, valid, participated bool) {
		reason := ""
		if participated && !valid {
			reason = "field unavailable; neutral/unknown value used by routing"
		}
		add(name, value, valid, participated, "backend_scrape", backendAt, reason)
	}
	backend("gpu_usage", s.GPUUsage, s.GPUValid, true)
	backend("backend_running", s.BackendRunning, s.BackendRunningVal, true)
	backend("queue_depth", s.QueueDepth, s.QueueDepthVal, true)
	backend("decode_queue_depth", s.DecodeQueueDepth, s.DecodeQueueDepthVal, b.DecodeQueueValid || b.Contribution["decode_queue"] != 0)
	backend("decoding_tokens", s.DecodingTokens, s.DecodingTokensVal, b.DecodeTokensValid || b.Contribution["decode_tokens"] != 0)
	backend("kv_cache_usage", s.KVCacheUsage, s.KVCacheUsageVal, b.KVPressureValid)
	backend("backend_tpot_ms", s.BackendTPOTMS, s.BackendTPOTMSVal, b.TPOTSource == "backend")
	backend("backend_decode_tokens_ps", s.BackendDecodeTokensPS, s.BackendDecodeTokensPSVal, b.ServiceCurveSource == "backend_metrics")
	backend("backend_prompt_tokens_ps", s.BackendPromptTokensPS, s.BackendPromptTokensPSVal, false)
	backend("backend_prefix_cached_tokens", s.BackendPrefixCachedTokens, s.BackendPrefixCachedTokensVal, b.AffinityRaw > 0)
	backend("backend_prefix_cache_queries", s.BackendPrefixCacheQueries, s.BackendPrefixCacheQueriesVal, b.AffinityRaw > 0)
	backend("backend_prefix_hit_rate", s.BackendPrefixCacheHitRate, s.BackendPrefixCacheHitRateVal, false)
	add("gateway_concurrency", s.Concurrency, true, true, "local_ledger", localAt, "")
	add("effective_inflight", b.EffectiveInflight, true, true, "local_ledger", localAt, "")
	add("concurrency_scale", b.ConcurrencyScale, true, b.Contribution["concurrency"] != 0, "local_ledger", localAt, "")
	add("tokens_inflight", s.TokensInflight, true, true, "local_ledger", localAt, "")
	add("active_decode", s.ActiveDecode, true, true, "local_ledger", localAt, "")
	ttftSource, ttftAt, ttftFallback := "request_path_ewma", s.LastSampleAt, ""
	if s.EWMASamples == 0 {
		ttftSource = "cluster_aggregate"
		ttftAt = time.Time{}
		ttftFallback = "candidate has no request-path TTFT sample; cluster median aggregate used"
	} else if b.TTFTStale {
		ttftFallback = "request-path TTFT sample stale; decayed toward cluster median"
	}
	add("ewma_ttft_ms", b.RawTTFTMS, s.EWMASamples > 0, true, ttftSource, ttftAt, ttftFallback)
	tpotSource, tpotAt, tpotFallback := "request_path_ewma", s.LastDecodeSampleAt, ""
	switch b.TPOTSource {
	case "instant_token":
		tpotAt = s.InstantTPOTTokenAt
	case "backend":
		tpotSource = "backend_scrape"
		tpotAt = backendAt
		tpotFallback = "request-path EWMA unavailable; backend TPOT used"
	case "cluster":
		tpotSource = "cluster_aggregate"
		tpotAt = time.Time{}
		tpotFallback = "request-path EWMA and backend TPOT unavailable; cluster median aggregate used"
	case "none":
		tpotSource = "fallback"
		tpotAt = time.Time{}
		tpotFallback = "no TPOT source available"
	}
	if b.TPOTTokenFallbackReason != "" {
		if tpotFallback != "" {
			tpotFallback += "; "
		}
		tpotFallback += b.TPOTTokenFallbackReason
	}
	add("effective_tpot_ms", b.RawTPOTMS, b.TPOTSource != "none", true, tpotSource, tpotAt, tpotFallback)
	longUsed := b.LongRequestValid || b.Contribution["long_request"] != 0
	longFallback := ""
	if longUsed && !b.LongRequestValid {
		longFallback = "no request-path length samples; neutral prior used"
	}
	add("long_request_ratio", s.LongRequestRatio, s.LongRequestSamples > 0, longUsed, "request_path_ewma", s.LastDecodeSampleAt, longFallback)
	add("prefill_ms_per_token", s.EWMAPrefillMSPerToken, s.PrefillSamples > 0, b.ServiceCurveSource == "request_path_ewma", "request_path_ewma", s.LastPrefillSampleAt, "")
	add("instant_tpot_token_ms", s.InstantTPOTTokenMS, s.InstantTPOTTokenSamples > 0, b.ServiceCurveSource == "request_path_ewma" || b.TPOTSource == "instant_token", "request_path_ewma", s.InstantTPOTTokenAt, "")
	curveSource := "fallback"
	curveAt := time.Time{}
	curveFallback := "service-curve source is recorded on the candidate score; no underlying sample timestamp is exposed by this source"
	if strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
		curveFallback = "service-curve calibration unavailable; fallback source is " + strings.TrimPrefix(b.ServiceCurveSource, "fallback_")
	}
	if strings.Contains(b.ServiceCurveSource, "ewma") {
		curveSource = "request_path_ewma"
		curveAt = s.LastDecodeSampleAt
		if !strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
			curveFallback = ""
		}
	}
	if strings.Contains(b.ServiceCurveSource, "backend") {
		curveSource = "backend_scrape"
		curveAt = backendAt
		if !strings.HasPrefix(b.ServiceCurveSource, "fallback_") {
			curveFallback = ""
		}
	}
	curveUsed := b.ServiceCurveSource != "" || b.PredictedTPOTMS != 0
	curveValid := b.SignalConfidence != "invalid" && b.PredictedTPOTMS > 0
	if curveValid && !strings.HasPrefix(b.ServiceCurveSource, "fallback_") && curveSource != "fallback" {
		curveFallback = ""
	}
	add("service_curve_predicted_tpot_ms", b.PredictedTPOTMS, curveValid, curveUsed, curveSource, curveAt, curveFallback)
	return items
}
