// 模块边界声明
// 职责 调度和实例依赖装配。
// 接口文档 docs/interfaces/gateway.md

package main

import (
	"context"
	"fmt"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/collector"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// buildDynamicRouting 装配 P1 的治理层与调度层。
func buildDynamicRouting(ctx context.Context, cfg *config.Config, logger *accesslog.Logger) (*registry.Registry, *routing.Scheduler, *collector.Collector, error) {
	breakerCfg := gatewayBreakerConfig(cfg)

	alpha := cfg.Routing.EWMAAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	reg := registry.New(cfg, registry.Options{
		ObserveBreakerTransition: func(change registry.BreakerTransition) {
			if logger == nil {
				return
			}
			fields := map[string]any{
				"instance": change.InstanceID, "model": change.Model, "reason": change.Reason,
				"previous": change.Previous.String(), "breaker": change.Next.String(), "healthy": change.Healthy,
				"live_instances": change.LiveInstances, "serving_instances": change.ServingInstances,
			}
			if change.Reason == "probe_failure" && change.Detail != "" {
				fields["probe_error"] = change.Detail
			}
			if change.OutlierWindow != nil {
				fields["outlier_window"] = change.OutlierWindow
			}
			if change.Next == registry.BreakerOpen || !change.Healthy {
				logger.Warn("breaker_transition", fields)
			} else {
				logger.Info("breaker_transition", fields)
			}
		},
		CapacityObserverEnabled: cfg.Routing.CapacityObserver.Enabled,
		EWMAAlpha:               alpha,
		// 长输出请求的判定阈值：与熔断阈值一样由调用方从 M0 读出后传入，
		// 0 表示未配置，由 M4 用自己的默认值（256）接管。
		LongOutputTokens: cfg.Collector.LongOutputTokens,
		// 瞬时 TPOT 的平滑系数与观测窗口：它们决定"实时"到底有多实时，
		// 属于信号口径，同样由调用方从 M0 读出后传入。
		InstantTPOTAlpha: cfg.Routing.Progress.InstantAlpha,
		TPOTWindow:       cfg.Routing.Progress.TPOTWindow,
		// "块 → Token"的兜底折算系数（M6 单位修正）。0 = 不做折算，
		// 此时不写单位正确的那一份瞬时 TPOT，`estimated_completion`
		// 继续用块口径的值 —— 与引入本次修正之前逐位一致。
		FallbackTokensPerChunk: cfg.Routing.Progress.FallbackTokensPerChunk,
	})

	// 调度配置：未在 YAML 中出现的项一律回落到经过斟酌的默认值，
	// 使得最小配置也能得到合理行为。
	sc := routing.DefaultConfig()
	if cfg.Routing.ContextHardRatio != 0 {
		sc.ContextHardRatio = cfg.Routing.ContextHardRatio
	}
	sc.KVSoftLimit = cfg.Routing.KVSoftLimit
	sc.KVHardLimit = cfg.Routing.KVHardLimit
	sc.KVClusterLimit = cfg.Routing.KVClusterLimit
	sc.KVCapacityTokens = cfg.Routing.KVCapacityTokens
	sc.PrefillBurstCost = cfg.Routing.PrefillBurstCost
	if gamma := cfg.Routing.KVEvictionGamma; gamma != nil {
		sc.KVEvictionGamma = *gamma
	}
	sc.SoftPD = cfg.Routing.SoftPD
	sc.AffinityQueueSoftLimit = cfg.Routing.AffinityQueueSoftLimit
	sc.AffinityQueueSoftRatio = cfg.Routing.AffinityQueueSoftRatio
	sc.AffinityQueueSpill = routing.AffinityQueueSpill(cfg.Routing.AffinityQueueSpill)
	_, _, sc.PrefixMaxReplicas = cfg.PrefixOptions()
	sc.EWMAAlpha = alpha
	sc.Weights = routing.Weights{
		GPU:             cfg.Routing.Weights.GPU,
		Concurrency:     cfg.Routing.Weights.Concurrency,
		EWMATTFT:        cfg.Routing.Weights.EWMATTFT,
		Queue:           cfg.Routing.Weights.Queue,
		ContextMismatch: cfg.Routing.Weights.ContextMismatch,
		PrefixAffinity:  cfg.Routing.Weights.PrefixAffinity,
		// decode 负载感知四项。配置里没写时它们是 0（关闭），
		// 此时调度行为与引入这四项之前逐位一致。
		TPOT:         cfg.Routing.Weights.TPOT,
		DecodeQueue:  cfg.Routing.Weights.DecodeQueue,
		DecodeTokens: cfg.Routing.Weights.DecodeTokens,
		LongRequest:  cfg.Routing.Weights.LongRequest,
	}
	if cfg.Routing.MaxConcurrencyPerInstance > 0 {
		sc.MaxConcurrencyPerInstance = cfg.Routing.MaxConcurrencyPerInstance
	}
	if cfg.Routing.TTFTNormalizeMS > 0 {
		sc.TTFTNormalizeMS = cfg.Routing.TTFTNormalizeMS
	}
	if cfg.Routing.QueueNormalize > 0 {
		sc.QueueNormalize = cfg.Routing.QueueNormalize
	}
	// decode 负载的归一化上界同样只在配置给出正数时才覆盖默认值。
	// 特别提醒 tpot_normalize_ms：它的默认值 50 是按 TPOT 的量级定的，
	// 若误用 TTFT 的量级（数千毫秒），这一项会失去区分能力。
	if cfg.Routing.TPOTNormalizeMS > 0 {
		sc.TPOTNormalizeMS = cfg.Routing.TPOTNormalizeMS
	}
	if cfg.Routing.DecodeQueueNormalize > 0 {
		sc.DecodeQueueNormalize = cfg.Routing.DecodeQueueNormalize
	}
	if cfg.Routing.DecodeTokensNormalize > 0 {
		sc.DecodeTokensNormalize = cfg.Routing.DecodeTokensNormalize
	}
	if cfg.Routing.TieEpsilon > 0 {
		sc.TieEpsilon = cfg.Routing.TieEpsilon
	}
	sc.HysteresisBonus = cfg.Routing.HysteresisBonus
	// 指针语义：nil = 配置里没写 → 保留 DefaultConfig 的当前值 0（关闭）；
	// 显式写 0 同样关闭这道门控（用于消融实验）。
	if cfg.Routing.CumulativeShareMargin != nil {
		sc.CumulativeShareMargin = *cfg.Routing.CumulativeShareMargin
	}

	// 权重全为 0 说明配置里没有写 routing 段，此时使用默认权重。
	if sc.Weights.Sum() == 0 && sc.Weights.PrefixAffinity == 0 {
		sc.Weights = routing.DefaultWeights()
	}

	// ---- 预计完成时间调度与三级过载门 ----
	//
	// 装配规则与上面几项完全一致：**配置没写就保留 M7 的默认值**，
	// 只有显式给出正数才覆盖。策略名走 M0 的收敛方法，
	// 因此"配置里没写"等价于 weighted_cost（既有的加权评分）。
	sc.Strategy = cfg.RoutingStrategy()
	if cfg.Routing.Estimate.DecodeCapacity > 0 {
		sc.DecodeCapacity = cfg.Routing.Estimate.DecodeCapacity
	}
	if cfg.Routing.Estimate.DefaultOutputTokens > 0 {
		sc.DefaultOutputTokens = cfg.Routing.Estimate.DefaultOutputTokens
	}
	if cfg.Routing.Estimate.MaxTokensScanBytes > 0 {
		sc.MaxTokensScanBytes = cfg.Routing.Estimate.MaxTokensScanBytes
	}

	// 过载门从 M7 的默认阈值出发，逐字段用配置覆盖。
	//
	// **不整体替换**：只配了 token_budget_per_instance 的部署不应该因此
	// 丢掉其余阈值的默认值——那会让迟滞的进入/恢复比例变成 0，
	// 进而让状态机在阈值附近反复切换。
	oc := routing.DefaultOverloadConfig()
	oc.Enabled = cfg.Routing.Overload.Enabled
	if v := cfg.Routing.Overload.TokenBudgetPerInstance; v > 0 {
		oc.TokenBudgetPerInstance = v
	}
	if v := cfg.Routing.Overload.EnterRatio; v > 0 {
		oc.EnterRatio = v
	}
	if v := cfg.Routing.Overload.ExitRatio; v > 0 {
		oc.ExitRatio = v
	}
	if v := cfg.Routing.Overload.CongestEnterRatio; v > 0 {
		oc.CongestEnterRatio = v
	}
	if v := cfg.Routing.Overload.CongestExitRatio; v > 0 {
		oc.CongestExitRatio = v
	}
	if v := cfg.Routing.Overload.CongestedMaxOutputTokens; v > 0 {
		oc.CongestedMaxOutputTokens = v
	}
	if v := cfg.Routing.Overload.DecodeQueueThreshold; v > 0 {
		oc.DecodeQueueThreshold = v
	}
	if v := cfg.Routing.Overload.TPOTMedianRatio; v > 0 {
		oc.TPOTMedianRatio = v
	}
	if v := cfg.Routing.Overload.TPOTMedianExitRatio; v > 0 {
		oc.TPOTMedianExitRatio = v
	}
	if v := cfg.Routing.Overload.TPOTWorsenWindows; v > 0 {
		oc.TPOTWorsenWindows = v
	}
	if v := cfg.Routing.Overload.KVCacheThreshold; v > 0 {
		oc.KVCacheThreshold = v
	}
	if v := cfg.Routing.Overload.KVCacheExitRatio; v > 0 {
		oc.KVCacheExitRatio = v
	}
	sc.Overload = oc

	// 长短请求分池：从 M7 的建议默认值出发，逐字段用配置覆盖。
	//
	// 权重指针的语义在这里落地：配置里**没写**某一档（nil）时填 M7 的
	// 建议权重。理由是分池一旦打开，"这一档用什么权重"必须有一个明确的
	// 答案，而 nil 会让该档悄悄退回基础权重——那等于只开了一个没有作用的
	// 开关。想让某一档沿用基础权重，显式把该档写成与 routing.weights
	// 相同的值即可，这件事在配置里是可见的。
	//
	// 阈值与配额的覆盖规则与上面几段一致：0 表示"配置里没写"。
	pool := routing.DefaultOutputPoolConfig()
	pool.Enabled = cfg.Routing.OutputPools.Enabled
	if v := cfg.Routing.OutputPools.ShortMaxTokens; v > 0 {
		pool.ShortMaxTokens = v
	}
	if v := cfg.Routing.OutputPools.MediumMaxTokens; v > 0 {
		pool.MediumMaxTokens = v
	}
	if v := cfg.Routing.OutputPools.XLongMinTokens; v > 0 {
		pool.XLongMinTokens = v
	}
	if w := cfg.Routing.OutputPools.Weights.Short; w != nil {
		converted := toRoutingWeights(*w)
		pool.ShortWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.Medium; w != nil {
		converted := toRoutingWeights(*w)
		pool.MediumWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.Long; w != nil {
		converted := toRoutingWeights(*w)
		pool.LongWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.XLong; w != nil {
		converted := toRoutingWeights(*w)
		pool.XLongWeights = &converted
	}
	pool.XLongEndpoints = cfg.Routing.OutputPools.XLong.Endpoints
	if v := cfg.Routing.OutputPools.XLong.TokenBudgetPerInstance; v > 0 {
		pool.XLongTokenBudgetPerInstance = v
	}
	sc.OutputPools = pool

	// 动态覆盖前缀亲和（第 5 项方案）。
	//
	// 从 M7 的默认值出发逐字段覆盖，与上面几段同一约定：0 表示"配置里没写"。
	// `break_on_overload` 用指针表达"未写"：缺省为 **true**（第 5 项方案明确
	// 要求"若实例过载则直接打破亲和"），显式写 false 才关闭那一条。
	ao := routing.DefaultAffinityOverrideConfig()
	ao.Enabled = cfg.Routing.AffinityOverride.Enabled
	if v := cfg.Routing.AffinityOverride.ReduceRatio; v > 0 {
		ao.ReduceRatio = v
	}
	if v := cfg.Routing.AffinityOverride.BreakRatio; v > 0 {
		ao.BreakRatio = v
	}
	if v := cfg.Routing.AffinityOverride.FloorFactor; v > 0 {
		ao.FloorFactor = v
	}
	if v := cfg.Routing.AffinityOverride.BreakOnOverload; v != nil {
		ao.BreakOnOverload = *v
	}
	sc.AffinityOverride = ao

	// Queue defaults and explicit overrides share the M0 effective-value contract.
	sc.Queue = gatewayQueueConfig(cfg)

	// 前缀收益单价的「可估计性下限」（M0 键 `routing.timing.min_prompt_tokens_for_unit_rate`）。
	//
	// 同一类接线：M0 只解析与校验，装配在 M12。0 = 未配置 ⇒ 保留 M7 的
	// `DefaultMinPromptTokensForUnitRate`（16），因此不写这个键的行为与
	// 引入它之前逐位一致；写了才生效。
	// 它是缺陷 A4 的输入：`prompt_n` 很小时 `prompt_ms / prompt_n` 不是边际
	// 单价（`prompt_n=1` 时是"每请求固定开销除以 1"），拿它计价会量纲错到
	// 支配整条收益判据。判定本身在 M7 的 `TimingPolicy`，M12 只传值。
	if v := cfg.Routing.Timing.MinPromptTokensForUnitRate; v > 0 {
		sc.Timing.MinPromptTokensForUnitRate = v
	}

	// 容量感知评分（第 7 项）。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段用配置覆盖，0 表示
	// "配置里没写"。本段**没有 Enabled**——开关是 sc.Strategy 是否为
	// `capacity_aware`（第 526 行已装配），因此 OFF 面一次都不会读到这里。
	//
	// 例外是 `kv_pressure_threshold` 与 `tie_epsilon`：它们用**指针**表达三态
	// （nil = 未配置 → 用 M7 默认；显式 0 = 关闭硬过滤 / 沿用基础 tie 值）。
	// 若像其它键那样无条件赋值，`nil` 会被写成 0，于是"不写这一项"变成
	// "显式关闭"——M7 的默认值 0.90 与 0.002 永远不可达，而且
	// "这个部署到底开没开 KV 硬过滤"变成无法回答的问题。
	cc := routing.DefaultCapacityConfig()
	if v := cfg.Routing.Capacity.QueueWeight; v > 0 {
		cc.QueueWeight = v
	}
	if v := cfg.Routing.Capacity.TokenWeight; v > 0 {
		cc.TokenWeight = v
	}
	if v := cfg.Routing.Capacity.TargetTokens; v > 0 {
		cc.TargetTokens = v
	}
	if v := cfg.Routing.Capacity.KVPenaltySlope; v > 0 {
		cc.KVPenaltySlope = v
	}
	if v := cfg.Routing.Capacity.KVPressureThreshold; v != nil {
		cc.KVPressureThreshold = *v
	}
	if v := cfg.Routing.Capacity.KVPressureExitThreshold; v > 0 {
		cc.KVPressureExitThreshold = v
	}
	if v := cfg.Routing.Capacity.ThroughputAlpha; v > 0 {
		cc.ThroughputAlpha = v
	}
	if v := cfg.Routing.Capacity.ThroughputTTLMS; v > 0 {
		cc.ThroughputTTLMS = v
	}
	if v := cfg.Routing.Capacity.MinThroughput; v > 0 {
		cc.MinThroughput = v
	}
	if v := cfg.Routing.Capacity.TieEpsilon; v != nil {
		cc.TieEpsilon = *v
	}
	// 评分的扩展项（M10）：
	//
	//	score = work/capacity × kv_penalty
	//	      + beta  × p95_tpot / p95_tpot_normalize_ms
	//	      + gamma × predicted_wait_ms / queue_wait_normalize_ms
	//	      + uncertainty_weight × (1 − confidence)
	//
	// **四个权重默认 0（关闭）**：M7 的 capacityScoreOf 里，权重为 0 时
	// 每一项的贡献是**精确的 0**（不是"很小"），因此不配置时公式退化成
	// 纯 `work/capacity × kv_penalty`，与引入扩展项之前逐位一致。
	// 归一化参考与权重分开处理：参考值取 0 表示"用默认"，用它做分母
	// 之前 M7 会兜底（见 normalizeCapacityConfig）。
	if v := cfg.Routing.Capacity.BetaP95TPOT; v > 0 {
		cc.BetaP95TPOT = v
	}
	if v := cfg.Routing.Capacity.P95TPOTNormalizeMS; v > 0 {
		cc.P95TPOTNormalizeMS = v
	}
	if v := cfg.Routing.Capacity.GammaQueueWait; v > 0 {
		cc.GammaQueueWait = v
	}
	if v := cfg.Routing.Capacity.QueueWaitNormalizeMS; v > 0 {
		cc.QueueWaitNormalizeMS = v
	}
	if v := cfg.Routing.Capacity.UncertaintyWeight; v > 0 {
		cc.UncertaintyWeight = v
	}
	sc.Capacity = cc

	// 网关准入（第 8 项）。
	//
	// 三项预算**逐字段**覆盖 Default：只写了 max_decode_streams 的实例
	// 不应该因此丢掉 Default 里的 Token 预算——那会让"我只改了一项"变成
	// "另外两项被静默取消限制"。修正动作与 M7 的 BudgetFor 完全一致，
	// 两处必须同口径，否则配置里看到的与生效的不是同一份。
	adm := routing.DefaultAdmissionConfig()
	adm.Enabled = cfg.Routing.Admission.Enabled
	adm.Default = routing.AdmissionBudget{
		MaxInflightRequests:       cfg.Routing.Admission.Default.MaxInflightRequests,
		MaxWaitingRequests:        cfg.Routing.Admission.Default.MaxWaitingRequests,
		MaxInflightTokens:         cfg.Routing.Admission.Default.MaxInflightTokens,
		MaxDecodeStreams:          cfg.Routing.Admission.Default.MaxDecodeStreams,
		ReservedDecodeStreamsLong: cfg.Routing.Admission.Default.ReservedDecodeStreamsLong,
		MaxConns:                  cfg.Routing.Admission.Default.MaxConns,
	}
	if len(cfg.Routing.Admission.Overrides) > 0 {
		overrides := make(map[string]routing.AdmissionBudget, len(cfg.Routing.Admission.Overrides))
		for id, b := range cfg.Routing.Admission.Overrides {
			overrides[id] = routing.AdmissionBudget{
				MaxInflightRequests:       b.MaxInflightRequests,
				MaxWaitingRequests:        b.MaxWaitingRequests,
				MaxInflightTokens:         b.MaxInflightTokens,
				MaxDecodeStreams:          b.MaxDecodeStreams,
				ReservedDecodeStreamsLong: b.ReservedDecodeStreamsLong,
				MaxConns:                  b.MaxConns,
			}
		}
		adm.Overrides = overrides
	}
	if cfg.Routing.Admission.Fallback != "" {
		adm.Fallback = cfg.Routing.Admission.Fallback
	}
	sc.Admission = adm
	sc.InputIsolation = routing.InputIsolationConfig{
		Enabled:             cfg.Routing.InputIsolation.Enabled,
		InputTokenThreshold: cfg.Routing.InputIsolation.InputTokenThreshold,
		Members:             append([]string(nil), cfg.Routing.InputIsolation.Members...),
		ReservedSlots:       cfg.Routing.InputIsolation.ReservedSlots,
		Overflow:            cfg.Routing.InputIsolation.Overflow,
	}

	// TTFT / TPOT 双池切分：各自保留容量，关闭时候选集合不变。
	sc.Pools = routing.PoolConfig{
		Enabled:                  cfg.Routing.Pools.Enabled,
		TTFTMembers:              append([]string(nil), cfg.Routing.Pools.TTFT.Members...),
		TPOTMembers:              append([]string(nil), cfg.Routing.Pools.TPOT.Members...),
		TTFTReservedSlots:        cfg.Routing.Pools.TTFT.ReservedSlots,
		TPOTReservedSlots:        cfg.Routing.Pools.TPOT.ReservedSlots,
		TTFTOverflow:             cfg.Routing.Pools.TTFT.Overflow,
		TPOTOverflow:             cfg.Routing.Pools.TPOT.Overflow,
		TPOTOutputTokenThreshold: cfg.Routing.Pools.TPOTOutputTokenThreshold,
	}

	// 按后端 × 输出档位公平调度（第 9 项）。
	fs := routing.DefaultFairShareConfig()
	fs.Enabled = cfg.Routing.FairShare.Enabled
	if v := cfg.Routing.FairShare.Quantum; v > 0 {
		fs.Quantum = v
	}
	if len(cfg.Routing.FairShare.InstanceWeights) > 0 {
		w := make(map[string]float64, len(cfg.Routing.FairShare.InstanceWeights))
		for id, v := range cfg.Routing.FairShare.InstanceWeights {
			w[id] = v
		}
		fs.InstanceWeights = w
	}
	sc.FairShare = fs

	// 每后端动态并发控制（AIMD）与尾延迟保护。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段覆盖，0 表示"配置里没写"。
	// `baseline_p99_ms` 是例外：**0 是有意义的取值**（"用该实例自己的 EWMA
	// 作基线，即自相对判据"），因此无条件传递——规范要求把 OFF 面实测的
	// P99 写在配置里，那正是"基线不自我引用"的表达方式。
	ac := routing.DefaultAdaptiveConcurrencyConfig()
	ac.Enabled = cfg.Routing.Adaptive.Enabled
	if v := cfg.Routing.Adaptive.MinSlots; v > 0 {
		ac.MinSlots = v
	}
	if v := cfg.Routing.Adaptive.MaxSlots; v > 0 {
		ac.MaxSlots = v
	}
	if v := cfg.Routing.Adaptive.InitialSlots; v > 0 {
		ac.InitialSlots = v
	}
	if v := cfg.Routing.Adaptive.DecreaseFactor; v > 0 {
		ac.DecreaseFactor = v
	}
	if v := cfg.Routing.Adaptive.IncreaseStep; v > 0 {
		ac.IncreaseStep = v
	}
	if v := cfg.Routing.Adaptive.CooldownMS; v > 0 {
		ac.CooldownMS = v
	}
	if v := cfg.Routing.Adaptive.WorsenWindows; v > 0 {
		ac.WorsenWindows = v
	}
	ac.BaselineTailMS = cfg.Routing.Adaptive.BaselineTailMS
	if len(cfg.Routing.Adaptive.BaselineTailByInstance) > 0 {
		byInst := make(map[string]float64, len(cfg.Routing.Adaptive.BaselineTailByInstance))
		for id, v := range cfg.Routing.Adaptive.BaselineTailByInstance {
			byInst[id] = v
		}
		ac.BaselineTailByInstance = byInst
	}
	if v := cfg.Routing.Adaptive.TargetUtilization; v > 0 {
		ac.TargetUtilization = v
	}
	if v := cfg.Routing.Adaptive.TailAlpha; v > 0 {
		ac.TailAlpha = v
	}
	sc.Adaptive = ac

	tg := routing.DefaultTailGuardConfig()
	tg.Enabled = cfg.Routing.TailGuard.Enabled
	if v := cfg.Routing.TailGuard.TriggerRatio; v > 0 {
		tg.TriggerRatio = v
	}
	if v := cfg.Routing.TailGuard.RecoveryRatio; v > 0 {
		tg.RecoveryRatio = v
	}
	if v := cfg.Routing.TailGuard.WorsenWindows; v > 0 {
		tg.WorsenWindows = v
	}
	if v := cfg.Routing.TailGuard.HoldMS; v > 0 {
		tg.HoldMS = v
	}
	sc.TailGuard = tg

	// 放大守卫：与尾保护互补的一层（看"在途是不是越过了放大拐点"，
	// 而不是"尾延迟有没有恶化"）。默认关闭。
	ag := routing.DefaultAmplificationGuardConfig()
	ag.Enabled = cfg.Routing.AmplificationGuard.Enabled
	if v := cfg.Routing.AmplificationGuard.KneeInflight; v > 0 {
		ag.KneeInflight = v
	}
	if v := cfg.Routing.AmplificationGuard.TriggerRatio; v > 0 {
		ag.TriggerRatio = v
	}
	if v := cfg.Routing.AmplificationGuard.RecoveryRatio; v > 0 {
		ag.RecoveryRatio = v
	}
	if v := cfg.Routing.AmplificationGuard.WorsenWindows; v > 0 {
		ag.WorsenWindows = v
	}
	if v := cfg.Routing.AmplificationGuard.HoldMS; v > 0 {
		ag.HoldMS = v
	}
	sc.AmplificationGuard = ag

	// 服务曲线 + 双预算 slack（`strategy: service_curve`）。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段用配置覆盖，0 表示
	// "配置里没写"。本段**没有 Enabled**——开关是 sc.Strategy 是否为
	// `service_curve`（前面已装配），因此 OFF 面一次都不会读到这里。
	//
	// 这一段此前不可达：`routing.strategy: service_curve` 会被 Validate
	// 拒绝，而 M7 那些参数没有 YAML 标签。结果是服务曲线子系统在生产里
	// **测量但不决策**——`weighted_cost` 下照常采集单元格样本并写进
	// `?explain=`，而"按预测耗时与按档预算选点"的那半段永远跑不到。
	applyServiceCurveConfig(&sc, cfg.Routing.ServiceCurve)
	applyPredictionGuardConfig(&sc, cfg.Routing.PredictionGuard)
	applyDecodeGuardConfig(&sc, cfg.EffectiveDecodeGuard())
	if d := cfg.DistributedAdmissionSettings(); d.Enabled {
		opts := routing.DistributedAdmissionOptions{
			Addr: d.RedisAddr, Password: d.RedisPassword, KeyPrefix: d.KeyPrefix, GatewayID: d.GatewayID,
			TTL: time.Duration(d.LeaseTTLMS) * time.Millisecond, Heartbeat: time.Duration(d.HeartbeatIntervalMS) * time.Millisecond,
			Timeout: time.Duration(d.TimeoutMS) * time.Millisecond, FailOpen: d.FailOpen == nil || *d.FailOpen,
		}
		if d.RedisDB != nil {
			opts.DB = *d.RedisDB
		}
		sc.DistributedAdmission = &opts
	}

	estimator := estimate.New()
	sched, err := routing.NewScheduler(sc, reg, estimator)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("调度器配置非法: %w", err)
	}

	// 调度策略与三级过载门的生效状态。
	//
	// 单独记一条结构化日志，是因为这两个开关直接决定"这轮压测用的是哪套
	// 调度"，而它们在 YAML 里是分散的（strategy、overload.enabled）。
	// 事后翻日志时必须能一眼确认，而不是回去逐字读配置文件。
	logger.Info("routing_strategy_mode", map[string]any{
		"strategy":         sc.Strategy,
		"overload_enabled": sc.Overload.Enabled,
		"token_budget":     sc.Overload.TokenBudgetPerInstance,
		"decode_capacity":  sc.DecodeCapacity,
		"enter_ratio":      sc.Overload.EnterRatio,
		"exit_ratio":       sc.Overload.ExitRatio,
		// 长短请求分池的生效形态。它是四个分散字段（开关、三个阈值、
		// 超长档池与配额）的组合结果，事后翻日志时必须能一眼确认
		// "这轮实验到底开没开分池、超长档限制在哪些实例上"。
		"output_pools": sc.OutputPools.PoolDescription(),
		// 第 5 项：动态覆盖前缀亲和的生效形态（两个倍数阈值 + 降权幅度）。
		// 与分池同理——三个阈值分散在配置里，"这轮到底按什么阈值削亲和"
		// 必须能一眼确认，否则压测结果无法解释。
		"affinity_override": sc.AffinityOverride.AffinityOverrideDescription(),
		// 第 6 项：网关排队与背压的生效形态（队列容量、保留份额、
		// 等待上限、每实例 Token 速率）。
		"queue": sc.Queue.QueueDescription(),
		// 第 7 项：容量感知评分的生效形态（work 的三个权重、KV 软/硬阈值、
		// 吞吐估计的平滑与保鲜期、收窄后的 tie 阈值）。未选 capacity_aware
		// 策略时打印 `off(...)`——它同时证明"这一轮没有读这段配置"。
		"capacity": sc.Capacity.CapacityDescription(sc.Strategy),
		// 第 8 项：网关准入的生效形态（三项预算 + 按实例覆盖 + 回退策略）。
		"admission": sc.Admission.AdmissionDescription(),
		// 第 9 项：按后端 × 输出档位公平调度的生效形态。
		"fair_share": sc.FairShare.FairShareDescription(),
		// 每后端动态并发（AIMD）与尾延迟保护的生效形态。
		// 它们的槽位上下界、冷却、连续窗口数与基线都直接影响"这轮实验把
		// 并发压到了多少"，因此和排队/分池一样必须能一眼确认。
		"adaptive":   sc.Adaptive.AdaptiveDescription(),
		"tail_guard": sc.TailGuard.TailGuardDescription(),
		// 放大守卫：它回答的是"在途并发有没有越过后端的放大拐点，
		// 而且尾延迟确实随之上升"。未启用时打印 off，同样是
		// "这一轮没有读这段配置"的证据。
		"amplification_guard": sc.AmplificationGuard.AmplificationGuardDescription(),
		// 第 10 项：服务曲线 + 双预算 slack 的生效形态（窗口、拐点判据、
		// 两个预算比例、派发开销、按档基线来源）。未选 service_curve 策略时
		// 打印 `off(strategy=...)`——它同时证明"这一轮没有读这段配置"。
		//
		// 这一行是本次把该策略接上 YAML 的必要配套：M7 的
		// `normalizeServiceCurveConfig` 会把 0 补成默认值，
		// 因此"配了 0.70 结果生效 0.80"这类事只有读生效值才能发现。
		"service_curve":    sc.ServiceCurve.ServiceCurveDescription(sc.Strategy),
		"prediction_guard": predictionGuardDescription(sc.PredictionGuard),
	})

	return reg, sched, newBackendCollector(cfg, reg, breakerCfg, logger), nil
}

// toRoutingWeights 把 M0 的权重结构转成 M7 的权重结构。
//
// 两个结构字段一一对应但类型不同（M0 是纯数据结构、不依赖任何业务模块，
// M7 自己定义成本函数的权重）。把转换点集中在装配层是刻意的：
// 跨模块的字段对应关系只在这里出现一次，不会散落到业务模块里。
func toRoutingWeights(w config.RoutingWeights) routing.Weights {
	return routing.Weights{
		GPU:             w.GPU,
		Concurrency:     w.Concurrency,
		EWMATTFT:        w.EWMATTFT,
		Queue:           w.Queue,
		ContextMismatch: w.ContextMismatch,
		PrefixAffinity:  w.PrefixAffinity,
		TPOT:            w.TPOT,
		DecodeQueue:     w.DecodeQueue,
		DecodeTokens:    w.DecodeTokens,
		LongRequest:     w.LongRequest,
	}
}
