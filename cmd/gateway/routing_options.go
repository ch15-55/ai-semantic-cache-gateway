// 模块边界声明
// 职责 熔断、队列、服务曲线和预测参数装配。
// 接口文档 docs/interfaces/gateway.md

package main

import (
	"fmt"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// gatewayQueueConfig maps queue options through the M0 effective-value contract.
func gatewayBreakerConfig(cfg *config.Config) registry.BreakerConfig {
	failure, success, cooldown := cfg.BreakerSettings()
	outlier := cfg.Breaker.Outlier
	slowFloor, slowConfirm := cfg.OutlierSlowSettings()
	return registry.BreakerConfig{
		FailureThreshold: failure,
		SuccessThreshold: success,
		ProbeTTFTLimit:   time.Duration(cfg.Retry.FirstChunkTimeoutMS) * time.Millisecond,
		Cooldown:         cooldown,
		Outlier: registry.OutlierConfig{
			WindowSeconds:    outlier.WindowSeconds,
			MinRequests:      outlier.MinRequests,
			ErrorRate:        outlier.ErrorRate,
			SlowRatio:        outlier.SlowRatio,
			MinSlowTTFTMS:    float64(slowFloor),
			SlowConfirmTicks: slowConfirm,
			MaxCooldown:      time.Duration(outlier.MaxCooldownMS) * time.Millisecond,
			KeepOne:          outlier.KeepOne,
		},
	}
}

func gatewayQueueConfig(cfg *config.Config) routing.QueueConfig {
	qc := routing.DefaultQueueConfig()
	qc.Enabled = cfg.Routing.Queue.Enabled
	qc.SLO = routing.QueueSLOFromConfig(cfg.Routing.Queue.SLO)
	copy(qc.InputBuckets[:], cfg.Routing.Queue.InputBuckets)
	copy(qc.InputWeights[:], cfg.Routing.Queue.InputWeights)
	qc.ReleaseAffinityScan = cfg.Routing.Queue.ReleaseAffinityScan
	if v := cfg.Routing.Queue.ShortCapacity; v > 0 {
		qc.ShortCapacity = v
	}
	if v := cfg.Routing.Queue.LongCapacity; v > 0 {
		qc.LongCapacity = v
	}
	if v := cfg.Routing.Queue.LongReservedShare; v > 0 {
		qc.LongReservedShare = v
	}
	if v := cfg.Routing.Queue.MaxWaitMS; v > 0 {
		qc.MaxWaitMS = v
	}
	if v := cfg.Routing.Queue.RetryIntervalMS; v > 0 {
		qc.RetryIntervalMS = v
	}
	qc.TokenRatePerInstance = cfg.Routing.Queue.TokenRatePerInstance
	qc.TokenBurstPerInstance = cfg.Routing.Queue.TokenBurstPerInstance
	// 长请求老化阈值（M9）：0（默认）= 不启用，放行顺序与引入它之前一致。
	qc.AgingMS = cfg.Routing.Queue.AgingMS
	// 复检次数上限（缺陷 D2 —— 有效等待上限）：M0 只负责解析与校验，
	// **装配在 M12**（`EffectiveQueueMaxRedispatchAttempts()` 是唯一权威）。
	//
	// 不接这一行，`routing.queue.max_redispatch_attempts` 永远不可达，
	// 症状是"声明的等待上限（例如 2000ms）实际在 ~100ms 就被复检用尽拒掉"
	// ——"配置被接受但从不生效"的又一实例，而且它会污染 TTFT 与 503 率。
	qc.MaxRedispatchAttempts = cfg.EffectiveQueueMaxRedispatchAttempts()
	return qc
}

// applyServiceCurveConfig 把 `routing.service_curve` 的运营取值叠加到 M7 的
// 调度配置上。
//
// # 为什么只覆盖"配置里写了的项"
//
// 起点是 `routing.DefaultConfig()`（`ServiceCurve` 是零值），而 M7 的
// `NewScheduler` 随后会调 `normalizeServiceCurveConfig` 逐字段补齐默认值。
// 因此"没写"必须**保持 0**、让 M7 去填——这样缺省配置的路由行为与引入本段
// 之前逐位一致，而 M7 的默认值仍然只有一个真相来源（铁律 6）。
//
// # 为什么有三个指针键
//
// `window_ttl_ms` / `knee_slope_default` / `tie_epsilon` 的 0 是**合法且与
// "没写"不同**的运营取值（不过期 / 不建模放大 / 沿用 `routing.tie_epsilon`）。
// 它们一旦用普通数值，`nil` 与"显式 0"就会被折成同一个值：
//
//	用 `> 0` 守卫 ⇒ 显式 0 到不了运行时，"0 = 不过期"永远配不出来；
//	无条件赋值   ⇒ "没写"被写成 0，M7 的 60000ms / 0.08 / 0.02 永远不可达。
//
// 两种写法都制造"配置项看起来生效、实际被零值吃掉"，因此这一处必须用指针
// 表达三态——与 `CumulativeShareMargin`、`capacity.kv_pressure_threshold`
// 是同一处置方式。
//
// # 为什么单独一个函数
//
// M0 与 M7 各有一份结构（M0 是纯数据模块，按依赖方向不能 import M7）。
// 这份字段对应关系只在这里出现一次，并且能被 cmd/gateway 的单测直接调用验证
// "运营值确实到了运行时的那个字段"，而不是靠读这两份结构去猜。
func applyServiceCurveConfig(sc *routing.Config, c config.RoutingServiceCurveConf) {
	if sc == nil {
		return
	}
	sc.ServiceCurve.DecodeLoadMode = c.DecodeLoadMode
	sc.ServiceCurve.DecodeExposureTraining = c.DecodeExposureTraining
	sc.ServiceCurve.TTFTQueueMode = c.TTFTQueueMode
	if c.WindowSamples > 0 {
		sc.ServiceCurve.WindowSamples = c.WindowSamples
	}
	if c.WindowTTLMS != nil {
		sc.ServiceCurve.WindowTTLMS = *c.WindowTTLMS
	}
	if c.MinSamples > 0 {
		sc.ServiceCurve.MinSamples = c.MinSamples
	}
	if c.KneeTolerance > 0 {
		sc.ServiceCurve.KneeTolerance = c.KneeTolerance
	}
	if c.KneeSlopeDefault != nil {
		sc.ServiceCurve.KneeSlopeDefault = *c.KneeSlopeDefault
	}
	// 0 = 复用 amplification_guard.knee_inflight，与"没写"同值，故用普通数值。
	if c.KneeFallbackStreams > 0 {
		sc.ServiceCurve.KneeFallbackStreams = c.KneeFallbackStreams
	}
	// 0 = 不建模派发开销，同样与"没写"同值。它必须由实测定标给出，
	// 没标定就不该凭空填数。
	if c.MaxAmplification > 0 {
		sc.ServiceCurve.MaxAmplification = c.MaxAmplification
	}
	if c.TTFTBudgetRatio > 0 {
		sc.ServiceCurve.TTFTBudgetRatio = c.TTFTBudgetRatio
	}
	if c.TPOTBudgetRatio > 0 {
		sc.ServiceCurve.TPOTBudgetRatio = c.TPOTBudgetRatio
	}
	if c.GatewayDispatchOverheadMS > 0 {
		sc.ServiceCurve.GatewayDispatchOverheadMS = c.GatewayDispatchOverheadMS
	}
	// 空/缺省表示"没有任何按档基线"，此时 M7 按「冻结 → 窗口临时值 →
	// 候选参考量」三级回退并把来源记进 budget_source。因此只有非空才覆盖。
	if len(c.BaselineTTFTP99MS) > 0 {
		sc.ServiceCurve.BaselineTTFTP99MS = c.BaselineTTFTP99MS
	}
	if len(c.BaselinePureTPOTP99MS) > 0 {
		sc.ServiceCurve.BaselinePureTPOTP99MS = c.BaselinePureTPOTP99MS
	}
	if c.BaselineWarmupSamples > 0 {
		sc.ServiceCurve.BaselineWarmupSamples = c.BaselineWarmupSamples
	}
	if c.TieEpsilon != nil {
		sc.ServiceCurve.TieEpsilon = *c.TieEpsilon
	}
}

// applyPredictionGuardConfig copies M0's frozen shadow parameters into M7.
func applyPredictionGuardConfig(sc *routing.Config, c config.RoutingPredictionGuardConf) {
	if sc == nil {
		return
	}
	pg := routing.DefaultPredictionGuardConfig()
	pg.Enabled = c.Enabled
	if c.Mode != "" {
		pg.Mode = c.Mode
	}
	if c.WindowSamples > 0 {
		pg.WindowSamples = c.WindowSamples
	}
	if c.WindowTTLMS > 0 {
		pg.WindowTTLMS = c.WindowTTLMS
	}
	if c.MinSamples > 0 {
		pg.MinSamples = c.MinSamples
	}
	if c.UnderestimateQuantile > 0 {
		pg.UnderestimateQuantile = c.UnderestimateQuantile
	}
	if c.FallbackUnderestimateMS > 0 {
		pg.FallbackUnderestimateMS = c.FallbackUnderestimateMS
	}
	if c.StaleAfterMS > 0 {
		pg.StaleAfterMS = c.StaleAfterMS
	}
	if c.StalePenaltyMS > 0 {
		pg.StalePenaltyMS = c.StalePenaltyMS
	}
	if c.UncertaintyMS > 0 {
		pg.UncertaintyMS = c.UncertaintyMS
	}
	pg.WeightedCostMaxDelta = c.WeightedCostMaxDelta
	pg.WeightedTPOTMaxRatio = c.WeightedTPOTMaxRatio
	pg.WeightedInflightMax = c.WeightedInflightMax
	sc.PredictionGuard = pg
}

func predictionGuardDescription(c routing.PredictionGuardConfig) string {
	if !c.Enabled {
		return "off"
	}
	return fmt.Sprintf("enabled(mode=%s,window=%d,ttl=%dms,min_samples=%d,q=%.2f,fallback=%.1fms,stale_after=%dms,stale_penalty=%.1fms,uncertainty=%.1fms,weighted_cost_max_delta=%.4f,weighted_tpot_max_ratio=%.4f,weighted_inflight_max=%d)", c.Mode, c.WindowSamples, c.WindowTTLMS, c.MinSamples, c.UnderestimateQuantile, c.FallbackUnderestimateMS, c.StaleAfterMS, c.StalePenaltyMS, c.UncertaintyMS, c.WeightedCostMaxDelta, c.WeightedTPOTMaxRatio, c.WeightedInflightMax)
}
