// 模块边界声明
// 职责 流式解码采样与指标发布。
// 接口文档 docs/interfaces/api.md

package api

import (
	"time"

	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// reportDecodeObservation 把一次流式请求的收尾观测上报给 M7 的服务曲线。
//
// # 为什么需要这条链路
//
// "{后端 × 输出档位}" 的窗口回答的是"**这一档**请求发给这台实例，TTFT 与
// 纯 decode TPOT 大概是多少、拐点并发在哪"。前两个数只有请求收尾时才知道，
// 档位只有 M11 手上的 `Decision.OutputClass` 才知道——M7 在 `Pick` 时既看不到
// 结果也不知道结论，因此必须由 M11 把事实回灌。M4 不参与：档位是 M7 的概念
// （`OutputClass`），把它写进注册中心的信号会让 M4 承担一个它不认识的口径。
//
// # 边界（必须一起读）
//
// 本函数**只上报事实**：时延、Token 数、排队时长、档位、块数。聚合、EWMA、
// 拐点估计、预算推导与选点全部留在 M7。接入层不做任何过滤、评分、准入或
// 排队判定——那四件事只有 M7 有资格做（否则会出现第二套真相来源）。
//
// # 命中/回放不产生观测（强制）
//
// `cache_status ∈ {HIT, MERGED}` 的请求**没有真实的后端 decode 阶段**：
// 它们的耗时与输出 Token 无关，把它们喂进窗口会同时压低 TPOT 均值与
// TTFT 均值，让"命中率高"看起来像"后端变快了"。因此这条路径直接返回。
// （`L3_HIT` / `SEMANTIC` 属于更高层的语义缓存命中，同样走 HIT 分支。）
//
// # 单位为毫秒，未知用 0 表示"本次没有样本"
//
// `tpotPureValid` 为 false 时上报的是"本次没有 decode TPOT 样本"，
// M7 据此**不推进该格的 TPOT 统计**，而不是记一个 0 ——
// 记 0 会让这台实例在窗口里看起来"每 Token 零耗时"。
func (s *Server) reportDecodeObservation(
	inst *registry.Instance,
	decision *routing.Decision,
	ttftMS float64,
	trainingTPOT serviceCurveTPOTSample,
	decodeExposure routing.DecodeLoadExposure,
	chunks int64,
	fields map[string]any,
) {
	if s == nil || s.sched == nil || inst == nil || decision == nil {
		return
	}
	// 命中 / 回放不产生观测：没有真实的后端 decode 阶段。
	if cs, _ := fields["cache_status"].(string); cs == cacheStatusHit || cs == cacheStatusMerged {
		return
	}
	queueWaitMS := float64(s.queueWaited(fields).Milliseconds())
	if fields["stage_timing_valid"] == true {
		if predicted, ok := fields["predicted_queue_wait_ms"].(float64); ok {
			fields["queue_stage_prediction_valid"] = true
			fields["queue_stage_prediction_error_ms"] = predicted - getFloatField(fields, "stage_queue_wait_ms")
		}
		if predicted, ok := fields["predicted_prefill_ms"].(float64); ok {
			fields["prefill_stage_prediction_valid"] = true
			fields["prefill_stage_prediction_error_ms"] = predicted - getFloatField(fields, "stage_prefill_ms")
		}
	}

	// 档位解析失败时用短档：档位只影响归格，绝不改变任何判定；
	// 而"没有档位"会让这条观测无处可放，等于丢掉一次样本。
	class, ok := routing.ParseOutputClass(decision.OutputClass)
	if !ok {
		class = routing.OutputClassShort
	}

	obs := routing.ServiceObservation{
		InstanceID:               inst.ID,
		Class:                    class,
		TTFTMS:                   ttftMS,
		TTFTFromUpstreamDispatch: true,
		QueueWaitMS:              queueWaitMS,
		PromptTokens:             decision.PromptTokens,
		ExpectedOutput:           decision.ExpectedOutputTokens,
		DecodeMS:                 trainingTPOT.DecodeMS,
		CompletionTokens:         trainingTPOT.Output,
		GeneratedChunks:          chunks,
		// 服务曲线只训练后端明确报告的生成速度。交付窗口观测仍由
		// DecodeObservation 维护并兼容输出，但其输出分母跨越了首内容前
		// 已生成的数据，不能代表这个时间窗口里的服务速度。
		TPOTPureMS:              trainingTPOT.TPOTMS,
		TPOTValid:               trainingTPOT.Valid,
		TPOTReason:              trainingTPOT.Reason,
		DecodeExposure:          decodeExposure,
		StageQueueWaitMS:        getFloatField(fields, "stage_queue_wait_ms"),
		StagePrefillMS:          getFloatField(fields, "stage_prefill_ms"),
		StageTimingValid:        fields["stage_timing_valid"] == true,
		QueuePressureAtDecision: getFloatField(fields, "queue_pressure_at_decision"),
	}
	fields["decode_load_exposure"] = decodeExposure
	s.sched.ObserveDecode(obs)
}

func getFloatField(fields map[string]any, key string) float64 {
	if value, ok := fields[key].(float64); ok {
		return value
	}
	return 0
}

// progressSettings 返回流式实时进度上报的口径（块间隔与时间间隔）。
//
// 两者都来自配置（routing.progress.*），未配置时回落到与 M0 文档一致的
// 默认值 16 块 / 500ms：**这两个数字决定瞬时 TPOT 的采样窗口**，
// 属于信号口径而不是实现细节，因此必须可以在不重新编译的前提下调整。
//
// 为什么 M11 只读配置、不持有常量：阈值集中在 M0，才有"改一处、
// 全链路一致"的可能；散落一份在接入层就是第二个真相来源。
func (s *Server) progressSettings() (chunkInterval, intervalMS int) {
	chunkInterval, intervalMS = 16, 500
	if s == nil {
		return chunkInterval, intervalMS
	}
	cfg := s.cfg.Load()
	if cfg == nil {
		return chunkInterval, intervalMS
	}
	if v := cfg.Routing.Progress.ChunkInterval; v > 0 {
		chunkInterval = v
	}
	if v := cfg.Routing.Progress.IntervalMS; v > 0 {
		intervalMS = v
	}
	return chunkInterval, intervalMS
}

// recordStreamMetrics 记录流式请求的 TPOT 与 Token 用量。
//
// TPOT = (最后 Token 时间 − 首 Token 时间) / (输出 Token 数 − 1)。
// 分母减 1 的原因：首 Token 的耗时已经计入 TTFT，若再算进生成阶段
// 会把 TPOT 系统性低估——在短回答场景下误差尤其明显。
//
// 输出 Token 数取自流末尾的 usage 分片。拿不到 usage 时**不记录** TPOT，
// 而不是用分片数近似：分片边界是实现细节，用它算出的 TPOT 不具备
// 跨引擎可比性，写进报告会误导结论。
//
// ---- B15 冻结 §1：这里构造**唯一**的 DecodeObservation ----
//
// 本轮起，纯解码 TPOT（`tpot_pure_ms`）不再由各处各算一遍，而是
// 在本函数里构造**一次**、不可变的 `DecodeObservation`，再由
// `publishDecodeObservation` 分发给五个投影面：
//
//	访问日志 / Prometheus / Registry(EWMA) / ?explain= 近期信号 / 调度器预测输入
//
// 合并审查的判据是"仓库里是否还存在第二处 `DecodeMS /` 或
// `/ (CompletionTokens-1)`"：本仓库现在恰好有两处，**都在
// `decode_observation.go` 里**，各对应一个口径——
//
//	newDecodeObservation  纯解码 TPOT（不含网关排队）→ 冻结 §1 的 TPOTPureMS
//	inclusiveTPOTMS       含网关排队的 TPOT → 既有 tpot_seconds 的口径
//
// 两者由**同一次** genMS / queueWaitMS / completionTokens 派生，因此
// "排队占了多少"可以从两个口径直接相减得到。既有 `tpot_seconds`
// 的数值语义**一字未改**（它必须保持含排队，见 metrics.md）。
func (s *Server) recordStreamMetrics(ttft float64, collector *streamCollector, decision *routing.Decision,
	fields map[string]any, inst *registry.Instance, work *registry.WorkTicket, start, firstTokenAt time.Time,
	chunks int64, decodeExposure *decodeExposureCollector,
) {
	if collector.usageSeen {
		fields["prompt_tokens"] = collector.promptTokens
		fields["completion_tokens"] = collector.completionTokens
	}
	model, _ := fields["model"].(string)
	className := ""
	if decision != nil {
		className = decision.OutputClass
	}

	// ---- 末 Token 锚点：usage 优先，缺失时退回后端自报的 `timings` ----
	//
	// 为什么必须有第二条来源（实测缺陷，不是预防性改动）：
	// llama.cpp **只在客户端显式要求** `stream_options.include_usage` 时才发
	// `usage` 分片，而网关刻意不注入这个参数（不改变对外上行契约）。
	// 于是真机路径上每一条流式请求都拿不到 usage ⇒ `LastTokenSeen=false`
	// ⇒ `tpot_pure_ms` 与 `reason="ok"` 的样本数恒为 **0**：
	// 纯解码 TPOT 这把卡尺在真机上根本没有数据。
	//
	// `timings` 块则**无条件**出现，且实测只在**末块**（带 finish_reason 的
	// 那一个）——`predicted_n` 就是输出 Token 数。收集器保存的是最后一个
	// timings chunk（见 streamCollector.scanTimings），这里**每请求只解析一次**。
	//
	// ⚠️ 两条口径的分工不得混淆：
	//   · `predicted_n` 只是**锚点来源之一**，用来喂 DecodeObservation；
	//   · `predicted_per_token_ms` **只做交叉校验**，绝不参与 tpot_pure_ms 的
	//     计算——否则就是第二个真相来源，正是冻结 §1 要消除的形态。
	//
	// `timings` 在这里**只解析一次**，两处使用（本次请求内）：
	//   ① 末 Token 锚点（`predicted_n`，仅在没有 usage 时启用）
	//   ② 前缀命中收益的逐请求真值（`cache_n` / `prompt_n` / `prompt_ms`），
	//      交给 M7 的 `ObservePrefixHit` —— 单价判定（`prompt_n` 下限、
	//      聚合兜底、不可估计时**清掉**旧读数）全部留在 M7，M11 只上报事实。
	// 解析因此**不再**只发生在"缺 usage"的分支里：usage 存在时同样要喂
	// ②（否则收益闸的单价来源为空），但仍然**恰好一次**。
	var timings routing.PerRequestTimings
	timingsKnown := false
	if len(collector.timingsChunk) > 0 {
		if t, terr := routing.ParsePerRequestTimings(collector.timingsChunk); terr == nil {
			timings, timingsKnown = t, true
		}
	}
	var trainingTPOT serviceCurveTPOTSample
	if len(collector.mockDiagnosticChunk) > 0 {
		// Explicit Mock contract wins only when present. Invalid Mock metadata
		// remains unavailable; it is never reinterpreted as llama.cpp timings.
		trainingTPOT = newMockDiagnosticTPOTSample(collector.mockDiagnosticChunk, collector.usageSeen, collector.completionTokens)
	} else {
		trainingTPOT = newServiceCurveTPOTSample(timings, timingsKnown, collector.usageSeen, collector.completionTokens)
	}
	fields["service_curve_tpot_contract"] = serviceCurveTPOTContract
	fields["service_curve_tpot_source"] = trainingTPOT.Source
	fields["service_curve_tpot_unit"] = trainingTPOT.Unit
	fields["service_curve_tpot_valid"] = trainingTPOT.Valid
	fields["service_curve_tpot_reason"] = trainingTPOT.Reason
	if trainingTPOT.Valid {
		fields["service_curve_tpot_ms"] = trainingTPOT.TPOTMS
		fields["service_curve_output_units"] = trainingTPOT.Output
		fields["service_curve_decode_ms"] = trainingTPOT.DecodeMS
	} else {
		fields["service_curve_tpot_exclusion_reason"] = trainingTPOT.Reason
	}

	anchorTokens := collector.completionTokens
	anchorOK := collector.usageSeen
	anchorSource := decodeAnchorUsage
	var backendTPOTMS float64
	var backendTPOTKnown bool
	if !anchorOK && timingsKnown && timings.PredictedNOk && timings.PredictedN > 0 {
		anchorTokens = int(timings.PredictedN)
		anchorOK = true
		anchorSource = decodeAnchorTimings
		backendTPOTMS, backendTPOTKnown = timings.PredictedPerTokenMS, timings.PredictedPerTokenMSOk
	}

	// ---- ② 前缀命中收益：把**同一次**解析结果喂给 M7（修复 A4 的前置缺陷）----
	//
	// 不接这一口的后果不是"少一个诊断字段"，而是**收益闸的单价来源为空**：
	// `prefix_saving_ms` 恒不可得 ⇒ 软化那条路形同不存在（break 照旧生效）。
	//
	// 单价由 M7 的 `TimingPolicy` 判定，M11 **不**在这里做任何过滤或折算：
	// 尤其**不得**拿 `prompt_ms / prompt_n` 在 `prompt_n` 很小时的商当单价
	// （实测 `prompt_n=1` 时它会给出 `1139 × 22.956 = 26,147ms` 的"省下的
	// prefill"，而诚实值 ≈590ms —— 量纲错到能支配整条判据）。
	//
	// 只在**真实拿到 timings** 时上报：没有 timings 时 M7 侧不会有新读数，
	// 也不会被这次调用"清掉"（清读数的判定权在 M7 的策略里，不在调用次数上）。
	if timingsKnown && s.sched != nil {
		backendID, _ := fields["backend_id"].(string)
		if inst != nil && inst.ID != "" {
			backendID = inst.ID
		}
		if backendID != "" {
			unitMS, unitOK := s.sched.ObservePrefixHit(backendID, timings)
			// 把**这一口的返回值**写进访问日志：单价链此前是完全不可见的
			// ——"M11 到底有没有喂进一个可用的样本"只能去读 M7 的状态。
			// 不写 0：`prefix_unit_ms=0` 会被读成"单价为零"（无限便宜），
			// 而真实语义是"这一次没有可用的单价"。
			fields["prefix_unit_valid"] = unitOK
			if unitOK {
				fields["prefix_unit_ms"] = unitMS
			} else if !timings.CacheNOk || timings.CacheN <= 0 {
				// M11 能判定的那一半：这次请求**根本没命中**前缀缓存，
				// 因此它不携带任何"命中值多少钱"的信息（M7 也会早退）。
				fields["prefix_unit_reason"] = "no_prefix_hit"
			} else {
				// 有命中但单价不可估计（`prompt_n` 低于下限且无聚合兜底）：
				// 原因取 M7 的口径，M11 不自己编。
				fields["prefix_unit_reason"] = timings.UnitRateUnavailableReason(s.sched.TimingPolicy())
			}
		}
	}

	if !anchorOK {
		// 已经收到 [DONE] 却既没有 usage、也没有 timings ⇒ 末 Token 的锚点未知。
		// 仍然记一次观测（Valid=false），否则"上游不返回任何 Token 计数"这件事
		// 在指标上完全不可见，只能去翻日志猜。
		fields["decode_anchor"] = decodeAnchorNone
		obs := newDecodeObservation(decodeObservationInput{
			Stream:         true,
			FirstTokenSeen: ttft >= 0,
			LastTokenSeen:  false,
		})
		s.publishDecodeObservation(fields, obs, model, className, inst)
		return
	}
	fields["decode_anchor"] = anchorSource
	if fields[sloObservationField] != nil {
		fields[sloAnchorTokensField] = anchorTokens
	}
	if s.metrics != nil {
		// Token 用量指标**仍然只认 usage**：`timings.prompt_n` 是"真正需要
		// prefill 的 token 数"（**不含**前缀缓存命中的部分），拿它当 prompt
		// token 会系统性低估。取样集合与改动前逐条一致。
		s.metrics.RecordTokens(model, collector.promptTokens, collector.completionTokens)
	}

	// 时间戳**只取一次**：`nowMS` 同时供含排队与纯解码两个口径使用，
	// 因此"排队占了多少"这个减法不会掺进两次取时钟的抖动。
	nowMS := float64(time.Since(start).Milliseconds())

	// 含网关排队的 TPOT（既有 tpot_seconds 的口径）。条件与改写前
	// **逐条一致**：输出 Token 数 > 1、首 Token 有效（`ttft > 0`）、genMS > 0。
	//
	// 它的取样集合**仍然只由 usage 决定**（`collector.usageSeen`）：这是既有
	// 对外口径的样本群，不因为新增了 timings 锚点而扩大。纯解码一侧的新样本
	// 走下面的 DecodeObservation（它本来就有独立的 reason 与 valid 位）。
	if collector.usageSeen && collector.completionTokens > 1 && ttft > 0 {
		if tpotMS, ok := inclusiveTPOTMS(nowMS-ttft, int64(collector.completionTokens)); ok {
			fields["tpot_ms"] = tpotMS
			if s.metrics != nil {
				backendID, _ := fields["backend_id"].(string)
				s.metrics.ObserveTPOT(model, backendID, time.Duration(tpotMS*float64(time.Millisecond)))
			}
		}
	}

	// ---- 唯一的纯解码观测（冻结 §1）----
	//
	// ⚠️ `FirstTokenSeen` 用 `ttft >= 0` 而不是 `ttft > 0`：
	// `firstTokenMS` 的哨兵初值是 **-1**，因此 `0` 表示"首 Token 在请求
	// 起点同一毫秒内到达"（**已观测到**），而 `-1` 才是"没观测到"。
	// 用 `> 0` 会把前者误报成 `no_first_token`——把"网关测不出来"与
	// "根本没测"混为一谈，而两者的处置方式完全不同。
	//
	// 这一处**只影响新增字段的 reason 判定**：既有 `tpot_ms` 的门槛
	// 在上面保持 `ttft > 0` 不变，因此它的取样集合一字未改。
	// ---- 纯解码窗口：**两个时刻相减**（裁决：结构上消除双减法）----
	//
	// 窗口 = 末 Token 时刻 − 首 Token 时刻，取的是**时刻之差**，而不是
	// "两个自请求起点的时长相减、再补一次排队扣除"。`firstTokenAt` 与收尾
	// 这一次取时钟之间没有别的东西，因此**没有可减错的东西**：排队发生在
	// 首 Token **之前**，天然落在窗口之外，不需要也不允许再扣一次。
	//
	// ⚠️ **不得把 `queue_wait_ms` 加回来当"修正项"**：`ttft` 自请求到达起算、
	// 已经含过排队，再扣一次就是本轮修掉的缺陷——排队过的请求 `tpot_pure_ms`
	// 系统性偏低（实测一条 3.04×），排队超过解码时长者落进 `gen_ms_le_0`
	// 而**整条退出卡尺**，被剔掉的恰是"排队最久"的那一类 ⇒ 过载时 P99 偏快。
	//
	// 退出卡尺**不是隐形的**：任何非正窗口都会落到 `reason=gen_ms_le_0`，
	// 由 `routecache_decode_observation_total{reason}` 计数；报告必须把
	// "剔除条数 / 总条数"一并写出（只给幸存的 P99 会掩盖偏差方向）。
	var genMS float64
	if !firstTokenAt.IsZero() {
		if g := float64(time.Since(firstTokenAt).Milliseconds()); g > 0 {
			genMS = g
		}
	}
	obs := newDecodeObservation(decodeObservationInput{
		Stream:           true,
		FirstTokenSeen:   ttft >= 0,
		LastTokenSeen:    true,
		GenMS:            genMS,
		CompletionTokens: int64(anchorTokens),
	})

	s.publishDecodeObservation(fields, obs, model, className, inst)

	// ---- 后端自报纯 TPOT 的交叉校验（只报告，不参与计算）----
	//
	// `timings.predicted_per_token_ms` 与网关的 `tpot_pure_ms` 是**同一个物理量
	// 的两个独立测量**（两者的分母都是 `predicted_n − 1`，见 M7 接口文档）。
	// 因此它可以**外部证伪**"网关的除法算对了没有"——这是第一次有这种可能。
	//
	// ⚠️ 它**不是**第二个真相来源：`tpot_pure_ms` 仍然只由 newDecodeObservation
	// 计算。这里写进访问日志的只是两个数的比值；两者不一致时按**缺陷**上报，
	// 不做任何"调和"（例如取平均），否则就等于把偏差藏起来。
	if backendTPOTKnown {
		fields["backend_tpot_pure_ms"] = backendTPOTMS
		if ratio, consistent, known := routing.PureTPOTCrossCheck(backendTPOTMS, obs.TPOTPureMS, 0); known {
			fields["tpot_crosscheck_ratio"] = ratio
			fields["tpot_crosscheck_consistent"] = consistent
		}
	}

	// 把本次 decode 阶段的观测写进 M4，作为 TPOT 感知路由的信号源。
	//
	// **喂的是同一个 DecodeObservation 的 TPOTPureMS**（冻结 §1 的第三处）：
	// 纯解码、不含网关排队。这样"抢占式排队变长"不会再被误读成
	// "后端变慢"，`/debug/instances` 的 ewma_tpot_ms 与调度器的预测值
	// 也自动与 `tpot_pure_ms` 同口径。
	//
	// Valid=false 时 TPOTPureMS 为 0，M4 侧据此**不更新 TPOT EWMA**
	// （它只接受 > 0 的样本），但仍记录输出长度样本——"拿不到 TTFT"
	// 的请求不该丢掉长请求占比，这一点与改写前一致。
	//
	// 输出长度样本（长请求占比的输入）**不受观测是否有效影响**。
	if inst != nil {
		alpha := 0.2
		if s.reg != nil {
			alpha = s.reg.EWMAAlpha()
		}
		// 单位修正版（M6）：除原有的两项观测外，额外把块口径的瞬时
		// TPOT 用**本次请求真实的"块/Token"比值**折算成 Token 口径。
		//
		// 折算因子来自两处，优先级明确：
		//   ① 本次流末 usage 的真实比值（generatedChunks / (completionTokens−1)）
		//   ② 配置的兜底系数 routing.progress.fallback_tokens_per_chunk
		//      （0 = 不折算，此时不写新信号）
		// 两者都拿不到时不写新信号，**既有块口径信号原样保留**——
		// 于是"这次没测到"不会退化成"这台每 Token 零耗时"。
		if work != nil {
			chunks = work.Generated()
		}
		fallback := 0.0
		if cfg := s.cfg.Load(); cfg != nil {
			fallback = cfg.Routing.Progress.FallbackTokensPerChunk
		}
		// M4 的 TPOT EWMA 是 M7 的服务曲线冷启动回退来源，因此也只能
		// 接受同口径的后端计时。交付窗口估计保留在兼容指标中，但不更新
		// 该在线服务速度信号；未知值传 0 只跳过 TPOT 更新，长度/块信号
		// 仍按既有路径记录。
		instantTPOT := 0.0
		if trainingTPOT.Valid {
			instantTPOT = trainingTPOT.TPOTMS
		}
		inst.OnRequestDecodeUnit(alpha, instantTPOT, anchorTokens, chunks, fallback)
	}

	// ④ M7 服务曲线：把本次观测上报给调度器，落到 {后端 × 输出档位} 窗口。
	//
	// M11 只负责**上报事实**（这一次的时延、Token 数、排队与档位），
	// 聚合、拐点估计、预算与打分全部留在 M7——这是"编排与决策分离"
	// 这条边界的落点：接入层不参与任何过滤/评分/准入判定。
	// 同一个不可变观测对象喂 M7：`obs` 就是上面投影层构造的那一个，
	// 因此调度器窗口与访问日志/`?explain=` 读的是**同一份事实**。
	//
	// `int(obs.CompletionTokens)` 的窄化是安全的：它来自单次响应的流末
	// usage 分片或末块 `timings.predicted_n`，量级是单请求输出 Token 数，
	// 远不会溢出 int。
	s.reportDecodeObservation(inst, decision, upstreamFirstVisibleTTFTMS(fields), trainingTPOT, decodeExposure.Finish(time.Now()), chunks, fields)
	s.reportDecodeGuardObservation(decision, firstTokenAt, trainingTPOT, fields)
}
