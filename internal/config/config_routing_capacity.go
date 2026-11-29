// 模块边界声明
// 职责 服务曲线、动态容量、尾保护与准入配置。
// 接口文档 docs/interfaces/config.md

package config

// RoutingServiceCurveConf 是服务曲线与双预算的参数（`routing.service_curve`）。
//
// # 与 `amplification_guard` / `tail_guard` 的分工
//
//	AmplificationGuard  回答"我们现在是不是已经站在后端的放大区里"
//	TailGuard           回答"尾延迟有没有相对基线恶化"
//	ServiceCurve        回答"按预测的 TTFT/TPOT 与按档预算比，哪个候选最该被选中"
//
// 前两者是**降放行速率**的守卫，本段是**选点准则**本身，因此它不是"又一道
// 门"而是另一种调度策略：不选 `service_curve` 时它一次都不会被读到。
//
// # 零值语义
//
// 与 M0 其它路段一致：0 表示"配置里没写"，由 M7 的 `normalizeServiceCurveConfig`
// 兜底（缺省配置下的路由行为与文档记录的默认值一致）。**例外**是三个键，
// 它们的 0 是合法且与"没写"不同的运营取值，因此用指针表达三态：
// `window_ttl_ms`（0 = 样本不过期）、`knee_slope_default`（0 = 不建模放大）、
// `tie_epsilon`（0 = 沿用 `routing.tie_epsilon`）。用普通数值会把"没写"
// 折成 0，于是这三项永远只能取到 0——那正是本项目反复踩过的
// "配置项看起来生效、实际被零值吃掉"。
type RoutingServiceCurveConf struct {
	// DecodeLoadMode selects legacy scoring, read-only shadow comparison, or
	// output-only decode load. Empty is legacy; production defaults stay unchanged.
	DecodeLoadMode         string `yaml:"decode_load_mode"`
	DecodeExposureTraining bool   `yaml:"decode_exposure_training"`
	// TTFTQueueMode selects legacy, observed, or observed_shadow TTFT queue prediction.
	TTFTQueueMode string `yaml:"ttft_queue_mode"`
	// WindowSamples 是每个 {后端 × 输出档位} 单元格保留的最近样本数。
	// 0 = 用 M7 默认 64。
	//
	// 拐点估计需要**同一并发档位上的重复观测**才能判断"过没过拐点"，
	// 样本太少会把一次抖动当成拐点。
	WindowSamples int `yaml:"window_samples"`

	// WindowTTLMS 是样本保鲜期（毫秒）。超期样本不参与聚合但保留在环形
	// 缓冲里等被覆盖。**0 是有意义的取值：不过期**（因此用指针区分"没写"）。
	WindowTTLMS *int `yaml:"window_ttl_ms"`

	// MinSamples 是置信度门槛：单元格有效样本数低于它 ⇒ `ConfidenceLow`，
	// 为 0 ⇒ `ConfidenceInvalid`。0 = 用 M7 默认 8。
	MinSamples int `yaml:"min_samples"`

	// KneeTolerance 是拐点判据：某并发档位的 TPOT 相对该实例观测到的
	// 最低上界高出超过这个比例即视为越过拐点。0 = 用 M7 默认 0.10。
	KneeTolerance float64 `yaml:"knee_tolerance"`

	// KneeSlopeDefault 是样本不足以估计斜率时使用的放大斜率（每多一条流）。
	// **0 是有意义的取值：不建模放大**。没写时由 M7 取默认 0.08。
	KneeSlopeDefault *float64 `yaml:"knee_slope_default"`

	// KneeFallbackStreams 是在线估计不可用时沿用的拐点并发。
	// **0（缺省）= 复用 `routing.amplification_guard.knee_inflight`**。
	//
	// 刻意复用而不是自带一个数：同一个系统里出现两个描述"后端从第几条流
	// 开始放大"的值，只会让报告里的占比无法解释（与 M2 的
	// `instance_inflight_above_knee_ratio` 共用同一个拐点是同一条理由）。
	KneeFallbackStreams float64 `yaml:"knee_fallback_streams"`

	// MaxAmplification 是放大系数的上限，必须 ≥ 1（小于 1 会变成"缩小"，
	// 方向反了）。0 = 用 M7 默认 4.0。
	MaxAmplification float64 `yaml:"max_amplification"`

	// TTFTBudgetRatio 是 TTFT 预算相对**按档**基线的比例。0 = 用 M7 默认 0.70
	// （要求预测值比基线 P99 好 30%）。取值必须在 (0, 1]。
	TTFTBudgetRatio float64 `yaml:"ttft_budget_ratio"`

	// TPOTBudgetRatio 是 TPOT 预算相对按档基线的比例。0 = 用 M7 默认 0.80。
	// 刻意比 TTFT 松：TPOT 的按档基线来自纯解码口径，噪声更小、更接近物理
	// 上限，卡得太紧会让全部候选一起"违约"，双预算退化成单预算。
	TPOTBudgetRatio float64 `yaml:"tpot_budget_ratio"`

	// GatewayDispatchOverheadMS 是网关派发的固定开销（毫秒），计入
	// `predicted_ttft`。**0 表示不建模**——它必须由实测定标给出，
	// 没有实测就不该凭空填一个数。
	GatewayDispatchOverheadMS float64 `yaml:"gateway_dispatch_overhead_ms"`

	// BaselineTTFTP99MS 是**按输出档位**的 TTFT P99 基线（档位名 → 毫秒）。
	//
	// 档位名是 M7 的受控枚举 `short` / `medium` / `long` / `xlong`
	// （`OutputClass.String()`）；写错档位名的键**不会被任何候选读到**，
	// 因此它加载即失败，而不是静默变成"这一档没有基线"。
	//
	// 缺一档或值为 0 = 该档没有配置基线，此时按「冻结 → 窗口临时值 →
	// 候选参考量」三级回退，并把来源记进 `budget_source`。
	BaselineTTFTP99MS map[string]float64 `yaml:"baseline_ttft_p99_ms"`

	// BaselinePureTPOTP99MS 是按输出档位的纯 decode TPOT P99 基线
	// （档位名 → 毫秒）。口径与访问日志 `tpot_pure_ms`、
	// M2 `decode_tpot_p99_seconds` 完全一致（同一份 decodeMS 派生）。
	BaselinePureTPOTP99MS map[string]float64 `yaml:"baseline_pure_tpot_p99_ms"`

	// BaselineWarmupSamples 是**冻结**按档基线所需的窗口样本数：达到它之后
	// 该档的 P99 被记下并不再改动。0 = 用 M7 默认 32。
	//
	// 不冻结的话基线会随负载一起漂移，双预算就变成了"相对自己"的自证。
	BaselineWarmupSamples int `yaml:"baseline_warmup_samples"`

	// TieEpsilon 是 `service_curve` 模式下的 tie 阈值（比值量纲，无量纲）。
	// **0（缺省）= 沿用 `routing.tie_epsilon`**（因此用指针区分"没写"）。
	//
	// 比值量纲与归一化成本分不同量级，这里给出的是**比值差**：
	// 0.02 表示"预测耗时在两成以内视为等价"。
	TieEpsilon *float64 `yaml:"tie_epsilon"`
}

// RoutingAmplificationGuardConf 是放大守卫的参数（`routing.amplification_guard`）。
//
// 触发条件是**两个条件同时成立**：
//
//	① 该实例的在途请求数 > knee_inflight（"已经站在放大区里"）
//	② 尾延迟代理信号连续 worsen_windows 个窗口高于基线 × trigger_ratio
//	   （"放大确实发生了"，判据与尾保护同一口径、同一信号）
//
// 触发后的动作是**降放行速率**：把该实例生效的解码流槽位压到
// `knee_inflight`（= 放大区下边界），**已有请求一个都不丢弃**；
// 恢复到 `recovery_ratio` 以下且并发回落到拐点以内后逐步开放。
type RoutingAmplificationGuardConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// KneeInflight 是后端的放大拐点（在途请求数）。0 = 用 M7 默认 6。
	//
	// 默认 6 来自本机 Mock 的 `tpotForCurrentLoad()` 实测（`inflight ≤ 6`
	// 不放大）；接真机时应按后端自己的批处理拐点重设。
	//
	// **同一个值还被 M2 的 `instance_inflight_above_knee_ratio` 使用**
	// （"有多长时间的比例处在放大区里"）。一个键两处消费是刻意的：
	// 若两处各有一个数字，"守卫在 6、指标按 8 算"，报告里的占比就无法
	// 解释守卫为什么触发。
	KneeInflight int64 `yaml:"knee_inflight"`

	// TriggerRatio 是进入守卫的倍数阈值（相对基线）。0 = 用 M7 默认 0.85。
	//
	// 与 `routing.tail_guard.trigger_ratio` **默认同值**：两者看的是同一个
	// 尾延迟代理信号，用不同的数只会让"到底哪个先触发"变成偶然。
	TriggerRatio float64 `yaml:"trigger_ratio"`

	// RecoveryRatio 是退出守卫的倍数阈值。必须严格小于 TriggerRatio。0 = 0.70。
	RecoveryRatio float64 `yaml:"recovery_ratio"`

	// WorsenWindows 是进入守卫所需的连续恶化窗口数。0 = 用 M7 默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// HoldMS 是守卫态的最短保持时间（毫秒）。0 = 用 M7 默认 10000。
	HoldMS int `yaml:"hold_ms"`
}

// RoutingAdaptiveConf 是每后端动态并发控制（AIMD）的参数（`routing.adaptive`）。
//
// **`Enabled` 缺省 false**：关闭时槽位恒等于配置预算。
//
// 控制目标（规范原文）：后端利用率约 75%~85%、TPOT P99 不超过基线的 80%、
// queue wait 不得无限增长。控制器实际优化的是尾延迟，"利用率"是它的结果，
// 因此 `target_utilization` 只用于诊断与报告，不参与控制律。
type RoutingAdaptiveConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// MinSlots / MaxSlots 是槽位上下界。0 = 用 M7 默认（1 / 64）。
	MinSlots int64 `yaml:"min_slots"`
	MaxSlots int64 `yaml:"max_slots"`

	// InitialSlots 是首次见到该实例时的槽位数。0 = 取 MinSlots。
	InitialSlots int64 `yaml:"initial_slots"`

	// DecreaseFactor 是乘性降的系数（0~1，必须严格在开区间内）。
	// 0 = 用 M7 默认 0.5。降要快（恶化形成排队要靠进度回调慢慢消化）。
	DecreaseFactor float64 `yaml:"decrease_factor"`

	// IncreaseStep 是加性升的步长（槽）。0 = 用 M7 默认 1。升要慢。
	IncreaseStep int64 `yaml:"increase_step"`

	// CooldownMS 是两次调整之间的最小间隔（毫秒）。0 = 用 M7 默认 5000。
	// **它是防震荡的关键**：没有它，阈值附近的抖动会让槽位以每个决策为
	// 周期跳动，而平均并发看不出问题。
	CooldownMS int `yaml:"cooldown_ms"`

	// WorsenWindows 是"连续多少个观测窗口恶化"才触发一次降。0 = 用 M7 默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// BaselineP99MS 是尾延迟基线（毫秒）。
	//
	// **0 = 未配置 → 用该实例自己的 `EWMATPOTMS`**（自相对判据）。
	// 规范要求基线来自 **OFF 面实测**而不是自我引用，因此要表达
	// "P99 ≤ 基线 × 0.80"这条目标时必须把 OFF 面的 P99 显式写在这里。
	BaselineTailMS float64 `yaml:"baseline_tail_ms"`

	// BaselineByInstance 是**按实例**的尾延迟基线（实例 ID → 毫秒），
	// 优先级高于 `baseline_p99_ms`。
	//
	// **为什么必须有它**：两个后端的规格本来就不同（本机 Mock 的 OFF 面实测
	// 是 mock-a P99 = 11.172 ms、mock-b P99 = 18.250 ms，差 63%）。用一个
	// 全局基线会得出荒谬结论——按 mock-b 的基线看，mock-a 永远"没恶化"；
	// 按 mock-a 的基线看，mock-b 永远"在恶化"，控制器会把慢节点无理由压死。
	//
	// 规范要求基线**来自 OFF 面实测**，因此正确取值方式是把 OFF 面
	// `stats-report.md` 的 `<backend>/p99_linear` 逐后端填进来。
	BaselineTailByInstance map[string]float64 `yaml:"baseline_tail_by_instance"`

	// TargetUtilization 是期望利用率（仅诊断与报告，不参与控制律）。
	// 0 = 用 M7 默认 0.80。
	TargetUtilization float64 `yaml:"target_utilization"`

	// TailAlpha 是尾延迟**代理信号**的 EWMA 系数（0~1）。0 = 用 M7 默认 0.3。
	//
	// 为什么必须平滑：窗口长度由 `routing.progress.tpot_window` 给出（默认
	// 只有 8 个样本），不做平滑时单次抖动直接成为判定输入，与"不能因短时
	// 噪声频繁震荡"那条禁令冲突。
	TailAlpha float64 `yaml:"tail_alpha"`
}

// RoutingTailGuardConf 是尾延迟保护的参数（`routing.tail_guard`）。
//
// **`Enabled` 缺省 false**。
type RoutingTailGuardConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// TriggerRatio 是进入保护的倍数阈值（相对基线）。0 = 用 M7 默认 0.85。
	TriggerRatio float64 `yaml:"trigger_ratio"`

	// RecoveryRatio 是退出保护的倍数阈值。必须**严格小于** TriggerRatio
	// （迟滞），否则加载即失败。0 = 用 M7 默认 0.70。
	RecoveryRatio float64 `yaml:"recovery_ratio"`

	// WorsenWindows 是进入保护所需的连续恶化窗口数。0 = 用 M7 默认 3。
	WorsenWindows int `yaml:"worsen_windows"`

	// HoldMS 是保护态的最短保持时间（毫秒）。0 = 用 M7 默认 10000。
	// 没有它，一次瞬时抖动会在下一个窗口就退出保护，"静默排空"来不及发生。
	HoldMS int `yaml:"hold_ms"`
}

// RoutingCapacityConf 是容量感知评分的参数（`routing.capacity`）。
//
// 评分公式（与 AIBrix 的 least-busy 同构）：
//
//	work     = running_requests + queue_weight × waiting_requests
//	         + token_weight × inflight_tokens / target_tokens
//	capacity = 该实例的实时输出 Token 吞吐（Token/秒）
//	score    = work / capacity × kv_pressure_penalty
//
// 全部取 0（未配置）时由 M7 的 `DefaultCapacityConfig()` 接管。
type RoutingCapacityConf struct {
	// QueueWeight 是等待中请求数在 work 里的权重。0 = 用 M7 默认 1.0。
	QueueWeight float64 `yaml:"queue_weight"`

	// TokenWeight 是在途 Token 折算成"等价请求数"的系数。
	// 0 = 用 M7 默认 1.0。
	TokenWeight float64 `yaml:"token_weight"`

	// TargetTokens 是 Token 折算的归一化基准（Token 数）。
	// 0 = 用 M7 默认 2048。
	TargetTokens float64 `yaml:"target_tokens"`

	// KVPenaltySlope 是 KV 压力的**软**惩罚斜率（分数最高放大到 1+slope 倍）。
	// 0 = 用 M7 默认 1.0；配成 0 想要表达"不惩罚"时请把
	// `kv_pressure_threshold` 也留 0（那时整条 KV 逻辑都不启用）。
	KVPenaltySlope float64 `yaml:"kv_penalty_slope"`

	// KVPressureThreshold 是 KV Cache 使用率的**硬过滤**阈值（0~1）。
	//
	// 到该值即把实例移出候选集（原因 `KV 压力已达临界值`），不是在混合
	// 评分里轻微扣分。
	//
	// 用**指针**表达三态，与 `routing.cumulative_share_margin` 同一处理：
	//
	//	不写这一项（nil）  → 用 M7 默认 0.90
	//	显式写 0           → **关闭**这条硬过滤（有意义的取值）
	//	显式写正数          → 用它
	//
	// 为什么不能用普通 float64：那样"未配置"与"显式关闭"都是 0，无法区分，
	// 结果是"这个部署到底开没开 KV 硬过滤"变成无法回答的问题——而本机 Mock
	// 不暴露 KV 信号，实测中两者行为完全一样，问题会被长期掩盖。
	KVPressureThreshold *float64 `yaml:"kv_pressure_threshold"`

	// KVPressureExitThreshold 是硬过滤的**恢复**阈值，必须小于进入阈值。
	//
	// 成对给出是迟滞的硬要求：KV 使用率天然在阈值附近抖动，单阈值会让
	// 实例在"剔除↔放行"之间反复翻转。0 = 用 M7 默认 0.80。
	KVPressureExitThreshold float64 `yaml:"kv_pressure_exit_threshold"`

	// ThroughputAlpha 是实时吞吐估计的 EWMA 系数（0~1）。0 = 用 M7 默认 0.2。
	ThroughputAlpha float64 `yaml:"throughput_alpha"`

	// ThroughputTTLMS 是"上一次有效吞吐"的保鲜期（毫秒）。
	//
	// **无新样本时保留上一次有效值**，只有超过本期限才允许回退到集群
	// 中位数——立刻回退会让选点在样本稀疏时抖动。0 = 用 M7 默认 10000；
	// 配成负数（无效）同样回落默认值，"永不过期"请用一个很大的正数表达。
	ThroughputTTLMS int `yaml:"throughput_ttl_ms"`

	// MinThroughput 是吞吐的物理下界（Token/秒），防止除零。
	// 0 = 用 M7 默认 1.0。
	MinThroughput float64 `yaml:"min_throughput"`

	// TieEpsilon 是容量感知模式下对 `routing.tie_epsilon` 的覆盖值。
	//
	// 同样用**指针**表达三态：
	//
	//	不写这一项（nil）  → 用 M7 默认 **0.002**（比基础值 0.02 窄一个数量级）
	//	显式写 0           → 沿用 `routing.tie_epsilon`
	//	显式写正数          → 用它
	//
	// 收窄的理由：work/capacity 的量纲与归一化成本分不同，0.02 在该量纲上
	// 足以把一个明显更忙的实例拉进抽签池。
	TieEpsilon *float64 `yaml:"tie_epsilon"`

	// ---- 评分的扩展项（规范 §一 的完整公式）----
	//
	//	score = work / capacity × kv_pressure_penalty
	//	      + beta  × (p95_tpot_ms / p95_tpot_normalize_ms)
	//	      + gamma × (predicted_wait_ms / queue_wait_normalize_ms)
	//	      + uncertainty_weight × (1 − confidence)
	//
	// **四项权重默认全为 0（关闭）**：不配置时评分退化成
	// `work/capacity × kv_penalty`，与引入扩展项之前**逐位一致**。
	//
	// 为什么后两项必须**归一化**再加：`work/capacity` 是无量纲比值（量级 0~几），
	// 而 p95 TPOT 是毫秒（量级 10）、预测排队是毫秒（量级 10^3）。直接相加
	// 等于"用排队等待的绝对量级压死其余全部因子"，权重失去可调性。

	// BetaP95TPOT 是尾 TPOT 项的权重 β。0 = 关闭（默认）。
	BetaP95TPOT float64 `yaml:"beta_p95_tpot"`

	// P95TPOTNormalizeMS 是尾 TPOT 项的归一化参考（毫秒）。0 = 用 M7 默认 50。
	P95TPOTNormalizeMS float64 `yaml:"p95_tpot_normalize_ms"`

	// GammaQueueWait 是预测排队等待项的权重 γ。0 = 关闭（默认）。
	GammaQueueWait float64 `yaml:"gamma_queue_wait"`

	// QueueWaitNormalizeMS 是排队等待项的归一化参考（毫秒）。0 = 用 M7 默认 1000。
	QueueWaitNormalizeMS float64 `yaml:"queue_wait_normalize_ms"`

	// UncertaintyWeight 是**不确定度惩罚**的权重。0 = 关闭（默认）。
	//
	// 它惩罚"我们不了解这个实例"：吞吐来源为 `last` / `cluster` / `min`
	// （本次没有它自己的新样本）时给一点额外成本。默认量级只够打破
	// "两台都用兜底值、分数完全相同"的等价，不参与正常负载权衡。
	UncertaintyWeight float64 `yaml:"uncertainty_weight"`
}

// RoutingAdmissionBudget 是单个后端独立维护的三项准入预算。
//
// 三项都为 0 表示该项不限制。
type RoutingAdmissionBudget struct {
	// MaxInflightRequests 是该实例允许的**在途请求数**上限（0 = 不限制）。
	//
	// 它与 `routing.max_concurrency_per_instance` 是同一个量（请求数），
	// 区别只在**作用域**：后者对所有实例生效且只有一个值，前者**按实例**
	// 声明。**为什么必须有按实例的版本**：两个后端能承受的并发差一个数量级
	// 是常态。本机 Mock 的 `tpotForCurrentLoad()` 在 `inflight ≤ 6` 时精确
	// 返回 tpot、从 7 起按 0.08/条放大（封顶 4×），因此"无放大"要求
	// 每台 ≤ 6；而两台的负载分布完全不同（快节点吸走大部分长请求），
	// 用一个全局 32 等于把放大区间 [7, 32] 整个放开。
	MaxInflightRequests int64 `yaml:"max_inflight_requests"`

	// MaxWaitingRequests 是该实例允许的等待中请求数上限（0 = 不限制）。
	// "等待中"优先用后端自报队列深度，拿不到时用
	// 「网关侧在途数 − 正在解码的流数」。
	MaxWaitingRequests int64 `yaml:"max_waiting_requests"`

	// MaxInflightTokens 是该实例在途 Token 工作量的上限（0 = 不限制）。
	MaxInflightTokens int64 `yaml:"max_inflight_tokens"`

	// MaxDecodeStreams 是该实例允许的解码流数上限（0 = 不限制）。
	// 数的是已进入 decode 阶段的流（首 Token 之后）加上未移交的预留。
	MaxDecodeStreams int64 `yaml:"max_decode_streams"`

	// ReservedDecodeStreamsLong 是为 **long / xlong 档预留的解码槽位数**。
	//
	// 语义：当它 > 0 且 `max_decode_streams` > 0 时，short / medium 档的
	// 生效槽位是 `max_decode_streams − reserved_decode_slots_long`，
	// 而 long / xlong 档仍可用满 `max_decode_streams`。
	//
	// **为什么需要它**：一条长请求一旦开始 decode 就会占用槽位很久，而短请求
	// 到达更频繁；不加保留时，被长请求占满的实例会把后续长请求全部挡在门外
	// （短请求不断插入、长请求永远排在后面），表现为
	// "长请求的 P99 与短请求的 P99 差一个数量级，而实例看起来并不满"。
	//
	// 取值必须**严格小于** `max_decode_streams`，否则 short / medium 档的
	// 生效槽位会变成 0 或负数——那等于把短请求完全关掉，加载即失败。
	ReservedDecodeStreamsLong int64 `yaml:"reserved_decode_slots_long"`

	// MaxConns 是该实例允许同时占用的上游连接数（0 = 不限制）。
	// 一条在途请求对应一条上游连接；空闲连接池仍由 upstream.max_conns_per_host 限制。
	MaxConns int64 `yaml:"max_conns"`
}

// RoutingAdmissionConf 是网关准入的参数（`routing.admission`）。
//
// **`Enabled` 缺省 false**：关闭时三项预算一次都不读，选点与错误码与
// 引入它之前逐位一致。
type RoutingAdmissionConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// Default 是全部实例共用的三项预算。
	Default RoutingAdmissionBudget `yaml:"default"`

	// Overrides 是按实例 ID 覆盖的三项预算（未列出的字段沿用 Default）。
	//
	// 为什么必须支持按实例覆盖：三项预算是"这个后端能吃多少"的声明，
	// 而两个后端的规格本来就可以不同（本机 Mock 的 mock-a 是 8ms/Token、
	// mock-b 是 14ms/Token，能同时承受的并发流数差一倍以上）。只给一个
	// 全局数字，要么掐死快节点、要么压垮慢节点。
	Overrides map[string]RoutingAdmissionBudget `yaml:"overrides"`

	// Fallback 是"全部候选都被准入门挡住"时的处置：
	//
	//	off（缺省）     不做回退：返回 ErrAllAtCapacity，由网关等待队列
	//	                接管（队列满 → 429 / 等待超时 → 503）
	//	p2c             随机取两个被挡住的候选，放行压力（work/capacity）较小者
	//	least_pressure  放行压力最小的那个
	//
	// p2c / least_pressure 都会**绕过**准入门（否则回退没有意义），
	// 也就是说它们允许预算被超出——是否要付这个代价必须显式声明。
	Fallback string `yaml:"fallback"`
}

// RoutingFairShareConf 是按「后端 × 输出长度档位」公平调度的参数
// （`routing.fair_share`）。
//
// **`Enabled` 缺省 false**：关闭时赤字计数一次都不读。
type RoutingFairShareConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// Quantum 是每轮为每个候选桶补充赤字额度的基准。0 = 用 M7 默认 1.0。
	Quantum float64 `yaml:"quantum"`

	// InstanceWeights 是**按实例**的份额权重（实例 ID → 权重，缺省 1.0）。
	//
	// 它让"快节点多拿一些"与"各实例的档位构成一致"同时成立：权重对
	// **所有档位一致地**缩放，因此各实例内部的档位构成不变。
	// 例：`{mock-a: 1.75}` 表示 mock-a 在每个档位上拿 1.75/2.75 ≈ 64%。
	//
	// **刻意不提供按档位的权重**：单独缩放某一档会让该实例的档位构成
	// 偏离整体到达构成，而那正是本机制要消除的失真。
	//
	// 权重必须为正；0 或负数会在加载时被拒绝（权重 0 会让该实例永远拿不到
	// 放行机会，症状是"这台完全没有流量"，而配置看上去只是"权重小一点"）。
	InstanceWeights map[string]float64 `yaml:"instance_weights"`
}
