// --- 模块边界声明 ---
// 模块: M2 指标口径 (internal/metrics/)
// 职责 Prometheus 指标目录及 HTTP 暴露入口。
//       本模块只回答"数字写到哪个指标上"，不决定采集时机、不读取业务状态。
// 允许修改: 本文件、internal/metrics/ 下的文件。
// 禁止修改: 其他模块不得自行注册指标；指标名、标签集、分桶属对外契约，
//           变更会波及 deploy/grafana/dashboards/ 的看板与告警。
// 接口文档: docs/interfaces/metrics.md
// 改接口时必须同步: docs/interfaces/metrics.md「对外接口」与「变更记录」
// ---

// Package metrics 暴露 Prometheus 指标。
//
// 对应任务书 FR-13（可观测）与 NFR-07（指标命名稳定、原始数据可导出），
// 以及 KPI-05（QPS、状态码、TTFT、TPOT、命中率、路由分布、节点健康齐全）。
//
// 指标设计遵循两条原则：
//
//  1. **标签基数必须可控**。把 request_id、提示词内容、用户输入放进标签，
//     会让时间序列数量爆炸（每个请求一个序列），几小时内就能把 Prometheus
//     打爆。因此标签只用低基数维度：模型名、状态码、缓存状态、实例 ID 等。
//
//  2. **同一指标不重复以两种形式暴露**。例如"命中率"不单独做指标，
//     而是由 hits 与 lookups 两个计数相除得到——单独记录命中率会与
//     分子分母不一致，且无法在任意时间窗上重算。
//
// 关于直方图分桶：延迟分桶是按大模型推理的实际情况选的。首 Token 延迟
// 从几十毫秒到几十秒跨度很大，因此用指数型分桶；网关自身开销在毫秒级，
// 用密集的毫秒级分桶才能看出差异。
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Namespace 是所有指标名的公共前缀。
const Namespace = "routecache"

// Metrics 持有全部指标与注册表。
type Metrics struct {
	Governance      Governance
	protocols       protocolMetrics
	cacheToolPolicy *prometheus.CounterVec
	slo             *sloCollector
	registry        *prometheus.Registry
	cascade         cascadeCounters

	// ---- 接入层 ----
	RequestsTotal    *prometheus.CounterVec
	RequestDuration  *prometheus.HistogramVec
	TTFTHistogram    *prometheus.HistogramVec
	TPOTHistogram    *prometheus.HistogramVec
	TokensTotal      *prometheus.CounterVec
	InflightRequests prometheus.Gauge
	RequestBodyBytes *prometheus.HistogramVec
	latencyPhases    *prometheus.HistogramVec

	// ---- 缓存 ----
	CacheLookups          *prometheus.CounterVec
	CacheLayerHits        *prometheus.CounterVec
	CacheStores           prometheus.Counter
	CacheStoreErrors      prometheus.Counter
	CacheMerged           prometheus.Counter
	CacheEntries          *prometheus.GaugeVec
	CacheEvictions        *prometheus.CounterVec
	cacheTagInvalidations *prometheus.CounterVec
	cacheTagDeleted       *prometheus.CounterVec

	// ---- 路由与治理 ----
	RouteDecisions   *prometheus.CounterVec
	SoftPDDecisions  *prometheus.CounterVec
	disaggregatedPD  disaggregatedPDMetrics
	RouteCost        *prometheus.HistogramVec
	AffinityRaw      *prometheus.HistogramVec
	AffinityGate     *prometheus.HistogramVec
	BackendRejected  *prometheus.CounterVec
	InstanceHealth   *prometheus.GaugeVec
	BreakerState     *prometheus.GaugeVec
	InstanceInflight *prometheus.GaugeVec
	InstanceTTFT     *prometheus.GaugeVec
	InstanceGPU      *prometheus.GaugeVec
	InstanceErrors   *prometheus.CounterVec

	// OutputClassDecisions 是**新增**指标（长短请求分池的观测面）：
	// 按输出长度档位与选中实例统计决策数。
	//
	// 为什么必须有它：`route_decisions_total` 只能回答"总共去了哪几台"，
	// 无法回答"**长请求**去了哪几台"——而分池的全部命题都在后半句上。
	// 没有这一列，分池实验就只能看总量，看不出"长请求被挪到池外的实例上了"
	// 这类错误。**未重命名、未改动任何既有指标的名字或标签集。**
	OutputClassDecisions *prometheus.CounterVec

	// ---- decode 负载（TPOT 感知路由的观测面）----
	//
	// 这五个是**新增**指标，不重命名、不改变任何既有指标的名字或标签集，
	// 因此既有 Grafana 看板与历史时序数据不受影响。
	InstanceEWMATPOT       *prometheus.GaugeVec
	InstanceDecodeQueue    *prometheus.GaugeVec
	InstanceDecodingTokens *prometheus.GaugeVec
	InstanceLongRequest    *prometheus.GaugeVec
	InstanceKVCacheUsage   *prometheus.GaugeVec
	InstancePrefixHitRatio *prometheus.GaugeVec

	// ---- 剩余 Token 工作量与三级过载门 ----
	//
	// 这五个同样是**新增**指标：不重命名、不改变任何既有指标的名字或标签集。
	// 它们描述的是本次升级引入的调度对象——"实例还剩多少 Token 要做、
	// 预计要排多久、现在处于哪一级准入状态"。
	//
	// 与上面那组的关键差别：这一组**全部来自网关请求路径**，
	// 不依赖后端 /metrics。在本机 Mock 这种"后端一个 decode 指标都不暴露"
	// 的环境里，这一组依然有值——这正是它们存在的意义。
	InstanceTokensInflight *prometheus.GaugeVec
	InstanceActiveDecode   *prometheus.GaugeVec
	InstanceInstantTPOT    *prometheus.GaugeVec
	InstanceDecodePressure *prometheus.GaugeVec
	InstanceOverloadState  *prometheus.GaugeVec

	// ---- 限流与重试 ----
	RateLimited      *prometheus.CounterVec
	Retries          *prometheus.CounterVec
	UpstreamFailures *prometheus.CounterVec

	// ---- 动态覆盖前缀亲和（第 5 项方案）----
	//
	// 这两个是**新增**指标：不重命名、不改变任何既有指标的名字或标签集。
	//
	// 它们存在的**唯一理由**是把「前缀命中收益」与「TPOT 过载保护」分开：
	// 既有的 affinity_raw / affinity_gate 回答"这个实例缓存了该前缀吗、
	// 它整体忙不忙"，而这两个回答"亲和奖励有多少被 decode 压力的相对倍数
	// 削掉了"。合并成一个指标时，两种机制会互相抵消且无法归因——
	// 亲和收益下降时看不出该扩容（整体忙）还是该削峰（decode 压力高）。
	AffinityOverride       *prometheus.CounterVec
	AffinityOverrideFactor *prometheus.HistogramVec

	// ---- 网关排队与背压（第 6 项方案）----
	//
	// 同样是**新增**指标。它们回答"背压这一层到底有没有在工作"：
	// 排队等了多久、因为什么被拒、队列里还有多少等待者。
	// 只看 429/503 的计数无法区分"队列满（限流）"与"等待超时（过载）"，
	// 而这两者的处置方式完全不同（前者调客户端，后者扩容量）。
	QueueWaitSeconds *prometheus.HistogramVec
	QueueRejected    *prometheus.CounterVec
	QueueDepth       *prometheus.GaugeVec

	// ---- 网关准入与计量分离（改造 2 / 计量改造）----
	//
	// 这一组同样是**新增**指标：不重命名、不改变任何既有指标的名字或标签集。
	// 它们修的是两个已登记的计量缺陷，每一个都对应一个"看不见"的盲区：
	//
	//	AdmissionGate        两道准入门的剔除**分开计量**。既有
	//	                     backend_rejected_total 只有 instance+reason 两个
	//	                     维度，用它同时表达"等待队列满"与"容量预算满"
	//	                     会让"该削峰还是该扩容"无法回答。
	//	AdmissionReserve     原子预留的失败此前**完全不可见**：预留失败只
	//	                     出现在决策明细里，而在"全部候选都预留失败"这条
	//	                     路径上连决策指标都不会被记录。
	//	GatewayGateRejected  网关级（非实例级）的拒绝此前被错误地写进了
	//	                     backend_rejected_total 的 instance 标签（写的是
	//	                     模型名而不是实例 ID，语义混装）。
	//
	// 三者是不同层次的事实，因此是三个指标而不是一个带 mode 标签的指标：
	// 一个指标里混装"实例级硬过滤 / 实例级预留失败 / 网关级拒绝"三种
	// 语义，查询者必须记住 mode 与 instance 标签的取值组合才知道自己在看
	// 什么——那正是本次要修掉的那类问题。
	AdmissionGate       *prometheus.CounterVec
	AdmissionReserve    *prometheus.CounterVec
	GatewayGateRejected *prometheus.CounterVec

	// ---- 纯解码时间与排队等待分开计量 ----
	//
	// 既有的 tpot_seconds 把"网关排队等待"与"真正的 decode 时间"混在
	// 一起：它的分母是 `(总耗时 − TTFT) / (输出 Token 数 − 1)`，而总耗时
	// 里包含请求在**网关等待队列**里停留的那一段时间。高负载下这段等待
	// 可以与被测的 decode 时间同量级，于是"TPOT 变差了"既可能是后端真的
	// 变慢，也可能只是网关排队变长了——两者的处置方式完全不同。
	//
	// **不修改 tpot_seconds 的任何名字、标签或数值语义**（它是已发布的
	// 对外口径），而是把两个量各自暴露成一个新指标：
	//
	//	DecodeSeconds   纯解码墙钟时长（首 Token → 末 Token），
	//	                已扣除网关排队等待；单位是秒，与 _seconds 后缀一致。
	//	DecodeTPOT      每输出 Token 的纯解码耗时（秒/Token），
	//	                即"不含网关排队"的 TPOT。
	//
	// 标签里没有 instance：按实例分层的 TPOT 已经由 tpot_seconds 的
	// backend_id 维度提供，这里要回答的是"排队与解码各占多少"，
	// 因此按输出档位分层（class）比按实例更有用——排队时间与档位强相关
	// （长请求排在长队列里）。
	DecodeSeconds *prometheus.HistogramVec
	DecodeTPOT    *prometheus.HistogramVec

	// ---- P99 导向的归因面（M11 补齐 20 个独立指标）----
	//
	// 这一组回答的不是"系统整体怎么样"，而是**"是谁把并发压下来的"**。
	// 它存在的理由是上一轮排查的真实困境：`mock-a` 的 P99 不降，而
	// `/metrics` 上**没有任何一条读数**能说明它的并发有没有被限制住、
	// 被哪一层限制住。四个控制器（准入门 / AIMD / 尾保护 / DRR）共用
	// 同一份生效预算，只看"P99 变了没有"无法归因到其中任何一层。
	//
	// 因此这一组的每一个指标都对应一个**可独立回答的子问题**：
	//
	//	PrefillSeconds            prefill 阶段本身多久（与 TTFT、TPOT 分开）
	//	DecodeTPOTP95/P99         纯解码 TPOT 的尾部分位数（进程内滚动窗口）
	//	InstanceThroughput        每实例实时输出 Token 吞吐（已在进程内算好）
	//	InstanceInflightSamples   每实例在途请求数的**分布**（不是瞬时值）
	//	InstanceInflightAboveKnee 处在后端放大区里的采样占比
	//	ClientCancelled           客户端取消（按阶段分开），不得记成服务端失败
	//	PredictedBackend          评分首选（与实际派发对象对照）
	//	DecisionRedirect          实际对象被改写的次数与原因
	//	PredictedEta/Wait         "预计还要等多久"的预测值分布
	//	InstanceAdaptiveSlots     控制器当前收敛到几个槽位
	//	InstanceTailGuard/…       两个守卫各处于什么状态、进出了几次
	//	SchedulerFallback         准入回退放行的次数与策略
	//	KVCapacityRejected        KV 临界值剔除（独立指标，与既有家族双写）
	//	InstanceCapacitySource    吞吐估计来自实测还是兜底（可信度）
	//
	// **全部是新增家族**：不改任何既有指标的名字、标签集或数值语义。
	// 需要"给已有指标加 instance 标签"才能拿到的东西（纯解码 TPOT 的每实例
	// 分位数）**刻意没有做**——那属于 `AGENTS.md` 的高危红线，已在接口文档
	// 里登记为待上级决策项；这里改用"每实例在途分布 + 每实例吞吐 +
	// 控制器槽位"三条新增读数来回答同一个问题。
	PrefillSeconds            *prometheus.HistogramVec
	DecodeTPOTP95             *prometheus.GaugeVec
	DecodeTPOTP99             *prometheus.GaugeVec
	InstanceThroughput        *prometheus.GaugeVec
	InstanceInflightSamples   *prometheus.HistogramVec
	InstanceInflightAboveKnee *prometheus.GaugeVec
	ClientCancelled           *prometheus.CounterVec
	PredictedBackend          *prometheus.CounterVec
	DecisionRedirect          *prometheus.CounterVec
	PredictedEta              *prometheus.HistogramVec
	PredictedWait             *prometheus.HistogramVec
	InstanceAdaptiveSlots     *prometheus.GaugeVec
	InstanceTailGuardState    *prometheus.GaugeVec
	InstanceAmpGuardState     *prometheus.GaugeVec
	GuardTransitions          *prometheus.CounterVec
	SchedulerFallback         *prometheus.CounterVec
	KVCapacityRejected        *prometheus.CounterVec
	InstanceCapacitySource    *prometheus.GaugeVec

	// ---- B15 冻结 §7：双预算 slack 调度的投影面 ----
	//
	// 这一组同样是**新增**家族：不重命名、不改变任何既有指标的名字或标签集，
	// 因此 `deploy/grafana/dashboards/` 的看板与历史时序数据不受影响。
	//
	// 它们回答的是本轮升级引入的那一类新问题——**"这次调度凭什么"**：
	//
	//	SchedViolation        违约发生在哪一维（ttft / tpot / 两者）与哪个档位
	//	SchedConfidence       决策所依据的信号有多可信（high/medium/low/invalid）
	//	SchedPredictionError  预测值与实际值的偏差**分布**（不是只看均值）
	//	SchedSlack            离预算还有多远（正=有余量，负=已超支）
	//	SchedPrefixSaving     前缀命中时到底省了多少 Token
	//	SchedProjectedLoad    预计 decode 负载（与 service_curve 同量纲）
	//	DecodeObservations     有多少请求产出了 TPOT 样本、有多少被禁用及原因
	//	GuardState/Transition  两个守卫当前处于哪个状态、**为什么**迁移
	//	GuardBaselineAge      守卫基线的年龄（基线陈旧是隐性故障）
	//	CapacityReleaseWakeup 队列唤醒有没有按契约合并
	//	L3QueryLatency        L3 查询延迟（此前只存在于访问日志与响应头）
	//
	// 标签取值全部是封闭枚举，闸门在 `sched_projection.go` 的 `inEnum`：
	// 枚举外的值**不写入**，而不是折叠成 "other"——折叠会凭空多出一个
	// 取值、让"取值集合 ≤ 冻结条目数"这条断言失效。
	SchedViolation        *prometheus.CounterVec
	SchedConfidence       *prometheus.CounterVec
	SchedPredictionError  *prometheus.HistogramVec
	SchedSlack            *prometheus.HistogramVec
	SchedPrefixSaving     *prometheus.HistogramVec
	SchedProjectedLoad    *prometheus.HistogramVec
	DecodeObservations    *prometheus.CounterVec
	GuardState            *prometheus.GaugeVec
	GuardTransition       *prometheus.CounterVec
	GuardBaselineAge      *prometheus.GaugeVec
	CapacityReleaseWakeup *prometheus.CounterVec
	L3QueryLatency        *prometheus.HistogramVec
}

// Handler 返回 /metrics 端点。
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		// 采集过程中出现错误时仍然输出其余指标，而不是整体失败。
		// 部分数据总比没有数据好，尤其在故障排查时。
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// Registry 返回底层注册表，供测试使用。
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }
