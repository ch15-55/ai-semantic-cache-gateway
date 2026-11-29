// 模块边界声明
// 职责 构建和注册 Prometheus 指标族。
// 接口文档 docs/interfaces/metrics.md

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// New 创建并注册全部指标。
//
// 使用独立的 Registry 而不是 prometheus.DefaultRegisterer：
// 默认注册表是全局的，测试里创建多个实例会因重复注册而 panic，
// 也无法在测试中隔离观察。独立注册表让 /metrics 的内容完全可控。
func New() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		registry: reg,
		latencyPhases: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "latency_phase_duration_seconds",
			Help:      "Observed request phase durations; nested phases and delivery/proxy windows are not additive or generation TPOT.",
			Buckets:   []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
		}, []string{"backend", "phase"}),

		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "requests_total",
			Help:      "按模型、HTTP 状态码、缓存状态与流式标记统计的请求总数。",
		}, []string{"model", "status", "cache_status", "stream"}),

		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "request_duration_seconds",
			Help:      "请求总耗时（从接受到响应结束，含流式整体时长）。",
			// 分桶覆盖毫秒级到分钟级：非流式请求几百毫秒，长回答流式可能数十秒。
			Buckets: []float64{
				0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
			},
		}, []string{"model", "stream"}),

		TTFTHistogram: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "ttft_seconds",
			Help:      "首 Token 延迟。决赛核心指标，需重点关注 P99。",
			Buckets: []float64{
				0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 12.8, 25.6,
			},
		}, []string{"model", "backend_id", "cache_status"}),

		TPOTHistogram: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "tpot_seconds",
			Help:      "每输出 Token 平均耗时。仅对流式响应有意义。",
			Buckets: []float64{
				0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1,
			},
		}, []string{"model", "backend_id"}),

		TokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "tokens_total",
			Help:      "累计 Token 数，按方向（prompt/completion）区分。用于计算吞吐与成本。",
		}, []string{"model", "direction"}),

		InflightRequests: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "inflight_requests",
			Help:      "网关当前在途请求数。用于判断网关自身是否成为瓶颈。",
		}),

		RequestBodyBytes: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "request_body_bytes",
			Help:      "请求体大小分布。长上下文场景的重要观测项。",
			Buckets:   prometheus.ExponentialBuckets(256, 4, 10),
		}, []string{"model"}),

		CacheLookups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_lookups_total",
			Help:      "缓存查询总数，按结果分类。命中率由 layer_hits / lookups 计算得出。",
		}, []string{"result"}),

		CacheLayerHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_layer_hits_total",
			Help:      "各层缓存命中数。区分 L1 与 L2 是判断'该不该上 Redis'的依据。",
		}, []string{"layer"}),

		CacheStores: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_stores_total",
			Help:      "写入缓存的条目总数。",
		}),

		CacheStoreErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_store_errors_total",
			Help:      "缓存写入失败次数。",
		}),

		CacheMerged: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_singleflight_merged_total",
			Help:      "被 SingleFlight 合并的请求数（即未产生额外后端推理的请求数）。",
		}),

		CacheEntries: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "cache_entries",
			Help:      "各层当前缓存条目数。",
		}, []string{"layer"}),

		CacheEvictions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "cache_evictions_total",
			Help:      "各层因容量或过期而清理的条目数。",
		}, []string{"layer", "reason"}),

		RouteDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "route_decisions_total",
			Help:      "调度决策数，按选中实例与策略区分。用于观察路由分布是否均衡。",
		}, []string{"model", "backend_id", "strategy"}),

		SoftPDDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "soft_pd_decisions_total",
			Help:      "Successful route reservations with soft PD enabled, by model and role.",
		}, []string{"model", "role"}),

		RouteCost: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "route_cost",
			Help:      "成本函数打分分布。用于验证评分是否落在合理区间。",
			Buckets:   []float64{0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.7, 1.0, 1.5},
		}, []string{"model"}),

		OutputClassDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "output_class_decisions_total",
			Help: "调度决策数，按输出长度档位（short/medium/long/xlong）与选中实例区分。" +
				"用于验证长短请求分池是否真的把不同长度的请求分到了不同的实例上。",
		}, []string{"model", "backend_id", "class"}),

		AffinityRaw: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "affinity_raw",
			Help:      "未经负载门控的原始前缀亲和度分布。",
			Buckets:   []float64{0.05, 0.2, 0.4, 0.6, 0.8, 1.0},
		}, []string{"model"}),

		AffinityGate: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "affinity_gate",
			Help:      "亲和度的负载门控系数分布。门控偏低说明实例偏忙，亲和收益被让给了负载保护。",
			Buckets:   []float64{0.05, 0.2, 0.4, 0.6, 0.8, 1.0},
		}, []string{"model"}),

		AffinityOverride: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "affinity_override_total",
			Help: "前缀亲和被动态覆盖的次数，按判定模式区分（keep/reduce/break/overload/no_signal）。" +
				"**这是把「前缀命中收益」与「TPOT 过载保护」分开的关键观测面**：" +
				"keep 的比例说明亲和收益有多少被完整保留，break/overload 说明有多少被让给了负载保护。",
		}, []string{"model", "mode"}),

		AffinityOverrideFactor: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "affinity_override_factor",
			Help: "TPOT 过载保护系数（0~1）的分布。1.0 表示亲和完整保留，" +
				"0 表示被打破。与 affinity_gate 分开记录，两种机制的削减量才不会互相抵消。",
			Buckets: []float64{0, 0.1, 0.2, 0.4, 0.6, 0.8, 1.0},
		}, []string{"model"}),

		QueueWaitSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "queue_wait_seconds",
			Help: "网关排队等待时长分布。这段时间直接叠加在 TTFT 上，" +
				"是「背压换 TPOT 稳定」这笔交易的代价面。",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		}, []string{"model", "class"}),

		QueueRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "queue_rejected_total",
			Help: "网关排队拒绝次数，按原因区分：queue_full（等待队列已满 → 429）/" +
				"wait_timeout（等待超过上限 → 503）/ closed（网关退出中）。" +
				"两者分列的理由与 429/503 的语义划分一致。",
		}, []string{"model", "class", "reason"}),

		QueueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "queue_depth",
			Help:      "网关等待队列当前深度，按档位（short/long）区分。",
		}, []string{"class"}),

		BackendRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "backend_rejected_total",
			Help:      "候选实例被硬过滤剔除的次数，按原因区分。直接对应任务书的硬过滤规则。",
		}, []string{"instance", "reason"}),

		InstanceHealth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_healthy",
			Help:      "实例健康状态（1 健康 / 0 不健康）。",
		}, []string{"instance", "model"}),

		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "breaker_state",
			Help:      "熔断器状态（0 closed / 1 half_open / 2 open）。",
		}, []string{"instance", "model"}),

		InstanceInflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_inflight",
			Help:      "实例当前在途请求数（网关侧统计）。",
		}, []string{"instance", "model"}),

		InstanceTTFT: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_ewma_ttft_seconds",
			Help:      "实例的首 Token 延迟 EWMA 值。这是调度成本函数的主要输入之一。",
		}, []string{"instance", "model"}),

		InstanceGPU: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_gpu_usage_ratio",
			Help:      "实例的显存/计算水位（0~1）。仅当采集到有效信号时才更新。",
		}, []string{"instance", "model"}),

		InstanceErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "instance_errors_total",
			Help:      "实例累计失败请求数。",
		}, []string{"instance", "model"}),

		// ---- decode 负载 ----
		//
		// 全部为"仅在信号有效时才写入"的 Gauge，与 instance_gpu_usage_ratio
		// 同一约定：信号缺失时**不写**（保留上次的值），而不是写 0。
		// 写 0 会把"我们不知道"变成"这个实例的 decode 最空闲"，
		// 从而把流量错误地引向一个我们其实不了解的节点。
		InstanceEWMATPOT: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_ewma_tpot_seconds",
			Help: "实例的每输出 Token 耗时 EWMA（秒），来自网关请求路径的 decode 观测。" +
				"这是 TPOT 感知路由的主要输入，也是长输出场景的决赛观测项。",
		}, []string{"instance", "model"}),

		InstanceDecodeQueue: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_decode_queue_depth",
			Help: "实例上等待被调度进 decode 的请求数（后端自报）。" +
				"仅当采集到有效信号时更新。",
		}, []string{"instance", "model"}),

		InstanceDecodingTokens: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_decoding_tokens",
			Help: "实例当前正在生成的 Token 总数（后端自报）。" +
				"注意：vLLM 与 llama.cpp b11050 实测都不暴露该指标，因此在常见后端上它不会出现。",
		}, []string{"instance", "model"}),

		InstanceLongRequest: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_long_request_ratio",
			Help: "实例上长输出请求的占比（0~1），来自网关请求路径的输出长度观测。" +
				"长请求阈值由 collector.long_output_tokens 配置。",
		}, []string{"instance", "model"}),

		InstanceKVCacheUsage: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_kv_cache_usage_ratio",
			Help: "实例的 KV Cache 使用率（0~1）。vLLM 取 gpu_cache_usage_perc，llama.cpp 实测不暴露。" +
				"与 instance_gpu_usage_ratio 量纲相同但语义不同：它回答'KV 还能装多少上下文'。",
		}, []string{"instance", "model"}),

		InstancePrefixHitRatio: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_prefix_cache_hit_ratio",
			Help:      "Observed backend prefix-cache hit ratio over the last valid counter interval.",
		}, []string{"instance", "model"}),

		InstanceTokensInflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_tokens_inflight",
			Help: "实例上所有活跃请求的**预计剩余 Token 总量**（个），来自网关请求路径。" +
				"这是本次调度升级的核心观测量：请求进行中随进度下降，请求结束或断开时立即扣减。" +
				"它是网关侧权威值，0 表示确实没有在途工作量。",
		}, []string{"instance", "model"}),

		InstanceActiveDecode: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_active_decode",
			Help: "实例上处于 decode 阶段（已收到首 Token）的活跃请求数，来自网关请求路径。" +
				"与 instance_tokens_inflight 一起构成 decode 压力的两个维度：并发流数与总工作量。",
		}, []string{"instance", "model"}),

		InstanceInstantTPOT: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_instant_tpot_seconds",
			Help: "流式进行中观测的**瞬时** TPOT（秒/输出块）EWMA，来自网关请求路径。" +
				"与 instance_ewma_tpot_seconds 的分工：后者在请求结束后更新、口径稳定；" +
				"前者在请求进行中每 N 个输出块或每 T 毫秒更新一次，对长请求反应快得多。" +
				"仅在有过瞬时样本时写入。",
		}, []string{"instance", "model"}),

		InstanceDecodePressure: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_decode_pressure_seconds",
			Help: "decode 压力（秒）= tokens_inflight × EWMA_TPOT，即'把当前在途 Token" +
				"串行处理完需要多久'。它是预计排队时间的分子：除以实例的并行度就是排队时间。" +
				"仅在能取到 TPOT 时写入。",
		}, []string{"instance", "model"}),

		InstanceOverloadState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_overload_state",
			Help: "三级过载门的实例状态枚举：0 正常 / 1 拥塞（只接短请求）/ 2 过载（不接收新请求）。" +
				"仅在过载门启用时写入；未启用时不写（保留上次的值）而不是写 0——" +
				"写 0 会让人以为'门是开着的且一切正常'。",
		}, []string{"instance", "model"}),

		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "rate_limited_total",
			Help:      "被限流的请求数，按租户与限流维度区分。",
		}, []string{"tenant", "dimension"}),

		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "retries_total",
			Help:      "重试次数，按结果区分。用于确认'首 Token 后不重试'这条规则被遵守。",
		}, []string{"model", "result"}),

		UpstreamFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "upstream_failures_total",
			Help:      "上游失败次数，按实例与错误类型区分。",
		}, []string{"instance", "kind"}),

		// ---- 网关准入（改造 2）----
		//
		// gate 的取值只有 `queue` / `capacity` 两个，dimension 说明被突破的
		// 预算维度（`waiting_requests` / `inflight_tokens` / `decode_streams`）。
		// 两个标签一起给出"哪道门、哪个维度"，因此
		// "该削峰（queue）还是该扩容（capacity）"在一条查询里就能回答。
		AdmissionGate: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "admission_gate_total",
			Help: "实例被准入门的预算判定剔除的次数。gate=queue（等待队列已满）/" +
				"capacity（在途 Token 或解码流槽位已满）；dimension 说明被突破的维度。" +
				"两道门分开计量的理由：前者该削峰或换后端，后者该扩容。",
		}, []string{"instance", "gate", "dimension"}),

		AdmissionReserve: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "admission_reserve_rejected_total",
			Help: "原子预留失败的次数，按实例与原因区分（并发上限 / Token 预算 / " +
				"Token 速率 / 准入预算）。预留失败与硬过滤剔除是两件事：" +
				"前者是'刚刚被抢走了名额'，后者是'这个实例现在不该接'。",
		}, []string{"instance", "reason"}),

		GatewayGateRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "gateway_gate_rejected_total",
			Help: "**网关级**（非实例级）的拒绝次数，按模型与原因区分。" +
				"它与 backend_rejected_total 的分工：后者的 instance 标签只放真实实例 ID，" +
				"本指标回答'整个网关对某模型没有放行'这类没有具体实例可归因的拒绝。",
		}, []string{"model", "reason"}),

		// ---- 纯解码时间与排队等待分开计量 ----
		DecodeSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "decode_seconds",
			Help: "纯解码墙钟时长（首 Token → 末 Token），**不含网关排队等待**。" +
				"与 queue_wait_seconds 配对：两者相加才是这段请求在网关侧的总停留时间。" +
				"它存在的理由是 tpot_seconds 的分子里混着排队时间，无法归因。",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30},
		}, []string{"model", "class"}),

		DecodeTPOT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "decode_tpot_seconds",
			Help: "每输出 Token 的**纯解码**耗时（秒/Token），即不含网关排队等待的 TPOT。" +
				"与 tpot_seconds 并存而不替换：后者是已发布口径（含排队），本指标用于" +
				"回答'TPOT 变化里有多少是排队造成的'。",
			Buckets: []float64{0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1},
		}, []string{"model", "class"}),

		// ---- P99 导向的归因面（M11）----

		PrefillSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "prefill_seconds",
			Help: "prefill 阶段耗时（秒）：首 Token 之前、**已扣除网关排队**的那一段。" +
				"它补的是任务书 §七 点名的 `prefill_ms`：TTFT 含排队、prefill 不含，" +
				"两者混成一个指标时无法回答'变慢的是网关还是后端'。" +
				"仅在流式路径且确实拿到首 Token 时写入。",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		}, []string{"model", "backend_id", "class"}),

		// 进程内分位数：**Gauge 而不是直方图**。
		//
		// 为什么不是把 decode_tpot_seconds 补成带 instance 标签的直方图：
		// 那会改 M2 既有指标的标签集（`AGENTS.md` 高危红线）。这里由 M11 的
		// StatsCollector 维护一个按 {model, class} 的滚动窗口，周期性地把
		// p95 / p99 写成 Gauge——"P95 与 P99 必须独立"这条要求因此被满足，
		// 且不触碰任何既有家族的形状。
		//
		// 由**同一份样本**派生的两个 Gauge 必须成对读取：只写 p99 而不写 p95
		// 会让"尾部变差"与"整体变慢"无法区分。
		DecodeTPOTP95: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "decode_tpot_p95_seconds",
			Help: "纯解码 TPOT 的 P95（秒/Token），来自网关进程内的滚动窗口（按模型 × 输出档位分层）。" +
				"与 decode_tpot_p99_seconds 成对读取：只看 P99 无法区分'尾部变差'与'整体变慢'。" +
				"样本不足时不写入（而不是写 0）。",
		}, []string{"model", "class"}),

		DecodeTPOTP99: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "decode_tpot_p99_seconds",
			Help: "纯解码 TPOT 的 P99（秒/Token），来自网关进程内的滚动窗口（按模型 × 输出档位分层）。" +
				"它是本次改造的**主考核量**在网关侧的对应读数；对应答口径的分层 P99 仍需由" +
				"实验侧从原始 CSV 计算，本指标用于在线归因而不是替代实验统计。",
		}, []string{"model", "class"}),

		InstanceThroughput: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_output_tokens_per_second",
			Help: "实例的实时输出 Token 吞吐（Token/秒），即容量感知评分的分母。" +
				"它在调度器内部**早就算好了**（CapacitySnapshot），此前只出现在诊断接口上、" +
				"没有任何指标出口 ⇒ 报告里无法回答'选点当时认为谁更快'。",
		}, []string{"instance", "model"}),

		InstanceInflightSamples: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "instance_inflight_samples",
			Help: "实例在途请求数的**分布**（由 M11 周期性采样，每次采样观察一个当前值）。" +
				"既有的 instance_inflight 是 Gauge（瞬时值），**没有分布** ⇒ " +
				"p50 / p90 / p99 与'并发 > 拐点的占比'都无法从它得到，而" +
				"「mock-a 的生命周期并发到底分布在哪」正是本次归因必须回答的问题。" +
				"用法：histogram_quantile(0.99, sum by (le,instance)(rate(…_bucket[1m])))。",
			// 分桶从 1 加密到 64：拐点 6 附近必须有边界，否则
			// "conc>6 占比"要通过插值估算，而归因结论不能建立在一个估出来的数上。
			Buckets: []float64{1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 32, 48, 64},
		}, []string{"instance", "model"}),

		InstanceInflightAboveKnee: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_inflight_above_knee_ratio",
			Help: "该实例在**采样窗口内**处于放大区（在途 > 拐点）的采样占比（0~1）。" +
				"拐点取自 `routing.amplification_guard.knee_inflight`（默认 6，与放大守卫同一个键）——" +
				"指标与守卫必须用同一个数，否则'守卫在 6 触发、占比按 8 算'这类矛盾无法解释。",
		}, []string{"instance", "model"}),

		ClientCancelled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "client_cancelled_total",
			Help: "客户端取消（断开）的次数，按**阶段**区分：" +
				"queued（在网关队列里等待时离开）/ sending（请求已发出、首字节前）/ " +
				"streaming（流式转发中）。" +
				"它必须与失败分开计量：把取消记成服务端失败会误熔断健康实例" +
				"（`AGENTS.md` 红线），而此前取消只出现在访问日志的 terminal 字段里，" +
				"M2 侧没有任何计数器。",
		}, []string{"model", "stage"}),

		PredictedBackend: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "predicted_backend_total",
			Help: "**评分阶段的首选**实例（排序键最小者），即'没有任何份额约束与随机打散时会发给谁'。" +
				"与实际派发对象的差别见 decision_redirect_total；" +
				"两者一起回答'路由到底有没有被份额约束改写'。" +
				"它与 route_decisions_total 的 backend_id 是**不同的量**，不要相加。",
		}, []string{"model", "predicted"}),

		DecisionRedirect: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "decision_redirect_total",
			Help: "实际派发对象与评分首选不同的次数，按**原因**区分：" +
				"tie_break（分差在 epsilon 内按优势加权随机）/ fair_share（DRR 份额约束改写）/" +
				"fallback（准入门回退放行）/ reserve_retry（首选预留失败退到次优）。" +
				"合成一个计数会让'份额约束到底改写了多少流量'无法回答。",
		}, []string{"model", "reason"}),

		PredictedEta: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "predicted_eta_seconds",
			Help: "`estimated_completion` 策略下选中候选的预计完成时间（秒）。" +
				"预测值与实际完成时间的差是评估该准则的唯一手段（任务书 §七 的 predicted_eta）。" +
				"仅在选中候选确实带 ETA 时写入。",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10},
		}, []string{"model", "strategy"}),

		PredictedWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "predicted_wait_seconds",
			Help: "容量感知模式下选中候选的**预计排队等待**（秒）= 在途 Token ÷ 实时吞吐。" +
				"与 predicted_eta_seconds 单位相同但口径不同（后者是 ETA 三元之和），" +
				"因此是两个指标而不是一个带 mode 标签的指标。",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10},
		}, []string{"model", "class"}),

		InstanceAdaptiveSlots: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_adaptive_slots",
			Help: "动态并发控制器（AIMD）当前收敛到的槽位数（0 = 控制器未启用）。" +
				"生效预算是 `min(配置预算, 控制器槽位)`，因此这个数是" +
				"'是谁把并发压下来的'最直接的一条读数。由 ControlSnapshot 周期性写入。",
		}, []string{"instance", "model"}),

		InstanceTailGuardState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_tail_guard_state",
			Help: "尾延迟保护状态枚举：0 正常 / 1 保护中（槽位压到当前在途，不再放行新请求）。" +
				"未启用尾保护时**不写入**（保留上次的值）而不是写 0——写 0 会让人以为" +
				"'守卫开着且一切正常'。进入原因在决策日志与 /debug/instances 上。",
		}, []string{"instance", "model"}),

		InstanceAmpGuardState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_amplification_guard_state",
			Help: "放大守卫状态枚举：0 正常 / 1 守卫中（在途越过放大拐点且尾延迟随之上升，" +
				"槽位压回拐点）。与 tail_guard_state 分开两个家族：" +
				"前者看'尾部形状'、后者看'是不是在放大区里'，合并之后无法归因。",
		}, []string{"instance", "model"}),

		GuardTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "guard_transitions_total",
			Help: "两个守卫的状态迁移次数，guard ∈ {tail_guard, amplification_guard}，" +
				"event ∈ {enter, exit, decrease, increase}。" +
				"规范 §五 明确要求'记录进入、退出与触发原因'：进出次数在这里，" +
				"原因在决策日志与 /debug/instances（原因是一段自由文本，不做标签值）。",
		}, []string{"instance", "model", "guard", "event"}),

		SchedulerFallback: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "scheduler_fallback_total",
			Help: "准入门回退放行的次数，按策略区分（p2c / least_pressure）。" +
				"回退会**绕过**准入门（允许超预算），因此它必须有独立计数：" +
				"route_decisions_total{strategy=fallback_*} 只能回答'有多少次'，" +
				"回答不了'这轮实验的预算到底被绕过了多少'。" +
				"另外两个原因也在这里计数：gate_only（全部候选只被门挡住但没有回退策略）。",
		}, []string{"model", "reason"}),

		KVCapacityRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "kv_capacity_rejected_total",
			Help: "因 KV Cache 压力到临界值被剔除的次数（任务书 §七 的 kv_capacity_rejected_total）。" +
				"**与 routecache_backend_rejected_total 双写**（后者继续记 reason=KV 压力已达临界值）：" +
				"双写让本家族的取值集合不变、既有看板不断，" +
				"同时给出一条独立可查的时间序列——与 admission_gate_total 的处理方式一致。" +
				"本机 Mock 不暴露 KV 信号，因此默认配置下它恒为空。",
		}, []string{"instance"}),

		InstanceCapacitySource: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "instance_capacity_source",
			Help: "吞吐估计的来源（1 = 本条来源生效）：fresh（本次有该实例自己的新样本）/" +
				"last（沿用上一次有效值）/ cluster（集群中位数兜底，**已过保鲜期**）/" +
				"min（冷启动，用配置下界）。" +
				"只看数值无法回答'这个数是实测的还是兜底的'，而两者的可信度完全不同。" +
				"由 CapacitySourceSnapshot 写入。",
		}, []string{"instance", "model", "source"}),

		// ---- B15 冻结 §7：双预算 slack 调度的投影面（全部新增）----

		SchedViolation: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "sched_violation_total",
			Help: "一次调度决策的预算违约原因（冻结 §3 的 12 项封闭枚举）。" +
				"none 也要记——它是分母，" +
				"只看'违约了多少次'回答不了'违约率是多少'。" +
				"取值集合封闭：枚举外的字符串不写入，" +
				"否则一个笔误就会永久占住一条时间序列。",
		}, []string{"violation_reason", "tier", "backend"}),

		SchedConfidence: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "sched_confidence_total",
			Help: "一次调度决策所用信号的置信度（冻结 §4：high/medium/low/invalid）。" +
				"与 sched_violation_total 分成两个家族：" +
				"'违约了'与'凭什么认为会违约'是两个独立的问题，" +
				"合并之后'有多少次违约是在 low/invalid 信号下做出的'就无法回答。",
		}, []string{"signal_confidence", "backend"}),

		SchedPredictionError: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "sched_prediction_error_ms",
			Help: "预测耗时与实际耗时之差（毫秒，**预测 − 实际**）。" +
				"负值表示预测偏乐观。分桶里必须有过 0 的边界，" +
				"否则'总是偏乐观'与'总是偏保守'会被压成同一个桶。" +
				"预测值本身不做标签（冻结 §7 禁止把动态预算值放进标签）。",
			Buckets: []float64{-2000, -1000, -500, -250, -100, -50, -25, -10, -5, -1,
				0, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 2000},
		}, []string{"kind", "tier"}),

		SchedSlack: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "sched_slack_ms",
			Help: "预算余量（毫秒，= 预算 − 预测）。正=还有余量，负=已超支。" +
				"余量与超支放在同一个直方图上，是为了让'离 0 多近'可读；" +
				"拆成两个家族会让这个距离从图上消失。",
			Buckets: []float64{-2000, -1000, -500, -250, -100, -50, -25, -10, -5, 0,
				5, 10, 25, 50, 100, 250, 500, 1000, 2000, 5000},
		}, []string{"kind", "tier"}),

		SchedPrefixSaving: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "sched_prefix_saving_tokens",
			Help: "前缀命中时**可省的 prefill Token 数**（冻结 §2 的 prefix_saving_tokens）。" +
				"标签只有 backend——Token 数是观测值不是标签。" +
				"只观察 > 0 的样本：0 是绝大多数请求的常态，" +
				"把它一起塞进来会让分布被零质量淹没。",
			Buckets: []float64{0, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768},
		}, []string{"backend"}),

		SchedProjectedLoad: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "sched_projected_decode_load",
			Help: "预计 decode 负载（冻结 §2 的 projected_decode_load），与 service_curve 同量纲。" +
				"连续量只进直方图、不进标签。",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024},
		}, []string{"backend"}),

		DecodeObservations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "decode_observation_total",
			Help: "一次 DecodeObservation 的产出结果（冻结 §2.1 的 7 项 reason，含被禁用的样本）。" +
				"为什么必须连 Valid=false 一起数：'没有样本'与'样本被禁用'是两件完全不同的事。" +
				"completion_tokens_le_1 升高说明流量形态变了（大量极短回答），" +
				"no_last_token 升高说明上游经常不返回 usage——处置方式完全不同。",
		}, []string{"reason", "backend"}),

		GuardState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "guard_state",
			Help: "守卫状态的**枚举**（冻结 §5：normal / tail_guard / amp_guard，1 = 当前状态）。" +
				"与既有的 instance_tail_guard_state / instance_amplification_guard_state 并存：" +
				"那两个是 0/1 Gauge 且已被看板引用（不得改动），" +
				"本家族把两个守卫合并成一个枚举，直接回答'现在是三者中的哪一个'。" +
				"切换时旧值会被写 0，否则会留下两条同时为 1 的序列。",
		}, []string{"guard_state", "instance"}),

		GuardTransition: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "guard_transition_total",
			Help: "守卫状态迁移的**原因**（冻结 §5 的 11 项封闭枚举）。" +
				"与既有的 guard_transitions_total{instance,model,guard,event} 分工：" +
				"那个回答'进了几次/出了几次'，本家族回答'为什么'。" +
				"原因必须是有界枚举而不是自由文本——文案一改就会产生新序列。",
		}, []string{"transition_reason", "instance"}),

		GuardBaselineAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: Namespace,
			Name:      "guard_baseline_age_ms",
			Help: "守卫基线的年龄（毫秒，冻结 §5 必露四元组之一）。" +
				"基线陈旧是一种隐性故障：守卫会照着一个早已不适用的基线做判断，" +
				"而'守卫开着、状态正常'的读数完全看不出这件事。",
		}, []string{"instance"}),

		CapacityReleaseWakeup: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: Namespace,
			Name:      "capacity_release_wakeups_total",
			Help: "一次 capacity-release 唤醒（冻结 §6 / §7），lane ∈ {short,long}，" +
				"coalesced ∈ {true,false}。它让'合并唤醒有没有生效'变成可证伪的：" +
				"coalesced=false 的速率与请求速率同阶就说明没合并。" +
				"⚠️ 调用点在 M7 的队列 dispatcher（owner: m7-admit）；M11 只做透传，" +
				"不实现唤醒逻辑。**本家族自 D8 起有真实序列**（M11 的 " +
				"syncCapacityReleaseWakeups 每抓取周期把 M7 的 QueueStats.ReleaseWakeups " +
				"透传进来），此前的'接线前无序列'说法已作废。" +
				"⚠️ 透传口径是**下界**：只带实例 ID、归不进 {short,long} 的唤醒被有意丢弃" +
				"（读数仍留在 M7 的 QueueStats.ReleaseWakeups['unspecified|*']）。" +
				"因此本计数为 0 只能证明'没有带档位的唤醒'，**不能**证明'没有唤醒'；" +
				"判读合并效果时必须与队列侧的 redispatch 读数交叉核对。",
		}, []string{"lane", "coalesced"}),

		L3QueryLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: Namespace,
			Name:      "l3_query_latency_ms",
			Help: "L3（语义缓存）查询耗时（**毫秒**，冻结 §7 的 5 项 stage 枚举）。" +
				"单位与仓库其余 _seconds 直方图不同是冻结文件的显式选择。" +
				"没有 result / tenant / query 标签：前者是 cache_lookups_total 的职责，" +
				"后两者是高基数加铁律 8 的脱敏红线。" +
				"与访问日志 semantic_query_ms、响应头 X-Semantic-Query-Ms 同源（同一个 elapsed）。" +
				"M11 当前只能测到 stage=total；其余四个 stage 待 M8 暴露分阶段读数，" +
				"取值先登记后填数（标签取值集合属于契约）。",
			Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
		}, []string{"stage"}),
	}

	reg.MustRegister(
		m.latencyPhases,
		m.RequestsTotal, m.RequestDuration, m.TTFTHistogram, m.TPOTHistogram,
		m.TokensTotal, m.InflightRequests, m.RequestBodyBytes,
		m.CacheLookups, m.CacheLayerHits, m.CacheStores, m.CacheStoreErrors,
		m.CacheMerged, m.CacheEntries, m.CacheEvictions,
		m.RouteDecisions, m.RouteCost, m.AffinityRaw, m.AffinityGate,
		m.OutputClassDecisions, m.SoftPDDecisions,
		m.BackendRejected, m.InstanceHealth, m.BreakerState, m.InstanceInflight,
		m.InstanceTTFT, m.InstanceGPU, m.InstanceErrors,
		m.InstanceEWMATPOT, m.InstanceDecodeQueue, m.InstanceDecodingTokens,
		m.InstanceLongRequest, m.InstanceKVCacheUsage, m.InstancePrefixHitRatio,
		m.InstanceTokensInflight, m.InstanceActiveDecode, m.InstanceInstantTPOT,
		m.InstanceDecodePressure, m.InstanceOverloadState,
		m.RateLimited, m.Retries, m.UpstreamFailures,
		m.AffinityOverride, m.AffinityOverrideFactor,
		m.QueueWaitSeconds, m.QueueRejected, m.QueueDepth,
		m.AdmissionGate, m.AdmissionReserve, m.GatewayGateRejected,
		m.DecodeSeconds, m.DecodeTPOT,
		m.PrefillSeconds, m.DecodeTPOTP95, m.DecodeTPOTP99,
		m.InstanceThroughput, m.InstanceInflightSamples, m.InstanceInflightAboveKnee,
		m.ClientCancelled, m.PredictedBackend, m.DecisionRedirect,
		m.PredictedEta, m.PredictedWait,
		m.InstanceAdaptiveSlots, m.InstanceTailGuardState, m.InstanceAmpGuardState,
		m.GuardTransitions, m.SchedulerFallback, m.KVCapacityRejected,
		m.InstanceCapacitySource,
		m.SchedViolation, m.SchedConfidence, m.SchedPredictionError, m.SchedSlack,
		m.SchedPrefixSaving, m.SchedProjectedLoad, m.DecodeObservations,
		m.GuardState, m.GuardTransition, m.GuardBaselineAge,
		m.CapacityReleaseWakeup, m.L3QueryLatency,
	)

	// Go 运行时指标（goroutine 数、GC、内存）与进程指标。
	// 网关自身是否成为瓶颈，靠这些指标判断。
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m.registerAgentMetrics()
	m.registerCacheTagMetrics()
	m.registerCascadeMetrics()
	m.registerDisaggregatedPD()
	m.registerProtocolMetrics()
	m.registerGovernance()

	return m
}
