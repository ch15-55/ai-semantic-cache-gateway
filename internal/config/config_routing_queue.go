// 模块边界声明
// 职责 亲和覆盖、排队、请求长度与分池配置。
// 接口文档 docs/interfaces/config.md

package config

// RoutingAffinityOverrideConf 是「动态覆盖前缀亲和」的参数（第 5 项方案）。
//
// 它解决的问题：前缀亲和能改善 TTFT，但会把大量相同前缀的请求集中到同一个
// 实例上，**把那个实例的 decode 压力推高**，最终让 TPOT 恶化——也就是说
// 亲和带来的收益可能被它自己造成的排队吃回去。
//
// 判据是**实例的 decode 压力相对集群中位数的倍数**：
//
//	decode_pressure = effective_tokens_inflight × TPOT
//
// 取相对倍数而不是绝对值：集群规模、实例规格、模型大小都会改变绝对量级，
// 只有"比同集群其它实例慢多少"才是可跨环境迁移的口径。
//
// **enabled 缺省 false**：不配置时 M7 的亲和打分与引入本项之前逐位一致
// （有回归测试守着 `math.Float64bits` 相等）。会改变路由行为的机制必须显式开启。
type RoutingAffinityOverrideConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// ReduceRatio 是开始**降低**亲和奖励的倍数阈值（相对集群中位数）。
	//
	// 0 表示未配置，由 M7 的默认值（1.2）接管。
	ReduceRatio float64 `yaml:"reduce_ratio"`

	// BreakRatio 是**打破**亲和（系数归零）的倍数阈值。
	//
	// 必须大于 ReduceRatio：配反或配成相等会让"降权区间"为空，
	// 亲和只会非 0 即 1，配置看上去生效、实际退化成布尔开关。
	// 0 表示未配置，由 M7 的默认值（1.5）接管。
	BreakRatio float64 `yaml:"break_ratio"`

	// FloorFactor 是降权区间下端的系数（0~1）。倍数从 ReduceRatio 升到
	// BreakRatio 的过程中，亲和系数从 1.0 线性降到它。
	//
	// 0 表示未配置，由 M7 的默认值（0.2）接管。**要表达"降到 0"请用
	// BreakRatio**——倍数一旦达到它，亲和系数就是 0，那是"打破"这一档
	// 的职责，而不是把降权幅度压到 0（那会让两档阈值失去意义）。
	FloorFactor float64 `yaml:"floor_factor"`

	// BreakOnOverload 表示实例被三级过载门判定为「过载」时直接打破亲和。
	//
	// 缺省（未写）为 **true**：这是第 5 项方案里"若实例过载则直接打破亲和"
	// 那一条。它与过载门**协同而不重复**——过载门负责把实例从候选里剔除，
	// 本项只负责亲和奖励的缩放，不重复实现任何剔除判定。
	BreakOnOverload *bool `yaml:"break_on_overload"`
}

// RoutingTimingConf 是「前缀收益单价」的可估计性策略（M7 `routing.TimingPolicy`）。
//
// # 为什么需要一个配置键
//
// `prefix_saving_ms = 命中 token × 单价`，而这个量要与**毫秒级**的 decode
// 压力相比（`ratio = saving / pressure`，`ratio ≥ 1` 时收益闸会撤销一次
// 亲和打破）。后端的 `timings.prompt_per_token_ms = prompt_ms / prompt_n`
// **不是**边际单价，它是"本区间批次规模"的函数：实测同机同模型
// （llama.cpp b11201，同一条 ~1140 token 提示词）
//
//	未命中：cache_n=3     prompt_n=1137  prompt_ms=589.809  ⇒ 0.5187 ms/token
//	命中  ：cache_n=1139  prompt_n=1     prompt_ms=22.956   ⇒ 22.956 ms/token
//
// 相差 **44 倍**。`1139 × 22.956 = 26,147 ms`（诚实值 ≈ 590 ms）会让
// `ratio ≥ 1` 几乎恒成立，于是**每一次**亲和打破都被撤销——
// 前缀亲和覆盖机制（`routing.affinity_override`）在几乎全命中的负载上
// 形同不存在，而本赛题的负载正是 ~99.9% 命中。
type RoutingTimingConf struct {
	// MinPromptTokensForUnitRate 是逐请求单价可估计所需的**最小未命中
	// prefill token 数**（`timings.prompt_n`）。低于它时逐请求单价不可用。
	//
	// 语义：单价必须由足够多的 token 分摊每请求固定开销才有边际意义。
	// `prompt_n = 1` 时 `prompt_ms`（22.956 ms）几乎全部是固定开销。
	//
	// 0（默认）表示未配置，由 M7 的 `DefaultMinPromptTokensForUnitRate`（16）
	// 接管。取 16 的依据是量纲而不是调优：实测 `prompt_n = 22` 时单价
	// 2.673 ms/token 与 `prompt_ms / prompt_n` 自洽，而 `prompt_n = 1` 时
	// 22.956 ms/token 荒谬；16 落在两个观测之间。
	//
	// 校验：负数加载失败。
	MinPromptTokensForUnitRate int `yaml:"min_prompt_tokens_for_unit_rate"`
}

// RoutingQueueConf 是网关排队与背压的参数（第 6 项方案）。
//
// 它解决的问题：高负载下无条件把请求继续推给后端，会让每个实例的 decode
// 队列持续加深，TPOT 的 P99 明显恶化。网关侧加一层有界的等待队列之后，
// 请求在**发出之前**多等一小段，换到的是后端 decode 竞争不再被进一步加剧。
//
// 三个约束一起生效：
//
//	队列容量   入队时若该档位的等待队列已满 → 立即拒绝（429）
//	等待上限   排队超过该时长仍未获得派发机会 → 拒绝（503）
//	Token 速率 每实例的 Token 工作量速率上限（令牌桶），超出即不再往该实例派发
//
// **enabled 缺省 false**：不配置时网关在过载时立刻返回 503，行为与引入
// 本项之前完全一致。
type RoutingQueueConf struct {
	SLO                 QueueSLOConf `yaml:"slo"`
	InputBuckets        []int        `yaml:"input_buckets"`
	InputWeights        []int        `yaml:"input_weights"`
	ReleaseAffinityScan int          `yaml:"release_affinity_scan"`
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// ShortCapacity 是短请求等待队列的容量（等待中的请求数）。
	//
	// "短"取输出档位 short / medium，与 `routing.output_pools` 的档位口径
	// 同源（档位分类是纯函数，分池开关不影响它）。
	//
	// 0 表示未配置，由 M7 的默认值（256）接管。
	ShortCapacity int `yaml:"short_capacity"`

	// LongCapacity 是长请求等待队列的容量（等待中的请求数）。
	//
	// "长"取输出档位 long / xlong。它单独设容量而不是与短请求共用：
	// 一条 1024 Token 的请求在队列里占用的时间与资源都远大于一条 32 Token
	// 的请求，共用一个计数会让长请求把等待位全部占满。
	//
	// 0 表示未配置，由 M7 的默认值（64）接管。
	LongCapacity int `yaml:"long_capacity"`

	// LongReservedShare 是长请求的最低出队份额（0~1）。
	//
	// "短请求优先"若无约束，会让长请求在持续有短请求到达时永远排不到队——
	// 而长请求恰恰是高负载下最容易被饿死、也是 TPOT 恶化的主要来源。
	// 该份额保证每 1/份额 次放行中至少有一次留给长请求。
	//
	// 0 表示未配置，由 M7 的默认值（0.2）接管；必须小于 1，等于 1 会让
	// 长请求完全独占放行（与"短请求优先"的初衷正好相反），加载即失败。
	LongReservedShare float64 `yaml:"long_reserved_share"`

	// MaxWaitMS 是排队等待的上限（毫秒）。超时返回 503。
	//
	// 取值的取舍：它直接叠加在 TTFT 上，因此不能大；但太小时队列几乎
	// 不起作用（后端还没来得及腾出容量）。0 表示未配置，由 M7 的默认值
	// （2000）接管。
	MaxWaitMS int `yaml:"max_wait_ms"`

	// RetryIntervalMS 是队列放行的节流间隔（毫秒）。
	//
	// 队列一次只放行一个等待者，放行之间至少间隔这么久。没有节流时，
	// 一次容量释放会把所有等待者同时唤醒，它们同时重新选点、同时失败——
	// 也就是把后端的瞬时竞争原样搬到调度器里。0 表示未配置，由 M7 的
	// 默认值（50）接管。
	RetryIntervalMS int `yaml:"retry_interval_ms"`

	// TokenRatePerInstance 是每个实例的 Token 工作量速率上限（Token/秒）。
	//
	// 它限制的是"网关往这个实例灌 Token 的速度"，而不是请求数：
	// 一条 1024 Token 的请求与一条 32 Token 的请求对 decode 的占用差
	// 一个数量级，只按请求数限速挡不住它们。0 表示不限制。
	TokenRatePerInstance float64 `yaml:"token_rate_per_instance"`

	// TokenBurstPerInstance 是每实例 Token 速率桶的容量（Token 数）。
	//
	// 0 表示未配置，由 M7 按 `rate × 1 秒` 推导——突发额度默认等于
	// 一秒的持续额度，既允许正常的批处理突发，又不至于让速率限制形同虚设。
	TokenBurstPerInstance int64 `yaml:"token_burst_per_instance"`

	// AgingMS 是长请求在等待队列里的**老化阈值**（毫秒）。
	//
	// 队列的放行顺序是"短请求优先 + 长请求保底份额"（`long_reserved_share`），
	// 保底份额按**次数**分配，不看等待时长。在"短请求持续到达"的负载下，
	// 长请求可以一次次被保底额度排在后面而长期拿不到放行机会——
	// 这正是规范 §三 点名的"长请求不能永久饿死"。
	//
	// 年龄一旦达到本阈值，该长请求**越过保底额度**直接放行一次。
	// 0（默认）表示不启用 aging，放行顺序与引入它之前逐位一致。
	AgingMS int `yaml:"aging_ms"`

	// MaxRedispatchAttempts 是一次入队内**最多**执行多少次
	// "原子复检 + 选点 + 租约"。
	//
	// **为什么必须有这个键**：复检额度是**按次计费**的，而触发复检的兜底
	// 节拍每 `retry_interval_ms` 一次。额度固定为 3 时，一次入队的有效等待
	// 上限由"3 × 节拍"决定，而不是由 `max_wait_ms` 决定（实测：
	// `max_wait_ms=4000` 下 6/6 请求在 51–102ms 就被 503；ON 配置
	// `max_wait_ms=2000` 下 174 个样本的 `queue_redispatch_attempts=3`，
	// 最短等待 75ms）。那会让"等待上限"这个契约名不副实，也把 503 率
	// 抬高到与真实容量无关的水平。
	//
	// 0（默认）表示未配置，生效值由
	// `ceil(max_wait_ms / retry_interval_ms) + 1` 推导（下限 3），
	// 即"额度不会在声明窗口用完之前耗尽"。显式写下的值原样生效，
	// 因此写 3 就逐位恢复引入本键之前的行为。
	//
	// 校验：负数加载失败（`EffectiveQueueMaxRedispatchAttempts` 是唯一
	// 生效值入口，M7 从它取值）。
	MaxRedispatchAttempts int `yaml:"max_redispatch_attempts"`
}

// RoutingEstimateConf 是「预计完成时间」调度的参数。
//
// 预计完成时间 = 预计排队时间 + 预计 prefill 时间 + 预计 decode 时间：
//
//	queue_ms   = tokens_inflight × EWMA_TPOT / decode_capacity
//	prefill_ms = prompt_tokens × EWMA_prefill_ms_per_token
//	decode_ms  = expected_output_tokens × EWMA_TPOT
//
// 它把"实例剩余 Token 工作量"换算成时间，从而不需要为"长请求该避开谁"
// 不断猜权重。
type RoutingEstimateConf struct {
	// DecodeCapacity 是单个实例可并行高效 decode 的流数。
	//
	// 它是上式里唯一无法从请求路径直接观测的量：tokens_inflight × TPOT
	// 得到的是"把当前积压串行处理完"的毫秒数，除以并行度才是真实排队时间。
	//
	// 0 表示未配置，由 M7 的默认值接管。后端自报吞吐（
	// BackendDecodeTokensPS）有效时，M7 会用它校准出一个不小于该基准的
	// 观测并行度，取两者中的较大值。
	DecodeCapacity float64 `yaml:"decode_capacity"`

	// DefaultOutputTokens 是请求未给出 max_tokens 时的保守输出长度估计。
	//
	// 「保守」的方向是**偏大**：高估输出会让预计完成时间偏长，
	// 调度更早地避开积压节点，属于安全方向；低估则会让长请求
	// 误判为很便宜，从而扎进最拥堵的实例。
	//
	// 0 表示未配置，由 M7 的默认值接管。
	DefaultOutputTokens int `yaml:"default_output_tokens"`

	// MaxTokensScanBytes 是解析请求体 max_tokens 的体积上限（字节）。
	//
	// 超过该体积的请求体不再做 JSON 解析，直接用 DefaultOutputTokens：
	// 在 8 MiB 的请求体上做一次完整 JSON 解析会给网关自身叠加毫秒级开销，
	// 直接冲击「未命中网关开销 P50 ≤10ms」。0 表示未配置，由 M7 默认值接管。
	MaxTokensScanBytes int `yaml:"max_tokens_scan_bytes"`
}

// RoutingOutputPoolConf 是长短请求分池的参数。
//
// 它解决的是「32 Token 与 1024 Token 的请求走同一套调度逻辑」：前者的体验
// 由 TTFT 与队列长度决定，后者由 TPOT、剩余 Token 与 decode 容量决定，
// 两者对"哪台实例更合适"的回答本来就不同。把输出长度分成四档，让每档有
// 自己的权重、并让超长档能限定实例池与 Token 配额，就把这件事变成显式配置。
//
// **enabled 缺省 false**：不配置时网关的路由行为与引入分池之前完全一致
// （选点与成本分逐位相同，有回归测试守着）。会改变路由行为的机制必须显式开启。
//
// 档位口径与 M14 压测工具的档位表逐值对齐（其内置 max_tokens 为
// 96/192/384/1024）：96 → short、192 → medium、384 → long、1024 → xlong。
// 这样按档统计时两侧用的是同一套名字，不需要任何映射表。
type RoutingOutputPoolConf struct {
	// Enabled 是总开关。缺省 false。
	Enabled bool `yaml:"enabled"`

	// 档位阈值（**预计输出 Token 数**），语义左闭右开：
	//
	//	short   [0, short_max_tokens)
	//	medium  [short_max_tokens, medium_max_tokens)
	//	long    [medium_max_tokens, xlong_min_tokens)
	//	xlong   [xlong_min_tokens, +∞)
	//
	// "预计输出"取请求里的 max_tokens（缺失时用 routing.estimate.default_output_tokens）：
	// 无法准确预测时用 max_tokens 作为**保守估计**，方向偏大是安全的——
	// 它保证长请求不会被误判成短请求，反过来会把短档池的 TTFT 拖垮。
	//
	// 0 表示未配置，由 M7 的默认值（128 / 256 / 1024）接管。
	ShortMaxTokens  int `yaml:"short_max_tokens"`
	MediumMaxTokens int `yaml:"medium_max_tokens"`
	XLongMinTokens  int `yaml:"xlong_min_tokens"`

	// Weights 是各档的权重覆盖。
	Weights RoutingOutputPoolWeights `yaml:"weights"`

	// XLong 是超长档的池与配额规则。
	XLong RoutingXLongConf `yaml:"xlong"`
}

// RoutingOutputPoolWeights 是四档各自的权重覆盖。
//
// 用指针而不是值：某一档不写（nil）表示**沿用 routing.weights**，而
// "显式把某一项配成 0"是短档的合理配置——值类型的零值无法区分这两者，
// 结果是"只改了一档、其余三档被静默清空"。
type RoutingOutputPoolWeights struct {
	Short  *RoutingWeights `yaml:"short"`
	Medium *RoutingWeights `yaml:"medium"`
	Long   *RoutingWeights `yaml:"long"`
	XLong  *RoutingWeights `yaml:"xlong"`
}

// RoutingXLongConf 是超长档的「独立实例池」与「严格 Token 配额」规则。
//
// 两条规则各自可选，都为空时超长档与其它档共用实例，但保留自己的权重。
type RoutingXLongConf struct {
	// Endpoints 是超长档专属实例池（实例 ID 列表）。
	//
	// 空（缺省）= 不限制。非空时超长档只会落在列表内的实例上，
	// 其余实例会被硬过滤剔除（原因 `不在超长档实例池`）。
	//
	// 为什么需要它：一条超长请求会长期占住 decode 批次——它把同批次里
	// 所有短请求的 TTFT 一起拖慢，而短请求的持续涌入也会不断打断它的
	// decode 连续性。物理上这是"两种工作负载不应混跑"，配置上就是一个列表。
	Endpoints []string `yaml:"endpoints"`

	// TokenBudgetPerInstance 是超长档在单实例上的严格 Token 工作量配额。
	//
	// 0（缺省）= 沿用 routing.overload.token_budget_per_instance；
	// 配置为正数时**覆盖**通用预算（它是超长档的专属额度声明，不是对通用预算
	// 的微调，因此不取两者的较小值）。
	TokenBudgetPerInstance int64 `yaml:"token_budget_per_instance"`
}

// 长短请求分池的档位阈值默认值。
//
// 与 M7 的 DefaultOutputPoolConfig 保持一致：M0 是纯数据模块（不 import
// 任何业务模块），所以这里只能各写一份常量。两份的一致性由配置校验与
// M7 的单元测试共同守着——它们不一致时症状是"配置里写的阈值与生效值不同"。
const (
	// DefaultOutputPoolShortMaxTokens 是短档上界（不含）。
	DefaultOutputPoolShortMaxTokens = 128
	// DefaultOutputPoolMediumMaxTokens 是中档上界（不含）。
	DefaultOutputPoolMediumMaxTokens = 256
	// DefaultOutputPoolXLongMinTokens 是超长档下界（含）。
	DefaultOutputPoolXLongMinTokens = 1024
)

// 动态覆盖前缀亲和的倍数阈值默认值。
//
// 与上面的分池阈值同一约定：M0 是纯数据模块（不 import 任何业务模块），
// 这里只为 `Validate` 计算"生效值"用；真正的默认值由 M7 的
// `DefaultAffinityOverrideConfig()` 给出，两处的一致性由配置校验与
// M7 单元测试共同守着。
const (
	// DefaultAffinityReduceRatio 是开始降低亲和奖励的倍数阈值（1.2 倍中位数）。
	DefaultAffinityReduceRatio = 1.2
	// DefaultAffinityBreakRatio 是打破亲和（系数归零）的倍数阈值（1.5 倍中位数）。
	DefaultAffinityBreakRatio = 1.5
)
