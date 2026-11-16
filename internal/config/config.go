// --- 模块边界声明 ---
// 模块: M0 配置契约 (internal/config/)
// 职责: 加载 YAML 为强类型结构、严格校验、环境变量展开、收敛默认值语义。
//       本模块只描述数据，不含任何运行时行为（无网络、无 goroutine、无业务判断）。
// 允许修改: 本文件、internal/config/ 下的文件、config/*.yaml、.env.example。
// 禁止修改: 其他模块只允许读 config.Config 的取值，不得修改本模块。
// 接口文档: docs/interfaces/config.md
// 改接口时必须同步: docs/interfaces/config.md 的「对外接口」与「变更记录」
// ---

// Package config 负责加载与校验网关的外置配置。
//
// 设计约束（对应赛题"配置文件需脱敏、权重可调整、支持热更新"的要求）：
//   - 所有可调策略（权重、TTL、超时、限流）都必须外置，不写死在代码里；
//   - 密钥不进入仓库：配置里只放占位符，真实值通过环境变量注入；
//   - 校验失败必须在启动时立即失败，不允许带病运行。
package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// envRefPattern 匹配 ${VAR} 与 ${VAR:-default} 形式的环境变量占位符。
var envRefPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// Config 是网关的完整配置树。
type Config struct {
	Server    ServerConfig  `yaml:"server"`
	Auth      AuthConfig    `yaml:"auth"`
	Models    []ModelConfig `yaml:"models"`
	Logging   LoggingConfig `yaml:"logging"`
	Cache     CacheConfig   `yaml:"cache"`
	Routing   RoutingConfig `yaml:"routing"`
	Breaker   BreakerConf   `yaml:"breaker"`
	Collector CollectorConf `yaml:"collector"`
	Prefix    PrefixConf    `yaml:"prefix"`
	Metrics   MetricsConf   `yaml:"metrics"`
	RateLimit RateLimitConf `yaml:"rate_limit"`
	Upstream  UpstreamConf  `yaml:"upstream"`
	Retry     RetryConf     `yaml:"retry"`
}

// RetryConf 控制跨节点重试。
//
// 重试是**放大器**：它能救回偶发失败，也能把局部故障放大成全局故障。
// 因此默认只开一次、只覆盖"后端明确表示自己不可用"的失败，
// 并且整体受预算约束。
type RetryConf struct {
	// Enabled 关闭后所有失败直接返回，不做跨节点重试。
	Enabled *bool `yaml:"enabled"`

	// BudgetRatio 是重试量相对请求量的上限（令牌桶的补充速率）。
	// 默认 0.05，即"重试不超过正常请求的 5%"。
	//
	// 为什么必须有预算：故障期失败请求会集中出现，若不加限制，
	// 重试会让发往后端的请求量翻倍，把"一个实例坏了"升级成"整集群过载"。
	BudgetRatio float64 `yaml:"budget_ratio"`

	// BudgetBurst 是允许的突发重试数（桶容量）。
	//
	// 不能设为 0：低流量下 5% 的预算长期不足 1 个令牌，
	// 会让重试等于完全关闭——而恰恰是低流量时重试的收益最确定。
	BudgetBurst float64 `yaml:"budget_burst"`
}

// RetrySettings 返回重试配置的最终取值。
func (c *Config) RetrySettings() (enabled bool, ratio, burst float64) {
	enabled = true
	if c.Retry.Enabled != nil {
		enabled = *c.Retry.Enabled
	}
	ratio = c.Retry.BudgetRatio
	if ratio <= 0 {
		ratio = 0.05
	}
	burst = c.Retry.BudgetBurst
	if burst <= 0 {
		burst = 5
	}
	return enabled, ratio, burst
}

// UpstreamConf 是与后端推理服务通信的参数。
//
// 为什么必须有超时（这是实测暴露出来的）：
//
//	长稳测试中出现"极少数请求永久挂起"——goroutine 栈显示它们卡在
//	net/http 的 roundTrip 上等待响应头，而对应的后端当时是健康的。
//	上游客户端刻意不设 Client.Timeout（长回答的流式响应不能被总时长掐断），
//	于是**只要有一个连接在发完请求后再也没有回应，这个请求就会永久占用
//	一个客户端连接与一个 goroutine**。压测里表现为吞吐缓慢下滑：
//	worker 被一个个卡死，10 分钟后全部 160 个 worker 都被占满、彻底停摆。
//
//	ResponseHeaderTimeout 只限制"发出请求到收到响应头"这一段，
//	**不影响已经开始的流式响应**——首 Token 之后生成多久都不受它约束。
//	因此它是这类网关的正确超时位置：既堵住了无限等待，又不打断长回答。
type UpstreamConf struct {
	// ResponseHeaderTimeoutMS 是等待后端响应头的上限（毫秒）。0 表示使用默认值。
	ResponseHeaderTimeoutMS int `yaml:"response_header_timeout_ms"`
	// 0 使用 M3 默认空闲连接池容量；正数用于高并发上游连接复用。
	MaxIdleConns        int `yaml:"max_idle_conns"`
	MaxIdleConnsPerHost int `yaml:"max_idle_conns_per_host"`
	// MaxConnsPerHost 限制到单个上游的拨号中、在途和空闲连接总数。0 表示不限制。
	MaxConnsPerHost    int  `yaml:"max_conns_per_host"`
	MaxConcurrentDials int  `yaml:"max_concurrent_dials"`
	UnencryptedHTTP2   bool `yaml:"unencrypted_http2"`
}

// DefaultUpstreamResponseHeaderTimeout 是等待响应头的默认上限。
//
// 取 60 秒：真实推理引擎在排队很深时，首 Token 延迟达到几十秒是可能的
// （赛题的 32K 上下文场景尤其如此），因此不能取太短；
// 但它必须存在——"无上限"会让一个坏连接永久吃掉一个请求槽位。
const DefaultUpstreamResponseHeaderTimeout = 60 * time.Second

// 调度策略名的受控枚举（`routing.strategy`）。//
// 四者都必须保留：`weighted_cost` 是既有的加权成本评分，
// `estimated_completion` 是「预计完成时间最短优先」，
// `capacity_aware` 是「容量感知评分」（work / capacity），
// `service_curve` 是「服务曲线 + 双预算 slack」。
// 删除任何一个都会让历次压测的对照基线不复存在。
const (
	// RoutingStrategyWeightedCost 是两阶段加权成本评分（缺省行为）。
	RoutingStrategyWeightedCost = "weighted_cost"
	// RoutingStrategyFirstToken prioritizes observed first-content latency within admission limits.
	RoutingStrategyFirstToken = "first_token"
	// RoutingStrategyEstimatedCompletion 是预计完成时间最短优先。
	RoutingStrategyEstimatedCompletion = "estimated_completion"
	// RoutingStrategyCapacityAware 是容量感知评分：以
	// `work / capacity × kv_pressure_penalty` 取代加权成本作为选点准则，
	// 并把 KV 压力到临界值的实例硬过滤剔除。
	//
	// 它同时是 `routing.capacity` 那一段的总开关：不选它时那一段的
	// 参数**一次都不会被读到**，因此缺省配置下的路由行为与引入它之前
	// 逐位一致。
	RoutingStrategyCapacityAware = "capacity_aware"
	// RoutingStrategyServiceCurve 是服务曲线 + 双预算 slack：用 M7 在线估计的
	// 服务曲线预测每个候选的 TTFT / TPOT，与**按输出档位**的预算比较，取
	// `max(predicted_ttft/ttft_budget, predicted_tpot/tpot_budget)` 最小者
	// （冻结的 §2 选择顺序：先双达标、再最小比值、最后平局）。
	//
	// 它同时是 `routing.service_curve` 那一段的总开关：不选它时那一段的
	// 参数**一次都不会被读到**，因此缺省配置下的路由行为与引入它之前
	// 逐位一致。
	//
	// 取值必须与 M7 的 `routing.StrategyServiceCurve` 逐字相同——M0 是纯数据
	// 模块，按依赖方向不能 import M7，所以这份对应关系由 M12 的一条单测
	// 守住（见 cmd/gateway 的装配单测）。
	RoutingStrategyServiceCurve = "service_curve"
)

// DefaultCapacityKVPressureThresholdForConfig 是 `routing.capacity.kv_pressure_threshold`
// **未配置（nil）**时的生效值，用于按生效值做迟滞校验。
//
// 它必须与 M7 的 `DefaultCapacityKVPressureThreshold` 相同：M0 与 M7 各有一份
// "生效值"的定义，靠这一处显式对齐 + 各自的单测守住（与
// `DefaultOutputPoolShortMaxTokens` 等常量的处理同一约定）。
const DefaultCapacityKVPressureThresholdForConfig = 0.90

// DefaultQueueMaxWaitMSForConfig 是 `routing.queue.max_wait_ms` 的生效默认值
// （毫秒），与 M7 `DefaultQueueMaxWaitMS` 保持一致。
//
// 它只用于**校验时按生效值比较**（例如 `routing.queue.aging_ms` 必须小于
// 等待上限）；M7 仍然从 `Config` 取值，不从本常量取值。
// 与 `DefaultCapacityKVPressureThresholdForConfig` 同一处理：一个未写的键
// 不应当让一条本该被拦下的组合悄悄通过校验。
const DefaultQueueMaxWaitMSForConfig = 2000

// DefaultQueueRetryIntervalMSForConfig 是 `routing.queue.retry_interval_ms` 的
// 生效默认值（毫秒），与 M7 `DefaultQueueRetryIntervalMS` 保持一致。
//
// 与 `DefaultQueueMaxWaitMSForConfig` 同一用途：未写这两个键时
// `max_redispatch_attempts` 的**推导式生效值**仍然要能算出来并参与校验。
const DefaultQueueRetryIntervalMSForConfig = 50

// DefaultQueueMaxRedispatchAttemptsForConfig 是
// `routing.queue.max_redispatch_attempts` 的**下限**（与 M7
// `DefaultQueueMaxRedispatchAttempts` 相同）。
//
// ⚠️ 它**不是**未配置时的生效值：未配置时生效值由
// `ceil(max_wait_ms / retry_interval_ms) + 1` 推导（见
// `EffectiveQueueMaxRedispatchAttempts`），因为一个固定的小额度会让
// "有效等待上限"由**复检次数**而不是 `max_wait_ms` 决定——那正是缺陷 D2。
const DefaultQueueMaxRedispatchAttemptsForConfig = 3

// EffectiveQueueMaxRedispatchAttempts 返回 `routing.queue.max_redispatch_attempts`
// 的**生效值**（0 与未配置同义）。
//
// 推导规则（与 M7 `normalizeQueueConfig` 的推导**必须逐字一致**）：
//
//	未配置（<= 0） ⇒ max(ceil(生效 max_wait_ms / 生效 retry_interval_ms) + 1, 下限 3)
//	已配置        ⇒ 该值本身（>= 1）
//
// 为什么未配置时不是常数 3：复检额度是**按次计费**的，而触发复检的兜底节拍
// 每 `retry_interval_ms` 一次。额度取常数 3 时，一次入队的有效等待上限是
// "3 × 50ms ≈ 150ms"，与 `max_wait_ms` 声明的窗口（例如 4000ms）相差 20 倍
// 以上——请求会在声明窗口远未到点时被 503（实测：`max_wait_ms=4000` 下
// 6/6 在 51–102ms 被拒；ON 配置 `max_wait_ms=2000` 下 174 个样本的
// `queue_redispatch_attempts=3`，最短等待 75ms）。额度必须随窗口缩放，
// "等待上限"才是 `max_wait_ms` 说的那个数。
//
// 已配置时**不做**派生：显式写下的值就是生效值，这既是回退口（写 3 即恢复
// 旧行为），也让"复检次数上界"仍然是一个可以被压低的、有意的资源约束。
func (c *Config) EffectiveQueueMaxRedispatchAttempts() int {
	if c == nil {
		return DefaultQueueMaxRedispatchAttemptsForConfig
	}
	q := c.Routing.Queue
	if q.MaxRedispatchAttempts > 0 {
		return q.MaxRedispatchAttempts
	}
	maxWait := q.MaxWaitMS
	if maxWait <= 0 {
		maxWait = DefaultQueueMaxWaitMSForConfig
	}
	retry := q.RetryIntervalMS
	if retry <= 0 {
		retry = DefaultQueueRetryIntervalMSForConfig
	}
	n := (maxWait+retry-1)/retry + 1
	if n < DefaultQueueMaxRedispatchAttemptsForConfig {
		n = DefaultQueueMaxRedispatchAttemptsForConfig
	}
	return n
}

// RoutingStrategy 返回生效的调度策略名。
//
// 缺省（配置里没写）等价于 RoutingStrategyWeightedCost，
// 因此不配置这一项的运行行为与引入它之前完全一致。
func (c *Config) RoutingStrategy() string {
	if c == nil || c.Routing.Strategy == "" {
		return RoutingStrategyWeightedCost
	}
	return c.Routing.Strategy
}

// MetricsConf 是可观测配置。
type MetricsConf struct {
	// Enabled 控制是否暴露 /metrics。
	Enabled bool `yaml:"enabled"`
	// StatsIntervalMS 是运行时状态（实例健康、熔断、缓存条目数）
	// 同步为指标的周期。
	//
	// 取值理由：这些是 Gauge 型状态量，更新频率只需足以让看板不显示
	// 停滞数据即可。5 秒是经验值——太频繁会让 Prometheus 产生大量
	// 重复样本，太慢则故障时的状态变化看不出来。
	StatsIntervalMS int `yaml:"stats_interval_ms"`
	// MissTail 是未命中尾部诊断。缺省关闭，不分配样本、不改变请求路径。
	MissTail MissTailConfig `yaml:"miss_tail"`
	// LatencyPhases 是请求级 TTFT/TPOT 分段归因。缺省关闭。
	//
	// 与 MissTail 分开的原因：分段归因要覆盖**全部**请求（含缓存命中），
	// 而 MissTail 只收未命中请求。两者取样集合不同，共用一个开关会让
	// "命中请求的构成"无法与"未命中请求的构成"对照。
	LatencyPhases LatencyPhasesConfig `yaml:"latency_phases"`
	// AcceptTiming 是 Accept 返回之前的入口观测层。缺省关闭。
	//
	// 独立于 LatencyPhases：分段归因观测的是「一条请求」，
	// 而这里观测的是「一次连接在被应用取走之前」的窗口——
	// 连接可能建立了却从未发出请求，那段等待不会出现在任何请求级字段里。
	AcceptTiming AcceptTimingConfig `yaml:"accept_timing"`
}

// RateLimitConf 是限流配置。
type RateLimitConf struct {
	// Enabled 总开关。默认关闭。
	//
	// 默认关闭的理由：限流阈值必须由业务方根据真实容量确定。
	// 给一个"看起来合理"的默认值（例如 100 QPS）在生产上可能
	// 过于宽松或过于严格，两种都会造成问题。
	Enabled bool `yaml:"enabled"`
	// DefaultQPS 是租户默认的每秒请求上限。0 表示不限制。
	DefaultQPS int `yaml:"default_qps"`
	// DefaultBurst 是租户默认的并发上限。0 表示不限制。
	//
	// 对大模型网关来说，并发上限往往比 QPS 更关键：
	// 单次请求可能持续数十秒，QPS 低但并发高同样会打满后端。
	DefaultBurst int `yaml:"default_burst"`
	// GlobalQPS 是全局每秒请求上限。
	GlobalQPS int `yaml:"global_qps"`
	// GlobalBurst 是全局并发上限。
	GlobalBurst int `yaml:"global_burst"`
	// IdleTTLSeconds 是租户计数的空闲回收时间。
	//
	// 必须回收：租户 ID 来自请求头，攻击者可以用随机租户 ID
	// 制造无限多的计数条目，把限流器本身变成内存耗尽攻击面。
	IdleTTLSeconds int `yaml:"idle_ttl_seconds"`
	// Tenants 是租户级覆盖。
	Tenants map[string]TenantQuotaConf `yaml:"tenants"`
}

// TenantQuotaConf 是单个租户的配额。
type TenantQuotaConf struct {
	QPS   int `yaml:"qps"`
	Burst int `yaml:"burst"`
}

// PrefixConf 是前缀亲和目录配置。
//
// 对应赛题原文点名的机制："针对重复的系统提示词（System Prompt）或高频问答，
// 设计一套应用层或推理层的前缀缓存（Prefix Cache）机制，以减少重复计算。"
// 推理层的 KV 复用由 vLLM 等引擎完成；网关这一侧负责**把请求送回已经
// 缓存了该前缀的实例**，让引擎的缓存真正被命中。
type PrefixConf struct {
	// Enabled 控制是否启用前缀亲和。
	Enabled bool `yaml:"enabled"`
	// TTLSeconds 是亲和记录的有效期。
	//
	// 默认 300 秒（5 分钟）：vLLM 的 KV 会在显存压力下被换出，换出后
	// 亲和记录就失效了。宁可多失效几次（损失少量亲和收益），也不要把
	// 请求送到一个早已没有该前缀缓存的实例上——那比不做亲和更慢。
	TTLSeconds int `yaml:"ttl_seconds"`
	// MaxInstancesPerPrefix 限制单个前缀保留的实例记录数。
	MaxInstancesPerPrefix int `yaml:"max_instances_per_prefix"`
	// MaxEntries 限制不同前缀的数量；0 使用 M9 默认 16384。
	MaxEntries int `yaml:"max_entries"`
	// MaxSharedPublishes 限制异步共享发布并发；0 使用 M9 默认 16。
	MaxSharedPublishes int `yaml:"max_shared_publishes"`
}

// RoutingConfig 是调度器的可调参数。
//
// 全部外置的理由：权重必须能在压测中现场调整以观察效果，
// 若写死在代码里，"调整算法权重"这一演示动作就需要重新编译，无法现场演示。
type RoutingConfig struct {
	// CapacityObserver is passive evidence only; absent/false preserves R0.
	CapacityObserver RoutingCapacityObserverConfig `yaml:"capacity_observer"`
	// Weights 是成本函数各项权重。
	Weights RoutingWeights `yaml:"weights"`
	// EWMAAlpha 是 EWMA 平滑系数，取值 (0,1)，越大越贴近瞬时值。
	EWMAAlpha float64 `yaml:"ewma_alpha"`
	// MaxConcurrencyPerInstance 是单实例并发上限，超过则从候选剔除。
	MaxConcurrencyPerInstance int64 `yaml:"max_concurrency_per_instance"`
	// TTFTNormalizeMS 是 EWMA TTFT 的归一化上界（毫秒）。
	TTFTNormalizeMS float64 `yaml:"ttft_normalize_ms"`
	// QueueNormalize 是队列深度的归一化上界。
	QueueNormalize float64 `yaml:"queue_normalize"`
	// TPOTNormalizeMS 是 EWMA TPOT（每输出 Token 耗时）的归一化上界（毫秒）。
	//
	// 与 TTFTNormalizeMS 同构：超过该值一律记为 1.0。取值必须贴近实际 TPOT
	// 量级，否则 TPOT 项会被压成一个几乎恒定的常数而起不到区分作用。
	TPOTNormalizeMS float64 `yaml:"tpot_normalize_ms"`
	// DecodeQueueNormalize 是 decode 队列深度的归一化上界。
	DecodeQueueNormalize float64 `yaml:"decode_queue_normalize"`
	// DecodeTokensNormalize 是「当前生成 Token 数」的归一化上界。
	DecodeTokensNormalize float64 `yaml:"decode_tokens_normalize"`
	// TieEpsilon 是判定分差极小的阈值，在此区间内用加权随机打散。
	TieEpsilon float64 `yaml:"tie_epsilon"`
	// HysteresisBonus 是给已承载流量节点的迟滞奖励，减少决策抖动。
	HysteresisBonus float64 `yaml:"hysteresis_bonus"`
	// CumulativeShareMargin 是"派发份额门控"的余量，0 表示关闭该门控。
	//
	// 用指针而不是普通 float64：YAML 里没写这一项时指针为 nil，
	// 程序回落到 M7 的默认值（当前为 0，即关闭）；若用普通 float64，未配置与
	// "显式配置为 0（关闭）"无法区分，会导致默认关闭——
	// 这类"配置项看起来生效、实际被零值吃掉"的问题极难排查。
	CumulativeShareMargin *float64 `yaml:"cumulative_share_margin"`
	// LogDecisions 控制是否在访问日志中记录完整决策明细。
	LogDecisions *bool `yaml:"log_decisions"`

	// Strategy 是调度策略名。
	//
	//	""（缺省）/ "weighted_cost"    两阶段加权成本评分（既有行为）
	//	"estimated_completion"         预计完成时间最短优先
	//
	// 缺省值与 "weighted_cost" 等价，因此**不写这一项时路由行为与引入
	// 该开关之前逐位一致**（有回归测试守着）。要启用预计完成时间调度
	// 必须显式配置——"用哪种策略"应该在配置里可见。
	//
	// 非法取值在 Load 阶段被 Validate 拒绝，不会静默回落到默认值：
	// 一个拼错的策略名若被静默忽略，压测结果就无法解释了。
	Strategy string `yaml:"strategy"`

	// Estimate 是「预计完成时间」所需的参数。
	Estimate RoutingEstimateConf `yaml:"estimate"`

	// Overload 是三级过载门（正常 / 拥塞 / 过载）的参数。
	Overload RoutingOverloadConf `yaml:"overload"`

	// OutputPools 是长短请求分池的参数：档位阈值、各档权重覆盖、
	// 超长档的独立实例池与严格 Token 配额。
	OutputPools RoutingOutputPoolConf `yaml:"output_pools"`

	// AffinityOverride 是「动态覆盖前缀亲和」的参数：按实例的 decode 压力
	// 相对集群中位数的倍数，决定保留 / 降低 / 打破亲和奖励。
	AffinityOverride RoutingAffinityOverrideConf `yaml:"affinity_override"`

	// Queue 是网关排队与背压的参数（短/长队列、等待上限、
	// 每实例 Token 速率限制）。
	Queue RoutingQueueConf `yaml:"queue"`

	// Timing 是「前缀收益单价」的可估计性策略（M7 `routing.TimingPolicy`）。
	//
	// 未写本段时 M7 用 `DefaultTimingPolicy()`（下限 16），行为与引入本键
	// 之前不同：修复前 M7 的单价来源是 M4 的 `EWMAPrefillMSPerToken`
	// （TTFT / 全量 prompt token），在几乎全命中的负载上把命中 token 也
	// 计进分母 ⇒ 系统性低估；而 44 倍**高估**的那一条（逐请求
	// `prompt_ms / prompt_n`）此前根本没有调用点。本键与 M7 的单价取值
	// 规则一起把"单价从哪来"收敛成一个可判定的来源，见 `RoutingTimingConf`。
	Timing RoutingTimingConf `yaml:"timing"`

	// Progress 是流式实时进度上报的口径（M11 使用）。
	Progress DecodeProgressConf `yaml:"progress"`

	// Capacity 是「容量感知评分」的参数（`strategy: capacity_aware`）。
	//
	// **本段没有 enabled 开关**：开关就是 `routing.strategy` 本身。
	// 选 weighted_cost 或 estimated_completion 时本段一次都不会被读到。
	Capacity RoutingCapacityConf `yaml:"capacity"`

	// Admission 是「网关准入」的参数：每个后端独立维护等待队列长度、
	// 在途 Token 预算、解码流槽位三项预算，queue gate 与 capacity gate
	// 分开判定、分开计量。
	Admission RoutingAdmissionConf `yaml:"admission"`

	// FairShare 是「按后端 × 输出长度档位公平调度」的参数：用 DRR 在
	// {实例 × short/medium/long/xlong} 的组合之间分配放行机会。
	FairShare RoutingFairShareConf `yaml:"fair_share"`

	// Adaptive 是每后端动态并发控制（AIMD）的参数。
	Adaptive RoutingAdaptiveConf `yaml:"adaptive"`

	// TailGuard 是尾延迟保护的参数。
	TailGuard RoutingTailGuardConf `yaml:"tail_guard"`

	// AmplificationGuard 是**放大守卫**的参数（`routing.amplification_guard`）。
	//
	// 它与 TailGuard 互补而不是重复：
	//
	//	TailGuard          回答"尾延迟有没有相对基线恶化"
	//	AmplificationGuard 回答"我们现在是不是已经站在后端的放大区里"
	//
	// 后者的必要性来自本机 Mock 的实测：`tpotForCurrentLoad()` 在
	// `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大（封顶 4×）。
	// 也就是说**只要并发越过拐点，尾延迟就一定会涨**，此时只看"尾延迟涨了
	// 没有"会把一个必然发生的结果当成异常；而"并发是否越过拐点"是一个
	// 更早、更确定的信号。两个信号同时成立才收紧，可以把误触发压下去。
	//
	// **`Enabled` 缺省 false**。
	AmplificationGuard RoutingAmplificationGuardConf `yaml:"amplification_guard"`

	// ServiceCurve 是「服务曲线 + 双预算 slack」的参数
	// （`strategy: service_curve`）。
	//
	// **本段没有 enabled 开关**：开关就是 `routing.strategy` 本身，与
	// Capacity 段同一条约定。选 weighted_cost / estimated_completion /
	// capacity_aware 时本段一次都不会被读到。
	//
	// 为什么需要它：M7 的服务曲线子系统一直**在生产里测量**（默认
	// `weighted_cost` 下流式收尾照样上报观测，`/debug/instances?explain=`
	// 里的 `service_curve.cells` 是真实数据），但它的**选点**半段
	// （`serviceCurveChoose` / 双预算推导）在此前完全不可达——因为
	// `routing.strategy: service_curve` 会被 Validate 拒绝，而 M7 那些参数
	// 生活在它自己的结构上、没有 YAML 标签，运营方既选不了策略也调不了参数。
	// 本段就是那半段的可达入口。
	ServiceCurve RoutingServiceCurveConf `yaml:"service_curve"`

	// PredictionGuard calibrates TTFT predictions from completed backend requests.
	// This rollout currently supports shadow mode only; it never changes selection.
	PredictionGuard RoutingPredictionGuardConf `yaml:"prediction_guard"`
	DecodeGuard     RoutingDecodeGuardConf     `yaml:"decode_guard"`

	// InputIsolation 把长输入放进有独立保留容量的池。缺省关闭，选点与引入前一致。
	InputIsolation RoutingInputIsolationConf `yaml:"input_isolation"`

	// Pools 把后端切成 TTFT 敏感池与 TPOT 敏感池，各自保留容量。
	//
	// 与 InputIsolation 的区别：后者按**输入长度**分池，本段按**输出长度**
	// 分池——短输出请求的体验由首字决定，长输出请求的体验由逐 token 速度决定，
	// 两者的瓶颈根本不是同一个，因此不能用同一个池。
	//
	// 缺省关闭。
	Pools RoutingPoolsConf `yaml:"pools"`
}

// RoutingCapacityObserverConfig enables fixed-size per-generation counters and
// the existing bounded request scalar log. No score or capacity limit changes.
type RoutingCapacityObserverConfig struct {
	Enabled bool `yaml:"enabled"`
}

// RoutingPredictionGuardConf controls the opt-in conservative TTFT shadow estimate.
type RoutingPredictionGuardConf struct {
	Enabled                 bool    `yaml:"enabled"`
	Mode                    string  `yaml:"mode"`
	WindowSamples           int     `yaml:"window_samples"`
	WindowTTLMS             int     `yaml:"window_ttl_ms"`
	MinSamples              int     `yaml:"min_samples"`
	UnderestimateQuantile   float64 `yaml:"underestimate_quantile"`
	FallbackUnderestimateMS float64 `yaml:"fallback_underestimate_ms"`
	StaleAfterMS            int     `yaml:"stale_after_ms"`
	StalePenaltyMS          float64 `yaml:"stale_penalty_ms"`
	UncertaintyMS           float64 `yaml:"uncertainty_ms"`
	WeightedCostMaxDelta    float64 `yaml:"weighted_cost_max_delta"`
	WeightedTPOTMaxRatio    float64 `yaml:"weighted_tpot_max_ratio"`
	WeightedInflightMax     int64   `yaml:"weighted_inflight_max"`
}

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

// RoutingServiceCurveTierNames 是 `routing.service_curve.baseline_*` 两个映射
// 允许的档位名（M7 的 `OutputClass.String()` 取值）。
//
// 为什么要在这里再写一份：M0 是纯数据模块，按依赖方向不能 import M7，
// 而"档位名写错 ⇒ 这个键谁都读不到"正是本项目反复出现的静默失效类缺陷
// （与本次 13 个 `cache.l3.*` 键同一个类）。因此这里用白名单**加载即失败**，
// 由 M12 的装配单测守住它与 M7 枚举逐字一致。
var RoutingServiceCurveTierNames = []string{"short", "medium", "long", "xlong"}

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

// RoutingOverloadConf 是三级过载门的参数。
//
// 三级状态：
//
//	正常    正常参与路由
//	拥塞    只接短请求（预计输出 ≤ CongestedMaxOutputTokens）
//	过载    暂时不接收新的生成请求
//
// **每一级都成对给出进入阈值与恢复阈值**（迟滞），例如 token 工作量的
// 进入阈值 EnterRatio=0.8、恢复阈值 ExitRatio=0.6：只有回落到 60% 以下
// 才离开过载状态。少了一半会让实例在阈值附近反复切换，
// 表现为流量在实例之间来回抖动、P99 反而变差。
type RoutingOverloadConf struct {
	// Enabled 是总开关。缺省 false：默认不改变既有路由行为。
	Enabled bool `yaml:"enabled"`
	// TokenBudgetPerInstance 是单实例 tokens_inflight 预算（Token 数）。
	// 0 表示未配置，由 M7 的默认值接管。
	TokenBudgetPerInstance int64 `yaml:"token_budget_per_instance"`
	// EnterRatio / ExitRatio 是"过载"级的进入 / 恢复比例（相对预算）。
	EnterRatio float64 `yaml:"enter_ratio"`
	ExitRatio  float64 `yaml:"exit_ratio"`
	// CongestEnterRatio / CongestExitRatio 是"拥塞"级的进入 / 恢复比例。
	CongestEnterRatio float64 `yaml:"congest_enter_ratio"`
	CongestExitRatio  float64 `yaml:"congest_exit_ratio"`
	// CongestedMaxOutputTokens 是拥塞态允许接入的最大预计输出长度。
	CongestedMaxOutputTokens int `yaml:"congested_max_output_tokens"`
	// DecodeQueueThreshold 是 decode 队列深度的过载阈值（后端自报）。
	DecodeQueueThreshold int64 `yaml:"decode_queue_threshold"`
	// TPOTMedianRatio / TPOTMedianExitRatio 是瞬时 TPOT 相对集群中位数的
	// 进入 / 恢复倍数。
	TPOTMedianRatio     float64 `yaml:"tpot_median_ratio"`
	TPOTMedianExitRatio float64 `yaml:"tpot_median_exit_ratio"`
	// TPOTWorsenWindows 是"连续多个窗口 TPOT 恶化"的窗口数。
	TPOTWorsenWindows int `yaml:"tpot_worsen_windows"`
	// KVCacheThreshold / KVCacheExitRatio 是 KV Cache 使用率的进入 / 恢复阈值。
	KVCacheThreshold float64 `yaml:"kv_cache_threshold"`
	KVCacheExitRatio float64 `yaml:"kv_cache_exit_ratio"`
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

// DecodeProgressConf 是流式实时进度上报口径。
//
// 它同时决定两件事：M11 多久更新一次瞬时 TPOT，以及 M4 的瞬时 TPOT
// 用多强的平滑。两者必须一起配置，否则"更新频率很快但平滑很重"
// 这种自相矛盾的组合会让瞬时 TPOT 既不快也不稳。
type DecodeProgressConf struct {
	// ChunkInterval 是每多少个输出增量块更新一次进度（取先到者）。
	ChunkInterval int `yaml:"chunk_interval"`
	// IntervalMS 是进度更新的最长间隔（毫秒）。
	IntervalMS int `yaml:"interval_ms"`
	// InstantAlpha 是瞬时 TPOT 的 EWMA 平滑系数，取值 (0,1)。
	InstantAlpha float64 `yaml:"instant_alpha"`
	// TPOTWindow 是"连续多个窗口 TPOT 恶化"判定所用的观测窗口数。
	TPOTWindow int `yaml:"tpot_window"`

	// FallbackTokensPerChunk 是"输出块 → 输出 Token"的**兜底折算系数**，
	// 只在拿不到流末 usage 时使用。
	//
	// **为什么需要它**：M4 的瞬时 TPOT 是按**输出块**计的，而块大小随档位
	// 变化约 10 倍（`step = len(runes)/completionTokens + 1`），于是同一个
	// 实例的瞬时 TPOT 取决于在跑哪一档请求。单位正确的口径必须用本次请求
	// **真实**的"块/Token"比值来折算——那个比值只有流末 usage 能给。
	// 拿不到 usage 时（非流式、后端不回 usage、输出只有 1 个 Token）
	// 只能用一个常数近似，而**近似值必须被标记为折算值**
	// （见 registry.Signals.InstantTPOTTokenDerived）。
	//
	// 0（默认）= **不做折算**：此时不写单位正确的那一份信号，
	// `estimated_completion` 继续用块口径的瞬时值——即与引入 M6 修正之前一致。
	// 取 1.0 表示"假定一个块就是一个 Token"（本机 Mock 在 short 档近似成立，
	// 但在 xlong 档会低估约 10 倍的块数）。
	FallbackTokensPerChunk float64 `yaml:"fallback_tokens_per_chunk"`
}

// RoutingWeights 对应成本函数 Cost(i) 的各项权重。
//
// TPOT / DecodeQueue / DecodeTokens / LongRequest 是 decode 负载感知新增的
// 四项，**默认全为 0（关闭）**：这样"未配置 decode 感知"的运行行为与新增
// 之前逐位一致（M7 有回归测试守着这条）。要启用 TPOT 感知路由，必须显式
// 在配置里给非 0 值——默认关闭而不是默认开启，是为了让"是否启用"这件事
// 在配置里可见，而不是藏在代码默认值里。
type RoutingWeights struct {
	GPU             float64 `yaml:"gpu"`
	Concurrency     float64 `yaml:"concurrency"`
	EWMATTFT        float64 `yaml:"ewma_ttft"`
	Queue           float64 `yaml:"queue"`
	ContextMismatch float64 `yaml:"context_mismatch"`
	PrefixAffinity  float64 `yaml:"prefix_affinity"`

	// TPOT 是 decode 阶段「每输出 Token 耗时」（EWMA TPOT）的权重。
	TPOT float64 `yaml:"tpot"`
	// DecodeQueue 是「等待 decode 调度的请求数」的权重。
	DecodeQueue float64 `yaml:"decode_queue"`
	// DecodeTokens 是「当前正在生成的 Token 总数」的权重。
	DecodeTokens float64 `yaml:"decode_tokens"`
	// LongRequest 是「长输出请求占比」的权重。
	LongRequest float64 `yaml:"long_request"`
}

// BreakerConf 是熔断器阈值。
type BreakerConf struct {
	FailureThreshold int `yaml:"failure_threshold"`
	SuccessThreshold int `yaml:"success_threshold"`
	CooldownMS       int `yaml:"cooldown_ms"`
}

// CollectorConf 是健康探测与指标采集周期。
type CollectorConf struct {
	HealthIntervalMS  int `yaml:"health_interval_ms"`
	MetricsIntervalMS int `yaml:"metrics_interval_ms"`
	// LongOutputTokens 是「长输出请求」的判定阈值（输出 Token 数）。
	//
	// 它定义的是**信号口径**而不是实现细节：同一个阈值同时决定
	// M11 在请求路径上如何判定一个请求算不算长请求、以及 M4 如何维护
	// 「长请求占比」这个 EWMA。阈值改动会改变该信号的含义，
	// 因此必须显式配置并记录在实验条件里。
	//
	// 0 表示未配置，由 M4 的默认值（256）接管。
	LongOutputTokens int `yaml:"long_output_tokens"`

	// MetricsLabelFilters 覆盖 /metrics 解析时的标签过滤口径，
	// 条目形如 `model_name=mock`；特殊条目 `*` 表示不加任何标签过滤。
	//
	// **为空（默认）时行为与改动前完全一致**：已知实例的 backend_model 时
	// 按 `model_name = backend_model` 精确过滤。非空时完全按这些条目过滤。
	//
	// 为什么需要它（实测缺陷）：把"标签必须与 backend_model 完全相等"
	// 写死在代码里，会让标签值对不上的后端——本地 Mock 暴露的是
	// `model_name="mock"`，而配置里写的是 `qwen2.5-14b-instruct`——
	// **每一条样本都被静默筛掉**：日志里 metrics_scrape_failed 每轮刷屏、
	// /metrics 上一个实例 gauge 都没有，而配置里没有任何地方能纠正它。
	//
	// 它只影响采集侧的样本筛选，不改变任何既有指标名或标签名（M2 不受影响）。
	MetricsLabelFilters []string `yaml:"metrics_label_filters,omitempty"`
}

// ServerConfig 是接入层的监听与超时配置。
type ServerConfig struct {
	UnencryptedHTTP2          bool   `yaml:"unencrypted_http2"`
	HTTP2MaxConcurrentStreams int    `yaml:"http2_max_concurrent_streams"`
	Listen                    string `yaml:"listen"`
	ReadHeaderTimeoutMS       int    `yaml:"read_header_timeout_ms"`

	// MaxRequestBodyBytes 是接入层允许的最大请求体字节数（消费模块 M11）。
	//
	// 语义与其余可选键一致：0 = 未配置，由 M11 回落默认 8 MiB；
	// 负数是非法值，Validate 直接报错——把负数当"未配置"会掩盖配置错误。
	MaxRequestBodyBytes int `yaml:"max_request_body_bytes"`
}

// AuthConfig 控制 API Key 校验行为。
type AuthConfig struct {
	APIKeys        []string `yaml:"api_keys"`
	AllowAnonymous bool     `yaml:"allow_anonymous"`

	// AdminAPIKeys 是管理接口（/admin/*）专用的密钥集合。
	//
	// 为什么必须与业务密钥分开：/admin/models 能摘除模型、/admin/reload 能改
	// 后端地址。若它们与业务密钥共用同一份白名单，那么**任何一个能调推理接口的
	// 业务方都能改路由拓扑**——这是权限提升，不是便利性问题。
	//
	// 未配置时的行为由 AllowAdminWithAPIKey 决定，见下。
	AdminAPIKeys []string `yaml:"admin_api_keys"`

	// AllowAdminWithAPIKey 允许在日常演示中用业务密钥调用管理接口。
	//
	// 默认 false（安全优先）：未配置 admin_api_keys 时，管理接口直接返回 403
	// 并说明原因，而不是悄悄放行业务密钥。
	// 演示环境若确实想省事，显式打开它即可——**显式**是这里的关键：
	// 一个默认放行的权限开关，在评审或生产里没有人会记得它开着。
	AllowAdminWithAPIKey bool `yaml:"allow_admin_with_api_key"`

	// KeyTenants 把 API Key 映射到租户标识。
	//
	// 为什么需要显式映射：租户是缓存键的第一个维度，也是限流的计价单位。
	// 若租户标识可以由调用方自行声明（例如任取一个 X-Tenant-Id），
	// 那么任何持有合法密钥的调用方都能读写**别人的缓存命名空间**、
	// 并消耗别人的配额——这属于越权，不是配置灵活性问题。
	//
	// 未在此表中的密钥退回到"key:<密钥哈希>"这一稳定标识：
	// 仍然是不可伪造的（由密钥派生），只是不与业务租户名对齐。
	KeyTenants map[string]string `yaml:"key_tenants"`

	// TrustedProxies 是可信反向代理的地址（IP 或 CIDR）。
	//
	// 只有当请求来自这些地址时，才接受调用方自带的 X-Tenant-Id 头。
	// 语义是"代理已经完成了鉴权与租户判定，并把结论放在头里"。
	// 直接暴露给客户端的部署**不应**配置它——否则该头就变成了可伪造的输入。
	TrustedProxies []string `yaml:"trusted_proxies"`
}

// KeyTenantMap 返回密钥到租户的映射副本。
func (c *Config) KeyTenantMap() map[string]string {
	out := make(map[string]string, len(c.Auth.KeyTenants))
	for k, v := range c.Auth.KeyTenants {
		if k != "" && v != "" {
			out[k] = v
		}
	}
	return out
}

// AdminKeySet 返回管理密钥集合。
func (c *Config) AdminKeySet() map[string]struct{} {
	set := make(map[string]struct{}, len(c.Auth.AdminAPIKeys))
	for _, k := range c.Auth.AdminAPIKeys {
		if k != "" {
			set[k] = struct{}{}
		}
	}
	return set
}

// ModelConfig 描述一个对外模型名及其全部后端实例。
type ModelConfig struct {
	Name         string `yaml:"name"`
	BackendModel string `yaml:"backend_model"`
	// CacheRevision 是缓存一致性的权威版本来源。模型权重、检索语料、
	// 系统提示词或会改变输出的服务端策略变更时必须递增/替换该值；网关
	// 会据此切换命名空间并向其它副本传播 L1 失效。为空时兼容性回落到
	// backend_model，但生产配置应显式填写，避免把部署名误当版本号。
	CacheRevision string           `yaml:"cache_revision"`
	MaxContext    int              `yaml:"max_context"`
	Endpoints     []EndpointConfig `yaml:"endpoints"`
}

// EndpointConfig 描述一个后端推理实例。
type EndpointConfig struct {
	ID     string `yaml:"id"`
	URL    string `yaml:"url"`
	Weight int    `yaml:"weight"`

	// MetricsAdapter 指定该实例的指标解析方式：
	// "auto"（空值时的默认）| "vllm" | "llamacpp" | "nvml-sidecar"。
	//
	// 为什么需要显式配置而不是全靠自动识别：
	// 自动识别依赖指标文本里的前缀（vllm: / llamacpp:），一旦后端换了引擎
	// 或者 /metrics 被代理到别处，识别会静默失败、所有信号变成"未知"。
	// 显式配置让这类偏差在启动时就暴露，而不是等到调度变差才被发现。
	MetricsAdapter string `yaml:"metrics_adapter,omitempty"`

	// MetricsSidecarURL 是该实例所在机器上 NVML sidecar 的指标地址。
	//
	// 只有 llama.cpp 这类**不暴露 GPU 利用率**的引擎才需要它；
	// 缺省时 GPU 字段保持"未知"，绝不用 0 冒充（0 会被调度器读成"完全空闲"）。
	MetricsSidecarURL string `yaml:"metrics_sidecar_url,omitempty"`

	// MaxContext 是该实例实际可用的上下文长度；0 表示沿用模型级配置。
	//
	// 为什么必须能按实例指定：容量是**实例属性**而不是模型属性。
	// 同一个模型可以有一台 `-c 4096` 的小卡和一台 `-c 32768` 的大卡，
	// 两者能接的请求完全不同。若强制所有实例共用一个 MaxContext，
	// 调度器的"最佳适配"就失去了可比较的对象——
	// waste/risk 两项对所有候选都是同一个常数，等于没做适配。
	// 更糟的是硬过滤会用一个错误的容量去判断，把小实例放行到装不下的请求。
	MaxContext int `yaml:"max_context,omitempty"`
}

// LoggingConfig 控制日志级别与访问日志。
type LoggingConfig struct {
	Level     string `yaml:"level"`
	AccessLog bool   `yaml:"access_log"`
}

// CacheConfig 是多级缓存配置。
type CacheConfig struct {
	Enabled      bool               `yaml:"enabled"`
	ReadOnly     bool               `yaml:"read_only"`
	Singleflight SingleflightConfig `yaml:"singleflight"`
	L1           L1Config           `yaml:"l1"`
	L2           L2Config           `yaml:"l2"`
	// L3 是 ECHO-32 长上下文语义缓存的配置。nil 表示本轮不装配 L3；
	// 即使填了完整块，Enabled=false 也只冻结参数，不允许产生影子记录或命中。
	L3 *SemanticCacheConfig `yaml:"l3"`
	// Policy 是可缓存性门控覆盖项。留空则使用代码中的保守默认值
	// （temperature>0 与带工具调用的请求不缓存）。
	Policy *CachePolicyConfig `yaml:"policy"`
	// MissConversion 从独立历史语料预热可安全缓存的重复意图。缺省关闭。
	MissConversion *MissConversionConfig `yaml:"miss_conversion"`
}

// SingleflightConfig freezes delivery mode and bounded live-fanout resources.
type SingleflightConfig struct {
	DeliveryMode             string `yaml:"delivery_mode"`
	MaxJournalBytes          int    `yaml:"max_journal_bytes"`
	MaxSubscribers           int    `yaml:"max_subscribers"`
	MaxSubscriberQueueBytes  int    `yaml:"max_subscriber_queue_bytes"`
	MaxTotalQueueBytes       int    `yaml:"max_total_queue_bytes"`
	MaxActiveFlights         int    `yaml:"max_active_flights"`
	SubscriberWriteTimeoutMS int    `yaml:"subscriber_write_timeout_ms"`
}

// SingleflightSettings returns explicit defaults for the optional live fanout.
func (c *CacheConfig) SingleflightSettings() SingleflightConfig {
	if c == nil {
		return SingleflightConfig{DeliveryMode: "complete_replay"}
	}
	s := c.Singleflight
	if s.DeliveryMode == "" {
		s.DeliveryMode = "complete_replay"
	}
	if s.MaxJournalBytes == 0 {
		s.MaxJournalBytes = 1 << 20
	}
	if s.MaxSubscribers == 0 {
		s.MaxSubscribers = 64
	}
	if s.MaxSubscriberQueueBytes == 0 {
		s.MaxSubscriberQueueBytes = 64 << 10
	}
	if s.MaxTotalQueueBytes == 0 {
		s.MaxTotalQueueBytes = 64 << 20
	}
	if s.MaxActiveFlights == 0 {
		s.MaxActiveFlights = 64
	}
	if s.SubscriberWriteTimeoutMS == 0 {
		s.SubscriberWriteTimeoutMS = 5000
	}
	return s
}

// CachePolicyConfig 是可缓存性门控的可调项。
type CachePolicyConfig struct {
	// AllowNonZeroTemperature 允许缓存 temperature>0 的请求。
	// 默认 false：temperature>0 意味着调用方期望随机性，
	// 返回缓存结果是语义错误，不只是性能取舍。
	AllowNonZeroTemperature bool `yaml:"allow_non_zero_temperature"`
	// TemperatureThreshold 是允许缓存的最大 temperature（含）。
	TemperatureThreshold float64 `yaml:"temperature_threshold"`
	// DenyTools 禁止缓存带工具调用的请求。
	DenyTools bool `yaml:"deny_tools"`
	// DenyStream 禁止缓存流式请求。
	DenyStream bool `yaml:"deny_stream"`
	// SensitiveBypassOnly 让命中敏感规则的请求"只读不写"，
	// 而不是完全拒绝缓存。
	SensitiveBypassOnly bool `yaml:"sensitive_bypass_only"`
	// MaxCacheableTokens 是允许缓存的上下文长度上限，0 表示不限制。
	MaxCacheableTokens int `yaml:"max_cacheable_tokens"`
}

// L1Config 是进程内热缓存配置。
type L1Config struct {
	MaxEntries int                `yaml:"max_entries"`
	TTLSeconds int                `yaml:"ttl_seconds"`
	Admission  *L1AdmissionConfig `yaml:"admission"`
}

// L1AdmissionConfig controls conditional L2 → L1 promotion. A nil block
// leaves the cache module's conservative defaults intact. Enabled is a pointer
// so a missing value and an explicit false (baseline write-through mode) are
// distinguishable.
type L1AdmissionConfig struct {
	Enabled      *bool `yaml:"enabled"`
	MinFrequency int   `yaml:"min_frequency"`
	Counters     int   `yaml:"counters"`
	ResetAfter   int   `yaml:"reset_after"`
}

// L2Config 是分布式缓存配置。
type L2Config struct {
	Driver     string `yaml:"driver"`
	TTLSeconds int    `yaml:"ttl_seconds"`
	RedisAddr  string `yaml:"redis_addr"`
	// RedisPassword 是 Redis 认证密码。生产实例通常开启 requirepass，
	// 因此必须有这个字段；建议通过环境变量注入而不是写在文件里。
	RedisPassword string `yaml:"redis_password"`
	// RedisDB 是 Redis 逻辑库编号，默认 0。
	//
	// 用它做隔离不如用 key_prefix 稳妥：SELECT 是连接级的，
	// 连接池复用连接时容易混淆。保留该字段主要是为了兼容既有部署。
	RedisDB int `yaml:"redis_db"`
	// RedisPoolSize 是 Redis 连接池的最大连接数。
	//
	// 0 = 未配置，由 M8 的兜底默认值 64 接管（与网关自身并发量匹配即可，
	// 开太大只是浪费 Redis 的 fd）。负数是非法值，加载即失败。
	RedisPoolSize int `yaml:"redis_pool_size"`
	// RedisMinIdleConns 是连接池保有的最小空闲连接数。
	//
	// 0 = 未配置，由 M8 的兜底默认值 2 接管。负数是非法值，加载即失败。
	RedisMinIdleConns int `yaml:"redis_min_idle_conns"`
	// RedisDialTimeoutMS 是建立 Redis 连接的超时（毫秒）。
	//
	// 0 = 未配置，由 M8 的兜底默认值 2000 接管。负数是非法值，加载即失败。
	RedisDialTimeoutMS int `yaml:"redis_dial_timeout_ms"`
	// RedisReadTimeoutMS 是单次 Redis 读的超时（毫秒）；写超时与之同值。
	//
	// 0 = 未配置，由 M8 的兜底默认值 500 接管。负数是非法值，加载即失败。
	RedisReadTimeoutMS int `yaml:"redis_read_timeout_ms"`
	// LockTTLSeconds 是跨副本领导者锁的租约时长（秒），默认 60。
	//
	// 含义：持有者崩溃后，该键最多被阻塞这么久就能被其他副本接手。
	// 太小会让慢推理被误判为崩溃（两个副本同时算，白费算力）；
	// 太大则崩溃后的恢复变慢。
	LockTTLSeconds int `yaml:"lock_ttl_seconds"`
}

// SemanticCacheConfig 是 ECHO-32 语义缓存的跨模块配置契约。
//
// 它只描述参数，不选择或初始化任何外部服务。M8 消费它实现检索与缓存，
// M12 负责装配；M0 不进行网络访问。enabled 缺省为 false，避免未完成的
// 语义检索在升级配置后意外进入请求路径。
type SemanticCacheConfig struct {
	Enabled     bool                      `yaml:"enabled"`
	Eviction    SemanticEvictionConfig    `yaml:"eviction"`
	QueryMemo   SemanticQueryMemoConfig   `yaml:"query_memo"`
	AnswerGuard SemanticAnswerGuardConfig `yaml:"answer_guard"`
	// ReuseShadow defaults to observation; explicit enforce selects reviewed reuse.
	ReuseShadow SemanticReuseShadowConfig `yaml:"reuse_shadow"`
	// MaxResponseBytes bounds one HTTP response from embedding, reranking or vectors.
	// Zero uses the M8 default; it never permits an unbounded dependency response.
	MaxResponseBytes int64 `yaml:"max_response_bytes"`
	// Mode 只能是 shadow 或 enforce。shadow 只记录候选与评估，不返回语义缓存答案。
	Mode string `yaml:"mode"`
	// KnowledgeRevision 是检索语料、系统提示词或知识快照的版本边界；启用时必填。
	KnowledgeRevision string `yaml:"knowledge_revision"`

	// SuppressAmbiguousWriteback 仅阻止本请求最终 enforce low_margin MISS 的新语义记录/Profile 入队；缺省 false。
	SuppressAmbiguousWriteback bool `yaml:"suppress_ambiguous_writeback"`
	// CoalesceProfiles only merges identical queued profile work; default false.
	CoalesceProfiles bool `yaml:"coalesce_profiles"`
	// CanonicalRerankOrder canonicalizes actual reranker inputs before memoization; default false.
	CanonicalRerankOrder bool `yaml:"canonical_rerank_order"`

	// OverlapUpstream 允许 M11 将完整回放 leader 的流式语义判断与唯一上游请求并行；缺省 false。
	OverlapUpstream bool `yaml:"overlap_upstream"`
	// ExecutionCore selects M11 request orchestration. Empty/legacy preserves
	// existing overlap_upstream behavior; modular owns its parallel execution;
	// staged waits for full lookup only when Stage1 finds compatible candidates.
	ExecutionCore string `yaml:"execution_core"`

	// GracefulProfileSearchRefresh 让正常 Profile 写回刷新等待旧查询结束后再重试；缺省 false 保持原取消行为。
	GracefulProfileSearchRefresh bool `yaml:"graceful_profile_search_refresh"`

	// GracefulIndexSearchRefresh 让成功的索引快照刷新等待旧查询结束；缺省 false 保持原取消行为。
	GracefulIndexSearchRefresh bool `yaml:"graceful_index_search_refresh"`

	// DisableVectorSnapshotWarm 仅跳过可选整库向量预测快照预热；默认 false。
	// 不影响元数据刷新、实际向量查询、TTL 或缓存质量门。
	DisableVectorSnapshotWarm bool `yaml:"disable_vector_snapshot_warm"`

	ContextWindowTokens int `yaml:"context_window_tokens"`
	ChunkTokens         int `yaml:"chunk_tokens"`
	ChunkOverlapTokens  int `yaml:"chunk_overlap_tokens"`
	DenseCandidates     int `yaml:"dense_candidates"`
	SparseCandidates    int `yaml:"sparse_candidates"`
	FusedCandidates     int `yaml:"fused_candidates"`
	RerankCandidates    int `yaml:"rerank_candidates"`
	QueryBudgetMS       int `yaml:"query_budget_ms"`
	// CompleteLookup waits for the complete semantic decision before origin.
	// It disables foreground query/sync performance deadlines, not caller
	// cancellation, bounded admission, dependency timeouts or background budgets.
	CompleteLookup      bool `yaml:"complete_lookup"`
	// CompleteLookupMaxWorkflows bounds all admitted complete lookups, including
	// shared waiters. Zero uses M8's documented default of 64; model slots do not change.
	CompleteLookupMaxWorkflows CompleteWorkflowLimit `yaml:"complete_lookup_max_workflows"`
	// SyncBudgetMS 是整条同步查询的可选总预算（毫秒），覆盖等槽、stage1、embedding、
	// 向量检索和 rerank。0 = 不启用，继续只使用 query_budget_ms。它是实验候选，不是最优值。
	SyncBudgetMS         int                       `yaml:"sync_budget_ms"`
	ProfileQueueCapacity int                       `yaml:"profile_queue_capacity"`
	MaxEntries           int                       `yaml:"max_entries"`
	TTLSeconds           int                       `yaml:"ttl_seconds"`
	ShadowSampleRatio    float64                   `yaml:"shadow_sample_ratio"`
	Score                SemanticScoreConfig       `yaml:"score"`
	Embedding            SemanticEmbeddingConfig   `yaml:"embedding"`
	VectorStore          SemanticVectorStoreConfig `yaml:"vector_store"`
	Reranker             SemanticRerankerConfig    `yaml:"reranker"`
	// Stage1 是 L3 第一阶段（纯本地候选规划，零网络）的参数。整段缺失时
	// M8 的 Stage1Options 默认值接管；本段任何一个键都不改变判定口径，
	// 只改变「先付网络还是先做本地判定」。
	Stage1 SemanticStage1Config `yaml:"stage1"`
	// MaxConcurrentQueries 是 L3 查询（第二阶段）的并发上限。0 表示未配置，
	// 由 M8 的 DefaultSemanticTuning() 接管（16）。
	//
	// 为什么必须有它：L3 的 embedding / 重排是**外部服务**。没有并发上限时，
	// 一次压测会把重排服务打爆，反过来把每一条未命中请求（包括不做 L3 的那些）
	// 一起拖长——缓存查询从"省时间"变成"加时间"。
	MaxConcurrentQueries int `yaml:"max_concurrent_queries"`
	// AcquireTimeoutMS 是「等一个 L3 查询并发槽位」的上限（毫秒）。
	// 0 表示未配置，由 M8 默认值接管（2ms）。拿不到槽位立即回源，**不排队**。
	AcquireTimeoutMS int `yaml:"acquire_timeout_ms"`
	// MinStage2BudgetMS 是进入第二阶段前要求的**客户端剩余 deadline**（毫秒）。
	//
	// ⚠️ **它是本段唯一用指针表达的准入键，而 0 在这里是合法且有明确语义的
	// 运行取值**：M8 的 `normalizeSemanticTuning` **特意用 `< 0` 而不是
	// `<= 0`** 收敛它（其余准入键一律 `<= 0`），`admitStage2` 也正用
	// `> 0` 判断 ⇒ **0 = 不做预算门（闸门关闭）**是设计意图。
	//
	// 用普通 int 会把这个合法运行点变成**无法从 YAML 表达**：
	//
	//	不写           → 0 → M12 补 M8 默认值 → 生效 20ms（有门）
	//	显式写 0       → 0 → 同一个值          → 生效 20ms（有门）← 想关关不掉
	//
	// 因此这里必须有"是否配置"这一位。**不要**把它改回 int，也不要因此把
	// 其余 12 个准入键也改成指针：那 12 个的 0 在各自语义里就是"未配置"，
	// 改动它们会改掉既有语义（见 docs/interfaces/config.md 的 13 键表）。
	//
	//	nil  = 未配置 → M12 写 M8 的默认值（`DefaultSemanticTuning()`，20ms）
	//	&0   = 显式关闭预算门
	//	&n>0 = 显式门槛
	MinStage2BudgetMS *int `yaml:"min_stage2_budget_ms"`
	// FPSampleCapacity 是 false positive 脱敏样本环的容量（只存哈希与分数）。
	// 0 表示未配置，由 M8 默认值接管（64）。
	FPSampleCapacity int `yaml:"fp_sample_capacity"`
	// Breaker 是 L3 三个外部依赖（embedding / 向量库 / 重排）的熔断参数。
	// 它守的是 M8 自己的依赖，**不是** M4 的实例熔断。
	Breaker SemanticBreakerConfig `yaml:"breaker"`
}

// SemanticStage1Config 是 L3 第一阶段（本地候选规划）的配置契约。
//
// 第一阶段只做本地判定：围栏分桶 → 槽位取交集 → 关键词倒排 → 既有的槽位硬门。
// 它与第二阶段的区别不是"更宽松"，而是**更便宜**：判定的规则一字未改，只是把
// 「已经注定被拒的候选」在联网之前丢掉。
//
// 零值语义统一为「未配置」：本段任何数值键为 0 时由 M8 的 DefaultStage1Options()
// 接管；负数是非法值，加载即失败（允许负数只会把"配错了"变成"静默按默认跑"）。
type SemanticStage1Config struct {
	// Enabled 是指针语义（与 cache.l1_admission.enabled 同一约定）：
	// 缺失（nil）= 采用 M8 的默认策略（开启）；显式 false = 关闭第一阶段，
	// 退化成改造前的单阶段行为，用于 A/B 消融对照。
	//
	// 用普通 bool 会让"配置里没写"与"显式关闭消融基线"都变成 false，
	// 第一阶段静默失效——而这两者的正确行为恰好相反。
	Enabled *bool `yaml:"enabled"`
	// LocalBudgetUS 是本地计算预算（微秒）。0 → M8 默认 2000（2ms）。
	// 超预算即升级到第二阶段，**绝不让本地阶段变成新的瓶颈**。
	LocalBudgetUS int `yaml:"local_budget_us"`
	// IndexRefreshMS 是本地索引的新鲜度窗口（毫秒），同时是多副本写入可见性的
	// 上界。0 → M8 默认 30000。超过它未刷新即不再允许"确定无候选"的判定。
	// 显式配置时必须小于 ttl_seconds 折算出的毫秒数。
	IndexRefreshMS int `yaml:"index_refresh_ms"`
	// IndexMaxEntries 是本地索引的条目上限。0 → 沿用 max_entries。
	IndexMaxEntries int `yaml:"index_max_entries"`
	// PostingFanout 是关键词候选集的上限。0 → M8 默认 64。
	// 超过它说明索引粒度不足（本地剪枝会退化成另一份近似检索），升级到第二阶段。
	PostingFanout int `yaml:"posting_fanout"`
	// RepeatMissTTLMS 是"同一围栏 + 同一问题刚判过不命中"的负缓存时长（毫秒）。
	//
	// **0 是有意义的取值：默认关闭。** 它天然是漏召回的来源（期间新写入的条目
	// 本可命中），只有在 A/B 逐条蕴含验收通过后才允许打开。
	RepeatMissTTLMS int `yaml:"repeat_miss_ttl_ms"`
	// RepeatMissCapacity 是负缓存容量。0 → M8 默认 4096。
	// 只在 repeat_miss_ttl_ms > 0 时才会被用到。
	RepeatMissCapacity int `yaml:"repeat_miss_capacity"`
}

// SemanticBreakerConfig 是 L3 依赖（embedding / 向量库 / 重排）的熔断参数。
//
// 为什么 L3 需要自己的熔断：L3 是 failure-open 的，依赖挂掉**不影响正确性**，
// 但每一条未命中请求都会去付满一次 timeout。「不影响正确性」不等于
// 「不影响性能」——故障期必须能快速止损，并留下可见的跳过计数。
type SemanticBreakerConfig struct {
	// FailureThreshold 是连续失败多少次打开熔断。0 → M8 默认 5。
	FailureThreshold int `yaml:"failure_threshold"`
	// OpenMS 是熔断打开时长（毫秒）。0 → M8 默认 3000。到期后放一条探测（半开）。
	OpenMS int `yaml:"open_ms"`
}

// SemanticScoreConfig 是证据约束判定的四项分数与安全阈值。
// 四个权重在启用 L3 时必须全部非负且和为 1。
type SemanticScoreConfig struct {
	Question  float64 `yaml:"question"`
	Evidence  float64 `yaml:"evidence"`
	Session   float64 `yaml:"session"`
	Slots     float64 `yaml:"slots"`
	Threshold float64 `yaml:"threshold"`
	Margin    float64 `yaml:"margin"`
}

// SemanticEmbeddingConfig 描述查询和异步 Context Profile 使用的向量服务。
// API key 必须由环境变量展开，不能直接写入仓库配置。
type SemanticEmbeddingConfig struct {
	Endpoint  string `yaml:"endpoint"`
	Model     string `yaml:"model"`
	APIKey    string `yaml:"api_key"`
	TimeoutMS int    `yaml:"timeout_ms"`
}

// SemanticVectorStoreConfig 描述语义索引。driver=memory 仅允许 shadow 开发与单元测试；
// enforce 必须使用 qdrant，以保证重启后索引与版本边界可追溯。
type SemanticVectorStoreConfig struct {
	ScrollPageSize int    `yaml:"scroll_page_size"`
	Driver         string `yaml:"driver"`
	Address        string `yaml:"address"`
	Collection     string `yaml:"collection"`
	APIKey         string `yaml:"api_key"`
	// Zero preserves the shared dependency gate; positive isolates dense reads.
	SearchConcurrency int `yaml:"search_concurrency"`
	// HNSWEF 为 Qdrant 每次检索的搜索宽度；0 保留原生默认值。
	HNSWEF int `yaml:"hnsw_ef"`
}

// SemanticRerankerConfig 描述 Top-N 候选的交叉重排服务。
type SemanticRerankerConfig struct {
	Endpoint  string `yaml:"endpoint"`
	Model     string `yaml:"model"`
	APIKey    string `yaml:"api_key"`
	TimeoutMS int    `yaml:"timeout_ms"`
}

// Load 读取配置文件，展开环境变量占位符，并完成校验。
func Load(path string) (*Config, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("配置文件路径必须是绝对路径")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	expanded, err := expandEnv(string(raw))
	if err != nil {
		return nil, err
	}

	var cfg Config
	dec := yaml.NewDecoder(strings.NewReader(expanded))
	dec.KnownFields(true) // 拼错的配置项必须报错，而不是被静默忽略
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("配置文件必须只包含一个 YAML 文档")
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// expandEnv 展开 ${VAR} 与 ${VAR:-default}。
// 未设置且无默认值的占位符会返回错误，避免把字面量 "${X}" 当成密钥使用。
func expandEnv(s string) (string, error) {
	var missing []string
	out := envRefPattern.ReplaceAllStringFunc(s, func(m string) string {
		groups := envRefPattern.FindStringSubmatch(m)
		name := groups[1]
		if v, ok := os.LookupEnv(name); ok {
			return v
		}
		// `:-` 后可以合法地为空（例如功能默认关闭时的可选凭据）。
		// 不能只判断 groups[2] 是否非空，否则 `${OPTIONAL:-}` 会被误报为
		// 缺失环境变量，无法表达“缺失时安全地使用空字符串”。
		if strings.Contains(m, ":-") {
			return groups[2]
		}
		missing = append(missing, name)
		return ""
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("配置引用了未设置的环境变量: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// Validate 校验配置的完整性。
func (c *Config) Validate() error {
	var errs []error
	if c.Upstream.MaxIdleConns < 0 {
		errs = append(errs, errors.New("upstream.max_idle_conns 不能为负数"))
	}
	if c.Upstream.MaxIdleConnsPerHost < 0 {
		errs = append(errs, errors.New("upstream.max_idle_conns_per_host 不能为负数"))
	}
	if c.Upstream.MaxConnsPerHost < 0 {
		errs = append(errs, errors.New("upstream.max_conns_per_host 不能为负数"))
	}
	if c.Upstream.MaxConcurrentDials < 0 {
		errs = append(errs, errors.New("upstream.max_concurrent_dials 不能为负数"))
	}

	if strings.TrimSpace(c.Server.Listen) == "" {
		errs = append(errs, errors.New("server.listen 不能为空"))
	}
	if c.Server.HTTP2MaxConcurrentStreams < 0 {
		errs = append(errs, errors.New("server.http2_max_concurrent_streams 不能为负数"))
	}
	if c.Server.MaxRequestBodyBytes < 0 {
		errs = append(errs, errors.New("server.max_request_body_bytes 不能为负数（0 = 未配置，由 M11 回落 8 MiB）"))
	}
	if len(c.Models) == 0 {
		errs = append(errs, errors.New("至少需要配置一个模型（models）"))
	}
	if !c.Auth.AllowAnonymous && len(c.Auth.APIKeys) == 0 {
		errs = append(errs, errors.New("auth.api_keys 为空时必须显式设置 auth.allow_anonymous 才能启动"))
	}

	if models, err := NormalizeModels(c.Models); err != nil {
		errs = append(errs, err)
	} else {
		c.Models = models
	}

	switch c.Logging.Level {
	case "", "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("logging.level 取值非法: %q", c.Logging.Level))
	}

	switch c.Cache.L2.Driver {
	case "", "memory", "redis":
	default:
		errs = append(errs, fmt.Errorf("cache.l2.driver 取值非法: %q（可选 memory / redis）", c.Cache.L2.Driver))
	}
	if s := c.Cache.Singleflight; true {
		if s.DeliveryMode != "" && s.DeliveryMode != "complete_replay" && s.DeliveryMode != "live_fanout" {
			errs = append(errs, fmt.Errorf("cache.singleflight.delivery_mode 取值非法: %q（可选 complete_replay / live_fanout）", s.DeliveryMode))
		}
		for _, item := range []struct {
			name  string
			value int
		}{
			{"cache.singleflight.max_journal_bytes", s.MaxJournalBytes},
			{"cache.singleflight.max_subscribers", s.MaxSubscribers},
			{"cache.singleflight.max_subscriber_queue_bytes", s.MaxSubscriberQueueBytes},
			{"cache.singleflight.max_total_queue_bytes", s.MaxTotalQueueBytes},
			{"cache.singleflight.max_active_flights", s.MaxActiveFlights},
			{"cache.singleflight.subscriber_write_timeout_ms", s.SubscriberWriteTimeoutMS},
		} {
			if item.value < 0 {
				errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
			}
		}
	}
	if c.Cache.L2.Driver == "redis" && strings.TrimSpace(c.Cache.L2.RedisAddr) == "" {
		errs = append(errs, errors.New("cache.l2.driver=redis 时必须配置 cache.l2.redis_addr"))
	}
	// L2 的 Redis 连接池与超时：0 = 未配置（由 M8 的兜底默认值接管），
	// 负数是非法值——允许负数只会把「配错了」变成「静默按默认值跑」。
	for _, item := range []struct {
		name  string
		value int
	}{
		{"cache.l2.redis_pool_size", c.Cache.L2.RedisPoolSize},
		{"cache.l2.redis_min_idle_conns", c.Cache.L2.RedisMinIdleConns},
		{"cache.l2.redis_dial_timeout_ms", c.Cache.L2.RedisDialTimeoutMS},
		{"cache.l2.redis_read_timeout_ms", c.Cache.L2.RedisReadTimeoutMS},
	} {
		if item.value < 0 {
			errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
		}
	}
	if a := c.Cache.L1.Admission; a != nil {
		if a.MinFrequency < 0 {
			errs = append(errs, errors.New("cache.l1.admission.min_frequency 不能为负数"))
		}
		if a.Counters < 0 {
			errs = append(errs, errors.New("cache.l1.admission.counters 不能为负数"))
		}
		if a.ResetAfter < 0 {
			errs = append(errs, errors.New("cache.l1.admission.reset_after 不能为负数"))
		}
	}
	if l3 := c.Cache.L3; l3 != nil {
		if l3.AnswerGuard.Enabled && !c.Cache.Enabled {
			errs = append(errs, errors.New("cache.l3.answer_guard requires cache.enabled=true"))
		}
		if err := l3.validateAnswerGuard(); err != nil {
			errs = append(errs, err)
		}
		if l3.AnswerGuard.Enabled && c.Cache.SingleflightSettings().DeliveryMode != "complete_replay" {
			errs = append(errs, errors.New("cache.l3.answer_guard requires complete_replay singleflight"))
		}
		if err := l3.validateLifecycle(); err != nil {
			errs = append(errs, err)
		}
		if c.Cache.ReadOnly && l3.Eviction.Enabled {
			errs = append(errs, errors.New("cache.l3.eviction cannot maintain a read-only cache"))
		}
		if err := l3.validateReuseShadow(); err != nil {
			errs = append(errs, err)
		}
		if l3.MaxResponseBytes < 0 || l3.MaxResponseBytes == math.MaxInt64 {
			errs = append(errs, errors.New("cache.l3.max_response_bytes 必须非负且小于 MaxInt64（0 使用默认上限）"))
		}
		switch l3.ExecutionCore {
		case "", "legacy", "modular", "staged":
		default:
			errs = append(errs, fmt.Errorf("cache.l3.execution_core 取值非法: %q（可选 legacy / modular / staged）", l3.ExecutionCore))
		}
		switch l3.Mode {
		case "", "shadow", "enforce":
		default:
			errs = append(errs, fmt.Errorf("cache.l3.mode 取值非法: %q（可选 shadow / enforce）", l3.Mode))
		}
		if l3.Enabled && !c.Cache.Enabled {
			errs = append(errs, errors.New("cache.l3.enabled=true 时必须同时启用 cache.enabled"))
		}
		for _, item := range []struct {
			name string
			val  int
		}{
			{"cache.l3.context_window_tokens", l3.ContextWindowTokens},
			{"cache.l3.chunk_tokens", l3.ChunkTokens},
			{"cache.l3.chunk_overlap_tokens", l3.ChunkOverlapTokens},
			{"cache.l3.dense_candidates", l3.DenseCandidates},
			{"cache.l3.sparse_candidates", l3.SparseCandidates},
			{"cache.l3.fused_candidates", l3.FusedCandidates},
			{"cache.l3.rerank_candidates", l3.RerankCandidates},
			{"cache.l3.query_budget_ms", l3.QueryBudgetMS},
			{"cache.l3.sync_budget_ms", l3.SyncBudgetMS},
			{"cache.l3.profile_queue_capacity", l3.ProfileQueueCapacity},
			{"cache.l3.max_entries", l3.MaxEntries},
			{"cache.l3.ttl_seconds", l3.TTLSeconds},
			{"cache.l3.embedding.timeout_ms", l3.Embedding.TimeoutMS},
			{"cache.l3.reranker.timeout_ms", l3.Reranker.TimeoutMS},
			{"cache.l3.stage1.local_budget_us", l3.Stage1.LocalBudgetUS},
			{"cache.l3.stage1.index_refresh_ms", l3.Stage1.IndexRefreshMS},
			{"cache.l3.stage1.index_max_entries", l3.Stage1.IndexMaxEntries},
			{"cache.l3.stage1.posting_fanout", l3.Stage1.PostingFanout},
			{"cache.l3.stage1.repeat_miss_ttl_ms", l3.Stage1.RepeatMissTTLMS},
			{"cache.l3.stage1.repeat_miss_capacity", l3.Stage1.RepeatMissCapacity},
			{"cache.l3.max_concurrent_queries", l3.MaxConcurrentQueries},
			{"cache.l3.complete_lookup_max_workflows", int(l3.CompleteLookupMaxWorkflows)},
			{"cache.l3.vector_store.search_concurrency", l3.VectorStore.SearchConcurrency},
			{"cache.l3.vector_store.hnsw_ef", l3.VectorStore.HNSWEF},
			{"cache.l3.vector_store.scroll_page_size", l3.VectorStore.ScrollPageSize},
			{"cache.l3.acquire_timeout_ms", l3.AcquireTimeoutMS},
			{"cache.l3.fp_sample_capacity", l3.FPSampleCapacity},
			{"cache.l3.breaker.failure_threshold", l3.Breaker.FailureThreshold},
			{"cache.l3.breaker.open_ms", l3.Breaker.OpenMS},
		} {
			if item.val < 0 {
				errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
			}
		}
		if l3.VectorStore.SearchConcurrency > 0 && l3.VectorStore.Driver != "qdrant" {
			errs = append(errs, errors.New("cache.l3.vector_store.search_concurrency 仅支持 qdrant"))
		}
		if l3.VectorStore.HNSWEF > 0 && l3.VectorStore.Driver != "qdrant" {
			errs = append(errs, errors.New("cache.l3.vector_store.hnsw_ef 仅支持 qdrant"))
		}
		if l3.VectorStore.ScrollPageSize > 0 && l3.VectorStore.Driver != "qdrant" {
			errs = append(errs, errors.New("cache.l3.vector_store.scroll_page_size only supports qdrant"))
		}
		// 新增准入键之间的**跨字段**校验。三条都只在「显式配置了该键」时生效
		// （0 = 未配置，由 M8 的 Default*() 接管），因此不会让既有配置失效。
		//
		// 为什么必须在这里拦住：这三条配错之后 L3 不是"变慢"，而是
		// **一次都不会执行**——而"没有执行 L3"与"判定为不命中"在统计上
		// 无法区分，会被误读成"缓存没有收益"。这类静默失效必须在启动时失败。
		// `min_stage2_budget_ms` 单独校验：它是本段唯一用指针表达的准入键，
		// 且 **0 是合法取值**（= 关闭预算门），因此它**不进**上面那张非负表
		// 的"0 = 未配置"语义，只拒负数。
		if l3.MinStage2BudgetMS != nil && *l3.MinStage2BudgetMS < 0 {
			errs = append(errs, fmt.Errorf(
				"cache.l3.min_stage2_budget_ms 不能为负数，实际 %d（0 是合法取值：显式关闭预算门）",
				*l3.MinStage2BudgetMS))
		}
		if l3.QueryBudgetMS > 0 {
			// 只在**显式配置且为正**时比较：`&0` 表示关闭这道门，
			// 与"门槛 >= 预算"不是同一件事，不该被这条跨字段约束拦下。
			if v := l3.MinStage2BudgetMS; v != nil && *v > 0 && *v >= l3.QueryBudgetMS {
				errs = append(errs, fmt.Errorf("cache.l3.min_stage2_budget_ms (%d) 必须小于 cache.l3.query_budget_ms (%d)，否则第二阶段永远不会执行",
					*v, l3.QueryBudgetMS))
			}
			if l3.AcquireTimeoutMS > 0 && l3.AcquireTimeoutMS >= l3.QueryBudgetMS {
				errs = append(errs, fmt.Errorf("cache.l3.acquire_timeout_ms (%d) 必须小于 cache.l3.query_budget_ms (%d)，等待并发槽位的时间不能超过整个查询预算",
					l3.AcquireTimeoutMS, l3.QueryBudgetMS))
			}
		}
		// 索引刷新窗口必须短于条目保留时长：否则条目已过期而索引仍以它为依据
		// 判「确定无候选」，把过期条目的缺席当成"语料里没有"。
		if l3.Stage1.IndexRefreshMS > 0 && l3.TTLSeconds > 0 {
			if int64(l3.Stage1.IndexRefreshMS) >= int64(l3.TTLSeconds)*1000 {
				errs = append(errs, fmt.Errorf("cache.l3.stage1.index_refresh_ms (%d) 必须小于 cache.l3.ttl_seconds 折算出的毫秒数 (%d)",
					l3.Stage1.IndexRefreshMS, int64(l3.TTLSeconds)*1000))
			}
		}
		if l3.ShadowSampleRatio < 0 || l3.ShadowSampleRatio > 1 || math.IsNaN(l3.ShadowSampleRatio) || math.IsInf(l3.ShadowSampleRatio, 0) {
			errs = append(errs, fmt.Errorf("cache.l3.shadow_sample_ratio 必须在 [0,1] 之间，实际 %v", l3.ShadowSampleRatio))
		}
		for _, item := range []struct {
			name string
			val  float64
		}{
			{"cache.l3.score.question", l3.Score.Question},
			{"cache.l3.score.evidence", l3.Score.Evidence},
			{"cache.l3.score.session", l3.Score.Session},
			{"cache.l3.score.slots", l3.Score.Slots},
			{"cache.l3.score.threshold", l3.Score.Threshold},
			{"cache.l3.score.margin", l3.Score.Margin},
		} {
			if item.val < 0 || math.IsNaN(item.val) || math.IsInf(item.val, 0) {
				errs = append(errs, fmt.Errorf("%s 必须为非负有限数，实际 %v", item.name, item.val))
			}
		}
		if l3.Enabled {
			if strings.TrimSpace(l3.KnowledgeRevision) == "" {
				errs = append(errs, errors.New("cache.l3.enabled=true 时必须配置 cache.l3.knowledge_revision"))
			}
			if l3.Mode != "shadow" && l3.Mode != "enforce" {
				errs = append(errs, errors.New("cache.l3.enabled=true 时必须显式配置 cache.l3.mode"))
			}
			if l3.ContextWindowTokens <= 0 || l3.ChunkTokens <= 0 || l3.ChunkOverlapTokens >= l3.ChunkTokens ||
				l3.DenseCandidates <= 0 || l3.SparseCandidates <= 0 || l3.FusedCandidates <= 0 || l3.RerankCandidates <= 0 ||
				l3.QueryBudgetMS <= 0 || l3.ProfileQueueCapacity <= 0 || l3.MaxEntries <= 0 || l3.TTLSeconds <= 0 ||
				l3.Embedding.TimeoutMS <= 0 || l3.Reranker.TimeoutMS <= 0 {
				errs = append(errs, errors.New("cache.l3.enabled=true 时所有容量、候选数、预算和超时必须为正数，且 chunk_overlap_tokens 必须小于 chunk_tokens"))
			}
			if l3.FusedCandidates > l3.DenseCandidates+l3.SparseCandidates || l3.RerankCandidates > l3.FusedCandidates {
				errs = append(errs, errors.New("cache.l3 候选数必须满足 fused_candidates <= dense_candidates + sparse_candidates 且 rerank_candidates <= fused_candidates"))
			}
			if l3.Score.Threshold <= 0 || l3.Score.Threshold > 1 || l3.Score.Margin <= 0 || l3.Score.Margin > 1 {
				errs = append(errs, errors.New("cache.l3.score.threshold 与 margin 必须在 (0,1] 之间"))
			}
			weights := l3.Score.Question + l3.Score.Evidence + l3.Score.Session + l3.Score.Slots
			if math.Abs(weights-1) > 1e-9 {
				errs = append(errs, fmt.Errorf("cache.l3.score 四项权重之和必须为 1，实际 %v", weights))
			}
			if strings.TrimSpace(l3.Embedding.Endpoint) == "" || strings.TrimSpace(l3.Embedding.Model) == "" ||
				strings.TrimSpace(l3.Reranker.Endpoint) == "" || strings.TrimSpace(l3.Reranker.Model) == "" {
				errs = append(errs, errors.New("cache.l3.enabled=true 时必须配置 embedding 与 reranker 的 endpoint 和 model"))
			}
			for _, item := range []struct {
				name string
				url  string
			}{
				{"cache.l3.embedding.endpoint", l3.Embedding.Endpoint},
				{"cache.l3.reranker.endpoint", l3.Reranker.Endpoint},
			} {
				if item.url != "" && !strings.HasPrefix(item.url, "http://") && !strings.HasPrefix(item.url, "https://") {
					errs = append(errs, fmt.Errorf("%s 必须是 http/https 地址: %q", item.name, item.url))
				}
			}
			switch l3.VectorStore.Driver {
			case "memory":
				if l3.Mode == "enforce" {
					errs = append(errs, errors.New("cache.l3.mode=enforce 不允许使用 memory vector_store"))
				}
			case "qdrant":
				if strings.TrimSpace(l3.VectorStore.Address) == "" || strings.TrimSpace(l3.VectorStore.Collection) == "" {
					errs = append(errs, errors.New("cache.l3.vector_store.driver=qdrant 时必须配置 address 和 collection"))
				}
			default:
				errs = append(errs, fmt.Errorf("cache.l3.vector_store.driver 取值非法: %q（可选 memory / qdrant）", l3.VectorStore.Driver))
			}
		}
	}

	// 路由权重必须非负：负权重会让某个因子变成"越大越好"，
	// 语义与成本函数相反，几乎必然是配置笔误，应当直接拒绝而不是默默生效。
	for _, w := range []struct {
		name string
		val  float64
	}{
		{"routing.weights.gpu", c.Routing.Weights.GPU},
		{"routing.weights.concurrency", c.Routing.Weights.Concurrency},
		{"routing.weights.ewma_ttft", c.Routing.Weights.EWMATTFT},
		{"routing.weights.queue", c.Routing.Weights.Queue},
		{"routing.weights.context_mismatch", c.Routing.Weights.ContextMismatch},
		{"routing.weights.prefix_affinity", c.Routing.Weights.PrefixAffinity},
		{"routing.weights.tpot", c.Routing.Weights.TPOT},
		{"routing.weights.decode_queue", c.Routing.Weights.DecodeQueue},
		{"routing.weights.decode_tokens", c.Routing.Weights.DecodeTokens},
		{"routing.weights.long_request", c.Routing.Weights.LongRequest},
		{"routing.tpot_normalize_ms", c.Routing.TPOTNormalizeMS},
		{"routing.decode_queue_normalize", c.Routing.DecodeQueueNormalize},
		{"routing.decode_tokens_normalize", c.Routing.DecodeTokensNormalize},
		{"routing.hysteresis_bonus", c.Routing.HysteresisBonus},
		{"routing.estimate.decode_capacity", c.Routing.Estimate.DecodeCapacity},
		{"routing.overload.enter_ratio", c.Routing.Overload.EnterRatio},
		{"routing.overload.exit_ratio", c.Routing.Overload.ExitRatio},
		{"routing.overload.congest_enter_ratio", c.Routing.Overload.CongestEnterRatio},
		{"routing.overload.congest_exit_ratio", c.Routing.Overload.CongestExitRatio},
		{"routing.overload.tpot_median_ratio", c.Routing.Overload.TPOTMedianRatio},
		{"routing.overload.tpot_median_exit_ratio", c.Routing.Overload.TPOTMedianExitRatio},
		{"routing.overload.kv_cache_threshold", c.Routing.Overload.KVCacheThreshold},
		{"routing.overload.kv_cache_exit_ratio", c.Routing.Overload.KVCacheExitRatio},
	} {
		if w.val < 0 || math.IsNaN(w.val) || math.IsInf(w.val, 0) {
			errs = append(errs, fmt.Errorf("%s 取值非法: %v（必须为非负数）", w.name, w.val))
		}
	}
	// 调度策略名必须显式匹配，不允许拼错后静默回落默认值：
	// 一个被静默忽略的策略名会让"这轮压测到底用了哪种调度"无法回答。
	switch c.Routing.Strategy {
	case "", RoutingStrategyWeightedCost, RoutingStrategyFirstToken, RoutingStrategyEstimatedCompletion,
		RoutingStrategyCapacityAware, RoutingStrategyServiceCurve:
	default:
		errs = append(errs, fmt.Errorf(
			"routing.strategy 取值非法: %q（可选 %q / %q / %q / %q / %q）",
			c.Routing.Strategy, RoutingStrategyWeightedCost,
			RoutingStrategyFirstToken,
			RoutingStrategyEstimatedCompletion, RoutingStrategyCapacityAware,
			RoutingStrategyServiceCurve))
	}
	if c.Routing.Estimate.DefaultOutputTokens < 0 {
		errs = append(errs, errors.New("routing.estimate.default_output_tokens 不能为负数"))
	}
	if c.Routing.Estimate.MaxTokensScanBytes < 0 {
		errs = append(errs, errors.New("routing.estimate.max_tokens_scan_bytes 不能为负数"))
	}
	if c.Routing.Overload.TokenBudgetPerInstance < 0 {
		errs = append(errs, errors.New("routing.overload.token_budget_per_instance 不能为负数"))
	}
	if c.Routing.Overload.CongestedMaxOutputTokens < 0 {
		errs = append(errs, errors.New("routing.overload.congested_max_output_tokens 不能为负数"))
	}
	if c.Routing.Overload.DecodeQueueThreshold < 0 {
		errs = append(errs, errors.New("routing.overload.decode_queue_threshold 不能为负数"))
	}
	if c.Routing.Overload.TPOTWorsenWindows < 0 {
		errs = append(errs, errors.New("routing.overload.tpot_worsen_windows 不能为负数"))
	}
	// 迟滞的两个阈值必须满足「进入阈值 > 恢复阈值」。
	// 若配反了（进入 0.6、恢复 0.8），实例一旦进入过载就再也回不到正常，
	// 因为"回落到 0.8 以下"这个条件在"超过 0.6"时已经成立——
	// 状态机会在每次判定里翻转，等价于没有迟滞。这类配置错误必须加载即失败。
	for _, h := range []struct {
		name        string
		enter, exit float64
	}{
		{"routing.overload", c.Routing.Overload.EnterRatio, c.Routing.Overload.ExitRatio},
		{"routing.overload.congest", c.Routing.Overload.CongestEnterRatio, c.Routing.Overload.CongestExitRatio},
		{"routing.overload.tpot_median", c.Routing.Overload.TPOTMedianRatio, c.Routing.Overload.TPOTMedianExitRatio},
		{"routing.overload.kv_cache", c.Routing.Overload.KVCacheThreshold, c.Routing.Overload.KVCacheExitRatio},
	} {
		if h.enter > 0 && h.exit > 0 && h.exit >= h.enter {
			errs = append(errs, fmt.Errorf(
				"%s 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效", h.name, h.exit, h.enter))
		}
	}
	// ---- 长短请求分池 ----
	//
	// 阈值必须**严格递增**：配反或配成相等会让某个档位的区间为空，
	// 该档永远取不到请求——静默失效，从指标上看只是"这一档没有流量"，
	// 而真正的原因是配置。未给出的项由 M7 的默认值接管，因此按"生效值"校验。
	op := c.Routing.OutputPools
	if op.ShortMaxTokens < 0 || op.MediumMaxTokens < 0 || op.XLongMinTokens < 0 {
		errs = append(errs, errors.New("routing.output_pools 的档位阈值不能为负数"))
	}
	effShort, effMedium, effXLong := op.ShortMaxTokens, op.MediumMaxTokens, op.XLongMinTokens
	if effShort <= 0 {
		effShort = DefaultOutputPoolShortMaxTokens
	}
	if effMedium <= 0 {
		effMedium = DefaultOutputPoolMediumMaxTokens
	}
	if effXLong <= 0 {
		effXLong = DefaultOutputPoolXLongMinTokens
	}
	if effShort >= effMedium || effMedium >= effXLong {
		errs = append(errs, fmt.Errorf(
			"routing.output_pools 的档位阈值必须严格递增（short=%d < medium=%d < xlong=%d），"+
				"否则会有档位区间为空、该档永远取不到请求", effShort, effMedium, effXLong))
	}
	// 四档权重覆盖的非负性：NaN/Inf/负数会让成本分失去可比性
	// （与 routing.weights 同一套校验口径）。
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.short", op.Weights.Short)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.medium", op.Weights.Medium)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.long", op.Weights.Long)...)
	errs = append(errs, validateOutputPoolWeights("routing.output_pools.weights.xlong", op.Weights.XLong)...)
	if op.XLong.TokenBudgetPerInstance < 0 {
		errs = append(errs, errors.New("routing.output_pools.xlong.token_budget_per_instance 不能为负数"))
	}
	// 实例池里的空条目不匹配任何实例：配了它等于把超长档在所有实例上剔除，
	// 症状是"超长请求全部 503"，而配置看上去是"我配了一个池"。
	for _, id := range op.XLong.Endpoints {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.output_pools.xlong.endpoints 不能包含空条目（空条目不匹配任何实例，等同于把超长档全部剔除）"))
			break
		}
	}
	// ---- 动态覆盖前缀亲和 ----
	//
	// 两个倍数阈值必须满足「打破阈值 > 降低阈值」，理由与过载门的迟滞相同：
	// 配反或配成相等会让降权区间为空，亲和系数只会是 1 或 0，
	// 配置看上去是"渐进降权"、实际退化成布尔开关。
	// 未给出的项由 M7 的默认值接管，因此按**生效值**校验。
	ao := c.Routing.AffinityOverride
	errs = append(errs, validateNonNegative("routing.affinity_override.reduce_ratio", ao.ReduceRatio)...)
	errs = append(errs, validateNonNegative("routing.affinity_override.break_ratio", ao.BreakRatio)...)
	errs = append(errs, validateNonNegative("routing.affinity_override.floor_factor", ao.FloorFactor)...)
	effReduce, effBreak := ao.ReduceRatio, ao.BreakRatio
	if effReduce <= 0 {
		effReduce = DefaultAffinityReduceRatio
	}
	if effBreak <= 0 {
		effBreak = DefaultAffinityBreakRatio
	}
	if effBreak <= effReduce {
		errs = append(errs, fmt.Errorf(
			"routing.affinity_override 的打破阈值(%v)必须大于降低阈值(%v)，"+
				"否则降权区间为空、亲和系数退化成布尔值", effBreak, effReduce))
	}
	if ao.FloorFactor > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.affinity_override.floor_factor 必须不大于 1，实际 %v", ao.FloorFactor))
	}

	// ---- 网关排队与背压 ----
	q := c.Routing.Queue
	if q.ShortCapacity < 0 || q.LongCapacity < 0 {
		errs = append(errs, errors.New("routing.queue 的队列容量不能为负数"))
	}
	if q.MaxWaitMS < 0 || q.RetryIntervalMS < 0 {
		errs = append(errs, errors.New("routing.queue 的等待上限与放行间隔不能为负数"))
	}
	if q.AgingMS < 0 {
		errs = append(errs, errors.New("routing.queue.aging_ms 不能为负数"))
	}
	if q.MaxRedispatchAttempts < 0 {
		errs = append(errs, errors.New("routing.queue.max_redispatch_attempts 不能为负数"))
	}
	if c.Routing.Timing.MinPromptTokensForUnitRate < 0 {
		errs = append(errs, errors.New("routing.timing.min_prompt_tokens_for_unit_rate 不能为负数"))
	}
	// 老化阈值必须小于等待上限，否则长请求在被放行之前就已经超时——
	// 那会让 aging 看上去开着、实际永远不会生效（超时先到）。
	// 按**生效值**校验：MaxWaitMS 未写时生效值是 M7 的默认 2000
	// （与 KV 硬过滤阈值用 `DefaultCapacityKVPressureThresholdForConfig`
	// 按生效值校验同一处理）。
	if q.AgingMS > 0 {
		effMaxWait := q.MaxWaitMS
		if effMaxWait <= 0 {
			effMaxWait = DefaultQueueMaxWaitMSForConfig
		}
		if q.AgingMS >= effMaxWait {
			errs = append(errs, fmt.Errorf(
				"routing.queue.aging_ms(%d) 必须小于 max_wait_ms 的生效值(%d)，否则长请求在老化生效前就已被等待超时拒绝",
				q.AgingMS, effMaxWait))
		}
	}
	errs = append(errs, validateNonNegative("routing.queue.long_reserved_share", q.LongReservedShare)...)
	errs = append(errs, validateNonNegative("routing.queue.token_rate_per_instance", q.TokenRatePerInstance)...)
	if q.LongReservedShare >= 1 {
		errs = append(errs, fmt.Errorf(
			"routing.queue.long_reserved_share 必须小于 1，实际 %v（等于 1 会让长请求完全独占放行）",
			q.LongReservedShare))
	}
	if q.TokenBurstPerInstance < 0 {
		errs = append(errs, errors.New("routing.queue.token_burst_per_instance 不能为负数"))
	}

	if c.Routing.Progress.ChunkInterval < 0 || c.Routing.Progress.IntervalMS < 0 ||
		c.Routing.Progress.TPOTWindow < 0 {
		errs = append(errs, errors.New("routing.progress 的间隔与窗口不能为负数"))
	}
	// "块 → Token"的兜底折算系数：负值没有物理含义。
	// **0 是有意义的取值**（不做折算，与引入 M6 修正之前一致），必须放行。
	if c.Routing.Progress.FallbackTokensPerChunk < 0 {
		errs = append(errs, errors.New(
			"routing.progress.fallback_tokens_per_chunk 不能为负数（0 = 不做折算）"))
	}
	if c.Routing.Progress.InstantAlpha != 0 &&
		(c.Routing.Progress.InstantAlpha <= 0 || c.Routing.Progress.InstantAlpha >= 1) {
		errs = append(errs, fmt.Errorf("routing.progress.instant_alpha 必须在 (0,1) 之间，实际 %v",
			c.Routing.Progress.InstantAlpha))
	}
	if c.Routing.EWMAAlpha != 0 && (c.Routing.EWMAAlpha <= 0 || c.Routing.EWMAAlpha >= 1) {
		errs = append(errs, fmt.Errorf("routing.ewma_alpha 必须在 (0,1) 之间，实际 %v", c.Routing.EWMAAlpha))
	}

	// ---- 容量感知评分（strategy: capacity_aware）----
	//
	// 本段的参数只在 strategy 为 capacity_aware 时被 M7 读到，但无论策略
	// 是什么都做同一套校验：一个配错的 KV 迟滞不该等到切换策略时才暴露。
	cap := c.Routing.Capacity
	errs = append(errs, validateNonNegative("routing.capacity.queue_weight", cap.QueueWeight)...)
	errs = append(errs, validateNonNegative("routing.capacity.token_weight", cap.TokenWeight)...)
	errs = append(errs, validateNonNegative("routing.capacity.target_tokens", cap.TargetTokens)...)
	errs = append(errs, validateNonNegative("routing.capacity.kv_penalty_slope", cap.KVPenaltySlope)...)
	if cap.KVPressureThreshold != nil {
		errs = append(errs, validateNonNegative("routing.capacity.kv_pressure_threshold", *cap.KVPressureThreshold)...)
	}
	errs = append(errs, validateNonNegative("routing.capacity.kv_pressure_exit_threshold", cap.KVPressureExitThreshold)...)
	errs = append(errs, validateNonNegative("routing.capacity.throughput_alpha", cap.ThroughputAlpha)...)
	errs = append(errs, validateNonNegative("routing.capacity.min_throughput", cap.MinThroughput)...)
	if cap.TieEpsilon != nil {
		errs = append(errs, validateNonNegative("routing.capacity.tie_epsilon", *cap.TieEpsilon)...)
	}
	// 扩展项（M10）：权重与归一化参考都必须非负；权重为负会把"尾延迟高"
	// 变成奖励（方向完全反了），归一化参考为负会让整个加数项翻符号。
	errs = append(errs, validateNonNegative("routing.capacity.beta_p95_tpot", cap.BetaP95TPOT)...)
	errs = append(errs, validateNonNegative("routing.capacity.p95_tpot_normalize_ms", cap.P95TPOTNormalizeMS)...)
	errs = append(errs, validateNonNegative("routing.capacity.gamma_queue_wait", cap.GammaQueueWait)...)
	errs = append(errs, validateNonNegative("routing.capacity.queue_wait_normalize_ms", cap.QueueWaitNormalizeMS)...)
	errs = append(errs, validateNonNegative("routing.capacity.uncertainty_weight", cap.UncertaintyWeight)...)
	if cap.ThroughputTTLMS < 0 {
		errs = append(errs, errors.New("routing.capacity.throughput_ttl_ms 不能为负数"))
	}
	if cap.ThroughputAlpha > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.capacity.throughput_alpha 必须不大于 1，实际 %v", cap.ThroughputAlpha))
	}
	// KV 硬过滤的两个阈值必须满足「进入 > 恢复」，理由与过载门的迟滞相同：
	// 配反了实例一旦被剔除就再也回不来（"回落到恢复阈值以下"在超过进入阈值
	// 时已经成立），等价于没有迟滞。
	//
	// 按**生效值**校验，与 output_pools / affinity_override 同一口径：
	// 进入阈值未写（nil）时生效值是 M7 的默认 0.90。
	if cap.KVPressureThreshold == nil || *cap.KVPressureThreshold > 0 {
		effEnter := DefaultCapacityKVPressureThresholdForConfig
		if cap.KVPressureThreshold != nil {
			effEnter = *cap.KVPressureThreshold
		}
		if cap.KVPressureExitThreshold > 0 && cap.KVPressureExitThreshold >= effEnter {
			errs = append(errs, fmt.Errorf(
				"routing.capacity 的 KV 恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
				cap.KVPressureExitThreshold, effEnter))
		}
	}

	// ---- 网关准入（第 8 项）----
	adm := c.Routing.Admission
	if adm.Default.MaxInflightRequests < 0 || adm.Default.MaxWaitingRequests < 0 ||
		adm.Default.MaxInflightTokens < 0 || adm.Default.MaxDecodeStreams < 0 {
		errs = append(errs, errors.New("routing.admission.default 的三项预算不能为负数"))
	}
	if adm.Default.MaxConns < 0 {
		errs = append(errs, errors.New("routing.admission.default.max_conns 不能为负数"))
	}
	// 长请求保留槽位是**第四项**预算维度，单独报一次：把它并进上面那条
	// "三项预算"的文案会让报错说的和配的不是一回事（第一版就是这么改的，
	// 被既有测试的精确文案断言抓到，已改回逐项分列）。
	if adm.Default.ReservedDecodeStreamsLong < 0 {
		errs = append(errs, errors.New(
			"routing.admission.default.reserved_decode_slots_long 不能为负数"))
	}
	// 长请求保留槽位必须**严格小于**解码流上限：等于或超过它会让
	// short / medium 档的生效槽位变成 0 或负数，等价于把短请求全部关掉，
	// 而配置看上去只是"给长请求留一点余量"。
	if adm.Default.MaxDecodeStreams > 0 && adm.Default.ReservedDecodeStreamsLong >= adm.Default.MaxDecodeStreams {
		errs = append(errs, fmt.Errorf(
			"routing.admission.default.reserved_decode_slots_long(%d) 必须小于 max_decode_streams(%d)，否则短请求档位无槽位可用",
			adm.Default.ReservedDecodeStreamsLong, adm.Default.MaxDecodeStreams))
	}
	for id, b := range adm.Overrides {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.admission.overrides 不能包含空实例 ID（空 ID 不匹配任何实例，等于把这段配置静默丢掉）"))
			break
		}
		if b.MaxInflightRequests < 0 || b.MaxWaitingRequests < 0 ||
			b.MaxInflightTokens < 0 || b.MaxDecodeStreams < 0 {
			errs = append(errs, fmt.Errorf("routing.admission.overrides[%s] 的三项预算不能为负数", id))
			break
		}
		if b.MaxConns < 0 {
			errs = append(errs, fmt.Errorf("routing.admission.overrides[%s].max_conns 不能为负数", id))
			break
		}
		if b.ReservedDecodeStreamsLong < 0 {
			errs = append(errs, fmt.Errorf(
				"routing.admission.overrides[%s].reserved_decode_slots_long 不能为负数", id))
			break
		}
		// 按**覆盖后的生效值**校验：覆盖表里只写了 max_decode_streams 时，
		// 保留槽位沿用 Default，两者的组合仍必须满足严格小于。
		effStreams := b.MaxDecodeStreams
		if effStreams <= 0 {
			effStreams = adm.Default.MaxDecodeStreams
		}
		effReserved := b.ReservedDecodeStreamsLong
		if effReserved <= 0 {
			effReserved = adm.Default.ReservedDecodeStreamsLong
		}
		if effStreams > 0 && effReserved >= effStreams {
			errs = append(errs, fmt.Errorf(
				"routing.admission.overrides[%s] 的生效保留槽位(%d) 必须小于生效的 max_decode_streams(%d)",
				id, effReserved, effStreams))
			break
		}
	}
	switch adm.Fallback {
	case "", "off", "p2c", "least_pressure":
	default:
		errs = append(errs, fmt.Errorf(
			"routing.admission.fallback 取值非法: %q（可选 off / p2c / least_pressure）", adm.Fallback))
	}
	errs = append(errs, c.validateTailOpt()...)
	errs = append(errs, c.ValidateLatencyPhases()...)
	errs = append(errs, c.ValidateAcceptTiming()...)
	errs = append(errs, c.ValidatePools()...)

	// ---- 动态并发与尾延迟保护 ----
	ad := c.Routing.Adaptive
	errs = append(errs, validateNonNegative("routing.adaptive.decrease_factor", ad.DecreaseFactor)...)
	errs = append(errs, validateNonNegative("routing.adaptive.baseline_tail_ms", ad.BaselineTailMS)...)
	errs = append(errs, validateNonNegative("routing.adaptive.target_utilization", ad.TargetUtilization)...)
	errs = append(errs, validateNonNegative("routing.adaptive.tail_alpha", ad.TailAlpha)...)
	if ad.TailAlpha > 1 {
		errs = append(errs, fmt.Errorf("routing.adaptive.tail_alpha 必须不大于 1，实际 %v", ad.TailAlpha))
	}
	if ad.MinSlots < 0 || ad.MaxSlots < 0 || ad.InitialSlots < 0 || ad.IncreaseStep < 0 {
		errs = append(errs, errors.New("routing.adaptive 的槽位与步长不能为负数"))
	}
	if ad.CooldownMS < 0 || ad.WorsenWindows < 0 {
		errs = append(errs, errors.New("routing.adaptive 的冷却与窗口数不能为负数"))
	}
	if ad.DecreaseFactor >= 1 {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive.decrease_factor 必须小于 1，实际 %v（等于 1 表示「降」这一步不降）",
			ad.DecreaseFactor))
	}
	if ad.MaxSlots > 0 && ad.MinSlots > 0 && ad.MaxSlots < ad.MinSlots {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive 的槽位上界(%d)不能小于下界(%d)，否则控制器无解",
			ad.MaxSlots, ad.MinSlots))
	}
	if ad.TargetUtilization > 1 {
		errs = append(errs, fmt.Errorf(
			"routing.adaptive.target_utilization 必须不大于 1，实际 %v", ad.TargetUtilization))
	}

	tg := c.Routing.TailGuard
	errs = append(errs, validateNonNegative("routing.tail_guard.trigger_ratio", tg.TriggerRatio)...)
	errs = append(errs, validateNonNegative("routing.tail_guard.recovery_ratio", tg.RecoveryRatio)...)
	if tg.WorsenWindows < 0 || tg.HoldMS < 0 {
		errs = append(errs, errors.New("routing.tail_guard 的窗口数与保持时间不能为负数"))
	}
	// 退出阈值必须**严格小于**进入阈值，理由与过载门、KV 硬过滤的迟滞相同：
	// 配反了实例一旦进入保护就再也出不来（"回落到恢复阈值以下"在超过进入
	// 阈值时已经成立），等价于没有迟滞。按生效值校验（0 → M7 默认 0.85）。
	if tg.TriggerRatio > 0 && tg.RecoveryRatio > 0 && tg.RecoveryRatio >= tg.TriggerRatio {
		errs = append(errs, fmt.Errorf(
			"routing.tail_guard 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
			tg.RecoveryRatio, tg.TriggerRatio))
	}
	if tg.RecoveryRatio > 0 && tg.TriggerRatio == 0 && tg.RecoveryRatio >= 0.85 {
		errs = append(errs, fmt.Errorf(
			"routing.tail_guard 的恢复阈值(%v)必须小于进入阈值的生效值 0.85，否则迟滞失效",
			tg.RecoveryRatio))
	}

	// ---- 放大守卫 ----
	ag := c.Routing.AmplificationGuard
	errs = append(errs, validateNonNegative("routing.amplification_guard.trigger_ratio", ag.TriggerRatio)...)
	errs = append(errs, validateNonNegative("routing.amplification_guard.recovery_ratio", ag.RecoveryRatio)...)
	if ag.KneeInflight < 0 {
		errs = append(errs, errors.New("routing.amplification_guard.knee_inflight 不能为负数"))
	}
	if ag.WorsenWindows < 0 || ag.HoldMS < 0 {
		errs = append(errs, errors.New("routing.amplification_guard 的窗口数与保持时间不能为负数"))
	}
	// 与尾保护同一条迟滞要求：退出阈值必须严格小于进入阈值。
	if ag.TriggerRatio > 0 && ag.RecoveryRatio > 0 && ag.RecoveryRatio >= ag.TriggerRatio {
		errs = append(errs, fmt.Errorf(
			"routing.amplification_guard 的恢复阈值(%v)必须小于进入阈值(%v)，否则迟滞失效",
			ag.RecoveryRatio, ag.TriggerRatio))
	}
	if ag.RecoveryRatio > 0 && ag.TriggerRatio == 0 && ag.RecoveryRatio >= 0.85 {
		errs = append(errs, fmt.Errorf(
			"routing.amplification_guard 的恢复阈值(%v)必须小于进入阈值的生效值 0.85，否则迟滞失效",
			ag.RecoveryRatio))
	}

	// ---- 服务曲线 + 双预算 slack ----
	//
	// 本段的参数只在 `strategy` 为 `service_curve` 时被 M7 读到，但校验与
	// 策略选择**无关**：一个坏值不应该因为"这一轮没选这个策略"就被放过去，
	// 否则它会在某次实验里突然生效，而那时没人还记得它是错的。
	scv := c.Routing.ServiceCurve
	switch scv.DecodeLoadMode {
	case "", "legacy", "shadow", "output_only":
	default:
		errs = append(errs, errors.New("routing.service_curve.decode_load_mode 必须为 legacy / shadow / output_only"))
	}
	if scv.DecodeExposureTraining && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.decode_exposure_training=true 要求 routing.strategy=service_curve"))
	}
	if scv.TTFTQueueMode != "" && scv.TTFTQueueMode != "legacy" && scv.TTFTQueueMode != "observed" && scv.TTFTQueueMode != "observed_shadow" {
		errs = append(errs, errors.New("routing.service_curve.ttft_queue_mode 必须为 legacy / observed / observed_shadow"))
	}
	if (scv.TTFTQueueMode == "observed" || scv.TTFTQueueMode == "observed_shadow") && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.ttft_queue_mode=observed/observed_shadow 要求 routing.strategy=service_curve"))
	}
	if scv.DecodeLoadMode != "" && scv.DecodeLoadMode != "legacy" && c.RoutingStrategy() != RoutingStrategyServiceCurve {
		errs = append(errs, errors.New("routing.service_curve.decode_load_mode 的 shadow/output_only 要求 routing.strategy=service_curve"))
	}
	errs = append(errs, validateNonNegative("routing.service_curve.knee_tolerance", scv.KneeTolerance)...)
	errs = append(errs, validateNonNegative("routing.service_curve.gateway_dispatch_overhead_ms", scv.GatewayDispatchOverheadMS)...)
	errs = append(errs, validateNonNegative("routing.service_curve.max_amplification", scv.MaxAmplification)...)
	errs = append(errs, validateNonNegative("routing.service_curve.ttft_budget_ratio", scv.TTFTBudgetRatio)...)
	errs = append(errs, validateNonNegative("routing.service_curve.tpot_budget_ratio", scv.TPOTBudgetRatio)...)
	if scv.WindowSamples < 0 || scv.MinSamples < 0 || scv.BaselineWarmupSamples < 0 {
		errs = append(errs, errors.New(
			"routing.service_curve 的样本数门槛不能为负数（window_samples / min_samples / baseline_warmup_samples）"))
	}
	// 三个"0 是合法运营取值"的键用指针表达，因此这里只拒负数：
	// 显式 0 与"没写"语义不同，但都合法。
	if scv.WindowTTLMS != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.window_ttl_ms", float64(*scv.WindowTTLMS))...)
	}
	if scv.KneeSlopeDefault != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.knee_slope_default", *scv.KneeSlopeDefault)...)
	} else {
		errs = append(errs, validateNonNegative("routing.service_curve.knee_slope_default", 0)...)
	}
	errs = append(errs, validateNonNegative("routing.service_curve.knee_fallback_streams", scv.KneeFallbackStreams)...)
	if scv.TieEpsilon != nil {
		errs = append(errs, validateNonNegative("routing.service_curve.tie_epsilon", *scv.TieEpsilon)...)
	}
	// 放大上限必须 ≥ 1：小于 1 的"上限"会把放大变成缩小，方向反了。
	// 按生效值校验（0 → M7 默认 4.0），与 tail_guard / amplification_guard
	// 的迟滞校验同一处理。
	if scv.MaxAmplification > 0 && scv.MaxAmplification < 1 {
		errs = append(errs, fmt.Errorf(
			"routing.service_curve.max_amplification (%v) 必须 ≥ 1（小于 1 会把放大变成缩小，方向反了）",
			scv.MaxAmplification))
	}
	// 两个预算比例是"相对按档基线的倍数"，超过 1 意味着允许比基线更慢，
	// 双预算就失去了意义（全部候选都达标）。
	for _, r := range []struct {
		name string
		val  float64
	}{
		{"routing.service_curve.ttft_budget_ratio", scv.TTFTBudgetRatio},
		{"routing.service_curve.tpot_budget_ratio", scv.TPOTBudgetRatio},
	} {
		if r.val > 1 {
			errs = append(errs, fmt.Errorf(
				"%s (%v) 必须 ≤ 1（超过 1 意味着允许比按档基线更慢，双预算会退化成「全部达标」）",
				r.name, r.val))
		}
	}
	// 按档基线：档位名必须在 M7 的受控枚举内，值必须是非负有限数。
	//
	// 档位名写错是**静默失效**：M7 按档位名查表，查不到就退化成"这一档没有
	// 基线"，报告里只会看到预算来源变成 provisional/candidates，没有任何
	// 一处报错。这正是本次要消灭的缺陷类，因此这里加载即失败。
	knownTier := make(map[string]bool, len(RoutingServiceCurveTierNames))
	for _, name := range RoutingServiceCurveTierNames {
		knownTier[name] = true
	}
	for _, m := range []struct {
		name   string
		values map[string]float64
	}{
		{"routing.service_curve.baseline_ttft_p99_ms", scv.BaselineTTFTP99MS},
		{"routing.service_curve.baseline_pure_tpot_p99_ms", scv.BaselinePureTPOTP99MS},
	} {
		for tier, v := range m.values {
			if !knownTier[tier] {
				errs = append(errs, fmt.Errorf(
					"%s 的档位名 %q 非法（可选 %s）——写错的档位名不会被任何候选读到，等于静默丢掉这条基线",
					m.name, tier, strings.Join(RoutingServiceCurveTierNames, " / ")))
				break
			}
			errs = append(errs, validateNonNegative(m.name+"["+tier+"]", v)...)
		}
	}

	// ---- 完成请求校准的 TTFT shadow 保护 ----
	pg := c.Routing.PredictionGuard
	if err := c.validateDecodeGuard(); err != nil {
		errs = append(errs, err)
	}
	if pg.Enabled && c.RoutingStrategy() != RoutingStrategyServiceCurve && c.RoutingStrategy() != RoutingStrategyWeightedCost {
		errs = append(errs, errors.New("routing.prediction_guard.enabled 要求 routing.strategy=service_curve 或 weighted_cost"))
	}
	if pg.Mode != "" && pg.Mode != "shadow" && pg.Mode != "enforce" {
		errs = append(errs, errors.New("routing.prediction_guard.mode 只能是 shadow 或 enforce"))
	}
	if pg.WindowSamples < 0 || pg.WindowTTLMS < 0 || pg.MinSamples < 0 || pg.StaleAfterMS < 0 {
		errs = append(errs, errors.New("routing.prediction_guard 的样本数与时间参数不能为负数"))
	}
	if pg.WindowSamples > 4096 {
		errs = append(errs, errors.New("routing.prediction_guard.window_samples 不能超过 4096"))
	}
	effectiveWindow, effectiveMinSamples := pg.WindowSamples, pg.MinSamples
	if effectiveWindow == 0 {
		effectiveWindow = 256
	}
	if effectiveMinSamples == 0 {
		effectiveMinSamples = 30
	}
	if effectiveMinSamples > effectiveWindow {
		errs = append(errs, errors.New("routing.prediction_guard.min_samples 不能大于 window_samples"))
	}
	if pg.UnderestimateQuantile < 0 || pg.UnderestimateQuantile >= 1 || math.IsNaN(pg.UnderestimateQuantile) || math.IsInf(pg.UnderestimateQuantile, 0) {
		if pg.UnderestimateQuantile != 0 {
			errs = append(errs, errors.New("routing.prediction_guard.underestimate_quantile 必须为 0 或 (0,1) 内的有限数"))
		}
	}
	errs = append(errs, validateNonNegative("routing.prediction_guard.fallback_underestimate_ms", pg.FallbackUnderestimateMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.stale_penalty_ms", pg.StalePenaltyMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.uncertainty_ms", pg.UncertaintyMS)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.weighted_cost_max_delta", pg.WeightedCostMaxDelta)...)
	errs = append(errs, validateNonNegative("routing.prediction_guard.weighted_tpot_max_ratio", pg.WeightedTPOTMaxRatio)...)
	if pg.WeightedTPOTMaxRatio > 0 && pg.WeightedTPOTMaxRatio < 1 {
		errs = append(errs, errors.New("routing.prediction_guard.weighted_tpot_max_ratio 必须为 0 或 >= 1"))
	}
	if pg.WeightedInflightMax < 0 {
		errs = append(errs, errors.New("routing.prediction_guard.weighted_inflight_max 不能为负数"))
	}

	// ---- 按后端 × 输出档位公平调度 ----
	fs := c.Routing.FairShare
	errs = append(errs, validateNonNegative("routing.fair_share.quantum", fs.Quantum)...)
	for id, w := range fs.InstanceWeights {
		if strings.TrimSpace(id) == "" {
			errs = append(errs, errors.New(
				"routing.fair_share.instance_weights 不能包含空实例 ID（空 ID 不匹配任何实例，等于把这条权重静默丢掉）"))
			break
		}
		// 权重必须为正：0 会让该实例永远拿不到放行机会（"这台完全没有流量"），
		// 负数更是无意义。这类配置错误必须加载即失败，而不是静默生效。
		if w <= 0 || math.IsNaN(w) || math.IsInf(w, 0) {
			errs = append(errs, fmt.Errorf(
				"routing.fair_share.instance_weights[%s] 必须为正数，实际 %v"+
					"（0 会让该实例永远拿不到放行机会）", id, w))
			break
		}
	}
	if c.Breaker.FailureThreshold < 0 {
		errs = append(errs, errors.New("breaker.failure_threshold 不能为负数"))
	}
	if c.Breaker.CooldownMS < 0 {
		errs = append(errs, errors.New("breaker.cooldown_ms 不能为负数"))
	}
	if c.Collector.HealthIntervalMS < 0 || c.Collector.MetricsIntervalMS < 0 {
		errs = append(errs, errors.New("collector 的采集周期不能为负数"))
	}
	if c.Collector.LongOutputTokens < 0 {
		errs = append(errs, errors.New("collector.long_output_tokens 不能为负数"))
	}
	// 标签过滤口径：格式错误必须在启动阶段拦下，而不是让采集器静默地
	// "什么都没过滤到"。实测教训正是——过滤口径对不上时，表现只是
	// 所有实例信号长期为"未知"，没有任何一处报错。
	for _, spec := range c.Collector.MetricsLabelFilters {
		trimmed := strings.TrimSpace(spec)
		if trimmed == "" {
			errs = append(errs, errors.New(
				"collector.metrics_label_filters 不能包含空条目（条目形如 model_name=mock，或用 * 表示不加过滤）"))
			continue
		}
		if trimmed == "*" {
			continue
		}
		key, value, ok := strings.Cut(trimmed, "=")
		if !ok || strings.TrimSpace(key) == "" || strings.TrimSpace(value) == "" {
			errs = append(errs, fmt.Errorf(
				"collector.metrics_label_filters 条目 %q 格式非法（应为 标签名=值，或用 * 表示不加过滤）", spec))
		}
	}
	if c.Prefix.TTLSeconds < 0 {
		errs = append(errs, errors.New("prefix.ttl_seconds 不能为负数"))
	}
	if c.Prefix.MaxInstancesPerPrefix < 0 {
		errs = append(errs, errors.New("prefix.max_instances_per_prefix 不能为负数"))
	}
	if c.Prefix.MaxEntries < 0 {
		errs = append(errs, errors.New("prefix.max_entries 不能为负数"))
	}
	if c.Prefix.MaxSharedPublishes < 0 {
		errs = append(errs, errors.New("prefix.max_shared_publishes 不能为负数"))
	}
	if c.Metrics.StatsIntervalMS < 0 {
		errs = append(errs, errors.New("metrics.stats_interval_ms 不能为负数"))
	}
	for _, q := range c.RateLimit.Tenants {
		if q.QPS < 0 || q.Burst < 0 {
			errs = append(errs, errors.New("rate_limit 的租户配额不能为负数"))
			break
		}
	}

	return errors.Join(errs...)
}

// validateOutputPoolWeights 校验一档权重覆盖的取值合法性。
//
// nil（该档未配置）直接放行：它表示"沿用 routing.weights"，
// 而 routing.weights 自己已经被上面的权重循环校验过。
func validateOutputPoolWeights(prefix string, w *RoutingWeights) []error {
	if w == nil {
		return nil
	}
	var errs []error
	for _, f := range []struct {
		name string
		val  float64
	}{
		{"gpu", w.GPU},
		{"concurrency", w.Concurrency},
		{"ewma_ttft", w.EWMATTFT},
		{"queue", w.Queue},
		{"context_mismatch", w.ContextMismatch},
		{"prefix_affinity", w.PrefixAffinity},
		{"tpot", w.TPOT},
		{"decode_queue", w.DecodeQueue},
		{"decode_tokens", w.DecodeTokens},
		{"long_request", w.LongRequest},
	} {
		if f.val < 0 || math.IsNaN(f.val) || math.IsInf(f.val, 0) {
			errs = append(errs, fmt.Errorf("%s.%s 取值非法: %v（必须为非负数）", prefix, f.name, f.val))
		}
	}
	return errs
}

// validateNonNegative 校验一个取值必须是有限非负数。
//
// NaN 与 Inf 必须与负数一起被拒：它们会让下游的比较与插值全部失效，
// 且症状是"这一项静默不起作用"而不是报错——与本仓库在权重上已经
// 采用的校验口径完全一致。
func validateNonNegative(name string, val float64) []error {
	if val < 0 || math.IsNaN(val) || math.IsInf(val, 0) {
		return []error{fmt.Errorf("%s 取值非法: %v（必须为非负数）", name, val)}
	}
	return nil
}

// MetricsInterval 返回状态同步周期。
func (c *Config) MetricsInterval() time.Duration {
	d := time.Duration(c.Metrics.StatsIntervalMS) * time.Millisecond
	if d <= 0 {
		return 5 * time.Second
	}
	return d
}

// RateLimitSettings 返回限流参数。
func (c *Config) RateLimitSettings() (enabled bool, ttl time.Duration, overrides map[string]TenantQuotaConf) {
	enabled = c.RateLimit.Enabled
	ttl = time.Duration(c.RateLimit.IdleTTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return enabled, ttl, c.RateLimit.Tenants
}

// PrefixOptions 返回前缀亲和目录参数，缺省项使用经过斟酌的默认值。
func (c *Config) PrefixOptions() (enabled bool, ttl time.Duration, maxInstances int) {
	enabled = c.Prefix.Enabled
	ttl = time.Duration(c.Prefix.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	maxInstances = c.Prefix.MaxInstancesPerPrefix
	if maxInstances <= 0 {
		maxInstances = 8
	}
	return
}

// BreakerSettings 返回熔断器配置，缺省项使用保守默认值。
func (c *Config) BreakerSettings() (failure, success int, cooldown time.Duration) {
	failure, success = c.Breaker.FailureThreshold, c.Breaker.SuccessThreshold
	if failure <= 0 {
		failure = 3
	}
	if success <= 0 {
		success = 2
	}
	cooldown = time.Duration(c.Breaker.CooldownMS) * time.Millisecond
	if cooldown <= 0 {
		cooldown = 10 * time.Second
	}
	return
}

// CollectorIntervals 返回采集周期，缺省项使用默认值。
func (c *Config) CollectorIntervals() (health, metrics time.Duration) {
	health = time.Duration(c.Collector.HealthIntervalMS) * time.Millisecond
	if health <= 0 {
		health = 3 * time.Second
	}
	metrics = time.Duration(c.Collector.MetricsIntervalMS) * time.Millisecond
	if metrics <= 0 {
		metrics = 5 * time.Second
	}
	return
}

// Model 按对外模型名查找模型配置。
func (c *Config) Model(name string) (*ModelConfig, bool) {
	for i := range c.Models {
		if c.Models[i].Name == name {
			return &c.Models[i], true
		}
	}
	return nil, false
}

// APIKeySet 返回密钥集合，便于 O(1) 校验。
func (c *Config) APIKeySet() map[string]struct{} {
	set := make(map[string]struct{}, len(c.Auth.APIKeys))
	for _, k := range c.Auth.APIKeys {
		if k != "" {
			set[k] = struct{}{}
		}
	}
	return set
}
