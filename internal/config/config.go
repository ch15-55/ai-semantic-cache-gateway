// --- 模块边界声明 ---
// 模块: M0 配置契约 (internal/config/)
// 职责 顶层配置契约与 YAML 加载。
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
	"os"
	"path/filepath"

	"maas-smart-gateway/internal/cache/bilingual"
	"maas-smart-gateway/internal/cache/guardpolicy"
	"regexp"
	"strings"
)

// envRefPattern 匹配普通、带默认值和必填的环境变量占位符。
var envRefPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([-?])([^}]*))?\}`)

// Config 是网关的完整配置树。
type Config struct {
	Profile   string         `yaml:"profile"`
	Gateway   GatewayConfig  `yaml:"gateway"`
	Server    ServerConfig   `yaml:"server"`
	Auth      AuthConfig     `yaml:"auth"`
	Models    []ModelConfig  `yaml:"models"`
	Logging   LoggingConfig  `yaml:"logging"`
	Cache     CacheConfig    `yaml:"cache"`
	Routing   RoutingConfig  `yaml:"routing"`
	Breaker   BreakerConf    `yaml:"breaker"`
	Collector CollectorConf  `yaml:"collector"`
	Prefix    PrefixConf     `yaml:"prefix"`
	Metrics   MetricsConf    `yaml:"metrics"`
	RateLimit RateLimitConf  `yaml:"rate_limit"`
	Upstream  UpstreamConf   `yaml:"upstream"`
	Retry     RetryConf      `yaml:"retry"`
	Budget    BudgetConfig   `yaml:"budget"`
	Security  SecurityConfig `yaml:"security"`
}

type GatewayMode string

const (
	GatewayBaseline   GatewayMode = "baseline"
	GatewayRouterOnly GatewayMode = "router_only"
	GatewayFull       GatewayMode = "full"
)

func (m GatewayMode) Valid() bool {
	return m == GatewayBaseline || m == GatewayRouterOnly || m == GatewayFull
}

type GatewayConfig struct {
	Mode           GatewayMode `yaml:"mode"`
	ModeReloadMS   int         `yaml:"mode_reload_ms"`
	MaxConcurrency int         `yaml:"max_concurrency"`
}

// RetryConf 控制跨节点重试。
//
// 重试是**放大器**：它能救回偶发失败，也能把局部故障放大成全局故障。
// 因此默认只开一次、只覆盖"后端明确表示自己不可用"的失败，
// 并且整体受预算约束。
type RetryConf struct {
	// FirstChunkTimeoutMS bounds streaming startup from dispatch to the first complete SSE event. Zero disables it.
	FirstChunkTimeoutMS int  `yaml:"first_chunk_timeout_ms"`
	RetryUpstream5xx    bool `yaml:"retry_upstream_5xx"`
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
	MaxConnsPerHost    int `yaml:"max_conns_per_host"`
	MaxConcurrentDials int `yaml:"max_concurrent_dials"`
	// UnencryptedHTTP2 requires HTTP/2 prior knowledge on each plain HTTP upstream.
	UnencryptedHTTP2 bool `yaml:"unencrypted_http2"`
}

// MetricsConf 是可观测配置。
type MetricsConf struct {
	ReasoningTTFTEnabled bool `yaml:"reasoning_ttft_enabled"`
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
	ObserveAssistantTurn bool         `yaml:"observe_assistant_turn"`
	BlockRunes           int          `yaml:"block_runes"`
	AdaptiveTTL          bool         `yaml:"adaptive_ttl"`
	KVEvents             KVEventsConf `yaml:"kv_events"`
	// Enabled 控制是否启用前缀亲和，省略时开启。
	Enabled *bool `yaml:"enabled"`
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

// RoutingServiceCurveTierNames 是 `routing.service_curve.baseline_*` 两个映射
// 允许的档位名（M7 的 `OutputClass.String()` 取值）。
//
// 为什么要在这里再写一份：M0 是纯数据模块，按依赖方向不能 import M7，
// 而"档位名写错 ⇒ 这个键谁都读不到"正是本项目反复出现的静默失效类缺陷
// （与本次 13 个 `cache.l3.*` 键同一个类）。因此这里用白名单**加载即失败**，
// 由 M12 的装配单测守住它与 M7 枚举逐字一致。
var RoutingServiceCurveTierNames = []string{"short", "medium", "long", "xlong"}

// BreakerConf 是熔断器阈值。
type BreakerConf struct {
	FailureThreshold int                `yaml:"failure_threshold"`
	SuccessThreshold int                `yaml:"success_threshold"`
	CooldownMS       int                `yaml:"cooldown_ms"`
	Outlier          BreakerOutlierConf `yaml:"outlier"`
}

type BreakerOutlierConf struct {
	WindowSeconds    int     `yaml:"window_seconds"`
	MinRequests      int     `yaml:"min_requests"`
	ErrorRate        float64 `yaml:"error_rate"`
	SlowRatio        float64 `yaml:"slow_ratio"`
	MinSlowTTFTMS    int     `yaml:"min_slow_ttft_ms"`
	SlowConfirmTicks int     `yaml:"slow_confirm_ticks"`
	MaxCooldownMS    int     `yaml:"max_cooldown_ms"`
	KeepOne          bool    `yaml:"keep_one"`
}

// CollectorConf 是健康探测与指标采集周期。
type CollectorConf struct {
	HealthIntervalMS          int  `yaml:"health_interval_ms"`
	MetricsIntervalMS         int  `yaml:"metrics_interval_ms"`
	RequireBackendPreflight   bool `yaml:"require_backend_preflight"`
	RequirePrefixCacheMetrics bool `yaml:"require_prefix_cache_metrics"`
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
	Protocols                 ProtocolsConfig `yaml:"protocols"`
	UnencryptedHTTP2          bool            `yaml:"unencrypted_http2"`
	HTTP2MaxConcurrentStreams int             `yaml:"http2_max_concurrent_streams"`
	Listen                    string          `yaml:"listen"`
	ReadHeaderTimeoutMS       int             `yaml:"read_header_timeout_ms"`
	ReadBodyTimeoutMS         int             `yaml:"read_body_timeout_ms"`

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
	ID          string       `yaml:"id"`
	URL         string       `yaml:"url"`
	Weight      int          `yaml:"weight"`
	Role        EndpointRole `yaml:"role,omitempty" json:"role,omitempty"`
	APIKey      string       `yaml:"api_key,omitempty" json:"-"`
	KVEventsURL string       `yaml:"kv_events_url,omitempty" json:"kv_events_url,omitempty"`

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

	return parseConfig([]byte(expanded), filepath.Dir(path))
}

// Parse decodes and validates a single YAML or JSON document.
func Parse(raw []byte) (*Config, error) {
	return parseConfig(raw, ".")
}

func parseConfig(raw []byte, base string) (*Config, error) {
	// Decode over the default so an explicit block_runes: 0 keeps whole-prefix mode.
	cfg := Config{
		Prefix:  PrefixConf{BlockRunes: 512, KVEvents: KVEventsConf{Mode: "sse"}},
		Routing: RoutingConfig{SoftPD: DefaultSoftPD(), DisaggregatedPD: DisaggregatedPDConfig{MinPromptTokens: 1024}},
	}
	if err := applyDeploymentProfile(raw, &cfg); err != nil {
		return nil, fmt.Errorf("解析部署预设失败: %w", err)
	}
	if err := decodeConfig(raw, &cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if l3 := cfg.Cache.L3; l3 != nil {
		if l3.BilingualLexiconFile != "" {
			path := l3.BilingualLexiconFile
			if !filepath.IsAbs(path) {
				path = filepath.Join(base, path)
			}
			lexicon, err := bilingual.LoadFile(path)
			if err != nil {
				return nil, fmt.Errorf("cache.l3.bilingual_lexicon_file: %w", err)
			}
			l3.bilingualLexicon = lexicon
		}
		l3.GuardMode = l3.GuardMode.Effective()
		if l3.DomainPolicyFile != "" {
			path := l3.DomainPolicyFile
			if !filepath.IsAbs(path) {
				path = filepath.Join(base, path)
			}
			policy, err := guardpolicy.LoadFile(path)
			if err != nil {
				return nil, fmt.Errorf("cache.l3.domain_policy_file: %w", err)
			}
			l3.domainPolicy = policy
		}
	}
	return &cfg, nil
}

// expandEnv 展开 ${VAR}、${VAR:-default} 和 ${VAR:?message}。
func expandEnv(s string) (string, error) {
	var missing []string
	var required []error
	out := envRefPattern.ReplaceAllStringFunc(s, func(m string) string {
		groups := envRefPattern.FindStringSubmatch(m)
		name, op, word := groups[1], groups[2], groups[3]
		v, ok := os.LookupEnv(name)
		if op == "?" && v == "" {
			if word == "" {
				word = name + " 未设置或为空"
			}
			required = append(required, errors.New(word))
			return ""
		}
		if ok {
			return v
		}
		if op == "-" {
			return word
		}
		missing = append(missing, name)
		return ""
	})
	if len(missing) > 0 {
		required = append(required, fmt.Errorf("配置引用了未设置的环境变量: %s", strings.Join(missing, ", ")))
	}
	if err := errors.Join(required...); err != nil {
		return "", err
	}
	return out, nil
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
