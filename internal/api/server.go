// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责 Server 装配、路由注册与进程入口。
//       本模块是唯一对外暴露 HTTP 面的地方。
// 允许修改: 本文件、internal/api/ 下的文件。
// 禁止修改: 其他模块不得注册路由；错误码、响应头、缓存状态语义属对外契约。
// 接口文档: docs/interfaces/api.md
// 改接口时必须同步: docs/interfaces/api.md
// ---

// Package api 实现接入层：路由注册、鉴权、请求解析与转发编排。
package api

import (
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/budget"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/ratelimit"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// defaultMaxRequestBody 是允许的最大请求体（8 MiB），作为兜底默认值。
// 长上下文请求体通常远小于此值，超过即视为异常请求。
//
// 只有在 server.max_request_body_bytes 未配置（<= 0）时才使用本值。
const defaultMaxRequestBody = 8 << 20

// maxRequestBody 返回本次请求生效的请求体上限（字节）。
//
// 语义与 M0 的约定一致：<= 0 视为未配置，回落 defaultMaxRequestBody，
// 因此不写该键的旧配置行为与新增该键之前逐位一致。
// 每次都读当前配置快照，/admin/reload 换入新值后立即生效。
func (s *Server) maxRequestBody() int64 {
	if cfg := s.cfg.Load(); cfg != nil && cfg.Server.MaxRequestBodyBytes > 0 {
		return int64(cfg.Server.MaxRequestBodyBytes)
	}
	return defaultMaxRequestBody
}

// statusClientClosedRequest 是 Nginx 约定的"客户端提前关闭连接"状态码。
// 它不是 HTTP 标准码，但已成为业界事实标准，用于把"用户取消"从
// 真正的服务端错误中区分出来，避免污染错误率指标。
const statusClientClosedRequest = 499

// errJoinAborted 表示缓存 leader 在拿到结果之前就离开了请求路径
// （选点失败、请求体改写失败、上游 4xx、客户端取消等）。
//
// 它只用于唤醒等待者，不会写进缓存，也不会广播给等待者作为结果——
// 等待者收到它之后会走 JoinNotApplicable 路径自行请求后端。
var errJoinAborted = errors.New("缓存 leader 提前终止（未取得结果）")

// Server 承载网关的 HTTP 接入层。
type Server struct {
	mode        atomic.Pointer[config.GatewayMode]
	globalSlots chan struct{}
	cfg         atomic.Pointer[config.Config]
	keys        apiKeyHashes
	anonOK      bool
	// adminKeys 是管理接口（/admin/*）专用密钥，与业务密钥分离。
	//
	// allowAdminWithAPIKey 决定"没配 admin_api_keys 时是否回落到业务密钥"，
	// 默认 false：管理接口能改路由拓扑，默认放行等于把权限提升藏进默认值里。
	adminKeys            apiKeyHashes
	allowAdminWithAPIKey bool

	// keyTenants 把 API Key 映射到租户标识；trustedProxies 是可信代理地址。
	//
	// 两者共同决定"租户标识从哪来"（见 principalFromRequest）：
	// 显式映射优先，其次只在来自可信代理时才采信请求头，
	// 否则由密钥哈希派生。调用方**不能**自行声明租户。
	keyTenants     map[string]string
	trustedProxies []string
	// identityMu 保护上面两个字段的热更新（/admin/reload 会重写它们）。
	identityMu sync.RWMutex

	log      *accesslog.Logger
	adapter  backend.Adapter
	selector routing.Selector
	cands    atomic.Pointer[map[string][]routing.Candidate]
	started  time.Time

	// P1：治理层与调度层。selector 为 nil 时回退到 candidates + selector 的
	// P0 路径，使得接入层可以独立测试，也便于做调度策略的 A/B 对照。
	reg      *registry.Registry
	sched    *routing.Scheduler
	breakers registry.BreakerConfig

	// P2：多级缓存编排器。为 nil 时表示缓存未启用。
	cache *cache.Orchestrator

	// P3：前缀亲和目录。为 nil 时表示未启用。
	affinity *affinityProvider

	// P4：可观测与限流。
	metrics *metrics.Metrics
	limiter *ratelimit.Limiter

	// stats 是周期采集器（由 NewStatsCollector 在装配时挂上）。
	//
	// 请求路径需要它来喂**纯解码 TPOT 的滚动窗口**：P95 / P99 两个 Gauge
	// 必须在采集周期上重算（排序不能落进请求路径），而样本只有在请求
	// 结束时才知道。没有这条引用时，分位数就只能靠 Prometheus 侧的
	// histogram_quantile 算——那对"当场引用的一个数"是不够的，
	// 而任务书 §七 明确要求这两个量**独立**存在。
	//
	// 为 nil 时（单元测试、未启用采集）整条喂样本的逻辑被跳过，
	// 直方图 `decode_tpot_seconds` 不受影响。
	stats *StatsCollector

	// 跨节点重试预算。为 nil 表示重试未启用。
	retryBudget *retryBudget

	// 累计请求数，供 /metrics 的 gauge 与自检使用。
	requests atomic.Int64
	missTail *MissTail
	flow     flowAccount

	// phaseStats 是请求级分段归因的有界样本缓冲。为 nil 表示未启用。
	//
	// 与 missTail 分开：分段归因覆盖全部请求（含缓存命中），
	// missTail 只收未命中请求。
	phaseStats *phaseStats

	// acceptTiming 是 Accept 返回之前的入口观测层。为 nil 表示未启用。
	//
	// 与 phaseStats 分开：phaseStats 观测**请求**在网关内的时间构成，
	// acceptTiming 观测**连接**在被应用取走之前的窗口——
	// 后者不要求连接上真的发生过请求。
	acceptTiming *AcceptTiming

	// configPath 是启动时使用的配置文件路径，供 /admin/reload 热加载模型拓扑。
	//
	// 为什么不放在 New 的参数里：多数调用方（例如单元测试）并不需要
	// 热加载能力，不该被迫传一个路径。由 main 在装配时调用 SetConfigPath。
	configPath string
	// Serialize topology changes across registry, cache fences and config views.
	topologyMu sync.RWMutex
	generation uint64
	pii        *piiRedactor
	budget     *budget.Tracker
	toolPolicy *config.CachePolicyConfig
}

// New 创建接入层。
func New(cfg *config.Config, log *accesslog.Logger, adapter backend.Adapter, selector routing.Selector) *Server {
	s := &Server{
		log:        log,
		adapter:    adapter,
		selector:   selector,
		started:    time.Now(),
		generation: 1,
		pii:        newPIIRedactor(cfg.Security.PIIRedaction, nil),
		budget:     budget.New(cfg.Budget),
	}
	s.keys = hashAPIKeys(cfg.APIKeySet())
	s.anonOK = cfg.Auth.AllowAnonymous
	s.adminKeys = hashAPIKeys(cfg.AdminKeySet())
	s.allowAdminWithAPIKey = cfg.Auth.AllowAdminWithAPIKey
	s.keyTenants = cfg.KeyTenantMap()
	s.trustedProxies = append([]string(nil), cfg.Auth.TrustedProxies...)
	if retryEnabled, ratio, burst := cfg.RetrySettings(); retryEnabled {
		s.retryBudget = newRetryBudget(ratio, burst)
	}
	s.cfg.Store(cfg)
	if cfg.Gateway.Mode.Valid() {
		s.SetGatewayMode(cfg.Gateway.Mode)
	}
	if cfg.Gateway.MaxConcurrency > 0 {
		s.globalSlots = make(chan struct{}, cfg.Gateway.MaxConcurrency)
	}
	s.rebuildCandidates(cfg)
	if cfg.Metrics.MissTail.Enabled {
		s.missTail = newMissTail(cfg.Metrics.MissTail.Capacity, time.Duration(cfg.Metrics.MissTail.WindowMS)*time.Millisecond, cfg.Metrics.MissTail.SlowFraction)
	}
	if cfg.Metrics.LatencyPhases.Enabled {
		s.phaseStats = newPhaseStats(cfg.Metrics.LatencyPhases.Capacity, cfg.Metrics.LatencyPhases.SlowFraction)
	}
	if cfg.Metrics.AcceptTiming.Enabled {
		s.acceptTiming = NewAcceptTiming(
			cfg.Metrics.AcceptTiming.EffectiveCapacity(),
			cfg.Metrics.AcceptTiming.EffectiveBacklogSampleInterval(),
		)
	}
	return s
}

// AcceptTiming 返回 Accept 前窗口观测器（未启用时返回 nil）。
//
// 由 M12 装配到监听器上：监听器必须由装配层创建并交给 http.Server.Serve，
// 否则拿不到「Accept 返回之前」的那段窗口。
func (s *Server) AcceptTiming() *AcceptTiming { return s.acceptTiming }

// EnableScheduler 启用 P1 的两阶段动态调度，替代 P0 的加权轮询。
//
// 采用"注入"而非"构造时依赖"的方式，好处是：
//   - 接入层的单元测试不需要构造注册中心与采集器；
//   - 可以在压测中通过开关对比"轮询基线"与"动态调度"的效果，
//     这正是证明算法先进性所必需的消融实验手段。
func (s *Server) EnableScheduler(reg *registry.Registry, sched *routing.Scheduler, breakers registry.BreakerConfig) {
	s.reg = reg
	s.sched = sched
	s.breakers = breakers
	if sched != nil {
		sched.SetTopologyGate(&s.topologyMu)
	}
}

// Registry 返回注册中心（未启用时返回 nil）。
func (s *Server) Registry() *registry.Registry { return s.reg }

// Scheduler 返回调度器（未启用时返回 nil）。
func (s *Server) Scheduler() *routing.Scheduler { return s.sched }

// EnableCache 启用多级缓存。
func (s *Server) EnableCache(o *cache.Orchestrator) { s.cache = o }

// Cache 返回缓存编排器（未启用时返回 nil）。
func (s *Server) Cache() *cache.Orchestrator { return s.cache }

// EnablePrefixAffinity 启用前缀亲和，并把它注入调度器的成本函数。
//
// 必须在 EnableScheduler 之后调用：亲和度是通过调度器的 AffinityProvider
// 接口生效的，没有调度器时亲和无处可用。
func (s *Server) EnablePrefixAffinity(dir *prefix.Directory) {
	if dir == nil {
		return
	}
	s.affinity = newAffinityProvider(dir)
	if s.sched != nil {
		s.sched.SetAffinityProvider(s.affinity)
	}
}

// Affinity 返回亲和适配器（未启用时返回 nil）。
func (s *Server) Affinity() *affinityProvider { return s.affinity }

// EnableMetrics 启用 Prometheus 指标。
func (s *Server) EnableMetrics(m *metrics.Metrics) {
	s.metrics = m
	if s.pii != nil {
		s.pii.metrics = m
	}
	if m != nil {
		m.Governance.Generation.Set(float64(s.generation))
	}
}

// Metrics 返回指标收集器（未启用时返回 nil）。
func (s *Server) Metrics() *metrics.Metrics { return s.metrics }

// EnableRateLimit 启用租户级限流。
func (s *Server) EnableRateLimit(l *ratelimit.Limiter) { s.limiter = l }

// Limiter 返回限流器（未启用时返回 nil）。
func (s *Server) Limiter() *ratelimit.Limiter { return s.limiter }

// rebuildCandidates 预计算每个模型的候选实例列表，避免每请求重复分配。
func (s *Server) rebuildCandidates(cfg *config.Config) {
	m := make(map[string][]routing.Candidate, len(cfg.Models))
	for i := range cfg.Models {
		m[cfg.Models[i].Name] = routing.CandidatesFrom(&cfg.Models[i])
	}
	s.cands.Store(&m)
}

// Handler 返回完整的路由表。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.handleChatCompletions)
	s.registerProtocolRoutes(mux)
	s.registerToolResultRoutes(mux)
	mux.HandleFunc("/v1/models", s.handleListModels)
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/debug/instances", s.handleDebugInstances)
	mux.HandleFunc("/debug/cache", s.handleDebugCache)
	mux.HandleFunc("/debug/miss-tail", s.handleMissTail)
	mux.HandleFunc("/debug/latency-phases", s.handleLatencyPhases)
	mux.HandleFunc("/debug/accept-timing", s.handleAcceptTiming)
	mux.HandleFunc("/debug/pressure", s.handlePressure)
	// The fixture route is present only for explicitly opted-in, loopback test
	// instances. It is never enabled by normal Gateway configuration.
	if os.Getenv("MAAS_GATEWAY_ENABLE_TEST_CACHE_FIXTURE") == "1" {
		mux.HandleFunc("/__test/cache/seed", s.handleTestCacheSeed)
	}
	mux.HandleFunc("/debug/affinity", s.handleDebugAffinity)
	mux.HandleFunc("/debug/ratelimit", s.handleDebugRateLimit)
	// 运行时模型管理：注册 / 摘除 / 热加载（见 admin_models.go）
	mux.HandleFunc("/admin/models", s.handleAdminModels)
	mux.HandleFunc("/admin/reload", s.handleAdminReload)
	mux.HandleFunc("/admin/config/reload", s.handleConfigReload)
	mux.HandleFunc("/admin/budget", s.handleBudget)
	mux.HandleFunc("/admin/cache/invalidate-tags", s.handleInvalidateTags)
	if s.kvEvents().PushEnabled() {
		mux.HandleFunc("/admin/kv-events", s.handleAdminKVEvents)
	}
	if s.metrics != nil {
		// /metrics 不做业务鉴权：Prometheus 抓取通常来自集群内部，
		// 且标准实践是网络层隔离而非应用层鉴权。
		// 若部署在公网，应在反向代理层限制该路径。
		mux.Handle("/metrics", s.metrics.Handler())
	}

	// pprof 诊断端点，走与 /debug/* 相同的鉴权。
	//
	// 为什么必须提供：长稳测试中出现了"极少数请求永久挂起"的现象——
	// 网关侧的实例在途计数显示接近 0，而客户端侧有上百个请求没有返回。
	// 这类"请求卡在某个调用里"的问题，**只有 goroutine 栈能直接回答**
	// "卡在哪一行"，靠日志与指标只能猜。补上这个端点后，
	// 同类问题从"需要数小时推断"变成"抓一次栈就能定位"。
	//
	// 安全性：挂在 /debug/ 下并复用同一套鉴权，且不影响业务路由。
	mux.HandleFunc("/debug/pprof/", s.handlePprof)
	mux.HandleFunc("/debug/pprof/cmdline", s.handlePprof)
	mux.HandleFunc("/debug/pprof/profile", s.handlePprof)
	mux.HandleFunc("/debug/pprof/symbol", s.handlePprof)
	mux.HandleFunc("/debug/pprof/trace", s.handlePprof)

	return mux
}

// errQueueWaitTimeout 表示请求在网关队列里等到了等待上限仍未获得派发机会。
//
// 单独定义一个网关内部的哨兵错误而不是直接复用 context.DeadlineExceeded：
// 后者还可能来自请求自身的 context（调用方设了更短的超时），两者的处置
// 不同——前者是 503（后端过载），后者应当按客户端取消（499）处理。
// 混在一起会把"后端撑不住"记成"客户端跑了"，污染错误率指标。
var errQueueWaitTimeout = errors.New("网关排队等待超时")

// ---- request_id 生成 ----

var requestCounter uint64

// PrintStartupBanner 在启动时打印关键配置摘要，便于现场排障。
func PrintStartupBanner(cfg *config.Config, addr string) {
	var b strings.Builder
	b.WriteString("RouteCache Gateway 启动\n")
	b.WriteString("  监听地址: " + addr + "\n")
	b.WriteString("  已注册模型:\n")
	for _, m := range cfg.Models {
		b.WriteString("    - " + m.Name + " -> backend=" + m.BackendModel +
			" 实例数=" + strconv.Itoa(len(m.Endpoints)) + "\n")
	}
	b.WriteString("  鉴权: ")
	if len(cfg.Auth.APIKeys) == 0 && cfg.Auth.AllowAnonymous {
		b.WriteString("未启用（允许匿名，仅限本地调试）\n")
	} else {
		b.WriteString("已启用，密钥数=" + strconv.Itoa(len(cfg.Auth.APIKeys)) + "\n")
	}
	b.WriteString("  缓存: ")
	if cfg.Cache.Enabled {
		b.WriteString("已启用\n")
	} else {
		b.WriteString("未启用（P2 阶段接入）\n")
	}
	_, _ = os.Stdout.WriteString(b.String())
}
