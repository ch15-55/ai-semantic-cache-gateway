// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: HTTP 路由注册、鉴权、请求解析、上下游转发编排、流式透传、重试与缓存编排。
//       本模块是唯一对外暴露 HTTP 面的地方。
// 允许修改: 本文件、internal/api/ 下的文件。
// 禁止修改: 其他模块不得注册路由；错误码、响应头、缓存状态语义属对外契约。
// 接口文档: docs/interfaces/api.md
// 改接口时必须同步: docs/interfaces/api.md
// ---

// Package api 实现接入层：路由注册、鉴权、请求解析与转发编排。
package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	// pprof 注册在 /debug/pprof 下并复用同一套鉴权，
	// 用于定位"请求卡在某个调用里"这类只有栈能回答的问题。
	"net/http/pprof"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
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
	cfg    atomic.Pointer[config.Config]
	keys   map[string]struct{}
	anonOK bool
	// adminKeys 是管理接口（/admin/*）专用密钥，与业务密钥分离。
	//
	// allowAdminWithAPIKey 决定"没配 admin_api_keys 时是否回落到业务密钥"，
	// 默认 false：管理接口能改路由拓扑，默认放行等于把权限提升藏进默认值里。
	adminKeys            map[string]struct{}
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
	topologyMu sync.Mutex
}

// New 创建接入层。
func New(cfg *config.Config, log *accesslog.Logger, adapter backend.Adapter, selector routing.Selector) *Server {
	s := &Server{
		log:      log,
		adapter:  adapter,
		selector: selector,
		started:  time.Now(),
	}
	s.keys = cfg.APIKeySet()
	s.anonOK = cfg.Auth.AllowAnonymous
	s.adminKeys = cfg.AdminKeySet()
	s.allowAdminWithAPIKey = cfg.Auth.AllowAdminWithAPIKey
	s.keyTenants = cfg.KeyTenantMap()
	s.trustedProxies = append([]string(nil), cfg.Auth.TrustedProxies...)
	if retryEnabled, ratio, burst := cfg.RetrySettings(); retryEnabled {
		s.retryBudget = newRetryBudget(ratio, burst)
	}
	s.cfg.Store(cfg)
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
func (s *Server) EnableMetrics(m *metrics.Metrics) { s.metrics = m }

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

// handlePprof 在鉴权之后把请求转交给标准 pprof 处理器。
//
// 不能直接把 pprof 处理器挂到 mux 上：那样会绕过鉴权，
// 把 goroutine 栈、堆信息、甚至 CPU profile 暴露给任何能访问端口的人
// ——这些内容包含内存地址与调用链，属于敏感信息。
func (s *Server) handlePprof(w http.ResponseWriter, r *http.Request) {
	// pprof 会导出 goroutine 栈、堆摘要与 CPU profile——它们包含内存地址
	// 与完整调用链，属于敏感信息。因此不能只验业务密钥：否则任意租户
	// 都能抓走整个进程的运行态。改用管理密钥。
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	switch strings.TrimPrefix(r.URL.Path, "/debug/pprof/") {
	case "cmdline":
		pprof.Cmdline(w, r)
	case "profile":
		pprof.Profile(w, r)
	case "symbol":
		pprof.Symbol(w, r)
	case "trace":
		pprof.Trace(w, r)
	default:
		pprof.Index(w, r)
	}
}

// handleDebugRateLimit 暴露限流统计。
func (s *Server) handleDebugRateLimit(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.limiter == nil {
		writeJSON(w, map[string]any{"enabled": false, "note": "限流未启用"})
		return
	}
	writeJSON(w, s.limiter.Stats())
}

// handleDebugAffinity 暴露前缀亲和目录的运行状态。
//
// 这个接口对调优很关键：亲和收益有多少、命中率多高、有多少记录因实例
// 下线或过期被清除，都直接决定"Prefix Cache 这条优化路径是否真的在起作用"。
// 只看端到端延迟无法区分"亲和生效但收益小"与"亲和根本没命中"。
func (s *Server) handleDebugAffinity(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.affinity == nil {
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "前缀亲和未启用（配置 prefix.enabled=false 或未启用动态调度）",
		})
		return
	}
	writeJSON(w, map[string]any{
		"enabled": true,
		"stats":   s.affinity.Stats(),
	})
}

// handleDebugCache 暴露缓存的运行统计。
//
// 分开暴露各层统计（而不是只给一个总命中率）是刻意的：L1 命中与 L2 命中
// 的含义完全不同——L1 命中说明本进程热点集中，L2 命中说明跨副本有共享价值。
// 只给总命中率会让"该不该上 Redis"这类决策失去依据。
//
// 支持 POST /debug/cache?action=reset 清空缓存。
// 这是对照实验的基础设施：每一轮压测必须从同一状态开始，
// 否则前一轮遗留的条目会让后一轮的命中率虚高、两轮不可比。
func (s *Server) handleDebugCache(w http.ResponseWriter, r *http.Request) {
	// 清空缓存是修改全局状态的写操作：它影响**所有**租户的命中率，
	// 因此必须走管理密钥。只验业务密钥时，任意租户都能反复清空
	// 全体租户的缓存，把一个诊断接口变成跨租户的性能 DoS。
	// 只读视图不改变任何状态，仍走业务密钥。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if err := s.authorizeAdmin(r); err != nil {
			WriteError(w, err)
			return
		}
	} else if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")

	// 重置缓存内容（清空条目 + 清零统计）。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if s.cache == nil {
			writeJSON(w, map[string]any{"ok": false, "note": "缓存未启用"})
			return
		}
		s.cache.Reset()
		if s.affinity != nil {
			// 亲和目录也必须清空：它记录"哪个前缀在哪个实例上出现过"，
			// 若不清空，清缓存后的第一批请求仍会被引向旧实例，
			// 而那里的 KV 其实已经失效了。
			s.affinity.Clear()
		}
		writeJSON(w, map[string]any{
			"ok":   true,
			"note": "缓存已清空，统计已重置",
		})
		return
	}

	if s.cache == nil {
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "缓存未启用（配置 cache.enabled=false）",
		})
		return
	}
	writeJSON(w, s.cache.Stats())
}

// ---------------------------------------------------------------- 业务接口

// chatRequest 是接入层需要读取的请求字段。
// 其余字段不解析、不丢弃，通过原始字节透传，保证业务无感。
type chatRequest struct {
	Model    string          `json:"model"`
	Messages json.RawMessage `json:"messages"`
	Stream   bool            `json:"stream"`
}

// l3QueryBudget 返回 L3 查询的时间预算（来自既有的 `cache.l3.query_budget_ms`，
// **不新增任何配置键**）。
//
// # 它为什么存在
//
// M8 的 L3 预算门（`semanticCache.admitStage2`）按"**父上下文**的剩余 deadline
// 小于 `cache.l3.min_stage2_budget_ms`"决定跳过第二阶段。修前 M11 传进去的是
// 没有任何 deadline 的请求上下文，因此那道门**结构上不可能触发**（实测
// `parent.Deadline() ok=false`）——"配置被接受、被校验、从未生效"的又一实例。
// 本函数给出该截止时刻的**唯一**时间基准：请求起点 + 本值。
//
// # 为什么返回 0 表示"不装 deadline"
//
// L3 未启用、未配置或配置为 0 时**不改变任何行为**（与引入本项之前逐位一致），
// 这也让"关掉这个机制"有一个不需要新增键的出口。
// l3LookupBudget is the caller deadline for one semantic lookup.
// sync_budget_ms, when set, covers slot wait, stage 1, embedding, search and rerank.
// Zero keeps the existing query_budget_ms behavior.
func (s *Server) l3LookupBudget(cfg *config.Config) time.Duration {
	if s == nil || cfg == nil || cfg.Cache.L3 == nil || !cfg.Cache.L3.Enabled {
		return 0
	}
	if cfg.Cache.L3.CompleteLookup {
		return 0
	}
	if ms := cfg.Cache.L3.SyncBudgetMS; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return s.l3QueryBudget(cfg)
}

func (s *Server) l3QueryBudget(cfg *config.Config) time.Duration {
	if s == nil || cfg == nil || cfg.Cache.L3 == nil || !cfg.Cache.L3.Enabled {
		return 0
	}
	if ms := cfg.Cache.L3.QueryBudgetMS; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

// l3CallContext keeps preprocessing outside the L3 budget while preserving
// earlier caller deadlines and cancellation. A disabled budget adds no context.
func l3CallContext(parent context.Context, started time.Time, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return parent, func() {}
	}
	return context.WithDeadline(parent, started.Add(budget))
}

// handleChatCompletions 是核心转发入口。
func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	s.flow.offered.Add(1)
	start := time.Now()
	requestID := newRequestID()

	fields := map[string]any{
		"request_id": requestID,
		"path":       r.URL.Path,
		"client_ip":  clientIP(r),
	}
	if raw := r.Header.Get("X-Client-Ready-Unix-Nano"); raw != "" {
		if ns, err := strconv.ParseInt(raw, 10, 64); err == nil && ns > 0 {
			fields["ingress_ms"] = float64(start.Sub(time.Unix(0, ns)).Microseconds()) / 1000
		}
	}
	if raw := r.Header.Get("X-Trace-Index"); raw != "" {
		if traceIndex, err := strconv.Atoi(raw); err == nil && traceIndex >= 0 {
			fields["trace_index"] = traceIndex
		}
	}

	// 分段归因时间线：只打**事件时刻**，相减统一在请求结束时做。
	//
	// 挂在 fields 上而不是层层传参，是因为请求路径上已经有十几处在传递
	// fields；再加一个参数会让每一次函数签名变更都变成破坏性改动。
	// 该键在 logAccess 里被取出并删除，不会进入访问日志。
	//
	// observeIngressTiming 负责写「连接侧」的入口窗口字段
	// （active→handler、accept→active 以及 Accept 侧字段）。
	// 它内部对「没有安装连接 hooks」是空操作，因此单独打开
	// Accept 前观测（latency_phases 关闭）时也能拿到那组字段。
	if s.phaseStats != nil || s.acceptTiming != nil {
		observeIngressTiming(r, start, fields)
	}
	if s.phaseStats != nil {
		fields[phaseTimelineField] = newPhaseTimeline(start)
		fields[scalarObservationField] = &scalarObservation{origin: start}
		fields["handler_enter_unix_ns"] = start.UnixNano()
	}
	if s.reg.CapacityObserverEnabled() {
		observation := scalarObservationOf(fields)
		if observation == nil {
			observation = &scalarObservation{origin: start}
			fields[scalarObservationField] = observation
		}
		observation.capacityEnabled = true
	}

	if r.Method != http.MethodPost {
		fields["status"] = http.StatusMethodNotAllowed
		s.writeErr(w, requestID, &APIError{
			Message: "仅支持 POST 方法。",
			Type:    ErrTypeInvalidRequest,
			Code:    "method_not_allowed",
		})
		s.logAccess(fields, start)
		return
	}

	// 鉴权必须在读取请求体之前完成，避免为非法请求消耗 IO。
	if err := s.authorize(r); err != nil {
		fields["status"] = err.HTTPStatus()
		s.writeErr(w, requestID, err)
		s.logAccess(fields, start)
		return
	}

	// 限流放在鉴权之后：只有通过鉴权的请求才占用配额。
	//
	// 若放在鉴权之前，攻击者可以用无效密钥刷满配额，把合法租户挡在门外——
	// 限流器反而成了拒绝服务的放大器。
	principal := s.principalFromRequest(r)
	tenant := principal.TenantID
	if s.limiter != nil && s.limiter.Enabled() {
		verdict := s.limiter.Acquire(tenant)
		if !verdict.Allowed {
			if s.metrics != nil {
				s.metrics.RecordRateLimited(tenant, verdict.Dimension)
			}
			// 这里**不能**调用 Release：Acquire 在每一条拒绝路径上
			// 都已经自行回滚了它占用的名额（见 limiter.go 中 global
			// 并发与租户并发两个拒绝分支）。再 Release 一次会让全局
			// 在途计数多减 1，连续被拒即可把它压到负数，全局并发上限
			// 随即失效——限流器反而成了绕过限流的手段。
			//
			// 也不在这里加"计数不小于 0"的钳制：那只是把计数错误
			// 掩盖成看起来正常的数字，泄漏照旧发生。Release 只在
			// 下面 Allowed=true 的分支里调用一次。
			retryAfter := verdict.RetryAfter
			if retryAfter < time.Second {
				retryAfter = time.Second
			}
			w.Header().Set("Retry-After", strconv.Itoa(int(retryAfter.Seconds())+1))

			fields["status"] = http.StatusTooManyRequests
			fields["rate_limit_dimension"] = verdict.Dimension
			fields["tenant"] = tenant
			s.writeErr(w, requestID, &APIError{
				Message: "请求超出配额（维度: " + verdict.Dimension + "，限额: " +
					strconv.Itoa(verdict.Limit) + "）。请稍后重试。",
				Type: ErrTypeRateLimit,
				Code: "rate_limit_exceeded",
			})
			s.logAccess(fields, start)
			return
		}
		defer s.limiter.Release(tenant)
		fields["tenant"] = tenant
	}

	// 鉴权与限流段结束。
	phaseTimelineOf(fields).markAuthDone(time.Now())

	s.requests.Add(1)
	if s.metrics != nil {
		// 在途计数必须在整个请求处理期间保持，因此用 defer 递减。
		// 它是判断"网关自身是否成为瓶颈"的关键指标。
		s.metrics.InflightRequests.Inc()
		defer s.metrics.InflightRequests.Dec()
	}

	// ---------- panic 兜底 ----------
	//
	// 这是整个 M11 里**唯一**的 recover()。它存在的理由有两条，都与
	// 「一次 panic 不能被记成一次正常的失败」有关：
	//
	//  1. **在途槽位**：`inst.OnRequestStart()` 之后若发生 panic，没有任何
	//     配对释放 ⇒ 该实例的在途计数永久 +1。后果不是"这一次请求错了"，
	//     而是"这个健康的实例从此被调度器与准入门无理由跳过"——
	//     一处 panic 污染的是全局选点。凭据的 release 修的是这一条。
	//  2. **可观测量**：不 recover 时 panic 会一路冒到 net/http 的
	//     connection handler，客户端收到一个没有正文的断连，而在指标上
	//     这次请求既不计失败也不计成功——错误率因此系统性偏低，
	//     而"监控偏低比偏高更危险"（它会掩盖真实故障）。
	//
	// 注意它**不吞掉 panic 的语义**：记录一条 error 级日志 + 计一次 500，
	// 不重新抛出（重新抛出会让连接被直接断开，客户端拿不到任何响应）。
	w, responseState := trackResponseCommit(w)
	guard := &inflightTicket{}
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		guard.release()
		fields["status"] = http.StatusInternalServerError
		// A panic value may contain a prompt or credential from a dependency.
		fields["error"] = "request handler panic"
		fields["panic_type"] = fmt.Sprintf("%T", rec)
		fields["terminal"] = "panic"
		if !responseState.committed {
			s.writeErr(w, requestID, ErrGatewayInternal("request handler failed"))
		}
		if s.metrics != nil {
			// 走**标准的终止计数**：panic 在指标上必须表现为一次 500，
			// 否则错误率会系统性偏低。不用任何"专用计数器"——
			// 专用计数器会让它从 requests_total{status="500"} 里消失，
			// 而错误率正是告警读的那一条。
			s.recordRequestMetrics(fields, start)
		}
		s.logAccess(fields, start)
	}()

	maxBody := s.maxRequestBody()
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, &APIError{
			Message: "读取请求体失败: " + err.Error(),
			Type:    ErrTypeInvalidRequest,
			Code:    "read_body_failed",
		})
		s.logAccess(fields, start)
		return
	}
	if int64(len(body)) > maxBody {
		fields["status"] = ErrBodyTooLarge(maxBody).HTTPStatus()
		s.writeErr(w, requestID, ErrBodyTooLarge(maxBody))
		s.logAccess(fields, start)
		return
	}
	if (s.cache != nil && s.cache.Enabled()) || s.affinity != nil {
		defer forgetNormalizedMessages(body)
	}

	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrBadJSON(err.Error()))
		s.logAccess(fields, start)
		return
	}
	fields["stream"] = req.Stream

	if req.Model == "" {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrMissingParam("model"))
		s.logAccess(fields, start)
		return
	}

	// 读体与解析段结束。
	phaseTimelineOf(fields).markParseDone(time.Now())
	if len(req.Messages) == 0 || string(req.Messages) == "null" {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrMissingParam("messages"))
		s.logAccess(fields, start)
		return
	}

	cfg := s.cfg.Load()
	modelCfg, ok := cfg.Model(req.Model)
	if !ok {
		fields["status"] = http.StatusNotFound
		s.writeErr(w, requestID, ErrModelNotFound(req.Model))
		s.logAccess(fields, start)
		return
	}
	// Unrecognized model names are client-controlled and must never create
	// persistent Prometheus label series (including rejected requests).
	fields["model"] = req.Model
	if s.metrics != nil {
		s.metrics.RequestBodyBytes.WithLabelValues(req.Model).Observe(float64(len(body)))
	}

	// 把 request_id 注入 context：既用于上游透传，也用于后续链路追踪。
	ctx := backend.WithRequestID(r.Context(), requestID)

	// 响应头回传 request_id，便于客户端与评审复现定位。
	w.Header().Set("X-Request-Id", requestID)

	// ---------- 缓存查询 ----------
	// 顺序很关键：缓存查询放在调度之前。
	// 命中时完全不需要调度器介入，也就不必消耗后端信号；若先选点，
	// 缓存命中就白做了一次调度计算，还会因在途计数增减污染负载信号。
	var (
		cacheKey              cache.Key
		cacheState            = cacheStatusDisabled
		bypassOnly            bool
		joinHandle            *cache.JoinHandle
		liveSub               *cache.LiveSubscription
		liveMode              bool
		semanticIn            cache.SemanticInput
		semanticLookup        cache.SemanticLookupResult
		semanticAbandoned     bool
		overlap               semanticExecution
		stagedDispatch        func() (string, bool)
		finishPendingSemantic func() bool
		releaseOverlapWork    func()
		actualDoFailure       bool
		actualDoStatus        int
		actualDoError         error
		resp                  *backend.Response
		sendErr               error
		adapterCalled         bool
		endpointID            string
		endpointURL           string
		decision              *routing.Decision
		inst                  *registry.Instance
		lease                 *routing.Lease
	)
	closeCurrentResponse := func() {
		if resp != nil {
			resp.Close()
			resp = nil
			if overlap != nil {
				fields["semantic_overlap_response_close_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
		}
	}
	if s.cache != nil && s.cache.Enabled() {
		lookup, lerr := s.buildLookup(req.Model, modelCfg, body, req, r)
		// 精确缓存查询段结束（含 L1/L2 命中判定）。
		phaseTimelineOf(fields).markCacheExactDone(time.Now())
		if lerr == nil {
			cacheKey = lookup.Key
			bypassOnly = lookup.Decision.BypassOnly
			if s.cache.SemanticEnabled() {
				semanticIn = cache.SemanticInputFromKeyInput(lookup.Input)
			}
			switch {
			case lookup.Hit:
				cacheState = cacheStatusHit
				s.recordCacheHit(fields, lookup, start, w, requestID, req.Stream, "STORED_HIT")
				return
			case !lookup.Cacheable:
				cacheState = cacheStatusBypass
				fields["cache_reason"] = lookup.Decision.Reason
			default:
				cacheState = cacheStatusMiss
				// L3 is intentionally evaluated only after an exact miss. A
				// semantic dependency failure is failure-open and does not alter
				// the ordinary L1/L2 miss path.
				staged := cfg.Cache.L3 != nil && cfg.Cache.L3.ExecutionCore == "staged"
				modular := cfg.Cache.L3 != nil && (cfg.Cache.L3.ExecutionCore == "modular" || staged)
				completeLookup := cfg.Cache.L3 != nil && cfg.Cache.L3.CompleteLookup
				overlapEligible := !completeLookup && req.Stream && s.cache.SemanticEnabled() && cfg.Cache.L3 != nil &&
					(cfg.Cache.L3.OverlapUpstream || modular) && cfg.Cache.SingleflightSettings().DeliveryMode != "live_fanout"
				joinBeforeLookup := overlapEligible || (completeLookup && req.Stream && s.cache.SemanticEnabled() && cfg.Cache.SingleflightSettings().DeliveryMode != "live_fanout")
				if joinBeforeLookup {
					var handled bool
					joinHandle, handled = s.overlapJoin(ctx, lookup, fields, w, requestID, start)
					if handled {
						return
					}
					if joinHandle != nil {
						defer func() { joinHandle.Fail(errJoinAborted) }()
					}
				}
				semanticStarted := time.Now()
				semanticIn.DeliveryContext = r.Context()
				// Budget only this semantic lookup. Body reads and the exact-cache
				// path must not expire it before any semantic work has started.
				// The original request context still owns fallback and generation.
				l3ctx, l3cancel := l3CallContext(ctx, semanticStarted, s.l3LookupBudget(cfg))
				var l3Trace *cache.SemanticTrace
				if l3DiagnosticsAllowed(r, semanticIn.TenantID, semanticIn.Model) {
					l3Trace = &cache.SemanticTrace{}
					semanticIn.Diagnostic = l3Trace
					l3Trace.Add("exact_lookup", map[string]any{"outcome": "MISS", "layer": "L1/L2", "cacheable": lookup.Cacheable, "reason": lookup.Decision.Reason})
				}
				// Pass the exact-miss result so L3 reuses its key instead of hashing
				// the body again. exactGate still rechecks L1/L2 for a backfill.
				if s.phaseStats != nil {
					semanticIn.Observer = &cache.SemanticObserver{}
				}
				if overlapEligible && joinHandle != nil {
					if staged {
						semanticIn.Progress = cache.NewSemanticLookupProgress()
					}
					lookupSemantic := func() cache.SemanticLookupResult {
						return s.cache.LookupSemantic(l3ctx, semanticIn, lookup)
					}
					if modular {
						core := newRequestExecutionWithLookupPriority(ctx, lookupSemantic, l3cancel, staged && cfg.Cache.L3.OverlapUpstream)
						core.trace = l3Trace
						overlap = core
						fields[requestExecutionField] = core
						fields["request_execution_core"] = "modular"
						if staged {
							fields["request_execution_core"] = "staged"
							if cfg.Cache.L3.OverlapUpstream {
								fields["request_execution_staged_overlap"] = true
							}
							stagedDispatch = func() (string, bool) {
								return core.awaitStagedDispatch(r.Context(), semanticIn.Progress.Stage1())
							}
						}
					} else {
						overlap = newSemanticOverlap(ctx, lookupSemantic, l3cancel)
						fields["request_execution_core"] = "legacy"
					}
					defer overlap.close()
					ctx = overlap.generationContext()
					if timeline := phaseTimelineOf(fields); timeline != nil {
						timeline.semanticParallel = true
					}
					fields["semantic_overlap_enabled"] = true
					fields["semantic_overlap_do_calls"] = 0
					fields["semantic_overlap_lookup_start_elapsed_ns"] = semanticStarted.Sub(start).Nanoseconds()
					fields["semantic_overlap_remote_end_elapsed_ns"] = nil
					fields["semantic_overlap_canceled_output_work_units"] = nil
					applied := false
					finishPendingSemantic = func() bool {
						if applied {
							return false
						}
						result := overlap.wait()
						applied = true
						if result.panicked != nil {
							panic(result.panicked)
						}
						semanticAbandoned = result.lookup.Reason == "execution_upstream_selected"
						if !semanticAbandoned {
							semanticLookup = result.lookup
						}
						finishedTrace := l3Trace
						if result.lookup.Reason == "execution_upstream_selected" {
							finishedTrace = nil // Actual task trace is read after terminal join.
						}
						s.observeSemanticResult(fields, w, requestID, result.lookup, semanticStarted, result.finished, finishedTrace)
						fields["semantic_overlap_lookup_done_elapsed_ns"] = result.finished.Sub(start).Nanoseconds()
						if !result.canceled.IsZero() {
							fields["semantic_overlap_cancel_requested_elapsed_ns"] = result.canceled.Sub(start).Nanoseconds()
						}
						if !result.lookup.Hit || r.Context().Err() != nil {
							if s.metrics != nil {
								s.recordCacheLookupMetric(cacheStatusMiss, "")
							}
							return false
						}
						// Do has returned (or was never called). Close the actual
						// response before releasing either real-work account.
						closeCurrentResponse()
						if lease != nil {
							lease.Cancel()
						}
						if actualDoFailure && !backend.IsLocalResourceError(actualDoError) {
							s.finishRequestWithElapsed(inst, 0, time.Since(start), true)
							guard.doneMark()
							if s.metrics != nil && inst != nil {
								s.metrics.RecordUpstreamFailure(inst.ID, upstreamFailureKind(actualDoStatus, actualDoError))
							}
							fields["semantic_overlap_upstream_failed_before_cache_selection"] = true
						} else {
							guard.release()
							if backend.IsLocalResourceError(actualDoError) {
								fields["upstream_failure_scope"] = "gateway_local"
							}
						}
						if releaseOverlapWork != nil {
							releaseOverlapWork()
						}
						joinHandle.Complete(result.lookup.Entry.Value, result.lookup.Entry.ContentType, bypassOnly)
						// These headers describe response provenance, not the
						// separate canceled attempt retained in the access row.
						w.Header().Del("X-Backend-Id")
						w.Header().Del("X-Route-Strategy")
						cacheState = cacheStatusHit
						s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: result.lookup.Entry,
							Layer: result.lookup.Layer, Key: cacheKey, Decision: lookup.Decision},
							start, w, requestID, req.Stream, "STORED_HIT")
						return true
					}
				} else {
					semantic := s.cache.LookupSemantic(l3ctx, semanticIn, lookup)
					semanticLookup = semantic
					l3cancel()
					s.observeSemanticResult(fields, w, requestID, semantic, semanticStarted, time.Now(), l3Trace)
					if completeLookup && r.Context().Err() != nil {
						fields["cache_status"], fields["cache_outcome"] = cacheState, cacheState
						fields["status"], fields["terminal"] = statusClientClosedRequest, "client_canceled"
						s.logAccess(fields, start)
						return
					}
					if semantic.Hit {
						if joinHandle != nil {
							joinHandle.Complete(semantic.Entry.Value, semantic.Entry.ContentType, bypassOnly)
						}
						s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: semantic.Entry, Layer: semantic.Layer,
							Key: cacheKey, Decision: lookup.Decision}, start, w, requestID, req.Stream, "STORED_HIT")
						return
					}
				}
				// 未命中且可缓存：尝试并入已有调用。
				//
				// 这一步是防击穿的关键。若不做合并，N 个并发相同请求会各自
				// 打出一次推理，缓存刚写入就已被同一批请求全部穿透——
				// 表现为"缓存看起来完全无效"，但根因不在缓存层。
				if joinHandle == nil {
					joinEnteredAt := time.Now()
					var joined cache.JoinResult
					var jerr error
					liveSettings := cfg.Cache.SingleflightSettings()
					_, supportsFlush := w.(http.Flusher)
					if req.Stream && supportsFlush && liveSettings.DeliveryMode == "live_fanout" {
						joined, jerr = s.cache.JoinLive(ctx, cacheKey, true, cache.FanoutOptions{
							MaxJournalBytes:         liveSettings.MaxJournalBytes,
							MaxSubscribers:          liveSettings.MaxSubscribers,
							MaxSubscriberQueueBytes: liveSettings.MaxSubscriberQueueBytes,
							MaxTotalQueueBytes:      liveSettings.MaxTotalQueueBytes,
							MaxActiveFlights:        liveSettings.MaxActiveFlights,
						}, lookup.Input)
						liveMode = joined.Subscription != nil
					} else {
						joined, jerr = s.cache.Join(ctx, cacheKey, true, lookup.Input)
					}
					if jerr == nil {
						switch joined.Status {
						case cache.JoinWaiter:
							cacheState = cacheStatusMerged
							fields["cache_delivery_mode"] = joined.DeliveryMode
							fields["delivery_mode"] = joined.DeliveryMode
							joinWokeAt := time.Now()
							fields["cache_join_enter_unix_ns"] = joinEnteredAt.UnixNano()
							fields["cache_join_wake_unix_ns"] = joinWokeAt.UnixNano()
							if joined.Subscription != nil {
								fields["cache_delivery_mode"] = "live_fanout"
								fields["delivery_mode"] = "live_fanout"
								fields["cache_join_enter_unix_ns"] = joinEnteredAt.UnixNano()
								fields["cache_join_wake_unix_ns"] = time.Now().UnixNano()
								s.serveLiveSubscriber(w, r, joined.Subscription, fields, start, "MERGE_WAITER", false)
								s.logAccess(fields, start)
								return
							}
							if joined.Entry != nil {
								fields["cache_leader_complete_unix_ns"] = joined.Entry.StoredAt.UnixNano()
							}
							s.recordCacheHit(fields, cache.LookupResult{
								Hit:      true,
								Entry:    joined.Entry,
								Layer:    "merge",
								Key:      cacheKey,
								Decision: lookup.Decision,
							}, start, w, requestID, req.Stream, "MERGE_WAITER")
							return
						case cache.JoinStoredHit:
							cacheState = cacheStatusHit
							fields["cache_delivery_mode"] = "complete_replay"
							s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: joined.Entry, Layer: joined.Layer, Key: cacheKey, Decision: lookup.Decision}, start, w, requestID, req.Stream, "STORED_HIT")
							return
						case cache.JoinLeader:
							joinHandle = joined.Handle
							liveSub = joined.Subscription
							liveMode = liveSub != nil
							fields["cache_role"] = "leader"
							if liveMode {
								fields["cache_delivery_mode"] = "live_fanout"
								fields["delivery_mode"] = "live_fanout"
							} else {
								fields["cache_delivery_mode"] = joined.DeliveryMode
								fields["delivery_mode"] = joined.DeliveryMode
							}

							// 兜底：成为 leader 之后，这条请求路径上还有若干条
							// **提前返回**的分支——选点失败、请求体改写失败、
							// 上游返回 4xx、客户端取消等。
							//
							// 没有这个兜底时，这些分支直接 return，joinHandle
							// 永远不会被 Complete 或 Fail，于是所有合并进来的
							// 等待者只能一直阻塞到超时。表现是"偶发的一批请求
							// 集体变慢"，而且只在并发相同请求时才复现。
							//
							// Complete / Fail 是原子互斥的（见 claimFinish），
							// 因此正常路径上先 Complete、再执行这个 defer 也不会
							// 重复通知或重复写缓存。
							defer func() {
								joinHandle.Fail(errJoinAborted)
							}()
							if liveSub != nil {
								defer liveSub.Close()
							}
						default:
							fields["cache_role"] = "solo"
						}
					}
				}
			}
		} else {
			// 键构造失败（例如 messages 结构异常）：不阻断业务，
			// 只是这一次不走缓存。缓存永远不该成为可用性的单点。
			cacheState = cacheStatusError
			fields["cache_error"] = lerr.Error()
		}
	}
	fields["cache_status"] = cacheState
	fields["cache_outcome"] = cacheState
	if cacheState == cacheStatusMiss {
		mode, _ := fields["cache_delivery_mode"].(string)
		if mode == "" {
			mode = "complete_replay"
			fields["cache_delivery_mode"] = mode
			fields["delivery_mode"] = mode
		}
		w.Header().Set("X-Singleflight-Delivery-Mode", mode)
	}
	if cacheState == cacheStatusHit {
		fields["cache_outcome"] = "STORED_HIT"
	}
	if cacheState == cacheStatusMerged {
		fields["cache_outcome"] = "MERGE_WAITER"
	}
	w.Header().Set("X-Cache-Status", cacheState)
	w.Header().Set("X-Cache-Outcome", fields["cache_outcome"].(string))
	if s.metrics != nil && overlap == nil {
		s.recordCacheLookupMetric(cacheState, "")
	}
	if stagedDispatch != nil {
		waitStarted := time.Now()
		verdict, ready := stagedDispatch()
		fields["request_execution_stage1_verdict"] = verdict
		fields["request_execution_dispatch_wait_ns"] = time.Since(waitStarted).Nanoseconds()
		if ready && finishPendingSemantic() {
			return
		}
		if r.Context().Err() != nil {
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			s.logAccess(fields, start)
			return
		}
	}

	// ---------- 选点 ----------
	// P1 路径：两阶段动态调度（硬过滤 + 成本评分）。
	// P0 路径：加权轮询，保留用于对照实验。

	decisionStarted := time.Now()
	fields["gateway_decision_started_elapsed_ms"] = float64(decisionStarted.Sub(start).Microseconds()) / 1000
	if s.sched != nil && s.reg != nil {
		view, dec, l, err := s.sched.Pick(req.Model, body)
		if err != nil {
			if dec != nil {
				fields["route_reject"] = summarizeRejections(dec)
				// 失败路径也必须记录剔除指标（计量缺陷修复）。
				//
				// 成功路径的剔除由 recordDecisionMetrics 记录，而"全部候选
				// 都被剔除"这条路径此前**一条指标都没有**——包括 tryReserve
				// 的三种预留失败（并发满 / Token 预算满 / Token 速率满）。
				// 也就是说整类拒绝在 /metrics 上是不可见的，只能从访问日志
				// 的 route_reject 文本里读。
				//
				// 与下面 awaitRedispatch 的关系：后者若重新选点成功会带出
				// **新**的 Decision 指针，它的剔除由成功路径记录；两次记录
				// 针对的是不同的候选批次，不会重复计数同一个事实。
				s.recordRejections(req.Model, dec)
			}
			// ---------- 第 6 项：网关排队与背压 ----------
			//
			// `ErrAllAtCapacity` 表示"所有候选都只是忙"（并发满 / 三级过载门
			// 判定拥塞或过载 / 超长档配额满 / Token 速率满）。此时**不要**
			// 立刻把它变成 503：高负载下无条件把请求继续推给后端，会持续
			// 加深每个实例的 decode 队列，让 TPOT 的 P99 明显恶化。
			//
			// 先在有界的网关队列里等一小段（短请求优先、长请求保底），
			// 换到容量就正常发送；等不到才按语义拒绝：
			//
			//	队列已满   → 429（限流：退避可恢复）
			//	等待超时   → 503（过载：后端确实腾不出容量）
			//
			// 队列未启用时（默认）本段整体跳过，行为与改动前**逐位一致**。
			//
			// 注意：这里重新选点**发生在任何字节发给后端之前**，因此它
			// 不受"首 Token 之后不得重试"那条约束的管辖——那条约束管的是
			// M11 的跨节点重试（见下方发送段）。
			if errors.Is(err, routing.ErrAllAtCapacity) {
				view, dec, l, err = s.awaitRedispatch(ctx, req.Model, body, dec, fields)
			}
		}
		if err != nil {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			switch {
			case errors.Is(err, routing.ErrQueueFull):
				// 429：网关队列满，属于**限流**而不是过载。
				fields["status"] = http.StatusTooManyRequests
				fields["rate_limit_dimension"] = "gateway_queue"
				w.Header().Set("Retry-After", "1")
				s.writeErr(w, requestID, ErrGatewayQueueFull(req.Model))
				s.logAccess(fields, start)
				return
			case errors.Is(err, errQueueWaitTimeout), errors.Is(err, routing.ErrQueueClosed):
				// 503：排了队但后端确实腾不出容量。
				fields["status"] = http.StatusServiceUnavailable
				fields["overload"] = true
				if s.metrics != nil {
					// 网关级拒绝（整个模型下没有容量），**没有**可归因的实例。
					// 此前这里被写进 backend_rejected_total 的 instance 标签、
					// 传的却是模型名，于是同一个标签里混装了两种语义
					// （实例 ID 与模型名）。现在走独立的网关级指标。
					s.metrics.RecordGatewayGateRejected(req.Model, "backend_overloaded")
				}
				w.Header().Set("Retry-After", "1")
				s.writeErr(w, requestID, ErrQueueWaitTimeout(req.Model, s.queueWaited(fields)))
				s.logAccess(fields, start)
				return
			case ctx.Err() != nil:
				// 客户端在排队期间离开了：与既有 sendErr 分支同一口径，
				// 记 499 而不是把它算成服务端失败。
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
				s.logAccess(fields, start)
				return
			}
			// 区分"后端坏了"与"后端只是忙"。
			//
			// 全部实例都仅因并发上限被剔除时，系统是健康的、只是过载：
			// 应返回 503 + Retry-After 让客户端退避重试，
			// 而不是 502——502 意味着"上游故障"，会误导客户端放弃重试、
			// 也会让运维去排查一个根本没坏的实例。
			if errors.Is(err, routing.ErrAllAtCapacity) {
				fields["status"] = http.StatusServiceUnavailable
				fields["overload"] = true
				// Retry-After 让守规矩的客户端自动退避，是背压能被真正执行的前提。
				w.Header().Set("Retry-After", "1")
				if s.metrics != nil {
					// 与上面同一理由：网关级拒绝走独立指标，
					// instance 标签只放真实实例 ID。
					s.metrics.RecordGatewayGateRejected(req.Model, "backend_overloaded")
					// 归因：这次"全部候选都忙"里有多少是**只被准入门挡住**的。
					// 它与"回退放行"是两个不同的事实——
					//   gate_only  有候选、但被门挡住、且没有回退策略 ⇒ 拒绝
					//   fallback   有候选、被门挡住、回退策略把请求放了出去
					// 只看后端拒绝数无法区分"该扩容"与"该开回退"。
					if dec != nil && dec.FallbackGatedInstances > 0 {
						s.metrics.RecordSchedulerFallback(req.Model, "gate_only")
					} else {
						s.metrics.RecordSchedulerFallback(req.Model, "all_busy")
					}
				}
				s.writeErr(w, requestID, ErrBackendOverloaded(req.Model))
				s.logAccess(fields, start)
				return
			}
			fields["status"] = http.StatusBadGateway
			s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
			s.logAccess(fields, start)
			return
		}
		endpointID, endpointURL = view.ID, view.URL
		decision = dec
		lease = l
		inst = s.reg.Get(view.ID)
		s.recordDecisionEvidence(fields, dec, endpointID)

		// 兜底释放见下方"发送"段开头的闭包版本——它读到的是**最新**的
		// lease，因此重试换租约后依然有效；这里不再单独注册。
	} else {
		candidates := s.candidatesFor(req.Model)
		if len(candidates) == 0 {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			fields["status"] = http.StatusBadGateway
			s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
			s.logAccess(fields, start)
			return
		}
		picked, reason, err := s.selector.Pick(req.Model, candidates)
		if err != nil {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			fields["status"] = http.StatusBadGateway
			s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
			s.logAccess(fields, start)
			return
		}
		endpointID, endpointURL = picked.ID, picked.URL
		fields["route_reason"] = reason
	}
	fields["gateway_decision_completed_elapsed_ms"] = float64(time.Since(start).Microseconds()) / 1000
	// 选点结束。此刻之后的时间属于"选点完成 → 发出上游请求"这一段。
	phaseTimelineOf(fields).markDecisionDone(time.Now())

	fields["backend_id"] = endpointID

	// 记录调度决策指标：选中分布、成本打分、亲和度与门控、硬过滤剔除原因。
	//
	// 这些指标是消融实验与调优的数据基础：
	//   - route_decisions 的分布能直接看出负载是否均衡；
	//   - route_cost 的分布能验证评分是否落在合理区间；
	//   - affinity_raw 与 affinity_gate 分开记录，才能回答
	//     "亲和的收益有多少被负载保护吃掉了"。
	if decision != nil {
		s.recordDecisionMetrics(req.Model, decision, fields)
	}

	// 改写 model 字段为后端真实模型名，其余字段原样保留。
	upstreamBody, err := rewriteModel(body, modelCfg.BackendModel)
	if err != nil {
		if finishPendingSemantic != nil && finishPendingSemantic() {
			return
		}
		fields["status"] = http.StatusInternalServerError
		s.writeErr(w, requestID, ErrGatewayInternal("改写请求体失败: "+err.Error()))
		s.logAccess(fields, start)
		return
	}

	// 请求开始：增加该实例的在途计数。
	// 这一步必须在真正发出请求之前完成，否则并发信号会滞后一整轮请求，
	// 调度器就会基于过期数据做决策。
	//
	// 注意 lease 的托管方式：这里注册的是**闭包**而不是当前值的拷贝。
	// 重试会换实例、换租约，闭包读到的始终是最新的那个；
	// 而 Commit 之后的 Cancel 是空操作，所以多注册一次也没有副作用。
	if lease != nil {
		defer func() { lease.Cancel() }()
	}

	// Token 工作量凭据：与在途计数同时登记，请求结束（正常 / 失败 / 断开）
	// 时释放。
	//
	// **断开也必须释放**：这是这一组状态里最容易漏、后果也最重的一条。
	// 用户按一次停止按钮就取消连接，若这时不扣减，实例的 tokens_inflight
	// 会永久保留这个请求的预计输出量，于是它越来越"像过载"，
	// 最终被调度器无理由地跳过——而它其实是健康的、甚至已经空闲。
	//
	// 用闭包读变量而不是拷贝当前值：重试会换实例、换凭据，
	// 闭包读到的始终是最新的那个；而 Finish 幂等，多释放一次也没有副作用。
	//
	// 归还走 `releaseWork`：它在 M4 的 `Finish` 之后**紧接着**向 M7 发布一次
	// 容量释放事件（capacity-release 顺序：先减可见计数、再唤醒）。
	// F11 起这个顺序由 M7 的 `Scheduler.FinishWork` 一次调用保证，
	// M11 不再并排写两行（见 `releaseWork` 的说明）。
	// 少了这一步，网关队列只能靠 50ms 的兜底节拍等容量，
	// 而它本来可以在这一次释放的瞬间就被唤醒。
	var work *registry.WorkTicket
	releaseCurrentWork := func() {
		if overlap != nil {
			overlap.cancelGeneration(context.Canceled)
		}
		if work != nil {
			s.releaseWork(work, endpointID, decision)
			work = nil
			if overlap != nil {
				fields["semantic_overlap_work_released_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
		}
	}
	releaseOverlapWork = releaseCurrentWork
	defer releaseCurrentWork()
	// Own any returned response before the first Do. In particular a semantic
	// panic must close it before the later WorkTicket/outer inflight defers run.
	defer closeCurrentResponse()

	// ---------- 发送（含一次跨节点重试） ----------
	//
	// 重试的边界刻意划在"发出请求 → 收到响应头/状态码"这一段：
	// 此时还**没有任何字节写给客户端**，换实例重放不会造成内容重复。
	// 一旦进入 pipeStream（流式）或开始写响应体，就不允许再重试了——
	// 那属于"客户端已经看到了一部分内容"，重发比失败更糟。
	//
	// 未在流式/非流式之间区分：无论哪种，这里的重试都发生在写首字节之前。
	attempted := make(map[string]bool, 2)
	var (
		retryReason  string
		retriedCount int
	)
	if s.retryBudget != nil {
		s.retryBudget.onRequest()
	}

	for attempt := 0; ; attempt++ {
		attempted[endpointID] = true

		registerWork := func() {
			if inst == nil {
				return
			}
			// 登记在途请求，并把凭据记下来：panic 时由最外层的兜底释放，
			// 正常路径由下面 5 处显式 doneMark() 标记收尾。
			guard.start(inst)

			// 登记预计剩余 Token 工作量。
			//
			// 取值来自 Decision.RequiredTokens —— 与 M7 在准入时做 Token 预算
			// 预占用的是**同一个数**。两边各算一遍会让"预占了 1200、
			// 实际登记 1000"这类偏移悄悄积累，Token 预算随之失真。
			//
			// 顺序：OnRequestStart → BeginWork → lease.Commit。
			// 与"先真实计数、再释放预留"是同一条规则：两步之间宁可多算一份
			// （保守方向），也不能出现"预留已释放、真实值还没加上"的空窗。
			required := int64(0)
			if decision != nil {
				required = decision.RequiredTokens
			}
			work = inst.BeginWork(required)
		}
		// 预留移交：真实在途计数已经加上，预留的使命到此结束。
		//
		// 这里修的是一个"双计数"缺陷。原实现让预留一直持有到请求结束
		// （defer s.sched.Release），于是整个请求期间
		// effectiveInflight = 真实在途 + 预留 = 2：
		// 并发上限为 N 的实例实际只能容纳 N/2 个请求。
		//
		// 顺序不可颠倒：必须先 OnRequestStart 再 Commit。
		// 反过来会留下一个空窗——预留已释放而真实计数还没加上，
		// 同批次的并发决策看到"这个实例很空"后会一起涌进来。
		ordinaryEvent(r.Context(), ordinaryLifecycleEvent{Kind: "lease_transfer_enter", Instance: inst, Work: work, Guard: guard, Lease: lease})
		if lease != nil && decision != nil && decision.DecodeGuard != nil {
			if !lease.CommitRegistered(registerWork) {
				fields["status"] = http.StatusInternalServerError
				fields["error"] = "调度租约已结算，无法登记请求工作量"
				s.writeErr(w, requestID, ErrGatewayInternal("调度租约已结算"))
				s.logAccess(fields, start)
				return
			}
		} else {
			registerWork()
			if lease != nil {
				lease.Commit()
			}
		}
		ordinaryEvent(r.Context(), ordinaryLifecycleEvent{Kind: "dispatch_registered", Instance: inst, Work: work, Guard: guard, Lease: lease})

		sendCtx := ctx
		if liveMode && joinHandle != nil {
			sendCtx = backend.WithRequestID(joinHandle.Context(), requestID)
		}
		if overlap != nil && overlap.ready() && finishPendingSemantic() {
			return
		}
		phases := phaseTimelineOf(fields)
		attemptDispatchAt := time.Time{}
		var connWait *backend.ConnWait
		var capacityChoice *registry.CapacityAdmission
		if decision != nil {
			capacityChoice = decision.Capacity
		}
		sendCtx, recordAttempt := scalarObservationOf(fields).prepareAttempt(sendCtx, capacityChoice)
		if s.missTail != nil || s.phaseStats != nil {
			connWait = &backend.ConnWait{}
			sendCtx = backend.WithConnWait(sendCtx, connWait)
		}
		adapterCalled = false
		callAdapter := func() (*backend.Response, error) {
			adapterCalled = true
			fields["backend_id"] = endpointID
			if attempt > 0 {
				// A retry may terminate inside this loop (for example client
				// cancellation). Retain its identity at actual callback entry.
				fields["retries"] = attempt
				fields["retry_final_backend"] = endpointID
			}
			dispatchElapsedMS := float64(time.Since(start).Microseconds()) / 1000
			fields["gateway_dispatch_started_elapsed_ms"] = dispatchElapsedMS
			attempts, _ := fields["gateway_dispatch_attempts_elapsed_ms"].([]float64)
			fields["gateway_dispatch_attempts_elapsed_ms"] = append(attempts, dispatchElapsedMS)
			attemptDispatchAt = time.Now()
			fields["upstream_attempt_dispatch_elapsed_ns"] = attemptDispatchAt.Sub(start).Nanoseconds()
			delete(fields, "upstream_ttft_unobserved_reason")
			phases.markDispatched(attemptDispatchAt)
			recordAttempt(attemptDispatchAt)
			w.Header().Set("X-Backend-Id", endpointID)
			if decision != nil {
				w.Header().Set("X-Route-Strategy", decision.Strategy)
			}
			if overlap != nil {
				fields["request_execution_pre_adapter_callback_entered"] = true
				calls, _ := fields["semantic_overlap_do_calls"].(int)
				fields["semantic_overlap_do_calls"] = calls + 1
				fields["semantic_overlap_attempt_backend_id"] = endpointID
				fields["semantic_overlap_do_start_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
			return s.adapter.Do(sendCtx, endpointID, endpointURL, upstreamBody, req.Stream)
		}
		if overlap != nil {
			resp, sendErr, adapterCalled = overlap.invoke(sendCtx, callAdapter)
			if !adapterCalled {
				skips, _ := fields["request_execution_pre_adapter_skips"].(int)
				fields["request_execution_pre_adapter_skips"] = skips + 1
				fields["request_execution_pre_adapter_skip_elapsed_ns"] = time.Since(start).Nanoseconds()
				fields["request_execution_pre_adapter_skip_cause"] = preAdapterSkipCause(sendCtx, r.Context())
				fields["request_execution_pre_adapter_callback_entered"] = false
			}
		} else {
			resp, sendErr = callAdapter()
		}
		if overlap != nil {
			actualDoStatus = 0
			if resp != nil {
				actualDoStatus = resp.StatusCode
			}
			actualDoError = sendErr
			actualDoFailure = adapterCalled && ((sendErr != nil && !semanticCacheCancellation(sendCtx, sendErr) && r.Context().Err() == nil) || actualDoStatus >= 500)
			if adapterCalled {
				fields["semantic_overlap_do_return_elapsed_ns"] = time.Since(start).Nanoseconds()
				fields["semantic_overlap_returned_status"] = nil
			}
			if resp != nil {
				fields["semantic_overlap_returned_status"] = actualDoStatus
			}
			if adapterCalled && sendErr != nil {
				fields["semantic_overlap_do_error"] = sendErr.Error()
			}
		}
		// 收到上游响应头：此后到首字之间的时间都属于上游。
		if adapterCalled {
			phases.markHeadersReceived(time.Now())
		}
		if connWait != nil && connWait.Observed.Load() {
			fields["conn_wait_observed"] = true
			fields["conn_wait_ms"] = float64(connWait.NS.Load()) / 1e6
			phases.setConnWait(float64(connWait.NS.Load()) / 1e6)
		}
		if resp != nil {
			if queueMS, prefillMS, ok := parseMockStageTiming(resp.Header.Get("X-Mock-Stage-Timing")); ok {
				fields["stage_timing_valid"] = true
				fields["stage_queue_wait_ms"] = queueMS
				fields["stage_prefill_ms"] = prefillMS
				phases.setUpstreamStages(queueMS, prefillMS)
			}
		}

		if overlap != nil && sendErr == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			overlap.upstreamReturned()
		}
		if core, ok := overlap.(*requestExecution); ok && adapterCalled && sendErr == nil && resp != nil && resp.Stream != nil && core.lookupPriority && !core.ready() {
			// The body is not read until proof resolves. Its eventual first read
			// cannot establish when the backend made that content available.
			fields["upstream_ttft_unobserved_reason"] = "semantic_lookup_after_headers"
		}
		// Decide cache provenance before writing any body or considering a retry.
		if finishPendingSemantic != nil && finishPendingSemantic() {
			return
		}

		if !adapterCalled {
			// A canceled pre-adapter decision is neither an upstream failure
			// nor an attempt eligible for a cross-node retry.
			break
		}
		// 成功且状态码不需要重试：跳出。
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		if sendErr == nil && !retryableStatus(status) {
			// Only explicit staged overlap waited after these headers. Keep
			// other cores (including live-fanout producer ownership) unchanged.
			core, stagedOverlap := overlap.(*requestExecution)
			if !stagedOverlap || !core.lookupPriority || r.Context().Err() == nil {
				break
			}
		}

		// 客户端已经离开时不重试。
		//
		// **这里必须把取消记成 499，而不是让它掉到后面的 5xx 分支**：
		// 原来的写法只 `break`（不设 status），于是这个 break 走完之后
		// 状态码仍是零值/默认值，尾部把它当成上游错误写进请求指标——
		// 这是**唯一一处"客户端断开被记成 5xx"**的地方，而它的后果
		// 与 `AGENTS.md` 红线点名的那条完全一致：每轮压测收尾的取消
		// 都会变成服务端失败，连续几条就能把一个健康实例熔断。
		if r.Context().Err() != nil {
			// resp 可能已经拿到响应头（"上游回了一个可重试的状态码、
			// 同时客户端断开"这一种组合）：不关掉它会泄漏连接，
			// 而这条路径原来根本走不到这里（它会掉进 5xx 分支）。
			closeCurrentResponse()
			guard.release()
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if joinHandle != nil {
				joinHandle.Fail(r.Context().Err())
			}
			if decision != nil {
				fields["route_explain"] = decision.Explain()
			}
			s.logAccess(fields, start)
			return
		}

		remaining := s.instancesRemaining(req.Model, attempted)
		if rerr := s.shouldRetry(attempt, r, attempted, remaining, sendErr, status); rerr != nil {
			retryReason = rerr.Error()
			break
		}

		// ---- 收尾这次失败的尝试 ----
		//
		// 必须在这里就释放在途计数并投出熔断票，而不是等重试结束后一并处理：
		// 失败的那次尝试确实发生过了，它的耗时与失败都应当计入该实例的
		// EWMA 与错误率；否则一个持续失败的节点会因为在"重试成功"的
		// 请求里从不被记账而长期保持健康假象。
		closeCurrentResponse()
		if backend.IsLocalResourceError(sendErr) {
			fields["upstream_failure_scope"] = "gateway_local"
			guard.release()
		} else {
			s.finishRequestWithElapsed(inst, 0, time.Since(start), true)
			guard.doneMark()
		}
		// Settle the failed attempt while endpointID and decision still own
		// its ticket. The retry must see the released work, and the capacity
		// notification must name the instance that actually finished.
		if work != nil {
			s.releaseWork(work, endpointID, decision)
			work = nil
		}
		// 上游失败计数（`upstream_failures_total`）：**此前已定义但生产
		// 零调用者**，于是"上游到底失败了多少、是哪一类"在指标上恒为空。
		// 这里是"尝试过但失败了"这一事实的归属点。
		if s.metrics != nil && inst != nil {
			s.metrics.RecordUpstreamFailure(inst.ID, upstreamFailureKind(status, sendErr))
		}
		// 重试段：本次失败尝试所耗的时间。
		//
		// 它必须单独计时：重试会把"第一次尝试的耗时"整体搬进 TTFT，
		// 不切出来的话，TTFT 的 P99 里会混进一整次失败的往返——
		// 而那一段既不是排队，也不是上游 prefill，
		// 混在一起会让"该优化哪一段"的判断彻底失真。
		if !attemptDispatchAt.IsZero() {
			phases.addRetryMS(float64(time.Since(attemptDispatchAt).Nanoseconds()) / 1e6)
			attemptDispatchAt = time.Time{}
		}

		// ---- 换一个实例再试 ----
		// Closing the failed response can block. Recheck the client after
		// that real ownership barrier, before reserving or invoking a retry.
		if r.Context().Err() != nil {
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if joinHandle != nil {
				joinHandle.Fail(r.Context().Err())
			}
			s.logAccess(fields, start)
			return
		}
		nextID, nextURL, nextInst, nextDecision, nextLease, perr := s.pickForRetry(req.Model, body, attempted)
		if perr != nil {
			// The failed response and its accounting are already settled.
			// Do not fall through to resp.StatusCode or settle it a second time.
			fields["retry_skipped_reason"] = "重新选点失败: " + perr.Error()
			phaseTimelineOf(fields).setInstance(endpointID)
			apiErr := ErrNoAvailableBackend(req.Model)
			if errors.Is(perr, routing.ErrAllAtCapacity) {
				apiErr = ErrBackendOverloaded(req.Model)
				fields["overload"] = true
				w.Header().Set("Retry-After", "1")
			}
			fields["status"] = apiErr.HTTPStatus()
			s.writeErr(w, requestID, apiErr)
			s.logAccess(fields, start)
			return
		}
		if s.metrics != nil {
			s.metrics.RecordRetry(req.Model, "attempted")
		}
		retriedCount++
		endpointID, endpointURL = nextID, nextURL
		inst, decision, lease = nextInst, nextDecision, nextLease
		s.recordDecisionEvidence(fields, nextDecision, nextID)
		fields["retried_to"] = nextID
	}

	// 最终生效的实例：慢尾按实例集中度统计时用它。
	phaseTimelineOf(fields).setInstance(endpointID)
	if retryReason != "" {
		fields["retry_skipped_reason"] = retryReason
	}
	// 重试成功：把这次"救回来的失败"记进指标。
	// 它衡量的是重试的真实价值，而不是重试发生了多少次。
	if retriedCount > 0 && sendErr == nil && resp != nil && !retryableStatus(resp.StatusCode) && s.metrics != nil {
		s.metrics.RecordRetry(req.Model, "recovered")
	}

	if sendErr != nil {
		closeCurrentResponse()
		// 关键分支：先区分"客户端离开"与"后端真的坏了"。
		//
		// ctx 直接派生自 r.Context()（见上方 ctx 的构造），中间没有
		// 任何独立的超时。因此当 r.Context() 已结束时，上游调用收到的
		// 取消**只可能来自客户端断开或服务关闭**，与后端无关。
		//
		// 为什么必须区分（实测缺陷）：不区分时，每轮压测收尾取消在途
		// 请求都会产生 5~10 条 context canceled，被记成后端失败；
		// 连续 3 条即触发熔断，让一个完全健康的后端被摘除 10 秒。
		// 实测 23 req/s 下 mock-b 在第 3 秒被熔断，随后 11 秒收到
		// 0 个请求，P99 从 450ms 恶化到 925ms、流量分布 70/30，
		// 而且下一次收尾轮到另一个实例，倾斜方向来回翻转。
		// 生产上等价于"用户连按三次停止按钮就把一个后端踢下线"。
		if r.Context().Err() != nil {
			// 中立收尾：只释放在途计数，不投熔断票、不污染错误率。
			guard.release()
			if joinHandle != nil {
				// 等待者必须被释放，否则它们会一直挂着。
				// 传错误让它们自行重试，而不是共享一个失败结果。
				joinHandle.Fail(sendErr)
			}
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			fields["error"] = sendErr.Error()
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if decision != nil {
				fields["route_explain"] = decision.Explain()
			}
			s.logAccess(fields, start)
			return
		}

		if !adapterCalled || backend.IsLocalResourceError(sendErr) {
			fields["upstream_failure_scope"] = "gateway_local"
			if !adapterCalled {
				fields["upstream_failure_scope"] = "gateway_pre_adapter"
			}
			guard.release()
		} else {
			s.finishRequestWithElapsed(inst, 0, time.Since(start), true)
			guard.doneMark()
		}
		// 真实的上游失败（不是客户端取消）：这里才是 `upstream_failures_total`
		// 该被写入的地方——取消走上面那条分支，**不得**记成上游失败。
		if adapterCalled && s.metrics != nil && inst != nil {
			s.metrics.RecordUpstreamFailure(inst.ID, upstreamFailureKind(0, sendErr))
		}
		if joinHandle != nil {
			// 告知等待者本次失败，让它们自行重试；
			// 不把错误广播出去，避免一个偶发失败拖垮一整批请求。
			joinHandle.Fail(sendErr)
		}
		fields["status"] = http.StatusBadGateway
		fields["error"] = sendErr.Error()
		if decision != nil {
			fields["route_explain"] = decision.Explain()
		}
		s.writeErr(w, requestID, s.classifyUpstreamError(endpointURL, sendErr))
		s.logAccess(fields, start)
		return
	}

	// 上游返回 5xx 同样计入该实例的失败，供被动熔断使用。
	upstreamFailed := resp.StatusCode >= 500

	if resp.Stream != nil {
		s.pipeStream(w, r, resp, fields, start, requestID, endpointID, inst, decision, upstreamFailed, body, streamCacheCtx{
			key:               cacheKey,
			state:             cacheState,
			bypassOnly:        bypassOnly,
			joinHandle:        joinHandle,
			liveSub:           liveSub,
			liveMode:          liveMode,
			semanticIn:        semanticIn,
			semanticLookup:    semanticLookup,
			semanticAbandoned: semanticAbandoned,
			guard:             guard,
			releaseWork:       releaseCurrentWork,
		}, work)
		return
	}

	// 非流式：透传状态码与响应体。
	for _, h := range []string{"Content-Type", "Content-Length", "Cache-Control"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	}
	w.WriteHeader(resp.StatusCode)
	if _, err := w.Write(resp.Body); err != nil {
		fields["error"] = "写响应失败: " + err.Error()
	}
	if observation := scalarObservationOf(fields); observation != nil {
		observation.responseTerminal(time.Now(), "nonstream_write_return")
	}

	// 非流式请求拿不到真实的首 Token 时间，用总耗时作为上界。
	//
	// 这个值必须写进 fields：它是 routecache_ttft_seconds 直方图的数据来源，
	// 而 TTFT 是决赛的核心指标。曾经这里只更新了实例的 EWMA（供调度使用），
	// 没有写入 fields，导致**非流式请求的 TTFT 完全没有进入指标**——
	// 表现为 /metrics 里根本没有 routecache_ttft_seconds 这个家族，
	// 而调度用的 instance_ewma_ttft 却正常。两处数据来源不一致，
	// 会让"网关的 TTFT 表现如何"这个问题无法回答。
	elapsed := time.Since(start)
	fields["ttft_ms"] = elapsed.Milliseconds()

	// Token 用量：从响应体的 usage 字段提取，用于计算吞吐与成本。
	if prompt, completion, ok := parseUsage(resp.Body); ok {
		fields["prompt_tokens"] = prompt
		fields["completion_tokens"] = completion
		if s.metrics != nil {
			model, _ := fields["model"].(string)
			s.metrics.RecordTokens(model, prompt, completion)
		}
	}

	// 只缓存成功的响应。把错误响应写进缓存会让一次偶发故障被固化，
	// 在 TTL 到期前持续返回同一个错误——这类问题极难排查。
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		cacheAnswerAllowed := true
		if cacheState == cacheStatusMiss {
			answerDecision := s.cache.ValidateCacheAnswer(semanticIn, resp.Body, resp.Header.Get("Content-Type"))
			cacheAnswerAllowed = answerDecision.Allowed
			if !cacheAnswerAllowed {
				fields["cache_answer_rejected"] = answerDecision.Reason
			}
		}
		if !cacheAnswerAllowed {
			if joinHandle != nil {
				joinHandle.Fail(errors.New("缓存响应缺少独立依据"))
			}
		} else if joinHandle != nil {
			// leader：写缓存并唤醒等待者。
			fields["cache_leader_complete_unix_ns"] = time.Now().UnixNano()
			joinHandle.Complete(resp.Body, resp.Header.Get("Content-Type"), bypassOnly)
			fields["cache_stored"] = !bypassOnly
		} else if cacheState == cacheStatusMiss {
			s.storeCacheEntry(cacheKey, resp.Body, resp.Header.Get("Content-Type"), bypassOnly, fields)
		}
		if cacheState == cacheStatusMiss && !bypassOnly && cacheAnswerAllowed {
			s.cache.StoreSemantic(semanticIn, resp.Body, resp.Header.Get("Content-Type"), semanticLookup)
		}
		// 推理成功：登记前缀亲和，让后续同前缀请求优先回到这个实例。
		s.observeAffinity(body, endpointID, fields)
	} else if joinHandle != nil {
		// 上游返回 4xx/5xx：通知等待者自行处理，不写缓存。
		joinHandle.Fail(errors.New("上游返回 HTTP " + strconv.Itoa(resp.StatusCode)))
	}

	// A complete JSON response does not expose a first-token observation.
	fields["upstream_ttft_unobserved_reason"] = "nonstream_response"
	if r.Context().Err() != nil {
		guard.release()
	} else {
		s.finishRequest(inst, 0, upstreamFailed)
	}
	guard.doneMark()
	if decision != nil {
		fields["route_explain"] = decision.Explain()
	}
	fields["status"] = resp.StatusCode
	s.logAccess(fields, start)
}

func l3DiagnosticsAllowed(r *http.Request, tenant, model string) bool {
	return os.Getenv("MAAS_GATEWAY_ENABLE_L3_DIAGNOSTICS") == "1" && r != nil &&
		isLoopbackRemote(r.RemoteAddr) && strings.HasPrefix(tenant, "test-") && strings.HasPrefix(model, "test-")
}

// upstreamFailureKind 把一次上游失败归类成稳定的短标签。
//
// 分类的价值在于**处置不同**：`timeout` 该调超时或换后端，`status_5xx`
// 说明后端自己出错（该熔断），`transport` 是连接层问题（该查网络/端口），
// `status_4xx` 是请求本身的问题（不该熔断，该查客户端）。
// 合成一个 `error` 会让这四种混成一类——而 `routecache_upstream_failures_total`
// 存在的全部意义就是回答"上游为什么失败"。
//
// 标签值一旦发布不得再改（M2 契约）。
func upstreamFailureKind(status int, err error) string {
	switch {
	case status >= 500:
		return "status_5xx"
	case status >= 400:
		return "status_4xx"
	case err == nil:
		return "unknown"
	}
	msg := err.Error()
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded") {
		return "timeout"
	}
	// 其余连接层错误统一归为 transport：它们的处置相同（查网络、查端口、
	// 查后端的 ResponseHeaderTimeout），再细分只会增加基数而不改变动作。
	return "transport"
}

// finishRequest 收尾一次请求：更新在途计数与 EWMA 信号。
//
// **失败请求不参与延迟统计**，这是本函数最关键的一条规则。
//
// 原因：失败请求的"耗时"不反映实例的服务速度，而反映它有多久才放弃。
// 一次连接超时的请求会记录一个巨大的耗时（实测中出现过 20 秒），
// 把它喂进 EWMA 会让该实例的延迟估值长期停在荒谬的水平，
// 进而被调度器持续排除、被熔断反复摘除——形成自我维持的降级：
//
//	失败 → EWMA 被污染到 20s → 调度器避开它 / 熔断摘除
//	→ 它收不到请求 → 健康探测虽然成功但 EWMA 无法被正常样本纠正
//	→ 一直"看起来坏了" → 集群可用容量减半甚至归零
//
// 实测后果：两个实例的 EWMA 都停在 18~20 秒、熔断都打开，
// 网关返回 502「没有可用后端实例」，而两个 mock 直连都是 188ms 正常。
//
// 失败只影响错误率（用于熔断判定），不影响延迟估值。
func (s *Server) finishRequest(inst *registry.Instance, ttftMS float64, failed bool) {
	if inst == nil {
		return
	}
	alpha := 0.2
	if s.reg != nil {
		alpha = s.reg.EWMAAlpha()
	}

	if failed {
		// 只记失败，不喂延迟样本。
		// 传入 ttftMS=0 会被 OnRequestEnd 理解为"没有有效延迟样本"，
		// 但仍会更新错误率与在途计数。
		inst.OnRequestEnd(alpha, 0, true)
		inst.MarkRequestFailure(s.breakers)
		if s.metrics != nil {
			view := inst.Snapshot()
			s.metrics.RecordInstanceError(view.ID, view.Model)
		}
		return
	}

	inst.OnRequestEnd(alpha, ttftMS, false)
	inst.MarkRequestSuccess(s.breakers)
}

// finishRequestWithElapsed 是 finishRequest 的包装，处理"没有真实 TTFT"的情况。
//
// 非流式请求拿不到首 Token 时间，只能拿到总时长。若直接记 0，EWMA TTFT 会
// 一直停在 0，导致成本函数里权重 0.20 的 EWMA 项永远不起作用——调度退化，
// 但表面上一切正常，属于最难发现的一类缺陷。
//
// 处理方式：用总时长作为上界代入。总时长 ≥ 真实 TTFT，所以这是保守估计
// （会略微高估该节点的 TTFT），方向安全；而且跨节点可比——一个更慢的节点
// 其总时长也更大，排序结论不变。
func (s *Server) finishRequestWithElapsed(inst *registry.Instance, ttftMS float64, elapsed time.Duration, failed bool) {
	if ttftMS <= 0 {
		ttftMS = float64(elapsed.Milliseconds())
	}
	s.finishRequest(inst, ttftMS, failed)
}

// observeAffinity 在推理成功后登记前缀亲和。
//
// 抽成独立方法的原因：非流式与流式两条路径都要调用，且必须保证
// "只有在真正成功时才登记"这一语义在两条路径上完全一致。
func (s *Server) observeAffinity(body []byte, instanceID string, fields map[string]any) {
	if s.affinity == nil || instanceID == "" {
		return
	}
	s.affinity.Observe(body, instanceID)
}

// summarizeRejections 把剔除原因压缩成可放进日志的一小段文本。
// 只保留前若干个，避免候选实例很多时日志字段过长。
//
// 准入门的剔除额外带上「门:维度」（`queue:waiting_requests` 这类），
// 否则"实例等待队列已达上限"与"实例准入容量预算已满"在日志里只是两个
// 中文原因串，看不出被突破的是哪一项预算——而调查时第一件要知道的
// 恰恰是"该削峰还是该扩容"。
func summarizeRejections(d *routing.Decision) string {
	if d == nil || len(d.Rejected) == 0 {
		return ""
	}
	const maxItems = 4
	parts := make([]string, 0, maxItems)
	for i, r := range d.Rejected {
		if i >= maxItems {
			parts = append(parts, "...")
			break
		}
		item := r.InstanceID + ":" + string(r.Reason)
		if r.Gate != "" {
			item += "[" + r.Gate + ":" + r.Dimension + "]"
		}
		if r.StageOrDefault() == routing.RejectStageReserve {
			item += "(reserve)"
		}
		parts = append(parts, item)
	}
	return strings.Join(parts, ",")
}

// errQueueWaitTimeout 表示请求在网关队列里等到了等待上限仍未获得派发机会。
//
// 单独定义一个网关内部的哨兵错误而不是直接复用 context.DeadlineExceeded：
// 后者还可能来自请求自身的 context（调用方设了更短的超时），两者的处置
// 不同——前者是 503（后端过载），后者应当按客户端取消（499）处理。
// 混在一起会把"后端撑不住"记成"客户端跑了"，污染错误率指标。
var errQueueWaitTimeout = errors.New("网关排队等待超时")

// queueWaitField 是访问日志里记录排队时长的字段名（毫秒）。
//
// 单独抽成常量：它同时被"写日志"与"读回来生成 503 文案"两处使用，
// 两处写死字符串迟早会漂移，而漂移的症状是错误消息里的等待时长恒为 0。
const queueWaitField = "queue_wait_ms"

// queuePickCallsField 是访问日志里记录**本次请求一共调了几次 Pick** 的字段名。
//
// 它是"一次入队"这条约束的直接证据：改造前是 `queue.Wait` → `Pick` →
// 再入队 → 再 `Pick` 的循环，Pick 次数随等待时长增长；改造后它恒为
// `1 + queue_redispatch_attempts`，而后者有配置上限。
const queuePickCallsField = "queue_pick_calls"

// queueCapacityReasonField 是访问日志里记录 503 **明确容量原因**的字段名。
//
// "任何 503 都必须有明确的容量原因"必须落在可查的字段上，而不是靠
// 错误消息里的中文串——后者一改就会让所有依赖它的核对脚本失效。
const queueCapacityReasonField = "queue_capacity_reason"

// awaitRedispatch 在网关队列里等待一次**重新派发**的机会。
//
// 只在 `Pick` 返回 `ErrAllAtCapacity`（"所有候选都只是忙"）时调用：
// 后端坏了（`ErrNoEndpoint`）时排队没有意义——那不是容量问题，
// 等多久都不会变好。
//
// 返回值的语义：
//
//	(err == nil)              拿到了新的选点结果与**租约**，调用方按正常路径发送
//	ErrQueueFull              等待队列已满 → 调用方返回 429（限流）
//	errQueueWaitTimeout       排队超时/复检用尽 → 调用方返回 503（过载）
//	ErrQueueClosed            网关退出中   → 调用方返回 503
//	ctx.Err()                 客户端离开   → 调用方按 499 收尾
//	其它                      交给既有错误映射
//
// **这个函数不做任何准入判定**：能不能派发仍然完全由 `Scheduler.Pick`
// 决定（并发名额、Token 预算、Token 速率、三项准入预算在同一个原子步骤里
// 判定）。队列只决定"什么时候允许再去试一次"。把它做成第二套准入会形成
// 两个真相来源，而两者的一致性没法靠测试长期守住。
//
// **一次入队（本函数的核心契约）**：这里只调用 `queue.Enqueue` 一次，
// 拿到返回值即终态。放行与"原子复检 + 选点 + 租约"是**同一步**，
// 因此不存在"被放行又失败 ⇒ 重新入队"的回路，`queue_reentries` 恒为
// 0 或 1，`queue_pick_calls` 恒为 `1 + queue_redispatch_attempts`
// （后者不超过 `routing.queue.max_redispatch_attempts`）。
//
// **重新选点发生在任何字节发给后端之前**，因此它与"首 Token 之后不得重试"
// 那条约束无关——那条约束管的是 M11 的跨节点重试（见发送段）。
func (s *Server) awaitRedispatch(
	ctx context.Context,
	model string,
	body []byte,
	dec *routing.Decision,
	fields map[string]any,
) (registry.InstanceView, *routing.Decision, *routing.Lease, error) {
	queue := s.sched.Queue()
	if queue == nil || !queue.Enabled() {
		// 队列未启用（默认）：原样返回过载错误，调用方走既有的 503 路径。
		return registry.InstanceView{}, dec, nil, routing.ErrAllAtCapacity
	}

	// 档位直接取自 M7 算出的 `Decision.OutputClass`（一次纯分类，
	// 与分池开关无关）。解析失败时按短档处理——短档是优先档，
	// 让无法归类的请求走优先路径比让它们排到长请求后面更安全。
	class := routing.OutputClassShort
	className := ""
	if dec != nil && dec.OutputClass != "" {
		className = dec.OutputClass
		if c, ok := routing.ParseOutputClass(dec.OutputClass); ok {
			class = c
		}
	}
	lane := routing.LaneOf(class)

	// 等待上限来自队列配置（铁律 6）。用**派生的** context 而不是改请求的
	// context：排队超时只应该结束这次排队，不应该取消整个请求上下文——
	// 后者会让调用方误以为是客户端离开。
	qctx, cancel := context.WithTimeout(ctx, queue.MaxWait())
	defer cancel()

	start := time.Now()

	// 唯一的入队点。回调就是 M7 既有的 `Pick`——**不新建第二套选点**。
	out := queue.Enqueue(qctx, class, func() (registry.InstanceView, *routing.Decision, *routing.Lease, error) {
		return s.sched.Pick(model, body)
	})

	waited := time.Since(start)
	// 排队段的起止时刻：排队是 TTFT 里唯一可能长达秒级的一段，
	// 不把它单独切出来，"TTFT 的 P99 由哪一段贡献"这个问题就没有答案。
	phases := phaseTimelineOf(fields)
	phases.markQueueStart(start)
	phases.markQueueFinished(start.Add(waited))

	fields[queueWaitField] = waited.Milliseconds()
	fields["queue_class"] = className
	fields["queue_lane"] = lane.String()
	// queue_reentries ∈ {0,1}：入队后有没有发生过重新派发。
	fields["queue_reentries"] = out.Reentries
	fields[queuePickCallsField] = 1 + out.RedispatchAttempts
	fields["queue_redispatch_attempts"] = out.RedispatchAttempts
	s.publishQueueDepth(queue)
	if s.metrics != nil {
		s.metrics.ObserveQueueWait(model, className, waited)
	}

	if out.Err == nil {
		return out.Grant.View, out.Grant.Decision, out.Grant.Lease, nil
	}

	reason := "wait_timeout"
	err := error(errQueueWaitTimeout)
	switch {
	case errors.Is(out.Err, routing.ErrQueueFull):
		reason = "queue_full"
		err = routing.ErrQueueFull
	case errors.Is(out.Err, routing.ErrQueueClosed):
		reason = "closed"
		err = routing.ErrQueueClosed
	case errors.Is(out.Err, routing.ErrQueueRedispatch):
		// 复检次数用尽：**容量确实腾不出来**，语义是过载（503）。
		// 仍记 wait_timeout（M2 的原因是既有取值集合，不得新增），
		// 但与"等满窗口"的区别由 queue_redispatch_attempts 表达。
		reason = "wait_timeout"
	case errors.Is(out.Err, context.DeadlineExceeded) || errors.Is(out.Err, routing.ErrQueueWaitTimeout):
		reason = "wait_timeout"
	case ctx.Err() != nil:
		reason = "client_canceled"
		err = ctx.Err()
	}
	fields["queue_reject"] = reason
	// 任何 503 都必须有明确的容量原因：这一列直接来自 M7 的准入判定，
	// 不是从错误文案里反推出来的。
	if out.CapacityReason != "" {
		fields[queueCapacityReasonField] = string(out.CapacityReason)
		fields["queue_capacity_admission_reason"] = out.CapacityAdmissionReason
	}
	if s.metrics != nil {
		s.metrics.RecordQueueRejected(model, className, reason)
		// 排队期间的客户端取消：**独立阶段**（queued）。
		//
		// 它必须与队列满（429）和等待超时（503）分开：
		//   queue_full / wait_timeout 是**服务端**的容量事实，
		//   client_canceled 是**客户端**离开，与服务端是否过载无关。
		// 合成一类会让"这轮到底有多少请求因为排队被拒"把用户
		// 主动取消也算进去，而实验要求的是"零客户端取消"——
		// 那是一条必须能被指标直接证伪的守卫。
		if reason == "client_canceled" {
			s.metrics.RecordClientCancelled(model, metrics.CancelStageQueued)
		}
	}
	return registry.InstanceView{}, dec, nil, err
}

// releaseWork 归还 Token 工作量凭据，并向 M7 发布一次**容量释放事件**。
//
// # 为什么是**一次**调用（F11）
//
// `WorkTicket` 属于 M4，M7 不得改它的实现（铁律 5）——但"先减计数、
// 再出锁发布"这条顺序是共享契约（capacity-release）：反过来（先唤醒后释放）
// 会让被唤醒的那次复检必然落空，既烧掉一次复检额度又虚增唤醒次数。
//
// 改动前这条顺序只由 M11 的两行**位置关系**保证，而位置关系不是判据：
// 它不会在重构时报警，且 M7 之外仍能写出"只发布、不减少"的组合
// （旧 `NotifyCapacityRelease` 就是这样一个口，现已 Deprecated）。
// 现在 M7 把两件事合成 `Scheduler.FinishWork(work, instanceID, class)`：
//
//	① work.Finish()          —— 减少 M4 的 inflight / Token 工作量 / decode 流计数
//	② publishCapacityRelease —— 发布一次容量释放事件（实例 + lane）
//
// 顺序写死在 M7 的实现里，M11 拿不到"半个动作"。**不要再把两步拆回来**：
// 拆开就重新引入了 F11，而症状是"过载时队列等待者只能靠兜底节拍放行"。
//
// ⚠️ `FinishWork` **不触碰** M7 的 `s.reserved`：并发名额与 Token 预留在
// 请求**开始**时已由 `Lease.Commit` 归还。在这里再减一次会偷掉**别的**
// 在途请求的预留，使实例被系统性低估（放进来过多请求）。
//
// 没有调度器（未启用动态调度）时仍然要把 M4 的记账还回去——否则
// inflight 与 Token 工作量会一直挂着，`/debug/instances` 与后续告警都会偏高。
func (s *Server) releaseWork(work *registry.WorkTicket, endpointID string, decision *routing.Decision) {
	class := routing.OutputClassShort
	if decision != nil && decision.OutputClass != "" {
		if c, ok := routing.ParseOutputClass(decision.OutputClass); ok {
			class = c
		}
	}
	if s.sched == nil || endpointID == "" {
		if work != nil {
			work.Finish()
		}
		return
	}
	s.sched.FinishWork(work, endpointID, class)
}

// publishQueueDepth 刷新等待队列深度的 Gauge。
//
// 只在排队路径上调用：没有排队时深度就是 0，而"最后一次排队结束后
// 刷新为 0"正好把这点表达出来——不需要额外的定时器。
func (s *Server) publishQueueDepth(queue *routing.Queue) {
	if s.metrics == nil || queue == nil {
		return
	}
	s.metrics.SetQueueDepth(routing.LaneShort.String(), queue.Depth(routing.LaneShort))
	s.metrics.SetQueueDepth(routing.LaneLong.String(), queue.Depth(routing.LaneLong))
}

// queueWaited 从访问日志字段里取回本次排队时长。
//
// 从 fields 读而不是把时长再传一层：它已经在 awaitRedispatch 里算好并
// 写进日志，传第二遍就有两个来源，迟早漂移。
func (s *Server) queueWaited(fields map[string]any) time.Duration {
	if ms, ok := fields[queueWaitField].(int64); ok && ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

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

// decodeObservationReason 给出一次观测的稳定原因标签（枚举，只许新增）。
//
// 取值：`ok` / `no_first_token` / `completion_tokens_le_1` / `gen_ms_le_0`。
// 这些字符串会被 M2 用作 `decode_observation_total{reason}` 的标签值，
// 因此是**稳定的对外口径**：不得改名，新增取值只能往后加。
//
// 它只描述"为什么这条样本有/没有"，不做任何判定。
func decodeObservationReason(ttftMS, decodeMS float64, completionTokens int, valid bool) string {
	switch {
	case valid:
		return "ok"
	case ttftMS <= 0:
		return "no_first_token"
	case completionTokens < 2:
		return "completion_tokens_le_1"
	default:
		return "gen_ms_le_0"
	}
}

// pipeStream 把上游 SSE 流逐块转发给客户端。
//
// 这是 P0 阶段最关键的代码路径，三个必须遵守的约束：
//  1. 不做整体缓冲：每读到一行就立即 Flush，否则 TTFT 会退化成总时长；
//  2. 客户端断开即停：r.Context() 被取消时立刻终止上游，避免继续烧 GPU；
//  3. 上游中断不能静默：已经把 200 和 SSE 头发给客户端后无法再改状态码，
//     因此只能补发一条 error 事件并记录日志，让客户端知道流是异常结束的。
//
// streamCacheCtx 把缓存写回所需的上下文打包传给 pipeStream。
//
// 单独定义一个结构体而不是给 pipeStream 再加三个参数：
// 流式转发的参数已经很多，继续平铺会让调用点难以阅读，
// 而且这几项在语义上是"缓存相关"的一组，聚合后意图更清晰。
type streamCacheCtx struct {
	key               cache.Key
	state             string
	bypassOnly        bool
	joinHandle        *cache.JoinHandle
	liveSub           *cache.LiveSubscription
	liveMode          bool
	semanticIn        cache.SemanticInput
	semanticLookup    cache.SemanticLookupResult
	semanticAbandoned bool
	// guard 是本次请求在实例上的**在途登记凭据**（见 inflightTicket）。
	//
	// 它必须一路传进流式路径：流式收尾发生在 pipeStream 内部的 finish 闭包里，
	// 而"panic 时把槽位还回去"的兜底在最外层。两者要认得出"这一次是不是
	// 已经正常收尾过"，只能靠同一个凭据对象。
	guard *inflightTicket
	// Shares the handler's once-only work release with the terminal stream path.
	releaseWork func()
}

// inflightTicket 是一次请求在**某个实例**上的在途登记凭据。
//
// 它修的是一个"漏一次就永久泄漏"的缺陷：`inst.OnRequestStart()`（在途 +1）
// 与它的配对面（`OnRequestEnd` / `OnRequestEndCanceled`，在途 −1）分散在
// 六条返回路径上——重试收尾、客户端取消、上游失败、非流式成功、
// 流式 finish、以及**任何一条 panic 路径**。前五条都在正常代码里，
// 第六条在整包 0 处 `recover()` 的现实下**没有任何东西接管**：
// 一次 panic 就会让该实例的在途计数永久 +1，而它的后果是
// "这个完全健康的实例被调度器与准入门无理由跳过"（在途数永远偏高）。
//
// 凭据让登记与释放**配对且幂等**：正常路径调 done() 标记已收尾，
// 最外层的 panic 兜底再调 release()，已经收尾过就什么都不做。
type inflightTicket struct {
	inst *registry.Instance
	done bool
}

// start 在实例上登记一次在途请求（幂等：同一次请求只登记一次）。
func (t *inflightTicket) start(inst *registry.Instance) {
	if t == nil || inst == nil {
		return
	}
	inst.OnRequestStart()
	t.inst = inst
	t.done = false
}

// done 标记"这次登记已被正常路径释放"。
func (t *inflightTicket) doneMark() {
	if t == nil {
		return
	}
	t.done = true
}

// release 是 panic 兜底：还没正常收尾时把槽位还回去（幂等）。
//
// 用 OnRequestEndCanceled 而不是 OnRequestEnd：panic 不是后端的错，
// 不能投熔断票、也不能污染错误率——与"客户端取消记 499"是同一条理由。
func (t *inflightTicket) release() {
	if t == nil || t.done || t.inst == nil {
		return
	}
	t.inst.OnRequestEndCanceled()
	t.done = true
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

// isSSEDataLine 判断一行 SSE 是否携带输出增量。
//
// 只有 `data:` 开头、且载荷非空、且不是结束标记 `[DONE]` 的行才算。
// 空行是 SSE 的事件分隔符，把它计入会让进度凭空增长。
func isSSEDataLine(line []byte) bool {
	const prefix = "data:"
	trimmed := bytes.TrimLeft(line, " \t\r\n")
	if !bytes.HasPrefix(trimmed, []byte(prefix)) {
		return false
	}
	payload := bytes.TrimSpace(trimmed[len(prefix):])
	if len(payload) == 0 {
		return false
	}
	// 结束标记不是一次输出增量：把它计入会让最后一个区间多一个"块"，
	// 分母偏大、TPOT 偏小。
	return !bytes.Equal(payload, []byte("[DONE]"))
}

// isSSESeparatorPrefix 判断读缓冲里紧跟的字节是否**就是**一个 SSE 事件结束空行
// （`\n` 或 `\r\n`）。
//
// 只用于把一个输出增量与其结束空行合并到同一次 Flush 里（见 pipeStream）。
// 判据刻意保守：**只有确定是空行才返回 true**——
//   - 缓冲里还有别的内容（例如上游少发了空行的下一行数据）⇒ false，
//     那一行留给下一轮走原本的处理路径（那里有 `[DONE]` 判定与块计数）；
//   - 只看到 `\r` 而没看到后续字节 ⇒ false，不猜。
//
// ⚠️ 调用方必须只传**已经在读缓冲里**的字节（`head` 的长度不得超过调用前的
// `reader.Buffered()`）：靠 `Peek` 去"等"下一个字节会阻塞上游读取，实测会把
// 首 Token 推迟一个 TPOT 区间。本函数只做判断，不做等待。
//
// 传进来的切片由 `bufio.Reader.Peek` 给出，本函数不保留它。
func isSSESeparatorPrefix(head []byte) bool {
	if len(head) == 0 {
		return false
	}
	if head[0] == '\n' {
		return true
	}
	return head[0] == '\r' && len(head) > 1 && head[1] == '\n'
}

// terminalSSEBlankLine completes the terminal event using the line-ending style
// of its data line. The caller has already written line itself.
func terminalSSEBlankLine(line []byte) []byte {
	switch {
	case bytes.HasSuffix(line, []byte("\r\n")):
		return []byte("\r\n")
	case bytes.HasSuffix(line, []byte("\n")):
		return []byte("\n")
	case bytes.HasSuffix(line, []byte("\r")):
		// Finish the CRLF line ending, then emit a blank CRLF line.
		return []byte("\n\r\n")
	default:
		// A terminal payload without a line ending needs both the data-line
		// terminator and the empty event-delimiter line.
		return []byte("\n\n")
	}
}

// Never wait for more upstream bytes to combine writes. A complete buffered
// line can be forwarded immediately; an incomplete line requires a flush
// before ReadBytes can block. First visible output is always flushed separately.
func bufferedSSELineReady(reader *bufio.Reader) bool {
	buffered := reader.Buffered()
	if buffered == 0 {
		return false
	}
	data, _ := reader.Peek(buffered)
	return bytes.IndexByte(data, '\n') >= 0
}

func (s *Server) pipeStream(w http.ResponseWriter, r *http.Request, resp *backend.Response, fields map[string]any, start time.Time, requestID string, endpointID string, inst *registry.Instance, decision *routing.Decision, upstreamFailed bool, reqBody []byte, streamCache streamCacheCtx, work *registry.WorkTicket) {
	observation := scalarObservationOf(fields)
	clientWriter := w
	var liveDeliveryFields map[string]any
	var liveWriterDone chan struct{}
	// 记录该实例在本请求开始前的 TPOT 基线。
	//
	// 取值时机必须在"本请求自己的解码样本写回实例 EWMA"之前，
	// 否则"本请求比同实例基线慢多少"会把它自己算进基线：
	// 越慢的请求越会把自己的慢样本摊薄到基线里，于是慢请求被自己掩盖。
	if phases := phaseTimelineOf(fields); phases != nil && inst != nil {
		phases.setInstanceEWMATPOT(inst.Snapshot().Signals.EWMATPOTMS)
	}
	if streamCache.liveMode && streamCache.liveSub != nil && streamCache.joinHandle != nil {
		liveDeliveryFields = make(map[string]any, len(fields))
		for key, value := range fields {
			liveDeliveryFields[key] = value
		}
		liveWriterDone = make(chan struct{})
		w.Header().Set("X-Cache-Status", cacheStatusMiss)
		w.Header().Set(headerCacheOutcome, "MISS")
		w.Header().Set("X-Singleflight-Delivery-Mode", "live_fanout")
		w = newLiveFanoutResponseWriter(clientWriter.Header(), streamCache.joinHandle, s.cfg.Load().Cache.SingleflightSettings().MaxJournalBytes)
	}
	var ordinary *ordinarySSEPump
	var reader *bufio.Reader
	if !streamCache.liveMode {
		reader = backend.NewSSEReader(resp.Stream)
		ordinary = newOrdinarySSEPump(r.Context(), resp, reader)
		defer ordinary.close(true)
	}
	traceAccount := func(kind string) {
		if ordinary != nil {
			ordinaryEvent(r.Context(), ordinaryLifecycleEvent{
				Kind: kind, Pump: ordinary, Reader: reader, Response: resp,
				Instance: inst, Work: work, Guard: streamCache.guard,
			})
		}
	}
	// releaseSchedulerSlot 归还实例在途槽。成功路径在上游正文读完后就调用，
	// 缓存写入和指标整理不再占着并发上限；finish 再调用是空操作。
	slotReleased := false
	releaseSchedulerSlot := func(_ float64, failed bool) {
		if slotReleased {
			return
		}
		if ordinary != nil {
			ordinary.close(true)
		}
		slotReleased = true
		traceAccount("guard_mark_enter")
		streamCache.guard.doneMark()
		traceAccount("guard_mark_returned")
		traceAccount("inflight_end_enter")
		if !streamCache.liveMode && (r.Context().Err() != nil || fields["terminal"] == "client_canceled") {
			if inst != nil {
				inst.OnRequestEndCanceled()
			}
		} else {
			s.finishRequest(inst, upstreamFirstVisibleTTFTMS(fields), failed)
		}
		traceAccount("inflight_end_returned")
		traceAccount("work_finish_enter")
		if streamCache.releaseWork != nil {
			streamCache.releaseWork()
		} else {
			s.releaseWork(work, endpointID, decision)
		}
		traceAccount("work_finish_returned")
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		if ordinary != nil {
			releaseSchedulerSlot(0, true)
		} else {
			s.finishRequest(inst, 0, true)
		}
		fields["status"] = http.StatusInternalServerError
		fields["error"] = "ResponseWriter 不支持 Flush"
		s.writeErr(w, requestID, ErrGatewayInternal("当前服务器不支持流式响应"))
		s.logAccess(fields, start)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	// 关闭 Nginx 等反向代理的缓冲，否则流式会被攒成一坨再发。
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	headerFlushMS := float64(time.Since(start).Microseconds()) / 1000
	var bodyFlushMS float64 = -1
	if liveWriterDone != nil {
		go func() {
			defer close(liveWriterDone)
			s.serveLiveSubscriber(clientWriter, r, streamCache.liveSub, liveDeliveryFields, start, "MISS", true)
		}()
	}

	if ordinary == nil {
		reader = backend.NewSSEReader(resp.Stream)
		defer backend.ReleaseSSEReader(reader)
	}
	// chunks 是**输出块**数（进度口径，不是 Token 数）。类型定为 int64：
	// 它同时喂 `work.Generated()`（int64）、`OnRequestDecodeUnit`（int64）
	// 与 `reportDecodeObservation`（int64），三者同为 int64 才不会到处转换。
	var chunks int64
	var firstTokenMS float64 = -1
	var decodeExposure decodeExposureCollector
	var firstSSEFrameMS float64 = -1
	var firstVisibleContentSeen bool

	// firstTokenAt 是**首 Token 到达的墙钟时刻**，零值表示还没观测到首 Token。
	//
	// 它存在的唯一理由（裁决：解码窗口双减法）：纯解码窗口必须由**两个时刻相减**
	// 得到，而不是"一个时长减去另一个时长"。改动前 `GenMS = nowMS − ttft` 之后
	// 又减了一次 `queue_wait_ms`，而 `ttft` 自请求到达起算⇒**已经不含排队** ⇒
	// 排队被减了两次：排队过的请求 `tpot_pure_ms` 系统性偏低（实测一条 3.04×），
	// 且排队超过解码时长的请求落进 `reason=gen_ms_le_0` 而**整条退出卡尺**——
	// 卡的正是"排队最久"的那一类样本，于是过载时 P95/P99 被系统性拉快。
	// **幸存者偏差出现在卡尺内部**，比单条数值偏低严重得多。
	//
	// 为什么用"两个时刻"而不是"把 QueueWaitMS 传 0"：后者把正确性建立在
	// "`ttft` 确实已经不含排队"这个**约定**上，而约定会漂移（本仓库已因
	// "相邻两行不会漂移"吃过一次亏，即 F11）。直接相减则**没有可减错的东西**。
	//
	// `firstTokenMS` 由 first-visible 内容时刻派生；`ttft_ms` 仍保留首 SSE
	// 数据帧的兼容口径，二者在 role-only 首帧时会有可观测差值。
	var firstTokenAt time.Time

	// ---- 实时进度上报 ----
	//
	// 进度单位是**输出增量块**（SSE 的 data 行）：OpenAI 兼容实现
	// （含本仓库的 Mock）每个 chunk 携带一个 token 的增量文本，
	// 因此块数与 token 数在量级上一致。网关不对输出做分词——在流式路径上
	// 跑分词器会给每个请求叠加毫秒级开销，直接冲击 KPI-04。
	//
	// 如实说明这个口径：它把 role 首块与 finish_reason 尾块也计入了，
	// 因此是**略微偏大的上界**。它用于两件事，两者对常数偏移都不敏感：
	//   · 区间 TPOT = 区间耗时 / 区间内新增块数（比值）；
	//   · tokens_inflight 的进度扣减（剩余量按比例下降）。
	var (
		progressChunks     int64
		lastReportedChunks int64
		lastReportAt       = time.Now()
	)
	chunkInterval, intervalMS := s.progressSettings()
	reportProgress := func() {
		if work == nil || progressChunks <= lastReportedChunks {
			return
		}
		// 取先到者：每 ChunkInterval 个块，或每 IntervalMS 毫秒。
		//
		// 两个条件缺一不可：只看块数时，一个很慢的实例（例如 8ms/块 →
		// 128ms 才报告一次）在长请求上依然迟钝；只看时间时，一个极快的
		// 输出流会在 500ms 内产生上千块，而每一块的 TPOT 噪声都会被平均掉。
		dueByChunks := progressChunks-lastReportedChunks >= int64(chunkInterval)
		dueByTime := time.Since(lastReportAt).Milliseconds() >= int64(intervalMS)
		if !dueByChunks && !dueByTime {
			return
		}
		work.Advance(progressChunks)
		lastReportedChunks = progressChunks
		lastReportAt = time.Now()
	}

	// 流式收集器始终创建，而不是只在需要写缓存时创建。
	//
	// 原因：它承担两项彼此独立的职责——
	//   1. 写入缓存时需要完整内容（仅 MISS 时需要）；
	//   2. 提取流末尾的 usage 分片以计算 TPOT 与 Token 用量（**无论是否缓存都需要**）。
	//
	// 曾经只在 cacheStatus == MISS 时创建，导致 BYPASS（例如 temperature>0）
	// 的流式请求完全没有 TPOT 与 Token 指标——而这类请求在真实流量里占比很高，
	// 结果是"指标里看不到 TPOT"，很容易被误判成"上游没返回 usage"。
	//
	// 收集是纯内存操作且带大小上限，常开的代价可以忽略。
	collector := newStreamCollector(1 << 20)
	// needCache 决定是否把收集到的内容写入缓存。
	needCache := streamCache.state == cacheStatusMiss

	// finish 统一收尾，保证每条返回路径都更新实例信号。
	// 漏掉任何一条都会让 EWMA 与在途计数永久漂移，属于最难排查的一类 bug。
	finish := func(ttft float64, failed bool) {
		releaseSchedulerSlot(ttft, failed)
		if liveWriterDone != nil {
			<-liveWriterDone
			for key, value := range liveDeliveryFields {
				fields[key] = value
			}
		}
		// 纯 prefill 样本仅采用后端明确回传的分阶段实测值。
		//
		// 非流式请求的"TTFT"其实是整段耗时，把它当 prefill 会系统性高估，
		// 因此那条路径不调用（见 handleChatCompletions 的非流式分支）。
		//
		// prompt tokens 统一用 M6 的**估算值**（Decision.PromptTokens）而不是
		// 末尾 usage 分片里的真实值：真实值只在流正常结束时才有，
		// 若混用会让"同一个信号一部分来自真实值、一部分来自估算值"，
		// 两条来源悄悄漂移——这正是本仓库在 TPOT 上避免过的问题。
		stageValid, _ := fields["stage_timing_valid"].(bool)
		stagePrefill, _ := fields["stage_prefill_ms"].(float64)
		if inst != nil && !failed && (streamCache.liveMode || r.Context().Err() == nil && fields["terminal"] != "client_canceled") && stageValid && stagePrefill >= 0 && decision != nil && decision.PromptTokens > 0 {
			alpha := 0.2
			if s.reg != nil {
				alpha = s.reg.EWMAAlpha()
			}
			inst.OnPrefillSample(alpha, stagePrefill, decision.PromptTokens)
			// 独立的 prefill 指标（任务书 §七 的 `prefill_ms`）。
			//
			// 写的是**扣掉网关排队后的 prefill 时长**：TTFT 含排队、
			// prefill 不含，两者混成一个指标时无法回答"变慢的是网关还是
			// 后端"。排队时长从访问日志字段取（awaitRedispatch 已算好），
			// 不重新计时——两处计时必然漂移。
			if s.metrics != nil {
				prefillMS := stagePrefill
				if prefillMS > 0 {
					model, _ := fields["model"].(string)
					s.metrics.ObservePrefill(model, endpointID, decision.OutputClass,
						time.Duration(prefillMS*float64(time.Millisecond)))
				}
			}
		}
		if decision != nil {
			fields["route_explain"] = decision.Explain()
			fields["route_strategy"] = decision.Strategy
		}
		fields["chunks"] = chunks
		s.logAccess(fields, start)
	}

	// flushCache 在流正常结束后写缓存。
	//
	// 只在流**完整结束**时写入：中途断开的上游响应是残缺的，
	// 若把它写进缓存，后续请求会命中一份被截断的答案。
	flushCache := func() {
		if !needCache || s.cache == nil {
			return
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !streamCache.liveMode && r.Context().Err() != nil {
			if streamCache.joinHandle != nil {
				streamCache.joinHandle.Fail(errors.New("上游错误或请求取消，不写缓存"))
			}
			return
		}
		payload := collector.ExtractChatCompletion(s.cache.AnswerGuardEnabled())
		if payload == nil {
			if streamCache.joinHandle != nil {
				// Upstream SSE has already ended with a valid [DONE], so live
				// subscribers received a complete response even if the bounded cache
				// collector overflowed or reconstruction rejected its payload.
				// Do not cache it; wake complete-replay fallback waiters to retry.
				if streamCache.liveMode {
					streamCache.joinHandle.CompleteUncacheable(errors.New("完整流无法重建为缓存响应"))
				} else {
					streamCache.joinHandle.Fail(errors.New("流式响应无法还原为完整内容"))
				}
			}
			return
		}
		answerDecision := s.cache.ValidateCacheAnswer(streamCache.semanticIn, payload, "application/json; charset=utf-8")
		if !answerDecision.Allowed {
			fields["cache_answer_rejected"] = answerDecision.Reason
			if streamCache.joinHandle != nil {
				streamCache.joinHandle.Fail(errors.New("缓存响应缺少独立依据"))
			}
			return
		}
		if streamCache.joinHandle != nil {
			// leader：写缓存并唤醒等待者。
			fields["cache_leader_complete_unix_ns"] = time.Now().UnixNano()
			streamCache.joinHandle.Complete(payload, "application/json; charset=utf-8", streamCache.bypassOnly)
			fields["cache_stored"] = !streamCache.bypassOnly
		} else {
			s.storeCacheEntry(streamCache.key, payload, "application/json; charset=utf-8",
				streamCache.bypassOnly, fields)
		}
		if !streamCache.bypassOnly && !streamCache.semanticAbandoned {
			s.cache.StoreSemantic(streamCache.semanticIn, payload, "application/json; charset=utf-8", streamCache.semanticLookup)
		} else if streamCache.semanticAbandoned {
			// An execution selection is not an M8-issued lookup result. A
			// canceled lookup never authorizes a new semantic profile write.
			fields["request_execution_semantic_writeback_skipped"] = true
		}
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
	recordStreamMetrics := func(ttft float64) {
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

	// releaseJoin 确保 leader 在任何异常退出路径上都唤醒等待者。
	// 漏掉任何一条路径，等待者会一直阻塞到自己的超时，表现为"偶发卡顿"。
	releaseJoin := func(reason error) {
		if streamCache.joinHandle != nil {
			streamCache.joinHandle.Fail(reason)
		}
	}

	// handleClientGone 收尾"写给客户端失败"这一条路径。
	//
	// 客户端断开是正常现象（用户取消、压测停止），记录但不告警。
	// 客户端计时保留，取消请求不贡献后端延迟样本。
	//
	// 刻意不写缓存：客户端断开意味着上游响应可能被截断，
	// 缓存一份残缺答案的代价远大于少一次命中。
	// 但必须释放等待者，让它们自行重试。
	//
	// 抽成闭包而不是在两条写出路径上各写一遍：每一次写出（数据行、以及
	// 与数据行同一次 Flush 写出的结束空行）失败时的处置必须**逐字相同**，
	// 复制两份迟早会漂移——漂移的后果是某一条路径漏掉 `finish`，
	// 让实例的在途计数永久 +1。
	handleClientGone := func() {
		fields["status"] = statusClientClosedRequest
		fields["terminal"] = "client_canceled"
		releaseJoin(errors.New("leader 的客户端已断开"))
		if s.metrics != nil {
			model, _ := fields["model"].(string)
			s.metrics.RecordClientCancelled(model, metrics.CancelStageStreaming)
		}
		finish(firstTokenMS, false)
	}
	visibleEvents := sseVisibilityObserver{limit: collector.limit}
	observeVisibleLine := func(line []byte) time.Time {
		visible, at := visibleEvents.Observe(line)
		if !visible {
			return time.Time{}
		}
		if !firstVisibleContentSeen {
			firstVisibleContentSeen = true
			firstTokenAt = at
			firstTokenMS = float64(at.Sub(start).Milliseconds())
			fields["first_visible_ttft_ns"] = at.Sub(start).Nanoseconds()
			fields["first_visible_ttft_ms"] = float64(at.Sub(start)) / float64(time.Millisecond)
			recordUpstreamFirstVisible(fields, start, at)
			observation.visible(at)
			if work != nil {
				work.StartDecode()
			}
		}
		// 可见内容事件：首条给出 TTFT 的终点，末条给出解码窗口的终点，
		// 相邻间隔用于识别"这一轮是不是被卡在等 batch 轮转"。
		phaseTimelineOf(fields).markVisible(at)
		return at
	}

	for {
		var part ordinarySSEPart
		var line []byte
		var err error
		if ordinary != nil {
			part = ordinary.next()
			line, err = part.line, part.err
		} else {
			line, err = reader.ReadBytes('\n')
		}
		if len(line) > 0 {
			observeAt := observeVisibleLine(line)
			if firstSSEFrameMS < 0 {
				firstSSEFrameMS = float64(time.Since(start).Milliseconds())
				fields["ttft_ms"] = int64(firstSSEFrameMS)
			}
			collector.Write(line)
			// 统计输出增量块并按其驱动进度上报。
			// 只认真正的数据行：`[DONE]` 与空行不算进度。
			isData := isSSEDataLine(line)
			if isData {
				progressChunks++
				reportProgress()
			}
			observePending := func() {
				if observeAt.IsZero() {
					return
				}
				decodeExposure.Observe(inst, observeAt)
				observeAt = time.Time{}
			}
			if _, werr := w.Write(line); werr != nil {
				observePending()
				if streamCache.liveMode {
					fields["status"] = http.StatusBadGateway
					fields["error"] = werr.Error()
					releaseJoin(werr)
					finish(firstTokenMS, true)
					return
				}
				handleClientGone()
				return
			}
			// complete_replay forwards the backend stream directly. A terminal
			// line is recognized below and ends this handler, so complete its SSE
			// event here before returning. Keep the live-fanout path unchanged: it
			// already forwards complete frames through its subscriber journal.
			if isSSEDoneLine(line) {
				if ordinary != nil {
					ordinary.markComplete()
				} else {
					resp.MarkStreamComplete()
				}
			}
			if isSSEDoneLine(line) && !streamCache.liveMode {
				separator := terminalSSEBlankLine(line)
				if at := observeVisibleLine(separator); !at.IsZero() {
					observeAt = at
				}
				collector.Write(separator)
				if _, werr := w.Write(separator); werr != nil {
					observePending()
					handleClientGone()
					return
				}
			}
			// ---- 同一次 Flush 里带上本事件的结束空行 ----
			//
			// SSE 的一个输出增量是 `data: ...\n` 加一个空行。逐行 Flush 时，
			// 一个增量要烧两次 Flush：两次 write 系统调用、两个 TCP 段
			// （连接默认 TCP_NODELAY，每次 Write 都会立刻出段），接收端也多一次唤醒。
			//
			// 这里只合并**已经在读缓冲里**的字节：空行必须是与数据行同一次读
			// 拿到的（上游把整个事件作为一次写发出时就是如此）。因此
			//   · 字节序列、先后顺序完全不变，只是同一次 Flush 写出；
			//   · 首 Token 的发出时刻与合并前逐字节相同——**绝不为了合并而等待**。
			//
			// 反过来做（把空行留到下一次 Flush）是**不允许**的：按 SSE 规范，
			// 事件在空行处才被派发（openai-python 的 SSEDecoder 就是这样），
			// 于是客户端的首 Token 回调会被推迟一个分量，TTFT 反而变差。
			//
			// 只合并"紧跟的空行"：缓冲里若是下一行数据（例如上游少发了一个空行），
			// 一律留给下一轮走**原本的处理路径**——那里有 `[DONE]` 判定、
			// 块计数与首 Token 判定，吞掉它们会改变对外语义。
			if ordinary != nil {
				if sep := part.separator; len(sep) > 0 {
					if at := observeVisibleLine(sep); !at.IsZero() {
						observeAt = at
					}
					collector.Write(sep)
					if _, werr := w.Write(sep); werr != nil {
						observePending()
						handleClientGone()
						return
					}
				}
			} else if (isData || (streamCache.liveMode && isSSEDoneLine(line))) && reader.Buffered() > 0 {
				// ⚠️ `Peek` 的 n **必须**限制在已缓冲的字节数以内：`bufio.Peek(n)`
				// 在缓冲里少于 n 个字节时会调用 `fill()`，也就是**阻塞式读一次
				// 上游**。用 `Peek(2)` 会在这里制造一个"等下一个 chunk 到达"的
				// 阻塞点：实测（Mock `-tpot-ms 4`）TTFT 被推迟了整整一个 TPOT
				// 区间（+4.4ms），而 E2E 不变——因为延迟被下一个 chunk 的到达
				// 吸收掉了，只看总时长完全看不出来。
				if head, _ := reader.Peek(min(reader.Buffered(), 2)); isSSESeparatorPrefix(head) {
					if sep, _ := reader.ReadBytes('\n'); len(sep) > 0 {
						if at := observeVisibleLine(sep); !at.IsZero() {
							observeAt = at
						}
						// 收集器必须看到**同样的字节序列**，否则缓存写回与
						// usage/timings 扫描的输入会与改动前分叉。
						collector.Write(sep)
						if _, werr := w.Write(sep); werr != nil {
							observePending()
							if streamCache.liveMode {
								fields["status"] = http.StatusBadGateway
								fields["error"] = werr.Error()
								releaseJoin(werr)
								finish(firstTokenMS, true)
								return
							}
							handleClientGone()
							return
						}
					}
				}
			}
			bufferedReady := part.bufferedReady
			if ordinary == nil {
				bufferedReady = bufferedSSELineReady(reader)
			}
			if streamCache.liveMode || bodyFlushMS < 0 || isSSEDoneLine(line) || !bufferedReady {
				flusher.Flush()
				if !streamCache.liveMode && observation != nil && isSSEDoneLine(line) {
					observation.responseTerminal(time.Now(), "sse_done_flush_return")
				}
				if bodyFlushMS < 0 && firstTokenMS >= 0 {
					if !streamCache.liveMode && observation != nil {
						observation.flushed(time.Now())
					}
					bodyFlushMS = float64(time.Since(start).Microseconds()) / 1000
				}
			}
			// First visible output is flushed before observation. Later bytes
			// already in the read buffer share writes without waiting on input.
			observePending()
			if isSSEDoneLine(line) {
				if streamCache.liveMode {
					if sink, ok := w.(*liveFanoutResponseWriter); ok {
						if frameErr := sink.Finish(); frameErr != nil {
							fields["status"] = http.StatusBadGateway
							fields["error"] = frameErr.Error()
							releaseJoin(frameErr)
							finish(firstTokenMS, true)
							return
						}
					}
				}
				// Read the chunked trailer through the same buffered reader.
				// Closing resp.Stream directly skips bytes already sitting in
				// this buffer and then blocks until the cleanup timer, while
				// the upstream connection stays checked out. Drain first, return
				// the connection, then do cache and metrics work.
				// 不能把这一段挪到处理函数返回之后：返回会取消请求 context，
				// 上游连接会被拆掉而不是放回池里。
				if ordinary != nil {
					ordinary.close(false)
				} else {
					resp.CloseWithReader(reader)
				}
				releaseSchedulerSlot(firstTokenMS, upstreamFailed)
				fields["backend_generation_complete"] = !upstreamFailed
				fields["status"] = http.StatusOK
				flushCache()
				recordStreamMetrics(firstTokenMS)
				// 流式响应完整结束：登记前缀亲和。
				if !upstreamFailed {
					s.observeAffinity(reqBody, endpointID, fields)
				}
				if s.log != nil && s.requests.Load()%256 == 0 {
					s.log.Warn("stream_timing", map[string]any{
						"ingress_ms":      fields["ingress_ms"],
						"decision_ms":     fields["gateway_decision_started_elapsed_ms"],
						"dispatch_ms":     fields["gateway_dispatch_started_elapsed_ms"],
						"semantic_ms":     fields["semantic_query_ms"],
						"ttft_ms":         firstTokenMS,
						"header_flush_ms": headerFlushMS,
						"body_flush_ms":   bodyFlushMS,
					})
				}
				finish(firstTokenMS, upstreamFailed)
				return
			}
			// `bytes.TrimSpace` 与原来的 `strings.TrimSpace(string(line))` 判定等价
			// （两者都按 Unicode 空白裁剪），但**不再为每一行分配一个 string**：
			// 一次输出增量两行，一个请求上千行，这是流式热路径上最便宜的一处收益。
			if len(bytes.TrimSpace(line)) > 0 {
				chunks++
			}
		}
		if err != nil {
			// 关键分支：先区分"客户端主动离开"与"上游真的坏了"。
			//
			// 客户端取消时，上游读取同样会返回 context canceled。若不做区分，
			// 用户每按一次停止按钮就会在日志里留下一条 502 错误，压测中断时
			// 更是会刷出成百上千条假告警，真实的故障会被淹没。
			// 注意：这里的取消是指 HTTP 请求上下文结束（客户端关闭连接），
			// 属于正常现象，按 499 记录，不产生 error 级日志。
			if r.Context().Err() != nil && !streamCache.liveMode {
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
				releaseJoin(errors.New("上游请求被取消"))
				if s.metrics != nil {
					model, _ := fields["model"].(string)
					s.metrics.RecordClientCancelled(model, metrics.CancelStageStreaming)
				}
				finish(firstTokenMS, false)
				return
			}
			if errors.Is(err, io.EOF) {
				// 上游未发 [DONE] 就关闭连接：补一条 [DONE] 让客户端正常收尾，
				// 但要记 warn，因为这通常意味着后端异常退出。
				//
				// 这种情况不写缓存：没有 [DONE] 说明上游是异常结束的，
				// 收集到的内容可能不完整。等待者需要被释放。
				if !streamCache.liveMode {
					_, _ = w.Write(backend.SSEDone)
					flusher.Flush()
				}
				fields["status"] = http.StatusOK
				fields["warning"] = "上游未发送 [DONE] 标记"
				releaseJoin(errors.New("上游未发送 [DONE] 标记"))
				finish(firstTokenMS, true)
				return
			}
			// 上游读取出错：补发错误事件。此时状态码已无法更改。
			payload, _ := json.Marshal(ErrorResponse{Error: APIError{
				Message: "上游流式响应中断: " + err.Error(),
				Type:    ErrTypeUpstream,
				Code:    "upstream_stream_broken",
			}})
			if !streamCache.liveMode {
				_, _ = w.Write(backend.FormatSSE(payload))
				_, _ = w.Write(backend.SSEDone)
				flusher.Flush()
			}
			fields["status"] = http.StatusBadGateway
			fields["error"] = err.Error()
			releaseJoin(err)
			finish(firstTokenMS, true)
			return
		}
	}
}

// ---------------------------------------------------------------- 辅助接口

// handleListModels 返回网关注册的模型列表，兼容 OpenAI 的 /v1/models。
func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	cfg := s.cfg.Load()

	type modelItem struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	items := make([]modelItem, 0, len(cfg.Models))
	for _, m := range cfg.Models {
		items = append(items, modelItem{
			ID:      m.Name,
			Object:  "model",
			Created: s.started.Unix(),
			OwnedBy: "routecache-gateway",
		})
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, map[string]any{
		"object": "list",
		"data":   items,
	})
}

// handleHealthz 只检查网关进程自身，符合"存活"语义。
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, map[string]any{
		"status":     "ok",
		"uptime_sec": int(time.Since(s.started).Seconds()),
	})
}

// handleReadyz 检查是否至少有一个模型存在候选实例。
//
// P0 阶段实例是否真正可用尚未探测（P1 引入健康检查与熔断），
// 因此这里只做配置层面的就绪判断，并在响应中如实说明。
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	cands := s.cands.Load()

	ready := 0
	detail := make(map[string]int, len(cfg.Models))
	for _, m := range cfg.Models {
		n := 0
		if cands != nil {
			n = len((*cands)[m.Name])
		}
		detail[m.Name] = n
		if n > 0 {
			ready++
		}
	}

	status := "ok"
	code := http.StatusOK
	if ready == 0 {
		status = "no_ready_model"
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	writeJSON(w, map[string]any{
		"status":             status,
		"ready_models":       ready,
		"endpoints_by_model": detail,
		"note":               "P0 未做实例级健康探测，候选数来自配置",
	})
}

// explainRouting 输出某模型各候选实例的实时打分明细。
//
// 这是排查"调度倾斜"的专用观测入口：只有看到同一时刻每个实例的
// 成本分项（GPU / 并发 / TTFT / 队列 / 亲和处理 / 探索奖励），
// 才能判断是哪个因子把决策推向了一侧。
// 纯看最终流量分布只能知道"倾斜了"，无法知道"为什么"。
func (s *Server) explainRouting(w http.ResponseWriter, model string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.sched == nil {
		writeJSON(w, map[string]any{"enabled": false, "note": "调度器未启用"})
		return
	}

	breakdowns, stats, reserved, err := s.sched.Explain(model, nil)
	if err != nil {
		writeJSON(w, map[string]any{"error": err.Error()})
		return
	}

	type item struct {
		Instance      string             `json:"instance"`
		Cost          float64            `json:"cost"`
		Contribution  map[string]float64 `json:"contribution"`
		Reserved      int                `json:"reserved"`
		TTFTUsedMS    float64            `json:"ttft_used_ms"`
		TTFTStale     bool               `json:"ttft_stale"`
		AffinityRaw   float64            `json:"affinity_raw"`
		AffinityGate  float64            `json:"affinity_gate"`
		InstantGate   float64            `json:"instant_gate"`
		DispatchGate  float64            `json:"dispatch_gate"`
		DispatchShare float64            `json:"dispatch_share"`
		Exploration   float64            `json:"exploration_bonus"`
		GPUNorm       float64            `json:"gpu_norm"`
		ConcNorm      float64            `json:"concurrency_norm"`
		QueueNorm     float64            `json:"queue_norm"`

		// 剩余 Token 工作量与预计完成时间。
		//
		// 这几个字段是排查"这个实例为什么被避开"的第一手证据：
		// 只看最终选点无法区分"它积压太多（排队项）"、"它 prefill 慢
		// （输入长不划算）"还是"它 decode 慢（输出长不划算）"，
		// 而三者的处置方式完全不同。
		TokensInflight   int64   `json:"tokens_inflight"`
		EtaMS            float64 `json:"eta_ms"`
		EtaQueueMS       float64 `json:"eta_queue_ms"`
		EtaPrefillMS     float64 `json:"eta_prefill_ms"`
		EtaDecodeMS      float64 `json:"eta_decode_ms"`
		EtaSource        string  `json:"eta_source"`
		EtaImputed       bool    `json:"eta_imputed"`
		DecodeCapacity   float64 `json:"decode_capacity"`
		InstantTPOTMS    float64 `json:"instant_tpot_ms"`
		InstantTPOTValid bool    `json:"instant_tpot_valid"`
		OverloadState    string  `json:"overload_state"`
		TokenRatio       float64 `json:"token_ratio"`

		// 动态覆盖前缀亲和（第 5 项方案，**纯新增字段**）。
		//
		// 亲和度有三层缩放：前缀原始亲和度（命中收益）→ 负载门控
		// （实例整体忙不忙）→ TPOT 过载保护（decode 压力相对集群的倍数）。
		// 分开暴露才能回答"亲和收益被谁吃掉了"，而只看 affinity_effective
		// 会让两种机制互相抵消、无法归因。
		AffinityOverrideFactor float64 `json:"affinity_override_factor"`
		AffinityOverrideMode   string  `json:"affinity_override_mode"`
		DecodePressureMS       float64 `json:"decode_pressure_ms"`
		DecodePressureValid    bool    `json:"decode_pressure_valid"`
		ClusterPressureMS      float64 `json:"cluster_median_pressure_ms"`
		DecodePressureRatio    float64 `json:"decode_pressure_ratio"`
		AffinityEffective      float64 `json:"affinity_effective"`

		// ---- 第 8 项方案：前缀缓存 × 负载的联合决策（**纯新增字段**）----
		//
		// §8 冻结的字段名：`affinity_raw`（既有）/ `affinity_pressure_penalty`
		// / `affinity_effective`（既有）/ `prefix_hit_tokens`。
		//
		// `affinity_pressure_penalty` 的取值口径**必须写明**，否则两种读法
		// 会得出相反结论：它取的是**生效的惩罚系数**（1 = 没有惩罚、
		// 0 = 亲和被完全打破），与 `affinity_override_factor` 是同一个数。
		// 之所以同时暴露两个名字：前者是冻结接口要求的对外名，
		// 后者是既有字段（不得改名的向后兼容约束）。
		AffinityPressurePenalty float64 `json:"affinity_pressure_penalty"`
		// PrefixJointHitTokens 是该实例最近区间**实际命中**的前缀 token 数，
		// 取自 m7-control 的前缀联合快照。
		//
		// ⚠️ 它**不再叫** `prefix_hit_tokens`：那个键保留 m11 的口径
		// （优先 `prefix_saving_tokens`，否则 M4 累计值，由
		// `prefix_hit_tokens_source` 标明来源）。同一个键三个值源是不可接受的。
		PrefixJointHitTokens int64 `json:"prefix_joint_hit_tokens"`
		// PrefixSavingMS / PrefixSavingPressureRatio 是"这笔亲和划不划算"。
		PrefixSavingMS            float64 `json:"prefix_saving_ms"`
		PrefixSavingPressureRatio float64 `json:"prefix_saving_pressure_ratio"`
		PrefixSavingRatioValid    bool    `json:"prefix_saving_ratio_valid"`
		// AffinityHotShareFactor 是热点前缀的软归属系数（1 = 未超份额上限）。
		AffinityHotShareFactor float64 `json:"affinity_hot_share_factor"`
		// AffinityBenefitSoftenedTotal 是"收益闸"累计生效次数：压力判据本来
		// 要降权/打破亲和，但前缀命中换回的 prefill 时间不少于它压进去的
		// decode 积压，因此整笔保留。
		//
		// 给累计次数而不是给当次的布尔量：当次结论挂在候选明细上，
		// 而候选明细是 M7 的 `ScoreBreakdown`（其新增字段由 **m7-signals**
		// 拥有，见 B15 §0）。在字段所有权冻结期间，M7 用自己拥有的
		// 累计计数保留可归因性，避免"软化发生了但看在眼里什么都没有"。
		AffinityBenefitSoftenedTotal int64 `json:"affinity_benefit_softened_total"`

		// 容量感知评分（改造 1，**纯新增字段**）。
		//
		// 这一组分量的唯一用途是回答"这个候选的 work/capacity 是怎么来的"：
		// 是它上面活多（work_running / work_waiting / work_tokens），
		// 还是它消化得慢（tokens_per_second），还是它被 KV 压力罚了
		// （kv_pressure_penalty）。三者的处置方式完全不同——削峰、换实例、等显存。
		//
		// capacity_source 特别重要：`last` 表示本次**没有**新样本、
		// 沿用的是上一次有效值（这是刻意的设计，避免样本稀疏时抖动），
		// 而 `cluster` / `min` 是兜底值。只看数字无法区分这三者。
		CapacityWork       float64 `json:"capacity_work"`
		CapacityRunning    float64 `json:"capacity_work_running"`
		CapacityWaiting    float64 `json:"capacity_work_waiting"`
		CapacityTokens     float64 `json:"capacity_work_tokens"`
		CapacityTokensPerS float64 `json:"capacity_tokens_per_second"`
		CapacitySource     string  `json:"capacity_source"`
		CapacityStale      bool    `json:"capacity_stale"`
		WaitingSrc         string  `json:"waiting_requests_source"`
		KVPressurePenalty  float64 `json:"kv_pressure_penalty"`
		KVPressureRatio    float64 `json:"kv_pressure_ratio"`
		KVPressureValid    bool    `json:"kv_pressure_valid"`

		// 服务曲线与双预算 slack（**纯新增字段**）。
		//
		// 字段名与共享接口冻结表 §2 逐字对应：predicted_ttft_ms /
		// predicted_tpot_ms / ttft_budget_ms / tpot_budget_ms /
		// ttft_slack_ms / tpot_slack_ms / violation_reason /
		// signal_confidence / prefix_saving_tokens / projected_decode_load。
		//
		// 为什么必须逐个露出来：只看"选中了谁"回答不了"为什么是它"。
		// 预测值与预算放在一起，读者才能自己算比值；松弛量给出"差多少"；
		// 违约原因把"刚踩线"与"超一倍"分开（两者的下一步动作不同）。
		PredictedTTFTMS              float64                       `json:"predicted_ttft_ms"`
		PredictedTPOTMS              float64                       `json:"predicted_tpot_ms"`
		TTFTBudgetMS                 float64                       `json:"ttft_budget_ms"`
		TPOTBudgetMS                 float64                       `json:"tpot_budget_ms"`
		TTFTSlackMS                  float64                       `json:"ttft_slack_ms"`
		TPOTSlackMS                  float64                       `json:"tpot_slack_ms"`
		ViolationReason              string                        `json:"violation_reason"`
		SignalConfidence             string                        `json:"signal_confidence"`
		PrefixSavingTokens           int64                         `json:"prefix_saving_tokens"`
		ProjectedDecodeLoad          float64                       `json:"projected_decode_load"`
		DecodeLoadComparison         *routing.DecodeLoadComparison `json:"decode_load_comparison,omitempty"`
		ProjectedDecodeTokens        int64                         `json:"projected_decode_tokens"`
		ProjectedActiveStreams       float64                       `json:"projected_active_streams"`
		PredictedQueueWaitMS         float64                       `json:"predicted_queue_wait_ms"`
		PredictedPrefillMS           float64                       `json:"predicted_prefill_ms"`
		ShadowPredictedQueueWaitMS   float64                       `json:"shadow_predicted_queue_wait_ms,omitempty"`
		QueuePredictionSource        string                        `json:"queue_prediction_source,omitempty"`
		QueueModelConfidence         string                        `json:"queue_model_confidence,omitempty"`
		QueueModelKneePressure       float64                       `json:"queue_model_knee_pressure,omitempty"`
		QueueModelSlopeMSPerPressure float64                       `json:"queue_model_slope_ms_per_pressure,omitempty"`
		QueueModelSamples            int                           `json:"queue_model_samples,omitempty"`
		QueueModelValid              bool                          `json:"queue_model_valid,omitempty"`
		ServiceAmplification         float64                       `json:"service_amplification"`
		BudgetSource                 string                        `json:"budget_source"`
		ServiceCurveSource           string                        `json:"service_curve_source"`
		TPOTCaliber                  string                        `json:"tpot_caliber"`

		// 窗口运行量（共享接口冻结表 §8 要求的 per-instance 运行量，
		// **纯新增字段**）。它们回答"这个数是实测的还是兜底的"：
		//
		//	knee_concurrency         该实例该档的拐点并发（在线估计或兜底）
		//	sample_count             窗口内有效样本数
		//	confidence               与 signal_confidence 同源（单元格口径）
		//	signal_ts_ms             最近一次样本的时刻（Unix 毫秒）
		//	inflight_output_tokens   在途工作量里属于输出的部分（估算，Token）
		//	decode_throughput_tok_s  **每流**输出吞吐（Token/秒，= 1000/纯 TPOT）
		//	prefix_hit_tokens        后端自报的前缀缓存命中累计 Token（可能无效）
		KneeConcurrency    float64 `json:"knee_concurrency"`
		SampleCount        int     `json:"sample_count"`
		ServiceCellSamples int     `json:"service_cell_samples"`
		Confidence         string  `json:"confidence"`
		// SignalTSMS / DecodeThroughputTokS 只在**有真实来源**时才出现：
		// 写 0 会被读成"实测为零"，而这两个量都不可能真的为零（前者是样本
		// 时刻，后者是 1000/纯TPOT）。因此带 `omitempty`——"未知 ≠ 0"。
		SignalTSMS           int64   `json:"signal_ts_ms,omitempty"`
		InflightOutputTokens float64 `json:"inflight_output_tokens"`
		DecodeThroughputTokS float64 `json:"decode_throughput_tok_s,omitempty"`
		// ServiceCellPrefixHitTokens 是 m7-signals **服务曲线单元格**里的命中
		// Token 数（每输出 Token 口径体系的一员），按 `service_cell_*` 前缀
		// 与 m11 的 `prefix_hit_tokens` 区分——两者是不同物理量。
		ServiceCellPrefixHitTokens float64 `json:"service_cell_prefix_hit_tokens"`
		PrefixHitValid             bool    `json:"prefix_hit_valid"`

		// guard 四元组与亲和收益闸（**纯新增字段**；字段定义由 m7-signals
		// 落地、**值由 m7-control 填**，见 FROZEN-INTERFACES §5 与 routing.md）。
		GuardState            string  `json:"guard_state"`
		TransitionReason      string  `json:"transition_reason"`
		BaselineAgeMS         float64 `json:"baseline_age_ms"`
		PrefixBenefitSoftened bool    `json:"prefix_benefit_softened"`
	}
	// cellAt 取该候选在**本次请求档位**上的窗口读数。
	//
	// 档位从候选明细自己的 `OutputClass` 读（而不是重新算一遍）：
	// 两条路径各算一次必然漂移，而 Explain 的意义就在于"诊断看到的
	// 与决策用的是同一个数"。
	cellAt := func(instanceID, class string) routing.ServiceCell {
		if s.sched == nil {
			return routing.ServiceCell{}
		}
		cls, ok := routing.ParseOutputClass(class)
		if !ok {
			return routing.ServiceCell{}
		}
		cell, _ := s.sched.ServiceCellFor(instanceID, cls)
		return cell
	}
	// 前缀联合决策的 per-instance 运行量（**只读一次**，供全部候选用）。
	// 它与上面 `control`/`prefixJoint` 的取法相同：同一份快照喂给两个形态，
	// 避免"explain 里的命中 token 数"与"实例列表里的"不是同一个数。
	var prefixJoint map[string]routing.PrefixControlView
	if s.sched != nil {
		prefixJoint = s.sched.PrefixControlSnapshot()
	}
	items := make([]map[string]any, 0, len(breakdowns))

	// 每个候选要附带的 per-instance 运行量（冻结 §8）与近期观测。
	//
	// 先在循环外取一次注册中心快照：在循环里各取一次会让同一份响应里
	// 出现"来自不同时刻"的读数，而诊断接口的全部价值就在于
	// "这一屏说的是同一时刻的状态"。
	views := map[string]registry.InstanceView{}
	runtime := map[string]map[string]any{}
	if s.reg != nil {
		for _, v := range s.reg.AllInstances() {
			views[v.ID] = v
			runtime[v.ID] = s.instanceRuntimeFacts(v)
		}
	}
	var control map[string]routing.ControlStateView
	if s.sched != nil {
		control = s.sched.ControlSnapshot()
	}

	for i := range breakdowns {
		b := &breakdowns[i]

		// 服务曲线单元格（本次请求档位）与前缀联合读数：**每个候选各取一次**。
		// 档位从候选明细自己的 `OutputClass` 读，避免两条路径各算一次而漂移。
		cell := cellAt(b.InstanceID, b.OutputClass)
		pj := prefixJoint[b.InstanceID]
		base := item{
			Instance: b.InstanceID, Cost: b.Cost, Contribution: b.Contribution,
			Reserved: reserved[b.InstanceID], TTFTUsedMS: b.RawTTFTMS,
			TTFTStale: b.TTFTStale, AffinityRaw: b.AffinityRaw,
			AffinityGate: b.AffinityGate, Exploration: b.ExplorationBonus,
			InstantGate: b.InstantGate, DispatchGate: b.DispatchGate,
			DispatchShare: b.DispatchShare,
			GPUNorm:       b.GPUNorm, ConcNorm: b.ConcurrencyNorm, QueueNorm: b.QueueNorm,

			TokensInflight:   b.EffectiveTokensInflight,
			EtaMS:            b.EtaMS,
			EtaQueueMS:       b.EtaQueueMS,
			EtaPrefillMS:     b.EtaPrefillMS,
			EtaDecodeMS:      b.EtaDecodeMS,
			EtaSource:        b.EtaSource,
			EtaImputed:       b.EtaImputed,
			DecodeCapacity:   b.DecodeCapacity,
			InstantTPOTMS:    b.InstantTPOTMS,
			InstantTPOTValid: b.InstantTPOTValid,
			OverloadState:    b.OverloadState,
			TokenRatio:       b.TokenRatio,

			AffinityOverrideFactor: b.AffinityOverrideFactor,
			AffinityOverrideMode:   b.AffinityOverrideMode,
			DecodePressureMS:       b.RawDecodePressure,
			DecodePressureValid:    b.DecodePressureValid,
			ClusterPressureMS:      b.ClusterMedianDecodePressure,
			DecodePressureRatio:    b.DecodePressureRatio,
			AffinityEffective:      b.AffinityNorm,

			// 第 8 项：联合决策的对外字段（见 item 的说明）。
			// 它们取自**同一份**前缀收益快照，因此与 `/debug/instances`
			// 里的 `prefix_joint` 是同一个数——两处各算一遍会让
			// "报告里说的"与"页面上看的"分叉。
			//
			// `affinity_pressure_penalty` 与 `affinity_override_factor`
			// **是同一个数**：前者是 B15 §8 冻结的对外名，后者是既有字段名
			// （向后兼容，不得改名）。两者都表示"生效的惩罚系数"，
			// 1 = 没有惩罚、0 = 亲和被完全打破。
			AffinityPressurePenalty:      b.AffinityOverrideFactor,
			PrefixJointHitTokens:         pj.HitTokens,
			PrefixSavingMS:               pj.SavingMS,
			PrefixSavingPressureRatio:    pj.SavingPressureRatio,
			PrefixSavingRatioValid:       pj.RatioValid,
			AffinityHotShareFactor:       pj.HotShareFactor,
			AffinityBenefitSoftenedTotal: pj.BenefitSoftenedTotal,

			// 容量感知评分（改造 1，**纯新增字段**）。
			CapacityWork:       b.CapacityWork,
			CapacityRunning:    b.CapacityWorkRunning,
			CapacityWaiting:    b.CapacityWorkWaiting,
			CapacityTokens:     b.CapacityWorkTokens,
			CapacityTokensPerS: b.CapacityTokensPerSec,
			CapacitySource:     b.CapacitySource,
			CapacityStale:      b.CapacityStale,
			WaitingSrc:         b.WaitingRequestsSource,
			KVPressurePenalty:  b.KVPressurePenalty,
			KVPressureRatio:    b.KVPressureRatio,
			KVPressureValid:    b.KVPressureValid,

			// 服务曲线与双预算 slack（**纯新增字段**，字段名与冻结表 §2 一致）。
			PredictedTTFTMS:              b.PredictedTTFTMS,
			PredictedTPOTMS:              b.PredictedTPOTMS,
			TTFTBudgetMS:                 b.TTFTBudgetMS,
			TPOTBudgetMS:                 b.TPOTBudgetMS,
			TTFTSlackMS:                  b.TTFTSlackMS,
			TPOTSlackMS:                  b.TPOTSlackMS,
			ViolationReason:              b.ViolationReason,
			SignalConfidence:             b.SignalConfidence,
			PrefixSavingTokens:           b.PrefixSavingTokens,
			ProjectedDecodeLoad:          b.ProjectedDecodeLoad,
			DecodeLoadComparison:         b.DecodeLoadComparison,
			ProjectedDecodeTokens:        b.ProjectedDecodeTokens,
			ProjectedActiveStreams:       b.ProjectedActiveStreams,
			PredictedQueueWaitMS:         b.PredictedQueueWaitMS,
			PredictedPrefillMS:           b.PredictedPrefillMS,
			ShadowPredictedQueueWaitMS:   b.ShadowPredictedQueueWaitMS,
			QueuePredictionSource:        b.QueuePredictionSource,
			QueueModelConfidence:         b.QueueModelConfidence,
			QueueModelKneePressure:       b.QueueModelKneePressure,
			QueueModelSlopeMSPerPressure: b.QueueModelSlopeMSPerPressure,
			QueueModelSamples:            b.QueueModelSamples,
			QueueModelValid:              b.QueueModelValid,
			ServiceAmplification:         b.ServiceAmplification,
			BudgetSource:                 b.BudgetSource,
			ServiceCurveSource:           b.ServiceCurveSource,
			TPOTCaliber:                  b.TPOTCaliber,

			// 窗口运行量（§8 的 per-instance 项）。
			KneeConcurrency:            b.KneeConcurrency,
			SampleCount:                b.SampleCount,
			ServiceCellSamples:         b.ServiceCellSamples,
			Confidence:                 b.SignalConfidence,
			SignalTSMS:                 cellTSMS(cell),
			InflightOutputTokens:       cell.InflightOutputTokens,
			DecodeThroughputTokS:       cell.DecodeTokensPerSec,
			ServiceCellPrefixHitTokens: cell.PrefixHitTokens,
			PrefixHitValid:             cell.PrefixHitValid,

			// guard 四元组与亲和收益闸（值由 m7-control 填）。
			GuardState:            b.GuardState,
			TransitionReason:      b.TransitionReason,
			BaselineAgeMS:         b.BaselineAgeMS,
			PrefixBenefitSoftened: b.PrefixBenefitSoftened,
		}

		// 既有字段的 JSON 形状**逐位不变**：先按原结构体序列化一次，
		// 再在上面合并新增键。直接改成 map 手写全部键会有两个风险——
		// 漏写一个既有键（静默破坏向后兼容）、以及 int64 走 float64
		// 丢精度（UseNumber 正是为了避免后者）。
		m, err := structToJSONMap(base)
		if err != nil {
			m = map[string]any{}
		}

		// ---- 冻结 §2：十个调度决策字段（纯新增键）----
		//
		// `?explain=` 里没有 Decision 对象（M7 的 Explain 只返回候选明细），
		// 因此这里只从 `ScoreBreakdown` 解析。**这是与 Pick 的一处已知差异**：
		// 若 M7 把这十个字段只写在 Decision 上，`?explain=` 里就不会出现。
		// 差异本身已登记在 docs/interfaces/api.md。
		for k, v := range projectCandidateFields(nil, b) {
			m[k] = v
		}
		if b.PredictionGuardMode != "" {
			m["prediction_guard"] = map[string]any{
				"mode": b.PredictionGuardMode, "output_class": b.OutputClass,
				"conservative_ttft_ms": b.ConservativeTTFTMS, "residual_samples": b.TTFTResidualSamples,
				"residual_source": b.TTFTResidualSource, "signal_valid": b.TTFTSignalValid,
				"signal_age_ms": b.TTFTSignalAgeMS, "near_best": b.TTFTNearBest,
				"reason": b.PredictionGuardReason,
			}
		}

		// ---- 冻结 §5：守卫四元组（纯新增键）----
		var cv *routing.ControlStateView
		if control != nil {
			if c, ok := control[b.InstanceID]; ok {
				cv = &c
			}
		}
		var view *registry.InstanceView
		if v, ok := views[b.InstanceID]; ok {
			view = &v
		}
		for k, v := range guardFacts(view, cv, b, time.Now()) {
			m[k] = v
		}

		// ---- 冻结 §8：per-instance 运行量（纯新增键）----
		//
		// ⚠️ `nil` **不得覆盖本行已有的真值**：`instanceRuntimeFacts` 现在对三个
		// 条件键是**无条件写**（没有来源就写 `nil`），而本行的
		// `signal_ts_ms` / `decode_throughput_tok_s` 还有一路来自**服务曲线
		// 单元格**（见 `item` 的字段注释）——那是一个真的读数，被 `null` 覆盖
		// 等于把窗口读数抹掉。下面的 `completeFrozenConditionalKeys` 会把这一路
		// 的真伪与来源名补成 `live` / `m11_service_cell`。
		for k, v := range runtime[b.InstanceID] {
			// E3：候选行没有这些键的值键，因此它们的真伪键与来源名在这一面上
			// 只会给一个**不存在**的值键作证。登记表在 projection.go，逐键带理由
			// （不能写成通用规则：M7 的五个透传键也是"没有同名值键"的形态，
			// 而它们被裁决 3 明确要求保持排除）。
			if reason, skip := candidateRowOmittedRuntimeKeys[k]; skip {
				_ = reason
				continue
			}
			if v == nil {
				// ⚠️ 空串与 nil 一样算"**没有值**"：本行的 `confidence` 会被
				// §4 的别名（`signal_confidence` 字符串）落成 `""`，而 §8 的
				// `confidence` 是 M4 的 0..1 浮点。若让 `""` 挡住运行时的
				// `nil`，响应里就会同时出现 `confidence: ""` 与
				// `metrics_confidence_source: "unavailable"`——值在、真伪说没有，
				// 正是 D3 那一类违约。
				if old, ok := m[k]; ok && old != nil && old != "" {
					continue
				}
			}
			m[k] = v
		}
		// `*_source` 的语义三值词汇（上级裁决 1/1c/1d）：M7 拥有取值词汇的
		// 那几个 `*_source` 由**收口点**就地重映射成 `{live, config, unavailable}`，
		// M7 原值搬进 `*_provenance`（带 `m7_` 前缀）。**不改 M7 的代码或
		// 契约**：M7 结构体与 M2 的 `instance_capacity_source` 标签取的都是
		// M7 原值（见 `frozenPassthroughSources` 的说明）。
		//
		// ⚠️ **这里不再直接调用 `remapPassthroughSources`**（修 E2 时留下的
		// 第二次调用）。调用点只能有一个，而它属于收口点
		// `finalizeProjectionRow(faceExplainCandidate, …)`——放在本行会让同一行
		// 被重映射两次，而重映射**不是**幂等的：第二遍的输入已经是冻结三值
		// （`live` 不在 M7 的词汇里），于是被判成 `unavailable`。
		// 实测后果：`budget_source` 等五个 M7 透传键在**真实有来源**时被写成
		// `unavailable`（探针实测 `raw "candidates" -> classify "live"` 之后
		// 又出现 `raw "live" -> classify "unavailable"`）。
		//
		// 为什么现有断言抓不到它：这五个键按裁决 3 **被排除在 R2/R4 之外**
		// （值键只能猜），而 `unavailable` 又是合法三值之一 ⇒ R3 也放行。
		// "排除"换来的代价就是这类缺陷必须由**专门**的用例守（见
		// `TestPassthroughSourceKeepsLiveValueOnRealSignal` 与
		// `TestFinalizeProjectionRowIsIdempotent`）。
		// D2 余项 + 判据 7：`guard_state` / `transition_reason` 必须**有意发射**
		// **合法枚举值**，不能靠 `structToJSONMap` 把结构体零值序列化出来的
		// `""` 带出去。
		//
		// 为什么 `""` 是违规而不是"无值"：冻结 §5 的合法取值只有
		// `normal` / `tail_guard` / `amp_guard`（`transition_reason` 是那 11 个
		// 迁移原因 + M7 的 `none` 哨兵），**没有空串**。把值改成 `null` 也不行
		// ——那是把"这三个键可以 null"的授权（**只授权了 §8-(b) 的三个键**）
		// 再扩一次权，正是 R1 刚犯的错。
		//
		// 三条理由（上级裁决）：
		//   ① §5 是冻结枚举，发 `null` 会让值键违反它自己的冻结类型；
		//   ② `config` 标签本身就是诚实装置：它明说"此值非来自观测"；
		//      控制器关与控制器开但零观测的**认识论地位相同**（都无观测），
		//      同一种编码是原则；
		//   ③ 反对 `slots = 0` 的理由是"数值 0 落在合法值域内、与未知不可
		//      分辨"；枚举 `normal` 不构成这种二义，二义由 `config` 消解。
		if state, _ := m["guard_state"].(string); state == "" {
			m["guard_state"] = routing.GuardStateNormal
			m["guard_state_source"] = sourceRankOf(cv, inputStatic)
			m["guard_state_provenance"] = provenanceDefault
		} else {
			// 值存在 ⇒ 同级真伪键必须存在（"已经有 `*_source` 的键，
			// 既有就必须处处都有"）。输入集与 `guardFacts` 共用同一个
			// `guardStateInputs`，两处不可能漂移。
			if _, has := m["guard_state_source"]; !has {
				m["guard_state_source"] = sourceRankOf(cv, guardStateInputs(cv, state)...)
				m["guard_state_provenance"] = provenanceControl
			}
		}
		if reason, _ := m["transition_reason"].(string); reason == "" {
			// `transition_reason` 落在 §5 的冻结枚举里 ⇒ `""` 与 `guard_state`
			// 的 `""` 同样非法。它在候选行上同样由零值意外发射。
			// **不需要**伴生 `*_source`（判据 3 不要求）—— 这里修的是**取值合法性**，
			// 与"要不要来源键"是两件事。
			m["transition_reason"] = routing.ControlTransitionNone
		}
		// R2/R3/R4 的机械保证点**不在这里**：它由 `finalizeProjectionRow` 在本行
		// 完全构造好之后统一跑（见下面的收口点）。放在中间会让"保证点之后又写进去
		// 的来源键"（例如 `prefix_hit_tokens_source`）落在线外——E2 的教训正是
		// "接了保证点"不等于"接在了正确的位置上"。
		// 冻结枚举字符串字段的**唯一**归一化点：`structToJSONMap` 会把未解析
		// 字段的零值 `""` 当真实值发出去（实测四个键同时中招：`violation_reason`
		// / `signal_confidence` / `guard_state` / `transition_reason`），这里按
		// 登记表换成**冻结表自己定义**的哨兵。
		//
		// ⚠️ `/debug/instances` 的 `signals` 面**不含** `violation_reason` 与
		// `signal_confidence`（它们只出现在 `?explain=` 的候选行上），因此那里
		// 无需归一化；`guard_state` / `transition_reason` 在该面已由
		// `firstNonEmpty` 有意发射。
		normalizeFrozenEnums(m)
		// 冻结 §8 的三个条件键（`slots` / `decode_throughput_tok_s` /
		// `signal_ts_ms`）**恒出现**（上级裁决 §8-(b)）：没有来源时写 `null`
		// 并把原因写进 `*_source`，绝不写 0、也绝不让键消失。
		//
		// 这里必须在**合并之后**做：本行的 `signal_ts_ms` 与
		// `decode_throughput_tok_s` 还有一路来自服务曲线单元格的真值
		// （见上面 `item` 的字段注释），它不是"没有来源"。
		completeFrozenConditionalKeys(m)

		// ---- 冻结 §8：亲和四元组 ----
		//
		// `affinity_raw` / `affinity_effective` 与既有字段
		// `affinity_raw`（已存在）取同一个值，只是保证冻结契约要求的
		// 三个键都在；`affinity_pressure_penalty` 是新增键，
		// 取本次生效的 TPOT 过载保护系数（未启用时精确等于 1.0）。
		m["affinity_raw"] = b.AffinityRaw
		m["affinity_pressure_penalty"] = b.AffinityOverrideFactor
		m["affinity_effective"] = b.AffinityNorm
		// 前缀命中的 token 数：优先取 M7 的 prefix_saving_tokens（本次决策口径），
		// 缺失时回落到 M4 的累计命中计数（实例口径）。两者口径不同，
		// 因此用 `prefix_hit_tokens_source` 标明取的是哪一个。
		if v, ok := m["prefix_saving_tokens"]; ok {
			m["prefix_hit_tokens"] = v
			m["prefix_hit_tokens_source"] = deriveFrozenSource(sourceLive)
			m["prefix_hit_tokens_provenance"] = provenancePrefixSaving
		} else if _, ok := m["prefix_hit_tokens"]; ok {
			m["prefix_hit_tokens_source"] = deriveFrozenSource(sourceLive)
			m["prefix_hit_tokens_provenance"] = provenanceBackendCache
		}
		// ⚠️ D3（上级裁决）：这里**不再**把 `signal_confidence` 拷进 `confidence`。
		//
		// 这两个键**不是同一个物理量**，只是历史上被当成"同一个值两个名字"：
		//
		//	signal_confidence  §4 的**枚举字符串**（high/medium/low/invalid）
		//	confidence         §8 的 **M4 0..1 浮点**（MetricsConfidence）
		//
		// 拷贝会把 §8 的 `confidence` 变成一个字符串（M7 没给时就是 `""`），
		// 于是 `metrics_confidence_source` 去描述一个**不是它前缀所指数值**的
		// 来源——那正是本轮一路在裁的"一个键两个语义"。现在 `confidence`
		// 只由 `instanceRuntimeFacts` 写（不可用时 `null`）。

		// ---- 近期信号：**同一个** DecodeObservation（冻结 §1 的第四处投影）----
		if s.stats != nil {
			if obs, age, ok := s.stats.lastDecodeObservation(b.InstanceID); ok {
				m["decode_observation"] = obs
				m["decode_observation_age_ms"] = age
			}
		}

		items = append(items, finalizeProjectionRow(faceExplainCandidate, m))
	}

	writeJSON(w, map[string]any{
		"model":             model,
		"cluster_median_ms": stats.MedianTTFTMS,
		"cluster_inflight":  stats.TotalConcurrency,
		"healthy":           stats.HealthyCount,
		"candidates":        items,
		// B15 冻结 §2 的可用性自述（**纯新增字段**）。
		//
		// 消费者看到某个候选缺 `predicted_ttft_ms` 时，必须能区分
		// "M7 还没落地"与"这一次这个候选真的没有值"——没有这个字段时
		// 两者在响应里长得一模一样。合并顺序：先 M7 后 M11。
		"m7_projection": map[string]any{
			"available": m7ProjectionAvailable(breakdowns),
			"keys":      projectionKeys,
			"note": "available=false 表示 M7 侧尚未提供冻结 §2 的字段" +
				"（合并顺序：m7-signals → m7-admit → m7-control → l3-m8 → m11-project）；" +
				"available=true 而某个候选缺键表示该候选本次确实没有该值",
		},
		// 第 6 项：网关排队与背压的实时状态（**纯新增字段**）。
		//
		// 队列深度是"背压这一层有没有在工作"的直接证据：非 0 说明有请求
		// 正在等待容量，而不是被立刻拒绝。它随请求进出队列更新，
		// 空闲时保持上一次的值（与 Gauge 的语义一致）。
		"queue": s.queueSnapshot(),
		// 改造 1：各实例当前的实时吞吐估计与它的来源（**纯新增字段**）。
		//
		// 与 queue 同一约定：未启用容量感知评分时返回
		// `{"enabled": false}`，而不是写一组空表——空表会让人以为
		// "机制开着但还没有样本"。
		"capacity": s.capacitySnapshot(),
		// 改造 2：三项准入预算与各实例当前读数的对照（**纯新增字段**）。
		"admission": s.admissionSnapshot(),
		// 改造 3：各 {实例 × 档位} 桶的赤字与累计派发次数（**纯新增字段**）。
		// 后者是"ON 面与 OFF 面请求构成是否一致"最直接的证据。
		"fair_share": s.fairShareSnapshot(),
		// 服务曲线：各 {实例 × 档位} 单元格的实时观测汇总（**纯新增字段**）。
		//
		// 与 queue / capacity 同一约定：未启用 service_curve 策略时也返回
		// 单元格（窗口是观测面），但会带上策略名，便于确认"这轮按哪套准则选点"。
		"service_curve": s.serviceCurveSnapshot(),
	})
}

// serviceCurveSnapshot 汇总服务曲线的窗口读数与生效形态。
func (s *Server) serviceCurveSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.ServiceCurveConfig()
	cells := s.sched.ServiceCurveSnapshot()
	out := make(map[string]any, len(cells))
	for k, v := range cells {
		out[k] = v
	}
	return map[string]any{
		"enabled":     s.sched.Strategy() == routing.StrategyServiceCurve,
		"strategy":    s.sched.Strategy(),
		"description": cfg.ServiceCurveDescription(s.sched.Strategy()),
		"cells":       out,
	}
}

// cellTSMS 把窗口的样本时刻转成 Unix 毫秒（零值返回 0，表示"没有样本"）。
//
// 用毫秒时间戳而不是格式化字符串：报告脚本要把它与访问日志、CSV 的
// 时间轴对齐，时间戳是唯一不会被时区与格式反复折腾的形式。
func cellTSMS(cell routing.ServiceCell) int64 {
	if cell.SignalAt.IsZero() {
		return 0
	}
	return cell.SignalAt.UnixMilli()
}

// capacitySnapshot 汇总容量感知评分的实时状态。
func (s *Server) capacitySnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.CapacityConfig()
	if s.sched.Strategy() != routing.StrategyCapacityAware {
		return map[string]any{
			"enabled":  false,
			"strategy": s.sched.Strategy(),
			"note":     "容量感知评分只在 routing.strategy=capacity_aware 时生效",
		}
	}
	return map[string]any{
		"enabled":           true,
		"tokens_per_second": s.sched.CapacitySnapshot(),
		"source":            s.sched.CapacitySourceSnapshot(),
		"queue_weight":      cfg.QueueWeight,
		"token_weight":      cfg.TokenWeight,
		"target_tokens":     cfg.TargetTokens,
		"kv_hard_threshold": cfg.KVPressureThreshold,
		"kv_exit_threshold": cfg.KVPressureExitThreshold,
		"tie_epsilon":       cfg.TieEpsilon,
	}
}

// admissionSnapshot 汇总网关准入的生效预算与各实例当前读数。
func (s *Server) admissionSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	cfg := s.sched.AdmissionConfig()
	if !cfg.Enabled {
		return map[string]any{"enabled": false}
	}
	obs := s.sched.AdmissionSnapshot()
	instances := make(map[string]any, len(obs))
	for id, o := range obs {
		b := cfg.BudgetFor(id)
		instances[id] = map[string]any{
			"waiting_requests":  o.WaitingRequests,
			"inflight_tokens":   o.InflightTokens,
			"decode_streams":    o.DecodeStreams,
			"max_waiting":       b.MaxWaitingRequests,
			"max_tokens":        b.MaxInflightTokens,
			"max_streams":       b.MaxDecodeStreams,
			"queue_gate_closed": b.MaxWaitingRequests > 0 && o.WaitingRequests >= b.MaxWaitingRequests,
			"cap_gate_closed": (b.MaxInflightTokens > 0 && o.InflightTokens >= b.MaxInflightTokens) ||
				(b.MaxDecodeStreams > 0 && o.DecodeStreams >= b.MaxDecodeStreams),
		}
	}
	return map[string]any{
		"enabled":   true,
		"fallback":  cfg.Fallback,
		"default":   cfg.Default,
		"instances": instances,
	}
}

// fairShareSnapshot 汇总按档公平调度的赤字与派发次数。
func (s *Server) fairShareSnapshot() map[string]any {
	if s.sched == nil {
		return map[string]any{"enabled": false}
	}
	if !s.sched.FairShareEnabled() {
		return map[string]any{"enabled": false}
	}
	return map[string]any{
		"enabled": true,
		"deficit": s.sched.FairShareSnapshot(),
		"granted": s.sched.FairShareGranted(),
	}
}

// queueSnapshot 汇总网关等待队列的实时状态，供诊断接口与测试观察。
//
// 队列未启用时返回 `{"enabled": false}`：写一组 0 会让人以为
// "队列开着且一切空闲"，而实际情况是这一层根本没在工作
// （与 instance_overload_state 未启用时不写入是同一条约定）。
func (s *Server) queueSnapshot() map[string]any {
	var queue *routing.Queue
	if s.sched != nil {
		queue = s.sched.Queue()
	}
	if queue == nil || !queue.Enabled() {
		return map[string]any{"enabled": false}
	}
	st := queue.Stats()
	cfg := queue.Config()
	// `release_wakeups` 原样给出 M7 的**六个键**（两档 × 合并/独立 + 无档位 × 合并/独立）。
	//
	// 为什么必须把原始表暴露出来：M2 的 `routecache_capacity_release_wakeups_total`
	// 只有 `short` / `long` 两个 lane 标签值（标签枚举是 Grafana 红线），
	// 因此 `unspecified` 档的唤醒**进不了指标**，那个家族是唤醒数的**下界**。
	// 没有这里这张表，"下界差了多少"在运行时就无法回答——而"差多少"决定了
	// 下界还能不能当总数用。`release_wakeups_unspecified_total` 直接给出该差值。
	wakeups := st.ReleaseWakeups
	unspecified := wakeups[routing.ReleaseWakeupKey(routing.LaneUnspecified, false)] +
		wakeups[routing.ReleaseWakeupKey(routing.LaneUnspecified, true)]
	return map[string]any{
		"enabled":           true,
		"short_depth":       st.ShortDepth,
		"long_depth":        st.LongDepth,
		"granted":           st.Granted,
		"short_granted":     st.ShortGranted,
		"long_granted":      st.LongGranted,
		"rejected_full":     st.RejectedFull,
		"canceled":          st.Canceled,
		"release_events":    st.ReleaseEvents,
		"release_coalesced": st.ReleaseCoalesced,
		"release_wakeups":   wakeups,
		// 指标面上**丢弃**的那部分（无档位唤醒）：非零即说明下界的缺口有多大。
		"release_wakeups_unspecified_total": unspecified,
		"short_capacity":                    cfg.ShortCapacity,
		"long_capacity":                     cfg.LongCapacity,
		"long_share":                        cfg.LongReservedShare,
		"max_wait_ms":                       cfg.MaxWaitMS,
		"retry_interval_ms":                 cfg.RetryIntervalMS,
		"token_rate":                        cfg.TokenRatePerInstance,
		"token_burst":                       cfg.TokenBurstPerInstance,
	}
}

// controlView 是 `/debug/instances` 的守卫/控制器可解释面（**纯新增**）。
//
// 它存在的理由是四个在别处无法回答的问题：
//
//	① 保护态**为什么出不来**？        → RatioFloor / EffectiveRecover / GuardStall
//	② 恢复条件到底**可不可达**？      → RecoveryReach / GuardCrossUnit
//	③ 槽位是不是被长期钉在下界？      → FloorShare / FloorSamples
//	④ 每一次迁移**是谁干的**？        → TransitionReason + GuardState 的组合
//
// 字段名与取值遵循 B15 共享接口冻结 §5：`guard_state` ∈
// `normal` / `tail_guard` / `amp_guard`，`transition_reason` ∈ 冻结枚举，
// 四元组 `guard_state` / `transition_reason` / `sample_count` /
// `baseline_age_ms` 在实例对象上**平级**暴露（这里再给一份便于整体读取）。
type controlView struct {
	Slots            int64   `json:"slots"`
	GuardState       string  `json:"guard_state"`
	TransitionReason string  `json:"transition_reason"`
	SampleCount      int     `json:"sample_count"`
	BaselineAgeMS    float64 `json:"baseline_age_ms"`
	InGuard          bool    `json:"in_guard"`
	GuardReason      string  `json:"guard_reason,omitempty"`
	GuardEntries     int64   `json:"guard_entries"`
	GuardExits       int64   `json:"guard_exits"`
	Decreases        int64   `json:"decreases"`
	Increases        int64   `json:"increases"`
	WorsenStreak     int     `json:"worsen_streak"`
	StableStreak     int     `json:"stable_streak"`
	LastTailMS       float64 `json:"last_tail_ms"`
	LastBaselineMS   float64 `json:"last_baseline_ms"`
	// FloorShare 是槽位处于下界的样本占比——"slots==1 长期占比接近 100%"
	// 这条禁令的**可断言判据**。
	FloorSamples int64   `json:"floor_samples"`
	FloorShare   float64 `json:"floor_share"`
	// WorsenSamples 是最近一次判定背后的有效样本数（"样本不足不降槽位"）。
	WorsenSamples int `json:"reading_samples"`
	// RatioFloor 是最近一次保护期内观测到的最小比值（0 = 未进入过保护）。
	RatioFloor float64 `json:"ratio_floor"`
	// GuardStall 是"比值下界连续多少个有效窗口未刷新"。
	GuardStall int `json:"guard_stall_windows"`
	// GuardCrossUnit 表示分子与分母口径不同（块口径分子 / Token 口径基线），
	// 即恢复条件**可能**不可达的先验标记。
	GuardCrossUnit bool `json:"guard_cross_unit"`
	// EffectiveRecover 是本次生效的恢复阈值。
	EffectiveRecover float64 `json:"effective_recovery_ratio"`
	// RecoveryReach 为 true 表示**已经观测到**满足恢复阈值的比值，
	// 即比值路径在本次保护期内确实可达（不是"应该可以"）。
	RecoveryReach bool `json:"recovery_reachable"`

	InAmpGuard   bool   `json:"in_amp_guard"`
	AmpReason    string `json:"amp_reason,omitempty"`
	AmpEntries   int64  `json:"amp_entries"`
	AmpExits     int64  `json:"amp_exits"`
	AmpDecreases int64  `json:"amp_decreases"`
	AmpIncreases int64  `json:"amp_increases"`
	AmpKnee      int64  `json:"amp_knee"`
}

// prefixJointView 是 `/debug/instances` 的「前缀缓存 × 负载」联合决策面
// （**纯新增**）。
//
// 它必须同时给出**收益**与**代价**，否则"亲和到底划不划算"无法回答：
// 只看命中的 token 数会把亲和永远说成好事，只看看压力会把亲和永远说成坏事。
type prefixJointView struct {
	// HitTokens 是最近区间**实际命中**的前缀 token 数（来自后端自报计数器）。
	HitTokens      int64 `json:"hit_tokens"`
	HitTokensTotal int64 `json:"hit_tokens_total"`
	// SavingMS 是命中折算出的 prefill 节省（毫秒）。
	SavingMS float64 `json:"prefix_saving_ms"`
	// DecodePressureMS 是同口径的 decode 压力（毫秒）。
	DecodePressureMS float64 `json:"decode_pressure_ms"`
	// SavingPressureRatio 是二者之比：≥1 表示"这笔亲和划算"。
	SavingPressureRatio float64 `json:"prefix_saving_pressure_ratio"`
	RatioValid          bool    `json:"ratio_valid"`
	Samples             int64   `json:"samples"`
	TrackedPrefixes     int     `json:"tracked_prefixes"`
	// MaxShare 是该实例在所有被跟踪前缀上的最大份额；
	// MaxSharePrefix 是它的**脱敏短哈希**（前 8 位，不进标签）。
	MaxShare       float64 `json:"max_prefix_share"`
	MaxSharePrefix string  `json:"max_prefix_share_key,omitempty"`
	// HotShareFactor 是热点前缀**软归属**系数的最小值（1 = 未超份额上限）；
	// HotSharePrefix 是产生该最小系数的前缀短哈希。
	HotShareFactor float64 `json:"affinity_hot_share_factor"`
	HotSharePrefix string  `json:"hot_share_prefix_key,omitempty"`
	// BenefitSoftened 是"收益闸"累计生效次数。
	BenefitSoftened int64 `json:"affinity_benefit_softened_total"`
}

// handleDebugInstances 暴露所有后端实例的实时状态。
//
// 为什么需要这个接口：调度决策依赖显存、并发、EWMA TTFT、队列、错误率等多项
// 信号，若无从查看，出问题时只能靠猜。演示与答辩时，这个接口能直接展示
// "网关看到了什么、据此做了什么"，也是故障演练的观测入口。
//
// 需要鉴权：实例地址属于内部拓扑信息，不应匿名暴露。
// structToJSONMap 把一个响应结构体转成 map，**数字保持字面量精度**。
//
// `/debug/instances?explain=` 的候选行现在由"原结构体 + 新增键"合成。
// 直接手写一个 map 会带来两个风险：漏写一个既有键（静默破坏向后兼容）、
// 以及 int64 经 float64 往返丢精度（超过 2^53 的计数会被改写）。
// `UseNumber` 让解码结果是 `json.Number`（原样字面量），
// 因此再序列化时**逐位不变**。
func structToJSONMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	out := map[string]any{}
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// m7ProjectionAvailable 报告冻结 §2 的字段是否已在 M7 侧落地。
//
// 它存在的理由是可判定性：消费者看到 `?explain=` 里没有
// `predicted_ttft_ms` 时，必须能区分两种完全不同的原因——
//
//	可用性为 false ⇒ 合并顺序还没走到 M7（先 M7 后 M11）
//	可用性为 true 而某个候选缺键 ⇒ 这一次这个候选真的没有该值
//
// 没有这个自述字段时，两者在响应里长得一模一样。
func m7ProjectionAvailable(bs []routing.ScoreBreakdown) bool {
	for i := range bs {
		if _, ok := resolveBinding(m7DecisionBindings[0], &bs[i]); ok {
			return true
		}
	}
	return false
}

// handleDebugInstances 是实例诊断接口。
func (s *Server) handleDebugInstances(w http.ResponseWriter, r *http.Request) {
	// 复位实例状态是修改全局状态的写操作：它清空所有实例的在途计数、
	// EWMA 与熔断状态，并清零调度器的派发份额与预留，影响**所有**租户。
	// 因此必须走管理密钥——只验业务密钥时，任意租户都能反复复位全局
	// 熔断与公平份额状态，既是跨租户的性能 DoS，也能让"过载"判定被
	// 外部随意清除。只读诊断（explain 与信号视图）仍走业务密钥。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if err := s.authorizeAdmin(r); err != nil {
			WriteError(w, err)
			return
		}
	} else if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}

	// 诊断模式：只打分不决策，用于排查调度倾斜。
	//
	// 存在的理由：调度倾斜只看最终流量分布**无法定位**——
	// 必须看到同一时刻各实例的成本分项，才能判断是哪个因子
	// 把决策推向了一侧。它不预留、不改状态，可随时调用。
	if model := r.URL.Query().Get("explain"); model != "" {
		s.explainRouting(w, model)
		return
	}

	// 复位实例状态：在途计数、EWMA、熔断、统计。
	//
	// 对照实验每一轮必须从同一状态开始；在途计数一旦泄漏（某个异常路径
	// 漏掉 OnRequestEnd）会让公平份额门控把实例长期排除，
	// 表现为"所有流量涌向另一个实例"。这个接口是恢复手段，
	// 也是排查这类问题的观测入口。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if s.reg == nil {
			writeJSON(w, map[string]any{"ok": false, "note": "注册中心未启用"})
			return
		}
		instances := s.reg.AllInstances()
		for _, v := range instances {
			if in := s.reg.Get(v.ID); in != nil {
				in.ResetForTest()
			}
		}
		// 同时清空调度器的派发份额历史。
		//
		// 派发份额是跨请求累积的状态：若不清空，对照实验的下一轮
		// 会继承上一轮的倾斜历史，头几秒的门控决策基于旧分布，
		// 两轮就不再是独立样本。预留计数也一并清零。
		if s.sched != nil {
			s.sched.ResetDispatchForTest()
		}
		writeJSON(w, map[string]any{
			"ok":    true,
			"reset": len(instances),
			"note":  "实例在途计数、EWMA、熔断状态与统计已复位；调度器派发份额与预留已清零",
		})
		return
	}

	if s.reg == nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "当前使用 P0 加权轮询基线（-routing=round_robin），未启用注册中心",
		})
		return
	}

	type signalView struct {
		GPUPerc  float64 `json:"gpu_perc"`
		GPUValid bool    `json:"gpu_valid"`
		Inflight int64   `json:"inflight"`
		// Backend*Valid 是各自的有效位。
		//
		// 必须逐字段暴露：一次采集可能只解析到部分指标（不同引擎暴露的
		// 指标集本就不同），把"没采到"显示成 0 会让排查者以为后端真的空闲。
		// 曾经的真机问题就是这样被掩盖的——/metrics 返回 501，
		// 而运行数/队列显示为 0 且看起来"有效"。
		BackendRunning    int64 `json:"backend_running,omitempty"`
		BackendRunningVal bool  `json:"backend_running_valid"`
		QueueDepth        int64 `json:"queue_depth,omitempty"`
		QueueDepthVal     bool  `json:"queue_depth_valid"`
		// MetricsConfidence 是这份负载信号的可信度（0~1）：
		// 采集成功回升、失败减半。用它区分"刚采到的真实值"与"陈旧值"。
		MetricsConfidence float64 `json:"metrics_confidence"`
		MetricsStale      string  `json:"metrics_stale_reason,omitempty"`
		MetricsScrapeOK   bool    `json:"metrics_scrape_success"`
		MetricsScrapedAt  int64   `json:"metrics_scraped_at_unix_ms"`
		MetricsScrapeAge  int64   `json:"metrics_scrape_age_ms"`
		// 后端自报的吞吐与前缀缓存命中计数，用于校准"预计等待时间"
		// 与验证前缀亲和是否真的命中。
		PromptTokensPS           float64 `json:"backend_prompt_tokens_ps,omitempty"`
		PromptTokensPSVal        bool    `json:"backend_prompt_tokens_ps_valid"`
		DecodeTokensPS           float64 `json:"backend_decode_tokens_ps,omitempty"`
		DecodeTokensPSVal        bool    `json:"backend_decode_tokens_ps_valid"`
		PrefixCachedTokens       int64   `json:"backend_prefix_cached_tokens,omitempty"`
		PrefixCachedVal          bool    `json:"backend_prefix_cached_valid"`
		BackendPrefixQueries     int64   `json:"backend_prefix_cache_queries,omitempty"`
		BackendPrefixQueriesVal  bool    `json:"backend_prefix_cache_queries_valid"`
		BackendPrefixHitRate     float64 `json:"backend_prefix_cache_hit_rate,omitempty"`
		BackendPrefixHitRateVal  bool    `json:"backend_prefix_cache_hit_rate_valid"`
		BackendTPOTMS            float64 `json:"backend_tpot_ms,omitempty"`
		BackendTPOTVal           bool    `json:"backend_tpot_valid"`
		BackendDecodeQueue       int64   `json:"backend_decode_queue_depth,omitempty"`
		BackendDecodeQueueVal    bool    `json:"backend_decode_queue_depth_valid"`
		BackendDecodingTokens    int64   `json:"backend_decoding_tokens,omitempty"`
		BackendDecodingTokensVal bool    `json:"backend_decoding_tokens_valid"`
		BackendKVCacheUsage      float64 `json:"backend_kv_cache_usage,omitempty"`
		BackendKVCacheUsageVal   bool    `json:"backend_kv_cache_usage_valid"`

		EWMATTFTMS    float64 `json:"ewma_ttft_ms"`
		EWMAErrorRate float64 `json:"ewma_error_rate"`
		Samples       int64   `json:"samples"`
		SignalAgeMS   int64   `json:"signal_age_ms"`

		// ---- 剩余 Token 工作量与三级过载门 ----
		//
		// 这一组**全部来自网关请求路径**，因此即使后端 /metrics 一个指标
		// 都采不到（本机 Mock 就是这种情况，见上面的 metrics_stale_reason），
		// 它们依然有值。这是排查"实例为什么被判成过载"的第一手证据。
		TokensInflight   int64   `json:"tokens_inflight"`
		ActiveDecode     int64   `json:"active_decode"`
		InstantTPOTMS    float64 `json:"instant_tpot_ms,omitempty"`
		InstantTPOTValid bool    `json:"instant_tpot_valid"`
		EWMATPOTMS       float64 `json:"ewma_tpot_ms,omitempty"`
		EWMATPOTValid    bool    `json:"ewma_tpot_valid"`
		PrefillMSPerTok  float64 `json:"prefill_ms_per_token,omitempty"`
		PrefillValid     bool    `json:"prefill_valid"`
		OverloadState    string  `json:"overload_state,omitempty"`

		// ---- B15 冻结 §8：per-instance 运行量（**纯新增字段**）----
		//
		// 这一组把"这台机器现在的运行状态"补齐到可判定的程度：
		// 拐点、控制器槽位、在途 Token、解码吞吐（含来源）、样本数、
		// 置信度、信号时间戳、守卫状态与基线年龄。
		//
		// 命名与 `?explain=` 的候选行**完全一致**（同一个
		// `instanceRuntimeFacts` 生产）：两个诊断面若各起一套名字，
		// "对着两屏数据排查"就变成了人工翻译。
		//
		// 既有的 `inflight` / `samples` / `signal_age_ms` /
		// `metrics_confidence` / `tokens_inflight` **一字未改**；
		// 新增键与它们并存（`inflight_output_tokens` 与 `tokens_inflight`
		// 取同一个值，只是补上冻结契约要求的名字）。
		KneeConcurrency int64 `json:"knee_concurrency"`
		// ⚠️ 冻结 §8-(b) 的三个条件键在这里**不得带 `omitempty`**：用
		// `omitempty` 把"假 0"换成"键缺失"是被裁决明确否决的形态（§8 的
		// "必须包含"是可判定性要求，键消失时"没有这个数"与"没接线"无法
		// 区分）。不可用时**显式赋 `nil`** ⇒ JSON `null`，与 `?explain=` 的
		// 候选行同形（裁决 2 / 2b）。
		Slots                *int64   `json:"slots"`
		SlotsSource          string   `json:"slots_source"`
		SlotsProvenance      string   `json:"slots_provenance"`
		InflightOutputTok    int64    `json:"inflight_output_tokens"`
		DecodeThroughput     *float64 `json:"decode_throughput_tok_s"`
		ThroughputSource     string   `json:"decode_throughput_source"`
		ThroughputProvenance string   `json:"decode_throughput_provenance"`
		SampleCount          int64    `json:"sample_count"`
		InstantSampleCount   int64    `json:"instant_sample_count"`
		LongRequestSamples   int64    `json:"long_request_samples"`
		// D3：`confidence` 不可用时必须是 **`null`**（此前是无 `omitempty` 的
		// `float64` ⇒ 序列化出 `0`，会被读成"置信度为 0（很低）"）。它的真伪
		// 键改名为 `metrics_confidence_source`：原名的前缀 `confidence` 会让人
		// 以为它描述的是 §4 的别名（字符串），而它描述的其实是 M4 的 0..1 浮点。
		Confidence         *float64 `json:"confidence"`
		MetricsConfSource  string   `json:"metrics_confidence_source"`
		MetricsConfProv    string   `json:"metrics_confidence_provenance"`
		SignalTSMS         *int64   `json:"signal_ts_ms"`
		SignalTSSource     string   `json:"signal_ts_source"`
		SignalTSProvenance string   `json:"signal_ts_provenance"`
		DecodeSignalAgeMS  int64    `json:"decode_signal_age_ms,omitempty"`
		UpdatedTSMS        int64    `json:"updated_ts_ms,omitempty"`
		PrefixHitTokens    int64    `json:"prefix_hit_tokens"`
		PrefixHitValid     bool     `json:"prefix_hit_tokens_valid"`
		PrefixHitRate      float64  `json:"prefix_hit_rate,omitempty"`
		// ❗ 这三个字段**不带 `omitempty`**：值与真伪都是**有意发射**的（受
		// TestGuardStateEmittedDeliberately 守护）——靠 `omitempty` 把空串藏成"键缺失"
		// 会让"没有这个数"与"没接线"无法区分。
		GuardState       string `json:"guard_state"`
		GuardStateSource string `json:"guard_state_source"`
		TransitionReason string `json:"transition_reason"`
		GuardReasonText  string `json:"guard_reason_text,omitempty"`
		// ⚠️ 不带 `omitempty`：来源键恒出现，值键就不能在"值为 0"时消失——
		// 否则会出现 `baseline_age_source: "config"` 而值键**根本不存在**，
		// 那与"没有这个数"长得一模一样（R2 违约）。
		BaselineAgeMS     *float64 `json:"baseline_age_ms"`
		BaselineAgeSource string   `json:"baseline_age_source,omitempty"`
		BaselineMS        float64  `json:"baseline_ms,omitempty"`
		TailMS            float64  `json:"tail_ms,omitempty"`
	}
	type instanceView struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Healthy bool   `json:"healthy"`
		Breaker string `json:"breaker"`
		MaxCtx  int    `json:"max_context"`
		// Reserved 是调度器为该实例预留但尚未释放的名额数。
		// 正常应在个位数以内；持续偏高说明释放路径有泄漏。
		Reserved int        `json:"reserved"`
		Signals  signalView `json:"signals"`
		LastErr  string     `json:"last_error,omitempty"`
		Total    int64      `json:"total_requests"`
		Failures int64      `json:"total_failures"`

		// ---- 守卫四元组与槽位占比（B15 §5，**纯新增字段**）----
		//
		// §5 要求必露 `guard_state` / `transition_reason` / `sample_count` /
		// `baseline_age_ms` 四元组，并要求"slots==1 的样本占比有上界"这条
		// 约束可断言。没有这几个字段时，吸收态（保护态把槽位永久钉在下界）
		// 在诊断面上与"一切正常"长得一样——这正是它历史上被漏掉的原因。
		//
		// `slots` 与四元组平级而不是嵌在 `control` 里：`slots` 是控制器对
		// **准入预算**的直接约束（`capacity:decode_streams` 的生效上限），
		// 排查"请求为什么被挡下"时第一眼要看的就是它。
		// ⚠️ `slots` 在此层**不得带 `omitempty`**，且不可用时必须是 **nil
		// （JSON null）而不是 0**：此前它是无 `omitempty` 的 `int64`，控制器
		// 未启用时原样序列化出 **`slots: 0`**——一个"假 0"，会被读成"控制器
		// 开着且收敛到 0 个槽位"（裁决 2b）。
		//
		// 来源键必须与值键**同层**：`signals.slots_source` 在下一层，**不能**
		// 给这一层的值作证——层级不对等的证据不算证据（裁决 2）。
		Slots            *int64  `json:"slots"`
		SlotsSource      string  `json:"slots_source"`
		SlotsProvenance  string  `json:"slots_provenance"`
		SlotsFloorShare  float64 `json:"slots_floor_share"`
		SlotsFloorSample int64   `json:"slots_floor_samples"`
		GuardState       string  `json:"guard_state"`
		TransitionReason string  `json:"transition_reason"`
		SampleCount      int     `json:"sample_count"`
		BaselineAgeMS    float64 `json:"baseline_age_ms"`
		// Control 是守卫与控制器状态的可解释面（**纯新增**）。
		//
		// 存在理由：`guard_state` 只回答"现在在不在守卫里"，回答不了
		// "它进了几次、出了几次、为什么出不来、恢复条件到底可不可达"。
		// 那四个问题正是本次修订要解决的对象。
		Control     *controlView     `json:"control,omitempty"`
		PrefixJoint *prefixJointView `json:"prefix_joint,omitempty"`
	}

	views := s.reg.AllInstances()
	out := make([]instanceView, 0, len(views))

	// 预留数用于排查"保留名额泄漏"。
	// 泄漏会让公平份额门控把健康实例误判为超额并长期剔除，
	// 表现为请求在网关内挂起而实例看起来完全正常。
	var reserved map[string]int
	if s.sched != nil {
		reserved = s.sched.ReservedSnapshot()
	}
	// 守卫状态与槽位占比：控制器是**带记忆的反馈回路**，
	// 它的"记忆"必须在诊断面上可见（见 controlView 的说明）。
	var control map[string]routing.ControlStateView
	var prefixJoint map[string]routing.PrefixControlView
	if s.sched != nil {
		control = s.sched.ControlSnapshot()
		prefixJoint = s.sched.PrefixControlSnapshot()
	}

	for _, v := range views {
		overload := ""
		if s.sched != nil {
			overload = s.sched.OverloadSnapshot()[v.ID]
		}
		// B15 冻结 §8 的 per-instance 运行量：与 `?explain=` 共用同一个
		// 生产函数，两个面因此永远同源。
		facts := s.instanceRuntimeFacts(v)
		iv := instanceView{
			ID:       v.ID,
			Model:    v.Model,
			Healthy:  v.Healthy,
			Breaker:  v.Breaker.String(),
			MaxCtx:   v.MaxCtx,
			Reserved: reserved[v.ID],
			Signals: signalView{
				GPUPerc:                  v.Signals.GPUUsage,
				GPUValid:                 v.Signals.GPUValid,
				Inflight:                 v.Signals.Concurrency,
				BackendRunning:           v.Signals.BackendRunning,
				BackendRunningVal:        v.Signals.BackendRunningVal,
				QueueDepth:               v.Signals.QueueDepth,
				QueueDepthVal:            v.Signals.QueueDepthVal,
				MetricsConfidence:        v.Signals.MetricsConfidence,
				MetricsStale:             v.Signals.MetricsStaleReason,
				MetricsScrapeOK:          metricsScrapeSucceeded(v.Signals),
				MetricsScrapedAt:         v.Signals.MetricsScrapedAt.UnixMilli(),
				MetricsScrapeAge:         elapsedMillis(v.Signals.MetricsScrapedAt),
				PromptTokensPS:           v.Signals.BackendPromptTokensPS,
				PromptTokensPSVal:        v.Signals.BackendPromptTokensPSVal,
				DecodeTokensPS:           v.Signals.BackendDecodeTokensPS,
				DecodeTokensPSVal:        v.Signals.BackendDecodeTokensPSVal,
				PrefixCachedTokens:       v.Signals.BackendPrefixCachedTokens,
				PrefixCachedVal:          v.Signals.BackendPrefixCachedTokensVal,
				BackendPrefixQueries:     v.Signals.BackendPrefixCacheQueries,
				BackendPrefixQueriesVal:  v.Signals.BackendPrefixCacheQueriesVal,
				BackendPrefixHitRate:     v.Signals.BackendPrefixCacheHitRate,
				BackendPrefixHitRateVal:  v.Signals.BackendPrefixCacheHitRateVal,
				BackendTPOTMS:            v.Signals.BackendTPOTMS,
				BackendTPOTVal:           v.Signals.BackendTPOTMSVal,
				BackendDecodeQueue:       v.Signals.DecodeQueueDepth,
				BackendDecodeQueueVal:    v.Signals.DecodeQueueDepthVal,
				BackendDecodingTokens:    v.Signals.DecodingTokens,
				BackendDecodingTokensVal: v.Signals.DecodingTokensVal,
				BackendKVCacheUsage:      v.Signals.KVCacheUsage,
				BackendKVCacheUsageVal:   v.Signals.KVCacheUsageVal,
				EWMATTFTMS:               v.Signals.EWMATTFTMS,
				EWMAErrorRate:            v.Signals.EWMAErrorRate,
				Samples:                  v.Signals.EWMASamples,
				SignalAgeMS:              v.Signals.WithElapsed().Milliseconds(),

				TokensInflight:   v.Signals.TokensInflight,
				ActiveDecode:     v.Signals.ActiveDecode,
				InstantTPOTMS:    v.Signals.InstantTPOTMS,
				InstantTPOTValid: v.Signals.InstantTPOTSamples > 0,
				EWMATPOTMS:       v.Signals.EWMATPOTMS,
				EWMATPOTValid:    v.Signals.EWMATPOTSamples > 0,
				PrefillMSPerTok:  v.Signals.EWMAPrefillMSPerToken,
				PrefillValid:     v.Signals.PrefillSamples > 0,
				OverloadState:    overload,

				// ---- B15 冻结 §8（纯新增）----
				KneeConcurrency:      factInt64(facts, "knee_concurrency"),
				Slots:                factInt64Ptr(facts, "slots"),
				SlotsSource:          factString(facts, "slots_source"),
				SlotsProvenance:      factString(facts, "slots_provenance"),
				InflightOutputTok:    v.Signals.TokensInflight,
				DecodeThroughput:     factFloatPtr(facts, "decode_throughput_tok_s"),
				ThroughputSource:     factString(facts, "decode_throughput_source"),
				ThroughputProvenance: factString(facts, "decode_throughput_provenance"),
				SampleCount:          v.Signals.EWMATPOTSamples,
				InstantSampleCount:   v.Signals.InstantTPOTSamples,
				LongRequestSamples:   v.Signals.LongRequestSamples,
				Confidence:           factFloatPtr(facts, "confidence"),
				MetricsConfSource:    factString(facts, "metrics_confidence_source"),
				MetricsConfProv:      factString(facts, "metrics_confidence_provenance"),
				SignalTSMS:           factInt64Ptr(facts, "signal_ts_ms"),
				SignalTSSource:       factString(facts, "signal_ts_source"),
				SignalTSProvenance:   factString(facts, "signal_ts_provenance"),
				DecodeSignalAgeMS:    factInt64(facts, "decode_signal_age_ms"),
				UpdatedTSMS:          factInt64(facts, "updated_ts_ms"),
				PrefixHitTokens:      v.Signals.BackendPrefixCachedTokens,
				PrefixHitValid:       v.Signals.BackendPrefixCachedTokensVal,
				PrefixHitRate:        factFloat(facts, "prefix_hit_rate"),
				GuardState:           firstNonEmpty(factString(facts, "guard_state"), routing.GuardStateNormal),
				GuardStateSource:     firstNonEmpty(factString(facts, "guard_state_source"), sourceConfig),
				TransitionReason:     firstNonEmpty(factString(facts, "transition_reason"), routing.ControlTransitionNone),
				GuardReasonText:      factString(facts, "guard_reason_text"),
				BaselineAgeMS:        factFloatPtr(facts, "baseline_age_ms"),
				BaselineAgeSource:    factString(facts, "baseline_age_source"),
				BaselineMS:           factFloat(facts, "baseline_ms"),
				TailMS:               factFloat(facts, "tail_ms"),
			},
			LastErr:  v.LastErr,
			Total:    v.Total,
			Failures: v.Failures,

			// 默认值：控制器未启用（或该实例还没有任何判定）时它们必须
			// 仍然是**合法且自解释**的，而不是空串或缺失——空串会让
			// "没开控制器"与"开了但状态未知"无法区分。
			GuardState:       routing.GuardStateNormal,
			TransitionReason: routing.ControlTransitionNone,
			// 与真值键**同层**的真伪与来源名（裁决 2）：没有 cv 条目时
			// 这一层的 `slots` 是 `null`，真伪必须是 `unavailable`，
			// **不能**留空串（空串与"取值不在冻结词汇内"无法区分）。
			SlotsSource:     sourceUnavailable,
			SlotsProvenance: "",
		}
		if cv, ok := control[v.ID]; ok {
			// 与 `instanceRuntimeFacts` 用**同一条判据、同一个 helper**：
			// `Slots <= 0` 表示控制器未启用（不得写成假 0）；真伪由
			// `slotsFrozenSource` 按格序给出（零观测 ⇒ config，不是 live）。
			if cv.Slots > 0 {
				slot := cv.Slots
				iv.Slots = &slot
				iv.SlotsSource = slotsFrozenSource(&cv)
				iv.SlotsProvenance = provenanceControl
			}
			iv.GuardState = cv.GuardStateName()
			iv.TransitionReason = cv.TransitionReasonName()
			iv.SampleCount = cv.SampleCount
			iv.BaselineAgeMS = cv.BaselineAgeMS
			iv.SlotsFloorShare = cv.FloorShare
			iv.SlotsFloorSample = cv.FloorSamples
			iv.Control = &controlView{
				Slots:            cv.Slots,
				GuardState:       cv.GuardStateName(),
				TransitionReason: cv.TransitionReasonName(),
				SampleCount:      cv.SampleCount,
				BaselineAgeMS:    cv.BaselineAgeMS,
				InGuard:          cv.InGuard,
				GuardReason:      cv.GuardReason,
				GuardEntries:     cv.GuardEntries,
				GuardExits:       cv.GuardExits,
				Decreases:        cv.Decreases,
				Increases:        cv.Increases,
				WorsenStreak:     cv.WorsenStreak,
				StableStreak:     cv.StableStreak,
				LastTailMS:       cv.LastTailMS,
				LastBaselineMS:   cv.LastBaseMS,
				FloorSamples:     cv.FloorSamples,
				FloorShare:       cv.FloorShare,
				WorsenSamples:    cv.WorsenSamples,
				RatioFloor:       cv.RatioFloor,
				GuardStall:       cv.GuardStall,
				GuardCrossUnit:   cv.GuardCrossUnit,
				EffectiveRecover: cv.EffectiveRecovery,
				RecoveryReach:    cv.InGuard && cv.RatioFloor > 0 && cv.RatioFloor <= cv.EffectiveRecovery,
				InAmpGuard:       cv.InAmpGuard,
				AmpReason:        cv.AmpReason,
				AmpEntries:       cv.AmpEntries,
				AmpExits:         cv.AmpExits,
				AmpDecreases:     cv.AmpDecreases,
				AmpIncreases:     cv.AmpIncreases,
				AmpKnee:          cv.AmpKnee,
			}
		}
		if pv, ok := prefixJoint[v.ID]; ok {
			iv.PrefixJoint = &prefixJointView{
				HitTokens:           pv.HitTokens,
				HitTokensTotal:      pv.HitTokensTotal,
				SavingMS:            pv.SavingMS,
				DecodePressureMS:    pv.DecodePressureMS,
				SavingPressureRatio: pv.SavingPressureRatio,
				RatioValid:          pv.RatioValid,
				Samples:             pv.Samples,
				TrackedPrefixes:     pv.TrackedPrefixes,
				MaxShare:            pv.MaxShare,
				MaxSharePrefix:      pv.MaxSharePrefix,
				HotShareFactor:      pv.HotShareFactor,
				HotSharePrefix:      pv.HotSharePrefix,
				BenefitSoftened:     pv.BenefitSoftenedTotal,
			}
		}
		out = append(out, iv)
	}

	// ---- 两个实例面的唯一收口点（E2）----
	//
	// `instances[]` 与 `instances[].signals` 是**两个**独立的投影面，而上一版的
	// R2/R3/R4 保证点只接在 `?explain=` 的候选行分支里 ⇒ 这两个面**完全没有**
	// 保证（裁决范围写的是"每一个投影面"）。这里把结构体面转成 map 面并逐面
	// 跑同一个 `finalizeProjectionRow`，保证点因此不再依赖"某个分支记得调用"。
	//
	// 转 map 的代价是对象内的键序从"结构体字段序"变成"字典序"。JSON 对象无序，
	// 键集合与取值逐位不变（`structToJSONMap` 用 `UseNumber` 保住字面量精度），
	// 因此对消费者无影响；但**以字节比对诊断响应**的脚本需要按 JSON 语义比较。
	finalizeInstanceFaces := func(views []instanceView) []map[string]any {
		outMaps := make([]map[string]any, 0, len(views))
		for i := range views {
			m, err := structToJSONMap(views[i])
			if err != nil {
				// 序列化失败不该发生；退回未收口的形态会让保证点静默失效，
				// 因此显式构造一个可判定的行，而不是绕过收口。
				m = map[string]any{"id": views[i].ID, "projection_error": err.Error()}
			}
			if sig, ok := m["signals"].(map[string]any); ok {
				m["signals"] = finalizeProjectionRow(faceInstancesSignals, sig)
			}
			outMaps = append(outMaps, finalizeProjectionRow(faceInstancesEntry, m))
		}
		return outMaps
	}

	resp := map[string]any{"enabled": true, "instances": finalizeInstanceFaces(out)}
	if sch := s.sched; sch != nil {
		decisions, filteredOut := sch.Stats()
		resp["scheduler"] = map[string]any{
			"weights":            sch.Weights(),
			"decisions_total":    decisions,
			"no_candidate_total": filteredOut,
		}
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, resp)
}

// metricsScrapeSucceeded reports whether a usable backend scrape has been
// accepted and has not since been marked stale. It deliberately does not
// treat gateway-local concurrency or request-path TPOT as scrape evidence.
func metricsScrapeSucceeded(signals registry.Signals) bool {
	fieldValid := signals.GPUValid || signals.BackendRunningVal || signals.QueueDepthVal ||
		signals.BackendPromptTokensPSVal || signals.BackendDecodeTokensPSVal ||
		signals.BackendPrefixCachedTokensVal || signals.BackendPrefixCacheQueriesVal
	return fieldValid && !signals.MetricsScrapedAt.IsZero() && signals.MetricsConfidence > 0 && signals.MetricsStaleReason == ""
}

func elapsedMillis(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return time.Since(at).Milliseconds()
}

// ---------------------------------------------------------------- 内部工具

// authorize 校验 API Key，支持 Authorization: Bearer 与 api-key 两种头。
func (s *Server) authorize(r *http.Request) *APIError {
	if len(s.keys) == 0 && s.anonOK {
		return nil
	}
	key := extractAPIKey(r)
	if key == "" {
		return ErrMissingAPIKey()
	}
	if _, ok := s.keys[key]; !ok {
		return ErrInvalidAPIKey()
	}
	return nil
}

// authorizeAdmin 校验管理接口（/admin/*）的调用者。
//
// 与 authorize 的关键区别：管理接口能改路由拓扑（摘除模型、热加载后端地址），
// 因此**不能**与业务接口共用同一份密钥白名单——否则任何能调推理接口的业务方
// 都能改拓扑，这是权限提升而不只是便利性问题。
//
// 校验顺序：
//  1. 配了 admin_api_keys → 只认这些密钥（业务密钥即使有效也被拒）。
//  2. 没配 admin_api_keys 且 AllowAdminWithAPIKey=true → 回落到业务密钥，
//     用于演示环境；这是**显式**打开的行为，不是默认。
//  3. 都没配 → 403 并说明怎么配，而不是默默放行。
func (s *Server) authorizeAdmin(r *http.Request) *APIError {
	if len(s.adminKeys) == 0 {
		if s.allowAdminWithAPIKey && len(s.keys) > 0 {
			return s.authorize(r)
		}
		return ErrAdminDisabled()
	}
	key := extractAPIKey(r)
	if key == "" {
		return ErrMissingAPIKey()
	}
	if _, ok := s.adminKeys[key]; !ok {
		return ErrAdminForbidden()
	}
	return nil
}

// extractAPIKey 从请求头中提取密钥。
func extractAPIKey(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
			return strings.TrimSpace(h[7:])
		}
		return strings.TrimSpace(h)
	}
	if h := r.Header.Get("api-key"); h != "" {
		return strings.TrimSpace(h)
	}
	if h := r.Header.Get("x-api-key"); h != "" {
		return strings.TrimSpace(h)
	}
	return ""
}

// candidatesFor 取出某模型的候选实例。
func (s *Server) candidatesFor(model string) []routing.Candidate {
	m := s.cands.Load()
	if m == nil {
		return nil
	}
	return (*m)[model]
}

// classifyUpstreamError 把底层网络错误映射为可读的上游错误。
func (s *Server) classifyUpstreamError(endpoint string, err error) *APIError {
	if errors.Is(err, context.DeadlineExceeded) {
		return &APIError{
			Message: "后端推理服务响应超时: " + endpoint,
			Type:    ErrTypeTimeout,
			Code:    "upstream_timeout",
		}
	}
	if errors.Is(err, context.Canceled) {
		return &APIError{
			Message: "请求已被取消。",
			Type:    ErrTypeAPI,
			Code:    "request_canceled",
		}
	}
	return ErrUpstreamUnreachable(endpoint, err.Error())
}

// writeErr 写出错误响应。
func (s *Server) writeErr(w http.ResponseWriter, requestID string, err *APIError) {
	w.Header().Set("X-Request-Id", requestID)
	WriteError(w, err)
}

// logAccess 输出一条访问日志，并记录请求级指标。
// 网关内部错误同时以 error 级输出，便于在日志里快速筛出异常。
func (s *Server) logAccess(fields map[string]any, start time.Time) {
	closeRequestExecution(fields, start)
	if observation := scalarObservationOf(fields); observation != nil {
		delete(fields, scalarObservationField)
		fields["gateway_observation"] = observation.snapshot(time.Now())
	}
	// 指标记录放在这里而不是各个返回点：logAccess 是所有路径的必经之处
	// （正常、错误、取消都经过），在这里记录可以保证不漏记。
	// 曾出现过"某个返回分支忘了记指标"导致监控长期偏低的教训。
	s.recordRequestMetrics(fields, start)
	if _, ok := fields["queue_wait_ms"]; ok {
		fields["queue_wait_observed"] = true
	}
	s.observeFlow(fields)
	s.observeMissTail(fields)

	// 分段归因：取出私有时间线并写入样本缓冲。
	//
	// 必须在写访问日志**之前**删除该键，否则这个指针会被序列化进日志正文
	// （既无用又难看）。
	if phases, ok := fields[phaseTimelineField].(*phaseTimeline); ok {
		delete(fields, phaseTimelineField)
		s.observePhases(phases, fields)
	}

	// 冻结 §1 / 任务书要求：**每一条**请求都要带可判定其 TPOT 口径的字段。
	// 幂等——已经产生过 DecodeObservation 的请求会直接返回。
	s.finalizeDecodeCaliber(fields)

	if s.log == nil {
		return
	}
	fields["duration_ms"] = time.Since(start).Milliseconds()
	status, _ := fields["status"].(int)
	if status >= 500 {
		s.log.Error("request", fields)
		return
	}
	if status >= 400 {
		s.log.Warn("request", fields)
		return
	}
	s.log.Info("request", fields)
}

// recordDecisionEvidence runs strictly after Pick has selected/reserved an
// instance. It copies the immutable values captured by Scheduler; it performs
// no registry reads and cannot feed values back into scoring or selection.
func (s *Server) recordDecisionEvidence(fields map[string]any, dec *routing.Decision, selected string) {
	if dec == nil || selected == "" || dec.DecidedAt.IsZero() {
		return
	}
	scalarObservationOf(fields).capacityChoice(dec.Capacity)
	if dec.DecodeGuard != nil {
		fields["decode_guard_decision"] = dec.DecodeGuard
	}
	// Preserve the selected backend's decision-time prediction for completion
	// calibration. The nested evidence is diagnostic; M11 needs these scalar
	// values on the request record to pair them with the eventual backend TTFT.
	fields["output_class"] = dec.OutputClass
	fields["estimated_prompt_tokens"] = dec.PromptTokens
	fields["expected_output_tokens"] = dec.ExpectedOutputTokens
	if dec.InputClass != "" {
		fields["input_class"] = dec.InputClass
	}
	for _, candidate := range dec.Candidates {
		if candidate.InstanceID == selected {
			fields["predicted_ttft_ms"] = candidate.PredictedTTFTMS
			fields["predicted_queue_wait_ms"] = candidate.PredictedQueueWaitMS
			fields["predicted_prefill_ms"] = candidate.PredictedPrefillMS
			fields["queue_pressure_at_decision"] = candidate.ProjectedActiveStreams
			fields["service_curve_amplification"] = candidate.ServiceAmplification
			if candidate.ServiceAmplification > 0 {
				fields["service_curve_base_tpot_ms"] = candidate.PredictedTPOTMS / candidate.ServiceAmplification
			}
			fields["backend_identity_generation"] = candidate.BackendIdentityGeneration
			break
		}
	}
	// Selected prediction/identity fields above also serve calibration and metrics.
	// Full candidate evidence is optional and can dominate high-RPS allocations.
	if cfg := s.cfg.Load(); cfg != nil && cfg.Routing.LogDecisions != nil && !*cfg.Routing.LogDecisions {
		return
	}
	inputs := make([]map[string]any, 0)
	candidateIDs := make([]string, 0, len(dec.Candidates))
	scores := make([]map[string]any, 0, len(dec.Candidates))
	selectionReason := dec.PredictionGuardReason
	for _, c := range dec.Candidates {
		candidateIDs = append(candidateIDs, c.InstanceID)
		scores = append(scores, map[string]any{
			"backend_id": c.InstanceID, "output_class": c.OutputClass,
			"backend_identity_generation": c.BackendIdentityGeneration,
			"selected_by_scheduler":       c.InstanceID == selected, "selection_strategy": dec.Strategy,
			"cost": c.Cost, "cost_unit": c.CostUnit,
			"contributions": c.Contribution, "service_curve_source": c.ServiceCurveSource,
			"signal_confidence": c.SignalConfidence, "predicted_ttft_ms": c.PredictedTTFTMS,
			"predicted_tpot_ms":                 c.PredictedTPOTMS,
			"predicted_queue_wait_ms":           c.PredictedQueueWaitMS,
			"predicted_prefill_ms":              c.PredictedPrefillMS,
			"ttft_budget_ms":                    c.TTFTBudgetMS,
			"tpot_budget_ms":                    c.TPOTBudgetMS,
			"ttft_slack_ms":                     c.TTFTSlackMS,
			"tpot_slack_ms":                     c.TPOTSlackMS,
			"max_slack_ratio":                   c.MaxSlackRatio,
			"violation_reason":                  c.ViolationReason,
			"shadow_predicted_queue_wait_ms":    c.ShadowPredictedQueueWaitMS,
			"queue_prediction_source":           c.QueuePredictionSource,
			"queue_model_confidence":            c.QueueModelConfidence,
			"queue_model_knee_pressure":         c.QueueModelKneePressure,
			"queue_model_slope_ms_per_pressure": c.QueueModelSlopeMSPerPressure,
			"queue_model_samples":               c.QueueModelSamples,
			"queue_model_valid":                 c.QueueModelValid,
			"service_curve_amplification":       c.ServiceAmplification,
			"service_curve_base_tpot_ms": func() float64 {
				if c.ServiceAmplification <= 0 {
					return 0
				}
				return c.PredictedTPOTMS / c.ServiceAmplification
			}(),
			"projected_decode_load": c.ProjectedDecodeLoad, "projected_decode_tokens": c.ProjectedDecodeTokens,
			"decode_load_comparison":                      c.DecodeLoadComparison,
			"projected_active_streams":                    c.ProjectedActiveStreams,
			"conservative_ttft_ms":                        c.ConservativeTTFTMS,
			"ttft_underestimate_q_ms":                     c.TTFTUnderestimateQMS,
			"ttft_residual_samples":                       c.TTFTResidualSamples,
			"ttft_residual_source":                        c.TTFTResidualSource,
			"ttft_signal_age_ms":                          optionalAge(c.TTFTSignalAgeMS, c.TTFTSignalValid),
			"ttft_signal_valid":                           c.TTFTSignalValid,
			"ttft_stale_penalty_ms":                       c.TTFTStalePenaltyMS,
			"ttft_uncertainty_ms":                         c.TTFTUncertaintyMS,
			"ttft_near_best":                              c.TTFTNearBest,
			"prediction_guard_capacity_tokens_per_second": c.PredictionGuardCapacityTokensPS,
			"prediction_guard_capacity_source":            c.PredictionGuardCapacitySource,
			"prediction_guard_capacity_valid":             c.PredictionGuardCapacityValid,
			"prediction_guard_mode":                       c.PredictionGuardMode,
			"prediction_guard_reason":                     c.PredictionGuardReason,
		})
		if c.Capacity != nil {
			scores[len(scores)-1]["capacity_observation"] = *c.Capacity
		}
		for _, in := range c.DecisionInputs {
			ageMS := any(nil)
			var sampleAt any
			if !in.SourceSampleAt.IsZero() {
				sampleAt = in.SourceSampleAt
				ageMS = float64(dec.DecidedAt.Sub(in.SourceSampleAt).Microseconds()) / 1000
			}
			inputs = append(inputs, map[string]any{
				"candidate_backend_id": c.InstanceID, "field": in.Field, "value": in.Value,
				"valid": in.Valid, "participated": in.Participated, "source": in.Source, "source_sample_timestamp": sampleAt,
				"age_at_decision_ms": ageMS, "fallback_used": in.FallbackUsed,
				"fallback_reason": in.FallbackReason,
			})
		}
	}
	snapshot := map[string]any{
		"request_id": fields["request_id"], "trace_index": fields["trace_index"],
		"snapshot_timestamp": dec.DecidedAt, "decision_timestamp": dec.DecidedAt, "candidate_backend_ids": candidateIDs,
		"candidate_scores": scores, "fields": inputs, "selected_backend": selected,
		"decision_backend_matches_scheduler_choice": selected == dec.Chosen,
		"prediction_guard_mode":                     dec.PredictionGuardMode,
		"prediction_guard_selection_reason":         selectionReason,
		"rejected_candidates":                       dec.Rejected,
	}
	allFallbacks := false
	allBackendOnly := true
	for _, in := range inputs {
		if in["participated"] == true {
			if in["fallback_used"] == true {
				allFallbacks = true
			}
			if in["source"] != "backend_scrape" {
				allBackendOnly = false
			}
		}
	}
	snapshot["fallback_used"] = allFallbacks
	snapshot["full_backend_telemetry"] = allBackendOnly && !allFallbacks
	switch {
	case allFallbacks:
		snapshot["telemetry_provenance_class"] = "mixed_with_fallback"
	case !allBackendOnly:
		snapshot["telemetry_provenance_class"] = "mixed_backend_and_nonbackend"
	default:
		snapshot["telemetry_provenance_class"] = "backend_scrape_only"
	}
	fields["route_decision_evidence"] = appendEvidence(fields["route_decision_evidence"], snapshot)
}

// parseMockStageTiming validates the optional online Mock header. Because the
// response arrives after routing, this measurement can calibrate later requests only.
func parseMockStageTiming(header string) (queueMS, prefillMS float64, ok bool) {
	if header == "" {
		return 0, 0, false
	}
	parts := strings.Split(header, ";")
	values := make(map[string]string, len(parts))
	for _, part := range parts {
		key, value, found := strings.Cut(part, "=")
		if !found || key == "" || value == "" {
			return 0, 0, false
		}
		if _, exists := values[key]; exists {
			return 0, 0, false
		}
		values[key] = value
	}
	if values["contract"] != "mock_stage_v1" {
		return 0, 0, false
	}
	queueMS, errQ := strconv.ParseFloat(values["queue_ms"], 64)
	prefillMS, errP := strconv.ParseFloat(values["prefill_ms"], 64)
	if errQ != nil || errP != nil || queueMS < 0 || prefillMS < 0 ||
		math.IsNaN(queueMS) || math.IsInf(queueMS, 0) || math.IsNaN(prefillMS) || math.IsInf(prefillMS, 0) {
		return 0, 0, false
	}
	return queueMS, prefillMS, true
}

func optionalAge(ageMS float64, valid bool) any {
	if !valid {
		return nil
	}
	return ageMS
}

func appendEvidence(existing any, item map[string]any) []map[string]any {
	if list, ok := existing.([]map[string]any); ok {
		return append(list, item)
	}
	return []map[string]any{item}
}

// rewriteModel 只替换 JSON 顶层的 model 字段，其余字节保持不变。
//
// 采用 map 解码后重编码会丢失字段顺序、整数精度（大整数会变浮点）和
// 未知字段，因此这里改用 json.RawMessage 逐字段搬运。
func rewriteModel(body []byte, backendModel string) ([]byte, error) {
	// 对外名与后端名相同时，整段重编码只是把同一份大请求体再解析再序列化一遍。
	// 字节原样返回与“改写后的 model 仍是这个名字”语义相同，且不会碰到 messages。
	if current, ok := topLevelJSONString(body, "model"); ok && current == backendModel {
		return body, nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(backendModel)
	if err != nil {
		return nil, err
	}
	raw["model"] = encoded
	return json.Marshal(raw)
}

// clientIP 提取客户端地址，用于日志与后续的按来源限流。
func clientIP(r *http.Request) string {
	if v := r.Header.Get("X-Forwarded-For"); v != "" {
		if i := strings.IndexByte(v, ','); i > 0 {
			return strings.TrimSpace(v[:i])
		}
		return strings.TrimSpace(v)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ---- request_id 生成 ----

var requestCounter uint64

// newRequestID 生成一个按时间有序、进程内唯一的请求 ID。
// 格式：req_<39位毫秒时间戳>_<进程内自增序号>_<4字节随机数>
func newRequestID() string {
	n := atomic.AddUint64(&requestCounter, 1)
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// 随机源不可用时退化为时间纳秒，仍然保持唯一性可达。
		return "req_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" +
			strconv.FormatUint(n, 10) + "_" + strconv.FormatInt(time.Now().UnixNano()&0xffff, 16)
	}
	return "req_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" +
		strconv.FormatUint(n, 10) + "_" + hex.EncodeToString(b[:])
}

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
