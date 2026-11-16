// --- 模块边界声明 ---
// 模块: M12 进程装配 (cmd/gateway/)
// 职责: 组合根——读配置、构造对象、注入依赖、管理启停生命周期。只做装配，不含业务逻辑。
// 允许修改: 本文件、cmd/gateway/ 下的文件。
// 禁止修改: 不得在装配层实现业务规则；默认值必须来自各模块的 DefaultConfig / DefaultOptions。
// 接口文档: docs/interfaces/gateway.md
// 改接口时必须同步: docs/interfaces/gateway.md
// ---

// Command gateway 是 RouteCache Gateway 的入口。
//
// RouteCache Gateway 是赛题七"MaaS 平台的智能路由与多级缓存引擎设计"的
// 实现载体：位于业务调用方与大模型推理服务之间，负责协议接入、模型管理、
// 负载感知调度与多级缓存，使业务方只需修改 base_url 即可获得优化收益。
//
// 当前进度：P1（智能路由）
//   - P0 能力：OpenAI 兼容接入、流式透传、鉴权、错误码、结构化日志
//   - P1 新增：实例注册中心、主动健康探测、三态熔断、被动错误统计、
//     负载信号采集（显存/并发/队列/EWMA-TTFT）、两阶段动态调度
//     （硬过滤 + 多因子成本评分）、可解释决策日志
//
// 调度可通过 -routing=round_robin|dynamic 切换，用于消融实验对照。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/api"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/collector"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/ratelimit"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// version 由构建时注入：go build -ldflags "-X main.version=..."
var version = "0.4.0-p5"

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "启动失败: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath           = flag.String("config", "", "配置文件路径（推荐使用仓库相对路径；以项目根为基准解析）")
		listenAddr           = flag.String("listen", "", "覆盖配置中的监听地址，例如 127.0.0.1:8080")
		strategy             = flag.String("routing", "dynamic", "选点策略：dynamic（两阶段动态调度）或 round_robin（P0 加权轮询基线）")
		showVersion          = flag.Bool("version", false, "打印版本号后退出")
		showConfig           = flag.Bool("check-config", false, "仅校验配置文件后退出")
		mutexProfileFraction = flag.Int("mutex-profile-fraction", 0, "互斥锁 profile 采样比例（0=关闭；诊断时通常设为 1）")
		blockProfileRate     = flag.Int("block-profile-rate", 0, "阻塞 profile 采样率（纳秒，0=关闭；诊断时通常设为 1）")

		semanticShutdownDrain = flag.Duration("semantic-shutdown-drain", 0, "实验性语义维护关闭排空总预算（0=旧行为，最大 8s）")
	)
	flag.Parse()
	if err := validateSemanticShutdownDrain(*semanticShutdownDrain); err != nil {
		return err
	}
	// Keep the existing gateway default while honoring deployment GC tuning.
	if _, configured := os.LookupEnv("GOGC"); !configured {
		debug.SetGCPercent(400)
	}

	if *showVersion {
		fmt.Println("RouteCache Gateway", version)
		return nil
	}

	// 跨设备路径规则：程序不得依赖当前工作目录，也不得内置本机盘符或个人路径。
	// -config 最终必须解析为绝对路径，且该绝对路径会写进启动日志便于排查。
	resolvedConfig, err := resolveAbsolutePath(*configPath, "MAAS_GATEWAY_PROJECT_ROOT", "config/config.example.yaml")
	if err != nil {
		return err
	}
	*configPath = resolvedConfig
	fmt.Fprintf(os.Stderr, "[startup] 解析后的配置文件绝对路径: %s\n", *configPath)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	if *showConfig {
		fmt.Printf("配置校验通过: %s（模型数 %d）\n", *configPath, len(cfg.Models))
		return nil
	}
	if *mutexProfileFraction < 0 || *blockProfileRate < 0 {
		return errors.New("profile sampling rates must be non-negative")
	}
	if *mutexProfileFraction > 0 {
		runtime.SetMutexProfileFraction(*mutexProfileFraction)
	}
	if *blockProfileRate > 0 {
		runtime.SetBlockProfileRate(*blockProfileRate)
	}

	if *listenAddr != "" {
		cfg.Server.Listen = *listenAddr
	}

	// Batch access logs off the request path. accesslog itself stays synchronous;
	// only the process writer returns before the console syscall.
	logWriter := newAsyncLogWriter(os.Stdout)
	defer func() {
		if err := logWriter.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "gateway access log flush failed: %v\n", err)
		}
	}()
	logger := accesslog.New(logWriter, accesslog.ParseLevel(cfg.Logging.Level))

	// 依赖装配：适配器与选择器都通过接口注入，
	// 便于替换为动态调度器、或在前后插入缓存编排器。
	//
	// 上游超时按配置生效：ResponseHeaderTimeout 是防止"一个哑连接
	// 永久吃掉一个请求槽位"的关键（详见 backend.NewHTTPAdapterWithTimeout）。
	upstreamHeaderTimeout := config.DefaultUpstreamResponseHeaderTimeout
	if cfg.Upstream.ResponseHeaderTimeoutMS > 0 {
		upstreamHeaderTimeout = time.Duration(cfg.Upstream.ResponseHeaderTimeoutMS) * time.Millisecond
	}
	// Unset pool sizes used to fall through to 512/64. At 5000 RPS a single
	// HTTP/1.1 upstream finishes more connections than that idle cap can hold,
	// so the next wave pays a dial on the TTFT tail. Explicit config still wins.
	idleConns := cfg.Upstream.MaxIdleConns
	idlePerHost := cfg.Upstream.MaxIdleConnsPerHost
	if idleConns <= 0 {
		idleConns = 8192
	}
	if idlePerHost <= 0 {
		idlePerHost = 2048
	}
	adapter := backend.NewHTTPAdapterWithDialLimit(upstreamHeaderTimeout, idleConns, idlePerHost, cfg.Upstream.MaxConnsPerHost, cfg.Upstream.UnencryptedHTTP2, cfg.Upstream.MaxConcurrentDials)
	handler := api.New(cfg, logger, adapter, routing.NewWeightedRoundRobin())
	// 记录配置文件路径，使 /admin/reload 能热加载模型拓扑。
	// 未传 -config 时为空，热加载接口会明确说明不可用，而不是悄悄失败。
	handler.SetConfigPath(*configPath)

	// 根 context：所有后台协程都由它派生，保证优雅退出时不遗留 goroutine。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var semanticWorker *semanticShutdownWorker

	strategyName := strings.ToLower(strings.TrimSpace(*strategy))
	switch strategyName {
	case "dynamic":
		reg, sched, col, err := buildDynamicRouting(ctx, cfg, logger)
		if err != nil {
			return err
		}
		failure, success, cooldown := cfg.BreakerSettings()
		handler.EnableScheduler(reg, sched, registry.BreakerConfig{
			FailureThreshold: failure,
			SuccessThreshold: success,
			Cooldown:         cooldown,
		})

		// 注册后端模型名，供指标采集按 model_name 标签过滤；
		// 同时登记每个实例的指标 adapter 与 NVML sidecar 地址。
		//
		// 真机踩到的坑：采集器只认 vLLM 的指标名，而 llama.cpp 的
		// /metrics 在未加 --metrics 时返回 501，导致 GPU/运行数/队列
		// 三路信号全部不可用，智能路由退化成盲选。按实例登记 adapter
		// 之后，异构集群（vLLM + llama.cpp 同时在线）可以共存。
		for _, m := range cfg.Models {
			for _, e := range m.Endpoints {
				col.SetModelName(e.ID, m.BackendModel)
				adapter := e.MetricsAdapter
				if adapter == "" {
					adapter = collector.AdapterAuto
				}
				col.SetMetricsSource(e.ID, adapter, e.MetricsSidecarURL)
			}
		}

		go col.Run(ctx)

		// 决策日志开关：压测时关闭全量明细可降低日志开销。
		sched.SetLogDecisions(cfg.Routing.LogDecisions == nil || *cfg.Routing.LogDecisions)

		// 退出时释放调度器持有的后台资源：第 6 项的排队放行调度循环是
		// 本进程里唯一由调度器起的 goroutine。未启用队列时是空操作，
		// 但仍要调用——否则"优雅退出后 goroutine 数归零"这条检查
		// 会因为一个没关的循环而失效。
		defer sched.Close()

		// 前缀亲和：把"哪些实例缓存了哪个前缀"的记忆注入调度器。
		// 它只在动态调度下有意义——轮询基线不看成本函数，亲和无处生效。
		if enabled, ttl, maxInst := cfg.PrefixOptions(); enabled {
			// 跨副本共享：仅当缓存层配置了 Redis 时才启用。
			//
			// 为什么跟着 L2 的驱动走而不是单独开关：两者的前提条件完全相同
			// （"这是多副本部署，存在共享存储"）。再加一个独立开关只会多出一种
			// 配错的方式，例如"缓存用内存、亲和却去连 Redis"，语义上自相矛盾。
			var prefixShared prefix.SharedStore
			if cfg.Cache.Enabled && cfg.Cache.L2.Driver == "redis" {
				sh, serr := prefix.NewRedisShared(prefix.RedisSharedOptions{
					Addr:     cfg.Cache.L2.RedisAddr,
					Password: cfg.Cache.L2.RedisPassword,
					DB:       cfg.Cache.L2.RedisDB,
					TTL:      ttl,
				})
				if serr != nil {
					return fmt.Errorf("初始化跨副本亲和目录失败: %w", serr)
				}
				prefixShared = sh
			}
			dir := prefix.NewDirectory(prefix.Options{
				TTL:                   ttl,
				MaxInstancesPerPrefix: maxInst,
				MaxEntries:            cfg.Prefix.MaxEntries,
				MaxSharedPublishes:    cfg.Prefix.MaxSharedPublishes,
				Shared:                prefixShared,
			})
			handler.EnablePrefixAffinity(dir)

			// 跨副本共享的周期同步：把其他副本观察到的亲和记录合并进来。
			// 未启用共享时该函数立即返回，不会起任何 goroutine。
			if dir.SharedEnabled() {
				go dir.RunSharedSync(ctx, 3*time.Second)
				logger.Info("prefix_affinity_shared", map[string]any{
					"note": "亲和目录跨副本共享已启用：本副本的观察会发布到 Redis，" +
						"并周期性地把其他副本的观察合并进来",
					"sync_interval": "3s",
				})
			}

			// 定期清理过期记录。与缓存同理：亲和目录也是惰性失效，
			// 长跑（例如 10 分钟压测）时不清理会让目录持续膨胀。
			go func() {
				ticker := time.NewTicker(time.Minute)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if a := handler.Affinity(); a != nil {
							a.Prune()
						}
					}
				}
			}()

			logger.Info("prefix_affinity_enabled", map[string]any{
				"ttl":                      ttl.String(),
				"max_instances_per_prefix": maxInst,
				"note":                     "亲和奖励会被负载门控缩放：实例越接近饱和，亲和权重越低",
			})
		}
	case "round_robin":
		logger.Warn("routing_strategy", map[string]any{
			"strategy": "round_robin",
			"note":     "使用 P0 加权轮询基线，未启用健康探测与动态调度（用于消融对照）",
		})
	default:
		return fmt.Errorf("未知的 -routing 取值 %q（可选 dynamic / round_robin）", *strategy)
	}

	// 装配可观测与限流。
	if cfg.Metrics.Enabled {
		m := metrics.New()
		handler.EnableMetrics(m)
		go api.NewStatsCollector(handler, handler.Registry(), cfg.MetricsInterval()).Run(ctx)
		logger.Info("metrics_enabled", map[string]any{
			"endpoint":       "/metrics",
			"sync_interval":  cfg.MetricsInterval().String(),
			"histogram_note": "TTFT/TPOT/耗时均为直方图，可直接在 Prometheus 里算 P99",
		})
	}

	if enabled, ttl, overrides := cfg.RateLimitSettings(); enabled {
		rlCfg := ratelimit.DefaultConfig()
		rlCfg.Enabled = true
		rlCfg.IdleTTL = ttl
		rlCfg.DefaultQPS = cfg.RateLimit.DefaultQPS
		rlCfg.DefaultBurst = cfg.RateLimit.DefaultBurst
		rlCfg.GlobalQPS = cfg.RateLimit.GlobalQPS
		rlCfg.GlobalBurst = cfg.RateLimit.GlobalBurst
		if len(overrides) > 0 {
			rlCfg.TenantOverrides = make(map[string]ratelimit.TenantLimit, len(overrides))
			for name, q := range overrides {
				rlCfg.TenantOverrides[name] = ratelimit.TenantLimit{QPS: q.QPS, Burst: q.Burst}
			}
		}

		limiter := ratelimit.New(rlCfg)
		handler.EnableRateLimit(limiter)

		// 空闲租户回收：租户 ID 来自请求头，不回收会让随机租户 ID
		// 制造无限多的计数条目。
		stopJanitor := make(chan struct{})
		go limiter.RunJanitor(stopJanitor, time.Minute)
		go func() {
			<-ctx.Done()
			close(stopJanitor)
		}()

		logger.Info("rate_limit_enabled", map[string]any{
			"default_qps":      cfg.RateLimit.DefaultQPS,
			"default_burst":    cfg.RateLimit.DefaultBurst,
			"global_qps":       cfg.RateLimit.GlobalQPS,
			"global_burst":     cfg.RateLimit.GlobalBurst,
			"tenant_overrides": len(overrides),
		})
	}

	// 装配多级缓存。
	if cfg.Cache.Enabled {
		cacheOpts := cache.DefaultOptions()
		cacheOpts.ReadOnly = cfg.Cache.ReadOnly
		// L3 准入参数的装配结果，仅用于启动日志；L3 未启用时保持"没装配"这一事实。
		l3AdmissionSummary := "off(l3_disabled)"
		if cfg.Cache.L1.MaxEntries > 0 {
			cacheOpts.L1Capacity = cfg.Cache.L1.MaxEntries
		}
		if cfg.Cache.L1.TTLSeconds > 0 {
			cacheOpts.L1TTL = time.Duration(cfg.Cache.L1.TTLSeconds) * time.Second
		}
		if a := cfg.Cache.L1.Admission; a != nil {
			if a.Enabled != nil {
				cacheOpts.L1Admission.Enabled = *a.Enabled
			}
			if a.MinFrequency > 0 {
				cacheOpts.L1Admission.MinFrequency = a.MinFrequency
			}
			if a.Counters > 0 {
				cacheOpts.L1Admission.Counters = a.Counters
			}
			if a.ResetAfter > 0 {
				cacheOpts.L1Admission.ResetAfter = a.ResetAfter
			}
		}
		cacheOpts.L2Driver = cfg.Cache.L2.Driver
		cacheOpts.L2Addr = cfg.Cache.L2.RedisAddr
		cacheOpts.L2Password = cfg.Cache.L2.RedisPassword
		cacheOpts.L2DB = cfg.Cache.L2.RedisDB
		// 连接池与超时：0 原样传下去，由 M8 的兜底默认值接管
		// （这样"不写新键的旧配置"与改动前的行为完全一致）。
		cacheOpts.L2PoolSize = cfg.Cache.L2.RedisPoolSize
		cacheOpts.L2MinIdleConns = cfg.Cache.L2.RedisMinIdleConns
		cacheOpts.L2DialTimeout = time.Duration(cfg.Cache.L2.RedisDialTimeoutMS) * time.Millisecond
		cacheOpts.L2ReadTimeout = time.Duration(cfg.Cache.L2.RedisReadTimeoutMS) * time.Millisecond
		if cfg.Cache.L2.LockTTLSeconds > 0 {
			// 跨副本领导者锁的租约：持有者崩溃后，该键最多被阻塞这么久
			// 就能被其他副本接手。
			cacheOpts.LockTTL = time.Duration(cfg.Cache.L2.LockTTLSeconds) * time.Second
		}
		if cfg.Cache.L2.TTLSeconds > 0 {
			cacheOpts.L2TTL = time.Duration(cfg.Cache.L2.TTLSeconds) * time.Second
		}

		// 可缓存性门控：默认偏保守，允许 YAML 覆盖。
		cacheOpts.Policy = cache.DefaultPolicy()
		if cfg.Cache.Policy != nil {
			p := cacheOpts.Policy
			p.AllowNonZeroTemperature = cfg.Cache.Policy.AllowNonZeroTemperature
			p.TemperatureThreshold = cfg.Cache.Policy.TemperatureThreshold
			p.DenyTools = cfg.Cache.Policy.DenyTools
			p.DenyStream = cfg.Cache.Policy.DenyStream
			p.SensitiveBypassOnly = cfg.Cache.Policy.SensitiveBypassOnly
			p.MaxCacheableTokens = cfg.Cache.Policy.MaxCacheableTokens
			cacheOpts.Policy = p
		}
		if l3 := cfg.Cache.L3; l3 != nil && l3.Enabled {
			embedding, reranker, vectorStore := semanticDependencyOptions(l3)
			// L3 的 13 个准入键（`stage1` 7 个 + `max_concurrent_queries` /
			// `acquire_timeout_ms` / `min_stage2_budget_ms` / `fp_sample_capacity`
			// + `breaker` 2 个）此前**一个字段都没有出现在这个字面量里**，
			// 装配逻辑见 l3Stage1AndTuning 的注释。
			l3Stage1Opts, l3TuningOpts := l3Stage1AndTuning(l3)
			// 装配结果留一行给启动日志：这 13 个键此前是"校验通过但从不生效"的
			// 状态，唯一能发现它的办法就是让生效值可见（同 routing_strategy_mode）。
			l3AdmissionSummary = l3AdmissionDescription(l3Stage1Opts, l3TuningOpts)
			evictionOpts, queryMemoOpts := semanticLifecycleOptions(l3)
			cacheOpts.Semantic = &cache.SemanticOptions{
				Eviction:             evictionOpts,
				QueryMemo:            queryMemoOpts,
				AnswerGuard:          cache.SemanticAnswerGuardOptions{Enabled: l3.AnswerGuard.Enabled, MaxAnswerBytes: l3.AnswerGuard.MaxAnswerBytes},
				Enabled:              true,
				Mode:                 l3.Mode,
				KnowledgeRevision:    l3.KnowledgeRevision,
				ContextWindowTokens:  l3.ContextWindowTokens,
				ChunkTokens:          l3.ChunkTokens,
				ChunkOverlapTokens:   l3.ChunkOverlapTokens,
				DenseCandidates:      l3.DenseCandidates,
				SparseCandidates:     l3.SparseCandidates,
				FusedCandidates:      l3.FusedCandidates,
				RerankCandidates:     l3.RerankCandidates,
				QueryBudget:          time.Duration(l3.QueryBudgetMS) * time.Millisecond,
				CompleteLookup:       l3.CompleteLookup,
				CompleteLookupMaxWorkflows: int(l3.CompleteLookupMaxWorkflows),
				SyncBudget:           time.Duration(l3.SyncBudgetMS) * time.Millisecond,
				ProfileQueueCapacity: l3.ProfileQueueCapacity,
				MaxEntries:           l3.MaxEntries,
				TTL:                  time.Duration(l3.TTLSeconds) * time.Second,
				ShadowSampleRatio:    l3.ShadowSampleRatio,
				Score: cache.SemanticScoreOptions{
					Question: l3.Score.Question, Evidence: l3.Score.Evidence, Session: l3.Score.Session, Slots: l3.Score.Slots,
					Threshold: l3.Score.Threshold, Margin: l3.Score.Margin,
				},
				Embedding:   embedding,
				Reranker:    reranker,
				VectorStore: vectorStore,
				Stage1:      l3Stage1Opts,
				Tuning:      l3TuningOpts,

				SuppressAmbiguousWriteback:   l3.SuppressAmbiguousWriteback,
				CoalesceProfiles:             l3.CoalesceProfiles,
				CanonicalRerankOrder:         l3.CanonicalRerankOrder,
				GracefulProfileSearchRefresh: l3.GracefulProfileSearchRefresh,
				GracefulIndexSearchRefresh:   l3.GracefulIndexSearchRefresh,
				DisableVectorSnapshotWarm:    l3.DisableVectorSnapshotWarm,
				ReuseShadow:                  semanticReuseShadowOptions(l3),
			}
		}

		orch, cerr := cache.New(cacheOpts)
		if cerr != nil {
			return fmt.Errorf("初始化缓存失败: %w", cerr)
		}
		if cacheOpts.Semantic != nil && cacheOpts.Semantic.Enabled {
			if err := orch.ProbeSemantic(ctx); err != nil {
				return fmt.Errorf("L3 依赖就绪检查失败: %w", err)
			}
		}
		handler.EnableCache(orch)
		// 将启动配置的版本作为缓存围栏发布。Redis 模式下这会让旧副本
		// 定向失效该模型的 L1；新副本扩容时也不会复用未知版本的本地热点。
		for _, m := range cfg.Models {
			orch.ActivateModelVersion(m.Name, m.CacheRevision)
		}
		go orch.RunInvalidationSubscriber(ctx)
		if *semanticShutdownDrain > 0 {
			semanticWorker = startSemanticShutdownWorker(ctx, orch.RunSemantic, orch.RequestSemanticDrain)
			defer semanticWorker.cancel()
		} else {
			go orch.RunSemantic(ctx)
		}
		if err := preheatMissCorpus(cfg, orch, logger); err != nil {
			return err
		}

		// 后台定期清理过期条目。L1/L2 都是惰性删除，没有这个清理器时，
		// 过期条目会一直占着容量，未命中率高的场景下实际可用容量会明显缩水。
		go orch.RunJanitor(ctx, time.Minute)

		logger.Info("cache_enabled", map[string]any{
			"l1_capacity":                cacheOpts.L1Capacity,
			"l1_ttl":                     cacheOpts.L1TTL.String(),
			"l1_admission_enabled":       cacheOpts.L1Admission.Enabled,
			"l1_admission_min_frequency": cacheOpts.L1Admission.MinFrequency,
			"l2_driver":                  cacheOpts.L2Driver,
			"l2_ttl":                     cacheOpts.L2TTL.String(),
			"policy_note":                "temperature>0 与带工具调用的请求默认不缓存",
			"l3_enabled":                 cacheOpts.Semantic != nil && cacheOpts.Semantic.Enabled,
			// L3 准入参数的**装配结果**（归一化之前）。0 一律表示"配置里没写"。
			//
			// 这一行是被一次真实缺陷逼出来的：`cache.l3.stage1.*`、
			// `max_concurrent_queries`、`acquire_timeout_ms`、
			// `min_stage2_budget_ms`、`fp_sample_capacity`、`breaker.*` 这 13 个键
			// 曾经"M0 解析 + Validate 校验 + example 文档齐全"却**从不生效**——
			// 把 13 个键全部改成非默认值，运行时的生效参数逐字节不变，而配置
			// 校验依然通过。压测报告里任何"按配置调优"的结论在那段时间都是
			// 不可信的，因为没有任何一处能让"配了没生效"暴露出来。
			//
			// 只打印数值，不打印 endpoint / model / API Key（铁律 8）。
			"l3_admission": l3AdmissionSummary,
			"l3_mode": func() string {
				if cacheOpts.Semantic == nil {
					return "disabled"
				}
				return cacheOpts.Semantic.Mode
			}(),
		})
	}

	// HTTP 服务必须在**全部装配完成之后**构造。
	//
	// 原因：handler.Handler() 会依据当时的装配状态生成路由表。
	// 若提前构造（例如在启用 metrics 之前），/metrics 不会出现在路由表里，
	// 表现为"配置开了但接口 404"——这类顺序问题很难从代码表面看出来，
	// 因此这里显式集中到最后。
	srv := &http.Server{
		Addr: cfg.Server.Listen,
		// 只限制请求头读取时间；不设置 WriteTimeout，
		// 否则长回答的流式响应会被中途掐断。
		ReadHeaderTimeout: time.Duration(cfg.Server.ReadHeaderTimeoutMS) * time.Millisecond,
		Handler:           handler.Handler(),
	}
	if cfg.Metrics.LatencyPhases.Enabled || cfg.Metrics.AcceptTiming.Enabled {
		srv.ConnContext, srv.ConnState = api.NewIngressTimingHooks()
	}
	if cfg.Server.UnencryptedHTTP2 {
		srv.Protocols = new(http.Protocols)
		srv.Protocols.SetHTTP1(true)
		srv.Protocols.SetHTTP2(true)
		srv.Protocols.SetUnencryptedHTTP2(true)
	}
	if cfg.Server.HTTP2MaxConcurrentStreams > 0 {
		srv.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: cfg.Server.HTTP2MaxConcurrentStreams}
	}

	api.PrintStartupBanner(cfg, cfg.Server.Listen)
	logger.Info("gateway_started", map[string]any{
		"version":  version,
		"listen":   cfg.Server.Listen,
		"models":   len(cfg.Models),
		"strategy": strategyName,
		// 观测开关状态必须显式出现在启动日志里：
		// 否则「这次跑到底有没有开 Accept 前观测」只能靠猜。
		"accept_timing": cfg.Metrics.AcceptTiming.String(),
	})

	errCh := make(chan error, 1)
	go func() {
		// Accept 前观测开启时，监听器必须由装配层显式创建：
		// http.Server.ListenAndServe 内部自己 listen，外部拿不到
		// 「Accept 返回之前」的那段窗口。改走 srv.Serve 是这里唯一的
		// 差别；关闭时仍走 ListenAndServe，默认路径不变。
		if acceptTiming := handler.AcceptTiming(); acceptTiming != nil {
			ln, err := net.Listen("tcp", cfg.Server.Listen)
			if err != nil {
				errCh <- fmt.Errorf("监听失败: %w", err)
				return
			}
			acceptTiming.Start(ctx)
			if err := srv.Serve(acceptTiming.Wrap(ln)); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
			return
		}
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("HTTP 服务异常退出: %w", err)
	case <-ctx.Done():
		logger.Info("gateway_stopping", map[string]any{"reason": "收到退出信号"})
	}
	if *semanticShutdownDrain > 0 {
		cancelFlights := func() {
			if handler.Cache() != nil {
				handler.Cache().CancelFlights()
			}
		}
		if err := shutdownWithSemanticDrain(*semanticShutdownDrain, cancelFlights, srv.Shutdown, semanticWorker, logger); err != nil {
			return err
		}
		logger.Info("gateway_stopped", nil)
		return nil
	}
	if handler.Cache() != nil {
		// Live fanout producers have flight-owned contexts; stop them explicitly
		// before HTTP shutdown waits for their subscriber handlers.
		handler.Cache().CancelFlights()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("优雅关闭超时: %w", err)
	}
	logger.Info("gateway_stopped", nil)
	return nil
}

// buildDynamicRouting 装配 P1 的治理层与调度层。
func buildDynamicRouting(ctx context.Context, cfg *config.Config, logger *accesslog.Logger) (*registry.Registry, *routing.Scheduler, *collector.Collector, error) {
	failureThreshold, successThreshold, cooldown := cfg.BreakerSettings()
	breakerCfg := registry.BreakerConfig{
		FailureThreshold: failureThreshold,
		SuccessThreshold: successThreshold,
		Cooldown:         cooldown,
	}

	alpha := cfg.Routing.EWMAAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.2
	}

	reg := registry.New(cfg, registry.Options{
		CapacityObserverEnabled: cfg.Routing.CapacityObserver.Enabled,
		EWMAAlpha:               alpha,
		// 长输出请求的判定阈值：与熔断阈值一样由调用方从 M0 读出后传入，
		// 0 表示未配置，由 M4 用自己的默认值（256）接管。
		LongOutputTokens: cfg.Collector.LongOutputTokens,
		// 瞬时 TPOT 的平滑系数与观测窗口：它们决定"实时"到底有多实时，
		// 属于信号口径，同样由调用方从 M0 读出后传入。
		InstantTPOTAlpha: cfg.Routing.Progress.InstantAlpha,
		TPOTWindow:       cfg.Routing.Progress.TPOTWindow,
		// "块 → Token"的兜底折算系数（M6 单位修正）。0 = 不做折算，
		// 此时不写单位正确的那一份瞬时 TPOT，`estimated_completion`
		// 继续用块口径的值 —— 与引入本次修正之前逐位一致。
		FallbackTokensPerChunk: cfg.Routing.Progress.FallbackTokensPerChunk,
	})

	// 调度配置：未在 YAML 中出现的项一律回落到经过斟酌的默认值，
	// 使得最小配置也能得到合理行为。
	sc := routing.DefaultConfig()
	sc.EWMAAlpha = alpha
	sc.Weights = routing.Weights{
		GPU:             cfg.Routing.Weights.GPU,
		Concurrency:     cfg.Routing.Weights.Concurrency,
		EWMATTFT:        cfg.Routing.Weights.EWMATTFT,
		Queue:           cfg.Routing.Weights.Queue,
		ContextMismatch: cfg.Routing.Weights.ContextMismatch,
		PrefixAffinity:  cfg.Routing.Weights.PrefixAffinity,
		// decode 负载感知四项。配置里没写时它们是 0（关闭），
		// 此时调度行为与引入这四项之前逐位一致。
		TPOT:         cfg.Routing.Weights.TPOT,
		DecodeQueue:  cfg.Routing.Weights.DecodeQueue,
		DecodeTokens: cfg.Routing.Weights.DecodeTokens,
		LongRequest:  cfg.Routing.Weights.LongRequest,
	}
	if cfg.Routing.MaxConcurrencyPerInstance > 0 {
		sc.MaxConcurrencyPerInstance = cfg.Routing.MaxConcurrencyPerInstance
	}
	if cfg.Routing.TTFTNormalizeMS > 0 {
		sc.TTFTNormalizeMS = cfg.Routing.TTFTNormalizeMS
	}
	if cfg.Routing.QueueNormalize > 0 {
		sc.QueueNormalize = cfg.Routing.QueueNormalize
	}
	// decode 负载的归一化上界同样只在配置给出正数时才覆盖默认值。
	// 特别提醒 tpot_normalize_ms：它的默认值 50 是按 TPOT 的量级定的，
	// 若误用 TTFT 的量级（数千毫秒），这一项会失去区分能力。
	if cfg.Routing.TPOTNormalizeMS > 0 {
		sc.TPOTNormalizeMS = cfg.Routing.TPOTNormalizeMS
	}
	if cfg.Routing.DecodeQueueNormalize > 0 {
		sc.DecodeQueueNormalize = cfg.Routing.DecodeQueueNormalize
	}
	if cfg.Routing.DecodeTokensNormalize > 0 {
		sc.DecodeTokensNormalize = cfg.Routing.DecodeTokensNormalize
	}
	if cfg.Routing.TieEpsilon > 0 {
		sc.TieEpsilon = cfg.Routing.TieEpsilon
	}
	sc.HysteresisBonus = cfg.Routing.HysteresisBonus
	// 指针语义：nil = 配置里没写 → 保留 DefaultConfig 的当前值 0（关闭）；
	// 显式写 0 同样关闭这道门控（用于消融实验）。
	if cfg.Routing.CumulativeShareMargin != nil {
		sc.CumulativeShareMargin = *cfg.Routing.CumulativeShareMargin
	}

	// 权重全为 0 说明配置里没有写 routing 段，此时使用默认权重。
	if sc.Weights.Sum() == 0 && sc.Weights.PrefixAffinity == 0 {
		sc.Weights = routing.DefaultWeights()
	}

	// ---- 预计完成时间调度与三级过载门 ----
	//
	// 装配规则与上面几项完全一致：**配置没写就保留 M7 的默认值**，
	// 只有显式给出正数才覆盖。策略名走 M0 的收敛方法，
	// 因此"配置里没写"等价于 weighted_cost（既有的加权评分）。
	sc.Strategy = cfg.RoutingStrategy()
	if cfg.Routing.Estimate.DecodeCapacity > 0 {
		sc.DecodeCapacity = cfg.Routing.Estimate.DecodeCapacity
	}
	if cfg.Routing.Estimate.DefaultOutputTokens > 0 {
		sc.DefaultOutputTokens = cfg.Routing.Estimate.DefaultOutputTokens
	}
	if cfg.Routing.Estimate.MaxTokensScanBytes > 0 {
		sc.MaxTokensScanBytes = cfg.Routing.Estimate.MaxTokensScanBytes
	}

	// 过载门从 M7 的默认阈值出发，逐字段用配置覆盖。
	//
	// **不整体替换**：只配了 token_budget_per_instance 的部署不应该因此
	// 丢掉其余阈值的默认值——那会让迟滞的进入/恢复比例变成 0，
	// 进而让状态机在阈值附近反复切换。
	oc := routing.DefaultOverloadConfig()
	oc.Enabled = cfg.Routing.Overload.Enabled
	if v := cfg.Routing.Overload.TokenBudgetPerInstance; v > 0 {
		oc.TokenBudgetPerInstance = v
	}
	if v := cfg.Routing.Overload.EnterRatio; v > 0 {
		oc.EnterRatio = v
	}
	if v := cfg.Routing.Overload.ExitRatio; v > 0 {
		oc.ExitRatio = v
	}
	if v := cfg.Routing.Overload.CongestEnterRatio; v > 0 {
		oc.CongestEnterRatio = v
	}
	if v := cfg.Routing.Overload.CongestExitRatio; v > 0 {
		oc.CongestExitRatio = v
	}
	if v := cfg.Routing.Overload.CongestedMaxOutputTokens; v > 0 {
		oc.CongestedMaxOutputTokens = v
	}
	if v := cfg.Routing.Overload.DecodeQueueThreshold; v > 0 {
		oc.DecodeQueueThreshold = v
	}
	if v := cfg.Routing.Overload.TPOTMedianRatio; v > 0 {
		oc.TPOTMedianRatio = v
	}
	if v := cfg.Routing.Overload.TPOTMedianExitRatio; v > 0 {
		oc.TPOTMedianExitRatio = v
	}
	if v := cfg.Routing.Overload.TPOTWorsenWindows; v > 0 {
		oc.TPOTWorsenWindows = v
	}
	if v := cfg.Routing.Overload.KVCacheThreshold; v > 0 {
		oc.KVCacheThreshold = v
	}
	if v := cfg.Routing.Overload.KVCacheExitRatio; v > 0 {
		oc.KVCacheExitRatio = v
	}
	sc.Overload = oc

	// 长短请求分池：从 M7 的建议默认值出发，逐字段用配置覆盖。
	//
	// 权重指针的语义在这里落地：配置里**没写**某一档（nil）时填 M7 的
	// 建议权重。理由是分池一旦打开，"这一档用什么权重"必须有一个明确的
	// 答案，而 nil 会让该档悄悄退回基础权重——那等于只开了一个没有作用的
	// 开关。想让某一档沿用基础权重，显式把该档写成与 routing.weights
	// 相同的值即可，这件事在配置里是可见的。
	//
	// 阈值与配额的覆盖规则与上面几段一致：0 表示"配置里没写"。
	pool := routing.DefaultOutputPoolConfig()
	pool.Enabled = cfg.Routing.OutputPools.Enabled
	if v := cfg.Routing.OutputPools.ShortMaxTokens; v > 0 {
		pool.ShortMaxTokens = v
	}
	if v := cfg.Routing.OutputPools.MediumMaxTokens; v > 0 {
		pool.MediumMaxTokens = v
	}
	if v := cfg.Routing.OutputPools.XLongMinTokens; v > 0 {
		pool.XLongMinTokens = v
	}
	if w := cfg.Routing.OutputPools.Weights.Short; w != nil {
		converted := toRoutingWeights(*w)
		pool.ShortWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.Medium; w != nil {
		converted := toRoutingWeights(*w)
		pool.MediumWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.Long; w != nil {
		converted := toRoutingWeights(*w)
		pool.LongWeights = &converted
	}
	if w := cfg.Routing.OutputPools.Weights.XLong; w != nil {
		converted := toRoutingWeights(*w)
		pool.XLongWeights = &converted
	}
	pool.XLongEndpoints = cfg.Routing.OutputPools.XLong.Endpoints
	if v := cfg.Routing.OutputPools.XLong.TokenBudgetPerInstance; v > 0 {
		pool.XLongTokenBudgetPerInstance = v
	}
	sc.OutputPools = pool

	// 动态覆盖前缀亲和（第 5 项方案）。
	//
	// 从 M7 的默认值出发逐字段覆盖，与上面几段同一约定：0 表示"配置里没写"。
	// `break_on_overload` 用指针表达"未写"：缺省为 **true**（第 5 项方案明确
	// 要求"若实例过载则直接打破亲和"），显式写 false 才关闭那一条。
	ao := routing.DefaultAffinityOverrideConfig()
	ao.Enabled = cfg.Routing.AffinityOverride.Enabled
	if v := cfg.Routing.AffinityOverride.ReduceRatio; v > 0 {
		ao.ReduceRatio = v
	}
	if v := cfg.Routing.AffinityOverride.BreakRatio; v > 0 {
		ao.BreakRatio = v
	}
	if v := cfg.Routing.AffinityOverride.FloorFactor; v > 0 {
		ao.FloorFactor = v
	}
	if v := cfg.Routing.AffinityOverride.BreakOnOverload; v != nil {
		ao.BreakOnOverload = *v
	}
	sc.AffinityOverride = ao

	// Queue defaults and explicit overrides share the M0 effective-value contract.
	sc.Queue = gatewayQueueConfig(cfg)

	// 前缀收益单价的「可估计性下限」（M0 键 `routing.timing.min_prompt_tokens_for_unit_rate`）。
	//
	// 同一类接线：M0 只解析与校验，装配在 M12。0 = 未配置 ⇒ 保留 M7 的
	// `DefaultMinPromptTokensForUnitRate`（16），因此不写这个键的行为与
	// 引入它之前逐位一致；写了才生效。
	// 它是缺陷 A4 的输入：`prompt_n` 很小时 `prompt_ms / prompt_n` 不是边际
	// 单价（`prompt_n=1` 时是"每请求固定开销除以 1"），拿它计价会量纲错到
	// 支配整条收益判据。判定本身在 M7 的 `TimingPolicy`，M12 只传值。
	if v := cfg.Routing.Timing.MinPromptTokensForUnitRate; v > 0 {
		sc.Timing.MinPromptTokensForUnitRate = v
	}

	// 容量感知评分（第 7 项）。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段用配置覆盖，0 表示
	// "配置里没写"。本段**没有 Enabled**——开关是 sc.Strategy 是否为
	// `capacity_aware`（第 526 行已装配），因此 OFF 面一次都不会读到这里。
	//
	// 例外是 `kv_pressure_threshold` 与 `tie_epsilon`：它们用**指针**表达三态
	// （nil = 未配置 → 用 M7 默认；显式 0 = 关闭硬过滤 / 沿用基础 tie 值）。
	// 若像其它键那样无条件赋值，`nil` 会被写成 0，于是"不写这一项"变成
	// "显式关闭"——M7 的默认值 0.90 与 0.002 永远不可达，而且
	// "这个部署到底开没开 KV 硬过滤"变成无法回答的问题。
	cc := routing.DefaultCapacityConfig()
	if v := cfg.Routing.Capacity.QueueWeight; v > 0 {
		cc.QueueWeight = v
	}
	if v := cfg.Routing.Capacity.TokenWeight; v > 0 {
		cc.TokenWeight = v
	}
	if v := cfg.Routing.Capacity.TargetTokens; v > 0 {
		cc.TargetTokens = v
	}
	if v := cfg.Routing.Capacity.KVPenaltySlope; v > 0 {
		cc.KVPenaltySlope = v
	}
	if v := cfg.Routing.Capacity.KVPressureThreshold; v != nil {
		cc.KVPressureThreshold = *v
	}
	if v := cfg.Routing.Capacity.KVPressureExitThreshold; v > 0 {
		cc.KVPressureExitThreshold = v
	}
	if v := cfg.Routing.Capacity.ThroughputAlpha; v > 0 {
		cc.ThroughputAlpha = v
	}
	if v := cfg.Routing.Capacity.ThroughputTTLMS; v > 0 {
		cc.ThroughputTTLMS = v
	}
	if v := cfg.Routing.Capacity.MinThroughput; v > 0 {
		cc.MinThroughput = v
	}
	if v := cfg.Routing.Capacity.TieEpsilon; v != nil {
		cc.TieEpsilon = *v
	}
	// 评分的扩展项（M10）：
	//
	//	score = work/capacity × kv_penalty
	//	      + beta  × p95_tpot / p95_tpot_normalize_ms
	//	      + gamma × predicted_wait_ms / queue_wait_normalize_ms
	//	      + uncertainty_weight × (1 − confidence)
	//
	// **四个权重默认 0（关闭）**：M7 的 capacityScoreOf 里，权重为 0 时
	// 每一项的贡献是**精确的 0**（不是"很小"），因此不配置时公式退化成
	// 纯 `work/capacity × kv_penalty`，与引入扩展项之前逐位一致。
	// 归一化参考与权重分开处理：参考值取 0 表示"用默认"，用它做分母
	// 之前 M7 会兜底（见 normalizeCapacityConfig）。
	if v := cfg.Routing.Capacity.BetaP95TPOT; v > 0 {
		cc.BetaP95TPOT = v
	}
	if v := cfg.Routing.Capacity.P95TPOTNormalizeMS; v > 0 {
		cc.P95TPOTNormalizeMS = v
	}
	if v := cfg.Routing.Capacity.GammaQueueWait; v > 0 {
		cc.GammaQueueWait = v
	}
	if v := cfg.Routing.Capacity.QueueWaitNormalizeMS; v > 0 {
		cc.QueueWaitNormalizeMS = v
	}
	if v := cfg.Routing.Capacity.UncertaintyWeight; v > 0 {
		cc.UncertaintyWeight = v
	}
	sc.Capacity = cc

	// 网关准入（第 8 项）。
	//
	// 三项预算**逐字段**覆盖 Default：只写了 max_decode_streams 的实例
	// 不应该因此丢掉 Default 里的 Token 预算——那会让"我只改了一项"变成
	// "另外两项被静默取消限制"。修正动作与 M7 的 BudgetFor 完全一致，
	// 两处必须同口径，否则配置里看到的与生效的不是同一份。
	adm := routing.DefaultAdmissionConfig()
	adm.Enabled = cfg.Routing.Admission.Enabled
	adm.Default = routing.AdmissionBudget{
		MaxInflightRequests:       cfg.Routing.Admission.Default.MaxInflightRequests,
		MaxWaitingRequests:        cfg.Routing.Admission.Default.MaxWaitingRequests,
		MaxInflightTokens:         cfg.Routing.Admission.Default.MaxInflightTokens,
		MaxDecodeStreams:          cfg.Routing.Admission.Default.MaxDecodeStreams,
		ReservedDecodeStreamsLong: cfg.Routing.Admission.Default.ReservedDecodeStreamsLong,
		MaxConns:                  cfg.Routing.Admission.Default.MaxConns,
	}
	if len(cfg.Routing.Admission.Overrides) > 0 {
		overrides := make(map[string]routing.AdmissionBudget, len(cfg.Routing.Admission.Overrides))
		for id, b := range cfg.Routing.Admission.Overrides {
			overrides[id] = routing.AdmissionBudget{
				MaxInflightRequests:       b.MaxInflightRequests,
				MaxWaitingRequests:        b.MaxWaitingRequests,
				MaxInflightTokens:         b.MaxInflightTokens,
				MaxDecodeStreams:          b.MaxDecodeStreams,
				ReservedDecodeStreamsLong: b.ReservedDecodeStreamsLong,
				MaxConns:                  b.MaxConns,
			}
		}
		adm.Overrides = overrides
	}
	if cfg.Routing.Admission.Fallback != "" {
		adm.Fallback = cfg.Routing.Admission.Fallback
	}
	sc.Admission = adm
	sc.InputIsolation = routing.InputIsolationConfig{
		Enabled:             cfg.Routing.InputIsolation.Enabled,
		InputTokenThreshold: cfg.Routing.InputIsolation.InputTokenThreshold,
		Members:             append([]string(nil), cfg.Routing.InputIsolation.Members...),
		ReservedSlots:       cfg.Routing.InputIsolation.ReservedSlots,
		Overflow:            cfg.Routing.InputIsolation.Overflow,
	}

	// TTFT / TPOT 双池切分：各自保留容量，关闭时候选集合不变。
	sc.Pools = routing.PoolConfig{
		Enabled:                  cfg.Routing.Pools.Enabled,
		TTFTMembers:              append([]string(nil), cfg.Routing.Pools.TTFT.Members...),
		TPOTMembers:              append([]string(nil), cfg.Routing.Pools.TPOT.Members...),
		TTFTReservedSlots:        cfg.Routing.Pools.TTFT.ReservedSlots,
		TPOTReservedSlots:        cfg.Routing.Pools.TPOT.ReservedSlots,
		TTFTOverflow:             cfg.Routing.Pools.TTFT.Overflow,
		TPOTOverflow:             cfg.Routing.Pools.TPOT.Overflow,
		TPOTOutputTokenThreshold: cfg.Routing.Pools.TPOTOutputTokenThreshold,
	}

	// 按后端 × 输出档位公平调度（第 9 项）。
	fs := routing.DefaultFairShareConfig()
	fs.Enabled = cfg.Routing.FairShare.Enabled
	if v := cfg.Routing.FairShare.Quantum; v > 0 {
		fs.Quantum = v
	}
	if len(cfg.Routing.FairShare.InstanceWeights) > 0 {
		w := make(map[string]float64, len(cfg.Routing.FairShare.InstanceWeights))
		for id, v := range cfg.Routing.FairShare.InstanceWeights {
			w[id] = v
		}
		fs.InstanceWeights = w
	}
	sc.FairShare = fs

	// 每后端动态并发控制（AIMD）与尾延迟保护。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段覆盖，0 表示"配置里没写"。
	// `baseline_p99_ms` 是例外：**0 是有意义的取值**（"用该实例自己的 EWMA
	// 作基线，即自相对判据"），因此无条件传递——规范要求把 OFF 面实测的
	// P99 写在配置里，那正是"基线不自我引用"的表达方式。
	ac := routing.DefaultAdaptiveConcurrencyConfig()
	ac.Enabled = cfg.Routing.Adaptive.Enabled
	if v := cfg.Routing.Adaptive.MinSlots; v > 0 {
		ac.MinSlots = v
	}
	if v := cfg.Routing.Adaptive.MaxSlots; v > 0 {
		ac.MaxSlots = v
	}
	if v := cfg.Routing.Adaptive.InitialSlots; v > 0 {
		ac.InitialSlots = v
	}
	if v := cfg.Routing.Adaptive.DecreaseFactor; v > 0 {
		ac.DecreaseFactor = v
	}
	if v := cfg.Routing.Adaptive.IncreaseStep; v > 0 {
		ac.IncreaseStep = v
	}
	if v := cfg.Routing.Adaptive.CooldownMS; v > 0 {
		ac.CooldownMS = v
	}
	if v := cfg.Routing.Adaptive.WorsenWindows; v > 0 {
		ac.WorsenWindows = v
	}
	ac.BaselineTailMS = cfg.Routing.Adaptive.BaselineTailMS
	if len(cfg.Routing.Adaptive.BaselineTailByInstance) > 0 {
		byInst := make(map[string]float64, len(cfg.Routing.Adaptive.BaselineTailByInstance))
		for id, v := range cfg.Routing.Adaptive.BaselineTailByInstance {
			byInst[id] = v
		}
		ac.BaselineTailByInstance = byInst
	}
	if v := cfg.Routing.Adaptive.TargetUtilization; v > 0 {
		ac.TargetUtilization = v
	}
	if v := cfg.Routing.Adaptive.TailAlpha; v > 0 {
		ac.TailAlpha = v
	}
	sc.Adaptive = ac

	tg := routing.DefaultTailGuardConfig()
	tg.Enabled = cfg.Routing.TailGuard.Enabled
	if v := cfg.Routing.TailGuard.TriggerRatio; v > 0 {
		tg.TriggerRatio = v
	}
	if v := cfg.Routing.TailGuard.RecoveryRatio; v > 0 {
		tg.RecoveryRatio = v
	}
	if v := cfg.Routing.TailGuard.WorsenWindows; v > 0 {
		tg.WorsenWindows = v
	}
	if v := cfg.Routing.TailGuard.HoldMS; v > 0 {
		tg.HoldMS = v
	}
	sc.TailGuard = tg

	// 放大守卫：与尾保护互补的一层（看"在途是不是越过了放大拐点"，
	// 而不是"尾延迟有没有恶化"）。默认关闭。
	ag := routing.DefaultAmplificationGuardConfig()
	ag.Enabled = cfg.Routing.AmplificationGuard.Enabled
	if v := cfg.Routing.AmplificationGuard.KneeInflight; v > 0 {
		ag.KneeInflight = v
	}
	if v := cfg.Routing.AmplificationGuard.TriggerRatio; v > 0 {
		ag.TriggerRatio = v
	}
	if v := cfg.Routing.AmplificationGuard.RecoveryRatio; v > 0 {
		ag.RecoveryRatio = v
	}
	if v := cfg.Routing.AmplificationGuard.WorsenWindows; v > 0 {
		ag.WorsenWindows = v
	}
	if v := cfg.Routing.AmplificationGuard.HoldMS; v > 0 {
		ag.HoldMS = v
	}
	sc.AmplificationGuard = ag

	// 服务曲线 + 双预算 slack（`strategy: service_curve`）。
	//
	// 与上面几段同一约定：从 M7 的默认值出发逐字段用配置覆盖，0 表示
	// "配置里没写"。本段**没有 Enabled**——开关是 sc.Strategy 是否为
	// `service_curve`（前面已装配），因此 OFF 面一次都不会读到这里。
	//
	// 这一段此前不可达：`routing.strategy: service_curve` 会被 Validate
	// 拒绝，而 M7 那些参数没有 YAML 标签。结果是服务曲线子系统在生产里
	// **测量但不决策**——`weighted_cost` 下照常采集单元格样本并写进
	// `?explain=`，而"按预测耗时与按档预算选点"的那半段永远跑不到。
	applyServiceCurveConfig(&sc, cfg.Routing.ServiceCurve)
	applyPredictionGuardConfig(&sc, cfg.Routing.PredictionGuard)
	applyDecodeGuardConfig(&sc, cfg.EffectiveDecodeGuard())

	estimator := estimate.New()
	sched, err := routing.NewScheduler(sc, reg, estimator)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("调度器配置非法: %w", err)
	}

	// 调度策略与三级过载门的生效状态。
	//
	// 单独记一条结构化日志，是因为这两个开关直接决定"这轮压测用的是哪套
	// 调度"，而它们在 YAML 里是分散的（strategy、overload.enabled）。
	// 事后翻日志时必须能一眼确认，而不是回去逐字读配置文件。
	logger.Info("routing_strategy_mode", map[string]any{
		"strategy":         sc.Strategy,
		"overload_enabled": sc.Overload.Enabled,
		"token_budget":     sc.Overload.TokenBudgetPerInstance,
		"decode_capacity":  sc.DecodeCapacity,
		"enter_ratio":      sc.Overload.EnterRatio,
		"exit_ratio":       sc.Overload.ExitRatio,
		// 长短请求分池的生效形态。它是四个分散字段（开关、三个阈值、
		// 超长档池与配额）的组合结果，事后翻日志时必须能一眼确认
		// "这轮实验到底开没开分池、超长档限制在哪些实例上"。
		"output_pools": sc.OutputPools.PoolDescription(),
		// 第 5 项：动态覆盖前缀亲和的生效形态（两个倍数阈值 + 降权幅度）。
		// 与分池同理——三个阈值分散在配置里，"这轮到底按什么阈值削亲和"
		// 必须能一眼确认，否则压测结果无法解释。
		"affinity_override": sc.AffinityOverride.AffinityOverrideDescription(),
		// 第 6 项：网关排队与背压的生效形态（队列容量、保留份额、
		// 等待上限、每实例 Token 速率）。
		"queue": sc.Queue.QueueDescription(),
		// 第 7 项：容量感知评分的生效形态（work 的三个权重、KV 软/硬阈值、
		// 吞吐估计的平滑与保鲜期、收窄后的 tie 阈值）。未选 capacity_aware
		// 策略时打印 `off(...)`——它同时证明"这一轮没有读这段配置"。
		"capacity": sc.Capacity.CapacityDescription(sc.Strategy),
		// 第 8 项：网关准入的生效形态（三项预算 + 按实例覆盖 + 回退策略）。
		"admission": sc.Admission.AdmissionDescription(),
		// 第 9 项：按后端 × 输出档位公平调度的生效形态。
		"fair_share": sc.FairShare.FairShareDescription(),
		// 每后端动态并发（AIMD）与尾延迟保护的生效形态。
		// 它们的槽位上下界、冷却、连续窗口数与基线都直接影响"这轮实验把
		// 并发压到了多少"，因此和排队/分池一样必须能一眼确认。
		"adaptive":   sc.Adaptive.AdaptiveDescription(),
		"tail_guard": sc.TailGuard.TailGuardDescription(),
		// 放大守卫：它回答的是"在途并发有没有越过后端的放大拐点，
		// 而且尾延迟确实随之上升"。未启用时打印 off，同样是
		// "这一轮没有读这段配置"的证据。
		"amplification_guard": sc.AmplificationGuard.AmplificationGuardDescription(),
		// 第 10 项：服务曲线 + 双预算 slack 的生效形态（窗口、拐点判据、
		// 两个预算比例、派发开销、按档基线来源）。未选 service_curve 策略时
		// 打印 `off(strategy=...)`——它同时证明"这一轮没有读这段配置"。
		//
		// 这一行是本次把该策略接上 YAML 的必要配套：M7 的
		// `normalizeServiceCurveConfig` 会把 0 补成默认值，
		// 因此"配了 0.70 结果生效 0.80"这类事只有读生效值才能发现。
		"service_curve":    sc.ServiceCurve.ServiceCurveDescription(sc.Strategy),
		"prediction_guard": predictionGuardDescription(sc.PredictionGuard),
	})

	colCfg := collector.DefaultConfig()
	healthInterval, metricsInterval := cfg.CollectorIntervals()
	colCfg.HealthInterval = healthInterval
	colCfg.MetricsInterval = metricsInterval
	// 指标标签过滤口径透传：为空时采集器沿用默认口径
	// （model_name = 实例的 backend_model），行为与改动前一致。
	//
	// 需要它才能修好"后端标签值与 backend_model 不一致 → 每一条样本都被
	// 静默筛掉"这类环境问题，而不用改代码或改后端。
	colCfg.MetricsLabelFilters = cfg.Collector.MetricsLabelFilters
	col := collector.New(colCfg, reg, breakerCfg, logger)

	return reg, sched, col, nil
}

// l3Stage1AndTuning 把 `cache.l3` 下那 13 个准入键装配成 M8 的第一阶段参数
// （`Stage1Options`）与第二阶段准入参数（`SemanticTuningOptions`）。
//
// # 为什么需要这个函数
//
// 这 13 个键 = `stage1.enabled` / `local_budget_us` / `index_refresh_ms` /
// `index_max_entries` / `posting_fanout` / `repeat_miss_ttl_ms` /
// `repeat_miss_capacity`（7 个）+ `max_concurrent_queries` / `acquire_timeout_ms` /
// `min_stage2_budget_ms` / `fp_sample_capacity`（4 个）+ `breaker.failure_threshold` /
// `breaker.open_ms`（2 个）。它们此前**一个字段都没有被装配**：M0 解析它们、
// `Validate` 对它们做非负与跨字段校验、`config.example.yaml` 也为它们写了文档，
// 而组合根从不拷贝。结果是"配置校验通过"与"配置生效"完全无关——实测把 13 个键
// 全部设成非默认值后，运行时的生效参数逐字节不变（只有启动横幅里的配置路径不同）。
//
// # 逐字段用"配置里写了没有"覆盖，而不是从 M8 的 Default*() 出发
//
// M0 的约定是"数值键 0 = 未配置"（负数是非法值，加载即失败），因此未配置必须
// **保持 0**、由 M8 的 normalizeSemanticTuning 决定兜底结果，这样装配后的行为
// 与本次装配之前逐位一致。特别地 `stage1.index_max_entries` 的兜底是
// **上下文相关**的（0 → `opts.MaxEntries`，不是常量 10000）：预先写 10000 会把
// 既有部署的本地索引容量从 `max_entries` 悄悄改成 10000，而既有部署从未表示过
// 这个意思。同理 `stage1.enabled` 必须保留 nil 指针（nil = 交给 M8 取默认开启，
// 显式 false = 单阶段消融基线），折叠成 bool 会让这两者不可区分。
//
// 只有两处例外，都在下面单独注明：
//
//	`repeat_miss_ttl_ms`：0 是**合法取值**（关闭负缓存），因此无条件写入。
//	`min_stage2_budget_ms`：0 在 M0 里是"未配置"、`config.example.yaml` 写明
//	  "由 M8 默认值接管（20ms）"，但 M8 的判据是 `MinStage2Budget < 0`，
//	  **放过 0**，兜底因此失效；而预算门自己的判据是 `> 0`，于是生效值 0
//	  让"剩余 deadline 够不够"这道门永远处在关闭状态。所以这一项在未配置时
//	  必须显式写入 M8 的默认值（取自 DefaultSemanticTuning，不硬编码），
//	  否则"文档写 20ms、生效 0s、门从来没检查过预算"会一直成立。
func l3Stage1AndTuning(l3 *config.SemanticCacheConfig) (cache.Stage1Options, cache.SemanticTuningOptions) {
	var s1 cache.Stage1Options
	var tuning cache.SemanticTuningOptions

	// —— 第一阶段：本地候选规划（7 个键）——
	if v := l3.Stage1.Enabled; v != nil {
		s1.Enabled = v
	}
	if v := l3.Stage1.LocalBudgetUS; v > 0 {
		s1.LocalBudget = time.Duration(v) * time.Microsecond
	}
	if v := l3.Stage1.IndexRefreshMS; v > 0 {
		s1.IndexRefresh = time.Duration(v) * time.Millisecond
	}
	if v := l3.Stage1.IndexMaxEntries; v > 0 {
		s1.IndexMaxEntries = v
	}
	if v := l3.Stage1.PostingFanout; v > 0 {
		s1.PostingFanout = v
	}
	// 0 在这里是有意义的运营取值（关闭负缓存），且 M8 对它没有兜底，
	// 因此无条件写入：用 `> 0` 守卫会把它写成"永远不赋值"，两者当前恰好等价，
	// 但那样代码就不再表达"0 是运营值"这件事，下一个人会把它当成缺省。
	s1.RepeatMissTTL = time.Duration(l3.Stage1.RepeatMissTTLMS) * time.Millisecond
	if v := l3.Stage1.RepeatMissCapacity; v > 0 {
		s1.RepeatMissCapacity = v
	}

	// —— 第二阶段准入：有界并发、预算门、诊断容量（4 个键）——
	if v := l3.MaxConcurrentQueries; v > 0 {
		tuning.MaxConcurrentQueries = v
	}
	if v := l3.AcquireTimeoutMS; v > 0 {
		tuning.AcquireTimeout = time.Duration(v) * time.Millisecond
	}
	// 预算门：**这是本段唯一"0 是合法运营取值"的键**，因此 M0 用指针表达
	// 三态，而这里**不能用 `> 0` 守卫**：
	//
	//	nil  = 配置里没写 → 写 M8 的默认值（`DefaultSemanticTuning()`，20ms）
	//	&0   = 显式关闭预算门（`admitStage2` 的判据正是 `> 0`）
	//	&n>0 = 显式门槛
	//
	// 修前这里只写默认值、再按 `> 0` 覆盖，于是 `min_stage2_budget_ms: 0`
	// 与"不写"装配出**同一个值** ⇒ "关掉预算门"这个合法运行点无法从 YAML
	// 表达。M8 的归一化**特意用 `< 0` 而不是 `<= 0`**（其余准入键是 `<= 0`）
	// 就是为了保住 0 这个语义，所以"0 被吞"的根因在 M0 分不出"没写"与
	// "写了 0"，不在 M8。
	//
	// 另注：**先写默认值再按需覆盖**是必需的——M8 的 `< 0` 判据不会替 0
	// 兜底，不补默认值就等于把门永久关着。
	tuning.MinStage2Budget = cache.DefaultSemanticTuning().MinStage2Budget
	if v := l3.MinStage2BudgetMS; v != nil {
		tuning.MinStage2Budget = time.Duration(*v) * time.Millisecond
	}
	if v := l3.FPSampleCapacity; v > 0 {
		tuning.FPSampleCapacity = v
	}

	// —— L3 三个外部依赖的熔断（2 个键）——
	// `Tuning.AnswerDriftCapacity` 刻意不在这里赋值：它至今**没有 M0 键**，
	// 因此"配不上"不是缺陷；要不要给它一个键是另一个决定，不在本次范围内。
	if v := l3.Breaker.FailureThreshold; v > 0 {
		tuning.Breaker.FailureThreshold = v
	}
	if v := l3.Breaker.OpenMS; v > 0 {
		tuning.Breaker.Open = time.Duration(v) * time.Millisecond
	}

	return s1, tuning
}

// l3AdmissionDescription 把装配出来的 L3 准入参数拼成一行，供启动日志确认。
//
// 存在的理由与 `routing_strategy_mode` 里那一串 `*Description()` 相同，但这一处
// 更硬：这 13 个键此前从未被装配，而 M0 的校验与 `config.example.yaml` 的文档
// 都写着它们，"配置里写了"与"运行时长这样"在那段时间里是两件无关的事。
// 一行生效值让"配了没生效"第一次成为可观测事实，而不是要读源码才能发现。
//
// 只打印数值：endpoint / model / API Key 一概不进日志（铁律 8）。
func l3AdmissionDescription(s1 cache.Stage1Options, t cache.SemanticTuningOptions) string {
	// nil 必须与 false 分开打印：前者是"配置里没写"（M8 取默认开启），
	// 后者是显式的单阶段消融基线，把两者印成同一个字会让日志失去意义。
	enabled := "unset"
	if s1.Enabled != nil {
		enabled = strconv.FormatBool(*s1.Enabled)
	}
	return fmt.Sprintf(
		"stage1.enabled=%s stage1.local_budget=%s stage1.index_refresh=%s stage1.index_max_entries=%d stage1.posting_fanout=%d stage1.repeat_miss_ttl=%s stage1.repeat_miss_capacity=%d | max_concurrent_queries=%d acquire_timeout=%s min_stage2_budget=%s fp_sample_capacity=%d breaker.failure_threshold=%d breaker.open=%s",
		enabled, s1.LocalBudget, s1.IndexRefresh, s1.IndexMaxEntries, s1.PostingFanout,
		s1.RepeatMissTTL, s1.RepeatMissCapacity,
		t.MaxConcurrentQueries, t.AcquireTimeout, t.MinStage2Budget, t.FPSampleCapacity,
		t.Breaker.FailureThreshold, t.Breaker.Open)
}

// gatewayQueueConfig maps queue options through the M0 effective-value contract.
func gatewayQueueConfig(cfg *config.Config) routing.QueueConfig {
	qc := routing.DefaultQueueConfig()
	qc.Enabled = cfg.Routing.Queue.Enabled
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

// toRoutingWeights 把 M0 的权重结构转成 M7 的权重结构。
//
// 两个结构字段一一对应但类型不同（M0 是纯数据结构、不依赖任何业务模块，
// M7 自己定义成本函数的权重）。把转换点集中在装配层是刻意的：
// 跨模块的字段对应关系只在这里出现一次，不会散落到业务模块里。
func toRoutingWeights(w config.RoutingWeights) routing.Weights {
	return routing.Weights{
		GPU:             w.GPU,
		Concurrency:     w.Concurrency,
		EWMATTFT:        w.EWMATTFT,
		Queue:           w.Queue,
		ContextMismatch: w.ContextMismatch,
		PrefixAffinity:  w.PrefixAffinity,
		TPOT:            w.TPOT,
		DecodeQueue:     w.DecodeQueue,
		DecodeTokens:    w.DecodeTokens,
		LongRequest:     w.LongRequest,
	}
}

// resolveAbsolutePath 把外部传入的路径解析为已校验的绝对路径。
//
// 规则来自 docs/governance/path-and-naming-standard.md：
//   - 禁止依赖当前工作目录，因此不用 filepath.Abs 去"补全"路径；
//   - 相对路径以显式项目根或可执行文件位置识别出的项目根为基准；
//   - 空值回落到根目录下的固定子路径，保证零参数启动仍然可用；
//   - 仅在运行时把结果正规化为绝对路径并检查可访问性，仓库中不保存设备路径。
func resolveAbsolutePath(raw, rootEnv, fallback string) (string, error) {
	root := strings.TrimSpace(os.Getenv(rootEnv))
	if root != "" {
		if !filepath.IsAbs(root) {
			return "", fmt.Errorf("环境变量 %s 必须是绝对路径，实际为 %q", rootEnv, root)
		}
		root = filepath.Clean(root)
	}

	candidate := strings.TrimSpace(raw)
	relativeInput := candidate == "" || !filepath.IsAbs(candidate)
	if relativeInput && root == "" {
		root = projectRootFromExecutable(fallback)
	}
	switch {
	case candidate == "":
		if root == "" {
			return "", fmt.Errorf("未提供配置文件路径，且无法从可执行文件位置推导项目根；可设置 %s", rootEnv)
		}
		candidate = filepath.Join(root, filepath.FromSlash(fallback))
	case !filepath.IsAbs(candidate):
		if root == "" {
			return "", fmt.Errorf("无法为仓库相对配置路径 %q 确定项目根；可设置 %s", candidate, rootEnv)
		}
		candidate = filepath.Join(root, candidate)
	}

	abs := filepath.Clean(candidate)
	if !filepath.IsAbs(abs) {
		return "", fmt.Errorf("配置文件路径必须是绝对路径，实际为 %q", abs)
	}
	if relativeInput {
		rel, err := filepath.Rel(root, abs)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("仓库相对配置路径不得越出项目根: %q", raw)
		}
	}
	if _, err := os.Stat(abs); err != nil {
		return "", fmt.Errorf("配置文件不可访问: %s: %w", abs, err)
	}
	return abs, nil
}

func projectRootFromExecutable(fallback string) string {
	executable, err := os.Executable()
	if err != nil {
		return ""
	}
	executableDir := filepath.Dir(executable)
	candidates := []string{executableDir, filepath.Dir(executableDir)}
	for _, candidate := range candidates {
		candidate = filepath.Clean(candidate)
		if _, err := os.Stat(filepath.Join(candidate, filepath.FromSlash(fallback))); err == nil {
			return candidate
		}
	}
	return ""
}
