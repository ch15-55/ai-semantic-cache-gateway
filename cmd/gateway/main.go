// --- 模块边界声明 ---
// 模块: M12 进程装配 (cmd/gateway/)
// 职责 网关进程启动、配置读取和关闭。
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
// 调度支持前缀亲和、队列 SLO 和 Soft-PD，缓存分层提供精确与语义复用。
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
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/api"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/ratelimit"
	"maas-smart-gateway/internal/routing"
)

// version 由构建时注入：go build -ldflags "-X main.version=..."
var version = "3.0.0-dev"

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
	if cfg.Gateway.Mode.Valid() && strategyName != "dynamic" {
		return errors.New("gateway.mode requires the dynamic scheduler to be assembled")
	}
	if cfg.Routing.DistributedAdmission.Enabled && strategyName != "dynamic" {
		return errors.New("routing.distributed_admission requires the dynamic scheduler")
	}
	if cfg.Routing.DisaggregatedPD.Enabled && strategyName != "dynamic" {
		return errors.New("routing.disaggregated_pd requires the dynamic scheduler")
	}
	forbidBaseline := cfg.Routing.DistributedAdmission.Enabled || cfg.Routing.DisaggregatedPD.Enabled
	go watchGatewayMode(ctx, *configPath, cfg.Gateway, handler, logger, forbidBaseline)
	switch strategyName {
	case "dynamic":
		reg, sched, col, err := buildDynamicRouting(ctx, cfg, logger)
		if err != nil {
			return err
		}
		handler.EnableScheduler(reg, sched, gatewayBreakerConfig(cfg))

		// 决策日志开关：压测时关闭全量明细可降低日志开销。
		sched.SetLogDecisions(cfg.Routing.LogDecisions == nil || *cfg.Routing.LogDecisions)

		// 退出时释放调度器持有的后台资源：第 6 项的排队放行调度循环是
		// 本进程里唯一由调度器起的 goroutine。未启用队列时是空操作，
		// 但仍要调用——否则"优雅退出后 goroutine 数归零"这条检查
		// 会因为一个没关的循环而失效。
		defer sched.Close()
		if err := runBackendPreflight(ctx, cfg, col, logger); err != nil {
			return err
		}
		go col.Run(ctx)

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
				BlockRunes:            cfg.Prefix.BlockRunes,
				AdaptiveTTL:           cfg.Prefix.AdaptiveTTL,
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
				"block_runes":              cfg.Prefix.BlockRunes,
				"max_instances_per_prefix": maxInst,
				"note":                     "亲和奖励会被负载门控缩放：实例越接近饱和，亲和权重越低",
			})
		}
	case "round_robin":
		if cfg.Routing.SoftPD.Enabled {
			return errors.New("routing.soft_pd requires -routing dynamic")
		}
		if cfg.Prefix.KVEvents.Enabled {
			return errors.New("prefix.kv_events requires -routing dynamic")
		}
		if err := runBackendPreflight(ctx, cfg, nil, logger); err != nil {
			return err
		}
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
		handler.Scheduler().RegisterDistributedAdmissionMetrics(m.Registry())
		go api.NewStatsCollector(handler, handler.Registry(), cfg.MetricsInterval()).Run(ctx)
		logger.Info("metrics_enabled", map[string]any{
			"endpoint":       "/metrics",
			"sync_interval":  cfg.MetricsInterval().String(),
			"histogram_note": "TTFT/TPOT/耗时均为直方图，可直接在 Prometheus 里算 P99",
		})
	}
	defer handler.StartKVEvents(ctx)()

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
		cacheOpts.Epoch = cfg.Cache.Epoch
		cacheOpts.Tags = cache.TagOptions{
			Enabled: cfg.Cache.Tags.Enabled, MaxTags: cfg.Cache.Tags.MaxTagsPerRequest,
			MaxTagLength: cfg.Cache.Tags.MaxTagLength, MaxKeysPerTag: cfg.Cache.Tags.MaxKeysPerTag,
		}
		cacheOpts.StrictCompletion = cfg.Cache.StrictCompletion
		cacheOpts.AllowLengthFinishReason = cfg.Cache.AllowLengthFinishReason
		cacheOpts.ReasoningCompletion = cfg.Metrics.ReasoningTTFTEnabled || cfg.Cache.ReasoningStripOnReplay ||
			cfg.Server.Protocols.OpenAIResponses || cfg.Server.Protocols.AnthropicMessages
		cacheOpts.ToolResult = cache.ToolResultOptions{
			Enabled: cfg.Cache.ToolResult.Enabled, MaxEntries: cfg.Cache.ToolResult.MaxEntries,
			TTL: time.Duration(cfg.Cache.ToolResult.TTLSeconds) * time.Second,
		}
		cacheOpts.Writeback = cache.ExactWritebackOptions{
			Capacity: cfg.Cache.Writeback.Capacity,
			MaxBytes: cfg.Cache.Writeback.MaxBytes,
			Workers:  cfg.Cache.Writeback.Workers,
		}
		cacheOpts.L1Shards = cfg.Cache.L1.Shards
		cacheOpts.FlightShards = cfg.Cache.Singleflight.Shards
		if d := cfg.Cache.DistributedSingleflightSettings(); d.Enabled {
			cacheOpts.DistributedSingleflight = &cache.DistributedSingleflightOptions{
				LockTTL: time.Duration(d.LockTTLMS) * time.Millisecond, WaitTimeout: time.Duration(d.WaitTimeoutMS) * time.Millisecond,
				PollFallback: time.Duration(d.PollFallbackMS) * time.Millisecond, UsePubSub: d.UsePubSub == nil || *d.UsePubSub,
			}
		}
		cacheOpts.L1MaxBytes = cfg.Cache.L1.MaxBytes
		cacheOpts.L1MaxEntryBytes = cfg.Cache.L1.MaxEntryBytes
		cacheOpts.L1Compress = cfg.Cache.L1.Compression == "zstd"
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
		cacheOpts.L2SlidingTTL = cfg.Cache.L2.SlidingTTL
		cacheOpts.L2Compress = cfg.Cache.L2.Compression == "zstd"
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
			p.RequireExplicitTemperature = cfg.Cache.Policy.RequireExplicitTemperature
			p.TemperatureThreshold = cfg.Cache.Policy.TemperatureThreshold
			p.DenyTools = cfg.Cache.Policy.DenyTools
			p.ReadOnlyTools = cfg.Cache.Policy.ReadOnlyTools
			p.AutoDetectReadonlyAnnotations = cfg.Cache.Policy.AutoDetectReadonlyAnnotations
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
				GuardMode:      l3.GuardMode,
				DisableTaskAST: !l3.TaskASTActive(),
				DomainPolicy:   l3.CompiledDomainPolicy(),
				Retrieval: &cache.SemanticRetrievalOptions{
					Lexicon: l3.CompiledBilingualLexicon(), Multilingual: l3.MultilingualEmbedding(),
				},
				StartupProbe:               time.Duration(l3.StartupProbeMS) * time.Millisecond,
				ProfileEmbeddingTimeout:    time.Duration(l3.ProfileEmbeddingTimeoutMS) * time.Millisecond,
				ProfileEmbeddingBatchSize:  l3.ProfileEmbeddingBatchSize,
				Eviction:                   evictionOpts,
				QueryMemo:                  queryMemoOpts,
				AnswerGuard:                cache.SemanticAnswerGuardOptions{Enabled: l3.AnswerGuard.Enabled, MaxAnswerBytes: l3.AnswerGuard.MaxAnswerBytes},
				SingleTurnOnly:             l3.SingleTurnOnly,
				SkipTemporal:               l3.SkipTemporal,
				MinCosine:                  l3.MinCosine,
				FastAcceptCosine:           l3.FastAcceptCosine,
				MinLengthRatio:             l3.MinLengthRatio,
				MaxLengthRatio:             l3.MaxLengthRatio,
				MaxTemperature:             l3.MaxTemperature,
				Enabled:                    true,
				Mode:                       l3.Mode,
				KnowledgeRevision:          l3.KnowledgeRevision,
				ContextWindowTokens:        l3.ContextWindowTokens,
				ChunkTokens:                l3.ChunkTokens,
				ChunkOverlapTokens:         l3.ChunkOverlapTokens,
				DenseCandidates:            l3.DenseCandidates,
				SparseCandidates:           l3.SparseCandidates,
				FusedCandidates:            l3.FusedCandidates,
				RerankCandidates:           l3.RerankCandidates,
				QueryBudget:                time.Duration(l3.QueryBudgetMS) * time.Millisecond,
				MaxPromptTokens:            l3.MaxPromptTokens,
				MaxQuestionBytes:           l3.MaxQuestionBytes,
				LongPromptTokens:           l3.LongPromptTokens,
				LongPromptQueryBudget:      time.Duration(l3.LongPromptQueryBudgetMS) * time.Millisecond,
				CompleteLookup:             l3.CompleteLookup,
				CompleteLookupMaxWorkflows: int(l3.CompleteLookupMaxWorkflows),
				SyncBudget:                 time.Duration(l3.SyncBudgetMS) * time.Millisecond,
				ProfileQueueCapacity:       l3.ProfileQueueCapacity,
				MaxEntries:                 l3.MaxEntries,
				TTL:                        time.Duration(l3.TTLSeconds) * time.Second,
				ShadowSampleRatio:          l3.ShadowSampleRatio,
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
		if m := handler.Metrics(); m != nil {
			orch.RegisterCoordinationMetrics(m.Registry())
		}
		// 将启动配置的版本作为缓存围栏发布。Redis 模式下这会让旧副本
		// 定向失效该模型的 L1；新副本扩容时也不会复用未知版本的本地热点。
		for _, m := range cfg.Models {
			orch.ActivateModelVersion(m.Name, m.CacheRevision)
		}
		go orch.RunInvalidationSubscriber(ctx)
		if orch.TagsEnabled() {
			go orch.RunTagInvalidationSubscriber(ctx)
		}
		go orch.RunExactWriteback(ctx)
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
