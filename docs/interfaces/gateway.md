# 接口文档 · M12 进程装配

工程化配置装配 L2 延后写回线程和模式文件监听。模式热切只应用新 YAML 的合法模式值，依赖、拓扑和预算等其余配置下次启动时生效。

2026-11-15 成本开关装配：M12 将 M0 `cache.l3.coalesce_profiles` 与
`cache.l3.canonical_rerank_order` 原样传至 M8 `SemanticOptions.CoalesceProfiles`
与 `CanonicalRerankOrder`。缺省 false 不变；组合根不合并任务、不重排文档，
不改评分、安全围栏或服务线程数。

2026-11-13 生命周期配置装配：新增 `semantic_lifecycle.go` 的 `semanticLifecycleOptions`，将 M0 的 eviction/query_memo 字段原样映射到 M8 同名 Options，仅将毫秒转为 time.Duration。零权重和关闭开关保持原样，不在组合根默认化、筛选候选或执行删除。所有后台维护仍由原 RunSemantic worker 拥有。

同轮在 `semanticDependencyOptions` 中原样传递 `vector_store.scroll_page_size`；0 的后台分页默认值由 M8 收敛。保持三依赖响应预算、前台查询预算与停止预算的装配值。

## 职责与边界

本模块是**组合根（composition root）**：读配置、造对象、注入依赖、按顺序启动、优雅退出。

它是**唯一允许 import 全部内部包**的模块。其他所有模块彼此之间只按 `INTERFACES.md` 的依赖方向通信；把它们接在一起的知识只存在于这里。

**本模块不含任何领域算法**。它的每一行都应该是「取值 → 构造 → 注入 → 启动」，如果出现了 if/else 的业务判断，说明逻辑放错了地方。

2026-10-29：装配读取 `sync_budget_ms`、`max_conns`、`input_isolation`。`miss_conversion.enabled` 时才解析语料路径并调用已有语义写入；关闭时不读文件。

| 路径 | 允许读写 |
| --- | --- |
| `cmd/gateway/main.go` | ✅ 本模块 |
| `cmd/gateway/semantic_reuse_shadow.go`、`semantic_reuse_shadow_test.go` | ✅ 本模块：影子复核配置映射及装配验证 |
| `internal/*` | ❌ 只调用，不修改（只读 `config.Config` 的取值） |
| `config/*.yaml` | ❌ 只读（由 M0 加载） |
| `deploy/` | ❌ 部署侧配置在这里，但不由本模块维护 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

M12 传递 `reranker.max_concurrent_documents`、`reranker.deduplicate_equivalent_answers` 和 `profile_embedding_batch_size`。启用文档槽时，M8 在监听前的既有依赖探活中用真实重排端点校验合成文档批。

M12 将 `routing.prefill_burst_cost` 和 `cache.l3.stage1.fence_only` 分别传入 M7 的 `Config.PrefillBurstCost` 和 M8 的 `Stage1Options.FenceOnly`。

装配 Outlier 半开恢复时，把已配置的上游首包超时传给 Registry 作为推理 TTFT 上限。

`breaker_transition` 记录 `error_rate_outlier` 时带有 `outlier_window`。该对象包含 `window_seconds`、`requests`、`failures`、`error_rate`（0 到 1）和 `failure_reasons`。原因是固定类别 `transport`、`status_5xx`、`response_header_timeout`、`stream_read` 和 `unclassified`，仅出现计数大于零的类别，不含上游错误正文。

### L3 完整判定（2026-11-16）

v2装配 `CompleteLookupMaxWorkflows`：原样把M0非负值传给M8，0采用M8默认64；不改变实际模型/向量并发、后台队列、M3超时及原HTTP请求体上限。

2026-11-16 完整判定装配：将 M0 `cache.l3.complete_lookup` 原样映射为 M8 `SemanticOptions.CompleteLookup`，默认 false。QueryBudget/SyncBudget 数值仍原样传递，前台豁免由 M8/M11 执行，不能在组合根清零后台或依赖故障预算。GPU 推理服务独立配置与验证，不在网关装配中隐式下载、替换模型或分配设备。

### 被动容量观察闭环（2026-11-14，待窗口验证）

此开关仅在启动构造 Registry 时生效；热加载不在线切换，需要重启。

组合根只将 `cfg.Routing.CapacityObserver.Enabled` 原样传给
`registry.Options.CapacityObserverEnabled`。默认 false，无额外 flag 或配置回退。
M4/M5/M7/M11 共用同一个注册中心 observer；不启动服务、worker 或新采集请求。
观察 ON/OFF 的评分、缓存、Mock、并发和初始库配置必须相同；新增开销待原生测量。


2026-11-13：M12 将 cache.l3.answer_guard.enabled/max_answer_bytes 原样映射为 M8 SemanticAnswerGuardOptions，不推导可信度或调整检索门限；默认关闭。启用/验证范围见 M0/M8 契约，运行时准入发生在 M11 的完整响应路径。

2026-11-12 答案复核装配：仅在 cache/L3 已启用时，将 `l3.EffectiveReuseShadow()` 的有效配置逐字段映射到 `SemanticOptions.ReuseShadow`，包括 `Mode`。`timeout_ms` 转为 `time.Duration` 毫秒，其余字段原样传递；不借用 embedding/reranker 凭据，不填默认服务地址，不在组合根调用判定模型。M0 负责配置校验/默认，M8 负责总预算、取消、并发、总调用数和关闭。默认关闭、默认 mode=shadow；shadow 的 Equivalent 仅用于统计，显式 enforce 按 M8 契约通过全部独立检查后才允许真实 HIT。M12 不修改现有 execution_core 或任何部署配置。

2026-11-11 静态知识库装配：`Config.Cache.ReadOnly` 原样映射至 M8 `Options.ReadOnly`，不在 M12 改变查询或写入策略。

2026-11-11 检索调优装配：`cache.l3.vector_store.hnsw_ef` 原样传入 M8 `SemanticVectorStoreOptions.HNSWEF`，0 的省略语义及检索共享身份由 M8 负责，不在 M12 修改搜索结果。

2026-11-12 大库预热装配：`cache.l3.disable_vector_snapshot_warm` 原样传至 M8 `SemanticOptions.DisableVectorSnapshotWarm`，默认 false。该开关仅针对可选整库预测快照，不改变元数据刷新或前台检索。

2026-11-11 资源上限装配：`Config.Prefix.MaxEntries` / `MaxSharedPublishes` 原样传入 M9 `Options`，默认值及软提示丢弃语义由 M9 负责，M12 不另建无界发布工作者。

2026-11-11 安全审查：M12 将 `cache.l3.max_response_bytes` 同时传给 embedding、reranker 的 `SemanticServiceOptions.MaxResponseBytes` 与向量存储的 `SemanticVectorStoreOptions.MaxResponseBytes`，0 原样交 M8 采用 64MiB 默认上限。它只限制依赖响应字节，不改变既有查询/响应头/生成超时，也不允许使用被截断的结果。

2026-11-05：M12以`Config.EffectiveDecodeGuard()`构造M7 `Config.DecodeGuard`，字段原样传递并复制长度边界slice；不在装配层重训、改选或补零。routing.decode_guard缺省关闭，S1-DG22的配置/观测/预留交接由M0/M7/M11契约共同定义；前4初始化请求与第5次首正式决策的anchor约定必须与运行器核对。

M12 将 `cache.l3.suppress_ambiguous_writeback`（`config.SemanticCacheConfig.SuppressAmbiguousWriteback`，布尔值，缺省 `false`）原样映射到 `cache.SemanticOptions.SuppressAmbiguousWriteback`。开启后由 M8 消费 M11 传递的本请求查找结果，在最终 enforce 查找结果不能证明可学习时阻止新语义记录入队；保留 `checkAnswerDrift`、后端响应、L1/L2、原评分和 TTL，M12 不另设判定逻辑。

2026-10-29续：阶段观测开启时将M11 `NewIngressTimingHooks()`装配到HTTP Server的ConnContext/ConnState；关闭时不安装连接观测。HTTP/2不使用连接级时标冒充逐流时标。

### Accept 返回前的入口观测层装配（2026-10-30）

`metrics.accept_timing.enabled` 打开时，M12 装配 M11 的 `AcceptTiming`：

1. `handler.AcceptTiming()` 取观测器（未启用时为 nil）；
2. **监听器由装配层显式创建**：`net.Listen("tcp", cfg.Server.Listen)` 后交给 `acceptTiming.Wrap(ln)`，再走 `srv.Serve(...)`。`http.Server.ListenAndServe` 内部自己 listen，外部拿不到「Accept 返回之前」的窗口，这是必须改走 `Serve` 的唯一原因；
3. `acceptTiming.Start(ctx)` 启动内核 accept 队列深度采样，协程由根 ctx 管理，优雅退出即止；
4. `srv.ConnContext` / `srv.ConnState` 仍装配 M11 的 `NewIngressTimingHooks()`——本开关打开时**同样安装**连接 hooks（条件为 `latency_phases.enabled || accept_timing.enabled`），否则拿不到连接侧的窗口；
5. 启动日志 `gateway_started` 新增字段 `accept_timing`，取值形如 `on(capacity=4096,backlog_sample_interval_ms=100)` / `off(accept_timing_disabled)`，避免「这次跑有没有开观测」只能靠猜。

**未打开时**仍走 `srv.ListenAndServe()`，默认路径逐位不变。装配层不含任何排队、调度或转发逻辑：包装监听器只做计时。

**2026-10-30 复核修正**：原文「TCP keepalive 显式复刻 `ListenAndServe` 内部的 3 分钟周期，避免观测开启即改变传输层行为」**与当前被测工具链不符，已删除**。核对 Go 1.27 的 `net/http` 源码：`ListenAndServe` 内部只是 `net.Listen("tcp", addr)` + `Serve(ln)`，已经没有 `tcpKeepAliveListener`，也不存在「3 分钟周期」；keepalive 由 `net.Listen` 的默认 `ListenConfig` 建立（实测 `TCP_KEEPIDLE` = 15 s）。包装层原先显式设置 3 分钟周期，等于把 keepalive idle 从 15 s 改成 180 s——这正是「观测开关改变传输行为」。现已移除该显式设置，实测包装路径与未包装路径的 `TCP_KEEPIDLE` 一致（M11 侧有对应测试钉住）。

**观测开启不是零扰动**：每条连接会多若干次 `time.Now()` 取样、环形缓冲加锁与 `ConnContext`/`ConnState` 钩子调用；不得声称观测路径与默认路径逐位等价。HTTP/1 与明文 HTTP/2（`server.unencrypted_http2`）的支持范围不变；当前部署为明文 TCP，不提供 TLS。

### 队列复检预算默认装配修复（2026-10-29）

Mock 梯度证据 `tail-attribution-gradient-20261029`：配置 `max_wait_ms=2000` / `retry_interval_ms=1`，未配置 `max_redispatch_attempts`，140/160 RPS 的全部 503 分别为466/973条，均只有3次复检；失败排队P99分别15.42/164.55ms。M0 契约的未配置语义应按 `Config.EffectiveQueueMaxRedispatchAttempts()` 推导2001。

修复前装配由 `routing.DefaultQueueConfig()` 起步，只在原始配置字段大于0时覆盖，因而保留旧默认3。独立控制 `tail-queue-budget-control-20261029` 显式写2001后，503排队P99约2020ms，验证非零配置接通。需求：在独立业务行为变更中按M0有效值装配，并验证未配置与显式3/2001三个分支；已修复：M12统一调用M0有效值getter后传入M7；未配置按窗口推导，显式3或2001原样保留。调大预算的控制组仍有14.35%整体失败，不能把更长等待当成性能修复。

2026-10-29 装配 max_concurrent_dials；MISS预热完整继承语料的租户、模型版本、生成参数与Extra围栏，不再只传temperature。

2026-10-14：正数 `server.http2_max_concurrent_streams` 映射 `http.Server.HTTP2.MaxConcurrentStreams`；0 不创建自定义 HTTP2Config，保留 Go 默认。明文 HTTP/2 开关仍独立由 `server.unencrypted_http2` 控制。

`cache.l3.vector_store.search_concurrency`原样映射到`cache.SemanticVectorStoreOptions.SearchConcurrency`。0保留共享依赖闸门；正数显式开启独立有界Qdrant检索池，模型池上限仍来自`cache.l3.max_concurrent_queries`。独立池等待、取消、并发与查询预算的运行语义由M8负责，M12不另建工作者或修改预算。



### 命令行接口

| 参数 | 默认 | 语义 |
| --- | --- | --- |
| `-config` | 空 | 配置文件路径。优先使用仓库相对路径；依次基于 `MAAS_GATEWAY_PROJECT_ROOT` 或可执行文件位置推导的项目根解析，绝不相对当前工作目录解析 |
| `-listen` | 空 | 覆盖配置中的监听地址，例如 `127.0.0.1:8080` |
| `-routing` | `dynamic` | `dynamic`（两阶段动态调度）或 `round_robin`（P0 加权轮询基线） |
| `-version` | `false` | 打印版本号后退出 |
| `-check-config` | `false` | 仅校验配置文件后退出（退出码 0 表示通过） |
| `-mutex-profile-fraction` | `0` | 运行时互斥锁采样；0 关闭，正数传给 `runtime.SetMutexProfileFraction`。仅本地受控诊断时启用，原始 profile 由管理密钥保护的 `/debug/pprof/mutex` 导出 |
| `-block-profile-rate` | `0` | 阻塞采样间隔（纳秒）；0 关闭，正数传给 `runtime.SetBlockProfileRate`。仅本地受控诊断时启用，原始 profile 由管理密钥保护的 `/debug/pprof/block` 导出 |
| `-semantic-shutdown-drain` | `0` | 实验性语义维护关闭排空总预算；接受 `0` 或 `(0, 8s]`（例如 `8s`），负数或超过 8s 启动即拒绝。0 保留原关闭路径，显式正值的时序与确认见下方退出契约 |

CPU profile 可在受控采样期间从管理密钥保护的 `/debug/pprof/profile` 导出。所有采样默认关闭；profile 运行的数据不得用于无 profiler 正式性能验收。

**版本号**由构建时注入：`go build -ldflags "-X main.version=..."`，默认值 `3.0.0-dev`。

### 路径解析契约

`resolveAbsolutePath(raw, rootEnv, fallback)` 的规则来自 `../governance/path-and-naming-standard.md`：

| 规则 | 说明 |
| --- | --- |
| 禁止依赖当前工作目录 | **刻意不用 `filepath.Abs` 去「补全」路径** |
| 相对路径以项目根拼接 | 根目录优先取 `rootEnv`；未设置时从可执行文件所在目录或其父目录识别 fallback；无法识别才拒绝 |
| 空值回落到根目录下的固定子路径 | 保证零参数启动仍可用（fallback 为 `config/config.example.yaml`） |
| 结果必须是绝对路径**且可访问** | 否则拒绝启动，避免带病运行 |
| 仓库相对路径不得越出项目根 | `..` 越界会被拒绝；需使用项目外配置时应显式传入绝对路径 |

环境变量 `MAAS_GATEWAY_PROJECT_ROOT` 本身也必须是绝对路径，否则报错。

**启动时会把解析后的配置绝对路径打印到 stderr**，便于排查「改的配置没生效」这类问题。

### 启动顺序（顺序本身是契约）

```text
1. 解析配置绝对路径          → 失败即退出（退出码 1）
2. config.Load(path)         → 失败即退出
3. -check-config 提前返回
4. 构造 accesslog.Logger
5. 构造 backend.Adapter（带上游响应头超时）
6. api.New(cfg, logger, adapter, selector)
7. handler.SetConfigPath(path)
8. 建立根 context（signal.NotifyContext：SIGINT / SIGTERM）
9. 按 -routing 分支装配：
     dynamic      → buildDynamicRouting + EnableScheduler + 登记模型名/adapter
                    + go col.Run(ctx) + 决策日志开关
                    + 若启用前缀亲和：可选建 Redis 共享 → NewDirectory
                      → EnablePrefixAffinity → 可能 go RunSharedSync
                      → 亲和 Prune 定时器 goroutine
     round_robin  → 记录一条 warn 日志（明示「未启用动态调度」）
10. 若 metrics.enabled：metrics.New + EnableMetrics + go StatsCollector.Run(ctx)
11. 若限流启用：ratelimit.New + EnableRateLimit + go RunJanitor + ctx 桥接
12. 若 cache.enabled：填 cache.Options（含 L1 条件准入与 policy 覆盖）+ cache.New
                     + EnableCache + 激活配置内各模型 cache_revision
                     + go orch.RunInvalidationSubscriber(ctx) + go orch.RunJanitor(ctx) + go orch.RunSemantic(ctx)
13. 构造 http.Server（Handler: handler.Handler()）
14. PrintStartupBanner + 日志
15. go srv.ListenAndServe()
16. select { 服务错误 | ctx.Done() }
17. 优雅关闭：srv.Shutdown(10s 超时)
```

### 为什么 HTTP 服务必须最后构造

`handler.Handler()` **依据当时的装配状态生成路由表**。若提前构造（例如在启用 metrics 之前），`/metrics` 不会出现在路由表里，表现为「配置开了但接口 404」——这类顺序问题很难从代码表面看出来，因此显式集中到最后。

### 关键装配细节

| 位置 | 细节 |
| --- | --- |
| 上游超时 | `cfg.Upstream.ResponseHeaderTimeoutMS > 0` 时用配置值，否则用 `config.DefaultUpstreamResponseHeaderTimeout`（60s） |
| 模型名/adapter 登记 | 遍历 `cfg.Models[].Endpoints[]`，调 `col.SetModelName` 与 `col.SetMetricsSource`；`metrics_adapter` 为空时回落 `collector.AdapterAuto` |
| 决策日志 | `cfg.Routing.LogDecisions == nil \|\| *cfg.Routing.LogDecisions`（**nil 视为开启**） |
| 亲和共享 | **只在 `cache.enabled && cache.l2.driver == redis` 时**创建共享后端 |
| L1 条件准入 | `cache.l1.admission` 逐字段覆盖 `cache.DefaultL1AdmissionOptions()`；未配置保留保守默认值，显式 `enabled:false` 用作无条件写 L1 的消融基线 |
| 缓存 policy 覆盖 | `cfg.Cache.Policy != nil` 时逐字段覆盖 `cache.DefaultPolicy()` |
| 熔断阈值 | 经 `registry.BreakerConfig{...}` 传入，值来自 `cfg.BreakerSettings()` |
| 调度权重 | 从 `cfg.Routing.Weights` 填入 `routing.Weights`（含 decode 负载四项 `TPOT` / `DecodeQueue` / `DecodeTokens` / `LongRequest`）；**权重全为 0 说明 YAML 没写 routing 段**，此时用 `routing.DefaultWeights()` |
| decode 归一化上界 | `tpot_normalize_ms` / `decode_queue_normalize` / `decode_tokens_normalize` 只在 `> 0` 时覆盖 `routing.DefaultConfig()`（50 / 16 / 2048）；0 表示未配置 |
| 调度策略 | `cfg.RoutingStrategy()` → `sc.Strategy`；缺省（未配置或空串）等价于 `weighted_cost` |
| 预计完成时间参数 | `routing.estimate.decode_capacity` / `default_output_tokens` / `max_tokens_scan_bytes` 只在 `> 0` 时覆盖 M7 默认值（4 / 256 / 262144） |
| 三级过载门 | 从 `routing.DefaultOverloadConfig()` 出发**逐字段**用 `routing.overload.*` 覆盖（只有 `> 0` 才覆盖）；`enabled` 直接取配置的布尔值，**缺省 false**。不整体替换是为了让"只配了预算"的部署不丢掉其余阈值的默认值——那会让迟滞的进入/恢复比例变成 0，状态机在阈值附近反复切换 |
| decode 进度口径 | `routing.progress.instant_alpha` / `tpot_window` 经 `registry.Options` 传入 M4（0 = 未配置，由 M4 默认值接管）；`chunk_interval` / `interval_ms` 由 M11 直接从 `config.Config` 读（它自己就是编排层） |
| 长请求阈值 | `cfg.Collector.LongOutputTokens` 经 `registry.Options` 传入；0 表示未配置，由 M4 的 `DefaultLongOutputTokens`（256）接管 |
| 容量感知评分 | `sc.Capacity` 从 `routing.DefaultCapacityConfig()` 出发**逐字段**用 `routing.capacity.*` 覆盖（只有 `> 0` 才覆盖，0 表示"配置里没写"）。**两个例外无条件原样传递**：`kv_pressure_threshold`（0 表示"不启用 KV 硬过滤"）与 `tie_epsilon`（0 表示"沿用 `routing.tie_epsilon`"）——按 `> 0` 条件覆盖会把"显式关闭"变成"用默认值"。本段**没有 `Enabled`**：开关就是 `sc.Strategy` 是否为 `capacity_aware`，不选它时本段一次都不会被读到 |
| 网关准入 | `sc.Admission` 从 `routing.DefaultAdmissionConfig()` 出发：`Enabled` 直接取 `routing.admission.enabled`（**无条件**）；`Default` 三项预算与每一条 `Overrides` **逐字段**映射；`fallback` **只在非空时**覆盖（缺省 `off` 由 M7 的默认值给出）。逐字段映射与 M7 的 `BudgetFor` 完全一致——只写了 `max_decode_streams` 的实例不该因此丢掉 `default` 里的 Token 预算 |
| 按档公平调度 | `sc.FairShare` 从 `routing.DefaultFairShareConfig()` 出发：`Enabled` **无条件**取 `routing.fair_share.enabled`；`quantum` 只在 `> 0` 时覆盖；`instance_weights` 非空时整表映射 |
| `CumulativeShareMargin` | 用指针判空：`!= nil` 才覆盖；缺失时沿用 M7 的默认值 0（关闭）。 |
| `round_robin` | 只记一条 warn 日志，**不构造**注册中心/调度器/采集器 |

### 为什么亲和共享跟随 L2 驱动

`prefixShared` 只在 `cache.l2.driver == "redis"` 时创建。理由：两者的前提条件完全相同（「这是多副本部署，存在共享存储」）。**再加一个独立开关只会多出一种配错的方式**，例如「缓存用内存、亲和却去连 Redis」，语义上自相矛盾。

### goroutine 生命周期契约

`newAsyncLogWriter(io.Writer)` 的访问日志输出由一个后台 worker 按 `Write` 接受顺序批量写出，默认每 2ms 刷新。待输出和正在输出的有效字节合计上限为 8MiB；满时 `Write` 等待空间释放，保留同步日志原有的背压语义，不返回虚假的成功，也不设置超时后丢弃日志。缓冲扩容有上限，待写和正在写的两个 backing buffer 分别不超过 8MiB。单次输入超过 8MiB 返回 `0, errAsyncLogTooLarge`，不部分接受。正常 `Write` 返回成功表示已经复制到内部缓冲，尚不表示目标已持久化。

目标短写且未返回错误按 `io.ErrShortWrite` 处理；目标错误保留原错误。后台遇到首个失败后停止输出并锁存错误，后续 `Write` 及所有 `Close` 返回该错误，已接受但未成功输出的日志通过关闭错误报告，不声称已经送达。`Close` 禁止新的接受、唤醒等待空间的调用者（返回 `io.ErrClosedPipe`），所有并发关闭调用等待同一个 worker 完成正在输出及已接受的剩余批次；正常关闭后 `Write` 返回 `io.ErrClosedPipe`。关闭不关闭目标 writer。

若目标 `io.Writer.Write` 永久阻塞，满缓冲时调用方和 `Close` 也会等待；任意 `io.Writer` 无取消接口，因此无法同时保证无损交付和有界关闭时间。此 writer 不通过额外 goroutine 绕过目标阻塞，不无限积压内部日志，也不隐藏丢失；组合根必须检查关闭错误。

**除显式由 `Close` 管理的日志输出和调度队列外，后台协程都由根 `ctx` 派生**；优雅退出需同时完成各资源的关闭。

| 协程 | 退出条件 |
| --- | --- |
| 异步访问日志输出 worker | `asyncLogWriter.Close()` 等待刷新结束，或目标写入失败 |
| `col.Run(ctx)` | `ctx.Done()` |
| `StatsCollector.Run(ctx)` | `ctx.Done()` |
| `orch.RunJanitor(ctx, 1min)` | `ctx.Done()` |
| `orch.RunInvalidationSubscriber(ctx)` | `ctx.Done()`（内存 L2 时立即返回） |
| `orch.RunSemantic(ctx)` | `ctx.Done()`（L3 未启用时立即返回） |
| `Directory.RunSharedSync(ctx, 3s)` | `ctx.Done()`（未启用共享时立即返回，不起协程） |
| 亲和 `Prune` 定时器 | `ctx.Done()` |
| `Limiter.RunJanitor(stopJanitor, 1min)` | `close(stopJanitor)`；由一个派生协程在 `ctx.Done()` 时关闭它 |
| 队列放行调度循环（`routing.Queue.loop`） | **不派生自 ctx**：由 `Scheduler.Close()` 关闭，`cmd/gateway` 在 dynamic 分支上 `defer sched.Close()`。未启用 `routing.queue.enabled` 时 `NewQueue` **不起任何协程** |
| `srv.ListenAndServe()` | 服务关闭 |

`gatewayQueueConfig` 将 `routing.queue.release_affinity_scan` 传给调度器的队列配置。

**限流的退出方式与其他模块不同**：M10 的 `RunJanitor` 接收 `stop <-chan struct{}` 而不是 `context.Context`，因此这里做了一次桥接：

```go
stopJanitor := make(chan struct{})
go limiter.RunJanitor(stopJanitor, time.Minute)
go func() { <-ctx.Done(); close(stopJanitor) }()
```

**队列的退出方式与两者都不同**：它的生命周期绑在 `Scheduler` 上而不是根 `ctx` 上——调度器可能被嵌入式使用（测试、诊断工具），由它自己拥有和释放自己的后台资源是更清晰的归属。`Scheduler.Close()` 幂等，且会**唤醒全部等待者**（它们收到 `ErrQueueClosed` 后走各自的失败路径），否则残留的等待者会让"优雅退出后 goroutine 数归零"这条检查失效。

### 退出契约

| 情况 | 行为 |
| --- | --- |
| 启动阶段任何错误 | 打印 `启动失败: ...` 到 stderr，退出码 **1** |
| 收到 SIGINT / SIGTERM | 记 `gateway_stopping` → `srv.Shutdown(10s)` → 记 `gateway_stopped` → 退出码 0 |
| 优雅关闭超时 | 返回错误，退出码 1 |
| HTTP 服务异常退出 | 返回错误，退出码 1 |
| `http.ErrServerClosed` | **不算异常**，正常忽略 |

显式设置 `-semantic-shutdown-drain=8s` 时，原唯一 `RunSemantic` worker 在启动时使用保留父 context 值、独立取消的 context，作为上述根 context 退出规则的实验性例外；装配层保留其 done channel。默认 0 仍使用原根 context、原 `CancelFlights()` 与 HTTP 10s 关闭路径。

实验模式收到信号后先等待 HTTP 成功排空，再调用原 live fanout `CancelFlights()` 清理 orphan，然后调用 M8 的幂等 `RequestSemanticDrain()`，随后等待原 worker 的 done。drain 停止新后台入队与索引/生命周期维护单元准入，唤醒处于空闲退让等待的 profile 准入并跳过退让延迟，并在剩余总预算内排空已入队 backlog 后使原 worker 退出；已准入单元沿原有预算完成，不通过延长 8s 总预算、丢弃任务或清零计数来放行。HTTP 与 worker 等待共享一个总截止时间，最多 8s，不能各自获得新 8s/10s；受控运行应为进程控制器的退出 grace 留出余量。启动失败等提前返回也会取消独立 worker context。

只有 HTTP 已排空且 worker 已 join，才恰好发出一条 `semantic_shutdown_drained`：`http_drained` / `worker_joined` 为 true，`queued_tasks_at_request` / `active_work_at_request` 是请求 drain 时的计数；join 后重新取样的 `pending_semantic_tasks` 与 `active_work_after_join` 均必须为 0；另记 `drain_budget_ms`、实际 `elapsed_ms` 和 `forced_cancel:false`。`forced_cancel` 仅指维护 worker 被提前强制取消或 join 后仍有残余任务被判定失败；HTTP 排空后的 fanout 清理由 `fanout_cleanup_after_http` 记录，不声称从未调用 `CancelFlights()`。无语义 worker 时计数为 0，同样确认一次。超时、HTTP 关闭错误、join 状态不一致或 `pending_semantic_tasks != 0` 会强制取消原 worker context，记录 `semantic_shutdown_failed` 与错误，返回非零退出码；不得发成功确认。没有观察到的终态计数保留 null，不填 0。这不改变传输错误分类、来源验收、TTL、围栏、评分或性能统计分母。

### 结构性日志事件

| 事件名 | 级别 | 触发 |
| --- | --- | --- |
| `routing_strategy` | warn | 选择 `round_robin` 基线时（明示未启用动态调度） |
| `routing_strategy_mode` | info | **动态调度装配完成后记录生效的调度策略与过载门参数**（`strategy` / `overload_enabled` / `token_budget` / `decode_capacity` / `enter_ratio` / `exit_ratio` / `output_pools` / `affinity_override` / `queue` / `capacity` / `admission` / `fair_share` / `service_curve` / `prediction_guard`）。`prediction_guard` 由 M0 参数装配为 M7 `PredictionGuardConfig`；关闭时描述为 disabled，打开时打印 `shadow`/`enforce` 生效参数。 |
| `prefix_affinity_shared` | info | 共享亲和已启用 |
| `prefix_affinity_enabled` | info | 亲和已启用（含 TTL 与上限） |
| `metrics_enabled` | info | 指标已启用 |
| `rate_limit_enabled` | info | 限流已启用 |
| `cache_enabled` | info | 缓存已启用（含 L1/L2、L1 准入与 L3 启用/模式）。**`l3_admission` 字段记录 L3 准入参数的装配结果**（归一化之前；`0` 一律表示"配置里没写"，由 M8 的 `normalizeSemanticTuning` 兜底）：`stage1.enabled`（`unset` = 指针为 `nil`，与显式 `false` 分开打印）/ `stage1.local_budget` / `stage1.index_refresh` / `stage1.index_max_entries` / `stage1.posting_fanout` / `stage1.repeat_miss_ttl` / `stage1.repeat_miss_capacity` / `max_concurrent_queries` / `acquire_timeout` / `min_stage2_budget` / `fp_sample_capacity` / `breaker.failure_threshold` / `breaker.open`。只打印数值：endpoint / model / API Key 一概不进日志（铁律 8）。L3 未启用时该字段为 `off(l3_disabled)` |
| `gateway_started` | info | 服务即将监听 |
| `gateway_stopping` / `gateway_stopped` | info | 退出流程 |

这些事件名是运维检索的锚点（`deploy/` 的启动脚本与 `tests/` 的诊断脚本会等它们出现），**改名属于破坏性变更**。

## 禁止事项

1. **不得把 `handler.Handler()` 移到装配完成之前。** 见上文。
2. **不得在启动阶段用 `filepath.Abs` 或依赖当前工作目录。** 见路径解析契约。
3. **不得在启动失败时「继续跑」。** 任何装配错误都必须是退出码 1。
4. **不得新增不受 `ctx` 控制的后台协程。** 全部后台循环必须能随 `ctx` 退出。
5. **不得在 M12 里写业务判断。** 默认值从 M0 的 `xxxSettings()` 取，阈值从各模块的 `Default*()` 取。M12 只做搬运。
6. **不得改动结构性日志事件名。** 它们是运维与测试脚本的检索锚点。
7. **不得给 `round_robin` 分支补上动态调度才有的能力。** 它是消融实验的对照组，必须「笨」。
8. **不得跳过 `SetConfigPath`。** 否则 `/admin/reload` 会明确报不可用——这是有意行为，但忘了调用会让用户以为功能坏了。
9. **不得在 M12 里实现「配置热重载」的新机制。** 热加载走 `/admin/reload`（M11），M12 只负责把配置文件路径交给 M11。

越界时应怎么办：需要一个新的启动开关或新的可选组件 → 这是 M12 单模块改动（外加 M0 加配置字段、新组件自己的模块）。**但如果新组件需要访问其他模块的内部状态，那就是依赖方向被破坏了**，停下来按铁律 5 报告。

## 变更记录

- 2026-11-24：装配队列的容量释放前缀亲和扫描窗口。

- 2026-11-22：在错误率摘除日志中写入判定时的窗口和故障分类计数。

- 2026-11-22：装配重排文档槽、等价答案合并和画像 Embedding 合批配置。

- 2026-11-22：装配可选的 Prefill 成本及 Redis 七围栏空桶检查。

2026-11-22：将首包上限接入半开真实推理的恢复判据。

2026-11-16 v2：装配独立完整workflow容量，默认64，仅在完整模式生效。

2026-11-16：新增缺省关闭的 L3 完整判定契约，细节见本页「L3 完整判定」；保留取消、依赖故障与有界资源保护。

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


2026-11-12：原样映射复核 `Mode`，缺省 shadow 保持旧行为，显式 enforce 的放行与终态由 M8 负责；装配测试覆盖 enforce 和默认 shadow。

2026-11-12：新增默认关闭的 `reuse_shadow` 配置映射、超时单位转换及定向装配测试；不改变运行模式和缓存放行。

2026-11-11：装配默认 false 的 `cache.read_only`，支持冻结知识库查询与可写导入进程分离。

2026-11-11：装配可选 Qdrant HNSW 搜索宽度，缺省继续使用原生默认。

2026-11-11：原样装配 M0 L3 三依赖响应字节预算及 M9 前缀总数/共享发布并发上限；缺省由所属模块接管，不改变其他依赖身份与超时。

2026-11-05：将M0 `EffectiveDecodeGuard()`原样装配至M7；仅复制配置，不增加选点或训练逻辑。

2026-11-01：新增 `cache.l3.suppress_ambiguous_writeback` 布尔契约及 M12 原样映射，缺省 `false`；仅抑制本请求最终 enforce low_margin MISS 的新语义写回入队。

2026-10-29续：修复未配置复检预算时保留旧常数3的装配偏差；接通可选入口连接计时。

2026-10-29：登记默认队列复检预算装配偏差及独立Mock对照证据；未修改M12实现。

2026-10-14：映射 HTTP/2 单连接流上限，业务并发、HTTP/1、取消与流式响应超时契约不变。

- 2026-10-13：将 M0 `weighted_tpot_max_ratio` / `weighted_inflight_max` 原样装配至 M7 的加权首字软预算，启动参数描述包含两项值；缺省 0 关闭。
- 2026-10-12：将 M0 `routing.prediction_guard.weighted_cost_max_delta` 装配到 M7 `WeightedCostMaxDelta`，0 保留原成本 tie；启动生效参数描述包含该值。

2026-10-12：装配可选的Qdrant独立检索并发`vector_store.search_concurrency`；缺省0原样传递，不启用独立池，不改变其他参数。

2026-10-09：GC100 调整未通过长轮次验证，撤回并保留原 GOGC400 缺省及显式环境优先行为；不将单次内存下降当作吞吐改进证据。



| 日期 | 变更 |
| --- | --- |
| 2026-10-08 | 配置里的上游空闲池仍原样传入。两项都为 0 时，装配改为传入 8192 / 2048，避免 5000 RPS 下 HTTP/1.1 打满 64 条空闲连接后每个新请求重新拨号。显式配置不变。访问日志写入改为先进入内存再批量刷到标准输出，日志内容与级别不变。 |
| 2026-10-08 | 将 `upstream.max_idle_conns` / `max_idle_conns_per_host` 传给 M3 `NewHTTPAdapterWithPool`，响应头超时仍沿用既有解析。 |
| 2026-10-02 | **装配 `cache.l2` 新增的四个 Redis 连接参数键到 M8**（配套 M0 同日新增 `redis_pool_size` / `redis_min_idle_conns` / `redis_dial_timeout_ms` / `redis_read_timeout_ms`）。① **映射**：`cacheOpts.L2PoolSize = cfg.Cache.L2.RedisPoolSize`、`L2MinIdleConns = cfg.Cache.L2.RedisMinIdleConns`、`L2DialTimeout = time.Duration(cfg.Cache.L2.RedisDialTimeoutMS) * time.Millisecond`、`L2ReadTimeout = time.Duration(cfg.Cache.L2.RedisReadTimeoutMS) * time.Millisecond`。② **零值原样传递**：四键一律 **0 = 未配置**，**不在这里预填 64 / 2 / 2s / 500ms**，由 M8 的 `resolveRedisOptions` 兜底（「默认值只有一个真相来源」，铁律 6）——这样"没写新键的旧配置"装配结果与改动前一致。③ **范围**：只在既有 `cacheOpts` 构造处补四个字段；M8 侧的 `Options` 相应新增 `L2PoolSize` / `L2MinIdleConns` / `L2DialTimeout` / `L2ReadTimeout` 并转交 `NewRedisStore`（`store_redis.go` 的 `RedisStoreOptions` 同步新增同名字段，`ResolveRedisOptions` 之外的判定逻辑未动）。**未新增开关、未新增日志事件字段、未新增后台协程**，启动日志字段集合与退出契约不变；`round_robin` 分支与 `-check-config` 路径不受影响。④ `lock_ttl_seconds` / `ttl_seconds` 两个既有键的 `> 0` 覆盖写法未动。⑤ 契约位置：M0 侧见 `docs/interfaces/config.md` 的 `cache.l2` 小节，M8 侧见 `docs/interfaces/cache.md`。 |
| 2026-10-02 | 装配 `routing.service_curve.ttft_queue_mode` 到 M7 的 `ServiceCurveConfig.TTFTQueueMode`；缺省 legacy 保持原路由行为。 |
| 2026-09-30 | 网关 shutdown 时取消进行中的 live singleflight producer；complete-replay 默认路径保持现有行为。 |
| 2026-09-27 | **缺陷 C-1 修复（本行）：`cache.l3.min_stage2_budget_ms` 的显式 0 不再被静默吞掉。** ① **问题**：该键的 0 是**合法运行取值**（关闭预算门——M8 特意用 `< 0` 而不是 `<= 0` 收敛它，`admitStage2` 也正用 `> 0` 判断），但 M12 原来的写法是"先写默认值、再按 `> 0` 覆盖" ⇒ `0` 与"不写"装配出**同一个值**（20ms）⇒ **"关掉预算门"无法从 YAML 表达**。② **处置**：M0 的字段改为 `*int`（三态），`l3Stage1AndTuning` 据此赋值并**去掉 `> 0` 守卫**——`nil` ⇒ 写 `cache.DefaultSemanticTuning().MinStage2Budget`（不硬编码 20ms）；`&0` ⇒ 写 0（门关着）；`&n>0` ⇒ 写 n。"先写默认值再按需覆盖"这一步必须保留：M8 的归一化用 `< 0` 判据，不会替 0 兜底。③ **范围**：只改这一个键；其余 12 个准入键的 0 语义是"未配置"，不动。④ **实测**（`cache_enabled.l3_admission`）：不写 ⇒ `min_stage2_budget=20ms`；显式写 `0` ⇒ `min_stage2_budget=0s`——两者现在可区分。⑤ **测试**：`TestMinStage2BudgetDistinguishesAbsentFromExplicitZero`（**回归判据本体**）、`TestOnlyMinStage2BudgetUsesPointerPresence`（范围约束）。⑥ **与同日上一行的关系**：那一行记录的"未配置时 `0s → 20ms`"仍然成立（修的是"文档写 20ms 而生效一直是 0s"）；本次修的是**另一个方向**——"显式写 0 也从 20ms 变成 0s"，即把一个此前**关不掉**的合法运行点接通。 |
| 2026-09-27 | **接线两处此前从未被装配的配置段（都不新增 M12 能力，只把运营值送进已存在的运行时字段）。** ① **L3 的 13 个准入键**（`cache.l3.stage1.*` 7 个 + `max_concurrent_queries` / `acquire_timeout_ms` / `min_stage2_budget_ms` / `fp_sample_capacity` + `cache.l3.breaker.*` 2 个）：新增内部函数 `l3Stage1AndTuning(cfg.Cache.L3) (cache.Stage1Options, cache.SemanticTuningOptions)`，并在 `cacheOpts.Semantic` 字面量里补上 `Stage1` / `Tuning` 两个字段。**逐字段用"配置里写了没有"覆盖，不从 M8 的 `Default*()` 出发**：未配置的键必须**保持零值**，由 M8 的 `normalizeSemanticTuning` 兜底——特别是 `stage1.index_max_entries` 的兜底是**上下文相关**的（`0 → opts.MaxEntries`），预填 10000 会把既有部署的本地索引容量从 `max_entries` 悄悄改成 10000。两个例外：`stage1.repeat_miss_ttl_ms` 的 **0 是合法运营取值**（关闭负缓存）故无条件写入；`min_stage2_budget_ms` 在未配置时**必须显式写入 M8 的默认值**（取自 `DefaultSemanticTuning()`，不硬编码）——M8 的判据是 `MinStage2Budget < 0`，**放过 0**，而预算门自己的判据是 `> 0`，两者叠加会让"剩余 deadline 够不够"这道门**永远关着**（生效 0s，而 `config.example.yaml` 写的默认是 20ms）。**这是本项唯一的行为变化：未配置该键的部署，生效值由 `0s` 变为 `20ms`，即预算门从"从未检查过"变为"按文档的默认门槛检查"**。② **调度策略 `service_curve`**：`sc.Strategy` 由 `cfg.RoutingStrategy()` 得来，M0 的 `Validate` 此前拒绝该取值，因此 M7 的服务曲线子系统在生产里**测量但不决策**（`weighted_cost` 下流式收尾照常上报观测、`?explain=` 的 `service_curve.cells` 是真实数据，而 `serviceCurveChoose` / 双预算推导完全不可达）。新增内部函数 `applyServiceCurveConfig(sc *routing.Config, c config.RoutingServiceCurveConf)`，**只覆盖配置里写了的项**，让 M7 的 `NewScheduler` → `normalizeServiceCurveConfig` 继续做默认值收敛（默认值只有一个真相来源，铁律 6）。三个键（`window_ttl_ms` / `knee_slope_default` / `tie_epsilon`）用**指针**表达三态：M7 对这三个字段用 `< 0` 判据（即它自己声明 0 合法），用普通数值 + `> 0` 守卫会让"显式 0"永远到不了运行时。③ **可观测性**：`cache_enabled` 新增 `l3_admission` 字段（装配结果，`0` = 未配置），`routing_strategy_mode` 新增 `service_curve` 字段（`ServiceCurveDescription(sc.Strategy)`，未选该策略时 `off(strategy=...)`）。这两个字段是**被逼出来的**：那 13 个键曾经处于"M0 解析 + `Validate` 校验 + example 文档齐全却从不生效"的状态，而没有任何一处能让"配了没生效"暴露出来；没有生效值可见性，任何"按配置调优"的压测结论都不可信。**事件名与既有字段名一字未改**；**未新增任何后台协程**，因此 goroutine 生命周期契约与退出契约不变；`round_robin` 分支不受影响。④ 新增装配单测 `cmd/gateway/wiring_test.go`：13 键"配了就到达"与"没配就保持零值 / 指针为 nil"两端、`repeat_miss_ttl_ms` 的合法 0、`min_stage2_budget_ms` 未配置时等于文档默认 20ms（**冻结字面量**，不引用实现常量）、M8 默认值与示例配置声明的字面量一致、`RoutingStrategyServiceCurve` 与 M7 `StrategyServiceCurve` 逐字相同、`RoutingServiceCurveTierNames` 与 M7 `OutputClass.String()` 一致、`applyServiceCurveConfig` 的三态与逐字段到达。 |
| 2026-09-26 | **装配「容量感知评分」（第 7 项）／「真正的网关准入」（第 8 项）／「按后端 × 输出档位公平调度」（第 9 项）**（组合根半边）：`buildDynamicRouting` 新增三段装配。① `sc.Capacity` 从 `routing.DefaultCapacityConfig()` 出发**逐字段**用 `routing.capacity.*` 覆盖（只有 `> 0` 才覆盖），**但 `kv_pressure_threshold` 与 `tie_epsilon` 无条件原样传递**——它们的 0 是有意义的取值（"不启用 KV 硬过滤"、"沿用 `routing.tie_epsilon`"），用 `> 0` 的条件覆盖会把"显式关闭"悄悄变成"用默认值"。本段**没有 `Enabled`**：开关是 `sc.Strategy` 是否为 `capacity_aware`，因此 OFF 面一次都不会读到这里。② `sc.Admission` 从 `routing.DefaultAdmissionConfig()` 出发：`Enabled` 无条件取配置布尔值；`Default` 三项预算与每一条 `Overrides` **逐字段**映射（与 M7 的 `BudgetFor` 同一套修正动作，两处必须同口径，否则"配置里看到的"与"生效的"不是同一份）；`fallback` 只在非空时覆盖。③ `sc.FairShare` 从 `routing.DefaultFairShareConfig()` 出发：`Enabled` 无条件取配置布尔值；`quantum` 只在 `> 0` 时覆盖；`instance_weights` 非空时整表映射。④ 启动日志事件 `routing_strategy_mode` 新增三个字段：`capacity`（`CapacityConfig.CapacityDescription(sc.Strategy)`，策略不是 `capacity_aware` 时打印 `off(strategy=...)`，这同时证明"这一轮没有读这段配置"）、`admission`（`AdmissionDescription()`）、`fair_share`（`FairShareDescription()`）；字段总表为 `strategy` / `overload_enabled` / `token_budget` / `decode_capacity` / `enter_ratio` / `exit_ratio` / `output_pools` / `affinity_override` / `queue` / `capacity` / `admission` / `fair_share`。**事件名与既有字段名一字未改**（事件名是运维与测试脚本的检索锚点），新增只发生在字段集合上。**装配语义未变**：仍遵守"配置没写就保留模块默认值"；`round_robin` 分支不受影响（它本来就不构造调度器）。**未新增任何后台协程**，因此 goroutine 生命周期契约与退出契约不变。 |
| 2026-09-25 | **装配「动态覆盖前缀亲和」（第 5 项）与「网关排队与背压」（第 6 项）**（组合根半边）：`routing.Config` 增加 `AffinityOverride` 与 `Queue`，均从 M7 的 `Default*()` 出发**逐字段**用 `routing.affinity_override.*` / `routing.queue.*` 覆盖（`enabled` 直接取布尔值；阈值与容量只在 `> 0` 时覆盖；`break_on_overload` 用指针表达"未写"——缺省为 **true**，因为第 5 项方案明确要求"若实例过载则直接打破亲和"，用普通 `bool` 会让"没写"静默变成"关闭那一条"）。`routing_strategy_mode` 日志新增 `affinity_override` 与 `queue` 两个字段（各自的 `*Description()`）。**新增退出契约**：dynamic 分支上 `defer sched.Close()` —— 第 6 项的队列放行循环是调度器拥有的唯一后台协程，未启用队列时是空操作，但必须调用，否则"优雅退出后 goroutine 数归零"这条检查会因一个没关的循环而失效。**装配语义未变**：仍遵守"配置没写就保留模块默认值"；`round_robin` 分支不受影响。 |
| 2026-09-25 | **装配「长短请求分池」**（组合根半边）：`routing.Config` 增加 `OutputPools`，从 `routing.DefaultOutputPoolConfig()` 出发**逐字段**用 `routing.output_pools.*` 覆盖（`enabled` 直接取布尔值；三个阈值与超长档配额只在 `> 0` 时覆盖；四档权重只在配置给了该档时覆盖——**未配置的档位保留 M7 的建议权重**，理由是分池一旦打开"这一档用什么权重"必须有一个明确答案，nil 会让该档悄悄退回基础权重、等于只开了一个没有作用的开关）。新增内部辅助 `toRoutingWeights(config.RoutingWeights) routing.Weights`，把 M0 与 M7 两个权重结构的对应关系集中在一处。`routing_strategy_mode` 日志新增 `output_pools` 字段（`PoolDescription()`）。**装配语义未变**：仍遵守"配置没写就保留模块默认值"。 |
| 2026-09-25 | **装配「剩余 Token 工作量 / 预计完成时间 / 三级过载门」**（调度对象升级的组合根半边）：`registry.Options` 增加 `InstantTPOTAlpha` / `TPOTWindow`（来自 `routing.progress.instant_alpha` / `tpot_window`）；`routing.Config` 增加 `Strategy`（来自 `cfg.RoutingStrategy()`）、`DecodeCapacity` / `DefaultOutputTokens` / `MaxTokensScanBytes`（来自 `routing.estimate.*`，只在 `> 0` 时覆盖）与 `Overload`（从 `routing.DefaultOverloadConfig()` 出发**逐字段**用 `routing.overload.*` 覆盖，`enabled` 直接取布尔值）；**新增结构性日志事件 `routing_strategy_mode`**（info），记录生效的策略与过载门参数。**装配语义未变**：仍遵守"配置没写就保留模块默认值"这条既有规则。**`round_robin` 分支不受影响**（它本来就不构造注册中心与调度器）。 |
| 2026-09-25 | 装配 decode 负载感知（TPOT 感知路由）：`registry.Options` 增加 `LongOutputTokens`（来自 `collector.long_output_tokens`）；`routing.Weights` 增加 `TPOT` / `DecodeQueue` / `DecodeTokens` / `LongRequest` 四项（来自 `routing.weights`）；新增三项归一化上界的 `> 0` 才覆盖逻辑。**装配语义未变**：仍遵守「配置未写就保留模块默认值」与「权重全 0 回落 `DefaultWeights()`」两条既有规则。 |
| 2026-09-23 | L3 生产装配在 HTTP 服务构造前调用 M8 `ProbeSemantic`，以固定无业务数据探针校验 Embedding、Qdrant collection 和重排 API；检查失败退出码 1，绝不监听后再依赖 failure-open 掩盖部署故障。 |
| 2026-09-23 | L3 生产配置默认启用 `enforce`：M12 仅在 M0 已完整校验的依赖配置下装配；缺失依赖使启动失败，不允许将 failure-open 误作部署成功。`config.dev.yaml` 的离线关闭仅限本机无语义基础设施的开发用途。 |
| 2026-09-23 | 将 M0 的 `cache.l3` 映射为 M8 `SemanticOptions`，并用根 `ctx` 启动 profile worker；启动日志记录是否启用及 shadow/enforce 模式。 |
| 2026-09-23 | 缓存装配后激活所有配置模型的 `cache_revision`，并启动 M8 跨副本 L1 失效订阅协程；全部仍由根 `ctx` 管理。 |
| 2026-09-22 | 修复 D9：`CumulativeShareMargin` 的缺省语义明确为沿用 M7 默认值 0（关闭）。 |
| 2026-09-22 | 装配 `cache.l1.admission` 到 M8 的 `L1AdmissionOptions`，并将其有效开关与最小频率写入既有 `cache_enabled` 结构化日志。 |
| 2026-09-22 | `-config` 改为仓库相对路径优先：未设置 `MAAS_GATEWAY_PROJECT_ROOT` 时，可从可执行文件所在目录或其父目录识别项目根；运行时再正规化为绝对路径，并拒绝相对路径越界。 |
| 2026-09-20 | 首次编写。冻结契约：5 个命令行参数；`resolveAbsolutePath` 的四条规则（不用 `filepath.Abs`、相对路径必须给定绝对根、空值回落、结果必须绝对且可访问）；17 步启动顺序中「HTTP 服务必须最后构造」是硬约束；「未装配即降级」的装配方式；亲和共享只在 `cache.l2.driver == redis` 时启用；权重全 0 时回落 `DefaultWeights()`；`LogDecisions` 的 nil 视为开启；所有后台协程由根 ctx 派生、限流用 `stop` channel 桥接；退出码语义（启动失败 1、优雅退出 0）；9 个结构性日志事件名为运维检索锚点。 |

2026-10-09 装配补充：未设置 GOGC 时保留既有400默认；显式环境值交由 Go runtime。退出检查异步日志 Close 错误并写入 stderr，不静默忽略目标写入失败。

2026-10-13：M0 `server.unencrypted_http2` 原样装配至HTTP Server.Protocols（保留HTTP/1）；`upstream.unencrypted_http2` 传入M3新构造，默认false保持旧协议。不绕过M11鉴权/策略/M7租约，也不改变M8参数。

2026-10-30：装配 M11 的 Accept 返回前观测层。`metrics.accept_timing.enabled` 打开时由 M12 显式 `net.Listen` 并把监听器交给 M11 包装，改走 `srv.Serve`（`ListenAndServe` 内部自 listen，外部拿不到 Accept 之前的窗口）；同时装配 `NewIngressTimingHooks()`（条件为 `latency_phases.enabled || accept_timing.enabled`）并以根 ctx 启动内核 accept 队列采样。启动日志 `gateway_started` 新增 `accept_timing` 字段。未打开时仍走 `ListenAndServe`，默认路径逐位不变；本项只做观测装配，不改排队、调度、转发与超时。

2026-10-30 复核：删除「TCP keepalive 显式复刻 `ListenAndServe` 内部的 3 分钟周期」的说法——Go 1.27 的 `net/http` 已无 `tcpKeepAliveListener`，`ListenAndServe` 内部只有 `net.Listen` + `Serve`；包装层原先的显式设置把 keepalive idle 从默认 15 s 改成 180 s，属于观测开关改变传输行为，现已移除（M11 侧改动，见 api.md）。同时明确：观测开启存在计时与同步开销，不是零扰动。

显式 semantic drain 在请求首快照后产生一次 `semantic_shutdown_drain_requested`，含 `drain_budget_ms`、`queued_tasks_at_request`、`active_work_at_request`、`profile_failures_at_request`。最终成功日志要求 profile 失败差值为 0；错误、超时或未清完输出失败事件和非零退出，不发成功事件。总预算继续最多 8 秒，默认关闭路径保持。
