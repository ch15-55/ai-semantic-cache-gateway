# 接口文档 · M0 配置契约

## 部署预设

根键 `profile` 支持 `minimal`、`balanced`、`ppu32k`、`ppu32k_compat`、`ppu32k_cpu_fallback`。配置按内置默认、预设、用户字段依次叠加，然后校验完整配置。未指定预设时保留原有加载行为。显式 `false`、`0`、列表替换和可空配置段的 `null` 参与覆盖，组合仍须满足各项校验。

| 预设 | 用途 |
| --- | --- |
| `minimal` | 单上游启动和精确缓存 |
| `balanced` | 加权路由、前缀亲和、Soft-PD 与工作守恒队列 SLO |
| `ppu32k` | PPU 32K 四副本的缓存、路由与严格后端预检参数 |
| `ppu32k_compat` | PPU 参数与隐藏后端监控时的兼容预检 |
| `ppu32k_cpu_fallback` | L1、L2 与前缀亲和兜底。L3 默认关闭，单槽试运行可用显式覆盖启用 |

[PPU 32K 精简模板](../../config/config.ppu32k.preset.yaml)提供上游与密钥的环境变量入口。显式替换 `models` 即可指定不同数量的上游。CPU 模板给出的预算对应单条短问题的桌面测量，启用前按部署硬件验证预算和误复用。

### L3 语言模式

`cache.l3.embedding.language_mode` 接受 `monolingual`（缺省）或 `multilingual`。多语言模式默认关闭概念桥接，并降低跨脚本候选的稀疏融合权重。`cache.l3.bilingual_bridge` 可显式开启或关闭。启用时，`cache.l3.bilingual_lexicon_file` 可加载相对网关配置文件的扩展词表，格式见[内置词表](../../internal/cache/bilingual/default.yaml)。词表只影响候选检索，复用仍由向量门槛、槽位与等价判定授权。Redis Stack 混合索引使用带词表指纹的新命名空间，需重新预热。

切换原生多语言模型时，同时指定新向量集合，避免同维度异模型的向量混用。以下段落可覆盖任一启用 L3 的预设。

```yaml
cache:
  l3:
    embedding:
      language_mode: multilingual
      model: BAAI/bge-m3
      endpoint: ${ROUTECACHE_MULTI_EMBEDDING_URL:?set ROUTECACHE_MULTI_EMBEDDING_URL}
    vector_store:
      collection: routecache-ppu32k-bge-m3
```

## v3.0 启动配置

[最小启动模板](../../config/config.minimal.yaml)提供模型、上游 URL、缓存开关和监听端口。模板声明环回匿名访问，部署时由可信入口负责外部认证。L3、额外模型和运营参数按需配置。

- `cache.l3.guard_mode` 默认 `full`。`generic_only` 与 `model_only` 需启用等价判等，`model_only` 用于消融。
- `cache.l3.domain_policy_file` 在 `full` 下可替换[默认包](../../config/semantic-guard-default.yaml)。相对路径按主 YAML 所在目录解析。无效路径、未知 YAML 字段与无效规则让配置检查失败。
- 已启用 SLO 调度时，`routing.queue.slo.work_conserving` 默认开启。`min_prefill_ms` 为已标定不可压缩下限，默认 0。`gold_burst_window_ms` 默认 40，0 关闭近期突发触发，等待者仍可触发。明确关闭工作守恒选用原派发截止和余量策略。

## 受控热更新与流式脱敏

热更新允许修改 `models`、`routing.weights`、`routing.max_concurrency_per_instance`、`routing.soft_pd`、`routing.cascade`、`routing.queue.slo`、`security.pii_redaction`，以及 `cache.policy` 的 `deny_tools`、`read_only_tools` 和 `auto_detect_readonly_annotations`。其他设置通过启动配置生效。动态调度将端点权重用于近似等成本节点的抽签。单实例并发上限计算现有租约和在途工作。

```yaml
security:
  pii_redaction:
    enabled: false
    mode: mask
    lookback_runes: 32
    custom_patterns: []
```

- `mask` 局部遮盖手机号、身份证、银行卡、邮箱和常见密钥。`block` 用带规则名的占位符替换命中片段。窗口可设为 1 至 256 个 Unicode 字符，零使用默认值。仍有敏感匹配可能的超长片段会保守遮盖，后续只保留识别状态。可能构成邮箱的 ASCII 后缀可跨帧等待，已确定安全的文本随当前帧交付。
- `custom_patterns` 最多 16 条，每条包含唯一 `name`、RE2 `pattern` 和可选的字面量 `replacement`。规则必须消耗至少一个字符。相同起点优先选择较长匹配。无法在窗口内判定的超长片段使用通用占位符。生成输出规则覆盖正文、思考、拒答文本和工具参数字符串。

## v3-4 可选配置

```yaml
server:
  protocols:
    openai_responses: false
    anthropic_messages: false
metrics:
  reasoning_ttft_enabled: false
cache:
  reasoning_strip_on_replay: false
  tool_result:
    enabled: false
    ttl_seconds: 300
    max_entries: 4096
  policy:
    deny_tools: true
    auto_detect_readonly_annotations: false
```

协议和工具结果入口在进程启动时注册。`cache.tool_result.enabled` 依赖 `cache.enabled`。TTL 和容量省略或设 0 时使用示例默认值。工具结果缓存沿用 L2 Redis 连接配置，L2 采用内存时工具结果使用独立的进程内 LRU。存储标签需要 `cache.tags.enabled`。`cache.read_only` 允许查找和标签作废，写入返回 403。

`metrics.reasoning_ttft_enabled` 开关控制首字观测。启用任一新协议、双轨观测或回放裁剪后，精确缓存的严格完成校验支持格式正确的 `reasoning_content`。严格校验默认开启的既有部署仍按原有纯正文规则接收响应，直到启用上述一项。`cache.reasoning_strip_on_replay` 开启时始终裁剪已缓存的思考轨，关闭时可以由单次请求头选择裁剪。

### 工程化配置

`config/config.blueprint.yaml` 集中启用新增能力。旧 YAML 省略新增键时沿用其原有配置行为。

| 字段 | 有效值 |
|---|---|
| `gateway` | `mode` 取 `baseline`、`router_only` 或 `full`。配置 `mode_reload_ms` 后周期校验 YAML 并原子应用模式。正值 `max_concurrency` 限制同时处理的请求数，满额返回 HTTP 429，并附带 `Retry-After: 1`。 |
| `cache.epoch` | 非零值隔离 Redis 精确数据、锁、失效通知及 L3 知识域。切换 epoch 需要同一集群统一更新配置。 |
| `cache.strict_completion`、`cache.writeback` | 前者启用独立响应完整性校验。后者设置队列项数、字节数和工作线程数，三个值需一同提供。 |
| `cache.singleflight.shards` | 0 或 1 使用单分片。可显式设置最大为 256 的二次幂。 |
| `cache.l1`、`cache.l2` | L1 设定二次幂分片数后启用 W-TinyLFU，须同时设置字节和单条限制，可启用 Zstd。Redis 可启用 `sliding_ttl` 和 `compression: zstd`。Redis 压缩要求非零 epoch。 |
| `cache.l3` | 可分别配置单轮、时效、温度、相似度、字符长度比和在线预算。Redis Stack 使用 `vector_store.driver: redis_stack`，要求非零 epoch、独立集合名及服务端 `ON_TIMEOUT FAIL`。启动探活及后台建库的嵌入预算均独立于在线查询。Redis Stack 的 `fast_accept_cosine` 省略或置 0 时禁用。启用阈值至少 0.95 且不低于 `min_cosine`，同时要求严格响应、单轮、时效过滤、最高温度 0.30 和显式长度比配置。直出的长度比取配置与 `[0.80, 1.25]` 的交集，重排使用配置长度比。灰区仍检查 `min_cosine` 和 `score.threshold`。 |
| `prefix`、`routing` | 正值 `block_runes` 启用链式块。可结合 `adaptive_ttl` 与 KV 水位。启用软或硬水位时必须配置正数 `kv_capacity_tokens`，Blueprint 使用每节点 131072 tokens，真机按 vLLM 每副本的总 KV token 容量填写。`kv_cluster_limit` 启用模型级 KV 平均压力准入。队列同时指定两个输入边界与三个正权重。 |
| `breaker.outlier`、`retry` | 可启用有界滑窗、真实推理探测恢复和最长冷却。`min_slow_ttft_ms` 取 1–60000，省略或置 0 时取 800 ms。`slow_confirm_ticks` 接受 2 或 3，省略或置 0 时取 2。启用 Outlier 且省略 `success_threshold` 时取 3，其他配置沿用默认值 2。首包超时最大 60 秒，5xx 重试须显式启用并继续受单次与全局预算约束。 |

Blueprint 的 `query_budget_ms` 和 `sync_budget_ms` 分别为 340 和 350。Embedding、Redis Stack `vector_store.timeout_ms`、Reranker 分别为 160、75、185 ms，阶段仍受总查询期限约束。Redis FT.SEARCH 单阶段超时省略时取查询预算的三分之一，显式配置须小于查询预算。向量候选余弦下限 0.85，快速接受余弦下限 0.95，重排阈值 0.92，不同答案分差下限 0.08。

### Agent 对话与 SLO 队列

- `prefix.observe_assistant_turn` 缺省为 `false`。启用块亲和后，单候选非空文本以 `stop` 完成时把 Assistant 块写入已服务实例的软目录。SSE 还要求收到 `[DONE]`。KV 事件已确认的状态优先。
- `cache.l3.single_turn_only: false` 时，最后一条消息须为非空文本 User。前序消息按完整规范字节和顺序进入严格围栏。检索查询取末轮 User 文本。工具、空内容及末轮 User 后还有消息的请求跳过 L3。多轮历史围栏升级后，旧语义记录随各自 TTL 到期。
- `cache.policy.read_only_tools` 缺省为空。与 `deny_tools: true` 一起配置时，只允许列出的只读函数进入 L1/L2。检查 `tools`、`tool_choice`、历史调用及 Tool 结果的调用 ID。调用名按去首尾空白后的精确拼写匹配。L1/L2 的键包含规范工具定义及工具选择。L3 跳过工具请求。
- `routing.queue.slo.enabled` 缺省为 `false`。SLO 排队还需要 `routing.queue.enabled`。`default_tier` 缺省为 `silver`，`shed_expired` 缺省为 `true`，`aging_boost_ms` 缺省为 1000，设 0 关闭老化。启用 `observe_only` 可保留原有队列仲裁并统计 SLO，缺省为 `false`。

| `routing.queue.slo.tiers` | `ttft_ms` | `tpot_ms` | `priority` |
| --- | ---: | ---: | ---: |
| `gold` | 1500 | 40 | 3 |
| `silver` | 3000 | 60 | 2 |
| `best-effort` | 8000 | 120 | 1 |

请求可用 `X-RouteCache-Tier` 选择档位，未知档位回落至默认档。两个目标可用 `X-RouteCache-SLO-TTFT-MS` 和 `X-RouteCache-SLO-TPOT-MS` 覆盖，接受 1–120000 ms 的整数。TTFT 从网关入口起算。队列在硬可行请求间先看优先级，同级优先派发仍在估计窗口内的请求。窗口内按最早派发截止排序，软超期时优先选择硬预算余量较大的请求。低档位超过老化阈值且仍可达时获得提升。队列判定硬不可达返回 HTTP 503 和 `queue_slo_shed`。

`routing.queue.slo.deduct_estimated_prefill` 默认 `false`。启用时按预计首段服务时长计算软派发窗口。`prefill_reserve_ms` 取 0–120000，默认 0，有样本时作为下限，冷启动时作为估计。快丢由 `shed_expired` 控制。观测模式可以记录估计值。

## 职责与边界

负责把 YAML 配置文件加载成强类型结构，做严格校验与环境变量展开，并把「配置项 → 运行参数」的默认值语义收敛在这里。**M0 只描述数据，不实现任何运行时行为**——它不知道自己被谁用、用来做什么。

这是全仓最上游模块：M0 的字段是其他所有模块的输入。改动 M0 的字段会影响全部模块，因此 M0 的变更必须最谨慎。

| 路径 | 允许读写 |
| --- | --- |
| `internal/config/config.go` | ✅ 本模块 |
| `internal/config/semantic_reuse_shadow.go` | ✅ 本模块：复核配置生效值与校验 |
| `internal/config/*_test.go` | ✅ 本模块 |
| `config/*.yaml` | ✅ 本模块（配置样例与各场景配置） |
| `.env.example` | ✅ 本模块 |
| `internal/registry/` | ❌ 消费方，只通过 `config.Config` 读取 |
| `internal/routing/` | ❌ 消费方 |
| `internal/api/` | ❌ 消费方 |
| `cmd/gateway/` | ❌ 消费方（装配时读配置） |
| `deploy/` | ❌ 容器内挂载配置，但不改 schema |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 物理 PD 分离

模型端点可配置 `role: prefill`、`role: decode` 或 `role: both`。空值与 `both` 等效。至少配置一个专用角色的模型参与分离。该功能通过动态调度运行，`gateway.mode` 可用 `router_only` 或 `full`。

| `routing.disaggregated_pd` | 默认值 | 含义 |
| --- | --- | --- |
| `enabled` | `false` | 开启两阶段编排 |
| `min_prompt_tokens` | 1024 | 估算输入达到阈值时分离。0 让参与模型的全部请求进入两阶段 |
| `prefill_timeout_ms` | 30000 | Stage 1 超时，覆盖排队与非流式请求。0 使用默认值 |
| `kv_transfer_field` | `kv_transfer_params` | 上游响应和 Decode 请求使用的顶层 JSON 字段 |
| `fallback_to_unified` | `true` | 无可用 Prefill 或 Stage 1 失败时尝试由健康的 Decode 或 Both 端点完成整次推理 |

关闭回退时，参与模型必须各有至少一个显式 Prefill 与 Decode 端点。启动和模型拓扑更新都校验角色，运行时选点应用探活和熔断状态。提供回退的 Decode 端点须支持接收普通请求及本地 Prefill。

### v3-2 多网关和 L3 侧车

| YAML 键 | 默认值 | 生效条件和约束 |
| --- | --- | --- |
| `routing.distributed_admission.enabled` | `false` | 动态调度使用共享的后端并发上限。同一组网关须使用一致的模型名、实例 ID、键前缀与 `routing.max_concurrency_per_instance`。 |
| `redis_addr`、`redis_password`、`redis_db` | 空、空、`0` | 属于 `routing.distributed_admission`。省略地址且 L2 使用 Redis 时复用 L2 地址和未显式配置的认证、库号。 |
| `key_prefix`、`gateway_id` | `rc:da:`、进程启动时生成 | 属于 `routing.distributed_admission`。使用不同键前缀可隔离共享 Redis 上的部署。 |
| `lease_ttl_ms`、`heartbeat_interval_ms`、`timeout_ms` | `30000`、`10000`、`50` | 属于 `routing.distributed_admission`。续期周期须小于 TTL 的一半，超时约束每次 Redis 操作。 |
| `routing.distributed_admission.fail_open` | `true` | Redis 异常时使用本地准入。设为 `false` 时 Redis 异常拒绝派发。Redis 返回全局名额已满时两种配置均转试其他候选。 |
| `cache.singleflight.distributed.enabled` | `false` | 开启后要求可写且启用的 Redis L2。旧 Redis L2 配置继续使用原有选主与轮询。 |
| `lock_ttl_ms`、`wait_timeout_ms`、`use_pubsub`、`poll_fallback_ms` | `30000`、`15000`、`true`、`50` | 属于 `cache.singleflight.distributed`。锁 TTL 至少 3 毫秒。等待超时、Redis 故障退到本地合并。 |
| `cache.l3.embedding.endpoints`、`cache.l3.reranker.endpoints` | 空列表 | 各角色的非空列表优先使用池，列表内地址须不同，且部署同一模型和接口。空列表时使用原 `endpoint`。 |
| `cache.l3.embedding.strategy`、`cache.l3.reranker.strategy` | `least_inflight` | 池可选 `least_inflight` 或 `round_robin`。各端点复用本角色的请求时间预算，以及 `cache.l3.breaker.failure_threshold` 与 `open_ms`。 |

### 软 PD 调度

`routing.soft_pd` 用于动态 `weighted_cost` 路由。

| 配置项 | 默认值 | 取值 |
| --- | ---: | --- |
| `enabled` | `false` | 布尔值 |
| `long_prompt_tokens` | 4096 | 触发长输入调度的未命中 Token 数，正整数 |
| `prefill_heavy_tokens` | 4096 | 在途 Prefill Token 水位，正整数 |
| `decode_heavy_active` | 2 | 活跃 Decode 并发水位，正整数 |
| `isolate_penalty` | 1 | 加权成本的附加惩罚上限，有限正数 |
| `prefix_hit_exempt_ratio` | 0.75 | 长输入的前缀覆盖豁免阈值，`(0,1]` |

`routing.affinity_queue_soft_ratio`、`routing.affinity_queue_spill.max_inflight_ratio`、`routing.affinity_queue_spill.max_waiting_ratio` 缺省为 0。启用值须在 (0,1]，须配置正的单实例并发上限，且同一阈值的绝对量与比例互斥。按标称上限换算后，温节点在途上限须高于软线，等待上限须小于温节点在途上限。

`routing.affinity_queue_soft_limit` 仅适用于 `weighted_cost`。默认 0。正值需小于或等于显式配置的单实例并发上限，建议取压测测得的后端排队起点。

`routing.affinity_queue_spill` 默认关闭。开启需配置正值软线及启用前缀块亲和。 `min_reused_tokens` 为估算可复用输入 token 数的下限。 `max_inflight` 为选点前严格上界，须高于软线且位于硬上限以内。 `max_waiting` 为允许的后端排队数上限，包含边界，可为零。

Blueprint 设置 `retry.first_chunk_timeout_ms: 15000`、`routing.queue.max_wait_ms: 10000`、`cache.l3.reranker.min_rpc_budget_ms: 80`。最小 RPC 预算默认为 0，正值须小于 `query_budget_ms` 且不大于服务 `timeout_ms`。显式较短的首块截止按配置生效。

Blueprint 设置 `cache.l3.reranker.max_concurrent_documents: 8`。0 使用旧准入，正数须介于 `rerank_candidates` 与 32767 之间，并匹配重排服务的实际槽位数。槽位等待受 query budget 约束，HTTP 使用单独的 `timeout_ms`，Blueprint 为 185 ms。`deduplicate_equivalent_answers` 缺省 false，Blueprint 显式启用，候选合并遵循 M8 的答案等价、目标及 margin 契约。

`cache.l3.profile_embedding_batch_size` 接受 0–4。0 和 1 使用单条画像 RPC。2–4 需要 Redis Stack 的 `stage1.fence_only` 和支持数组输入的后台 Embedding 端点。Blueprint 设 4，L3 `max_entries` 设 12,000。侧车前台优先，后台请求须在画像 Embedding 预算内完成。

Blueprint 设置 `routing.log_decisions: false`，排查时可启用完整候选证据。

### L3 完整判定（2026-11-16）

v2 冻结：`cache.l3.complete_lookup_max_workflows` 为非负整数，0/缺省由 M8 采用默认64，正值为完整模式全部已接纳调用（包括同key共享等待者）的独立有限上限；不扩充 `max_concurrent_queries` 或向量槽，也不复用后台画像队列。入口满保留未完成 overload，票据内模型等待不因2ms准入预算退出。仅完整模式把共享模型服务故障计时放在实际RPC开始后，父取消、最后等待者、Reset及关闭仍可退出等待。旧模式行为不变。

2026-11-16 完整判定候选：新增 `cache.l3.complete_lookup`（`SemanticCacheConfig.CompleteLookup`，默认 `false`）。开启时 M11 等待完整语义查询后决定回放/回源，覆盖 `execution_core`/`overlap_upstream` 的提前回源行为；M8/M11 不给前台查询添加 `sync_budget_ms` 或 `query_budget_ms` 性能截止。父请求取消、有限准入、依赖服务独立故障超时、后台画像/索引/维护预算保持。`query_budget_ms` 仍须是合法正值，用于后台和向量服务 I/O 保护；0 不表示完整判定模式。评分、围栏、TTL 与 HTTP 枚举不变。样例见 `config/config.l3-complete.example.yaml`。

### L3 成本控制实验开关（2026-11-15）

`cache.l3.coalesce_profiles` 与 `cache.l3.canonical_rerank_order` 均为 bool，
缺省/显式 false 保持原行为，彼此独立，不隐式启用缓存或 L3，也不修改
0.92/0.08 等评分约束。M12 分别映射到 M8 `SemanticOptions.CoalesceProfiles`
与 `CanonicalRerankOrder`；M0 不执行运行时合并或排序。

前者只合并仍在队列中的完整请求身份、原答案字节、ContentType 和 Reset 代
完全相同的任务；变化内容/版本仍独立处理。后者先规范真实发往重排服务的完整
候选文档顺序，再按同一输入 memo 并将分数逆映射到原候选；不得仅排序缓存键。
候选内部顺序、数值、单位、否定和隔离约束不删除。样例默认关闭，对点胜出后才
显式组合启用；开启不代表已获性能或正确性资格。

### L3 首字延迟实验配置（2026-11-15）

`config/config.l3-latency.example.yaml` 组合已有 `execution_core: staged`、
`overlap_upstream: true` 和 `sync_budget_ms: 100`，将 L3 模型查询准入并发设为 16，保留
0.92/0.08 安全门槛。100ms 是显式实验候选，不是默认或最优值。
不新增配置字段、不改变缺省行为；预算覆盖整次查询，超时仅取消语义查询，
不得取消父请求或伪称已释放远端计算。并行回源仍可能产生实际后端工作。
依赖 endpoint/model/collection 通过现有环境变量提供；该样例不安装或启动依赖。

2026-11-15 追加：该样例将 `max_concurrent_queries` 与
`vector_store.search_concurrency` 均显式设为 16，分别限制 L3 模型准入和独立
Qdrant 检索池。外置重排服务另配 16 槽；该样例不启动或调整外置模型进程。
历史压测配置不覆盖，16 并发尚无性能或命中率结论。

### 被动容量观察闭环（2026-11-14，待窗口验证）

该开关仅在注册中心构造时采纳，热加载不在线切换；改变后需重启。OFF 保持原 R0 业务语义，并非声称结构增大及空操作检查带来零开销。

`RoutingConfig.CapacityObserver RoutingCapacityObserverConfig` 的 YAML 为
`routing.capacity_observer.enabled`，布尔值缺省 false。它独立启用被动容量证据，
不启用缓存、阶段统计或任何评分/准入策略。没有新增可调阈值、等待或容量预算。
记录上界复用 M11 既有 `maxRetries+1`，每代只有固定大小计数器和最后一份采集快照。


### L3 生命周期配置冻结（2026-11-13）

`eviction.publication_wait bool` 是默认关闭的独立等待策略；只有 eviction 或 query_memo 启用时可开。M8 保留原读写互斥与最终围栏，在写入发布期间用已有 QueryBudget 有界等待，等待者数不超过生效 max_concurrent_queries，不增加后台 goroutine；达到等待容量或取消时仍回源。不开启保持原立即回源策略。需要用同构建开关配对验证命中、CPU 与尾延迟，不能由“等待成功”推定性能改进。

`cache.l3.answer_guard` 为独立、默认关闭的响应依据实验段，字段 `enabled bool`、`max_answer_bytes int64`。启用要求 enforce L3、正字节上限且不超过已声明的 max_response_bytes、singleflight 使用 complete_replay；不支持验证前已向订阅者发送完整内容的 live_fanout。关闭仍拒绝负字节上限。M8 提供有界的完整响应/输出合同及受支持闭合任务结果检查，不能由本字段推定通用模型事实准确性；不更改 score/margin。示例 4096 字节仅为待测起点，格式不被支持时保守不缓存，前台仍返回原回源响应。

本轮增加 `cache.l3.vector_store.scroll_page_size`，非负整数，0 由 M8 收敛为 256，正值仅支持 Qdrant。它限制后台向量/管理元数据 scroll 的单页点数，不改变前台候选数、hnsw_ef 或真实查询预算。总条目数仍受相应快照容量限制。

新增 `cache.l3.eviction` 与 `cache.l3.query_memo`，默认 `enabled=false`，M0 仅描述和校验，M8 消费，M12 装配。实施和测量状态见本轮实验台账。示例值为搜索起点。

`eviction` 字段为 `enabled`、`owner`、`exclusive_collection`、`capacity`、`high_watermark`、`low_watermark`、`delete_ratio`、`strategy`、`weight_age`、`weight_frequency`、`weight_never`、`new_grace_ms`、`hit_grace_ms`、`age_scale_ms`、`frequency_half_life_ms`、`frequency_scale`、`interval_ms`、`batch_size`、`work_budget_ms`。时间均为毫秒，容量按答案条目管理，`delete_ratio` 分母为周期起始的合格候选数。启用要求 enforce L3、非只读缓存、明确 owner 与独占 collection，`0<low<high<=1`、`0<delete_ratio<=1`，三项非负有限权重之和为 1。显式零权重有效，不补默认权重。strategy 为空/weighted 表示归一化加权，idle_ratio 为上一版空闲/热度对照。容量、批大小、保护期、尺度和预算启用时必须为正，batch_size 不超过 capacity，work_budget_ms 不超过 interval_ms。work_budget_ms 限制单维护周期发起新批次的窗口；已准入的一批沿原 QueryBudget/HTTP 超时结束，周期 owned context 上限为 work_budget_ms+query_budget_ms，quiesce 后不再准入下一批，进程停止总预算仍为原 8 秒。时间换算不得溢出；两项预算相加也必须可表示。

`query_memo` 字段为 `enabled/capacity/max_bytes/hit_ttl_ms/miss_ttl_ms`。启用要求 enforce L3、正容量/字节上限/TTL，以及 eviction 段声明的独占 collection 和 owner，即使 eviction 自身关闭也需填写该所有权声明。未知的跨实例外部写入无法靠本地版本立即失效，本轮仅支持明确独占的数据集，不能宣称具备多副本协调。owner 是管理标签，不是认证凭据或分布式锁。

所有非零负数、非有限浮点、越界时间和未知 strategy 均加载即拒绝，关闭功能仍校验已填写字段的格式；启用关联约束仅启用时检查。不存在隐藏的最优值或自动阈值迁移。

2026-11-12 显式复核放行模式冻结：新增 `cache.l3.reuse_shadow.mode`（`SemanticReuseShadowConfig.Mode string`）。原键名为兼容保留；空串或 `shadow` 经 `EffectiveReuseShadow()` 生效为 `shadow`，只观察、不返回缓存。只有显式 `enforce` 才启用 M8 的实际复核放行路径，并必须同时满足 `cache.enabled=true`、`cache.l3.enabled=true`、`cache.l3.reuse_shadow.enabled=true` 与 `cache.l3.mode=enforce`；其它字符串或非法组合加载失败。所有既有预算、连接参数及其上限不变，旧配置未写 mode 时真实命中/拒绝行为不变。enforce 的安全门、输出绑定、隔离与真实 HIT 语义由 M8 契约规定；M0 不进行模型判定或网络调用。Mock 判定仅用于路径测试，不建立真实语义准确率。

2026-11-12 复核影子路径配置冻结：`cache.l3.reuse_shadow` 对应 `SemanticCacheConfig.ReuseShadow SemanticReuseShadowConfig`，仅 M8 消费，M12 原样装配。`(*SemanticCacheConfig).EffectiveReuseShadow() SemanticReuseShadowConfig` 返回副本并补齐下表零值默认，原配置字段保持不变，nil 接收者也返回默认关闭值。M0 不发网络请求。

| YAML 字段 | Go 字段与类型 | 缺省 / 0 生效值 | 校验 |
| --- | --- | --- | --- |
| `enabled` | `Enabled bool` | false | true 必须同时启用 cache 与 L3 |
| `mode` | `Mode string` | `shadow` | 空串 / `shadow` 只观察；`enforce` 必须同时启用 cache、L3、reuse_shadow 且 L3.mode=enforce；其它值拒绝 |
| `endpoint` | `Endpoint string` | 空 | 启用时必须为完整 HTTP(S) 请求 URL，禁止 userinfo、query、fragment；不拼接路径、不配置默认公网地址 |
| `model` | `Model string` | 空 | 启用时 trim 后非空 |
| `api_key` | `APIKey string` | 空 | 可空以支持已明确无认证的本地服务；只使用本字段，禁止借用其它服务凭据；可经现有 `${VAR:-}` 展开 |
| `timeout_ms` | `TimeoutMS int` | 1000 | 0..60000；M8 作为整个影子任务（检索、重排、复核）的总时限，单次 Review 仍不得超过剩余 context |
| `max_response_bytes` | `MaxResponseBytes int64` | 65536 | 0..1048576，限制复核器单次 HTTP 响应 |
| `max_candidates` | `MaxCandidates int` | 2 | 0..2，生效只允许 1 或 2 |
| `max_concurrent` | `MaxConcurrent int` | 2 | 0..64；满槽立即 skip，零等待队列 |
| `max_calls` | `MaxCalls int64` | 1000 | 0..1000000；每进程每个复核器的调用预留名额上限，启动重置，非跨进程持久预算；取消可能消耗名额而没有实际出站，HTTP 尝试数不得超过已预留数，不把预留计数称为实际出站量 |

负数与超过上界始终拒绝；关闭时 endpoint/model 可空且不构造调用。启用时任何必需配置不完整即加载失败；api_key 不允许换行，校验错误不得回显 endpoint、密钥或模型原文。`mode=shadow` 的结果只统计，不能改变原 L3 命中、拒绝或正文；显式 enforce 仍必须经过 M8 的安全放行条件。数值、单位、否定、任务目标、条件与输出要求的明确冲突和原隔离围栏不能被模型意见覆盖。候选、并发与调用预算均有界，不新增无界队列。本轮默认关闭且 mode=shadow 的样例见 `config/config.example.yaml`。

2026-11-11 静态知识库：`cache.read_only`（`CacheConfig.ReadOnly bool`）默认 false，原样交 M8 `Options.ReadOnly`。true 允许已有精确/语义查询与统计、索引刷新，但禁止新正文写入及 L3 向精确层提升。它不改变缓存键、质量门或七围栏。预置与在线学习需使用 false；质量评估可在导入完成后重启为 true，避免把评估查询学习成新知识。

2026-11-11 检索调优：新增 `cache.l3.vector_store.hnsw_ef`（`SemanticVectorStoreConfig.HNSWEF int`）。0 不覆盖 Qdrant 原生搜索宽度；正数仅允许 qdrant，作为每次检索的 `params.hnsw_ef`；负数拒绝。该参数不改候选数、质量阈值或围栏。collection 的 HNSW 构建配置仍由独立部署/维护流程管理。

2026-11-11 资源上限：`prefix.max_entries` 与 `prefix.max_shared_publishes` 为非负整数，0 由 M9 分别取默认 16384 和 16；负数拒绝。M12 原样映射至 `prefix.Options.MaxEntries` / `MaxSharedPublishes`。达到容量或发布并发上限时仅丢弃软亲和提示，不拒绝业务请求；生效统计与细节见 M9 契约。

2026-11-11 安全审查：新增 `NormalizeModels([]ModelConfig) ([]ModelConfig, error)`，供文件加载和鉴权后的模型管理统一复用。返回独立 models/endpoints 副本；验证模型名称、全局实例 ID、完整 HTTP(S) base URL、非负模型/实例上下文及已知指标 adapter，填充缺省后端名、缓存版本和权重。错误不返回部分拓扑，不回显 URL 凭据或查询串。空集合可通过此局部接口，启动仍由 `Config.Validate` 要求至少一个模型。base URL 可带代理路径，不能含 userinfo/query/fragment 或空主机、非法端口；内网和回环后端继续支持。`Load` 兑现绝对路径契约，并拒绝多文档 YAML，避免只校验首文档。

同轮新增 `cache.l3.max_response_bytes`（int64），限制单个 embedding/rerank/vector HTTP 响应；0 由 M8 回落至 64MiB，负数和 MaxInt64 拒绝。M12 将同值传入两项 `SemanticServiceOptions.MaxResponseBytes` 和 `SemanticVectorStoreOptions.MaxResponseBytes`；超限走依赖错误回源，不使用截断候选/分数。样例显式给出 64MiB，实际部署可依据内存与响应规模调低或调高。

2026-11-06：`config.final.acceptance.yaml`为DG22＋P工程候选的完整脱敏配置，保留历史受测业务参数并用回环固定端口/演示身份/独立collection装配；`config.b24.acceptance.yaml`移除DG22专有decode_guard段，供冻结B24独立副本比较使用。均不代表最终性能已验收；配置schema、默认值及生产算法没有随交付入口改变。

2026-11-05：新增独立实验 `routing.decode_guard`（`RoutingDecodeGuardConf`），`enabled=false`。`EffectiveDecodeGuard()`冻结零值默认：fit_window_ms=10000、calibration_end_ms=20000、occupancy_band_width=4、minimum_fit_samples=8、minimum_calibration_samples=8、maximum_sample_age_ms=60000、prompt_bounds=[128,512,2048,8192]、output_bounds=[128,256,1024]、error_quantile=.95、tradeoff_ms_per_d_ms=22.2、initialization_requests=4。仅weighted_cost可启用；负数、非法有限数、逆序边界、校准结束不晚于fit、过短max age拒绝。前4次完整初始化派发不训练，第5次选点为单调时间anchor；初始化数不匹配或出现重试必须拒绝本轮证据。M12原样装配给M7，M11仅搬运完整成功生成的同请求观测；不开新等待队列，不改Mock、缓存或分块。此为S1-DG22，不重开已关闭S2。

2026-11-04：`cache.l3.execution_core` 字符串，空串或 `legacy` 为默认旧执行路径，`modular` 选择 M11 并行请求协调器，`staged` 在同一核心中消费 M8 的真实 Stage1 进度：有兼容候选才等完整查询，其余三态及早期结束按 M11 契约派发；其它值加载失败。`modular`/`staged` 不要求 `overlap_upstream=true`；`legacy` 时 `overlap_upstream` 保持既有含义。`staged` 沿用原完整查询预算，新增等待计入端到端时间，不增加固定宽限时间。该字段不自动启用 L3 或缓存，不改变预算、存储层、安全阈值和调度配置。消费模块 M11，无 M12 特殊装配；示例 `config/config.example.yaml` 显式 `legacy`。

2026-10-29 新增 upstream.max_concurrent_dials（非负，0保留旧行为）；独立限制并发建连，消费模块M3/M12。尾延迟示例显式16；活动连接容量仍由max_conns_per_host决定。

2026-10-29变更记录：`routing.strategy`新增显式值`first_token`，消费模块M7；缺省仍为`weighted_cost`。以近期观测TTFT作为毫秒排序成本，`tie_epsilon`在该策略下是相对最佳TTFT的比例；未知观测回退中位数/`ttft_normalize_ms`。复用既有容量、队列与释放事件，不新增阈值字段。示例见`config/config.first-token.example.yaml`。不与仅供weighted_cost/service_curve的prediction_guard混用。

2026-10-29尾延迟开关（全部缺省关闭，消费模块见各接口）：`metrics.miss_tail`记录有界未命中样本；`cache.l3.sync_budget_ms=0`不改变既有`query_budget_ms`；`routing.admission.default.max_conns=0`不额外限制连接；`routing.input_isolation`关闭时不改选点；`cache.miss_conversion`关闭时不读语料。示例见`config/config.tail-opt.example.yaml`。20ms只出现在实验说明里，不是默认值，也不是认定的最优值。

2026-10-29新增两个缺省关闭的开关：

- `metrics.latency_phases`（`enabled`/`capacity`/`slow_fraction`）：请求级 TTFT/TPOT 分段归因，产出 `phase_segments` 访问日志字段与 `/debug/latency-phases`。消费模块 M11。`capacity` 为环形缓冲大小（0 表示 4096），`slow_fraction` 是慢尾样本比例（0.01 表示最慢 1%），不是延迟目标。
- `routing.pools`（`enabled`/`tpot_output_token_threshold`/`ttft`/`tpot`，每池含 `members`/`reserved_slots`/`overflow`）：TTFT/TPOT 双池切分与各自保留容量。消费模块 M7。`tpot_output_token_threshold` 为 0 表示不切分（全部按 TTFT 敏感处理）；`overflow` 取 `shared`/`reject`/`supplemental`，空串按 `shared`；两个池不能共用成员实例；`reserved_slots` 必须小于 `routing.max_concurrency_per_instance`。

示例见 `config/config.tail-opt.example.yaml`。

2026-10-14：`server.http2_max_concurrent_streams` 为非负整数；0 保持 Go 默认，正数限制每条 HTTP/2 连接的并发流数。该值不限制服务总请求数；非严格客户端可在连接饱和时建立其他连接。M12 原样映射 Server.HTTP2；不设置 WriteTimeout，不改变 HTTP/1 或业务并发限制。


### 上游连接预算

`upstream.max_idle_conns` / `max_idle_conns_per_host` / `max_conns_per_host` 为整数，缺省或0表示调用模块默认值，负数校验失败。M12 对前两项未配置值分别使用8192/2048；直接调用M3构造函数仍为512/64。第三项默认0，不限制单上游拨号中、活动与空闲连接合计；正数由Transport约束。响应头超时与生成期无总超时保持原契约。

### `Load(path string) (*Config, error)`

唯一的加载入口。

| 入参 | 说明 |
| --- | --- |
| `path` | **必须是绝对路径**。M0 内部不做相对路径补全，也不依赖当前工作目录 |

| 返回 | 说明 |
| --- | --- |
| `*Config` | 已校验通过的配置 |
| `error` | 任何失败都返回错误，**绝不返回「部分可用」的配置** |

**失败场景**（调用方只需知道「会失败」，不需要自己预检）：

- 文件不存在或不可读；
- YAML 语法错误；
- **出现未知字段**（严格模式：`yaml.UnmarshalStrict` 语义，拼错的键会直接报错而不是被静默忽略）；
- 模型重复、实例 ID 重复、实例 URL 非法（非 `http`/`https`）；
- 缺少鉴权配置（既没有 `api_keys` 也没有开 `allow_anonymous`）；
- 环境变量占位符缺少值且没有默认值。

**副作用**：只读磁盘，不写任何文件，不起 goroutine。

### 环境变量展开

配置值中支持两种占位符：

| 写法 | 语义 |
| --- | --- |
| `${VAR}` | 从环境变量读；**未设置则加载失败** |
| `${VAR:-fallback}` | 从环境变量读；未设置时用 `fallback`（`fallback` 可以为空，`${VAR:-}` 合法展开为空字符串） |

```yaml
auth:
  api_keys:
    - "${ROUTECACHE_API_KEY}"
    - "${FALLBACK_KEY:-sk-default}"
```

语义坑：展开发生在校验**之前**，所以「环境变量没设」的错误信息指的是占位符所在位置，而不是环境变量本身。

当占位符会展开为 Windows 路径时，使用 YAML **单引号**，例如
`backend_model: '${MAAS_GATEWAY_LLAMA_MODEL}'`；双引号会把路径中的反斜杠按 YAML 转义符解释。

### 顶层结构

`Config` 的字段与 YAML 顶层键一一对应。**未出现的段一律回落到模块自己的默认值**（这是「最小配置也能跑」的实现方式），因此除 `models` 与 `auth` 外全部可选。

| YAML 键 | 类型 | 作用 | 归属的消费模块 |
| --- | --- | --- | --- |
| `server` | `ServerConfig` | 监听地址、请求头读取超时 | M11 / M12 |
| `auth` | `AuthConfig` | 业务密钥、匿名开关、管理密钥、租户映射、可信代理 | M11 |
| `models` | `[]ModelConfig` | 对外模型名 → 后端模型名 + 实例列表 | M4 / M7 / M11 |
| `logging` | `LoggingConfig` | 日志级别、是否记访问日志 | M1 / M11 |
| `cache` | `CacheConfig` | 多级缓存开关、L1/L2/L3 参数、可缓存性策略 | M8 |
| `routing` | `RoutingConfig` | 调度权重与成本函数归一化参数 | M7 |
| `breaker` | `BreakerConf` | 熔断阈值 | M4 |
| `collector` | `CollectorConf` | 健康探测与指标采集间隔 | M5 |
| `prefix` | `PrefixConf` | 前缀亲和开关、TTL、每前缀最大实例数 | M9 |
| `metrics` | `MetricsConf` | Prometheus 开关与快照间隔 | M2 / M11 |
| `rate_limit` | `RateLimitConf` | 租户/全局 QPS 与并发配额 | M10 |
| `upstream` | `UpstreamConf` | 等待上游响应头的超时与空闲连接池 | M3 |
| `retry` | `RetryConf` | 跨节点重试开关与预算 | M11 |

`cache.singleflight` 配置用于确定精确缓存 miss 合并的交付方式和有界资源。`delivery_mode` 缺省为 `complete_replay`，可选 `live_fanout`；仅配置 `live_fanout` 才启用同进程 SSE fan-out。资源项零值采用下列 M0 默认值，负值启动失败：`max_journal_bytes=1048576`、`max_subscribers=64`、`max_subscriber_queue_bytes=65536`、`max_total_queue_bytes=67108864`、`max_active_flights=64`、`subscriber_write_timeout_ms=5000`。全局 fan-out 预算首次启用时冻结；运行时不可变更。配置样例显式保留 `complete_replay` 默认基线。

`config/config.live-fanout-candidate.yaml` 是显式候选样例，只把 `delivery_mode` 改为 `live_fanout`，沿用有界资源默认值；启用前仍须在目标环境按 M8/M11 契约完成 HTTP/SSE 与资源回退验证。回滚只需改回 `complete_replay` 或继续使用 `config.example.yaml`。
`config/config.live-fanout-minimal.yaml` 是无 L3 外部依赖的本地正确性配置；`config/config.prediction-guard-shadow-candidate.yaml` 在相同单 Mock / live_fanout 条件上显式打开 service curve 与 shadow 观测。两者只供受控候选验证，不改全局默认，也不代表目标后端性能结果。

`config/config.review.yaml` 是**评审演示配置**（2026-10-30 新增）：`cache.l3.enabled: false`，**不引用任何 `ROUTECACHE_L3_*` 变量**，因此不需要 `--env-file`、也不会解析缺失的 L3 必填变量；后端地址走 `${ROUTECACHE_REVIEW_MOCK_A_URL:-http://mock-a:9001}` 一类的占位符，**默认值是 Compose 服务名**（容器内经 Compose 网络解析，不会误用宿主 `127.0.0.1`），宿主机直跑时由 `deploy/start.ps1` / `start.sh` 覆盖成 `127.0.0.1:<port>`；`cache.l2.driver` 默认 `redis`（评审编排自带 Redis 容器），本地直跑时覆盖为 `memory`；演示密钥 `sk-review-demo` / `sk-review-admin-only` 是**占位值**，不是真实密钥。该配置演示的是 **Mock 仿真输出**，L1/L2 命中是**精确命中**，**不是语义命中**。

### 关键子结构字段表

`UpstreamConf`：`response_header_timeout_ms` 保留既有响应头等待上限；`max_idle_conns` / `max_idle_conns_per_host` 为全局/单主机空闲连接预算。两项 0/缺省使用 M3 默认 512/64，正数指定容量，负数加载失败。活动连接不由它们限流。

`ServerConfig`：

| 字段 | 单位 | 说明 |
| --- | --- | --- |
| `listen` | `host:port` | HTTP 监听地址 |
| `read_header_timeout_ms` | 毫秒 | 只限制请求头读取。**刻意不设 write timeout**，否则流式长回答会被中途掐断 |
| `read_body_timeout_ms` | 毫秒 | 推理请求体读取的总时限，缺省或 0 使用 30000，正值最大 3600000。超时返回 408。 |
| `max_request_body_bytes` | 字节 | **2026-10-02 新增**。请求体上限，消费模块 M11。**0 / 缺省 = 未配置** → M11 回落 8 MiB（`8 << 20`）；负数加载即失败。超限请求在读取阶段即被拒（错误码 `request_too_large`，HTTP 413），不会先把整份请求体读进内存 |

`AuthConfig`：

| 字段 | 说明 |
| --- | --- |
| `api_keys` | 业务密钥白名单（`/v1/*`） |
| `allow_anonymous` | 是否允许不带密钥。**交付版本必须为 false** |
| `admin_api_keys` | 管理密钥（`/admin/*`）。与业务密钥分离，因为 `/admin/*` 能改模型拓扑 |
| `allow_admin_with_api_key` | 是否允许用业务密钥调管理接口。默认 false，开启后要显式声明 |
| `key_tenants` | 密钥 → 租户名映射，用于跨租户统计 |
| `trusted_proxies` | 可信代理地址列表；**只有在列表内的来源才允许通过 `X-Tenant-Id` 指定租户** |

`ModelConfig` / `EndpointConfig`：

| 字段 | 说明 |
| --- | --- |
| `models[].name` | 对外模型名（客户端请求用的名字） |
| `models[].backend_model` | 实际转发给推理服务的模型名 |
| `models[].cache_revision` | **缓存版本的权威来源**。模型权重、检索语料、系统提示词或会改变输出的服务端策略变更时必须更新；M8 据此切换命名空间并建立跨副本 L1 失效围栏。缺省兼容性回落到 `backend_model`，生产配置应显式填写。 |
| `models[].max_context` | 该模型上下文上限（token）。M6 的估算值会与它比较 |
| `endpoints[].id` | 实例唯一标识。全局唯一，重复会在加载时失败 |
| `endpoints[].url` | 实例 base URL，**不含** `/v1/chat/completions` 路径 |
| `endpoints[].weight` | 轮询基线（M7 `round_robin`）的权重。`<=0` 视为 1 |
| `endpoints[].metrics_adapter` | 指标解析 adapter 名：`vllm` / `llamacpp` / `nvml-sidecar` / 空（自动探测） |
| `endpoints[].metrics_sidecar_url` | NVML sidecar 的地址，仅 `nvml-sidecar` adapter 使用 |
| `endpoints[].max_context` | 实例级覆盖，优先于模型级 |

`cache.l2`（跨副本共享层，消费模块 M8）：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `driver` | 空 / `memory`（缺省走内存分支）/ `redis` | L2 实现选择。只有 `redis` 走 Redis 分支，其余（含空）走 `NewL2Store` 内存便捷入口；`redis` 时必须配 `redis_addr`（既有键，语义未改动） |
| `ttl_seconds` | **0 = 未配置** → 生效 1800s（M8 兜底 30min） | L2 生存时间（既有键，语义未改动）；M12 只在 `> 0` 时覆盖，因此显式 0 等于不写 |
| `redis_addr` | 缺省空 | Redis 地址，例 `127.0.0.1:6379`；`driver=redis` 时必填（既有键，语义未改动） |
| `redis_password` | 缺省空 | Redis 口令（既有键，语义未改动） |
| `redis_db` | 缺省 0 | Redis 逻辑库编号（既有键，语义未改动） |
| `redis_pool_size` | **0 = 未配置** → 64；负数加载即失败 | **2026-10-02 新增**。go-redis 连接池上限（`redis.Options.PoolSize`） |
| `redis_min_idle_conns` | **0 = 未配置** → 2；负数加载即失败 | **2026-10-02 新增**。连接池保有的最小空闲连接数（`redis.Options.MinIdleConns`） |
| `redis_dial_timeout_ms` | **0 = 未配置** → 2000；负数加载即失败 | **2026-10-02 新增**。建立连接超时，毫秒（`redis.Options.DialTimeout`） |
| `redis_read_timeout_ms` | **0 = 未配置** → 500；负数加载即失败 | **2026-10-02 新增**。单次读超时，毫秒（`redis.Options.ReadTimeout`）；**写超时与它同值**，目前不可单独配置 |

**为什么这次只加四个键**：`dial = 2s` / `read = 500ms` / `TTL = 30min` / `PoolSize = 64` / `MinIdleConns = 2` 原先是 M8 `store_redis.go` 里的硬编码兜底，**没有任何配置入口**（违反铁律 6）。TTL 已有 `ttl_seconds` 覆盖，故不重复加键；超时用毫秒后缀是因为 YAML 无法直接表达 `time.Duration`，与仓库既有约定一致。

**零值语义与 `cache.l1.admission` / `cache.l3` 一致**：四个键一律 **0 / 缺省 = 未配置**，由 M8 的兜底接管；**负数是非法值，加载即失败**——允许负数只会把「配错了」变成「静默按默认值跑」。**关键不可回退项**：不写这四个键的旧配置，行为与本次改动前一致（默认仍是 64 / 2 / 2s / 500ms）。**需要 M12 配合**：把这四个键映射到 `cache.RedisStoreOptions`（毫秒转 `time.Duration`）是装配职责，见 `docs/interfaces/gateway.md`。

`cache.l1.admission`：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 缺省使用 M8 默认 `true`；显式 `false` | 是否启用 L2 → L1 的有界 TinyLFU 条件准入；关闭用于无条件回填的消融基线 |
| `min_frequency` | 缺省 2；必须非负 | 最近访问频率达到该值才可进入 L1；0 表示交给 M8 默认值 |
| `counters` | 缺省 16384；必须非负 | Count-Min Sketch 每行计数器数；0 表示 M8 默认值，内存不随 Key 数增长 |
| `reset_after` | 缺省 100000；必须非负 | 累计多少次可缓存访问后将频率减半；0 表示 M8 默认值 |

`enabled` 是指针语义：缺失表示“采用 M8 的默认策略”，显式 `false` 表示“关闭准入，恢复无条件写 L1”。这保证了默认升级与消融基线可以区分。

`cache.l3`（ECHO-32 长上下文语义缓存）：

L3 由 M8 实现并由 M12 装配。**L3 缺失或 `enabled: false` 时不得创建影子任务、外部连接或返回语义命中**；`shadow` 只记录候选，只有 `enforce` 可返回语义命中。正式 `config.example.yaml` 与 `config.docker.yaml` 均默认 `enabled: true` / `mode: enforce`，Embedding、重排、Qdrant 与知识版本使用无默认值的环境变量：缺失即加载失败，不能把运行期 failure-open 当作正常上线状态。

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 配置缺失时 `false`；正式样例为 `true` | L3 总开关；启用时必须同时 `cache.enabled: true`。离线开发样例可显式关闭，生产样例不得关闭。 |
| `mode` | `shadow` / `enforce`；启用时必填 | `shadow` 只记录候选、分数与评估，**绝不返回缓存答案**；`enforce` 才允许经全部安全门控后返回答案。 |
| `suppress_ambiguous_writeback` | 布尔值，缺省 `false` | M8 消费，M12 映射到 `SemanticOptions.SuppressAmbiguousWriteback`。开启时以本请求最终 lookup 回执为据。enforce 模式下，近邻未获判等、领先间隔不足、查找超时或依赖错误、判等熔断与二阶段拒入时暂停新语义记录入队；保留 `checkAnswerDrift`、后端响应、L1/L2、原评分和 TTL。不额外限制模式或启用状态，不会隐式启用 L3。 |
| `overlap_upstream` | 布尔值，缺省 `false` | M11 直接消费。仅 L3 已启用、流式、完整回放且已确定 singleflight leader 的请求可将语义判断与唯一上游等待并行；live fanout 及其他路径沿用串行。命中时可能已有真实上游工作，必须取消并关闭本地响应后才释放真实工作凭据，不能记为零后台成本；MISS 采用同一请求，不重复派发。此开关不改变安全阈值、输入或查询预算，不隐式启用 L3；远端停止时刻未获证明时保持未知。 |
| `knowledge_revision` | 启用时必填，非空字符串 | 检索语料、系统提示词或知识快照的版本边界；变更时必须更新，避免跨版本命中。 |
| `context_window_tokens` | 启用时正整数；样例 32768 | 标定上下文窗口，单位 token；不应由实现写死。 |
| `chunk_tokens` / `chunk_overlap_tokens` | 正整数 / 非负整数，且 overlap < chunk；样例 2048 / 256 | Context Profile 的分块长度与重叠量，单位 token。 |
| `dense_candidates` / `sparse_candidates` / `fused_candidates` / `rerank_candidates` | 正整数；样例 20 / 20 / 10 / 5 | Dense、BM25、RRF 融合和交叉重排的候选上限；必须满足 `fused <= dense + sparse` 且 `rerank <= fused`。 |
| `disable_vector_snapshot_warm` | 布尔值，默认 `false` | 显式跳过可选整库向量预测快照预热；元数据索引刷新、原生向量查询、质量门与 TTL 保持原行为。用于单独衡量大库后台预取成本；启用后的收益须通过实测确认，不等于关闭 L3。 |
| `query_budget_ms` | 启用时正整数；样例 **45**（本契约改动前为 80；`config.dev.yaml` 由 3000 收紧） | 查询侧检索、融合与重排共享的延迟预算，超时必须 failure-open 回源。**它必须小于安全门禁的硬门槛「L3 查询 P95 ≤ 50 ms」**（该 P95 取自 `X-Semantic-Query-Ms`），否则预算内的慢查询会被门禁直接判 FAIL；45 留 5ms 给计数、时钟与 JSON 抖动。 |
| `profile_queue_capacity` | 启用时正整数；样例 1024 | 异步 Context Profile 队列容量；满时丢弃本次 profile，而不是阻塞请求主链路。 |
| `max_entries` / `ttl_seconds` | 启用时正整数；样例 10000 / 86400 | L3 元数据条目上限与保留时长（秒）。实际索引驱动的淘汰细节由 M8 实现，但不得忽略这两个上界。 |
| `shadow_sample_ratio` | `[0,1]`；样例 1 | 符合资格的请求进入 shadow 评估的抽样比例；只影响观测成本，不影响语义正确性。 |
| `score.question` / `evidence` / `session` / `slots` | 非负有限数；启用时四项之和必须为 1；样例 0.35 / 0.35 / 0.15 / 0.15 | 四项证据约束分数的权重。 |
| `score.threshold` / `margin` | `(0,1]`；样例 0.92 / 0.08 | Top-1 总分阈值与 Top-1 对 Top-2 的最小安全间隔；任一不足都必须回源。 |
| `embedding.endpoint` / `model` / `timeout_ms` | 启用时 endpoint（`http`/`https`）、model 非空，timeout 正整数；样例 **15ms**（改动前 50；`config.dev.yaml` 由 3000 收紧） | 查询与异步 profile 的向量服务。`api_key` 必须用环境变量注入。15ms ≈ 4× 本机复用连接后的 embedding p95（3.8ms）：吸收抖动，又不吃掉 45ms 预算。 |
| `vector_store.driver` | `memory` / `qdrant` | `memory` 只允许 `shadow` 开发与单测；`enforce` 必须为 `qdrant`，并提供 `address`、`collection`。`api_key` 必须用环境变量注入。 |
| `reranker.endpoint` / `model` / `timeout_ms` | 启用时 endpoint（`http`/`https`）、model 非空，timeout 正整数；样例 **25ms**（改动前 50；`config.dev.yaml` 由 3000 收紧） | Top-N 交叉重排服务；`api_key` 必须用环境变量注入。⚠️ 本机 2 docs 重排 p50 为 34.2ms，**大于** 25ms —— 本地 CPU 重排服务在该超时下会失败并 failure-open 回源（只损失命中，不影响正确性）。25ms 是为了把「embedding + 重排」压进 45ms 预算而取的上界。 |
| `stage1.enabled` | **指针语义**：缺失 = 采用 M8 默认策略（**开启**）；显式 `false` = 关闭第一阶段 | L3 第一阶段（纯本地候选规划，零网络）的开关。显式关闭 = 改造前的**单阶段消融基线**，A/B 验收靠它证明「两阶段没有偷走召回」。 |
| `stage1.local_budget_us` | 非负整数；0 → M8 默认 2000（2ms） | 第一阶段本地计算的硬上界（微秒）。超预算即升级到第二阶段——本地阶段**不许**变成新的瓶颈。 |
| `stage1.index_refresh_ms` | 非负整数；0 → M8 默认 30000 | 本地索引的新鲜度窗口（毫秒），同时是多副本写入可见性的上界。超过它未刷新即不再允许「确定无候选」的判定（改为升级）。**显式配置时必须小于 `ttl_seconds` 折算出的毫秒数**。 |
| `stage1.index_max_entries` | 非负整数；0 → 沿用 `max_entries` | 本地索引的条目上限。索引只保存键、关键词、槽位与 metadata，**不保存向量与答案**。 |
| `stage1.posting_fanout` | 非负整数；0 → M8 默认 64 | 关键词候选集的上限。超过它说明索引粒度不足（本地剪枝会退化成另一份近似检索），升级到第二阶段。 |
| `stage1.repeat_miss_ttl_ms` | 非负整数；**0 = 关闭（默认）** | 「同一围栏 + 同一问题刚判过不命中」的负缓存时长（毫秒）。**0 是有意义的取值**：它天然是漏召回的来源（期间新写入的条目本可命中），只有在 A/B 逐条蕴含验收通过后才允许打开。 |
| `stage1.repeat_miss_capacity` | 非负整数；0 → M8 默认 4096 | 负缓存容量，只在 `repeat_miss_ttl_ms > 0` 时被用到。 |
| `max_concurrent_queries` | 非负整数；0 → M8 默认 16 | L3 查询（第二阶段）的并发上限。防止一次压测把 embedding / 重排服务打爆，反过来拖长所有未命中请求。 |
| `acquire_timeout_ms` | 非负整数；0 → M8 默认 2 | 等一个并发槽位的上限（毫秒）。拿不到槽位**立即回源，绝不排队**。显式配置时必须小于 `query_budget_ms`。 |
| `vector_store.search_concurrency` | 非负整数。0 或省略时共用检索与 Embedding 并发池。正数支持 `qdrant` 和 `redis_stack` | 正数为前台密集检索设置独立并发池。等待消耗当前查询预算。Redis Stack 重排使用独立的文档槽或 RPC 池。 |
| `overload_query_budget_ms` | 缺省 0，正值不小于 `query_budget_ms` | 同模型路由队列有等待请求且重排器可用时，采用本次查询的扩展预算。 |
| `overload_sync_budget_ms` | 缺省 0，正值不小于 `sync_budget_ms` 和 `overload_query_budget_ms` | 同一条件下的整次同步查询上限。仅配置扩展查询预算时，外层同步期限随查询预算提高。调用方较早的截止时间、重排 RPC 超时、最小 RPC 预算和文档槽上限仍然生效。完整判定模式继续沿用自身的准入规则。 |
| `min_stage2_budget_ms` | 非负整数；**⚠️ 0 在当前 M8 实现里等于「关闭这道门」，不是 20ms** —— 见下方「零值语义」的**例外**说明 | 进入第二阶段前要求的**客户端剩余 deadline**（毫秒）。小于它意味着这次查询几乎必然超时，此时回源优于等一个注定超时的查询。显式配置时必须小于 `query_budget_ms`。 |
| `fp_sample_capacity` | 非负整数；0 → M8 默认 64 | false positive 脱敏样本环的容量。样本**只含哈希与分数**，绝不含提示词或答案原文（铁律 8）。 |
| `breaker.failure_threshold` | 非负整数；0 → M8 默认 5 | L3 依赖（embedding / 向量库 / 重排）连续失败多少次打开熔断。它守的是 M8 自己的依赖，**不是** M4 的实例熔断。 |
| `breaker.open_ms` | 非负整数；0 → M8 默认 3000 | 熔断打开时长（毫秒），到期放一条探测（半开）。打开期间 `skips.breaker_open` 必须可见——故障期的命中损失必须能被看见。 |

**`cache.l3` 新增键的零值语义**：上表中 `stage1.*`、`max_concurrent_queries`、`acquire_timeout_ms`、`fp_sample_capacity`、`breaker.*` 一律以 **0 表示「未配置」**，由 M8 的 `DefaultStage1Options()` / `DefaultSemanticTuning()` / `DefaultSemanticBreakerOptions()` 接管（与 `cache.l1.admission` 同一处置方式）。**负数是非法值，加载即失败**：允许负数只会把「配错了」变成「静默按默认值跑」。

> ⚠️ **零值语义的例外（唯一一个）：`min_stage2_budget_ms`。** 实测（`internal/cache` 的零值归一化探针，见 `tools/l3/_work/_m8_probe.log`）：`Tuning` 留零值时，`MaxConcurrentQueries` / `AcquireTimeout` / `Breaker.FailureThreshold` / `Breaker.Open` / `FPSampleCapacity` **都被补齐成默认值**（16 / 2ms / 5 / 3s / 64），但 **`MinStage2Budget` 保持 0**——因为 `normalizeSemanticTuning` 对它用的是 `< 0` 而不是 `<= 0`，而 `admitStage2` 判的是 `> 0`。**因此「0 = 未配置 → 20ms」这条对这一个键不成立：0 的实际含义是「关闭这道门」。**
>
> 这条偏差的处置（**已上报，等裁决，本轮不改行为**）：
> 1. **M12 若希望这道门真的按 20ms 生效**，必须显式给值（例如先 `Tuning = cache.DefaultSemanticTuning()` 再按非零配置键覆盖，或在 `min_stage2_budget_ms` 为 0 时填入 `cache.DefaultSemanticTuning().MinStage2Budget`）；
> 2. 或者把 M8 的 `normalizeSemanticTuning` 改成 `<= 0`（一行）。**这会改变默认行为**（门默认从「开」变成……准确地说从「关」变成「开」），意味着客户端剩余 deadline < 20ms 的查询会被跳过、**可能少一次命中**，属可测量的策略变更 ⇒ **不由本轮擅自决定**。
> 3. 本轮已把 `config.md` 与 `cache.md` 的措辞改成与实现一致，**不让文档继续声称一个实现做不到的默认值**。

`stage1.fence_only` 默认为 false。启用需使用 `redis_stack`，且 `stage1.enabled` 为 true 或缺省。在此模式下 `local_budget_us`（默认 2000）限制同一 Redis HNSW 索引的七围栏等值计数查询。仅确证零条目时跳过 Embedding 和 KNN，围栏命中及查询不可用时继续完整检索。Blueprint 启用此模式并使用 6 ms 探测预算，原有单阶段对照仍可显式配置 `stage1: {enabled: false}`。

`stage1.enabled` 是**指针**（`*bool`），与 `cache.l1_admission.enabled` 同一约定：缺失表示「采用 M8 的默认策略」，显式 `false` 表示「关闭第一阶段、退化成单阶段消融基线」。用普通 `bool` 会让这两种正确行为相反的情况无法区分。

**`cache.l3` 新增的跨字段校验（`Load` 阶段拒绝，绝不静默回落）**——三条都只在「显式配置了该键（> 0）」时生效，因此既有配置（`config.capacity*.yaml` 等）一律不受影响：

- `min_stage2_budget_ms` **必须严格小于** `query_budget_ms`（相等也不行）。配反或配成相等时第二阶段会被预算门**永远跳过**：L3 一次都不执行，而「没有执行 L3」与「判定为不命中」在统计上无法区分，会被误读成「缓存没有收益」；
- `acquire_timeout_ms` **必须严格小于** `query_budget_ms`：等待一个并发槽位的时间不能超过整个查询预算；
- `stage1.index_refresh_ms` **必须严格小于** `ttl_seconds × 1000`：否则会用可能已过期的索引去判「确定无候选」，把过期条目的缺席当成「语料里没有」。

校验与 `cache.l3.enabled` 开关**无关**（配错的准入参数不该等到启用 L3 时才暴露），与本文件对 `routing` 各段的既有处置一致。

**刻意没有做的跨字段校验**（如实登记，不要读成「已校验」）：`stage1.local_budget_us` 与 `query_budget_ms` 之间**没有**约束关系。两者是**先后相继**的两个阶段（本地规划先完成，然后才创建共享 `query_budget_ms` 的上下文），不是嵌套预算，因此不存在「local budget 必须小于 query budget」这条语义。

**M0 侧的调用方约定**：以上 13 个新键的**逐键映射到 M8 运行参数**（含 `stage1.enabled` 的 `*bool` 直传）是 M12 的装配职责（`docs/interfaces/gateway.md`），不属于 M0。M12 未映射时这 13 个键不被读取，M8 使用自己的 `Default*()` 缺省值——功能可用，但**不可由部署方调参**。


启用 L3 时，`embedding`、`reranker` 的 endpoint 与 model 必填，且 `vector_store.driver` 只能为 `memory` 或 `qdrant`。M0 只校验配置完整性，**不探测网络、模型或索引**；连接失败、超时和 failure-open 语义属于 M8 的实现职责。

`CumulativeShareMargin` 与 `LogDecisions` 是**指针类型**，语义必须区分：

| 值 | `cumulative_share_margin` | `log_decisions` |
| --- | --- | --- |
| YAML 中缺失（`nil`） | 保留 M7 `DefaultConfig()` 的取值，实际是 **0（关闭）** | 视为开启 |
| 显式写 `0` | **关闭**这道门控（消融实验用） | 关闭决策日志 |

这是 M0 的「零值有意义」设计，调用方必须用指针判空而不是比较数值。

`cumulative_share_margin` 缺失时保留 M7 的当前默认值 **0（关闭）**；显式写 `0` 也表示关闭。指针语义仍保留，以便将来默认值演进时能区分「未配置」与「显式关闭」。

### decode 负载感知（TPOT 感知路由）的配置字段

`routing.weights` 新增四项，对应 M7 成本函数的 decode 负载因子：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `tpot` | 非负有限数；**0（关闭）** | decode 阶段每输出 Token 耗时（EWMA TPOT）的权重 |
| `decode_queue` | 非负有限数；**0（关闭）** | 等待被调度进 decode 的请求数权重 |
| `decode_tokens` | 非负有限数；**0（关闭）** | 当前正在生成的 Token 总数权重 |
| `long_request` | 非负有限数；**0（关闭）** | 长输出请求占比权重 |

**默认 0 是刻意的向后兼容语义**：四项为 0 时它们对成本分的贡献精确为 0、M7 的 `Weights.Sum()` 仍为 1.0，因此调度行为与引入这四项之前逐位一致。要启用 TPOT 感知必须显式配置非 0 值。

`routing` 新增三项归一化上界：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `tpot_normalize_ms` | 非负有限数；0 表示回落到 M7 默认值 50 | EWMA TPOT 的归一化上界（毫秒）。**必须按实测 TPOT 量级设置**：取值远大于实际 TPOT 会让所有实例都贴近 0，这一项失去区分能力 |
| `decode_queue_normalize` | 非负有限数；0 → M7 默认 16 | decode 队列深度归一化上界 |
| `decode_tokens_normalize` | 非负有限数；0 → M7 默认 2048 | 当前生成 Token 数归一化上界 |

`collector` 新增两项：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `long_output_tokens` | 非负整数；0 → M4 默认 `DefaultLongOutputTokens`（256） | 「长输出请求」的判定阈值（输出 Token 数）。它定义的是**信号口径**而不是实现细节：M4 用它维护「长请求占比」，改动会改变该信号的含义，因此必须显式配置并记录在实验条件里。256 与长输出压测的目标长度一致，便于自检（压测把输出拉到 256 时该占比应接近 1） |
| `metrics_label_filters` | 字符串列表；**空（默认）→ 沿用 M5 历史口径**（`model_name = 实例的 backend_model`）。条目形如 `标签名=值`，特殊条目 `*` 表示不加任何标签过滤 | 覆盖 M5 解析 `vllm:*` 指标时的标签过滤口径。**默认行为与改动前逐字节一致**（有回归测试守着）。需要它的原因是实测缺陷：把"标签必须与 `backend_model` 完全相等"写死在代码里时，标签值对不上的后端（本地 Mock 暴露 `model_name="mock"`，配置里写 `qwen2.5-14b-instruct`）**每一条样本都被静默筛掉**——日志里 `metrics_scrape_failed` 每轮刷屏、成功记录 0 次，`/metrics` 上一个实例 gauge 都没有，而配置里没有任何地方能纠正它。它只影响采集侧的样本筛选，不改变任何指标名或标签名（M2 不受影响） |

非法取值的处置：负权重、负的归一化上界、负的 `long_output_tokens` 一律在 `Load` 阶段被 `Validate` 拒绝；`NaN` 与 `Inf` 同样被拒。0 不表示"关闭该项"以外的新语义——权重 0 = 关闭，归一化上界 0 = 未配置（由消费模块的 `Default*()` 接管）。`metrics_label_filters` 的条目必须是 `标签名=值`（两侧非空）或 `*`，**空条目与格式非法的条目在 `Load` 阶段被拒绝**——过滤口径写错时的症状是"所有实例信号长期为未知"，静默且极难定位，必须在启动时就拦住。


### 剩余 Token 工作量、预计完成时间与三级过载门的配置字段

`routing` 新增策略开关与三个子结构：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `strategy` | `"weighted_cost"` / `"first_token"` / `"estimated_completion"` / `"capacity_aware"` / `"service_curve"`；**缺省或空串等价于 `weighted_cost`** | 调度策略。缺省是既有的加权成本评分；`estimated_completion` 是"预计完成时间最短优先"；`capacity_aware` 是"容量感知评分"（`work / capacity × kv_pressure_penalty`，参数见下文 `routing.capacity`）。**拼错的策略名在 `Load` 阶段被拒绝**，不会静默回落默认值——一个被静默忽略的策略名会让"这轮压测到底用了哪种调度"无法回答 |
| `prefill_burst_cost` | 非负有限数，默认 0 | 仅供 `weighted_cost`。按等待首字的在途请求与 Token 工作量增计成本。Blueprint 设 0.16。 |
| `estimate.decode_capacity` | 非负有限数；**0 → M7 默认 4** | 单实例可并行高效 decode 的流数。预计排队时间公式 `tokens_inflight × TPOT / decode_capacity` 的分母 |
| `estimate.default_output_tokens` | 非负整数；**0 → M7 默认 256** | 请求未给出 `max_tokens` 时的保守输出长度估计 |
| `estimate.max_tokens_scan_bytes` | 非负整数；**0 → M7 默认 262144** | 解析请求体 `max_tokens` 的体积上限（字节）。超过则不再解析，直接用默认输出长度 |
| `overload.enabled` | 布尔；**缺省 false** | 三级过载门总开关。**默认关闭**：开启它会改变路由行为，必须显式配置 |
| `overload.token_budget_per_instance` | 非负整数；**0 → M7 默认 16384** | 单实例 `tokens_inflight` 预算（Token 数） |
| `overload.enter_ratio` / `exit_ratio` | 非负有限数；**0 → 0.80 / 0.60** | "过载"级的进入 / 恢复比例（相对预算）。**迟滞**：进入 80%、回落到 60% 以下才离开 |
| `overload.congest_enter_ratio` / `congest_exit_ratio` | 非负有限数；**0 → 0.50 / 0.35** | "拥塞"级的进入 / 恢复比例 |
| `overload.congested_max_output_tokens` | 非负整数；**0 → M7 默认 256** | 拥塞态允许接入的最大预计输出长度 |
| `overload.decode_queue_threshold` | 非负整数；**0 → M7 默认 16** | decode 队列深度的过载阈值（后端自报信号；**信号缺失时整条跳过判定**） |
| `overload.tpot_median_ratio` / `tpot_median_exit_ratio` | 非负有限数；**0 → 1.5 / 1.2** | 瞬时 TPOT 相对集群中位数的进入 / 恢复倍数 |
| `overload.tpot_worsen_windows` | 非负整数；**0 → M7 默认 3** | "连续多个窗口 TPOT 恶化"判定的窗口数 |
| `overload.kv_cache_threshold` / `kv_cache_exit_ratio` | 非负有限数；**0 → 0.90 / 0.70** | KV Cache 使用率的进入 / 恢复阈值（后端自报信号；**缺失时跳过判定**） |
| `progress.chunk_interval` | 非负整数；**0 → M11 默认 16** | 每多少个输出增量块更新一次实时进度（与 `interval_ms` 取先到者） |
| `progress.interval_ms` | 非负整数；**0 → M11 默认 500** | 进度更新的最长间隔（毫秒） |
| `progress.instant_alpha` | `(0,1)`；**0 → M4 默认 0.3** | 瞬时 TPOT 的 EWMA 平滑系数 |
| `progress.tpot_window` | 非负整数；**0 → M4 默认 8** | TPOT 观测窗口长度（"连续多个窗口恶化"判据用） |

**迟滞的进入/恢复阈值必须满足「进入 > 恢复」，否则 `Load` 直接失败。** 若配反了（进入 0.6、恢复 0.8），实例一旦进入过载就再也回不到正常——因为"回落到 0.8 以下"这个条件在"超过 0.6"时已经成立，状态机会在每次判定里翻转，等价于没有迟滞。这类配置错误必须加载即失败，不能留到运行时表现为"实例状态反复横跳"。

**默认值收敛方法**：`(Config) RoutingStrategy()` 返回生效的策略名，缺省（未配置或空串）返回 `config.RoutingStrategyWeightedCost`。消费模块（M12）必须用它，不要自己判空串。

三个策略名常量：`config.RoutingStrategyWeightedCost = "weighted_cost"`、`config.RoutingStrategyEstimatedCompletion = "estimated_completion"`、`config.RoutingStrategyCapacityAware = "capacity_aware"`。它们的取值与 M7 的 `routing.StrategyWeightedCost` / `routing.StrategyEstimatedCompletion` / `routing.StrategyCapacityAware` **必须一致**（由两份接口文档共同冻结；M7 不 import 配置包，以便独立测试）。


### 长短请求分池的配置字段（`routing.output_pools`）

对应 M7 的"长短请求分池"（用户 8 项方案的第 4 项）：按**预计输出长度**把请求分成四档，让每档有自己的权重，并让超长档能限定实例池与 Token 配额。

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。**关闭时路由行为与引入分池之前逐位一致**（权重、候选集合、Token 预算都不变，选点与成本分逐位相同，有回归测试守着） |
| `short_max_tokens` | 非负整数；0 → M7 默认 128 | 短档上界（不含） |
| `medium_max_tokens` | 非负整数；0 → M7 默认 256 | 中档上界（不含）。与 `collector.long_output_tokens`、`overload.congested_max_output_tokens` 同口径——同一个系统里不该有两个互相矛盾的"长回答"定义 |
| `xlong_min_tokens` | 非负整数；0 → M7 默认 1024 | 超长档下界（含） |
| `weights.short` / `weights.medium` / `weights.long` / `weights.xlong` | 每个是一个权重结构（字段与 `routing.weights` 相同）；**缺失（nil）= 该档沿用 `routing.weights`** | 各档权重覆盖。**必须可空**：值类型的零值无法与"显式把 `tpot` 配成 0"区分，而后者正是短档的合理配置——用值类型会让"只配了短档"变成"其余三档被静默清空" |
| `xlong.endpoints` | 字符串列表；**空 = 不限制** | 超长档专属实例池（实例 ID）。非空时超长档只落在列表内的实例上，池外实例被硬过滤剔除（原因 `不在超长档实例池`），全部候选都被剔除时返回 **503** 而不是 502。用途是**隔离**：一条超长请求会长期占住 decode 批次，把同批次短请求的 TTFT 一起拖慢 |
| `xlong.token_budget_per_instance` | 非负整数；0 → 沿用 `overload.token_budget_per_instance` | 超长档在单实例上的**严格 Token 工作量配额**。配置为正数时**覆盖**通用预算，而不是取两者的较小值——它是超长档的专属额度声明 |

**校验规则（`Load` 阶段拒绝，绝不静默回落）**：

- 三个阈值按**生效值**（0 由 M7 的默认值补齐）必须**严格递增**：`short < medium < xlong`。配反或配成相等会让某个档位的区间为空，该档永远取不到请求——症状却只是"这一档没有流量"，从指标上完全看不出是配置问题。
- 每一档权重覆盖的 10 个字段都必须是**非负有限数**（负数、`NaN`、`Inf` 一律拒绝），口径与 `routing.weights` 完全一致。
- `xlong.endpoints` 不得包含**空条目**：空条目不匹配任何实例，配了它等于把超长档在所有实例上剔除，而配置看上去是"我配了一个池"。
- 未配置 `routing.output_pools` 时 `enabled` 为 false、三个阈值为 0（由 M7 的 `DefaultOutputPoolConfig()` 接管）。

**与压测口径的关系（实验前提，不是校验项）**：档位名 `short` / `medium` / `long` / `xlong` 与 M14 的 `loadgen -length-mix` 档位表**同名同义**（其内置 `max_tokens` 为 96/192/384/1024，分别落在四档）。要让四档在实测中真的可区分，Mock 的 `-tokens-min` 必须 ≥ 最大档上限——Mock 的实际输出是 `min(randInt(tokensMin,tokensMax), max_tokens)`，`tokens-min` 偏小会让所有档位退化成同一个长度分布，此时按档统计出来的差异**不能**解释为长短档差异。


### 动态覆盖前缀亲和的配置字段（`routing.affinity_override`）

对应 M7 的「动态覆盖前缀亲和」（用户 8 项方案的第 5 项）：按**实例 decode 压力相对集群中位数的倍数**缩放前缀亲和奖励，避免亲和把流量压垮同一个实例、反而让 TPOT 恶化。

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。**关闭时亲和打分与引入本项之前逐位一致**（集群压力中位数一次都不算，覆盖系数精确为 1.0，选点与成本分逐位相同，有回归测试守着） |
| `reduce_ratio` | 非负有限数；0 → M7 默认 1.2 | 开始**降低**亲和奖励的倍数阈值（相对集群中位数）。留 20% 余量是为了避免在临界点上反复抖动 |
| `break_ratio` | 非负有限数；0 → M7 默认 1.5 | **打破**亲和（系数归零）的倍数阈值。取值与过载门的 `tpot_median_ratio` 默认值一致并非巧合——两者回答的是同一个问题，只是处置方式不同 |
| `floor_factor` | 非负有限数且 ≤ 1；0 → M7 默认 0.2 | 降权区间下端的系数。要表达"降到 0"请用 `break_ratio`，而不是把降权幅度压到 0（那会让两档阈值失去意义） |
| `break_on_overload` | 布尔**指针**；**缺省 true** | 实例被三级过载门判定为「过载」时直接打破亲和。第 5 项方案明确要求这一条，因此缺省是 true；显式写 `false` 才关闭 |

**校验规则（`Load` 阶段拒绝，绝不静默回落）**：

- 两个倍数阈值按**生效值**（0 由 M7 的默认值补齐）必须满足 **`break_ratio > reduce_ratio`**。配反或配成相等会让降权区间为空，亲和系数只会是 1 或 0——配置看上去是"渐进降权"、实际退化成布尔开关。
- `floor_factor` 必须非负有限且不大于 1。
- `reduce_ratio` / `break_ratio` / `floor_factor` 一律拒绝负数、`NaN`、`Inf`。

`break_on_overload` 是**指针语义**：缺失（`nil`）表示"采用 M7 的默认 true"，显式写 `false` 才关闭那一条规则。与 `cumulative_share_margin` / `log_decisions` 的"缺失 ≠ 零值"设计同源——用普通 `bool` 会让"没写"与"显式关闭"无法区分，而本字段的默认值是 `true`，静默变成 `false` 就等于把方案里的一条规则悄悄丢掉。


### 网关排队与背压的配置字段（`routing.queue`）

对应 M7 的「网关排队与背压」（用户 8 项方案的第 6 项）：高负载下不再无条件把请求推给后端，而是在网关侧的有界队列里等一小段；等不到才按语义拒绝。

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。**关闭时不构造队列、不起任何 goroutine**，过载请求仍然立刻返回 503，行为与引入本项之前完全一致。**每实例 Token 速率限制也跟随本开关**——合成一个开关之后，"这轮实验开没开背压"在配置里一眼可见 |
| `short_capacity` | 非负整数；0 → M7 默认 256 | 短请求（输出档位 `short` / `medium`）的等待队列容量（等待中的请求数）。入队时已满 → **429** |
| `long_capacity` | 非负整数；0 → M7 默认 64 | 长请求（`long` / `xlong`）的等待队列容量。单独设容量而不与短请求共用：一条 1024 Token 的请求占用的时间与资源远大于一条 32 Token 的请求 |
| `long_reserved_share` | `[0,1)`；0 → M7 默认 0.2 | 长请求的**最低出队份额**。约每 `1/份额` 次放行留一次给长请求，防止"短请求优先"把长请求饿死 |
| `max_wait_ms` | 非负整数；0 → M7 默认 2000 | 排队等待上限。直接叠加在 TTFT 上，因此不能大；太小则队列几乎不起作用。超时 → **503** |
| `retry_interval_ms` | 非负整数；0 → M7 默认 50 | 放行节流间隔。一次容量释放若唤醒全部等待者，它们会同时重新选点、同时失败——等于把后端的瞬时竞争搬进调度器 |
| `token_rate_per_instance` | 非负有限数；**0 表示不限制** | 每实例的 **Token 工作量**速率上限（Token/秒）。按 Token 而不是请求数计：一条 1024 Token 的请求与一条 32 Token 的请求对 decode 的占用差一个数量级 |
| `token_burst_per_instance` | 非负整数；0 → 按 `速率 × 1 秒` 推导 | Token 速率桶的容量（突发额度）。单次需求超过桶容量时按桶容量消耗，而不是永久拒绝 |

**校验规则（`Load` 阶段拒绝）**：容量、等待上限、放行间隔、突发额度一律拒绝负数；`long_reserved_share` 必须非负有限且 **< 1**（等于 1 会让长请求完全独占放行，与"短请求优先"的初衷正好相反）；`token_rate_per_instance` 必须非负有限。

**429 与 503 的分工（不是措辞问题，而是"已经发生了什么"）**：

| 情形 | 状态码 | 语义与处置 |
| --- | --- | --- |
| 等待队列已满 | **429** | 请求**根本没进队列**（网关侧等待位不够）→ 客户端退避后重试即可恢复 |
| 排队超过 `max_wait_ms` | **503** | 请求**排了队但等不到容量**（后端确实过载）→ 要扩容或降载 |


### 容量感知、网关准入与按档公平调度的配置字段（`routing.capacity` / `routing.admission` / `routing.fair_share`）

三段是 `routing` 下的三个新子结构，对应 M7 的三项改造：**容量感知评分**（第 7 项）、**真正的网关准入**（第 8 项）、**按「后端 × 输出长度档位」公平调度**（第 9 项）。机制、判据与算法见 `docs/interfaces/routing.md`，本文档只冻结字段、默认值与校验语义。

`routing.capacity`（消费模块 M7）：

**本段没有 `enabled` 键**——开关就是 `routing.strategy: capacity_aware` 本身。选 `weighted_cost` 或 `estimated_completion` 时，本段的参数**一次都不会被读到**（选点、成本分与候选集与改动前逐位一致）。

| 字段 | 取值与默认 | 0 的含义 |
| --- | --- | --- |
| `queue_weight` | 非负有限数 | 0 → M7 默认 1.0 |
| `token_weight` | 非负有限数 | 0 → M7 默认 1.0 |
| `target_tokens` | 非负有限数 | 0 → M7 默认 2048 |
| `kv_penalty_slope` | 非负有限数 | 0 → M7 默认 1.0。想表达"不惩罚"时请把 `kv_pressure_threshold` 也留 0（那时整条 KV 逻辑都不启用） |
| `kv_pressure_threshold` | 非负有限数（KV 使用率 0~1） | **0 = 不启用 KV 硬过滤**。这是**有意义的取值**，不是"未配置"：装配方对它**无条件原样传递**，因此不写这一项等于关闭硬过滤，而不是回落到 M7 的默认阈值 |
| `kv_pressure_exit_threshold` | 非负有限数（KV 使用率 0~1） | 0 → M7 默认 0.80。两个阈值**都 > 0** 时必须满足「恢复 < 进入」，否则迟滞失效 |
| `throughput_alpha` | 非负有限数且 **≤ 1** | 0 → M7 默认 0.2 |
| `throughput_ttl_ms` | 非负整数 | 0 → M7 默认 10000（"上一次有效吞吐"的保鲜期，无新样本时保留上一次有效值） |
| `min_throughput` | 非负有限数（Token/秒） | 0 → M7 默认 1.0（防止除零的物理下界） |
| `tie_epsilon` | 非负有限数 | **0 = 沿用 `routing.tie_epsilon`**（默认 0.02）；建议填 **0.002**（比基础阈值窄一个数量级，`work/capacity` 的量纲与归一化成本分不同） |

`kv_pressure_threshold` 与 `tie_epsilon` 的 0 都是**有意义的取值**，装配方必须原样传递，不能按"0 = 未配置"的惯例回落到默认值——那会把"显式关闭 KV 硬过滤"变成"用默认阈值"，把"沿用基础 tie 阈值"变成"用 0.002"。

`routing.admission`（消费模块 M7）：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。关闭时三项预算一次都不读，选点与错误码与引入本项之前逐位一致 |
| `default.max_inflight_requests` / `default.max_waiting_requests` / `default.max_inflight_tokens` / `default.max_decode_streams` | `int64`；必须非负 | 全部实例共用的**四项**预算（**在途请求数** / 等待中请求数 / 在途 Token 工作量 / 解码流槽位）。**单键为 0 = 该项不限制**，四项全 0 等于"开着但什么都不限"。① `max_inflight_requests` 与 `routing.max_concurrency_per_instance` 是同一个量（请求数），区别只在**作用域**：后者对全部实例生效且只有一个值，前者**按实例**声明。**为什么必须有按实例的版本**：两个后端能承受的并发差一个数量级是常态（本机 Mock 的 `tpotForCurrentLoad()` 在 `inflight ≤ 6` 时精确返回 tpot、从 7 起按 0.08/条放大 ⇒ "无放大"要求每台 ≤ 6，而全局上限 32 把放大区间 `[7,32]` 整个放开）。② 它的剔除记 `admission_gate_total{gate="capacity",dimension="inflight_requests"}`（M2 侧），与**全局** `max_concurrency_per_instance` 的剔除（同 `reason`、**不带** gate/dimension）**可分开数**——这是回答"是按实例的 6 条挡住了它还是全局的 32 条"的唯一依据 |
| `overrides` | `map[实例 ID]RoutingAdmissionBudget`（**四个键**同上，另加 `reserved_decode_slots_long`） | 按实例覆盖预算，**逐字段**覆盖 `default`：只写了 `max_decode_streams` 的实例不会因此丢掉 `default` 里的 Token 预算——那会让"我只改了一项"变成"另外两项被静默取消限制"。未列出的字段沿用 `default`。⚠️ **覆盖只在取值 > 0 时生效**：`overrides.<id>` 里写 0 表示"这一项沿用 `default`"，**不是**"这一项不限制"（"不限制"只在 `default` 上表达）——两者混淆会让一处笔误静默变成"限制照旧" |
| `fallback` | 字符串；缺省 `"off"`；取值 `off` / `p2c` / `least_pressure` | **全部候选都被准入门挡住**时的处置：`off` 不做回退（返回 M7 的 `ErrAllAtCapacity`，由网关等待队列接管：队列满 → 429 / 等待超时 → 503）；`p2c` 随机取两个被挡住的候选、放行压力较小者；`least_pressure` 放行压力最小者。后两者**绕过**准入门，也就是说**允许预算被超出**——是否付这个代价必须显式声明 |

`routing.fair_share`（消费模块 M7）：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。关闭时赤字计数一次都不读 |
| `quantum` | 非负有限数 | 每轮为每个候选桶补充的赤字额度基准。0 → M7 默认 1.0 |
| `instance_weights` | `map[实例 ID]float64`；缺省全 1.0（等分） | **按实例**的份额权重。权重对**所有档位一致地**缩放，因此"快节点多拿一些"与"各实例的档位构成一致"可以同时成立（例：`{mock-a: 1.75}` 表示 mock-a 在每个档位上拿 1.75/2.75 ≈ 64%）。**必须为正**：0 或负数在 `Load` 阶段即失败——权重 0 会让该实例永远拿不到放行机会，症状是"这台完全没有流量"，而配置看上去只是"权重小一点" |

**刻意没有按档位的权重**（`short_weight` 之类的键不存在）：单独缩放某一档会让该实例的档位构成偏离整体到达构成，而那正是本机制要消除的失真。按档权重属于 `routing.output_pools.weights`（它对每一档各自设权重），两者不是一回事。

**校验规则（`Load` 阶段拒绝，绝不静默回落）**：

- `routing.capacity` 的每个数值键必须**非负**（负数、`NaN`、`Inf` 一律拒绝），`throughput_ttl_ms` 不得为负，`throughput_alpha` 必须 **≤ 1**；
- KV 硬过滤的两个阈值**都 > 0** 时必须满足「恢复阈值 < 进入阈值」。配反了实例一旦被剔除就再也回不来（"回落到恢复阈值以下"在超过进入阈值时已经成立），等价于没有迟滞；
- `routing.admission` 的 `default` 与**每一条** `overrides` 的三项预算都不得为负；`overrides` 不得包含**空实例 ID**（空 ID 不匹配任何实例，等于把这段配置静默丢掉）；`fallback` 只能取 `""` / `off` / `p2c` / `least_pressure`；
- `routing.fair_share.quantum` 必须非负；`instance_weights` 的取值**必须 > 0**（0 与负数一律拒绝）、不得包含**空实例 ID**；
- `routing.strategy` 的白名单现在是 `""` / `weighted_cost` / `estimated_completion` / `capacity_aware`。

**校验与开关无关**：这三段的参数只在各自的开关打开时才被 M7 读到，但**无论开关是什么都做同一套校验**——一个配错的 KV 迟滞、一条负预算或一个非正的实例权重，不该等到切换策略时才暴露。

### 评分扩展项、动态并发、尾保护与放大守卫的配置字段（`routing.capacity` 扩展项 / `routing.adaptive` / `routing.tail_guard` / `routing.amplification_guard`）

**`routing.capacity` 的评分扩展项（M10）**——公式的完整形态见 `docs/interfaces/routing.md`：

```text
score = work / capacity × kv_pressure_penalty
      + beta  × p95_tpot_ms  / p95_tpot_normalize_ms
      + gamma × predicted_wait_ms / queue_wait_normalize_ms
      + uncertainty_weight × (1 − confidence)
```

| 字段 | 取值与默认 | 0 的含义 |
| --- | --- | --- |
| `beta_p95_tpot` | 非负有限数 | **0 = 关闭该项**（默认）。权重为 0 时该项贡献是**精确的 0** |
| `p95_tpot_normalize_ms` | 非负有限数 | 0 → M7 默认 50（与 `routing.tpot_normalize_ms` 同值） |
| `gamma_queue_wait` | 非负有限数 | **0 = 关闭该项**（默认） |
| `queue_wait_normalize_ms` | 非负有限数 | 0 → M7 默认 1000 |
| `uncertainty_weight` | 非负有限数 | **0 = 关闭该项**（默认）。它惩罚"我们不了解这个实例"（吞吐来源为 `last`/`cluster`/`min` 时） |

四项权重默认全为 0 ⇒ 不配置时公式退化成纯 `work/capacity × kv_penalty`，与引入扩展项之前逐位一致。

> ⚠️ **本轮之前这五个键在 M0 与 M12 完全缺失**（M7 的 `CapacityConfig` 有字段、`capacityScoreOf` 也读了它们，但**没有任何配置路径能设置**）⇒ 从配置**不可达**。本次补齐后它们才真正可配。默认值 0 保证了"不配 = 不影响 OFF 面"。

**`routing.adaptive`（AIMD 动态并发，消费模块 M7）**：

| 字段 | 取值与默认 | 0 的含义 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关。关闭时槽位恒等于配置预算 |
| `min_slots` / `max_slots` | 非负整数 | 0 → M7 默认 1 / 64。两者都 > 0 时上界不得小于下界（否则控制器无解，加载失败） |
| `initial_slots` | 非负整数 | 0 → 取 `min_slots` |
| `decrease_factor` | 非负有限数且 **< 1** | 0 → M7 默认 0.5。**等于 1 会在加载时失败**（"降"这一步不降） |
| `increase_step` | 非负整数 | 0 → M7 默认 1 |
| `cooldown_ms` | 非负整数 | 0 → M7 默认 5000 |
| `worsen_windows` | 非负整数 | 0 → M7 默认 3 |
| `baseline_tail_ms` | 非负有限数 | **0 = 未配置 → 用该实例自己的 `EWMATPOTMS`（自相对判据）**。这是**有意义的取值**，装配方无条件原样传递 |
| `baseline_tail_by_instance` | `map[实例 ID]float64` | 按实例的基线，优先级高于全局值。**必须逐后端给**（本机 Mock 的 OFF 面 P99 差 63%） |
| `target_utilization` | 非负有限数且 **≤ 1** | 0 → M7 默认 0.80。**仅诊断，不参与控制律**（见下） |
| `tail_alpha` | 非负有限数且 **≤ 1** | 0 → M7 默认 0.3 |

> ⚠️ **`target_utilization` 未闭环**：规范 §四 的"后端利用率约 75%~85%"**没有**被反向控制——控制器优化的是尾延迟、"利用率"是它的结果。这条如实登记为未闭环项，不得读作"该目标已实现"。

**`routing.tail_guard`（尾延迟保护，消费模块 M7）**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关 |
| `trigger_ratio` | 非负有限数 | 0 → M7 默认 0.85。**小于 1 是刻意的**（基线本身已是达标线） |
| `recovery_ratio` | 非负有限数 | 0 → M7 默认 0.70。**必须严格小于进入阈值的生效值**，否则加载失败（迟滞失效，进入后出不来） |
| `worsen_windows` | 非负整数 | 0 → M7 默认 3 |
| `hold_ms` | 非负整数 | 0 → M7 默认 10000 |

**`routing.amplification_guard`（放大守卫，消费模块 M7）**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `enabled` | 布尔；**缺省 false** | 总开关 |
| `knee_inflight` | 非负整数 | 0 → M7 默认 **6**（本机 Mock 的放大拐点：`inflight ≤ 6` 精确返回 tpot、从 7 起放大）。**同一个值还被 M2 的 `instance_inflight_above_knee_ratio` 使用**（一个键两处消费是刻意的：两处各有一个数字会让报告里的占比无法解释守卫为什么触发） |
| `trigger_ratio` | 非负有限数 | 0 → M7 默认 0.85（与尾保护同值） |
| `recovery_ratio` | 非负有限数 | 0 → M7 默认 0.70。同样必须严格小于进入阈值的生效值 |
| `worsen_windows` | 非负整数 | 0 → M7 默认 3 |
| `hold_ms` | 非负整数 | 0 → M7 默认 10000 |

**`routing.admission` 新增的第 4 个预算维度（长请求预留解码槽位）**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `default.reserved_decode_slots_long` / `overrides.<实例 ID>.reserved_decode_slots_long` | `int64`；必须非负 | 为 **long / xlong 档预留的解码槽位数**。> 0 且 `max_decode_streams` > 0 时：long/xlong 用满上限，**short/medium 的生效槽位 = 上限 − 本值**。**必须严格小于生效的 `max_decode_streams`**（否则短档额度变成 0 或负数 = 把短请求完全关掉），按**生效值**校验（覆盖表只写上限、保留数沿用 `default` 的组合也算） |

**`routing.queue` 等待调度键**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `aging_ms` | 非负整数 | **0 = 不启用**（默认）。长队列队首年龄达到该值即越过保底额度放行一次，并把 `longCredit` 归零。**必须小于 `max_wait_ms` 的生效值**（未写时生效值 2000），否则长请求在老化生效前先被等待超时拒绝，aging 静默失效 |
| `release_affinity_scan` | `0` 或 `2–64` 的整数，默认 `0` | 实例释放容量时的前缀亲和扫描窗口。`0` 关闭。窗口内候选须与队首有效档位相同，且原始档位不得高于队首。队首最多被跳过窗口大小减一次 |
| `max_redispatch_attempts` | 非负整数 | 一次入队内最多执行多少次"原子复检 + 选点 + 租约"。**0 = 未配置**（不是"0 次"）：生效值由 `ceil(max_wait_ms / retry_interval_ms) + 1` 推导（下限 3），因此复检额度**不会在声明窗口用完之前耗尽**。显式写下的值原样生效 ⇒ 写 3 逐位恢复"有效等待 ≈ 3 × retry_interval`"的旧行为。修复 D2 前该额度是**硬编码常数 3 且无配置键**（铁律 6 违规），实测 `max_wait_ms=4000` / `retry_interval_ms=50` 时请求在 **51–102 ms** 就被 503 |

**`routing.timing` 新增键（前缀收益单价的可估计性）**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `min_prompt_tokens_for_unit_rate` | 非负整数 | 逐请求 prefill 单价可估计所需的**最小未命中 prefill token 数**（`timings.prompt_n`）。**0 = 未配置**，由 M7 的 `DefaultMinPromptTokensForUnitRate`（**16**）接管。低于它时该样本的单价**不可用**（退化为聚合边际单价，再退化为"拒绝读数"）。依据是量纲而非调优：实测同机同模型 `prompt_n=1137` 时 0.5187 ms/token、`prompt_n=1` 时 22.956 ms/token，**相差 44 倍**——后者乘上命中量得到 `1139 × 22.956 = 26,147 ms`（诚实值 ≈ 590 ms），会让 `ratio ≥ 1` 几乎恒成立、撤销每一次前缀亲和打破 |

**`routing.progress` 新增键（M6 单位修正的兜底折算）**：

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `fallback_tokens_per_chunk` | 非负有限数 | **0 = 不做折算**（默认，与引入 M6 修正之前一致）。它是"输出块 → 输出 Token"的兜底系数，**只在拿不到流末 usage 时**用于把块口径的瞬时 TPOT 折算成 Token 口径；折算出来的值会被标记为折算值（见 `docs/interfaces/registry.md` 的 `InstantTPOTTokenDerived`）。负值在加载时失败 |

**校验规则（`Load` 阶段拒绝，绝不静默回落）**——本组新增的条目：

- `routing.amplification_guard` 的 `knee_inflight` / `worsen_windows` / `hold_ms` 不得为负，两个比例不得为负；进入与恢复阈值同时 > 0 时必须满足「恢复 < 进入」，只写了恢复阈值时按**生效值 0.85** 比较；
- `routing.adaptive` 与 `routing.tail_guard` 同样按生效值比较恢复/退出阈值；
- `routing.admission.*.reserved_decode_slots_long` 非负，且按生效值必须**小于**生效的 `max_decode_streams`；空实例 ID 仍然被拒绝；
- `routing.queue.aging_ms` 非负，且必须小于 `max_wait_ms` 的**生效值**（未写时 2000）；
- `routing.queue.max_redispatch_attempts` 非负（0 合法 = 未配置，生效值按 `max_wait_ms` / `retry_interval_ms` 的**生效值**推导）；
- `routing.timing.min_prompt_tokens_for_unit_rate` 非负（0 合法 = 未配置，由 M7 默认值 16 接管）；
- `routing.capacity` 的五个扩展项键全部非负（权重为负会把"尾延迟高"变成**奖励**，归一化参考为负会让整个加数项翻符号）；
- `routing.progress.fallback_tokens_per_chunk` 非负（0 合法）。

### 服务曲线与双预算的配置字段（`routing.service_curve`）

**本段没有 `enabled` 键**：总开关是 `routing.strategy`（新增取值 `service_curve`）。选
`weighted_cost` / `estimated_completion` / `capacity_aware` 时本段**一次都不会被读到**，
因此缺省配置的路由行为与引入它之前逐位一致。新增类型 `RoutingServiceCurveConf`。

| 字段 | 取值与默认 | 说明 |
| --- | --- | --- |
| `decode_load_mode` | `legacy`（缺省）/ `shadow` / `output_only` | 解码放大器的独立实验开关。缺省及 `legacy` 保留冻结历史输出占比 `completion/(prompt+completion)`、tokens-per-stream 与评分；`shadow` 对同一窗口观测一次写入历史/修正两份占比，只读记录新旧 backlog、tokens-per-stream、负载、放大系数和 TPOT 预测，不影响评分或训练；`output_only` 才选择修正占比和 `decode_backlog + expected_output`。后两者只允许在 `routing.strategy: service_curve` 下配置。输入仍用于 prefill、上下文容量、KV 与准入保护。 |
| `decode_exposure_training` | `false`（默认）/ `true` | 独立校准开关。`true` 时仅使用请求解码期间、至少覆盖 80% 的毫秒加权全部在途负载直方图拟合 TPOT 拐点与斜率，预测也使用同单位的预计在途请求数；缺失或过期样本不退回完成时快照。只允许配合 `routing.strategy: service_curve`，不影响 `weighted_cost`。 |
| `ttft_queue_mode` | `legacy`（缺省）/ `observed_shadow` / `observed` | `observed_shadow` 计算并记录在线观测 queue 曲线，但选路继续使用 legacy queue；`observed` 才把该曲线用于选路。两者的曲线只从已完成、有效、未过期的阶段 queue 样本按压力拟合；尚未同时观测到零等待和正等待区间时保留原 queue 回退并标低置信度。两者均使用阶段实测 Prefill，stage Prefill 未知时不记零成本。依赖 M13 可选阶段头，必须配合 `routing.strategy: service_curve`，不改解码负载公式。 |
| `window_samples` | 非负整数 | 每个 {后端 × 输出档位} 单元格保留的最近样本数。**0 = 未配置**，由 M7 `DefaultServiceCurveConfig()` 接管（64） |
| `window_ttl_ms` | **整数指针** | 样本保鲜期（毫秒）。**0 是合法取值：不过期**。用指针表达三态：不写这一项（`nil`）与显式 `0` 语义不同，用普通数值 + `> 0` 守卫会让"显式 0"永远到不了运行时 |
| `min_samples` | 非负整数 | 置信度门槛：低于它 ⇒ `ConfidenceLow`，为 0 ⇒ `ConfidenceInvalid`。0 = 未配置（8） |
| `knee_tolerance` | 非负有限数 | 拐点判据：TPOT 比该实例观测到的最低上界高出这个比例即越过拐点。0 = 未配置（0.10） |
| `knee_slope_default` | **浮点指针** | 样本不足时的放大斜率（每多一条流）。**0 是合法取值：不建模放大**。用指针表达三态，理由同 `window_ttl_ms` |
| `knee_fallback_streams` | 非负有限数 | 在线估计不可用时沿用的拐点并发。**0（缺省）= 复用 `routing.amplification_guard.knee_inflight`**（刻意复用：同一个系统里两个描述"从第几条流开始放大"的数会让占比无法解释） |
| `max_amplification` | 非负有限数 | 放大系数上限，**必须 ≥ 1**。0 = 未配置（4.0） |
| `ttft_budget_ratio` | 非负有限数 | TTFT 预算 = 该比例 × 按档 TTFT P99 基线，**必须 ≤ 1**。0 = 未配置（0.70） |
| `tpot_budget_ratio` | 非负有限数 | TPOT 预算 = 该比例 × 按档纯解码 TPOT P99 基线，**必须 ≤ 1**。0 = 未配置（0.80） |
| `gateway_dispatch_overhead_ms` | 非负有限数 | 网关派发固定开销（毫秒），计入 `predicted_ttft`。**0 = 不建模**（须由实测定标给出，没有实测就不该凭空填数） |
| `baseline_warmup_samples` | 非负整数 | 冻结按档基线所需的窗口样本数。0 = 未配置（32） |
| `tie_epsilon` | **浮点指针** | 比值量纲的 tie 阈值。**0（缺省）= 沿用 `routing.tie_epsilon`**。用指针表达三态，理由同 `window_ttl_ms` |
| `baseline_ttft_p99_ms` | `map[档位名]float64` | 按输出档位的 TTFT P99 基线（毫秒）。档位名只能取 `short` / `medium` / `long` / `xlong` |
| `baseline_pure_tpot_p99_ms` | `map[档位名]float64` | 按输出档位的纯 decode TPOT P99 基线（毫秒）。口径与访问日志 `tpot_pure_ms`、M2 `decode_tpot_p99_seconds` 一致 |

**新增常量与包级变量**：

| 名称 | 值 | 用途 |
| --- | --- | --- |
| `RoutingStrategyServiceCurve` | `"service_curve"` | `routing.strategy` 的第四个受控取值。**必须与 M7 的 `routing.StrategyServiceCurve` 逐字相同**（M0 按依赖方向不能 import M7），由 `cmd/gateway` 的装配单测守住 |
| `RoutingServiceCurveTierNames` | `["short","medium","long","xlong"]` | `baseline_*` 两个映射允许的档位名。**写错的档位名不会被任何候选读到**（M7 按档位名查表，查不到就退化成"这一档没有基线"，报告里只看到预算来源变化），因此加载即失败。与 M7 的 `OutputClass.String()` 的一致性同样由 `cmd/gateway` 的装配单测守住 |

**校验规则（`Load` 阶段拒绝，绝不静默回落）**——本组新增的条目：

- `knee_tolerance` / `gateway_dispatch_overhead_ms` / `max_amplification` / `ttft_budget_ratio` /
  `tpot_budget_ratio` / `knee_fallback_streams` 一律**非负有限**（拒绝负数、`NaN`、`Inf`）；
- `window_samples` / `min_samples` / `baseline_warmup_samples` 非负；
- 两个指针键（`window_ttl_ms` / `knee_slope_default` / `tie_epsilon`）只拒负数——**显式 0 合法**，
  与"没写"语义不同但都允许；
- `max_amplification` 配置时必须 **≥ 1**（小于 1 的"上限"会把放大变成缩小，方向反了）；
- 两个预算比例必须 **≤ 1**（超过 1 意味着允许比按档基线更慢，双预算会退化成"全部达标"）；
- `baseline_ttft_p99_ms` / `baseline_pure_tpot_p99_ms` 的**档位名必须在白名单内**，取值非负有限。
  档位名写错是**静默失效**（"这一档没有基线"与"没配这一档"不可区分），因此加载即失败；
- `routing.strategy` 白名单新增 `service_curve`。
- `decode_load_mode` 仅接受 `legacy` / `shadow` / `output_only`，非 `legacy` 模式要求 `routing.strategy: service_curve`。
- `ttft_queue_mode` 仅接受 `legacy` / `observed`，`observed` 要求 `routing.strategy: service_curve`。
- `decode_exposure_training: true` 要求 `routing.strategy: service_curve`；缺省关闭。

**校验与策略选择无关**：一个坏值不该因为"这一轮没选这个策略"就被放过去，否则它会在某次
实验里突然生效，而那时没人还记得它是错的（与 `routing.capacity` 段同一条口径）。

### 完成请求校准的 TTFT 尾保护（`routing.prediction_guard`）

该段默认关闭，支持 `routing.strategy: service_curve` 或 `weighted_cost`（含缺省策略）。`mode: shadow` 只记录估计、不改变选点；显式 `mode: enforce` 在服务曲线中把保守 TTFT 纳入现有预算与比值排序。
加权策略以既有请求路径 EWMA TTFT 为预测基准；enforce 仅在原成本 `tie_epsilon` 范围内，保留保守 TTFT 不超过该集合最佳有效值加 `uncertainty_ms` 的已校准候选。无实测、样本不足或信号过期的候选仍可选，成本、容量预留、完整回退集合及 DRR 规则不变。
显式配置 `weighted_cost_max_delta` 可放宽成本让步范围：只在该范围内有有效残差窗口的候选，其预测基准与保守 TTFT 的差异均超过 `uncertainty_ms` 时，enforce 才扩大本次 tie；同质节点、未知信号、shadow 或 0 值均保持原 tie 范围。陈旧的已校准节点空闲时仍可参与恢复探测；已经忙且历史保守 TTFT 超出新鲜候选范围时，暂不获得额外软偏好。容量回退仍可派发。
在让步范围内保留快节点后，仍按保留池最低原成本和原 `tie_epsilon` 选择；不扩大最终抽签阈值，以保留 TPOT、负载等成本项的优先级。
可选 `weighted_tpot_max_ratio` 和 `weighted_inflight_max` 同时约束该软偏好：先保留成本范围内首字接近最佳的节点，TPOT 预算再取该首字候选池内最低新鲜请求路径 EWMA TPOT × 配置比例；在途预算使用实时请求数加未提交租约，并为本请求留一个位置。没有可信 TPOT 时不把未知当成快或慢；首字候选池全部超过软预算时保留原首字池，再按原成本选择，避免退回首字慢的节点。它们不是原子准入上限，不替代已有租约，也不能保证端到端 P99。
enforce 不新增拒绝门，也不替换准入租约。若同一服务曲线 tie 集合中的保守 TTFT 差在 `uncertainty_ms` 内，只有当这些候选都有有效的 per-backend `fresh`/`last` 吞吐能力时，才按实测 Token/s 比例抽取；容量缺失/陈旧时保留确定性服务曲线选择。

| 字段 | 默认 | 含义 |
| --- | --- | --- |
| `enabled` | `false` | 独立总开关；关闭时不计算尾保护估计 |
| `mode` | `shadow` | `shadow` 或显式 `enforce` |
| `window_samples` | 0 → 256 | 每个 backend × 输出档位保留的残差样本上限（最大 4096） |
| `window_ttl_ms` | 0 → 900000 | 残差窗口的过期时间 |
| `min_samples` | 0 → 30 | 低于门槛时使用配置的保守回退误差 |
| `underestimate_quantile` | 0 → 0.90 | `actual TTFT - predicted TTFT` 的低估误差分位数；负残差在估计中按 0 处理 |
| `fallback_underestimate_ms` | 0 → 100 ms | 样本不足时加入的误差回退 |
| `stale_after_ms` | 0 → 5000 | 后端 TTFT 信号超过该年龄视为陈旧 |
| `stale_penalty_ms` | 0 → 50 ms | 陈旧或无效信号的附加惩罚 |
| `uncertainty_ms` | 0 → 25 ms | 判断 tie 中保守 TTFT 是否接近；shadow 打标，enforce 在服务曲线中按有效吞吐分配、在加权策略中缩小已校准 tie 集合 |
| `weighted_cost_max_delta` | 0 | 加权路由的最大成本让步分差；0 不扩大原 tie。正数只有在已校准尾延迟差超过不确定范围时生效，不影响 service_curve |
| `weighted_tpot_max_ratio` | 0 | 0 关闭；正值必须为有限数且 ≥1。enforce 的首字软偏好不优先选择新鲜 EWMA TPOT 超出相对预算的节点；信号新鲜度使用 `stale_after_ms` |
| `weighted_inflight_max` | 0 | 非负整数；正值时，当前有效在途达到该值的节点不获得首字额外软偏好；包含未提交预留，不是新的硬准入门 |

估计为 `predicted TTFT + 历史低估误差分位数 + 陈旧信号惩罚`。它是选点估计，不能解释成系统 P99。
实际残差只由已经完成且有有效实测 TTFT 与正预测值的后端请求写入；缓存回放/合并等待、缺失实际值或缺失预测都不补零。
参数校验使用零值默认收敛后的窗口与最小样本数，避免配置一个小窗口却隐式使用更大的默认样本门槛。当前这些非指针数值的零值表示“沿用默认值”；若后续需要显式关闭某项惩罚，应先增加可表达三态的配置，不把 0 偷换成第二套语义。
`config/config.prediction-guard-shadow-candidate.yaml` 是安全观测候选；`config/config.prediction-guard-enforce-candidate.yaml` 是显式受控路由候选样例，L3 关闭并列出两个本地 Mock endpoint。生产启用前须用目标容量信号做正确性/性能验收；回滚到 `mode: shadow` 或 `enabled: false`。

### 默认值收敛方法

配置到运行参数的转换统一由这些方法完成。**调用方必须用它们，不要自己读字段再补默认值**——否则默认值会散落多处并漂移。

| 方法 | 返回 | 默认值语义 |
| --- | --- | --- |
| `Validate() error` | 校验错误 | 由 `Load` 内部调用 |
| `RetrySettings()` | `(enabled, ratio, burst)` | enabled 默认 true，ratio 0.05，burst 非零（见下方语义坑） |
| `RateLimitSettings()` | `(enabled, idleTTL, overrides)` | enabled 默认 **false**；idleTTL 默认 10 分钟 |
| `PrefixOptions()` | `(enabled, ttl, maxInstances)` | 前缀亲和默认开启，每个前缀保留 2 个实例记录，TTL 默认 5 分钟。`block_runes` 省略时为 512，显式设为 0 时使用整段前缀。 |
| `BreakerSettings()` | `(failure, success, cooldown)` | 3 / 2 / 10s，与 `registry.DefaultBreakerConfig()` 一致 |
| `CollectorIntervals()` | `(health, metrics)` | 5s / 5s |
| `MetricsInterval()` | `time.Duration` | 5s |
| `Model(name)` | `(*ModelConfig, bool)` | 按对外模型名查找 |
| `APIKeySet()` | `map[string]struct{}` | 业务密钥集合 |
| `AdminKeySet()` | `map[string]struct{}` | 管理密钥集合 |
| `KeyTenantMap()` | `map[string]string` | 密钥 → 租户 |
| `RoutingStrategy()` | `string` | 生效的调度策略名。缺省/空串 → `RoutingStrategyWeightedCost` |

`retry.budget_burst` 的语义坑：**不能为 0**。低流量下 5% 的预算长期不足 1 个令牌，会让重试等于完全关闭——而恰恰是低流量时重试收益最确定。因此 `RetrySettings()` 对 0 值做了非零兜底。

### 常量

| 常量 | 值 | 用途 |
| --- | --- | --- |
| `DefaultUpstreamResponseHeaderTimeout` | 60s | M3 等待上游响应头的默认上限 |

### 文档标签 `cache.tags`

| 配置 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `false` | 开启请求标签与管理作废接口。启用 L3 时支持 `redis_stack` 或内存影子模式。 |
| `max_tags_per_request` | `16` | 请求头与请求体合计的标签数上限，去重前计数。 |
| `max_tag_length` | `128` | 单个标签去除首尾空白后的字节上限。 |
| `max_keys_per_tag` | `100000` | 各层每个租户标签的倒排成员上限，满额时跳过对应层新增写入。 |
| `invalid_policy` | `reject` | `reject` 返回 400，`ignore` 继续回源并跳过缓存。两者均记录固定的 `cache_tags_reason`。管理端始终严格校验。 |

数值省略或设为 `0` 时使用默认值。向同一租户缓存发请求的网关副本应使用相同的标签和存储配置。

### 跨模型级联 `routing.cascade`

`enabled` 默认 `false`。开启后应提供至少一条 `rules`。`entry_model` 在规则中唯一，可以使用已有模型名，也可以添加虚拟模型名。`fast_model` 和 `strong_model` 必须是 `models[]` 中两个不同的模型。启用规则后，运行时拓扑更新须保留这两个目标。修改级联规则需重启网关。

| 规则字段 | 默认值 | 说明 |
| --- | --- | --- |
| `complexity_threshold` | `0.55` | 范围 `(0, 1]`。分数达到阈值直达强模型。 |
| `long_prompt_tokens` | `2048` | 正整数。输入估算超过此值直达强模型。 |
| `escalate_on_tools` | `true` | 有工具声明或指定 `tool_choice` 时优先选择强模型。 |
| `escalate_on_low_confidence` | `true` | 开启小模型质量检查与提交前升级。 |
| `stream_prebuffer_chars` | `128` | 范围 `[0, 65536]`。以非空白 Unicode 字符计数。设为 `0` 时仅能在首个上游正文 byte 前升级。 |
| `refusal_patterns` | `[]` | 附加中英文拒答规则的 Go 正则。加载时编译。 |
| `fast_cost_per_1k_tokens` | `0` | 小模型每千输入与输出 token 的估算单价，取有限非负值。 |
| `strong_cost_per_1k_tokens` | `0` | 强模型对应单价，使用相同计价单位。 |
| `allow_header_override` | `true` | 允许 `X-RouteCache-Cascade: fast\|strong\|auto` 选择初始模型。 |

```yaml
routing:
  cascade:
    enabled: true
    rules:
      - entry_model: qwen-auto
        fast_model: qwen-7b
        strong_model: qwen-27b
        fast_cost_per_1k_tokens: 0.2
        strong_cost_per_1k_tokens: 1.0
```

## 禁止事项

1. **不得在 M0 里实现任何运行时行为。** 不调用网络、不起 goroutine、不做 I/O 之外的事情。判断标准：这个函数是否能在纯单元测试里同步返回？不能就说明放错了模块。
2. **不得返回部分可用的配置。** 任何一项校验失败就整体失败。带病运行比启动失败更难排查。
3. **不得关闭未知字段校验。** 拼错的配置键静默失效是本项目最危险的一类问题（例如把 `routing` 写成 `routeing`，调度参数全用默认值，压测结果无法解释）。
4. **不得在 config 包内写业务默认值之外的魔法数字。** 业务默认值属于各模块自己的 `Default*()` 构造器，M0 只负责把「配置里没写」翻译成「用默认值」。
5. **不得把相对路径补全逻辑放进 `Load`。** 路径解析是调用方（M12）的职责，规则见 `../governance/path-and-naming-standard.md`。

越界时应怎么办：如果发现需要一个 M0 没有的配置项，走铁律 4——在本文档「变更记录」登记需求，由 M0 增字段；不要在业务模块里硬编码，也不要新建一个旁路配置文件。

## 引擎 KV 事件配置

`prefix.kv_events.enabled` 默认关闭。启用时要求 `prefix.enabled` 生效，且 `prefix.block_runes` 为正数。模式默认 `sse`，可选 `push`。`reconnect_ms` 默认 250，范围 10–30,000。`stale_after_ms` 默认 5,000，范围 100–180,000。`max_confirmed_blocks` 默认 65,536，范围 1–65,536。三项填 0 使用默认值。后端端点可配置 `kv_events_url`。 [协议与示例](prefix.md#引擎-kv-事件)

## 变更记录

2026-11-26 PPU GPU 示例将 `fast_accept_cosine` 设为 0，在线 Embedding 超时设为 250 ms，启动探测延迟上限为 40 ms。CPU 兜底继续使用其独立资源约束。

2026-11-25 增加亲和队列软线和溢出边界的可选比例字段。

2026-11-25 L3 新增 overload_query_budget_ms 与 overload_sync_budget_ms，缺省零值关闭。

- 2026-11-25 增加 `routing.affinity_queue_spill`，允许对显著前缀复用设置轻度排队的绝对边界。

- 2026-11-24：增加加权成本的可选 `affinity_queue_soft_limit`。

- 2026-11-24：启用高余弦直出时允许配置更宽的重排长度范围。L3 检索与重排按 `cache.l3.breaker` 独立计票和冷却。

- 2026-11-24：新增 `routing.queue.release_affinity_scan`，默认关闭。

- 2026-11-22：增加重排在途文档上限、等价答案合并和画像 Embedding 批大小。Blueprint 使用轻量访问日志，并将画像容量设为 12,000，在线/同步/重排预算设为 340/350/185 ms。

- 2026-11-22：新增零值兼容的 `routing.prefill_burst_cost` 和 `cache.l3.stage1.fence_only`，Blueprint 显式启用。Blueprint 重排阶段预算设为 160 ms，总查询与同步预算沿用 300/310 ms。

2026-11-22 新增 Redis Stack 快速通道阈值。Blueprint 更新语义知识版本、KV 总容量和在线并发预算。

2026-11-22 工程化收口。启用 KV 水位须填写有效容量。Outlier 半开默认需要 3 次达标推理，慢节点新增绝对阈值和连续采集确认。Blueprint 在线 L3 查询和同步预算分别为 300 和 310 ms。

2026-11-16 v2：冻结完整查询容量字段及默认64；此前只读诊断中的“默认随MaxConcurrentQueries”是未采用的建议。

2026-11-16：新增缺省关闭的 L3 完整判定契约，细节见本页「L3 完整判定」；保留取消、依赖故障与有界资源保护。

2026-11-15：新增显式选择的 L3 首字延迟实验样例，复用 staged/overlap/sync_budget 配置；保留全局默认、查询并发与安全门槛，100ms 尚非已证明最优值。

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


2026-11-13：新增默认关闭的 answer_guard 配置冻结；限制响应字节、要求 enforce/complete_replay，内容证明范围由 M8 契约声明，不代替通用事实校验。

2026-11-12：新增 `reuse_shadow.mode`，空串与 shadow 只观察，显式 enforce 要求 cache/L3/reuse_shadow 全开启且 L3.mode=enforce；旧配置不改变实际放行，保留原预算与连接校验。

2026-11-12：新增默认关闭的 `cache.l3.reuse_shadow` 与 `EffectiveReuseShadow`。冻结总时限、响应大小、候选数、并发和每进程调用预留预算（HTTP 尝试不超过预留）；启用缺地址/模型或 L3 关闭即失败，错误脱敏。并发满槽零队列、不改变原缓存判定；样例显式关闭。M0 只加载/校验数据，无网络或 goroutine。

2026-11-11：新增缺省 false 的 `cache.read_only`；只读查询与正常可写导入分离，避免评估语料回流。

2026-11-11：新增可选 Qdrant 搜索宽度 `vector_store.hnsw_ef`，默认 0 保留旧请求行为；M12 原样传给 M8。

2026-11-11：文件与管理面共用 `NormalizeModels` 拓扑校验，拒绝含空片段分隔符 `#` 的 base URL（编码路径 `%23` 仍有效）；`Load` 拒绝相对路径及尾随 YAML 文档。新增 L3 响应大小和前缀总数/共享发布并发的非负配置预算，见对外接口。

2026-11-05：新增缺省关闭的独立S1-DG22配置与`EffectiveDecodeGuard()`；冻结参数、合法值和初始化口径见对外接口，本轮不重开S2。

- 2026-11-04：新增 execution_core=staged，消费真实 Stage1 进度协调派发；legacy/modular 默认及既有含义不变。
- 2026-11-04：新增 execution_core 的 legacy/modular 枚举、默认兼容和严格加载校验。

2026-11-01：新增 `cache.l3.suppress_ambiguous_writeback` 布尔契约及 M12 原样映射，缺省 `false`；仅抑制本请求最终 enforce low_margin MISS 的新语义写回入队。

2026-11-04：新增缺省关闭的 `cache.l3.overlap_upstream`，仅由 M11 编排消费；唯一上游、singleflight、实际取消工作与计数释放边界见上方契约。工程候选开关，不代表已测收益。

2026-10-14：新增非负 `server.http2_max_concurrent_streams`，0保持默认，供M12设置单连接流上限。

- 2026-10-13：增加默认关闭的加权首字保护 TPOT 比例预算与在途软上限；校验非有限、负数和 `(0,1)` TPOT 比例，旧配置行为不变。
- 2026-10-12：既有 `prediction_guard` 支持 `weighted_cost` 及缺省策略；保留既有字段默认值。其他策略启用时仍校验失败。
- 2026-10-12：新增默认 0 的 `weighted_cost_max_delta`，允许观测到明显尾延迟差后有限放宽成本 tie，拒绝负数及非有限值；旧配置不扩大选择范围。

2026-10-12：新增可选`cache.l3.vector_store.search_concurrency`，负数及非Qdrant正值加载失败；0/缺省保持既有共享依赖闸门，正数启用独立密集检索池。M12原样映射，M8执行有界等待/取消/QueryBudget；模型并发保持原配置，两池总并发可为两项上限之和。


| 2026-10-08 | 冻结 `upstream.max_idle_conns` / `max_idle_conns_per_host`（整数）：0/缺省沿用 M3 的 512/64，正数指定全局/单主机空闲连接预算，负数加载失败。不限制活动连接；M12 传给 `NewHTTPAdapterWithPool`。不改变响应头超时和流式总时长。 |

| 2026-10-01 | `routing.service_curve.decode_load_mode` 新增独立解码负载实验开关：空 / `legacy` 使用冻结历史占比与评分；`shadow` 单次写入观测并只读对照历史与修正口径；`output_only` 由 M7 在显式启用后选择修正占比与输出负载公式。`shadow` / `output_only` 要求 service_curve 策略。默认未配置即关闭。 |
| 2026-11-22 | 增加 Reranker 最小 RPC 剩余预算。Blueprint 延长流式启动和路由容量等待窗口。 |
| 2026-10-02 | 新增 `routing.service_curve.ttft_queue_mode`（缺省 `legacy`，可选 `observed`）。Observed 以完成请求阶段头训练独立 queue/Prefill 模型；要求 `strategy=service_curve`；不改解码预测公式和生产默认。 |
| 2026-10-01 | 保持 `legacy` 兼容冻结源码：新增窗口样本同时存储历史与修正输出占比；通过 `decode_load_mode` 决定有效 `InflightOutputTokens` 与 tokens-per-stream。配置样例默认值不变。 |

| 日期 | 变更 |
| --- | --- |
| 2026-11-28 | v3-3 增加模型端点角色、物理 PD 配置及 SLO Prefill 扣减。两个功能缺省关闭。 |
| 2026-10-02 | **`cache.l2` 新增四个 Redis 连接参数键（消费模块 M8），修复铁律 6 违规。** ① **缺陷**：`internal/cache/store_redis.go` 里 `dialTimeout = 2s` / `readTimeout = 500ms` / `TTL = 30min` / `PoolSize = 64` / `MinIdleConns = 2` 全是硬编码兜底，而 `cache.l2` 只有 `redis_addr` / `redis_password` / `redis_db` 三个键 ⇒ **这些值没有任何配置入口**。② **新增四键**：`redis_pool_size`（0 → 64）、`redis_min_idle_conns`（0 → 2）、`redis_dial_timeout_ms`（0 → 2000）、`redis_read_timeout_ms`（0 → 500，**写超时与之同值，不可单独配置**）。**TTL 不重复加键**——既有 `ttl_seconds` 已覆盖。③ **零值语义与既有约定一致**：四键一律 **0 / 缺省 = 未配置**，由 M8 的兜底接管；**负数是非法值，加载即失败**。④ **关键不可回退项**：不写这四个键的旧配置，行为与改动前逐位一致（默认仍是 64 / 2 / 2s / 500ms / 30min）。⑤ **`Validate`**：在既有「`driver=redis` 必须配 `redis_addr`」校验**之后**追加四项负数检查，**既有校验一字未改**；`redis_addr` / `redis_password` / `redis_db` 三个既有键的名字与语义均未动。⑥ **本文档补记**：`cache.l2` 此前在本文档**没有任何小节**（连既有的三个键也未登记），本次一并补齐「对外接口」小节，其中既有键逐条标注「既有键，语义未改动」以便与新增键区分。⑦ `config/config.example.yaml` 的 `cache.l2` 段补齐四键的注释骨架（默认按注释保留，显式写出值才生效）。⑧ **新增单测** `internal/config/l2_redis_tuning_test.go`（不写新键 == 0 / 写了新键 == 配置值 / 四个键负数各自加载失败）。**需要 M12 配合**：把四键映射到 `cache.RedisStoreOptions` 是装配职责，见 `docs/interfaces/gateway.md`。**验证（2026-10-02 复核）**：`go build ./...` 退出 0；`go vet ./internal/config/ ./internal/cache/ ./cmd/gateway/` 退出 0；`go test -count=1 ./internal/config/ ./internal/cache/` 两个包均 `ok`、退出码 0——复核当次输出的用时为 `ok maas-smart-gateway/internal/config 1.607s` 与 `ok maas-smart-gateway/internal/cache 26.445s`（单测耗时随机器负载波动，仅作复核凭据，不作性能指标）。 |
| 2026-10-02 | **`server` 新增 `max_request_body_bytes`（消费模块 M11），修复铁律 6 违规。** ① **缺陷**：M11 的请求体上限写死 8 MiB（`defaultMaxRequestBody`），没有任何配置入口。② **新增一键**：**0 / 缺省 = 未配置** → M11 回落 8 MiB（`8 << 20`）；**负数是非法值，加载即失败**（`Validate` 在既有 `listen` 检查之后追加一项负数检查，**既有校验一字未改**）。③ **不改默认行为**：不写该键的旧配置上限仍是 8 MiB，对外错误码 `request_too_large` 与 HTTP 400 未动。④ **`config/config.example.yaml`** 的 `server` 段补齐注释骨架（默认按注释保留，显式写出值才生效），并同步修正该段「ServerConfig 只有 listen 与 read_header_timeout_ms」的旧表述。⑤ **新增单测** `internal/config/server_body_limit_test.go`（不写 == 0 / 写了 == 配置值 / 负数加载失败且错误文案含键名）。**验证（2026-10-02 复核）**：`go test -count=1 ./internal/config/ ./internal/api/` 两包均 `ok`、退出码 0；`go build ./...` 退出 0。 |
| 2026-09-30 | 新增 `cache.singleflight` delivery/resource 配置，默认 `complete_replay`；显式 `live_fanout` 时使用固定的 journal、subscriber、queue、flight 和 write-timeout 上限。 |
| 2026-09-27 | **需求登记（低优先级，按铁律 4 由 M11 提出，M0 未改任何字段）：聚合边际 prefill 单价需要 M0 键 + M12 装配；但它在当前负载上仍会是空的。** ① **要什么**：M7 的 `routing.TimingPolicy` 有 `AggregateUnitMS` / `AggregateSamples` 两个字段（**M0 目前没有任何键对应它们**，见 `docs/interfaces/routing.md` 的「待办」第 1 条），其用途是：当逐请求边际单价不可估计（`prompt_n` 低于 `routing.timing.min_prompt_tokens_for_unit_rate`，默认 16）时，回落到一个**聚合**边际单价。② **触发条件（不满足就别加）**：需要它的场景是 **prefill 未命中的负载**、或需要对真机 prefill 定价；在"前缀缓存已热"的负载上它**注定为空**——实测（llama.cpp `127.0.0.1:9101`，命中率 ~99.95%）稳态下每个请求都是 `prompt_n=1`，而聚合单价同样要求存在 `prompt_n ≥ 下限` 的样本 ⇒ **补上键与装配线之后读数依然是 `unavailable`**。因此**不得**把它当成"缺一个配置键"来补：为一个注定为空的量新增字段属于"只增加字段"。③ **量纲理由（这条比"取不到值"重要）**：`saved_prefill_ms = cache_n × prompt_ms / prompt_n`，在 `prompt_n → 1` 时 `prompt_ms` 几乎全是每请求固定开销，该乘式失去意义——实测给出 `26,147 ms` / `56,761 ms` 的"省下的 prefill"，而诚实值只有 `prompt_ms`（23–30 ms），放大约**三个数量级**。因此下限不是保守取值，而是唯一正确取值；**宁可让读数缺席，也不得让它带着放大三个数量级的数生效**。④ **现状（已声明，不是待办）**：`prefix_saving_ms` / `prefix_saving_ratio_valid` 在当前负载上恒为 `unavailable`，打破行为只由 `affinity_override.break_ratio` 等层决定；**任何"亲和收益"结论都不得引用 `prefix_saving_ms`**。详见 `docs/interfaces/api.md` 的「前缀命中收益」小节与 `tools/l3/_b14/FIXES-M11.md` §8.3。⑤ **M0 侧本次一字未改**（`routing.timing.min_prompt_tokens_for_unit_rate` 已由 M0 提供并由 M12 装配，本登记**不**要求新增键）。 |
| 2026-09-27 | **`cache.l3.min_stage2_budget_ms` 由 `int` 改为 `*int`（缺陷 C-1：0 被静默吞掉）。** ① **问题**：该键的 **0 是合法且有明确语义的运行取值**——M8 的 `normalizeSemanticTuning` **特意用 `< 0` 而不是 `<= 0`** 收敛它（其余准入键一律 `<= 0`），`admitStage2` 也正用 `> 0` 判断 ⇒ **0 = 不做预算门**。但用普通 `int` 时"不写"与"写了 0"都是 `0`，M12 装配后两者都变成 M8 默认的 20ms ⇒ **"关掉预算门"这个合法运行点无法从 YAML 表达**。② **处置**：字段改为 `*int`，三态语义写进字段注释——`nil` = 未配置（M12 写 M8 默认 20ms，门开着）、`&0` = 显式关闭预算门、`&n>0` = 门槛 n 毫秒。`Validate` 相应调整：该键**从非负表移出**单独校验（只拒负数，显式 0 合法），跨字段约束"必须小于 `query_budget_ms`"改为**只在显式配置且为正时**生效（`&0` 是"关掉这道门"，与"门槛 ≥ 预算"不是一回事）。③ **范围**：**只改这一个键**。其余 12 个准入键的 0 在各自语义里就是"未配置"，改成指针会改掉既有语义，因此不动（单测 `TestOnlyMinStage2BudgetUsesPointerPresence` 钉住）。④ **未修复项（登记）**：没有办法表达"未配置 = 关闭"——那需要另立一个显式开关键，属独立决定。⑤ `config/config.example.yaml` 在该键上方补了三态说明。⑥ **测试**：`internal/config` 新增 `TestSemanticMinStage2BudgetExplicitZeroIsLegal`，`cmd/gateway` 新增 `TestMinStage2BudgetDistinguishesAbsentFromExplicitZero`（**回归判据本体**：不写 20ms 与显式 0 **必须不同**）。**未改动其余任何字段名、默认值或校验语义**。 |
| 2026-09-27 | **M0 字段冻结：`cache.l3` 新增 13 个键（L3 两阶段与准入），并调整 3 个既有键的值 —— 本次冻结先于 M8 使用（`docs/INTERFACES.md`「并行开发前置门禁」）。** ① 新增 `cache.l3.stage1`（第一阶段，纯本地候选规划，消费模块 M8）：`enabled`（**布尔指针，缺省 = 采用 M8 默认的开启**，显式 `false` = 单阶段消融基线）、`local_budget_us`（0 → 2000）、`index_refresh_ms`（0 → 30000）、`index_max_entries`（0 → 沿用 `max_entries`）、`posting_fanout`（0 → 64）、`repeat_miss_ttl_ms`（**0 = 关闭，默认**）、`repeat_miss_capacity`（0 → 4096）。新增类型 `SemanticStage1Config`。② 新增 `cache.l3` 的四个准入键：`max_concurrent_queries`（0 → 16）、`acquire_timeout_ms`（0 → 2）、`min_stage2_budget_ms`（0 → 20）、`fp_sample_capacity`（0 → 64）。③ 新增 `cache.l3.breaker`：`failure_threshold`（0 → 5）、`open_ms`（0 → 3000）。新增类型 `SemanticBreakerConfig`。④ **三个既有键改值（依据：安全门禁的硬门槛是「L3 查询 P95 ≤ 50 ms」，预算必须小于它）**：`cache.l3.query_budget_ms` **3000 → 45**（`config.dev.yaml`）、`cache.l3.embedding.timeout_ms` **3000 → 15** 与 `cache.l3.reranker.timeout_ms` **3000 → 25**（同上）；`config.example.yaml` 生产样例同步由 80 / 50 / 50 收紧为 45 / 15 / 25（同一依据：80 > 50 会让预算内的慢查询直接被门禁判 FAIL）。**未改动任何既有字段名、既有默认值或既有校验语义**；13 个新键全部以 0 表示「未配置」，由 M8 的 `Default*()` 接管，因此未被 M12 映射前它们不被读取。⑤ **`Validate` 新增校验**：12 个数值键一律非负（拒绝负值）；三条**跨字段**约束（全部只在显式配置该键时生效）——`min_stage2_budget_ms` 必须严格小于 `query_budget_ms`（配反会让第二阶段被预算门永远跳过，L3 一次都不执行，而统计上与「判定为不命中」无法区分）、`acquire_timeout_ms` 必须严格小于 `query_budget_ms`、`index_refresh_ms` 必须严格小于 `ttl_seconds × 1000`（否则用可能已过期的索引判「确定无候选」）。校验与 `cache.l3.enabled` 开关无关。⑥ `config/config.example.yaml` 补齐 13 个键的默认值骨架并附语义说明。⑦ **新增单测** `internal/config/semantic_stage1_config_test.go`（缺省零值 / 指针语义两端 / 13 键逐字段解析 / 12 键负数拒绝 / 三条跨字段约束拒绝 / 边界值接受）。**需要 M12 配合**：把上述键映射到 `cache.SemanticOptions.Stage1` / `.Tuning`（含 `*bool` 直传）是装配职责，见 `docs/interfaces/gateway.md`。 |
| 2026-09-27 | **新增调度策略 `service_curve` 与其参数段 `routing.service_curve`（消费模块 M7）。** ① 新增策略常量 `RoutingStrategyServiceCurve = "service_curve"`（**必须与 M7 的 `routing.StrategyServiceCurve` 逐字相同**；M0 按依赖方向不能 import M7，一致性由 `cmd/gateway` 的装配单测守住），并加入 `Validate` 的 `switch c.Routing.Strategy` 白名单与错误消息的可选值列表。**此前该取值被加载即拒绝**（`启动失败: routing.strategy 取值非法`），于是 M7 的服务曲线子系统在生产里**测量但不决策**：`weighted_cost` 下流式收尾照常上报观测、`?explain=` 的 `service_curve.cells` 是真实数据，而"按预测耗时与按档预算选点"的那半段（`serviceCurveChoose` / 双预算推导）**完全不可达**——属于"实现了但配不上"的一类缺陷。② 新增类型 `RoutingServiceCurveConf` 与 `RoutingConfig.ServiceCurve`，**本段没有 `enabled` 键**：总开关是 `routing.strategy` 本身（与 `routing.capacity` 同一约定）。14 个字段：`window_samples`（0 → 64）、`window_ttl_ms`（**整数指针，0 = 不过期**）、`min_samples`（0 → 8）、`knee_tolerance`（0 → 0.10）、`knee_slope_default`（**浮点指针，0 = 不建模放大**）、`knee_fallback_streams`（0 = 复用 `routing.amplification_guard.knee_inflight`）、`max_amplification`（0 → 4.0）、`ttft_budget_ratio`（0 → 0.70）、`tpot_budget_ratio`（0 → 0.80）、`gateway_dispatch_overhead_ms`（**0 = 不建模**）、`baseline_warmup_samples`（0 → 32）、`tie_epsilon`（**浮点指针，0 = 沿用 `routing.tie_epsilon`**）、`baseline_ttft_p99_ms` / `baseline_pure_tpot_p99_ms`（`map[档位名]float64`）。**三个指针键的理由**：M7 的 `normalizeServiceCurveConfig` 对这三个字段用 `< 0` 判据（即**它自己声明 0 是合法取值**），而其余字段用 `<= 0`。若这里用普通数值 + `> 0` 守卫，"显式 0"永远到不了运行时；若无条件赋值，"没写"会被写成 0 而 M7 声明的默认值不可达——两种写法都制造"配置项看起来生效、实际被零值吃掉"。③ 新增包级变量 `RoutingServiceCurveTierNames = ["short","medium","long","xlong"]`：两个 `baseline_*` 映射按档位名查表，**写错的档位名不会被任何候选读到**（静默退化成"这一档没有基线"），因此用白名单加载即失败；与 M7 `OutputClass.String()` 的一致性由 M12 装配单测守住（跨模块常量对应关系集中在组合根）。④ **`Validate` 新增校验**：六个比例/斜率/开销量非负有限（拒绝 `NaN`/`Inf`）、三个样本数门槛非负、三个指针键只拒负数（显式 0 合法）、`max_amplification ≥ 1`、两个预算比例 `≤ 1`、两个基线映射的档位名必须在白名单内且取值非负有限。**校验与策略选择无关**。⑤ `config/config.example.yaml` 新增 `routing.service_curve` 段（14 个键的默认值骨架 + 三个指针键的语义说明 + 档位名白名单），并在 `routing.strategy` 的取值清单里补上 `service_curve`。**需要 M12 配合**：把本段映射到 `routing.Config.ServiceCurve` 是装配职责，见 `docs/interfaces/gateway.md`。**未改动任何既有字段名、既有默认值或既有校验语义**；本段缺省时一次都不会被读到，因此既有配置的路由行为逐位不变。 |
| 2026-09-26 | **`routing` 新增 `capacity`（容量感知评分，消费模块 M7）/ `admission`（真正的网关准入，消费模块 M7）/ `fair_share`（按后端 × 输出档位公平调度，消费模块 M7）三个子结构，并新增策略常量 `RoutingStrategyCapacityAware = "capacity_aware"`**。① `routing.capacity`：`queue_weight` / `token_weight` / `target_tokens` / `kv_penalty_slope` / `kv_pressure_exit_threshold` / `throughput_alpha` / `throughput_ttl_ms` / `min_throughput`（0 → M7 默认 1.0 / 1.0 / 2048 / 1.0 / 0.80 / 0.2 / 10000 / 1.0），外加两个 0 有意义的键——`kv_pressure_threshold`（**0 = 不启用 KV 硬过滤**）与 `tie_epsilon`（**0 = 沿用 `routing.tie_epsilon`**，建议 0.002）。**本段刻意没有 `enabled`**：开关就是 `routing.strategy`，不选 `capacity_aware` 时本段一次都不会被读到。新增类型 `RoutingCapacityConf`。② `routing.admission`：`enabled`（**缺省 false**）、`default`（`RoutingAdmissionBudget` 三项预算，单键 0 = 该项不限制）、`overrides`（`map[实例 ID]RoutingAdmissionBudget`，**逐字段**覆盖 `default`——只写一项的实例不会因此丢掉另外两项的限制）、`fallback`（缺省 `off`，可选 `p2c` / `least_pressure`，后两者**绕过**准入门、允许预算被超出）。新增类型 `RoutingAdmissionConf` / `RoutingAdmissionBudget`。③ `routing.fair_share`：`enabled`（**缺省 false**）、`quantum`（0 → M7 默认 1.0）、`instance_weights`（**按实例**的份额权重，缺省全 1.0 = 等分，对**所有档位一致地**缩放，因此"快节点多拿一些"与"各实例档位构成一致"可同时成立）。新增类型 `RoutingFairShareConf`。**刻意没有按档位的权重**（`short_weight` 等键不存在）：按档加权会让该实例的档位构成偏离整体到达构成，而那正是本机制要消除的失真。④ **`Validate` 新增校验（全部为加载即失败）**：`routing.capacity` 每个数值键非负（拒绝负数 / `NaN` / `Inf`）、`throughput_ttl_ms` 非负、`throughput_alpha ≤ 1`、KV 两个阈值都 > 0 时「恢复 < 进入」；`routing.admission` 的 `default` 与每一条 `overrides` 三项预算非负、`overrides` 不含空实例 ID、`fallback` ∈ `""` / `off` / `p2c` / `least_pressure`；`routing.fair_share.quantum` 非负、`instance_weights` 取值必须 **> 0**（0 与负数拒绝）且不含空实例 ID；`routing.strategy` 白名单新增 `capacity_aware`。**校验与开关无关**（配错的 KV 迟滞或负预算不该等到切换策略时才暴露）。**未改动任何既有字段、默认值或校验语义**；三段缺省关闭（`capacity` 段缺省不会被读到），路由行为与引入它们之前逐位一致（M7 有回归测试守着）。 |
| 2026-09-25 | **`routing` 新增 `affinity_override`（动态覆盖前缀亲和，消费模块 M7）与 `queue`（网关排队与背压，消费模块 M7）**。① `affinity_override`：`enabled`（**缺省 false**）、`reduce_ratio` / `break_ratio`（0 → M7 默认 1.2 / 1.5）、`floor_factor`（0 → M7 默认 0.2）、`break_on_overload`（**布尔指针，缺省 true**）。新增类型 `RoutingAffinityOverrideConf` 与两个默认常量 `DefaultAffinityReduceRatio` / `DefaultAffinityBreakRatio`。**`Validate` 新增三项校验**：两个倍数阈值按生效值必须满足 `break > reduce`（配反会让降权区间为空、亲和系数退化成布尔值）、`floor_factor ≤ 1`、三项一律拒绝负数 / `NaN` / `Inf`。`break_on_overload` 采用指针语义：缺失表示"采用 M7 的默认 true"，显式 `false` 才关闭——用普通 `bool` 会让"没写"与"显式关闭"无法区分，而本字段默认值是 true。② `queue`：`enabled`（**缺省 false**）、`short_capacity` / `long_capacity`（0 → M7 默认 256 / 64）、`long_reserved_share`（0 → 0.2，必须 < 1）、`max_wait_ms`（0 → 2000）、`retry_interval_ms`（0 → 50）、`token_rate_per_instance`（**0 = 不限制**）、`token_burst_per_instance`（0 → 按速率 × 1 秒推导）。新增类型 `RoutingQueueConf`。**`Validate` 新增三项校验**：容量 / 等待上限 / 放行间隔 / 突发额度拒绝负数、`long_reserved_share` 必须 < 1、`token_rate_per_instance` 必须非负有限。**未改动任何既有字段、默认值或校验语义**；两段都缺省关闭，路由行为与引入它们之前逐位一致（M7 有 `math.Float64bits` 回归测试守着）。`config/config.example.yaml` 已补齐两段的默认值骨架（开关写 false，并附开启后的语义说明）。 |
| 2026-09-25 | **`routing` 新增 `output_pools`（长短请求分池，消费模块 M7）**：`enabled`（**缺省 false**）、`short_max_tokens` / `medium_max_tokens` / `xlong_min_tokens`（0 → M7 默认 128 / 256 / 1024）、`weights.short` / `weights.medium` / `weights.long` / `weights.xlong`（**可空指针**，nil = 该档沿用 `routing.weights`；用值类型会让"只配了短档"变成"其余三档被静默清空"）、`xlong.endpoints`（超长档专属实例池，空 = 不限制）、`xlong.token_budget_per_instance`（超长档严格 Token 配额，0 = 沿用 `overload.token_budget_per_instance`）。新增类型 `RoutingOutputPoolConf` / `RoutingOutputPoolWeights` / `RoutingXLongConf` 与三个阈值默认常量（`DefaultOutputPoolShortMaxTokens` / `DefaultOutputPoolMediumMaxTokens` / `DefaultOutputPoolXLongMinTokens`）。**`Validate` 新增四项校验**：三个阈值按生效值必须**严格递增**（配反或配成相等会让某档区间为空、该档永远取不到请求）、四档权重各字段非负有限（NaN/Inf/负数拒绝）、超长档配额非负、`xlong.endpoints` 不含空条目（空条目不匹配任何实例，等于把超长档全部剔除）。**未改动任何既有字段、默认值或校验语义**；未配置时 `enabled` 为 false，路由行为与引入分池之前逐位一致（M7 有回归测试守着）。档位名 `short`/`medium`/`long`/`xlong` 与 M14 `loadgen -length-mix` 的档位表同名同义（96/192/384/1024）。 |
| 2026-09-25 | **新增「剩余 Token 工作量 / 预计完成时间 / 三级过载门」的配置字段**：`routing.strategy`（缺省 `weighted_cost`，新增 `estimated_completion`，非法值加载即失败）；`routing.estimate`（`decode_capacity` / `default_output_tokens` / `max_tokens_scan_bytes`，0 = 未配置由 M7 `DefaultConfig()` 接管，默认 4 / 256 / 262144）；`routing.overload`（`enabled` **缺省 false**、`token_budget_per_instance`、`enter_ratio`/`exit_ratio`、`congest_enter_ratio`/`congest_exit_ratio`、`congested_max_output_tokens`、`decode_queue_threshold`、`tpot_median_ratio`/`tpot_median_exit_ratio`、`tpot_worsen_windows`、`kv_cache_threshold`/`kv_cache_exit_ratio`，0 = 未配置由 `routing.DefaultOverloadConfig()` 接管）；`routing.progress`（`chunk_interval` / `interval_ms` / `instant_alpha` / `tpot_window`，0 = 未配置由 M11 / M4 的默认值接管）；新增常量 `RoutingStrategyWeightedCost` / `RoutingStrategyEstimatedCompletion` 与默认值收敛方法 `RoutingStrategy()`。`Validate` 同步拒绝负值、NaN/Inf、非法策略名，并**拒绝"恢复阈值 ≥ 进入阈值"的迟滞配置**（配反会让状态机每次判定都翻转，等价于没有迟滞）。**未改动任何既有字段、默认值或严格校验语义**。 |
| 2026-09-25 | **新增 decode 负载感知（TPOT 感知路由）字段**：`routing.weights` 增加 `tpot` / `decode_queue` / `decode_tokens` / `long_request`（默认全 0 = 关闭，消费模块 M7）；`routing` 增加 `tpot_normalize_ms` / `decode_queue_normalize` / `decode_tokens_normalize`（0 = 未配置，由 M7 `DefaultConfig()` 接管，默认 50 / 16 / 2048）；`collector` 增加 `long_output_tokens`（0 = 未配置，由 M4 `DefaultLongOutputTokens` 接管，默认 256）。`Validate` 同步拒绝负值与 NaN/Inf。**未改动任何既有字段、默认值或严格校验语义**；`config/config.example.yaml` 保持与代码默认值一致（新增四项权重写 0），`config/config.dev.yaml` 显式开启并给出建议权重。 |
| 2026-09-25 | **`collector` 新增 `metrics_label_filters`**（消费模块 M5）：覆盖 `vllm:*` 指标的标签过滤口径，条目形如 `model_name=mock`，特殊条目 `*` 表示不过滤；**空（默认）时行为与改动前逐字节一致**（`model_name = backend_model`）。`Validate` 拒绝空条目与格式非法条目。用途是修「后端标签值与 `backend_model` 不一致 → 每一条样本被静默筛掉 → 四个实例 gauge 全不出现」这类环境问题，而无需改代码或改后端。**未改动任何既有字段、默认值或校验语义。** |
| 2026-10-30 | **新增样例 `config/config.review.yaml`（评审演示配置，M0 侧只新增文件，未改任何字段、默认值或校验语义）**：`cache.l3.enabled: false` 且**不引用任何 `ROUTECACHE_L3_*` 占位符**，因此加载时不解析任何 L3 必填变量（`Load` 的既有语义不变：引用了未设置的变量仍然失败）；后端地址与 L2 驱动改用 `${ROUTECACHE_REVIEW_*:-默认}` 占位符，默认值分别是 Compose 服务名与 `redis`，符合 M0 既有的「占位符在校验前展开」语义；演示密钥为占位值。**未新增配置字段、未放宽校验、未改动 `config.example.yaml` / `config.docker.yaml` / `config.dev.yaml`。** |
| 2026-09-24 | `config.dev.yaml` 的 L3 改为本机 Enforce 默认开启，固定指向本机 Qdrant、Embedding 与 Reranker；开发 CPU 模型采用 `threshold=0.55` / `margin=0.05` 便于验证命中。依赖由 `deploy/docker-compose.yml` 的 `l3` profile 提供，缺少时网关仍在监听前严格失败。CPU 本机配置仅用于正确性验证，不作为性能成绩环境。 |
| 2026-09-23 | 正式配置样例改为默认启用 L3 enforce，并以无默认值环境变量强制提供知识版本、Embedding、Qdrant、重排依赖；Docker Compose 在启动前校验这些变量。离线开发配置可显式关闭，避免没有语义基础设施的本地单测环境伪装成上线环境。 |
| 2026-09-23 | M8 已接入既有 `cache.l3` 契约；本模块字段、默认关闭与严格校验语义不变。 |
| 2026-09-23 | 冻结 `cache.l3`（ECHO-32）的开关、shadow/enforce 模式、知识版本边界、32K 分块、Dense/BM25/RRF/重排候选数、预算与容量、四项证据分数、Embedding/Qdrant/重排服务配置及严格校验。默认关闭；L3 实现、指标、接入与装配由相应模块依据此契约并行完成。环境变量展开支持 `${VAR:-}` 的安全空默认值，供默认关闭的可选凭据使用。 |
| 2026-09-23 | 真机样例中的模型路径占位符改用 YAML 单引号，保证 Windows 绝对路径的反斜杠在展开后不会触发 YAML 转义错误；新增回归测试。 |
| 2026-09-23 | 配置冻结前补齐 `endpoints[].id` 的全局唯一性校验，并新增跨模型重复 ID 的回归测试；当前字段、默认值、严格校验语义与全部 YAML 样例据此冻结。 || 2026-09-23 | `ModelConfig` 新增 `cache_revision` 作为缓存版本的单一配置来源；缺失时 `Validate` 回填 `backend_model` 以兼容旧配置，正式样例均显式填写。 |
| 2026-09-22 | 修复 D1、D3、D9：完整样例补齐 8 个顶层段；Go module 统一为 `maas-smart-gateway`；`cumulative_share_margin` 的 M0 注释改为与 M7 默认值 0（关闭）一致。 |
| 2026-09-27 | **新增 `routing.queue.max_redispatch_attempts` 与 `routing.timing.min_prompt_tokens_for_unit_rate` 两键**（修复 D2 / A4 前置）。① `max_redispatch_attempts`（非负整数，**0 = 未配置**）：修复前复检额度是**硬编码常数 3 且无配置键**（铁律 6 违规），而触发复检的兜底节拍每 `retry_interval_ms` 一次 ⇒ 一次入队的**有效等待上限是"额度 × 节拍"而不是 `max_wait_ms`**。实测 `max_wait_ms=4000` / `retry_interval_ms=50` 时 6/6 请求在 **51–102 ms** 就被 503（`queue_reject=wait_timeout`），ON 配置 `max_wait_ms=2000` 下 174 个样本的 `queue_redispatch_attempts=3`、最短等待 **75 ms**。未配置时生效值 = `max(ceil(max_wait_ms / retry_interval_ms) + 1, 3)`（唯一入口 `Config.EffectiveQueueMaxRedispatchAttempts()`，与 M7 `derivedRedispatchAttempts` 逐字一致）；显式写 3 逐位恢复旧行为。新增常量 `DefaultQueueRetryIntervalMSForConfig`(50) / `DefaultQueueMaxRedispatchAttemptsForConfig`(3，**下限**语义)。② `min_prompt_tokens_for_unit_rate`（非负整数，**0 = 未配置**，M7 默认 16）：逐请求 prefill 单价的**可估计下限**。`saved_prefill_ms = cache_n × prompt_ms / prompt_n` 在 `prompt_n = 1`（本负载的**常态**：4 个 ~1890 token 的 system 提示词常驻 `--cache-ram`，命中率 ~99.9%）时把"一次请求的固定开销"当边际价格，实测 `1889 × 30.048 = 56,761 ms`、另一组 `1139 × 22.956 = 26,147 ms`（诚实值 ≈ 590 ms），**夸大 44 倍** ⇒ `ratio = saving / decode_pressure ≥ 1` 几乎恒成立 ⇒ 收益闸撤销每一次前缀亲和打破。**两键都只解析 + 校验，装配在 M12（`cmd/gateway`）**——本模块不改装配层代码（铁律 1/5），已在 `docs/interfaces/routing.md` 的需求登记里列出。 |
| 2026-09-22 | 新增 `cache.l1.admission`（启用开关、最小频率、计数器宽度、老化周期）并校验非负数；配置默认值仍由 M8 的 `DefaultL1AdmissionOptions()` 收敛。 || 2026-09-22 | 将不兼容当前 `Config` 的历史 schema 从运行配置目录移至 `docs/architecture/config-schema-planned-v0.yaml`，并标记为不可加载的架构参考。未修改当前配置解析行为。 |
| 2026-09-20 | 首次编写。冻结契约：`Load` 为唯一入口且要求绝对路径；顶层 13 个 YAML 段；未知字段严格拒绝；`${VAR}` / `${VAR:-default}` 两种占位符；`cumulative_share_margin` 与 `log_decisions` 采用「缺失 ≠ 零值」的指针语义；10 个默认值收敛方法。 |
| 2026-10-03 | 新增缺省关闭的 `routing.service_curve.decode_exposure_training`，以解码期间毫秒加权负载分布独立校准 TPOT；需 service_curve 策略，未改变 `weighted_cost` 默认。 |

2026-10-13：M3 使用正数 `upstream.max_conns_per_host` 同时约束适配器全体主机的并行拨号数；每主机连接总量仍受原上限约束，复用连接不占拨号位，0保留无上限。字段默认值/校验不变，详见 backend 契约。

2026-10-13：新增布尔 `server.unencrypted_http2` / `upstream.unencrypted_http2`，默认false。前者允许同一监听同时接收HTTP/1与明文HTTP/2；后者显式要求明文上游支持HTTP/2，不自动退回HTTP/1。均由M12装配，无变化于认证、模型、缓存键和超时。

2026-10-13：`cache.l3.query_budget_ms` 保持原键和值校验，M11现在从语义调用入口起计时，而非整个HTTP请求入口；不改变调用方更早的取消/截止时间或M8硬预算。

2026-10-30：新增缺省关闭的开关 `metrics.accept_timing`（`enabled`/`capacity`/`backlog_sample_interval_ms`），消费模块 M11/M12。`capacity` 为每类样本的环形缓冲大小（0 表示 4096）；`backlog_sample_interval_ms` 为内核 accept 队列深度的采样间隔（0 表示**不采样**，负值校验失败）。本段独立于 `metrics.latency_phases`：前者观测「一次连接在被应用取走之前」，后者观测「一条请求在网关内」，取样对象不同，不能共用开关。缺省关闭时老配置的运行行为逐位不变（此时不包装监听器、不安装连接 hooks）。

2026-10-30 复核：开关**打开**时并非零扰动——每条连接会多若干次 `time.Now()` 取样、环形缓冲加锁与 `ConnContext`/`ConnState` 钩子调用，不得声称与默认路径逐位等价。同时修正一处传输层副作用：包装层原先显式设置 3 分钟 TCP keepalive 周期（与当前 Go 工具链 `net/http` 的真实默认不符，等于把 keepalive idle 从 15 s 改成 180 s），现已移除该显式设置，使开启观测时的传输层参数与默认路径一致。配置键、默认值与校验规则均未改变。
