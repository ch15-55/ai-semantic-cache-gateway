# 接口文档 · M8 多级缓存

## v3.0 语义候选与护栏

- 等价判等模式支持 `full`、`generic_only`、`model_only`。默认模式包含通用结构守卫、[领域策略](guardpolicy.md)和模型核验。通用模式应用结构、数值、单位、版本、比较、极性和明确范围。模型消融保留租户、会话、检索最低分与答案完整性围栏。
- 外置领域策略为启动配置，规则拒绝在本地诊断中以规则组名归因。
- [双语检索](../../internal/cache/semantic_bilingual_bridge.go)在索引和查询注入规范概念词元。跨脚本且共享至少两个概念时，独立稀疏 RRF 权重为 1.18。多概念词元只提供候选证据。仍按稠密底线、显式数字与型号、等价阈值和不同答案边际核验。既有 Redis 词法字段和向量围栏可继续读取，概念词元随画像写入，存量可按运维窗口重建。
- [标签规范化](tagutil.md)与租户、代次、反向索引各自保持原有接口。

## 双轨回放、工具结果与多模态

- L3 对超过 16 KiB 的完整用户问题跳过语义比较与学习。此上限也应用于检索返回的既有候选。
- 精确缓存保存 `reasoning_content`、`content` 和 `usage`。SSE 回放重建完整事件并保持两个字段的文本。裁剪生成本次响应的副本。带思考文本的结果只进入精确缓存。
- `deny_tools: true` 时，显式 `read_only_tools` 和已开启的注解识别都可批准工具。自动识别接受布尔值 `annotations.readOnlyHint: true` 或 `x-read-only: true`。`destructiveHint: true`、相关注解类型错误或任一未获批准工具会令整个请求 BYPASS。工具声明可在函数对象或外层声明承载注解。 [MCP 工具注解](https://blog.modelcontextprotocol.io/posts/2026-03-16-tool-annotations/)
- 工具结果按身份解析出的租户、工具名和递归排序后的 JSON 参数建立独立键。替换结果时更新标签关联和 TTL。标签由写入绑定，查找可省略。Redis 使用独立命名空间和原子容量控制。`/admin/cache/invalidate-tags` 同步作废对应租户的工具结果。
- 图像数据 URI 的 SHA-256 指纹基于解码字节和媒体声明。远程图像按原始 URL 引用及 `detail` 等描述字段取指纹。图像指纹进入精确键和块前缀链，图像所在消息开始使用 SHA-256 块。普通文本块维持原键格式。L3 语义检索跳过多模态请求。

### 工程化配置

- 分片 L1 的 `l1_admissions` 计入成功由窗口晋升至主区的候选，`l1_rejected` 计入主区拒绝的候选。`L1.Evictions` 计入被已准入候选替换的有效条目。
- Redis Stack FT.SEARCH 有独立的阶段期限。Embedding 与向量检索分别累计依赖超时，首个超时之后启动的新请求才能确认故障。同一阶段成功会清除该阶段的超时证据。启用快速通道时，可选重排超时计入失败和超时统计，当前请求回源。调用方整体预算用尽也单独计入超时。

- `StrictCompletionEnabled` 独立于语义答案验证。当前流照常交付。共享和持久化只接受完整、非空的单候选 assistant 文本和明确的 `stop`。
- `JoinHandle.Complete` 和 `StoreDeferred` 区分已写入、排队、放弃和失败。异步写使用有界队列与固定工作线程，同一键的写入保持顺序。完成态合并者可立即读取结果，Reset 防止已排队的旧值重新进入缓存。
- 正值 L1 分片数启用字节受控的 W-TinyLFU。各分片用四行 4-bit 计数和减半衰减。窗口容纳新条目，主区由 probation 和 protected 两段维护。开启 Zstd 后仅保留比原文小的压缩结果，解压在分片锁外执行。
- 合并索引可按精确请求键分片。同键共享同一个队列，峰值活跃流数和内存预算仍按网关实例累计。
- Redis 精确层用可选 Zstd 兼容读取旧 JSON，使用 `GETEX` 续期，epoch 切换采用独立 Redis 命名空间。Redis Stack 向量层采用 HNSW、原生 TTL 和集合容量上限，继续复核全部隔离围栏。
- L3 可启用单轮、时效、温度、余弦与字符长度比门控。精确层温度拒绝后可进入 L3-only 路径，该路径禁止精确读、写和合并。普通 L3 命中按精确键回填，无需再入向量库。

后台 metadata Load 的 Reset 代号从 RPC 发起前一直绑定到 CPU 构建和完整发布；旧代完成不改变 Reset 后 readiness、freshness 或新代条目。

2026-11-13 后台画像与索引生命周期修正：非空画像 backlog 共用首次等待的既有 `max(QueryBudget, IndexRefresh)` 窗口，不对每个已积压任务重新等待；仍为单 worker、同一依赖并发上限，并保留一个额外前台名额。队列满仍非阻塞丢弃，只有真实 Put 成功才增加 stores。metadata Load 保留原独立 I/O 预算；本地全量索引构建使用原 owned RunSemantic 父 ctx 逐条检查取消，不借用 Load 的 15s 子截止，也不剥离 shutdown 所有权；quiesce 后完成已准入 RPC，但中止未发布的本地快照构建，不启动可选向量预热或后续 schema 维护。取消/Reset 后保留原完整快照，不发布半成品。已发布的派生槽位/关键词仅在 ID、原问题/证据/完整会话摘要、上下文证明、七围栏与原 slots 全部相同时复用；任一推导依赖变化重新验证，发布数据不变更。分数、画像 ID、TTL、真实查询和最终命中围栏不变。

2026-11-11 安全与并发审查：`ExtractParams` 对已知生成参数的错误 JSON 类型、非整数整数参数及溢出返回错误，不能忽略该字段后与省略参数共用缓存键；可选数值 `null` 规范为省略，避免误当显式 0。调用方必须阻止该错误请求继续查缓存。`NormalizeMessages` 字节契约不变。内存 L1/L2 的 `Get` 在层锁内复制条目元数据作为快照，`Value` 字节仍只读共享；调用方不得修改缓存正文。L2 的 FIFO 元数据与存活条目一一对应，删除、过期和清空同步回收索引，重新插入进入新的 FIFO 位置；更新和读取既有条目仍不改变其插入顺序。

升级已有持久化缓存时，应滚动 `cache_revision` 或清理对应命名空间，避免旧版将数值 `null` 误记为显式 0 的条目在 TTL 内继续被显式 0 请求复用。本次代码修复不会主动清除外部 Redis 数据。

规范化过程先于可缓存性检查，因此移除 `normalizeContent` 的跨请求明文 memo，避免已被敏感策略拒绝的正文仍在全局 map 中驻留至进程退出；仍执行原有 `normalizeContentSlow`，输出字节保持。重复长 system 文本需重新规范化，CPU 开销不再由该明文 memo 抵消；本次不宣称已测得这一取舍的性能变化。Redis 自定义 `KeyPrefix` 为字面前缀：SCAN 转义 glob 元字符，统计及删除另行检查实际键的 `HasPrefix`，不扩展到邻居命名空间。

L3 `SemanticServiceOptions`（embedding/reranker）和 `SemanticVectorStoreOptions` 新增 `MaxResponseBytes int64`，装配方由 M0 的 `cache.l3.max_response_bytes` 传入。0 使用公开默认 `DefaultSemanticResponseMaxBytes`（64MiB），负数和 `MaxInt64` 拒绝。JSON 解码、整包读取和成功响应排空共同受同一字节上限控制；实际超限或多个 JSON 值均返回依赖错误，走既有 failure-open，不把有效 JSON 前缀当完整成功。Content-Length 仅用于提前拒绝，缺少或不准确时仍限制实际读取；旧调用方省略字段也获得有限默认值。

embedding、reranker、Qdrant 共享 HTTP 客户端均禁止自动重定向，3xx 按非成功依赖响应回源，避免把提示词、证据、缓存正文或密钥发送到未配置地址。HTTP 请求错误不输出可能携带凭据或查询串的跳转目标（包括非法 `Location`）；错误链仍保留取消、超时等 `errors.Is` 身份。

2026-11-01：新增默认 false 的 `cache.l3.suppress_ambiguous_writeback`（`SemanticOptions.SuppressAmbiguousWriteback`）。`StoreSemantic` 可选接收本请求实际最终 `SemanticLookupResult`；开启后仅 enforce 模式、最终 `low_margin` MISS 且非 Hit/Shadow/Failed/TimedOut/Promoted、私有缓存实例与完整输入 SHA-256 绑定均匹配时，不再入队新的语义 profile。保留成功回源的答案漂移检查，backend 响应与独立 L1/L2 写入不变。此项改变后续学习，未证明质量中性或性能达标；不改变候选、评分、margin、TTL 或其他 MISS 的写回。

调用方须把同一请求最终 `LookupSemantic` 返回值原样传入对应的流式或非流式 `StoreSemantic`，不能重建、从日志推断或复用另一请求的结果。绑定由 M8 私有字段签发，覆盖 `TenantID`、`Model`、`ModelRevision`、完整 `NormalizedMessages`、全部 `GenerationParams` 和 `Extra` 的确定性 JSON SHA-256；可选 `Diagnostic` 和解析缓存不参与。无参数、多个参数、未绑定结果、其他缓存实例、输入修改、指纹编码失败或其他最终结果均保留旧入队行为。绑定是不可变请求值，不使用全局 map、按 key 的黑名单或可变 `SemanticInput` 状态；直接构造 `SemanticInput` 的调用者也可通过公开 lookup 获得绑定。

抑制路径仍先执行 `checkAnswerDrift`，并进入原有 quiesce 互斥校验；已 quiesce 时沿原停机丢弃路径，不伪装为策略抑制。实际抑制不增加队列饱和的 `dropped` 计数。诊断开启时原 `final.profile_enqueue` 保留完整响应哈希与七围栏，明确 `accepted:false`、`suppressed:true`、`reason:"ambiguous_writeback_suppressed"`；`persisted`/`visible`/`actual_point_id` 仍为未观测值。关闭诊断时策略完全相同。

## 职责与边界

负责**判定一个请求能不能缓存、缓存键是什么、命中未命中、以及未命中时如何合并重复计算**。

按离请求的距离分三层：

| 层 | 位置 | 说明 |
| --- | --- | --- |
| L1 | 进程内 LRU + TTL + 有界 TinyLFU 准入 | 纳秒到微秒级；只提升已证明会复用的 L2 条目，保护 L2 与本机热点 |
| L2 | 跨网关副本共享 | 默认内嵌内存实现；配了 Redis 则切换 |
| L3 | ECHO-32 语义缓存（**两阶段**：第一阶段本地候选规划零网络，第二阶段向量检索与重排） | 可选层；精确 L1/L2 未命中后才查询，先 shadow 验收，达到门槛后才可 enforce 回放。`stage1.enabled=false` 是**单阶段消融基线**（行为与引入两阶段之前一致） |

推理层的 Prefix Cache（由 vLLM 管理 KV 状态）**不属于本模块**——网关侧对应的机制是 M9 前缀亲和路由。

2026-10-29：`SemanticOptions.SyncBudget` 为整次同步查询加总预算，取已有 deadline 与预算的较早值，也不取消其它请求共享的 embedding 任务。`ConvertMissCorpus` 只分类独立 JSONL，预热走 `StoreSemantic`，不写精确 L1/L2。围栏、忙碌、未建索引和新问题分开计数。

**贯穿全包的设计原则：缓存必须默认保守。** 任何无法确定是否安全的请求都应当绕过缓存，而不是赌它安全。缓存的收益是可选的，但一次错误的缓存命中会直接输出错误答案——在评分标准里属于一票否决级的问题。

| 路径 | 允许读写 |
| --- | --- |
| `internal/cache/key.go`、`policy.go`、`admission.go`、`orchestrator.go`、`store_*.go`、`singleflight.go`、`distlock.go`、`semantic*.go` | ✅ 本模块 |
| `internal/cache/*_test.go` | ✅ 本模块 |
| `internal/config/` | ❌ 只读 `CacheConfig` 取值 |
| `internal/api/` | ❌ 调用方（缓存编排唯一发生在这里） |
| `internal/registry/` | ❌ 无依赖（本模块不读实例状态） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### v3-2 跨网关合并与 L3 依赖池

- 启用 `cache.singleflight.distributed` 后，同一进程只派一个协调者为精确键申请带续期的 `SET NX PX` 锁。同进程请求跟随本地 flight。跨副本使用完整结果回放，同进程仍可按配置使用流式 fanout。
- 跨网关跟随者先确认订阅 `rc:sf:{K}`，再安静读取 Redis L2。Leader 在共享写入完成后通过令牌校验脚本释放锁并发布 `ready`。失败发布 `failed`，跟随者立即竞选接管。使用轮询补偿未收到的通知，并在接管前后重新检查 L2。Redis 故障或等待预算耗尽时继续本地合并，可能有额外回源。
- Embedding 和 Reranker 各自维护端点池，端点拥有独立在途计数与熔断状态。冷却期内跳过故障端点，冷却后有请求时允许一个半开探针。一次调用在剩余预算允许时最多切换一次，备用端点须处于关闭状态，两个尝试使用同一截止时间。
- 端点池覆盖前台、探针及后台画像依赖调用。运行中整个池不可用时，L3 按既有规则走普通回源。启动就绪探针仍校验 Embedding、向量库与 Reranker 的接口契约。

SemanticInput.QueryBudget 与 SemanticInput.SyncBudget 可延长单次前台查询和同步期限。零值继承装配值，调用方的较早期限仍生效。共享重排工作使用该次查询的预算，重排 HTTP 超时和文档槽保护仍在 RPC 边界执行。Orchestrator.SemanticRerankAvailable() 提供新重排工作是否可准入的快照。

Reranker 文档槽位服从查询上下文。启用 `min_rpc_budget_ms` 时，准入等待预留新 RPC 的最小预算，已识别的前置预算拒绝计入 `skips.rerank_pre_rpc_budget`。实际发起的重排 RPC 单独按 `cache.l3.breaker` 计票，发出后的查询期限或服务端超时计入 `rerank_rpc_timeouts`。启用文档槽时，取消或超时批次用 `min(reranker.timeout_ms, breaker.open_ms)` 排空。连续失败达到阈值才触发完整冷却，完整冷却结束后放行一个探测批次。Reset 清空投票和统计，仍遵守物理排空期限。

Blueprint 可启用 `Reranker.MaxConcurrentDocuments`。每条待排文档占一个实际重排槽，共享计算的等待者复用同一批。等待占用在线查询预算，`reranker.timeout_ms` 从 HTTP 发出起计。实际重排槽有上限，开启后可选投机与画像预排让位给在线请求。启动探活用配置的 shortlist 文档数向同一真实 `/rerank` 入口提交合成批，验证完整评分响应后才允许监听。

Redis Stack 按实际 Embedding 和 KNN 查询分别准入，共用 `max_concurrent_queries` 的并发池。配置 `vector_store.search_concurrency` 后 KNN 使用独立池。在线重排使用其文档池，未设置文档上限时使用同等容量的独立 RPC 池。重排熔断时返回 `reranker_breaker_open` 并增加 `skips.rerank_breaker_open`，检索和高余弦直出照常执行。

重排输入归一化可移除独立取值问句前的礼貌引导，并统一句末独立确认尾词。带证据的文档保留原始文本。评分 memo 按实际提交的查询与文档计算，文档的七围栏仍纳入计算身份。候选、槽位、目标以及回放授权读取原始内容。

`Reranker.DeduplicateEquivalentAnswers` 按既有请求内比较器合并两两可验证等价且目标校验结论相同的候选，使用原始 dense cosine 最高的代表。每种不同答案均进入重排。混合答案中，如果被合并的条目凭 `semantic × 1` 上界仍可能成为首位或改变通过 margin 的结论，则完整重排原 shortlist，仍执行绝对分数、margin、目标、槽位、答案校验和终态复核。

Redis `fence_only` 可设 `ProfileEmbeddingBatchSize` 为 2–4。空闲的单一后台 worker 从队列按 FIFO 收集已经等候的画像，不额外等待凑批。复用已计算的向量和批内相同计算身份，缺失向量在在线语义查询结束后批量请求。等待使用画像 Embedding 预算且不占在线槽。响应索引须完整且唯一，写入依次执行原画像代际和生命周期检查。

正计数继续发起当前 Redis KNN 查询。两次读取之间可由其他副本新增竞争答案、覆盖或过期。把首次围栏返回的向量直接当作最终候选会改变及时可见的竞争集合。

`Stage1Options.FenceOnly` 是 Redis Stack 的第一阶段模式。它在 `local_budget_us` 内用与后续 HNSW 相同的七个 TAG 检查候选是否存在。启动探测要求 `ON_TIMEOUT FAIL`，只有完整成功的零计数返回 `no_fence_entries` 并计入 `stage1_no_fence_entries`。存在任意围栏条目、查询超时、失败或结果不可解析时，沿用完整 Embedding、HNSW 与安全校验。该模式不依赖本地索引快照，探测计入 `rpc.lookup.vector_other`，回源结果照常异步建档。

开启请求级观测时，重排 worker 记录本次模型请求的 `documents`、不同输入数量 `unique_documents` 和网关侧提交时在途调用数 `concurrent_rpcs_at_start`。仅记录数值，文档计数上限 65,535，并发计数上限 255。文档计数与排序记录实际提交的批次。`gate_wait_ns` 覆盖网关准入等待。`work_ns` 覆盖 HTTP 提交到返回的时间，包含服务侧等待与模型推理。

- L3 在线查询和后台画像 Embedding 请求分别带 `X-RouteCache-Embedding-Priority: lookup` 和 `background`，并携带相应的截止时间。后台优先取查询已经计算的向量。单条画像路径在在线 Embedding 活跃或熔断打开时放弃仍需 Embedding RPC 的画像。
- Redis Stack 使用原问题文本发起 Embedding。向量在途合并与画像复用以相同原文及隔离身份为前提。启用 `fast_accept_cosine` 后，符合完整响应、单轮、低温、无工具、时效、长度和通用槽位门控的候选可按实测余弦及不同答案间距直接回放。直出仍要求原文长度比在 `[0.80, 1.25]` 与配置区间的交集内，否定句还须对齐命题。余弦灰区与近邻不同答案走重排。灰区只有一个可验证的相同答案时，重排其最佳候选；不同答案竞争时保留候选。
- Redis Stack 按原问题的 Unicode rune 数写入并索引 `q_len`。配置长度比时在 Redis KNN 前应用数值范围，并用解码后的原问题复核。可写的既有索引就地补充字段，旧哈希保留读取路径。
- Redis Stack 判等模式中，`sparse_candidates` 大于 0 时，独立查询 HNSW 与词法索引，按 RRF 合并后使用 `fused_candidates` 限制候选池。词法索引包含英文和数字词元、中文二元组及型号、版本等关键实体。两路共用检索预算、七重围栏、长度和 Stage-1 ID 条件，并在解码后复核围栏与到期时间。词法分数只参与候选排序。未达稠密下限的词法候选须至少达到下限的 90%，且双方明确的端点、带数字的型号或量值等槽位须一致，才可进入判等。此类候选回放还须达到至少 0.95 的判等归一分数，并通过确定性约束、答案检查及不同答案的原有 margin。显式时长按统一单位比较，HTTP 扩展头名按大小写无关的完整标识比较。
- 混合模式使用独立的 `routecache:sem-v<epoch>:<collection>:hybrid1:` Redis 命名空间，由可写实例初始化并按正常写回逐步预热。设 `sparse_candidates: 0` 切换到兼容的 Dense 命名空间，此时 `fused_candidates` 须小于或等于 `dense_candidates`。混合只读实例要求同版本索引已经初始化。
- 共用候选槽位约束短陈述中的引号实体、明确赋值和单位换算的源值、源单位与目标单位。采用解析出的值作比较，显式的内联资料和提问段绑定完整原文。候选从已有条目的问题文本重新构造这些槽位，覆盖第一阶段索引、快接收和重排接受。

### Embedding 计算身份（2026-11-17）

Embedding 在途合并、完成向量 memo 与前台到后台画像的向量复用采用同一计算身份：实际模型输入、Embedding endpoint/模型/凭据摘要、租户、生成模型及版本、知识版本、Extra、系统提示词、Evidence 和 Session。生成参数 `ConstraintScope` 不参与此向量计算身份，因为 Embedding HTTP 请求仅发送 `model/input`，不会发送 seed、temperature 等生成参数。相同计算输入可跨生成参数共享一次推理及其有限向量副本；仍按原容量、TTL、取消与 Reset 代际管理。

完整请求、画像 ID、向量检索过滤/在途合并、重排和答案复用继续保留全部七围栏（含 `ConstraintScope`）。每个请求仍检索当前候选并独立完成评分与安全判定；模型输入不同、跨租户/版本/上下文不会因本次改动共享向量。已有模型版本更新与清空要求保持；不改变服务并发、超时、输入文本或任何命中阈值。

画像成功写入后的 search refresh 仅失效同七围栏的检索；画像 ID 已包含全部七围栏，因此该写入不会改变其他围栏的候选集合。同围栏保留原立即取消/可选 graceful 退役语义，每个调用在交付前仍检查刷新状态；已完成 HTTP 但尚未交付的调用也可失效，直到最后等待者离开才删除其登记。该登记不供新查询复用结果，生命周期随活跃调用结束，不积累历史围栏版本。全量索引装载、强制 refresh 与 Reset 仍全局失效。实际候选查询、刷新重试与全部命中条件保持。

### L3 可验证答案等价（2026-11-16）

普通查询与 reuse enforce 的 margin 共用请求内答案比较器。原字节和严格响应身份仍可直接比较。对已严格识别的单个完整 `stop` assistant 纯文本响应，非正文语义字段一致时，解码后使用 `strings.TrimSpace` 比较正文。内部空白仍参与比较，回放使用原始字节。未配对 UTF-16 surrogate 拒绝进入正文比较。

固定星期使用 `weekday` 槽位。周、星期、礼拜后缀和完整英文星期名归一为 `mon` 至 `sun`。查询与候选均显式给出星期且集合不同时拒绝复用，历史画像也从原问题与证据重新提取。判等路径还检查保修、保障、套餐等词附近的显式档位。两侧均有档位而集合不同时拒绝复用，单侧省略交给原有判定。

正文确实不同，仅在当前查询和两条源问题均无 Evidence/Session、完整上下文元数据已证明且七围栏完整相同，并由既有矩形任务求值器对原问题、每条答案、物理单位和输出合同逐一验证后，允许不同正确数值表示属于同一答案。此证明当前只覆盖既有矩形面积/周长/对角线平方有限语法，不推断配置值、不移除 Mock 回显、不把模型相似度或 REPEAT 标签当证明。未知格式、额外正文、错误值/单位、不同响应模型或未知任务继续作为竞争者。

比较器复用首条响应解析结果，不增加依赖 RPC；未评分候选的保守分数上界仍保留。绝对分数门、margin 阈值、目标/槽位/答案守卫、过期与版本终态复核保持。Diagnostic 的候选行增加 `answer_equivalence_basis`：`bytes/identity/decoded_text/verified_rectangle/distinct`，与实际判定使用同一依据；该有限数学证明不代表任意业务答案真值已验收。

### L3 排序与分数完整性（2026-11-16）

M8 将模型分数读取、确定性排序、答案竞争和复用授权分开。保留既有 semantic×sigmoid(raw logit) 融合分、绝对阈值、margin单位及目标/槽位/答案守卫。有效候选按融合分、归一化重排分、semantic、原始logit降序，同分按稳定候选ID及原有问题/证据/会话/答案字节排序；同分裁决仅选定候选，不制造分差，不允许跨过复用门。相同有效候选集合不再因返回顺序改变第一名；完全相同记录是同一逻辑候选。只有已返回并完成评分的候选参与排序，不承诺有限检索/重排集合包含全库最优。

重排服务仍须提供原始logit；支持 results/relevance_score、data/score、TEI数组三种外形，不据外形或数值范围猜测概率尺度。每个提交的文档必须恰好有一个有效index和有限分数，零值合法；漏项、重复/越界index、缺失/null分数、混合外形和重复JSON成员均为依赖失败。完整批次校验通过前不写入任何候选分数；错误经既有failure-open处理，不把未评分竞争者当0分形成高margin，且不缓存失败结果。服务不支持完整批次时必须修正其响应契约，不能把截断响应当成功。

归一化分不是已校准的业务答案正确率；Float64 sigmoid饱和时保留raw logit用于同分排序，原margin不放大。普通查询与reuse enforce使用同一有限范围/阈值判定，拒绝NaN、无穷及越界归一化分。默认关闭的Diagnostic保留top_two，并追加真正首个不同答案的完整脱敏证据first_different_answer和raw_logit；可能对应第三名及以后。答案身份仍只忽略已严格识别的传输元数据，保留未知格式和真实正文差异。

### L3 完整判定（2026-11-16）

v2：`SemanticOptions.CompleteLookupMaxWorkflows` 独立限制完整查询入口，0采用默认64。每个调用（含共享同key工作者的每个等待者）都占一张票据，覆盖生命周期读门等待至判定返回；满额非阻塞返回 `stage2_admission_rejected` 且 DecisionComplete=false。实际模型槽仍取 MaxConcurrentQueries，向量槽仍取原 SearchConcurrency，后台画像队列不被借用。票据内真实模型工作可等待槽位，不因入口模型pool_full/continuation_waiting或AcquireTimeout提前退出；可选投机仍不等待，后台不抢占。

完整模式共享模型worker持有可取消且无性能截止的工作ctx，服务HTTP客户端原Timeout从实际RPC开始计时；每个waiter的父取消/后台预算仍独立有效，最后waiter离开取消共享工作。Reset先关闭完整入口并在锁外取消全部有界前台ctx，再等待profile/lifecycle写锁；并发Reset用暂停计数，全部结束才恢复。关闭永久禁止新完整工作并取消其ctx，不能被Reset重新打开。默认旧模式保持原准入与计时。L3新增等待中的原始请求字节受有限票据数K和M11原HTTP上限B共同约束（K×B，默认64×8MiB），不是进程RSS或整个HTTP服务器连接上界，解析副本、既有exact-singleflight、候选与缓存容量仍按各自契约计量。

2026-11-16 完整判定候选：`SemanticOptions.CompleteLookup` 默认 false。开启后前台 `lookup`、生命周期发布等待、真实检索 refresh retry 与共享 embedding/rerank/search 工作者不再使用 QueryBudget/SyncBudget 作为性能截止；依赖自己的服务超时仍有效，Qdrant HTTP I/O 保护仍由构造时 QueryBudget 提供。共享工作始终保留最后等待者/Reset/关闭取消，已准入查询等待独立 vector 槽位时仍受父取消与有界 workflow 数约束。入口资源准入、背景画像/写入/索引/维护的预算保持。

完整判定模式的普通查询路径在得到本地充分拒绝或真实检索/评分结论后设置 `SemanticLookupResult.DecisionComplete=true`；错误、取消、准入拒绝及未观测分支保持 false。false 不等于已完成 MISS；未启用完整模式时此字段未观测。调用方仍应分别读取 `Hit/Promoted/Shadow/Failed/TimedOut/Reason`。现有批次投机、实际检索、全部评分/答案/围栏门与可关闭 `SemanticObserver` 分段计时直接复用，未增加命中捷径或常驻诊断。

### 4030 对点实验与计算复用观测（2026-11-15）

`SemanticOptions.CoalesceProfiles bool` 对应 `cache.l3.coalesce_profiles`，`CanonicalRerankOrder bool` 对应 `cache.l3.canonical_rerank_order`；均默认 false，由 M12 原样映射，独立启用/测试。前者只与最近一个实际成功入队且仍在排队的任务合并，完整请求 SHA-256、答案字节、ContentType 与 Reset 代须完全相同；任何其他成功入队结束旧合并资格，保留跨改写共享存储身份时的 A/B/A 顺序，内容、版本或上下文变化不得合并；出队立即解除，失败后重试不被已出队工作抑制。仍沿原容量、单 worker、前台优先、Reset 与停机所有权。`coalesced_profiles` 单独计数，随原 profile 统计 Reset，不冒充 dropped 或真实 stores；诊断标为 accepted:false/coalesced:true，未观测持久化/可见时间仍为空。后者必须先对实际 HTTP 文档及其七围栏稳定排序，再建立精确模型输入 memo/flight，并逆映射分数；保留重复文档与全部竞争项，文本、数字、单位、否定及阈值不改。不能只规范 memo key 后复用不同有序输入。

`SemanticStats.ComputationMemo`/JSON `computation_memo` 含 `embedding`、`profile_embedding`、`rerank`，分别导出累计 `hits/misses/joins/stores/ttl_evictions/capacity_evictions/reset_invalidations/last_waiter_cancels` 与当前 `entries/flights/waiters`。misses 为启用计算复用后的未命中 probe（含 join），joins 是其中共享已有任务的次数；驱逐按发生原因计数。旧前台到画像的独立 FIFO 向量 memo 计入 profile_embedding，其既有容量/Reset 失效语义保持，原实现无 TTL，不与 completed embedding 的分母及驻留量混合。计数跨 Reset 累计，驻留量按当前状态；last_waiter_cancels 仅证明最后等待者离开时发出本地取消，不证明远端物理停止，不等同答案缓存命中或节省的生成量。不记录正文、ID、URL，不新增 M2 指标。后台可复用已有、未过期且完整身份相同的 completed embedding；不在已持有依赖槽位时等待另一个 flight。

`flights/waiters` 是当前可共享任务及其已登记 waiter，不是远端物理执行数，已取消后待远端关闭的请求可能已移出共享表。`margin_audit` 仅在既有 Diagnostic 非空且实际 low_margin 时记录 top2 的七围栏、任务事实摘要、原答案/规范答案摘要、分数及首个真实不同答案的 rank；独立业务答案真值始终标未观测。审计不增网络调用、不改排序/命中。严格识别的完整 chat.completion 答案身份进一步忽略 JSON 对象成员排列差异；数组次序、数字/字符串原 token、所有字段及真实答案冲突保留，重复键/未知封套/无效对象键仍回退原字节比较。

### 同步查询总预算

`SemanticOptions.SyncBudget > 0` 从 L3 生命周期决策入口开始计时，包含可选 publication read-gate 等待及后续本地规划、准入、embedding、向量检索和 rerank；进入实际查询不得重新获得一份总预算。既有父 deadline、`QueryBudget` 与同步总预算取较早截止，`SyncBudget=0` 保留原行为。等锁超时仍保留 `lifecycle_mutation` / read-wait-canceled 口径，不伪报依赖故障。子查询取消不取消请求父 context；共享依赖仍由存活 waiter/worker 的原所有权管理。

### 请求级不透明候选诊断 v13（默认关闭，2026-11-14）

复用 `SemanticInput.Diagnostic` / `SemanticTrace`，不新增配置或网络请求。M11 既有 loopback 与测试命名空间门、默认环境开关关闭保持不变；未提供 Diagnostic 时不创建导出对象。`l3_diagnostic.stages` 新事件含 `diagnostic_version=2`，普通与 reuse_enforce 分支独立记录。

导出保存七项实际 query scope 不透明值、候选 ID 摘要、server response ordinal、payload 解码/expiry/七围栏逐项检查、local candidate/reuse admission observer、rerank/score/margin、answer guard Allowed、verifier及最终 fence 的实际可见位置。字符串默认摘要，只有代码枚举、既有64位摘要及数字/布尔测量保留；正文、答案、tenant/model/revision/context/constraints明文不导出。完整生成参数、Extra.max_ctx、system/developer prompt 和 Session/Evidence/NoContext 不是同一概念。

固定 wire 上限128事件/128候选；截断显式记录。eligible_returned_pointset_sha256 仅覆盖本次返回并通过客户端过滤的已捕获候选；whole_scope_universe_complete 恒为false，截断时 pointset_complete 为false。不得冒充整库 eligible 集合或未返回候选的排名。旧 FenceRejected 仍可能包含 payload decode failure；原计数/策略不变。

诊断原始 ID 字段按字段语义强制摘要，即使原值已是64位十六进制。top1_id/top2_id/profile_id 为兼容诊断字段，非空值一律是原ID的摘要；空值、null及缺失分别保持。id/actual_point_id 仍为null并配 *_sha256；stage1_has_id 的逐项原ID同样摘要。已声明 *_sha256/scope 摘要不重复处理。reuse_gate.path 来自本次实际 evaluateReuse 模式，normal 主链的 shadow 辅助事件标为 reuse_shadow，不得标为 reuse_enforce；主 lookup_branch/最终返回不变。

M11 接口增量仅为默认关闭诊断内容版本，不新增HTTP路由/响应头或调用能力；完整字段评审见交付目录 INTERFACE-DELTA.json。本源未修改M11实现。关闭诊断的性能等价、实际反控、编译、race与新公开门均须另测，旧891 Gate不能替代。


### H 到 L 的跨周期清理状态（2026-11-13）

显式启用 eviction 后，未清理状态仅在未过期受管组数达到 H 时进入清理状态；之后每个有界维护周期继续向 L 清理，即使当前占用已低于 H。每周期 D 仍以该周期首次冻结的可淘汰组数计算，候选在批前继续复核 revision、命中保护、pin、TTL/owner；没有可淘汰项时保留清理状态等待下一周期，不绕过新项/命中保护。已到 `ceil(L*capacity)` 时停止并退出状态；之后小幅增长到 H 以下不重新清理。维护发起窗口、RPC/停止预算、单 worker 不变。

`SemanticLifecycleStats.cleaning` 表示最近一次维护规划的清理状态，`low_watermark_stops` 计数活动状态因到达 L 而结束；两者在 Reset 清零。删除批有实时 L 下界，状态观测最晚在下一次规划更新。进程重启仍执行完整恢复和保护期，按恢复占用重新判断 H；本状态不是跨实例租约或分布式维护证明。仿真使用同一跨周期状态，旧版没有该状态的搜索结果仅作历史诊断，不沿用其最优排名。

答案守卫还识别句尾明确“只/仅输出、返回、给出整数”的格式要求，拒绝混入说明、回显、非整数；讨论或引用该要求不等于发出该要求。通过整数格式本身仅计 schema_only，不证明任意整数计算结果正确。对于已完整证明的矩形任务，若原题明确指定了输出物理单位，整数答复按该单位进行既有有理数与维度核对；不要求答复重复单位，不推断原题未指定的输出单位。关闭守卫时普通检索语法与学习路径保持原样。

2026-11-13 整数准入补正：仅在响应守卫私有证明中剥离已独立验证的句尾整数格式指令，完整保留其前的物理事实、单位、目标和所有其他约束；明确单位的合法整数需数值证明后才记 math_verified。错误数值、冲突格式/单位、缺失单位依据及有上下文依赖仍拒绝。共享检索语法、候选、评分、margin、上下文和缓存身份不改。独立开发反例与原错误链均须回归；此修正不声明通用事实准确率或留出泛化通过。

2026-11-13 整数语义复用衔接：仅在构造时已启用 AnswerGuard 的实例中，完整、无历史/证据依赖的矩形面积/周长/对角线平方任务，若明确指定物理输出单位与句尾整数合同，可由私有只读语法独立派生完整任务投影。关系保留两边数值—单位配对、任务、输出单位与整数形态，不按计算结果相同合并不同任务。任何未消费条件、额外事实键、先前格式约束、缺少单位或非整数物理结果仍不获投影；具体配置事实和其他槽位不被隐藏。查询、写入、索引新增/重建及远程候选均以同一实例能力从原字段重新派生，载荷不持久化或授权该能力。关闭守卫时采用原有规则，包括对未知合同的拒绝。全局语法表、原问题/向量、七围栏、TTL/version/Reset/cancel、实际检索重排、threshold=.7/margin=.06和停止预算不变；第一阶段仍只产候选，不直接回放。完整缓存响应仍须独立数值/输出合同复核。本扩展不声称任意语义泛化或模型事实准确性。


2026-11-13 变更记录：默认关闭的响应依据校验覆盖准入、完整回放和原始错误链回归；矩形 AST 增加有明确单位的“以…为单位”约束句，仍需完整消费原题、同一目标与单位一致性，不能借渲染模板补事实。通用回答不获得事实正确性证明。

补正：新增单位句仅在响应守卫的私有只读语法副本中生效，共享检索语法保持原版本。`Eviction.PublicationWait` 默认 false；开启后局部 gate 冲突最多容纳 MaxConcurrentQueries 个已有请求等待者，使用广播通知与请求/QueryBudget 截止，不自旋或启动后台 goroutine；容量满或取消才保守回源。写入、删除与 Reset 仍持有同一互斥 gate。统计增加 read_waits/read_wait_rejected/read_wait_canceled/read_wait_ns/read_waiters；maintenance_busy 表示冲突，开启等待后不能把它全部算成被拒绝请求。管理元数据未 ready 时不能把尚未加载的 owner 点误认为不受管理而发布无保护 HIT。

### L3 生命周期与查询 memo（2026-11-13，本轮实施）

可选整库向量预热改为有界 scroll 分页，每页沿既有 Qdrant HTTP 超时和响应字节上限，整次预热使用 `max(QueryBudget, Stage1.IndexRefresh)` 的 owned 后台窗口；前台 QueryBudget 与装配层 8 秒停止预算不变。每页、每条及发布前检查取消/quiesce/Reset，分页重复、重复 ID、超容量或不完整返回不发布快照。元数据刷新后仅在已发布向量快照不能覆盖当前 ID、七围栏、问题/证据/槽位、上下文证明及秒级存储/过期时间时重读向量，避免相同数据整库重复传输。此覆盖检查只管理投机预热，真实向量检索和最终安全门仍按原路径运行。显式 warm 调用保留刷新和错误分类语义，失败保留原快照，错误计数继续记录。

`SemanticOptions.Eviction SemanticEvictionOptions` 与 `QueryMemo SemanticQueryMemoOptions` 对应 M0 同名配置段，默认关闭。时间字段在 M8 使用 `time.Duration`。M12 仅做单位转换。独占 collection 和 owner 为显式部署前提；owner 为管理标签，不是认证或分布式锁。本轮不支持其他副本或外部程序并发修改所管理的 collection，不能据此宣称多副本热度已聚合。旧数据未带 lifecycle_owner/lifecycle_group 时保持可读，不自动迁移或纳入物理删除。

`SemanticOptions.AnswerGuard SemanticAnswerGuardOptions{Enabled,MaxAnswerBytes}` 为独立默认关闭实验，不改变检索/重排阈值、候选集合或 margin。启用时 `ValidateCacheAnswer(in SemanticInput,value []byte,contentType string) AnswerCacheDecision{Allowed,MathVerified,Reason}` 校验完整、受字节上限约束的单 assistant 响应和原问题的显式输出合同；受完整原题 AST 支持且无历史/证据依赖的矩形面积/周长/对角线平方还以有理数、维度及所需单位核对数值。原题解析不完整、合同不支持或此范围内上下文未证实则保守拒绝，不从部分句子借用事实。其它主题仅为完整响应/输出合同校验，MathVerified=false，不声称通用模型事实准确性。Reason 仅为固定类别，不包含正文。

2026-11-13 答案闭环变更：`(Orchestrator) AnswerGuardEnabled() bool` 只读返回构造时固定的守卫开关，nil/未启用为 false。M11 据此在 SSE 有损重建之前校验原始事件完成依据，防止错误帧、非法/歧义数据、工具/多 choice 或缺失 stop 被转换成可通过守卫的单文本完整响应。此接口不改变开关、阈值或任何事实证明范围。

M11 在任意 Store/JoinHandle.Complete 之前调用 ValidateCacheAnswer；不合格结果仍原样返回当前回源请求，但不写 L1/L2/L3、不向 complete-replay 等待者作为缓存结果发布，等待者自行回源。Store 是原始字节持久化接口，调用者负责准入；M8 的 L1/L2 读取、精确回填和 L3 最终候选另做读端复核，防止旧不合格条目直接回放。StoreSemantic 的非 M11 调用也在入队前校验。合法来源仍走完整读写与真实评分；不删除或过滤坏竞争项以抬高 margin。`SemanticStats.answer_guard` 提供 checked/math_verified/schema_only/admission_rejected/replay_rejected 固定计数，计数按校验调用而非业务请求，默认关闭时省略。此模式要求 complete_replay，不支持未经完整校验便交付订阅者的 live_fanout。

淘汰按答案 group 管理其全部 point IDs，分数、保护期、水位和周期配额见 M0 冻结。后台沿原唯一 RunSemantic worker 执行元数据维护和批量写回，前台成功交付仅更新本地有界热度。加载失败不发布半快照，维护未就绪时拒绝新画像准入并计数。加载后的恢复保护期覆盖可能未持久化的最近命中。`SemanticStats.Lifecycle` 为可选 JSON 对象 `lifecycle`，提供 ready/groups/points/active_deliveries/cycles/last_eligible/last_quota/deleted_groups/expired_groups/confirmed_hits/write_rejected/maintenance_busy/flushes/errors/memo_hits/memo_misses/memo_invalidations；另含 ready_at_ms/recovery_protected_until_ms/first_eligible_at_ms/first_delete_at_ms 与 eligible_cycles，可按 Unix 毫秒对齐有效负载窗口，0 表示未发生，不能据末次 deleted 总量推定负载内已清理。均为有界标量，不含 ID、owner 或正文。

`SemanticStats.RPC`/JSON `rpc` 累计该实例 lookup 与唯一后台 worker 作用域内实际 HTTP client 调用次数，分为 embedding/rerank/vector_search/vector_scroll/vector_put/heat_write/vector_delete/vector_other。包括失败和已取消的调用尝试，不等于远端收到的请求数、数据包数或成功调用数；memo/本地判断不增加调用数，后台画像、预热及维护单独归属 background。探针和独立管理调用不在该作用域。计数只使用固定类别，不保存 URL/标识/正文；实例存续期累计，缓存 Reset 不清零，比较窗口使用前后差值。

维护在同一个 WorkBudget 发起窗口内先尝试过期/容量删除，再用剩余窗口批量持久化热度；热度失败不得阻止后续周期尝试删除。WorkBudget 到期或 quiesce 后不再发起下一批；已准入的最后一批沿原 Qdrant HTTP/QueryBudget 完成，不因发起窗口结束而人为制造可能已提交的超时，整次 owned context 上限为 WorkBudget+QueryBudget，8 秒停止预算不变。真实 RPC 超时/错误仍记录失败。只有改变候选库集合的操作占用查询发布 gate，单纯热度写回不占用该 gate，写回快照按 revision 和 Reset 代复核，不能清除其间发生的新命中或替代组。`vector_search` 同时覆盖 Qdrant `/points/query` 和 `/points/search` 的实际 client 调用。

`SemanticInput.DeliveryContext context.Context` 表示整次 HTTP 请求生命周期，与查询预算 context 独立，不参与请求指纹、评分或序列化。受管理条目被选中后，结果 Entry 带私有的单次交付回执，交付期间不能被本地维护选中。M11 在完整缓存响应写入后调用 `Entry.CompleteSemanticDelivery(true)`，写失败、未选用或异常路径调用 false，HTTP context 结束会释放遗留回执。调用幂等，精确条目为空操作。缺少可结束的 DeliveryContext 时，受管理 HIT 保守回源，原因 delivery_context_unavailable。成功交付是服务端完整 Write 成功的观测，不声称证明远端客户端已处理。

新增查询 memo 观测：`memo_positive_hits`/`memo_negative_hits` 拆分成功 probe 返回的正/负决策，其和为 `memo_hits`；probe 分母为 `memo_hits+memo_misses`，不包含精确层提前返回、诊断绕过、probe 前已取消或 mutation gate 提前返回；probe 后才取消的请求仍可能计入，最终交付另受取消/版本门约束。`memo_entries` 与 `memo_value_bytes` 是当前驻留条目数和答案正文总字节，分别受 capacity/max_bytes 限制；后者不是进程堆总量或容器/字符串/瞬时 clone 开销。计数与原 memo/RPC 一样跨 Reset 累计，驻留量 Reset 归零。CPU profile 增加固定标签 `routecache_semantic_lane=lookup/background`，覆盖 M8 查询/唯一后台 worker 及其继承 context 的子任务；标签只归属本进程 CPU 样本，外部 embedding/rerank/Qdrant 的 CPU 仍须分别采样，不能按 RPC 次数推定。

查询 memo 使用完整输入 SHA-256 和实例库发布代，按条目数及答案正文总字节双重限额，TTL 不超过答案本身 TTL。发布/删除/Reset 使旧代失效；不能缓存取消、依赖故障、预算/并发跳过或 Unknown 复核结果。完整 trace 和标量 observer 请求绕过 memo，以保留实际依赖观测。库 mutation 与读决策发布串行协调，mutation 期间新查询保守回源并在 lifecycle 中计数；已开始的查询不会跨 mutation 发布旧决策。缓存复用仍经过精确层和当前模型版本终态复核。所有新特性关闭时保持既有 lookup 路径。

2026-11-12 完整任务组合覆盖扩展：数学记录式单位声明/换算、矩形邻边与边界基数、库存目标差额、配色比例，以及时间轴事件/日期/持续关系和完整允许集合的名词化表达，均通过带角色的 typed clause 消费。原 Question、数值、单位、所求、输出合同及 canonical facts/signature 不改；已完整证明的同义任务沿原确定性检索/重排/阈值/margin路径，不依赖 Mock 的三态意见。未解释的剩余条件、第二对象、冲突角色或不完整政策仍不能成为完整证明。

新增局部硬矛盾状态仅在某个规则已完整解析且所有数值/单位 token 都有归属之后生效：例如错误单位恒等式、已认定的几何结构基数或时钟输出维度矛盾。即使后面仍有未知句，这种已证矛盾也标为 `proven_contradiction` 的 AST 硬拒绝，不退回模型放行；试探前缀失败与旧普通 `conflict`/多解释策略不变。候选来源、知识库内容、GT、评分阈值、不同答案间隔和七围栏保持原契约。新覆盖不表示已达到某个命中率，实际收益以冻结原池 HTTP/SSE 和 GT 复验为准。

2026-11-12 v7 typed AST：显式完整格式任务先尝试有界的 token / clause 组合语法。数值与计量单位只能通过带角色的 typed reader 消费，语义谓词、已知事实、规则与所求分别拥有完整 span；词根只在声明的语法位置解释，不允许全局词袋或任意残词。普通正文空白与换行仅作证明中的 token 边界，原 Question、模型输入和输出 renderer 字面不改。代词须指向已声明且唯一的本域实体；明确第二对象、不同所求、冲突角色或未解释条件不可被引用消去。同目标可幂等重复。

v7 穷举顶层规则及局部语法分支；多个完整 AST 若类型、角色事实或所求不同，直接拒绝。完整但无法证明的规则、非规范操作、未校验属性及超出有界 token/state/choice 限额也拒绝，不能借旧解析器洗成命中。只有新语法完全不支持且没有已证冲突时，才允许旧完整语法自行重新证明。AST 到既有 Facts schema 的适配必须先验证每个临时属性的规范值（单圈、闭边界、完整 IFF、仅超额逐单位加费等）；旧 schema 无法表达的操作不准省略。完整输出契约仍由同一个独立 binder 校验，不能补正文世界事实或放宽格式、单位、回显与所有分支。

v7 保留 NoContext、七围栏、reader 重派生、原 ID/Question/FP32 向量以及全部 key-overlap、质量阈值、margin 和预算。它是有限组合语法，不承诺任意中文泛化或零错误保证；v4/v5/v6 失败题均只作暴露诊断与回归。结构证明覆盖不等于实际 L3 HIT，新的泛化验收须在本次源码与参数冻结后由独立作者另写未读问法。

2026-11-12 v6：显式格式的完整数值任务可在原语法未证明时，尝试有界的词级角色/谓词组件解析。组件声明 given/rule/request 所有权，匹配保留原 compact input 的字节位置；已解释 span 不可被后续规则再次借用。只允许标点及空白作为最终剩余文本，不把熟悉中文词任意当作填充丢弃。数值、计量单位、状态、比较方向及角色先精确规范再做重复事实的一致性检查；同一语义所求可重复提问，不同所求仍拒绝。检测词表只选择待验证的任务类型，不能据此跳过完整证明。

v6 仍独立绑定原完整输出 renderer，不从字面回显或分支补世界事实。矩形正文显式输出单位须先通过既有 rectangle binder 证明与 renderer 完全一致，才从重复的 canonical fact 字段去重，约束仍保留在完整 renderer 身份中；其他类型不可借该去重。库存的当前总量不能冒充补货目标，目标须明确希望/要求/目标或补货后的数量关系；完整名单加必要方向不等于完整许可集合，必要范围不等于充分准入。未完成的条件头只能与完整后件一起解释，不能作为独立中性词消失。比例中未量取的角色若被解释，须恰好是独立已证明的所求角色，不能同时是已知量，不能隐藏额外颜色。

原 Question/ID/向量/银行数据、`NormalizeMessages`、NoContext 证明、七围栏及全部 key-overlap/评分/候选数/双阈值/margin 均不变。旧 payload 仍以各自原 Question 重派生，无须重导。该能力是有限领域语法，不保证任意自然语言泛化；未解释的代词基准、世界条件、额外输出要求、必要/充分歧义继续回源。v5 独立失败题自此仅为暴露回归，结构签名覆盖不是实际模型 HIT，也不是新保留集验收。

2026-11-12 v5 完整任务与输出契约：在已证明原 Evidence/Session 均为空的前提下，正文按有界的角色、关系和请求子句分别解析，必须覆盖完整剩余文本；输出格式独立解析并绑定同侧正文事实。只有两侧各自完整证明后，才能以同一 typed task-view 规范词面数值、单位、否定、量词、误生的 `question_fact=?` 和最终目标。`task_relation` 同时保留全部角色事实与完整 renderer（字面文本、结果占位、单位、回显值和所有分支），不以答案相同、ID、标签或其他候选补全输入。必要条件、充分条件与充要条件严格区分，格式分支不能补正文缺失的充分性。未知条件、多个任务、额外解释/推导、未知格式、冲突的回显/阈值和未支持的换算保守拒绝，具体配置事实不删除。

v5 范围仍为有限语法：长度换算、矩形面积/周长/对角线平方、红蓝体积比例、库存目标补齐、线性超额资费、闭区间/完整允许集合判断、明确充要账户与额度规则、相对日 24 小时制时间。矩形 renderer 仅支持与两条输入边相同单位的对应维度；资费 renderer 仅支持 kg/CNY；时间 renderer 为整数分钟和明确起点第 0 天。不存在显式输出契约时保留原语法路径。旧 payload 从原 Question 独立重派生，原 Question/ID/向量、七围栏、key-overlap、评分、候选数、阈值与 margin 不变，不需重导向量。该语法覆盖不构成一般自然语言理解或数学安全保证；已暴露 v4 数据仅作诊断/回归，新的独立问法必须在本次源码冻结后另行生成。

`SemanticOptions.DisableVectorSnapshotWarm bool` 对应 `cache.l3.disable_vector_snapshot_warm`，默认 false。显式 true 仅跳过可选的整库向量快照预热；不抑制 metadata/stage1 刷新、真实检索、profile 本地更新或任何质量门。`SemanticStats` 新增固定 JSON 字段 `vectorwarm_enabled`、`vectorwarm_ready`、`vectorwarm_entries`、`vectorwarm_attempts`、`vectorwarm_success`、`vectorwarm_errors`、`vectorwarm_result`。ready 仅表示本 Reset 代完整快照发布（空库可 true），local add 不置 ready；entries 为当前驻留数，不证明完整或有效条数。失败保留原快照和 ready；optional warm 失败不进入前台 failures/timeouts/breaker。Reset 清状态/计数并隔离旧代完成。

`vectorwarm_result` 固定值为 `not_started/disabled/loading/ready/timeout/canceled/too_large/incomplete/invalid/error/superseded`；L3 未构造时 Stats 为零值且 result 为空。禁用不计 attempt；无 loader/容量不能启动时可保持 not_started，旧代/作废任务不承诺 attempts 等于 success+errors。等待 stage1 ready 不能证明 full vector warm 完成；若启用，首个 warm 已终结可由 attempts>0 且 result 非 loading 判断，但不代表成功。改变开关不使不存在的预测快照成为完整快照，不宣称质量或延迟收益已验证。

2026-11-12 v4：低层原始槽位解析与 `NormalizeMessages` 不变。在各侧原始完整问题独立证明单一封闭任务、且明确证明原画像无 Evidence/Session 后，高层 task-view 才可规范角色数值、任务内量词作用域及误生的 `question_fact=?`；具体配置事实不删除。query、writer、旧 payload reader、stage1、hybrid 与最终 target 共用该投影，旧 relation 字符串未变化也重算，按 copy-on-write 不修改共享旧槽位。不能先删限制词再证明完整性，额外输出格式、推导要求、多条件/多任务、未知语法保守拒绝。

v4 任务范围：库存“当前只有N件”仅陈述确切库存数；完整比例 `1:k` 的隐含 1 按角色补入数量，真实数值和单位独立保留；明确穷尽的允许集合成员判断不当作向量集合配置属性，开放“包括/例如/至少S”不等同闭集；矩形只在面积/周长/对角线平方三个对称任务里规范数值—单位配对的排序多重集，准确处理语言性“两边”的2，不删除真实边长2。未标邻边的两个物理不等长度可证明邻接，等长（包括跨单位物理等长）仍歧义，明确邻边/长宽时可同长。线性计价绑定免费额度或基础费、超额单价、usage 与各自单位、CNY总费用目标，`超出部分`仅为完整费率定义域，不合并部分支付、取整、税率或其他额外规则。

账户“只有…才…”、“操作要求…”、“必须同时满足…”在完整状态/额度语法中统一为 `necessary` scope；“只要…就…”/“即可”不能归入，未知或充分作用域保守为 `?`。必要条件匹配不蕴含满足条件就必然许可，缓存答案本身仍需独立正确性验证。原生扩写仅在完整结构被识别时获得同一证明。数值输入形式限定64字节后才进入精确有理数运算，超界不舍入、记歧义；这不是新增运行时调参。

v4 Qdrant payload 增加可选 JSON boolean `closed_context_free`：true 只表示 writer 已证明原 `evidence`、`session` 均为明确空字符串，不证明任务/答案/身份正确。reader 仍检查实际已加载字段；非空、类型冲突或未知上下文不能借用已存的投影槽位，恢复原视图并将该闭合关系标为 `?`。旧 payload 无 marker 时，只有实际两字段均存在、类型为字符串且空，才能获得证明；不能由默认空 struct 猜测。闭合任务真实查询读取 session 以验证；stage1 元数据载入可瞬时读取旧 session 后丢正文，仅持有证明位。向量预测快照仍不请求/保留历史正文，只携带该标记；旧库缺标记时可选预测保守不投影，真实查询及 stage1 仍可从原字段确认，原生向量/答案无须重导。原银行不自动迁移，测试 clone 若派生 marker 必须审计原字段存在性、类型和空值，并证明除 marker 外数据不变。

目标 memo 的请求内身份同时包含 Question、Evidence、实际 Session 与上下文证明位，不跨不同历史状态复用。题文、模型输入、ID、七围栏、答案、分数和默认阈值保持原契约；否定/金额/单位/名词目标及其他适用性门仍独立执行。

有限长方形任务绑定长/宽各自的明确正数值和长度单位、明确所求 `area` / `perimeter` / `diagonal_squared`，以及具体输出单位和维度；面积与对角线平方虽同为平方单位，仍是不同任务。只覆盖完整单问有限语法，未知几何所求、错误单位维度、缺边、非正边长、额外条件或多任务记 `?` 并保守回源。无数值的公式/性质等普通概念问答不触发。不同计量单位不按物理结果换算合并，原数字/单位等硬门不放宽；这一约束不是通用几何解释器。纯派生关系升级可由 reader 从旧原生问题重算，无须重导向量。

有限时间任务另绑定“已知开始或完成事件、相对第几天、有效24小时制时分、明确分钟/小时时长、所求事件”，同一组时间数值的正推完成与倒推开始不能共用关系；多步、时区/夏令时、无效时分或不完整语句保守回源。这是相对日时间算术约束，不是一般日历/时区解析。

2026-11-11 新增附加 `task_relation` 硬约束：明确完整的有限中文任务语法可绑定长度换算的数值/源单位/目标单位、体积比例的角色/系数/已知量归属/所求角色、账户准入的要求状态/事实状态/额度比较与各数值、集合的允许或禁止策略/成员/请求值，以及库存的目标补齐或到货累计及数值角色。不是一般自然语言数学解析器；不在这些任务范围内时沿旧逻辑，已识别任务但语法不完整、多步、多规则或归属不明时记 `?` 并保守回源，任一侧 `?` 都不能因相同而通过。原数量、单位、否定、目标、七围栏、阈值与 margin 继续独立生效，关系相同不保证其他门放行，也不按计算结果或 gold 标签合并关系。

原生 profile 的两条构建路径生成该字段；读取候选及第一阶段载入时按条目原问题重算，不能借旧槽位绕过。因此纯 `task_relation` 语法升级可重启 reader，从旧原生库重新派生，无须重写向量；持久 payload 可能仍为旧版本，应分别记录 writer/reader 身份。若基础 quantity 等槽位变化（如闭区间冗余2修复），仍须原生重导受影响记录或新库。旧证据保留。有限长度单位为毫米/厘米/米/千米及精确拼写 `mm/cm/m/km`，体积单位为毫升/升及 `ml/mL/l/L`，不把 `ML`、`M` 等其他大小写当相同单位。有限比例为单个两角色体积关系；未知单位、多角色、多步或额外条件拒绝，不承诺覆盖所有货币/质量/运算关系。触发还要求明确数值任务证据，普通概念定义、库存策略或账户规则问答沿原逻辑。库存只覆盖明确的目标差额与新增累计，不泛化所有加减。

2026-11-11 闭区间召回修正：仅在相邻完整短语 `闭区间是/为 [明确数值下界, 明确数值上界]，两端都/均包含。` 中，不把冗余“两端”的“两”额外当作事实数量 2。真实端点 2、设备两端、端口个数、非闭区间、非相邻或未完整结束的短语仍按原数量规则提取；闭开区间与是否包含边界不据此等价。该规则不是一般算术/单位方向解析器，不改共享消息规范化、阈值和其他槽位规则。旧 profile 已持久化多余 quantity=2 的记录须由原生 writer 重导或在新 collection 重建；保留旧证据，不能只换 reader 认为槽位已更新。

`Options.ReadOnly bool` 对应 `cache.read_only`，默认 false，在构造时固定。true 时 `Lookup` 仍允许正常策略下的读取并设置 `Decision.BypassOnly=true`；`Store`、`StoreSemantic` 及所有 L1 正文提升均跳过，L3 命中也不能经调用方晋升 L1/L2。`RunSemantic` 继续读取已有 Qdrant 记录、更新元数据/向量快照与 payload 索引；不入队新 profile。原始键、七围栏和命中门不变，不通过 ForceBypass 实现。保留本地 singleflight 的临时结果交付，`JoinHandle.Complete`/`GetOrCompute` 不持久存答案；只读实例不启用依赖 L2 写回的 Redis 跨副本选主与轮询等待。显式 Reset、过期清理、模型失效仍沿原管理授权执行，此选项不是数据库写权限控制。静态知识库应由独立可写导入实例完成原生入库并停止，再用同一 collection 启动只读评估实例，不能把这种模式当作在线学习。

`SemanticVectorStoreOptions.HNSWEF int` 对应 `cache.l3.vector_store.hnsw_ef`：0 省略 Qdrant 查询 `params`，保留原生默认和原请求字节；正数经 `params.hnsw_ef` 传入全部普通/收窄原生查询，并进入检索共享身份；负数或非 Qdrant 的正数配置拒绝。它仅调节近似检索搜索广度，不改变候选数、过滤器、判分或安全阈值。collection 的 HNSW 建库参数不由该字段配置。

2026-11-11 答案身份修正（2026-11-15 补齐对象成员排列等价）：`semanticMargin` 仍在原有完整重排候选批次内比较最佳项与首个不同答案的融合分差。原始 `Entry.Value` 相同先走原快路；只有严格识别的完整 `chat.completion` JSON 可忽略顶层 `id`、`created`、`usage` 后比较，其余字段（含 `model`、`system_fingerprint`、全部 choice/message/tool/refusal/finish/结构化内容）保留。JSON 对象成员顺序规范化，数组次序和 primitive token 保留；顶层未知字段、重复 JSON 键、非法或非约定形态回退原字节；数字不经过 float64。实际回放正文、profile ID、候选批次、槽位/目标/七围栏和双分数阈值、margin 阈值不变。M11 传入原始完整 JSON；SSE 由 M11 重建成完整 JSON 再交 M8，详见 M11 缓存值契约。验证须包含真实 SSE 重建夹具，以及内容、数值、工具、拒绝、finish 和未知格式的反例；仅能消除可证的传输元数据差异，不能把相近含义当成相同答案。

2026-11-11：`SemanticServiceOptions.MaxResponseBytes`（embedding/reranker）和 `SemanticVectorStoreOptions.MaxResponseBytes` 为单个依赖响应字节上限；0 为 `DefaultSemanticResponseMaxBytes = 64 << 20`，负数与 `MaxInt64` 非法。各依赖拒绝自动跳转，错误文本脱敏且保留错误链。内存 `Get` 返回元数据快照，正文只读共享；`ExtractParams` 错误类型返回错误，调用方须绕过缓存。细节及持久化缓存升级要求见文首审查记录。

2026-11-04：确定MISS预筛以既有semantic top-k重排批次为范围；只有每个批次候选都至少违反本地语义绝对门或主张目标门时，才省略重排。全低分仍报告`low_score`；存在高分候选但全部高分候选目标不兼容时报告`target_mismatch`，`Score/Margin`为0，不冒充已测重排终态。任何潜在可命中候选存在时，完整批次（含低分或目标不兼容竞争者）仍参加原重排、融合和margin。向量预测采用同一必要条件仅跳过可选投机，真实检索、全部命中门、阈值和容量不变。Observer开启时，仅复用`rerank.mode`增加`mixed_veto`（原完整候选集已分别违反不同必要门）及`shortlist_veto`（完整集有潜在可行项，但原top-k批次无可行项）；原全低分/全目标不符预筛的mode保持空串。这两值证明真实检索后的本地早退和最终前台重排helper未调用，不证明此前未启动可选投机/RPC；投机仍按原生命周期取消，真实工作及清理未知时保持null，Caller/Work/GateWait/SharedWait/RPC不补0。Observer关闭不做分支归因、不返回快照。

2026-11-03（v14 occupancy 增量）：旧标量字段保持，固定快照现504B（≤512B），JSON设计上界经批准由1024B改为1536B，仅用于容纳新增事实，不扩任何资源门/窗口/8MiB读取上限。边界实测：时长最大宽度且新增项null为1064B，新增项全最大宽度为1215B，冻结4/32/1024/1s范围为1045B；旧1024B失败日志保留。不截断或省略缺测字段过门。

新增JSON `workflow` 为null或 `{selected_limit,active_keys,memo_hit}`：limit/keys是uint16，转换前越界则整项null；memo_hit是准入那次真实缓存检查bool，未检查为null。active_keys在现有owners锁内、插入/增加引用前取len(owners)，与本次选定limit同时记录，不扫描keys。`workflow_pool`、`rerank_pool`各为null或 `{used,limit,continuations}`，类型int16；used/limit取len/cap，实际应满足0≤used≤limit，continuations保留负异常，转换前溢出整项null。workflow_pool在workflow决策之后顺序采共享模型池，不与owners/memo构成同锁原子快照；rerank_pool由底层实际worker在gate返回时发布，成功used含自身槽，若是continuation门则continuations含自身等待者。未观测首建worker、未完成取消或memo未入池时保持null；不能拿rerank样本冒充workflow同时刻状态。

`SemanticStats.SlotObservation` 经现有 `/debug/cache` 自动出现在 `semantic_l3.slot_observation`：null或 `{epoch,coverage:"observer_workers_only",classes:[...]}`。epoch是本cache计数代uint64正整数，Reset分离旧代释放；不同进程/代不可直接差分。固定5项的身份键是`class`：embedding/continuation/speculation/profile/vector；前4的pool=model，vector的pool=vector。current独立vector32配置下continuation是前台rerank；共享vector池配置也可能包含vector continuation，不能泛称RPC计数。

每项固定键为 `class,pool,acquire_calls,hold_started,hold_finished,active,hold_ns,first_acquire_call_elapsed_ns,last_acquire_call_elapsed_ns`。count与ns累计值均int64；acquire_calls按观察到的准入helper调用计（profile一次调用内部可重试），不等于请求数/worker launch/RPC；hold_started/finished仅实际取得同一槽后的拥有者计一次，分类互斥，profile整任务持槽只算profile，spec与前台共享同一worker不会重复算。hold_ns在真实释放后累计完整槽寿命，含服务、拷贝/解码/取消清理，不是原Work服务函数wall。active为当前观察到的未释放拥有者。首末acquire时刻用M8 `semanticStage2Clock`单调原点+1纳秒记录，未有该类observed call时为null，不由remaining/caller反推。字段为独立atomic读取，不保证同一快照代数恒等。

finished均值只可用hold_ns/hold_finished（分母0为未定义）。同epoch前后差得到的是该段内完成拥有者的完整寿命均值，可能跨越前界；未完成右删失，必须并列前后active、started/finished及coverage，不称窗口占用积分或全池完整均值。未见marker的legacy worker保持未测；coverage永远不是all_workers。请求Observer仅显式传给本lookup投机worker；profile仅继承输入marker或本请求实际lookup非nil Observation见证，并只保留zero marker，不保留返回快照引用。没有sticky实例开关。关闭不加观测timer/counter；helper关闭分配实测0。新Stats单次示例1005B，仍服从既有body cap。actualRPC归属未扩充，不能用slot计数或query bool替代。

2026-11-03（Round004 scalar observation）：`SemanticInput.Observer *SemanticObserver` 为可选请求级数值观测标记，调用方可传 `&cache.SemanticObserver{}`；nil 不增加观测 timer/map/log。`SemanticLookupResult.Observation *SemanticObservation` 是返回后不可变的固定快照（v14为504B，≤512B）；不含候选、提示词、租户、凭据或向量，不启用 `SemanticTrace`。调用方负责开关和将快照随同一 request_id 写入既有 access；默认不启用，不改变任何 HTTP 头、Reason、准入、预算、容量、模型输入、memo key、索引、排序或取消条件。进入私有 semantic lookup 前的精确命中/禁用/门控可能无快照，调用方不得补零。

JSON shape：`{v:1,admission:{site,subgate,wait_ns,remaining_ns},embedding:{mode,status,gate,caller_ns,gate_wait_ns,shared_wait_ns,work_ns,remaining_ns,rpc_started,rpc_done},vector:{同embedding},rerank:{同embedding}}`。所有时长为本进程单调计时的纳秒；`SemanticObservedDuration{NS,Observed}` 在 Observed=false 时序列化为 null，真实测零为0；remaining_ns 是带 deadline 时的剩余值，可为负。admission 入口 Wait 是所标 helper 的墙钟（含workflow键计算/锁等待），内部依赖失败则复制实际 gate 等待；入口 Remaining 为门处、内部终结为 query 返回点，dep Remaining 为 worker gate 处。Caller 为该请求完整 helper 历时；SharedWait 仅进入共享 select 至其返回，new 与 join 都可能有；GateWait 为实际准入 helper 历时，不配依赖门则 null。Work 为准入后原服务调用历时，含构造、连接、上游排队、读体和解码，不等于模型 CPU。

mode 固定为 `""/direct/memo/new/join/rejected/refresh_retry/speculative`；status 为 `""/completed/canceled/deadline/failed`。gate 为 `""/not_required/acquired/canceled/deadline/error/busy_unclassified/continuation_waiting/priority_race/pool_full/acquire_timeout/retired_capacity`。admission.site 为 `""/entry/workflow/query_pool/embedding/vector/rerank`；subgate 为入口 `breaker_open/min_budget`、workflow `acquired/unlimited/capacity/canceled/deadline`、query_pool `acquired/acquire_timeout/canceled/deadline`，或内部失败 gate；共享 worker 未观测时为 `busy_unobserved`。空串表示未进入/未观测，不能当作已通过。

RPCObserved=false 时 rpc_started/rpc_done 为 null；已观测时为 bool：started 在真实 HTTP Do 前置位，done 表示该 attempt 返回（含失败/读体失败），不是成功标志。memo 对本次调用两值均 false；new/join 共享的 bool 描述同一底层工作，不能逐请求求和当 RPC 总数。未观测首建工作、取消前未完成的 worker、投机工作和多次 refresh/retry 的合并 worker 事实保守缺测；refresh_retry 只保留 Caller 与末次可得 Gate/Remaining。投机复用仅量 apply Caller，不能把已有投机工作 elapsed 冒充 apply 等待或 RPC。每项报告必须带 observed/eligible/total 覆盖，null 不补0；嵌套/并行段不能相加求 TTFT，分位数不能相减。worker 只发布私有完成事实，关闭 done 后请求复制；取消立即返回，不等补齐、不在快照后写接收器。现有统计、完整 trace 及其受限开关保持原义。

2026-11-03（Round003 v10）：低层 `extractSlots` 与 claim 词法提取保留原始量词。仅在高层任务视图中，对完整单问句后的封闭泛化收尾（如“只需回答这一项”），再要求既有 v7 embedding 文本 helper 完整覆盖稳定配置事实；无 Evidence/Session、已知前导语/主体/属性/关系/配置范围/全部残余词都成立，才在私有 Question 解析副本中删除该收尾的精确 `only`，不扩展既有词表或事实识别。未知上下文、英文/XML 残余、引文、多行、多问句、观测与具体输出限制保守回退。query/profile 的任务量词槽位与 Stage1 posting 同步；最终 claim 仍对私有 Question 副本加原 Evidence 执行原断言流程，不以问题量词覆盖其他约束。原始 Question/Evidence/Session/Value、记录身份和实际模型输入保持原路径，Value 不新增语义判定；正文真实 only/once/总量/每次每批、其他槽位、真实检索、分数、阈值及 margin 不放宽。去掉输出 only 后仍缺少真实 once 的请求继续被最终目标门拒绝。升级需重建旧 L3 索引/缓存；离线兼容覆盖不等于 HIT 或性能验收。

2026-11-03：新增仅供 embedding 计算的有界配置事实规范化。真实模型输入及对应 vector memo/profile 计算 key 使用同一 `semanticEmbeddingModelQuestion`；现有 `semanticModelQuestion`、原始 Question/Evidence、profile 存储 ID、reranker 输入及全部命中门保持原语义。仅无 Evidence/History、单一明确的稳定配置属性取值问句、完整覆盖的请求/配置前导语和属性词法、已知层级可规范化；运行期条目/向量/单次候选数量、实际观测、未明确配置/设置的当前状态，以及普通存活时长/维数之外的最大值或上限问法均保守使用旧模型输入。修饰语必须属于该主体的已知关系：非缓存主体的进程内/共享/本地等部署范围不丢弃；缓存/集合的每批、每次、每条等上限不转为总容量；向量的逐项维数只接受紧邻向量/记录的已知单位，重排不把每条候选属性转为候选总数上限。未知残余词、实体/数值/单位/版本、否定、额外条件、多问句、引文/代码/多行也保持旧模型输入。默认/当前配置及量词区分，完整输出要求后缀保留。计算 key 仍绑定服务 endpoint/model/凭据摘要与七围栏，并新增 Evidence/History 隔离；profile 计算 memo 也使用该完整身份。

该变化会改变 embedding 向量及派生 dense 分数，不能声称分数数学不变；绝对门、权重、margin、真实 store 检索路径、独立原文 rerank、答案竞争、TTL/epoch/取消及资源/容量预算不放宽。既有在途真实检索仍可共享工作，但不缓存已完成候选/答案。升级须使用新二进制并重建向量/缓存状态。真实 HTTP 定向 fixture 已验证模型实际输入与计算共享，不能代替独立正确性或性能验收。

2026-11-03：中文一至四级紧邻 `缓存`、`共享缓存`、`本地缓存`、`内存缓存` 或 `语义缓存` 时，整体识别完整层号，作为对应 `L1` 至 `L4` 的别名提取，不再同时作为审批等级。完整数词链中的多位、财务、传统或不支持写法，以及不定、比较、相对层级，使用内部 `cache_layer` 不确定标记 `?` 并保守拒绝语义复用；不得截取数词末位，或回退到可被同句审批等级吸收的 `tier`。这一级、那一级等指示表达不表示 L1，仅可由同一子句内紧邻的明确层级语境绑定，例如进程内那一级绑定 L1、跨副本那一级绑定 L2；另一子句不能供给层级，相对的前一级、后一级不由绝对语境直接转换。不确定层号即使与自身比较也不能证明兼容；最终复核还从原问题重新检查，防止旧序列化槽位绕过。无“第”的“一层缓存”等数量描述不映射为 L1。其他位置的中文等级仍按原审批等级比较；缓存层缺失、异层、顺序和数字冲突的拒绝语义保持。此项改变槽位提取，升级须重建旧 L3 数据或清空缓存；旧数据的 `tier` 不会自动迁移。未改变分数阈值、margin、查询预算或并发边界。

2026-10-29 修正：同步预算取父deadline与当前预算的较早值，不能因父deadline较长而失效；MissCorpusRecord新增tenant_id、parameters（OpenAI生成参数对象）、extra，预热使用ExtractParams并保留隔离围栏；共享任务仍按既有等待者生命周期取消。

命中后的主张校验只提取现有规则使用的 quantifier/target，复用完整槽位提取的同一实现；不再重复计算日期、数值、单位、实体等未使用维度。硬门仍完整提取所有槽位，其他类别的 `claimScopeValue` 保持完整提取。随机及固定样本对照两种路径的量词/目标结果。

目标槽位正则先检查其必需的原文字面触发词；不存在触发词时跳过不可能匹配的正则，有触发词时仍使用原正则提取全部匹配。固定及随机样本验证提取结果一致；未改目标词集合或目标校验规则。

2026-10-13：`SemanticInputFromKeyInput` 在独立复制的消息字节上保存解析结果及 SHA-256；每次使用前验证当前字节，发生修改则重新解析。上下文裁剪、围栏、知识版本和槽位仍逐次计算。单次 lookup 内只按候选当前 question/evidence 复用目标校验；不跨请求保存判定，不复用答案、TTL、分数或 margin。主张槽位每侧只提取一次，目标一致性规则不变。

2026-10-13：独立Qdrant检索池开启时，在途密集检索合并记录容量取模型并发、独立检索并发和已有画像队列容量的最大值，覆盖已准入的热检索链等待区，避免记录仍按模型并发限制而让同一实际检索排队重复执行。共享池缺省行为保持；真实HTTP工作仍受原检索池限制，所有预算、取消、刷新/Reset、围栏、槽位、独立评分及margin门保持。只共享在途实际检索，不保留已完成候选或答案。

2026-10-12：L3消息内容直接从JSON解码输入切片提取文本，省去每条content的中间RawMessage拷贝。仍调用既有文本提取规则；系统/developer范围、最后user问题、tool/function证据及先前对话分界、空值与不支持的多模态部件处理均保持。解码结果独立拥有文本，不引用可变输入缓冲；无变化于键、槽位、隔离、评分、TTL或命中判据。

2026-10-12：`SemanticVectorStoreOptions.SearchConcurrency`（配置`cache.l3.vector_store.search_concurrency`）为0时保持原共享依赖闸门；正数仅允许Qdrant，创建独立有界密集检索池。模型embedding/reranker及画像仍受原`MaxConcurrentQueries`限制；向量检索等待消耗本次QueryBudget，不延长调用deadline。两类资源总并发可达两项配置上限之和。共享等待者不重复占槽，错误/取消/Reset释放实际工作的检索槽；容量与等待队列仍分别由检索池及现有有界workflow限制。

2026-10-12：Qdrant 在途检索合并键只包含实际密集检索使用的存储身份、七维围栏、向量、候选ID顺序、limit、超时及历史是否为空。原始question/evidence/history文本不参与HTTP密集检索，不再阻断相同实际检索的并发共享；每个调用仍使用自己的原文独立计算稀疏/会话分数、槽位、目标、TTL及margin，不缓存完成检索或答案。

2026-10-12：embedding/profile 和 reranker 的模型输入移除句外、完整独立的礼貌前缀/尾句；对完整匹配的单一引用主题、显式正数数量的概括请求，识别“说明要点/概括结论/归纳信息”等有界等价问法。主题原文、主题内事实/数字/否定、题号及要点数量完整保留；未知附加约束、多主题、多行或代码不归一。“最多N条”可复用同主题恰好N条的请求，反方向拒绝。模型计算按实际输入复用；原始 Question、检索身份和答案保留，各请求仍实际检索并独立经过完整围栏、槽位、双分数和竞争答案 margin。不存在按意图标签或题号直接返回答案的路径。这里识别的是概括内容等价，不承诺句数/版式逐字相同。

后台 profile 完成的有效 embedding 可填充同围栏、同实际模型输入的有界向量 memo；取消或 Reset 旧 epoch 不发布。无历史/工具证据的已识别概括请求，在 profile worker 现有依赖名额内同步预计算其单文档真实 reranker 分数；使用已有 QueryBudget/服务超时、TTL/容量及 epoch 保护，失败不影响落库。仅复用计算结果，不替代真实检索和命中判定，不创建越过 worker 名额寿命的脱离任务。

profile 写入及索引刷新仍取消旧在途检索；调用预算尚有效时以最新候选计划重新进行真实检索，总预算不延长。Reset/停机独立使用不可重试 epoch，旧调用直接取消；原共享预算超时身份及熔断归属保持。

2026-10-11 演示回归：明确数量及量词直接修饰、且目标名词处于句尾/标点前的目标（如“三个要点。”）纳入 `slotTarget`，与“要点是什么”使用相同目标复核；数字、否定及目标差异仍拒绝。该目标复核按当前文本重新提取，不依赖旧存储槽位。批量预测若所有候选已被现有目标复核拒绝或语义分上界不足，跳过可选推测重排，仍执行真实向量检索及原有最终判定。Qdrant 元数据 `question` / `expires_at` 可用于隔离演示集合的预热完整性核查，禁止把集合条目数当作命中率。

Qdrant可选推测任务使用非阻塞依赖准入，最多占用配置容量的一半，空闲不足时不启动/不排队。实际embedding、向量检索和最终rerank仍可使用完整配置容量；共享模型结果的等待者不重复占槽。推测未运行或因忙退出时仍以实际检索的候选执行常规重排，不削减评分/间隔/围栏门。容量从现有`MaxConcurrentQueries`派生，无新增硬编码可调阈值。

已完成embedding的实际向量检索/最终重排等待容量时，新的独立embedding任务立即跳过，避免持续新流量饿死检索链的后半段；已有相同输入的共享等待者继续复用，不重复占槽。等待计数按实际依赖工作者维护，取消与准入失败均归还计数。

新的独立embedding仅立即尝试空闲容量，不加入依赖等待队列；向量检索/重排续段仍在`AcquireTimeout`上限内等待。这样新流量不能提前排在已完成embedding的任务前面，忙时直接failure-open回源；共享embedding等待者不受此独立工作准入重复收费。

Qdrant第二阶段另限制未完成的独立检索链数量。冷 embedding 的容量取`MaxConcurrentQueries`；已命中当前同围栏、同实际模型输入且未过期的 embedding memo 时，链记录容量取 max(`MaxConcurrentQueries`, `ProfileQueueCapacity`)，避免把已完成模型计算的轻量检索误按冷链限流。完整围栏及question/evidence/session一致的调用仅共享有界准入计数，各自执行真实检索、评分与答案判定，不共享lookup结果。不同输入忙时立即回源；最后一个相同输入调用结束时归还该链容量。实际依赖工作者仍由原有信号量单独限流，取消、重复释放均不泄漏链记录。

2026-10-11 L3 运行时修正：后台画像持续查询时延后 max(QueryBudget, stage1.IndexRefresh) 后尝试空闲名额（Stage1关闭时用QueryBudget），随后仅争用空闲的共享依赖名额，避免持续查询让学习永久饥饿；完整画像持有一个名额，前台与后台总并发不超过 MaxConcurrentQueries。画像模型请求和向量写入继承 worker 取消信号，已取消上下文不复用向量继续写入。单候选投机重排在总容量大于1时与 embedding 并行；元数据目标不匹配仅跳过投机，仍以真实检索判定。七维围栏、槽位、TTL、分数与竞争答案 margin 校验保持。

2026-10-10 当前实现基于回退后的 v8：Qdrant 第二阶段改为实际依赖工作占并发名额，共享等待者不重复占用，其他 store 保留逐 lookup 准入。相同元数据刷新仍取消在途检索；保留刷新在途请求和目标词预筛仍未启用。本轮独立恢复 payload 索引及共享预算错误身份。

第一阶段按原槽位顺序筛选；围栏内所有条目极性一致时，通过既有精确计数复用只读围栏桶，交集从较小集合迭代并按较小集合分配。不修改共享 posting；过滤条件、拒绝归因、LocalBudget 与新鲜度规则保持。

L3 文本裁剪未超限时直接返回原文，超限时保留相同首尾 rune 与标记；非法 UTF-8 保留原替换字符语义。候选评分只在单次 lookup 内复用词元集合及已计算的 dense 分数，不跨请求保留文本、候选、答案或决策；所有评分、围栏和硬门不变。

`(*Orchestrator).SemanticEnabled() bool` 只读报告是否已构造 L3（nil/关闭为 false，shadow 为 true）。M11 可在 false 时跳过无人消费的 `SemanticInputFromKeyInput` 构造；不改变精确键、策略门控、命中/失败计数或开启 L3 时的七维围栏。

Qdrant 在途合并的共享工作预算耗尽属于本地预算超时：所有等待者保持 `Failed/TimedOut` 与 timeout 计数，调用预算尚有效的较晚等待者也不触发依赖熔断。真实依赖错误仍参与熔断；取消、重置隔离与候选验证保持。

未显式设置独立向量池时，Qdrant 路径的 `MaxConcurrentQueries` 限制实际执行的 embedding、向量检索和重排依赖工作总数；设置`VectorStore.SearchConcurrency>0`后，密集检索改用独立池，模型/画像保持原闸门。共享等待者和已完成的向量/重排分数复用不重复占名额。每个请求仍独立执行历史、围栏、槽位、分数、目标和 margin 校验。准入拒绝只计 busy/budget，不计依赖故障；调用预算和取消保持。其他 store 保持原逐查询准入。

`skips.busy` 保持拒绝查询的计数单位：共享工作拒绝时，每个实际收到拒绝的 lookup 各计一次，工作本身不重复计数。v14/v15 诊断版本曾按拒绝依赖工作计 busy，不能与原版本的查询计数直接比较；最终实现恢复原口径。

历史实验（已回退）：后台刷新发布相同的完整元数据快照时只更新新鲜度，不取消在途检索；元数据变化、profile 写入和 Reset 仍使在途结果失效。过期或不完整索引仍升级到第二阶段。

`ProbeSemantic` 使用原有 `Embedding.Timeout + Reranker.Timeout + QueryBudget` 总启动预算完成冷启动依赖契约检查，受调用方更短 deadline 限制；运行时每个依赖的独立超时保持原配置。

候选评分在单次调用内复用相同文本的词元集合，不跨请求保留历史或分数；分词、Jaccard、权重、候选排序和全部硬门保持。共享 embedding/重排工作由较短 `QueryBudget` 耗尽时，所有等待者保持本地预算超时身份；更短的依赖独立超时仍参与依赖熔断。

### 构造

2026-11-12 默认关闭的答案复核影子接入：`SemanticOptions.ReuseShadow SemanticReuseShadowOptions` 由 M12 从 M0 的 `cache.l3.reuse_shadow` 有效配置映射。公开类型字段如下：

```go
type SemanticReuseShadowOptions struct {
    Enabled bool
    Mode string // empty/shadow (default), or explicit enforce
    Endpoint, Model, APIKey string
    Timeout time.Duration
    MaxResponseBytes int64
    MaxCandidates, MaxConcurrent int
    MaxCalls int64
}
```

2026-11-12 后续显式放行接入：`ReuseShadow.Mode` 空串按 `shadow`，只允许 `shadow/enforce`。`enforce` 必须同时启用缓存、L3、复核器且 L3 自身为 enforce；默认关闭和既有影子语义保留。未知任务的新 enforce 路径执行完整只读检索、重排、原始字段明确冲突/围栏/上下文/输出合同与答案完整性、绝对门与保守竞争答案 margin，模型 Equivalent 后还复查取消、TTL 和编排器当前版本才可返回真实 L3 HIT。Different/Unknown/调用异常/预算或并发不足均 MISS。此路径不得提前发布旧 Stage1 definite_miss 通知；原本地索引结论仍真实记录于trace，不能伪造一个候选结论。无法代表新完整决策的旧 Progress 通知在此请求省略，调用者须等完整查询/context；普通路径和 shadow 通知语义不变。

`Timeout` 是整个同步复核任务（检索、重排、复核）的总时限，仍遵守原调用 context；enforce 还受原 `QueryBudget/SyncBudget` 共同限制。不剥离取消，不创建后台队列。M0 的零值有效默认依次为关闭、shadow、空连接信息、1000ms、65536字节、2候选、2并发、1000次进程内复核调用预算。M8 对直接启用但不完整/越界参数拒绝构造，不静默猜测地址。只评估未能完整证明的无历史/无独立证据单问，已证明不兼容候选保持拒绝；仍复核七维围栏、有效期、原始上下文与输出要求。**mode=shadow** 时 `Equivalent` 仅计数，永不赋予真实 `Hit/Entry/Score/Margin`，不改变原拒绝或写回；显式 enforce 只在本节列明全部额外门通过后签发真实结果。并发满立即跳过，复核调用预算耗尽不再请求；调用预算按进入复核的保留名额计数，取消可使保留名额未实际出站。所有新出站禁用环境代理、重定向与重试。

新 enforce 入口仅限有效、已知显式输出合同、`task_relation=?` 且 AST 零候选且 `HardReject=false` 的正文语法未覆盖；AST 冲突/多解释/资源限制、完整 AST 但 renderer binder 拒绝、其他未知/缺失关键槽位、无同围栏记录均沿旧 MISS，不交给模型洗白。原关键词零重合是检索启发式，不能当作任务明确不同；在上述有限入口中允许继续真实向量检索。其余原单侧关键缺失、未知层级、否定、数值、日期、版本、单位、所求/量词冲突保留。唯一格式解析细化是：双方相同且有效的 renderer 已独立绑定输出要求时，量词比较从各自原始正文提取，避免把“请只答”的输出格式 `only` 误当正文主张范围；不丢弃任何正文量词。重排最多原配置与复核候选上限，未重排的竞争答案按语义概率上界进入 margin，不按模型意见删对手。最终固定已重排 Top-1，扫描所有不同答案取最大竞争上界，不能将未重排项切成 winner。Reset 使用前后代号禁止跨代或重置中的结果放行，Quiesce/调用者取消同样禁止；编排器提供私有当前版本终态复检。成功只增加一次主 `hits` 并记回放摘要，不把旧本地拒绝计为主终结拒绝或 false-negative-source；原 plan 真值保存在 trace。已有依赖失败沿原 failure/timeout/熔断口径，复核器本身异常单独诊断且仍 MISS。

`SemanticStats.ReuseShadow *SemanticReuseShadowStats` 是可选脱敏计数快照，未启用为 nil；包括完整证明/明确冲突/未能证明、候选/复核三态、并发/预算/取消跳过与影子延时，不包含问题、答案、密钥或URL。`RequestSemanticQuiesce` 同时停止新影子、取消在途任务并关闭复核器空闲连接。原 staged 执行核可在原 Stage1 拒绝后取消调用，因此影子可能被取消而无结果，不能称为 staged 全覆盖；离线独立实验可显式选 legacy，禁止为获取影子结果绕过调用者取消。

影子子对象的 JSON 字段为 `enabled/closed/active/evaluated`、`compatible/incompatible/unproved`（逐候选的三态关系；完整可证的原请求直接沿旧路径，未额外计为影子评估）、`candidates/calls_reserved/equivalent/different/unknown`、`busy_skipped/budget_skipped/canceled/context_rejected/no_candidates/unsupported_answer/errors`、`latency_samples/latency_p95_ms`。`unknown` 包含模型 Unknown 与检索/传输/取消失败，`canceled` 可与错误计数重叠；不能将这些非互斥计数相加充当请求分母，`calls_reserved` 也不是实际出站数。延时样本容量沿用既有 `Tuning.FPSampleCapacity`。初期仅支持完整、唯一 choice/index 0、`finish_reason=stop` 的 `chat.completion` 纯文本 assistant 答案；不支持的 SSE、工具/拒答、多模态、截断或未知封套只记 `unsupported_answer`，不裁片送模型。影子重新从原 Question 重建槽位，不依赖序列化槽位掩盖已知数值、单位、否定、所求或量词冲突。网络只读既有库，不改 ID、Question、答案、向量、阈值或旧判定结果。Equivalent 计数不表示通过原 margin 等全部真实放行条件，也不证明语义准确率；真实模型评估本轮为 NOT_RUN。

| 接口 | 语义 |
| --- | --- |
| `New(opts Options) (*Orchestrator, error)` | 创建编排器。`L2Driver == "redis"` 时建连 Redis，失败返回 error |
| `DefaultOptions() Options` | 见下表 |

`Options` 字段表：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `L1Capacity` | 10000 | L1 条目上限 |
| `L1TTL` | 30s | L1 生存时间 |
| `L1Admission.Enabled` | true | 是否启用 TinyLFU 条件准入；false 是无条件写 L1 的消融基线 |
| `L1Admission.MinFrequency` | 2 | 近期估计频率达到该值，L2 条目才有资格提升到 L1 |
| `L1Admission.Counters` | 16384 | Count-Min Sketch 每行计数器数；共四行，内存固定且不随 Key 数增长 |
| `L1Admission.ResetAfter` | 100000 | 观察到该数量的可缓存访问后，全部计数减半，过期热点逐步失去优先级 |
| `L2Driver` | `memory` | `memory` 或 `redis` |
| `L2Addr` | — | Redis 地址（driver=redis 时必填） |
| `L2Password` | — | Redis 认证密码（可选） |
| `L2DB` | 0 | Redis 逻辑库编号 |
| `L2Capacity` | 50000 | L2 条目上限（内存驱动时生效） |
| `L2TTL` | 30min | L2 生存时间 |
| `LockTTL` | — | 跨副本领导者锁租约（仅 redis 生效）。**0 时走 Redis 实现的默认值** |
| `Policy` | `DefaultPolicy()` | 可缓存性门控 |
| `Semantic` | `nil` | 可选 ECHO-32 L3 参数；nil/`Enabled=false` 时不建外部连接、不起 profile worker，L1/L2 行为不变 |

`SemanticOptions` 字段表（`Options.Semantic` 内层；来源一列给出 M0 的配置键，见 `docs/interfaces/config.md`）：

| 字段 | 默认值 | 来源（M0 配置键） | 说明 |
| --- | --- | --- | --- |
| `Stage1` | `DefaultStage1Options()` | `cache.l3.stage1.*` | 第一阶段（本地候选规划）参数。零值字段由 `DefaultStage1Options()` 补齐；`Enabled` 是 `*bool`，**nil = 采用默认（开启）**，`&false` = 单阶段消融基线 |
| `Tuning` | `DefaultSemanticTuning()` | `cache.l3.max_concurrent_queries` / `acquire_timeout_ms` / `min_stage2_budget_ms` / `fp_sample_capacity` / `breaker.*` | 第二阶段准入参数（有界并发、预算门、熔断）与诊断留档容量。**除 `MinStage2Budget` 之外的零值字段**由 `DefaultSemanticTuning()` 补齐（见下方「零值归一的唯一例外」） |

**负数是非法值**：`normalizeSemanticTuning` 把零值/负值翻译成默认值，负数一律按非法处理（由装载方 M12 在配置层拒绝，见 `config.md` 的同名校验）。允许负数只会把「配错了」变成「静默按默认值跑」。

**零值归一的唯一例外 —— `Tuning.MinStage2Budget`**（实测，`tools/l3/_work/_m8_probe.log`）：

| `Tuning` 构造方式 | `MaxConcurrentQueries` | `AcquireTimeout` | `Breaker.FailureThreshold` | `Breaker.Open` | `FPSampleCapacity` | **`MinStage2Budget`** |
| --- | --- | --- | --- | --- | --- | --- |
| 全留零值 | 16 ✅ | 2ms ✅ | 5 ✅ | 3s ✅ | 64 ✅ | **0（门被关闭）** |
| 显式 0 | — | — | — | — | — | **0（门被关闭）** |
| 显式 −1 | — | — | — | — | — | 20ms（回落默认） |

原因：`normalizeSemanticTuning` 对 `MinStage2Budget` 用的是 `< 0`，而 `admitStage2` 判的是 `> 0` ⇒ **0 生效为「这道门不存在」**，与 `DefaultSemanticTuning()` 声称的 20ms 不一致。

**这属已登记的契约偏差，处置未定**（见「变更记录」同日条目与「待决项」）。对调用方（M12）的**硬要求**：若希望这道门真的按 20ms 生效，**必须显式给值**（先 `Tuning = cache.DefaultSemanticTuning()` 再按非零配置键覆盖，或在 `min_stage2_budget_ms` 为 0 时填入 `cache.DefaultSemanticTuning().MinStage2Budget`）；只把配置值原样传入会静默地不设门。**不得**据此认为「预算门默认已开启」。

**TTL 取值的理由**：L1 30 秒——进程内缓存的价值在于吸收瞬时热点，过长会让多副本之间的数据新鲜度差异变大。L2 30 分钟——跨副本共享层应覆盖更长的时间窗，否则缓存收益主要来自 L1，L2 的意义就消失了。

**`LockTTL` 的语义**：持有者崩溃后，该键最多被阻塞这么久就能被其他副本接手。太小会让慢推理被误判为崩溃（两个副本同时算，白费算力）；太大则崩溃后恢复变慢。60 秒是「远大于典型推理时长」与「故障后能较快恢复」之间的折中。

### L1 条件准入

缓存结果始终先写入 L2。每个通过可缓存性门控的查询都会更新有界 Count-Min Sketch；L2 命中时，只有同时满足下列条件才复制到 L1：

1. 候选的近期估计频率不低于 `MinFrequency`；
2. L1 未满，或候选频率不低于当前 LRU 尾部条目的估计频率。

因此一次性扫描请求会停留在 L2，持续热点才进入 L1。`Enabled=false` 明确恢复旧的无条件写 L1 行为，用于压测消融。频率估计只决定是否保留副本，**不会参与键构造或改变返回答案**；Count-Min 的近似误差至多影响性能，绝不影响正确性。

### 缓存键

```go
type KeyInput struct {
    TenantID           string
    Model              string            // 对外模型名，不是后端名
    ModelRevision      string
    NormalizedMessages []byte
    Parameters         GenerationParams
    Extra              map[string]string
}

type GenerationParams struct {
    Temperature      *float64
    TopP             *float64
    MaxTokens        *int
    Stop             []string
    PresencePenalty  *float64
    FrequencyPenalty *float64
    Seed             *int64
    Tools            []byte
    ResponseFormat   []byte
    N                *int
    Extra            []byte
}

type Key struct {
    Hash       string // 完整键的 SHA-256 十六进制
    Namespace  string // 版本化命名空间
    PromptHash string // 仅基于规范化提示词，供前缀亲和目录复用
    ModelScope string // 稳定哈希，仅供版本围栏的定向 L1 失效
    VersionScope string // 稳定哈希，仅供版本围栏拒绝旧请求回写
}
```

`SemanticInput` 必须完整继承 `KeyInput` 的租户、模型、模型版本、生成参数及 `Extra` 命名空间维度；L3 额外增加 `knowledge_revision` 围栏。**不能因为 L3 不构造精确键就漏掉 `Extra`**，否则同一模型在上下文规格等额外维度变化时会跨围栏回放答案。

| 接口 | 语义 |
| --- | --- |
| `BuildKey(in KeyInput) (Key, error)` | 构造键 |
| `(Key) String() string` | `Namespace + ":" + Hash`。**这是最终用作存储键的字符串** |
| `NormalizeMessages(raw []byte) ([]byte, error)` | 规范化 messages 字节 |
| `ExtractParams(body []byte) (GenerationParams, error)` | 从请求体提取生成参数 |
| `ShortHash(s string, n int) string` | 取前 n 个十六进制字符 |

⚠️ **`NormalizeMessages` 是一份对外的字节级契约**：M9 的 `prefix.ExtractPrefix` / `PrefixTokens` 的入参**必须**是本函数的产物（M9 不 import M8，因此没有类型系统保证）。本函数的作用是消除「语义相同但字节不同」的差异——字段顺序、无关空白——并把 `messages` 序列化成固定紧凑形式。破坏这个稳定性会让前缀亲和**永远命中不了**，而症状只是「亲和开了但零收益」，极难定位。改本函数前必读 `prefix.md`。

**「任何一个能改变模型输出的因素都必须进入键」** 是第一道也是最重要的防线。漏掉一个 `top_p`，两条请求就可能返回不同答案却共享同一份缓存，形成最难排查的一类错误。

`Namespace` 的实际格式：`rc:<tenant|model|revision 的前 8 位哈希>:<三者的 8 位哈希>`，例如 `rc:3f9a1c02:8b7e4d11`。

命名空间的作用：**模型版本、知识库版本变化时只需切换命名空间即可让旧缓存整体失效**，无需全量扫描删除。

### 版本一致性闭环

`ModelRevision` 的权威来源是 M0 `models[].cache_revision`。每个模型版本有一个不含原文的稳定 `ModelScope` / `VersionScope`，仅用于本地围栏和 Redis 消息；最终 L2 存储键仍严格是 `Namespace + ":" + Hash`。

| 接口 | 语义 |
| --- | --- |
| `(Orchestrator) ActivateModelVersion(model, revision)` | 将模型激活到该版本，定向删除本副本该模型的 L1 条目、安装写入围栏；Redis L2 时发布同一失效消息给其它副本。回滚就是以目标旧 `revision` 再激活。 |
| `(Orchestrator) RetireModel(model)` | 模型下线时移除其 L1 并拒绝已在途旧请求的缓存回写。 |
| `(Orchestrator) RunInvalidationSubscriber(ctx)` | **阻塞**接收 Redis Pub/Sub 的版本围栏；内存 L2 下立即返回。由 M12 以根 `ctx` 启动。 |

切换顺序是「先激活围栏，再发布新的 M11 配置视图」。因此旧请求保存的是旧 `Key`，不会写到新命名空间；即使它在切换后才完成，`Store` 也会因版本围栏安全忽略，`Lookup` 对旧版本返回 `Cacheable:false` 和原因 `缓存版本已失效`。旧 L2 命名空间可保留到 TTL，以支持显式回滚；回滚后的旧在途请求同样受新围栏约束，不能覆盖回滚目标版本。

**键构造的两条实现约定**（调用方需要知道，因为它们影响键的稳定性）：

| 约定 | 原因 |
| --- | --- |
| 各维度拼成**确定性 JSON** 再哈希，不手工拼字符串 | 手工拼接会产生歧义：字段值含分隔符时 `"a:b"+"c"` 与 `"a"+"b:c"` 会撞键。JSON 的引号与转义天然消除歧义 |
| 空切片与 `nil` 必须产生**相同的表示** | 否则同一请求两次调用会算出不同的键，缓存永远不命中 |

`Model` 用**对外模型名**而非后端名：同一对外模型可能因扩缩容切换到不同后端实例，若用后端名，扩容后缓存会全部失效。

### 可缓存性门控

```go
type CheckInput struct {
    Temperature     *float64
    Tools           []byte
    ResponseFormat  []byte
    Stream          bool
    EstimatedTokens int
    ForceBypass     bool
    Text            string // 所有待扫描文本的拼接
}

type Decision struct {
    Allowed     bool
    Reason      string // 会写入访问日志
    Sensitive   bool
    BypassOnly  bool // 只读不写
}
```

| 接口 | 语义 |
| --- | --- |
| `DefaultPolicy() Policy` | 见下表 |
| `(Policy) Check(in CheckInput) Decision` | 判定 |
| `CollectText(normalizedMessages []byte) string` | 把 messages 中的**文本**内容拼起来供敏感扫描 |

`DefaultPolicy()` 的取值（**默认偏保守**）：

| 字段 | 默认值 | 含义 |
| --- | --- | --- |
| `Enabled` | `true` | 门控总开关 |
| `AllowNonZeroTemperature` | `false` | `temperature > 0` 或省略/null 的请求不缓存；显式开启后，省略值保留兼容准入 |
| `TemperatureThreshold` | 0 | 阈值 |
| `DenyTools` | `true` | 带工具调用的请求不缓存 |
| `DenyResponseFormat` | `false` | — |
| `SensitivePatterns` | 内置规则集 | 见下 |
| `SensitiveBypassOnly` | `false` | — |
| `DenyStream` | `false` | — |
| `MaxCacheableTokens` | 0 | 0 表示不限制 |

`Decision.Reason` 是刻意设计的字段：**「缓存为什么没命中」是排查性能问题时的第一个问题**。它必须写进访问日志，否则缓存看起来「开了但没效果」时无从下手。

2026-11-11 兼容变化：默认策略下显式 `temperature: 0` 继续通过温度门；省略及 `null` 把生成行为交给后端默认值，不能假定确定性，因此复用既有 temperature 拒绝原因并 BYPASS。网关不向原请求补 0。仅显式 `AllowNonZeroTemperature=true` 保留省略值准入；有显式正值时仍受 `TemperatureThreshold` 限制。

**`BypassOnly` 的语义**（容易被忽略但很重要）：表示「只读不写」——允许使用**已有**缓存，但不写入新条目。用于时效性内容：命中旧缓存总比完全不缓存好，但不能把旧答案固化下来。

**内置敏感内容规则**（`defaultSensitivePatterns()`）：密钥与凭证（`sk` / `api_key` / `secret` / `token` / 密码赋值、Bearer token、PEM 私钥）、身份证号、中国大陆手机号、16~19 位连续数字（银行卡号）。

规则刻意偏宽松：**宁可误判也不缓存**。误判的代价是该请求没走缓存（只损失性能），漏判的代价是敏感数据被写进跨租户共享的缓存（安全事件）。

默认规则的必要条件预筛保留 Go 正则的 Unicode simple folding 语义：含 Kelvin sign（K）或 long s（ſ）时回退原正则；普通中文仍走预筛，自定义规则始终逐条匹配。敏感拒绝与只读不写策略不变。

`CollectText` **只提取文本，不包含图片等二进制内容**：图片无法用正则识别敏感信息，且真实场景中图片本身通常不含密钥。

### 编排器主流程

完整答案回放必须服从读取时的答案守卫和当前模型版本：主 Lookup、L3 前置 exactGate、Join 两次存储复检、完成态本地等待者、远端普通 Get/rawGetter 均同样校验，拒绝结果不计 HIT/MERGED。不要求旧条目具有新元数据；合法旧答案仍可复用，拒绝旧 L1 后继续检查 L2，最终允许回源。Join/JoinLive 的可选 input 必须唯一且由 BuildKey 重建出完全相同的 Key；守卫开启时省略或不匹配返回 JoinNotApplicable。关闭守卫时保留无 input 的调用兼容，版本围栏仍生效。等待完成后与存储读取后重新检查版本；远端拒绝或版本切换直接放弃等待，不作为等待超时计数。GetOrCompute 消费 JoinStoredHit，避免合法回填落入 leader 完成路径。

live subscription 仅连接仍在生产中的非终态 flight，不对尚未完成的答案执行完整答案证明。已订阅者沿原 producer 生命周期继续；终态或资源不足的 subscribe 降级为完整结果等待时必须执行同一回放校验。此规则不改变默认开关、持久化格式、键格式、准入证明或 Redis 数据。

| 接口 | 语义 |
| --- | --- |
| `(Orchestrator) Lookup(in KeyInput, check CheckInput) (LookupResult, error)` | 查缓存 |
| `(Orchestrator) Store(key Key, value []byte, contentType string, bypassOnly bool) error` | 写缓存 |
| `(Orchestrator) Join(ctx, key Key, cacheable bool, input ...KeyInput) (JoinResult, error)` | 加入/发起合并；守卫启用时必须传同次 Lookup 的唯一 Input |
| `(Orchestrator) JoinLive(ctx, key Key, cacheable bool, opts FanoutOptions, input ...KeyInput) (JoinResult, error)` | 有界 live fanout；完整结果降级沿用 Join 的回放策略 |
| `(Orchestrator) GetOrCompute(ctx, in, check, compute func(ctx) ([]byte, string, error)) (LookupResult, bool, error)` | **一步到位**：查 → 未命中则合并 → 由 leader 执行 compute |
| `(Orchestrator) Enabled() bool` | 是否启用 |
| `(Orchestrator) Policy() Policy` | 读门控配置 |
| `(Orchestrator) Stats() Stats` | 统计 |
| `(Orchestrator) InFlight() int` | 当前合并中的调用数 |
| `(Orchestrator) PurgeExpired() int` | 清理过期条目，返回清理数 |
| `(Orchestrator) Reset()` | 清空 L1/L2/L3 的全部缓存与统计（**有副作用，仅供测试与手动排障**）。Qdrant 只删除带 `entry_kind=routecache_semantic` 标记的点，不触碰同 collection 的其他数据。 |
| `(Orchestrator) RunJanitor(ctx context.Context, interval time.Duration)` | **阻塞**运行清理循环 |
| `(Orchestrator) ActivateModelVersion(model, revision)` | 激活模型版本并传播 L1 定向失效 |
| `(Orchestrator) RetireModel(model)` | 下线模型并禁止旧在途请求回填 |
| `(Orchestrator) RunInvalidationSubscriber(ctx)` | **阻塞**同步 Redis 跨副本版本围栏；内存 L2 下立即返回 |
| `(Orchestrator) WarmupKeys(limit int) []string` | 返回热键，用于预热 |
| `(Orchestrator) LookupSemantic(ctx, in)` | 精确未命中后的可选 L3 查询；租户、模型、模型/知识版本、生成参数、`Extra` 与 **System Prompt 作用域**必须同围栏；类型化槽位冲突、**命中后的目标一致性不一致**、绝对相关度不足、间隔不足、依赖异常或超时一律回源 |
| `(Orchestrator) StoreSemantic(in, value, contentType, lookup ...SemanticLookupResult)` | 非阻塞入队，异步生成 profile；队列满时丢弃，不阻塞推理响应。可选传入本请求实际最终结果，支持默认关闭的歧义写回抑制 |
| `(Orchestrator) RunSemantic(ctx)` | 阻塞消费 L3 profile 队列；未启用时立即返回，由 M12 用根 `ctx` 启动 |
| `(Orchestrator) ProbeSemantic(ctx)` | 启动前以无租户、无用户提示词的固定探针依次校验 Embedding、向量库 collection（**含向量维度**）与重排服务；不写入索引。失败必须阻止服务监听，运行期依赖异常仍按既定 failure-open 回源。 |

`SemanticInput.Diagnostic` 是可选的请求级诊断接收器，默认 `nil`。非 nil 时，M8 追加入口、Stage 1、embedding、Qdrant、候选校验、rerank、判分和终结阶段；记录执行/跳过/失败状态与明确拒绝原因，向量只记维度和 SHA-256 摘要。诊断本身不触发额外网络调用，不改变排序、阈值、预算、回退或返回值。调用方必须将它限制在显式启用的 loopback `test-*` tenant/model 请求，不得记录凭据或非测试数据。`Stage1.enabled=false` 的事件状态必须是 `disabled`。

```go
type SemanticTrace struct { Stages []map[string]any }
func (t *SemanticTrace) Add(stage string, fields map[string]any)
```

`Add` 只向当前调用的 trace 追加结构化阶段事件；nil receiver 不执行任何动作。该类型仅作请求内观察数据，不持久化、不共享跨请求。

```go
type LookupResult struct {
    Hit       bool
    Entry     *Entry
    Layer     string // 命中所在层，未命中时为空
    Key       Key
    Cacheable bool   // 该请求是否允许写入
    Decision  Decision
}
```

**`Lookup` 的语义要点**：无论命中与否都会返回 `Key`、`Cacheable` 与 `Decision`，让调用方在**未命中路径上直接复用**这些信息去写缓存与记日志——**避免重复计算键与重复做门控判定**。这是刻意的设计，调用方不要自己再调一次 `BuildKey` 或 `policy.Check`。

**nil / 未启用行为**：`o == nil` 或 `!policy.Enabled` 时返回 `LookupResult{Cacheable: false, Decision: {Reason: "缓存未启用"}}`，**不返回错误**。这样调用方不需要在业务路径上判空。

`Lookup` 的**副作用**：会累加 `lookups` 统计计数。因此不要在探测/预热路径上无意义地调用它。

### L3 ECHO-32 语义缓存

L3 只在 L1/L2 精确未命中后调用。它从规范化消息中取**最后一条 user 消息**作为唯一检索查询，以向量库原生的 dense score 与候选集合内的词法相似度做 RRF 融合，应用**类型化关键槽位硬门**，再重排 Top-N，最后按「绝对相关度 + Top-1/Top-2 间隔」判定。`shadow` 只记录候选与判定，`enforce` 才可回放 `Layer: "L3"`；Embedding、重排、Qdrant 或预算失败均 failure-open 回源。

#### 语义 profile 身份与旧格式共存（v2，2026-10-31）

原生 `StoreSemantic`、MISS 后画像、fixture 和预热均进入同一 profile worker。新 profile ID 使用 `routecache/semantic-profile/v2` 域，按固定顺序将域、tenant/model/revision/knowledge/constraint/**extra**/prompt 七项 scope、原有 `semanticRecordKey` 和原 Evidence 编码为 JSON 字符串数组，再取 SHA-256 前 128 bit，沿用 Qdrant 接受的 UUID 文本分组。`v2` 是 profile 身份方案版本，不是 UUID 的版本位。原有问题规范化、maximum 区分、Evidence 裁剪/分片保持原语义；答案、向量和存活时间不参与 ID，因此同一完整身份重复写入仍更新同一点。

新 Qdrant payload 增加非索引元数据 `profile_identity_version: "v2"`。没有该字段的条目按 legacy/unversioned 读取，保留存储返回的原始 ID；字段存在时只接受字符串 `"v2"`，null、非字符串、空串及其他版本均拒绝。答案读取、metadata 快照和 vector metadata 快照通过同一解码策略；快照失败仍保留既有失败开放行为，不把未知格式当作完整索引。仅刷新 metadata 不写回、不重算旧 ID，也不把旧点伪标为 v2。

旧条目继续受服务端七项围栏、本地七项围栏复核、有效期、实际来源及既有答案适用性门约束，绝不放宽 ExtraScope。新写只生成 v2，不尝试覆盖旧 ID、不启动迁移或额外全量扫描；已经被旧 ID 覆盖丢失的作用域内容无法恢复。同一作用域的新旧记录可能共存并造成重复候选或 `low_margin` 安全 MISS，本轮不通过去重候选、调分或降阈值绕过该代价。

共享存量迁移需另行冻结资源归属、旧记录清单、来源及七围栏核验、预算和恢复方案；本轮只验证独占数据，不执行共享迁移。回滚优先关闭/shadow L3 或使用隔离 collection；直接恢复旧 writer 仍可能按旧 ID 跨 ExtraScope 覆盖，不能作为安全回滚。精确 L1/L2 键、`NormalizeMessages`、前缀哈希和生产默认值不变。

#### 原生八项 payload keyword 维护

已创建的空 collection 也可在 **0 chat / 0 fixture** 下取得原生索引维护请求：`RunSemantic` 启动时执行后台刷新，先加载 metadata，再有界维护 `entry_kind`、`tenant_scope`、`model_scope`、`revision_scope`、`knowledge_scope`、`constraint_scope`、`extra_scope`、`prompt_scope` 八项 keyword；后续每 `IndexRefresh/2`（默认 15 秒）刷新，重试未完成字段，无需业务活动触发。关闭 stage1 仍维护这八项。每字段请求为 `PUT /index?wait=true`，metadata 与索引维护分别使用 IndexRefresh 的有界预算、既有连接池与鉴权；权限失败计失败但不阻断已发布快照、启动或在线查询。这不保证一次启动必定完成八项，验收应在独占窗口内设置总等待上限并核验成功响应。维护只修改 schema，不写点。`profile_identity_version` 不是第九项索引。验收原生来源须保留实际 Gateway 发出的请求/响应，不能仅凭最终 schema 声称原生维护成功。

#### L3 两阶段与准入

`SemanticInput.Progress *SemanticLookupProgress` 是可选、默认 nil 的请求内规划通知。调用方每次查询创建 `NewSemanticLookupProgress()`，通过 `Stage1() <-chan SemanticStage1Decision` 读取现有本地 `index.plan` 的实际结论；`SemanticStage1Decision` 含 `Verdict SemanticStage1Verdict`（`SemanticStage1Candidates` / `SemanticStage1DefiniteMiss` / `SemanticStage1Escalate`）、固定 `Reason` 与 `CandidateCount`，不含候选 ID、答案或向量。M8 在该次规划后、第二阶段准入及网络调用前，向容量 1 的通道至多非阻塞发布一次，不重复规划、不改变判分、计数或预算。`candidates` 仅表示需要继续原有完整检索，绝不是 HIT 或安全回放许可。nil receiver 与零值的 `Stage1()` 返回 nil 通道；通知对象不得复制或跨查询复用，通道不关闭。禁用 L3、精确回填、shadow 未抽样、空问题等规划前终结路径不发布通知；调用方必须同时监听完整查询完成及 context，不能只等待该通道。取消后仍可能收到已执行的本地规划，最终结果与调用方 context 始终有效。

L3 的判定分成两个**代价完全不同**的阶段。判定规则（四道门）一个字都没有改，改的只是**判定时机与代价**：注定被拒的候选不再先付三次网络往返。

```text
L3 查询
  │
  ├─ 第一阶段（纯本地，零网络）         ← 这一段内不得出现任何网络调用
  │   围栏分桶 → 槽位取交集 → 关键词并集 → 既有槽位硬门
  │   三态结论：
  │     definite_miss  确定无兼容候选  → 回源（零网络），reason = stage1_no_fence_entries
  │                                                          / stage1_no_key_overlap
  │     candidates     有候选          → 收窄后的候选 id 集交给第二阶段
  │     escalate       本地判不了      → 退回单阶段行为（index_cold / too_broad / local_budget）
  │
  └─ 第二阶段（准入 → 网络）            ← 原「四道门」原样在这里
      熔断关闭？ 剩余 deadline ≥ min_stage2_budget_ms？ 拿到并发槽位（≤ acquire_timeout_ms）？
      任一不满足 ⇒ 回源，并各自记入 skips（**不计入 lookups**）
      然后：embedding → 向量检索（带 has_id 收窄）→ 重排 → 围栏复核 → 槽位硬门
            → 绝对门 → 目标一致性 → 间隔门
```

**第一阶段的三条硬性质**：

1. **零网络**。第一阶段的判定路径上不允许有任何网络调用（含 embedding）。这不是优化承诺而是正确性承诺：一旦本地阶段能联网，它就不再是「廉价阶段」，两阶段结构失去意义。单测 `TestStage1HardRejectsSlotsWithoutNetwork` / `TestStage1DefiniteMissCostsNoNetwork` 用**可数的依赖服务**守着它（断言 embed / rerank / 向量库调用次数为 0）。
2. **判不了必须升级，不许猜**。索引未就绪、索引过期、候选过宽、本地超预算，四种情况一律 `escalate` 到第二阶段。`definite_miss` 只在「围栏桶为空」「关键词零重叠」「槽位交集为空」这三种**可由索引完整证明**的情形下给出。索引不完整时永远不判 `definite_miss`（`TestStage1DefiniteMissNeverHappensWhenIndexNotReady`）。
3. **本地预算是硬上界**。超过 `stage1.local_budget_us` 即升级，绝不让本地阶段变成新的瓶颈。

**第一阶段的索引来源与边界**：索引只保存键、关键词、槽位与 metadata，**不保存向量、不保存答案**。本进程写入的条目在 `Put` 成功后同步进索引；跨副本与历史条目由启动时及每 `index_refresh_ms` 一次向量库**元数据**载入补齐（只取 payload，`with_vector:false`）。载入失败**不**把索引标为就绪——宁可让第一阶段持续升级，也不能用一份不完整的索引去判「确定无候选」。

**空交集的拒绝原因聚合**：首条槽位规则的交集已经证明为空、此前只有明确极性交集时，可按同七维围栏与极性的条目总数/首槽位存在数精确计算 `slot_conflict` 与 `missing_slot` 的多数原因；平局优先级不变。统计随条目新增、替换、移除、完整刷新和 Reset 同步更新，不保存问题结果，不新增 TTL 或容量。其余交集仍按既有规则逐条归因；本项不改变槽位硬门、候选、索引完整性与新鲜度判断。

**稀疏数量交集**：查询存在 `quantity` 且既有完整取值倒排小于同围栏桶时，先从该小集合验证围栏及全部既有硬槽位倒排；仅完整交集非空才用它作原固定顺序交集的起点。此时原各前缀均不为空，最终候选集合严格相同。无数量、倒排不稀疏或完整交集为空仍走原路径，保留拒因顺序。仍执行关键词重叠、fanout 与 `semanticSlotMismatch`；沿用原预算起点，超时不使用部分结果。不增加索引、解析器、参数或命中许可。

**完整批次并行重排**：第一阶段仍只持有元数据，唯一候选在总依赖容量大于1时与 embedding 并行；预测元数据目标不匹配时只跳过可选投机，仍执行真实检索。失败路径取消在途投机HTTP请求。总依赖容量为1时改为串行真实检索/重排；瞬时空闲容量不决定是否投机，任务仍通过共享依赖准入；投机任务仅因 busy 准入被拒绝时放弃预测，仍用当前检索得到的真实完整批次执行重排，不把可选预测的 busy 直接当作整个查询拒绝。多候选预测使用独立、有界的第二阶段向量与元数据快照，不保存答案；启动与刷新通过后台向量载入，本进程成功 Put 同步更新，容量与有效期沿用现有参数，Reset 拒绝旧代载入。真实 embedding 完成后，只有全部候选 ID 均有同围栏、未过期有效向量且查询无历史会话时，才以本地向量估算检索顺序并调用既有 hybrid/shortlist 预测完整重排批次，与真实向量检索并行。预测不替代 CandidateIDs、Qdrant 原生分数、实际检索、hybrid 或 shortlist。只有真实完整批次数量、逐位置 ID/Question/Evidence/七维围栏全部一致才按原位置使用预测分数；任何不同均取消预测，按真实完整批次重排。不拆批、不合并重复文档分数、不删除竞争答案；答案、有效期、绝对门、目标校验和间隔继续使用当前检索结果。诊断 speculative_reuse 表示采用匹配路径；elapsed_ms 为完成任务实际耗时，尚未完成即取消时记录已观察的在途墙钟耗时。预测可能增加废弃计算，必须以实测收益验证。

**第二阶段准入的语义**（三条拒绝路径都是「没有执行 L3」，**不计入 `Lookups`**，各自进 `Skips`）：

| 触发 | 计数 | 行为 |
| --- | --- | --- |
| 依赖熔断打开 | `skips.breaker_open` | 打开期间不发起第二阶段。**这是潜在漏召回，必须可见** |
| 剩余 deadline < `min_stage2_budget_ms` | `skips.budget` | 回源。等一个注定超时的查询不如直接回源 |
| `acquire_timeout_ms` 内拿不到并发槽位 | `skips.busy` | 回源，**绝不排队** |
| shadow 抽样之外 | `skips.shadow_unsampled` | 「没测」的规模必须可见 |
| 负缓存命中（默认关闭） | `skips.repeat_miss` | 回源 |

**L1/L2 前置由 M8 自己保证**：`LookupSemantic(ctx, in, exact ...LookupResult)` 的 `exact` 是**可变参数**。省略它时 M8 由 `SemanticInput` 精确重建同一个键，再复检 L1、L2 与版本围栏；命中则直接按精确层返回并置 `Promoted=true`。因此「先查便宜的精确层」这个保证**不依赖任何调用方配合**，既有调用点一行都不用改（传了 `exact` 的调用方只是省掉一次 SHA-256）。代价是参数可选——但可选的只是「省一次哈希」，不是「省一次校验」。

**判定口径未变**：四道门、槽位规则、阈值、围栏维度全部逐字未改。语料审计（`internal/cache/semantic_corpus_audit_test.go` + `tools/l3/_b14/l3/audit-*.json`）在改造前后**逐项相同**：`recall_blocked_n 38→38`、`negative_unenforceable_n 16→16`、`slot_identical_n 28→28`、`target_blocked_n 2→2`，`rule_impact` 完全相同。

#### 消息的四种角色（互不混用）

| 部分 | 来源 | 参与方式 |
| --- | --- | --- |
| `Question` | 最后一条 `user` 消息 | 唯一的检索查询与 embedding 输入 |
| `Prompt` | 全部 `system` / `developer` 消息 | **只做作用域隔离**（`prompt_scope` 围栏），不参与任何加分 |
| `Evidence` | `tool` / `function` 消息（独立检索出的知识） | 仅当问答两侧都有独立证据时才计 evidence 分 |
| `Session` | 最后一条 user **之前**的 user/assistant 轮次 | 仅当问答两侧都有前序对话时才计 session 分；**不含当前问题** |

单轮请求没有独立证据、也没有前序对话，因此 `Evidence` 与 `Session` 两侧权重同时归零，软分被重归一化为**问题余弦本身**。`Prompts` 相同不代表语义相同，它只保证「不同指令下产生的答案不会互相回放」。没有 user 消息的请求（例如只有 system 的探活请求）不检索。

#### 判定顺序

1. **围栏**：租户 / 模型 / 模型版本 / 知识版本 / 生成参数 / `Extra` / **System Prompt 作用域**，由存储过滤器与服务端返回后的本地复核双重保证；
2. **类型化关键槽位硬门**（见下）：任一冲突直接回源，**先于 embedding 相似度与重排**；
3. **软分绝对门**：语义概率与重排概率**各自**不低于 `score.threshold`；
4. **命中后的适用性复核**（见下）：Top-1 条目的**主张范围**必须与当前提问一致，且**场景**与**答案形态**必须适用，否则回源；
5. **间隔门**：Top-1 与「最高分的**不同答案**候选」之差不低于 `score.margin`。同一个 Context Profile 的重叠分片共享同一份答案字节，不算竞争候选；没有竞争答案时间隔取 Top-1 自身。

任一门不通过即回源。`SemanticLookupResult.Score` 是融合置信度（语义概率 × 重排概率，`shadow` 下也照算），`Margin` 是上述间隔；两者都不含提示词或答案原文。

#### 命中后的目标一致性校验

**分数够高只说明两句话「像」，不说明条目答的就是这个问题。** 因此 Top-1 通过绝对门之后，还要用**对称**口径复核它的**主张范围**（`quantifier`）：任一侧写了量词强度而另一侧没写、或两侧写得不一样，都不许回放。不通过时记 `target_mismatch` 并回源。

| 口径 | 命中前候选筛选 | 命中后回放 |
| --- | --- | --- |
| `quantifier`（主张范围） | 方向性：只有**查询侧**出现而条目侧缺失才冲突 | **对称**：任一侧缺失或取值不同都拒绝 |
| `target`（名词性目标词） | **不参与**（见下） | **对称**：任一侧缺失或取值不同都拒绝 |
| `cache_layer` | 方向性（同上） | 方向性（不变） |
| 关键取值 / 语境修饰 | 见表 | 同命中前，不再额外收紧 |

`target` 是 2026-09-25 加入的第二项，只落在这一层。它由**两种窄形态**触发——修饰词直接前置（`主要` / `核心` / `关键` / `重要` / `常见` / `典型` + 目标词）或目标词后紧跟疑问列举尾（`…要点是什么` / `…步骤有哪些` / `…容量是多少`）——主题词单独出现**不**产出。窄口径是零召回代价的前提：真改写里主题词只出现在一侧是常态，宽口径会把它打成冲突。

**实测（2026-09-25）**：40 条「只差一个名词性目标词」的硬负样本（「这个主题的主要**步骤**有哪些」对「这个主题的主要**风险**有哪些」），在改动前硬门里**没有任何冲突**，有效泄漏 `20/21 = 95.2%`；接入本层后 **40/40 全部被拦**，而 42 条真改写正样本**零新增回源**。echo32 留出集 96 条真改写上，`target` 造成的回源 **0 条**（「主要」在该语料里出现 0 次，命中这两种形态的全部是普通负样本）。

命中后比较的是**被主张的部分**的量词，不是整句的量词：条件从句里的量词不是主张。「**所有**实例都不可用**时**允许降级到轮询」主张的是「允许降级」，`所有` 只描述条件的范围；把它算进主张范围，会让「降级机制允许回落到轮询吗？」「没有可用实例时会不会退化成简单轮询？」这类真改写被误拦（实测各损失 1 条召回）。因此这一层复用 `negationAssertion` 先截出断言部分再取量词——存储里的 `Slots` 不做这个截断，它同时服务命中前的硬门，改它会改变候选集合并需要重建索引。

`cache_layer` 刻意**不**进对称列：真改写经常整词省略层级（「跨副本那一层…」），对称比较会把它们全部打回源；它的方向性规则已经覆盖了错答风险。`entity` / `magnitude` / `rate` 同理。**加宽这张表必须先量化代价**：`tools/l3` 的语料审计（`internal/cache/semantic_corpus_audit_test.go`）会把「命中后复核拦下的期望命中」逐条列出来——那正是「把它上移到命中前硬门」的召回代价（两层用同一套对称口径）。2026-09-24 逐项测过：`cache_layer` / `entity` / `magnitude` / `rate` 上移都只损失召回、不拦下任何一条硬负样本；`quantifier` 与 `target` 是仅有的两项有实测依据的例外。

实测依据（2026-09-24 门禁）：`tst-neg-halfopen-limited-traffic-p2`（「半开阶段不会把流量全放过吧？」）的槽位是 `negation=true`，它自己的种子「半开状态下只放行少量探测流量，对吗？」是 `negation=false quantifier=only\|some`——极性不同先被判冲突，于是 Top-1 落到一条**主题完全无关**的条目「流式响应不会被完整缓存下来，对吗？」（`negation=true quantifier=complete`）上；两者语义余弦 `0.6388`、重排 sigmoid `0.6243`，双双越过 `score.threshold`，于是把一个否定问题的答案回放给了另一个否定问题。加上本校验后该候选被拒（`target_mismatch`）。

代价是刻意接受的、也是必须写明的：同形状的**真改写**同样会回源——`tst-neg-halfopen-limited-traffic-p1`（「熔断半开时会限制试探请求的数量吗？」）对同一条 `only|some` 种子就被这条对称口径拦下。查询侧与条目侧在槽位层面无法区分（两者都是「无极性 + 无自身量词」），真正的区分信号在**重排通道**（正确对 sigmoid `0.884`、错答对 `0.624`），而重排独立阈值需要 M0 新增字段（见变更记录的待决项）。按「错答一票否决、少一次命中只损失性能」的口径，这里选择保守方向。

#### 请求计量单位、词级极性与显式查询目标

句中计量限定沿用已知单位表归一。不同请求单位在检索后的槽位比较中拒绝。独立单位分句和数量问句沿用原规则。词级许可及开关极性保留在断言中，正反疑问和选择疑问不产生否定断言。带词级否定的可比命题保留其动作及范围。

显式查询项、字段、指标和属性按完整字段值对称比较。值不同或单侧缺失均拒绝回放。快通道和重排共用目标复核。旧画像按原始问句重算单位及可识别的词级极性，现有配置与分数、候选和分差规则沿用。

#### 答案适用性复核（场景维度与答案形态维度）

2026-10-30 新增两条**命中后**的适用性维度（`internal/cache/semantic_applicability.go`），与上面的目标一致性校验并列：不通过同样记 `target_mismatch` 并回源；不淘汰竞争候选、不改分数与 margin、不接受任何已被拒绝的命中。它们修的是两类「分数够高但答案不适用」的错误复用。

| 维度 | 触发条件 | 口径 |
| --- | --- | --- |
| 场景（`semanticScenarioMismatch`） | 问句提出了**异常/失效状态**下的取值 | 问句侧有异常状态、条目侧没有 → 拒绝；两侧都有 → 必须能确认是同一个场景，否则拒绝 |
| 答案形态（`semanticAnswerFormMismatch`） | 问句与条目的**答案形态**不兼容 | 取值答案与是非答案不能互换；陈述型条目可回答任何问句 |

**场景维度**：条件从句里的状态不进入任何槽位，因此命中前的硬门两侧槽位完全相同——「当向量库不可用时，第二层共享缓存默认存活时长会变成多少？」与「第二层共享缓存默认保留多长时间？」的槽位都只有 `negation=false`，主张范围复核两侧也都是空，旧实现因此直接放行。现在按**子句**切出条件从句（标点与换行是子句边界，取子句里第一个条件标记之前的部分），条件从句中出现否定字（不/无/未/非/没/否）即视为异常状态，条目必须覆盖该状态。**只有异常状态才触发**：常规触发条件（「触发打分时，一次能提交多少条候选？」）与默认态（「默认情况下，……多久之后会被清掉？」）是语境而不是会改变取值的前提，仍然放行。两侧都提出异常状态时，比较归一后的条件键（去连接词、指示词、标点与空白）是否相同；判不出同一个场景就回源。

条件标记沿用 `slotAssertionBoundaryRE`（`…的话` / `…的情况下` / `…的前提下` / `…的状态下` / `…时`），时间词窗口与 `negationAssertion` **同一套口径**（按**字符**取，见 `semanticTimeWordBefore` / `semanticTimeWordAfter`）：`slotTimeWordBefore` / `slotTimeWordAfter` 里都是多字节汉字，按字节切窗会切在字符中间，整张表形同虚设——`negationAssertion` 侧已于 2026-10-30 修正，本维度改为复用同一对辅助函数，两处不再各写一套。

**答案形态维度**：问句形态由**句法**判定，不含任何主题词——是非题（`是否` / `是不是` / `能不能` / `可不可以` / `能否` / `有没有` 等标记，或句末 `吗` / `嘛` / `吧`，以及英文句首助动词）、取值题（`多少` / `什么` / `哪些` / `哪个` / `多久` / `多长` / `多大` / `多快` / `何时` / `如何` / `怎么` / `几+量词`）、陈述。取值答案不能回答是非题——「进程内这一级缓存的条目数上限跟它的过期时长是同一个配置项吗？」问的是两个配置项是不是同一个，条目给的却是一个容量数值；是非答案同样不能回答取值题。陈述型条目可以回答任何问句：「退款金额上限是 100 元。」必须能回答「退款上限是 100 元吗？」。

**已知边界**：条目侧的「Question 字段是陈述句」时，是非题仍被判为兼容——「条目是否覆盖了问句的全部命题面」（例如问句还问了另一个属性、两者关系如何）需要语义蕴含判断，超出规则化判定的能力边界。生产上条目的 Question 字段通常是原始问句（取值题形态），因此该缺口主要影响预置知识条目。

#### 类型化关键槽位

槽位是一张「类型 → 归一化值」的表（同名多值按排序去重后用 `|` 连接）。`negation` 永远存在（`true`/`false`，缺席视为肯定极性）。

| 类型 | 例子 | 归一化 |
| --- | --- | --- |
| `amount` | `100 元` / `$30` | `<数值><币种>`，`100cny` |
| `percent` | `50%` / `99.99%` | `50%` |
| `duration` | `30 秒` / `5 分钟` / `200ms` / `15 微秒` / `三分钟` / `七天` | 折算成秒，`300s` / `0.015s` / `180s` / `604800s` |
| `quantity` | `1000` / `三个` / `五百一十二` / `一万` / `三十分钟` | 去零规范化并与阿拉伯写法同值，`1000` / `3` / `512` / `10000` |
| `unit` | `token` / `字符` / `字节` / `请求` | 计量单位词表归一，`token` / `字符` |
| `magnitude` | `百万` / `千` / `十亿` / `一万` / `三万` | 数量级，`1000000` / `1000` / `30000`（**带上前面的数字**） |
| `rate` | `每秒` / `每分钟` / `每小时` | `秒` / `分` / `时` |
| `polarity` | ~~`只` / `少量` 对 `全部` / `任何`~~ → 见 `quantifier` | — |
| `quantifier` | `只` / `少量` / `首块` 对 `全部` / `完整` / `任何` / `一次` / `一大批` | 强度值集合，`only\|some` / `all` / `complete` / `once` / `many` |
| `cache_layer` | `L1` / `L2` / `第二级` / `第二层` / `进程内` / `跨副本` | `第X级` 与 `第X层`（一至四）统一为 `l1`–`l4`；序数不另产数量槽位 |
| `layer_order` | `先 L1 再 L2` | 出现顺序，`l1>l2` |
| `version` | `v2` / `version 2` / `2.1.4` / `1.27` | 去尾零并加 `v`，`v2` / `v2.1.4` |
| `date` | `2025-01-01` / `2025年1月1日` | `2025-01-01` |
| `clock` | `10:30` / `上午 9 点` | `10:30` / `09:00` |
| `endpoint` | `/admin/models` / `/healthz` / `/debug/pprof/` | 小写路径（去尾点） |
| `model` | `qwen2.5-14b-instruct` / `NVMe` / `A100` / `10Gbps` / `x86_64` | 小写；`万兆`→`10gbps`、`机械硬盘`→`hdd` |
| `product` | `routecache_` / `MAAS_GATEWAY_` / `gateway` | **保留大小写**（`ROUTECACHE_` 与 `routecache_` 是两个前缀） |
| `tier` | `P0` / `info` / `二级` / `金牌` | 小写；`两道`→`二级` |
| `entity` | `Qdrant` / `华东` / `英伟达` / `张伟` | 知识库实体词表归并到唯一 id |
| `target` | `这个主题的主要**风险**有哪些` / `…的三个**要点**是什么` | 目标词本身（`风险` / `要点`），**只服务命中后复核** |
| `negation` | `不支持` / `不会` / `ignore` / `not` | `true` / `false` |
| `question_fact` | 缓存存活时长 / 每条向量的维数 / 集合条目容量 / 重排输入候选上限 | `主体/层级/属性`；不能可靠绑定时为 `?`，不是通用“多少”类型 |

**请求事实硬门**：`semantic_question_fact.go` 从实际原问题提取单个明确的主体与所问属性关系。覆盖缓存的存活时长、条目容量/当前数量/字节容量，单个嵌入向量的维数，向量集合的条目或向量数量/容量，以及重排调用的输入候选数量/上限。复用既有缓存对象识别、单位归一和基础层级槽位；「缓存能保留多久」与「缓存能保留多少条记录」不因同含“保留”而成为同一属性，「每个向量的坐标分量数」不与「集合中向量记录数」混同。向量的模长、范数、精度和未说明是配置维数的“长度”不推断成维数。

缓存“有效时间”“失效窗口”在缓存主体下归为存活时长，明确的跨副本层指代可复用既有层级。打分/排序别名仅在候选输入、单次处理与数量关系齐全时归入重排输入事实，实际数量和支持上限仍分离；重排模型输出向量的维数不推断成存储嵌入向量维数。由标点或“以及/并且”等明确连接的独立未覆盖请求分句与已知事实共存时，无论先后均保守回源；纯礼貌解释/致谢尾句不增加请求事实，确认尾句只绑定前一主体上下文。

内联计量单位只参与所属子句的事实识别。独立单位声明为紧邻的前一子句提供单位依据，且计入整条请求的显式单位槽位。尾随的纯输出指令不继承前一个问句的计量单位，独立追问和额外取值指令仍可使事实判定为不明确。

事实同时绑定主体、属性及明确的缓存层级。查询明确的事实与条目事实不一致走既有 `slot_conflict`；查询有事实而条目无覆盖，或任一侧存在无法可靠绑定的计量关系，走既有 `missing_slot`。层级缺失保持原方向性：查询明确层级须被条目覆盖，查询省略层级不会由事实门凭空要求它。多事实、多层交叉关系、“分别”以及容量单位不明等输入可保守回源，不将全句出现的主体、属性和层级集合随意配对；背景提及的维度或缓存不自动成为所问属性。完全未分类的普通问句保留未知事实，不从候选、答案或标签反推查询类型，事实无冲突也不代表最终 HIT。

新输入与新 profile 均提取相同事实；实际命中判定只根据各自的 `Question`，不从 evidence、Mock 答案或当前查询借给来源事实。检索候选复核时重算实际候选问题，最终目标复核再独立检查当前问题与胜出条目问题，因此旧 `Slots`、缓存预测或 speculative rerank 的高分不能绕过。旧元数据缺失可导致保守 MISS，不以补全假设追认旧实验；双分数门、margin、TTL、围栏及所有错误/分母口径不变。

**三种冲突口径**（`semanticSlotRules`，这是 L3 最容易调错的地方）：

| 口径 | 语义 | 适用类型 |
| --- | --- | --- |
| 关键取值（任一侧缺失即冲突） | 「没提」不等于「一样」 | `amount` `percent` `duration` `quantity` `unit` `version` `date` `clock` `endpoint` `model` `product` `tier` `layer_order` |
| 方向性关键取值（**查询侧**出现而条目侧缺失即冲突） | 查询提出的更窄主张必须被条目覆盖 | `quantifier` `cache_layer` |
| 语境修饰（仅两侧都出现且不一致才冲突） | 真改写经常省略它，按缺失即拒绝会打死真改写 | `magnitude` `rate` `entity` |
| **只走命中后复核**（不进命中前硬门） | 主题词只出现在一侧是改写的常态 | `target` |

**中文数词与阿拉伯数字等价**：`extractSlots` 会把中文数词（含组合写法）归一成与阿拉伯写法**同一个**槽位取值——`三个` = `3 个`、`三分钟` = `180 秒`、`一万` = `10000`（`magnitude` 同样带上前面的数字，所以「一万条」与「三万条」不再都取 `10000`）、`1 万` 也归到 `10000`。归一口径与既有槽位完全一致（数值走 `canonicalNumber`、时长走 `canonicalDuration`、单位走同一个 `unitAfter` 词表）。**不表数量的数词一个槽位都不产出**：序数（`第一级` / `第二版`）、`二进制`、单字 `一`（`一个` / `一次` / `一样`）、短语的一部分（`万兆网卡` 里的 `万` / `千字节` 里的 `千`）。这条等价性是必须的：少了它，中文数词分支虽然能拦住变异句，却会把「三个周期」与「3 个周期」判成不同的关键取值，把真改写打成回源。

三种口径缺一不可，判别依据全部来自实测：

- `cache_layer` 是**方向性语境修饰**：条目写了 `L2` 而查询省略层级（「跨副本那一层的存活时间是 1800 秒吗？」）必须放行，这是真改写；反过来查询写明了 `L2` 而条目只写了「超时时间是 30 秒」必须拒绝——实测曾把后者回放成前者的答案，属错答级缺陷。
- `unit` 必须是关键取值——条目「200 请求每秒」与查询「QPS 上限 200」不能因为都写了 `200` 就被当成同一个问题（实测确实会把「网关吞吐」的答案回放给「租户 QPS」）。代价是「每秒最多发 100 次请求」这类补上单位的问法会回源，属于保守方向的代价。
- `entity` 是语境修饰——条目「Qdrant 集合名是 routecache-l3-dev」的真改写会说「开发环境的向量集合叫 routecache-l3-dev 吗？」，主题词被省略但型号槽位仍把两者锁住；取值不同（`Qdrant` 对 `Redis`）照样拦。
- `quantifier` 必须是**带程度的**方向性槽位，不能压成二值极性：「只允许降级**一次**」(`once|only`) 对「只放行**少量**探测流量」(`some|only`)、「放行**全部**流量」(`all`) 对「会被**完整**缓存下来」(`complete`) 都是强度不同的主张，二值化会把这三类硬负样本全部放行（实测各贡献 1 条误命中）。
- `layer_order` 只在出现「先 / 再 / 然后 / 顺序」这类顺序提示词时才产出——否则「L1 是跨副本共享的」会因为 `跨副本 → L2` 的别名被误判成一个顺序主张。
- `model` / `product` / `tier` / `endpoint` 必须是关键取值——576 条验收集里有 4 类（型号 / 等级 / 产品 / 接口）差异**完全落在硬门视野之外**，实测贡献了 33.3% 的误命中。

**否定只统计「被主张的部分」**：`negationAssertion` 把条件从句（`…时` / `…的话` / `…的情况下`）截掉，只在断言部分判定极性。「所有实例都不可用**时**允许降级」主张的是「允许」，「不可用」只是条件；而「所有实例都不可用**时不允许**降级」的否定落在断言里。没有这一步，两者会得到同一个布尔值。同时 `是不是…` / `会不会…` 这类 A-不-A 疑问句式不算否定。

**「时」是不是条件从句标记，按相邻的**字符**判断**：前字 + 时（`超时` / `同时` / `小时` / `暂时` / `及时` / `何时` / `耗时` …）或 时 + 后字（`时间` / `时长` / `时延` / `时区` / `时候` / `时时`）命中时间词表时，这个「时」只是时间的一部分，不充当条件边界。窗口按**字符**取，不是字节——按字节切窗会在多字节汉字中间断开，得到永远匹配不上的片段（2026-10-30 修复，见变更记录）。

**不含否定语义的否定字**由 `slotNegationCNSkip` 排除（`非常` / `不但` / `不仅` / `是否` / `未来` / `未免`…）。该表按**两个方向**的窗口查（`否定字+后一字` 与 `前一字+否定字`）：`是否` 以「是」开头而扫描命中的是「否」，只查一个方向时这条规则永远命不中——曾经就是死代码，把「检查网关是否健康用 /healthz 吗？」判成了否定，与它自己的肯定式种子产生假冲突。改这张表时两个方向都要照顾到。

**普通英文主题词不参与硬门**：`Embedding` / `Prometheus` / `GPU` / `SSE` / `TTL` 这类词在同义改写里经常只出现在一侧（「Embedding 模型是 X 吗？」对「向量化用的是 X 吗？」），把它们当成取值会造成假冲突。`semanticTechStopwords` 列出这些词；型号判据本身也刻意保守——只有「含数字 + 字母」「词中出现大写」「含分隔符」的词元才算型号 / 接口标识。

**为什么这一步优先于相似度与重排**：本机实测（`bge-small-zh-v1.5` 余弦、`bge-reranker-base` logit）两个区间都是重叠的——真改写余弦 `0.819–0.914`、错答对 `0.873–0.980`；重排 logit 真改写 `+6.10/+6.62`、只差一个数字/单位/层级的错答对 `+1.04…+7.86`。576 条验收集的余弦分析同样显示：hard negative 与锚点的余弦中位 `0.9474`，**反而高于**真改写与锚点的 `0.7920`。也就是说**不存在任何阈值能把二者分开**，只有「数值 / 单位 / 层级 / 极性 / 型号 / 等级 / 产品 / 接口必须完全兼容」这条硬门能挡住错答。

`unit` 只识别词表内的计量单位，词表外的词不算单位——否则「5 次后打开」的「后打开」会被当成单位，把真改写误判成冲突。实体词表是**唯一依赖领域知识的地方**：它按知识库生成、随知识库演进，未登记的实体不会被误判成槽位（宁可不拦，也不拦错真改写）；生产环境应把它改成随知识库下发的配置（需要 M0 新增字段，见变更记录）。

#### 软分与重排归一化

软分只对**实际存在的信号**按配置权重复归一化：

```text
语义概率 = (w_question·余弦 + w_evidence·证据相似 + w_session·会话相似) / (可用权重之和)
重排概率 = sigmoid(重排原始 logit)
融合置信度 = 语义概率 × 重排概率
```

`score.slots` 是**保留位**：关键槽位只做硬门，不再给任何软分（旧实现无条件白送 `Slots·1.0`）。

**依赖连接复用**：Embedding、重排与 Qdrant 使用按「endpoint + timeout」缓存的 L3 `http.Client`（keep-alive、既有 `MaxIdleConnsPerHost=16`）。Qdrant 复用同一连接池，避免并发响应结束后受默认每主机两个空闲连接的限制而反复关闭、重连；成功响应仍在既有预算内读取至 EOF。复用不改变分数、阈值、查询过滤或判定；请求逐次设置自己的集合路径与凭据，不共享请求头。client 按超时值分开，profile worker 与请求路径不会串用对方的预算。

**不重复 embedding 同一句话**：请求路径为检索已经把问题 embed 过一次，异步 profile 紧接着又要为**同一句话**再算一次——输入逐字相同、模型相同，结果必然相同。现在请求路径把刚算出的向量记进一个有界 memo（容量取 `ProfileQueueCapacity`，不引入新的可调参数），profile 优先复用它。**请求路径本身不读这个 memo**：`X-Semantic-Query-Ms` 是验收口径，必须如实记录实际 embedding 执行或共享在途执行的等待耗时，被省掉的只有重复计算。`Reset` 会清空它。

**相同查询向量的复用与在途合并**：实际模型输入及上述「Embedding 计算身份」一致时，可复用此前成功推理的有限非空向量；仅生成参数不同仍共享计算，查询不读取 profile memo。完成向量缓存仅保存输入 SHA-256、私有向量副本和有效期，LRU 容量取 ProfileQueueCapacity，有效期取既有 L3 TTL；TTL 非正时不保存完成向量。每次仍重新查询真实向量库、复核当前候选及全部命中门，向量缓存不能回放答案。没有完成向量时共享一次正在执行的真实 embedding，每个等待者遵守自己的取消/deadline，单个退出不影响其他等待者，全部退出取消共享任务；各自获得独立向量副本。共享预算取既有 QueryBudget 与 Embedding Timeout 中最短正值，在途键容量取 ProfileQueueCapacity；无正预算/容量或容量满时独立执行。空或非有限向量、服务失败与取消结果不缓存。Reset 在同一互斥锁和代际下清空完成向量并取消旧任务；旧任务不能回填至新代或删除同键新任务。模型更新必须改变模型/版本身份或 Reset，不可在身份不变时替换权重并沿用缓存。诊断耗时如实记录本调用的查缓存或实际推理等待时间，不伪造模型执行。

**重启生命周期主张**：同一分句明确包含缓存对象、重启事件和清空/丢失/失效等效果时，生成临时 `claim:cache_lifecycle=restart` 属性，候选必须表达同一事件关系；缓存作用域说明不能替代重启后是否丢失的答案。普通缓存主题、单独重启或非缓存对象不产生这项属性，既有极性、围栏和命中后复核继续生效。

**当前运行模式主张**：缓存对象明确使用当前/现在/目前与实际运行状态谓词，并声明 shadow/影子或 enforce/强制模式时，生成临时 claim:runtime_mode 属性。候选必须声明相同的当前模式；“在影子模式下是否影响用户响应”等条件行为描述不能替代当前状态。低信息主题、非缓存字段和没有实际状态声明的句子不产生该属性。

**向量存储后端主张**：同一分句明确将向量存储、向量库或向量落在某个后端的关系绑定为临时 `claim:vector_storage`。显式询问该属性时，候选也须声明相同后端；缓存的进程或实例作用域不能替代向量后端的答案。后端名称从语句提取，开放式询问、普通存储主题和向量检索不形成这项主张。

**未命中写入触发条件主张**：同一分句明确声明未命中事件与将请求、结果写入缓存的关系时，生成临时 `claim:cache_write_trigger=miss`。询问该条件时，候选须同样明确声明未命中写入关系；敏感请求排除、命中后写入和一般写入准入规则不能替代该条件。日志或搜索索引的写入、未命中率与跨分句主题不形成主张。

**重排查询导语精简**：仅对冒号明确分隔的中性询问导语（如「请问」「我想了解」）去除导语。否定、数值、实体、问题正文和输出要求保留；包含引号、代码或换行的查询原样发送。「请解释一下」「请直接回答」等指令不去除。仅重排模型接收精简查询；Embedding、检索、槽位、候选排序、围栏和命中门继续使用完整原问题。此项会改变重排模型输入及其分数，必须验证误命中与召回。

**精确重排分数复用**：L3 可复用同一 endpoint、模型、凭据身份、七维候选围栏、实际发送的查询和有序重排文本的完整有限分数。键为确定性输入的 SHA-256；文档不去重或改写，不忽略批次顺序。容量取既有 `ProfileQueueCapacity`，有效期取既有 L3 `TTL`；任一非正则禁用。缓存仅保存键、分数和有效期，不保存答案或原文。失败、缺失候选分数、非有限分数、取消结果不缓存；`Reset` 清空并阻止重置前在途任务回填。复用只省略重复重排推理，每次仍执行或等待真实在途 embedding、重新检索、复核当前候选并执行全部命中门；服务实际耗时与复用耗时均如实计时。模型更新必须使用新的模型/版本身份，不能在身份不变时替换权重并继续使用旧分数。首次或输入变化的请求不享有该项收益。

**相同重排输入的并发合并**：上述分数缓存未命中时，相同完整键的在途调用共享一次重排推理。各请求只复制分数，仍独立检索和验证自己的当前候选及答案。每个等待者遵守自己的取消/deadline；单个等待者退出不影响其他等待者，最后一个退出时取消共享推理。共享任务的独立预算取既有 `QueryBudget` 与重排服务 `Timeout` 中最短的正值，不继承首个等待者的取消。没有正预算则独立执行；在途键数量上限取 `ProfileQueueCapacity`，满时独立执行，不新增队列。失败或局部分数仅供当前等待者使用，不缓存供后续请求复用。`Reset` 取消并断开全部旧共享任务；新请求不加入旧任务，旧任务不能回填或删除同键的新任务。

调用方或共享任务的 `context.Canceled` 返回 `Reason:"canceled"`，不置 `Failed` / `TimedOut`，不增加依赖失败/超时计数、不馈入熔断器；真实依赖超时与其他错误仍按原规则计数和回源。

**重排分是 logit，不是概率**：本机 `bge-reranker-base`（llama.cpp `/rerank`）返回原始 logit，实测取值 `+10.00 / +7.86 / +6.62 / +2.99 / +1.04 / -0.38 / -10.19`。旧的 `clamp01` 会把所有正数压成 `1.0`、负数压成 `0.0`，彻底破坏区分度。现在原始 logit 原样保留（`rerank` 内部字段，不落库），映射用连续且严格单调的 sigmoid，**不做任何截断**；服务未给分的候选按 `rerank = 0` 处理（排到最后且过不了绝对门），局部缺失不会把未评分候选推上去。

> ⚠️ 契约：配置的 `reranker` 服务必须返回 logit 语义的分值。若换成返回 `[0,1]` 相关度的实现（例如 Cohere 风格），sigmoid 会把它压到 `0.5~0.73` 区间，必须重新校准后才能使用。

**Qdrant 在途检索合并**：仅合并同时执行的、完整问题及证据、查询向量、七维围栏、候选 ID 顺序、limit、集合与服务身份完全相同的真实检索。Session 是否为空影响 payload 投影并进入键，历史文本仍由每个调用者独立评分；自定义与内存 store 不使用此合并。完成结果不留作缓存，每个等待者获得独立候选副本，并重新复核有效期、围栏、槽位、分数和间隔。单个取消不影响其他等待者，全部退出取消共享任务；容量沿用 MaxConcurrentQueries，预算沿用 QueryBudget，原第二阶段准入不变。Reset、成功写入及索引刷新隔离代际并取消旧任务，旧结果不得交付到新代。

**本地索引刷新**：后台 worker 每 IndexRefresh/2 尝试完整元数据刷新，加载预算取现有 IndexRefresh。Qdrant 元数据读取复用原 Transport，带 deadline 时由调用方预算控制；在线 Search 的 QueryBudget、无 deadline 读取的默认超时保持原值。新鲜度仍为原 IndexRefresh；加载失败或索引过期时保持保守升级，不允许依赖过期快照判断确定未命中。

#### 拒绝原因统计

`SemanticStats.rejections` 是**每次 L3 查询恰好一个**的终结原因计数，用于把「没有 L3 命中」拆成可执行的问题：

| 键 | 含义 |
| --- | --- |
| `no_candidates` | 向量库未返回候选，或候选在本地复核后被全部剔除 |
| `fence_conflict` | 本地复核时围栏维度不一致（服务端过滤之外的兜底） |
| `slot_conflict` | 类型化关键槽位**取值不同**（两侧都写了、但写得不一样） |
| `missing_slot` | 类型化关键槽位**一侧缺失**（关键取值只在一边出现；方向性槽位只在查询侧出现才算） |
| `negation_conflict` | 否定极性相反 |
| `target_mismatch` | 命中后的适用性复核拒绝（主张范围 / 场景 / 答案形态不一致，见上） |
| `low_score` | 语义概率或重排概率低于 `score.threshold` |
| `low_margin` | Top-1 与最高分不同答案的间隔低于 `score.margin` |
| `timeout` | L3 查询预算耗尽 |
| `dependency_error` | Embedding / 向量库 / 重排服务异常 |

`slot_conflict` / `missing_slot` / `negation_conflict` **必须分开**：它们指向三种完全不同的处置（改语料 / 调口径 / 改否定识别）。合成一个计数就看不出「召回是被口径吃掉的」还是「被真差异拦下的」。三个都发生时按**移除候选数最多**的那个记一次。

`shadow_would_hit` 是 `shadow` 模式下**通过全部门**（含目标一致性校验）的查询次数。`shadow` 不回放答案，所以这是唯一能在不切 `enforce` 的情况下度量「如果开启会命中多少」的口径，也是对照验收集测误命中/召回的入口。

这些计数**留在 M8 自己的 `Stats()` 里**：Prometheus 的指标名与标签属于 M2，新增指标名或标签值是跨模块改动，不在 M8 内决定。计数本身不含提示词、答案、租户原文、服务地址或凭据。

异步 Context Profile 会将证据文本按 `chunk_tokens` 和 `chunk_overlap_tokens`（按四个 rune 近似一个 token）切成重叠片段；每片段独立写入受 `max_entries` 与 TTL 限制的索引，但共享同一原始响应。`stores` 统计的是**已写入的 profile 片段数**，不是请求数。Qdrant 返回的候选即使服务端已按过滤器筛过，本地也会再校验五重围栏和 `Extra` 围栏，不能把外部存储的过滤当作唯一安全防线。

`GetOrCompute` 的第二个返回值 `shared bool` 表示「本次结果来自合并（即自己不是 leader，没有真的发起后端调用）」。这个标记用于算「SingleFlight 省下了多少次推理」。

### SingleFlight（缓存击穿合并）

```go
type JoinStatus int
const (
    JoinLeader        JoinStatus = iota // 本请求成为 leader，需自己执行后端调用，完成后调 Handle 的 Complete/Fail
    JoinWaiter                          // 加入已有调用，result 中已带结果
    JoinNotApplicable                   // 不参与合并，按普通未命中路径处理
    JoinStoredHit                       // 初始 lookup miss 后、leader 创建前发现精确条目已提交
    JoinUpstreamFailure                 // 已加入的等待者收到共享的上游 HTTP 500
)

type JoinResult struct {
	Status       JoinStatus
	Layer        string
	DeliveryMode string // complete_replay / live_fanout / fanout_bypassed
	Entry        *Entry
	Handle       *JoinHandle
	Subscription *LiveSubscription // 仅 JoinLive 的 live leader/waiter 有值
	Err          error
	Failure      *UpstreamFailure // JoinUpstreamFailure 的只读正文及 Content-Type、Cache-Control
}
```

| 接口 | 语义 |
| --- | --- |
| `(JoinHandle) Complete(value []byte, contentType string, bypassOnly bool)` | leader 成功后调用：写缓存并唤醒等待者 |
| `(JoinHandle) CompleteUncacheable(err error)` | 上游完整但响应不能重建/超出 cache collector 上限时：不写缓存，live subscribers 正常结束，complete-replay waiters 重新处理 |
| `(JoinHandle) Fail(err error)` | leader 失败后调用：唤醒等待者 |
| `(JoinHandle) FailUpstream500(failure UpstreamFailure)` | 为已加入的完整回放等待者发布最终 HTTP 500，随后释放 key。正文须保持只读，结果从不入库 |
| `(JoinHandle) Context() context.Context` | 完整回放的生成生命周期由 leader 与等待者共同持有，全部离开、请求结算或网关关闭时取消 |
| `(JoinHandle) DetachLeader()` | leader HTTP 写入失败时结束其参与，仍在等待的参与者继续共享生成 |

`JoinLive(ctx, key, cacheable, FanoutOptions)` 是显式 SSE 扩展：只在 M0 `cache.singleflight.delivery_mode=live_fanout`、请求可 flush 且请求为流式时调用。它返回 leader/waiter 的 `LiveSubscription`；`JoinHandle.Context()` 是 producer 所有的 context，最后一个 subscriber 离开或网关 shutdown 时取消。leader 通过 `PublishSSE(frame)` 发布**完整 SSE event frame**。subscriber 从 sequence 1 回放完整 prefix，再按顺序读取 live tail。达到 per-flight/global journal、queue、subscriber 或 active-flight 上限时，新请求退回 complete replay；已在流中的慢 subscriber 单独得到 resource-limit error 并摘除。订阅者网络写不得由 M8 执行。

`Complete` 必须只在完整响应验证之后调用。M8 在 per-key lock 下执行 cache store 与 flight 删除；`Join` 在创建新 leader 前以同一 per-key lock 复检精确缓存，避免请求先 miss、后于前一 flight commit 才 Join 时再次生成。锁不跨 key 共用，外部 Store I/O 不持有 flight-map 全局锁。`Fail` / incomplete stream 不写入 Entry。

**`Complete` 与 `Fail` 幂等互斥**，两者只有一个生效。这一点是必需的——请求路径上会同时存在「正常完成」与「提前返回兜底」两条收尾路径。

为什么必须原子：原实现是普通 `bool` 的「检查后置位」，两个调用方（流式回放协程里的 `Complete`，与请求路径上的兜底 `Fail`）可能同时通过检查，然后**都去 `close` 同一个 channel**——Go 会直接 panic（`close of closed channel`），**整个网关进程退出**。

调用方使用 `Fail` 发布其他失败时，等待者收到 `JoinNotApplicable` 与 `Err`，按普通未命中处理。已加入的等待者仅在版本围栏仍有效时收到 `FailUpstream500` 发布的响应。随后相同请求可创建新 flight。

**口径修正（2026-09-27）：合并命中不再冒充 L2 命中。** 等待者复用的是 leader 的结果，它**没有读 L2**；改造前 waiter 分支同时累加 `hits` 与 `layerHits[1]`（L2），于是 `/debug/cache` 的 L2 命中数被合并数污染——而「该不该上 Redis」正是看这个数。现在：

| 计数 | 含义 |
| --- | --- |
| `layer_hits.L1` / `layer_hits.L2` | 真的从该层读到条目 |
| `layer_hits.MERGED` | SingleFlight 合并复用（**新增的第三个槽**） |
| `hits` | 对客户端确实是一次命中，**合并仍然计入**（因此 `hit_rate` 不变） |

> ⚠️ **会影响历史数字**：合并量大的工作负载下 `layer_hits.L2` 会**下降**（这是修正，不是回归）。`hit_rate`、`requests_total` 与 README 的实测数据不受影响。

### 存储层

```go
type Store interface {
    Get(key string) (*Entry, bool)
    Set(key string, entry *Entry) error
    Delete(key string) error
    Stats() StoreStats
    Name() string
    PurgeAll() int        // 清空本层，返回删除数
    PurgeExpired() int    // 清理过期条目，返回清理数
}
```

```go
type Entry struct {
    Value       []byte    // 完整响应体原始字节
    ContentType string
    StoredAt    time.Time
    ExpiresAt   time.Time
    Hits        int64
}

type StoreStats struct {
    Entries   int
    Hits      int64
    Misses    int64
    Evictions int64
    Expired   int64
    Errors    int64
}
```

`Entry.Value` 存**原始字节而非解析后的结构**：命中时可直接回放给客户端，避免反序列化再序列化的开销。这也意味着**缓存命中路径不解析响应体**——解析是调用方的事。

`(StoreStats) HitRate() float64`：无请求时返回 0。

内置实现：

| 实现 | `Name()` | 说明 |
| --- | --- | --- |
| `NewLRUStore(capacity int, ttl time.Duration)` | `L1` | 进程内 LRU + TTL |
| 内存 L2（`memory` 驱动） | `L2` | 带容量上限与过期清理 |
| `NewRedisStore(RedisStoreOptions)` | `L2` | 跨副本共享。额外提供 `Close()` / `Client()` / `Ping(ctx)` |
| `MultiStore` | `multi` | 多层组合，额外提供 `Layers() []Store` |

**Redis 键空间**：L2 的键前缀默认 `routecache:l2:`（`DefaultRedisKeyPrefix`），可用 `RedisStoreOptions.KeyPrefix` 覆盖。这与 M9 的 `routecache:affinity:` **不冲突**。

**`RedisStoreOptions` 的连接参数**（2026-10-02 新增，配套 M0 新增的四个 `cache.l2` 配置键）：

| 字段 | 对应 M0 配置键 | 兜底默认（`0` = 未配置） |
| --- | --- | --- |
| `DialTimeout` | `cache.l2.redis_dial_timeout_ms` | 2s |
| `ReadTimeout` | `cache.l2.redis_read_timeout_ms` | 500ms |
| `PoolSize` | `cache.l2.redis_pool_size` | 64（`DefaultRedisPoolSize`） |
| `MinIdleConns` | `cache.l2.redis_min_idle_conns` | 2（`DefaultRedisMinIdleConns`） |

**零值语义**：`<= 0` 一律按「未配置」走上面的兜底，因此**不写这些新键的旧配置，行为与改动前一致**（默认仍是 64 / 2 / 2s / 500ms；TTL 仍是 30min，既有 `ttl_seconds` 键未动）。负值由 M0 在加载阶段拒绝，装配层不会看到负值；`store_redis.go` 内部再兜一层，使直接构造 `RedisStoreOptions` 的调用方也拿不到负的超时或池大小。

写超时 `WriteTimeout` 与 `ReadTimeout` **同值**（`redis.Options.WriteTimeout = readTimeout`），目前**不可单独配置**——若将来需要分开，须由 M0 新增键并在本表登记。

**两个构造入口的差别（2026-10-02 登记）**：`NewL2Store(driver, addr, capacity, ttl)` 是「简单工厂」入口，签名里**没有**连接池与超时参数，因此走它的 `redis` 分支永远拿到上表的兜底值；要定制这四个参数只能经 `NewRedisStore(RedisStoreOptions)`。生产路径（M12 → `cache.New(Options{...})`）在 `driver=redis` 时直接调 `NewRedisStore` 并转交四个字段（`orchestrator.go:174-184`），所以四个新键在装配链上确实生效；`NewL2Store` 的 `redis` 分支目前只被测试覆盖（`cache_test.go` 的驱动选择用例）。

兜底口径由 `resolveRedisOptions` 承担，并由 `internal/cache/store_redis_options_test.go` 的三条测试离线守着（不连 Redis）：`TestResolveRedisOptionsDefaults`（不写新键 == 旧默认）、`TestResolveRedisOptionsConfigured`（写了新键 == 配置值）、`TestResolveRedisOptionsNegativeFallsBack`（负值回落兜底）。**为什么把它抽成独立函数**：`NewRedisStore` 启动时必须 `PING`（连不上就失败），没有真实 Redis 的机器上无法验证「不写新键时取到什么值」。

**提升职责边界**：`MultiStore` 只做无策略的逐层读写聚合，L2 命中时**不**自行回填 L1（`TestMultiStoreDoesNotBackfill` 守着）。条件提升只能经 `Orchestrator`，从而不会绕过频率门槛和 LRU 候选比较。

**分层命中的 `Layer` 取值**：`LookupResult.Layer` 在命中时取该层的 `Name()`，即 `L1` / `L2`。这个值会进 M2 的 `cache_layer_hits_total{layer}`——**区分 L1 与 L2 是判断「该不该上 Redis」的依据**。

### 跨副本领导者锁

```go
type distLock interface { // 未导出，仅说明语义
    Acquire(ctx, key, token string) (bool, error) // true 表示本副本成为领导者
    Release(ctx, key, token string) error         // 仅当仍由本 token 持有时才真正删除
}
```

| 驱动 | 行为 |
| --- | --- |
| `memory` | `noopLock`：**永远获取成功**（单机模式，不需要锁） |
| `redis` | `redisLock`：SET NX + token，租约 `LockTTL` |

**token 的作用**：Release 只在 key 仍由本 token 持有时才删除，避免「A 的锁已过期、B 拿到锁，A 又来 Release 把 B 的锁删掉」。

### 统计

```go
type Stats struct {
    Enabled        bool             `json:"enabled"`
    Lookups        int64            `json:"lookups"`
    Hits           int64            `json:"hits"`
    Misses         int64            `json:"misses"`
    Bypassed       int64            `json:"bypassed"`
    Stores         int64            `json:"stores"`
    StoreErrors    int64            `json:"store_errors"`
    SingleflightOK int64            `json:"singleflight_merged"`
    L1Admissions   int64            `json:"l1_admissions"`
    L1Rejected     int64            `json:"l1_rejected"`
    HitRate        float64          `json:"hit_rate"`
    LayerHits      map[string]int64 `json:"layer_hits"`
    L1             StoreStats       `json:"l1"`
    L2             StoreStats       `json:"l2"`
    InFlight       int              `json:"in_flight"`
    Invalidations  int64            `json:"l1_invalidations"`
    StaleStores    int64            `json:"stale_store_rejected"`
    Semantic       SemanticStats    `json:"semantic_l3"`
    Outcomes       CacheOutcomes    `json:"outcomes"`   // 新增（2026-09-27）
}
```

#### `Outcomes` 与 `SemanticStats`（2026-09-27 新增）

需求 5 要求把 **hit / miss / merged / false positive / false negative / query latency** 分开统计。`Outcomes` 给的是**互斥的七个结局**，其存在意义是：任何一个请求都恰好落进其中一个，「没测到」不会再被当成「没命中」。

```go
type CacheOutcomes struct {
    ExactL1       int64 `json:"exact_hit_l1"`
    ExactL2       int64 `json:"exact_hit_l2"`
    SemanticL3    int64 `json:"semantic_hit_l3"`     // 仅 enforce
    Merged        int64 `json:"singleflight_merged"`
    ExactBackfill int64 `json:"exact_backfill"`      // L3 查询前由 M8 复检发现的精确命中（含在 ExactL1/L2 里）
    SearchMiss    int64 `json:"search_miss"`         // 真的走完判定链路、结论是未命中
    Bypassed      int64 `json:"bypassed"`            // 门控或版本围栏拒绝
    NotExecuted   int64 `json:"l3_not_executed"`     // **「没测到」的总入口**
}
```

`SemanticStats` 在同一轮追加下列字段（全部只增不改，既有字段名与含义不变）：

| 字段 | 含义 |
| --- | --- |
| `skips` | 五条「没有执行 L3」的路径各自计数：`budget`（剩余 deadline 不足，**100% 是潜在漏召回**）、`busy`（并发槽位拿不到，负载相关的系统性漏召回）、`breaker_open`（依赖熔断打开，故障期的系统性漏召回）、`shadow_unsampled`（shadow 抽样之外，「没测」的规模）、`repeat_miss`（负缓存命中）。**跳过不是判定结论**，因此它们不计入 `lookups` |
| `stage` | 分阶段计数与有界延迟：`stage1_definite_miss` / `stage1_index_cold` / `stage1_too_broad` / `stage1_local_budget` / `stage2_runs` / `stage2_narrowed` / `stage2_unnarrowed`，以及 `stage1_p95_us` / `embed_p95_ms` / `vector_p95_ms` / `rerank_p95_ms` **和与它们一一对应的样本数** `stage1_samples` / `embed_samples` / `vector_samples` / `rerank_samples` |
| `stage1_index` | 第一阶段本地索引的状态：`ready` / `entries` / `keys` / `age_ms` |
| `breaker_state` | 0 = 闭，1 = 开（半开在实现上是「打开到点后的第一次放行」） |
| `false_positives` | 可自证的误命中次数（见下） |
| `false_positive_samples` | **脱敏**留档：只含 `fence_scope` / `question_scope` / `replay_digest` / `origin_digest` / `score` / `margin` / `at_unix_ms`。**绝不含提示词原文、答案原文、租户标识或服务地址**（铁律 8） |
| `false_negative_sources` | 潜在漏召回的五种来源逐一列出、**不做合并**：`stage1_definite_miss` / `stage1_local_budget` / `skip_budget` / `skip_busy` / `skip_breaker_open`。漏召回只能被「知道从哪里漏」修掉 |

⚠️ **`stage*_p95_*` 必须与对应的 `*_samples` 一起读。** 样本环为空时 P95 返回 0，而 0ms 是一个「看起来最好」的值——只看 P95 会把「这一段从来没有执行过」读成「这一段快到 0ms」。`stage1_samples == 0` ⇒ `stage1_p95_us` 无意义。单测 `TestStageLatencyIsNeverMeasuredByAccident` / `TestStageLatencySamplesAccompanyRealStage2Run` 双向守着（跳过路径样本数必须为 0；真的跑完时四个样本数必须都大于 0）。

**`false_positives` 的来源与局限**（M8 侧唯一可自证的「答案正确性」信号）：同一围栏、同一问题上，若先回放过答案 D1、随后回源得到 D2 ≠ D1，则两份答案至少有一份是错的。**它发现不了「一直稳定地返回同一个错误答案」**——那只能由离线验收集（内容层复核）承担，本条不得被读成「误命中已被完全度量」。

**新增指标仍不做**：以上计数全部留在 M8 自己的 `Stats()` 里，由 `/debug/cache` 透传。**本模块未注册任何 Prometheus 指标名或标签值**（M2 边界不变，见「拒绝原因统计」一节的既有处置）。分阶段延迟若要做成指标，须由 M11 按 `FROZEN-INTERFACES.md` §7 的 `routecache_l3_query_latency_ms`（标签 `stage ∈ {stage1, embed, vector, rerank, total}`）统一登记，M8 只负责把 `stage` 的四个阶段口径与样本数暴露在 `Stats()` 里。

**语义坑**：`Bypassed`（门控拒绝）**不计入 Hits**。`TestOrchestratorBypassNotCountedAsHit` 守着这条——把绕过算成命中会让命中率虚高，掩盖缓存实际无效的事实。

`Invalidations` 是本副本按模型定向删除的 L1 条目数；`StaleStores` 是被版本围栏安全拒绝的旧请求回写数。两者均只用于 `/debug/cache` 的诊断，不新增 M2 指标，也不含提示词、租户或版本原文。

`L1Admissions` 与 `L1Rejected` 是自启动或上次 `Reset` 后的累计准入决策数；它们用于判断扫描污染：若拒绝很多、L1 淘汰很多但 L1 命中仍低，应继续调小 L1 或提高门槛；若拒绝很多且 L2 命中高，可降低门槛后复测。

`Semantic` 不含提示词、答案、租户原文、服务地址或凭据。除累计查询/命中/失败计数外，它的 `query_p95_ms` 来自最近最多 2048 次 L3 查询，用于验收诊断；不得把它替代端到端请求延迟。`semantic_l3.shadow_would_hit` 与 `semantic_l3.rejections` 见「L3 ECHO-32 语义缓存」的「拒绝原因统计」，两者都只用于诊断，不改变任何对外响应头或响应体。

### 可选的 profile 查询刷新方式

`cache.l3.graceful_profile_search_refresh`（`SemanticOptions.GracefulProfileSearchRefresh`）默认 false。false 保留 profile 写入成功后立即取消旧代向量查询的行为。显式 true 时，仅普通 profile 写入成功触发的刷新让已经登记的旧查询沿原 deadline 自然结束；新调用立即使用新 generation。旧查询的返回结果仍全部作废，旧 waiter 收到既有 `errSemanticSearchRefresh`，按原 caller 剩余预算重新规划与查询，不返回旧代候选，不重置预算。

旧查询在独立的 retired 集合保留取消登记，current 与 retired 合计沿用原注册容量。启用时若 retired 占用使总容量已满，返回既有 dependency busy 并走完整回源，计入现有 busy 统计；不能另发未登记 RPC，也不能把这类 MISS 排除出性能分母。旧 worker 完成或最后 waiter 离开时释放 retired；调用者取消、原 deadline、clear/Close/Reset 与未启用独立索引选项时的 metadata warmIndex 刷新仍会取消，未增加队列或后台 goroutine。此选项可能让慢旧查询多占用名额，必须以独立配置消融实测，不承诺消除其他原因的取消或提高命中率。来源/TTL/七围栏/评分/margin 与普通性能入口门禁不变。

### 可选的索引查询刷新方式

`cache.l3.graceful_index_search_refresh`（`SemanticOptions.GracefulIndexSearchRefresh`）独立默认 false，不启用 profile 选项。仅在 `warmIndex` 完整 metadata 载入成功并发布索引后，true 让旧查询沿原 deadline 自然结束；false 保留原强制取消。失败、截断或关闭 stage1 的载入不触发该刷新。周期刷新与 profile worker 等待期间的 metadata 刷新都经过同一入口；向量快照的获取方式、刷新频率与预算保持原样。

索引选项复用原退休登记机制：新 join 使用新 generation，旧代即使成功也只返回 `errSemanticSearchRefresh`，在原 caller 剩余预算内重新规划，不交付旧候选。无论由哪项开关产生，current 与 retired 总容量始终合计；退休满额走既有 busy/完整回源，不发额外未登记查询。Clear/Reset、worker 退出、最后 caller 取消与原 deadline 仍可终止在途工作。该候选可能延长旧查询占用，收益与容量成本必须实测；不放宽 TTL、围栏、评分、来源、错误或停止门。PDT1 的 metadata/query 时间顺序与冻结强制刷新代码相符，但并未直接观察到 OS 中止者；新候选或后续成功不能改写旧失败或证明其唯一原因。

### 有界停止后台语义维护

`RequestSemanticQuiesce() SemanticQuiesceSnapshot` 是幂等、sticky、非阻塞的维护准入关闭请求；`RunSemantic(ctx)` 签名不变。请求与启动、task/tick 的准入共用锁。请求先取得资格时，延迟启动的 worker 和之后的新 unit 都不运行；已经准入的当前 profile 使用原 ctx、原各步预算收尾。已准入 metadata RPC 仍完成，但其未发布的本地重建在检查点中止，之后不启动可选向量预热/schema 维护；保留原完整快照，不以半成品更新 freshness。profile 等待容量或 refreshTick 时会被唤醒并重新过门，不通过取消已准入 RPC 来模拟 drain。未请求 quiesce 时，原 ctx 取消的强制退出语义不变。

Snapshot 的 `QueuedTasks` 是当时 channel 中的任务数，`ActiveWork` 是已准入的后台 unit 数。已从 channel 取出但尚在等待准入的任务不属于这两数；它们的和不是全部 accepted profile 的账本，更不证明已持久化。quiesce 不排空 backlog、不恢复 worker；新入队按既有 dropped/accepted=false 留证。原 `RunSemantic` 调用者拥有原 goroutine 的 done/join，并须让其 ctx、模型、Qdrant 与观察链一直存活到 return；超时才取消原维护 ctx，记录失败。

`RequestSemanticDrain() SemanticQuiesceSnapshot` 是用于关机排空的幂等、sticky 请求：停止新入队与新的索引/生命周期维护单元准入，唤醒等待中的 profile 准入并跳过前台退让延迟，并在当前 `RunSemantic` worker 返回前排空已经接受的 `s.queue` 与已取出但尚未准入的 task（Snapshot 使用接受入队时的计数，与开始执行在同一锁下交接，覆盖 receive→track 空隙及已取出待准入任务）。已开启 `RequestSemanticQuiesce()` 时停机即止的语义保持优先，仅在未请求 quiesce 时排空队列。

Gateway 的显式 `-semantic-shutdown-drain 8s` 模式采用一个总 deadline：先停止 HTTP 准入并完成原 HTTP drain，再清理剩余 fanout，发 `RequestSemanticDrain()` 请求并等待原 worker 排空队列后返回。默认 0 保留旧路径。M16 仅在 plan 明确 `gateway_shutdown_drain_seconds=8` 时给 helper/business 的实际冻结 argv 追加该参数；共享 8 秒低于原 Popen stop 的 10 秒等待，不为每段另给 8 秒。

新模式须有原实例 exit0 与恰一条实际 `semantic_shutdown_drained` JSON ack。`http_drained`、`fanout_cleanup_after_http`、`worker_joined` 必须 true，`forced_cancel` 必须 false，`pending_semantic_tasks` 与 `active_work_after_join` 必须为整数 0，`drain_budget_ms` 为整数 8000；请求时计数为非负整数，`elapsed_ms` 为有限的非负数且不超共享预算。缺失、重复、失败 ack、`pending_semantic_tasks > 0`、非零退出、超时、输出失败或任何原生 transport 失败都使新组无效；不能以随机等 idle、上游写入 200 或进程正常退出替代该证明，也不追改 PDU4 等旧失败。

### 可选来源元数据

仅当调用方显式传入 `SemanticInput.Diagnostic` 时，既有请求级 `SemanticTrace` 增加来源审计元数据；默认关闭，不记录答案、向量或原始会话，不改变 ID、围栏、TTL、评分、准入或学习决策。

实际 L3 命中增加 `source_selected`：`actual_point_id` 是选中条目的原 ID；`value_sha256/value_bytes` 对该条目原始 Value 字节计算；`stored_at_unix_ns/expires_at_unix_ns` 缺测为 null。`query_scopes` 与 `selected_scopes` 分别保留实际查询和条目的七项 scope。`snapshot_check_unix_ns/unexpired_at_snapshot` 仅说明诊断快照时刻的到期检查，原资格检查的精确时刻未观测，故 `eligibility_check_time_observed=false`、`eligibility_checked_at_unix_ns=null`。只有查询与返回条目均含非空会话时记录 `selected_session_observed=true` 及会话摘要；空值或查询投影排除的字段不推断为已观察。

普通 Store 同步调用在既有 final stage 的 `profile_enqueue` 对象记录 `full_value_sha256/value_bytes`、`queue_input_scopes`、`value_available_before_queue_unix_ns`、`queue_result_observed_unix_ns` 与真实 `accepted`。scope 来源是既有 `semanticEntryFrom` 对提交输入的计算，并非已持久化 profile；`persisted/visible/actual_point_id` 始终为 null，入队成功不能证明写入或可见。该对象更新已存在的请求级 map，使调用方此前取得的 stages slice view 可见；后台 worker 不写请求 Trace。

完整 native point、实际写入/读取版本及其可见时序须由另行启用的有界原始证据采集证明；这些元数据不能单独证明完整来源链，也不向生产默认开启诊断。

### 副作用

| 行为 | 说明 |
| --- | --- |
| `RunJanitor` | 阻塞运行，由 `ctx` 控制退出。内部起 ticker，不额外派生 goroutine |
| `RunInvalidationSubscriber` | Redis L2 下阻塞订阅版本失效消息，`ctx` 结束时退出；内存 L2 下立即返回 |
| `RunSemantic` | 启用 L3 时消费有界 profile 队列；后台当前任务优先等待实时第二阶段查询连续空闲一个既有 QueryBudget 窗口；持续查询时，非空 backlog 共用首次等待起算的 max(QueryBudget, stage1.IndexRefresh) 窗口，期满后各画像只等待可用空闲名额，不逐任务重置窗口（Stage1关闭时用QueryBudget，backlog 耗尽后下一批重新起算）；空闲时立即继续，不新增配置（准入时须保留一个额外前台名额；容量为1时只在无在途工作时准入），空闲容量不足时以既有 AcquireTimeout 轮询，不排在前台查询之前。单 worker 每个画像（embedding 到向量库写入）持有一个名额，与第二阶段工作共享 MaxConcurrentQueries 上限，不新增容量或超时参数。后台准入/释放不更新时间戳、不增加查询 busy/budget 计数；用进程单调时钟记录查询准入与释放，Reset 清理记录。尚无查询或已经空闲且有名额时立即排空队列。画像 embedding 与每次 Put 的独立超时沿用原配置，但均继承 RunSemantic 的 ctx；关闭取消等待、在途模型请求和向量写入，并释放名额；等待期间仍消费同一个 worker 的索引刷新 ticker，不因延迟画像让索引过期；已开始的 profile 不抢占。服务错误只累加诊断计数，不影响请求路径。**启动时与每 `stage1.index_refresh_ms` 一次**做一次向量库**元数据**载入（Qdrant `points/scroll`，只取 payload、`with_vector:false`，**不取答案**）以补齐第一阶段本地索引；载入失败不把索引标为就绪。元数据载入成功后另行以相同查询预算加载有界 `with_vector:true` 快照，仅取第二阶段预测所需的向量与元数据，不取答案和历史会话；失败只跳过新快照，不改变实际检索。刷新复用 `RunSemantic` 自己的 ticker，**不额外派生 goroutine** |
| `ProbeSemantic` | 启动时仅进行依赖契约校验；不会写入缓存、不会使用业务请求数据。探针要求 Qdrant 默认向量维度等于 Embedding 返回维度，防止 collection 可访问但 profile 永久写入失败。超时预算为 `embedding.timeout + reranker.timeout + query_budget`，从配置推导。 |
| `LookupSemantic` | 累加决策计数（`lookups` 只在**真的发起第二阶段**时累加；三条跳过路径各自进 `skips`），并可能触发一次本地索引读锁。它**不会**改变 L1/L2 的读写行为 |
| `Reset` | 同时清空第一阶段本地索引、负缓存与全部新增计数 |
| 网络 | 仅 `L2Driver == "redis"` 时连 Redis；版本切换会发布只含哈希作用域的 Pub/Sub 消息 |
| 状态 | `Lookup` 累加计数并更新有界频率估计；`Store` 先检查版本围栏，再写 L2、条件写 L1；`Reset` 清空数据与统计，但保留生效版本围栏 |
| 磁盘 | ❌ 不写磁盘 |

### 文档标签精准作废

开启 `cache.tags.enabled` 后，可用 `X-RouteCache-Cache-Tags: doc:alpha, tenant:t1:kb-42`，也可在请求 JSON 的 `metadata.routecache_cache_tags` 或顶层 `routecache_cache_tags` 传字符串数组。网关合并两处来源，去除首尾空白、排序和去重。标签区分大小写，以 ASCII 字母或数字开头，其余字符允许字母、数字、冒号、点、下划线、连字符和斜杠。网关在转发前仅剥离专用字段，保留其他 OpenAI 请求字段。

请求标签代表答案依赖的文档集合。精确键、合并键和 L3 语义围栏包含集合及其代次。同一租户的同义改写须携带相同标签集合才能复用。租户由网关鉴权与可信代理规则确认。Redis 代次保留 24 小时并在访问时续期。代次缺失时生成新值，避免恢复旧命名空间。

`POST /admin/cache/invalidate-tags` 复用管理密钥鉴权，请求格式为 `{"tenant":"tenant-a","tags":["doc:alpha"]}`。显式管理密钥可以指定目标租户。使用业务密钥作为管理鉴权回退时，仅允许清理该业务密钥确认的租户。成功返回 `tags_processed`、`l1_deleted`、`l2_deleted`、`l3_deleted`、`duration_ms` 和 `layer_outcomes`。依赖错误返回 503 和同一格式回执，可按原请求重试。

L1 在条目淘汰或过期时同步回收倒排成员。L2 以 `rc:tag:<scope>:<tag>` 保存带 TTL 的 Redis 集合，`scope` 由缓存命名空间和租户派生。L3 在画像存储和 Redis Search TAG 字段均写入标签。管理作废更新所选标签代次，成批删除对应 Redis 键和索引集合，并清除本地 Stage-1、向量候选及决策备忘。跨副本通知负责回收本地记录，其他副本的请求也以 Redis 中的新代次立即隔离旧值。管理回执汇总当前副本与所连存储实际删除的条目。

作废完成后提交的新请求无法读到旧代次，先前已发出的响应仍按原请求生命周期完成。旧代次在途回写须通过代次验证。多个标签命中同一条目时按一个删除计数。共享 Redis 的 L2 和 L3 可分别使用独立数据库或实例，因此部分失败会分层返回。

### L3 判等并发

每个判等端点维护独立的在途上限。初始上限取 16、配置的查询并发和启用的文档并发中的最小值。实际调用完成后更新 16 个样本的 P90、延迟 EWMA 与超时率 EWMA。请求超时、侧车返回过载或延迟超过配置超时的三分之二时，上限在冷却窗口内最多折半一次。持续低延迟且仍有用满上限的需求时，每次只恢复一个名额。达到上限或处于冷却时走原有快速回源，依赖熔断继续处理实际调用失败。

## 禁止事项

1. **不得把「不确定安全」的请求当成可缓存。** 遇到新的请求特征时，默认选择是绕过，而不是赌它安全。
2. **不得减少缓存键的维度。** 任何能改变模型输出的因素（新增的生成参数）都必须进键。加新参数时同步改 `GenerationParams` 与 `BuildKey` 的 `paramDoc`。
3. **不得把 `Bypassed` 计入 `Hits`。** 会让命中率虚高。
4. **不得把 `Complete` / `Fail` 的原子互斥改回普通 bool。** Go 会因重复 `close` 而 panic，整个网关进程退出。
5. **不得让 leader 的失败传播给等待者当失败。** 等待者应回到普通未命中路径。
6. **不得手写字符串拼缓存键。** 必须走 `BuildKey` 的确定性 JSON 方案。
7. **不得让 `Lookup` 返回错误来表达「缓存未启用」。** 未启用是正常状态，用 `Cacheable: false` + `Reason` 表达。
8. **不得在 M8 里做租户配额或限流。** 租户隔离在键里（`TenantID` 参与键），配额是 M10 的职责。
9. **不得在 M8 里决定「缓存对性能有多少收益」。** 指标由 M11 记录，M8 只暴露自己的 `Stats()`。
10. **不得在版本切换后让旧 `Key` 回写。** 必须经 `Store` 的版本围栏；不能由调用方靠「先读后判断」实现，因为在途请求会产生竞态。
11. **不得让 L3 第一阶段发起任何网络调用。** 含 embedding、向量库与重排。第一阶段一旦联网就不再是「廉价阶段」，两阶段结构失去意义——这是正确性约束，不是性能约束。
12. **不得把「没有执行 L3」计成「判定为未命中」。** 熔断打开、剩余预算不足、并发槽位拿不到、shadow 抽样之外、负缓存命中，五条路径各自进 `Skips`，并在 `Outcomes.NotExecuted` 汇总。把跳过并入 miss 会让「跳过」与「结论」无法区分——历史上最贵的一类事故就是「没测到」被当成了「通过」。
13. **不得把 `stage*_p95_*` 与它的样本数分开读。** 样本数为 0 时 P95 = 0，那是「没测」而不是「很快」。

越界时应怎么办：需要接入语义缓存（L3）或向量库 → 在本文档「变更记录」登记，由 M8 新增一个 `Store` 实现或新的查找层；这属于 M8 单模块改动（外加 M0 加配置、M12 加装配）。需要改变「哪些请求可缓存」的策略 → 改 `policy.go`，属于 M8 单模块改动，但**必须同步更新本文档的门控表格**。

L3 调试 stage 字段 speculation_started 记录在第二阶段发起的预测数；speculation_reused 记录完整批次匹配而采用预测路径的次数（包含随后超时/失败），不等于成功命中数；speculation_discarded 记录其余退出/不匹配路径。全部请求退出后 started = reused + discarded，Reset 清零。

### 显式验收工具的已关闭日志表示

仅 M16 `NativeStack` 新 plan 可声明 `gzip_closed_gateway_logs: true`，并冻结 `closed_gateway_log_gzip_limit_bytes: 25165824`；默认 false。它不改变 Gateway 日志接收、缓存策略或测量期输出。所有原服务退出、Gateway 原实例 exit0 与 drain ack、`Diagnostic.assert_cleanup_safe()` 通过后，才以拒绝共享写入的 Win32 读句柄证明日志 writer 已关闭。两 Gateway 日志流式压为无文件名、mtime0 的新 gzip，合计实际 encoded 上限24MiB；先独立 CRC/完整解码复核原 bytes/SHA、owner/文件实例/进程创建身份，再删除本新组的明文重复表示。旧组不处理。先计24MiB临时增量和64MiB收尾，原全根监测保留明文+gzip同时存在峰；每64KiB检查停止，删除与原 scanner 同锁。失败永久拒绝组准入，保留现存明文/部分 gzip 和错误，不能通过丢弃日志降低预算。

`stack_close.gateway_log_gzip` 记录 original/encoded 两组 bytes/SHA、独立 decoded bytes/SHA/CRC、原 writer 与父 actor 身份、写句柄关闭/文件稳定/明文删除证明、aggregate cap 与 CPU/wall。成功 `gateway_access_logs` 指向 `.log.gz`；source audit 必须按完整解码的原字节读取并核 SHA，不能过滤未知行、诊断、向量或失败。它不是性能优化或放宽来源规则。

## 引擎 KV 驻留

网关将 TTL 前缀观察留在亲和目录和原有 Redis 共享键空间。引擎事件更新进程内的实例驻留视图，供路由计算连续命中块数。 [前缀亲和协议](prefix.md#引擎-kv-事件)

## 变更记录

2026-11-27：固定星期与显式保修档位进入 L3 护栏，严格识别的纯文本答案按首尾空白归一去重。完整回放共享生成的参与者生命周期与最终 HTTP 500。

2026-11-26 新增短陈述的实体、赋值、换算方向和内联资料请求约束。

2026-11-25 语义查询、重排共享工作和向量检索贯通单次查询预算。

- 2026-11-24：拆分取消批次的短排空与连续失败的完整冷却，报告前置重排预算拒绝。

- 2026-11-24：Redis Stack 拆分依赖准入，新增重排熔断、取消冷却和实际 RPC 超时计数。统一中文确认尾词和否定谓词比较，补齐容量单位、整体量词、团队别名及明确的输出格式判定。

- 2026-11-22：扩展句中计量单位词法、词级极性和双语显式查询目标守卫，覆盖正反疑问、同义改写及快通道与重排。

- 2026-11-22：支持按文档排队的重排、合成批次探活、带分差上界复核的等价答案合并，以及 Redis 围栏画像批量 Embedding。

- 2026-11-22：新增 Redis Stack 七围栏空桶检查及重排输入、并发标量观测。

2026-11-22 修复带尾随输出指令的计量问句被误记为 `missing_slot` 的问题，统一问号后的单位声明切分与事实子句边界。

2026-11-22 区分 L1 候选准入统计与容量淘汰，为 Redis Stack 搜索设置独立期限，并扩展通用计量单位识别。

2026-11-22 增加基于原文 Embedding 的 Redis Stack 快速通道，区分疑问助词与实际否定，按显式请求单位对齐槽位。灰区使用独立的余弦及重排阈值。保留 Embedding 双优先级队列及 Redis 长度前置过滤。

2026-11-17：Embedding 计算键不再包含未发送给该模型的生成参数；前台、在途共享与画像向量复用统一采用实际计算身份。保留其余身份隔离及全部答案七围栏、当前向量检索、TTL/取消/Reset；增加 C32 不同 seed 合并、独立取消/向量副本，以及不同生成参数的 MISS/独立答案/画像记录回归。不增加配置或更改服务处理能力。

2026-11-17：画像写入按完整七围栏刷新在途向量查询，避免无关记录持续取消/重试查询。覆盖七维隔离、同围栏立即取消/graceful 退役、已完成未交付结果失效、新任务身份与清理；索引/Reset 全局刷新语义保持。

2026-11-16 v4：普通查询、reuse enforce 与 margin 审计共享请求内答案等价比较器；支持严格单条完整响应的相同解码正文，以及既有有限矩形求值器独立验证的正确数值表示。拒绝未配对surrogate、未知答案/配置事实、真实冲突、上下文或围栏变化；保留非正文语义字段、候选分数、未评分竞争上界与全部最终放行门。新增脱敏等价依据，不改存储答案或返回字节。工程回归不等于原固定Mock命中率或40/30目标达成。

2026-11-16：M8评分重构，集中排序/分差/授权判定；同分按原始logit及稳定身份确定第一名但不扩大margin。重排完整批次原子校验，漏分/重复序号/歧义JSON均按依赖失败，避免把未评分竞争者当零分。新增低margin真实竞争答案脱敏证据；有限数值边界统一。沿用全部既有M0配置、阈值、候选数与M11/M3契约，无新硬编码调参；排序可复现不等于业务复用已获证明。

2026-11-16 v2：新增有限完整workflow票据和可取消实际槽等待；Reset/关闭先取消前台票据再等待生命周期写门，保留共享waiter及后台预算所有权。

2026-11-16：新增缺省关闭的 L3 完整判定契约，细节见本页「L3 完整判定」；保留取消、依赖故障与有界资源保护。

2026-11-15 4030 候选：补齐严格完整答案的对象成员排列等价，新增 opt-in low_margin 脱敏证据；后台画像复用完整身份相同且未过期的 completed embedding，增加计算 memo 命中/合并/驱逐/失效/最后等待者取消及驻留标量。默认关闭的 CoalesceProfiles 只合并完全相同的排队任务；CanonicalRerankOrder 对实际 HTTP 文档排序后精确复用并逆映射分数。保留重复文档、真实竞争答案、.92/.08 实验门槛、完整请求、TTL/版本/Reset/取消及单 worker 边界。对点回归与现有正确性/停机回归须由本轮统一执行；尚不声明命中率、CPU、数据新鲜度或 40/30 性能目标达标。

2026-11-15：修复可选生命周期 publication 等锁只受 QueryBudget 限制、绕过较短 SyncBudget 的缺口；总预算前移且继承到后续实际查询。新增等锁、准入、慢依赖取消、预算不重置及本地提前 MISS 回归；默认配置与安全门槛不变。该生命周期选项未在本轮 C32 全开压测中启用，本修复不构成该慢尾的提速归因。

2026-11-13 完整回放候选：Join/JoinLive 新增可选 KeyInput 请求绑定；封闭旧存储、并发回填、本地完成态及远端轮询的守卫/版本绕行。兼容旧合法条目与关闭守卫的旧调用；新增 M8/M11 定向回归。候选静态准备不等于已编译或运行验收。

2026-11-13：修复有界周期在跌破 H 后提前终止、未到 L 的清理状态缺口；新增跨周期/到 L 后不抖动/保护期/Reset 回归和同构仿真。答案守卫补充独立整数输出格式检查，数值事实证明仍仅限原范围。

2026-11-13 rev3：恢复 metadata I/O 与本地 CPU 构建的原预算作用域；Load 沿用 IndexRefresh 有界子 ctx，完整 CPU build 使用原 owned 父 ctx，继续检查 quiesce/Reset，禁止 context.Background 或扩大网络/停机预算。确定屏障回归覆盖 I/O 子截止已过但 owned 存活时完整发布，以及 owned 取消/quiesce/Reset 时拒绝发布。

2026-11-13 独审补正：metadata 刷新在发起 Load RPC 前取得索引 Reset 代号，并将同一 token 带到本地构建和最终发布；Reset 期间才返回的旧 RPC 不得取得新代资格，不得覆盖新快照或更新 freshness。确定性 held-Load→Reset→release 回归同时覆盖 Reset 后空索引和已发布新完整快照。

2026-11-13：修复在线写回后台在持续查询下的逐任务重复退让；非空 backlog 共用一次等待窗口、保留原单 worker 与前台保留名额。全库索引刷新复用完整相同推导输入的不可变已发布元数据，原会话仅保留摘要；取消、quiesce 与 Reset 代号检查覆盖本地构建及最终发布，半成品不更新 readiness/freshness。已准入 RPC 正常收尾，quiesce 后跳过可选后续维护；没有扩大预算、清空 backlog 或把失败伪记成功。

2026-11-12：扩展数学记录式角色及时间/完整允许集合的组合语法；完整解析沿旧证明/质量路径，原canonical签名不变。局部 typed 矛盾经完整归属后硬拒，防止未知尾句把错误单位/结构关系洗回模型；新增参数化与强制 Equivalent 反例。旧循环 Mock、库、GT、阈值及 margin 不变。

2026-11-12：新增默认关闭、只读、同步、无排队的 `ReuseShadow`，区分完整可证/明确不兼容/未能证明。重用原检索与重排协议，仅对通过硬隔离的未知任务调用独立复核器；意见绝不改变真实缓存结果。增加显式总时限/候选/并发/调用名额边界、取消和Quiesce回收、纯标量可选统计；默认输出保持旧形状。原槽位门、阈值、ID、向量、写回及生产放行保持不变。仅httptest验证组件与连线，真实判定模型效果 NOT_RUN。

2026-11-12 v6：增加词级 given/rule/request span 所有权、规范后事实冲突检查与同目标幂等；完整输出和所有缓存安全/质量门保持。独立复核发现并收紧未明示库存目标、裸名单必要方向、仅范围准入方向及无后件条件头的歧义。银行、旧证据和冻结数据标签不修改，v6 新问法须在最终源码冻结后另行独立生成。

2026-11-12 v5：新增完整正文角色 proof 与绑定输出契约的高层视图，统一 writer/reader/stage1/hybrid/最终目标的词面误拒处理；保留未知/上下文/必要充分/额外条件与所有质量门。增加默认关闭的整库向量预热禁用选项与固定状态快照，原始请求、银行与向量不变。v4 全集自此为暴露回归，不能作为 v5 独立验收。

2026-11-12 v4：按冻结 v3 的外部 overlay 槽位差分修复完整任务内部的数量/作用域误拒及配置属性误分类；必要与充分分离，未知关系/上下文拒绝。补上下文证明运输、metadata正文不保留、memo历史隔离及stored projection不能绕前提回归；旧库可实际字段证明后派生，无须重新生成向量。v3 只作诊断/回归，后续未读问法必须在 v4 freeze 后独立生成，不能将 v3 重测称为独立验收。

2026-11-12：修复校准中长方形面积被错误复用于同边长、同平方单位的对角线平方任务的问题；有限完整语法绑定边长角色/单位、具体所求和输出单位维度，未知/多步/额外几何条件保守拒绝。增加独立措辞正例、同数不同任务/单位/角色与旧 payload 派生回归；不改 stage1 性能流程、既有安全门或阈值，最终独立保留集仍待验证。

2026-11-11：第一阶段复用既有稀疏 quantity 倒排提前验证完整硬交集，非空时避免宽极性前缀复制；空集沿用原拒因路径。新增全扫描候选 oracle、原路径等价及超预算不返回部分结果回归；不改门、默认值或接口，真实性能由相同校准请求前后复测验证。

2026-11-11：在相对日/24小时制/明确时长的有限完整语法内增加时间事件角色，阻断 preview 中完成时刻倒推开始误复用开始时刻正推完成的问题；保留原数值、否定、阈值与 margin。独立措辞正例、同数反向、跨日时长及不合法/额外时区条件回归覆盖；未读取 heldout，不额外放宽面积/周长竞争或账户 only 作用域门。

2026-11-11：修复 preview 同数字反例在原 .92 门下仍可复用反方向单位、错已知/所求比例角色、错要求/事实账户状态及错允许/禁止集合答案的问题；新增有限、完整语法的角色绑定硬约束及歧义显式拒绝。另区分明确库存补齐与到货累计。未读取独立 heldout 来调规则，不改共享消息字节或放宽原安全门；正确性仍须独立 heldout 验证，不能用这些回归宣称一般数学安全。

2026-11-11：修复真实预览中数学闭区间“两端都包含”被当成附加数字 2、与无该冗余措辞的真改写发生 slot_conflict 的问题。只跳过封闭相邻短语中该位置的语言性数词；保留真实数量和闭开/边界差异，新增同数字不同答案竞争反例。存量受影响 profile 槽位须原生重导，不扩大为一般数学关系放宽。

2026-11-11：新增固定实例级 `Options.ReadOnly`，阻止精确/语义正文持久写入和命中晋升，保留正常查询、统计、元数据维护及本地临时合并交付；默认行为不变。用于预置知识库与留出集隔离，不提供运行时切换或绕过策略的种子写入能力。

2026-11-11：可选 `SemanticVectorStoreOptions.HNSWEF` 装配 Qdrant 原生查询参数；0 保持原请求，非法值拒绝，非零实际参数进入在途检索身份，避免不同 EF 的实验错误共享一次查询。

2026-11-11：答案间隔只对明确完整 chat.completion 的顶层 id/created/usage 忽略差异；完整回答及所有嵌套语义字段、系统指纹保持。非约定/未知/重复键回退原比较，不改变原文回放及 profile/检索/安全门。此修改针对已离线复现的元数据误竞争，实际召回和延迟收益仍须独立测量，不能追认为旧 low_margin 的全部原因。

2026-11-11：修复已知生成参数解析错误被丢弃的缓存键碰撞、null 误当 0、L1/L2 返回元数据竞态、L2 FIFO 历史索引泄漏及旧过期读取误删新值；移除跨请求正文规范化明文 memo，保持 `NormalizeMessages` 输出不变。Redis namespace 按字面前缀转义与复核。L3 新增有限响应上限、拒绝重定向并脱敏 HTTP 错误，保留取消/超时错误身份与 failure-open。按本轮安全决策，默认省略/null temperature 改为 BYPASS，显式允许非零温度时保留兼容；原请求不改写。新增回归，真实 Redis 集成因本地无实例未运行；重复长文本重新规范化的 CPU 代价未量化。

2026-11-04：B24 增加默认 nil 的 `SemanticInput.Progress` 与请求内 `SemanticLookupProgress.Stage1()` 通知，在现有本地规划后、任何第二阶段网络前至多非阻塞发布一次真实三态、固定原因和候选数量。供 M11 协调派发，不新增规划、等待预算或 HIT 许可；规划前终结不虚构事件，调用方同时监听完整查询及取消。原七维围栏、槽位/目标/分数/间隔与检索、学习、计数保持原语义。

2026-11-04：修复确定MISS预筛漏掉“各候选分别违反不同必要条件”的混合集合，并在既有shortlist之后判定，避免已被原重排预算裁掉的可行候选阻止安全早退。补充enforce/shadow真实HTTP夹具验证混合必拒及shortlist必拒均为1次真实检索、0次重排，保留全竞争集合及原单原因回归。覆盖范围不等于已有19条low_margin尾部；未取得新C64端到端收益前不宣称性能改善。

2026-11-03：v14只扩占用观测：新增workflow及两时点pool标量，和observer_workers_only分类slot计数/真实hold累计；明确继承请求marker给profile/spec而非sticky开关，Reset隔离旧计数代。快照504B，JSON设计cap1536B（保留旧1024 red）；不扩fulltrace、模型池/向量池或其它资源门，不改AcquireTimeout或任何策略，2/8配置比较由调用方另行冻结。

2026-11-03：Round004 增加默认关闭的固定 scalar observer，细分同一 stage2_admission_rejected 的入口/workflow/依赖子门，并观察请求 helper、准入、共享等待及已完成 worker HTTP 事实；JSON 缺测为 null。v11单快照480B（v14占用增量为504B），不扩完整文本trace，不改判定或取消。投机与未观测共享 worker 的 RPC 归属保持未测；源码词法保持v10，S4数据记录草稿未纳入。

2026-11-03（Round003 v10）：保留 v9 扩展独审 69/84 的上下文拒绝证据，停止追加上下文黑名单。恢复低层原始提取，在 entry/profile/finalclaim 的高层以既有 v7 fully-covered 配置事实 guard 正向认可泛化收尾；调用图单向，低层 parser 不调用高层 helper，避免事实层级解析和模型文本 helper 的递归。其他范围保持不变，原负例及缩小后的独立验收范围继续保留；性能未验收。

2026-11-03（Round003 v9）：保留 v8 独立复核 58/59 的拒绝证据；遗漏“根据上述证据”等一般上下文引用时，泛化输出收尾仍被误作可剔除量词。v9 仅扩展保守回退的指代词及上下文引入词，覆盖上述/前述/以上/先前及根据/依据/引用/参考等结构，不按完整生产句例外放行；原白名单、真实任务量词、模型输入、记录身份和判分门不扩展。未证明 v8 已发生不安全 HIT，修复验证不能追认其准入。

2026-11-03（Round003 离线候选）：为封闭泛化输出收尾中的 `only` 增加量词上下文识别。query 与新 profile 的量词槽位、Stage1 posting 及最终主张视图随之改变，需重建旧状态；其他槽位、记录 ID、原文和真实检索/评分门保持。embedding 模板仍使用旧字面量词值，避免本轮解析修正顺带改变既有实际模型输入；输出指令本身完整保留。数字/JSON/结果数量/字数/第一项等输出限制与未知上下文不剔除。两条现场 S3 请求仍不得绕过缺失 `once` 的最终目标门；离线槽位覆盖不代表 HIT 或性能达标。

2026-11-03：Round002 将有界配置事实规范化限定于 embedding 计算，避免改动共享 question normalizer 所影响的存储身份及重排；profile/前台计算输入统一并按服务、七围栏、Evidence/History 隔离。保留原文硬门、独立重排、不同答案 margin 及原写回策略。v5 独立复核发现 8 个配置/观测/最大值改写；v6 修复后仍有 5 个部署范围或每批/每次/每条关系碰撞，两版均拒绝准入并保留失败。v7 按主体关系收窄，未明确覆盖的范围保守回退。新增实际 HTTP 输入红绿、未知条件/格式保留、profile 预热与原文检索/重排验证；性能尚未测量。

2026-11-03：修正中文非序数缓存层被误作审批等级的问题；补充邻接名词、审批混合、异层、顺序、完整数词与不定层级测试。v1 独立复核发现多位数词后缀误作 L1–L4；v2 左边界补丁仍遗漏传统数词，且未知层号回退审批等级可被混合句吸收；v3 完整数词围栏仍错误解析部分相对、指示层级，三版均不准入并保留失败证据。v4 增加相对层级拒绝与有界指示语境绑定，保留预置句的明确进程内语境。自然改写的离线槽位兼容率属于诊断结果，不是性能或语义正确性验收。

2026-11-01（pd31 请求事实硬门）：根据每向量维数误取缓存容量、及缓存存活时长误取容量的独立来源证据，新增单事实主体/属性/层级提取与硬拒绝；计量问题关系无法可靠绑定时保守回源。新 profile 使用同一提取，检索候选及最终回放均从实际原问题复核，旧槽位与缓存/预执行重排结果不能替代事实证据。未使用 trace 序号、intent 标签或整句生产例外，未改分数、margin、TTL、输入、Mock 曲线或资源门。验证须由新的独立窗口完成，所有历史失败保留。

2026-10-31（pd31 中文缓存层序数）：`第X层`（一至四）与既有 `第X级` / `L1`–`L4` 使用相同 `cache_layer` 取值，并复用层级跨度排除中文数量误提取。修复「第二层共享缓存」漏识别而允许复用进程内缓存答案的问题；保留缓存层的方向性缺失口径、层顺序与非序数审批等级。新增四层别名、不同层拒绝、未知层方向、审批等级及实际 Lookup 决策回归。阈值、margin、TTL、容量、输入与 Mock 曲线不变；未增加一般 TTL/容量属性判定。原失败组不由此追认，验证以新的独立窗口为准。

2026-10-31（M16 已关闭日志表示）：新增默认关闭的 post-stop gzip 表示与完整 decoded SHA 验证；仅处理新组原 writer 已退出的日志，缓存/来源判定和测量期接收不变。实际验证以独立 window55 回执为准，本文不预称通过。

2026-10-31（pd31 profile 刷新候选）：新增默认关闭的 `graceful_profile_search_refresh` 配置接线，仅延后普通 profile 刷新对旧查询的主动取消；旧代结果仍丢弃并沿原预算重查，退休登记与当前登记共用原容量。其他强制取消不变；针对实际 PDO1 已捕获的 profile 刷新/查询重试路径，验证与效果以本轮原始测试及独立新组为准，不修改旧失败判定。

2026-10-31（pd31 来源观测）：仅在既有可选 Diagnostic 下增加实际 selected 元数据及同步 profile 入队回执；未知持久化、可见性与资格检查时刻保留 null。默认关闭，不改缓存行为；验证状态以本轮实际命令回执为准。

2026-10-31：语义 profile 身份升级为域分隔 v2，将 ExtraScope 与其余六项围栏共同纳入确定性 UUID；新 payload 标记 `profile_identity_version="v2"`，旧缺标记条目保留 opaque ID 并继续严格七围栏读取，未知标记拒绝，metadata 刷新不迁移旧点。说明新旧共存的重复候选/安全 MISS 代价、独占兼容验证、待审存量迁移及回滚边界；补充空 collection 的原生八项 keyword 后台维护触发。未修改精确键、规范化、评分、TTL、生产默认或八项索引组合。当前批次验证状态以 li31 报告及原始修前/修后物证为准。

2026-10-30：新增两条命中后的**答案适用性**维度（`internal/cache/semantic_applicability.go`）：场景维度与答案形态维度，与既有目标一致性校验并列，不通过同样记 `target_mismatch` 并回源；不淘汰竞争候选、不改分数与 margin、不接受任何已被拒绝的命中。修掉的是 L3 错误复用：命中前硬门两侧槽位完全相同（「当向量库不可用时，第二层共享缓存默认存活时长会变成多少？」与「第二层共享缓存默认保留多长时间？」都只有 `negation=false`）、主张范围复核两侧也都为空，旧实现因此直接放行。场景维度只对**异常状态**（条件从句含否定字）生效，常规触发条件与默认态仍然放行；答案形态维度按句法判定（是非题 / 取值题 / 陈述），不含任何主题词。既有行为全部保持：`negationAssertion` 的否定极性口径未改（其字节级时间词窗口缺陷当时**登记为已知缺陷并刻意未改**，已于同日后续修复轮修正，见下一条）；命中前硬门、围栏、双分数门、margin 门、隔离规则、配置默认值与评审入口的 L3 开关均未改。新增 M8 单元测试覆盖旧错误为何会发生、新拒绝边界与不应被拒的正常改写。

2026-10-30（后续修复轮）：修正 `negationAssertion` 的**中文时间词窗口**——旧实现按**字节**切窗（`text[loc[0]-1:loc[1]]` 与 `text[loc[0]:loc[1]+1]`），多字节汉字下切在字符中间，得到 4 字节的非法片段，而词表里的键全是两个汉字（6 字节），因此 `slotTimeWordBefore` / `slotTimeWordAfter` **两张表从未命中过**：每个「时」都被当成条件从句标记，断言被截断，落在前半段的否定词被漏判（实测「不支持超时降级」「不允许过期时候回退」「不因 API 超时而回退」都被判成非否定句），条件从句前的量词也被一起吃掉（主张范围复核随之失效）。修复方式：窗口单位由字节改为**字符**（`semanticTimeWordBefore` / `semanticTimeWordAfter`），词表、规则优先级、默认窗口大小与匹配逻辑一律不动；「时」在不在时间词表内的判定语义与 2026-09-24 的文档记载一致。`internal/cache/semantic_applicability.go` 的场景维度改为复用同一对辅助函数，两处不再各写一套。影响范围：否定极性判定、主张范围（量词/目标词）复核、以及以它们为输入的命中前硬门与命中后适用性复核；围栏、双分数门、margin 门、隔离规则、配置默认值与评审入口的 L3 开关未改。新增 M8 单元测试（`internal/cache/semantic_negation_window_test.go`）覆盖否定词在时间词之前/之后、字符串首尾、中英混排、窗口内/窗口外边界、普通否定与既有场景。

2026-10-13：减少 lookup 内重复目标提取与消息解析；SHA-256 保护调用方修改字节后的重新解析，候选 question/evidence 改动不共享旧目标判定。新增消息所有权、裁剪/围栏一致性及候选变更回归。依赖共享测试单独提高本地规划预算，避免将调度抖动造成的检索扩展误判为共享失败；生产预算不变。

2026-10-13：独立向量池的在途合并记录扩展到既有有界热链容量；回归覆盖排队同检索共享、容量边界与跨租户隔离，缺省共享池不变。

2026-10-12：去掉L3消息content的中间RawMessage复制；增加文本/多模态/无效内容及输入缓冲重用回归与长提示词微基准。

2026-10-12：补齐已登记的`Orchestrator.SemanticEnabled()`只读实现，nil/未构造为false，构造完成的shadow/enforce均为true；不发起查询或改动计数。

2026-10-12：显式独立Qdrant密集检索池，将长模型画像与短向量检索的准入资源分开。零值完全保留原共享门及AcquireTimeout；独立池等待受现有QueryBudget/调用取消约束，模型工作者并发上限不变。缺省未配置，不隐式启用。

2026-10-12：移除 Qdrant 在途密集检索键中未用于实际HTTP请求的question/evidence文本；不同原文、相同真实检索可共享在途依赖工作。围栏、向量、候选、历史payload投影、容量、代际失效、独立取消与逐调用判定保持；同一检索完成后的下一次调用仍重新访问Qdrant。

2026-10-12：补充真实依赖的冻结轨迹逐条召回核验；加入礼貌输入及有界概括请求归一，修正将输出概括指令误当事实量词/目标的漏命中。完整主题、数量、题号和未知约束保守保留，双分数/margin/隔离门不变。

2026-10-12：后台建库复用同围栏的真实模型计算，补取消/旧 epoch 回归；修复后台写入取消前台检索导致的偶发漏命中，在原预算内重检最新候选，Reset/客户端取消不重试。

2026-10-12：区分已有有效 embedding 的轻量检索与冷模型链准入；热链记录复用既有模型 memo 容量，冷链及真实依赖工作者并发上限保持。增加过期、围栏、Reset、冷链与依赖并发回归。

2026-10-11：P99探索候选将完整检索链限制为依赖容量的一半向上取整；固定工况实测中修改后的配置未通过均值、TPOT及吞吐不退化门，因此回退该候选，保留既有完整链准入行为与交付性能。

2026-10-11：修复带数量目标的说明句与疑问句不一致；新增正例、数字/目标/否定负例回归；预测批量重排复用已有确定拒绝门，减少无效模型任务。

2026-10-11：修复高负载推测重排抢占实际检索容量；推测只使用非阻塞剩余半数容量，保留真实检索优先权；新增2/4容量、取消和释放回归。

2026-10-11：增加实际检索续段优先级，避免新embedding流量抢占已完成embedding任务的后续检索；测试核查等待优先权及取消后的容量恢复。

2026-10-11：新embedding改为非阻塞准入，消除排队的新embedding工作对实际检索续段的FIFO竞争；新增满容量不等待及不泄漏回归。

2026-10-11：约束未完成独立检索链，避免高负载生成大量无法完成后续检索的embedding；相同围栏及完整输入共享准入计数，各自决定答案；新增共享引用、取消、容量恢复、七围栏及证据/会话隔离测试。

2026-10-11：修正持续查询下画像饥饿、画像独立 Background 上下文导致退出仍执行模型/写入、可选重排busy误拒绝真实查询和单名额投机竞争。画像饥饿与退出取消的确定性回归在旧代码失败，新增容量占满/空闲进展、模型与向量写入取消、已取消向量复用、单名额串行、投机busy回退及确定拒绝零重排测试。既有索引刷新、在途合并与独立等待者取消保持。

2026-10-10：优化第一阶段集合交集：相同极性整个围栏通过现有精确计数直接复用；槽位与关键词交集遍历较小集合，避免逐请求复制/扫描完整大桶。固定槽位顺序、原候选与拒绝归因不变，缺失/空极性不走计数快捷路径，LocalBudget 仍检查。变更/多围栏/缺失极性与旧算法逐计划等价回归通过。2000条索引微基准约175.9µs/110169B → 1.6µs/920B。

2026-10-10：Qdrant 并发名额计入实际共享 embedding/检索/重排工作，等待者和已完成模型分数/向量复用不重复占名额；空闲准入免建计时器。busy 仍按收到拒绝的 lookup 计数，每请求继续独立过所有硬门。64等待者/单名额只产生一次检索、异键受限、名额释放及64拒绝独立计数测试通过。

2026-10-10：独立恢复 Qdrant 八项围栏 keyword payload 索引；后台有界创建，权限失败不阻断已发布快照。embedding/检索/重排共享工作预算耗尽保留本地超时身份，避免较晚等待者误开熔断；更短真实服务超时、HTTP 故障仍触发熔断，取消/Reset 不变。新增真实在途合并与较晚调用方错误统计回归。

2026-10-10：在 v8 基础上减少 L3 裁剪分配并复用请求内候选分词与 dense 分数；补充随机字节、Unicode 边界以及旧算法分数/排序/拒绝计数一致性检查。后台刷新失效策略保持回退版本；此前相应实验记录只供审计。

2026-10-09：目标词槽位正则先按其必需的固定提示词预筛；无提示词时不扫描巨大目标词 alternation，有提示词时保留原正则的全部捕获/顺序/重叠行为。新增随机组合、非法 UTF-8 与各提示词等价回归；不改变目标一致性门。

2026-10-09：Qdrant 后台维护为既有 entry_kind 与七项围栏等值过滤创建 keyword payload 索引，使用 IndexRefresh 的有界预算、原连接池与鉴权；已完成字段不重复创建，失败字段下次刷新重试。只发布 schema，不修改点、向量、答案、过滤器或候选数量；可选 schema 权限失败记失败但保留已发布第一阶段快照，不阻止启动或在线查询。禁用 stage1 时后台仍维护 payload 索引。

2026-10-09：共享依赖准入拒绝的 busy 统计恢复按 lookup 计数，避免把一个拒绝工作引起的多请求漏召回少计为一次；保留 v14/v15 原始诊断轮次及其计数口径说明。

2026-10-09：长历史候选评分在请求内复用词元集合，避免逐候选重复分词；共享 embedding/重排预算超时与 Qdrant 一样保持本地超时身份，真实独立服务超时不隐藏。新增等分数/NaN/历史隔离回归和20候选长历史微基准。

2026-10-09：Qdrant 查询的并发名额从等待请求移到实际依赖工作，防止共享查询重复占名额；空闲准入免建计时器，已取消请求不再构造语义候选。相同元数据刷新保留在途检索，变化/写入/重置仍失效。启动探测共用既有总预算，运行时依赖超时不变。新增完整64等待者/单槽位HTTP检索、异键容量拒绝、刷新失效和冷启动预算回归检查。

2026-10-09：新增 `SemanticEnabled`，关闭 L3 时避免构造语义输入；shadow/开启路径仍保持完整输入。

2026-10-09：Qdrant 合并检索的共享工作预算超时保留独立错误身份。较晚加入、调用预算尚未耗尽的等待者仍计失败/超时，但不会重复将共享本地预算超时记为依赖故障而触发熔断。调用方有效预算内发生的真实依赖 HTTP 超时/错误仍参与熔断。

2026-10-09：默认敏感规则预筛改为一次字节扫描，原正则及 Unicode 大小写折叠回退保留；L3 延迟采样以循环窗口替代整体移位，仍统计最近 2048 个样本并在 Reset 清空。

2026-10-09：索引后台刷新在既有新鲜度窗口的半程发起，完整元数据加载使用 IndexRefresh 的有界预算；Qdrant 元数据读取复用原连接池并遵守调用方 deadline，在线检索与无 deadline 的读取保留原超时。索引过期仍升级检索，不延长新鲜度或放宽确定未命中的条件。

2026-10-09：增加有界 Qdrant 在途检索合并，保留逐请求命中校验、原并发准入与独立取消；不缓存完成检索或答案。

2026-10-09：修复敏感规则预筛遗漏非 ASCII 大小写折叠的漏判；不改变原正则、缓存隔离或命中阈值。

2026-10-08：第一阶段首槽位空交集的拒绝原因采用同围栏/极性的精确存在数聚合，避免为独立数值问题重复扫描整个候选桶；所有索引变更同步计数，其余归因与安全门保持既有路径。

2026-10-08：Qdrant 复用现有 L3 endpoint/timeout 连接池，保留请求级集合路径、凭据、deadline 和成功响应 EOF 清理；不增加容量常量或配置字段。

2026-10-08：RRF 聚合与最终语义排序仅在原分数完全相等时按候选 ID 稳定排序，减少 map 遍历导致有序重排批次及分数 memo 键漂移；非同分排序、原候选数、截断、命中门和 margin 判定不变。

2026-10-08：为高 RPS 复用完整原查询输入的已完成 embedding 向量，容量与 TTL 使用现有 L3 参数；完成缓存和在途任务共用互斥锁与 Reset 代际，保留每请求真实检索及全部命中门，不保存答案或原提示词。

2026-10-08：L3 重排查询可精简明确分隔的中性询问导语，完整原问题仍参与检索及全部命中判定；指令、引号、代码和多行输入保留。分数 memo 与在途合并按实际发送的重排查询建键，文档、顺序与七维围栏不变。

| 日期 | 变更 |
| --- | --- |
| 2026-11-22 | Reranker 槽位队列预留最小 RPC 预算，执行前再次检查查询上下文。预算不足仍按查询超时记录。 |
| 2026-10-08 | L3 查询的相同完整输入可共享在途 embedding，结果不保留供后续查询复用；等待者取消、Reset、容量与预算沿用现有参数。查询/父请求预算耗尽仍记 failure/timeout、failure-open 回源，但不喂依赖熔断；上下文仍有预算时的真实服务超时及错误继续触发依赖熔断。增加缓存重启生命周期、当前运行模式、显式向量存储后端及未命中写入触发条件属性，阻止不同属性答案串用；增加独立有界向量元数据快照，在真实 embedding 后预测完整有序重排批次，与原始检索并行，并增加开始/采用/废弃诊断计数。后台 profile 等待第二阶段查询连续空闲一个现有 QueryBudget 窗口，尚无查询或已空闲即刻继续，关闭取消；当前任务保留，既有队列满丢弃计数不变。阈值、45ms查询预算、候选数量和其他模块不变。 |
| 2026-10-07 | L3 精确重排分数复用增加有界在途请求合并；独立等待者取消、共享预算、全部退出取消与 Reset 断开旧任务。新增显式默认开启/关闭主张复核，字段改名等不同属性不能替代默认状态答案。无新配置字段、阈值或候选数量变化；并发收益与非并发首次查询分别验证。 |
| 2026-10-07 | L3 唯一候选在第二阶段准入后并行重排，逐字核对当前检索文档后复用；增加有界、按完整有序输入隔离的重排分数 memo，取消和 Reset 阻止在途回填。补充显式存储类型主张：热、温、冷、归档存储的取值不兼容时拒绝回放，开放式存储问题不产生主张。阈值、预算、配置默认值和公共签名不变；重复输入收益与首次查询分别验证。 |
| 2026-10-02 | **L2 Redis 连接池与超时接入配置（修复铁律 6 违规；不改判定与路由口径）**。**(1) 缺陷**：`internal/cache/store_redis.go` 里 `dialTimeout = 2s` / `readTimeout = 500ms` / `TTL = 30min` / `PoolSize = 64` / `MinIdleConns = 2` 全是硬编码兜底，而 M0 的 `cache.l2` 只有 `redis_addr` / `redis_password` / `redis_db` **三个键**，这些值**没有任何配置入口**（违反 `AGENTS.md` 铁律 6：可调参数必须从 `config.Config` 读）。**(2) 改动**：`RedisStoreOptions` 新增 `PoolSize` / `MinIdleConns` 两个字段，并把原本写死在函数体里的 `DialTimeout` / `ReadTimeout` 兜底抽到 `resolveRedisOptions`；M0 新增 `cache.l2.redis_pool_size` / `redis_min_idle_conns` / `redis_dial_timeout_ms` / `redis_read_timeout_ms` 四键；M12 在 `cmd/gateway/main.go` 的装配点透传（`redis_*_timeout_ms` 按毫秒转 `time.Duration`）。**(3) 关键不可回退项（已守住）**：`<= 0` 一律按「未配置」走原兜底，因此**不写新键的旧配置行为与改动前逐位一致**（默认仍是 64 / 2 / 2s / 500ms；TTL 仍 30min，既有 `ttl_seconds` 未动）；负值由 M0 在加载阶段拒绝。**(4) 对外接口**：`Store` 接口签名未动（`Get` / `Set` / `Delete` 不加 ctx——那是 T3 的独立任务）；`DefaultRedisKeyPrefix` 与 TTL 语义未动；`redis_addr` / `redis_password` / `redis_db` 语义未动。新增字段见上文「对外接口 · 内置实现」的连接参数表（含写超时与读超时同值、不可单独配置的说明）。**(5) 验证**：`go build ./...` 退出 0；`go vet ./internal/config/ ./internal/cache/ ./cmd/gateway/` 退出 0；`go test -count=1 ./internal/config/ ./internal/cache/` 两个包均 `ok`、退出码 0——复核当次用时为 `ok maas-smart-gateway/internal/config 1.607s` 与 `ok maas-smart-gateway/internal/cache 26.445s`（单测耗时随机器负载波动，仅作复核凭据，不作性能指标）。新增两条回归测试：`internal/cache/store_redis_options_test.go`（3 条，**离线不连 Redis**——`NewRedisStore` 启动要 `PING`，无 Redis 的机器上根本测不到兜底口径，故把换算抽成无副作用的 `resolveRedisOptions` 再断言）与 `internal/config/l2_redis_tuning_test.go`（1 条，覆盖「不写新键 == 0」「写了新键 == 配置值」「负值加载失败」）。**(6) 未量化项**：新键的**取值是否合适**（64 连接 / 500ms 读超时在目标部署的并发量下是否够用）未做压测，本轮只解决「有配置入口」与「旧配置行为不变」。 |
| 2026-10-02 | **L3 分数归一化的非有限数漏洞修复（判定层加固；不改阈值 / 权重 / 预算 / 默认值）**。**(1) 缺陷**：`clamp01`（`semantic.go:3029`）是分数归一化的唯一出口（`cosine` 的返回值与无向量时对 `DenseScore` 的兜底都经过它），但改动前它只有 `v < 0` 与 `v > 1` 两条判断——NaN 对两者都是 false，于是**被原样返回**，「分数已归一到 [0,1]」的声明在 NaN 上并不成立。**触发路径**：embedding 服务返回 NaN，或向量库里已存进 NaN / Inf（`Inf × 0` 同样得 NaN）。**(2) 修复**：`clamp01` 入口拦非有限数，`math.IsNaN(v) \|\| math.IsInf(v, 0)` 一律返回 0。选 0 而非夹取，是与 `rerankProbability`（`semantic.go:1605-1606`）的 NaN 处理保持一致——非有限数表示「没有证据」，**绝不能让 `+Inf` 看起来像完美匹配**，故 `+Inf` 归 0 而不是归 1。**(3) 原因函数对齐闸门**：`semanticDecisionReason`（`semantic.go:212`）与 `semanticRejectReason`（`semantic.go:1193`）原先用 `<`，与接受闸门（`semantic.go:991`，用 `>=`，NaN 天然 fail-closed）**不互补**：NaN 时两侧皆假，整数版把「分数没算成数」误报成 `low_margin`（按上表定义该值意为「间隔不足」，会把排查引向并不存在的知识库重复），字符串版更一路落到 `"accepted"`——**诊断记录说「接受」而实际决策是不命中**。现改为取反形式 `!(x >= T)`，两函数的判分边界与闸门严格互补。**(4) 对外接口无变化**：无签名 / 字段 / 错误码 / 副作用改动，上述三个函数均不导出。**语义上唯一可观测的差异**：非有限分数此前可能被记成 `low_margin` / `accepted`，现在一律记成 `low_score`——这是向本表 `low_score` 的定义收敛，不是口径变更。**(5) 验证**：`go vet ./internal/cache/` 退出 0；`go build ./...` 退出 0；`go test -count=1 ./internal/cache/...` 得 `ok maas-smart-gateway/internal/cache 26.486s`；新增 `internal/cache/semantic_numeric_guard_test.go`（7 条，含 64 组穷举断言「原因函数判低分 ⟺ 闸门拒绝」——用改动前的 `<` 实现跑会在 NaN 坐标上失败）。**(6) 未量化项**：真实 embedding 服务是否会产生非有限分数未做线上测量，本改动只保证「产生了也不会污染判定」。 |
| 2026-09-30 | 新增有界 SSE `JoinLive` 协议；保留 `Join` / complete-replay 基线，明确 producer context、ordered prefix/tail、subscriber cancellation、active-flight/queue limits 与 commit/Join per-key serialization。 |
| 2026-09-27 | **L3 改为两阶段（S0 精确层前置 → S1 纯本地候选规划 → S2 准入 → S3 原有四道门 → S4 分阶段延迟与答案漂移自证），并修正合并命中的统计口径。判定口径未变，仅改判定时机与代价。** ① **两阶段**：`lookup` 拆成「本地 `plan`」与「第二阶段」两段。第一阶段做围栏分桶 → 槽位取交集 → 关键词并集（CJK 用二元字符组）→ **既有的** `semanticSlotMismatch` 硬门，结论三态：`definite_miss`（确定无兼容候选，零网络回源，原因 `stage1_no_fence_entries` / `stage1_no_key_overlap`）/ `candidates`（有候选，把候选 id 集交给第二阶段）/ `escalate`（索引冷、索引过期、候选过宽、本地超预算四种情况退回单阶段行为）。**`escalate` 的存在是这套设计能保住召回的原因**：本地判不了的时候必须退回，而不是猜一个「不命中」。② **第一阶段零网络**：新增的 `semantic_stage1.go` 里不出现任何网络调用，单测用可数的依赖服务断言 embed / rerank / 向量库调用次数为 0。本地索引只保存键、关键词、槽位与 metadata，**不保存向量与答案**；跨副本条目由启动期与每 `index_refresh_ms` 一次 Qdrant `scroll`（`with_vector:false`）载入补齐，**载入失败不标就绪**。③ **第二阶段准入**：依赖熔断（连续 `breaker.failure_threshold` 次失败打开 `breaker.open_ms`，三态闭/开/半开）+ 剩余 deadline 门（`min_stage2_budget_ms`）+ 有界并发（`max_concurrent_queries`，`acquire_timeout_ms` 内拿不到槽位即回源，**绝不排队**）。三条拒绝路径各自进 `SemanticSkips`，**不计入 `lookups`**。④ **候选收窄**：第二阶段检索在既有 8 条 `must` 之后追加 `has_id` 收窄（向量库不支持时退回全量检索 + 本地后置收窄，等价于改造前，指标不会变差）；两条路径分别计 `stage2_narrowed` / `stage2_unnarrowed`。⑤ **S0 精确层前置**：`LookupSemantic(ctx, in, exact ...LookupResult)` 用**可变参数**接精确层结果，省略时 M8 由 `SemanticInput` 精确重建同一个键并复检 L1/L2 与版本围栏（`Promoted: true`，计 `exact_backfill`）。因此「L1/L2 先查」不依赖调用方配合，**M11 与既有 15 处测试调用点一行未改**。⑥ **口径修正（会影响历史数字）**：SingleFlight 等待者分支原先同时加 `hits` 与 `layerHits[1]`（L2），把「合并命中」记成了「L2 命中」。现改为记入新增的第三个槽 `layer_hits.MERGED`。`hits` 不变（合并对客户端确实是一次命中），因此 `hit_rate` 不变；但**合并量大的工作负载下 `layer_hits.L2` 会下降**——那是修正，不是回归。⑦ **统计**：`Stats` 新增 `outcomes`（七个互斥结局 + `l3_not_executed`）；`SemanticStats` 新增 `skips` / `stage` / `stage1_index` / `breaker_state` / `false_positives` / `false_positive_samples`（**只含哈希与分数**，铁律 8）/ `false_negative_sources`；`stage` 的四个 P95 **各配一个样本数**（`stage1_samples` 等）——样本为 0 时 P95 = 0 是「没测」而不是「很快」，单测双向守着。⑧ **答案漂移自证**：同一围栏、同一问题上「先回放 D1、随后回源得 D2 ≠ D1」即记一次 `false_positives` 并落一条只含哈希的样本。**局限已写进代码与文档：它发现不了「一直稳定地返回同一个错误答案」**，那只能由离线验收集承担。⑨ **failure-open 语义分级不变**：单次失败回源（L1）、连续失败熔断（L2）、到期放一条探测（L3）。**failure-open 只允许「少命一次」，永远不允许「返回一个不确定的答案」**——这条与既有契约一致，本轮未改。⑩ **新增 M0 配置键 13 个**（`cache.l3.stage1.*` × 7、`cache.l3` 准入 × 4、`cache.l3.breaker.*` × 2）并把 3 个既有键改值，见 `config.md` 的同日记录。⑪ **本模块未注册任何 Prometheus 指标名或标签值**（M2 边界不变）；分阶段延迟若要做成指标，由 M11 按 `FROZEN-INTERFACES.md` §7 的 `routecache_l3_query_latency_ms` 统一登记。⑫ **升级后需重建第一阶段索引**（本地索引为空时会持续 `escalate` 到第二阶段，行为保守、不会产生错答；warm-up 会自动补齐）。⑬ **判定口径回归证据**：同一份 576 行语料在改造前后逐项相同——`recall_blocked_n 38→38`、`negative_unenforceable_n 16→16`、`slot_identical_n 28→28`、`target_blocked_n 2→2`，`rule_impact` 完全相同。 |
| 2026-09-27 | **登记四项「待上级裁决」的判定口径冲突（本轮一律按现状实现，未改任何口径）**：① `cache_layer` 是否改为**对称**口径——需求字面要求「任一不一致直接判不命中」，而实测（本轮 576 行语料）对称化 `newly_blocked_expected_hits=2` / `newly_blocked_hard_negatives=0`，即**只损失召回、拦不下任何一条硬负样本**，且 `cache.md` 记录了方向性口径修掉的一个真实错答（条目写 L2、查询省略层级必须放行）。本轮保持方向性。② `entity` / `magnitude` / `rate` 的「一侧缺失」是否也算冲突——实测对称化分别为 `+2 阻断命中 / 0 硬负样本`、`+1 / 0`、`0 / 0`，本轮保持「仅两侧都出现且不一致才冲突」。③ 「输出约束」是否要新增**类型化槽位**（如 `output_format`）——现状只有 `ConstraintScope` 哈希围栏覆盖生成参数，无法区分「同一参数、不同输出形态」；新增槽位属判定口径变更并需要重建索引，本轮**不加**，建议先量化「同一参数、不同输出形态」的泄漏（`L3-EVAL.md` §5 对抗子集），若 ≥1 条错答再立项。④ 「不许降级成低置信命中」——现状**已经满足**：`score.slots` 是保留位、槽位只做硬门，不存在低置信命中。另需裁决：**L3 依赖（embedding / 向量库 / 重排）的熔断是否应由 M4 提供**（本轮实现的是 M8 自己的最小三态门；若判定应归 M4，须按铁律 4 在 `registry.md` 登记需求）。 |
| 2026-09-27 | **上级裁决登记（四裁 + 一条精度修正）**。① **对称口径：维持现状不改。** 裁决采纳本模块的实测量化作为不改的依据——**对称化只损失召回**（`cache_layer` +2、`entity` +2、`magnitude` +1、`rate` 0 条阻断命中），**拦下的硬负样本为 0 条**。上面第 ①②条待决项据此**关闭**。② **L3 熔断归属：本轮保留 M8 的最小三态门**，裁决理由：M4 管的是**注册后端实例**，L3 的三个依赖（embedding / 向量库 / 重排）不是后端实例，硬塞进 M4 会改变 M4 的语义边界。本条**登记为已知偏差**，并按铁律 4 在 `docs/interfaces/registry.md` 的「变更记录」登记一条**给未来轮次的需求**（「L3 依赖的就绪/熔断是否收口 M4」）；**本轮不动 M4 的实现**。③ **`BreakerState` 保持 0/1 整数，不做三态枚举**：若 M11 要把 `SemanticStats.BreakerState` 暴露成指标，用 **Gauge + 整数**，**不加枚举标签**——避免为一个内部状态新增标签基数。要改枚举须留给后续轮次并先派单。④ **`semantic HIT 的 TTFT` 不新增 M11 字段**：判定路径走 CSV，`tools/loadgen` 的 CSV 已有 `cache_layer` 列，按它分段即可；新增字段属「为了好看而扩接口」，若后续确需指标再走 `FROZEN-INTERFACES.md` §7。⑤ **精度修正（对上级口径）**：命中路径 `internal/api/server.go:553-556` 走 `recordCacheHit` 后**提前 return**，不进入 `recordStreamMetrics`（`server.go:1714`），因此命中行访问日志里的 `tpot_ms` 是**「字段不存在」而不是字面 0**；分析侧必须排除的含义不变（命中行不得进 TPOT 分位），但「字面 0.000」的说法应更正为「字段缺失」。⑥ **新增登记一条契约偏差**：`Tuning.MinStage2Budget` 的零值归一化例外——`normalizeSemanticTuning` 对它用 `< 0` 而 `admitStage2` 判 `> 0`，于是「0 = 未配置」在该键上生效为**「这道门被关闭」**，与 `DefaultSemanticTuning()` 声称的 20ms 不一致（实测见「对外接口 · 构造」的例外表）。**本轮不擅自改行为**（改为 `<= 0` 会让门默认从关变开，是可测量的策略变更），已同步修正 `config.md` 与本文档措辞，并在 `REPORT.md` 上报待裁决。 |
| 2026-09-25 | **中文数词与名词性目标词的槽位硬门泄漏修复（判定层语义变更，升级需重建索引）**。**(1) 缺陷（已复现）**：`slotAtomRE` 的 12 个分支全部基于 `\d`，中文扫描只覆盖 `第[一二三四]级` / `千万\|百万\|亿\|万`（**不含前面的数字**）/ `一次\|少量\|全部`，因此「三个 / 五次 / 两秒 / 七天 / 五百一十二」**没有任何提取路径**。运行时铁证（直读 Qdrant 的 `slots`）：锚点句「网关连续失败三个周期后熔断」落库的槽位只有 `{"negation":"false"}`，对照「限流窗口是 60 秒」是 `{"duration":"60s"}`、「密钥长度是 32 字节」是 `{"quantity":"32","unit":"字节"}`。探针集 308 行（154 pair，`tools/l3/probe-20260925/probe-set.jsonl`）实测有效误命中：轴 A 中文数词 **32/33 = 97.0%**（其中 32 条命中**本 pair 锚点**）、轴 B 名词性目标词 **20/21 = 95.2%**；阳控 P1（只差阿拉伯数字）`0/10`、阳控 P2（否定）`0/5` 全部通过 ⇒ **测量方法有效，是真缺陷不是误报**。**(2) 第 1 层 `extractSlots`**：新增中文数词扫描（`[零一二两三四五六七八九十百千万亿]+`）并归一，**复用既有槽位类型**（`quantity` / `unit` / `duration` / `magnitude`）——因为 `quantity`/`unit` 已是 `oneSided` 口径，只改提取层就能把轴 A 的泄漏挡在既有硬门内。归一口径与阿拉伯写法逐字一致：`三个` = `3 个`、`三分钟` = `180 秒`、`七天` = `604800s`、`五百一十二` = `512`、`一百零三` = `103`。`slotCNDurationRE` 让「数词 + 时间单位」走 `canonicalDuration` 且**不再产出 quantity**（否则「三分钟」会被拆成 `quantity=3`，与「180 秒」判成冲突）。`magnitude` 修掉「只匹配量级字」：`parseCNNumber` 给出组合值（`一万`→`10000`、`三万`→`30000`），并屏蔽被组合消费掉的量级字匹配；阿拉伯写法 `1 万` 也归到 `10000`。**不表数量的数词一个槽位都不产出**：序数（`第` + 数词：`第一级` / `第二版`）、`二进制`、单字 `一`（`一个` / `一次` / `一样` / `一个月`）、以及作单位成分的单字量级词（`万兆网卡` 的 `万`、`千字节` 的 `千`）。`quantifier` 补 `小批`→`some` / `大批`→`many`：「先预热一小批请求」对「先预热一大批请求」是中文数词轴上唯一不含数字的泄漏。**(3) 第 2 层命中后复核**：新增 `slotTarget`（名词性目标词，词表覆盖要点 / 风险 / 步骤 / 前提 / 优势 / 限制 / 原因 / 后果 / 输入 / 输出 / 层级 / 失效等），**只接入 `semanticTargetConsistencyRules`，刻意不进 `semanticSlotRules`**——普通名词在同义改写里经常只出现在一侧，进命中前硬门会打死召回。触发形态刻意很窄：修饰词直接前置（`主要` / `核心` / `关键` / `重要` / `常见` / `典型` + 目标词）或目标词后紧跟疑问列举尾（`…是什么` / `…有哪些` / `…是多少`），主题词单独出现**不**产出。**(4) 实测（同一探针集、同一依赖 build b11050、每轮先清空 Qdrant、只换网关二进制）**：轴 A 名义误命中 `40/42 → 3/42`、有效 `32/33 = 97.0% → 2/40 = 5.0%`、**命中本 pair 锚点 `32/33 → 0/40`**；轴 B 名义 `30/40 → 0/40`、有效 `20/21 = 95.2% → 0/38 = 0%`、命中本 pair 锚点 `19/21 → 0/38`；轴 C 名义 `8/10 → 4/10`、命中本 pair 锚点 `0/3 → 0/10`；阳控 P1 `0/10 → 0/10`、阳控 P2 有效 `0/5 → 0/5`（不变）。剩余误命中经逐条归因**不是槽位层缺陷**：轴 A 的 3 条是同数量、不同主题的**跨 pair** 命中（「连续失败五次」命中「连续失败五个周期」——槽位取值完全相同，硬门放行是正确的）；轴 C 的 4 条是**语义等价命中**（「主要风险是什么」命中「主要风险有哪些」，两者是同一意图，只是探针集把它们分在不同 pair，而后者是**改后被拦下才落库**的）。**(5) 召回代价（如实）**：仓库验收集 `echo32-acceptance` 留出集 252 条 —— **Recall `83/96 = 86.5% → 83/96 = 86.5%`（13 条 FN 逐条完全相同，实测零代价）**、FPR `0% → 0%`、Precision `100% → 100%`、hard-negative 误命中 `0/96 → 0/96`、内容层错答 `0 → 0`、L3 查询 P95 `50.4 → 46.6 ms`（改前那轮唯一 FAIL 项是 P95 的宿主争用，本轮六项全过）。探针集真改写（42 条）的 gate.py Recall 口径 `81.0% → 78.6%`（−1 条），但**严格召回（命中自己的锚点）`28/42 = 66.7% → 29/42 = 69.0%`（+1 条）**：−2 是 P18 与 P28 由命中变 MISS、+1 是 P37 由 MISS 变命中，而 P28 的锚点**从未落库**（本来就不存在本 pair 召回），严格口径下另有 +5/−4 的跨 pair 偶然命中互换。P18 变 MISS 的直接原因已被 dry-run 排除（该 pair 的硬门与 target 复核两层都放行），指向库内条目由 140 增至 242 之后的候选竞争（绝对门或间隔门），**具体哪一门未进一步归因，如实登记为未完全归因项**。**(6) 槽位层 dry-run**（`internal/cache/semantic_corpus_audit_test.go`，本次新增「命中后复核拦下的期望命中」与「两层都放过的变异负样本」两段点名清单，即上移到命中前硬门的召回代价）：echo32 硬门召回阻断 `39 → 38`（**新增 0 条**）、不可执行硬负样本 `16 → 16`、跨意图槽位签名相同组 `29 → 28`；probe 集上 `target` 把轴 B 的 40 条变异全部拦下（`40/40`），且**期望命中的真改写被 target 拦下 0 条**。**(7) 升级提示（必须执行）**：本轮改变了槽位格式（中文数词会产出新的 `quantity` / `duration` / `magnitude` 取值，并新增 `target`），升级后**必须清空或重建 L3 索引**（`Orchestrator.Reset`，或等待 TTL 自然过期）。旧点缺少这些槽位，会被 `oneSided` 口径判成冲突——表现为「索引里有数据但真改写全部回源」，不报错，容易误判成模型问题。**(8) 对外接口本身未变**：没有函数签名、结构体字段、错误码或副作用变化，`SemanticLookupResult` 与落库的 `Slots` 形态不变（只是取值集合扩大）。 |
| 2026-09-24 | **L3 延迟收口：`cache.l3.rerank_candidates` 由 3 收紧到 2，三轮门禁全 PASS**（本模块 M8；**未改动 `internal/cache/` 的任何判定逻辑**，只改 M0 配置值与其注释）。**问题**：同一宿主机上连续三轮门禁（`tools/l3/run_gate_enforce.ps1`，test 留出集 252 条）**全部**因 L3 查询 P95 超门槛 FAIL（57.2 / 66.0 / 58.0 ms），而 FPR 0%、Precision 100%、hard-negative 0/96、内容层错答 0、Recall 86.46% **五项同时全过**——失败只来自延迟。**根因（探针实测，不经网关，只打 18082）**：本地 CPU 上重排这一步就吃掉整个预算——1 doc p50 17.9–27.7 ms、2 doc p50 34.2 ms、3 doc p50 49.2–49.4 ms / p95 63.8 ms；而 L3 命中的 p50 只有 26–27 ms，说明**多数命中只送 1 个 doc，P95 完全由「送 3 个 doc」的那一档决定**，该档天然逼近 50 ms，宿主任何抖动都会越界。**改动**：`rerank_candidates: 3 → 2`。**改前改后对照**（同宿主机、同一冻结配置，唯一差异是该字段；每轮各自先清空 Qdrant 再重启网关与 Mock 后端）：`=3` → P95 57.2 / 66.0 / 58.0 ms、三轮全 FAIL；`=2` → P95 **44.80 / 40.00 / 40.00 ms**、**六项全过、三轮全 PASS**。**召回代价实测为 0**：两组各 13 条 FN **逐条完全相同**，TP 恒为 83/96、Recall 恒为 86.46%（不是「约 −1 个百分点」）。原始 JSON：`tools/l3/evidence/snapshot-20260924-205255/` 下的 `gate-round{1,2,3}.json`（=3）与 `r2cand-round{1,2,3}.json`（=2）。**同时更正**：`=3` 时第 2 轮 Recall 掉到 60.42% 是宿主争用导致**异步 profile 落库不足**（Qdrant chunk 数 169 → 71，而第 1、3 轮均为 169 且两轮 FN 集合逐条相同），**不是判定逻辑退化**；改为 `=2` 后三轮落库稳定在 168。**⚠️ 稳定性结论（如实，勿据单轮数字下判断）**：用**同一份冻结配置**（SHA256 `215BFE9B…`，跑前跑后逐字节一致）追加第 4 轮时 P95 = **70.00 ms** → FAIL（其余五项仍全过）。即约 30 分钟内连续 4 轮的 P95 是 **44.80 / 40.00 / 40.00 / 70.00 ms**，p50 由 26.0 漂到 29.0 ms、超 50 ms 样本占比由 0% 跳到 11%。根因是重排/嵌入服务排队与宿主争用，**不在候选数**（`=2` 的重排开销上限仅约 34 ms，而第 4 轮慢行达 69–82 ms）。因此**本地 CPU 上 P95 ≤ 50 ms 无法稳定保证**，已停止调参、不再压低候选数（那只会牺牲召回而换不来尾部稳定）；真机或独占 CPU 上应重测。原始 JSON 见 `tools/l3/evidence/snapshot-20260924-205255/` 的 `frozen-verify.json`。**接口无变化**：没有函数签名 / 结构体字段 / 错误码 / 副作用 / 语义改动，故「对外接口」章节无需修改。 |
| 2026-09-24 | **L3 验收口径收口：六项门禁连续两次 PASS，并更正两条过时结论**（本模块 M8；**本次未改动 `internal/cache/` 的任何判定逻辑**，改动只在 `config/config.dev.yaml` 的注释与本文档）。**(1) 最终门禁实测**（`tools/l3/gate.py`，`--split test` 留出集 252 条，每轮先清空 Qdrant 再重启网关与 Mock 后端，配置全程冻结）：Recall **86.46%**（83/96）、FPR **0%**（0/108）、Precision **100%**、hard-negative 误命中 **0/96**、内容层错答 **0**、L3 查询 P95（取自响应头 `X-Semantic-Query-Ms`）**44.80 / 49.40 ms**。证据：`tools/l3/gate-test-after-corpusfix-r3-run1.json`、`gate-test-after-corpusfix-r3-run2.json`。对照语料修正前（`gate-test-before-corpusfix-r3.json`）：FPR 0.93%、Precision 98.81%、hard-negative 1/96、内容层错答 1、P95 49.25 ms——那一条假阳性与错答来自 2026-09-24「判定为数据集侧问题」那条登记的语料矛盾，**已由 M14 修正语料消掉，M8 未改任何判定逻辑**。**(2) 更正上一条（「残余 hard negative 收口 + 延迟归因」）的结论**：该条写「因此**没有改这个默认值**——降它换不来门禁通过，却要付出 1 个召回点的代价」。最终 `cache.l3.rerank_candidates` **已由 5 改为 3**（M0 配置项，本轮只改其注释、未再改值）。实测观测值与当时预期相反：`rerank=5` 时 Recall **85.42%**、P95 **65.7 ms**（`gate-test-run5-r5.json`）；`rerank=3` 时 Recall **86.46%**、P95 **44.80 / 49.40 ms**。⚠️ 两次之间同时改了判定逻辑与语料，**不能**把差值单独归因给 `rerank_candidates`；此处只如实记录观测值，「召回 −1 个百分点」的代价**实测未复现**，已按实测改写 `config/config.dev.yaml` 的注释。**(3) 更正上上条（「命中后的目标一致性校验 + 延迟归因（第二轮）」）的结论**：该条写 `X-Semantic-Query-Ms` 的 P95 三轮为 `45.9 / 52.2 / 53.5 ms`「仍受重排文档数与宿主 CPU 争用支配」。降到 3 后该项进入预算内（44.80 / 49.40 ms），但**余量只有 0.6 ms**——宿主 CPU 争用仍是支配因素，`rerank_candidates` 只是把基准压下来，**不构成「P95 已稳定」的结论**；真机（阿里 PPU）上应先重测重排服务吞吐再定值。**(4) 语料侧闭环登记**：M14 已按第 545 条的建议②（unit 变异轴由「等价单位换写」改为**量级变异** `30 秒 → 300 秒`，`mutation` 登记为新档位 `magnitude`）完成语料修正，并按建议③加上了跨 pair 槽位签名碰撞自检（后继演进为「主题同一 ∧ 答案不同」的两级判据，见 `tooling.md`）。M8 侧**无需任何改动**，第 545 条的判断（「是标注缺陷，不是判定缺陷」）被实测证实。**(5) 未变更的接口**：本次没有任何函数签名、结构体字段、错误码、副作用或语义变化，`internal/cache/` 未被改动，故「对外接口」章节无需修改。 |
| 2026-09-24 | **命中后的目标一致性校验 + 延迟归因（第二轮）**。(1) **新增命中后校验**：Top-1 通过绝对门后，再按**对称**口径复核它的**主张范围**（`quantifier`，取**断言部分**的量词，条件从句里的量词不算），任一侧写了量词而另一侧没写、或两侧不同，一律回源并记 `target_mismatch`。命中前的候选筛选保持原方向性口径不变。修掉的是门禁唯一一条真实内容层错答 `tst-neg-halfopen-limited-traffic-p2`（详见「命中后的目标一致性校验」）。(2) **拒绝原因拆成 10 类**：`slot_conflict` 只表示两侧取值不同，新增 `missing_slot`（一侧缺失）、`negation_conflict`（极性相反）、`target_mismatch`（目标一致性）。三者分开才能看出召回是被「口径」吃掉的还是被「真差异」拦下的；同时出现时按移除候选数最多的一项记一次。**仍未注册任何 Prometheus 指标**（属 M2）。(3) **修掉 `slotNegationCNSkip` 的 `是否` 死表项**：该表原来只按「否定字+后一字」查，而「是否」以「是」开头、扫描命中的是「否」，规则永远命不中；现在两个方向都查。受影响的是 `tst-api-healthz-p2`——一条被误判成否定的真改写。(4) **依赖连接复用**：Embedding / 重排各自复用按 `endpoint + timeout` 缓存的 `http.Client`；实测 embedding 单次往返从 `p50 14.6ms` 降到 `p50 3.6ms`（本机 loopback，`p95 20.4 → 3.8ms`）。(5) **候选排序不再重算余弦**：`hybridCandidates` 原先在比较器里反复计算 512 维点积（每次查询 O(n log n) 次），现改为每项算一次。(6) **异步 profile 不再重复 embedding 同一句话**。(7) **新增语料自检**：`internal/cache/semantic_corpus_audit_test.go`（`MAAS_GATEWAY_L3_DATASET` 存在时才跑）把语料与槽位口径的 39 条召回阻断、16 条不可执行硬负样本、29 组「跨意图槽位签名相同」条目，以及「收紧某一条口径会新增多少召回损失」的矩阵打印出来。实测：`quantifier` 之外每收紧一条方向性口径（`cache_layer` / `entity` / `magnitude` / `rate`）都只新增召回阻断、拦不下任何一条硬负样本，因此本轮**只**加了 `quantifier` 一项对称校验。(8) 门禁实测（`--split test`，252 条）：内容层错答 `2 → 1`、Recall `87.5% → 86.5%`、Precision `98.82% → 98.81%`、hard-negative 误命中 `1/96` 不变；`X-Semantic-Query-Ms` 的 P95 三轮分别 `45.9 / 52.2 / 53.5 ms`（门槛 50ms），仍受重排文档数与宿主 CPU 争用支配。**残余的四项失败（FPR / Precision / hard-negative / 内容层）全部来自同一行语料矛盾**，见 2026-09-24 的下一条记录，按铁律不在 M8 内用代码消掉。 |
| 2026-09-24 | **残余 hard negative 收口 + 延迟归因**。(1) **否定改为「只看被主张的部分」**：`negationAssertion` 先截掉条件从句（`…时` / `…的话` / `…的情况下`，并排除 `小时` / `超时` / `时间` 这类词里的「时」），只在断言部分判定极性；`是不是…` / `会不会…` 这类 A-不-A 疑问句式不算否定。没有这一步，「所有实例都不可用**时**允许降级」与「所有实例都不可用**时不允许**降级」会得到同一个布尔值。(2) **`polarity` 升级为带程度的 `quantifier`**（`only` / `some` / `first` / `once` / `all` / `any` / `complete` / `always` / `never` 的**集合**，方向性比较）：二值极性把「只允许降级**一次**」(`once\|only`)、「只放行**少量**探测流量」(`some\|only`)、「放行**全部**流量」(`all`)、「**完整**缓存下来」(`complete`) 压成了同一个值，实测各放行 1 条误命中。(3) 效果：`--split test`（252 条）hard-negative 误命中 `4/96 → 1/96`，Recall `85.4% → 87.5%`，Precision `95.35% → 98.82%`；`tools/l3/safety.py` 安全组保持 0/6 误命中。**唯一残余**是数据集侧的语义等价冲突，见下一条。(4) **延迟归因**：门禁的 `L3 查询 P95` 量的是**客户端墙钟**（每次请求新建 TCP 连接 + 脚本开销，实测多出 `14–21ms`）。把 `cache.l3.rerank_candidates` 从 5 降到 3 → 2 时，网关侧 `X-Semantic-Query-Ms`（为此专门提供的响应头，见 M11 契约）的 P95 从 `53ms → 42ms`，而门禁墙钟 P95 仍是 `64–74ms` 且随机器负载波动 `±10ms`；因此**没有改这个默认值**——降它换不来门禁通过，却要付出 1 个召回点的代价。 |
| 2026-09-24 | **判定为数据集侧问题、不用代码修的 1 条误命中**。`tst-cl-l2-ttl-n-l1`（「L1 缓存 TTL 是 **1800 秒**，对吗？」）命中了 `tst-unit-l1-ttl-n-unit-minute`（「L1 的 TTL 是 **30 分钟**，对吗？」）——**两条句子语义完全等价**（同层级、同 1800 秒），归一化后槽位逐字相同。后者本身是相对自己种子（「L1 的 TTL 是 30 秒」）的硬负样本，即一条「未命中因而被写进索引」的条目。这是语料内部矛盾（同一个事实的两种单位写法被当成两个不同的负样本），不是判定缺陷，**按铁律不在 M8 内用代码消掉**。给 `tools/semantic-dataset/` 的建议：① 跨 category 的负样本取值必须全局唯一——不允许两个 intent 共享同一个 `(槽位, 归一化值)`；② 或把 unit 变异轴改成量级变异（`30 秒 → 3000 秒`）而不是等价单位换写（`30 秒 → 30 分钟`）；③ 或者加一条语料自检，把「归一化后槽位完全相同」的跨 category 句子对直接判为无效样本。 |
| 2026-09-24 | **部署提示（升级时必须执行）**：本轮改动了槽位格式（类型化 + 归一化）并新增 `prompt_scope` 围栏，升级后必须清空或重建 L3 索引（`Orchestrator.Reset`，或等待 TTL 自然过期）。旧点缺少 `prompt_scope` 字段，会被 Qdrant 过滤器整体排除——表现为「索引里有数据但 L3 永远不命中」，不报错，容易误判成模型问题。 |
| 2026-09-24 | **槽位类型补齐（承接上一条判定逻辑重构）**。按 576 条验收集（12 类 hard negative × 48 条）实测，硬门原先只有 11 种类型，`model` / `tier` / `product` / `api` 四类差异**完全落在硬门视野之外**（占 hard negative 的 33.3%）。本轮新增 `endpoint`（接口路径 / 响应头）、`model`（型号与规格标识符）、`product`（命名空间前缀与组件专名，**保留大小写**）、`tier`（P0–P3 / 日志级别 / 审批等级）、`magnitude`（百万 / 千 / 十亿）、`rate`（每秒 / 每分钟）、`polarity`（只/少量 vs 全部/任何，后续升级为带程度的 `quantifier`）、`layer_order`（先 L1 再 L2）；`identifier` 更名为 `model` 并放宽到「含数字+字母 / 词中出现大写 / 含分隔符」。`entity` 词表改为知识库实体（向量库 / 地域 / 厂商 / 联系人），不再收录 `gateway` / `ttl` / `breaker` 这类**主题词**——它们在真改写里经常只出现在一侧，会造成假冲突。同时把冲突口径拆成三种：关键取值（任一侧缺失即冲突）、方向性关键取值（仅查询侧出现而条目侧缺失即冲突）、语境修饰（仅两侧都出现且不一致才冲突）。本轮实测（`--split test`，252 条）：hard-negative 误命中 `38.5% → 4.2%`，真改写 Recall `68.8% → 85.4%`，Precision `64.1% → 95.4%`；`tools/l3/safety.py` 的成对安全组从**误命中 4/6 降到 1/6**（随后进一步降到 0/6，见更新的条目）。 |
| 2026-09-24 | **L3 判定逻辑重构（判定层语义变更，调用方需知）**。(1) 消息被拆成四部分并互不混用：`Question`（最后一条 user）、`Prompt`（system/developer，**新增 `prompt_scope` 围栏**，不再参与加分）、`Evidence`（`tool`/`function` 内容，即独立检索知识）、`Session`（最后一条 user **之前**的轮次，不含当前问题）；无独立证据或无前序对话时对应权重归零并对其余权重重归一化。(2) **`score.slots` 成为保留位**：关键槽位只做硬门，不再贡献软分（旧实现无条件 `slots := 1.0`）。(3) 关键槽位改为**类型化结构**，归一化后比较：同类型值不同、单位不同、否定极性不同、实体/产品/缓存层级不同、或一侧有关键槽位另一侧没有 → 直接回源，**该硬门优先于 embedding 与重排**。(4) **Reranker 分按 logit 处理**：本机实测 `/rerank` 返回原始 logit（`+10.00 … -10.19`），`clamp01` 会把正负全部压成 `1.0`/`0.0`；现改为连续严格单调的 sigmoid，原始 logit 原样保留、不做截断，局部未给分的候选按 `rerank = 0` 处理。(5) 命中需同时满足：语义概率 ≥ `score.threshold`、重排概率 ≥ `score.threshold`、Top-1 与最高分**不同答案**候选的间隔 ≥ `score.margin`（同一 Context Profile 的重叠分片不算竞争候选）。(6) `SemanticStats` 新增 `shadow_would_hit` 与 `rejections`（`no_candidates` / `fence_conflict` / `slot_conflict` / `low_score` / `low_margin` / `timeout` / `dependency_error`），仅用于诊断；**指标名与标签仍属 M2，本模块不注册新指标**。 |
| 2026-09-24 | **待 M0 决定的后续项（本轮未改 M0/M12，仅在此登记）**：① `cache.l3.score.slots` 已不参与软分，建议在 M0 契约里改为保留位或移除；② 语义绝对门与重排绝对门目前**共用** `score.threshold`，若要像「重排必须比语义更严」那样分别设阈，需要 M0 新增 `cache.l3.score.reranker_threshold` 并由 M12 映射；③ `entity` 词表现在是按知识库生成的编译期表，若要让部署方随知识库定制，需要 M0 新增一个词表配置项。 |
| 2026-09-24 | L3 Reranker 客户端同时发送等值的 `documents` 与 `texts` 字符串数组，并兼容 Cohere 对象响应与 Hugging Face TEI 的数组响应，以支持本地 TEI 与既有兼容服务互换。 |
| 2026-09-23 | 实现 ECHO-32 L3：精确未命中后的 dense/稀疏 RRF、重排、证据分数与关键槽位拒绝；五重版本/隔离围栏、shadow/enforce、异步 profile、memory/Qdrant 与 failure-open。 |
| 2026-09-23 | L3 生产化修正：修复查询 P95 defer 计时；Qdrant 候选使用服务端实际 dense score 并本地复核完整围栏；`Extra` 维度加入 L3 隔离；一侧缺失关键槽位按不兼容处理；`chunk_tokens` / `chunk_overlap_tokens` 真正驱动 Context Profile 分块。M8 的直接构造也拒绝非法评分与 `enforce + memory`。 |
| 2026-09-23 | 新增无业务数据的 `ProbeSemantic`：生产 enforce 在开始监听前验证 Embedding、Qdrant collection 与重排 API，失败即启动失败；运行期故障仍 failure-open，避免缓存依赖扩大为请求可用性故障。 |
| 2026-09-23 | 修复 `Reset` 的 L3 遗留：现在同时清空 profile、L3 计数与查询 P95 样本；Qdrant 删除仅按 `entry_kind=routecache_semantic` 过滤，避免管理操作误删共用 collection 的其他数据。 |
| 2026-09-23 | `ProbeSemantic` 增加 Embedding 输出维度与 Qdrant collection 默认向量维度的强校验，阻止“依赖可达但首次 profile 永久写入失败”的伪上线。 |
| 2026-09-23 | 登记决赛主线下一阶段的 ECHO-32 长上下文语义缓存方案：证据约束多信号判定、影子验证后正式命中、failure-open 和成本收益淘汰。该条仅为实施计划；现有 L3 仍未实现，新增接口须按本模块边界同步 M0/M12。 |
| 2026-09-23 | 补齐版本一致性闭环：`ModelRevision` 对应 M0 的 `cache_revision`；新增模型版本围栏、定向 L1 清理及 Redis Pub/Sub 跨副本同步；旧在途请求回写被安全拒绝，显式重新激活旧 revision 支持回滚。新增 `l1_invalidations` / `stale_store_rejected` 调试统计。 |
| 2026-09-22 | L1 改为有界 TinyLFU 条件准入：首次结果先写 L2；L2 → L1 需满足最小近期频率并与 LRU 尾部候选比较；新增 `L1Admission` 配置、准入统计与老化语义；`MultiStore` 不再绕过编排器自动回填。L3 仍未实现。 |
| 2026-09-20 | 首次编写。冻结契约：`Options` 默认值（L1 10000/30s、L2 memory/50000/30min）；`Key.String()` 为 `Namespace:Hash`；`Namespace` 格式 `rc:<8位>:<8位>`；键构造走确定性 JSON 且空切片与 nil 等价；`Model` 用对外模型名；`DefaultPolicy` 的保守取值与内置敏感规则；`Decision.BypassOnly` 为「只读不写」；`Lookup` 同时返回 `Key`/`Cacheable`/`Decision` 供未命中路径复用、未启用时返回 `Cacheable:false` 而不返回错误、会累加计数；`JoinHandle.Complete`/`Fail` 原子互斥（防重复 close panic）；leader 失败不传播给等待者；`Bypassed` 不计入 `Hits`；L2 Redis 键前缀 `routecache:l2:`；`memory` 驱动的锁为 noop。 |

2026-10-11：真实向量检索并完成围栏/槽位验证后，若完整候选全部本地语义分数低于门限，或全部主张目标不一致，直接返回确定MISS，不执行重排、不伪造Score/Margin（均为0，诊断标注scores_measured=false）。shadow同样计为已评估候选，但不记录would_hit；拒绝归因提前到必要硬条件而非未测模型结果。任何可命中候选存在时原完整竞争集合与margin校验不变，单独不合格候选不被删除。单候选预测元数据目标不匹配只跳过可选投机；仍进行真实检索，不能据此判MISS，真实数据更新后可正常命中。保留总容量大于1时embedding与单候选重排并行；单名额时串行。

2026-10-13：Qdrant独立检索池启用时，用独立 Transport 限制拨号中、活动及空闲连接合计为 `SearchConcurrency+1`；额外1条供既有单后台worker画像/完整快照读取。空闲池同步覆盖该上限，避免32/64检索池仍受16条空闲容量限制而持续关闭连接。克隆HTTP客户端/Transport，不改共享embedding/reranker池；等待受既有调用预算限制，检索工作准入、真实评分、TTL和围栏不变。共享池模式保持原行为。已补齐真实HTTP并发上限和排队取消回归。


2026-11-13 memo 专线变更：增加正/负 probe 命中、驻留条目/正文字节观测与固定 M8 CPU lane 标签；评分、安全门、独占 collection 前提及默认关闭保持。

Drain 的 `ProfileFailures` 是独立且单调的后台 profile 失败总数；仅 embedding/Put 失败递增，保留原 failures，并在 Reset 时保留该累积计数。最终 `profile_failures_during_drain` 为首尾差值，非零必须发送 `semantic_shutdown_failed`。`semantic_shutdown_drain_requested` 在有效首快照后、等待 worker 前记录 queued/active/profile_failures 基线，耗时仍计入共享 8 秒。已接受任务绑定 Reset 代号，并在开始处理和落库前复检；publication 与 Reset 共用门，失效任务计 dropped 后收尾，防止旧队列或在途 embedding 在 Reset 后重建旧数据。

2026-11-14 变更记录：v13 请求级旁路诊断脱敏与两条检索链可观测性；TTL、七围栏、guard、score .7/margin .06、实际查询/预算和默认配置不变更。新增公开12反控及跨review expiry定向Go测试，当前Go产品oracle均NOT_RUN。

v13 导出补充：source_selected 的 actual_point_id 保持null，实际ID摘要另列 actual_point_id_sha256；原有id/has_id的摘要字段也显式标名。纳秒整数不经float64转换，非有限数值标UNKNOWN。候选集摘要绑定ID与本次profile payload快照；未返回向量时vector digest未知。普通hybrid/shortlist输出集合可比，逐ID hybrid丢弃细因仍UNKNOWN，不由汇总slot计数补造。正常准入与reuse准入分别记录既有有界observer，不改变其判定顺序。

2026-11-14 诊断契约校正：raw point ID按字段语义摘要，shadow/enforce路径分开；enqueue scope断言与opaque wire契约对齐。只增加观测控制，不改复用策略。

### 多语言判等与符号任务

`embedding.language_mode: multilingual` 启用判等请求头 `X-RouteCache-Cross-Lingual: 1`。判等评分缓存按提示词模式隔离。llama 判等侧车对同书写组合沿用原提示词。跨汉字和拉丁书写组合使用加权有效长度，单语组合沿用字符比。Redis 多语查询在召回后执行成对比较，旧索引中的原始 `q_len` 仍供单语查询使用。跨脚本候选经过模型判等。

`task_ast_enabled` 控制 [M22 符号解析](taskast.md)。默认保留已发行的结构化任务行为，显式关闭时依旧检查通用事实、范围和候选答案。
