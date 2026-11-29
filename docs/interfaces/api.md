# 接口文档 · M11 接入层

## 受控配置热更新与流式脱敏

### `POST /admin/config/reload`

使用 `auth.admin_api_keys`。无凭据返回 401，普通业务密钥返回 403。空请求体或 `{"source":"file"}` 重读启动配置。请求体也可以直接提交完整 YAML、JSON，或使用 `{"patch":{...}}` 提交受控补丁。补丁递归合并对象，列表整体替换，`null` 删除可选值。请求体提交的配置在进程内有效。

提交前校验完整配置，配置非法或包含需重启的改动时返回 400。启动配置文件无法读取时返回 500。失败不发布配置，`generation` 保持原值。成功返回 `{"status":"reloaded","generation":2,"changed_sections":["routing"],"inflight_preserved":true}`。启动代次为 1，每次成功提交递增一次。已经建立的 SSE 连接会继续完成交付，后续入口读取新策略。既有 `POST /admin/reload` 仍可从文件更新模型拓扑，响应结构沿用原契约。

### 生成内容脱敏

Chat、Responses 和 Messages 共享生成输出脱敏。流式处理在规范化的 Chat SSE 事件上识别跨增量的敏感内容，正文和思考轨分别处理。内建规则可识别夹有零宽格式字符的敏感串，自定义规则匹配原始字符。终止前输出尚待判定的尾部，协议转换器接收已脱敏的数据。脱敏后的生成结果进入缓存。缓存键和语义缓存范围包含规则版本，启用或切换规则会进入对应的缓存命名空间。

## Responses、Messages 与工具结果

`server.protocols.openai_responses` 和 `server.protocols.anthropic_messages` 分别注册 `POST /v1/responses` 和 `POST /v1/messages`。两者使用聊天入口的业务鉴权、租户配额、缓存和路由。Messages 同时接受 `x-api-key` 和 `Authorization: Bearer …`。两种响应都保留原有 `X-Cache-Status`、`X-Cache-Layer` 和 `X-Request-Id`。

- Responses 接受字符串、单项对象或数组形态的 `input`，支持文本、图像 URL、历史函数调用及字符串工具结果。`instructions` 进入系统消息，`max_output_tokens` 映射到上游的 `max_tokens`，`reasoning.effort` 映射到 `reasoning_effort`。响应使用 `response` 对象。文本流发送 `response.created`、输出项及正文增量、正文完成和 `response.completed`。生成达到上限时发送 `response.incomplete`。依赖服务端状态的 `previous_response_id`、托管工具和需上游摘要 API 的 `reasoning.summary` 返回 400。[OpenAI Responses API](https://developers.openai.com/api/reference/resources/responses/methods/create) · [Responses SSE](https://developers.openai.com/api/reference/resources/responses/streaming-events)
- Messages 接受字符串或文本块数组的 `system`，支持消息中的文本、Base64 或 URL 图像、函数型工具和字符串或文本块工具结果。`max_tokens` 必填。响应使用 `message` 对象。流依次发送 `message_start`、内容块的 start/delta/stop、`message_delta` 和 `message_stop`。[Anthropic Messages SSE](https://platform.claude.com/docs/en/build-with-claude/streaming)
- 两个适配器透传上游显式提供的思考文本。Responses 使用 reasoning 输出项，Messages 使用 thinking 块。函数调用参数在终止事件前输出完整 JSON。适配器的单次上游响应解析上限为 16 MiB。
- 已缓存的 Chat、Responses 和 Messages 回放支持 `X-RouteCache-Include-Reasoning: false`。启用双轨观测后，非流式使用 `X-RouteCache-Reasoning-TTFT-MS` 与 `X-RouteCache-Content-TTFT-MS` 响应头，流式在读完响应体后通过同名 HTTP trailer 读取。
- `POST /v1/tools/cache/lookup` 和 `POST /v1/tools/cache/store` 仅在工具结果缓存启用后注册。请求包含 `tool_name`、`arguments` 及可选 `annotations`、`x-read-only`、`tags`。写入还需要 `result`，支持任意 JSON 值。成功写入返回 `{"outcome":"stored"}`，查找返回 `{"outcome":"miss"}` 或带 `result` 的 `{"outcome":"hit"}`。不符合只读策略时返回 HTTP 403 和 `denied_write`。标签作废回执增加 `tool_result_deleted`（删除量非零时）和 `layer_outcomes.tool_result`。

### 工程化配置

- 入口一次读取当前模式。 `baseline` 走加权轮询，`router_only` 走动态路由，`full` 打开已装配的缓存。模式切换立即作用于新请求。
- `strict_completion` 校验原始 SSE 终止帧，实时订阅者仍能接收源流。截断响应不参与合并后的完整回放或缓存写入。
- 已配置首包超时时，网关收到首个完整 SSE 数据事件后解除该期限，原字节继续交付。期限内失败可按预算换节点一次。 `cache_writeback` 记录排队或放弃。

2026-11-13 语义交付热度确认：向 M8 SemanticInput.DeliveryContext 传入 HTTP r.Context，保持原查询预算 context 独立。在 recordCacheHit 的完整回放写入返回后调用 Entry.CompleteSemanticDelivery，写成功传 true、错误及兜底传 false。M8 私有回执负责幂等和未选择结果的 context 结束回收。HTTP 协议和既有成功/错误统计口径保持，确认仅表示服务端写入成功。

2026-11-13：仅 `execution_core=staged` 且显式 `overlap_upstream=true` 时，本地规划通知改为非阻塞消费后启动唯一上游；已完成查询直接消费，未收到真实通知则记 `unknown`，不伪造候选或 MISS。新增无正文标量 `request_execution_staged_overlap=true` 标明该路径。上游响应头先到不取消仍在原预算内的完整 M8 查询；未决期间不输出正文或启动重试。完整合法 HIT 仍可胜出，沿原生成取消、同步 Response.Close、真实工作释放及 Join 回放顺序收口；完整 MISS/失败/原预算超时复用同一次 Do。Score/margin、完整证明与最终围栏、查询预算和真实故障归因均不变。未开启 overlap 的 staged、modular、legacy 语义不变；此修复不声称未复验的延迟收益。

## 职责与边界

2026-11-13 独审收口：成功 Do 返回后的新增客户端取消处理仅限上述显式 staged overlap；其他 core 保留原成功响应优先顺序。`live_fanout` 使用 `JoinHandle.Context()` 所有的 producer，不因 leader HTTP context 先取消而 Close/Fail 尚有订阅者的健康生成；最后一个 subscriber 离开后的取消与回收仍走原合同。

负责**对外 HTTP 契约**与**单请求的编排**：

- 路由与鉴权（业务密钥 / 管理密钥 / 租户身份）
- 请求体改写（`model` 字段映射，其余字段原样透传）
- 缓存查询 → 选点 → 上游调用 → 流式逐块转发 → 写缓存的编排
- 错误码映射、响应头、访问日志、指标记录
- 跨节点重试
- 运行时模型管理（`/admin/*`）

2026-10-29：`/debug/miss-tail` 与 `/debug/pressure` 为只读诊断。未命中样本不含提示词。`sync_budget_ms` 大于 0 时只包住语义查询；429、503、499 的原有映射不变。成功计数不能脱离拒绝和超时使用。

2026-10-29：新增 `GET /debug/latency-phases`（只读诊断，`metrics.latency_phases.enabled` 开启后才有样本）与访问日志字段 `phase_segments`。分段口径见下文「请求级 TTFT/TPOT 分段归因」。该字段只含各段毫秒数与实例 ID，不含提示词、凭据或请求正文。

本模块是**唯一**把 M3/M4/M5/M6/M7/M8/M9/M10/M2/M1 串起来的地方。它是**适配方**：其他模块之间彼此不认识，靠 M11 把它们接在一起。

**本模块不实现任何领域算法**——不选点、不算缓存键、不定熔断阈值、不解析指标。它只做编排。

| 路径 | 允许读写 |
| --- | --- |
| `internal/api/ingress_timing.go`、`internal/api/scalar_observation.go`、`internal/api/upstream_timing.go`、`internal/api/server.go`、`request_execution.go`、`errors.go`、`retry.go`、`cache_handler.go`、`observability.go`、`affinity.go`、`admin_models.go`、`test_fixture.go`、`response_commit.go` | ✅ 本模块 |
| `internal/api/*_test.go` | ✅ 本模块 |
| `internal/api/ordinary_stream.go` | ✅ 隔离 ordinary-lifecycle 候选的唯一读取 pump、真实 cleanup/join/归还屏障及 request-local fixture 观察缝 |
| `internal/backend/`、`internal/cache/`、`internal/registry/`、`internal/routing/`、`internal/prefix/`、`internal/ratelimit/`、`internal/metrics/`、`internal/accesslog/`、`internal/estimate/` | ❌ 只通过各自接口文档描述的接口调用，**不修改** |
| `internal/config/` | ❌ 只读 |
| `cmd/gateway/` | ❌ 调用方（装配） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

完整回放的 leader 断开后，已加入的等待者仍可接收同一次完整生成。上游最终 HTTP 500 共享给该批等待者，记录为缓存 MISS。流式上游提前 EOF 时，已提交的 SSE 响应追加 `upstream_stream_broken` 错误事件并结束。源流缺失终止标记时不会发送终止标记或写入缓存。

L3 精确未命中后，入口按请求模型读取网关路由队列。若该模型有等待请求、重排器可用且配置了弹性预算，API 将该次查询预算传给 M8 并设置同步子上下文期限。启用预算时，访问日志记录 semantic_overload_query_budget_ms 和 semantic_overload_sync_budget_ms。

流式启动截止覆盖上游派发至第一个完整 SSE data 事件。未取得响应头的超时计入上游实例故障，可按现有重试预算换节点。HTTP 200 响应头之后等待首事件超时释放连接和在途工作，返回 HTTP 503、`backend_overloaded` 与 `Retry-After`，访问日志记录 `upstream_failure_scope=upstream_prefill`。

客户端取消、下游写入或 Flush 失败、网关排队拒绝和响应头后的首事件超时只释放在途资源和半开凭据。上游 HTTP 429 和 JSON `error.code=backend_overloaded` 的 HTTP 503 也按容量拒绝归账。其余上游 5xx、连接异常、响应头前超时和独立的流读取异常仍按实例故障归账。使用 `live_fanout` 时由共享流的 context 判断上游是否因最后一个订阅者离开而取消，仍有订阅者时会独立结算该次推理。

Outlier 成功样本与半开探活都使用实际适配器调用至上游首个可见内容的 TTFT。非流式响应、未观测到首字和等待 L3 结果后才读取的上游流仅结算可确认的结果。低于队列第一输入边界的非重叠流式请求登记响应头等待，成功收到流式响应头或尝试结束即释放登记。

全局 `gateway.max_concurrency` 满额时返回 HTTP 429，响应码为 `rate_limit_exceeded`，并设置 `Retry-After: 1`。访问日志记录 `rate_limit_dimension=gateway_concurrency`。实例并发过载与网关排队超时仍按 HTTP 503 处理。

严格 SSE 入库允许 vLLM 的 `prompt_text`、`prompt_token_ids`、`stop_reason` 和 `token_ids` 以 JSON `null` 出现。带实际值的这些元数据随源流交付，跳过普通文本缓存重建。

### L3 完整判定（2026-11-16）

v2：M8的独立完整workflow容量默认64，每调用计数；满额仍按现有failure-open路径回源并记录 `semantic_decision_complete=false`，不伪装已完成MISS、不新增HTTP枚举。已接纳工作等待真实模型槽，父取消/Reset/关闭可取消；M11的原请求体上限（缺省8MiB）不变。该界限约束新增L3等待，不替代HTTP/租户/上游及exact-singleflight各自的并发边界。

2026-11-16 完整 L3 判定：显式 `cache.l3.complete_lookup=true` 时，前台调用不添加 SyncBudget/QueryBudget 性能 deadline，父请求取消保持；该模式覆盖 `execution_core` 与 `overlap_upstream` 的提前回源行为。支持 complete-replay 的流式精确 MISS 先 Join，再由唯一 leader 完整查 L3；HIT 完成并唤醒原 flight 后回放，MISS/故障才进入既有唯一上游链。非流式与 live-fanout 保持原串行语义查找/合并行为。HTTP 路由、状态码、缓存头枚举不变。

仅该模式新增无正文标量 `semantic_complete_lookup=true`、`semantic_performance_budget_ms=0`、`semantic_decision_complete`。最后一项来自 M8 的真实完成事实或已完成 HIT；false 包含未观测/错误/取消/资源拒绝，不能计为完整语义 MISS。旧 `semantic_reason/semantic_timeout/semantic_failure_open` 保留，`semantic_sync_budget_ms` 不再把未生效的配置值当成实际预算。现有按请求启用的 Observer 与阶段统计继续可用。

2026-11-15 重试工作归属收口：失败尝试沿原顺序同步关闭实际响应、结算该实例的在途与失败，再用该次 `endpointID` / `Decision.OutputClass` 调用 M7 `FinishWork`；必须在重新 `PickExcluding` 和替换实例身份之前完成。下一次选点不读取已结束尝试的 Token 工作量，容量释放事件也不借用重试目标身份。凭据清空后，终态与兜底不得再次发布该次工作释放。重试仍最多一次，缓存裁决、普通未决查询的重叠派发、HTTP 契约及远端结束 UNKNOWN 边界保持。

旧响应 Close 期间的客户端取消，在 Close 与真实归账完成后、重选前重新检查，按既有 499 收口，不创建第二次 Do。重选失败直接按既有 M7 错误映射返回 502（无可用实例）或 503 + `Retry-After`（容量满），不再使用已关闭响应或重复结算旧尝试。只有成功获得重试目标才增加重试尝试计数；该计数仍不替代实际 adapter callback 的 Do 观测。

`retries` / `retry_final_backend` 在真实重试 adapter callback 进入时记录，保留循环内取消/错误直接返回的实际重试身份；只有重选而未进入 callback 时不创建这两个真实重试字段。`retried_to` 继续表示重选目标，三者不混用。

2026-11-15 后端首字反馈与客户端时钟分离：客户端 `ttft_ms`、`ttft_ns`、`first_visible_ttft_*` 与 TTFT 指标保持原有端到端口径。每次真正进入 adapter callback 时记录 `upstream_attempt_dispatch_elapsed_ns`（相对 handler 入口的单调纳秒），并将 `backend_id` 更新为该次实际派发实例；重试覆盖锚点与实际实例，之前失败尝试不混入最终后端样本。仅完整的首个可见内容事件产生 `upstream_first_visible_ttft_ns` / `upstream_first_visible_ttft_ms`，定义为该事件与当前真实派发的差；role、空 delta、usage 和 DONE 都不能创建样本。该差用于 M4 `OnRequestEnd` 的延迟样本、成功完整流的 M7 TTFT 预测残差和 `ServiceObservation.TTFTMS`；后者设置 `TTFTFromUpstreamDispatch=true`，`QueueWaitMS` 继续独立报告网关排队，遵循 M7 新契约避免重复扣减。纯 prefill 仍只消费后端有效阶段实测，不从首字总时长推导。

非流式完整响应不证明首字时间，写 `upstream_ttft_unobserved_reason=nonstream_response`，不再把完整耗时作为后端首字训练。显式 staged overlap 在上游响应返回后仍有未决查询时，M11 尚未读取正文，不能确定后端何时已有首字：写 `upstream_ttft_unobserved_reason=semantic_lookup_after_headers` 并跳过后端首字训练，不从等待时长估算修正值；原客户端计时与 lookup 优先级不变，仍须使用既有查询/同步预算限制等待。这些未知场景不创建 `upstream_first_visible_ttft_*`，传给 M4 的 0 只表示不采样，健康与并发记账照常。HIT、失败、客户端取消和不完整流不创建预测残差；普通流客户端写失败或取消通过 `OnRequestEndCanceled` 释放在途，不写后端延迟或 prefill 样本。真正完成的 live-fanout producer 保留其独立生命周期。没有新配置、默认值、安全阈值、HTTP 枚举或 M2 指标名/标签变更。

联合离线候选（2026-11-14）：以封存891为共同基线，合入893的M8诊断、892的普通SSE生命周期与C07容量/采集观察。server.go逐处保留两侧改动，不以任一整文件覆盖另一侧。普通源stream独占pump；replay/subscriber不冒充真实Do，容量entry只在真实adapter callback提交，WroteRequest不增加Do计数。默认capacity/QueryMemo关闭；phases与完整日志边界保持C07契约。旧组件/P06资格不转移；联合源码/CFG须绑定新binary，当前NOT_BUILT且Go/build/gofmt/HTTP/native均NOT_RUN。

### 被动容量观察闭环（2026-11-14，待窗口验证）

D01：每次 prepareAttempt/trace 对应一个工厂 CapacityDoEntry，实际 callback 提交，
同 entry 重复 record 幂等且标 duplicate_entry_notification；真实第二个 Do 要重新
prepare，拥有独立 trace/序号，不能复用第一次 WroteRequest 记录。handle 不值复制，
必须由 M4 工厂取得，非 nil 零值不在支持契约内。父 trace 回调不在新增 observer 锁内调用。
WroteRequest 可能在一个逻辑 Do 中多次回调，既不是 Do 计数、首字节或首正文，
没有回调表示未观测，不表示未写字节。普通 scalar 没有新增 GotFirstResponseByte 或
通用独立 Do-return，不能拿 visible/Flush/finalize 代填这些端点。
scalar elapsed_ns 减本请求 handler start；capacity elapsed_ns 减所属 Registry 的
epoch 起点，两种 elapsed 不能直接相减。A!=inflight，D!=远端物理执行；point/sample/
choice/Do 的 Valid 独立，不能相互替代；计数、匹配覆盖和 UNKNOWN 分母分别呈现。
maxRetries+1 项的上界不证明没有 dropped；精确 drop 数及同时发生的全部原因未证明，
capacity_unknown 单一字段可能后因覆盖前因，不能声称完整保留多故障原因或全局内存上限。

成本归因：phasesOff/capacityOff 到 phasesOff/capacityOn 是既有 scalar+capacity 整包
新增成本。纯 capacity 增量比较必须两臂已启用相同 legacy scalar/phases、保持同一
log_decisions 与完整其余配置/源码/输入。现组件 benchmark 两臂已有 scalar，只能说明
组件成本，不外推 native。完整日志 JSON/global RSS 与原生端到端开销仍 UNKNOWN。

正常 M12 入口启用 capacity observer 后，M11 复用现有
`scalar_observation`（即使 latency_phases 未启用），不增第二 reader/observer。
`recordDecisionEvidence` 在最终选点时保留有界 choice handle；原 prepareAttempt
只包装 trace，实际 callback 执行才 `StartDo`，skip 不产生实际 attempt。

`gateway_observation.capacity_choices` 保存按值冻结的 observation/selected/do_count；
`attempts[].capacity` 保存同 epoch 的 selected/actual_do、choice_do_ordinal、
attempt_in_request 和有效/UNKNOWN 原因。第二请求 attempt/choice 保守标 retry；
原始点计数仍保留，不从最终 backend 字段倒填早先 attempt。
noDo、missing_admission、重复同一 choice Do、retired_generation、计数溢出、记录溢出
均明确 UNKNOWN。日志上界仍为 maxRetries+1 个 choice/attempt，溢出后全局实际 Do
仍计数，capacity_unknown 说明本请求记录不完整。快照按值复制，后续回调不可修改。

未改 SSE reader、winner、缓存、取消、重试次数、账户、错误响应及 HTTP trace 语义。
OFF 不输出新 capacity JSON 字段。ON 增加取时/锁/固定计数/JSON 字节和 scalar 记录，
开销 UNKNOWN，必须同构建 OFF/ON 配对实测。既有完整 candidate 日志启用时增加
candidate_scores[].capacity_observation；未开启完整决策日志时不自动强开。


2026-11-13 响应依据实验：当 M0 answer_guard 启用，完整非流式或重建 SSE 响应交给 M8 ValidateCacheAnswer，必须在精确写回、Complete 唤醒缓存等待者和语义入队之前。拒绝不修改已经由源端返回给当前请求的内容/状态；记录固定 cache_answer_rejected 原因，Fail 等待者以便各自回源。启用配置仅允许 complete_replay。读取侧仍由 M8 复核，不放宽原上下文、版本或取消围栏。

### 安全与控制面一致性修复（2026-11-11）

- `/debug/affinity`、`/debug/ratelimit` 按既有路由契约使用管理鉴权。`allow_admin_with_api_key` 仅允许回落到实际配置的业务密钥；匿名业务模式不能成为管理权限来源，未配置任何可用密钥时管理面仍关闭。
- 未配置的请求模型不进入持久的 Prometheus `model` 标签；拒绝请求使用既有 `unknown` 维度计量，已配置模型继续正常计量。请求体超限返回 HTTP 413 和 `request_too_large`。
- 三个推理入口要求 `Content-Type: application/json`（支持 UTF-8 参数）。缺失或错误返回 415。非法 UTF-8、重复 JSON 键、空消息数组及明确指定的非正生成 token 限额返回 400。上传超过 `server.read_body_timeout_ms` 返回 408，读取完成后清除上传截止时间。
- 物理 PD 的 TTFT 快丢在首次发往后端前生效。已经派发 Prefill 的请求按原优先级、有界队列窗口和客户端取消规则继续 Decode 或统一池回退，SLO 使用实际交付时间计量。
- `/admin/models` POST 沿用 `server.max_request_body_bytes`（未配置时8MiB），只接受一个完整 JSON 文档；尾随文档和超限请求在状态变更前拒绝。新增/更新后整组拓扑通过 M0 `NormalizeModels`，包含全局 endpoint ID、URL、适配器、上下文及数值校验和兼容默认值，成功后才更新版本围栏、注册中心与配置视图。POST/DELETE/reload 控制面操作串行，防止并发覆盖丢更新；业务请求仍读取原子配置快照。
- 请求 panic 在 HTTP 尚未提交时返回既有 `internal_error` / HTTP 500；已提交的响应不拼接额外 JSON。日志只记录 panic 类型，不持久化可能含提示词或凭据的 panic 值。提交跟踪保留原有 Flusher 能力和 ResponseController 的连接/写截止访问。
- M8 参数解析失败时继续既有 failure-open 回源契约，但不查/写缓存；错误类型的生成参数不得命中或覆盖同提示词的合法缓存结果。

### S1-DG22 完成事实桥接（2026-11-05）

仅当 M7 返回非 nil `Decision.DecodeGuard` 时，M11 用 `Lease.CommitRegistered(register func()) bool` 包住原 `OnRequestStart → BeginWork` 登记；M7 在与选点快照/预留共用的 gate 中执行回调并移交预留。false 时回调不执行，M11 不调用后端。普通租约仍走原登记及 `Commit`；真实结束仍通过原幂等 inflight 凭据、`FinishWork` 和真实释放路径结算，预测完成不释放工作。

完整成功真实回源的流式请求调用 M7 `ObserveDecodeGuard`，仅接受缓存状态 `DISABLED`/`MISS`，排除取消、失败、不完整响应、重试及非 Mock 计量。T 由现有首可见正文 `firstTokenAt` 减 M7 最终成功选点的 `DecodeGuard.SelectedAt`，同进程 Go 单调时钟直接相减，单位 ms；不是首 role/usage 帧，也不读取日志落盘时间。D 直接搬运 `completed_generation_v2` 已校验的 `response.mock_diagnostic.decode_wall_ms` 目标，单位 `ms/mock_output_work_unit`。长度特征来自原请求的 `Decision.PromptTokens`/`ExpectedOutputTokens`，不以实际输出长度、种子或 Mock 公式作为特征。`ObservedAt=time.Now()` 表示本次在线完成事实已可见的实际回调时刻，M7 依据它决定 fit/calibration/frozen 阶段；初始化及阶段划分由 M7 管理。

访问日志增加不可变 `decode_guard_decision`，以及 `decode_guard_observation_submitted`、实际 `decode_guard_observation_at`、T/D 目标、单位/来源或排除原因。这些字段不进入业务 HTTP 响应；submitted 仅表示上报事实，不保证 M7 将其纳入模型。关闭 DG22 时无新观测调用。S1 的原抽签仍为原选择锚点，M11 不评分、不重抽签、不决定改选。

2026-11-04（B24 原型，`overlap_upstream=false` 时保留）：`cache.l3.execution_core: staged` 复用 modular 请求核心及其适用范围，仅在调度选点前消费本次 `SemanticInput.Progress.Stage1()` 的真实本地规划进度。`candidates` 等待完整原查询结论再决定是否派发；`definite_miss`、`escalate` 立即进入原唯一上游链；更早的查询终结直接解开等待。候选只是必要条件，不替代任何 M8 安全判定；没有新增固定等待宽限、预算或命中捷径。等待不持 M11 选择锁，不创建 M7 预留或 M4 真实工作，始终计入客户端端到端与网关等待。依赖失败/超时沿原 failure-open；客户端取消仍为 499，真实响应 Close、工作释放和查询 join 顺序不变。legacy/modular 原行为不变。新增无正文标量 `request_execution_stage1_verdict`（`candidates`/`definite_miss`/`escalate`/`lookup_complete`/`client_canceled`/`unknown`）与实际单调等待 `request_execution_dispatch_wait_ns`；前者在查询先终结时不推断未消费的规划状态，二者不证明远端工作已减少。工程原型尚无性能成绩。

2026-11-04：modular 核心新增 `invoke(sendCtx, callback) (response, error, called)`，实际传入完整 `WithRequestID`、scalar trace 与连接等待包装后的发送 context。若该 context 在检查时已取消，不进入 adapter callback，`called=false`；legacy 仍无条件调用一次 callback。scalar trace 包装不发布派发事件，只在 callback 进入时提交 dispatch、Do 计数和 Do 起止观测。进入 callback 后的取消、错误或 panic 都不能追溯成 skip；panic 沿原清理/传播路径处理。

仅 pre-adapter skip 新增 `request_execution_pre_adapter_skips`、`request_execution_pre_adapter_skip_elapsed_ns`、`request_execution_pre_adapter_skip_cause` 与 `request_execution_pre_adapter_callback_entered:false`；cause 仅 `cache_won` / `client_canceled` / `deadline_exceeded` / `context_canceled`，不记录任意 context cause 文本。真实 callback 进入则标 `request_execution_pre_adapter_callback_entered:true`。没有调用时不补 Do 起止、headers 或 dispatch 事件，不投上游失败票；若无缓存答复且客户端仍在，失败归属记录 `gateway_pre_adapter`。既有 Close→真实工作释放与缓存不能掩盖已发生上游故障的边界保留。

该见证只证明本次 callback 未调用，不保证检查之后不会取消；callback 已进入时，即使生产 HTTPAdapter 最终未写出 HTTP，也仍是实际 Do 调用，远端工作保持未知。历史缺阶段 ID、成本门和计分规则不改变；此变更无压力成绩，不宣称解决所有取消竞态或性能目标。

2026-11-04：`cache.l3.execution_core` 缺省/`legacy` 保留既有 `overlap_upstream` 行为；`modular` 选择 `request_execution.go` 的独立请求协调器，不依赖 `overlap_upstream=true`。首版仅接管已启用 L3、流式、complete-replay 且 Join 确认 leader 的精确 MISS；其余协议、exact HIT、非流式和 live-fanout 复用原路径。M3 适配/SSE、M8 安全与存储、M4/M7 预留和真实工作生命周期直接复用当前父版本 v19-r2 的接口与测试，连接处另行验证。

非显式 staged overlap 的协调器拥有一个查询任务和一个生成 context，以互斥状态转换选择缓存或上游。合法 HIT 先获胜时取消未采用的生成；成功上游响应头先返回而查询未结束时，选择该响应、取消查询并停止等待，迟到 HIT 不得反向取消已选上游。响应头仅是选择边界，不是首正文或生成结束；真实工作仍同步关闭同一 reader 后才释放。失败/非成功上游不触发提前选择，仍接收缓存结论；同时发生的真实上游错误不因缓存 HIT 被掩盖。被放弃的查询结果不用于新的语义 profile 写回，记录 `request_execution_semantic_writeback_skipped`；独立 L1/L2 和 Join 完成不受影响。协调器选择状态不能伪装成 M8 签发的最终 lookup；未放弃分支仍原样传入实际结果，因此 low_margin 的私有绑定与抑制规则不变。

终态访问记录前同步取消并 join 查询，保留 `request_execution_core`、`request_execution_selected_outcome`、`request_execution_lookup_abandoned`、`request_execution_cleanup_*`、实际查询完成时刻及迟到 HIT/panic 字段。查询诊断和观察对象必须等 join 后才读取，不能与取消中的任务并发读取。原 `semantic_overlap_*` 的派发/取消/响应关闭/真实工作释放字段沿用。DONE 后的 cleanup 仍计入完整请求生命周期；原生 SSE 指标和真实 HTTP reader-end 分开保留，结构改善不代表性能收益。不增加 HTTP 路由、响应头或 M2 标签。

2026-11-04：`cache.l3.overlap_upstream` 缺省 `false`。显式开启时，仅 L3 已启用、流式、complete-replay 且 `Join` 已确认 leader 的精确 MISS 可以把 L3 查询与唯一上游等待重叠；live-fanout、非流式、非 leader 和默认关闭路径保持串行。查询仍使用原 L3 预算，独立子 context 只取消未采用的生成；MISS 继续使用同一个上游响应，不重复派发。缓存结论未决前不向客户端输出任何正文、不启动第二次重试；上游选点失败也必须先接收已启动的 L3 结论，合法 HIT 可成功。相同精确键的 leader 在缓存 HIT 后用完整条目完成 Join，不能用 Fail 导致等待者再次生成。

HIT 选择会真实取消生成 context，等待同步 `Adapter.Do` 返回，并同步 `Response.Close`（若有响应），之后才中立释放在途与 WorkTicket，再回放缓存。缓存选择前已经发生的真实上游错误保留上游失败归因；缓存胜出引起的取消不记后端错误、客户端 499 或完成生成样本。不增加 HTTP 路由、响应头名或 M2 标签。`X-Backend-Id`/`X-Route-Strategy` 在最终缓存回放前删除，物理尝试单列访问日志，缓存来源不代表零后台成本。

取消中立必须同时满足本请求生成 context 的 cause 为缓存胜出，且返回错误匹配 `context.Canceled` 或该缓存取消 cause（含包装）；并发返回的 `UnexpectedEOF` 等非取消故障仍保留真实失败归因。响应所有权 defer 在首个 Do 之前注册，保证已经得到响应后发生语义 panic、客户端取消或重试时，真实 `Close` 返回先于 WorkTicket 与实例在途释放；不能只用 context cause 证明上游无故障，也不能只用 panic helper 的测试代替实际 handler 的收口验证。

新增无正文访问标量 `semantic_overlap_enabled`、`semantic_overlap_do_calls`、`semantic_overlap_attempt_backend_id`、`semantic_overlap_lookup_start_elapsed_ns`/`lookup_done_elapsed_ns`、`semantic_overlap_cancel_requested_elapsed_ns`、`semantic_overlap_do_return_elapsed_ns`、`semantic_overlap_response_close_elapsed_ns`、`semantic_overlap_work_released_elapsed_ns`、`semantic_overlap_returned_status`、可选 `semantic_overlap_do_error` 与 `semantic_overlap_upstream_failed_before_cache_selection`。elapsed 均为本请求 handler 单调起点到真实事件；未发生的事件不填 0。`semantic_overlap_remote_end_elapsed_ns` 和 `semantic_overlap_canceled_output_work_units` 保持 `null`：Do 返回/Close 返回只证明本地 RPC/读流所有权闭合，不是远端物理停止 ACK，也不提供取消工作量。Mock 的完整已解析请求阶段日志可另按 request ID 核查实际取消和已执行 Mock 单位，不得从 HIT 推断未生成。

重叠路径仍测量真实 `semantic_query_ms` 独立 span；`phase_segments` 中不把这个与选路/上游重叠的 span 再作为可加 `cache_semantic` 段累加。原串行分段口径不变。并行的缓存/上游等待、取消及同步清理均计入客户端端到端时间。

### 可选HTTP/1入口计时（2026-10-29续）

`NewIngressTimingHooks()` 返回可直接赋给 `http.Server.ConnContext` 与 `ConnState` 的两个回调，由M12在 `metrics.latency_phases.enabled` 时装配。连接关闭/劫持时清理关联；只存本进程单调时钟，不读取客户端墙钟。

访问日志新增 `gateway_active_to_handler_ns`：HTTP/1进入StateActive（已读到请求字节、尚未进入handler）至chat handler开始的本地耗时；`gateway_accept_to_active_ns` 仅对连接首个请求记录，覆盖Accept后至首次StateActive，包含接收/HTTP解析等，不能再细分，不能包含内核Accept前排队。复用连接不记录后者，避免把keep-alive空闲期算为头部读取。HTTP/2或缺少hooks保持字段缺席，真实零值可以记录。原 `ingress_ms` 墙钟诊断保留兼容，不作为新拆账的因果证据。

2026-10-29：当请求阶段观测和 Metrics 同时开启时，`observePhases` 在既有时间线去重之后，把每个 `observed=true` 的阶段（ms/1000）交给 M2 `ObserveLatencyPhase(instanceID, phase, seconds)`；独立指标 `routecache_latency_phase_duration_seconds{backend,phase}` 累计全进程观测，不受诊断环形缓冲淘汰影响。缺测不补零，队列/重试未进入不产生样本，正文窗口和批等待/重叠代理不冒充生成 TPOT。只增加旁路记录，不改变调度、缓存、生成或 HTTP 契约。

2026-10-29 修正：流式 usage 写入 prompt_tokens/completion_tokens，选点附带 estimated_prompt_tokens/expected_output_tokens；MISS 长度缺失归 unknown。offered 在 HTTP 入口计数，completed 在终结计数；pressure 为启动以来累计值，正式窗口必须取前后差，成功吞吐以客户端完整响应复核。

2026-10-13 当前 L3 预算从语义查询入口 `semanticStarted` 起算，包含该次LookupSemantic的本地规划、依赖等待和检索/评分；请求体读取及精确L1/L2查询不消耗这份预算。子上下文仍继承更早的调用方deadline/取消，查询返回即取消；回源和生成使用原请求上下文。此项替代历史2026-09-27以整个请求起点计时的做法，修复高负载下尚未进入L3便已超时的漏命中，保留M8剩余预算门。

M8 `SemanticEnabled` 为 false 时不构造语义输入，保留精确层与策略门控；开启和 shadow 模式仍传完整原输入。

M11 将本请求最终的完整 `SemanticLookupResult` 保存为局部值，并随 `streamCacheCtx` 传入流式收尾；流式与非流式的 `StoreSemantic` 均显式携带该结果。M8 在默认关闭的 `cache.l3.suppress_ambiguous_writeback` 开启后，校验同一实例、完整输入身份及最终 enforce 查找结论，再决定抑制新语义入队。M11 不从诊断日志推导准入，不共享跨请求状态；后端完整响应、L1/L2 写入和原流式终结条件保持原样。无参数旧调用继续兼容，但不具备本请求策略覆盖。

缓存与前缀亲和共享的规范化消息临时表按请求体SHA256区分，同时复用该请求的M9前缀哈希（包括空结果）。业务handler在结束（含精确命中、错误、取消与panic展开）时删除消息及哈希。容量达到4096时只跳过新条目的保留，不清空在途条目；释放后可重新接纳。已返回的只读切片继续有效；相同请求并发时，某个handler删除共享项后，其他reader可重新构造相同规范化字节及前缀哈希。该表只复用计算，不保存答案，不改变M8规范化或M9前缀哈希规则。辅助/诊断调用同样受4096项容量上界约束。

流式转发在识别上游 `[DONE]` 后、写出结束标记前调用 M3 `Response.MarkStreamComplete`，让完成后的 HTTP 尾部由既有有界清理负责。生成中客户端取消仍中止回源；SSE 字节、usage、可见首字和 TPOT 口径不变。

### Accept 返回前的入口观测层（2026-10-30）

**背景**：既有 `ConnContext` 打点发生在应用已经拿到连接之后，它量不到「连接已在内核 accept 队列里排队、直到应用把它取走」的那段窗口。本节登记这层观测的契约。

**开关**：`metrics.accept_timing.enabled`（M0，缺省关闭）。关闭时 M11 不创建观测器，M12 不包装监听器，访问日志不出现本节任何字段，默认路径逐位不变。

**装配（M12 → M11）**：

| 调用 | 语义 |
| --- | --- |
| `api.NewAcceptTiming(capacity int, backlogInterval time.Duration) *AcceptTiming` | 构造观测器。`capacity` 是每类样本的环形缓冲大小；`backlogInterval` 为 0 表示不采样内核 accept 队列深度 |
| `(*AcceptTiming).Wrap(l net.Listener) net.Listener` | 包装监听器。返回的监听器每次 `Accept` 记录窗口，并把被接受的连接包成 `acceptTimedConn` |
| `(*AcceptTiming).Start(ctx context.Context)` | 启动内核 accept 队列深度采样；`ctx` 取消即停止 |
| `(*Server).AcceptTiming() *AcceptTiming` | 取观测器；未启用时返回 nil。M12 据此决定是否自行创建监听器并改走 `srv.Serve` |

**访问日志字段**（只出现在**连接的第一个请求**上；keep-alive 复用不重复上报；HTTP/2 不出现）：

| 字段 | 单位 | 口径 |
| --- | --- | --- |
| `gateway_accept_wait_ns` | ns | 本次 `Accept()` 调用在包装层测得的**调用历时**。它可能同时包含：等待连接到达、系统调用返回延迟、以及本 goroutine 被调度走的因素。**不能仅凭它大就断言「连接尚未到达」**，也不能凭它小就断言「连接早就在内核队列里」 |
| `gateway_accept_gap_ns` | ns | 相邻两次 Accept **返回取样时刻**之间的间隔。它只是两次 Accept 返回之间的时间差，**单凭它无法区分「应用繁忙」与「内核队列积压」** |
| `gateway_accept_to_connctx_ns` | ns | Accept 返回取样时刻 → `Serve` 接收循环**同步**调用 `ConnContext` 的间隔。依据当前被测工具链 Go 1.27 的 `net/http` `(*Server).Serve` 接收循环源码，顺序是 `Accept` 返回 → `ConnContext`（同步调用）→ `newConn`/`StateNew` → `go c.serve(connCtx)`。因此该间隔**不含**连接 goroutine 的启动或调度等待；「连接 goroutine 的调度等待」在当前打点下**未测** |
| `gateway_accept_return_to_active_ns` | ns | Accept 返回 → 该连接首次 StateActive。它包含接收循环后续工作、连接 goroutine 的启动与调度、请求读取及相关处理，**不是**纯调度延迟。与既有 `gateway_accept_to_active_ns` 的区别是起点：后者从 `ConnContext` 调用时刻起算，前者从 Accept 返回时刻起算 |
| `gateway_accept_return_unix_ns` | UnixNano | Accept 返回的**墙钟**时刻。只用于跨进程辅助比对（例如与客户端建连取样时刻相减），不得当作同进程因果证据。注意：**它不是连接标识**——同一时钟粒度内被批量接受的不同连接会共享同一个时间戳 |

**跨进程墙钟差的正确算法**：`gateway_accept_return_unix_ns` − 客户端的 `connection_established_unix_ns`（M14 loadgen v2 新增列，取自 `net.Dialer.DialContext` **成功返回之后**的取样时刻）。这个差值的名称是「**客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的跨进程墙钟差**」，它是**辅助代理量**：

- **不是**内核 accept 队列驻留时间的直接测量，**不是**内核排队的直接测量；
- **不是**严格非负的时长：服务端可能在客户端记录该时间戳之前就已 Accept 完这条连接，差值可以为负；
- 两侧分处两个进程，**不具备**同进程单调时间间隔的保证。

配对规则（与 M14 的 `tests/tail-opt/pair_accept_window.py` 一致）：

- 配对按 `request_id` 一一对应；服务端只在**连接的首个请求**上写 Accept 侧字段（依据 Go 1.27 源码：`StateActive` 钩子每个请求都会触发，`activations==1` 才写 Accept 侧字段），因此**一条连接只贡献一对样本**；
- 这是**连接级**配对：配对数等于「首个请求落在被测窗口内的连接数」，**不能**说成覆盖了全部请求；
- **负差必须保留**：不截断为零、不删除；报告时分别给出总配对数、正差数、零差数、负差数与**有符号**分位数；
- **缺测与测得零值分开**：客户端列缺失（空）记为缺测，不得当作 0 参与统计。

**2026-10-30 复核校正（本轮）**：

1. `ConnContext` 的调用位置已按源码核对为 `Serve` 接收循环内的**同步调用**。本节初版写的「`ConnContext` 跑在新建的连接 goroutine 里」「该指标是连接 goroutine 的调度延迟代理量」**不成立**，已删除；相应地，「该指标接近零因此排除了连接 goroutine 调度延迟」这一结论也一并撤回——该指标压根不测这段等待。
2. `gateway_accept_wait_ns` / `gateway_accept_gap_ns` 的推断已收紧为「调用历时」与「相邻两次 Accept 返回取样间隔」，删除了「内核排队上界」「区分应用忙与内核积压」这类过强表述（代码注释、`Snapshot` 的 `semantics`、本节表格三处同步）。
3. 配对差值已用新口径在原始轨迹上重算（`tests/tail-opt/pair_accept_window.py`）：**总配对 1857、正差 218、零差 1625、负差 14**；有符号分位数（最近秩）P50 = 0.000 ms、P90 = 0.508 ms、P99 = 24.317 ms、最小 −11.792 ms、最大 192.980 ms、均值 1.311 ms。旧草稿脚本**并未**截断或过滤负差（负差同样进入其分位数计算），旧值（P50 0.000 / P90 0.508 / P99 18.416 / 最大 192.980 / 均值 1.311 ms）与新值的差别只来自**分位数方法**（旧脚本用线性插值，仓库统一口径用最近秩），不是数据差异。
4. 该差值的分辨力受本机墙钟粒度限制：实测服务端相邻不同 Accept 时间戳的最小间隔为 502.6 µs，且 1857 对样本中有 1625 对（87.5%）恰好为 0。**零差不能读成「零排队」**。
5. **观测开关曾改变传输行为，本轮已修复**：包装层原先显式执行 `SetKeepAlive(true)` + `SetKeepAlivePeriod(3 * time.Minute)`，并声称是「复刻 `net/http ListenAndServe` 的 3 分钟周期」。核对 Go 1.27 源码后确认：`net/http` 早已没有 `tcpKeepAliveListener`，`ListenAndServe` 内部只是 `net.Listen("tcp", addr)` + `Serve(ln)`；keepalive 由 `net.Listen` 的默认 `ListenConfig` 建立（实测 `TCP_KEEPIDLE` = 15 s），而旧包装器把它改成了 180 s。现已移除该显式设置，实测包装路径与未包装路径的 `TCP_KEEPIDLE` 完全一致。
6. **包装 `net.Conn` 曾丢失调用链实际依赖的可选接口**：`net/http` 关闭连接前会做 `c.rwc.(closeWriter)` 断言以发 FIN 半关闭（失败则退化为 RST），`(*response).ReadFrom` 会做 `w.conn.rwc.(io.ReaderFrom)` 断言以走 splice/sendfile 路径。旧包装层只内嵌 `net.Conn` 接口，两个断言都会静默失败。现已转发 `CloseWrite` 与 `ReadFrom`。TLS 相关断言（`*tls.Conn` / `connectionStater` / `handshakeContexter`）**不**转发：当前部署是明文 TCP（配置中无 TLS 项），这些断言没有调用方。

既有 `gateway_active_to_handler_ns` 与 `gateway_accept_to_active_ns` 的语义**不变**；当且仅当本开关打开时，它们也会出现（因为安装的是同一套连接 hooks）。

**只读端点**：`GET /debug/accept-timing`，鉴权与其它 `/debug/*` 一致。返回 `accepts` 计数、`accept_wait_ns` / `accept_gap_ns` / `accept_to_connctx_ns` 三组分位数（count/p50/p90/p99/max/mean）、以及 `kernel_accept_queue`（`supported` / `samples` / `max` / `last`）。内核队列深度读 `/proc/net/tcp{,6}` 的 LISTEN 行 `rx_queue`，**仅 Linux 可用**；不支持的平台显式返回 `supported=false` 且 `max`/`last` 为 null——「取不到」与「队列确实是空的」必须能区分。

**禁止事项**：

- 不得把 `gateway_accept_wait_ns` 直接称为「内核排队时长」或「排队时长的上界」：它同时含「等待连接到达」「系统调用返回」「调度」等因素。它大，只能说明「这次 `Accept()` 调用耗时长」。
- 不得用 `gateway_accept_gap_ns` 单独区分「应用繁忙」与「内核队列积压」：它只是相邻两次 Accept 返回取样之间的间隔。
- 不得把 `gateway_accept_to_connctx_ns` 说成连接 goroutine 的调度延迟或调度等待的代理量：它测的是接收循环里同步调用 `ConnContext` 的间隔。
- 不得把「连接 goroutine 的调度等待」说成已被测量：当前打点测不到它，必须标为**未测**。
- 不得把配对出来的跨进程墙钟差称为「内核队列驻留时间」「内核排队的直接测量」，也不得写成严格非负的时长；它只作辅助代理量，负差必须保留。
- 不得把连接级配对数说成覆盖了全部请求。
- 不得用 `gateway_accept_return_unix_ns` 当作连接标识（同一时钟粒度内批量接受的不同连接会共享同一时间戳）。
- 不得在本开关默认关闭的状态下改动排队、调度、转发或超时行为；本节只登记观测。
- 开启本开关**不是零扰动**：每条连接会多若干次 `time.Now()` 取样、环形缓冲加锁以及 `ConnContext`/`ConnState` 钩子调用。不得声称观测路径与默认路径逐位等价。

### 后端阶段观测校准链路（登记需求，2026-10-02）

M11 可从 `backend.Response.Header` 读取可选的 `X-Mock-Stage-Timing` 阶段信息。该头仅是 Mock 后端的研究性遥测，格式为 `contract=mock_stage_v1;queue_ms=<float>;prefill_ms=<float>`，两个数值单位均为毫秒；不得写入客户端响应。只接受有限、非负的阶段值。M11 在本请求完整收尾之后调用 M7 的观测接口，校准后续请求；严禁用于当前请求选路。Prefill 毫秒除以同一请求的 M6 输入估算 token 数，得到毫秒/估算输入 token。响应头缺失或校验失败时不训练、不填零。现有非 Mock 后端不支持该头时按未知阶段处理。

M11 自身测得的首可见内容总耗时只用于整体 TTFT 观测，禁止将其当作纯 Prefill 训练样本。Mock stage 标准输出诊断日志仅供离线审计，永远不得由路由器或此链路读取。

### 构造与装配

```go
func New(cfg *config.Config, log *accesslog.Logger, adapter backend.Adapter, selector routing.Selector) *Server
```

构造时只做**基础装配**（密钥集合、候选表、重试预算）。其余能力用 `Enable*` 注入：

| 方法 | 注入的模块 | 未注入时的行为 |
| --- | --- | --- |
| `EnableScheduler(reg *registry.Registry, sched *routing.Scheduler, breakers registry.BreakerConfig)` | M4 + M7 | 回退到 P0 加权轮询路径 |
| `EnableCache(o *cache.Orchestrator)` | M8 | 缓存路径整体跳过，`X-Cache-Status: DISABLED` |
| `EnablePrefixAffinity(dir *prefix.Directory)` | M9 | 亲和度全部为 0，调度不受影响 |
| `EnableMetrics(m *metrics.Metrics)` | M2 | 不记指标；**`/metrics` 路由不会注册** |
| `EnableRateLimit(l *ratelimit.Limiter)` | M10 | 不限流 |
| `SetConfigPath(path string)` | — | `/admin/reload` 会明确报告不可用，而不是悄悄失败 |

**「未装配即降级」是全模块的统一约定**：所有可选能力都设计成「不注入就跳过」。这让单元测试不必构造整套依赖，也让消融实验能逐个关闭能力。

对应的读接口（供 `cmd/gateway` 与 `StatsCollector` 使用）：`Registry()`、`Scheduler()`、`Cache()`、`Affinity()`、`Metrics()`、`Limiter()`。

⚠️ **`Handler()` 的调用时机很关键**：它**依据当时的装配状态生成路由表**。必须在**全部 `Enable*` 调用完成之后**再调用。提前调用会导致「配置开了但接口 404」（例如在 `EnableMetrics` 之前取 `Handler()`，`/metrics` 就不在路由表里）。`cmd/gateway` 显式把这个调用集中到装配的最后并附了注释。

### HTTP 路由表

| 方法与路径 | 鉴权 | 用途 |
| --- | --- | --- |
| `POST /v1/chat/completions` | 业务密钥 | 业务推理，兼容 OpenAI |
| `GET /v1/models` | 业务密钥 | 模型列表，兼容 `client.models.list()` |
| `GET /healthz` | **无** | 进程存活。只检查网关自身 |
| `GET /readyz` | **无** | 就绪检查。至少一个模型有候选实例 |
| `GET /debug/instances` | 业务密钥 | 实例实时信号与熔断状态；POST action=reset 另需管理密钥 |
| `GET /debug/cache` | 业务密钥 | 只读缓存分层统计；`POST /debug/cache?action=reset` 另需管理密钥 |
| `POST /__test/cache/seed` | 业务密钥；仅显式测试开关启用且 loopback | 预置单条隔离诊断缓存项；仅接受 `test-*` 租户与已配置的 `test-*` 模型 |
| `GET /debug/affinity` | 管理密钥 | 亲和目录统计 |
| `GET /debug/ratelimit` | 管理密钥 | 限流统计 |
| `GET /metrics` | **无**（标准实践是网络层隔离） | Prometheus 抓取。**仅 `EnableMetrics` 后注册** |
| `GET/POST/DELETE /admin/models` | 管理密钥 | 运行时模型管理 |
| `POST /admin/reload` | 管理密钥 | 从配置文件声明式热加载拓扑 |
| `POST /admin/cache/invalidate-tags` | 管理密钥 | 按已确认的租户和标签定向清理缓存，返回分层删除回执 |
| `/debug/pprof/*` | 管理密钥 | 始终通过管理鉴权包装后注册；不依赖 debug 构建标签保护 |

`/v1/models`、`/debug/instances`、`/debug/cache`、`/debug/affinity`、`/debug/ratelimit`、`/admin/*` 在注册时按 `GET/POST/...` 校验方法：

| 路径 | 允许方法 | 其它方法 |
| --- | --- | --- |
| `GET /v1/models` | GET | 405 |
| `GET /healthz`、`GET /readyz` | GET | 405 |
| `GET /debug/instances` | GET | — |
| `GET /debug/cache`、`/debug/affinity`、`/debug/ratelimit` | GET | — |
| `/v1/chat/completions` | POST | 405 |
| `/admin/models` | GET / POST / DELETE | 405 |
| `/admin/reload` | POST | 405 |
| `/admin/cache/invalidate-tags` | POST | 405 |
| `/__test/cache/seed` | POST | 405；默认未启用时返回 404 |

实例只读响应：注册中心开启时 `{ "enabled": true, "instances": [{ "id": "...", "model": "...", "healthy": true, "breaker": "closed", "signals": { ... } }] }`；关闭时 `enabled:false` 且无候选列表。不依赖 signals 缺失字段推断健康。GET 使用业务密钥（原实现 `authorize`）；管理写操作继续使用 admin 密钥。

#### 隔离缓存预置入口

`MAAS_GATEWAY_ENABLE_TEST_CACHE_FIXTURE=1` 是唯一启用开关，默认未设置；此入口不由正式 YAML 配置控制。请求必须来自 loopback，并通过业务密钥鉴权。鉴权后的租户必须以 `test-` 开头，请求模型也必须以 `test-` 开头且已配置。入口读取 `{ "request": <OpenAI 请求体>, "response": <完整 JSON 响应>, "content_type": "application/json", "store_semantic": false }`，按请求自身的租户、模型版本、消息及生成参数构造正常缓存键，再调用 M8 `Store`；因此它遵守现有可缓存性策略、版本围栏、L1 admission、L1/L2 TTL 与存储语义，不提供覆盖这些策略的旁路。隔离L3测试实例可显式将 `store_semantic` 设为 true；该项必须在L3启用时使用，并调用既有 M8 `StoreSemantic` 入队，不绕过语义过滤或改变索引规则。它只用于在计时前预置明确的 test namespace。请求与响应正文上限为 4 MiB；响应必须是有效 JSON。未启用时路由不注册。不得在非隔离测试实例或非 `test-*` 命名空间使用。

#### M11 交给 M8 的缓存值线格式（2026-11-11 实现核对）

`Store` / `StoreSemantic` 的 value 是裸 UTF-8 OpenAI `chat.completion` JSON 字节，Content-Type 作为独立参数传递；M11 没有 `kind/content_type/body/frames` 包装，也不将 body 编成 base64。非流式成功响应直接传 `backend.Response.Body`。隔离预置入口的 `response` 是 `json.RawMessage`，也直接传入；该入口不调用上游 `Adapter.Do`，可由外部工具逐条提交确定性答案，通过原 M8 异步语义写入管线生成真实向量。它不是 bulk HTTP 接口，201 仅说明处理与存储调用未报错，不证明条目或异步 profile 已落库；调用方须分页核验最终问题、向量、范围与数量。

`cache.read_only` 默认 false；true 时由 M8 全局禁止缓存写入与命中晋升，查读、缓存键与七项 scope 不变。此时 fixture seed 即使返回201也不能证明发生写入。质量评估应先通过独立可写 gateway 导入并完成 count/readback 核验，再停止导入进程，让只读评估 gateway 读取同一向量集合；held-out 改写、MISS 及缓存晋升不得改变冻结知识库。该模式不新增 M11 路由、请求头或错误码。

流式成功响应在完整 `[DONE]` 后重建一个 `chat.completion`。2026-11-13 答案闭环补正：重建前校验有界原始 SSE 事件，按 SSE 换行合并 data，支持无空格 data、CRLF 和注释；必须是 index=0 的单 choice 普通 assistant 文本，且明确以唯一 `finish_reason=stop` 结束后才收到 `[DONE]`。错误/非法 JSON、重复或歧义字段、不支持的回答字段、其他角色/choice、工具调用、缺失/截断终止或结束后的正文均放弃写缓存和 complete-replay；不再跳过坏帧或合成 stop 作为完成依据。源流仍原样转发当前请求，等待者自行回源。usage-only 尾帧允许；id/model 若重复出现须一致。通过后拼接 `delta.content` / `message.content`，保存单个 assistant message，保留最后非空 id/model、最后非零 created、最后非 null usage JSON；没有正文或收集溢出不写。原始 SSE 严格校验仅在 M8 AnswerGuardEnabled() 为 true 时启用；守卫关闭时保留既有提取兼容语义。非 2xx 响应在所有模式均不写缓存；complete_replay 的请求取消亦不写，live_fanout 仍按独立 producer 生命周期收口。原答案守卫继续独立核对输出合同和可证明数值，不证明任意事实正确性。

缓存流式回放生成一个完整正文的 `chat.completion.chunk` data 事件，再生成带完整空行分隔的 `data: [DONE]`。保留 id/model、usage、正文及首 choice 的 finish_reason；delta.role 固定 assistant，created 使用回放时 Unix 秒。原始 role-only、注释/keepalive、SSE event/id 控制、分片边界和 `[DONE]` 原始字节不进入缓存值，回放时不会逐帧还原；非流式回放仍返回裸完整 JSON。真实 tokenizer 用量不得由合成夹具的 usage 数字推定。

#### 默认关闭的 L3 请求轨迹

`MAAS_GATEWAY_ENABLE_L3_DIAGNOSTICS=1` 显式启用逐请求轨迹；未设置/其它值时不创建轨迹对象、不写轨迹字段。即使启用，也仅当连接对端地址为 loopback 且鉴权后的租户和对外模型都以 `test-` 开头时生效。轨迹随该请求访问日志写入 `l3_diagnostic`，含 `request_id` 与有序 `stages`，不进入客户端 HTTP/SSE 响应。字段不得包含鉴权凭据或完整向量；向量只留维度与摘要。M11 只负责受限启用和关联，判定阶段由 M8 提供；不额外调用 embedding、reranker 或 Qdrant。

### 响应头契约

业务响应（`/v1/chat/completions`）会带上：

| 响应头 | 值 | 语义 |
| --- | --- | --- |
| `X-Request-Id` | 请求 ID | 全链路排查用。**成功与失败都会带**（错误响应也有） |
| `X-Backend-Id` | 实例 ID | 实际服务该请求的实例。仅在上游被调用时设置 |
| `X-Route-Strategy` | 策略名 | 例如 `dynamic` / `weighted_round_robin`。**仅在启用调度器时设置** |
| `X-Cache-Status` | 见下 | 缓存结论 |
| `X-Cache-Outcome` | `STORED_HIT` / `MERGE_WAITER` / `MISS` 等 | 明确区分已有条目回放与等待同键 leader；旧 `X-Cache-Status` 仍保留契约值 `HIT` / `MERGED` |
| `X-Singleflight-Delivery-Mode` | `complete_replay` / `live_fanout` / `fanout_bypassed` | 标记本次缓存/合并响应的交付路径；`complete_replay` 为默认，资源上限导致无法订阅时记录 `fanout_bypassed` |
| `Retry-After` | 秒数（字符串） | 仅在限流拒绝时设置。**取值为 `int(retryAfter.Seconds()) + 1`** |

缓存命中时额外带：

| 响应头 | 语义 |
| --- | --- |
| `X-Cache-Layer` | 命中所在层（`L1` / `L2` / `L3`；`L3` 仅在 enforce 语义命中） |
| `X-Semantic-Query-Ms` | 仅在本次执行 L3 查询时返回的整毫秒耗时；不含提示词、候选或分数，供独立验收器计算查询 P95 |
| `Age` | 该条目的年龄（秒），便于调用方判断新鲜度 |
| `Content-Type` | **原样回放**缓存条目里存的 `Content-Type` |

⚠️ **`X-Cache-Status` 的取值是大小写敏感的**：

| `X-Cache-Status` / 日志 `cache_status` | 含义 |
| --- | --- |
| `HIT` | 命中并回放 |
| `MERGED` | 被 SingleFlight 合并 |
| `MISS` | 未命中且允许写入 |
| `BYPASS` | 门控拒绝，绕过缓存 |
| `DISABLED` | 缓存未启用 |
| `ERROR` | 缓存本身出错 |

Prometheus 的 `cache_status` 标签值与 HTTP 响应头、访问日志保持一致，均为上述大写枚举；`metricsCacheResult` 只负责把内部状态映射到 M2 的受控常量。

`/debug/instances` 每个实例的 `signals.metrics_scrape_success` 是只读派生证据：至少一个后端字段有效、存在成功采样时间、指标可信度大于 0 且没有 stale reason 才为 true。`metrics_scraped_at_unix_ms` 与 `metrics_scrape_age_ms` 专指最近一次至少解析到一个 backend field 的 scrape；它们不共用可能由请求路径刷新的一般 `signal_age_ms`。freshness 的最大年龄门限由实验协议声明。它不把 gateway-local concurrency / request-path TPOT 当作 backend scrape 成功证据。

### 请求头契约

| 请求头 | 作用 |
| --- | --- |
| `Authorization: Bearer <key>`（或 `X-Api-Key`） | 业务密钥 / 管理密钥 |
| `X-Tenant-Id` | 指定租户。**仅当请求来自 `trusted_proxies` 中的地址时才被采信** |
| `X-Cache-Control: no-cache` | 显式绕过缓存（用于「重新生成」） |

### 请求阶段计时访问日志

M3 精确识别的本机 dial 端口/缓冲/句柄耗尽仍返回既有 HTTP 502 并进入请求与尝试失败统计；`upstream_failure_scope=gateway_local` 标明归属。只中立释放在途与租约，不给后端错误率、延迟或熔断投票，也不消耗重试预算跨节点重复 dial。超时、连接拒绝、DNS 和上游 5xx 仍沿用原失败路径。

`routing.log_decisions: false` 不构造完整 `route_decision_evidence` 候选明细；未配置或 true 保留。选中节点的 identity、输出档位与完成校准所需预测标量始终保留，调度、指标及完成观测照常执行。 Blueprint 默认使用此精简模式。AIPerf C64 的请求关联、缓存层、语义观测和回源派发核对使用独立字段。

业务请求访问日志保留同一个 `request_id`，并可附带 `gateway_decision_started_elapsed_ms`、`gateway_decision_completed_elapsed_ms`、`gateway_dispatch_started_elapsed_ms` 与 `gateway_dispatch_attempts_elapsed_ms`。服务曲线候选诊断还可记录每个候选的 `predicted_queue_wait_ms`、`predicted_prefill_ms`、`ttft_budget_ms`、`tpot_budget_ms`、`ttft_slack_ms`、`tpot_slack_ms`、`max_slack_ratio`、`violation_reason`、`service_curve_base_tpot_ms`、`service_curve_amplification`；queue 曲线字段 `queue_prediction_source`、`queue_model_confidence`、`queue_model_samples`、`queue_model_knee_pressure`、`queue_model_slope_ms_per_pressure`、`queue_model_valid` 与可选 `shadow_predicted_queue_wait_ms` 只读复制自 M7。同一响应阶段样本只进入后续决策的窗口，不回写当前请求。`observed_shadow` 的 `predicted_queue_wait_ms` 仍是控制选路的 legacy 预测，`shadow_predicted_queue_wait_ms` 只供对照。其他候选预测值也只读复制自 M7，预测 TPOT = 基准 TPOT × amplification。候选也可包含 `decode_load_comparison`：同一观测快照中的 `backlog_source`、有效模式下的 `backlog_output_units` / `tokens_per_stream`，历史与修正口径各自的 backlog、tokens-per-stream、load、amplification 与 `*_tpot_ms`，以及当前 prompt、预计输出、安全余量、knee 与 slope。默认/`legacy` 的选点仍使用冻结历史占比；`shadow` 只读计算两套值；仅 `output_only` 选择修正口径。它们均为网关本地从请求接收起算的单调 elapsed 毫秒或无单位比率；既有 `first_visible_content_ttft_ms` 也属于网关本地计时。字段只用于访问日志诊断，不加入业务 HTTP 响应。后端阶段由 M13 使用同一 request ID 写入 Mock 日志，客户端阶段由 loadgen 自己计时；报告须分别呈现三套计时，不能跨进程直接相减。

### 有界请求标量观测（2026-11-03）

scalar 的生效条件为 `metrics.latency_phases.enabled OR routing.capacity_observer.enabled`。
两者均 OFF 时不创建 scalar、不挂其 httptrace、不输出 gateway_observation。
capacity-only 会启用整个既有有界 scalar 及 capacity 扩展，不自动开启 phaseStats、
handler_enter_unix_ns、M8 SemanticInput.Observer 或完整 log_decisions。
普通已鉴权 tenant/model 可观察无正文数值；完整 SemanticTrace 的原 loopback/test-* 限制不变。

仅 latency_phases 开启时，既有 request access log 增加 `handler_enter_unix_ns`，直接取 handler 原有 `start := time.Now()` 的 UnixNano，不从日志时间或 Accept 字段推算。`gateway_observation` 是不可变快照：

- `v:1`；`attempts` 最多 `maxRetries+1` 项，每项含 `adapter_dispatch`、`wrote_request_first`、`wrote_request_last`、`wrote_request_count`、`write_errors`。dispatch 表示调用 Adapter.Do 前取样，绝不表示已写上游；WroteRequest 表示 HTTP transport 一次写请求尝试完成回调（可能有错误/内部重试），公有 HTTPAdapter 黑盒测试验证 context trace 传播。未回调时端点为 null，count=0 不证明没有实际写出。
- `upstream_first_visible` 复用已有完整 SSE 可见 content 事件的实际时刻，排除 role-only/usage/[DONE]，不是原始首 body 字节；`downstream_first_visible_flush_return` 表示对应 Flush 已返回，不能证明客户端接收。live subscriber 以自身真实写出后的时刻记录，producer 向 journal 的 Flush 不冒充客户端 Flush。
- `response_terminal` 是已测终结写出/Flush 返回，`response_terminal_kind` 为 `nonstream_write_return` / `cache_response_write_return` / `sse_done_flush_return` / `live_sse_done_flush_return`；表示调用返回而非成功交付。缺少该见证时为 null/空枚举，不能用错误响应已记录推断终结写出时刻。`handler_finalize` 在公共 logAccess 入口另行取样，包含此前 drain/缓存等工作，既非网络 EOF 也非 handler 返回时刻。

所有事件对象为 `{unix_ns,elapsed_ns}`：epoch 直接取该事件实际 `time.Time`，duration 使用同进程单调时钟减 handler start，真测零保留 0、缺事件为 null。非流式不伪造可见首内容；cache replay 只提供已见证的返回事件、不伪造 upstream/可见 Flush。两进程 epoch 差只能作有符号、受墙钟误差影响的辅助观测；不使用总体 P99 相减或 epoch 投影。

M11 仅在 `metrics.latency_phases.enabled` 开启时为 `SemanticInput.Observer` 提供请求独立的 `cache.SemanticObserver`，在 `LookupSemantic` 返回后将不可变 `SemanticLookupResult.Observation` 写入 `semantic_observation`，字段、固定枚举、各段 wait/work 与共享任务来源详见 M8 `cache.md`。nil 快照缺席；不启用完整 trace、不新增 HTTP 头、不改 payload、缓存/路由判定或取消预算。共享依赖与请求等待可重叠，不能相加冒充独占阶段。

candidate14 仅扩展 M8 所有的有界 workflow/pool 标量及实际 slot hold 统计，具体 JSON 字段和单位以 M8 `cache.md` 为准。M11 不筛除新公开字段，也不重建或归零查询结果：非流式直接将完整 `semanticLookup` 传给 `StoreSemantic`，流式将同一结果随 `streamCacheCtx` 传入完整响应收尾。因此原不可变 `Observation` marker 可用于 M8 在请求所属的 speculative/profile 任务上显式继承 observer bool，无需新增 M11/M12 开关；无 marker 的 profile 不计时，不得变为实例 sticky 开关或在日志快照后回写。新增 request 字段仍只在非 nil `semantic_observation` 内可见；M8 Stats 经既有业务密钥鉴权的 `GET /debug/cache` 原样序列化，其覆盖面必须标明 `observer_workers_only`，不能冒充所有请求/后台任务或完整池生命周期。固定有界字段仍会增加单条 access JSON 与 debug Stats 字节数；M8 当前报告 Go snapshot struct 实测 504 B（不等于 JSON 大小），本轮单个 `semantic_observation` JSON 设计上界为 1536 B，须由 M8 freeze 实测证明，M11 此处不宣称大小验收已通过。该设计上界不改变既有窗口、日志总量或准入额度保护；不把缺测填零或把计数差推成完整生命周期。

额外存储仅请求内固定事件和最多两条尝试；无每 token 时间序列、全局 map 或新增日志行。transport 回调只改独立加锁记录；live producer/subscriber 的标量记录加锁。logAccess 复制数值快照后移除私有指针，迟到回调不能修改已经输出的日志；取消不为等待观测而延长请求。

### 请求级 TTFT/TPOT 分段归因（2026-10-29）

`metrics.latency_phases.enabled` 打开后，网关为每条请求记录一条**分段时间线**，并在访问日志里给出 `phase_segments`（各段毫秒数），`GET /debug/latency-phases` 给出聚合视图。缺省关闭：关闭时不分配样本缓冲，请求路径上不产生额外计时，行为逐位不变。

**口径（全部在网关进程内用单调时钟测量，禁止跨进程相减）**：

TTFT 的**可加**构成（自请求进入 handler 起算）：`gateway_auth`（鉴权+限流）、`gateway_parse`（读体+解析+校验）、`cache_exact`（L1/L2 精确查询）、`cache_semantic`（L3 语义查询）、`queue_wait`（网关排队）、`dispatch`（选点完成→发出上游，**已扣除重试段**）、`retry`（失败尝试耗时）、`upstream_headers`（发出上游→收到上游响应头）、`first_token`（上游响应头→首个可见内容）。

`upstream_headers` 的**内部**构成（子段，不与顶层相加）：`conn_wait`（连接池等待）、`backend_queue` 与 `prefill`（上游自报，仅回传阶段计时的上游可得）、`upstream_other`（余量）。

TPOT 侧是**解码窗口**（首可见内容→末可见内容）的内部量，不做可加分解：`batch_wait`（间隙显著大于自身中位间隔的部分，判据是"等 batch 轮转"）、`prefill_interference`（解码窗口与同实例其它请求 TTFT 窗口的重叠，判据是"被 prefill 插队"）。两者是**代理量**，只能横向比较，不是上游内部耗时。

**未观测到的段一律缺席，不以 0 充数**。真实上游不回传阶段计时时 `prefill`/`backend_queue` 就是未观测；填 0 会让"prefill 占多少"永远得到"占 0%"这个假答案。聚合视图给出 `coverage_ratio`（已计入部分占实测值的比例），覆盖不足时占比不可单独定论。

拖尾倍率是**每 token 值**与该实例 TPOT 基线之比（分子分母同量纲）；拿解码窗口除以每 token 基线会把输出长度混进"慢"的判断，因此不采用。

### 服务曲线 TPOT 训练契约

训练契约标识为 `completed_generation_v2`。只有完整结束的流式请求（读到上游 `[DONE]`）可以训练；缓存回放/合并、取消、不完整流和非流式响应均不可用，不写入服务曲线窗口。训练输出计量保留来源与单位：真实后端 llama.cpp 使用 `response.timings.predicted_n`（输出 Token 数）与 `predicted_per_token_ms`（实测毫秒/解码 step），按官方 N−1 decode step 定义；只有 `timings` 缺失时仍不可训练，除非该适配器另有明确计时契约。Mock 可选的 `response.mock_diagnostic` 是独立格式，必须满足 `contract=mock_decode_v1`、`generation_complete=true`、`output_work_unit=mock_output_work_unit`，且其实际工作单位数须与 `usage.completion_tokens` 一致；Mock 实测窗口含首个模拟工作步骤，按 N 个 Mock 工作单位折算。该样本单位为 `mock_output_work_unit`，不得称为模型 Token 或跨 Mock/真实后端合并比较。

llama.cpp 官方源码把 `predicted_ms` 映射到 `t_gen_ms`：起点是 prompt 处理结束、终点是生成结束，单位毫秒；注释明确首个输出 Token 来自 prompt 最后一次 logits，不计作 decode step，因此 `predicted_n=N` 的 `predicted_per_token_ms` 使用 `N−1` 个解码 step。字段序列化来自同一 `server_slot_stats::to_json()`，流式会在终止结果事件出现、非流式会在完整 JSON 响应出现；物理计量定义相同。网关此版本只从完整 SSE 完成路径训练，非流式仍不可用。参考：llama.cpp 官方 timing 定义、官方响应字段序列化 与 官方 `timings_per_token` 选项说明。网关只对这组字段做一致性校验，不从字段名推断未知后端。`usage` 缺失时，llama.cpp `predicted_n` 可作为输出计数；两者都缺失、计数不符或字段无效均不可用。格式识别按 SSE 完整事件聚合，支持多行 data、LF/CRLF 与任意传输分块。契约变更时旧窗口须随进程重启清空；服务曲线窗口不持久化。

### 租户身份的取值优先级

`principalFromRequest` 的优先级（**顺序本身就是安全设计**）：

1. 配置里的 `key_tenants` 映射 —— 显式、可审计，生产正路；
2. **仅当请求来自可信代理时**才采信 `X-Tenant-Id`；
3. 否则用**密钥哈希**派生（不同密钥天然隔离，且不可伪造）；
4. 匿名模式 → `anonymous`。

```go
type Principal struct {
    TenantID string // 缓存隔离与限流的维度，不可由调用方直接指定
    KeyID    string // 身份来源标识（密钥哈希或 "anonymous"）
    Source   string // key_map | trusted_proxy | key_hash | anonymous
}
```

`Source` 单独记录的理由是排障：当「某个租户的缓存命中率异常」时，第一件要确认的就是这个租户标识到底是谁给的。

**安全语义**：调用方**不能**自行声明租户。不可信来源的 `X-Tenant-Id` 会被忽略（`TestPrincipalIgnoresSpoofedTenantHeader` 守着）。这防的是「伪造成别人的租户去读别人的缓存」。

### 鉴权

| 方法 | 语义 |
| --- | --- |
| `authorize(r) *APIError` | 业务接口鉴权。`api_keys` 命中即可；`allow_anonymous` 时放行 |
| `authorizeAdmin(r) *APIError` | 管理接口鉴权。用 `admin_api_keys`；**默认不回落业务密钥** |

`GET /debug/cache` 实际调用 `authorize`，只认业务 `api_keys`（或原有匿名条件），不是 `authorizeAdmin`。仅列在 `admin_api_keys` 的管理密钥不会自动成为业务密钥，调用该 GET 会返回 401 / `invalid_api_key`；不能据此放宽白名单或开启 admin fallback。只有 `POST /debug/cache?action=reset` 走 `authorizeAdmin`：有效业务密钥不具备该管理权限时返回 403 / `admin_forbidden`，有效管理密钥可执行 reset。只读 Stats 采集使用业务凭据，reset 保持管理凭据；两者不能互换。

**管理密钥与业务密钥必须分离**：`/admin/*` 能改模型拓扑。若与业务密钥共用白名单，任何能调推理接口的业务方都能改路由。

| 情况 | 结果 |
| --- | --- |
| 未配置任何 `admin_api_keys` 且 `allow_admin_with_api_key == false` | `ErrAdminDisabled` → 403，`code: admin_not_configured` |
| 密钥不在 `admin_api_keys` 且未开回落 | `ErrAdminForbidden` → 403，`code: admin_forbidden` |

`allow_admin_with_api_key` 默认 `false` 是刻意的：**默认放行等于把权限提升藏进默认值里**。

### 错误码契约

响应体是 OpenAI 约定的 `{"error": {...}}`：

```go
type APIError struct {
    Message string `json:"message"`
    Type    string `json:"type"`
    Param   string `json:"param,omitempty"`
    Code    string `json:"code,omitempty"`
}
```

| `type` | HTTP 状态 | 何时用 |
| --- | --- | --- |
| `invalid_request_error` | 400 | 请求体非法 |
| `authentication_error` | 401 | 缺密钥 / 密钥无效 |
| `permission_error` | 403 | 管理接口不可用或无权 |
| `not_found_error` | 404 | 模型不存在 |
| `rate_limit_error` | 429 | **某个客户端**超额 |
| `overloaded_error` | 503 | **服务整体过载**（后端容量不足） |
| `timeout_error` | 504 | 上游超时 |
| `upstream_error` | 502 | 上游失败 / 不可达 |
| `api_error` | 500 | 网关内部错误 |
| （其它） | 500 | 兜底 |

`rate_limit_error` 与 `overloaded_error` 必须分开：两者的处置方式不同——**限流要调客户端的配额，过载要扩容或降载**。混在一起会让容量告警失去意义。

错误构造器（调用方与测试依赖这些 `code` 值）：

| 构造器 | `type` | `code` |
| --- | --- | --- |
| `ErrMissingAPIKey()` | `authentication_error` | `missing_api_key` |
| `ErrInvalidAPIKey()` | `authentication_error` | `invalid_api_key` |
| `ErrModelNotFound(model)` | `not_found_error` | `model_not_found` |
| `ErrNoAvailableBackend(model)` | `upstream_error` | `no_available_backend` |
| `ErrBackendOverloaded(model)` | `overloaded_error` | `backend_overloaded` |
| `ErrGatewayQueueFull(model)` | `rate_limit_error` | `rate_limit_exceeded`（**复用既有 code**） |
| `ErrQueueWaitTimeout(model, waited)` | `overloaded_error` | `backend_overloaded`（**复用既有 code**） |
| `ErrAdminDisabled()` | `permission_error` | `admin_not_configured` |
| `ErrAdminForbidden()` | `permission_error` | `admin_forbidden` |
| `ErrBadJSON(detail)` | `invalid_request_error` | `invalid_json` |
| `ErrMissingParam(param)` | `invalid_request_error` | `missing_required_parameter` |
| `ErrUnsupportedParam(param, detail)` | `invalid_request_error` | `unsupported_value` |
| `ErrBodyTooLarge(limit)` | `invalid_request_error` | `request_too_large` |
| `ErrUpstreamFailed(status, detail)` | `upstream_error` | `upstream_error` |
| `ErrUpstreamUnreachable(endpoint, detail)` | `upstream_error` | `upstream_unreachable` |
| `ErrGatewayInternal(detail)` | `api_error` | `internal_error` |

`WriteError(w, err)` 写出错误响应。⚠️ **调用方必须保证在此之前没有写过响应体**，否则会污染流式输出。

`ErrNoAvailableBackend`（502）与 `ErrBackendOverloaded`（503）的区分直接对应 M7 的 `ErrNoEndpoint` 与 `ErrAllAtCapacity`：

| M7 错误 | M11 映射 | 含义 |
| --- | --- | --- |
| `ErrNoEndpoint` | `ErrNoAvailableBackend` → 502 | 后端坏了 |
| `ErrAllAtCapacity` | `ErrBackendOverloaded` → 503 | 系统没坏，是过载 |

### 网关排队与背压的编排（第 6 项方案）

M11 是**编排方**：队列算法在 M7，接入层只负责"在什么条件下排队、拿到什么结果时返回哪个状态码"。

`handleChatCompletions` 的选点段在 `Pick` 返回 `ErrAllAtCapacity` 时调用 `awaitRedispatch`：

```text
Pick 成功                    → 直接发送（不进队列，与改动前逐位一致）
Pick 返回 ErrAllAtCapacity   → awaitRedispatch（队列未启用时原样返回该错误）
  ├─ 队列已满                → ErrQueueFull          → 429 + Retry-After: 1
  ├─ 等待超过上限            → errQueueWaitTimeout   → 503 + Retry-After: 1
  ├─ 复检次数用尽            → errQueueWaitTimeout   → 503 + Retry-After: 1（原因见 queue_capacity_reason）
  ├─ 队列关闭中              → ErrQueueClosed        → 503
  ├─ 排队期间客户端离开      → ctx.Err()              → 499（terminal=client_canceled）
  ├─ 队列内原子复检成功      → 交付**新 Lease**，按正常路径发送
  └─ 复检返回其它错误        → 由 M7 归入容量原因后按上面映射
```

**第 6 步修订（2026-09-27）：`awaitRedispatch` 只入队一次。** 它现在调用一次
`Scheduler.EnqueueInput(ctx, class, inputTokens, model, body)`，由调度器准备队列前缀提示并调用既有的
`Scheduler.Pick`——**放行与"原子复检 + 选点 + 租约"是同一步**，
因此不存在"被放行又失败 ⇒ 重新入队"的回路：

| 事实 | 改造前 | 改造后 |
| --- | --- | --- |
| 入队次数 | 每次被放行失败就重新入队 | **1 次**，拿到返回值即终态 |
| `queue_reentries` | 随等待时长线性增长 | **恒为 0 或 1** |
| `Pick` 调用次数 | 随等待时长增长 | `<= 1 + routing.queue.max_redispatch_attempts` |
| 放行是否检查容量 | 不检查（放行后由调用方再 `Pick`） | **放行前替等待者原子复检**，成功才交付租约 |
| 503 的可归因性 | 只有 `queue_reject=wait_timeout` | 追加 `queue_capacity_reason`（M7 的准入维度） |

**容量释放事件由本模块发布**：`Server.releaseWork` 在 M4 的 `WorkTicket.Finish`
**之后紧接着**调用 `Scheduler.NotifyCapacityRelease(instanceID, class)`；
顺序是共享契约（capacity-release）：先减可见计数、再唤醒。释放同时发生在
M7 的 `Lease.Commit` / `Lease.Cancel` 上（那条路径由 M7 自己发布）。

**429 与 503 的分工**：队列满 = 请求根本没进队列（限流，退避可恢复）；排队超时 = 请求排了队但后端确实腾不出容量（过载，要扩容或降载）。`Retry-After` 两种情况都给 `1`。

**`code` 取值不变**：两个新构造器复用既有的 `rate_limit_exceeded` 与 `backend_overloaded`——错误码 `code` 的取值集合是 M11 的对外契约（`tests/contract_openai_sdk.py` 与下游脚本依赖它），新增取值会让"未知 code"变成下游的一个分支。区分"租户限流（M10）"与"网关队列满（M7）"靠 message 与访问日志字段：前者带 `rate_limit_dimension`（M10 的维度），后者带 `rate_limit_dimension: gateway_queue` 与 `queue_reject: queue_full`。

**这里的"重新选点"不是重试**，两者必须分清：

| | 触发时机 | 是否已发给后端 | 受"首 Token 后不重试"约束 |
| --- | --- | --- | --- |
| 队列内重新选点（本项） | `Pick` 失败之后 | **否**（一个字节都没发） | 无关（本来就没在首 Token 之后） |
| 跨节点重试（既有） | 上游明确失败之后 | 是（但响应体尚未写给客户端） | 是，且已满足：重试边界划在"发出请求 → 收到响应头"这一段 |

**日志字段**（全部为**新增**字段，未改动既有字段名或含义）：

| 字段 | 含义 |
| --- | --- |
| `queue_wait_ms` | 本次在网关队列里的总等待时长（毫秒） |
| `queue_class` | 本次的输出档位名（`short`/`medium`/`long`/`xlong`） |
| `queue_lane` | 队列档位（`short`/`long`） |
| `queue_reentries` | 入队后是否发生过重新派发（**恒为 0 或 1**；第 6 步起语义由"重新入队次数"改为"是否重新派发"——因为新路径上入队只有一次，"重新入队"这件事在结构上不可能发生） |
| `queue_reject` | 拒绝原因：`queue_full` / `wait_timeout` / `closed` / `client_canceled`（**取值集合不变**） |
| `queue_pick_calls` | 本次请求一共调了几次 `Pick`（第 6 步新增）：恒为 `1 + queue_redispatch_attempts` |
| `queue_redispatch_attempts` | 队列内执行的"原子复检 + 选点"次数（第 6 步新增），不超过 `routing.queue.max_redispatch_attempts` |
| `queue_capacity_reason` | 503 的**明确容量原因**（第 6 步新增，M7 的 `FilterReason`，如 `已达并发上限` / `实例准入容量预算已满`） |
| `queue_capacity_admission_reason` | 同一原因的稳定枚举形态（第 6 步新增）：`admission_request_budget` / `admission_token_budget` / `admission_decode_slots` / `admission_token_rate` |

> **`queue_capacity_admission_reason` 是精确原因，M2 标签是粗粒度族。** 两个面必须一起读：
>
> - `queue_capacity_admission_reason` / `queue_capacity_reason` 回答"**这一次**被哪一维预算挡住"（请求数 / Token 工作量 / 解码槽位 / Token 速率），是**精确口径**；
> - `queue_rejected_total{reason}` 与 `backend_rejected_total{reason}` 是 **M2 的粗粒度族**，其取值集合是 Grafana 看板依赖的既有时间序列，**一个字都不许改**。
>
> **已知口径折衷（上级裁决，登记在案）**：当**全局** Token 工作量预算（`routing.overload.token_budget_per_instance`）作为绑定约束时，M2 侧**继续报 `ReasonConcurrency`**（保持序列连续），精确原因只能从上面的访问日志字段读取。**不要**为了"让标签更精确"去改 M2 的既有取值。

**首 Token 之后不得重试、不得写错误响应**这条约束**不变**：`awaitRedispatch` 只在选点阶段（还没有任何响应体字节、也还没有调用上游）执行。整个队列等待路径都在"写首字节之前"。

**未使用 hedging**：网关**没有**对多个后端同时发送请求的实现（全仓 `grep -i hedg` 无匹配），因此不存在"同一请求同时打向两个实例、让两边都进入 decode 竞争"的情形。本项方案明确要求不使用它，这条性质由 `TestNoHedgingSingleUpstreamCall` 守着（见 `internal/api/queue_test.go`）——它断言的不是调用次数，而是**两次上游调用的时间区间不重叠**：只看次数无法区分"先失败再重试"与"同时打两份"。

### 前缀亲和的日志字段（第 5 项方案）

M11 在 `recordDecisionMetrics` 里把**选中实例**的亲和分层明细写进访问日志。这些字段与 M2 的 `affinity_*` 指标一起，构成"把前缀命中收益与 TPOT 过载保护分开呈现"的观测面：**指标回答"整体发生了多少次"，日志回答"这一次为什么被削"**。

| 字段 | 含义 |
| --- | --- |
| `affinity_prefix_raw` | **前缀命中收益的强度**：未经任何缩放的原始亲和度（0~1）。为 0 表示该请求没有可共享前缀，其余字段不写 |
| `affinity_gate` | 负载门控系数：实例整体忙不忙（GPU / 队列 / 并发占比 / 错误率） |
| `affinity_override_factor` | **TPOT 过载保护系数**（0~1）：实例 decode 压力相对集群中位数的倍数带来的缩放。未启用时恒为 1 |
| `affinity_override_mode` | 覆盖判定模式：`off` / `keep` / `reduce` / `break` / `overload` / `no_signal` |
| `affinity_effective` | 最终生效值 = `raw × gate × override` |
| `affinity_decode_pressure_ms` | 该实例的 decode 压力（毫秒）= `effective_tokens_inflight × TPOT`。仅在算得出来时写入 |
| `affinity_cluster_pressure_ms` | 本次判定使用的集群中位数（毫秒）。与上一个字段一起回答"是它自己积压（分子大）还是集群基准被抬高（分母大）" |

**为什么必须分开记录**：亲和收益下降时，只看 `affinity_effective` 无法判断是"实例整体忙"（该扩容）还是"decode 压力相对偏高"（该削峰或换实例）——两者的处置方式完全不同，而两种机制的削减量混在一起会互相抵消。**全部为新增字段，未改动任何既有日志字段名或含义。**

### 容量感知、网关准入与按档公平调度的接入侧（改造 1 / 2 / 3）

M11 在这一轮里只做三件事：把 M7 的三个新配置段交给调度器（装配由 M12 完成）、把新的打分依据暴露到诊断接口、把两个计量缺陷修掉。**没有新增 HTTP 路由，没有改任何既有响应头名或错误码 `code` 值。**

**诊断接口 `/debug/instances?explain=<model>`（纯新增字段，未改动任何既有字段名或含义）**

每个候选新增 11 个字段：

| 字段 | 含义 |
| --- | --- |
| `capacity_work` | 本次打分的分子 `work`（`running + queue_weight × waiting + token_weight × inflight_tokens / target_tokens`） |
| `capacity_work_running` | `work` 里"正在跑的请求"那一项 |
| `capacity_work_waiting` | `work` 里"等待中请求"那一项（加权后的值） |
| `capacity_work_tokens` | `work` 里"在途 Token 折算成等价请求数"那一项 |
| `capacity_tokens_per_second` | 该实例的实时输出吞吐（Token/秒），即公式的分母 |
| `capacity_source` | 吞吐的来源：`fresh`（本次有新样本）/ `last`（**本次没有新样本、沿用上一次有效值**）/ `cluster`（集群中位数兜底）/ `min`（配置下界兜底）。只看数字无法区分这四者 |
| `capacity_stale` | 沿用的值是否已超过 `throughput_ttl_ms` 的保鲜期 |
| `waiting_requests_source` | "等待中请求数"的来源：后端自报队列深度，还是网关侧的 `Concurrency − ActiveDecode` 回退口径 |
| `kv_pressure_penalty` | KV 压力的**软**惩罚系数（无 KV 信号时精确为 1.0） |
| `kv_pressure_ratio` | KV 使用率（0~1） |
| `kv_pressure_valid` | KV 信号是否有效（无效时软惩罚为 1.0、硬过滤整条跳过） |

顶层新增三个对象：

| 对象 | 形状 |
| --- | --- |
| `capacity` | 调度器未启用时 `{"enabled": false}`；调度器在但策略不是 `capacity_aware` 时 `{"enabled": false, "strategy": <策略名>, "note": "..."}`；启用时 `{"enabled": true, "tokens_per_second": {...}, "source": {...}, "queue_weight": ..., "token_weight": ..., "target_tokens": ..., "kv_hard_threshold": ..., "kv_exit_threshold": ..., "tie_epsilon": ...}` |
| `admission` | 调度器未启用或本项未启用时 `{"enabled": false}`；启用时 `{"enabled": true, "fallback": ..., "default": {三项预算}, "instances": {"<实例 ID>": {"waiting_requests", "inflight_tokens", "decode_streams", "max_waiting", "max_tokens", "max_streams", "queue_gate_closed", "cap_gate_closed"}}}`。`*_gate_closed` 是两道门在该时刻的开合状态——"为什么这台被挡了"必须能直接从接口读出来 |
| `fair_share` | 未启用时 `{"enabled": false}`；启用时 `{"enabled": true, "deficit": {"<实例 × 档位>": 赤字}, "granted": {"<实例 × 档位>": 累计派发次数}}`。`granted` 是"ON 面与 OFF 面的请求构成是否一致"最直接的证据 |

**访问日志（纯新增字段）**

| 字段 | 含义 |
| --- | --- |
| `decode_ms` | **纯解码**时长（毫秒，首 Token → 末 Token）。⚠️ **它就是这个窗口本身，内部再无任何排队扣除**——`GenMS` 由首/末 Token 两个时刻直接相减得到，而排队发生在首 Token **之前**，从来不在它里面；曾有的 `decodeMS = GenMS − QueueWaitMS` 是把排队扣了两次（缺陷 **D12**，见总纲「已知契约偏差」） |
| `tpot_pure_ms` | **纯解码** TPOT（毫秒/输出 Token） |
| `delivery_complete` | 缓存回放时若响应体写入失败或短写，记为 `false` 并同时保留 `error`；HTTP 头已提交时 `status` 仍表示已发送的状态码。**例外（live fanout 不完整交付）**：响应头已提交后上游流断裂或写帧失败一律记 `status=502`（线上码仍是已提交的 200）——`status` 是「语义状态码」，`/metrics` 的 `routecache_requests_total{status}` 据此才能把不完整交付与成功区分开；客户端取消（499）不受影响 |

缓存命中的首次成功响应体写入时延记录到既有 `ttft_seconds`：标签为 `backend_id="cache"`、`cache_status="HIT"`。它描述缓存回放首字节时延，不表示后端实例 TTFT；网关 cache-hit 路径不设置响应头 `X-Backend-Id`。

**只在算得出来时写入**：输出 Token 数 > 1 且纯解码窗口为正（`GenMS > 0`，即"末 Token 时刻 − 首 Token 时刻"）。算不出来时**字段不存在**，而不是写 0——写 0 会把"测不出来"混进"解码耗时为零"，与 `parseUsage` 拒绝把解析失败当成 0 是同一条约定。**既有字段一字未改**：`tpot_ms`、`queue_wait_ms` 的名字与数值语义不变（见下面「两个口径的关系」——`QueueWaitMS` **不再**参与 `tpot_pure_ms` 的运算，它是独立的事实字段）。

**两个计量缺陷的修复**

| 缺陷 | 修法 |
| --- | --- |
| 网关级拒绝被写进 `backend_rejected_total{instance=<模型名>}`（选点失败的**两处 503 分支**：排队等待超时、`ErrAllAtCapacity`），同一个标签里混装"实例 ID"与"模型名"两种语义 | 两处改为调用 `RecordGatewayGateRejected(model, reason)`（`reason` 取 `backend_overloaded`），于是 `backend_rejected_total` 的 `instance` 标签**只放真实实例 ID** |
| `Pick` 失败与重试路径上的剔除**一条指标都不记**（含 `tryReserve` 的三类预留失败），整类拒绝在 `/metrics` 上不可见，只能去访问日志里读文本 | 新增 `recordRejections(model, dec)` 并在**失败路径**上调用：`Pick` 返回错误且带出 `Decision` 时记录；`internal/api/retry.go` 的 `pickForRetry` 失败时也记录。**`pickForRetry` 的返回签名不变**，改的是它在错误时**同时把 `Decision` 带出来**，让调用方能记录这一次的剔除 |

`recordRejections` 按 `Rejected.Stage` / `Rejected.Gate` 把每条剔除分派到不同指标：

| 判定 | 写入的指标 |
| --- | --- |
| `Stage == reserve`（原子预留失败） | `admission_reserve_rejected_total{instance, reason}` |
| `Gate != ""`（被准入门剔除） | `admission_gate_total{instance, gate, dimension}`，**并且**照旧写 `backend_rejected_total{instance, reason}`——前者回答"是哪道门、哪个维度"，后者回答"这个实例被剔了多少次" |
| 其余（既有硬过滤） | `backend_rejected_total{instance, reason}` |

### 499：客户端取消

`statusClientClosedRequest = 499` 是网关自己定义的非标准状态码。

**499 与 502 必须严格区分**：客户端取消**不是**服务端故障。混在一起会让压测期的错误率指标完全失去参考价值（历史上把一次并发倾斜误判成节点故障，修错方向修了很多轮）。

对 M4 的影响：客户端取消时调用 `inst.OnRequestEndCanceled()` 而不是 `OnRequestEnd(..., failed=true)`——前者**不计失败、不动 EWMA、不触发熔断**。

### 跨节点重试

```go
const maxRetries = 1  // 最多重试 1 次（即总共 2 次尝试）
```

`shouldRetry(attempt, r, attempted, remaining, err, status) error` — 返回非 nil 时附带「为什么不重试」的原因，直接写进访问日志（排查「为什么这次没有重试」时，原因比结果本身更重要）。

| 判定顺序 | 条件 | 结果 |
| --- | --- | --- |
| 1 | `s.retryBudget == nil` | 不重试（重试未启用） |
| 2 | `attempt >= maxRetries` | 不重试（已达上限） |
| 3 | `r.Context().Err() != nil` | 不重试（**客户端已取消**，重试只是白烧一次推理） |
| 4 | `remaining <= 0` | 不重试（没有其它可用实例） |
| 5 | 状态码不可重试 | 不重试 |
| 6 | 预算判定 | 消耗令牌；失败则不重试 |

**顺序不能反**：预算判定会**消耗**令牌。若先扣令牌再发现这次失败本来就不可重试，令牌就被白白吃掉了。

**可重试的状态码只有三种**（`retryableStatus`）：

| 状态码 | 含义 |
| --- | --- |
| 502 Bad Gateway | 后端不可达或返回非法响应 |
| 503 Service Unavailable | 后端过载 / 正在启动 |
| 504 Gateway Timeout | 后端超时 |

**刻意不包含 500**：500 是「请求被处理了但出错了」，换节点重放同一个请求可能产生副作用（对带工具调用的请求尤其如此），而且它通常意味着请求本身触发了后端的某个缺陷，重试只是让另一个实例也踩一遍。

**重试是放大器**：默认只开一次、只覆盖「后端明确表示自己不可用」的失败，并受**令牌桶预算**约束（`retry.budget_ratio` 默认 0.05，即重试不超过正常请求的 5%）。不加限制的话，故障期失败请求集中出现会让发往后端的请求量翻倍，把「一个实例坏了」升级成「整集群过载」。

**流式响应已开始后不重试**（`TestNoRetryAfterStreamingStarts` 守着）——此时响应体已经部分写出，无法回头。

### 缓存编排

2026-11-13 完整回放候选：普通 Join、流式 JoinLive 和 semantic overlapJoin 均传入同次 M8 LookupResult.Input，不由 M11 重造问题或证明。历史条目、并发回填、完成态等待者及远端结果的答案/版本校验由 M8 统一负责；JoinNotApplicable 继续既有回源路径。活跃 live subscription 仍按独立 producer 转发，终态降级的完整结果服从相同守卫。HTTP 路由、响应头与默认开关不变。

| 方法 | 语义 |
| --- | --- |
| `buildLookup(...)` | 组装 M8 的 `KeyInput` 与 `CheckInput` |
| `recordCacheHit(...)` | 回放缓存条目，设置 `X-Cache-Status` / `X-Cache-Layer` / `Age` |
| `storeCacheEntry(...)` | 请求成功后写缓存 |
| `LookupSemantic` / `StoreSemantic` 编排 | 精确未命中后查询 M8 L3；成功回源后异步建立 profile。shadow 绝不回放，失败与预算耗尽一律继续回源 |
| `principalFromRequest(r) Principal` | 见上文租户身份 |
| `fromTrustedProxy(r) bool` | 来源是否在 `trusted_proxies` 里 |

`GET /debug/cache` 透传 M8 的 `Stats`。除分层命中、条目数和淘汰数外，响应中的 `l1_admissions` 与 `l1_rejected` 分别表示自启动或上次 reset 后进入 L1 与被条件准入拒绝的累计次数；它们只用于诊断缓存污染，不影响业务响应头或 OpenAI 兼容响应体。

**缓存流式响应**的处理在 `pipeStream` 内：命中的流式请求会按 SSE 逐条回放缓存内容；未命中时边转发边累积，完成后写入。

### 流式转发的写出粒度（`pipeStream` 的转发循环）

普通 SSE 由请求处理器独占缓冲 reader。正常写出 DONE 后，处理器通过 M3 在同一 reader 上完成有界尾部清理。取消回调和写入失败通过 M3 的 Abort 中断上游正文，回调仅在上下文实际取消时启动。处理器在归还 reader 前等待取消回调和 Response.CleanupDone，随后结算 guard、实例在途和 WorkTicket。无终止事件的 EOF 和其他读错按原有终态结束。

同包 fixture 可通过 `ordinaryLifecycleHooksKey{}` 观察资源交还次序。`BeforeRead` 在处理器读取主循环的每行前执行，`BeforePumpExit` 在正文清理完成后、归还 reader 前执行。`Event` 仅作非阻塞观察。

转发循环**按 SSE 事件**写出，而不是按物理行写出——每个输出增量（`data: ...\n` 加它的结束空行）**一次 `Flush`**。

| 规则 | 语义 |
| --- | --- |
| 数据行 | 读到就立即 `Write` + `Flush`：首 Token 的发出时刻**不受任何合并影响** |
| 结束空行 | 仅当它**已经在读缓冲里**（`reader.Buffered() > 0` 且下一个字节确为空行）时，与数据行合并到**同一次** `Flush`；否则留给下一轮走原本路径 |
| 终止事件 | 非 live-fanout 转发路径在返回前完整结束 `[DONE]` 事件：LF 输入输出 `data: [DONE]\n\n`，CRLF 输入输出 `data: [DONE]\r\n\r\n`；终止标记只输出一次 |
| 绝不为了合并而等待 | 合并判据只用**已到达**的字节。任何"等下一个 chunk 再发"的写法都会把首 Token 推迟一个 TPOT 区间 |
| 绝不把空行推迟到下一次 | 按 SSE 规范，事件在**空行**处才被派发（`openai-python` 的 `SSEDecoder` 即如此）。把空行留到下一次 `Flush` 会让客户端的首 Token 回调延后一个分量，**TTFT 反而变差** |

收益与两条实测坑：

1. **一次增量省一次 `Flush`**（= 一次 `write` 系统调用 + 一个 TCP 段；连接默认 `TCP_NODELAY`，每次 `Write` 立刻出段）。在"后端不出力"的高速对照臂上（Mock `-tpot-ms 0`，256 输出 Token）实测纯解码 TPOT P50 由 `0.118~0.134ms` 降到 `0.076~0.080ms`（**−35%**）、E2E P50 由 `32~37ms` 降到 `22~23ms`（**−31%**），TTFT 无可分辨变化。
   ⚠️ **该收益的边界（不得省略）**：在**真实节奏臂**上（Mock `-base-latency-ms 120 -tpot-ms 4`，N=240×3 轮×2 臂）**TTFT / TPOT / E2E 三项全部无可分辨变化**（TTFT P50 `151.044/151.079/151.023` vs `150.948/151.077/151.010`）。⇒ 上面那组数字是"**传输开销在总时长里的占比**"的产物，**在真实臂上无差异 ⇒ 不作为 TTFT P99 / TPOT P99 判据的贡献**，不得表述为"优化有效"。
   **独立佐证**：由正式面日志重建的 mock-a 纯解码 TPOT 与并发的关系显示，真实臂的 per-token 代价由**后端放大**决定（斜率 **0.03~0.34 ms/并发**），**网关侧写出粒度不在这条链的瓶颈上**。
   另：优化后网关的 decode/E2E 已落在"客户端直连后端"的同一水平（直连臂 TTFT P50 0.611ms / TPOT P50 0.0803ms / decode P50 20.471ms / E2E P50 22.02ms，N=1000）⇒ 这条路径**继续微优化的空间已经很小**。
2. ⚠️ **`bufio.Peek(n)` 在缓冲里少于 `n` 字节时会阻塞读一次上游。** 用 `Peek(2)` 判断空行会制造一个"等下一个 chunk 到达"的阻塞点：实测（Mock `-tpot-ms 4`）TTFT 被推迟**整整一个 TPOT 区间**（+4.4ms），而 E2E 与吞吐**完全不变**——延迟被下一个 chunk 的到达吸收掉了，只看总时长根本看不出来。因此 `Peek` 的 `n` 必须限制在调用前的 `reader.Buffered()` 以内（本仓库用 `min(reader.Buffered(), 2)`）。

本改动**不改变**任何字节序列、事件顺序、响应头或状态码：同一份请求在改动前后的完整 SSE 正文逐字节相同（归一化每请求随机的 `id` / `created` 后比对）。

首可见内容观测按完整 SSE 事件判定：物理行仍立即写出和 Flush，只有收到真正 LF/CRLF 结束空行后，才把该事件的全部 `data:` 按 SSE 规则交给 `sseFrameHasVisibleContent`。普通完整行借用 `ReadBytes` 返回的独立行数据，多数据行再按既有规则拼接。拼接上限沿用 `streamCollector.limit`（当前 1MiB），超限事件保持未知并在下一结束空行重置，后续合法事件仍可观测。主循环读到的空行、已缓冲而合并写出的空行和 DONE 的人工结束空行都进入同一观测器。

`first_visible_ttft_ns/ms`、首 decode 起点取完成可见事件的空行收到时刻，角色帧、注释、空内容及整体无效 JSON 不算可见内容；decode load 快照仍在对应 Flush 后采样。完整事件首行即使是合法 JSON，也不得在后续 `data:` 使整个事件无效时提前记首 Token。此观测不会改变原输出字节、Flush/进度块计数或等待下一 chunk；`ttft_ms` 保留原首 SSE 物理帧兼容口径。

#### 这一节改的是 **TCP 写出粒度**，不是 **chunk 粒度**（两层必须分清）

**实测结论（三层对照，同一批请求体逐字相同，只有 `max_tokens` 变化）**：

| 层 | 量 | 64 / 128 / 192 / 256 / 512 (`max_tokens`) |
| --- | --- | --- |
| (a) Mock 直出（绕过网关） | `data:` 行数 | 66 / 103 / 141 / 178 / 178 |
| (b) 网关 `chunks` 字段 | 见下方警告 | 64 / 96 / 128 / 176 / 176 |
| (c) 客户端经网关实收 | `data:` 行数 | **66 / 103 / 141 / 178 / 178** |
| **网关合并比 (a)/(c)** | — | **1.000（5/5，两种二进制一致）** |

更强的判据：把 (a)、(c) 以及"合并关闭"的孪生二进制三份响应的 `data:` 行序列取出、只归一化每请求随机的
`"id"` / `"created"`，**整段行序列的 SHA256 三者完全相同** ⇒ **转发循环不合并 chunk**。

改掉的只是"一个 SSE 事件要几个 TCP 段"：裸 socket 客户端统计的**到达事件数**（返回 >0 的 `read()` 次数）
在**合并关闭**时 ≈ **2 × 行数**（数据行 + 空行各一次 `Flush`），**合并开启**时 ≈ **行数 + 3**，
与直连后端的模式一致（后端本来就是一次写发出整个事件）。同一份请求在 256 块下的实测：
直连 180 / 经网关（现在）181 / 经网关（合并关闭）359。

> ⚠️ **`chunks` 访问日志字段不是"收到的分片数"。** 流式收尾处它被 `work.Generated()` **覆盖**，
> 而后者是**最后一次按批上报的绝对进度**（`reportProgress` 每 ≥ `routing.progress.chunk_interval`
> 块或 ≥ `routing.progress.interval_ms` 上报一次；M4 的 `Advance` 入参是**绝对值**，
> 见 registry.md 禁止事项 10）。因此当每块耗时 < 31ms 时：
> **`chunks = 16 × floor(真实输出行数 / 16)`**——**下偏且 16 对齐的进度水位**。
> 实测：66→64、103→96、141→128、178→176（放慢到 4ms/块时仍是同样取值）。
> **不得**用它反推"后端吐了多少 token"，也不得用它推断"网关合并了多少块"；要做后者请用
> `_b14\transport\bench\rawread\main.go`（裸 socket，同时给出行数与到达事件数）。
> 另外 Mock 自身的"token 每块"不是常数（实测 1.02 / 1.28 / 1.39 / 1.46），
> 所以"块数 × 常数 = token 数"这类换算本来就不成立。

**粒度与时延是两个问题**：本节的收益是"同样的行、更少的系统调用/段/唤醒"，不是"把行合并在一起"；
且它在真实节奏臂上无差异（见上文第 1 条的边界）。

**数据位置**：`_b14\transport\runs\chunks\{direct,gw,gwnocoal}-<mt>.raw`、`paced-<mt>.raw`；
可复现命令（含"三副本法"单变量消融模板）见 `_b14\TRANSPORT-OPT.md` §A10.4。

### 亲和观察的时机

`observeAffinity(body, instanceID, fields)` **必须在推理成功之后**调用。

若在请求发出时就记录，一次失败的推理也会留下亲和记录，把后续请求引向一个其实没有该缓存的实例——那**比不做亲和更差**，因为请求多绕一次路，却仍然要从零计算整个前缀。

### `affinityProvider`（内部适配器）

把 M9 的目录适配成 M7 的 `AffinityProvider`：

| 方法 | 语义 |
| --- | --- |
| `Affinity(model, instanceID, body) float64` | 返回 0~1 |
| `Observe(body, instanceID)` | 记录观察 |
| `Forget(instanceID) int` / `Prune() int` / `Clear()` / `Stats() prefix.Stats` | 转发给目录 |

**为什么存在这一层**：调度器只需要「给定模型、实例、请求体，返回 0~1 的亲和度」，目录的实现细节（哈希怎么算、TTL 多长、反向索引怎么维护）不应泄露给调度器。这样将来把目录换成别的实现，调度器一行都不用改。

**前缀哈希在每个请求内只算一次**（适配器内部缓存）。原因：调度器会对**每个候选实例**调用一次 `Affinity`，即每请求 N 次（N = 候选数）。若每次都重新规范化并哈希，在候选多、提示词长时开销会明显出现在关键路径上，直接冲击「未命中网关开销 P50 ≤10ms」的指标。

**缓存以请求体本身为比对键**，不是「算过没有」的布尔标志。这点很重要：适配器在并发请求间共享，若只用一个布尔标志，第二个请求会复用第一个请求的哈希，亲和度会完全算错——而且错得隐蔽，表现为「亲和偶尔生效」，极难归因。

**空请求体直接返回空哈希且不写缓存**：诊断接口（`/debug/instances?explain=`）会以 `nil` body 调用打分。若把它算出的「空前缀哈希」写进缓存，紧接着的真实请求就会读到它，导致亲和度全部变成 0——**诊断行为本身破坏了被诊断的系统**。

### 运行时模型管理

| 接口 | 方法 | 语义 |
| --- | --- | --- |
| `/admin/models` | `GET` | 返回当前拓扑快照 |
| `/admin/models` | `POST` | 注册/更新一个模型（body 为 `config.ModelConfig`）。校验 `name`、`endpoints` 非空且 `endpoints[].id`/`url` 非空 |
| `/admin/models` | `DELETE` | 按 `?name=` 摘除模型 |
| `/admin/reload` | `POST` | 从配置文件**声明式**热加载 |

**关键语义：POST 与 DELETE 只在当前进程内生效（`"persisted": false`）。** 重启后丢失。需要持久化请写入配置文件后调用 `/admin/reload`。

JSON 适配：当前 `config.ModelConfig`/`EndpointConfig` 只有 YAML tags，POST 解码不会自动识别带下划线的 YAML 键。客户端须发送 Go JSON 字段名，例如 `Name`、`BackendModel`、`CacheRevision`、`MaxContext`、`Endpoints` 以及端点的 `ID`、`URL`、`Weight`、`MetricsAdapter`；不要将 YAML 的 `backend_model/cache_revision/metrics_adapter` 直接当 POST 字段。`Name/Endpoints/ID/URL` 的不区分大小写匹配不能证明其他字段已生效。此处记录既有实际行为，不改冻结配置或 POST 语义。

GET 响应为 `{ok:true,models:[{name,backend_model,cache_revision,max_context,endpoints:[{id,url,weight,healthy,...}]}]}` 的 snake_case 快照；每模型 `cache_revision` 用于核对配置声明值。空值仍遵循原有内部回退规则，不等于凭空生成新版本。回归用实际 `config.ModelConfig` JSON 编解码再经 POST/GET 验证，不能仅用模拟服务自己定义的错误字段契约。

这是刻意的设计：内核与配置分离，声明式 reload 是权威来源。**声明式 reload 会移除配置文件里没有的模型与实例**——这样「回滚一次错误变更」只需恢复文件再 reload，不需要精确记住改过什么。

缓存版本切换是模型拓扑的一部分：`POST /admin/models` 更新某模型的 `cache_revision`，或 `/admin/reload` 发现其变化时，M11 必须先调用 M8 激活新版本围栏，再原子替换配置视图；模型删除时调用 `RetireModel`。这保证旧请求晚完成不会回填新版本缓存。回滚时把 `cache_revision` 恢复为目标版本再 reload；旧 L2 命名空间仍在 TTL 内时可直接复用，且新旧在途请求均受围栏约束。

**在途请求不受影响**：摘除实例只是让它不再被新调度选中，已发出的请求继续跑完。

`mutateConfig(fn)` **必须复制而不是就地改**：`cfg` 是 `atomic.Pointer`，可能仍有并发的读取者持有旧指针。就地修改会让那些请求看到一半新一半旧的状态。

### `StatsCollector`

| 接口 | 语义 |
| --- | --- |
| `NewStatsCollector(s *Server, reg *registry.Registry, interval time.Duration) *StatsCollector` | 构造 |
| `(StatsCollector) Run(ctx context.Context)` | **阻塞**，周期把 M4 的实例快照推给 M2 |

启动时**立即先同步一次**（不等第一个 tick）。

`syncInstances` 把 M4 的 `Signals` 转成 `metrics.InstanceSnapshot`。它同时推送 decode 负载的五个信号（`instance_ewma_tpot_seconds` / `instance_decode_queue_depth` / `instance_decoding_tokens` / `instance_long_request_ratio` / `instance_kv_cache_usage_ratio`），**有效性判定在 M11 完成**：

| 指标 | 有效性依据 | 单位换算 |
| --- | --- | --- |
| `EWMATPOT` | `Signals.EWMATPOTSamples > 0`（来自请求路径，与 `/metrics` 抓取成败无关） | 毫秒 → **秒**（`/1000`），与 `EWMATTFT` 同口径 |
| `DecodeQueue` | `Signals.DecodeQueueDepthVal`（M4 的有效位） | — |
| `DecodingTokens` | `Signals.DecodingTokensVal` | — |
| `LongRequestRatio` | `Signals.LongRequestSamples > 0`（来自请求路径） | — |
| `KVCacheUsage` | `Signals.KVCacheUsageVal` | — |

有效位为 false 时**不写入**对应 Gauge（保留上次的值），而不是写 0——语义与既有的 `GPUValid` 完全一致。

### 剩余 Token 工作量的上报（M11 → M4）

调度对象从「实例当前分数」升级为「剩余 Token 工作量与预计完成时间」之后，M11 承担**观测者**的角色：它是唯一知道"请求进行到哪一步"的模块。

**生命周期（顺序不可颠倒）**：

```go
view, dec, lease, err := s.sched.Pick(req.Model, body)
...
defer func() { lease.Cancel() }()          // 任何提前返回都释放预留
var work *registry.WorkTicket
defer func() { if work != nil { work.Finish() } }()  // 闭包读最新值；Finish 幂等

// 每次尝试（重试会换实例）：
if work != nil { work.Finish(); work = nil }   // 上一次失败尝试的工作量先归还
inst.OnRequestStart()
work = inst.BeginWork(dec.RequiredTokens)      // 与 M7 预占**同一个数**
lease.Commit()                                 // 预留移交
```

| 环节 | 调用 | 说明 |
| --- | --- | --- |
| 登记 | `inst.BeginWork(dec.RequiredTokens)` | 工作量取自 `Decision.RequiredTokens`，与 M7 准入时做 Token 预算预占的值一致。两边各算一遍会让"预占了 1200、实际登记 1000"这类偏移悄悄积累 |
| 首 Token | `work.StartDecode()` | `ActiveDecode++` 并开始 TPOT 采样 |
| 进度 | `work.Advance(progressChunks)` | 每个 `routing.progress.chunk_interval` 个输出增量块，或每 `interval_ms` 毫秒（**取先到者**）更新一次 |
| 收尾 | `work.Finish()` | **正常结束、上游失败、客户端断开都必须调用**（defer 兜底） |

**进度单位是「输出增量块」**（SSE 的 `data:` 行，排除空行与 `[DONE]`）。OpenAI 兼容实现每个 chunk 携带一个 token 的增量文本，因此块数与 token 数在量级上一致，但网关**不做流式分词**——那会给每个请求叠加毫秒级开销，直接冲击 KPI-04。这个口径把 role 首块与 finish_reason 尾块也计入了，因此是**略微偏大的上界**；它用于区间 TPOT（比值）与进度扣减，对常数偏移不敏感。**不得把它对外宣称成精确 token 数。**

**prefill 样本**：本轮阶段遥测合同下，M11 仅在流式请求完整成功、Mock 阶段头有效且 M6 `Decision.PromptTokens > 0` 时，于收尾调用 `inst.OnPrefillSample(alpha, stagePrefillMS, decision.PromptTokens)`。入参是响应头中单独测得的纯 Prefill 墙钟毫秒；客户端首字总耗时、减法推算值和非流式总耗时都不得训练 Prefill。阶段头缺失、失败、取消、不完整或输入估算为零时不调用，不填零；请求结束后的样本只用于后续选路。

| 规则 | 说明 |
| --- | --- |
| **仅流式完整成功且阶段头有效** | 只接受 M13 独立提供的实际纯 Prefill wall ms；总 TTFT 不可拆分为 Prefill |
| **M6 估算输入 token 大于 0** | `Decision.PromptTokens` 是归一分母；未知或零分母不生成样本 |
| **取消、失败、不完整不调用** | 已读阶段头也不能证明生成完成；只以完整成功样本训练后续请求 |
| **请求结束后更新** | 阶段样本不可用于产生它的请求选路 |

### `StatsCollector` 与新增的实例指标

`syncInstances` 另外推送五个新指标（见 M2 文档的「剩余 Token 工作量与三级过载门」）：

| 指标 | 取值来源 | 单位换算 |
| --- | --- | --- |
| `TokensInflight` | `Signals.TokensInflight` | **无条件写入**（权威值，0 是真实值） |
| `ActiveDecode` | `Signals.ActiveDecode` | **无条件写入** |
| `InstantTPOT` | `Signals.InstantTPOTMS`，有效性 `InstantTPOTSamples > 0` | 毫秒 → **秒**（`/1000`） |
| `DecodePressure` | `TokensInflight × TPOT`，TPOT 优先取瞬时值、回退 `EWMATPOTMS` | 毫秒 → **秒**（`/1000`） |
| `Overload` | 调度器的 `OverloadSnapshot()`（**状态在 M7**，不在 M4 快照里） | 直接取 `StateCode()` 的 0/1/2 |

过载门未启用时 `OverloadSnapshot()` 返回空 map，对应的 Gauge 不写入——写 0 会让人以为"门是开着的且一切正常"。

#### 前缀命中收益：M11 → M7 的逐请求上报（缺陷 A4 的接线）

M11 在流式收尾把**同一次**解析出的 `timings`（`routing.ParsePerRequestTimings`，来自末块）交给 `Scheduler.ObservePrefixHit(instanceID, timings)`。**单价判定全部留在 M7**（`TimingPolicy`：`prompt_n ≥ 下限` → 采纳；不可估计 → **清掉**该实例的旧读数），M11 不折算、不过滤、不自己算单价。

**新增访问日志字段**（把这一口的返回值暴露出来——此前"到底有没有喂进一个可用样本"只能去读 M7 的状态）：

| 字段 | 含义 |
| --- | --- |
| `prefix_unit_valid` | 本次喂进去的样本是否被 M7 **采纳**为单价来源 |
| `prefix_unit_ms` | 采纳时的边际 prefill 单价（毫秒/输入 Token）。**不采纳时不写**（写 0 会被读成"prefill 不要钱"） |
| `prefix_unit_reason` | 不采纳的原因：`no_prefix_hit`（本次 `cache_n ≤ 0`，M11 能判定的那一半）或 **M7 给出的具名原因**（如 `prompt_n=1 小于下限 16：…`） |

> ✅ **明确声明（裁决：走第 ③ 条 —— 接受不可得并如实声明；这不是"待办"）**
>
> **在本负载上 `prefix_saving_ms` / `prefix_saving_ratio_valid` 恒为 `unavailable`，且这是正确行为。** 实测三行证据（llama.cpp `127.0.0.1:9101`，同一 system 提示词 + `X-Cache-Control: no-cache`）：
>
> | 请求 | 后端自报 `timings` | M11 上报结果（`prefix_unit_*`） |
> | --- | --- | --- |
> | 冷前缀缓存（第 1 次） | `cache_n=3, prompt_n=168, prompt_per_token_ms=0.218` | **可估计且被采纳**（≈0.218 ms/token） |
> | 热前缀缓存（稳态，第 2/3/4 次） | `cache_n=237, prompt_n=1, prompt_per_token_ms≈10.8~12.2` | `prefix_unit_valid=false`，原因逐字为「`prompt_n=1` 小于下限 16：此时的 `prompt_ms` 主要是每请求固定开销，不是边际 prefill 单价（实测 `prompt_n=1` 时 `prompt_ms` 30.048ms 全为固定开销）」 |
>
> **成因是负载性质，不是实现缺陷**：本负载的 4 个 ~1890 token system 提示词常驻前缀缓存、命中率 ~99.95%，因此**稳态下每个请求都是 `prompt_n=1`** —— 按定义就没有"边际 prefill 单价"这个量。聚合兜底（`TimingPolicy.AggregateUnitMS`）**同样救不了**：它要求存在 `prompt_n ≥ 下限` 的样本，而这种样本在稳态下同样不存在 ⇒ **即便补上 M0 键与 M12 装配线，它仍然是空的**。为一个注定为空的量新增配置键是"只增加字段"而不是解决问题。
>
> **量纲判据（比"取不到值"更值得留档）**：`saved_prefill_ms = cache_n × prompt_ms / prompt_n`。当 `prompt_n → 1` 时 `prompt_ms` 几乎全是**每请求固定开销**，该乘式**失去意义**：实测 `1139 × 22.956 = 26,147 ms`、`1889 × 30.048 = 56,761 ms` 的"省下的 prefill"，而对应请求的整个 wall time 只有 251 ms、诚实值 ≈ `prompt_ms`（23–30 ms）⇒ 放大了**三个数量级**。因此 `MinPromptTokensForUnitRate` **不是"保守取值"，而是"唯一正确"**：宁可 `unavailable`，也绝不用一个放大三个数量级的数去撤销打破。
>
> **判读后果（引用时必须遵守）**：收益闸在本负载上**无法软化打破** ⇒ 打破行为只由 `affinity_override.break_ratio` 等层决定。**任何关于"亲和收益"的结论都不得引用 `prefix_saving_ms`**（它在本负载上是恒缺席的量，不是 0）。它也不在本轮判据的关键路径上：TTFT/TPOT 的收益来自"把工作集中到快实例"，而本负载 prefill 已 ~99.95% 命中、**前缀亲和没有 prefill 余量**。
>
> **登记（按铁律 4，只登记不改对方代码）**：M0 见 `docs/interfaces/config.md` 变更记录「聚合边际 prefill 单价（**低优先级**）」条；M7 见 `docs/interfaces/routing.md` 的「待办（需要别的模块，未自行处理）」第 1 条。两处都写明**触发条件**：换到"prefill 未命中的负载"、或需要对真机 prefill 定价时才需要它。



#### 容量释放唤醒的透传（D8，2026-09-27 新增生产者）

`routecache_capacity_release_wakeups_total{lane, coalesced}` 此前**只有家族与写入方法、没有生产者**：M7 的 `QueueStats.ReleaseWakeups` 一直在数，但没有任何调用点把它推给 M2。后果不是"少一个数"，而是**"合并唤醒有没有生效"这条验收条件没有数据可读**——两次队列饱和压测之后 `/metrics` 里连一条序列都没有，而读到空白的人会得出"合并完美生效"。

| 项 | 契约 |
| --- | --- |
| 生产者 | `StatsCollector.syncCapacityReleaseWakeups`（`internal/api/observability.go`），由 `sync()` 在每个 `metrics.stats_interval_ms` 上调用一次 |
| 数据源 | **只有** M7 的 `QueueStats.ReleaseWakeups`（键由 `routing.ReleaseWakeupKey` 拼出）。M11 **只做透传与差分**：不判断一次唤醒"应该"算合并还是独立（那是 M7 `nextRelease` 的口径），也不自己数一遍 |
| 写入 | `Metrics.RecordCapacityReleaseWakeup(lane, coalesced)`，按 `(lane, coalesced)` 的**累计差值**逐次写入（M7 侧是累计量，Counter 只接受增量） |
| 队列未启用 | **一条都不写**（调度器/队列缺失或未启用时直接返回）。写一组 0 会读成"队列开着且零唤醒"，与 `queueSnapshot` 未启用时返回 `{"enabled": false}` 同一条约定 |
| 序列何时出现 | M2 的 `CounterVec` **按需建序列**：只有真实发生过唤醒的 `(lane, coalesced)` 组合才有序列。"没有序列"= 一次都没发生，"有序列且为 0"在这条链路上不会出现 |
| 计数器回退 | 以当前值为新基线（负增量不得写进 Counter，Prometheus 会拒绝整次抓取） |

> ⚠️ **`unspecified` 档的唤醒进不了这个家族 ⇒ 该指标是唤醒数的「下界」**（裁决 2，明确不改 M2 标签枚举）：M7 的 `ReleaseWakeups` 有 6 个键（两档 × 合并/独立 + **无档位** × 合并/独立），而 M2 的 `ReleaseLanes` 只有 `short` / `long`（标签枚举是 Grafana 红线）。无档位唤醒（`Scheduler.Release(id)` 这类只有实例 ID 的旧调用点）因此在指标面上**不可表示**。这是**有意的丢弃，不是静默丢失**：
>
> | 面 | 取值 |
> | --- | --- |
> | `/metrics` | 下界：`routecache_capacity_release_wakeups_total{lane ∈ short,long, coalesced}`。**丢弃量不在此面**（不加标签，不加取值） |
> | `/debug/queue`（M11） | 原始六键 `release_wakeups`（`"<lane>|<coalesced>"`，含 `unspecified`）+ **`release_wakeups_unspecified_total`**（被指标面丢弃的那部分合计） |
> | `QueueStats.ReleaseEvents` / `ReleaseCoalesced` / `ReleaseDropped` | 也已在 `/debug/queue` 暴露，用于区分"发布次数 / 合并次数 / 丢弃事件" |
>
> **判定规则**：`release_wakeups_unspecified_total` 若相对总量可忽略 ⇒ 下界可当总数用；**若不可忽略，按缺口上报（要求 M2 增枚举或另开家族），不得私自动标签枚举**。实测（llama.cpp 压测两轮）该值为 **0**：全部唤醒都带档位（`short|false` / `short|true`），下界在该流量形态下等于总数。

**实测（本机 llama.cpp 127.0.0.1:9101，24 条并发流式请求压满队列后）**：`routecache_capacity_release_wakeups_total{coalesced="false",lane="short"} 2`、`{coalesced="true",lane="short"} 1`——改动前该家族在 `/metrics` 上完全不存在。

#### `StatsCollector.tpotWindow` 的同步（并发缺陷修复）

`tpotWindow` 由**请求 goroutine**（`observeDecode` ← `publishDecodeObservation` ← `pipeStream`）写、由**采集 goroutine**（`flushDecodeTPOTQuantiles`，每 `metrics.stats_interval_ms`）读。此前两者都没有锁（`decodeMu` 只覆盖 `lastDecode` / `lastDecodeAt`），实测导致网关以

```text
fatal error: concurrent map writes   ← observeDecode
```

直接退出（不可 `recover`），后续请求全部连接失败。现在由 `tpotMu sync.Mutex` 覆盖**整张表 + 环形样本本身**：

| 路径 | 加锁范围 |
| --- | --- |
| `observeDecode` | 取窗口/建窗口 + `tpotSamples.observe` 在**同一次**加锁内（漏掉任何一半都会重新撞车） |
| `flushDecodeTPOTQuantiles` | 锁内算完分位数并抄出，**锁外**写 Gauge（排序 512 个样本不进请求路径的临界区） |
| 锁序 | `decodeMu` 与 `tpotMu` **不嵌套**（`observeDecode` 里先后各取一次），因此没有 `A→B` 与 `B→A` 同时存在的死锁路径 |

守卫用例：`internal/api/decode_tpot_window_concurrency_test.go`（8 写者 × 500 互异键 + 紧循环 flusher，并断言窗口数/样本数/分位数完好）。本机 `-race` 不可用（需 cgo），因此判据由 `go test -overlay` 的**变异验证**给出：去掉两处 `tpotMu.Lock/Unlock` 后该用例立刻以 `fatal error: concurrent map iteration and map write` 退出（`flushDecodeTPOTQuantiles` 的 `range` 与 `observeDecode` 的写并发）。

`/debug/instances` 的 `signals` 新增 `tokens_inflight` / `active_decode` / `instant_tpot_ms` / `instant_tpot_valid` / `ewma_tpot_ms` / `ewma_tpot_valid` / `prefill_ms_per_token` / `prefill_valid` / `overload_state`；`/debug/instances?explain=<model>` 的每个候选新增 `tokens_inflight` / `eta_ms` / `eta_queue_ms` / `eta_prefill_ms` / `eta_decode_ms` / `eta_source` / `eta_imputed` / `decode_capacity` / `instant_tpot_ms` / `instant_tpot_valid` / `overload_state` / `token_ratio`。**纯新增字段，未改动既有字段名或含义。**

#### 守卫与联合决策的观测面（2026-09-27 新增，**纯新增字段**）

M7 的尾保护「可退出」修订与「前缀缓存 × 负载」联合决策要求在诊断面上可见。响应形状**只增不改**：

`GET /debug/instances` 的每个实例新增

| 字段 | 语义 |
| --- | --- |
| `slots` | 控制器当前允许的解码流槽位（= `capacity:decode_streams` 的生效上限） |
| `guard_state` | **B15 §5 冻结枚举**：`normal` / `tail_guard` / `amp_guard` |
| `transition_reason` | **B15 §5 冻结枚举**：最近一次迁移原因（`enter_worsen_streak` / `enter_ratio` / `exit_recovered` / `exit_bounded_hold` / `exit_signal_recovered` / `decrease` / `increase` / `hold_cooldown` / `hold_hysteresis` / `hold_no_sample` / `hold_stale_baseline`，外加本仓库哨兵 `none`） |
| `sample_count` | 累计的**有效**判定样本数（NaN/Inf/≤0 已剔除） |
| `baseline_age_ms` | 本次读数所用基线样本的年龄（毫秒） |
| `slots_floor_share` / `slots_floor_samples` | 槽位处于下界的**样本占比**与计数 —— "`slots==1` 长期占比接近 100%"这条禁令的可断言判据 |
| `control` | 守卫/控制器的可解释面：`in_guard` / `guard_reason` / `guard_entries` / `guard_exits` / `decreases` / `increases` / `worsen_streak` / `stable_streak` / `last_tail_ms` / `last_baseline_ms` / `reading_samples` / `ratio_floor` / `guard_stall_windows` / `guard_cross_unit` / `effective_recovery_ratio` / `recovery_reachable` 与放大守卫的一组同构字段 |
| `prefix_joint` | 「前缀缓存 × 负载」联合决策的运行量：`hit_tokens` / `hit_tokens_total` / `prefix_saving_ms` / `decode_pressure_ms` / `prefix_saving_pressure_ratio` / `ratio_valid` / `samples` / `tracked_prefixes` / `max_prefix_share` / `max_prefix_share_key` / `affinity_hot_share_factor` / `hot_share_prefix_key` / `affinity_benefit_softened_total` |

`GET /debug/instances?explain=<model>` 的每个候选新增：`affinity_pressure_penalty`（**生效的惩罚系数**，与既有 `affinity_override_factor` 是同一个数：前者是 B15 §8 冻结的对外名、后者是不得改名的既有字段。1 = 没有惩罚、0 = 亲和被完全打破）、`prefix_hit_tokens`、`prefix_saving_ms`、`prefix_saving_pressure_ratio`、`prefix_saving_ratio_valid`、`affinity_hot_share_factor`、`affinity_benefit_softened_total`。

> ⚠️ **前缀标识的脱敏**：`max_prefix_share_key` / `hot_share_prefix_key` 只放前缀哈希的**前 8 位**。完整前缀哈希属于"动态内容"，按 B15 §7 不得进入任何标签或高基数位置（基数上限：`instance` ≤ 实例数、`tier` ≤ 4）。
> ⚠️ **`?explain=` 不得改变决策**：新增字段全部是**只读**快照（`ControlSnapshot()` / `PrefixControlSnapshot()`），不推进任何状态机。既有已知差异（诊断以 `nil` body 打分 ⇒ `PrefixKey` 恒为空串 ⇒ 热点份额系数不参与诊断打分）已在 `routing.md` 登记为未闭合项。

### `recordStreamMetrics` 与 `OnRequestDecode`

流式请求结束时，M11 已经算出了本次的 TPOT（用于 M2 的 `tpot_seconds` 直方图），并把**同一个值**写进 M4：

```go
inst.OnRequestDecode(alpha, tpotMS, collector.completionTokens)
```

- `alpha` 取自 `reg.EWMAAlpha()`，与 `finishRequest` 传给 `OnRequestEnd` 的是同一个——两条 EWMA 必须同口径。
- `tpotMS` 与 M2 的 `ObserveTPOT` 共用同一个局部变量，因此两条观测面必然一致；这也正是不去解析后端 TPOT 指标的理由之一。
- **输出长度样本不受 TPOT 是否可算影响**：`completionTokens` 始终传入，所以「拿不到 TTFT」的请求仍然贡献长请求占比。把两者绑在一起会让长请求占比在特定流量形态下静默失效。
- 客户端断开（`w.Write` 失败）的分支**不调用** `recordStreamMetrics`，因此取消的请求不贡献 decode 样本——与失败请求不贡献 TTFT 样本是同一条规则。
- 非流式请求不调用 `OnRequestDecode`：网关拿不到它的输出 Token 数（只有一个总时长），因此它贡献 TTFT 但不贡献 TPOT。这也是 M4 必须用 `LastDecodeSampleAt` 单独判断 TPOT 新鲜度的原因。

`recordRequestMetrics(fields, start)` 由 `defer` 在处理器返回时调用，**保证无论是正常返回、错误返回还是 panic 恢复后，指标都被记录一次**。漏记会让 QPS 与错误率长期偏低，而监控数据偏低比偏高更危险——它会掩盖真实故障。

### 请求体处理的两条约定

| 约定 | 原因 |
| --- | --- |
| `model` 字段**逐字段改写**，不整体解码成 map 再编码 | 后者会丢失字段顺序、大整数精度和未知字段，破坏「业务无感」 |
| 请求体大小有上限（`ErrBodyTooLarge`，错误码 `request_too_large`，HTTP 413） | 防止超大请求耗尽内存。上限取自 M0 `server.max_request_body_bytes`，**0 / 缺省 = 未配置** → M11 回落 8 MiB（`defaultMaxRequestBody = 8 << 20`）；每次请求读当前配置快照，`/admin/reload` 换入新值后对后续请求立即生效 |

网关不认识的新参数（`tools`、`response_format`、`top_p` 等）**原样透传**，不会被丢掉。

### 调度决策字段的三个投影面（B15 共享接口冻结 §1 / §2 / §5 / §8）

本轮 M11 的职责是**投影与编排**：过滤、评分、准入、队列决策**全部留在 M7**，M11 不新增任何选点或准入判断。M11 把 M7 的决策字段与 M4/M7 的运行时事实暴露到三个对外面。

**冻结 §1：`DecodeObservation` —— `tpot_pure_ms` 的全局唯一计算源**

```go
type DecodeObservation struct {
    CompletionTokens int64   // 来自后端 usage 或等价口径；严禁用 SSE 块数
    DecodeMS         float64 // 末 token 时刻 − 首 token 时刻（**就是纯解码窗口**，内部再无任何排队扣除）
    TPOTPureMS       float64 // = DecodeMS / max(CompletionTokens-1, 1)
    Valid            bool
    Reason           string  // 冻结 §2.1 的 7 项枚举
}
```

在 M11 的**流式收尾阶段构造一次、不可变**（`internal/api/decode_observation.go` 的 `newDecodeObservation`），**同一个对象**写入兼容观测面：

| # | 投影面 | 落点 |
| --- | --- | --- |
| ① | 访问日志 | `decode_observation`（结构化同一对象）+ 扁平字段 `decode_ms` / `tpot_pure_ms` |
| ② | Prometheus | `ObserveDecodeObservation`（`decode_seconds` + `decode_tpot_seconds`）与 `RecordDecodeObservation`（`decode_observation_total{reason}`） |
| ③ | Registry（→ 调度器 EWMA） | `inst.OnRequestDecodeUnit(alpha, …)`。TPOT EWMA 使用独立 `backend_timing_v1` 样本；无有效 backend timing 时跳过 TPOT 更新，长度/块计数仍照常处理 |
| ④ | `?explain=` 近期信号 | 候选行的 `decode_observation` / `decode_observation_age_ms` |
| ⑤ | 基于 M4 EWMA 的其他调度信号 | 与 ③ 同一路；该链路不作为 M7 服务曲线 TPOT 样本 |

服务曲线 TPOT 是独立训练契约 `backend_timing_v1`：M11 只把有效的后端 timings 样本传给 `Scheduler.ObserveDecode`，也用同一来源更新 M4 的 TPOT EWMA（它是 M7 服务曲线冷启动回退来源）。因此 M7 服务曲线与 EWMA 都不再消费上表的 `DecodeObservation` 交付窗口值。

流式 MISS/BYPASS 的服务曲线观测还携带有界 `DecodeLoadExposure`：可见内容到达时读取网关实时在途/Decode 计数，并在后续可见内容间按毫秒分段；等待与 Prefill 单独使用不超过 5 秒的新鲜 backend metrics，否则保留为无效。记录不含正文。命中与合并回放不采样。

**唯一计算点**：全仓只有一个函数形成分母 `max(CompletionTokens-1, 1)`（`decodeMSFloor`），由 `TestSingleTPOTComputationSite` 机械守卫——它扫描全部生产源码（剥离注释）并在发现第二处除法时失败。

**含排队的 TPOT 与纯解码 TPOT 的关系（裁决 1 之后修正）**：`inclusiveTPOTMS`（既有 `tpot_seconds` 的口径，**数值语义一字未改**）与 `newDecodeObservation`（冻结 §1）现在共用**同一个分子窗口**（首 Token 时刻 → 末 Token 时刻）。改动前两者相差一次"排队扣除"，而那次扣除是**双减法**（`GenMS` 本来就不含排队），已删除。

> ⚠️ **实测（`FIXES-M11.md`）**：正因如此，`tpot_ms` 与 `tpot_pure_ms` 在**分母 Token 数一致时数值相同**（实测一条 `decode_anchor=usage` 的请求：`tpot_ms = tpot_pure_ms = 14.566929133858268`）。两者真正的区别只剩 **Token 来源**（`tpot_ms` 只认 `usage`；`tpot_pure_ms` 认 `usage` 或 `timings.predicted_n`，见 `decode_anchor`）与**各自的取样门槛**。因此 `tpot_ms` 文档里"**含**网关排队"这个标签**名不副实**（排队发生在首 Token 之前，从来没进过这个分子）——该标签**本轮不动**（它是已发布口径的名字），但引用时不得据此推断"两个口径的差就是排队开销"。

**`Valid=false` 的样本必须被禁用**：不进 EWMA、不进分位、不计 decode 吞吐。**命中/回放请求**（`cache_status ∈ {HIT, MERGED}`、L3 语义命中）不产生可用观测（`Reason=cache_replay`），但**会被计数**——这样"回放被挡在 TPOT 统计之外"这条禁令是可被验证的。

每次选中 L1、L2、L3 或 MERGED 交付发布一条 `decode_observation_reason=cache_replay`，并递增 `routecache_decode_observation_total{reason="cache_replay",backend="cache"}`。live fanout 的合并等待者使用同一口径。

**访问日志的新增字段**（全部为新增键，既有字段名与含义一字未改）：

| 字段 | 含义 |
| --- | --- |
| `decode_observation` | 本次的 `DecodeObservation` 结构化视图（同一个对象） |
| `decode_observation_reason` | 冻结 §2.1 的 reason：`ok` / `not_streaming` / `no_first_token` / `no_last_token` / `completion_tokens_le_1` / `gen_ms_le_0` / `cache_replay` |
| `tpot_pure_valid` | 本次是否算得出纯解码 TPOT。**每一条请求都有这个字段** |
| `tpot_caliber` | 恒为 `pure_decode`：声明 `tpot_pure_ms` 的口径 |
| `predicted_ttft_ms` / `predicted_tpot_ms` | M7 的预测耗时（冻结 §2） |
| `ttft_prediction_residual_ms` / `tpot_prediction_residual_ms` | 仅完整后端生成请求在完成后记录 `实测 − 选中后端预测`，正值表示低估；同时写有效位。流式请求另记录 `first_visible_ttft_ms` 作为首个可见内容的同口径实测；既有 `ttft_ms` 保持首个 SSE 数据帧口径。缓存回放、合并等待、预测/实际缺失不造零值。日志自带 `backend_id` 与 `output_class`，可按后端 × 长度档聚合 |
| `ttft_budget_ms` / `tpot_budget_ms` | 双预算（冻结 §2） |
| `ttft_slack_ms` / `tpot_slack_ms` | 预算余量（正=有余量） |
| `violation_reason` | 冻结 §3 的 12 项枚举 |
| `signal_confidence` | 冻结 §4 的 4 项枚举 |
| `prefix_saving_tokens` | 只有能减少 prefill 的命中才计入 |
| `projected_decode_load` | 预计 decode 负载（与 service curve 同量纲） |
| `prefix_hit_tokens` | 与 `prefix_saving_tokens` 同值（§8 的命名） |
| `guard_state` | 冻结 §5：`normal` / `tail_guard` / `amp_guard` |
| `transition_reason` | 冻结 §5 的 11 项枚举。**只接受枚举值** |
| `guard_reason_text` | M7 的既有自由文本原因（`GuardReason` / `TailGuardReason`）。**只进日志与 JSON，永不进标签** |
| `sample_count` | 守卫所依据的 decode 样本数 |
| `baseline_age_ms` | 基线年龄 |
| `sample_count_source` / `baseline_age_source` | 上面两个数的**来源**，便于审计 |
| `decode_anchor` | 末 Token 锚点来源：`usage` / `timings` / `none`（见下一节）。**这是独立字段，不是新的 `reason` 取值** |
| `backend_tpot_pure_ms` / `tpot_crosscheck_ratio` / `tpot_crosscheck_consistent` | 后端自报 `timings.predicted_per_token_ms` 的交叉校验（只报告，不参与计算）。只在 `timings` 锚点路径上出现 |

**脱敏（铁律 8）**：以上全部是数值、封闭枚举与短枚举文本；**不含**提示词、密钥、租户标识或个人数据。

#### 末 Token 锚点：`decode_anchor`（真机零样本缺陷的修复，**纯新增字段**）

**缺陷（实测，不是预防性改动）**：网关的 `DecodeObservation` 原先只用流末 `usage` 分片取输出 Token 数，而 llama.cpp **只在客户端显式要求 `stream_options.include_usage` 时才发 `usage`**。网关刻意**不注入**这个参数（不改变对外上行契约，且 `timings` 本来无条件返回），于是真机路径上**每一条**流式请求都得到 `reason=no_last_token`、`Valid=false`：`tpot_pure_ms` 与 `reason="ok"` 的样本数恒为 **0**——纯解码 TPOT 这把卡尺在真机后端上根本没有数据。

| `decode_anchor` 取值 | 含义 |
| --- | --- |
| `usage` | 锚点来自 OpenAI 标准 `usage` 分片（vLLM / Mock 默认就有） |
| `timings` | 锚点来自后端自报的 `timings.predicted_n`（llama.cpp **无条件**返回，且实测**只在末块**） |
| `none` | 两者都没有 ⇒ 末 Token 锚点未知，`decode_observation_reason="no_last_token"`、`tpot_pure_valid=false` |

**取值顺序**：`usage` 优先，缺失时回退 `timings`；两者都没有时写 `none`。这是一个**独立字段**而不是新的 `reason` 取值——`reason` 的取值集合是 M2 冻结的 7 项枚举（有测试逐位守住），新增取值属于改 M2 契约；"缺 usage"与"缺 timings"因此不必共用一个名字。

| 不变式 | 说明 |
| --- | --- |
| **末块必须被解析** | `streamCollector.scanTimings` 对中间块只做一次 `bytes.Contains` 预筛（9101 实测 13/14 个内容块没有 `timings`），但**末块必须被解析**：它是 llama.cpp 上唯一可得的输出 Token 数。后来者不得为省一次 `Contains` 把这条路径短路掉——那会原样重建"真机零样本"缺陷。解析发生在流式收尾，**每请求恰好一次** |
| **不注入 `stream_options`** | `timings` 无条件返回，注入它只会改变对外上行契约而换不到任何测量增益 |
| **`tpot_pure_ms` 仍只有一个计算点** | 它只由 `newDecodeObservation` 算出；`timings.predicted_n` 只是**锚点来源之一**（喂 `CompletionTokens`），绝不形成第二处除法 |
| **`predicted_per_token_ms` 只做交叉校验** | 见下面三个字段，**不是**第二个真相来源 |

**交叉校验字段（只报告，不参与计算，也绝不用于"调和"）**：

| 字段 | 含义 |
| --- | --- |
| `backend_tpot_pure_ms` | 后端自报的 `timings.predicted_per_token_ms`。**只在 `timings` 锚点路径上出现** |
| `tpot_crosscheck_ratio` | `backend / gateway`（M7 的 `PureTPOTCrossCheck`）。任一侧非正 ⇒ 两个字段都不写（"不知道"不等于"一致"） |
| `tpot_crosscheck_consistent` | 相对偏差 ≤ 5%（`DefaultPureTPOTCrossCheckTol`，显示口径，可由调用方覆盖） |

两侧的分母**同为 `predicted_n − 1`**，但分子是**两个不同的测量窗口**（后端内部 decode 时长 vs 网关的首 Token→末 Token 窗口），因此期望是"高度接近"而不是逐位相等。两者不一致时按**缺陷**上报，**不做任何调和**（取平均、择一、四舍五入对齐都属于把偏差藏起来）。

#### 服务曲线训练 TPOT（`backend_timing_v1`）

M7 服务曲线只接受语义明确的后端生成速度：末块 `timings.predicted_per_token_ms` 与 `timings.predicted_n` 必须同时存在、速度为正且有限、输出量大于 1；若 usage 存在，其 `completion_tokens` 必须与 `predicted_n` 相等（包括 usage 给出 0 时）。若 `timings.predicted_ms` 同时存在，它必须为正有限，且与 `predicted_per_token_ms × (predicted_n − 1)` 相差不超过 5%。训练单位为 `ms/backend_output_token`，对应生成窗口为 `predicted_per_token_ms × (predicted_n − 1)`。缺 usage 本身不排除样本，因为 `timings` 可以独立提供输出量；缺 timings、缺字段、输出量不匹配、时间窗口不一致、非正/非有限速度则明确排除。

访问日志新增 `service_curve_tpot_contract`、`service_curve_tpot_source`、`service_curve_tpot_unit`、`service_curve_tpot_valid`、`service_curve_tpot_reason`，有效样本另含 `service_curve_tpot_ms`、`service_curve_decode_ms` 与 `service_curve_output_units`；无效样本含 `service_curve_tpot_exclusion_reason`。未完成流、客户端取消、非流式及缓存回放分别标记为 `incomplete_stream`、`client_canceled`、`not_streaming`、`cache_replay`。旧 `tpot_pure_ms` 与相应既有指标继续兼容，另以 `visible_delivery_tpot_*` 明确标成网关首可见内容到流末窗口除以总输出量减一的交付观测；该窗口和输出分母不匹配时不能训练服务速度。它没有被重命名或删除。

Mock 的 request-stage 阶段日志只用于请求完成后的离线校准真值；Mock 参数与未来完成的阶段值不进入在线选点或训练。服务曲线窗口是进程内状态，切换 `backend_timing_v1` 后必须重启网关清除旧口径窗口，禁止把旧窗口与新样本合并。

**实测（本机 llama.cpp 127.0.0.1:9101，客户端不发 `stream_options`）**：

```text
decode_anchor=timings reason=ok tpot_pure_valid=true tpot_pure_ms=14.881889763779528
decode_ms=1890 completion_tokens=128 ttft_ms=85
backend_tpot_pure_ms=14.864409448818897 tpot_crosscheck_ratio=0.9988253968253967
tpot_crosscheck_consistent=true
```

10 条 `timings` 锚点样本中 9 条的比值落在 `0.9988 ~ 1.0000`（相对偏差 ≤ 0.12%）；`/metrics` 上 `decode_observation_total{reason="ok"}=11`、`decode_tpot_seconds_count=11`（改动前真机恒为 0）。

> ✅ **已修（裁决 1，2026-09-27）**：`GenMS` 改为**两个时刻相减**（`firstTokenAt` → 收尾取时钟），`decodeObservationInput` 的 `QueueWaitMS` 字段与 `decodeMS = GenMS − QueueWaitMS` 这一步**被删除**——没有可减错的东西，而不是"靠两次减法恰好抵消"。原缺陷（排队过的请求 `tpot_pure_ms` 系统性偏低；排队超过解码时长者落进 `gen_ms_le_0` 而整条退出卡尺 ⇒ 过载时 P99 偏快）的原始证据：`ttft_ms=3676 duration_ms=5899 queue_wait_ms=1492` ⇒ `genMS=2223`（与后端窗口 `20.5787×108=2222.5` 吻合 0.02%）⇒ 当时记录值 `decode_ms=731=2223−1492`，比值 3.04。
>
> **验证（实测，llama.cpp 127.0.0.1:9101，24 条并发流式）**：12 条有效样本**全部** `tpot_crosscheck_consistent=true`，比值 ∈ [0.99910, 1.00060]（≤0.09%）——其中 **4 条是排队后被放行的请求**（`queue_wait_ms` = 711 / 763 / 821 / 836 ms，`ttft` ≈ 2.0–2.2 s）：修复前被压低的正是这一批。
>
> ⚠️ **义务（与修法同等重要）**：**因窗口不可用/非正而退出卡尺的请求必须被计数并单独报告**。它们落在 `decode_observation_total{reason="gen_ms_le_0"}` / `{reason="completion_tokens_le_1"}`；**任何引用 P95/P99 的报告都要同时给出"剔除条数 / 总条数"**——被剔掉的是哪一类样本决定了偏差方向，而幸存样本每一个都算得"对"。
>
> ⚠️ **该比值只能在访问日志面（`decode_observation_reason`）统计**：被拒于派发之前的请求（排队超时 503、选点失败）**没有 `backend_id`**，而 `RecordDecodeObservation` 在 `backend` 为空时**不写入**（M2 既有约定），因此 `/metrics` 的 `decode_observation_total` 只含**已派发**的请求。实测：24 条请求里 12 条 `ok`、12 条 `no_last_token`（全是排队超时 503，从未接触后端），`gen_ms_le_0` = **0**；而 `/metrics` 上只有 `{reason="ok"} 12` 一条序列——**只看 /metrics 会把 50% 的剔除整批看不见**。
>
> 结构性防线：`decodeObservationInput` **不再有**任何排队字段（`TestDecodeObservationInputHasNoQueueField` 用反射守住），回归用例 `TestDecodeWindowDoesNotSubtractQueueWait` 用实测那一条的原始数字（2223 / 1492 / 109 / 后端 20.5787）钉住。

**`?explain=<model>`（`GET /debug/instances?explain=<model>`）**

其中 `<model>` 是**查询参数的值**（`?explain=qwen`），不是路径段。

每个候选新增（全部为**纯新增键**，既有键一个未改、一个未删）：

| 键 | 来源 |
| --- | --- |
| 冻结 §2 的十个键 | M7 的 `ScoreBreakdown`（见下面的已知差异） |
| `guard_state` / `transition_reason` / `sample_count` / `baseline_age_ms` | 冻结 §5 四元组：优先 M7 的 `ControlStateView`，缺失时回落到 M4 的既有信号并把来源写进 `*_source` |
| `knee_concurrency` | `Scheduler.AmplificationKnee()`（未启用守卫时是配置默认值） |
| `slots` / `slots_source` / `slots_provenance` | `ControlSnapshot()[id].Slots`；**恒出现**（上级裁决 §8-(b)）：没有来源时值为 `null`、`slots_source="unavailable"`，**不写 0**。真伪按下面的三值词汇与输入集给出 |
| `inflight` / `inflight_output_tokens` | M4 的 `Concurrency` / `TokensInflight`（网关侧权威值，无条件写入） |
| `decode_throughput_tok_s` / `decode_throughput_source` / `decode_throughput_provenance` | `CapacitySnapshot()` / `CapacitySourceSnapshot()`；**恒出现**：M7 无该实例条目时值为 `null`、来源为 `unavailable`。M7 的 `fresh` / `last` / `cluster` / `min` / `none` **原值搬进 `decode_throughput_provenance`**（`m7_capacity_<原值>`） |
| `sample_count` / `instant_sample_count` / `long_request_samples` / `ttft_sample_count` | M4 的样本计数 |
| `confidence` / `metrics_confidence_source` / `metrics_confidence_provenance` | **M4 的 0..1 浮点**（`Signals.MetricsConfidence`）。⚠️ **它不是** §2 的 `signal_confidence`（那是 §4 的**枚举字符串**）：两者**不是同一个物理量**，此前把前者拷进后者是"一个键两个语义"，已删除。不可用时值写 **`null`**（不是 `0`，也不是空串） |
| `signal_ts_ms` / `signal_ts_source` / `signal_ts_provenance` / `decode_signal_age_ms` / `updated_ts_ms` | M4 的 `LastDecodeSampleAt` / `LastSampleAt` / `UpdatedAt`；`signal_ts_ms` **恒出现**：两个样本时刻都为 0 时值为 `null`、来源为 `unavailable`；若值来自服务曲线单元格则来源为 `live`、来源名 `m11_service_cell` |
| `prefix_hit_tokens` / `prefix_hit_tokens_source` | 优先 M7 的 `prefix_saving_tokens`，缺失时回落 M4 的 `BackendPrefixCachedTokens`（**两者的口径不同，因此必须标明取的是哪一个**） |
| `affinity_raw` / `affinity_pressure_penalty` / `affinity_effective` | `AffinityRaw` / `AffinityOverrideFactor` / `AffinityNorm` |
| `guard_reason_text` / `baseline_ms` / `tail_ms` | 审计用文本与数值 |
| 各 `*_source` / `*_provenance` | 真伪与来源名：`guard_state` / `transition_reason` / `sample_count` / `baseline_age_ms` / `slots` / `decode_throughput_tok_s` / `signal_ts_ms` / `confidence` / `prefix_hit_tokens`。词汇与输入集见下一节 |
| `decode_observation` / `decode_observation_age_ms` | 冻结 §1 的近期信号 |

**`*_source` 的语义三值词汇与输入集（上级裁决 1 / 1c / 1d）**

`*_source` 存在的唯一目的是回答"**这个值是不是真的**"，因此取值冻结为三个字面量：

| 取值 | 含义 |
| --- | --- |
| `live` | 实测/真实可用（本实例的 live 读数，或由 live 输入折出的派生值） |
| `config` | **不是本实例的实测值**：配置初值、静态下界、集群兜底口径 |
| `unavailable` | 没有这个值（值键恒出现且为 `null`，**绝不写 0**） |

**来源名另开字段 `*_provenance`，且一律带模块前缀**（裁决 1c：`m7_` / `m4_` / `m11_`）。裸名会在 grep 上不可分辨（`service_cell` 同时是 M7 `ServiceCurveSource` 的取值），前缀成本为零而裸名会永久污染全树 grep 的可判读性。

> ⚠️ **`*_provenance` 是开放集，永远不得作为 Prometheus 标签**（高基数）。真伪由封闭三值的 `*_source` 承担，**标签只能用后者**。

**格序继承（裁决 1d）**：结果的 rank = 全部**输入** rank 的最小值。
`rank(unavailable)=0 < rank(config)=1 < rank(live)=2`；为假的输入不进输入集（它没有提供任何信息）。这条规则防的是**洗白**：配置默认值折一层派生就自称 `live`，会把诚信装置变成伪装装置。

唯一的计算点是 `internal/api/projection.go` 的 `sourceRankOf(cv, inputs...)`；每个键只声明自己的**输入集**，不再自己写分支——手写 N 个分支必然漏掉第 N 个（本轮实测：`slots` 加了零观测分支，同一批的 `baseline_age_ms` 与 `guard_state` 没加）。

| 键（`*_source`） | 输入集 | 判定结果 | 一句话理由 |
| --- | --- | --- | --- |
| `slots_source` | `{控制器的可观测性, 静态配置}`，静态配置在 `SampleCount == 0` 或 `FloorSamples == SampleCount > 0`（历次槽位全部落在地板）时加入 | 零观测/地板绑定 ⇒ `config`；有观测且不在下界 ⇒ `live`；控制器关 ⇒ `unavailable` | 实测反例：全新调度器零观测、只改 `adaptive.initial_slots`，`slots` 精确跟随配置——把它标 `live` 是主动作伪 |
| `decode_throughput_source` | M7 `CapacitySourceSnapshot` 的既有五值 | `fresh`/`last` ⇒ `live`；`cluster`/`min` ⇒ `config`；`none`/缺条目 ⇒ `unavailable` | 兜底口径不是本实例的实测 |
| `signal_ts_source` | `{M4 的样本时刻}` | 有样本 ⇒ `live`；两个时刻都为零 ⇒ `unavailable` | 时刻来自 M4 的**实测样本** |
| `baseline_age_source` | `{控制器的可观测性, 本次决策明细}`（`inputControl` **无条件**入集） | 零观测 ⇒ `config`；有基线样本 ⇒ `live`；控制器关 ⇒ `unavailable` | 年龄 0 来自"没有基线"，不是"刚测过、年龄为 0"；控制器关时必须是 `unavailable` 而不是 `live` |
| `guard_state_source` | `guardStateInputs(cv, state)` = `{本次决策明细}` +（cv 存在时）`{控制器的可观测性}` +（值是零值兜底 `normal` 且控制器没观测过时）`{静态配置}` | 零观测的 `normal` ⇒ `config`；实时布尔位折出或已观测 ⇒ `live` | `normal` 是**配置默认态**而不是"无值"，所以值保持 `"normal"`、真伪记 `config`（这一格**不写 null**） |
| `transition_reason_source` | `{控制器的可观测性, 本次决策明细}` | 只在 reason 非空时写 ⇒ `live` | 非空本身就是"观测到了迁移"的证据 |
| `sample_count_source` | `{控制器的可观测性, 本次决策明细}` 或 `{M4 的实测样本}` | `live` | 只在 `count > 0` 时写，`count > 0` 就是观测发生的证据 |
| `metrics_confidence_source` | `{M4 的实测样本}` | `MetricsConfidence > 0` ⇒ `live`；否则 `unavailable` | M4 的置信度只在有有效样本时为正 |
| `prefix_hit_tokens_source` | `{本次决策明细}` 或 `{M4 的实测样本}` | `live` | 两路口径不同，但都是实测值；口径名走 `*_provenance` |
| M7 透传的五个（`eta_source` / `capacity_source` / `waiting_requests_source` / `budget_source` / `service_curve_source`） | M7 自己的取值词汇，在 M11 投影边界上映射 | `ewma`/`instant`/`backend`/`fresh`/`last`/`frozen`/`provisional`/`candidates`/`service_cell`/`gateway` ⇒ `live`；`cluster`/`min`/`config`/`fallback_*` ⇒ `config`；`none`/空 ⇒ `unavailable` | M7 的词汇回答"用了哪一套口径"，`*_source` 回答"这值是不是真的"——**不是同一个问题**。**M7 的代码与契约一字未动**，M7 原值搬进 `*_provenance`（`m7_<机制>_<原值>`）；这五个键的**值不参与**自洽收敛（见下） |

**自洽收敛（R2/R3/R4，唯一机械保证点 `enforceSourceConsistency`）**：

| 不变量 | 内容 |
| --- | --- |
| R3 | 每个 `*_source` 的取值必须落在冻结三值内 |
| R2 | 值键为 `null` **⟺** 真伪是 `unavailable` |
| R4 | 来源名非空 **⇒** 真伪不是 `unavailable` |

收敛只作用于 **M11 自己产出的键**（`sourceValueAliases` 显式登记）。M7 透传的五个键**刻意不登记**：它们的值键与来源键不同基名，只能"按语义猜"，而猜错就是伪造——实测代价是把 `eta_ms` / `capacity_tokens_per_second` / `capacity_work_waiting` 这三个 **既有键**从 `float64` 变成了 `null`（`keysetdiff.py` 的 `TYPE-CHANGED`）。诚实性改进不得作为他人改动的副作用偷渡进来。

顶层新增两个对象：

| 对象 | 形状 |
| --- | --- |
| `m7_projection` | `{"available": bool, "keys": [...], "note": "..."}`。`available=false` 表示 M7 侧尚未提供冻结 §2 的字段（合并顺序：`m7-signals → m7-admit → m7-control → l3-m8 → m11-project`）；`available=true` 而某个候选缺键表示该候选本次确实没有该值 |
| `decision`（无） | `?explain=` **不返回** `Decision` 对象——M7 的 `Explain` 只返回候选明细 |

**`?explain=` 与 `Pick` 的已知差异（冻结 §8 要求写明）**：

| 差异 | 原因 | 是否改变决策 |
| --- | --- | --- |
| `Explain(model, nil)` 以 **nil body** 调用打分 | 诊断接口是"只打分不决策"的排查入口，不持有请求体；因此**亲和度相关的因子在 `?explain=` 上不参与**（既有行为，非本次引入） | **否**——它只调用打分，不预留、不改状态、不派发 |
| 冻结 §2 的十个字段只在 `ScoreBreakdown` 上解析 | `?explain=` 没有 `Decision` 对象；若 M7 把这十个字段只写在 `Decision` 上，`?explain=` 里不会出现（会由 `m7_projection.available` 自述暴露） | 否 |
| `slots` / `decode_throughput_tok_s` / `signal_ts_ms` **恒出现**，没有来源时值为 `null` | §8 的「必须包含」是可判定性要求（键消失时「没有这个数」与「没接线」无法区分）；写 0 会被读成「实测为零」，因此用 `null` + `*_source="unavailable"` 表达「未知」 | 否 |

**`/debug/instances`（非 `?explain=`）**：`signals` 对象新增冻结 §8 的 per-instance 运行量（`knee_concurrency` / `slots` / `inflight_output_tokens` / `decode_throughput_tok_s` / `decode_throughput_source` / `sample_count` / `instant_sample_count` / `long_request_samples` / `confidence` / `confidence_source` / `signal_ts_ms` / `signal_ts_source` / `slots_source` / `decode_signal_age_ms` / `updated_ts_ms` / `prefix_hit_tokens` / `prefix_hit_tokens_valid` / `prefix_hit_rate` / `guard_state` / `guard_state_source` / `transition_reason` / `guard_reason_text` / `baseline_age_ms` / `baseline_age_source` / `baseline_ms` / `tail_ms`）。命名与 `?explain=` 的候选行**完全一致**（同一个 `instanceRuntimeFacts` 生产）。既有键（`inflight` / `samples` / `signal_age_ms` / `metrics_confidence` / `tokens_inflight` 等）**一字未改**。

**L3 查询延迟的三个同源面**

`internal/api/cache_handler.go` 的 `l3LatencyMS(elapsed)` 是唯一取值点，三处都取它：

| 面 | 落点 |
| --- | --- |
| 访问日志 | `semantic_query_ms`（既有字段，含义不变） |
| 响应头 | `X-Semantic-Query-Ms`（既有头，含义不变） |
| Prometheus | `routecache_l3_query_latency_ms{stage}`（**新增**；此前 `/metrics` 上没有任何 L3 查询延迟） |

取整口径固定为**毫秒截断**（`time.Duration.Milliseconds()`），因此三个面逐位相同。

### TTFT 残差反馈 M7

启用预测保护时，`/debug/instances?explain=<model>` 的候选增加 `prediction_guard` 只读对象，包含 mode、输出档位、保守 TTFT、完成残差样本数/来源、信号有效性/年龄、near-best 与原因；关闭时不新增该对象。

仅逻辑状态为 2xx 且没有终止原因的请求可反馈；流式请求还要求 `backend_generation_complete=true`（只在收到正常 `[DONE]` 后置位）。取消、上游错误、EOF 截断，即使已输出首正文，也不训练 TTFT 残差；预测值必须有限且为正。

请求完成时，M11 对有效后端生成请求使用预测时记录的 `predicted_ttft_ms` 配对实际 TTFT，并以
`actual - predicted` 的符号调用 M7 残差窗口。流式 MISS 优先使用 `first_visible_ttft_ns`（首个可见后端内容）；
缓存写入时刻 `ttft_ns` / `ttft_metric_backend_id=cache` 不得冒充后端 TTFT 或把样本归入 `cache` 后端。
非流式路径仅在 TTFT 明确来自后端时使用后端 TTFT 字段。缓存命中、合并等待、缺失预测/实际值均不加入窗口，缺失值不当成零。
这条反馈不记录请求正文；预测与残差仅以数值随请求日志输出，并按 backend × 输出档位维护有界窗口。

**直播交付（`cache.singleflight.delivery_mode=live_fanout`）的归属**：订阅者把首个帧写出与首个可见内容帧分别记在 `ttft_ns` / `first_visible_ttft_ns`，但两条交付路径的归属不同——**合并等待者**（`outcome=MERGE_WAITER`，本次请求自己没有跑后端）写 `ttft_metric_backend_id=cache`；**leader 的直播 MISS**（`outcome=MISS`）背后是真实后端实例，**不写该键** ⇒ `routecache_ttft_seconds` 的 `backend_id` 回落为真实实例 ID（与 `metrics.md`「后端实例标签仍为实例 ID」一致）。该路径的 `ttft_ns` 锚点是「订阅者把首帧写客户端」，与 `ttft_ms`（首个 SSE 数据帧到达）**不同源**，引用时不得把两者当成同一时刻。

## 禁止事项

1. **不得在 `Enable*` 之前调用 `Handler()`。** 会导致「配置开了但接口 404」。
2. **不得把 499（客户端取消）记成服务端失败。** 必须用 `OnRequestEndCanceled`，必须返回 499 而不是 502。
3. **不得把 `ErrNoEndpoint` 与 `ErrAllAtCapacity` 映射成同一个 HTTP 状态。** 502 与 503 的区分是容量规划的基础。
4. **不得让管理接口回落业务密钥的默认值变成 `true`。** 那等于把权限提升藏进默认值。
5. **不得信任不可信来源的 `X-Tenant-Id`。** 必须经 `fromTrustedProxy` 判定。
6. **不得在推理发出前记录亲和观察。** 见上文理由。
7. **不得在 `shouldRetry` 里把预算判定提到可重试性判定之前。** 会白吃令牌。
8. **不得把 500 加入可重试状态码。** 见上文理由。
9. **不得在 `pipeStream` 已开始写响应体后尝试重试或写错误响应。** 会污染流式输出。
10. **不得在 M11 里实现领域算法。** 选点找 M7、键找 M8、阈值找 M0。M11 只做编排与适配。
11. **不得跳过 `Lease.Commit()` / `Cancel()`。** 任何 `Pick` 之后的分支都要处理租约。
12. **不得在日志里记录 `Authorization` 头或完整 API Key。** 见铁律 8。
13. **不得在 M11 里做选点或准入判断。** 冻结 §2 的十个字段、冻结 §5 的守卫状态、`slots` / `knee_concurrency` 等运行量**全部是读**：M11 只投影，不决定"发给谁"、"放不放行"。M11 里也不得出现第二套 Pick、第二套队列或第二套准入门。
14. **不得在 M11 里重新计算纯解码 TPOT。** 分母 `max(输出 Token 数 − 1, 1)` 只在 `decode_observation.go` 的 `decodeMSFloor` 里形成一次，`TestSingleTPOTComputationSite` 会扫描全仓生产源码守住这条。
15. **不得把 M7 的自由文本原因（`guard_reason_text` 等）写进 Prometheus 标签。** 标签只接受冻结 §3 / §4 / §5 的封闭枚举；枚举外的值**跳过**而不是折叠成 `other`（折叠会突破基数上界）。
16. **不得让命中/回放请求进入 TPOT 统计。** `cache_status ∈ {HIT, MERGED}`、L3 语义命中的请求不产生可用 `DecodeObservation`。
17. **不得把 `streamCollector.scanTimings` 的末块解析短路掉。** 中间块只做一次 `bytes.Contains` 预筛是允许的（那是热路径优化），但**末块必须被解析**：它是 llama.cpp 上唯一可得的输出 Token 数。为省一次 `Contains` 把它一起短路，会原样重建"真机 `reason=no_last_token` 恒成立 ⇒ TPOT 卡尺零样本"的缺陷。
18. **不得用 `timings.predicted_per_token_ms` 重算或"调和"兼容字段 `tpot_pure_ms`。** 它同时可作为独立的 `backend_timing_v1` 服务曲线训练来源；该来源使用 `predicted_n` 校验输出量，并与交付窗口字段分开记录。交叉校验仍写 `backend_tpot_pure_ms` / `tpot_crosscheck_*`；取平均或对齐误差属于把偏差藏起来。
19. **不得在 `observeDecode` 里分开"取窗口"与"写样本"。** 两者必须在**同一次** `tpotMu` 加锁内完成；任何绕过 `tpotMu` 访问 `tpotWindow` 或 `tpotSamples` 的代码都会重新引入 `fatal error: concurrent map writes`（不可 `recover`，整进程退出 ⇒ 整轮实验作废）。
20. **不得在 `syncCapacityReleaseWakeups` 之外另数一遍容量释放唤醒。** 它只透传 M7 的 `QueueStats.ReleaseWakeups`；队列未启用时**一条序列都不写**（写 0 会被读成"队列开着且零唤醒"）。也不得把 `unspecified` 档塞进 M2 的 `lane` 标签（标签枚举是 Grafana 红线）——该指标是**下界**，缺口由 `/debug/queue` 的 `release_wakeups_unspecified_total` 表达。
21. **不得把"排队扣除"加回 `newDecodeObservation`（或给 `decodeObservationInput` 加回任何排队字段）。** `GenMS` **就是**首 Token → 末 Token 窗口，排队在它之外；再减一次就是已修的"双减法"，症状是**卡尺内部的幸存者偏差**（排队过的请求偏低、排队超长者整条退出卡尺 ⇒ 过载时 P99 偏快）。两道防线：`TestDecodeObservationInputHasNoQueueField`（反射守字段）与 `TestDecodeWindowDoesNotSubtractQueueWait`（用实测数字守数值）。
22. **不得只报 P95/P99 而不报"退出卡尺"的条数与占比。** 剔除了哪一类样本决定偏差方向；分母从访问日志的 `decode_observation_reason` 统计（`/metrics` 只含已派发的请求，见上文）。

越界时应怎么办：需要一个新的 HTTP 接口或响应头 → 这是 M11 单模块改动，直接做并更新本文档的接口表。需要某个下游模块提供新能力 → 走铁律 4，在对方文档登记需求。**特别注意**：如果发现「要实现这个接口必须改 M7/M8 的算法」，立即停手报告（铁律 5）。

常规 SSE JSON 的可见内容检查先以 `json.Valid` 校验完整事件，再借用原始字节读取 `choices[].delta.content`，不为每个事件反射分配对象。重复键、转义键或匹配字段的大小写变体回退既有 `encoding/json` 解码，以保留字段合并及类型校验语义；无效 JSON、choice/delta 类型错误仍不能计入可见内容。事件边界、原始字节、计量时刻和 Flush 判据均不改变。

## 变更记录

2026-11-27：完整回放拆分 leader 交付与共享生成，传播最终 HTTP 500。校正提前 EOF 的 SSE 错误正文，统一发布回放 D12 计数。首事件 reader 在流清理后归还池。

2026-11-25 按同模型路由排队启用有界 L3 查询预算。

- 2026-11-24：`awaitRedispatch` 把模型与请求体传给调度器的单次入队入口，以支持前缀亲和提示。

- 2026-11-22：统一客户端取消、下游写失败和容量拒绝的中立结算；共享流结束按生成 context 归因，实例故障传递固定原因码。

- 2026-11-22：Blueprint 默认省略完整的路由候选日志。

2026-11-22 全局并发满额改为 HTTP 429，Outlier 首字等待与实际推理尝试绑定。

2026-11-22：在上游尝试生命周期中报告真实首字、完成及失败，并归还半开探测配额。

2026-11-22：根据真实 vLLM SSE 样本兼容四个空元数据字段，并回归完整终止帧和非空字段的入库边界。

2026-11-16 v2：明确有限workflow满额未完成、已接纳查询等待模型槽与字节界限的API语义。

2026-11-16：新增缺省关闭的 L3 完整判定契约，细节见本页「L3 完整判定」；保留取消、依赖故障与有界资源保护。

2026-11-15：修正重试工作释放晚于实例身份替换的归属错误，改为旧响应真实 Close 后、重选前按旧身份释放；补齐 Close 期间客户端取消与重选失败的直接终态，防止额外 Do、已清空响应解引用或旧实例重复归账。新增 a→b、三节点 a→c 的成功、取消、传输错误和不完整流对点覆盖，以及已完成 HIT 不派发、未决查询不增加派发等待的边界测试。无新配置或默认变更，尚待统一执行测试。

- 2026-11-15：将后端 EWMA/预测残差与客户端端到端 TTFT 分离，真实 callback 记录最终 attempt 锚点与实例；服务曲线采用 M7 `TTFTFromUpstreamDispatch` 契约。非流式与查询优先等待后的未读正文首字保持未知，取消不喂延迟；增加串行 L3、重试、元数据帧、写取消、非流式与同步预算 overlap 回归。

2026-11-14 D01：同步 phases OR capacity 启用条件、独立 entry/trace 生命周期、WroteRequest/两类 elapsed/分母/有效位和成本归因边界；仅文档收口，API runtime 待新定向票。

2026-11-14：增加独立默认关闭的被动容量观察契约；源码及定向测试已准备，Go/原生验证 NOT_RUN，详见上节。


- 2026-11-13（隔离 ordinary-lifecycle 候选，NOT_RUN）：普通源 SSE 新增唯一读取 pump；M3 提供 Abort/CleanupDone 后接入同 reader 清理、真实 pump/watcher join、池归还及终态账户偏序。live、训练、默认参数和旧异常线端语义不扩展。增加 request-local 同包 fixture 观察缝；Go/build/test/格式检查待新签票。

2026-11-13：M11 所有 Join/JoinLive 调用绑定原 Lookup 输入；新增历史合法条目兼容、拒绝条目真实回源及 overlap 回填的定向用例。原闭环等待者用例同步传入输入。候选尚待独立 Go 窗口验证。

2026-11-13：显式 staged + overlap 在原查询预算内并行唯一 Do，并保留完整缓存裁决优先；候选/通知缺席不再阻塞派发，也不构成 MISS。早响应头不得取消待决查询；完整 HIT、MISS、原超时和客户端取消继续按原 Close/工作释放/Join 顺序闭合，保持真实失败及投机计量。默认 staged、modular、legacy 不变。

2026-11-11：核对并冻结 M11→M8 裸 chat.completion JSON 缓存值格式、流式重建/回放字段与控制事件边界；明确隔离 seed 入口不调用上游生成、语义写入异步及只读模式201不证明写入，外部导入须通过可写实例完成count/readback。未新增生产 HTTP 接口或修改M11运行行为。

- 2026-11-05：新增默认关闭的 S1-DG22 事实桥接：用原首可见正文及 M7 `SelectedAt` 的单调时钟差作为 T，只搬运完整真实 Mock 生成计时 D；排除取消、失败、重试与缓存回放。DG22 租约以 `CommitRegistered` 串行交接真实登记和预留；普通路径、真实释放与流式分块不变。新增决策/观测诊断字段及生产路径、排除和排空测试。

2026-11-04（B24 原型）：增加可选 staged 派发协调，消费 M8 本次真实本地规划通知，仅候选人群在原查询预算内等待，保留原 callback、错误、清理和工作计数边界；新增计划结论及真实派发前等待标量。无性能验收结论。

- 2026-11-04：modular 接管最终发送 context 的 adapter 调用边界；区分 pre-adapter skip 与已进入的真实调用，scalar 包装与派发提交分离，legacy 保持调用行为。

- 2026-11-04：新增可选 modular 请求协调器及其原子选择、失效查询取消和终态 join 契约；legacy 继续默认。

2026-11-04 candidate19-r2：独立 overlay 在冻结 v19 实际 handler 上复现三项缺口：语义 panic 漏 Response.Close、客户端取消时 Close 未结束即释放在途、缓存 cause 掩盖非取消故障。保留 v19 六源与原始失败；r2 提前登记响应所有权 defer，未采用响应先 Close 再归账，并收紧取消错误判定。协议无新增阈值、路由、头名或指标标签。

2026-11-04 candidate19：新增默认关闭的 L3/唯一上游等待重叠；只对流式 complete-replay Join leader 生效。保留唯一上游、先收完被取消的 Do/Close 再释放真实工作、独立取消成本/未知远端工作及原错误归因；平行 semantic span 不重复进入可加分段。访问行新增本地 `semantic_overlap_do_start_elapsed_ns` 到 Do-return 的调用区间，returned-status 在无响应时为 null；均不代表远端执行时钟。

2026-11-03 v16-doc：纠正 `GET /debug/cache` 被误写为管理密钥的文档错误，按实际 Router/handler 登记只读业务鉴权与 POST reset 管理鉴权；未改生产鉴权、白名单、fallback 或响应。业务/管理/无效凭据经隔离 overlay 的真实 Handler Router 验证。

2026-11-03 candidate14：登记 M8 workflow/pool、observer_workers_only slot hold 的自动 JSON 可见范围和原 request marker 两路写回传递；M11 生产接线、响应、鉴权及完整 trace 边界不变。

2026-11-03：复用 latency_phases 开关新增有界、无正文的真实请求事件及 M8 immutable scalar snapshot 访问日志。默认关闭；原完整 trace 限制及所有 HTTP 响应、缓存/路由、取消和预算不变。加入 HTTPAdapter context/httptrace 公有黑盒、开关等价、缓存/非流式/错误取消、缺测与迟到回调并发测试。

2026-11-01：流式与非流式语义写回显式传递当前请求最终查询结果，支持 M8 可选的歧义写回准入；不改 HTTP 路由、响应头、错误码及评分规则。

2026-10-29续：新增HTTP/1入口单调计时hooks与日志字段，复用/HTTP2保持不同测量资格。

2026-10-29：接通去重阶段样本到 M2 独立直方图；未观测阶段保持缺席。

2026-10-15：CPU诊断后，接入层复用请求内前缀哈希，随handler一并释放；规范化临时表满时保留已有在途条目，只跳过新条目保留，避免整体清空导致重复规范化。规范化字节、前缀键、选点与缓存质量规则不变。

- 2026-10-12：TTFT 残差增加成功完成门控；流式 EOF 截断、取消和错误样本不再写入 M7 校准窗口。启用预测保护时，Explain 候选增加只读 `prediction_guard` 对象，显露输出档位、保守 TTFT、残差样本/来源、信号年龄与选择原因。

2026-10-12：业务请求结束时释放规范化消息临时项，减少已完成唯一请求的内存保留；关闭L3时依据M8只读`SemanticEnabled`跳过语义输入拷贝，开启/shadow路径不变。

2026-10-09：仅在 L3 已构造时执行语义输入转换，移除关闭缓存对照中的重复 JSON/围栏分配，不改变开启路径。

2026-10-09：转发上游 `[DONE]` 前调用 M3 `MarkStreamComplete`，完成后的客户端取消不抢断有界连接收尾；SSE 内容、可见首字、usage、TPOT 和生成期间取消归因保持。

2026-10-09：complete_replay 在首个可见输出 Flush 后，合并已经缓冲的后续行的 Flush；下一行不完整或 DONE 时立即 Flush，不等待额外上游输入，字节顺序、SSE 边界与首输出即时性不变。live_fanout 沿用原路径。

2026-10-09：流式终止时在缓存写回、统计和日志之前一起释放并发与 decode/token 工作量；复用 handler 的一次性释放闭包，异常路径与 defer 仍兜底且不会重复发布容量释放。

| 日期 | 变更 |
|---|---|
| 2026-11-22 | 区分响应头前的可达性故障与已接单后的首个 SSE 事件超时，统一处理重试、工作释放和熔断记账。 |
| 2026-10-09 | DONE 后以同步 CloseWithReader 清理相同 SSE reader，复用 M3 收尾超时后才还池，避免无 EOF 永久占槽。逐块解码暴露观测改用一次锁阶段快照，保留未知有效位、新鲜度和同一观测时刻，不复制完整窗口。 |
| 2026-10-09 | 修复 SSE 可见正文判定：校验完整 JSON，仅接受 `choices[].delta.content` 的非空字符串/数组，遍历所有 choice；支持多行 data，不修改原始帧。保留逐块立即 Flush，不以元数据或不完整 JSON 计入可见 TTFT。 |
| 2026-10-09 | 常规 SSE 可见正文判定增加完整 JSON 校验后的零拷贝快速路径，复杂键回退原解码器；以原解码器对照随机结构、重复/转义/大小写键与错误类型，保证可见性和输出契约不变。 |
| 2026-10-09 | 撤回 v9 的借用读缓冲与解码观测字段复用，恢复 v8 实现；5000 RPS、30 秒、50/50 的 ABBA 复测未证明新增改动具有稳定收益。v9 代码与全部失败样本保留在实验目录，未修改输入、后端曲线或验收口径。 |
| 2026-10-08 | SSE 可见正文判定改为就地扫描，不再对每个输出块做 JSON 反序列化。role-only、空 content、空数组和 `[DONE]` 仍不算可见正文；非空字符串与非空 content 数组仍算。实例快照改到该块 Flush 之后，首 Token 时刻仍取收到该块的时间。精确未命中把已有 LookupResult 传给 L3，避免再哈希一次请求体。 |
| 2026-10-08 | 精确本机 dial 资源耗尽中立释放并停止跨节点重试，保留 502/失败统计，避免本机端口问题扩散为健康后端熔断；其它上游故障照常投票。 |

| 2026-10-08 | `routing.log_decisions: false` 跳过访问日志完整候选证据构造；保留选中节点 identity、预测 TTFT/queue/prefill、输出档位与服务曲线标量供完成校准和指标使用。未配置/true 保留完整证据；不影响调度与观测。 |
| 2026-10-01 | TPOT 服务曲线训练契约更新为 `completed_generation_v2`：SSE 解析按完整事件组装 data 行，支持 JSON 跨 SSE 行及任意 HTTP 分块；增加独立的 `mock_diagnostic` 样本来源与 `mock_output_work_unit` 单位，和真实 llama.cpp `timings` 分开校验；旧窗口不持久化，契约变更需重启以清空内存窗口。 |

| 日期 | 变更 |
| --- | --- |
| 2026-10-02 | **请求体上限改由配置决定（消费 M0 新增 `server.max_request_body_bytes`）**：此前上限写死 8 MiB，违反铁律 6。现由 `maxRequestBody` 每次请求读当前配置快照作为读取上限；**0 / 缺省 = 未配置** → 回落 8 MiB（`defaultMaxRequestBody = 8 << 20`），`/admin/reload` 换入新值后对后续请求立即生效；负值由 M0 `Validate` 拒绝。**未改动任何 HTTP 路由、响应头名或错误码 `code` 值**：超限仍在读取阶段被拒，仍映射为 `ErrBodyTooLarge` → `invalid_request_error` / `request_too_large` / HTTP 400（既有 `code` 值一字未改）。新增 `internal/api/request_body_limit_test.go`：超限被拒（400 且 `request_too_large`）、未超限继续进入解析（报 `invalid_json`）、不写该键时仍按 8 MiB 判定。 |
| 2026-10-02 | **修正 live fanout 的缓存后端归属（纯标签修正，`ttft_ns` 数值口径未变）**：`serveLiveSubscriber` 此前对订阅者的首个帧写出无条件写 `ttft_metric_backend_id="cache"`，而 `finish` 会把订阅者字段覆盖回 leader 的 `fields` ⇒ 一条**真跑过后端的**流式 MISS（`outcome=MISS`）会以 `routecache_ttft_seconds{backend_id="cache", cache_status="MISS"}` 进入 `/metrics`，违反本文件「不得把样本归入 cache 后端」与 `metrics.md` 的标签契约。现只在 `outcome=MERGE_WAITER` 时写该键；**M2 的指标名与标签集合未动，可调参数未新增，HTTP 路由、响应头名与错误码 `code` 值一字未改**。新增 `internal/api/live_stream_test.go` 的 `TestServeLiveSubscriberLeaderMissKeepsBackendAttribution`。**残留（本轮不修，属口径变更，需单独裁决）**：该路径 `first_visible_ttft_ns` 被订阅者时钟覆盖，而 `first_visible_ttft_ms` 仍是 leader 时钟，成对字段不同源。 |
| 2026-10-02 | 增加默认关闭的 L3 逐请求轨迹契约：需显式环境变量、loopback、`test-*` tenant/model；访问日志按 request ID 关联，M8 记录决策阶段，业务响应不增加诊断内容。 |
| 2026-10-02 | 增加默认关闭的 `/__test/cache/seed` 隔离测试入口：仅环境开关显式启用、loopback、业务鉴权、`test-*` 租户及配置模型下可写；通过 M8 正常键构造与 `Store` 预置，不改变缓存策略。 |
| 2026-10-02 | 登记可选 Mock 阶段响应头消费与完成后校准链路：来源、单位、有效性检查及仅影响后续请求的生命周期；不将客户端总 TTFT 作为 Prefill 样本，不读取离线日志。 |
| 2026-10-01 | 在访问日志中新增决策开始/结束、首次派发与派发尝试 elapsed 毫秒字段，并只读记录 M7 的预测 queue/prefill、TPOT 基准及 service amplification；elapsed 由网关本地单调时钟从请求接收起算。它与 Mock 的 request-stage 日志使用既有 `X-Request-Id` 配对，跨进程只关联请求，不相减时间值；不改变业务响应字段。 |
| 2026-10-01 | 后端请求的访问日志与完成校准增加 `backend_identity_generation`：由所选 M7 决策候选复制 M4 的身份代次，并在完成时原样传回 M7。它不暴露 URL、backend model 或提示词；M11 不自行比较拓扑或管理残差生命周期。缓存回放、合并等待仍不形成残差样本。 |
| 2026-09-30 | 新增可显式启用的 live singleflight SSE fan-out，响应头与访问日志记录 `delivery_mode`；`complete_replay` 仍为默认。生产者使用 flight-owned context，leader 与 waiter 独立写出；仅完整 SSE event 被转发，partial stream 不写缓存。 |
| 2026-09-30 | **记录完成请求预测残差**：访问日志新增 TTFT/TPOT `实测 − 选中后端预测` 残差与有效位，正值代表预测低估；请求本身携带 `backend_id` 与 `output_class`，供离线按后端 × 档位聚合。回放/合并等待者、缺失预测或缺失实测不记为零。字段只在完成/收尾时追加，不读取未来信息、不改变决策。 |
| 2026-10-01 | **对齐 first-visible TTFT 预测反馈阶段**：真实流式路径仅在首个可见内容帧到达时更新 M7 TTFT/纯 decode 观测并记录 `first_visible_ttft_ms`；role-only SSE 帧不作为首内容。兼容 `ttft_ms` 继续记录首 SSE 数据帧。残差使用 `first_visible_ttft_ns − predicted_ttft_ms`。 |
| 2026-09-29 | 增补缓存结果细分：请求日志和新响应头 `X-Cache-Outcome` 显示 `STORED_HIT` / `MERGE_WAITER`；`X-Cache-Status` 保持既有 `HIT` / `MERGED` 枚举。缓存回放日志追加 Join enter/wake、leader complete、首次成功写入 Unix 纳秒时间戳。`/debug/instances` 增加 `signals.metrics_scrape_success`、`metrics_scraped_at_unix_ms` 与 `metrics_scrape_age_ms`，并暴露各 backend field 有效位。 |
| 2026-09-29 | **缓存回放可观测性**：首次成功写入缓存回放响应体时记录既有 TTFT 指标（指标 backend 标签为 `cache`）；流式与非流式缓存写入错误/短写传播至 access log 的 `error` 与 `delivery_complete=false`。已提交的 HTTP 状态仍记录实际发送状态。新增接口回归测试。 |
| 2026-09-27 | **流式转发的写出粒度：按 SSE 事件一次 `Flush`（M11 传输路径，纯内部改动，对外字节序列不变）。** —— 本行（b14/M11 重建件）已由原作者核对：**内容与原意一致**，但重建时遗漏了两项限定，现以原件替换。原件见本表下方同题的一行（标注「已由原作者核对并复原」）。 |
| 2026-09-27 | **裁决 1~4 的落地：解码窗口双减法结构性修复 + 前缀命中逐请求上报（A4 接线）+ D8 下界与缺口暴露 + M12 两行装配（M11 侧）。** ① **裁决 1（解码窗口）**：`GenMS` 改为**两个时刻相减**（新增 `firstTokenAt`，`firstTokenMS` 由它派生 ⇒ TTFT 数值语义不变），**删除** `decodeObservationInput.QueueWaitMS` 与 `decodeMS = GenMS − QueueWaitMS`——结构上不存在可减错的东西。新增两道防线：`TestDecodeObservationInputHasNoQueueField`（反射守字段，防止有人把排队字段加回来）与 `TestDecodeWindowDoesNotSubtractQueueWait`（用实测数字 2223/1492/109 与后端 20.5787 守数值）；既有 `TestInclusiveAndPureTPOTShareTheSameInputs` 与 `TestDecodeObservationReasonOrder` 按新语义改写（旧断言依赖缺陷本身）。**实测复核**（llama.cpp，24 条并发流式）：12 条有效样本全部 `consistent=true`、比值 ∈ [0.99910, 1.00060]，其中**4 条是排队后被放行的请求**（`queue_wait_ms` 711/763/821/836ms）——修复前被压低的正是这一批。**卡尺退出账（义务）**：12/24 退出，全部是 `no_last_token`（排队超时 503、从未接触后端），`gen_ms_le_0` = **0**；并记明"该比值只能在访问日志面统计"（派发前被拒的请求没有 `backend_id`，M2 拒写空标签 ⇒ `/metrics` 只含已派发请求）。② **前缀命中收益（A4 的 M11 半边）**：`timings` 解析改为**每请求一次、两处使用**（末 Token 锚点 + `Scheduler.ObservePrefixHit`），并新增三个访问日志字段 `prefix_unit_valid` / `prefix_unit_ms` / `prefix_unit_reason` 把这一口的返回值暴露出来。**实测的诚实结论**：接线已生效且每请求都有具名原因，但 llama.cpp 在前缀缓存热起来后**每个请求都是 `prompt_n=1`**（实测 `cache_n=237, prompt_n=1`）⇒ 逐请求单价**在稳态下永远不可估计**（A4 下限按设计拒绝它），而聚合兜底 `TimingPolicy.AggregateUnitMS` **既无 M0 键也无 M12 接线** ⇒ `prefix_saving_ms` 仍为 `unavailable`。**这是 M0/M7 的缺口，不是 M11 的接线缺陷**；收口方案见上文小节（M0 新增聚合键 + M12 装配 / M7 改为保留上次聚合理 / 或接受不可得并如实声明）。③ **裁决 2（D8 下界）**：明确 `routecache_capacity_release_wakeups_total` 是唤醒数的**下界**（丢弃 `unspecified` 档）；为让"丢弃量"在运行时可见，`queueSnapshot`（`?explain=` 的 `queue` 对象）新增 `release_events` / `release_coalesced` / **原始六键 `release_wakeups`** / **`release_wakeups_unspecified_total`**（纯新增键）。**实测**（llama.cpp 压测）：`short|false = 5`，其余五键 0，`release_wakeups_unspecified_total = 0`，与同一时刻 `/metrics` 的 `{coalesced="false",lane="short"} 5` **逐位相等** ⇒ 透传 1:1、该流量形态下下界等于总数。④ **M12 两行装配（授权代改，已说明）**：`qc.MaxRedispatchAttempts`（缺陷 D2）与 `sc.Timing.MinPromptTokensForUnitRate`（A4 的单价下限）从 M0 装配进 M7——此前两键都是"配置被接受但从不生效"。**未改动任何 HTTP 路由、响应头名、错误码 `code` 值、既有字段名或含义。** |
| 2026-09-27 | **流式转发的写出粒度：按 SSE 事件一次 `Flush`（M11 传输路径，纯内部改动，对外字节序列不变）。** ✅ **本行已由原作者（b14 执行方）核对并复原**：原始行文本在 2026-09-27 的一次编辑中被误替换（残片一度粘在本表上一条变更行的末尾），b14/M11 曾按同文件小节「流式转发的写出粒度」重建；现按原作者原文覆盖，并**补写判据措辞与一条独立佐证**。⚠️ **判据措辞（不得省略）**：该收益只在"后端不出力"的对照臂上出现；**真实节奏臂（Mock `-base-latency-ms 120 -tpot-ms 4`）上 TTFT/TPOT/E2E 三项全部无可分辨变化 ⇒ 不作为 TTFT P99 / TPOT P99 判据的贡献**。独立佐证：由正式面日志重建的 mock-a 纯解码 TPOT 与并发的关系显示，真实臂的 per-token 代价由**后端放大**决定（斜率 0.03~0.34 ms/并发），**网关侧写出粒度不在这条链的瓶颈上**。原文如下。① 转发循环此前**逐行** `Flush`，而一个输出增量是"数据行 + 结束空行"两行 ⇒ 每个增量烧两次 `write` 系统调用与两个 TCP 段（`TCP_NODELAY` 下每次 `Write` 立刻出段）。现在：读到数据行立即写；若它的结束空行**已经在读缓冲里**，与数据行合并到**同一次** `Flush`（判据只用已到达的字节，绝不为了合并而等待；也绝不把空行推迟到下一次——事件在空行处才被派发，推迟会让客户端首 Token 回调延后一个分量）。② **实测（同一请求集、同一后端参数、零失败/零截断，N=2000×3 轮）**：Mock `-tpot-ms 0` 高速臂上纯解码 TPOT P50 `0.118~0.134ms → 0.076~0.080ms`（**−35%**）、decode 窗口 P50 `30.7~32.3ms → 19.7~20.5ms`、E2E P50 `32.4~39.6ms → 21.8~22.9ms`（**−31%**）、吞吐 `214~245 → 337~362 req/s`；Mock `-tpot-ms 4` 真实节奏臂上 TTFT/TPOT/E2E **全部无可分辨变化**（TTFT P50 151.0 vs 150.9~151.1ms）。两臂 TTFT 均无可分辨变化。③ **同时登记一条实测坑**：`bufio.Peek(n)` 在缓冲里少于 `n` 字节时会**阻塞读一次上游**——用 `Peek(2)` 判断空行会把 TTFT 推迟**整整一个 TPOT 区间**（实测 +4.4ms），而 E2E 与吞吐完全不变（延迟被下一个 chunk 的到达吸收）。因此 `Peek` 的 `n` 必须限制在 `reader.Buffered()` 以内。④ **顺带修掉一次每行的字符串分配**：`strings.TrimSpace(string(line))` 改为 `bytes.TrimSpace(line)`（判定等价，不再为每行分配一个 `string`）。⑤ **对外契约不变**：同一请求在改动前后的完整 SSE 正文逐字节相同（归一化随请求变化的 `id` / `created` 后比对），`[DONE]` 与数据行数量一致。 |
| 2026-09-27 | **真机 TPOT 零样本缺陷修复（`timings` 锚点）+ D8 唤醒指标接线 + `tpotWindow` 并发写崩溃修复 + F11 释放点收口（M11 侧一轮三项，纯 M11 改动）。** ① **真机 TPOT 零样本**：`decode_observation.go` 新增 `decodeAnchor*` 枚举（`usage` / `timings` / `none`）与访问日志字段 `decode_anchor`；`cache_handler.go` 的 `streamCollector` 新增 `timingsChunk`（保留**最后一个**带 `timings` 的 data 行原文，`bytes.Contains` 预筛，**不做逐块 JSON 解析**）；`server.go` 的 `recordStreamMetrics` 改为 **`usage` 优先、缺失时回退 `timings.predicted_n`**，每请求**恰好解析一次**末块。**`decode_anchor` 是独立字段而不是新的 `reason` 取值**（`reason` 的 7 项枚举是 M2 冻结口径，新增取值属于改 M2 契约）。`tpot_pure_ms` 仍然**只由** `newDecodeObservation` 计算（`timings.predicted_n` 只是锚点来源，不形成第二处除法）。**未注入 `stream_options`**（`timings` 无条件返回，注入只会改变对外上行契约）。**实测**（llama.cpp `127.0.0.1:9101`，客户端不发 `stream_options`，网关 `127.0.0.1:18099`）：`decode_anchor=timings reason=ok tpot_pure_valid=true tpot_pure_ms=14.881889763779528 decode_ms=1890 completion_tokens=128`；`/metrics` 上 `decode_observation_total{reason="ok"}=11`、`decode_tpot_seconds_count=11`（改动前真机恒为 0）。② **交叉校验字段（只报告，不参与计算）**：新增 `backend_tpot_pure_ms` / `tpot_crosscheck_ratio` / `tpot_crosscheck_consistent`（M7 的 `PureTPOTCrossCheck`，默认 5% 相对容差）。实测 10 条 `timings` 锚点样本中 9 条比值落在 `0.9988 ~ 1.0000`。**同时登记一条 M11 解码窗口缺陷（只报不改）**：`genMS = nowMS − ttft` 已不含网关排队，而 `newDecodeObservation` 又减一次 `queue_wait_ms` ⇒ **排队时长被减两次**，1 条样本比值 3.04（`ttft_ms=3676 duration_ms=5899 queue_wait_ms=1492` ⇒ `genMS=2223`（与后端窗口吻合到 0.02%）⇒ 记录 `decode_ms=731`）。修它属于改冻结 §1 的分子口径，故不在本轮修改。③ **D8**：`routecache_capacity_release_wakeups_total` 此前**有家族无生产者**（两次队列饱和压测后 `/metrics` 上零序列）。新增 `StatsCollector.syncCapacityReleaseWakeups`，在每个采集周期把 M7 的 `QueueStats.ReleaseWakeups` **按 `(lane, coalesced)` 差分透传**；队列未启用时不写任何序列；M11 **不自己数一遍**、也不把 `unspecified` 档塞进 M2 标签。实测（24 条并发流式请求压满队列）：`{coalesced="false",lane="short"} 2`、`{coalesced="true",lane="short"} 1`。④ **`tpotWindow` 并发写（会杀进程）**：`observeDecode`（请求 goroutine）与 `flushDecodeTPOTQuantiles`（采集 goroutine）此前无锁并发访问同一张表，实测以 `fatal error: concurrent map writes` 整进程退出（该轮 240/240 请求失败）。新增 `tpotMu` 覆盖**整张表 + 环形样本**，flush 改为"锁内算分位数、锁外写 Gauge"，两把锁不嵌套。新增回归用例 `decode_tpot_window_concurrency_test.go`（8 写者 × 500 互异键 + 紧循环 flusher，并断言窗口数/样本数/分位数完好）；本机 `-race` 不可用，判据由 `go test -overlay` 的变异验证给出（去掉锁后该用例立刻以 `fatal error: concurrent map iteration and map write` 退出）。⑤ **F11**：`Server.releaseWork` 不再并排调用 `work.Finish()` 与已废弃的 `Scheduler.NotifyCapacityRelease`，改为**一次** `Scheduler.FinishWork(work, instanceID, class)`（M7 把"先减计数、再出锁发布"写死在实现里；`FinishWork` **不触碰** M7 预留账本，再减一次会偷掉别的在途请求的预留）。**未改动任何 HTTP 路由、响应头名、错误码 `code` 值与既有日志字段语义。** |
| 2026-09-27 | **Ruling 3 后续：五个 M7 透传键的排除**依据**由"猜不出来"改为"冻结表未声明"（授权问题，不是能力问题）。** ① **裁决规则**："以冻结投影表声明的映射为唯一仲裁；表里没有的，该键保持在排除之外，并可长期挂着。" ② **逐字核查结果（`FROZEN-INTERFACES.md`，2026-09-27 实测 grep，逐条可复核）**：`eta` / `eta_ms` **未出现**；`capacity_tokens_per_second` **未出现**；`capacity_work_waiting` **未出现**；`waiting_requests` **未出现**；`capacity` 只出现在 §6 的 `capacity-release` **事件契约**与 §7 的 `routecache_capacity_release_wakeups_total` 指标名里（**不是**本处 `capacity_source` 的值键）；`budget` 只作为 `ttft_budget_ms` / `tpot_budget_ms`（§2 第 62/63 行，那是**另外两个已纳入收敛的键**）与 §3 枚举里的 `admission_*_budget` 出现；`service_curve` 只出现在 §0 的 owner 行与 §2 第 61/69 行的**语义描述**里（"来自 `service_curve`"），**没有**把 `service_curve` 声明为某个投影面上的值键；`Kind` **冻结表根本没有这一列**（唯一的 `kind` 是 §7 的 Prometheus 标签名 `kind ∈ {ttft, tpot}`，与投影键的类型无关）。③ **前提核查（"某文件里没有"≠"不存在这样的声明"）**：先做**仲裁语料的存在性核查**（2026-09-27，仓库 + `_b14` 全范围）——(a) **没有任何文件以"冻结投影表 / 投影表 / 冻结字段表"为名或为标题**； (b) 唯一带 `Kind` 列的是**实现自己的** `projectionBinding` 登记表（`internal/api/projection.go`，13 条），它**自指**（同一文件既是语料又是消费者，用它仲裁等于"判据期望值取自被测实现"，是本会话明令禁止的），**且它也没有声明这五个键**（`budget` 只命中 `ttft_budget_ms` / `tpot_budget_ms` 这两个**另外的**键）；(c) `verify/frozen8_check.py` 只有三张**键名清单**（§2 十字段 / §5 四元组 / §8 per-instance），**没有值键的 Kind 列**，其输出表的"JSON 类型"列来自**运行期观测**（探针 `CANDIDATE_KINDS`）；(d) `_b14/l3/audit-*.json` 里的 `kind` 是**语料行的类别**（100 处命中全是**红鲱鱼**），`docs/interfaces/metrics.md` 的 `kind` 是 Prometheus 标签名（无关）。**⇒ 被点名的独立"冻结投影表"在仓库与 `_b14` 范围内不存在。** ④ **结论**：五键**保持排除**，依据**升级为"无仲裁语料"**（而不只是"某个文件里没有"）＋"沿用 `FROZEN-INTERFACES.md` 时它对五键亦未声明值键"。**任何纳入都必须先改冻结表**（由 owner 统一改并广播），M11 不得自行补映射——**为凑覆盖率去猜映射等于把 R1 的缺陷重造一遍**（代价已付过一次：猜出来的别名把 `eta_ms` / `capacity_tokens_per_second` / `capacity_work_waiting` 三个 pristine 键清成了 `null`）。④ **残留风险（不得弱化）**：这五个键的自洽**只靠构造保证**（重映射调用点唯一 + `remapPassthroughSources` 幂等），**不靠任何机械判据**；机械防线只有用例，覆盖的是构造出来的输入、不是不变量。实测代价见上面"`remapPassthroughSources` 被施加两次"条：五键在真有来源时被写成 `unavailable`，而 R2/R3/R4 **全绿**。⑤ **新增看门用例** `TestPassthroughKeysStayExcludedWithADocumentedBasis`：① 五键仍在排除表里（不得被悄悄移除而"看起来覆盖率变高"）；② 每条理由必须写明"冻结表未声明"（不得退回"猜不出来"这种能力性措辞）；③ 实现侧与测试侧键集合逐键一致。 |
| 2026-09-27 | **T-2 修复：L3 预算门的时间作用域（作用域受限的 deadline，只作用于 L3 这一次查询）。** ① **问题（实测）**：M8 的预算门 `semanticCache.admitStage2` 要求**父上下文带 deadline**（`time.Until(parent.Deadline()) < MinStage2Budget` ⇒ 不发起第二阶段），而 M11 传进去的是 `backend.WithRequestID(r.Context(), …)`——**没有任何 deadline**（插桩实测 `r.Context().Deadline() ok=false` ×4、`parent.Deadline() ok=false`）⇒ 那道门**结构上不可能触发**：`cache.l3.min_stage2_budget_ms` 被解析、被校验、**从未生效**（"配置被接受但从不生效"的又一实例）。② **处置**：在 `handleChatCompletions` 的 L3 调用处派生**子上下文** `context.WithDeadline(ctx, start.Add(budget))`，**只给 `LookupSemantic` 这一次调用用**，随后立即 `cancel()`；`Join`、选点与上游调用**继续用原来的 `ctx`**。`budget` 取自**已有的** `cache.l3.query_budget_ms`（新增内部函数 `l3QueryBudget(cfg)`，**不新增配置键**；L3 未启用 / 未配置 / 为 0 ⇒ **不装 deadline**，行为与引入本项之前逐位一致）。deadline **锚在请求起点** `start` 而不是 L3 调用时刻，`time.Until(dl)` 才会随处理时间递减——这正是门能触发的条件。③ ⚠️ **绝不能把 deadline 装在主请求 ctx 上**：L3 预算是几十毫秒量级而真实推理要**数秒**，那样会让**每一个正常请求**在处理到数十毫秒时被取消（客户端看到取消/失败），直接违反"零客户端取消、零未完成请求"。④ **反向判据（插桩实测，修后）**：`A handler: r.Context().Deadline() ok=false` 仍然成立；`C at L3 call: main ctx.Deadline() ok=false | l3ctx.Deadline() ok=true remaining=19.997s`；`B admitStage2: parent.Deadline() ok=true until=19.9936s`。⑤ **行为变化（必须记账）**：L3 查询的截止时刻现在**从请求起点起算**，因此 (a) 门可触发——实测 `min_stage2_budget_ms=19999 / query_budget_ms=20000`（且 `stage1.enabled=false` 以免请求被本地阶段先否决）⇒ `skips.budget=1…3`、`stage2_runs` 5/6，对照 `min_stage2_budget_ms=1` ⇒ `skips.budget=0`、`stage2_runs=6/6`；(b) 慢查询的有效时限比"从调用时刻起算 `query_budget`"更紧（remaining ≤ query_budget，取二者较早者），随之为 failure-open 的跳过可能变多。⑥ **取消幂等性（实测）**：同一批请求在 L3 启用、stage1 关闭时**全部 200 且响应体完整**（无客户端取消）；子上下文取消**不向上传播**，且 M8 的异步 profile 与索引刷新用的是 `context.Background()` / 后台 ctx（不是本次传入的请求 ctx），故不受影响。⑦ **测试**：`internal/api/l3_deadline_test.go`（三条作用域判据 + 预算来源 + 门触发算术）。⑧ **未改动**：`internal/cache/semantic.go`（冻结文件）**一字未动**；HTTP 路由、响应头名、错误码 `code` 值、既有字段名与含义均未改。 |
| 2026-09-27 | **E2 收尾缺陷修复：`remapPassthroughSources` 被施加两次，把 `live` 洗成 `unavailable`（M11 自查发现，非外部报告）。** ① **现象（插桩实测）**：候选行的 `budget_source` 在 M7 明确报 `candidates`（有来源）时，投影出来却是 **`unavailable`**，而同一次响应里 `budget_provenance = m7_budget_candidates`——**来源名说"来自 M7 的候选参考量"，真伪却说"没有来源"**。探针逐字记录：`raw "candidates" -> classify "live"` 紧接着 `raw "live" -> classify "unavailable"`。② **根因**：E2 把 R2/R3/R4 的收口点搬到行末时，**留下了**中途那一次 `remapPassthroughSources(m)` 调用 ⇒ 同一行被重映射两次；第二遍的输入已经是冻结三值（`live` 不在 M7 的词汇里），`frozenSourceOfM7*` 的 default 分支把它判成"没有来源"。③ **处置（两层）**：(a) 删掉中途那次直接调用——重映射的调用点只能有一个，它属于收口点 `finalizeProjectionRow`；(b) 让 `remapPassthroughSources` **本身幂等**——取值已经是冻结三值之一就跳过。第二层是结构性防御：本表的取值与 M7 的词汇不重叠（唯一交集 `config` 的映射是恒等），因此短路不改变任何合法取值的结果，只把"重复施加"从破坏性变成无害。④ **为什么现有断言全放行**：这五个透传键按裁决 3 **被排除在 R2/R4 之外**（值键只能猜），而 `unavailable` 又是合法三值 ⇒ R3 也放行。**"排除"换来的代价就是这类缺陷必须由专门的用例守**——本次新增 `TestFinalizeProjectionRowIsIdempotent`（同一行跑两次必须逐键相同，且真有来源的透传键必须保住 `live`）与 `TestPassthroughSourceKeepsProvenanceThroughTwoPasses`（来源名不得被二次映射清空）。⑤ **同时失效的一条自述**：本文件同日关于"保证点是**幂等**的"的说法在当时**不成立**（幂等性只在补上第 (b) 层之后才为真）；现已在实现注释与用例中同时钉住。⑥ **未改动**：R2/R3/R4 的判据、三张登记表、各投影面的键集合、HTTP 路由与错误码一字未改。 |
| 2026-09-27 | **E1/E2/E3 修复 + 来源名命名统一 + 保证点改为逐面结构（上级追加裁决）。** ① **E1（候选行 `confidence` 非法为 `null`）**：删掉 `sourceValueAliases` 里的 `"metrics_confidence": "confidence"`。那条别名让 `metrics_confidence_source` 跨面指向一个**同名不同义**的键——候选行上 `confidence` 是 §4 的**字符串枚举**，`instances[].signals` 面上 `confidence` 是 D3 的 **M4 0..1 可空浮点**，因此自洽收敛在候选行上把一个合法枚举清成了 `null`。删掉之后候选行的 `confidence` 由**新增别名登记表** `candidateRowEnumAliases` 从 `signal_confidence` 取值，不可用时发 §4 自己的哨兵 **`invalid`**（依据：冻结表 §4 的定义行「`high`（样本 ≥ 配置下限且非 stale）/ `medium` / `low` / `invalid`（无样本或 stale）」——`invalid` 逐字就是"无样本或 stale"，即"这个值不可用"的**合法编码**，不是 `null`）。同时把 `confidence` 加入 `frozenEnumSentinels`（只把**字符串**空串换哨兵，因此 `signals` 面的浮点/`null` 不受影响），并把 `confidence` 登记进 `candidateRowOmittedRuntimeKeys`，阻止 signals 面的浮点 `nil` 落进候选行。② **E3（候选行来源键悬空）**：候选行上 `metrics_confidence_source = "unavailable"` 而候选行**没有** `metrics_confidence` 值键 ⇒ 来源键给一个不存在的值键作证。新增登记表 `candidateRowOmittedRuntimeKeys`（逐键带理由），候选行不再合并这两个键。**没有**写成"凡值键不存在就删来源键"的通用规则：M7 的五个透传键（`eta_source` / `capacity_source` / `waiting_requests_source` / `budget_source` / `service_curve_source`）在候选行上正是"没有同名值键"的形态，而它们被裁决 3 明确要求**保持排除**，通用规则会顺手删掉五个不该删的键。③ **E2（保证点只覆盖了三分之一个面）**：`enforceSourceConsistency` 此前只接在 `?explain=` 的候选行分支里，`/debug/instances` 的两个面（`instances[]` 与 `instances[].signals`）**完全没有** R2/R3/R4 保证。现在改为**逐面唯一收口点** `finalizeProjectionRow(face, row)`：候选行在**完全构造好之后**统一跑（不再放在中间，否则 `prefix_hit_tokens_source` 这类"保证点之后才写进去"的来源键落在线外），两个实例面在写出去之前把结构体面转成 map 面并逐面跑同一函数。新增**投影面登记表** `projectionFaces`（`explain.candidates[]` / `instances[]` / `instances[].signals`）与 `isRegisteredProjectionFace`；配结构自查看门测试 `TestEveryProjectionFaceIsRegisteredAndConsistent`——它从两个响应里**机械枚举**出所有带真伪装置的行（判据：含 `*_source` 或 `*_provenance` 键），逐条要求已登记并逐面断言 R2/R3/R4；**新增一个投影面却忘了接线 ⇒ 该测试失败**，而不是靠人记得。⚠️ **可见副作用**：两个实例面的对象键序由"结构体字段序"变为"字典序"（`structToJSONMap` 用 `UseNumber` 保住字面量精度，键集合与取值逐位不变）；按 JSON 语义消费无影响，**以字节比对诊断响应的脚本需按 JSON 比较**。④ **来源名命名统一**：M7 五个透传键的来源名由 `<x>_source_provenance` 改为 **`<x>_provenance`**（`remapPassthroughSources`）。理由是可判定的：一个按 `<x>_source ⇒ <x>_provenance` 规则推导的校验器会因为这 5 个键命名不一致而**静默跳过它们**，命名不一致正是校验器出现盲区的机制；候选行其余 8 个来源名本来就是 `<x>_provenance`，统一之后"每个 `*_source` 都有一个同名来源名"成为可机械检查的规则。这 5 个键全是新增键，**无向后兼容风险**。⑤ **两类豁免的登记（并且豁免必须付费）**：新增 `sourceKeysExcludedFromConvergence`（裁决 3：M7 五个透传键，值键只能靠猜 ⇒ 保持排除并登记理由）与 `pristineValueKeysNotConverged`（裁决 1：`metrics_confidence` 是既有已发布键，不可用时编码 `0` 是既有语义，改成 `null` 必须走独立提案）。**豁免的代价是必须有一个同值、编码诚实的替代键**：`metrics_confidence` 的诚实编码由同面的 `confidence`（可空浮点）承担，两者同源，因此"这个数有没有来源"仍然可判定；`signals` 面的 `metrics_confidence_source` 仍如实写 `unavailable`。**验证器请从 `internal/api/projection.go` 解析这两张表**（不要硬编码）：按基名规则配对的检查器会把 (`metrics_confidence = 0`, `metrics_confidence_source = "unavailable"`) 判成 R2 违约，那是**探针的盲区**而非实现的错。⑥ 测试侧同步：`frozenSourceValueAliases` 删除同名别名、新增 `frozenSourceExcludedKeys` / `frozenPristineValueKeys` / `frozenSignalConfidences` / `frozenProjectionFaces`（**测试自己声明**，不引用实现的映射）与 `TestExplainCandidateHasNoDanglingSourceKey`。⑦ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值、既有键名与既有键的编码**。 |
| 2026-09-27 | **冻结 §8-(b)：`?explain=` 的三个 per-instance 条件键改为恒出现（上级裁决）。** ① **问题**：`slots` / `decode_throughput_tok_s` / `signal_ts_ms` 此前是**条件写**（只在有来源时才写入整个键），因此在"还没跑完过一次流式请求"的进程上三个键一起消失，§8 的「必须包含」只满足 **9/12**（独立核验在真实 HTTP 响应上实测）。② **处置**：三键**恒出现**；没有来源时值写 JSON **`null`**（**绝不写 0**——`slots: 0` 会被读成"没有解码容量"、`decode_throughput_tok_s: 0` 会被读成"后端停滞"，都是不会报错的假事实），原因写在配套的 `slots_source` / `decode_throughput_source` / `signal_ts_source` 上，取值 `"unavailable"`。③ **一致性（新增断言）**：值键非 `null` ⟺ 来源不是"不可用"写法；字符串 `"unavailable"` 只允许出现在 `*_source` 键上（数值键不得被写成字符串，否则会破坏 §8 的类型契约）。④ **不得覆盖真值**：`?explain=` 候选行上 `signal_ts_ms` / `decode_throughput_tok_s` 还有一路来自**服务曲线单元格**的真值（`item` 结构体自带），有值时以它为准并把来源记为 `service_cell`，绝不用 `null` 覆盖。⑤ `/debug/instances` 的 `signals` 新增 `slots_source`（与前两个 `*_source` 同名同源，两个诊断面共用一个 `instanceRuntimeFacts`）；该面上三个值键仍按既有 `omitempty` 语义在无值时**不出现**——§8 的「必须包含」约束的是 `?explain=` 的候选行。⑥ **未改动任何既有键名、含义、HTTP 路由、响应头名或错误码 `code` 值**；`decode_throughput_source` 的既有取值（`fresh` / `last` / `cluster` / `min` / `none`）**原样透传**，其中 `none` 与 `unavailable` 表达同一个条件（该实例没有可用的吞吐估计）。 |
| 2026-09-27 | **M11 侧接线：纯 decode TPOT 唯一口径 + 服务曲线窗口上报 + `/debug/instances` 纯新增字段（用户 11 步实施顺序的第 1~2 步）。** ① **TPOT 五处同源**：流式收尾现在只算两次数——`tpotMS`（**含网关排队**，已发布口径，只喂访问日志 `tpot_ms` 与 M2 `tpot_seconds`）与 `pureTPOTMS = registry.PureDecodeTPOTMS(decodeMS, completionTokens)`（**纯 decode**，唯一口径）。`pureTPOTMS` 同时落到：访问日志 `tpot_pure_ms`、M2 `ObserveDecode`（签名已改为接收给定值，M2 不再自己除）与 `decode_tpot_p95|p99` 滚动窗口、M4 `OnRequestDecodeUnit`（`EWMATPOTMS` 因此变成纯 decode 口径）、`?explain=` 的窗口读数、M7 服务曲线的 `{后端 × 档位}` 窗口。**修掉的既有差异**：M4 此前拿的是含排队的 `tpotMS`，与 `tpot_pure_ms` 相差可达一个量级。② **命中/回放不产生观测**：`reportDecodeObservation` 在 `cache_status ∈ {HIT, MERGED}` 时直接返回——回放请求没有真实的后端 decode 阶段，喂进窗口会同时压低 TPOT 与 TTFT 均值，让"命中率高"看起来像"后端变快了"。③ **新增 `reportDecodeObservation`**：把一次观测（实例、档位、TTFT、排队、输入/输出 Token、纯解码时长、纯 decode TPOT 及其有效位与原因）上报给 `Scheduler.ObserveDecode`；**M11 只上报事实**，聚合/拐点/预算/选点全部留在 M7（接入层不做任何过滤、评分、准入或排队判定）。新增 `decodeObservationReason` 给出稳定原因标签（`ok` / `no_first_token` / `completion_tokens_le_1` / `gen_ms_le_0`，供 M2 的 `decode_observation_total{reason}` 使用，**只许新增**）。④ **`/debug/instances?explain=<model>` 纯新增字段**：每个候选新增 §2 的十个字段（`predicted_ttft_ms` / `predicted_tpot_ms` / `ttft_budget_ms` / `tpot_budget_ms` / `ttft_slack_ms` / `tpot_slack_ms` / `violation_reason` / `signal_confidence` / `prefix_saving_tokens` / `projected_decode_load`）与配套读数（`projected_decode_tokens` / `projected_active_streams` / `predicted_queue_wait_ms` / `predicted_prefill_ms` / `service_amplification` / `budget_source` / `service_curve_source` / `tpot_caliber` / `knee_concurrency` / `sample_count` / `confidence` / `signal_ts_ms` / `inflight_output_tokens` / `decode_throughput_tok_s` / `prefix_hit_tokens` / `prefix_hit_valid`）；顶层新增 `service_curve` 对象（`enabled` / `strategy` / `description` / `cells`）。**既有字段名与含义一个未改、一个未删**。⑤ ⚠️ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值、既有访问日志字段语义或 `X-Cache-Status` 取值**。⑥ `/debug/instances` 的 JSON 结构**归 m11-project 流所有**（共享接口冻结表 §0），本行的字段集合来自该表 §2/§8；后续如有合并，以该流的结构为准，**字段名不得改**。 |
| 2026-09-27 | **第 6 步「一次入队 + 容量释放精准唤醒」的编排侧改动（纯编排，决策仍全部在 M7）**。① `Server.awaitRedispatch` 由"`queue.Wait` → `Pick` → 失败再入队"的循环改为**单次** `Queue.Enqueue(ctx, class, dispatch)`：`dispatch` 就是 M7 既有的 `Scheduler.Pick`，放行与"原子复检 + 选点 + 租约"是同一步，因此**请求只入队一次**、`queue_reentries` 恒为 0 或 1、`Pick` 调用次数 <= `1 + routing.queue.max_redispatch_attempts`。**判定逻辑一行都没有搬进 M11**（M11 只是编排）。② 新增 `Server.releaseWork`，在 M4 的 `WorkTicket.Finish`（两处调用点：重试前的归还与请求结束的 defer）之后紧接着调用 `Scheduler.NotifyCapacityRelease` 发布 capacity-release 事件；**顺序是共享契约**：先减可见计数、再唤醒（先唤醒后释放会让被唤醒的复检必然落空）。③ 访问日志新增四个字段（`queue_pick_calls` / `queue_redispatch_attempts` / `queue_capacity_reason` / `queue_capacity_admission_reason`）；`queue_reentries` 的语义由"重新入队次数（含第一次放行）"改为"入队后是否发生过重新派发"（恒 0/1）；**`queue_reject` 的取值集合与既有字段名一字未改**。④ 503 现在带**明确容量原因**：由 M7 的准入判定给出（`FilterReason` + 准入拒绝原因枚举），不是从中文文案反推。⑤ 复检用尽（`routing.ErrQueueRedispatch`）**复用** `queue_reject=wait_timeout`：M2 的 `queue_rejected_total{reason}` 标签枚举是 Grafana 红线，不新增取值；与"等满窗口"的区别由 `queue_redispatch_attempts` 表达。⑥ **不新增任何错误码 `code` 取值**，429/503/499 的映射与 `Retry-After` 不变。 |
| 2026-09-27 | **`/debug/instances` 与 `?explain=` 新增守卫四元组与联合决策字段（纯新增，未改动任何既有字段名或含义，未改动任何 HTTP 路由/响应头/错误码）。** ① 每个实例新增 `slots` / `guard_state` / `transition_reason` / `sample_count` / `baseline_age_ms`（B15 共享接口冻结 §5 的必露四元组）与 `slots_floor_share` / `slots_floor_samples`（"`slots==1` 长期占比接近 100%"这条禁令的可断言判据），以及两个新对象 `control`（守卫/控制器可解释面：进出次数、迁移原因、比值下界、停滞窗口、跨口径标记、有效恢复阈值、`recovery_reachable`）与 `prefix_joint`（实际命中 token、prefill 节省毫秒、decode 压力毫秒、二者比值、单前缀最大份额、软归属系数）。② `?explain=` 的每个候选新增 `affinity_pressure_penalty`（与既有 `affinity_override_factor` 同一个数，冻结接口的对外名）/ `prefix_hit_tokens` / `prefix_saving_ms` / `prefix_saving_pressure_ratio` / `prefix_saving_ratio_valid` / `affinity_hot_share_factor` / `affinity_benefit_softened_total`。③ **全部字段只读**：取的是 M7 的 `ControlSnapshot()` / `PrefixControlSnapshot()` 快照，不推进任何状态机，因此"看一眼"不会改变被诊断的系统。④ 控制器未启用时 `guard_state` / `transition_reason` 落到合法且自解释的默认值（`normal` / `none`）而不是空串——空串会让"没开控制器"与"开了但状态未知"无法区分。⑤ 前缀标识只暴露**脱敏短哈希**（前 8 位），符合 §7 的基数与脱敏约束。⑥ 新增测试 `internal/api` 侧无改动（本项不新增 HTTP 行为）；M7 侧的新增用例见 `routing.md` 的变更记录。 |

| 日期 | 变更 |
| --- | --- |
| 2026-09-27 | **B15 共享接口冻结的 M11 投影层**（冻结 §1 / §2 / §5 / §7 / §8）。① **冻结 §1 `DecodeObservation`**：新增 `internal/api/decode_observation.go`，把纯解码 TPOT 收敛成**全仓唯一计算点**（`newDecodeObservation`，分母由 `decodeMSFloor` 形成）。改动前它在**三处**各算一遍（`server.go` 的日志字段、`server.go` 喂分位窗口、`internal/metrics` 的 `ObserveDecode`）；现在同一个不可变对象写入五处：访问日志 / Prometheus / Registry EWMA / `?explain=` 近期信号 / 调度器预测输入。**`internal/metrics` 的 `ObserveDecode` 方法已被删除**（接口变更）：它内部自己做了一次除法，与冻结 §1 的"唯一计算源"直接冲突；替代入口是 `ObserveDecodeObservation(model, class, backend string, obs DecodeObservation)`。`decode_seconds` / `decode_tpot_seconds` 的名字、标签、分桶与数值语义**一字未改**。② **`Valid=false` 的样本被禁用**（不进 EWMA、不进分位、不计吞吐）；**命中/回放请求**（`cache_status ∈ {HIT, MERGED}`、L3 语义命中）不产生可用观测，`Reason=cache_replay` 仍被计数——禁令因此可被验证。③ **Registry EWMA 的输入口径改变（刻意的、契约要求的）**：`inst.OnRequestDecodeUnit` 现在收到的是 `obs.TPOTPureMS`（**纯解码、不含网关排队**），而不是原先含排队的 `genMS/(tokens-1)`。这会让调度器的 TPOT 信号与 `tpot_pure_ms`、`decode_tpot_seconds` 同口径；`Valid=false` 时传 0，M4 只接受 > 0 的样本，因此**不更新 EWMA 但仍记录输出长度样本**（与改动前一致）。④ **访问日志新增 19 个键**（`decode_observation` / `decode_observation_reason` / `tpot_pure_valid` / `tpot_caliber` / `predicted_ttft_ms` / `predicted_tpot_ms` / `ttft_budget_ms` / `tpot_budget_ms` / `ttft_slack_ms` / `tpot_slack_ms` / `violation_reason` / `signal_confidence` / `prefix_saving_tokens` / `projected_decode_load` / `prefix_hit_tokens` / `guard_state` / `transition_reason` / `guard_reason_text` / `sample_count` / `baseline_age_ms` 及三个 `*_source`）；`logAccess` 新增幂等的 `finalizeDecodeCaliber`，保证**每一条**请求（含非流式、取消、回放、失败）都带 `tpot_caliber` + `tpot_pure_valid` + `decode_observation_reason`。**既有字段一字未改**。⑤ **冻结 §8 `?explain=`**：候选行新增 §2 十个字段、§5 四元组、§8 全部 per-instance 运行量（`knee_concurrency` / `slots` / `inflight` / `inflight_output_tokens` / `decode_throughput_tok_s` / `prefix_hit_tokens` / `affinity_raw` / `affinity_pressure_penalty` / `affinity_effective` / `sample_count` / `confidence` / `signal_ts_ms`）；顶层新增 `m7_projection` 自述。**既有键一个未改、一个未删**——候选行由"原结构体 JSON 往返（`UseNumber` 保精度）+ 合并新增键"合成，`TestExplainKeepsEveryLegacyKey` 与 `TestStructToJSONMapPreservesNumberLiterals` 守着这条。⑥ **`/debug/instances`（非 explain）** 的 `signals` 新增同一套 per-instance 运行量（与 `?explain=` 共用 `instanceRuntimeFacts`）。⑦ **L3 查询延迟**：`l3LatencyMS` 成为唯一取值点，访问日志 `semantic_query_ms` / 响应头 `X-Semantic-Query-Ms` / 新增指标 `routecache_l3_query_latency_ms{stage}` 三处逐位相同（`TestL3LatencySameSourceAcrossSurfaces`）。⑧ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值、`X-Cache-Status` 取值或既有日志字段语义**；未新增 M0 配置键。⑨ **合并顺序**：本改动依赖 M7 提供冻结 §2 的同名字段（`PredictedTTFTMS` 等十个）；字段名绑定表用反射实现前向兼容，M7 落地后 **M11 不需要改一行代码**（`TestM7BindingNamesMatchFrozenContract` + `TestProjectionResolvesFrozenNamesWhenM7Lands` 守着）。 |
| 2026-09-26 | **修掉三处请求路径缺陷 + 补齐归因打点（M11 侧）**。① **在途槽位在 panic 时永久泄漏**（`OnRequestStart()` 此前**没有配对 defer**，且全包 **0 处 `recover()`**）：`inst.OnRequestStart()`（在途 +1）与它的配对面（`OnRequestEnd` / `OnRequestEndCanceled`，在途 −1）分散在六条返回路径上，**panic 路径没有任何东西接管** ⇒ 一次 panic 就让该实例的在途计数永久 +1，后果不是"这一次请求错了"，而是"这个健康的实例从此被调度器与准入门无理由跳过"——一处 panic 污染的是全局选点。修法：新增 `inflightTicket`（登记与释放**配对且幂等**：正常路径 `doneMark()`、panic 兜底 `release()`），并在 `handleChatCompletions` 加**全包唯一的 `recover()`**：记录 error 级日志、走 `recordRequestMetrics` 计一次 **500**（让它出现在 `requests_total{status="500"}` 里，而不是从错误率里消失——**监控偏低比偏高更危险**），不重新抛出（重抛会让连接被直接断开、客户端拿不到任何响应）。② **"客户端断开被记成 5xx"**：发送段里 `if r.Context().Err() != nil { break }` 这条路径**只 break、不设 status**，于是当"上游回了一个可重试的状态码 + 客户端同时断开"时，它掉进后面的成功分支、把 5xx 写成最终状态码——这是**唯一**一处把取消记成服务端失败的地方，后果与 `AGENTS.md` 红线（会误熔断健康实例、形成自我维持的降级）完全一致。修法：该分支直接按 **499** 收尾（`statusClientClosedRequest` + `terminal=client_canceled`），并关掉可能已经拿到的 `resp`（原路径走不到这里，因此不存在泄漏）。③ **`client_cancelled_total{model,stage}`**：取消此前只出现在访问日志的 `terminal` 字段里，M2 侧没有任何计数器。现在四个取消点分别计入 `queued`（在网关队列里等待时离开）/ `sending`（已发出、首字节前）/ `streaming`（流式转发中，两处）。**与失败严格分开**：合并会让"这一轮有多少请求因排队被拒"把用户主动取消也算进去，而"零客户端取消"是实验必须能被指标直接证伪的一条守卫。④ **`prefill_seconds`**：TTFT 含排队、prefill 不含，两者混成一个指标时无法回答"变慢的是网关还是后端"；打点写的是**扣掉网关排队后**的 prefill 时长（排队时长从既有访问日志字段取回，不重新计时）。⑤ **`upstream_failures_total` 接线**（此前已定义但生产零调用者）：写入点在发送段失败收尾与重试收尾，`kind` ∈ `status_5xx` / `status_4xx` / `timeout` / `transport` / `unknown`；**客户端取消走独立分支、不计入上游失败**。⑥ **归因字段**：`route_predicted_backend`（评分首选与实际对象不同时写入）、`amplification_guard`（处于放大守卫态的实例与进入原因）、`adaptive_slots` / `tail_ms` / `tail_baseline_ms`（选中候选的控制器读数）、`route_fallback_bypassed_gates`；对应 M2 新增 `predicted_backend_total` / `decision_redirect_total` / `predicted_eta_seconds` / `predicted_wait_seconds` / `scheduler_fallback_total` / `kv_capacity_rejected_total` / 两个守卫状态与 `guard_transitions_total` / `instance_inflight_samples`（**在途请求数的分布**，由采集器周期采样；既有的 `instance_inflight` 是 Gauge 瞬时值，p50/p90/p99 与"conc>6 占比"都无法从它得到）/ `instance_output_tokens_per_second` / `instance_capacity_source`。⑦ **纯解码 TPOT 的 P95 / P99**：由 `StatsCollector` 维护 `{模型 × 档位}` 滚动窗口并在采集周期重算（排序**不在请求路径上**），样本由流式收尾路径喂入，**与 `decode_tpot_seconds` 直方图同源**。⑧ **缓存三个零调用者家族接线**：`cache_stores_total` / `cache_store_errors_total` / `cache_evictions_total` 在 `StatsCollector.syncCache` 里按 M8 的**累计量差分**写入（接线点在采集侧，以覆盖非流式直存 / 流式 leader 写 / SingleFlight 移交三条写入路径）。⑨ **M6 单位修正的调用点**：`inst.OnRequestDecodeUnit(alpha, tpotMS, collector.completionTokens, work.Generated(), cfg.Routing.Progress.FallbackTokensPerChunk)` 取代原来的 `OnRequestDecode`（后者是前者的子集，行为不变）。⑩ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值与 `X-Cache-Status` 取值**。 |
| 2026-09-26 | **接入改造 1「容量感知评分」/ 改造 2「真正的网关准入」/ 改造 3「按档公平调度」的观测面，并修掉两个计量缺陷**。① `/debug/instances?explain=<model>` 的每个候选新增 11 个字段（`capacity_work` / `capacity_work_running` / `capacity_work_waiting` / `capacity_work_tokens` / `capacity_tokens_per_second` / `capacity_source` / `capacity_stale` / `waiting_requests_source` / `kv_pressure_penalty` / `kv_pressure_ratio` / `kv_pressure_valid`），顶层新增三个对象 `capacity`（未启用或策略不是 `capacity_aware` 时给 `enabled:false` + `strategy` + `note`，而不是写一组空表——空表会让人以为"机制开着但还没有样本"）、`admission`（生效预算 + 回退策略 + 各实例三项读数与两道门的开合状态 `queue_gate_closed` / `cap_gate_closed`）、`fair_share`（各 `{实例 × 档位}` 桶的赤字与累计派发次数）。**全部为纯新增字段，未改动任何既有字段名或含义。**② 访问日志新增 `decode_ms`（纯解码毫秒，首 Token → 末 Token，已扣除网关排队）与 `tpot_pure_ms`（纯解码 TPOT，毫秒/输出 Token），**只在算得出来时写入**（输出 Token 数 > 1 且 `genMS − queue_wait_ms > 0`）；算不出来时字段不存在而不是写 0——写 0 会把"测不出来"混进"解码耗时为零"。**既有 `tpot_ms`（口径含网关排队）与 `queue_wait_ms` 的语义一字未改**，三个数由同一次计算派生，因此"排队占了多少"可以直接相减得到。③ **修掉计量缺陷 A**：`backend_rejected_total` 的 `instance` 标签此前在选点失败的两处 503 分支（排队等待超时、`ErrAllAtCapacity`）被写入**模型名**，同一个标签里混装"实例 ID"与"模型名"两种语义；现改为 `RecordGatewayGateRejected(model, "backend_overloaded")` 走独立的网关级指标，`instance` 标签**只放真实实例 ID**。④ **修掉计量缺陷 B**：`Pick` 失败与重试路径上的剔除此前**一条指标都不记**——"全部候选都被剔除"这条路径既不记录决策指标也没有别处统计，含 `tryReserve` 的三类预留失败（并发满 / Token 预算满 / Token 速率满），整类拒绝在 `/metrics` 上不可见。新增 `recordRejections(model, dec)` 按 `Rejected.Stage` / `Rejected.Gate` 把每条剔除分派到 `admission_reserve_rejected_total` / `admission_gate_total`（同时照旧写 `backend_rejected_total`）/ `backend_rejected_total`，并在 `Pick` 失败与 `internal/api/retry.go` 的 `pickForRetry` 失败两处调用；**`pickForRetry` 的返回签名不变**，改的是它在错误时同时把 `Decision` 带出来供调用方记录。⑤ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值或既有日志字段语义**。 |
| 2026-09-25 | **接入第 6 项「网关排队与背压」与第 5 项「动态覆盖前缀亲和」的观测面**。① 新增两个错误构造器：`ErrGatewayQueueFull(model)`（`rate_limit_error` → **429**）与 `ErrQueueWaitTimeout(model, waited)`（`overloaded_error` → **503**）。**两者的 `code` 都复用既有取值**（`rate_limit_exceeded` / `backend_overloaded`）——错误码 `code` 的集合是对外契约（`tests/contract_openai_sdk.py` 与下游脚本依赖它），新增取值会让"未知 code"变成下游的一个分支；区分"租户限流（M10）"与"网关队列满"靠 message 与访问日志的 `rate_limit_dimension: gateway_queue` / `queue_reject: queue_full`。② 新增内部编排 `Server.awaitRedispatch`：`Pick` 返回 `ErrAllAtCapacity` 时先在有界的网关队列里等一次重新派发的机会，而不是立刻回 503。映射为：队列满 → 429；排队超时 → 503；队列关闭中 → 503；排队期间客户端离开 → 499（`terminal=client_canceled`）；被放行后重新 `Pick` 成功 → 正常发送。**执行时机在写任何响应体字节与调用上游之前**，因此"首 Token 之后不得重试、不得写错误响应"这条约束不变。③ 新增内部辅助 `publishQueueDepth`、`queueWaited` 与常量 `queueWaitField`，以及哨兵错误 `errQueueWaitTimeout`（与 `context.DeadlineExceeded` 分开：后者可能来自客户端自己的超时，那应当按 499 处理）。④ 访问日志新增 `queue_wait_ms` / `queue_class` / `queue_lane` / `queue_reentries` / `queue_reject` 与第 5 项的 `affinity_prefix_raw` / `affinity_gate` / `affinity_override_factor` / `affinity_override_mode` / `affinity_effective` / `affinity_decode_pressure_ms` / `affinity_cluster_pressure_ms`（**全部为新增字段，未改动任何既有字段名或含义**）。⑤ `/debug/instances?explain=<model>` 的响应新增 `queue` 对象（队列开关、深度、放行与拒绝计数、生效参数）与每个候选的 `affinity_override_factor` / `affinity_override_mode` / `decode_pressure_ms` / `decode_pressure_valid` / `cluster_median_pressure_ms` / `decode_pressure_ratio` / `affinity_effective`；队列未启用时 `queue` 只返回 `{"enabled": false}`——写一组 0 会让人以为"队列开着且一切空闲"。⑥ `recordDecisionMetrics` 增加 `fields` 参数并新增 `RecordAffinityOverride` 的调用点（只对 `AffinityRaw > 0` 的候选记录，与既有 `RecordAffinity` 同一口径）。⑦ **未改动任何 HTTP 路由、响应头名、错误码 `code` 值**。新增测试：`TestNoHedgingSingleUpstreamCall`（断言两次上游调用的时间区间**不重叠**——hedging 的唯一可观测形态）、`TestNoRetryAfterFirstToken`、`TestQueueWaitTimeoutReturns503`、`TestQueueFullReturns429`、`TestQueueDisabledKeepsImmediate503`（队列关闭时仍然**立刻**返回 503）、`TestQueueWaitTimeoutErrorIsDistinct`、`TestQueueSnapshotWhenDisabled`。 |
| 2026-09-25 | **写入 M2 新增的按输出长度档位指标**（长短请求分池的接入侧半边）：`recordDecisionMetrics` 在既有 `RecordRouteDecision` 之后新增一次 `RecordOutputClassDecision(model, dec.Chosen, dec.OutputClass)`，`class` 直接取 M7 的 `Decision.OutputClass`（M11 不自己算档位——档位口径属于 M7，复制一份到接入层必然与 M7 漂移）。**分池关闭时同样写入**：档位分类与分池开关无关，两轮对照实验的按档路由分布必须来自同一个口径。**未改动任何 HTTP 路由、响应头名、错误码 `code` 值或既有日志字段语义**，也未改动任何既有指标的写入点。 |
| 2026-09-25 | **在请求路径上观测「剩余 Token 工作量」并写入 M4**（调度对象升级的接入侧半边）：`handleChatCompletions` 在每次尝试里按 `inst.OnRequestStart() → inst.BeginWork(dec.RequiredTokens) → lease.Commit()` 的顺序登记工作量（**顺序不可颠倒**，与既有"先真实计数、再释放预留"同源），并用 `defer work.Finish()` 兜底；重试换实例时先归还上一次失败尝试的工作量。`pipeStream` 新增 `work *registry.WorkTicket` 参数，收到首 Token 时 `StartDecode()`，每个输出增量块（SSE `data:` 行，排除空行与 `[DONE]`）计数并按 `routing.progress.chunk_interval` / `interval_ms`（取先到者）调用 `Advance()`；新增内部辅助 `progressSettings()`（从 `config.Config` 读口径，不硬编码）与 `isSSEDataLine()`。流式收尾的 `finish` 闭包新增 `inst.OnPrefillSample(alpha, ttft, decision.PromptTokens)`（**仅流式、仅未失败且 TTFT > 0**；prompt tokens 统一用 M6 估算值而不是末尾 usage 的真实值，避免同一信号两条来源漂移）。`syncInstances` 新增推送五个实例指标（`TokensInflight` / `ActiveDecode` 无条件写入；`InstantTPOT` / `DecodePressure` 仅在有 TPOT 时写入，单位毫秒→秒；`Overload` 取自 M7 的 `OverloadSnapshot()`，未启用时不写）。`/debug/instances` 的 signals 与 `?explain=` 的候选新增 Token 工作量 / ETA / 过载状态字段（**纯新增**）。**未改动任何 HTTP 路由、响应头名、错误码 `code` 值或既有日志字段语义**；客户端取消分支的行为不变（仍不产生 decode 样本），但**会释放 Token 工作量**——否则断开会让实例被永久高估。 |
| 2026-09-25 | **把网关侧已经算出的 TPOT 与输出长度写入 M4**（TPOT 感知路由的信号源）：`recordStreamMetrics` 末尾新增 `inst.OnRequestDecode(alpha, tpotMS, completionTokens)`；`alpha` 取自 `reg.EWMAAlpha()`，与 `finishRequest` 传给 `OnRequestEnd` 的同一个；`tpotMS` 与 M2 的 `ObserveTPOT` 共用同一个局部变量。等价改写（不改变既有可观测行为）：原 `completionTokens <= 1 \|\| ttft <= 0` 的提前 return 改为条件计算 `tpotMS`，使**输出长度样本不受 TPOT 能否计算影响**；`fields["tpot_ms"]` 与 `ObserveTPOT` 的触发条件与改写前逐条一致。`syncInstances` 新增推送五个 decode 负载指标（`EWMATPOT` 毫秒→秒、`DecodeQueue`、`DecodingTokens`、`LongRequestRatio`、`KVCacheUsage`），有效性判定在 M11 完成、无效时不写入对应 Gauge。**未改动任何 HTTP 路由、响应头名或错误码 `code` 值**；客户端取消分支仍不调用 `recordStreamMetrics`。 |
| 2026-09-23 | 在既有精确缓存未命中分支接入 M8 ECHO-32：L3 命中仍使用既定 `HIT` 状态与 `X-Cache-Layer: L3`，shadow 只写脱敏分数诊断，依赖异常 failure-open。 |
| 2026-09-23 | L3 查询后返回 `X-Semantic-Query-Ms`，并写同名脱敏访问日志字段，供黑盒验收测量查询 P95；不影响 OpenAI 响应体。 |
| 2026-09-23 | 运行时模型变更接入 M8 版本围栏：`cache_revision` 变化先激活后发布配置，删除模型会退休其缓存版本；回滚通过恢复 revision 后 reload 完成，旧在途请求不得回填。 |
| 2026-09-22 | 修复 D6、D10：失败收尾调用 M2 的实例错误计数接口；响应头、日志与 Prometheus 的 `cache_status` 统一为大写枚举。 |
| 2026-09-22 | `/debug/cache` 的透传统计新增 `l1_admissions` / `l1_rejected`，用于观察 M8 的条件准入，不改变业务 HTTP 接口与响应头。 |
| 2026-09-20 | 首次编写。冻结契约：`New` + 5 个 `Enable*` 的注入式装配且「未装配即降级」；`Handler()` 必须在全部装配后调用；13 条路由及其鉴权与允许方法；响应头 `X-Request-Id`/`X-Backend-Id`/`X-Route-Strategy`/`X-Cache-Status`/`Retry-After` 与命中时的 `X-Cache-Layer`/`Age`/原样 `Content-Type`；`X-Cache-Status` 六个大写取值；租户身份四级优先级且不可伪造；管理密钥与业务密钥分离、`allow_admin_with_api_key` 默认 false；9 类 `APIError.type` 到 HTTP 状态码的映射与 14 个错误构造器的 `code`；`maxRetries = 1`、仅 502/503/504 可重试、不含 500、判定顺序不可颠倒、流式开始后不重试；499 表示客户端取消且不计失败；`/admin/models` 仅进程内生效（`persisted: false`）、`/admin/reload` 为声明式；亲和观察必须在推理成功后；`affinityProvider` 按请求体缓存前缀哈希且空 body 不写缓存。 |
| 2026-10-03 | 流式服务曲线观测新增固定容量 `DecodeLoadExposure` 请求级记录：用可见内容事件时间段记录网关在途数；等待、Prefill、Decode 独立来源与有效时长，缺失阶段保持无效。 |

2026-10-13：上游终止标记路径实际调用既有 M3 `MarkStreamComplete`，在向客户端补全事件/Flush 前交接收尾；同步 drain 与原有工作释放、缓存写入顺序保持。

2026-10-13：生产L3路径使用 `l3CallContext`；延迟预处理不会预先耗尽查询预算，查询超时不取消回源/生成，调用方更短deadline仍优先。作用域回归改为调用生产helper验证。

2026-10-30：新增「Accept 返回前的入口观测层」（`metrics.accept_timing.enabled`，缺省关闭）。M11 新增 `NewAcceptTiming` / `Wrap` / `Start` 与 `(*Server).AcceptTiming()`；包装后的监听器记录 `gateway_accept_wait_ns`、`gateway_accept_gap_ns`、`gateway_accept_to_connctx_ns`、`gateway_accept_return_to_active_ns`、`gateway_accept_return_unix_ns`（只出现在连接的第一个请求上），新增只读端点 `GET /debug/accept-timing`（含内核 accept 队列深度，Linux 读 `/proc/net/tcp`，不支持的平台显式报 `supported=false`）。既有 `gateway_active_to_handler_ns` / `gateway_accept_to_active_ns` 语义不变；关闭时默认路径逐位不变。这是**观测层**，不改排队、调度、转发与超时。**同日校正**：初版把 `gateway_accept_wait_ns` 描述为「内核排队时长的上界代理量」，实测证明不成立（同一次运行里 `gateway_accept_wait_ns` 最大 871 ms，而配对出的队列驻留时间 P99 仅 18.4 ms、最大 193 ms），已改为「Accept 调用在等一个尚未到达的连接」；队列驻留时间必须用客户端建连完成时刻（`connection_established_unix_ns`）与服务端 Accept 返回时刻（`gateway_accept_return_unix_ns`）配对相减，跨进程墙钟只作辅助代理量。（**本条已被下一条「2026-10-30 复核（语义与传输行为）」更正**：配对量应称为「客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的跨进程墙钟差」，不是「内核队列驻留时间」；负差必须保留，不得截断。）

2026-10-30 复核（语义与传输行为）：① `ConnContext` 的调用位置按 Go 1.27 `net/http` `(*Server).Serve` 接收循环源码核对为**同步调用**（`Accept` 返回 → `ConnContext` → `newConn`/`StateNew` → `go c.serve`）。删除「`ConnContext` 在新建的连接 goroutine 里被调用」「`gateway_accept_to_connctx_ns` 是连接 goroutine 的调度延迟代理量」「该指标接近零因此排除连接 goroutine 调度延迟」三条结论；「连接 goroutine 的调度等待」标为**未测**。② `gateway_accept_wait_ns` 收紧为「包装层测得的 Accept 调用历时」（可能含等待连接、系统调用返回与调度因素，不得仅凭它大就断言连接尚未到达）；`gateway_accept_gap_ns` 收紧为「相邻两次 Accept 返回取样之间的间隔」（不得单独区分应用繁忙与内核积压）。代码注释、`Snapshot` 的 `semantics` 与本节表格三处同步。③ 客户端 `connection_established_unix_ns` 的口径改述为「客户端 `Dial` 成功返回后的时间戳」；与服务端 Accept 返回时刻相减后的量改述为「客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的跨进程墙钟差」，仅作辅助代理量，保留负差、缺测与零值分开、配对为连接级（1857 ≠ 10000 请求）。原始轨迹重算结果：总配对 1857、正差 218、零差 1625、负差 14，有符号分位数（最近秩）P50 0.000 / P90 0.508 / P99 24.317 / 最小 −11.792 / 最大 192.980 / 均值 1.311 ms；旧脚本未截断负差，新旧数值差别只来自分位数方法。④ **修复观测开关引入的传输行为差异**：移除包装层显式设置的 3 分钟 TCP keepalive 周期（Go 1.27 的 `net/http` 已无 `tcpKeepAliveListener`，默认 keepalive idle 为 15 s，实测包装路径与未包装路径一致）；包装 `net.Conn` 新增转发 `CloseWrite`（`net/http` 关闭连接前的 `closeWriter` 断言）与 `ReadFrom`（`(*response).ReadFrom` 的 `io.ReaderFrom` 断言），TLS 相关可选接口不转发（当前为明文 TCP 部署）。新增针对性测试：keepalive 对照测试、连接能力保持测试、监听器关闭与错误传播测试、`ConnContext` 调用点测试，以及 M14 的配对统计回归。

- 2026-11-29 业务和运维密钥以 SHA-256 摘要执行定长比较。限流响应的 `Retry-After` 按秒向上取整，最小值为 1。
