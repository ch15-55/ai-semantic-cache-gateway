# 接口文档 · M17 独立验收管理层

## 职责与边界

本模块为 Windows 原生客户端提供独立、鉴权的验收管理 API，复用 M14 Go loadgen 的受控轨迹、stdin stop/cancel、CSV、live、HTTP lifecycle 与 FINALIZED 账本。源码限 `services/acceptance-manager/`；不得修改原共享目录、冻结协议、现有进程或端口。

服务独立 Go module，Go 1.27，仅标准库，版本 0.3.0。允许修改本契约；消费 M11 `/admin/models` 与 `/v1/chat/completions`、M13 独立 Mock 程序，跨模块契约参见 `api.md`、`mock-backend.md`、`tooling.md`。

## 对外接口

### 0.3.0 有界本机 Mock 演示

权威新增 JSON/CLI 契约见 `docs/desktop-acceptance/mock-demo-api.md`。旧真实模型、回放和标准准入接口保持原门禁；任何 `mode=mock`（包括未使用新 UI 的 POST tasks）并发均不得超过 `min(max_concurrency,200)`，201 直接拒绝。真实模式仍可按已登记能力使用 300。

新增 `TaskRequest.mock_demo` 和同名 Task 字段；preview 和真正任务入口共用同一个纯验证/展开函数。默认预算64、并发2、30秒、50%精确重复，normal默认零重复；所有NEW带明确样本编号，后续REPEAT严格引用其原文。私有 `mock-demo-plan.json` 保存完整编号、模板来源、身份、时刻、输入/计划SHA256。所有输入保留、不截断；参数、64KiB单条、4MiB展开总量、25MiB计划或安装预算不满足时，在任务目录/租约/幂等记录之前整体拒绝。

`GET /mock-demo/capabilities`，`POST /mock-demo/preview`，`POST/GET /mock-demo/comparisons`，`GET /mock-demo/comparisons/{id}`，`POST /mock-demo/comparisons/{id}/stop` 均鉴权。对照复用原任务引擎、独占资源锁、停止/排空和完整封存；Direct/Gateway严格串行、不同task ID、同输入计划/Mock参数/seed，每arm启动新所属Mock。任何活动对照（包括arm之间）阻止其他任务/模型探测/标准运行。重启活动对照标 interrupted，保留证据，不继续派发。

Direct只使用安装资源清单中、本任务刚启动并核对过身份的Mock loopback，不接受任意URL；仍验证专属网关管理认证和租约。实际loadgen manifest URL必须与选定路径一致。raw backend_id缺失保留原样，request_id只用真实响应身份关连stage。所有Demo显式开启M13 `-deterministic-request-seed=true`，读取actual profile `seed-messages-sha256-v1`，不改变Mock旧默认。新增MockConfig `unavailable_rate`映射M13可选503注入；与error_rate(500)/overload_rate(429)分别保留，三配置率sum<=1。M13顺序概率不是独立互斥边际率，实际429/503以完整HTTP终态分母统计。

对照仅在两arm完整封存、实际请求身份全部完成、计划摘要一致、NEW实际工作单位/结果匹配且时延有效时允许描述性可比；否则保留原始snapshot/reasons与null收益。负改善原样保留，始终formal_acceptance=false，无formal PASS。失败、未派发、未完成不从分母剔除。

新增snapshot.mock_queue_observation来自所属Mock实际/metrics的waiting/running；累计/滚动metric.mock_queue来自真实request_id对应stage.queue_wall_ms，多个backend尝试身份歧义时留null。running包含waiting，不能相加；gateway_queue_ms始终缺测null。Mock decode仍ms/work_unit，真实token TPOT仍按原可靠证明门禁。

新增 `-desktop-mock -desktop-state ABS -desktop-bundle ABS` 消费安装内四exe与gateway模板的SHA256/bytes/version清单，随机私有密钥、loopback动态端口、M15模板占位替换、所属gateway子进程；不需要用户key、模型、GPU或下载。state下manager.json/resource.json及runtime.json详见新契约；descriptor保存真实OS进程创建时刻、exe/hash、resource_id、manifest hash，health新增resource_id/mock_max_concurrency。重复bootstrap不接管未知PID，旧pending/runtime/资源marker一律保留并具体报错。POST /mock-demo/runtime/shutdown只允许所属闲置runtime，排空后关管理器和自有gateway；异常或强制关闭保留诊断。Windows自有子进程使用隐藏独立console；辅助进程先核对PID/OS创建时间/image，Attach后重新注册真实CTRL_BREAK handler，再用固定两槽GetConsoleProcessList证明仅目标和helper。列表溢出、缺失或未知成员均拒绝；只有已证明独占的console允许以group=0广播CTRL_BREAK。helper吞自身事件并在2秒内核对已收到，整个helper由5秒CommandContext限制；网关随后保留原8秒退出等待及仅本进程句柄强停兜底，强停或错误仍保留marker。没有console快照与广播间对恶意同账户附加进程的原子隔离保证。

Windows信号语义依据微软 [GenerateConsoleCtrlEvent](https://learn.microsoft.com/en-us/windows/console/generateconsolectrlevent)、[GetConsoleProcessList](https://learn.microsoft.com/en-us/windows/console/getconsoleprocesslist)、[SetConsoleCtrlHandler](https://learn.microsoft.com/en-us/windows/console/setconsolectrlhandler)：CREATE_NEW_CONSOLE不是可用PID定向组；Attach会重置handler，NULL handler不能忽略BREAK。若AttachConsole返回ERROR_ACCESS_DENIED，仅分离当前helper自身后重试Attach一次，不向此前console发送事件，也不操作其余成员；随后仍须通过目标console严格两成员门禁。


完整 DTO 与错误语义参见 `docs/desktop-acceptance/api-contract.md`。监听仅数字 loopback 地址；远程通过安装者配置的 HTTPS ingress 或 SSH 转发。所有 `/api/v1/*`，包括 health、SSE、文件下载，均要求管理 Bearer token。`/connectors/<id>/v1/chat/completions` 单独验证服务端网关凭据，只允许 POST，不使用管理令牌。

| 方法及路由（前缀 `/api/v1`） | 行为 |
| --- | --- |
| `GET /health` | 安装状态与能力；另含 `resource_busy`、`reconciliation_required`、`max_requests`、`max_trace_bytes`、`max_task_bytes`。安装成功与模型可用分开。 |
| `GET /models` | 模型 ID、mode、status；不返回连接密钥。 |
| `POST /model-connections/discover` | 持资源租约做模型发现；失败允许明确模型 ID，绝不把发现成功等同流式可用。 |
| `POST /model-connections` | 可选外部 API 接入：保存私有凭据、注册认证代理，再经网关流式验证。当前 M3 契约不转发业务 Authorization，代理端到端鉴权尚未接通时明确失败，不把发现/注册成功当可用。 |
| `POST /tasks` | 必须 `Idempotency-Key`；同 key/规范化请求返回同任务，不同请求 409。参数、资源租约和持久化通过后才启动进程。 |
| `GET /tasks` | 分页历史，上限 50；默认最多保存 1000 任务，满后拒绝新建，不删除证据。 |
| `GET /tasks/{id}` | 持久状态，含 `mock_config` 和 `replay_id`。 |
| `POST /tasks/{id}/stop` | 幂等停止派发；排空、完整归账、输出关闭后独立封存，不杀他人进程。 |
| `GET /tasks/{id}/snapshot`、`/events` | 一个任务单个服务端聚合器；约 1 Hz。SSE 重连直接返回最新快照，不重复派发；默认最多 32 观察者，写入超时 5 秒。 |
| `GET /tasks/{id}/points` | 最多 3600 个图点；可选 `after_sequence` 恢复，保留 `items` 并返回可信保留范围及缺口标记；具体字段见下文。 |
| `GET /tasks/{id}/requests` | `limit` 最大 100，`before` 为上一页最后 trace index；`next_cursor` 字符串。HTTP start 已观测而 live 未终态时返回 `http_inflight` 占位。 |
| `GET /tasks/{id}/requests/{index}` | sample、真实 lifecycle、前 8 个固定身份的 presentation、可匹配 Mock stages，以及私有输入 `{source_index,sha256,text}`。网关队列缺测为 null，Mock 内部 queue 不代替网关队列。 |
| `GET /tasks/{id}/requests/{index}/download` | 关闭后提取任意已采集 Mock HTTP 响应完整 SSE 实体；不包含请求提示词或密钥。超限或采集失败明确拒绝。 |
| `GET /tasks/{id}/configuration` | 鉴权读取原请求，用于用户明确复用配置创建新任务；包含私有输入，不能当脱敏报告分发。 |
| `GET /tasks/{id}/report` | 仅封存成功后可下载；脱敏 JSON，不含 prompts/key。`finalized` 不等同正式性能 PASS。 |
| `GET /tasks/{id}/artifacts/{filename}` | 仅白名单、已关闭 final/failed 文件；完整 CSV、live/lifecycle/presentation、响应归档及索引、计划和 Mock 实际配置。原始归档可能含用户输入，需按私有证据处理。 |

并发整数 1–300，且不能超过 `health.max_concurrency`；配置缺省 200、新独立安装可显式 300，旧服务无此能力字段时客户端回退 200，绝不将超限请求偷偷降级。此改动不提高网关准入、队列或 Mock 默认承载阈值（Mock 仍 200）。最长发送时间整数 1–3600 秒，输入 1–10000 条，每条 UTF-8 ≤64 KiB，总计 ≤4 MiB；拒绝空记录、无效 Unicode/不配对 surrogate，不静默截断。轨迹固定每轮遍历全部已接受输入，再按原顺序循环到安装的请求预算（默认 10000，最多 100000）；预算与最长时长先到者停止发送并排空。展开轨迹默认上限 64 MiB，不能容纳完整计划时整体拒绝，不跳过输入。

新建 custom/mock/real/replay 任务均要求 `len(inputs) <= health.max_requests`。预算 10 收到 11 条时整体返回 HTTP 400 `request_budget_exceeded`，`field=inputs,line=11`，不创建任务目录、输入轨迹、幂等记录、资源锁或子进程；不得把计划预算抬到 11，也不得截断成 10 条。已有幂等键与同一请求仅返回原任务，不因预算变更再次派发。回放还必须核对源 `plan.planned` 不超过当前预算；超过时 HTTP 400、`field=replay_id`，不改源计划或采集数据；源计划无法核对时 `replay_plan_unavailable`，不以缩减样本继续回放。

图点新增 `sequence`（与生成该点的 snapshot.sequence 相同）与 `gap_before`。聚合间隔超过 2.5 秒、历史内部序列缺失或明显时间跳变均保留缺口，正常每秒零请求点仍是有效观测。`GET /points?limit=N&after_sequence=S` 仅筛选已有观测，仍最多 3600 点并升序返回。非法游标为 HTTP 400 `invalid_point_cursor`；有可靠序列但游标大于当前 snapshot.sequence 时 HTTP 409 `point_cursor_ahead`，客户端应重新加载不带游标的当前任务历史。

响应为 `{task_id,items,snapshot_sequence,oldest_retained_sequence,newest_retained_sequence,oldest_retained_elapsed_seconds,newest_retained_elapsed_seconds,sequence_available,history_available,history_truncated,gap_before_first}`。保留范围指应用 cursor/limit **之前**的完整服务器窗口；无点时 elapsed 范围为 null。旧文件无序列时 `sequence_available=false`、sequence 范围 null，原点不补造序列，恢复缺口明确标记。历史缺失、损坏或超限不冒充完整恢复；历史文件按 4 MiB 及 3600 点双重硬界读取，超界明确失败，不在解析后先分配无限数组。

`gap_before_first` 表示本次返回首段相对所请求 cursor 缺失，包含 cursor 早于保留窗及 limit 裁去所需前段；`history_truncated` 可以仅表示更早历史已超保留窗，不代表客户端已有 cursor 之后必定缺失。快照可能已落盘而历史点尚未落盘，因此 snapshot_sequence 可能大于 newest_retained_sequence；客户端只能以实际接收点推进恢复游标，随后 SSE 发现跳号须断开曲线连线并标记缺口，不能把未收到的中间点补成零。重连读取历史不创建采集器或负载任务。

自定义 `kind=custom` 不生成冻结协议结论；标准 `kind=standard` 缺少批准配对计划、签名、输入与审计协调，一律 `standard_not_admitted`。计划重复率按展开轨迹同文本身份独立记录；实际缓存命中率来自有 HTTP 请求的实际响应状态，二者不互换。

指标使用请求级 nearest-rank 分布，分别计算累计、最近 60 秒与图点区间；P99 不平均，N=0 输出 null。TTFT 从原 loadgen 请求准备起点到首个有效内容；role-only/空事件/心跳不算。generation 为首末有效内容接收差，含分块与传输影响。可靠 TPOT 仅在下述已登记的 token 观测 profile 且逐请求证明合格时提供，未知模型默认 null；不能将 SSE 块数或 Mock 工作单位当 token。Mock decode 明确 `ms/work_unit`。失败样本中确有观测的时延保留，说明在 label 中。成功 RPS、完成 RPS、发起 RPS 分开；错误率分母为完成终态，未完成与未派发另列。实际 HTTP 在途由 lifecycle start/terminal 重建；worker 配置 300 不意味着观测在途恒为 300，有限计划小于 worker 数时不得放大计划预算。

模型能力 `token_observation_profile` 默认为 `off`，只有服务端明确登记的 `visible-logprobs-bytes-v1` 模型才能启用。`GET /models` 同时返回 `real_tpot_capable`，表示可尝试该验证，不等于已有合格样本；客户端不能在创建任务时给未知模型加“信任 token”开关。启用后 loadgen 只在这次原请求增加 `logprobs:true`，不因 400/不支持而重发业务请求；该开销记录于 Task/snapshot/plan/report 的实际 profile、plan 的 `logprobs_request_enabled` 与 report 的 `observation_overhead`。

逐请求证明 `token_observation` 包含 `{profile,state,reason,token_count_source,usage_completion_tokens,visible_logprob_tokens,content_bytes,token_bytes,content_sha256,token_bytes_sha256,content_events,first_content_event_tokens,timing_basis,tpot_ms}`。优先以有效的 `usage.completion_tokens` 为 N，要求它与真实生成 token 的 `choices[0].logprobs.content[]` 条目数相等，且每项非空 bytes 均为 0–255 整数、串接字节长度及 SHA256 与实际可见 `delta.content` 完全一致。跨 token 的 UTF-8 字节允许，只验证串接结果；不重新 tokenize 输出文本，不把 SSE 事件数当 N，不保留私密 token/正文到证明 DTO。观测 byte 上限 4 MiB、token 数上限 1048576，达到上限明确 unavailable。

reasoning、tool/function、audio、refusal、prediction、多 choice、缺 usage/logprobs bytes、非法 Unicode/byte、计数冲突、byte 不匹配、Mock 工作单位、缓存回放、不完整流、单 token、单内容事件多 token及不可分辨首末时钟均输出 null 和具体 reason，不将它们混入可靠 TPOT 分布。合格请求计算 `(last_content_elapsed_ns-first_content_elapsed_ns)/1e6/(N-1)`，单位 ms/token；首末时间仍是内容事件接收时间，始终标注 `content_event_receive_estimate`（分块接收时序估算），不能称为逐 token 精确时间戳。M17 再核对证明的 N、hash、时钟及公式，且与 manifest profile/请求开销绑定。累计与滚动 `tpot_unavailable_reasons` 保留未提供原因计数。请求样本数与算法一直可见；少量描述统计不能宣称正式达标。

缓存层级汇总为累计/滚动 `cache_hits_by_layer:{L1,L2,L3}` 与 `unknown_layer_hits`；只统计真实 HIT 响应的明确 `cache_layer`，不得从 HIT 或模型计划推断 L3。Mock 实例 node ID 与自有网关 endpoint ID 统一为 `acceptance-mock-<task_id>`，阶段身份匹配先看真实 request_id，不重标历史旧证据。

`mode=replay` 仅重放已有关闭任务的实际 sample/lifecycle；需 `replay_id` 和同源 model/concurrency/duration/inputs。创建新 ID，无 gateway/Mock/loadgen 进程，不提升原失败任务的验收状态。缺少真实采集记录时不可回放，不生成随机数据。

独立 Mock 每任务持租约后启动子进程，固定 loopback URL 已由独立安装器登记。占用端口时拒绝，不接管旧监听者。显式 seed、四预设及实际配置、二进制哈希、输入身份留存；启动后的 `/admin/status` 核对 seed、版本、node ID、model ID。高级参数均映射现有 Mock flags，不用伪造 429/503 替代容量退化。四预设名称及精确范围见服务 README。

配置为 `-config <absolute JSON>`：`listen,data_dir,management_token_file,gateway_url,gateway_key_file,gateway_admin_key_file,loadgen_path,server_mode,resource_manifest,connector_url,max_requests,max_trace_bytes,max_history,max_subscribers,request_timeout_seconds,drain_seconds,max_task_bytes,max_concurrency,local_model_roots,local_engine_manifest,local_port_start,local_port_end,standard_trusted_keys_file`。本地引擎专属端口缺省 19500–19599；对应管理器只在任务及探测排空后停止自己持有的子进程。默认 shared 禁止真实/Mock 负载及接入探测。dedicated 要求安装器的 `dedicated-installed-v1` 资源清单：`resource_id,gateway_url,mode,lease_path`，mode 可为 real/mock/hybrid；hybrid 明确允许同一自有网关中的 real 与 Mock，仍共用单资源租约且不得与任务并发探测。mock/hybrid 另含 `mock_path,mock_url,mock_model`。

管理进程持 data-dir OS 独占锁；任务/探测持资源 OS 独占锁与 `lease_path + ".json"` 持久标记。创建任务前检查既有标记，运行前验证独立网关管理凭据。异常重启将活动任务置 interrupted，保留资源标记，不推断完成或自动释放。SIGINT/SIGTERM 请求所有本管理层任务停止发送并有限等待排空；超时遗留标记要求人工核对，绝不操作不归属的进程。卸载和升级应拒绝活动任务及遗留标记，不能删除正在使用的 lock 文件。

管理层创建的私有 JSON、输入及密钥以 0600 创建，目录 0700；复用 M14 输出留在私有任务目录，不修改原引擎的文件权限行为。上游 key 只保存在服务端模型存储；网关 key 通过子进程环境 `ROUTECACHE_LOADGEN_API_KEY` 传递，命令行无 key，stderr 不转发到 API。脱敏报告不含提示词、上游 URL 或凭据。

补充约定：`system_prompt` 为用户显式可选共享前缀，默认空、UTF-8 ≤64 KiB，并计入总输入 4 MiB；trace 原样写 `system`，plan/report 仅存长度及 SHA256。空前缀不能声称 Mock 前缀命中场景已开启。回放严格复用源前缀。

发现凭据会话仅存服务端内存，最多 16 个、TTL 10 分钟。模型发现成功或上游发现失败均返回非秘密 `discovery_id`、`session_expires_at`；注册可用同 Base URL 的 `discovery_id` 取回服务端 key，也可用新 key 覆盖，验证结束清会话。过期或不匹配返回 409 `credential_session_expired` / `credential_session_mismatch`，不把 key 返回桌面。模型注册成功的 `default_route=true` 原子选择客户端默认模型，`GET /models` 返回 `default_model_id`；每个测试仍明确指定 model，不声称修改网关全局 fallback。

M5 连接器健康探测 `GET /connectors/<id>/health` 只确认已知本地转发配置存在，无推理、无凭据返回；明确 `upstream_liveness_observed=false`，`upstream_inference_validated` 仅反映上次网关验证状态。它不把发现接口 401/403/404/501 当聊天接口不可用。真正接入成功要求带网关认证的完整 SSE（非空内容、完整 DONE、无坏 JSON/终止后 data），并先等待 `GET /debug/instances` 出现独有 endpoint healthy（此 GET 用业务 key）。独立 Mock 每任务变更自有网关 cache_revision 和 endpoint ID，阻止跨任务旧响应满足新参数。

网关管理注册与桌面 API 的字段命名不同：现有 M11 直接将 JSON 解码为仅带 YAML tags 的 Go `config.ModelConfig`，因此管理层使用 `Name/BackendModel/CacheRevision/Endpoints`，endpoint 使用 `ID/URL/MetricsAdapter`；不能把 YAML 的 `backend_model/cache_revision/metrics_adapter` 当成该 POST 的 JSON 键。否则 POST 可返回成功但映射为空，转发给 Mock 的 model 被改为空并持续 HTTP 400。Mock 与真实接入均在 POST 后用管理凭据读取 `/admin/models` 的显式 snake_case 拓扑响应，强制核对 `backend_model/cache_revision` 以及 endpoint ID/URL，再等待健康和开始推理；字段缺失或不一致拒绝启动，不能以 HTTP 200 代替实际生效验证。

最终审计交叉核对 FINALIZED、control sidecar、summary、manifest、CSV/live/lifecycle/diagnostics；Mock 另核对响应归档与索引关闭状态、计数、文件 SHA256、逐实体 SHA256/长度及身份。loadgen 退出 0/1/2/3 分别为 completed/completed_with_failures/aborted/drain_timeout，只要完整归账均可封存自定义结果；4、强杀、未知或缺账不得冒称通过。已退出且成功写盘的失败诊断报告允许导出，但 `accounting_sealed=false`、`formal_acceptance=false`、`performance_valid=false`、`unknown_requests=null`，仅 `last_observed_unfinished` 保存观测下界。审计失败保留资源 marker 等待人工核对，不能自动开始下一轮。

### 本地模型安装与操作

token 证明还要求每个内容事件的 logprob bytes 与该事件 delta.content 完全对齐，不能只用全流 hash 掩盖错位；首内容事件必须恰好一个 token，多个首 token 返回 `ambiguous_content_event_tokens`，token-only 事件返回 `unaligned_content_token_events`，内容缺 token bytes 返回 `missing_token_bytes`，真实 TPOT 仍为 null。M17 对首事件 token 数与事件总数再次核对。

`local_engine_manifest` 是服务器上的绝对 JSON 路径，不含密钥；路径字段相对该清单目录解析，权重仍必须位于 `local_model_roots` 批准目录中。当前固定支持 Linux x64 llama.cpp b7626 CPU，不修改系统 Python/CUDA/驱动。最小清单如下，SHA256 必须替换为实际引擎二进制摘要；`models` 可空，生成模型由 GGUF 元数据验证，embedding/rerank 用途还要求清单中的实际权重 SHA256 与用途匹配。

```json
{"schema":"routecache_inference_engine_v1","engine":{"name":"llama.cpp","version":"b7626","platform":"linux-x64","path":"bin/llama-server","sha256":"<64 lowercase hex>","runtime_search_path":"lib","formats":["gguf"],"purposes":["generation"],"gpu_included":false},"models":[]}
```

`GET /local-models/hardware` 返回 os/architecture/cpu/memory/gpus/gpu_detection/supported_engines/model_roots；GPU 检测只读，未支持的设备明确拒绝。`POST /local-models/scan` 输入 `{root,limit:64,max_depth:3}`，最多 2048 项、64 候选、3 层，跳过符号链接，GGUF 元数据最多读 8 MiB，HF config 最多 256 KiB；返回 `{items,errors,truncated,scanned_entries,message}`。候选字段 `{id,path,name,format,architecture,quantization,purposes,supported,reason,state,bytes}`；发现/登记不代表已经加载。

`POST /local-models/register` 输入 `{candidate_id,path,display_name,purpose:"generation",device:"cpu",context_length:2048,engine_id:"llama-cpu"}`，返回 201 record；同路径/用途已登记返回原 record。`GET /local-models` 返回 `{items,model_roots,engines}`；`GET /local-models/{id}` 查询同一 record。record 包含 `{id,model_id,display_name,path,purpose,format,architecture,quantization,state,error_code,error_message,model_sha256,engine_id,engine_version,device,context_length,pid,registered,process_started,healthy,gateway_verified,internal_port,progress,updated_at}`。

`POST /local-models/{id}/start` 无正文，202 表示异步加载已接收，重复加载返回已有 record；查询 state 依次可见 loading/process_started/healthy/gateway_verifying/ready 或 error。所属进程健康、网关注册拓扑回读、endpoint healthy、经网关实际 SSE 有内容且 DONE 完整结束，全部满足才 `ready/gateway_verified=true`。推理进程使用专用 loopback 端口及固定 `--alias <model_id> --ctx-size <context_length> --threads 2 --parallel 1 --n-gpu-layers 0 --no-webui`；最多 180 秒加载，CPU 内存预算不足拒绝。缓存版本随加载身份变化，不使用旧缓存证明新进程可用。

`POST /local-models/{id}/stop` 仅停止本管理器所属子进程，200 返回 stopped record，保留权重；任务/加载/探测活动时 409，未知旧 PID 不接管。`DELETE /local-models/{id}` 204 仅移除登记，禁止删除权重、在用或归属未知实例；`GET /local-models/{id}/logs?cursor=N` 返回 `{lines:[{sequence,text}],next_cursor,truncated}`，有界诊断不作为性能依据。异常重启归属未恢复时 interrupted；不得自动按旧 PID 杀进程。

每次本地加载生成全新网关 cache revision，避免旧缓存满足新进程探测。停止需确认所属进程退出、网关 DELETE 成功并 GET 回读模型已摘除；退出无法确认时保留资源 marker 与 reconciliation_required，不宣称显存/内存已卸载。删除登记同样持专属资源租约。真实引擎原始 stdout/stderr 可能包含提示词，日志 API 只返回有界输出活动标记，不泄露原始输出内容；状态/错误码与原始启动日志分开。

所属无上游 key 的本地 llama.cpp 引擎直接以专用 loopback URL 注册为网关 endpoint；管理器仍先核对网关拓扑/健康，再用业务 Bearer 访问网关取得真实 SSE，前门鉴权不降低。M3 上游请求不复制业务 Authorization，因此不再把本地引擎放在强制 Bearer 的外部 `/connectors` 代理后方。私有模型存储的 `local_process_id` 标识所属本地进程；报告 `manager_auth_proxy_in_path=false` 对应此真实路径，外部代理实际在途才为 true。外部带 key API 的可选接入仍受 M3 凭据传递缺口限制，HTTP401 返回明确原因且不标 ready；本轮不修改 M3/网关认证或把401当成功。

### 标准签名材料与独立执行

`GET /standard/capabilities` 返回 `{signature_scheme:"Ed25519",approval_schema:"routecache-standard-approval-v1",bundle_schema:"routecache-standard-bundle-v1",import_supported:bool,deployment_authorized:bool,start_enabled:bool,trusted_key_ids:string[],confirmed:string[],tentative:string[],blockers:string[]}`。导入仅需有效受信公钥；执行还需独立安装授权、批准与 runner/资源/冻结协议匹配且无活动/未结清资源。无准入不降级 custom，`POST /tasks kind=standard` 仍拒绝。

`POST /standard/import` 请求为下面 envelope，最大 8 MiB。Ed25519 签名严格覆盖 payload_base64 解码后的原始字节，不重排 JSON；最多 16 资产、解码后总计 4 MiB，安全平面文件名不允许路径。服务端只保存公钥，不生成、传输或打包私钥。

```json
{"schema":"routecache-standard-bundle-v1","key_id":"review-key","payload_base64":"<exact signed JSON bytes>","signature_base64":"<Ed25519 signature>","files":[{"name":"inputs.jsonl","content_base64":"<asset bytes>"},{"name":"configuration.json","content_base64":"<asset bytes>"},{"name":"protocol.json","content_base64":"<asset bytes>"}]}
```

签名 payload 字段为 `{schema:"routecache-standard-approval-v1",approval_id,resource_id,protocol_id,protocol_sha256,runner_sha256,backend_type:"real",issued_at,not_before,expires_at,files:[{name,role:"input"|"configuration"|"protocol",sha256}],windows:[{pair_id,arm:"D"|"O",input_sha256,configuration_sha256}]}`。时间为 UTC RFC3339；执行前重新检查签名、密钥撤销/有效期、全部资产 hash、配对输入身份、资源和二进制/协议 hash。每 pair 恰一 D/一 O、同 input hash；windows 数组顺序由批准方冻结，管理器不改输入、阈值、顺序或旧运行根。

导入返回 approval：`{id,approval_id,state,payload_sha256,expires_at,resource_id,protocol_id,execution_admitted,confirmed,tentative,blockers,windows}`。id 是 payload SHA256 的 64 位小写 hex；approval_id 是签批标签；state=verified 仅代表材料通过，execution_admitted 表示与当前部署匹配。`GET /standard/approvals` 返回 `{items:approval[],next_cursor:""}`；已过期、撤销或损坏条目 state=invalid，保留 ID 与 blockers，不自动删除。

`POST /standard/approvals/{id}/execute` 正文 `{}`，必须 `Idempotency-Key` 8–128 字节；首次 201 run，重复同 key/approval 返回原 run 200（包括重启后的 interrupted，不再派发），不同 approval 返回 409 idempotency_conflict。持久化 run、输入和 OS 独占租约后才创建所属 runner 子进程；与 custom/Mock/加载/探测串行。`GET /standard/runs` 返回 `{items:run[],next_cursor:""}`；`GET /standard/runs/{id}` 返回 run；`POST /standard/runs/{id}/stop` 正文 `{}`，幂等返回 200 run，控制停止并有限排空；`GET /standard/runs/{id}/result` 仅可靠关闭后返回原始 runner 结果 JSON。

run 公共字段精确为 `{id,approval_id,state,created_at,updated_at,material_verified,deployment_authorized,accounting_sealed,validity,verdict,message,current_window,completed_windows,total_windows,result_available}`。approval_id 对应 approval.id 的 hash；活动 state=queued/running/stopping，终态 completed/failed/interrupted。current_window 为从 1 开始的已启动窗口，尚未启动为 0；validity 为 runner 原始 nullable bool，无可靠结果为 null；verdict 为 runner 原始短标签。completed、材料 verified、安装授权、accounting_sealed 均不推导 PASS。

新增服务器配置 `standard_runner_manifest` 指向绝对 JSON，示例：`{schema:"routecache-standard-runner-v1",enabled:false,runner_path:"<absolute installed executable>",runner_sha256:"<actual hash>",protocol_id:"<frozen ID>",protocol_sha256:"<actual protocol hash>",resource_id:"<dedicated resource ID>",max_run_seconds:3600,stop_grace_seconds:30}`。缺省不安装/不启用 runner；该 manifest 只能由安装者配置，客户端/bundle 不能提供任意命令、runner 路径或参数。`standard_trusted_keys_file` 内容 `{schema:"routecache-standard-trust-v1",keys:[{id,public_key_base64,not_before,expires_at,revoked:false}]}`，最多 16 公钥，执行时重新读取撤销状态。

安装的 runner 适配接口固定参数 `--acceptance-bundle <private bundle.json> --asset-dir <private assets directory> --output-dir <private output directory> --resource-manifest <installed resource manifest> --control-stdin`，网关认证仅通过 `ROUTECACHE_STANDARD_GATEWAY_KEY` 环境传递。runner 必须执行批准的原冻结协议并串行控制 D/O，不脱离父进程、不修改旧正式根、不把 Mock 或通用 custom 作为正式结果。stdin 为 JSONL `{"op":"stop","reason":"..."}`；stdout 仅输出 JSONL 受控事件：`{event:"window_started"|"window_finished",window_index,pair_id,arm}`，按签名 windows 顺序且一次仅一活动窗口；最后 `{event:"FINALIZED",result_sha256}`。结果固定输出 `result.json`：`{schema:"routecache-standard-runner-result-v1",approval_sha256,resource_id,protocol_sha256,accounting_complete,outputs_closed,resource_released,validity:bool|null,verdict,report:<original frozen runner report JSON>}`。管理器核对身份、hash、窗口顺序/关闭与资源归账，保存原结果，不重新计算正式阈值/结论。超时/强杀/缺 final/坏账均保留失败、null validity 与资源 marker，拒绝下一次执行。

## 禁止事项

- 不占用或探测原压测模型、GPU、向量库、端口；不修改其协议、签名、账本、证据与运行文件。
- 不以 bool 开关启用共享真实资源；未集成批准协调器时 shared 始终禁止负载和模型探测。
- 不绕过网关做性能测试，不复刻请求测量引擎，不平均 P99，不把工作单位或 SSE 事件当 tokenizer token。
- 不把 interrupted/失败/未完成任务或证据缺口标为正式 PASS，不把 Mock、回放、真实混用标签。
- 不导出或记录 key；不将 private raw 归档伪装为脱敏报告，不对未知目录或进程做清理。

## 变更记录

| 日期 | 内容 |
| --- | --- |
| 2026-11-02 | 根据真实小模型 CI 41410399750 的回源 HTTP401，修复所属无 key 引擎误经 Bearer 连接器的路径：直接登记专属 loopback endpoint，保留网关鉴权/注册回读/健康/实际 SSE 全链。新增不复制业务 Authorization 的 M3 契约等价回归；本地路径代理开销标记修正，外部认证传递缺口明确保留。 |
| 2026-11-02 | 第二检查点实现本地模型生命周期互斥、每加载新 cache revision、所属进程广播退出/失败清理、停止摘除与回读、私密日志隐藏和保留权重；新增受信 Ed25519 bundle、资产/有效期/撤销/资源验证、固定冻结 runner 适配、串行 D/O 事件与幂等恢复接口，保留 runner 原始结果不产生假 PASS。仅静态验证，真实模型/编排测试由同候选隔离 CI 执行。 |
| 2026-11-02 | 修复 Mock 阶段 stdout 被丢弃导致真实冷请求无法关联；保留 stdout/stderr 及原 request ID，不修改冷样本断言。补齐标准 fail-closed 路由解除 WIP 编译缺口、修复本地连接器 ID，并补充本地引擎安装/生命周期契约与 TPOT 首内容事件验证。 |
| 2026-11-02 | 新增独立管理模块、鉴权 API、持久幂等任务、OS 资源租约、现有 loadgen 编排、1 Hz 聚合、真实采集回放、每任务独立 Mock、模型发现与手动网关流式验证、封存及受控证据下载。源码静态检查完成不代表运行验证；实际运行需独立 CI/机器安全窗口。 |
| 2026-11-02 | 修复新任务输入条数隐式抬高请求预算；回放同时核对源计划与当前预算且不改源证据。新增有界图点恢复序列、保留范围与真实缺口标识，历史文件字节数/点数双重受限；针对性测试仅写入，执行结果必须由隔离 CI 提供。 |
| 2026-11-02 | 修复真实 CI 发现的网关模型管理 JSON 字段适配：POST 使用实际 Go 导出字段名，Mock/真实接入均追加拓扑回读强检，防止 backend model 与每任务 cache revision 静默丢失。保持原 Go 配置与冻结核心 POST 行为；M11 仅追加 cache_revision 观测由所属模块收口。 |
| 2026-11-02 | 新独立候选实现能力协商至 300、保留旧缺省 200；增加默认关闭的受控 usage/logprobs byte 证明与条件真实 TPOT、明确分块时序估算及不可用原因、真实缓存层级统计，并接入本地引擎/标准只读模块路由。源码及测试待下一隔离 CI，不追溯修改旧 CI/evidence 结论。 |

变更记录：2026-11-02，0.3.0 新增有界本机Mock bootstrap、共享预览/派发验证、四场景、Direct/Gateway串行对照、真实Mock队列观测与200并发硬门；保留旧真实/标准准入。新增单元及显式CI bundle进程测试源码；本次实施代理未运行编译、服务、负载或测试，统一验证由主代理串行执行。

变更记录：2026-11-02，根据原38ad77b包在自有闲置bootstrap关闭时网关被迫强停、marker保留的实际复现，修复Windows独立console错误PID组定向。仅在console成员严格核清后广播，保留image/创建时刻验证，新增helper超时与自身BREAK确认；新增Windows实际子进程回归，拒绝错误创建时刻并核对目标真实收到BREAK且优雅退出。未修改网关正式源码、旧证据或Linux信号实现；本代理未运行构建与测试，实际回归由主代理隔离串行执行。
