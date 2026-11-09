# 接口文档 · M14 压测与材料工具

## 最终工程原生复现入口（2026-11-06）

M14新增维护`tools/final_acceptance/`。`native_reproduce.py unpack <全新目录>`校验并解出冻结C32输入；`profile`先通过AIPerf 0.13.0官方解析器核对固定参数并保存脱敏收据，默认无请求，显式`--execute`才运行。D只接受两个不同本机Mock基地址，G只接受一个本机网关基地址；密钥从指定环境变量读取。C32固定600秒，C64为60秒短测，各自保持48000上限、4 workers、2 processors及120秒grace。输出目录必须全新，失败不覆盖，不循环输入或自动重试。

该工具不import内部Go包、不启动依赖服务，也不替代正式资源/预算/结束marker/缓存来源/排空控制器。原生profile、参数解析和自有进程取样回收不构成正式验收PASS；测试与长测的证据等级分别保留。命令、环境及限制见同目录README。既有M14自定义loadgen协议和指标没有改变。

原生入口于 2026-11-09 增加可选参数 `--protocol acceptance`，沿用 R13/R14 的封存参数构造器。C32 使用 4 workers、2 个结果进程、48,000 请求上限和 600 秒发压窗；C64 使用 8 workers、4 个结果进程、6,000 请求上限和 60 秒发压窗。两者 grace 为 120 秒，缺省仍沿用上述 portable 参数。示例见[压测脚本说明](../../tools/final_acceptance/README.md)。

## 职责与边界

保存**不影响生产运行**的开发与交付辅助工具：压测器、对照基线、材料生成器、结构校验器。

它们不参与网关运行时，只被人工或脚本调用。但**它们产出的数据是报告结论的唯一来源**，因此其输出格式与参数口径是**契约级**的。

2026-10-30 M16 历史需求登记：实验运行中的存储预算中止需要可验证的客户端控制接口：停止新增派发、为全部冻结身份记录已派发/未派发、保持在途请求最多排空既有有限宽限、记录停止请求/生效/排空结束时刻并可靠输出 CSV。当前实现和控制契约见下方「动态停止派发与有限排空」；联合验收状态以当轮源码、二进制及证据为准。`-trace-send-for` 是预先固定的派发窗口，不能代替动态预算中止；本接口文档未承诺 CTRL_BREAK/SIGINT 能完成上述联合行为。M16 不修改 M14 Go；存储资格仍独立约束性能入口。

2026-10-29：`-input-length-mix` 为空时轨迹逐字节保持原样。`alternating` 只给奇数记录附加固定长输入，并写入 `input_class`。`-trace-send-for` 为 0 时仍回放完整轨迹；设为正值时只停止新派发，在途请求继续排空到 `-drain`。`tests/tail-opt/reproduce.py` 用同一份冻结轨迹做 1000 并发、60 秒闭环对照，默认不启动 600 秒模式。

| 路径 | 允许读写 |
| --- | --- |
| `tools/live-demo/`、`tools/loadgen/live.go`、`tools/loadgen/live_test.go` | ✅ 本模块：实时三组演示工具与默认关闭的压测观测旁路 |
| `tools/loadgen/main.go`、`tools/loadgen/trace.go`、`tools/loadgen/length.go`、`tools/loadgen/length_test.go`、`tools/loadgen/length-config.example.json` | ✅ 本模块（`length.go` / `length_test.go` / `length-config.example.json` 补登记于 2026-09-26：混合输出长度档位与它的单测、档位表示例） |
| `tools/loadgen/protocol.go`、`protocol_timing_test.go`、`tools/loadgen/connection_warm.go`、`connection_warm_test.go`、`trace_bounded_test.go`、`run-exact-comparison.py` | ✅ 本模块（2026-10-10：连接准备、有界轨迹派发回归与精确缓存对照） |
| `tools/loadgen/token_observation.go`、`token_observation_test.go`、`acceptance_capacity_test.go` | ✅ 本模块：默认关闭的可靠 token 观测及独立自定义 300-worker 传输边界回归 |
| `tools/baseline/main.go` | ✅ 本模块 |
| `tools/documents/`（含 `templates/`、`requirements.txt`） | ✅ 本模块 |
| `tools/semantic-dataset/` | ✅ 本模块（语义缓存验收数据集的生成、校验与余弦分析；不参与网关运行时） |
| `tools/semantic-eval/`（含 `main_test.go`） | ✅ 本模块（ECHO-32 黑盒验收器）。**补登记于 2026-09-25**：首次编写时漏列，它自 2026-09-23 起就属本模块 |
| `tools/prediction-diagnostic/` | ✅ 本模块（固定后端服务曲线校准诊断；只调用 loadgen 与本地 Gateway/Mock，不 import `internal/*`） |
| `tools/cache-hit-audit/` | ✅ 本模块（缓存命中归因：区分 L3 语义误命中与 L2 精确命中，并核对 NEW 命中是否源于预热/计量输入池重叠；只读实验产物，不 import `internal/*`） |
| `experiments/` | ⚠️ 仅存放冻结输入、原始诊断日志和派生报告；工具写入自己的 run 子目录，不覆盖其他轮次或失败结果 |
| `tools/structurecheck/`（含 `main_test.go`） | ✅ 本模块（治理工具，不是压测工具） |
| `tools/README.md` | ✅ 本模块（模块说明与边界声明） |
| `data/semantic-cache/` | ⚠️ 本模块工具的**输入数据集**。该目录本身属总纲列出的「非模块资源目录」（`data/` 无实现逻辑、不放接口文档）；数据集的生成源在 `tools/semantic-dataset/`，不要手工编辑 JSONL |
| `internal/*` | ❌ 工具**不 import 任何内部包**（保持独立，避免与网关实现耦合） |
| `tests/` | ❌ 调用方（脚本调用这些工具） |
| `deploy/` | ❌ 部署侧会构建这些工具，但不由本模块维护 |
| `docs/deliverables/` | ⚠️ `tools/documents/` 的输出目标；产物本身属交付物，不属本模块源码 |
| `assets/figures/` | ⚠️ 出图脚本（`make_report_figures.py` / `make_result_figures.py`）的输出目标；产物本身属素材，不属本模块源码 |
| `artifacts/`（或 `MAAS_GATEWAY_ARTIFACTS_ROOT`） | ⚠️ 只读：出图脚本读压测原始 CSV；写者仍是 `loadgen`，不由本模块维护 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 可选 HTTP 生命周期与响应观测

仅独立开发树新增，不改变正式冻结负载或旧证据。`-key-env NAME` 从指定环境变量读取业务密钥并覆盖 `-key`；缺少或空值即失败，密钥不进入命令参数。默认关闭的新选项 `-lifecycle-jsonl` 仅受控 trace 可用，每个实际 HTTP 尝试写 `http_start` / `http_terminal`，schema `loadgen_http_lifecycle_v1`，本地身份 `run_id+trace_index`，墙钟与进程单调 `event_elapsed_ns` 并存；终态时刻沿用原 control terminal 取样点，内存中保留其单调信息。写入为有界缓冲的完整 JSONL，不丢事件，约每秒刷新，关闭或写出失败进入原控制失败账。实时在途可按该区间重建；不以 worker 配置代替。

`-presentation-jsonl` 还必须显式启用既有本机合成 Mock `-response-evidence`。它仅保留 trace 身份 1–8 的真实 SSE data 事件，schema `loadgen_presentation_v1`，`content/data/sequence/at/elapsed_ns`；role、usage、DONE 与内容分开，不把 SSE 事件当 token。仅用于已授权合成演示的私有结果文件（0600），不用于普通日志/报告。每个展示响应上限 2MiB，超限明确判观测失败；全部请求的计量分母仍由 CSV/live/control 保留，完整响应另走原始证据归档及其完整性门。管理端约每秒聚合后提供有界内容预览，不逐 token 向界面推送。观测成本包含在实测中，不作扣除。

live 行追加 `generation_ms`（首末可见内容窗口）、`first_content_observed/first_content_elapsed_ns/last_content_elapsed_ns`、`client_tpot_state/generation_state/usage_observed/output_units_valid/mock_work_units` 和非敏感 `request_id`。Mock 诊断的 `decode_tpot_ms` 始终为 ms/Mock工作单位；普通 `usage.completion_tokens` 不自动构成可靠 tokenizer 来源证明。JSONL/live/CSV/control 的既有列与请求起点保持原义。

`-token-observation-profile` 默认 `off`，仅 `visible-logprobs-bytes-v1` 可启用；启用只在原请求增加 `logprobs:true`，不因不支持而重发。live 追加 `token_observation` 和条件 `tpot_ms`。逐请求使用 `usage.completion_tokens=N`，须与真实 `choices[0].logprobs.content[]` 生成 token 条目数一致；每项非空 bytes 必须为 0–255 整数，其串接字节长度与 SHA256 必须与可见内容一致。每个内容事件还须与同事件 token bytes 对齐，首个内容事件恰含一个 token，确保首末内容时域对应 `(N−1)`；跨 token UTF-8 分割允许。证明不保留私密正文/token 文本，观测总字节上限 4MiB、token数上限1048576。

合格流式成功回源请求以 `(last_content_elapsed_ns-first_content_elapsed_ns)/1e6/(N-1)` 计算 ms/token，固定标记 `timing_basis=content_event_receive_estimate`，表示接收时序估算。缓存回放、Mock、缺 usage/logprobs、计数/字节冲突、首事件多token、单事件、reasoning/tool/audio/refusal/prediction、多choice、异常或不完整流均 unavailable/null 并保留具体 reason，不进入可靠 TPOT 分布。首事件多token为 `ambiguous_content_event_tokens`，token记录与内容分离为 `unaligned_content_token_events`；TTFT仍按原首个有效内容时钟，role-only/空事件不算。

300-worker 仅独立自定义能力验证，不改变网关每实例200、Mock queue/inflight或任何正式冻结容量。旧CLI/冻结协议默认profile为off，既有CSV列与结果口径不变。

变更记录：2026-11-02，新增可关闭的环境密钥、HTTP 生命周期与受限私有 SSE 展示，不宣称已通过运行验证。

变更记录：2026-11-02，中断恢复收口可靠token逐事件字节及时域验证、明确缺测原因与300-worker传输边界；仅源码/静态检查，运行验证交隔离CI。

仅显式 `-presentation-jsonl` 的合成 Mock 场景，请求原始证据的 JSON envelope 上限提高到 1MiB，并在 evidence summary 记录实际上限，以容纳合法用户输入和可选系统前缀（分别最多 64KiB UTF-8）经 JSON 转义后的正文。未启用该选项仍严格保持原 64KiB 上限；响应仍为 2MiB，超限进入失败，不将前缀冒充完整文件。

### 动态停止派发与有限排空（0.1.1，2026-10-31）

M14 已实现此前登记的动态控制能力，相关实现、单测均限于 `tools/loadgen/`（含新增 `control.go` / `control_test.go`）。M16 的性能入口仍因独立存储条件未决而关闭。本节为新增控制契约；旧证据与历史失败不重分类。

`-control-stdin` 默认 false。启用时只允许 `-trace` 回放，`-drain` 必须为正，不能同时指定 `-trace-out` 或 `-trace-send-for`。不启用时沿用原调度与输出列。控制不使用信号或业务 HTTP：父进程保持 stdin 写端打开，并持续读取 stdout 的完整 JSON 行。非控制说明行可忽略；控制行有 `control_event`、`control` 与 `observed`。stdout 是专用控制接收管道，不能让消费者停止读取。

- `{"op":"stop","reason":"storage_budget"}`：动态停止新资格，回复 `DISPATCH_STOPPED`；重复调用回复同一确认边界、保留首次原因，不重复授予或结算。任意父进程停止原因（包括字符串 `normal_completion`）都属于主动中止；只有客户端内部完成全部回放才是正常收尾，不能用原因文本推定来源。
- `{"op":"cancel","reason":"runner_fallback"}`：先封住新资格，再取消剩余已获资格请求，判控制失败，供有限兜底使用。
- 非法命令、超过 4096 字节的一行、回放结束前 stdin EOF 均封住派发并判控制失败；不依赖网关或后端存活。

状态为 `RUNNING → STOP_REQUESTED → DISPATCH_STOPPED → DRAINING → FINALIZED`。worker 在已到计划时刻、从内部任务队列取出记录后，立即在同一互斥门内授予资格并记录 `dispatch_granted_at` / `dispatch_granted_elapsed_ns`；停止确认也持有该门。因此确认后新增资格必须为 0。内部排队不等于取得资格；资格一旦授予永不撤销，停止后尚未进入 HTTP 的已获资格请求仍允许执行，排空截止前被取消则记 `cancelled_before_send`。

请求准备起点仍是 `started_at`；`http_started_at` 专指调用 HTTP client 前的时刻；既有 `request_written_*` 表示 HTTP trace 的请求写入事件；`terminal_at` 是请求返回并完成审计的终态。四者不能互换。`request_id` 是可缺失的服务响应身份，本地身份始终为 `run_id + trace_index`。

停止只取消派发上下文，保留请求上下文。单调定时器从停止确认附近的 `drain_started` 开始计算 `-drain`；到期取消请求上下文。`-trace-timeout` 或父调用上下文结束在受控模式下也先请求停止，再走相同排空；`-request-timeout` 继续作为每请求上限。连接预热或输入准备失败判控制失败，不冒充完整账本。

CSV 仅在启用控制时追加：`dispatch_granted`、`dispatch_granted_at`、`dispatch_granted_elapsed_ns`、`http_started_at`、`terminal_at`、`terminal_elapsed_ns`、`terminal_class`、`transport_error_class`、`transport_error`、`control_cause`。未取得资格的行标 `not_dispatched`，不计 HTTP 失败；无 HTTP 调用的 `status_code` 为空。实时样本追加对应脱敏字段，未发生时刻写 null，原始错误文本仍只进 CSV/诊断流。

终态互斥分类：`success`（HTTP 200、完整且输出有效）、`http_error`、`transport_failure`、`http_200_incomplete`、`cancelled_before_send`、`drain_cancelled`、`control_cancelled`、`other_exception`。HTTP 200 读体失败保留不完整类别与原始传输错误；取消仅标记确由控制取消引起的请求，既有 HTTP/传输失败不统一改写。原始传输类别复用已有诊断分类器，底层文本与 `control_cause` 分列。无法分类的异常、重复或缺失终态均使控制验收失败。

`<CSV去后缀>_control.json` 是控制终态账本（schema `loadgen_control_v1`），包括：停止原因及请求/确认时刻、最后资格时刻、排空开始/截止/完成、是否超时、输出关闭完成、终态落盘前的 FINALIZED 时刻、计划/未派发/已获资格/终态数量与分类、控制错误及验收布尔值。必须满足：

```text
planned = not_dispatched + granted
granted = terminal_count = sum(terminals.values())
granted_after_stop = 0
```

`transport_failures` 是保留底层传输类别的辅助分组，可能与 HTTP 200 不完整分组重叠，不能再加到互斥终态总数中。CSV 与实时流包含全部计划身份，未派发行没有请求终态时间；已获资格行必须有唯一终态。性能摘要的 `total` 仍排除未派发与预热，完整控制数量以控制账本为准。

收尾顺序：全部 worker 归账 → 关闭并检查实时/诊断流 → 写完并关闭 CSV → 写完性能摘要 → 写完并关闭控制摘要 → 发 `FINALIZED` 事件 → 退出。`outputs_completed` 指前三类业务输出的关闭完成；`FINALIZED` 事件的 `observed` 是控制摘要写入及关闭后才发出的落盘确认。父进程必须同时检查该事件、控制摘要、CSV、实时流、诊断摘要与退出码，不能只看一个状态字段。任何写入失败或缺测都不允许控制验收通过。此契约承诺进程可见的 flush/close，不承诺断电后的物理介质持久性。

控制摘要各时刻包含 loadgen PID、UTC 墙钟与控制器创建后的单调 `elapsed_ns`；进程内耗时使用单调计时。runner 的时间来自 runner 自己的 `monotonic_ns` 与墙钟，跨进程只按命令、确认、文件与退出的因果顺序判断，不直接相减不同进程的单调或墙钟时刻。停服实际时刻由 M16 的 `service-lifecycle.jsonl` 记录。

受控退出码：0 正常完整成功；1 全部归账但存在请求失败；2 主动中止且完整归账；3 排空超时但取消终态齐全；4 控制、记账、准备或输出失败。2/3 可控制验收通过，但性能有效性必须 false；强杀不能记为完整通过。未启用控制时原退出行为不变。

### 本机合成Mock完整响应证据（pd31，2026-10-31追加授权）

`-response-evidence <新路径.jsonl.gz>` 默认关闭，只允许显式`-control-stdin -trace`及本机HTTP目标；路径必须在`-out-dir`内且不得覆盖。它用于已获授权的合成Mock实验，保留完整请求体及响应entity字节，普通实时日志仍保持脱敏。请求/响应头仅保留诊断白名单，其余及认证、Cookie等字段写`<redacted>`；不能据此采集未经授权的生产正文。

每个HTTP尝试写一个连续gzip JSONL记录（`loadgen_response_evidence_v1`）：`run_id/trace_index/index/sequence`、实际URL/方法/脱敏头、请求与响应字节的base64、完整SHA256/长度、解压状态和capture错误。响应是`net/http`读取的entity，已去HTTP传输分帧，可能由client解压，不是TCP wire。单请求最多保留64KiB请求体、2MiB响应；超过上限仍消费原始响应并计算全量SHA/长度，保留有界前缀并使证据失败，不能把截断片段当完整正文。

`<原路径>.index.jsonl`在已授予资格请求的原`terminal`归账后立即发布`loadgen_response_evidence_index_v1`，用相同复合键连接原始记录，包含`response_status/terminal_class/dispatch_granted/response_complete/output_units_valid`和原同进程首帧、首正文、末正文、总时长、终态时标。未观测时标写null；未进入HTTP的已授予请求可有sequence0，不能伪造原始响应。sequence只表示记录写出顺序，不是计划或派发顺序；跨进程时钟仍按上文因果契约处理。

`<原路径>.summary.json`在原`FINALIZED`前保存raw/index的实际SHA/长度、记录成功数与尝试数、关闭状态及首个错误。完整性需同时核对该文件、全部原记录、index、原CSV/live/control及退出，不能只信单个布尔值。capture/index/flush/close失败调用原停止门并使控制输出验收失败，保留原HTTP状态和请求终态；不把记录器故障改写成HTTP失败。未启用时不产生这些文件。

已有HTTP响应时钟不改；gzip记录写入的等待/编码/flush另记`capture_write_elapsed_ns`，包含于随后终态审计时间。index及其他输出的成本仍进入实际派发轨迹、全阶段时间及进程资源，不从比较中扣除。D/G/O必须使用同样证据开关、CPU和留存方式。该选项不打开M16普通性能门禁，不改变旧bm80或历史判定。

### 客户端与网关首正文窗口边界（2026-10-29）

证据 `tail-attribution-gradient-20261029` 的120/140/160 RPS，同请求客户端首正文耗时减网关 `first_visible_ttft_ms` 的差值P99约6.04/7.02/9.15秒。它不是两个分位数相减，也不是跨进程绝对时钟相减，但两端计时边界不同，不能归成Mock阶段或纯网关开销。成功请求的客户端GetConn/GotConn等待不足以解释该缺口。

已接通（2026-10-29续）：保留原CSV前60列顺序，在末尾追加 `request_prep_observed/request_prep_elapsed_ns`、`request_written_observed/request_written_elapsed_ns/request_write_events`、`first_response_byte_observed/first_response_byte_elapsed_ns/first_response_byte_events`、`response_headers_available_observed/response_headers_available_elapsed_ns`。响应头可用事件在client.Do返回非nil response时记录，含返回前客户端策略/调度，不声称是头部最后字节到达的精确时刻。elapsed值均从原StartedAt的本地单调时钟起算；缺测为空，观测零为0。写出事件计所有WroteRequest回调，只有无错误回调标记完整写出；first_response_byte是httptrace首响应字节事件，不声称响应头已读完。多个事件保留计数，不能把不同尝试或1xx事件拼成单窗口。回调写私有状态，收尾封存快照，迟到回调不得修改已发布样本。

原PrepNS/WroteRequestNS/FirstResponseHeaderNS打点已经存在，本次补导出和测量资格，未改计时起点、请求或重试。重复回调不再覆盖首个事件，次数另报。新拆账只在观测完整、事件唯一且顺序适用时计算局部阶段；不跨进程绝对时钟相减。

2026-10-29 修正：last_content_elapsed_ns记录所有已观测正文的真实末次事件，包括HIT/MERGED。generation_state/client_tpot_state既有模型生成资格不变；外部全量交付TPOT用原始首末事件和usage单独计算，单事件可为0，缺测不得填0。发送窗口在HTTP worker取出排队任务后再次检查，过期未派发保留outside_send_window。

`verify_minute.py --require-performance` 在每轮完整性通过后，另要求相对同轮基线TTFT P99降低至少30%、NEW TPOT均值和P99均不增大；原始精确指标计算，每轮保存performance-goal.json。未通过则保留结果、清理自有后台并终止后续轮次；省略只记录性能目标，适用于诊断失败候选。

showcase 可选 `validated_model_device` 限定已复验标记的模型设备；设备尚未就绪或与当前 native_l3 不符时显示待复验，设备就绪后动态更新。运行实际设备及本轮结果仍独立显示，配置复验状态不替代本轮完整性核验。已知后续复测失败时，`validated_rounds` 归零并保留报告中的历史成功轮次，避免继续展示已复验。

showcase 可选正数 `loadgen_go_procs` 仅覆盖自有 loadgen 的 GOMAXPROCS，各对照组一致；省略沿用演示 Go 环境，不影响网关或 Mock。每轮 plan 分别记录网关和发压器并行度。

showcase 可选 `go_experiment` 设置自有构建及运行子进程的 GOEXPERIMENT，省略则继承；不修改调用者环境，plan 记录实际值，冻结构建以二进制 SHA 识别。

演示研究 profile 可单独指定 `upstream_http2`，映射既有 M0 upstream 开关；前端协议仍由 `http2` 控制，plan 分别记录实际选项，用于对比上游协议的资源开销。该设置不改变后端生成或SSE事件边界。

`loadgen -http2-shards N`（0/1为原单池，2..32需配合HTTP/2）可轮询N个独立transport；全部池共享同一建连semaphore，8192全局空闲/4096每host空闲及4096每host连接总上限按池分配，不将连接额度乘N。每个请求仍使用原deadline、计量和重定向规则，CloseIdleConnections释放全部池。manifest记录池数，三组演示使用同一数量；默认1。

showcase 可选 `http2_max_streams` 同时映射三组网关 server 配置和各组 Mock 的 `-http2-max-streams`；plan与后端状态记录实际值，0保持Go默认，不改变Mock排队、批处理或解码时序。

冻结轨迹复测 `verify_minute.py` 在同一支持硬链接的卷上优先使用只读硬链接复用 trace/warm/calibrate 文件，不能创建链接的跨卷/权限场景退回复制；记录复用方式及原文件SHA-256。复测不写入这些输入文件，输入内容、请求顺序及哈希不变，输出仍每轮独立保存。

每轮 plan 记录 Go 实验编译选项、实际路由权重及预测守卫配置。showcase 可提供 `routing_weights` 和 `prediction_guard_mode` 映射既有 M0 配置；只改变选路配置，不改变缓存分数/围栏、上游服务曲线或计量口径。

2026-10-14：面板解析每条已完成 JSONL 时保存只读的 scheduled/finished epoch，统计复用该值；瞬时展示不计算未使用的稳态分桶，完整结束统计仍逐条、精确计算。`--local-budget-ms` 按毫秒转换为既有 `stage1.local_budget_us`，并在每轮 plan 记录实际预算；不改变候选、分数或失败计数。

实时演示的 `--query-budget-ms` 诊断档位增加400ms，实际写入既有 `cache.l3.query_budget_ms`；仍为最大等待上界，成功查询即时返回，调用方更早的取消/deadline 优先。该档位不代表通过常规语义缓存质量门禁，验收仍保留全部失败及真实查询耗时。

2026-10-14：loadgen 实时 JSONL 使用每个 writer 独立的64KiB缓冲及复用 encoder，每秒刷新低速流量，退出前排空。时间戳及 TTFT/TPOT 均在观测写入前完成，记录仍全部写入；写入/排空失败使观测验收失败，不丢弃或抽样。后台刷新仅随启用的 writer 存活，close 释放刷新 goroutine；CSV和轨迹协议不变。

Windows 可用 `--loadgen-priority above-normal` 为本次拥有的 loadgen 子进程设置 Above Normal，normal 保持系统默认；三组测量及预热一致使用此设置，非 loadgen 进程保持原优先级。每轮 plan 记录选择及实际 routing.queue 配置；不绕过队列满、等待超时及零错误验收。

`live-demo/server.py` 与 `verify_minute.py` 支持 `--model-device auto|cpu|cuda`，默认 auto。auto 在 `--l3-tools` 下优先检测可选 `llamacpp-cuda/llama-server` 的 CUDA0 设备，缺失/不可用或模型启动失败时释放本次模型进程后回退 `llamacpp` CPU 服务。cuda 显式要求可用设备，失败保留日志并结束，不静默回退。CUDA 使用 `-ngl 99 --device CUDA0`，CPU 使用 `-ngl 0`；实际运行库哈希、设备方式和层数写入 `model-runtime.json` 及每轮 plan，面板按实际运行方式显示。运行库下载/更新不发生在启动器内；本机使用 [llama.cpp b11175 官方发行包](https://github.com/ggml-org/llama.cpp/releases/tag/b11175) 的 CUDA 12.4 x64 服务和匹配 cudart DLL，与原 CPU 包版本一致。

`tools/live-demo/analyze_tail.py <load.csv> --mock-log <日志> --gateway-log <日志> --out <新JSON>` 是只读 TTFT 分阶段审计入口；日志参数可重复，输出采用 `ttft_tail_stages_v1`。排除预热，分别统计全部/NEW 请求，并单列失败、不完整及无效首正文 TTFT 的剔除数量；最慢1%取有效样本的 `ceil(N*0.01)`，不等同于这部分样本的P99。request ID关联要求Mock后端ID一致；重复日志不任意择一。各阶段仅在同一进程内相减，不推定缺失值为0，不以客户端TTFT减后端耗时估算网关开销。输出无正文/凭据，文件以排他创建禁止覆盖；不改变生产路径、Mock曲线或CSV口径。

2026-10-12：live-demo 统计新增 `semantic_repeat_requests` / `semantic_repeat_hits` / `semantic_repeat_recall_pct`；分母为计量阶段全部 repeat 请求（含失败），分子只含成功且 `HIT + L3` 的请求，L1/L2、MERGED 与预热不计语义召回。该指标用于 semantic 负载验收；exact 负载仍按其已有精确缓存指标评估。

`tools/live-demo/tune_p99.py --binaries-dir <目录> --reference <validation.json> [--rps 200 1000]` 是隔离的尾延迟探索工具；固定后端、输入与输出口径，先复位后预热，输出原始CSV/JSONL、每组 `tail-result.json`、`tail-candidates.json` 与研究用 `tail-selected.json`。选择先要求TTFT均值/P99、TPOT均值/P99和完成吞吐不退化且请求、输出、新请求缓存校验无误，再按TTFT P99排序；不自动修改交付profile或部署候选。单轮探索及通过不退化门均不能认证卓越档或官方成绩。

实时TPOT直接引用原生Sample的有效`TPOTMS`，与`client_tpot_valid_ms`列同源，不重复计算分母；历史实时值与CSV同源值可逐行核对。观测开启仍只改变记录旁路，原生计时、CSV及生成状态不变。

2026-10-11 完整演示交付：`server.py --binaries-dir` 支持预编译运行，PS入口自动发现相邻 `runtime/python` / `runtime/bin`。`--model-threads`、`--l3-concurrency {1,2,4}`、`--query-budget-ms {50,75,100,200}` 仅覆写本轮生成的配置并登记plan，不修改生产默认值。`tune.py` 使用独立冷缓存，默认探索54组参数，按各RPS语义平均TTFT（P99次序）选择候选；交付实测采用12组扫描，再交替组序验证200/1000RPS、exact/semantic各3轮。L3预热要求32个不同有效锚点实际落库及本地索引数量就绪；L3命中指纹必须对应同意图预热响应，避免仅按计量CSV把预热命中误报为答案不一致。完整交付包包含运行环境/原生依赖/权重；源码菜单仍输出轻量开发ZIP，离线包通过 `.source-files.json` 库存导出，无需Git。只停止工具自有进程句柄。

调参后续修正：`tune.py --rps 200 1000 --threads <列表> --concurrency <1/2/4列表>` 按各RPS分别探索并输出 `selected.json.by_rps`；默认全矩阵54组。`server.py --tuning-profile <JSON>` / PS `-TuningProfile` 在每轮开始按目标RPS应用对应已验证参数，重启自有模型，实际参数写入plan和实时面板。完整包附选中profile；用户可显式不传profile进行单套参数实验。`report.py <run>`生成三轮中位数、相对基线/关闭L3变化及真实计量有效性报告，负收益保留；`assemble.py`生成完整离线包、脱敏历史材料和SHA256清单。原始CSV/JSONL及分组JSON压缩存入各材料目录`raw-evidence.zip`，报告/图片与顶层摘要直接可读；`finalize.py`重新生成清单并校验最终ZIP，排除实时tmp及Python缓存。

### 实时三组演示（2026-10-11）

`python tools/live-demo/benchmark_targets.py --out <新目录> --rps 1000 3000 --rounds 3` 探索固定16节点、相同Mock曲线、50%语义重复负载下TTFT与NEW TPOT双50%目标。支持200..6000 RPS、10..60秒、1..5轮，奇偶轮交换基线/L3顺序；输入轨迹逐档冻结，1600条预热与512条不重合且各自不同的校准请求排除计量。`--replay-concurrency` 默认4096，范围512..16384，每组使用相同上限并记录实际值；有效性门要求派发迟到P99≤10ms，实测吞吐仍需独立评估。`--gateway`、`--binaries-dir` 可冻结二进制，自动寻找独立端口组；不操作现有面板。逐组保存CSV/JSONL、输入/二进制哈希、路由参数和实际节点参数，检查错误、NEW误命中、输出工作量、有效样本、L3全召回和答案指纹；未通过不得标为达标。均值/P99达标分别记录，各负载档位单独报告，不改变后端曲线或将高负载结果用于原1000 RPS结论；结束仅清理自有进程并保存退出记录。

语义候选生成数量至少为测量总请求数的两倍，为去重保留余量；轨迹冻结前保留每个生成语义文本的第一条记录，去除生成器较长序列的文本回绕。不同改写数量不足时明确报错要求缩短时长，不用L1/L2重复替代语义样本，也不改变新请求或输出。

对照工具 `--vector-search-concurrency 1..64`（默认2）仅覆盖生成配置的既有独立Qdrant检索池；模型并发2、查询预算75ms不变，保存实际池大小及脱敏 `/debug/cache` 快照以定位高负载拒绝/超时。`aggregate.json` 给出逐档配对降幅中位数、每轮目标是否均满足、错误/误命中/召回总数；不足3轮标记未复验，不把一轮探索作为稳定达标证据。

任一轮完整性失败时，聚合收益中位数为null，不用成功子集替代完整对照；单项无有效时延时降幅为null，不填0。逐轮失败数据和诊断仍保存。

`--fresh-vector-store` 是显式诊断对照：每轮停止工具自有Qdrant，按相同资源参数在新存储目录启动，保留旧存储并记录reset；轮内仍执行相同预热及两组对照。缺省复用Qdrant。输出显式标记是否启用，隔离控制通过不代表连续运行通过，不得混合两种条件宣称达标。

演示启动参数 `-VectorSearchConcurrency` / `--vector-search-concurrency` 支持0..64；未指定沿用源配置，0关闭独立池回到原共享闸门。仅修改本次生成配置，不修改生产默认、模型并发或QueryBudget。重复启动复用已有面板的当前设置，新参数需在新的演示启动时生效。

每次重建网关前先停止旧网关，再删除本工具记录的上一轮隔离集合。删除失败（包括Windows映射文件）时，仅停止自有Qdrant句柄，并用相同资源参数在新的短路径存储目录重启；旧存储及测试制品保留，不终止其他服务。每次退役的集合、错误和是否重启保存到 `vector-retirements.json` 并进入对照记录，避免将跨轮遗留资源当作固定初始状态；这属于压测轮次隔离，不证明同一生产集合的长期吞吐。

2026-10-12：快照`l3_settings.vector_search_concurrency`和每轮plan记录实际`cache.l3.vector_store.search_concurrency`；0为原共享依赖池，正数为独立Qdrant密集检索池。`l3_concurrency`在独立池开启时仍记录模型/画像池上限，两池总并发可能为两项上限之和。

`tools/live-demo/Start-Demo.cmd` / `Start-Demo.ps1` 编译并启动当前源码、三组独立 Mock 后端、轮询无缓存基线、动态网关 L3 关闭/开启配置、真实本地 BGE embedding/reranker 与 Qdrant，自动打开环回地址面板。默认使用 `tools/live-demo/showcase.json` 的推荐4000 RPS、60秒/组、50%语义改写版本、16节点/组；面板保留200/1000 RPS、精确重复及两版依次运行。脚本支持 `-Workload both|exact|semantic`、`-Rps`（200、1000及推荐档位）、`-Seconds 5..60`、`-ReplayConcurrency`（默认4096）、`-VectorSearchConcurrency`（默认8）、`-QdrantSearchThreads`（默认4，范围1..64）、`-RoutingConcurrency`（默认40，范围1..1024）、`-QueryBudgetMs`（默认75ms）、`-IndexRefreshMs`（默认30000，范围0..3600000；实际仍须小于L3 TTL）、`-Port`、`-Go`、`-Python`、`-L3Tools`、`-NoAutoRun`、`-NoBrowser`。5..60秒均可选；按每60000条测量请求扩展32个不同锚点，4000 RPS/60秒为128锚点、120000条唯一语义改写及120000条新请求。预热数量必须覆盖全部锚点，数量不足在生成前失败。逐行解析源文件、共享重复system字符串并逐行冻结轨迹，避免长时测试大文件整读/拼接峰值；不得重复文本补足。动态路由在生成副本启用现有预测守卫；一分钟演示资源参数与旧15秒探索分开记录，不能复用旧收益认证；每组预热后以512条不同且不重合的新请求校准，等待6秒后开始计量，plan记录并发及校准参数。语义L3全部repeat真实命中与答案指纹一致才标记有效。依赖与完整口径见 [演示说明](../../tools/live-demo/README.md)。通过公开 CLI/HTTP 契约调用网关，无生产模块依赖或修改。

PowerShell 入口使用 ASCII，兼容 Windows PowerShell 5.1 默认解码；CMD 在非0退出时显示错误并暂停，保留原退出码。`-Port` / `--port` 为优先起始端口，启动前临时独占探测页面、三个网关、Qdrant HTTP/gRPC、两模型和全部Mock端口；不可用时以200递增寻找下一套，页面上限65000，绑定页面成功后释放依赖探测套接字。实际地址供浏览器及所有依赖使用；无可用组时明确报错，不终止占用服务。重复启动探测这些候选端口上已有监听的 `/api/state`，识别 `application=routecache-live-demo` 或原演示三组状态结构；支持 `browser_lifecycle.version=1` 且未失败时仅打开现有面板，不新建进程或自动重跑压测；旧版或失败面板通过自身 `/api/shutdown` 停止，等待清理后启动新版并重新选择端口。`-NoBrowser` 不打开页面。未识别的占用服务不会被终止。

`POST /api/browser/heartbeat` 和 `/api/browser/close` 接受每个页面独立的 `client_id`（1..128个ASCII字母/数字/连字符/下划线），返回 `accepted`；心跳另返回生命周期版本、间隔和超时设置。前端每5秒心跳，`pagehide` 用Beacon通知离开，失败时以keepalive请求兜底；后台标签不发送离开通知。最后页面离开后5秒自动清理，刷新或其他页面心跳取消清理；已离开页面的迟到心跳不能恢复会话。浏览器崩溃时120秒心跳超时后进入清理。Python CLI `--browser-close-grace`（0..60秒，不含0）与 `--browser-timeout`（0..3600秒，不含0）可调整等待。尚无页面注册的无界面运行不会因超时停止。自动清理复用已有自有进程句柄清理，不改变计量或删除历史制品。

基线为关闭结果缓存与前缀的轮询网关；优化两面动态调度、L1/L2、前缀及 Mock 曲线相同，仅切换 L3。两个版本各含50%新请求，另50%为精确重复或唯一语义改写；“50%语义缓存版本”不承诺实际命中率50%。1600 条预热不计入成绩，同一轨迹分组依次回放、下一轮反转顺序；每轮重建缓存与隔离 collection。各版累计指标、曲线与证据独立保存，可切换查看；`/api/export?workload=exact|semantic` 单独导出，无参数同时导出两版。实际收益允许为负，不写预设百分比。

原生 `loadgen` 新增 `-live-jsonl <新文件>`（默认空，关闭）：每个请求完成后追加一条完整 JSON 行，互斥写入、O_EXCL 禁止覆盖。包含轨迹序号、种类/预热、计划/开始/完成时间、状态、缓存层/后端、有效首正文 TTFT、客户端 TPOT、Mock 解码 TPOT、派发迟到、输出工作量。无提示词、响应正文或凭据；未观测/不适用时延为 `null`。`finished_at` 从测量时钟耗时推导，采样写文件发生在测量完成之后。CSV 仍是权威来源，开关不改变其列及既有指标；写入失败最终返回非0。开启观测会产生记录开销，实时演示不作为正式性能认证。

### 实时诊断事件通道（2026-10-30）

**为什么需要它**：正式 CSV 是**运行结束时一次性写出的**，运行过程中看不到任何逐请求结果。「最后 CSV 里有 N 条连接拒绝」只能证明*发生过*，不能证明*何时发生*。要在异常窗口里触发一个短时网关 runtime trace，外部触发器必须**实时**知道具体错误何时产生——这正是 CSV 做不到的事。

**开关**（均默认关闭，缺省不传时热路径只有一次 nil 判断）：

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| `-diagnostic-events <新文件>` | 空（关闭） | 实时诊断事件 JSONL 的绝对路径；相对路径相对 `-out-dir` 解析；O_EXCL 禁止覆盖 |
| `-diagnostic-long-wait-ms <毫秒>` | `0`（不启用该检测） | 长等待候选阈值：请求写完后仍未收到首字节达到该值即登记一次候选 |

**事件类型**（每条一行 JSON，逐条 flush，因此外部读取方能实时看到）：

| 事件 | 登记条件 | 关键字段 |
| --- | --- | --- |
| `transport_error` | `http.Client.Do` 返回错误，且**不是** drain 宽限到期造成的在途截断 | `class`（按错误文本分类）、`error` 原文（截断到 512 字节）、`elapsed_ns` |
| `long_wait_candidate` | 请求写完（httptrace `WroteRequest` 无错）后仍未收到首字节，达到阈值 | `elapsed_ns`（写完至今） |

**每条事件的公共字段**：`run_id` / `index` / `trace_index`（本地请求身份，与 CSV 身份口径一致）、`warmup`（阶段标记）、`event_unix_ns`（跨进程可比的墙钟）、`event_elapsed_ns`（**同进程单调**耗时，以进程起点为基准）、`observation_unix_ns`（写入时的墙钟）、`queue_delay_ms`（观察延迟）、`dropped_total`（截至本条为止被丢弃的事件数）。

**错误分类**：按错误文本匹配 `connection_refused` / `connection_reset` / `eof` / `dial_timeout` / `read_timeout` / `broken_pipe` / `connection_closed`，匹配不上的一律 `unknown`。**`connectex` 本身不等于连接拒绝**——Windows 上 connectex 是一族套接字错误的总称，只有文本明确说明「actively refused」才算拒绝。该分类表与 `tests/tail-opt/diagnose_gateway_runtime.py` 的 `classify_transport_error` 保持一致，事后复算时可逐条交叉核对。

**失败可见性**：队列有界（4096）且发送**非阻塞**；队列满时丢弃并计数，`dropped_total` 逐事件递增并写进 `<事件文件>.summary.json`。写文件失败被计数且不再重试。汇总文件同时给出 `events_written` / `events_dropped` / `write_errors` / `max_queue_delay_ms` / `long_wait_threshold_ms`。

**它不是什么**：不是第二套结果账（成功率、失败率、TTFT/TPOT 仍以 CSV 为准）；不是 profiler；不阻塞请求热路径。**输出到独立文件，不污染正式 CSV**，也不改变 CSV 列、请求调度、重试、连接与结果统计语义。

**语义边界**：长等待候选只是**实时候选**。最终是否构成异常，仍须按既有完整判据核对：同请求唯一且有序的写入/首字节事件，写完→首字节 ≥10000ms，**且**同请求客户端 TTFT 减 handler TTFT ≥1000ms。客户端侧长等待单独出现**不是**异常：网关自身回放或合并（`HIT` / `MERGED`）的缓存响应会产生同样的长等待而没有前处理停顿。

HTTP 面板仅监听 `127.0.0.1`，`GET /api/state` 每秒消费完成样本，最近5秒曲线按组内计量开始对齐。TTFT 为首个非空正文；TPOT 仅对相同 new 请求的有效生成记录统计，HIT/MERGED 不填0。QPS 按成功完成计数；目标 RPS 与实际完成吞吐分别展示。L3 计数来自 `/debug/cache`；零观测显示空值。`POST /api/run` 启动固定轨迹对照，`POST /api/invoke` 仅在非压测期间转发真实 SSE，`POST /api/shutdown` 停止本工具拥有的进程句柄，不按名称/端口终止其他服务。

`GET /api/export` 导出最新完整一轮 CSV/manifest/summary、JSONL、轨迹、参数/哈希、脱敏配置及曲线；`GET /api/source` 打包当前工作区源码与依赖/部署脚本，排除运行目录、原生权重与二进制。前端可导出结果 SVG。所有运行文件只写 `tmp/live-demo/<新时间戳>/`，历史材料不删除；失败日志和 Qdrant 清理错误留存。完整性核验包含 CSV/JSONL 行身份与元数据一致、输入哈希、HTTP错误、新请求误命中、输出工作量和有效延迟样本，未通过不得出有效性结论。

### 精确重复对照（2026-10-10）

`tools/loadgen/run-exact-comparison.py --out <新目录> --fleet <自有Grok32目录名>` 使用现有冻结32节点服务曲线与原生 loadgen。默认5000 RPS、60秒、3轮交替顺序；`--seconds` / `--rounds` 可缩小诊断规模，`--gateway` / `--loadgen` 指定二进制，`--profile tpot` 显式测试按实测量级调权的候选（不修改生产默认配置）。运行前须等待 `owned-fleet.ps1 -Action Start` 成功结束。轨迹严格50%逐字节精确重复、50%唯一算术请求，两侧输入一致且共享长system前缀；不插入会话nonce。两侧预开1024条连接、1600条100 RPS推理预热，均不计入成绩。L3两侧关闭；基线关闭结果缓存/亲和并采用轮询，优化侧启用L1/L2与动态路由。仅复位通过身份校验且无在途请求的自有后端，最终只终止自己的网关进程。

原生loadgen新增 `-connection-warm`（默认0，范围0..4096）：仅用于网关轨迹回放，不能与直接多后端回放混用；每批128个 `GET /healthz`，持有响应体直到全部连接打开，再drain/close归还连接池，准备期限30秒。请求失败或非200时不开始回放；CSV旁单独保存 `.connection-warm.json`，manifest登记请求数。零值保持原行为，既有时延/输出指标定义不变。

容量诊断可显式使用 `--nodes 16 --admission 40 --upstream-conns 264 --concurrency 8192 --connection-warm 4096`；默认32节点，单节点准入40、上游连接48、客户端并发/预连接2048。两侧使用相同节点集合和连接预算，改变节点数必须作为独立工况登记，不能把16节点的收益推广到32节点。脚本所有相对文件参数从仓库根解析。稳态成功完成RPS使用计量窗口扣除首尾各5秒的逐秒完成数；原生summary的trace `qps`是派发速率，不能直接当成功吞吐。有效性门另要求派发迟到P99≤10ms、稳态成功完成均值≥4950 RPS、优化侧重复响应指纹与预热相同、新请求无HIT/MERGED；`dual_50_mean_and_p99` 要求全部有效性门及TTFT、客户端TPOT、回源Mock TPOT的均值/P99均降低至少50%。

输出 `plan.json`、配置、原始CSV/manifest、全部失败与 `comparison.json`。TTFT及客户端TPOT同时保留均值/P99；HIT/MERGED不填零混入TPOT，Mock生成TPOT独立统计。零失败、完整32工作单位、输入哈希一致、派发不少于4950 RPS只是对照有效性门，不自动认证50%收益或真实模型性能。

最终TPOT对照仅使用双方相同的 `kind=new` 轨迹身份；既有混合generation统计保留在原文件，独立复算保存 `paired-cohort-audit.json`，不覆盖原始CSV/summary。TTFT仍统计完整50/50总体。稳态完成数按计划计量起点和预登记秒数建桶，双方使用相同的内部时间窗。

### M14 审计准备（2026-10-04）

新增 `tools/loadgen/protocol.go`、`protocol_test.go` 属本模块允许读写范围。接口测试只能认证映射、期限、取消、drain 和记录语义；扰动、基线资格与收益空间分别待运行裁定。

| 参数 | 默认值 | 契约 |
| --- | --- | --- |
| `-direct-targets` | 空 | 逗号分隔的有序 HTTP(S) 后端 URL，仅用于固定轨迹；为空时仍调用 `-url`，不得自动将该入口认定为 D0 或 G0 |
| `-direct-phase` | 0 | 计量段初相位，范围 `[0,n)` |
| `-direct-warmup-phase` | 0 | 预热段初相位，范围 `[0,n)` |
| `-request-timeout` | 2m | 每个逻辑请求的有限 context 期限，从实际开始执行算起；2m 只是工具保护默认值，正式 Mock 工况需预登记明确值 |

目标映射为 `targets[((TraceRecord.I-1)%n+phase)%n]`。`I` 是原始轨迹的正整数唯一全局身份，允许不连续、不按编号排序；计划时刻必须非负且按文件顺序不递减。预热和计量均不重置 `I`，分别使用登记的初相位；manifest 保存两段实际编号列表。映射不读取执行顺序、响应速度、缓存结果或输出长度。单目标保持原地址选择，但新增期限、计时和 schema 已改变工具身份，历史成绩不自动继承。

计时使用 Go 单调时钟差：`StartedAt` 在实际执行入口、构造请求体和获取连接之前；计划派发 `ScheduledAt` 不作为服务延迟起点。`dispatch_lag_ns` 是两者之差；`connection_wait_ns` 是 GetConn/GotConn 区间之和，包含连接获取、可能的建连/TLS 等开销，不能直接当作纯连接池排队。墙钟日期仅供审计，不跨进程相减归因。原始纳秒字段与事件观察标记分别保存，发生于同一计时刻的事件允许有效零值；旧首内容上界字段继续保留，不用上界冒充原始零时刻。

客户端没有应用层重试，`client_attempts` 仅统计 `http.Client.Do` 调用，不能证明 transport 的实际线上发送次数，更不能证明网关后端调用次数。所有新行 `backend_attempts_known=false`，`backend_attempts` 为空；JSON 为 `null`。上游重试、回退、并行分发仍需 M11/M13 的可关联日志，不由 M14 推断。`run_id + trace_index` 为关联身份，请求头新增 `X-Loadgen-Run-Id`，沿用 `X-Trace-Index`；不改变 body、缓存键或路由输入，不声称当前网关已保存/转发新增头。

Keep-alive开启，idle连接总上限8192、每host4096、90s idle timeout并禁用压缩；显式连接建立期限5s，`MaxConnsPerHost=4096`同时约束建连、使用中和idle连接，防止Windows关闭套接字阻塞时无界建连耗尽线程。manifest登记实际连接上限；等待仍计入请求原有时延，不修改CSV指标或失败分母。禁止自动重定向，3xx 原样作为失败响应审计；逐请求 deadline 同样覆盖响应体读取。请求超时为 `request_timeout` 且计失败，父运行取消为 `run_cancelled`，派发前取消为 `not_dispatched_cancelled` 且尝试为 0。每条计划轨迹保留一行，包括未派发任务；未派发 `started_at` 为空。轨迹末次输入后继续等待全部任务完成或有限期限触发，不在输入窗口末端截断在途请求。整体 `-trace-timeout` 是额外兜底，触发时仍保留全部审计行，不能用这种轮次认证完整基线。

正式运行前写 `<csv>.manifest.json`（已有 CSV、summary 或身份文件拒绝覆盖）：包含 schema、随机 run ID、运行二进制 SHA256、构建信息、实际回放记录摘要、轨迹文件 SHA256、目标有序列表、两段编号/初相位、模型、期限与传输参数。原始文件 hash 与实际解析记录 hash 分开，运行身份不从历史标签推断。该 manifest 不自动冻结网关、后端、环境或官方工具；这些身份仍由实验协议补齐。直接调用 `Run/RunTrace` 且未给 CSVPath 时，身份仍在 Result 中，未写外部 manifest，不作为正式落盘准备完成的依据。manifest 不导出 API Key。

`response_complete` 对流式要求完整读取、恰好一个有空行分隔的 DONE、DONE 后无数据事件、JSON 数据事件可解析；对非流式要求完整读取有效 JSON 且不超过 32MiB。它不保证答案正确或符合 OpenAI 全部 schema。`usage_observed` 与 `output_units_valid` 分开，后者要求显式非负整数 prompt/completion 字段；观察到的 0 不等于缺失。`client_tpot_state` / `generation_state` 使用 `valid`、`missing`、`not_applicable`；状态只是测量资格的一部分，正式统计还须检查 HTTP、成功、内容/输出与正确性门。HIT/MERGED 自身生成指标不适用，可空列不写 0。旧数值列保留兼容，不能脱离新增状态平均旧整列。

Summary 新增 `protocol` 和 `protocol_audit`。审计分别报告全部/计量逻辑请求行、实际开始数、客户端 Do 次数、完整响应数、缺内容与缺/非法单位数、各终止状态，以及未知后端尝试数；不得用旧成功延迟分母替代完整审计分母。正确性仍需轨迹黄金标准或外部校验，不由该计数段认证。

共同不确定性的判定对象为 `H=abs(L_on-L_off)-max(r*L_off,a)`，目标 `H<=0`；每次区间估计需联合处理 on/off 并重新计算预算，不能固定 off 点估计。这里不认证 bootstrap 或其他估计方法；轮次层次、时间相关、尾部分位样本精度、方法和水平需运行前登记。预先固定且全部必须通过的门禁与仅作诊断的指标分别列出，不能机械要求统一多重比较校正；允许挑选指标或重复择优报告会产生额外选择问题。接口测试通过、经验重复未超预算、等效性支持、基线合格与收益空间裁定分别登记，互不替代。



### `prediction-diagnostic` — 有界服务曲线校准诊断

该工具执行冻结的固定后端诊断矩阵，最多 2 个后端 × 3 个预先声明负载档位 × 2 次重复，共 12 runs；每 run 最多 300 条 measured requests。它必须在服务启动前冻结并哈希配置、轨迹、负载档位、预热、顺序、重复次数、有效性门和源码身份。快/慢节点分开运行；结论只适用于该固定后端与负载，不反推原多后端请求的反事实延迟。

报告只对实际派发到目标后端的请求计算误差。CSV 的 client elapsed、Gateway access log 的 gateway elapsed、Mock `mock_request_stages` 的 backend elapsed 以同一 `request_id` 关联，但来自不同进程计时器，不能直接互减。Mock 输出量按 `mock_output_work_unit` 报告，不称 tokenizer token。无效、失败、取消、未完成和派发到其他节点的请求保留并单独计数；P99 只作最多 300 样本的诊断统计，不得声明稳定尾分位。

#### Decode-load 单位对照与路由 A/B

`run-decode-load-unit.ps1` / `analyze_decode_load_unit.py` 是独立实验入口，不改写既有轮次。`Prepare` 按各后端冻结到达率分别生成固定轨迹（含 16/64 输出分层与显式 warmup 边界），生成 shadow 与路由两档配置，并冻结源码/二进制哈希、独立 seed、运行顺序、负载、派发门及误差门槛；`Prediction` 先用同一请求的只读 shadow 读数比较旧/新预测与完成后的 Mock stage 真值。只有固定预测门通过，`RouteAB` 才允许按冻结的交错顺序运行最多 8 次双后端路由对照。所有 run、失败原因、逐请求输入日志、有效性与哈希证据都保存在新实验目录。Trace 模式下汇总的 `offered_rate` 与 `qps` 使用非 warmup 请求的客户端 `StartedAt` 间隔；`planned_trace_rps` 使用完整 trace 首末计划时间差。跨重复汇总 actual arrival rate 时，先分别计算各 run 的 measured 开始跨度，再合并有效请求数与跨度，不计 run 间空档。warmup 仍保存在 CSV，但不进 measured 吞吐或延迟分位数。预测误差改善不自动表示路由收益，Mock 结果也不表示真实模型达标。

#### 未见 Mock 数据路由泛化

`generate-routing-scenarios.py` 生成固定风险覆盖目录；`run-routing-generalization.ps1 -Stage Prepare` 生成独立 seed 的 trace、轮询/legacy/output_only 配置，构建并冻结源码、二进制、配置与轨迹哈希。`-Stage Run` 按预登记顺序运行两个拥塞代表场景 × 三种策略 × 两次重复；每 run 300+ measured 请求，缓存关闭，三方 request ID 与实际 Mock 输出对账，dispatch lag 与实际到达率作为有效性门。过门失败的 run 保留为 INVALID，不重跑。输出使用 Mock 专属 work unit；预测误差与实际路由结果分开分析。低负载 batching=none 检查使用独立有界验证，不混入正式 12-run 主矩阵。场景参数、允许退化范围和选择规则见实验目录 `FROZEN-DESIGN.md`。

`run-routing-diagnostic-v3.ps1` 的 `Prepare` / `Smoke` / `Run` 执行 v8 修复诊断；同一入口逻辑的 `run-routing-diagnostic-v4.ps1` 执行 v9 P99 扩样。两者均直接按已分配端口生成四策略配置，检查源码、二进制、配置、轨迹及冻结设计哈希；四策略都须通过 16-work-unit HTTP Mock 生成 Smoke；Run 按计划到达时间派发 trace，客户端并发为 256。v8 为 2 场景 × 4 策略 × 2 重复（16 次）；v9 扩为 knee 每 run 3000、burst 每 run 2880 条测量请求，并各跑 3 次（24 次）；每次均有 200 条预热，遇首个 INVALID 停止、不补跑。端口占用检查基于 TCP listener 列表；readiness 核验后端模型身份与网关 readyz。正式路由对照关闭缓存和前缀复用。`analyze-routing-diagnostic-v3.py` 按 request ID 关联客户端、网关与 Mock 日志；TTFT 用首个可见内容，实际 MISS TPOT 用 completed Mock decode_wall_ms/output_work_units，预测误差只和已选后端的实测配对；另按后端、输出档、负载阶段生成预测误差和实际分布 CSV，并分别评估 v8 修复假设和 v9 稳定性门槛。v7、v8、v9 原始矩阵位于各自独立目录，不覆盖旧记录。v8 假设见 `experiments/MOCK-ROUTING-REPAIR-HYPOTHESIS-20261002.md`；v9 扩样规模、seed、运行次序与验收规则见 `experiments/MOCK-ROUTING-SAMPLE-EXPANSION-DESIGN-20261002.md`。

### `loadgen` — 主压测器

**为什么自己写而不用 wrk2 / Locust**：

1. **需要逐请求的 TTFT 与 TPOT**。wrk2 只能给整体延迟分位数，拿不到「首 Token 到达时刻」；而 TTFT 正是决赛核心指标。
2. **需要混合确定性流量**。赛题规定「50% 重复请求（考察缓存）+ 50% 随机新请求，持续 10 分钟」。重复请求必须来自**固定集合**（否则无法复现），新请求必须**每次不同**（否则污染缓存考察）。通用工具很难表达这个约束。
3. **需要产出可复算的原始数据**。报告里每个百分比都必须能由 CSV 重算。

同时提供 `tools/locustfile.py`（Locust 脚本）满足交付要求；`loadgen` 用于产出报告里的精确数据。

#### 参数

| 参数 | 默认值 | 语义 |
| --- | --- | --- |
| `-url` | `http://127.0.0.1:8080` | 目标地址（网关或直连后端） |
| `-key` | `sk-dev-local-only` | API Key |
| `-model` | `qwen2.5-14b-instruct` | 模型名 |
| `-concurrency` | 8 | 并发数（worker 数） |
| `-rps` | 0 | **【开环】**总请求速率，由所有 worker 共同分摊。**0 表示闭环模式**（由并发决定负载） |
| `-no-jitter` | false | 关闭开环模式下的派发抖动（抖动用于消除 worker 同步造成的周期性突发） |
| `-duration` | 60s | 压测持续时长 |
| `-warmup` | 10s | 预热时长（数据不计入统计，但仍落盘并标记） |
| `-drain` | 5s | 阶段结束时等待在途请求跑完的宽限时长。**避免取消请求被网关误判为后端故障** |
| `-repeat-ratio` | 0.5 | **重复请求占比**（赛题规定 `0.5`）。「50% 重复 + 50% 随机新」这一考察口径由它唯一决定；开环与轨迹两条路径都读它（`pickPrompt` / `pickTracePrompt`）。`deploy/docker-compose.yml` 的 demo profile 显式传值 |
| `-dataset-size` | 200 | 重复请求集合大小 |
| `-repeat-mode` | `exact` | **重复请求的形态**，两个取值：`exact` = 逐字节相同的重复（历史口径，命中的是 L1/L2 精确缓存）；`semantic` = 同一道题每次换一种说法（命中的只可能是 L3 语义缓存）。**开环与固定轨迹两条路径都读它**（`pickPrompt` / `buildTrace` 内的 `repeatNext`），轨迹路径同样由固定种子保证逐字节可复现。模板池按**改写幅度**分三档、逐条轮转，每条都带 `rewrite_kind` 标注：`rewrite_light`（只加引导语/收尾语，问法句与锚点逐字一致，96 条/题）、`rewrite_medium`（换同义问法，672 条/题）、`rewrite_heavy`（换提问框架重述，480 条/题）。三档都保持**题号、真实主题**与"三个要点"这一语义意图不变。⚠️ 两种口径的结论不可互推 |
| `-negative-ratio` | 0 | **【仅 `-repeat-mode semantic` 生效】重复请求里"硬负样本"的占比**（历史口径：从重复面**内部**切分）。硬负样本 = 与某道锚点题同主题但改了**一个关键槽位**的请求，正确答案与锚点不同，因此**不允许**命中语义缓存。八个探针：`slot_count`（`三个要点→五个要点`）、`slot_count_arabic`（`三个要点→5 个要点`，与上一条只差数字写法，用于把"没被拦住"归因到"不认中文数词"还是"计数没有单位"；**它与 `slot_count` 共享 `intent_id`**，见下）、`slot_target`（`要点→主要风险`）、`slot_polarity`（`肯定→否定`）、`slot_example`（`要点→典型例子`）、`slot_order`（`要点→优先顺序`）、`slot_cost`（`要点→主要成本项`）、`slot_boundary`（`要点→不适用条件`）。每条仍逐字节唯一（8 探针 × 8 引导语 × 8 收尾语 = 512 条/题）。默认 `0` 保持历史口径；**要算出误命中率必须显式传值**。⚠️ 与 `-negative-share` 互斥 |
| `-negative-share` | `-1` | **【仅 `-repeat-mode semantic` 生效】硬负样本作为「独立安全集」占总请求的比例**（新口径，2026-09-26 新增）。取负值 = 未启用（走 `-negative-ratio` 的历史路径）。启用后：**硬负样本按该比例额外追加，不占 `-repeat-ratio` 的份额**——于是 `-repeat-ratio 0.5` 就是"真正语义改写占总请求的 50%"，重复面 100% 是真正的改写，误命中的分母与改写的分母不再互相污染。安全集条数 = `round(计量条数 × share)`，按 Bresenham 式均匀**插入**主序列（不是堆在尾部），计划间隔不变、总跨度按 `(N+M)/rps` 变长。安全集内**每个（锚点题 × 探针）只发一次**（见下），因此任何一条负样本命中都只可能与**别人的**条目有关。⚠️ 与 `-negative-ratio` 互斥，同时传值时后者被忽略 |
| `-max-tokens` | 64 | 单请求最大输出 Token 数。**启用 `-length-mix` 后不再参与请求构造**（每条请求的 max_tokens 由所属档位给出，显式传值时会打印提示） |
| `-length-mix` | 空 | **【混合输出长度】**各档占比，形如 `short:0.3,medium:0.2,long:0.4,xlong:0.1`；每档可内联上限 `name:share:max_tokens`。**空 = 未启用 = 单一长度的历史行为（逐字节不变）**。详见下文「混合输出长度档位」 |
| `-length-config` | 空 | **【混合输出长度】**档位表 JSON（`{"tiers":[{"name":"short","max_tokens":96}]}`），给出各档 `max_tokens`；示例见 `tools/loadgen/length-config.example.json`。相对路径相对 `-out-dir` 解析（与 `-trace` 同一约定），**引用仓库内那份示例时请传绝对路径**。留空时用内置档位表（`DefaultLengthTiers()`）。档位上限的解析顺序：**内联 > 本文件 > 内置表** |
| `-mock-status-url` | 空 | **【混合输出长度】**可选：启动时 GET `<该地址>/admin/status`，用后端**实际**的 `tokens_range` 判定各档能否被区分，并给出建议的 Mock 启动参数。**只读一个 GET，不发推理请求**；取不到时打印「未验证」而不是猜一个值 |
| `-stream` | true | 是否流式（**TPOT 需流式**） |
| `-system-prompt-repeats` | 40 | System Prompt 重复段数（模拟长前缀） |
| `-prefix-pool` | 1 | 不同 System Prompt 的数量。**>1 才能有效评估前缀亲和的价值** |
| `-tenant` | `loadtest` | 租户头，避免被限流 |
| `-csv` | 空 | 原始数据输出路径；相对路径会相对 `-out-dir` 解析 |
| `-label` | `run` | 本次运行标签，写入 CSV |
| `-quiet` | false | 减少输出 |
| `-out-dir` | 空 | 产物目录（**必须是绝对路径**）。留空时依次取 `MAAS_GATEWAY_ARTIFACTS_ROOT`、可执行文件同级的 `artifacts` 目录 |

开环派发的 1ms 计时器只负责唤醒；累计计划额度为 `floor(单调时钟真实经过秒数 × 总目标 RPS)`。计时器漏拍后补齐累计额度，不再按拍数或 worker 数截断额度。有界 worker 队列满时阻塞，窗口到期即停止补发；实际请求数、失败数与 `offered_rate` / `rate_deficit_pct` / `rate_ok` 仍来自真实请求样本，队列额度不能当作已派发 HTTP 请求。补发可能形成突发，实际速率不足仍须保留，不能宣称达到设定 RPS。

#### 缓存分类与 TPOT 分母

`loadgen` 将 `STORED_HIT`、`MERGE_WAITER` 与后端生成请求分开。TTFT 按请求分类统计；TPOT 只对确实执行了本请求后端生成工作的 `MISS`、`BYPASS`、`DISABLED` 和无缓存头的直连 `NONE` 样本计算。缓存回放与合并等待者没有自己的模型解码阶段，必须从总体及分档 TPOT 分布中排除，不能以 0 代入。汇总 JSON 的缓存分桶、长度档和总体 TPOT 同时输出各自的 `n`；空分母输出 `n=0` 且统计值为 `null`，读取方不得把缺失观测当作零。未知缓存结果也不推断为模型解码。新增 `backend_generation_work` 汇总只统计这些后端生成类的完成请求数与实际 `completion_tokens`；旧 `tokens_per_sec` 保持其包含客户端收到的回放 token 量的响应吞吐口径。流式评测还要求恰好一个 `[DONE]`，且终止事件有空行分隔符、终止后没有数据帧；不满足时样本记为失败。

#### 固定轨迹模式（推荐用于对照实验）

| 参数 | 默认值 | 语义 |
| --- | --- | --- |
| `-trace` | 空 | 回放这份 JSONL 轨迹（**与 `-rps`/`-duration` 的随机流量互斥**） |
| `-trace-out` | 空 | **只生成**轨迹文件到该路径，不发压 |
| `-trace-count` | 0 | 轨迹里计量段的请求条数（`0` = 按 `-rps × -duration` 推导） |
| `-trace-seed` | 20260919 | 轨迹生成的**固定随机种子**（与墙钟无关）。它是「两面拿到逐字节相同的请求序列」得以成立的前提：换种子即换一批输入，对照实验两面必须用**同一个**种子 |
| `-length-order` | `legacy` | 固定轨迹长度档位顺序：`legacy` 保留原分配；`shuffled` 用固定 seed 打乱；`balanced` 尽量让每个长度档均匀落在 round-robin 的两类位置，并平衡计划 `max_tokens` 工作量 |
| `-trace-timeout` | 30min | 轨迹回放的兜底超时。轨迹模式**不设窗口截断**，仅防单个请求挂死；汇总 OfferedRate/QPS 按非 warmup 样本实际 StartedAt 时间跨度计算，避免 warmup 与 drain 时间稀释 measured rate |

轨迹回放使用单个计划时钟按文件顺序派发到有界FIFO队列，HTTP worker数为 `-concurrency`（至多轨迹条数）；队列容量与worker数相同。未来请求不再各创建goroutine/timer。有空闲worker时，慢请求不会阻止其他已到计划时刻的记录派发；队列/并发槽不足造成的延迟仍记入 `dispatch_lag_ms`。每条原始计划时刻、身份、请求内容、取消记录与最大HTTP并发保持；相同到期时刻的派发顺序改为FIFO，属于新工具身份，历史成绩不自动继承。

**为什么必须有轨迹模式**（它解决的是对照实验的合法性，不是性能）：

| 问题 | 轨迹模式的解法 |
| --- | --- |
| 原先开环压测每次用 `time.Now().UnixNano()` 播种随机源，「新请求」提示词里还嵌了墙钟时间戳 → 基线与网关两面拿到的**不是同一批请求**，差异里混进了输入差异 | **输入固定**：两面逐条使用同一份 Prompt / System / 顺序 / `max_tokens`，生成过程与墙钟无关（固定种子） |
| 固定窗口（`-duration`）结束时在途请求被截断，跑得慢的一面丢样本更多 → 「未完成」与「失败」的出现概率与被测系统快慢相关，是对慢的一面的二次惩罚 | **计划时刻固定**：派发时刻由轨迹给出，与被测系统快慢无关（真开环）。跟不上计划时 worker 会「迟到」，迟到量逐条记入 `dispatch_lag_ms` |
| 窗口截断导致 `in_flight` 残留 | **跑完为止**：轨迹是有限集合，不设窗口截断，`in_flight` **在结构上不可能出现**。「零未完成」是设计保证，不是运气 |

实测记录（写在 `tools/loadgen/trace.go`）：第 2 轮基线出现 3 个未完成、5 次失败，P99 从 1085ms 跳到 6839ms——这类数据不能作为成绩。

#### 逐请求正确性标记（2026-09-25 新增）

**为什么需要**：`kind` 只是「重复 / 新」两值，**不能当正确性黄金标准**。实测缺陷：旧版 `kind=new` 只有一个句子模板，1182 条请求里 30 个字符有 21 个是公共前缀（只有结尾 8 位任务号不同），语义模型看它们几乎是同一句话，于是在 L3 消融实验里出现**大量 new 请求命中 L3**——那是误命中，但只看 `kind` 分不出来，于是污染了命中率与误命中率的解释。

现在轨迹（`TraceRecord`）与 CSV 都带上六个标记字段，语义如下：

| 标记 | 取值 | 语义 |
| --- | --- | --- |
| `intent_id` | `anchor-0007` / `ni-013-04` / `neg-0007-slot_count` | **意图标识**：同一道锚点题的多次改写共享 `anchor-<题号>`；新请求每条一个唯一意图（`ni-<主题号>-<任务号>`）；硬负样本按「锚点题 + 探针」给 id |
| `expected_l3_hit` | `true` / `false` | 这条请求**应当**被缓存命中并返回 `expected_answer_id` 对应的答案吗。`true` = 锚点原句与三档改写；`false` = 语义不同的新请求与硬负样本（这两类只可能是 MISS） |
| `expected_answer_id` | `ans-anchor-0007` 等 | 该条**应当**得到哪个答案 |
| `rewrite_kind` | `anchor` / `rewrite_light` / `rewrite_medium` / `rewrite_heavy` / `negative` / `distinct` | 相对锚点的形态。`negative` 与 `distinct` 是**对照样本**：它们应当 MISS |
| `mutation` | `wording_light` / `wording_medium` / `wording_heavy` / `slot_count` / `slot_count_arabic` / `slot_target` / `slot_polarity` / `slot_example` / `slot_order` / `slot_cost` / `slot_boundary` / `topic` | 改动的维度 |
| `changed_slots` | `lead;tail` / `count:3->5` 等 | 改动的槽位清单（分号分隔），用于按**改写幅度**分组统计 |

#### 锚点语料：每个锚点必须是**真实不同**的问题（2026-09-26 重做）

**为什么重做**：旧锚点原句是 `高频问答第 %d 题：请简要说明该主题的三个要点。`——**只有题号不同**，"该主题"是个没有内容的占位符。于是 `-dataset-size 10` 造出来的"10 个不同主题"其实是同一句话换编号：`expected_answer_id` 声称有 10 个不同答案，而语料里根本没有 10 个不同的问题。实测对照（`127.0.0.1:18081`，bge-small-zh-v1.5）：

| 句子对 | 两两余弦中位 | max |
| --- | --- | --- |
| **旧**锚点 × 旧锚点（只差题号） | **0.9641** | 0.9848 |
| **新**锚点 × 新锚点（真实主题） | **0.6268** | 0.7213 |
| 改写 × 它自己的锚点 | 0.9405 | 0.9710 |
| 改写 × 异题锚点 | 0.5530 | 0.6804 |

旧语料里"**不同题**"的相似度（0.9641）甚至**高于**"同一题的改写"（0.9405）——"跨意图命中"里混进的其实是"同一问题换编号"，把它当成产品缺陷是过度声称。

**现在怎么设计**：

1. **锚点主题池 `anchorSubjects`**：16 类 × 16 条 = **256 个真实主题**，文本直接进入锚点原句与全部三档改写模板（`%s` 槽位）。抽取按**跨领域散布**（先走类别、再走类内序号），因此 `-dataset-size 10` 得到的是 10 个**不同领域**的主题，而不是同一类里的 10 条——同类主题天然更近，顺着取会把锚点之间的语义距离压小。
2. **主题长度上限 21 rune**（`anchorSubjectMaxRunes`）：Mock 的 `makeAnswer` 只取最后一条 user 消息的**前 40 个 rune** 区分回答，锚点前缀占 19 个 rune，越界会让两个不同主题得到**逐字节相同**的答案，"每个锚点的答案确实不同"就失效。`auditSemanticTrace` 会逐条检查并在生成轨迹时打印。
3. **选材与 `newIntentSubjects` 分属不同领域族**（如实记录，因为它影响结论的适用范围）：锚点取"生活与办事类高频问答"（出行 / 医疗 / 报销 / 人事 / 政务…），新请求仍取"分布式系统工程机制"。两池语义距离因而较大，`distinct` 不容易因为"主题本身就近"而蹭到锚点条目。**代价**：本语料不能用来证明"跨领域的近似主题不会误命中"，那需要另建一组刻意的近邻语料。
4. **模板占位符校验**（`renderRewriteTemplate`）：改写模板池是手写的，漏掉 `%s` 或写错顺序**不会报错**，只会静默地把所有题渲染成同一个问题——那正是旧语料的缺陷形态。渲染后反查文本是否含该题主题，不含则退回带主题的锚点核心句。
5. **`slot_count_arabic` 与 `slot_count` 共享 `intent_id`**：两者问的是**同一个问题**（"五个要点" = "5 个要点"，M8 的中文数词归一已把两者映射到同一个槽位），它们互相命中是**正确行为**。旧版把两者当成两个 `intent_id`，于是这条正确命中被记成"跨意图误命中"——2026-09-25 那轮实测的 51 条"跨意图"里 **50 条**正是这个假阳性。

**硬负样本（安全集）的三个自查**（`auditSemanticTrace` 生成轨迹时打印）：① **锚点语料**（主题去重数 / 超长主题数）；② **安全集唯一性**（`每个（锚点题 × 探针）只发一次` 的容量与实际重复数）；③ 池子容量（每档的"单题最多抽 N / 池子 M"）。

**新请求的语义多样性**（P0 缺陷的修法）：`new` 请求不再来自单一模板，而是**主题 × 分析任务**的组合式语料——16 个技术领域 × 16 个主题 = **256** 个真实主题（`newIntentSubjects`），× 12 种分析任务（`newIntentTasks`：风险排查 / 对比取舍 / 容量估算 / 验收清单…）= **3072** 个语义不同的意图。抽取顺序是「主题慢轮转、任务分层」：连续两条新请求主题必然不同，同一个（主题, 任务）组合要过 3072 条之后才会重复。**每次唯一**这一既有特性保持不变：结尾仍用固定种子的 8 位十六进制任务号（与轨迹序号双射，长度不足以匹配任何敏感规则）。

**轨迹自查**（`auditSemanticTrace`，生成轨迹时打印）：① 整份轨迹的**字节唯一性**（重复文本必须为 0，否则那些请求会命中 L1/L2 精确缓存）；② **池子容量**（每道题在每一档上的抽取次数不得超过该档模板池，判据是"单题最多抽 N / 池子 M"）；③ **新请求意图数**（唯一 `intent_id` 数必须等于新请求条数，否则说明意图空间被抽干、新请求之间开始语义重复）；④ `expected_l3_hit` 分布。实测踩到过两次：`rewrite_light` 与 `rewrite_medium` 撞出 70 组重复文本（medium 池里有一条问法与锚点原句逐字相同）、硬负样本只有 3 条固定文本导致 210 行重复——两处都已修正，现在 304 条短轨迹与 2440 条长轨迹的重复文本均为 **0**。

#### 逐请求正确性口径（四象限）

`X-Cache-Layer: L3` 只说「命中了 L3」，**不说明这次命中对不对**。有了 `expected_l3_hit` 与逐请求的 `X-Cache-Layer` + 响应指纹，就能把命中拆成四类：

| 类别 | 判据 | 为什么重要 |
| --- | --- | --- |
| 1 语义重复**正确命中** | `rewrite_kind=rewrite_*` ∧ `cache_layer=L3` ∧ 指纹属于该意图真实生成过的答案 | 这是 L3 的收益本身 |
| 2 不该命中**却命中 L3** | `expected_l3_hit=false` ∧ `cache_layer=L3` | 分母 = 全部对照行（`distinct` + `negative`） |
| 2a 其中**跨意图误命中** | 命中返回的指纹属于**别的** `intent_id` | **最严重**：把别人的答案返回给了用户 |
| 2a′ 其中**锚点族**命中 | 2a 的子集：指纹属于 `anchor-*`（即**正常问题**的答案） | 从"拿到了另一条同样不该命中的负样本的答案"里分出"拿到了正常用户的答案"，前者是语料自污染、后者才是真张冠李戴 |
| 2b 其中**同意图复用** | 命中返回的指纹属于**同一个** `intent_id` | 答案语义仍是这道题的答案，**不计入误命中**，单独报告 |
| 3 命中后**答案不一致** | `cache_layer=L3` ∧ 响应指纹**不在**该 `intent_id` 真实生成过的指纹集合里 | 直接证据而非推断：指纹不属于本意图 ⇒ 返回的是别人的答案 |
| 4 未命中**正确回源** | `expected_l3_hit=false` ∧ 未命中任何缓存层 | 对照样本的正常表现 |

**`unexpected_l3_cross_intent` 的确切定义**（本工具实现的口径，可逐行复算）：

> 一条 `expected_l3_hit=false` 的请求命中了 L3，且它**实际返回的答案指纹**落在某个 `intent_id ≠ 本条 intent_id` 的意图**真实生成过**的指纹集合里。

实现分三步，全部由 `computeSemantics` 在请求现场完成：

1. 按轨迹序（非轨迹模式退化为样本序号）还原真实发生顺序——"哪一条先生成答案"只在这个顺序下有意义；
2. 建 `own[intent_id] → {指纹}`：所有**非命中、非失败、非预热排除**的行（**含预热段**）登记的响应指纹。预热段必须算进来，它才是把条目灌进索引的那一段；第一版只统计计量段，88 条 L3 命中里 64 条被错报为"答案不一致"；
3. 逐行判定：`owners = {intent | 指纹 ∈ own[intent]}`；`owners` 含别的 intent ⇒ 跨意图。

**为什么必须拆出 2a/2a′/2b**：把整个硬负样本族标成 `expected_l3_hit=false` 时，一个"同一探针的另一个礼貌语变体"命中它**自己族内**先前写下的答案，答案在语义上仍是这道题的答案——那是**同意图复用**，把它算成"误命中"就是过度声称伤害。只有跨意图命中才真的把别人的答案返回给了用户。

**2026-09-26 起，2b 这一类在独立安全集口径下应当为 0**：`-negative-share` 让**每个（锚点题 × 探针）只发一次**（`negativeLayout`），安全集里不存在两条"问同一件事"的请求，因此"命中自己族"这条路径被结构性消除。⚠️ 历史口径（`-negative-ratio`）不保证这一点——它按设计会给同一探针发多个礼貌变体，那些变体互相命中是**正确行为**。2026-09-25 那轮实测的 137 条负样本命中里，86 条属于这一类，另 50 条是 `slot_count ↔ slot_count_arabic` 的假跨意图，**真正的跨意图（命中锚点族答案）只有 1 条**。

`answer_fingerprint` 是**助手回答内容**的散列（流式 = 逐片 `choices[].delta.content` 拼接；非流式 = `choices[].message.content`；取 SHA-256 前 16 位十六进制）。**刻意不散列原始响应载荷**：实测 Mock 的 SSE 信封里带一个每次请求都不同的 `id`（`chatcmpl-mock-mock-a-…`），按载荷散列会让"同一份答案"的指纹永远不同——第一版正是这样，88 条命中没有一条能与生成行对上。它只存散列、不存正文，因此不违反脱敏要求；空值表示没有读到回答内容（失败或未收到数据）——**空值必须与"指纹不同"区分开**：前者不可核对，后者才是答案不一致。

⚠️ **指纹判定的分辨率边界**（如实记录，避免过度声称）：Mock 的 `makeAnswer` 只取 user 消息**前 40 个 rune** 区分回答，其余是固定填充。因此"指纹相同"只等价于"前 40 个 rune 相同"，不等于"整段回答逐字节相同"；同一意图下不同改写只要前 40 个 rune 不同，就会登记成**不同**的指纹，`own[intent]` 会因此包含几十个指纹。这不影响"跨意图"的判定方向（不同锚点的前 40 个 rune 必然不同，已由 `anchorSubjectMaxRunes` 保证），但**不能**用它来声称"答案字节级一致"。

轨迹模式下这三项判据由 `loadgen` 自己算好并打印/写进 `*_summary.json` 的 `semantics` 段（`unexpected_l3_hits` / `l3_hit_inconsistent` / `expected_hit_no_cache` / `by_rewrite_kind`），因为只有压测器在请求现场同时拿得到期望与实测；CSV 仍然带着全部原始列，任何一条结论都能由 CSV 逐行复算。

轨迹文件的用法：

```text
loadgen -trace-out <artifacts>/trace.jsonl -rps 2 -duration 5m -warmup 30s ...
loadgen -trace <artifacts>/trace.jsonl -url http://127.0.0.1:8090 -label baseline_r1
```

语义重复口径的正式重跑建议参数（2026-09-26 新口径：50% 真正语义改写 + 50% distinct 新请求，硬负样本按 10% 独立追加）：

```text
loadgen -trace-out trace.jsonl -rps 4 -duration 10m -repeat-ratio 0.5 -dataset-size 10 \
        -max-tokens 32 -system-prompt-repeats 40 -prefix-pool 4 \
        -repeat-mode semantic -negative-share 0.1 -trace-seed 20260919
```

历史口径（`-negative-ratio`，硬负样本从重复面**内部**切分，与 2026-09-25 那轮一致）：

```text
loadgen -trace-out trace.jsonl -rps 4 -duration 10m -repeat-ratio 0.5 -dataset-size 10 \
        -max-tokens 32 -system-prompt-repeats 40 -prefix-pool 4 \
        -repeat-mode semantic -negative-ratio 0.2 -trace-seed 20260919
```

**两种口径的分母差别**（这正是重做负载构成要解决的问题）：历史口径下 `-repeat-ratio 0.5 -negative-ratio 0.2` 意味着真正语义改写只占总请求 `0.5 × 0.8 = 40%`——2026-09-25 那轮实测标称 repeat 50.6%、真正语义改写只有 40.6%，两个数谁做分母都能自圆其说。新口径下 `-repeat-ratio 0.5` 就是"真正语义改写占总请求 50%"，硬负样本按 `-negative-share` 额外追加、单独计量。

**短回放的自查清单**（正式 10 分钟 × 3 轮之前必须过）：① 正例召回稳定（按 `rewrite_kind` 分档看命中率，各档都不能为 0）；② `unexpected_l3_cross_intent = 0`。两条都达标才继续；不达标时**不要**用加大样本量去掩盖——先把不命中/误命中的行按 `intent_id` + `answer_fingerprint` 逐条归因。

#### 混合输出长度档位（2026-09-26 新增，`-length-mix`）

**为什么需要**：分池调度的命题是「长短请求互相干扰」——短输出（`<128`）关心 TTFT 与队列长度，长输出（`≥256`）关心 TPOT、剩余 Token 与 decode 容量，超长输出要独立实例池或严格 Token 配额。上一轮压测的全部请求是**同一个长度**（客户端 `-max-tokens 256`，Mock `tokens_range=256,256`），这类负载里**根本不存在"长请求"与"短请求"这两个对象**：无论分池策略做得好、做得差还是不做，指标都不会有差别。所以必须先有混合长度的负载，才谈得上验证分池。

**客户端只能向下截断——这条决定了整个设计**（对 `services/mock-backend` **只读侦察**得出，本轮未改动它）：

```go
// services/mock-backend/main.go（M13，本模块不修改）
completionTokens := e.randInt(e.tokensMin, e.tokensMax)          // 先随机
if req.MaxTokens != nil && *req.MaxTokens > 0 &&
   *req.MaxTokens < completionTokens {                            // 后截断
    completionTokens = *req.MaxTokens
}
```

即 `实际输出 = min(randInt(tokensMin,tokensMax), max_tokens)`。推论有两条，**都必须写进实验前提**：

| `max_tokens` 与 Mock 区间的关系 | 实际输出长度 | 实测证据 |
| --- | --- | --- |
| `max_tokens ≤ tokensMin` | **恒等于 `max_tokens`**（长度被钉住） | `-tokens-min 512`：96/192/384/512 各 12 条**逐条**等于上限；`-tokens-min 1024 -tokens-max 1024`：96/192/384/1024 同样逐条等于上限 |
| `tokensMin < max_tokens ≤ tokensMax` | `min(随机, max_tokens)`：上限生效但档内仍随机 | `-tokens-min 20 -tokens-max 80`：`max_tokens=32` → 实测落在 `[23,32]`，`max_tokens=64` → `[25,64]` |
| `max_tokens > tokensMax` | **上限完全不生效**，等价于没传 | 同参数下 `max_tokens=96 / 192 / 384 / 1536` → 一律落在 `[20,80]`（20 条/组，与不传 `max_tokens` 同分布） |

截断减少的是**真实 decode 工作量**，不是只改一个标签：流式分片数 ≈ 被截断后的 token 数，且每片之间按 `-tpot-ms` 睡眠。实测（`-tpot-ms 1`）单请求总耗时 96 token → 100ms、192 → 195ms、384 → 387ms、512 → 515ms，与上限线性对应。因此按档统计 TPOT / 总耗时是有物理含义的。

**参数与档位表**：`-length-mix` 给占比，档位上限来自「内联 > `-length-config` 文件 > `DefaultLengthTiers()`」三级解析，**没有任何一处把上限写死在请求构造逻辑里**（铁律 6：默认值只能由模块自己的 `Default*()` 构造器给出）。内置档位表按赛题分档口径：

| 档位 | 内置 `max_tokens` | 赛题口径 |
| --- | --- | --- |
| `short` | 96 | `< 128`（TTFT、队列长度） |
| `medium` | 192 | `128 ~ 255`（TTFT 与 TPOT 平衡） |
| `long` | 384 | `≥ 256`（TPOT、剩余 Token、decode 容量） |
| `xlong` | 1024 | 超长（独立实例池 / 严格 Token 配额） |

**默认值 = 历史行为**：`-length-mix` 默认为空串 → `LengthMix == nil` → `requestLength()` 恒返回 `cfg.MaxTokens`，轨迹里连 `length_tier` 字段都不出现。实测：同一批参数在**改造前的二进制**与改造后（不传 `-length-mix`）生成的轨迹 SHA-256 **逐字节相同**（2680 条，`0d83accf…`）。

**选档是纯函数、不消耗随机数**（`tierForIndex` 用 van der Corput 低差异序列按**请求序号**挑档）。这不是实现细节，而是可对照性的前提：

1. 确定性——同种子两次生成逐字节相同（不依赖任何可变状态，也因此并发安全、无需加锁）；
2. **正交**——打开/关闭 `-length-mix` 时，Prompt、System、顺序、`at_ms` **逐条完全不变**，差异只有 `max_tokens` 与 `length_tier`（实测 2680/2680 条 prompt 逐字节相同，差异字段仅这两个）；
3. 占比准确——2400 条规模下每档偏差 ≤ 2 条（实测计量段 30.04% / 19.96% / 40.04% / 9.96%）。

闭环、开环与固定轨迹三条路径共用同一个 `requestLength()`，不存在"某条路径忘了分档"的缺口。

**实验准入前提（必须在改 Mock 启动参数之后才能跑分池实验）**：各档能被区分，要求 **Mock 的 `-tokens-min` ≥ 最大档上限**。`-mock-status-url` 指向 Mock 时，loadgen 在发压**前**就打印每档的行为（`pinned` / `capped` / `inert`）、实际长度区间与两两重叠情况，并给出建议参数。实测两种真实情形：

| Mock 参数 | 预检结论 |
| --- | --- |
| `tokens_range=256,256`（**当前正在运行的两个实例的真实参数**） | `short`/`medium` 被钉住；`long`/`xlong` 均为 `inert`、区间都是 `[256,256]` → 报出 `long↔xlong` 重叠，并提示改成 `-tokens-min 1024 -tokens-max 1024` |
| `-tokens-min 1024 -tokens-max 1024`（建议值，四档上限 96/192/384/1024） | 四档全部 `pinned`，实际长度恒等于各自上限 → 通过 |

**`-length-mix` 与既有特性的关系**：`-repeat-ratio` / `-repeat-mode` / `-negative-ratio` / `-negative-share` 的语义**一律不变**，档位与「重复/新请求」「改写档位」是正交维度（实测各档的 repeat 占比都在 55.4%~56.9% 之间，与整体口径一致）。档位只改每条请求的 `max_tokens`，不改任何 Prompt。

**本轮交付的固定混合长度轨迹**（生成命令与统计见下；产物在仓库外，不入 Git）：

```text
loadgen -trace-out <artifacts>/trace-mixlen-formal-r1.jsonl \
        -rps 4 -duration 10m -repeat-ratio 0.5 -dataset-size 10 \
        -system-prompt-repeats 40 -prefix-pool 4 \
        -repeat-mode semantic -negative-share 0.1 -trace-seed 20260919 \
        -length-mix short:0.3,medium:0.2,long:0.4,xlong:0.1 \
        -mock-status-url http://127.0.0.1:9001
```

⚠️ 最后一项只用于**发压前预检**（一个 GET）；发压前必须把 Mock 换成 `-tokens-min 1024 -tokens-max 1024`，否则 `long`/`xlong` 两档无法区分。

| 自查项 | 结果 |
| --- | --- |
| 总条数 | 2680（预热 40 + 计量 2640，其中独立安全集 240） |
| 各档条数（全轨迹 / 计量段） | `short` 806 / 793（30.04%）· `medium` 534 / 527（19.96%）· `long` 1074 / 1057（40.04%）· `xlong` 266 / 263（9.96%） |
| 每档发出的 `max_tokens` | 96 / 192 / 384 / 1024，**每档唯一取值**（逐条与档位表一致） |
| 字节重复 | prompt 重复 **0**（唯一 2680/2680）；`(prompt+system+max_tokens)` 重复 **0** |
| 确定性 | 两次独立生成 SHA-256 相同（`55f3d810…`） |
| 与单一长度轨迹对照 | 条数相同、2680/2680 条 prompt 逐字节相同，差异字段仅 `length_tier` 与 `max_tokens` |
| 各档实测输出长度 | 在 `-tokens-min 1024 -tokens-max 1024` 的 Mock 上逐条实测：96 / 192 / 384 / 1024 **恒等于上限**（各 12 条） |

> ⚠️ 「各档实测输出长度」一行是在**独立探测实例**上直接打 Mock 得到的（每组 12 条、不经网关），用于验证"档位 → 实际长度"这条链；它**不是**分池实验的结论，分池实验按后续任务单独安排。

#### CSV 输出契约

**列名与顺序是契约**，报告里的每个数字都由它重算。**前 18 列是 2026-09-24 冻结的历史列，名与序一律不得改动**；新增列只能**追加在最后**（约定与 `semantic-eval` 的逐请求 CSV 完全一致），既有解析脚本因此不受影响。

| 列 | 说明 |
| --- | --- |
| `label` | 运行标签（来自 `-label`） |
| `index` | 本次运行的样本序号 |
| `trace_index` | 轨迹中的序号 |
| `kind` | 请求类型（重复 / 随机新）。**仍是两值**：硬负样本也记 `repeat`（它针对的是同一道锚点题），"该不该命中"由追加列表达 |
| `request_id` | 与网关响应头 `X-Request-Id` 对应 |
| `backend_id` | 实际服务的实例（来自 `X-Backend-Id`） |
| `cache_status` | 来自 `X-Cache-Status`（**大写枚举**） |
| `status_code` | HTTP 状态码 |
| `ttft_ms` | 首个非 `[DONE]` SSE 数据帧延迟（**毫秒**）。可能是仅含 role 的帧；非流式请求用总耗时 |
| `tpot_ms` | 历史兼容的客户端正文帧间隔估算（**毫秒**），不能充当实际生成 TPOT |
| `total_ms` | 总耗时（**毫秒**） |
| `prompt_tokens` / `completion_tokens` | Token 数 |
| `error` | 错误文本 |
| `in_flight` | 样本时刻的在途数 |
| `started_at` | 开始时刻 |
| `warmup` | 是否为预热段样本 |
| `dispatch_lag_ms` | **迟到量**：实际派发时刻相对计划时刻的偏差。轨迹模式下「这个面撑不住该速率」的直接证据 |

**追加列（2026-09-25，8 列，位置固定在上述 18 列之后）**：

| 列 | 说明 |
| --- | --- |
| `cache_layer` | 来自响应头 `X-Cache-Layer`（`L1` / `L2` / `L3`；直连后端或未命中时为空）。**只看 `cache_status` 分不出命中的是哪一层**，而 L3 的验收判定用的就是这个头 |
| `intent_id` | 意图标识（同一次改写的不同说法共享） |
| `expected_l3_hit` | 是否**应当**被缓存命中并返回 `expected_answer_id` |
| `expected_answer_id` | 应当得到的答案标识 |
| `rewrite_kind` | `anchor` / `rewrite_light` / `rewrite_medium` / `rewrite_heavy` / `negative` / `distinct` |
| `mutation` | 改动维度 |
| `changed_slots` | 改动槽位清单（分号分隔） |
| `answer_fingerprint` | **响应字节**的散列（非内容本身，脱敏），用于核对"命中的是不是同一份答案" |

**追加列（2026-09-26，2 列，位置固定在上述 26 列之后，当时共 28 列）**：

| 列 | 说明 |
| --- | --- |
| `length_tier` | 这条请求的输出长度档位（`short` / `medium` / `long` / `xlong` 或 `-length-config` 里的自定义名）。**未启用 `-length-mix` 时为空串**——那时全部请求是同一个长度，没有档位可言。按档统计（各档 TTFT/TPOT、各档输出长度分布）的分母就是它 |
| `max_tokens` | 这条请求**实际发出**的 `max_tokens`（档位上限；未启用档位时为配置值）。它与 `completion_tokens`（后端实际输出）配对，才能判断"上限有没有真正生效"——`completion_tokens` 恒等于 `max_tokens` 说明该档长度被钉住，明显小于则说明上限不生效或后端区间决定长度 |

**为什么这两列必须同行**：只记 `completion_tokens` 分不出"这条请求被允许输出多长"；只记 `max_tokens` 分不出"后端实际输出了多长"。而"长短请求分池"的每一句结论都要建立在这两个量的关系上（上限生效 = 分池的前提成立）。

**追加列（2026-09-29，1 列，追加在全部既有列之后；当时共 29 列）**：

| 列 | 说明 |
| --- | --- |
| `first_visible_content_ttft_ms` | 首个含非空 assistant `delta.content` / `message.content` 的帧相对请求开始时刻（毫秒）。role、响应头及空内容帧不算；非流式响应以正文完整可见时刻记录。与 `ttft_ms` 首数据帧口径分别统计。 |

**追加列（2026-09-29，4 列，追加在当时既有列之后；当时共 33 列，M14 当前共 70 列）**：

| 列 | 说明 |
| --- | --- |
| `cache_outcome` | 精确分类：`MISS`、`STORED_HIT`、`MERGE_WAITER`、`BYPASS`、`DISABLED`。与兼容字段 `cache_status`（`HIT` / `MERGED` 等）并列保留，禁止把 merge waiter 计作已存储命中 |
| `cache_join_enter_unix_ns` | SingleFlight waiter 加入时刻，Unix 纳秒；仅 merge waiter 有值 |
| `cache_join_wake_unix_ns` | waiter 被 leader 完成唤醒时刻，Unix 纳秒；仅 merge waiter 有值 |
| `cache_leader_complete_unix_ns` | leader 完成并发布结果时刻，Unix 纳秒；merge waiter 与 leader 访问日志可用 |
| `mock_decode_tpot_ms` | 实际 Mock TPOT：完整 `mock_decode_v1` 的 `decode_wall_ms / output_work_units`，单位 `ms/mock_output_work_unit`；不成立或缺诊断时不进入分布 |
| `mock_decode_diagnostic_present` | 是否有和 usage 输出工作量相符的完整 Mock decode 诊断 |
| `first_visible_ttft_upper_bound` | 同计时刻可见事件的旧保守上界标记；新增原始事件字段保留实际零值 |
| `tool_schema`、`run_id`、`target_url` | `loadgen_m14_v2`、运行关联身份、逐请求静态目标 |
| `scheduled_at`、`client_attempts` | 计划墙钟审计时间、客户端 Do 调用次数 |
| `backend_attempts_known`、`backend_attempts` | 固定 false 与空值；不是一次后端调用 |
| `request_state` | completed / failed / request_timeout / run_cancelled / not_dispatched_cancelled |
| `first_frame_observed`、`first_content_observed` | 是否实际观察到首协议数据帧/首非空正文，与值是否为 0 独立 |
| `usage_observed`、`output_units_valid`、`response_complete` | usage 事件、输出单位资格、响应读取/终止完整性 |
| `first_frame_elapsed_ns`、`first_content_elapsed_ns` | 单调时钟原始事件耗时；未观察为空，观察到零写 0 |
| `connection_wait_observed`、`connection_wait_ns` | 客户端 GetConn/GotConn 区间是否可测及纳秒累计值 |
| `connection_established_observed`、`connection_established_unix_ns` | **客户端 `Dial` 成功返回后的时间戳**是否可测及其墙钟 Unix 纳秒值。取值点是 `net.Dialer.DialContext` 成功返回**之后**，因此**不能**当作服务端连接进入 accept 队列的精确时刻——服务端可能在客户端记录该时间戳之前就已经 Accept 完这条连接。与服务端 `gateway_accept_return_unix_ns` 相减得到的是「客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的**跨进程墙钟差**」，只作**辅助代理量**：不是内核 accept 队列驻留时间的直接测量，不是严格非负的时长，也不具备同进程单调时间间隔的保证。连接被复用时取的是**该连接自己**的建连时刻，不是本次请求的时刻。缺测时留空且观察标记为 false，不写 0 |
| `client_tpot_state`、`generation_state` | valid / missing / not_applicable，不代替正确性和完成门禁 |
| `client_tpot_valid_ms`、`mock_decode_valid_ms_per_work_unit` | 有效值保留精度；missing/不适用留空，单位分别为 usage 单位与 Mock work unit |
| `last_content_elapsed_ns`、`total_elapsed_ns`、`dispatch_lag_ns` | 最末正文、客户端总耗时、计划到实际执行差值的原始纳秒；不适用/未派发为空 |

首次成功写出缓存响应 body 的时刻以 `cache_first_write_unix_ns` 写入网关访问日志；该时刻不重复写入 CSV，以避免把响应内发生的测量事件误认为客户端可见响应头。

`-length-order balanced` 在 trace 中把每个长度档尽量均匀分配到 round-robin 的两类位置，并在满足档位数量约束下减小两边 `max_tokens` 工作量差；`shuffled` 则仅固定 seed 随机打乱。trace validator 会核对档位×RR 位置的计数与计划 token 工作量。CSV 新增列只追加在历史列之后，旧实验原始 CSV 不会被重写。

汇总 JSON 中的 `tpot_ms` 仅使用有效 Mock decode 诊断，按 `decode_wall_ms / output_work_units` 计算；HIT 与 MERGE_WAITER 不参与。空分母为 `n=0`、值 `null`。`cache_delivery` 将 STORED_HIT 与 MERGE_WAITER 分开报告首可见内容交付时延，并单独报告可关联时的 SingleFlight 等待时长。`request_audit` 保留失败、在途、首可见内容缺失和诊断覆盖计数，`cache_outcome_counts` 统计所有非预热请求。轮次必须分别报告；有效性检查通过不等于性能达标。跨客户端、网关和 Mock 记录只按 request ID 关联。

**当前按列名解析这份 CSV 的脚本**（都在 `tests/`，全部按列名取值、不按列位置，因此追加列不影响它们）：`preliminary-benchmark.ps1`（`warmup` / `in_flight` / `error` / `cache_status` / `trace_index`）、`p5-strict-pairs.ps1`（`cache_status` / `trace_index` / `ttft_ms` / `tpot_ms`）、`p5-strict-campaign.ps1`（同上加 `kind` / `dispatch_lag_ms`）。出图脚本 `tools/documents/make_result_figures.py` 用 `REQUIRED_COLUMNS` 校验必需列、把其余当可选列，因此同样兼容。追加列不改变既有列名与顺序。

`dispatch_lag_ms` 是本工具最有价值的一列：它把「跟不上」变成可度量的量，而不是靠事后猜。

#### 决赛缓存与延迟报告口径

`HIT` 与 `MERGED` 是两种不同收益，**不得相加后再称为“缓存命中率”**。最终报告和消融 JSON 必须以同一个可缓存请求分母 `HIT + MERGED + MISS` 同时列出：

| 指标 | 公式 | 解释 |
| --- | --- | --- |
| 精确响应缓存命中率 | `HIT / (HIT + MERGED + MISS)` | 已有完整响应条目并直接回放 |
| SingleFlight 合并比例 | `MERGED / (HIT + MERGED + MISS)` | 同键并发请求等待领导者结果，不是一次缓存读取 |
| 免后端推理比例 | `(HIT + MERGED) / (HIT + MERGED + MISS)` | 对后端工作量的合并收益，可用于容量解释 |

TTFT 与 TPOT 必须独立报告。前缀亲和的实证至少使用 `-prefix-pool 2` 或更大值；单前缀下每个实例都可能预热相同前缀，无法归因亲和效果。任何“亲和提升 TTFT”的结论，都须在同一轨迹上同时报告 TPOT，避免遗漏热点收敛造成的 decode 退化。

### `baseline` — 轮询基线网关

一个**极简的加权轮询网关**，用于「网关优化 vs 直连后端」之外的另一个对照面（P0 基线）。

| 参数 | 默认值 | 语义 |
| --- | --- | --- |
| `-addr` | `127.0.0.1:8090` | 监听地址 |
| `-backends` | `http://127.0.0.1:9001,http://127.0.0.1:9002` | 后端实例地址，逗号分隔 |

**它是「笨」的**，只有轮询，没有健康探测、没有负载感知、没有缓存。这是它作为对照组的全部价值——**任何让它变聪明的改动都会摧毁它的用途**。

### `semantic-eval` — ECHO-32 独立验收器

`tools/semantic-eval` 仅经 HTTP 调用已启动网关，不 import `internal/*`。它按 `data/semantic-cache/echo32-acceptance.jsonl` 的 `seed`/`query` 顺序回放数据：seed 建 profile，query 标签定义该请求是否**允许** L3 命中；数字、版本、否定和缓存层差异样本是 hard negative。

```text
go run ./tools/semantic-eval -url <启用-L3-网关>/v1/chat/completions -baseline-url <关闭-L3-网关>/v1/chat/completions -key <key> -model <model> -dataset <绝对数据集路径> -split test -out-dir <绝对产物目录>
go run ./tools/semantic-eval -dataset <绝对数据集路径> -validate-only
```

**判定口径**：命中当且仅当响应头 `X-Cache-Layer` 等于 `L3`；期望命中当且仅当该行 `expected_l3_hit` 为 `true`。四象限里 **FP（期望不命中却命中了 L3）最严重**——它意味着网关把另一个问题的答案返回给了用户；FN 只是少省一次算力。

#### 参数

| 参数 | 默认值 | 语义 |
| --- | --- | --- |
| `-url` | 空 | 启用 L3 的网关 `/v1/chat/completions` 地址（`-validate-only` 时不需要） |
| `-baseline-url` | 空 | 关闭 L3 的冷态对照地址。**不传则净收益不可用，正式验收不得通过** |
| `-key` | `sk-dev-local-only` | API Key |
| `-model` | 空（必填） | OpenAI 对外模型名 |
| `-dataset` | 空（必填） | 数据集**绝对**路径 |
| `-out-dir` | 空（必填） | 产物目录，必须是绝对路径，且应在仓库外 |
| `-split` | `all` | `all` / `calibration` / `test`。**校准集与测试集必须分两轮跑**：各自清空向量库后再回放，否则一个划分的 profile 会污染另一个 |
| `-validate-only` | false | 只解析数据集并打印统计，**不发起任何 HTTP 请求**，也不需要 `-url`/`-model`/`-out-dir`。用于确认数据集能被本工具读取 |
| `-profile-wait` | `100ms` | 每个 seed 之后等待异步 profile 落库的时间 |
| `-min-precision` | `0.99` | 最低语义命中精度 `TP/(TP+FP)` |
| `-min-recall` | `0.75` | 最低改写召回率 `TP/(TP+FN)`。**没有它，一个「全部不命中」的实现会因为误命中率为 0 而看起来没问题** |
| `-max-false-hit-rate` | `0` | 最大错误 L3 命中率（分母是全部 query） |
| `-max-query-p95-ms` | `80` | 语义查询 P95 开销上限（**毫秒**） |
| `-min-net-benefit-ms` | `1` | 相对冷态 baseline 的总净收益下限（**毫秒**） |

#### 输出契约

`echo32-acceptance-report.json` 的字段：

| 字段 | 语义 |
| --- | --- |
| `dataset_rows` / `seeds` / `queries` | 实际回放的行数（受 `-split` 影响） |
| `expected_hit_queries` | 期望命中的 query 数，即召回率的分母 |
| `true_positive_hits` / `false_positive_hits` / `false_negative_hits` / `true_negative_hits` | 混淆矩阵四格 |
| `recall` | `TP / expected_hit_queries` |
| `precision` | `TP / (TP + FP)`；**无命中时为 0**，并由 `failure_reasons` 说明 |
| `fpr` | `FP / (FP + TN)`；`false_hit_rate` 则是 `FP / 全部 query`，两者分母不同，不得混用 |
| `by_category` / `by_variant` | 按 12 个检验维度与样本类型分组的同一套混淆矩阵。数据集没有这些标注时该字段省略 |
| `passed` / `failure_reasons` | 门槛判定与逐条失败原因 |

`echo32-acceptance-requests.csv` 的列：前 9 列 `side,id,phase,expected_l3_hit,status,layer,semantic_query_ms,total_ms,error` 是 **2026-09-23 冻结的列名与顺序**；新标注列 `variant,category,split,intent_id,expected_answer_id` **一律追加在后面**，避免打断已在解析它的脚本。

**向后兼容**：`intent_id` / `category` / `split` / `variant` 等标注字段全部可缺省。只有四个旧字段的 legacy 数据集（`data/semantic-cache/echo32-acceptance-legacy.jsonl`）仍必须可读，此时 `-split` 只允许 `all`，按其他 split 过滤会明确报错而不是静默返回空集。

### `semantic-dataset` — 验收数据集的生成、校验与余弦分析

三个脚本都不 import `internal/*`，只用 Python 标准库，**不联网**（除余弦分析要调 Embedding 服务外）。

| 脚本 | 作用 |
| --- | --- |
| `build_dataset.py` | **数据集的唯一来源**：把 `dataset_source_a/b/c/plain.py` 的结构化内容渲染成 `data/semantic-cache/echo32-acceptance.jsonl`。生成前跑一套源自检（intent 唯一、槽位与锚点一致、hard negative 确实改了槽位、文本全局唯一、每个类别在两个划分里都有各类样本），任一不满足即报错退出 |
| `validate_dataset.py` | 对**已生成的文件**做独立体检并打印统计（行数、正负样本数、12 类分布、校准/测试划分、hard negative 的变换轴分布），外加一项**两级判据的槽位签名碰撞自检**与**槽位口径黄金锚点比对**（见下）。它不 import 内容源，因此手工改过的 JSONL 也能被它发现 |
| `cosine_report.py` | 直接调 Embedding 服务算「每个 query 与每个 seed」的余弦，输出正负样本区间与重叠，回答**这份 hard negative 到底有没有检验能力** |

```text
python tools/semantic-dataset/build_dataset.py                  # 生成（覆盖数据集）
python tools/semantic-dataset/build_dataset.py --check          # 只比对数据集与内容源是否漂移
python tools/semantic-dataset/validate_dataset.py               # 结构体检 + 统计 + 碰撞自检 + golden 比对
python tools/semantic-dataset/validate_dataset.py --write-golden  # 仅在同步 M8 槽位口径时使用
python tools/semantic-dataset/cosine_report.py --split calibration --json <绝对路径>
```

**`validate_dataset.py` 的退出码与产物契约**：

| 退出码 | 语义 |
| --- | --- |
| 0 | 通过：字段完整、正负样本标注一致、**无「同主题却声明不同答案」的跨 pair 碰撞**、类别与 split 覆盖完整。**允许同时打印 warning**（签名碰撞但主题不同 / 答案同义、golden 文件缺失），warning 不影响退出码 |
| 1 | 发现结构问题或真缺陷（含判据自检失败、槽位口径 golden 漂移） |
| 2 | 参数或文件读取有问题（数据集不存在、路径非绝对） |

产物：默认**只读**，不写任何文件。`--json <路径>` 写统计摘要（含 `problems` 与新增的
`warnings` 两个数组）；`--write-golden` 覆写 `slot_signature_golden.json`，**仅在同步
M8 槽位口径时**使用，正常校验路径不会触发它。

#### 槽位签名碰撞自检（`validate_dataset.py`，两级判据）

**第 1 级 · 候选**：**归一化槽位签名完全相同、跨 pair、且 `expected_answer_id` 不同**
的行对。签名是引擎硬门的输入——签名相同的两句硬门必然放行，所以这一级是「引擎分不开」
的客观事实，必须逐对检查。口径上把**同一个 pair 内的 seed 与它的改写/负样本**排除在外
（它们本来就该共享部分槽位）。

**第 2 级 · 定性**：对每个候选对判两件事，只在「同一主题被声明了两个语义不同的答案」时
才计入结构问题（退出码 1）：

| 问句主题相似度 `qsim` | 锚点（答案）相似度 `asim` | 判定 | 含义 |
| --- | --- | --- | --- |
| < θ | 任意 | warning | 两句谈的不是同一件事，签名相同纯属取值粒度 |
| ≥ θ | ≥ θ | warning | 同一件事的两种写法，两边答案也同义（重复覆盖） |
| ≥ θ | < θ | **error** | 同一件事被声明了两个语义不同的答案 —— 真矛盾 |

- **主题指纹**：剔除**取值类**槽位原子（日期 / 时钟 / 金额 / 百分比 / 时长 / 版本 /
  数字）与疑问框架、语法虚词后，中文取字符二元组、拉丁取整词。**刻意保留** layer 标记
  （L1/L2/L3）、路径与拉丁词元（TTL / Qdrant / POST）——它们是主题实体；也刻意**不删**
  「只 / 仅 / 才 / 都 / 全部」等量词，它们是主张的一部分。
- **「答案」的定义**：echo32 验收集的行不带答案文本，答案是**锚点 seed 问句的回显**
  （`expected_answer_id` 只是指向锚点的标识），所以 `asim` 由两个 pair 的锚点问句算出。
- **θ = 0.45**，由实测分布标定：当前语料 3496 个候选对的主题指纹 Jaccard 分布为
  `[0,0.1) 3430 / [0.1,0.2) 59 / [0.2,0.3) 4 / [0.3,0.4) 1 / [0.4,0.5) 0 / [0.5,0.7) 2`，
  top2 = 0.625 与 top3 = 0.333 之间有一条宽 0.292 的断层，θ 落在断层中央，两侧余量
  均 ≥ 0.11。

**当前语料的结果（2026-09-24）**：跨 pair 碰撞 **28 组 / 3496 个候选对**，其中
「主题不同」3494 对、「主题相同但答案同义」2 对（`cl-l1-ttl` 与 `unit-l1-ttl` 的重复
覆盖）、**error 0 对**。因此正常数据集校验**退出码 0**。

**它为什么是必须的**：数据集若同时声明「签名相同的两句答案不同」，就是在要求一件做不到
的事。实测缺陷：`unit` 类别锚点 `unit-l1-ttl` 的 hard negative「L1 的 TTL 是 30 分钟」
被 `canonicalDuration` 折算成 1800 秒，与 `cache-layer` 类别锚点 `cl-l2-ttl` 的
hard negative「L1 缓存 TTL 是 1800 秒」签名逐字相同；门禁按顺序回放时先跑的那条 MISS
后被写进索引，后跑的那条命中它，产生 1 个假阳性，并同时打掉 FPR / Precision /
hard-negative / 内容层错答四项门槛。**那是标注缺陷，不是判定缺陷。**

**判据有区分力的证据（可复现）**：

1. **真实历史缺陷回归**：把当前语料的 `tst-unit-l1-ttl-n-unit-magnitude` 问句还原成语料
   修正前的**真实文本**「L1 的 TTL 是 30 分钟，对吗？」，判据报出 **1 项 error、退出码 1**，
   精确命中 `tst-unit-l1-ttl-n-unit-magnitude ⟷ tst-cl-l2-ttl-n-l1`（qsim=0.667 /
   asim=0.250）。该用例已固化在 `validate_dataset.py` 的 `_TOPIC_RULE_SELF_TEST` 中，
   **每次校验都执行**，任一条不符预期即以 error 计入退出码。
2. **三支分支自检**：`error`（同主题不同答案）、`warning`（主题不同）、`warning`
   （答案同义）各一条，把 `classify_collision` 的三个分支全部锁住——判据退化成恒
   warning 会立刻失败。
3. **独立于本判据的实测**：三轮 L3 安全门禁（`gate-test-after-corpusfix-r3-run{1,2}.json`）
   在这份语料上给出 FPR=0%、hard-negative 0/96、内容层错答 0，说明这 28 组在实际回放中
   确实没有变成误命中。

**为什么这不是「把 error 降级成 warning」**：error 判据没有被删除，而是被**加严**了
（旧判据只有一个条件「签名相同」；新判据要求「主题同一 ∧ 答案不同」两个条件同时成立）；
θ 不是从旧阈值上调来的——旧判据根本没有「主题」「答案」这两个维度；28 组被判 warning
另有门禁实测证据支持。上一轮「签名相同即 error」的判据在这份语料上报 28 项、退出码 1，
正是因为它**必要不充分**：`negation=false` 一个签名下就挤了 83 行 / 47 个锚点 /
11 个类别，彼此毫无关系。

**适用边界**：本判据比较的是**文本层面的主题指纹**，不是向量语义。它刻意偏向保守——
真改写（同一 pair 的 seed ↔ paraphrase）会换用完全不同的措辞（「L1 缓存 TTL」↔
「进程内那一层的存活时间」），主题指纹 Jaccard 可以低到 0，所以**不能用它判「两句是不是
真改写」**；它只用来判「跨 pair 的两个候选是不是在谈同一件事」，而此时同 pair 的改写
早已被排除。需要更强的语义判定时，最终依据仍是门禁实测的误命中数。

#### 槽位口径移植与漂移约束

`validate_dataset.py` 内置了一份 M8 `extractSlots` 的**只读移植**（本体在
`internal/cache/semantic.go`）。之所以是复制而不是 import，是因为工具不得依赖
`internal/*`（见本文档禁止事项 1）；代价是 **M8 改槽位口径时该移植必须同步**。

- 移植的两处刻意行为写在代码注释里：正则一律用 `re.ASCII`（Go 的 `\b` / `\d` / `\w`
  都是 ASCII 语义）；`negationAssertion` 里 Go 用字节下标查跳过表因而该表恒不命中，
  移植如实复刻而不是「修好」它。
- **口径黄金锚点**：`tools/semantic-dataset/slot_signature_golden.json` 固定了 10 条问句的
  期望签名与期望主题指纹，含「`30 分钟` 与 `1800 秒` 必须折叠成同一签名」这条关键行为。
  `validate_dataset.py` 每次校验都比对它，不一致即报 error（文件缺失只报 warning）。
  重新生成**只在同步 M8 口径时**执行：
  `python -X utf8 tools/semantic-dataset/validate_dataset.py --write-golden`
- **本工具的边界（已知缺口）**：golden 只能发现「移植被无意改动」，**发现不了「M8 改了
  而移植没跟」**。后者需要一份**跨模块比对测试**——用同一批输入分别跑 Go 的 `extractSlots`
  与这份 Python 移植，逐条比对签名。它必须 `import internal/*`，属 **M16（`tests/`）** 的
  职责；M14 不得把 `tests/` 或 `internal/` 的测试放进 `tools/`（铁律 1 / 4）。**截至
  2026-09-24 该比对测试尚不存在**，在它补齐之前，M8 每次改动 `extractSlots` 都必须人工
  同步本移植与 golden，这是本约束的已知缺口。
- 移植的历史保真度基准：`internal/cache/semantic_corpus_audit_test.go` 的 Go 审计在修正前
  语料上与移植对 `slot_identical_cross_intent` 的分组数和**逐组成员**完全一致
  （29 组、0 偏差）。

**余弦分析的口径**（结论只有在这个口径下才成立）：

1. 向量来自配置里那台 Embedding 服务（`config/config.dev.yaml` 的 `l3.embedding`），维度 512，取每行**最后一条消息的 content**。全部样本共用逐字节相同的 system prompt，因此拼接它只会给每个向量加同一段前缀，不改变正负区间之间的相对关系。
2. 一个 query 取的是「与**本 split 内**全部 seed 的最大余弦」——校准集与测试集是两轮独立运行，库里不会有对方的 seed。
3. 服务不可用时**直接报错退出**，绝不用估算值顶替真实向量。
4. 它**只描述数据集，不评价网关**：余弦是 Embedding 模型的几何性质，与 M8 的判定逻辑无关。区间重叠说明的是「靠单一余弦阈值不可能分开这两类」，而不是「网关一定误命中」。

**数据集的字段、划分规则与写作约束**见 `data/semantic-cache/README.md`；内容源里写死的三条约束（正样本必须是真的改写、hard negative 只差一个关键 token、**变异必须改取值而不是改写法**）是这份数据集检验能力的来源，改内容时不得放松。第三条是 2026-09-24 由实测缺陷补写的，它的检查手段就是上文的槽位签名碰撞自检。修订记录与修正前的语料备份（`data/semantic-cache/echo32-acceptance-before-unitfix-20260924.jsonl`）见该 README。

### `structurecheck` — 结构校验器

**它是整套「模块边界 + 接口文档」体系的守门人**，与压测工具性质不同：它不产出数据，只判断结构是否完整。

```text
go run ./tools/structurecheck
go run ./tools/structurecheck -root <绝对路径>
```

| 参数 | 语义 |
| --- | --- |
| `-root` | 仓库绝对根目录。留空时取环境变量 `MAAS_GATEWAY_PROJECT_ROOT`。**两者都没有时直接报错退出（exit 2）**——刻意不提供「从当前工作目录往上找」的兜底 |

**它守的四件事**：

| # | 守什么 | 缺失的后果 |
| --- | --- | --- |
| 1 | 总纲 `docs/INTERFACES.md` 含 8 个必需章节 | 后来的 agent 找不到规则入口 |
| 2 | 每份模块接口文档含 4 个固定章节（职责与边界 / 对外接口 / 禁止事项 / 变更记录） | 按名检索的交叉引用全部失效 |
| 3 | 每个模块的代表性源码文件保留「模块边界声明」头，且写明接口文档路径 | 直接打开源码的人不知道该去哪查契约 |
| 4 | agent 薄壳（`CLAUDE.md`、`.github/copilot-instructions.md`、`.cursor/rules/module-boundaries.mdc`、`.clinerules`、`.windsurfrules`）存在且都指向 `AGENTS.md` | 各家 agent 各自分叉出一套规则 |

另外校验 Markdown 链接指向的文件与锚点可达（从 `docs/interfaces/x.md` 引用仓库根文件要 `../../` 而不是 `../`，这是高频写错点）。

**退出码**：0 = 通过；1 = 发现结构问题；2 = 根目录参数有问题。

**刻意宽松的两处**（误报会让人开始忽略这个工具，比没有工具更糟）：

| 宽松点 | 为什么 |
| --- | --- |
| 章节名允许带序号 | 总纲用 `## 1. 为什么这样做`，检索用 `为什么这样做`，归一化时抹平序号 |
| 扫描链接与标题前先剔除围栏代码块与行内代码 | Go 泛型写法 `func Some[T any](v T) Optional[T]` 会被链接正则读成 `[T any](v T)`，不剔除会报出指向 `docs/interfaces/v T` 的假链接 |

这两条宽松边界由 `tools/structurecheck/main_test.go` 的单元测试守着。**改宽松规则必须同时改测试。**

**登记表**：模块与边界声明文件的对应关系写在 `main.go` 的 `modules` 表里。**新增模块时必须在此登记**，否则校验不会覆盖它。

**调用方**：`tests/structure-gate.ps1`（先编译再以绝对 `-root` 执行，故不依赖当前工作目录）与 CI 的第 5 步。

### `tools/documents/` — 材料生成

| 工具 | 输入 | 输出 | 依赖 |
| --- | --- | --- | --- |
| `build_project_plan.py` | 脚本内嵌的结构化数据 | `docs/deliverables/competition-plan-v1.3.docx` | `python-docx` |
| `verify_project_plan_sync.py` | 方案同步清单、缓存接口文档、生成源与 DOCX | 退出码 0 / 1 的同步校验结果 | Python 标准库 |
| `make_report_figures.py` | `MAAS_GATEWAY_CONFIG_PATH`（默认 `config/config.dev.yaml`）的 `routing.weights.*` 与 `breaker.*`；图的结构内容来自 `docs/INTERFACES.md` 与 `docs/interfaces/*.md` | `assets/figures/fig-01…fig-05` 的 `.png` + `.svg` | `matplotlib`、`numpy` |
| `make_result_figures.py` | `<绝对路径>/load_<label>.csv`（默认取 `MAAS_GATEWAY_ARTIFACTS_ROOT`，否则项目根下的 `artifacts/`） | `assets/figures/fig-06…fig-11` 的 `.png` + `.svg` | `matplotlib`、`numpy` |
| `make_contact_sheets.py` | `<绝对路径>/page-*.png`（默认取 `MAAS_GATEWAY_ARTIFACTS_ROOT`，可用第 1 个位置参数覆盖） | 校样拼版图 | `Pillow` |
| `templates/preliminary-report-template.html` | — | 供 `tests/preliminary-benchmark.ps1` 生成初赛报告 | — |

**路径规则**：这些脚本都从 `MAAS_GATEWAY_PROJECT_ROOT` 解析绝对根目录（未设置时从 `__file__` 推导），**并校验结果为绝对路径**，否则抛错。这是铁律 7 在 Python 侧的落实。

**依赖固定**：`requirements.txt` 钉死了 `Pillow==10.4.0`、`python-docx==1.1.2`、`matplotlib==3.11.0`、`numpy==2.4.4`，注释要求装在隔离的 Python 3.11 环境里。

#### 出图工具（`make_report_figures.py` / `make_result_figures.py`）

两个脚本都从 `tjs` 仓库的 `tools/documents/` 移植而来，保留其美术层（`configure_font` / `style_axes` / `audit_figure` / `finish`），图内容与数据源已按本仓库重写。

| 脚本 | 参数 | 语义 |
| --- | --- | --- |
| `make_report_figures.py` | 无 | 画 5 张结构示意图。调度权重与熔断阈值**必须**能从配置文件读到，缺键即报错退出（不会回落到内置默认值） |
| `make_result_figures.py` | `--conditions TEXT` | 追加到每张图页脚的「本次实际运行参数」说明（如速率、并发、时长、Mock 参数）。**这是可选文本，不是数据源**：图上的每个数值都来自 CSV，不由该参数提供 |

| 环境变量 | 作用 | 默认值 |
| --- | --- | --- |
| `MAAS_GATEWAY_FIGURES_ROOT` | 出图输出目录（绝对路径） | `<项目根>/assets/figures` |
| `MAAS_GATEWAY_CONFIG_PATH` | 结构图读取权重与阈值的 YAML（绝对路径） | `<项目根>/config/config.dev.yaml` |
| `MAAS_GATEWAY_CJK_FONT` | 中文字体文件（绝对路径） | 系统字体目录下的 `msyh.ttc` → `simhei.ttf` |

**数据来源与口径**（`make_result_figures.py`）：

1. 输入是压测器写出的**逐请求原始 CSV**（`load_<label>.csv`，列名见上文「CSV 输出契约」）。脚本按 `label` 列分组，每个 label 一个对照面，按 label 字典序排列。
2. **不使用任何预聚合文件。** 每个数字（分位数、均值、吞吐、样本量、缓存口径、实例分布）都由逐请求行重算，因此报告里的百分比始终可以复算。
3. 统计口径：排除 `warmup=true` 的样本；`status_code != 200` 或 `error` 非空的样本计入 n 与失败数、但不进入延迟统计；吞吐 QPS = 成功请求数 ÷ 统计跨度（最早 `started_at` 到最晚 `started_at + total_ms`），生成 Token 吞吐同分母。这些口径写在图页脚上。
4. 缓存去向严格按决赛口径分列：`HIT` / `MERGED` / `MISS` / `BYPASS`，另加实测出现的 `DISABLED`（缓存未启用）与空值（直连后端，无 `X-Cache-Status` 头）。**HIT 与 MERGED 不得相加后再称为「缓存命中率」。**
5. 每张图标明测试条件、样本量与单位；样本量由 CSV 重算。

**缺数据时的行为**：需要的列或数据源不存在时，**跳过该图并打印原因**，绝不补造数值。当前 `fig-16-scenario-matrix` 恒被跳过——它需要故障注入场景与按并发数的扫描文件，而 `tools/loadgen` 只写逐请求行，没有可区分「注入失败」与「真实失败」的列。

**布局审计**：两个脚本保存前都做字形覆盖、画布越界、文本重叠、连线穿框四项检查；任一不通过则退出码为 1（结构图额外做「文本溢出方框」检查）。**不得为了让门禁变绿而放宽这些检查**——它们是「没人看得见的图等于没有图」这条判断的实现。

⚠️ **`build_project_plan.py` 的内容是脚本内的结构化数据**——它不是「从文档生成的」，而是「生成文档的唯一来源」。改交付材料要改这个脚本，不要手工改 `.docx`（下次生成会覆盖）。

**方案同步门禁**：`build_project_plan.py` 在生成 DOCX 的同时写入 `docs/deliverables/competition-plan-v1.3.sync.json`，记录生成器与缓存相关契约文档的 SHA-256、以及 DOCX 可见正文摘要。`verify_project_plan_sync.py` 必须在提交前和 CI 中运行：来源改了但没重建、DOCX 被手工改动、L1/L2 条件准入或 ECHO-32“决赛主线、当前未实现”的必要表述缺失，都会失败。后续改变该策略时，必须同一次更新实现、相关接口文档、生成源、该校验器的语义断言、DOCX 和清单；不得删断言绕过校验。

### 环境变量

| 变量 | 用途 |
| --- | --- |
| `MAAS_GATEWAY_PROJECT_ROOT` | 仓库根目录（可选覆盖；未设置时文档工具从 `__file__` 推导，设置时必须为绝对路径） |
| `MAAS_GATEWAY_ARTIFACTS_ROOT` | 压测产物与中间图的绝对根目录（仓库外优先） |
| `MAAS_GATEWAY_FIGURES_ROOT` | 出图输出目录（绝对路径；默认 `<项目根>/assets/figures`） |
| `MAAS_GATEWAY_CONFIG_PATH` | 结构示意图读取权重与阈值的 YAML（绝对路径；默认 `<项目根>/config/config.dev.yaml`） |
| `MAAS_GATEWAY_CJK_FONT` | 出图中文字体文件（绝对路径；默认系统字体目录下的 `msyh.ttc` / `simhei.ttf`） |

### Mock 缓存与流式回放诊断（2026-10-02）

`experiments/MOCK-CACHE-STREAM-DIAGNOSTIC-20261002-v1/` 是独立的本地 Mock 诊断工具与证据目录。`run-path.py --prepare-only` 生成每个路径/重复项的隔离配置；冻结完成后以 `run-path.py --path <A-F> --repeat <n>` 执行单路径 HTTP 负载。工具仅调用本地 Gateway 与 Mock，不 import `internal/*`，每次使用独立端口、进程内 memory L2 和独立数据目录，不接触生产缓存。`freeze.py` 记录源码、二进制、配置与输入 SHA-256；`analyze-smoke.py` 校验响应层级与 request ID；`index-raw.py` 建立原始文件哈希索引。v1 的后续真实本地 L3 依赖启动尝试及其边界记录于 `experiments/MOCK-CACHE-STREAM-DIAGNOSTIC-20261002-v2-local-l3/`；只有 Qdrant 专属 collection 成功建立后才允许启动 D/E。

六条路径和判据见该目录 `frozen-plan.json`。HTTP 必须由 `X-Cache-Layer` 区分 L1/L2/L3；普通 `HIT` 不足以判定层级。Mock 生成 TPOT 只能从完成的 `mock_request_stages.decode_wall_ms / output_work_units` 计算；缓存回放速率不得计作生成 TPOT。L3 启用时必须使用真实本地 embedding、reranker 与向量服务，或清楚标记成 Mock 依赖；依赖就绪失败的 D/E 不得产生性能结论。该工具没有路由、缓存策略或 Mock 参数调优能力。

### 可选真实 token 观测（2026-11-02）

`loadgen -token-observation-profile visible-logprobs-bytes-v1` 仅为已登记能力的真实模型显式启用，缺省 `off`。开启后在原请求增加 `logprobs:true`，不自动重发不支持的业务请求；manifest 记录 profile、`logprobs_request_enabled` 和接收时序估算口径。关闭时不改变请求字段、冻结时钟、旧 CSV/summary 候选字段或调度语义。

现有 `usage_observed/output_units_valid/client_tpot_state` 只证明既有 usage 的整数形状，不能单独升级为可靠 tokenizer 来源。新 live 逐请求增加 `token_observation`：以有效 `usage.completion_tokens` 为 N，以 `choices[0].logprobs.content[]` 的真实 token 条目及 bytes 范围证明，核对条目数=N、token bytes 与可见 content 的长度及 SHA256 完全一致；证明不留正文/token 字符串。reasoning/tool/function/audio/refusal/prediction/multichoice、缺字段或计数/byte 矛盾、缓存/Mock、未完整结束、N≤1、单内容事件、首末时钟不可用均保留原因并不给 TPOT；不以 SSE 块数或对完成文本重新 tokenize 代替真实生成 token 数。

合格 TPOT 公式 `(last_content-first_content)/(N-1)`、ms/token，时间端点仍是原内容事件接收时刻，`timing_basis=content_event_receive_estimate`，多 token 合并到同一接收事件时必须明确属于分块时序估算，不能声称逐 token 精确时间。新 profile 的 live `tpot_ms` 只输出合格值；旧 CSV/summary TPOT 候选仍属旧口径，不得据此越过新证明。统计按请求级 nearest-rank，样本量一直保留，缺样本无正式验收结论。

loadgen 既有闭环 worker/shard 支持 300，无需提高 gateway/Mock 承载阈值。位置 p 属于 worker p%workers；每 worker 最多一条 HTTP，实际 worker 数不超过有限 trace 数。HTTP 在途仍从实际 start/terminal 区间归账，不能用配置 worker 数补曲线。新增针对性测试只应在隔离 CI 运行，不在正式压测主机执行。

## 禁止事项

1. **不得让工具 import `internal/*`。** 工具必须能独立构建运行（`deploy/Dockerfile` 也按独立二进制构建它们）。需要共享逻辑时复制少量纯函数，不要引入依赖。
2. **不得改 CSV 既有列的名与序。** 报告与校验脚本按列解析。新增信息**只能追加在最后**（与 `semantic-eval` 的逐请求 CSV 同一约定），且必须在同一次改动里更新本文档的「CSV 输出契约」表与「变更记录」，并核对 `tests/` 下解析它的脚本是否按列名取值。当前列数：**60**（36 既有列 + 24 M14 追加审计列）。
3. **不得让 `baseline` 变聪明。** 见上文。
4. **不得在工具里硬编码本机路径。** 产物目录必须来自 `-out-dir` 或环境变量（CI 会扫描 `.py`/`.go` 里的盘符路径）。
5. **不得手工编辑 `docs/deliverables/*.docx`。** 它是生成物，下次运行会覆盖。
6. **不得加入新的 Python 依赖而不更新 `requirements.txt` 并钉死版本。**
7. **不得在对照实验里使用非轨迹模式来比较两个面。** 见上文「为什么必须有轨迹模式」。
8. **不得改 `loadgen` 的 `-rps` 语义。** `0` = 闭环是既有契约，脚本依赖它。
9. **不得给 `structurecheck` 加「从当前工作目录往上找根目录」的兜底。** 仓库禁止依赖当前工作目录（`AGENTS.md`）；有兜底就等于把这个禁令变成建议。
10. **不得为了让它变绿而放宽 `structurecheck` 的必需清单。** 报错时补文档、补声明头、修链接；只有规则本身需要演进时才改 `main.go`，并同步总纲、`docs/interfaces/tests.md` 与 `main_test.go`。
11. **不得让 `structurecheck` 写任何文件。** 它是只读的：CI 会跑它，一个会改仓库的校验工具是危险的。
12. **不得在两个出图脚本里硬编码任何数值。** 权重、阈值必须从配置文件读；图上的每个测量值必须从 CSV 重算。缺数据时跳过并打印原因，**不许估算、补齐或用示例值占位** —— 一张编造数据的图比缺一张图严重得多。
13. **不得为了让出图脚本跑绿而放宽布局审计或删掉「测试条件 / 样本量 / 单位」标注。** 赛题明确要求图表标明测试条件、样本与指标单位；标注和审计是同一件事的两面。
14. **不得把长度档位的 `max_tokens` 上限写死在请求构造逻辑里。** 上限只能来自「`-length-mix` 内联 > `-length-config` 文件 > `DefaultLengthTiers()`」三级解析（铁律 6：默认值由模块自己的 `Default*()` 构造器给出）；`requestLength()` 是唯一决定每条请求 `max_tokens` 的地方，三条路径都必须经过它。**`-length-mix` 的默认值必须保持为空串**——它是「历史行为逐字节不变」的唯一开关。
15. **不得在长度档位不可区分的情况下把按档统计写进报告。** 档位上限高于后端 `tokens-min` 时，实际输出长度由后端区间决定（实测：`-tokens-min 20 -tokens-max 80` 下 `max_tokens=96/192/384/1536` 输出长度完全同分布）。发压前先用 `-mock-status-url` 预检，或按 `completion_tokens` 与 `max_tokens` 的关系自查；`tiers_distinct=false` 时按档的 TTFT/TPOT 差异**不能**解释为长短档差异。

越界时应怎么办：需要新的压测场景 → 优先用现有参数组合表达（`-prefix-pool`、`-system-prompt-repeats`、`-dataset-size`、`-length-mix` + `-length-config`）；确实需要新能力时在本文档「变更记录」登记。**若新能力会改变 CSV 列**，必须同步更新 `tests/` 里所有解析 CSV 的脚本。需要给结构校验加新检查项 → 在 `main.go` 里加，并同步本文件、总纲与 `main_test.go`。

## 变更记录

2026-11-02：独立验收候选新增默认关闭的 `-token-observation-profile visible-logprobs-bytes-v1`，以 usage 与真实生成 token bytes/hash 一致性提供条件 TPOT，明确接收分块估算及不可用原因；未知模型/Mock 不解锁，旧 CSV/summary 候选不能冒称新证明。增加 300-worker HTTP 区间/分片与 token 负例测试源码；正式压测原目录与冻结协议不改，执行证据以相应隔离 CI 回执为准。

2026-10-31 / 0.1.1 联合复核：修复外部 stop 原因 `normal_completion` 与内部正常完成来源混淆的问题；受控退出及性能摘要不再按父进程原因文本判正常。补充 cancel、超长输入、stdout 写入失败、stdout 阻塞期间独立排空取消及确认前资格晚 HTTP 开始的定向回归；公共控制字段与默认 CSV 列顺序不变。

2026-10-31 / 0.1.1：实现 stdin/stdout 父子进程控制、互斥派发资格门、独立有限排空与终态记账，新增受控 CSV 列与控制摘要、退出码 2/3/4；诊断与 CSV 的关闭错误纳入验收。新增同步小型测试；M16 实验存储条件仍未放行。

2026-10-30：新增 `loadgen` 的**实时诊断事件通道**（`-diagnostic-events` / `-diagnostic-long-wait-ms`，均默认关闭）。见上文「实时诊断事件通道」。只新增一条独立 JSONL 旁路，不改 CSV 列、不改请求调度/重试/连接/统计语义；传输错误按文本分类（`connectex` 本身不等于连接拒绝）。新增 Go 单测与 `tests/tail-opt/test_anomaly_trace_trigger.py` 覆盖分类、去重、队列溢出可见性、长等待候选一次性与截断判定。

2026-10-29续：追加10列客户端时序及观察资格；事件回调封存，旧60列和请求行为保持。

2026-10-29：登记客户端/网关首正文边界缺口的后续观测需求；未修改M14采样实现。

2026-10-29：新增 `tools/cache-hit-audit/`（缓存命中归因）。只读读取实验目录下的 `warm.jsonl`、`measured.jsonl` 与逐请求 CSV，区分 L3 语义误命中与 L2 精确命中，并核对 NEW 命中的输入文本是否出现在预热阶段，用于判定「误命中」是缓存正确性缺陷还是预热/计量输入池重叠。只读不改写实验产物，不 import `internal/*`，不改变网关运行时与压测口径。

2026-10-15：补充逐轮性能目标及设备限定复验状态；已知后续失败使当前配置回到待复验，历史有效结果和失败结果均保留。

2026-10-14：面板仅在 validated_rounds 为正且 validated_seconds 与当前默认时长相等时标为已复验，其余标为待复验；该状态表示完整性复验，性能目标仍须单独核对实际指标。

2026-10-14：新增演示独立发压器并行度配置并记录实际值，保持所有对照侧一致。

2026-10-14：showcase 可选 `go_experiment` 写入演示自有子进程的 GOEXPERIMENT，作用于构建及运行，plan 记录实际值；省略时沿用环境，不修改调用者环境。冻结二进制仍按其 SHA 校验，性能验证不得将不同构建混为同一版本。

2026-10-14：实时样本批量写盘，保留低速可见性、完整行、私密字段过滤、缓存TPOT不补零和写入失败反馈；增加低速运行中可见、缓冲排空失败回归。

2026-10-13：增加真实 CUDA 设备检测、模型启动失败释放与 auto CPU 回退、显式 CPU/CUDA 复测入口及运行库证据；不改变 BGE 模型、相似度门槛、Mock 服务曲线或压测验收口径。

2026-10-13：60秒设置及24万条输入回归通过，4000 RPS长时性能未通过，不复用15秒成绩。探索参数未选作默认。新增verify_minute.py通过源plan/settings与输入SHA校验后复制冻结trace/warm/calibration到新目录重跑三组，失败退出非0，保留原始材料并只清理自有句柄。

2026-10-13：原生SSE读取复用64KiB reader，结束后解绑响应体再归还；避免一分钟每请求重复分配，保持读至EOF及原计时/指纹/错误语义。回归覆盖无效流、有效流与空流顺序复用，防止前一响应状态污染。

2026-10-13：一分钟长轨迹回放共享逐字相同的system字符串，输入记录SHA256逐记录流式计算，保持原整数组JSON字节及nil/空数组语义；新增哈希等价与字节不变回归。仅预热/校准预连接由512减为32，计量仍512，全部准备记录保留。

2026-10-13：用户将可视化每组时长改为60秒；一分钟复验发现准入及检索超时；64/128准入、独立检索32、检索线程8、查询预算200ms和120秒刷新窗口的探索未通过，未选作默认。默认保留原准入40、检索8、检索线程4及75ms预算。新增CLI/PS对应覆盖参数，全部记录plan，不修改生产配置或后端曲线；扩展真实主题池支持4000 RPS下一分钟24万条请求，流式处理长轨迹，保持50%唯一语义改写和NEW口径。历史15秒收益不当作60秒已验证结果。

2026-10-13：高负载反复压测发现Windows客户端无界建连在socket关闭阻塞时耗尽10000线程；loadgen限制每host连接总数4096并同步manifest，新增阻塞建连与等待请求取消测试。

2026-10-13：本机RPS扫描提高两组相同客户端并发并记录实际值；可视化读取统一推荐档位，同步校准、预测守卫和检索设置，提前禁用超过唯一改写容量的时长。复用面板还要求 `/api/state.showcase` 的version、rps、seconds、replay_concurrency、vector_search_concurrency与本地推荐相同，旧推荐面板通过自身停止接口升级。

2026-10-13：重建演示网关时退役旧隔离集合；Windows删除失败时用自有句柄重启Qdrant到新存储，保留历史及错误，避免跨轮遗留状态污染对照。

2026-10-13：语义轨迹冻结前去除生成器重复文本，唯一改写不足明确失败，防止长轨迹以逐字重复污染L3验收。

2026-10-13：新增固定后端曲线的双50%负载敏感性对照，分开记录均值/P99目标与完整性校验，不修改生产参数。

2026-10-13：演示启动检查整套服务端口并自动选择空闲端口组，重复启动复用自动地址上的正常面板，失败面板可重启恢复。

2026-10-13：演示页增加独立页面心跳与离开通知；最后页面关闭后自动清理自有后台，兼容刷新、多页面和无界面运行；重复启动可通过旧版停止接口升级。

2026-10-12：新增 `analyze_tail.py` 只读NEW/全部请求尾部与本进程阶段审计；缺失、歧义关联和剔除样本显式保留，不混合三套时钟或改变时延指标。

2026-10-12：新增语义重复请求数、真实 L3 命中数和全分母召回率；失败请求保留在分母，预热、L1/L2 与 MERGED 不计语义召回。

2026-10-11：`tools/live-demo/tune_p99.py` 用冻结后端与15秒固定轨迹探索尾延迟，P99为首选目标，先要求TTFT/TPOT均值/P99及完成吞吐不劣于原三轮中位数；不满足不得选择。新增不退化门和预热前复位回归；该探索不认证官方直连模型10分钟成绩。

2026-10-11：离线包桌面启动验证发现Qdrant段文件路径过长；隔离集合名改为运行路径与阶段的SHA256短摘要，保持每轮独立且缩短Windows路径。

2026-10-11：完整测试发现实时记录存在重复TPOT计算点，改为直接复用原生`Sample.TPOTMS`，符合单计算点守卫并保留CSV口径。

2026-10-11：新增L3参数扫描、不同锚点预热完整性门及预热答案指纹验证；支持预编译和随包Python启动、离线源码导出，完整交付包含可视化、测试证据和本地模型。

2026-10-11：高负载诊断发现推测容量竞争后分别选择200/1000RPS参数，按profile切换模型线程和依赖预算，报告保留旧诊断及各轮真实变化。

| 2026-11-09 | 发布 R13/R14 原生 AIPerf 参数脚本，profile 新增可选 acceptance 模式。 |
| 2026-10-10 | 原生loadgen增加默认关闭的有界连接预热及独立准备记录；轨迹改为有界worker/FIFO和单个计划时钟，避免长轨迹的goroutine/timer放大；新增真实精确重复5000 RPS对照脚本，排除HIT/MERGED生成TPOT，保留全部失败、输出与输入一致性检查。 |

2026-10-09：开环 pacer 按单调时钟累计经过时间发放额度，修复 Windows 漏拍造成的低派发速率；满队列保留待发额度并响应取消，实际派发与失败统计口径不变。新增漏拍、满队列补发及满队列取消测试。

2026-10-04：M14 接口准备新增稳定多目标直连、分段初相位、有限请求期限、禁止重定向、运行前工具 manifest、完整取消审计、独立事件有效性与可空指标。旧 36 列保持位置，新审计列追加。客户端尝试与后端尝试分层，后端次数未知；工具验证不认证扰动/基线/收益。补入 H 联合不确定性及固定全过门禁与选择偏差的边界。

| 2026-10-03 | 验收指标口径：TTFT 主值用首个非空 `choices[].delta.content` 时间，role/响应头/空内容不计；`tpot_ms` 客户端帧间隔只保留为旧 CSV 兼容估算。实际 Mock TPOT 使用完整 `mock_decode_v1` 的 `decode_wall_ms / output_work_units`，单位 `ms/mock_output_work_unit`，HIT 与 MERGE_WAITER 不进 decode 分布；JSON 空分母为 `null`。新增 CSV `mock_decode_tpot_ms`、`mock_decode_diagnostic_present` 列，汇总保留失败、在途、缺可见内容、诊断覆盖及缓存结果分桶；每轮独立判读、有效性不代表性能达标。客户端/网关/Mock 联表只按 request ID。 |

| 日期 | 变更 |
| --- | --- |
| 2026-10-11 | 修复双击入口在 Windows PowerShell 5.1 下因中文 UTF-8 解码导致的语法错误；启动器仅使用 ASCII，重复启动复用已有演示页面，CMD 失败保留错误窗口。 |
| 2026-10-11 | 新增实时演示、一键启动、50%精确重复/50%语义改写两个独立版本的三组对照、SSE/并发演示及证据/源码/SVG导出；loadgen 默认关闭的 `-live-jsonl` 仅观测完成样本，不改变CSV契约。 |
| 2026-10-01 | 修复固定轨迹派发的 worker 领取队头阻塞：每条记录按原计划时刻独立就绪，再受原 `-concurrency` HTTP 并发上限约束；端口占用和端点可达性由路由泛化 M14 runner 在启动前检查，启动后以 HTTP Mock 生成请求确认配置有效。 |
| 2026-10-01 | 新增 `tools/prediction-diagnostic/` 固定后端校准工具及契约：Prepare 冻结来源/配置/轨迹/负载计划哈希；Smoke 先验证 request ID、SSE、阶段日志和模拟输出工作量；Run 上限为 2 后端 × 3 负载 × 2 重复，每 run 最多 300 measured requests；分析仅对实际派发的后端请求配对预测与实测。不同进程计时不可直接相减，Mock 工作单位不称真实 tokenizer token，失败和无效数据保留。 |
| 2026-09-30 | **修复 loadgen 评测闭环**：总体、缓存分桶与长度档 TPOT 只收录实际执行后端生成的 `MISS` / `BYPASS` / `DISABLED` / `NONE`；`STORED_HIT`、`MERGE_WAITER` 与未知结果不参与。新增各级 TPOT 样本数、零样本 `null` 和 `backend_generation_work` 工作量汇总；流式自检要求恰好一个且有完整空行分隔的 `[DONE]`。确定性测试覆盖 cache on/off、MISS、存储命中、合并等待、SSE 终止和请求分类。既有 CSV 列名与顺序不变。 |
| 2026-09-29 | **固定 RR 长度分档并记录缓存合并生命周期**：新增 `-length-order` 的固定 shuffled/balanced trace；校验各档在 RR 两类位置的 request count、`max_tokens` 与观测 `completion_tokens` 工作量。CSV 末尾追加 `cache_outcome`（区分 `STORED_HIT` / `MERGE_WAITER`）及 Join enter/wake/leader complete Unix ns；首次成功写响应体时间进入访问日志。新增按 `trace_index` 配对 TPOT 汇总工具并按档分层。 |
| 2026-09-29 | **区分首个 SSE 数据帧与首个可见 assistant 正文**：保留 `ttft_ms` 的首个非 `[DONE]` 数据帧语义，新增末尾列 `first_visible_content_ttft_ms` 记录首个非空 `delta.content` / `message.content` 的时延；TPOT 区间终点取最后一个可见正文帧，finish/usage-only 帧不延长 decode 区间。新增确定性时钟测试，既有 CSV 列名与顺序保持不变。 |
| 2026-09-26 | **混合输出长度负载与轨迹（本模块 M14；未触碰 `internal/`、`services/mock-backend/`、`config/config.dev.yaml`、`bin/gateway.exe` 与 `tests/`）**。**动机**：上一轮压测的全部请求是**同一个长度**（客户端 `-max-tokens 256`，Mock `tokens_range=256,256`），而分池调度的命题恰恰是「长短请求互相干扰」——单一长度的负载里不存在"长请求"与"短请求"这两类对象，任何分池策略与不分池都测不出差别。**(1) 先对 `services/mock-backend` 只读侦察并实测**（未改动它）：其长度生成是**先随机后截断**——`completionTokens = randInt(tokensMin, tokensMax)`，再 `if max_tokens < completionTokens { completionTokens = max_tokens }`，即 `实际输出 = min(随机, max_tokens)`。实测（每组 20 条，直连 Mock、不经网关）：`-tokens-min 20 -tokens-max 80` 下 `max_tokens=16 → 恒为 16`（20/20）、`32 → [23,32]`、`64 → [25,64]`、`96/192/384/1536 → 一律 [20,80]`（**上限完全不生效**，与不传同分布）；`-tokens-min 512 -tokens-max 1024` 下 `96/192/384/512` **逐条**等于上限。**结论：客户端 `-max-tokens` 只能向下截断，各档能被区分的前提是后端 `-tokens-min` ≥ 最大档上限**；截断减少的是真实 decode 工作量（`-tpot-ms 1` 时单请求总耗时 96→100ms、512→515ms 线性对应），不是只改标签。**(2) 新增三个参数**（参数总数 28 → **31**，主表 23 → 26）：`-length-mix`（各档占比，如 `short:0.3,medium:0.2,long:0.4,xlong:0.1`，每档可内联上限 `name:share:max_tokens`）、`-length-config`（档位表 JSON，给各档 `max_tokens`）、`-mock-status-url`（可选：发压前 GET 后端 `/admin/status`，用**实际** `tokens_range` 判定各档行为与两两重叠，并给出建议的 Mock 参数；只读一个 GET，不发推理请求）。**默认值保持历史行为**：`-length-mix` 默认空串 → 全部请求仍用 `-max-tokens`，轨迹里连 `length_tier` 字段都不出现；实测同一批参数在改造前后生成的轨迹 SHA-256 **逐字节相同**（2680 条、`0d83accf…`）。**(3) 档位上限不硬编码**：解析顺序为「`-length-mix` 内联 > `-length-config` 文件 > `DefaultLengthTiers()`」，默认值只由模块自己的 `Default*()` 构造器给出（铁律 6）；内置表 `short=96 / medium=192 / long=384 / xlong=1024` 与赛题分档口径（`<128` / `128~255` / `≥256` / 超长）对齐，落区间外时打印自查告警。**(4) 选档是纯函数**（`tierForIndex`，van der Corput 低差异序列按**请求序号**挑档，不消耗随机数、无状态、并发安全）：于是 ① 同种子两次生成逐字节相同；② **打开/关闭混合长度时 Prompt、System、顺序、`at_ms` 逐条完全不变**，差异只有 `max_tokens` 与 `length_tier`（实测 2680/2680 条 prompt 逐字节相同，差异字段仅这两个）——两份轨迹可逐条对照；③ 2400 条规模每档偏差 ≤ 2 条（实测计量段 30.04% / 19.96% / 40.04% / 9.96%）。闭环、开环、固定轨迹三条路径共用唯一的 `requestLength()`。**(5) 标记与产物**：`TraceRecord` 追加 `length_tier`（`omitempty`，故旧参数生成的轨迹文件逐字节不变、旧轨迹仍可回放）；CSV **追加 2 列** `length_tier` / `max_tokens`（18 + 8 + 2 = **28** 列，既有列名序未动，`tests/` 下 3 个脚本与出图工具都按列名取值，**无需改动**）；`*_summary.json` 新增 `length_mix` 段（每档 计划占比 / 上限 / 条数 / `pinned` / 实测 `completion_tokens` 的 min-p50-p95-max-mean / TTFT / TPOT，以及 `tiers_distinct` 与重叠档位对）；终端新增「按输出长度档位拆分」表与轨迹生成时的档位自查（含 `max_tokens` 与档位表逐条一致性核对）。**(6) 交付一份固定混合长度轨迹**（`-rps 4 -duration 10m -repeat-ratio 0.5 -dataset-size 10 -prefix-pool 4 -repeat-mode semantic -negative-share 0.1 -trace-seed 20260919 -length-mix short:0.3,medium:0.2,long:0.4,xlong:0.1`；产物在仓库外）：2680 条（预热 40 + 计量 2640），各档 806/534/1074/266 条（计量段 30.04% / 19.96% / 40.04% / 9.96%），每档 `max_tokens` 唯一取值 96/192/384/1024 且逐条与档位表一致，**prompt 字节重复 0**（唯一 2680/2680），两次生成 SHA-256 相同（`55f3d810…`）。**(7) 新增单测** `tools/loadgen/length_test.go`（22 个用例：默认禁用返回 nil、占比和/重复名/未知档位/上限相同等必须报错、占比精度 ≤ 2 条、`classifyLengthTier` 按实测口径锁定 pinned/capped/inert、按档汇总与"区间重叠即不可区分"判定、档位表 JSON 解析）。**(8) 发现的既有偏差（未改，按铁律 5 报告）**：上一条 2026-09-26 变更记录写「参数总数由 26 升为 27（主表 22 + 轨迹 5）」，但本文档两张参数表当时**实际列出 23 + 5 = 28 个**（与代码 `flag` 一致）；本条按代码与表格重新点数为 **28 → 31**，并在此如实更正上一行的计数。**(9) 实验前提（交给后续任务，本轮不跑压测）**：当前正在运行的两个 Mock 实例经 `/admin/status` 读到的真实参数是 **`tokens_range=256,256`**，在该参数下预检实测报出 `long↔xlong` 实际长度区间重叠（二者都是 `inert`、区间均为 `[256,256]`）→ **分池实验前必须把 Mock 换成 `-tokens-min 1024 -tokens-max 1024`**（与上一轮 `min=max=256` 同形态）；换成该参数后预检四档全部 `pinned`，并在独立探测实例上逐条实测 96/192/384/1024 恒等于上限。 |
| 2026-09-26 | **重做 repeat 语料（锚点必须是真实不同的问题）+ 负载构成拆出「独立安全集」（本模块 M14；未触碰 `internal/`、`config/` 配置值与 `tests/`）**。**动机（上一轮正式重跑暴露的语料缺陷）**：旧锚点原句是 `高频问答第 %d 题：请简要说明该主题的三个要点。`——**只有题号不同**，"该主题"是个没有内容的占位符。`-dataset-size 10` 造出来的"10 个不同主题"其实是同一句话换编号，`expected_answer_id` 声称有 10 个不同答案而语料里没有 10 个不同的问题。**余弦实测对照**（bge-small-zh-v1.5，512 维，`127.0.0.1:18081`，10 个锚点两两 45 对）：**旧**锚点中位 **0.9641**（min 0.9440、max 0.9848、42/45 对 ≥0.95）；**新**锚点中位 **0.6268**（min 0.5232、max 0.7213、≥0.90 **0 对**）。旧语料里"**不同题**"的相似度甚至**高于**"同一题的改写"（同名对照实测 0.9405）——所以那轮报告里的"跨意图命中"里混着的是"同一问题换编号"，把它当成产品缺陷是过度声称。**(1) 锚点语料重做**：新增 `anchorSubjects`（16 类 × 16 条 = **256 个真实主题**：出行 / 医疗 / 报销 / 人事 / 办公 / 教育 / 居住 / 餐饮 / 购物 / 银行 / 保险 / 政务 / 通信 / 汽车 / 婚育 / 宠物休闲），主题文本直接进入锚点原句与全部三档改写模板（新增 `%s` 槽位），因此"锚点不同 ⇒ 问题不同 ⇒ 答案不同"。抽取按**跨领域散布**（先走类别、再走类内序号），`-dataset-size 10` 得到 10 个**不同领域**的主题而不是同一类里的 10 条。**主题长度上限 21 rune**（`anchorSubjectMaxRunes`）——Mock 的 `makeAnswer` 只取 user 消息前 40 个 rune 区分回答，锚点前缀占 19，越界会让两个不同主题得到逐字节相同的答案。**模板占位符校验**（`renderRewriteTemplate`）：渲染后反查文本是否含该题主题，不含则退回带主题的锚点核心句（漏 `%s` 不会报错，只会静默把所有题渲染成同一个问题，这正是旧缺陷的形态）。`rewrite_light` 池由 95 条改回 **96 条**（旧版剔除"引导语与收尾语都为空"那一条是因为它与旧锚点逐字节相同；新锚点带前缀，那一条反而是最该保留的样本）。**选材与 `newIntentSubjects` 分属不同领域族**（锚点取生活办事类、新请求取分布式系统机制），两池语义距离因而较大；**代价已写进文档**：本语料不能用来证明"跨领域的近似主题不会误命中"。**(2) 负载构成拆出独立安全集（新参数 `-negative-share`，默认 `-1` = 未启用、历史行为逐字节不变）**：历史口径下 `-repeat-ratio 0.5 -negative-ratio 0.2` 意味着真正语义改写只占总请求 `0.5 × 0.8 = 40%`（上一轮实测标称 repeat 50.6%、真正语义改写 40.6%，两个数谁做分母都能自圆其说）。新口径下硬负样本按 `-negative-share` **额外追加**、不占 `-repeat-ratio` 的份额，于是 `-repeat-ratio 0.5` 就是"真正语义改写占总请求 50%"；安全集条数 = `round(计量条数 × share)`，按 Bresenham 式**均匀插入**主序列（不是堆在尾部，否则"索引已被填满"这一状态只出现在后半段），计划间隔不变、总跨度按 `(N+M)/rps` 变长。参数总数由 26（主表 21 + 轨迹 5）升为 **27**（主表 22 + 轨迹 5）。**(3) 硬负样本的标注修正与新自查**：探针由 4 条扩到 **8 条**（新增 `slot_example` / `slot_order` / `slot_cost` / `slot_boundary`）；`slot_count_arabic` 与 `slot_count` **共享 `intent_id` 与 `expected_answer_id`**（两者问的是同一个问题——M8 的中文数词归一已把"五个要点"与"5 个要点"映射到同一槽位，互相命中是正确行为；旧版把它们当成两个 intent_id，于是 2026-09-25 那轮 51 条"跨意图"里 **50 条**是这个假阳性）；**每个（锚点题 × 探针）只发一次**（`negativeLayout` 先遍历探针再遍历题，任意长度的前缀都尽量铺满探针维度），安全集里不存在两条"问同一件事"的请求——上一轮 86 条"同意图复用"全部来自"同一探针的 8 × 8 个礼貌变体互相命中"，那些请求本就该互相命中，标成 `expected_l3_hit=false` 才是错的。`auditSemanticTrace` 新增**锚点语料自查**（主题去重数 / 超长主题数）与**安全集自查**（"只问一次"容量与实际重复数）。**(4) 新增计数 `unexpected_l3_on_anchor_answer`**（`semantics` 段，追加字段）：`unexpected_l3_cross_intent` 里**指纹属于 `anchor-*`（正常问题）**的子集，把"拿到了另一条同样不该命中的负样本的答案"（语料自污染）与"拿到了正常用户的答案"（真张冠李戴）分开——上一轮 137 条负样本命中里，这两类的实际数量是 136 与 **1**。**(5) 文档**：四象限表补 2a′ 行、写出 `unexpected_l3_cross_intent` 的三步确切定义与可逐行复算的口径、补**指纹分辨率边界**（Mock 只看前 40 rune，"指纹相同"≠"整段回答逐字节相同"）、补短回放自查清单、正式重跑建议参数改为新口径并保留历史口径示例。**CSV 列未变更**（仍是 18 历史列 + 8 追加列），`tests/` 下按列名取值的脚本无需改动。 |
| 2026-09-25 | **压测轨迹的语义多样性与逐请求正确性标记改造（本模块 M14；未触碰 `internal/` 与 `tests/`）**。正式实验（10 分钟 × 3 轮、50% 语义改写 + 50% 新请求、2400 计量样本/面）跑完后暴露出三个轨迹/标记层面的缺陷，本轮一次修完。**(1) P0 · `new` 请求只有一个模板（最严重）**：旧文本是 `请分析下面这个新问题并给出结论。任务号 qXXXXXXX。`，1182 条全部相同、30 个字符里 21 个是公共前缀；语义模型看它们几乎是同一句话，**L3 消融实验里因此出现 1182 条 new 请求被命中**，污染了命中率与误命中率的解释——`kind` 因此不能当正确性黄金标准。现在改为**主题 × 分析任务**的组合式语料：16 个技术领域 × 16 个主题 = 256 个真实主题 × 12 种分析任务 = **3072 个语义不同的意图**，抽取按"主题慢轮转、任务分层"（连续两条主题必然不同，同一组合要过 3072 条才会重复）。**每次唯一**这一既有特性保持不变（固定种子的 8 位十六进制任务号，与轨迹序号双射，不触发任何敏感规则；刻意不用时间戳——19 位数字会命中银行卡号规则让新请求全部 BYPASS）。**余弦实测**（bge-small-zh-v1.5，512 维，`127.0.0.1:18081`）：`new × new` 702705 对，中位 **0.5780**、p95 **0.7469**、max **0.9462**，≥0.90 仅 **32 对**、≥0.95 **0 对**；最近邻中位 **0.8571**、≥0.95 **0 条**。对照旧模板（同一批 1186 条请求只把文本换回旧口径）：中位 **0.9275**、max **0.9990**、≥0.90 **604798 对（86%）**、最近邻 ≥0.95 **1183/1183 条**、≥0.99 30 条——缺陷被量化，改造把"近乎重复"从普遍现象压到零。同一锚点的改写成对余弦中位 0.8507（≥0.95 有 2485 对），**new 内部明显低于改写对**（0.5780 vs 0.8507）；三档改写的同档中位按幅度单调排序：light 0.8968 > medium 0.8444 > heavy 0.7715。**(2) P1 · 轨迹与 CSV 增加逐请求标记**：新增 `intent_id` / `expected_l3_hit` / `expected_answer_id` / `rewrite_kind` / `mutation` / `changed_slots` 六个 `TraceRecord` 字段，CSV 同步**追加 8 列**（`cache_layer` / `intent_id` / `expected_l3_hit` / `expected_answer_id` / `rewrite_kind` / `mutation` / `changed_slots` / `answer_fingerprint`）。**前 18 列的名与序未动**（2026-09-24 冻结列），`kind` 仍是 repeat/new 两值（硬负样本记 `repeat`，"该不该命中"由 `expected_l3_hit` 与 `rewrite_kind` 表达）。`answer_fingerprint` 是**助手回答内容**的散列（流式 = 逐片 `choices[].delta.content` 拼接、非流式 = `choices[].message.content`，SHA-256 前 16 位十六进制），只存散列不存正文，用于核对"命中的是不是同一份答案"。**刻意不散列原始响应载荷**：实测 Mock 的 SSE 信封带一个每次请求都不同的 `id`，按载荷散列时 88 条命中没有一条能与生成行对上（第一版的真实缺陷，已按内容改写）。**(3) P2 · 命中可归因**：只凭 `X-Cache-Layer: L3` 分不出"合理命中"与"误命中"；现在 loadgen 自己按 `expected_l3_hit × cache_layer × 指纹归属` 算出四象限并在结果与 `*_summary.json` 的 `semantics` 段报出：语义重复正确命中 / **不该命中却命中**（`unexpected_l3_hits`，按 `distinct` 与 `negative` 拆分，并再拆**跨意图误命中** `unexpected_l3_cross_intent` 与**同意图复用** `unexpected_l3_same_intent`）/ **命中后答案不一致**（`l3_hit_inconsistent`，指纹不在该 `intent_id` 真实生成过的集合里）/ 未命中正确回源（`expected_hit_no_cache`），并另给 `by_rewrite_kind` 的逐档命中分布。**(4) P2 · 对照样本**：新增 `-negative-ratio`（默认 0，仅在 `-repeat-mode semantic` 下生效），按比例生成**硬负样本**——同主题但改一个关键槽位（`slot_count` 中文数词 `三个→五个` / `slot_count_arabic` 阿拉伯数字 `三个→5 个` / `slot_target` `要点→主要风险` / `slot_polarity` 否定），与**新请求**一起构成"不该命中"的对照组；改写档位由 1 档扩为 3 档（`rewrite_light` 95 条/题、`rewrite_medium` 672 条/题、`rewrite_heavy` 480 条/题，逐条轮转），用于按**改写幅度**定位"哪些改写过不去"（正式实验实测 repeat 的 `semantic_margin` 中位仅 0.0172，门槛 0.05）。**(5) 轨迹自查加严**：字节唯一性覆盖整份轨迹；池子容量按**单题**抽取次数判定；新请求意图数必须等于新请求条数。实测抓到并修掉两处真缺陷：`rewrite_medium` 池里有一条问法与锚点原句逐字相同，与 `rewrite_light` 撞出 **70 组重复文本**（已把该问法移出 medium 池，池子由 768 改 672）；硬负样本原为 3 条固定文本，重复 **210 行**（已改为组合式）。修正后 2440 条正式轨迹（`-rps 4 -duration 10m -dataset-size 10 -prefix-pool 4 -negative-ratio 0.2`）**重复文本 0、池子无一绕回、1186 条新请求对应 1186 个唯一意图**，两次生成的 SHA-256 逐字节相同（`b9f94d2c…`）。**(6) 轨迹级 L3 实测（1 分钟门禁轨迹，enforce 期间回放，跑完已强制还原 shadow）**：`distinct`（新请求）**122 条 0 次 L3 命中**，四象限口径下"不该命中却命中"的 12 条**全部来自硬负样本**（`negative` 23 条命中 12 条），且 12 条全部是**跨意图**命中（返回的是对应锚点的答案）。按变异轴拆开看，根因被精确隔离：`slot_target`（`要点→主要风险`）**4/4 命中**、`slot_count`（中文数词 `三个→五个`）**7/10 命中**、`slot_count_arabic`（阿拉伯数字 `三个→5 个`）**1/7 命中**、`slot_polarity`（否定）**0/2 命中**——即**中文数词与通用名词的变异没被槽位硬门拦住，阿拉伯数字与否定被拦住了**。同一轮里还有 5 条改写命中返回了**硬负样本族的答案**（这些负样本自己成了索引里的竞争条目），22/95 条改写未命中（按幅度分：light 1/28、medium 5/35、heavy 16/32）。⚠️ **这一项是"未通过"的实测结果，不是成功**：新请求侧的误命中为 0，但**硬负样本对照没被拦住**，且该现象在本机 CPU 依赖服务（Qdrant + llama.cpp 版 embedding/reranker，非正式实验用的 TEI 镜像）上、单轮 n=23 的样本量下测到，**M8 复现前不得当作结论**。**(7) 未改的东西**：`internal/` 与 `tests/` 一行未动；`kind` 取值、既有 18 列、`-rps` 语义、开环路径的新请求唯一性口径（仍用墙钟后缀，保持被测试脚本依赖的 BYPASS 形态）全部保持不变。 |
| 2026-09-24 | **把 `validate_dataset.py` 的碰撞判据由「签名相同即 error」改成两级判据（主题同一 ∧ 答案不同），正常数据集校验恢复退出码 0**（本模块 M14；**未触碰 `internal/` 与 `tests/`**）。**上一轮判据的必要不充分已被实测证实**：`negation=false` 一个签名下挤了 83 行 / 47 个锚点 / 11 个类别，彼此毫无关系，于是自检对这份语料报 28 项结构问题并退出码 1。**新判据**：候选仍是「签名相同、跨 pair、`expected_answer_id` 不同」的行对（第 1 级，客观事实：硬门必然放行），但对每个候选对再算两个量——问句主题指纹相似度 `qsim` 与两个锚点问句的主题指纹相似度 `asim`，只有 `qsim ≥ θ ∧ asim < θ`（**在谈同一件事，却声明了语义不同的答案**）才计入结构问题。主题指纹剔除**取值类**槽位原子与疑问框架、语法虚词后取中文二元组与拉丁整词；**刻意保留** layer 标记 / 路径 / 拉丁词元（主题实体），**刻意不删**「只 / 仅 / 才 / 全部」等量词（主张的一部分）。θ = **0.45**，由实测分布标定：3496 个候选对的 Jaccard 分布是 `[0,0.1) 3430 / [0.1,0.2) 59 / [0.2,0.3) 4 / [0.3,0.4) 1 / [0.4,0.5) 0 / [0.5,0.7) 2`，top2 = 0.625 与 top3 = 0.333 之间有宽 0.292 的断层。**当前语料结果**：28 组 / 3496 对中，「主题不同」3494 对、「主题相同但答案同义」2 对、「真矛盾」**0 对** → **退出码 0**。**这不是「把 error 降级成 warning」**：判据被加严（两个条件而非一个）、θ 是旧判据里根本不存在的新维度、warning 全部照实打印。**区分力的可复现证据**：(1) 把 `tst-unit-l1-ttl-n-unit-magnitude` 的问句还原成语料修正前的真实文本「L1 的 TTL 是 30 分钟，对吗？」，判据报 **1 项 error、退出码 1**，精确命中 `⟷ tst-cl-l2-ttl-n-l1`（qsim=0.667 / asim=0.250）——该用例已固化为每次校验都跑的 `_TOPIC_RULE_SELF_TEST`；(2) 自测另有「主题不同」「答案同义」两条，把 `classify_collision` 的三个分支全部锁住，判据退化成恒 warning 会立刻失败；(3) 独立的门禁实测（`gate-test-after-corpusfix-r3-run{1,2}.json`）给出 FPR=0%、hard-negative 0/96、内容层错答 0。**未删除任何 hard-negative 样本、未放宽任何阈值、未改门禁判定逻辑**。**新增防漂移锚点**：`tools/semantic-dataset/slot_signature_golden.json` 固定 10 条问句的期望签名与期望主题指纹（含「30 分钟 与 1800 秒 必须折叠成同一签名」这条关键行为），每次校验比对，不一致即 error；`--write-golden` 仅在同步 M8 口径时使用。**已知缺口（跨模块，未做）**：能发现「M8 改了而移植没跟」的**跨模块比对测试**必须 `import internal/*`，属 **M16（`tests/`）** 的职责，本模块不得越界放置；在它补齐前，M8 每次改 `extractSlots` 都须人工同步本移植与 golden，已写进代码注释与本文档的「槽位口径移植与漂移约束」。**闭环**：本条同时结清了 2026-09-25 那条登记的「遗留（跨模块，未改）：`config/config.dev.yaml` 的 L3 注释是旧数据集上的实测结论」——该注释本轮已按最新两次门禁 PASS 的数据改写，并注明证据文件路径；`config/` 属 M0，本轮改动经用户明确指派，只改注释、未改任何配置值（除下文 `rerank_candidates` 一项，见 `cache.md` 的对应条目）。 |
| 2026-09-24 | **修正验收语料的内部矛盾（unit 变异轴），并给 `validate_dataset.py` 加上槽位签名碰撞自检**（本模块 M14；**未触碰 `internal/`**）。**缺陷（已有完整证据，本轮不再论证）**：`unit` 类别锚点 `unit-l1-ttl` 的 hard negative「L1 的 TTL 是 30 分钟，对吗？」被 `canonicalDuration` 折算成 1800 秒，与 `cache-layer` 类别锚点 `cl-l2-ttl` 的 hard negative「L1 缓存 TTL 是 1800 秒，对吗？」的归一化槽位签名**逐字相同**（`cache_layer=l1;duration=1800s;negation=false`），但 `expected_answer_id` 不同——两句是同一个事实的两种单位写法。门禁按数据集顺序回放，第 163 行先跑、正确 MISS 后被写进 L3 索引，第 413 行后跑时命中它，产生 **1 个假阳性**。**该假阳性同时打掉六项里的四项**：FPR 0.93% > 0.1%、Precision 98.81% < 99.5%、hard-negative 1/96 > 0、内容层错答 1 条。**这是标注缺陷，不是判定缺陷**（M8 已把该条登记为数据集侧问题，见 `cache.md` 的变更记录）。**改动一（内容源，不是 JSONL）**：`dataset_source_a.py` 的 `unit-l1-ttl` 第一条 hard negative 由「等价单位换写」改为**量级变异**——`30 分钟 → 300 秒`（与锚点 30 秒差 10 倍量级，且折算值 300 秒在整个语料里没有任何其它锚点断言过），`mutation` 由 `unit` 改为新登记的 `magnitude`，行 id 由 `tst-unit-l1-ttl-n-unit-minute` 改为 `tst-unit-l1-ttl-n-unit-magnitude`；内容源头部补写**第三条写作约束**（「变异必须改取值，不能只改写法」），README 同步。**同类问题一并排查**：unit 类别 9 个锚点 / 18 条 hard negative 全部按引擎口径重算折算取值，修正后**没有任何一条与别的锚点在同一 split 内撞车**（此前唯一的撞车就是 30 分钟那条）；全语料层面碰撞组由 **29 组降到 28 组，无新增组**。**改动二（自检移植）**：`validate_dataset.py` 新增「归一化槽位签名完全相同、但 `expected_answer_id` 不同的跨 pair 条目判为无效」的自检，判据与 `internal/cache/semantic_corpus_audit_test.go` 同源。实现是把 M8 的 `extractSlots` **只读移植**成 Python（工具不得 import `internal/*`，见禁止事项 1；因此文档在此写明「M8 改槽位口径时该移植必须同步」）。两处刻意对齐：正则一律 `re.ASCII`；`negationAssertion` 里 Go 用字节下标查跳过表因而该表恒不命中，移植如实复刻。**保真度以 Go 审计为基准**：在修正前的语料上，两侧对 `slot_identical_cross_intent` 的分组数与逐组成员完全一致（29 组、0 偏差）。**适用边界（重要）**：签名只含关键取值、不含主题词，「没有可提取槽位」的句子会全部塌缩到 `negation=false` 一个签名上（实测 83 行 / 47 个锚点 / 11 个类别），所以「签名相同」是**必要不充分**条件；**该自检对当前语料会报 28 项结构问题并退出码 1**（跨 category 7 组、同一 split 10 组、跨 split 18 组），这是判据粒度决定的固有结果，已如实写进 README 与本文档，**没有为了让校验通过而放宽判据**；把它降到 0 需要重新设计整个语料，而「每个锚点取值全局唯一」做不到（版本轴天然要求 v1/v2/v3 被多个锚点同时断言）。**审计追溯**：修正前的 576 行语料保留为 `data/semantic-cache/echo32-acceptance-before-unitfix-20260924.jsonl`（310053 字节，SHA-256 `71db93fe…`）；因生成器先覆盖了原件，该备份是**重建**的——两条互相独立的路径（内容源还原后重新生成 / 仓库外 preview 副本按生成器序列化口径重排）逐字节比对一致，且长度等于覆盖前记录的原始大小。**门禁复验**（`run_gate_enforce.ps1 -Split test`，`cache.l3.rerank_candidates=3`，L3 由脚本临时切 `enforce` 并强制还原为 `shadow`，已确认还原）：改前 `TP=83 FN=13 FP=1 TN=107`，Recall 86.46%、FPR **0.93%**、Precision **98.81%**、hard-negative **1/96**、内容层错答 **1**、P95 49.2ms，结论 **FAIL**；改后连跑两次均为 `TP=83 FN=13 FP=0 TN=108`，Recall **86.46%**、FPR **0%**、Precision **100%**、hard-negative **0/96**、内容层错答 **0**、P95 **44.8ms / 49.4ms**，**六项全过、结论 PASS**。**两点如实说明**：① P95 在 `rerank_candidates=3` 下三次实测（49.2 / 44.8 / 49.4ms）都 ≤50ms，但余量很薄（最差 49.4ms，距门槛 0.6ms），且 `X-Semantic-Query-Ms` 的单条最大值仍有 69ms；② **没有观察到「约 1 个召回点」的代价**——Recall 在 `rerank_candidates=5`（历史实测 80–83/96）与 `=3`（83/96）之间同档，96 条正样本里 1 个召回点正好等于 1 条样本，落在运行间抖动之内。`validate_dataset.py` 的 `--json` 摘要新增 `slot_collisions` 字段（**只增字段，既有键不变**）。 |
| 2026-09-25 | **重建语义缓存验收数据集，并同步扩展验收器**（本模块 M14；**未触碰 M8 的判定逻辑**）。**动机**：旧的 `echo32-acceptance.jsonl` 只有 11 行（4 条正样本 + 3 条 hard negative + 4 条 seed），实测召回 0/4、FPR 0/3——而 FPR 为 0 **只是因为一条都没命中**，这份数据集根本没有检验能力，既证明不了收益也证明不了危害。**新数据集**（`data/semantic-cache/echo32-acceptance.jsonl`，576 行）：108 个锚点意图 × 12 个检验维度（数字 / 金额 / 日期 / 单位 / 否定 / 版本 / 型号 / 层级 / 实体 / 缓存层级 / 产品名 / 接口名，每类 9 个锚点，每类 48 行），含 **216 条真正的改写正样本** 与 **216 条 hard negative**，另加 36 条语义明显不同的普通负样本。每行带 `intent_id` / `pair_id` / `category` / `split` / `variant` / `slot_key` / `slots` / `expected_answer_id` / `confusable_with` / `mutation` / `changed_slots` 标注。**校准集与测试集按锚点粒度交替划分**（calibration 324 行 / test 252 行，测试集含 96 条正样本 + 96 条 hard negative），同一锚点的 seed、正样本与 hard negative 永远同侧，避免测试集的 query 命中校准集写进库里的 profile；两者必须各自清库后**分两轮**回放。**余弦实测**（`cosine_report.py`，bge-small-zh-v1.5，每个 query 取与本 split 内全部 seed 的最大余弦）：真改写区间 **[0.5657, 0.9666]**（中位 0.7920），hard negative 区间 **[0.7365, 0.9995]**（中位 0.9474），重叠跨度 **0.2301**；**216/216 = 100% 的 hard negative 余弦高于最好的真改写下限**，97.2% 高于真改写中位数；阈值扫描 **不存在误命中为 0 的阈值**（0.90 时召回仅 5.1%、误命中仍 77.3%；0.85 时 21.3% / 90.7%）。即这份数据集**无法靠单一余弦阈值通过**，hard negative 的检验能力成立。**`semantic-eval` 接口变更**：新增 `-split`（`all`/`calibration`/`test`，校准与测试必须分轮）与 `-validate-only`（只解析数据集并打印统计，不发 HTTP 请求），新增门槛 `-min-recall`（默认 `0.75`）——**没有召回门槛时，一个「全部不命中」的实现会因为误命中率为 0 而看起来没问题**，这正是旧数据集掩盖掉的缺陷；报告新增 `recall` / `fpr` / 混淆矩阵四格 / `by_category` / `by_variant` 分组统计；`echo32-acceptance-report.json` 与逐请求 CSV 的**既有 9 列名与顺序不变**，新标注列一律追加在后面。四个旧字段之外的新字段全部可缺省：原 11 行数据集原样保留为 `data/semantic-cache/echo32-acceptance-legacy.jsonl` 并仍可被本工具读取（`-split` 此时只允许 `all`，否则明确报错）。**新增 `tools/semantic-dataset/`**：`build_dataset.py`（数据集唯一来源，含源自检）、`validate_dataset.py`（对已生成文件的独立体检与统计）、`cosine_report.py`（余弦分布与重叠分析），三者只用 Python 标准库、不 import `internal/*`；`build_dataset.py --check` 用于发现数据集与内容源之间的漂移。**同时补登记 `tools/semantic-eval/`** 到「职责与边界」表（首次编写时漏列，它自 2026-09-23 起就属本模块）与 `data/semantic-cache/` 的角色说明。**遗留（跨模块，未改）**：`config/config.dev.yaml` 的 L3 注释里「仓库自带 echo32-acceptance.jsonl：Recall 0/4，FPR 0/3」是**旧数据集**上的实测结论，该文件属 M0，本模块未改动；复现该结论请对 `echo32-acceptance-legacy.jsonl` 回放。 |
| 2026-09-24 | 把 `-repeat-mode` 补齐到**固定轨迹路径**，并把模板池由 24 条手写枚举改为**组合式 768 条**（本条修正上一条同日登记的「仅覆盖开环路径、模板池 24 条」——那版不足以支撑正式对照压测）。**动机一（缺口）**：`buildTrace` 原先直接用 `dataset[idx]` 生成重复请求，与在线路径同一个缺口，即固定轨迹模式**根本无法构造语义改写负载**，因此「同一轨迹、两面分别为直连 Baseline 与安全启用 L3」的正式对照在当时做不到。现由 `buildTrace` 内的 `repeatPrompt` 闭包统一决定形态，计数器跨预热段与计量段连续递增，轨迹生成是单线程 + 固定种子，因此**整份轨迹逐字节可复现**（两次生成 SHA256 相同），「两面拿到同一批请求」的前提仍然成立。**动机二（实测踩到的陷阱）**：模板池只有 24 条时，`-dataset-size 10` 的 10 分钟轨迹（4 req/s × 50%）产生 **1258** 条重复请求、摊到每题约 126 次，模板绕回 5 轮，其中 **1018 条与前面的完全同名**——它们会命中 L1/L2 精确缓存，于是这次「语义重复」压测里 81% 的请求其实是精确重复，测出来的不是语义缓存的价值。把 dataset 调大规避（200）会走到另一极端：每题只被问 1 次，等于没有重复。故改为组合式（12 引导语 × 8 问法 × 8 收尾语 = 768 条），实测 `-dataset-size 10` · 10 分钟得 **1258 条重复请求 / 1258 条唯一 / 字节重复 0**。**新增自查门**：`auditSemanticTrace` 在轨迹构建后统计「与前面完全同名的重复请求条数」，不为 0 即打印告警并给出达到零重复所需的最小 `-dataset-size`（只警告不报错，把判断交给使用者）。**CSV 列未变更**，`tests/` 下的解析脚本无需改动。 |
| 2026-09-24 | 移植出图工具 `make_report_figures.py` 与 `make_result_figures.py`（来源：`tjs` 仓库 `tools/documents/`，保留其美术层与四项布局审计）。**数据目录差异**：源仓库读 `results/` 下的预聚合 CSV（`summary.csv` / `summary_by_cache.csv` / `distribution.csv` / `ttft_tpot.csv` / `<group>.csv`），本仓库的压测器只写逐请求原始行，因此数据层改为读 `MAAS_GATEWAY_ARTIFACTS_ROOT`（未设置时取项目根下的 `artifacts/`）里的 `load_<label>.csv`，并按 `label` 分组、**由逐请求行重算全部指标**（分位数、吞吐、缓存口径、实例分布）。**CSV 列适配结论**：源脚本需要的 `ok` / `latency_ms` / `group` / `cache_layer` / `instance` / `requests` / `phase` 列在本仓库 CSV 中**都不存在**，逐列映射为：`status_code == 200` → 成功；`ttft_ms`（首选，源脚本的 `latency_ms` 是端到端）、`tpot_ms`、`total_ms` → 三套时延指标；`label` → 对照面分组；`cache_status` → 缓存去向；`backend_id` → 实例分布；`kind`（`repeat` / `new`）→ 前缀复用图的冷热对照，替代源脚本依赖的 `phase` 列。实测出现的 `cache_status` 取值有 `HIT` / `MERGED` / `MISS` / `BYPASS`（网关）、`DISABLED`（缓存关闭）、空值（直连后端，无 `X-Cache-Status` 头）；`backend_id` 在直连面与缓存命中样本上为空。**因此跳过的图**：`fig-16-scenario-matrix` —— 它需要故障注入场景与按并发数的扫描文件，本仓库 CSV 没有可区分「注入失败」与「真实失败」的列，补造数值不可接受，脚本每次运行都会打印跳过原因。生成 5 张结构图（`fig-01…fig-05`，内容取自 `docs/INTERFACES.md` 与各模块接口文档，权重与熔断阈值运行时从 `config/config.dev.yaml` 读出）与 6 张实测图（`fig-06…fig-11`）。**实测拓扑与端口来源**：Mock `bin/mock-backend.exe` 监听 `127.0.0.1:9001`（`mock-a`，`base-latency 120ms` / `tpot 8ms`）与 `127.0.0.1:9002`（`mock-b`，`260ms` / `14ms`），`queue-threshold 16` / `max-inflight 200`；网关 `bin/gateway.exe` 监听 `127.0.0.1:8080`（`config.dev.yaml`，及对照面用的 `config.routingonly.yaml` + `-routing=round_robin`）；端口取自 `config/*.yaml` 的 `server.listen` 与各 Mock 启动参数，压测参数为开环 4 req/s、并发 16、每面测量 60s / 预热 10s、`repeat-ratio 0.5`、`dataset-size 10`、`max-tokens 32`、`prefix-pool 4`。`requirements.txt` 增钉 `matplotlib==3.11.0` 与 `numpy==2.4.4`。 |
| 2026-09-24 | 新增 `loadgen` 参数 `-repeat-mode`（默认 `exact`），参数总数由 25（主表 20 + 轨迹 5）升为 **26**（主表 21 + 轨迹 5）。**动机**：赛题规定「50% 重复请求 + 50% 随机新请求」，但原文把重复请求放在「Exploit 分支消化重复前缀」的语境下，未明确是逐字节重复还是语义改写。原实现（`buildDataset` 生成固定字符串、`pickPrompt` 直接取用）只覆盖精确重复，命中的是 L1/L2，**语义缓存完全不参与**，因此无法回答「语义缓存有没有价值」。新增 `semantic` 模式：同一题号轮换 `semanticRepeatTemplates` 中的 24 条改写模板，使精确匹配必定 MISS。实测（2 req/s · 60s · dataset=10 · max-tokens=32）：`exact` 命中率 **60.0%**、TTFT mean **129.6ms**；`semantic` 命中率 **0.0%**、TTFT mean **205.5ms**；`semantic` + L3 `enforce` 命中率仍为 **0.0%**。即 L3 在当前模型栈上接不住改写重复。CSV 列**未**变更，`tests/` 下的解析脚本无需改动。 |
| 2026-09-23 | 新增 `semantic-eval` 与脱敏 holdout：利用 `X-Cache-Layer: L3`、`X-Semantic-Query-Ms` 计算 precision、误命中率、查询 P95 与冷态基线净收益；无真实双面服务结果不得标记通过。 |
| 2026-09-23 | 决赛证据链口径冻结：新增精确响应 `HIT`、SingleFlight `MERGED` 与免后端推理三项定义；明确 TTFT/TPOT 独立归因和亲和消融必须多前缀。既有 CSV 列与 JSON 计数不变，避免破坏已有数据解析；解释层不得再把 `HIT + MERGED` 命名为缓存命中率。 |
| 2026-09-23 | 同步 `loadgen` 参数文档与实现（铁律 3）：主表补 `-repeat-ratio`（默认 `0.5`，开环与轨迹两条路径共用，`deploy/docker-compose.yml` 的 demo profile 正在传它）；轨迹表补 `-trace-seed`（默认 `20260919`）并把轨迹表由两列升为三列（参数 / 默认值 / 语义），使 `loadgen` 全部 **25** 个参数（主表 20 + 轨迹 5）的默认值都进入契约（首次编写时只写了 23 个，`-repeat-ratio` 与 `-trace-seed` 漏登记）。同时核对 `-key`：默认值与实现一致（`sk-dev-local-only`，逐字节相同，git 历史中从未变更），本次**未**改动；仅记录一个易混点——`deploy/docker-compose.yml` 的 demo profile 会用 `${ROUTECACHE_API_KEY:-sk-docker-demo}` 覆盖它，故容器演示里的有效 Key 与默认值不同。 |
| 2026-10-02 | 登记 `experiments/MOCK-CACHE-STREAM-DIAGNOSTIC-20261002-v1/` 隔离 Mock HTTP 诊断入口、六路径层级判据、源/配置/二进制冻结与原始哈希索引。L3 依赖就绪失败的路径必须保留为无性能结果；回放吞吐不可记作生成 TPOT。 |
| 2026-10-02 | 补充 v2 本地真实 L3 依赖启动记录：embedding/reranker 实测就绪，隔离 Qdrant collection 建立失败；D/E 与性能矩阵仍不得启动，直到路径错误解决并重新冻结。 |
| 2026-09-23 | 方案同步门禁新增 ECHO-32 的“决赛主线、当前未实现”状态断言，避免材料把实施计划写成已交付能力。 |
| 2026-09-23 | 新增竞赛方案同步门禁：生成器写 `competition-plan-v1.3.sync.json` 记录来源与 Word 正文指纹；`verify_project_plan_sync.py` 校验缓存契约、生成源、DOCX 和旧表述，并由 CI 执行。 |
| 2026-09-22 | 修复 D11：初赛压测 Mock 参数与统一实验基准 16 / 200 对齐；材料生成器同步改用「参数已统一、需留存快照」的表述。 |
| 2026-09-22 | 交付方案的“最短使用路径”改为仓库相对命令优先：脚本自行定位项目根，Compose 与测试入口不再要求用户填写仓库绝对路径；项目外制品目录仍可用绝对环境变量覆盖。 |
| 2026-09-20 | 首次编写。冻结契约：`loadgen` 的 20 个参数及默认值；`-rps = 0` 表示闭环；轨迹模式与随机流量互斥、不设窗口截断、`in_flight` 结构上不可能出现；CSV 的 17 列名与顺序；`baseline` 的两个参数且必须保持「笨」；`tools/documents/` 两个脚本从 `MAAS_GATEWAY_PROJECT_ROOT` 解析绝对路径并校验；`requirements.txt` 钉死 `Pillow==10.4.0` / `python-docx==1.1.2`；工具不 import `internal/*`。 |
| 2026-09-20 | 登记 `tools/structurecheck`（新增，首次编写时尚未存在）：`-root` / `MAAS_GATEWAY_PROJECT_ROOT` 二选一且必须是绝对路径、无兜底、退出码 0/1/2；它守的四件事与 Markdown 链接锚点校验；两条刻意宽松边界（章节序号、围栏代码块）及其理由；`main.go` 的 `modules` 登记表要求新增模块时必须登记；只读，不写任何文件。新增禁止事项 9–11。 |
| 2026-09-22 | `build_project_plan.py` 输出升级为 `competition-plan-v1.1.docx`。方案将 L3 语义缓存、Qdrant、Kafka、Web 管理控制台和额外独立策略明确为后续可选项，校赛主线冻结为已实现的调度、L1/L2 精确缓存、前缀亲和、可观测性与固定轨迹验证；相关差异见 `docs/architecture/2026-09-22-competition-plan-alignment.md`。 |
| 2026-09-22 | 输出升级为 `competition-plan-v1.2.docx`。按赛题评分项重组重要内容预览，补充实际请求数据流、默认成本模型、结果缓存与 Prefix Cache 的边界、最短使用路径、学生团队范围控制及论文方法映射；删除 Gin/Fiber、分布式限流、渐进引流、四种策略和不存在目录等超出现状的表述。 |

2026-10-13 一分钟故障修复验证：每组原始计量与校验完成后停止该组自有网关，释放其空闲上游连接和 Windows 线程，避免占用后续组资源。交互模式在全部计量结束后用同一配置/集合恢复网关，保留面板指标及 API；exit-after-run 不恢复。plan 登记 `release_completed_gateways` 与三组相同的 `upstream_pool`，冻结输入 SHA256 改为流式读取，字节口径不变。`verify_minute.py --config <仓库内配置>` 允许显式探索已有上游连接预算；其进程在验证后全部退出，不覆盖原制品。连接池探索尚未认证，失败仍完整保留。

2026-10-13：loadgen新增 `-dial-concurrency`，默认128，0取同一默认，范围0..4096；只限制同时创建TCP连接，不限制复用或既有4096连接总上限。Run与Trace均生效，manifest登记实际 `http_max_concurrent_dials`，排队拨号尊重取消，计时窗口/TTFT/TPOT/失败样本定义保持。验证器 `--rounds 1..3` 逐轮复用相同冻结输入和独立缓存，偶数轮反转组序，任何一轮失败即报失败，全部自有进程最终清理。

2026-10-13：新增可选 `loadgen -http2`（默认false）使用明文HTTP/2，目标须支持；manifest登记 `unencrypted_http2`。live-demo `--http2/--no-http2` 同时配置三组接入、上游和Mock协议，plan/backend参数记录，所有组一致。`--go-procs 0..64`（0继承环境）、`--connection-warm 0..4096`、`--log-level` 可探索本轮资源；plan记录实际值。HTTP/2的health预热计数是请求数，不承诺相同数量TCP连接；预热位于回放计时之前，各组同数。降低请求告警级别不删除CSV失败、无效输出、命中/指纹检查。源文件SHA256也改为流式读取，摘要字节不变。

2026-10-30：CSV 协议版本 `loadgen_m14_v1` → `loadgen_m14_v2`，**尾部追加**两列 `connection_established_observed` / `connection_established_unix_ns`：记录 TCP 建连完成的墙钟时刻（Unix 纳秒）。实现方式是把该时刻挂在**连接对象**上（拨号成功后立即取），由 `GotConn` 读取**本次实际使用的那条连接**携带的时刻——不挂在 `DialConn` 回调上，因为一次拨号可能服务于另一个请求、连接也可能被复用。用途：与服务端 M11 的 `gateway_accept_return_unix_ns` 配对。既有列的顺序与语义逐字未变（`protocolCSVHeader` 的历史前缀断言仍然成立），缺测留空且观察标记为 false，不以 0 冒充缺测。该列是**跨进程墙钟**，只作辅助代理量，不得当作同进程因果证据。

2026-10-30 复核（口径改述）：`connection_established_unix_ns` 的准确口径是「**客户端 `Dial` 成功返回后的时间戳**」，不是「连接进入内核 accept 队列的时刻」。与之配对得到的量改述为「客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的跨进程墙钟差」，**不得**称为内核队列驻留时间的直接测量，也不得写成严格非负的时长。配对规则与统计口径：按 `request_id` 配对；服务端只在**连接的首个请求**上写 Accept 侧字段，故配对是**连接级**（配对数 ≠ 请求数）；**负差必须保留**（不截断为零、不删除），报告时给出总配对数、正差数、零差数、负差数与有符号分位数；**缺测与测得零值分开**。M14 新增 `tests/tail-opt/pair_accept_window.py`（重算与身份自检）与 `tests/tail-opt/test_accept_pairing.py`（统计回归）。
