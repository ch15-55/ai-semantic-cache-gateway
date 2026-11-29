# 接口文档 · M13 仿真后端

## 双轨输出

`-reasoning-tokens 0` 为默认值。指定正数后，每次流式响应在正文前按模拟解码节奏逐帧发送指定数量的 `delta.reasoning_content`。非流式使用 `message.reasoning_content`。`usage.completion_tokens_details.reasoning_tokens` 记录思考 token 数，`completion_tokens` 包含这部分模拟工作量。`-reasoning-tokens 16` 可复现 v3-4 双轨联调。

`POST /admin/fault` 复用现有配置更新和参数校验。例如 `POST /admin/fault?baseLatencyMs=4000` 注入 4 秒基础时延。恢复可将同一参数设回该场景的冻结值。

2026-11-02 main 集成兼容：保留原 -rng-seed 的校验和默认播种逻辑；显式提供 -seed 时，在 -rng-seed 校验通过后使用 -seed（包括 0/负值），与两个参数的出现顺序无关，并同步 PRNG 与状态中的 seed/rng_seed。省略 -seed 时旧行为不变，所有原容量及延迟参数默认值保持。

## 职责与边界

一个**可参数化的 vLLM 风格仿真服务**，用于在没有大规模真机的情况下检查网关的协议处理、调度与保护逻辑。其延迟曲线和容量模型是显式实验假设，未经目标引擎实测标定前，不代表真实推理后端行为。

它不运行真实模型，也不声称精确复现任一真实引擎。当前实现可按参数构造以下受控情形：

| 模拟的能力 | 对应参数 |
| --- | --- |
| 节点快慢不一 | `-base-latency-ms`、`-tpot-ms`（逐节点配置） |
| 负载升高后排队恶化 | `-queue-threshold`、`-queue-slope-ms`、`-max-queue-delay-ms` |
| 节点随机报错 / 过载 | `-error-rate`、`-error-status`、`-overload-rate` |
| 节点宕机与恢复 | `-down` 启动参数，或运行时 `/admin/down`、`/admin/up` |

**关键设计**：它同时暴露 `/health` 与 `/metrics`，部分指标名与 vLLM 保持一致，便于检查网关协议和采集链路。指标名称相同不意味着延迟模型已被校准，也不能单独证明仿真结论可迁移到真机。

| 路径 | 允许读写 |
| --- | --- |
| `services/mock-backend/main.go` | ✅ 本模块 |
| `services/mock-backend/request_limits.go` | ✅ 本模块：请求入口边界与运行期配置快照/验证 |
| `services/mock-backend/answer_fixture.go` | ✅ 本模块：可选的完整请求答案 fixture、严格解析与输出工作单位映射 |
| `services/mock-backend/*_test.go` | ✅ 本模块（单测跟随被测模块） |
| `services/mock-backend/shared-gpu/` | ✅ 本模块：独立共享 GPU 仿真命令与定向测试 |
| `services/mock-backend/profiles/` | ✅ 本模块：模型结构证据、估算器及可复算资源 profile |
| `internal/collector/adapter.go` | ❌ **契约对端**：Mock 产出的指标格式必须能被 M5 的 adapter 解析 |
| `tests/`、`deploy/`、`README.md` | ❌ 调用方（启动参数与口径在这里，但不由本模块维护） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 同节点 Prefill 与 Decode 干扰

`-pd-role` 默认空。配置为 `prefill` 时接受一 Token 非流式远程 Decode 请求，模拟 Prefill 并按原设置填充前缀缓存及发射 KV 事件。返回的 `kv_transfer_params` 包含 `remote_engine_id`、`kv_session_id`、`prefill_wall_ms` 和 `prefill_tokens`。Mock 使用模型、消息和请求 ID 核验交接对象。

`decode` 接受交接和单阶段请求。交接成功后等待 `-kv-handoff-ms` 所设时长（默认 3 ms），进入流式或 JSON 生成。单阶段输入低于 1024 个 Mock 估算 Token 时，使用独立轻量 Prefill 路径。较重的单阶段回退仍计入节点内干扰。 `both` 支持两种角色并保留共享干扰模型。阶段日志记录交接 ID、阶段角色和传输模拟用时。

`-pd-interference-slope` 默认 0。启用时按同节点每 4096 单位在途 Prefill 工作量线性增加 Decode 步时延。每步采样一次，按 `-pd-interference-max-multiple` 封顶。该参数为 0 时使用上限 3。Mock 前缀命中会按建模的 Prefill 缩短比例折减工作量。排队阶段单独计量。

`mock_request_stages` 与可选 `mock_diagnostic` 的 `decode_wall_tpot_ms` 采用实测 Decode 墙钟时长除以已生成的 Mock 工作单位。阶段日志另记受影响的步数和请求的附加等待量。

### 可选配置真值对照（2026-11-16）

`-answer-fixture <json>` 默认关闭。启用后，启动时加载 `{"schema":"routecache-mock-answers-v1","entries":[{"request":{完整聊天请求},"answer":"独立核验的答案"}]}`。调用方负责提供答案来源与独立 oracle；Mock 不推导真值、不识别题型标签，也不向网关传递预期答案。相对文件路径必须基于绝对环境变量 `MAAS_GATEWAY_PROJECT_ROOT` 解析；不依赖当前工作目录。

请求身份为严格解析后的完整 JSON 的 SHA256，仅剔除顶层传输字段 `stream`、`stream_options`。对象键顺序不影响身份；模型、完整消息、未知参数、参数缺省、数组顺序和数字原始写法均保留。拒绝重复键、无效 UTF-8、Unicode 替换字符和多个 JSON 值。fixture 拒绝未知 schema 字段、空答案、重复请求身份及超出 `-answer-fixture-max-bytes` 的文件；大小默认 64 MiB，必须为正且有界。

未登记请求默认返回 HTTP 422，阶段状态 `answer_fixture_unmatched`，不进入模拟队列与生成。显式 `-answer-fixture-miss legacy` 才允许回退原问句回显，供另行标记的预热使用；任何依赖 fixture 的测量都必须核验全部回源请求已匹配。身份解析失败返回 HTTP 400。阶段日志仅追加 `answer_fixture_matched`、`answer_fixture_sha256`、`answer_fixture_request_sha256`，不写答案、题型或提示词。

匹配答案按 Unicode 字符边界分成原配置的 N 个模拟输出单位；不足 N 个字符时在末尾补空格，超过 N 个字符时分块。保留原 queue、prefill、逐单位 decode、取消、usage 和每 8 单位聚合一次 SSE 的行为；128 单位仍执行 128 次 decode，产生 16 个正文事件。完整答案及补齐空格均属于响应正文，独立 oracle 应明确采用逐字节核验或仅剔除规定的尾部空格。模拟单位不是 tokenizer token，新的正文长度与传输开销必须实测。该选项是独立实验协议，不得与旧回显 Mock 成绩合并，也不证明真实模型质量或速度。

### 共享 GPU 资源模式（2026-11-11）

独立入口 `go run ./services/mock-backend/shared-gpu -profile <json> -mode check|plan|serve`，默认只检查。它有独立的 Go 包，不改变旧 `mock-backend` 的入口、延迟公式和容量默认值。

`shared-gpu-mock-v1` profile 声明物理 GPU、逻辑副本的归属、每副本权重/运行时/缓存预算、上下文和序列上限、KV 字节/输入单位、每序列 recurrent 状态及 iteration timing cells。每个物理 GPU 一个资源仲裁循环，同卡副本按 round-robin 交替执行各自 batch；不同卡可并行。副本不共享权重、continuous batch 或缓存池。同卡分时是明确近似，不是对 CUDA scheduler 的实测复现。

请求经过排队、按块 prefill、逐步 decode；第一步 decode 完成后发送首个正文，默认每模拟工作单位一个正文 SSE。上下文增长占用副本的 KV 预算，混合注意力还占 recurrent 状态；取消和终止释放资源。容量不足时的等待/重算由状态机决定，延迟不再由 `inflight/32` 或每百输入固定增加 30ms 产生。

`calibration_status` 分为 `measured`、`estimated`、`unmeasured` 和仅测试用 `synthetic-test-only`。时序 cell 的轴为本次 batch 的 prefill 单位、decode 序列数和参与上下文总量，使用最小覆盖桶，不在覆盖外推时延。证据引用相对 profile 目录的文件并核对 SHA256。`estimated` 必须显式 `-allow-estimated` 才能启动；状态与响应保留估算标记。`unmeasured` 和测试曲线不能经 CLI 当作正常服务运行。估算源文件即使通过 SHA 检查，也不构成 GPU 实测证据。

四个副本分别提供 `/v1/chat/completions`、`/health`、`/metrics`、`/admin/status`。`model_name` 标签来自 `profile.model.id`；vLLM 兼容指标从实际队列、上下文资源账和模拟 GPU busy 时间窗生成。接收 `mock_input_units` 可显式给出仿真工作量；省略时采用旧文本长度估计器，不声称真实 tokenizer。`usage.completion_tokens` 是模拟工作单位。估算 profile 的任何 TTFT、TPOT 或吞吐结论只适用于该估算模型。

目标 profile `services/mock-backend/profiles/qwen38-27b-2xa100-int4.json` 为两个 80GB A100、每卡两个 Qwen3.8-27B INT4 副本，总并发 64 由压测客户端控制。它使用已公开模型结构、量化文件体积和 A100 理论资源上限，并单独声明效率、内存余量与调度假设；当前等级为 **estimated**。模型、精度、KV/recurrent dtype、公式、证据与复算命令见 `services/mock-backend/profiles/MODEL.md` 和独立入口 README。

### 独立 Mock 演示任务选项（0.3.0）

新增 `-deterministic-request-seed`，默认 false。关闭时继续使用原共享 PRNG、原条件采样次序及全部延迟/容量默认值。显式开启时，用实际 seed、`encoding/json` 对已解析 `messages` 的确定性编码及用途 `error/overload/unavailable/queue/tokens` 分别求 SHA256，前 8 字节 little-endian 派生各用途的 PRNG。相同 NEW 输入的输出工作量和受控失败选择不受其他请求被缓存跳过或排队分支影响；`max_tokens` 仍按原规则截断。该选项只供明确的独立演示任务，不改变历史正式协议。时序、在途、容量与调度仍实测，不承诺同耗时或性能达标。

`/admin/status` 与 `/admin/config` 增加 `deterministic_request_seed`、`deterministic_request_profile`（开启为 `seed-messages-sha256-v1`，关闭为 `legacy-rng`）。仅开启该选项时，响应 `X-Request-Id` 回传来值，缺失则生成本请求随机 ID；阶段记录使用同 ID。它支持直连 Mock 的真实关联，不生成网关 backend_id 或队列数据。

新增任务级 `-unavailable-rate`，默认 0，受控返回 HTTP 503，实际值在 status/config 的 `unavailable_rate`。非零时取值 0–1 且与 error/overload 率之和不得超过 1；0 不增加随机抽样。依次通过原 error-rate（默认状态 500）、overload-rate（429）后才检查 unavailable-rate，所以实际边际比例不直接等于配置值。阶段状态为 `injected_503`，不增加 `rejected` 容量拒绝计数；真实容量耗尽继续使用 `capacity_rejected`，真实 queue 继续来自原在途等待模型。独立演示管理层统一验证三率范围及和，不混淆受控注入与真实容量证据。

2026-10-31：新增可选 `-rng-seed`（`int64`，默认 `0`）。`0` 继续在进程启动时以 `time.Now().UnixNano()` 播种；正数直接播种现有 `math/rand` PRNG，负数启动失败。启动日志与 `/admin/status.rng_seed` 保存实际有效种子，默认模式也不把实际种子写成 `0`。种子仅在启动时选择，`/admin/reset` 不重播种。此开关只固定可控制的复现变量，不改变 `randInt`/`randFloat`、20..80 默认输出分布、队列抖动、延迟曲线、容量、前缀或输出构造，不是优化开关。

相同种子只保证相同 PRNG 调用顺序下的取数序列。输出长度仍由随机抽取并受请求 `max_tokens` 上限约束，不由输入或 request ID 确定。路由、并发顺序、缓存跳过和队列抖动调用会改变每请求的取数归属，因此相同种子**不保证 D/G/O 对应请求具有相同输出长度或 body**。正式实验须在看到 O 结果前冻结每轮每节点的 seed，D/G/O 同轮使用相应节点的同一 seed 与同一新二进制，并保留实际 usage/分布和完整输出；不得挑 seed 追分，旧二进制与旧轮次不追认使用本开关。

2026-10-14：新增 `-http2-max-streams` 非负整数，默认0使用Go默认；正数只设置每条HTTP/2连接流上限，实际值见 `/admin/status.http2_max_concurrent_streams`。不改变服务延迟、排队/批处理曲线、逐单位输出与 Flush。

### 指标口径：Mock 延迟的分位数与单位边界（2026-10-30 登记）

**Mock 请求延迟可以统计 P99。** 分位数是 Mock 仿真协议下的**有效观测量**，不是
「Mock 测不出分位数」。口径固定如下：

| 量 | 口径 | 单位 |
| --- | --- | --- |
| TTFT | 客户端收到**首个非空正文**的时刻（首字节另报，不与 TTFT 混用） | 毫秒 |
| TPOT | 同一请求内首末正文窗口 ÷（输出单位数 − 1）；分母与 `usage.completion_tokens` 一致 | **毫秒 / Mock 输出工作单位** |
| Mock decode 墙钟 | Mock 自身 decode 循环的实测墙钟 | 毫秒 / Mock 输出工作单位 |
| 分位数算法 | 仓库统一的**最近秩**（nearest-rank） | — |

**结论边界**：分位数结论**只适用于该仿真协议**（后端参数、轨迹、负载档位、请求
组成、缓存初始状态）。其中任一项改变，结论须重新测量，不得沿用旧数字，也不得
覆盖其他协议下的历史基线。

**单位必须区分的三件事**：

1. **Mock 输出工作单位**（`mock_output_work_unit`）：Mock 自己的生成步计数，是
   Mock TPOT 的分母。它**不是** tokenizer token。
2. **SSE 内容事件**：一次可见正文推送，可能聚合多个工作单位（Mock 的首个正文前
   会先走若干步）。事件数与工作单位数**不是**同一个量。
3. **真实模型 token**：真实推理引擎的计数口径（llama.cpp 用 `predicted_n`，官方
   decode step 定义为 N−1）。**不得**与前两者互换或合并比较。

因此：**Mock 的 TPOT 只能表述为「毫秒 / Mock 输出工作单位」上的 TPOT**，不能称为
「真实模型 token 性能」；同时**不得**把「Mock 耗时不能统计 P99」当作免责理由——
能统计，只是单位与协议受限。**缓存回放（HIT / MERGED）不计入生成 TPOT**，
缓存交付更快**不等于** decode 加速，两件事必须分开陈述。

### 可选在线阶段遥测（登记需求，2026-10-02）

新增 `-stage-timing-header`（默认 `false`）研究开关。打开后，在已完成 queue 与 prefill、尚未写出首个 SSE/JSON 响应字节时，附加 `X-Mock-Stage-Timing: contract=mock_stage_v1;queue_ms=<实际墙钟毫秒>;prefill_ms=<实际墙钟毫秒>`。queue/prefill 为各自阶段实际 `time.Since` 墙钟测量值，基于 Mock 请求内的单调时钟。完整生成成功才可用于调度校准；异常/取消/不完整请求即使曾发送头也不得训练。头不含场景名、seed、profile、阈值或未来 trace；默认关闭，不改延迟公式、资源参数或响应 body。M11 收到头后只以 M6 输入估算 token 数归一 Prefill，校准后续请求。

### 命令行参数

| 参数 | 默认值 | 语义 |
| --- | --- | --- |
| `-addr` | `127.0.0.1:9001` | 监听地址 |
| `-max-request-body-bytes` | `16777216`（16 MiB） | 必须大于 0；聊天请求在 JSON 解码前限制读取字节数，超限返回 413；空白尾部同样计入上限 |
| `-request-read-timeout` | `30s` | 必须大于 0；请求体读取时限，慢上传返回 408；读完后清除读取 deadline，不限制 prefill、decode 或 SSE 输出时长 |
| `-answer-fixture` | 空（关闭） | 显式完整请求答案文件，见「可选配置真值对照」 |
| `-answer-fixture-max-bytes` | `67108864`（64 MiB） | fixture 最大读取字节数，必须为正且有界 |
| `-answer-fixture-miss` | `reject` | `reject` 返回 422；显式 `legacy` 回退原回显，并保留未匹配记录 |
| `-node-id` | `mock-1` | 节点标识，写入日志与指标标签 |
| `-model-name` | `mock` | **写入 `vllm:*` 指标 `model_name` 标签的模型名**。默认值与历史标签值一致；需与配置里的 `backend_model` 对齐才能被 M5 的默认过滤口径采到（见下文「标签对齐」） |
| `-base-latency-ms` | 120 | prefill 基础系数，不等于最终 TTFT。当前规则为 `base + floor(estimated_prompt_tokens/100) * base/4`，再应用前缀命中系数；实际 TTFT 还包含 queue、首个正文事件的 decode 步和传输等待。长输入实验必须测量首个可见正文的 TTFT。 |
| `-tpot-ms` | 8 | 每个输出 Token 的耗时 |
| `-tpot-duration` | `0s` | 可选精确等待时间（如 `3.1ms`）；正值覆盖 `-tpot-ms`，0 保留原设置，负值启动失败。实际墙钟 TPOT 仍须测量，不能直接把配置值当成绩。`/admin/status` 与 `/admin/config` 的新增 `tpot_duration_ns` 返回当前精确配置；原 `tpot_ms` 保留整数毫秒语义。在线修改 `tpotMs` 仍按原整数规则覆盖当前值。 |
| `-tokens-min` / `-tokens-max` | 20 / 80 | 每次生成的 Token 数范围 |
| `-rng-seed` | 0 | `int64`；0 保持启动时间播种，正数播种现有 PRNG，负数启动失败；`/admin/status.rng_seed` 与启动日志记录实际有效种子。相同 seed 不保证每请求输出长度相同 |
| `-error-rate` | 0 | 返回错误状态码的概率（0~1） |
| `-error-status` | 500 | `error-rate` 命中时返回的状态码。**503 用于验证跨节点重试，500 用于验证熔断与错误率** |
| `-overload-rate` | 0 | 返回 429 的概率（0~1） |
| `-queue-threshold` | **16** | 并发超过该值后开始出现排队延迟 |
| `-queue-slope-ms` | 40 | 每超出一个并发增加的排队延迟 |
| `-max-queue-delay-ms` | 1500 | 排队延迟上限。真实引擎不会无界排队 |
| `-max-inflight` | **200** | 并发硬上限，超过返回 503，附 `Retry-After: 1` 和 `error.code=backend_overloaded`（模拟 KV 缓存耗尽后的拒绝） |
| `-tpot-batch-threshold` | 6 | 在途超过该值后 TPOT 随批大小上升（0 关闭该效应） |
| `-tpot-batch-slope` | 0.08 | 每超出一个在途，TPOT 相对增加的比例 |
| `-tpot-max-multiple` | 4.0 | TPOT 最大放大倍数 |
| `-tpot-batch-profile` | `legacy` | 选用具名敏感性曲线；支持 `none`、`weak`、`legacy`、`alternative-knee` |
| `-prefix-cache-capacity` | 64 | 单实例可记住的前缀数量（**0 关闭前缀缓存，用于消融**） |
| `-prefix-cache-hit-factor` | 0.25 | 命中前缀缓存后 prefill 延迟的保留比例 |
| `-kv-pool-tokens` | 65536 | KV 池容量（token），`vllm:kv_cache_usage_perc` 的分母。**只影响指标读数，不影响延迟** |
| `-kv-tokens-per-req` | 512 | 每个在途请求占用的上下文 token 估算值，`vllm:kv_cache_usage_perc` 的分子。**只影响指标读数，不影响延迟** |
| `-down` | false | 启动时即处于下线状态（用于故障演练） |
| `-diagnostic-timings` | false | 请求完整生成后，在最终响应事件增加 Mock 专用实测字段 `mock_diagnostic`；字段单位固定为 `mock_output_work_unit`，默认不改变响应契约 |
| `-stage-timing-header` | false | 可选响应头 `X-Mock-Stage-Timing` 回传 queue/prefill 实测墙钟毫秒；不写入 body，不改变延迟与资源参数 |

**Mock 输出长度语义**：`completion_tokens` 是 Mock 声明的模拟输出 Token 单位数，不是真实 tokenizer 计数。流式响应对每个模拟输出 Token 执行一次模拟 decode step；每个 SSE content event 可以汇总多个 decode step，事件数不代表 token 数。usage 中的 `completion_tokens` 等于本次模拟输出 Token 数。非流式响应同样以该数量生成模拟输出单位并报告 usage。

**诊断请求阶段记录**：每个已解析且通过基础请求校验的推理请求会向标准输出写一个 `mock_request_stages` JSON 记录，使用上游传入的 `X-Request-Id` 关联网关日志和 loadgen CSV。字段记录 Mock 收到请求后的排队规则值、实际排队墙钟时间、prefill 规则值与墙钟时间、首个可见内容写出、decode 起止与墙钟时间、decode sleep 累计、完成状态、实际执行的 `mock_output_work_unit` 数，以及当时生效的 queue/batching profile 参数。所有 elapsed 值以 Mock 接收时刻为同一进程内单调计时起点；不得与网关或客户端绝对时钟相减。日志不含请求正文。它是诊断日志，不改变 HTTP 响应或延迟模型。错误、取消和不完整响应以不同 `status` 留痕；只有已执行的模拟 decode step 计入 `output_work_units`。

启用 `-diagnostic-timings` 时，完整响应额外包含 `mock_diagnostic: {contract:"mock_decode_v1", generation_complete:true, decode_wall_ms, output_work_units, output_work_unit:"mock_output_work_unit"}`。`decode_wall_ms` 是本次请求完成后的实际墙钟测量（Mock decode 循环起至生成阶段完成），不是 `-tpot-ms` 配置值；它只在完整生成成功时出现。该独立字段绝不借用 llama.cpp 的 `timings` / `predicted_*` 字段名。Mock 循环对 N 个工作单位执行 N 个生成步骤，测量窗口包含首个步骤，因此 Mock TPOT 使用 `decode_wall_ms/N`；llama.cpp 的输出 Token 与 decode step 定义不同，仍按官方 N−1 分母处理。输出单位数来自已完成的模拟生成工作单位，必须与 Mock usage 中的 `completion_tokens` 一致。诊断字段不进入默认 Mock HTTP 响应，也不改变排队、prefill、batching、SSE 聚合或输出规律。

**批量敏感性 profile**（这些数字是明确的实验条件，不是对真实推理后端的测量或校准）：

| Profile | Knee / threshold | 每超一并发的相对 slope | 最大倍率 | 备注 |
|---|---:|---:|---:|---|
| `none` | 0 | 0 | 0 | 关闭批量惩罚 |
| `weak` | 6 | 0.02 | 2.0 | 较弱惩罚条件 |
| `legacy` | 6 | 0.08 | 4.0 | 保留旧默认值 |
| `alternative-knee` | 12 | 0.04 | 2.5 | 更晚 knee 与较低饱和倍率 |

profile 数值可由 `-tpot-batch-threshold`、`-tpot-batch-slope`、`-tpot-max-multiple` 显式覆盖；实际生效 profile 与全部数值会出现在启动日志、`/admin/status`、`/admin/config`。只要值组合不等于预设之一，profile 标记为 `custom`。模型使用全请求 inflight，覆盖 admission、queue、prefill 和 response/decode；它不是 decode-only batch size。正式敏感性实验必须完整记录实际生效值。

`-queue-threshold` 与 `-max-inflight` 是决定「速率—延迟」曲线拐点的参数；仓库统一采用 **16 / 200**：

| 位置 | `queue-threshold` | `max-inflight` | 与 README 是否一致 |
| --- | --- | --- | --- |
| **代码默认值**（本模块） | 16 | 200 | ✅ |
| `README.md` 推荐启动命令 | 16 | 200 | — （基准） |
| `deploy/docker-compose.yml`（mock-a / mock-b / mock-slow） | 16 | 200 | ✅ |
| `deploy/start.ps1` / `start.sh` | 16 | 200 | ✅ |
| `tests/preliminary-benchmark.ps1` | 16 | 200 | ✅ |

不同入口仍须在同一实验中使用相同的其余曲线参数，并在报告中记录实际启动参数。

### HTTP 接口

附加选项 `-seed <int64>` 与 `-version`：显式 seed（包括 0）初始化本实例随机源；省略仍采用时间 seed。`GET /admin/status` 提供实际 `seed` 与程序 `version`，status/config 都提供实际 `overload_rate` 便于核对 429 注入参数。seed 仅控制随机源，不保证并发调度、请求到达次序和耗时相同；不得以 seed 相同声明两轮严格配对。

| 方法与路径 | 用途 | 备注 |
| --- | --- | --- |
| `POST /v1/chat/completions` | 推理（OpenAI 兼容） | 支持 `stream` |
| `GET /health` | 健康检查 | `-down` 时返回非 2xx |
| `GET /metrics` | Prometheus 指标 | 与 vLLM 同名 |
| `GET /admin/status` | 查看当前状态 | 含生效参数与统计 |
| `POST /admin/down` | 下线该节点 | 故障演练 |
| `POST /admin/up` | 上线该节点 | — |
| `POST /admin/reset` | 复位统计与计数 | 见下 |
| `POST /admin/config` | 运行时改参数 | 见下 |

### 暴露的 Prometheus 指标

指标名与 vLLM 保持一致，M5 的 `VLLMAdapter` 直接解析它们（`model_name` 标签参与过滤）：

| 指标名 | 类型 | 被 M5 映射为 |
| --- | --- | --- |
| `vllm:num_requests_running{model_name=...}` | gauge | `BackendMetrics.Running`（= 当前在途总数，**含正在排队的请求**） |
| `vllm:num_requests_waiting{model_name=...}` | gauge | `BackendMetrics.Waiting` + `BackendMetrics.DecodeQueue`（**真实排队数**，见下） |
| `vllm:gpu_cache_usage_perc{model_name=...}` | gauge | `BackendMetrics.GPUUsage`（**0~1**，注意与 D7 的指标名语义区分） |
| `vllm:kv_cache_usage_perc{model_name=...}` | gauge | `BackendMetrics.KVCacheUsage`（**0~1**，随在途请求数上升） |
| `vllm:num_decoding_tokens{model_name=...}` | gauge | `BackendMetrics.DecodingTokens`（见下方命名说明） |
| `vllm:prefix_cache_hits_total` / `vllm:prefix_cache_queries_total` | counter | `BackendMetrics.PrefixCachedTokens` 系列 |
| `vllm:gpu_prefix_cache_hit_rate` | gauge | — |

**契约约束**：改动这些指标名会打断 M5 的解析（`VLLMAdapter` 只认 `vllm:` 前缀的指标名）。若后端换引擎（例如 llama.cpp），M5 会自动或按配置切到 `LlamaCppAdapter`（认 `llamacpp:` 前缀）。

### 标签对齐：`model_name` 必须能被采集侧命中

M5 的**默认口径**是按 `model_name = 实例的 backend_model` 精确过滤样本。
Mock 的默认标签值是 `mock`，而 `config/config.dev.yaml` 里那个模型配的是
`backend_model: qwen2.5-14b-instruct` —— **两者对不上时每一条样本都会被筛掉**，
且是完全静默的：`/metrics` 有内容，看不出网关侧一无所获。

实测后果（改动前）：访问日志 `metrics_scrape_failed` 87 次/轮、成功记录 0 次；
`/metrics` 上 `routecache_instance_{gpu_usage,kv_cache_usage,decode_queue_depth,decoding_tokens}`
四个 gauge 一个都不出现；路由成本模型里 gpu（权重最大的一项）、queue、decode_queue
全部退化成"不确定"（0.5）——**等于第一大权重项从未生效**。

两条修法（任选其一，都被回归测试锁住）：

| 做法 | 适用 |
| --- | --- |
| 启动 Mock 时加 `-model-name qwen2.5-14b-instruct`（与配置里的 `backend_model` 对齐） | 希望保持采集侧默认口径、不动配置 |
| 在配置里写 `collector.metrics_label_filters: ["model_name=mock"]` | 后端标签无法改动（真机第三方引擎）时的通用做法 |

### `num_requests_waiting` 的语义（真实排队数，不是常量 0）

该 gauge 以前被硬编码为 `0`。后果不是"少一个数字"：网关的 `QueueDepth` 与
`DecodeQueue` 两路信号都会拿到一个**已知的 0**，最拥堵的节点在调度器眼里队列最短
——比"未知"更危险，因为未知至少会被按不确定（0.5）处理。

现在它等于**此刻正处在排队等待阶段的请求数**：并发超过 `-queue-threshold` 的请求，
在被加上排队延迟的那段时间里计入一次。请求路径的改动只是把
`time.Sleep(prefill+queue)` 拆成 `time.Sleep(queue)` + `time.Sleep(prefill)`——
**总时长不变**（同两个 Duration 之和），延迟特性不受影响。

⚠️ 语义注意：排队中的请求**同时也计入 `num_requests_running`**（running 是"在途总数"），
两者不是互斥集合，网关侧不要把二者相加当成总负载。

### `kv_cache_usage_perc` 与 `num_decoding_tokens` 的建模

| 指标 | 计算 | 说明 |
| --- | --- | --- |
| `vllm:kv_cache_usage_perc` | `在途请求数 × -kv-tokens-per-req ÷ -kv-pool-tokens`，上限 0.99 | 按 **token 容量**算，回答"KV 还能装多少上下文"；与 `gpu_cache_usage_perc`（并发/32 的算力水位代理）数值不同，才有独立信息量 |
| `vllm:num_decoding_tokens` | 在途请求**尚未产出**的输出 Token 总数（进入 decode 阶段时累加、返回时释放） | 代表 decode 批次上还压着的工作量，不是累计值也不是每秒值 |

**命名说明（不得含糊）**：`vllm:num_decoding_tokens` **不是官方 vLLM 的既有指标**
（真实 vLLM 与 llama.cpp b11050 都不暴露"当前正在生成的 Token 总数"，
见 `collector.md` 的 decode 字段表）。Mock 暴露它，是为了让 M5 → M4 → M7 的
`decode_tokens` 管道**在本地能被端到端验证**；真机上该字段仍是无效位，调度按
"不确定"处理，绝不会被 0 冒充成"没有在生成的 Token"。

上述新增量**都不参与任何延迟计算**：改 `-kv-pool-tokens` / `-kv-tokens-per-req`
不会改变 Mock 的速率—延迟特性，`-base-latency-ms` / `-tpot-ms` /
`-queue-threshold` / `-queue-slope-ms` / `-max-inflight` 的语义与默认值一律未动。

### `/admin/config` 支持在线修改的参数

2026-11-11：每次请求必须只含一个 JSON 值，拼接第二个值或尾随非空白内容返回 400；读取上限与读取时限在业务字段校验、容量计数和模拟计算之前生效。默认监听仍为 `127.0.0.1:9001`，这些边界不替代部署侧的访问隔离。

| 参数 | 说明 |
| --- | --- |
| `errorRate` | 错误率（0~1） |
| `errorStatus` | 错误状态码（限 400~599） |
| `baseLatencyMs` | 首 Token 时延 |
| `tpotMs` | 每 Token 耗时 |
| `queueThreshold` | 排队阈值 |

管理更新先验证所有提供的字段，再在短写锁内一次提交，失败返回 400 且所有字段保持原值。错误概率必须有限且位于 `[0,1]`，与既有 overload/unavailable 概率之和不得超过 1；状态码为 400–599；时延与队列阈值非负，毫秒值不得溢出 `time.Duration`。无法解析的值同样拒绝。启动参数采用相同概率及运行期字段边界，旧参数默认值不变。

请求、状态查询和逐步 decode 通过短读锁取得运行期配置快照；锁不会跨越等待、生成、网络写入或 SSE Flush。每个请求固定本次注入、queue 和 prefill 配置，流式 decode 仍在每步取当前 TPOT。`/admin/status` 与 `/admin/config` 增加 `max_request_body_bytes` 和 `request_read_timeout_ms`，用于记录实际入口边界。

**返回值包含全部与曲线形状相关的参数**（`queue_threshold`、`max_inflight`、`queue_slope_ms`、`tpot_batch_*`、`prefix_cache_*`、`tokens_*` 等），而不只是可在线修改的那几个。

为什么必须全暴露：**负载扫描的每一点都必须来自同一套后端参数**，否则「速率—延迟」曲线上的各个点根本不可比。决定拐点位置的 `queue_threshold` / `max_inflight` / `queue_slope` 都是启动参数，报告必须一并记录。

### `/admin/reset` 的语义与安全约束

**它同时清空前缀缓存本身，而不只是统计。**

为什么必须清缓存：消融实验要在「亲和开 / 亲和关」两个面之间比较命中率。若不清 KV，第二个面开局就白捡了第一个面预热过的前缀，命中率虚高，两个面不再是独立样本——**正是这类残留状态在过去几轮里多次伪造出「某个机制有效/无效」的结论**。

**安全约束**：**只允许在无在途请求时复位**。若有请求正在处理，强行把 `inflight` 清零会让请求结束时的递减把计数变成负数，而负数会让排队延迟计算出错（表现为「越忙越快」）。有在途请求时返回 **409** 并说明原因。

`/admin/reset` 复位的计数：`completed`、`failed`、`rejected`、`cacheHits`、`prefixQueries`，以及前缀缓存本身。

### 副作用

| 行为 | 说明 |
| --- | --- |
| `-down` / `/admin/down` | 只影响本进程的状态位，不影响真实网络 |
| `/admin/reset` | 清空统计与前缀缓存。**有在途请求时拒绝执行** |
| 网络 | 不主动外联，只监听 |
| 状态 | 全部在内存，重启即清零 |

## 禁止事项

1. **不得为 Mock 引入「只有 Mock 会用到」的分支到网关侧代码。** 仿真结论可迁移的前提是「Mock 与真机共用同一条代码路径」。若发现网关里出现了 `if isMock`，说明 Mock 的仿真度不够，应该改 Mock 而不是加特例。
2. **不得改 `vllm:*` 指标名。** M5 的 `VLLMAdapter` 依赖它。
3. **不得去掉 `/admin/reset` 的在途检查。** 会让并发计数变负，进而让排队模型算出「越忙越快」。
4. **不得只清统计而不清前缀缓存。** 会让消融实验的两个面互相污染。
5. **不得把 `-queue-threshold` / `-max-inflight` 的代码默认值单独改了却不通知 M14/M15/M16。** 这正是 D11 的教训：改一处默认值会让其他调用方的曲线悄悄失配。
6. **不得让 Mock 的行为依赖真实模型或网络。** 它是可离线运行的纯仿真。
7. **不得把 `/admin/config` 的返回值裁剪成「只返回可改项」。** 见上文理由。

越界时应怎么办：需要模拟一类新的真机问题（例如「显存不足导致请求被拒」）→ 这是 M13 单模块改动，在本文档「变更记录」登记即可。**但若新行为会改变速率—延迟曲线的形状**（新增容量约束），必须同步更新 D11 相关的四处参数口径，否则会再造一个「曲线不可比」的问题。

## KV 事件流

`-kv-events` 默认关闭。开启后可通过 `GET /admin/kv-events` 订阅 SSE。省略 `-prefix-cache-block-runes` 时采用 512 runes。连接时读取一份驻留快照，后续事件来自实际 LRU 新写入、驱逐和 `/admin/reset`。空闲时每秒发送心跳。队列积压超限会断开订阅端，重连时恢复最新快照。

`/admin/status` 的 `kv_events` 提供真实变更次数、驱逐块数、驻留块数和订阅端数。Mock `mock_request_stages` 日志按请求提供 `prefix_block_queries`、有命中时的 `prefix_block_hits` 以及实测 `prefill_wall_ms`。

## 变更记录

2026-11-24：当 `-queue-threshold > 32` 时，`/metrics` 中 `vllm:gpu_cache_usage_perc` 分母按 `max(maxInflight, queueThreshold*1.5)` 缩放（上限仍为 `0.95`），避免高并发仿真（如 `125/副本`）在阈值内即过早触顶；`queueThreshold <= 32` 保持原 `inflight/32.0` 不变。

2026-11-22：并发硬上限拒绝的 503 增加 `error.code=backend_overloaded`，供网关识别容量拒绝。

2026-11-16：新增默认关闭的完整请求答案 fixture，严格身份解析、未登记请求拒绝与可选显式回退、脱敏关联摘要和定向回归。保留原模拟 decode 工作量、SSE 聚合及延迟/容量默认值；新正文协议必须独立冻结和核验，不追认历史性能或语义正确性。

2026-11-11：为旧单实例 Mock 增加可调 16 MiB 请求上限、30s 读取时限与单 JSON 校验；管理配置验证后原子更新并用短快照同步读取，拒绝非有限概率、越界状态码、负值及 Duration 溢出。新增请求边界、真实 TCP 慢上传、读取时限不截断生成、无部分提交与并发读写回归。原 seed、延迟公式、queue-threshold/max-inflight 及模拟曲线默认值保持。

2026-11-11：新增可选共享 GPU 仿真命令、profile schema、证据及估算门禁。原单实例 Mock 默认行为和旧实验结果保持各自口径；新模式的 GPU 资源预算、分时调度及硬件效率是显式模型假设，不能标成 A100 真机测量。

2026-10-14：新增可选 HTTP/2 单连接流上限及实际状态字段，未更改Mock服务曲线或输出/Flush次数。

| 日期 | 变更 |
| --- | --- |
| 2026-11-28 | v3-3 增加独立 Prefill、Decode 角色及模拟 KV 交接。 |
| 2026-11-02 | 版本 0.3.0；新增默认关闭的任务级请求确定性随机选项、关联响应 ID 和默认 0 的受控 503 注入，保留旧共享 PRNG 与默认曲线。新增回归源码，执行结果以同候选隔离 CI 为准。 |
| 2026-10-31 | 新增默认0兼容时间播种的 `-rng-seed` 与实际有效种子状态/启动日志；保留全部随机分布及物理曲线，明确跨 D/G/O 不保证每请求同长度，禁止事后挑 seed。 |
| 2026-10-30 | 登记 Mock 指标口径：Mock 请求延迟**可以**统计 P50/P95/P99（最近秩）；TTFT 为客户端首个非空正文，TPOT 为首末正文窗口 ÷（输出单位数 − 1）；结论只适用于对应仿真协议。明确区分 **Mock 输出工作单位 / SSE 内容事件 / 真实 tokenizer token** 三者，Mock TPOT 只能表述为「毫秒 / Mock 输出工作单位」，缓存回放不计入生成 TPOT。**未改任何 Mock 运行行为、参数默认值或输出规律。** |
| 2026-10-28 | 新增默认不生效的 `-tpot-duration`，用于高速输出实验的亚毫秒精度等待时间；新增精确配置状态字段 `tpot_duration_ns`。保留原整数参数、默认延迟、sleep 循环、聚合和批处理规则；配置等待时间不等于实测输出速度。 |
| 2026-10-02 | 登记可选 `-stage-timing-header`：以响应头回传真实 queue/prefill 墙钟 ms 与输入工作单位数，默认关闭，保持仿真物理参数和响应 body 不变，供 M11 在请求完成后校准后续请求。 |
| 2026-10-01 | 新增默认关闭的 `-diagnostic-timings`：成功完成后在独立 `mock_diagnostic` 对象返回实测 decode 墙钟时间和 `mock_output_work_unit` 数；绝不复用 llama.cpp `timings` 字段或配置 TPOT，也不改变仿真时延与 SSE 聚合规律。 |
| 2026-10-01 | 新增脱敏 `mock_request_stages` 请求级诊断 JSON 记录：用既有 `X-Request-Id` 关联，分别保留排队规则等待与实测墙钟等待、prefill、首可见内容、decode 和完成状态；elapsed 都以 Mock 接收为单调时钟起点。`output_work_units` 明确为模拟工作单位而非 tokenizer token，不改变原延迟、队列、batching 或输出规律。 |
| 2026-09-22 | 修复 D11：容量默认值与代码、README、部署启动器和初赛压测统一为 `queue-threshold=16` / `max-inflight=200`。 |
| 2026-09-29 | 明确 Mock 的输出 Token、流式 decode step、SSE chunk 与 `usage.completion_tokens` 语义；声明 Mock 延迟/容量曲线为实验假设；增加 none/weak/legacy/alternative-knee 批量敏感性 profile，并报告实际参数。 |
| 2026-09-25 | **让 `vllm:*` 指标真正可被采集到、且有区分度**（修「整条 `/metrics` 采集链在本地 Mock 上完全失效」）：新增 `-model-name`（默认 `mock`，与历史标签值一致）用于把 `model_name` 标签对齐配置里的 `backend_model`；`vllm:num_requests_waiting` 由**恒为 0** 改为真实排队数（并发越过 `-queue-threshold` 的请求在排队延迟期间计入）；新增 `vllm:kv_cache_usage_perc`（按 token 容量建模，随负载变化）与 `vllm:num_decoding_tokens`（在途请求待产出的输出 Token 总数，**非官方 vLLM 指标名**，仅用于打通本地管道），新增 `-kv-pool-tokens` / `-kv-tokens-per-req` 两个**只影响指标读数**的参数；`/admin/status` 与 `/admin/config` 增加同源的 `waiting` / `decoding_tokens` / `kv_cache_usage` / `model_name` 字段；新增 `main_test.go` 锁住上述行为。**延迟与容量参数（`-base-latency-ms` / `-tpot-ms` / `-queue-threshold` / `-queue-slope-ms` / `-max-queue-delay-ms` / `-max-inflight`）的默认值与语义一字未改**；请求路径唯一改动是把 `Sleep(prefill+queue)` 拆成 `Sleep(queue)`+`Sleep(prefill)`（总时长不变）。 |
| 2026-09-20 | 首次编写。冻结契约：18 个命令行参数及其默认值；4 条 HTTP 接口 + 5 个 `/admin` 操作；暴露的 5 个 `vllm:*` 指标名（M5 的 `VLLMAdapter` 直接依赖）；`/admin/config` 必须在返回值里暴露全部曲线相关参数；`/admin/reset` 必须同时清统计与前缀缓存，且在有在途请求时返回 409；网关侧不得为 Mock 写特例分支。 |

2026-10-13：新增 `-http2`，默认false，开启时在原端口并行接收明文HTTP/2与HTTP/1；`/admin/status` 的 `unencrypted_http2` 记录实际开关。只改变传输协议，原queue/prefill/batching规则、逐单位sleep、每事件Flush、输出单位及诊断计时均保持。

2026-11-13：流式 `delta` 使用独立结构：首帧显式发送 `role: "assistant"`，后续正文及结束帧省略 `role`，不发送空字符串；正文帧保留实际文本，`stop` 结束帧的 `delta` 为空对象。普通非流响应与请求的完整 `message` 结构保持不变。该修复仅纠正 SSE 字段序列化，不改变输出正文、模拟工作单位数（冻结实验仍为 128）、decode 步骤、延时、排队或容量参数；生产缓存的空角色拒绝规则保留。
