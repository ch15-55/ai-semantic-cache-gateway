# Changelog

## [Unreleased] — 2026-11-16 L3 complete lookup candidate

- 同步完整检索、候选排序与可验证答案等价实现、配置样例、测试及接口文档。
- 保留分数、分差及来源安全门槛；配置问答与 Mock 回显不因文本相似而自动视为等价。
- 本轮验证范围、M16 未通过项及性能限制见[候选说明](docs/experiments/l3-complete-20261116.md)。

## [Unreleased] — 2026-11-15 L3 latency isolation

- M11 将客户端 TTFT 与实际回源首内容反馈分开，重试归属最终真实派发节点；并行查询遮挡首内容、非流式和取消不补造后端延迟样本。
- M7 显式识别回源派发口径，避免在服务曲线中重复扣除网关等待；旧调用方兼容。
- M8 总预算覆盖生命周期发布等锁，后续查询继承剩余预算；不改变默认或复用安全门槛。该生命周期分支未在本轮主压测中开启。
- 新增显式选择的 staged/overlap/100ms 预算配置样例；100ms 是实验候选，性能与真实模型结论按独立证据报告。

## [Unreleased] — 2026-11-14 engineering source sync

- 同步封存联合候选的流式缓存守卫、L3 生命周期与正常停止排空、请求级检索及容量诊断、Mock SSE 修复，以及对应测试和接口契约。
- 保留默认关闭的实验开关；不应用后续路由参数试验。正式性能验收与真实模型性能尚未完成。
- 当前证据和限制见 [成果同步记录](docs/experiments/current-results-20261114/README.md)。

本文件遵循 Keep a Changelog 的结构，并采用语义化版本管理。

## [0.1.1] - 2026-10-31

### Fixed

- M14/M16 客户端控制链：父子进程 JSONL 管道停止动态派发，互斥资格门保证停止确认后无新资格；已有资格继续执行，有限排空截止后显式取消。
- 每个计划身份保留未派发或唯一终态；CSV 追加控制列，独立控制摘要核对数量与输出关闭结果。主动中止、排空超时、控制失败分别退出 2/3/4，不进入性能通过。
- runner 的预算线程只提交事件；主流程等待停止确认、排空、文件刷新、终态核对和客户端退出，再停止自有服务。管道失败另设有限兜底，强杀结果标为证据可能缺失。
- 小型同步后端覆盖正常、运行中停止、截止取消、重复停止、失败与中止并存、模拟预算端到端；不启动 L3/Qdrant。50/50 回放继续禁用，512 MiB 存储预算仍为独立待决条件；历史 468 条失败与证据不改。

## [Unreleased]

### Repository maintenance — 2026-11-01

- 发布显式极限负载/有限矩阵工具及离线准入测试，更新至candidate-2有效D、无效O的检查点；保留全部失败和未验证范围，不发布全范围性能通过声明。
- 固定离线Python测试依赖，补齐Ed25519测试的cryptography安装和完整回归的隔离临时根；收紧Docker构建上下文与Qdrant生成标记忽略规则。
- 以完整函数指纹限定ISO-8601正则的路径误报例外；同步正式方案的来源指纹，正式Word各OOXML部件与原版本一致。
- 移除6,227,194字节的历史Git状态生成清单，治理记录保留原提交及校验值；历史实验CSV、图表及失败报告继续保留。


尚未发布的变更记录在此累积。

### Status

- 2026-11-01 冻结 Mock 六面 v9 正式系列完成：3/3 轮合格（P99 TTFT 降低 66.13%–66.93%；Mock 工作单位口径的 NEW 生成窗口 P99 降低 55.13%–55.45%），86808 条请求 0 业务失败、0 未派发，客户端并发上限 128（原 v9 计划顶层及 `formal` 阶段的 `concurrency` 均为 128，不代表实测同时在途数）。真实 L3 使用依据原资产绑定与独立原生来源审计，不从进程退出状态推断。结论仅限冻结 Mock 负载与 Mock 工作单位；真实生成模型性能尚未验证，极限容量和极限负载尚无通过结论；历史失败、跳过与未执行项不变。事实来源见[报告](docs/experiments/mock-performance-20261031-pd31.md)。

### Fixed

- M14/M16 联合验收收口：区分内部正常收尾与任意外部停止原因，补足 runner 对输出有效性、身份、管道及证据写入失败的核验；存储预检纳入完整自有输出目录预算，并在自有进程退出未确认时保留运行时数据。
- 复用现有小型控制场景与独占 loadgen 进行验证，结果见 `docs/experiments/l3-control-storage-admission-20261031.md`；512 MiB 存储资格与性能入口保护独立保留，不启动正式性能负载。
- M8 语义 profile 使用带版本域的完整七围栏身份，修复不同 ExtraScope 覆盖同一 point；原生 payload 标记 v2，仅缺版本字段的旧条目沿完整围栏与 TTL 兼容读取，不自动迁移或重写旧 ID。新旧共存、恢复、完整保留集及原生八项 keyword 规模验收见 `docs/experiments/l3-profile-identity-native8-20261031-li31.md`；不改变精确缓存键、评分或生产默认配置，不解除性能入口。
### Desktop acceptance 0.2.0 candidate

- 新增独立 WPF/MVVM 桌面工程、原生有界图表与 Mock/真实模型测试入口，独立历史回放、幂等开始/停止及断线恢复。
- 新增鉴权管理服务，复用 Go loadgen 的原请求与停止/排空/归账契约，专属资源所有权、任务持久化、请求级指标与约每秒聚合；标准 D/O 和未协调共享资源保持准入关闭。
- 独立 Go Mock 支持显式 seed 与版本查询；任务保存真实参数，真实 SSE 展示、HTTP 起止观测可关闭且默认不影响旧入口。Mock 工作单位不作为真实 tokenizer token。
- Windows 自包含安装/便携包、Linux 服务端包、CPU 引擎包及 L3 资源包以受测源码 `5c07abf3a639e7a68161248c6f6b4878c88a7956` 为准；三条同候选隔离 CI 已通过，包含 72 项桌面自检、6 个原生场景、42 张 WPF 控件渲染图、真实 CPU 模型 8 项与 L3 9 项检查。`970edd4` 仅补充文档回执；本次 main 集成的验证单独记录，不继承候选安装包的运行结论。
- 正式 D/O runner 与有效准入未部署，执行默认关闭；可选 HTTP connector 鉴权缺口、真实 Windows/Linux 双机链路、物理屏幕/OS 高 DPI 及人工交互验收仍有明确限制。CPU L3 的 15000 ms 正确性预算与默认 45 ms 超时回源分别保留；两条 512-token 接收时序估算不构成正式性能资格，已封存失败不改判。详见 `docs/desktop-acceptance/validation-status.json`。

### Added

- M16 显式 bounded80 入口、动态原生版本来源账本和独立审计：相关纯测与隔离控制接线通过；唯一运行在首条业务前触发宿主6GiB内存门，实际0/80、80项未派发，失败现场保留，不重跑或宣称性能通过。见 `docs/experiments/l3-bounded80-mock-20261031-bm80.md`；普通性能入口及历史判定保持不变。

- M16 完整原生 payload 验收：通用自检严格兼容 `score/relevance_score`，冻结四条完整 Mock 来源及真实向量；1024 点、独立冷启、完整恢复/删除再建、独立强制索引与默认 8192 点通过。已知原子写/RocksDB 退休文件缺测先记 null 后限定重采，未知错误仍失败；独立语义保留集及范围见 `docs/experiments/l3-full-payload-20261031-lp31.md`。35条完整保留集因F06来源证据门禁保留失败；单条补证确认extra_scope同ID覆盖，登记后续M8问题，本轮未改生产规则。旧预算与普通性能入口保持原判定。

- M16 独立 1 GiB L3 存储诊断：整棵自有产物树计量、文件身份/分配量、动作估算、非原子删除/优化采样保护和退出后受控清理；保留原 512 MiB 预检及性能入口门禁。
- 同版本七组取证解释多段初始化、写入形状导致的 32 MiB 向量块增长及 MANIFEST 预分配；单段目标候选完成 256 点、冷启与索引生命周期，真实语义组件加 Mock 的小型功能复验 5/5。范围、失败与下一轮资源方案见 `docs/experiments/l3-storage-diagnosis-20261031-ls31.md`，不追认旧预算或正式性能通过。

- 新增 `tests/l3-acceptance/semantic_perf.py` 与针对性回归：冻结 50% 安全语义改写 / 50% 全新计算请求，真实 L3 与四节点 Mock 整方案 A/C；直连响应 ID 豁免独立于本地身份与失败审计。正确性复跑通过；性能探针触发存储预算，正式六轮未运行。报告及轻量证据索引见 `docs/experiments/l3-semantic-performance-20261030.md`，不声明性能达标。

- **L3 答案适用性复核的两条新维度（M8）**：`internal/cache/semantic_applicability.go`
  在命中后的目标一致性校验旁增加「场景维度」与「答案形态维度」，修掉两类**分数够高但
  答案不适用**的错误复用。不通过同样记 `target_mismatch` 并回源，不淘汰竞争候选、不改
  分数与 margin、不接受任何已被拒绝的命中。
  - 场景维度：问句在条件从句里提出**异常/失效状态**（「当向量库不可用时……」）而条目
    没有覆盖该状态时拒绝；两侧都有异常状态时必须能确认是同一个场景。常规触发条件
    （「触发打分时」）与默认态（「默认情况下」）仍然放行——它们是语境，不是会改变取值
    的前提。
  - 答案形态维度：按**句法**判定问句形态（是非题 / 取值题 / 陈述），不含任何主题词；
    取值答案与是非答案不能互换，陈述型条目可回答任何问句。
  - 既有行为全部保持：`negationAssertion` 的否定极性口径未改（含其字节级时间词窗口
    这一已知缺陷，本轮不扩大影响面）；命中前硬门、围栏、双分数门、margin 门、隔离规则、
    配置默认值与评审入口的 L3 开关均未改。
- **L3 语义缓存验收入口（`tests/l3-acceptance/`）**：把「真实 Embedding / 真实向量检索 /
  真实 Reranker ＋ Mock 推理后端」的 L3 功能验收固化成仓库内可复现的最小入口。
  - `run_functional.py`：小型功能回归（种子回源并写入、精确重复判为 L1/L2、同义改写取得
    真实 L3 命中、两条负例不复用），L3 命中必须同时满足五项证据：改写文本不同于种子、
    `X-Cache-Layer: L3`、命中来源对应预期种子（查 Qdrant `payload.question`）、
    语义链路三段轨迹齐备、该请求没有新增 Mock 回源。
  - `run_eval_matrix.py`：两档配置对照（`threshold=0.55/margin=0.05` 与
    `threshold=0.92/margin=0.08`）跑同一份冻结用例；两档使用彼此隔离的 collection 与
    网关进程，每个探针前把候选集合收敛回「仅种子条目」并记录指纹，指纹不一致即判
    公平性不成立。两档**同时**改变 threshold 与 margin，只能称为「两档配置对照」。
  - 外部依赖（Qdrant、llama.cpp、两个 GGUF）全部由环境变量注入绝对路径，缺项时明确报
    缺项并以退出码 2 结束，不静默切换假向量或 Mock Embedding；仓库内路径相对仓库根
    推导，不写死盘符；派生配置写在产物目录，不修改 `config/` 下既有配置，也不改生产
    阈值默认值、隔离规则、路由或 Mock 参数；默认评审入口的 L3 保持关闭。
  - 结论边界：真实语义组件 ＋ Mock 推理后端**不等于**真实生成答案的安全性验收，
    不是性能验收，不构成 50/30 达标。
  - 2026-10-30 补充：`run_eval_matrix.py` 支持 `--dataset`（换用例集）与 `--arms`
    （选档位）；两个入口的结果 JSON 增加 `buckets`，按**四类样本**分桶统计——明确正例、
    明确负例、歧义样本（单列，不计入确定误复用率与确定召回率）、缺测/无效样本，
    分母与用例文件的冻结标签一致；`legacy_including_ambiguous` 是含歧义样本的平铺
    计数，仅供与历史结果对照。新增 `cases/eval-new-20261030.json`（修复轮新增的同类
    反例集：2 种子 + 2 正例 + 2 负例，标签在跑第一次探针之前冻结）。
- **评审默认入口（Mock 功能演示，L3 关闭）**：新增 `deploy/docker-compose.review.yml`
  与配套 M0 样例 `config/config.review.yaml`。一条命令
  `docker compose -f deploy/docker-compose.review.yml up -d --build --wait`
  拉起网关 + 两个对等 Mock + Redis，**不需要真实模型上游、GPU 或向量库，也不下载任何
  Embedding / Reranker 模型**。项目名 `routecache-review` 与严格 L3 编排的
  `routecache-gateway` 资源隔离（容器名不固定、宿主端口错开为 18090/19090/13000），
  可同时存在；`down -v` 只回收本项目自己的资源。配套冒烟检查
  `pwsh -File tests/review-smoke.ps1` 覆盖健康、鉴权、模型列表、密钥分离、
  非流式 chat、流式 chat 与缓存命中证据。**严格编排 `deploy/docker-compose.yml` 的
  7 个 `ROUTECACHE_L3_*` 必填校验原样保留**，未被静默降级。
- **L3 语义缓存的持续回归入口**：`.github/workflows/repository-hygiene.yml` 增加
  - `l3-semantic-logic-regression`（push/PR **默认**）：跑 M8 包测试与
    `tests/l3-acceptance/` 的**非服务**判定与分桶测试。**不需要模型，不启动 Qdrant /
    llama-server / 网关**，只装 `requests` 与 `pyyaml`。
  - `l3-real-component-acceptance`（**手动触发**）：真实 Embedding / 检索 / Reranker ＋
    Mock 后端的功能回归、冻结集与新反例集；依赖路径由 workflow 输入项显式给出，缺项时
    该作业**明确失败并提示「未执行」**，不生成任何通过结果。
- **L3 验收的判定与退出码**：`run_eval_matrix.py` 增加 `evaluate()` 判定与结果 JSON 的
  `verdict` 段，确认的**明确负例错误复用**、**缺测/无效样本**、以及验收档「明确正例
  一条都没命中」都会让退出码变成 **1**；歧义样本单列，不作为通过或失败的依据；已知
  暂不命中的正例（如 P7/P8）不构成新回归，「已验证的真实 L3 命中」由功能回归 F3 把关。
  判定口径全部只由冻结标签推出，不新增任何「期望」字段，也不改动冻结用例文件。
- **直连基线（A）对当前网关（C）的冻结 Mock 性能对照入口（M16）**：
  `tests/tail-opt/run_attribution.py --stage ac` 新增 `gateway_delivery` 臂与
  `--arms` / `--binaries` / `--delivery-template` 选项；配套只读复算入口
  `tests/tail-opt/analyze_ac_comparison.py <产物目录>`。
  - **A 臂**是赛题 Baseline 口径的直连后端：loadgen `-direct-targets` 静态轮询**直接**
    访问与 C 臂**同样的四个 Mock**，中间没有代理进程（协议清单记为
    `direct_static_round_robin`）；**C 臂**是当前版本网关，用交付配置模板加已登记标定。
  - 协议在第一个组启动前冻结进 `protocol.json`：Git HEAD 与工作区补丁哈希、三个二进制的
    SHA-256、脚本 SHA-256、配置模板 SHA-256 与标定清单、Mock 参数、生成轨迹的 SHA-256、
    预热/计量/排空阶段、缓存初始状态与复位方法、轮换顺序、分位数算法与失败门槛。
  - 每轮结束就地精简证据（`compact_evidence` → Mock 深裁 → `compact_for_report`），
    **不删除任何请求行**，只保留身份、分段计时、状态与归因所需字段。
  - 复算入口输出逐轮逐臂的样本审计、失败分类、到达与吞吐、TTFT（首字节另报）、
    生成 TPOT（毫秒 / Mock 输出工作单位）、每节点分布与逐轮改善比例；
    **不平均各轮 P99**，不同总体的 P99 不相减。
  - 结论边界：只适用于该仿真协议；A/C 差异包含网关**全部**已启用能力，本入口**不做消融**，
    因此**不能**把收益归因到某一个单独杠杆。

### Fixed

- **真实组件验收入口在 CI 的状态登记（M16）**：`.github/workflows/repository-hygiene.yml` 的
  `l3-real-component-acceptance` 作业此前排在 `ubuntu-latest` 上，却需要 Qdrant、llama-server
  与两个 GGUF 这些**只存在于本机**的资产；`workflow_dispatch` 里填的绝对路径是本机路径，
  填进托管 runner **不构成**有效的云端验收方案，容易被读成「CI 已具备真实组件验收能力」。
  现在该作业在注释、输入项说明与失败信息里都明确登记：**真实组件运行环境尚未配置、
  未在 CI 验证**，托管 runner 上只能失败且失败信息写明「未配置、未验证」；
  **已经实际验证的是本地入口** `tests/l3-acceptance/`。本轮**没有**搭建自托管 runner、
  **没有**上传模型、**没有**新增大型下载，也没有改动托管作业的其他行为。
- **Mock 指标口径登记（M13）**：`docs/interfaces/mock-backend.md` 新增「指标口径」一节，
  明确 **Mock 请求延迟可以统计 P99**（最近秩），而不是「Mock 测不出分位数」；
  结论只适用于对应仿真协议。同时明确区分三个不同的量：**Mock 输出工作单位**、
  **SSE 内容事件**、**真实 tokenizer token**；Mock 的 TPOT 只能表述为
  「毫秒 / Mock 输出工作单位」，不得称为真实模型 token 性能，缓存回放也不计入生成 TPOT。
  **未改任何 Mock 运行行为、参数默认值或输出规律。**

- **否定判定里的中文时间词窗口按字节截断（M8）**：`negationAssertion` 判断「时」是不是
  条件从句标记时，窗口按**字节**切（`text[loc[0]-1:loc[1]]` 与 `text[loc[0]:loc[1]+1]`），
  多字节汉字下切在字符中间，得到 4 字节的非法片段，而词表里的键全是两个汉字（6 字节），
  因此 `slotTimeWordBefore` / `slotTimeWordAfter` **两张表从未命中过**：每个「时」都被
  当成条件从句标记，断言被截断，落在前半段的否定词被漏判——实测「不支持超时降级」
  「不允许过期时候回退」「不因 API 超时而回退」都被判成非否定句，条件从句前的量词也
  被一起吃掉（主张范围复核随之失效）。窗口单位改为**字符**（新增
  `semanticTimeWordBefore` / `semanticTimeWordAfter`），词表、规则优先级、默认窗口大小
  与匹配逻辑一律不动；`internal/cache/semantic_applicability.go` 的场景维度改为复用
  同一对辅助函数。影响范围限于否定极性与主张范围（量词/目标词）复核及其下游判定；
  围栏、双分数门、margin 门、隔离规则、配置默认值与评审入口的 L3 开关未改。
  新增 M8 单元测试覆盖否定词在时间词之前/之后、字符串首尾、中英混排、窗口内/窗口外
  边界、普通否定与既有场景。

- **启动说明与实现不符的三处**：① 两套本地启动脚本的 Go 版本提示由 1.24+ 改为
  **1.27+**（与 `go.mod` 的 `go 1.27` 一致）；② 删除「`start.ps1` 会自动配置两个同参数
  Mock」的错误说法，改为按入口分别登记真实参数——本地脚本是**一快一慢**
  （120/8 与 260/14），两份编排是**逐字相同**的 120/8，**未改动任何 Mock 参数或既有实验基线**；
  ③ 文档中「默认 Compose 命令」改为指向评审入口，并如实说明严格编排在缺 L3 变量时
  会在插值阶段失败。
- **本地一键脚本在无 L3 依赖时无法启动**：`config.dev.yaml` 的 L3 处于 `shadow` 且指向本机
  语义服务，网关在监听前会因 `L3 embedding readiness probe failed` 退出（实测 exit=1）。
  现在 `pwsh -File deploy/start.ps1 -Config config/config.review.yaml` 可直接跑通；
  脚本会在起网关前导出 Mock 地址与 `L2_DRIVER=memory`（仅当调用方未设置时）。

### 登记（未修）

- **D13 契约偏差**：`/debug/*` **只读视图**的实际鉴权口径与 `docs/interfaces/api.md` 路由表不一致
  （表写「管理密钥」，实测只读视图走业务密钥；写操作 `?action=reset` 与 `/debug/pprof/*` 仍走管理密钥；`/admin/*` 与契约一致）。本轮**只登记未修**，
  改鉴权规则属 M11 改动，须单独决定。

## [Unreleased] — 分段量准与双池切分

### Added

- **Accept 返回之前的入口观测层**（`metrics.accept_timing`，默认关闭）：测量「本次 `Accept()`
  调用耗时」「相邻两次 Accept 返回取样之间的间隔」「Accept 返回到 Serve 接收循环调用
  ConnContext 之间的间隔」三段可观测窗口。访问日志新增 `gateway_accept_wait_ns`
  （Accept 调用在包装层测得的历时）、`gateway_accept_gap_ns`（相邻两次 Accept 返回取样间隔）、
  `gateway_accept_to_connctx_ns`（Accept 返回 → 接收循环同步调用 ConnContext）、
  `gateway_accept_return_to_active_ns`（Accept 返回 → 首次 StateActive）与
  `gateway_accept_return_unix_ns`（Accept 返回墙钟，仅供跨进程辅助比对），均只记在连接的
  第一个请求上。新增只读端点 `GET /debug/accept-timing`，给出三组分位数与内核 accept
  队列深度（Linux 读 `/proc/net/tcp`，不支持的平台显式报 `supported=false`，与「队列真的
  是空的」区分开）。既有 `gateway_active_to_handler_ns` / `gateway_accept_to_active_ns`
  语义不变；关闭时默认路径逐位不变。本项是**观测层**，不改变排队、调度、转发与超时。
  依据 `docs/experiments/gateway-runtime-diagnosis-20261030.md`：既有 `ConnContext` 打点
  发生在应用拿到连接之后，量不到 Accept 调用本身的窗口。

- **压测协议 `loadgen_m14_v1` → `loadgen_m14_v2`**：CSV 尾部追加
  `connection_established_observed` / `connection_established_unix_ns` 两列，记录**客户端
  `Dial` 成功返回后**的墙钟取样时刻。实现上把该时刻挂在**连接对象**上，由 `GotConn` 读取
  本次实际使用的那条连接携带的时刻（不挂在 `DialConn` 回调上，因为一次拨号可能服务于
  另一个请求、连接也可能被复用）。用途是与网关的 `gateway_accept_return_unix_ns` 配对，
  得到「客户端 Dial 返回后取样时刻到服务端 Accept 返回取样时刻的跨进程墙钟差」——
  只作辅助代理量，不是内核 accept 队列驻留时间的直接测量。既有列的顺序与语义逐字未变，
  缺测留空且观察标记为 false。

- **请求级 TTFT/TPOT 分段归因**（`metrics.latency_phases`，默认关闭）：把一条请求在网关内
  经历的时间拆成可比较的若干段，产出访问日志字段 `phase_segments` 与只读端点
  `GET /debug/latency-phases`。TTFT 的可加构成与 `upstream_headers` 的内部构成分开列，
  未观测到的段一律缺席、不以 0 充数，聚合视图给出覆盖率。拖尾倍率取既有的每 token 值与
  实例基线之比，不新增 TPOT 计算点。配套 `tests/tail-opt/analyze_phases.py` 把网关日志
  转成分段构成表与判断信号。

- **TTFT/TPOT 双池切分**（`routing.pools`，默认关闭）：按预计输出长度把请求分到
  TTFT 敏感池或 TPOT 敏感池，每个池在自己的成员实例上保留并发槽位，跨池借用受保留
  容量保护。溢出策略支持 `shared`/`reject`/`supplemental`。新增忙原因 `跨池溢出` 与
  `跨池保留容量`（append-only 的指标标签值），与长输入保留容量分开。关闭时候选集合与
  引入之前逐位一致。

### 变更

- 尾延迟消融脚本在**所有**组开启分段插桩，使各组的"慢在哪一段"可比；
  每组证据目录新增 `latency-phases.json`。
- 记录方式与结论见 `docs/experiments/latency-phases-and-pools-20261029.md`。

### 修正

- **撤回三条错误的 Accept 观测结论**：依据当前被测工具链 Go 1.27 的 `net/http`
  `(*Server).Serve` 接收循环源码，`ConnContext` 是在 `Accept` 返回之后**同步**调用的
  （顺序：`Accept` → `ConnContext` → `newConn`/`StateNew` → `go c.serve`）。因此删除
  「`ConnContext` 在新建的连接 goroutine 里被调用」「`gateway_accept_to_connctx_ns`
  测量连接 goroutine 的调度」「该指标接近零因此排除了连接 goroutine 调度延迟」三条结论；
  「连接 goroutine 的调度等待」在当前打点下**未测**。代码注释、`Snapshot` 的 `semantics`
  与 `docs/interfaces/api.md` 三处同步修正。

- **收紧 `gateway_accept_wait_ns` / `gateway_accept_gap_ns` 的推断**：前者只表示包装层
  测得的 Accept 调用历时（可能含等待连接、系统调用返回与调度因素，不得仅凭它大就断言
  「连接尚未到达」），后者只表示相邻两次 Accept 返回取样之间的间隔（不得单独区分
  「应用繁忙」与「内核队列积压」）。

- **改述客户端时间戳与配对量的名称**：`connection_established_unix_ns` 是「客户端 `Dial`
  成功返回后的时间戳」；与服务端 Accept 返回时刻相减得到的是「客户端 Dial 返回后取样时刻
  到服务端 Accept 返回取样时刻的跨进程墙钟差」，仅作辅助代理量——不是内核队列驻留时间的
  直接测量，不是严格非负的时长，也不具备同进程单调时间间隔的保证。分析口径：保留正差/
  零差/负差（不截断、不删除负样本），缺测与测得零值分开，配对按 `request_id` 且为
  **连接级**（一条连接只贡献一对）。原始轨迹重算：总配对 1857、正差 218、零差 1625、
  负差 14，有符号分位数（最近秩）P50 0.000 / P90 0.508 / P99 24.317 / 最小 −11.792 /
  最大 192.980 / 均值 1.311 ms；旧脚本**未**截断负差，新旧数值差别只来自分位数方法。

- **修复观测开关引入的传输行为差异**（此前未被发现的实际差异）：
  ① 移除包装层显式设置的 3 分钟 TCP keepalive 周期——Go 1.27 的 `net/http` 早已没有
  `tcpKeepAliveListener`，`ListenAndServe` 内部只是 `net.Listen` + `Serve`，keepalive 由
  `net.Listen` 默认建立（实测 `TCP_KEEPIDLE` = 15 s）；旧包装器把它改成了 180 s。
  ② 包装 `net.Conn` 新增转发 `CloseWrite`（`net/http` 关闭连接前的 `closeWriter` 断言）
  与 `ReadFrom`（`(*response).ReadFrom` 的 `io.ReaderFrom` 断言）；TLS 相关可选接口不
  转发（当前为明文 TCP 部署）。

- **同步修正** `docs/experiments/gateway-runtime-diagnosis-20261030.md` 的结论：撤回
  「纯内核驻留时间」「ConnContext 间隔排除连接 goroutine 调度」「正常运行 profile 已排除
  原异常的日志根因」「平均 CPU 未满故排除瞬时调度或阻塞」「连接拒绝与秒级等待对应即已证明
  backlog 溢出」等过强表述，改为区分直接观测 / 相关性 / 代理量 / 待验证机制。**根因与
  50/30 目标仍未确认。**

## [Unreleased] — tail validation fixes

- 修正流式MISS长度、缓存交付末次正文计时、发送窗口与吞吐窗口。
- 新增可配置拨号并发门；修正输入保留容量和预热围栏；统一九组一分钟消融及独立审计。

## [0.1.0] - 2026-10-29

首个可追溯版本：三层缓存 MaaS 网关的实现基线、
首字优先调度与尾延迟优化开关、观测与指标补齐、
以及模块边界协作体系与结构门禁。

### Added

- **MISS 尾部诊断、同步查询预算、连接准入、输入长度隔离和高频未命中预热**均默认关闭。诊断只记录估算长度、时段、节点、缓存层和未命中原因，以及有真实来源的阶段耗时；不记录提示词或凭据，不用跨进程时钟相减。`cache.l3.sync_budget_ms` 为 0 时仍使用原来的 `query_budget_ms`，20ms 只是实验候选。连接上限复用 429/503/499。长输入池、保留槽和 supplemental 溢出可配置，不固定把长输入交给最慢节点。预热只吃独立语料，不写精确 L1/L2，也不放宽语义围栏。

- **可选首字优先调度**：`routing.strategy: first_token` 在已有硬过滤与原子准入约束下优先较低的观测TTFT，仅在固定延迟平局带内平衡在途；复用有界共享队列和容量释放事件，限单并发探测空闲陈旧节点。缺省加权路由不变，新增配置示例与回归测试。

- **请求体上限改为可配置（跨 M0/M11）**：`server.max_request_body_bytes` 由 M0 提供、M11 逐请求读当前配置快照作为读取上限，替代原先写死的 8 MiB（铁律 6：可调参数只从 `config.Config` 读）。**0 / 缺省 = 未配置**，回落原 8 MiB，负值加载即失败 ⇒ 不写该键的旧配置行为与改动前一致；超限仍在**读取阶段**被拒，错误码 `request_too_large`、HTTP 400 与既有对外契约一致（未改任何 `code` 值）。新增 M0 与 M11 两侧回归测试：超限被拒 / 未超限可继续进入解析 / 缺省仍按 8 MiB 判定。

- **隔离服务曲线解码负载单位**：默认 `legacy` 保留冻结源码中的历史输出占比与评分行为；`shadow` 从每条观测只读计算完整的新旧负载、放大与 TPOT 对照，不改变选点或训练；只有显式 `output_only` 才使用修正后的输出积压与预计输出。prompt 与安全余量继续保护 prefill、上下文容量、KV 和准入。新增历史公式、不同输出档位、非有限遥测、零活跃流与边界输入回归。

- **修复完成请求 TPOT 训练链路**：SSE 数据字段先按完整事件聚合，再解析 usage、llama.cpp `timings` 和独立 Mock 诊断字段；契约标识升为 `completed_generation_v2`。Mock 默认关闭的 `-diagnostic-timings` 仅在完成后回传实测 decode wall 与 `mock_output_work_unit`，不伪装成真实 Token 或 llama.cpp 字段，不改变默认响应。

- **修正轨迹压测汇总口径**：trace 的 OfferedRate 与 QPS 按 measured 请求的客户端 StartedAt 间隔计算，排除 warmup 和运行收尾时间；轨迹计划速率按整段计划跨度核算，避免相邻首条间隔误报。多次独立 run 的派生报告按每轮各自跨度汇总实际到达率，不把 run 间空档算进分母。

- **修复 loadgen 的缓存 TPOT 分母**：缓存回放与合并等待不再计入模型解码 TPOT；总体、缓存桶和长度档均记录有效样本数，零样本输出 `null`；新增实际后端生成请求和 completion token 工作量汇总。新增确定性汇总回归自检，不改变既有 CSV 列顺序。

- **显式 live singleflight SSE fan-out**：保留 `complete_replay` 为默认基线；配置 `live_fanout` 后，同 key 的流式 leader/waiter 共享一次 upstream generation，late joiner 获取完整 prefix 与 live tail。subscriber 写入彼此隔离并有界；disconnect、partial stream、超限与 shutdown 会终止相应 subscriber/flight，incomplete response 不提交缓存。新增 `X-Singleflight-Delivery-Mode` 与访问日志 `delivery_mode`。

- **提供 live fanout 候选配置**：`config/config.live-fanout-candidate.yaml` 显式开启 `live_fanout`，全局示例默认与回滚值仍为 `complete_replay`。

- **记录已完成请求的路由预测残差**：访问日志按实际 backend 与输出档记录 TTFT/纯 decode TPOT 的 `实测 − 预测` 及有效位；缓存回放、合并等待与缺失字段不会写成 0。

- **接入完成请求校准的 TTFT 尾保护**：M0 `routing.prediction_guard` 显式开启且策略为 `service_curve` 时，M7 维护有界 backend × 输出档位残差窗口。`shadow` 只观测；独立显式的 `enforce` 将保守 TTFT 纳入既有预算/比值排序，并只在预测差处于不确定范围、服务曲线 tie 成员容量信号均有效时按实时 Token/s 分配。M11 用流式首个可见内容而非缓存首写时刻校准。受控行为仍无性能验收结果。

- **验证进程级 live_fanout 与 shadow**：新增 L3 关闭的最小配置和可传配置路径的 HTTP/SSE 检查脚本，实测 late join/prefix replay、stored hit、leader 取消后 waiter 存活、资源上限回退、SSE 单终止帧，以及 shadow 残差样本增长。默认仍为 `complete_replay`。

- **P99 导向的归因面：20 个独立指标的缺口补齐 + 「是谁把并发压下来的」归因打点**（跨 M0/M2/M4/M7/M11/M12）。任务是回答一个具体问题而不是"多打几个点"：**`mock-a` 的 P99 不降，到底是谁把它的并发压住的**——准入门、AIMD、尾保护、放大守卫还是 DRR？四个控制器共用同一份生效预算，而此前的 `/metrics` 上**没有任何一条读数**能归因到其中任何一层。
  - **新增 18 个 Prometheus 家族**（只新增，不改任何既有指标的名字或标签集）：`prefill_seconds{model,backend_id,class}`、`decode_tpot_p95_seconds{model,class}`、`decode_tpot_p99_seconds{model,class}`、`instance_output_tokens_per_second{instance,model}`、`instance_inflight_samples{instance,model}`、`instance_inflight_above_knee_ratio{instance,model}`、`client_cancelled_total{model,stage}`、`predicted_backend_total{model,predicted}`、`decision_redirect_total{model,reason}`、`predicted_eta_seconds{model,strategy}`、`predicted_wait_seconds{model,class}`、`instance_adaptive_slots{instance,model}`、`instance_tail_guard_state{instance,model}`、`instance_amplification_guard_state{instance,model}`、`guard_transitions_total{instance,model,guard,event}`、`scheduler_fallback_total{model,reason}`、`kv_capacity_rejected_total{instance}`、`instance_capacity_source{instance,model,source}`。
  - **`instance_inflight_samples` 是这一组里最关键的一条**：既有的 `instance_inflight` 是 **Gauge（瞬时值）、没有分布** ⇒ **p50 / p90 / p99 与"并发 > 拐点的占比"都无法从它得到**，而"mock-a 的生命周期并发到底分布在哪"正是必须回答的问题。它由采集器周期采样（不在请求路径上），分桶在拐点 6 处**必须有边界**——否则"conc>6 占比"只能靠插值估算，而归因结论不能建立在一个估出来的数上；`instance_inflight_above_knee_ratio` 给出一句话可引用的占比，且与放大守卫**共用同一个拐点**（`routing.amplification_guard.knee_inflight`，一个键两处消费是刻意的）。
  - **控制器与守卫打点**：槽位、两个守卫的状态与进出/调整次数全部进指标；规范要求的"记录进入、退出与触发原因"里，**次数**在 `guard_transitions_total`，**原因**在决策日志与 `/debug/instances`（原因是一段自由文本，不做标签值——那会带来无界基数）。
  - **三道门的分项拒绝与可区分的实例并发剔除**：`admission_gate_total{gate,dimension}` 补齐打点；按实例并发上限（`max_inflight_requests`）的剔除记 `gate=capacity` + `dimension=inflight_requests`，与全局 `max_concurrency_per_instance` 的剔除（同 reason、**不带** gate/dimension）在 M2 侧可分开数。
  - **`kv_capacity_rejected_total` 采用双写**（同时保留 `backend_rejected_total{reason=KV 压力已达临界值}`）：既有家族的**取值集合不变**、看板不断，同时给出一条独立可查的时间序列——与 `admission_gate_total` 的处理方式同构。
  - **接线 4 个"已定义但生产零调用者"的指标**：`upstream_failures_total`（发送段失败收尾与重试收尾；**客户端取消不计入**，`kind` ∈ `status_5xx`/`status_4xx`/`timeout`/`transport`）、`cache_stores_total` / `cache_store_errors_total` / `cache_evictions_total`（M8 累计量差分，接线点在采集侧以覆盖三条缓存写入路径）。它们此前**只出现在测试里**，`/metrics` 上恒为空——一个"看起来零失败、实际什么都没测到"的读数。
  - **`client_cancelled_total{model,stage}`**：取消此前只写进访问日志的 `terminal` 字段。压测要求"零客户端取消"，那必须是一条**能被指标直接证伪**的守卫；而把取消记成服务端失败会误熔断健康实例（`AGENTS.md` 红线）。阶段分为 `queued` / `sending` / `streaming`。
  - **已识别的改进建议（本轮明确不实施；上级已裁决"不批"）**：给 `decode_tpot_seconds` 加 `instance` 标签以直接算**每实例纯解码 P99** —— 它是那条路的最短路径（既有 `tpot_seconds` 有 `backend_id` 但**含网关排队**，而三个与 TPOT 相关的 Gauge 都是单值、算不出分位数）。不做有两条理由：① 它碰 **M2 高危红线**（改既有指标的标签集会打断看板与**跨运行可比性**），而实验正在跑；② **它不会改善判定**——全部验收口径都从 loadgen 的原始 CSV 离线计算，**不经过这个指标** ⇒ 只增加风险、不改变任何结论。若将来要做，应**新增**一个家族而**不是**改既有标签集，且应在实验窗口之外做。本轮改用"每实例在途分布 + 每实例吞吐 + 控制器槽位/守卫状态"三条新增读数回答同一个问题。

- **放大守卫（`routing.amplification_guard`）**（跨 M0/M7）：尾保护看"尾延迟有没有相对基线恶化"（结果信号），放大守卫看"在途并发是不是已经越过放大拐点"（状态信号）。本机 Mock 的 `tpotForCurrentLoad()` 在 `inflight ≤ 6` 时精确返回 tpot、从 7 起按 `0.08/条` 放大——于是"并发越过拐点"与"尾延迟上升"是同一件事的两种表述，而尾保护只看到后者，**无法区分"后端真的变慢了"（该换实例）与"并发被我们推过了拐点"（该降放行速率）**。守卫要求**两个条件同时成立**才把槽位**钉到拐点**（两个方向都钉，受配置硬上限钳制），**一个已有请求都不丢弃**。默认关闭。

- **长请求预留解码槽位（`routing.admission.*.reserved_decode_slots_long`）与队列 aging（`routing.queue.aging_ms`）**（跨 M0/M7）：前者让 long/xlong 档用满解码槽位、short/medium 先让出若干（一条长请求一旦开始 decode 就占位很久，不预留会让被短请求填满的实例把长请求全部挡在门外——症状是"长请求 P99 高一个数量级而实例看起来并不满"）；后者让长队列队首年龄到阈值即越过保底额度放行一次并把额度归零（保底份额按**次数**分配、不看时长，持续有短请求到达时长请求会被一次次排在后面）。两者默认关闭。

- **瞬时 TPOT 的单位修正（M6）**（跨 M0/M4/M7/M11/M12）：`Signals.InstantTPOTMS` 的单位是**毫秒/输出块**，而块大小逐档相差约 10 倍 ⇒ 同一个实例、同一时刻的瞬时 TPOT 取决于在跑哪一档请求，而 `estimated_completion` 把它当**首选**信号。**既有三个字段的语义一字未改**（改了会破坏跨二进制可比性），改为**新增一份单位正确的信号** `Signals.InstantTPOTToken*`（由流末 usage 的真实"块/Token"比值折算；拿不到 usage 时按 `routing.progress.fallback_tokens_per_chunk` 折算并**标记为折算值**；两者都没有时不写新信号）。`pickInstantTPOT` 优先读新信号、读不到时回退到块口径原值。

- **M10 评分扩展项接线**（跨 M0/M12）：`β·p95_tpot + γ·预测排队 + uncertainty_weight·(1−confidence)` 的五个配置键。**本轮之前它们在 M0 与 M12 完全缺失**——M7 的 `CapacityConfig` 有字段、`capacityScoreOf` 也读了它们，但**没有任何配置路径能设置**，因此从配置**不可达**。默认值全 0 ⇒ 不配时公式退化成纯 `work/capacity × kv_penalty`。

- **`cache.l2` 的 Redis 连接池与超时接入配置**（跨 M0/M8/M12，修复铁律 6 违规）：`dialTimeout = 2s` / `readTimeout = 500ms` / `TTL = 30min` / `PoolSize = 64` / `MinIdleConns = 2` 此前是 `internal/cache/store_redis.go` 里的硬编码兜底，而 `cache.l2` 只暴露 `redis_addr` / `redis_password` / `redis_db` / `ttl_seconds` / `lock_ttl_seconds` ⇒ 连接池与超时**从配置不可达**。新增四个键 `redis_pool_size` / `redis_min_idle_conns` / `redis_dial_timeout_ms` / `redis_read_timeout_ms`（**一律 0 = 未配置**，负值加载即失败），兜底值下沉到 M8 的 `resolveRedisOptions` 一处 ⇒ **不写新键的旧配置，装配结果与改动前完全一致**；M12 原样传递 0，不预填默认值。`WriteTimeout` 仍与 `ReadTimeout` 同值、不可单独配置；未新增开关、日志字段或后台协程。回归测试：`internal/config/l2_redis_tuning_test.go`、`internal/cache/store_redis_options_test.go`（离线，不连 Redis）。

### Changed

- **修好「本地 Mock 环境下整条 /metrics 采集链完全失效」**（M0/M5/M12/M13）：默认采集口径把「标签必须与 `backend_model` 完全相等」写死在代码里，而本机 Mock 暴露的是 `model_name="mock"`、配置里写的是 `qwen2.5-14b-instruct`，于是**每一条样本都被筛掉**——`metrics_scrape_failed` 每轮刷屏、成功记录 0 次，`routecache_instance_{gpu_usage_ratio,kv_cache_usage_ratio,decode_queue_depth,decoding_tokens}` 四个 gauge 一个都不出现，路由成本模型里权重最大的 gpu 项与 queue / decode_queue 全部退化成「不确定」（归一化 0.5）。修法分两侧，默认行为均保持不变：
  - M0 新增 `collector.metrics_label_filters`（**留空即沿用历史口径**；条目形如 `model_name=mock`，`*` 表示不加过滤；`Validate` 拒绝空条目与格式非法条目），M5 的 `VLLMAdapter` 据此覆盖标签过滤口径，新增 `(Collector) LabelFilters()` 供诊断。「未配置」与「配置为不过滤」严格区分：默认口径是安全口径（多模型同进程不串负载），不能被一次空配置悄悄关掉；一个合法条目都解析不出来时回落默认口径。
  - M13 Mock 新增 `-model-name`（默认 `mock`，与历史标签值一致），可把标签对齐配置里的 `backend_model`；`vllm:num_requests_waiting` 由**恒为 0** 改为真实排队数，新增 `vllm:kv_cache_usage_perc`（按 token 容量建模）与 `vllm:num_decoding_tokens`（在途请求待产出的输出 Token 总数，**非官方 vLLM 指标名**，仅用于让 decode_tokens 管道在本地可端到端验证），新增 `-kv-pool-tokens` / `-kv-tokens-per-req` 两个只影响指标读数的参数。**`-base-latency-ms` / `-tpot-ms` / `-queue-threshold` / `-queue-slope-ms` / `-max-queue-delay-ms` / `-max-inflight` 的默认值与语义一字未改**；请求路径唯一改动是把 `Sleep(prefill+queue)` 拆成 `Sleep(queue)`+`Sleep(prefill)`（总时长不变）。
  - 「未解析到任何 vLLM 指标」的告警文本改为**带上生效的标签过滤口径**——旧文本让排查者只会去查后端暴露了什么，而不会想到是过滤口径把样本筛掉了。
  - 实测（本机 Mock 120ms/8ms 与 260ms/14ms，`queue-threshold=16`，网关并发 4/20/48）：四个 gauge 全部出现且随负载变化（mock-a 的 `gpu_usage_ratio` 0 → 0.0625 → 0.3125 → 0.8438，`kv_cache_usage` 0 → 0.0156 → 0.0781 → 0.2109，`decode_queue_depth` 0 → 0 → 0 → 9，`decoding_tokens` 0 → 103 → 193 → 875）；打分明细里 `gpu_norm` 由恒 0.5 变为 0.375/0.8438、`queue_norm` 变为 0.4375/0.5625、`contrib_decode_queue` 变为 0.0219/0.0281；**`metrics_scrape_failed` 从每轮刷屏降为 0**。同时保留对照：不配置该字段且标签不一致时仍是 `gpu_norm = queue_norm = 0.5` 且四个 gauge 不出现——证明修正是这次改动带来的。

- 语义缓存验收数据集新增**槽位签名碰撞自检**（`tools/semantic-dataset/validate_dataset.py`）：用与引擎同源的槽位提取器（M8 `extractSlots` 的只读移植）把每句提问归一化成签名，把「签名相同但 `expected_answer_id` 不同」的**跨 pair** 条目判为无效。移植保真度以 `internal/cache/semantic_corpus_audit_test.go` 的 Go 审计为基准（29 组、逐组成员完全一致）。
- 完成缓存一致性闭环：`models[].cache_revision` 成为版本权威来源；版本切换先安装缓存围栏，拒绝旧在途请求回写；Redis L2 通过 Pub/Sub 定向失效各副本 L1。恢复目标 revision 后 reload 即可安全回滚，并补齐单元与可选真实 Redis 跨副本测试。

- L1 新增有界 TinyLFU 条件准入：推理结果先写 L2，L2 → L1 必须满足近期频率门槛并与 LRU 尾部候选比较；新增可配置开关、最小频率、计数器宽度和老化周期，以及准入/拒绝统计与单元测试。无条件写 L1 保留为显式消融基线。

- 建立 GitHub 仓库基线、工程目录、AI 协作规则、跨设备路径规范、配置模板与交付材料归档。

- 按 `docs/governance/project-standards.md` 与 `docs/governance/path-and-naming-standard.md` 归置目录与命名：配置目录 `configs/` 归并为 `config/`；Mock 后端由 `cmd/mock-backend/` 移入 `services/mock-backend/`；看板 JSON 归入 `deploy/grafana/dashboards/`；初赛报告模板移入 `tools/documents/templates/`；`tests/` 下 PowerShell 脚本统一改为小写 kebab-case。
- 网关 `-config` 改为仓库相对路径优先：优先使用 `MAAS_GATEWAY_PROJECT_ROOT`，未设置时从 `bin/` 中的可执行文件位置推导项目根，最后在运行时解析为绝对路径。
- 历史且不兼容当前网关的配置 schema 移至 `docs/architecture/config-schema-planned-v0.yaml`；架构决策记录统一为 `docs/architecture/2026-09-22-competition-plan-alignment.md`。
- 用户面向的文档命令与仓库内引用改为相对项目根的可移植路径；项目外工具、模型和制品根才要求环境变量提供绝对路径。
- 压测工具 `-out-dir` / `-csv` / `-trace` / `-trace-out` 统一落到 `MAAS_GATEWAY_ARTIFACTS_ROOT` 或可执行文件同级的 `artifacts` 绝对目录，不再写入当前工作目录。
- `deploy/docker-compose.yml` 的构建上下文与仓库内挂载源改为相对 Compose 文件位置解析，不再要求每台设备填写仓库绝对路径；`Dockerfile` 与启动脚本的构建目标改用 Go 模块路径 `maas-smart-gateway/...`。
- `go.mod` 的 `go` 指令由 `1.27.1` 放宽为 `1.27`：补丁版本不引入语言特性，钉死补丁会让装有 1.27.0 的机器直接拒绝编译。
- 仓库卫生 CI 增加必需文件清单校验，并新增一条检查：源码、脚本、编排与运行配置中出现本机盘符绝对路径或用户家目录时直接失败。
- 14 个代表性源码文件顶部加入「模块边界声明」头注释（模块 ID / 职责 / 允许与禁止的改动范围 / 接口文档路径 / 改接口需同步哪份文档），让直接打开源码的人也能看到边界与契约入口。
- `docs/README.md` 文档地图增加 `INTERFACES.md` 与 `interfaces/`，并写明协作方式：只改自己模块时读本模块接口文档 + 总纲，不要通读其他模块源码。
- CI 从 4 步增至 5 步：新增 `Set up Go`（`go-version-file: go.mod`，避免 CI 与本机两套 Go 版本）与「结构校验」步；必需文件清单从 18 项增至 21 项（加入 `docs/INTERFACES.md`、`tests/structure-gate.ps1`、`tools/structurecheck/main.go`）。
- `tests/README.md`、`deploy/README.md`、`tools/README.md` 顶部补模块边界声明；`tools/README.md` 增补结构校验的用法。

### Fixed

- **修复 live fanout 候选配置的环境变量拼写**：`config/config.live-fanout-candidate.yaml` 的 L3 段（第 91/105/106/107 行）此前把占位符写作 `ROUTCACHE_L3_*`（少一个 `E`），与全仓其余位置使用的 `ROUTECACHE_L3_*`（`config.example.yaml`、`config.docker.yaml`、`deploy/docker-compose.yml`、`deploy/l3-dev.env`、`docs/interfaces/config.md`）不一致；而 `internal/config/config.go:1804-1823` 对**未设置且无默认值**的占位符是硬失败，因此按文档设置规范变量后加载该候选配置必然启动失败（`配置引用了未设置的环境变量: ROUTCACHE_L3_KNOWLEDGE_REVISION, ...`，共 7 个变量）。现统一为 `ROUTECACHE_L3_*`（10 处引用）。**未改任何键名、默认值、`delivery_mode` 取值与全局示例**，`config.example.yaml` 与 `config.docker.yaml` 行为不变。验证：`gateway -check-config` 对该文件由 exit=1 转为 exit=0（规范变量已设置），另两份配置前后均 exit=0；`go test ./internal/config/` ok。**历史可比性**：此前按该配置启动只会得到启动失败，不会产生任何实验数据。

- **live fanout 交付不完整不再在访问日志里记 200**（M11）：`serveLiveSubscriber` 在首帧写出时已提交响应头，此后上游流断裂或写帧失败时线上状态码只能是已提交的 200、无法更改，而访问日志的 `status`（同时是 `routecache_requests_total` 的 `status` 标签值）此前跟着记 200 ⇒ `/metrics` 上「交付不完整」与「成功」不可区分，报告的网关侧成功率会偏高。现两条分支的日志 `status` 一律记 **502**（与「响应头尚未提交」分支同码；客户端取消仍是 499，不受影响），`delivery_complete=false` 与 `error` 语义不变；错误帧 `json.Marshal` 失败时不再静默写空载荷帧，原因并入既有 `error` 字段。**线上状态码、HTTP 路由、响应头名与错误码 `code` 值一字未改**，M2 指标名与标签集合未动；这是 `docs/interfaces/api.md` 中「已提交的 HTTP 状态仍记录实际发送状态」的**口径收窄**（该规则保留给缓存回放路径，live fanout 的不完整交付改用合成码，与 499 的既有做法同构）。新增回归 `internal/api/live_stream_test.go` 的 `TestServeLiveSubscriberUpstreamBreakAfterHeadersIsNotLoggedAsSuccess`。**历史可比性**：此前含 live fanout 断裂的访问日志与 `/metrics` 快照，其 `status=200` 需按 `delivery_complete` / `error` 重新解读。

- **修正 live fanout 的缓存后端归属**（M11）：`serveLiveSubscriber` 对订阅者的首个帧写出无条件写 `ttft_metric_backend_id="cache"`，而订阅者字段会在 `finish` 里覆盖回 leader 的 `fields` ⇒ 流式 MISS 的 leader 请求（背后是真实后端实例）会把 TTFT 样本记进 `backend_id="cache"` 组，与 `docs/interfaces/api.md`「不得把样本归入 cache 后端」及 `metrics.md` 的标签契约冲突。现只在 `outcome=MERGE_WAITER`（本次请求自己没有跑后端）时写该键；`ttft_ns` 数值口径、M2 指标名与标签集合、HTTP 路由/响应头名/错误码均未变。**残留**：该路径 `first_visible_ttft_ns`（订阅者时钟）与 `first_visible_ttft_ms`（leader 时钟）仍不同源，属口径变更，需单独裁决后再动。

- **修正 service_curve 实验模式对陈旧负载的依赖**：默认 `legacy` 与只读 `shadow` 继续使用冻结历史积压和旧选点行为；显式 `output_only` 使用 Pick 时网关实时在途/预留工作量与完成样本校准的输出占比，并把网关未开始 decode 的流与新鲜后端 waiting 数取较大值，避免漏掉排队请求或重复累计。陈旧后端队列遥测会被忽略；不改容量、KV、取消释放或长请求公平保护。

- **非 live-fanout 的流式 MISS 缺失 SSE terminal event 空行**（M11）：`pipeStream` 读到 `[DONE]` 后会立即结束请求，未向客户端转发事件分隔空行。现在在 complete-replay 配置的 MISS 转发路径补齐 terminal delimiter，并按 LF / CRLF 输入保留对应 framing；stored hit、merge waiter 与 live-fanout 保持原路径。新增 MISS、STORED_HIT、MERGE_WAITER、complete_replay 与 live_fanout 的终止帧回归测试。

- **`OnRequestStart()` 无配对 defer ⇒ panic 会永久泄漏实例在途槽位**（M11）：在途 +1 与它的配对面分散在六条返回路径上，而**全包 0 处 `recover()`** —— panic 路径没有任何东西接管。后果不是"这一次请求错了"，而是"这个健康的实例从此被调度器与准入门无理由跳过"。修法：`inflightTicket`（配对且幂等）+ 全包唯一的 `recover()`（计一次 500，不重抛）。
- **客户端断开被记成 5xx**（M11）：发送段 `if r.Context().Err() != nil { break }` 只 break、不设 status，于是"上游回可重试状态码 + 客户端同时断开"时它掉进成功分支、把 5xx 写成最终状态码。这是唯一一处把取消记成服务端失败的地方。现按 **499** 收尾。
- **`tryReserve` 临界区内的 6 处 `fmt.Sprintf`**（M7）：拒绝在过载时是**主流路径**，每次拒绝都在锁内分配一份字符串。改为"判定在锁内、描述在锁外"（`reserveFailure`），`Detail` 内容逐字不变。
- **`Pick` 每次请求分配 5 个用不到的容器**（M7）：`overloadEval` / `overloadState` / `gateOnly` / `controlByInstance` / `budgetByInstance` 改为惰性分配——契约说"关闭时一次都不读"，读确实不发生，但**分配发生了**，而它发生在每一次请求上。
- **`scoreWith` 的 3 处无锁读 `s.cfg`**（M7）：写侧 `SetWeights` 持锁写同一个结构体，而 `scoreWith` **每候选调用一次** ⇒ 真实的读写并发，而本机 `-race` 不可用（cgo 缺失），靠工具发现不了。改为 `scoreConfigSnapshot()` 一次性取出（同时把 4 次加锁合并成 1 次）。
- **两个既有守卫测试是概率性通过的**（M16）：`TestQueueOffKeepsPickBitIdentical` 与 `TestNewMechanismsOffKeepPickBitIdentical` 比较的两个候选，成本分差**落在 tie 阈值之内** ⇒ 走的是加权随机抽签，而用例断言"两次选点必须一致" —— **实测 12/40 概率失败**。改为固定随机源（**未放宽任何判据**：仍要求选点与成本分 `math.Float64bits` 相等）。⇒ 此前任何一次"这两个用例通过"都不能当作证据。

- **容量感知评分（第 7 项）、真正的网关准入（第 8 项）、按「后端 × 输出档位」公平调度（第 9 项）**（跨 M0/M2/M7/M11/M12）：三项一起上，因为它们补的是调度链上三个不同的盲区——"这个实例吃得下多少"（用容量而不是当前分数衡量）、"这一台自己还剩多少额度"（每个后端独立预算，而不是一个全局口径）、"长短请求的构成有没有被调度改变"（按档公平，而不是只看总量均衡）。三项默认全关、互不替代，可以分别消融。
  - **容量感知评分**（`routing.strategy: capacity_aware`）：选点准则从加权成本换成 `work / capacity × kv_pressure_penalty`，其中 `work = running + queue_weight × waiting + token_weight × inflight_tokens / target_tokens`、`capacity` 是该实例的实时输出吞吐（`1000 / tpot`）。判据从"谁的分低"变成"谁先做完"：同样 6 条流，8ms/Token 的实例剩余时间只有 14ms/Token 的 **57%**，压进一个标量时看不出区别。吞吐来源按「新鲜观测 → **上一次有效值** → 集群中位数 → 配置下界」四级回退，**无新样本时保留上一次有效值**（`throughput_ttl_ms` 保鲜期，默认 10 秒），不立刻回退集群平均值——立刻回退会让同一批决策内部的排序基准不一致。KV 压力做成**软惩罚 + 硬过滤**两条：软惩罚 `1 + slope × min(1, kv_usage / threshold)`，到阈值即移出候选集（进入/恢复阈值成对给出，默认 0.90 / 0.80），无 KV 信号时软惩罚**精确等于 1.0**、硬过滤整条跳过。**本段没有 `enabled` 键**：开关就是 `routing.strategy`，不选它时 `routing.capacity` 一次都不会被读到。
  - **真正的网关准入**（`routing.admission`）：每个后端独立维护三项预算——`max_waiting_requests`（**queue gate**）、`max_inflight_tokens` 与 `max_decode_streams`（**capacity gate**）。两道门分开判定、**分开计量**：前者该削峰或换后端，后者该扩容，合并成一个数字就回答不了这个选择。预算在 `tryReserve` 里**原子预留**——只做读检查会让一批并发决策同时读到"还没到预算"然后一起涌进去；按实例的 `overrides` 是**逐字段**覆盖 `default`，只写一项不会把另外两项的限制静默取消。全部候选都被门挡住时可以回退（`fallback`：默认 `off`，可选 `p2c` / `least_pressure`），后两者**绕过准入门、允许预算被超出**——正因为如此默认关闭，是否付这个代价必须显式声明。
  - **按档公平调度**（`routing.fair_share`）：为 `{实例} × {short, medium, long, xlong}` 的每个组合维护赤字计数，用 DRR 分配**放行机会**。它治的是"只在总量上做均衡"掩盖的那类失真：一个把长输出请求系统性挪给快节点、把短请求挪给慢节点的策略，总量口径看起来有收益，而按输出长度分层的口径仍然失败。`instance_weights` 只提供**按实例**的权重并对所有档位一致地缩放，因此"快节点多拿一些"与"各实例的档位构成与整体到达构成一致"可以同时成立；**刻意不提供按档位的权重**（单独缩放某一档正是本机制要消除的失真），权重必须为正——0 或负数在加载时即失败，因为权重 0 会让该实例永远拿不到放行机会，而配置看上去只是"权重小一点"。
  - **新增 5 个 Prometheus 指标**：`routecache_admission_gate_total{instance, gate, dimension}`（`gate` ∈ `queue` / `capacity`，`dimension` ∈ `waiting_requests` / `inflight_tokens` / `decode_streams`）、`routecache_admission_reserve_rejected_total{instance, reason}`、`routecache_gateway_gate_rejected_total{model, reason}`、`routecache_decode_seconds{model, class}`、`routecache_decode_tpot_seconds{model, class}`，**只新增，未重命名或修改任何既有指标的名字与标签集**。
  - **修掉两个计量缺陷**：① 网关级拒绝此前被写进 `backend_rejected_total` 的 `instance` 标签、传的却是**模型名**（同一个标签里混装"实例 ID"与"模型名"两种语义，按 `instance` 聚合时会把一个模型名当成一个后端实例），现改走独立的 `routecache_gateway_gate_rejected_total{model, reason}`，`instance` 标签**只放真实实例 ID**。② `Pick` 失败与重试路径上的剔除**此前一条指标都不记**——包括 `tryReserve` 的三类预留失败（并发满 / Token 预算满 / Token 速率满），整类拒绝在 `/metrics` 上不可见、只能去访问日志里读一段中文文本；现在失败路径也记录剔除，`pickForRetry` 在错误时同时带出 `Decision`（**返回签名不变**）。
  - **让"TPOT 变化里有多少是排队造成的"变得可回答**：既有的 `routecache_tpot_seconds` 分子里混着网关排队时间，高负载下这段等待可以与被测的 decode 时间同量级。**`tpot_seconds` 的名字、标签与数值语义一字未改**，新增的 `decode_seconds`（纯解码墙钟时长，首 Token → 末 Token）与 `decode_tpot_seconds`（纯解码 TPOT）与它并存，`decode_seconds` 与既有的 `queue_wait_seconds` 相加即这段请求在网关侧的总停留时间。访问日志同步新增 `decode_ms` 与 `tpot_pure_ms`，**只在算得出来时写入**（输出 Token 数 > 1 且剥离排队后仍为正），算不出来时字段不存在而不是写 0——写 0 会把"测不出来"混进"解码耗时为零"。
  - **诊断与启动日志**：`/debug/instances?explain=<model>` 的每个候选新增 11 个容量打分字段，顶层新增 `capacity` / `admission` / `fair_share` 三个对象（**纯新增字段**；未启用时给 `{"enabled": false}` 而不是一组空表——空表会让人以为"机制开着但还没有样本"）。启动日志事件 `routing_strategy_mode` 新增 `capacity` / `admission` / `fair_share` 三个字段（各自的 `*Description()`；策略不是 `capacity_aware` 时 `capacity` 打印 `off(strategy=...)`，这同时证明"这一轮没有读这段配置"），**事件名与既有字段名一字未改**。
  - **向后兼容**：`routing.admission.enabled` 与 `routing.fair_share.enabled` 默认 `false`；`routing.capacity` 段没有开关，但只在 `strategy: capacity_aware` 时被读到，其余策略下选点、成本分与候选集与改动前**逐位一致**。**未改动任何 HTTP 路由、响应头名或错误码 `code` 值。**
- **动态覆盖前缀亲和（用户 8 项 TPOT 方案的第 5 项）**（跨 M0/M2/M7/M11/M12）：前缀亲和能改善 TTFT，但会把大量相同前缀的请求**持续引向同一个实例**，把那个实例的 decode 压力推高——省下的 prefill 时间被它自己造成的排队吃回去。本项按「实例 decode 压力相对**集群中位数**的倍数」缩放亲和奖励。
  - 判据：`decode_pressure = effective_tokens_inflight × TPOT`（TPOT 优先取流式进行中的瞬时值、回退 EWMA，与 M11 推给 M2 的 `instance_decode_pressure_seconds` 同口径；工作量含未提交的预留，与 Token 预算判定同一口径）。取**相对倍数**而不是绝对值：集群规模、实例规格、模型大小都会改变绝对量级，只有「比同集群其它实例慢多少」才可跨环境迁移。集群中位数只统计**算得出来的**实例（与 `freshMedianTTFT` / `freshMedianTPOT` 同理：算不出的不等于压力为 0，算进去会把基准压低、让正常实例被误判为超阈值）。
  - 三条规则 + 一条协同：倍数 `≤ 1.2` 保留亲和；`1.2~1.5` 线性降权（从 1.0 降到 `floor_factor`，默认 0.2）；`≥ 1.5` **打破亲和（系数 0）**；过载门判定该实例过载时**直接打破**（模式记 `overload`，与按倍数判定的 `break` 分开计数，因为两者处置方式不同）。**压力或基准算不出来时系数为 1.0（`no_signal`、不干预）**——冷启动必然走这条路径，把未知当成「压力很高」会无理由地关掉亲和。
  - **报告里能把「前缀命中收益」与「TPOT 过载保护」分开呈现**：最终生效值 `AffinityNorm = AffinityRaw × AffinityGate × AffinityOverrideFactor`，三层**分开记录**（`ScoreBreakdown` 新增 6 个字段、访问日志新增 7 个字段、M2 新增 2 个指标）。只记录最终值会让两种机制互相抵消且无法归因——亲和收益下降时看不出该扩容（整体忙）还是该削峰（decode 压力相对高）。
  - **与既有机制协同而不是重复实现**：过载门负责「该不该剔除」（硬过滤），本项只负责「亲和奖励系数」；它只读 M7 自己的状态机，不重复实现任何剔除判定。
  - 新增 2 个 Prometheus 指标 `routecache_affinity_override_total{model, mode}`（`mode` ∈ `off` / `keep` / `reduce` / `break` / `overload` / `no_signal`）与 `routecache_affinity_override_factor{model}`，**只新增，未重命名或修改任何既有指标的名字与标签集**。
  - **向后兼容**：`routing.affinity_override.enabled` 默认 `false`。关闭时集群压力中位数**一次都不算**、覆盖系数精确为 `1.0`、`AffinityNorm` 仍是 `raw × gate`，选点与成本分与改动前**逐位一致**（`TestAffinityOverrideOffKeepsCostBitIdentical` 断言 `math.Float64bits` 相等，并故意塞入「阈值 1.0/1.01 + 1000 倍压力差」这类一旦被读到就必然改变结果的配置）。
  - 冒烟（本机 Mock：mock-a 120ms/8ms、mock-b 260ms/14ms；`/debug/instances?explain=` 采样）：关闭时每个候选恒为 `mode=off / factor=1 / pressure_ms=0 / cluster_ms=0`；开启后**单实例压力**下该实例 `mode=break / factor=0 / pressure=15268.8ms / 中位数=7634.4ms / ratio=2.00`，**双实例压力**下较慢的那个 `mode=reduce / factor=0.893 / pressure=13904.2ms / 中位数=11211.7ms / ratio=1.240`、较快的那个 `keep / ratio=0.760`。`/metrics` 两轮对照：`affinity_raw` 的 sum 与 count **几乎完全相同**（21.926 vs 21.925，n=22），而 `affinity_override_factor` 从恒 1.0 变成均值 0.739、`affinity_override_total` 出现 `break=4 / reduce=6 / keep=12`——前缀命中收益本身没变，被削掉的量可以单独读出。访问日志里三层恒等式 `raw × gate × factor == effective` 22/22 一致，最小 factor = 0。⚠️ 这是**机制验证**，短时长数据不作为性能结论。

- **网关排队与背压（用户 8 项 TPOT 方案的第 6 项）**（跨 M0/M2/M7/M11/M12）：高负载下不再无条件把请求继续推给后端——后端没坏、只是此刻满了，而这恰恰是最不该继续灌流量的时刻。网关侧加一层**有界等待队列**后，选点因「全候选都忙」失败时不再立刻回 503。
  - 请求路径：`Pick` 成功 → 直接发送（**完全不进队列**，与改动前逐位一致）；`Pick` 返回 `ErrAllAtCapacity` → 入队等一次重新派发的机会；队列满 → **429**；等待超过上限 → **503**；被放行但仍失败 → 重新入队直到超时；其它错误 → 交给既有映射（队列不介入，坏了不是容量问题）。
  - 短/长两个队列（`short` = 输出档位 short/medium，`long` = long/xlong），默认容量 256 / 64。长队列单独设容量：一条 1024 Token 的请求在队列里占用的时间与资源都远大于一条 32 Token 的请求，共用一个计数会让长请求把等待位占满、把短请求挡在门外。
  - **短请求可优先，但给长请求保留最低份额**（默认 0.2）：每次放行给额度加该份额、放行长请求时减 1（上限 1），长期份额收敛到配置值；无这条约束时，持续有短请求到达会让长请求永远排不到队。放行之间按 `retry_interval_ms`（默认 50ms）节流——一次容量释放若唤醒全部等待者，它们会同时重新选点、同时失败，等于把后端的瞬时竞争原样搬进调度器。
  - **每实例 Token 速率限制**（按 Token 而不是请求数计的惰性补充令牌桶）：一条 1024 Token 的请求与一条 32 Token 的请求对 decode 的占用差一个数量级，只按请求数限速挡不住它们。判定与扣减发生在 `tryReserve` 里，与并发名额、Token 预算在**同一个原子步骤**内完成；单次需求超过桶容量时按桶容量消耗而不是永久拒绝（否则大请求永远失败）。整条规则跟随 `routing.queue.enabled`——合成一个开关之后「这轮实验开没开背压」在配置里一眼可见。
  - **429 与 503 的语义划分**（不是措辞问题，而是「已经发生了什么」）：队列满 → 429（请求**根本没进队列**，网关侧等待位不够，退避后重试即可恢复）；排队超时 → 503（请求**排了队但等不到容量**，后端确实过载，要扩容或降载）。**未新增任何 `code` 取值**：两个新构造器复用既有的 `rate_limit_exceeded` 与 `backend_overloaded`（错误码集合是对外契约，`tests/contract_openai_sdk.py` 与下游脚本依赖它）。
  - 新增 3 个 Prometheus 指标 `routecache_queue_wait_seconds{model, class}` / `routecache_queue_rejected_total{model, class, reason}` / `routecache_queue_depth{class}`，**只新增，未重命名或修改任何既有指标的名字或标签集**。新增 `FilterReason` 取值 `实例 Token 速率已达上限`（既有九个字符串一字未改）并计入 `allAtCapacity` 的「忙」族 → **503 而不是 502**。
  - **不在已经输出首 Token 后重试**：核实结论是**既已满足**。重试的边界划在「发出请求 → 收到响应头」这一段（`shouldRetry` 的判定顺序里第 6 条即「流式已开始」。实际实现上重试只发生在 `adapter.Do` 返回之后、`pipeStream`/写响应体之前），队列内的重新选点同样发生在任何字节发给后端之前。`TestNoRetryAfterFirstToken` 守住这条。
  - **不使用 hedging**：核实结论是**未使用**（全仓 `grep -i hedg` 无任何匹配，网关根本没有对多个后端同时发送的实现）。`TestNoHedgingSingleUpstreamCall` 守住它的外部可观测后果——断言的不是调用次数而是**两次上游调用的时间区间不重叠**：只看次数无法区分「先失败再重试」与「同时打两份」，而后者正是会加重 decode 竞争的那个。
  - **与既有机制协同**：SingleFlight（M8）在 `Pick` 之前、队列在其后，互不影响；M10 限流在鉴权之后、队列之前，两者互不感知，访问日志用 `rate_limit_dimension=gateway_queue` 与 `queue_reject=queue_full` 把「租户限流」与「网关队列满」分开；跨节点重试（M11）发生在「上游失败之后」，与队列等待时段不重叠。
  - **向后兼容**：`routing.queue.enabled` 默认 `false`。关闭时**不构造队列、不起任何 goroutine**、`tryReserve` 里速率那一整条跳过、`Pick` 失败仍然**立刻**返回 503（`TestQueueDisabledKeepsImmediate503` 断言耗时 < 500ms）。`TestQueueOffKeepsPickBitIdentical` 断言关闭时 `math.Float64bits(cost)` 逐位相等，并故意塞入「速率 1 Token/s、突发 1 Token」这类一旦被读到就必然改变结果的配置。
  - 冒烟（本机 Mock，实例并发上限压到 1、两个实例共 2 个名额、`max_wait_ms=300`、队列容量 1/1）：**排队开启** → `{429:3, 503:1, 200:2}`，错误码 `{rate_limit_exceeded:3, backend_overloaded:1}`，`Retry-After` 4/4 齐全；`/metrics` 出现 `queue_rejected_total{class="xlong",reason="queue_full"} 3` 与 `{reason="wait_timeout"} 1`、`queue_wait_seconds_count=1 / sum=0.3004`；访问日志 `queue_reject={queue_full:3, wait_timeout:1}`、`queue_lane=long`。**排队关闭**（同并发上限）→ `{503:4, 200:2}`，**没有任何 429**、没有 `queue_*` 字段。全部四组 `rows_with_retries = 0`。⚠️ 这是**机制验证**，短时长数据不作为性能结论。

- **长短请求分池（用户 8 项 TPOT 方案的第 4 项）**（跨 M0/M2/M7/M11/M12）：按**预计输出长度**把请求分成四档，让不同长度的请求不再共用同一套调度逻辑。
  - 档位口径：`short <128`（TTFT、队列长度）、`medium 128~255`（TTFT 与 TPOT 平衡）、`long 256~1023`（TPOT、剩余 Token、decode 容量）、`xlong ≥1024`（独立实例池或严格 Token 配额）。**档位名与 M14 `loadgen -length-mix` 的档位表逐值对齐**（其内置 `max_tokens` 为 96/192/384/1024），因此按档统计时压测 CSV 的 `length_tier` 与网关侧档位同名同义，不需要任何映射表。
  - 预计输出长度沿用既有口径（`max_tokens` 优先，缺失/畸形时用 `default_output_tokens`）：**无法准确预测时用 `max_tokens` 作为保守估计**，方向偏大是安全方向——高估让调度更早避开积压节点，低估会让一条 1024 Token 的请求以「短请求」身份进入短档池、把那个池的 TTFT 一起拖垮。后续按模型与历史完成长度修正时只改这一处的输入，档位分类本身不动。
  - 每档有自己的权重（默认各档正向权重之和仍为 1.0，因此各档成本分可直接比较）：短档把预算全给 `ewma_ttft` 与 `queue`，长档把 `tpot` / `decode_queue` / `decode_tokens` 加到 0.40，超长档进一步把 TTFT 压到 0.05、TPOT 提到 0.25。
  - 超长档两条规则（各自可选）：`xlong.endpoints` 指定**专属实例池**（池外实例硬过滤剔除，原因是拓扑约束而不是实例故障）；`xlong.token_budget_per_instance` 给**严格 Token 配额**，与并发名额一起在 `tryReserve` 里原子预留——只在硬过滤里做读检查，一批并发超长请求会同时读到「额度还剩一点」然后一起涌入。
  - **与既有机制协同而不是重复实现**：拥塞态「只接短请求」仍然只由三级过载门的 `CongestedMaxOutputTokens`（默认 256，与分池的中/长档边界同口径）负责；分池不判断「实例忙不忙」。每档权重里保留 `prefix_affinity`，亲和继续生效，而池约束是硬过滤、发生在亲和打分之前，因此不会被亲和破坏。硬过滤顺序固定为「基础硬过滤 → 分池 → 过载门」。新增的 `不在超长档实例池` / `超长档 Token 配额已满` 两个剔除原因计入「忙」族，映射 **503** 而不是 502。
  - 新增 1 个 Prometheus 指标 `routecache_output_class_decisions_total{model, backend_id, class}`（**只新增，未重命名或修改任何既有指标的名字与标签集**）：`route_decisions_total` 只能回答「总共去了哪几台」，回答不了「**长请求**去了哪几台」，而分池的全部命题都在后半句上。分池关闭时同样记录——档位分类是一次纯分类，两轮对照实验的按档分布必须来自同一个口径。
  - **向后兼容**：`routing.output_pools.enabled` 默认 `false`。关闭时权重取 `Config.Weights` 原值、候选集合不变、Token 预算不变，选点与成本分与改动前**逐位一致**（`TestOutputPoolsOffKeepsCostBitIdentical` 断言 `math.Float64bits(cost)` 相等，并在关闭状态下故意塞入「若被读到就一定会改变结果」的池与配额）。
  - 冒烟（本机 Mock：mock-a 120ms/8ms、mock-b 260ms/14ms，两者均 `-tokens-min 1024 -tokens-max 1024`；回放混合长度轨迹子集 400 条 = 预热 40 + 计量 360，四档占比 30/20/40/10）：**分池关闭**时超长档按成本自由分摊 `mock-a 19 (52.8%) / mock-b 17 (47.2%)`；**分池开启**（超长档实例池 `["mock-b"]`）后 `mock-a 0 (0.0%) / mock-b 36 (100.0%)`，且 `/metrics` 出现 `backend_rejected_total{instance="mock-a", reason="不在超长档实例池"} 39`。四档实测输出长度两轮都**逐条钉住** 96/192/384/1024（`completion_tokens` 的 min=p50=p95=max），各档实测占比与计划一致（30.00% / 20.00% / 40.00% / 10.00%），360/360 成功、0 失败。⚠️ 这是**机制验证**，短时长数据不作为性能结论。

- **TPOT 感知路由与 decode 负载采集**（跨 M0/M2/M4/M5/M7/M11/M12）：每个实例新增五个 decode 负载信号——EWMA TPOT、decode 队列长度、当前生成 Token 数、长请求占比、KV Cache 使用率；M7 成本函数在既有五项之上新增 `TPOT` / `DecodeQueue` / `DecodeTokens` / `LongRequest` 四项权重，使「长输出请求优先发给 TPOT 低、decode 队列短的实例」成为可配置的调度行为。新增五个 Prometheus 指标（`instance_ewma_tpot_seconds` / `instance_decode_queue_depth` / `instance_decoding_tokens` / `instance_long_request_ratio` / `instance_kv_cache_usage_ratio`），**只新增，未重命名或修改任何既有指标的名字与标签集**，因此既有 Grafana 看板与历史时序数据不受影响。
  - 平滑口径与既有 EWMA-TTFT **完全一致**：同一 `alpha`（`routing.ewma_alpha`）、首个样本直接作为初值、失败与取消的请求永不贡献样本。
  - TPOT 的唯一普适来源是**网关请求路径**（M11 本已算出该值用于 `tpot_seconds` 直方图），不依赖后端是否暴露指标；M5 另外采集后端 TPOT（vLLM 直方图 / llama.cpp 累计计数）作为兜底。
  - **信号不可得时一律标记为无效并按「不确定」（归一化 0.5）参与打分，绝不清零**——清零会把忙碌实例误判成「decode 最空闲」从而吸走全部流量。
  - 四项权重默认 **0（关闭）**，此时成本分与选点与改动前逐位一致（三个回归测试守着）。
  - 实测：本机 Mock 暴露不到 TPOT 指标，llama.cpp b11050 不暴露 KV Cache 使用率与当前生成 Token 数；这两类「引擎不提供」按预期单列，不计入既有「指标有效率 > 99%」口径（decode 字段单独统计）。

- **采集失败告警的去重被成功路径清空**（M5）：旧行为是「HTTP 200 就清除去重状态」，于是「取到响应但一个字段都没解析出来」这类失败**每轮都重新告警**（实测 5 秒一条），与接口文档「禁止每次失败都打、用去重后的 `logOnce`」直接冲突。现在只有真正解析出字段并写入信号才清除去重状态。告警语义未变，变的是频次。
- 添加代码所有者、Issue 表单、仓库卫生 CI、相对路径优先的本地开发说明和文档工具固定依赖清单。
- 合入 RouteCache Gateway 实现（提交 `cd78c7b` + `1837d9b`）：网关入口、Mock 后端、多级缓存、动态路由、前缀亲和、可观测性、限流与重试，以及压测工具和三套验证脚本。
- 新增 `MAAS_GATEWAY_GO_BIN`、`MAAS_GATEWAY_LLAMA_EXE`、`MAAS_GATEWAY_LLAMA_MODEL` 三个可选绝对路径环境变量，供脚本与真机相位使用。
- 建立「模块边界 + 接口文档」协作体系：新增总纲 `docs/INTERFACES.md`（含模块地图、铁律、任务路由表、数据流、已知契约偏差、文档索引与固定骨架），以及 `docs/interfaces/` 下 17 份模块接口文档（每份固定四段：职责与边界 / 对外接口 / 禁止事项 / 变更记录）。目的是让「只做某一个模块的改动」变成只读自己模块 + 按接口文档调用别的模块，而不必通读全仓源码。
- 补全 agent 入口：`AGENTS.md` 重写为唯一权威入口（模块边界列为第一条规则），并新增 `CLAUDE.md`、`.github/copilot-instructions.md`、`.cursor/rules/module-boundaries.mdc`、`.clinerules`、`.windsurfrules` 五个薄壳，薄壳只放最小规则 + 指向 `AGENTS.md`，不复制规则正文。
- 新增零依赖结构校验工具 `tools/structurecheck`（含 7 个单元测试 `main_test.go`）：校验总纲与各模块接口文档的必需章节、源码边界声明头、agent 薄壳，以及 Markdown 链接与锚点可达；根目录只从 `-root` 或 `MAAS_GATEWAY_PROJECT_ROOT` 取并校验为绝对路径，刻意不提供「从当前目录往上找」的兜底。
- 新增 `tests/structure-gate.ps1`，把结构校验挂进 `tests/run-all.ps1` 的第 1 项（纯静态检查，排在所有需要服务的套件之前）。
- 新增 `tools/README.md` 工具模块说明，并在 `tools/structurecheck`、`deploy/README.md`、`tests/README.md` 顶部补「模块边界声明」头。
- 建立 D1–D11 契约偏差审计记录，后续修复状态与处置依据统一维护在 `docs/INTERFACES.md`。

- 修正语义缓存验收语料的一处**内部矛盾**：`unit` 类别锚点 `unit-l1-ttl` 的 hard negative「L1 的 TTL 是 30 分钟」被折算成 1800 秒，与 `cache-layer` 类别锚点 `cl-l2-ttl` 的 hard negative「L1 缓存 TTL 是 1800 秒」归一化后槽位签名逐字相同，门禁按顺序回放时后者命中前者，产生 1 个假阳性并同时打掉 FPR / Precision / hard-negative / 内容层错答四项门槛；该条改为量级变异「L1 的 TTL 是 300 秒」（改内容源后重新生成，不手工改 JSONL），unit 轴 18 条 hard negative 全部复查无撞车。修正前的 576 行语料保留为 `data/semantic-cache/echo32-acceptance-before-unitfix-20260924.jsonl` 作审计追溯。复验后门禁六项全过。
- 完成 D1–D11 契约偏差修复：补齐配置样例、统一 Go module 命名、记录实例错误、规范 GPU 比例指标与缓存状态枚举、修正上下文预算单位和默认值说明，并统一 Mock 容量参数为 `queue-threshold=16` / `max-inflight=200`；相关看板、脚本、测试和接口文档同步更新。
- 修正文档联系表工具在归档后的默认制品目录，并拒绝相对输入路径。
- 移除 `tests/`、`deploy/` 与 `config/config.real*.yaml` 中写死的本机路径（共 11 个文件、约 30 处），仓库内路径改为从脚本自身推导的项目根解析，换机器、换盘符后行为一致。
- 移除 `tests/` 下对当前工作目录的隐式依赖（`.\bin\...`、`artifacts/...`、`(Get-Location).Path`），改为相对已确定的项目根解析。
- 修正 12 个压测脚本中的 `loadgen.exe` / `gateway.exe` / `baseline.exe` 错误名称，并清理 PowerShell 脚本改名后的过期引用。
- 修正 PowerShell `Start-Process` 在项目路径含空格、中文或括号时拆分 `-config`、CSV 和模型路径的问题。
- 补回 README 中被覆盖掉的「跨设备路径规则」章节，并补齐被误删的环境变量说明。
- 清理误入版本库的 Python 编译产物 `tools/documents/__pycache__/`。

