# L3 语义缓存验收入口（M16 测试与验证）

原生八 keyword 规模验收通过计划 `native_index_bootstrap` 绑定公开适配器 `bootstrap(diag,stage)`，在初建/再建空 collection 时由新 Gateway 后台维护产生真实八项 PUT 收据（0 chat/0 fixture），不手工补索引。共用 `NativeIndexProxy` 透传并保存 body 原文/SHA、状态、脱敏 headers、peer及 Gateway 实例/bin/config 身份，关闭线程/端口后再校验。再建启动新的 Gateway 实例，Qdrant 重启核原有 schema；每档和恢复另核八项 keyword 点数、全八字段组合匹配/逐字段不匹配与全量分页 ID。要求完整新 v2 原生 source，保留 `profile_identity_version` 但不建第九索引；拒绝混入手工索引/强制阈值计划。接口见 [M16 契约](../../docs/interfaces/tests.md)。

原生索引响应可有 `Content-Encoding:gzip`：代理保持原始编码 body 与 headers 透传，只为 JSON 收据判定有界解压，分别保存 encoded/decoded 哈希。未知编码、坏 gzip/JSON 明确失败；解析失败也必须关闭代理并保存失败 manifest、原 journal SHA 和首因，不能遗漏关闭物证或改写旧失败。

新计划可设 `inventory_deltas=true`：首份完整 files，其后保留同 base 的校验哈希、变化/删除条目和完整扫描元数据，`storage_diagnostic.read_inventory(path)` 可重建，缺测/null/旧证据均保留。扩档前宿主空闲卷至少 2 GiB、可用物理内存至少 6 GiB，缺测拒绝分配；全部临时环境须显式在本轮根并记录实际创建/清理。Go cache/temp churn 只在显式 build 观察窗口和登记 temp 子树有限重采，不假借 optimizer。

仅登记 Go churn 的重采允许最多八次整树扫描、七次 0.25 秒等待，扫描 I/O 另计；首次慢扫描的 null/partial 先留存，未知项仍首轮失败。所有进程用 `diag.register_process` 登记原 Popen handle 身份；兜底重新 poll 和核对创建时刻，已退出不杀、身份缺测/复用拒杀。Windows 强制只用原 handle，因未知后代未确认而永久拒绝清理并判失败；正常信号路径不变。清理前调用 `diag.assert_cleanup_safe()`，模块 `cleanup_owned` 同时检查登记进程的永久拒绝标志，不能因父后来退出而删除 runtime。

若 null 总量对应的非原子 `partial_logical_bytes` 已达到观察阈值，保留原始缺测并永久停止，不等重扫变小再通过。它可能混入跨时刻旧/新路径，不能当作严格瞬时下界或实际瞬时越硬证明；记录 `actual_instantaneous_hard_crossing_proven=false`。

Qdrant 启动 load 可同步清理 `temp_segments` 父目录。原 runner 在同一采样锁内 spawn/register/arm 原 Popen 创建身份，仅在 `/readyz` HTTP200 前对当前自有 collection/显式 shard0 的该父目录 `directory_walk` errno2/WinError3 保存 null 后有限重采；READY后同锁关闭。子路径、别 collection/shard/root、其他操作、权限、链接与未知项仍失败，不能拿 READY 洗掉首因，也不泛化 optimizer 窗。旧8192失败和新完整重跑分开留存。

完整 payload 规模计划使用 `source_mode="native_full_payload"`，来源为冻结的四条原生 profile（完整编码答案、围栏、TTL及其他字段原样保留）。默认 `write_batch_size=128`，逐档确认实际总点数、全部唯一 ID、完整 payload 字节分布/精确内容与有限 512 维向量，重启后同样全量核对；容差固定 `2e-6`。分页及输入批次有独立记账，8192 点使用可重建规则、流式哈希和四源样本，不重复保存全文。完整 payload 复制不进入独立语义评测分母。

匹配版本的 `.atomicwrite` 加六位字母数字是临时目录，内部 `tmpfile.tmp` 在提交后移动并清理。仅本组 collection 内这个已知布局的 ENOENT可有限重采，先保留 null/部分清单和真实操作；普通目录、权限、链接或持续缺测仍失败，消失后的类型不猜测。旧失败组保留。

原生 profile 持续写回时，同一采样器只对已登记 collection、规范 segment UUID、`payload_index/000001.log` 至 `999999.log` 的已验证 WAL 周转 ENOENT有限重采；其他目录、文件名、权限或根不放宽。分配 open 的确切 ENOENT须附先前单链接普通文件 lstat 证据，先持久化 null 总量/部分清单；辅助分配查询失败仍为 null，不伪造逻辑零值。适配器每次 Python HTTP 前调用 `Diagnostic.check()` 等待同一采样锁，已取得资格的调用和服务端后台活动仍可能推进。

同一严格位置/操作规则现按匹配源码分类 SST、旧 MANIFEST、旧 OPTIONS 和限定 numeric/OPTIONS `.dbtmp` 生命周期，分开记录 kind；固定控制文件、ldb/blob/信息日志及未知项不纳入。shard 由计划显式登记（本轮仅 `registered_shards=["0"]`），不自动发现目录。真实 SST unlink/AllocationSize 竞争、链接和持续缺测反例均有测试；missing 仍先记 null 后有限重扫，不反改旧失败。

每档清单记录自有进程 CPU/工作集与宿主可用物理内存，缺测为 null；新 JSON 默认紧凑。默认索引序列、独立强制索引与条件性 4096/8192 扩档分别冻结/授权，普通正式性能入口继续关闭。具体 source API 与验收字段见 [M16 契约](../../docs/interfaces/tests.md)。

独立存储诊断（仅在已有明确预算授权和冻结计划时使用）：

```powershell
python tests/l3-acceptance/semantic_perf.py --storage-diagnostic --budget-root <绝对独占产物根> --diagnostic-plan <绝对冻结计划JSON> --out <绝对新组目录>
```

此模式只启动独占 Qdrant，复用既有文件计量和进程组；全产物根计入独立 1 GiB 上限，768 MiB 提前停止，默认每 0.25 秒加扫描耗时采样。计划明确二进制哈希、四条真实 512 维向量及来源、配置、单因素请求差异、每阶段分配估算/收尾余量和点数阶梯。生成阶段文件清单、连续预算样本、事件、配置/恢复/删除物证与失败不可覆盖的摘要。逻辑长度和 AllocationSize 分开，缺测为 null；扫描非原子、最大观测值不保证瞬时峰值，卷空闲差仅辅助。reparse/硬链接、未知标记/目录和退出未确认会拒绝清理。正常信号退出与有限强制兜底分别记录。四向量复用扩点不是独立语义样本。该模式不修改原 512 MiB 实验身份，也不解除普通性能门禁。

行为回归：`python -m unittest discover -s tests/l3-acceptance -p test_storage_diagnostic.py -v`；不启动语义服务。

诊断计划的 `write_batch_size` 缺省保持整档批量；单点写须作为另一个冻结组。删除竞态的缺测样本先原样保留 null，仅在禁止新增分配的 DELETE 窗口有限重采；权限/归属错误和持续缺测判失败。子进程移除全部 `QDRANT*` 覆盖并固定 `RUN_MODE=development`；这属于历史已知配置重建，不证明旧环境逐位相同。

`index_probe` 是完成增长后的独立索引生命周期探针，必须验证实际向量及 payload 索引，不能只检查 green。可选 `capture_layout_changes` 在索引窗口复用原扫描留额外完整清单，默认最多 4 份；观测不到短暂重叠时如实缺测。`compact_inventory` 保留同样的完整字段和 null，仅节省新证据 JSON 空白。恢复证据记录全部点的预期/实际 canonical 摘要、payload/ID 摘要与逐向量容差检查。

<!-- --- 模块边界声明 --- -->
<!-- 模块: M16 测试与验证 (tests/)                                    -->
<!-- 接口文档: docs/interfaces/tests.md                               -->
<!-- 生效范围: tests/l3-acceptance/ 全目录                             -->
<!-- 允许修改: 本目录下的脚本与用例                                    -->
<!-- 禁止修改: 被测源码、config/ 下既有配置、生产阈值与隔离规则         -->
<!-- 改接口时必须同步: docs/interfaces/tests.md 的「对外接口」与「变更记录」 -->
<!-- --- -->

本目录是 **L3 语义缓存的最小可复现验收入口**：用本机已有的 llama.cpp + GGUF 模型 +
Qdrant + Mock 仿真后端，跑通「真实 Embedding / 真实向量检索 / 真实 Reranker ＋
Mock 推理后端」的 L3 功能路径，并把逐请求证据落盘成可复核的 JSON。

## 边界（每次引用结论时都要带上）

- 这里验证的是**功能路径**：真实语义组件 + Mock 推理后端。
  它**不等于**真实生成答案的安全性验收，也**不是**性能验收，**不构成 50/30 达标**。
- 默认评审入口（`deploy/docker-compose.review.yml` + `config/config.review.yaml`）的 L3
  **保持关闭**；本目录不修改它，也不引入任何默认的大模型下载。
- 本目录不修改生产阈值默认值、隔离规则、路由或 Mock 参数；它只在本轮**派生**一份
  临时配置（写到产物目录），不写回仓库。

## 依赖

动态停止与有限排空可独立验证，不需要下表的语义组件。先在仓库根构建当前 loadgen，再运行小型后端测试（输出目录必须为全新目录）：

```powershell
go test ./tools/loadgen -count=1
go build -o tmp/control-check/loadgen.exe ./tools/loadgen
$env:LOADGEN_CONTROL_BIN = (Resolve-Path tmp/control-check/loadgen.exe).Path
$env:LOADGEN_CONTROL_ARTIFACTS = Join-Path (Resolve-Path tmp/control-check).Path 'fresh-run'
python -m unittest discover -s tests/l3-acceptance -p test_client_control.py -v
python -m unittest discover -s tests/l3-acceptance -p test_semantic_perf.py -v
```

六类场景为正常及默认路径、运行中停止、排空超时、重复停止、原始失败与中止并存、runner 模拟预算事件；最后一种明确标注 `test_event=true`，不表示真实存储超限复现。`requests_control.json` 是客户端控制账本，`runner-result.json` 是父进程复核；`backend-stop-observation.json` 是后端在停服入口检查实际文件的结果。停止确认后新增资格必须为 0，计划数等于未派发加已获资格，已获资格等于各类终态之和。两级文件、管道 FINALIZED 事件和实际退出全部核对后才允许停自有服务。

该入口同时留存二进制哈希、自有 PID/端口及异常路径物证。HTTP 200 仍须输出完整且有效；CSV/实时流按 `run_id + trace_index` 对账，并核对诊断关闭摘要及退出码。正常物证派生的篡改/缺失/写入失败负例不增加请求；无响应与真实 stdin 断管使用无 HTTP 的小型子进程，有限兜底及强杀只验证失败收尾，不能算控制完整通过。A–F 总计仍为 54 条计划（含默认路径 6 条），不是性能负载。

`-control-stdin`、`-drain`、终态和退出码见 [M14 契约](../../docs/interfaces/tooling.md)；runner 期限、兜底和产物见 [M16 契约](../../docs/interfaces/tests.md)。控制通过与性能通过分开：中止退出 2、排空超时退出 3、控制失败退出 4。普通 50/50 性能入口继续禁用，512 MiB 存储条件尚未解决；不要启动 Qdrant 或整套 L3 来验证本能力。

| 依赖 | 环境变量 | 说明 |
| --- | --- | --- |
| Qdrant | `L3_ACCEPT_QDRANT_BIN` | 必填，指向 `qdrant.exe` 绝对路径 |
| llama.cpp | `L3_ACCEPT_LLAMA_SERVER_BIN` | 必填，指向 `llama-server.exe` 绝对路径 |
| 嵌入模型 | `L3_ACCEPT_EMBEDDING_MODEL` | 必填，`bge-small-zh-v1.5` 的 GGUF 绝对路径（512 维） |
| 重排模型 | `L3_ACCEPT_RERANKER_MODEL` | 必填，`bge-reranker-base` 的 GGUF 绝对路径 |
| 网关二进制 | `L3_ACCEPT_GATEWAY_BIN` | 可选，默认取仓库 `bin/gateway.exe` |
| Mock 后端 | `L3_ACCEPT_MOCK_BIN` | 可选，默认取仓库 `bin/mock-backend.exe` |
| 端口 | `L3_ACCEPT_PORT_BASE` | 可选，默认 `49310`（本轮独占，占用即失败） |
| 产物根 | `MAAS_GATEWAY_ARTIFACTS_ROOT` | 可选，默认仓库父目录 |
| 运行标识 | `L3_ACCEPT_RUN_ID` | 可选，默认时间戳；决定产物目录与集合名 |

⚠️ **Windows 上运行标识要短**（建议 ≤ 20 个字符）：集合名会拼进向量库的存储路径
（`<产物根>/l3-acceptance-repro-20261030/<kind>-<运行标识>/qdrant-storage/collections/<集合名>`），
运行标识过长会让这条路径越过 Windows 的 260 字符上限，表现为 **Qdrant 建集合报
`Service internal error: 系统找不到指定的路径 (os error 3)`**，并伴随
`collection ... is not loaded, but its directory still exists. Deleting it.`——
这不是用例失败，也不是随机抖动（实测：同长度不同内容的运行标识稳定复现，短标识稳定成功），
换一个短标识重跑即可。

Python 侧依赖 `requests`、`PyYAML`，准入签名测试还需要 `cryptography`（`python -m pip install -r tests/l3-acceptance/requirements.txt`）；缺任一
个时脚本会明确报缺依赖并退出，不会继续跑。

**缺依赖时脚本会明确报缺项并以退出码 2 结束**，不会静默切换假向量、Mock Embedding
或跳过断言后仍返回成功。模型路径不写死在脚本里，也不写死任何盘符或模型缓存目录。

本目录**不需要 Docker 与 Redis**：L2 用内存驱动，跨副本共享层不在本轮验收范围。

## 快速开始（PowerShell）

```powershell
$env:L3_ACCEPT_QDRANT_BIN       = '<绝对路径>/qdrant.exe'
$env:L3_ACCEPT_LLAMA_SERVER_BIN  = '<绝对路径>/llama-server.exe'
$env:L3_ACCEPT_EMBEDDING_MODEL   = '<绝对路径>/bge-small-zh-v1.5-f16.gguf'
$env:L3_ACCEPT_RERANKER_MODEL    = '<绝对路径>/bge-reranker-base-q4_k_m.gguf'

# 小型功能回归（种子回源 / 精确重复 / 同义改写 L3 / 两条负例）
python tests/l3-acceptance/run_functional.py

# 两档配置对照（0.55/0.05 与 0.92/0.08）
python tests/l3-acceptance/run_eval_matrix.py
```

两个入口都会：起依赖 → 生成临时配置 → 起网关 → 发请求 → 收证据 → **停掉自己拉起的
全部进程** → 删除本轮集合与向量库临时存储。退出码 `0` = 通过，`1` = 存在失败用例 /
验收判定未通过，`2` = 缺依赖（**未执行**），`3` = 证据不足（无法判定）。

### 验收判定（`run_eval_matrix.py`）

判定口径全部只由用例文件的**冻结标签**推出，不新增任何「期望」字段：

- **安全**：任何一档出现**明确负例被错误复用** → 退出码 `1`。
- **证据**：出现缺测/无效样本 → 退出码 `1`（证据不足不得判通过）。
- **召回**：验收档（默认第一档）一条明确正例都没命中 → 退出码 `1`，避免「全部不命中」
  也被判通过。对照档（如 `0.92/0.08`）的正例本来就全部不命中，只参与安全判据。
- **不参与判定**：歧义样本（单列报告）；已知暂不命中的正例（如 P7/P8，只是没命中，
  不构成新回归）——「已验证的真实 L3 命中」由功能回归 F3 把关（五项证据齐备才算过）。

结果 JSON 里的 `verdict` 段给出同一判定的机器可读结论。

## 持续回归

| 入口 | 触发 | 内容 | 依赖 |
| --- | --- | --- | --- |
| `go test maas-smart-gateway/internal/cache/` | CI 默认（push / PR） | M8 包测试：否定时间词窗口、答案适用性等纯逻辑 | 无 |
| `python tests/l3-acceptance/run_offline_tests.py --output-root <absolute-new-unit-root>` | CI 默认（push / PR） | 离线判定、分桶与有界loopback HTTP夹具；逐测试隔离目录 | 本目录固定依赖清单：requests、PyYAML、cryptography |
| `run_functional.py` / `run_eval_matrix.py` | **手动**（CI 的 `workflow_dispatch`，或本机） | 真实 Embedding / 检索 / Reranker ＋ Mock 后端 | Qdrant、llama.cpp、两个 GGUF 的绝对路径 |

默认检查**不下载模型、不启动 Qdrant / llama-server / 网关**；部分夹具会启动本机临时HTTP服务器，CI始终上传结果与收据。真实组件验收在 CI 里是
可选的手动入口：依赖路径由 workflow 输入项显式给出，**缺项时该作业明确失败并提示
「未执行」**，不生成任何通过结果。

## 目录内容

| 文件 | 用途 |
| --- | --- |
| `l3harness.py` | 公共辅助：路径解析、依赖检查、进程编排、网关配置派生、Qdrant 存取、证据解析与命中判定 |
| `run_functional.py` | 小型功能回归入口 |
| `run_eval_matrix.py` | 配置对照入口（`--dataset` 换用例集，`--arms` 选档位） |
| `cases/functional-cases.json` | 功能回归用例（5 条，非敏感） |
| `cases/eval-frozen-20261030.json` | 冻结的独立评测集（4 种子 + 8 正例 + 8 负例） |
| `cases/eval-new-20261030.json` | 修复轮新增的同类反例集（2 种子 + 2 正例 + 2 负例，标签在跑第一次探针之前冻结） |
| `test_l3harness.py` | 不启动服务的判定口径单元测试 |
| `test_l3_statistics.py` | 不启动服务的分桶与验收判定单元测试 |

## 判定口径

### L3 命中的五项证据（缺一不可）

| 证据 | 判定方式 |
| --- | --- |
| E1 改写不同于种子 | 请求文本与种子文本逐字不同 |
| E2 命中层为 L3 | 响应头 `X-Cache-Status: HIT` 且 `X-Cache-Layer: L3` |
| E3 命中来源对应预期种子 | 取访问日志 `l3_diagnostic.final.profile_id`，回查 Qdrant 该点的 `payload.question`，与预期种子原文逐字比对 |
| E4 真实语义链路实际执行 | 轨迹里 `embedding`（维度 512、状态完成）、`qdrant`（有候选）、`rerank`（有候选且状态完成）三段齐备 |
| E5 该请求没有新增回源 | Mock 后端日志里查不到该 `request_id`，且响应没有 `X-Backend-Id` |

正文相同、或者向量库里“有数据”，都不构成 L3 命中证据。

### 两档对照的公平性条件

1. 两档使用**同一组种子、同一顺序、同一模型、同一输入**；
2. 两档使用**彼此隔离的命名空间**（独立 Qdrant collection + 独立网关进程，
   因此 L1/L2 与网关本地索引也彼此独立）；
3. 每个探针面前的**候选集合固定**：探针开始前把集合收敛回「仅种子条目」，
   并逐次记录候选集合指纹与 qdrant 实际返回的候选 id；指纹不一致即判公平性不成立，
   结论必须标注该限制；
4. 两档**同时**改变 `threshold` 与 `margin`，因此只能称为「两档配置对照」，
   **不能**归因于 `threshold` 单变量。

## 结果怎么读

- `functional-result.json`：逐用例的响应头、访问日志要点、L3 轨迹阶段与五项证据判定。
- `eval-result.json`：两档的汇总（正例命中数 / 有效正例总数、负例错误复用数 /
  有效负例总数、正例拒绝原因、命中来源是否正确、候选集合是否漂移），并附逐探针明细。
- `resource-usage.json`：本轮删掉了哪些集合与临时存储、留下多少文本证据。

## 停止与清理

脚本退出时自动停掉自己拉起的进程、删除本轮 Qdrant collection 与向量库临时目录，
只保留日志与 JSON 证据（文本产物，远低于 16 MiB 量级）。它**不会**删除模型文件、
镜像、既有业务数据或回收站里的任何东西。

## 固定80请求的显式观察入口

`bounded80.py --plan <绝对路径> --prepare` 冻结配置、全80复合身份、原标签 sidecar、五阶段 trace/命令和全部服务 argv，只做两次业务配置 `-check-config`。执行去掉 `--prepare`，需 main 在新根 protocol 中授权同一 plan SHA。普通性能入口继续拒绝。

顺序固定为 A warm6/formal32/有限 drain → C 新 streaming MISS4/warm6/formal32/有限 drain，总80、fixture0。每条 max_tokens64/temperature0/stream=true、单在途、阶段原计划每1000ms一条，代理保证上游间隔至少1000ms且不改原计划，drain 上限10s。首业务转发后任何失败均永久停止整组，不补请求、不换组、不继续另一臂。模型/Qdrant 同实例驻留，各臂新 Mock；C 原生八项维护的私有零业务 helper 可用30s，业务 Gateway 固定3s且直连 Qdrant。

两臂使用同一 streaming 观察 hop，完整原请求体显式 temperature0 且不变换，完整 SSE entity bytes 只保存一次。最后 DONE 在完整性/来源审核后才释放；额外 hop、预算锁、调度、来源读和 hold 成本分别记录并包含于 client 时长，不能作为未观测的 client 首字节。CSV/live 原始时标和 `dispatch_lag_ns` 不改。新 source4 必须完整 body/usage/native512 vector/v2ID/七 scopes/TTL 与八 keyword；warmup 前冻结新分布及历史非活动参考差异、重判当前全树预算，不要求匹配参考，不复用旧 nonstreaming 种子。

`bounded80_sources.SourceLedger` 在 client live 成功终态后才登记 producer。每次 C 转发前至多42点完整读，保存 offset/status/hash/时标并冻结可见前缀；当前/未来输出不能修复此前 HIT，novel 不可 cached reuse，positive MISS 如实记录。L3 当前 native 与历史 L1/L2 exact 来源分列。原 ans-* 标签保留于 sidecar，派生客户端静态 ID 断言清空后由强制动态来源/完整 body 审核接管。

`input-manifest.json.rows` 与 `terminal-ledger.json.items` 始终全80；客户端已获资格但 proxy 未转发必须保留实际终态。所有 raw/control/CSV/live/diagnostic/FINALIZED/原 Popen 实例退出均需闭合。来源全点与全80账在删除 Qdrant 数据前独立保存、读回及留 SHA；全服务退出后才停监测并清理，失败保留 runtime。收尾任一输出/扫描失败不跳过其他必要物证，也不能通过。未知客户端退出发 `NEEDS_MAIN_COORDINATION` 并保持监测。

本机隔离后端控制资格测试由 `BOUNDED80_CONTROL_BIN` 与 `BOUNDED80_TEST_EVIDENCE` 显式开启，测试目录三 TEMP 均在新根；实际 backend POST 数与 Gateway80/原生fixture0分开登记。先验证当前接线，再冻结执行身份。硬1GiB、提前768MiB、收尾64MiB及缺测 null 仍由原 Diagnostic 管理；本入口不修改 M8/M14/普通门禁，也不把32条的描述性 P99当正式性能认证。

## 相关既有入口

- `deploy/l3-dev.env` + `deploy/docker-compose.yml`：v3.0 Redis Stack / E5 ONNX 编排，启用 L3 需容器可达的 Qwen 判等端点。
- `config/config.example.yaml` 的 `cache.l3` 段：全部可调键与默认值（`threshold` / `margin` 等）。
- `config/config.dev.yaml` 的 `cache.l3` 段：本地开发档（`mode: shadow`）。
- `tools/semantic-eval`：既有的黑盒 HTTP 验收工具（吃 `phase=seed|query` ＋
  `expected_l3_hit` 的 JSONL 数据集，直接算召回/误命中混淆矩阵）。它的数据集格式与
  本目录的冻结用例**不同**，不能直接喂给它，需要先转换。


### bm80 实际执行收口（2026-10-31）

唯一授权窗口在首条业务前因 `start_gateway_A` 宿主可用内存 `6200688640 < 6442450944` 字节而失败。实际 Gateway chat 为 **0/80**、native fixture 为0；全80身份均未开始，五阶段客户端、四流式源、八原生索引维护与 A/C 延迟比较均未执行，指标为缺测，不继承旧轮结果。Qdrant、Embedding、Reranker、Mock A 四个原实例已确认退出，无强杀；CTRL_BREAK 返回非0不等于优雅退出。来源/全80账与失败 runtime 完整保留。原始证据为新根 `b/probe/summary.json`、`terminal-ledger.json`、`source-ledger.json` 及 `b/execution-command.json`、`execution-close.json`；禁止重跑或替代该 bm80，普通性能入口继续关闭。

## 完整离线回归的隔离目录

完整回归使用独立入口，为每项测试分配新目录，并自动恢复五项PERF_DAY路径环境变量与临时目录设置。输出根必须是尚不存在的绝对目录；收据、失败与跳过原因写入该根，不覆盖旧结果。

```powershell
python -m pip install -r tests/l3-acceptance/requirements.txt
python tests/l3-acceptance/run_offline_tests.py --output-root <absolute-new-unit-root>
```

入口不启动真实模型或Qdrant；部分测试使用有界loopback HTTP夹具。依赖真实组件的检查仍需各自环境，缺少资产的跳过明确列入 `result.json`，不能当作通过。
