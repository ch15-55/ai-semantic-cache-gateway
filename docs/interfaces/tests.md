# 接口文档 · M16 测试与验证

## 职责与边界

负责**证明改动没有破坏既有行为**，并把「怎么验证」固化成可重复执行的脚本。

测试资产分三类，**不要混用**：

| 类别 | 位置 | 特点 | 是否在一键回归里 |
| --- | --- | --- | --- |
| **静态结构门禁** | `tests/structure-gate.ps1` | 不需要启动服务；校验模块边界与接口文档体系的结构完整性 | ✅ 第 1 项 |
| **Go 单元测试** | 各模块的 `*_test.go`（34 个文件、308 个测试函数） | 纯内存、毫秒级、无外部依赖 | ✅ 第 1 项 |
| **功能验证脚本** | `tests/*.ps1`、`tests/*.py` | **需要先启动服务**，验证端到端行为 | ✅ 7 个 |
| **压测与实验资产** | `tests/p5-*.ps1` 等 | 分钟级、**会重启网关 / 改后端参数 / 清空缓存** | ❌ 需显式加 `-IncludeBenchmark` |

| 路径 | 允许读写 |
| --- | --- |
| `tests/` | ✅ 本模块 |
| `.github/workflows/` | ✅ 本模块（CI 定义在这里） |
| `internal/*/*_test.go` | ⚠️ **按铁律 1，测试文件的归属跟随被测模块**。改 M8 的测试属 M8 的改动，不属本模块 |
| `cmd/`、`services/`、`tools/`、`deploy/` | ❌ 被测对象 |
| 其他一切路径 | ❌ 越界 |

⚠️ **重要边界说明**：`tests/` 目录存放的是**跨模块的端到端验证脚本**（它们通过 HTTP 调网关，不 import 任何内部包）。而 `*_test.go` 单元测试文件**位于各自模块的目录下**，属于那个模块——修改某个模块的单元测试不需要读本文档，只需要读那个模块的接口文档。

## 对外接口

### 显式原生闲置连接池检查

`CaptureLimits.upstream_pool_policy` 严格为 `legacy`（默认）或 `guarded_idle`，`upstream_pool_max_idle_ms` 为严格整数，默认 0。legacy 要求 0，保持原 fresh/pooled 路径；guarded 要求正闲置上限、`upstream_keepalive=true`、`observe_upstream_phases=true` 和独立冻结的 observer 补充。初始 250 ms 是新计划的实验回收参数，不是已测服务端超时。

guarded 仅在唯一原 HTTP 请求开始前、独占 checkout 内检查至多 `max_inflight` 项闲置连接：过期、本地已关闭或零等待 select 可读/异常状态均退役；可读不证明 EOF，不 peek、不增加 RPC。检查或 close 异常立即使来源无效；request/connect/send/read 开始后任何错误仍无重试并使来源无效。退役原因、连接身份、闲置时长、检查时间与账目附于原事件及 summary；默认路径不增加检查、采时或这些事件字段。检查、关闭及记录成本全部进入 O 原计时和资源预算。原三事件、正文/SHA、来源及失败分母规则保持，guarded 实际复用/退役需另行有界核验，不能从原来源审计通过推定。

### 显式上游连接阶段观测

`CaptureLimits.observe_upstream_phases` 为严格 bool，默认 `false`；native 计划启用时必须绑定独立冻结的 `series_supplement`。默认路径保持原 `HTTPConnection`，不增加阶段字段或采时。显式启用仅在原 `connect/send` 调用外围记录单调时钟、调用次数、参数字节长度和原异常的 errno/winerror；连接池每次 RPC 重新绑定观测状态。`send_attempted_bytes` 是参数长度，`send_completed_bytes` 仅表示完整返回的调用参数长度，两者都不证明远端接收量；失败调用部分发送量未知。connect 错误不得被外层 send 覆盖。

观测不提前连接、不重试、不改变请求或响应字节、连接策略、10 秒超时及原失败判定；只附加到原事件的 timing/upstream_attempt，不新增 RPC 或事件类型。其 CPU、时间、字节开销进入原测量与资源预算。此接口补充分段证据，不声明 v7 超时根因已修复。

### 显式 performance-day 日历续行

`perf_day_calendar.check_calendar_admission(plan, master, now_unix=None)` 只校验日历准入，返回收据或抛出 `CalendarAdmissionError(ValueError)`。未带 `calendar_continuation_authorization` 的旧计划保持原日历截止及120秒关闭余量；master中新增授权不会自动改变旧计划。新计划须与master逐字绑定同一自有main目录授权路径/SHA，独立核对用户明确续行记录、冻结原协议SHA、50%/30%、三轮、600秒/14400/NEW7200及原1GiB/768MiB/64MiB预算。

该字段只允许显式受控D/G/O计划，或明确零业务/零HTTP/零服务且无负载phase的受控审计计划。它不激活窗口、不开放普通性能入口、不授予性能合格、不延长单窗monotonic wall/stop/drain/finish预算，也不改变输入、Mock曲线、来源、正确性或成功分母门。非法类型、缺失/变更授权、路径越界、SHA或协议绑定不符均拒绝。D与native入口只替换原日历判断，运行期控制链保持原行为。

### 完整原生 payload 与规模验收（2026-10-31）

原生八索引验收复用 `storage_diagnostic.Diagnostic`：计划 `native_index_bootstrap={adapter_path,adapter_sha256,gateway_sha256,...}` 绑定独占根内公开适配器的 `bootstrap(diag, stage)`，阶段为 `initial/recreated`，各在空 collection 创建后调用；`estimates.native_bootstrap` 单独预算。此模式要求完整原生 v2 source，拒绝同时声明手工 `payload_indexes/index_probe`。hook 必须实际启动新 Gateway，经公开 M8 后台维护取得八项成功 PUT，0 chat/0 fixture，返回 `proxy_manifest_path/proxy_manifest_sha256/business_chat_requests/native_fixture_requests`；所有子进程登记到 `diag.procs`、用既有 stop 生命周期确认退出，再关闭代理。再建必须使用新的 Gateway 进程实例；Qdrant 重启保留并核验原 schema，不重新手工创建索引。

共用 `NativeIndexProxy(diag, upstream_url, collection, listen_port=0, tag="native-index", timeout=10, max_body_bytes=8388608)` 仅接收固定 loopback HTTP 上游与已登记 collection。`start()` 返回本机 URL；spawn 后立即 `bind_gateway(proc,binary_path,config_path)`，绑定前暂缓转发；`wait_for_indexes(required_fields=None,timeout=60)` 核验真实八项 keyword PUT 成功收据及 schema；`close()` 返回 manifest 路径/SHA和线程、端口、handler、Gateway 退出观测。代理只透传，绝不主动 PUT。保留索引请求/响应原始 body 的 base64/SHA、HTTP 状态、脱敏允许列表 headers、peer、时间、Gateway PID/创建时间/bin/config SHA；不记录普通查询/点写 body。来源归因是独占配置和受控唯一消费者，peer 不冒充内核 TCP-owner 证明。拒绝外部 host、其他 collection、越界、超限 body/时限、线程/日志失败；总量与失败仍由同一 Diagnostic 计量器处理。

原始 body 保留 Content-Encoding（`http.client` 已移除传输分块框架，不冒称 TCP 抓包）。JSON 收据判定只支持 `identity/gzip`，gzip 按有界解压后另记 decoded body/base64/SHA/encoding/长度；原始编码 body/headers/SHA与实际透传不改。未知编码、坏 gzip、非法 JSON 或 decoded 哈希矛盾均失败，不能猜编码或改成未压缩转发。`close` 先完成线程/handler/端口关闭，再即使收据解析失败也保存含原始 journal SHA、解析错误、失败首因的 manifest；字段无法判定保留 null，不用空集合冒充有效收据。

每档、全恢复及再建核验八项 schema（`entry_kind` 与七项 scope，均 keyword，实际 points 数一致），`profile_identity_version` 不增加第九索引。每个四源完整八条件等值组合检查预期全部 ID，并分别变异八字段检查零结果；scroll 分页终止、重复 ID、实际/预期 ID hash独立留证。HNSW indexed count 单独按实际记录，不从 keyword schema 推断。native8 分配动作前要求实测宿主可用物理内存至少 6 GiB、卷空闲至少 2 GiB，缺测拒绝；Qdrant 子进程三项 TEMP 环境均指向独占根。完整来源可要求 `load_verified_source(...,required_identity_version="v2")`；通用加载仍接受无 marker 的 legacy 来源，显式非法 marker 拒绝；全部未知业务字段原样保留，工具不重算原生 ID。

`inventory_deltas=true` 只压缩新组重复清单：第一份保留全 files，后续 `l3_inventory_delta_v1` 包含完整扫描/总量/null/错误等元数据及相对同目录 `base_path/base_sha256/files_changed/files_removed`，始终相对第一份完整 base，不形成长链。`read_inventory(path)` 验证 base SHA 后重建全部条目；缺测样本保留原 null 与 partial，旧清单不改写。资源采样只重复活跃进程，已退出实例的原身份/退出事件保留。

Go 编译计量使用显式 `registered_build_dirs=["temp/go-work","temp/go-cache","temp/go-env"]` 与 `begin_build_observation(label)/end_build_observation()`。只在活动窗口、已登记自有 temp 子树内接受 typed ENOENT 的文件/目录 lstat/walk，allocation 仍需先前有时刻的单链接普通文件见证；记录 `owned_go_build_temp_churn`，沿用 null 先写、同锁最多八次扫描/七次 0.25 秒等待（等待预算 1.75 秒，扫描 I/O 另计）。仅全部缺测项均为登记 Go 临时目录 churn 时采用此等待定义，首次 I/O 超两秒仍可有限重扫；混入未知项直接失败。其他 L3 阶段的时间界限不改。未知根、权限、reparse/hardlink 不放宽，不冒称 Qdrant optimizer；已派发编译动作可能继续。

所有新自有进程用 `diag.register_process(label,proc)` 登记原 Popen handle 的创建时刻。`stop` 先按既有 CTRL_BREAK/SIGTERM 有限等待；兜底前重新 poll 原 handle，已经退出则不按 PID 杀进程。仍存活时比对登记、原 handle 与当前 PID 的 creation time；缺测/不一致拒绝强制并永久拒绝本组清理。匹配时 Windows 仅经 `Popen.kill()` 操作原 handle，不再调用按数字 PID 的 `kill_tree/taskkill`，关闭核验与终止之间的复用窗口。只强制父 handle 无法证明未知后代退出，故实际强制尝试记录 `descendants_unconfirmed`、失败并保留 runtime。`diag.assert_cleanup_safe()` 与模块 `cleanup_owned(...,procs)` 均检查永久标志（每个登记 Popen 的 `_l3_cleanup_blocked`），父后来退出也不解除；调用方清理前须调用整体 guard，不能只截取无标志的子列表绕过。正常信号退出及原有退出/端口核验继续，非优雅退出不称 graceful。

`l3harness.parse_rerank_response(response, document_count)` 只兼容真实响应的 `score` / `relevance_score`：保留数值零，缺失/null/非法或非有限数值、数量不符、重复/缺失/非法整数 index、双字段冲突均明确失败。按照 index 对应输入文档，保留原始字段及来源；未知尺度记 unknown，不自行 sigmoid、裁剪或改生产评分。

`full_payload.py` 只校验/复制捕获的原生 profile，不实现 M8 序列化。`load_verified_source(path, expected_sha256)` 校验 `l3_full_payload_source_v1` 文件身份和四条完整原生 point（非空 base64 JSON value、问题、七项 scope、原时间戳/TTL、有限 512 维向量及全部未知字段）；`iter_points(source,count,start=0)` 产生 `[start,count)` 新 ID，保留全部业务字段，仅加 `storage_source_id/storage_replica_ordinal`，已有同名字段拒绝；`iter_batches(...,batch_size=128)` 固定顺序分批。`canonical_bytes` 使用 sorted-key 紧凑 UTF-8 JSON，`stream_fingerprints` 对每条 canonical+LF 计算 ID/payload/point SHA-256；`payload_statistics` 包含问题/答案/完整 encoded value 与 payload 的实际 UTF-8 分布、源计数及原 usage，复制 usage 不算新生成 token。

存储计划 `source_mode="native_full_payload"` 使用上述冻结来源，`expected_inputs_path/expected_inputs_sha256` 可绑定另行冻结的各档预期指纹/分布。每个新批次保存范围、哈希、字节分布和预算估算；每档稳定后及重启后使用同一分页迭代器核对全部顺序 ID、唯一性、完整 payload 精确相等、有限向量及固定 `2e-6` 容差，不能事后放宽。完整统计与全量流式指纹、来源循环规则、四条独立源样本分别留证，不重复落盘 8192 条全文。`semantic_perf.iter_points` 复用既有 256 条 scroll 分页，保存 offset/page 次数，重复 offset 拒绝，不把单页或固定 1000 条当全量。

每次目录采样另记自有 Qdrant 与 runner 的 Win32 CPU 时间/工作集，以及宿主物理可用内存；首次 CPU 区间百分比、权限/退出/平台缺测均为 null，真实零保留。CPU 百分比按一核心 100% 定义，资源仅为本轮观察，不是容量基准。新证据 JSON 默认紧凑。默认索引与独立 `index_probe` 分组；`watch_optimizer_during_growth` 仅用于已冻结的潜在自然优化窗口，完整样本恢复前阻止新操作，不能用 payload 大小替代向量索引阈值，不能把目标单段写成段数上限。

高频采样另识别匹配依赖的已知临时布局：Qdrant 1.15.1 使用 atomicwrites 0.4.4 / tempfile 3.20.0 / fastrand 2.2.0，`^\.atomicwrite[A-Za-z0-9]{6}$` 是临时**目录**，其唯一写入文件为 `tmpfile.tmp`。只有本组 `runtime/qdrant-storage/collections/<owned collection>/` 内该模式的 lstat/walk ENOENT、及唯一子文件的 lstat ENOENT可复用最多八次、约两秒加 I/O 的有限重采。先持久化逻辑/AllocationSize=null、部分清单、API操作/路径/errno及遍历分类；消失后的真实类型保留未知，不能把 os.walk 分类或源码预期冒充当时 lstat 已确认的类型。事件 `retry_kind=owned_qdrant_atomicwrite` 区分此范围。普通目录、其他文件/子名、权限、链接、越界和持续缺测仍失败；重采期间 runner 不发新动作，已派发的服务端动作仍可能推进。完整样本恢复后重新估算下一动作，历史失败组不回改。

同一采样器支持已验证 RocksDB 9.9.3 WAL 周转：仅当前已登记 collection 下 `<数字 shard>/segments/<规范 UUID>/payload_index/000001.log` 至 `999999.log` 的 `file_lstat` / `file_allocation` ENOENT（Win32 2/3）。`%06llu.log` 的六位是源码最小宽度，本轮规则故意只接受六位非零编号，不把七位、SST、信息日志、目录或其他根纳入。保留原错误与部分清单后，仍在同一 sample 锁内最多八次有界重采，事件为 `retry_kind=owned_rocksdb_wal_rotation`；混合已知 atomic/WAL 缺测须逐项都满足各自边界，任何未知项照旧失败。

Win32 `open_failed_2/3` 转为带先前 lstat 类型、链接数及起止时刻的 `file_allocation` 缺测，整个逻辑/分配总量均为 null；只有先前已见证的单链接普通文件才接受该分支。精确 atomic 临时子文件 `tmpfile.tmp` 同样支持这一已见证分支，临时目录本身不按 allocation 普通文件处理。权限/查询失败不冒充 ENOENT：逻辑扫描权限错误继续失败，辅助 AllocationSize 查询不可用保留 null/原错误，不能把辅助缺测宣称逻辑权限错误或整卷峰值。`Diagnostic.check()` 使用同一 RLock，适配器须在每次 Python HTTP 请求取得资格前调用；重采期间等待完整样本，已提前取得资格的调用或服务端后台活动仍可能继续，不承诺严格服务器停工。控制链、生产评分、阈值与旧失败均不改变。

原生写回与 compaction 可同时回收其他 engine-managed 文件。`owned_rocksdb_retired_file_kind` 共用上述注册 collection/规范 segment UUID/`payload_index`/文件操作/witness 保护，计划显式 `registered_shards=["0"]`（缺省仅 0，唯一规范编号列表），不从目录发现其他 shard；collection 必须是无 drive/root 的单一组件。本轮按匹配 RocksDB 9.9.3 的 factory/parser、退休删除或持久化 rename/失败清理链，仅接受下表，六位是本轮收紧范围而非引擎全部命名语法。

| 分类 | 本轮接受的 basename | 已核实的生命周期与边界 |
| --- | --- | --- |
| `wal` | 非零六位 `.log` | 既有 WAL 回收/删除；旧 WAL-only 接口保持只接受此类 |
| `table` | 非零六位 `.sst` | obsolete table 的删除；非零是本轮保守策略，不声称 table factory 自身 assert 非零 |
| `manifest` | `MANIFEST-` + 非零六位 | 旧 descriptor 代退休删除 |
| `options` | `OPTIONS-` + 非零六位 | 保留最新代后清理旧 OPTIONS |
| `numeric_temp` / `identity_temp` | 六位 `.dbtmp`，可含 `000000` | descriptor 临时文件 rename/失败清理；0 号对应源码中 IDENTITY 创建临时路径 |
| `options_temp` | `OPTIONS-` + 非零六位 + `.dbtmp` | `WriteOptionsFile` 的 persist → rename/失败清理；不能引用明确保留该类型的 purge 分支作删除证据 |

`CURRENT/LOCK/IDENTITY/METADB` 固定控制项、`.ldb/.blob`、`LOG/LOG.old.*`、非表中长度/大小写/后缀及其他根仍拒。SST 使用 `retry_kind=owned_rocksdb_table_retirement`，其他或混合退休类型用 `owned_rocksdb_retired_file_lifecycle`，同时逐项列 `rocksdb_retired_file_kinds`；不把 SST 叫 WAL。命名和源码只支持可发生的生命周期，不证明每个 missing 的唯一原因；仍先留 null/部分清单，再同锁最多八次有界整树重扫，完整样本才继续，未知项、目录、权限、hardlink/reparse 或持续缺测不放宽。此前失败组与已完成规模组保留原身份及判定，不重跑、不拼接为新成功。

不完整扫描的 `partial_logical_bytes` 若达到已冻结提前/硬阈值，先原样保存 null 总量、partial、错误与文件清单，再以 `incomplete_scan_partial_limit_observation` 保守永久停止，不允许后续变小的完整重扫洗掉本组停止。非原子 partial 可能同时包含不同时刻的旧/新路径，不能称严格瞬时下界、完整总量或已证实际瞬时越硬；明确记录 `actual_instantaneous_hard_crossing_proven=false`，最大不完整观测和完整扫描最大值分开。

Qdrant 1.15.1 匹配源码在 `LocalShard::load` 同步删除 shard 的 `temp_segments`，加载调用链完成后才启动 REST。独立 startup/load 观察窗仅覆盖原 runner 自有 Qdrant 的 spawn → `/readyz` HTTP 200：spawn、`register_process` 与 `arm_qdrant_startup` 在同一采样 RLock 内，绑定原 Popen 实例/创建时刻，提前核验 runtime owner、marker 和父链链接；等待 HTTP 时释放锁保持监控，READY 后 `disarm_qdrant_startup` 同锁关闭，不能在扫描/重采进行中撤掉 scope。READY 不撤销首因，也不保证临时目录存在或后台优化完成。

该窗只接受当前自有 `runtime/qdrant-storage/collections/<current collection>/0/temp_segments` **父目录**的 `directory_walk` ENOENT（errno 2 / WinError 3），且 shard 0 已显式登记、原进程仍存活、owner/父链仍匹配；missing type 仍为 null。事件 `retry_kind=owned_qdrant_startup_temp_cleanup` 分别保存原始 null/partial、actor 与逐项错误，沿用原有限八次/约两秒观察及同锁资格门。子路径、别的 collection/shard/root、directory_lstat、文件操作、权限、未知/混合错误或链接均不纳入；不延长泛 optimizer 窗，不忽略缺测。旧 8192 失败组保留，新的整组恢复/删除再建必须另行完整执行。

### 原生桌面验收候选 CI（0.3.0，2026-11-02）

0.3.0 Windows 作业在打包之前安装固定 Go 1.27.1，四个实际 Windows 后端与自包含 WPF 一起进入安装/portable。`verify-desktop-mock-demo.ps1` 安装真实 setup 后运行 M18 `--ci-mock-demo-scenario`，检查可见入口、具体启动失败、限额、预览、实际原生观测、停止排空、导出、历史及关闭回执和 PNG SHA。随后 `verify-mock-demo.py` 只启动已安装 M17，串行完成 normal/cache/backpressure/failure 的 direct/gateway 对照；完整计划与身份、固定 seed/参数、NEW/REPEAT 组成、实际工作量可比性、真实 queue/容量 503、受控 429/503、停止禁止第二臂、完整分母和脱敏导出均保留证据。受控失败或不可比保持 reasons 与 null improvement，禁止自动性能 PASS。四场景 HTTP 不能代替原生 UI，原生渲染也不冒充物理屏幕/OS DPI。

原 `verify-desktop-scenario.ps1` 保留冷请求、SSE、归账、几何/透明像素及重启等既有断言；改为使用同一安装 payload 的四个哈希核验程序，不再另编一组 backend。新增 Mock 演示证据单独 artifact，只上传 `evidence/logs` 及无秘密 receipt，不上传 private runtime/token/session。失败已有截图和断言完整保留。Linux 仍执行 source/gitless rebuild、原 HTTP/安装/历史/升级卸载与既有模块门禁。所有执行结果必须匹配本次 source_commit；历史 0.2.0 回执仍只代表其旧候选。

变更记录：2026-11-02，新增 0.3.0 安装包一键 Mock 与四场景 CI 定义；本地未编译/执行，待同候选隔离作业。

变更记录：2026-11-02，修正 Mock HTTP 负测将 0 默认值误当越界值的问题，改用负数验证拒绝，并保存请求前后 task/comparison 人口一致的回执；该检查不单独证明进程数量。`desktop-acceptance.yml` 的显式 `windows_only` 手动输入用于仅复验 Windows 受影响检查，跳过已有通过的 Linux 作业；选择性复验不改写原运行身份或结果。此处仅登记源码变更，实际结论以新隔离回执为准。

变更记录：2026-11-02，根据Windows实际failure对照的完整64请求/臂回执，修正验证器将网关错误状态强求等同直连的断言。受控429/503及injected_503由direct实际证据确认；gateway必须保留实际非200失败，逐臂核对计划、完成、未派发和全部错误分类等式，不能把未知归因成后端503。新增failure-observations.json保存原累计、HTTP状态/Mock stage频数和不可比原因；路由、熔断或错误转换只列可能原因，不能由状态码反推已证因果。异常回执增加文件/行号/函数和明确断言原因。验证工具新增可选`--scenarios normal cache backpressure failure`（一个或多个，默认全部）；回执明确requested_scenarios，选择性补验仍执行stop/history/restart，但不冒称补跑未选择场景。产品、seed、Mock参数与网关协议不变；失败保留且不转为性能PASS。

`.github/workflows/desktop-acceptance.yml` 是独立的候选构建入口，不改变 `repository-hygiene.yml` 或 `run-all.ps1`。首次工作流仅存在于功能分支时由 `feat/desktop-acceptance*` 分支 push 触发；同名前缀 head 的相关路径 PR 也构建。合并到默认分支前不依赖 `workflow_dispatch` 可见性。分支上传由主控在用户授权范围内统一执行，工作流不自行推送、合并、发 release 或部署现环境。

权限固定 `contents: read`；不使用 secrets、`pull_request_target`、仓库写令牌或 self-hosted runner。包括 fork PR 在内均视为不可信代码，只在固定 GitHub hosted Windows/Linux 一次性 runner 上构建及运行本作业所属 Mock HTTP 验证；PR artifacts 仍需审阅，不能自动认证正式 release。现有模型/GPU/向量库/端口、冻结输入和证据目录均不接入。

Windows 执行 .NET 10.0.403 restore/build、固定 10.0.14 自包含 publish、应用 `--self-check`、Inno 6.5.3 安装/同版本升级/卸载；Linux 使用 Go 1.27.1 执行既有 loadgen/Mock、M17 管理层及结构门禁针对性测试、四程序静态构建、独立安装/Mock/停止排空/历史/升级卸载。源包完整性测试源码为 `deploy/acceptance/test_source_integrity.py`，由 CI 运行 `python3 -m unittest discover -s deploy/acceptance -p 'test_source_integrity.py' -v`；本机正式压测期间不执行。

源码包 v2 含真实候选文件、`SOURCE-MANIFEST.json`、包含新增/二进制/删除/行尾差异的原始字节补丁、基线 tar 及原始 Git commit object。`.git` 缺失重建要求外部可信 manifest SHA256：重新计算 commit/tree/blob 身份，在隔离临时目录实际应用完整补丁，再逐文件验证 SHA；不会只读取 `verified` 元数据。Git 构建则逐文件捕获实际 dirty/new 内容，不用 HEAD 冒称工作树已提交。CI 额外从实际 ZIP 无 `.git` 重建四个 Linux 程序并对比原二进制 SHA；包归档整体字节复现和发布者签名不作自动通过声明。

实际版本/字节数/SHA清单打印到作业日志和 step summary；大安装包与小型 self-check/安装/源包验证回执、日志、截图分开 artifacts。截图只在真实 WPF 控件实际运行/渲染后产生；没有交互会话或未执行的页面矩阵明确 pending。初始页截图、纯 self-check 或 Linux HTTP 检查均不能代替完整 Windows 界面验收。交接见 [CI说明](../desktop-acceptance/guides/ci-handoff.md)。

2026-11-02：新增 `.github/workflows/local-model-acceptance.yml` 与 `deploy/acceptance/verify-local-models.py`，在独立 hosted Linux CPU 上以固定 SHA 的真实 SmolLM2 GGUF 验证有界发现、所属原生进程、网关完整 SSE、幂等加载、活动期间卸载拒绝、排空、停止、重启历史和保留权重。引擎资源 manifest 与源码候选绑定，所有服务为本作业新建且使用独占 loopback 端口；不需要用户模型或租赁服务器权限。该检查不产生正式 D/O 或性能 PASS。`.github/workflows/l3-acceptance.yml` 单独验证真实 embedding/reranker/Qdrant 与 L3 完整流、命中和隔离；安装导入不得写入未登记 bytecode。两个工作流的失败与产物分别保留。

受测源码固定为 `5c07abf`，`970edd4` 仅补充文档。三条同候选隔离 CI 的已执行结果及未验证范围见 `docs/desktop-acceptance/validation-status.json`；本次 main 集成须另行验证，不能从候选回执推定集成源码或重新构建包通过。正式 D/O 未部署的 runner/准入、可选 HTTP connector、真实双机部署和人工桌面交互限制继续保留。

### 受控客户端 runner（0.1.2，2026-10-31）

`tests/l3-acceptance/client_control.py` 复用父进程 Popen 管道驱动 M14 `-control-stdin`；`semantic_perf.run_load(..., controlled=True, abort=BudgetAbort(...))` 使用该生命周期。预算采样线程只调用 `BudgetAbort.request(reason, sample, test_event=False)`，幂等保留首次事件及来源；不能从采样线程停服务。

runner 顺序为：记录预算样本与停止请求 → 写 stdin stop → 有限等待 `DISPATCH_STOPPED` → 等待客户端自身的排空定时取消、归账、flush、FINALIZED、进程退出 → 重新读取并核对计划身份、CSV、实时流、诊断摘要、控制摘要、事件及退出码 → 写 `runner-result.json` → `stop_owned_services` 最后停自有服务。`stop_arm_services` 包括自有网关及 Mock；语义栈在最外层收尾。没有客户端进程时可清理启动失败的自有服务；若客户端退出仍未确认则拒绝停服，不能填造 `client_finished`。

`ControlledClient` 参数：`ack_timeout=2s`、`drain_seconds=5s`、`finalize_grace=5s`、`fallback_timeout=2s`，均须正数。实验 runner 明确传 `drain_seconds=30s`，与客户端 `-drain` 一致。正常等待总上限 `wait(timeout=425s)`；收到预算事件后停止确认上限独立，确认后最多等待 drain + finalize_grace。控制失败时发送 cancel 并最多等 fallback_timeout，随后 kill 并最多再等 fallback_timeout；仍未确认退出则记录 `client_force_kill_unconfirmed`。持续消费 stdout 的 reader 有独立关闭上限；控制日志上限 1 MiB，单行上限 64 KiB，超出即失败。`on_ack` 是小型测试同步回调，正式 runner 不设置。

`runner-result.json` 保留 `outcome`、`control_accepted`、`performance_valid`、`client_finished`、`forced`、`fallback_used`、`evidence_may_be_missing`、`client_pid`、`runner_pid`、子进程退出码、原始控制摘要和带本进程时源的事件。`runner-lifecycle.jsonl` 在发送停止命令前就写完并 flush 预算触发与停止请求，控制读取失败立即进入独立兜底。任何兜底/强杀、文件写入（包括最后的 `CLIENT_COLLECTED`）或身份对账失败都不能通过控制验收；主动中止绝不成为正常性能通过。`service-lifecycle.jsonl` 在实际停服回调前后分别记录 `SERVICE_STOP_REQUESTED` 与 `SERVICE_STOPPED`，后者只在回调返回后写；回调必须有限且只处理自己拥有的进程。

runner 独立复核 CSV 与实时流的 `(run_id, trace_index)`、资格和终态；成功行必须同时满足 HTTP 200、完整响应、有效输出、无错误，实时字段须一致。未派发身份没有资格/HTTP/终态时刻，已获资格身份必须有合法终态及时间。诊断 JSONL 必须可读且行数吻合关闭摘要，`events_dropped`、`write_errors` 为零；不能只相信客户端通过字段。`performance_valid=true` 仅允许正常完整成功，预算中止与排空超时均为 false。

`semantic_perf.py` 的普通 50/50 性能回放保持关闭：当前有真实动态停止能力，但 512 MiB 存储预算仍须独立解决和审阅，不能放宽预算后自行恢复。本轮不调用旧证据复核，不改变历史 468 条失败。

验证命令见 [使用说明](../../tests/l3-acceptance/README.md)。`test_client_control.py` 的 A–F 只向本机临时小型 HTTP 后端发送最多 54 条计划请求（含默认路径 6 条）；通过请求到达屏障、确认回调、释放事件验证顺序，不靠长 sleep。后端在收到停服调用时直接读取已完成的 CSV、实时文件、诊断关闭摘要与 runner/客户端摘要，再关闭 listener；该物证与停止后的端口连接检查共同验证顺序。记录二进制哈希、自有 PID/端口；设置产物目录时保留负例物证。额外覆盖无响应、真实 stdin 断管的有限兜底与禁止提前停服；从正常物证派生无效 200、缺诊断、最终 journal 写入失败及性能误标负例，不增加 HTTP 请求。未设置 `LOADGEN_CONTROL_BIN` 时六类真实子进程场景明确 skip，不代表通过。

### 评审演示冒烟检查 `tests/review-smoke.ps1`（2026-10-30 新增）

```powershell
pwsh -File tests/review-smoke.ps1 [-Base http://127.0.0.1:18090] [-ApiKey sk-review-demo] [-AdminKey sk-review-admin-only] [-Model qwen2.5-14b-instruct]
```

配套 M15 的评审编排 `deploy/docker-compose.review.yml`（Mock 功能演示，L3 关闭）。
**只发 HTTP 请求**：不读仓库内文件、不依赖当前工作目录、不依赖 Go 工具链。

| 用例 | 判据 |
| --- | --- |
| 网关存活 | `GET /healthz` 返回 200 |
| 鉴权失败 | 错误 Key 请求 `/v1/models` 返回 401 且 `error.type=authentication_error` |
| 模型列表 | 合法 Key 请求 `/v1/models` 返回 200 且含目标模型 |
| 密钥分离 | 管理密钥访问 `/admin/models` 返回 200；业务密钥返回 403 且 `code=admin_forbidden` |
| 非流式 chat | 返回 200、正文非空、`X-Cache-Status=MISS` |
| 流式 chat | 返回 200、**有非空正文**、**以 `data: [DONE]` 结束**（不以 HTTP 200 判定流式成功） |
| 缓存命中 | 同一请求体连发两次：第一次 `MISS`，第二次 `HIT`/`MERGED` 且带 `X-Cache-Layer`；`/debug/cache` 的 `hits>0` |

退出码 0 表示全部通过，非 0 表示存在失败用例。

**判据口径**：① 流式成功必须同时满足「有正文」与「读到 `[DONE]`」；
② `/debug/cache`（只读视图）当前用**业务密钥**鉴权（用管理密钥调用返回 401），这与 `api.md` 路由表把
`/debug/cache` 写成「管理密钥」不一致，已登记为 D13 偏差（`docs/INTERFACES.md`「已知契约偏差」）；写操作（`?action=reset`）与 `/debug/pprof/*` 走管理密钥，不在该偏差范围内。
本脚本按**实际行为**编写，未改 M11 实现；
③ 缓存提示词带随机后缀，保证每次运行的首次请求一定是 MISS；
④ 本脚本只验证**功能**：后端是 Mock 仿真输出，响应耗时不是真实模型性能；
默认评审入口 L3 关闭，缓存命中是 L1/L2 **精确**命中，**不是语义命中**。

2026-10-30 发布整理：`run_baseline_ledger.py` 的冻结输入、默认输出与活动目录标记统一相对 `MAAS_GATEWAY_ARTIFACTS_ROOT` 解析；未设置时使用仓库父目录，移除机器专属盘符。历史输入校验哈希和实验参数不变。

### L3 语义缓存验收入口 `tests/l3-acceptance/`（2026-10-30 新增）

`semantic_perf.py` 的性能回放当前因独立存储资格未决而停用；动态控制已有实现，不据此解除存储门禁。普通性能调用会在创建目录、启动任何进程前拒绝。历史入口的设计仍为真实 L3 与四节点 Mock 整方案 A/C，低阈值仅作实验，不表示生产安全；旧结果保留。

- `--audit-previous --previous-run <旧证据目录> --out <新目录>`：只读旧 CSV/日志/采样，记录输入哈希；请求开始、推导终态、超限样本和缺测的实际触发/退出时刻分开。严格阶段无法分类时保留 unknown，不删除任何失败。输出不能位于旧证据树内。
- `--storage-preflight --previous-run <旧证据目录> --out <新短目录>`：仅需 `L3_ACCEPT_QDRANT_BIN`，校验旧二进制哈希与相关配置；只启动本轮独占 Qdrant，无网关、Mock、loadgen、Embedding/Reranker。按整个独占输出树（运行时、日志、报告）计数，分别记录逻辑大小与 Win32 报告的文件分配量；共享二进制、旧证据不计为新增临时数据。预计下一阶段超预算时不创建 collection/写向量，报告跳过；全部自有进程退出经 `poll()` 确认后，只删除核验过绝对路径的本轮运行时目录；退出未确证时记录 `cleanup_skipped` 并保留目录。目录采样不等于精确峰值测量。
- `--storage-diagnostic --budget-root <绝对独占根> --diagnostic-plan <绝对冻结JSON> --out <绝对新组目录>`：复用上述计量、点读取与 `l3harness.ProcessGroup`；只开展获授权的 Qdrant 分阶段存储诊断。独占根已有 `protocol.json` 的 run_id/1 GiB 授权须与计划一致；历史 512 MiB 入口和普通性能门禁保持独立。计划冻结二进制/四条真实向量来源、启动配置、collection 请求、点数阶梯、payload 索引、每动作预计新增量与收尾余量。默认提前停止 768 MiB、硬上限 1073741824 B，只允许收紧；默认 0.25 秒加扫描耗时采样，不能保证瞬时峰值。全根清单分别记录逻辑大小、Win32 AllocationSize、稀疏/压缩属性、硬链接数/file id、卷空闲；逻辑缺测拒绝预算判断，分配缺测保留 null。目录 reparse/symlink、硬链接、未确认退出、未知 runtime 标记/目录均阻止清理。停止先尝试 CTRL_BREAK/SIGTERM，有限兜底单独记录 forced，不冒称优雅退出。删除等待 collection 与 `.deleted` 文件稳定消失后再建；清理后核验实际残留。每阶段清单带起止时刻及事件哈希引用，`samples.jsonl`、`events.jsonl` 和 `summary.json` 保留首次失败、线程错误及最终事件写失败；任何失败或中止均不可生成成功准入。复用四向量扩点使用不同 ID 和明确副本 payload，只证明存储增长；不产生语义泛化或性能结论。

诊断子进程隔离全部 `QDRANT*` 环境键，固定 `RUN_MODE=development`，使用无额外 config 层的独占 cwd；记录被移除键名而不记录值。删除导致的非原子缺测先写 null 总量及 errno/path/部分清单；只在已登记 DELETE 观察窗口对 `FileNotFoundError` 有限重采（最多 8 次，约 2 秒加末次扫描耗时），期间拒绝新增分配，完整样本后才继续。权限、reparse、未知错误或持续缺测直接失败。`write_batch_size` 缺省保持整档批量写；显式单点写属于独立写入形状实验，每次 PUT 都先做预算估算，不与配置候选混为单因素。

计划可显式开启 `index_probe`：完成冻结点数准备后单独 PATCH `indexing_threshold`，再创建声明的 payload 索引；这些动作各自先估算预算，不属于初始配置候选对照。完成条件同时检查实际 `indexed_vectors_count>0`、payload_schema 的 data_type 和稳定状态，只有 green 不足以通过；已登记优化窗口的文件消失沿用有界缺测重采。`capture_layout_changes` 缺省 false，开启后复用同次扫描，在索引窗口的 segment/temp 目录 ID 变化或观测增长超过 8 MiB 时额外保留完整清单与哈希；`layout_capture_limit` 缺省 4、最大 8，达到上限记录 dropped，未采到瞬态不得宣称不存在重叠。`compact_inventory` 只压紧新 JSON 的空白，保留所有字段与 null，不重写旧证据。恢复记录全量预期/实际点 canonical SHA-256 与精确 payload/ID 摘要；原始向量摘要允许因 float32 归一化不同，仍逐条核对数值容差，并留四条样本向量。

`runtime_evidence.request_audit(..., require_response_ids=False)` 仅供直连、不承诺响应 ID 的后端使用；缺失仍报告，重复和矛盾仍失败；默认 `True` 保持网关契约严格。

```powershell
$env:L3_ACCEPT_QDRANT_BIN       = '<绝对路径>/qdrant.exe'
$env:L3_ACCEPT_LLAMA_SERVER_BIN  = '<绝对路径>/llama-server.exe'
$env:L3_ACCEPT_EMBEDDING_MODEL   = '<绝对路径>/bge-small-zh-v1.5-f16.gguf'
$env:L3_ACCEPT_RERANKER_MODEL    = '<绝对路径>/bge-reranker-base-q4_k_m.gguf'

python tests/l3-acceptance/run_functional.py     # 小型功能回归
python tests/l3-acceptance/run_eval_matrix.py   # 两档配置对照

# 换用例集 / 只跑其中一档（2026-10-30 新增）
python tests/l3-acceptance/run_eval_matrix.py --dataset tests/l3-acceptance/cases/eval-new-20261030.json --arms A
```

| 入口 | 作用 | 退出码 |
| --- | --- | --- |
| `run_functional.py` | 小型功能回归：种子回源并写入、精确重复判为 L1/L2、同义改写取得真实 L3 命中、两条负例不复用 | 0 全过；1 有失败用例；2 缺依赖；3 证据不足 |
| `run_eval_matrix.py` | 两档配置对照（`threshold=0.55/margin=0.05` 与 `threshold=0.92/margin=0.08`）跑同一份冻结用例 | 同上 |

**统计口径（2026-10-30 修正）**：两个入口的 `*-result.json` 都带 `buckets`，按**四类样本**分桶，分母与用例文件的冻结标签一致：

| 桶 | 含义 |
| --- | --- |
| `definite_positives` | 明确正例（`reuse_allowed` 且 `ambiguous=false`）：命中数、分母、各条拒绝原因 |
| `definite_negatives` | 明确负例（`reuse_forbidden` 且 `ambiguous=false`）：错误复用数、分母、各条拒绝原因 |
| `ambiguous` | 歧义样本（`ambiguous=true`）：**单列**命中情况，不计入确定误复用率，也不计入确定召回率 |
| `invalid_or_missing` | 缺测 / 无效样本（HTTP 非 200）：单列，不进任何分母 |

`legacy_including_ambiguous` 是**含歧义样本**的平铺计数（为与历史结果对照保留），**不可**当作确定误复用率读。功能回归没有歧义标签：分类由既有的 `kind` 字段推出（`paraphrase` → 明确正例，`unrelated` / `condition_changed` → 明确负例），`seed` 与 `exact_repeat` 不是复用探针，单列在 `not_a_reuse_probe`，不进任何分母。

桶内字段口径：`total` 是该标签/歧义标记下的样本数，`valid` 是**可用分母**；缺测/无效样本单列在 `invalid_or_missing`，不进任何确定的分子与分母（因此 `wrong_reuse_rate` 的分母永远是可用样本数）。

**验收判定与退出码**（2026-10-30 新增）：

| 入口 | 退出码 |
| --- | --- |
| `run_functional.py` | 0 全过；**1 有失败用例**（任一用例未满足判定即为失败）；2 缺依赖（未执行）；3 证据不足 |
| `run_eval_matrix.py` | 0 通过判定；**1 验收未通过**；2 缺依赖（未执行）；3 证据不足 |

判定口径（`evaluate()`，全部只由冻结标签推出，**不新增任何「期望」字段**）：

- **安全**：任何一档出现**明确负例被错误复用** → 失败（一票否决）。
- **证据**：出现缺测/无效样本 → 失败（证据不足不得判通过）。
- **召回**：验收档（默认第一档）一条明确正例都没命中 → 失败，避免「全部不命中」也被判通过。对照档（例如 `0.92/0.08`）的正例本来就全部不命中，那是该档的已知性质，因此只参与安全判据。
- **不参与判定**：歧义样本（单列报告，不作为确定安全性通过或失败的依据）；已知暂不命中的正例（如 P7/P8，只是没命中，不构成新回归）——「已验证的真实 L3 命中」由功能回归 F3 把关（它要求五项证据齐备，失败即退出码 1）。

**持续回归入口**（2026-10-30 新增，2026-11-01修订，`.github/workflows/repository-hygiene.yml`）：

| 作业 | 触发 | 内容 | 依赖 | 验证状态 |
| --- | --- | --- | --- | --- |
| `l3-semantic-logic-regression` | push / PR（默认） | M8包测试＋`run_offline_tests.py --output-root <absolute-new-directory>`（离线判定与有界loopback HTTP夹具），逐测试隔离并保留结果 | **不需要模型、不启动 Qdrant / llama-server / 网关**；依赖版本固定于L3目录requirements.txt | 本地Python回归348通过、13项依赖检查跳过；托管CI以当前提交运行结果为准 |
| `l3-real-component-acceptance` | **手动触发**（`workflow_dispatch`） | 功能回归 + 冻结集 + 新反例集，三者任一未通过即失败 | 需要 Qdrant / llama-server / 两个 GGUF 的**绝对路径** | ⚠️ **真实组件运行环境尚未配置，未在 CI 验证** |

**`l3-real-component-acceptance` 的状态登记（2026-10-30）**：真实组件验收需要
Qdrant、llama.cpp 的 `llama-server` 与两个 GGUF 模型。这些资产目前**只存在于本机**
（Windows 绝对路径），GitHub 托管 runner 无法访问；本轮**没有**搭建自托管 runner、
**没有**上传模型、**没有**新增大型下载。因此该作业在托管 runner 上**只能失败**，
且失败信息写明「未配置、未验证」。`workflow_dispatch` 的四个输入项是**本机路径**，
填进托管 runner **不构成**有效的云端验收方案——不得把它读成「CI 已具备真实组件
验收能力」。

**已经实际验证的是本地入口**（不是 CI）：

```powershell
python tests/l3-acceptance/run_functional.py
python tests/l3-acceptance/run_eval_matrix.py --arms A
python tests/l3-acceptance/run_eval_matrix.py --dataset tests/l3-acceptance/cases/eval-new-20261030.json --arms A
```

依赖清单、命令、退出码与结果见 `docs/experiments/l3-acceptance-repro-20261030.md`。
把该入口真正搬进 CI 需要自托管 runner ＋ 资产准备，属于**尚未开始**的工作。

**依赖与边界**：

- 外部依赖（Qdrant、llama.cpp、两个 GGUF 模型）全部由环境变量注入**绝对路径**，缺项时明确报缺项并以退出码 2 结束；**不静默切换假向量 / Mock Embedding**，也不跳过关键断言后仍返回成功。
- 仓库内路径全部相对仓库根推导（`MAAS_GATEWAY_ARTIFACTS_ROOT` 或仓库父目录），不依赖当前工作目录，不写死盘符或模型缓存目录。
- 派生配置写在产物目录，**不修改** `config/` 下既有配置；不改生产阈值默认值、隔离规则、路由或 Mock 参数。
- 不需要 Docker 与 Redis（L2 用内存驱动）；默认评审入口的 L3 **保持关闭**。
- 端口为独占段（默认 `49310` 起），占用即失败，不复用他人端口；结束时会停掉自己拉起的进程、删除本轮 Qdrant collection 与向量库临时存储，只保留日志与 JSON 证据。

**L3 命中的五项证据**（缺一不可）：改写文本不同于种子；`X-Cache-Status: HIT` 且 `X-Cache-Layer: L3`；命中来源对应预期种子（查 Qdrant 命中 profile 的 `payload.question`）；真实语义链路实际执行（轨迹里 `embedding`/`qdrant`/`rerank` 三段齐备）；该请求没有新增 Mock 回源（Mock 日志查不到该 `request_id` 且无 `X-Backend-Id`）。正文相同或向量库有数据都不构成命中证据。

**两档对照的公平性条件**：同种子集、同顺序、同模型与输入；两档使用彼此隔离的命名空间（独立 collection + 独立网关进程）；每个探针面前把候选集合收敛回「仅种子条目」并逐次记录指纹，指纹不一致即判公平性不成立并必须标注该限制。两档**同时**改变 `threshold` 与 `margin`，因此只能称为「两档配置对照」，**不能**归因于 `threshold` 单变量。

结论边界：真实语义组件（Embedding / 检索 / Reranker）＋ Mock 推理后端，**不等于**真实生成答案的安全性验收；不是性能验收，**不构成 50/30 达标**。

### 直连基线（A）对当前网关（C）冻结 Mock 性能对照（2026-10-30 新增）

```powershell
# 冻结轨迹来源：含 measured.jsonl / warm.jsonl 的既有证据目录
python tests/tail-opt/run_attribution.py --stage ac `
    --source <冻结轨迹目录> --binaries <含 gateway/mock/loadgen.exe 的目录> `
    --delivery-template config/final.example.yaml --out <全新目录> `
    --count 10000 --rate 80 --rounds 3

# 只读复算（不重跑、不改证据）
python tests/tail-opt/analyze_ac_comparison.py <产物目录>
```

| 臂 | 含义 | 请求路径 |
| --- | --- | --- |
| **A** `direct_rr` | 赛题 Baseline 口径的**直连后端** | loadgen `-direct-targets` 静态轮询直接访问**同样四个 Mock**，中间没有任何代理进程（协议清单记为 `direct_static_round_robin`） |
| **C** `gateway_delivery` | 当前版本网关 | 交付配置模板 ＋ 已登记标定 → 同一组四个 Mock |

**公平性条件**：两臂**同实例数、同后端参数、同资源限制**（四个 Mock，`-max-inflight 512`，GOMAXPROCS=1），
同一份冻结轨迹与同一份预热轨迹，每轮**新起** Mock 集合与网关进程，臂顺序逐轮轮换。
多节点基线的分发方式明确为 **loadgen 静态轮询（按全局 trace 序号）**，不是「挑一个节点直连」。

**C 臂的标定清单**（`protocol.json.delivery_calibrations` 与每轮 `delivery-calibrations.json` 同时留存）：
监听端口、鉴权占位密钥、四个 Mock 端点（`node-1..node-4`，保持快慢归因可比）、
`collector.metrics_label_filters=[model_name=mock]`、`routing.max_concurrency_per_instance=512`
（对齐 Mock 的 `-max-inflight`，模板里的是演示占位值）、模板缺省时补齐
`routing.queue`（2048/2048/2000ms/1ms）、`routing.admission` 关闭、`routing.input_isolation` 关闭、
`cache.l2.driver=memory`（本机无 Redis；单网关进程下命中语义相同）、**`cache.l3` 关闭**（本轮测 L3 关闭的主路径）。
除这些标定外，模板的路由权重、亲和、缓存策略、熔断与重试全部保留。

**协议冻结**：`protocol.json` 在第一个组启动**之前**写出，包含 Git HEAD 与工作区补丁哈希、
三个二进制的 SHA-256、脚本 SHA-256、配置模板 SHA-256 与标定清单、Mock 参数、轨迹 SHA-256、
预热/计量/排空阶段、缓存初始状态与复位方法、轮换顺序、分位数算法与失败门槛。

**判定口径**：

- 分位数用仓库统一的**最近秩**；TTFT 是客户端**首个非空正文**，**首字节另报**，两者不混用。
- TPOT 是同请求首末正文窗口 ÷（`completion_tokens − 1`），单位是**毫秒 / Mock 输出工作单位**；
  主生成口径**只纳入确有本请求后端生成且计时有效**的请求，缓存回放与合并等待者单列。
- 成功＝HTTP 200 且 `request_state=completed`；**失败留在分母里**，与延迟同时展示。
- 改善比例统一为 `(A − C) ÷ A`；**逐轮报告**，不把各轮 P99 平均成总体 P99。

**边界**：结论只适用于该仿真协议；Mock 工作单位 / SSE 内容事件 / 真实 tokenizer token 是三个不同的量，
Mock 的 TPOT 不得称为真实模型 token 性能；A/C 差异包含网关**全部**已启用能力，
本入口**不做消融**，因此**不能**把收益归因到某一个单独杠杆。

### 队列装配与边界观测验证（2026-10-29续）

`python tests/tail-opt/verify_boundary.py --source <新二进制及冻结轨迹目录> --out <全新目录>`：先以单节点单槽、200ms/1ms的受控HTTP夹具核对未配置、显式3、显式201三种复检预算；压力请求仅用于占槽，明确由夹具终止，不混入性能分母。随后复用冻结Mock参数和请求内容，以新gateway/loadgen做10000条、160 RPS独立诊断，保存原始CSV/日志和哈希。非3预算必须尊重有效等待窗口，显式3保留提前耗尽行为。

客户端新增10列事件、服务器HTTP/1入口事件按覆盖率分报；客户端五段仅在同请求、单事件、顺序适用时闭合，旧CSV保持缺测。不同进程绝对时钟不相减，客户端/网关差额仍不是纯网关开销。

`verify_boundary.py --queue-attempts 3 --skip-budget-checks` 可在相同新二进制上保留旧行为作独立对照；每组配置/轨迹/结果单独保存，不合并样本。`run_all_isolated.py --binaries <目录> --out <新目录>` 使用自有Mock9001/9002/9003及临时网关端口，基于nogate内存配置并限定可信loopback代理；端口被占用即拒绝，不停止外部服务。仅调用原run-all.ps1，不更改系统执行策略；签名策略阻止时保留原始失败记录。


### 稳定区间矩阵与 TPOT 敏感性探针（2026-10-29续）

- `python tests/tail-opt/run_stability_matrix.py --source <含 measured.jsonl 与 warm.jsonl 的冻结目录> --binaries <含 gateway/mock/loadgen.exe 的目录> --out <全新目录> --rates 120,140,150,160 --rounds 3 --count 10000 --arm first_token`：固定开环回放矩阵。每组自建四个 Mock 与一个网关进程，复用同一冻结预热轨迹，按确定 `at_ms` 完整回放，不使用 `trace-send-for` 闭环发送窗口；客户端并发、连接准备、拨号并发与截止时间对所有组固定不变。档位顺序按轮轮换以减小时间顺序偏差。`--arm` 只改一个路由键（`first_token` / `weighted_cost` / `capacity_aware` / `round_robin`），其余配置由冻结基线派生，不改 Mock 物理延迟、不改后端参数、不改资源总量。`--exploratory` 标记小样本探索档。
- 协议在第一组启动前冻结：`protocol.json` 记二进制与脚本 SHA-256、`go version -m` 构建信息、Git commit **与 dirty 状态及工作区补丁哈希**、轨迹与预热哈希、生成的逐档轨迹哈希、配置语义哈希、Mock 与网关完整启动参数、预热/输出预算/并发/截止时间/到达方式、GOMAXPROCS、组序、重复次数与预定判据。哈希不事后补写。
- `python tests/tail-opt/analyze_stability.py <目录> --label STABILITY`：逐轮复核 offered、成功、有效 TPOT 样本数、`status=0` 传输失败、HTTP 429、HTTP 503、已收到 HTTP 200 但不完整、客户端截止超时、可见应用层重试、队列选点复检次数、TTFT／客户端 TPOT／Mock 完整 decode TPOT、派发滞后、事件覆盖率、每节点在途与槽占比与后端等待、成功与失败请求各自的网关排队分布。分位数为 nearest-rank，各轮分开报告，不合并样本重算 P99。503 不自动算超时，status=0 不算容量拒绝。
- 尾部排队比例的唯一定义：在每个请求内先算 `queue_wait / 该请求自己的客户端 TTFT`，再对最慢 ceil(N×1%) 个成功请求求均值；禁止用尾部 `queue_wait` 均值除以全体 P99 代替该比例或推导优化上限。
- `python tests/tail-opt/compact_evidence.py <轮次目录>`：每轮结束后就地折叠日志。网关访问日志每请求重复的完整选点证据（逐候选打分与逐字段信号转储）折成分析实际读取的标量，被选候选保留完整字段、其余候选保留摘要；Mock 阶段日志只留阶段计时与曲线参数。**失败请求与任何请求行都不被删除**，客户端 CSV 原样保留。折叠前后的分析结果必须逐字段一致。
- `tpot_sensitivity` 由 Mock 自身 `decode_sleep_sum_ms` 反推生效在途：持平段（在途≤阈值）只给上界，封顶段只给下界，线性段可反推精确在途。Mock 曲线用的是**全请求在途**，不是 decode batch size；墙钟 TPOT 另含调度与 sleep 偏差，不能把配置值当测量值。

### 网关运行时诊断与入口窗口分解（2026-10-30）

- `python tests/tail-opt/diagnose_gateway_runtime.py <证据目录> [--out <json>] [--markdown <md>] [--group <组名>]`：只读重算，不改任何既有证据。逐组给出 offered／成功／失败分类账、尾部（最慢 ceil(N×1%) 个成功请求，按客户端 TTFT 排序）的客户端单调时钟窗口分解（`prep`／`conn_wait`＝GetConn→GotConn／写请求段／`server_think`＝写完→首字节）与网关侧窗口（`ingress_ms`、`accept→active`、`active→handler`、网关排队）、尾部"连接首请求"占比，以及 `status=0` 的**错误文本分类**。分位数一律用 nearest-rank 比例（0.50／0.95／0.99），缺测与测得零值分开呈现。
- `python tests/tail-opt/run_gateway_diagnosis.py --out <全新目录> --binaries <目录> --trace <冻结轨迹> --warm <冻结预热> [--rate 120] [--rounds N] [--count 10000] [--gateway-gomaxprocs 1] [--admin-key <管理密钥>] [--profile none|cpu|trace|goroutine] [--profile-delay S] [--profile-seconds S] [--profile-repeats N] [--trim-log] [--enable-accept-timing] [--accept-timing-capacity N] [--accept-timing-backlog-ms N]`：复现/诊断运行器。与稳定区间矩阵同一协议（自建四个 Mock 与一个网关、复用同一冻结预热、开环定速回放、客户端并发 4096／拨号并发 128／连接预热 0／截止 30 s），差异有三处且都显式：**原地复用冻结轨迹**（不重新生成、不复制）、可注入 `auth.admin_api_keys`（项目既有的 `/debug/pprof/*` 需要管理密钥）、可采集 pprof 产物。CPU profile 与 runtime trace **不同时开启**。`--trim-log` 把网关访问日志就地精简为逐请求必要字段并记录每请求原始日志字节数。`--enable-accept-timing` 打开网关侧的 Accept 前观测层（写进本轮 `gateway.json`，属**显式实验变量**，不开时配置与冻结配置逐位一致），并在每轮结束时抓取 `GET /debug/accept-timing` 存档为 `accept-timing.json`。
- `python tests/tail-opt/compact_for_report.py <轮次目录>`：日志精简。保留逐请求身份、分段计时、状态与每请求原始访问日志字节数；**不删除任何请求行**，失败请求与失败分类同样保留。
- `python -m unittest discover -s tests/tail-opt -p test_gateway_runtime_diagnosis.py -v`：统计回归，不启动服务。钉住分位数比例语义、缺测与零值分离、传输失败分类（未识别文本保持 `unknown`）、尾部定义（失败请求不进尾部）、客户端窗口可加性。
- 该组工具**只做诊断**：除显式的 `--enable-accept-timing` 实验变量（它只打开观测层，不改排队、调度、转发与超时）外，不改网关、Mock 或 loadgen 行为，不进入默认 `run-all.ps1`，不代表真实推理引擎性能或正式 50/30 验收。诊断轮次的结论以 `docs/experiments/gateway-runtime-diagnosis-20261030.md` 为准。

#### 诊断 runner 数量契约与有限复现（2026-10-30续）

- `--count` 是完整冻结轨迹的**预期有效请求数断言**，不截断轨迹。启动任何服务或创建证据目录前，校验非空 JSONL、唯一正整数 `i`、非负单调 `at_ms`、无 measured warmup、数量及 `--rate` 与轨迹到达计划一致；不匹配即非零退出。`--rounds` 范围 1..3，其余数量/速率/预算必须为有效正值。超时预算独立于数量限制。
- 每轮 `request-audit.json` 分报 `planned_requests`、原始 CSV 非预热行数、`actual_dispatched`（`client_attempts>0`）、终态数、完整成功数、唯一 request ID/trace index、缺失/多余身份。失败请求仍入请求账；漏派发、重复身份或未终结导致非零退出并保留证据，不能将短派发称为成功。`run.json` 同步保存计划数和实际数。
- 第一轮前冻结 `protocol.json`：二进制 SHA/Go 构建信息、脚本 SHA、Git dirty/补丁哈希、原地复用轨迹/预热 SHA、预分配各轮端口、完整启动参数（密钥脱敏）、配置语义哈希、环境及顺序/停止条件。`--admin-key-env <变量名>` 从环境读取密钥；配置文件使用环境占位符，协议不保存密钥值。
- `--compact-stream` 是显式 I/O 实验变量：进程仍构造原日志，runner 将 stdout/stderr 经管道逐行转成精简 JSON，保留全部请求/Mock 阶段记录、必要计时与失败字段、原始字节数及行数审计，不留正文与重复候选转储。它与历史直接文件输出的背压条件不同，不能声称观测零扰动或历史条件逐位一致。
- `--record-host` 只读登记 Windows/CPU/内存、动态端口范围、每轮前后 TCP 状态和相关进程；运行中每秒抓取网关累计 CPU、每5秒汇总 TCP 状态。命令失败记 unavailable，不改系统配置。`--disk-budget-mib`（默认128）超限停止自有进程并保留产物；不得删除旧证据。
- `--capture-on-anomaly` 要求 `--compact-stream --profile none`；每轮首次观察到连接首请求的 `ingress_ms>=1000` 只触发诊断采样（2秒 runtime trace 后一份 goroutine 快照，每份上限16 MiB），**不是异常根因判定**。自动采样使用进程环境注入的临时管理密钥；不与 CPU profile 并发。运行后以同请求、唯一有序客户端事件核对写完到首字节长等待及客户端/handler TTFT 差；若只能事后发现，必须标注缺少同期证据。采样窗口成绩不作验收。
- `runtime_evidence.py` 提供轨迹断言、请求审计、环境采样和精简输出接收器；`python -m unittest discover -s tests/tail-opt -p test_runtime_runner.py -v` 不启动服务，覆盖启动前拒绝、完整回放、漏派发/重复身份、终态失败保留及日志接收器。
- `python tests/tail-opt/analyze_runtime_reproduction.py <复现目录>`：只读冻结轨迹/逐请求 CSV/精简网关与 Mock 日志/运行时样本，复算请求审计并与原运行账核对，生成 `reproduction-audit.json`。按同请求、唯一且有序的客户端写入/首字节事件核对长等待；保留有符号 Dial→Accept 墙钟代理量和缺测，逐轮展示失败、分段、TPOT、节点在途/等待与 CPU/TCP 采样；有采样时列出窗口及重叠请求。不合并轮次重算 P99，不从正常样本推出异常根因已排除。测试入口为 `test_runtime_reproduction_analysis.py`。

#### 网关输出接收方式同期对照（2026-10-30续）

- `python tests/tail-opt/run_gateway_output_control.py --out <全新目录> --binaries <已核验目录> --trace <原120RPS轨迹> --warm <原预热轨迹> --size-reference <既有复现目录>` 复用同一个 `run_gateway_diagnosis.run_group`。历史数据只用于磁盘体量估算，不作同期对照。唯一变量是网关 stdout/stderr：A 经 PIPE 用同进程接收线程逐行精简，B 直接重定向至文件；Mock 两臂均为精简管道，loadgen 均为文件。生产日志构造/级别/证据开关、并发、资源、Mock、观测和采样均不变。
- runner 新增 `--gateway-output pipe|direct`（须配 `--compact-stream` 固定 Mock 输出）和 `--temporary-peak-mib`。两臂均等待回放完成，向自有网关进程组发 CTRL_BREAK（Go 映射 SIGINT），等待退出<=15秒、关闭句柄并排空接收器，再统一精简/核验；优雅退出未确认、接收异常、部分行/非法JSON、身份或日志覆盖失败均使组无效，不静默重跑。B 测量期间不解析文件、不额外 flush/fsync/tee；结束后流式生成小型精简表示替换原日志，不创建备份。两种路径使用同一 `compact_line` 转换，保留全部正常/失败请求行和原字节数。
- 第一臂前冻结两臂/最多六臂的计划、版本、配置、顺序及规则：A1→B1 都无异常则停止；否则 B2→A2，若两对异常分布重复则停止，不一致才允许 A3→B3。每臂计划10000、120 RPS、GOMAXPROCS=1，完整回放。异常仍按具体传输错误、503/截止/不完整及上一轮同请求长等待判据分列；设施错误/预算中止单独记录。
- 留存<=128 MiB、临时逻辑文件峰值<=512 MiB；启动前参考历史输出体量并按150%估算，预留下一臂留存及运行中32 MiB安全余量。每秒采样总文件大小及 runner `process_time` / 网关接收线程 `thread_time`，与既有网关累计CPU、TCP/节点采样同时保留；直接文件关闭后、替换前再核对逻辑峰值。CPU不含B的测后精简开销，另列其值。输出吞吐/模式差异不是背压的直接测量。预算中止与部分请求数据留存，不能写成完成组。
- 每臂 `output-finalization.json` / `compact-stream-audit.json` 保存退出、排空、完整行数、原字节数/留存字节及接收错误；`output-integrity.json` 核对正常/失败账、网关及Mock覆盖和重复；`arm-analysis.json` 独立复算指标。`test_gateway_output_control.py` 用微型子进程覆盖两种模式字段等价、停服前禁止精简、接收错误/截断传播、Windows定向信号和预注册停止规则。
- `python tests/tail-opt/analyze_gateway_output_control.py <证据目录>` 是中止后只读补充分析：分列缺失响应 request ID、非空ID重复及本地 `(run_id,trace_index)` 身份，保留原 `identity_complete` 判定，不补造ID、不将未启动臂写为正常；输出客户端本地窗口、派发滞后、服务端 Accept 窗口和资源/日志证据。发生无响应的传输失败时，现有“所有行必须有request ID”的严格门禁可能拦住整臂；该限制应如实登记，不能把真实连接拒绝改称漏派发，亦不能在见到结果后放宽本次冻结门禁并继续。

#### 身份审计v2与重新冻结的输出对照（2026-10-30续）

本节替代新实验中旧的全行响应ID门禁；旧证据/原判定不回写。审计契约版本 `runtime_identity_v2`：

- **A 本地完整性**：`request_audit` 的 `local` 以明确 `warmup` 标记/独立阶段文件排除预热；由loadgen manifest的随机 `run_id` 绑定冻结 `measured_trace_ids`，核对CSV行数、派发数、终态数、完整 `(run_id,trace_index)` 集合、缺失/额外/重复和标记有效性。新真实运行要求manifest；每逻辑请求应恰好一次 `http.Client.Do`，多次调用分列且违反当前无应用重试契约，不推断transport实际发送或后端尝试数。
- **B 响应ID**：`response_ids` 单独统计HTTP/无HTTP、非空/缺失/重复及矛盾状态。`request_id` 仍是响应头 `X-Request-Id`，不改名、不填造；无HTTP失败可缺失，有HTTP响应缺预期ID、重复非空ID、无HTTP却带响应ID等会失败。空串不算一种唯一ID。兼容字段 `identity_complete` 仅映射A，所有运行门禁显式读取A/B；`auditable` 为A且B，不包括性能合格。
- **C 日志配对**：`pair_log_audit` 优先用响应ID；仅在本轮独立进程/阶段范围内，排除warm CSV的响应ID后，以唯一trace index补充无响应ID样本的网关关联，再经该网关请求ID关联Mock。模糊或缺少证据明确列出；status0既不强制有日志，也不强制无日志。HTTP响应缺网关记录、完整成功缺Mock记录、模糊网关匹配会使日志门禁失败；连接拒绝无需Mock。后台/transport/后端尝试不从客户端次数推断。
- **D 性能**：`performance` 始终保留失败率、具体传输分类、503、deadline、不完整流；`zero_failure_pass` 独立于审计通过。审计允许37个连接拒绝，不代表性能门槛放宽。`connectex` 本身不等于连接拒绝，按错误文本区分refused/reset/EOF/dial timeout/unknown。
- 历史补充必须 `analyze_gateway_output_control.py <旧根> --review-legacy --out <全新目录>`；生成v2结果、保留原审计和分析器SHA，不改旧 `protocol.json`/`request-audit.json`/`status.json`，不追认为完成旧A/B。`analyze_runtime_reproduction.analyze(..., review_legacy=True)` 只允许跨旧契约补充；同版本数据仍严格比对运行账。
- 新对照仍为A1→B1、必要时B2→A2/最多A3→B3；每个新臂前后记录 `versions-*-before/after.json`，比较冻结脚本、二进制和输入SHA。文件变化/删除即停止并记录发生阶段，不覆盖外部改动，也不声称已启动进程热加载了磁盘变化。整对预留留存预算，避免启动无法容纳的下一对。冻结后不改共享脚本。
- `test_identity_audit.py` 用微型合成样本验证四类门禁、manifest绑定、缺失/重复/预热/尝试数、status0带服务端证据及脚本漂移；不启动负载。同期对照始终使用新目录，旧A1只用于补充解释，不作为新臂。

#### 异常同期runtime trace取证（2026-10-30）

本节只登记**固定A工况下的同期取证**方法。它不是性能修复、不是调度消融、不是50/30验收。

- **唯一目标**：固定A工况，在异常发生时取得带时间覆盖证据的短时网关runtime trace，并判断证据能否缩小根因范围。继承上一轮有效A1的protocol（120 RPS、10000正式请求、同一冻结轨迹/预热、同一Mock参数、各进程GOMAXPROCS=1、并发4096、拨号128、连接预热0、截止30s、drain30s、网关stdout实时精简管道）。
- **两项事先登记的差异**：(1) 网关配置带**管理密钥**——`/debug/pprof/trace` 走管理鉴权，改用业务密钥会**扩大**鉴权范围，取证不允许；(2) 客户端**重建**并登记新SHA——正式CSV运行结束才写，无法驱动实时触发。新客户端属新的诊断协议，不得与旧二进制混称完全相同条件。
- **取证入口**：`/debug/pprof/trace?seconds=N`，管理密钥鉴权（无密钥401、错密钥403、业务密钥403）。不关闭鉴权、不扩大监听范围。Go 只允许同时一个trace；trace 响应体在结束时一次到达，因此**记录区间≈[请求时刻, 请求时刻+seconds]**，不是事后追溯。
- **实时触发**：客户端诊断事件通道（见 `docs/interfaces/tooling.md`「实时诊断事件通道」）是唯一触发源。A=实时连接拒绝；B=其它传输错误（分别登记，不混称拒绝）；C=写完未收到首字节达10000ms的**长等待候选**。触发去重、每轮最多一次trace，多个事件共享同一次取证；正常窗口不持续开启trace。
- **覆盖判定**：只有能证明trace**自身记录区间**与异常持续区间重叠，才称覆盖异常窗口。事后触发的trace明确标为「事后证据」。「trace接口返回成功」不证明捕获了异常；超下载上限的文件不算有效trace。连接拒绝后启动的trace不能追溯此前状态。
- **长等待候选只是候选**：最终仍按既有完整判据确认（写完→首字节≥10000ms **且** 客户端TTFT减handlerTTFT≥1000ms）。客户端侧长等待单独出现**不是**异常——网关自身回放或合并（`HIT`/`MERGED`）的缓存响应会产生同样的长等待而无前处理停顿。判定为 `contemporaneous` / `candidate_only` / `after_the_fact` / `no_anomaly` / `invalid_trace` 五类，不得把候选写成异常。
- **C 日志配对的已知误报**：`pair_log_audit` 把「完整成功但无Mock记录」记为缺口，而网关自身产出（`HIT`/`MERGED`）的响应**本就没有**第二次Mock生成。该缺口须由 `explain_missing_mock_records` 按缓存命中状态**解释**；无法解释的缺口才是真缺口并使该臂作废。
- **预算**：最多3轮正式负载，每轮最多一次短时trace（默认3秒），新增最终留存≤128 MiB、临时逻辑产物峰值≤512 MiB；trace下载流式写入并有硬上限，超限明确标记不完整。捕获到具有明确异常时间重叠的有效trace后，完成该轮及排空即停止；3轮均未捕获则停止并保留阴性结果。不因复现失败擅自增加负载、轮次或放宽门槛。
- **工具**：`tests/tail-opt/run_gateway_anomaly_trace.py`（编排）、`anomaly_trace_trigger.py`（触发与流式抓取）、`analyze_runtime_trace.py`（覆盖判定与Mock缺口解释）、`validate_anomaly_trace_toolchain.py`（工具链自检，**不算异常复现**）、`smoke_runtime_trace.py`（准备阶段冒烟，**排除在正式结果之外**）。`test_anomaly_trace_trigger.py` 覆盖分类、去重限额、下载上限截断、覆盖分类与候选/异常区分。

#### 旧A1只读时间线归因复核（2026-10-30）

本节只登记**对既有旧证据的只读归因复核**方法。它不启动任何服务、不跑负载、不做 trace/pprof/故障注入、不改生产代码、不改旧实验的 protocol/审计判定/原始 CSV/日志。

- **唯一目标**：回答「旧A1的连接拒绝与长等待集中出现时，已有的CPU/TCP/节点/Accept观测能支持或排除哪些解释，哪些信息根本没被记录」。**不要求找到根因；数据不足本身可以作为结论。**
- **冻结方法（先登记再计算）**：相对零点 = 正式轮 CSV 最早的 `started_at`；**主观察窗口 20–35 秒**，**上下文窗口 15–45 秒**，同时保留整轮概要；长等待判据沿用旧实验已冻结口径（写完→首字节≥10000ms **且** 客户端TTFT−handlerTTFT≥1000ms）。窗口与判据在跑数前写进工具常量，结果由工具计算，避免看图挑窗口。
- **时间字段契约**：请求起始=CSV `started_at`；拒绝终态=`started_at + total_elapsed_ns`；写完/首字节=`started_at + 各自 elapsed_ns`；Accept 返回=网关 `gateway_accept_return_unix_ns`；网关 handler 进入 **≈** 日志行 `ts − duration_ms`（`ts` 是访问日志**写出**时刻，**不是**请求进入时刻）。同进程耗时保留单调时钟语义；跨进程墙钟只作代理量，须登记精度与校准缺失。时间缺失、零值、负差、重复事件分别统计，**不自动修补**；Dial→Accept 的负差不截断为零。
- **配对口径**：网关只在**连接的首个请求**上写 Accept 侧字段，因此 Dial→Accept 配对是**连接级**的（配对数 ≠ 请求数）；客户端 `connection_established_unix_ns` 是「Dial 返回后取样时刻」且挂在连接对象上，连接复用时取该连接自己的建连时刻。
- **必须区分「终态事件点」与「持续等待区间」**；不得用整轮分位数代替异常窗口内的观测——整轮只有分位数时明确写「不能做同期对齐」。
- **不得由 `connection_refused` 直接推出 backlog 溢出**；5 秒级 TCP 快照不能证明 1.735 秒窗口内无瞬时变化；平均 CPU 正常不能排除两次采样之间的尖峰；没有异常同期 trace 不能断言 goroutine 调度机制。
- **工具**：`tests/tail-opt/analyze_a1_timeline_attribution.py`（只读归因复核，输出机器可读统一时间轴：逐秒客户端事件、可对齐的 CPU/TCP/节点采样、时间字段来源与缺测清单、与独立复核的核对、输入 SHA 前后核验）与 `tests/tail-opt/test_a1_timeline_attribution.py`（纳秒解析、窗口判定、长等待判据边界、拒绝分类、有符号差值、CPU 空洞、缺测分类、端到端合成夹具）。工具**拒绝覆盖**已存在的输出文件，且不得把输出写进旧证据目录。

#### 旧A1只读归因的分析方法 v2（2026-10-30续）

v2 与 v1 使用**完全相同的旧输入**，是**方法修正后的重新分析**，**不是新实验**。v1 的机器可读结果保留不改，v2 另存新文件；两版结果都在结果 JSON 的 `method.supersedes` / `previous_result` 里互相登记。

- **两条独立时间轴（v1 的主要缺陷已撤回）**：`request_start_group` 按 `started_at` 分桶，给出**该秒发起请求的最终结果**；`event_time_group` 按事件**实际发生时刻**分桶（首字节=`started_at+first_response_byte_elapsed_ns`，终态=`started_at+total_elapsed_ns`，长等待写完/首字节同理）。秒桶为半开区间 `[k,k+1)`，用整数纳秒计算。**不得**把两轴混在一张表里，也**不得**做「不同轴上每秒派发数=终态数」这种核验。
- **成功口径收紧不放宽**：完整成功=`status_code=200` **且** `response_complete=true`；HTTP 错误、200 但流不完整、传输失败、未知四类分别登记；分类互斥且穷尽，逐秒合计守恒。
- **缺失/零/非零分离**：任何时间字段的 `or 0` 写法都不允许——缺失登记为缺失、真实零值按实测登记、非零值给出最大值；多次事件或矛盾标记单独登记，**不取一个冒充唯一事件**。Accept 调用历时、间隙、Accept→Active、Active→Handler、终态耗时、残差分解各自给覆盖账。
- **Accept 观测的覆盖范围必须写进字段说明、机器结果、表格标题与报告**：只覆盖「可与正式业务请求配对的**连接首请求** Accept 返回记录」，**不覆盖**全部业务连接、管理/监控连接、监听器全部 Accept 调用与内核事件流。零计数只说明「该秒桶没有可配对记录」，**不得**推出监听器停止、accept goroutine 停顿或内核没有接受连接。
- **两个 Accept 代理量分别命名**：「Accept 返回墙钟 − 客户端请求起始」是**更宽窗口**（含建连等全部等待）；「Accept 返回墙钟 − 客户端 Dial 成功取样时刻」是**连接级跨进程墙钟代理**。二者共用同一个 Accept 返回样本点，**不是**两份独立测量，**不得**互相替代或混称「Dial→Accept」。
- **残差命名**：客户端总耗时 − (Accept 相对请求起始时间 + gateway duration) 称为「**按当前端点定义计算的同请求分解残差**」；端点边界不完全一致、`duration_ms` 截断到毫秒、含跨进程墙钟假设、日志写出时刻≠最后字节交付时刻 ⇒ **不得**无条件解释为精确的客户端读响应耗时，也不得只用中位数概括全部请求。
- **机制判断只允许四档措辞**：直接观察到 / 与数据相容但未确认 / 现有证据反驳到某个明确范围 / 无法区分。「没有测到」不写成「已排除」；一次 LISTENING 快照只证明该次取样，不能排除相邻时刻的短暂变化。
- **证据独立性必须按接口契约核对**：网关 CPU 与 `/metrics` 可达性来自**同一次抓取**，不是两份独立证据，缺测≠CPU 为 0，采样器抓取等待不能直接推成网关停顿；`ingress_ms` 的起点是客户端墙钟时间戳（`X-Client-Ready-Unix-Nano`），与墙钟代理量**独立性未确认**；`stage_queue_wait_ms` 按 M11 契约来自上游 `X-Mock-Stage-Timing`（**后端**排队），网关自身排队是另一个字段 `queue_wait_ms`，缺字段时标**未知**，不凭字段名含 queue 就认定属于网关。
- **CLI**：`analyze_a1_timeline_attribution.py --arm <目录> [--artifact-root <目录>] [--previous-result <v1结果路径>] [--compare LABEL=DIR ...] --out <新文件>`。`--previous-result` 只读取并登记上一版结果的哈希，**不覆盖**它；`--out` 仍是拒绝覆盖的新文件。
- **回归**：`python -m unittest discover -s tests/tail-opt -p "test_a1_timeline_attribution.py" -v` 覆盖两轴分桶、HTTP 错误与 200 但流不完整不算完整成功、缺失不补零、真实零值保留、两个 Accept 代理量区分、机制措辞四档，以及复刻 37 次拒绝 + 141 条长等待的合成端到端夹具（验证统计修正**不改变**这两个计数与身份集合）。

### 固定全冷归因纠偏与开环对照（2026-10-29）

- `python tests/tail-opt/analyze_baseline_ledger.py <source> --out <new-directory>`：只读原始三轮证据，使用全量访问日志和 CSV；新目录拒绝覆盖。无 `--out` 时写到 `<source>/corrected`。不再回写原报告或仓库文档。阶段均值/P99 仅作参考比值；输出逐请求配对正文窗口差值、覆盖率和边界误差，不输出因果 TPOT 残差。503 不自动算超时；队列复检与应用层可见重试分开统计。
- `python tests/tail-opt/run_attribution.py --source <source> --stage comparison`：手工专项，启停自有 Mock/网关进程，默认每 arm 10000 请求、80 RPS、3 轮，三组顺序轮换。`--source` 含冻结 `bin/{gateway,mock,loadgen}.exe`、`measured.jsonl` 与 `warm.jsonl`。复用原二进制与 Mock 参数，按确定性 `at_ms` 完整开环回放，不使用闭环发送窗口；统一关闭连接预热。
- `python tests/tail-opt/analyze_attribution.py <campaign-directory>`：复核完整或部分矩阵，输出 `ATTRIBUTION.md` 与 `attribution-audit.json`；同请求客户端/网关首正文窗口差值单列且不作因果归因；逐轮核对轨迹、请求身份、实际快慢落点、输入档交叉计数和客户端派发滞后。梯度诊断在请求内先计算 queue_wait/TTFT，再汇总尾部比例，避免把阶段均值/P99 冒充可加贡献。
- `--stage gradient --rates 40,60,80,120,160`：独立负载梯度；`--stage pools`：独立 64/512 输出双峰，比较无分池、阈值 256 与分布中点 288。这两个阈值在该双峰上分类相同，第三组只能作为重复，不能伪称独立策略证据。固定成员各含一个快节点和一个慢节点。
- `--stage queue-budget --rate 160 --rounds 1`：独立归因控制，只显式设置 `routing.queue.max_redispatch_attempts=2001`（对应 2000ms/1ms+1），其余保持固定；用于核对“未配置却实际只有3次复检”的默认装配缺口，不修改生产默认，也不替换原梯度。
- `--stage pools-shared --rate 80 --rounds 1`：独立默认共享溢出控制，保持相同64/512测量轨迹、阈值256及成员/保留槽，仅把每池 overflow 设为 shared；与补充优先模式分开报告。
- 双峰场景复用原预热轨迹（输出预算全部512），测量阶段再切换到64/512；因此包含请求类别切换和可能的池冷启动，不得单独声称稳态分池收益。各输出档另外报告完整Mock decode TPOT，避免短输出8单位聚合窗口偏差被误当成生成速度收益。
- `--out` 使用全新目录；默认在 `MAAS_GATEWAY_ARTIFACTS_ROOT` 或项目父目录创建时间戳目录。产物含协议/脚本/二进制哈希、轨迹、逐请求 CSV、网关/Mock 日志、逐节点采样、测量后的 metrics.prom（抓取失败留错误记录）、状态与报告。失败保存 `failed` 状态并清理自有进程，不覆盖旧轮次。源目录与输出目录均在运行时解析为绝对路径，源码不写个人路径。
- 直连 Mock 不回传 request ID，直连身份由 trace index 与固定目标保留；Mock 阶段日志不能逐请求连接，缺测明确展示，不填零。网关面与历史基线可按 request ID 配对。CSV 内 Mock decode 诊断与客户端请求同行。
- `python -m unittest discover -s tests/tail-opt -p test_attribution.py -v`：统计回归，不启动服务。验证分位数不能直接相减归因、配对窗口边界、零值/缺测、503、prefill 下界与按实际容量/时间计算的节点槽占比。

所有对照都报告失败、超时和客户端派发滞后；成功请求分位数有条件性，不能以丢弃失败来宣称达标。少于一万条的 arm 是探索性。它们不进入默认 `run-all.ps1`，不代表真实推理引擎性能或正式 50/30 验收。

2026-10-29：run-all 的子脚本输出经 Out-Host 展示，Invoke-TestScript 仅返回退出码布尔值，避免非空输出数组把失败误判为通过。

P3回归不要求异构动态路由在无共享前缀时强制均分；改为检查请求成功及共享前缀阶段真实的亲和目录命中增量。租户头测试需要显式可信本地代理夹具，Mock的model_name须与配置中的metrics_label_filters一致。

P0轮询分布断言只在未启用动态调度时生效；动态模式检查8次请求成功且有实际后端归因，动态避慢效果由P1故障/恢复对照覆盖。

2026-10-29 tests/tail-opt/verify_fixes.py统一九组冻结消融，默认各60秒，非60秒需--allow-long；使用新时间戳目录不覆盖历史。包含独立语料、20ms预算、输入隔离、拨号门、计量差值、答案来源与进程退出审计。reproduce.py与run_l3_once.py转入该入口。

### `tests/run-all.ps1` — 一键回归入口

```text
pwsh -File tests/run-all.ps1                   # 功能回归（约 1 分钟）
pwsh -File tests/run-all.ps1 -IncludeBenchmark  # 外加压测资产（约 10 分钟）
```

**前提**：`deploy/start.ps1` 已在另一个终端启动服务（或手动启动 mock + gateway）。

**为什么压测资产默认不跑**：它们会重启网关、改后端参数、清空缓存，属于「有副作用的实验」而不是「功能回归」。混在一起会让「跑一遍确认没坏」变得又慢又不可预期。

**退出码**：全部通过 → 0；任一失败 → 1。汇总表逐项打印 `[PASS]` / `[FAIL]`。

#### 8 个功能回归套件

| 序 | 套件 | 验证什么 |
| --- | --- | --- |
| 1/8 | `structure-gate.ps1` + `go vet` + `go test`（本机支持时加 `-race`） | 先跑结构门禁（见下），再跑全部单元测试与静态检查。**不支持 `-race` 时会退化为普通 `go test` 并调整显示标签** |
| 2/8 | `smoke-p0.ps1` | 网关冒烟：鉴权、错误码、流式透传 |
| 3/8 | `p1-routing.ps1` | P1 动态调度 |
| 4/8 | `p2-cache.ps1` | P2 多级缓存 |
| 5/8 | `p3-prefix.ps1` | P3 前缀亲和 |
| 6/8 | `p2_singleflight.py` | P2 防击穿（并发合并） |
| 7/8 | `p4-reliability.ps1` | P4 可观测与可靠性 |
| 8/8 | `contract_openai_sdk.py` | OpenAI SDK 契约测试 |

#### `tests/structure-gate.ps1` — 结构门禁

```text
pwsh -File tests/structure-gate.ps1
```

**为什么它是回归的一部分而不是可选项**：本仓库允许「只读自己模块 + 按接口文档调用其他模块」的并行开发，前提是总纲、17 份模块接口文档、源码边界声明头、agent 薄壳这四件事一直齐全。这四件事任何一处缺失都不会让功能测试变红，所以必须单独设一道门。

**它是纯静态的**：不需要服务在跑，因此放在回归最前面——结构坏了就不必再谈功能验证。

**它怎么取路径**：先把 `tools/structurecheck` 编译到 `ArtifactsDir`（`go -C <仓库根>`，不依赖当前工作目录），再用 `-root <绝对路径>` 执行。两条合起来，脚本可以从任意目录被调用。Go 的位置优先取 `MAAS_GATEWAY_GO_BIN`（绝对路径），否则走 `PATH`。

#### `-IncludeBenchmark` 追加的 3 项

| 序 | 套件 | 参数 |
| --- | --- | --- |
| 9/11 | `p5-loadcurve.ps1` | `-Rates "30,40,50,60" -Duration 15s -Repeats 1` |
| 10/11 | `p5-benchmark.ps1` | `-Rate 60 -Duration 20s -Rounds 2 -Concurrency 160` |
| 11/11 | `p5-distribution.ps1` | `-Rate 23 -Duration 15s -Rounds 3` |

### `tests/gateway-visual-test.ps1` — 自包含可视化验收

```text
pwsh -File tests/gateway-visual-test.ps1              # 编译 + 拉起服务 + 跑用例 + 出报告
pwsh -File tests/gateway-visual-test.ps1 -SkipBuild   # 复用已有 bin/，跳过 go build
pwsh -File tests/gateway-visual-test.ps1 -Attach      # 只测不启停（服务已在跑时用）
```

**双击入口**：仓库根的 [`run-gateway-test.cmd`](../../run-gateway-test.cmd) 是给不熟悉命令行的人用的薄启动器——双击即跑，跑完自动用浏览器打开报告。它只做三件事：用 `%~dp0` 推导仓库根、检查 `pwsh` 是否存在、转调本脚本并加 `-Open`；**不含任何测试逻辑**，改测试请改本脚本。附加参数会原样透传（`run-gateway-test.cmd -SkipBuild`）。

⚠️ 该 `.cmd` **刻意只用 ASCII**：`cmd.exe` 是逐行按当前控制台代码页重读批处理文件的，写中文会被拆坏、进而破坏解析，`chcp 65001` 也救不回来（实测会把整个文件解析成一堆 `is not recognized as an internal or external command`）。所有面向人的中文输出都留在本脚本里，由 `pwsh` 按 UTF-8 正确读取。

**编译是可选的，找不到 Go 不算失败**：脚本按 `MAAS_GATEWAY_GO_BIN` → `PATH` 上的 `go` 的顺序解析工具链；两者都没有时**跳过 `go build`**，直接用 `bin/` 下随包提供的可执行文件，并在报告里留一条说明。交付包本来就带预编译的 `bin/gateway.exe` / `bin/mock-backend.exe` / `bin/loadgen.exe`，换机不装 Go 也能跑——双击启动器面对的多半就是这种机器，「没有编译器」不该让整轮验收以红色报错收场。

> 这里踩过一次坑：早先查找的环境变量名写成 `$env:GO_BIN`（项目约定是 `MAAS_GATEWAY_GO_BIN`），且回退时直接调用裸 `go`。在 `$ErrorActionPreference = 'Stop'` 下命令找不到会升级成**终止错误**，连后面的回退分支都走不到，双击启动当场红屏退出。现在先解析出可执行文件再调用，并把 build 失败与工具链缺失分开处理。

**它和 `run-all.ps1` 的分工**：`run-all.ps1` 是「跑一遍确认没坏」，前提是服务已在另一个终端起好，结论留在终端里。本脚本是「跑一遍给人看」，**自己构造环境、自己收拾现场**，并把结论渲染成一张可离线打开的单页 HTML 报告——验收、演示、留证用它。

**为什么它不并进 `run-all.ps1`**：它会拉起并杀掉 mock 与网关（占用 9001 / 9002 / 9003 / 8080）、清空 L1/L2 缓存，属于禁止事项 1 所说的有副作用资产。

**参数**：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `-Config` | `<仓库>/config/config.nogate.yaml` | 选它是因为它 `l3.enabled: false`（无需 Qdrant 与 embedding 服务），同时精确缓存、前缀亲和、动态调度都开着 |
| `-Base` | `http://127.0.0.1:8080` | 网关地址 |
| `-ApiKey` | `sk-dev-local-only` | 业务 Key，取自默认配置 |
| `-Model` | `qwen2.5-14b-instruct` | 目标模型 |
| `-GatewayPort` / `-MockAPort` / `-MockBPort` / `-MockCPort` | `8080` / `9001` / `9002` / `9003` | 监听端口 |
| `-Attach` | 关 | 不启停服务 |
| `-SkipBuild` | 关 | 不编译，直接用 `bin/` 下已有二进制 |
| `-BaselinePort` | `8090` | 直连基线代理 `bin/baseline.exe` 的监听端口，只在跑对照时用到 |
| `-SkipCompare` | 关 | 跳过「直连基线 vs 经过网关」的真实并发压测对照（约省 5 分钟） |
| `-CompareConcurrency` | `24` | 对照的并发度。提升幅度强烈依赖它，见下文「提升幅度取决于并发度」 |
| `-CompareRequests` | `1200` | 每面每轮的请求条数（轨迹长度） |
| `-CompareRate` | `40` | 轨迹的到达速率（rps），决定一份轨迹铺开多长的时间窗 |
| `-CompareRounds` | `3` | 交替轮数，与项目「交替 ≥3 轮」的方法学一致 |
| `-OutDir` | `<ArtifactsDir>/gateway-visual-test/<时间戳>/` | 产物目录 |
| `-Open` | 关 | 跑完用默认浏览器打开报告 |

**产物**：`report.html`（单页可视化，内联 SVG，无外部依赖）、`report.json`（机器可读）、`requests.csv`（逐请求实测值）、`services/*.log`；跑对照时另有 `compare/`（`trace.jsonl`、每面每轮的 `<label>.csv` 与 `<label>_summary.json`、loadgen 日志）。

**退出码**：50 条全部通过 → 0；任一失败 → 1。**对照小节（TTFT / TPOT 提升）不参与这个判定**——它是信息性面板，不是断言。

**为什么要扫配置文本探测能力**：`config.dev.yaml` 有 `admin_api_keys` 但 `l3.enabled: true`（无 Qdrant 的机器启动即退出）；`config.nogate.yaml` 的 L3 关着，却没有 `admin_api_keys`，管理端点会返回 403。脚本用正则探测这两项，把 K1 的断言在「失败关闭（403 `admin_not_configured`）」与「管理面可用」之间切换，**默认配置下断言的是安全地拒绝，而不是管理面成功用**。

**三个后端怎么分工**：mock-a（120 ms / 8）、mock-b（260 ms / 14）都正常服务，用于观测路由分布；**mock-c 用 `-down` 故障注入**——它是 `mock-small` 的唯一上游，这样「唯一实例不健康 ⇒ 502 `no_available_backend`」就是确定性用例而不是碰运气。启动后固定等 4 秒（覆盖 `collector.health_interval_ms: 3000` 的第一轮健康探测），否则 mock-c 还没被标记不健康，D1 会假失败。

**I 组为什么用并发验分散**：I1 只断言「落点合法」（`X-Backend-Id` 非空且属于 `mock-a` / `mock-b`，不回落 `mock-c`），I2 才断言「分散到 2 个实例」。早先 I1 是拿 12 条**串行**请求断言必须覆盖 2 个实例，实测约三成概率 12 条全落 mock-a 而判失败——那是把正确行为当缺陷：实例都不忙时，代价函数选更快的 mock-a 本来就对，分散只在实例变忙、代价接近时才该发生。I2 用 16 路并发，实测三轮均为 `mock-a=9, mock-b=7`，是确定性结果而非抽样。

### 直连基线对照的口径（`report.html` 里唯一的「提升」数字来源）

报告原本只测网关自己，算不出「提升」，所以本脚本额外拉一个**直连基线面**：用项目自己的 `bin/loadgen.exe` 造负载，一面打到 `bin/baseline.exe`（直连轮询转发器，对应赛题「不经过智能网关，直接调用后端 vLLM/TensorRT-LLM」的基线定义），另一面打到网关，两面回放**同一条轨迹**。

| 项 | 口径 |
| --- | --- |
| 负载 | `bin/loadgen.exe` 真实并发压测：并发 24，每面每轮 1200 条、到达速率 40 rps、重复率 50%、数据集 200（与赛题「50% 重复 + 50% 随机」同构） |
| 轨迹 | 用 `-trace-out` 只生成一份轨迹文件，两面用 `-trace` 回放同一份，保证两面看到的请求序列逐条相同 |
| 直连面 | `bin/baseline.exe` 在 mock-a / mock-b 之间**轮询**转发，不直连单实例——否则基线会被 260 ms 的 mock-b 拖成不公平的靶子 |
| 轮次 | 3 轮，逐轮**交换两面顺序**（奇偶轮调换），抵消先后顺序带来的漂移 |
| 冷态 | 每轮进网关面前 `POST /debug/cache?action=reset`，两面都从冷态开始 |
| TTFT | loadgen 记录的 `ttft_ms`，取 **P99**。**必须排除 `warmup=true` 的行**——1200 条的跑测会写出 1600 行（含 400 行预热），不排除的话 P99 会从 294.5 变成 456.8，与 loadgen 自报对不上 |
| TPOT | loadgen 记录的 `tpot_ms` 的**均值**，只统计 `tpot_ms > 0` 的行（缓存回放是单帧、没有解码期） |
| 为什么用 P99 与均值 | 与赛题计分口径一致。而且网关面的 TTFT 是双峰分布（约一半命中缓存 ≈2 ms、一半走后端），中位数正好落在分界上：并发 12 与并发 24 实测出 292.5 ms 与 139.3 ms，是同一个分布翻了面，不是性能差异 |

**为什么改用并发压测（而不是早先的串行对照）**：串行发请求时在途数恒为 1，**越不过 mock 后端的拐点**（`-queue-threshold 16` 之上才开始按 `-queue-slope-ms` 加延迟），网关的调度能力没有发挥余地。实测串行口径下 TPOT 提升在 4.9% ~ 22.8% 之间乱跳，且每轮幅度完全由「较慢的 mock-b 恰好占了几条」决定——量的不是网关，是抽样运气。同一台机器换成真实并发后，逐轮结果立刻收敛：

| 并发 | TTFT P99 提升 | TPOT 均值提升 |
| --- | --- | --- |
| 12 | 37.6% | 46.3% |
| 24（默认） | 36.3% | 46.5% |
| 48 | 42.4% | 68.8% |

（并发 12/48 两行来自另一次三面消融实验的实测值，量级可参考；本脚本默认取 24，其 46.5% 与正式 F5 的 43% 吻合。）

**提升幅度取决于并发度，所以报告必须把并发度印出来**：直连面没有准入控制，负载一涨就在 mock 的队列里堆积（实测派发迟到 P50 达 9,250 ms），TTFT P99 从 294 ms 一路涨到 468 / 1451 ms；网关面有准入与调度，TTFT P99 在并发 12/24/48 下都钉在约 294 ms。**所以提升不是网关的固有属性，而是「负载超出后端承载能力」这个条件下的属性**——报告把并发度、每轮样本数、实际 QPS、派发迟到一并列出，正是为了让这个条件可复核。

**必须一起看落点表**：TTFT 的提升极稳（三轮 37.62% / 35.71% / 36.25%），TPOT 略晃（46.33% / 46.82% / 46.28%），因为后者还取决于「后端请求里较快的 mock-a 占了多少」（mock-a 8 ms/token、mock-b 14 ms/token）。报告在提升图下方固定附一张**请求落点表**，并在页脚列出**逐轮提升**。

**落点名会归一**：直连面经过 `baseline.exe` 时 `X-Backend-Id` 是上游 URL（`127.0.0.1:9001`），经过网关时是节点名（`mock-a`）。脚本把两者归一成节点名，否则落点表看起来像打到了四台不同的机器。

**非 `-Attach` 时启动前检查端口占用**：`Wait-Port` 只能回答「端口有没有人在听」，回答不了「听的是不是我刚起的那个」。端口上已经有别的服务时 `Start-Svc` 会绑定失败而 `Wait-Port` 仍立即成功，整轮就会**静默地测到别人用另一份配置起的服务**——报告看不出异常，只有失败用例的模式在暗示配置不对（实测那一轮缓存用例全报 `X-Cache-Status: DISABLED`，因为占着 8080 的进程用的是 `cache.enabled: false` 的配置）。现在启动前会列出占用端口的 pid 与完整命令行并直接中止；`-Attach` 模式不查网关端口（本来就该由外部提供）。

**本节数字不是决赛计分结果**：样本量（每面 3,600 条）远小于正式压测，报告内已显式声明，且刻意不与交付材料互相引用，避免两处漂移。

**可视化内容**：四张记分卡、结论横幅、**TTFT / TPOT 提升图（相对直连基线，带赛事评分档位刻度线）+ 轮次明细表 + 请求落点表**、按用例组（A–K）着色的用例矩阵、缓存裁决环形图、后端分布条形图、延迟瀑布图（流式请求把 TTFT 与解码画成两段）、用例明细表（失败行同时回显期望值）、运行环境指纹（配置 / 网关二进制 / 脚本三层 sha256）与复现命令。提升图刻意排在结论横幅之下、用例矩阵之上：它是唯一一张直接回答「网关到底快了多少」的图，其余图回答的是「网关有没有按预期工作」。

### 需要手工调用的专项脚本

以下 **17 个**脚本**不被 `run-all.ps1` 引用**，需要按需手工执行（`README.md` 有各自的用法说明）：

| 脚本 | 用途 |
| --- | --- |
| `gateway-visual-test.ps1` | 自包含可视化验收：自己拉起 mock 与网关、跑 50 条端到端用例、渲染单页 HTML 报告后收拾现场。**不并入回归的原因是有副作用**（占端口、清缓存），见上一节 |
| `ablation-attribution.ps1` | 归因消融：缓存 / 亲和对 **TTFT 与 TPOT** 的各自贡献；强制多前缀负载，并拆分 `HIT`、`MERGED` 与免后端推理比例 |
| `diag-timeseries.ps1` | 故障时序诊断：把一次压测拆成每秒一格，用于定位暂态问题 |
| `p5-affinity.ps1` | 前缀亲和专项。**必须用多前缀负载**，单前缀下测不出差异 |
| `p5-cache-ttl-probe.ps1` | 缓存 TTL 探针 |
| `p5-hetero.ps1` | 异构集群（vLLM + llama.cpp 共存） |
| `p5-longrun.ps1` | 长稳测试（题面规定 10 分钟） |
| `p5-real-longrun.ps1` | 真机长稳，需 llama.cpp |
| `p5-retry-acceptance.ps1` | 重试验收 |
| `p5-sample.ps1` | 采样 |
| `p5-strict-campaign.ps1` | 真机严格复测：固定轨迹 + 每面重启 llama.cpp + 交替 A/B + 零失败门控 |
| `p5-strict-pairs.ps1` | 配对分析：固定轨迹让两面收到同一条请求，可做逐请求配对 + 符号检验 |
| `p5-tpot-sweep.ps1` | TPOT 参数扫描 |
| `live-fanout-http.ps1` | 编译当前源码并启动本地 Mock 与网关，验证真实 HTTP/SSE 路径的 live fanout、回退和可选 shadow 残差证据；占用本机 18080/19001 端口，不属于默认回归 |
| `final-preflight.ps1` | 决赛现场只读预检：校验最终配置、网关/直连后端可达性、模型身份和可选指标能力 |
| `final-benchmark.ps1` | 决赛计分对照：直连后端 A 面与优化网关 C 面的固定轨迹、10 分钟、交替运行实验；要求外部后端重置脚本或明确标记为不可计分 |
| `preliminary-benchmark.ps1` | 初赛基准压测，并用 `tools/documents/templates/preliminary-report-template.html` 生成初赛报告 |

**配对分析的价值**（`p5-strict-pairs.ps1`）：固定轨迹让两面收到同一条请求，因此可做**逐请求配对 + 符号检验**，比单看 P99 更稳。P99 只反映尾部 1%——旧数据两轮 65.8% / 93.8% 的差异正说明这一点。

⚠️ `p5-strict-campaign.ps1` 需要 llama.cpp（`:8000`）与真机配置，**会重启网关与基线，结束后默认停在真机环境**——执行前注意它会改变本机运行状态。

### CI 工作流：`.github/workflows/repository-hygiene.yml`

在 `push` / `pull_request` 到 `main` 时运行，环境变量 `MAAS_GATEWAY_PROJECT_ROOT = ${{ github.workspace }}`。

| 步骤 | 做什么 |
| --- | --- |
| 1. Check out source | — |
| 2. Set up Go | 按 `go.mod` 的 `go` 指令装 Go（`go-version-file: go.mod`），避免 CI 与开发者本机两套版本各行其是。**只用于第 5 步编译结构校验工具** |
| 3. 校验必需治理文件 + Python 语法 + 方案同步 | 检查必需治理与正式方案文件存在，对 `tools/documents/*.py` 跑 `py_compile`，并运行 `verify_project_plan_sync.py`；缓存契约文档、方案生成源、同步清单和 DOCX 任一不同步都会失败 |
| 4. 拒绝机器特有绝对路径 | 扫描 `cmd`、`internal`、`services`、`tools`、`tests`、`deploy`、`config` 下扩展名为 `.go` / `.py` / `.ps1` / `.sh` / `.yml` / `.yaml` / `.json` 的文件，命中以下模式即失败：Windows 盘符绝对路径、`/Users/`、`/home/<用户>/`。**`*.example.*` 文件跳过** |
| 5. 结构校验（模块边界） | 调用 `tests/structure-gate.ps1`（内部编译并运行 `tools/structurecheck`），校验总纲与各模块接口文档的必需章节、源码边界声明头、agent 薄壳文件、Markdown 链接与锚点 |

**这个工作流故意不做的事**：不构建、不运行网关与 Mock（它不知道如何起服务），不跑任何功能或压测套件。它只做**静态治理校验**。真正的功能验证靠 `tests/run-all.ps1` 人工执行。

**唯一的例外是第 5 步**：结构校验工具要用 Go 编译，所以 CI 装了 Go——但只编译 `tools/structurecheck` 这一个不 import 任何 `internal/*`、不触网的独立工具，不碰网关与 Mock。

**路径扫描的两个语义坑**：

1. 扫描范围**不含** `.md` 文件，因此文档里可以写示例路径（`README.md`、`.env.example` 里的占位符路径不会被拦）。
2. `*.example.*` 跳过规则意味着 `config/config.example.yaml` 里的路径示例不会被拦。

扫描根必须存在，枚举和读取失败均失败退出。Windows 路径测试仅允许三条已登记字面量：逐条核对文件、完整行、所属完整测试块 SHA 和块内位置；同文件或同一行的其他命中仍拒绝。UNC 与非 ASCII 家目录识别仍为已知边界，本轮不扩展规则。

### 测试的跨设备约束

所有脚本必须遵守铁律 7：

| 要求 | 实现方式 |
| --- | --- |
| 项目根来自稳定来源 | `MAAS_GATEWAY_PROJECT_ROOT`（若设置则校验为绝对路径），或从 `$PSScriptRoot` / `__file__` 推导 |
| 仓库内相对路径不依赖当前目录 | 一律相对项目根解析；CI 另行拒绝盘符与个人目录 |
| `ArtifactsDir` 回落 | 环境变量未设时回落到仓库内被忽略的 `artifacts/` |

所有 PowerShell 入口都在 `GetFullPath` 之前校验环境变量的原始值，因此 `.`、`..\artifacts` 等相对值会被立即拒绝。通过 `Start-Process` 启动子进程的脚本会对配置、模型和 CSV 的绝对路径参数加引号，确保包含空格的项目目录可以运行。

### 固定 80 请求 Mock 观察入口（bm80，2026-10-31）

`tests/l3-acceptance/bounded80.py --plan <绝对路径> --prepare` 只冻结输入、五阶段客户端命令、实际配置和完整服务 argv，并对 A/C 做 `-check-config`；不监听、不发送 chat。去掉 `--prepare` 才执行，必须匹配独占根 `protocol.json` 中 main 授予的 plan SHA。普通 `semantic_perf.py` 门禁保持关闭。原 M8/M14、`Diagnostic`、`ControlledClient`、harness 和历史根只读。

实验根必须显式提供 `--root` 或 `BOUNDED80_ROOT`，CLI 仍必须给出 `--plan`；外部证据单测通过 `BOUNDED80_INPUTS`、`BOUNDED80_PLAN` 指定冻结输入及计划。缺参、相对路径或缺失文件明确拒绝，原输入 SHA 不变。导入模块不初始化实验根。`tests/tail-opt/` 的固定历史观察入口以 `--base` 或 `MAAS_GATEWAY_EVIDENCE_ROOT` 指定外部证据根，不能回落到产物目录；仓库根使用已有项目根约定。回退入口必须显式给出目标、工作区或项目根环境变量，不默认修改当前 checkout；重构输出已占用或期望 SHA 错误时先拒绝写入。

唯一业务顺序为 A warmup6/formal32/有限排空，然后 C 新原生流式 MISS4/warmup6/formal32/有限排空；共80，fixture=0。两臂均 stream/max64/temperature0、最大在途1、原始阶段计划间隔1000ms、drain10s；对称观察代理还保证相邻实际上游调用至少1000ms，禁止积压后追赶。完整原请求体必须匹配单条冻结 user 消息及声明参数，逐字节透传；不得插入 system 或修改温度。Qdrant/两模型全程同实例驻留，每臂新 Mock。所有服务完整 argv 在首条 A 前冻结，spawn 逐项核对；健康轮询、两个真实模型自检 POST、Qdrant/来源观察分别计数，不能记入80业务。

C 的原生八 keyword 由独占零 chat/零 fixture helper 经 Gateway 既有维护生成。仅该 helper 的公开维护参数为30s，原生 PUT 请求/响应与 schema 留证；helper/proxy 退出后另启3s的 C 业务 Gateway，直连同一 Qdrant。模型、阈值、线程错位因素、512/Cosine/WAL1/target segment1/index10000KB 不改变。初4完整流式源在 warmup 前冻结，并与历史非活动 nonstreaming 参考做字节分布差异及当前整根预算复判；无需相等，不延长旧 TTL，不用复制点作语义池。

`bounded80_transport.py` 为两臂添加相同的固定 loopback SSE hop：保存去 HTTP transfer framing 后的完整 SSE entity bytes，记录自身 accept/预算锁等待/来源查询/上游读与下游写/终端 hold/关闭时标；不重试、不重定向。代理只复用 `Diagnostic.check` 的锁，不在热路径另扫证据树。最终 DONE 帧暂留至完整输出和来源审核完成；hold、来源查询及固定调度等待均计入客户端交付耗时，并另列开销。proxy 时钟不得冒充 client 首字节。客户端原 CSV/live 的 `scheduled_at`、`dispatch_lag_ns`、HTTP/write/first-byte/first-last-content/terminal 保持原样；不同 elapsed 起点和进程时钟不得直接相减。

`bounded80_sources.py` 保留原 ans-* 标签于不可变 sidecar，只在预先派生的 client trace 显式清空不适用的静态 HTTP.id 断言，强制动态完整 body/usage/intent/七围栏/TTL 审核接管。DONE hold 内只 `validate_reuse`；看到真实 client live success/complete/output_valid 后才 `complete_request` 登记 producer。下一次实际转发前观察至多42个完整原生点、冻结可见版本与已完成前缀；不等待每个 MISS 入库、不用当前或未来输出倒填 HIT。L3 限当前 native 版本；L1/L2/非L3 MERGED 可用此前已见且仍合法的历史 exact 版本，单列 source_kind。novel 的任何 cached reuse 均失败，positive MISS 可保留为成功 MISS。

原物证协议：`input-manifest.json.rows` 全80复合身份；`{A,C}/{phase}` 留 trace/原标签 sidecar/客户端全部输出；`{arm}/requests/<全局序号>` 留 request/SSE/observer，已获客户端资格但被 proxy 拒绝的请求另入 `rejected-requests.jsonl`。`terminal-ledger.json.items` 始终全80，明确 client grant/终态、未开始阶段及 proxy 上游尝试，不能把已 grant 未 forward 改成未派发。`source-ledger.json` 对完整 point 版本去重；每次原生读另记 HTTP status/collection/limit/offset（包括 null）/count/hash/起止。异常 snapshot 留完整失败内容。

首个错误、未解决计量缺测或中止永久封住后续转发并复用 stdin stop/ack/drain/FINALIZED；一旦保守的首业务转发标记存在，禁止新组、补请求或接着另一臂。全部原进程实例退出后，先独立落盘并读回来源与全80账，再做清理前全树扫描、停采/join，才可清理自有 runtime；失败保留数据。最终扫描、各账本、summary 和最终事件独立判错，未知/写关闭失败/强制退出不可准入。原客户端退出仍无法确认时发 `NEEDS_MAIN_COORDINATION` 并保留监测，等待主核原实例；不得先停采遗留服务。

预算为整棵新根：hard1GiB/提前768MiB/收尾64MiB，逻辑量与 Win32 AllocationSize 分开，缺测为 null；沿用原非原子扫描及严格归属/有限重扫，不改变条件。所有 TEMP/TMP/TMPDIR 在新根，单测保留实际 gettempdir、mkdtemp 与清理证据。隔离本机后端控制测试单独登记真实 POST 数，不计 Gateway 业务或原生 fixture；必须覆盖当前接线的停止、排空、关闭与错误拒绝。最终比较只属该固定 Mock 的正确性、交付和资源观察，N32 nearest-rank P99 即最大值，不授予正式性能资格或解码加速结论。

## 禁止事项

1. **不得把压测资产放进默认回归路径。** 它们有副作用，混进来会让「跑一遍确认没坏」变慢且不可预期。
2. **不得让功能验证脚依赖真实密钥或不可公开数据。** 用 Mock 与绝对路径环境变量实现可重复运行。
3. **不得在脚本里硬编码盘符或用户目录。** CI 会拦，本地换机器会挂。
4. **不得改 `run-all.ps1` 的退出码语义。** 0 / 1 是唯一的成功/失败信号，被外部自动化依赖。
5. **不得在同一个实验里混用不同的后端容量参数。** 当前代码默认值、README、Compose、本地启动器和 `tests/preliminary-benchmark.ps1` 已统一为 `queue-threshold=16` / `max-inflight=200`；每次实验仍须将实际参数写入配置快照。
6. **不得用「单前缀负载」验证前缀亲和。** 单前缀下 `-prefix-pool` 为 1，所有请求共享同一前缀，测不出亲和带来的差异。
7. **不得在未重启后端、未清缓存的情况下做 A/B 对照。** 前一面会留下预热状态（前缀缓存、饱和计数），使两面不再是独立样本。用 `/admin/reset` 或重启节点。
8. **不得向原 `repository-hygiene.yml` 治理 CI 加入网关与 Mock 服务启动步骤。** 该工作流只做静态治理和已登记的离线检查，结构校验工具 `tools/structurecheck` 不 import 任何 `internal/*`、不触网。桌面、本地模型及 L3 的独立候选工作流按各自明确契约在一次性 hosted runner 使用自有服务，不接入正式压测主机或共享资源；不能将其运行权限扩展到原治理工作流。
9. **不得删除 `tests/README.md`。** 它声明了测试分类策略（`unit` / `integration` / `e2e` / `fault-injection` / `performance`）。
10. **不得为了让门禁变绿而削弱门禁。** 结构校验报错时的正确做法是补齐缺失的章节、声明头或链接；只有当规则本身确实需要演进时，才改 `tools/structurecheck/main.go`，并同步总纲、本文档与 `main_test.go`（测试守着工具的宽松边界：章节序号、围栏代码块）。删掉 `requiredOutline` / `requiredDocSections` 里的条目让检查通过是不允许的。

越界时应怎么办：需要新增一个功能验证套件 → 在 `tests/` 加脚本**并**把它登记进 `run-all.ps1`（如果它无副作用、分钟级以内）或在本文档的「手工调用」表里登记（如果有副作用或耗时长）。需要给某模块补单元测试 → 那属于那个模块，读它的接口文档即可，不需要动本模块。

## 变更记录

2026-11-02（0.2.0）：登记原生桌面验收候选的首功能分支 push/PR 构建入口、只读 hosted runner 边界、完整源码包 v2 谱系与无 `.git` 重建校验、针对性测试源码及大包/小回执分离。实际候选 `5c07abf` 已取得三条隔离 CI 回执；本次 main 集成另记验证，不改正式压测协议，不把 Mock 功能或 UI 场景通过写成正式性能验收。

2026-11-01：新增显式 guarded_idle 原生观察器连接池候选；默认 legacy 不变，闲连接检查不重试业务 RPC，原 10 秒及来源失败门保持。

2026-11-01：新增默认关闭的原生上游 connect/send 阶段观测、严格类型与独立补充绑定；失败分母和原传输超时/零重试保持，旧失败不可追认。

2026-10-31：按用户明确“保持全部门槛，继续到三轮完成（可跨天）”增加默认沿用旧截止的纯日历校验模块和反例测试；只有计划/master同一不可变授权记录通过时移除当天日历截止。逐窗授权、普通入口关闭、全部性能/资源/来源/失败门及旧证据不变。

2026-10-31：新增受控 Gateway 原生八索引传输观察/零业务 bootstrap、v2 完整来源、逐档组合过滤与恢复核验；可重建新清单差分和退出资源压缩；显式自有 Go build/temp 观察窗口复用原计量与有界缺测。普通性能门禁与历史证据不变。

2026-10-31：登记 Go 临时目录重采按八次扫描与 1.75 秒等待分离 I/O 时间，保留首次 null 与原失败；原 handle 身份核验及 handle 终止取代 PID 兜底，未知后代/身份缺测永久阻止 runtime 清理。

2026-10-31：不完整扫描的已观测文件和达到预算观察阈值时保守永久停止，保留 null 与原始部分清单，不将非原子观察误称瞬时越硬证明。

2026-10-31：原生索引观察器支持实际 gzip 响应的有界 JSON 解码，区分原编码 body 与 decoded 哈希；解析失败仍关闭并保存失败 manifest，旧 0 业务失败组不改写。

2026-10-31：按匹配源码与真实启动缺测加入实例绑定的 startup/load 观察窗，只对注册 shard0 的 temp_segments 父目录 directory_walk WinError3 有限重采；unknown/type/null/链接与失败身份不放宽，旧失败不改判。

2026-10-31 / 0.1.2：runner 增加完整身份、HTTP 200 输出有效性、诊断关闭和性能标记的独立复核，最后 journal 写入失败也拒绝通过；保留进程/端口/哈希与负例证据。补真实断管有限兜底及不增加请求的物证篡改负例。存储预检按完整独占输出根计数，未确证自有进程退出时拒绝清理；普通性能入口保持存储门禁。

2026-10-31 / 0.1.1：增加父子管道控制 runner、预算事件交接、有限兜底、文件数量复核与客户端退出后停服；六类小型同步集成测试及失败路径测试。性能入口继续因独立存储预算条件未决而拒绝；不启动真实 L3/Qdrant。

2026-10-30 存储审计：`semantic_perf.py` 增加旧证据只读复核与 Qdrant-only 预检模式；暂时阻断不具备可验证中止/排空控制的性能入口。预算事件分别记录扫描起止，实际未执行的停止派发与进程退出不填造时间。增加不启动真实服务的审计、分配量、路径范围与拒绝回放测试。没有改 Go、Mock、L3 阈值、隔离或默认开关。

2026-10-30：增加真实 L3 50/50 性能入口与合成数据/日志证据/直连响应 ID 边界回归；历史全 MISS 报告追加归因纠偏。默认评审 L3 关闭，性能入口不改生产 Go、阈值默认值或 Mock 参数。

2026-10-30 新增 `tests/l3-acceptance/`：把「真实 Embedding / 真实向量检索 / 真实 Reranker ＋ Mock 推理后端」的 L3 功能验收固化成仓库内最小可复现入口（`run_functional.py` 小型功能回归、`run_eval_matrix.py` 两档配置对照、`cases/` 冻结用例、`l3harness.py` 公共辅助、`test_l3harness.py` 判定口径单元测试）。外部依赖由环境变量注入绝对路径，缺项明确报缺项并以退出码 2 结束，不静默切换假向量或 Mock Embedding；派生配置写在产物目录，不修改 `config/` 下既有配置，不改生产阈值默认值、隔离规则、路由或 Mock 参数；默认评审入口 L3 保持关闭；不需要 Docker 与 Redis。L3 命中判定固化为五项证据（改写不同于种子、命中层为 L3、来源对应预期种子、语义链路三段轨迹齐备、无新增 Mock 回源）；两档对照固化公平性条件（同种子同顺序、隔离命名空间、逐探针固定候选集合并记录指纹），并明确两档**同时**改 threshold 与 margin，只能称为「两档配置对照」。结论边界：真实语义组件 ＋ Mock 推理后端不等于真实生成答案的安全性验收，不是性能验收，不构成 50/30 达标。

2026-10-30 新增评审演示冒烟检查 `tests/review-smoke.ps1`（20 条断言）：覆盖网关存活、鉴权失败、模型列表、管理/业务密钥分离、非流式 chat、流式 chat（SSE 正文 + `[DONE]` 结束）与缓存命中证据（L1/L2 精确命中）。**无副作用**：不重启服务、不改后端参数、不清缓存、不跑负载，故**不登记进 `run-all.ps1`**（`run-all.ps1` 的既定约定是「需要先启动服务的功能验证脚本」；评审入口的启动与停止由 M15 的编排承担，见 `deploy/README.md`）。只发 HTTP 请求，不读仓库内文件，不依赖当前工作目录。按实际行为断言 `/debug/cache`（只读视图）使用业务密钥，并同时登记 D13 偏差。

2026-10-30旧A1归因v2：登记同一旧输入的**方法修正版**分析（v1 结果保留不改，v2 另存新文件）。撤回 v1 把「该秒发起请求的最终结果」与「该秒实际发生的事件」混在一张逐秒表的读法，改为两条独立时间轴并各自做守恒核验；完整成功收紧为 `status_code=200` 且 `response_complete=true`（HTTP 错误与 200 但流不完整分列）；缺失/零/非零分离，不再有 `or 0` 补零；Accept 观测的覆盖范围限定为「可配对的连接首请求 Accept 返回记录」，零计数不再被读成监听器停止；两个 Accept 代理量分别命名（更宽窗口 vs 连接级跨进程墙钟代理），残差改称「按当前端点定义计算的同请求分解残差」；机制判断收敛为四档措辞；`ingress_ms` 与 CPU/`/metrics` 的独立性按接口契约标为未确认，`stage_queue_wait_ms` 归为后端排队。新增 `--previous-result` 只读登记上一版哈希。

2026-10-30旧A1只读归因：登记对既有旧证据的只读时间线归因复核方法——冻结主窗口20–35秒/上下文15–45秒后再计算、逐字段时间契约与时钟语义、连接级Dial→Accept配对与负差不截断、「终态事件点」与「持续等待区间」必须区分、整轮分位数不得代替窗口内观测、不得由连接拒绝直接推出backlog溢出。新增 `analyze_a1_timeline_attribution.py` 与配套测试；只读旧证据，输出写在新目录，不启动服务、不跑负载。

2026-10-30异常同期取证：登记固定A工况下的短时网关runtime trace取证方法——管理密钥鉴权不放开、客户端诊断事件通道驱动实时触发、每轮一次trace、覆盖判定必须基于trace自身记录区间与异常区间重叠；长等待候选不等于异常，缓存产出的响应缺口须解释而非默认放行。新增工具链自检与准备阶段冒烟，均排除在正式结果之外。

2026-10-30身份审计v2：本地派发身份与响应request ID分离，分别审核A本地/B响应/C日志/D性能；传输失败按错误文本入账，无响应ID不再冒充本地漏派发。历史结果仅新目录补充，保留旧门禁。新输出对照每臂前后检查版本并按整对预留空间，冻结后遇外部修改停止，不改生产Go或性能阈值。

2026-10-30输出对照：增加网关独立输出模式及停服后排空/精简路径，Mock/loadgen 输出保持一致；新增同期配对入口 `run_gateway_output_control.py` 和针对性测试。协议在首臂前冻结，按A1/B1结果决定停止或预注册反序重复；严格区分设施无效、预算中止、未复现和性能修复，禁止复用历史A充当同期臂。

2026-10-30续：修正 `run_gateway_diagnosis.py --count` 为完整轨迹数量断言并增加请求账硬审计；新增 `runtime_evidence.py` 与相关测试。有限复现前冻结命令/配置/版本及只读宿主环境，可显式启用管道精简接收、CPU/TCP 采样和异常信号触发短 trace；管道 I/O 条件变化、墙钟代理量及诊断采样均单独标注，不代表性能修复或 50/30 验收。

2026-10-30：新增网关运行时诊断三件套（`diagnose_gateway_runtime.py` 只读重算入口窗口分解与失败分类、`run_gateway_diagnosis.py` 复现/诊断运行器、`compact_for_report.py` 日志就地精简并保留每请求原始日志字节数）与统计回归 `test_gateway_runtime_diagnosis.py`。用途：把"客户端 ready → 网关 handler 开始"这段跨进程墙钟差拆成客户端单调时钟窗口（连接获取/拨号、写请求、写完→首字节）与网关侧窗口（`Accept`→解析、解析→handler），并按错误文本而非猜测给 `status=0` 分类。诊断运行器与矩阵同协议，差异显式：原地复用冻结轨迹、可注入管理密钥以启用既有 `/debug/pprof/*`、CPU profile 与 runtime trace 不同时开启。本组工具只做诊断，不进入默认回归。

2026-10-29续二：新增固定开环稳定区间矩阵（`run_stability_matrix.py`）、逐轮审计与 TPOT 敏感性反推（`analyze_stability.py`）和每轮就地证据折叠（`compact_evidence.py`）。矩阵在第一组启动前冻结二进制/脚本/轨迹/配置/组序哈希与预定判据，档位顺序按轮轮换；尾部排队比例只在请求内计算后取尾部均值；Mock 曲线敏感性由其自身 decode 睡眠反推生效在途，持平段与封顶段只给上下界。

2026-10-29续：新增队列默认值进程级验证与客户端/入口计时诊断；原冻结基线不覆盖。

2026-10-29：新增固定全冷归因纠偏与固定开环三组对照入口；撤回分位数差值因果归因，补充正文窗口配对、每节点槽占比、失败/身份审计与手工专项边界。

| 日期 | 变更 |
| --- | --- |
| 2026-10-31 | 完整原生 payload 的确定性复制、逐批/全量流式核对、1301 条分页负例、固定向量容差与资源缺测口径；通用重排自检字段兼容由对应负责人修复，生产 M8 行为不变。 |
| 2026-10-31 | 新增独立授权的 1 GiB 分阶段存储诊断模式，复用既有计量/生命周期；补全树预算、reparse/硬链接归属、退出确认和最终失败保护。原 512 MiB 预检及普通性能入口继续关闭的规则不变。 |
| 2026-09-30 | 新增手工进程级 `tests/live-fanout-http.ps1`；支持传入最小 L3-disabled config 或 prediction-guard shadow 候选 config。检查 late join/prefix SSE、stored hit、leader disconnect、subscriber/flight cap bypass 及回退完成耗时；shadow config 还要求真实决策证据中的完成请求残差窗口样本增长，并记录决策日志行大小、总输出字节数及合成提示词/测试密钥缺席断言。该脚本自建服务并占用端口，故不加入 `run-all.ps1`。 |
| 2026-09-28 | `tests/gateway-visual-test.ps1` 的直连基线对照**从串行请求序列换成 `bin/loadgen.exe` 真实并发压测**，并修掉两处会静默测错对象的问题。**为什么换**：串行发请求时在途数恒为 1，越不过 mock 后端的拐点（`-queue-threshold 16`），网关的调度能力没有发挥余地——实测串行口径下 TPOT 提升在 4.9% ~ 22.8% 之间乱跳，每轮幅度完全由「较慢的 mock-b 恰好占了几条」决定，量的不是网关而是抽样运气；换成并发 24 后逐轮收敛到 TTFT 38.0/37.3/36.8%、TPOT 46.0/45.3/47.0%，其 46% 与正式 F5 的 43% 吻合。**口径**：用 `-trace-out` 只生成一份轨迹、两面用 `-trace` 回放同一份；直连面是 `bin/baseline.exe`（轮询转发，对应赛题「不经过智能网关」的基线定义）；3 轮逐轮交换两面顺序；每轮进网关面前 reset 缓存；TTFT 取 loadgen 的 `ttft_ms` **P99**、TPOT 取 `tpot_ms` **均值**（与赛题计分口径一致）。**必须排除 `warmup=true` 的行**——1200 条的跑测会写出 1600 行，不排除的话 P99 算成 456.8 而 loadgen 自报 294.5。提升幅度本身依赖并发度（同一配置实测 12/24/48 → TPOT 23%/45%/69%），报告因此把并发度、样本数、实际 QPS、派发迟到一并列出，让「负载超出后端承载能力」这个前提可复核。新增参数 `-BaselinePort`（8090）、`-CompareConcurrency`（24）、`-CompareRequests`（1200）、`-CompareRate`（40）、`-CompareRounds`（3）；`-SkipCompare` 的代价从约 70 秒变为约 5 分钟；产物新增 `compare/`。**修掉的两处**：① 直连面经 `baseline.exe` 时 `X-Backend-Id` 是上游 URL（`127.0.0.1:9001`）、经网关时是节点名（`mock-a`），落点表现在归一成节点名，否则看起来像打到了四台不同的机器；② 新增启动前**端口占用检查**——`Wait-Port` 只能回答「端口有没有人在听」，回答不了「听的是不是我刚起的那个」，端口上已有别的服务时 `Start-Svc` 绑定失败而 `Wait-Port` 仍立即成功，整轮会静默地测到别人用另一份配置起的服务（实测那一轮 50 条里挂了 17 条，全部报 `X-Cache-Status: DISABLED`，因为占着 8080 的进程用的是 `cache.enabled: false` 的配置，而报告本身看不出任何异常）。现在会列出占用端口的 pid 与完整命令行并直接中止；`-Attach` 模式不查网关端口。用例数仍为 50，退出码语义不变。 |
| 2026-09-28 | 修复 `tests/gateway-visual-test.ps1` 的**编译步骤**：它在没有 Go 的机器上会以红色报错整轮退出（实测双击启动器时报 `术语 'go' 不会被识别为 cmdlet、函数、脚本文件或可执行程序的名称`）。**两个缺陷叠加**：① 查的环境变量名写成 `$env:GO_BIN`，而项目约定是 `MAAS_GATEWAY_GO_BIN`（`structure-gate.ps1`、CI 与跨设备路径校验都用后者）；② 回退分支里直接调用裸 `go`，在 `$ErrorActionPreference = 'Stop'` 下命令找不到会升级成**终止错误**，后面的「编译失败就用既有二进制」根本走不到。现在先按 `MAAS_GATEWAY_GO_BIN` → `PATH` 的顺序**解析出可执行文件再调用**，解析不到就跳过 `go build`、改用随包提供的 `bin/` 二进制并在报告里记一条说明——交付包本就带预编译二进制，接收方不装 Go 是预期情形，不该因此判失败。另加一道陈旧检查：回退时若 `bin/gateway.exe` 早于 `cmd/` `internal/` `services/` 下的最新 `.go` 超过 60 秒，告警并写入报告，避免报告看起来正常、实际量的是旧二进制。**为什么此前没暴露**：交付前的所有验证运行都带了 `-SkipBuild`，恰好绕开了这条分支。 |
| 2026-09-28 | `tests/gateway-visual-test.ps1` 新增**直连基线对照**：`report.html` 在结论横幅之下多一张「TTFT / TPOT 提升（相对直连基线）」图，带赛事评分档位刻度线（TTFT 进阶 15% / 优秀 30%，TPOT 进阶 10% / 优秀 20%），并附轮次明细表与**请求落点表**；新增参数 `-SkipCompare`。用例数 49 → **50**（I 组重划：I1 改为「落点合法」、新增 I2「16 路并发分散到 2 个实例」、原 route_explain 断言顺延为 I3）。**为什么要新增直连面**：报告此前只测网关自己，没有对照就算不出「提升」。**为什么 I1 不再断言分散**：串行 12 条请求全落较快的 mock-a 是代价函数的正确行为，原断言实测约三成概率误判为失败；分散只在实例变忙时才该发生，故改用 16 路并发验（实测三轮均为 `mock-a=9, mock-b=7`，确定性）。**为什么只画 TTFT P50 与 TPOT 均值**：网关面 TTFT 是双峰分布（一半命中缓存约 2 ms、一半走后端），该样本量下 P90 实测出现过 `0.03%` 与 `67%` 两种结果，是噪声不是信号。**为什么必须附落点表**：TTFT 提升跨运行稳定（203.x → 65.x ms），TPOT 提升幅度完全由「较慢副本占了几条」决定，逐轮值列在页脚供读者自行判断。对照小节为信息性面板，不参与退出码判定，且报告内已声明它不是决赛计分结果。 |
| 2026-09-28 | 新增 `tests/gateway-visual-test.ps1`（自包含可视化验收，用例覆盖就绪、鉴权、参数校验、上游可用性、非流式、流式、精确缓存、并发合并、路由分布、可观测性、管理面），并配套仓库根的双击启动器 `run-gateway-test.cmd`。**为什么单独写一份而不是扩 `run-all.ps1`**：需求是「跑完能给人看」，而既有套件把结论留在终端且要求服务预先起好；本脚本自己拉起服务、把结果渲染成单页 HTML，定位互补。**为什么不进默认回归**：它占端口、清缓存、启停进程，按禁止事项 1 归入手工专项。**启动器为什么只用 ASCII**：`cmd.exe` 逐行按控制台代码页重读批处理文件，中文会破坏解析且 `chcp 65001` 无效，故中文输出全部留在 `.ps1` 侧。**顺带修正**：本节「需要手工调用的专项脚本」的计数原写 **13 个**，但表内实列 15 行、目录下实有 15 个未被引用的 `.ps1`（`run-all.ps1` 自身与 9 个 `.ps1` + 2 个 `.py` 被引用）；补上本脚本后为 **16 个**，计数与表目已对齐。该计数此前无人校验，属文档漂移而非本次引入。 |
| 2026-09-24 | **需求登记（由 M14 提出，按铁律 4，M14 未改动本工作流）**：`repository-hygiene.yml` 第 2 步的 Python 语法检查清单（`$documentToolPaths`）目前只含 `build_project_plan.py` / `make_contact_sheets.py` / `verify_project_plan_sync.py`，需要补上 M14 新增的 `tools/documents/make_report_figures.py` 与 `tools/documents/make_result_figures.py`。**为什么**：两者是新增的可执行出图工具，语法错误会让整个出图步骤失败；当前它们只被第 3 步的机器特有路径扫描覆盖（`tools` 在 `scannedRoots` 内、`.py` 在 `includeExtensions` 内，已确认无盘符命中），语法本身无人校验。**期望语义**：把这两个路径加入 `$documentToolPaths` 数组即可，不新增步骤；两个脚本不 import `internal/*`、不触网、不依赖服务，符合 CI 的静态校验约束（禁止事项 8）。在补上之前，`python -m py_compile` 需由提交者手工执行。 |
| 2026-09-23 | 新增决赛现场预检与 A/C 对照脚本：计分 Baseline 直接指向 OpenAI 兼容后端，不使用仓库的轮询转发器；默认每面 10 分钟、50/50 固定轨迹、交替顺序，并保存配置、后端参数和轨迹 hash。没有外部后端冷态重置证据时结果明确标记为不可计分。 |
| 2026-09-23 | 决赛证据链收口：`ablation-attribution.ps1` 默认使用 4 个前缀且拒绝单前缀，逐轮和汇总同时记录 TTFT/TPOT 的 P50、P99、均值；缓存口径改为精确响应 `HIT`、SingleFlight `MERGED`、免后端推理三项，禁止把前两者混称为命中。该脚本仍属有副作用的手工专项，不加入默认回归。 |
| 2026-09-23 | CI 的第 3 步新增 `verify_project_plan_sync.py`：校验 L1/L2 缓存策略的契约文档、方案生成源、同步清单与正式 DOCX 属于同一次生成，阻止材料口径漂移。 |
| 2026-09-22 | 修复 D11：`preliminary-benchmark.ps1` 的 Mock 容量参数与代码、README、Compose 和本地启动器统一为 16 / 200。 |
| 2026-09-22 | 修正跨设备路径校验：`MAAS_GATEWAY_PROJECT_ROOT`、`MAAS_GATEWAY_ARTIFACTS_ROOT` 与 `MAAS_GATEWAY_GO_BIN` 的原始值必须为绝对路径，不再接受经 `GetFullPath` 暗中展开的相对值；修正子进程参数在含空格路径下的传递；同步 kebab-case 脚本引用与二进制名称。 |
| 2026-09-20 | 首次编写。冻结契约：`run-all.ps1` 的两个参数与退出码语义；8 个功能回归套件与 3 个 `-IncludeBenchmark` 资产的划分理由；14 个需手工调用的专项脚本清单；CI 的 4 个步骤（必需文件 18 项、Python 语法、机器特有路径扫描、结构校验）及其扫描范围与 `*.example.*` 跳过规则；`tests/` 只放跨模块端到端脚本、单测归属各模块；跨设备路径的来源与校验方式。 |
| 2026-09-20 | 结构门禁落地。新增 `tests/structure-gate.ps1`（编译 `tools/structurecheck` 后以绝对 `-root` 执行；Go 位置优先 `MAAS_GATEWAY_GO_BIN`），并挂进 `run-all.ps1` 的第 1 项——它是纯静态检查，因此排在所有需要服务的套件之前。`tools/structurecheck` 补了自身单元测试 `main_test.go`（7 个测试，守着章节序号归一化与围栏代码块剔除两条宽松边界）。CI 从 4 步变 5 步（新增 `Set up Go`，按 `go.mod` 装版本），必需文件从 18 项增至 21 项（加 `docs/INTERFACES.md`、`tests/structure-gate.ps1`、`tools/structurecheck/main.go`），并新增禁止事项 10：不得为了变绿而削弱门禁。 |


### bm80 实际执行收口（2026-10-31）

唯一授权窗口在首条业务前因 `start_gateway_A` 宿主可用内存 `6200688640 < 6442450944` 字节而失败。实际 Gateway chat 为 **0/80**、native fixture 为0；全80身份均未开始，五阶段客户端、四流式源、八原生索引维护与 A/C 延迟比较均未执行，指标为缺测，不继承旧轮结果。Qdrant、Embedding、Reranker、Mock A 四个原实例已确认退出，无强杀；CTRL_BREAK 返回非0不等于优雅退出。来源/全80账与失败 runtime 完整保留。原始证据为新根 `b/probe/summary.json`、`terminal-ledger.json`、`source-ledger.json` 及 `b/execution-command.json`、`execution-close.json`；禁止重跑或替代该 bm80，普通性能入口继续关闭。

### Extreme-load controlled experiment (2026-11-01)

M16 owns `tests/l3-acceptance/extreme_load.py`, `extreme_load_workload.py`, `extreme_load_stack.py` and `extreme_load_audit.py`. These are a separate opt-in protocol; ordinary performance admission and all pd31 protocols/judges/results stay unchanged. The controller freezes source/assets, workload construction, all D/G/O differences, capacity criteria, finite search, formal ordering, failure denominators and resource budgets before any business request. An independent protocol receipt is required for qualification; a closed qualification receipt is required before probing. The root controller alone builds, starts, loads, stops and drains owned processes.

`extreme_load.py --root <absolute-new-experiment-root> --v9-root <absolute-frozen-evidence-root> freeze` writes immutable manifests. `cell --name <unique-cell> --arm D|G|O --rps <integer> --seconds <integer> --stage qualification|probe|formal|boundary|supplemental|overload` activates an owned cell. All paths supplied from outside the repository are absolute; no checkout copies or historical writes are permitted. Runtime/inputs/raw are outside Git. Cell plans are written before activation, including source4, fixed12RPS warm64 and open-loop formal trace. NEW inputs use the original unused paraphrase grammar and answer-changing arithmetic slots; finite grammar exhaustion fails closed. Hot-cache inputs are explicitly separate and never used as NEW evidence.

D targets the unchanged seeded Mock directly. G uses the same Gateway binary, normal backend transport, errors and deadlines, with cache/L3 disabled, routing concurrency32 and queue disabled. O uses v9 cache/L3 settings, concurrency16 and queue enabled. Output remains20–80 Mock work units, max_tokens512, stream/temperature unchanged; equal per-request output lengths across arms are not guaranteed. All arms retain full raw/CSV/index/control evidence; NEW windows never include HIT/MERGED as zero generation.

`FailureAwareGuard` preserves complete-success correctness and known forbidden NEW-reuse checks while retaining actual non200 responses as failed requests. Controlled stop uses the original stdin eligibility gate and finite drain; no grants after acknowledged stop are allowed. Recorded503/429 remain failures, not stable-capacity passes. Original `audit_face` results remain unchanged; a separately registered failure-aware gate requires every complete success to retain its source decision and permits failures only where the original CSV proves a non-success. Independent `audit_batch(out, judge_root=...)` additionally recomputes raw bodies, identities, complete planned denominators, source evidence, quantiles, actual arrival/inflight, backlog and capacity gates. Valid experiment, stable capacity, paired performance and overload recovery are distinct verdicts.

`RuntimeSampler` is default-off; when explicitly frozen on, it samples Mock metrics and G/O admin queue/instances at1s with a16MiB evidence cap. Admin credentials come from the already rendered configuration and are never logged. CPU/memory/disk and native observer costs remain in the measured experiment. Runtime lifecycle, whole-root scans, immutable original process handles, original shutdown acknowledgements and closed-log lossless gzip reuse the existing M16 implementation; no deletion path or historical resource-limit change is introduced. The new controller initially retains each cell's1GiB hard/768MiB early/112MiB audit/64MiB finish protections plus a separate aggregate budget. Actual compressed size, decoded audit bytes, logical size, AllocationSize and memory are reported separately.

Change record: added a separately gated extreme-load experiment and failure-aware read-only audit; production defaults and prior experimental contracts are unchanged.

Extreme-load observer supplement: the first real G startup returned404 for `/debug/queue` and401 for the configured admin credential at `/debug/instances`; its original failed batch is retained, with no business requests. The next separately frozen observer samples only the contract's unauthenticated Mock/Gateway `/metrics` endpoints. Queue conclusions use actual exported queue gauges/counters and original request queue stages; absent quantities remain unavailable. No production routing, authentication or default changes are inferred. A separately registered one-second process check stops this experiment's dispatch if an unowned Go build/test is observed; shared processes are never stopped. CLI cell exits nonzero when the independent experiment-valid gate fails. G/O paired performance is adjudicated independently of D/O validity.

Extreme-load memory supplement: the separately recorded O qualification stopped before business when available physical memory was8,549,482,496B, below this experiment's additional8GiB floor while still above the original6GiB protection. Independent observed simultaneous RSS and action growth support a new, separately frozen D/G/O qualification at7GiB, with512MiB additional headroom required before each allocation action. This leaves the original6GiB floor,1GiB/768MiB/112MiB/64MiB evidence protections and every capacity/performance criterion unchanged. A one-second available-memory observation stops own dispatch below the new floor; unreadable process names remain an explicit host-observation limitation. The original8GiB failure remains failed. Full600s memory admission requires new short-probe/audit growth evidence. The cell forecast also includes the entire selected new runtime-observation evidence cap.

Full-range user amendment: the separately hashed user requirement and complete matrix override the original single common-point target and supplemental-only status. The original protocol/results remain archived. New non-low required cells need three independent formal rounds and every registered segment must meet50%/30% with the same production strategy. Missing, invalid, insufficient and NEW-not-applicable cells block the global claim; strict `<0.1*G_ref` is the only extreme-low exclusion. Before any new O observation, the controller admits only individually registered G mixed probe/boundary windows whose name, arm, rate, duration, seed and stage match a separately frozen reference protocol and independent approval. It never globally reopens the old qualification receipt. After G reference confirmation, the absolute boundary and complete matrix require another frozen admission; unsupported cold/dynamic/length/hit conditions stay unverified. No gateway, backend, timing, output distribution, deadline or prior result is changed by this admission layer.

Time-limited user revision supersedes the Cartesian and universal three-round requirements above. `finite_campaign.py --root <absolute-owned-root> --v9-root <absolute-v9-root> prepare|freeze` compiles the existing finite matrix into one immutable execution list and archives the old root inputs. A scenario excludes arm, round and seed; every single-arm slot binds case_id, stage, arm, round, seed, seconds and paired order. The selected48/12/4 design costs24480 formal offered seconds per complete candidate (user64/12/4 maximum26400), with source/warmup, startup, drain and audits budgeted separately. Main comparison is D direct Mock/O unchanged v9 optimized Gateway; G remains necessary diagnostics only. `materialize --case-id <id>` freezes shared inputs and single-arm windows; `run-pair --case-id <id>` starts exactly one approved L1 pair without retries or escalation. Current protocol, actual runner/dependencies, execution list, inputs, effective configuration, per-cell resource/observer budgets, exact C-approved window SHA and pre/post identity checks are mandatory. There is no self-hash cycle requirement. New observer caps18/34/92MiB for60/180/600s require fresh D/O approval; historical G92MiB approval grants no O permission. The prior6GiB floor and failed8GiB qualification remain historical; current7GiB live/7GiB+512MiB action guards remain distinct. Per-cell disk forecast35000B/request and decoded audit forecast50000B/request use different byte measures; aggregate32GiB hard budget and volume32GiB free floor are independent limits. The absolute ten-day clock never resets. Short screening,180s retest, three600s formal rounds, failures, insufficient/N/A and unexecuted states remain separate; a first valid formal performance failure cancels remaining rounds. Dynamic segments require separate audit and unsupported source/length/state conditions remain unverified. Production strategy, Mock curve, output/deadline requirements and prior evidence are unchanged.

Change record2026-11-01: added bounded D/O campaign compilation, explicit single-arm identities and independent finite-tier verdicts; retained prior protocols and failed observations.

2026-11-01 controlled-entry identity supplement: historical source-manifest and approvals remain immutable. The finite `run_cell` requires a separately versioned controller identity binding the historical manifest and exact old/new hashes of the M16 controller and interface documentation, plus the added admission test hash. A distinct per-window C Ed25519 signature binds this identity, historical manifest, original finite admission, exact window and validity interval using canonical UTF-8 JSON with sorted keys, compact separators, no floats, and domain prefix `routecache-finite-controller-approval-v1` followed by a NUL byte. The public key is fixed in the controller; unavailable verifier, absent or invalid signatures, unbound inputs, drift, expired approvals and legacy non-finite invocation fail closed before lock, ledger, directory, services or HTTP. Signature approval is not itself resource or performance admission; current input hashes and all existing resource gates remain mandatory.

After successful read-only checks, a process-wide exclusive-create lock serializes revalidation, permanent per-window reservation and the complete run; a pre-existing lock or reservation fails closed. An interrupted process can leave a lock or reservation requiring independent review; no automatic retry or refund is implied. The preflight and use remain separate reads: same-account malicious writers, replacement between checks, independently executing historical scripts, and lack of OS-level isolation are outside the guarantee. The experiment C private key is held in a C-specific ACL-restricted directory under the experiment root, outside the repository; same-user access is not a security boundary. Test-generated keys do not grant real approval. Source and interface changes create a new controller identity and require new C signature; no historical run is reclassified.

2026-11-01 per-window growth admission: no finite window may fall back to the historical fixed/per-request prior. `main/growth-budget-v2-<window>.json` must contain schema `finite_window_growth_v2`, model kind `observed_growth_v2`, protocol SHA, a scope exactly matching window name/SHA, arm, seconds, profile, cache state, input length and hit condition, a nonempty evidence basis, positive fixed/per-request/decoded-per-request bytes, and nonnegative integer component estimates for fixed_native, qdrant_storage, native_capture, gateway_logs, runtime_observer, source_ledger, decoded_audit and finish_reserve. `c/growth-budget-review-v2-<window>.json` must independently approve the exact model SHA, protocol SHA and same scope. Both file hashes are included in the C-signed per-window payload; missing, old, replaced, incomplete or cross-window models/reviews are rejected before side effects. The allocated-disk forecast takes the larger of the fixed/per-request formula plus observer cap and the sum of the six allocated components, then adds a separate 112 MiB audit reserve and at least 64 MiB finish reserve. The observer component must be at least the independently frozen cap and the finish component at least 64 MiB. The decoded_audit component is a separate decoded source-consumption estimate, not allocated disk; its admission uses the larger of its formula and that component. The resource receipt binds the actual model and review paths and hashes. These are reviewed estimates, not proved upper bounds; existing hard limits and gates remain unchanged.

2026-11-01 controlled-entry follow-up: only the explicitly planned pending slot status is executable; any prior ledger record for the same window, including planned, activated, closed or cancelled, prevents redispatch. Under the exclusive lock the signed controller, approval, window, model, review, workload manifest and workload files are rechecked immediately before plan construction, and the plan must revalidate signed model/review hashes before using growth values. Drift stops the run and preserves any already-created reservation or conservative load ledger entry. The checks do not provide an operating-system snapshot and do not claim resistance to malicious same-account replacement between a check and a subsequent read. Offline tests intercept the actual run_cell at the plan boundary, without launching services; competing processes exercise the real exclusive lock.

### 2026-11-01 发布卫生与离线依赖补充

L3 离线回归与 Ed25519 准入测试统一使用 `tests/l3-acceptance/requirements.txt` 固定版本安装 requests、PyYAML、cryptography；此文件不安装模型或原生服务。CI 的离线测试作业消费同一依赖清单。

`run_offline_tests.py --output-root <absolute-new-directory> [--pattern test_*.py]` 从自身路径发现离线测试，拒绝相对或已存在的输出根。每项测试单独创建日志、WAL、临时根，设置五项PERF_DAY路径变量及TEMP/TMP/TMPDIR，capture目录由HTTP夹具自行新建；测试后恢复原环境及tempfile缓存，保留结果与收据。汇总 `result.json` 明列失败、错误和跳过原因，失败非零退出。CI按运行ID与attempt选择新根；不复用业务实验目录，不以缺少目录跳过测试，不自动补装原生资产。

路径门禁对 ISO-8601 时区解析正则的误报采用精确文件、原始行及完整六行函数 SHA-256 绑定；其他行、函数漂移及真实绝对路径仍拒绝，不忽略整个文件或目录。

2026-11-02 desktop 集成补充：同一门禁仅对 `deploy/acceptance/release_manifest.py` 中用于拒绝机器路径的正则原始行增加精确例外，并绑定完整 40 行 payload 验证函数的 SHA-256。检测表达式并非实际路径；新增路径、其他行或函数漂移仍拒绝，打包器原有拒绝规则保持不变。

完整 L3 离线回归在 Windows 托管 runner 执行，覆盖 Windows 文件共享句柄证明与 Win32 存储错误分类；不通过跳过这些检查模拟跨平台通过。Linux 服务端安装、真实 CPU 模型与 L3 资源运行仍由各自隔离验收工作流验证，离线回归不替代这些运行证据。

`EXTREME_AUDIT_MODULE` 仅为显式受控运行选择冻结审计模块；缺省仍使用仓库历史审计器。candidate-2 的批准与独立模块属于项目外精确窗口，不能用仓库缺省审计器或旧批准替代。本次发布只登记工具与结果，不授予任何新负载资格，也未合入项目外分页 Go overlay。

2026-11-02 Mock control supplement: `verify-mock-demo.py --controls-only` skips completed scenario comparisons and separately verifies stop/drain/history/restart/shutdown from the unchanged verified bundle. The receipt records the validator SHA256, all control HTTP attempts, one bounded retry only for safe idempotent operations, and complete associated-task reports/snapshots/requests/point history; original failed attempts remain evidence. Product binaries retain their original build commit.
