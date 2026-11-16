# AI智能语义缓存网关（RouteCache Gateway）

> 2026-11-16：已同步 L3 完整检索、评分与有限答案等价、独立真值 Mock 和历轮证据。[最新源码与长测结果](docs/experiments/current-results-20261116/README.md)：AIPerf 十组各 10 分钟、198104 个请求；C64 的 TTFT P99 降低 49.64%、全请求平均 TPOT 降低 57.73%，达到本轮固定 Mock 的 40/30 数值目标。每档仅一对长窗，真实生成模型和跨轮稳定性未验证；M16 历史全开回归 9/10 的限制保留。

> 2026-11-14：已同步封存联合候选的源码、测试和接口说明。[当前成果与验证范围](docs/experiments/current-results-20261114/README.md)：包含流式缓存守卫、L3 生命周期与排空、请求级诊断；正式性能目标尚未达成，真实模型性能未验证。以下历史结果保留其原有范围。

> 2026-11-12: executable sources include the qualified L3 semantic proof/reuse repairs. [Current Mock verification and limits](docs/experiments/l3-semantic-hit-20261112.md): 68.14% of REPEAT / 34.07% of all requests are correct L3 HITs; this is not contemporaneous formal performance acceptance. Older results below retain their historical scope.

## 当前工程与验收交接（2026-11-08）

网关工程候选为 **DG22＋P 全缓存**，默认关闭 online_epochs，B24 可独立回退。R13 正式验收在容量预检停止，新增计费 0 秒，C32/C64 共 8 臂均未运行。历史单次 C32 固定 Mock 对照的 TTFT P99 降低 49.59%、全请求平均 TPOT 降低 38.93%、成功 RPS 提高 69.75%；TTFT P50 和 TPOT P50 分别升高 30.41% 和 10.33%。

[交接、证据清单与下一步](deliverables/gateway-handoff-20261108/README.md) · [构建与回退](deploy/final/README.md) · [AIPerf 压测脚本与命令](tools/final_acceptance/README.md) · [下载完整交接材料](https://github.com/ch15-55/ai-semantic-cache-gateway/releases/tag/gateway-handoff-20261108)

## 本阶段交付收尾（2026-11-06）

默认基线继续 **B24**。已验证性能为单次固定 Mock C32 中 **DG22＋P全缓存相对不经过网关的直连D**：TTFT P99降低49.59%、全请求平均TPOT降低38.93%、成功RPS提高69.75%；同时TTFT P50退化30.41%、TPOT P50退化10.33%。这些数值不是相对B24或online_epochs的提升；TPOT单位为ms/Mock工作单位，全请求均值包含HIT回放零值。

**online_epochs保持UNVERIFIED，不合入默认版。** 真实Qdrant专项FAIL，ABBA未运行；停止控制补丁仅独立离线13/13通过，未部署，真实停止时延未验证，下一阶段NO_GO。跨轮稳定性、真实模型、C64及大量节点验证尚未完成。本次为本阶段交付收尾，不代表所有目标完成。

[阶段总结与复现入口](docs/experiments/routecache-stage-closeout-20261106.md) · [阶段证据索引](docs/experiments/routecache-stage-closeout-20261106/evidence-index.json) · [本地原始材料路径与SHA索引](docs/experiments/routecache-stage-closeout-20261106/local-materials.json)。本地原始数据、23份归档及恢复映射未随本次文档提交公开。

## 已验证性能：C32 双节点长测（2026-11-06）

**一次固定 Mock 对照通过完整性验收：TTFT P99 降低 49.59%，全请求平均 TPOT 降低 38.93%，成功 RPS 提高 69.75%。** 本次达到相对直连的 P99 降 40% / 平均 TPOT 降 30% 数值目标。

- **D：不经过网关**，原生 AIPerf 多 URL `round_robin` 直接访问快慢两台 Mock。
- **G：DG22＋解析补丁 P 实验候选**，完整网关与缓存开启，连接同配置的两台 Mock。**保留基线仍为 B24**；本轮没有把候选替换为默认生产实现。候选源码身份与补丁见 [C30 交付](deliverables/routecache-c30-20261106/README.md)。
- 原生 AIPerf 0.13.0；并发 **32**，4 workers、2 个结果处理进程；**两臂各发压 600 秒**。快节点 prefill 基础 120 ms / TPOT 8 ms，慢节点 240 ms / 16 ms；两侧使用相同节点参数、共享输入顺序和初始化规则。

| 指标 | 原生直连 D | 完整网关 G | G 相对 D |
| --- | ---: | ---: | ---: |
| TTFT 均值，ms | 553.526373 | 301.456006 | 降低 45.54% |
| TTFT P95，ms | 966.642030 | 481.541585 | 降低 50.18% |
| **TTFT P99，ms** | **990.860688** | **499.496855** | **降低 49.59%** |
| **全请求平均 TPOT，ms/Mock 工作单位** | **21.378967** | **13.056022** | **降低 38.93%** |
| **成功 RPS，请求/s** | **19.615442** | **33.298011** | **提高 69.75%** |
| TTFT P50，ms | 245.786000 | 320.528350 | **退化 30.41%** |
| TPOT P50，ms/Mock 工作单位 | 12.333480 | 13.607784 | **退化 10.33%** |
| 成功 / 发出请求 | 11807 / 11807 | 20028 / 20028 | 共 31835 条完整闭合 |
| 请求错误 / 超时 / 取消 / 观测器失败 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 | 全量核验通过 |

全窗口辅助 SSE 循环结束标记完整，精确峰值并发均为 32；原生 `effective_concurrency.max` 均为 33，统计边界不同，原值分别保留。G 的 3746 次 HIT 均通过既定同问题 Mock 内容与来源核验，实际零回源；16282 次 MISS 均关联真实执行记录。全请求 HIT 率 **18.7038%**，REPEAT 内部 HIT 率 **37.4076%**。

**统计口径与适用范围：** TTFT、整体 RPS 沿用原生 AIPerf 汇总；TPOT 按每请求首末非空正文接收间隔除以服务端声明的 Mock 工作单位数减一，再对全部请求取均值，与原生 `inter_token_latency` 一致。HIT 单帧回放 TPOT 为 0，MISS 平均 TPOT 为 16.059821 ms/Mock 工作单位。这里的工作单位不是实际模型 tokenizer 词元，结果包含缓存交付收益。定时闭环消费同一输入的不同长度前缀，不能将整臂差值解释为共同请求的配对因果效果或某一模块的独立贡献。

**已知限制：** 两项 P50 均退化；预测 guard 实际改派逐分钟为 `711、22、0、0、0、0、0、0、0、0`，第 3～10 分钟 MISS 均因预测支持条件不足回退。具体原因仍待诊断，不能声称预测规则全程有效，也不能据此认定全部动态调度停用。此次仅一组 D→G，**跨轮与顺序稳定性、真实模型收益、C64 及更多节点场景尚未由本轮验证**。

观测器容量、长测生命周期、gzip 魔数读取和闭合归档已修复；36 项离线单测及新组完整性检查通过。旧长测缺失 3713 条辅助结束标记的失败记录保留，新结果不追认旧失败。验证范围及所有指标见：

- [C32 交付入口](deliverables/routecache-c32-toolchain-fixed-20261106/README.md) · [完整报告](deliverables/routecache-c32-toolchain-fixed-20261106/RESULT.md)
- [全部原生字段 CSV](deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/all-native-metrics.csv) · [分组与逐分钟结果](deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/REPORT.md)
- [验收回执](deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/acceptance-result.json) · [证据 SHA 索引](deliverables/routecache-c32-toolchain-fixed-20261106/evidence-index.json)

<details>
<summary>历史交付与验证记录（各记录保留原条件与结论）</summary>

> [C30 阶段交付（2026-11-06）](deliverables/routecache-c30-20261106/README.md)：B24 源码、实验候选补丁、原生指标与验收结论。

桌面安装包、CPU 引擎和 L3 资源的下载、SHA256 及实际验证范围见[已验证候选交付](docs/desktop-acceptance/verified-delivery.md)。

Windows 原生桌面验收候选与 Linux 安装包见[评委操作单](docs/desktop-acceptance/guides/judge-quickstart.md)、[本地模型接入](docs/desktop-acceptance/guides/local-models.md)和[实际验证状态](docs/desktop-acceptance/validation-status.json)。候选 `5c07abf` 的 Mock 桌面/安装、真实 CPU 本地模型和独立 L3 已分别通过同候选隔离 CI；正式 D/O、可选 HTTP connector 鉴权及真实部署的限制分别记录，不生成未经批准的性能 PASS。

> 受测安装包和运行回执固定到 `5c07abf`，`970edd4` 仅为文档补充；本次 main 集成的验证须独立记录，不能将集成源码冒充已测候选包。WPF 控件渲染不代替物理屏幕、实际 OS 高 DPI 或人工交互验收，Windows/Linux 分别通过不代替真实双机部署验证。

> 2026-11-01 21:31检查点：极限验收候选2已完成分页因素原生验证；24 RPS全MISS的O窗口有285个503，且监控/收尾证据不完整，候选整体未通过。全范围50%/30%仍未达成；分页Go overlay尚未合入默认实现，真实生成模型TPOT未验证。见[极限验收状态](docs/experiments/extreme-load-20261101.md)。

> 2026-11-01：冻结 Mock 六面 v9 正式系列已完成（3/3 轮合格：P99 TTFT 降低 66.13%–66.93%；Mock 工作单位口径的 NEW 生成窗口 P99 降低 55.13%–55.45%；86808 条请求 0 失败、0 未派发，客户端并发上限 128）。并发上限依据原 v9 计划 `pd31/main/pdh901-plan.json` 的顶层 `concurrency=128` 与 `formal` 阶段 `concurrency=128`，不是实测同时在途数。真实 Embedding/Qdrant/Reranker 与 L3 来源由原资产绑定及独立原生来源审计确认，不由进程退出状态推断。结论仅限冻结 Mock 负载与 Mock 工作单位；真实生成模型性能尚未验证，极限容量和极限负载尚无通过结论；见[报告](docs/experiments/mock-performance-20261031-pd31.md)。

> 2026-10-30：真实 Embedding/Qdrant/Reranker 的 [50/50 语义性能实验](docs/experiments/l3-semantic-performance-20261030.md)已执行小规模探针，因临时存储预算中止，正式六轮未运行；有真实 L3 命中，不能据此宣称 50/30 达标。

> 2026-10-30：请求级分段观测、Accept 观测口径修正及有限复现见[运行时诊断](docs/experiments/gateway-runtime-diagnosis-20261030.md)和[复现报告](docs/experiments/gateway-runtime-reproduction-20261030.md)。当前仅做 Mock 验证；历史入口异常未复现，根因与 50% TTFT / 30% TPOT 目标仍未确认。

> 2026-10-29：尾延迟任务的后续修复、60159条一分钟Mock请求及负结果见[修复与消融报告](docs/experiments/tail-fixes-20261029.md)。缓存交付TPOT与模型生成TPOT分别记录，不声明正式性能达标。

</details>

> 赛题七「MaaS 平台的智能路由与多级缓存引擎设计」实现载体
> 一个可独立部署、兼容 OpenAI API 的 MaaS 智能网关

## 这是什么

RouteCache Gateway 位于业务调用方与大模型推理服务（vLLM / TensorRT-LLM）之间，
负责协议接入、模型管理、负载感知调度与多级缓存。业务方**不需要改代码**，
只需把 SDK 的 `base_url` 指向网关即可接入路由与缓存能力；延迟和资源收益需按实际模型、负载与配置验证。

## 当前进度

核心接入、调度、多级缓存、前缀亲和、可观测与压测工具已有实现。下表汇总各功能及其历史验证记录；当前性能结论以顶部 2026-11-16 分轮证据为准，各项历史数字不代表同一候选、同一负载下的联合验收。

| 能力 | 状态 | 说明 |
|---|---|---|
| OpenAI 兼容接入 | ✅ P0 | `POST /v1/chat/completions`，流式与非流式 |
| 官方 SDK 兼容 | ✅ P0 | OpenAI Python SDK v3.16 契约测试 13/13 通过 |
| API Key 鉴权 | ✅ P0 | `Authorization: Bearer` / `api-key` / `x-api-key` |
| OpenAI 兼容错误码 | ✅ P0 | 400 / 401 / 404 / 429 / 502 / 503 / 504 |
| SSE 逐块透传 | ✅ P0 | 实测 TTFT 126ms vs 总时长 327ms，未做整体缓冲 |
| 客户端取消传播 | ✅ P0 | 记录为 499 client_canceled，**且不投熔断失败票**（见下方"关键修复"） |
| 实例注册中心 | ✅ P1 | YAML 配置多模型多实例，运行时可观测 |
| 主动健康探测 | ✅ P1 | 周期 GET /health，仅在状态变化时打日志 |
| 三态熔断 | ✅ P1 | Closed → Open → Half-Open → Closed，含冷却与半开探测 |
| 被动错误统计 | ✅ P1 | 依据业务请求失败率熔断，比探测更早发现真实故障 |
| 负载信号采集 | ✅ P1 | 显存水位 / 并发 / 队列 / EWMA-TTFT / 错误率 |
| 两阶段动态调度 | ✅ P1 | 硬过滤 + 多因子成本评分 + 分差随机打散 |
| 可解释决策日志 | ✅ P1 | 每次决策记录选中项、成本、剔除原因 |
| 过载语义区分 | ✅ P5 | 全实例并发打满 → 503 + Retry-After；实例故障 → 502 |
| **L1 进程内缓存** | ✅ P2 | LRU + TTL + 有界 TinyLFU 条件准入；过滤一次性扫描请求，保护本机热点 |
| **L2 分布式缓存** | ✅ P2 | **真实 Redis 驱动**（跨副本共享 + 跨副本 SingleFlight + 分布式锁）；无 Redis 时可用 memory 驱动 |
| **缓存键设计** | ✅ P2 | 租户/模型/版本/提示词/全部生成参数参与哈希 |
| **SingleFlight 防击穿** | ✅ P2 | 50 并发相同请求 → 1 次后端推理 |
| **可缓存性门控** | ✅ P2 | temperature>0、工具调用、敏感内容默认不缓存 |
| **跨格式回放** | ✅ P2 | 非流式写入的内容，流式请求读出时按 SSE 回放 |
| **前缀亲和目录** | ✅ P3 | 实测前缀缓存命中率 49.5% → 60.3%，平均 TTFT −12.4% |
| **负载门控的亲和** | ✅ P3 | 亲和奖励被剩余容量缩放，不压倒负载保护 |
| **Prometheus 指标** | ✅ P4 | 24 个指标家族，含 TTFT/TPOT 直方图可直接算 P99 |
| **租户级限流** | ✅ P4 | QPS + 并发双维度，429 带 Retry-After，租户隔离 |
| **对照压测** | ✅ 本轮 C32 | 双 Mock、单组直连 D / 候选 G、各 600 秒；完整性及 40%/30% 数值目标通过，范围与退化项见上方最新验收 |
| **Grafana 看板** | ✅ P4 | `deploy/grafana/dashboards/routecache-dashboard.json`（23 面板），compose 一键预装，无需手工导入 |
| 语义缓存（L3 / ECHO-32） | ✅ | 精确未命中后执行证据约束检索；默认关闭，先 shadow 记录候选，验收后以 enforce 正式命中 |

### 本表性能数字的时效性

> 本表 `对照压测` 一行原先写的「P99 TTFT 降低 87.5% / P99 TPOT 降低 63.6%」
> 取自**更早轮次**（开环 60 req/s、Mock 环境），**所用二进制与配置与本次交付版本不一致，
> 已不可复现**，因此**已作废，不再是任何主张**，也不得用于赛题评分口径的对照。
> 该轮次真正被验证的是「零失败、零未完成、请求构成逐轮一致」这一条流程结论。
>
> 当前 C32 结论以 [2026-11-06 完整报告](deliverables/routecache-c32-toolchain-fixed-20261106/RESULT.md)及其验收回执为准。
> 旧交付包的六面消融、三轮交替复现和 P99 TPOT 口径属于各自历史协议，
> 不等同于本次单组 C32 的 P99 TTFT / 全请求平均 TPOT 目标，也不能跨轮拼接成绩。

### 决赛证据口径

以下是更广范围的决赛验证要求；本次 C32 单组数值达标不代表已经完成全部要求。

决赛性能结论只采用同一固定轨迹下的交替 A/B 数据：50% 重复请求、50% 随机新请求、每面连续 10 分钟，并保存真实后端参数、脱敏配置快照和原始 CSV。P99 TTFT 与 P99 TPOT 必须分开报告；前缀亲和的收益须使用多前缀负载并同时检查 TPOT，不能只展示 prefill 改善。

缓存的 `HIT`（精确响应回放）与 `MERGED`（SingleFlight 合并）分开统计。精确响应缓存命中率是 `HIT / (HIT + MERGED + MISS)`，`MERGED / (...)` 是合并比例，`(HIT + MERGED) / (...)` 才是免后端推理比例；三者不得混成一个“命中率”。引擎侧 Prefix Cache 的 token 命中率另列，且在完成 shadow 校准前不参与亲和权重计算。

### 关键修复：客户端取消不再被当成后端故障

这是本项目最重要的一次排障，现象与根因相距极远：

- **现象**：两个参数完全一致的后端，流量分布长期锁在 80/20 附近，且方向逐轮翻转。
- **真因**：上游调用的 ctx 派生自 HTTP 请求的 ctx，客户端一断开就以
  `context canceled` 失败返回，而原代码把它**一律记成后端失败**。
  熔断阈值是连续 3 次失败——**用户连按三次停止按钮，就能把一个完全健康的后端摘除 10 秒**。
- **修复**：新增"中立收尾"语义（`registry.OnRequestEndCanceled`），
  只释放在途计数，不投失败票、不污染错误率 EWMA、也不记成功票
  （算成功会让半开状态的熔断器被一串"取消"关闭，掩盖真实故障）。
- **效果**：倾斜 70/30 → 50.6/49.4，P99 925.9ms → 452.0ms，失败 6 → 0。

回归测试见 `internal/registry/cancel_test.go`（3 个用例）。

### L1 不是无条件回填：以有界频率保护本机热点

L2 的价值是保存可复用结果，L1 的价值是服务**本机近期热点**；两者不能混为一谈。当前请求先写入 L2，每次可缓存访问由固定大小的 Count-Min Sketch 记录近期频率。L2 命中只有在频率达到默认两次、且不低于 L1 最旧候选的频率时才提升到 L1；首次或一次性请求停留在 L2，不会挤掉热点。

这套准入策略使用固定内存并会周期性将计数减半，因此既不会因长尾 Key 无限增长，也不会让很久以前的热点永久占优。`cache.l1.admission.enabled: false` 可恢复旧的无条件写 L1 行为，用于与优化策略做同轨迹消融；`/debug/cache` 会输出 `l1_admissions` 与 `l1_rejected`，便于判断是否存在缓存污染。

### 多级缓存是真的多级：L2 走 Redis，跨副本共享

早期版本的 L2 是进程内实现（各副本各存各的），配置成 `driver: redis` 会明确报
"尚未接入"。现在 Redis 驱动已实现并**在真实 Redis 上验证过**：

| 能力 | 说明 | 验证 |
|---|---|---|
| 跨副本共享 | 副本 A 写入、副本 B 直接命中 | `TestRedisStoreSharedAcrossInstances` |
| 跨副本防击穿 | 用 `SET NX PX` 选领导者，落选方轮询 L2 等结果，**2 个副本只推理 1 次** | `TestCrossReplicaMergeAvoidsDuplicateWork` |
| **亲和目录跨副本共享** | 写透 + 3 秒周期拉取合并；副本 B 未处理过某前缀也能拿到 A 的观察 | `TestSharedAffinityVisibleAcrossReplicas` 等 6 项 |
| 锁的互斥与安全释放 | 用 Lua 脚本做 token 校验，避免"租约过期后误删别人的锁" | `TestDistributedLockMutualExclusion` / `...ReleaseOnlyOwnToken` |
| 命名空间隔离 | 共用 Redis 实例时，清空只影响自己的前缀，不影响邻居 | `TestRedisStorePurgeAllOnlyTouchesOwnNamespace` |
| 失效语义 | 过期交给 Redis 的 PX、容量交给 `maxmemory-policy`，网关不自己判断时钟 | `TestRedisStoreTTLIsEnforcedByServer` |

设计上的两个刻意选择：

1. **连不上就快速失败**，不退化成单机缓存。配置写了 `driver: redis` 就是明确的意图声明；
   静默降级会让"多副本共享"这个前提在无人察觉的情况下失效，而所有指标看起来都正常。
2. **失败开放**：运行期 Redis 抖动时，取锁失败按"拿到锁"处理，
   L2 读写失败按"未命中"处理——缓存是加速手段，不该成为新的故障点。

**前缀亲和目录同样跨副本共享。** 它原本是纯进程内的：多副本部署时每个副本只知道自己
见过哪些前缀，于是**亲和命中率随副本数下降**——4 个副本各记 1/4 流量，每个副本都倾向
把请求送回"自己见过的那次"，而那次可能不是 KV 真正还在的实例，正好把前缀亲和的价值抵消。

实现方式是**写透 + 周期性拉取合并**，而不是每次读都查共享存储：

- `Weight()` 在调度热路径上被逐个候选实例调用（每次请求 N 个候选就是 N 次）。
  若每次都做 Redis 往返，亲和就从"几乎免费的成本修正项"变成延迟的主要来源之一
  ——为了一个软提示去付硬延迟，方向是反的。因此**读路径保持纯内存**。
- 亲和是**软提示**而非正确性约束：用错实例只会少复用一次 KV，不会返回错误答案。
  因此几秒的收敛延迟完全可以接受。
- 发布也放在后台 goroutine 里，且**在锁外**执行：`Observe` 持的是目录全局写锁，
  把网络调用放在锁内会直接拖慢所有副本的调度。

活体验证（两个网关副本 + 一个 Redis）：副本 A 观察到某前缀 → `shared_published=1`；
副本 B 从未处理过该前缀 → 3 秒后 `shared_merged=1`，Redis 里存着 `routecache:affinity:<hash>`
→ `llama-gpu → 时间戳`。

### 运行时模型管理：不重启网关就能增删模型

赛题要求"多模型动态接入"。仅靠启动读 YAML 只能算配置式接入——
新增模型或摘掉故障实例都要重启，而重启会中断所有在途的流式请求。

```bash
# 查看当前模型与实例（含健康状态、熔断、在途数）
curl -s -H "Authorization: Bearer sk-dev-local-only" http://127.0.0.1:8080/admin/models

# 运行时注册/更新一个模型（仅在当前进程生效）
curl -s -X POST -H "Authorization: Bearer sk-dev-local-only" \
  -H 'Content-Type: application/json' http://127.0.0.1:8080/admin/models -d '{
    "name": "qwen2.5-7b-instruct",
    "backend_model": "qwen2.5-7b-instruct",
    "max_context": 32768,
    "endpoints": [{"id": "vllm-1", "url": "http://10.0.0.11:8000", "weight": 1}]
  }'

# 运行时摘除一个模型（在途请求不中断，只是不再被新调度选中）
curl -s -X DELETE -H "Authorization: Bearer sk-dev-local-only" \
  "http://127.0.0.1:8080/admin/models?name=qwen2.5-7b-instruct"

# 从配置文件热加载模型拓扑（声明式：文件里没有的会被移除，便于一键回滚）
curl -s -X POST -H "Authorization: Bearer sk-dev-local-only" http://127.0.0.1:8080/admin/reload
```

三个值得说明的设计点：

- **只热加载模型拓扑**，不动鉴权/限流/缓存策略。后者涉及安全与配额，
  静默生效的风险远大于收益，应当走完整发布流程——接口的响应里也会明确写出这个边界。
- **更新不重建实例**：改 URL 或权重是就地更新，保留 EWMA 与熔断状态。
  重建会把一个在线实例变成"冷节点"，让调度器瞬间把大量流量倒过去。
- **声明式语义**：配置文件即期望状态，不在其中的模型与实例会被移除。
  只增不减会积累一批 API 上早已删除、却仍在收流量的"幽灵实例"。

回归测试见 `internal/registry/topology_test.go`（7 个用例）。


### P1 实测效果：慢节点自动降权

在 Mock 环境（两个实例，注入延迟扰动）中验证：

| 场景 | mock-a 流量 | mock-b 流量 | 结论 |
|---|---|---|---|
| 基线（两节点均 120ms） | 60% | 40% | 接近均衡 |
| **mock-a 延迟 ×7.5（120→900ms）** | **25%** | **75%** | 慢节点自动降权 |
| mock-a 恢复后 | 50% | 50% | 流量自动回流 |
| **mock-a 直接下线** | **0%** | **100%** | 熔断摘除，零失败请求 |
| mock-a 恢复后 | 50% | 50% | 半开探测后自动回切 |

熔断日志完整记录了状态迁移：

```
instance_unhealthy      breaker: closed -> closed  (健康检查返回 HTTP 503)
instance_circuit_opened breaker: closed -> open    (连续 3 次失败)
instance_recovered      breaker: open   -> open    (冷却期结束，探测成功)
breaker_half_open                                   (进入半开)
instance_recovered      breaker: half_open -> closed (连续 2 次成功，完全恢复)
```

### P2 实测效果：缓存收益与安全边界

| 验证项 | 结果 |
|---|---|
| 重复请求命中 | 首次 317ms（MISS）→ 命中 **2ms**，加速 **146×** |
| 50 并发相同请求 | **1 次后端推理**，49 次命中 —— 未被击穿 |
| 参数隔离 | `max_tokens` 变化 → 不命中（键含全部生成参数） |
| 租户隔离 | 租户 B 不命中租户 A 的缓存 |
| temperature>0 | 始终 `BYPASS`，不写缓存 |
| 带工具调用 | `BYPASS`，避免复用过期工具结果 |
| 敏感内容（含密钥） | `BYPASS`，不写入缓存 |
| 跨格式回放 | 非流式写入 → 流式读出，仍返回 `text/event-stream` |

缓存状态在响应头 `X-Cache-Status` 中直接可见，取值：
`HIT` / `MERGED`（并入他人推理）/ `MISS` / `BYPASS`（被门控拒绝）/ `DISABLED` / `ERROR`。

> 特别区分 `MISS` 与 `BYPASS` 的原因：压测报告需要解释"缓存为什么没起作用"。
> 若只有命中/未命中两种状态，一批因 `temperature>0` 而完全无法缓存的流量
> 会看起来像"缓存实现有问题"，把排查方向完全带偏。

### P3 实测效果：前缀亲和

赛题原文点名要求"针对重复的系统提示词（System Prompt）或高频问答，设计一套
应用层或推理层的前缀缓存（Prefix Cache）机制"。推理层的 KV 复用由 vLLM 完成，
网关这一侧的职责是**决定请求该发给谁**——若长 System Prompt 已在实例 A 上算过，
却因为负载均衡把同前缀请求发给了实例 B，A 上那份 KV 就白算了。

| 场景 | 结果 |
|---|---|
| 固定长 System Prompt，30 个不同问题 | **30/30 收敛到同一实例**（亲和生效） |
| 4 组不同前缀各 8 次 | 整体分布 75% / 25%，**未失衡** |
| 亲和查询命中率 | 34.8%（164 次查询 / 57 次命中） |

第二条是本项最关键的结果：它证明亲和**没有**破坏负载均衡。

### 亲和为什么必须经过负载门控

亲和奖励不是无条件给的。若只因为"某实例可能缓存了这个前缀"就把请求送过去，
而该实例已经拥堵，省下的 prefill 时间远小于多排的队列时间——净效果是**延迟变差**。

这不是理论担忧：赛题压测流量是 50% 重复请求，热点前缀会高度集中在少数几个前缀上。
亲和不加门控会把大量请求持续引向同一批实例，恰好把负载均衡破坏掉，直接推高 P99
——而 P99 正是决赛 30 分的指标。

门控方式是取各负载维度中最紧张的一个（**最小值**，不是平均值）作为缩放系数：

| 维度 | 门控取值 |
|---|---|
| 显存水位 | `1 − GPU占用`（信号缺失时按 0.5 不确定处理） |
| 队列深度 | `1 − 队列/16` |
| 实例自报并发 | `1 − 并发/32` |
| 错误率 | `1 − 错误率` |

```go
affinityNorm = rawAffinity × loadGate
```

取最小值而非平均值：只要有一个维度饱和，这个实例就不适合再接收"为了亲和"的流量。
平均值会让"显存有余量但队列排满"看起来还行，实际送过去只会继续排队。

决策明细中同时暴露 `AffinityRaw` 与 `AffinityGate`，使消融实验能回答
"亲和的收益有多少被负载保护吃掉了"——这是调优时最常遇到的问题。

决策日志示例（可直接用于答辩演示与消融实验）：

```
route_explain: "选中 mock-b (cost=0.0001, 策略=lowest_cost); 剔除 mock-a(节点不健康)"
```

### P4 实测效果：可观测与限流

| 验证项 | 结果 |
|---|---|
| `/metrics` 端点 | 标准 Prometheus 文本格式，含 Go 运行时指标 |
| 关键指标齐全（KPI-05） | **20 项全部有数据** |
| TTFT / TPOT 直方图 | 可直接在 Prometheus 里算 P99 |
| 限流（租户 QPS=3） | 8 次请求：放行 3、拒绝 5，`429 + Retry-After: 2` |
| 租户隔离 | `limit-demo` 超限不影响其他租户 |
| 标签基数 | 214 行指标（高基数维度未进标签） |
| 限流名额回收 | 全局在途归零，`Release` 无泄漏 |

指标家族（24 个）：

| 分类 | 指标 |
|---|---|
| 接入 | `requests_total`、`request_duration_seconds`、`ttft_seconds`、`tpot_seconds`、`tokens_total`、`inflight_requests`、`request_body_bytes` |
| 缓存 | `cache_lookups_total`、`cache_layer_hits_total`、`cache_stores_total`、`cache_store_errors_total`、`cache_singleflight_merged_total`、`cache_entries`、`cache_evictions_total` |
| 路由 | `route_decisions_total`、`route_cost`、`affinity_raw`、`affinity_gate` |
| 治理 | `backend_rejected_total`、`instance_healthy`、`breaker_state`、`instance_inflight`、`instance_ewma_ttft_seconds`、`instance_gpu_usage_ratio`、`instance_errors_total` |
| 可靠性 | `rate_limited_total`、`retries_total`、`upstream_failures_total` |

**标签基数控制**是一条硬约束：`requests_total` 的标签只有
`model / status / cache_status / stream` 四个低基数维度。若把 `request_id`、
提示词内容之类的值放进标签，时间序列数量会随请求数无限增长，几小时内
就能把 Prometheus 打爆。`tests/p4-reliability.ps1` 里有一条断言守着这个上界。

**指标口径与内部状态的一致性**：缓存命中路径必须把 `cache_status` 写进
日志字段，否则 `requests_total` 会把命中记成 `disabled`，而 `/debug/cache`
统计的命中数却正常——两边对不上账，排查"缓存到底有没有生效"的人会完全
找错方向。这类不一致在源头消除，并加了单元测试守着。

## 目录结构

```
maas-smart-gateway/
├── cmd/
│   └── gateway/          网关入口（装配依赖、切换调度策略）
├── internal/
│   ├── accesslog/        结构化 JSON 日志
│   ├── api/              接入层：路由、鉴权、错误码、流式转发、缓存编排
│   ├── backend/          后端适配器（vLLM / TensorRT-LLM / Mock 统一接口）
│   ├── cache/            多级缓存：键设计、门控、L1/L2、SingleFlight、编排
│   ├── collector/        健康探测与负载指标采集（两类采集分开进行）
│   ├── config/           配置加载、环境变量展开与校验
│   ├── estimate/         上下文长度估算（不做真实分词，见设计取舍）
│   ├── metrics/          Prometheus 指标口径：名字、标签集、直方图分桶
│   ├── prefix/           前缀亲和目录：前缀提取、衰减权重、过期与下线清理
│   ├── ratelimit/        租户级与全局 QPS / 并发限额、背压与优先级老化
│   ├── registry/         实例注册中心、三态熔断、EWMA 信号
│   └── routing/          两阶段调度：硬过滤 + 成本评分 + 负载门控的亲和
├── services/
│   └── mock-backend/     模拟 vLLM 后端（仿真测试的基础设施）
├── config/               配置样例（脱敏）、容器配置、本地开发配置
├── deploy/               Dockerfile / compose / 监控模板 / 一键启动脚本
├── tools/                loadgen 压测器、轮询基线、文档与报告生成工具
└── tests/                冒烟、P1 调度、P2 缓存、并发防击穿、SDK 契约测试
```

## 本仓库与交付材料仓库的关系

本仓库**只是代码载体**。同一台机器上还有两个容易混淆的目录，关系如下：

| 目录 | 是什么 | git | `.go` 源码 |
|---|---|---|---|
| `ict-industry-education-innovation-develop`（**本仓库**） | 赛题七的 Go 实现 | 是，分支 `ll` | 有 |
| `ict-industry-education-innovation-tjs` | 交付材料仓库（报告、图表、实验记录、录屏脚本） | **不是** | **0 个** |
| `maas-gateway` | 早期另一份实现，**不在交付包内** | — | 有 |

- `tjs` 仓库的 `cmd/`、`internal/`、`services/` 只有 `.gitkeep` 占位目录，没有代码。
  正式《性能分析报告》《答辩实验表》《实施方案》只存在于该仓库的 `docs/deliverables/`，
  本仓库内不存在（见下文「已知限制」中对 `tools/documents/` 的说明）。
- 两个仓库唯一的代码级交集是**单向移植**：本仓库的 `tools/documents/make_report_figures.py`
  与 `make_result_figures.py` 由 `tjs` 仓库 `tools/documents/` 的同名脚本移植而来，
  保留其美术层，数据源与图内容已按本仓库重写（见 `docs/interfaces/tooling.md` 的变更记录）。
  除此之外本仓库不引用 `tjs` 的路径，`tjs` 也不引用本仓库的路径，两者没有构建依赖、不共享配置。
- 交付包 `交付物/源码与部署.zip` 打包的是**本仓库**（289 个条目）加仓库外实验工具链
  `tools/l3/`（2156 个条目），**不含** `maas-gateway`，也不含任何报告、PPT 或讲稿。
- 引用 `tjs/docs/deliverables/requirements-coverage-v1.0.md` 时须注意：该文档的代码引用
  按其 2026-09-23 的快照解析，约 77% 指向 `maas-gateway` 而不是本仓库。引用其结论前
  先确认它说的是哪一份实现。

## 跨设备路径规则

本仓库禁止把个人用户名、本机盘符、临时目录或某次克隆位置写入源码、脚本、配置和自动化定义。仓库内资源用可移植的仓库相对路径表示，运行时再基于已确定的项目根解析为绝对路径。换机器、换盘符后必须表现一致。

脚本优先从自身位置推导项目根；需要显式覆盖或传入项目外资源时，使用下列环境变量：

| 变量 | 用途 | 要求 |
| --- | --- | --- |
| `MAAS_GATEWAY_PROJECT_ROOT` | 仓库根目录 | 脚本可选；一旦设置必须绝对、可访问 |
| `MAAS_GATEWAY_ARTIFACTS_ROOT` | 日志、报告与压测产物根目录 | 可选、绝对、仓库外优先 |
| `MAAS_GATEWAY_CONFIG_PATH` | 本机私有配置 | 可选；可为绝对路径或基于项目根的相对路径 |
| `MAAS_GATEWAY_GO_BIN` | Go 不在 PATH 时指向 `go.exe` | 可选、绝对 |
| `MAAS_GATEWAY_LLAMA_EXE` / `MAAS_GATEWAY_LLAMA_MODEL` | 真机相位的引擎与模型 | 可选、绝对 |

未设置时，脚本一律从**自身位置**推导绝对根目录（`$PSScriptRoot` / `BASH_SOURCE` / 源文件路径），
不依赖调用者的当前工作目录；网关启动时会把最终解析出的配置绝对路径打印到日志。
完整规则见 `docs/governance/path-and-naming-standard.md`。

```powershell
# PowerShell：只有需要覆盖脚本自推导的根目录时才设置
$env:MAAS_GATEWAY_PROJECT_ROOT = (Resolve-Path '<project-root>').Path
```

配置样例（`config/config.example.yaml`）只放占位符，
真实密钥与本机路径通过上面这些环境变量注入，绝不提交。

## 评审一键启动（Docker，Mock 功能演示，L3 关闭）

> **Mock 功能演示，L3 关闭。** 不需要真实模型上游、不需要 GPU、不需要向量库，
> 也**不会下载任何 Embedding / Reranker 模型**。
> 后端是 Mock 仿真服务，返回正文是**仿真输出**，响应耗时不是真实模型性能。

```bash
# 从仓库根执行：启动网关 + 两个对等 Mock + Redis，并等待健康检查通过
docker compose -f deploy/docker-compose.review.yml up -d --build --wait

# 最小验证（健康 / 鉴权 / 模型列表 / 非流式 / 流式 / 缓存命中证据）
pwsh -File tests/review-smoke.ps1

# 停止（只影响本项目 routecache-review 的资源）
docker compose -f deploy/docker-compose.review.yml down -v
```

访问地址 <http://127.0.0.1:18090>，业务密钥 `sk-review-demo`，管理密钥 `sk-review-admin-only`
（均为演示占位值）。完整说明（前置依赖、各入口 Mock 参数、显式 L3 路径）见
[`deploy/README.md`](deploy/README.md)。

**L3 语义缓存默认关闭**：默认入口命中的是 L1（进程内）+ L2（Redis）**精确**缓存，
不是语义命中。需要 L3 时走 `deploy/README.md` 的显式 L3 入口（需联网下载两个模型）。

## 本地快速验证（无需 Docker、无需 Redis）

这是本项目刻意的设计取舍：**网关默认零外部依赖即可完整运行**。
Redis 与向量库都是可选加速项，接口隔离，装了才生效。
这样"评审环境按 README 一次成功启动"不会因为缺少中间件而失败。

### 1. 构建

```powershell
# Windows PowerShell
# 若 Go 未加入 PATH：用环境变量提供它的绝对路径，仓库内不记录任何本机路径
#   $env:MAAS_GATEWAY_GO_BIN = "<absolute-path-to-go>\bin\go.exe"
#   $env:Path = (Split-Path $env:MAAS_GATEWAY_GO_BIN) + ";" + $env:Path
$env:GOPROXY = "https://goproxy.cn,direct"              # 国内网络需要镜像
go build -o bin/gateway.exe      maas-smart-gateway/cmd/gateway
go build -o bin/mock-backend.exe maas-smart-gateway/services/mock-backend
```

### 2. 启动两个 Mock 后端（参数一致，用于缓存对照实验）

```powershell
# 以下是同参数节点的缓存对照示例，适合隔离节点速度差异。
# 端到端异构调度对照要求 D/G 两侧使用同一节点集合与参数，节点彼此可以不同。
# 最新 C32 使用 120/8 与 240/16 两台 Mock，以对应交付计划为准。
#
# ⚠️ 别与 deploy/start.ps1 混为一谈：start.ps1 / start.sh 起的是**一快一慢**
# （120/8 与 260/14）两个节点，用于观察调度器对慢节点的降权。
# 要"两个同参数"的对照条件，就用下面这两条命令，或用容器评审入口。
$common = @('-base-latency-ms','120','-tpot-ms','8','-queue-threshold','16',
            '-queue-slope-ms','30','-max-queue-delay-ms','800','-max-inflight','200',
            '-tpot-batch-threshold','6','-tpot-batch-slope','0.08',
            '-prefix-cache-capacity','64','-prefix-cache-hit-factor','0.25')
.\bin\mock-backend.exe -addr 127.0.0.1:9001 -node-id mock-a @common
.\bin\mock-backend.exe -addr 127.0.0.1:9002 -node-id mock-b @common

# 若要验证"慢节点自动降权"，把其中一个调慢即可：
#   Invoke-RestMethod "http://127.0.0.1:9002/admin/config?baseLatencyMs=900" -Method POST
```

> **后四个参数不是装饰**：`-tpot-batch-threshold/-slope` 建模"批越大、每 Token 越慢"，
> `-prefix-cache-*` 建模引擎的前缀 KV 复用。缺了它们，
> **TPOT 与"前缀亲和"这两个维度就永远测不出差异**——不是机制无效，
> 而是 Mock 里没有可被影响的物理量。详见 `artifacts/P5_FINDINGS.md` §2。

### 3. 启动网关

```powershell
# config.dev.yaml 默认**开着 L3**（shadow 模式），本机没有语义缓存依赖时，
# 网关会在监听前失败并打印「启动失败: L3 依赖就绪检查失败: L3 embedding readiness probe failed」。
# 只看 Mock 功能演示，就用评审配置（L3 关闭、零外部依赖）：
.\bin\gateway.exe -config config\config.dev.yaml

$env:ROUTECACHE_REVIEW_MOCK_A_URL = 'http://127.0.0.1:9001'
$env:ROUTECACHE_REVIEW_MOCK_B_URL = 'http://127.0.0.1:9002'
$env:ROUTECACHE_REVIEW_L2_DRIVER = 'memory'   # 本机没有 Redis
.\bin\gateway.exe -config config\config.review.yaml
```

`deploy/start.ps1` / `start.sh` 会自动设置上面这三个变量，
所以 `pwsh -File deploy/start.ps1 -Config config/config.review.yaml` 可以一条命令跑通。

### 4. 验证

```powershell
# 一条命令跑全部 9 个功能套件（约 1 分钟）
pwsh -File tests\run-all.ps1

# 或分别运行
pwsh -File tests\smoke-p0.ps1          # 13 条：接入、鉴权、流式、选点
pwsh -File tests\p1-routing.ps1        # 慢节点降权 / 宕机摘除 / 恢复回切（约 60 秒）
pwsh -File tests\p2-cache.ps1          # 15 条：命中、参数隔离、租户隔离、安全门控
pwsh -File tests\p3-prefix.ps1         # 前缀亲和目录与衰减
pwsh -File tests\p4-reliability.ps1    # 熔断、限流、故障演练
python tests\p2_singleflight.py        # 防击穿 + 跨传输格式回放（并发）
python tests\contract_openai_sdk.py    # 13 条：官方 SDK 契约兼容
```

预期输出：`全部测试通过`。

初赛展示建议直接运行下面这一条（默认约 7 分钟）。它会在独立端口启动双节点
Mock、普通轮询基线和完整网关，使用固定轨迹完成未饱和／容量拐点／排队压力
三档 A/B 测试，并自动生成可打印的 HTML 图表：

```powershell
pwsh -File tests\preliminary-benchmark.ps1

# 现场先做快速链路检查（约 40 秒）
pwsh -File tests\preliminary-benchmark.ps1 -Quick
```

报告输出到 `artifacts/preliminary/preliminary_report.html`，原始汇总同时保存为
`preliminary_result.json` 和 `preliminary_summary.csv`。这份页面定位为**同构容量曲线**，
是 60 req/s 正式主对照的补充验证，不是另一套相互竞争的“总提升”数字。默认按每档
3 轮、每轮 20 秒运行，展示轮次波动范围；TPOT 只比较两面 `trace_index` 相同且均
真正进入后端的请求，避免缓存命中样本没有逐 Token 时间序列造成口径错位。最大降幅
只作为当前压力边界展示，不外推成普遍收益，也不表述成智能路由单项收益。

#### 压测资产（有副作用，默认不在一键回归里跑）

这些脚本会**重启网关、改后端参数、清空缓存**，因此与功能回归分开。
全部结果写入 `artifacts/`，报告里的每个数字都能追到这里。

```powershell
# 负载扫描：找出后端饱和拐点（图 4-1 的数据来源）
pwsh -File tests\p5-loadcurve.ps1 -Rates "30,40,50,60,70" -Repeats 2 -Concurrency 160

# 主对照：在饱和区做多轮交替 A/B（该轮次流程受控；收益数字已作废，见文件开头「本表性能数字的时效性」）
pwsh -File tests\p5-benchmark.ps1 -Rate 60 -Rounds 3 -Concurrency 160

# 归因消融：缓存 / 亲和各自贡献多少
pwsh -File tests\ablation-attribution.ps1 -Rate 50 -Rounds 2 -Concurrency 128

# 前缀亲和专项：必须用多前缀负载，单前缀下测不出差异
pwsh -File tests\p5-affinity.ps1 -Rate 30 -Rounds 3 -PrefixPool 16

# 调度分布稳定性：每秒采样后端计数，直接看有没有倾斜
pwsh -File tests\p5-distribution.ps1 -Rate 23 -Rounds 5

# 故障时序诊断：把一次压测拆成每秒一格，用于定位暂态问题
pwsh -File tests\diag-timeseries.ps1 -Rate 23 -Duration 30s

# 长稳测试（题面规定 10 分钟）
pwsh -File tests\p5-longrun.ps1 -Rate 60 -Minutes 10

# 真机严格复测（固定轨迹 + 每面重启 llama.cpp + 交替 A/B + 零失败门控）
# 需要 llama.cpp(:8000) 与真机配置；会重启网关/基线，结束后默认停在真机环境
pwsh -File tests\p5-strict-campaign.ps1 -Quick        # 约 2 分钟，先验证链路
pwsh -File tests\p5-strict-campaign.ps1               # 完整计划：多速率 + 长输出 TPOT 相位

# 配对分析：固定轨迹让两面收到同一条请求，因此可做逐请求配对 + 符号检验，
# 比单看 P99 更稳（P99 只反映尾部 1%，旧数据两轮 65.8%/93.8% 的差异正说明这点）
pwsh -File tests\p5-strict-pairs.ps1

# Locust（独立实现，用于交叉验证；TTFT 单独打点）
python -m locust -f tools\locustfile.py --host http://127.0.0.1:8080 `
       --headless -u 40 -r 5 -t 3m --csv artifacts\locust_gateway

# 上述脚本跑完后，按 tools/documents/README.md 的「方案同步工作流」更新交付材料
$env:MAAS_GATEWAY_PROJECT_ROOT = (Resolve-Path '.').Path
python tools/documents/build_project_plan.py        # 生成 docs/deliverables/competition-plan-v1.3.docx 与同名同步清单
python tools/documents/verify_project_plan_sync.py  # 校验来源指纹、DOCX 正文指纹与缓存语义断言
# 说明：正式《设计报告》《测试与性能分析报告》的 Word/PDF、图表生成与 PDF 转换脚本
# 目前仓库内并不存在（对应 ADR「题面交付要求复核」的“另行制作”“尚缺正式独立报告”），
# 因此此处不再列出；补齐时新增到 tools/documents/ 并同步 docs/interfaces/tooling.md。
```

> **关于 `-race`**：`tests/run-all.ps1` 会先探测竞态检测器是否可用。
> Windows 上若 mingw 版本过旧（例如 8.1），Go 自带的 race 运行时会在加载时
> 因 DLL 入口点缺失而崩溃（`exit code 0xc0000139`）——这是本机 CGO 工具链限制，
> 不是代码缺陷。脚本检测到后会**自动降级**并在汇总里注明，避免把环境问题误报成测试失败。
> Linux / CI 环境通常可直接运行 `go test -race ./...`，建议在提交前于 Linux 上跑一次。

### 5. 观测调度与缓存状态

```powershell
# 各实例的实时信号与熔断状态
curl.exe -s http://127.0.0.1:8080/debug/instances `
  -H "Authorization: Bearer sk-dev-local-only"

# 缓存分层统计与命中率
curl.exe -s http://127.0.0.1:8080/debug/cache `
  -H "Authorization: Bearer sk-dev-local-only"
```

`/debug/instances` 返回示例（关键字段）：

```json
{
  "instances": [{
    "id": "mock-a", "healthy": true, "breaker": "closed",
    "signals": {
      "gpu_perc": 0.0, "gpu_valid": true,
      "inflight": 0, "ewma_ttft_ms": 152.5, "samples": 17
    },
    "total_requests": 17, "total_failures": 0
  }],
  "scheduler": { "decisions_total": 30 }
}
```

`/debug/cache` 返回示例：

```json
{
  "enabled": true, "lookups": 64, "hits": 52, "misses": 56, "bypassed": 5,
  "hit_rate": 0.812, "singleflight_merged": 0, "in_flight": 0,
  "layer_hits": { "L1": 3, "L2": 0 },
  "l1": { "entries": 7, "hits": 3, "evictions": 0 },
  "l2": { "entries": 7, "hits": 0 }
}
```

### 6. 手工验证一条流式请求

```powershell
curl.exe -N -X POST http://127.0.0.1:8080/v1/chat/completions `
  -H "Authorization: Bearer sk-dev-local-only" `
  -H "Content-Type: application/json" `
  -d '{\"model\":\"qwen2.5-14b-instruct\",\"messages\":[{\"role\":\"user\",\"content\":\"你好\"}],\"stream\":true}'
```

`-N` 必须加上，否则 curl 会缓冲输出，看起来像是网关没有流式返回。

## 关于 Mock 后端

赛题初赛评分表要求"基于 Mock 服务的仿真测试报告"（10 分），因为参赛者拿不到
大规模真机。本项目的 Mock 用可控延迟和故障注入模拟以下四类问题，
用于验证网关机制；它不模拟完整 GPU 推理、KV 管理或真实模型生成过程：

| 注入项 | 参数 | 验证目标 |
|---|---|---|
| 节点快慢不一 | `-base-latency-ms` `-tpot-ms` | 慢节点是否被降权 |
| 高并发排队恶化 | `-queue-threshold` `-queue-slope-ms` | 负载感知是否生效 |
| 随机报错/过载 | `-error-rate` `-overload-rate` | 熔断与摘除是否正确 |
| 宕机与恢复 | `-down` 或 `/admin/down`、`/admin/up` | 故障切换与自动回切 |

它的 `/metrics` 提供与 vLLM 同名的部分指标（`vllm:gpu_cache_usage_perc`、
`vllm:num_requests_running` 等），便于验证采集与路由链路。字段语义和有效性仍需按真实后端核对；
接口形式一致不代表性能曲线一致，Mock 收益不能直接迁移为真实模型收益。

运行时动态调整（无需重启）：

```powershell
curl.exe http://127.0.0.1:9001/admin/status
curl.exe -X POST "http://127.0.0.1:9001/admin/config?baseLatencyMs=800"   # 把这个节点变成慢节点
curl.exe -X POST http://127.0.0.1:9001/admin/down                         # 模拟宕机
curl.exe -X POST http://127.0.0.1:9001/admin/up                           # 恢复
```

## 配置说明

配置项全部外置，不写死在代码里（对应赛题"权重可调整、配置需脱敏"的要求）。

- `config/config.example.yaml`：**提交用**样例，密钥为占位符
- `config/config.dev.yaml`：本地联调用，含固定开发密钥，**不用于提交**

密钥支持环境变量注入，避免进入仓库：

```yaml
auth:
  api_keys:
    - "${ROUTECACHE_API_KEY}"      # 从环境变量读取
    - "${FALLBACK_KEY:-sk-default}" # 带默认值
```

配置写错会在启动时立即失败并给出精确位置，不会带病运行：

```powershell
.\bin\gateway.exe -config config\config.example.yaml -check-config
```

## 接口

| 方法与路径 | 用途 | 说明 |
|---|---|---|
| `POST /v1/chat/completions` | 业务推理 | 兼容 OpenAI；响应头返回 `X-Request-Id`、`X-Backend-Id`、`X-Route-Strategy`、`X-Cache-Status` |
| `GET /v1/models` | 模型列表 | 兼容 OpenAI SDK 的 `client.models.list()` |
| `GET /healthz` | 进程存活 | 只检查网关自身 |
| `GET /readyz` | 就绪检查 | 至少一个模型有候选实例 |
| `GET /debug/instances` | 调度状态观测 | **需鉴权**；各实例实时信号与熔断状态 |
| `GET /debug/cache` | 缓存统计观测 | **需鉴权**；分层命中率、写入量、合并次数 |
| `GET /debug/affinity` | 亲和目录观测 | **需鉴权**；前缀数、记录数、亲和命中率 |
| `GET /debug/ratelimit` | 限流统计观测 | **需鉴权**；放行/拒绝数、活跃租户、全局在途 |
| `GET /metrics` | Prometheus 抓取 | 不做业务鉴权（标准实践是网络层隔离）；公网部署应在反代层限制 |

请求侧的缓存控制：

| 请求头 | 作用 |
|---|---|
| `X-Tenant-Id` | 指定租户，参与缓存键与限流配额。未提供时按 API Key 哈希自动隔离 |
| `X-Cache-Control: no-cache` | 显式绕过缓存，用于"重新生成"等场景 |

## 设计取舍记录

这些取舍会影响后续阶段，因此显式记录：

1. **不设置 `http.Client.Timeout`**。大模型流式生成可能持续数十秒到数分钟，
   客户端总超时会在中途切断连接并污染 TPOT 统计。超时改由 context 分级控制。
2. **Mock 与真机共用同一条代码路径**。为 Mock 写特例会让仿真结论失去意义。
3. **请求体按 `json.RawMessage` 逐字段改写，而非解码成 map 再编码**。
   后者会丢失字段顺序、大整数精度和未知字段，破坏"业务无感"。
4. **499 与 502 严格区分**。客户端取消不是服务端故障，混在一起会让压测期的
   错误率指标完全失去参考价值。
5. **加权轮询保留为对照基线**（`-routing=round_robin`）。没有基线就无法量化
   "动态调度到底带来了多少收益"，这是消融实验的基础。
6. **健康探测与指标采集分成两条独立循环**。语义不同：探测失败意味着"节点不能用"，
   采集失败只意味着"我们了解得更少了"。后者绝不能让节点下线——否则一个
   exporter 挂掉就会摘除一个健康实例。
7. **信号缺失用"无效位"表达，而不是用 0**。显存真实为 0 与"采集不到"是两件事：
   前者说明节点空闲应多派流量，后者必须降低该信号的可信度。把后者当 0 处理，
   会让一个满载但监控中断的节点看起来完全空闲，然后被灌流量压垮。
8. **新节点的 EWMA TTFT 取集群中位数而非 0**。否则新节点会被判定为"最快"
   瞬间吸走全部流量，即冷启动偏置。
9. **错误率用乘性惩罚而非加性因子**。加性因子会被"很空闲"这一项抵消，
   导致一个高错误率但空闲的节点仍被优先选择。
10. **只改 model 字段，其余原样透传**；上下文长度用估算而非真实分词——
    真实分词会给每个请求增加毫秒级开销，直接冲击"未命中网关开销 P50 ≤10ms"的指标。
11. **缓存默认保守**。任何无法确定是否安全的请求一律绕过缓存，而不是赌它安全。
    缓存的收益是可选的，但一次错误的缓存命中会直接输出错误答案。
12. **缓存键用确定性 JSON 结构而非手工拼接字符串**。手工拼接在字段含分隔符时
    会撞键（`tenant="a:b", model="c"` 与 `tenant="a", model="b:c"`），
    属于最难发现的一类缺陷。
13. **规范化只做安全的空白处理**。只去行尾空白，不合并行内空白、不折叠大小写——
    后两者会改变代码类问题的答案。缓存正确性优先于命中率。
14. **信号缺失用"无效位"表达而不是用 0**（P1 已述），缓存层同理：
    被门控拒绝的请求记 `BYPASS` 而非 `MISS`，避免污染命中率口径。
15. **合并调用的推理不被调用方超时中断**。若允许任意调用方中止 leader，
    并发越高、客户端超时越激进，合并反而越容易整体失败——收益会变成负的。
    代价是客户端提前断开时仍会跑完一次推理，这是为"结果可复用"付出的成本。
16. **leader 失败不广播给等待者**。一个偶发失败不应拖垮一整批合并请求；
    等待者收到失败后各自重试，把故障影响面限制在单次调用。
17. **回放形态服从客户端要什么，而不是缓存里存了什么**。同一个内容可能被
    非流式请求写入、被流式请求读出；若按条目形态回放，`stream=true` 的客户端
    会收到 `application/json` 的完整对象，SDK 按 SSE 解析时直接报错。
18. **前缀提取排除最后一条 user 消息**。前缀缓存的复用对象是"对话的历史部分"，
    而不是"当前这个问题"。若把最后一条 user 消息算进前缀，哈希几乎不可能与他人
    相同，亲和永远命中不了——表现为"实现了前缀亲和服务但收益为零"。
19. **极短 System Prompt 不建立亲和**。几乎所有请求都共享同一段短系统提示词，
    亲和会退化成"总是命中同一实例"，反而破坏负载均衡，而省下的 prefill 时间
    几乎为零。
20. **亲和目录在实例下线时被清除**。若不清除，亲和记录会把流量持续引向一个
    已经不可用的节点，直到 TTL 自然过期——这段时间里所有依赖亲和的路由决策
    都是错的。
21. **亲和记录的登记时机在推理成功之后**，而不是请求发出时。否则一次失败的
    推理也会留下记录，把后续请求引向一个其实没有该缓存的实例，比不做亲和更差。

## 路线图

| 阶段 | 内容 | 对应验收项 | 状态 |
|---|---|---|---|
| **P0** | OpenAI 兼容接入、SSE 透传、鉴权、错误码、结构化日志 | FR-01、FR-02、FR-07 | ✅ 已完成 |
| **P1** | 注册中心、健康探测、熔断状态机、负载采集、两阶段成本评分、决策日志 | FR-04~FR-06、FR-12 | ✅ 已完成 |
| **P2** | L1/L2 缓存、缓存键设计、SingleFlight、可缓存性门控、跨格式回放 | FR-08、FR-09 | ✅ 已完成 |
| **P3** | 前缀亲和目录、负载门控的亲和奖励、过期与下线清理 | FR-10 | ✅ 已完成；ECHO-32 语义缓存以可选 L3 接入，默认 shadow/关闭 |
| **P4** | Prometheus 指标、租户级限流、空闲租户回收、Grafana 看板 | FR-02、FR-13、NFR-07 | ✅ 已完成 |
| **P5** | 负载扫描、对照压测、消融、亲和、长测与 Locust 工具资产 | 测试与性能报告 | 工具已具备；本轮 C32 单组通过，其余范围分别验收 |
| **P6** | Docker 交付（含 Redis/Prometheus/Grafana + demo profile）、脱敏配置（D-05） | D-05 | ✅ 已完成 |

近期待验证工作：先基于现有数据诊断 guard 长期回退及 P50 退化人群，再据证据选择最小改进；后续分别验证较小节点速度差、多节点和真实模型场景。上述后续工作尚无新增验收结论。

## 已知限制

最新 C32 的中位数退化、guard 回退和未验证范围见首屏。以下还包含各历史版本的功能与真机记录，不能替代 DG22＋P 的当前性能验证：

1. **L2 的 Redis 驱动已接入并在真实 Redis 上验证**。跨副本共享、跨副本防击穿、
   分布式锁（token 校验的 Lua 释放）、命名空间隔离、前缀亲和目录跨副本共享都已实测通过。
   默认仍用内嵌实现以保证零依赖启动；多副本部署需显式切换 `cache.l2.driver: redis`，
   配置写了 redis 却连不上会**快速失败**而不是静默降级。
   当前共享同步是**全量拉取**，适合前缀数量在数千以内的场景；
   规模再上一个量级应改成按需拉取单个前缀（不影响目录本身，替换只在 SharedStore 实现内）。
2. **真机验证只到 1.5B 规模**。已在 llama.cpp + Qwen2.5-1.5B + RTX 4060 上跑通真机对照
   （同负载下 P99 TTFT 降低 39.6%），但赛题点名的 Qwen2.5-14B / DeepSeek-V3-33B
   需要更大显存，绝对数值必须重新标定。
3. **语义缓存（L3 / ECHO-32）已作为可选层接入，尚未形成赛场验收结论**。它仅在 L1/L2 精确未命中后运行，以模型/知识版本、租户、生成参数、证据与关键槽位约束“措辞不同但含义接近”的候选。默认关闭；先用 `shadow` 记录候选，达到独立问答集的精度门槛后才以 `enforce` 正式命中。Embedding、重排或向量库异常会直接回源。
4. **`-race` 在本机不可用**（mingw 8.1 过旧），单元测试的实际并发覆盖依赖
   Linux CI 补跑一次。
5. **真机数据只有 1.5B 规模**。旧的一轮对照（每面约 600 请求、两轮）曾报出
   P99 TTFT 降 65.8%/93.8%，但那组数据的受控条件有五处缺陷——两面请求序列不同
   （压测工具按当前时间重置种子）、每面开始前不重启引擎、基线出现 5 次失败与
   3 个未完成、只测单一速率、两面 TPOT 样本不可比（网关侧 285/599 有 TPOT，
   基线 598/599）。它只作为历史记录，不再作为依据。
   已用 `tests/p5-strict-campaign.ps1` 重做，结论见下一条。

6. **严格复测结论：旧数字在饱和区被复现，但它不是网关的普遍能力。**

   **协议**（逐条对应上面五处缺陷）：固定请求轨迹（两面共用同一份 JSONL，
   sha256 入档）／每面开始前重启 `llama.cpp` 并等 `/health` 就绪／每轮交替
   基线↔网关顺序／每个网关面前清空 L1+L2+亲和目录／零失败·零未完成·速率达标
   门控（不达标轮次作废）／TTFT 分「整体」与「同批未命中请求」两个口径／
   TPOT 只比较两面都拿到逐 Token 时序的**同一批索引**。轨迹模式见
   `tools/loadgen/trace.go`（`-trace-out` 生成、`-trace` 回放），
   逐请求配对与符号检验见 `tests/p5-strict-pairs.ps1`。

   | 相位 | 计划速率 | 输出上限 | 有效轮次 | 整体 TTFT P99 降幅（中位） | 同批未命中请求 P99 降幅（中位） | TPOT 降幅（中位） |
   |---|---|---|---|---|---|---|
   | ttft_2rps | 2 req/s | 32 Token | 2/3 | **90.4%** | **89.6%** | 19.2% |
   | ttft_1rps | 1 req/s | 32 Token | 3/3 | 18.1% | 4.6% | 12.7% |
   | ttft_0.5rps | 0.5 req/s | 32 Token | 3/3 | 29.3% | 12.6% | 10.4% |
   | tpot_256tok | 0.5 req/s | 256 Token | 2/3 | 73.5% | 82.5% | 39.5% |

   逐请求配对（同一 trace_index 的基线 vs 网关，精确二项符号检验）给出同样结论：
   在 2 req/s 下，同批未命中请求里有 80%~85% 的请求确实更快、中位差 71~73ms；
   降到 1 req/s 是 82%~91%、中位差 52~58ms；0.5 req/s 虽仍显著，但中位差只剩
   1.3~4.3ms——**统计显著不等于工程有用**。

   四条结论：

   1. **旧数字不是协议缺陷造成的假象，但只在饱和区成立。** 2 req/s 下严格复测
      得到 87.6% 与 93.2%（中位 90.4%），与旧的 65.8%/93.8% 同量级；
      可 1 req/s 掉到 18.1%，0.5 req/s 也只有 29.3%。
   2. **原因是供给速率正好骑在引擎容量拐点上。** 509 Token 提示词 + 32 Token 输出时
      单请求约 1.0~1.1s，`-c 4096` / `-np 4` 的容量约 2 req/s，与 2 req/s 的供给
      速率相等。基线因此长期排队（P99 1.7~3.5s），缓存砍掉约一半负载后排队消失。
   3. **「同批请求」口径把收益来源拆开了。** 两面都真正进入 GPU 的那批请求，在
      2 req/s 下仍有 89.6% 的 P99 改善（因为基线在排队）；降到 1 req/s 只剩 4.6%。
      也就是说：**未饱和时，网关的收益几乎全部来自命中请求本身（约 2ms 返回），
      而不是让引擎上的请求变快。**
   4. **TPOT 确实变快，但那是争用效应，不是解码加速。** 降幅随负载单调变化：
      0.5 req/s 为 10.4%、1 req/s 为 12.7%、2 req/s 为 19.2%、256 Token 高争用下
      39.5%。低争用下只有约 10%，达不到 ≥20% 的目标；要真正降 TPOT 仍需引擎侧
      手段（投机解码、量化核、引擎参数）或异构多实例 + TPOT 感知路由。

   门控作废了 2 个轮次（一个因重复请求命中率 93.7%、一个因基线失败 1 次），
   均未计入上表。**遗留问题**：前者的缓存状态异常尚未定根因——4 分钟 TTL 实测
   探针（`tests/p5-cache-ttl-probe.ps1`）显示 L1 有效期 ≥240s（配置 300s），
   因此不是"实际 TTL 比配置短"；新版脚本已加入 L1/L2 分层统计，可在复现时自动定位。

   真机只有一个推理实例，因此**动态路由与前缀亲和的收益在真机上仍未被验证**——
   上表全部收益来自「响应缓存 + 由此减轻的引擎负载」这一条路径。
   决赛要求的"指定集群 / 32K 上下文 / Qwen2.5-14B 或 33B 级模型"需要更大显存
   （14B INT4 约 24GB、33B 级稠密模型 INT4 约 48GB），绝对数值必须在那种规格上重新标定。
   本文档其余各节的性能数字均为 **Mock 仿真**结果，与真机数据不可混用。

   另有两点在复测中核实的细节：
   **旧数据的"新请求"全部走的是 BYPASS 而不是 MISS**——压测工具用
   `time.Now().UnixNano()`（19 位数字）做新请求唯一后缀，恰好命中缓存策略的
   银行卡号规则 `\b\d{16,19}\b`，284 条新请求全被判为"敏感内容、禁止缓存"。
   方向不变，但成因是敏感规则误判而非"内容唯一"的设计，规则一改实验形态就会
   无声变化；轨迹模式改用 8 位十六进制标签后，实测新请求已全部回到 MISS 路径。
   另外 `-c 4096` 配 `-np 4` 只有 1024 Token/槽，509 Token 提示词 + 256 Token 输出
   几乎占满单槽上下文，256 Token 相位下基线 P50 高达 36~44 秒、派发迟到达 11~34 秒，
   说明该引擎参数在高输出长度下容量不足。

## P0 闭环硬化：真实指标 → 准入控制 → 路由决策

评审指出网关缺的不是功能数量，而是"真实指标 → 准入控制 → 路由决策 → 结果反馈"
这个闭环。本轮按 P0 清单逐条修复，每条都有对应的回归测试。

### 1. 真实后端指标可用（可选 adapter + 字段级有效位）

**问题**：采集器只认 vLLM 的指标名，而真机 llama.cpp 的 `/metrics` 返回 501
（llama-server 默认**不启用**指标端点，实测其 `--help` 明确写着
`--metrics enable prometheus compatible metrics endpoint (default: disabled)`），
于是 GPU、运行数、队列深度三路信号全部不可用，智能路由退化成盲选。

**修复**：
`internal/collector/adapter.go` 新增 `MetricsAdapter` 接口与三个实现
（`VLLMAdapter` / `LlamaCppAdapter` / `NVMLSidecarAdapter`），
按实例通过 `metrics_adapter` 配置选择，`auto` 按指标前缀自动识别。
llama.cpp 的指标名（实测自 `--metrics`）：`llamacpp:requests_processing`、
`llamacpp:requests_deferred`、`llamacpp:prompt_tokens_seconds`、
`llamacpp:predicted_tokens_seconds`、`llamacpp:prompt_tokens_cached_total`。

`registry.BackendMetrics` 的每个字段都是 `Optional[T]`（值 + 有效位）。
**修复的关键缺陷**：`UpdateMetrics` 原本无条件把运行数与队列标记为有效，
哪怕一个都没解析出来——"未知"被当成"0 且有效"，调度器会把指标端点坏掉的
忙碌节点看成完全空闲。

**真机实测（llama.cpp + RTX 4060，`--metrics` 启动）**：

| 字段 | 值 | 有效 |
|---|---|---|
| GPU 利用率 | — | **否**（llama.cpp 不提供，需 NVML sidecar） |
| 运行数 / 排队数 | 0 / 0 | 是 / 是 |
| prefill / decode 吞吐 | 有 | 是 / 是 |
| 前缀缓存命中 token 数 | 64 | 是 |

即 llama.cpp 实际暴露的 5 个字段全部有效；GPU 保持"未知"而不是 0。
字段级有效率的天花板因此是 5/6，要突破它必须补 NVML sidecar——
这一点写进配置注释，而不是笼统宣称"指标全部可用"。
采集失败时保留旧值、有效位转 false、置信度减半（`metrics_confidence` 可见）。

### 2. 派发预留的生命周期（准入租约）

**问题**：`hardFilter` 与主评分只用裸的 `Signals.Concurrency`，预留只进了前缀亲和门控；
而预留本身又一直持有到请求结束，于是同一个请求被算两遍
（`真实在途 + 预留 = 2`）——并发上限为 N 的实例实际只能容纳 N/2。

**修复**：`Pick` 返回 `*Lease`，生命周期是
`Pick → defer lease.Cancel() → inst.OnRequestStart() → lease.Commit()`。
`Commit` 在真实在途计数生效的同一时刻交出预留；`Cancel` 覆盖所有提前返回路径。
`hardFilter` 与 `score` 统一改用 `effectiveInflight`。

**进一步发现（由"100 个 goroutine 并发 Pick"的测试逼出来）**：
仅把预留计入判断还不够——"检查"与"占名额"之间存在窗口，
一批并发决策会同时通过检查再一起预留（实测并发峰值冲到上限的 1.25~1.6 倍）。
因此新增 `tryReserve`：把上限判断与占名额合成**一个原子步骤**，
按成本从低到高依次尝试，失败则退到次优候选。
修复后 100 并发下各实例峰值严格等于上限。

### 3. 上下文评分方向

**问题**：`ratio := needTokens / MaxCtx` 直接当成本，而成本越小越优先，
于是 4K 请求会优先选 32K 实例——与注释里"避免长上下文实例被小请求占满"
的目标**正好相反**。

**修复**：改为带安全余量的最佳适配，
`required = 输入 + 安全余量(默认128)`，
`cost = 0.7*(1-ratio) + 0.3*clamp01((ratio-0.8)/0.1)²`，
`ratio > 0.90` 由硬过滤拦截。该形状是"甜点在中段"：半空浪费、逼近上限有风险。
配套发现：容量此前只能按**模型**配置，所有实例共用一个 `MaxContext`，
最佳适配没有可比较的对象；因此新增实例级 `max_context` 覆盖，
并修掉 `registry.New` 里那份重复的构造代码（它绕过了实例级容量）。

### 4. 缓存 leader 的提前返回（等待者挂死）

**问题**：拿到 `joinHandle` 后，请求路径上还有选点失败、请求体改写失败等
提前返回分支，它们不调用 `Fail`，合并进来的等待者只能一直阻塞到超时。

**修复**：拿到 handle 后立即 `defer joinHandle.Fail(errJoinAborted)`；
`Complete`/`Fail` 的幂等改用 `atomic.Bool` 的 CAS——原来的
"检查后置位"是普通 bool，两个调用方可以同时通过检查并**都去 close
同一个 channel**，Go 会直接 panic（close of closed channel），
而加了兜底 Fail 之后这种并发是必然出现的。
四类提前返回（选点失败 / 改写失败 / 上游 4xx / 流中断）各有测试，
断言等待者被及时释放且不跟随 leader 的错误。

### 5. 租户身份不可伪造

**问题**：`tenantFromRequest` 把 `X-Tenant-Id` 放在第一优先级且不校验来源，
任何持有合法密钥的调用方都能改租户——缓存隔离与租户限流同时失效。

**修复**：新增 `Principal{TenantID, KeyID, Source}`，租户由**鉴权结果**派生：
配置映射 `auth.key_tenants` 优先；只有当请求来自 `auth.trusted_proxies`
（支持 CIDR）时才采信 `X-Tenant-Id`；否则由密钥哈希派生。
`principalFromRequest` 的 `Source` 字段写明租户标识的来源，便于排障。
未配置可信代理时一律不采信请求头——默认安全的失效方向是"忽略"，不是"放行"。

### 6. 跨节点一次重试

**问题**：`metrics.RecordRetry` 早已定义却从未接入请求链路——单实例的偶发失败
（进程重启、连接重置、瞬时 503）直接被当成客户端可见的失败返回，
而另一个实例其实完全健康。

**修复**（`internal/api/retry.go`）：重试是**放大器**，能救回偶发失败，
也能把局部故障放大成全局故障，因此规则收得很紧，每条都有明确理由：

- **最多一次**：第二次的边际收益极低，放大风险却成倍。
- **排除已失败的实例**（`PickExcluding`）：在同一个坏节点上重试只是把延迟翻倍。
- **只重试网络错误、502/503/504**：这几种情况下后端要么没接到请求，
  要么明确表示自己此刻不可用。**500 刻意不重试**——它是"请求被处理了但出错了"，
  重放可能产生副作用（对带工具调用的请求尤其如此）。
- **4xx 不重试**：请求本身有问题，换节点结果一样。
- **客户端已取消不重试**：客户端已经走了，重试只是白烧一次推理。
- **流式首字节之后禁止重试**：重试的边界划在"发出请求 → 收到响应头/状态码"
  这一段，此时还没有任何字节写给客户端。一旦开始回放，重发会造成内容重复，
  比失败更糟。
- **全局预算**：令牌桶，速率 5%（`retry.budget_ratio`）、桶容量 5。
  用令牌桶而不是硬比例，是因为硬比例在低流量下长期不足 1 个令牌，
  会退化成"永远不许重试"——而低流量时重试的收益恰恰最确定。
- **首次失败必须正常释放在途与预留**：失败的尝试当场调用
  `finishRequestWithElapsed(..., failed=true)`，既释放在途计数，
  也投出熔断票——否则一个持续失败的节点会因为在"重试成功"的请求里
  从不被记账而长期保持健康假象。

**验收实测**（`tests/p5-retry-acceptance.ps1`，两个 Mock 后端，
只用 `errorStatus=503` 给 mock-a 注入 10% 失败，两面共用同一份固定轨迹）：

| 面 | 总请求 | 成功 | 失败 | 成功率 | P99 |
|---|---|---|---|---|---|
| 无重试基线（直连轮询） | 1200 | 1133 | 67 | **94.42%** | 31.6ms |
| 网关（动态调度 + 重试） | 1200 | 1200 | 0 | **100.00%** | 16.9ms |
| 无重试基线（第二轮） | 1200 | 1135 | 65 | **94.58%** | 28.6ms |
| 网关（第二轮） | 1200 | 1200 | 0 | **100.00%** | 16.6ms |

重试 41 次、全部救回，占请求量 **1.7%**（2400 个网关请求），在 5% 预算内 ✓。

两个值得记下的细节：
**其一**，失败注入量（10% × 一半流量 = 5%）与 5% 预算**恰好相等**，
说明这组参数下预算刚好够用、没有余量——要留余量就得调低注入率或调高
`budget_ratio`，这一点写进脚本参数注释而不是留给读者猜。
**其二**，网关的 41 次重试对应约 410 个落在 mock-a 上的请求，
即动态调度本身已经把大部分流量从故障节点引开了（它的错误率与 EWMA
会推高其成本分），重试只负责兜住剩下的部分。**两个机制是叠加的**，
不能把 100% 的成功率全部归功于重试。

### P0 完成情况

六项全部完成，`go vet ./...` 干净、全部单元测试通过：

| 项 | 关键修复 | 回归测试 |
|---|---|---|
| 1 真实指标 | adapter 抽象 + Optional 有效位，未知不再当 0 | `adapter_test.go`、`metrics_optional_test.go` |
| 2 预留租约 | Lease 生命周期 + 原子准入（`tryReserve`） | `lease_context_test.go`（含 100 并发不超限） |
| 3 上下文评分 | 带安全余量的最佳适配 + 实例级 `max_context` | `lease_context_test.go` |
| 4 跨节点重试 | 六条规则 + 令牌桶预算；实测 94.58% → 100% | `retry_test.go` + `p5-retry-acceptance.ps1` |
| 5 leader 兜底 | `defer joinHandle.Fail` + CAS 幂等 | `join_lifecycle_test.go`（四类提前返回） |
| 6 租户身份 | `Principal` 由鉴权结果派生 | `principal_test.go` |

**仍未验证的**：真机只有一个推理实例，因此**动态路由与跨节点重试的真实收益
在真机上依然无法验证**——上面第 4 项的 100% 成功率来自两个 Mock 后端。
多节点选路能力需要至少两个真实实例才能论证。

**P0 硬化阶段提出的后续方向（历史清单）**：预计等待时间调度、缓存按字节限容、Redis 快速失败与熔断、
前缀命中的真实校准、自适应 TTL、RuntimeSnapshot 原子热更新、ECHO-32 的独立精度与净收益验收。
该清单不作为当前全部事项均未开始的声明；最新受测候选、完成范围和待验证项见首屏。


## 环境要求

- **Go 1.27+**（`go.mod` 只钉到次版本 `1.27`，任意 1.27.x 都可编译）
- 无其他强制依赖：不需要 Docker、不需要 Redis、不需要向量数据库
- 可选：Redis（P2 起的分布式缓存）、Python 3.10+（压测与契约测试）
- 路径：脚本默认从自身位置推导项目根；需要覆盖时再设置绝对的 `MAAS_GATEWAY_PROJECT_ROOT`，详见上文「跨设备路径规则」
