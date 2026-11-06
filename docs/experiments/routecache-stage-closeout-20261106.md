# RouteCache 本阶段交付收尾

日期：2026-11-06（Asia/Shanghai）。版本：阶段收尾文档v1。作者角色：交付证据整理。状态：用户授权文档发布；复用既有验收证据，本次无新实验或性能验收。默认基线继续B24。

## 已验证成果与已知退化

性能来自一次固定Mock、原生C32的直连D→DG22＋P全缓存G对照。D不经过网关，G连接同配置的快慢两台Mock；这些改善不是相对B24，也不是online_epochs的性能数据。

| 指标 | 直连D | DG22＋P全缓存G | G相对本次D |
|---|---:|---:|---|
| TTFT P99，ms | 990.860688 | 499.496855 | 降低49.59% |
| 全请求平均TPOT，ms/Mock工作单位 | 21.378967 | 13.056022 | 降低38.93% |
| 成功RPS，请求/s | 19.615442 | 33.298011 | 提高69.75% |
| TTFT P50，ms | 245.786000 | 320.528350 | **退化30.41%** |
| 全请求TPOT P50，ms/Mock工作单位 | 12.333480 | 13.607784 | **退化10.33%** |

原生AIPerf0.13.0，C32、4workers、2结果处理进程，每臂发压600秒。快节点基础prefill/TPOT为120ms/8ms，慢节点240ms/16ms。D完成11807/11807、G完成20028/20028；原组错误/超时/取消/观测器失败均为0。整体成功RPS沿用原生benchmark_duration分母D601.900545024秒、G601.457988352秒，不以600秒替换。

TPOT按每请求首末非空正文接收间隔除以服务端声明Mock工作单位数N−1，再对全部请求取算术均值；包含HIT单帧回放零值。工作单位不是模型tokenizer词元，零值不表示真实模型生成耗时为零。G有3746次正确HIT且实际零回源、16282次MISS。两臂消费同序输入的不同长度前缀，整臂差值不是相同请求配对的因果效果，也不能全归因于某一个模块。

guard实际改派逐分钟为711、22、之后全0，第3—10分钟MISS因预测支持条件不足回退；不能声称预测规则全程有效。跨轮及顺序稳定性、真实模型、C64和大量节点验证尚未完成。此处保留原D→G结果的适用范围，不重新认证更广目标。

公开证据：[C32结果](../../deliverables/routecache-c32-toolchain-fixed-20261106/RESULT.md)、[完整指标CSV](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/all-native-metrics.csv)、[分组及逐分钟报告](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/REPORT.md)、[原验收回执](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/acceptance-result.json)。

## 源码、二进制与配置对应

| 身份 | 对应关系 |
|---|---|
| B24 | 现有默认源码基线，本轮仅改文档，未替换默认实现 |
| C32受测G | 历史DG22源码快照＋P两文件overlay；不是当前默认B24构建，也不是online_epochs |
| 源码基础提交 | `2c4bdebb1a6efdbe46070e05ae35f86b4d6475ac`，还须核对冻结133项源码及未提交diff、P overlay；单个Git提交号不足以还原受测身份 |
| 受测gateway-P.exe | 31807488字节，SHA256 `2721b8a0a4cd51402139a3f15e0ee435af7f9513516ce1689dece36abadebe9d`，二进制未随本次文档提交上传 |
| 现场G配置 | SHA256 `c9ba4be5b003da28375b29cb8bfd49e543c19764feaadb3fb17ff4e166e7c129`，私有配置内容不发布 |
| 脱敏规范化配置 | SHA256 `a89bdf950543b85c0f7e954acda2fbf4dbabe0506b3c94acbbbc28381becd92a`，与现场原始配置的字节SHA分开保留 |

[C30源码身份](../../deliverables/routecache-c30-20261106/source-identities.json)及[B24→DG22](../../deliverables/routecache-c30-20261106/variants/B24-to-DG22.patch)、[DG22→P](../../deliverables/routecache-c30-20261106/variants/DG22-to-parser-P.patch)是既有候选源码复核入口；C30指标仍属于原C30协议，不能代替C32成绩。[C32冻结计划](../../deliverables/routecache-c32-toolchain-fixed-20261106/runner-src/plan.json)及[报告来源绑定](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/source-bindings.json)对应C32工具链、配置和成绩。公开C32包不是完整网关源码树，也不是可直接派发的现场身份清单。

## 未验证候选与停止原因

| 对象 | 保留状态 | 证据边界 |
|---|---|---|
| online_epochs | **UNVERIFIED，不合入默认版** | 真实专项失败，未形成候选相对当前网关的有效ABBA配对；性能结论INCONCLUSIVE |
| 唯一真实Qdrant专项 | **FAIL** | 固定101次HTTP中实际30次均200；只完成2/8epoch，最终11次读回未执行。own-inventory poll8三次完整字段均null，约1.125秒时次数耗尽，非45秒耗尽 |
| 活跃期容量 | **UNKNOWN / 未建立合规** | partial allocated为254537608、278765616、269529416字节，后两项数值超过256MiB；非原子部分贡献不能重建同时刻完整库存或连续峰值，不可拿较早完整样本抵消 |
| 原停止链 | **旧缺陷保留** | 后台两份全范围扫描缺取消信号，原关闭延后。原时间线及失败证据不改写 |
| 独立停止控制修订 | **仅离线13/13 PASS，未部署** | 三轮开发回执分别11/12、12/12、13/13，首轮夹具超时FAIL保留。共享取消/首错/先关闭后等待/共同40秒清理仅经假Runtime、假collector及受控事件验证；同步OS调用不承诺立即中断，真实停止时延NOT_RUN |
| 后续执行 | **NO_GO** | 停止控制修复未解决连续变化下完整取样与容量验收；当前没有同时处理两者的已验证方案 |

状态摘录与原回执SHA见[阶段证据索引](routecache-stage-closeout-20261106/evidence-index.json)。这些是来源明确的整理摘要，不伪装成新真实验收；详细原专项、原快照、控制补丁和完整测试材料仍为本地材料，未随本次提交公开。旧失败A1不与新臂拼接，旧失败费用不退还。

## 复核与复现入口

1. 从[C32交付入口](../../deliverables/routecache-c32-toolchain-fixed-20261106/README.md)、[发布manifest](../../deliverables/routecache-c32-toolchain-fixed-20261106/manifest.json)及[原指标索引](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/native-metric-index.json)读取已公开报告、指标和发布SHA；原始SHA与发布视图SHA有明确区分。
2. 从[C30复现入口](../../deliverables/routecache-c30-20261106/README.md)核对B24→DG22→P的历史源码身份及补丁。该入口保留原协议，不代表本轮重新构建、测试或启动服务。
3. [本地材料索引](routecache-stage-closeout-20261106/local-materials.json)列出逻辑路径、字节数、SHA及LOCAL_ONLY状态。`EVIDENCE_ROOT`指受控原实验根；实际本机根路径与完整绝对定位另保存在本地收尾回执，`WORKSPACE_PARENT`及`EXTERNAL_ASSET`需持有对应原始材料。仓内可访问的报告和指标不能代替未公开的原始日志、输入、环境、可执行文件及现场配置；仅克隆仓库不足以重跑原实验。

本次不执行上述重建或复现实验。23份已有gzip及恢复映射继续保留；被移除的旧源路径需显式恢复才能读取，恢复禁止覆盖已有文件。索引中的SHA复核不等于本轮解压、恢复或新增归档。

## 账本与本次交付范围

累计64912/86400秒，未预留5848秒，保护14640秒、C64预留1000秒不变。本轮新增计费0秒、预留0秒，旧专项失败250秒保留。该账本是当前阶段口径；旧C32报告中61562秒属于当时历史快照，未覆盖或改写。

本次只提交README、阶段总结和小型证据索引；没有提交online_epochs源码、停止控制补丁或原始大日志。没有运行新测试/压测或启动Qdrant、Mock、网关、AIPerf，没有操作MC、其他任务或部署。仅做文档静态结构、相对链接、差分、身份和远端提交核验。

结论：**本阶段交付收尾**。保留已有验证版本及B24；所有目标并未全部完成，到此停止，不追加实验。
