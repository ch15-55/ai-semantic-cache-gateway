# 当前源码、真值对照与长测成果

日期：2026-11-16。范围：L3 完整检索、评分完整性、有限答案等价、独立真值 Mock 及已完成的 AIPerf 实验。

**C64 本轮 10 分钟点估计达到 TTFT P99 降低 40% / 全请求平均 TPOT 降低 30%：实际降低 49.64% / 57.73%。正式跨轮验收与真实生成模型性能仍未验证。**

[完整长测报告](evidence/routecache-l3-fast-design-20261116-01/long-round-06/report.md) · [HTML](evidence/routecache-l3-fast-design-20261116-01/long-round-06/index.html) · [指标 CSV](evidence/routecache-l3-fast-design-20261116-01/long-round-06/metrics.csv) · [逐分钟 CSV](evidence/routecache-l3-fast-design-20261116-01/long-round-06/minute-metrics.csv)

## 已实现源码

- M0/M8/M11/M12：显式完整 L3 判定；前台不使用性能截止，工作流和依赖并发仍有界，取消、故障超时和生命周期围栏保留。默认 complete_lookup=false。
- M8：确定性候选排序、重排分数完整性验证、共享检索/重排；有限答案等价不放宽 0.92 分数门与 0.08 分差门，不把语义相似或 REPEAT 标签当作真值。
- M13：可选完整请求答案 fixture；独立配置事实和整数计算核对，缺失答案按显式策略处理，原回显模式保留。
- 同步 11 月 15 日已封存的回源 TTFT 口径、重试工作归属、缓存成本与生命周期修正、测试及接口文档。
- [配置样例](../../../config/config.l3-complete.example.yaml)只是可移植功能入口，参数不等同于长测冻结配置；实际长测配置见证据目录。

## 最新长测

AIPerf 0.13.0；16/32/64/128/256 并发，直连 RR 与完整网关各 600 秒；50% REPEAT / 50% NEW 交替派发，每组新缓存和 4 条种子预热。主测 198104 个请求，另有 40 个预热。所有 HTTP/SSE 错误、错误答案、错误复用和 NEW 复用均为 0。75 个自有进程退出、端口释放。

TPOT 单位是 ms/Mock 输出工作单位，均值包含缓存回放零值；回源 TPOT 单列。输出为 128 个模拟单位、16 个内容事件，短答案右侧补空格。L2 使用 memory；生成端是 Mock，GPU 仅服务 embedding/reranker。

| 并发 | 全开 TPOT 平均/P99 | 全开 TTFT P99 | 全开 RPS | 正确命中率 全部/REPEAT | TTFT P99降低 | TPOT平均降低 |
|---:|---:|---:|---:|---:|---:|---:|
| 16 | 5.20/13.57 | 380.09 | 19.91 | 47.53%/95.06% | -0.88% | 51.36% |
| 32 | 5.90/15.63 | 399.51 | 35.61 | 48.29%/96.58% | 6.99% | 56.31% |
| 64 | 9.06/24.59 | 522.44 | 47.99 | 48.45%/96.91% | 49.64% | 57.73% |
| 128 | 15.57/43.36 | 1445.38 | 50.07 | 48.29%/96.58% | 34.71% | 50.43% |
| 256 | 20.34/53.26 | 2224.47 | 70.27 | 48.36%/96.73% | -0.50% | 51.40% |

C64 是本轮唯一达到 40/30 的档位。C256 吞吐最高，但 TTFT P99 增加约 0.50%，TPOT P99 基本未改善；不能只报平均 TPOT 的缓存收益。

## 历轮记录

各轮负载、候选和时长独立，不能把百分比相加，不能把真值 Mock 的变化归因于网关算法单项。旧回显 Mock 的独立语义正确性不合格；真值短测中 v3/v4 的 REPEAT 命中率均约 85%，大幅变化主要与答案 fixture 修正有关。

- [完整检索 v1](evidence/routecache-l3-fast-design-20261116-01/report.md)
- [有界工作流 v2](evidence/routecache-l3-fast-design-20261116-01/report-v2.md)
- [评分完整性 v3](evidence/routecache-l3-fast-design-20261116-01/scoring-round-03/report.md)
- [有限答案等价 v4](evidence/routecache-l3-fast-design-20261116-01/scoring-round-04/report.md)
- [独立真值对照](evidence/routecache-l3-fast-design-20261116-01/truth-round-05/report.md)
- [五档并发长测](evidence/routecache-l3-fast-design-20261116-01/long-round-06/report.md)
- [11 月 15 日 72 组主测＋4 组诊断](evidence/routecache-rigorous-vector16-20261115-01/index.md)

## 保留的失败与限制

- v4 的 M16 全开功能入口历史结果为 9/10；隔离关闭缓存与前缀亲和后的原 P1 通过，不能追认原组合通过。
- truth01 在首组 1210 请求后因身份关联问题停止；失败证据保留。修复独立审计后另立 truth02，不覆盖旧数据。
- truth02 补充 36 项控制分别验证三版本，共 108 响应正确；两种网关的 4 个额外正向改写均 0/4 命中，业务泛化不能由主负载高命中率推出。
- 长测每档仅一对窗口；没有跨轮置信区间，不代表真实生成模型或两张 GPU 的性能。race 与完整新 HTTP/SDK 矩阵未由本次发布追加证明。
- [发布检查](publication-validation.json)与历史压测各自记录，不把构建或单测通过冒充性能验收。

## 证据、复核与后续设计

- [源码与二进制身份](source-identity.json) · [文件及原始 SHA 索引](evidence-index.json)。证据副本移除了个人路径和凭据，原始哈希与发布副本哈希分别记录。
- 原始逐请求大文件、模型权重、可执行文件及压缩源码不入 Git；本地冻结材料原样保留。`${ARTIFACT_ROOT}` 表示外部证据根，`${EXTERNAL_RUNTIME}` 表示另行提供的运行时。
- `harness/` 保存历史实验脚本的文本审阅副本（`.py.txt`/`.go.txt`），便于复核计量逻辑；依赖原始数据、运行时及父级控制器，不能作为开箱即用的启动器。
- [256 并发瓶颈与后续思路](next-design.md)仅为待评审设计，本次未实现或启用。
