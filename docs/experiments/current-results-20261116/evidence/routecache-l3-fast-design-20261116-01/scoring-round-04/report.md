# 可验证答案等价优化（v4）

本轮完成M8答案比较优化。可以独立证明的等价答案不再互相压低分差；配置事实未知和Mock正文差异仍保留MISS。原答案字节、.92/.08、输入集、后端参数、候选数和资源配置均保留。

## 实现与反例验证

- 完全相同的解码正文允许合法JSON转义差异；拒绝未配对UTF-16 surrogate造成的有损相等，保留所有非正文语义字段。
- 当前查询和两个源任务均完整、无历史/证据、七围栏相同，且既有矩形求值器独立验证数值、维度、输出单位与格式后，才合并数学上相同的答案。未知问题和Mock回显不进入该路径。
- 普通查询、reuse enforce和审计共用比较器。首条答案解析结果在请求内复用；无新增依赖RPC。真实第三答案与未评分候选的保守竞争上界仍保留。
- 旧实现baseline-02在实际M8 lookup把12平方厘米与面积为12.0平方厘米判为low_margin，差距约0.000000456；修后该例HIT，13平方厘米、错误维度及Mock回显仍MISS。baseline-01是测试问题未被完整语法识别，focused-01是清理未用import前的编译错误，均保留且不当作产品缺陷。
- 40组独立整数乘积等价答案及40组错误值、22项边界、8项Unicode/实际正文差异、5项真实lookup场景通过；另验证绝对分数/目标门、真实第三竞争者和未评分上界。

## 同批C64 AIPerf

| 模式 | 请求数 | TTFT P99 ms | 平均TPOT ms | RPS | REPEAT命中 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 直连RR | 1208 | 1039.67 | 21.25 | 19.02 | 0/604 (0.00%) |
| 网关v4＋完整GPU | 1686 | 538.83 | 15.80 | 27.29 | 175/843 (20.76%) |

相对同批基线：P99降低48.17%，TPOT降低25.66%。40/30点估计=False，REPEAT至少1/3点估计=False；正式验收仍为false。

REPEAT拒绝/接受原因：`{"accepted": 175, "target_mismatch": 40, "low_score": 120, "missing_slot": 6, "low_margin": 495, "slot_conflict": 7}`；完整判定：`{"True": 843}`。

计量请求2894，错误0、NEW复用0、缓存命中提前启动上游0。8条预热不计入分母。固定生成Mock，真实GPU只用于embedding/reranker；TPOT含缓存回放零值，单位ms/模拟输出单位。单组AB不证明跨轮稳定收益，也不把本轮与历史基线拼接。

## 当前限制与下一步

本轮证明路径没有把Mock提示词回显当作真实答案等价，因此不能期待它自动消除原负载的大量low_margin。当前任务已经有稳定第一名，剩下的主要缺口是候选答案是否真的表达同一事实，以及独立业务真值。

已从本次冻结配置及实际Qdrant集合提取下一版语义测试的真值候选：L2 TTL为1800秒，向量为512维，rerank shortlist为2条，L1容量为10000条。它们只用于评测来源绑定，不进入生产检索或放行规则，也没有改变本轮Mock或把旧缓存答案改写成这些值。L2本轮是memory驱动，题目中的跨实例共享措辞不证明已部署分布式缓存。

进一步提高这类配置问答的可验证命中，需要具有来源绑定的真实答案或独立语义测试fixture；单凭现有Mock回显，不能证明哪些不同正文应当合并。当前四类配置问题仍不走有限矩形证明。

## 工程与交接

`go test ./...`、`go build ./...`、新二进制构建、结构检查、`git diff --check`通过。本机race未运行。新增行为由M8实际lookup与反例测试验证，C64另外使用真实embedding/reranker/Qdrant。

M16状态：`FULL_SUITE_9_OF_10; ISOLATED_ROUTING_PASS; FULL_SUITE_FAILURE_RETAINED`。完整功能入口首跑9/10通过；P1后两阶段40个请求被缓存返回，backend为空，测试记录unknown，无法形成调度对比。原失败日志和退出码1保留。仅在单独自有fixture关闭响应缓存与前缀亲和后，原P1脚本和原断言通过；这不等于原全开组合完整回归通过。该测试装配问题仍须由M16负责人收口，本轮未改测试脚本、生产鉴权、缓存默认或调度实现。

封存源码1444文件，二进制SHA256：`a5b6a81cd804ef36b817cbe6f4969d1110bff5135236ede28715f8f10660f731`。相对v3只变更M8及其接口说明：
- `docs/interfaces/cache.md`
- `internal/cache/semantic.go`
- `internal/cache/semantic_answer_equivalence.go`
- `internal/cache/semantic_answer_equivalence_test.go`
- `internal/cache/semantic_margin_audit.go`
- `internal/cache/semantic_ranking.go`
- `internal/cache/semantic_reuse_shadow.go`

- [机器可读结果](results.json)
- [配置真值候选与边界](configuration-truth-candidate.json)
- [独立M16收据与原失败](../validation-records/equivalence-v4-m16/validation.json)
- [隔离P1复验](../validation-records/equivalence-v4-p1-isolated/validation.json)
- [待用户选择的新语义对照方案](truth-fixture-proposal.md)
- [v3结果](../scoring-round-03/report.md)
- [v2结果](../report-v2.md)
- [v1结果](../report.md)
