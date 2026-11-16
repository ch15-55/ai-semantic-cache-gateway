# L3 有界完整判定 v2

已接纳的完整查询在有限资源内等待，不再因模型槽满或 2ms 性能等待截止提前退出。实际模型和向量并发仍为16，完整调用上限显式设64；过载、父取消、依赖故障仍单独记录。

## 本批 C64 AIPerf 结果

| 模式 | 请求 | TTFT P99 ms | 全请求 TPOT ms | 回源 TPOT ms | RPS | REPEAT 命中 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 本批直连 RR 基线 | 1209 | 1048.76 | 21.20 | 21.20 | 19.07 | 0/604 (0.00%) |
| 有界完整判定 GPU v2 | 1692 | 539.54 | 15.73 | 17.58 | 27.22 | 178/846 (21.04%) |

相对本批直连基线：TTFT P99 降低 **48.55%**，TPOT 降低 **25.80%**。40/30 点估计：未满足。

REPEAT 完整判定计数：`{"True": 846}`；原因计数：`{"accepted": 178, "target_mismatch": 45, "low_score": 126, "low_margin": 484, "missing_slot": 6, "no_key_overlap": 2, "slot_conflict": 5}`。

REPEAT 查询平均 13.59ms，P95 13ms，P99 213ms。命中提前启动上游 0 次。

合计 2901 个计量请求，8个预热请求排除。HTTP/SSE错误0、NEW复用0，自有进程无强杀关闭，运行结束端口已释放。源码1438文件及冻结清单离线验证通过。

## 工程验证与使用

v2 完整模式窄测通过（5.217秒），`go test ./... -count=1 -timeout 5m` 通过（48.740秒）；全仓构建、独立v2二进制构建、结构检查及diff检查通过。新增回归覆盖容量、长槽等待、共享等待者、父取消和真实Reset读门。首次小数容量解析失败已修复，原日志保留；本机race不可用，未宣称通过。

[v2实现交接与具体代码行](validation-records/l3-complete-v2-handoff.md)、[逐项验证收据](validation-records/l3-complete-v2-validation.json)。原共享工作树未修改；本轮候选未合并或部署。

激活 `cache.l3.complete_lookup: true` 和 `cache.l3.complete_lookup_max_workflows: 64`，使用同版本 CUDA llama.cpp 运行原 embedding/reranker 权重。实际工作槽与完整调用容量分别管理，不能把64误称为64个GPU执行槽。默认模式仍保留原行为。

仍是固定生成 Mock，每臂单个60秒闭环窗口。TPOT含缓存回放零值，单位ms/模拟输出单位；独立事实质量与真实双卡模型部署未验收。所有来源、评分阈值和原负载保持；没有用S1–S4标签替代产品语义核对。

当前TPOT距本批目标 14.84ms 仍差 0.89ms。主要拒绝项为low_margin 484次；当前代码已排除可识别的同答案重复项，但本窗口没有逐候选身份轨迹。后续应补候选来源/正文/身份核验，不能直接降低margin或删除真实竞争答案。

[第一轮 CPU/GPU 对照](report.md)保留原结果；没有把不同轮次的基线、最优指标拼接成达标成绩。第一轮候选冲突诊断见 [只读证据](validation-records/lfc01-readonly-diagnosis.md)。

二进制 SHA256：`f05b04359c9b3afac3309479e467f089138617ebcbe0fa314c94939594dc2214`。

- [机器可读结果](results-v2.json)
- [源码封存](source-seal-02/receipt.json)
- [配置样例](../../../../../config/config.l3-complete.example.yaml)
- 原始实验：`${ARTIFACT_ROOT}/rc4030-perf/lfc02`
