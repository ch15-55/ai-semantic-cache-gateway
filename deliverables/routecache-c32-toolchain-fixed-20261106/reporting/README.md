# C32 修复版离线报告

仅读取已闭合窗口，不启动服务、不改写原始结果或失败收据。默认依赖根为本文件上两级，`--run-root` 用于显式核对；campaign 和输出目录均由命令指定。

```powershell
python -B report.py --campaign <实验根>/l32fx --all --out <本目录>/results
python -B display_native.py --summary <本目录>/results/SUMMARY.json
python -B test_offline.py -v
```

`report.py` 验证全量 HTTP/SSE、UUID、辅助结束标记、所有处理进程 closed/accepted、记录/字节计数、registry、每个实际原生子进程的 observer 路径/SHA/配置身份、4 workers/2 processors、原生输入、冻结二进制、双节点停止前排空、初始化请求、HIT 内容安全及零回源、MISS 实际节点和资源门。

所有实际文本/JSON/JSONL/日志、初始化 SSE 和 Qdrant 载荷页读取均检查 gzip 魔数，普通文件名或 `.gz` 均可。存在普通及归档双份时拒绝歧义，不解压复制历史数据。支持闭合归档后 `.jsonl.gz` 辅助记录、资源与库存文件。

产物包括 SUMMARY.json、逐臂 JSON、REPORT.md、complete-metrics.html、all-native-metrics.json / .csv（保留全部原生字段）、native-metric-index.json。分组、节点和逐分钟统计使用全部请求，未截取窗口。分钟 RPS 另注明发出队列口径，整体 RPS 始终原生口径。单帧 HIT 的 TPOT 为 0，均值含全部请求。

`--diagnostic` 仅用于历史离线回归，不使失败变为通过。offline-regression/ 对历史 D/G 的 11820/20097 条请求复算与原值一致，历史 G 的 3713 条结束标记缺失和失败状态保留。新正式结果禁止使用该选项。

相对依赖：`independent_verify.py`、`matrix_timed_verify_v2.py`（仅历史诊断）、`dg22-cache-c30-20261105/audit/audit_missing.py` 和 `workload.py`。hit_provenance.py 是原 HIT 审查器的独立副本，只修复消费端读取方式；未改变在线算法、Mock 或性能口径。
