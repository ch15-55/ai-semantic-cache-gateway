# L3 完整判定第一版交接

源码：`${ARTIFACT_ROOT}\routecache-l3-fast-design-20261116-01\candidate`。私有基线 `04797ffcd4a3b632a7806e8c4a12bb3be2f9c5f1`；原工作树未修改。父 agent 已封存 `source-seal-01`，之后仅写本目录的验证产物。

二进制：`bin/gateway-l3-complete.exe`。

SHA256：`a9340c8a9f7212be97fab52eef040d44648d65436568d144ff1d11cac18c0d2b`。

## 生效语义

- 唯一激活键为 `cache.l3.complete_lookup: true`，默认 false；可复制样例 `config/config.l3-complete.example.yaml`。设为 false 恢复原前台性能预算及 upstream overlap 行为。
- true 时 M11 先等 L3 完整结果，再回放或回源；即使 `execution_core=modular/staged` 或 `overlap_upstream=true` 也不提前回源。M8/M11 不再给前台正常查询附加 SyncBudget/QueryBudget 性能截止。
- 保留父请求取消、有限准入/工作槽/队列、embedding/reranker 服务超时及 Qdrant HTTP I/O 超时。`query_budget_ms` 仍必须为正数，仍用于 Qdrant I/O 与后台画像/写入/索引/维护。入口过载仍可拒绝计算；完整模式不保证无限排队。
- 共享检索没有性能截止时仍持有真实取消函数；最后等待者离开、Reset、关闭可取消真实 HTTP 工作。已准入检索等待独立 vector 槽时受父取消与有限 workflow 数约束。
- M8 `DecisionComplete` 只在完整模式普通判定中观测。真实 no_candidates/slot/target/low_score/low_margin/answer_guard 结论为完成；取消、依赖故障、busy、未观测分支为未完成。未完成不能计为已完成语义 MISS。
- M11 补充 `semantic_complete_lookup`、`semantic_decision_complete`、`semantic_performance_budget_ms=0`；原 HTTP 状态/响应头枚举、评分阈值/围栏/答案门不改。父取消后不调用 origin；exact singleflight 的 HIT/MISS/依赖错误路径完成一次。
- 直接复用现有 Stage1、embedding/rerank 工作共享和计算缓存、小完整候选批次投机、正式检索确认、可关闭 Observer 分段观测。未添加绕过真实检索或评分的命中捷径，未修改 M3。

## 验证

所有准确命令、开始/结束时间、退出码、日志和自有服务清理记录见 `l3-fast-complete-validation.json`。

| 检查 | 结果 |
| --- | --- |
| `go test ./... -count=1 -timeout 5m` | PASS，47.2668 秒 |
| `go build ./...` | PASS |
| `go build -trimpath -o bin/gateway-l3-complete.exe ./cmd/gateway` | PASS |
| 配置/缓存/API CompleteLookup 窄测 | PASS；首次发现取消后仍调用 origin，已修复并保留失败日志 |
| 最终缓存/API CompleteLookup 窄测 | PASS，4.3384 秒；覆盖多等待者最后取消、六并发 HIT/MISS/依赖错误 |
| `go run ./tools/structurecheck -root <candidate>` | PASS，含最终接口文档 |
| `gateway-l3-complete.exe -config config/config.l3-complete.example.yaml -check-config` | PASS；先前缺示例 API 环境变量的失败保留 |
| M16 `tests/run-all.ps1` | 原首跑 exit 1 保留；8/10 suites PASS，含 go vet、第二次全 Go 测试、smoke、路由、前缀、singleflight、OpenAI SDK |
| M16 p2 定向补验 | 15/15 PASS |
| M16 p4 定向补验 | 18/18 PASS |
| race | 本机探测不可用；M16 明确降级普通测试，未宣称 race 通过 |

M16 仅验证 L3 关闭的默认行为；完整 L3 的慢服务/取消/故障/共享工作用 Go HTTP 回归验证，真实模型性能由父 agent 独立验证。

M16 初始私有 fixture 使用 config.example，未设置限流、Mock 模型指标过滤和用于 header 租户测试的 loopback trusted proxy，导致 p2/p4 失败。只在私有配置补齐前置条件，生产认证默认不改。p2 随后通过；单独 p4 的慢 mock-b 为 260ms/14ms，实际 8 次请求仅约 2.9 RPS，未超过 3 QPS。恢复完整 run-all 中 p1 遗留的双 Mock 120ms/8ms 状态后 p4 18/18 通过，阈值与测试脚本均未改。p3 的旧脚本管理调用有 403 提示，原日志保留，不将这次完整入口包装成全绿首跑。

最终自有服务全部正常退出，无强杀；最后 lease 释放时刻 `1794795581.2442844`。最初 7.435 秒旧窄测的确切时刻 UNKNOWN，保留与其他窗口可能重叠事实；未反推时间或修改其他对话产物。

## 待父 agent 完成

真实 CPU/GPU 依赖四窗对照、全请求分母/正确命中核验及 C64 40/30 接受门均尚未由本子任务完成。工程候选可测试不代表性能有改善，不代表最快或达标。CPU 密集检查已经结束，父 agent 可独占性能资源继续验证。
