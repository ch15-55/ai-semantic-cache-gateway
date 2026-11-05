# RouteCache Gateway 阶段交付 · 2026-11-06

仓库根目录包含本阶段保留的 **B24 网关源码**。C30 实验使用的 DG22 调度和解析补丁 P 单独封存，供复核与后续研发。保留原因、两组绝对指标、通过与失败的门槛见 [实验结果](evidence/STAGE-RESULTS.md)；完整汇总见 [C30 指标 CSV](evidence/c30-metrics.csv)。

| 版本 | 用途 | 在本仓库中的位置 |
| --- | --- | --- |
| B24 | 阶段保留基线。支持分阶段缓存检索和派发，实验中的正确缓存命中不访问后端 | [网关入口](../../cmd/gateway)、[缓存](../../internal/cache)、[路由](../../internal/routing) |
| DG22 | 在 B24 上引入 S1 在途尺度和有校准误差约束的双节点改选 | [B24 → DG22 补丁](variants/B24-to-DG22.patch) |
| P | 在 DG22 上修正两个语义解析文件。功能测试恢复 318/544 次正确回放，原生 C30 中 TPOT 改善、P99 退化 | [DG22 → P 补丁](variants/DG22-to-parser-P.patch) |

从仓库根目录运行（Go 1.27，交付验证使用 Go 1.27.1）：

```sh
python deliverables/routecache-c30-20261106/verify-stage.py
go build -trimpath ./cmd/gateway
go test ./cmd/gateway ./internal/api ./internal/cache ./internal/config ./internal/routing ./services/mock-backend ./tools/loadgen
```

在新的工作副本中，按顺序复核候选：

```sh
git apply --check deliverables/routecache-c30-20261106/variants/B24-to-DG22.patch
git apply deliverables/routecache-c30-20261106/variants/B24-to-DG22.patch
go build -trimpath ./cmd/gateway
git apply --check deliverables/routecache-c30-20261106/variants/DG22-to-parser-P.patch
git apply deliverables/routecache-c30-20261106/variants/DG22-to-parser-P.patch
go test ./internal/cache ./internal/routing ./internal/api
```

DG22 的配置示例随第一份补丁写入 `config/config.example.yaml`；使用时需配置两个可选节点、weighted_cost 和 routing.decode_guard.enabled。实验的固定快慢节点分别采用 120/240 ms 基础 prefill、8/16 ms 基础 TPOT。AIPerf C30、4 workers、2 record processors、每臂发压 60 秒。TPOT 单位为 ms/Mock 工作单位，全请求求算术平均。详情和证据边界见结果说明。

[源码身份](source-identities.json)记录 B24 的源文件哈希、原始 46 文件封存值、两份补丁的原档与 Git 交付哈希，以及历史受测二进制的身份。补丁内容统一为 LF，便于各平台 git apply。新提交的 VCS 身份会随本次发布而改变，历史二进制 SHA 用于对应原始实验。[实验摘要索引](evidence/source-digests.json)可供持有原始实验归档的人核对。此交付没有运行新负载；40% P99 / 30% TPOT 仅作跨轮参考，正式验收仍待同期对照。
