# RouteCache 代码地图

## v3.0 模块入口

- [遗留任务护栏](interfaces/legacyguard.md) 绑定封闭任务的结构、配对输出与矩形答案。

- [符号任务插件](../internal/cache/taskast/parse.go) 为可证明的任务返回结构化事实，开关与输出绑定见 [M22 接口](interfaces/taskast.md)。
- [领域策略](../internal/cache/guardpolicy/policy.go) 和 [默认 YAML](../config/semantic-guard-default.yaml) 维护显式领域互斥。
- [双语词元](../internal/cache/semantic_bilingual_bridge.go) 参与候选召回，[标签规范化](../internal/cache/tagutil/tags.go) 提供无状态输入校验。
- [SLO 派发截止](../internal/routing/queue_slo.go)、[Gold 余量](../internal/routing/queue_slo_headroom.go) 与 [软 PD 分数](../internal/routing/soft_pd.go) 共用既有准入和租约。
- [最小配置](../config/config.minimal.yaml) 从单模型、单上游和环回监听开始。

```mermaid
flowchart LR
    U["OpenAI 兼容请求"] --> A["接入 · 鉴权 / 限流"]
    A --> C["缓存 · L1/L2/L3 / 请求合并"]
    C -->|命中或跟随| E["SSE 转发 / 回放"]
    C -->|需要上游| R["路由 · 过滤 / 打分 / 准入"]
    R --> B["上游 · HTTP 转发 / 跨节点重试"]
    B --> E
    B --> J["JSON 透传"]
    E --> O["观测 · 日志 / Prometheus"]
    J --> O
```

| 层 | 包与职责 | 从这里读 |
| --- | --- | --- |
| 装配 | `cmd/gateway`、`internal/config` 装配服务、加载 YAML 与校验生效值 | [进程入口](../cmd/gateway/main.go)、[配置加载](../internal/config/config.go)、[校验编排](../internal/config/config_validate.go) |
| 接入 | `internal/api` 注册 HTTP 端点，校验并编排聊天请求 | [路由表](../internal/api/server.go) → [`handleChatCompletions`](../internal/api/chat_handler.go)，[健康与模型列表](../internal/api/health_endpoints.go)、[模型管理](../internal/api/admin_models.go)、[实例调试](../internal/api/admin_endpoints.go) |
| 缓存 | `internal/cache` 执行精确键查找、语义复用与相同请求合并 | [`handleChatCache`](../internal/api/chat_cache_pipeline.go) → [`Lookup` / `LookupSemantic`](../internal/cache/orchestrator_lookup.go) → [L3 查找](../internal/cache/semantic_lookup.go)，[合并跟随](../internal/cache/orchestrator_flights.go)、[完整回放](../internal/api/complete_replay_writer.go) |
| 调度输入 | `internal/collector` 采集实例读数，`internal/estimate` 估算请求长度，`internal/prefix` 维护前缀亲和，`internal/ratelimit` 执行租户配额 | [采集](../internal/collector/collector.go)、[估算](../internal/estimate/estimator.go)、[亲和目录](../internal/prefix/directory.go)、[限流](../internal/ratelimit/limiter.go) |
| 路由 | `internal/routing` 读取实例视图，过滤候选，按策略打分并预留配额 | [`Pick` / `PickExcluding`](../internal/routing/scheduler.go) → [选点](../internal/routing/scheduler_pick.go) → [评分](../internal/routing/scheduler_scoring.go) → [原子准入](../internal/routing/scheduler_admission_select.go)，[注册与实例查询](../internal/registry/registry.go) |
| 转发 | `internal/backend` 适配上游协议，`internal/api` 持有重试和响应生命周期 | [`dispatchChat`](../internal/api/retry_dispatch.go) → [上游适配](../internal/backend/adapter.go) → [SSE 流式](../internal/api/stream_pipeline.go) / [JSON 非流式](../internal/api/nonstream_pipeline.go) → [语义画像写回](../internal/cache/semantic_writeback.go) |
| 观测 | `internal/api` 汇总请求事实，`internal/accesslog` 与 `internal/metrics` 对外发布 | [访问与决策证据](../internal/api/access_evidence.go)、[流式解码观测](../internal/api/stream_observations.go) → [日志](../internal/accesslog/accesslog.go)、[Prometheus 注册](../internal/metrics/metrics_registration.go) |
| 评审 | `tools/cockpit` 编排预检与证据，`tools/loadgen` 发压，`services/mock-backend` 提供对照上游 | [Cockpit 启动](../COCKPIT-START.md)、[压测器](../tools/loadgen/main.go)、[Mock](../services/mock-backend/main.go)、[轨迹复验](../retest/README.md)、[完整模块契约](INTERFACES.md) |

在仓库根运行 `go run -mod=vendor ./tools/structurecheck` 校验模块边界、文档链接、源码行数和格式。

## v3-0 功能入口

| 职责 | 代码入口 |
| --- | --- |
| 标签校验与作废 | [请求解析](../internal/api/cache_tags.go)、[管理接口](../internal/api/admin_cache_tags.go)、[代次绑定](../internal/cache/tags.go)、[内存倒排索引](../internal/cache/tag_index.go)、[Redis 写入和删除](../internal/cache/tag_redis.go)、[跨副本通知](../internal/cache/tag_invalidation.go) |
| 语义语法 | [逻辑规则登记](../internal/cache/taskast/semantic_task_ast_logic.go)、[账户与额度](../internal/cache/taskast/semantic_task_ast_account.go)、[集合与区间](../internal/cache/taskast/semantic_task_ast_membership.go)、[时限](../internal/cache/taskast/semantic_task_ast_deadline.go)、[费率](../internal/cache/taskast/semantic_task_ast_tariff.go)、[数学规则登记](../internal/cache/taskast/semantic_task_ast_math.go) |
| L3 本地检索 | [索引维护](../internal/cache/semantic_stage1.go)、[候选规划](../internal/cache/semantic_stage1_plan.go)、[检索熔断](../internal/cache/semantic_retrieval_breaker.go)、[标签清理](../internal/cache/semantic_tag_state.go) |
| 缓存接入 | [键构造与查找](../internal/api/cache_handler.go)、[租户身份](../internal/api/request_principal.go)、[缓存交付](../internal/api/cache_hit_delivery.go)、[回写](../internal/api/cache_entry_writeback.go)、[流式采集](../internal/api/cache_stream_collector.go) |
| 观测 | [请求指标](../internal/api/observability.go)、[实例指标](../internal/api/stats_instance_metrics.go)、[缓存指标](../internal/api/stats_cache_metrics.go)、[决策指标](../internal/api/decision_metrics.go)、[延迟时间线](../internal/api/latency_phases.go)、[样本窗口](../internal/api/latency_phase_window.go)、[归因汇总](../internal/api/latency_phase_summary.go) |
| 路由能力与容量 | [能力信号](../internal/routing/capability.go)、[计数推导](../internal/routing/capability_rates.go)、[适配器注册](../internal/routing/capability_adapter_registry.go)、[实例投影](../internal/routing/capability_projection.go)、[吞吐状态](../internal/routing/capacity_state.go)、[压力判定](../internal/routing/capacity_pressure.go) |
| 压测轨迹 | [轨迹生成](../tools/loadgen/trace.go)、[语义核验](../tools/loadgen/trace_audit.go)、[JSONL 读写](../tools/loadgen/trace_io.go)、[回放](../tools/loadgen/trace_replay.go) |

非测试 Go 文件的 800 行门禁覆盖全仓和 `vendor/`，历史豁免数为零。

## v3.0 功能入口

| 升级 | 代码入口 |
| --- | --- |
| v2-0 结构治理 | [模块契约](INTERFACES.md)与[结构检查器](../tools/structurecheck) |
| v2-1 混合 L3 与微批 | [稀疏召回](../internal/cache/semantic_hybrid_sparse.go)、[混合查询](../internal/cache/semantic_lookup.go)、[自适应判等侧车](../deploy/l3_llama_service.py) |
| v2-2 KV 事件同步 | [事件订阅](../internal/prefix/kv_events_subscriber.go)、[网关接入](../internal/api/kv_events.go) |
| v2-3 软 PD | [隔离评分](../internal/routing/soft_pd.go) |
| v2-4 多轮、工具与 SLO | [增量前缀](../internal/api/assistant_turn.go)、[多轮防串](../internal/cache/semantic_multiturn.go)、[工具策略](../internal/cache/policy.go)、[SLO 队列](../internal/routing/queue_slo.go) |
| v2-5 Cockpit | [引擎遥测](../tools/cockpit/monitor_v2.go)、[32K 自动校准](../tools/cockpit/autotune.go)、[五幕剧场](../tools/cockpit/theater.go)及[现场速查卡](PPU现场上机与答辩速查卡.md) |
