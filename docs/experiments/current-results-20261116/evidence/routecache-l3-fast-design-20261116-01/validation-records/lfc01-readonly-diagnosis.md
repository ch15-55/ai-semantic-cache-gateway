# lfc01 D：只读诊断与最小 v2 建议

后续决策注记：本报告的代码行号对应 `source-seal-01` 的 v1；最后一节当时建议的“缺省随 MaxConcurrentQueries”未采用，v2 实际配置缺省为独立64。最终实现与新行号见 `L3-COMPLETE-V2-HANDOFF.md`，不改变本报告对 lfc01 的证据结论。

结论：540 次 low_margin **不是当前代码已识别的同答案等价类重复项自竞争**。它们有至少一个在当前严格答案身份下不同的竞争者；但没有逐候选原始证据，不能进一步断言是业务上的真实答案矛盾，还是 Mock 正文差异/未识别格式造成的保守拒绝。

## 证据与边界

1. `internal/cache/semantic.go:2621` 的 `semanticMargin` 先跳过逐字相同答案，再跳过 `semanticAnswerIdentity` 相同答案。后者只删除已识别完整响应的 id/created/usage，保留模型、全部答案字段及正文（`semantic_answer_identity.go:15,111`）。若没有不同答案，margin 返回 top1 融合分；本轮 semantic/rerank 门均 ≥0.92，故该值 ≥0.8464，无法触发 0.08 的 low_margin。因此“只是请求 id/时间戳不同”不能解释这 540 次。
2. D 799 REPEAT 中 low_margin 540；全部 540 条只有原因/耗时，没有 `l3_diagnostic` 或候选身份/评分。`cache-after.json:162` 的 slot_observation 也是 null。逐条究竟哪个候选竞争、是否解析失败、正文差异在哪：**UNKNOWN**。现有 `semantic_margin_audit.go:7` 能记录 top2 身份、答案 hash、是否等价及 first-different rank；本轮 rerank_candidates=2，足以补这一缺口，当前未启用。诊断必须与性能窗分开计量。
3. `primed-points.json` 四个原始种子答案的 assistant.content 包含 `[mock:mock-N]` 和原问题引用。这是正文而非可忽略 transport 字段。D 原始 AIPerf 输出第 80/85/87 行显示同类“向量维度”问法分别回显不同节点/不同原文，正文确实不同；这些是回源响应，并非当次检索到的竞争候选，因此只能支持“可能形成不等价候选”的机制，不能直接归因全部 540 次。Mock 没有给出独立配置真值，不能把不同正文等同于事实矛盾，也不能任意删除正文片段后宣称正确等价。
4. 本轮已经 `suppress_ambiguous_writeback=true`（D config:184），不是待开启的优化。M8 的绑定检查在 `semantic.go:421,425,435`；低 margin 回源不会继续写入新语义画像。实际 980 stores 与 `4 primes +1599 requests -83 hits -540 low_margin` 一致。不要再次声称“开该开关即可解决”。
5. 旧注释 `semantic.go:2879` 描述历史版本存储身份问题，不是本轮证据；现在 `semanticID` 已按七围栏、规范问题和 evidence 生成 v2 ID（`:2911`），不能凭旧注释认定本轮仍是旧缺陷。

## 15 次准入拒绝

全在 sequence 9..61；耗时为 0ms×10、1ms×3、2ms×1、11ms×1，全部 `semantic_decision_complete=false`。它们满足 v1 明确保留的过载退出契约，但没有完成检索；不能称“所有已到达请求都完整判定”。对用户更强的要求，已接纳的有限 workflow 应等实际工作槽，不该再因 2ms 性能等待门退出。

当前存在三处：冷 workflow map 满立即拒绝（`semantic_workflow_admission.go:41`）；embedding 的 continuation_waiting/pool_full/priority_race 立即拒绝（`semantic_dependency_admission.go:116,129,135`）；continuation 仍经 `acquireStage2` 的 AcquireTimeout（`:139` → `semantic.go:2080,2114`）。缺 Observer，不能把这 15 条精确分到三个站点。冷首波和快速退出与这些机制吻合，是强机制证据而非逐请求站点证明。

只修这 15 条，即使全部转成 HIT，也仅把全请求命中率从 83/1599=5.19% 提到 98/1599=6.13%；不能用它承诺 TPOT 达标。父提供的固定 origin TPOT 算术要求全请求 HIT 约15.38%，只是静态分母换算。

## 最有依据的安全改进顺序

1. 修正有界已接纳 workflow 的实际模型槽等待，直接消除已知未完成路径；保持满入口为明确 overload，不能伪装完整 MISS。
2. 用既有候选诊断补 top2 证据，按“已识别且等价 / 已识别但正文不同 / 不支持格式 / 不同事实版本”分组。未独立核验真值前，继续保留 0.92/0.08、目标/槽位/围栏与竞争答案门。
3. 只在证据证明属于传输字段差异时扩展严格格式识别，或缓存已验证 canonical identity 以避免重复解析。当前已支持 id/created/usage，不能再计为新优化；不能剥除 Mock 节点/引用问题等正文，也不能按 S1–S4 标签并组。
4. 若证实业务答案冲突，保留冲突并按合法 revision/来源治理解决；不能仅覆盖、隐藏第二答案来制造 margin。若只是同事实不同表述，须有独立、可审计的语义等价证明再讨论更宽归组，当前证据不足。

GPU 已把 D 普通检索压至毫秒级；现有小批次投机实际复用421次（cache-after:151）。继续重写投机/盲加并发的收益没有当前证据。检索耗时与命中率要分别归因。

## 最小 v2 设计（随后另行实现）

- 新增独立 `complete_lookup_max_workflows`，仅完整模式生效；0/缺省使用有效 MaxConcurrentQueries，默认仍有界，C64 可显式设64；实际模型/向量工作槽继续16，不占用后台 profile queue 充当前台队列。
- 在完整查询入口取得非阻塞 workflow 票据，**每个调用计一个**，不能仅限不同 key 而放任同 key 等待者无限增长。票据覆盖生命周期等待、共享模型等待、检索/评分至返回，取消/Reset/退出按现有所有权恰好释放。入口票据耗尽仍立即标记未完成 overload。
- 票据内复用现有 model semaphore 等待；不再因 pool_full、continuation_waiting 或 2ms AcquireTimeout 提前回源。不为每个等待者再创建 goroutine，不轮询，不新增无限入口队列；可选投机仍非阻塞，后台工作不抢占。
- 共享 embedding/rerank 的独立 worker 保留 last-waiter/Reset/Close 取消。当前 service timeout 在准入前启动（embedding_flight:111,154；rerank_memo:122,145）；v2 应把“等待有限资源”与“实际依赖 RPC 故障计时”分开，实际 RPC 开始后仍由原 HTTP/service timeout 终止哑连接。
- L3 等待中保留的输入原始字节上界由 K 个票据 ×现有 HTTP body 上限 B 给出；默认 B=8MiB，K=64 时 raw-body 上界512MiB，**不是实际 RSS 承诺**，还需计解析副本/候选/既有缓存。票据不能覆盖在它之前的所有 HTTP 解析或原有 exact-singleflight 等待者，故不夸称它给整个 HTTP 服务器提供全局内存/连接上界；既有全局/请求并发边界仍须保留。新增等待仅在有票据范围内发生。
- 窄测：填满16实际槽后等待>2ms仍完成真实查询；父取消/最后waiter退出取消真实工作；K+1入口明确overload且不留槽；同key并发也受K约束；embedding/vector/rerank与投机并行不死锁；默认旧模式完全保持。

原始证据哈希、样例行号和完整拒绝序列见 `LFC01-READONLY-EVIDENCE.json`。本诊断阶段没有启动服务、压测或修改封存源码；lfc01/source-seal-01 保持不变。
