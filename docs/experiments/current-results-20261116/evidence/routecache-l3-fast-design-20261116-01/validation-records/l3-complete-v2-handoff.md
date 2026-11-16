# L3 complete v2 交接

状态：代码停止修改，可封存；工程验证 PASS。未启动业务服务或性能负载。v1 的 `source-seal-01`、lfc01 和旧二进制均保留。

新二进制：`${ARTIFACT_ROOT}\routecache-l3-fast-design-20261116-01\candidate\bin\gateway-l3-complete-v2.exe`

SHA256：`f05b04359c9b3afac3309479e467f089138617ebcbe0fa314c94939594dc2214`

旧二进制仍为 `a9340c8a9f7212be97fab52eef040d44648d65436568d144ff1d11cac18c0d2b`。

## 配置与行为

```yaml
cache:
  l3:
    complete_lookup: true
    complete_lookup_max_workflows: 64
    max_concurrent_queries: 16
    vector_store:
      search_concurrency: 16
```

新字段仅完整模式生效；**0/缺省的实际默认为64**，正整数显式设置，负值、字符串及小数拒绝。缺省值不是有效 MaxConcurrentQueries；只读诊断中的该方案是未采用的旧建议。模型/向量工作槽保持独立，后台画像队列不被复用。

- 每个进入 M8 完整判定的调用都占一张票据，含同key共享工作等待者。入口满仍非阻塞返回 `stage2_admission_rejected`、DecisionComplete=false；HTTP契约未变。
- 票据内等待原模型槽，取消 pool_full/continuation_waiting/2ms AcquireTimeout 的提前回源；可选投机仍非阻塞，不抢占后台。服务故障超时仍约束实际RPC，不在等待槽阶段提前消耗。
- 每个共享waiter的父取消/预算有效；早到waiter超时不取消后到活跃waiter，最后waiter离开仍取消真实工作。
- Reset先暂停入口并快照前台取消句柄，在锁外取消后再取得原profile/lifecycle写锁，避免持读门等待槽与Reset相互等待。并发Reset使用暂停计数，关闭设置永久标志，不能被Reset恢复；每张票据只释放一次。
- 原模式 `complete_lookup=false` 保持原行为；评分、margin、目标/槽位/围栏/答案门、M3、语料和标签处理均未改。

新增L3等待的原始输入字节界限为有限K×既有HTTP body上限B；默认64×8MiB=512MiB是raw输入的最坏界限，不是RSS预测。解析副本、候选、缓存、M11在此入口前的解析/原有exact-singleflight以及整个服务器连接量仍有各自边界，不能冒充已由此票据统一限制。

## 关键代码定位

| 文件与行号 | 内容 |
| --- | --- |
| `internal/config/config.go:1739` | 新配置字段；`semantic_complete_lookup.go:9` 严格整数类型 |
| `cmd/gateway/main.go:412` | 原样装配容量 |
| `internal/cache/semantic_complete_lookup.go:11` | 缺省64 |
| 同文件 `:31` | 非阻塞有界票据及逐调用取消登记 |
| 同文件 `:80` | Reset暂停计数、永久关闭、锁外取消 |
| 同文件 `:113` | 仅完整模式拆分槽等待和实际RPC计时 |
| `internal/cache/semantic_lifecycle.go:322` | 票据覆盖整个生命周期查询 |
| `internal/cache/semantic_dependency_admission.go:120` | 实际模型槽等待，原模式分支保留 |
| `internal/cache/semantic.go:1137,2266` | 关闭/Reset先取消完整前台工作 |

## 验证证据

完整收据：`output/l3-complete-v2-validation.json`。

| 命令 | 结果 |
| --- | --- |
| `go test ./internal/config ./internal/cache ./internal/api -run CompleteLookup -count=1 -timeout 3m` | PASS，5.2174s |
| `go test ./... -count=1 -timeout 5m` | PASS，48.7400s |
| `go build ./...` | PASS |
| `go build -trimpath -o bin/gateway-l3-complete-v2.exe ./cmd/gateway` | PASS |
| `go run ./tools/structurecheck -root <candidate>` | PASS |
| `git diff --check` | PASS |

窄测覆盖：槽满>2ms仍完成真实查询；槽等待120ms不消耗50ms服务故障上限，实际RPC仍能超时；同key容量上限；父/最后waiter/Reset/关闭取消；真实持lifecycle读门时Reset能够先取消读者；重复/并发暂停恢复不重开已关闭入口；早到waiter自身预算退出后另一个仍完成；有限并行全部完成；后台写预算保持原值。

后台画像embedding使用直接调用，rerank预填充使用有父budget的runDirect，未因全局opts开启完整模式而失去原QueryBudget。额外的短父budget/存活共享waiter测试覆盖共享worker不可继承早到者截止的语义。

首次窄测发现 YAML 库把1.5隐式截为1；已用新字段专用严格整数解析修复，失败日志 `v2-narrow.log` 保留。无新增外部依赖。v1已记录本机race不可用；本轮未重复无关M16或声称race通过。

本轮资源lease：首次 `1794797739.0968668..1794797746.4523194`；最终 `1794797817.3526006..1794797876.648334`，均准确记录并释放。没有业务进程待清理。

待父 agent：独立封存v2、冻结64workflow/16实际槽配置、运行第二轮AIPerf；540个low_margin的逐候选归因仍未新增证据。此交付不宣称40/30达标或任何性能提升。
