# 接口文档 · M10 限流

## 职责与边界

负责**按租户与全局两个维度限制请求速率与并发数**，并在超限时给出可操作的重试建议。

四个维度：

| 维度 | 限制的是 | 目的 |
| --- | --- | --- |
| 租户 QPS | 「每秒能发起多少请求」 | 防刷 |
| 租户并发 | 「同时在途多少请求」 | 防资源耗尽 |
| 全局 QPS | 全部租户合计的每秒请求数 | 保护后端与网关自身 |
| 全局并发 | 全部租户合计的在途数 | 同上 |

**并发限制往往比 QPS 更关键**：大模型请求耗时可能数十秒，一个租户发起 20 个并发请求就能占满后端，而 QPS 可能只有 1。

本模块**不判定「谁是租户」**——租户标识由 M11 从请求头或密钥哈希得出后传入。

| 路径 | 允许读写 |
| --- | --- |
| `internal/ratelimit/limiter.go` | ✅ 本模块 |
| `internal/ratelimit/*_test.go` | ✅ 本模块 |
| `internal/config/` | ❌ 只读 `RateLimitConf` 取值 |
| `internal/api/` | ❌ 调用方 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 构造与配置

```go
type Config struct {
    Enabled      bool
    DefaultQPS   int           // 0 表示不限制
    DefaultBurst int           // 0 表示不限制
    GlobalQPS    int           // 0 表示不限制
    GlobalBurst  int           // 0 表示不限制
    IdleTTL      time.Duration // 空闲租户回收阈值
    TenantOverrides map[string]TenantLimit
}

type TenantLimit struct {
    QPS   int
    Burst int
}
```

| 接口 | 语义 |
| --- | --- |
| `New(cfg Config) *Limiter` | 构造 |
| `DefaultConfig() Config` | `Enabled: false`、`IdleTTL: 10min`。**默认关闭** |

配置项的默认值语义由 M0 的 `RateLimitSettings()` 给出（**enabled 缺省为 false**，`idle_ttl_seconds` 缺省 600 秒）。

**四个 `0` 的语义**：任何一项为 `0` 表示**该维度不限制**（不是「限制为 0」）。这是刻意的——「不限制」应当是省略配置的自然结果。

### 判定与释放

| 接口 | 语义 |
| --- | --- |
| `(Limiter) Acquire(tenant string) Result` | 尝试获取配额。**成功时已经占用了并发配额，必须配对 `Release`** |
| `(Limiter) Release(tenant string)` | 释放在途配额 |
| `(Limiter) Enabled() bool` | 是否启用 |
| `(Limiter) Stats() Stats` | 统计 |
| `(Limiter) PurgeIdle() int` | 回收空闲租户，返回回收数 |
| `(Limiter) RunJanitor(stop <-chan struct{}, interval time.Duration)` | **阻塞**运行回收循环，直到 `stop` 被关闭 |

```go
type Result struct {
    Allowed    bool
    Dimension  string        // 被哪个维度拒绝
    Tenant     string
    Limit      int           // 触发拒绝的限额值
    RetryAfter time.Duration // 建议的重试等待时间
}
```

`Dimension` 的可能取值（**会作为 M2 的 `rate_limited_total{dimension}` 标签值，改动等于打断时序数据**）：

| 值 | 含义 | 调用方应返回 |
| --- | --- | --- |
| `qps` | 租户 QPS 超限 | 429 |
| `concurrency` | 租户并发超限 | 429 |
| `global_qps` | 全局 QPS 超限 | 429 / 503 |
| `global_concurrency` | 全局并发超限 | 429 / 503 |

拒绝时调用方必须把 `RetryAfter` 放进响应的 `Retry-After` 头——「等一下再来就能成功」必须能被客户端理解，否则会被当成硬失败。

### 配对释放契约

| 规则 | 说明 |
| --- | --- |
| `Allowed == true` 才需要 `Release` | 被拒绝的请求没有占用配额 |
| 必须配对 | 任何 `Acquire` 成功后的新增 return 点都要 `Release`，否则租户的在途计数只增不减，**最终永久卡死** |
| 防负数 | `Release` 做了下界保护，多余调用不会让计数变负（`TestReleaseNeverGoesNegative` 守着） |
| 配额原子提交 | 全局和租户的 QPS/并发在同一互斥区检查，全部允许后才一起提交。任一维度拒绝都不消耗其他维度的配额，避免被拒客户端耗尽其他租户的全局 QPS |

成功请求始终记录租户在途数量，包括 `DefaultBurst=0`；这样仅启用全局限制时，空闲回收也不会误删长请求。`Release` 只有找到实际在途租户时才释放其全局并发；未知租户和已归零的重复释放不降低全局计数。`RetryAfter` 在保护窗口状态的锁内计算。

### 空闲租户回收

| 接口 | 语义 |
| --- | --- |
| `PurgeIdle() int` | 回收超过 `IdleTTL` 未活动的租户；**跳过有在途请求的租户** |
| `RunJanitor(stop, interval)` | 周期性调用 `PurgeIdle` |

**为什么必须回收**：租户 ID 来自请求头（`X-Tenant-Id`），一个恶意或行为异常的客户端可以用随机租户 ID 制造**无限多的计数条目**，最终耗尽内存。这是真实攻击面，不是理论问题。

`RunJanitor` 的退出方式与其他模块不同：接收 `stop <-chan struct{}` 而不是 `context.Context`。为了让 `ctx` 能控制它，`cmd/gateway` 里做了一次桥接：

```go
stopJanitor := make(chan struct{})
go limiter.RunJanitor(stopJanitor, time.Minute)
go func() { <-ctx.Done(); close(stopJanitor) }()
```

`PurgeIdle` **跳过有在途请求的租户**：一个正在跑长推理的租户不应被回收，否则它的 `Release` 会打在已经消失的条目上。

### `Stats`

```go
type Stats struct {
    Enabled        bool  `json:"enabled"`
    Allowed        int64 `json:"allowed"`
    Rejected       int64 `json:"rejected"`
    ActiveTenants  int   `json:"active_tenants"`
    GlobalInflight int64 `json:"global_inflight"`
}
```

### 副作用

| 行为 | 说明 |
| --- | --- |
| `Acquire` | 改内存计数 + 累加统计。**不动磁盘、不阻塞、不发网络** |
| `RunJanitor` | 阻塞循环，内部起 ticker |
| goroutine | 除 `RunJanitor` 外不起 |
| 并发安全 | ✅ 全部方法 |

**`nil` 安全**：`(*Limiter)(nil)` 的 `Acquire` 返回放行，`Enabled()` 返回 false。因此 `EnableRateLimit` 未装配时调用方不需要判空。

## 禁止事项

1. **不得让 `Acquire` 阻塞等待。** 它是**非阻塞**判定——超限就拒绝，返回 `RetryAfter` 让客户端等。阻塞等待会把网关的 goroutine 绑在队列上，与「过载时快速失败」的原则相反。
2. **不得省略 `Release`。** 漏一次就永久少一个名额。
3. **不得去掉租户维度被拒时的全局回滚。**
4. **不得把 `0` 解释为「限制为 0」。** 0 表示不限制。
5. **不得去掉 `PurgeIdle` 或改成会回收有在途请求的租户。**
6. **不得改 `Dimension` 的四个字符串值。** 它们是 M2 的标签口径。
7. **不得在 M10 里解析 HTTP 头或做鉴权。** 租户标识是入参。
8. **不得把 `RunJanitor` 改成无限阻塞在 `ctx` 上。** 它的签名是既有契约，改签名会波及 M12。

越界时应怎么办：需要「按模型限流」或「按 API Key 限流」→ 在本文档「变更记录」登记。注意租户标识由 M11 计算（密钥哈希或 `X-Tenant-Id`），若要按模型限流，`Acquire` 的入参需要扩展成复合键，属 M10 + M11 的跨模块改动，按铁律 5 先报告。

## 变更记录

2026-11-11：全局/租户配额改为一次检查后原子提交，拒绝不消耗任一 QPS；绑定实际租户在途后释放全局容量，修复负计数与未知租户释放绕过。所有成功请求记录在途，避免无租户并发限制时被空闲回收；公开配置、维度名称和非阻塞语义不变。

| 日期 | 变更 |
| --- | --- |
| 2026-09-20 | 首次编写。冻结契约：四个维度（租户/全局 × QPS/并发）；`0` 表示该维度不限制；`DefaultConfig()` 为 `Enabled:false` + `IdleTTL:10min`；`Acquire` 非阻塞、允许时必须配对 `Release`、不允许时无需释放；租户维度被拒时回滚已占的全局配额；`Release` 有下界保护；`PurgeIdle` 跳过有在途请求的租户；`RunJanitor(stop <-chan struct{}, interval)` 的签名与退出方式；四个 `Dimension` 字符串为 M2 标签口径；nil 接收者安全（放行）。 |

- 2026-11-29 租户计数由 64 个 xxhash 分片管理。仅启用全局 QPS 时取得独立窗口锁，全局并发用原子槽位。回收逐分片进行并保留在途条目。
