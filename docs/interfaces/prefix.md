# 接口文档 · M9 前缀亲和

### 工程化配置

`Blocks` 按规范化消息和 Rune 边界建立模型内链式 xxHash 键。每次决策只构建一次，登记和查找最多 256 个块。
`BlockWeight` 取该实例仍保留的最长匹配，并按匹配比例和年龄加权。启用自适应 TTL 时，缓存压力对 TTL 的缩放为 `max(0.25, 1-0.75×KV)`。

## 职责与边界

负责回答两个问题，并维护回答它们所需的状态：

1. **这个请求的「可共享前缀」是什么？**（`ExtractPrefix` / `PrefixTokens`，纯函数）
2. **哪个实例大概率已经缓存了这个前缀？**（`Directory.Weight`，带衰减的状态）

它把「哪些实例缓存了哪个前缀」的记忆提供出去，交给 M7 作为成本函数里的一项奖励（经负载门控缩放）；同时接收「某个实例服务了某个前缀」的观察，持续更新记忆。

**亲和是软提示，不是正确性约束。** 用错实例只会少复用一次 KV（多算一次 prefill），不会返回错误答案。因此本模块允许最终一致的共享、允许近似、允许丢记录。

本模块**不做决策、不算分、不读配置**——`Options` 由调用方从 M0 读出后传入。

| 路径 | 允许读写 |
| --- | --- |
| `internal/prefix/directory.go`、`internal/prefix/shared.go` | ✅ 本模块 |
| `internal/prefix/*_test.go` | ✅ 本模块 |
| `internal/cache/` | ❌ **入参的生产者**（见下方「隐式契约」） |
| `internal/routing/` | ❌ 消费方（`AffinityProvider` 的实现由 M11 适配后注入） |
| `internal/api/` | ❌ 调用方与适配方 |
| `cmd/gateway/` | ❌ 调用方（构造目录、起同步循环） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

2026-11-11：共享记录更新已有 `(prefixHash, instanceID)` 的时间戳只增加合并计数，不增加 `Records`；该字段始终表示当前键对数量，删除/逐出后可正确归零。`Options.MaxEntries` 限制独立前缀键数，默认 16384；`Options.MaxSharedPublishes` 限制异步共享发布数，默认 16，由 M0 的 `prefix.max_entries` / `prefix.max_shared_publishes` 经装配传入。旧构造器签名保持；Options 非正数使用导出默认，用户配置负数由 M0 拒绝。

达到前缀上限后，`Observe` 与 `SyncFromShared` 都丢弃新前缀并增加 `CapacityDrops`，不驱逐已有前缀；已有前缀仍可更新时间及按既有单前缀实例上限合并。拒绝本地新前缀不再向共享 Store 发布。同步对单前缀实例逐条执行既有最旧淘汰，不先积累整个远端实例列表，目录记录总量由 `MaxEntries × MaxInstancesPerPrefix` 共同约束。

共享发布饱和时保留本地观察、丢弃本次远端软提示并增加 `SharedErrors`，不阻塞请求，也不继续创建 goroutine。`SharedPublished` 记录发布尝试（含因发布并发饱和放弃的尝试）。该预算对任意 SharedStore 生效，不依赖 Redis 连接池容量。

前缀消息 Token 估算在本地解码消息的只读字节上建立仅限当次调用的字符串视图，不保存或返回视图，避免整段复制；中日韩/其他字符权重、角色开销及无效 UTF-8 处理与原循环一致，前缀提取与哈希规则保持。

### ⚠️ 隐式契约：入参必须来自 `cache.NormalizeMessages`

`ExtractPrefix` 与 `PrefixTokens` 接收的是 `normalizedMessages []byte`。**这个「规范化」的定义在 M8**（`internal/cache/key.go` 的 `NormalizeMessages`），本模块**不 import M8**，因此这个约束**没有类型系统保证**。

| 约束 | 后果 |
| --- | --- |
| 必须传 `cache.NormalizeMessages(body)` 的产物 | 前缀哈希稳定，亲和能命中 |
| 直接传原始请求体 | 同一对话因字段顺序/空白差异得到不同哈希，**亲和永远命中不了**（表现为「亲和开了但零收益」） |

规范化的作用是消除「语义相同但字节不同」的差异（字段顺序、无关空白），并把 `messages` 序列化成固定的紧凑形式。本模块的 `message` 结构体（`role` + `content`）就是按 M8 的规范化产物定义的。

**这是本仓库唯一的跨模块隐式字节级契约。** 调用方（M11）必须按下面顺序组合：

```go
normalized, _ := cache.NormalizeMessages(body)   // M8 产出
hash := prefix.ExtractPrefix(normalized)          // M9 消费
```

### 纯函数

| 接口 | 语义 |
| --- | --- |
| `ExtractPrefix(normalizedMessages []byte) string` | 返回可共享前缀的哈希。**返回空字符串表示该请求没有可共享前缀** |
| `PrefixTokens(normalizedMessages []byte) int` | 前缀的 token 数 |

| 常量 | 值 | 说明 |
| --- | --- | --- |
| `MaxPrefixTokens` | 2048 | 前缀纳入的 token 上限 |
| `DefaultTTL` | 5 分钟 | 亲和记录默认生存时间 |

**`ExtractPrefix` 的提取规则**（保守，只取确定能共享的部分）：

1. 连续的 `system` 消息**全部**纳入前缀；
2. 其后按顺序纳入完整的 `user` / `assistant` 轮次，直到达到 `MaxPrefixTokens`；
3. **不纳入最后一条 `user` 消息**。

第 3 条是最关键的一点：最后一条 user 消息是**本次问题本身**，几乎不与他人共享，把它算进前缀只会让哈希几乎不可能相同，亲和永远命中不了。前缀缓存的复用对象是「对话的历史部分」，不是「当前这个问题」。

返回空串的典型情况：只有一轮对话且没有 system 消息。

**无效输入的容错**：`normalizedMessages` 为空或不是合法 JSON 时返回空串，**不 panic、不报错**。

### 亲和目录

```go
type Options struct {
    TTL                   time.Duration // <=0 时回落 DefaultTTL
    MaxInstancesPerPrefix int           // <=0 时用默认上限
    MaxEntries            int           // <=0 时用 DefaultMaxEntries（16384）
    MaxSharedPublishes    int           // <=0 时用 DefaultMaxSharedPublishes（16）
    Shared                SharedStore   // nil 时目录只在进程内生效
}
```

| 接口 | 语义 |
| --- | --- |
| `NewDirectory(opts Options) *Directory` | 创建目录 |
| `(Directory) Observe(prefixHash, instanceID string)` | 记录「该实例服务过该前缀」 |
| `(Directory) Weight(prefixHash, instanceID string) float64` | 查询亲和度，返回 **0~1** |
| `(Directory) Stats() Stats` | 统计 |
| `(Directory) Forget(instanceID string) int` | 清除某实例的全部记录（实例下线时用）。返回清除数 |
| `(Directory) Clear()` | 清空全部（含共享存储） |
| `(Directory) Prune() int` | 清理过期记录。返回清理数 |
| `(Directory) SharedEnabled() bool` | 是否接入了共享存储 |
| `(Directory) SyncFromShared(ctx) (int, error)` | 手动同步一次，返回合并的条目数 |
| `(Directory) RunSharedSync(ctx, interval)` | **阻塞**周期性同步，直到 ctx 结束 |

**`Weight` 返回值的语义**：`1.0` 表示「该实例很可能已缓存该前缀」，`0` 表示无记录或已过期。权重随时间**衰减**——不是布尔值。M7 用它作为奖励项，衰减让「很久以前缓存过的前缀」不再有吸引力。

**`Weight` 有副作用**：会累加 `Lookups` / `Hits` 统计。不要在探测路径上无意义地调用。

**`Prune` 的必要性**：目录也是**惰性失效**的。长跑（例如 10 分钟压测）时不清理会让目录持续膨胀。`cmd/gateway` 起了每分钟一次的定时器调用它。

**`RunSharedSync` 在未启用共享时立即返回**（不起任何 goroutine）。

### `Stats` 字段表

```go
type Stats struct {
    Prefixes              int     `json:"prefixes"`
    Instances             int     `json:"instances"`
    Records               int64   `json:"records"`
    Lookups               int64   `json:"lookups"`
    Hits                  int64   `json:"hits"`
    HitRate               float64 `json:"hit_rate"`
    Evicted               int64   `json:"evicted"`
    Pruned                int64   `json:"pruned"`
    TTLSeconds            int     `json:"ttl_seconds"`
    MaxInstancesPerPrefix int     `json:"max_instances_per_prefix"`
    MaxEntries            int     `json:"max_entries"`
    MaxSharedPublishes    int     `json:"max_shared_publishes"`
    CapacityDrops         int64   `json:"capacity_drops"`
}
```

| 字段 | 说明 |
| --- | --- |
| `Prefixes` / `Instances` / `Records` | 前缀数 / 有记录的实例数 / 前缀-实例对总数 |
| `Evicted` | 因**单前缀实例数超限**而淘汰的记录数（不是 TTL 过期） |
| `Pruned` | 过期清理掉的记录数 |
| `MaxEntries` / `MaxSharedPublishes` | 当前生效的独立前缀键容量及异步发布并发上限 |
| `CapacityDrops` | 容量满时放弃新前缀的尝试数（含本地观察和同步导入，累计而非唯一键数） |

`Evicted` 与 `Pruned` 分开统计的原因：前者说明「同一前缀被太多实例服务过，目录在丢信息」（可能意味着路由倾斜或在做全量广播），后者只是正常过期。混在一起就丢掉了这个信号。

### 跨副本共享

```go
type SharedStore interface {
    Publish(ctx context.Context, prefixHash, instanceID string, at time.Time) error
    Snapshot(ctx context.Context) (map[string]map[string]time.Time, error)
    Forget(ctx context.Context, instanceID string) error
}

type RedisSharedOptions struct {
    Addr      string
    Password  string
    DB        int
    KeyPrefix string        // 空则用 DefaultSharedKeyPrefix
    TTL       time.Duration // 应与目录 TTL 一致
}

func NewRedisShared(opts RedisSharedOptions) (SharedStore, error)
```

| 常量 | 值 | 说明 |
| --- | --- | --- |
| `DefaultSharedKeyPrefix` | `routecache:affinity:` | 与 M8 的 L2 缓存键前缀（`routecache:l2:`）**分开命名空间** |

**为什么必须分开**：两者的生命周期与清空策略完全不同（清缓存不应顺手清掉亲和，反之亦然）。共用一个前缀会让「只清某一类」变得无法表达。

**Redis 数据结构**：每个前缀一个 hash，`field = 实例ID`，`value = 最后出现时间的 Unix 毫秒`。

为什么「一个前缀一个键」而不是「一个大 hash」：**TTL 是键级别的**。若把所有前缀塞进一个 hash，就无法让不同前缀各自过期——只能整体刷新或整体失效，两种都不对（前者永不过期，后者会误删活跃记录）。

**为什么最终一致够用**：亲和是软提示而非正确性约束。用错实例只会少复用一次 KV，不会返回错误答案。因此几秒的收敛延迟完全可以接受，换来的是**读路径零额外开销**（`Weight` 只读本地内存，不发网络请求）。

**发布/订阅的语义**：`Observe` 只写本地目录 + 异步 `Publish` 到共享存储；`SyncFromShared` 周期性拉取并**按时间戳合并更新**（只接受更新的记录）。`Publish` 失败**不影响本地目录**（`TestSharedPublishFailureDoesNotBreakLocal` 守着）。

**共享开关跟随 L2 驱动**：`cmd/gateway` 只在 `cache.enabled && cache.l2.driver == redis` 时才创建共享后端。理由：两者的前提条件完全相同（「这是多副本部署，存在共享存储」）。再加一个独立开关只会多出一种配错的方式，例如「缓存用内存、亲和却去连 Redis」，语义上自相矛盾。

### 副作用

| 行为 | 说明 |
| --- | --- |
| `Observe` | 写本地内存；若启用了共享则写共享存储 |
| `RunSharedSync` | 阻塞循环，周期拉取；未启用共享时立即返回 |
| 网络 | 仅共享启用时（Redis） |
| 磁盘 / 配置 | ❌ 不涉及 |
| 并发安全 | ✅ 全部方法 |

## 禁止事项

1. **不得在 M9 里 import M8。** 依赖方向必须保持 `M8 ← 无`、`M9 ← 无`（两者都是叶子）。`normalizedMessages` 的字节契约靠本文档与调用方的正确组合来保证。
2. **不得把「最后一条 user 消息」纳入前缀。** 会让哈希几乎不可能相同，亲和永远命中不了。这是本模块最关键的一条规则。
3. **不得把 `Weight` 改成布尔或去掉时间衰减。** M7 依赖连续值做奖励缩放；布尔值会让「刚缓存」和「十分钟前缓存」等价。
4. **不得在 `Weight` 里加网络调用。** 读路径必须零额外开销，共享数据的合并走 `SyncFromShared`。
5. **不得让共享存储故障影响本地目录。** `Publish` 失败只记统计，不返回给调用方当失败。
6. **不得把亲和记录存进 M8 的缓存键空间。** 必须用 `routecache:affinity:` 前缀。
7. **不得让 `Weight` 的返回值超出 0~1。** M7 把它当归一化奖励用。
8. **不得把 `Evicted` 与 `Pruned` 合并计数。** 两者含义不同（见上文）。
9. **不得在 M9 里做实例健康判断或选点。** 亲和只是「这个实例可能有这个前缀」，实例是否可用由 M4 / M7 判断。

越界时应怎么办：需要改变前缀提取规则（例如把 `tools` 也纳入前缀）→ 这是 M9 单模块改动，但**会改变亲和命中率**，必须同步更新本文档的规则描述与 `README.md` 的 P3 实测数据说明。需要亲和度之外的信号（例如 KV 命中率的真实反馈）→ M4 的 `BackendPrefixCachedTokens` 已经是这个信号，走铁律 5 讨论是否接入 M7 打分。

## 引擎 KV 事件

动态调度可在 `prefix.kv_events` 启用驻留块同步。默认关闭。读取 `BlockWeight` 时，健康事件视图按已确认的连续块前缀给分。驱逐、清空或首块缺失会立即降低该实例的亲和权重。视图断开或超过 `stale_after_ms` 时，读取原有 TTL 目录。请求转发成功后继续维护 TTL 目录，供降级使用。

```yaml
prefix:
  block_runes: 512
  kv_events:
    enabled: true
    mode: sse
    reconnect_ms: 250
    stale_after_ms: 5000
    max_confirmed_blocks: 65536
```

- `sse` 通过 `GET` 接收 `text/event-stream` 或 `application/x-ndjson`。在模型的 `endpoints[]` 可填 `kv_events_url`。省略时使用后端基址加 `/admin/kv-events`。同源订阅携带后端 Bearer 密钥。SSE 注释和 NDJSON 空行可续期。断开后重建视图，重连延迟按指数退避，上限 30 秒。
- `push` 使用网关 `POST /admin/kv-events`，复用管理密钥，接收单个 JSON 事件，成功返回 204。实例 ID 必须匹配路由端点，`model` 使用 `backend_model`。推送视图以收到合法事件续期，发布端可以定期发送快照。
- 三类事件为 `BlockStored`、`BlockRemoved`、`AllBlocksCleared`。每条包含 `type`、`instance_id`、`model`、`timestamp_ns`。存储和驱逐包含 `block_hashes`。每个实例与模型的 Unix 纳秒时间戳严格递增。推送时间戳冲突返回 409，较旧事件使当前视图失效。事件流与请求体单帧上限 2 MiB、普通事件最多 4,096 块。
- 可用 `BlockStored` 加 `snapshot: true` 原子替换集合，空快照表示零驻留。重连应先发驻留快照，随后按引擎顺序发增量。流启动时从空集合接收已知驻留块。拓扑身份变更、丢序和驻留上限溢出会使旧视图失效。
- HTTP 桥接收 vLLM 的存储、驱逐和清空语义，把事件转换为 RouteCache 当前块划分的键。Mock 和网关共享 `BuildBlockChain`，输入为归一化 messages、后端模型名和块大小。vLLM 原生哈希来自 token ID、父哈希及引擎附加键，桥接端须对齐哈希和驻留粒度。 vLLM 事件定义 · [vLLM 前缀缓存](https://docs.vllm.ai/en/latest/design/prefix_caching/)

```json
{"type":"BlockRemoved","instance_id":"ppu-1","model":"ppu32k","block_hashes":["block:812b1e"],"timestamp_ns":1795795200000000000}
```

管理鉴权的 `/debug/affinity` 返回 `kv_events[]`，字段为 `instance_id`、`model`、`connected` 和 `confirmed_blocks`。

[原生 vLLM 桥接](../../deploy/vllm_kv_events_bridge.py)订阅单个引擎的 ZMQ PUB，用有序的 SSE 或 NDJSON 投递 GPU 驻留哈希。原生事件的 `native:...` 键独立于网关文本前缀键。原生流更新驻留观测，路由沿用 TTL 亲和。启用原生哈希加权需要部署方验证与引擎一致的分词、模板、块边界、盐值和哈希算法。


## 变更记录

2026-11-28 新增实例级引擎驻留视图、SSE 与 NDJSON 订阅和管理推送。

2026-11-11：修复共享时间戳刷新导致 `Records` 无界累加的统计错误；新增无 Redis 依赖的重复刷新与 Forget 回归。目录前缀键增加硬容量，超额新键软丢弃、已有键可更新；共享发布采用 M0 装配的有界后台预算。压力回归验证 10000 个唯一前缀不越界、远端导入和实例记录有界，以及发布预算 1/3/16 下饱和不丢本地记录。

2026-10-09：消息 Token 估算移除整段字符串复制；Unicode/无效 UTF-8 输出对照及大内容零分配测试通过。未修改 `ExtractPrefix`、归一化或前缀哈希规则。

| 日期 | 变更 |
| --- | --- |
| 2026-09-20 | 首次编写。冻结契约：入参必须是 `cache.NormalizeMessages` 的产物（无类型保证的隐式字节契约，唯一的跨模块隐式耦合）；`ExtractPrefix` 纳入连续 system + 完整历史轮次、**排除最后一条 user 消息**、上限 `MaxPrefixTokens = 2048`、无共享前缀时返回空串、非法输入不 panic；`Weight` 返回 0~1 且随时间衰减、有统计副作用、不发网络请求；`DefaultTTL = 5min`；`Options.TTL <= 0` 回落默认值；共享键前缀 `routecache:affinity:` 与 M8 的 `routecache:l2:` 分离；Redis 采用「一前缀一 hash」以支持键级 TTL；共享为最终一致且 `Publish` 失败不影响本地；`Evicted` 与 `Pruned` 分开计数。 |

### vLLM 原生块对齐

可信映射将一个 RouteCache 累积前缀块映射至同一引擎修订、同一分词和模板下从根起算的一整条原生块哈希序列。RouteCache 块键由 `Directory.Blocks(normalized, routeModel).Keys()` 生成。选点读取 `Directory.BlockWeight`，只有映射中的所有原生依赖仍驻留时才计入该边界的分数。删除任一依赖会降低匹配分。流断开、超时或拓扑代际替换时回退至软目录。

桥接可通过 `--mapping-file` 加载可信文件。文件中的 `revision` 需匹配网关模型 `cache_revision`。原生块已到达后，桥接才发布 `NativeBlocksMapped`。推送模式也可通过已鉴权的 `POST /admin/kv-events` 提交同名事件。事件字段为 `instance_id`、`model`、`timestamp_ns`、`native: true`、`revision`、`block_hash` 和 `block_hashes`。

```json
{
  "revision": "example-v1",
  "mappings": [
    {"block_hash": "block:abc123", "block_hashes": ["native:0000000000000047", "native:0000000000000048"]}
  ]
}
```

映射提供方应使用同一实际引擎部署的完整前缀证据。相同文本在其他模型、聊天模板、适配器或缓存盐下需要各自的映射。常规原生事件订阅可在未提供文件时独立运行。
