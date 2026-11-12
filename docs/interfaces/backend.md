# 接口文档 · M3 上游适配

## 职责与边界

负责**与推理服务通信的传输细节**：发请求、收响应、探测健康、流式逐块转交、连接复用。

本模块屏蔽 vLLM / TensorRT-LLM / Ollama / 本项目 Mock 服务的差异——它们都提供 OpenAI 兼容接口，因此本模块对它们一视同仁。

**本模块不含任何调度、缓存、限流逻辑**，也不知道「该选哪个实例」——实例地址是调用方传进来的。

2026-10-29：`WithConnWait` 只在调用方传入接收器时用本进程的 `httptrace` 记录连接池等待。不传则请求路径不变。这个值不是后端时钟。

| 路径 | 允许读写 |
| --- | --- |
| `internal/backend/adapter.go` | ✅ 本模块 |
| `internal/backend/*_test.go` | ✅ 本模块 |
| `internal/api/` | ❌ 调用方 |
| `internal/config/` | ❌ 只读 `UpstreamConf`，不改 |
| `services/mock-backend/` | ❌ 上游对端（契约对端，不是本模块的一部分） |
| 其他一切路径 | ❌ 越界 |

## 对外接口

2026-11-11 错误脱敏补充：传输失败的可打印错误不回显不可信 `Location`、目标查询串或 userinfo（包括 net/http 在执行重定向回调前解析失败的路径）。内部原因通过 `Unwrap` 保留，`errors.Is` / `errors.As` 仍可判断取消与超时。

2026-11-11 安全审查：HTTP 推理和健康探测均拒绝自动跳转，返回可由 `errors.Is(err, ErrUpstreamRedirect)` 识别的错误，避免 307/308 将提示词转发到未配置地址；拒绝错误不回显跳转目标。非流式响应最多 32MiB，超过上限返回 `ErrResponseTooLarge`，不再把截断字节作为可用成功响应交给调用方。总超时、响应头超时、SSE 长流和连接回收语义保持。

2026-10-29 新增 NewHTTPAdapterWithDialLimit：仅约束跨上游同时拨号，不缩小在途容量、不重试失败连接；0保留旧行为，取消等待不访问网络，响应头/长流超时口径不变。

2026-10-14：可选明文 HTTP/2 适配器保留非严格单连接并发模式；服务端声明较小的MaxConcurrentStreams后，可在既有HTTP连接/建连上限内建立额外连接。默认单连接复用及小流上限下多连接并发均验证完整SSE，不改变客户端取消或响应头超时。

### `Adapter` 接口

调用方依赖的是接口，不是 `HTTPAdapter`。这样接非 HTTP 协议的上游（gRPC、Triton 等）时只需换实现。

```go
type Adapter interface {
    Do(ctx context.Context, endpointID, baseURL string, body []byte, stream bool) (*Response, error)
    Health(ctx context.Context, endpointID, baseURL string) error
}
```

| 方法 | 入参 | 语义 |
| --- | --- | --- |
| `Do` | `body` 是**已经改写好 `model` 字段**的完整请求体；`baseURL` 不含路径 | 发一次推理请求 |
| `Health` | — | 探测实例健康。返回 `nil` 表示 2xx |

**`endpointID` 的作用**：仅用于把「谁服务的这个请求」写回 `Response.EndpointID`，供日志与指标归因。M3 不用它做任何决策。

### 构造函数

| 接口 | 语义 |
| --- | --- |
| `NewHTTPAdapter() *HTTPAdapter` | 等价于 `NewHTTPAdapterWithTimeout(0)` |
| `NewHTTPAdapterWithTimeout(headerTimeout time.Duration) *HTTPAdapter` | `headerTimeout <= 0` 时用 **60 秒** |
| `NewHTTPAdapterWithPool(headerTimeout time.Duration, maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost int) *HTTPAdapter` | 指定全局/每主机空闲连接池上限；空闲容量 `<= 0` 沿用 512 / 64 默认。第四参数限制每主机拨号中、活动和空闲连接的总数，`0` 表示不限制。原两种构造函数保持原行为。生产容量由 M0 配置经 M12 装配传入 |

正数 `maxConnsPerHost` 同时作为适配器全部上游的并行拨号上限；只有创建新 TCP 连接占位，成功/失败/取消后释放，连接复用不占位。各主机活动/空闲总连接仍分别受原 Transport 上限约束。`0` 保留原无上限语义，排队拨号服从调用 context，Dialer 的5秒网络预算不变。

### 连接池与超时的关键取舍

| 参数 | 值 | 为什么 |
| --- | --- | --- |
| `http.Client.Timeout` | **刻意不设** | 流式生成长回答可持续数分钟。总超时会中途掐断连接并污染 TPOT 统计。超时改由 `ctx` 分级控制 |
| `ResponseHeaderTimeout` | 由入参决定（默认 60s） | **本项目最关键的超时**。没有它，一个「发出请求后不再回应的哑连接」会永久占住一个请求槽位。实测后果：吞吐从 60 掉到 12 req/s，10 分钟后全部 worker 卡死 |
| `DialContext.Timeout` | 5s | 连接建立上限 |
| `KeepAlive` | 30s | TCP keepalive |
| `MaxIdleConns` / `MaxIdleConnsPerHost` | 构造参数 `<= 0` 时为 512 / 64；M12 在配置为 0 时传入 8192 / 2048 | 空闲连接池；全局上限仍约束各主机合计空闲连接。活动连接数不设上限 |
| `ReadBufferSize` / `WriteBufferSize` | 32 KiB | 减少每个 SSE 块的系统调用。读缓冲不会为了填满而推迟已经到达的字节 |
| `IdleConnTimeout` | 90s | 空闲回收 |
| `TLSHandshakeTimeout` | 10s | — |
| `ExpectContinueTimeout` | 1s | — |
| `DisableCompression` | `true` | 流式响应需要及时把字节交给上层，自动压缩会引入缓冲 |
| `ForceAttemptHTTP2` | `true` | — |
| `Proxy` | `http.ProxyFromEnvironment` | 尊重 `HTTP_PROXY` 等环境变量 |

`ResponseHeaderTimeout` 的位置是刻意的：它只覆盖「发出请求 → 收到响应头」这一段，**已经开始传输的流式响应不受影响**。因此它既堵住了无限等待，又不会打断长回答的生成。

连接池容量只控制请求完成后保留的空闲连接，不限制活动连接、不引入排队、不替代 M7 准入。HTTP/1 并发超过每主机空闲上限时，多余连接在完成后被关闭，下一波需重新拨号；因此生产容量应依据实际并发由 M0 配置。两波各 80 条完整 SSE 的回归中，64 上限接受 96 条 TCP，512 上限接受 80 条 TCP；后者第二波全部复用，不代表 2000 RPS 已达标。

### `Request` / `Response`

```go
type Request struct {
    Model  string          `json:"model"`
    Stream bool            `json:"stream,omitempty"`
    Raw    json.RawMessage `json:"-"`
}

type Response struct {
    StatusCode int
    Header     http.Header
    Body       []byte        // 仅非流式可用（已完整读入）
    Stream     io.ReadCloser // 仅流式可用，调用方负责关闭
    EndpointID string        // 实际服务该请求的实例
}
```

| 字段 | 语义坑 |
| --- | --- |
| `Response.Stream` | **`Body` 与 `Stream` 互斥**，只会有一个非 nil。判定依据见下 |
| `Response.Body` | 上限 **32 MiB**；超限返回错误且无可用 Response，禁止以截断正文作为成功结果 |
| `Response.Header` | 已 `Clone()`，调用方可安全读写 |

**流式判定逻辑**（这是调用方必须知道的语义）：只有「调用方要求流式」**且**「上游响应的 `Content-Type` 以 `text/event-stream` 开头」时，才走流式。任一条件不满足都按非流式处理。

为什么：上游可能不支持流式而退回 JSON。若不加这层判定，上层会把一个完整的 JSON 当 SSE 转发出去，客户端解析必然失败。

### `Response.Close()` — 必须调用

```go
func (r *Response) Close()
func (r *Response) CloseWithReader(pre io.Reader)
func (r *Response) CloseInBackground(pre io.Reader)
func (r *Response) MarkStreamComplete()
```

`MarkStreamComplete` 仅在调用方识别到上游 `[DONE]` 后、向客户端写出结束标记前调用。此前客户端取消与 deadline 仍中止上游生成；此后 HTTP 尾部由既有字节/时间上限收尾，客户端结束读取不会抢先丢弃可复用连接。不能复活已经取消的生成，不改变响应头等待上限、非流式行为或错误归因；完成后仍必须关闭响应。

**`Close` 会尝试把剩余字节读干净**（字节上限 1 MiB，时间上限继承构造时的 `headerTimeout`；手工构造 `Response` 默认 60s）。计时器仅在进入 `Close` 时启动，不限制已开始的流式生成；正常 EOF 会及时停止计时器并归还连接池，异常上游在 `[DONE]` 后不发送 HTTP EOF 时，时间上限会关闭底层响应体以解除读取阻塞。字节上限本身不能限制无数据流的等待时间。这不是可选的清理动作，而是本项目影响最大的一个缺陷的修复：

SSE 调用方有缓冲读取器时必须同步调用 `CloseWithReader(reader)`，传入转发时使用的同一 reader；该方法先启动统一清理计时器，再读取缓冲尾部（最多 1MiB）及底层流（最多 1MiB），正常 HTTP EOF 仍可复用连接。`CloseWithReader(nil)` 与 `Close()` 等价。返回后才能 `ReleaseSSEReader`，不得先在调用方无时间限制地 `io.Copy`，也不得在收尾期间并发读或归还 reader。Transport 的 32KiB 读写缓冲及 SSE reader 池保持。

旧 `CloseInBackground` 保持异步兼容：只负责启动一次收尾，随后的 `Close` 不等待已启动的后台收尾；计时器同样覆盖 `pre` 读取。该接口没有后台完成通知，不适用于需要立即归还池化 reader 的路径。

> SSE 转发在读到 `data: [DONE]` 时就 return 了，而 HTTP 分块编码的结束标记（`0\r\n\r\n`）还没被读走。此时直接 `Close()`，`http.Transport` 判定「响应体未读完」，于是**丢弃连接而不是放回连接池**。
>
> 后果：每个流式请求烧掉一条 TCP 连接进入 TIME_WAIT。60 req/s × 1 连接/请求 ≈ 120 条/秒，Windows 默认动态端口约 16384 个、TIME_WAIT 约 120 秒，**约 136 秒后端口耗尽**，压测吞吐从 60 掉到 12 req/s。

| 语义 | 说明 |
| --- | --- |
| nil 安全 | ✅ `r == nil` 或 `r.Stream == nil` 时直接返回 |
| 幂等 | 同一 `Response` 只执行一次收尾；计时器与正常结束只关闭底层流一次 |
| 副作用 | 尝试读上游连接（最多 1 MiB，最多继承的收尾预算）、关闭连接；正常 EOF 可归还连接池，收尾超时会丢弃该连接 |

### request_id 透传

| 接口 | 语义 |
| --- | --- |
| `WithRequestID(ctx, id) context.Context` | 把 id 放进 ctx |
| `RequestIDFromContext(ctx) string` | 取出；**不存在时返回空串**（不报错） |

`Do` 会把 ctx 里的 request_id 写成上游请求头 `X-Request-Id`，便于全链路排查（上游若支持会写入自己的日志）。**ctx 里没有 request_id 时不设该头**。

### SSE 工具

| 接口 | 语义 |
| --- | --- |
| `FormatSSE(data []byte) []byte` | 封装成一条 SSE 事件：`data: <data>\n\n` |
| `SSEDone` | `[]byte("data: [DONE]\n\n")` |
| `IsSSEDone(line []byte) bool` | 判断一行是否为结束标记。**会 TrimSpace 后比较** |
| `NewSSEReader(r io.Reader) *bufio.Reader` | 构造 SSE 行读取器，**缓冲区 64 KiB**（单行上限 1 MiB 由读入方控制） |

### 客户端断开

| 接口 | 语义 |
| --- | --- |
| `ErrClientGone` | 哨兵错误：客户端已断开 |
| `IsClientGone(err) bool` | `errors.Is` 包装 |

**这是本项目的一条硬契约**：客户端取消**不是**服务端故障。调用方必须用 `IsClientGone` 把两者分开，否则会把一次并发倾斜误记成节点故障，进而误熔断一个健康实例（历史上踩过）。

### 本机拨号资源失败

`IsLocalResourceError(err error) bool` 仅识别包装链中的 `net.OpError.Op == "dial"` 且该拨号错误内部是精确资源 errno：`EADDRINUSE`、`EADDRNOTAVAIL`、`ENOBUFS`、`EMFILE`、`ENFILE`；Windows 另识别原始 Winsock `10048`、`10049`、`10055`、`10024` 和 Win32 打开句柄耗尽 `4`。不匹配错误文本；非拨号 errno、DNS（包括其内部 errno）、超时、连接拒绝、HTTP 503 均返回 false。

本机端口/缓冲/句柄耗尽仍是一次真实请求失败，调用方保留失败响应与失败统计；分类只用于避免把本机资源故障记成远端实例故障、触发远端熔断或施加实例惩罚。M3 不重试、不修改状态码、不修改指标，也不执行熔断决策。

### 常量

| 常量 | 值 |
| --- | --- |
| `DefaultChatPath` | `/v1/chat/completions` |
| `DefaultHealthPath` | `/health` |

`Do` / `Health` 内部对 `baseURL` 做 `strings.TrimRight(baseURL, "/")` 后拼路径，因此 **baseURL 末尾有没有 `/` 都可以**。

## 禁止事项

1. **不得设置 `http.Client.Timeout`。** 见上文取舍表。需要限制总时长请在调用方用 `context`。
2. **不得去掉 `ResponseHeaderTimeout`。** 去掉它等于把「哑连接永久占槽位」这个已修复的缺陷重新引入。
3. **不得在 `Do` 里做重试。** 重试是 M11 的职责（它知道还有哪些候选实例）。M3 只发一次。
4. **不得在 `Do` 里选实例或读配置。** 地址由调用方给。也不要 import M4 / M7 / M8。
5. **不得整体缓冲流式响应。** 逐块转交是 TTFT 指标成立的前提。任何「先收完再发」的改动都会让首 Token 延迟指标失去意义。
6. **不得让 `Close` 变回「直接关」。** 见上面的端口耗尽事故。
7. **不得把客户端断开归类为上游故障。** 保持 `ErrClientGone` 与 `IsClientGone` 的语义。

越界时应怎么办：需要新的协议适配 → 在 `internal/backend/` 内新增一个 `Adapter` 实现（同模块，可以直接做），并在「变更记录」登记；需要重试/熔断/选点 → 那是 M11 / M7 的职责，不要在 M3 里实现。

## 变更记录

2026-11-11：推理/健康探测拒绝重定向，不转发私密正文至未配置目标；传输错误打印值脱敏且保留内部原因链。非流式超出既有 32MiB 上限时返回 `ErrResponseTooLarge`，不再把截断前缀作为成功响应。

2026-10-14：验证服务端低流上限下适配器可扩展多条连接并完成全部SSE，默认无限制案例仍使用单连接。

2026-10-09：新增 `Response.MarkStreamComplete`，将 SSE 生成的客户端取消与完成后的有界 HTTP 收尾分开；正常 EOF 复用连接，生成中取消与异常尾部上限保持。

| 日期 | 变更 |
| --- | --- |
| 2026-10-08 | 传输增加 32 KiB 读写缓冲，减少每个 SSE 块的系统调用。不改变超时、空闲池默认值、压缩开关或 HTTP/2 尝试。 |
| 2026-09-20 | 首次编写。冻结契约：`Adapter` 两个方法；`body` 必须是已改写 `model` 的完整请求体；`baseURL` 不含路径；`Response.Body`（32 MiB 上限）与 `Response.Stream` 互斥且以 `Content-Type` 判定流式；`Close()` 必须读干净剩余字节（端口耗尽事故的修复）；不设 `http.Client.Timeout` 但必须设 `ResponseHeaderTimeout`；`ErrClientGone` / `IsClientGone` 区分客户端取消与上游故障；`Do` 不做重试、不选实例。 |
| 2026-10-08 | 新增 `NewHTTPAdapterWithPool`，将既有空闲池容量交由调用方配置；旧构造函数/default、响应头超时、SSE EOF drain、取消及活动连接准入语义保持。增加两波真实 SSE 连接复用、响应头超时与取消回归。 |
| 2026-10-08 | `Response.Close` 增加仅收尾阶段生效的时间上限，复用现有 `headerTimeout`，不增加配置项、不限制生成；正常 EOF 停止计时器，超时关闭底层流，关闭动作保证只执行一次。增加真实 `[DONE]` 后不发 EOF、超时前正常长生成及幂等回归。 |
| 2026-10-09 | 新增同步 `CloseWithReader`；清理计时器移到任何缓冲 reader drain 之前，覆盖 `[DONE]` 后 reader 等待 HTTP EOF 的阻塞，保留正常连接复用、一次关闭与生成阶段不计时。补齐 `NewHTTPAdapterWithPool` 第四参数活动连接总上限及 `0` 不限制契约。 |
| 2026-10-08 | 增加 `IsLocalResourceError`，精确分类本机 dial 端口/缓冲/句柄耗尽，避免调用方把此类真实请求失败误归因到远端；保留错误、失败统计和客户端取消语义。增加包装链、DNS、拒绝、超时、同文本及 Windows 原始 errno 回归。 |

| 2026-10-13 | 补齐已登记的 `MarkStreamComplete` 实现与生成/收尾 context 交接；生成中取消仍传播，终止标记后的取消不打断有界 HTTP drain。启用真实连接复用与 deadline 回归。 |

| 2026-10-13 | 正数连接预算同时约束跨上游冷连接拨号并发，避免 Windows 同时创建数千 socket；补齐多主机竞争、排队取消与错误后容量释放回归。 |

### 可选明文HTTP/2

`NewHTTPAdapterWithHTTP2(headerTimeout, maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost, unencrypted bool)` 在原连接/超时构造上显式启用HTTP/2复用；false完全沿用旧行为。true时http地址使用prior knowledge，HTTPS使用HTTP/2，目标必须支持该协议，无静默HTTP/1降级。每个流仍独立取消、读取与收尾，连接预算限制TCP连接，不等于HTTP/2在途流数；M7准入继续限制实际请求。SSE事件、生成计时和工作量不变。真实20路在途流在预热后共用1条TCP连接的回归通过。

| 2026-10-13 | 增加可选HTTP/2构造与真实并发流复用回归；原构造/协议默认值保持。 |
