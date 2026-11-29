# M19 ONNX 嵌入侧车

## 职责与边界

默认部署在 CPU 上运行 BGE-small-zh-v1.5 INT8。使用相同接口可加载 E5 等具有兼容输入和输出的本地 ONNX 模型。
网关通过 HTTP 调用侧车。侧车独立持有 ONNX Runtime 会话、两条有界队列和在线 2 ms 微批窗口。在线队列最多 128 项，后台最多 4 项。HTTP/1.1 有独立的 512 个 TCP 连接槽和 2 秒空闲读超时。

## 对外接口

- `GET /health` 在预热后返回 200，字段包括 `model`、`dim` 和 `pooling`。
- `POST /v1/embeddings` 接受所配置的模型名和字符串或最多 32 条文本。按请求顺序返回预热推导维度的 L2 归一化向量。
- 请求头 `X-RouteCache-Embedding-Priority` 缺省为 `lookup`。显式的 `background` 请求接受 1–4 条文本并独立排队。在线队列为空时，侧车提供 4 ms 让路窗口。窗口内到达的在线请求优先派发。持续空闲时，后台队列按 FIFO 合批，每次 forward 最多 4 条文本。正在执行的 ONNX forward 持续到完成。
- 请求头 `X-RouteCache-Embedding-Timeout-Ms` 使用整数毫秒，缺省与上限均为 3,000。过期的排队项跳过推理。
- 支持 Content-Length 和有界 chunked。每个请求体上限为 256 KiB，单条输入默认最多 512 个模型 token。队列饱和或等待超时返回 503，调用方按 L3 查询预算回源。
- 构建固定模型版本并校验两份资产的 SHA-256。可用构建参数 `HF_ENDPOINT` 选择下载站点。容器启动时也会校验挂载到 `/opt/bge` 的两份资产。自定义容器模型可通过环境变量 ROUTECACHE_EMBEDDING_SHA256 设置其校验清单，并传入模型目录和池化选项。

- `--model-name` 配置对外模型名。直接启动时必须提供，容器入口缺省使用 BGE。`--onnx-file` 可指定文件，省略时依次尝试模型目录内的 `model_int8.onnx` 和 `model.onnx`。
- `--pooling cls|mean` 选择首个有效 token 或按 attention mask 求均值。`--query-prefix` 应用于每条输入，E5 使用 `query: `。`--max-length` 的缺省值为 512。
- `--provider` 默认使用 CPUExecutionProvider，可显式选 CUDAExecutionProvider。CUDA 依赖由 ONNX Runtime 部署提供。
- SIGINT 和 SIGTERM 停止接收连接、排空已接纳的任务并结束在线线程。推理异常记录堆栈，客户端收到固定 JSON 错误。

## 禁止事项

- 仅在 Compose 私网提供端口。日志不保留输入文本。

## 变更记录

- 2026-11-29 增加多模型配置、掩码均值、分块请求、结构化日志和优雅停机。

- 2026-11-22：后台请求支持最多四条文本并在短暂空闲后合批，在线请求优先派发。

2026-11-22 HTTP 连接槽与推理队列解耦，线程启动失败时归还连接槽。支持镜像下载源与经 SHA-256 校验的本地资产挂载。

2026-11-22：为在线和后台请求设置独立队列，并在 ONNX 开始前剔除过期工作。

2026-11-21 新增 ONNX INT8 侧车和有界微批。
