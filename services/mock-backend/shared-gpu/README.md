# 两卡四副本共享资源 Mock

本目录属于 M13 仿真后端；实现、测试和 profile 契约见 `docs/interfaces/mock-backend.md`。旧单实例 Mock 使用原入口，本命令用于表达多个逻辑推理进程共用 GPU 的情形。

当前目标是 Qwen3.8-27B INT4，2 张 A100 80GB，共 160GB，每卡两个 TP=1 副本。Flash 指 FlashAttention-2；模型 ID 及量化 checkpoint revision 固定在 profile。物理 GPU 数量是 2，逻辑 HTTP 入口数量是 4。

```text
GPU 0 ── mock-1（独立队列、batch、缓存预算）
      └─ mock-2（独立队列、batch、缓存预算）
GPU 1 ── mock-3（独立队列、batch、缓存预算）
      └─ mock-4（独立队列、batch、缓存预算）
```

同卡两个副本轮流占用一个模拟 GPU 的 iteration 时间，不能各自获得完整卡的速度。每个 iteration 可推进一块 prefill 和已有 decode batch，完成/取消后新请求可加入后续 batch。上下文 KV 与线性注意力状态占用各副本缓存预算，不能借用另一个副本的空闲显存。

从项目根执行：

```powershell
python services/mock-backend/profiles/build_qwen38_a100.py
go run ./services/mock-backend/shared-gpu -profile services/mock-backend/profiles/qwen38-27b-2xa100-int4.json -mode plan -allow-estimated
go run ./services/mock-backend/shared-gpu -profile services/mock-backend/profiles/qwen38-27b-2xa100-int4.json -mode serve -allow-estimated
go test ./services/mock-backend/shared-gpu
```

默认 `-mode check`，不会启动服务。profile 的 loopback 地址决定四个监听端口；示例使用 19101–19104。服务提供 OpenAI 风格 chat streaming、health、metrics 和 status。旧网关按普通后端接入，无需修改生产路由逻辑。

`estimated` 表示硬件约束估算，不表示校准完成。profile 的算力与带宽上限有公开来源，计算效率、带宽效率、运行时预留和 round-robin 共享方式属于工程假设。完整公式、内存计算和来源见同模块 `profiles/MODEL.md`。真实请求长度轨迹可以驱动该模型，但结果不能直接声称为真实 Qwen/A100 的吞吐或网关收益。

`measured` profile 需要同模型版本、引擎版本、缓存 dtype 和共卡拓扑的原始测量文件与 SHA；字段和状态标签不能替代原始测量。`unmeasured` 或测试曲线不能通过 CLI 启动正常服务。

计量时应保留 profile、生成器及证据文件、二进制 SHA、拓扑、所有原始响应、节点和 GPU 状态。总并发属于客户端配置，各副本 `max_sequences` 只是局部上限，二者分别报告。
