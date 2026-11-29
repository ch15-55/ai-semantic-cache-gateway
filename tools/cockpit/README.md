# RouteCache Cockpit v3.0

<!-- 模块边界声明：M18 现场压测指挥台。接口文档 docs/interfaces/cockpit.md -->

Cockpit 是独立的 Go 服务，自带页面、三份 PPU32K YAML 模板和一份小型演练轨迹。打开 [127.0.0.1:18099](http://127.0.0.1:18099) 进入控制台。页面只请求同源资源。

## 启动

从发行包根目录执行。

Windows PowerShell

```powershell
.\cockpit.exe --listen 127.0.0.1:18099 --project-root .
```

Linux

```bash
./cockpit-linux-amd64 --listen 127.0.0.1:18099 --project-root .
```

`--gateway`、`--config`、`--runs-dir` 可指定初始网关二进制、站点 YAML 和归档目录。已配置的网关可直接监控。由面板启动的网关使用表单中的本机 HTTP 地址监听，并由面板负责退出。编辑和切换后的 YAML 保存为 `cockpit-runs/gateway-config-*.yaml`。正在运行的网关可通过「保存并重启」应用新配置。

凭据在拓扑表单内单独填写。网关业务密钥用于推理和业务诊断，网关管理密钥用于复位和管理拓扑。设置环境变量 `COCKPIT_ADMIN_TOKEN` 或使用 `--admin-token` 可保护写操作。页面里的令牌和服务内存里的业务密钥随对应页面或进程退出清除。证据包包含脱敏后的 YAML、网关日志、逐请求计量、CSV、JSON 摘要和 Markdown 战报。

## 现场流程

1. 保存拓扑并执行预检。对四副本推荐最小的已知 KV 容量。vLLM 的模型清单需声明 32768。当前 Mock 发布 `/health` 和 `/admin/status`，其模型规格显示为待核验。
2. 在网关运维中校验配置并启动或重启。开启网关 `metrics.enabled` 才有 Prometheus 指标。`metrics.latency_phases.enabled` 控制独立的分段归因接口。
3. 压测编排支持固定 RPS、固定并发和单副本扫档。开环达到客户端并发上限时记录欠发。停止只停止派发，随后按设定时限排空并归档。双臂分别复位，真实 vLLM 需要后端启用并确认前缀缓存复位。允许未确认复位时继续采样的对照会保留复位状态。 [vLLM 前缀复位接口](https://docs.vllm.ai/en/latest/api/vllm/entrypoints/serve/dev/cache/api_router/)
4. 使用 loadgen `i/at_ms/prompt/stream/warmup` 或 retest `id/scheduled_ms/payload/expected` JSONL。冻结轨迹按顺序各回放一次，选择保留派发时间后使用相对偏移。两臂使用相同的模型覆盖和请求体，并以实际请求体 SHA-256 逐条对账。
5. 监控页显示网关内部观测。30/20 实时条以保存的 Direct 客户端基线作现场参考。归档报表以两臂客户端 TTFT P99 和同回源配对平均 TPOT 核对阈值。报告列出 D12 样本覆盖和剔除原因。
6. 对话沙盒显示实际请求的响应头、流式输出以及可关联的受管网关访问日志。缓存交付时后端实例头允许为空。困难负例同时检查回源和预设答案。

## 现场操作

- 实时监控新增 KV Events、软 PD、SLO Goodput、Agent 工具策略和 L3 状态。监控快照通过 `GET /api/monitor` 提供。订阅 `GET /api/events?monitor=1` 可取得同一份 `monitor` 事件。
- 自动校准需先启动当前网关。向导探测所有副本，先确认重复类型与侧车算力，再在首副本上执行快扫。默认每档 12 秒（可设 1–30 秒），排空至少 15 秒。推荐并发取拐点和最小 KV 容量可容纳的 32K 槽数的较小值，再取 75% 向下取整，至少为 1。烟测针对当前网关。校验后的 YAML 与回执保存在 `cockpit-runs/autotune-*/`，应用按钮重启控制台托管的网关。
- 答辩剧场可连播或运行单幕。只有管理接口返回的实时拓扑与本机 Mock 校验结果一致时才执行故障演练。历史结果保存在 `cockpit-runs/theater-*/theater-run.json`。

## 校验

```text
go vet ./...
go test -race ./tools/cockpit/...
go build -mod=vendor -trimpath ./tools/cockpit
```

`e2e.py` 使用四个实际 Mock 进程以及实际网关和控制台二进制。Redis、BGE 和 Qwen 预检由隔离的协议测试服务响应。传入 `--browser-test <Chromium 路径>` 可额外运行浏览器联调，需已安装 Python 的 `websocket-client`。`e2e_v2.py` 进一步校验已构建的 Windows 二进制、Docker Redis Stack 与 Headless Chromium。
