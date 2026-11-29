# 接口文档 · M18 原生桌面验收客户端

历史原生客户端接口留档。现行发布包的评审入口见 [Cockpit](cockpit.md)。

## 职责与边界

`desktop/RouteCache.Desktop/` 为 Windows x64 WPF/MVVM 客户端，包含原生控件、图表、输入校验和管理 API 客户端。只通过 M17 服务工作；不在桌面发起模型负载、启动本地开发服务器或引用 WebView。安装器属于 M15，CI 属于 M16。

## 对外接口

历史 API v1、DTO、时间与输入边界归档于 `docs/desktop-acceptance/api-contract.md`。M17 认证密钥可由用户输入，本地保护存储；上游模型认证只在接入提交时发往服务端，不作为普通桌面配置持久化。开始使用稳定幂等键；网络恢复只重新订阅或查询旧身份。停止发放与有限排空由服务端控制。

真实模型/Mock 自定义测试的来源、参数、工作单位与当前状态清晰区分；回放是独立入口。标准对照无已批准准入时只读说明，不产生正式通过判定。图表与响应预览有界；无观测显示缺失，不生成假数据。活动任务关闭窗口需明确选择留后台、停止排空或取消关闭。

并发输入依据当前 `health.max_concurrency` 校验：缺字段或非正值兼容旧服务上限 200；正值遵守服务器且客户端最高 300。每次开始先刷新 health，再校验上限，通过前不保存 pending 或发送 create。Mock 高级 `max_inflight` 仍为 1–200，网关与 Mock 阈值没有随桌面并发上限改变。

模型主入口为服务器本地模型：调用 `GET /local-models/hardware` 与 `GET /local-models` 展示服务器 CPU、内存、GPU 检测、已安装引擎、允许根目录和实际登记状态。`POST /local-models/scan` 的根目录属于服务器，客户端限制候选 1–64、深度 0–3，并显示错误和截断提示。选择受支持候选及已安装引擎后向 `/local-models/register` 发送明确候选 ID、路径、显示名、用途、设备、上下文与引擎；不下载权重或安装驱动。扫描、登记、进程启动、健康、网关验证分别呈现，只有 ready 且 registered/process_started/healthy/gateway_verified 均为 true 才显示就绪。`POST /{id}/start` 202 只表示异步启动已受理，最多按秒查询 180 次后保留未知状态；`/stop` 停进程，`DELETE /{id}` 204 后刷新，只移除登记并保留权重。`/logs?cursor` 按不透明游标获取，桌面显示最多 400 行及 65,536 字符末段。所有改变服务器资源的模型操作遵守活动任务/pending 锁，断开连接会清除旧服务器硬件/模型状态并取消轮询。已有 HTTP 模型 Base URL/API Key 接入保留为折叠的可选入口。

真实 TPOT（及其明确标识的封存回放）只使用服务端记录的 `snapshot.token_observation_profile=visible-logprobs-bytes-v1`、有效请求级样本、`unit=ms/token` 和有限非负 P99。界面展示 `metric_set.tpot.label` 的 token bytes/usage 核对与分块接收时序估算语义，并明确额外 logprobs 响应开销；回放明确保留源任务观测开销且本次不发送模型请求。不提供勾选信任未知模型的开关。`tpot_unavailable_reasons` 保留缺测原因，无可靠观测仍显示生成窗口。Mock decode 始终为 ms/工作单位。缓存层分解只读取 `cache_hits_by_layer` 与 `unknown_layer_hits`；旧服务缺字段显示未提供，不把无层级 HIT 推断为 L3。

报告原始 `accounting_sealed`、`performance_valid`、`diagnostic_report` 分列保留。`control.outcome=aborted` 且 `accounting_complete=true` 与封存为真时，说明已停止并完整归账、性能窗口未完成；不会把正确的 performance_valid=false 误说成归账封存失败，也不会改写成正式性能通过。存在 `diagnostic_report=true`、非空审计/控制错误或未知请求时优先显示诊断问题，不用主动停止文案掩盖。

标准准入页消费 `/standard/capabilities` 与 `/standard/approvals`；从用户明确选择的本地文件读取最大 8 MiB 严格 UTF-8 JSON，原样提交 `routecache-standard-bundle-v1` Ed25519 envelope（`key_id,payload_base64,signature_base64,files`）至 `/standard/import`。桌面只检查大小、编码与顶层形状，签名原始字节、绑定、资产哈希与时效由服务器完整验证；confirmed、tentative、blockers 分开显示。材料 verified、`execution_admitted`、部署 `deployment_authorized` 和 `start_enabled` 独立呈现。开始前再次查询，只在均满足时调用专用 `/standard/approvals/{id}/execute`（空 JSON 与持久幂等键）；响应丢失恢复同服务器、批准身份和键，不另建运行。只在 DPAPI session 保存批准 ID、幂等键与 run ID，原批准材料和私钥不进入本地配置或普通报告。

`/standard/runs`、`/{id}`、`/{id}/stop` 与 `/{id}/result` 支持原生历史、约 1Hz 观察、停止排空及有界原始结果预览。queued/running/stopping 与未知待核对身份保持全局连接、输入、模型资源与新任务锁；关闭时同样选择后台继续、停止排空或取消。重连仅查询原 run，interrupted 不重新派发。界面逐项保留材料验证、部署授权、归账封存、runner 原始 nullable validity 与 verdict，不从 completed 推导 PASS。当前缺少真实独立准入时按钮禁用，通用自由输入 task 路由始终拒绝标准执行。

连接仅在当前目标及令牌验证成功后可用。编辑任一连接字段会立即释放旧 HTTP 客户端并禁用创建；异目标连接失败不会回退到旧服务器。连接页显示实际已验证目标。活动任务及未确认幂等请求期间，连接字段、全部输入/参数、导入/清空/校验及 Mock 预设同时在界面和 ViewModel 锁定；幂等恢复仅指向保存的同一服务器。

SSE 重连前通过有界 `/points?limit=3600&after_sequence=<实际最后点序号>` 恢复观测，并按真实 point.sequence / elapsed_seconds 去重。范围元数据见 M17 API 契约；snapshot_sequence 不作为已恢复点游标。窗口丢失、旧格式无序号、恢复失败或真实时间间隔缺口必须明确标记；原生图表在 gap_before 处断开线段，不插值补造缺失数据。序号超前时只读重新获取无游标保留窗，不创建新任务。

专属 hosted CI 可显式使用 `--ci-ui-scenario <absolute-config.json>`，要求 `GITHUB_ACTIONS=true`、`ROUTECACHE_CI_UI_FIXTURE=routecache-ci-ui-dedicated-v1`，配置 `fixture_id` 一致且服务器为已开放 Mock 的 dedicated loopback 资源。认证只从 `token_file` 私有文件读取，不放命令行。正常启动不进入该分支。配置含 `server_url,token_file,output_dir,session_file?,width,height,render_dpi,phase,mode,expected_task_id?,previous_process_id?`。`mode=full` 执行实际连接、原生配置、Mock 设置、通过网关 Go loadgen 的数据面板/请求正文、停止归账及历史；`mode=restart_history` 用前次同一私有 session_file 验证新进程恢复指定历史身份。

截图为原生 WPF RenderTargetBitmap 的 `native-wpf-app-render`，非 OS 屏幕截图；每图记录真实视口、像素、Actual Window DPI 与 SHA256。`render_dpi` 只是导出目标，不冒称 Windows 系统缩放。`phase=before/after` 仅标记相应实际运行，不能生成虚构前后图；本轮先运行 before，真实图审阅后才决定美化。`scenario-receipt.json` 的 success 仅在实际场景/归账有效性均满足时为 true；失败仍保留已有图和失败记录。`run_report_valid` 仅指 UI 场景报告核对，要求 sealed、无诊断/审计/未知请求、FINALIZED、输出关闭、控制接受、无排空超时/停止后派发及账本等式；`aborted` 双方 performance_valid=false 可验证完整停止流程，`completed` 则要求双方为 true。回执另列报告原始 sealed/performance/diagnostic/outcome/audit 字段，重启场景也读取原报告重新核对。该模式不证明正式性能、键盘与关闭对话框已验收。

CI 配置 width/height 指窗口外框 DIP。CI-only 的自有窗口 max-track hook 允许真实窗口超出 hosted 桌面默认跟踪限制，不修改系统显示设置；每次截图均用 GetWindowRect/GetClientRect 和 WPF 实测尺寸交叉验证。外框达不到请求值（容差 1 DIP）则失败，不以请求值冒充实测。截图报告 outer_width_px/outer_height_px、client_width_px/client_height_px、outer_width_dip/outer_height_dip、window_geometry_verified；现有 viewport_width_dip/height_dip 指实际内容区。PNG 尺寸应为 ceil(viewport × render_dpi / 96)，并非窗口外框尺寸。根视图背景与基础 Window 样式显式指定，RTB 以不透明画布承载实际原生视图，不将透明背景显示为黑色。

自有 hook 不吞掉 WM_GETMINMAXINFO，允许 WPF 读取修改后的跟踪范围更新自身 Measure/Arrange 缓存。native resize 后只使真实 Window/Content 布局失效并重新排版，不单独把 RTB 内容按目标尺寸拉伸。Window 的 WPF 内层 BorderThickness/Padding 显式为零（OS 原生窗框仍保留），建立实际内容区等于 client 的契约。失败 receipt 额外保留 Window 的 Width/Actual/RenderSize、内容 Actual/RenderSize、PresentationSource.RootVisual 的类型/RenderSize，以及内容相对它的真实 offset；未知 offset 为 null，尺寸门禁不放宽。

## 禁止事项

不得绕过网关、把 SSE 分块当 tokenizer token、平均多个 P99、用配置并发代替 HTTP 在途，或把 Mock/回放数据包装为真实模型验收。不得在未授权的当前压测主机执行预览与构建。

## 变更记录

2026-11-02：独立开发树登记 M18，版本 0.2.0 candidate。源码与 CI 定义不构成运行、安装、高 DPI 或真实截图通过证据。

2026-11-02：候选连接身份失效/任务参数锁定与有界图表恢复修复；新增 fake HTTP / ViewModel / 点序列回归源码，待独立 Windows CI 执行，本机不构建、不运行自检或界面。

2026-11-02：增加服务器能力并发上限、本地模型主入口、可靠 token 观测门控、缓存层级缺测及主动停止文案；新增边界、锁定、状态和 API JSON/204 适配回归源码。新能力待独立 Windows CI 运行；本轮没有本机执行或美化后截图通过声明。

2026-11-02：修复 CI 原生场景误拒完整主动停止，分列性能标志并加严账本/审计门禁及标准拒绝检查；本地模型异步响应绑定原连接和所选记录，同 ID 轮询保留有界日志及游标。仅静态检查，构建与场景待隔离 CI。

2026-11-02：补充开始前能力刷新与无待确认身份/无创建负向回归、本地模型延迟响应与同 ID 刷新回归源码；token TPOT 核对单位，回放明确为源任务观测。待隔离 CI 执行，未新增本机运行结论。

2026-11-02：按 M17 冻结签名 envelope 和专用标准运行契约接入导入、准入刷新、执行幂等恢复、全局锁、停止与原始结果；新增回归源码。依据第一候选真实 CI 图调整表格分隔与指标说明层次，扩展只读本地模型/标准页截图。源码检查不构成新候选的运行或视觉通过证据，144 DPI 导出不等同 OS DPI。

2026-11-02：真实模型页截图暴露未配置资源的 null 集合兼容问题；M18 将硬件/登记返回的可选 null 集合显示为空，明确无 GPU 记录、无允许目录或无可用引擎，不推断就绪。新增 null HTTP fixture 回归，原生场景须核对整页刷新完成且无通用操作失败，不能只凭部分硬件文字与截图判通过。待同候选 CI 复验。
