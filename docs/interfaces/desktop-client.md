# 接口文档 · M18 原生桌面验收客户端

## 职责与边界

`desktop/RouteCache.Desktop/` 为 Windows x64 WPF/MVVM 客户端，包含原生控件、图表、输入校验和管理 API 客户端。只通过 M17 服务工作；不在桌面发起模型负载、启动本地开发服务器或引用 WebView。0.3.0 只允许调用安装包 M17 的受控本机 Mock bootstrap，由 M17 持有网关与任务 Mock。安装器属于 M15，CI 属于 M16。

## 对外接口

API v1、DTO、时间与输入边界见 [桌面 API 合约](../desktop-acceptance/api-contract.md)。M17 认证密钥可由用户输入，本地保护存储；上游模型认证只在接入提交时发往服务端，不作为普通桌面配置持久化。开始使用稳定幂等键；网络恢复只重新订阅或查询旧身份。停止发放与有限排空由服务端控制。

真实模型/Mock 自定义测试的来源、参数、工作单位与当前状态清晰区分；回放是独立入口。标准对照无已批准准入时只读说明，不产生正式通过判定。图表与响应预览有界；无观测显示缺失，不生成假数据。活动任务关闭窗口需明确选择留后台、停止排空或取消关闭。

真实模型并发输入依据当前 `health.max_concurrency` 校验：缺字段或非正值兼容旧服务上限 200；正值遵守服务器且客户端最高 300。每次开始先刷新 health，再校验上限，通过前不保存 pending 或发送 create。Mock 高级 `max_inflight` 仍为 1–200，网关与 Mock 阈值没有随桌面并发上限改变。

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

### 0.3.0 本机 Mock 演示

新安装默认进入一级左导航「Mock 测试演示」。四类原生场景卡为 normal/cache/backpressure/failure；默认并发 2、30 秒、总请求 64，两条可编辑输入模板。手动输入每行一条，TXT/JSONL 使用既有严格 UTF-8 有界解析。基础区仅路径/并发/时长/总请求；重复比率、唯一 seed、工作单位时延、容量、队列与三类受控注入位于折叠高级区。所有 Mock 路径（包括旧自定义页）并发不超过 min(服务器能力,200)，201 明确拒绝；真实模型 300 能力不回退。failure 默认 429=.2、503=.2、500=0；三比例之和≤1，受控 503 与容量拒绝不混称。

独立演示使用 M17 的短演示参数：基础首字 30ms、生成间隔 2ms/工作单位、输出 16–32 工作单位、排队上限 100ms、前缀缓存容量 0；背压卡额外设排队增量 100ms、上限 500ms。初次打开和场景切换均应用此本任务预设，避免将旧自定义 Mock 的较长排队预算套入 64 请求/30 秒的一键流程。旧 MockConfig 默认值及后端预算校验不变。安装后 CI 逐卡提交默认 preview，要求四种完整计划都被实际管理服务接受，不在客户端复制后端预算公式。

M17 契约唯一来源为 [Mock demo API v0.3.0](../desktop-acceptance/mock-demo-api.md)。客户端调用 `/mock-demo/capabilities`、`/preview`，显示服务端展开的 NEW 编号、源身份与 REPEAT 引用、计划真实重复比率、时间及 hash；提交服务端 `normalized_request`，不复制计划、排压或测量逻辑。多模板必须全部被服务端接受，不静默截断。实际 HIT 与计划重复比率独立呈现。

一键启动仅校验并调用 `<安装根>/local-demo/acceptance-manager.exe -desktop-mock -desktop-state <本用户私有绝对目录> -desktop-bundle <安装根>`；默认 state 为系统 LocalApplicationData 下 `RouteCache/Desktop/MockDemo`。manifest 四组件的 SHA256/字节数在启动前核对；复用 `<state>/runtime.json` 前核对版本、manifest hash、manager/gateway 的实际 PID/OS 启动时间/可执行路径/摘要，再用自动生成的私有管理 token 核对 authenticated health.resource_id 与 capabilities.runtime_owned。未知旧进程/过期记录不接管、不强杀、不重写；组件缺失、校验/权限/冲突与 35 秒无就绪记录均给出具体原因和修复动作。用户无需 API Key。运行 token 只读私有文件并复用既有 DPAPI session，不进入报告或命令行。

单次演示使用 MainViewModel 现有唯一 task 创建/幂等存储、SSE、快照、图点恢复、请求详情与导出路径。串行比较只调用 M17 `/mock-demo/comparisons`、按秒查询及 `/stop`；持久比较 id/key/body，响应丢失保留同键，发现两个 task id 后复用相同任务观察器。比较与任务的活动、操作进行中及未确认身份共同锁定连接/配置/模型资源/新任务；用户已连接的真实活动任务禁止切换本机服务。关闭窗口沿用后台继续/停止排空/取消；后台不会杀服务。重开先证明 descriptor 所属再恢复原 task/comparison，不重发。空闲「关闭本机服务」只调用 M17 runtime shutdown，升级前等待 descriptor 由所属服务清除。

原生趋势直接绘制 SSE/points 的 TTFT P50/P95/P99 与 started/completed/success RPS；实际 HTTP 在途、Mock decode P99 ms/工作单位、成功/失败/未完成/未派发、429/503与完整账本、实际缓存层均消费现有快照。请求节点仅依据真实采集事件亮起，Mock 排队与网关排队分开，网关未观测仍未知。进行中为暂定，停止封存与 performance_valid=false 分开保留。比较仅显示 M17 comparable/reasons/原始改善率，负数不截断，不声称正式 D/O 或真实模型/GPU性能。

新增 `--ci-mock-demo-scenario <absolute-output-dir>` 与旧 CI 场景并存，仅认可既有 GITHUB_ACTIONS/fixture 双门禁；使用安装目录真实组件与 output/private 独立状态，检查原生入口、计划、运行观测、200 边界、具体启动错误、停止归账、历史、报告与空闲 shutdown。`mock-demo-scenario-receipt.json` 分列实际 checks、失败与原生 WPF 渲染截图 hash/实际视口/DPI；四比较由 M15 独立真实 HTTP 场景核验，UI receipt 明确 not_run_by_ui_scenario。private 目录不得上传 artifact。

空闲 shutdown 在请求期间锁定新的演示操作；收到 `state=stopping` 确认后才清除闭合引用并取消/断开本机观察连接。服务端拒绝时保留身份及具体错误。CI 不通过 async-void 命令忽略关闭错误：先要求命令可用，再等待同一关闭方法与 runtime marker 清除；回执记录关闭前后非秘密状态，接受但 marker 未清除与命令不可用分别报错。原生截图可在专属 CI 内通过 WPF 滚动到指标、趋势和请求链路区域，记录实际滚动偏移与可见区域身份；不操作本机鼠标键盘，仍为 WPF 控件渲染而非物理屏幕截图。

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

2026-11-02：0.3.0 新增一级本机 Mock 演示、受控安装 runtime、M17 服务端计划/串行比较、全局活动锁、原生实际趋势与完整分母；新增纯客户端 self-check 和显式安装包原生场景源码。构建、自检、UI 与实际负载由 root 串行验证，本代理未执行。

2026-11-02：本机切换门禁补齐尚未连接时保存的未知 task/标准 run/比较与全部 pending：原所属目标未核对时不调用 bootstrap、不创建任务、不改目标或清 session。仅已校验的同一 owned descriptor 可恢复旧身份；活动身份恢复后继续锁定新创建。认证空闲 shutdown 成功才清已关闭引用，避免正常关闭服务后重开被旧闭合引用永久阻塞。新增六类纯客户端无启动/无create/无清身份回归源码，未执行。

2026-11-02：保留 38ad77b 安装后默认 preview 的时长不足失败；独立演示改用 M17 已定义的短演示配置，并用实际管理服务逐卡验证默认完整计划。全局 Mock 默认、冻结参数及服务端预算门槛未改；修复需由同候选安装 CI 验证。

2026-11-02：保留 7f62239 安装后 shutdown 超时及最终二次 Dispose 异常证据；桌面关闭改为收到 stopping 后取消观察连接，MainViewModel 释放幂等；CI 直接等待相同关闭方法并记录具体前后状态，补充真实滚动视口内的指标/趋势/链路渲染。未加长关闭时限，待同候选 CI 执行。
