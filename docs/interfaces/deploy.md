# 接口文档 · M15 部署与运行

## 职责与边界

负责把可执行程序变成**可复现的运行环境**：镜像、编排、监控模板、一键启动脚本。

它定义了「改完怎么生效」——这是 agent 最容易搞错的事。因此本模块的契约重点是**端口、服务名、挂载与参数**，而不是代码。

| 路径 | 允许读写 |
| --- | --- |
| `deploy/Dockerfile`、`docker-compose.yml`、`docker-compose.review.yml`、`start.ps1`、`start.sh`、`README.md` | ✅ 本模块 |
| `deploy/prometheus/`、`deploy/grafana/` | ✅ 本模块（但看板引用的指标名属 M2，改名必须两边同步） |
| `cmd/`、`services/`、`tools/` | ❌ 被构建的对象 |
| `config/config.docker.yaml`、`config/config.review.yaml` | ❌ 属 M0（本模块只挂载/拷贝它） |
| `internal/` | ❌ 完全不涉及 |
| 其他一切路径 | ❌ 越界 |

## 对外接口

### 独立一键 Mock 演示（0.3.0 candidate）

Windows 安装包与 portable 均完整包含原生 WPF、自包含 .NET 运行库，以及 `local-demo/acceptance-manager.exe`、`gateway.exe`、`loadgen.exe`、`mock-backend.exe`。终端用户无需源码、Go/.NET SDK、PowerShell 7、模型、GPU、API Key 或外网下载。M18 启动已安装 M17；M17 持有自有动态 loopback 网关与逐任务 Mock，不使用 CI fixture 作为产品入口。CLI/HTTP 见 [Mock demo 契约](../desktop-acceptance/mock-demo-api.md)。

`local-demo/runtime-manifest.json` 固定 `schema=routecache_local_demo_runtime_v1`、`version=0.3.0`、真实 `source_commit`；`files` 精确登记四角色 `manager/gateway/mock/loadgen` 的安装根相对 `path`、`version`、`bytes`、`sha256`。`gateway_config` 同样登记模板 `path/bytes/sha256`。构建先验证源码身份，再用 Go 1.27.1 编译四程序，随后生成 runtime manifest、完整 release manifest 和包 SHA256；build dirty 状态与源树 SHA 单列，不把 HEAD 冒充工作树全部内容。Linux 服务包同时升级 0.3.0，保持 M17 后端 API；无 `.git` 重建保留 captured candidate commit，独立记录 lineage base commit。

模板唯一归属 M15：`deploy/acceptance/gateway-desktop-mock.yaml` 打包为 `local-demo/gateway-mock.yaml`。仅有 `{{LISTEN}}`、`{{MOCK_URL}}`、`{{GATEWAY_KEY}}`、`{{ADMIN_KEY}}`、`{{RESOURCE_ID}}` 五个字面占位；LISTEN 为自有 loopback `host:port`，MOCK_URL 为自有 loopback HTTP URL，随机 keys/RESOURCE_ID 使用 YAML-safe ASCII。M17 验证模板 bytes/hash 后替换并写私有配置；不得复制另一份默认网关模板或把随机密钥写入安装包。L2 为进程内存，L3 禁用，缺失观测保留 unknown。

安装器保持 0.2.0 的产品 AppId `67A64DD6-D0FB-44DC-B3FC-68687AB0B428`，不删除 session/用户导出。`%LOCALAPPDATA%/RouteCache/Desktop/MockDemo/runtime.json` 存在时拒绝安装升级/卸载；用户通过桌面空闲关闭本机服务，未知/遗留 marker 不自动删除或杀 PID。`CloseApplications=no` 避免安装器自动终止活动任务。CI 安装验证只声称实际执行的同版本升级；跨版本人工安装结果另列。

使用见 [Mock 演示指南](../desktop-acceptance/guides/mock-demo.md)。版本号/工作流存在不表示执行成功；0.3.0 必须取得同候选安装、完整四程序、截图与原始回执，旧 5c07abf/5cd 包不标为 current main。

### 独立桌面验收产品打包（0.2.0 candidate）

`deploy/acceptance/` 负责自包含 Windows x64 安装/便携包，以及 Linux x64 预构建服务端安装包。独立 CI 为 `.github/workflows/desktop-acceptance.yml`，不替代原 repository-hygiene 流水线。评委无需源码构建或 SDK；发行包应含 gateway/loadgen/Mock/管理服务、固定版本运行依赖、图标、快捷方式、卸载入口、大小及 SHA256。

Linux 默认配置/数据/程序分别为 `/etc/routecache-acceptance`、`/var/lib/routecache-acceptance`、`/opt/routecache-acceptance`，systemd 独立服务；gateway/manager/Mock 只使用所属专属端口，不接管既有进程。默认 offline/shared 禁止真实启动与模型探测；显式专属 Mock 安装后由管理服务持有资源租约，逐任务启动自有 Go Mock 子进程并健康检查，不依赖外部模型、GPU 或向量库。L3 未配置必须标缺失，不能假命中。升级保留配置及数据；卸载默认保留用户数据，仅处理安装器记录归属内容，有活动任务或未清租约时拒绝升级/卸载。

管理接口必须认证，非 loopback 接入经 HTTPS ingress；密钥随机生成并以私有文件保存。构建、UI 截图、交互安装验收单独记状态，CI 文件存在或 runner 分配不构成任何通过结论。

变更记录：2026-11-02，新增 0.3.0 完整 Windows Mock 演示 runtime/模板/哈希、同产品升级与活动归属保护；代码待同候选隔离 CI 和安装交互验收，不修改历史正式协议。

服务器本地权重入口通过 `local_model_roots/local_engine_manifest/local_port_start/local_port_end` 显式配置；新安装广告自定义并发最高 300，网关实例与 Mock 容量不变。独立 CPU 引擎包固定 llama.cpp b7626，生成模型测试权重不进入默认包，用户权重不上传或默认下载；配置与操作见 `docs/desktop-acceptance/guides/local-models.md`。桌面与服务包均附该指南，卸载保留模型文件。

`deploy/acceptance/l3/` 提供独立 Linux x64 CPU 资源包：llama.cpp b7626、Qdrant 1.15.1、固定 BGE embedding/reranker 与完整 SHA256/许可证。安装、进程归属、健康/实际探测、网关 overlay、停止、升级与保留数据卸载独立验证，不借用原资源。默认语义预算/阈值不变；隔离正确性场景的较宽预算必须单列，不能当作性能达标。manifest 严格校验所有 payload 文件，Python 入口禁写 bytecode，避免运行时生成未登记文件。

变更记录：2026-11-02，补充本地模型与独立 L3 资源交付接口；Mock 候选 `807c100` 已在隔离 CI 通过，后续能力须以各自同候选回执为准。

变更记录：2026-11-02，新增独立桌面验收打包契约；本候选尚未实际构建或安装，见 `docs/desktop-acceptance/validation-status.json`。

### Dockerfile

| 属性 | 值 |
| --- | --- |
| 构建阶段 | `golang:1.27-alpine AS builder` |
| 运行阶段 | `alpine:3.20` |
| 构建方式 | 静态二进制，`-trimpath -ldflags "-s -w"` |
| 产出二进制 | `/out/gateway`、`/out/mock-backend`、`/out/loadgen`、`/out/baseline` |
| 默认入口 | `ENTRYPOINT ["/app/gateway"]`，`CMD ["-config", "/app/config/config.example.yaml", "-listen", "0.0.0.0:8080"]` |
| 健康检查 | `wget -qO- http://127.0.0.1:8080/healthz` |
| 镜像内配置 | `config.example.yaml`、`config.docker.yaml`、`config.review.yaml` 三份脱敏配置 |

**同一个镜像承载四种二进制**（通过 `entrypoint` 覆盖切换），例如 compose 里 mock 服务用 `entrypoint: ["/app/mock-backend"]`。

`COPY` 源路径是 Docker 构建上下文相对路径。Compose 的 `build.context: ..` 以 `deploy/docker-compose.yml` 为基准指向仓库根，因此不需要把任何设备专属绝对路径写入文件或环境变量。

### docker-compose 服务与端口

| 服务 | 端口 | 作用 |
| --- | --- | --- |
| `redis` | 6379 | L2 缓存与亲和跨副本共享 |
| `gateway` | **8080** | 网关 |
| `mock-a` | 9001（容器内） | Mock 后端（快节点） |
| `mock-b` | 9001（容器内） | Mock 后端 |
| `mock-slow` | 9001（容器内） | Mock 后端（慢节点） |
| `prometheus` | 9090 | 抓取指标 |
| `grafana` | 3000 | 看板 |
| `demo-loadgen` | — | 演示用压测 |
| `qdrant`（`l3` profile） | 6333 | L3 语义缓存的本地向量库；数据保存在具名卷 `qdrant-l3-data` |
| `l3-embedding`（`l3` profile） | 18081 | TEI CPU Embedding 服务，固定镜像 `cpu-1.9` 与模型 `BAAI/bge-small-zh-v1.5` |
| `l3-reranker`（`l3` profile） | 18082 | TEI CPU Reranker 服务，固定镜像 `cpu-1.9` 与模型 `BAAI/bge-reranker-base` |
| `l3-init`（`l3` profile） | — | 一次性创建维度为 512 的 `routecache-l3-dev` collection |

**网关在 compose 中的启动参数**：`-config /app/config/config.docker.yaml -listen 0.0.0.0:8080`。

### 评审编排 `deploy/docker-compose.review.yml`（M15 新增，2026-10-30）

**这是评审默认入口：Mock 功能演示，L3 关闭。** 它与严格 L3 编排是**两份独立编排**，
不通过开关切换：严格编排的 `cache.l3.enabled: true` + `:?` 强制环境变量是生产语义，
不允许为轻量演示静默降级；降级的唯一正确做法是另一份配置 + 另一份编排。

| 属性 | 值 |
| --- | --- |
| Compose 项目名 | `routecache-review`（与严格编排的 `routecache-gateway` 隔离） |
| 容器名 | **不固定**（由 Compose 生成为 `<project>-<service>-1`），因此两套编排可同时存在 |
| 镜像 | `routecache-review-gateway:latest`（与 `routecache-gateway:latest` 分开的 tag） |
| 构建上下文 | `..`（仓库根），`dockerfile: deploy/Dockerfile`——与严格编排**共用同一个 Dockerfile**，不复制二进制、不复制源码 |
| 默认服务 | `redis`、`mock-a`、`mock-b`、`gateway`（**不含** Prometheus / Grafana） |
| 可选 profile | `monitoring` → 追加 `prometheus`、`grafana` |
| 网关配置 | `-config /app/config/config.review.yaml`（M0 的 L3 关闭样例） |
| 宿主端口 | 网关 `18090`；监控 profile 下 `19090`（Prometheus）、`13000`（Grafana） |
| 容器内端口 | 网关 `8080`；Mock `9001`（`expose`，不映射到宿主） |
| 网关依赖 | `redis`、`mock-a`、`mock-b` 全部 `condition: service_healthy` |
| 网关重启策略 | **刻意不设** `restart: unless-stopped`：启动失败时容器停在 `failed`、原因留在日志里，不被自动重启冲掉 |

**容器内地址与宿主地址必须区分**：`config.review.yaml` 的后端地址默认是 **Compose 服务名**
（`http://mock-a:9001`），编排在 `environment` 里显式再写一次同样的值；
**绝不能**在容器里写 `127.0.0.1`（那指向容器自己）。

**环境变量契约**（评审编排专用，与严格编排的 `ROUTECACHE_L3_*` 完全不重叠）：

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `ROUTECACHE_REVIEW_API_KEY` | `sk-review-demo` | 业务密钥（`/v1/*`）。**演示占位值** |
| `ROUTECACHE_REVIEW_ADMIN_KEY` | `sk-review-admin-only` | 管理密钥（`/admin/*`）。**演示占位值** |
| `ROUTECACHE_REVIEW_MOCK_A_URL` | `http://mock-a:9001` | mock-a 的 base URL |
| `ROUTECACHE_REVIEW_MOCK_B_URL` | `http://mock-b:9001` | mock-b 的 base URL |
| `ROUTECACHE_REVIEW_L2_DRIVER` | `redis` | L2 驱动（`redis` / `memory`） |
| `ROUTECACHE_REVIEW_REDIS_ADDR` | `redis:6379` | Redis 地址 |

编排**不注入任何 `ROUTECACHE_L3_*` 变量**：评审配置不引用它们，因此既不需要 `--env-file`，
也不会解析缺失的 L3 必填变量。

**启动 / 验证 / 停止**（从仓库根执行）：

```text
docker compose -f deploy/docker-compose.review.yml up -d --build --wait
pwsh -File tests/review-smoke.ps1
docker compose -f deploy/docker-compose.review.yml down -v
```

`--wait` 会等到全部服务健康检查通过才返回；任一服务起不来则命令以非零码退出并给出原因，
不会出现"打印全部就绪但其实没起来"。`down` 只回收本项目自己的资源。
端口被占用时 Docker 直接报端口冲突并退出，**不会杀掉占用端口的其它服务**。

### 本地 L3 验证 profile

`config/config.dev.yaml` 的 L3 默认使用本机 `127.0.0.1:6333` / `18081` / `18082`。
先启动依赖，再启动本地 Mock 与网关：

```text
docker compose --env-file deploy/l3-dev.env -f deploy/docker-compose.yml --profile l3 up -d qdrant l3-embedding l3-reranker l3-init
pwsh -File deploy/start.ps1 -GatewayPort 18080
```

首次启动会下载两个模型；TEI 使用 CPU 镜像，只用于正确性与 L3 命中验证，**不得用它的性能数据申报决赛成绩**。网关的启动探针会校验 Embedding、Qdrant collection/向量维度及 Reranker，任一未就绪时都拒绝监听。

**三个 Mock 服务的容量参数统一为 `queue-threshold=16` / `max-inflight=200`**；代码默认值、本地启动器与初赛压测使用相同口径，保证曲线可比较。

### 监控配置

| 路径 | 作用 |
| --- | --- |
| `deploy/prometheus/prometheus.yml` | 抓取网关与 Mock 后端的指标 |
| `deploy/grafana/provisioning/datasources/prometheus.yml` | 数据源自动装载 |
| `deploy/grafana/provisioning/dashboards/routecache.yml` | 看板自动装载 |
| `deploy/grafana/dashboards/routecache-dashboard.json` | 看板 JSON（**唯一一份**，compose 直接挂载） |

⚠️ **看板 JSON 直接引用 M2 的指标名**。改动 M2 的指标名或标签必须同步改这里，否则看板会静默变空（Prometheus 不会报错，面板只是没有数据）。

`deploy/grafana/dashboards/routecache-dashboard.json` 引用 `routecache_instance_gpu_usage_ratio`，名称与 0~1 的比例值域一致。

### 一键启动脚本

| 脚本 | 平台 | 行为 |
| --- | --- | --- |
| `deploy/start.ps1` | Windows | 起 Mock ×2 + 网关 |
| `deploy/start.sh` | Linux / macOS | 同上 |

两个脚本都会在使用前检查路径来源：显式设置的 `MAAS_GATEWAY_PROJECT_ROOT`、`MAAS_GATEWAY_ARTIFACTS_ROOT` 和 `MAAS_GATEWAY_GO_BIN` 必须本来就是绝对路径；配置文件参数可为绝对路径，也可为仓库相对路径，后者一律相对项目根解析并禁止越界。Windows 启动器通过 `ProcessStartInfo.ArgumentList` 传参，项目根目录、配置文件路径包含空格时不会被拆分。

**Go 版本提示**：两个脚本都提示 **Go 1.27+**，与 `go.mod` 的 `go 1.27` 一致（此前提示 1.24+，已更正）。

两者的参数口径一致（用于保持「同一实验在两个平台可比」）：

| 节点 | 参数 |
| --- | --- |
| `mock-a`（快） | `-base-latency-ms 120 -tpot-ms 8 -queue-threshold 16 -queue-slope-ms 40 -max-inflight 200` |
| `mock-b`（慢） | `-base-latency-ms 260 -tpot-ms 14 -queue-threshold 16 -queue-slope-ms 40 -max-inflight 200` |

本地脚本显式传入这两个容量参数，不依赖代码默认值。

⚠️ **本地脚本与两份编排的 Mock 参数互不相同，数据不可混用**：

| 入口 | `mock-a` | `mock-b` | 额外参数 |
| --- | --- | --- | --- |
| `deploy/docker-compose.review.yml` | `120 / 8` | `120 / 8`（逐字相同） | `-queue-slope-ms 30`、`-max-queue-delay-ms 800`、`-tpot-batch-threshold 6`、`-tpot-batch-slope 0.08`、`-prefix-cache-capacity 64`、`-prefix-cache-hit-factor 0.25` |
| `deploy/docker-compose.yml` | `120 / 8` | `120 / 8`（逐字相同） | 同上 |
| `deploy/start.ps1` / `start.sh` | `120 / 8` | `260 / 14`（一快一慢） | 无（不传批处理与前缀 KV 参数） |

（格式为 `base-latency-ms / tpot-ms`；三处的 `queue-threshold` / `max-inflight` 统一为 `16 / 200`。）

**本地脚本导出的环境变量**（2026-10-30 新增）：脚本在自己起 Mock 之后、起网关之前，
若调用方未显式设置，则导出 `ROUTECACHE_REVIEW_MOCK_A_URL`、`ROUTECACHE_REVIEW_MOCK_B_URL`
（指向脚本自己的 Mock 端口）与 `ROUTECACHE_REVIEW_L2_DRIVER=memory`（本地路径没有 Redis）。
这样 `config/config.review.yaml`（后端地址默认是 Compose 服务名）在本地直跑时也能工作，
不需要评审手工导出变量。对其它配置（如 `config.dev.yaml`）这三个变量不产生影响。

**端口变量**：脚本用变量（`$MockAPort` / `$MockBPort` / `$GatewayPort`，`MOCK_A_PORT` / `MOCK_B_PORT` / `GATEWAY_PORT`）定义端口，避免硬编码散落。

### 环境变量契约

Compose 内的构建上下文和挂载源使用相对 Compose 文件位置的仓库路径，不要求设置项目根变量。以下环境变量只在覆盖脚本自动发现结果或引用项目外资源时使用：

| 变量 | 用途 |
| --- | --- |
| `MAAS_GATEWAY_PROJECT_ROOT` | 仓库根目录（可选覆盖；设置时必须为绝对路径） |
| `MAAS_GATEWAY_ARTIFACTS_ROOT` | 日志、报告与压测产物根目录（可选） |
| `MAAS_GATEWAY_CONFIG_PATH` | 本机私有配置（可选） |
| `MAAS_GATEWAY_GO_BIN` | Go 不在 PATH 时指向 `go.exe`（可选） |
| `MAAS_GATEWAY_LLAMA_EXE` / `MAAS_GATEWAY_LLAMA_MODEL` | 真机相位的引擎与模型（可选） |

评审编排另有 6 个 `ROUTECACHE_REVIEW_*` 变量，见上文「评审编排」小节。

```powershell
# 评审默认入口（Mock 功能演示，L3 关闭）
docker compose -f deploy/docker-compose.review.yml up -d --build --wait
```

仓库内不会记录盘符、用户名或某次克隆位置。若从仓库根以外调用，可为 `-f` 传入当前设备上的 Compose 文件位置；文件内部仍保持可移植相对路径。

### 产物落点

| 产物 | 位置 |
| --- | --- |
| 编译后的二进制 | 仓库内被忽略的 `bin/`（由 `start.ps1` 使用） |
| 压测原始数据 | 由 `-out-dir` 或 `MAAS_GATEWAY_ARTIFACTS_ROOT` 决定，**仓库外优先** |
| 交付材料 | `docs/deliverables/`（由 M14 的脚本生成） |
| Prometheus / Grafana 数据 | 具名卷 `prometheus-data` / `grafana-data` |

**原始大文件不入 Git**（见 `../governance/project-standards.md`）。

## 禁止事项

1. **不得把真实密钥或本机路径写进 `deploy/`。** 环境模板只放占位符。CI 会扫描 `.yml` / `.yaml` / `.json` / `.ps1` / `.sh` 里的盘符路径。
2. **不得改指标名而不改看板。** 见上文。
3. **不得改服务名或端口而不更新 `README.md` 与 `tests/`。** 脚本按端口连接。
4. **不得删掉 Grafana 看板的自动装载配置。** 没有它看板不会出现在 Grafana 里，而症状只是「面板是空的」。
5. **不得在 `Dockerfile` 里把 `COPY` 源路径改成绝对路径。** Docker 规范不允许，且 `deploy/README.md` 已说明这是唯一合理的例外。
6. **不得让 `start.ps1` 与 `start.sh` 的参数口径不一致。** 两者存在的意义就是「同一实验跨平台可比」。
7. **不得只改一处 Mock 容量参数。** 代码默认值、Compose、本地启动器和压测脚本必须同次更新。
8. **不得把构建产物（`bin/`、`output/`）提交进仓库。**
9. **不得为了轻量演示把严格编排的 L3 必填校验降级。** `docker-compose.yml` 的 `:?` 强制变量是生产语义；要一个无 L3 的演示环境，用 `docker-compose.review.yml` + `config/config.review.yaml` 这**另一对**资产，不得改 `config.docker.yaml` 的 `l3.enabled` 或删掉 `:?`。
10. **不得让两份编排共用容器名或宿主端口。** 评审编排用项目名 `routecache-review` + 不固定容器名 + `18090/19090/13000`，正是为了能与 `routecache-gateway` 同时存在；端口冲突时应让 Docker 明确报错，**不得**杀掉占用端口的其它服务。
11. **不得把 Mock 仿真输出或演示时延说成真实推理性能。** 评审编排演示的是 Mock 仿真；L1/L2 精确命中不得说成语义缓存命中。

越界时应怎么办：需要新增一个服务（例如向量库）→ 这是 M15 单模块改动，在本文档「变更记录」登记并更新服务/端口表。**若新增服务需要新的配置项**，那是 M0 的改动，走铁律 4。

## 变更记录

| 日期 | 变更 |
| --- | --- |
| 2026-10-30 | **评审入口的鉴权说明按实现收窄，并给新增鉴权偏差重新编号（只改文档，未改 M11 鉴权实现）**：① `docs/INTERFACES.md` 的新增鉴权偏差由 D12 改为 **D13**——原 D12 是 TPOT 解码窗口双扣排队，其编号与全部历史引用**原样保留**，历史编号未重排；`CHANGELOG.md`、`deploy/README.md`、`docs/interfaces/tests.md`、`tests/review-smoke.ps1` 的引用同步更新。② `deploy/docker-compose.review.yml` 与 `config/config.review.yaml` 的注释改为按**已验证的实现行为**描述：`/debug/cache` 等**只读视图**走**业务密钥** `sk-review-demo`；写操作（`?action=reset`）与 `/debug/pprof/*` 走**管理密钥** `sk-review-admin-only`；`/admin/*` 走管理密钥——**不把结论扩大为"所有 `/debug/*` 用业务密钥"**。③ `docs/interfaces/api.md` 路由表是本偏差的比对基准，**未改**。⚠️ 本条**只登记文档修正**：评审编排的镜像构建、容器启动、健康检查与容器内真实 Redis 路径**在该轮未实测**（当时的判断是"本机仅有 Docker CLI、无 Docker Engine/Desktop"——**该判断后被证伪，见下条**）；A 静态解析通过，B 本地二进制冒烟为上一轮结果。 |
| 2026-10-30 | **新增评审编排 `deploy/docker-compose.review.yml`（评审默认入口，Mock 功能演示，L3 关闭）**：项目名 `routecache-review`，容器名不固定（与 `routecache-gateway` 项目隔离，可同时存在），镜像 `routecache-review-gateway:latest`（与严格编排分开 tag），**复用同一个 `deploy/Dockerfile` 与同一批二进制，不复制源码**；默认服务只有 `redis` / `mock-a` / `mock-b` / `gateway`，Prometheus 与 Grafana 移到 `monitoring` 可选 profile；宿主端口 `18090`（监控 `19090` / `13000`），与严格编排错开；网关 `depends_on` 三个依赖全部 `condition: service_healthy`；**刻意不设 `restart: unless-stopped`**，让启动失败停在 `failed` 并把原因留在日志里。新增 6 个 `ROUTECACHE_REVIEW_*` 环境变量（业务/管理演示密钥、两个 Mock 地址、L2 驱动与 Redis 地址），**不注入任何 `ROUTECACHE_L3_*`**。配套新增 M0 样例 `config/config.review.yaml`（L3 关闭）。**未改动严格编排 `docker-compose.yml` 的任何必填校验**：它仍然要求 7 个 `ROUTECACHE_L3_*` 变量，未被静默降级。 |
| 2026-10-30 | 修正三处与实现不符的说明：① 两套本地启动脚本的 Go 版本提示由 1.24+ 改为 **1.27+**，与 `go.mod` 一致；② README 里「`start.ps1` 会自动配置两个同参数 Mock」的说法删除，改为按入口分别登记真实参数（本地脚本是**一快一慢** 120/8 与 260/14，两份编排是**逐字相同**的 120/8），**未改动任何 Mock 参数或既有实验基线**；③ 文档中「默认 Compose 命令」改为指向评审入口，并如实说明严格编排在缺 L3 变量时会在插值阶段失败。 |
| 2026-10-30 | 本地启动脚本在起网关前导出 `ROUTECACHE_REVIEW_MOCK_A_URL` / `_MOCK_B_URL` / `_L2_DRIVER=memory`（仅当调用方未设置时），使 `config/config.review.yaml` 在本地直跑时也能工作；脚本会打印实际生效值。对 `config.dev.yaml` 等其它配置无影响。 |
| 2026-10-30 | 严格编排的 `l3-init` 增加**已存在 collection 的契约校验**：集合已存在且向量维度为 512（`BAAI/bge-small-zh-v1.5`）时沿用现有数据并正常退出；维度不符时**打印明确错误并以非零码退出**，**不自动删除、不自动重建**（删数据必须由人工决定）。集合不存在时的创建行为不变。**未改动 Qdrant 镜像版本、collection 名、维度或距离度量。** |
| 2026-10-30 | **评审编排首次完成真实容器验收（本轮实际执行，非配置解析）**：① 纠正上一条的错误判断——Docker Desktop **装在用户级目录** `%LOCALAPPDATA%\Programs\DockerDesktop\`（`Docker Desktop.exe` + `resources\com.docker.backend.exe`），上一轮只查了 `C:\Program Files\Docker`、Appx 包与卸载注册表项，**遗漏了用户级安装位置**；上一轮 daemon 连接失败的原始错误**保留不变**，当时未实测的结论**未被改写**。② 启动**已存在的** Docker Desktop（单次启动、隐藏窗口，不重装、不改系统设置），daemon 约 12 秒后可用，服务端信息可读（Docker Desktop 4.94.0 / Engine 29.8.2 / Compose v5.5.1），使用 context `desktop-linux` 且**未改动全局默认**。③ `docker compose -f deploy/docker-compose.review.yml config --quiet` 退出码 0；`build` 25.1 s（imageID `sha256:8914ba19bdc8…`，78.8 MB）；`up -d --build --wait` 11.1 s，`gateway`/`mock-a`/`mock-b`/`redis` **四服务全部 healthy**，宿主 18090 映射到容器 8080。④ `pwsh -File tests/review-smoke.ps1` 对容器实例 **20 项断言全部通过、0 失败、0 未执行**。⑤ L2 确指向本编排 Redis：容器 env `ROUTECACHE_REVIEW_REDIS_ADDR=redis:6379`，Redis 内实测到 `routecache:l2:rc:*` 键，`/debug/cache` 的 `outcomes.exact_hit_l2=1`，命中响应头 `X-Cache-Layer: L2`。⚠️ **边界**：后端仍是 **Mock 仿真输出**、响应耗时不是真实推理性能；L3 仍关闭、**未**下载语义模型，**不存在**语义命中结论；**跨副本 L2 共享未覆盖**（本编排只有一个 gateway 副本），**50/30 性能目标不属于本轮结论**（未做压测）。本轮未删健康检查、未把 L2 改成 memory、未放松配置校验、未改 Mock 参数与网关生产逻辑；评审资源用 `down --volumes` **项目作用域**回收，既有 `routecache-gateway` 项目资源未动。 |
| 2026-09-24 | 新增可选 `l3` profile：固定 Qdrant `v1.15.1`、Hugging Face TEI `cpu-1.9` 的 Embedding/Reranker，以及专用 collection 初始化任务。用于本机 L3 Enforce 正确性验证，不进入默认性能演示。 |
| 2026-09-22 | 修复 D7、D11：GPU 看板改用 `instance_gpu_usage_ratio`；Mock 容量参数在代码、Compose、两套本地启动器与初赛压测统一为 16 / 200。 |
| 2026-09-22 | Compose 的构建上下文和只读配置挂载改为相对 Compose 文件位置的仓库路径，取消 `MAAS_GATEWAY_PROJECT_ROOT` 的必填要求，换盘符或换克隆位置时无需修改环境变量。 |
| 2026-09-22 | 一键启动脚本先验证项目外环境变量的原始值为绝对路径；配置文件参数允许基于项目根的仓库相对路径；`start.ps1` 改用 `ProcessStartInfo.ArgumentList` 传递参数，修复中文、空格及不同盘符项目路径下 `-config` 被拆分的问题；提示的验证命令改为绝对路径。 |
| 2026-09-20 | 首次编写。冻结契约：`Dockerfile` 的两阶段构建、四种二进制产出与默认入口/CMD；compose 的 8 个服务与端口（网关 8080 / Prometheus 9090 / Grafana 3000 / Redis 6379 / Mock 9001）；prometheus 与 grafana 的自动装载路径、看板 JSON 为唯一一份；`start.ps1` / `start.sh` 的节点参数口径（快 120/8、慢 260/14）；6 个 `MAAS_GATEWAY_*` 环境变量；产物落点与「原始大文件不入 Git」。 |
