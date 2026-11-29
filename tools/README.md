# Developer Tooling

<!-- --- 模块边界声明 --- -->
<!-- 模块: M14 压测与材料工具 (tools/)                          -->
<!-- 接口文档: docs/interfaces/tooling.md                      -->
<!-- 生效范围: tools/ 全目录（含 loadgen / baseline / semantic-eval / cockpit / final_acceptance / structurecheck） -->
<!-- 允许修改: 本目录下的工具与其模板                            -->
<!-- M14 的工具通过 CLI 与 HTTP 使用网关。Cockpit 的边界单独见 docs/interfaces/cockpit.md。 -->
<!-- 改接口时必须同步: docs/interfaces/tooling.md 的「对外接口」与「变更记录」 -->
<!-- --- -->

本目录保存**不影响生产运行**的开发与交付辅助工具。完整契约见 `docs/interfaces/tooling.md`。

## 子目录

| 路径 | 用途 |
| --- | --- |
| `loadgen/` | 主压测器。逐请求记录 TTFT / TPOT / 路由实例 / 缓存状态，支持开环速率模式与固定轨迹回放 |
| `baseline/` | 加权轮询基线网关，用于消融对照。**必须保持「笨」**——任何让它变聪明的改动都会摧毁它的用途 |
| `semantic-eval/` | ECHO-32 黑盒验收器：对独立 holdout 计算召回率、precision、误命中率、混淆矩阵、查询 P95 与净收益；`-split` 分开跑校准集与测试集 |
| `cockpit/` | 现场预检、压测和证据导出 |
| `final_acceptance/` | 冻结 AIPerf 历史实验的复现入口 |
| `structurecheck/` | 模块边界、文档链接、Go 行数与格式门禁 |

## 结构校验

```powershell
pwsh -File tests/structure-gate.ps1
```

从发布包根目录运行 `go run -mod=vendor ./tools/structurecheck`。根目录优先级依次为 `-root`、`MAAS_GATEWAY_PROJECT_ROOT`、当前目录。显式配置使用绝对路径。退出码 0 表示通过，1 表示发现问题，2 表示无法解析根目录。

门禁校验模块文档与源码边界、Markdown 链接、全仓非测试 Go 文件的 800 行硬上限，以及 `gofmt -l .`。行数门禁覆盖 `vendor/`。更新依赖源码时需同步满足门禁。

回归入口 `tests/structure-gate.ps1` 可从任意目录调用，并以绝对 `-root` 执行。单测入口为 `go test -mod=vendor ./tools/structurecheck`。

## 缓存命中归因

判定一条 NEW 请求被缓存命中到底是不是缺陷：

```powershell
python tools/cache-hit-audit/classify_false_hits.py <实验目录>
```

它读取实验目录下的 `warm.jsonl`、`measured.jsonl` 与 `<组名>/measured/requests.csv`，
区分 L3 语义误命中与 L2 精确命中，并核对命中请求的输入文本是否在预热阶段出现过。

**必须先分清这两种情况再下结论**：若 NEW 命中的 `cache_layer` 全是 L2，
且其 prompt 文本全部出现在预热阶段，那是预热与计量共用输入池造成的重叠，
属精确缓存的正常命中，**不是缓存正确性缺陷**，也不应计入「误命中」指标。

## 通用要求

- 工具**不 import `internal/*`**，必须能独立构建（`deploy/Dockerfile` 也按独立二进制构建它们）。
- 仓库内路径从已确定的项目根解析；项目外路径从 `MAAS_GATEWAY_ARTIFACTS_ROOT` 等绝对路径环境变量取，并在启动时校验。
- Python 工具不导入 `internal`，只依赖 `documents/requirements.txt` 里钉死版本的包，装在隔离的 Python 3.11 环境。
- 产物写到仓库外的绝对制品目录或被 Git 忽略的目录，**不提交原始大文件**。
