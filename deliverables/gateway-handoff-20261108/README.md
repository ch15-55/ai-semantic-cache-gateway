# RouteCache 网关工程交接

本次发布交付 **DG22＋P 完整缓存网关源码、B24 回退源、构建入口、历史压测与验收证据**。DG22＋P 处于工程候选状态。R13 正式组在容量预检停止，C32 完成 0/6 臂，C64 完成 0/2 臂；当前版本的 TTFT、TPOT、RPS 均为 **NOT_RUN**。[正式回执](evidence/R13-ACCEPTANCE-EXECUTION-RECEIPT.json) · [工程验收表](../final-engineering/ACCEPTANCE.md)

[下载入口与 C32/C64 直连、网关压测命令](../../tools/final_acceptance/README.md)

## 从源码开始

1. 从仓库根执行 `python deploy/final/build.py --output output/final-build`。使用空输出目录，按生成的构建收据核对 Go 网关、Mock 和源码身份。DG22＋P 使用 `config/config.final.acceptance.yaml`，L1/L2/L3 全开，online_epochs 关闭。[构建及本地启动](../../deploy/final/README.md) · [部署配置](../../config/config.final.acceptance.yaml) · [源码清单](source-manifest.json) · [源码包交付收据](source-delivery-receipt.json)
2. 要恢复 B24，从仓库根执行 `python deploy/final/rollback.py <新建于仓库外的目录>`。脚本在独立目录还原并逐文件校验 B24，生产代码与上游接口从该目录读取。[B24 回退清单](../../docs/releases/b24/rollback.json)
3. 构建环境为 Go 1.27.1、Python 3.13/3.14。完整 L3 环境使用 Qdrant 1.15.1、llama.cpp b11175、两份指定 GGUF 及配套 DLL，AIPerf 版本为 0.13.0。依赖版本、大小、来源、SHA 及离线输入分别见清单。Windows 正式验收还依赖独立卷、ACL、权限令牌、命名管道、真实账本和新鲜资源预检。[外部资产](../../deploy/final/assets.json) · [压测入口及冻结输入](../../tools/final_acceptance/README.md)

## 已实测的性能

以下是 **2026-11-06 历史固定双 Mock、AIPerf C32、D→G 各 600 秒的一组实测**。D 绕过网关直连，G 为历史 DG22＋P 全缓存网关。D 完成 11,807/11,807，G 完成 20,028/20,028，两臂错误、超时、取消均为 0。TPOT 按 ms/Mock 工作单位计算，缓存 HIT 单帧计 0。真实模型、跨轮重复和新组 C64 性能均待验证。[原报告与完整指标](../routecache-c32-toolchain-fixed-20261106/RESULT.md)

| 指标 | 直连 D | 网关 G | G 相对 D |
|---|---:|---:|---:|
| TTFT P50（ms） | 245.786 | 320.528 | 增加 30.41% |
| TTFT P95（ms） | 966.642 | 481.542 | 降低 50.18% |
| TTFT P99（ms） | 990.861 | 499.497 | 降低 49.59% |
| 全请求平均 TPOT | 21.378967 | 13.056022 | 降低 38.93% |
| TPOT P50 | 12.333480 | 13.607784 | 增加 10.33% |
| 成功 RPS（请求/s） | 19.615442 | 33.298011 | 增加 69.75% |

## R13 终态与时点

- **11 月 8 日 10:39 UTC，R13 正式回执为 FAIL@PREFLIGHT。** 17 根（15 个唯一根）全量计量为 28,526,414,600 B，加冻结增长 3,990,953,984 B，比 30 GiB 门高 305,113,864 B。执行停在转拨、计费、提权与建卷之前。diag01、六个 C32 臂、两个 C64 臂均未启动。一次性 marker 已消费，原批准不可重放。[正式回执](evidence/R13-ACCEPTANCE-EXECUTION-RECEIPT.json) · [离线回归回执](evidence/R13-OFFLINE-RECEIPTS.json)
- **11:15 UTC 完成的 17 根库存扫描早于夹具清理。** 计入冻结增长时超出原配额 305,305,448 B。11:37 UTC，12 个用例目录共 58,524 个文件已完成归档 SHA 往返核验并移除，实际释放 **1,090,674,688 分配字节**。这是清理操作实测。以这个回执为证据截点，下一组的删除后全根扫描、资源 GO 和正式性能仍待取得。[删除前库存](evidence/NEXT-GROUP-FINAL-17ROOTS-INVENTORY.json) · [归档回执](evidence/FIXTURES-ARCHIVE-RECEIPT.json) · [实际移除回执](evidence/FIXTURES-REMOVAL-EXECUTION-RECEIPT.json)
- R13 终态账本为 144,277 字节、267 行，累计 66,072 秒，未预留 8,540 秒、保护 10,758 秒、C64 专项 1,030 秒、活跃预留 0。旧计划预估 9,800 秒，下一组材料计算的差额为 230 秒。接手时先核对原始账本、运行状态和具体新计划，新组按自己的 nonce、材料和授权运行。[预算复算](evidence/NEXT-GROUP-BUDGET-CHECK.json)
- R12 的 18 个 VHD 逐盘核对记录为 18/18 attached、18/18 卷 GUID 匹配（09:23 UTC）。其交接资产仅提供权威清单与逐盘身份，挂载中磁盘的原始数据留在原主机。R10 已卸载 VHD 的可用归档在 Release 分列。[R12 只读核对](evidence/R12-DISKIMAGE-READONLY-VERIFICATION.json)

## 获取和恢复大文件

1. 打开本仓库 Release，先下载 `SHA256SUMS.txt`，再按清单取所需资产。在 PowerShell 中用 `Get-FileHash -Algorithm SHA256 -LiteralPath <下载文件>` 对照完整哈希。两个仓库均需对应访问权限。[下载本仓库交接资产](https://github.com/ch15-55/ai-semantic-cache-gateway/releases/tag/gateway-handoff-20261108)
2. 复核运行数据先取 `c32-historical-aiperf-evidence.zip`。内含全量报告、AIPerf JSON/CSV、处理前后逐请求记录、观察数据、合成输入，以及源 SHA 和包内 SHA。将包中的 `verify.py` 解到 ZIP 旁后执行 `python verify.py c32-historical-aiperf-evidence.zip`。D/G 原始和处理后记录各为 11,807/20,028 条。部分原件以 gzip 内容保存于 `.jsonl` 路径。
3. 查看 R13 失败过程和修订历史时，先读本页回执，再取 `routecache-r13-acceptance-handoff.zip` 和 `routecache-acceptance-predecessors.zip`。原证据中盘符、PID、设备路径和历史权限只用于定位原始运行。实际 grant、marker 及机密字段按各资产的说明处理。
4. 恢复夹具需要无损 ZIP 和 `routecache-fixture-recovery-metadata.zip`。先核对 Release SHA，再在独立空目录解压，按 `FIXTURES-ARCHIVE-MANIFEST.json` 逐文件核对相对路径、字节、SHA 及空目录。旧 23 份归档见 `routecache-historical-recovery-23.zip`；历史原生导出分包按 Release 文件名下载，各包独立校验。恢复目录放在正式库存范围之外，避免复现 R13 的预检超限。
