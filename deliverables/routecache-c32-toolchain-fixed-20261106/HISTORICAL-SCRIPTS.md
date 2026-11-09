# 历史 C32 压测脚本依赖

2026-11-06 的直连 D 与全网关 G 各以并发 32 发压 600 秒。两臂共完成 31,835 个请求。主程序在 [runner-src/run.py](runner-src/run.py)，命令和限额在 [runner-src/plan.json](runner-src/plan.json)。观察器在 [observer](observer)，逐阶段和逐请求后处理在 [reporting](reporting)。

## 查看与离线验证

从仓库根目录运行以下命令。第一条列出历史报告 CLI，第二条执行独立验证器的合成夹具测试。

    python -B deliverables/routecache-c32-toolchain-fixed-20261106/reporting/report.py --help
    python -B deliverables/independent_verify.py --self-test

[原生压测的可移植命令](../../tools/final_acceptance/README.md)说明如何展开 48,000 个输入、配置两台直连 Mock 和网关地址，生成原生 AIPerf 命令，并显式选择实际发压。历史压测后处理依赖 SSE 观察器、端点拓扑、请求与结束时间、成功和失败分母等数种来源。已有结果见[历史报告](RESULT.md)。

## 文件布局与身份

[67 份 Python 源码的相对路径与 SHA256](historical-script-dependencies.json)以本目录上一级 `deliverables/` 为根。旧代码按固定相对路径导入项目根下的模块。文件分布在这些原有位置，包含以下入口。

- [独立请求窗口验证器](../independent_verify.py)与[原生阶段计数器](../matrix_timed_verify_v2.py)。
- [HIT 来源审计依赖](../dg22-cache-c30-20261105/audit/audit_missing.py)与[合成负载定义](../workload.py)。
- [实际加载的父控制器](../dg22-parser-pair-20261105/runner-v3/run.py)，以及它逐层载入的 runner-v2、runner 和已有后端适配器。
- [原生命令来源](../acquire_timeout_diagnostic_runner_v4.py)、[Mock 进程与服务适配器](../native_stack.py)。

清单覆盖历史主程序加载父控制器、构造 P 网关栈和经 AIPerf 解析 profile 命令时读取的 65 个项目源文件，以及报告延迟加载的两个源文件。61 份与历史父计划记录的 SHA256 一致，其中四份还与[报告源绑定](reporting/source-bindings.json)吻合；另外六份在本次只读重建时记录了源码身份。完整输入、原生导出和逐请求证据见[交接目录](../gateway-handoff-20261108/README.md)。

历史主程序保留原项目目录结构、Windows 库存根、原机账本、运行配置、二进制与模型摘要、进程身份等核验。离线验证只能复核脚本与既有数据。复现正式验收需遵循单独的执行计划及资源准入；旧组的批准、账本和 marker 不可用于启动新组。
