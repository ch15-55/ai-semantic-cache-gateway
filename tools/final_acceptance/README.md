# AIPerf 压测脚本

[运行入口](native_reproduce.py) · [R13/R14 的参数构造器](sealed_profiles.py) · [固定输入](../../data/final-c32/manifest.json) · [网关与双 Mock 的构建和启动](../../deploy/final/README.md)

[下载包含脚本、历史依赖和输入的 ZIP](https://github.com/ch15-55/ai-semantic-cache-gateway/releases/download/aiperf-benchmark-scripts-20261109/routecache-aiperf-c32-c64.zip) · [历史脚本目录与逐文件 SHA256](../../deliverables/routecache-c32-toolchain-fixed-20261106/HISTORICAL-SCRIPTS.md)

从仓库根目录执行下列命令。D 把请求轮询发给两台快慢 Mock；G 将同一输入发给 DG22＋P 全缓存网关。每一臂独立启动服务，输出到一个新目录。

## 1. 安装与解包

在虚拟环境中安装原生 AIPerf 0.13.0。复现原机 Windows Python 3.12 依赖版本可使用 [requirements.lock.txt](requirements.lock.txt)；在其他环境安装直接依赖，再运行入口测试。

```powershell
python -m pip install -r tools/final_acceptance/requirements.txt
python tools/final_acceptance/native_reproduce.py unpack output/frozen-c32-input
```

解包会核对 48,000 条合成请求及逐条离线标签的 SHA256。D 和 G 使用同一个 requests.jsonl；标签用于事后核对。

## 2. 选择压测参数

| 参数 | 并发 | 发压时间 | Workers / 结果处理进程 | 请求上限 | 收尾窗口 |
| --- | ---: | ---: | ---: | ---: | ---: |
| acceptance，C32 | 32 | 600 秒 | 4 / 2 | 48,000 | 120 秒 |
| acceptance，C64 | 64 | 60 秒 | 8 / 4 | 6,000 | 120 秒 |
| 默认 portable，C32 | 32 | 600 秒 | 4 / 2 | 48,000 | 120 秒 |
| 默认 portable，C64 | 64 | 60 秒 | 4 / 2 | 48,000 | 120 秒 |

以下两行只用 AIPerf 官方解析器检查参数并写入脱敏的 native-command.json，预览可在服务启动前进行。

```powershell
python tools/final_acceptance/native_reproduce.py profile --protocol acceptance --concurrency 32 --role D --url http://127.0.0.1:19001 --url http://127.0.0.1:19002 --input output/frozen-c32-input/requests.jsonl --out output/preview-c32-d
python tools/final_acceptance/native_reproduce.py profile --protocol acceptance --concurrency 32 --role G --url http://127.0.0.1:18090 --input output/frozen-c32-input/requests.jsonl --out output/preview-c32-g
```

## 3. 运行直连和网关

先按[部署说明](../../deploy/final/README.md)准备指定构建及依赖。跑 D 时只启动两台 Mock（local_stack.py 使用 --direct --run）；等 D 完成并关闭这组进程后，再独立启动网关全开环境（--run）。URL 参数使用本机服务基地址；脚本会添加 chat 接口路径。两臂的配置、输入和各自的四条初始化请求按历史复现口径留证。

```powershell
# 仓库附带的本地演示配置；其他配置填对应业务密钥
$env:ROUTECACHE_LOCAL_KEY = 'sk-final-demo'
# 直连环境就绪后
python tools/final_acceptance/native_reproduce.py profile --protocol acceptance --concurrency 32 --role D --url http://127.0.0.1:19001 --url http://127.0.0.1:19002 --input output/frozen-c32-input/requests.jsonl --out output/c32-d --execute
# 网关全开环境独立就绪后
python tools/final_acceptance/native_reproduce.py profile --protocol acceptance --concurrency 32 --role G --url http://127.0.0.1:18090 --input output/frozen-c32-input/requests.jsonl --out output/c32-g --execute
```

测 C64 时把两行的并发改成 64，输出目录分别换成 output/c64-d 和 output/c64-g。达到请求上限却没有跑满窗口时，记录当次实际时长与请求数。完整正式验收还要分别验证资源、缓存来源、SSE 结束、排空、停止与预算；可执行入口单独产生普通压测记录。

## 4. 查看指标和原始脚本

每臂的 artifacts/profile_export_aiperf.json 提供 TTFT P99（time_to_first_token.p99）、原生平均 ITL（inter_token_latency.avg）与吞吐（request_throughput.avg）。按全请求平均 TPOT 比较时，应像历史报告一样，从逐请求首末正文、Mock 工作单位和成功数核对分母，并计入单帧 HIT 的零值。成功 RPS 须同时披露成功与失败数。原生 JSON、CSV、逐请求导出、HTTP trace 和 stdout/stderr 保存在各自臂的输出目录。

- [2026-11-06 十分钟 C32 实测控制脚本](../../deliverables/routecache-c32-toolchain-fixed-20261106/runner-src/run.py)及[原始计划](../../deliverables/routecache-c32-toolchain-fixed-20261106/runner-src/plan.json)。这些历史控制脚本绑定原实验布局。
- [逐请求复算脚本](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/report.py)、[原生指标展示脚本](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/display_native.py)和[历史完整结果](../../deliverables/routecache-c32-toolchain-fixed-20261106/reporting/results/REPORT.md)。
- [项目交接说明](../../deliverables/gateway-handoff-20261108/README.md)链接原始证据与正式控制器，包含来源、执行权限和历史结果边界。

离线检查可运行 python -B -m unittest discover -s tools/final_acceptance -p "test_*.py" -v。
