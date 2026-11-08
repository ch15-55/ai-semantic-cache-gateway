# 原生 AIPerf 复现入口

使用 Python 3.13 或 3.14 创建隔离环境，安装 `requirements.lock.txt`（138项已安装依赖版本快照）；最低直接依赖为 `requirements.txt` 的 AIPerf 0.13.0。网关及完整本地依赖按 `deploy/final/README.md` 启动。此工具仅连接本机，不调用外部推理服务。

从仓库根目录解出冻结的48000条合成输入及离线标签。解压目录必须全新，失败不覆盖；解码SHA与历史C32输入相同。两个压缩包是交付输入副本，未替换或清理23份历史归档。

```sh
python tools/final_acceptance/native_reproduce.py unpack output/frozen-c32-input
```

先用官方AIPerf解析器生成命令与解析收据，不发送请求。URL为端口占位示例，实际端口从独立启动收据读取。D为两台Mock的基地址，G仅为网关基地址；不同臂必须各自独立启动，四条初始化请求单独保存。

```sh
python tools/final_acceptance/native_reproduce.py profile --role D --url http://127.0.0.1:19001 --url http://127.0.0.1:19002 --input output/frozen-c32-input/requests.jsonl --out output/direct-preview
python tools/final_acceptance/native_reproduce.py profile --role G --url http://127.0.0.1:18090 --input output/frozen-c32-input/requests.jsonl --out output/gateway-preview
```

`--execute`在全新`--out`目录真正调用原生AIPerf；业务密钥从`ROUTECACHE_LOCAL_KEY`环境变量读取，收据使用占位符。C32固定600秒、48000上限、4 workers、2 processors、120秒grace；`--concurrency 64`是60秒短测，不能代替C32长测。保留原生raw导出、HTTP trace、stderr及退出/清理结果；到达有限请求上限而未满窗口必须判无效，不自动循环输入或追加重跑。

该入口是可执行的原生profile复现工具，**不是正式验收控制器**。它没有逐请求SSE结束marker侧车、缓存来源审计、完整库存/连续资源界、业务排空或预算准入证明；进程归属使用子孙关系取样，不能保证捕获所有短命子进程。正式系列必须由冻结的统一控制器在资源和预算准入后执行；profile成功、4项定向测试或命令解析通过均不能写成最终性能PASS。

```sh
python tools/final_acceptance/test_native_reproduce.py
```

已有4项定向检查验证D/G拓扑、拒绝远程/带身份URL、真实AIPerf配置解析和自有父进程超时回收；未启动网关、Qdrant、Mock或发压。第一次夹具输入不存在导致的失败保留于 `deliverables/final-engineering-validation/native-entry-run01/`。
