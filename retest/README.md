# 阿里 PPU 32K 现场复验

在评委分配的阿里 PPU 单机上，用同一 Qwen27B 模型权重、模板、推理参数和后端副本验证直连与 RouteCache。保持引擎单副本上下文上限为 32768。网关入口与直连副本均使用 OpenAI 兼容 HTTP 接口。

## 准备

1. 以现场批准的镜像启动推理副本。逐个确认 /v1/models 中的模型 ID 和 max_model_len=32768。两臂使用相同权重、聊天模板、量化和副本数，关闭思考输出，启用流式 usage。
2. 复制 `retest/site.example.json` 为 `retest/site.json`，填写设备型号、模型 ID、直连副本和网关地址。按需填写 `reranker_url`、`reranker_model` 和 `redis_addr`。
3. 在现场环境设置 `ROUTECACHE_GATEWAY_KEY`，按需设置 `ROUTECACHE_DIRECT_KEY`、`ROUTECACHE_ADMIN_KEY` 和 `REDISCLI_AUTH`。Redis 使用同一 `ROUTECACHE_PPU_REDIS_ADDR`，启动参数至少为 `--maxmemory 8gb --maxmemory-policy noeviction`。
4. 在源码包根目录准备 Python 3.11+、现场批准的依赖和外置模型。启动脚本支持 `L3_MODE=llamacpp`、`vllm` 或 `torch`，使用本地路径 `L3_EMBEDDING_MODEL_PATH`、`L3_RERANKER_MODEL_PATH` 和可见卡 `L3_GPU_DEVICE`。服务端口默认 8101/8102。 [PPU 判等部署及模型校验](../deploy/PPU-L3-判等部署.md)

~~~~bash
python3 -m pip install -r retest/requirements.txt
bash deploy/start-l3-gpu.sh
./bin/gateway-linux-amd64 -config config/config.ppu32k.example.yaml
~~~~

离线现场可使用已安装依赖的环境，或对上面的 pip 命令加 `--no-index --find-links` 并指向现场准备的 wheel 目录。启动脚本将卡上计算进程、设备和显存写入 `gpu-process.json`。判等启动检查为 8 并发、每次 1 对问句、P99 ≤ 200 ms，可通过 `L3_RERANK_GATE_P99_MS` 设置。`check` 另跑 8 并发 / 80 ms。通过 `--reranker-pid` 可审计同机既有服务，其进程树须同时包含监听者与卡上进程。CPU 兜底使用 `config/config.ppu32k.cpu-fallback.yaml`，现场检查需显式传入 `check --allow-cpu-fallback`。

启动回执记录短同句的判等对数似然差和超长句对拒绝结果。Embedding 独立验证 4,000 字中文输入。网关模板从 `ROUTECACHE_DIRECT_KEY` 读取后端鉴权，独立副本也可在 YAML 中各自配置 `api_key`。

## 门禁

~~~~bash
mkdir -p evidence
python3 retest/retest.py check --site retest/site.json
python3 retest/retest.py canary --site retest/site.json --seconds 60 --out evidence/canary.json
~~~~

`check` 验证模型、32K、后端前缀指标、网关实例和四项功能探针。`canary` 用独立提示前缀回放冻结轨迹的前 60 秒。计数器取窗口增量，阶段 P95 取网关末次快照的滚动样本，可用 `--max-rerank-p95-ms` 设置重排红线，默认 280 ms。两者都会报告超过 5% 的缓存旁路及原因计数。

`check`、`canary`、`direct` 和 `gateway` 默认要求单节点、32,768 token。评委确认自定义拓扑后，在站点配置中声明实际节点数和上下文，为两臂和相应预检命令加 `--allow-custom-topology`。脚本仍核验实际端点和引擎就绪状态。

## 代理隐藏后端指标

使用 `config/config.ppu32k.compat.example.yaml`。在 `check`、`canary`、`direct` 和 `gateway` 四个子命令后均追加 `--allow-missing-backend-metrics`。回执标记 `backend_metrics_skipped: true`。模型、32K、网关就绪、副本健康、流式终态、正确性与两臂指纹仍须核对。两臂使用相同的指标模式。

~~~bash
./bin/gateway-linux-amd64 -config config/config.ppu32k.compat.example.yaml
python3 retest/retest.py check --site retest/site.json --allow-missing-backend-metrics
~~~

## 选择重复轨迹

现场签认重复定义后，默认 `semantic` 使用 `qwen-2a-trace.jsonl.gz`，`verbatim` 选择 `qwen-2a-verbatim-trace.jsonl.gz`。备用轨迹保留派发时间和 72 条预热，每条新请求在稍后逐字复发一次。两臂的 `--repeat-mode` 必须一致。`--trace` 可指定相同 SHA-256 的文件副本。对账可从 Direct 起始回执读取已选模式。

~~~bash
python3 retest/retest.py plan --repeat-mode semantic
python3 retest/retest.py plan --repeat-mode verbatim --trace retest/qwen-2a-verbatim-trace.jsonl.gz
~~~

## 运行 32K 独立长文探针

在保守预校准之后、正式发压之前，确保网关探针窗口无其他流量。用现场引擎的实际 KV 块大小替换示例中的 16。引擎提供与生成一致的 `/tokenize` 及请求级 `usage.prompt_tokens_details.cached_tokens`。若代理未开放分词接口，使用 `--tokenizer-dir` 指向同模板的本地分词器，需要现场环境已安装 Transformers。

~~~bash
python3 retest/probe_32k_context.py --site retest/site.json --block-size 16 --out evidence/context32k.json
~~~

只发送一条冷请求和一条共享至少 28,672 个前缀 token 的热请求，各输入 30K–32K token，留出输出空间。回执记录首个可见正文 TTFT、实际输入 token 数、引擎缓存 token 数和换算块数，同时检查两次纯回源与 L3 查询和命中计数。引擎未提供缓存 token 时，块数为空，前缀检查留待评委签认。

## 各跑一臂并对账

~~~~bash
python3 retest/retest.py direct --site retest/site.json --out evidence/direct
# 两臂切换时按现场规则恢复等价的引擎 KV 初始状态，隔离网关缓存命名空间，记录变更。
python3 retest/retest.py gateway --site retest/site.json --out evidence/gateway
python3 retest/retest.py compare --direct evidence/direct --gateway evidence/gateway \
  --out evidence/paired-report.json
~~~~

两臂各先回放 72 条预热请求，预热单独记录。测量窗口固定 600 秒，输出允许排空最多 120 秒。每臂按已归档的发出时刻回放 2,320 个合成请求。语义模式含 1,160 条同义改写及 1,160 条其他样本。逐字模式含 1,160 条新请求及其 1,160 条同体重复。除将 model 映射到现场的统一 ID 外，消息、温度、max_tokens 和流式参数沿用冻结输入。直连多副本按请求序号静态轮询。

对账要求两臂计划 ID 齐全、实际请求体指纹一致，按原实验规则验证答案与 SSE 完成。首字采用首段可见内容的客户端到达时刻。客户端 TPOT 取首末可见内容间隔除以 usage 报告的输出 token 数减一。没有完整流、模型返回思考/工具内容或 token 证据缺失的请求无 TPOT 样本。纯回源配对还需网关记录后端响应头，缓存回放与共享交付单独统计。报告保留整个窗口与前 120 秒的首字 P99、迟到 P99、成功分母和回放层级。

报告并列给出全交付 TPOT 和同 ID 纯回源 TPOT。`internal_diagnostic_tier` 依据首字 P99 与纯回源 TPOT 对照 30%/20%、15%/10% 与无退化参考线。仅作本地工程诊断，正式成绩以现场评委签认回执为准。复验共同留存官方统一工具读数、硬件证据、两臂复位、派发记录与口径签认。32K 表示服务上下文规格，长输入能力由独立真实分词探针核对。

启用 L3 后，使用 `probe_32k_context.py --semantic` 核对同一长前缀的短问改写命中、单字节事实改动强制回源，以及 20K 单条用户长问的 `guard_question_too_long` 计数。先独立预热源站和侧车，采集探针时暂停共享网关的其他流量。默认探针仍可采集冷、热两条长输入的源站 KV 整块数据。
