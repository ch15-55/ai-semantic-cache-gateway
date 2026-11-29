# PPU 现场 L3 判等

网关把候选问句提交给 L3 判等服务。服务只把一个 token 的 `YES` 和 `NO` 对数似然差返回到 `/rerank`，用户回复仍来自上游推理副本或已验证的缓存。三个后端使用相同的提示词、长度限制、分数格式和 `/health` 接口。

## 外置模型

| 用途 | 模型 | 权重文件 | SHA-256 |
| --- | --- | --- | --- |
| PPU-vLLM、PyTorch | Qwen/Qwen2.5-1.5B-Instruct | `qwen-1.5b-hf/model.safetensors`，3,087,467,144 字节 | `dd924a11b4c220f385b51ffa522daea7c9f3d850e31b162bb5661df483c6d3ee` |
| llama.cpp GPU 或 CPU | Qwen2.5-1.5B-Instruct Q4_K_M | `qwen-1.5b-gguf/qwen2.5-1.5b-instruct-q4_k_m.gguf`，1,117,320,736 字节 | `6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e` |

从固定版本复制完整 HF 模型目录，连同 tokenizer、配置、许可证和权重。vLLM 的标签 ID 为 `YES=14004`、`NO=8996`，与该版本 tokenizer 对应。GGUF 同目录保留 LICENSE。将模型置于独立模型盘并用 `sha256sum` 核对，候选源码 ZIP 不携带这些文件。Embedding 仍用 BGE 和原 Redis Stack。 [HF 固定版本](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct/tree/989aa7980e4cf806f80c7fef2b1adb7bc71aa306) · [GGUF 固定版本](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF/tree/91cad51170dc346986eccefdc2dd33a9da36ead9)

## PPU-vLLM

使用现场批准的 PPU-vLLM 环境，从候选根目录运行。已有 BGE Embedding 服务时，只需启动判等服务。

```bash
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 VLLM_NO_USAGE_STATS=1
vllm serve /models/qwen-1.5b-hf --host 127.0.0.1 --port 8103 \
  --served-model-name Qwen/Qwen2.5-1.5B-Instruct --max-model-len 2048 \
  --enable-prefix-caching --logprobs-mode processed_logprobs --generation-config vllm
```

在另一终端运行下列封装。正式模板访问 8102 的 `/rerank`。已有 OpenAI 兼容服务可使用 `--backend openai`，它必须能返回同一步的两枚标签 logprobs。可用环境变量 `L3_OPENAI_API_KEY` 传递上游认证。封装在短同句探针通过后才启动监听。 [vLLM 启动参数](https://docs.vllm.ai/en/stable/cli/serve/) · [OpenAI 兼容协议](https://docs.vllm.ai/en/stable/serving/online_serving/openai_compatible_server/)

```bash
python3 deploy/l3_openai_service.py --backend vllm \
  --endpoint http://127.0.0.1:8103/v1/completions \
  --yes-token-id 14004 --no-token-id 8996 --port 8102
```

本机还需一并启动 BGE 时，用 `L3_MODE=vllm bash deploy/start-l3-gpu.sh`，并提供 `L3_GPU_DEVICE`、`L3_EMBEDDING_MODEL_PATH` 和指向 HF 目录的 `L3_RERANKER_MODEL_PATH`。该脚本会启动两个模型端点和封装，检查进程归属、启动探针和本机判等协议。

## PPU SAIL PyTorch

使用现场环境提供的 torch、Transformers 和 PPU CUDA 接口。判等执行一次批量前向传播并读取末位标签分数，CPU 仅在显式允许时启用。设备需加载厂商注册模块时设置 `L3_TORCH_DEVICE_MODULE`。

```bash
python3 deploy/l3_torch_service.py equivalence /models/qwen-1.5b-hf \
  --model Qwen/Qwen2.5-1.5B-Instruct --device cuda --port 8102
```

## llama.cpp GPU 和 CPU 兜底

```bash
python3 deploy/l3_llama_service.py equivalence --host 127.0.0.1 --port 8102 -- \
  llama-server -m /models/qwen-1.5b-gguf/qwen2.5-1.5b-instruct-q4_k_m.gguf \
  --alias Qwen/Qwen2.5-1.5B-Instruct --device CUDA0 -ngl 99 -np 8 \
  -c 16384 -b 512 -ub 512 --cache-prompt --no-cache-idle-slots --no-webui --log-verbosity 2
```

封装先等 llama-server 健康，再预热一个短判等请求。CPU 兜底使用支持同一 GGUF 的 CPU 版 llama-server，把 `--device CUDA0 -ngl 99` 改成 `-ngl 0`。独立访问 `/health` 并核对网关 `/readyz`。GPU 模板的判等启动探针单次上限 200 ms。两份模板的在线判等最多同时处理 4 个文档，排队上限 60 ms，发出 RPC 前至少保留 80 ms 查询预算。RPC 上限为 400 ms，实际时限同时受剩余查询预算约束。 llama-server 前缀复用说明

llama.cpp 判等默认使用 `L3_EQUIVALENCE_MICROBATCH=auto`，空闲到达立即发出，有在途工作时可为可合并文档保留最多 `L3_EQUIVALENCE_BATCH_WINDOW_MS`（默认 2 ms）。相同模型与认证的请求可共批，临近截止的请求提早发出。`1` 使用原微批调度，`0` 使用逐请求直通。启用微批时封装为 llama-server 补充 `--kv-unified`，要求后端支持该参数。`start-l3-gpu.sh` 可用 `L3_EQUIVALENCE_BATCH_MAX_DOCS` 和 `L3_EQUIVALENCE_BATCH_WORKERS` 设置文档上限和转发 worker 数。文档上限默认 8，auto 默认两个 worker，模式 1 默认一个。

## 现场关闭 L3

复制实际使用的 PPU 模板，将副本中的 `cache.l3.enabled` 设为 `false`。对副本执行 `./gateway-linux-amd64 -config "$CONFIG" -check-config`，通过后用同一副本重启网关并检查 `/readyz`。独立的判等、Embedding 进程可停止。记录本轮为关闭 L3 的档位，后续恢复时改用原模板并重新检查依赖。
