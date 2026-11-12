# Qwen3.8-27B / two A100 / four replicas: estimated resource model

This profile is **estimated**, not measured, calibrated, or accepted A100 performance. It runs synthetic work; it does not execute Qwen weights. Real request lengths can drive it, but estimated benchmark results cannot establish real GPU TTFT, TPOT, throughput, or gateway speedup.

## Frozen target and provenance

- Two nominal 80,000,000,000-byte A100 GPUs; logical replicas 1/2 share GPU 0, 3/4 share GPU 1. Each replica is TP=1. PCIe planning bandwidth is 1,935 GB/s; the exact user's board variant is unknown. The dense BF16 ceiling is 312 TFLOP/s, without the sparsity multiplier. [NVIDIA specifications](https://www.nvidia.com/en-us/data-center/a100/).
- Candidate checkpoint: [RedHatAI/Qwen3.8-27B-INT4](https://huggingface.co/RedHatAI/Qwen3.8-27B-INT4), revision `e45c27e8f463817db788d141a73a3c235a0a7c0c`. Its two tensor files total 19,452,788,048 bytes, including MTP. This whole amount is a conservative resident/iteration-read proxy; allocation and the text-only working set have not been measured. The checkpoint uses GPTQ W4A16 compressed-tensors, group 128, with AWQ smoothing; not every tensor is INT4. No weights are downloaded by this builder.
- vLLM and FlashAttention-2 are the intended deployment target. The engine version is explicitly unmeasured. [FlashAttention-2 supports A100/Ampere](https://github.com/Dao-AILab/flash-attention); FlashAttention is an operator, not a separate 27B model.

Downloaded small metadata, optional model config, the estimate assumptions, and this builder are SHA256-bound in the profile. `evidence/sources.json` records all engineering parameters and source URLs. Source checkpoint metadata does not supply an A100 service-time curve.

## Memory and admission

Each replica reserves its checkpoint-byte estimate, 2 GiB runtime allowance, and a 14 GiB shared KV/recurrent cache budget. The latter two are explicit planning assumptions, not measured allocations. Per physical GPU the reservation is:

```text
2 * (19,452,788,048 + 2*2^30 + 14*2^30)
= 73,265,314,464 bytes
headroom against nominal 80e9 = 6,734,685,536 bytes
```

The [official architecture](https://huggingface.co/Qwen/Qwen3.8-27B/raw/main/config.json) has 16 full-attention and 48 linear-attention layers. With explicitly selected BF16 full-attention KV and FP32 temporal/BF16 convolution states:

```text
KV bytes/context unit = 16 layers * 2(K,V) * 4 KV heads * 256 dimensions * 2 bytes = 65,536
recurrent bytes/sequence = 48 * (48*128*128*4 + 10,240*3*2) = 153,944,064
```

These state shapes follow [vLLM's GDN shape calculator](https://raw.githubusercontent.com/vllm-project/vllm/main/vllm/model_executor/layers/mamba/mamba_utils.py). Dtype is deliberately explicit: vLLM `auto` can differ from the HF model's FP32 declaration. The checkpoint also carries FP8 KV calibration; this profile selects BF16 KV as a conservative planning target and does not credit an FP8 memory reduction.

Admission must charge `65,536*(prompt+generated)` plus one recurrent-state allocation per active request to its replica's 14 GiB cache. Context grows during decoding. At max 32 sequences, recurrent states alone consume 4,926,210,048 bytes, leaving about 154,208 full-attention context units in that cache before alignment and block overhead. Consequently max-sequences=32 and max-context=16,384 are individual caps, not a promise that all 32 maximum-length requests fit simultaneously. Runtime overhead and padding are simplified; real engine capacity can be lower.

## Timing estimate

The central estimate assumes compute efficiency 0.60 and HBM efficiency 0.75, plus 100 microseconds dispatch overhead per logical engine batch. These are editable engineering assumptions; neither the hardware ceilings nor these efficiencies are observed timing measurements. The active parameter count used for FLOPs is rounded to 27 billion.

For one engine batch let U be new prefill units (at most one sequence chunk, capped at 512), D the number of decoding sequences (at most 32), and C total participating live context units. The model is:

```text
FLOPs = 2*27e9*(U+D)
      + 4*16*24*256*(C*(D>0) + U*(C+U/2))
bytes = checkpoint_bytes + 65,536*(C+U+D)
      + 2*153,944,064*(D+(U>0))
duration = max(FLOPs/(312e12*0.60), bytes/(1935e9*0.75)) + 100e-6 seconds
```

The added full-attention term approximates QK/AV work. Total participating C is used as a conservative proxy for the prefill sequence's context because the bucket schema cannot express individual contexts. This intentionally overcharges mixed batches and makes duration nondecreasing in U, D, and C, which is needed for covering-bucket lookup. It is an engineering envelope approximation, not a guaranteed lower or upper bound on real GPU time. The 2P term approximates dense projection/MLP work and omits detailed dequantization and kernel scheduling. Recurrent state traffic is charged once in and once out per participating sequence per batch, not once for every prefill unit. Weight traffic is shared within one engine batch, but not between independent replica batches.

Both engines on a physical GPU must serialize their batches against that GPU's one compute/bandwidth budget. Four endpoints do not create four A100s. Between-GPU execution can overlap. Round-up buckets are monotone envelope approximations; their dimensions are upper limits for lookup, not independent physical capacities or guaranteed timing bounds. Prefix reuse, speculative decoding, CUDA-graph behavior, host/network delay, kernel-specific interference, and quality changes from quantization are not calibrated by this estimate.

## Generate and inspect

From the repository root:

```powershell
python services/mock-backend/profiles/build_qwen38_a100.py
```

The builder emits `qwen38-27b-2xa100-int4.json` and refreshes the evidence assumptions. It refuses a different reviewed checkpoint revision or tensor-file total. Optional `--compute-efficiency`, `--bandwidth-efficiency`, `--active-parameters`, `--peak-flops`, `--peak-bandwidth`, and `--dispatch-overhead-us` values are recorded in `sources.json`; changing them is a new estimated scenario, not a performance fix. Both D/G arms must consume the same frozen profile.

Real calibration requires the same checkpoint, engine/build, quantization backend, attention backend, cache dtype, board variant and co-located replica topology. Measure single/dual-engine prefill and decode batches across context and batch-size buckets, memory allocations and interference, then replace estimated cells with their bound measurements. Do not import llama.cpp GGUF single-stream numbers into a vLLM four-replica profile.
