"""Build an explicitly estimated shared-GPU profile from frozen small evidence.

No weights are downloaded. No GPU benchmark is executed. See MODEL.md.
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import math
from pathlib import Path

HERE = Path(__file__).resolve().parent
PINNED_MODEL = 'e45c27e8f463817db788d141a73a3c235a0a7c0c'
PREFILL_BUCKETS = [0, 1, 16, 32, 64, 128, 256, 512]
DECODE_BUCKETS = [0, 1, 2, 4, 8, 16, 32]
CONTEXT_BUCKETS = [1024, 4096, 16384, 65536, 262144, 524288, 1048576]
GIB = 1 << 30
KV_BYTES = 65536
RECURRENT_BYTES = 153944064


def load(path: Path):
    return json.loads(path.read_text(encoding='utf-8'))


def digest(path: Path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def dump(path: Path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def duration(prefill: int, decode: int, context: int, weight_bytes: int, args):
    """One logical engine's batch; the runtime serializes peers on one GPU.

    context is the sum of live context units participating in this batch. A
    prefill chunk is modeled as one sequence, alongside zero or more decoders.
    The bucket uses total participating context as a conservative prefill
    context proxy, so covering buckets are monotone. This is an engineering
    approximation, not a guaranteed bound on real engine timing.
    """
    units = prefill + decode
    base_flops = 2 * args.active_parameters * units
    attention_factor = 4 * 16 * 24 * 256
    attention_flops = attention_factor * (
        (context if decode else 0)
        + prefill * (context + prefill / 2)
    )
    sequences = decode + int(prefill > 0)
    traffic = (
        weight_bytes
        + KV_BYTES * (context + units)
        + 2 * RECURRENT_BYTES * sequences
    )
    compute_seconds = (base_flops + attention_flops) / (
        args.peak_flops * args.compute_efficiency
    )
    memory_seconds = traffic / (args.peak_bandwidth * args.bandwidth_efficiency)
    return max(1, math.ceil(
        (max(compute_seconds, memory_seconds) + args.dispatch_overhead_us / 1e6) * 1e9
    ))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=HERE / 'qwen38-27b-2xa100-int4.json')
    parser.add_argument('--compute-efficiency', type=float, default=.60)
    parser.add_argument('--bandwidth-efficiency', type=float, default=.75)
    parser.add_argument('--active-parameters', type=float, default=27e9)
    parser.add_argument('--peak-flops', type=float, default=312e12)
    parser.add_argument('--peak-bandwidth', type=float, default=1935e9)
    parser.add_argument('--dispatch-overhead-us', type=float, default=100.)
    args = parser.parse_args()
    if not (0 < args.compute_efficiency <= 1 and 0 < args.bandwidth_efficiency <= 1):
        parser.error('efficiencies must be in (0, 1]')
    if min(args.active_parameters, args.peak_flops, args.peak_bandwidth) <= 0 or args.dispatch_overhead_us < 0:
        parser.error('hardware/model values must be positive and overhead nonnegative')
    if args.output.resolve().parent != HERE:
        parser.error('output must stay beside the evidence directory')

    metadata_path = HERE / 'evidence/redhat-int4-metadata.json'
    metadata = load(metadata_path)
    if metadata['sha'] != PINNED_MODEL:
        raise SystemExit('INT4 metadata revision differs from the reviewed model')
    weight_bytes = sum(
        entry['size'] for entry in metadata['siblings']
        if entry['rfilename'].endswith('.safetensors')
    )
    if weight_bytes != 19452788048:
        raise SystemExit('checkpoint size changed; re-review the memory estimate')
    assumptions = {
        'status': 'estimated, not measured or calibrated',
        'hardware_target': '2 x A100 80 GB, PCIe planning envelope; exact board variant unknown',
        'memory_bytes_per_gpu': 80000000000,
        'peak_dense_bf16_flops_per_second': args.peak_flops,
        'peak_hbm_bytes_per_second': args.peak_bandwidth,
        'compute_efficiency': args.compute_efficiency,
        'bandwidth_efficiency': args.bandwidth_efficiency,
        'active_parameter_count_for_flops': args.active_parameters,
        'dispatch_overhead_us': args.dispatch_overhead_us,
        'weight_read_bytes_per_engine_batch': weight_bytes,
        'weight_estimation': 'all checkpoint tensor file bytes including unused vision/MTP as a conservative resident/traffic proxy; runtime allocation not measured',
        'runtime_bytes_per_replica': 2 * GIB,
        'cache_bytes_per_replica': 14 * GIB,
        'memory_scope': 'cache_bytes jointly covers full-attention KV and GDN recurrent/conv states',
        'recurrent_dtype': 'temporal float32, conv bfloat16; explicitly chosen, not inferred vLLM auto',
        'kv_dtype': 'bfloat16 planning target; checkpoint FP8 KV calibration is not used as a BF16 memory reduction',
        'full_attention_layers': 16,
        'full_attention_query_heads': 24,
        'full_attention_kv_heads': 4,
        'full_attention_head_dim': 256,
        'linear_attention_layers': 48,
        'recurrent_formula': '48 * (48 * 128 * 128 * 4 + 10240 * 3 * 2) = 153944064 bytes/sequence',
        'kv_formula': '16 * 2 * 4 * 256 * 2 = 65536 bytes/context unit',
        'flops_formula': '2*P*(U+D) + 4*16*24*256*(C*(D>0) + U*(C+U/2))',
        'traffic_formula': 'checkpoint_bytes + 65536*(C+U+D) + 2*153944064*(D+(U>0))',
        'duration_formula': 'max(FLOPs/(peak_flops*compute_efficiency), traffic/(peak_bandwidth*bandwidth_efficiency)) + dispatch_overhead_us/1e6',
        'context_bucket_semantics': 'C is total participating live context for one logical engine batch, not per-request maximum',
        'mixed_batch_approximation': 'one prefill sequence per engine batch; total participating context used as a conservative prefill context proxy to keep covering buckets monotone; not a guaranteed real-timing bound; no speculative decoding',
        'shared_gpu_rule': 'logical engines on the same physical GPU must serialize their estimated batches; neither owns a separate peak compute/bandwidth budget',
        'sources': [
            'https://huggingface.co/api/models/RedHatAI/Qwen3.8-27B-INT4?blobs=true',
            'https://huggingface.co/RedHatAI/Qwen3.8-27B-INT4/blob/' + PINNED_MODEL + '/config.json',
            'https://huggingface.co/Qwen/Qwen3.8-27B/raw/main/config.json',
            'https://www.nvidia.com/en-us/data-center/a100/',
            'https://github.com/Dao-AILab/flash-attention',
            'https://raw.githubusercontent.com/vllm-project/vllm/main/vllm/model_executor/layers/mamba/mamba_utils.py',
        ],
        'prefill_buckets': PREFILL_BUCKETS,
        'decode_buckets': DECODE_BUCKETS,
        'total_context_buckets': CONTEXT_BUCKETS,
    }
    sources_path = HERE / 'evidence/sources.json'
    dump(sources_path, assumptions)
    evidence_paths = [
        ('int4-checkpoint-metadata', metadata_path),
        ('official-checkpoint-metadata', HERE / 'evidence/qwen38-official-metadata.json'),
        ('estimate-assumptions', sources_path),
        ('roofline-estimator', Path(__file__).resolve()),
    ]
    for name in ['qwen38-official-config.json', 'redhat-int4-config.json']:
        path = HERE / 'evidence' / name
        if path.exists():
            evidence_paths.append((name.removesuffix('.json'), path))
    evidence = [{
        'id': identity,
        'path': path.relative_to(HERE).as_posix(),
        'source': ('hardware-constrained estimate; see evidence/sources.json' if identity == 'roofline-estimator' else 'see evidence/sources.json'),
        'sha256': digest(path),
    } for identity, path in evidence_paths]
    replicas = [{
        'id': f'mock-{index + 1}',
        'listen': f'127.0.0.1:{19101 + index}',
        'gpu_id': f'gpu-{index // 2}',
        'weight_bytes': weight_bytes,
        'runtime_bytes': 2 * GIB,
        'cache_bytes': 14 * GIB,
        'max_sequences': 32,
        'max_context_units': 16384,
        'kv_bytes_per_token': KV_BYTES,
        'recurrent_bytes_per_sequence': RECURRENT_BYTES,
        'prefill_chunk_units': 512,
        'max_batched_prefill_units': 512,
    } for index in range(4)]
    timing = [{
        'gpu_id': f'gpu-{gpu}',
        'max_prefill_units': prefill,
        'max_decode_sequences': decode,
        'max_context_units': context,
        'duration_ns': duration(prefill, decode, context, weight_bytes, args),
        'evidence_id': 'roofline-estimator',
    } for gpu, prefill, decode, context in itertools.product(
        range(2), PREFILL_BUCKETS, DECODE_BUCKETS, CONTEXT_BUCKETS
    ) if prefill or decode]
    profile = {
        'schema_version': 'shared-gpu-mock-v1',
        'calibration_status': 'estimated',
        'model': {
            'id': 'RedHatAI/Qwen3.8-27B-INT4',
            'revision': PINNED_MODEL,
            'quantization': 'compressed-tensors GPTQ W4A16 group128',
            'attention_backend': 'FlashAttention-2 planning target',
            'engine': 'vLLM',
            'engine_version': 'UNMEASURED; no GPU engine executed',
        },
        'gpus': [{'id': f'gpu-{index}', 'memory_bytes': 80000000000} for index in range(2)],
        'replicas': replicas,
        'timing_cells': timing,
        'evidence': evidence,
    }
    dump(args.output, profile)
    budget = 2 * (weight_bytes + 2 * GIB + 14 * GIB)
    print(json.dumps({
        'profile': args.output.name, 'calibration_status': 'estimated',
        'timing_cells': len(timing), 'gpu_budget_bytes': budget,
        'gpu_headroom_bytes': 80000000000 - budget,
        'sample_duration_ms': {
            'prefill512_decode0_context4096': duration(512, 0, 4096, weight_bytes, args) / 1e6,
            'prefill0_decode1_context4096': duration(0, 1, 4096, weight_bytes, args) / 1e6,
            'prefill0_decode16_context65536': duration(0, 16, 65536, weight_bytes, args) / 1e6,
            'prefill512_decode16_context65536': duration(512, 16, 65536, weight_bytes, args) / 1e6,
        },
    }, indent=2))


if __name__ == '__main__':
    main()
