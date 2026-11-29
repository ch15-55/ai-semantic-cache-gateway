#!/usr/bin/env bash
set -Eeuo pipefail
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
allow_cpu=()
if [[ ${1:-} == --allow-cpu-fallback ]]; then
    allow_cpu=(--allow-cpu-fallback)
    shift
fi
if (($#)); then
    echo "usage: bash deploy/start-l3-gpu.sh [--allow-cpu-fallback]" >&2
    exit 1
fi

python_bin="${L3_PYTHON:-python3}"
mode="${L3_MODE:-llamacpp}"
device="${L3_GPU_DEVICE:-}"
device_args=()
if [[ -n "$device" ]] && device_tool="$("$python_bin" "$root/retest/l3_probe.py" device "$device")"; then
    export CUDA_VISIBLE_DEVICES="$device"
    if [[ "$device_tool" == ppu-smi ]]; then
        export PPU_VISIBLE_DEVICES="$device"
    fi
    device_args=(--device "$device")
elif ((${#allow_cpu[@]} == 0)); then
    echo "Set L3_GPU_DEVICE to a visible GPU/PPU index or UUID" >&2
    exit 1
else
    echo "WARNING: running with explicit CPU fallback permission" >&2
    device=""
fi

: "${L3_EMBEDDING_MODEL_PATH:?set L3_EMBEDDING_MODEL_PATH to local model files}"
: "${L3_RERANKER_MODEL_PATH:?set L3_RERANKER_MODEL_PATH to local model files}"
if [[ ! -r "$L3_EMBEDDING_MODEL_PATH" || ! -r "$L3_RERANKER_MODEL_PATH" ]]; then
    echo "L3 model paths must be readable local files or directories" >&2
    exit 1
fi
command -v setsid >/dev/null || { echo "setsid is required to manage L3 process groups" >&2; exit 1; }
fd_limit="$(ulimit -Sn)"
if [[ "$fd_limit" =~ ^[0-9]+$ ]] && ((fd_limit < 65535)); then
    echo "WARNING: file descriptor limit is $fd_limit, attempting ulimit -Sn 65535" >&2
    if ! ulimit -Sn 65535; then
        echo "WARNING: raise the service account's file descriptor limit before formal load" >&2
    fi
fi
"$python_bin" "$root/retest/l3_probe.py" redis-stack "${ROUTECACHE_PPU_REDIS_ADDR:-127.0.0.1:6379}"
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 VLLM_NO_USAGE_STATS=1
embedding_model="${L3_EMBEDDING_MODEL_NAME:-BAAI/bge-small-zh-v1.5}"
reranker_role="${L3_RERANKER_ROLE:-equivalence}"
case "$reranker_role" in
    equivalence) default_reranker_model=Qwen/Qwen2.5-1.5B-Instruct ;;
    reranker) default_reranker_model=BAAI/bge-reranker-base ;;
    *) echo "L3_RERANKER_ROLE must be equivalence or reranker" >&2; exit 1 ;;
esac
reranker_model="${L3_RERANKER_MODEL_NAME:-$default_reranker_model}"
embedding_port="${L3_EMBEDDING_PORT:-8101}"
reranker_port="${L3_RERANKER_PORT:-8102}"
host="${L3_HOST:-127.0.0.1}"
probe_host="${L3_PROBE_HOST:-127.0.0.1}"
run_dir="${L3_RUN_DIR:-$root/l3-run}"
receipt="${L3_GPU_PROCESS_FILE:-$root/gpu-process.json}"
mkdir -p -- "$run_dir"

read -r -a embedding_args <<< "${L3_EMBEDDING_EXTRA_ARGS:-}"
read -r -a reranker_args <<< "${L3_RERANKER_EXTRA_ARGS:-}"
check_args() {
    local arg previous=""
    for arg in "$@"; do
        case "$arg" in
            --device=none|--device=cpu|--cpu|-ngl=0|--gpu-layers=0|--n-gpu-layers=0|-hf|--hf-repo|--model-url|-mu)
                echo "Unsupported offline accelerator argument $arg" >&2
                return 1
                ;;
        esac
        if [[ "$previous" == --device && "${arg,,}" =~ ^(none|cpu)$ ]] ||
           [[ "$previous" =~ ^(-ngl|--gpu-layers|--n-gpu-layers)$ && "$arg" =~ ^0+$ ]]; then
            echo "CPU-only argument $previous $arg is forbidden" >&2
            return 1
        fi
        previous="$arg"
    done
}
check_args "${embedding_args[@]}"
check_args "${reranker_args[@]}"

case "$mode" in
    vllm)
        vllm="${L3_VLLM_BIN:-vllm}"
        fraction="${L3_VLLM_MEMORY_FRACTION:-0.25}"
        export PYTHONPATH="$root/deploy${PYTHONPATH:+:$PYTHONPATH}"
        vllm_limits=(--max-model-len 512 --middleware l3_vllm_limits.PoolingRequestLimits)
        embedding=("$vllm" serve "$L3_EMBEDDING_MODEL_PATH" --runner pooling --convert embed
            --served-model-name "$embedding_model" --host "$host" --port "$embedding_port"
            --gpu-memory-utilization "$fraction" "${vllm_limits[@]}")
        if [[ "$reranker_role" == equivalence ]]; then
            completion_port="${L3_COMPLETIONS_PORT:-8103}"
            engine=("$vllm" serve "$L3_RERANKER_MODEL_PATH" --served-model-name "$reranker_model"
                --host 127.0.0.1 --port "$completion_port" --gpu-memory-utilization "$fraction"
                --max-model-len "${L3_RERANKER_CTX:-2048}" --enable-prefix-caching
                --logprobs-mode processed_logprobs --generation-config vllm "${reranker_args[@]}")
            # Keep the listener and accelerator workers under the audited PID.
            reranker=(bash -c '
                engine_argc=$1
                shift
                engine=("${@:1:engine_argc}")
                shift "$engine_argc"
                "${engine[@]}" &
                engine_pid=$!
                "$@" &
                wrapper_pid=$!
                stop_pair() {
                    kill -TERM "$engine_pid" "$wrapper_pid" 2>/dev/null || true
                    wait "$engine_pid" "$wrapper_pid" 2>/dev/null || true
                }
                trap stop_pair EXIT
                trap "exit 143" TERM
                trap "exit 130" INT
                wait -n "$engine_pid" "$wrapper_pid"
            ' _ "${#engine[@]}" "${engine[@]}"
                "$python_bin" "$root/deploy/l3_openai_service.py" --backend vllm
                --endpoint "http://127.0.0.1:$completion_port/v1/completions"
                --host "$host" --port "$reranker_port" --model "$reranker_model"
                --yes-token-id "${L3_YES_TOKEN_ID:-14004}" --no-token-id "${L3_NO_TOKEN_ID:-8996}")
            reranker_args=()
        else
            reranker=("$vllm" serve "$L3_RERANKER_MODEL_PATH" --runner pooling
                --served-model-name "$reranker_model" --host "$host" --port "$reranker_port"
                --gpu-memory-utilization "$fraction" "${vllm_limits[@]}"
                --hf-overrides '{"sbert_ce_default_activation_function":"torch.nn.modules.linear.Identity"}')
        fi
        ;;
    llamacpp)
        llama="${L3_LLAMA_SERVER_BIN:-llama-server}"
        llama_device="${L3_LLAMA_DEVICE:-CUDA0}"
        check_args --device "$llama_device"
        embedding=("$python_bin" "$root/deploy/l3_llama_service.py" embedding --host "$host" --port "$embedding_port" --
            "$llama" -m "$L3_EMBEDDING_MODEL_PATH" --embedding --pooling cls --alias "$embedding_model"
            -c "${L3_EMBEDDING_CTX:-4096}" -b 512 -ub 512 -ngl 99 --device "$llama_device" -np "${L3_EMBEDDING_SLOTS:-4}")
        llama_reranker_args=(--reranking)
        llama_context=8192
        if [[ "$reranker_role" == equivalence ]]; then
            llama_reranker_args=(--cache-prompt --no-cache-idle-slots)
            llama_context=16384
        fi
        equivalence_batch_args=()
        if [[ "$reranker_role" == equivalence ]]; then
            equivalence_batch_args=(--equivalence-batch-max-docs "${L3_EQUIVALENCE_BATCH_MAX_DOCS:-8}")
            if [[ -n "${L3_EQUIVALENCE_BATCH_WORKERS:-}" ]]; then
                equivalence_batch_args+=(--equivalence-batch-workers "$L3_EQUIVALENCE_BATCH_WORKERS")
            fi
        fi
        reranker=("$python_bin" "$root/deploy/l3_llama_service.py" "$reranker_role" --host "$host" --port "$reranker_port" "${equivalence_batch_args[@]}" --
            "$llama" -m "$L3_RERANKER_MODEL_PATH" "${llama_reranker_args[@]}" --alias "$reranker_model"
            -c "${L3_RERANKER_CTX:-$llama_context}" -b 512 -ub 512 -ngl 99 --device "$llama_device" -np "${L3_RERANKER_SLOTS:-8}")
        ;;
    torch|python-torch)
        torch_device="${L3_TORCH_DEVICE:-cuda:0}"
        if [[ -z "$device" ]]; then
            torch_device="${L3_TORCH_DEVICE:-cpu}"
        fi
        embedding=("$python_bin" "$root/deploy/l3_torch_service.py" embedding "$L3_EMBEDDING_MODEL_PATH"
            --model "$embedding_model" --host "$host" --port "$embedding_port"
            --device "$torch_device" "${allow_cpu[@]}")
        reranker=("$python_bin" "$root/deploy/l3_torch_service.py" "$reranker_role" "$L3_RERANKER_MODEL_PATH"
            --model "$reranker_model" --host "$host" --port "$reranker_port"
            --device "$torch_device" "${allow_cpu[@]}")
        ;;
    *)
        echo "L3_MODE must be vllm, llamacpp or torch" >&2
        exit 1
        ;;
esac

pids=()
cleanup() {
    local pid
    for pid in "${pids[@]}"; do
        kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
    done
    if ((${#pids[@]})); then
        sleep 1
        for pid in "${pids[@]}"; do
            kill -KILL -- "-$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        done
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
setsid "${embedding[@]}" "${embedding_args[@]}" > "$run_dir/embedding.log" 2>&1 &
embedding_pid=$!
pids+=("$embedding_pid")
setsid "${reranker[@]}" "${reranker_args[@]}" > "$run_dir/reranker.log" 2>&1 &
reranker_pid=$!
pids+=("$reranker_pid")

probe_role=()
probe_p99=50
if [[ "$reranker_role" == equivalence ]]; then
    probe_role=(--equivalence)
    probe_p99=200
fi
if ! "$python_bin" "$root/retest/l3_probe.py" launch-gates \
    --embedding-pid "$embedding_pid" --embedding-url "http://$probe_host:$embedding_port/v1/embeddings" \
    --embedding-model "$embedding_model" \
    --reranker-pid "$reranker_pid" --reranker-url "http://$probe_host:$reranker_port/rerank" \
    --reranker-model "$reranker_model" --seconds "${L3_READY_SECONDS:-90}" \
    --max-p99-ms "${L3_RERANK_GATE_P99_MS:-$probe_p99}" --out "$receipt" "${probe_role[@]}" "${device_args[@]}" "${allow_cpu[@]}"; then
    echo "L3 startup gates failed. Service logs are in $run_dir" >&2
    exit 1
fi
trap - EXIT INT TERM
echo "L3 ready, embedding PID $embedding_pid, reranker PID $reranker_pid, audit receipt $receipt"
