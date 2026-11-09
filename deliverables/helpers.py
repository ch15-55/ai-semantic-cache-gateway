"""Isolated AIPerf diagnostic; historical campaigns and source trees are read-only."""
import argparse
import datetime as dt
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback

import psutil

ROOT = Path(__file__).resolve().parent
WORKSPACE = ROOT.parent
PRIOR = WORKSPACE / 'jmeter-mock-l3-cap2048-20261103-092532-v3'
ENVROOT = WORKSPACE / 'aiperf-mock-c200-60s-20261103-002925-0bb14c'
GIB = 1024**3


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def size_of(root):
    total = 0
    for folder, _, files in os.walk(root):
        for name in files:
            try:
                total += (Path(folder) / name).stat().st_size
            except FileNotFoundError:
                pass
    return total


def stop_benchmark(proc, children):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    alive = []
    for pid, created in children.items():
        try:
            child = psutil.Process(pid)
            if child.create_time() == created and child.is_running():
                child.terminate()
                alive.append(child)
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(alive, timeout=5)
    for child in alive:
        try:
            child.kill()
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(alive, timeout=5)
    return [p.pid for p in alive]


def prepare():
    source = PRIOR / 'workload.json'
    workload = json.loads(source.read_text(encoding='utf-8'))
    inputs = ROOT / 'inputs.jsonl'
    rows = []
    for novel, repeat in zip(workload['new_prompts'], workload['repeat_prompts'], strict=True):
        rows.extend([{'text': novel['prompt']}, {'text': repeat['prompt']}])
    with inputs.open('x', encoding='utf-8') as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + '\n')
    return inputs, len(rows), {'source': str(source), 'source_sha256': sha(source), 'input_sha256': sha(inputs)}


def run_arm(stack, concurrency, arm, inputs, pool_size, state, pull_max_concurrency=None):
    case = f'c{concurrency:04d}-{arm}'
    out = ROOT / 'batches' / case
    out.mkdir(parents=True, exist_ok=False)
    stack.capacity = concurrency
    window = {'case': case, 'concurrency': concurrency, 'arm': arm, 'state': 'preparing',
              'seconds': 60, 'started_at_utc': utc(), 'failure': None,
              'exit_code': None, 'limitations': [], 'owned_children_still_alive': []}
    save(out / 'window.json', window)
    state.update(state='preparing', case=case)
    save(ROOT / 'checkpoint.json', state)
    print(json.dumps({'event': 'preparing', 'case': case}), flush=True)
    proc, children = None, {}
    try:
        info = stack.start_arm(arm, out, case)
        stack.prime(arm)
        stack.snapshot(out, 'before')
        (out / 'temp').mkdir()
        argv = [str(ENVROOT / 'venv/Scripts/aiperf.exe'), 'profile', '--model', info['model'],
                '--url', info['endpoint'].removesuffix('/v1/chat/completions'),
                '--endpoint-type', 'chat', '--api-key', info['api_key'], '--streaming',
                '--concurrency', str(concurrency), '--benchmark-duration', '60',
                '--request-count', '2000000', '--benchmark-grace-period', '150',
                '--request-timeout-seconds', '120', '--wait-for-model-timeout', '0',
                '--input-file', str(inputs), '--custom-dataset-type', 'random_pool',
                '--num-dataset-entries', str(pool_size), '--tokenizer', 'builtin',
                '--use-server-token-count', '--use-legacy-max-tokens',
                '--extra-inputs', 'max_tokens:512', 'temperature:0', '--random-seed', '2026110303',
                '--workers-max', '16', '--record-processors', '4', '--ui', 'none',
                '--no-gpu-telemetry', '--export-level', 'raw', '--artifact-dir', str(out / 'artifacts')]
        env = os.environ.copy()
        env.update(TIKTOKEN_CACHE_DIR=str(ENVROOT / 'tiktoken-cache'), HF_HUB_OFFLINE='1',
                   TOKENIZERS_PARALLELISM='false', NO_PROXY='127.0.0.1,localhost',
                   no_proxy='127.0.0.1,localhost', PYTHONUTF8='1', PYTHONIOENCODING='utf-8',
                   TEMP=str(out / 'temp'), TMP=str(out / 'temp'),
                   AIPERF_HTTP_CONNECTION_LIMIT='384', AIPERF_SERVICE_HEARTBEAT_MISSED_THRESHOLD='24')
        if pull_max_concurrency is not None:
            env['AIPERF_ZMQ_PULL_MAX_CONCURRENCY'] = str(pull_max_concurrency)
        redacted_argv = list(argv)
        redacted_argv[redacted_argv.index('--api-key') + 1] = '<task-local-redacted>'
        save(out / 'launch.json', {'at_utc': utc(), 'argv': redacted_argv,
                                  'input_sha256': sha(inputs), 'aiperf_version': importlib.metadata.version('aiperf'),
                                  'heartbeat_interval_s': 5, 'heartbeat_missed_threshold': 24,
                                  'heartbeat_suspicion_s': 120, 'artifact_limit_bytes': 4 * GIB})
        if pull_max_concurrency is not None:
            launch = json.loads((out / 'launch.json').read_text(encoding='utf-8'))
            launch['zmq_pull_max_concurrency'] = pull_max_concurrency
            save(out / 'launch.json', launch)
        begin = time.monotonic()
        last_disk_check = 0
        evidence_bytes = 0
        psutil.cpu_percent(interval=None)
        with (out / 'aiperf.stdout.log').open('xb') as stdout, (out / 'aiperf.stderr.log').open('xb') as stderr, (out / 'resources.jsonl').open('x', encoding='utf-8') as samples:
            proc = subprocess.Popen(argv, cwd=out, env=env, stdout=stdout, stderr=stderr,
                                    creationflags=subprocess.CREATE_NO_WINDOW)
            window.update(state='running', aiperf_pid=proc.pid, benchmark_started_at_utc=utc())
            save(out / 'window.json', window)
            state.update(state='running', case=case, aiperf_pid=proc.pid)
            save(ROOT / 'checkpoint.json', state)
            print(json.dumps({'event': 'window_started', 'case': case, 'pid': proc.pid}), flush=True)
            while proc.poll() is None:
                try:
                    for child in psutil.Process(proc.pid).children(recursive=True):
                        children[child.pid] = child.create_time()
                except psutil.NoSuchProcess:
                    pass
                elapsed = time.monotonic() - begin
                if elapsed - last_disk_check >= 10:
                    evidence_bytes = size_of(out)
                    last_disk_check = elapsed
                sample = {'at_utc': utc(), 'elapsed_seconds': elapsed,
                          'available_memory_bytes': psutil.virtual_memory().available,
                          'volume_free_bytes': psutil.disk_usage(ROOT.anchor).free,
                          'evidence_bytes': evidence_bytes, 'host_cpu_percent': psutil.cpu_percent(interval=None)}
                sample['processes'] = []
                for pid in [proc.pid, *children.keys(), *stack.live_pids()]:
                    try:
                        p = psutil.Process(pid)
                        sample['processes'].append({'pid': pid, 'rss': p.memory_info().rss})
                    except psutil.NoSuchProcess:
                        pass
                try:
                    _, _, raw = stack._request(f"http://127.0.0.1:{stack._ports['mock']}/metrics", timeout=2)
                    values = re.findall(r'^vllm:num_requests_running(?:\{[^\n]*\})?\s+([0-9.]+)', raw.decode(), re.M)
                    sample['mock_running'] = sum(map(float, values)) if values else None
                except Exception as exc:
                    sample['mock_probe_error'] = repr(exc)
                samples.write(json.dumps(sample) + '\n')
                samples.flush()
                reason = None
                if sample['available_memory_bytes'] < 4 * GIB:
                    reason = 'available_memory_below_4GiB'
                elif sample['volume_free_bytes'] < 24 * GIB:
                    reason = 'volume_free_below_24GiB'
                elif evidence_bytes > 4 * GIB:
                    reason = 'arm_evidence_exceeds_4GiB'
                elif elapsed > 420:
                    reason = 'aiperf_outer_timeout_420s'
                if reason:
                    window['limitations'].append(reason)
                    raise RuntimeError(reason)
                time.sleep(1)
        window.update(exit_code=proc.wait(), benchmark_wall_seconds=time.monotonic() - begin)
        stack.snapshot(out, 'after')
        if window['exit_code'] != 0:
            raise RuntimeError(f"AIPerf exit {window['exit_code']}")
        summary_path = out / 'artifacts/profile_export_aiperf.json'
        if not summary_path.is_file():
            raise RuntimeError('AIPerf summary missing')
        summary = json.loads(summary_path.read_text(encoding='utf-8'))
        window['brief'] = {k: summary.get(k) for k in ('request_count', 'error_request_count', 'request_throughput', 'time_to_first_token', 'inter_token_latency', 'output_token_throughput', 'effective_concurrency')}
        window['state'] = 'complete'
    except Exception as exc:
        window.update(state='failed', failure=repr(exc), traceback=traceback.format_exc())
    finally:
        window['owned_children_still_alive'] = stop_benchmark(proc, children)
        if proc is not None:
            window['exit_code'] = proc.poll()
        stack.stop_arm()
        window['finished_at_utc'] = utc()
        save(out / 'window.json', window)
        print(json.dumps({'event': 'window_closed', 'case': case, 'state': window['state'],
                          'failure': window['failure'], 'brief': {k: v.get('p99', v.get('avg')) if isinstance(v, dict) else v for k, v in window.get('brief', {}).items()}}), flush=True)
    if window['owned_children_still_alive']:
        raise RuntimeError('owned AIPerf children remain alive')
    if window['limitations']:
        raise RuntimeError(str(window['limitations']))
    if window['state'] != 'complete':
        raise RuntimeError(window['failure'])
    return window


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--concurrencies', type=int, nargs='+', default=[2**n for n in range(1, 13)])
    args = parser.parse_args()
    if any(c not in [2**n for n in range(1, 13)] for c in args.concurrencies):
        raise ValueError('unsupported concurrency')
    with (ROOT / 'campaign-reservation.json').open('x', encoding='utf-8') as f:
        json.dump({'at_utc': utc(), 'purpose': 'user-requested standalone AIPerf baseline/L3 diagnostic'}, f)
    from native_stack import NativeStack
    inputs, pool_size, source = prepare()
    save(ROOT / 'protocol.json', {'schema': 'aiperf_matched_capacity_sweep_v1', 'at_utc': utc(),
         'concurrencies': args.concurrencies, 'arms': ['baseline', 'l3'], 'seconds_each': 60,
         'baseline': 'direct Mock', 'l3': 'complete Gateway L1/L2/L3; real CPU embedding/reranker and Qdrant',
         'capacity_policy': 'Mock max-inflight and Gateway instance/short/long capacity equal current C',
         'latency_model': {'base_latency_ms': 120, 'tpot_ms': 8, 'queue_threshold': 16,
                          'queue_slope_ms': 30, 'queue_max_ms': 800, 'batch_threshold': 6,
                          'batch_slope': 0.08, 'batch_max_multiple': 4, 'seed': 2026110101},
         'workload': 'fixed-seed random_pool of 7200 arithmetic and 7200 semantic-repeat public synthetic prompts; pool reused, not a strict NEW window; same dataset/seed for every arm',
         'input_pool_size': pool_size, 'input_sources': source, 'priming_requests_each': 4,
         'priming_excluded_from_measurement': True, 'l3_query_concurrency': 4,
         'gateway_queue_wait_ms': 120000, 'aiperf_version': importlib.metadata.version('aiperf'),
         'aiperf_workers_max': 16, 'record_processors': 4, 'http_connection_limit_each_worker': 384, 'request_cap': 500000,
         'request_timeout_s': 120, 'grace_period_s': 150, 'outer_timeout_s': 420,
         'unit': 'Mock output work units reported by server usage; not real model tokens',
         'percentiles': 'AIPerf native linear interpolation; independent checks nearest rank',
         'historical_finite_campaign': 'unchanged; this standalone user request does not resume historical performance goal',
         'script_sha256': {p.name: sha(p) for p in (ROOT / 'runner.py', ROOT / 'native_stack.py')}})
    state = {'state': 'starting', 'started_at_utc': utc(), 'completed_windows': 0, 'expected_windows': len(args.concurrencies)*2}
    save(ROOT / 'checkpoint.json', state)
    stack = None
    try:
        if psutil.virtual_memory().available < 8 * GIB:
            raise RuntimeError('prestart available memory below 8GiB')
        stack = NativeStack(ROOT, capacity=args.concurrencies[0])
        stack.start_dependencies()
        for c in args.concurrencies:
            for arm in ('baseline', 'l3'):
                result = run_arm(stack, c, arm, inputs, pool_size, state)
                state['completed_windows'] += 1
                with (ROOT / 'campaign-results.jsonl').open('a', encoding='utf-8') as f:
                    f.write(json.dumps(result, ensure_ascii=False) + '\n')
                save(ROOT / 'checkpoint.json', state)
            if size_of(ROOT) > 16 * GIB:
                raise RuntimeError('whole campaign evidence exceeds 16GiB')
        state.update(state='complete', finished_at_utc=utc())
    except Exception as exc:
        state.update(state='incomplete', failure=repr(exc), traceback=traceback.format_exc())
        print(json.dumps({'event': 'campaign_error', 'error': repr(exc)}), flush=True)
    finally:
        try:
            if stack is not None:
                stack.close()
            state['cleanup'] = 'owned service processes exited; semantic drain unverified'
        except Exception as exc:
            state.update(state='incomplete', cleanup_failure=repr(exc))
        state['finished_at_utc'] = utc()
        save(ROOT / 'checkpoint.json', state)
    return 0 if state['state'] == 'complete' else 1


if __name__ == '__main__':
    raise SystemExit(main())
