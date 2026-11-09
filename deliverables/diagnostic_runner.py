"""Finite AIPerf1024 diagnostic; request labels and actual paths are independent."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import time
import traceback

import psutil

from helpers import ROOT, ENVROOT, GIB, utc, save, sha, size_of, stop_benchmark
from native_stack import NativeStack, ASSETS, MODEL
from scheduler_audit import validate_cli, audit_inputs
from admission import LIMITS, TARGETS, require_controller_freeze
from storage_inventory import inventory, frozen_roots


def command(info, out, inputs, count=65536, concurrency=1024, workers=16):
    return [str(ENVROOT / 'venv/Scripts/aiperf.exe'), 'profile', '--model', MODEL,
            '--url', info['endpoint'].removesuffix('/v1/chat/completions'), '--endpoint-type', 'chat',
            '--api-key', info['api_key'], '--streaming', '--input-file', str(inputs),
            '--custom-dataset-type', 'mooncake_trace', '--no-fixed-schedule',
            '--dataset-sampling-strategy', 'sequential', '--concurrency', str(concurrency),
            '--request-count', str(count), '--request-timeout-seconds', '120',
            '--wait-for-model-timeout', '0', '--tokenizer', 'builtin', '--use-server-token-count',
            '--use-legacy-max-tokens', '--random-seed', '2026110303', '--workers-max', str(workers),
            '--record-processors', '4', '--ui', 'none', '--no-gpu-telemetry', '--log-level', 'WARNING',
            '--export-level', 'raw', '--export-http-trace', '--artifact-dir', str(out / 'artifacts')]


def environment(out):
    (out / 'artifacts').mkdir(exist_ok=True)
    env = os.environ.copy()
    env.update(TIKTOKEN_CACHE_DIR=str(ENVROOT / 'tiktoken-cache'), HF_HUB_OFFLINE='1',
               TOKENIZERS_PARALLELISM='false', NO_PROXY='127.0.0.1,localhost', no_proxy='127.0.0.1,localhost',
               PYTHONUTF8='1', PYTHONIOENCODING='utf-8', PYTHONDONTWRITEBYTECODE='1',
               TEMP=str(out / 'temp'), TMP=str(out / 'temp'), AIPERF_HTTP_CONNECTION_LIMIT='384',
               AIPERF_SERVICE_HEARTBEAT_MISSED_THRESHOLD='24', AIPERF_ZMQ_PULL_MAX_CONCURRENCY='1024',
               AIPERF_DATASET_MMAP_CACHE_DIR=str(ROOT / 'dataset-mmap-cache'),
               AIPERF_DATASET_MMAP_BASE_PATH=str(out / 'mmap'), AIPERF_DATASET_MMAP_CACHE_ENABLED='false')
    shim = Path(__file__).resolve().parent / 'io_shim'
    env['PYTHONPATH'] = str(shim) + (os.pathsep + env['PYTHONPATH'] if env.get('PYTHONPATH') else '')
    env['AIPERF_ARTIFACT_GZIP_ROOT'] = str((out / 'artifacts').resolve())
    return env


def run_arm(stack, root, arm, inputs, state, *, pilot=False):
    case = f'connection-{arm}' if pilot else f'c1024-{arm}'
    out = root / 'batches' / case
    out.mkdir(parents=True, exist_ok=False)
    count, concurrency, workers = (2048, 1024, 16) if pilot else (65536, 1024, 16)
    window = {'case': case, 'arm': arm, 'capacity': 1024, 'concurrency': concurrency,
              'planned_requests': count, 'state': 'preparing', 'started_at_utc': utc(),
              'pilot': pilot, 'failure': None, 'exit_code': None, 'limitations': []}
    save(out / 'window.json', window)
    state.update(state='preparing', case=case)
    save(root / 'checkpoint.json', state)
    print(json.dumps({'event': 'preparing', 'case': case}), flush=True)
    proc, children = None, {}
    try:
        info = stack.start_arm(arm, out, case)
        stack.prime(arm)
        stack.snapshot(out, 'before')
        (out / 'temp').mkdir()
        argv = command(info, out, inputs, count, concurrency, workers)
        if not pilot:
            save(out / 'resolved-config-audit.json', validate_cli(argv[2:]))
        redacted = list(argv)
        redacted[redacted.index('--api-key') + 1] = '<task-local-redacted>'
        save(out / 'launch.json', {'argv': redacted, 'inputs_sha256': sha(inputs), 'at_utc': utc(),
                                  'export_http_trace': True, 'dataset_cache_enabled': False})
        begin, last_disk_check, evidence_bytes = time.monotonic(), -10, 0
        aggregate_bytes, inventory_errors = 0, []
        psutil.cpu_percent(interval=None)
        with (out / 'aiperf.stdout.log').open('xb') as stdout, (out / 'aiperf.stderr.log').open('xb') as stderr, (out / 'resources.jsonl').open('x', encoding='utf-8') as resources:
            proc = subprocess.Popen(argv, cwd=out, env=environment(out), stdout=stdout, stderr=stderr,
                                    creationflags=subprocess.CREATE_NO_WINDOW)
            window.update(state='running', aiperf_pid=proc.pid, benchmark_started_at_utc=utc())
            save(out / 'window.json', window)
            state.update(state='running', case=case, aiperf_pid=proc.pid)
            save(root / 'checkpoint.json', state)
            print(json.dumps({'event': 'window_started', 'case': case, 'pid': proc.pid}), flush=True)
            while proc.poll() is None:
                try:
                    for child in psutil.Process(proc.pid).children(recursive=True):
                        children[child.pid] = child.create_time()
                except psutil.NoSuchProcess:
                    pass
                elapsed = time.monotonic() - begin
                if elapsed - last_disk_check >= 10:
                    owned = inventory([out])
                    global_inventory = inventory(frozen_roots(Path(__file__).with_name('constraints-audit.json')))
                    evidence_bytes = owned['gate_bytes']
                    aggregate_bytes = global_inventory['gate_bytes']
                    inventory_errors = owned['errors'] + global_inventory['errors']
                    last_disk_check = elapsed
                sample = {'at_utc': utc(), 'elapsed_seconds': elapsed,
                          'available_memory_bytes': psutil.virtual_memory().available,
                          'volume_free_bytes': psutil.disk_usage(ROOT.anchor).free,
                          'evidence_bytes': evidence_bytes, 'host_cpu_percent': psutil.cpu_percent(interval=None),
                          'aggregate_evidence_bytes': aggregate_bytes, 'inventory_errors': inventory_errors,
                          'processes': []}
                for pid in [os.getpid(), proc.pid, *children.keys(), *stack.live_pids()]:
                    try:
                        child = psutil.Process(pid)
                        cpu = child.cpu_times()
                        roles = {record['pid']: record['name'] for record in stack.processes}
                        sample['processes'].append({'pid': pid, 'rss': child.memory_info().rss,
                            'cpu_seconds': cpu.user + cpu.system, 'create_time': child.create_time(),
                            'role': 'controller_capture' if pid == os.getpid() else roles.get(pid, 'aiperf_client')})
                    except psutil.NoSuchProcess:
                        pass
                try:
                    _, _, raw = stack._request(f"http://127.0.0.1:{stack._ports['mock']}/metrics", timeout=2)
                    values = re.findall(r'^vllm:num_requests_running(?:\{[^\n]*\})?\s+([0-9.]+)', raw.decode(), re.M)
                    sample['mock_running'] = sum(map(float, values)) if values else None
                except Exception as error:
                    sample['mock_probe_error'] = repr(error)
                resources.write(json.dumps(sample) + '\n')
                resources.flush()
                reason = None
                if inventory_errors:
                    reason = 'evidence_inventory_incomplete'
                elif aggregate_bytes >= LIMITS['aggregate_early_bytes']:
                    reason = 'inherited_aggregate_early_line'
                elif sample['available_memory_bytes'] < LIMITS['memory_floor_bytes']:
                    reason = 'inherited_live_memory_floor'
                elif sample['volume_free_bytes'] < LIMITS['disk_floor_bytes']:
                    reason = 'inherited_disk_floor'
                elif evidence_bytes >= LIMITS['arm_early_bytes']:
                    reason = 'inherited_arm_evidence_early_line'
                elif elapsed > (240 if pilot else 900):
                    reason = 'client_outer_timeout'
                elif any(capture.status()['error'] for record in stack.processes for capture in record.get('captures', [])):
                    reason = 'lossless_log_capture_failure'
                if reason:
                    window['limitations'].append(reason)
                    raise RuntimeError(reason)
                time.sleep(1)
        window.update(exit_code=proc.wait(), benchmark_wall_seconds=time.monotonic() - begin)
        if window['exit_code'] != 0:
            raise RuntimeError(f"AIPerf exit {window['exit_code']}")
        path = out / 'artifacts/profile_export_aiperf.json'
        if not path.is_file():
            raise RuntimeError('native statistics missing')
        summary = json.loads(path.read_text(encoding='utf-8'))
        window['brief'] = {key: summary.get(key) for key in ('request_count', 'error_request_count', 'request_throughput',
                         'time_to_first_token', 'inter_token_latency', 'output_token_throughput', 'effective_concurrency')}
        window['state'] = 'complete'
    except Exception as error:
        window.update(state='failed', failure=repr(error), traceback=traceback.format_exc())
    finally:
        window['owned_children_still_alive'] = stop_benchmark(proc, children)
        if proc is not None:
            window['exit_code'] = proc.poll()
        try:
            stack.snapshot(out, 'after')
        except Exception as error:
            window['snapshot_failure'] = repr(error)
        try:
            stack.stop_arm()
        except Exception as error:
            window.update(state='failed', cleanup_failure=repr(error))
        window['finished_at_utc'] = utc()
        save(out / 'window.json', window)
        print(json.dumps({'event': 'window_closed', 'case': case, 'state': window['state'],
                          'failure': window['failure'], 'limitations': window['limitations']}), flush=True)
    if window['state'] != 'complete' or window['owned_children_still_alive']:
        raise RuntimeError(f'client/setup/export failure in {case}; stop dispatch')
    return window


