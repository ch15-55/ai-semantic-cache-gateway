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
from storage_inventory import frozen_roots
from live_inventory_retry_v2 import LiveInventory, LiveInventoryFailure


def command(info, out, inputs, count=8192, concurrency=1024, workers=16):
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


_aggregate_collector = None
_action_root = None


def reset_live_inventory_action(root):
    global _aggregate_collector, _action_root
    root = Path(root).resolve(strict=True)
    if _action_root is not None:
        raise RuntimeError('Live inventory action already initialized; never reset high-water')
    _action_root, _aggregate_collector = root, None


def live_collectors(root, out, stack):
    global _aggregate_collector
    if _action_root != Path(root).resolve(strict=True):
        raise RuntimeError('No matching explicit inventory action')
    active_storage = (Path(stack.base) / 'dependencies/qdrant-storage').resolve(strict=True)
    active_storage.relative_to(Path(stack.base).resolve(strict=True))
    own = LiveInventory([out, stack.base], out / 'live-inventory-history.jsonl',
                        allowed_retry_roots=[active_storage])
    if _aggregate_collector is None:
        _aggregate_collector = LiveInventory(frozen_roots(Path(__file__).with_name('constraints-audit.json')),
            root / 'aggregate-live-inventory-history.jsonl', allowed_retry_roots=[active_storage])
    else:
        _aggregate_collector.set_allowed_retry_roots([active_storage])
    return own, _aggregate_collector


def collect_live_resources(own_collector, aggregate_collector):
    own = own_collector.collect()
    aggregate = aggregate_collector.collect()
    return own, aggregate


def run_arm(stack, root, role, inputs, state, *, pilot=False):
    if pilot is not True:
        raise ValueError('Acquire diagnostic supports only the bounded8192 path')
    if role not in ('control-2ms', 'treatment-8ms'):
        raise ValueError('Only fixed Gateway control-2ms/treatment-8ms roles are supported')
    arm = 'l3'
    stack.set_role(role)
    case = 'acquire-' + role
    out = root / 'batches' / case
    out.mkdir(parents=True, exist_ok=False)
    count, concurrency, workers = (8192, 1024, 16) if pilot else (65536, 1024, 16)
    window = {'case': case, 'arm': arm, 'capacity': 1024, 'concurrency': concurrency,
              'planned_requests': count, 'state': 'preparing', 'started_at_utc': utc(),
              'pilot': pilot, 'scope': 'nonscore_acquire_timeout_diagnostic',
              'role': role, 'acquire_timeout_ms': 2 if role == 'control-2ms' else 8,
              'failure': None, 'exit_code': None, 'limitations': []}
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
        own_collector, aggregate_collector = live_collectors(root, out, stack)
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
                    owned, global_inventory = collect_live_resources(own_collector, aggregate_collector)
                    evidence_bytes = owned['gate_bytes']
                    aggregate_bytes = global_inventory['gate_bytes']
                    inventory_errors = owned['errors'] + global_inventory['errors']
                    elapsed = time.monotonic() - begin
                    last_disk_check = elapsed  # Recheck end-to-end timeout after synchronous scans.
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
                sample.update(poll_mock_metrics(stack))
                resources.write(json.dumps(sample) + '\n')
                resources.flush()
                reason = None
                if inventory_errors:
                    reason = 'evidence_inventory_incomplete'
                elif aggregate_bytes >= LIMITS['aggregate_early_bytes']:
                    reason = 'inherited_aggregate_early_line'
                elif sample['available_memory_bytes'] < LIMITS['memory_floor_bytes'] + LIMITS['next_action_memory_reserve_bytes']:
                    reason = 'inherited_live_memory_floor_plus_next_action_reserve'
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
        if isinstance(error, LiveInventoryFailure):
            save(out / 'live-inventory-failure.json', {'reason': error.reason, 'attempts': error.attempts,
                'high_water': error.high_water, 'last_snapshot': error.last_snapshot, 'original_history_retained': True})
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



# Names observed in the frozen closed Mock metrics snapshot; event semantics
# are not inferred from names or normalized client throughput.
MOCK_METRICS = {
    'mock_running': 'vllm:num_requests_running',
    'mock_completed_total': 'mock:requests_completed_total',
    'mock_failed_total': 'mock:requests_failed_total',
    'mock_rejected_total': 'mock:requests_rejected_total',
}


def parse_mock_metrics(raw):
    import hashlib
    import math
    if len(raw) > 8 * 1024**2:
        raise RuntimeError('Mock metrics response exceeds8MiB')
    text = raw.decode('utf-8', 'strict')
    result = {'mock_metrics_sha256': hashlib.sha256(raw).hexdigest(),
              'mock_metrics_bytes': len(raw), 'mock_metric_series': {},
              'mock_flow_balance_arrivals_estimate': None,
              'mock_arrival_semantics': 'unverified counter inclusion/reset semantics; not inferred from throughput'}
    for field, name in MOCK_METRICS.items():
        matches = re.findall(r'^' + re.escape(name) + r'(\{[^\n]*\})?\s+([^\s]+)\s*$', text, re.M)
        series, values = [], []
        invalid = False
        for labels, number in matches:
            try:
                value = float(number)
                if not math.isfinite(value) or value < 0:
                    raise ValueError('not finite/nonnegative')
                values.append(value)
                series.append({'labels': labels, 'value': value, 'sample': name + labels + ' ' + number})
            except ValueError:
                invalid = True
                series.append({'labels': labels, 'value': None, 'sample': name + labels + ' ' + number})
        result[field] = sum(values) if values and not invalid else None
        result['mock_metric_series'][field] = series
    return result


def poll_mock_metrics(stack, clock=time.time_ns):
    # Exactly one existing HTTP poll. Native request timing/bytes are untouched.
    sample = {'mock_poll_begin_unix_ns': clock(), **{key: None for key in MOCK_METRICS},
              'mock_flow_balance_arrivals_estimate': None}
    try:
        status, _, raw = stack._request(f"http://127.0.0.1:{stack._ports['mock']}/metrics", timeout=2)
        sample['mock_poll_http_status'] = status
        sample.update(parse_mock_metrics(raw))
    except Exception as error:
        sample['mock_probe_error'] = repr(error)
    finally:
        sample['mock_poll_end_unix_ns'] = clock()
    return sample
