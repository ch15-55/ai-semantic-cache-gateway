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
    case = 'pilot-l3' if pilot else f'c1024-{arm}'
    out = root / 'batches' / case
    out.mkdir(parents=True, exist_ok=False)
    count, concurrency, workers = (16, 1, 2) if pilot else (65536, 1024, 16)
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


def prepare():
    audited = audit_inputs(ROOT / 'requests.jsonl')
    save(ROOT / 'preflight-workload.json', audited)
    info = {'endpoint': 'http://127.0.0.1:1/v1/chat/completions', 'api_key': '<offline>'}
    save(ROOT / 'preflight-config.json', validate_cli(command(info, ROOT / 'batches/c1024-baseline', ROOT / 'requests.jsonl')[2:]))
    protocol = {'schema': 'strict_labelled_5050_c1024_v1', 'at_utc': utc(), 'capacity': 1024,
                'client_concurrency': 1024, 'planned_requests_per_arm': 65536, 'new_requests': 32768,
                'repeat_requests': 32768, 'duration_policy': 'fixed count single pass, actual elapsed reported; no timed sampling loop',
                'arms': ['baseline', 'l3'], 'baseline': 'direct Mock', 'l3': 'full Gateway L1/L2/L3',
                'workload_file': str(ROOT / 'requests.jsonl'), 'labels_file': str(ROOT / 'labels.jsonl'),
                'workload_sha256': sha(ROOT / 'requests.jsonl'), 'labels_sha256': sha(ROOT / 'labels.jsonl'),
                'input_order': 'NEW then REPEAT for each pair; same sequence and IDs for both arms; completion order may differ',
                'planned_ratio_is_not_observed_hit_ratio': True, 'prime_requests_each': 4,
                'cache_initial_state': 'new process and Qdrant collection each arm; same4source primes',
                'workers': 16, 'record_processors': 4, 'http_connection_limit_per_worker': 384,
                'callback_concurrency': 1024, 'export_http_trace': True, 'dataset_mmap_cache_enabled': False,
                'metrics': ['time_to_first_token.p99', 'inter_token_latency.avg'],
                'unit': 'ms per Mock work unit; cached replay included in aggregate delivery TPOT, not real-model generation',
                'resource_limits': LIMITS, 'targets': TARGETS,
                'source_assets': {key: {'path': str(path), 'sha256': digest} for key, (path, digest) in ASSETS.items()},
                'script_sha256': {name: sha(ROOT / name) for name in ('strict_runner.py', 'helpers.py', 'native_stack.py', 'scheduler_audit.py', 'workload.py')},
                'historical_campaign': 'historical ledgers unchanged; all inherited and successor evidence/budgets counted',
                'status': 'offline draft; not execution admission'}
    save(ROOT / 'protocol.json', protocol)
    return protocol


def pilot():
    require_controller_freeze(ROOT)
    root = ROOT / 'pilot'
    root.mkdir(exist_ok=False)
    rows = (ROOT / 'requests.jsonl').read_text(encoding='utf-8').splitlines()[:16]
    inputs = root / 'requests.jsonl'
    inputs.write_text('\n'.join(rows) + '\n', encoding='utf-8')
    state = {'state': 'starting', 'scope': 'non-performance header/label probe, independent collection'}
    stack = None
    try:
        stack = NativeStack(root, capacity=1024)
        stack.start_dependencies()
        run_arm(stack, root, 'l3', inputs, state, pilot=True)
        state['state'] = 'complete'
    finally:
        if stack is not None:
            stack.close()
        save(root / 'checkpoint.json', state)


def execute():
    require_controller_freeze(ROOT)
    protocol = json.loads((ROOT / 'protocol.json').read_text(encoding='utf-8'))
    for name, digest in protocol['script_sha256'].items():
        if sha(ROOT / name) != digest:
            raise RuntimeError('frozen script changed: ' + name)
    if sha(ROOT / 'requests.jsonl') != protocol['workload_sha256'] or sha(ROOT / 'labels.jsonl') != protocol['labels_sha256']:
        raise RuntimeError('frozen workload changed')
    with (ROOT / 'campaign-reservation.json').open('x', encoding='utf-8') as stream:
        json.dump({'at_utc': utc(), 'purpose': 'user-authorized AIPerf strict50/50 C1024'}, stream)
    state = {'state': 'starting', 'started_at_utc': utc(), 'completed_windows': 0, 'expected_windows': 2}
    stack = None
    try:
        if psutil.virtual_memory().available < LIMITS['prestart_memory_floor_bytes']:
            raise RuntimeError('prestart memory below8GiB')
        stack = NativeStack(ROOT, capacity=1024)
        stack.start_dependencies()
        for arm in ('baseline', 'l3'):
            run_arm(stack, ROOT, arm, ROOT / 'requests.jsonl', state)
            state['completed_windows'] += 1
            save(ROOT / 'checkpoint.json', state)
        state['state'] = 'complete'
    except Exception as error:
        state.update(state='incomplete', failure=repr(error), traceback=traceback.format_exc())
        print(json.dumps({'event': 'campaign_error', 'error': repr(error)}), flush=True)
    finally:
        try:
            if stack is not None:
                stack.close()
            state['cleanup'] = 'owned process exit observed; semantic drain not proved'
        except Exception as error:
            state.update(state='incomplete', cleanup_failure=repr(error))
        state['finished_at_utc'] = utc()
        save(ROOT / 'checkpoint.json', state)
    return 0 if state['state'] == 'complete' else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['prepare', 'pilot', 'run'])
    action = parser.parse_args().action
    if action == 'prepare':
        prepare()
    elif action == 'pilot':
        pilot()
    else:
        raise SystemExit(execute())
