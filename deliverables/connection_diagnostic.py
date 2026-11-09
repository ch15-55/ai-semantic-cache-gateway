"""Non-score cold-connection probe; no services or load start on import."""
import argparse
import copy
import gzip
import importlib.metadata
import io
import json
from pathlib import Path
import re
import traceback
import urllib.error
import urllib.request

import psutil

import bench
import diagnostic_runner as runner
import native_stack
from admission import LIMITS, check
from artifact_storage import seal
from helpers import save, sha, utc
from storage_inventory import frozen_roots, inventory

BASE = Path(__file__).resolve().parent
DEFAULT_ROOT = BASE / 'diagnostic-connection-002'
ROUND = BASE / 'round-002'
COUNT, CONCURRENCY, WORKERS = 2048, 1024, 16
SCOPE = 'non_score_connection_diagnostic'
CHARGE, FORMAL_HOLD = 500, 14640
PREDICTION = 384 * 1024**2  # Each arm, including unchanged audit/finish reserves.
BODY_CAP = 8 * 1024**2
OVERLAY = {
    'accept_timing': {'enabled': True, 'capacity': 4096, 'backlog_sample_interval_ms': 0},
    'latency_phases': {'enabled': True, 'capacity': 4096, 'slow_fraction': 0.01},
}
SCRIPT_NAMES = ('connection_diagnostic.py', 'diagnostic_runner.py', 'connection_diag_verify.py',
                'test_connection_diagnostic.py')


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def apply_overlay(template):
    result = copy.deepcopy(template)
    result.setdefault('metrics', {}).update(copy.deepcopy(OVERLAY))
    return result


def prefix_inputs(source, labels_source, destination, labels_destination, count=COUNT):
    """Copy the frozen byte prefix, never select by measured performance."""
    if count != COUNT:
        raise ValueError('This diagnostic is frozen to2048 requests')
    rows = []
    for path in (source, labels_source):
        with Path(path).open('rb') as handle:
            prefix = [handle.readline() for _ in range(count)]
        if any(not row or not row.endswith(b'\n') for row in prefix):
            raise ValueError('Frozen source prefix is short or has an incomplete line')
        rows.append(prefix)
    counts = {'NEW': 0, 'REPEAT': 0}
    for index, (raw, label) in enumerate(zip(*rows, strict=True)):
        request, metadata = json.loads(raw), json.loads(label)
        cohort = 'NEW' if index % 2 == 0 else 'REPEAT'
        identity = f'{cohort}-{index // 2:05d}'
        if (request.get('session_id') != identity or metadata.get('session_id') != identity
                or metadata.get('cohort') != cohort):
            raise ValueError('Frozen prefix identity/cohort mismatch at ' + str(index))
        counts[cohort] += 1
    for target, prefix in zip((destination, labels_destination), rows, strict=True):
        with Path(target).open('xb') as handle:
            handle.writelines(prefix)
    return {'requests': count, 'cohorts': counts, 'input_sha256': sha(Path(destination)),
            'labels_sha256': sha(Path(labels_destination)),
            'selection': 'First2048 binary lines, unchanged order and bytes; no shuffle/loop/selection'}


def validate_native_cli(argv):
    """Resolve installed native CLI offline, independently of old65536 assertions."""
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _, bound, unused = app.parse_args(argv[2:], exit_on_error=False, print_error=False)
    if unused:
        raise ValueError('Unparsed native arguments: ' + repr(unused))
    cli = bound.arguments['cli_config']
    cfg = resolve_config(cli, cli.config_file).benchmark
    phases, dataset = cfg.get_profiling_phases(), cfg.get_default_dataset()
    if (len(phases) != 1 or str(phases[0].type) != 'concurrency'
            or phases[0].concurrency != CONCURRENCY or phases[0].requests != COUNT
            or phases[0].prefill_concurrency is not None or phases[0].duration is not None
            or phases[0].sessions is not None or str(dataset.format) != 'mooncake_trace'
            or str(dataset.sampling) != 'sequential' or cli.disable_auto_fixed_schedule is not True
            or str(dataset.cache_bust.target) != 'none' or cfg.runtime.workers != WORKERS):
        raise ValueError('Resolved native2048/C1024 sequential CLI contract changed')
    return {'phase': phases[0].model_dump(mode='json', exclude_none=True),
            'workers': cfg.runtime.workers, 'format': str(dataset.format),
            'sampling': str(dataset.sampling), 'auto_fixed_schedule_disabled': True,
            'scope': 'Offline CLI resolution; no services/load'}


def verify_identity(root):
    candidate = bench.verify_candidate(ROUND, 7)
    sealed = read_json(ROUND / 'candidate-v7.json')
    receipt_path = root / 'diag-build-receipt.json'
    receipt = read_json(receipt_path)
    binary, build = receipt.get('binary', {}), receipt.get('build', {})
    path = Path(binary.get('path', '')).resolve(strict=True)
    path.relative_to(root.resolve(strict=True))
    if (receipt.get('source_files') != sealed['source_files']
            or receipt.get('source_commit') != sealed['source_commit']
            or binary.get('sha256') != candidate['binary']['sha256']
            or sha(path) != binary.get('sha256') or build.get('exit_code') != 0
            or not build.get('command') or build.get('environment', {}).get('CGO_ENABLED') != '0'
            or str(build.get('environment', {}).get('GOMAXPROCS')) != '4'):
        raise RuntimeError('Fresh diagnostic build is not bound to the exact frozen v7 source/binary')
    if receipt.get('candidate_receipt_sha256', sha(ROUND / 'candidate-v7.json')) != sha(ROUND / 'candidate-v7.json'):
        raise RuntimeError('Diagnostic receipt candidate binding changed')
    native_stack.ASSETS['gateway'] = (path, binary['sha256'])
    return {'candidate': candidate, 'diagnostic_binary': binary,
            'build_receipt_sha256': sha(receipt_path), 'source_files': sealed['source_files'],
            'source_commit': sealed['source_commit']}


def inherited_protocol():
    frozen = read_json(ROUND / 'screen/protocol.json')
    bench.verify_scripts(frozen)
    if sha(BASE / 'requests.jsonl') != frozen['workload_sha256'] or sha(BASE / 'labels.jsonl') != frozen['labels_sha256']:
        raise RuntimeError('Original frozen requests/labels changed')
    return frozen


def preflight(root):
    identity = verify_identity(root)
    inherited_protocol()
    snap = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    if snap['errors']:
        raise RuntimeError('Global max(logical,allocated) inventory incomplete')
    charged = bench.charged()
    if charged < 27042:
        raise RuntimeError('Inherited load ledger regressed below27042 seconds including failed001')
    verdict = check(logical_bytes=snap['logical_bytes'], allocated_bytes=snap['allocated_bytes'],
        projected_bytes=2 * PREDICTION, available_memory_bytes=psutil.virtual_memory().available,
        free_disk_bytes=psutil.disk_usage(BASE.anchor).free, charged_seconds=charged,
        reserved_seconds=FORMAL_HOLD + CHARGE, candidate_slots_consumed=3, candidate_slot=3)
    verdict.update(at_utc=utc(), scope=SCOPE, identity=identity, inventory=snap,
        prediction_bytes_per_arm=PREDICTION, prediction_includes_audit_finish=True,
        charged_seconds=charged, pair_charge_seconds=CHARGE, formal_hold_seconds=FORMAL_HOLD,
        score_eligible=False, formal_acceptance=False)
    if PREDICTION >= LIMITS['arm_early_bytes']:
        raise RuntimeError('Diagnostic per-arm forecast exceeds inherited early line')
    save(root / 'admission.json', verdict)
    if not verdict['admitted']:
        raise RuntimeError('Diagnostic admission denied: ' + repr(verdict['failures']))
    return verdict


class DiagnosticStack(native_stack.NativeStack):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.template = apply_overlay(self.template)

    def capture_debug(self, outdir, tag='after'):
        """Pre/post-window read-only observations use the owned business key."""
        if tag not in ('before', 'after'):
            raise ValueError('Debug capture must be outside the native window')
        directory = self._inside(outdir) / 'native'
        private = directory / 'private/gateway.yaml'
        with private.open(encoding='utf-8') as handle:
            config = self.yaml.load(handle)
        key = self._arm['api_key']
        keys = config.get('auth', {}).get('api_keys', [])
        receipt = {'at_utc': utc(), 'scope': 'pre_and_post', 'capture_phase': tag,
                   'body_cap_bytes': BODY_CAP, 'observations': {}}
        for endpoint in ('accept-timing', 'latency-phases'):
            record = {'supported_state': 'raw_response_not_inferred'}
            raw = b''
            try:
                if not key or key not in keys:
                    raise RuntimeError('Owned arm business key does not match private gateway config')
                # Same header protocol as NativeStack._request; these timing
                # routes use the business key, unlike administrative routes.
                request = urllib.request.Request(f"http://127.0.0.1:{self._ports['gateway']}/debug/{endpoint}",
                    headers={'Content-Type': 'application/json', 'Authorization': 'Bearer ' + key,
                             'Accept-Encoding': 'identity'})
                with self.http.open(request, timeout=10) as response:
                    raw = response.read(BODY_CAP + 1)
                    record['http_status'] = response.status
                    encoding = response.headers.get('Content-Encoding', 'identity').lower()
                if len(raw) > BODY_CAP:
                    raise RuntimeError('Debug encoded response exceeds8MiB')
                if encoding == 'gzip':
                    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
                        decoded = compressed.read(BODY_CAP + 1)
                elif encoding in ('identity', ''):
                    decoded = raw
                else:
                    raise RuntimeError('Unsupported debug Content-Encoding')
                if len(decoded) > BODY_CAP:
                    raise RuntimeError('Debug decoded response exceeds8MiB')
                json.loads(decoded)
                path = directory / f'{endpoint}-{tag}.json'
                with path.open('xb') as handle:
                    handle.write(decoded)
                record.update(path=str(path), sha256=sha(path), content_encoding=encoding,
                              encoded_bytes=len(raw), decoded_bytes=len(decoded), passed=True)
            except Exception as error:
                partial = directory / f'{endpoint}-{tag}.partial'
                with partial.open('xb') as handle:
                    handle.write(raw[:BODY_CAP])
                record.update(passed=False, error=self._redact(str(error)), partial_path=str(partial),
                              partial_sha256=sha(partial), encoded_bytes_observed=len(raw))
            receipt['observations'][endpoint] = record
        receipt['passed'] = all(row.get('passed') is True for row in receipt['observations'].values())
        self._write(directory / f'debug-capture-{tag}.json', receipt)
        if not receipt['passed']:
            raise RuntimeError('Bounded debug capture failed; raw/partial failure retained')

    def snapshot(self, outdir, tag):
        result = super().snapshot(outdir, tag)
        if tag in ('before', 'after') and self._arm['arm'] == 'l3':
            self.capture_debug(outdir, tag)
        return result


def freeze_protocol(root, admission, prefix):
    old = inherited_protocol()
    inputs = root / 'requests.jsonl'
    argv = runner.command({'endpoint': 'http://127.0.0.1:1/v1/chat/completions', 'api_key': '<offline>'},
                          root / 'batches/connection-l3', inputs, COUNT, CONCURRENCY, WORKERS)
    resolved = validate_native_cli(argv)
    scripts = dict(old['script_sha256'])
    scripts.update({name: sha(BASE / name) for name in SCRIPT_NAMES})
    protocol = {'schema': 'aiperf_connection_diagnostic_v1', 'scope': SCOPE, 'at_utc': utc(),
        'score_eligible': False, 'formal_acceptance': False, 'screen_replacement': False,
        'main_hypothesis': 'Existing Accept epoch and native connect events can locate the initial delay window; neither A nor B is established',
        'requests_per_arm': COUNT, 'capacity': CONCURRENCY, 'concurrency': CONCURRENCY, 'workers': WORKERS,
        'planned_cohorts': prefix['cohorts'], 'input_file': str(inputs), 'labels_file': str(root / 'labels.jsonl'),
        'input_sha256': prefix['input_sha256'], 'workload_sha256': prefix['input_sha256'],
        'labels_sha256': prefix['labels_sha256'], 'prefix_selection': prefix['selection'],
        'parent_protocol': {'path': str(ROUND / 'screen/protocol.json'), 'sha256': sha(ROUND / 'screen/protocol.json')},
        'parent_full_input_sha256': old['workload_sha256'], 'parent_full_labels_sha256': old['labels_sha256'],
        'candidate': admission['identity'], 'configuration_overlay': {'metrics': OVERLAY},
        'native_cli': argv, 'native_cli_resolved': resolved,
        'native_export_source_sha256': old['native_export_source_sha256'], 'script_sha256': scripts,
        'aiperf_version': importlib.metadata.version('aiperf'),
        'native_limits': {'global_closed_loop_upper_bound': CONCURRENCY, 'workers': WORKERS,
                          'http_connection_limit_per_worker': 384, 'zmq_callback_limit': 1024,
                          'limits_are_not_observed_concurrency_or_tcp_credits': True},
        'prime_requests_each': 4, 'initial_state': 'fresh process/collection per arm; same four primes; no connection warmup',
        'arms': ['baseline', 'l3'], 'sequence': 'sequential arms, unchanged first2048 frozen inputs',
        'mock_and_dependency_assets': {key: {'path': str(path), 'sha256': digest}
                                      for key, (path, digest) in native_stack.ASSETS.items()},
        'limits': LIMITS, 'prediction_bytes_per_arm': PREDICTION, 'pair_charge_seconds': CHARGE,
        'formal_hold_seconds': FORMAL_HOLD, 'no_new_client_hook': True, 'listener_unchanged': True,
        'debug_capture': {'scope': 'pre_and_post', 'auth': 'owned business Bearer key, NativeStack header protocol',
                          'encoded_and_decoded_cap_bytes': BODY_CAP},
        'observer_effect': 'Instrumentation has overhead; direct Mock has no equivalent server Accept fields',
        'analysis': 'Preserve signed wall differences/missing/Windows unsupported; no SYN cause assertion or target comparisons'}
    save(root / 'protocol.json', protocol)
    save(root / 'workload-audit.json', {'schema': 'mechanical_frozen_first2048_v1', **prefix})
    return protocol


def verify_frozen(root, protocol):
    verify_identity(root)
    inherited_protocol()
    bench.verify_scripts(protocol)
    if sha(root / 'requests.jsonl') != protocol['input_sha256'] or sha(root / 'labels.jsonl') != protocol['labels_sha256']:
        raise RuntimeError('Frozen diagnostic prefix changed')
    if sha(root / 'diag-build-receipt.json') != protocol['candidate']['build_receipt_sha256']:
        raise RuntimeError('Diagnostic build receipt changed')


def _execute(root):
    admission = preflight(root)
    with (root / 'dispatch-lock.json').open('x', encoding='utf-8') as handle:
        json.dump({'at_utc': utc(), 'scope': SCOPE, 'score_eligible': False, 'identity': admission['identity']}, handle)
    prefix = prefix_inputs(BASE / 'requests.jsonl', BASE / 'labels.jsonl', root / 'requests.jsonl', root / 'labels.jsonl')
    protocol = freeze_protocol(root, admission, prefix)
    state = {'state': 'preparing', 'scope': SCOPE, 'started_at_utc': utc(),
             'completed_windows': 0, 'expected_windows': 2, 'score_eligible': False}
    stack = None
    bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION', phase=SCOPE, path=str(root),
        charged_seconds=CHARGE, charged_total_seconds=bench.charged() + CHARGE,
        rule='(240s outer +10s) *2 arms, conservative charge before activation; no refunds, formal hold unchanged')
    try:
        runner.ROOT = root
        stack = DiagnosticStack(root, capacity=CONCURRENCY)
        stack.start_dependencies()
        for arm in ('baseline', 'l3'):
            verify_frozen(root, protocol)
            case = 'connection-' + arm
            bench.live_arm_admission(root, case, PREDICTION)
            runner.run_arm(stack, root, arm, root / 'requests.jsonl', state, pilot=True)
            batch = root / 'batches' / case
            window = read_json(batch / 'window.json')
            if window.get('snapshot_failure'):
                window.update(state='failed', failure='snapshot_failure: ' + window['snapshot_failure'])
                save(batch / 'window.json', window)
                raise RuntimeError('After-window snapshot/debug capture incomplete')
            bench.final_resources(batch)
            verify_frozen(root, protocol)
            bench.native_complete(batch, COUNT)
            seal(batch)
            bench.independent_window(batch, arm, COUNT)
            bench.final_resources(batch)
            verify_frozen(root, protocol)
            state['completed_windows'] += 1
            save(root / 'checkpoint.json', state)
        state['state'] = 'windows_closed'
    except Exception as error:
        state.update(state='incomplete', failure=repr(error), traceback=traceback.format_exc())
    finally:
        if stack is not None:
            try:
                stack.close()
                state['cleanup'] = 'owned process exits observed; semantic drain unverified'
            except Exception as error:
                state.update(state='incomplete', cleanup_failure=repr(error))
        state['finished_at_utc'] = utc()
        save(root / 'checkpoint.json', state)
        bench.event(event='PHASE_CLOSED', phase=SCOPE, path=str(root), state=state['state'],
                    completed_windows=state['completed_windows'], failure=state.get('failure'),
                    cleanup_failure=state.get('cleanup_failure'))
    if state['state'] != 'windows_closed':
        raise RuntimeError('Diagnostic incomplete; partial evidence/charge retained: ' + repr(state))
    # Analysis starts only after both native windows and owned stack are closed.
    try:
        from connection_diag_verify import verify_pair
        result = verify_pair(root)
        save(root / 'connection-analysis.json', result)
        bench.final_resources(root / 'batches/connection-l3')
        verify_frozen(root, protocol)
        if result.get('passed') is not True:
            raise RuntimeError('Closed connection evidence analysis failed; evidence retained')
        state.update(state='complete', analysis_state='complete')
    except Exception as error:
        state.update(state='incomplete', analysis_state='failed', failure=repr(error))
        raise
    finally:
        state['finished_at_utc'] = utc()
        save(root / 'checkpoint.json', state)
        bench.event(event='DIAGNOSTIC_ANALYSIS_CLOSED', phase=SCOPE, path=str(root),
                    state=state['state'], failure=state.get('failure'))
    return result


def validate_root(root):
    root = Path(root).resolve(strict=True)
    if root.parent != BASE.resolve() or not re.fullmatch(r'diagnostic-connection-[0-9]{3}', root.name):
        raise ValueError('Diagnostic root must be an explicitly named child of the owned evidence root')
    if (root / 'dispatch-lock.json').exists():
        raise RuntimeError('Diagnostic dispatch already consumed; preserve its evidence and charge')
    return root


def execute(root=DEFAULT_ROOT):
    root = validate_root(root)
    with bench.dispatch_guard(SCOPE):
        return _execute(validate_root(root))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('preflight', 'run'))
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT)
    args = parser.parse_args()
    root = validate_root(args.root)
    if args.action == 'preflight':
        with bench.dispatch_guard('preflight-' + SCOPE):
            result = preflight(validate_root(root))
    else:
        result = execute(root)
    print(json.dumps({'scope': SCOPE, 'passed': result.get('passed', result.get('admitted')),
                      'score_eligible': False, 'root': str(root)}), flush=True)


if __name__ == '__main__':
    main()
