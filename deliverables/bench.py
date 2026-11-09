"""Single-dispatch, inherited-budget AIPerf controller. No work starts on import."""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
from contextlib import contextmanager
from pathlib import Path
import shutil
import subprocess
import sys
import importlib.metadata

import psutil

import strict_runner as runner
import native_stack
from admission import check, LIMITS, TARGETS
from helpers import save, utc
from storage_inventory import frozen_roots, inventory
from artifact_storage import seal

BASE = Path(__file__).resolve().parent


@contextmanager
def dispatch_guard(phase):
    import msvcrt
    with (BASE / 'dispatch.global.lock').open('a+b') as handle:
        handle.seek(0, 2)
        if handle.tell() == 0:
            handle.write(b'0')
            handle.flush()
        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as error:
            raise RuntimeError('Another owned dispatch/preflight is active') from error
        try:
            save(BASE / 'dispatch-owner.json', {'phase': phase, 'pid': os.getpid(),
                 'create_time': psutil.Process().create_time(), 'state': 'active', 'at_utc': utc()})
            yield
        finally:
            save(BASE / 'dispatch-owner.json', {'phase': phase, 'pid': os.getpid(), 'state': 'closed', 'at_utc': utc()})
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def sha(path):
    with Path(path).open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def event(**fields):
    with (BASE / 'load-ledger.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps({'at_utc': utc(), **fields}, ensure_ascii=True) + '\n')
        stream.flush()


def verify_candidate(folder, revision):
    receipt_path = folder / f'candidate-v{revision}.json'
    candidate = json.loads(receipt_path.read_text(encoding='utf-8'))
    review_path = folder / f'independent-review-v{revision}.json'
    review = json.loads(review_path.read_text(encoding='utf-8'))
    if review.get('accepted') is not True:
        raise RuntimeError('Independent source correctness screening did not pass')
    binding = review.get('binary_binding', {})
    if (review.get('acceptance_scope') != 'offline_source_correctness_screening_only'
        or binding.get('candidate_receipt', {}).get('sha256') != sha(receipt_path)
        or Path(binding.get('candidate_receipt', {}).get('path', '')).resolve() != receipt_path.resolve()
        or binding.get('binary', {}).get('sha256') != candidate['binary']['sha256']
        or Path(binding.get('binary', {}).get('path', '')).resolve() != Path(candidate['binary']['path']).resolve()
        or binding.get('patch', {}).get('sha256') != candidate['patch']['sha256']
        or Path(binding.get('patch', {}).get('path', '')).resolve() != Path(candidate['patch']['path']).resolve()
        or binding.get('current_source_sha256') != candidate['source_files']
        or review.get('source_sha256_before') != candidate['source_files']
        or review.get('source_sha256_after') != candidate['source_files']
        or not binding.get('checks') or not all(value is True for value in binding['checks'].values())
        or not review.get('source_checks') or not all(value is True for value in review['source_checks'].values())):
        raise RuntimeError('Independent review is not bound to the current candidate')
    for name, digest in candidate['source_files'].items():
        if sha(Path(candidate['source_root']) / name) != digest:
            raise RuntimeError('Source changed after build: ' + name)
    for item in (candidate['binary'], candidate['patch']):
        if sha(item['path']) != item['sha256']:
            raise RuntimeError('Candidate binary/patch changed')
    native_stack.ASSETS['gateway'] = (Path(candidate['binary']['path']), candidate['binary']['sha256'])
    return {'candidate_receipt_sha256': sha(receipt_path), 'independent_review_sha256': sha(review_path),
            'binary': candidate['binary'], 'source_commit': candidate['source_commit'],
            'configuration_difference': candidate['configuration_difference']}


def charged():
    total = 22402
    with (BASE / 'load-ledger.jsonl').open(encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            if row.get('event') == 'LOAD_CHARGED_BEFORE_ACTIVATION':
                total += row['charged_seconds']
    return total


def preflight(folder, revision, phase):
    candidate = verify_candidate(folder, revision)
    model_path = BASE / 'collector-resource-model-v2.json'
    if phase == 'pilot':
        prediction = 256 * 1024**2
    else:
        model = json.loads(model_path.read_text(encoding='utf-8'))
        if model.get('admitted_model') is not True:
            raise RuntimeError('Full screen collector model has not been independently admitted')
        prediction = model['full_screen_prediction_bytes']
    if prediction >= LIMITS['arm_early_bytes']:
        raise RuntimeError('Full window plus audit/finish forecast exceeds inherited early line')
    snap = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    if snap['errors']:
        raise RuntimeError('Evidence inventory incomplete')
    reserve = 250 if phase == 'pilot' else 1820
    verdict = check(logical_bytes=snap['logical_bytes'], allocated_bytes=snap['allocated_bytes'],
        projected_bytes=prediction * (1 if phase == 'pilot' else 2),
        available_memory_bytes=psutil.virtual_memory().available,
        free_disk_bytes=psutil.disk_usage(BASE.anchor).free,
        charged_seconds=charged(), reserved_seconds=14640 + reserve,
        candidate_slots_consumed=2, candidate_slot=3)
    verdict.update(at_utc=utc(), phase=phase, candidate=candidate, inventory=snap,
        full_window_forecast_bytes=prediction, old_active_unconsumed_reservations=0,
        old_reservation_audit_sha256=sha(BASE / 'budget-reservations-audit.json'))
    save(folder / f'admission-{phase}.json', verdict)
    if not verdict['admitted']:
        raise RuntimeError('Admission denied: ' + repr(verdict['failures']))
    return verdict


def native_complete(out, expected):
    window = json.loads((out / 'window.json').read_text(encoding='utf-8'))
    if (window.get('state') != 'complete' or window.get('failure') is not None
        or window.get('snapshot_failure') is not None
        or type(window.get('exit_code')) is not int or window['exit_code'] != 0):
        raise RuntimeError('Controller window incomplete/failed; native success cannot override it')
    native = json.loads((out / 'artifacts/profile_export_aiperf.json').read_text(encoding='utf-8'))
    success = native.get('request_count', {}).get('avg')
    complete = native.get('completed_request_count', {}).get('avg')
    errors = native.get('request_error_rate', {}).get('avg')
    if (success != expected or complete != expected or errors != 0
        or native.get('is_complete') is not True or native.get('was_cancelled') is not False
        or native.get('error_summary') != []
        or ('error_request_count' in native and native['error_request_count'].get('avg') != 0)):
        raise RuntimeError(f'Native window incomplete/errors: successful={success}, completed={complete}, error_rate={errors}')
    return {'request_count': success, 'completed_request_count': complete, 'request_error_rate': errors,
            'is_complete': True, 'was_cancelled': False, 'error_summary': []}


def verify_scripts(protocol):
    for name, digest in protocol['script_sha256'].items():
        if sha(BASE / name) != digest:
            raise RuntimeError('Frozen collection script changed: ' + name)
    for path, digest in protocol['native_export_source_sha256'].items():
        if sha(path) != digest:
            raise RuntimeError('Native AIPerf export source changed: ' + path)


def independent_window(batch, arm, count):
    output = batch / 'independent-verification.json'
    with (batch / 'independent-verification.stdout.log').open('xb') as stdout, (batch / 'independent-verification.stderr.log').open('xb') as stderr:
        result = subprocess.run([sys.executable, str(BASE / 'independent_verify.py'), '--batch', str(batch),
             '--arm', arm, '--expected-count', str(count), '--output', str(output)],
             cwd=BASE, stdout=stdout, stderr=stderr, timeout=90, creationflags=subprocess.CREATE_NO_WINDOW)
    if result.returncode != 0 or json.loads(output.read_text(encoding='utf-8')).get('passed') is not True:
        raise RuntimeError('Independent closed-window integrity verification failed: ' + str(output))


def live_arm_admission(phase_root, case, prediction):
    snap = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    if snap['errors']:
        raise RuntimeError('Evidence inventory incomplete before arm')
    verdict = check(logical_bytes=snap['logical_bytes'], allocated_bytes=snap['allocated_bytes'],
        projected_bytes=prediction, available_memory_bytes=psutil.virtual_memory().available,
        free_disk_bytes=psutil.disk_usage(BASE.anchor).free, charged_seconds=charged(), reserved_seconds=14640,
        candidate_slots_consumed=3, candidate_slot=3)
    verdict.update(at_utc=utc(), inventory=snap, full_window_prediction_bytes=prediction)
    save(phase_root / f'admission-{case}.json', verdict)
    if not verdict['admitted']:
        raise RuntimeError('Loaded-dependencies arm admission denied: ' + repr(verdict['failures']))


def final_resources(batch):
    own = inventory([batch])
    whole = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    memory = psutil.virtual_memory().available
    free = psutil.disk_usage(BASE.anchor).free
    failures = []
    if own['errors'] or whole['errors']:
        failures.append('inventory_incomplete')
    elif own['gate_bytes'] + LIMITS['audit_reserve_bytes'] + LIMITS['finish_reserve_bytes'] >= LIMITS['arm_early_bytes']:
        failures.append('final_window_and_full_audit_finish_early_line')
    elif whole['gate_bytes'] + LIMITS['audit_reserve_bytes'] + LIMITS['finish_reserve_bytes'] >= LIMITS['aggregate_early_bytes']:
        failures.append('final_aggregate_reserve_early_line')
    if memory < LIMITS['memory_floor_bytes'] or free < LIMITS['disk_floor_bytes']:
        failures.append('final_host_resource_floor')
    result = {'at_utc': utc(), 'passed': not failures, 'failures': failures, 'window': own,
              'aggregate': whole, 'available_memory_bytes': memory, 'disk_free_bytes': free}
    save(batch / 'final-resource-check.json', result)
    if failures:
        window = json.loads((batch / 'window.json').read_text(encoding='utf-8'))
        window.update(state='resource_stopped', failure=';'.join(failures))
        save(batch / 'window.json', window)
        raise RuntimeError('Final resource check failed: ' + repr(failures))


def execute(folder, revision, phase):
    admission = preflight(folder, revision, phase)
    phase_root = folder / phase
    phase_root.mkdir(exist_ok=False)
    # One immutable dispatch identity per phase, including interrupted/failed attempts.
    with (phase_root / 'dispatch-lock.json').open('x', encoding='utf-8') as stream:
        json.dump({'at_utc': utc(), 'candidate': admission['candidate'], 'phase': phase}, stream)
    for name in ('requests.jsonl', 'labels.jsonl', 'workload-audit.json'):
        shutil.copyfile(BASE / name, phase_root / name)
    runner.ROOT = phase_root
    inputs = phase_root / 'requests.jsonl'
    if phase == 'pilot':
        inputs = phase_root / 'pilot-requests.jsonl'
        with (BASE / 'requests.jsonl').open(encoding='utf-8') as source, inputs.open('x', encoding='utf-8') as target:
            for index, line in enumerate(source):
                if index == 16:
                    break
                target.write(line)
    count = 16 if phase == 'pilot' else 65536
    protocol = {'schema': 'aiperf_inherited_controlled_candidate_v1', 'at_utc': utc(),
        'phase': phase, 'capacity': 1024, 'concurrency': 1 if phase == 'pilot' else 1024,
        'requests_per_arm': count, 'input_sha256': sha(inputs), 'labels_sha256': sha(phase_root / 'labels.jsonl'),
        'input_file': str(inputs), 'labels_file': str(phase_root / 'labels.jsonl'),
        'targets': TARGETS, 'limits': LIMITS, 'candidate': admission['candidate'],
        'statistics': {'primary_ttft_p99': 'native AIPerf linear-interpolated p99, candidate versus paired direct baseline',
            'additional_ttft_guard': 'independent raw first-content nearest-rank p99 must also improve >=50%',
            'primary_tpot': 'arithmetic mean of all complete request (last-content-first-content)/(usage Mock units-1)',
            'new_window': 'NEW-only same per-request delivery interval, nearest-rank p99 improvement >=30%',
            'missing_timestamps': 'invalid evidence, never zero-filled', 'single_content_replay': 'zero interval is valid',
            'zero_errors_required': True, 'official_aggregation_unspecified': True},
        'collector': {'native_process_logs': 'lossless gzip level6', 'aiperf_log_level': 'WARNING',
                      'native_jsonl_storage': 'task-local aiofiles gzip1, same native fields/serialization; source code frozen',
                      'raw_sse_http_trace_native_metrics': 'native and retained completely'},
        'script_sha256': {name: sha(BASE / name) for name in
            ('bench.py', 'strict_runner.py', 'native_stack.py', 'log_capture.py', 'admission.py', 'storage_inventory.py',
             'artifact_storage.py', 'io_shim/artifact_gzip_io.py', 'io_shim/sitecustomize.py',
             'helpers.py', 'scheduler_audit.py', 'evidence_io.py', 'independent_verify.py')},
        'aiperf_version': importlib.metadata.version('aiperf'),
        'native_export_source_sha256': {str(path): sha(path) for path in
            (runner.ENVROOT / 'venv/Lib/site-packages/aiperf' / name for name in
                ('post_processors/raw_record_writer_processor.py', 'post_processors/record_export_jsonl_writer.py',
                 'common/mixins/buffered_jsonl_writer_mixin.py', 'config/artifacts.py'))},
        'workload_sha256': sha(BASE / 'requests.jsonl'), 'planned_cohorts': {'NEW': count // 2, 'REPEAT': count // 2},
        'mock_and_dependency_assets': {key: {'path': str(path), 'sha256': digest}
                                      for key, (path, digest) in native_stack.ASSETS.items()},
        'source_snapshot': 'independent four primes, new processes/collection for every arm',
        'formal_acceptance': False}
    save(phase_root / 'protocol.json', protocol)
    stack = None
    state = {'state': 'preparing', 'phase': phase, 'started_at_utc': utc(), 'completed_windows': 0}
    amount = 250 if phase == 'pilot' else 1820
    event(event='LOAD_CHARGED_BEFORE_ACTIVATION', phase=phase, path=str(phase_root),
          charged_seconds=amount, charged_total_seconds=charged() + amount,
          rule='conservative outer wall plus10s per arm; activated failures retain full charge; no refund')
    registration = BASE / 'candidate-registration.json'
    if not registration.exists():
        with registration.open('x', encoding='utf-8') as stream:
            json.dump({'at_utc': utc(), 'slot': 3, 'family': 'controlled-c1024-optimization',
                       'first_binary': admission['candidate']['binary'], 'complete': False,
                       'prior_registered_slots': 2}, stream, indent=2)
    try:
        stack = native_stack.NativeStack(phase_root, capacity=1024)
        stack.start_dependencies()
        for arm in (('l3',) if phase == 'pilot' else ('baseline', 'l3')):
            # Recheck source/binary identity and global aggregate before every arm.
            verify_candidate(folder, revision)
            verify_scripts(protocol)
            case = 'pilot-l3' if phase == 'pilot' else f'c1024-{arm}'
            live_arm_admission(phase_root, case, admission['full_window_forecast_bytes'])
            runner.run_arm(stack, phase_root, arm, inputs, state, pilot=phase == 'pilot')
            final_resources(phase_root / 'batches' / case)
            native_complete(phase_root / 'batches' / case, count)
            seal(phase_root / 'batches' / case)
            independent_window(phase_root / 'batches' / case, arm, count)
            final_resources(phase_root / 'batches' / case)
            state['completed_windows'] += 1
        state['state'] = 'complete'
    except Exception as error:
        state.update(state='incomplete', failure=repr(error))
        raise
    finally:
        if stack is not None:
            try:
                stack.close()
            except Exception as error:
                state.update(state='incomplete', cleanup_failure=repr(error))
        state['finished_at_utc'] = utc()
        save(phase_root / 'checkpoint.json', state)
        event(event='PHASE_CLOSED', phase=phase, state=state['state'], path=str(phase_root),
              completed_windows=state['completed_windows'], failure=state.get('failure'))
    if state['state'] != 'complete':
        raise RuntimeError('Phase cleanup incomplete: ' + repr(state))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('preflight', 'run'))
    parser.add_argument('--round', type=Path, default=BASE / 'round-001')
    parser.add_argument('--revision', type=int, default=4)
    parser.add_argument('--phase', choices=('pilot', 'screen'), default='pilot')
    args = parser.parse_args()
    folder = args.round.resolve(strict=True)
    if BASE not in folder.parents:
        raise ValueError('Round must remain inside owned evidence directory')
    if args.action == 'preflight':
        with dispatch_guard('preflight-' + args.phase):
            print(json.dumps(preflight(folder, args.revision, args.phase)))
    else:
        with dispatch_guard(args.phase):
            execute(folder, args.revision, args.phase)
