"""Non-score Gateway2ms/Gateway8ms acquire-timeout diagnostic; importing starts nothing."""
import argparse
import copy
import hashlib
import gzip
import importlib.metadata
import io
import json
from pathlib import Path
import traceback
import time
import secrets
import threading
import urllib.error
import urllib.request
from urllib.parse import urlsplit, urlunsplit
from ruamel.yaml import YAML

import psutil

import bench
import connection_diagnostic as connection
import acquire_timeout_diagnostic_runner_v4 as runner
import native_stack
from admission import LIMITS, check
from artifact_storage import seal
from helpers import save, sha, utc
from storage_inventory import frozen_roots, inventory

BASE = Path(__file__).resolve().parent
DEFAULT_ROOT = BASE / 'diagnostic-acquire-004'
AUTH_PROBE_ROOT = BASE / 'diagnostic-acquire-authprobe-003'
EXPECTED_FUNCTIONAL_REVIEW_SHA256 = '37397d65457144b42a596cd6a023ee0900e91454b456b61cdfc35c847fb85f8d'
EXPECTED_FUNCTIONAL_RESULT_SHA256 = 'd55239bdd8784e30b8095613bfdfafcf996d85e835bf71651a2063e84665cc9e'
ROUND = BASE / 'round-004'
REVISION, COUNT, CONCURRENCY, WORKERS = 16, 8192, 1024, 16
EXPECTED_CANDIDATE_SHA256 = '0bfdd2dc27e4d8cee6d16f939c0adcd2e26fa06afcf6f0a695ae45eff7646dcb'
OBSERVATION_CONTRACT_READY = True
ROLES = {'control-2ms': 2, 'treatment-8ms': 8}
ROLE_STACK_NAMES = {'control-2ms': 'nc', 'treatment-8ms': 'nt'}
ROLE_WALL_SECONDS = {'dependency_startup': 400, 'mock_gateway_startup': 400, 'four_prime_and_convergence': 240,
                     'pre_post_snapshots': 160, 'native_and_client_cleanup': 300, 'owned_close_with_retry': 400,
                     'hash_inventory_other': 100}
WALL_FORECAST_SECONDS = 2 * sum(ROLE_WALL_SECONDS.values())
EXPECTED_BINARY_SHA256 = 'c69242dd757d9b34fec30930e96110441c6a071e93e88f5036e65d9f8a58c16e'
EXPECTED_BUILD_RECEIPT_SHA256 = '2a09328497555c144a77fe3cfe75df00188b36f3dbe74a1812b16cbae536bc10'
SCOPE = 'nonscore_acquire_timeout_diagnostic'
CHARGE, FORMAL_HOLD, INHERITED_CHARGED = 500, 14640, 32012
PREDICTION, BODY_CAP = 400 * 1024**2, 8 * 1024**2
PREDICTION_MIB = {'capture_raw_inputs_and_window_audit': 96, 'bounded_timing_snapshots': 32,
                  'bounded_cache_stats_snapshots': 16, 'scalar_details_and_verification': 48,
                  'new_scalar_envelope_increment': 4, 'full_audit_reserve': 112, 'finish_reserve': 64,
                  'live_inventory_durable_histories': 16, 'headroom': 12}
OVERLAY = connection.OVERLAY
NEW_SCRIPTS = ('acquire_timeout_diagnostic_v4.py', 'acquire_timeout_diagnostic_runner_v4.py',
               'acquire_timeout_diag_verify_v4.py', 'test_acquire_timeout_diagnostic_v4.py',
               'live_inventory_retry_v2.py', 'test_live_inventory_retry_v2.py',
               'connection_diagnostic.py', 'diagnostic_runner.py')
SCHEMA_RECEIPTS = {
    'm11-v16-auth-contract-review.json': 'de608f5771ad57ce23902852949fb19602f5bb8884171ac11338f4476cf61ef6',
    'round-004/m8-observer-freeze-v15.json': 'bb7467045418fef6f16fe84ef3a4016c6565c538c99817acfa75b9c03636bd24',
}


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def prefix_inputs(source, labels, destination, labels_destination):
    rows = []
    for path in (source, labels):
        with Path(path).open('rb') as stream:
            prefix = [stream.readline() for _ in range(COUNT)]
        if any(not line or not line.endswith(b'\n') for line in prefix):
            raise ValueError('Frozen8192 prefix is short/incomplete; no recycle allowed')
        rows.append(prefix)
    for index, (raw, label) in enumerate(zip(*rows, strict=True)):
        item, metadata = json.loads(raw), json.loads(label)
        cohort = 'NEW' if index % 2 == 0 else 'REPEAT'
        identity = f'{cohort}-{index // 2:05d}'
        if item.get('session_id') != identity or metadata.get('session_id') != identity or metadata.get('cohort') != cohort:
            raise ValueError('Frozen8192 prefix identity/cohort mismatch')
    for path, content in zip((destination, labels_destination), rows, strict=True):
        with Path(path).open('xb') as stream:
            stream.writelines(content)
    return {'requests': COUNT, 'cohorts': {'NEW': COUNT // 2, 'REPEAT': COUNT // 2},
            'input_sha256': sha(Path(destination)), 'labels_sha256': sha(Path(labels_destination)),
            'selection': 'Mechanical first8192 original binary lines; same order/bytes, no shuffle, duration, pool or recycle'}


def validate_native_cli(argv):
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _, bound, unused = app.parse_args(argv[2:], exit_on_error=False, print_error=False)
    cli = bound.arguments['cli_config']
    cfg = resolve_config(cli, cli.config_file).benchmark
    phases, dataset = cfg.get_profiling_phases(), cfg.get_default_dataset()
    if (unused or len(phases) != 1 or str(phases[0].type) != 'concurrency'
            or phases[0].requests != COUNT or phases[0].concurrency != CONCURRENCY
            or phases[0].duration is not None or phases[0].sessions is not None
            or phases[0].prefill_concurrency is not None or cfg.runtime.workers != WORKERS
            or str(dataset.format) != 'mooncake_trace' or str(dataset.sampling) != 'sequential'
            or cli.disable_auto_fixed_schedule is not True or str(dataset.cache_bust.target) != 'none'):
        raise RuntimeError('Native8192/C1024/16 sequential count-only CLI contract changed')
    return {'phase': phases[0].model_dump(mode='json', exclude_none=True), 'workers': cfg.runtime.workers,
            'format': str(dataset.format), 'sampling': str(dataset.sampling), 'offline_only': True}


def collection_sources():
    old = read(BASE / 'round-002/screen/protocol.json')
    # The explicit, independently reviewed window-failure collector gate replaced
    # old bench.py. Preserve that old protocol; freeze the current collector here.
    scripts = {name: digest for name, digest in old['script_sha256'].items() if name != 'bench.py'}
    bench.verify_scripts({'script_sha256': scripts,
                          'native_export_source_sha256': old['native_export_source_sha256']})
    review = read(BASE / 'round-003/collector-gate-review-v2.json')
    if review.get('accepted') is not True:
        raise RuntimeError('Current closed-window collector gate has no independent acceptance')
    if sha(BASE / 'bench.py') != '6d5b550fe7a2cf1050f899797a36c38c1515112bfd9b4498adf6e8402717d8d7':
        raise RuntimeError('Reviewed collector gate changed')
    if sha(BASE / 'requests.jsonl') != old['workload_sha256'] or sha(BASE / 'labels.jsonl') != old['labels_sha256']:
        raise RuntimeError('Original frozen workload/labels changed')
    scripts['bench.py'] = sha(BASE / 'bench.py')
    return old, scripts


def verify_identity(root, folder=ROUND):
    folder = Path(folder).resolve(strict=True)
    if folder != ROUND.resolve(strict=True):
        raise ValueError('Only the owned round-004 canonical candidate is authorized')
    if not EXPECTED_CANDIDATE_SHA256 or not EXPECTED_BINARY_SHA256 or not EXPECTED_BUILD_RECEIPT_SHA256 or not OBSERVATION_CONTRACT_READY:
        raise RuntimeError(f'Revision{REVISION} candidate/build identity has not been frozen for dispatch')
    if sha(folder / f'candidate-v{REVISION}.json') != EXPECTED_CANDIDATE_SHA256:
        raise RuntimeError(f'Frozen revision{REVISION} candidate receipt identity changed')
    candidate = bench.verify_candidate(folder, REVISION)
    sealed = read(folder / f'candidate-v{REVISION}.json')
    receipt_path = folder / f'build-receipt-v{REVISION}.json'
    if sha(receipt_path) != EXPECTED_BUILD_RECEIPT_SHA256:
        raise RuntimeError('Frozen canonical build receipt identity changed')
    receipt = read(receipt_path)
    binary, build = receipt.get('binary', {}), receipt.get('build', {})
    path = Path(binary.get('path', '')).resolve(strict=True)
    path.relative_to(folder)
    if (receipt.get('source_files') != sealed['source_files']
            or receipt.get('source_before') != sealed['source_files'] or receipt.get('source_after') != sealed['source_files']
            or receipt.get('candidate_receipt_sha256') != EXPECTED_CANDIDATE_SHA256
            or receipt.get('source_commit') != sealed['source_commit']
            or sealed.get('revision') != REVISION or not sealed['source_files']
            or path != Path(sealed['binary']['path']).resolve(strict=True)
            or binary.get('sha256') != EXPECTED_BINARY_SHA256
            or binary.get('sha256') != candidate['binary']['sha256'] or sha(path) != binary.get('sha256')
            or type(build.get('exit_code')) is not int or build.get('exit_code') != 0 or not build.get('command')
            or build.get('environment', {}).get('CGO_ENABLED') != '0'
            or str(build.get('environment', {}).get('GOMAXPROCS')) != '4'):
        raise RuntimeError(f'Acquire diagnostic build not bound to independently reviewed revision{REVISION}')
    native_stack.ASSETS['gateway'] = (path, binary['sha256'])
    if native_stack.ASSETS['mock'][1] != '9ae942ffad5c35d32fde7824b6c379d620fa81cbf55a8da7135c5845134ce1b7':
        raise RuntimeError('Frozen Mock binary identity changed')
    return {'candidate': candidate, 'revision': REVISION, 'candidate_folder': str(folder),
            'diagnostic_binary': binary, 'build_receipt_sha256': sha(receipt_path),
            'source_files': sealed['source_files'], 'source_commit': sealed['source_commit'],
            'source_root': sealed['source_root']}


def verify_controller_review(root):
    receipt = read(root / 'controller-review.json')
    expected = {name: sha(BASE / name) for name in NEW_SCRIPTS[:6]}
    if (receipt.get('accepted') is not True or receipt.get('script_sha256') != expected
            or receipt.get('candidate_receipt_sha256') != EXPECTED_CANDIDATE_SHA256):
        raise RuntimeError('New controller has no matching independent acceptance')
    return sha(root / 'controller-review.json')


def verify_auth_probe():
    path = AUTH_PROBE_ROOT / 'auth-probe.json'
    receipt = read(path)
    if (receipt.get('passed') is not True or receipt.get('attempted_requests') != 2
            or receipt.get('candidate_receipt_sha256') != EXPECTED_CANDIDATE_SHA256
            or receipt.get('binary_sha256') != EXPECTED_BINARY_SHA256
            or receipt.get('collector_driver_sha256') != sha(Path(__file__))):
        raise RuntimeError('Matching real Gateway business-auth/schema/body-cap probe is not complete')
    for record in receipt['responses'].values():
        body = Path(record['path']).resolve(strict=True)
        body.relative_to(AUTH_PROBE_ROOT.resolve(strict=True))
        if body.stat().st_size > BODY_CAP or sha(body) != record['sha256']:
            raise RuntimeError('Auth probe original response body changed')
    owner = receipt['gateway_before']
    try:
        process = psutil.Process(owner['pid'])
        if process.create_time() == owner['create_time'] and process.is_running():
            raise RuntimeError('Owned auth-probe Gateway must close before fresh native collection')
    except psutil.NoSuchProcess:
        pass
    return sha(path)


def verify_collector_auth_evidence():
    import acquire_timeout_diagnostic_v3 as original
    original_sha = '999bfb915469ab4e9af16e13a81f812cf435943a55759b43e763054cec1b74d8'
    if sha(BASE / 'acquire_timeout_diagnostic_v3.py') != original_sha:
        raise RuntimeError('Original accepted real HTTP setup implementation changed')
    original.verify_collector_auth_evidence()
    path = BASE / 'acquire-timeout-diagnostic-v4-plan.json'
    validation = read(path)['validation']
    if (validation.get('passed') is not True
            or validation.get('collector_driver_sha256') != sha(Path(__file__))
            or validation.get('fixture_sha256') != sha(BASE / 'test_acquire_timeout_diagnostic_v4.py')
            or validation.get('functional_parent_plan_sha256') != sha(BASE / 'acquire-timeout-diagnostic-v3-plan.json')):
        raise RuntimeError('New collector offline validation is not bound to accepted functional parent')
    return sha(path)


def build_temp_state(folder):
    receipt = read(Path(folder) / f'build-receipt-v{REVISION}.json')
    path = Path(receipt['build']['environment']['GOTMPDIR']).resolve()
    path.relative_to(BASE.resolve(strict=True))
    empty = not path.exists() or path.is_dir() and not any(path.iterdir())
    return {'path': str(path), 'empty_or_cleaned': empty, 'at_utc': utc()}


def scalar_schema_bindings(identity):
    source = Path(identity['source_root'])
    result = {'owner_receipts': {}, 'contracts': {}}
    for name, expected in SCHEMA_RECEIPTS.items():
        if sha(BASE / name) != expected:
            raise RuntimeError('Frozen scalar owner receipt changed: ' + name)
        result['owner_receipts'][name] = {'path': str(BASE / name), 'sha256': expected}
    for name in ('docs/interfaces/api.md', 'docs/interfaces/cache.md'):
        expected = identity['source_files'][name]
        if sha(source / name) != expected:
            raise RuntimeError('Frozen scalar public contract changed: ' + name)
        result['contracts'][name] = {'path': str(source / name), 'sha256': expected}
    return result


def preflight(root, folder=ROUND):
    if sum(PREDICTION_MIB.values()) * 1024**2 != PREDICTION:
        raise RuntimeError('Full diagnostic forecast breakdown mismatch')
    identity = verify_identity(root, folder)
    controller_review = verify_controller_review(root)
    collector_auth_evidence_sha = verify_collector_auth_evidence()
    staging = build_temp_state(folder)
    if staging['empty_or_cleaned'] is not True:
        raise RuntimeError('Canonical build/check temporary staging is still occupied; native collection cannot overlap')
    scalar_schema_bindings(identity)
    collection_sources()
    snap = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    charged = bench.charged()
    if snap['errors'] or charged < INHERITED_CHARGED:
        raise RuntimeError('Incomplete inventory or inherited load ledger regression')
    verdict = check(logical_bytes=snap['logical_bytes'], allocated_bytes=snap['allocated_bytes'],
        projected_bytes=2 * PREDICTION, available_memory_bytes=psutil.virtual_memory().available,
        free_disk_bytes=psutil.disk_usage(BASE.anchor).free, charged_seconds=charged,
        reserved_seconds=FORMAL_HOLD + CHARGE, candidate_slots_consumed=3, candidate_slot=3)
    verdict.update(at_utc=utc(), scope=SCOPE, identity=identity, inventory=snap, charged_seconds=charged,
        pair_charge_seconds=CHARGE, formal_hold_seconds=FORMAL_HOLD, prediction_bytes_per_arm=PREDICTION,
        audit_finish_included_bytes=LIMITS['audit_reserve_bytes'] + LIMITS['finish_reserve_bytes'],
        prediction_breakdown_mib=PREDICTION_MIB,
        controller_review_sha256=controller_review, collector_auth_evidence_sha256=collector_auth_evidence_sha,
        resource_phase='collection_after_canonical_build_and_checks',
        build_staging=staging, canonical_and_completed_temp_already_in_actual_stock=True,
        score_eligible=False, formal_acceptance=False)
    if PREDICTION >= LIMITS['arm_early_bytes']:
        raise RuntimeError('Per-arm forecast exceeds inherited early line')
    save(root / 'admission.json', verdict)
    if verdict['admitted'] is not True:
        raise RuntimeError('Acquire diagnostic admission denied: ' + repr(verdict['failures']))
    return verdict


class BoundedHTTPFailure(RuntimeError):
    def __init__(self, status, headers, raw, reason='HTTP error'):
        self.status, self.headers = status, dict(headers)
        self.raw, self.observed_bytes = raw[:BODY_CAP], len(raw)
        self.body_limit_exceeded = len(raw) > BODY_CAP or 'exceeds8MiB' in reason
        super().__init__(f'HTTP {status}; {reason}; bounded original body retained')


def decode_bounded(raw, headers):
    if len(raw) > BODY_CAP:
        raise RuntimeError('Encoded response exceeds8MiB')
    encoding = {key.lower(): value for key, value in headers.items()}.get('content-encoding', 'identity').lower()
    if encoding == 'gzip':
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            decoded = stream.read(BODY_CAP + 1)
    elif encoding in ('identity', ''):
        decoded = raw
    else:
        raise RuntimeError('Unsupported response Content-Encoding')
    if len(decoded) > BODY_CAP:
        raise RuntimeError('Decoded response exceeds8MiB')
    return decoded


class AcquireStack(connection.DiagnosticStack):
    def __init__(self, root, capacity=1024, base_name='nc'):
        if base_name not in ('nc', 'nt'):
            raise ValueError('Only declared short owned stack bases nc/nt are allowed')
        super().__init__(root, capacity=capacity, base_name='native-stack')
        source = self.base.resolve(strict=True)
        target = (self.root / base_name).resolve()
        source.relative_to(self.root); target.relative_to(self.root)
        expected = {'user-steering.json', 'source-trace.jsonl', 'asset-verification.json'}
        if (source.name != 'native-stack' or target.exists() or set(item.name for item in source.iterdir()) != expected
                or any(not item.is_file() or item.is_symlink() for item in source.iterdir())):
            raise RuntimeError('Fresh constructor directory identity mismatch; no rename permitted')
        source.rename(target)  # Exact newly-created owned metadata directory, before any process starts.
        self.base = target
        self._aux_body_bytes = 0
        self._aux_sequence = 0
        self.role_base_template = copy.deepcopy(self.template)
        self.role = None
        self.expected_config_identity = None

    def set_role(self, role):
        if role not in ROLES or self._arm is not None:
            raise RuntimeError('Invalid role or an existing Gateway arm')
        self.role = role
        self.template = role_template(self.role_base_template, role)

    def _request(self, url, body=None, api_key=None, timeout=15, method=None):
        if getattr(self, '_aux_capture_stopped', False):
            raise RuntimeError('Auxiliary raw-evidence budget reached; no further HTTP request dispatched')
        try:
            return self._bounded_request(url, body, api_key, timeout, method)
        except BoundedHTTPFailure as error:
            with self._lock:
                directory = self.base / 'aux-http-errors'
                directory.mkdir(exist_ok=True)
                self._aux_sequence = getattr(self, '_aux_sequence', 0) + 1
                stem = f'{self._aux_sequence:06d}'
                path = directory / (stem + '.body')
                with path.open('xb') as stream: stream.write(error.raw[:BODY_CAP])
                safe_url = url.replace(api_key, '[REDACTED]') if api_key else url
                headers = {key: str(value).replace(api_key, '[REDACTED]') if api_key else str(value)
                           for key, value in error.headers.items()}
                decoded_within_cap = None
                try: decode_bounded(error.raw, error.headers); decoded_within_cap = not error.body_limit_exceeded
                except Exception: decoded_within_cap = False
                request_bytes = None if body is None else json.dumps(body, ensure_ascii=False).encode('utf-8')
                receipt = {'scope': 'generic_aux_http_failure_before_rethrow', 'http_status': error.status,
                    'response_headers': headers, 'request': {'url': safe_url, 'method': method or ('POST' if body is not None else 'GET'),
                        'headers': {'Authorization': '[REDACTED]'} if api_key else {},
                        'body_sha256': hashlib.sha256(request_bytes).hexdigest() if request_bytes is not None else None},
                    'body_path': str(path), 'body_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
                    'retained_bytes': path.stat().st_size, 'encoded_bytes_observed': error.observed_bytes,
                    'body_limit_exceeded': error.body_limit_exceeded, 'decoded_within_cap': decoded_within_cap,
                    'original_response_body_unmodified': True}
                self._write(directory / (stem + '.json'), receipt)
                self._aux_body_bytes = getattr(self, '_aux_body_bytes', 0) + path.stat().st_size
                if self._aux_body_bytes >= 24 * 1024**2:
                    self._aux_capture_stopped = True  # Keep next8MiB body reserve; fail setup, never silently discard a reply.
                error.persisted_aux_body = str(path)
            raise

    def _bounded_request(self, url, body=None, api_key=None, timeout=15, method=None):
        # Same auxiliary request/body/auth protocol as NativeStack. Bounds only;
        # native AIPerf requests, SSE, metrics processors and trace are untouched.
        headers = {'Content-Type': 'application/json'}
        if api_key:
            headers['Authorization'] = 'Bearer ' + api_key
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode('utf-8')
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.http.open(request, timeout=timeout) as response:
                raw = response.read(BODY_CAP + 1)
                status, response_headers = response.status, dict(response.headers)
                encoding = response.headers.get('Content-Encoding', 'identity').lower()
            if len(raw) > BODY_CAP:
                raise BoundedHTTPFailure(status, response_headers, raw, 'encoded response exceeds8MiB')
            if encoding == 'gzip':
                with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
                    if len(compressed.read(BODY_CAP + 1)) > BODY_CAP:
                        raise BoundedHTTPFailure(status, response_headers, raw, 'decoded response exceeds8MiB')
            elif encoding not in ('identity', ''):
                raise RuntimeError('Unsupported auxiliary Content-Encoding')
            return status, response_headers, raw  # Original response bytes preserved.
        except urllib.error.HTTPError as error:
            raw = error.read(BODY_CAP + 1)
            status, headers = error.code, dict(error.headers or {})
            error.close()
            raise BoundedHTTPFailure(status, headers, raw) from None

    def start_arm(self, arm, outdir, case_id):
        if arm != 'l3' or self.role not in ROLES:
            raise ValueError('Both policy roles require a real L3 Gateway')
        result = super().start_arm(arm, outdir, case_id)
        actual = verify_actual_config(Path(outdir), self.role)
        if self.expected_config_identity is not None and actual['normalized_config_sha256'] != self.expected_config_identity:
            raise RuntimeError('Role config differs beyond timeout and declared fresh-instance identities')
        return result

    def _owned_business_key(self, directory):
        with (directory / 'private/gateway.yaml').open(encoding='utf-8') as stream:
            config = self.yaml.load(stream)
        key = self._arm['api_key']
        if not key or key not in config.get('auth', {}).get('api_keys', []):
            raise RuntimeError('Owned business key does not match private config; no admin fallback')
        return key

    def _capture_json(self, directory, endpoint, tag, *, cache_schema=False):
        record = {'scope': 'pre_and_post', 'capture_phase': tag, 'role': self.role,
                  'auth_class': 'owned_private_business_key', 'body_cap_bytes': BODY_CAP,
                  'poll_begin_unix_ns': None, 'poll_end_unix_ns': None, 'passed': False}
        raw, headers = b'', {}
        stem = 'cache-stats' if endpoint == 'cache' else endpoint
        try:
            key = self._owned_business_key(directory)
            record['poll_begin_unix_ns'] = time.time_ns()
            try:
                status, headers, raw = self._request(f"http://127.0.0.1:{self._ports['gateway']}/debug/{endpoint}",
                                                   api_key=key, timeout=10, method='GET')
                record['http_status'] = status
            finally:
                record['poll_end_unix_ns'] = time.time_ns()
            if status != 200:
                raise RuntimeError('Debug HTTP status ' + str(status))
            decoded = decode_bounded(raw, headers)
            payload = json.loads(decoded)
            if not isinstance(payload, dict):
                raise RuntimeError('Debug JSON object required')
            if cache_schema:
                from acquire_timeout_diag_verify_v4 import validate_slot_stats
                _, issues = validate_slot_stats(payload)
                if issues:
                    raise RuntimeError('Cache Stats schema failed: ' + repr(issues))
            path = directory / f'{stem}-{tag}.json'
            with path.open('xb') as stream:
                stream.write(decoded)
            record.update(passed=True, path=str(path), sha256=sha(path), encoded_bytes=len(raw), decoded_bytes=len(decoded))
        except Exception as error:
            if isinstance(error, BoundedHTTPFailure):
                raw, headers = error.raw, error.headers
                record.update(http_status=error.status, encoded_bytes_observed=error.observed_bytes,
                              body_limit_exceeded=error.body_limit_exceeded)
            record.setdefault('encoded_bytes_observed', len(raw))
            record['content_encoding'] = {key.lower(): value for key, value in headers.items()}.get('content-encoding', 'identity')
            try:
                payload = json.loads(decode_bounded(raw, headers))
                if isinstance(payload, dict) and isinstance(payload.get('error'), dict):
                    record['response_error_code'] = payload['error'].get('code')
            except Exception as decode_error:
                if 'exceeds8MiB' in str(decode_error):
                    record['body_limit_exceeded'] = True
                    record['decoded_body_limit_exceeded'] = True
            path = directory / f'{stem}-{tag}.partial'
            with path.open('xb') as stream:
                stream.write(raw[:BODY_CAP])
            record.update(error=self._redact(str(error)), partial_path=str(path), partial_sha256=sha(path),
                          partial_bytes=path.stat().st_size,
                          original_response_body_retained=record.get('http_status') is not None,
                          response_body_complete_within_cap=record.get('http_status') is not None and
                              record['encoded_bytes_observed'] <= BODY_CAP and not record.get('body_limit_exceeded', False))
        return record

    def capture_debug(self, outdir, tag='after'):
        if tag not in ('before', 'after'):
            raise ValueError('Timing capture is pre/post only')
        directory = self._inside(outdir) / 'native'
        records = {endpoint: self._capture_json(directory, endpoint, tag)
                   for endpoint in ('accept-timing', 'latency-phases')}
        receipt = {'scope': 'pre_and_post', 'capture_phase': tag, 'body_cap_bytes': BODY_CAP,
                   'observations': records, 'passed': all(item['passed'] for item in records.values())}
        self._write(directory / f'debug-capture-{tag}.json', receipt)
        if not receipt['passed']:
            raise RuntimeError('Bounded timing capture failed; original error bodies retained')

    def capture_cache(self, outdir, tag):
        if tag not in ('before', 'after'):
            raise ValueError('Cache Stats capture is pre/post only')
        directory = self._inside(outdir) / 'native'
        receipt = self._capture_json(directory, 'cache', tag, cache_schema=True)
        self._write(directory / f'cache-stats-capture-{tag}.json', receipt)
        if not receipt['passed']:
            raise RuntimeError('Bounded business-auth cache Stats capture failed; original body/partial retained')

    def snapshot(self, outdir, tag):
        result = super().snapshot(outdir, tag)
        if tag in ('before', 'after') and self._arm['arm'] == 'l3':
            self.capture_cache(outdir, tag)
        return result


def role_template(template, role):
    if role not in ROLES:
        raise ValueError('Unsupported acquire-timeout role')
    result = copy.deepcopy(template)
    result['cache']['l3']['acquire_timeout_ms'] = ROLES[role]
    return result


def normalized_authority(value, port, role):
    if type(port) is not int or not 1 <= port <= 65535:
        raise RuntimeError('Owned fresh endpoint port is invalid: ' + role)
    explicit_scheme = '://' in value
    parsed = urlsplit(value if explicit_scheme else '//' + value)
    if parsed.hostname != '127.0.0.1' or parsed.port != port or parsed.username is not None or parsed.password is not None:
        raise RuntimeError('Endpoint authority does not match owned fresh role: ' + role)
    result = urlunsplit((parsed.scheme, '<fresh-' + role + '-authority>', parsed.path, parsed.query, parsed.fragment))
    return result if explicit_scheme else result.removeprefix('//')


def normalized_config(config, ports):
    result = copy.deepcopy(config)
    if result['server']['listen'] != '127.0.0.1:' + str(ports['gateway']):
        raise RuntimeError('Gateway listen does not match owned fresh port')
    result['server']['listen'] = '<fresh-listen>'
    auth = result['auth']
    tenant_keys = auth.get('key_tenants', {})
    if any(key not in auth.get('api_keys', []) for key in tenant_keys):
        raise RuntimeError('Unknown business-key tenant alias')
    auth['key_tenants'] = {str(index): tenant_keys.get(key) for index, key in enumerate(auth.get('api_keys', []))}
    for key in ('api_keys', 'admin_api_keys'):
        auth[key] = ['<fresh-' + key + '-' + str(index) + '>' for index in range(len(auth.get(key, [])))]
    for model in result['models']:
        for endpoint in model['endpoints']:
            endpoint['url'] = normalized_authority(endpoint['url'], ports['mock'], 'mock')
    l3 = result['cache']['l3']
    l3['acquire_timeout_ms'] = '<declared-role-policy>'
    for role in ('embedding', 'reranker'):
        l3[role]['endpoint'] = normalized_authority(l3[role]['endpoint'], ports[role], role)
    l3['vector_store']['address'] = normalized_authority(l3['vector_store']['address'], ports['qdrant_http'], 'vector')
    l3['vector_store']['collection'] = '<fresh-collection>'
    return result


def verify_actual_config(batch, role):
    if role not in ROLES:
        raise ValueError('Only actual L3 policy roles are authorized')
    directory = Path(batch) / 'native'
    binding = read(directory / 'gateway-config-binding.json')
    private = Path(binding['path']).resolve(strict=True)
    private.relative_to(directory.resolve(strict=True))
    if sha(private) != binding['sha256']:
        raise RuntimeError('Actual private gateway config changed')
    with private.open(encoding='utf-8') as stream: actual = YAML(typ='safe').load(stream)
    for key, expected in OVERLAY.items():
        if actual.get('metrics', {}).get(key) != expected:
            raise RuntimeError('Actual private observer flags mismatch')
    l3 = actual['cache']['l3']
    if (l3.get('acquire_timeout_ms') != ROLES[role] or l3.get('max_concurrent_queries') != 4
            or l3.get('profile_queue_capacity') != 1024 or l3.get('vector_store', {}).get('search_concurrency') != 32):
        raise RuntimeError('Actual private policy/resource mismatch')
    # NativeStack generated key_tenants in API-key sequence order; YAML sorted
    # mapping keys, and multiple masked keys collide. Reconstruct that exact
    # producer order instead of dropping or loosening any tenant field.
    produced = copy.deepcopy(actual); auth = produced['auth']; tenants = auth.get('key_tenants', {})
    if set(tenants) != set(auth['api_keys']):
        raise RuntimeError('Actual business-key tenant membership mismatch')
    template_path, template_hash = native_stack.ASSETS['business_template']
    if sha(template_path) != template_hash:
        raise RuntimeError('Frozen business template identity changed')
    with template_path.open(encoding='utf-8') as stream: template = YAML(typ='safe').load(stream)
    original = template['auth']
    expected_tenants = [original.get('key_tenants', {}).get(key, 'test-tenant-a') for key in original['api_keys']]
    if [tenants[key] for key in auth['api_keys']] != expected_tenants:
        raise RuntimeError('Actual API-key index to tenant association differs from frozen template')
    auth['key_tenants'] = {key: tenants[key] for key in auth['api_keys']}
    redactor = native_stack.NativeStack.__new__(native_stack.NativeStack)
    redactor._secrets = list(auth['api_keys']) + list(auth.get('admin_api_keys', []))
    if redactor._redact(produced) != read(directory / 'gateway-config-redacted.json'):
        raise RuntimeError('Redacted view differs from exact reconstructed producer config')
    normalized = json.dumps(normalized_config(actual, read(directory / 'ready.json')['ports']),
                            sort_keys=True, separators=(',', ':')).encode()
    return {'arm': 'l3', 'role': role, 'acquire_timeout_ms': ROLES[role],
        'private_config_sha256': binding['sha256'], 'redacted_config_sha256': sha(directory / 'gateway-config-redacted.json'),
        'normalized_config_sha256': hashlib.sha256(normalized).hexdigest(), 'metrics_overlay': OVERLAY,
        'tenant_mask_order': 'reconstructed from actual API-key sequence, all fields still compared'}


def freeze_protocol(root, admission, prefix):
    from acquire_timeout_diag_verify_v4 import SCALAR_SCHEMA, SLOT_STATS_SCHEMA
    old, scripts = collection_sources()
    scripts.update({name: sha(BASE / name) for name in NEW_SCRIPTS})
    inputs = root / 'requests.jsonl'
    argv = runner.command({'endpoint': 'http://127.0.0.1:1/v1/chat/completions', 'api_key': '<offline>'},
                          root / 'batches/acquire-control-2ms', inputs, COUNT, CONCURRENCY, WORKERS)
    resolved = validate_native_cli(argv)
    protocol = {'schema': 'native_acquire_timeout_diagnostic_v4', 'scope': SCOPE, 'at_utc': utc(),
        'requests_per_arm': COUNT, 'capacity': CONCURRENCY, 'concurrency': CONCURRENCY, 'workers': WORKERS,
        'roles': ROLES, 'sequence': list(ROLES), 'both_transports': 'l3_gateway',
        'role_stack_names': ROLE_STACK_NAMES,
        'dependency_initial_state': 'Each role gets a new sequential NativeStack: fresh embedding/reranker/Qdrant processes and data dirs; previous set fully closed before next. Same model/GGUF/flags/CPU4/GPU0, one instance each, startup dimension probe and same four primes.',
        'model_state_audit': {'path': str(BASE / 'model-service-fairness-readonly.json'),
                              'sha256': sha(BASE / 'model-service-fairness-readonly.json')},
        'auxiliary_wall_forecast_seconds': WALL_FORECAST_SECONDS, 'role_wall_forecast_seconds': ROLE_WALL_SECONDS,
        'preregistered_guards': {'errors': 0, 'NEW_reuse': 0, 'L1_L2_MERGED': 0},
        'preregistered_observations': 'Real L3 HIT, TTFT, all-request arithmetic mean TPOT, valid Mock output units/observed span, NEW subgroup, backend running/completed/failed/rejected and selected M8 Stats. Queue transfer alone is not improvement.',
        'score_eligible': False, 'formal_acceptance': False, 'screen_replacement': False,
        'planned_cohorts': prefix['cohorts'], 'input_file': str(inputs), 'labels_file': str(root / 'labels.jsonl'),
        'input_sha256': prefix['input_sha256'], 'workload_sha256': prefix['input_sha256'],
        'labels_sha256': prefix['labels_sha256'], 'prefix_selection': prefix['selection'],
        'parent_full_input_sha256': old['workload_sha256'], 'parent_full_labels_sha256': old['labels_sha256'],
        'candidate': admission['identity'], 'configuration_overlay': {'metrics': OVERLAY, 'cache.l3.acquire_timeout_ms_by_role': ROLES},
        'live_inventory_policy': {'scope': 'active Qdrant witnessed atomic temporary regular files only', 'attempts': 3, 'synchronous_retry_budget_seconds': 45, 'hard_OS_IO_deadline': False, 'all_failed_attempts_durable': True, 'fresh_resources_after_scan': True, 'aggregate_high_water_across_roles': True, 'wrapper_review': read(root / 'controller-review.json').get('wrapper_review')},
        'native_cli': argv, 'native_cli_resolved': resolved, 'script_sha256': scripts,
        'native_export_source_sha256': old['native_export_source_sha256'],
        'aiperf_version': importlib.metadata.version('aiperf'), 'limits': LIMITS,
        'prediction_bytes_per_arm': PREDICTION, 'pair_charge_seconds': CHARGE, 'formal_hold_seconds': FORMAL_HOLD,
        'source_snapshot': 'Same four frozen primes, fresh dependency/Gateway/Mock processes and Qdrant data/collection per role, control2ms then treatment8ms, no pool prewarm; OS weight/kernel caches are not claimed cold',
        'native_limits': {'http_connection_limit_per_worker': 384, 'zmq_callback_limit': 1024,
                          'configured_limits_are_not_observed_sustained_concurrency': True},
        'assets': {name: {'path': str(path), 'sha256': digest} for name, (path, digest) in native_stack.ASSETS.items()},
        'debug_capture': {'scope': 'pre_and_post', 'timing_auth': 'business', 'cache_stats_auth': 'owned_business_key_actual_GET_route', 'body_cap_bytes': BODY_CAP},
        'mock_counter_poll': 'Same existing metrics HTTP read; running/completed/failed/rejected + begin/end epoch. Missing null; no arrival inference before counter semantics verified.',
        'scalar_marker_schema': SCALAR_SCHEMA,
        'slot_stats_schema': SLOT_STATS_SCHEMA,
        'scalar_schema_bindings': scalar_schema_bindings(admission['identity']),
        'full_semantic_trace': 'Existing disabled/test-only gate unchanged; scalar observers only',
        'no_new_client_hook_or_http_headers_or_payload_changes': True,
        'statistics': 'Native+independent integrity only; actual HTTP avg/peak/span remain observed; no score/target comparison'}
    save(root / 'protocol.json', protocol)
    save(root / 'workload-audit.json', {'schema': 'mechanical_frozen_first8192_v1', **prefix})
    return protocol


def verify_frozen(root, protocol):
    if psutil.virtual_memory().available < LIMITS['memory_floor_bytes'] + LIMITS['next_action_memory_reserve_bytes']:
        raise RuntimeError('Inherited memory floor plus512MiB next-action reserve unavailable')
    identity = verify_identity(root, protocol['candidate']['candidate_folder'])
    if verify_controller_review(root) != read(root / 'admission.json')['controller_review_sha256']:
        raise RuntimeError('Independent controller acceptance changed')
    if verify_collector_auth_evidence() != read(root / 'admission.json')['collector_auth_evidence_sha256']:
        raise RuntimeError('Layered Router/Python HTTP collector evidence changed')
    if scalar_schema_bindings(identity) != protocol['scalar_schema_bindings']:
        raise RuntimeError('Frozen scalar contract/owner bindings changed')
    collection_sources()
    bench.verify_scripts(protocol)
    if (sha(root / 'requests.jsonl') != protocol['input_sha256']
            or sha(root / 'labels.jsonl') != protocol['labels_sha256']
            or sha(Path(protocol['candidate']['candidate_folder']) / f'build-receipt-v{REVISION}.json') != protocol['candidate']['build_receipt_sha256']):
        raise RuntimeError('Frozen acquire prefix/build receipt changed')


def close_role_stack(stack, role):
    started, error, live = time.monotonic(), None, None
    try:
        stack.close()
        live = stack.live_pids()
    except Exception as failure:
        error = repr(failure)
    processes = [{key: row.get(key) for key in ('name', 'pid', 'create_time', 'stopped')} for row in stack.processes]
    closed = error is None and live == [] and stack._closed is True and all(row['stopped'] is True for row in processes)
    receipt = {'role': role, 'closed': closed, 'processes': processes, 'surviving_owned_pids': live,
               'error': error, 'close_elapsed_seconds': time.monotonic() - started,
               'semantic_drained': 'unverified', 'at_utc': utc()}
    directory = Path(stack.base)
    attempt = len(list(directory.glob('role-close-attempt-*.json'))) + 1
    save(directory / f'role-close-attempt-{attempt:02d}.json', receipt)
    if closed:
        with (directory / 'role-closed.json').open('x', encoding='utf-8') as stream:
            json.dump(receipt, stream)
    if not closed:
        raise RuntimeError('Owned role stack not closed; next role prohibited: ' + repr(receipt))
    return receipt


def final_role_resources(batch, stack_base):
    # Both disjoint trees count against the same inherited per-window limit.
    own = inventory([batch, stack_base])
    whole = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    reserve = LIMITS['audit_reserve_bytes'] + LIMITS['finish_reserve_bytes']
    memory, disk = psutil.virtual_memory().available, psutil.disk_usage(BASE.anchor).free
    failures = []
    if own['errors'] or whole['errors']: failures.append('role_or_global_inventory_errors')
    if own['gate_bytes'] + reserve >= LIMITS['arm_early_bytes']: failures.append('role_including_dependencies_early_line')
    if whole['gate_bytes'] + reserve >= LIMITS['aggregate_early_bytes']: failures.append('global_full_reserve_early_line')
    if memory < LIMITS['memory_floor_bytes'] or disk < LIMITS['disk_floor_bytes']: failures.append('host_resource_floor')
    receipt = {'passed': not failures, 'failures': failures, 'role_roots': [str(batch), str(stack_base)],
               'window_with_dependencies': own, 'aggregate': whole, 'audit_finish_reserve_bytes': reserve,
               'available_memory_bytes': memory, 'free_disk_bytes': disk, 'at_utc': utc()}
    save(batch / 'final-role-resource-check.json', receipt)
    if failures:
        window = read(batch / 'window.json')
        window.update(state='resource_stopped', failure=';'.join(failures))
        save(batch / 'window.json', window)
        raise RuntimeError('Role dependency-inclusive final resources failed: ' + repr(failures))
    return receipt


def _execute(root, folder=ROUND):
    admission = preflight(root, folder)
    with (root / 'dispatch-lock.json').open('x', encoding='utf-8') as stream:
        json.dump({'scope': SCOPE, 'at_utc': utc(), 'identity': admission['identity']}, stream)
    prefix = prefix_inputs(BASE / 'requests.jsonl', BASE / 'labels.jsonl', root / 'requests.jsonl', root / 'labels.jsonl')
    protocol = freeze_protocol(root, admission, prefix)
    state = {'scope': SCOPE, 'state': 'preparing', 'completed_windows': 0, 'expected_windows': 2,
             'started_at_utc': utc(), 'score_eligible': False, 'role_wall': {}}
    stack, active_role, config_identity = None, None, None
    wall_started = time.monotonic()
    bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION', phase=SCOPE, path=str(root),
        charged_seconds=CHARGE, charged_total_seconds=bench.charged() + CHARGE,
        rule='Pure native load: two240s outer+10s arms precharged500; no refunds. Auxiliary setup/prime/cleanup wall forecast4000 recorded separately; formal hold14640 unchanged')
    try:
        runner.ROOT = root
        runner.reset_live_inventory_action(root)
        for role in ROLES:
            active_role = role
            role_started = time.monotonic()
            verify_frozen(root, protocol)
            case = 'acquire-' + role
            bench.live_arm_admission(root, case + '-setup', PREDICTION)
            stack = AcquireStack(root, capacity=CONCURRENCY, base_name=ROLE_STACK_NAMES[role])
            stack.expected_config_identity = config_identity
            setup_started = time.monotonic()
            stack.start_dependencies()
            state['role_wall'][role] = {'dependency_startup_seconds': time.monotonic() - setup_started}
            bench.live_arm_admission(root, case, PREDICTION)
            run_error = None
            try:
                runner.run_arm(stack, root, role, root / 'requests.jsonl', state, pilot=True)
            except Exception as error:
                run_error = error
                raise
            finally:
                try:
                    closure = close_role_stack(stack, role)
                    state['role_wall'][role]['owned_close_seconds'] = closure['close_elapsed_seconds']
                    stack = None
                except Exception as error:
                    state.setdefault('role_cleanup_failures', {})[role] = repr(error)
                    if run_error is None: raise
            batch, stack_base = root / 'batches' / case, root / ROLE_STACK_NAMES[role]
            bench.native_complete(batch, COUNT)
            config = verify_actual_config(batch, role)
            if config_identity is not None and config_identity != config['normalized_config_sha256']:
                raise RuntimeError('Policy pair differs beyond timeout and declared fresh identities')
            config_identity = config['normalized_config_sha256']
            save(batch / 'observer-config-verification.json', config)
            bench.final_resources(batch)
            final_role_resources(batch, stack_base)
            verify_frozen(root, protocol)
            seal(batch)
            bench.independent_window(batch, 'l3', COUNT)
            bench.final_resources(batch)
            final_role_resources(batch, stack_base)
            verify_frozen(root, protocol)
            verify_actual_config(batch, role)
            state['role_wall'][role]['total_with_audit_seconds'] = time.monotonic() - role_started
            state['completed_windows'] += 1
            save(root / 'checkpoint.json', state)
        state['state'] = 'windows_closed'
    except Exception as error:
        state.update(state='incomplete', failure=repr(error), traceback=traceback.format_exc())
    finally:
        if stack is not None:
            try:
                close_role_stack(stack, active_role)
                state['cleanup'] = 'All owned role processes exited; semantic drain unverified'
            except Exception as error:
                state.update(state='incomplete', cleanup_failure=repr(error))
        state['finished_at_utc'] = utc()
        save(root / 'auxiliary-wall.json', {'forecast_seconds': WALL_FORECAST_SECONDS,
            'actual_phase_seconds': time.monotonic() - wall_started, 'role_forecast_seconds': ROLE_WALL_SECONDS,
            'role_observed': state['role_wall'], 'pure_load_precharge_seconds': CHARGE,
            'rule': 'Auxiliary wall is separate from pure-load ledger; include setup/prime/close/audit in total deadline reviews every12h'})
        save(root / 'checkpoint.json', state)
        bench.event(event='PHASE_CLOSED', phase=SCOPE, path=str(root), state=state['state'],
                    failure=state.get('failure'), completed_windows=state['completed_windows'])
    if state['state'] != 'windows_closed':
        raise RuntimeError('Acquire diagnostic incomplete; charge and partial evidence retained: ' + repr(state))
    try:
        from acquire_timeout_diag_verify_v4 import verify_pair
        result = verify_pair(root, expected=COUNT)
        save(root / 'acquire-observation-verification.json', result)
        config_identity = None
        for role in ROLES:
            batch = root / 'batches' / ('acquire-' + role)
            bench.final_resources(batch)
            final_role_resources(batch, root / ROLE_STACK_NAMES[role])
            config = verify_actual_config(batch, role)
            if config_identity is not None and config_identity != config['normalized_config_sha256']:
                raise RuntimeError('Final policy-pair config identity mismatch')
            config_identity = config['normalized_config_sha256']
        verify_frozen(root, protocol)
        if result.get('passed') is not True:
            raise RuntimeError('Closed scalar evidence failed independent verification')
        state.update(state='complete', capture_integrity=True, scalar_causal_acceptance='not_granted')
    except Exception as error:
        state.update(state='incomplete', failure=repr(error))
        raise
    finally:
        wall = read(root / 'auxiliary-wall.json')
        wall['actual_including_final_closed_audit_seconds'] = time.monotonic() - wall_started
        save(root / 'auxiliary-wall.json', wall)
        save(root / 'checkpoint.json', state)
    return state


def validate_root(root):
    root = Path(root).resolve(strict=True)
    if root != (BASE / 'diagnostic-acquire-004').resolve():
        raise ValueError('Only explicitly owned diagnostic-acquire-004 is authorized')
    if (root / 'dispatch-lock.json').exists():
        raise RuntimeError('Acquire dispatch already consumed; never reset failed evidence or budget')
    return root


def execute(root=DEFAULT_ROOT, folder=ROUND, revision=REVISION):
    if type(revision) is not int or revision != REVISION:
        raise ValueError(f'Only the explicitly frozen revision{REVISION} is authorized')
    root = validate_root(root)
    with bench.dispatch_guard(SCOPE):
        return _execute(validate_root(root), folder)


def probe_gateway_identity(pid, private):
    process = psutil.Process(pid)
    binary = Path(process.exe()).resolve(strict=True)
    if binary != Path(native_stack.ASSETS['gateway'][0]).resolve(strict=True) or sha(binary) != EXPECTED_BINARY_SHA256:
        raise RuntimeError('Probe PID is not the pinned canonical Gateway')
    argv = process.cmdline()
    flag = '-config' if '-config' in argv else '--config' if '--config' in argv else None
    if flag is None or Path(argv[argv.index(flag) + 1]).resolve(strict=True) != private:
        raise RuntimeError('Probe process private config identity mismatch')
    return {'pid': pid, 'create_time': process.create_time(), 'binary_path': str(binary),
            'binary_sha256': EXPECTED_BINARY_SHA256, 'private_config_sha256': sha(private),
            'command_sha256': hashlib.sha256(json.dumps(argv).encode()).hexdigest()}


def auth_probe(private_config, pid):
    # No process start, primes, native requests, business payload or load charge.
    private = Path(private_config).resolve(strict=True)
    private.relative_to(BASE.resolve(strict=True))
    root = AUTH_PROBE_ROOT.resolve()
    if root != (BASE / 'diagnostic-acquire-authprobe-003').resolve():
        raise ValueError('Only the new owned auth-probe root is authorized')
    identity = verify_identity(DEFAULT_ROOT, ROUND)
    with bench.dispatch_guard(SCOPE + '_readonly_authprobe'):
        stock = inventory(frozen_roots(BASE / 'constraints-audit.json'))
        projected = 16 * 1024**2 + LIMITS['audit_reserve_bytes'] + LIMITS['finish_reserve_bytes']
        verdict = check(logical_bytes=stock['logical_bytes'], allocated_bytes=stock['allocated_bytes'], projected_bytes=projected,
            available_memory_bytes=psutil.virtual_memory().available, free_disk_bytes=psutil.disk_usage(BASE.anchor).free,
            charged_seconds=bench.charged(), reserved_seconds=FORMAL_HOLD, candidate_slots_consumed=3, candidate_slot=3)
        root.mkdir(exist_ok=True)
        if (root / 'probe-lock.json').exists():
            raise RuntimeError('Auth probe identity already consumed; never overwrite failed evidence')
        if stock['errors'] or verdict['admitted'] is not True:
            raise RuntimeError('Read-only auth probe resource admission denied')
        save(root / 'probe-admission.json', {**verdict, 'inventory': stock, 'projected_bytes': projected,
                                            'new_load_charge_seconds': 0, 'scope': 'two_readonly_GETs_no_native'})
        with (root / 'probe-lock.json').open('x', encoding='utf-8') as stream:
            json.dump({'at_utc': utc(), 'candidate': identity}, stream)
        before = probe_gateway_identity(pid, private)
        with private.open(encoding='utf-8') as stream:
            config = YAML(typ='safe').load(stream)
        listen = config['server']['listen']
        if not listen.startswith('127.0.0.1:') or not listen.split(':')[-1].isdigit():
            raise ValueError('Auth probe only targets the owned loopback Gateway listen')
        keys = config.get('auth', {}).get('api_keys', [])
        if not keys or not isinstance(keys[0], str) or not keys[0]:
            raise RuntimeError('Private owned business key absent')
        bad = 'invalid-probe-' + secrets.token_urlsafe(30)
        while bad in keys + config.get('auth', {}).get('admin_api_keys', []):
            bad = 'invalid-probe-' + secrets.token_urlsafe(30)
        stack = AcquireStack.__new__(AcquireStack)
        stack.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        stack.root = root; stack.base = root; stack._lock = threading.RLock()
        stack._secrets = list(keys) + config.get('auth', {}).get('admin_api_keys', []) + [bad]
        result = {'schema': 'real_gateway_readonly_cache_auth_probe_v4', 'scope': 'nonscore_two_GETs_no_native_load',
                  'candidate_receipt_sha256': EXPECTED_CANDIDATE_SHA256, 'binary_sha256': EXPECTED_BINARY_SHA256,
                  'collector_driver_sha256': sha(Path(__file__)), 'gateway_before': before,
                  'attempted_requests': 0, 'new_load_charge_seconds': 0, 'responses': {}, 'passed': False}
        try:
            from acquire_timeout_diag_verify_v4 import validate_slot_stats
            for label, key in (('business', keys[0]), ('bad-key', bad)):
                raw, headers, status, limited = b'', {}, None, False
                record = {'poll_begin_unix_ns': time.time_ns(), 'passed': False}
                result['attempted_requests'] += 1
                try:
                    try:
                        status, headers, raw = stack._request('http://' + listen + '/debug/cache', api_key=key, timeout=10, method='GET')
                    except BoundedHTTPFailure as error:
                        status, headers, raw, limited = error.status, error.headers, error.raw, error.body_limit_exceeded
                        record['encoded_bytes_observed'] = error.observed_bytes
                    decoded = decode_bounded(raw, headers)
                    payload = json.loads(decoded)
                    if label == 'business':
                        _, issues = validate_slot_stats(payload)
                        record.update(schema_issues=issues, passed=status == 200 and not issues and not limited)
                    else:
                        code = payload.get('error', {}).get('code') if isinstance(payload, dict) else None
                        record.update(response_error_code=code, passed=status == 401 and code == 'invalid_api_key' and bool(raw) and not limited)
                except Exception as error:
                    record['error'] = stack._redact(str(error))
                finally:
                    record.update(http_status=status, poll_end_unix_ns=time.time_ns(), body_limit_exceeded=limited,
                                  content_encoding={k.lower(): v for k, v in headers.items()}.get('content-encoding', 'identity'))
                    path = root / (label + '-response.body')
                    with path.open('xb') as stream:
                        stream.write(raw[:BODY_CAP])
                    record.update(path=str(path), sha256=sha(path), bytes=path.stat().st_size)
                    result['responses'][label] = record
            after = probe_gateway_identity(pid, private)
            result['gateway_after'] = after
            result['same_owned_gateway'] = before == after
            result['passed'] = result['same_owned_gateway'] and all(row['passed'] for row in result['responses'].values())
        except Exception as error:
            result['failure'] = stack._redact(str(error))
        finally:
            save(root / 'auth-probe.json', result)
        if result['passed'] is not True:
            raise RuntimeError('Real Gateway auth/schema/body-cap probe failed; original responses retained')
        return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('preflight', 'run', 'authprobe'))
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT)
    parser.add_argument('--round', type=Path, default=ROUND)
    parser.add_argument('--revision', type=int, choices=(REVISION,), default=REVISION)
    parser.add_argument('--probe-private-config', type=Path)
    parser.add_argument('--probe-pid', type=int)
    args = parser.parse_args()
    if args.action == 'authprobe':
        if args.probe_private_config is None or args.probe_pid is None:
            parser.error('authprobe requires --probe-private-config and --probe-pid')
        result = auth_probe(args.probe_private_config, args.probe_pid)
        print(json.dumps({'scope': result['scope'], 'passed': result['passed'], 'requests': result['attempted_requests']}))
        raise SystemExit(0)
    root = validate_root(args.root)
    if args.action == 'preflight':
        with bench.dispatch_guard('preflight-' + SCOPE):
            result = preflight(validate_root(root), args.round)
    else:
        result = execute(root, args.round, args.revision)
    print(json.dumps({'scope': SCOPE, 'state': result.get('state'), 'admitted': result.get('admitted'),
                      'score_eligible': False}), flush=True)
