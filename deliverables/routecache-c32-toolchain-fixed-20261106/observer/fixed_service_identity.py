"""C32 passive service and imported observer identity; no dispatch changes."""
import functools
import gzip
import hashlib
import importlib.abc
import importlib.machinery
import json
import math
import os
from pathlib import Path
import sys
import time

ENV = 'ROUTECACHE_C30_SERVICE_IDENTITY_ROOT'
CHAIN = 'ROUTECACHE_C30_SERVICE_IDENTITY_CHAIN'
TARGET = 'aiperf.common.base_service'
MAX_LINE = 4096
MAX_FILES = 64
_installed = None


def _text(path):
    with Path(path).open('rb') as stream:
        compressed = stream.read(2) == b'\x1f\x8b'
    opener = gzip.open if compressed else open
    with opener(path, 'rt', encoding='utf-8-sig') as stream:
        return stream.read()


def _binary(path):
    with Path(path).open('rb') as stream:
        compressed = stream.read(2) == b'\x1f\x8b'
    return gzip.open(path, 'rb') if compressed else open(path, 'rb')


def verify_sidecars(batch, starts, rawmap):
    """Require closed bounded outputs and exact original UUID/start/session join."""
    from rc_native_end_observer import observer as source
    directory=Path(batch)/'artifacts/native-record-end-v1'
    issues=[];seen=set();events=[];statuses=[];by_pid={};gamma=0
    expected_identity=source.observer_identity()
    try:
        source.reject_reparse(directory)
        registry_path=directory/'registry.json'
        source.reject_reparse(registry_path)
        registry_text=_text(registry_path)
        if len(registry_text.encode('ascii'))>source.MAX_STATUS:
            raise ValueError('registry_byte_cap')
        registry=json.loads(registry_text)
        writers=registry['writers']
        key=lambda item:(item['pid'],str(item['create_time']))
        if registry.get('schema')!='native_end_registry_v1' or registry.get('valid') is not True or len(writers)!=2 or len({key(w) for w in writers})!=2:
            raise ValueError('registry_writer_population')
        expected_files={'registry.json','registry.lock'}
        for writer in writers:
            pid=writer['pid']
            row_path=directory/f'native-end-{pid}.jsonl'
            candidates=[p for p in (row_path,row_path.with_name(row_path.name+'.gz')) if p.exists()]
            if len(candidates)!=1:
                raise ValueError('missing_or_duplicate_row_archive')
            row_path=candidates[0]
            status_path=directory/f'native-end-{pid}.status.json'
            expected_files.update((row_path.name,status_path.name))
            source.reject_reparse(row_path);source.reject_reparse(status_path)
            text=_text(status_path)
            if len(text.encode('ascii'))>source.MAX_STATUS:
                raise ValueError('status_byte_cap')
            status=json.loads(text);statuses.append(status)
            if key(status)!=key(writer) or status.get('schema')!='native_end_status_v1':
                raise ValueError('status_writer_identity')
            if status.get('closed') is not True or status.get('accepted') is not True or status.get('errors')!=[]:
                raise ValueError('writer_not_closed_accepted')
            expected_caps={k:v for k,v in expected_identity['caps'].items() if k!='status_bytes'}
            if status.get('caps')!=expected_caps or status.get('observer_identity')!=expected_identity:
                raise ValueError('status_observer_source_or_config_identity')
            if status.get('python_executable')!=os.path.realpath(sys.executable):
                raise ValueError('status_python_executable_identity')
            count=0;byte_count=0
            with _binary(row_path) as stream:
                for line in stream:
                    count+=1;byte_count+=len(line)
                    if len(line)>source.MAX_LINE or not line.endswith(b'\n'):
                        raise ValueError('row_line_cap_or_unclosed_line')
                    if count>source.MAX_RECORDS or byte_count>source.MAX_BYTES:
                        raise ValueError('row_record_or_byte_cap')
                    row=json.loads(line)
                    uuid=row.get('client_uuid')
                    if uuid not in starts or uuid in seen or row.get('request_client_uuid')!=uuid or row.get('session_id')!=rawmap.get(uuid):
                        raise ValueError('UUID_duplicate_unplanned_or_session_mismatch')
                    seen.add(uuid)
                    if (row.get('complete_native_SSE_marker') is not True or row.get('reasons')!=[] or
                        row.get('status')!=200 or row.get('error_present') is not False or row.get('cancelled') is not False or
                        row.get('raw_end_field_state')!='positive_int' or row.get('start_perf_ns')!=starts[uuid]):
                        raise ValueError('incomplete_or_wrong_native_row')
                    times=[row.get(k) for k in ('start_perf_ns','last_content_perf_ns','last_message_perf_ns','consumer_sse_loop_finished_perf_ns')]
                    if any(type(t) is not int or not 0<t<2**63 for t in times) or times!=sorted(times):
                        raise ValueError('invalid_native_time_order')
                    events.extend(((times[0],1),(times[-1],-1)));gamma+=times[-1]-times[1]
            if count!=status.get('records_seen') or count!=status.get('records_written') or byte_count!=status.get('bytes_written'):
                raise ValueError('status_row_count_or_byte_count_mismatch')
            by_pid[str(pid)]={'records':count,'bytes':byte_count,'closed':True,'accepted':True}
        if {p.name for p in directory.iterdir()}!=expected_files:
            raise ValueError('unregistered_or_missing_sidecar_file')
        if seen!=set(starts) or set(starts)!=set(rawmap):
            raise ValueError('whole_native_UUID_set_mismatch')
    except Exception as exc:
        issues.append(str(exc))
    active=0;peak=0
    for _,delta in sorted(events):
        active+=delta;peak=max(peak,active)
    return {'schema':'fixed_C32_sidecar_verification_v1','passed':not issues,'issues':issues,
        'native_expected_requests':len(starts),'sidecar_unique_requests':len(seen),'missing_requests':len(set(starts)-seen),
        'writers':by_pid,'statuses':statuses,'observer_identity':expected_identity,
        'actual_concurrency_peak':peak if not issues else 'UNKNOWN',
        'sum_end_minus_last_content_ns':gamma if not issues else None,
        'timing_scope':source.TIMING_SCOPE,'no_reconstructed_end_markers':True}


def bindenv(batch, original):
    """Chain the existing gzip/phase sitecustomize before this identity hook."""
    batch = Path(batch)
    if not batch.is_absolute():
        raise ValueError('Identity batch must be absolute')
    shim = Path(__file__).resolve().parent / 'identity_shim'
    env = dict(original)
    candidates = [Path(p) / 'sitecustomize.py' for p in env.get('PYTHONPATH', '').split(os.pathsep) if p]
    candidates = [p for p in candidates if p.is_file() and p.parent.name != 'identity_shim']
    if not candidates:
        raise ValueError('Existing artifact/phase sitecustomize chain unavailable')
    root = batch / 'artifacts/native-service-identity-v1'
    root.mkdir(parents=True, exist_ok=True)
    if root.is_symlink() or getattr(root.stat(), 'st_file_attributes', 0) & 1024:
        raise ValueError('Reparse identity directory')
    env[ENV] = str(root.resolve())
    env[CHAIN] = str(candidates[0].resolve())
    env['PYTHONPATH'] = str(shim) + os.pathsep + env.get('PYTHONPATH', '')
    return env


def error_witness(root, reason):
    # Fixed reason labels avoid retaining constructor arguments or secrets.
    try:
        path = Path(root) / f'error-{os.getpid()}.json'
        with path.open('x', encoding='ascii') as stream:
            json.dump({'valid': False, 'pid': os.getpid(), 'reason': reason}, stream)
    except BaseException:
        pass  # Missing required identities still fail the parent gate.


def patch(module, root):
    base = module.BaseService
    if getattr(base.__init__, '_rc_c30_identity', False):
        return
    original = base.__init__
    source_hash = hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()

    @functools.wraps(original)
    def observed(instance, *args, **kwargs):
        result = original(instance, *args, **kwargs)
        # Observe only after successful original construction. An original
        # exception propagates untouched; neither args nor kwargs are retained.
        try:
            sid = instance.service_id
            stype = str(instance.service_type)
            pid = instance._process.pid
            created = instance._create_time
            if not isinstance(sid, str) or not 0 < len(sid) <= 128 or not sid.isprintable():
                raise ValueError('invalid service identity')
            if not isinstance(stype, str) or not 0 < len(stype) <= 64 or not stype.isprintable():
                raise ValueError('invalid service type')
            if type(pid) is not int or pid != os.getpid() or not isinstance(created, (int, float)) or not math.isfinite(created) or created <= 0:
                raise ValueError('invalid process identity')
            row = {'schema': 'c30_native_service_identity_v1', 'service_id': sid, 'service_type': stype,
                   'pid': pid, 'create_time': created, 'observed_unix_ns': time.time_ns(),
                   'source': 'BaseService.__init__:after_original_return', 'base_service_sha256': source_hash}
            from rc_native_end_observer.observer import observer_identity
            row['observer_identity'] = observer_identity()
            row['python_executable'] = os.path.realpath(sys.executable)
            data = (json.dumps(row, ensure_ascii=True, separators=(',', ':')) + '\n').encode('ascii')
            if len(data) > MAX_LINE:
                raise ValueError('identity line cap')
            # One current service per native process. Duplicate construction is
            # evidence of unsupported layout; never overwrite the first row.
            with (Path(root) / f'service-{pid}.json').open('xb') as stream:
                stream.write(data)
        except BaseException:
            error_witness(root, 'identity_write_or_validation_failure')
        return result

    observed._rc_c30_identity = True
    base.__init__ = observed


class IdentityLoader(importlib.abc.Loader):
    def __init__(self, original, root):
        self.original, self.root = original, root

    def create_module(self, spec):
        method = getattr(self.original, 'create_module', None)
        return method(spec) if method else None

    def exec_module(self, module):
        self.original.exec_module(module)
        try:
            patch(module, self.root)
        except BaseException:
            error_witness(self.root, 'identity_hook_install_failure')


class IdentityFinder(importlib.abc.MetaPathFinder):
    def __init__(self, root):
        self.root = root

    def find_spec(self, fullname, path=None, target=None):
        if fullname != TARGET:
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        if spec is None or spec.loader is None:
            error_witness(self.root, 'identity_target_loader_missing')
            return None
        spec.loader = IdentityLoader(spec.loader, self.root)
        return spec


def install(root):
    global _installed
    if _installed is not None:
        if _installed != str(Path(root).resolve()):
            raise ValueError('Identity hook root changed')
        return
    directory = Path(root)
    if not directory.is_absolute() or not directory.is_dir() or directory.is_symlink():
        raise ValueError('Identity root must be existing absolute owned directory')
    _installed = str(directory.resolve())
    if TARGET in sys.modules:
        patch(sys.modules[TARGET], directory)
    else:
        sys.meta_path.insert(0, IdentityFinder(directory))


def verify(batch, worker_ids, workers=4, record_processors=2):
    """Join self identities to sampled PID+creation and existing RP registry."""
    batch = Path(batch)
    root = batch / 'artifacts/native-service-identity-v1'
    worker_ids = set(worker_ids)
    issues, rows = [], []
    paths = sorted(root.glob('*.json'))
    if not root.is_dir() or not paths or len(paths) > MAX_FILES:
        issues.append('missing_or_excess_identity_files')
    for path in paths:
        try:
            if path.stat().st_size > MAX_LINE or path.is_symlink():
                raise ValueError('invalid identity file')
            row = json.loads(_text(path))
            if row.get('schema') != 'c30_native_service_identity_v1':
                issues.append('identity_error_or_invalid_schema:' + path.name)
            else:
                if (type(row.get('pid')) is not int or not isinstance(row.get('create_time'), (int, float))
                        or not math.isfinite(row['create_time']) or row['create_time'] <= 0
                        or not isinstance(row.get('service_id'), str) or not row['service_id']
                        or not isinstance(row.get('base_service_sha256'), str)
                        or len(row['base_service_sha256']) != 64):
                    raise ValueError('invalid self identity')
                rows.append(row)
        except Exception:
            issues.append('unreadable_identity:' + path.name)
    key = lambda row: (row['pid'], str(row['create_time']))
    actual_workers = [r for r in rows if r['service_type'] == 'worker']
    actual_rp = [r for r in rows if r['service_type'] == 'record_processor']
    if workers != 4 or record_processors != 2:
        issues.append('only_C30_w4_RP2_authorized')
    if len(actual_workers) != workers or len({key(r) for r in actual_workers}) != workers:
        issues.append('worker_PID_creation_population_mismatch')
    if {r['service_id'] for r in actual_workers} != worker_ids or len(worker_ids) != workers:
        issues.append('worker_ids_do_not_match_native_records')
    if len(actual_rp) != record_processors or len({key(r) for r in actual_rp}) != record_processors:
        issues.append('record_processor_PID_creation_population_mismatch')
    if len({key(r) for r in actual_workers + actual_rp}) != workers + record_processors:
        issues.append('worker_and_processor_process_identities_overlap')
    if len({r['base_service_sha256'] for r in rows}) != 1:
        issues.append('base_service_source_identity_inconsistent')
    from rc_native_end_observer.observer import observer_identity
    expected_observer = observer_identity()
    for row in rows:
        if row.get('observer_identity') != expected_observer:
            issues.append('actual_child_observer_identity_mismatch:'+str(row.get('pid')))
        if row.get('python_executable') != os.path.realpath(sys.executable):
            issues.append('actual_child_python_executable_mismatch:'+str(row.get('pid')))
    try:
        registry = json.loads(_text(batch / 'artifacts/native-record-end-v1/registry.json'))
        if registry.get('valid') is not True or {key(r) for r in actual_rp} != {key(r) for r in registry['writers']}:
            issues.append('record_processor_registry_identity_mismatch')
    except Exception:
        issues.append('record_processor_registry_unavailable')
    try:
        sampled = {key(p) for line in _text(batch / 'resources.jsonl').splitlines()
                   for p in json.loads(line)['processes']}
        if not {key(r) for r in actual_workers + actual_rp}.issubset(sampled):
            issues.append('service_identity_missing_from_owned_resource_samples')
    except Exception:
        issues.append('owned_resource_samples_unavailable')
    return {'schema': 'c30_native_layout_verification_v1', 'passed': not issues, 'issues': issues,
            'worker_count': len(actual_workers), 'record_processor_count': len(actual_rp),
            'actual_worker_pids_with_creation': actual_workers, 'actual_record_processor_pids_with_creation': actual_rp,
            'native_record_worker_ids': sorted(worker_ids),
            'scope': 'passive_same_observer_both_arms;no_generator_dispatch_metrics_or_log_level_change'}
