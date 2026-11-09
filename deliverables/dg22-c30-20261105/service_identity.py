"""C30-only passive service identity sidecar; no dispatch/metric changes."""
import functools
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
MAX_LINE = 2048
MAX_FILES = 64
_installed = None


def bindenv(batch, original):
    """Chain the existing gzip/phase sitecustomize before this identity hook."""
    batch = Path(batch)
    if not batch.is_absolute():
        raise ValueError('Identity batch must be absolute')
    shim = Path(__file__).resolve().parent / 'identity_shim'
    env = dict(original)
    candidates = [Path(p) / 'sitecustomize.py' for p in env.get('PYTHONPATH', '').split(os.pathsep) if p]
    candidates = [p for p in candidates if p.is_file() and p.parent.resolve() != shim]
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
            row = json.loads(path.read_text('ascii'))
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
    try:
        registry = json.loads((batch / 'artifacts/native-record-end-v1/registry.json').read_text('ascii'))
        if registry.get('valid') is not True or {key(r) for r in actual_rp} != {key(r) for r in registry['writers']}:
            issues.append('record_processor_registry_identity_mismatch')
    except Exception:
        issues.append('record_processor_registry_unavailable')
    try:
        sampled = {key(p) for line in (batch / 'resources.jsonl').read_text('utf-8').splitlines()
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
