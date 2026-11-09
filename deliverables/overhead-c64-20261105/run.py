"""Bounded C64 ablations using the existing native runner and unchanged Gateway."""
import ast
import copy
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
sys.path.insert(0, str(BASE))
from helpers import sha, save, utc
from admission import check, LIMITS
from storage_inventory import inventory, frozen_roots
from archive_replace import LockedFile
from artifact_storage import seal
import psutil

BIND = BASE / 'continuation-20261104-01a1a6b3/candidate-b24/native_do_binding_v24_attempt2.py'
spec = importlib.util.spec_from_file_location('_inherited_b24', BIND)
inherited = importlib.util.module_from_spec(spec)
spec.loader.exec_module(inherited)
engine = inherited.module
c = engine.c
SOURCE = engine.SEAL / 'candidate-v24.json'
MIB = 1024**2
ORDER = ('D', 'F', 'F', 'D', 'F', 'min', 'min', 'F', 'F', 'legacy', 'legacy', 'F')
SCOPE = 'c64_overhead_20261105_v1'
CAMPAIGN = BASE / 'ov05'
PLAN = HERE / 'freeze.json'


def read(path):
    return json.loads(Path(path).read_text('utf-8'))


def graph(kind):
    g = c.graph()
    # Identical four HTTP primes. Profile convergence is inapplicable only when
    # the existing cache.enabled switch disables profile creation entirely.
    source = engine.prime_source()
    source = source.replace('if arm == "l3":', 'if arm == "l3" and self.template["cache"]["enabled"]:')
    source = source.replace('{"not_applicable": arm == "baseline"}',
                            '{"not_applicable": arm == "baseline" or not self.template["cache"]["enabled"]}')
    namespace = dict(g.native.__dict__)
    exec(compile(source, str(BASE / 'native_stack.py') + '::cache-disabled-prime-NA', 'exec'), namespace)
    g.native.NativeStack.prime = namespace['prime']
    prior = g.Stack

    class Stack(prior):
        def set_role(self, role):
            super().set_role(role)
            self.template['cache']['l3']['execution_core'] = 'legacy' if kind == 'legacy' else 'staged'
            if kind == 'min':
                self.template['cache']['enabled'] = False

        def start_arm(self, arm, outdir, case_id):
            # Same NativeStack launch/config producer; use a generic comparison
            # below because the historical checker pins cache.enabled=true.
            result = g.native.NativeStack.start_arm(self, arm, outdir, case_id)
            if arm == 'l3':
                binding = read(Path(outdir) / 'native/gateway-config-binding.json')
                actual = self.yaml.load(Path(binding['path']).read_text('utf-8'))
                if sha(Path(binding['path'])) != binding['sha256']:
                    raise RuntimeError('Actual configuration changed')
                if actual['cache']['enabled'] != (kind != 'min'):
                    raise RuntimeError('Cache switch mismatch')
                expected = 'legacy' if kind == 'legacy' else 'staged'
                if actual['cache']['l3']['execution_core'] != expected or actual['cache']['l3']['overlap_upstream']:
                    raise RuntimeError('Execution-core switch mismatch')
                normalized = g.acquire.normalized_config(actual, self._ports)
                save(Path(outdir) / 'configuration-verification.json', {
                    'passed': True, 'variable': kind, 'actual_config_sha256': binding['sha256'],
                    'normalized_config': normalized, 'normalized_sha256': hashlib.sha256(
                        json.dumps(normalized, sort_keys=True).encode()).hexdigest()})
            return result

    g.Stack = Stack
    return g


def verify_frozen():
    plan = read(PLAN)
    for name, digest in plan['files'].items():
        if sha(Path(name)) != digest:
            raise RuntimeError('Frozen input/source changed: ' + name)
    g = graph('F')
    identity = g.acquire.verify_identity(engine.ROOT, engine.SEAL)
    if sha(SOURCE) != plan['candidate_sha256'] or identity['diagnostic_binary']['sha256'] != plan['binary_sha256']:
        raise RuntimeError('Candidate identity changed')
    return plan, g


def prepare():
    if PLAN.exists() or CAMPAIGN.exists():
        raise RuntimeError('Never overwrite an experiment namespace')
    g = graph('F')
    identity = g.acquire.verify_identity(engine.ROOT, engine.SEAL)
    CAMPAIGN.mkdir()
    data = CAMPAIGN / 'data'
    data.mkdir()
    source = BASE / 'matrix-w8-001/data/c064'
    for name in ('requests.jsonl', 'labels.jsonl', 'workload-audit.json'):
        shutil.copyfile(source / name, data / name)
    native = read(BASE / 'matrix-timed-v5-plan.json')['native_source_sha256']
    original = read(BASE / 't-01a1a6b3/b2/protocol-c064-route-b-staged-do-v24-attempt2.json')
    paths = [Path(__file__), HERE / 'ARCHITECTURE.md', SOURCE, BIND,
             *(data / n for n in ('requests.jsonl', 'labels.jsonl', 'workload-audit.json'))]
    paths += [BASE / n for n in original['script_sha256']]
    paths += [Path(n) for n in native]
    plan = {'schema': SCOPE, 'at_utc': utc(), 'order': ORDER, 'concurrency': 64, 'workers': 8,
            'record_processors': 4, 'issue_seconds': 60, 'arm_charge_seconds': 250,
            'total_precharge_seconds': len(ORDER) * 250, 'initial_charge_seconds': g.bench.charged(),
            'protected_seconds': 14640, 'native_start_memory_bytes': 12 * 1024**3,
            'prearm_stable_memory_bytes': 16 * 1024**3, 'stable_seconds': 30,
            'active_prediction_bytes': 450 * MIB, 'closed_arm_bound_bytes': 28 * MIB,
            'report_reserve_bytes': 16 * MIB, 'candidate_sha256': sha(SOURCE),
            'binary_sha256': identity['diagnostic_binary']['sha256'],
            'single_variable': 'cache.l3.execution_core: staged -> legacy',
            'boundary_variable_group': 'cache.enabled=false; retain all essential safety/forwarding',
            'repeat_rule': 'Exactly AB/BA for each contrast; retain all; no performance-based retry',
            'statistical_rule': 'Two ordered pairs expose drift; no significance claim from n=2',
            'files': {str(p.resolve()): sha(p) for p in paths},
            'formal_pairs_added': 0, 'Mock_unmodified': True, 'MC_protected': True}
    save(PLAN, plan)
    for index, kind in enumerate(ORDER, 1):
        root = CAMPAIGN / f'a{index:02d}'
        root.mkdir()
        protocol = copy.deepcopy(original)
        protocol.update(scope=SCOPE, candidate=identity, input_file=str(data / 'requests.jsonl'),
                        labels_file=str(data / 'labels.jsonl'), input_sha256=sha(data / 'requests.jsonl'),
                        workload_sha256=sha(data / 'requests.jsonl'), labels_sha256=sha(data / 'labels.jsonl'),
                        arm_kind=kind, experiment_number=index, plan_sha256=sha(PLAN))
        protocol['script_sha256'].update({str(Path(__file__)): sha(Path(__file__))})
        save(root / 'protocol.json', protocol)
    print(json.dumps({'prepared': True, 'plan': str(PLAN), 'arms': len(ORDER)}), flush=True)


def headroom(root, path):
    available = psutil.virtual_memory().available
    save(path, {'at_utc': utc(), 'available': available, 'required': 12 * 1024**3})
    if available < 12 * 1024**3:
        raise RuntimeError('Native startup memory gate')


def preflight(root, remaining):
    plan, g = verify_frozen()
    samples = []
    start = time.monotonic()
    for index in range(7):
        available = psutil.virtual_memory().available
        samples.append({'at_utc': utc(), 'available': available})
        if available < 16 * 1024**3:
            save(root / 'stable-headroom.json', {'passed': False, 'samples': samples})
            raise RuntimeError('Stable16GiB prearm resource gate; no app intervention')
        if index < 6:
            time.sleep(5)
    save(root / 'stable-headroom.json', {'passed': True, 'samples': samples, 'seconds': time.monotonic()-start})
    conflicts = [p.info for p in psutil.process_iter(['pid', 'name'])
                 if (p.info['name'] or '').lower() in {'go.exe', 'compile.exe', 'link.exe', 'aiperf.exe'}]
    if conflicts:
        raise RuntimeError('Concurrent build/test/load: ' + repr(conflicts))
    stock = inventory(frozen_roots(BASE / 'constraints-audit.json'))
    forecast = plan['active_prediction_bytes'] + (remaining-1)*plan['closed_arm_bound_bytes'] + plan['report_reserve_bytes']
    verdict = check(logical_bytes=stock['logical_bytes'], allocated_bytes=stock['allocated_bytes'],
                    projected_bytes=forecast, available_memory_bytes=psutil.virtual_memory().available,
                    free_disk_bytes=psutil.disk_usage(BASE.anchor).free, charged_seconds=g.bench.charged(),
                    reserved_seconds=remaining*250+14640, candidate_slots_consumed=2, candidate_slot=3)
    verdict.update(at_utc=utc(), inventory=stock, forecast_bytes=forecast, remaining=remaining,
                   charge=g.bench.charged(), protected_seconds=14640)
    save(root / 'admission.json', verdict)
    if stock['errors'] or not verdict['admitted'] or psutil.virtual_memory().available < 16*1024**3:
        raise RuntimeError('Fresh resource/budget admission denied: ' + repr(verdict['failures']))
    return g


def archive_own_closed(root, stackbase):
    closed = read(stackbase / 'role-closed.json')
    if not closed['closed'] or closed.get('surviving_owned_pids') or closed.get('error'):
        raise RuntimeError('No exact owned producer closure')
    for process in closed['processes']:
        try:
            p = psutil.Process(process['pid'])
            if abs(p.create_time()-process['create_time']) < .001 and p.is_running():
                raise RuntimeError('Producer remains alive')
        except psutil.NoSuchProcess:
            pass
    storage = stackbase / 'dependencies/qdrant-storage'
    storage.resolve().relative_to(root.resolve())
    entries = []
    for path in sorted(storage.rglob('*')):
        if not path.is_file():
            continue
        target = path.with_name(path.name + '.gz')
        if target.exists():
            raise RuntimeError('Never overwrite archived evidence')
        with LockedFile(path, delete=True) as locked:
            source_sha = hashlib.file_digest(locked.stream, 'sha256').hexdigest()
            locked.stream.seek(0)
            with target.open('xb') as f, gzip.GzipFile(fileobj=f, mode='wb', compresslevel=6, mtime=0) as z:
                shutil.copyfileobj(locked.stream, z, 1024**2)
            with gzip.open(target, 'rb') as decoded:
                decoded_sha = hashlib.file_digest(decoded, 'sha256').hexdigest()
            if decoded_sha != source_sha:
                raise RuntimeError('Archive roundtrip mismatch')
            entry = {'source': str(path), 'source_sha256': source_sha, 'bytes': path.stat().st_size,
                     'archive': str(target), 'archive_sha256': sha(target), 'archive_bytes': target.stat().st_size}
            entries.append(entry)
            save(root / 'restore-map.json', {'scope': 'only_this_new_arm_closed_Qdrant_storage', 'entries': entries})
            locked.mark_delete()
    return entries


def execute_one(index):
    kind = ORDER[index-1]
    root = CAMPAIGN / f'a{index:02d}'
    if (root / 'dispatch.json').exists():
        raise RuntimeError('Activated arms are never retried in place')
    plan, guard_graph = verify_frozen()
    with guard_graph.bench.dispatch_guard(SCOPE):
        preflight(root, len(ORDER)-index+1)
        g = graph(kind)
        g.acquire.verify_identity(engine.ROOT, engine.SEAL)
        g.bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION', phase=SCOPE, path=str(root), tier=64,
                      arm=kind, charged_seconds=250, charged_total_seconds=g.bench.charged()+250,
                      rule='60s native +120grace within240outer +10; retain failures; protected14640 unchanged')
        save(root / 'dispatch.json', {'at_utc': utc(), 'index': index, 'kind': kind, 'pid': os.getpid(), 'freeze': sha(PLAN)})
        stack = None
        state = {'state': 'preparing', 'kind': kind, 'index': index}
        try:
            stack_root = root / 'c064'
            stack_root.mkdir()
            stack = g.Stack(stack_root, capacity=1024, base_name='nc' if kind=='D' else 'nt', owner_root=root)
            stack.start_dependencies()
            runner = c.local_runner(root, 64)
            runner._NATIVE_START_HEADROOM = headroom
            role = 'direct' if kind == 'D' else 'gateway'
            runner.run_arm(stack, root, role, CAMPAIGN / 'data/requests.jsonl', state, pilot=True)
            stackbase = stack.base
            g.acquire.close_role_stack(stack, role)
            stack = None
            batch = root / f'batches/c064-{role}'
            g.bench.final_resources(batch)
            g.acquire.final_role_resources(batch, stackbase)
            seal(batch)
            from matrix_timed_verify_v5 import verify
            result = verify(batch, CAMPAIGN / 'data/labels.jsonl', cap=6000, concurrency=64,
                            arm='baseline' if kind=='D' else 'l3', protocol=root / 'protocol.json')
            save(batch / 'matrix-integrity-verification.json', result)
            if not result['passed']:
                raise RuntimeError('Whole population integrity: ' + repr(result.get('issues')))
            closure = c.parent_gate.native_parent_closure(batch)
            save(batch / 'native-observer-parent-closure.json', closure)
            from record_end_observation_gate_v2 import verify as marker_verify
            marker = marker_verify(batch / 'artifacts/native-record-end-v1', result['expected_UUID_start'], expected_count=result['issued_count'])
            save(batch / 'record-end-observation-verification.json', marker)
            c.parent_gate.bind_parent_closure_to_gate(closure, marker)
            if not marker['passed']:
                raise RuntimeError('Native marker integrity')
            save(batch / 'native-processor-ownership-verification.json', c.processor_links(batch, result, marker))
            physical = engine.cost.verify(batch, result, role)
            save(batch / 'backend-cost-verification.json', physical)
            if not physical.get('passed') or not physical.get('count_complete'):
                raise RuntimeError('Backend work integrity')
            archive_own_closed(root, stackbase)
            actual = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
            if actual > plan['closed_arm_bound_bytes']:
                raise RuntimeError('Closed storage forecast exceeded; stop next arm')
            state.update(state='complete', issued=result['issued_count'], closed_bytes=actual, finished=utc())
            save(root / 'result.json', state)
            print(json.dumps(state), flush=True)
        except BaseException as error:
            state.update(state='failed', failure=repr(error), traceback=traceback.format_exc())
            save(root / 'result.json', state)
            raise
        finally:
            if stack is not None:
                g.acquire.close_role_stack(stack, 'failed-owned-arm')
            g.bench.event(event='PHASE_CLOSED', phase=SCOPE, path=str(root), state=state['state'], failure=state.get('failure'))


if __name__ == '__main__':
    if sys.argv[1] == 'prepare':
        prepare()
    else:
        execute_one(int(sys.argv[1]))
