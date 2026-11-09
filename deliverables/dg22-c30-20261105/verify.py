"""C30/w4/RP2 whole-population/marker/work gates; old files stay immutable."""
from pathlib import Path
import copy
import gzip
import inspect
import json
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
GATE = None
PARENT = None
WORKER_WITNESS = None


def once(source, before, after):
    if source.count(before) != 1:
        raise RuntimeError('Pinned C30 adaptation drift: '+before[:100])
    return source.replace(before, after)


def configure(parent):
    global GATE, PARENT
    PARENT = parent
    import matrix_timed_verify_v5 as whole
    import matrix_timed_verify_v2 as prior
    def worker_source():
        source = inspect.getsource(prior.verify)
        source = once(source, 'str(min(concurrency,16))', "'4'")
        source = once(source, "('--record-processors','4')", "('--record-processors','2')")
        source = once(source, "label.get('cohort')!=('NEW' if i%2==0 else 'REPEAT')",
                       "label.get('cohort') not in ('NEW','REPEAT')")
        return source
    source = whole.adapted_source()
    source = once(source, 'or concurrency not in (64,) or arm', 'or concurrency not in (30,) or arm')
    source = once(source, "source.replace(anchor, 'concurrency not in (1,2,4,8,16,32,64)')",
                   "source.replace(anchor, 'concurrency not in (30,)')")
    GATE = types.ModuleType('_DG22_C30_w4_RP2_whole')
    GATE.__file__ = str(HERE/'verify.py')
    GATE._WORKER_SOURCE = worker_source
    exec(compile(source, __file__+'::full-C30-w4-RP2', 'exec'), GATE.__dict__)
    # The prior module's strict source and gateway observations already carry
    # the exact disabled-cache contract, installed by the retained adapter.
    v3_source = once(parent.v3.source, "armroot/'c064/nt'", "armroot/'c030/nt'")
    namespace = dict(parent.v3.namespace)
    namespace['__file__'] = str(HERE/'verify.py')
    exec(compile(v3_source, __file__+'::same-dual-v3-C30-path', 'exec'), namespace)
    parent.cost._ACTUAL_DUAL = namespace['validate_evidence']
    marker_source = (BASE/'record_end_observation_gate_v2.py').read_text('utf-8')
    # Producer status retains its frozen per-observer maximum writer cap4.
    # That capacity is not the effective RP layout: marker_verify below demands
    # exactly2 actual registry writers and validates their original cap metadata.
    marker = types.ModuleType('_DG22_C30_marker_RP2')
    marker.__file__ = str(BASE/'record_end_observation_gate_v2.py')
    exec(compile(marker_source, __file__+'::same-marker-two-writers', 'exec'), marker.__dict__)
    globals()['_marker'] = marker
    globals()['validate_dual_v3'] = namespace['validate_evidence']
    globals()['adapted_worker_source'] = worker_source


def validate_cli_values(argv):
    for flag, value in (('--concurrency','30'),('--workers-max','4'),('--record-processors','2'),
                        ('--benchmark-duration','60'),('--benchmark-grace-period','120'),('--request-count','6000')):
        if argv.count(flag) != 1 or argv[argv.index(flag)+1] != value:
            raise ValueError('C30/w4/RP2 CLI mismatch: '+flag)
    return True


def validate_window_values(window):
    expected = {'case':'c030-gateway','scope':'native_C30_w4_RP2_DG22_ABBA_v1',
                'concurrency':30,'workers':4,'record_processors':2,'planned_requests':6000}
    if any(window.get(key) != value for key,value in expected.items()):
        raise ValueError('C30/4/2 window marker or scope mismatch')
    return True


def verify(batch, labels_path, *, cap=6000, concurrency=30, arm='l3', protocol=None):
    if type(concurrency) is not int or concurrency != 30 or cap != 6000 or arm != 'l3':
        raise ValueError('Only C30/w4/RP2 cache-disabled gateway arms')
    batch = Path(batch)
    if batch.name != 'c030-gateway':
        raise ValueError('Only C30 batch directory')
    launch = json.loads((batch/'launch.json').read_text('utf-8'))
    validate_cli_values(launch['argv'])
    window = json.loads((batch/'window.json').read_text('utf-8'))
    validate_window_values(window)
    return GATE.verify(batch, labels_path, cap=cap, concurrency=concurrency, arm=arm, protocol=protocol)


def marker_verify(path, expected, expected_count):
    registry = json.loads((Path(path)/'registry.json').read_text('utf-8'))
    if len(registry.get('writers', [])) != 2:
        raise ValueError('Exactly two real record processor writers required')
    result = _marker.verify(path, expected, expected_count=expected_count)
    if result.get('observed_read_marker_concurrency', {}).get('peak') != 30:
        raise ValueError('Actual native peak30 not proved; stop plan without changing client layout')
    return result


def native_parent_closure(batch):
    registry = json.loads((Path(batch)/'artifacts/native-record-end-v1/registry.json').read_text('utf-8'))
    if len(registry.get('writers', [])) != 2:
        raise ValueError('Native RP2 process closure population mismatch')
    return PARENT.run.c.parent_gate.native_parent_closure(batch)


def layout(batch, integrity, marker):
    batch = Path(batch)
    validate_cli_values(json.loads((batch/'launch.json').read_text('utf-8'))['argv'])
    from matrix_timed_verify_v1 import rows
    workers = set()
    for record in rows(batch/'artifacts/profile_export_raw.jsonl'):
        worker = (record.get('metadata') or {}).get('worker_id')
        if not isinstance(worker, str) or not worker:
            raise ValueError('Native raw worker identity missing')
        workers.add(worker)
    registry = json.loads((batch/'artifacts/native-record-end-v1/registry.json').read_text('utf-8'))
    writers = registry['writers']
    if len(workers) != 4 or len(writers) != 2:
        raise ValueError('Effective native worker/RP identities differ from4/2')
    result = {'passed': True, 'concurrency':30, 'workers':4, 'record_processors':2,
              'actual_worker_service_ids':sorted(workers), 'actual_record_processor_identities':writers,
              'actual_worker_pids_with_creation':None,
              'worker_pid_mapping':'UNKNOWN until independent process/service witness is supplied',
              'actual_peak':marker['observed_read_marker_concurrency']['peak'],
              'scope':'Actual raw worker service IDs and registry writer process identities; do not conflate them.'}
    if WORKER_WITNESS is not None:
        result.update(WORKER_WITNESS(batch, workers))
    # The dedicated witness hook must explicitly establish real worker PIDs.
    if result.get('actual_worker_pids_with_creation') is None:
        result['passed'] = False
    (batch/'layout-verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n','utf-8')
    if not result['passed']:
        raise ValueError('Worker process identity evidence UNKNOWN; retain first arm and stop')
    return result
