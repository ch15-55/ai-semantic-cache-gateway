"""Pinned DG22 ABBA adapter. Import/check do not activate services or load.

Root supplies frozen runtime/source/admission receipts before prepare. Native
execution retains the existing dispatch owner, full inventory, MC/budget and
resource gates. A postprocessing failure is never a reason to replay traffic.
"""
import copy
import gzip
import importlib.util
import json
from pathlib import Path
import shutil
import sys
import time
import types

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
FOLLOWUP = HERE.parent
BASE = FOLLOWUP.parent
OLD = BASE/'scheduler-c64-20261105-infra2'
CAMPAIGN = BASE/'dg22n'
ORDER = ('B24', 'DG22', 'DG22', 'B24')
CONFIG = {'enabled': True, 'fit_window_ms': 10000, 'calibration_end_ms': 20000,
          'occupancy_band_width': 4, 'minimum_fit_samples': 8, 'minimum_calibration_samples': 8,
          'maximum_sample_age_ms': 60000, 'prompt_bounds': [128, 512, 2048, 8192],
          'output_bounds': [128, 256, 1024], 'error_quantile': .95,
          'tradeoff_ms_per_d_ms': 22.2, 'initialization_requests': 4}


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


parent = load('_dg22_retained_infra2', OLD/'run.py')
prior = parent.prior
run = parent.run
run.HERE = HERE
run.CAMPAIGN = CAMPAIGN
run.PLAN = HERE/'plan.json'
run.ORDER = ORDER
run.SCOPE = 'native_C64_S1_DG22_disabled_ABBA_v1'
prior.RUNTIME = HERE/'candidate-runtime.json'
prior.SOURCE_SEAL = HERE/'source-candidate.json'
original_graph = run.graph
original_normalized = prior.normalized


def normalized(config, ports):
    value = copy.deepcopy(config)
    value['routing'].pop('decode_guard', None)
    return original_normalized(value, ports)


prior.normalized = normalized
v3 = load('_dg22_pinned_quiescence_v3', OLD/'quiescence-validator-v3.py')
gates = prior.gates
cost_source = gates.cost_source
start = cost_source.index("    qpath=bind(batch/'backend-quiescence.json')")
stop = cost_source.index('    value=analyze(', start)
cost_source = cost_source[:start]+"    actual_dual=_ACTUAL_DUAL(batch,bind)\n    quiescent=actual_dual['passed']\n"+cost_source[stop:]
cost_source = prior.once(cost_source, "    value['source_sha256']=sources",
                         "    value['actual_dual_quiescence_v2']=actual_dual\n    value['source_sha256']=sources")
cost = types.ModuleType('_dg22_disabled_dual_cost_v3')
cost.__file__ = gates.cost.__file__
cost._READ_DUAL = gates.prior.read_dual
cost._ACTUAL_DUAL = v3.validate_evidence
exec(compile(cost_source, __file__+'::unchanged-cost-actual-dual-v3', 'exec'), cost.__dict__)
# Preserve the outer two-node node/count checks and disabled-cache role mapping.
gates._dual_cost_verify = cost.verify


def admission():
    value = run.read(HERE/'native-admission.json')
    for key in ('root_admitted', 'online_tests_passed', 'only_routing_difference'):
        if value.get(key) is not True:
            raise RuntimeError('Root has not admitted frozen integration: '+key)
    assert value['source_seal_sha256'] == run.sha(prior.SOURCE_SEAL)
    assert value['runtime_sha256'] == run.sha(prior.RUNTIME)
    return value


def graph(kind):
    if kind not in ORDER:
        raise ValueError('Unregistered candidate')
    g = original_graph(kind)
    old_stack = g.Stack

    class Stack(old_stack):
        def set_role(self, role):
            super().set_role(role)
            # B24 has strict YAML decoding. This is the only normalized config
            # difference; B24's frozen binary is never rebuilt or replaced.
            if kind == 'B24':
                self.template['routing'].pop('decode_guard', None)
            else:
                self.template['routing']['decode_guard'] = copy.deepcopy(CONFIG)

        def prime(self, arm):
            value = super().prime(arm)
            native = Path(self._arm['directory'])
            sources = [run.read(native/'prime'/f'source-{i:02d}.json') for i in range(1, 5)]
            if value.get('source_requests') != 4 or value.get('success') is not True:
                raise RuntimeError('Initialization is not exactly four successful requests')
            if any(r['status'] != 200 or r['sse_done'] is not True for r in sources):
                raise RuntimeError('Initialization status or stream completeness failed')
            rows = []
            deadline = time.monotonic()+2
            while time.monotonic() < deadline:
                path = native/'gateway.stdout.log'
                if path.exists():
                    rows = []
                    for line in path.read_text('utf-8', errors='replace').splitlines():
                        try:
                            r = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if r.get('msg') == 'request':
                            rows.append(r)
                if len(rows) >= 4:
                    break
                time.sleep(.1)
            if len(rows) != 4:
                raise RuntimeError('Cannot prove four initialization access records before native load')
            for r in rows:
                if (r.get('status') != 200 or r.get('backend_generation_complete') is not True or
                        len(r.get('gateway_dispatch_attempts_elapsed_ms', [])) != 1 or
                        len(r.get('route_decision_evidence', [])) != 1):
                    raise RuntimeError('Initialization failed, retried or had ambiguous dispatch')
                if kind != 'B24' and not isinstance(r.get('decode_guard_decision'), dict):
                    raise RuntimeError('Candidate initialization guard context missing')
            if kind != 'B24':
                contexts = [r['decode_guard_decision'] for r in rows]
                if ([r.get('sequence') for r in contexts] != [1, 2, 3, 4] or
                        any(r.get('warmup') is not True or r.get('phase') != 'initialization' for r in contexts)):
                    raise RuntimeError('Candidate did not exclude exactly the first four initialization Picks')
            run.save(native/'prime/strict-initialization.json', {'passed': True, 'requests': 4,
                     'single_dispatch_each': True, 'request_ids': [r['request_id'] for r in rows],
                     'actual_node_distribution': {node: sum(r['backend_id'] == node for r in rows)
                                                  for node in ('mock-a', 'mock-b')},
                     'guard_contexts': [r.get('decode_guard_decision') for r in rows],
                     'clock': 'Candidate anchors its phase on the next Pick; not log-flush time'})
            return value

    g.Stack = Stack
    return g


run.graph = graph


def verify_frozen():
    admission()
    plan = run.read(run.PLAN)
    for path, digest in plan['files'].items():
        if run.sha(Path(path)) != digest:
            raise RuntimeError('Frozen artifact changed: '+path)
    prior.runtime()
    source = run.read(prior.SOURCE_SEAL)
    for path, digest in source['candidate_source_files'].items():
        if run.sha(Path(source['source_root'])/path) != digest:
            raise RuntimeError('Candidate source changed after build: '+path)
    env = run.read(OLD/'clock-environment-v3.json')
    for clock in ('monotonic', 'time'):
        now = time.get_clock_info(clock)
        old = env['clock_info'][clock]
        if now.implementation != old['implementation'] or now.resolution != old['resolution']:
            raise RuntimeError('Pinned v3 clock environment changed; no unregistered tolerance')
    return plan, graph('B24')


run.verify_frozen = verify_frozen


def prepare():
    admission()
    if run.PLAN.exists() or CAMPAIGN.exists():
        raise FileExistsError('Never replace a campaign or prepared plan')
    identity = prior.runtime()
    source = run.read(prior.SOURCE_SEAL)
    assert identity['control'] == run.read(OLD/'source-candidate.json')['runtime']['control']
    assert source['validation']['build_all_exit_code'] == 0
    assert source['validation']['go_test_all_exit_code'] == 0
    old = run.read(OLD/'plan.json')
    initial = graph('B24').bench.charged()
    if initial+1000+14640 > 86400:
        raise RuntimeError('ABBA cannot reserve1000 without protected budget')
    CAMPAIGN.mkdir()
    shutil.copytree(BASE/'sc64i2/data', CAMPAIGN/'data')
    for name in ('requests.jsonl', 'labels.jsonl', 'workload-audit.json'):
        assert run.sha(CAMPAIGN/'data'/name) == run.sha(BASE/'sc64i2/data'/name)
    plan = copy.deepcopy(old)
    plan.update(schema=run.SCOPE, at_utc=run.utc(), order=list(ORDER), campaign_root=str(CAMPAIGN),
                initial_charge_seconds=initial, total_precharge_seconds=1000, runtime=identity,
                candidate_sha256=run.sha(prior.SOURCE_SEAL), binary_sha256=identity['control']['sha256'],
                acceptance=run.read(BASE/'scheduler-c64-20261105/preregistration.json'),
                single_variable='B24 frozen routing versus S1+DG22; only routing.decode_guard config section differs',
                candidate_config=CONFIG, initialization='same four input requests; require success/no retries; candidate phase anchor fifth Pick',
                config_normalization='remove routing.decode_guard only; all other fields unchanged',
                old_infra2_plan_sha256=run.sha(OLD/'plan.json'),
                prior_failed_activation=None, prior_failed_activation_charge_seconds=0)
    run.save(HERE/'preregistration.json', plan['acceptance'])
    run.save(HERE/'source-candidate-reference.json', {'path': str(prior.SOURCE_SEAL), 'sha256': run.sha(prior.SOURCE_SEAL)})
    paths = [Path(__file__), HERE/'report.py', HERE/'evaluate.py', HERE/'test-runner.py',
             HERE/'runner-validation.json', HERE/'runner-freeze.json', HERE/'preregistration.json',
             HERE/'source-candidate-reference.json', prior.RUNTIME, prior.SOURCE_SEAL,
             HERE/'native-admission.json', FOLLOWUP/'preregistration.json', FOLLOWUP/'independent-guard-review.json',
             FOLLOWUP/'guard-screen.py', FOLLOWUP/'guard-source-freeze.json',
             FOLLOWUP/'independent-online-review.json', FOLLOWUP/'online-validation.json', FOLLOWUP/'api-validation.json',
             OLD/'run.py', BASE/'scheduler-c64-20261105/run.py', OLD/'quiescence-validator-v2.py',
             OLD/'quiescence-validator-v3.py', OLD/'clock-environment-v3.json', OLD/'report.py', OLD/'analyze.py']
    paths += [Path(identity[k]['path']) for k in ('control', 'candidate', 'mock')]
    paths += [Path(source['source_root'])/name for name in source['candidate_source_files']]
    paths += [Path(source['patch']['path'])]
    paths += [CAMPAIGN/'data'/name for name in ('requests.jsonl', 'labels.jsonl', 'workload-audit.json')]
    plan['files'].update({str(p): run.sha(p) for p in paths})
    run.save(run.PLAN, plan)
    for index, kind in enumerate(ORDER, 1):
        root = CAMPAIGN/f'a{index:02d}'
        root.mkdir()
        protocol = copy.deepcopy(run.read(BASE/f'sc64i2/a{index:02d}/protocol.json'))
        binary = identity['control' if kind == 'B24' else 'candidate']
        protocol.update(scope=run.SCOPE, arm_kind=kind, experiment_number=index, routing='dynamic',
                        input_file=str(CAMPAIGN/'data/requests.jsonl'), labels_file=str(CAMPAIGN/'data/labels.jsonl'),
                        plan_sha256=run.sha(run.PLAN), runtime_variant=kind, candidate=binary,
                        runtime_binary_sha256=binary['sha256'])
        protocol['script_sha256'].update({str(Path(__file__)): run.sha(Path(__file__))})
        run.save(root/'protocol.json', protocol)
    run.save(HERE/'budget-reservation.json', {'reserved_before_first_activation_seconds': 1000,
             'charged_before': initial, 'protected_seconds': 14640, 'prospective_charged_after': initial+1000,
             'per_activated_arm_charge': 250, 'unused_reserve_is_not_charged_load': True})
    verify_frozen()
    print(json.dumps({'prepared': True, 'campaign': str(CAMPAIGN), 'initial_charge': initial, 'reserved': 1000}))


def recover(index):
    """Full offline recovery only. Original failed receipts are preserved."""
    import msvcrt
    plan, g = verify_frozen()
    root = CAMPAIGN/f'a{index:02d}'
    batch = root/'batches/c064-gateway'
    old_failure = run.read(root/'result.json')
    assert old_failure['state'] == 'failed'
    assert run.read(batch/'window.json')['state'] == 'complete'
    out = root/'revalidation-v1'
    out.mkdir(exist_ok=False)
    with (BASE/'dispatch.global.lock').open('r+b') as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            assert run.read(BASE/'dispatch-owner.json')['state'] == 'closed'
            charge = g.bench.charged()
            result = gates.verify(batch, CAMPAIGN/'data/labels.jsonl', cap=6000, concurrency=64,
                                  arm='l3', protocol=root/'protocol.json')
            with gzip.open(out/'matrix-integrity-verification-v1.json.gz', 'wt', encoding='utf-8') as z:
                json.dump(result, z)
            assert result['passed'], result.get('issues')
            closure = run.c.parent_gate.native_parent_closure(batch)
            run.save(out/'native-observer-parent-closure-v1.json', closure)
            from record_end_observation_gate_v2 import verify as marker_verify
            marker = marker_verify(batch/'artifacts/native-record-end-v1', result['expected_UUID_start'], expected_count=result['issued_count'])
            run.c.parent_gate.bind_parent_closure_to_gate(closure, marker)
            run.save(out/'record-end-observation-verification-v1.json', marker)
            assert marker['passed']
            run.save(out/'native-processor-ownership-verification-v1.json', run.c.processor_links(batch, result, marker))
            physical = run.engine.cost.verify(batch, result, 'gateway')
            assert physical['passed'] and physical['count_complete'], physical.get('issues')
            with gzip.open(out/'backend-cost-verification-v1.json.gz', 'wt', encoding='utf-8') as z:
                json.dump(physical, z)
            for module in (g.bench, g.acquire):
                save = module.save
                module.save = lambda path, value: run.save(out/(Path(path).stem+'-revalidated-v1.json'), value)
                try:
                    if module is g.bench:
                        module.final_resources(batch)
                    else:
                        module.final_role_resources(batch, root/'c064/nt')
                finally:
                    module.save = save
            canonical = batch/'backend-cost-verification.json'
            if canonical.exists():
                assert run.read(canonical).get('passed') is True, 'Keep failed canonical evidence; manual offline adapter required'
            else:
                run.save(canonical, physical)
            run.archive_own_closed(root, root/'c064/nt')
            actual = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
            assert actual <= plan['closed_arm_bound_bytes']
            assert g.bench.charged() == charge
            receipt = {'schema': 'DG22_full_existing_arm_offline_recovery_v1', 'passed': True, 'state': 'complete',
                       'index': index, 'issued': result['issued_count'], 'original_failed_result_sha256': run.sha(root/'result.json'),
                       'new_business_requests': 0, 'new_load_charge_seconds': 0, 'charged_seconds': charge,
                       'files': {str(p): run.sha(p) for p in out.iterdir() if p.is_file()}}
            run.save(root/'revalidated-v1.json', receipt)
            print(json.dumps({'recovered': index, 'issued': result['issued_count'], 'new_load': 0}))
        except BaseException as error:
            run.save(out/'revalidation-failure.json', {'failure': repr(error), 'new_loads': 0})
            raise
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def execute(index):
    verify_frozen()
    if index > 1:
        previous = CAMPAIGN/f'a{index-1:02d}'
        recovered = previous/'revalidated-v1.json'
        complete = run.read(previous/'result.json')['state'] == 'complete'
        if not complete and not (recovered.exists() and run.read(recovered).get('passed') is True):
            raise RuntimeError('Previous arm unresolved; recover original data, never replay for reporting')
    run.execute_one(index)


if __name__ == '__main__':
    action = sys.argv[1]
    if action == 'check':
        print(json.dumps({'adapter_loaded': True, 'native_activation': False, 'order': ORDER,
                          'configured_concurrency': 64, 'workers': 8, 'record_processors': 4, 'issue_seconds': 60,
                          'clock_validator': 'retained_v3', 'candidate_config': CONFIG}))
    elif action == 'prepare':
        prepare()
    elif action == 'verify':
        plan, g = verify_frozen()
        print(json.dumps({'frozen': True, 'charged': g.bench.charged(), 'files': len(plan['files'])}))
    elif action == 'recover':
        recover(int(sys.argv[2]))
    elif action == 'activate':
        index = int(sys.argv[2])
        assert index in range(1, 5)
        execute(index)
    else:
        raise ValueError('check | prepare | verify | activate 1..4 | recover 1..4')
