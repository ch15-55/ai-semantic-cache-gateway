"""C30 infrastructure revision2; frozen business/runtime/layout remain unchanged."""
from pathlib import Path
import ast
import importlib.util
import inspect
import json
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
BASE = PARENT.parent
CAMPAIGN = BASE/'dg30v2'
SCOPE = 'native_C30_w4_RP2_DG22_ABBA_infra2_v1'


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


parent = load('_C30_infra2_frozen_parent', PARENT/'run.py')
capture = load('_C30_infra2_live_init_capture', HERE/'live_init_capture.py')
run = parent.run
parent.HERE, parent.CAMPAIGN, parent.SCOPE = HERE, CAMPAIGN, SCOPE
parent.retained.HERE, parent.retained.CAMPAIGN = HERE, CAMPAIGN
run.HERE, run.CAMPAIGN, run.SCOPE, run.PLAN = HERE, CAMPAIGN, SCOPE, HERE/'plan.json'
# Default arguments in the parent retain v1's scope value; pin the new scope
# explicitly, keeping the exact original applicable-hard-limit computation.
old_required_memory = parent.required_memory
parent.required_memory = lambda stage, scope=SCOPE: old_required_memory(stage, scope)
old_window = parent.checks.validate_window_values


def validate_window_values(window):
    if window.get('scope') != SCOPE:
        raise ValueError('C30 infrastructure2 scope mismatch')
    shadow = dict(window, scope='native_C30_w4_RP2_DG22_ABBA_v1')
    return old_window(shadow)


parent.checks.validate_window_values = validate_window_values


def admission():
    value = run.read(HERE/'native-admission.json')
    if any(value.get(k) is not True for k in ('root_admitted','online_tests_passed','only_routing_difference')):
        raise RuntimeError('Fresh infrastructure2 admission absent')
    for key, expected in {'scope':SCOPE,'concurrency':30,'workers':4,'record_processors':2,'issue_seconds':60}.items():
        if value.get(key) != expected:
            raise RuntimeError('Infrastructure2 layout/admission mismatch: '+key)
    assert value['source_seal_sha256'] == run.sha(PARENT/'source-candidate.json')
    assert value['runtime_sha256'] == run.sha(PARENT/'candidate-runtime.json')
    assert value['preregistration_sha256'] == run.sha(HERE/'preregistration.json')
    receipt = Path(value['budget_receipt'])
    assert receipt.resolve() == (HERE/'budget-reservation.json').resolve()
    assert run.sha(receipt) == value['budget_receipt_sha256']
    budget = run.read(receipt)
    assert budget['kind'] == 'NEW_SEPARATE_RESERVATION_FROM_UNRESERVED'
    assert budget['new_scope'] == SCOPE and budget['C30_new_reserved_seconds'] == 1000
    assert budget['C64_pending_seconds'] == 1000 and budget['same_reservation_promised_twice'] is False
    assert budget['charged_before'] == 49762 and budget['old_C30_released_seconds'] == 750
    assert budget['old_C30_pending_seconds'] == 0 and budget['prior_setup_failure_charge_seconds'] == 250
    stop = Path(budget['old_C30_plan_stop'])
    assert run.sha(stop) == budget['old_C30_plan_stop_sha256']
    stopped = run.read(stop)
    assert stopped['scope'] == 'native_C30_w4_RP2_DG22_ABBA_v1'
    assert stopped['no_further_native_arms'] is True
    return value


parent.admission = parent.retained.admission = admission
old_graph = parent.graph


def graph(kind):
    return capture.bind_graph(old_graph(kind), kind, run.read, run.save)


parent.graph = parent.retained.graph = run.graph = graph
# Keep the frozen supervisor, full v3 recovery and C30 resource/layout checks.
parent.recover.__globals__.update(HERE=HERE, CAMPAIGN=CAMPAIGN)

# Compile only the parent's prepare function with new artifact locations. Its
# unchanged protocol/CLI/input/seed/layout construction stays reviewable here.
prepare_source = inspect.getsource(parent.prepare)
prepare_source = prepare_source.replace("HERE/'source-candidate.json'", "PARENT/'source-candidate.json'")
prepare_source = prepare_source.replace("HERE/'candidate-runtime.json'", "PARENT/'candidate-runtime.json'")
begin = prepare_source.index('    paths = [HERE/name')
end = prepare_source.index('    base_service = ', begin)
prepare_source = prepare_source[:begin]+'''    paths = [HERE/name for name in (
      'run.py','live_init_capture.py','test-live-init-capture.py','report.py','evaluate.py',
      'test-report-bindings.py','report-bindings.json','preregistration.json',
      'budget-reservation.json','native-admission.json','runner-freeze.json',
      'runner-validation.json','independent-infra2-review.json')]
    paths += [Path(p) for p in run.read(PARENT/'plan.json')['files']]
    paths += [PARENT/'plan.json', PARENT/'plan-stop.json']
''' + prepare_source[end:]
# New revision protocol binds the actual adapter, while its unchanged
# verifier/observer files are bound through the parent's frozen file map.
prepare_source = prepare_source.replace("str(HERE/'verify.py'):run.sha(HERE/'verify.py')",
                                        "str(HERE/'live_init_capture.py'):run.sha(HERE/'live_init_capture.py')")
prepare_source = prepare_source.replace("    CAMPAIGN.mkdir()", "    assert initial == 49762, 'Unexpected charge before registered infrastructure2'\n    CAMPAIGN.mkdir()")
namespace = dict(parent.__dict__)
namespace.update(PARENT=PARENT, HERE=HERE, BASE=BASE, CAMPAIGN=CAMPAIGN, SCOPE=SCOPE, graph=graph)
exec(compile(prepare_source, __file__+'::unchanged-C30-prepare-new-revision', 'exec'), namespace)
prepare = namespace['prepare']
verify_frozen, execute, recover = parent.verify_frozen, parent.execute, parent.recover


if __name__ == '__main__':
    action = sys.argv[1]
    if action == 'check':
        for kind in parent.ORDER:
            g = graph(kind)
            assert g.Stack._spawn.__globals__['LogCapture'] is capture.Read1Capture
        print(json.dumps({'scope':SCOPE,'tier':parent.tier(30),'actual_capture_bound_both_arms':True,'activation':False}))
    elif action == 'prepare':
        prepare()
    elif action == 'verify':
        plan,g=verify_frozen(); print(json.dumps({'frozen':True,'charged':g.bench.charged(),'scope':SCOPE}))
    elif action in ('activate','recover'):
        index=int(sys.argv[2]); assert index in (1,2,3,4)
        (execute if action=='activate' else recover)(index)
    else:
        raise ValueError('check | prepare | verify | activate/recover 1..4')
