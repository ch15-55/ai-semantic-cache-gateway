"""Explicit disabled-cache validation; native capture and original run.py unchanged."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import types

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('_overhead_original', HERE / 'run.py')
run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)
kind = run.ORDER[int(sys.argv[1])-1] if len(sys.argv)>1 and sys.argv[1].isdigit() else None
original_graph = run.graph


def graph(role):
    g = original_graph(role)
    if role == 'min':
        prior = g.Stack

        class MinStack(prior):
            def capture_cache(self, outdir, tag):
                directory = self._inside(outdir) / 'native'
                receipt = self._capture_json(directory, 'cache', tag, cache_schema=False)
                self._write(directory / f'cache-stats-capture-{tag}.json', receipt)
                if not receipt['passed']:
                    raise RuntimeError('Disabled-cache debug evidence missing')
                payload = run.read(directory / f'cache-stats-{tag}.json')
                if payload.get('enabled') is not False or set(payload) != {'enabled', 'note'}:
                    raise RuntimeError('Disabled cache actually active or unknown response')
        g.Stack = MinStack
    return g


run.graph = graph


def disabled_strict_source():
    source = original_strict_source()
    old = 'if cache_status not in ("HIT", "MISS", "MERGED") or not outcome:'
    new = 'if cache_status != "DISABLED" or layer or outcome != "DISABLED":'
    if source.count(old) != 1:
        raise RuntimeError('Original cache header gate changed')
    return source.replace(old, new)


cost_prior = run.engine.cost.prior
cost_source = Path(cost_prior.__file__).read_text('utf-8')
for old, new, count in (("if delivery not in ('HIT','MISS'):", "if delivery != 'DISABLED':", 1),
                        ("if delivery=='MISS':", "if delivery=='DISABLED':", 2)):
    if cost_source.count(old) != count:
        raise RuntimeError('Original backend accounting anchor changed')
    cost_source = cost_source.replace(old, new)
disabled_cost = types.ModuleType('_explicit_disabled_cache_cost')
disabled_cost.__file__ = cost_prior.__file__
exec(compile(cost_source, str(__file__)+'::DISABLED-actual-origin-accounting', 'exec'), disabled_cost.__dict__)
original_cost_verify = run.engine.cost.verify


def cost_verify(batch, result, role):
    if kind == 'legacy':
        value = cost_prior.verify(batch, result, 'control')
    elif kind == 'min':
        value = disabled_cost.verify(batch, result, 'control')
    else:
        value = original_cost_verify(batch, result, role)
    value.update(actual_variant=kind, verification_extension_sha256=run.sha(Path(__file__)))
    return value


run.engine.cost.verify = cost_verify
import matrix_timed_verify_v2 as whole
original_strict_source = whole.strict_source
if kind == 'min':
    whole.strict_source = disabled_strict_source


def selftest():
    source = disabled_strict_source()
    assert 'if cache_status != "DISABLED" or layer or outcome != "DISABLED":' in source
    compile(source, '<disabled-header-integrity>', 'exec')
    stage = {'request_id': 'r', 'backend_id': 'mock-a', 'output_unit': 'mock_output_work_unit',
             'output_work_units': 10, 'status': 'completed'}
    access = {'r': {'cache_status': 'DISABLED', 'gateway_observation': {'attempts': [{}]}}}
    def analyze(a=access, s={'r': [stage]}, units={'r': 10}, quiet=True):
        return disabled_cost.analyze(a, s, units, [], 'control', quiet)
    assert analyze()['passed']
    assert not analyze(a={'r': {'cache_status': 'HIT', 'gateway_observation': {'attempts': [{}]}}})['passed']
    assert not analyze(s={'r': []})['passed']
    assert not analyze(s={'r': [stage, stage]})['passed']
    assert not analyze(units={'r': 11})['passed']
    assert not analyze(quiet=False)['passed']
    print(json.dumps({'passed': True, 'cases': 7, 'scope': 'validator fixtures only; no performance'}))


if __name__ == '__main__':
    if sys.argv[1] == 'selftest':
        selftest()
    elif sys.argv[1] == 'freeze':
        path = HERE / 'gate-extension-freeze.json'
        if path.exists():
            raise FileExistsError(path)
        run.save(path, {'at_utc': run.utc(), 'parent_plan_sha256': run.sha(run.PLAN),
                       'files': {str(Path(__file__)): run.sha(Path(__file__))},
                       'scope': 'Only DISABLED semantic-NA/cache debug/header and origin accounting; legacy uses original control gate',
                       'native_capture_changed': False, 'Gateway_binary_changed': False})
    else:
        extension = run.read(HERE / 'gate-extension-freeze.json')
        assert extension['parent_plan_sha256'] == run.sha(run.PLAN)
        assert extension['files'][str(Path(__file__))] == run.sha(Path(__file__))
        root = run.CAMPAIGN / f'a{int(sys.argv[1]):02d}'
        run.save(root / 'verifier-extension-binding.json', extension)
        run.execute_one(int(sys.argv[1]))
