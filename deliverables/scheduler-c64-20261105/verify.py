"""Full native gates, with explicitly disabled cache and frozen nonperiodic labels."""
import copy
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import sys
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
sys.path.insert(0, str(BASE))
spec = importlib.util.spec_from_file_location('_scheduler_hetero_gates', BASE/'heterogeneous-c64-20261105/verify.py')
prior = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prior)
import matrix_timed_verify_v2 as whole2
import matrix_timed_verify_v5 as whole5

_original_worker = whole5.worker_source
_original_strict = whole2.strict_source


def worker_source():
    source = _original_worker()
    old = "label.get('cohort')!=('NEW' if i%2==0 else 'REPEAT')"
    assert source.count(old) == 1
    return source.replace(old, "label.get('cohort') not in ('NEW','REPEAT')")


whole5._gate._WORKER_SOURCE = worker_source
# Heterogeneous gate has its own compiled v5 module.
prior.gate._WORKER_SOURCE = worker_source


def strict_source():
    source = _original_strict()
    old = 'if cache_status not in ("HIT", "MISS", "MERGED") or not outcome:'
    assert source.count(old) == 1
    return source.replace(old, 'if cache_status != "DISABLED" or layer or outcome != "DISABLED":')


whole2.strict_source = strict_source


def disabled_observations(batch, traces):
    """Keep actual scalar validation; cache/workflow metrics are inapplicable."""
    import acquire_timeout_diag_verify_v4 as observed
    strict = whole2.strict
    audit = strict.Audit()
    selected = set()
    for trace in traces:
        headers = {str(k).lower():v for k,v in (trace.get('trace_data',{}).get('response_headers') or {}).items()}
        selected.add(headers.get('x-request-id'))
    records = {}
    for _, row in audit.lines(strict.choose_file(batch/'native/gateway.stdout.log'), allow_banner=True):
        if not isinstance(row,dict) or row.get('msg')!='request' or row.get('request_id') not in selected:
            continue
        rid = row['request_id']
        gateway, issues = observed.validate_gateway(row)
        semantic, extra = observed.validate_semantic(row.get('semantic_observation'))
        if rid in records: issues.append('duplicate_selected_access')
        if row.get('cache_status')!='DISABLED': issues.append('cache_must_be_DISABLED')
        if observed.semantic_has_facts(semantic): issues.append('disabled_cache_has_semantic_work')
        segments = observed._segments(gateway, issues)
        for issue in issues+extra: audit.bad('scalar_schema:'+issue,rid)
        records[rid] = {'request_id':rid,'handler_enter_unix_ns':row.get('handler_enter_unix_ns'),
            'gateway_observation':gateway,'semantic_observation':semantic,
            'semantic_eligibility':'not_applicable_cache_disabled','semantic_reason':row.get('semantic_reason'),
            'segments_ns':segments}
    if set(records)!=selected: audit.bad('selected_gateway_population_mismatch')
    for tag in ('before','after'):
        disabled = audit.json_file(batch/f'native/cache-stats-{tag}.json')
        if disabled.get('enabled') is not False or set(disabled)!={'enabled','note'}:
            audit.bad('cache_not_really_disabled',tag)
    audit.unchanged()
    return {'passed':not audit.issues,'issues':dict(audit.issues),'coverage':observed._coverage(list(records.values())),
            'slot_coverage':{'not_applicable':'cache disabled'},'scalar_records':list(records.values()),'inputs':audit.inputs}


whole2.gateway_observations = disabled_observations

# Recompile the exact dual-emitter cost analysis with DISABLED as its real origin path.
cost_source = prior.source
for old,new,count in (("if delivery not in ('HIT','MISS'):","if delivery != 'DISABLED':",1),
                      ("if delivery=='MISS':","if delivery=='DISABLED':",2)):
    assert cost_source.count(old)==count
    cost_source = cost_source.replace(old,new)
cost = types.ModuleType('_scheduler_disabled_cost')
cost.__file__ = prior.cost.__file__
cost._READ_DUAL = prior.read_dual
exec(compile(cost_source,__file__+'::disabled-dual-cost','exec'),cost.__dict__)
_dual_cost_verify = cost.verify
def actual_disabled_cost_verify(batch,result,role):
    # Historical two-node wrapper passes treatment for its staged-cache arm.
    # With cache disabled, no semantic overlap exists; count actual attempts.
    if role!='treatment':raise ValueError('Unexpected inherited two-node cost role')
    return _dual_cost_verify(batch,result,'control')
cost.verify = actual_disabled_cost_verify
prior.cost = cost


def verify(batch, labels_path, *, cap=6000, concurrency=64, arm='l3', protocol=None):
    labels = [json.loads(line) for line in Path(labels_path).read_text('utf-8').splitlines()]
    if len(labels)!=6000 or any({x['cohort'] for x in labels[i:i+2]}!={'NEW','REPEAT'} for i in range(0,6000,2)):
        raise ValueError('Finite pair-balanced master invariant failed')
    plan = json.loads((HERE/'plan.json').read_text('utf-8'))
    if hashlib.sha256(Path(labels_path).read_bytes()).hexdigest()!=plan['labels_sha256']:
        raise ValueError('Labels changed from frozen pre-registration')
    result = prior.verify(batch,labels_path,cap=cap,concurrency=concurrency,arm=arm,protocol=protocol)
    result['schema'] = 'scheduler_native_C64_w8_disabled_cache_v1'
    result['input_order_rule'] = 'frozen per-pair random direction; every pair exactly one NEW and REPEAT'
    return result


cost_verify = prior.cost_verify


def selftest():
    compile(worker_source(), '<worker-fixture>', 'exec')
    compile(strict_source(), '<header-fixture>', 'exec')
    stage={'request_id':'r','backend_id':'mock-a','output_unit':'mock_output_work_unit','output_work_units':10,'status':'completed'}
    access={'r':{'cache_status':'DISABLED','gateway_observation':{'attempts':[{}]}}}
    def check(a=access,s={'r':[stage]},units={'r':10},quiet=True):
        return cost.analyze(a,s,units,[],'control',quiet)
    assert check()['passed']
    assert not check(a={'r':{'cache_status':'HIT','gateway_observation':{'attempts':[{}]}}})['passed']
    assert not check(s={'r':[]})['passed']
    assert not check(s={'r':[stage,stage]})['passed']
    assert not check(units={'r':11})['passed']
    assert not check(quiet=False)['passed']
    global _dual_cost_verify
    original = _dual_cost_verify
    try:
        _dual_cost_verify = lambda batch,result,role: {'role':role}
        assert actual_disabled_cost_verify(None,None,'treatment')=={'role':'control'}
    finally:
        _dual_cost_verify = original
    print('Native/header/disabled-origin fixtures passed; no load.')


if __name__=='__main__': selftest()
