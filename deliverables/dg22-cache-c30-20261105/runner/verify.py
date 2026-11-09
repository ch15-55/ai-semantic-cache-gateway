"""Preserve whole native gates; select the original full/off cache contract."""
from pathlib import Path
import ast
import json
import types

HERE = Path(__file__).resolve().parent
BASE = HERE.parent.parent
SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_factorial_v1'


def function_source(path,name):
    source = Path(path).read_text('utf-8')
    node = next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name==name)
    return ast.get_source_segment(source,node)


def configure(infra):
    global RETAINED, WHOLE, OFF_STRICT, OFF_OBSERVATIONS, FULL_STRICT, FULL_OBSERVATIONS, FULL_COST
    global marker_verify, native_parent_closure, layout
    RETAINED = infra.parent.checks
    import matrix_timed_verify_v2 as whole
    WHOLE = whole
    OFF_STRICT,OFF_OBSERVATIONS = whole.strict_source,whole.gateway_observations
    ns = dict(whole.__dict__)
    exec(compile(function_source(BASE/'matrix_timed_verify_v2.py','strict_source'),'original-full-strict','exec'),ns)
    exec(compile(function_source(BASE/'matrix_timed_verify_v2.py','gateway_observations'),'original-full-observations','exec'),ns)
    FULL_STRICT,FULL_OBSERVATIONS = ns['strict_source'],ns['gateway_observations']
    full = infra.parent.retained.gates.prior
    # Native closed.json records the three arm producers; the role and its
    # lifecycle must additionally contain every real cache dependency. Preserve
    # the source-order clock bracket over arm producers, not dependency startup.
    drain = infra.parent.retained.v3.source.replace("armroot/'c064/nt'", "armroot/'c030/nt'")
    before = "    if any(set(x)!=names for x in (exits,processes,starts,prepared)):raise ValueError('Owned process population differs')"
    after = """    all_names=names|{'qdrant','embedding','reranker'}
    if set(exits)!=names or any(set(x)!=all_names for x in (processes,starts,prepared)):
        raise ValueError('Full-cache arm/dependency owned process population differs')
    stops={x['name']:x for x in lifecycle if x.get('event')=='PROCESS_STOPPED'}
    if set(stops)!=all_names:raise ValueError('Full-cache owned process stop population differs')
    for name in all_names-names:
        a,b,c=stops[name],processes[name],starts[name]
        if len({(x['pid'],x['create_time']) for x in (a,b,c)})!=1:
            raise ValueError('Dependency PID/creation lineage mismatch')
        if a.get('forced') or a.get('surviving_owned_pids') or a.get('unknown_owned_pids') or not b.get('stopped'):
            raise ValueError('Forced or surviving cache dependency')
        if not integer(a.get('unix_ns')) or not c['unix_ns']<a['unix_ns']:
            raise ValueError('Dependency process stop/start ordering invalid')
        try:
            proc=psutil.Process(a['pid'])
            if abs(proc.create_time()-a['create_time'])<.001 and proc.is_running():
                raise ValueError('Exact cache dependency still running')
        except psutil.NoSuchProcess:pass"""
    assert drain.count(before)==1
    drain = drain.replace(before,after)
    before = "first_prepare=min(x['unix_ns'] for x in prepared.values())"
    assert drain.count(before)==1
    drain = drain.replace(before,"first_prepare=min(prepared[name]['unix_ns'] for name in names)")
    namespace = dict(infra.parent.retained.v3.namespace)
    exec(compile(drain,__file__+'::same-v3-full-dependency-lineage','exec'),namespace)
    source = full.source
    start = source.index("    qpath=bind(batch/'backend-quiescence.json')")
    stop = source.index('    value=analyze(',start)
    source = source[:start]+"    actual_dual=_ACTUAL_DUAL(batch,bind)\n    quiescent=actual_dual['passed']\n"+source[stop:]
    source = source.replace("    value['source_sha256']=sources","    value['actual_dual_quiescence_v2']=actual_dual\n    value['source_sha256']=sources")
    cost = types.ModuleType('_factorial_full_cache_cost')
    cost.__file__ = full.cost.__file__
    cost._READ_DUAL = full.read_dual
    cost._ACTUAL_DUAL = namespace['validate_evidence']
    exec(compile(source,__file__+'::same-full-cache-two-emitter-cost','exec'),cost.__dict__)
    ns = {'cost':cost,'Path':Path,'json':json,'Counter':__import__('collections').Counter,'prior':full.prior}
    exec(compile(function_source(BASE/'heterogeneous-c30-20261105/verify.py','cost_verify'),'original-full-dual-closure','exec'),ns)
    FULL_COST = ns['cost_verify']
    marker_verify,native_parent_closure,layout = RETAINED.marker_verify,RETAINED.native_parent_closure,RETAINED.layout


def validate_window_values(window):
    expected = {'case':'c030-gateway','scope':SCOPE,'concurrency':30,'workers':4,'record_processors':2,'planned_requests':6000}
    if any(window.get(k)!=v for k,v in expected.items()):
        raise ValueError('Factorial C30/4/2 window identity mismatch')
    return True


def enabled_at(batch):
    return json.loads((Path(batch).parent.parent/'protocol.json').read_text('utf-8'))['cache_enabled']


def verify(batch,labels_path,*,cap=6000,concurrency=30,arm='l3',protocol=None):
    enabled = enabled_at(batch)
    WHOLE.strict_source = FULL_STRICT if enabled else OFF_STRICT
    WHOLE.gateway_observations = FULL_OBSERVATIONS if enabled else OFF_OBSERVATIONS
    return RETAINED.verify(batch,labels_path,cap=cap,concurrency=concurrency,arm=arm,protocol=protocol)


def cost_verify(batch,result,role):
    return (FULL_COST if enabled_at(batch) else RETAINED.PARENT.gates.cost_verify)(batch,result,role)


def selftest():
    compile(FULL_STRICT(),'full-cache-schema','exec')
    compile(OFF_STRICT(),'disabled-cache-schema','exec')
    assert 'cache_status != "DISABLED"' in OFF_STRICT()
    assert 'cache_status not in ("HIT", "MISS", "MERGED")' in FULL_STRICT()
    assert 'cache_status != "DISABLED"' not in FULL_STRICT()
    validate_window_values({'case':'c030-gateway','scope':SCOPE,'concurrency':30,'workers':4,'record_processors':2,'planned_requests':6000})
