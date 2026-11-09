"""Eight-arm native C30 cache/routing factorial adapter. Import starts nothing."""
from pathlib import Path
import ast
import copy
import hashlib
import importlib.util
import inspect
import json
import os
import shutil
import sys
import time
import types

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
OUTPUT = HERE.parent
BASE = OUTPUT.parent
OLD = BASE/'dg22-c30-20261105/revision-v2'
CAMPAIGN = BASE/'dgc30'
SCOPE = 'native_C30_w4_RP2_B24_DG22_cache_factorial_v1'
ORDER = ('A','B','C','D','D','C','B','A')
VARIANTS = {'A':('B24',False),'B':('B24',True),'C':('DG22',False),'D':('DG22',True)}


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    sys.modules[name] = value
    spec.loader.exec_module(value)
    return value


infra = load('_factorial_retained_c30_infra2', OLD/'run.py')
parent = infra.parent
run = parent.run
off_graph = infra.graph
full_graph = parent.retained.prior._graph
capture = infra.capture
runtime_path = BASE/'dg22-c30-20261105/candidate-runtime.json'
source_path = BASE/'scheduler-followup-20261105/native-dg22/source-candidate.json'
checks = load('_factorial_cache_gates', HERE/'verify.py')
checks.configure(infra)
parent.HERE, parent.CAMPAIGN, parent.SCOPE = HERE, CAMPAIGN, SCOPE
run.HERE, run.CAMPAIGN, run.SCOPE, run.ORDER, run.PLAN = HERE, CAMPAIGN, SCOPE, ORDER, HERE/'plan.json'


def raw_function(path, name):
    text = Path(path).read_text('utf-8')
    node = next(n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef) and n.name == name)
    return ast.get_source_segment(text,node)


def initialization(stack, original, kind, enabled, arm):
    value = original(arm)
    native = Path(stack._arm['directory'])
    sources = [run.read(native/'prime'/f'source-{i:02d}.json') for i in range(1,5)]
    captures = [c for p in stack.processes if p['name']=='gateway' for c in p['captures']
                if c.destination.name=='gateway.stdout.log.gz']
    if len(captures)!=1 or not isinstance(captures[0],capture.Read1Capture):
        raise RuntimeError('Effective read1 initialization observer missing')
    deadline = time.monotonic()+2
    snapshot = captures[0].prefix()
    while not snapshot['error'] and len(snapshot['rows'])<4 and time.monotonic()<deadline:
        time.sleep(.01)
        snapshot = captures[0].prefix()
    rows = snapshot.pop('rows')
    if snapshot['error'] or len(rows)!=4 or value.get('source_requests')!=4 or value.get('success') is not True:
        raise RuntimeError('Exactly four complete initialization records required')
    byid = {r.get('request_id'):r for r in rows}
    ids = [s.get('response_request_id') for s in sources]
    if None in ids or len(byid)!=4 or set(ids)!=set(byid):
        raise RuntimeError('Initialization actual HTTP/log identity join failed')
    ordered = [byid[i] for i in ids]
    for s,r in zip(sources,ordered):
        if (s.get('status')!=200 or s.get('sse_done') is not True or r.get('status')!=200 or
            r.get('backend_generation_complete') is not True or
            r.get('cache_status')!=('MISS' if enabled else 'DISABLED') or
            len(r.get('gateway_dispatch_attempts_elapsed_ms',[]))!=1 or
            len(r.get('route_decision_evidence',[]))!=1):
            raise RuntimeError('Initialization must be four real successful single-dispatch origins')
    contexts = [r.get('decode_guard_decision') for r in ordered]
    if kind=='DG22' and (any(not isinstance(c,dict) for c in contexts) or
        [c.get('sequence') for c in contexts]!=[1,2,3,4] or
        any(c.get('warmup') is not True or c.get('phase')!='initialization' for c in contexts)):
        raise RuntimeError('DG22 initialization sample exclusion not proved')
    run.save(native/'prime/strict-initialization.json',{'passed':True,'requests':4,
      'single_dispatch_each':True,'request_ids':ids,'cache_enabled':enabled,'actual_origin_calls':4,
      'actual_node_distribution':{n:sum(r.get('backend_id')==n for r in ordered) for n in ('mock-a','mock-b')},
      'guard_contexts':contexts,'capture':snapshot,'initialization_records':ordered,
      'training':'Exactly four genuine completed origins excluded by original guard initialization; no synthetic Pick/sample',
      'cache_role':'Only original four frozen source prompts; no future answers, no fixture writes, isolated empty store'})
    return value


def graph(variant):
    kind,enabled = VARIANTS[variant]
    if not enabled:
        return off_graph(kind)
    g = full_graph('DYN')
    identity = run.read(runtime_path)
    selected = identity['control' if kind=='B24' else 'candidate']
    g.native.ASSETS['gateway'] = (Path(selected['path']),selected['sha256'])
    g.native.ASSETS['mock'] = (Path(identity['mock']['path']),identity['mock']['sha256'])
    old_identity = g.acquire.verify_identity
    def verify_identity(*args,**kwargs):
        result = old_identity(*args,**kwargs)
        g.native.ASSETS['gateway'] = (Path(selected['path']),selected['sha256'])
        return result
    g.acquire.verify_identity = verify_identity
    # Keep the original full-cache launcher, actual dependencies and two owned
    # emitters. Only pin the already-frozen request-deterministic seed option.
    g.native.NativeStack.start_arm.__globals__['_NODE_ARGS'] = parent.retained.prior.node_args
    g.Stack._spawn.__globals__['LogCapture'] = capture.Read1Capture
    old = g.Stack
    class Stack(old):
        def set_role(self,role):
            super().set_role(role)
            self.template['routing']['log_decisions'] = True
            if kind=='DG22':
                self.template['routing']['decode_guard'] = copy.deepcopy(parent.retained.CONFIG)
            else:
                self.template['routing'].pop('decode_guard',None)
            assert self.template['cache']['enabled'] is True
            assert self.template['cache']['l3']['enabled'] is True
        def prime(self,arm):
            return initialization(self,super().prime,kind,enabled,arm)
    g.Stack = Stack
    return g


run.graph = graph
old_local = run.c.local_runner
def local_runner(root,concurrency=30):
    module = old_local(root,concurrency)
    variant = run.read(Path(root)/'protocol.json')['arm_kind']
    if VARIANTS[variant][1]:
        # The retained off-cache adapter suppresses retry roots. Real isolated
        # Qdrant needs the original fully witnessed bounded compaction handling.
        while module.LiveInventory.__name__=='NoCacheInventory':
            module.LiveInventory = module.LiveInventory.__bases__[0]
    return module
run.c.local_runner = local_runner


def validate_gate_location(root,path=None):
    root = Path(root).resolve()
    if root.parent!=CAMPAIGN.resolve() or root.name not in {f'a{i:02d}' for i in range(1,9)}:
        raise ValueError('Resource rule limited to new eight-arm campaign')
    if path is not None and (not Path(path).resolve().is_relative_to(root) or Path(path).parent.name!='c030-gateway'):
        raise ValueError('Wrong native-start receipt location')


def headroom(root,path):
    validate_gate_location(root,path)
    value = parent.memory_sample(root)
    enabled = VARIANTS[run.read(Path(root)/'protocol.json')['arm_kind']][1]
    expected = {'controller_capture','gateway','mock','mock-slow'}
    if enabled:
        expected |= {'qdrant','embedding','reranker'}
    actual = {p['role'] for p in value['owned_processes']}
    value.update(required=parent.NATIVE_START,stage='services_ready_before_native_Popen',
                 expected_live_owned_roles=sorted(expected),owned_RSS_identity_complete=actual==expected and len(value['owned_processes'])==len(expected))
    run.save(path,value)
    if not value['owned_RSS_identity_complete'] or value['available']<parent.NATIVE_START:
        raise RuntimeError('Native-start12GiB or owned service PID/create/RSS evidence failed')


def admission(activation=False):
    value = run.read(HERE/'native-admission.json')
    if value.get('scope')!=SCOPE or (activation and value.get('root_admitted') is not True):
        raise RuntimeError('Concrete root activation admission not yet supplied')
    if value['preregistration_sha256']!=run.sha(HERE/'preregistration.json'):
        raise RuntimeError('Preregistration admission digest mismatch')
    budget = run.read(HERE/'budget-reservation.json')
    if (budget.get('new_scope'),budget.get('C30_new_reserved_seconds'),budget.get('C64_pending_seconds'),budget.get('protected_seconds'))!=(SCOPE,2000,1000,14640):
        raise RuntimeError('Separate2000 reservation required; C64/protection cannot be reused')
    if value['budget_receipt_sha256']!=run.sha(HERE/'budget-reservation.json'):
        raise RuntimeError('Budget admission digest mismatch')
    return value


def verify_frozen():
    admission()
    plan = run.read(run.PLAN)
    if plan['scope']!=SCOPE or plan['order']!=list(ORDER):
        raise RuntimeError('Wrong scope or order')
    for name,digest in plan['files'].items():
        if run.sha(Path(name))!=digest:
            raise RuntimeError('Frozen input changed: '+name)
    identity = run.read(runtime_path)
    for item in identity.values():
        if run.sha(Path(item['path']))!=item['sha256']:
            raise RuntimeError('Frozen runtime binary changed')
    return plan,graph('A')


parent.validate_gate_location = validate_gate_location
parent.required_memory = lambda stage,scope=SCOPE: {'prearm':parent.PREARM,'fresh':parent.PREARM,'native_start':parent.NATIVE_START,'runtime':parent.RUNTIME}[stage]
parent.verify_frozen = run.verify_frozen = verify_frozen
parent.headroom = run.headroom = headroom
run.preflight = parent.preflight
parent.checks.validate_window_values = checks.validate_window_values
run.engine.cost.verify = checks.cost_verify
sys.modules['dg22_c30_verify'] = checks
# The generic supervisor's historical D meant direct. All four factorial
# labels here are gateway configurations, including new D=DG22/full-cache.
SUPERVISOR_SOURCE = parent.source
for before,after in (
    ("base_name='nc' if kind=='D' else 'nt'", "base_name='nt'"),
    ("role = 'direct' if kind == 'D' else 'gateway'", "role = 'gateway'"),
    ("arm='baseline' if kind=='D' else 'l3'", "arm='l3'"),
):
    SUPERVISOR_SOURCE = parent.retained.prior.once(SUPERVISOR_SOURCE,before,after)
assert "kind=='D'" not in SUPERVISOR_SOURCE and "kind == 'D'" not in SUPERVISOR_SOURCE
exec(compile(SUPERVISOR_SOURCE,__file__+'::all-factorial-arms-gateway','exec'),run.__dict__)


def prepare():
    admission()
    if run.PLAN.exists() or CAMPAIGN.exists():
        raise FileExistsError('Never overwrite a prepared campaign')
    current = graph('A').bench.charged()
    budget = run.read(HERE/'budget-reservation.json')
    if current!=budget['charged_before'] or current+2000+14640+1000>86400:
        raise RuntimeError('Latest ledger/reservation mismatch')
    CAMPAIGN.mkdir()
    shutil.copytree(BASE/'dg30v2/data',CAMPAIGN/'data')
    plan = copy.deepcopy(run.read(OLD/'plan.json'))
    reg = run.read(HERE/'preregistration.json')
    plan.update(schema=SCOPE,scope=SCOPE,at_utc=run.utc(),order=list(ORDER),campaign_root=str(CAMPAIGN),
      initial_charge_seconds=current,total_precharge_seconds=2000,acceptance=reg,
      active_prediction_bytes=450*run.MIB,closed_arm_bound_bytes=24*run.MIB,report_reserve_bytes=16*run.MIB,
      single_variable='Factorial B24/DG22 x cache off/full; original parser and thresholds shared',
      initialization=reg['initialization'],variants=VARIANTS,
      input_sha256=run.sha(CAMPAIGN/'data/requests.jsonl'),labels_sha256=run.sha(CAMPAIGN/'data/labels.jsonl'))
    paths = [HERE/n for n in ('run.py','verify.py','effective-supervisor.py','test-cost-adapters.py','cost-adapter-regression.json',
      'preregistration.json','native-admission.json','budget-reservation.json','runner-validation.json')]
    paths += [OUTPUT/n for n in ('evaluate.py','test-evaluate.py','source-review.json','source-review.md','reporting/report.py')]
    paths += [CAMPAIGN/'data'/n for n in ('requests.jsonl','labels.jsonl','workload-audit.json')]
    plan['files'].update({str(p):run.sha(p) for p in paths})
    run.save(run.PLAN,plan)
    identity = run.read(runtime_path)
    for i,variant in enumerate(ORDER,1):
        root = CAMPAIGN/f'a{i:02d}'
        root.mkdir()
        protocol = copy.deepcopy(run.read(BASE/'dg30v2/a01/protocol.json'))
        kind,enabled = VARIANTS[variant]
        chosen = identity['control' if kind=='B24' else 'candidate']
        protocol.update(scope=SCOPE,arm_kind=variant,experiment_number=i,runtime_variant=kind,
          cache_enabled=enabled,L3_enabled=enabled,plan_sha256=run.sha(run.PLAN),candidate=chosen,
          runtime_binary_sha256=chosen['sha256'],input_file=str(CAMPAIGN/'data/requests.jsonl'),
          labels_file=str(CAMPAIGN/'data/labels.jsonl'),stack_root=str(root/'c030'),
          checkpoint_file=str(root/'checkpoint-c030-dg22-w4-rp2.json'))
        protocol['script_sha256'].update({str(HERE/n):run.sha(HERE/n) for n in ('run.py','verify.py')})
        run.save(root/'protocol.json',protocol)
    verify_frozen()
    print(json.dumps({'prepared':True,'plan_sha256':run.sha(run.PLAN),'order':ORDER,'charged_before':current,'reserved':2000}))


def execute(index):
    admission(activation=True)
    verify_frozen()
    stop = HERE/'plan-stop.json'
    if stop.exists() and run.read(stop).get('no_further_native_arms') is True:
        raise RuntimeError('Plan stopped; no native activation')
    if index>1:
        prev = CAMPAIGN/f'a{index-1:02d}'
        recovery = prev/'revalidated-v1.json'
        if run.read(prev/'result.json')['state']!='complete' and not (recovery.exists() and run.read(recovery).get('passed') is True):
            raise RuntimeError('Previous arm unresolved; no performance-based repeat')
    run.execute_one(index)


def check():
    result = {'offline_only':True,'zero_load':True,'scope':SCOPE,'order':ORDER,'checks':{}}
    assert "role = 'gateway'" in SUPERVISOR_SOURCE
    assert "arm='l3'" in SUPERVISOR_SOURCE
    assert "base_name='nt'" in SUPERVISOR_SOURCE
    assert "kind=='D'" not in SUPERVISOR_SOURCE and "kind == 'D'" not in SUPERVISOR_SOURCE
    assert run.execute_one.__code__.co_filename.endswith('::all-factorial-arms-gateway')
    (HERE/'effective-supervisor.py').write_text(SUPERVISOR_SOURCE+'\n','utf-8')
    result['effective_supervisor'] = {'all_four_variants_are_gateways':True,
      'namespace':'nt','native_arm':'l3','source_sha256':run.sha(HERE/'effective-supervisor.py'),
      'D_label_is_DG22_full_cache_not_legacy_direct':True}
    for variant in VARIANTS:
        g = graph(variant)
        assert g.Stack._spawn.__globals__['LogCapture'] is capture.Read1Capture
        assert len(g.native.ASSETS)==(9 if VARIANTS[variant][1] else 5)
        result['checks'][variant] = {'kind':VARIANTS[variant][0],'cache_enabled':VARIANTS[variant][1],
          'gateway_sha256':g.native.ASSETS['gateway'][1],'full_dependency_assets':all(k in g.native.ASSETS for k in ('qdrant','llama','embedding_model','reranker_model'))}
    checks.selftest()
    argv = parent.timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline','model':'DeepSeek33BV3'},
                               HERE/'offline-preview',BASE/'dg30v2/data/requests.jsonl',6000,30,4)
    result['CLI'] = parent.validate_cli(argv,30)
    run.save(HERE/'runner-validation.json',result)
    print(json.dumps(result))


if __name__=='__main__':
    action = sys.argv[1]
    if action=='check': check()
    elif action=='prepare': prepare()
    elif action=='verify': print(json.dumps({'frozen':bool(verify_frozen()),'scope':SCOPE}))
    elif action=='preflight':
        plan,g = verify_frozen()
        with g.bench.dispatch_guard(SCOPE+'_preflight_only'):
            parent.preflight(CAMPAIGN/'a01',8)
    elif action=='activate':
        i = int(sys.argv[2]); assert 1<=i<=8; execute(i)
    else: raise ValueError('check | prepare | verify | preflight(no traffic) | activate1..8')
