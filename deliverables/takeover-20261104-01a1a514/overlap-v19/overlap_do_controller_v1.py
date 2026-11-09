"""Fair C64/w8/RP4 native60 direct/Gateway-overlap D/O; root alone dispatches."""
from pathlib import Path
import argparse
import copy
import ast
import hashlib
import json
import os
import sys
import time
import types
import textwrap

HERE=Path(__file__).resolve().parent
BASE=HERE.parent.parent
for p in (BASE,HERE.parent,HERE):
    if str(p) not in sys.path:sys.path.insert(0,str(p))
import matrix_timed_controller_v4 as parent
import matrix_timed_controller_v5 as sealed
import overlap_do_cost_v1 as cost
import overlap_do_verifier_v1 as gate

ROOT=BASE/'t-01a1a514/d1'
PLAN=HERE/'do-plan-v19-r2-v1.json'
SCOPE='nonscore_c064_native60_semantic_overlap_DO_v19_r2_v1'
HEADROOM=12*1024**3
OWN=('overlap_do_controller_v1.py','overlap_do_verifier_v1.py','overlap_do_cost_v1.py','overlap_cost_gate_v2.py','overlap_oo_verifier_v2.py','test_overlap_do_v1.py','oo-freshness-execution-fixture.py','do-freshness-execution-fixture-v1.py','do-legacy-direct-golden-v1.py')
AUX=(HERE.parent/'wrapper_verifier.py',HERE.parent/'veto_scalar_gate.py',HERE/'do-freshness-v1-freeze-001.json',HERE/'do-offline-boundary-fixtures-002.log',HERE/'DO-LEGACY-DIRECT-GOLDEN-v1.json')
CONTRACT=HERE/'frozen-mock-cost-contract-v1.json'
INHERITED=38762
QUIET={'seconds':10,'poll_seconds':.1,'arm_outer_seconds':240}


def relative(p):return str(Path(p).relative_to(BASE)).replace('\\','/')


def short_root_binding():
    expected=BASE/'t-01a1a514/d1'
    if ROOT!=expected:raise ValueError('Only explicitly owned short chat namespace')
    ROOT.resolve().relative_to(BASE.resolve(strict=True))
    for p in (ROOT.parent,ROOT):
        if p.exists() and (p.is_symlink() or getattr(p.stat(),'st_file_attributes',0)&1024):raise ValueError('Reparse short namespace rejected')
    if len(str(ROOT))>len(str(BASE/'matrix-w8-001')):raise ValueError('New runtime namespace exceeds successful C64 namespace length')
    return {'campaign_relative_ROOT':relative(ROOT),'ROOT_characters':len(str(ROOT)),
            'prior_success_ROOT_characters':len(str(BASE/'matrix-w8-001')),'roles_to_fresh_bases':{'direct':'nc','gateway':'nt'}}


def oo_prerequisite_binding():
    old=BASE/'t-01a1a514/o4';decision=old/'OO-value-and-cost-decision.json';value=parent.read(decision)
    checkpoint=old/'checkpoint-c064-overlap-oo-v19-r2-v4.json';state=parent.read(checkpoint)
    if value['value_gate']['A_screen_passed'] is not True or state.get('state')!='complete' or state.get('completed_windows')!=2 or state.get('capture_integrity') is not True:raise RuntimeError('Full original O/O screen prerequisite missing')
    if any(v.get('passed') is not True or v.get('count_complete') is not True for v in value['all_backend_costs'].values()):raise RuntimeError('Original O/O backend cost gate missing')
    paths=[decision,checkpoint,HERE/'oo-plan-v19-r2-v4.json',old/'protocol-c064-overlap-oo-v19-r2-v4.json',HERE/'OO-V4-SOURCE-FREEZE-001.json']
    return {'source_sha256':{relative(p):parent.sha(p) for p in paths},'O_O_not_reused_as_direct_or_fair_gain':True}


def adapted_source():
    source=sealed.adapted_source()
    changes={"ROOT=BASE/'matrix-w8-001'":"ROOT=BASE/"+repr(relative(ROOT)),
        "PLAN=BASE/'matrix-timed-v5-plan.json'":"PLAN=BASE/"+repr(relative(PLAN)),
        "return f'c{c:03d}-workers8-v5'":"return f'c{c:03d}-overlap-do-v19-r2-v1'",
        'HOLD,CHARGE,INHERITED=14640,250,36262':'HOLD,CHARGE,INHERITED=14640,250,38762',
        'from matrix_timed_verify_v5 import verify':'from overlap_do_verifier_v1 import verify',
        'matrix_native_timed_tier_v5':'semantic_overlap_native_DO_v19_r2_v1',
        "'score_eligible':False,'formal_acceptance':False,'candidate':identity":"'score_eligible':False,'formal_acceptance':False,'performance_valid':False,'formal_pairs_added':0,'candidate':identity",
        "if role=='gateway':save(batch/'configuration-verification.json',g.acquire.verify_actual_config(batch,'control-2ms'))":"if role=='gateway':save(batch/'configuration-verification.json',_VERIFY_CONFIG(g.acquire,batch,role))"}
    for before,after in changes.items():source=parent.once(source,before,after)
    anchor="                verify_frozen(c,root);g.bench.final_resources(batch);g.acquire.final_role_resources(batch,base)\n                state.update(state='arm_closed'"
    addition="                verify_frozen(c,root);g.bench.final_resources(batch);g.acquire.final_role_resources(batch,base)\n                physical_cost=_COST_GATE(batch,result,role)\n                write_new(batch/'overlap-cost-verification.json',physical_cost)\n                if physical_cost.get('passed') is not True or physical_cost.get('count_complete') is not True:raise RuntimeError('Complete backend cost gate failed; retain capture and stop next arm')\n                state.update(state='arm_closed'"
    source=parent.once(source,anchor,addition)
    if source.count(sealed.SCOPE)!=2:raise RuntimeError('Parent scope anchors changed')
    return source.replace(sealed.SCOPE,SCOPE)


c=types.ModuleType('_overlap_native_DO_v19_r2')
c.__file__=str(BASE/'matrix_timed_controller_v4.py')
exec(compile(adapted_source(),__file__+'::pinned-v5-OOnly','exec'),c.__dict__)
c._COST_GATE=cost.verify


def contract_binding():
    value=parent.read(CONTRACT)
    if value.get('schema')!='frozen_mock_cost_contract_addendum_v1' or value.get('terminal_statuses')!=list(cost.STATUSES):raise RuntimeError('Explicit Mock status/source contract drift')
    for item in (value['binary'],value['source'],*value['preserved_provenance'].values()):
        if parent.sha(Path(item['path']))!=item['sha256']:raise RuntimeError('Preserved Mock provenance changed')
    if value['binary']['sha256']!='9ae942ffad5c35d32fde7824b6c379d620fa81cbf55a8da7135c5845134ce1b7' or value.get('new_reproducible_binary_proven') is not False:raise RuntimeError('No Mock replacement/reproduction claim allowed')
    return {'path':str(CONTRACT),'sha256':parent.sha(CONTRACT),'binary_sha256':value['binary']['sha256']}


def verify_plan():
    old=sealed.verify_plan();plan=parent.read(PLAN)
    expected={'schema':'semantic_overlap_DO_plan_v19_r2_v1','scope':SCOPE,'root':str(ROOT),'tier':c.tier(64),
        'roles':['direct','gateway'],'new_native_arms':['direct','gateway'],'expected_windows':2,
        'overlap_upstream_by_role':{'direct':None,'gateway':True},'arm_prediction_bytes':450*1024**2,
        'pair_prediction_bytes':900*1024**2,'arm_charge_seconds':250,'pair_charge_seconds':500,
        'outer_seconds':240,'protected_hold_seconds':14640,'backend_capacity':1024,
        'inherited_charge_floor_seconds':INHERITED,'native_start_headroom_bytes':HEADROOM,
        'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True,
        'parent_plan_sha256':parent.sha(sealed.PLAN),'value_gates':gate.VALUE_GATES,'quiescence':QUIET,
        'Mock_cost_contract':contract_binding(),'adapted_prime_metadata_sha256':hashlib.sha256(prime_source().encode()).hexdigest(),
        'short_namespace':short_root_binding(),'OO_prerequisite':oo_prerequisite_binding()}
    if any(plan.get(k)!=v for k,v in expected.items()):raise RuntimeError('O/O frozen scope/resource identity drift')
    for name in ('native_source_sha256','common_source_plan','real_functional_probe'):
        if plan.get(name)!=old[name]:raise RuntimeError('Original capture qualification changed')
    required={**old['script_sha256'],'matrix-timed-v5-plan.json':parent.sha(sealed.PLAN)}
    if any(plan.get('script_sha256',{}).get(n)!=h for n,h in required.items()):raise RuntimeError('Original source binding missing')
    for path in [*(HERE/n for n in OWN),*AUX,CONTRACT]:
        if relative(path) not in plan.get('script_sha256',{}):raise RuntimeError('Own source binding missing')
    for name,digest in plan['script_sha256'].items():
        if parent.sha(BASE/name)!=digest:raise RuntimeError('Frozen O/O/capture source changed:'+name)
    b=plan['candidate_binding']
    for name,key in [('candidate-v19.json','candidate_sha256'),('build-receipt-v19.json','build_receipt_sha256'),('independent-review-v19.json','independent_review_sha256')]:
        if parent.sha(HERE/name)!=b[key]:raise RuntimeError('Candidate19 binding drift')
    if plan.get('adapted_controller_sha256')!=hashlib.sha256(adapted_source().encode()).hexdigest() or plan.get('adapted_runner_sha256_by_C')!={'64':hashlib.sha256(c.runner_source(64).encode()).hexdigest()}:raise RuntimeError('Owned clone adaptation changed')
    return plan


c.verify_plan=verify_plan
_graph=c.graph


def configure_graph(g,bindings):
    namespace=dict(g.native.__dict__)
    exec(compile(prime_source(),str(BASE/'native_stack.py')+'::original-prime-header-witness','exec'),namespace)
    g.native.NativeStack.prime=namespace['prime']
    a=g.acquire;a.ROUND=HERE;a.REVISION=19
    a.EXPECTED_CANDIDATE_SHA256=bindings['candidate_sha256'];a.EXPECTED_BINARY_SHA256=bindings['binary_sha256'];a.EXPECTED_BUILD_RECEIPT_SHA256=bindings['build_receipt_sha256']
    verify=a.verify_identity
    def identity(root,folder=HERE):
        if Path(folder).resolve(strict=True)!=HERE.resolve(strict=True) or parent.sha(HERE/'independent-review-v19.json')!=bindings['independent_review_sha256']:raise ValueError('Only exact independently accepted candidate19')
        return verify(root,folder)
    a.verify_identity=identity
    prior=g.Stack
    class Stack(prior):
        def set_role(self,role):
            super().set_role(role)
            self.template['cache']['l3']['overlap_upstream']=role=='gateway'
        def snapshot(self,outdir,tag):
            if tag=='after' and hasattr(self,'_overlap_load_start'):
                quiescence(self,Path(outdir))
            return super().snapshot(outdir,tag)
    g.Stack=Stack
    return g


def prime_source():
    source=(BASE/'native_stack.py').read_text('utf-8')
    node=next(n for n in ast.parse(source).body if isinstance(n,ast.ClassDef) and n.name=='NativeStack')
    prime=next(n for n in node.body if isinstance(n,ast.FunctionDef) and n.name=='prime')
    method=textwrap.dedent('\n'.join(source.splitlines()[prime.lineno-1:prime.end_lineno])+'\n')
    before='"response_sha256": hashlib.sha256(raw).hexdigest(), "sse_done": complete})'
    after='"response_sha256": hashlib.sha256(raw).hexdigest(), "sse_done": complete, "response_request_id": next((str(v) for k,v in headers.items() if str(k).lower()=="x-request-id"),None)})'
    return parent.once(method,before,after)


def graph():return configure_graph(_graph(),parent.read(PLAN)['candidate_binding'])
c.graph=graph


def verify_config(acquire,batch,role):
    value=acquire.verify_actual_config(batch,'control-2ms')
    binding=parent.read(Path(batch)/'native/gateway-config-binding.json')
    with Path(binding['path']).open(encoding='utf-8') as handle:actual=acquire.YAML(typ='safe').load(handle)
    enabled=actual['cache']['l3'].get('overlap_upstream')
    if type(enabled) is not bool or enabled!=(role=='gateway'):raise RuntimeError('Actual per-role overlap flag mismatch')
    normalized=acquire.normalized_config(actual,parent.read(Path(batch)/'native/ready.json')['ports'])
    normalized['cache']['l3'].pop('overlap_upstream')
    value.update(role=role,overlap_upstream=enabled,normalized_except_overlap_sha256=hashlib.sha256(json.dumps(normalized,sort_keys=True,separators=(',',':')).encode()).hexdigest())
    return value
c._VERIFY_CONFIG=verify_config


def headroom(available):return {'admitted':type(available) is int and available>=HEADROOM,'available_memory_bytes':available,'required_memory_bytes':HEADROOM}
def require_headroom(root,path):
    if Path(root).resolve(strict=True)!=ROOT.resolve(strict=True) or not Path(path).resolve().is_relative_to(ROOT.resolve(strict=True)):raise ValueError('Exact owned O/O receipt only')
    value={**headroom(c.psutil.virtual_memory().available),'at_utc':parent.utc()};parent.write_new(path,value)
    if not value['admitted']:raise RuntimeError('Prospective12GiB headroom denied')
    return value


_runner_source=c.runner_source
def runner_source(concurrency=64):
    source=_runner_source(concurrency)
    source=parent.once(source,"            window['snapshot_failure'] = repr(error)","            window['snapshot_failure'] = repr(error)\n            window.update(state='failed', cost_incomplete=True, forced_or_unverified_terminal_cost=True)")
    anchor='            proc = subprocess.Popen(argv, cwd=out, env=environment(out), stdout=stdout, stderr=stderr,'
    return parent.once(source,anchor,'            _NATIVE_START_HEADROOM(root, out / "native-start-headroom.json")\n            stack._overlap_load_start=time.monotonic()\n'+anchor)
c.runner_source=runner_source
_local_runner=c.local_runner
def local_runner(root,concurrency=64):
    module=_local_runner(root,concurrency);module._NATIVE_START_HEADROOM=require_headroom;return module
c.local_runner=local_runner


def quiescence(stack,batch):
    path=batch/'backend-quiescence-polls.jsonl';receipt=batch/'backend-quiescence.json'
    if path.exists() or receipt.exists():raise FileExistsError('Retain previous quiescence evidence')
    began=time.monotonic();polls=0;passed=False;failure=None;last=None
    try:
        with path.open('x',encoding='utf-8') as handle:
            while True:
                remaining=min(QUIET['seconds']-(time.monotonic()-began),QUIET['arm_outer_seconds']-(time.monotonic()-stack._overlap_load_start))
                if remaining<=0:raise RuntimeError('Real backend quiescence bounded wait exhausted')
                code,headers,raw=stack._request(f"http://127.0.0.1:{stack._ports['mock']}/admin/status",timeout=min(2,remaining))
                if code!=200:raise RuntimeError('Mock quiescence status not200')
                status=json.loads(raw);last=status;polls+=1
                received=time.monotonic()
                q_elapsed=received-began;arm_elapsed=received-stack._overlap_load_start
                within=q_elapsed<QUIET['seconds'] and arm_elapsed<QUIET['arm_outer_seconds']
                row={'at_utc':parent.utc(),'observed_monotonic_ns':time.monotonic_ns(),'status':status,
                    'received_quiescence_elapsed_seconds':q_elapsed,'received_arm_elapsed_seconds':arm_elapsed,
                    'within_frozen_deadlines':within}
                handle.write(json.dumps(row,separators=(',',':'))+'\n');handle.flush()
                if not within:raise RuntimeError('Quiescence response returned beyond frozen10s/arm240s deadline')
                keys=('inflight','waiting','decoding_tokens')
                if any(type(status.get(k)) is not int or status[k]<0 for k in keys):raise RuntimeError('Actual backend occupancy unknown')
                if all(status[k]==0 for k in keys):passed=True;break
                time.sleep(min(QUIET['poll_seconds'],max(0,remaining)))
    except Exception as error:
        failure=repr(error)
    value={'schema':'real_Mock_quiescence_before_stop_v1','passed':passed,'before_Mock_stop':True,
        'forced_or_stop_to_reduce_work':False,'forced_or_unverified_terminal_cost':not passed,'failure':failure,
        'polls':polls,'actual_wall_seconds':time.monotonic()-began,'last_observed_status':last,
        'unknown_actual_work_units':None,'precise_remote_lifetimes':None,
        'poll_log':{'path':str(path),'sha256':parent.sha(path)}}
    parent.write_new(receipt,value)
    if not passed:raise RuntimeError('INVALID cost-incomplete quiescence; stop next arm; retain bounded owned cleanup')
    return value


_preflight=c.preflight
def preflight(concurrency=64,root=ROOT,remaining=None):
    conflicts=[p.info for p in c.psutil.process_iter(['pid','name']) if (p.info['name'] or '').lower() in {'go.exe','compile.exe','link.exe','aiperf.exe'}]
    if conflicts:raise RuntimeError('Build/test/native interference before capture:'+repr(conflicts))
    result=_preflight(concurrency,root,remaining)
    require_headroom(root,Path(root)/f'headroom-preflight-{c.tag(concurrency)}-{result["remaining_arms"]}-{time.time_ns()}.json')
    return result
c.preflight=preflight


def prepare():
    old=sealed.verify_plan()
    short_root_binding();oo_prerequisite_binding()
    if ROOT.exists() or PLAN.exists():raise FileExistsError('Never overwrite/retry frozen O/O namespace')
    ledger=parent.sha(BASE/'load-ledger.jsonl');candidate=parent.read(HERE/'candidate-v19.json')
    b={'candidate_sha256':parent.sha(HERE/'candidate-v19.json'),'binary_sha256':candidate['binary']['sha256'],
       'build_receipt_sha256':parent.sha(HERE/'build-receipt-v19.json'),'independent_review_sha256':parent.sha(HERE/'independent-review-v19.json')}
    g=configure_graph(_graph(),b)
    if g.bench.charged()!=INHERITED:raise RuntimeError('Expected inherited38762 before prospective freeze')
    g.acquire.verify_identity(HERE,HERE)
    if not g.acquire.build_temp_state(HERE)['empty_or_cleaned']:raise RuntimeError('Canonical build staging not empty')
    for path in [*(HERE/n for n in OWN),*AUX,CONTRACT]:
        if not path.is_file():raise RuntimeError('Owned source/fixture/contract missing')
    ROOT.parent.mkdir(exist_ok=True);ROOT.mkdir();data=ROOT/'data/c064';data.mkdir(parents=True)
    for name in ('requests.jsonl','labels.jsonl','workload-audit.json'):
        source=sealed.ROOT/'data/c064'/name;target=data/name
        with target.open('xb') as f:f.write(source.read_bytes())
        if parent.sha(source)!=parent.sha(target):raise RuntimeError('Frozen finite input copy changed')
    plan={'schema':'semantic_overlap_DO_plan_v19_r2_v1','state':'prospective_source_frozen_no_execution_admission',
        'scope':SCOPE,'root':str(ROOT),'tier':c.tier(64),'roles':['direct','gateway'],
        'new_native_arms':['direct','gateway'],'expected_windows':2,'overlap_upstream_by_role':{'direct':None,'gateway':True},
        'parent_plan_sha256':parent.sha(sealed.PLAN),'candidate_binding':b,
        'script_sha256':{**old['script_sha256'],'matrix-timed-v5-plan.json':parent.sha(sealed.PLAN),
            **{relative(p):parent.sha(p) for p in [*(HERE/n for n in OWN),*AUX,CONTRACT]}},
        'native_source_sha256':old['native_source_sha256'],'common_source_plan':old['common_source_plan'],'real_functional_probe':old['real_functional_probe'],
        'adapted_controller_sha256':hashlib.sha256(adapted_source().encode()).hexdigest(),
        'adapted_prime_metadata_sha256':hashlib.sha256(prime_source().encode()).hexdigest(),
        'adapted_runner_sha256_by_C':{'64':hashlib.sha256(c.runner_source(64).encode()).hexdigest()},
        'arm_prediction_bytes':450*1024**2,'pair_prediction_bytes':900*1024**2,'arm_charge_seconds':250,'pair_charge_seconds':500,
        'outer_seconds':240,'protected_hold_seconds':14640,'backend_capacity':1024,'inherited_charge_floor_seconds':INHERITED,
        'native_start_headroom_bytes':HEADROOM,'value_gates':gate.VALUE_GATES,'quiescence':QUIET,'Mock_cost_contract':contract_binding(),
        'short_namespace':short_root_binding(),'OO_prerequisite':oo_prerequisite_binding(),
        'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True,'prepare_runs_load_or_live_admission':False,
        'cost_scope':'Gateway all-attempt per-ID accounting unchanged. Direct native sent-header IDs join stages; four original anonymous primes close aggregate count/units only, with per-prime mapping unknown. Precise remote lifetimes remain unknown.',
        'limits':'Original per-arm/global/RAM/disk/live/source/cleanup gates unchanged. Same fresh original direct/Gateway topology; no archival refund or new candidate slot. Pair requires fresh full900MiB admission.'}
    parent.write_new(PLAN,plan);protocol=c.prepare(64,ROOT)
    if parent.sha(BASE/'load-ledger.jsonl')!=ledger:raise RuntimeError('Preparation changed load ledger')
    return protocol


def execute():
    state=c.execute(64,ROOT)
    data=ROOT/'data/c064/labels.jsonl';metrics={};costs={}
    for role in c.ROLES:
        batch=ROOT/'batches'/f'c064-{role}'
        result=parent.read(batch/'matrix-integrity-verification.json')
        metrics[role]=gate.metrics(batch,result,data)
        costs[role]=parent.read(batch/'overlap-cost-verification.json')
    value={'scope':SCOPE,'metrics':metrics,'value_gate':gate.value_gate(metrics['direct'],metrics['gateway']),
        'all_backend_costs':costs,'capture_integrity':state.get('capture_integrity'),'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True}
    parent.write_new(ROOT/'DO-value-and-cost-decision.json',value)
    return value


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('action',choices=('prepare','verify','preflight','run'));a=p.parse_args()
    if a.action=='prepare':value=prepare()
    elif a.action=='verify':value,_=c.verify_frozen(64,ROOT)
    elif a.action=='preflight':
        with c.graph().bench.dispatch_guard(SCOPE+'-preflight'):value=c.preflight(64,ROOT)
    else:value=execute()
    print(json.dumps({'action':a.action,'scope':SCOPE,'state':value.get('state'),'formal_pairs_added':0,'performance_valid':False}))
