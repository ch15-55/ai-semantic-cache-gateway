"""One64-request native plugin functional pilot. Import/prepare never dispatch."""
from __future__ import annotations
import argparse
import gzip
import hashlib
import inspect
import json
import os
from pathlib import Path
import time
import traceback
import types
import psutil
import bench
import acquire_timeout_diagnostic_v4 as frozen
import acquire_timeout_diagnostic_runner_v4 as frozen_runner
from admission import LIMITS,check
from artifact_storage import seal
from helpers import save,sha,utc
from storage_inventory import inventory,frozen_roots

BASE=Path(__file__).resolve().parent
DEFAULT_ROOT=BASE/'native-end-pilot-001'
PLAN_PATH=BASE/'native-end-functional-pilot-plan.json'
PACKAGE=BASE/'native-record-end-observer-v2'
COUNT,CONCURRENCY,WORKERS=64,1024,16
ROLE='control-2ms'
CASE='acquire-'+ROLE
SCOPE='nonscore_native_end_functional_pilot'
CHARGE,FORMAL_HOLD,INHERITED_CHARGED=250,14640,32512
PREDICTION_MIB={'fresh_dependencies_DB':96,'raw_inputs_native_exports_logs':32,'bounded_pre_post_snapshots':32,
    'strict_verification_and_scalar':24,'native_end_sidecars_and_metadata':33,'live_inventory_histories':16,
    'bounded_aux_HTTP_error_bodies':24,'audit_reserve':112,'finish_reserve':64,'headroom':17}
PREDICTION=sum(PREDICTION_MIB.values())*1024**2
WALL_FORECAST=2000
EXPECTED_GATE_SHA='b95923618242f0cde05fbfa0325c2185c147c960c7c136c66bea05a3905aea14'


def read(path):return json.loads(Path(path).read_text(encoding='utf-8'))
def write_new(path,value):
    with Path(path).open('x',encoding='utf-8') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
def validate_root(root):
    root=Path(root).resolve()
    if root!=DEFAULT_ROOT.resolve():raise ValueError('Only exact owned native-end-pilot-001 is authorized')
    if (root/'dispatch-lock.json').exists():raise RuntimeError('Consumed pilot is never repeated')
    return root


def prefix_inputs(source,labels,destination,label_destination):
    contents=[]
    for path in (source,labels):
        with Path(path).open('rb') as f:lines=[f.readline() for _ in range(COUNT)]
        if any(not line or not line.endswith(b'\n') for line in lines):raise ValueError('Frozen64 prefix incomplete; no recycle')
        contents.append(lines)
    for i,(raw,label) in enumerate(zip(*contents,strict=True)):
        cohort='NEW' if i%2==0 else 'REPEAT';identity=f'{cohort}-{i//2:05d}'
        if json.loads(raw).get('session_id')!=identity or json.loads(label).get('session_id')!=identity or json.loads(label).get('cohort')!=cohort:
            raise ValueError('Mechanical64 identity/order/50-50 mismatch')
    for path,lines in zip((destination,label_destination),contents,strict=True):
        with Path(path).open('xb') as f:f.writelines(lines)
    return {'requests':COUNT,'cohorts':{'NEW':32,'REPEAT':32},'input_sha256':sha(destination),'labels_sha256':sha(label_destination)}


def validate_native_cli(argv):
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    _,bound,unused=app.parse_args(argv[2:],exit_on_error=False,print_error=False)
    cli=bound.arguments['cli_config'];cfg=resolve_config(cli,cli.config_file).benchmark
    phases=cfg.get_profiling_phases();dataset=cfg.get_default_dataset()
    if unused or len(phases)!=1 or str(phases[0].type)!='concurrency' or phases[0].requests!=COUNT or phases[0].concurrency!=CONCURRENCY or cfg.runtime.workers!=WORKERS or phases[0].duration is not None or phases[0].sessions is not None or phases[0].prefill_concurrency is not None or str(dataset.format)!='mooncake_trace' or str(dataset.sampling)!='sequential' or cli.disable_auto_fixed_schedule is not True or str(dataset.cache_bust.target)!='none':
        raise RuntimeError('Native64/C1024/workers16 offline parser contract failed; never lower C automatically')
    return {'phase':phases[0].model_dump(mode='json',exclude_none=True),'workers':cfg.runtime.workers,'format':str(dataset.format),'sampling':str(dataset.sampling),'offline_only':True,'configured_C_not_actual':True}


def adapted_runner_source():
    source=Path(frozen_runner.__file__).read_text(encoding='utf-8')
    replacements={
        'count, concurrency, workers = (8192, 1024, 16) if pilot else (65536, 1024, 16)':
        'count, concurrency, workers = (64, 1024, 16) if pilot else (65536, 1024, 16)',
        "'scope': 'nonscore_acquire_timeout_diagnostic'":"'scope': 'nonscore_native_end_functional_pilot'"}
    for before,after in replacements.items():
        if source.count(before)!=1:raise RuntimeError('Frozen runner adaptation anchor changed')
        source=source.replace(before,after)
    return source


def overlay_environment(original,out):
    env=original(out)
    original_path=env.get('PYTHONPATH','')
    env['PYTHONPATH']=str(PACKAGE)+(os.pathsep+original_path if original_path else '')
    env['ROUTECACHE_NATIVE_END_OBSERVER_V1']='1'
    return env


def local_runner(root):
    # A fresh module namespace owns all collector state; never patch old module globals/functions.
    module=types.ModuleType('_owned_native_end_functional_runner')
    module.__file__=str(Path(__file__).resolve())
    exec(compile(adapted_runner_source(),module.__file__+'::runner','exec'),module.__dict__)
    original=module.environment
    module.environment=lambda out:overlay_environment(original,out)
    module.ROOT=Path(root)
    module.reset_live_inventory_action(root)
    return module


def verify_plan():
    plan=read(PLAN_PATH)
    for name,digest in plan['script_sha256'].items():
        if sha(BASE/name)!=digest:raise RuntimeError('Frozen pilot source/helper changed: '+name)
    for name,digest in plan['native_observation_source_sha256'].items():
        if sha(Path(name))!=digest:raise RuntimeError('Native read-marker assignment/transfer source changed: '+name)
    if sha(PACKAGE/'plan.json')!=plan['observer_plan_sha256']:raise RuntimeError('Observer plan changed')
    observer_review=read(PACKAGE/'independent-review.json')
    if observer_review.get('accepted') is not True or sha(PACKAGE/'independent-review.json')!=plan['observer_review_sha256']:
        raise RuntimeError('Observer independent acceptance changed')
    if sha(BASE/'record_end_observation_gate_v2.py')!=EXPECTED_GATE_SHA:raise RuntimeError('Exact gatev2 changed')
    gate_review=BASE/'record-end-observation-gate-v2-independent-review.json'
    if sha(gate_review)!=plan['gate_review_sha256'] or read(gate_review).get('accepted') is not True:
        raise RuntimeError('Mandatory gate independent acceptance changed')
    return plan


def prepare(root=DEFAULT_ROOT):
    root=validate_root(root);plan=verify_plan()
    if root.exists():raise FileExistsError('Keep all existing pilot roots/protocols; never overwrite')
    identity=frozen.verify_identity(root)
    parent,scripts=frozen.collection_sources()
    root.mkdir()
    prefix=prefix_inputs(BASE/'requests.jsonl',BASE/'labels.jsonl',root/'requests.jsonl',root/'labels.jsonl')
    preview=frozen_runner.command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline'},root/'preview',root/'requests.jsonl',COUNT,CONCURRENCY,WORKERS)
    parsed=validate_native_cli(preview)
    protocol={'schema':'native_end_functional_pilot_v1','scope':SCOPE,'score_eligible':False,'formal_acceptance':False,
        'single_enabled_Gateway_window_only':True,'requests_per_arm':COUNT,'planned_cohorts':prefix['cohorts'],
        'concurrency':CONCURRENCY,'capacity':CONCURRENCY,'workers':WORKERS,'expected_windows':1,
        'input_sha256':prefix['input_sha256'],'workload_sha256':prefix['input_sha256'],'labels_sha256':prefix['labels_sha256'],
        'candidate':identity,'configuration_overlay':frozen.OVERLAY,'acquire_timeout_ms':2,
        'four_primes_excluded':True,'prefix_selection':'Mechanical unchanged first64 original binary input/label lines, no shuffle/pool/recycle',
        'native_cli':preview,'native_cli_resolved':parsed,'script_sha256':{**scripts,**plan['script_sha256']},
        'native_export_source_sha256':parent['native_export_source_sha256'],
        'observer_plan_sha256':plan['observer_plan_sha256'],'observer_review_sha256':plan['observer_review_sha256'],
        'functional_plan_sha256':sha(PLAN_PATH),'adapted_runner_sha256':hashlib.sha256(adapted_runner_source().encode()).hexdigest(),
        'additional_environment':{'ROUTECACHE_NATIVE_END_OBSERVER_V1':'1','PYTHONPATH':'prepend owned plugin, preserve existing io_shim'},
        'whole_prediction_bytes':PREDICTION,'prediction_breakdown_mib':PREDICTION_MIB,'pure_load_charge_seconds':CHARGE,
        'formal_hold_seconds':FORMAL_HOLD,'auxiliary_wall_forecast_seconds':WALL_FORECAST,
        'limits':LIMITS,'actual_HTTP_concurrency':'Unmeasured;64 requests cannot establish continuous1024',
        'read_marker_scope':'consumer SSE reader loop exhausted+parser remainder handled, still insideHTTP contexts; not fullHTTPcallreturn/creditcycle'}
    write_new(root/'protocol.json',protocol)
    return protocol


def verify_frozen(root):
    verify_plan();protocol=read(root/'protocol.json')
    if protocol.get('scope')!=SCOPE or protocol.get('requests_per_arm')!=64 or protocol.get('expected_windows')!=1 or protocol.get('observer_plan_sha256')!=sha(PACKAGE/'plan.json'):
        raise RuntimeError('Pilot frozen protocol mismatch')
    if sha(root/'requests.jsonl')!=protocol['input_sha256'] or sha(root/'labels.jsonl')!=protocol['labels_sha256']:
        raise RuntimeError('Frozen64 workload changed')
    bench.verify_scripts(protocol);frozen.verify_identity(root)
    return protocol


def preflight(root=DEFAULT_ROOT):
    root=validate_root(root);protocol=verify_frozen(root)
    review=read(root/'controller-review.json')
    if review.get('accepted') is not True or review.get('protocol_sha256')!=sha(root/'protocol.json') or review.get('functional_plan_sha256')!=sha(PLAN_PATH):
        raise RuntimeError('Exact pilot controller/protocol independent acceptance missing')
    staging=frozen.build_temp_state(frozen.ROUND)
    if staging['empty_or_cleaned'] is not True:raise RuntimeError('Owned build staging not empty')
    stock=inventory(frozen_roots(BASE/'constraints-audit.json'));charged=bench.charged()
    if stock['errors'] or charged<INHERITED_CHARGED:raise RuntimeError('Incomplete inventory/ledger regression')
    verdict=check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],projected_bytes=PREDICTION,
        available_memory_bytes=psutil.virtual_memory().available,free_disk_bytes=psutil.disk_usage(BASE.anchor).free,
        charged_seconds=charged,reserved_seconds=CHARGE+FORMAL_HOLD,candidate_slots_consumed=3,candidate_slot=3)
    verdict.update(at_utc=utc(),scope=SCOPE,inventory=stock,charged_seconds=charged,charge_seconds=CHARGE,
        prediction_bytes=PREDICTION,prediction_breakdown_mib=PREDICTION_MIB,formal_hold_seconds=FORMAL_HOLD,
        protocol_sha256=sha(root/'protocol.json'),controller_review_sha256=sha(root/'controller-review.json'),score_eligible=False)
    save(root/'admission.json',verdict)
    if verdict['admitted'] is not True:raise RuntimeError('Functional pilot denied: '+repr(verdict['failures']))
    return verdict


def closed_expected_UUIDs(batch):
    strict=read(batch/'independent-verification.json')
    if strict.get('passed') is not True or strict.get('expected_count')!=COUNT or strict.get('counts',{}).get('successful_complete')!=COUNT:
        raise RuntimeError('Original strict ID/SSE verification has not passed')
    expected={};labels=set()
    with gzip.open(batch/'artifacts/profile_export_raw.jsonl.gz','rt',encoding='utf-8') as f:
        for line in f:
            row=json.loads(line);meta=row['metadata'];uuid=meta.get('x_request_id');label=meta.get('conversation_id');start=row.get('start_perf_ns')
            if not uuid or uuid in expected or label in labels or type(start) is not int or start<=0:
                raise RuntimeError('Closed native expected UUID/start population invalid')
            expected[uuid]=start;labels.add(label)
    planned={json.loads(line)['session_id'] for line in (batch.parents[1]/'labels.jsonl').read_text(encoding='utf-8').splitlines()}
    if len(expected)!=COUNT or labels!=planned:raise RuntimeError('Closed raw UUID/labels differ from full fixed64')
    return expected


def native_parent_closure(batch):
    """Mandatory parent gate: registry self-report alone cannot prove quiescence."""
    window=read(batch/'window.json')
    if window.get('state')!='complete' or window.get('exit_code')!=0 or window.get('owned_children_still_alive')!=[]:
        raise RuntimeError('Original native client has not closed cleanly')
    identities=set()
    resource_path=batch/'resources.jsonl'
    parsed_resources=hashlib.sha256()
    with resource_path.open('rb') as f:
        for line in f:
            parsed_resources.update(line)
            for process in json.loads(line).get('processes',[]):
                if process.get('role')=='aiperf_client':identities.add((process['pid'],process['create_time']))
    parent=window.get('aiperf_pid');parents=[r for r in identities if r[0]==parent]
    if len(parents)!=1:raise RuntimeError('Native root PID lacks unique actual observed creation identity')
    registry_path=batch/'artifacts/native-record-end-v1/registry.json'
    with registry_path.open('rb') as f:registry_bytes=f.read(4097)
    if len(registry_bytes)>4096:raise RuntimeError('Observer registry exceeds frozen metadata cap')
    registry=json.loads(registry_bytes)
    writers=registry.get('writers')
    if registry.get('valid') is not True or not isinstance(writers,list) or not 1<=len(writers)<=4:
        raise RuntimeError('Observer registry cannot establish a bounded writer population')
    for writer in writers:
        if (writer.get('pid'),writer.get('create_time')) not in identities:
            raise RuntimeError('Observer writer lacks matching actual native resource identity')
    observations=[]
    for pid,created in sorted(identities):
        try:
            current=psutil.Process(pid).create_time()
            if current==created:raise RuntimeError('An original native process is still alive')
            state='PID_reused_original_exited'
        except psutil.NoSuchProcess:state='PID_absent_original_exited'
        except psutil.AccessDenied as error:raise RuntimeError('Native process closure remains unknown') from error
        observations.append({'pid':pid,'create_time':created,'state':state})
    if sha(resource_path)!=parsed_resources.hexdigest():raise RuntimeError('Native resource evidence changed during closure proof')
    return {'passed':True,'scope':'All actual resource-observed native client identities and every registry writer quiescent; no process was stopped here',
        'native_root_pid':parent,'actual_native_identities':observations,'registry_writers':writers,
        'resources_sha256':parsed_resources.hexdigest(),'registry_path':str(registry_path.resolve()),
        'registry_sha256':hashlib.sha256(registry_bytes).hexdigest(),
        'limitation':'Resource sampling is not a universal process-creation trace. Missing writer identity fails; it is never guessed from a PID or zero survivor list.'}


def bind_parent_closure_to_gate(closure,gate):
    if gate.get('source_artifact_sha256',{}).get(closure['registry_path'])!=closure['registry_sha256']:
        raise RuntimeError('Gate parsed a different registry than the closed native parent proof')


def execute(root=DEFAULT_ROOT):
    root=validate_root(root)
    with bench.dispatch_guard(SCOPE):
        preflight(root);protocol=verify_frozen(root)
        write_new(root/'dispatch-lock.json',{'pid':os.getpid(),'create_time':psutil.Process().create_time(),'at_utc':utc(),
            'protocol_sha256':sha(root/'protocol.json'),'single_window_consumed':True})
        state={'scope':SCOPE,'state':'preparing','completed_windows':0,'expected_windows':1,'score_eligible':False,'started_at_utc':utc()}
        save(root/'checkpoint.json',state)
        bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION',phase=SCOPE,path=str(root),charged_seconds=CHARGE,
            charged_total_seconds=bench.charged()+CHARGE,rule='Single native240s outer+10s precharged250,no refunds; samefourprimes/setup/drain/audit wall separate;hold14640unchanged')
        stack=None;started=time.monotonic()
        try:
            verify_frozen(root);bench.live_arm_admission(root,CASE+'-setup',PREDICTION)
            stack=frozen.AcquireStack(root,capacity=CONCURRENCY,base_name='nc');stack.start_dependencies()
            bench.live_arm_admission(root,CASE,PREDICTION)
            runner=local_runner(root);runner.run_arm(stack,root,ROLE,root/'requests.jsonl',state,pilot=True)
            frozen.close_role_stack(stack,ROLE);stack=None
            batch=root/'batches'/CASE
            bench.native_complete(batch,COUNT)
            config=frozen.verify_actual_config(batch,ROLE);save(batch/'observer-config-verification.json',config)
            bench.final_resources(batch);frozen.final_role_resources(batch,root/'nc')
            verify_frozen(root);seal(batch);bench.independent_window(batch,'l3',COUNT)
            verify_frozen(root)
            closure=native_parent_closure(batch)
            write_new(batch/'native-observer-parent-closure.json',closure)
            from record_end_observation_gate_v2 import verify
            gate=verify(batch/'artifacts/native-record-end-v1',closed_expected_UUIDs(batch),expected_count=COUNT)
            write_new(batch/'record-end-observation-verification.json',gate)
            bind_parent_closure_to_gate(closure,gate)
            if gate.get('passed') is not True:raise RuntimeError('Mandatory native end sidecar gate failed')
            bench.final_resources(batch);frozen.final_role_resources(batch,root/'nc');verify_frozen(root)
            state.update(state='complete',completed_windows=1,capture_integrity=True,
                functional_result='real_native_hook64covered_zeroerrors; no performance_acceptance',native_observer_gate_passed=True)
        except Exception as error:
            state.update(state='incomplete',failure=repr(error),traceback=traceback.format_exc());raise
        finally:
            if stack is not None:
                try:frozen.close_role_stack(stack,ROLE)
                except Exception as error:state.update(state='incomplete',cleanup_failure=repr(error))
            state['finished_at_utc']=utc();save(root/'checkpoint.json',state)
            save(root/'auxiliary-wall.json',{'actual_phase_seconds':time.monotonic()-started,'forecast_seconds':WALL_FORECAST,
                'pure_load_precharge_seconds':CHARGE,'formal_hold_seconds':FORMAL_HOLD,'scope':'Whole functional pilot, not score'})
            bench.event(event='PHASE_CLOSED',phase=SCOPE,path=str(root),state=state['state'],failure=state.get('failure'),completed_windows=state['completed_windows'])
        return state


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('action',choices=('prepare','preflight','run'))
    args=parser.parse_args()
    if args.action=='prepare':result=prepare()
    elif args.action=='preflight':
        with bench.dispatch_guard(SCOPE+'-preflight'):result=preflight()
    else:result=execute()
    print(json.dumps({'action':args.action,'state':result.get('state'),'scope':SCOPE,'no_performance_acceptance':True}))
