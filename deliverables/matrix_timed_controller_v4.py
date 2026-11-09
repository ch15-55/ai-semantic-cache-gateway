"""Owned native60 continuation controller; v1 artifacts are immutable. Import/prepare never dispatch."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
import traceback
import types
import psutil
from admission import LIMITS, TARGETS, check
from helpers import save, sha, utc
from storage_inventory import inventory, frozen_roots
from artifact_storage import seal
import native_end_functional_pilot as parent_gate

BASE=Path(__file__).resolve().parent
ROOT=BASE/'matrix-001'
PLAN=BASE/'matrix-timed-v4-plan.json'
PACKAGE=BASE/'native-record-end-observer-v2'
PHASE_SHIM=BASE/'phase-log-tap-v1/io_shim_v2'
SCOPE='exploratory_native_timed_matrix_v4'
ARM_PREDICTION=450*1024**2
HOLD,CHARGE,INHERITED=14640,250,34262
ROLES=('direct','gateway')
LEVELS=(1,2,4,8,16,32,64)


def read(path):return json.loads(Path(path).read_text(encoding='utf-8'))
def write_new(path,value):
    with Path(path).open('x',encoding='utf-8') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
def tier(c):
    if type(c) is not int or c not in LEVELS:raise ValueError('Unsupported client concurrency')
    return {'C':c,'workers':min(c,16),'record_processors':4,'cap':min(600*c,6000),'duration':60,'grace':120}
def tag(c):
    tier(c)
    return 'c001-resume-v4' if c==1 else f'c{c:03d}-v4'

def roles(c):
    tier(c)
    return ('gateway',) if c==1 else ROLES

def paths(root=ROOT,c=1):
    spec=tier(c)
    if Path(root).resolve()!=ROOT.resolve():raise ValueError('Only exact owned matrix root is authorized')
    root=Path(root).resolve()
    for path in (root,root/'data',root/f'data/c{c:03d}',root/f'c{c:03d}'):
        if path.exists() and (path.is_symlink() or getattr(path.stat(),'st_file_attributes',0)&1024):raise ValueError('Reparse task root')
    return root,root/f'data/c{c:03d}',root/f'protocol-{tag(c)}.json'

def recovery_binding(root,plan):
    binding=plan.get('c001_direct_recovery')
    receipt=root/'c001-direct-offline-recovery-v1.json'
    review=root/'c001-direct-offline-recovery-v1-independent-review.json'
    if not isinstance(binding,dict) or binding.get('receipt_path')!=str(receipt) or binding.get('review_path')!=str(review):raise RuntimeError('Exact C1 direct recovery paths required')
    if sha(receipt)!=binding.get('receipt_sha256') or sha(review)!=binding.get('review_sha256'):raise RuntimeError('Frozen C1 recovery/review bytes changed')
    value,accepted=read(receipt),read(review)
    helper=sha(BASE/'matrix_c1_direct_recovery_v1.py');verifier=sha(BASE/'matrix_timed_verify_v2.py')
    if (value.get('passed') is not True or value.get('scope')!='offline_recovery_of_existing_C1_direct_only'
        or accepted.get('accepted') is not True or accepted.get('receipt_sha256')!=sha(receipt)
        or accepted.get('recovery_source_sha256')!=helper or accepted.get('verifier_v2_sha256')!=verifier):raise RuntimeError('C1 direct recovery lacks exact independent acceptance')
    originals=value.get('immutable_original_sha256')
    required={str(root/name) for name in ('protocol-c001.json','checkpoint.json','dispatch-c001.json')}
    required.update(str(root/'batches/c001-direct'/name) for name in ('window.json','launch.json','native/closed.json','resources.jsonl','artifacts/profile_export_aiperf.json','artifacts/profile_export_raw.jsonl.gz','artifacts/profile_export.jsonl.gz'))
    if not isinstance(originals,dict) or not required.issubset(originals):raise RuntimeError('Full original D source freeze is missing')
    for name,digest in originals.items():
        if not Path(name).is_absolute() or Path(name).resolve()==(BASE/'load-ledger.jsonl').resolve() or sha(Path(name))!=digest:raise RuntimeError('Original D immutable evidence changed or ledger incorrectly frozen')
    for field,name in (('original_protocol_sha256','protocol-c001.json'),('original_checkpoint_sha256','checkpoint.json'),('original_dispatch_sha256','dispatch-c001.json')):
        if value.get(field)!=sha(root/name):raise RuntimeError('Original recovery source binding changed')
    # The old dispatch/failure and source exports are never promoted or rewritten.
    if read(root/'checkpoint.json').get('state')!='incomplete' or not (root/'dispatch-c001.json').is_file():raise RuntimeError('Retained C1 failure/dispatch identity missing')
    return {'receipt_path':str(receipt),'receipt_sha256':sha(receipt),'review_path':str(review),'review_sha256':sha(review),
        'original_protocol_sha256':sha(root/'protocol-c001.json'),'original_checkpoint_sha256':sha(root/'checkpoint.json'),
        'original_dispatch_sha256':sha(root/'dispatch-c001.json'),'recovery_source_sha256':helper,'verifier_v2_sha256':verifier}


def once(source,before,after):
    if source.count(before)!=1:raise RuntimeError('Frozen adaptation anchor changed: '+before[:80])
    return source.replace(before,after)
def clone(name,filename,bindings=None,removals=()):
    source=(BASE/filename).read_text(encoding='utf-8')
    for line in removals:source=once(source,line,'')
    module=types.ModuleType(name);module.__file__=str(BASE/filename)
    module.__dict__.update(bindings or {})
    exec(compile(source,module.__file__+'::matrix-owned','exec'),module.__dict__)
    return module


def graph():
    # Every mutable module namespace is owned here; original ASSETS/runner globals stay untouched.
    native=clone('_matrix_native_v1','native_stack.py')
    bench=clone('_matrix_bench_v1','bench.py',{'native_stack':native},('import native_stack\n',))
    connection=clone('_matrix_connection_v1','connection_diagnostic.py',{'native_stack':native,'bench':bench},
                     ('import native_stack\n','import bench\n'))
    acquire=clone('_matrix_acquire_v1','acquire_timeout_diagnostic_v4.py',
                  {'native_stack':native,'bench':bench,'connection':connection},
                  ('import native_stack\n','import bench\n','import connection_diagnostic as connection\n'))
    class MatrixStack(acquire.AcquireStack):
        def __init__(self,root,capacity=1024,base_name='nc',*,owner_root):
            state_root=Path(root).resolve(strict=True);owner=Path(owner_root).resolve(strict=True)
            if state_root.parent!=owner or state_root.name not in {f'c{n:03d}' for n in LEVELS} or not owner.is_relative_to(BASE.resolve()):raise ValueError('Exact short tier state root and explicit owner required')
            super().__init__(state_root,capacity=capacity,base_name=base_name)
            # Keep actual dependency state under the short tier base; HTTP batch outputs remain owned by outer matrix root.
            self.root=owner
        def set_role(self,role):
            if role not in ROLES:raise ValueError('Only direct/gateway arms')
            self.matrix_role=role
            super().set_role('control-2ms')
        def start_arm(self,arm,outdir,case_id):
            if self.capacity!=1024 or arm!=('baseline' if self.matrix_role=='direct' else 'l3'):
                raise RuntimeError('Backend resource or arm drift')
            if arm=='baseline':return connection.DiagnosticStack.start_arm(self,arm,outdir,case_id)
            return super().start_arm(arm,outdir,case_id)
    return types.SimpleNamespace(native=native,bench=bench,acquire=acquire,Stack=MatrixStack)


def timed_command(info,out,inputs,count=600,concurrency=1,workers=1):
    import acquire_timeout_diagnostic_runner_v4 as frozen
    spec=tier(concurrency)
    if type(count) is not int or type(workers) is not int or (count,workers)!=(spec['cap'],spec['workers']):raise ValueError('Frozen tier count/workers drift')
    argv=frozen.command(info,out,inputs,count,concurrency,workers)
    argv[argv.index('--log-level')+1]='NOTICE'
    return argv+['--benchmark-duration','60','--benchmark-grace-period','120']

def validate_cli(argv,c=1):
    from aiperf.cli_commands.profile import app
    from aiperf.config.flags.resolver import resolve_config
    spec=tier(c)
    _,bound,unused=app.parse_args(argv[2:],exit_on_error=False,print_error=False)
    cli=bound.arguments['cli_config'];cfg=resolve_config(cli,cli.config_file).benchmark
    phases=cfg.get_profiling_phases();p=phases[0];ds=cfg.get_default_dataset()
    if (unused or len(phases)!=1 or str(p.type)!='concurrency' or (p.requests,p.concurrency,p.duration,p.grace_period)!=(spec['cap'],c,60,120)
        or p.sessions is not None or p.prefill_concurrency is not None or p.adaptive_scale
        or cfg.runtime.workers!=spec['workers'] or cfg.runtime.record_processors!=4 or str(cli.log_level)!='NOTICE'
        or str(ds.sampling)!='sequential' or str(ds.format)!='mooncake_trace'
        or not cli.disable_auto_fixed_schedule or str(ds.cache_bust.target)!='none'):
        raise RuntimeError('Native timed tier CLI drift')
    return {'passed':True,'phase':p.model_dump(mode='json',exclude_none=True),'workers':spec['workers'],'record_processors':4,'offline_only':True}

def runner_source(c=1):
    spec=tier(c)
    source=(BASE/'acquire_timeout_diagnostic_runner_v4.py').read_text(encoding='utf-8')
    substitutions={
        "if role not in ('control-2ms', 'treatment-8ms'):":"if role not in ('direct', 'gateway'):",
        "arm = 'l3'":"arm = 'baseline' if role == 'direct' else 'l3'",
        "case = 'acquire-' + role":f"case = 'c{c:03d}-' + role",
        'count, concurrency, workers = (8192, 1024, 16) if pilot else (65536, 1024, 16)':f"count, concurrency, workers = ({spec['cap']}, {c}, {spec['workers']})",
        "'scope': 'nonscore_acquire_timeout_diagnostic'":"'scope': 'exploratory_native_timed_matrix_v4'",
        "'acquire_timeout_ms': 2 if role == 'control-2ms' else 8":"'acquire_timeout_ms': 2 if role == 'gateway' else None",
        'elapsed > (240 if pilot else 900)':'elapsed > 240',
        "root / 'aggregate-live-inventory-history.jsonl'":f"root / 'c{c:03d}' / 'aggregate-live-inventory-history-v2.jsonl'"}
    for before,after in substitutions.items():source=once(source,before,after)
    checkpoint="root / 'checkpoint.json'"
    if source.count(checkpoint)!=2:raise RuntimeError('Frozen checkpoint adaptation anchor changed')
    return source.replace(checkpoint,f"root / 'checkpoint-{tag(c)}.json'")

def local_runner(root,c=1):
    module=types.ModuleType(f'_matrix_runner_v4_c{c:03d}');module.__file__=str(Path(__file__))
    exec(compile(runner_source(c),str(Path(__file__))+'::runner','exec'),module.__dict__)
    original=module.environment
    def environment(out):
        env=original(out);env['PYTHONPATH']=str(PHASE_SHIM)+os.pathsep+str(PACKAGE)+(os.pathsep+env['PYTHONPATH'] if env.get('PYTHONPATH') else '')
        env['ROUTECACHE_NATIVE_END_OBSERVER_V1']='1';env['ROUTECACHE_NATIVE_PHASE_LOG_V1']='1';return env
    module.environment=environment;module.command=timed_command;module.ROOT=Path(root)
    module.reset_live_inventory_action(root)
    return module


def verify_plan():
    plan=read(PLAN)
    if (plan.get('schema')!='matrix_timed_continuation_plan_v4' or plan.get('scope')!=SCOPE
        or plan.get('arm_prediction_bytes')!=ARM_PREDICTION or plan.get('protected_hold_seconds')!=HOLD
        or plan.get('all_tier_schema')!=[tier(c) for c in LEVELS] or plan.get('arm_charge_seconds')!=CHARGE
        or plan.get('outer_seconds')!=240 or plan.get('backend_capacity')!=1024 or plan.get('inherited_charge_floor_seconds')!=INHERITED):raise RuntimeError('Plan resource/identity drift')
    required={'matrix_timed_controller_v4.py','test_matrix_timed_controller_v4.py','matrix_timed_verify_v2.py','matrix_timed_verify_v4.py','native_phase_log_gate_v1.py','matrix_c1_direct_recovery_v1.py','matrix_workload_v1.py','matrix_workload_v2.py'}
    if not required.issubset(plan.get('script_sha256',{})):raise RuntimeError('Missing continuation source binding')
    for name,digest in plan['script_sha256'].items():
        if sha(BASE/name)!=digest:raise RuntimeError('Matrix source changed: '+name)
    for name,digest in plan['native_source_sha256'].items():
        if sha(Path(name))!=digest:raise RuntimeError('Native clock/counter/export source changed: '+name)
    if (sha(BASE/'matrix_timed_controller_v1.py')!='690f9ef6a1096c8d6946bfaefc52747f45f1c155adaa00b8fcf6ed1806ba2e74'
        or sha(BASE/'matrix_timed_verify_v1.py')!='876d188c74be1ca8baba3f14cfb33e780344d17adfd120e84449388fe64c226e'):raise RuntimeError('Original matrixv1 source changed')
    if sha(BASE/'matrix_timed_controller_v2.py')!='ccc74e65e47b7f71e356d7b02fc9061e370ad0358cb4c7befdaf82d00fed56ae' or sha(BASE/'matrix-timed-v2-plan.json')!='2ea446aafbecd7e800ea078e5ae70a99da62d1246a0a49b537efbb2de893f867':raise RuntimeError('Original v2 source/plan changed')
    parent_gate.verify_plan()
    expected={str(c):hashlib.sha256(runner_source(c).encode()).hexdigest() for c in LEVELS}
    if plan.get('adapted_runner_sha256_by_C')!=expected:raise RuntimeError('Owned runner adaptation drift')
    return plan

def data_binding(data,c=1):
    import itertools
    import matrix_workload_v1 as workload
    spec=tier(c);cap=spec['cap'];audit=read(data/'workload-audit.json')
    if audit.get('passed') is not True:raise RuntimeError('Matrix workload audit not passed')
    bindings={name:sha(data/name) for name in ('requests.jsonl','labels.jsonl','workload-audit.json')}
    if (type(audit.get('requests')) is not int or audit['requests']!=cap or audit.get('seed')!=2026110304
        or audit.get('input_sha256')!=bindings['requests.jsonl'] or audit.get('labels_sha256')!=bindings['labels.jsonl']
        or audit.get('generator_sha256')!=sha(BASE/('matrix_workload_v2.py' if c==2 else 'matrix_workload_v1.py'))):raise RuntimeError('Matrix workload hash/seed/count binding mismatch')
    expected=list(itertools.islice(workload.rows(),cap))
    for index,name in enumerate(('requests.jsonl','labels.jsonl')):
        if (data/name).read_bytes()!=b''.join(workload.line(row[index]) for row in expected):raise RuntimeError('Dataset differs from frozen master prefix')
    return {'files':bindings,'requests':cap,'cohorts':{'NEW':cap//2,'REPEAT':cap//2}}

def prepare(c=1,root=ROOT):
    root,data,protocol_path=paths(root,c);plan=verify_plan();binding=data_binding(data,c)
    if protocol_path.exists() or (root/f'dispatch-{tag(c)}.json').exists() or (root/f'checkpoint-{tag(c)}.json').exists():raise FileExistsError('Never overwrite/repeat a frozen tier')
    recovery=recovery_binding(root,plan) if c==1 else None
    g=graph();identity=g.acquire.verify_identity(root);old,scripts=g.acquire.collection_sources();spec=tier(c)
    preview=timed_command({'endpoint':'http://127.0.0.1:1/v1/chat/completions','api_key':'offline'},root/'preview',data/'requests.jsonl',spec['cap'],c,spec['workers'])
    parsed=validate_cli(preview,c)
    protocol={'schema':'matrix_native_timed_tier_v4','scope':SCOPE,'tier':spec,'capacity':1024,'expected_windows':2,'new_native_arms':list(roles(c)),
        'score_eligible':False,'formal_acceptance':False,'candidate':identity,'input_file':str(data/'requests.jsonl'),'labels_file':str(data/'labels.jsonl'),
        'data':binding,'input_sha256':binding['files']['requests.jsonl'],'workload_sha256':binding['files']['requests.jsonl'],'labels_sha256':binding['files']['labels.jsonl'],
        'prime_requests_each':4,'limits':LIMITS,'targets':TARGETS,'configuration_overlay':g.acquire.OVERLAY,'native_cli':preview,'native_cli_resolved':parsed,
        'plan_sha256':sha(PLAN),'script_sha256':{**scripts,**plan['script_sha256']},'native_export_source_sha256':old['native_export_source_sha256'],
        'arm_prediction_bytes':ARM_PREDICTION,'new_native_prediction_bytes':len(roles(c))*ARM_PREDICTION,'arm_charge_seconds':CHARGE,'formal_hold_seconds':HOLD,
        'C1_direct_recovery_binding':recovery,'stack_root':str(root/f'c{c:03d}'),'checkpoint_file':str(root/f'checkpoint-{tag(c)}.json'),
        'performance_failure_stops_matrix':False,'integrity_or_resource_failure_stops_matrix':True,
        'read_marker_scope':'post SSE-reader loop, before HTTP contexts exit; not fullHTTPreturn'}
    write_new(protocol_path,protocol);return protocol

def verify_frozen(c=1,root=ROOT):
    root,data,protocol_path=paths(root,c);plan=verify_plan();protocol=read(protocol_path)
    if (protocol.get('scope')!=SCOPE or protocol.get('tier')!=tier(c) or protocol.get('plan_sha256')!=sha(PLAN)
        or protocol.get('data')!=data_binding(data,c) or protocol.get('new_native_arms')!=list(roles(c))):raise RuntimeError('Frozen protocol/data drift')
    recovery=recovery_binding(root,plan) if c==1 else None
    if protocol.get('C1_direct_recovery_binding')!=recovery:raise RuntimeError('Frozen direct recovery identity drift')
    g=graph();g.bench.verify_scripts(protocol);g.acquire.verify_identity(root)
    return protocol,g


def processor_links(batch,integrity,marker):
    # Same pure link checks as the functional recovery, generalized to bounded empty writers.
    from collections import Counter
    from matrix_timed_verify_v1 import rows,strict
    directory=Path(batch)/'artifacts/native-record-end-v1';bindings=marker.get('source_artifact_sha256',{})
    def bound(path):
        data=path.read_bytes()
        if hashlib.sha256(data).hexdigest()!=bindings.get(str(path.resolve())):raise RuntimeError('Processor link source differs from gate parsed bytes')
        return data
    raw=parent_gate.read(Path(batch)/'matrix-integrity-verification.json') if integrity is None else integrity
    raw_path=strict.choose_file(Path(batch)/'artifacts/profile_export_raw.jsonl').resolve()
    expected_raw_sha=raw.get('strict_result',{}).get('inputs',{}).get(str(raw_path),{}).get('sha256')
    if not expected_raw_sha or sha(raw_path)!=expected_raw_sha:raise RuntimeError('Raw processor population differs from strict parsed source')
    references={}
    for record in rows(Path(batch)/'artifacts/profile_export_raw.jsonl'):
        meta=record.get('metadata') or {};uuid=meta.get('x_request_id');processor=meta.get('record_processor_id')
        if type(processor) is not str or not processor or uuid in references:raise RuntimeError('Raw native processor identity invalid')
        references[uuid]={'session_id':meta.get('conversation_id'),'start_perf_ns':record.get('start_perf_ns'),'processor':processor}
    if set(references)!=set(raw['expected_UUID_start']):raise RuntimeError('Native processor population mismatch')
    registry=json.loads(bound(directory/'registry.json'));seen=set();services=set();counts=Counter(r['processor'] for r in references.values());summary=[]
    for writer in registry['writers']:
        pid=writer['pid'];status=json.loads(bound(directory/f'native-end-{pid}.status.json'));service=status.get('service_id');count=0
        if type(service) is not str or not service or service in services:raise RuntimeError('Native writer service identity duplicate/missing')
        services.add(service)
        for line in bound(directory/f'native-end-{pid}.jsonl').splitlines():
            row=json.loads(line);uuid=row.get('client_uuid');ref=references.get(uuid)
            if uuid in seen or ref is None or ref['processor']!=service or row.get('session_id')!=ref['session_id'] or row.get('start_perf_ns')!=ref['start_perf_ns']:
                raise RuntimeError('Sidecar UUID/session/start/native-processor ownership mismatch')
            seen.add(uuid);count+=1
        if count!=status.get('records_written') or count!=counts[service]:raise RuntimeError('Native writer population count mismatch')
        summary.append({'pid':pid,'create_time':writer['create_time'],'service_id':service,'records':count,'raw_processor_ownership_observed':count>0})
    if seen!=set(references):raise RuntimeError('Native writer ownership coverage incomplete')
    if sha(raw_path)!=expected_raw_sha:raise RuntimeError('Raw processor source changed during link verification')
    return {'passed':True,'writers':summary,'covered_requests':len(seen),'zero_writer_note':'Empty writer has no raw request ownership witness; never infer worker/RPC facts.'}
def preflight(c=1,root=ROOT,remaining=None):
    root,_,protocol_path=paths(root,c);maximum=len(roles(c));remaining=maximum if remaining is None else remaining
    if type(remaining) is not int or not 1<=remaining<=maximum:raise ValueError('Bounded remaining arms required')
    protocol,g=verify_frozen(c,root);review=read(root/f'controller-review-{tag(c)}.json')
    if review.get('accepted') is not True or review.get('protocol_sha256')!=sha(protocol_path) or review.get('plan_sha256')!=sha(PLAN):raise RuntimeError('Exact independent controller approval missing')
    if g.acquire.build_temp_state(g.acquire.ROUND)['empty_or_cleaned'] is not True:raise RuntimeError('Owned build staging not empty')
    stock=inventory(frozen_roots(BASE/'constraints-audit.json'));charged=g.bench.charged()
    if stock['errors'] or charged<INHERITED:raise RuntimeError('Inventory incomplete or ledger regression')
    result=check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],projected_bytes=remaining*ARM_PREDICTION,
        available_memory_bytes=psutil.virtual_memory().available,free_disk_bytes=psutil.disk_usage(BASE.anchor).free,
        charged_seconds=charged,reserved_seconds=remaining*CHARGE+HOLD,candidate_slots_consumed=3,candidate_slot=3)
    result.update(scope=SCOPE,at_utc=utc(),tier=tier(c),inventory=stock,charged_seconds=charged,remaining_arms=remaining,
                  prediction_bytes=remaining*ARM_PREDICTION,hold_seconds=HOLD,protocol_sha256=sha(protocol_path))
    save(root/f'admission-{tag(c)}-{remaining}.json',result)
    if result['admitted'] is not True:raise RuntimeError('Matrix fresh admission denied: '+repr(result['failures']))
    return result

def execute(c=1,root=ROOT):
    root,data,protocol_path=paths(root,c);selected=roles(c);identifier=tag(c);stack_root=root/f'c{c:03d}'
    if ((root/f'dispatch-{identifier}.json').exists() or (root/f'checkpoint-{identifier}.json').exists() or stack_root.exists()
        or any((root/'batches'/f'c{c:03d}-{role}').exists() for role in selected)):raise RuntimeError('Consumed tier or original cache/arm state is never repeated')
    g=graph();started=time.monotonic();stack=None
    with g.bench.dispatch_guard(SCOPE):
        preflight(c,root);protocol,g=verify_frozen(c,root)
        write_new(root/f'dispatch-{identifier}.json',{'pid':os.getpid(),'create_time':psutil.Process().create_time(),'protocol_sha256':sha(protocol_path),'at_utc':utc(),'new_native_arms':list(selected)})
        stack_root.mkdir(exist_ok=False)
        state={'scope':SCOPE,'tier':tier(c),'state':'preparing','completed_windows':1 if c==1 else 0,'expected_windows':2,
            'reused_direct_closed_evidence':c==1,'new_activated_windows':0,'formal_pairs_completed':0,'score_eligible':False,'started_at_utc':utc()}
        runner=local_runner(root,c)
        try:
            for index,role in enumerate(selected):
                remaining=len(selected)-index
                if index:preflight(c,root,remaining)
                verify_frozen(c,root)
                g.bench.event(event='LOAD_CHARGED_BEFORE_ACTIVATION',phase=SCOPE,path=str(root),tier=c,arm=role,charged_seconds=CHARGE,
                    charged_total_seconds=g.bench.charged()+CHARGE,rule='native60+grace120 inside240outer+10precharge250; no refund; hold14640 unchanged')
                state['new_activated_windows']+=1
                g.bench.live_arm_admission(root,identifier+'-'+role+'-setup',remaining*ARM_PREDICTION)
                stack=g.Stack(stack_root,capacity=1024,base_name='nc' if role=='direct' else 'nt',owner_root=root);stack.start_dependencies()
                g.bench.live_arm_admission(root,identifier+'-'+role,ARM_PREDICTION)
                runner.run_arm(stack,root,role,data/'requests.jsonl',state,pilot=True)
                base=stack.base;g.acquire.close_role_stack(stack,role);stack=None
                batch=root/'batches'/f'c{c:03d}-{role}'
                if role=='gateway':save(batch/'configuration-verification.json',g.acquire.verify_actual_config(batch,'control-2ms'))
                g.bench.final_resources(batch);g.acquire.final_role_resources(batch,base);verify_frozen(c,root);seal(batch)
                from matrix_timed_verify_v4 import verify
                result=verify(batch,data/'labels.jsonl',cap=tier(c)['cap'],concurrency=c,arm='baseline' if role=='direct' else 'l3',protocol=protocol_path)
                write_new(batch/'matrix-integrity-verification.json',result)
                if result.get('passed') is not True:raise RuntimeError('Timed whole-population integrity failed')
                closure=parent_gate.native_parent_closure(batch);write_new(batch/'native-observer-parent-closure.json',closure)
                from record_end_observation_gate_v2 import verify as marker_verify
                marker=marker_verify(batch/'artifacts/native-record-end-v1',result['expected_UUID_start'],expected_count=result['issued_count'])
                write_new(batch/'record-end-observation-verification.json',marker);parent_gate.bind_parent_closure_to_gate(closure,marker)
                if marker.get('passed') is not True:raise RuntimeError('Native read-marker gate failed')
                write_new(batch/'native-processor-ownership-verification.json',processor_links(batch,result,marker))
                verify_frozen(c,root);g.bench.final_resources(batch);g.acquire.final_role_resources(batch,base)
                state.update(state='arm_closed',completed_windows=index+1+(1 if c==1 else 0));save(root/f'checkpoint-{identifier}.json',state)
            state.update(state='complete',capture_integrity=True,formal_acceptance=False)
        except Exception as error:
            state.update(state='incomplete',failure=repr(error),traceback=traceback.format_exc());raise
        finally:
            if stack is not None:
                try:g.acquire.close_role_stack(stack,state.get('case','failed-owned-arm'))
                except Exception as error:state.update(state='incomplete',cleanup_failure=repr(error))
            state['finished_at_utc']=utc();save(root/f'checkpoint-{identifier}.json',state)
            save(root/f'auxiliary-wall-{identifier}.json',{'actual_wall_seconds':time.monotonic()-started,'new_nominal_native_seconds':len(selected)*60,
                'precharge_seconds_per_activated_arm':CHARGE,'hold_seconds':HOLD,'scope':'wall includes dependencies/prime/export/drain/audit; not scoringduration'})
            g.bench.event(event='PHASE_CLOSED',phase=SCOPE,path=str(root),tier=c,state=state['state'],completed_windows=state['completed_windows'],failure=state.get('failure'))
    return state


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('action',choices=('prepare','preflight','run'));parser.add_argument('--concurrency',type=int,choices=LEVELS,required=True);args=parser.parse_args()
    if args.action=='prepare':value=prepare(args.concurrency)
    elif args.action=='preflight':
        g=graph()
        with g.bench.dispatch_guard(SCOPE+'-preflight'):value=preflight(args.concurrency)
    else:value=execute(args.concurrency)
    print(json.dumps({'action':args.action,'tier':args.concurrency,'state':value.get('state'),'scope':SCOPE,'formal_acceptance':False}))
