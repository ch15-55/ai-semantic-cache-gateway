"""Only C64 workers8 retry in a fresh short namespace; native collection and resource gates unchanged."""
from pathlib import Path
import argparse,hashlib,json,shutil,types
import matrix_timed_controller_v4 as parent

BASE=Path(__file__).resolve().parent
ROOT=BASE/'matrix-w8-001'
PLAN=BASE/'matrix-timed-v5-plan.json'
SCOPE='exploratory_native_timed_c064_workers8_v5'
PARENT_SHA='3838da6211b315ea3bd78ff17404d02d4ee0e3d14be16a1187e2453e43bcf845'
PARENT_PLAN_SHA='85b780b96f1540d5ed9481d88b65693ff330ecf1761e80f99ae2e59cf645083c'
OWN=('matrix_timed_controller_v5.py','matrix_timed_verify_v5.py','test_matrix_timed_controller_v5.py')
HEADROOM=12*1024**3

def headroom_value(available):
 return {'admitted':type(available) is int and available>=HEADROOM,'available_memory_bytes':available,'required_memory_bytes':HEADROOM,
         'rule':'Stricter prospective resource prediction only; original live7.5GiB guard unchanged. Worker16 was not established as the prior stop cause.'}

def require_headroom(root,path):
 root=Path(root).resolve(strict=True);path=Path(path)
 if root!=ROOT.resolve(strict=True) or not path.resolve().is_relative_to(root):raise ValueError('Exact owned headroom receipt required')
 value={**headroom_value(c.psutil.virtual_memory().available),'at_utc':parent.utc()}
 parent.write_new(path,value)
 if value['admitted'] is not True:raise RuntimeError('Prospective12GiB native startup headroom denied')
 return value

def adapted_source():
 path=BASE/'matrix_timed_controller_v4.py';source=path.read_text(encoding='utf-8')
 if parent.sha(path)!=PARENT_SHA:raise RuntimeError('Pinned v4 controller changed')
 changes={"ROOT=BASE/'matrix-001'":"ROOT=BASE/'matrix-w8-001'",
          "PLAN=BASE/'matrix-timed-v4-plan.json'":"PLAN=BASE/'matrix-timed-v5-plan.json'",
          'LEVELS=(1,2,4,8,16,32,64)':'LEVELS=(64,)',
          "'workers':min(c,16)":"'workers':8",
          "return 'c001-resume-v4' if c==1 else f'c{c:03d}-v4'":"return f'c{c:03d}-workers8-v5'",
          'HOLD,CHARGE,INHERITED=14640,250,34262':'HOLD,CHARGE,INHERITED=14640,250,36262',
          'from matrix_timed_verify_v4 import verify':'from matrix_timed_verify_v5 import verify',
          "'arm_prediction_bytes':ARM_PREDICTION,'new_native_prediction_bytes'":"'native_start_headroom_bytes':12*1024**3,'arm_prediction_bytes':ARM_PREDICTION,'new_native_prediction_bytes'",
          'matrix_native_timed_tier_v4':'matrix_native_timed_tier_v5'}
 for before,after in changes.items():source=parent.once(source,before,after)
 if source.count('exploratory_native_timed_matrix_v4')!=2:raise RuntimeError('V4 scope anchors changed')
 return source.replace('exploratory_native_timed_matrix_v4',SCOPE)

def verify_plan():
 original=parent.verify_plan()
 if parent.sha(parent.PLAN)!=PARENT_PLAN_SHA:raise RuntimeError('Pinned v4 plan changed')
 plan=parent.read(PLAN)
 expected={'schema':'matrix_timed_continuation_plan_v5','scope':SCOPE,'root':str(ROOT),'tier':c.tier(64),
           'parent_plan_sha256':PARENT_PLAN_SHA,'arm_prediction_bytes':450*1024**2,'pair_prediction_bytes':900*1024**2,
           'arm_charge_seconds':250,'pair_charge_seconds':500,'outer_seconds':240,'protected_hold_seconds':14640,
           'backend_capacity':1024,'inherited_charge_floor_seconds':36262,'native_start_headroom_bytes':HEADROOM}
 if any(plan.get(k)!=v for k,v in expected.items()):raise RuntimeError('V5 resource/identity drift')
 if (plan.get('native_source_sha256')!=original['native_source_sha256']
     or plan.get('common_source_plan')!=original['common_source_plan']
     or plan.get('real_functional_probe')!=original['real_functional_probe']):raise RuntimeError('Original capture qualification changed')
 required={**original['script_sha256'],'matrix-timed-v4-plan.json':PARENT_PLAN_SHA}
 if not set(required).union(OWN).issubset(plan.get('script_sha256',{})):raise RuntimeError('Missing original/v5 source bindings')
 if any(plan['script_sha256'].get(n)!=h for n,h in required.items()):raise RuntimeError('Original source binding changed')
 for name,digest in plan['script_sha256'].items():
  if parent.sha(BASE/name)!=digest:raise RuntimeError('Frozen V5 source changed: '+name)
 for name,digest in plan['retained_failed_C64_sha256'].items():
  if parent.sha(BASE/name)!=digest:raise RuntimeError('Original failed C64 evidence changed')
 if plan.get('adapted_runner_sha256_by_C')!={'64':hashlib.sha256(c.runner_source(64).encode()).hexdigest()}:raise RuntimeError('V5 runner adaptation changed')
 return plan

c=types.ModuleType('_matrix_controller_v5');c.__file__=__file__
exec(compile(adapted_source(),__file__+'::pinned-v4-worker8','exec'),c.__dict__)
c.verify_plan=verify_plan
_preflight=c.preflight
def preflight(concurrency=64,root=ROOT,remaining=None):
 result=_preflight(concurrency,root,remaining)
 require_headroom(root,Path(root)/f'headroom-preflight-{c.tag(concurrency)}-{result["remaining_arms"]}-{c.time.time_ns()}.json')
 return result
c.preflight=preflight
_runner_source=c.runner_source
def runner_source(concurrency=64):
 source=_runner_source(concurrency)
 anchor='            proc = subprocess.Popen(argv, cwd=out, env=environment(out), stdout=stdout, stderr=stderr,'
 return parent.once(source,anchor,'            _NATIVE_START_HEADROOM(root, out / "native-start-headroom.json")\n'+anchor)
c.runner_source=runner_source
_local_runner=c.local_runner
def local_runner(root,concurrency=64):
 module=_local_runner(root,concurrency);module._NATIVE_START_HEADROOM=require_headroom;return module
c.local_runner=local_runner

def freeze():
 original=parent.verify_plan()
 if parent.sha(parent.PLAN)!=PARENT_PLAN_SHA:raise RuntimeError('Pinned v4 plan changed')
 if PLAN.exists() or ROOT.exists():raise FileExistsError('Retain every prior V5 preparation')
 ledger=parent.sha(BASE/'load-ledger.jsonl');g=c.graph()
 if g.bench.charged()!=36262:raise RuntimeError('Expected inherited ledger36262 before preparation')
 for name in OWN:
  if not (BASE/name).is_file():raise RuntimeError('V5 source/test missing')
 retained=[f'matrix-001/{name}' for name in ('protocol-c064-v4.json','checkpoint-c064-v4.json','batches/c064-direct/window.json','batches/c064-gateway/window.json','c064-resource-stop-independent-v1.json')]
 failure=parent.read(BASE/'matrix-001/checkpoint-c064-v4.json')
 if failure.get('state')!='incomplete' or failure.get('completed_windows')!=1:raise RuntimeError('Retained resource-stopped C64 pair identity missing')
 ROOT.mkdir();(ROOT/'data/c064').mkdir(parents=True)
 for name in ('requests.jsonl','labels.jsonl','workload-audit.json'):
  source=parent.ROOT/'data/c064'/name;target=ROOT/'data/c064'/name
  with target.open('xb') as out:out.write(source.read_bytes())
  if parent.sha(source)!=parent.sha(target):raise RuntimeError('Frozen master copy mismatch')
 plan={'schema':'matrix_timed_continuation_plan_v5','state':'prospective_source_frozen_no_execution_admission','scope':SCOPE,
       'root':str(ROOT),'tier':c.tier(64),'parent_plan_sha256':PARENT_PLAN_SHA,
       'script_sha256':{**original['script_sha256'],'matrix-timed-v4-plan.json':PARENT_PLAN_SHA,**{n:parent.sha(BASE/n) for n in OWN}},
       'native_source_sha256':original['native_source_sha256'],'common_source_plan':original['common_source_plan'],
       'real_functional_probe':original['real_functional_probe'],'adapted_runner_sha256_by_C':{'64':hashlib.sha256(c.runner_source(64).encode()).hexdigest()},
       'arm_prediction_bytes':450*1024**2,'pair_prediction_bytes':900*1024**2,'arm_charge_seconds':250,'pair_charge_seconds':500,
       'outer_seconds':240,'protected_hold_seconds':14640,'backend_capacity':1024,'inherited_charge_floor_seconds':36262,'native_start_headroom_bytes':HEADROOM,
       'retained_failed_C64_sha256':{n:parent.sha(BASE/n) for n in retained},'failed_worker16_pair_reused':False,
       'reason':'Original C64 gateway arm stopped by live RAM guard; its prelaunch availableRAM was5.73GiB below D. Cause unassigned. Both new arms use clientworkers8 and stricter12GiB preflight/immediately prePopen resource gates. No performance-based retry.',
       'change':'AIPerf clients workers16→8 BOTH D/O; C64/RP4/native60/grace120/cap6000/fourprimes/Gatewayv16/singleMock unchanged.',
       'budget_projection_only_not_admission':{'before':36262,'new_pair':500,'formal_hold':14640,'unreserved_remainder':34998},
       'resource_projection_only':{'observed_last_available_bytes':7656587264,'required_bytes':8053063680,'gap_bytes':396476416,
                                   'estimated_worker_bytes':140*1024**2,'removed_workers_per_arm':8,'actual_workers8_RAM':None},
       'pass_rule':'Fresh resource admission plus12GiB preflight and immediately prePopen; both full native60 windows; all issued HTTP/raw/trace/SSE/usage/phase/marker/RP gates; zeroerrors. Performance gates unchanged and reported even on failure.',
       'formal_acceptance':False,'formal_pairs_added':0,'native_load_or_preflight_during_prepare':False}
 parent.write_new(PLAN,plan);protocol=c.prepare(64,ROOT)
 if parent.sha(BASE/'load-ledger.jsonl')!=ledger:raise RuntimeError('Preparation changed ledger')
 return protocol

if __name__=='__main__':
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('action',choices=('prepare','preflight','run'));parser.add_argument('--concurrency',type=int,choices=(64,),required=True);args=parser.parse_args()
 if args.action=='prepare':value=freeze()
 elif args.action=='preflight':
  g=c.graph()
  with g.bench.dispatch_guard(SCOPE+'-preflight'):value=c.preflight(64,ROOT)
 else:value=c.execute(64,ROOT)
 print(json.dumps({'action':args.action,'tier':64,'state':value.get('state'),'scope':SCOPE,'formal_acceptance':False}))
