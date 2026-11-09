"""Fresh b2 resource retry only; preserves b1 and the runtime21/candidate22 identity."""
import hashlib
from pathlib import Path
import time

SEAL=Path(__file__).resolve().parent
PINNED=SEAL/'native_do_binding_v22.py'
PINNED_SHA='fd96e2802af31b5b864bdb5b93e7a11367741c60b6fc7f4fa0a69f7e927e9650'
STABLE={'minimum_available_bytes':16*1024**3,'duration_seconds':30,'sample_interval_seconds':5,
        'samples_required':7,'before_each_arm_precharge_and_start':True,
        'final_16GiB_recheck_after_original_preflight':True,
        'native_start_minimum_available_bytes_unchanged':12*1024**3,
        'observation_scope':'Seven discrete available-RAM samples spanning at least30s; not continuous telemetry.'}
previous=SEAL.parent.parent/'t-01a1a60b/b1/checkpoint-c064-route-b-modular-do-v22-v1.json'
STABLE['previous_attempt']={'checkpoint':str(previous),'sha256':hashlib.sha256(previous.read_bytes()).hexdigest(),
    'classification':'incomplete1of2; O native-start RAM resource stop, not B performance evidence',
    'b1_direct_reused_in_this_pair':False}
if hashlib.sha256(PINNED.read_bytes()).hexdigest()!=PINNED_SHA:raise RuntimeError('Pinned b1 binding changed')
source=PINNED.read_text('utf-8')
for old,new,count in [('t-01a1a60b/b1','t-01a1a60b/b2',2),('39762','40262',1),
        ('native-do-plan-v22.json','native-do-plan-v22-attempt2.json',1),
        ('route_b_modular_DO_plan_v22_v1','route_b_modular_DO_plan_v22_attempt2',1),
        ('route_b_modular_native_DO_v22_v1','route_b_modular_native_DO_v22_attempt2',1),
        ('nonscore_c064_native60_route_b_modular_DO_v22_v1','nonscore_c064_native60_route_b_modular_DO_v22_attempt2',1),
        ('c{c:03d}-route-b-modular-do-v22-v1','c{c:03d}-route-b-modular-do-v22-attempt2',1),
        ("OWN=(*OWN,str(SEAL/'native_do_binding_v22.py'))", "OWN=(*OWN,str(SEAL/'native_do_binding_v22.py'),str(SEAL/'native_do_binding_v22_attempt2.py'))",1)]:
    if source.count(old)!=count:raise RuntimeError('B1 adaptation anchor drift: '+old)
    source=source.replace(old,new)
anchor="module=types.ModuleType('_route_b_native_DO_v22_binding')"
addition="once(\"'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True\",\"'formal_pairs_added':0,'performance_valid':False,'fair_D_O':True,'stable_prearm_headroom':_STABLE_POLICY\",3)\n"+anchor
if source.count(anchor)!=1:raise RuntimeError('B1 module anchor drift')
source=source.replace(anchor,addition).replace("module.__dict__['_NEW_REVIEW_GATE']=require_review", "module.__dict__['_NEW_REVIEW_GATE']=require_review\nmodule.__dict__['_STABLE_POLICY']=STABLE")
namespace={'__file__':str(__file__),'__name__':'_b22_attempt2','STABLE':STABLE}
exec(compile(source,str(PINNED)+'::b2-resource-only','exec'),namespace)
module=namespace['module'];c=module.c


def stable_headroom(root,concurrency=64,remaining=None,*,memory=None,clock=None,sleep=None):
    root=Path(root).resolve(strict=True)
    if root!=module.ROOT.resolve(strict=True) or concurrency!=64 or remaining not in (None,1,2):raise ValueError('Only owned b2 C64 pre-arm stability')
    memory=memory or (lambda:c.psutil.virtual_memory().available);clock=clock or time.monotonic;sleep=sleep or time.sleep
    path=root/f'stable-headroom-{c.tag(concurrency)}-{2 if remaining is None else remaining}-{time.time_ns()}.json'
    began=clock();samples=[];passed=False;failure=None
    try:
        for index in range(STABLE['samples_required']):
            delay=began+index*STABLE['sample_interval_seconds']-clock()
            if delay>0:sleep(delay)
            available=memory();elapsed=clock()-began
            samples.append({'at_utc':module.parent.utc(),'elapsed_seconds':elapsed,'available_memory_bytes':available})
            if type(available) is not int or available<STABLE['minimum_available_bytes']:raise RuntimeError('16GiB stable pre-arm RAM denied before charge/start')
        if samples[-1]['elapsed_seconds']<STABLE['duration_seconds']:raise RuntimeError('Stable RAM sampling span shorter than30s')
        passed=True
    except BaseException as error:
        failure=repr(error);raise
    finally:
        module.parent.write_new(path,{'schema':'B22_b2_stable_prearm_headroom_v1','admitted':passed,'policy':STABLE,
            'samples':samples,'failure':failure,'remaining_arms':2 if remaining is None else remaining,
            'before_precharge_and_dependency_start':True,'gate_starts_services_or_charges':False})
    return path


_preflight=c.preflight
def preflight(concurrency=64,root=module.ROOT,remaining=None):
    witness=stable_headroom(root,concurrency,remaining)
    result=_preflight(concurrency,root,remaining)
    available=c.psutil.virtual_memory().available
    final=Path(root)/f'stable-headroom-final-{c.tag(concurrency)}-{result["remaining_arms"]}-{time.time_ns()}.json'
    accepted=type(available) is int and available>=STABLE['minimum_available_bytes']
    module.parent.write_new(final,{'schema':'B22_b2_final_prearm_headroom_v1','admitted':accepted,'at_utc':module.parent.utc(),
        'available_memory_bytes':available,'required_memory_bytes':STABLE['minimum_available_bytes'],
        'after_original_identity_inventory_budget_deadline_checks':True,'before_precharge_and_dependency_start':True,
        'stable_window_witness':{'path':str(witness),'sha256':module.parent.sha(witness)}})
    if not accepted:raise RuntimeError('16GiB final pre-arm RAM denied after fresh original preflight; no charge/start')
    result['stable_prearm_headroom_witness']={'path':str(witness),'sha256':module.parent.sha(witness)}
    result['final_prearm_headroom_witness']={'path':str(final),'sha256':module.parent.sha(final)}
    return result
c.preflight=preflight

if __name__=='__main__':namespace['main']()
