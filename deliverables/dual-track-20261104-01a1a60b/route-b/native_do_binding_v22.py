"""Metadata22/runtime21 modular-core binding; pinned D/O engine, root alone dispatches."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import types

SEAL=Path(__file__).resolve().parent
BASE=SEAL.parent.parent
ORIGIN=BASE/'takeover-20261104-01a1a514/overlap-v19'
PARENT=ORIGIN/'overlap_do_controller_v1.py'
PARENT_SHA='7f31c5e379ecf4cfffa1d97e78944a8f760be7929fdfeced52b295fac9a9ddd8'
RECEIPT_REVIEW=SEAL/'independent-review-v22.json'

def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def read(path):return json.loads(Path(path).read_text('utf-8'))

def require_review():
    candidate=SEAL/'candidate-v22.json'
    review=read(SEAL/'independent-review-v22.json')
    extra=read(RECEIPT_REVIEW)
    if review.get('accepted') is not True or extra.get('accepted') is not True:
        raise RuntimeError('New B22 correctness and canonical receipt reviews required')
    if review.get('binary_binding',{}).get('candidate_receipt',{}).get('sha256')!=sha(candidate):
        raise RuntimeError('B22 review candidate identity mismatch')
    if extra.get('binary_binding',{}).get('build_receipt',{}).get('sha256')!=sha(SEAL/'build-receipt-v22.json'):
        raise RuntimeError('Fresh canonical reproduction review missing or stale')
    return True

if sha(PARENT)!=PARENT_SHA:raise RuntimeError('Pinned native D/O parent changed')
source=PARENT.read_text('utf-8')
def once(before,after,count=1):
    global source
    if source.count(before)!=count:raise RuntimeError('Parent source anchor drift: '+before)
    source=source.replace(before,after)
once('HERE=Path(__file__).resolve().parent', 'HERE=Path('+repr(str(ORIGIN))+')\nSEAL=Path('+repr(str(SEAL))+')')
once("ROOT=BASE/'t-01a1a514/d1'", "ROOT=BASE/'t-01a1a60b/b1'")
once("expected=BASE/'t-01a1a514/d1'", "expected=BASE/'t-01a1a60b/b1'")
once("PLAN=HERE/'do-plan-v19-r2-v1.json'", "PLAN=SEAL/'native-do-plan-v22.json'")
source=source.replace('38762','39762')
once("SCOPE='nonscore_c064_native60_semantic_overlap_DO_v19_r2_v1'", "SCOPE='nonscore_c064_native60_route_b_modular_DO_v22_v1'")
once("return f'c{c:03d}-overlap-do-v19-r2-v1'", "return f'c{c:03d}-route-b-modular-do-v22-v1'")
source=source.replace('semantic_overlap_DO_plan_v19_r2_v1','route_b_modular_DO_plan_v22_v1')
source=source.replace('semantic_overlap_native_DO_v19_r2_v1','route_b_modular_native_DO_v22_v1')
once('AUX=(HERE.parent/', "OWN=(*OWN,str(SEAL/'native_do_binding_v22.py'))\nAUX=(SEAL/'candidate-v22.json',SEAL/'independent-review-v22.json',HERE.parent/")
for before,after in [('candidate-v19.json','candidate-v22.json'),('build-receipt-v19.json','build-receipt-v22.json'),('independent-review-v19.json','independent-review-v22.json')]:source=source.replace(before,after)
for name in ('candidate-v22.json','build-receipt-v22.json','independent-review-v22.json'):
    source=source.replace("HERE/'"+name+"'", "SEAL/'"+name+"'")
once('if parent.sha(HERE/name)!=b[key]', 'if parent.sha(SEAL/name)!=b[key]')
once('a=g.acquire;a.ROUND=HERE;a.REVISION=19','a=g.acquire;a.ROUND=SEAL;a.REVISION=22')
once('def identity(root,folder=HERE):','def identity(root,folder=SEAL):')
once('Path(folder).resolve(strict=True)!=HERE.resolve(strict=True)','Path(folder).resolve(strict=True)!=SEAL.resolve(strict=True)')
once('g.acquire.verify_identity(HERE,HERE)','g.acquire.verify_identity(SEAL,SEAL)')
once('g.acquire.build_temp_state(HERE)','g.acquire.build_temp_state(SEAL)')
once("self.template['cache']['l3']['overlap_upstream']=role=='gateway'", "self.template['cache']['l3']['overlap_upstream']=False\n            self.template['cache']['l3']['execution_core']='modular' if role=='gateway' else 'legacy'\n            if 'overlap_launch_grace_ms' in self.template['cache']['l3']:raise RuntimeError('B22 must not inherit A20 grace')")
once("'overlap_upstream_by_role':{'direct':None,'gateway':True}", "'overlap_upstream_by_role':{'direct':None,'gateway':False},'execution_core_by_role':{'direct':None,'gateway':'modular'}",2)
once("    normalized=acquire.normalized_config(actual,parent.read(Path(batch)/'native/ready.json')['ports'])", "    core=actual['cache']['l3'].get('execution_core')\n    if core!=('modular' if role=='gateway' else 'legacy') or 'overlap_launch_grace_ms' in actual['cache']['l3']:raise RuntimeError('Actual per-role B22 core/config mismatch')\n    value['execution_core']=core\n    normalized=acquire.normalized_config(actual,parent.read(Path(batch)/'native/ready.json')['ports'])")
once("    normalized['cache']['l3'].pop('overlap_upstream')", "    normalized['cache']['l3'].pop('overlap_upstream')\n    normalized['cache']['l3'].pop('execution_core')")
once("enabled!=(role=='gateway')", "enabled is not False")
once('    old=sealed.verify_plan();plan=parent.read(PLAN)','    _NEW_REVIEW_GATE();old=sealed.verify_plan();plan=parent.read(PLAN)')
once('def prepare():\n    old=sealed.verify_plan()', 'def prepare():\n    _NEW_REVIEW_GATE()\n    old=sealed.verify_plan()')
module=types.ModuleType('_route_b_native_DO_v22_binding')
module.__file__=str(PARENT)
module.__dict__['_NEW_REVIEW_GATE']=require_review
exec(compile(source,str(__file__)+'::pinned-original-native-controller','exec'),module.__dict__)
# All borrowed modules keep their original owning paths; OWN binds this adapter.
c=module.c

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('prepare','verify','preflight','run'))
    action=parser.parse_args().action
    if action=='prepare':value=module.prepare()
    elif action=='verify':value,_=c.verify_frozen(64,module.ROOT)
    elif action=='preflight':
        with c.graph().bench.dispatch_guard(module.SCOPE+'-preflight'):value=c.preflight(64,module.ROOT)
    else:value=module.execute()
    print(json.dumps({'action':action,'scope':module.SCOPE,'state':value.get('state'),'formal_pairs_added':0,'performance_valid':False}))

if __name__=='__main__':main()
