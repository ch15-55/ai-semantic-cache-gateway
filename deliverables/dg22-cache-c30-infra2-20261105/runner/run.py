"""Infra2 restores and strengthens actual configuration identity bindings.

Original validators stay active. Both cache modes additionally compare their
own actual normalized configuration against a four-configuration freeze.
"""
from pathlib import Path
import json
import sys
import types

sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
TASK=HERE.parent
BASE=TASK.parent
SOURCE_PATH=BASE/'dg22-cache-c30-followup-20261105/runner/run.py'
SCOPE='native_C30_w4_RP2_B24_DG22_cache_infra2_v1'
source=SOURCE_PATH.read_text('utf-8')
source=source.replace('native_C30_w4_RP2_B24_DG22_cache_followup_v1',SCOPE).replace("'dgcf30'","'dgci230'")
source=source.replace("if __name__ == '__main__':",'if False:')
old="'test-clean-prepare.py','clean-prepare-validation.json'"
assert source.count(old)==1
source=source.replace(old,"'test-start-arm.py','start-arm-validation.json','normalized-config-bindings.json'")
old="    files = {**parent_plan['files'], **{str(p):core.run.sha(p) for p in local}}"
assert source.count(old)==1
source=source.replace(old,"    local += [BASE/'dg22-cache-c30-followup-20261105/runner/run.py']\n"+old+
                      "\n    binding=core.run.read(HERE/'normalized-config-bindings.json')\n    if binding.get('validated_all_four_actual_start_arm') is not True: raise RuntimeError('Four actual start_arm fixtures required')")
old="        'files':files,"
assert source.count(old)==1
source=source.replace(old,"        'files':files,\n        'normalized_config_sha256':binding['normalized_config_sha256_by_configuration']['A'],\n        'normalized_config_sha256_by_configuration':binding['normalized_config_sha256_by_configuration'],\n        'normalization_binding_schema':binding['schema'],\n        'normalization_scope':'A/C use the original off-cache normalization including its declared decode_guard exclusion; B/D use full-cache normalizer without extra exclusions; all four additionally checked after actual start_arm',")
legacy=types.ModuleType('_infra2_clean_plan_runtime')
legacy.__file__=str(HERE/'run.py')
exec(compile(source,str(__file__)+'::clean-plan-with-runtime-bindings','exec'),legacy.__dict__)
core=legacy.core
original_graph=core.graph


def graph(configuration):
    g=original_graph(configuration)
    if configuration in ('B','D'):
        # The full launcher derives slow argv from its already-prepared fast
        # argv. Preserve exactly one frozen deterministic flag for each node.
        strict=core.parent.retained.prior.node_args
        def full_node_args(argv,node,port):
            flags=[v for v in argv if v.startswith('-deterministic-request-seed')]
            if flags and flags!=['-deterministic-request-seed=true']:
                raise RuntimeError('Ambiguous deterministic flag in full-cache launcher')
            return strict([v for v in argv if not v.startswith('-deterministic-request-seed')],node,port)
        g.native.NativeStack.start_arm.__globals__['_NODE_ARGS']=full_node_args
    old=g.Stack
    class Stack(old):
        def start_arm(self,arm,outdir,case_id):
            result=super().start_arm(arm,outdir,case_id)
            plan=core.run.read(core.run.PLAN)
            expected=plan['normalized_config_sha256_by_configuration'][configuration]
            actual=core.run.read(Path(outdir)/'configuration-verification.json')
            if actual.get('passed') is not True or actual.get('normalized_sha256')!=expected:
                raise RuntimeError('Actual configuration differs from frozen '+configuration+' normalization')
            # Keep the original verifier receipt intact. This is a second,
            # explicit comparison for both full and disabled cache branches.
            core.run.save(Path(outdir)/'factorial-config-binding-verification.json',{
                'passed':True,'configuration':configuration,'expected_normalized_sha256':expected,
                'actual_normalized_sha256':actual['normalized_sha256'],
                'original_config_verifier_passed':True,'original_verifier_not_skipped':True})
            return result
    g.Stack=Stack
    return g


core.graph=graph
core.run.graph=graph


if __name__=='__main__':
    action=sys.argv[1]
    if action=='check':legacy.check()
    elif action=='prepare':legacy.prepare()
    elif action=='verify':print(json.dumps({'frozen':bool(core.verify_frozen()),'scope':SCOPE}))
    elif action=='preflight':
        plan,g=core.verify_frozen()
        with g.bench.dispatch_guard(SCOPE+'_preflight_only'):core.parent.preflight(legacy.CAMPAIGN/'a01',8)
    elif action=='activate':
        index=int(sys.argv[2])
        if not 1<=index<=8:raise ValueError('arm1..8 required')
        core.execute(index)
    else:raise ValueError('check | prepare | verify | preflight(no services) | activate1..8')
